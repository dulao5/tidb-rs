//! go-file: pkg/sessionctx/sessionstates/session_token.go
//!
//! `tidb_session_token` authentication and certificate management (block D04.1, pulled forward
//! for TiProxy shadow reads and session migration; aligned to upstream `release-8.5` commit
//! `abefcc607a06` / PR `73253` / `72996`, tidb-rs `#678`, ruling `R46`).
//!
//! Verification dispatches strictly from the X.509 certificate's public key type / curve (and
//! `SignatureAlgorithm` for RSA), so read-only nodes only need `session-token-signing-cert` and
//! never require a private key to verify incoming tokens:
//! - RSA: PKCS1v15 and RSA-PSS (`SHA-256`, `SHA-384`, `SHA-512`), matching Go TiDB (`ring`).
//! - Ed25519: matching Go TiDB (`ring`).
//! - ECDSA: fixed `SHA-256` digest of the complete canonical JSON payload on every supported curve
//!   (`P-256` via `ring`, `P-384` via `p384`, `P-521` via `p521`), signing and verifying in ASN.1
//!   DER form; legacy unhashed raw-JSON ECDSA tokens are unconditionally rejected.

use std::sync::{Arc, LazyLock};
use std::time::Duration as StdDuration;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use p384::ecdsa::signature::hazmat::{PrehashSigner as _, PrehashVerifier as _};
use p384::ecdsa::{
    DerSignature as P384DerSignature, SigningKey as P384SigningKey,
    VerifyingKey as P384VerifyingKey,
};
use p384::pkcs8::DecodePrivateKey as _;
use p521::ecdsa::{
    Signature as P521Signature, SigningKey as P521SigningKey, VerifyingKey as P521VerifyingKey,
};
use parking_lot::RwLock;
use ring::rand::SystemRandom;
use ring::signature::{
    self, ECDSA_P256_SHA256_ASN1, ECDSA_P256_SHA256_ASN1_SIGNING, ED25519, EcdsaKeyPair,
    Ed25519KeyPair, KeyPair as _, RSA_PKCS1_2048_8192_SHA256, RSA_PKCS1_2048_8192_SHA384,
    RSA_PKCS1_2048_8192_SHA512, RSA_PKCS1_SHA256, RSA_PKCS1_SHA384, RSA_PKCS1_SHA512,
    RSA_PSS_2048_8192_SHA256, RSA_PSS_2048_8192_SHA384, RSA_PSS_2048_8192_SHA512, RSA_PSS_SHA256,
    RSA_PSS_SHA384, RSA_PSS_SHA512, RsaKeyPair, UnparsedPublicKey,
};
use sha2::{Digest as _, Sha256};
use tidb_base::dbterror::ClassSession;
use tidb_base::gostd::json::{self, DecodeError, Decoder, Raw};
use tidb_base::gostd::time::{self, Duration as GoDuration, Time};
use tidb_base::{Error, errno, errors, go_args};
use tokio_util::sync::CancellationToken;
use x509_parser::der_parser::asn1_rs::{FromDer as _, Header, Tag};
use x509_parser::pem::parse_x509_pem;
use x509_parser::prelude::{X509Certificate, parse_x509_certificate};

/// `sessionstates.ErrCannotMigrateSession` (`8146`).
pub static ErrCannotMigrateSession: LazyLock<Error> =
    LazyLock::new(|| ClassSession.new_std(errno::ErrCannotMigrateSession));

/// Default token lifetime (`tokenLifetime = time.Minute`).
pub const TOKEN_LIFETIME: GoDuration = time::MINUTE;

/// Default interval for reloading the signing certificate (`LoadCertInterval = 10 * time.Minute`).
pub const LOAD_CERT_INTERVAL: StdDuration = StdDuration::from_secs(10 * 60);

/// Duration an old certificate remains valid after rotation (`oldCertValidTime = 15 * time.Minute`).
pub const OLD_CERT_VALID_TIME: StdDuration = StdDuration::from_secs(15 * 60);

const LOAD_PLUS_OLD_VALID: GoDuration = 25 * time::MINUTE;

// Standard X.509 OIDs.
const OID_RSA_ENCRYPTION: &str = "1.2.840.113549.1.1.1";
const OID_RSASSA_PSS: &str = "1.2.840.113549.1.1.10";
const OID_SHA256_WITH_RSA: &str = "1.2.840.113549.1.1.11";
const OID_SHA384_WITH_RSA: &str = "1.2.840.113549.1.1.12";
const OID_SHA512_WITH_RSA: &str = "1.2.840.113549.1.1.13";
const OID_SHA256: &str = "2.16.840.1.101.3.4.2.1";
const OID_SHA384: &str = "2.16.840.1.101.3.4.2.2";
const OID_SHA512: &str = "2.16.840.1.101.3.4.2.3";
const OID_ED25519: &str = "1.3.101.112";
const OID_EC_PUBLIC_KEY: &str = "1.2.840.10045.2.1";
const OID_PRIME256V1: &str = "1.2.840.10045.3.1.7";
const OID_SECP384R1: &str = "1.3.132.0.34";
const OID_SECP521R1: &str = "1.3.132.0.35";

/// `sessionstates.SessionToken`: token used to authenticate migrated / shadow sessions.
// go-fix: release-8.5 commit abefcc607a06 (upstream PR `73253` / `72996`, tidb-rs #678, R46)
#[derive(Clone, Debug, PartialEq)]
pub struct SessionToken {
    /// `json:"username"`
    pub username: String,
    /// `json:"hostname,omitempty"` — omitted when empty so re-marshalling hostless tokens from
    /// older servers preserves the original signed payload byte-for-byte.
    pub hostname: String,
    /// `json:"sign-time"`
    pub sign_time: Time,
    /// `json:"expire-time"`
    pub expire_time: Time,
    /// `json:"signature,omitempty"`
    pub signature: Vec<u8>,
}

const SESSION_TOKEN_FIELDS: &[&str] = &[
    "username",
    "hostname",
    "sign-time",
    "expire-time",
    "signature",
];

impl SessionToken {
    /// Serializes this token in exact Go `encoding/json.Marshal` format so signatures match Go
    /// byte-for-byte across timezones, nanosecond precision, optional `hostname`, and HTML-escaped
    /// strings.
    // glue: Go encoding/json.Marshal for sessionstates.SessionToken
    pub fn marshal_json(&self) -> Result<Vec<u8>, Error> {
        let sign_str = self
            .sign_time
            .append_strict_rfc3339()
            .map_err(|e| errors::new(format!("Time.MarshalJSON: {e}")))?;
        let expire_str = self
            .expire_time
            .append_strict_rfc3339()
            .map_err(|e| errors::new(format!("Time.MarshalJSON: {e}")))?;

        let mut out = String::with_capacity(
            128 + self.username.len() + self.hostname.len() + self.signature.len() * 2,
        );
        out.push_str("{\"username\":");
        json::append_string(&mut out, &self.username);
        if !self.hostname.is_empty() {
            out.push_str(",\"hostname\":");
            json::append_string(&mut out, &self.hostname);
        }
        out.push_str(",\"sign-time\":\"");
        out.push_str(&sign_str);
        out.push_str("\",\"expire-time\":\"");
        out.push_str(&expire_str);
        out.push('"');
        if !self.signature.is_empty() {
            out.push_str(",\"signature\":\"");
            out.push_str(&BASE64_STANDARD.encode(&self.signature));
            out.push('"');
        }
        out.push('}');
        Ok(out.into_bytes())
    }

    /// Parses a JSON-encoded [`SessionToken`] following Go `encoding/json.Unmarshal` semantics.
    // glue: Go encoding/json.Unmarshal for sessionstates.SessionToken
    pub fn unmarshal_json(data: &[u8]) -> Result<Self, Error> {
        let raw = json::unmarshal_raw(data).map_err(errors::new)?;
        let mut username = String::new();
        let mut hostname = String::new();
        let mut sign_time = Time::default();
        let mut expire_time = Time::default();
        let mut signature: Option<Vec<u8>> = None;
        let mut d = Decoder::with_source(data);
        d.object(
            &raw,
            "SessionToken",
            "sessionstates.SessionToken",
            SESSION_TOKEN_FIELDS,
            |d, idx, v| match idx {
                0 => d.string(v, &mut username),
                1 => d.string(v, &mut hostname),
                2 => decode_go_time(d, v, &mut sign_time),
                3 => decode_go_time(d, v, &mut expire_time),
                4 => d.bytes(v, &mut signature, "[]uint8", "uint8"),
                _ => {}
            },
        );
        d.finish().map_err(|e| errors::new(e.to_string()))?;
        Ok(Self {
            username,
            hostname,
            sign_time,
            expire_time,
            signature: signature.unwrap_or_default(),
        })
    }
}

// glue: decodes a Go time.Time JSON string into tidb_base::gostd::time::Time
fn decode_go_time(d: &mut Decoder, v: &Raw, dst: &mut Time) {
    match v {
        Raw::Null => {}
        Raw::String(s, _) => match Time::parse_strict_rfc3339(s) {
            Ok(t) => *dst = t,
            Err(e) => {
                *dst = Time::default();
                d.fail(DecodeError::Other(e));
            }
        },
        _ => d.fail(DecodeError::Other(
            "Time.UnmarshalJSON: input is not a JSON string".to_owned(),
        )),
    }
}

/// Verification algorithm dispatched solely from the X.509 certificate.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum VerifyAlg {
    Ed25519,
    RsaPkcs1Sha256,
    RsaPkcs1Sha384,
    RsaPkcs1Sha512,
    RsaPssSha256,
    RsaPssSha384,
    RsaPssSha512,
    EcdsaP256Sha256,
    EcdsaP384Sha256,
    EcdsaP521Sha256,
}

/// Computes the 66-byte left-zero-padded big-endian `SHA-256` prehash for P-521, matching Go's
/// `crypto/ecdsa.hashToInt(sha256.Sum256(content), elliptic.P521())` (`ecdsa::hazmat::bits2field`
/// rejects inputs shorter than `FieldBytesSize / 2 = 33` bytes, and copies 66-byte inputs verbatim).
// glue: Go crypto/ecdsa hashToInt big-endian mapping for P-521 + SHA-256
fn p521_sha256_prehash(content: &[u8]) -> [u8; 66] {
    let digest = Sha256::digest(content);
    let mut padded = [0u8; 66];
    padded[34..].copy_from_slice(&digest);
    padded
}

impl VerifyAlg {
    // glue: verifies a signature against raw public key bytes from SubjectPublicKeyInfo
    fn verify(self, pub_key_bytes: &[u8], content: &[u8], sig: &[u8]) -> Result<(), Error> {
        match self {
            Self::EcdsaP384Sha256 => {
                let vk = P384VerifyingKey::from_sec1_bytes(pub_key_bytes)
                    .map_err(|_| errors::new("x509: invalid ECDSA P-384 public key"))?;
                let der_sig = P384DerSignature::from_bytes(sig).map_err(|_| {
                    errors::new("x509: session token signature verification failed")
                })?;
                let digest = Sha256::digest(content);
                vk.verify_prehash(&digest, &der_sig)
                    .map_err(|_| errors::new("x509: session token signature verification failed"))
            }
            Self::EcdsaP521Sha256 => {
                let vk = P521VerifyingKey::from_sec1_bytes(pub_key_bytes)
                    .map_err(|_| errors::new("x509: invalid ECDSA P-521 public key"))?;
                let parsed_sig = P521Signature::from_der(sig).map_err(|_| {
                    errors::new("x509: session token signature verification failed")
                })?;
                let padded = p521_sha256_prehash(content);
                vk.verify_prehash(&padded, &parsed_sig)
                    .map_err(|_| errors::new("x509: session token signature verification failed"))
            }
            _ => {
                let alg: &'static dyn signature::VerificationAlgorithm = match self {
                    Self::Ed25519 => &ED25519,
                    Self::RsaPkcs1Sha256 => &RSA_PKCS1_2048_8192_SHA256,
                    Self::RsaPkcs1Sha384 => &RSA_PKCS1_2048_8192_SHA384,
                    Self::RsaPkcs1Sha512 => &RSA_PKCS1_2048_8192_SHA512,
                    Self::RsaPssSha256 => &RSA_PSS_2048_8192_SHA256,
                    Self::RsaPssSha384 => &RSA_PSS_2048_8192_SHA384,
                    Self::RsaPssSha512 => &RSA_PSS_2048_8192_SHA512,
                    Self::EcdsaP256Sha256 => &ECDSA_P256_SHA256_ASN1,
                    Self::EcdsaP384Sha256 | Self::EcdsaP521Sha256 => unreachable!(),
                };
                UnparsedPublicKey::new(alg, pub_key_bytes)
                    .verify(content, sig)
                    .map_err(|_| errors::new("x509: session token signature verification failed"))
            }
        }
    }
}

enum SigningKey {
    Ed25519(Ed25519KeyPair),
    Rsa(RsaKeyPair),
    EcdsaP256(EcdsaKeyPair),
    EcdsaP384(P384SigningKey),
    EcdsaP521(P521SigningKey),
}

impl SigningKey {
    // glue: signs content according to the certificate's VerifyAlg (fixed SHA-256 on all ECDSA curves)
    fn sign(&self, alg: VerifyAlg, content: &[u8]) -> Result<Vec<u8>, Error> {
        let rng = SystemRandom::new();
        match (self, alg) {
            (Self::Ed25519(kp), VerifyAlg::Ed25519) => Ok(kp.sign(content).as_ref().to_vec()),
            (
                Self::Rsa(kp),
                VerifyAlg::RsaPkcs1Sha256
                | VerifyAlg::RsaPkcs1Sha384
                | VerifyAlg::RsaPkcs1Sha512
                | VerifyAlg::RsaPssSha256
                | VerifyAlg::RsaPssSha384
                | VerifyAlg::RsaPssSha512,
            ) => {
                let padding: &'static dyn signature::RsaEncoding = match alg {
                    VerifyAlg::RsaPkcs1Sha256 => &RSA_PKCS1_SHA256,
                    VerifyAlg::RsaPkcs1Sha384 => &RSA_PKCS1_SHA384,
                    VerifyAlg::RsaPkcs1Sha512 => &RSA_PKCS1_SHA512,
                    VerifyAlg::RsaPssSha256 => &RSA_PSS_SHA256,
                    VerifyAlg::RsaPssSha384 => &RSA_PSS_SHA384,
                    VerifyAlg::RsaPssSha512 => &RSA_PSS_SHA512,
                    _ => unreachable!(),
                };
                let mut sig = vec![0u8; kp.public().modulus_len()];
                kp.sign(padding, &rng, content, &mut sig)
                    .map_err(|_| errors::new("RSA session token signing failed"))?;
                Ok(sig)
            }
            (Self::EcdsaP256(kp), VerifyAlg::EcdsaP256Sha256) => {
                let sig = kp
                    .sign(&rng, content)
                    .map_err(|_| errors::new("ECDSA P-256 session token signing failed"))?;
                Ok(sig.as_ref().to_vec())
            }
            (Self::EcdsaP384(sk), VerifyAlg::EcdsaP384Sha256) => {
                let digest = Sha256::digest(content);
                let sig: P384DerSignature = sk
                    .sign_prehash(&digest)
                    .map_err(|_| errors::new("ECDSA P-384 session token signing failed"))?;
                Ok(sig.as_bytes().to_vec())
            }
            (Self::EcdsaP521(sk), VerifyAlg::EcdsaP521Sha256) => {
                let padded = p521_sha256_prehash(content);
                let sig: P521Signature = sk
                    .sign_prehash(&padded)
                    .map_err(|_| errors::new("ECDSA P-521 session token signing failed"))?;
                Ok(sig.to_der().as_bytes().to_vec())
            }
            _ => Err(errors::new(
                "signing key type does not match certificate algorithm",
            )),
        }
    }
}

struct CachedSigningCert {
    verify_alg: VerifyAlg,
    pub_key_bytes: Vec<u8>,
    signing_key: Option<SigningKey>,
    expire_time: Time,
}

struct CertStoreInner {
    cert_path: String,
    key_path: String,
    certs: Vec<CachedSigningCert>,
}

/// Global session-token certificate store (Go `sessionstates.globalSigningCert`).
pub static GLOBAL_SESSION_TOKEN_CERT: LazyLock<Arc<SessionTokenCertStore>> =
    LazyLock::new(|| Arc::new(SessionTokenCertStore::new()));

/// Thread-safe certificate store for `tidb_session_token` verification and optional signing.
///
/// Mirrors Go `sessionstates.signingCert`, extended so read-only nodes can load and rotate
/// `cert_path` alone (without a private key) for token verification.
pub struct SessionTokenCertStore {
    inner: RwLock<CertStoreInner>,
}

impl SessionTokenCertStore {
    /// Creates an empty [`SessionTokenCertStore`] with no paths or loaded certificates.
    // glue: constructor
    pub fn new() -> Self {
        Self {
            inner: RwLock::new(CertStoreInner {
                cert_path: String::new(),
                key_path: String::new(),
                certs: Vec::new(),
            }),
        }
    }

    /// Configures both `cert_path` and `key_path` under one lock and triggers an initial load if
    /// `cert_path` is non-empty.
    // glue: combined path setter avoiding a double load on startup
    pub fn configure_paths(&self, cert_path: &str, key_path: &str) {
        let mut inner = self.inner.write();
        if inner.cert_path != cert_path || inner.key_path != key_path {
            inner.cert_path = cert_path.to_owned();
            inner.key_path = key_path.to_owned();
            Self::check_and_load_cert(&mut inner, get_now());
        }
    }

    /// Sets `cert_path` and loads the certificate if changed.
    // go: signingCert.setCertPath L1
    pub fn set_cert_path(&self, cert_path: &str) {
        let mut inner = self.inner.write();
        if inner.cert_path != cert_path {
            inner.cert_path = cert_path.to_owned();
            Self::check_and_load_cert(&mut inner, get_now());
        }
    }

    /// Sets `key_path` and reloads the certificate / keypair if changed.
    // go: signingCert.setKeyPath L1
    pub fn set_key_path(&self, key_path: &str) {
        let mut inner = self.inner.write();
        if inner.key_path != key_path {
            inner.key_path = key_path.to_owned();
            Self::check_and_load_cert(&mut inner, get_now());
        }
    }

    /// Acquires the write lock and reloads the signing certificate from disk.
    // go: signingCert.lockAndLoad L1
    pub fn lock_and_load(&self) {
        let mut inner = self.inner.write();
        Self::check_and_load_cert(&mut inner, get_now());
    }

    /// Reloads the configured certificate (and optional private key) from disk, returning any I/O
    /// or parse error directly to the caller.
    // glue: explicit Result-returning reload entry point
    pub fn reload_from_disk(&self) -> Result<(), Error> {
        let mut inner = self.inner.write();
        Self::load_cert(&mut inner, get_now())
    }

    /// Spawns a periodic certificate reload loop on `runtime` (`ControlRuntime::handle()`),
    /// matching Go `Domain.LoadSigningCertLoop`.
    // glue: periodic reload loop on ControlRuntime
    pub fn start_reload_loop(
        self: &Arc<Self>,
        runtime: &tokio::runtime::Handle,
        cancel: CancellationToken,
        interval: StdDuration,
    ) {
        if interval.is_zero() {
            return;
        }
        let store = Arc::clone(self);
        runtime.spawn(async move {
            let mut ticker = tokio::time::interval(interval);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            // Skip immediate first tick (initial load already ran in configure_paths).
            ticker.tick().await;
            loop {
                tokio::select! {
                    () = cancel.cancelled() => break,
                    _ = ticker.tick() => {
                        store.lock_and_load();
                    }
                }
            }
        });
    }

    /// Validates `token_bytes` for the matched privilege account `(username, hostname)` against
    /// the current wall clock.
    // glue: instance-level ValidateSessionToken for dependency injection and tests
    pub fn validate_token(
        &self,
        token_bytes: &[u8],
        username: &str,
        hostname: &str,
    ) -> Result<(), Error> {
        self.validate_token_at(token_bytes, username, hostname, get_now())
    }

    /// Validates `token_bytes` for the matched privilege account `(username, hostname)` at an
    /// explicit `now` timestamp.
    // go-fix: release-8.5 commit abefcc607a06 (upstream PR `73253` / `72996`, tidb-rs #678, R46)
    // glue: deterministic ValidateSessionToken helper for tests
    pub fn validate_token_at(
        &self,
        token_bytes: &[u8],
        username: &str,
        hostname: &str,
        now: Time,
    ) -> Result<(), Error> {
        let mut token = SessionToken::unmarshal_json(token_bytes)?;
        let signature = std::mem::take(&mut token.signature);
        let canonical_bytes = token.marshal_json()?;
        if let Err(err) = self.check_signature(&canonical_bytes, &signature, &now) {
            return Err(ErrCannotMigrateSession.gen_with_stack_by_args(go_args!(err.to_string())));
        }
        if now.after(&token.expire_time) {
            return Err(ErrCannotMigrateSession.gen_with_stack_by_args(go_args!(
                "token expired",
                token
                    .expire_time
                    .append_strict_rfc3339()
                    .unwrap_or_default()
            )));
        }
        if token.sign_time.add(TOKEN_LIFETIME).before(&now) {
            return Err(ErrCannotMigrateSession.gen_with_stack_by_args(go_args!(
                "token lifetime is too long",
                token.sign_time.append_strict_rfc3339().unwrap_or_default()
            )));
        }
        // Privilege records identify accounts by exact username and matched host.
        if username != token.username {
            return Err(ErrCannotMigrateSession.gen_with_stack_by_args(go_args!(
                "username does not match",
                username.to_owned(),
                token.username
            )));
        }
        // Older servers issue tokens without a hostname. Allow those tokens during rolling
        // upgrades, and enforce matched-host binding whenever the token carries a hostname.
        if !token.hostname.is_empty() && hostname != token.hostname {
            return Err(ErrCannotMigrateSession.gen_with_stack_by_args(go_args!(
                "hostname does not match",
                hostname.to_owned(),
                token.hostname
            )));
        }
        Ok(())
    }

    /// Creates and signs a new [`SessionToken`] bound to `(username, hostname)` when a private
    /// key is configured.
    // glue: instance-level CreateSessionToken for tests and future outbound migration
    pub fn create_token(&self, username: &str, hostname: &str) -> Result<SessionToken, Error> {
        self.create_token_at(username, hostname, get_now())
    }

    /// Creates and signs a new [`SessionToken`] bound to `(username, hostname)` at an explicit
    /// `now` timestamp.
    // glue: deterministic CreateSessionToken helper for tests
    pub fn create_token_at(
        &self,
        username: &str,
        hostname: &str,
        now: Time,
    ) -> Result<SessionToken, Error> {
        let mut token = SessionToken {
            username: username.to_owned(),
            hostname: hostname.to_owned(),
            sign_time: now.clone(),
            expire_time: now.add(TOKEN_LIFETIME),
            signature: Vec::new(),
        };
        let token_bytes = token.marshal_json()?;
        match self.sign(&token_bytes) {
            Ok(sig) => {
                token.signature = sig;
                Ok(token)
            }
            Err(err) => {
                Err(ErrCannotMigrateSession.gen_with_stack_by_args(go_args!(err.to_string())))
            }
        }
    }

    /// Reloads certificate from disk with an explicit `now` timestamp (for rotation tests).
    #[cfg(test)]
    fn reload_at(&self, now: Time) -> Result<(), Error> {
        let mut inner = self.inner.write();
        Self::load_cert(&mut inner, now)
    }

    // go: signingCert.checkAndLoadCert L2 (read-only nodes load cert_path even when key_path is empty)
    fn check_and_load_cert(inner: &mut CertStoreInner, now: Time) {
        if inner.cert_path.is_empty() {
            return;
        }
        if let Err(err) = Self::load_cert(inner, now) {
            tidb_base::log_warn!(
                "loading signing cert failed",
                "cert path" => inner.cert_path.as_str(),
                "key path" => inner.key_path.as_str(),
                "error" => &err,
            );
        } else {
            tidb_base::log_info!(
                "signing cert is loaded successfully",
                "cert path" => inner.cert_path.as_str(),
                "key path" => inner.key_path.as_str(),
            );
        }
    }

    // go: signingCert.loadCert L2 (supports cert-only loading without private key; dispatches strictly from cert public key / curve and RSA SignatureAlgorithm)
    fn load_cert(inner: &mut CertStoreInner, now: Time) -> Result<(), Error> {
        if inner.cert_path.is_empty() {
            return Err(errors::new("session-token-signing-cert path is empty"));
        }
        let cert_pem_bytes = std::fs::read(&inner.cert_path).map_err(|e| {
            errors::new(format!(
                "load x509 failed, cert path: {}: {e}",
                inner.cert_path
            ))
        })?;
        let (_, pem) = parse_x509_pem(&cert_pem_bytes).map_err(|e| {
            errors::new(format!(
                "parse x509 PEM failed, cert path: {}: {e}",
                inner.cert_path
            ))
        })?;
        let (_, cert) = parse_x509_certificate(&pem.contents).map_err(|e| {
            errors::new(format!(
                "parse x509 cert failed, cert path: {}: {e}",
                inner.cert_path
            ))
        })?;

        let (verify_alg, pub_key_bytes) = extract_cert_verify_key(&cert)?;

        let signing_key = if inner.key_path.is_empty() {
            None
        } else {
            let key_pem_bytes = std::fs::read(&inner.key_path).map_err(|e| {
                errors::new(format!(
                    "load x509 key failed, key path: {}: {e}",
                    inner.key_path
                ))
            })?;
            Some(load_signing_key(
                verify_alg,
                &pub_key_bytes,
                &key_pem_bytes,
            )?)
        };

        // Rotate certs, keeping expire_time in descending order.
        let mut new_certs = Vec::with_capacity(inner.certs.len() + 1);
        new_certs.push(CachedSigningCert {
            verify_alg,
            pub_key_bytes,
            signing_key,
            expire_time: now.add(LOAD_PLUS_OLD_VALID),
        });
        for old in inner.certs.drain(..) {
            if now.after(&old.expire_time) {
                break;
            }
            new_certs.push(old);
        }
        inner.certs = new_certs;
        Ok(())
    }

    // go: signingCert.sign L2 (fixed SHA-256 ECDSA across P-256/P-384/P-521; go-fix commit abefcc607a06, tidb-rs #678, R46)
    fn sign(&self, content: &[u8]) -> Result<Vec<u8>, Error> {
        let inner = self.inner.read();
        let Some(latest) = inner.certs.first() else {
            return Err(errors::new("no certificate or key file to sign the data"));
        };
        let Some(signing_key) = latest.signing_key.as_ref() else {
            return Err(errors::new(
                "no private key configured to sign session token (cert-only verification mode)",
            ));
        };
        signing_key.sign(latest.verify_alg, content)
    }

    // go: signingCert.checkSignature L2 (cert-only public-key/curve dispatch; fixed SHA-256 ECDSA across P-256/P-384/P-521; rejects legacy raw-JSON ECDSA; go-fix commit abefcc607a06, tidb-rs #678, R46)
    fn check_signature(&self, content: &[u8], signature: &[u8], now: &Time) -> Result<(), Error> {
        let inner = self.inner.read();
        let mut last_err: Option<Error> = None;
        for cert in &inner.certs {
            // expire_time is in descending order.
            if now.after(&cert.expire_time) {
                break;
            }
            match cert
                .verify_alg
                .verify(&cert.pub_key_bytes, content, signature)
            {
                Ok(()) => return Ok(()),
                Err(err) => last_err = Some(err),
            }
        }
        match last_err {
            Some(err) => Err(err),
            None => Err(errors::new(format!(
                "no valid certificate to check the signature, cached certificates: {}",
                inner.certs.len()
            ))),
        }
    }
}

impl Default for SessionTokenCertStore {
    // glue: Default impl
    fn default() -> Self {
        Self::new()
    }
}

/// Creates a signed session token bound to `(username, hostname)` using
/// [`GLOBAL_SESSION_TOKEN_CERT`].
// go: CreateSessionToken L1
// go-fix: release-8.5 commit abefcc607a06 (upstream PR `73253` / `72996`, tidb-rs #678, R46)
pub fn create_session_token(username: &str, hostname: &str) -> Result<SessionToken, Error> {
    GLOBAL_SESSION_TOKEN_CERT.create_token(username, hostname)
}

/// Validates a JSON-encoded session token for the matched privilege account `(username, hostname)`
/// using [`GLOBAL_SESSION_TOKEN_CERT`].
// go: ValidateSessionToken L1
// go-fix: release-8.5 commit abefcc607a06 (upstream PR `73253` / `72996`, tidb-rs #678, R46)
pub fn validate_session_token(
    token_bytes: &[u8],
    username: &str,
    hostname: &str,
) -> Result<(), Error> {
    GLOBAL_SESSION_TOKEN_CERT.validate_token(token_bytes, username, hostname)
}

/// Sets the signing certificate path on [`GLOBAL_SESSION_TOKEN_CERT`] and reloads immediately.
// go: SetCertPath L1
pub fn set_cert_path(cert_path: &str) {
    GLOBAL_SESSION_TOKEN_CERT.set_cert_path(cert_path);
}

/// Sets the signing private key path on [`GLOBAL_SESSION_TOKEN_CERT`] and reloads immediately.
// go: SetKeyPath L1
pub fn set_key_path(key_path: &str) {
    GLOBAL_SESSION_TOKEN_CERT.set_key_path(key_path);
}

/// Reloads the signing certificate on [`GLOBAL_SESSION_TOKEN_CERT`].
// go: ReloadSigningCert L1
pub fn reload_signing_cert() {
    GLOBAL_SESSION_TOKEN_CERT.lock_and_load();
}

/// Returns the current wall clock time (`time.Now()`).
// go: getNow L2 (failpoint mockNowOffset omitted; tests pass explicit Time via *_at helpers)
fn get_now() -> Time {
    time::now()
}

/// Extracts `(VerifyAlg, raw_public_key_bytes)` strictly from the X.509 certificate's
/// `SubjectPublicKeyInfo` (and `SignatureAlgorithm` for RSA only).
// glue: certificate-only algorithm dispatch for RSA, Ed25519, and curve-selected ECDSA
fn extract_cert_verify_key(cert: &X509Certificate<'_>) -> Result<(VerifyAlg, Vec<u8>), Error> {
    let key_oid = cert.subject_pki.algorithm.algorithm.to_id_string();
    let pub_key_bytes = cert.subject_pki.subject_public_key.data.as_ref().to_vec();

    match key_oid.as_str() {
        // Dispatched from the Ed25519 public key type alone (unlike Go's
        // `cert.CheckSignature(cert.SignatureAlgorithm, ...)`, which rejects an Ed25519 leaf key
        // in a certificate signed by an RSA CA).
        OID_ED25519 => Ok((VerifyAlg::Ed25519, pub_key_bytes)),
        OID_RSA_ENCRYPTION | OID_RSASSA_PSS => {
            let sig_oid = cert.signature_algorithm.algorithm.to_id_string();
            let alg = match sig_oid.as_str() {
                OID_SHA256_WITH_RSA => VerifyAlg::RsaPkcs1Sha256,
                OID_SHA384_WITH_RSA => VerifyAlg::RsaPkcs1Sha384,
                OID_SHA512_WITH_RSA => VerifyAlg::RsaPkcs1Sha512,
                OID_RSASSA_PSS => parse_rsassa_pss_hash(&cert.signature_algorithm)?,
                other => {
                    return Err(errors::new(format!(
                        "unsupported RSA certificate signature algorithm OID '{other}'"
                    )));
                }
            };
            Ok((alg, pub_key_bytes))
        }
        OID_EC_PUBLIC_KEY => {
            // Dispatch strictly from the subject public key's curve OID (never from the
            // certificate's SignatureAlgorithm, which belongs to the issuer), and always use
            // fixed SHA-256 across P-256, P-384, and P-521 (release-8.5 commit abefcc607a06,
            // upstream PR `73253` / `72996`, tidb-rs #678, R46).
            let params = cert
                .subject_pki
                .algorithm
                .parameters
                .as_ref()
                .ok_or_else(|| errors::new("ECDSA certificate missing curve OID parameter"))?;
            let curve_oid = params
                .clone()
                .oid()
                .map_err(|_| errors::new("ECDSA certificate curve parameter is not an OID"))?
                .to_id_string();
            let alg = match curve_oid.as_str() {
                OID_PRIME256V1 => VerifyAlg::EcdsaP256Sha256,
                OID_SECP384R1 => VerifyAlg::EcdsaP384Sha256,
                OID_SECP521R1 => VerifyAlg::EcdsaP521Sha256,
                other => {
                    return Err(errors::new(format!(
                        "unsupported ECDSA curve OID '{other}' in session token signing cert"
                    )));
                }
            };
            Ok((alg, pub_key_bytes))
        }
        other => Err(errors::new(format!(
            "unsupported public key algorithm OID '{other}' in session token signing cert"
        ))),
    }
}

/// Parses RFC 4055 `RSASSA-PSS-params` from a certificate's `AlgorithmIdentifier` to select the
/// RSA-PSS hash algorithm (`SHA-256`, `SHA-384`, or `SHA-512`).
// glue: ASN.1 parser for RSASSA-PSS-params hashAlgorithm
fn parse_rsassa_pss_hash(
    sig_alg: &x509_parser::x509::AlgorithmIdentifier<'_>,
) -> Result<VerifyAlg, Error> {
    let params = sig_alg
        .parameters
        .as_ref()
        .ok_or_else(|| errors::new("RSASSA-PSS certificate missing parameters"))?;
    // RSASSA-PSS-params ::= SEQUENCE { hashAlgorithm [0] HashAlgorithm DEFAULT sha1, ... }
    let seq = params
        .as_sequence()
        .map_err(|_| errors::new("RSASSA-PSS parameters are not an ASN.1 SEQUENCE"))?;
    let content = seq.content.as_ref();
    let (rest, hdr) = Header::from_der(content)
        .map_err(|_| errors::new("invalid ASN.1 header in RSASSA-PSS-params"))?;
    if !hdr.is_contextspecific() || hdr.tag() != Tag(0) {
        return Err(errors::new(
            "RSASSA-PSS parameters missing explicit [0] hashAlgorithm (SHA-1 default is unsupported)",
        ));
    }
    let len = hdr
        .length()
        .definite()
        .map_err(|_| errors::new("indefinite length in RSASSA-PSS hashAlgorithm"))?;
    if rest.len() < len {
        return Err(errors::new("truncated RSASSA-PSS hashAlgorithm"));
    }
    let hash_alg_der = &rest[..len];
    let (_, hash_alg) = x509_parser::x509::AlgorithmIdentifier::from_der(hash_alg_der)
        .map_err(|_| errors::new("invalid HashAlgorithm in RSASSA-PSS-params"))?;
    match hash_alg.algorithm.to_id_string().as_str() {
        OID_SHA256 => Ok(VerifyAlg::RsaPssSha256),
        OID_SHA384 => Ok(VerifyAlg::RsaPssSha384),
        OID_SHA512 => Ok(VerifyAlg::RsaPssSha512),
        other => Err(errors::new(format!(
            "unsupported RSASSA-PSS hash algorithm OID '{other}'"
        ))),
    }
}

/// Loads a PEM private key matching `verify_alg` and checks its public key matches `pub_key_bytes`.
// glue: private key loader for optional session token signing
fn load_signing_key(
    verify_alg: VerifyAlg,
    pub_key_bytes: &[u8],
    key_pem_bytes: &[u8],
) -> Result<SigningKey, Error> {
    let (_, pem) = parse_x509_pem(key_pem_bytes)
        .map_err(|e| errors::new(format!("parse private key PEM failed: {e}")))?;
    let label = pem.label.as_str();
    let der = pem.contents.as_slice();
    let rng = SystemRandom::new();

    match verify_alg {
        VerifyAlg::Ed25519 => {
            let kp = Ed25519KeyPair::from_pkcs8_maybe_unchecked(der)
                .map_err(|_| errors::new("failed to parse Ed25519 PKCS#8 private key"))?;
            if kp.public_key().as_ref() != pub_key_bytes {
                return Err(errors::new(
                    "Ed25519 private key does not match certificate public key",
                ));
            }
            Ok(SigningKey::Ed25519(kp))
        }
        VerifyAlg::RsaPkcs1Sha256
        | VerifyAlg::RsaPkcs1Sha384
        | VerifyAlg::RsaPkcs1Sha512
        | VerifyAlg::RsaPssSha256
        | VerifyAlg::RsaPssSha384
        | VerifyAlg::RsaPssSha512 => {
            let kp = if label == "RSA PRIVATE KEY" {
                RsaKeyPair::from_der(der)
            } else {
                RsaKeyPair::from_pkcs8(der).or_else(|_| RsaKeyPair::from_der(der))
            }
            .map_err(|_| errors::new("failed to parse RSA private key"))?;
            if kp.public_key().as_ref() != pub_key_bytes {
                return Err(errors::new(
                    "RSA private key does not match certificate public key",
                ));
            }
            Ok(SigningKey::Rsa(kp))
        }
        VerifyAlg::EcdsaP256Sha256 => {
            // OID 1.2.840.10045.3.1.7 (prime256v1)
            const P256_OID_DER: &[u8] =
                &[0x06, 0x08, 0x2a, 0x86, 0x48, 0xce, 0x3d, 0x03, 0x01, 0x07];
            let kp = if label == "EC PRIVATE KEY" {
                let wrapped = wrap_sec1_ec_key_in_pkcs8(der, P256_OID_DER);
                EcdsaKeyPair::from_pkcs8(&ECDSA_P256_SHA256_ASN1_SIGNING, &wrapped, &rng)
            } else {
                EcdsaKeyPair::from_pkcs8(&ECDSA_P256_SHA256_ASN1_SIGNING, der, &rng)
            }
            .map_err(|_| errors::new("failed to parse ECDSA P-256 private key"))?;
            if kp.public_key().as_ref() != pub_key_bytes {
                return Err(errors::new(
                    "ECDSA P-256 private key does not match certificate public key",
                ));
            }
            Ok(SigningKey::EcdsaP256(kp))
        }
        VerifyAlg::EcdsaP384Sha256 => {
            let sk = if label == "EC PRIVATE KEY" {
                p384::SecretKey::from_sec1_der(der)
                    .map_err(|_| errors::new("failed to parse ECDSA P-384 SEC1 private key"))?
            } else {
                p384::SecretKey::from_pkcs8_der(der)
                    .or_else(|_| p384::SecretKey::from_sec1_der(der))
                    .map_err(|_| errors::new("failed to parse ECDSA P-384 private key"))?
            };
            let expected_pk = p384::PublicKey::from_sec1_bytes(pub_key_bytes)
                .map_err(|_| errors::new("invalid ECDSA P-384 certificate public key"))?;
            if sk.public_key() != expected_pk {
                return Err(errors::new(
                    "ECDSA P-384 private key does not match certificate public key",
                ));
            }
            Ok(SigningKey::EcdsaP384(P384SigningKey::from(sk)))
        }
        VerifyAlg::EcdsaP521Sha256 => {
            let sk = if label == "EC PRIVATE KEY" {
                p521::SecretKey::from_sec1_der(der)
                    .map_err(|_| errors::new("failed to parse ECDSA P-521 SEC1 private key"))?
            } else {
                p521::SecretKey::from_pkcs8_der(der)
                    .or_else(|_| p521::SecretKey::from_sec1_der(der))
                    .map_err(|_| errors::new("failed to parse ECDSA P-521 private key"))?
            };
            let expected_pk = p521::PublicKey::from_sec1_bytes(pub_key_bytes)
                .map_err(|_| errors::new("invalid ECDSA P-521 certificate public key"))?;
            if sk.public_key() != expected_pk {
                return Err(errors::new(
                    "ECDSA P-521 private key does not match certificate public key",
                ));
            }
            let raw_bytes = p521::elliptic_curve::zeroize::Zeroizing::new(sk.to_bytes());
            let signing = P521SigningKey::from_bytes(&raw_bytes)
                .map_err(|_| errors::new("failed to initialize ECDSA P-521 signing key"))?;
            Ok(SigningKey::EcdsaP521(signing))
        }
    }
}

/// Wraps a SEC1 `ECPrivateKey` DER blob in an RFC 5958 PKCS#8 `PrivateKeyInfo` envelope so `ring`
/// can load OpenSSL / Go `EC PRIVATE KEY` files directly.
// glue: SEC1 -> PKCS#8 DER wrapper for ECDSA private keys
fn wrap_sec1_ec_key_in_pkcs8(sec1_der: &[u8], curve_oid_der: &[u8]) -> Vec<u8> {
    // AlgorithmIdentifier ::= SEQUENCE { OID id-ecPublicKey (1.2.840.10045.2.1), curveOid }
    const OID_EC_PUB_DER: &[u8] = &[0x06, 0x07, 0x2a, 0x86, 0x48, 0xce, 0x3d, 0x02, 0x01];
    let mut alg_id_body = Vec::with_capacity(OID_EC_PUB_DER.len() + curve_oid_der.len());
    alg_id_body.extend_from_slice(OID_EC_PUB_DER);
    alg_id_body.extend_from_slice(curve_oid_der);
    let alg_id = der_tlv(0x30, &alg_id_body);

    let version = &[0x02, 0x01, 0x00]; // INTEGER 0
    let priv_octet = der_tlv(0x04, sec1_der); // OCTET STRING

    let mut body = Vec::with_capacity(version.len() + alg_id.len() + priv_octet.len());
    body.extend_from_slice(version);
    body.extend_from_slice(&alg_id);
    body.extend_from_slice(&priv_octet);
    der_tlv(0x30, &body)
}

// glue: minimal ASN.1 DER TLV encoder
fn der_tlv(tag: u8, value: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(value.len() + 6);
    out.push(tag);
    let len = value.len();
    if len < 0x80 {
        out.push(len as u8);
    } else if len <= 0xff {
        out.push(0x81);
        out.push(len as u8);
    } else if len <= 0xffff {
        out.push(0x82);
        out.push((len >> 8) as u8);
        out.push(len as u8);
    } else {
        out.push(0x83);
        out.push((len >> 16) as u8);
        out.push((len >> 8) as u8);
        out.push(len as u8);
    }
    out.extend_from_slice(value);
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU64, Ordering};

    use tidb_base::mysql;
    use tidb_parser::auth::UserIdentity;

    use crate::cache::{Handle, MySQLPrivilege, UserRecord};
    use crate::privileges::UserPrivileges;

    // Go TiDB v8.5.8 hostless interop vectors (public certs and Go-signed tokens only).
    const GO_ED25519_CERT_PEM: &str = "-----BEGIN CERTIFICATE-----\nMIIBGjCBzaADAgECAgEBMAUGAytlcDAVMRMwEQYDVQQDEwpnby1lZDI1NTE5MB4X\nDTI1MDEwMTAwMDAwMFoXDTM1MDEwMTAwMDAwMFowFTETMBEGA1UEAxMKZ28tZWQy\nNTUxOTAqMAUGAytlcAMhAIBxN4MYBaBda3I7blebeL7fEL4p/L2yYXatOd/3lgQF\no0IwQDAOBgNVHQ8BAf8EBAMCAoQwDwYDVR0TAQH/BAUwAwEB/zAdBgNVHQ4EFgQU\nZDyw0qYGXI/i1l3Ejp2vZw6xes0wBQYDK2VwA0EAVch4Vt6TviXZ7LdwnTA8ZRWQ\nT/LwoR/bIHgqApaozuIQ2lIbMJEsAbFWKCzDfjEEDo0lReVZJkB1d3UzkqiRCA==\n-----END CERTIFICATE-----\n";
    const GO_ED25519_TOKEN_JSON: &str = "{\"username\":\"u\\u003ca\\u0026b\\u003e\",\"sign-time\":\"2026-12-02T23:30:00.123456+09:00\",\"expire-time\":\"2026-12-02T23:31:00.123456+09:00\",\"signature\":\"Zj6CVk7ieO++mWtBJ1911dke8CoZXJqO+vkYXR5m1IEWv+79nHQFY/0B71CSoIAwo7kSgAt6T3I18rTqcdydCQ==\"}";
    const GO_RSA_PKCS1_CERT_PEM: &str = "-----BEGIN CERTIFICATE-----\nMIIC+TCCAeGgAwIBAgIBATANBgkqhkiG9w0BAQsFADAeMRwwGgYDVQQDExNnby1y\nc2EtcGtjczEtc2hhMjU2MB4XDTI1MDEwMTAwMDAwMFoXDTM1MDEwMTAwMDAwMFow\nHjEcMBoGA1UEAxMTZ28tcnNhLXBrY3MxLXNoYTI1NjCCASIwDQYJKoZIhvcNAQEB\nBQADggEPADCCAQoCggEBAMhO0fNqGN458Sn7sQnkb4bgxO4EmVpPiYdUMd92yRoW\nLN0IQj+xiXw7844KqnWhHk1nvjH31UWqh1kES2O8bw7sv6QoDGB5zcDznOkdsD+q\nKUm7kwtU7RK2rVcarh0Jn+cf7xWLEbyRMvqijaGRez7TPYrwnuTN1DcY6LqKHxZO\nQpmLqEvZVpG5GeDHUTp4mewFEL4V2IKmmTDWUHTG9zALJ1Cm3CcQ1yzsQMmkzu4W\n7cG1Vkd67ZwGLsEcs117t30WOB+SPjPZjWd2kweFdtGpY6RXXpP3a1YDR5C1fmhx\nhQHE4KffSJZxTAAgAsjex7yxtBZlQg422WRm8seeHIkCAwEAAaNCMEAwDgYDVR0P\nAQH/BAQDAgKEMA8GA1UdEwEB/wQFMAMBAf8wHQYDVR0OBBYEFKdT7TR66s6or8u9\njzCDbhmbxh5xMA0GCSqGSIb3DQEBCwUAA4IBAQBvcZt82pRWlBgrXk28norXI7ed\nyaZEVXTWaWzyuV+gn5Aw8HljfeHmFtCHnkIcwbMnIGGLQcqZnWjz1K50bTONlAlB\nHQIZazpqV3qZKDsLbUuC1ODK62iqMwmgMXVZ2THOZBhsBTbHkYoV+w2S7NHGKu08\ngnACSbvbofn7tZkmfxi21ylKxfCdofbjYfdARzPvi4qkH6OSC6qSSLSIItuVr/cN\nAHiSHN9VsSLzmwMCaBCY0/hRFMoifBB2kSYReOeM3g7XHwSvL2DTTBr3BqlmB3yW\nkY8PY1WcG7rfn6Q9S0TBuJHspbRP6/53cqQnN+32yIALc24ub/cTYmwj89Gu\n-----END CERTIFICATE-----\n";
    const GO_RSA_PKCS1_TOKEN_JSON: &str = "{\"username\":\"root\",\"sign-time\":\"2026-12-02T14:30:00Z\",\"expire-time\":\"2026-12-02T14:31:00Z\",\"signature\":\"a+s4wtRqsvqD0YPeb0ue94HFzwTFQi5aEo0yFG9kz9hY3hfM6s3xTNh3Xgt6Pki08OnjjmZU7QfOhJkF3ULYI6FwXRTIrvnNPKdpRLOhWYp7Sx8M54RwEDh7ZEzWqTu+vKAD3r4J9qmqYjMmLutx00MgtRlEcO7m9IXX3wLmrqzm6JFVdzxSYwhE0v0h4qN9Q1GXRa33yxJRZfTmD/Cqte0hRGiTbDgBrQNFYYFCqAwbXo8ypGVsJY7zcdta/jUldzZ0tWckw0Ni0KJz8acLDNqbVRGZvfkam5g7tYYEbehkT2bxrLUAhbnNv3ChFEjhs+X2d5v9+cyp+uBYua7Tlg==\"}";
    const GO_RSA_PSS_CERT_PEM: &str = "-----BEGIN CERTIFICATE-----\nMIIDXTCCAhGgAwIBAgIBATBBBgkqhkiG9w0BAQowNKAPMA0GCWCGSAFlAwQCAgUA\noRwwGgYJKoZIhvcNAQEIMA0GCWCGSAFlAwQCAgUAogMCATAwHDEaMBgGA1UEAxMR\nZ28tcnNhLXBzcy1zaGEzODQwHhcNMjUwMTAxMDAwMDAwWhcNMzUwMTAxMDAwMDAw\nWjAcMRowGAYDVQQDExFnby1yc2EtcHNzLXNoYTM4NDCCASIwDQYJKoZIhvcNAQEB\nBQADggEPADCCAQoCggEBAMhO0fNqGN458Sn7sQnkb4bgxO4EmVpPiYdUMd92yRoW\nLN0IQj+xiXw7844KqnWhHk1nvjH31UWqh1kES2O8bw7sv6QoDGB5zcDznOkdsD+q\nKUm7kwtU7RK2rVcarh0Jn+cf7xWLEbyRMvqijaGRez7TPYrwnuTN1DcY6LqKHxZO\nQpmLqEvZVpG5GeDHUTp4mewFEL4V2IKmmTDWUHTG9zALJ1Cm3CcQ1yzsQMmkzu4W\n7cG1Vkd67ZwGLsEcs117t30WOB+SPjPZjWd2kweFdtGpY6RXXpP3a1YDR5C1fmhx\nhQHE4KffSJZxTAAgAsjex7yxtBZlQg422WRm8seeHIkCAwEAAaNCMEAwDgYDVR0P\nAQH/BAQDAgKEMA8GA1UdEwEB/wQFMAMBAf8wHQYDVR0OBBYEFKdT7TR66s6or8u9\njzCDbhmbxh5xMEEGCSqGSIb3DQEBCjA0oA8wDQYJYIZIAWUDBAICBQChHDAaBgkq\nhkiG9w0BAQgwDQYJYIZIAWUDBAICBQCiAwIBMAOCAQEAZv6QC96no9p4nKkp+O6F\nheXzJaP08+UV3FA2hnwQ8PjrHeXe1v9IkPYujDYyfCLTUaoQtQyCz2arR6duUDcK\ns/LhtxD1WH5sErdbUH7UIbmwExPCm0agoq8Hkqt+fUp5vRSpk65vF2Xw94nCfuHG\nBH8fi1uKCXVG1nXTkcxO2HeP9Bo49y7u7JE9xlgyeawTMiWvswJ1cJTcJ3aC+HgP\naDuLBFCGggEFgN1K6OzeNTB5uO6judyu/jC46/Zg9qt3sSZl/xIJR2XD5U0QHadE\nFa8XMZiXhtlx61aIWyZMf842hSWYENeD5MJQlOsQABmOTczr6BQBX5Y8jkwHGpcw\ntA==\n-----END CERTIFICATE-----\n";
    const GO_RSA_PSS_TOKEN_JSON: &str = "{\"username\":\"AdminUser\",\"sign-time\":\"2026-12-02T23:30:00.123456+09:00\",\"expire-time\":\"2026-12-02T23:31:00.123456+09:00\",\"signature\":\"BSyJ7ZOHWroMsDuoz+waco0nVS8+ipF4kr3j56DDyBQagXpGsKGBvuU6YFoYgnRxicEWRxOEvHWttkykIF2dSADcBTXNXcW2WA+OcV6GDGH1JtmdmcpDeolOucHeXONHJ/EsUj+VG45QBUImIiBXsuOLBZZAQ2I+Z6tq/uWqUmGrlmKxBymwGSGw0JfUVDWitKIP3J6w0CtClj17y9Zb+3IsENNf+sMZAMTDSrbNTRA8o1oYEPNuZFlCdFFeRzDbWhyZ9NbDgtK3eeiPZSRvX2XxWOk09RPbyCcaFYr9EwiOj1yvZ1L7HpkF86S93s4zDlDLdrGiikzlIethBjl/yw==\"}";
    const GO_RSA_PKCS1_DER_B64: &str = "MIIEoQIBAAKCAQEAyE7R82oY3jnxKfuxCeRvhuDE7gSZWk+Jh1Qx33bJGhYs3QhCP7GJfDvzjgqqdaEeTWe+MffVRaqHWQRLY7xvDuy/pCgMYHnNwPOc6R2wP6opSbuTC1TtEratVxquHQmf5x/vFYsRvJEy+qKNoZF7PtM9ivCe5M3UNxjouoofFk5CmYuoS9lWkbkZ4MdROniZ7AUQvhXYgqaZMNZQdMb3MAsnUKbcJxDXLOxAyaTO7hbtwbVWR3rtnAYuwRyzXXu3fRY4H5I+M9mNZ3aTB4V20aljpFdek/drVgNHkLV+aHGFAcTgp99IlnFMACACyN7HvLG0FmVCDjbZZGbyx54ciQIDAQABAoH/LG/u5giJEd5WFN/KTE0I/inEsp8mbw66hZqsfpdFilfcpOXX3kl7w/llimzk+hkTwzLN7VC+cmapEupTvaBxN95oTTeeFItJV+YUvTi1kY11Di0TK2eRU9wYdR/6iUp2Asdz824KDoSjYLBW8EwPbIhV+46AhW4baHYDuJw7LtG3prsB38whPVxgC0DC+KmYjxwIyhb2MWHXD4Ob8W7n58b3QiXa57UTgmqfJO3vAvExw7tp1ZghgX4sGxxyt38zETQLk6dVPN50dkrZ/3n9cw9ulxP1va9efyUDmWXb6uHcyIO/rqilBNDl6L9M/wGulw5N9/tLw35oyqUHGskBAoGBANxeXIjI2cUpEsRNVoN+YzbmjdHYOwi68Kkv2+B+Pq09Iz3uZv8PcFrxP+bQ3EP6U0Q9O0TzgNccZCg7GKueLb9tR7GQQMs25CpHk3el0RexgcpvUWzaD+Sn6GxerVK9ZjuiZRXw7Ivo31CYo+Y8+NdIl50fdS/nL+ASidJCoafhAoGBAOiyF8rfRh3o2OBrThXu3TR7DurMHYbZ5phdG8o640beQ0P/MQ1ZU8j5GkYw5eEsb5Ot/495ZuSejPA9ZNr7FXUha6EK2MXbkAfKmtC1P4oMV9njm8pI8ydbbgr7BD1dZ6x+KQMuqSRoMOZCsPIGtGhm0/9iJAlaVe6NTqGSa2mpAoGAFiYZ0Nm3IZzmOPq49lBusmbr3CqKjG8VnzujMuYdcJYTg7cBfSNVHJ7g2FcnvGFdmx84ZM7ApV5CJtUBvsYQPQxDx3IDQSmMNz+ob78ny+TYcbtMiM9GB6pkrve5HfbRXq8Mz+6+J7XJNDWTS6HXNPQj4PP3eFAZPMFAPvTZgKECgYBX0ve14wUUvtA0C2viTVABwbxElBtEzTMCKIoXjpg/JB4hKMy7rA46WQI4obXxgZLvGwnMfdZ+zPSGq7VIDOHxXla/5lcgfhjjR+2cffvoP3Zcz1H6TAQxw4lJ7amQ+5LogIk8IT1Hd2eVUHB2OF+Y086JoeHWAdlS+tRFmPyfWQKBgQCM/mcowk7DDNjZ04IVg0nDgE2GQ6nx/Coch2jXvTKjhOnpBIlmoHM5lwMcjZKKCupL2cllLNdJ3Hnp7O8OUMfv05bgg8tlDPEuXbgtHJMK8dQinZjdi0XLiBNxPfLsBDEU4zadeWMXvT2Xp1g2EpPJBgXbADS1hlKGfpF4T9UjEg==";

    // Fixed-Go (release-8.5 commit abefcc607a06, upstream PR `73253` / `72996`) interop vectors:
    // fixed SHA-256 ECDSA on P-256 / P-384 / P-521 (with hostname, hostless, and legacy raw-JSON)
    // plus hostname-bound RSA PKCS1v15 and Ed25519.
    const GO_ECDSA_P256_CERT_PEM: &str = "-----BEGIN CERTIFICATE-----\nMIIBYTCCAQegAwIBAgIBATAKBggqhkjOPQQDAjAYMRYwFAYDVQQDEw1nby1lY2Rz\nYS1QMjU2MB4XDTI1MDEwMTAwMDAwMFoXDTM1MDEwMTAwMDAwMFowGDEWMBQGA1UE\nAxMNZ28tZWNkc2EtUDI1NjBZMBMGByqGSM49AgEGCCqGSM49AwEHA0IABLc70uu3\n7+I0I+XRxlFSD8bSeUDyEU/JW0l7inWnnhvuVGaWhK/49mce2uLddnASZhT0Kqee\n2Bt9k/bXOCq34majQjBAMA4GA1UdDwEB/wQEAwIChDAPBgNVHRMBAf8EBTADAQH/\nMB0GA1UdDgQWBBRojfhSGnFPa9QLQC9kNgYBLFYm6DAKBggqhkjOPQQDAgNIADBF\nAiEAuIYuGfutJX14Mr3+/uVmLs4NGGACWNyKCgSmdjUaN9sCICYcK0K0Z03+HPYj\nHBrBGwcNrBnOTxpJDVM3ZVzRP3UT\n-----END CERTIFICATE-----\n";
    const GO_ECDSA_P256_PKCS8_KEY_DER_B64: &str = "MIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQgKGJRYwanFZUIRI1Pprn9b7RFwRE4WK49GrKV5SJ80TChRANCAAS3O9Lrt+/iNCPl0cZRUg/G0nlA8hFPyVtJe4p1p54b7lRmloSv+PZnHtri3XZwEmYU9CqnntgbfZP21zgqt+Jm";
    const GO_ECDSA_P256_SEC1_KEY_DER_B64: &str = "MHcCAQEEIChiUWMGpxWVCESNT6a5/W+0RcEROFiuPRqyleUifNEwoAoGCCqGSM49AwEHoUQDQgAEtzvS67fv4jQj5dHGUVIPxtJ5QPIRT8lbSXuKdaeeG+5UZpaEr/j2Zx7a4t12cBJmFPQqp57YG32T9tc4KrfiZg==";
    const GO_ECDSA_P256_FIXED_TOKEN_JSON: &str = "{\"username\":\"ec_user_256\",\"hostname\":\"%\",\"sign-time\":\"2026-12-03T02:30:00Z\",\"expire-time\":\"2026-12-03T02:31:00Z\",\"signature\":\"MEUCIErihhCSqgnUxb1re4BQkAOje/eKHWJBHHnycjnduEoNAiEAzgpjMFiXvzvKurtDM6TfLuk43fn0RLzFLPKZg5Da91A=\"}";
    const GO_ECDSA_P256_HOSTLESS_TOKEN_JSON: &str = "{\"username\":\"ec_user_256\",\"sign-time\":\"2026-12-03T02:30:00Z\",\"expire-time\":\"2026-12-03T02:31:00Z\",\"signature\":\"MEYCIQCVCvIZyCHo4RSJzaYoDJQ5veCp9IpHDv+XDznWaL1fTwIhAIJa4kt0Sn4ZzE1anIDe6P+M2L1sIIY6mtiITHyMiCwl\"}";
    const GO_ECDSA_P256_LEGACY_RAW_TOKEN_JSON: &str = "{\"username\":\"ec_user_256\",\"sign-time\":\"2026-12-03T02:30:00Z\",\"expire-time\":\"2026-12-03T02:31:00Z\",\"signature\":\"MEUCIQDcDDGg17Pcf0lJat+y5FTHge6pf09jhgTTnIWvC7EncAIgaZz71BZ4wmgZJaHVoZDa/N1bHzk8Hn+mMldZqObTSkM=\"}";

    const GO_ECDSA_P384_CERT_PEM: &str = "-----BEGIN CERTIFICATE-----\nMIIBnzCCASSgAwIBAgIBATAKBggqhkjOPQQDAzAYMRYwFAYDVQQDEw1nby1lY2Rz\nYS1QMzg0MB4XDTI1MDEwMTAwMDAwMFoXDTM1MDEwMTAwMDAwMFowGDEWMBQGA1UE\nAxMNZ28tZWNkc2EtUDM4NDB2MBAGByqGSM49AgEGBSuBBAAiA2IABKbUF/ZwFclS\naREC2WFYgXrWbxF7UpAD5tWuNCqHq2HH9QRTuAwkW45MaKhpDQm2z1XHRf5/U3An\nQ4HdhcB9yKEIMKN7Y/MkXFwj25J5NH+Y5NteOjwa3315VtLJnzjtp6NCMEAwDgYD\nVR0PAQH/BAQDAgKEMA8GA1UdEwEB/wQFMAMBAf8wHQYDVR0OBBYEFGxyUlTtRM3w\ngg61feo1k30B6VoEMAoGCCqGSM49BAMDA2kAMGYCMQC0bRsGIX+VFvHpq1Ixlt+9\nrtDaWKMcHmnmH4bPLMaI7L9H00Rnx6SrUu5qQBIiux0CMQCQlEuC6v4gb6/hSdaU\ntHpkNbrgjq4ULygpwFbRhGvxEb82DcDTkVy5Cs/Fp3HRLyg=\n-----END CERTIFICATE-----\n";
    const GO_ECDSA_P384_PKCS8_KEY_DER_B64: &str = "MIG2AgEAMBAGByqGSM49AgEGBSuBBAAiBIGeMIGbAgEBBDAXBAHzSwtUvT/xdKKh6BdS37pR7AGvSfLoMAfd+ESTVNexTf8Y3SlPj4D24ll2oAOhZANiAASm1Bf2cBXJUmkRAtlhWIF61m8Re1KQA+bVrjQqh6thx/UEU7gMJFuOTGioaQ0Jts9Vx0X+f1NwJ0OB3YXAfcihCDCje2PzJFxcI9uSeTR/mOTbXjo8Gt99eVbSyZ847ac=";
    const GO_ECDSA_P384_SEC1_KEY_DER_B64: &str = "MIGkAgEBBDAXBAHzSwtUvT/xdKKh6BdS37pR7AGvSfLoMAfd+ESTVNexTf8Y3SlPj4D24ll2oAOgBwYFK4EEACKhZANiAASm1Bf2cBXJUmkRAtlhWIF61m8Re1KQA+bVrjQqh6thx/UEU7gMJFuOTGioaQ0Jts9Vx0X+f1NwJ0OB3YXAfcihCDCje2PzJFxcI9uSeTR/mOTbXjo8Gt99eVbSyZ847ac=";
    const GO_ECDSA_P384_FIXED_TOKEN_JSON: &str = "{\"username\":\"ec_user_384\",\"hostname\":\"localhost\",\"sign-time\":\"2026-12-03T11:30:00.123456+09:00\",\"expire-time\":\"2026-12-03T11:31:00.123456+09:00\",\"signature\":\"MGQCMAOZEL3ur0MuICCofPJC+q/aTD+AJ0NbdgBKrSzo2l+/0Igpdw/MxWgxJ1b5v5D9tgIwC13h/44cD1lXLlBNI/JlwmAqoCYEz2LMiIU2VzAT7I6J/QogjhGqW7f9IBGe++df\"}";
    const GO_ECDSA_P384_HOSTLESS_TOKEN_JSON: &str = "{\"username\":\"ec_user_384\",\"sign-time\":\"2026-12-03T11:30:00.123456+09:00\",\"expire-time\":\"2026-12-03T11:31:00.123456+09:00\",\"signature\":\"MGUCMDM29NCiFr2+1LO6bRzWIMqLfHvPMZVturiB69Zk710Io+LU4PvaPgYmhE1D2OHfxwIxAMZGSXJhSpXTR1lB43a7pl6xf9dOp1jwd151xQ5TdyW34otsoTDH52tYqmLgNCmXMg==\"}";
    const GO_ECDSA_P384_LEGACY_RAW_TOKEN_JSON: &str = "{\"username\":\"ec_user_384\",\"sign-time\":\"2026-12-03T11:30:00.123456+09:00\",\"expire-time\":\"2026-12-03T11:31:00.123456+09:00\",\"signature\":\"MGYCMQCvNZmiSNaWeZc/YRX0PPSVITwtI6soE05cW45ENOV4/CSN1rHu4oKW66jJ0wj3FrQCMQDHFJ09r1EY/l0RRA7WNlIak2S0JbEHwnoAJ0iHTv48M2aB/tpvZ3nqJjfOkxOVRV4=\"}";

    const GO_ECDSA_P521_CERT_PEM: &str = "-----BEGIN CERTIFICATE-----\nMIIB6DCCAUqgAwIBAgIBATAKBggqhkjOPQQDBDAYMRYwFAYDVQQDEw1nby1lY2Rz\nYS1QNTIxMB4XDTI1MDEwMTAwMDAwMFoXDTM1MDEwMTAwMDAwMFowGDEWMBQGA1UE\nAxMNZ28tZWNkc2EtUDUyMTCBmzAQBgcqhkjOPQIBBgUrgQQAIwOBhgAEAaWaiHWR\ns9tWUVkE6Iy7pLTPsLDJFnlKRUkMaYHhUyOs4FChSR/gnIJYGo8Xyx2efOEcSIvI\nyIaYzI5KnoBQoXlSAM3ICI/BPMbclu/X0YH34F3TckqanX3BaGh3ctDzev8zOIzX\nyZulguzHVYwmygKrCeE0r5qg/PsYhjbQLjLHHUbZo0IwQDAOBgNVHQ8BAf8EBAMC\nAoQwDwYDVR0TAQH/BAUwAwEB/zAdBgNVHQ4EFgQUCaknxeNbwJycXbrpWXAHcw6s\n9GIwCgYIKoZIzj0EAwQDgYsAMIGHAkIAqM33zUMocgnHhAqO90IY20pjCxf02hIO\nJqDzhFO/4FOMKpZa6N9wnXhtuSBRSBIKz4rj7/7/g3+ox2q5ibmPYU0CQUwxtUb1\nG690EpNWLmthqzbLqhrVSTfDjDhWnLUNmzOFbNoidcDZAcYRU6u20BTuvl0h6Xtp\nh5ScujEsIRaCC4VK\n-----END CERTIFICATE-----\n";
    const GO_ECDSA_P521_PKCS8_KEY_DER_B64: &str = "MIHuAgEAMBAGByqGSM49AgEGBSuBBAAjBIHWMIHTAgEBBEIBJ4uHJv7wcCuxqS/9eQ1+u8sQR5S17f2J/jESSNB0Esj5F/uUuC1e8QV9Mg2sHj8WQX2pBAd0+W+AWjosq53EOM2hgYkDgYYABAGlmoh1kbPbVlFZBOiMu6S0z7CwyRZ5SkVJDGmB4VMjrOBQoUkf4JyCWBqPF8sdnnzhHEiLyMiGmMyOSp6AUKF5UgDNyAiPwTzG3Jbv19GB9+Bd03JKmp19wWhod3LQ83r/MziM18mbpYLsx1WMJsoCqwnhNK+aoPz7GIY20C4yxx1G2Q==";
    const GO_ECDSA_P521_SEC1_KEY_DER_B64: &str = "MIHcAgEBBEIBJ4uHJv7wcCuxqS/9eQ1+u8sQR5S17f2J/jESSNB0Esj5F/uUuC1e8QV9Mg2sHj8WQX2pBAd0+W+AWjosq53EOM2gBwYFK4EEACOhgYkDgYYABAGlmoh1kbPbVlFZBOiMu6S0z7CwyRZ5SkVJDGmB4VMjrOBQoUkf4JyCWBqPF8sdnnzhHEiLyMiGmMyOSp6AUKF5UgDNyAiPwTzG3Jbv19GB9+Bd03JKmp19wWhod3LQ83r/MziM18mbpYLsx1WMJsoCqwnhNK+aoPz7GIY20C4yxx1G2Q==";
    const GO_ECDSA_P521_FIXED_TOKEN_JSON: &str = "{\"username\":\"ec_user_521\",\"hostname\":\"10.0.0.%\",\"sign-time\":\"2026-12-03T02:30:00Z\",\"expire-time\":\"2026-12-03T02:31:00Z\",\"signature\":\"MIGGAkEgN1UJCXZTHvmfkQEpcCB52q2pIWg1+6zsomw0iVD73sCFPB9PHKxdox636X2NjE1TBcVFzdKwCZTC067rqkk0IwJBXFvzluaSaSjFPw73kLcyPCuyegwSlxxgh10h8Rjd6+MQMPPQ/8ZeUTOrtI7CQclzkK4a0CAdLiKNTVR+Kf8Glsw=\"}";
    const GO_ECDSA_P521_HOSTLESS_TOKEN_JSON: &str = "{\"username\":\"ec_user_521\",\"sign-time\":\"2026-12-03T02:30:00Z\",\"expire-time\":\"2026-12-03T02:31:00Z\",\"signature\":\"MIGIAkIBe2g5IuGFTcf2g0NYJkVPSJnIk3c+AbNMzPlinhOhzDFcQh6L66r46ACP+jLRPtZVYAaryx1o72TlzCDfQcpL3RMCQgCY3gpj8zOiHPbcZ+f8djHXge+NCEaf1LDi8xSLnA2kaMMjxsZQuhwNsNbcwUjcKbNemVs6qlZECnuVm3U0JWe+hA==\"}";
    const GO_ECDSA_P521_LEGACY_RAW_TOKEN_JSON: &str = "{\"username\":\"ec_user_521\",\"sign-time\":\"2026-12-03T02:30:00Z\",\"expire-time\":\"2026-12-03T02:31:00Z\",\"signature\":\"MIGHAkEAojouINutNa0yb8VTWQBKDI2D1OL0ZkRze1UC0rSjzHZu/OX3V1k4g0b0rPdvw9aJQ94GGf6o9xlU/Rvdfr8EYQJCALuTyPBOv+fwh/hG21hsBZNzB7uWkvaj4WJXTvRO9a5xXPYGNVVde35F2S6UyrZo+iWnlR8PbOCFFLduyJyx5m2Q\"}";

    const GO_RSA_HOST_CERT_PEM: &str = "-----BEGIN CERTIFICATE-----\nMIIC6TCCAdGgAwIBAgIBATANBgkqhkiG9w0BAQsFADAWMRQwEgYDVQQDEwtnby1y\nc2EtaG9zdDAeFw0yNTAxMDEwMDAwMDBaFw0zNTAxMDEwMDAwMDBaMBYxFDASBgNV\nBAMTC2dvLXJzYS1ob3N0MIIBIjANBgkqhkiG9w0BAQEFAAOCAQ8AMIIBCgKCAQEA\nzzjTDMqbZSzs2gQkKT/7oAEr6c/S+gC60CWuD4/UKNdIc3stpxGTND3X9dZloxkj\neCkOt1tC4T3huqHq8OnTPOLkklb9atNNvuxOWSSJdC3iqU+AIbW6XYcRvHt7HKMW\nHI/ZuYhJGQ5kTx5vSXpALKrTOl5ENNxFJYzBbUhpuJjhJZM8SbZvsVVC/dLdjqlx\noD9WpwTsl149gf+em8WtbSpP+Z/MFKkjx+IUJ0DoEu9qV+oYIYd2kJTMjMNmdTxl\nXnWtDgwRDOOc8aD1YHEk3Hpx2spmaP5y/SbYCB9+IaCkkzl8WhYGAq+qBkP5od8v\n33oAqzoZ+DaEpFyvc8Et0wIDAQABo0IwQDAOBgNVHQ8BAf8EBAMCAoQwDwYDVR0T\nAQH/BAUwAwEB/zAdBgNVHQ4EFgQUsEFcOjROFepKmnptOQlZgF5o/+0wDQYJKoZI\nhvcNAQELBQADggEBAGtLUJMw2Q/ZfV3JsSeottiDZ2DND5JF+kv8GoUhZkfqjMuD\n9VnHD2PJhQ7SeCKaNddbQNRVOwEThVeDomUrfLSgloFrdpf3xrbCH15kOUrtCXKz\nBQUU3jnGDcBL5h3FKHSqAd8nzfnQlHH+qtnSp5ZtEgANJM5enn2rjgWDdh6n0lqM\ncSd+kDlzBn987ZeQGTajD/p44s52K04uqFMhq9FrxvbkilflAX/wHzkWaG/sqIzZ\nUH3m1X/mS0HfhJOBWtrg5hEhwpKeVrVQt2TYRUlPaDWp/EQtDsRKU8pRfRMu3SqF\ntb56WhlzQ++QSFiY9M2LndXxNcDs4Zovh1ecDwA=\n-----END CERTIFICATE-----\n";
    const GO_RSA_HOST_TOKEN_JSON: &str = "{\"username\":\"rsa_host_user\",\"hostname\":\"localhost\",\"sign-time\":\"2026-12-03T02:30:00Z\",\"expire-time\":\"2026-12-03T02:31:00Z\",\"signature\":\"RI0p56vHWwedbt2JCqrPA0QLm24QGpRkS3CielVw8CnbZ7xUeQcnfNzPduv/SLVS7jZRDdHIX+6t8+pUL6Vbztj3ZP/Oc/7KzVHVVd9n5LpNxUSg3TaNBXXc/7NjXdoCt7IGhXmld3Idc+BR+24CU/2c3NYyhw3Q6JT+N0yLZ4JwkQcXaFYcWSp8Ih7nEZGkfiXRrfLLduCdTTs9uAV7dsbe7cR1yTaleI44shG3ZotHMHeJeoHM588aS0oaWjjiA3pmZ4J20QMqhOvaOruOp1uljknOuw5Et/58z588y26LW6hQZkSErzbid+mNZcyfc9L43PSzPvukLly97NICyw==\"}";

    const GO_ED25519_HOST_CERT_PEM: &str = "-----BEGIN CERTIFICATE-----\nMIIBGjCBzaADAgECAgEBMAUGAytlcDAVMRMwEQYDVQQDEwpnby1lZC1ob3N0MB4X\nDTI1MDEwMTAwMDAwMFoXDTM1MDEwMTAwMDAwMFowFTETMBEGA1UEAxMKZ28tZWQt\naG9zdDAqMAUGAytlcAMhAIAQWOJlC3HFaQnNNsuoLyIaXrH1cFYhkQkLYBCHRxCc\no0IwQDAOBgNVHQ8BAf8EBAMCAoQwDwYDVR0TAQH/BAUwAwEB/zAdBgNVHQ4EFgQU\n2YmnbMh34kQxTEmROqumxUNdVNgwBQYDK2VwA0EAXG/PNOTNzSO9tjGfXaSEX42U\nmJO6BiuGt5fH4eKRkEadikJzQsrHKsf1+KXlsBz/HCwA8UDs4RTxHRwzXLRHAQ==\n-----END CERTIFICATE-----\n";
    const GO_ED25519_HOST_TOKEN_JSON: &str = "{\"username\":\"u\\u003ca\\u0026b\\u003e\",\"hostname\":\"10.0.0.%\",\"sign-time\":\"2026-12-03T11:30:00.123456+09:00\",\"expire-time\":\"2026-12-03T11:31:00.123456+09:00\",\"signature\":\"YGf/FncnAwQSTsN+Bfvp44B4W+RoPc7AmtV3OGg9PXA6zlRtUnDrre3RV9/T846lbWZ0G+wrYGwPrhVtn5CoCw==\"}";

    static NEXT_TMP: AtomicU64 = AtomicU64::new(1);

    struct TempFile(PathBuf);

    impl TempFile {
        fn new(name: &str, content: &str) -> Self {
            let id = NEXT_TMP.fetch_add(1, Ordering::Relaxed);
            let path = std::env::temp_dir().join(format!(
                "tidb-rs-session-token-{}-{id}-{name}",
                std::process::id()
            ));
            std::fs::write(&path, content).expect("write temp file");
            Self(path)
        }

        fn path_str(&self) -> &str {
            self.0.to_str().expect("utf8 path")
        }
    }

    impl Drop for TempFile {
        fn drop(&mut self) {
            let _ = std::fs::remove_file(&self.0);
        }
    }

    fn pem_from_b64(label_prefix: &str, der_b64: &str) -> String {
        let mut out = String::new();
        out.push_str("-----BEGIN ");
        out.push_str(label_prefix);
        out.push_str("PRIVATE KEY-----\n");
        for chunk in der_b64.as_bytes().chunks(64) {
            out.push_str(std::str::from_utf8(chunk).unwrap());
            out.push('\n');
        }
        out.push_str("-----END ");
        out.push_str(label_prefix);
        out.push_str("PRIVATE KEY-----\n");
        out
    }

    fn rsa_pkcs1_pem_from_b64() -> String {
        pem_from_b64("RSA ", GO_RSA_PKCS1_DER_B64)
    }

    fn tamper_sign_time(token_json: &[u8]) -> Vec<u8> {
        let mut tok = SessionToken::unmarshal_json(token_json).unwrap();
        tok.sign_time = tok.sign_time.add(time::SECOND);
        tok.marshal_json().unwrap()
    }

    fn tamper_expire_time(token_json: &[u8]) -> Vec<u8> {
        let mut tok = SessionToken::unmarshal_json(token_json).unwrap();
        tok.expire_time = tok.expire_time.add(time::SECOND);
        tok.marshal_json().unwrap()
    }

    fn assert_tamper_rejected(
        store: &SessionTokenCertStore,
        token_json: &[u8],
        username: &str,
        hostname: &str,
        now: &Time,
    ) {
        let tampered_sign = tamper_sign_time(token_json);
        let err = store
            .validate_token_at(&tampered_sign, username, hostname, now.clone())
            .unwrap_err();
        assert_eq!(err.code(), errno::ErrCannotMigrateSession as isize);

        let tampered_expire = tamper_expire_time(token_json);
        let err = store
            .validate_token_at(&tampered_expire, username, hostname, now.clone())
            .unwrap_err();
        assert_eq!(err.code(), errno::ErrCannotMigrateSession as isize);

        // Tampering or stripping hostname must invalidate the signature (never downgrade to a
        // hostless token).
        let mut tok = SessionToken::unmarshal_json(token_json).unwrap();
        if !tok.hostname.is_empty() {
            tok.hostname = "tampered.host".to_owned();
            let tampered_host = tok.marshal_json().unwrap();
            let err = store
                .validate_token_at(&tampered_host, username, "tampered.host", now.clone())
                .unwrap_err();
            assert_eq!(err.code(), errno::ErrCannotMigrateSession as isize);

            tok.hostname.clear();
            let stripped_host = tok.marshal_json().unwrap();
            let err = store
                .validate_token_at(&stripped_host, username, hostname, now.clone())
                .unwrap_err();
            assert_eq!(err.code(), errno::ErrCannotMigrateSession as isize);
        }
    }

    #[test]
    fn r46_session_token_fixed_sha256_ecdsa_and_hostname_binding() {
        let now = Time::parse_strict_rfc3339("2026-12-03T02:30:30Z").unwrap();

        // 1. Fixed-Go (release-8.5 commit abefcc607a06, PR `73253` / `72996`) ECDSA P-256, P-384,
        //    and P-521 tokens verify in cert-only mode (no private key), while legacy unhashed
        //    raw-JSON ECDSA tokens are unconditionally rejected.
        for (
            label,
            cert_pem,
            pkcs8_b64,
            sec1_b64,
            fixed_tok,
            hostless_tok,
            legacy_tok,
            user,
            host,
        ) in [
            (
                "p256",
                GO_ECDSA_P256_CERT_PEM,
                GO_ECDSA_P256_PKCS8_KEY_DER_B64,
                GO_ECDSA_P256_SEC1_KEY_DER_B64,
                GO_ECDSA_P256_FIXED_TOKEN_JSON,
                GO_ECDSA_P256_HOSTLESS_TOKEN_JSON,
                GO_ECDSA_P256_LEGACY_RAW_TOKEN_JSON,
                "ec_user_256",
                "%",
            ),
            (
                "p384",
                GO_ECDSA_P384_CERT_PEM,
                GO_ECDSA_P384_PKCS8_KEY_DER_B64,
                GO_ECDSA_P384_SEC1_KEY_DER_B64,
                GO_ECDSA_P384_FIXED_TOKEN_JSON,
                GO_ECDSA_P384_HOSTLESS_TOKEN_JSON,
                GO_ECDSA_P384_LEGACY_RAW_TOKEN_JSON,
                "ec_user_384",
                "localhost",
            ),
            (
                "p521",
                GO_ECDSA_P521_CERT_PEM,
                GO_ECDSA_P521_PKCS8_KEY_DER_B64,
                GO_ECDSA_P521_SEC1_KEY_DER_B64,
                GO_ECDSA_P521_FIXED_TOKEN_JSON,
                GO_ECDSA_P521_HOSTLESS_TOKEN_JSON,
                GO_ECDSA_P521_LEGACY_RAW_TOKEN_JSON,
                "ec_user_521",
                "10.0.0.%",
            ),
        ] {
            let cert_file = TempFile::new(&format!("go-{label}.crt"), cert_pem);
            let verifier = SessionTokenCertStore::new();
            verifier.set_cert_path(cert_file.path_str());

            // Host-bound fixed-Go token verifies for exact (user, host).
            verifier
                .validate_token_at(fixed_tok.as_bytes(), user, host, now.clone())
                .unwrap_or_else(|e| panic!("{label}: fixed-Go token must verify: {e}"));
            // Wrong case username rejected.
            let upper = user.to_ascii_uppercase();
            let err = verifier
                .validate_token_at(fixed_tok.as_bytes(), &upper, host, now.clone())
                .unwrap_err();
            assert!(
                err.to_string().contains("username does not match"),
                "{label}: expected username mismatch, got {err}"
            );
            // Wrong matched hostname rejected.
            let err = verifier
                .validate_token_at(fixed_tok.as_bytes(), user, "other.host", now.clone())
                .unwrap_err();
            assert!(
                err.to_string().contains("hostname does not match"),
                "{label}: expected hostname mismatch, got {err}"
            );
            assert_tamper_rejected(&verifier, fixed_tok.as_bytes(), user, host, &now);

            // Hostless fixed-Go token verifies for any matched host, still rejects wrong case.
            for h in ["", "%", "localhost"] {
                verifier
                    .validate_token_at(hostless_tok.as_bytes(), user, h, now.clone())
                    .unwrap_or_else(|e| panic!("{label}: hostless token failed for host {h}: {e}"));
            }
            assert!(
                verifier
                    .validate_token_at(hostless_tok.as_bytes(), &upper, "%", now.clone())
                    .unwrap_err()
                    .to_string()
                    .contains("username does not match")
            );

            // Unpatched Go v8.5.8 legacy raw-JSON ECDSA token MUST be rejected unconditionally.
            let legacy_err = verifier
                .validate_token_at(legacy_tok.as_bytes(), user, "%", now.clone())
                .unwrap_err();
            assert_eq!(
                legacy_err.code(),
                errno::ErrCannotMigrateSession as isize,
                "{label}: legacy raw-JSON ECDSA token must fail closed"
            );

            // Both PKCS#8 (`PRIVATE KEY`) and SEC1 (`EC PRIVATE KEY`) sign & verify round-trip.
            for (fmt, prefix, b64) in [("pkcs8", "", pkcs8_b64), ("sec1", "EC ", sec1_b64)] {
                let key_pem = pem_from_b64(prefix, b64);
                let key_file = TempFile::new(&format!("go-{label}-{fmt}.key"), &key_pem);
                let signer = SessionTokenCertStore::new();
                signer.configure_paths(cert_file.path_str(), key_file.path_str());

                let signed = signer
                    .create_token_at(user, host, now.clone())
                    .unwrap_or_else(|e| panic!("{label}/{fmt}: sign failed: {e}"))
                    .marshal_json()
                    .unwrap();
                verifier
                    .validate_token_at(&signed, user, host, now.clone())
                    .unwrap_or_else(|e| panic!("{label}/{fmt}: verify failed: {e}"));
                assert_tamper_rejected(&verifier, &signed, user, host, &now);

                // Empty hostname omits `"hostname"` key from JSON.
                let hostless = signer
                    .create_token_at(user, "", now.clone())
                    .unwrap()
                    .marshal_json()
                    .unwrap();
                assert!(
                    !std::str::from_utf8(&hostless)
                        .unwrap()
                        .contains("\"hostname\""),
                    "{label}/{fmt}: empty hostname must be omitted from JSON"
                );
                verifier
                    .validate_token_at(&hostless, user, "%", now.clone())
                    .unwrap();
            }
        }

        // 2. Fixed-Go hostname-bound RSA PKCS1v15 and Ed25519 tokens verify in cert-only mode.
        let rsa_cert = TempFile::new("go-rsa-host.crt", GO_RSA_HOST_CERT_PEM);
        let rsa_store = SessionTokenCertStore::new();
        rsa_store.set_cert_path(rsa_cert.path_str());
        rsa_store
            .validate_token_at(
                GO_RSA_HOST_TOKEN_JSON.as_bytes(),
                "rsa_host_user",
                "localhost",
                now.clone(),
            )
            .expect("fixed-Go hostname-bound RSA token must verify");
        assert!(
            rsa_store
                .validate_token_at(
                    GO_RSA_HOST_TOKEN_JSON.as_bytes(),
                    "rsa_host_user",
                    "%",
                    now.clone(),
                )
                .unwrap_err()
                .to_string()
                .contains("hostname does not match")
        );
        assert_tamper_rejected(
            &rsa_store,
            GO_RSA_HOST_TOKEN_JSON.as_bytes(),
            "rsa_host_user",
            "localhost",
            &now,
        );

        let ed_cert = TempFile::new("go-ed-host.crt", GO_ED25519_HOST_CERT_PEM);
        let ed_store = SessionTokenCertStore::new();
        ed_store.set_cert_path(ed_cert.path_str());
        ed_store
            .validate_token_at(
                GO_ED25519_HOST_TOKEN_JSON.as_bytes(),
                "u<a&b>",
                "10.0.0.%",
                now.clone(),
            )
            .expect("fixed-Go hostname-bound Ed25519 token must verify");
        assert_tamper_rejected(
            &ed_store,
            GO_ED25519_HOST_TOKEN_JSON.as_bytes(),
            "u<a&b>",
            "10.0.0.%",
            &now,
        );
    }

    #[test]
    fn go_signed_rsa_and_ed25519_interop_cert_only_and_tamper_checks() {
        let now = Time::parse_strict_rfc3339("2026-12-02T14:30:30Z").unwrap();

        // 1. Go-signed hostless Ed25519 (with non-UTC +09:00 timezone, fractional seconds, and HTML-escaped username).
        let ed_cert = TempFile::new("ed.crt", GO_ED25519_CERT_PEM);
        let ed_store = SessionTokenCertStore::new();
        ed_store.set_cert_path(ed_cert.path_str());
        ed_store
            .validate_token_at(GO_ED25519_TOKEN_JSON.as_bytes(), "u<a&b>", "%", now.clone())
            .expect("Go-signed Ed25519 token must verify in cert-only mode");
        assert_tamper_rejected(
            &ed_store,
            GO_ED25519_TOKEN_JSON.as_bytes(),
            "u<a&b>",
            "%",
            &now,
        );
        // Cert-only store cannot sign.
        assert!(
            ed_store
                .create_token_at("u<a&b>", "%", now.clone())
                .is_err()
        );

        // 2. Go-signed hostless RSA PKCS1v15 SHA-256: exact username `"root"` passes for any host,
        //    while case-distinct `"ROOT"` is now rejected per R46 / upstream PR `73253`.
        let rsa_pkcs1_cert = TempFile::new("rsa-pkcs1.crt", GO_RSA_PKCS1_CERT_PEM);
        let rsa_pkcs1_store = SessionTokenCertStore::new();
        rsa_pkcs1_store.set_cert_path(rsa_pkcs1_cert.path_str());
        for host in ["", "%", "localhost"] {
            rsa_pkcs1_store
                .validate_token_at(
                    GO_RSA_PKCS1_TOKEN_JSON.as_bytes(),
                    "root",
                    host,
                    now.clone(),
                )
                .expect("Go-signed hostless RSA PKCS1v15 token must verify for exact username");
        }
        let err = rsa_pkcs1_store
            .validate_token_at(GO_RSA_PKCS1_TOKEN_JSON.as_bytes(), "ROOT", "%", now.clone())
            .unwrap_err();
        assert!(
            err.to_string().contains("username does not match"),
            "case-distinct ROOT must be rejected, got: {err}"
        );
        assert_tamper_rejected(
            &rsa_pkcs1_store,
            GO_RSA_PKCS1_TOKEN_JSON.as_bytes(),
            "root",
            "%",
            &now,
        );

        // 3. Go-signed hostless RSA-PSS SHA-384 (with +09:00 timezone): exact `"AdminUser"` passes,
        //    case-distinct `"adminuser"` is rejected.
        let rsa_pss_cert = TempFile::new("rsa-pss.crt", GO_RSA_PSS_CERT_PEM);
        let rsa_pss_store = SessionTokenCertStore::new();
        rsa_pss_store.set_cert_path(rsa_pss_cert.path_str());
        rsa_pss_store
            .validate_token_at(
                GO_RSA_PSS_TOKEN_JSON.as_bytes(),
                "AdminUser",
                "%",
                now.clone(),
            )
            .expect("Go-signed RSA-PSS SHA-384 token must verify for exact username");
        let err = rsa_pss_store
            .validate_token_at(
                GO_RSA_PSS_TOKEN_JSON.as_bytes(),
                "adminuser",
                "%",
                now.clone(),
            )
            .unwrap_err();
        assert!(
            err.to_string().contains("username does not match"),
            "case-distinct adminuser must be rejected, got: {err}"
        );
        assert_tamper_rejected(
            &rsa_pss_store,
            GO_RSA_PSS_TOKEN_JSON.as_bytes(),
            "AdminUser",
            "%",
            &now,
        );
    }

    #[test]
    fn sign_and_cert_only_verify_all_three_key_types_and_tamper_rejection() {
        let now = Time::parse_strict_rfc3339("2026-12-02T14:30:00Z").unwrap();
        let verify_now = now.add(10 * time::SECOND);

        // --- 1. RSA (PKCS1v15 SHA-256 and RSA-PSS SHA-384) ---
        let rsa_key_file = TempFile::new("rsa.key", &rsa_pkcs1_pem_from_b64());
        for (label, cert_pem) in [
            ("rsa-pkcs1", GO_RSA_PKCS1_CERT_PEM),
            ("rsa-pss", GO_RSA_PSS_CERT_PEM),
        ] {
            let cert_file = TempFile::new(&format!("{label}.crt"), cert_pem);
            let signer = SessionTokenCertStore::new();
            signer.configure_paths(cert_file.path_str(), rsa_key_file.path_str());
            let tok = signer.create_token_at("alice", "%", now.clone()).unwrap();
            let raw = tok.marshal_json().unwrap();

            let verifier = SessionTokenCertStore::new();
            verifier.set_cert_path(cert_file.path_str());
            verifier
                .validate_token_at(&raw, "alice", "%", verify_now.clone())
                .unwrap_or_else(|e| panic!("{label} verify failed: {e}"));
            assert_tamper_rejected(&verifier, &raw, "alice", "%", &verify_now);
        }

        // --- 2. Ed25519 (generated dynamically via rcgen) ---
        let ed_kp = rcgen::KeyPair::generate_for(&rcgen::PKCS_ED25519).unwrap();
        let ed_cert = rcgen::CertificateParams::new(vec!["ed25519".to_owned()])
            .unwrap()
            .self_signed(&ed_kp)
            .unwrap();
        let ed_cert_file = TempFile::new("dyn-ed.crt", &ed_cert.pem());
        let ed_key_file = TempFile::new("dyn-ed.key", &ed_kp.serialize_pem());
        let ed_signer = SessionTokenCertStore::new();
        ed_signer.configure_paths(ed_cert_file.path_str(), ed_key_file.path_str());
        let ed_tok = ed_signer
            .create_token_at("bob", "localhost", now.clone())
            .unwrap()
            .marshal_json()
            .unwrap();
        let ed_verifier = SessionTokenCertStore::new();
        ed_verifier.set_cert_path(ed_cert_file.path_str());
        ed_verifier
            .validate_token_at(&ed_tok, "bob", "localhost", verify_now.clone())
            .expect("Ed25519 verify must succeed");
        assert_tamper_rejected(&ed_verifier, &ed_tok, "bob", "localhost", &verify_now);

        // --- 3a. ECDSA P-384 (fixed SHA-256 via p384) ---
        let mut p384_ca_params = rcgen::CertificateParams::new(Vec::<String>::new()).unwrap();
        p384_ca_params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
        let p384_kp = rcgen::KeyPair::generate_for(&rcgen::PKCS_ECDSA_P384_SHA384).unwrap();
        let p384_cert = p384_ca_params.self_signed(&p384_kp).unwrap();
        let p384_cert_file = TempFile::new("p384.crt", &p384_cert.pem());
        let p384_key_file = TempFile::new("p384.key", &p384_kp.serialize_pem());
        let p384_signer = SessionTokenCertStore::new();
        p384_signer.configure_paths(p384_cert_file.path_str(), p384_key_file.path_str());
        let p384_tok = p384_signer
            .create_token_at("carol", "localhost", now.clone())
            .unwrap()
            .marshal_json()
            .unwrap();
        let p384_verifier = SessionTokenCertStore::new();
        p384_verifier.set_cert_path(p384_cert_file.path_str());
        p384_verifier
            .validate_token_at(&p384_tok, "carol", "localhost", verify_now.clone())
            .expect("ECDSA P-384 verify with fixed SHA-256 must succeed");
        assert_tamper_rejected(&p384_verifier, &p384_tok, "carol", "localhost", &verify_now);

        // --- 3b. ECDSA P-256 leaf signed by P-384 CA ---
        // The certificate's SignatureAlgorithm is ecdsa-with-SHA384 (from the P-384 issuer),
        // while the leaf subject public key is P-256. Curve dispatch MUST follow the leaf key's
        // curve OID, never the issuer's SignatureAlgorithm.
        let p384_issuer = rcgen::Issuer::from_params(&p384_ca_params, &p384_kp);
        let p256_kp = rcgen::KeyPair::generate_for(&rcgen::PKCS_ECDSA_P256_SHA256).unwrap();
        let p256_leaf = rcgen::CertificateParams::new(vec!["p256-leaf".to_owned()])
            .unwrap()
            .signed_by(&p256_kp, &p384_issuer)
            .unwrap();
        let p256_cert_file = TempFile::new("p256-by-p384.crt", &p256_leaf.pem());
        let p256_key_file = TempFile::new("p256-by-p384.key", &p256_kp.serialize_pem());
        let p256_signer = SessionTokenCertStore::new();
        p256_signer.configure_paths(p256_cert_file.path_str(), p256_key_file.path_str());
        let p256_tok = p256_signer
            .create_token_at("dave", "%", now.clone())
            .unwrap()
            .marshal_json()
            .unwrap();
        let p256_verifier = SessionTokenCertStore::new();
        p256_verifier.set_cert_path(p256_cert_file.path_str());
        p256_verifier
            .validate_token_at(&p256_tok, "dave", "%", verify_now.clone())
            .expect("ECDSA P-256 leaf signed by P-384 CA must verify with P-256/SHA-256");
        assert_tamper_rejected(&p256_verifier, &p256_tok, "dave", "%", &verify_now);

        // --- 3c. Mismatched P-384 private key rejected against P-521 cert ---
        let p521_cert_file = TempFile::new("p521-mismatch.crt", GO_ECDSA_P521_CERT_PEM);
        let bad_store = SessionTokenCertStore::new();
        bad_store.configure_paths(p521_cert_file.path_str(), p384_key_file.path_str());
        assert!(bad_store.reload_from_disk().is_err());
    }

    #[test]
    fn token_expiry_lifetime_username_and_cert_rotation_overlap() {
        let t0 = Time::parse_strict_rfc3339("2026-12-02T14:00:00Z").unwrap();

        let kp1 = rcgen::KeyPair::generate_for(&rcgen::PKCS_ED25519).unwrap();
        let cert1 = rcgen::CertificateParams::new(vec!["rot1".to_owned()])
            .unwrap()
            .self_signed(&kp1)
            .unwrap();
        let kp2 = rcgen::KeyPair::generate_for(&rcgen::PKCS_ED25519).unwrap();
        let cert2 = rcgen::CertificateParams::new(vec!["rot2".to_owned()])
            .unwrap()
            .self_signed(&kp2)
            .unwrap();

        let cert_file = TempFile::new("rot.crt", &cert1.pem());
        let key_file = TempFile::new("rot.key", &kp1.serialize_pem());

        let store = SessionTokenCertStore::new();
        store.configure_paths(cert_file.path_str(), key_file.path_str());
        store.reload_at(t0.clone()).unwrap();

        let tok1 = store
            .create_token_at("alice", "%", t0.clone())
            .unwrap()
            .marshal_json()
            .unwrap();

        // Wrong username rejected.
        assert!(
            store
                .validate_token_at(&tok1, "bob", "%", t0.add(5 * time::SECOND))
                .is_err()
        );
        // Expired token (> 1m) rejected.
        assert!(
            store
                .validate_token_at(&tok1, "alice", "%", t0.add(61 * time::SECOND))
                .is_err()
        );

        // Rotate cert on disk at t0 + 10m; old cert remains valid until t0 + 25m.
        std::fs::write(&cert_file.0, cert2.pem()).unwrap();
        std::fs::write(&key_file.0, kp2.serialize_pem()).unwrap();
        let t10 = t0.add(10 * time::MINUTE);
        store.reload_at(t10.clone()).unwrap();

        // A fresh token signed with cert1 (as if another TiDB node hasn't rotated yet) still
        // verifies against the rotated store at t0 + 20m.
        let old_signer = SessionTokenCertStore::new();
        let cert1_only = TempFile::new("rot1-old.crt", &cert1.pem());
        let key1_only = TempFile::new("rot1-old.key", &kp1.serialize_pem());
        old_signer.configure_paths(cert1_only.path_str(), key1_only.path_str());
        let t20 = t0.add(20 * time::MINUTE);
        let old_node_tok = old_signer
            .create_token_at("alice", "%", t20.clone())
            .unwrap()
            .marshal_json()
            .unwrap();
        store
            .validate_token_at(&old_node_tok, "alice", "%", t20.add(5 * time::SECOND))
            .expect("old cert must remain valid within 15m overlap window");

        // After t0 + 26m, reload evicts cert1 and old_node_tok is rejected.
        let t26 = t0.add(26 * time::MINUTE);
        store.reload_at(t26.clone()).unwrap();
        let stale_node_tok = old_signer
            .create_token_at("alice", "%", t26.clone())
            .unwrap()
            .marshal_json()
            .unwrap();
        assert!(
            store
                .validate_token_at(&stale_node_tok, "alice", "%", t26.add(5 * time::SECOND))
                .is_err(),
            "expired old cert must be evicted after overlap window"
        );
    }

    #[test]
    fn connection_verification_session_token_auth_and_password_expiry_skip() {
        let kp = rcgen::KeyPair::generate_for(&rcgen::PKCS_ED25519).unwrap();
        let cert = rcgen::CertificateParams::new(vec!["priv-auth".to_owned()])
            .unwrap()
            .self_signed(&kp)
            .unwrap();
        let cert_file = TempFile::new("priv.crt", &cert.pem());
        let key_file = TempFile::new("priv.key", &kp.serialize_pem());

        let signer = SessionTokenCertStore::new();
        signer.configure_paths(cert_file.path_str(), key_file.path_str());
        let verifier = SessionTokenCertStore::new();
        verifier.set_cert_path(cert_file.path_str());

        let u_expired = UserRecord::new("%", "u_expired", mysql::SelectPriv)
            .with_auth_plugin(mysql::AuthNativePassword)
            .with_password_expired(true);
        let u_locked = UserRecord::new("%", "u_locked", mysql::SelectPriv)
            .with_auth_plugin(mysql::AuthNativePassword)
            .with_account_locked(true);
        let u_local = UserRecord::new("localhost", "testuser", mysql::SelectPriv)
            .with_auth_plugin(mysql::AuthNativePassword);
        let u_upper = UserRecord::new("localhost", "TESTUSER", mysql::SelectPriv)
            .with_auth_plugin(mysql::AuthNativePassword);
        let u_wild = UserRecord::new("%", "testuser", mysql::SelectPriv)
            .with_auth_plugin(mysql::AuthNativePassword);
        let u_anon = UserRecord::new("localhost", "", mysql::SelectPriv)
            .with_auth_plugin(mysql::AuthNativePassword);
        let mut priv_snap = MySQLPrivilege::new();
        priv_snap.add_user(u_expired);
        priv_snap.add_user(u_locked);
        priv_snap.add_user(u_local);
        priv_snap.add_user(u_upper);
        priv_snap.add_user(u_wild);
        priv_snap.add_user(u_anon);
        let handle = Arc::new(Handle::new(priv_snap));
        let mut up = UserPrivileges::new("", "", handle);

        // 1. Valid session token authenticates an expired-password account (Go privileges.go:739),
        //    even when migration changes the peer IP while matching the same `%` account.
        let tok_expired = signer
            .create_token("u_expired", "%")
            .unwrap()
            .marshal_json()
            .unwrap();
        let uid_expired = UserIdentity {
            username: "u_expired".to_owned(),
            hostname: "192.0.2.1".to_owned(),
            auth_plugin: mysql::AuthTiDBSessionToken.to_owned(),
            ..UserIdentity::default()
        };
        up.connection_verification_with_session_token_store(
            &uid_expired,
            "u_expired",
            "%",
            &tok_expired,
            &[],
            None,
            false,
            None,
            Some(&verifier),
        )
        .expect("valid session token should succeed and skip password expiration");

        // 2. Unconfigured store stays fail-closed (1045).
        let empty_store = SessionTokenCertStore::new();
        let err = up
            .connection_verification_with_session_token_store(
                &uid_expired,
                "u_expired",
                "%",
                &tok_expired,
                &[],
                None,
                false,
                None,
                Some(&empty_store),
            )
            .unwrap_err();
        assert_eq!(err.code(), errno::ErrAccessDenied as isize);

        // 3. Locked account is still rejected with 3118 even with a valid session token.
        let tok_locked = signer
            .create_token("u_locked", "%")
            .unwrap()
            .marshal_json()
            .unwrap();
        let uid_locked = UserIdentity {
            username: "u_locked".to_owned(),
            hostname: "127.0.0.1".to_owned(),
            auth_plugin: mysql::AuthTiDBSessionToken.to_owned(),
            ..UserIdentity::default()
        };
        let err = up
            .connection_verification_with_session_token_store(
                &uid_locked,
                "u_locked",
                "%",
                &tok_locked,
                &[],
                None,
                false,
                None,
                Some(&verifier),
            )
            .unwrap_err();
        assert_eq!(err.code(), errno::ErrAccountHasBeenLocked as isize);

        // 4. Matched-account binding (aligned with upstream privileges_test.go):
        //    - Loopback 127.0.0.1 matching `'testuser'@'localhost'` succeeds;
        //    - Case-distinct `'TESTUSER'@'localhost'` is rejected with 1045;
        //    - Different matched host `'testuser'@'%'` (from 192.0.2.1) is rejected with 1045.
        let tok_local = signer
            .create_token("testuser", "localhost")
            .unwrap()
            .marshal_json()
            .unwrap();
        let uid_loopback = UserIdentity {
            username: "testuser".to_owned(),
            hostname: "127.0.0.1".to_owned(),
            auth_plugin: mysql::AuthTiDBSessionToken.to_owned(),
            ..UserIdentity::default()
        };
        up.connection_verification_with_session_token_store(
            &uid_loopback,
            "testuser",
            "localhost",
            &tok_local,
            &[],
            None,
            false,
            None,
            Some(&verifier),
        )
        .expect("loopback alias resolving to same localhost account must succeed");

        let uid_upper = UserIdentity {
            username: "TESTUSER".to_owned(),
            hostname: "localhost".to_owned(),
            auth_plugin: mysql::AuthTiDBSessionToken.to_owned(),
            ..UserIdentity::default()
        };
        assert_eq!(
            up.connection_verification_with_session_token_store(
                &uid_upper,
                "TESTUSER",
                "localhost",
                &tok_local,
                &[],
                None,
                false,
                None,
                Some(&verifier),
            )
            .unwrap_err()
            .code(),
            errno::ErrAccessDenied as isize
        );

        let uid_other_host = UserIdentity {
            username: "testuser".to_owned(),
            hostname: "192.0.2.1".to_owned(),
            auth_plugin: mysql::AuthTiDBSessionToken.to_owned(),
            ..UserIdentity::default()
        };
        assert_eq!(
            up.connection_verification_with_session_token_store(
                &uid_other_host,
                "testuser",
                "%",
                &tok_local,
                &[],
                None,
                false,
                None,
                Some(&verifier),
            )
            .unwrap_err()
            .code(),
            errno::ErrAccessDenied as isize
        );

        // 5. Direct unit test of empty `auth_user = ""` verification (note: `matchIdentity` in
        //    both Go v8.5.8 and tidb-rs looks up exact usernames and does not match `''@'host'` at
        //    login; this checks `validate_token` behavior in isolation when `auth_user == ""`).
        let uid_anon = UserIdentity {
            username: "bob".to_owned(),
            hostname: "127.0.0.1".to_owned(),
            auth_plugin: mysql::AuthTiDBSessionToken.to_owned(),
            ..UserIdentity::default()
        };
        let tok_login_name = signer
            .create_token("bob", "")
            .unwrap()
            .marshal_json()
            .unwrap();
        assert_eq!(
            up.connection_verification_with_session_token_store(
                &uid_anon,
                "",
                "localhost",
                &tok_login_name,
                &[],
                None,
                false,
                None,
                Some(&verifier),
            )
            .unwrap_err()
            .code(),
            errno::ErrAccessDenied as isize
        );
        let tok_anon = signer
            .create_token("", "localhost")
            .unwrap()
            .marshal_json()
            .unwrap();
        up.connection_verification_with_session_token_store(
            &uid_anon,
            "",
            "localhost",
            &tok_anon,
            &[],
            None,
            false,
            None,
            Some(&verifier),
        )
        .expect("token bound to anonymous matched account ('', 'localhost') must succeed");
    }

    #[test]
    fn validate_token_rejects_expired_and_overlong_lifetime_with_valid_signature() {
        let kp = rcgen::KeyPair::generate_for(&rcgen::PKCS_ED25519).unwrap();
        let cert = rcgen::CertificateParams::new(vec!["expiry-test".to_owned()])
            .unwrap()
            .self_signed(&kp)
            .unwrap();
        let cert_file = TempFile::new("expiry.crt", &cert.pem());
        let key_file = TempFile::new("expiry.key", &kp.serialize_pem());

        let signer = SessionTokenCertStore::new();
        signer.configure_paths(cert_file.path_str(), key_file.path_str());
        let verifier = SessionTokenCertStore::new();
        verifier.set_cert_path(cert_file.path_str());

        let t0 = Time::parse_strict_rfc3339("2026-12-02T12:00:00Z").unwrap();
        verifier.reload_at(t0.clone()).unwrap();

        // Case 1: validly signed short-lived token (`expire_time = t0 + 10s`), checked at `t0 + 15s`
        // (`now > expire_time` while `now < sign_time + TOKEN_LIFETIME`). Independently pins the
        // `now.after(&token.expire_time)` check.
        let mut short_tok = SessionToken {
            username: "root".to_owned(),
            hostname: "%".to_owned(),
            sign_time: t0.clone(),
            expire_time: t0.add(10 * time::SECOND),
            signature: Vec::new(),
        };
        let unsigned_short = short_tok.marshal_json().unwrap();
        short_tok.signature = signer.sign(&unsigned_short).unwrap();
        let signed_short = short_tok.marshal_json().unwrap();

        verifier
            .validate_token_at(&signed_short, "root", "%", t0.add(5 * time::SECOND))
            .expect("valid before expire_time");
        let err = verifier
            .validate_token_at(&signed_short, "root", "%", t0.add(15 * time::SECOND))
            .unwrap_err();
        assert_eq!(err.code(), errno::ErrCannotMigrateSession as isize);
        assert!(
            err.to_string().contains("token expired"),
            "unexpected error: {err}"
        );

        // Case 2: validly signed forged long-lifetime token (`expire_time = t0 + 10m`), checked at
        // `t0 + 2m` (`now < expire_time` while `now > sign_time + TOKEN_LIFETIME`). Independently
        // pins the `token.sign_time.add(TOKEN_LIFETIME).before(&now)` check.
        let mut long_tok = SessionToken {
            username: "root".to_owned(),
            hostname: "%".to_owned(),
            sign_time: t0.clone(),
            expire_time: t0.add(10 * time::MINUTE),
            signature: Vec::new(),
        };
        let unsigned_long = long_tok.marshal_json().unwrap();
        long_tok.signature = signer.sign(&unsigned_long).unwrap();
        let signed_long = long_tok.marshal_json().unwrap();

        verifier
            .validate_token_at(&signed_long, "root", "%", t0.add(30 * time::SECOND))
            .expect("valid within TOKEN_LIFETIME");
        let err = verifier
            .validate_token_at(&signed_long, "root", "%", t0.add(2 * time::MINUTE))
            .unwrap_err();
        assert_eq!(err.code(), errno::ErrCannotMigrateSession as isize);
        assert!(
            err.to_string().contains("token lifetime is too long"),
            "unexpected error: {err}"
        );
    }
}
