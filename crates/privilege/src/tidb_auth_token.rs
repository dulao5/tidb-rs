//! go-file: pkg/privilege/privileges/tidb_auth_token.go
//!
//! Local-file JWKS loader, periodic refresh on an explicit Tokio runtime handle, and JWS/JWT
//! verification using `ring` (`RS256/384/512`, `PS256/384/512`, `ES256`, `ES384`, `EdDSA`,
//! `HS256/384/512`; `ES512` fails closed per ruling `R40`).

use std::sync::{Arc, LazyLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use arc_swap::ArcSwapOption;
use base64::Engine as _;
use base64::engine::general_purpose::{STANDARD, STANDARD_NO_PAD, URL_SAFE, URL_SAFE_NO_PAD};
use parking_lot::RwLock;
use ring::{hmac, signature};
use serde::Deserialize;
use serde_json::{Map, Value};
use tidb_base::{Error, errors};
use tokio_util::sync::CancellationToken;

use crate::cache::UserRecord;

/// Default token lifetime window from `iat` (Go `privileges.go` `defaultTokenLife = 15 * time.Minute`).
pub const DEFAULT_TOKEN_LIFE: Duration = Duration::from_secs(15 * 60);

/// Validated, pre-decoded JWK entry matching `jwx/v2/jwk.ParseKey` strictness.
#[derive(Clone, Debug)]
struct JwkEntry {
    kty: String,
    kid: Option<String>,
    alg: Option<String>,
    key_use: Option<String>,
    // Pre-decoded RSA components
    n: Option<Vec<u8>>,
    e: Option<Vec<u8>>,
    // Pre-decoded EC / OKP components
    crv: Option<String>,
    x: Option<Vec<u8>>,
    y: Option<Vec<u8>>,
    // Pre-decoded symmetric HMAC key
    k: Option<Vec<u8>>,
}

/// Decodes base64 matching `jwx/v2/internal/base64` (`defaultDecoder`): accepts raw or padded,
/// URL-safe or standard base64.
// glue: jwx v2 defaultDecoder base64 decoding
fn decode_jwx_base64(s: &str) -> Result<Vec<u8>, Error> {
    let is_raw = !s.ends_with('=');
    let is_url = !s.contains(['+', '/']);
    let res = match (is_raw, is_url) {
        (true, true) => URL_SAFE_NO_PAD.decode(s),
        (false, true) => URL_SAFE.decode(s),
        (true, false) => STANDARD_NO_PAD.decode(s),
        (false, false) => STANDARD.decode(s),
    };
    res.map_err(|e| errors::new(format!("invalid base64: {e}")))
}

// glue: optional JWK string field matching jwx AssignNextStringToken (null -> empty string)
fn parse_opt_jwk_string(map: &Map<String, Value>, field: &str) -> Result<Option<String>, Error> {
    match map.get(field) {
        None => Ok(None),
        Some(Value::Null) => Ok(Some(String::new())),
        Some(Value::String(s)) => Ok(Some(s.clone())),
        Some(_) => Err(errors::new(format!(
            "failed to decode value for key {field}: expected string"
        ))),
    }
}

// glue: required JWK base64 byte-slice field matching jwx AssignNextBytesToken
fn parse_req_jwk_bytes(map: &Map<String, Value>, field: &str) -> Result<Vec<u8>, Error> {
    match map.get(field) {
        None => Err(errors::new(format!("required field {field} is missing"))),
        Some(Value::Null) => Ok(Vec::new()),
        Some(Value::String(s)) => decode_jwx_base64(s)
            .map_err(|e| errors::new(format!("failed to decode value for key {field}: {e}"))),
        Some(_) => Err(errors::new(format!(
            "failed to decode value for key {field}: expected base64 string"
        ))),
    }
}

// glue: required JWK elliptic curve name matching jwx jwa.EllipticCurveAlgorithm.Accept
fn parse_req_jwk_crv(map: &Map<String, Value>) -> Result<String, Error> {
    match map.get("crv") {
        None => Err(errors::new("required field crv is missing")),
        Some(Value::String(s)) => Ok(s.clone()),
        Some(_) => Err(errors::new("invalid jwa.EllipticCurveAlgorithm value")),
    }
}

/// Parses and validates a single JWK object matching `jwx/v2/jwk.ParseKey`.
// glue: jwx v2 jwk.ParseKey strict validation
fn parse_jwk_entry(val: &Value) -> Result<JwkEntry, Error> {
    let map = val
        .as_object()
        .ok_or_else(|| errors::new("expected JWK JSON object"))?;
    let kty = match map.get("kty") {
        Some(Value::String(s)) => s.as_str(),
        _ => return Err(errors::new("invalid key type from JSON ()")),
    };
    if !matches!(kty, "RSA" | "EC" | "OKP" | "oct") {
        return Err(errors::new(format!("invalid key type from JSON ({kty})")));
    }

    let kid = parse_opt_jwk_string(map, "kid")?;
    let alg = parse_opt_jwk_string(map, "alg")?;
    let key_use = parse_opt_jwk_string(map, "use")?;

    let mut entry = JwkEntry {
        kty: kty.to_owned(),
        kid,
        alg,
        key_use,
        n: None,
        e: None,
        crv: None,
        x: None,
        y: None,
        k: None,
    };

    match kty {
        "RSA" => {
            entry.n = Some(parse_req_jwk_bytes(map, "n")?);
            entry.e = Some(parse_req_jwk_bytes(map, "e")?);
        }
        "EC" => {
            entry.crv = Some(parse_req_jwk_crv(map)?);
            entry.x = Some(parse_req_jwk_bytes(map, "x")?);
            entry.y = Some(parse_req_jwk_bytes(map, "y")?);
        }
        "OKP" => {
            entry.crv = Some(parse_req_jwk_crv(map)?);
            entry.x = Some(parse_req_jwk_bytes(map, "x")?);
        }
        "oct" => {
            entry.k = Some(parse_req_jwk_bytes(map, "k")?);
        }
        _ => unreachable!(),
    }

    Ok(entry)
}

#[derive(Debug, Deserialize)]
struct JwsHeader {
    #[serde(default)]
    #[allow(dead_code)]
    alg: Option<String>,
    #[serde(default)]
    kid: Option<String>,
}

/// Contains a JSON Web Key Set (JWKS) loaded from a local file path and refreshed periodically.
///
/// Mirrors Go `privileges.JWKSImpl` without `unsafe`: the active key set is held in an
/// `ArcSwapOption` for lock-free reads.
pub struct JwksImpl {
    set: ArcSwapOption<Vec<JwkEntry>>,
    filepath: RwLock<String>,
}

/// Global JWKS store used by `tidb_auth_token` authentication (Go `privileges.GlobalJWKS`).
pub static GLOBAL_JWKS: LazyLock<Arc<JwksImpl>> = LazyLock::new(|| Arc::new(JwksImpl::new()));

impl JwksImpl {
    /// Creates an empty [`JwksImpl`] with no loaded keys.
    // glue: constructor
    pub fn new() -> Self {
        Self {
            set: ArcSwapOption::empty(),
            filepath: RwLock::new(String::new()),
        }
    }

    /// Loads (or reloads) the JWKS JSON document (either a `{"keys":[...]}` set or a single
    /// JWK object, matching `jwx/v2/jwk.Parse`) from the configured local file path.
    // go: JWKSImpl.load L1
    pub fn load(&self) -> Result<(), Error> {
        let path = self.filepath.read().clone();
        if path.is_empty() {
            return Err(errors::new("JWKS filepath is empty"));
        }
        let raw = std::fs::read(&path)
            .map_err(|e| errors::new(format!("failed to read JWKS file '{path}': {e}")))?;
        let val: Value = serde_json::from_slice(&raw)
            .map_err(|e| errors::new(format!("failed to parse JWKS JSON: {e}")))?;
        let keys = match val {
            Value::Object(ref map) if map.contains_key("keys") => match map.get("keys") {
                Some(Value::Null) => Vec::new(),
                Some(Value::Array(items)) => {
                    let mut out = Vec::with_capacity(items.len());
                    for (idx, item) in items.iter().enumerate() {
                        let entry = parse_jwk_entry(item).map_err(|e| {
                            errors::new(format!("failed to decode key #{idx} in \"keys\": {e}"))
                        })?;
                        out.push(entry);
                    }
                    out
                }
                _ => {
                    return Err(errors::new(
                        "failed to parse JWKS JSON: \"keys\" must be an array or null",
                    ));
                }
            },
            Value::Object(_) => {
                let entry = parse_jwk_entry(&val).map_err(|e| {
                    errors::new(format!("failed to parse sole key in key set: {e}"))
                })?;
                vec![entry]
            }
            _ => {
                return Err(errors::new(
                    "failed to parse JWKS JSON: expected JSON object",
                ));
            }
        };
        self.set.store(Some(Arc::new(keys)));
        Ok(())
    }

    /// Verifies a compact JWS token against the currently loaded JWKS, returning the decoded
    /// payload bytes on success.
    ///
    /// Matches Go `jwx v2.0.21` `jws.Verify(..., jws.WithKeySet(set))` defaults:
    /// - requires non-empty `kid` in the JWS header;
    /// - selects only the first JWK with matching `kid`;
    /// - requires non-empty `alg` on the selected JWK (no algorithm inference);
    /// - verifies using the selected JWK's `alg`.
    // go: JWKSImpl.verify L2 (ruling R40: verifies RS*/PS*/ES256/ES384/EdDSA/HS* with ring; ES512 and RSA <2048/>8192 fail closed)
    pub fn verify(&self, token_bytes: &[u8]) -> Result<Vec<u8>, Error> {
        let keys = self
            .set
            .load_full()
            .ok_or_else(|| errors::new("No valid JWKS yet"))?;
        let token_str = std::str::from_utf8(token_bytes).map_err(|_| errors::new("Invalid JWT"))?;
        let mut split = token_str.split('.');
        let (Some(header_b64), Some(payload_b64), Some(sig_b64), None) =
            (split.next(), split.next(), split.next(), split.next())
        else {
            return Err(errors::new("Invalid JWT"));
        };

        let header_bytes = URL_SAFE_NO_PAD
            .decode(header_b64)
            .map_err(|e| errors::new(format!("invalid JWS header base64: {e}")))?;
        let header: JwsHeader = serde_json::from_slice(&header_bytes)
            .map_err(|e| errors::new(format!("invalid JWS header JSON: {e}")))?;

        let want_kid = header
            .kid
            .as_deref()
            .filter(|k| !k.is_empty())
            .ok_or_else(|| {
                errors::new("failed to find matching key: no key ID (\"kid\") specified in token")
            })?;

        let sig_bytes = URL_SAFE_NO_PAD
            .decode(sig_b64)
            .map_err(|e| errors::new(format!("invalid JWS signature base64: {e}")))?;
        let payload_bytes = URL_SAFE_NO_PAD
            .decode(payload_b64)
            .map_err(|e| errors::new(format!("invalid JWS payload base64: {e}")))?;

        let signing_input = format!("{header_b64}.{payload_b64}");

        // jwx v2.0.21 WithKeySet: LookupKeyID returns ONLY the first key matching `kid`.
        let Some(key) = keys.iter().find(|k| k.kid.as_deref() == Some(want_kid)) else {
            return Err(errors::new(format!(
                "failed to find matching key: key with kid {want_kid:?} not found"
            )));
        };

        // Skip non-signature keys (`use` non-empty and `!= "sig"`), matching jwx key_provider.go:113.
        if let Some(key_use) = &key.key_use
            && !key_use.is_empty()
            && key_use != "sig"
        {
            return Err(errors::new(
                "could not verify message using any of the signatures or keys",
            ));
        }

        // jwx v2.0.21 WithKeySet defaults to requireAlg / inferAlgorithm=false: key MUST carry `alg`.
        let key_alg = key
            .alg
            .as_deref()
            .filter(|a| !a.is_empty())
            .ok_or_else(|| {
                errors::new("could not verify message using any of the signatures or keys")
            })?;
        if key_alg == "ES512" {
            return Err(errors::new(
                "unsupported JWS algorithm ES512 (P-521 not supported, ruling R40)",
            ));
        }
        if !key_compatible_with_alg(key, key_alg) {
            return Err(errors::new(
                "could not verify message using any of the signatures or keys",
            ));
        }

        verify_jws_with_key(key, key_alg, signing_input.as_bytes(), &sig_bytes)?;
        Ok(payload_bytes)
    }

    /// Configures `jwks_path`, performs an initial local load, and (when `runtime`, `cancel`,
    /// and a positive `interval` are provided) spawns a background periodic refresh task onto
    /// `runtime` (e.g. `ControlRuntime::handle()`).
    // go: JWKSImpl.LoadJWKS4AuthToken L2 (runs periodic refresh on an explicit tokio Handle + CancellationToken instead of a raw goroutine + WaitGroup)
    pub fn load_jwks_for_auth_token(
        self: &Arc<Self>,
        runtime: Option<&tokio::runtime::Handle>,
        cancel: Option<CancellationToken>,
        jwks_path: impl Into<String>,
        interval: Duration,
    ) -> Result<(), Error> {
        let jwks_path = jwks_path.into();
        *self.filepath.write() = jwks_path.clone();
        if !interval.is_zero()
            && let (Some(rt), Some(tok)) = (runtime, cancel)
        {
            let this = Arc::clone(self);
            let path_for_task = jwks_path;
            rt.spawn(async move {
                let mut ticker = tokio::time::interval(interval);
                // First tick fires immediately; skip it because the initial synchronous load runs below.
                ticker.tick().await;
                loop {
                    tokio::select! {
                        () = tok.cancelled() => return,
                        _ = ticker.tick() => {}
                    }
                    if this.load().is_err() {
                        tidb_base::log_error!(
                            "Fail to load JWKS",
                            "path" => path_for_task.as_str(),
                            "interval" => interval,
                        );
                    }
                }
            });
        }
        self.load()
    }

    /// Sets the filepath directly (helper for synchronous unit tests).
    // glue: filepath setter
    #[cfg(test)]
    pub(crate) fn set_filepath(&self, path: impl Into<String>) {
        *self.filepath.write() = path.into();
    }

    /// Verifies the JWT signature and decodes its JSON claims, reloading the local JWKS file up
    /// to `retry_time` times if verification fails (e.g. after key rotation).
    // go: JWKSImpl.checkSigWithRetry L1
    pub fn check_sig_with_retry(
        &self,
        token_string: &str,
        mut retry_time: isize,
    ) -> Result<Map<String, Value>, Error> {
        if token_string.split('.').count() != 3 {
            return Err(errors::new("Invalid JWT"));
        }
        let mut last_err: Option<Error> = None;
        while retry_time >= 0 {
            retry_time -= 1;

            let verified_payload = match self.verify(token_string.as_bytes()) {
                Ok(p) => p,
                Err(e) => {
                    last_err = Some(e);
                    self.load()?;
                    continue;
                }
            };

            match serde_json::from_slice::<Value>(&verified_payload) {
                Ok(Value::Object(mut map)) => match validate_and_normalize_jwt_claims(&mut map) {
                    Ok(()) => return Ok(map),
                    Err(e) => {
                        last_err = Some(e);
                        continue;
                    }
                },
                Ok(_) => {
                    last_err = Some(errors::new("JWT payload is not a JSON object"));
                    continue;
                }
                Err(e) => {
                    last_err = Some(errors::new(format!("invalid JWT payload JSON: {e}")));
                    continue;
                }
            }
        }
        let base = last_err.map(|e| e.to_string()).unwrap_or_default();
        Err(errors::new(format!(
            "Retry time has been spent out: {base}"
        )))
    }
}

impl Default for JwksImpl {
    // glue: Default impl
    fn default() -> Self {
        Self::new()
    }
}

/// Formats a claim value for Go-compatible error messages (`Wrong 'sub': bob`, without extra
/// quotes for strings).
// glue: Go %s/%v formatting for JWT claim mismatch errors
fn format_claim_value(val: &Value) -> String {
    match val {
        Value::String(s) => s.clone(),
        other => other.to_string(),
    }
}

/// Parses a JWT `NumericDate` string matching `jwx v2.0.21` `jwt/internal/types/date.go`
/// `parseNumericString` (`Pedantic == 0`, `ParsePrecision == 0`):
/// - strings consisting exclusively of ASCII digits and `.` are parsed as whole Unix seconds
///   before the first `.` (when `.` is at index `> 0`), checked against `i64`;
/// - any other string falls back to strict RFC 3339 parsing, preserving nanosecond precision.
// glue: jwx v2.0.21 jwt/internal/types/date.go parseNumericString
fn parse_numeric_string(x: &str) -> Option<(i64, u32)> {
    if !x.bytes().all(|b| b.is_ascii_digit() || b == b'.') {
        let tv = tidb_base::gostd::time::Time::parse_strict_rfc3339(x).ok()?;
        return Some((tv.unix(), tv.nanosecond() as u32));
    }
    let whole = match x.find('.') {
        Some(i) if i > 0 => &x[..i],
        _ => x,
    };
    let secs = whole.parse::<i64>().ok()?;
    Some((secs, 0))
}

/// Parses a JWT `NumericDate` claim (`iat`/`exp`/`nbf`) matching `jwx v2.0.21`
/// `jwt/internal/types/date.go` (`NumericDate.UnmarshalJSON` + `Accept`).
// glue: jwx/v2 NumericDate parser
fn parse_numeric_date(val: &Value) -> Option<(i64, u32)> {
    match val {
        Value::Number(n) => {
            let f = n.as_f64()?;
            if !f.is_finite() {
                return None;
            }
            let formatted = format!("{f:.9}");
            parse_numeric_string(&formatted)
        }
        Value::String(s) => parse_numeric_string(s),
        _ => None,
    }
}

/// Validates and normalizes registered JWT claims matching Go `jwx v2.0.21`
/// `stdToken.UnmarshalJSON` (`jwt/token_gen.go:388-474`):
/// - `iss`, `sub`, `jti`: string or `null` (`null` normalizes to `""`);
/// - `aud`: string or array of strings (`null` is rejected by `StringList.UnmarshalJSON`);
/// - `exp`, `nbf`, `iat`: valid `NumericDate` (`null` is rejected by `NumericDate.UnmarshalJSON`).
// glue: jwx v2.0.21 jwt.stdToken.UnmarshalJSON claim type validation
fn validate_and_normalize_jwt_claims(claims: &mut Map<String, Value>) -> Result<(), Error> {
    for key in ["iss", "sub", "jti"] {
        match claims.get(key) {
            None | Some(Value::String(_)) => {}
            Some(Value::Null) => {
                claims.insert(key.to_owned(), Value::String(String::new()));
            }
            Some(_) => {
                return Err(errors::new(format!(
                    "failed to decode value for key {key}: expected string"
                )));
            }
        }
    }

    match claims.get("aud") {
        None | Some(Value::String(_)) => {}
        Some(Value::Array(items)) => {
            if !items.iter().all(Value::is_string) {
                return Err(errors::new(
                    "failed to decode value for key aud: invalid list element type",
                ));
            }
        }
        Some(_) => {
            return Err(errors::new(
                "failed to decode value for key aud: invalid type",
            ));
        }
    }

    for key in ["exp", "nbf", "iat"] {
        if let Some(v) = claims.get(key)
            && parse_numeric_date(v).is_none()
        {
            return Err(errors::new(format!(
                "failed to decode value for key {key}: invalid NumericDate"
            )));
        }
    }

    Ok(())
}

/// Validates JWT `sub`, `email`, `iat` (within `token_life`), `exp`, and `iss` claims against
/// `record` at the current system time.
// go: pkg/privilege/privileges/privileges.go checkAuthTokenClaims L1
pub fn check_auth_token_claims(
    claims: &Map<String, Value>,
    record: &UserRecord,
    token_life: Duration,
) -> Result<(), Error> {
    check_auth_token_claims_inner(claims, record, token_life, SystemTime::now())
}

// glue: time-parameterized helper for check_auth_token_claims
fn check_auth_token_claims_inner(
    claims: &Map<String, Value>,
    record: &UserRecord,
    token_life: Duration,
    now: SystemTime,
) -> Result<(), Error> {
    match claims.get("sub") {
        None => return Err(errors::new("lack 'sub'")),
        Some(Value::String(sub)) if sub == &record.base.user => {}
        Some(Value::Null) if record.base.user.is_empty() => {}
        Some(Value::Null) => return Err(errors::new("Wrong 'sub': ")),
        Some(other) => {
            return Err(errors::new(format!(
                "Wrong 'sub': {}",
                format_claim_value(other)
            )));
        }
    }

    match claims.get("email") {
        None => return Err(errors::new("lack 'email'")),
        Some(Value::String(email)) if email == &record.email => {}
        Some(other) => {
            return Err(errors::new(format!(
                "Wrong 'email': {}",
                format_claim_value(other)
            )));
        }
    }

    let now_dur = now.duration_since(UNIX_EPOCH).unwrap_or(Duration::ZERO);
    let now_pair = (now_dur.as_secs() as i64, now_dur.subsec_nanos());

    let iat_val = claims.get("iat").ok_or_else(|| errors::new("lack 'iat'"))?;
    let (iat_secs, iat_nanos) = parse_numeric_date(iat_val)
        .ok_or_else(|| errors::new(format!("iat: {iat_val} is not a value of time.Time")))?;
    let total_nanos = u64::from(iat_nanos) + u64::from(token_life.subsec_nanos());
    let carry_secs = (total_nanos / 1_000_000_000) as i64;
    let life_nanos = (total_nanos % 1_000_000_000) as u32;
    let life_end = (
        iat_secs
            .saturating_add(token_life.as_secs() as i64)
            .saturating_add(carry_secs),
        life_nanos,
    );
    if now_pair > life_end {
        return Err(errors::new("the token has been out of its life time"));
    }
    if now_pair < (iat_secs, iat_nanos) {
        return Err(errors::new("the token is issued at a future time"));
    }

    let exp_val = claims.get("exp").ok_or_else(|| errors::new("lack 'exp'"))?;
    let (exp_secs, exp_nanos) = parse_numeric_date(exp_val)
        .ok_or_else(|| errors::new(format!("exp: {exp_val} is not a value of time.Time")))?;
    if now_pair > (exp_secs, exp_nanos) {
        return Err(errors::new("the token has been expired"));
    }

    // `iss` is not required if `token_issuer` is empty in `mysql.user`.
    match claims.get("iss") {
        Some(Value::String(iss)) if iss == &record.auth_token_issuer => {}
        Some(Value::Null) if record.auth_token_issuer.is_empty() => {}
        Some(Value::Null) => return Err(errors::new("Wrong 'iss': ")),
        Some(other) => {
            return Err(errors::new(format!(
                "Wrong 'iss': {}",
                format_claim_value(other)
            )));
        }
        None if !record.auth_token_issuer.is_empty() => return Err(errors::new("lack 'iss'")),
        None => {}
    }

    Ok(())
}

// glue: checks whether a JWK's key type and curve can verify `alg`
fn key_compatible_with_alg(key: &JwkEntry, alg: &str) -> bool {
    match alg {
        "RS256" | "RS384" | "RS512" | "PS256" | "PS384" | "PS512" => key.kty == "RSA",
        "ES256" => key.kty == "EC" && key.crv.as_deref() == Some("P-256"),
        "ES384" => key.kty == "EC" && key.crv.as_deref() == Some("P-384"),
        "EdDSA" => key.kty == "OKP" && key.crv.as_deref() == Some("Ed25519"),
        "HS256" | "HS384" | "HS512" => key.kty == "oct",
        _ => false,
    }
}

// glue: verifies a JWS signature with one compatible JWK using `ring`
fn verify_jws_with_key(
    key: &JwkEntry,
    alg: &str,
    signing_input: &[u8],
    sig_bytes: &[u8],
) -> Result<(), Error> {
    match alg {
        "RS256" | "RS384" | "RS512" | "PS256" | "PS384" | "PS512" => {
            let n = key
                .n
                .as_deref()
                .ok_or_else(|| errors::new("RSA JWK missing 'n'"))?;
            let e = key
                .e
                .as_deref()
                .ok_or_else(|| errors::new("RSA JWK missing 'e'"))?;
            let ring_alg: &signature::RsaParameters = match alg {
                "RS256" => &signature::RSA_PKCS1_2048_8192_SHA256,
                "RS384" => &signature::RSA_PKCS1_2048_8192_SHA384,
                "RS512" => &signature::RSA_PKCS1_2048_8192_SHA512,
                "PS256" => &signature::RSA_PSS_2048_8192_SHA256,
                "PS384" => &signature::RSA_PSS_2048_8192_SHA384,
                "PS512" => &signature::RSA_PSS_2048_8192_SHA512,
                _ => unreachable!(),
            };
            let pub_key = signature::RsaPublicKeyComponents { n, e };
            pub_key
                .verify(ring_alg, signing_input, sig_bytes)
                .map_err(|_| errors::new("RSA JWS signature verification failed"))
        }
        "ES256" | "ES384" => {
            let (coord_len, ring_alg): (usize, &'static signature::EcdsaVerificationAlgorithm) =
                match alg {
                    "ES256" => (32, &signature::ECDSA_P256_SHA256_FIXED),
                    "ES384" => (48, &signature::ECDSA_P384_SHA384_FIXED),
                    _ => unreachable!(),
                };
            let x = key
                .x
                .as_deref()
                .ok_or_else(|| errors::new("EC JWK missing 'x'"))?;
            let y = key
                .y
                .as_deref()
                .ok_or_else(|| errors::new("EC JWK missing 'y'"))?;
            if x.len() > coord_len || y.len() > coord_len {
                return Err(errors::new("EC JWK coordinate length exceeds curve size"));
            }
            let mut uncompressed = Vec::with_capacity(1 + coord_len * 2);
            uncompressed.push(0x04);
            uncompressed.resize(1 + coord_len - x.len(), 0);
            uncompressed.extend_from_slice(x);
            let y_pad = coord_len - y.len();
            uncompressed.extend(std::iter::repeat_n(0u8, y_pad));
            uncompressed.extend_from_slice(y);

            let pub_key = signature::UnparsedPublicKey::new(ring_alg, uncompressed);
            pub_key
                .verify(signing_input, sig_bytes)
                .map_err(|_| errors::new("ECDSA JWS signature verification failed"))
        }
        "EdDSA" => {
            let x = key
                .x
                .as_deref()
                .ok_or_else(|| errors::new("OKP JWK missing 'x'"))?;
            let pub_key = signature::UnparsedPublicKey::new(&signature::ED25519, x);
            pub_key
                .verify(signing_input, sig_bytes)
                .map_err(|_| errors::new("EdDSA JWS signature verification failed"))
        }
        "HS256" | "HS384" | "HS512" => {
            let k = key
                .k
                .as_deref()
                .ok_or_else(|| errors::new("oct JWK missing 'k'"))?;
            if k.is_empty() {
                return Err(errors::new("missing key while signing payload"));
            }
            let ring_alg = match alg {
                "HS256" => hmac::HMAC_SHA256,
                "HS384" => hmac::HMAC_SHA384,
                "HS512" => hmac::HMAC_SHA512,
                _ => unreachable!(),
            };
            let hkey = hmac::Key::new(ring_alg, k);
            hmac::verify(&hkey, signing_input, sig_bytes)
                .map_err(|_| errors::new("HMAC JWS signature verification failed"))
        }
        other => Err(errors::new(format!("unsupported JWS algorithm '{other}'"))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ring::rand::SystemRandom;
    use ring::signature::{
        ECDSA_P256_SHA256_FIXED_SIGNING, ECDSA_P384_SHA384_FIXED_SIGNING, EcdsaKeyPair,
        Ed25519KeyPair, KeyPair as _, RSA_PKCS1_SHA256, RSA_PKCS1_SHA384, RSA_PKCS1_SHA512,
        RSA_PSS_SHA256, RSA_PSS_SHA384, RSA_PSS_SHA512, RsaKeyPair,
    };
    use serde_json::json;
    use tidb_base::mysql::PrivilegeType;

    // Throwaway test-only 2048-bit RSA PKCS#1 DER key for exercising RS256/384/512 & PS256/384/512.
    const TEST_RSA_PKCS1_DER_B64: &str = concat!(
        "MIIEowIBAAKCAQEAl8n3oSAyvpPF7zDVUrZK0yadMOoR9q+ovjvVFiVoBpxug12X",
        "LhkT5GFpVSDEwZ6h1wIc55CJMmmEbN1meAkt0ici0KQylylwwyQFvLI1R40lM6iP",
        "5x1XDe9sZdEpzBs7R1ykogQRmDeOOAIbpDXtpYztmOXDnQ/tZOmagzjqqX7W4Pw+",
        "aN51W2q6faJFg3LhuvmqQQO6yCT3LUUWoMpW/PGn2Z1c1a77rvKbI4sDiylc/aiQ",
        "jsfbgErnZ1aDd+2Rpe09/0JFyOWIzQqxuXFw32eMiszIXYZkJP3AJic6QYpKPjl/",
        "UOOlJoVmR65yiebfnr58hjv46q/WpVMGxwY/lQIDAQABAoIBAAOSeY/C2I7gSWs3",
        "T1M9U7DOcCqY3PKyRZqx1nJJT75qwLW6ESHA7f/qREwAPmvUFjj00BtUV8uQ7NCR",
        "u/nyiq/Zw0RSaO0NHkiUDh0tEHtDmMQzdleDuusVXwwHtR/G5Z6TUT3i3KB5cOZj",
        "3k9UrugTffqi2vdU9aBHWHSNdVr8cOjm5z01ZDcMu0392iyX+l79xmDw4BsSNwNv",
        "Mu6c08mdaicttbE6RqJ5w1YAi6ehnR8Aw7wgpJw2NLg0HuWWZpsq6vL/7ogGWfgV",
        "QuEMuGizTjLPYDt9bEBkCkUJdSJ5XMQBc7UTZPdVLZzVbv5RqOayXqGKj6IhPqWu",
        "Dyzfae0CgYEAxVraHHIo/mt0WneEwhf6ZPcXjYt7tDREZ1Mq8RxzJjzQsPoL8P6O",
        "jp9x3lW+o0ihBvOR/X4snuyD/9RBbkbTSajpHYmCsioK8vi+J9oMJ+iaOV+WBIcB",
        "wf2YfjDQzis/rWoe4EjfiG7QTircgMvqo600ytnwiho6W7SWIYr/GZ8CgYEAxOTU",
        "X80bziu5kRcE+c1Dp9CjwIaEJSCTsrYMeaVbDWDSRZ3OeAXUCqyfQRNPK/I1OFY8",
        "2WdoYQG+OsY7PfYTAEzgllIxTAi29JagQVeT9ecxGNWjQUmZ3eITwunuGf4WES0l",
        "IDBHDSkay4mWDasQx4ffc9TtreIvFd6jooVZgksCgYA9ZTodR1aBb6RO0Ie4agU3",
        "i7cEDbR6JxhwnGrrf1JDPwAdTmyQmGB49hlSdZJM8bdGlleAaNQwzJtz5vBEAjyQ",
        "2b9LtQ+3pWSqmb9uXmMRt0bjOl1NI0LkuqPJ/h23RbUVmcHpPEJuCys6ZhMa7lUc",
        "fjHCOXKfQ/GLve5GmRsrOQKBgQCwudQFyUxT2dtN56OHtD4tuo/Alvy1dnAb0FuS",
        "NGFtuKID6okQIesZSagH+RTvFQ+/6Wfkm3SM3cupZZR3IRAdDOPpCQ1Geev9zdU5",
        "0Sn1ZfYjnF5Uk4OQLQQfx2j326Bi+mqAYdTkcyih2HTe/9Snw8VFarGLiaFJt/SY",
        "Q6j70QKBgEFnjMoeUdyKIEDRpz2EsCF8+JocOiTDHumAT4Gs0uJta4obH1NlY6I2",
        "wJdAvZxGoM/kL5cxYQJzRcO9oTrKOZYpnxHsgeuY0OImJRf6imcgEvrjlgp4S9Wq",
        "dlG8Jh21WD8HbmmrF2l8Hdw9sh2+rxMzpyVkP16knYpTvsmcm1Y4",
    );

    fn make_jwt(header: Value, payload: Value, sign: impl FnOnce(&[u8]) -> Vec<u8>) -> String {
        let h = URL_SAFE_NO_PAD.encode(serde_json::to_vec(&header).unwrap());
        let p = URL_SAFE_NO_PAD.encode(serde_json::to_vec(&payload).unwrap());
        let input = format!("{h}.{p}");
        let sig = URL_SAFE_NO_PAD.encode(sign(input.as_bytes()));
        format!("{input}.{sig}")
    }

    fn write_temp_jwks(name: &str, doc: &Value) -> std::path::PathBuf {
        let dir =
            std::env::temp_dir().join(format!("tidb-rs-jwks-test-{}-{}", std::process::id(), name));
        let _ = std::fs::create_dir_all(&dir);
        let path = dir.join("jwks.json");
        std::fs::write(&path, serde_json::to_vec(doc).unwrap()).unwrap();
        path
    }

    fn read_der_tlv(buf: &[u8], expected_tag: u8) -> (&[u8], &[u8]) {
        assert_eq!(buf[0], expected_tag);
        let (len, hdr) = if buf[1] & 0x80 == 0 {
            (buf[1] as usize, 2usize)
        } else {
            let nbytes = (buf[1] & 0x7f) as usize;
            let mut len = 0usize;
            for &b in &buf[2..2 + nbytes] {
                len = (len << 8) | (b as usize);
            }
            (len, 2 + nbytes)
        };
        (&buf[hdr..hdr + len], &buf[hdr + len..])
    }

    fn rsa_pub_n_e(der: &[u8]) -> (Vec<u8>, Vec<u8>) {
        let (seq, rest) = read_der_tlv(der, 0x30);
        assert!(rest.is_empty());
        let (n_raw, rest) = read_der_tlv(seq, 0x02);
        let (e_raw, rest) = read_der_tlv(rest, 0x02);
        assert!(rest.is_empty());
        let n = n_raw.strip_prefix(&[0]).unwrap_or(n_raw).to_vec();
        let e = e_raw.strip_prefix(&[0]).unwrap_or(e_raw).to_vec();
        (n, e)
    }

    #[test]
    fn r40_jwks_ring_algorithms_and_es512_fail_closed() {
        let rng = SystemRandom::new();

        // RSA 2048 key (RS256/384/512 + PS256/384/512)
        let rsa_der = STANDARD.decode(TEST_RSA_PKCS1_DER_B64).unwrap();
        let rsa_kp = RsaKeyPair::from_der(&rsa_der).unwrap();
        let (rsa_n_bytes, rsa_e_bytes) = rsa_pub_n_e(rsa_kp.public().as_ref());
        let rsa_n = URL_SAFE_NO_PAD.encode(&rsa_n_bytes);
        let rsa_e = URL_SAFE_NO_PAD.encode(&rsa_e_bytes);

        // ECDSA P-256 (ES256)
        let p256_pkcs8 =
            EcdsaKeyPair::generate_pkcs8(&ECDSA_P256_SHA256_FIXED_SIGNING, &rng).unwrap();
        let p256_kp =
            EcdsaKeyPair::from_pkcs8(&ECDSA_P256_SHA256_FIXED_SIGNING, p256_pkcs8.as_ref(), &rng)
                .unwrap();
        let p256_pub = p256_kp.public_key().as_ref();
        assert_eq!(p256_pub.len(), 65);
        let p256_x = URL_SAFE_NO_PAD.encode(&p256_pub[1..33]);
        let p256_y = URL_SAFE_NO_PAD.encode(&p256_pub[33..65]);

        // ECDSA P-384 (ES384)
        let p384_pkcs8 =
            EcdsaKeyPair::generate_pkcs8(&ECDSA_P384_SHA384_FIXED_SIGNING, &rng).unwrap();
        let p384_kp =
            EcdsaKeyPair::from_pkcs8(&ECDSA_P384_SHA384_FIXED_SIGNING, p384_pkcs8.as_ref(), &rng)
                .unwrap();
        let p384_pub = p384_kp.public_key().as_ref();
        assert_eq!(p384_pub.len(), 97);
        let p384_x = URL_SAFE_NO_PAD.encode(&p384_pub[1..49]);
        let p384_y = URL_SAFE_NO_PAD.encode(&p384_pub[49..97]);

        // Ed25519 (EdDSA)
        let ed_pkcs8 = Ed25519KeyPair::generate_pkcs8(&rng).unwrap();
        let ed_kp = Ed25519KeyPair::from_pkcs8(ed_pkcs8.as_ref()).unwrap();
        let ed_x = URL_SAFE_NO_PAD.encode(ed_kp.public_key().as_ref());

        // Symmetric HMAC (HS256/384/512)
        let hmac_secret = b"super-secret-symmetric-key-for-tidb-rs-tests-0123456789";
        let hmac_k = URL_SAFE_NO_PAD.encode(hmac_secret);

        let jwks_doc = json!({
            "keys": [
                { "kty": "RSA", "kid": "rsa-rs256", "alg": "RS256", "use": "sig", "n": rsa_n, "e": rsa_e },
                { "kty": "RSA", "kid": "rsa-rs384", "alg": "RS384", "use": "sig", "n": rsa_n, "e": rsa_e },
                { "kty": "RSA", "kid": "rsa-rs512", "alg": "RS512", "use": "sig", "n": rsa_n, "e": rsa_e },
                { "kty": "RSA", "kid": "rsa-ps256", "alg": "PS256", "use": "sig", "n": rsa_n, "e": rsa_e },
                { "kty": "RSA", "kid": "rsa-ps384", "alg": "PS384", "use": "sig", "n": rsa_n, "e": rsa_e },
                { "kty": "RSA", "kid": "rsa-ps512", "alg": "PS512", "use": "sig", "n": rsa_n, "e": rsa_e },
                { "kty": "EC", "crv": "P-256", "kid": "ec256", "alg": "ES256", "use": "sig", "x": p256_x, "y": p256_y },
                { "kty": "EC", "crv": "P-384", "kid": "ec384", "alg": "ES384", "use": "sig", "x": p384_x, "y": p384_y },
                { "kty": "OKP", "crv": "Ed25519", "kid": "ed1", "alg": "EdDSA", "use": "sig", "x": ed_x },
                { "kty": "oct", "kid": "hm256", "alg": "HS256", "use": "sig", "k": hmac_k },
                { "kty": "oct", "kid": "hm384", "alg": "HS384", "use": "sig", "k": hmac_k },
                { "kty": "oct", "kid": "hm512", "alg": "HS512", "use": "sig", "k": hmac_k },
                { "kty": "oct", "kid": "no-alg", "use": "sig", "k": hmac_k },
                { "kty": "oct", "kid": "dup-kid", "alg": "HS256", "use": "sig", "k": URL_SAFE_NO_PAD.encode(b"wrong-first-key-0123456789012345") },
                { "kty": "oct", "kid": "dup-kid", "alg": "HS256", "use": "sig", "k": hmac_k },
                { "kty": "EC", "crv": "P-521", "kid": "ec521", "alg": "ES512", "use": "sig", "x": "AAAA", "y": "BBBB" }
            ]
        });
        let path = write_temp_jwks("r40", &jwks_doc);
        let jwks = JwksImpl::new();
        jwks.set_filepath(path.to_string_lossy().as_ref());
        jwks.load().unwrap();

        let payload = json!({ "sub": "alice", "email": "alice@example.com" });

        // RS256 / RS384 / RS512 / PS256 / PS384 / PS512
        for (alg, kid, padding) in [
            (
                "RS256",
                "rsa-rs256",
                &RSA_PKCS1_SHA256 as &dyn ring::signature::RsaEncoding,
            ),
            ("RS384", "rsa-rs384", &RSA_PKCS1_SHA384),
            ("RS512", "rsa-rs512", &RSA_PKCS1_SHA512),
            ("PS256", "rsa-ps256", &RSA_PSS_SHA256),
            ("PS384", "rsa-ps384", &RSA_PSS_SHA384),
            ("PS512", "rsa-ps512", &RSA_PSS_SHA512),
        ] {
            let tok = make_jwt(json!({"alg": alg, "kid": kid}), payload.clone(), |msg| {
                let mut sig = vec![0u8; rsa_kp.public().modulus_len()];
                rsa_kp.sign(padding, &rng, msg, &mut sig).unwrap();
                sig
            });
            let claims = jwks.check_sig_with_retry(&tok, 0).unwrap();
            assert_eq!(claims["sub"], "alice", "alg {alg} must verify");
        }

        // ES256
        let tok_es256 = make_jwt(
            json!({"alg": "ES256", "kid": "ec256"}),
            payload.clone(),
            |msg| p256_kp.sign(&rng, msg).unwrap().as_ref().to_vec(),
        );
        assert_eq!(
            jwks.check_sig_with_retry(&tok_es256, 0).unwrap()["sub"],
            "alice"
        );

        // ES384
        let tok_es384 = make_jwt(
            json!({"alg": "ES384", "kid": "ec384"}),
            payload.clone(),
            |msg| p384_kp.sign(&rng, msg).unwrap().as_ref().to_vec(),
        );
        assert_eq!(
            jwks.check_sig_with_retry(&tok_es384, 0).unwrap()["sub"],
            "alice"
        );

        // EdDSA
        let tok_ed = make_jwt(
            json!({"alg": "EdDSA", "kid": "ed1"}),
            payload.clone(),
            |msg| ed_kp.sign(msg).as_ref().to_vec(),
        );
        assert_eq!(
            jwks.check_sig_with_retry(&tok_ed, 0).unwrap()["sub"],
            "alice"
        );

        // HS256 / HS384 / HS512
        for (alg, kid, halg) in [
            ("HS256", "hm256", hmac::HMAC_SHA256),
            ("HS384", "hm384", hmac::HMAC_SHA384),
            ("HS512", "hm512", hmac::HMAC_SHA512),
        ] {
            let tok = make_jwt(json!({"alg": alg, "kid": kid}), payload.clone(), |msg| {
                let k = hmac::Key::new(halg, hmac_secret);
                hmac::sign(&k, msg).as_ref().to_vec()
            });
            assert_eq!(jwks.check_sig_with_retry(&tok, 0).unwrap()["sub"], "alice");
        }

        // jwx v2.0.21 WithKeySet negative checks:
        // 1. Token without `kid` MUST be rejected.
        let tok_no_kid = make_jwt(json!({"alg": "HS256"}), payload.clone(), |msg| {
            let k = hmac::Key::new(hmac::HMAC_SHA256, hmac_secret);
            hmac::sign(&k, msg).as_ref().to_vec()
        });
        assert!(
            jwks.verify(tok_no_kid.as_bytes()).is_err(),
            "token without kid must be rejected (jwx requireKid=true)"
        );

        // 2. JWK without `alg` MUST be rejected.
        let tok_no_alg = make_jwt(
            json!({"alg": "HS256", "kid": "no-alg"}),
            payload.clone(),
            |msg| {
                let k = hmac::Key::new(hmac::HMAC_SHA256, hmac_secret);
                hmac::sign(&k, msg).as_ref().to_vec()
            },
        );
        assert!(
            jwks.verify(tok_no_alg.as_bytes()).is_err(),
            "JWK without alg must be rejected (jwx inferAlgorithm=false)"
        );

        // 3. Duplicate `kid`: only the first key is tried (second key is NOT tried).
        let tok_dup = make_jwt(
            json!({"alg": "HS256", "kid": "dup-kid"}),
            payload.clone(),
            |msg| {
                let k = hmac::Key::new(hmac::HMAC_SHA256, hmac_secret);
                hmac::sign(&k, msg).as_ref().to_vec()
            },
        );
        assert!(
            jwks.verify(tok_dup.as_bytes()).is_err(),
            "duplicate kid must check first key only (jwx LookupKeyID)"
        );

        // 4. Header `alg` != key `alg`: verified using the key's `alg` (jwx behavior).
        let tok_key_alg = make_jwt(
            json!({"alg": "HS512", "kid": "hm256"}),
            payload.clone(),
            |msg| {
                let k = hmac::Key::new(hmac::HMAC_SHA256, hmac_secret);
                hmac::sign(&k, msg).as_ref().to_vec()
            },
        );
        assert_eq!(
            jwks.check_sig_with_retry(&tok_key_alg, 0).unwrap()["sub"],
            "alice"
        );

        // Ruling R40: ES512 (P-521) MUST fail closed.
        let tok_es512 = make_jwt(json!({"alg": "ES512", "kid": "ec521"}), payload, |_| {
            vec![1u8; 132]
        });
        let err = jwks.verify(tok_es512.as_bytes()).unwrap_err();
        assert!(
            err.to_string().contains("ES512"),
            "R40: ES512 must fail closed with clear error, got: {err}"
        );

        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    #[test]
    fn jwks_claims_validation_and_rotation_retry() {
        let now = UNIX_EPOCH + Duration::from_secs(1_700_000_000);
        let now_s = 1_700_000_000i64;
        let rec = UserRecord::new("%", "alice", PrivilegeType(0))
            .with_email("alice@example.com")
            .with_auth_token_issuer("issuer-a");

        let valid = json!({
            "sub": "alice",
            "email": "alice@example.com",
            "iat": now_s - 60,
            "exp": now_s + 300,
            "iss": "issuer-a",
        });
        assert!(
            check_auth_token_claims_inner(
                valid.as_object().unwrap(),
                &rec,
                DEFAULT_TOKEN_LIFE,
                now
            )
            .is_ok()
        );

        // String epoch, RFC3339, and fractional iat truncation (jwx NumericDate).
        let string_and_frac = json!({
            "sub": "alice",
            "email": "alice@example.com",
            "iat": (now_s as f64) + 0.4,
            "exp": "1999999999",
            "iss": "issuer-a",
        });
        assert!(
            check_auth_token_claims_inner(
                string_and_frac.as_object().unwrap(),
                &rec,
                DEFAULT_TOKEN_LIFE,
                now
            )
            .is_ok()
        );
        let rfc3339_claims = json!({
            "sub": "alice",
            "email": "alice@example.com",
            "iat": "2023-11-14T22:13:00Z",
            "exp": "2023-11-14T22:20:00Z",
            "iss": "issuer-a",
        });
        assert!(
            check_auth_token_claims_inner(
                rfc3339_claims.as_object().unwrap(),
                &rec,
                DEFAULT_TOKEN_LIFE,
                now
            )
            .is_ok()
        );

        // Claim mismatch log text must NOT quote string values (`Wrong 'sub': bob`).
        let bad_sub = json!({"sub": "bob", "email": "alice@example.com", "iat": now_s, "exp": now_s + 60, "iss": "issuer-a"});
        assert_eq!(
            check_auth_token_claims_inner(
                bad_sub.as_object().unwrap(),
                &rec,
                DEFAULT_TOKEN_LIFE,
                now
            )
            .unwrap_err()
            .to_string(),
            "Wrong 'sub': bob"
        );

        // Wrong sub / email / iss / expired iat (>15m) / future iat / expired exp
        for bad in [
            json!({"sub": "bob", "email": "alice@example.com", "iat": now_s, "exp": now_s + 60, "iss": "issuer-a"}),
            json!({"sub": "alice", "email": "wrong@example.com", "iat": now_s, "exp": now_s + 60, "iss": "issuer-a"}),
            json!({"sub": "alice", "email": "alice@example.com", "iat": now_s - 1000, "exp": now_s + 60, "iss": "issuer-a"}),
            json!({"sub": "alice", "email": "alice@example.com", "iat": now_s + 10, "exp": now_s + 60, "iss": "issuer-a"}),
            json!({"sub": "alice", "email": "alice@example.com", "iat": now_s - 60, "exp": now_s - 1, "iss": "issuer-a"}),
            json!({"sub": "alice", "email": "alice@example.com", "iat": now_s, "exp": now_s + 60}),
            json!({"sub": "alice", "email": "alice@example.com", "iat": now_s, "exp": now_s + 60, "iss": "issuer-b"}),
        ] {
            assert!(
                check_auth_token_claims_inner(
                    bad.as_object().unwrap(),
                    &rec,
                    DEFAULT_TOKEN_LIFE,
                    now
                )
                .is_err()
            );
        }

        // Single-JWK file (without "keys" wrapper) loads as a 1-key set (jwx jwk.Parse).
        let k1 = b"key-one-012345678901234567890123";
        let single_path = write_temp_jwks(
            "single",
            &json!({"kty": "oct", "kid": "solo", "alg": "HS256", "k": URL_SAFE_NO_PAD.encode(k1)}),
        );
        let solo_jwks = JwksImpl::new();
        solo_jwks.set_filepath(single_path.to_string_lossy().as_ref());
        solo_jwks.load().unwrap();
        let tok_solo = make_jwt(
            json!({"alg": "HS256", "kid": "solo"}),
            json!({"sub": "alice"}),
            |msg| {
                let hk = hmac::Key::new(hmac::HMAC_SHA256, k1);
                hmac::sign(&hk, msg).as_ref().to_vec()
            },
        );
        assert_eq!(
            solo_jwks.check_sig_with_retry(&tok_solo, 0).unwrap()["sub"],
            "alice"
        );
        let _ = std::fs::remove_dir_all(single_path.parent().unwrap());

        // Rotation retry: load key1, overwrite file with key2, check_sig_with_retry(tok2, 1) succeeds.
        let k2 = b"key-two-012345678901234567890123";
        let path = write_temp_jwks(
            "rotate",
            &json!({"keys": [{"kty": "oct", "kid": "k1", "alg": "HS256", "k": URL_SAFE_NO_PAD.encode(k1)}]}),
        );
        let jwks = JwksImpl::new();
        jwks.set_filepath(path.to_string_lossy().as_ref());
        jwks.load().unwrap();

        std::fs::write(
            &path,
            serde_json::to_vec(
                &json!({"keys": [{"kty": "oct", "kid": "k2", "alg": "HS256", "k": URL_SAFE_NO_PAD.encode(k2)}]}),
            )
            .unwrap(),
        )
        .unwrap();

        let tok2 = make_jwt(
            json!({"alg": "HS256", "kid": "k2"}),
            json!({"sub": "alice"}),
            |msg| {
                let hk = hmac::Key::new(hmac::HMAC_SHA256, k2);
                hmac::sign(&hk, msg).as_ref().to_vec()
            },
        );
        assert_eq!(jwks.check_sig_with_retry(&tok2, 1).unwrap()["sub"], "alice");
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    #[test]
    fn reject_empty_hmac_key_and_allow_empty_use_and_padded_base64() {
        let secret = b"secret-with-padding-len-25"; // 26 bytes -> padded URL_SAFE ends with "=="
        let padded_k = URL_SAFE.encode(secret);
        assert!(
            padded_k.ends_with('='),
            "test secret must produce '=' padding"
        );

        let jwks_doc = json!({
            "keys": [
                {"kty": "oct", "kid": "empty-k", "alg": "HS256", "k": ""},
                {"kty": "oct", "kid": "empty-use", "alg": "HS256", "use": "", "k": padded_k}
            ]
        });
        let path = write_temp_jwks("empty_k_use_pad", &jwks_doc);
        let jwks = JwksImpl::new();
        jwks.set_filepath(path.to_string_lossy().as_ref());
        // Matches Go jwk.Parse: k:"" loads as empty oct key without breaking sibling keys.
        jwks.load().unwrap();

        // Token signed with empty key `&[]` MUST be rejected (jwx jws/hmac.go:55).
        let tok_empty = make_jwt(
            json!({"alg": "HS256", "kid": "empty-k"}),
            json!({"sub": "alice", "email": "alice@example.com"}),
            |msg| {
                let hk = hmac::Key::new(hmac::HMAC_SHA256, &[]);
                hmac::sign(&hk, msg).as_ref().to_vec()
            },
        );
        let err = jwks.verify(tok_empty.as_bytes()).unwrap_err();
        assert!(
            err.to_string()
                .contains("missing key while signing payload"),
            "empty HMAC key must be rejected, got: {err}"
        );
        assert!(jwks.check_sig_with_retry(&tok_empty, 0).is_err());

        // Sibling key with `"use": ""` and padded base64 `k` MUST verify cleanly.
        let tok_ok = make_jwt(
            json!({"alg": "HS256", "kid": "empty-use"}),
            json!({"sub": "alice"}),
            |msg| {
                let hk = hmac::Key::new(hmac::HMAC_SHA256, secret);
                hmac::sign(&hk, msg).as_ref().to_vec()
            },
        );
        assert_eq!(
            jwks.check_sig_with_retry(&tok_ok, 0).unwrap()["sub"],
            "alice"
        );

        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    #[test]
    fn parse_numeric_date_matches_jwx_v2_0_21() {
        // Error cases matching jwx v2.0.21 jwt/internal/types/date.go:
        for bad in [
            json!(1e20),
            json!(u64::MAX),
            json!("99999999999999999999"),
            json!("1e9"),
            json!("+5"),
            json!("-5"),
            json!(-5),
            json!(".5"),
            json!(""),
            json!(true),
        ] {
            assert_eq!(
                parse_numeric_date(&bad),
                None,
                "expected None for NumericDate {bad:?}"
            );
        }

        // Accepted cases:
        assert_eq!(parse_numeric_date(&json!("1.2.3")), Some((1, 0)));
        assert_eq!(
            parse_numeric_date(&json!(1_700_000_000)),
            Some((1_700_000_000, 0))
        );
        assert_eq!(
            parse_numeric_date(&json!(1_700_000_000.4)),
            Some((1_700_000_000, 0))
        );
        assert_eq!(
            parse_numeric_date(&json!("1700000000")),
            Some((1_700_000_000, 0))
        );
        assert_eq!(
            parse_numeric_date(&json!("2023-11-14T22:13:20.9Z")),
            Some((1_700_000_000, 900_000_000))
        );

        // RFC3339 subsecond precision: at 1_700_000_000.5s, exp=".9Z" must NOT be expired.
        let rec = UserRecord::new("%", "alice", PrivilegeType(0))
            .with_email("alice@example.com")
            .with_auth_token_issuer("issuer-a");
        let claims = json!({
            "sub": "alice",
            "email": "alice@example.com",
            "iat": "2023-11-14T22:13:00Z",
            "exp": "2023-11-14T22:13:20.9Z",
            "iss": "issuer-a",
        });
        let now_before = UNIX_EPOCH + Duration::new(1_700_000_000, 500_000_000);
        assert!(
            check_auth_token_claims_inner(
                claims.as_object().unwrap(),
                &rec,
                DEFAULT_TOKEN_LIFE,
                now_before,
            )
            .is_ok()
        );
        let now_after = UNIX_EPOCH + Duration::new(1_700_000_000, 950_000_000);
        assert!(
            check_auth_token_claims_inner(
                claims.as_object().unwrap(),
                &rec,
                DEFAULT_TOKEN_LIFE,
                now_after,
            )
            .is_err()
        );
    }

    #[test]
    fn jwt_registered_claim_type_checking() {
        let secret = b"claim-type-checking-key-0123456789";
        let path = write_temp_jwks(
            "claim_types",
            &json!({"keys": [{"kty": "oct", "kid": "k1", "alg": "HS256", "k": URL_SAFE_NO_PAD.encode(secret)}]}),
        );
        let jwks = JwksImpl::new();
        jwks.set_filepath(path.to_string_lossy().as_ref());
        jwks.load().unwrap();

        let sign = |payload: Value| {
            make_jwt(json!({"alg": "HS256", "kid": "k1"}), payload, |msg| {
                let hk = hmac::Key::new(hmac::HMAC_SHA256, secret);
                hmac::sign(&hk, msg).as_ref().to_vec()
            })
        };

        // Invalid registered claim types (including JSON `null` for `aud`, `nbf`, `iat`, `exp`)
        // must fail both `validate_and_normalize_jwt_claims` and `check_sig_with_retry`.
        for bad_payload in [
            json!({"sub": "alice", "aud": 123}),
            json!({"sub": "alice", "aud": ["ok", 123]}),
            json!({"sub": "alice", "aud": null}),
            json!({"sub": "alice", "nbf": "garbage"}),
            json!({"sub": "alice", "nbf": null}),
            json!({"sub": "alice", "iat": null}),
            json!({"sub": "alice", "exp": null}),
            json!({"sub": "alice", "jti": 1}),
            json!({"sub": 123}),
            json!({"iss": 123}),
            json!({"exp": 1e20}),
            json!({"iat": "-5"}),
        ] {
            let mut map = bad_payload.as_object().unwrap().clone();
            assert!(
                validate_and_normalize_jwt_claims(&mut map).is_err(),
                "payload {bad_payload} must be rejected by validate_and_normalize_jwt_claims"
            );
            let tok = sign(bad_payload.clone());
            assert!(
                jwks.check_sig_with_retry(&tok, 0).is_err(),
                "payload {bad_payload} must be rejected by registered claim type check"
            );
        }

        // Valid `aud` (string or array of strings) and `"iss"/"sub"/"jti": null` normalization to `""`.
        let tok_sub_null = sign(json!({
            "iss": null,
            "sub": null,
            "email": "alice@example.com",
            "aud": ["a", "b"],
            "jti": null,
            "iat": 1_700_000_000,
            "exp": 1_700_000_300,
        }));
        let claims = jwks.check_sig_with_retry(&tok_sub_null, 0).unwrap();
        assert_eq!(claims["iss"], Value::String(String::new()));
        assert_eq!(claims["sub"], Value::String(String::new()));
        assert_eq!(claims["jti"], Value::String(String::new()));
        let rec = UserRecord::new("%", "alice", PrivilegeType(0)).with_email("alice@example.com");
        let err = check_auth_token_claims_inner(
            &claims,
            &rec,
            DEFAULT_TOKEN_LIFE,
            UNIX_EPOCH + Duration::from_secs(1_700_000_010),
        )
        .unwrap_err();
        assert_eq!(err.to_string(), "Wrong 'sub': ");

        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    #[test]
    fn jwks_accepts_unknown_crv_at_parse_time_and_rejects_at_verify_time() {
        let secret = b"valid-sibling-signing-key-01234567";
        let jwks_doc = json!({
            "keys": [
                {"kty": "EC", "kid": "weird", "alg": "ES256", "crv": "P-999", "x": "AA", "y": "AA"},
                {"kty": "OKP", "kid": "weird2", "alg": "EdDSA", "crv": "foo", "x": "AA"},
                {"kty": "EC", "kid": "weird-no-alg", "crv": "P-999", "x": "AA", "y": "AA"},
                {"kty": "oct", "kid": "good", "alg": "HS256", "k": URL_SAFE_NO_PAD.encode(secret)}
            ]
        });
        let path = write_temp_jwks("unknown_crv", &jwks_doc);
        let jwks = JwksImpl::new();
        jwks.set_filepath(path.to_string_lossy().as_ref());
        // Matches jwx v2.0.21: unknown EC/OKP `crv` strings load cleanly alongside valid keys.
        jwks.load().unwrap();

        let tok_good = make_jwt(
            json!({"alg": "HS256", "kid": "good"}),
            json!({"sub": "alice"}),
            |msg| {
                let hk = hmac::Key::new(hmac::HMAC_SHA256, secret);
                hmac::sign(&hk, msg).as_ref().to_vec()
            },
        );
        assert_eq!(
            jwks.check_sig_with_retry(&tok_good, 0).unwrap()["sub"],
            "alice"
        );

        // Tokens targeting unknown-curve keys must be rejected at verify time.
        for (alg, kid) in [
            ("ES256", "weird"),
            ("EdDSA", "weird2"),
            ("ES256", "weird-no-alg"),
        ] {
            let tok_bad = make_jwt(
                json!({"alg": alg, "kid": kid}),
                json!({"sub": "alice"}),
                |_| vec![0u8; 64],
            );
            assert!(
                jwks.verify(tok_bad.as_bytes()).is_err(),
                "token targeting unknown-curve key {kid} must fail verification"
            );
        }

        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    #[test]
    fn jwks_loader_strictness_and_null_keys() {
        let secret = b"good-key-for-strictness-test-12345";
        let good_key = json!({
            "kty": "oct",
            "kid": "good",
            "alg": "HS256",
            "k": URL_SAFE_NO_PAD.encode(secret),
        });
        let path = write_temp_jwks("strict", &json!({"keys": [good_key]}));
        let jwks = JwksImpl::new();
        jwks.set_filepath(path.to_string_lossy().as_ref());
        jwks.load().unwrap();

        // Any malformed key in "keys" must fail the ENTIRE set and leave the old set intact.
        for bad_doc in [
            json!({"keys": [good_key, {"kty": "unknown", "kid": "bad"}]}),
            json!({"keys": [good_key, {"kty": "rsa", "kid": "bad", "n": "AQAB", "e": "AQAB"}]}),
            json!({"keys": [good_key, {"kty": "RSA", "kid": "bad", "n": "AQAB"}]}),
            json!({"keys": [good_key, {"kty": "RSA", "kid": "bad", "e": "AQAB"}]}),
            json!({"keys": [good_key, {"kty": "RSA", "kid": "bad", "n": "!!!", "e": "AQAB"}]}),
            json!({"keys": [good_key, {"kty": "EC", "kid": "bad", "crv": "P-256", "x": "AAAA"}]}),
            json!({"keys": [good_key, {"kty": "EC", "kid": "bad", "x": "AAAA", "y": "BBBB"}]}),
            json!({"keys": [good_key, {"kty": "EC", "kid": "bad", "crv": 123, "x": "AAAA", "y": "BBBB"}]}),
            json!({"keys": [good_key, {"kty": "OKP", "kid": "bad", "crv": "Ed25519"}]}),
            json!({"keys": [good_key, {"kty": "OKP", "kid": "bad", "crv": null, "x": "AAAA"}]}),
            json!({"keys": [good_key, {"kty": "oct", "kid": "bad", "alg": "HS256"}]}),
            json!({"keys": [good_key, {"kty": "oct", "kid": "bad", "alg": "HS256", "k": "!!!"}]}),
        ] {
            std::fs::write(&path, serde_json::to_vec(&bad_doc).unwrap()).unwrap();
            assert!(
                jwks.load().is_err(),
                "bad JWKS doc must fail entire load: {bad_doc}"
            );
            // Previously loaded set must remain active.
            let tok = make_jwt(
                json!({"alg": "HS256", "kid": "good"}),
                json!({"sub": "alice"}),
                |msg| {
                    let hk = hmac::Key::new(hmac::HMAC_SHA256, secret);
                    hmac::sign(&hk, msg).as_ref().to_vec()
                },
            );
            assert!(jwks.verify(tok.as_bytes()).is_ok());
        }

        // `{"keys": null}` is a valid empty key set (NOT a load error).
        std::fs::write(&path, br#"{"keys": null}"#).unwrap();
        jwks.load().unwrap();
        let tok = make_jwt(
            json!({"alg": "HS256", "kid": "good"}),
            json!({"sub": "alice"}),
            |msg| {
                let hk = hmac::Key::new(hmac::HMAC_SHA256, secret);
                hmac::sign(&hk, msg).as_ref().to_vec()
            },
        );
        assert!(jwks.verify(tok.as_bytes()).is_err());

        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }
}
