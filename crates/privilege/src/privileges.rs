//! go-file: pkg/privilege/privileges/privileges.go
//!
//! Faithful port of Go TiDB v8.5.8 `UserPrivileges` implementing [`PrivilegeManager`], including
//! memory-database rules (`information_schema`, `performance_schema`, `metrics_schema`).

#![allow(non_upper_case_globals)]

use std::collections::BTreeMap;
use std::net::{Ipv4Addr, Ipv6Addr};
use std::sync::{Arc, LazyLock, RwLock};

use tidb_base::dbterror::ClassPrivilege;
use tidb_base::gostd::time as gotime;
use tidb_base::mysql::{
    self, AlterPriv, CreatePriv, CreateViewPriv, DeletePriv, DropPriv, ExecutePriv, IndexPriv,
    InsertPriv, LockTablesPriv, PrivilegeType, ProcessPriv, ReferencesPriv, SelectPriv,
    ShowViewPriv, UpdatePriv,
};
use tidb_base::sem;
use tidb_base::tls::{SanType, TlsConnectionState, tls_cipher_to_string};
use tidb_base::{Error, errno, errors, go_args};
use tidb_parser::auth::{RoleIdentity, UserIdentity, get_user_and_host_name};
use tidb_types::datum::Datum;
use x509_parser::extensions::GeneralName;
use x509_parser::prelude::{X509Certificate, X509Name, parse_x509_certificate};

use crate::PrivilegeManager;
use crate::auth_crypto::{
    check_hashing_password, check_hashing_password_async, check_scrambled_password, decode_password,
};
use crate::cache::{GlobalPrivRecord, Handle, PasswordExpireStatus, SslType, UserRecord};
use crate::session_token::{GLOBAL_SESSION_TOKEN_CERT, SessionTokenCertStore};
use crate::tidb_auth_token::{DEFAULT_TOKEN_LIFE, GLOBAL_JWKS, JwksImpl, check_auth_token_claims};
use crate::user_attributes_filter::{UserAttrFilter, new_user_attr_filter_for_user_privs};

/// Access denied error (`1045`, Go `privileges.ErrAccessDenied`).
pub static ErrAccessDenied: LazyLock<Error> =
    LazyLock::new(|| ClassPrivilege.new_std(errno::ErrAccessDenied));

/// Account locked error (`3118`, Go `privileges.errAccountHasBeenLocked`).
pub static ErrAccountHasBeenLocked: LazyLock<Error> =
    LazyLock::new(|| ClassPrivilege.new_std(errno::ErrAccountHasBeenLocked));

/// Password expired login error (`1862`, Go `privileges.ErrMustChangePasswordLogin`).
pub static ErrMustChangePasswordLogin: LazyLock<Error> =
    LazyLock::new(|| ClassPrivilege.new_std(errno::ErrMustChangePasswordLogin));

/// Non-existing grant error (`1141`, Go `privileges.ErrNonexistingGrant`).
pub static ErrNonexistingGrant: LazyLock<Error> =
    LazyLock::new(|| ClassPrivilege.new_std(errno::ErrNonexistingGrant));

/// Result returned by [`UserPrivileges::connection_verification`] (Go `privilege.VerificationInfo`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct VerificationInfo {
    /// Whether authentication failed specifically because of a wrong password.
    pub failed_due_to_wrong_password: bool,
    /// Whether the session should enter sandbox mode (always `false` on the read-only node per D04.1 §6).
    pub in_sandbox_mode: bool,
    /// Resource group configured on the user account (`mysql.user.User_attributes->>"$.resource_group"`).
    pub resource_group_name: String,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum CheckResult {
    NotCheck,
    Pass,
    Fail,
}

/// Snapshot of account state checked after credential verification succeeds.
struct PostHashChecks {
    account_locked: bool,
    resource_group: String,
    expire_status: PasswordExpireStatus,
}

/// Owned inputs needed to run `check_hashing_password` (synchronously or on `spawn_blocking`)
/// and complete post-password verification without holding a borrow on `MySQLPrivilege`.
struct PendingHashingCheck {
    pwhash: Vec<u8>,
    password: String,
    plugin: String,
    post: PostHashChecks,
    info: VerificationInfo,
}

enum VerifyPlan {
    Done(VerificationInfo),
    NeedsHashing(PendingHashingCheck),
}

// glue: shared post-hash completion for sync and async connection_verification (#1293)
fn finish_hashing_verification(
    user: &UserIdentity,
    auth_user: &str,
    auth_host: &str,
    has_password: &'static str,
    mut pending: PendingHashingCheck,
    hash_res: Result<bool, Error>,
) -> Result<VerificationInfo, Error> {
    let auth_ok = match hash_res {
        Ok(ok) => ok,
        Err(err) => {
            tidb_base::log_error!(
                "Failed to check caching_sha2_password",
                "error" => &err,
            );
            false
        }
    };
    if !auth_ok {
        pending.info.failed_due_to_wrong_password = true;
        return Err(ErrAccessDenied.fast_gen_by_args(go_args!(
            user.username.clone(),
            user.hostname.clone(),
            has_password
        )));
    }
    finalize_connection_verification(
        user,
        auth_user,
        auth_host,
        has_password,
        pending.post,
        pending.info,
    )
}

// glue: shared post-credential account lock, resource group, and expiry checks (#1293)
fn finalize_connection_verification(
    user: &UserIdentity,
    auth_user: &str,
    auth_host: &str,
    has_password: &'static str,
    post: PostHashChecks,
    mut info: VerificationInfo,
) -> Result<VerificationInfo, Error> {
    // #538 follow-up #1: log Go's exact INFO message using the matched (auth_user, auth_host)
    // before returning 3118 (bound to a variable to satisfy Rule B).
    if post.account_locked {
        let msg =
            format!("Access denied for authUser '{auth_user}'@'{auth_host}'. Account is locked.");
        tidb_base::log_info!(&msg);
        return Err(ErrAccountHasBeenLocked
            .fast_gen_by_args(go_args!(user.username.clone(), user.hostname.clone())));
    }

    if !post.resource_group.is_empty() {
        info.resource_group_name = post.resource_group;
    }

    // Skip checking password expiration if the session is migrated via tidb_session_token
    // (Go `pkg/privilege/privileges/privileges.go:739`).
    if user.auth_plugin == mysql::AuthTiDBSessionToken {
        return Ok(info);
    }

    // #538 follow-up #2: evaluate password expiration after password and lock checks.
    // Expired returns 1862; InvalidConfig fails closed with 1045 per D04.1 §6.2 #8.
    match post.expire_status {
        PasswordExpireStatus::Active => Ok(info),
        PasswordExpireStatus::Expired => {
            Err(ErrMustChangePasswordLogin.gen_with_stack_by_args(vec![]))
        }
        PasswordExpireStatus::InvalidConfig => Err(ErrAccessDenied.fast_gen_by_args(go_args!(
            user.username.clone(),
            user.hostname.clone(),
            has_password
        ))),
    }
}

/// Maps an X.509 OID string to its OpenSSL `X509_NAME_oneline` short name, matching Go
/// `pkg/util/misc.go` `pkixAttributeTypeNames`.
// glue: Go pkixAttributeTypeNames lookup
fn pkix_attribute_type_name(oid: &str) -> Option<&'static str> {
    match oid {
        "2.5.4.6" => Some("C"),
        "2.5.4.10" => Some("O"),
        "2.5.4.11" => Some("OU"),
        "2.5.4.3" => Some("CN"),
        "2.5.4.5" => Some("SERIALNUMBER"),
        "2.5.4.7" => Some("L"),
        "2.5.4.8" => Some("ST"),
        "2.5.4.9" => Some("STREET"),
        "2.5.4.17" => Some("POSTALCODE"),
        "1.2.840.113549.1.9.1" => Some("emailAddress"),
        _ => None,
    }
}

/// Formats an X.509 Distinguished Name in OpenSSL `X509_NAME_oneline` format (`/C=.../O=.../CN=...`),
/// matching Go `pkg/util/misc.go` `X509NameOnline` (including UTF-16BE `BMPString` and ISO-8859-1
/// `T61String` decoding).
// go: pkg/util/misc.go X509NameOnline L1
pub fn x509_name_online(name: &X509Name<'_>) -> String {
    const ASN1_TAG_T61_STRING: u32 = 20;
    const ASN1_TAG_UNIVERSAL_STRING: u32 = 28;
    const ASN1_TAG_BMP_STRING: u32 = 30;

    let mut parts = Vec::new();
    for attr in name.iter_attributes() {
        let oid = attr.attr_type().to_id_string();
        if let Some(short_name) = pkix_attribute_type_name(&oid) {
            let tag = attr.attr_value().tag().0;
            let val = if matches!(
                tag,
                ASN1_TAG_T61_STRING | ASN1_TAG_UNIVERSAL_STRING | ASN1_TAG_BMP_STRING
            ) {
                decode_x509_attr_fallback(tag, attr.attr_value().data)
            } else {
                match attr.as_str() {
                    Ok(s) => s.to_owned(),
                    Err(_) => decode_x509_attr_fallback(tag, attr.attr_value().data),
                }
            };
            parts.push(format!("{short_name}={val}"));
        }
    }
    if parts.is_empty() {
        return String::new();
    }
    format!("/{}", parts.join("/"))
}

// glue: decodes ASN.1 T61String (ISO-8859-1, tag 20), BMPString (UTF-16BE with trailing NUL
// stripped per Go encoding/asn1, tag 30), and UniversalString (UTF-32BE, tag 28)
fn decode_x509_attr_fallback(tag: u32, data: &[u8]) -> String {
    const ASN1_TAG_T61_STRING: u32 = 20;
    const ASN1_TAG_UNIVERSAL_STRING: u32 = 28;
    const ASN1_TAG_BMP_STRING: u32 = 30;
    if tag == ASN1_TAG_T61_STRING {
        return data.iter().map(|&b| char::from(b)).collect();
    }
    if tag == ASN1_TAG_BMP_STRING && data.len().is_multiple_of(2) {
        let trimmed = if data.len() >= 2 && data[data.len() - 1] == 0 && data[data.len() - 2] == 0 {
            &data[..data.len() - 2]
        } else {
            data
        };
        let units: Vec<u16> = trimmed
            .as_chunks::<2>()
            .0
            .iter()
            .map(|c| u16::from_be_bytes(*c))
            .collect();
        return String::from_utf16_lossy(&units);
    }
    if tag == ASN1_TAG_UNIVERSAL_STRING && data.len().is_multiple_of(4) {
        return data
            .as_chunks::<4>()
            .0
            .iter()
            .map(|c| char::from_u32(u32::from_be_bytes(*c)).unwrap_or(char::REPLACEMENT_CHARACTER))
            .collect();
    }
    String::from_utf8_lossy(data).into_owned()
}

/// Checks certificate Subject Alternative Names (`URI`, `DNS`, `IP`) against `sans`
/// (Go `pkg/privilege/privileges/privileges.go` `checkCertSAN`).
// go: checkCertSAN L1
pub fn check_cert_san(
    priv_rec: &GlobalPrivRecord,
    cert: &X509Certificate<'_>,
    sans: &BTreeMap<SanType, Vec<String>>,
) -> bool {
    let mut uris = Vec::new();
    let mut dns_names = Vec::new();
    let mut ip_addrs = Vec::new();
    if let Ok(Some(san_ext)) = cert.subject_alternative_name() {
        for gn in &san_ext.value.general_names {
            match gn {
                GeneralName::URI(u) => uris.push((*u).to_owned()),
                GeneralName::DNSName(d) => dns_names.push((*d).to_owned()),
                GeneralName::IPAddress(bytes) => match bytes.len() {
                    4 => {
                        let ip = Ipv4Addr::new(bytes[0], bytes[1], bytes[2], bytes[3]);
                        ip_addrs.push(ip.to_string());
                    }
                    16 => {
                        let mut octets = [0u8; 16];
                        octets.copy_from_slice(bytes);
                        let v6 = Ipv6Addr::from(octets);
                        if let Some(v4) = v6.to_ipv4_mapped() {
                            ip_addrs.push(v4.to_string());
                        } else {
                            ip_addrs.push(v6.to_string());
                        }
                    }
                    _ => {}
                },
                _ => {}
            }
        }
    }

    // log-skip: pkg/privilege/privileges/privileges.go:878 SanType enum is exhaustive (URI/DNS/IP only)
    for (typ, require_or) in sans {
        let given: &[String] = match typ {
            SanType::Uri => &uris,
            SanType::Dns => &dns_names,
            SanType::Ip => &ip_addrs,
        };
        let mut given_match_one = false;
        'outer: for req in require_or {
            for give in given {
                if req == give {
                    given_match_one = true;
                    break 'outer;
                }
            }
        }
        if !given_match_one {
            let given_refs: Vec<&str> = given.iter().map(String::as_str).collect();
            tidb_base::log_info!(
                "ssl check failure for subject",
                "user" => priv_rec.base.user.as_str(),
                "host" => priv_rec.base.host.as_str(),
                "require" => priv_rec.priv_.san.as_str(),
                "given" => given_refs.as_slice(),
                "type" => typ.as_str(),
            );
            return false;
        }
    }
    true
}

const INFORMATION_SCHEMA_LOWER: &str = "information_schema";
const PERFORMANCE_SCHEMA_LOWER: &str = "performance_schema";
const METRICS_SCHEMA_LOWER: &str = "metrics_schema";

/// Whether `db_lower` is one of TiDB's three memory databases (`util.IsMemDB`).
// glue: matches tidb_infoschema::metadef::is_mem_db without inverting rank 8 -> rank 9
fn is_mem_db(db_lower: &str) -> bool {
    matches!(
        db_lower,
        INFORMATION_SCHEMA_LOWER | PERFORMANCE_SCHEMA_LOWER | METRICS_SCHEMA_LOWER
    )
}

/// Callback checking whether a table in `metrics_schema` is a metric table
/// (`infoschema.IsMetricTable`).
pub type IsMetricTableFn = Arc<dyn Fn(&str) -> bool + Send + Sync>;

/// UserPrivileges implements [`PrivilegeManager`] for a session bound to `(user, host)` backed
/// by a live [`Handle`].
#[derive(Clone)]
pub struct UserPrivileges {
    pub user: String,
    pub host: String,
    pub handle: Arc<Handle>,
    pub skip_with_grant: bool,
    pub is_metric_table: Option<IsMetricTableFn>,
}

impl UserPrivileges {
    /// Creates a `UserPrivileges` handle for `(user, host)`.
    // go: NewUserPrivileges L2 (no global SkipWithGrant flag or extension hooks yet)
    pub fn new(user: impl Into<String>, host: impl Into<String>, handle: Arc<Handle>) -> Self {
        Self {
            user: user.into(),
            host: host.into(),
            handle,
            skip_with_grant: false,
            is_metric_table: None,
        }
    }

    /// Matches `(user, host)` against `mysql.user` returning `(auth_user, auth_host, matched)`.
    // go: UserPrivileges.MatchIdentity L1
    pub fn match_identity(
        &self,
        user: &str,
        host: &str,
        skip_name_resolve: bool,
    ) -> Option<(String, String)> {
        if self.skip_with_grant {
            return Some((user.to_owned(), host.to_owned()));
        }
        let mysql_priv = self.handle.get();
        let rec = mysql_priv.match_identity(user, host, skip_name_resolve)?;
        Some((rec.base.user.clone(), rec.base.host.clone()))
    }

    /// Gets the maximum number of concurrent connections configured on `mysql.user` for `(user, host)`
    /// (Go `UserPrivileges.GetUserResources`, `pkg/privilege/privileges/privileges.go:336-351`).
    // go: UserPrivileges.GetUserResources L1
    pub fn get_user_resources(&self, user: &str, host: &str) -> Result<i64, Error> {
        if self.skip_with_grant {
            return Ok(0);
        }
        let mysql_priv = self.handle.get();
        let Some(record) = mysql_priv.connection_verification(user, host) else {
            tidb_base::log_error!(
                "get user privilege record fail",
                "user" => user,
                "host" => host,
            );
            return Err(errors::new("failed to get user record"));
        };
        if self.is_valid_hash(record) {
            return Ok(record.max_user_connections);
        }
        Err(errors::new("failed to get max user connections"))
    }

    /// Returns the authentication plugin configured for `(auth_user, auth_host)`.
    ///
    /// Returns `Ok(String::new())` when `authentication_string` is empty and plugin is not
    /// `auth_socket` (signaling empty-password fallback to `mysql_native_password`), matching
    /// Go `UserPrivileges.GetAuthPluginForConnection`.
    // go: UserPrivileges.GetAuthPluginForConnection L2 (extension authPlugins omitted per #448)
    pub fn get_auth_plugin_for_connection(&self, user: &str, host: &str) -> Result<String, Error> {
        if self.skip_with_grant {
            return Ok(mysql::AuthNativePassword.to_owned());
        }
        let mysql_priv = self.handle.get();
        let Some(record) = mysql_priv.connection_verification(user, host) else {
            return Err(errors::new("Failed to get user record"));
        };
        if matches!(
            record.auth_plugin.as_str(),
            mysql::AuthTiDBAuthToken | mysql::AuthLDAPSASL | mysql::AuthLDAPSimple
        ) {
            return Ok(record.auth_plugin.clone());
        }
        if record.auth_string.is_empty() && record.auth_plugin != mysql::AuthSocket {
            return Ok(String::new());
        }
        if self.is_valid_hash(record) {
            return Ok(record.auth_plugin.clone());
        }
        Err(errors::new("Failed to get plugin for user"))
    }

    /// Gets the authentication plugin for `(user, host)` (`UserPrivileges.GetAuthPlugin`).
    // go: UserPrivileges.GetAuthPlugin L1
    pub fn get_auth_plugin(&self, user: &str, host: &str) -> Result<String, Error> {
        if self.skip_with_grant {
            return Ok(mysql::AuthNativePassword.to_owned());
        }
        let mysql_priv = self.handle.get();
        let Some(record) = mysql_priv.connection_verification(user, host) else {
            return Err(errors::new("Failed to get user record"));
        };
        if !self.is_valid_hash(record) {
            return Err(errors::new("Failed to get plugin for user"));
        }
        Ok(record.auth_plugin.clone())
    }

    /// Gets the encoded authentication string for `(user, host)` (`UserPrivileges.GetEncodedPassword`).
    // go: UserPrivileges.GetEncodedPassword L1
    pub fn get_encoded_password(&self, user: &str, host: &str) -> String {
        if self.skip_with_grant {
            return String::new();
        }
        let mysql_priv = self.handle.get();
        let Some(record) = mysql_priv.connection_verification(user, host) else {
            tidb_base::log_error!(
                "get user privilege record fail",
                "user" => user,
                "host" => host,
            );
            return String::new();
        };
        if self.is_valid_hash(record) {
            return record.auth_string.clone();
        }
        String::new()
    }

    /// Matches a user assigned `resource_group_name` in `mysql.user` (`UserPrivileges.MatchUserResourceGroupName`).
    // go: UserPrivileges.MatchUserResourceGroupName L2 (scans cached mysql.user UserRecord.resource_group in user order instead of RestrictedSQLExecutor LIMIT 1 in (Host, User) PK order; sole Go caller is DDL ddl/executor.go:6327, X)
    pub fn match_user_resource_group_name(&self, resource_group_name: &str) -> (String, bool) {
        match self
            .handle
            .get()
            .match_user_resource_group_name(resource_group_name)
        {
            Some(user) => (user, true),
            None => (String::new(), false),
        }
    }

    /// Checks whether `record.auth_string` has a valid length for `record.auth_plugin`.
    // go: UserPrivileges.isValidHash L1
    pub fn is_valid_hash(&self, record: &UserRecord) -> bool {
        let pwd = &record.auth_string;
        if pwd.is_empty() {
            return true;
        }
        match record.auth_plugin.as_str() {
            mysql::AuthNativePassword => {
                if pwd.len() == (mysql::PWDHashLen as usize) + 1 {
                    return true;
                }
                tidb_base::log_error!(
                    "the password from the mysql.user table does not match the definition of a mysql_native_password",
                    "user" => record.base.user.as_str(),
                    "plugin" => record.auth_plugin.as_str(),
                    "hash_length" => pwd.len() as i64,
                );
                false
            }
            mysql::AuthCachingSha2Password => {
                if pwd.len() == mysql::SHAPWDHashLen as usize {
                    return true;
                }
                tidb_base::log_error!(
                    "the password from the mysql.user table does not match the definition of a caching_sha2_password",
                    "user" => record.base.user.as_str(),
                    "plugin" => record.auth_plugin.as_str(),
                    "hash_length" => pwd.len() as i64,
                );
                false
            }
            mysql::AuthTiDBSM3Password => {
                if pwd.len() == mysql::SM3PWDHashLen as usize {
                    return true;
                }
                tidb_base::log_error!(
                    "the password from the mysql.user table does not match the definition of a tidb_sm3_password",
                    "user" => record.base.user.as_str(),
                    "plugin" => record.auth_plugin.as_str(),
                    "hash_length" => pwd.len() as i64,
                );
                false
            }
            mysql::AuthSocket
            | mysql::AuthTiDBAuthToken
            | mysql::AuthLDAPSimple
            | mysql::AuthLDAPSASL => true,
            _ => {
                tidb_base::log_error!(
                    "user password from the mysql.user table not like a known hash format",
                    "user" => record.base.user.as_str(),
                    "plugin" => record.auth_plugin.as_str(),
                    "hash_length" => pwd.len() as i64,
                );
                false
            }
        }
    }

    /// Evaluates `mysql.global_priv` TLS / X509 / CIPHER / ISSUER / SUBJECT / SAN constraints
    /// against `tls_state` (Go `UserPrivileges.checkSSL`).
    // go: UserPrivileges.checkSSL L1
    pub fn check_ssl(
        &self,
        priv_rec: &GlobalPrivRecord,
        tls_state: Option<&TlsConnectionState>,
    ) -> bool {
        if priv_rec.broken {
            tidb_base::log_info!(
                "ssl check failure, due to broken global_priv record",
                "user" => priv_rec.base.user.as_str(),
                "host" => priv_rec.base.host.as_str(),
            );
            return false;
        }
        match priv_rec.priv_.ssl_type {
            SslType::NotSpecified | SslType::None => true,
            SslType::Any => {
                let r = tls_state.is_some();
                if !r {
                    tidb_base::log_info!(
                        "ssl check failure, require ssl but not use ssl",
                        "user" => priv_rec.base.user.as_str(),
                        "host" => priv_rec.base.host.as_str(),
                    );
                }
                r
            }
            SslType::X509 => {
                let Some(tls) = tls_state else {
                    tidb_base::log_info!(
                        "ssl check failure, require x509 but not use ssl",
                        "user" => priv_rec.base.user.as_str(),
                        "host" => priv_rec.base.host.as_str(),
                    );
                    return false;
                };
                let has_cert = tls.verified_chains_der.iter().any(|c| !c.is_empty());
                if !has_cert {
                    tidb_base::log_info!(
                        "ssl check failure, require x509 but no verified cert",
                        "user" => priv_rec.base.user.as_str(),
                        "host" => priv_rec.base.host.as_str(),
                    );
                }
                has_cert
            }
            SslType::Specified => {
                let Some(tls) = tls_state else {
                    tidb_base::log_info!(
                        "ssl check failure, require subject/issuer/cipher but not use ssl",
                        "user" => priv_rec.base.user.as_str(),
                        "host" => priv_rec.base.host.as_str(),
                    );
                    return false;
                };
                if !priv_rec.priv_.ssl_cipher.is_empty() {
                    let given_cipher = tls_cipher_to_string(tls.cipher_suite);
                    if priv_rec.priv_.ssl_cipher != given_cipher {
                        tidb_base::log_info!(
                            "ssl check failure for cipher",
                            "user" => priv_rec.base.user.as_str(),
                            "host" => priv_rec.base.host.as_str(),
                            "require" => priv_rec.priv_.ssl_cipher.as_str(),
                            "given" => given_cipher,
                        );
                        return false;
                    }
                }
                let mut has_cert = false;
                let mut match_issuer = CheckResult::NotCheck;
                let mut match_subject = CheckResult::NotCheck;
                let mut match_san = CheckResult::NotCheck;
                for chain in &tls.verified_chains_der {
                    let Some(leaf_der) = chain.first() else {
                        continue;
                    };
                    let Ok((_, cert)) = parse_x509_certificate(leaf_der) else {
                        continue;
                    };
                    if !priv_rec.priv_.x509_issuer.is_empty() {
                        let given = x509_name_online(cert.issuer());
                        if priv_rec.priv_.x509_issuer == given {
                            match_issuer = CheckResult::Pass;
                        } else if match_issuer == CheckResult::NotCheck {
                            match_issuer = CheckResult::Fail;
                            tidb_base::log_info!(
                                "ssl check failure for issuer",
                                "user" => priv_rec.base.user.as_str(),
                                "host" => priv_rec.base.host.as_str(),
                                "require" => priv_rec.priv_.x509_issuer.as_str(),
                                "given" => given.as_str(),
                            );
                        }
                    }
                    if !priv_rec.priv_.x509_subject.is_empty() {
                        let given = x509_name_online(cert.subject());
                        if priv_rec.priv_.x509_subject == given {
                            match_subject = CheckResult::Pass;
                        } else if match_subject == CheckResult::NotCheck {
                            match_subject = CheckResult::Fail;
                            tidb_base::log_info!(
                                "ssl check failure for subject",
                                "user" => priv_rec.base.user.as_str(),
                                "host" => priv_rec.base.host.as_str(),
                                "require" => priv_rec.priv_.x509_subject.as_str(),
                                "given" => given.as_str(),
                            );
                        }
                    }
                    if !priv_rec.priv_.sans.is_empty() {
                        let match_one = check_cert_san(priv_rec, &cert, &priv_rec.priv_.sans);
                        if match_one {
                            match_san = CheckResult::Pass;
                        } else if match_san == CheckResult::NotCheck {
                            match_san = CheckResult::Fail;
                        }
                    }
                    has_cert = true;
                }
                let ok = has_cert
                    && match_issuer != CheckResult::Fail
                    && match_subject != CheckResult::Fail
                    && match_san != CheckResult::Fail;
                if !ok && !has_cert {
                    tidb_base::log_info!(
                        "ssl check failure, require issuer/subject/SAN but no verified cert",
                        "user" => priv_rec.base.user.as_str(),
                        "host" => priv_rec.base.host.as_str(),
                    );
                }
                ok
            }
        }
    }

    /// Verifies client credentials, SSL/X509/SAN requirements, account lock state (`3118`),
    /// and password expiration (`1862` / `InvalidConfig` -> `1045`).
    ///
    /// Enforces:
    /// - `D03.1-D1(a)`: accounts with failed-login lockout policies fail closed (`1045`).
    /// - `D03.1-D2(a)` / `R39`: `caching_sha2_password` & `tidb_sm3_password` non-empty passwords
    ///   require TLS or Unix domain socket (`1045` on plain TCP).
    /// - `D03.1-D2(b)`: LDAP plugins fail closed (`1045`).
    /// - `D03.1-D4` (2026-12-01 `#609 Q2` pull-forward): `tidb_session_token` validates against
    ///   the configured signing certificate (`session-token-signing-cert`) across RSA, Ed25519,
    ///   and curve-hashed ECDSA, and fails closed (`1045`) when unconfigured.
    /// - `#538` follow-up #1: locked accounts log Go's INFO line with `(auth_user, auth_host)`
    ///   before returning `3118`.
    /// - `#538` follow-up #2: `check_password_expired_at` runs after password and lock checks;
    ///   `Expired` returns `1862`, `InvalidConfig` returns `1045`. Skipped for `tidb_session_token`
    ///   (matching Go `privileges.go:739`).
    ///
    /// Pass `jwks = None` to use [`GLOBAL_JWKS`] (production default).
    // glue: default-store wrapper around connection_verification_with_session_token_store
    #[allow(clippy::too_many_arguments)]
    pub fn connection_verification(
        &mut self,
        user: &UserIdentity,
        auth_user: &str,
        auth_host: &str,
        authentication: &[u8],
        salt: &[u8],
        tls_state: Option<&TlsConnectionState>,
        is_unix_socket: bool,
        jwks: Option<&JwksImpl>,
    ) -> Result<VerificationInfo, Error> {
        self.connection_verification_with_session_token_store(
            user,
            auth_user,
            auth_host,
            authentication,
            salt,
            tls_state,
            is_unix_socket,
            jwks,
            None,
        )
    }

    /// Async variant of [`Self::connection_verification`] that offloads `caching_sha2_password`
    /// and `tidb_sm3_password` full-auth hashing onto Tokio's blocking pool (`spawn_blocking`)
    /// so async workers (including single-worker `no-steal` runtimes) are never blocked (`#1293`).
    // glue: default-store wrapper around connection_verification_with_session_token_store_async (#1293)
    #[allow(clippy::too_many_arguments)]
    pub async fn connection_verification_async(
        &mut self,
        user: &UserIdentity,
        auth_user: &str,
        auth_host: &str,
        authentication: &[u8],
        salt: &[u8],
        tls_state: Option<&TlsConnectionState>,
        is_unix_socket: bool,
        jwks: Option<&JwksImpl>,
    ) -> Result<VerificationInfo, Error> {
        self.connection_verification_with_session_token_store_async(
            user,
            auth_user,
            auth_host,
            authentication,
            salt,
            tls_state,
            is_unix_socket,
            jwks,
            None,
        )
        .await
    }

    /// Variant of [`Self::connection_verification`] accepting an explicit [`SessionTokenCertStore`]
    /// (for isolated tests without mutating [`GLOBAL_SESSION_TOKEN_CERT`]).
    // go: UserPrivileges.ConnectionVerification L2 (D03.1-D1/D2 fail-closed policies, R39 unified TLS+Unix channel, R40 ring JWKS & session token, #538 follow-ups)
    #[allow(clippy::too_many_arguments)]
    pub fn connection_verification_with_session_token_store(
        &mut self,
        user: &UserIdentity,
        auth_user: &str,
        auth_host: &str,
        authentication: &[u8],
        salt: &[u8],
        tls_state: Option<&TlsConnectionState>,
        is_unix_socket: bool,
        jwks: Option<&JwksImpl>,
        session_token_store: Option<&SessionTokenCertStore>,
    ) -> Result<VerificationInfo, Error> {
        let has_password = if authentication.is_empty() {
            "NO"
        } else {
            "YES"
        };
        match self.prepare_connection_verification(
            user,
            auth_user,
            auth_host,
            authentication,
            salt,
            tls_state,
            is_unix_socket,
            jwks,
            session_token_store,
            has_password,
        )? {
            VerifyPlan::Done(info) => Ok(info),
            VerifyPlan::NeedsHashing(pending) => {
                let hash_res =
                    check_hashing_password(&pending.pwhash, &pending.password, &pending.plugin);
                finish_hashing_verification(
                    user,
                    auth_user,
                    auth_host,
                    has_password,
                    pending,
                    hash_res,
                )
            }
        }
    }

    /// Async variant of [`Self::connection_verification_with_session_token_store`] that runs
    /// `check_hashing_password` on `spawn_blocking` (`#1293`).
    // glue: async connection verification offloading check_hashing_password to spawn_blocking (#1293)
    #[allow(clippy::too_many_arguments)]
    pub async fn connection_verification_with_session_token_store_async(
        &mut self,
        user: &UserIdentity,
        auth_user: &str,
        auth_host: &str,
        authentication: &[u8],
        salt: &[u8],
        tls_state: Option<&TlsConnectionState>,
        is_unix_socket: bool,
        jwks: Option<&JwksImpl>,
        session_token_store: Option<&SessionTokenCertStore>,
    ) -> Result<VerificationInfo, Error> {
        let has_password = if authentication.is_empty() {
            "NO"
        } else {
            "YES"
        };
        let plan = self.prepare_connection_verification(
            user,
            auth_user,
            auth_host,
            authentication,
            salt,
            tls_state,
            is_unix_socket,
            jwks,
            session_token_store,
            has_password,
        )?;
        match plan {
            VerifyPlan::Done(info) => Ok(info),
            VerifyPlan::NeedsHashing(mut pending) => {
                let pwhash = std::mem::take(&mut pending.pwhash);
                let password = std::mem::take(&mut pending.password);
                let plugin = std::mem::take(&mut pending.plugin);
                let hash_res = check_hashing_password_async(pwhash, password, plugin).await;
                finish_hashing_verification(
                    user,
                    auth_user,
                    auth_host,
                    has_password,
                    pending,
                    hash_res,
                )
            }
        }
    }

    // glue: shared pre-hash verification step for sync and async connection_verification (#1293)
    #[allow(clippy::too_many_arguments)]
    fn prepare_connection_verification(
        &mut self,
        user: &UserIdentity,
        auth_user: &str,
        auth_host: &str,
        authentication: &[u8],
        salt: &[u8],
        tls_state: Option<&TlsConnectionState>,
        is_unix_socket: bool,
        jwks: Option<&JwksImpl>,
        session_token_store: Option<&SessionTokenCertStore>,
        has_password: &'static str,
    ) -> Result<VerifyPlan, Error> {
        let now = gotime::now();
        let jwks = jwks.unwrap_or(&GLOBAL_JWKS);
        let session_token_store = session_token_store.unwrap_or(&GLOBAL_SESSION_TOKEN_CERT);
        let mut info = VerificationInfo::default();
        if self.skip_with_grant {
            self.user = auth_user.to_owned();
            self.host = auth_host.to_owned();
            return Ok(VerifyPlan::Done(info));
        }

        let access_denied = || {
            ErrAccessDenied.fast_gen_by_args(go_args!(
                user.username.clone(),
                user.hostname.clone(),
                has_password
            ))
        };

        let mysql_priv = self.handle.get();
        let Some(record) = mysql_priv.connection_verification(auth_user, auth_host) else {
            tidb_base::log_warn!(
                "get authUser privilege record fail",
                "authUser" => auth_user,
                "authHost" => auth_host,
            );
            return Err(access_denied());
        };

        // D03.1-D1(a): accounts configured with FAILED_LOGIN_ATTEMPTS / PASSWORD_LOCK_TIME
        // fail closed on the read-only node.
        if record.has_failed_login_policy {
            return Err(access_denied());
        }

        if let Some(global_priv) = mysql_priv.match_global_priv(auth_user, auth_host)
            && !self.check_ssl(global_priv, tls_state)
        {
            tidb_base::log_warn!(
                "global priv check ssl fail",
                "authUser" => auth_user,
                "authHost" => auth_host,
            );
            return Err(access_denied());
        }

        let pwd = &record.auth_string;
        if !self.is_valid_hash(record) {
            return Err(access_denied());
        }

        // Pure snapshot of post-password account checks evaluated against `now` captured above,
        // allowing the async path to drop `mysql_priv` before awaiting `spawn_blocking`.
        let post_checks = || PostHashChecks {
            account_locked: record.account_locked,
            resource_group: record.resource_group.clone(),
            expire_status: mysql_priv.check_password_expired_at(record, &now),
        };

        // go-fix: release-8.5 commit abefcc607a06 (upstream PR `73253` / `72996`, tidb-rs #678, R46)
        if user.auth_plugin == mysql::AuthTiDBSessionToken {
            if let Err(err) =
                session_token_store.validate_token(authentication, auth_user, auth_host)
            {
                tidb_base::log_warn!(
                    "verify session token failed",
                    "username" => user.username.as_str(),
                    "error" => &err,
                );
                return Err(access_denied());
            }
        } else if record.auth_plugin == mysql::AuthTiDBAuthToken {
            if authentication.is_empty() {
                tidb_base::log_warn!("empty authentication");
                return Err(access_denied());
            }
            let raw_token = &authentication[..authentication.len() - 1];
            let token_string = String::from_utf8_lossy(raw_token);
            let claims = match jwks.check_sig_with_retry(&token_string, 1) {
                Ok(c) => c,
                Err(err) => {
                    tidb_base::log_warn!("verify JWT failed", "error" => &err);
                    return Err(access_denied());
                }
            };
            if let Err(err) = check_auth_token_claims(&claims, record, DEFAULT_TOKEN_LIFE) {
                tidb_base::log_warn!("check claims failed", "error" => &err);
                return Err(access_denied());
            }
        } else if record.auth_plugin == mysql::AuthLDAPSASL {
            // log-skip: pkg/privilege/privileges/privileges.go:673 LDAP SASL deferred per D03.1-D2(b) (fail-closed 1045)
            return Err(access_denied());
        } else if record.auth_plugin == mysql::AuthLDAPSimple {
            // log-skip: pkg/privilege/privileges/privileges.go:678 LDAP Simple deferred per D03.1-D2(b) (fail-closed 1045)
            return Err(access_denied());
        } else if record.auth_plugin == mysql::AuthSocket {
            let socket_user = String::from_utf8_lossy(authentication);
            if socket_user.as_ref() != auth_user && socket_user.as_ref() != pwd.as_str() {
                tidb_base::log_warn!(
                    "Failed socket auth",
                    "authUser" => auth_user,
                    "socket_user" => socket_user.as_ref(),
                    "authentication_string" => pwd.as_str(),
                );
                return Err(access_denied());
            }
        } else if !pwd.is_empty() && !authentication.is_empty() {
            match record.auth_plugin.as_str() {
                mysql::AuthNativePassword => {
                    let hpwd = match decode_password(pwd) {
                        Ok(h) => h,
                        Err(err) => {
                            tidb_base::log_warn!("decode password string failed", "error" => &err);
                            info.failed_due_to_wrong_password = true;
                            return Err(access_denied());
                        }
                    };
                    if !check_scrambled_password(salt, &hpwd, authentication) {
                        info.failed_due_to_wrong_password = true;
                        return Err(access_denied());
                    }
                }
                mysql::AuthCachingSha2Password | mysql::AuthTiDBSM3Password => {
                    // Ruling R39 / D03.1-D2(a): non-empty password verification for
                    // caching_sha2_password and tidb_sm3_password requires TLS or Unix socket.
                    if tls_state.is_none() && !is_unix_socket {
                        info.failed_due_to_wrong_password = true;
                        return Err(access_denied());
                    }
                    let password = String::from_utf8_lossy(authentication).into_owned();
                    return Ok(VerifyPlan::NeedsHashing(PendingHashingCheck {
                        pwhash: pwd.as_bytes().to_vec(),
                        password,
                        plugin: record.auth_plugin.clone(),
                        post: post_checks(),
                        info,
                    }));
                }
                _ => {
                    tidb_base::log_warn!(
                        "unknown authentication plugin",
                        "authUser" => auth_user,
                        "plugin" => record.auth_plugin.as_str(),
                    );
                    return Err(access_denied());
                }
            }
        } else if !pwd.is_empty() || !authentication.is_empty() {
            info.failed_due_to_wrong_password = true;
            return Err(access_denied());
        }

        finalize_connection_verification(
            user,
            auth_user,
            auth_host,
            has_password,
            post_checks(),
            info,
        )
        .map(VerifyPlan::Done)
    }

    /// Binds `(auth_user, auth_host)` onto this `UserPrivileges` instance after authentication succeeds.
    // go: UserPrivileges.AuthSuccess L1
    pub fn auth_success(&mut self, auth_user: &str, auth_host: &str) {
        self.user = auth_user.to_owned();
        self.host = auth_host.to_owned();
    }

    /// Authenticates without password verification (used by `COM_RESET_CONNECTION`).
    // go: UserPrivileges.GetAuthWithoutVerification L1
    pub fn get_auth_without_verification(&mut self, user: &str, host: &str) -> bool {
        if self.skip_with_grant {
            self.user = user.to_owned();
            self.host = host.to_owned();
            return true;
        }
        let mysql_priv = self.handle.get();
        let Some(record) = mysql_priv.connection_verification(user, host) else {
            tidb_base::log_error!(
                "get user privilege record fail",
                "user" => user,
                "host" => host,
            );
            return false;
        };
        self.user = user.to_owned();
        self.host = record.base.host.clone();
        true
    }

    /// ShowGrants implements `privilege.Manager.ShowGrants`.
    // go: UserPrivileges.ShowGrants L2 (takes explicit SQLMode instead of sessionctx.Context)
    pub fn show_grants(
        &self,
        user: &UserIdentity,
        roles: &[RoleIdentity],
        sql_mode: mysql::SQLMode,
    ) -> Result<Vec<String>, Error> {
        if self.skip_with_grant {
            return Err(ErrNonexistingGrant.gen_with_stack_by_args(go_args!["root", "%"]));
        }
        let (u, h) = if !user.auth_username.is_empty() && !user.auth_hostname.is_empty() {
            (user.auth_username.as_str(), user.auth_hostname.as_str())
        } else {
            (user.username.as_str(), user.hostname.as_str())
        };
        let mysql_privilege = self.handle.get();
        let grants = mysql_privilege.show_grants(u, h, roles, sql_mode);
        if grants.is_empty() {
            return Err(
                ErrNonexistingGrant.gen_with_stack_by_args(go_args![u.to_owned(), h.to_owned()])
            );
        }
        Ok(grants)
    }

    /// FindEdge implements `privilege.Manager.FindEdge`.
    // go: UserPrivileges.FindEdge L1
    // go: pkg/privilege/privileges/cache.go findRole L2 (inlined via self.handle.get().find_role(...) in find_edge)
    pub fn find_edge(&self, role: &RoleIdentity, user: &UserIdentity) -> bool {
        if self.skip_with_grant {
            return false;
        }
        let ok = self
            .handle
            .get()
            .find_role(&user.username, &user.hostname, role);
        if !ok {
            let role_str = role.to_string();
            tidb_base::log_error!("find role failed", "role" => role_str.as_str());
            return false;
        }
        true
    }

    /// ActiveRoles validates every role in `role_list` against `(self.user, self.host)` and
    /// updates `active_roles` on success (`UserPrivileges.ActiveRoles`).
    // go: UserPrivileges.ActiveRoles L2 (updates SessionVars.active_roles slice directly instead of taking sessionctx.Context)
    pub fn active_roles(
        &self,
        active_roles: &mut Vec<RoleIdentity>,
        role_list: Vec<RoleIdentity>,
    ) -> (bool, String) {
        if self.skip_with_grant {
            return (true, String::new());
        }
        let mysql_priv = self.handle.get();
        for r in &role_list {
            if !mysql_priv.find_role(&self.user, &self.host, r) {
                let role_str = r.to_string();
                tidb_base::log_error!("find role failed", "role" => role_str.as_str());
                return (false, role_str);
            }
        }
        *active_roles = role_list;
        (true, String::new())
    }

    /// GetDefaultRoles returns all default roles for `(user, host)` (`UserPrivileges.GetDefaultRoles`).
    // go: UserPrivileges.GetDefaultRoles L1
    pub fn get_default_roles(&self, user: &str, host: &str) -> Vec<RoleIdentity> {
        if self.skip_with_grant {
            return Vec::new();
        }
        self.handle.get().get_default_roles(user, host)
    }

    /// GetAllRoles returns all roles directly granted to `(user, host)` (`UserPrivileges.GetAllRoles`).
    // go: UserPrivileges.GetAllRoles L1
    pub fn get_all_roles(&self, user: &str, host: &str) -> Vec<RoleIdentity> {
        if self.skip_with_grant {
            return Vec::new();
        }
        self.handle.get().get_all_roles(user, host)
    }

    /// IsDynamicPrivilege returns true if `priv_name` is built-in or registered (`UserPrivileges.IsDynamicPrivilege`).
    // go: UserPrivileges.IsDynamicPrivilege L1
    pub fn is_dynamic_privilege(&self, priv_name: &str) -> bool {
        is_registered_dynamic_privilege(priv_name)
    }

    /// UserPrivilegesTable builds rows for `INFORMATION_SCHEMA.USER_PRIVILEGES`.
    // go: UserPrivileges.UserPrivilegesTable L1
    pub fn user_privileges_table(
        &self,
        active_roles: &[RoleIdentity],
        user: &str,
        host: &str,
    ) -> Vec<Vec<Datum>> {
        let mysql_priv = self.handle.get();
        mysql_priv.user_privileges_table(active_roles, user, host)
    }

    // go: UserPrivileges.fetchPrivilege L1
    fn fetch_privilege<F>(
        &self,
        user: Option<&UserIdentity>,
        access_all: bool,
        fetch_func: F,
    ) -> Result<Vec<Vec<Datum>>, Error>
    where
        F: FnOnce(&[String], &[String]) -> Vec<Vec<Datum>>,
    {
        if self.skip_with_grant {
            return Err(ErrNonexistingGrant.gen_with_stack_by_args(go_args!["root", "%"]));
        }
        let mysql_priv = self.handle.get();
        let (u, h) = get_user_and_host_name(user);
        let (users, hosts) = if u.is_empty() || access_all {
            mysql_priv.sorted_users_and_hosts()
        } else {
            (vec![u], vec![h])
        };
        Ok(fetch_func(&users, &hosts))
    }

    /// FetchColumnPrivileges implements `privilege.Manager` for `INFORMATION_SCHEMA.COLUMN_PRIVILEGES`.
    // go: UserPrivileges.FetchColumnPrivileges L1
    pub fn fetch_column_privileges(
        &self,
        active_roles: &[RoleIdentity],
        user: Option<&UserIdentity>,
    ) -> Result<Vec<Vec<Datum>>, Error> {
        let access_all =
            self.request_verification(active_roles, "mysql", "columns_priv", "", SelectPriv)
                && self.request_verification(active_roles, "mysql", "tables_priv", "", SelectPriv);
        let mysql_priv = self.handle.get();
        self.fetch_privilege(user, access_all, |users, hosts| {
            mysql_priv.fetch_column_privileges(users, hosts)
        })
    }

    /// FetchTablePrivileges implements `privilege.Manager` for `INFORMATION_SCHEMA.TABLE_PRIVILEGES`.
    // go: UserPrivileges.FetchTablePrivileges L1
    pub fn fetch_table_privileges(
        &self,
        active_roles: &[RoleIdentity],
        user: Option<&UserIdentity>,
    ) -> Result<Vec<Vec<Datum>>, Error> {
        let access_all =
            self.request_verification(active_roles, "mysql", "tables_priv", "", SelectPriv);
        let mysql_priv = self.handle.get();
        self.fetch_privilege(user, access_all, |users, hosts| {
            mysql_priv.fetch_table_privileges(users, hosts)
        })
    }

    /// FetchSchemaPrivileges implements `privilege.Manager` for `INFORMATION_SCHEMA.SCHEMA_PRIVILEGES`.
    // go: UserPrivileges.FetchSchemaPrivileges L1
    pub fn fetch_schema_privileges(
        &self,
        active_roles: &[RoleIdentity],
        user: Option<&UserIdentity>,
    ) -> Result<Vec<Vec<Datum>>, Error> {
        let access_all = self.request_verification(active_roles, "mysql", "db", "", SelectPriv);
        let mysql_priv = self.handle.get();
        self.fetch_privilege(user, access_all, |users, hosts| {
            mysql_priv.fetch_schema_privileges(users, hosts)
        })
    }
}

impl PrivilegeManager for UserPrivileges {
    // go: UserPrivileges.RequestVerification L2 (extensionAccessCheckFuncs / authPlugin hook not ported yet)
    fn request_verification(
        &self,
        active_roles: &[RoleIdentity],
        db: &str,
        table: &str,
        column: &str,
        mut priv_: PrivilegeType,
    ) -> bool {
        if self.skip_with_grant {
            return true;
        }
        if self.user.is_empty() && self.host.is_empty() {
            return true;
        }

        let db_lower = db.to_ascii_lowercase();
        // If SEM is enabled and the user does not have the RESTRICTED_TABLES_ADMIN privilege
        // there are some hard rules which overwrite system tables and schemas as read-only at most.
        if sem::is_enabled()
            && !self.request_dynamic_verification(active_roles, "RESTRICTED_TABLES_ADMIN", false)
        {
            if sem::is_invisible_table(&db_lower, &table.to_lowercase()) {
                return false;
            }
            if (is_mem_db(&db_lower) || db_lower == mysql::SystemDB || db_lower == mysql::SysDB)
                && matches!(
                    priv_,
                    CreatePriv
                        | AlterPriv
                        | DropPriv
                        | IndexPriv
                        | CreateViewPriv
                        | InsertPriv
                        | UpdatePriv
                        | DeletePriv
                )
            {
                return false;
            }
        }
        if is_mem_db(&db_lower) {
            if matches!(
                priv_,
                CreatePriv
                    | AlterPriv
                    | DropPriv
                    | IndexPriv
                    | CreateViewPriv
                    | InsertPriv
                    | UpdatePriv
                    | DeletePriv
                    | ReferencesPriv
                    | ExecutePriv
                    | ShowViewPriv
                    | LockTablesPriv
            ) {
                return false;
            }
            if db_lower == INFORMATION_SCHEMA_LOWER {
                return true;
            } else if db_lower == METRICS_SCHEMA_LOWER {
                // PROCESS is the same as SELECT for metrics_schema metric tables.
                let is_metric = self
                    .is_metric_table
                    .as_ref()
                    .is_none_or(|check| check(table));
                if priv_ == SelectPriv && is_metric {
                    priv_ = PrivilegeType(priv_.0 | ProcessPriv.0);
                }
            }
        }

        let mysql_priv = self.handle.get();
        mysql_priv.request_verification(
            active_roles,
            &self.user,
            &self.host,
            db,
            table,
            column,
            priv_,
        )
    }

    // go: UserPrivileges.RequestVerificationWithUser L1
    fn request_verification_with_user(
        &self,
        db: &str,
        table: &str,
        column: &str,
        priv_: PrivilegeType,
        user: Option<&UserIdentity>,
    ) -> bool {
        if self.skip_with_grant {
            return true;
        }
        let Some(user) = user else {
            return false;
        };
        if user.username.is_empty() && user.hostname.is_empty() {
            return true;
        }
        if db.eq_ignore_ascii_case(INFORMATION_SCHEMA_LOWER) {
            return true;
        }
        let mysql_priv = self.handle.get();
        let roles = mysql_priv.get_default_roles(&user.username, &user.hostname);
        mysql_priv.request_verification(
            &roles,
            &user.username,
            &user.hostname,
            db,
            table,
            column,
            priv_,
        )
    }

    // go: UserPrivileges.RequestDynamicVerification L2 (authPlugin hook not ported yet)
    fn request_dynamic_verification(
        &self,
        active_roles: &[RoleIdentity],
        priv_name: &str,
        grantable: bool,
    ) -> bool {
        if self.skip_with_grant {
            return true;
        }
        if self.user.is_empty() && self.host.is_empty() {
            return true;
        }
        let mysql_priv = self.handle.get();
        mysql_priv.request_dynamic_verification(
            active_roles,
            &self.user,
            &self.host,
            priv_name,
            grantable,
        )
    }

    // go: UserPrivileges.HasExplicitlyGrantedDynamicPrivilege L1
    fn has_explicitly_granted_dynamic_privilege(
        &self,
        active_roles: &[RoleIdentity],
        priv_name: &str,
        grantable: bool,
    ) -> bool {
        if self.skip_with_grant {
            return true;
        }
        if self.user.is_empty() && self.host.is_empty() {
            return true;
        }
        let mysql_priv = self.handle.get();
        mysql_priv.has_explicitly_granted_dynamic_privilege(
            active_roles,
            &self.user,
            &self.host,
            priv_name,
            grantable,
        )
    }

    // go: UserPrivileges.RequestDynamicVerificationWithUser L1
    fn request_dynamic_verification_with_user(
        &self,
        priv_name: &str,
        grantable: bool,
        user: Option<&UserIdentity>,
    ) -> bool {
        if self.skip_with_grant {
            return true;
        }
        let Some(user) = user else {
            return false;
        };
        if user.username.is_empty() && user.hostname.is_empty() {
            return true;
        }
        let mysql_priv = self.handle.get();
        let roles = mysql_priv.get_default_roles(&user.username, &user.hostname);
        mysql_priv.request_dynamic_verification(
            &roles,
            &user.username,
            &user.hostname,
            priv_name,
            grantable,
        )
    }

    // go: UserPrivileges.DBIsVisible L1
    fn db_is_visible(&self, active_roles: &[RoleIdentity], db: &str) -> bool {
        if self.skip_with_grant {
            return true;
        }
        // If SEM is enabled, respect hard rules about certain schemas being invisible
        // before checking if the user has permissions granted to them.
        if sem::is_enabled()
            && !self.request_dynamic_verification(active_roles, "RESTRICTED_TABLES_ADMIN", false)
            && sem::is_invisible_schema(db)
        {
            return false;
        }
        let mysql_priv = self.handle.get();
        if mysql_priv.db_is_visible(&self.user, &self.host, db) {
            return true;
        }
        let all_roles =
            mysql_priv.find_all_user_effective_roles(&self.user, &self.host, active_roles);
        for role in &all_roles {
            if mysql_priv.db_is_visible(&role.username, &role.hostname, db) {
                return true;
            }
        }
        false
    }

    // glue: delegates PrivilegeManager::get_user_resources to UserPrivileges::get_user_resources
    fn get_user_resources(&self, user: &str, host: &str) -> Result<i64, Error> {
        UserPrivileges::get_user_resources(self, user, host)
    }

    // glue: delegates PrivilegeManager::show_grants to UserPrivileges::show_grants
    fn show_grants(
        &self,
        user: &UserIdentity,
        roles: &[RoleIdentity],
        sql_mode: mysql::SQLMode,
    ) -> Result<Vec<String>, Error> {
        UserPrivileges::show_grants(self, user, roles, sql_mode)
    }

    // glue: delegates PrivilegeManager::find_edge to UserPrivileges::find_edge
    fn find_edge(&self, role: &RoleIdentity, user: &UserIdentity) -> bool {
        UserPrivileges::find_edge(self, role, user)
    }

    // glue: delegates PrivilegeManager::active_roles to UserPrivileges::active_roles
    fn active_roles(
        &self,
        active_roles: &mut Vec<RoleIdentity>,
        role_list: Vec<RoleIdentity>,
    ) -> (bool, String) {
        UserPrivileges::active_roles(self, active_roles, role_list)
    }

    // glue: delegates PrivilegeManager::get_all_roles to UserPrivileges::get_all_roles
    fn get_all_roles(&self, user: &str, host: &str) -> Vec<RoleIdentity> {
        UserPrivileges::get_all_roles(self, user, host)
    }

    // glue: delegates PrivilegeManager::get_default_roles to UserPrivileges::get_default_roles
    fn get_default_roles(&self, user: &str, host: &str) -> Vec<RoleIdentity> {
        UserPrivileges::get_default_roles(self, user, host)
    }

    // glue: delegates PrivilegeManager::is_dynamic_privilege to UserPrivileges::is_dynamic_privilege
    fn is_dynamic_privilege(&self, priv_name: &str) -> bool {
        UserPrivileges::is_dynamic_privilege(self, priv_name)
    }

    // glue: delegates PrivilegeManager::user_privileges_table
    fn user_privileges_table(
        &self,
        active_roles: &[RoleIdentity],
        user: &str,
        host: &str,
    ) -> Vec<Vec<Datum>> {
        UserPrivileges::user_privileges_table(self, active_roles, user, host)
    }

    // glue: delegates PrivilegeManager::fetch_schema_privileges
    fn fetch_schema_privileges(
        &self,
        active_roles: &[RoleIdentity],
        user: Option<&UserIdentity>,
    ) -> Result<Vec<Vec<Datum>>, Error> {
        UserPrivileges::fetch_schema_privileges(self, active_roles, user)
    }

    // glue: delegates PrivilegeManager::fetch_table_privileges
    fn fetch_table_privileges(
        &self,
        active_roles: &[RoleIdentity],
        user: Option<&UserIdentity>,
    ) -> Result<Vec<Vec<Datum>>, Error> {
        UserPrivileges::fetch_table_privileges(self, active_roles, user)
    }

    // glue: delegates PrivilegeManager::fetch_column_privileges
    fn fetch_column_privileges(
        &self,
        active_roles: &[RoleIdentity],
        user: Option<&UserIdentity>,
    ) -> Result<Vec<Vec<Datum>>, Error> {
        UserPrivileges::fetch_column_privileges(self, active_roles, user)
    }

    // glue: delegates PrivilegeManager::new_user_attr_filter
    fn new_user_attr_filter(
        &self,
        active_roles: &[RoleIdentity],
        viewer_user: &str,
        viewer_host: &str,
    ) -> Box<dyn UserAttrFilter> {
        new_user_attr_filter_for_user_privs(active_roles, viewer_user, viewer_host, self)
    }

    // glue: immutable Arc equivalent of MatchIdentity + GetAuthWithoutVerification + GetDefaultRoles
    fn bind_coprocessor_user(
        &self,
        user: &str,
        host: &str,
    ) -> Option<(
        crate::PrivilegeManagerRef,
        String,
        String,
        Vec<RoleIdentity>,
    )> {
        let (auth_name, auth_host) = self.match_identity(user, host, false)?;
        let mut bound = self.clone();
        if !bound.get_auth_without_verification(&auth_name, &auth_host) {
            return None;
        }
        let roles = self.handle.get().get_default_roles(&auth_name, &auth_host);
        Some((Arc::new(bound), auth_name, auth_host, roles))
    }
}

/// Built-in dynamic privileges registered by Go TiDB v8.5.8 (`pkg/privilege/privileges/privileges.go:55-72`).
const BUILTIN_DYNAMIC_PRIVS: &[&str] = &[
    "BACKUP_ADMIN",
    "RESTORE_ADMIN",
    "SYSTEM_USER",
    "SYSTEM_VARIABLES_ADMIN",
    "ROLE_ADMIN",
    "CONNECTION_ADMIN",
    "PLACEMENT_ADMIN",
    "DASHBOARD_CLIENT",
    "RESTRICTED_TABLES_ADMIN",
    "RESTRICTED_STATUS_ADMIN",
    "RESTRICTED_VARIABLES_ADMIN",
    "RESTRICTED_USER_ADMIN",
    "RESTRICTED_CONNECTION_ADMIN",
    "RESTRICTED_REPLICA_WRITER_ADMIN",
    "RESOURCE_GROUP_ADMIN",
    "RESOURCE_GROUP_USER",
];

// go: init L2 (extension package is X per #448; initializes the dynamic privilege registry)
fn init_dynamic_privileges() -> RwLock<Vec<String>> {
    RwLock::new(
        BUILTIN_DYNAMIC_PRIVS
            .iter()
            .map(|s| (*s).to_owned())
            .collect(),
    )
}

static DYNAMIC_PRIVS: LazyLock<RwLock<Vec<String>>> = LazyLock::new(init_dynamic_privileges);

/// Helper backing [`UserPrivileges::is_dynamic_privilege`] and the default [`PrivilegeManager`] impl.
// glue: shared lookup over DYNAMIC_PRIVS registry
pub(crate) fn is_registered_dynamic_privilege(priv_name: &str) -> bool {
    let upper = priv_name.to_uppercase();
    let guard = DYNAMIC_PRIVS.read().unwrap_or_else(|e| e.into_inner());
    guard.iter().any(|p| p == &upper)
}

/// RegisterDynamicPrivilege adds a dynamic privilege name to the global registry.
// go: RegisterDynamicPrivilege L1
pub fn register_dynamic_privilege(priv_name: &str) -> Result<(), Error> {
    if priv_name.is_empty() {
        return Err(errors::new("privilege name should not be empty"));
    }
    let upper = priv_name.to_uppercase();
    if upper.len() > 32 {
        return Err(errors::new("privilege name is longer than 32 characters"));
    }
    let mut guard = DYNAMIC_PRIVS.write().unwrap_or_else(|e| e.into_inner());
    if guard.iter().any(|p| p == &upper) {
        return Err(errors::new("privilege is already registered"));
    }
    guard.push(upper);
    Ok(())
}

/// GetDynamicPrivileges returns the list of registered DYNAMIC privileges
/// for use in meta data commands (i.e. SHOW PRIVILEGES).
// go: GetDynamicPrivileges L1
pub fn get_dynamic_privileges() -> Vec<String> {
    let guard = DYNAMIC_PRIVS.read().unwrap_or_else(|e| e.into_inner());
    guard.clone()
}

/// RemoveDynamicPrivilege removes a dynamic privilege from the global registry (used in tests).
// go: RemoveDynamicPrivilege L1
pub fn remove_dynamic_privilege(priv_name: &str) -> bool {
    let upper = priv_name.to_uppercase();
    let mut guard = DYNAMIC_PRIVS.write().unwrap_or_else(|e| e.into_inner());
    if let Some(idx) = guard.iter().position(|p| p == &upper) {
        guard.remove(idx);
        return true;
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cache::{ColumnsPrivRecord, DbRecord, MySQLPrivilege, TablesPrivRecord, UserRecord};

    #[test]
    fn match_columns_star_skips_non_select_records_and_finds_select_column() {
        let mut mp = MySQLPrivilege::new();
        mp.add_user(UserRecord::new("%", "u_mixed", PrivilegeType(0)));
        // First column record is UPDATE(a), second is SELECT(b): "*" must skip UPDATE(a) and match SELECT(b).
        mp.add_column_priv(ColumnsPrivRecord::new(
            "u_mixed", "%", "test", "t", "a", UpdatePriv,
        ));
        mp.add_column_priv(ColumnsPrivRecord::new(
            "u_mixed", "%", "test", "t", "b", SelectPriv,
        ));
        let handle = Arc::new(Handle::new(mp));
        let up = UserPrivileges::new("u_mixed", "%", handle);

        assert!(up.request_verification(&[], "test", "t", "*", SelectPriv));
        assert!(up.request_verification(&[], "test", "t", "b", SelectPriv));
        assert!(!up.request_verification(&[], "test", "t", "a", SelectPriv));
        // Empty column requires table/db/global SELECT, never satisfied by column-only SELECT(b).
        assert!(!up.request_verification(&[], "test", "t", "", SelectPriv));
    }

    #[test]
    fn memory_database_rules_match_go() {
        let mut mp = MySQLPrivilege::new();
        mp.add_user(UserRecord::new("%", "u_none", PrivilegeType(0)));
        mp.add_user(UserRecord::new("%", "u_proc", ProcessPriv));
        mp.add_table_priv(TablesPrivRecord::new(
            "u_proc",
            "%",
            "performance_schema",
            "threads",
            SelectPriv,
        ));
        mp.add_db(DbRecord::new("u_db_ins", "%", "test", InsertPriv));
        let handle = Arc::new(Handle::new(mp));

        let u_none = UserPrivileges::new("u_none", "%", Arc::clone(&handle));
        assert!(u_none.request_verification(&[], "information_schema", "tables", "*", SelectPriv));
        assert!(!u_none.request_verification(&[], "information_schema", "tables", "", InsertPriv));
        assert!(!u_none.request_verification(
            &[],
            "performance_schema",
            "threads",
            "*",
            SelectPriv
        ));
        assert!(!u_none.request_verification(&[], "metrics_schema", "tidb_qps", "*", SelectPriv));

        let u_proc = UserPrivileges::new("u_proc", "%", Arc::clone(&handle));
        assert!(u_proc.request_verification(&[], "metrics_schema", "tidb_qps", "*", SelectPriv));
        assert!(u_proc.request_verification(&[], "performance_schema", "threads", "*", SelectPriv));

        let u_db_ins = UserPrivileges::new("u_db_ins", "%", handle);
        assert!(!u_db_ins.request_verification(&[], "test", "nosuch", "*", SelectPriv));
        assert!(u_db_ins.request_verification(&[], "test", "nosuch", "", InsertPriv));
    }

    #[test]
    fn effective_roles_and_live_revoke() {
        let mut mp = MySQLPrivilege::new();
        mp.add_user(UserRecord::new("%", "u1", PrivilegeType(0)));
        mp.add_user(UserRecord::new("%", "r_reader", PrivilegeType(0)));
        mp.add_table_priv(TablesPrivRecord::new(
            "r_reader", "%", "test", "t", SelectPriv,
        ));
        mp.add_role_edge("r_reader", "%", "u1", "%");

        let handle = Arc::new(Handle::new(mp));
        let up = UserPrivileges::new("u1", "%", Arc::clone(&handle));
        let role = RoleIdentity {
            username: "r_reader".to_owned(),
            hostname: "%".to_owned(),
        };
        assert!(!up.request_verification(&[], "test", "t", "*", SelectPriv));
        assert!(up.request_verification(std::slice::from_ref(&role), "test", "t", "*", SelectPriv));

        // Live revoke via Handle::replace takes effect immediately.
        let mut revoked = (*handle.get()).clone();
        revoked.revoke_user_all_privs("r_reader");
        handle.replace(revoked);
        assert!(!up.request_verification(&[role], "test", "t", "*", SelectPriv));
    }

    #[test]
    fn host_specificity_sorting_independent_of_insertion_order() {
        // Must-fix #1: u@'%' (no priv) + u@'localhost' (SELECT) inserted in both orders must
        // always match the more specific host first (allowing localhost, denying remote IP).
        for wildcard_first in [true, false] {
            let mut mp = MySQLPrivilege::new();
            let rec_wild = UserRecord::new("%", "u", PrivilegeType(0));
            let rec_local = UserRecord::new("localhost", "u", SelectPriv);
            if wildcard_first {
                mp.add_user(rec_wild);
                mp.add_user(rec_local);
            } else {
                mp.add_user(rec_local);
                mp.add_user(rec_wild);
            }
            // Also verify db record specificity (exact host before prefix% before %).
            let db_wild = DbRecord::new("u_db", "%", "test", PrivilegeType(0));
            let db_prefix = DbRecord::new("u_db", "192.168.%", "test", InsertPriv);
            let db_more = DbRecord::new("u_db", "192.168.1.%", "test", SelectPriv);
            if wildcard_first {
                mp.add_db(db_wild);
                mp.add_db(db_prefix);
                mp.add_db(db_more);
            } else {
                mp.add_db(db_more);
                mp.add_db(db_prefix);
                mp.add_db(db_wild);
            }
            let handle = Arc::new(Handle::new(mp));

            let u_local = UserPrivileges::new("u", "localhost", Arc::clone(&handle));
            let u_loopback = UserPrivileges::new("u", "127.0.0.1", Arc::clone(&handle));
            let u_remote = UserPrivileges::new("u", "10.0.0.5", Arc::clone(&handle));
            assert!(
                u_local.request_verification(&[], "test", "t", "*", SelectPriv),
                "wildcard_first={wildcard_first}"
            );
            assert!(
                u_loopback.request_verification(&[], "test", "t", "*", SelectPriv),
                "localhost loopback 127.0.0.1 must match localhost, wildcard_first={wildcard_first}"
            );
            assert!(
                !u_remote.request_verification(&[], "test", "t", "*", SelectPriv),
                "wildcard_first={wildcard_first}"
            );

            let u_db_spec = UserPrivileges::new("u_db", "192.168.1.42", Arc::clone(&handle));
            let u_db_broad = UserPrivileges::new("u_db", "192.168.2.42", Arc::clone(&handle));
            assert!(u_db_spec.request_verification(&[], "test", "t", "*", SelectPriv));
            assert!(!u_db_broad.request_verification(&[], "test", "t", "*", SelectPriv));
            assert!(u_db_broad.request_verification(&[], "test", "t", "", InsertPriv));
        }
    }

    #[test]
    fn host_netmask_and_ipv6_loopback_matching() {
        let mut mp = MySQLPrivilege::new();
        mp.add_user(UserRecord::new(
            "192.168.1.0/255.255.255.0",
            "u_net",
            SelectPriv,
        ));
        mp.add_user(UserRecord::new("localhost", "u_v6", SelectPriv));
        let handle = Arc::new(Handle::new(mp));

        let ok_net = UserPrivileges::new("u_net", "192.168.1.99", Arc::clone(&handle));
        let bad_net = UserPrivileges::new("u_net", "192.168.2.99", Arc::clone(&handle));
        let v6_lo = UserPrivileges::new("u_v6", "::1", Arc::clone(&handle));
        assert!(ok_net.request_verification(&[], "test", "t", "*", SelectPriv));
        assert!(!bad_net.request_verification(&[], "test", "t", "*", SelectPriv));
        assert!(v6_lo.request_verification(&[], "test", "t", "*", SelectPriv));
    }

    #[test]
    fn role_chain_two_levels_and_empty_host_fallback() {
        let mut mp = MySQLPrivilege::new();
        mp.add_user(UserRecord::new("%", "u", PrivilegeType(0)));
        mp.add_user(UserRecord::new("%", "r1", PrivilegeType(0)));
        mp.add_user(UserRecord::new("%", "r2", PrivilegeType(0)));
        mp.add_table_priv(TablesPrivRecord::new("r1", "%", "test", "t1", SelectPriv));
        mp.add_table_priv(TablesPrivRecord::new("r2", "%", "test", "t2", SelectPriv));
        // Two-level chain: u -> r1 -> r2.
        mp.add_role_edge("r2", "%", "r1", "%");
        mp.add_role_edge("r1", "%", "u", "%");
        let handle = Arc::new(Handle::new(mp));

        let up = UserPrivileges::new("u", "%", handle);
        // Active role r1@% traverses two levels u -> r1 -> r2.
        let role_r1 = RoleIdentity {
            username: "r1".to_owned(),
            hostname: "%".to_owned(),
        };
        assert!(up.request_verification(
            std::slice::from_ref(&role_r1),
            "test",
            "t1",
            "*",
            SelectPriv
        ));
        assert!(up.request_verification(&[role_r1], "test", "t2", "*", SelectPriv));

        // Active role given with empty hostname "" must fall back to "%" in RoleGraphEdgesTable::find
        // (Go cache.go:268), matching r1@% direct privileges.
        let role_empty_host = RoleIdentity {
            username: "r1".to_owned(),
            hostname: String::new(),
        };
        assert!(up.request_verification(&[role_empty_host], "test", "t1", "*", SelectPriv));
    }

    #[test]
    fn memory_db_full_deny_list_and_skip_with_grant() {
        let mut mp = MySQLPrivilege::new();
        mp.add_user(UserRecord::new("%", "u_all", tidb_base::mysql::AllPrivMask));
        mp.add_user(UserRecord::new("%", "u_none", PrivilegeType(0)));
        let handle = Arc::new(Handle::new(mp));

        let u_all = UserPrivileges::new("u_all", "%", Arc::clone(&handle));
        for mem_db in ["information_schema", "performance_schema", "metrics_schema"] {
            for denied in [
                CreatePriv,
                AlterPriv,
                DropPriv,
                IndexPriv,
                CreateViewPriv,
                InsertPriv,
                UpdatePriv,
                DeletePriv,
                ReferencesPriv,
                ExecutePriv,
                ShowViewPriv,
                LockTablesPriv,
            ] {
                assert!(
                    !u_all.request_verification(&[], mem_db, "tables", "", denied),
                    "{mem_db} must deny {denied:?}"
                );
            }
        }

        // skip_with_grant short-circuits all verification paths.
        let mut skip = UserPrivileges::new("u_none", "%", handle);
        skip.skip_with_grant = true;
        let user_id = UserIdentity {
            username: "u_none".to_owned(),
            hostname: "%".to_owned(),
            ..Default::default()
        };
        assert!(skip.request_verification(&[], "test", "t", "*", SelectPriv));
        assert!(skip.request_verification_with_user("test", "t", "*", SelectPriv, Some(&user_id)));
        assert!(skip.request_dynamic_verification(&[], "SYSTEM_VARIABLES_ADMIN", true));
        assert!(skip.request_dynamic_verification_with_user(
            "SYSTEM_VARIABLES_ADMIN",
            true,
            Some(&user_id)
        ));
        assert!(skip.db_is_visible(&[], "test"));
    }

    #[test]
    fn db_is_visible_request_with_user_dynamic_privs_and_unicode_folding() {
        use crate::cache::DynamicPrivRecord;
        use tidb_base::mysql::SuperPriv;

        let mut mp = MySQLPrivilege::new();
        mp.add_user(UserRecord::new("%", "u_none", PrivilegeType(0)));
        mp.add_user(UserRecord::new("%", "u_proc", ProcessPriv));
        mp.add_user(UserRecord::new("%", "u_super", SuperPriv));
        mp.add_user(UserRecord::new("%", "u_dyn", PrivilegeType(0)));
        mp.add_dynamic_priv(DynamicPrivRecord::new(
            "u_dyn",
            "%",
            "RESTRICTED_TABLES_ADMIN",
            false,
        ));
        mp.add_dynamic_priv(DynamicPrivRecord::new(
            "u_dyn",
            "%",
            "SYSTEM_VARIABLES_ADMIN",
            true,
        ));
        // tables_priv row with table_priv == 0 but column_priv != 0 (Go cache.go:1704).
        let mut tp_col_only =
            TablesPrivRecord::new("u_colvis", "%", "db_col", "t", PrivilegeType(0));
        tp_col_only.column_priv = SelectPriv;
        mp.add_user(UserRecord::new("%", "u_colvis", PrivilegeType(0)));
        mp.add_table_priv(tp_col_only);
        // Non-ASCII case-folded table name (`db.ТАБ` vs `db.таб`).
        mp.add_user(UserRecord::new("%", "u_cyr", PrivilegeType(0)));
        mp.add_table_priv(TablesPrivRecord::new(
            "u_cyr", "%", "db_cyr", "ТАБ", SelectPriv,
        ));
        // Default role for request_verification_with_user.
        mp.add_user(UserRecord::new("%", "u_def", PrivilegeType(0)));
        mp.add_user(UserRecord::new("%", "r_def", PrivilegeType(0)));
        mp.add_table_priv(TablesPrivRecord::new("r_def", "%", "test", "t", SelectPriv));
        mp.add_role_edge("r_def", "%", "u_def", "%");
        mp.add_default_role("u_def", "%", "r_def", "%");

        let handle = Arc::new(Handle::new(mp));

        // DBIsVisible: INFORMATION_SCHEMA always visible, metrics_schema visible with PROCESS,
        // tables_priv with column_priv != 0 visible.
        let u_none = UserPrivileges::new("u_none", "%", Arc::clone(&handle));
        assert!(u_none.db_is_visible(&[], "information_schema"));
        assert!(!u_none.db_is_visible(&[], "metrics_schema"));
        assert!(!u_none.db_is_visible(&[], "test"));

        let u_proc = UserPrivileges::new("u_proc", "%", Arc::clone(&handle));
        assert!(u_proc.db_is_visible(&[], "metrics_schema"));

        let u_colvis = UserPrivileges::new("u_colvis", "%", Arc::clone(&handle));
        assert!(u_colvis.db_is_visible(&[], "db_col"));

        // RequestVerificationWithUser: information_schema returns true (matches Go privileges.go:219),
        // default role grants work.
        let def_id = UserIdentity {
            username: "u_def".to_owned(),
            hostname: "%".to_owned(),
            ..Default::default()
        };
        assert!(u_none.request_verification_with_user(
            "information_schema",
            "tables",
            "",
            InsertPriv,
            Some(&def_id)
        ));
        assert!(u_none.request_verification_with_user("test", "t", "*", SelectPriv, Some(&def_id)));
        assert!(!u_none.request_verification_with_user("test", "t", "*", SelectPriv, None));

        // Dynamic privileges: with_grant respected, SUPER fallback works.
        let u_dyn = UserPrivileges::new("u_dyn", "%", Arc::clone(&handle));
        assert!(u_dyn.request_dynamic_verification(&[], "RESTRICTED_TABLES_ADMIN", false));
        assert!(!u_dyn.request_dynamic_verification(&[], "RESTRICTED_TABLES_ADMIN", true));
        assert!(u_dyn.request_dynamic_verification(&[], "SYSTEM_VARIABLES_ADMIN", true));
        let u_super = UserPrivileges::new("u_super", "%", Arc::clone(&handle));
        assert!(u_super.request_dynamic_verification(&[], "RESTRICTED_TABLES_ADMIN", false));

        // Non-ASCII case folding: `db_cyr.ТАБ` matches query on `db_cyr.таб`.
        let u_cyr = UserPrivileges::new("u_cyr", "%", handle);
        assert!(u_cyr.request_verification(&[], "db_cyr", "таб", "*", SelectPriv));
    }

    #[test]
    fn connection_verification_followups_538_and_fail_closed_policies() {
        use crate::auth_crypto::{
            encode_native_password, new_hash_password, scramble_native_password,
        };
        use crate::cache::GlobalPrivRecord;

        let salt = *b"12345678901234567890";
        let mut mp = MySQLPrivilege::new();

        // 1) Locked account with wildcard host + wrong vs right password (#538 follow-up #1: 1045 -> 3118)
        mp.add_user(
            UserRecord::new("10.0.%", "u_locked", SelectPriv)
                .with_auth_string(encode_native_password("secret"))
                .with_account_locked(true),
        );
        // 2) Account with InvalidConfig password_lifetime (#538 follow-up #2: checked after password & lock)
        mp.add_user(
            UserRecord::new("%", "u_invalid_exp", SelectPriv)
                .with_auth_string(encode_native_password("secret"))
                .with_password_lifetime_invalid(true),
        );
        // 3) Account that is BOTH locked AND InvalidConfig -> must return 3118 before InvalidConfig 1045!
        mp.add_user(
            UserRecord::new("%", "u_locked_and_invalid", SelectPriv)
                .with_auth_string(encode_native_password("secret"))
                .with_account_locked(true)
                .with_password_lifetime_invalid(true),
        );
        // 4) Expired password -> 1862 after password check
        mp.add_user(
            UserRecord::new("%", "u_expired", SelectPriv)
                .with_auth_string(encode_native_password("secret"))
                .with_password_expired(true),
        );
        // 5) Failed login policy (D03.1-D1(a)) -> fail-closed 1045
        mp.add_user(
            UserRecord::new("%", "u_lockpolicy", SelectPriv)
                .with_auth_string(encode_native_password("secret"))
                .with_failed_login_policy(true),
        );
        // 6) LDAP (D03.1-D2(b)) -> fail-closed 1045
        mp.add_user(
            UserRecord::new("%", "u_ldap", SelectPriv).with_auth_plugin(mysql::AuthLDAPSimple),
        );
        // 7) caching_sha2_password & tidb_sm3_password (R39)
        mp.add_user(
            UserRecord::new("%", "u_sha2", SelectPriv)
                .with_auth_plugin(mysql::AuthCachingSha2Password)
                .with_auth_string(new_hash_password("pw", mysql::AuthCachingSha2Password)),
        );
        mp.add_user(
            UserRecord::new("%", "u_sm3", SelectPriv)
                .with_auth_plugin(mysql::AuthTiDBSM3Password)
                .with_auth_string(new_hash_password("pw", mysql::AuthTiDBSM3Password)),
        );
        // 8) Broken global_priv -> 1045
        mp.add_user(UserRecord::new("%", "u_broken_gp", SelectPriv));
        mp.add_global_priv(GlobalPrivRecord::new("u_broken_gp", "%", true, true));

        let handle = Arc::new(Handle::new(mp));
        let mut up = UserPrivileges::new("", "", handle);
        let good_scramble = scramble_native_password(&salt, "secret");
        let bad_scramble = scramble_native_password(&salt, "wrong");

        let make_uid = |name: &str, host: &str, plugin: &str| UserIdentity {
            username: name.to_owned(),
            hostname: host.to_owned(),
            auth_plugin: plugin.to_owned(),
            ..Default::default()
        };

        // Wrong password on locked account -> 1045
        let err = up
            .connection_verification(
                &make_uid("u_locked", "10.0.1.5", mysql::AuthNativePassword),
                "u_locked",
                "10.0.%",
                &bad_scramble,
                &salt,
                None,
                false,
                None,
            )
            .unwrap_err();
        assert_eq!(err.code(), errno::ErrAccessDenied as isize);

        // Right password on locked account -> 3118
        let err = up
            .connection_verification(
                &make_uid("u_locked", "10.0.1.5", mysql::AuthNativePassword),
                "u_locked",
                "10.0.%",
                &good_scramble,
                &salt,
                None,
                false,
                None,
            )
            .unwrap_err();
        assert_eq!(err.code(), errno::ErrAccountHasBeenLocked as isize);

        // Locked + InvalidConfig -> 3118 precedes InvalidConfig (1045) (#538 follow-up #2)
        let err = up
            .connection_verification(
                &make_uid(
                    "u_locked_and_invalid",
                    "127.0.0.1",
                    mysql::AuthNativePassword,
                ),
                "u_locked_and_invalid",
                "%",
                &good_scramble,
                &salt,
                None,
                false,
                None,
            )
            .unwrap_err();
        assert_eq!(err.code(), errno::ErrAccountHasBeenLocked as isize);

        // InvalidConfig alone -> 1045 fail-closed
        let err = up
            .connection_verification(
                &make_uid("u_invalid_exp", "127.0.0.1", mysql::AuthNativePassword),
                "u_invalid_exp",
                "%",
                &good_scramble,
                &salt,
                None,
                false,
                None,
            )
            .unwrap_err();
        assert_eq!(err.code(), errno::ErrAccessDenied as isize);

        // Expired password -> 1862
        let err = up
            .connection_verification(
                &make_uid("u_expired", "127.0.0.1", mysql::AuthNativePassword),
                "u_expired",
                "%",
                &good_scramble,
                &salt,
                None,
                false,
                None,
            )
            .unwrap_err();
        assert_eq!(err.code(), errno::ErrMustChangePasswordLogin as isize);

        // D03.1-D1(a) failed login policy -> 1045
        let err = up
            .connection_verification(
                &make_uid("u_lockpolicy", "127.0.0.1", mysql::AuthNativePassword),
                "u_lockpolicy",
                "%",
                &good_scramble,
                &salt,
                None,
                false,
                None,
            )
            .unwrap_err();
        assert_eq!(err.code(), errno::ErrAccessDenied as isize);

        // D03.1-D2(b) LDAP -> 1045
        let err = up
            .connection_verification(
                &make_uid("u_ldap", "127.0.0.1", mysql::AuthLDAPSimple),
                "u_ldap",
                "%",
                b"pw",
                &salt,
                None,
                false,
                None,
            )
            .unwrap_err();
        assert_eq!(err.code(), errno::ErrAccessDenied as isize);

        // D03.1-D4(a) tidb_session_token -> 1045
        let err = up
            .connection_verification(
                &make_uid("u_expired", "127.0.0.1", mysql::AuthTiDBSessionToken),
                "u_expired",
                "%",
                b"tok",
                &salt,
                None,
                false,
                None,
            )
            .unwrap_err();
        assert_eq!(err.code(), errno::ErrAccessDenied as isize);

        // R39: caching_sha2_password & tidb_sm3_password fail on plain TCP, succeed on TLS or Unix socket.
        let tls = TlsConnectionState {
            handshake_complete: true,
            version: tidb_base::tls::TLS_VERSION_13,
            cipher_suite: 0x1301,
            verified_chains_der: vec![],
        };
        for (user, plugin) in [
            ("u_sha2", mysql::AuthCachingSha2Password),
            ("u_sm3", mysql::AuthTiDBSM3Password),
        ] {
            let err = up
                .connection_verification(
                    &make_uid(user, "127.0.0.1", plugin),
                    user,
                    "%",
                    b"pw",
                    &salt,
                    None,
                    false,
                    None,
                )
                .unwrap_err();
            assert_eq!(err.code(), errno::ErrAccessDenied as isize);
            assert!(
                up.connection_verification(
                    &make_uid(user, "127.0.0.1", plugin),
                    user,
                    "%",
                    b"pw",
                    &salt,
                    Some(&tls),
                    false,
                    None,
                )
                .is_ok()
            );
            assert!(
                up.connection_verification(
                    &make_uid(user, "localhost", plugin),
                    user,
                    "%",
                    b"pw",
                    &salt,
                    None,
                    true,
                    None,
                )
                .is_ok()
            );
        }

        // Broken global_priv -> 1045
        let err = up
            .connection_verification(
                &make_uid("u_broken_gp", "127.0.0.1", mysql::AuthNativePassword),
                "u_broken_gp",
                "%",
                &[],
                &salt,
                Some(&tls),
                false,
                None,
            )
            .unwrap_err();
        assert_eq!(err.code(), errno::ErrAccessDenied as isize);
    }

    #[test]
    fn x509_bmp_and_t61_string_decoding() {
        use x509_parser::prelude::FromDer as _;

        let bmp_foo = [0x00, b'F', 0x00, b'o', 0x00, b'o'];
        assert_eq!(decode_x509_attr_fallback(30, &bmp_foo), "Foo");
        // BMPString trailing NUL (`00 00`) stripped per Go encoding/asn1.parseBMPString.
        let bmp_nul = [0x00, b'a', 0x00, b'b', 0x00, 0x00];
        assert_eq!(decode_x509_attr_fallback(30, &bmp_nul), "ab");
        // T61String (tag 0x14) decoded as ISO-8859-1 / Latin-1.
        let t61_mueller = [b'M', 0xfc, b'l', b'l', b'e', b'r'];
        assert_eq!(decode_x509_attr_fallback(0x14, &t61_mueller), "Müller");
        let univ_hi = [0, 0, 0, b'H', 0, 0, 0, b'i'];
        assert_eq!(decode_x509_attr_fallback(28, &univ_hi), "Hi");

        // Verify end-to-end DER X509Name -> x509_name_online for CN with BMPString and T61String.
        fn build_cn_der(tag: u8, val: &[u8]) -> Vec<u8> {
            // OID 2.5.4.3 (CN): 06 03 55 04 03
            let oid = [0x06, 0x03, 0x55, 0x04, 0x03];
            let mut atv_body = Vec::new();
            atv_body.extend_from_slice(&oid);
            atv_body.push(tag);
            atv_body.push(val.len() as u8);
            atv_body.extend_from_slice(val);
            // SEQUENCE (ATV)
            let mut atv = vec![0x30, atv_body.len() as u8];
            atv.extend_from_slice(&atv_body);
            // SET (RDN)
            let mut rdn = vec![0x31, atv.len() as u8];
            rdn.extend_from_slice(&atv);
            // SEQUENCE (Name)
            let mut name = vec![0x30, rdn.len() as u8];
            name.extend_from_slice(&rdn);
            name
        }

        let der_bmp = build_cn_der(0x1e, &bmp_nul);
        let (_, name_bmp) = X509Name::from_der(&der_bmp).unwrap();
        assert_eq!(x509_name_online(&name_bmp), "/CN=ab");

        let der_t61 = build_cn_der(0x14, &t61_mueller);
        let (_, name_t61) = X509Name::from_der(&der_t61).unwrap();
        assert_eq!(x509_name_online(&name_t61), "/CN=Müller");
    }

    #[test]
    fn show_grants_and_find_edge_matches_go_semantics() {
        use crate::DynamicPrivRecord;
        use tidb_base::mysql::{
            AllColumnPrivs, AllDBPrivs, AllGlobalPrivs, AllTablePrivs, CreatePriv,
            CreateRoutinePriv, DeletePriv, GrantPriv, InsertPriv, ModeANSIQuotes, ProcessPriv,
            SQLMode, SelectPriv, UpdatePriv,
        };

        let mut mp = MySQLPrivilege::default();
        // 1) User with partial global privileges + db/table/column/role/dynamic grants.
        mp.add_user(UserRecord::new("localhost", "u1", SelectPriv | GrantPriv));
        mp.add_db(DbRecord::new(
            "u1",
            "localhost",
            "db`1",
            CreatePriv | CreateRoutinePriv,
        ));
        mp.add_table_priv(TablesPrivRecord::new(
            "u1",
            "localhost",
            "db`1",
            "t\"1",
            UpdatePriv | GrantPriv,
        ));
        mp.add_column_priv(ColumnsPrivRecord::new(
            "u1",
            "localhost",
            "db`1",
            "t\"1",
            "c2",
            SelectPriv | UpdatePriv,
        ));
        mp.add_column_priv(ColumnsPrivRecord::new(
            "u1",
            "localhost",
            "db`1",
            "t\"1",
            "c1",
            SelectPriv,
        ));
        mp.add_column_priv(ColumnsPrivRecord::new(
            "u1",
            "localhost",
            "db`1",
            "t\"1",
            "c3",
            InsertPriv,
        ));
        // Role graph: r1 -> u1, r_sub -> r1 (transitive), r2 -> u1.
        mp.add_user(UserRecord::new("%", "r1", ProcessPriv));
        mp.add_user(UserRecord::new("%", "r_sub", PrivilegeType(0)));
        mp.add_user(UserRecord::new("localhost", "r2", PrivilegeType(0)));
        mp.add_role_edge("r1", "%", "u1", "localhost");
        mp.add_role_edge("r_sub", "%", "r1", "%");
        mp.add_role_edge("r2", "localhost", "u1", "localhost");
        // Wildcard-host db grant on role `r_sub` ('r_sub'@'192.%' does not match '%', while '%' matches 'localhost').
        mp.add_db(DbRecord::new("r_sub", "%", "role_db", DeletePriv));
        // Dynamic grants: u1 has CONNECTION_ADMIN WITH GRANT OPTION and ROLE_ADMIN;
        // r1 has CONNECTION_ADMIN (without grant option — must NOT clobber u1's grantable=true!)
        // and ROLE_ADMIN WITH GRANT OPTION + SYSTEM_VARIABLES_ADMIN.
        mp.add_dynamic_priv(DynamicPrivRecord::new(
            "u1",
            "localhost",
            "CONNECTION_ADMIN",
            true,
        ));
        mp.add_dynamic_priv(DynamicPrivRecord::new(
            "u1",
            "localhost",
            "ROLE_ADMIN",
            false,
        ));
        mp.add_dynamic_priv(DynamicPrivRecord::new("r1", "%", "CONNECTION_ADMIN", false));
        mp.add_dynamic_priv(DynamicPrivRecord::new("r1", "%", "ROLE_ADMIN", true));
        mp.add_dynamic_priv(DynamicPrivRecord::new(
            "r1",
            "%",
            "SYSTEM_VARIABLES_ADMIN",
            false,
        ));

        // 2) User with ALL PRIVILEGES globally + ALL PRIVILEGES on db/table/column + USAGE db grant option.
        let all_global = AllGlobalPrivs.iter().fold(PrivilegeType(0), |a, p| a | *p);
        let all_db = AllDBPrivs.iter().fold(PrivilegeType(0), |a, p| a | *p);
        let all_tbl = AllTablePrivs.iter().fold(PrivilegeType(0), |a, p| a | *p);
        let all_col = AllColumnPrivs.iter().fold(PrivilegeType(0), |a, p| a | *p);
        mp.add_user(UserRecord::new("%", "u_all", all_global | GrantPriv));
        mp.add_db(DbRecord::new("u_all", "%", "d_all", all_db));
        mp.add_db(DbRecord::new("u_all", "%", "d_usage_go", GrantPriv));
        mp.add_table_priv(TablesPrivRecord::new(
            "u_all", "%", "d_all", "t_all", all_tbl,
        ));
        mp.add_column_priv(ColumnsPrivRecord::new(
            "u_all", "%", "d_all", "t_all", "col_all", all_col,
        ));

        // 3) User absent from `mysql.user` but present in `mysql.db` -> must NOT return 1141!
        mp.add_db(DbRecord::new("u_db_only", "%", "only_db", SelectPriv));

        let handle = Arc::new(Handle::new(mp));
        let up = UserPrivileges::new("root", "%", handle);

        let uid = |u: &str, h: &str| UserIdentity {
            username: u.to_owned(),
            hostname: h.to_owned(),
            ..Default::default()
        };
        let rid = |u: &str, h: &str| RoleIdentity {
            username: u.to_owned(),
            hostname: h.to_owned(),
        };

        // find_edge checks direct edges only (matching Go RoleGraphEdgesTable.Find).
        assert!(up.find_edge(&rid("r1", "%"), &uid("u1", "localhost")));
        assert!(!up.find_edge(&rid("r_sub", "%"), &uid("u1", "localhost")));
        assert!(!up.find_edge(&rid("nosuch", "%"), &uid("u1", "localhost")));

        // Completely non-existent user -> 1141 ErrNonexistingGrant.
        let err = up
            .show_grants(&uid("nobody", "%"), &[], SQLMode(0))
            .unwrap_err();
        assert_eq!(err.code(), crate::ErrNonexistingGrant.code());

        // Username exists in `mysql.user` (`u1`@`localhost`) but queried with wrong host (`u1`@`%`) -> 1141 early return!
        let err = up
            .show_grants(&uid("u1", "%"), &[], SQLMode(0))
            .unwrap_err();
        assert_eq!(err.code(), crate::ErrNonexistingGrant.code());

        // User absent from `mysql.user` (`u_db_only`) -> succeeds with db grant only.
        assert_eq!(
            up.show_grants(&uid("u_db_only", "%"), &[], SQLMode(0))
                .unwrap(),
            vec!["GRANT SELECT ON `only_db`.* TO 'u_db_only'@'%'"]
        );

        // u1 without active roles (default backtick mode).
        assert_eq!(
            up.show_grants(&uid("u1", "localhost"), &[], SQLMode(0))
                .unwrap(),
            vec![
                "GRANT SELECT ON *.* TO 'u1'@'localhost' WITH GRANT OPTION",
                "GRANT CREATE,CREATE ROUTINE ON `db``1`.* TO 'u1'@'localhost'",
                "GRANT UPDATE ON `db``1`.`t\"1` TO 'u1'@'localhost' WITH GRANT OPTION",
                "GRANT SELECT(`c1`, `c2`), INSERT(`c3`), UPDATE(`c2`) ON `db``1`.`t\"1` TO 'u1'@'localhost'",
                "GRANT 'r1'@'%', 'r2'@'localhost' TO 'u1'@'localhost'",
                "GRANT ROLE_ADMIN ON *.* TO 'u1'@'localhost'",
                "GRANT CONNECTION_ADMIN ON *.* TO 'u1'@'localhost' WITH GRANT OPTION",
            ]
        );

        // u1 WITH role r1 (transitive r_sub, dynamic grantable upgrade & non-clobbering, ANSI_QUOTES mode).
        assert_eq!(
            up.show_grants(&uid("u1", "localhost"), &[rid("r1", "%")], ModeANSIQuotes)
                .unwrap(),
            vec![
                "GRANT SELECT,PROCESS ON *.* TO 'u1'@'localhost' WITH GRANT OPTION",
                "GRANT CREATE,CREATE ROUTINE ON \"db`1\".* TO 'u1'@'localhost'",
                "GRANT DELETE ON \"role_db\".* TO 'u1'@'localhost'",
                "GRANT UPDATE ON \"db`1\".\"t\"\"1\" TO 'u1'@'localhost' WITH GRANT OPTION",
                "GRANT SELECT(\"c1\", \"c2\"), INSERT(\"c3\"), UPDATE(\"c2\") ON \"db`1\".\"t\"\"1\" TO 'u1'@'localhost'",
                "GRANT 'r1'@'%', 'r2'@'localhost' TO 'u1'@'localhost'",
                "GRANT SYSTEM_VARIABLES_ADMIN ON *.* TO 'u1'@'localhost'",
                "GRANT CONNECTION_ADMIN,ROLE_ADMIN ON *.* TO 'u1'@'localhost' WITH GRANT OPTION",
            ]
        );

        // u_all: ALL PRIVILEGES compression + GRANT USAGE ON `d_usage_go`.* ... WITH GRANT OPTION.
        let all_grants = up.show_grants(&uid("u_all", "%"), &[], SQLMode(0)).unwrap();
        assert_eq!(
            all_grants[0],
            "GRANT ALL PRIVILEGES ON *.* TO 'u_all'@'%' WITH GRANT OPTION"
        );
        assert!(
            all_grants.contains(&"GRANT ALL PRIVILEGES ON `d_all`.* TO 'u_all'@'%'".to_owned())
        );
        assert!(all_grants.contains(
            &"GRANT USAGE ON `d_usage_go`.* TO 'u_all'@'%' WITH GRANT OPTION".to_owned()
        ));
        assert!(
            all_grants
                .contains(&"GRANT ALL PRIVILEGES ON `d_all`.`t_all` TO 'u_all'@'%'".to_owned())
        );
        assert!(all_grants.contains(
            &"GRANT SELECT(`col_all`), INSERT(`col_all`), UPDATE(`col_all`), REFERENCES(`col_all`) ON `d_all`.`t_all` TO 'u_all'@'%'".to_owned()
        ));
    }

    #[test]
    fn set_role_helpers_and_account_accessors_match_go() {
        let mut mp = MySQLPrivilege::new();
        let valid_native_hash = format!("*{}", "A".repeat(40));
        mp.add_user(
            UserRecord::new("%", "alice", PrivilegeType(0))
                .with_auth_plugin(mysql::AuthNativePassword)
                .with_auth_string(valid_native_hash.clone())
                .with_resource_group("rg_analytics"),
        );
        mp.add_user(
            UserRecord::new("%", "badhash", PrivilegeType(0))
                .with_auth_plugin(mysql::AuthNativePassword)
                .with_auth_string("short"),
        );
        mp.add_user(UserRecord::new("%", "r_a", PrivilegeType(0)));
        mp.add_user(UserRecord::new("%", "r_b", PrivilegeType(0)));
        mp.add_user(UserRecord::new("%", "r_sub", PrivilegeType(0)));
        mp.add_role_edge("r_a", "%", "alice", "%");
        mp.add_role_edge("r_b", "%", "alice", "%");
        mp.add_role_edge("r_sub", "%", "r_a", "%");
        mp.add_default_role("alice", "%", "r_a", "%");
        mp.sort_all();

        let handle = Arc::new(Handle::new(mp));
        let up = UserPrivileges::new("alice", "%", Arc::clone(&handle));

        let rid = |u: &str, h: &str| RoleIdentity {
            username: u.to_owned(),
            hostname: h.to_owned(),
        };

        // get_all_roles returns direct edges only, deterministically sorted.
        assert_eq!(
            up.get_all_roles("alice", "%"),
            vec![rid("r_a", "%"), rid("r_b", "%")]
        );
        assert!(up.get_all_roles("nobody", "%").is_empty());

        // get_default_roles returns configured defaults.
        assert_eq!(up.get_default_roles("alice", "%"), vec![rid("r_a", "%")]);

        // active_roles validates direct edges and leaves active_roles untouched on error.
        let mut active = vec![rid("r_a", "%")];
        assert_eq!(
            up.active_roles(&mut active, vec![rid("r_a", "%"), rid("r_b", "%")]),
            (true, String::new())
        );
        assert_eq!(active, vec![rid("r_a", "%"), rid("r_b", "%")]);

        // Transitive-only role `r_sub` is rejected without clobbering `active`.
        assert_eq!(
            up.active_roles(&mut active, vec![rid("r_sub", "%")]),
            (false, "`r_sub`@`%`".to_owned())
        );
        assert_eq!(active, vec![rid("r_a", "%"), rid("r_b", "%")]);

        // Empty list (`SET ROLE NONE`) succeeds.
        assert_eq!(up.active_roles(&mut active, vec![]), (true, String::new()));
        assert!(active.is_empty());

        // get_auth_plugin & get_encoded_password.
        assert_eq!(
            up.get_auth_plugin("alice", "%").unwrap(),
            mysql::AuthNativePassword
        );
        assert!(up.get_auth_plugin("badhash", "%").is_err());
        assert!(up.get_auth_plugin("nobody", "%").is_err());
        assert_eq!(up.get_encoded_password("alice", "%"), valid_native_hash);
        assert_eq!(up.get_encoded_password("badhash", "%"), "");
        assert_eq!(up.get_encoded_password("nobody", "%"), "");

        // match_user_resource_group_name.
        assert_eq!(
            up.match_user_resource_group_name("rg_analytics"),
            ("alice".to_owned(), true)
        );
        assert_eq!(
            up.match_user_resource_group_name("rg_missing"),
            (String::new(), false)
        );

        // Dynamic privilege registry validation & lifecycle.
        assert!(up.is_dynamic_privilege("role_admin"));
        assert!(!up.is_dynamic_privilege("D041_TEST_CUSTOM_PRIV"));
        assert!(register_dynamic_privilege("").is_err());
        assert!(register_dynamic_privilege(&"X".repeat(33)).is_err());
        register_dynamic_privilege("d041_test_custom_priv").unwrap();
        assert!(up.is_dynamic_privilege("D041_TEST_CUSTOM_PRIV"));
        assert!(register_dynamic_privilege("D041_TEST_CUSTOM_PRIV").is_err());
        assert!(
            get_dynamic_privileges()
                .iter()
                .any(|p| p == "D041_TEST_CUSTOM_PRIV")
        );
        assert!(remove_dynamic_privilege("d041_test_custom_priv"));
        assert!(!remove_dynamic_privilege("d041_test_custom_priv"));
        assert!(!up.is_dynamic_privilege("D041_TEST_CUSTOM_PRIV"));

        // skip_with_grant short-circuits cleanly.
        let mut up_skip = UserPrivileges::new("alice", "%", handle);
        up_skip.skip_with_grant = true;
        assert!(up_skip.get_all_roles("alice", "%").is_empty());
        assert!(up_skip.get_default_roles("alice", "%").is_empty());
        assert_eq!(
            up_skip.get_auth_plugin("nobody", "%").unwrap(),
            mysql::AuthNativePassword
        );
        assert_eq!(up_skip.get_encoded_password("alice", "%"), "");
        let mut keep = vec![rid("r_a", "%")];
        assert_eq!(
            up_skip.active_roles(&mut keep, vec![]),
            (true, String::new())
        );
        assert_eq!(keep, vec![rid("r_a", "%")]);
    }
}
