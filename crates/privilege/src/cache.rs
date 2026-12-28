//! go-file: pkg/privilege/privileges/cache.go
//!
//! Faithful port of Go TiDB v8.5.8 `MySQLPrivilege` in-memory grant cache and verification
//! engine (`RequestVerification`, `RequestDynamicVerification`, `MatchColumns`, role graph
//! traversal, and reloadable `Handle`).

#![allow(non_upper_case_globals)]

use std::cmp::Ordering;
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::net::{IpAddr, Ipv4Addr};
use std::sync::Arc;

use arc_swap::ArcSwap;
use tidb_base::gomap::GoMap;
use tidb_base::gostd::time as gotime;
use tidb_base::mysql::{
    AllColumnPrivs, AllDBPrivs, AllGlobalPrivs, AllPrivilegeLiteral, AllTablePrivs, AlterPriv,
    CreatePriv, CreateViewPriv, DeletePriv, DropPriv, ExecutePriv, GrantPriv, IndexPriv,
    InsertPriv, Priv2SetStr, Priv2Str, PrivilegeType, ProcessPriv, ReferencesPriv, SQLMode,
    SelectPriv, ShowDBPriv, ShowViewPriv, SuperPriv, SystemDB, TriggerPriv, UpdatePriv, UsagePriv,
};
use tidb_base::sem;
use tidb_base::tls::SanType;
use tidb_parser::auth::RoleIdentity;
use tidb_types::datum::{Datum, new_string_datum};
use tidb_types::stringutil::{compile_pattern_binary, do_match_binary, escape as escape_sql_ident};

/// Unicode case-insensitive comparison matching Go `strings.EqualFold` (with ASCII fast path).
// glue: Go strings.EqualFold
#[inline]
fn eq_fold(a: &str, b: &str) -> bool {
    if a.is_ascii() && b.is_ascii() {
        a.eq_ignore_ascii_case(b)
    } else {
        a.to_lowercase() == b.to_lowercase()
    }
}

/// Host specificity rank matching Go `compareHost` (`pkg/privilege/privileges/cache.go`):
/// exact non-empty host < `prefix%` (longer first) < `""` < `"%"`.
// go: compareHost L2 (adds deterministic lexicographical tie-break between equal-length `prefix%` hosts for Rust's strict weak ordering requirement)
fn compare_host(x: &str, y: &str) -> Ordering {
    let rank = |h: &str| -> u8 {
        if h == "%" {
            3
        } else if h.is_empty() {
            2
        } else if h.ends_with('%') {
            1
        } else {
            0
        }
    };
    let rx = rank(x);
    let ry = rank(y);
    if rx != ry {
        return rx.cmp(&ry);
    }
    match rx {
        // Longer wildcard prefix sorts first (e.g. `192.168.199.%` before `192.168.%`),
        // with deterministic lexicographical tie-break for total ordering.
        1 => y.len().cmp(&x.len()).then_with(|| x.cmp(y)),
        _ => x.cmp(y),
    }
}

// go: compareBaseRecord L1
fn compare_base_record(x: &BaseRecord, y: &BaseRecord) -> Ordering {
    compare_host(&x.host, &y.host).then_with(|| x.user.cmp(&y.user))
}

// go: compareUserRecord L1
fn compare_user_record(x: &UserRecord, y: &UserRecord) -> Ordering {
    compare_base_record(&x.base, &y.base)
}

// go: compareGlobalPrivRecord L1
fn compare_global_priv_record(x: &GlobalPrivRecord, y: &GlobalPrivRecord) -> Ordering {
    compare_base_record(&x.base, &y.base)
}

// go: compareDBRecord L1
fn compare_db_record(x: &DbRecord, y: &DbRecord) -> Ordering {
    compare_base_record(&x.base, &y.base).then_with(|| x.db.cmp(&y.db))
}

// go: compareTablesPrivRecord L1
fn compare_tables_priv_record(x: &TablesPrivRecord, y: &TablesPrivRecord) -> Ordering {
    compare_base_record(&x.base, &y.base)
        .then_with(|| x.db.cmp(&y.db))
        .then_with(|| x.table_name.cmp(&y.table_name))
}

// go: compareColumnsPrivRecord L1
fn compare_columns_priv_record(x: &ColumnsPrivRecord, y: &ColumnsPrivRecord) -> Ordering {
    compare_base_record(&x.base, &y.base)
        .then_with(|| x.db.cmp(&y.db))
        .then_with(|| x.table_name.cmp(&y.table_name))
        .then_with(|| x.column_name.cmp(&y.column_name))
}

// go: compareDynamicPrivRecord L1
fn compare_dynamic_priv_record(x: &DynamicPrivRecord, y: &DynamicPrivRecord) -> Ordering {
    compare_base_record(&x.base, &y.base)
}

// go: compareDefaultRoleRecord L1
fn compare_default_role_record(x: &DefaultRoleRecord, y: &DefaultRoleRecord) -> Ordering {
    compare_base_record(&x.base, &y.base)
}

const globalDBVisible: u64 = CreatePriv.0
    | SelectPriv.0
    | InsertPriv.0
    | UpdatePriv.0
    | DeletePriv.0
    | ShowDBPriv.0
    | DropPriv.0
    | AlterPriv.0
    | IndexPriv.0
    | CreateViewPriv.0
    | ShowViewPriv.0
    | GrantPriv.0
    | TriggerPriv.0
    | ReferencesPriv.0
    | ExecutePriv.0;

// go: computePrivMask L1
fn compute_priv_mask(privs: &[PrivilegeType]) -> PrivilegeType {
    let mut mask = 0u64;
    for p in privs {
        mask |= p.0;
    }
    PrivilegeType(mask)
}

// glue: stringutil.Escape UTF-8 wrapper for grant formatting
fn escape_ident(s: &str, sql_mode: SQLMode) -> String {
    String::from_utf8_lossy(&escape_sql_ident(s.as_bytes(), sql_mode)).into_owned()
}

type PrivOnColumns = HashMap<PrivilegeType, HashSet<String>>;

// go: privOnColumnsToString L1
fn priv_on_columns_to_string(p: &PrivOnColumns, sql_mode: SQLMode) -> String {
    let mut buf = String::new();
    let mut idx = 0usize;
    for &priv_ in AllColumnPrivs {
        let Some(v) = p.get(&priv_) else {
            continue;
        };
        if v.is_empty() {
            continue;
        }
        if idx > 0 {
            buf.push_str(", ");
        }
        let priv_str = priv_to_string(priv_, AllColumnPrivs, &Priv2Str);
        buf.push_str(&priv_str);
        buf.push('(');
        let mut columns: Vec<&str> = v.iter().map(String::as_str).collect();
        columns.sort_unstable();
        for (i, col) in columns.iter().enumerate() {
            if i > 0 {
                buf.push_str(", ");
            }
            buf.push_str(&escape_ident(col, sql_mode));
        }
        buf.push(')');
        idx += 1;
    }
    buf
}

// go: collectColumnGrant L1
fn collect_column_grant(
    record: &ColumnsPrivRecord,
    user: &str,
    host: &str,
    column_priv_table: &mut HashMap<String, PrivOnColumns>,
    sql_mode: SQLMode,
) -> bool {
    if record.base.fully_match(user, host) {
        let record_key = format!(
            "{}.{}",
            escape_ident(&record.db, sql_mode),
            escape_ident(&record.table_name, sql_mode)
        );
        for &priv_ in AllColumnPrivs {
            if (priv_.0 & record.column_priv.0) > 0 {
                column_priv_table
                    .entry(record_key.clone())
                    .or_default()
                    .entry(priv_)
                    .or_default()
                    .insert(record.column_name.clone());
            }
        }
        return true;
    }
    false
}

// go: userPrivToString L1
fn user_priv_to_string(privs: PrivilegeType) -> String {
    if PrivilegeType(privs.0 & !GrantPriv.0) == compute_priv_mask(AllGlobalPrivs) {
        return AllPrivilegeLiteral.to_owned();
    }
    priv_to_string(privs, AllGlobalPrivs, &Priv2Str)
}

// go: dbPrivToString L1
fn db_priv_to_string(privs: PrivilegeType) -> String {
    if PrivilegeType(privs.0 & !GrantPriv.0) == compute_priv_mask(AllDBPrivs) {
        return AllPrivilegeLiteral.to_owned();
    }
    priv_to_string(privs, AllDBPrivs, &Priv2SetStr)
}

// go: tablePrivToString L1
fn table_priv_to_string(privs: PrivilegeType) -> String {
    if PrivilegeType(privs.0 & !GrantPriv.0) == compute_priv_mask(AllTablePrivs) {
        return AllPrivilegeLiteral.to_owned();
    }
    priv_to_string(privs, AllTablePrivs, &Priv2Str)
}

/// PrivToString converts the privileges to string.
// go: PrivToString L1
pub fn priv_to_string(
    priv_: PrivilegeType,
    all_privs: &[PrivilegeType],
    all_priv_names: &GoMap<PrivilegeType, &str>,
) -> String {
    let mut pstrs = Vec::with_capacity(20);
    for &p in all_privs {
        if (priv_.0 & p.0) == 0 {
            continue;
        }
        let s = all_priv_names.get(&p).copied().unwrap_or("").to_uppercase();
        pstrs.push(s);
    }
    pstrs.join(",")
}

/// IPv4 network (`<host_ip>/<netmask>`) parsed by [`parse_host_ip_net`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct HostIpNet {
    pub ip: Ipv4Addr,
    pub mask: Ipv4Addr,
}

impl HostIpNet {
    // glue: net.IPNet.Contains for IPv4
    fn contains(&self, candidate: Ipv4Addr) -> bool {
        let ip = u32::from(self.ip);
        let mask = u32::from(self.mask);
        let cand = u32::from(candidate);
        (cand & mask) == (ip & mask)
    }
}

/// Parses MySQL `<ipv4>/<netmask>` host specifications (e.g. `127.0.0.0/255.255.255.0`).
// go: parseHostIPNet L1
fn parse_host_ip_net(s: &str) -> Option<HostIpNet> {
    let (host_str, mask_str) = s.split_once('/')?;
    let host_ip: Ipv4Addr = host_str.parse().ok()?;
    let mask_ip: Ipv4Addr = mask_str.parse().ok()?;
    // Ensure <host_ip> & <netmask> == <host_ip> (MySQL account-names rules).
    if (u32::from(host_ip) & u32::from(mask_ip)) != u32::from(host_ip) {
        return None;
    }
    Some(HostIpNet {
        ip: host_ip,
        mask: mask_ip,
    })
}

/// patternMatch matches `%` and `_` in binary mode, as Go's `stringutil.DoMatchBinary`.
// go: patternMatch L1
fn pattern_match(s: &str, pat_chars: &[u8], pat_types: &[u8]) -> bool {
    do_match_binary(s.as_bytes(), pat_chars, pat_types)
}

/// baseRecord stores `Host` and `User` plus compiled pattern / netmask matchers.
#[derive(Clone, Debug)]
pub struct BaseRecord {
    pub host: String,
    pub user: String,
    pub pat_chars: Vec<u8>,
    pub pat_types: Vec<u8>,
    pub host_ip_net: Option<HostIpNet>,
}

impl BaseRecord {
    /// Builds a `BaseRecord` compiling the host pattern and optional IPv4 netmask.
    // go: baseRecord.assignUserOrHost L2 (constructs BaseRecord with compiled host pattern and parsed IPv4 netmask)
    pub fn new(user: impl Into<String>, host: impl Into<String>) -> Self {
        let user = user.into();
        let host = host.into();
        let (pat_chars, pat_types) = compile_pattern_binary(host.as_bytes(), b'\\');
        let host_ip_net = parse_host_ip_net(&host);
        Self {
            host,
            user,
            pat_chars,
            pat_types,
            host_ip_net,
        }
    }

    // go: baseRecord.hostMatch L1
    pub fn host_match(&self, s: &str) -> bool {
        let Some(net) = self.host_ip_net else {
            if self.host == "localhost"
                && let Ok(ip) = s.parse::<IpAddr>()
                && ip.is_loopback()
            {
                return true;
            }
            return false;
        };
        let Ok(ip) = s.parse::<Ipv4Addr>() else {
            return false;
        };
        net.contains(ip)
    }

    // go: baseRecord.match L2 (also normalizes IPv4-mapped IPv6 `::ffff:a.b.c.d` to IPv4)
    pub fn matches(&self, user: &str, host: &str) -> bool {
        if self.user != user {
            return false;
        }
        let normalized;
        let host = if let Ok(IpAddr::V6(v6)) = host.parse::<IpAddr>()
            && let Some(v4) = v6.to_ipv4_mapped()
        {
            normalized = v4.to_string();
            normalized.as_str()
        } else {
            host
        };
        pattern_match(host, &self.pat_chars, &self.pat_types) || self.host_match(host)
    }

    // go: baseRecord.fullyMatch L1
    pub fn fully_match(&self, user: &str, host: &str) -> bool {
        self.user == user && self.host == host
    }
}

/// Result of evaluating password expiration for a [`UserRecord`] (Go `CheckPasswordExpired`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PasswordExpireStatus {
    /// Password is not expired.
    Active,
    /// Password has expired (Go `ErrMustChangePasswordLogin`, MySQL error `1862`).
    Expired,
    /// Stored `password_lifetime` or cluster `default_password_lifetime` could not be parsed
    /// (fails closed with `1045`).
    InvalidConfig,
}

/// UserRecord represents a row in `mysql.user`.
#[derive(Clone, Debug)]
pub struct UserRecord {
    pub base: BaseRecord,
    pub privileges: PrivilegeType,
    pub auth_string: String,
    pub auth_plugin: String,
    pub account_locked: bool,
    pub password_expired: bool,
    /// `mysql.user.password_last_changed` as a Go `time.Time` in the server's local timezone
    /// (matching Go `decodeUserTableRow` `t.GoTime(time.Local)` for calendar-day `AddDate`),
    /// or `None` for SQL `NULL`, zero timestamp `0000-00-00 00:00:00`, or missing/unparseable value.
    pub password_last_changed: Option<gotime::Time>,
    /// `mysql.user.password_lifetime`: `None` (SQL `NULL`) inherits global
    /// `default_password_lifetime`; `Some(0)` means `PASSWORD EXPIRE NEVER`; `Some(n)` (`n > 0`)
    /// configures per-account expiration after `n` days.
    pub password_lifetime: Option<u16>,
    /// True when `mysql.user.password_lifetime` held an unexpected non-null datum type
    /// (fails closed as [`PasswordExpireStatus::InvalidConfig`]).
    pub password_lifetime_invalid: bool,
    pub has_failed_login_policy: bool,
    /// `mysql.user.User_attributes->>"$.metadata.email"` (used by `tidb_auth_token`).
    pub email: String,
    /// `mysql.user.Token_issuer` (used by `tidb_auth_token`).
    pub auth_token_issuer: String,
    /// `mysql.user.User_attributes->>"$.resource_group"`.
    pub resource_group: String,
    /// `mysql.user.max_user_connections` (`0` = inherit global `@@max_user_connections`).
    pub max_user_connections: i64,
}

impl UserRecord {
    // go: NewUserRecord L1
    pub fn new(
        host: impl Into<String>,
        user: impl Into<String>,
        privileges: PrivilegeType,
    ) -> Self {
        Self {
            base: BaseRecord::new(user, host),
            privileges,
            auth_string: String::new(),
            auth_plugin: "mysql_native_password".to_owned(),
            account_locked: false,
            password_expired: false,
            password_last_changed: None,
            password_lifetime: None,
            password_lifetime_invalid: false,
            has_failed_login_policy: false,
            email: String::new(),
            auth_token_issuer: String::new(),
            resource_group: String::new(),
            max_user_connections: 0,
        }
    }

    /// Sets `mysql.user.authentication_string` (used for password verification on login).
    // glue: builder helper for authentication_string
    pub fn with_auth_string(mut self, auth_string: impl Into<String>) -> Self {
        self.auth_string = auth_string.into();
        self
    }

    /// Sets `mysql.user.plugin` (empty plugin normalizes to `mysql_native_password`, matching Go).
    // glue: builder helper for plugin
    pub fn with_auth_plugin(mut self, plugin: impl Into<String>) -> Self {
        let p = plugin.into();
        self.auth_plugin = if p.is_empty() {
            "mysql_native_password".to_owned()
        } else {
            p
        };
        self
    }

    /// Sets `mysql.user.Account_locked` (roles and locked accounts cannot log in).
    // glue: builder helper for account_locked
    pub fn with_account_locked(mut self, locked: bool) -> Self {
        self.account_locked = locked;
        self
    }

    /// Sets `mysql.user.password_expired` (`Y` = expired).
    // glue: builder helper for password_expired
    pub fn with_password_expired(mut self, expired: bool) -> Self {
        self.password_expired = expired;
        self
    }

    /// Sets `mysql.user.password_last_changed` (`None` = SQL `NULL`/zero/missing).
    // glue: builder helper for password_last_changed
    pub fn with_password_last_changed(mut self, ts: Option<gotime::Time>) -> Self {
        self.password_last_changed = ts;
        self
    }

    /// Sets `mysql.user.password_lifetime` (`None` = SQL `NULL`, `Some(0)` = NEVER, `Some(n)` = days).
    // glue: builder helper for password_lifetime
    pub fn with_password_lifetime(mut self, lifetime: Option<u16>) -> Self {
        self.password_lifetime = lifetime;
        self
    }

    /// Marks `mysql.user.password_lifetime` as unparseable/invalid (fails closed as expired).
    // glue: builder helper for password_lifetime_invalid
    pub fn with_password_lifetime_invalid(mut self, invalid: bool) -> Self {
        self.password_lifetime_invalid = invalid;
        self
    }

    /// Sets whether `mysql.user.User_attributes` configures failed-login locking or auto-lock.
    // glue: builder helper for failed-login policy
    pub fn with_failed_login_policy(mut self, has_policy: bool) -> Self {
        self.has_failed_login_policy = has_policy;
        self
    }

    /// Sets `mysql.user.User_attributes->>"$.metadata.email"` (for `tidb_auth_token`).
    // glue: builder helper for email
    pub fn with_email(mut self, email: impl Into<String>) -> Self {
        self.email = email.into();
        self
    }

    /// Sets `mysql.user.Token_issuer` (for `tidb_auth_token`).
    // glue: builder helper for auth_token_issuer
    pub fn with_auth_token_issuer(mut self, issuer: impl Into<String>) -> Self {
        self.auth_token_issuer = issuer.into();
        self
    }

    /// Sets `mysql.user.User_attributes->>"$.resource_group"`.
    // glue: builder helper for resource_group
    pub fn with_resource_group(mut self, group: impl Into<String>) -> Self {
        self.resource_group = group.into();
        self
    }

    /// Sets `mysql.user.max_user_connections`.
    // glue: builder helper for max_user_connections
    pub fn with_max_user_connections(mut self, max_user_connections: i64) -> Self {
        self.max_user_connections = max_user_connections;
        self
    }
}

/// SSL requirement level stored in `mysql.global_priv` JSON (`ssl_type`), matching Go `SSLType`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[repr(i8)]
pub enum SslType {
    /// `-1`: not explicitly specified (treated identically to `None`).
    NotSpecified = -1,
    /// `0`: no SSL requirement (`REQUIRE NONE`).
    #[default]
    None = 0,
    /// `1`: require TLS without client certificate verification (`REQUIRE SSL`).
    Any = 1,
    /// `2`: require TLS with a verified client certificate (`REQUIRE X509`).
    X509 = 2,
    /// `3`: require TLS plus specified `CIPHER`, `ISSUER`, `SUBJECT`, and/or `SAN`.
    Specified = 3,
}

impl SslType {
    /// Converts the numeric JSON `ssl_type` field into [`SslType`].
    // glue: JSON integer to SslType mapping
    pub fn from_i64(v: i64) -> Option<Self> {
        match v {
            -1 => Some(SslType::NotSpecified),
            0 => Some(SslType::None),
            1 => Some(SslType::Any),
            2 => Some(SslType::X509),
            3 => Some(SslType::Specified),
            _ => None,
        }
    }
}

/// Structured TLS / X509 / SAN requirement decoded from `mysql.global_priv.Priv`
/// (Go `GlobalPrivValue`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct GlobalPrivValue {
    pub ssl_type: SslType,
    pub ssl_cipher: String,
    pub x509_issuer: String,
    pub x509_subject: String,
    pub san: String,
    pub sans: BTreeMap<SanType, Vec<String>>,
}

impl GlobalPrivValue {
    /// Returns whether this value enforces any SSL/TLS requirement (`Any`, `X509`, or `Specified`).
    // glue: compatibility predicate for require_ssl
    pub fn requires_ssl(&self) -> bool {
        matches!(
            self.ssl_type,
            SslType::Any | SslType::X509 | SslType::Specified
        ) || !self.ssl_cipher.is_empty()
            || !self.x509_issuer.is_empty()
            || !self.x509_subject.is_empty()
            || !self.san.is_empty()
    }

    /// Formats the `REQUIRE ...` clause for `SHOW CREATE USER` (`pkg/privilege/privileges/cache.go:183-213`).
    // go: GlobalPrivValue.RequireStr L1
    pub fn require_str(&self) -> String {
        match self.ssl_type {
            SslType::Any => "SSL".to_owned(),
            SslType::X509 => "X509".to_owned(),
            SslType::Specified => {
                let mut parts: Vec<String> = Vec::new();
                if !self.ssl_cipher.is_empty() {
                    parts.push("CIPHER".to_owned());
                    parts.push(format!("'{}'", self.ssl_cipher));
                }
                if !self.x509_issuer.is_empty() {
                    parts.push("ISSUER".to_owned());
                    parts.push(format!("'{}'", self.x509_issuer));
                }
                if !self.x509_subject.is_empty() {
                    parts.push("SUBJECT".to_owned());
                    parts.push(format!("'{}'", self.x509_subject));
                }
                if !self.san.is_empty() {
                    parts.push("SAN".to_owned());
                    parts.push(format!("'{}'", self.san));
                }
                if parts.is_empty() {
                    "NONE".to_owned()
                } else {
                    parts.join(" ")
                }
            }
            SslType::NotSpecified | SslType::None => "NONE".to_owned(),
        }
    }
}

/// Unicode simple case-folding match against an ASCII lowercase target, matching Go
/// `encoding/json`'s `strings.EqualFold` field-name matching (including Latin long s `ſ` -> `s`
/// and Kelvin sign `K` -> `k`).
// glue: Go strings.EqualFold against ASCII lowercase JSON struct tags
fn go_equal_fold_ascii(key: &str, ascii_lower_target: &str) -> bool {
    let mut key_chars = key.chars();
    let mut target_bytes = ascii_lower_target.bytes();
    loop {
        match (key_chars.next(), target_bytes.next()) {
            (None, None) => return true,
            (Some(c), Some(t)) => {
                let folded = match c {
                    '\u{017F}' => 's',
                    '\u{212A}' => 'k',
                    other => other.to_ascii_lowercase(),
                };
                if folded != char::from(t) {
                    return false;
                }
            }
            _ => return false,
        }
    }
}

/// Streaming `serde::Deserialize` target for `mysql.global_priv.Priv` matching Go's
/// `encoding/json.Unmarshal` semantics on `privileges.GlobalPrivValue`.
struct RawGlobalPrivJson {
    ssl_type: SslType,
    ssl_cipher: String,
    x509_issuer: String,
    x509_subject: String,
    san: String,
}

impl Default for RawGlobalPrivJson {
    // glue: Rust Default impl for mysql.global_priv.Priv JSON decoder
    fn default() -> Self {
        Self {
            ssl_type: SslType::None,
            ssl_cipher: String::new(),
            x509_issuer: String::new(),
            x509_subject: String::new(),
            san: String::new(),
        }
    }
}

impl<'de> serde::Deserialize<'de> for RawGlobalPrivJson {
    // glue: serde Deserialize impl matching Go json.Unmarshal for mysql.global_priv.Priv
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        struct GlobalPrivVisitor;

        impl<'de> serde::de::Visitor<'de> for GlobalPrivVisitor {
            type Value = RawGlobalPrivJson;

            // glue: serde Visitor::expecting for RawGlobalPrivJson
            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("a JSON object or null for mysql.global_priv.Priv")
            }

            // glue: serde Visitor::visit_unit for JSON null in mysql.global_priv.Priv
            fn visit_unit<E>(self) -> std::result::Result<Self::Value, E>
            where
                E: serde::de::Error,
            {
                Ok(RawGlobalPrivJson::default())
            }

            // glue: serde Visitor::visit_map for case-insensitive mysql.global_priv.Priv keys
            fn visit_map<A>(self, mut map: A) -> std::result::Result<Self::Value, A::Error>
            where
                A: serde::de::MapAccess<'de>,
            {
                let mut out = RawGlobalPrivJson::default();
                while let Some(key) = map.next_key::<String>()? {
                    if go_equal_fold_ascii(&key, "ssl_type") {
                        if let Some(n) = map.next_value::<Option<i64>>()? {
                            out.ssl_type = SslType::from_i64(n).ok_or_else(|| {
                                serde::de::Error::custom(format!("invalid ssl_type {n}"))
                            })?;
                        }
                    } else if go_equal_fold_ascii(&key, "ssl_cipher") {
                        if let Some(s) = map.next_value::<Option<String>>()? {
                            out.ssl_cipher = s;
                        }
                    } else if go_equal_fold_ascii(&key, "x509_issuer") {
                        if let Some(s) = map.next_value::<Option<String>>()? {
                            out.x509_issuer = s;
                        }
                    } else if go_equal_fold_ascii(&key, "x509_subject") {
                        if let Some(s) = map.next_value::<Option<String>>()? {
                            out.x509_subject = s;
                        }
                    } else if go_equal_fold_ascii(&key, "san") {
                        if let Some(s) = map.next_value::<Option<String>>()? {
                            out.san = s;
                        }
                    } else {
                        let _ = map.next_value::<serde::de::IgnoredAny>()?;
                    }
                }
                Ok(out)
            }
        }

        deserializer.deserialize_any(GlobalPrivVisitor)
    }
}

/// Decodes `mysql.global_priv.Priv` JSON into [`GlobalPrivValue`] matching Go's
/// `encoding/json.Unmarshal` semantics (without SAN validation).
// glue: Go json.Unmarshal semantics for mysql.global_priv.Priv
pub fn parse_global_priv_value_json(priv_data: &str) -> Result<GlobalPrivValue, String> {
    let raw = serde_json::from_str::<RawGlobalPrivJson>(priv_data).map_err(|e| e.to_string())?;
    Ok(GlobalPrivValue {
        ssl_type: raw.ssl_type,
        ssl_cipher: raw.ssl_cipher,
        x509_issuer: raw.x509_issuer,
        x509_subject: raw.x509_subject,
        san: raw.san,
        sans: BTreeMap::new(),
    })
}

/// GlobalPrivRecord represents a row in `mysql.global_priv` (TLS/SSL/X509/SAN requirements).
#[derive(Clone, Debug)]
pub struct GlobalPrivRecord {
    pub base: BaseRecord,
    pub priv_: GlobalPrivValue,
    /// Summary flag (`true` if any SSL/X509/SAN
    /// requirement is configured or the record is broken).
    pub require_ssl: bool,
    pub broken: bool,
}

impl GlobalPrivRecord {
    /// Constructor for callers that only specify `require_ssl` and `broken`.
    // glue: constructor
    pub fn new(
        user: impl Into<String>,
        host: impl Into<String>,
        require_ssl: bool,
        broken: bool,
    ) -> Self {
        let ssl_type = if require_ssl {
            SslType::Any
        } else {
            SslType::None
        };
        Self {
            base: BaseRecord::new(user, host),
            priv_: GlobalPrivValue {
                ssl_type,
                ..GlobalPrivValue::default()
            },
            require_ssl,
            broken,
        }
    }

    /// Full constructor storing the parsed [`GlobalPrivValue`] (SSL/X509/CIPHER/ISSUER/SUBJECT/SAN).
    // glue: full GlobalPrivValue constructor
    pub fn with_priv(
        user: impl Into<String>,
        host: impl Into<String>,
        priv_: GlobalPrivValue,
        broken: bool,
    ) -> Self {
        let require_ssl = broken || priv_.requires_ssl();
        Self {
            base: BaseRecord::new(user, host),
            priv_,
            require_ssl,
            broken,
        }
    }
}

/// DbRecord represents a row in `mysql.db`.
#[derive(Clone, Debug)]
pub struct DbRecord {
    pub base: BaseRecord,
    pub db: String,
    pub privileges: PrivilegeType,
    pub db_pat_chars: Vec<u8>,
    pub db_pat_types: Vec<u8>,
}

impl DbRecord {
    // glue: constructor compiling upper-case DB pattern as decodeDBTableRow
    pub fn new(
        user: impl Into<String>,
        host: impl Into<String>,
        db: impl Into<String>,
        privileges: PrivilegeType,
    ) -> Self {
        let db = db.into();
        let upper = db.to_uppercase();
        let (db_pat_chars, db_pat_types) = compile_pattern_binary(upper.as_bytes(), b'\\');
        Self {
            base: BaseRecord::new(user, host),
            db,
            privileges,
            db_pat_chars,
            db_pat_types,
        }
    }

    // go: dbRecord.match L1
    pub fn matches(&self, user: &str, host: &str, db: &str) -> bool {
        self.base.matches(user, host)
            && pattern_match(&db.to_uppercase(), &self.db_pat_chars, &self.db_pat_types)
    }
}

/// TablesPrivRecord represents a row in `mysql.tables_priv`.
#[derive(Clone, Debug)]
pub struct TablesPrivRecord {
    pub base: BaseRecord,
    pub db: String,
    pub table_name: String,
    pub table_priv: PrivilegeType,
    pub column_priv: PrivilegeType,
}

impl TablesPrivRecord {
    // glue: constructor
    pub fn new(
        user: impl Into<String>,
        host: impl Into<String>,
        db: impl Into<String>,
        table_name: impl Into<String>,
        table_priv: PrivilegeType,
    ) -> Self {
        Self {
            base: BaseRecord::new(user, host),
            db: db.into(),
            table_name: table_name.into(),
            table_priv,
            column_priv: PrivilegeType(0),
        }
    }

    /// Sets `mysql.tables_priv.Column_priv` (checked by `db_is_visible`).
    // glue: builder helper for column_priv
    pub fn with_column_priv(mut self, column_priv: PrivilegeType) -> Self {
        self.column_priv = column_priv;
        self
    }

    // go: tablesPrivRecord.match L1
    pub fn matches(&self, user: &str, host: &str, db: &str, table: &str) -> bool {
        self.base.matches(user, host) && eq_fold(&self.db, db) && eq_fold(&self.table_name, table)
    }
}

/// ColumnsPrivRecord represents a row in `mysql.columns_priv`.
#[derive(Clone, Debug)]
pub struct ColumnsPrivRecord {
    pub base: BaseRecord,
    pub db: String,
    pub table_name: String,
    pub column_name: String,
    pub column_priv: PrivilegeType,
}

impl ColumnsPrivRecord {
    // glue: constructor
    pub fn new(
        user: impl Into<String>,
        host: impl Into<String>,
        db: impl Into<String>,
        table_name: impl Into<String>,
        column_name: impl Into<String>,
        column_priv: PrivilegeType,
    ) -> Self {
        Self {
            base: BaseRecord::new(user, host),
            db: db.into(),
            table_name: table_name.into(),
            column_name: column_name.into(),
            column_priv,
        }
    }

    /// `SELECT COUNT(*) ...` and table-read access checks (`column = "*"`, R29) require a
    /// column-level `SELECT` privilege on any column of the table. Keeping the
    /// `col == "*" && (self.column_priv & SelectPriv > 0)` predicate inside per-record matching
    /// ensures a user with both `UPDATE(a)` and `SELECT(b)` still matches `SELECT(b)` when
    /// `MatchColumns` scans the user's column records (specs/D04.1-privilege/spec.md §5.2 item 1).
    // go: columnsPrivRecord.match L1
    pub fn matches(&self, user: &str, host: &str, db: &str, table: &str, col: &str) -> bool {
        self.base.matches(user, host)
            && eq_fold(&self.db, db)
            && eq_fold(&self.table_name, table)
            && (eq_fold(&self.column_name, col)
                || (col == "*" && (self.column_priv.0 & SelectPriv.0) > 0))
    }
}

/// DynamicPrivRecord represents a row in `mysql.global_grants`.
#[derive(Clone, Debug)]
pub struct DynamicPrivRecord {
    pub base: BaseRecord,
    pub privilege_name: String,
    pub grant_option: bool,
}

impl DynamicPrivRecord {
    // glue: constructor
    pub fn new(
        user: impl Into<String>,
        host: impl Into<String>,
        privilege_name: impl Into<String>,
        grant_option: bool,
    ) -> Self {
        Self {
            base: BaseRecord::new(user, host),
            privilege_name: privilege_name.into().to_uppercase(),
            grant_option,
        }
    }
}

/// DefaultRoleRecord represents a row in `mysql.default_roles`.
#[derive(Clone, Debug)]
pub struct DefaultRoleRecord {
    pub base: BaseRecord,
    pub default_role_user: String,
    pub default_role_host: String,
}

/// Canonical map key for a role `(username, hostname)` (Go uses `auth.RoleIdentity` by value).
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
struct RoleKey {
    username: String,
    hostname: String,
}

impl From<&RoleIdentity> for RoleKey {
    // glue: role key conversion
    fn from(r: &RoleIdentity) -> Self {
        Self {
            username: r.username.clone(),
            hostname: r.hostname.clone(),
        }
    }
}

/// roleGraphEdgesTable caches outgoing role grants for a user/role.
#[derive(Clone, Debug, Default)]
struct RoleGraphEdgesTable {
    role_list: BTreeMap<RoleKey, RoleIdentity>,
}

impl RoleGraphEdgesTable {
    // go: roleGraphEdgesTable.Find L1
    fn find(&self, user: &str, host: &str) -> bool {
        let mut key = RoleKey {
            username: user.to_owned(),
            hostname: host.to_owned(),
        };
        if self.role_list.contains_key(&key) {
            return true;
        }
        if key.hostname.is_empty() {
            key.hostname = "%".to_owned();
            return self.role_list.contains_key(&key);
        }
        false
    }
}

/// MySQLPrivilege is the in-memory cache of MySQL grant tables.
#[derive(Clone, Debug)]
pub struct MySQLPrivilege {
    user: HashMap<String, Vec<UserRecord>>,
    global_priv: HashMap<String, Vec<GlobalPrivRecord>>,
    db: HashMap<String, Vec<DbRecord>>,
    tables_priv: HashMap<String, Vec<TablesPrivRecord>>,
    columns_priv: HashMap<String, Vec<ColumnsPrivRecord>>,
    dynamic_priv: HashMap<String, Vec<DynamicPrivRecord>>,
    default_roles: HashMap<String, Vec<DefaultRoleRecord>>,
    role_graph: HashMap<RoleKey, RoleGraphEdgesTable>,
    /// Cluster `@@global.default_password_lifetime` loaded from `mysql.global_variables`.
    /// `Some(0)` disables default expiration, `Some(n)` expires after `n` days, and `None`
    /// indicates an unparseable value (fails closed for accounts inheriting the default).
    default_password_lifetime: Option<u64>,
}

impl Default for MySQLPrivilege {
    // glue: Default constructor
    fn default() -> Self {
        Self {
            user: HashMap::new(),
            global_priv: HashMap::new(),
            db: HashMap::new(),
            tables_priv: HashMap::new(),
            columns_priv: HashMap::new(),
            dynamic_priv: HashMap::new(),
            default_roles: HashMap::new(),
            role_graph: HashMap::new(),
            default_password_lifetime: Some(0),
        }
    }
}

impl MySQLPrivilege {
    /// Creates an empty privilege cache.
    // go: newMySQLPrivilege L1
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets the cluster `default_password_lifetime` (days; `0` disables default expiration).
    // glue: global variable helper
    pub fn set_default_password_lifetime(&mut self, days: u64) {
        self.default_password_lifetime = Some(days);
    }

    /// Marks cluster `default_password_lifetime` as unparseable/invalid (fails closed for
    /// accounts whose `password_lifetime` is `NULL`).
    // glue: global variable helper
    pub fn set_default_password_lifetime_invalid(&mut self) {
        self.default_password_lifetime = None;
    }

    /// Sets the cluster `default_password_lifetime` directly (`None` = invalid/fail-closed).
    // glue: global variable helper
    pub fn set_default_password_lifetime_opt(&mut self, days: Option<u64>) {
        self.default_password_lifetime = days;
    }

    /// Returns the cluster `default_password_lifetime` (`Some(0)` = never expires by default,
    /// `Some(n)` = expires after `n` days, `None` = unparseable/fail-closed).
    // glue: global variable helper
    pub fn default_password_lifetime(&self) -> Option<u64> {
        self.default_password_lifetime
    }

    /// Evaluates password expiration for `rec` at instant `now`, matching Go TiDB v8.5.8
    /// `pkg/privilege/privileges/privileges.go` (`CheckPasswordExpired`):
    /// - `password_expired = 'Y'` -> [`PasswordExpireStatus::Expired`].
    /// - Unparseable `password_lifetime` -> [`PasswordExpireStatus::InvalidConfig`].
    /// - `password_lifetime == Some(0)` (`PASSWORD EXPIRE NEVER`) -> [`PasswordExpireStatus::Active`],
    ///   overriding `@@global.default_password_lifetime`.
    /// - `password_lifetime == None` inherits `@@global.default_password_lifetime` (`None` ->
    ///   [`PasswordExpireStatus::InvalidConfig`], `Some(0)` -> [`PasswordExpireStatus::Active`]).
    /// - Effective lifetime `days > 0`: expired iff `password_last_changed` is missing/NULL/zero
    ///   or `password_last_changed.add_date(0, 0, days).before(now)` (strict `<` in
    ///   `password_last_changed`'s timezone, preserving Go's calendar-day & DST behavior).
    // go: pkg/privilege/privileges/privileges.go UserPrivileges.CheckPasswordExpired L2 (takes explicit `now` for deterministic tests; sandbox mode omitted on read-only node)
    pub fn check_password_expired_at(
        &self,
        rec: &UserRecord,
        now: &gotime::Time,
    ) -> PasswordExpireStatus {
        if rec.password_expired {
            return PasswordExpireStatus::Expired;
        }
        if rec.password_lifetime_invalid {
            return PasswordExpireStatus::InvalidConfig;
        }
        let effective_days = match rec.password_lifetime {
            Some(0) => return PasswordExpireStatus::Active,
            Some(days) => i64::from(days),
            None => match self.default_password_lifetime {
                None => return PasswordExpireStatus::InvalidConfig,
                Some(0) => return PasswordExpireStatus::Active,
                Some(days) => i64::try_from(days).unwrap_or(i64::MAX),
            },
        };
        let Some(last_changed) = &rec.password_last_changed else {
            return PasswordExpireStatus::Expired;
        };
        if last_changed.add_date(0, 0, effective_days).before(now) {
            PasswordExpireStatus::Expired
        } else {
            PasswordExpireStatus::Active
        }
    }

    /// Convenience wrapper returning `true` when [`Self::check_password_expired_at`] is not
    /// [`PasswordExpireStatus::Active`].
    // glue: boolean convenience helper over check_password_expired_at
    pub fn is_password_expired_at(&self, rec: &UserRecord, now: &gotime::Time) -> bool {
        !matches!(
            self.check_password_expired_at(rec, now),
            PasswordExpireStatus::Active
        )
    }

    /// Appends a `mysql.user` record without sorting; caller must invoke [`Self::sort_all`].
    // glue: bulk-load helper
    pub fn push_user(&mut self, record: UserRecord) {
        self.user
            .entry(record.base.user.clone())
            .or_default()
            .push(record);
    }

    /// Registers a `mysql.user` record and maintains Go's host-specificity sort order.
    // glue: builder helper for tests and loaders
    pub fn add_user(&mut self, record: UserRecord) {
        let recs = self.user.entry(record.base.user.clone()).or_default();
        recs.push(record);
        recs.sort_by(compare_user_record);
    }

    /// Appends a `mysql.db` record without sorting; caller must invoke [`Self::sort_all`].
    // glue: bulk-load helper
    pub fn push_db(&mut self, record: DbRecord) {
        self.db
            .entry(record.base.user.clone())
            .or_default()
            .push(record);
    }

    /// Registers a `mysql.db` record and maintains Go's host-specificity sort order.
    // glue: builder helper for tests and loaders
    pub fn add_db(&mut self, record: DbRecord) {
        let recs = self.db.entry(record.base.user.clone()).or_default();
        recs.push(record);
        recs.sort_by(compare_db_record);
    }

    /// Appends a `mysql.tables_priv` record without sorting; caller must invoke [`Self::sort_all`].
    // glue: bulk-load helper
    pub fn push_table_priv(&mut self, record: TablesPrivRecord) {
        self.tables_priv
            .entry(record.base.user.clone())
            .or_default()
            .push(record);
    }

    /// Registers a `mysql.tables_priv` record and maintains Go's host-specificity sort order.
    // glue: builder helper for tests and loaders
    pub fn add_table_priv(&mut self, record: TablesPrivRecord) {
        let recs = self
            .tables_priv
            .entry(record.base.user.clone())
            .or_default();
        recs.push(record);
        recs.sort_by(compare_tables_priv_record);
    }

    /// Appends a `mysql.columns_priv` record without sorting; caller must invoke [`Self::sort_all`].
    // glue: bulk-load helper
    pub fn push_column_priv(&mut self, record: ColumnsPrivRecord) {
        self.columns_priv
            .entry(record.base.user.clone())
            .or_default()
            .push(record);
    }

    /// Registers a `mysql.columns_priv` record and maintains Go's host-specificity sort order.
    // glue: builder helper for tests and loaders
    pub fn add_column_priv(&mut self, record: ColumnsPrivRecord) {
        let recs = self
            .columns_priv
            .entry(record.base.user.clone())
            .or_default();
        recs.push(record);
        recs.sort_by(compare_columns_priv_record);
    }

    /// Appends a `mysql.global_grants` record without sorting; caller must invoke [`Self::sort_all`].
    // glue: bulk-load helper
    pub fn push_dynamic_priv(&mut self, record: DynamicPrivRecord) {
        self.dynamic_priv
            .entry(record.base.user.clone())
            .or_default()
            .push(record);
    }

    /// Registers a `mysql.global_grants` dynamic privilege record and maintains Go's sort order.
    // glue: builder helper for tests and loaders
    pub fn add_dynamic_priv(&mut self, record: DynamicPrivRecord) {
        let recs = self
            .dynamic_priv
            .entry(record.base.user.clone())
            .or_default();
        recs.push(record);
        recs.sort_by(compare_dynamic_priv_record);
    }

    /// Appends a `mysql.default_roles` record without sorting; caller must invoke [`Self::sort_all`].
    // glue: bulk-load helper
    pub fn push_default_role(
        &mut self,
        user: impl Into<String>,
        host: impl Into<String>,
        role_user: impl Into<String>,
        role_host: impl Into<String>,
    ) {
        let rec = DefaultRoleRecord {
            base: BaseRecord::new(user, host),
            default_role_user: role_user.into(),
            default_role_host: role_host.into(),
        };
        self.default_roles
            .entry(rec.base.user.clone())
            .or_default()
            .push(rec);
    }

    /// Registers a `mysql.default_roles` record and maintains Go's sort order.
    // glue: builder helper for tests and loaders
    pub fn add_default_role(
        &mut self,
        user: impl Into<String>,
        host: impl Into<String>,
        role_user: impl Into<String>,
        role_host: impl Into<String>,
    ) {
        let rec = DefaultRoleRecord {
            base: BaseRecord::new(user, host),
            default_role_user: role_user.into(),
            default_role_host: role_host.into(),
        };
        let recs = self.default_roles.entry(rec.base.user.clone()).or_default();
        recs.push(rec);
        recs.sort_by(compare_default_role_record);
    }

    /// Appends a `mysql.global_priv` record without sorting; caller must invoke [`Self::sort_all`].
    // glue: bulk-load helper
    pub fn push_global_priv(&mut self, record: GlobalPrivRecord) {
        self.global_priv
            .entry(record.base.user.clone())
            .or_default()
            .push(record);
    }

    /// Registers a `mysql.global_priv` record and maintains Go's host-specificity sort order.
    // glue: builder helper for tests and loaders
    pub fn add_global_priv(&mut self, record: GlobalPrivRecord) {
        let recs = self
            .global_priv
            .entry(record.base.user.clone())
            .or_default();
        recs.push(record);
        recs.sort_by(compare_global_priv_record);
    }

    /// Sorts every privilege bucket using Go's host-specificity order (`SortUserTable`,
    /// `LoadDBTable`, `LoadTablesPrivTable`, `LoadColumnsPrivTable`, `LoadGlobalGrantsTable`).
    // go: MySQLPrivilege.SortUserTable L1
    pub fn sort_all(&mut self) {
        for recs in self.user.values_mut() {
            recs.sort_by(compare_user_record);
        }
        for recs in self.global_priv.values_mut() {
            recs.sort_by(compare_global_priv_record);
        }
        for recs in self.db.values_mut() {
            recs.sort_by(compare_db_record);
        }
        for recs in self.tables_priv.values_mut() {
            recs.sort_by(compare_tables_priv_record);
        }
        for recs in self.columns_priv.values_mut() {
            recs.sort_by(compare_columns_priv_record);
        }
        for recs in self.dynamic_priv.values_mut() {
            recs.sort_by(compare_dynamic_priv_record);
        }
        for recs in self.default_roles.values_mut() {
            recs.sort_by(compare_default_role_record);
        }
    }

    /// Registers a `mysql.role_edges` grant: `from_role` is granted to `(to_user, to_host)`.
    // glue: builder helper for role graph
    pub fn add_role_edge(
        &mut self,
        from_user: impl Into<String>,
        from_host: impl Into<String>,
        to_user: impl Into<String>,
        to_host: impl Into<String>,
    ) {
        let to_key = RoleKey {
            username: to_user.into(),
            hostname: to_host.into(),
        };
        let from_role = RoleIdentity {
            username: from_user.into(),
            hostname: from_host.into(),
        };
        self.role_graph
            .entry(to_key)
            .or_default()
            .role_list
            .insert(RoleKey::from(&from_role), from_role);
    }

    /// Removes all `tables_priv` / `columns_priv` / `db` / global privileges for `user`.
    // glue: test helper to simulate REVOKE in live Handle updates
    #[cfg(test)]
    pub fn revoke_user_all_privs(&mut self, user: &str) {
        if let Some(recs) = self.user.get_mut(user) {
            for r in recs {
                r.privileges = PrivilegeType(0);
            }
        }
        self.db.remove(user);
        self.tables_priv.remove(user);
        self.columns_priv.remove(user);
        self.dynamic_priv.remove(user);
    }

    // go: MySQLPrivilege.matchUser L1
    pub fn match_user(&self, user: &str, host: &str) -> Option<&UserRecord> {
        self.user
            .get(user)?
            .iter()
            .find(|r| r.base.matches(user, host))
    }

    /// Matches `(user, host)` against `mysql.user` records using Go's host-specificity order.
    // go: MySQLPrivilege.matchIdentity L2 (reverse-DNS net.LookupAddr omitted per D04.1 §6.2 #8)
    pub fn match_identity(
        &self,
        user: &str,
        host: &str,
        _skip_name_resolve: bool,
    ) -> Option<&UserRecord> {
        // log-skip: pkg/privilege/privileges/cache.go:1463 reverse-DNS net.LookupAddr omitted per D04.1 §6.2 #8
        self.match_user(user, host)
    }

    /// Looks up the exact `(user, host)` entry in `mysql.user` (used after `match_identity`).
    // go: MySQLPrivilege.connectionVerification L1
    pub fn connection_verification(&self, user: &str, host: &str) -> Option<&UserRecord> {
        self.user.get(user)?.iter().find(|r| r.base.host == host)
    }

    // go: MySQLPrivilege.matchGlobalPriv L1
    pub fn match_global_priv(&self, user: &str, host: &str) -> Option<&GlobalPrivRecord> {
        self.global_priv
            .get(user)?
            .iter()
            .find(|r| r.base.matches(user, host))
    }

    // go: MySQLPrivilege.matchDB L1
    pub fn match_db(&self, user: &str, host: &str, db: &str) -> Option<&DbRecord> {
        self.db
            .get(user)?
            .iter()
            .find(|r| r.matches(user, host, db))
    }

    // go: MySQLPrivilege.matchTables L1
    pub fn match_tables(
        &self,
        user: &str,
        host: &str,
        db: &str,
        table: &str,
    ) -> Option<&TablesPrivRecord> {
        self.tables_priv
            .get(user)?
            .iter()
            .find(|r| r.matches(user, host, db, table))
    }

    // go: MySQLPrivilege.MatchColumns L1
    pub fn match_columns(
        &self,
        user: &str,
        host: &str,
        db: &str,
        table: &str,
        column: &str,
    ) -> Option<&ColumnsPrivRecord> {
        self.columns_priv
            .get(user)?
            .iter()
            .find(|r| r.matches(user, host, db, table, column))
    }

    // go: MySQLPrivilege.FindRole L1
    pub fn find_role(&self, user: &str, host: &str, role: &RoleIdentity) -> bool {
        let Some(rec) = self.match_user(user, host) else {
            return false;
        };
        if self.match_user(&role.username, &role.hostname).is_none() {
            return false;
        }
        let key = RoleKey {
            username: rec.base.user.clone(),
            hostname: rec.base.host.clone(),
        };
        self.role_graph
            .get(&key)
            .is_some_and(|edges| edges.find(&role.username, &role.hostname))
    }

    // go: MySQLPrivilege.FindAllRole L1 [M-MAPORDER]
    pub fn find_all_role(&self, active_roles: &[RoleIdentity]) -> Vec<RoleIdentity> {
        let mut queue: VecDeque<RoleIdentity> = active_roles.iter().cloned().collect();
        let mut visited: HashSet<RoleKey> = HashSet::new();
        let mut ret: Vec<RoleIdentity> = Vec::new();
        while let Some(role) = queue.pop_front() {
            let key = RoleKey::from(&role);
            if visited.insert(key.clone()) {
                if let Some(edges) = self.role_graph.get(&key) {
                    for (next_key, next_role) in &edges.role_list {
                        if !visited.contains(next_key) {
                            queue.push_back(next_role.clone());
                        }
                    }
                }
                ret.push(role);
            }
        }
        ret
    }

    // go: MySQLPrivilege.FindAllUserEffectiveRoles L1
    pub fn find_all_user_effective_roles(
        &self,
        user: &str,
        host: &str,
        active_roles: &[RoleIdentity],
    ) -> Vec<RoleIdentity> {
        let mut granted = Vec::with_capacity(active_roles.len());
        for role in active_roles {
            if self.find_role(user, host, role) {
                granted.push(role.clone());
            }
        }
        self.find_all_role(&granted)
    }

    // go: MySQLPrivilege.getDefaultRoles L1
    pub fn get_default_roles(&self, user: &str, host: &str) -> Vec<RoleIdentity> {
        let Some(records) = self.default_roles.get(user) else {
            return Vec::new();
        };
        let mut ret = Vec::new();
        for rec in records {
            if rec.base.matches(user, host) {
                ret.push(RoleIdentity {
                    username: rec.default_role_user.clone(),
                    hostname: rec.default_role_host.clone(),
                });
            }
        }
        ret
    }

    // go: MySQLPrivilege.getAllRoles L1 [M-MAPORDER]
    pub fn get_all_roles(&self, user: &str, host: &str) -> Vec<RoleIdentity> {
        let key = RoleKey {
            username: user.to_owned(),
            hostname: host.to_owned(),
        };
        let Some(edge_table) = self.role_graph.get(&key) else {
            return Vec::new();
        };
        let mut ret: Vec<RoleIdentity> = edge_table.role_list.values().cloned().collect();
        ret.sort_by(|a, b| {
            a.username
                .cmp(&b.username)
                .then_with(|| a.hostname.cmp(&b.hostname))
        });
        ret
    }

    /// Scans cached `mysql.user` records for any account assigned `resource_group_name`.
    // glue: helper for UserPrivileges::match_user_resource_group_name over cached UserRecord
    pub fn match_user_resource_group_name(&self, resource_group_name: &str) -> Option<String> {
        let mut users: Vec<&String> = self.user.keys().collect();
        users.sort();
        for u in users {
            if let Some(recs) = self.user.get(u)
                && recs.iter().any(|r| {
                    !r.resource_group.is_empty() && r.resource_group == resource_group_name
                })
            {
                return Some(u.clone());
            }
        }
        None
    }

    // go: MySQLPrivilege.HasExplicitlyGrantedDynamicPrivilege L1
    pub fn has_explicitly_granted_dynamic_privilege(
        &self,
        active_roles: &[RoleIdentity],
        user: &str,
        host: &str,
        priv_name: &str,
        with_grant: bool,
    ) -> bool {
        let priv_name = priv_name.to_uppercase();
        let mut role_list = self.find_all_user_effective_roles(user, host, active_roles);
        role_list.push(RoleIdentity {
            username: user.to_owned(),
            hostname: host.to_owned(),
        });
        for r in &role_list {
            if let Some(records) = self.dynamic_priv.get(&r.username) {
                for rec in records {
                    if rec.base.matches(&r.username, &r.hostname) {
                        if with_grant && !rec.grant_option {
                            continue;
                        }
                        if rec.privilege_name == priv_name {
                            return true;
                        }
                    }
                }
            }
        }
        false
    }

    // go: MySQLPrivilege.RequestDynamicVerification L1
    pub fn request_dynamic_verification(
        &self,
        active_roles: &[RoleIdentity],
        user: &str,
        host: &str,
        priv_name: &str,
        with_grant: bool,
    ) -> bool {
        let priv_name = priv_name.to_uppercase();
        if self.has_explicitly_granted_dynamic_privilege(
            active_roles,
            user,
            host,
            &priv_name,
            with_grant,
        ) {
            return true;
        }
        // If SEM is enabled, and the privilege is of type restricted, do not fall through
        // to using SUPER as a replacement privilege.
        if sem::is_enabled() && sem::is_restricted_privilege(&priv_name) {
            return false;
        }
        if with_grant && !self.request_verification(active_roles, user, host, "", "", "", GrantPriv)
        {
            return false;
        }
        self.request_verification(active_roles, user, host, "", "", "", SuperPriv)
    }

    /// RequestVerification checks whether the user has sufficient privileges to do the operation.
    /// `column == "*"` matches ANY column with `SelectPriv` in the table; `column == ""` requires
    /// global, database, or table-level privilege.
    // go: MySQLPrivilege.RequestVerification L1
    #[allow(clippy::too_many_arguments)]
    pub fn request_verification(
        &self,
        active_roles: &[RoleIdentity],
        user: &str,
        host: &str,
        db: &str,
        table: &str,
        column: &str,
        priv_: PrivilegeType,
    ) -> bool {
        if priv_ == UsagePriv {
            return true;
        }

        let mut role_list = self.find_all_user_effective_roles(user, host, active_roles);
        role_list.push(RoleIdentity {
            username: user.to_owned(),
            hostname: host.to_owned(),
        });

        let mut user_priv: u64 = 0;
        for r in &role_list {
            if let Some(rec) = self.match_user(&r.username, &r.hostname) {
                user_priv |= rec.privileges.0;
            }
        }
        if (user_priv & priv_.0) > 0 {
            return true;
        }

        let mut db_priv: u64 = 0;
        for r in &role_list {
            if let Some(rec) = self.match_db(&r.username, &r.hostname, db) {
                db_priv |= rec.privileges.0;
            }
        }
        if (db_priv & priv_.0) > 0 {
            return true;
        }

        let mut table_priv: u64 = 0;
        let mut column_priv: u64 = 0;
        for r in &role_list {
            if let Some(rec) = self.match_tables(&r.username, &r.hostname, db, table) {
                table_priv |= rec.table_priv.0;
                if !column.is_empty() {
                    column_priv |= rec.table_priv.0;
                }
            }
        }
        if (table_priv & priv_.0) > 0 {
            return true;
        }

        for r in &role_list {
            if let Some(rec) = self.match_columns(&r.username, &r.hostname, db, table, column) {
                column_priv |= rec.column_priv.0;
            }
        }
        if (column_priv & priv_.0) > 0 {
            return true;
        }

        priv_.0 == 0
    }

    // go: MySQLPrivilege.DBIsVisible L1
    pub fn db_is_visible(&self, user: &str, host: &str, db: &str) -> bool {
        if let Some(rec) = self.match_user(user, host) {
            if (rec.privileges.0 & globalDBVisible) > 0 {
                return true;
            }
            // For metrics_schema, `PROCESS` also grants visibility.
            if (rec.privileges.0 & ProcessPriv.0) > 0 && eq_fold(db, "metrics_schema") {
                return true;
            }
        }
        // INFORMATION_SCHEMA is visible to all users.
        if eq_fold(db, "INFORMATION_SCHEMA") {
            return true;
        }
        if let Some(rec) = self.match_db(user, host, db)
            && rec.privileges.0 > 0
        {
            return true;
        }
        if let Some(records) = self.tables_priv.get(user) {
            for rec in records {
                if rec.base.matches(user, host)
                    && eq_fold(&rec.db, db)
                    && (rec.table_priv.0 != 0 || rec.column_priv.0 != 0)
                {
                    return true;
                }
            }
        }
        if let Some(records) = self.columns_priv.get(user) {
            for rec in records {
                if rec.base.matches(user, host) && eq_fold(&rec.db, db) && rec.column_priv.0 != 0 {
                    return true;
                }
            }
        }
        false
    }

    // go: MySQLPrivilege.showGrants L2 (takes explicit SQLMode instead of sessionctx.Context)
    pub fn show_grants(
        &self,
        user: &str,
        host: &str,
        roles: &[RoleIdentity],
        sql_mode: SQLMode,
    ) -> Vec<String> {
        let mut gs: Vec<String> = Vec::new();
        let mut has_global_grant = false;
        let all_roles = self.find_all_user_effective_roles(user, host, roles);

        // Show global grants.
        let mut current_priv = PrivilegeType(0);
        let mut user_exists = false;
        if let Some(user_list) = self.user.get(user) {
            for record in user_list {
                if record.base.fully_match(user, host) {
                    user_exists = true;
                    has_global_grant = true;
                    current_priv.0 |= record.privileges.0;
                    break;
                }
            }
            if !user_exists {
                return gs;
            }
        }

        for r in &all_roles {
            if let Some(user_list) = self.user.get(&r.username) {
                for record in user_list {
                    if record.base.fully_match(&r.username, &r.hostname) {
                        has_global_grant = true;
                        current_priv.0 |= record.privileges.0;
                    }
                }
            }
        }
        let g = user_priv_to_string(current_priv);
        if !g.is_empty() {
            let s = if (current_priv.0 & GrantPriv.0) > 0 {
                format!("GRANT {g} ON *.* TO '{user}'@'{host}' WITH GRANT OPTION")
            } else {
                format!("GRANT {g} ON *.* TO '{user}'@'{host}'")
            };
            gs.push(s);
        }

        // MySQL convention: USAGE line when a global user row exists with no non-GRANT privileges.
        if gs.is_empty() && has_global_grant {
            let s = if (current_priv.0 & GrantPriv.0) > 0 {
                format!("GRANT USAGE ON *.* TO '{user}'@'{host}' WITH GRANT OPTION")
            } else {
                format!("GRANT USAGE ON *.* TO '{user}'@'{host}'")
            };
            gs.push(s);
        }

        // Show db scope grants.
        let mut sort_from_idx = gs.len();
        let mut db_priv_table: HashMap<String, PrivilegeType> = HashMap::new();
        for records in self.db.values() {
            for record in records {
                if record.base.fully_match(user, host) {
                    db_priv_table.entry(record.db.clone()).or_default().0 |= record.privileges.0;
                } else {
                    for r in &all_roles {
                        if record.base.matches(&r.username, &r.hostname) {
                            db_priv_table.entry(record.db.clone()).or_default().0 |=
                                record.privileges.0;
                        }
                    }
                }
            }
        }
        for (db_name_raw, priv_) in db_priv_table {
            let db_name = escape_ident(&db_name_raw, sql_mode);
            let g = db_priv_to_string(priv_);
            if !g.is_empty() {
                let s = if (priv_.0 & GrantPriv.0) > 0 {
                    format!("GRANT {g} ON {db_name}.* TO '{user}'@'{host}' WITH GRANT OPTION")
                } else {
                    format!("GRANT {g} ON {db_name}.* TO '{user}'@'{host}'")
                };
                gs.push(s);
            } else if (priv_.0 & GrantPriv.0) > 0 {
                gs.push(format!(
                    "GRANT USAGE ON {db_name}.* TO '{user}'@'{host}' WITH GRANT OPTION"
                ));
            }
        }
        gs[sort_from_idx..].sort_unstable();

        // Show table scope grants.
        sort_from_idx = gs.len();
        let mut table_priv_table: HashMap<String, PrivilegeType> = HashMap::new();
        for records in self.tables_priv.values() {
            for record in records {
                let record_key = format!(
                    "{}.{}",
                    escape_ident(&record.db, sql_mode),
                    escape_ident(&record.table_name, sql_mode)
                );
                if user == record.base.user && host == record.base.host {
                    table_priv_table.entry(record_key).or_default().0 |= record.table_priv.0;
                } else {
                    for r in &all_roles {
                        if record.base.matches(&r.username, &r.hostname) {
                            table_priv_table.entry(record_key.clone()).or_default().0 |=
                                record.table_priv.0;
                        }
                    }
                }
            }
        }
        for (k, priv_) in table_priv_table {
            let g = table_priv_to_string(priv_);
            if !g.is_empty() {
                let s = if (priv_.0 & GrantPriv.0) > 0 {
                    format!("GRANT {g} ON {k} TO '{user}'@'{host}' WITH GRANT OPTION")
                } else {
                    format!("GRANT {g} ON {k} TO '{user}'@'{host}'")
                };
                gs.push(s);
            } else if (priv_.0 & GrantPriv.0) > 0 {
                gs.push(format!(
                    "GRANT USAGE ON {k} TO '{user}'@'{host}' WITH GRANT OPTION"
                ));
            }
        }
        gs[sort_from_idx..].sort_unstable();

        // Show column scope grants, column and table are combined.
        sort_from_idx = gs.len();
        let mut column_priv_table: HashMap<String, PrivOnColumns> = HashMap::new();
        // log-skip: pkg/privilege/privileges/cache.go:1861 BTree internal node debug trace omitted (HashMap bucket storage)
        for records in self.columns_priv.values() {
            for record in records {
                // log-skip: pkg/privilege/privileges/cache.go:1864 unsafe.StringData pointer-address debug dump omitted
                if !collect_column_grant(record, user, host, &mut column_priv_table, sql_mode) {
                    for r in &all_roles {
                        collect_column_grant(
                            record,
                            &r.username,
                            &r.hostname,
                            &mut column_priv_table,
                            sql_mode,
                        );
                    }
                }
            }
        }
        for (k, v) in &column_priv_table {
            let priv_cols = priv_on_columns_to_string(v, sql_mode);
            gs.push(format!("GRANT {priv_cols} ON {k} TO '{user}'@'{host}'"));
        }
        gs[sort_from_idx..].sort_unstable();

        // Show role grants.
        let graph_key = RoleKey {
            username: user.to_owned(),
            hostname: host.to_owned(),
        };
        if let Some(edge_table) = self.role_graph.get(&graph_key)
            && !edge_table.role_list.is_empty()
        {
            let mut sorted_res: Vec<String> = edge_table
                .role_list
                .keys()
                .map(|k| format!("'{}'@'{}'", k.username, k.hostname))
                .collect();
            sorted_res.sort_unstable();
            let g = sorted_res.join(", ");
            gs.push(format!("GRANT {g} TO '{user}'@'{host}'"));
        }

        // Merge dynamic privileges assigned to the user with inherited dynamic privileges from all_roles.
        let mut dynamic_privs_map: HashMap<String, bool> = HashMap::new();
        if let Some(records) = self.dynamic_priv.get(user) {
            for record in records {
                if record.base.fully_match(user, host) {
                    dynamic_privs_map.insert(record.privilege_name.clone(), record.grant_option);
                }
            }
        }
        for r in &all_roles {
            if let Some(records) = self.dynamic_priv.get(&r.username) {
                for record in records {
                    if record.base.fully_match(&r.username, &r.hostname) {
                        if dynamic_privs_map.get(&record.privilege_name) == Some(&true) {
                            continue;
                        }
                        dynamic_privs_map
                            .insert(record.privilege_name.clone(), record.grant_option);
                    }
                }
            }
        }
        let mut dynamic_privs = Vec::new();
        let mut grantable_dynamic_privs = Vec::new();
        for (priv_name, grantable) in dynamic_privs_map {
            if grantable {
                grantable_dynamic_privs.push(priv_name);
            } else {
                dynamic_privs.push(priv_name);
            }
        }
        if !dynamic_privs.is_empty() {
            dynamic_privs.sort_unstable();
            gs.push(format!(
                "GRANT {} ON *.* TO '{user}'@'{host}'",
                dynamic_privs.join(",")
            ));
        }
        if !grantable_dynamic_privs.is_empty() {
            grantable_dynamic_privs.sort_unstable();
            gs.push(format!(
                "GRANT {} ON *.* TO '{user}'@'{host}' WITH GRANT OPTION",
                grantable_dynamic_privs.join(",")
            ));
        }
        gs
    }

    /// Returns all `(user, host)` entries in ascending username order (matching Go
    /// `mysqlPrivilege.user.Ascend`).
    // glue: sorted user/host enumeration matching Go BTree.Ascend
    pub(crate) fn sorted_users_and_hosts(&self) -> (Vec<String>, Vec<String>) {
        let mut usernames: Vec<&String> = self.user.keys().collect();
        usernames.sort_unstable();
        let mut users = Vec::new();
        let mut hosts = Vec::new();
        for uname in usernames {
            if let Some(recs) = self.user.get(uname) {
                for u in recs {
                    users.push(u.base.user.clone());
                    hosts.push(u.base.host.clone());
                }
            }
        }
        (users, hosts)
    }

    /// UserPrivilegesTable builds rows for `INFORMATION_SCHEMA.USER_PRIVILEGES`.
    // go: MySQLPrivilege.UserPrivilegesTable L1
    pub fn user_privileges_table(
        &self,
        active_roles: &[RoleIdentity],
        user: &str,
        host: &str,
    ) -> Vec<Vec<Datum>> {
        // Seeing all users requires SELECT ON * FROM mysql.*
        // The SUPER privilege (or any other dynamic privilege) doesn't help here.
        let show_other_users =
            self.request_verification(active_roles, user, host, SystemDB, "", "", SelectPriv);
        let mut rows = Vec::new();

        let mut usernames: Vec<&String> = self.user.keys().collect();
        usernames.sort_unstable();
        for uname in usernames {
            if let Some(recs) = self.user.get(uname) {
                for u in recs {
                    if show_other_users || u.base.matches(user, host) {
                        append_user_privileges_table_row(&mut rows, u);
                    }
                }
            }
        }

        let mut dyn_usernames: Vec<&String> = self.dynamic_priv.keys().collect();
        dyn_usernames.sort_unstable();
        for uname in dyn_usernames {
            if let Some(recs) = self.dynamic_priv.get(uname) {
                for dynamic_priv in recs {
                    if show_other_users || dynamic_priv.base.matches(user, host) {
                        append_dynamic_priv_record(&mut rows, dynamic_priv);
                    }
                }
            }
        }

        rows
    }

    /// fetchColumnPrivileges builds rows for `INFORMATION_SCHEMA.COLUMN_PRIVILEGES`.
    // go: MySQLPrivilege.fetchColumnPrivileges L1
    pub fn fetch_column_privileges(&self, users: &[String], hosts: &[String]) -> Vec<Vec<Datum>> {
        let mut rows = Vec::with_capacity(users.len());
        // 2-level map recording whether `username`@`hostname` has GrantPriv on mysql.tables_priv.
        let mut grantable_user: HashMap<&str, HashSet<&str>> = HashMap::with_capacity(4);

        for (user_name, host_name) in users.iter().zip(hosts.iter()) {
            let Some(columns_priv_records) = self.columns_priv.get(user_name.as_str()) else {
                continue;
            };

            if !grantable_user.contains_key(user_name.as_str()) {
                let mut hosts_set = HashSet::new();
                if let Some(tables_priv_records) = self.tables_priv.get(user_name.as_str()) {
                    for rec in tables_priv_records {
                        if (rec.table_priv & GrantPriv).0 > 0 {
                            hosts_set.insert(rec.base.host.as_str());
                        }
                    }
                }
                grantable_user.insert(user_name.as_str(), hosts_set);
            }

            let is_grantable = grantable_user
                .get(user_name.as_str())
                .is_some_and(|hs| hs.contains(host_name.as_str()));
            let grantable_str = if is_grantable { "YES" } else { "NO" };

            for rec in columns_priv_records {
                if rec.base.host != *host_name {
                    continue;
                }
                for &column_priv in AllColumnPrivs {
                    if (rec.column_priv & column_priv).0 > 0 {
                        rows.push(vec![
                            new_string_datum(format!("'{user_name}'@'{host_name}'")),
                            new_string_datum("def"),
                            new_string_datum(rec.db.as_bytes()),
                            new_string_datum(rec.table_name.as_bytes()),
                            new_string_datum(rec.column_name.as_bytes()),
                            new_string_datum(column_priv.string().to_uppercase()),
                            new_string_datum(grantable_str),
                        ]);
                    }
                }
            }
        }
        rows
    }

    /// fetchTablePrivileges builds rows for `INFORMATION_SCHEMA.TABLE_PRIVILEGES`.
    // go: MySQLPrivilege.fetchTablePrivileges L1
    pub fn fetch_table_privileges(&self, users: &[String], hosts: &[String]) -> Vec<Vec<Datum>> {
        let mut rows = Vec::with_capacity(users.len());
        for (user_name, host_name) in users.iter().zip(hosts.iter()) {
            let Some(tables_priv_records) = self.tables_priv.get(user_name.as_str()) else {
                continue;
            };
            for rec in tables_priv_records {
                if rec.base.host != *host_name || rec.table_priv.0 == 0 {
                    continue;
                }
                let mut cur_table_priv = rec.table_priv;
                let is_grantable = if (cur_table_priv & GrantPriv).0 > 0 {
                    "YES"
                } else {
                    "NO"
                };
                cur_table_priv = cur_table_priv & !GrantPriv;
                if cur_table_priv.0 == 0 {
                    continue;
                }
                for &table_priv in AllTablePrivs {
                    if (cur_table_priv & table_priv).0 > 0 {
                        rows.push(vec![
                            new_string_datum(format!("'{user_name}'@'{host_name}'")),
                            new_string_datum("def"),
                            new_string_datum(rec.db.as_bytes()),
                            new_string_datum(rec.table_name.as_bytes()),
                            new_string_datum(table_priv.string().to_uppercase()),
                            new_string_datum(is_grantable),
                        ]);
                    }
                }
            }
        }
        rows
    }

    /// fetchSchemaPrivileges builds rows for `INFORMATION_SCHEMA.SCHEMA_PRIVILEGES`.
    // go: MySQLPrivilege.fetchSchemaPrivileges L1
    pub fn fetch_schema_privileges(&self, users: &[String], hosts: &[String]) -> Vec<Vec<Datum>> {
        let mut rows = Vec::with_capacity(users.len());
        for (user_name, host_name) in users.iter().zip(hosts.iter()) {
            let Some(db_records) = self.db.get(user_name.as_str()) else {
                continue;
            };
            for rec in db_records {
                if rec.base.host != *host_name || rec.privileges.0 == 0 {
                    continue;
                }
                let mut cur_db_priv = rec.privileges;
                let is_grantable = if (cur_db_priv & GrantPriv).0 > 0 {
                    "YES"
                } else {
                    "NO"
                };
                cur_db_priv = cur_db_priv & !GrantPriv;
                if cur_db_priv.0 == 0 {
                    continue;
                }
                for &db_priv in AllDBPrivs {
                    if (cur_db_priv & db_priv).0 > 0 {
                        rows.push(vec![
                            new_string_datum(format!("'{user_name}'@'{host_name}'")),
                            new_string_datum("def"),
                            new_string_datum(rec.db.as_bytes()),
                            new_string_datum(db_priv.string().to_uppercase()),
                            new_string_datum(is_grantable),
                        ]);
                    }
                }
            }
        }
        rows
    }
}

// go: appendDynamicPrivRecord L1
fn append_dynamic_priv_record(rows: &mut Vec<Vec<Datum>>, user: &DynamicPrivRecord) {
    let is_grantable = if user.grant_option { "YES" } else { "NO" };
    let grantee = format!("'{}'@'{}'", user.base.user, user.base.host);
    rows.push(vec![
        new_string_datum(grantee),
        new_string_datum("def"),
        new_string_datum(user.privilege_name.as_bytes()),
        new_string_datum(is_grantable),
    ]);
}

// go: appendUserPrivilegesTableRow L1
fn append_user_privileges_table_row(rows: &mut Vec<Vec<Datum>>, user: &UserRecord) {
    let is_grantable = if (user.privileges & GrantPriv).0 > 0 {
        "YES"
    } else {
        "NO"
    };
    let grantee = format!("'{}'@'{}'", user.base.user, user.base.host);
    if user.privileges.0 <= 1 {
        // The "USAGE" row only appears if the user has no non-DYNAMIC privileges.
        rows.push(vec![
            new_string_datum(grantee),
            new_string_datum("def"),
            new_string_datum("USAGE"),
            new_string_datum("NO"),
        ]);
        return;
    }
    for &priv_ in AllGlobalPrivs {
        if (user.privileges & priv_).0 > 0 {
            let privilege_type = Priv2Str.get(&priv_).copied().unwrap_or("").to_uppercase();
            rows.push(vec![
                new_string_datum(grantee.as_bytes()),
                new_string_datum("def"),
                new_string_datum(privilege_type),
                new_string_datum(is_grantable),
            ]);
        }
    }
}

/// Handle wraps a live, lock-free atomically replaceable [`MySQLPrivilege`] snapshot (using
/// `ArcSwap`, matching Go's `atomic.Pointer[MySQLPrivilege]`) so `GRANT` / `REVOKE` updates take
/// effect immediately on existing sessions and cached plans.
#[derive(Debug, Default)]
pub struct Handle {
    priv_: ArcSwap<MySQLPrivilege>,
}

impl Handle {
    // go: NewHandle L2 (in-memory snapshot; cluster mysql.* loader wired in Part 5/5)
    pub fn new(mut initial: MySQLPrivilege) -> Self {
        initial.sort_all();
        Self {
            priv_: ArcSwap::from_pointee(initial),
        }
    }

    // go: Handle.Get L1
    pub fn get(&self) -> Arc<MySQLPrivilege> {
        self.priv_.load_full()
    }

    /// Atomically installs a new [`MySQLPrivilege`] snapshot (e.g. after `GRANT` / `REVOKE`).
    // glue: live snapshot update
    pub fn replace(&self, mut next: MySQLPrivilege) {
        next.sort_all();
        self.priv_.store(Arc::new(next));
    }
}

#[cfg(test)]
mod password_expiry_tests {
    use super::*;
    use tidb_base::gostd::time::{date, load_location, unix, utc};
    use tidb_base::mysql::SelectPriv;

    const DAY: i64 = 86_400;
    const NOW_SECS: i64 = 1_800_000_000;

    #[test]
    fn password_expiration_matches_go_semantics() {
        let now = unix(NOW_SECS, 0).in_loc(&utc());
        let mut mp = MySQLPrivilege::new();
        assert_eq!(mp.default_password_lifetime(), Some(0));

        // Explicit `password_expired = 'Y'` always expires, even with PASSWORD EXPIRE NEVER.
        let exp_y = UserRecord::new("%", "u_exp", SelectPriv)
            .with_password_expired(true)
            .with_password_lifetime(Some(0))
            .with_password_last_changed(Some(now.clone()));
        assert_eq!(
            mp.check_password_expired_at(&exp_y, &now),
            PasswordExpireStatus::Expired
        );

        // Invalid `password_lifetime` reports InvalidConfig (fails closed as 1045, not 1862).
        let bad_lt = UserRecord::new("%", "u_bad_lt", SelectPriv)
            .with_password_lifetime_invalid(true)
            .with_password_last_changed(Some(now.clone()));
        assert_eq!(
            mp.check_password_expired_at(&bad_lt, &now),
            PasswordExpireStatus::InvalidConfig
        );

        // Explicit 30-day lifetime: strict Go `AddDate(0,0,30).Before(now)` boundary semantics!
        // At exact boundary (`now == last_changed + 30d`, nsec=0): NOT expired yet (`Active`).
        // 1 ns or 1 s past boundary: `Expired`.
        let u30_exact = UserRecord::new("%", "u30", SelectPriv)
            .with_password_lifetime(Some(30))
            .with_password_last_changed(Some(unix(NOW_SECS - 30 * DAY, 0).in_loc(&utc())));
        assert_eq!(
            mp.check_password_expired_at(&u30_exact, &now),
            PasswordExpireStatus::Active
        );
        assert_eq!(
            mp.check_password_expired_at(&u30_exact, &unix(NOW_SECS, 1).in_loc(&utc())),
            PasswordExpireStatus::Expired
        );
        assert_eq!(
            mp.check_password_expired_at(&u30_exact, &unix(NOW_SECS + 1, 0).in_loc(&utc())),
            PasswordExpireStatus::Expired
        );

        let u30_fresh = UserRecord::new("%", "u30", SelectPriv)
            .with_password_lifetime(Some(30))
            .with_password_last_changed(Some(unix(NOW_SECS - 30 * DAY + 1, 0).in_loc(&utc())));
        assert_eq!(
            mp.check_password_expired_at(&u30_fresh, &now),
            PasswordExpireStatus::Active
        );

        let u30_old = UserRecord::new("%", "u30", SelectPriv)
            .with_password_lifetime(Some(30))
            .with_password_last_changed(Some(unix(NOW_SECS - 31 * DAY, 0).in_loc(&utc())));
        assert_eq!(
            mp.check_password_expired_at(&u30_old, &now),
            PasswordExpireStatus::Expired
        );

        let u30_future = UserRecord::new("%", "u30", SelectPriv)
            .with_password_lifetime(Some(30))
            .with_password_last_changed(Some(unix(NOW_SECS + 60, 0).in_loc(&utc())));
        assert_eq!(
            mp.check_password_expired_at(&u30_future, &now),
            PasswordExpireStatus::Active
        );

        let u30_null = UserRecord::new("%", "u30", SelectPriv)
            .with_password_lifetime(Some(30))
            .with_password_last_changed(None);
        assert_eq!(
            mp.check_password_expired_at(&u30_null, &now),
            PasswordExpireStatus::Expired
        );

        // NULL per-account lifetime inherits global default_password_lifetime = 0 -> Active even with NULL ts.
        let u_def_null_ts = UserRecord::new("%", "u_def", SelectPriv);
        assert_eq!(
            mp.check_password_expired_at(&u_def_null_ts, &now),
            PasswordExpireStatus::Active
        );

        // Enable cluster-wide default_password_lifetime = 90 days.
        mp.set_default_password_lifetime(90);
        assert_eq!(
            mp.check_password_expired_at(&u_def_null_ts, &now),
            PasswordExpireStatus::Expired
        );

        let u_def_fresh = UserRecord::new("%", "u_def", SelectPriv)
            .with_password_last_changed(Some(unix(NOW_SECS - 89 * DAY, 0).in_loc(&utc())));
        assert_eq!(
            mp.check_password_expired_at(&u_def_fresh, &now),
            PasswordExpireStatus::Active
        );

        let u_def_expired = UserRecord::new("%", "u_def", SelectPriv)
            .with_password_last_changed(Some(unix(NOW_SECS - 90 * DAY - 1, 0).in_loc(&utc())));
        assert_eq!(
            mp.check_password_expired_at(&u_def_expired, &now),
            PasswordExpireStatus::Expired
        );

        // PASSWORD EXPIRE NEVER (`Some(0)`) overrides global default_password_lifetime = 90.
        let u_never = UserRecord::new("%", "u_never", SelectPriv)
            .with_password_lifetime(Some(0))
            .with_password_last_changed(Some(unix(NOW_SECS - 500 * DAY, 0).in_loc(&utc())));
        assert_eq!(
            mp.check_password_expired_at(&u_never, &now),
            PasswordExpireStatus::Active
        );

        // Unparseable global default_password_lifetime reports InvalidConfig for NULL-lifetime
        // accounts while keeping explicit `Some(0)` and valid explicit `Some(30)` unaffected.
        mp.set_default_password_lifetime_invalid();
        assert_eq!(mp.default_password_lifetime(), None);
        assert_eq!(
            mp.check_password_expired_at(&u_def_fresh, &now),
            PasswordExpireStatus::InvalidConfig
        );
        assert_eq!(
            mp.check_password_expired_at(&u_never, &now),
            PasswordExpireStatus::Active
        );
        assert_eq!(
            mp.check_password_expired_at(&u30_fresh, &now),
            PasswordExpireStatus::Active
        );
    }

    #[test]
    fn password_expiration_matches_go_add_date_across_dst_and_leap_year() {
        let mp = MySQLPrivilege::new();
        let ny = load_location("America/New_York").expect("America/New_York tzdata");

        // 1. DST spring-forward (2026-03-08 02:00 EST -> 03:00 EDT):
        //    2026-03-07 20:30:00 EST + 1 calendar day = 2026-03-08 20:30:00 EDT (23 hours later).
        let spring_changed = date(2026, 3, 7, 20, 30, 0, 0, &ny);
        let spring_exact = date(2026, 3, 8, 20, 30, 0, 0, &ny);
        assert_eq!(spring_exact.unix() - spring_changed.unix(), 23 * 3600);
        let u_spring = UserRecord::new("%", "u_spring", SelectPriv)
            .with_password_lifetime(Some(1))
            .with_password_last_changed(Some(spring_changed));
        assert_eq!(
            mp.check_password_expired_at(&u_spring, &spring_exact),
            PasswordExpireStatus::Active,
            "at exact 23h DST spring-forward boundary, Before(now) is false"
        );
        assert_eq!(
            mp.check_password_expired_at(&u_spring, &unix(spring_exact.unix() + 1, 0)),
            PasswordExpireStatus::Expired,
            "1s past 23h DST spring-forward boundary must expire (before 24h elapsed)"
        );

        // 2. DST fall-back (2026-11-01 02:00 EDT -> 01:00 EST):
        //    2026-10-31 20:30:00 EDT + 1 calendar day = 2026-11-01 20:30:00 EST (25 hours later).
        let fall_changed = date(2026, 10, 31, 20, 30, 0, 0, &ny);
        let fall_exact = date(2026, 11, 1, 20, 30, 0, 0, &ny);
        assert_eq!(fall_exact.unix() - fall_changed.unix(), 25 * 3600);
        let u_fall = UserRecord::new("%", "u_fall", SelectPriv)
            .with_password_lifetime(Some(1))
            .with_password_last_changed(Some(fall_changed.clone()));
        assert_eq!(
            mp.check_password_expired_at(&u_fall, &unix(fall_changed.unix() + 24 * 3600 + 1, 0)),
            PasswordExpireStatus::Active,
            "at 24h+1s across DST fall-back, calendar day has not elapsed yet"
        );
        assert_eq!(
            mp.check_password_expired_at(&u_fall, &fall_exact),
            PasswordExpireStatus::Active,
            "at exact 25h DST fall-back boundary, Before(now) is false"
        );
        assert_eq!(
            mp.check_password_expired_at(&u_fall, &unix(fall_exact.unix() + 1, 0)),
            PasswordExpireStatus::Expired,
            "1s past 25h DST fall-back boundary must expire"
        );

        // 3. Leap day (2024-02-28 + 1d = 2024-02-29; + 2d = 2024-03-01).
        let leap_changed = date(2024, 2, 28, 12, 0, 0, 0, &utc());
        let leap_day = date(2024, 2, 29, 12, 0, 0, 0, &utc());
        let u_leap = UserRecord::new("%", "u_leap", SelectPriv)
            .with_password_lifetime(Some(1))
            .with_password_last_changed(Some(leap_changed));
        assert_eq!(
            mp.check_password_expired_at(&u_leap, &leap_day),
            PasswordExpireStatus::Active
        );
        assert_eq!(
            mp.check_password_expired_at(&u_leap, &unix(leap_day.unix() + 1, 0)),
            PasswordExpireStatus::Expired
        );
    }

    #[test]
    fn global_priv_value_require_str_matches_go() {
        let none = GlobalPrivValue {
            ssl_type: SslType::None,
            ..Default::default()
        };
        let tls = GlobalPrivValue {
            ssl_type: SslType::Any,
            ..Default::default()
        };
        let x509 = GlobalPrivValue {
            ssl_type: SslType::X509,
            ..Default::default()
        };
        let spec = GlobalPrivValue {
            ssl_type: SslType::Specified,
            ssl_cipher: "c1".to_owned(),
            x509_issuer: "i1".to_owned(),
            x509_subject: "s1".to_owned(),
            ..Default::default()
        };
        let spec2 = GlobalPrivValue {
            ssl_type: SslType::Specified,
            x509_issuer: "i1".to_owned(),
            x509_subject: "s1".to_owned(),
            ..Default::default()
        };
        let spec3 = GlobalPrivValue {
            ssl_type: SslType::Specified,
            x509_issuer: "i1".to_owned(),
            ..Default::default()
        };
        let spec4 = GlobalPrivValue {
            ssl_type: SslType::Specified,
            ..Default::default()
        };
        let spec_san = GlobalPrivValue {
            ssl_type: SslType::Specified,
            san: "URI:spiffe://mesh.example/ns/default/sa/app".to_owned(),
            ..Default::default()
        };
        assert_eq!(none.require_str(), "NONE");
        assert_eq!(tls.require_str(), "SSL");
        assert_eq!(x509.require_str(), "X509");
        assert_eq!(spec.require_str(), "CIPHER 'c1' ISSUER 'i1' SUBJECT 's1'");
        assert_eq!(spec2.require_str(), "ISSUER 'i1' SUBJECT 's1'");
        assert_eq!(spec3.require_str(), "ISSUER 'i1'");
        assert_eq!(spec4.require_str(), "NONE");
        assert_eq!(
            spec_san.require_str(),
            "SAN 'URI:spiffe://mesh.example/ns/default/sa/app'"
        );
    }
}
