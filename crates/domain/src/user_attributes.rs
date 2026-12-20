//! Direct read-only KV loader for `mysql.user` user attributes (`D12.13 SM4`,
//! `specs/D12.13-infoschema-reader/static-meta-spec.md` §3.4).
//!
//! Scans `mysql.user` at a fresh TSO snapshot using `TableInfo`-driven column metadata so both
//! row format v1 and v2, clustered common-handle and non-clustered `_tidb_rowid` layouts, and
//! legacy pre-bootstrap-v95 rows lacking the `User_attributes` column decode faithfully without
//! hardcoded column offsets or internal SQL execution.

use std::collections::HashMap;
use std::sync::{Arc, LazyLock};

use tidb_base::Error;
use tidb_base::gostd::time::{Location, utc};
use tidb_base::mysql::has_pri_key_flag;
use tidb_infoschema::InfoCache;
use tidb_infoschema::infoschema_v2::Ctx;
use tidb_kv::kv::Storage;
use tidb_kv::txn_scope_var::GlobalTxnScope;
use tidb_model::{ColumnInfo, TableInfo};
use tidb_parser::model::CIStr;
use tidb_parser::types::FieldType;
use tidb_tablecodec::tablecodec as tc;
use tidb_types::datum::{
    Datum, KindBytes, KindInt64, KindMysqlEnum, KindMysqlJSON, KindString, KindUint64,
};
use tidb_types::json::{JSONPathExpression, parse_json_path_expr};

use crate::meta_policy::{MetaReadPolicy, MetaReadTier};

const YIELD_STRIDE: usize = 256;

static METADATA_JSON_PATH: LazyLock<JSONPathExpression> = LazyLock::new(|| {
    parse_json_path_expr(b"$.metadata").expect("valid constant JSON path $.metadata")
});

static FAILED_LOGIN_ATTEMPTS_JSON_PATH: LazyLock<JSONPathExpression> = LazyLock::new(|| {
    parse_json_path_expr(b"$.Password_locking.failed_login_attempts")
        .expect("valid constant JSON path")
});

static PASSWORD_LOCK_TIME_DAYS_JSON_PATH: LazyLock<JSONPathExpression> = LazyLock::new(|| {
    parse_json_path_expr(b"$.Password_locking.password_lock_time_days")
        .expect("valid constant JSON path")
});

/// One raw row extracted from `mysql.user` for `INFORMATION_SCHEMA.USER_ATTRIBUTES`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UserAttributeRow {
    pub user: String,
    pub host: String,
    /// `JSON_UNQUOTE(JSON_EXTRACT(user_attributes, '$.metadata'))`, with `None` for SQL `NULL`,
    /// missing `User_attributes` column, missing `$.metadata`, or empty unquoted string `""`.
    pub attribute: Option<String>,
}

struct UserAttrCols<'a> {
    user: &'a ColumnInfo,
    host: &'a ColumnInfo,
    user_attributes: Option<&'a ColumnInfo>,
}

impl<'a> UserAttrCols<'a> {
    // glue: resolve mysql.user columns by name from TableInfo (never hardcoded offsets)
    fn resolve(tbl: &'a TableInfo) -> Result<Self, Error> {
        let user = req_col(tbl, "user")?;
        let host = req_col(tbl, "host")?;
        let user_attributes = opt_col(tbl, "user_attributes");
        Ok(Self {
            user,
            host,
            user_attributes,
        })
    }

    // glue: build colID -> &FieldType map for tablecodec::decode_row_to_datum_map
    fn col_types(&self) -> HashMap<i64, &'a FieldType> {
        let mut m = HashMap::with_capacity(3);
        m.insert(self.user.id, &self.user.field_type);
        m.insert(self.host.id, &self.host.field_type);
        if let Some(c) = self.user_attributes {
            m.insert(c.id, &c.field_type);
        }
        m
    }
}

// glue: find required column in TableInfo by lowercase name
fn req_col<'a>(tbl: &'a TableInfo, name: &str) -> Result<&'a ColumnInfo, Error> {
    opt_col(tbl, name).ok_or_else(|| {
        tidb_base::errors::new(format!("mysql.{} has no {} column", tbl.name.l, name))
    })
}

// glue: find optional column in TableInfo by lowercase name
fn opt_col<'a>(tbl: &'a TableInfo, name: &str) -> Option<&'a ColumnInfo> {
    tbl.columns
        .as_deref()
        .unwrap_or(&[])
        .iter()
        .find(|c| c.name.l == name)
        .map(|c| c.as_ref())
}

// glue: compute handle column IDs from TableInfo (supports both clustered common-handle and int-handle)
fn handle_col_ids(tbl: &TableInfo) -> Vec<i64> {
    if tbl.is_common_handle {
        if let Some(pk) = tbl
            .indices
            .as_deref()
            .unwrap_or(&[])
            .iter()
            .find(|i| i.primary)
        {
            let cols = tbl.columns.as_deref().unwrap_or(&[]);
            return pk
                .columns
                .as_deref()
                .unwrap_or(&[])
                .iter()
                .filter_map(|ic| cols.get(ic.offset as usize).map(|c| c.id))
                .collect();
        }
    } else if tbl.pk_is_handle
        && let Some(pk_col) = tbl
            .columns
            .as_deref()
            .unwrap_or(&[])
            .iter()
            .find(|c| has_pri_key_flag(c.field_type.get_flag()))
    {
        return vec![pk_col.id];
    }
    Vec::new()
}

// glue: decode v1/v2 rowcodec value and merge handle columns from record key
fn decode_record_datums(
    key: &[u8],
    val: &[u8],
    col_types: &HashMap<i64, &FieldType>,
    handle_cols: &[i64],
    loc: &Arc<Location>,
) -> Result<HashMap<i64, Datum>, Error> {
    let row = tc::decode_row_to_datum_map(val, col_types, Some(loc))?;
    if handle_cols.is_empty() {
        return Ok(row);
    }
    let handle = tc::decode_row_key(key)?;
    let (merged, res) =
        tc::decode_handle_to_datum_map(Some(&handle), handle_cols, col_types, Some(loc), Some(row));
    res?;
    Ok(merged)
}

// glue: extract UTF-8 string from Datum (empty when absent/null)
fn datum_string_or_empty(row: &HashMap<i64, Datum>, col_id: i64) -> Result<String, Error> {
    let Some(d) = row.get(&col_id) else {
        return Ok(String::new());
    };
    if d.is_null() {
        return Ok(String::new());
    }
    match d.kind() {
        k if k == KindString => Ok(String::from_utf8_lossy(d.get_string()).into_owned()),
        k if k == KindBytes => Ok(String::from_utf8_lossy(d.get_bytes()).into_owned()),
        other => Err(tidb_base::errors::new(format!(
            "unexpected datum kind {other} for string column {col_id} in mysql.user"
        ))),
    }
}

/// Evaluates `JSON_UNQUOTE(JSON_EXTRACT(user_attributes, '$.metadata'))`, mapping `NULL`,
/// missing `User_attributes` (legacy pre-v95 rows), missing `$.metadata`, and empty string `""`
/// to `None`.
// glue: matches MySQL/TiDB JSON_UNQUOTE(JSON_EXTRACT(user_attributes, '$.metadata'))
fn extract_user_attribute_metadata(
    row: &HashMap<i64, Datum>,
    attr_col: Option<&ColumnInfo>,
) -> Result<Option<String>, Error> {
    let Some(col) = attr_col else {
        return Ok(None);
    };
    let Some(d) = row.get(&col.id) else {
        // Legacy pre-bootstrap-v95 row written before ALTER TABLE ADD COLUMN User_attributes
        // has no entry for this column ID and defaults to SQL NULL.
        return Ok(None);
    };
    if d.is_null() {
        return Ok(None);
    }
    if d.kind() != KindMysqlJSON {
        return Err(tidb_base::errors::new(format!(
            "unexpected datum kind {} for mysql.user.User_attributes (col {})",
            d.kind(),
            col.id
        )));
    }
    let bj = d.get_mysql_json();
    let (extracted, found) = bj.extract(std::slice::from_ref(&*METADATA_JSON_PATH));
    if !found {
        return Ok(None);
    }
    let unquoted = extracted.unquote()?;
    if unquoted.is_empty() {
        return Ok(None);
    }
    Ok(Some(String::from_utf8_lossy(&unquoted).into_owned()))
}

/// Decodes one `mysql.user` KV record into `(user, host, attribute)` using `TableInfo` metadata.
// glue: TableInfo-driven v1/v2 mysql.user row decoder for INFORMATION_SCHEMA.USER_ATTRIBUTES
pub fn decode_user_attributes_row(
    tbl: &TableInfo,
    key: &[u8],
    val: &[u8],
) -> Result<UserAttributeRow, Error> {
    let schema = UserAttrCols::resolve(tbl)?;
    let col_types = schema.col_types();
    let handle_cols = handle_col_ids(tbl);
    let loc = utc();
    let decoded = decode_record_datums(key, val, &col_types, &handle_cols, &loc)?;
    Ok(UserAttributeRow {
        user: datum_string_or_empty(&decoded, schema.user.id)?,
        host: datum_string_or_empty(&decoded, schema.host.id)?,
        attribute: extract_user_attribute_metadata(&decoded, schema.user_attributes)?,
    })
}

/// Scans `mysql.user` at a fresh TSO snapshot and returns `(user, host, attribute)` for every
/// account row.
///
/// Returns `Ok(Vec::new())` when `InfoSchema` is not yet initialized or `mysql.user` does not
/// exist in the schema.
// glue: fresh-TSO direct KV scan of mysql.user for INFORMATION_SCHEMA.USER_ATTRIBUTES
pub async fn load_user_attributes(
    store: &Arc<dyn Storage>,
    info_cache: &InfoCache,
    policy: &MetaReadPolicy,
) -> Result<Vec<UserAttributeRow>, Error> {
    let Some(is) = info_cache.get_latest() else {
        return Ok(Vec::new());
    };
    let tbl = match is
        .table_by_name(Ctx::background(), &CIStr::new("mysql"), &CIStr::new("user"))
        .await
    {
        Ok(tbl_ref) => Arc::clone(tbl_ref.meta()),
        Err(_) => return Ok(Vec::new()),
    };

    let schema = UserAttrCols::resolve(&tbl)?;
    let col_types = schema.col_types();
    let handle_cols = handle_col_ids(&tbl);
    let loc = utc();

    let ver = store.current_version(GlobalTxnScope).await?;
    let snap = store.get_snapshot(ver);
    policy.apply_snapshot_options(
        snap.as_ref(),
        MetaReadTier::FullLoad,
        tidb_kv::option::InternalTxnOthers,
    );

    let start = tc::gen_table_record_prefix(tbl.id);
    let end = start.prefix_next();
    let mut it = snap.iter(&start, &end).await?;
    let mut rows = Vec::new();
    let mut steps = 0usize;
    while it.valid() {
        let key_bytes = &it.key().0;
        if tc::is_record_key(key_bytes) {
            let decoded =
                decode_record_datums(key_bytes, it.value(), &col_types, &handle_cols, &loc)?;
            rows.push(UserAttributeRow {
                user: datum_string_or_empty(&decoded, schema.user.id)?,
                host: datum_string_or_empty(&decoded, schema.host.id)?,
                attribute: extract_user_attribute_metadata(&decoded, schema.user_attributes)?,
            });
        }
        it.next().await?;
        steps += 1;
        if steps.is_multiple_of(YIELD_STRIDE) {
            tokio::task::yield_now().await;
        }
    }
    it.close();

    Ok(rows)
}

/// Decoded user & global-priv fields for `SHOW CREATE USER` (`pkg/executor/show.go:1799-1903`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ShowCreateUserRow {
    pub plugin: String,
    pub account_locked: String,
    pub user_attributes_metadata: String,
    pub token_issuer: String,
    pub password_reuse_history: Option<u64>,
    pub password_reuse_time: Option<u64>,
    pub password_expired: String,
    pub password_lifetime: Option<i64>,
    pub failed_login_attempts: String,
    pub password_lock_time_days: String,
    pub authentication_string: String,
    pub max_user_connections: i64,
    /// Raw JSON text from `mysql.global_priv.Priv` when a matching row exists.
    pub global_priv_json: Option<String>,
}

struct ShowCreateUserCols<'a> {
    user: &'a ColumnInfo,
    host: &'a ColumnInfo,
    plugin: Option<&'a ColumnInfo>,
    account_locked: Option<&'a ColumnInfo>,
    user_attributes: Option<&'a ColumnInfo>,
    token_issuer: Option<&'a ColumnInfo>,
    password_reuse_history: Option<&'a ColumnInfo>,
    password_reuse_time: Option<&'a ColumnInfo>,
    password_expired: Option<&'a ColumnInfo>,
    password_lifetime: Option<&'a ColumnInfo>,
    authentication_string: Option<&'a ColumnInfo>,
    max_user_connections: Option<&'a ColumnInfo>,
}

impl<'a> ShowCreateUserCols<'a> {
    // glue: resolve mysql.user columns for SHOW CREATE USER by lowercase name
    fn resolve(tbl: &'a TableInfo) -> Result<Self, Error> {
        Ok(Self {
            user: req_col(tbl, "user")?,
            host: req_col(tbl, "host")?,
            plugin: opt_col(tbl, "plugin"),
            account_locked: opt_col(tbl, "account_locked"),
            user_attributes: opt_col(tbl, "user_attributes"),
            token_issuer: opt_col(tbl, "token_issuer"),
            password_reuse_history: opt_col(tbl, "password_reuse_history"),
            password_reuse_time: opt_col(tbl, "password_reuse_time"),
            password_expired: opt_col(tbl, "password_expired"),
            password_lifetime: opt_col(tbl, "password_lifetime"),
            authentication_string: opt_col(tbl, "authentication_string"),
            max_user_connections: opt_col(tbl, "max_user_connections"),
        })
    }

    // glue: build col_id -> FieldType map for tablecodec decoding
    fn col_types(&self) -> HashMap<i64, &'a FieldType> {
        let mut m = HashMap::with_capacity(12);
        m.insert(self.user.id, &self.user.field_type);
        m.insert(self.host.id, &self.host.field_type);
        for c in [
            self.plugin,
            self.account_locked,
            self.user_attributes,
            self.token_issuer,
            self.password_reuse_history,
            self.password_reuse_time,
            self.password_expired,
            self.password_lifetime,
            self.authentication_string,
            self.max_user_connections,
        ]
        .into_iter()
        .flatten()
        {
            m.insert(c.id, &c.field_type);
        }
        m
    }
}

// glue: extract optional string/enum datum (NULL or absent -> "")
fn datum_opt_str_or_enum(
    row: &HashMap<i64, Datum>,
    col: Option<&ColumnInfo>,
) -> Result<String, Error> {
    let Some(c) = col else {
        return Ok(String::new());
    };
    let Some(d) = row.get(&c.id) else {
        return Ok(String::new());
    };
    if d.is_null() {
        return Ok(String::new());
    }
    match d.kind() {
        k if k == KindString => Ok(String::from_utf8_lossy(d.get_string()).into_owned()),
        k if k == KindBytes => Ok(String::from_utf8_lossy(d.get_bytes()).into_owned()),
        k if k == KindMysqlEnum => {
            Ok(String::from_utf8_lossy(&d.get_mysql_enum().string()).into_owned())
        }
        other => Err(tidb_base::errors::new(format!(
            "unexpected datum kind {other} for string/enum column {} in mysql.user",
            c.id
        ))),
    }
}

// glue: extract optional u64 datum
fn datum_opt_u64(
    row: &HashMap<i64, Datum>,
    col: Option<&ColumnInfo>,
) -> Result<Option<u64>, Error> {
    let Some(c) = col else {
        return Ok(None);
    };
    let Some(d) = row.get(&c.id) else {
        return Ok(None);
    };
    if d.is_null() {
        return Ok(None);
    }
    match d.kind() {
        k if k == KindUint64 => Ok(Some(d.get_uint64())),
        k if k == KindInt64 => Ok(Some(d.get_int64() as u64)),
        other => Err(tidb_base::errors::new(format!(
            "unexpected datum kind {other} for uint column {} in mysql.user",
            c.id
        ))),
    }
}

// glue: extract optional i64 datum
fn datum_opt_i64(
    row: &HashMap<i64, Datum>,
    col: Option<&ColumnInfo>,
) -> Result<Option<i64>, Error> {
    let Some(c) = col else {
        return Ok(None);
    };
    let Some(d) = row.get(&c.id) else {
        return Ok(None);
    };
    if d.is_null() {
        return Ok(None);
    }
    match d.kind() {
        k if k == KindInt64 => Ok(Some(d.get_int64())),
        k if k == KindUint64 => Ok(Some(d.get_uint64() as i64)),
        other => Err(tidb_base::errors::new(format!(
            "unexpected datum kind {other} for int column {} in mysql.user",
            c.id
        ))),
    }
}

// glue: evaluate user_attributes->>path matching MySQL JSON_UNQUOTE(JSON_EXTRACT(...))
fn extract_user_attr_path(
    row: &HashMap<i64, Datum>,
    attr_col: Option<&ColumnInfo>,
    path: &JSONPathExpression,
) -> Result<String, Error> {
    let Some(col) = attr_col else {
        return Ok(String::new());
    };
    let Some(d) = row.get(&col.id) else {
        return Ok(String::new());
    };
    if d.is_null() {
        return Ok(String::new());
    }
    if d.kind() != KindMysqlJSON {
        return Err(tidb_base::errors::new(format!(
            "unexpected datum kind {} for mysql.user.User_attributes (col {})",
            d.kind(),
            col.id
        )));
    }
    let bj = d.get_mysql_json();
    let (extracted, found) = bj.extract(std::slice::from_ref(path));
    if !found {
        return Ok(String::new());
    }
    let unquoted = extracted.unquote()?;
    Ok(String::from_utf8_lossy(&unquoted).into_owned())
}

/// Decodes one `mysql.user` KV record into `(user, host, ShowCreateUserRow)`.
// glue: TableInfo-driven mysql.user decoder for SHOW CREATE USER
pub fn decode_show_create_user_row(
    tbl: &TableInfo,
    key: &[u8],
    val: &[u8],
) -> Result<(String, String, ShowCreateUserRow), Error> {
    let schema = ShowCreateUserCols::resolve(tbl)?;
    let col_types = schema.col_types();
    let handle_cols = handle_col_ids(tbl);
    let loc = utc();
    let decoded = decode_record_datums(key, val, &col_types, &handle_cols, &loc)?;
    let user = datum_string_or_empty(&decoded, schema.user.id)?;
    let host = datum_string_or_empty(&decoded, schema.host.id)?;
    let row = ShowCreateUserRow {
        plugin: datum_opt_str_or_enum(&decoded, schema.plugin)?,
        account_locked: datum_opt_str_or_enum(&decoded, schema.account_locked)?,
        user_attributes_metadata: extract_user_attribute_metadata(
            &decoded,
            schema.user_attributes,
        )?
        .unwrap_or_default(),
        token_issuer: datum_opt_str_or_enum(&decoded, schema.token_issuer)?,
        password_reuse_history: datum_opt_u64(&decoded, schema.password_reuse_history)?,
        password_reuse_time: datum_opt_u64(&decoded, schema.password_reuse_time)?,
        password_expired: datum_opt_str_or_enum(&decoded, schema.password_expired)?,
        password_lifetime: datum_opt_i64(&decoded, schema.password_lifetime)?,
        failed_login_attempts: extract_user_attr_path(
            &decoded,
            schema.user_attributes,
            &FAILED_LOGIN_ATTEMPTS_JSON_PATH,
        )?,
        password_lock_time_days: extract_user_attr_path(
            &decoded,
            schema.user_attributes,
            &PASSWORD_LOCK_TIME_DAYS_JSON_PATH,
        )?,
        authentication_string: datum_opt_str_or_enum(&decoded, schema.authentication_string)?,
        max_user_connections: datum_opt_i64(&decoded, schema.max_user_connections)?.unwrap_or(0),
        global_priv_json: None,
    };
    Ok((user, host, row))
}

/// Scans `mysql.user` (for `(user, host.to_lowercase())`) and `mysql.global_priv` (for
/// `(user, host)`) at a single fresh TSO snapshot for `SHOW CREATE USER`.
// glue: fresh-TSO direct KV read of mysql.user + mysql.global_priv replacing ExecRestrictedSQL
pub async fn load_show_create_user(
    store: &Arc<dyn Storage>,
    info_cache: &InfoCache,
    policy: &MetaReadPolicy,
    target_user: &str,
    target_host: &str,
) -> Result<Option<ShowCreateUserRow>, Error> {
    let Some(is) = info_cache.get_latest() else {
        return Ok(None);
    };
    let user_tbl = match is
        .table_by_name(Ctx::background(), &CIStr::new("mysql"), &CIStr::new("user"))
        .await
    {
        Ok(tbl_ref) => Arc::clone(tbl_ref.meta()),
        Err(_) => return Ok(None),
    };

    let schema = ShowCreateUserCols::resolve(&user_tbl)?;
    let col_types = schema.col_types();
    let handle_cols = handle_col_ids(&user_tbl);
    let loc = utc();

    let ver = store.current_version(GlobalTxnScope).await?;
    let snap = store.get_snapshot(ver);
    policy.apply_snapshot_options(
        snap.as_ref(),
        MetaReadTier::FullLoad,
        tidb_kv::option::InternalTxnPrivilege,
    );

    let target_host_lower = target_host.to_lowercase();
    let start = tc::gen_table_record_prefix(user_tbl.id);
    let end = start.prefix_next();
    let mut it = snap.iter(&start, &end).await?;
    let mut found: Option<ShowCreateUserRow> = None;
    let mut steps = 0usize;
    while it.valid() {
        let key_bytes = &it.key().0;
        if tc::is_record_key(key_bytes) {
            let decoded =
                decode_record_datums(key_bytes, it.value(), &col_types, &handle_cols, &loc)?;
            let u = datum_string_or_empty(&decoded, schema.user.id)?;
            let h = datum_string_or_empty(&decoded, schema.host.id)?;
            if u == target_user && h == target_host_lower {
                found = Some(ShowCreateUserRow {
                    plugin: datum_opt_str_or_enum(&decoded, schema.plugin)?,
                    account_locked: datum_opt_str_or_enum(&decoded, schema.account_locked)?,
                    user_attributes_metadata: extract_user_attribute_metadata(
                        &decoded,
                        schema.user_attributes,
                    )?
                    .unwrap_or_default(),
                    token_issuer: datum_opt_str_or_enum(&decoded, schema.token_issuer)?,
                    password_reuse_history: datum_opt_u64(&decoded, schema.password_reuse_history)?,
                    password_reuse_time: datum_opt_u64(&decoded, schema.password_reuse_time)?,
                    password_expired: datum_opt_str_or_enum(&decoded, schema.password_expired)?,
                    password_lifetime: datum_opt_i64(&decoded, schema.password_lifetime)?,
                    failed_login_attempts: extract_user_attr_path(
                        &decoded,
                        schema.user_attributes,
                        &FAILED_LOGIN_ATTEMPTS_JSON_PATH,
                    )?,
                    password_lock_time_days: extract_user_attr_path(
                        &decoded,
                        schema.user_attributes,
                        &PASSWORD_LOCK_TIME_DAYS_JSON_PATH,
                    )?,
                    authentication_string: datum_opt_str_or_enum(
                        &decoded,
                        schema.authentication_string,
                    )?,
                    max_user_connections: datum_opt_i64(&decoded, schema.max_user_connections)?
                        .unwrap_or(0),
                    global_priv_json: None,
                });
                break;
            }
        }
        it.next().await?;
        steps += 1;
        if steps.is_multiple_of(YIELD_STRIDE) {
            tokio::task::yield_now().await;
        }
    }
    it.close();

    let Some(mut row) = found else {
        return Ok(None);
    };

    // Match Go `SELECT Priv FROM mysql.global_priv WHERE User=%? AND Host=%?` (show.go:1888).
    if let Ok(gp_ref) = is
        .table_by_name(
            Ctx::background(),
            &CIStr::new("mysql"),
            &CIStr::new("global_priv"),
        )
        .await
    {
        let gp_tbl = Arc::clone(gp_ref.meta());
        if let (Ok(u_col), Ok(h_col), Ok(p_col)) = (
            req_col(&gp_tbl, "user"),
            req_col(&gp_tbl, "host"),
            req_col(&gp_tbl, "priv"),
        ) {
            let mut gp_types = HashMap::with_capacity(3);
            gp_types.insert(u_col.id, &u_col.field_type);
            gp_types.insert(h_col.id, &h_col.field_type);
            gp_types.insert(p_col.id, &p_col.field_type);
            let gp_handles = handle_col_ids(&gp_tbl);
            let gp_start = tc::gen_table_record_prefix(gp_tbl.id);
            let gp_end = gp_start.prefix_next();
            let mut gp_it = snap.iter(&gp_start, &gp_end).await?;
            let mut gp_steps = 0usize;
            let mut gp_matches: Vec<String> = Vec::new();
            while gp_it.valid() {
                let key_bytes = &gp_it.key().0;
                if tc::is_record_key(key_bytes) {
                    let decoded = decode_record_datums(
                        key_bytes,
                        gp_it.value(),
                        &gp_types,
                        &gp_handles,
                        &loc,
                    )?;
                    let u = datum_string_or_empty(&decoded, u_col.id)?;
                    let h = datum_string_or_empty(&decoded, h_col.id)?;
                    if u == target_user && h == target_host {
                        gp_matches.push(datum_string_or_empty(&decoded, p_col.id)?);
                    }
                }
                gp_it.next().await?;
                gp_steps += 1;
                if gp_steps.is_multiple_of(YIELD_STRIDE) {
                    tokio::task::yield_now().await;
                }
            }
            gp_it.close();
            if gp_matches.len() == 1 {
                row.global_priv_json = gp_matches.into_iter().next();
            }
        }
    }

    Ok(Some(row))
}

#[cfg(test)]
mod tests {
    use super::*;
    use tidb_base::mysql;
    use tidb_codec::codec::encode_key;
    use tidb_kv::key::{Handle, IntHandle, new_common_handle};
    use tidb_model::{IndexColumn, IndexInfo, StatePublic};
    use tidb_tablecodec::rowcodec::Encoder as RowEncoder;
    use tidb_types::datum::{new_datum, new_string_datum};
    use tidb_types::field_type::new_field_type;
    use tidb_types::json::parse_binary_json_from_string;

    fn mk_col(id: i64, offset: isize, name: &str, tp: u8) -> Arc<ColumnInfo> {
        let mut ft = new_field_type(tp);
        if tp == mysql::TypeString || tp == mysql::TypeVarchar {
            ft.set_charset("utf8mb4");
            ft.set_collate("utf8mb4_bin");
        }
        Arc::new(ColumnInfo {
            id,
            name: CIStr::new(name),
            offset,
            field_type: ft,
            state: StatePublic,
            ..ColumnInfo::default()
        })
    }

    fn mysql_user_table_info(is_common_handle: bool, with_attr_col: bool) -> TableInfo {
        let mut cols = vec![
            mk_col(10, 0, "Host", mysql::TypeString),
            mk_col(20, 1, "User", mysql::TypeString),
            mk_col(30, 2, "authentication_string", mysql::TypeBlob),
        ];
        if with_attr_col {
            // Non-contiguous column ID simulating ALTER TABLE ADD COLUMN at bootstrap v95.
            cols.push(mk_col(95, 3, "User_attributes", mysql::TypeJSON));
        }
        let indices = if is_common_handle {
            Some(vec![Arc::new(IndexInfo {
                id: 1,
                name: CIStr::new("PRIMARY"),
                primary: true,
                unique: true,
                state: StatePublic,
                columns: Some(vec![
                    IndexColumn {
                        name: CIStr::new("Host"),
                        offset: 0,
                        length: -1,
                        use_changing_type: false,
                    },
                    IndexColumn {
                        name: CIStr::new("User"),
                        offset: 1,
                        length: -1,
                        use_changing_type: false,
                    },
                ]),
                ..IndexInfo::default()
            })])
        } else {
            None
        };
        TableInfo {
            id: 5,
            name: CIStr::new("user"),
            is_common_handle,
            columns: Some(cols),
            indices,
            state: StatePublic,
            ..TableInfo::default()
        }
    }

    fn json_datum(s: &str) -> Datum {
        let bj = parse_binary_json_from_string(s.as_bytes()).unwrap();
        let mut d = Datum::default();
        d.set_mysql_json(bj);
        d
    }

    #[test]
    fn decode_v2_and_v1_rows_including_legacy_missing_user_attributes() {
        let tbl = mysql_user_table_info(false, true);
        let key = tc::encode_row_key(tbl.id, &Handle::Int(IntHandle(1)).encoded());
        let loc = utc();
        let mut enc = RowEncoder::with_enable(true);

        // 1. Row format v2 with nested metadata object.
        let v2_obj = tc::encode_row(
            Some(&loc),
            &[
                new_string_datum("%"),
                new_string_datum("alice"),
                json_datum(r#"{"metadata":{"age":20,"name":"alice"}}"#),
            ],
            &[10, 20, 95],
            None,
            Some(&mut enc),
        )
        .unwrap();
        let row = decode_user_attributes_row(&tbl, &key.0, &v2_obj).unwrap();
        assert_eq!(row.user, "alice");
        assert_eq!(row.host, "%");
        assert_eq!(
            row.attribute.as_deref(),
            Some(r#"{"age": 20, "name": "alice"}"#)
        );

        // 2. Row format v2 with {"metadata": null} -> Some("null"), {"metadata": ""} -> None, {} -> None, {"metadata": {}} -> Some("{}").
        for (raw, expected) in [
            (r#"{"metadata": null}"#, Some("null")),
            (r#"{"metadata": ""}"#, None),
            (r#"{}"#, None),
            (r#"{"metadata": {}}"#, Some("{}")),
            (r#"{"metadata": "plain"}"#, Some("plain")),
        ] {
            let encoded = tc::encode_row(
                Some(&loc),
                &[
                    new_string_datum("localhost"),
                    new_string_datum("bob"),
                    json_datum(raw),
                ],
                &[10, 20, 95],
                None,
                Some(&mut enc),
            )
            .unwrap();
            let decoded = decode_user_attributes_row(&tbl, &key.0, &encoded).unwrap();
            assert_eq!(decoded.attribute.as_deref(), expected, "raw={raw}");
        }

        // 3. Row format v2 legacy pre-v95 row (column 95 omitted from row bytes) -> None.
        let v2_legacy = tc::encode_row(
            Some(&loc),
            &[new_string_datum("%"), new_string_datum("legacy_v2")],
            &[10, 20],
            None,
            Some(&mut enc),
        )
        .unwrap();
        let decoded = decode_user_attributes_row(&tbl, &key.0, &v2_legacy).unwrap();
        assert_eq!(decoded.user, "legacy_v2");
        assert_eq!(decoded.host, "%");
        assert_eq!(decoded.attribute, None);

        // 4. Row format v1 (enable = false) with User_attributes present AND legacy omitted.
        let mut enc_v1 = RowEncoder::with_enable(false);
        let v1_with = tc::encode_row(
            Some(&loc),
            &[
                new_string_datum("127.0.0.1"),
                new_string_datum("v1_user"),
                json_datum(r#"{"metadata":{"role":"ro"}}"#),
            ],
            &[10, 20, 95],
            None,
            Some(&mut enc_v1),
        )
        .unwrap();
        let decoded = decode_user_attributes_row(&tbl, &key.0, &v1_with).unwrap();
        assert_eq!(decoded.user, "v1_user");
        assert_eq!(decoded.host, "127.0.0.1");
        assert_eq!(decoded.attribute.as_deref(), Some(r#"{"role": "ro"}"#));

        let v1_legacy = tc::encode_row(
            Some(&loc),
            &[new_string_datum("%"), new_string_datum("v1_legacy")],
            &[10, 20],
            None,
            Some(&mut enc_v1),
        )
        .unwrap();
        let decoded = decode_user_attributes_row(&tbl, &key.0, &v1_legacy).unwrap();
        assert_eq!(decoded.user, "v1_legacy");
        assert_eq!(decoded.host, "%");
        assert_eq!(decoded.attribute, None);

        // 5. Row format v2 with explicit SQL NULL for User_attributes -> None.
        let v2_null = tc::encode_row(
            Some(&loc),
            &[
                new_string_datum("%"),
                new_string_datum("null_attr"),
                new_datum(tidb_types::datum::GoValue::Nil),
            ],
            &[10, 20, 95],
            None,
            Some(&mut enc),
        )
        .unwrap();
        let decoded = decode_user_attributes_row(&tbl, &key.0, &v2_null).unwrap();
        assert_eq!(decoded.attribute, None);
    }

    #[test]
    fn decode_common_handle_and_table_without_attr_column() {
        // Common-handle PRIMARY KEY (Host, User): Host/User come from record key, attr from value.
        let tbl = mysql_user_table_info(true, true);
        let loc = utc();
        let mut encoded_pk = Vec::new();
        encode_key(
            &loc,
            &mut encoded_pk,
            &[new_string_datum("10.0.%"), new_string_datum("clustered_u")],
        )
        .unwrap();
        let ch = Handle::Common(Arc::new(new_common_handle(encoded_pk).unwrap()));
        let key = tc::encode_row_key(tbl.id, &ch.encoded());
        let mut enc = RowEncoder::with_enable(true);
        let val = tc::encode_row(
            Some(&loc),
            &[json_datum(r#"{"metadata":{"env":"prod"}}"#)],
            &[95],
            None,
            Some(&mut enc),
        )
        .unwrap();
        let decoded = decode_user_attributes_row(&tbl, &key.0, &val).unwrap();
        assert_eq!(decoded.host, "10.0.%");
        assert_eq!(decoded.user, "clustered_u");
        assert_eq!(decoded.attribute.as_deref(), Some(r#"{"env": "prod"}"#));

        // TableInfo that itself lacks User_attributes column -> attribute is None.
        let old_tbl = mysql_user_table_info(false, false);
        let int_key = tc::encode_row_key(old_tbl.id, &Handle::Int(IntHandle(2)).encoded());
        let val_old = tc::encode_row(
            Some(&loc),
            &[new_string_datum("%"), new_string_datum("old_schema_u")],
            &[10, 20],
            None,
            Some(&mut enc),
        )
        .unwrap();
        let decoded = decode_user_attributes_row(&old_tbl, &int_key.0, &val_old).unwrap();
        assert_eq!(decoded.user, "old_schema_u");
        assert_eq!(decoded.attribute, None);
    }

    #[test]
    fn decode_show_create_user_row_fields_and_json_paths() {
        let mut acct_col = (*mk_col(31, 3, "Account_locked", mysql::TypeEnum)).clone();
        acct_col
            .field_type
            .set_elems(Some(vec![b"N".to_vec(), b"Y".to_vec()]));
        let mut exp_col = (*mk_col(36, 8, "Password_expired", mysql::TypeEnum)).clone();
        exp_col
            .field_type
            .set_elems(Some(vec![b"N".to_vec(), b"Y".to_vec()]));
        let tbl = TableInfo {
            id: 77,
            name: CIStr::new("user"),
            columns: Some(vec![
                mk_col(10, 0, "Host", mysql::TypeString),
                mk_col(20, 1, "User", mysql::TypeString),
                mk_col(30, 2, "plugin", mysql::TypeString),
                Arc::new(acct_col),
                mk_col(32, 4, "user_attributes", mysql::TypeJSON),
                mk_col(33, 5, "Token_issuer", mysql::TypeVarchar),
                mk_col(34, 6, "Password_reuse_history", mysql::TypeShort),
                mk_col(35, 7, "Password_reuse_time", mysql::TypeShort),
                Arc::new(exp_col),
                mk_col(37, 9, "Password_lifetime", mysql::TypeShort),
                mk_col(38, 10, "authentication_string", mysql::TypeVarchar),
                mk_col(39, 11, "Max_user_connections", mysql::TypeLong),
            ]),
            ..TableInfo::default()
        };
        let loc = utc();
        let key = tc::encode_row_key(tbl.id, &Handle::Int(IntHandle(1)).encoded());
        let mut enc = RowEncoder::with_enable(true);
        let locked_enum = tidb_types::datum::new_mysql_enum_datum(tidb_types::enum_type::Enum {
            name: b"N".to_vec(),
            value: 1,
        });
        let expired_enum = tidb_types::datum::new_mysql_enum_datum(tidb_types::enum_type::Enum {
            name: b"N".to_vec(),
            value: 1,
        });
        let val = tc::encode_row(
            Some(&loc),
            &[
                new_string_datum("%"),
                new_string_datum("alice"),
                new_string_datum("caching_sha2_password"),
                locked_enum,
                json_datum(
                    r#"{"metadata":{"team":"db"},"Password_locking":{"failed_login_attempts":3,"password_lock_time_days":-1}}"#,
                ),
                new_string_datum("issuerA"),
                tidb_types::datum::new_uint_datum(5),
                tidb_types::datum::new_uint_datum(30),
                expired_enum,
                tidb_types::datum::new_int_datum(90),
                new_string_datum("$A$005$hash"),
                tidb_types::datum::new_int_datum(12),
            ],
            &[10, 20, 30, 31, 32, 33, 34, 35, 36, 37, 38, 39],
            None,
            Some(&mut enc),
        )
        .unwrap();

        let (u, h, row) = decode_show_create_user_row(&tbl, &key.0, &val).unwrap();
        assert_eq!(u, "alice");
        assert_eq!(h, "%");
        assert_eq!(row.plugin, "caching_sha2_password");
        assert_eq!(row.account_locked, "N");
        assert_eq!(row.user_attributes_metadata, r#"{"team": "db"}"#);
        assert_eq!(row.token_issuer, "issuerA");
        assert_eq!(row.password_reuse_history, Some(5));
        assert_eq!(row.password_reuse_time, Some(30));
        assert_eq!(row.password_expired, "N");
        assert_eq!(row.password_lifetime, Some(90));
        assert_eq!(row.failed_login_attempts, "3");
        assert_eq!(row.password_lock_time_days, "-1");
        assert_eq!(row.authentication_string, "$A$005$hash");
        assert_eq!(row.max_user_connections, 12);
    }
}
