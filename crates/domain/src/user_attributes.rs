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
use tidb_types::datum::{Datum, KindBytes, KindMysqlJSON, KindString};
use tidb_types::json::{JSONPathExpression, parse_json_path_expr};

use crate::meta_policy::{MetaReadPolicy, MetaReadTier};

const YIELD_STRIDE: usize = 256;

static METADATA_JSON_PATH: LazyLock<JSONPathExpression> = LazyLock::new(|| {
    parse_json_path_expr(b"$.metadata").expect("valid constant JSON path $.metadata")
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
}
