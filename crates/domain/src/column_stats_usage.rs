//! go-file: pkg/statistics/handle/usage/predicatecolumn/predicate_column.go
//!
//! Direct read-only KV loader for `mysql.column_stats_usage` (`D12.12 SHOW6b`).
//!
//! Scans `mysql.column_stats_usage` at a fresh TSO snapshot using `TableInfo`-driven column
//! metadata (supporting v1/v2 row formats and clustered common-handle keys `(table_id, column_id)`),
//! decoding `TIMESTAMP` columns in UTC so downstream `SHOW COLUMN_STATS_USAGE` formatting converts
//! to the session time zone without double timezone shifts.

use std::collections::HashMap;
use std::sync::Arc;

use tidb_base::Error;
use tidb_base::gostd::time::{self as gotime, Location, utc};
use tidb_base::mysql::{self, has_pri_key_flag};
use tidb_codec::codec::encode_key;
use tidb_infoschema::InfoCache;
use tidb_infoschema::infoschema_v2::Ctx;
use tidb_kv::kv::Storage;
use tidb_kv::txn_scope_var::GlobalTxnScope;
use tidb_model::{ColumnInfo, TableInfo, TableItemID};
use tidb_parser::model::CIStr;
use tidb_parser::types::FieldType;
use tidb_statistics::json_dump::ColStatsTimeInfo;
use tidb_tablecodec::tablecodec as tc;
use tidb_types::datum::{Datum, KindInt64, KindMysqlTime, KindUint64, new_int_datum};
use tidb_types::fsp::DefaultFsp;
use tidb_types::time::{from_go_time, new_time};

use crate::meta_policy::{MetaReadPolicy, MetaReadTier};

const YIELD_STRIDE: usize = 256;

/// One decoded row from `mysql.column_stats_usage` for `SHOW COLUMN_STATS_USAGE`.
#[derive(Clone, Debug, PartialEq)]
pub struct ColumnStatsUsageRow {
    pub table_id: i64,
    pub column_id: i64,
    pub last_used_at_utc: Option<gotime::Time>,
    pub last_analyzed_at_utc: Option<gotime::Time>,
}

struct ColStatsUsageCols<'a> {
    table_id: &'a ColumnInfo,
    column_id: &'a ColumnInfo,
    last_used_at: Option<&'a ColumnInfo>,
    last_analyzed_at: Option<&'a ColumnInfo>,
}

impl<'a> ColStatsUsageCols<'a> {
    // glue: resolve mysql.column_stats_usage columns by lowercase name from TableInfo
    fn resolve(tbl: &'a TableInfo) -> Result<Self, Error> {
        Ok(Self {
            table_id: req_col(tbl, "table_id")?,
            column_id: req_col(tbl, "column_id")?,
            last_used_at: opt_col(tbl, "last_used_at"),
            last_analyzed_at: opt_col(tbl, "last_analyzed_at"),
        })
    }

    // glue: build col_id -> FieldType map for tablecodec row decoding
    fn col_types(&self) -> HashMap<i64, &'a FieldType> {
        let mut m = HashMap::with_capacity(4);
        m.insert(self.table_id.id, &self.table_id.field_type);
        m.insert(self.column_id.id, &self.column_id.field_type);
        if let Some(c) = self.last_used_at {
            m.insert(c.id, &c.field_type);
        }
        if let Some(c) = self.last_analyzed_at {
            m.insert(c.id, &c.field_type);
        }
        m
    }
}

// glue: find required column by lowercase name
fn req_col<'a>(tbl: &'a TableInfo, name: &str) -> Result<&'a ColumnInfo, Error> {
    opt_col(tbl, name).ok_or_else(|| {
        tidb_base::errors::new(format!("mysql.{} has no {} column", tbl.name.l, name))
    })
}

// glue: find optional column by lowercase name
fn opt_col<'a>(tbl: &'a TableInfo, name: &str) -> Option<&'a ColumnInfo> {
    tbl.columns
        .as_deref()
        .unwrap_or(&[])
        .iter()
        .find(|c| c.name.l == name)
        .map(|c| c.as_ref())
}

// glue: compute handle column IDs from TableInfo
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

// glue: extract optional i64 datum (NULL -> None)
fn datum_opt_i64(row: &HashMap<i64, Datum>, col_id: i64) -> Result<Option<i64>, Error> {
    let Some(d) = row.get(&col_id) else {
        return Ok(None);
    };
    if d.is_null() {
        return Ok(None);
    }
    match d.kind() {
        k if k == KindInt64 => Ok(Some(d.get_int64())),
        k if k == KindUint64 => Ok(Some(d.get_uint64() as i64)),
        other => Err(tidb_base::errors::new(format!(
            "unexpected datum kind {other} for integer column {col_id} in mysql.column_stats_usage"
        ))),
    }
}

// glue: extract optional UTC Go time from TIMESTAMP/DATETIME column decoded in UTC
fn datum_opt_utc_time(
    row: &HashMap<i64, Datum>,
    col: Option<&ColumnInfo>,
    utc_loc: &Arc<Location>,
) -> Result<Option<gotime::Time>, Error> {
    let Some(c) = col else {
        return Ok(None);
    };
    let Some(d) = row.get(&c.id) else {
        return Ok(None);
    };
    if d.is_null() {
        return Ok(None);
    }
    if d.kind() != KindMysqlTime {
        return Err(tidb_base::errors::new(format!(
            "unexpected datum kind {} for time column {} in mysql.column_stats_usage",
            d.kind(),
            c.id
        )));
    }
    let t = d.get_mysql_time();
    if t.is_zero() {
        return Ok(None);
    }
    let (gt, res) = t.go_time(utc_loc);
    res?;
    Ok(Some(gt))
}

/// Decodes one `mysql.column_stats_usage` KV record into [`ColumnStatsUsageRow`].
/// Returns `Ok(None)` when `table_id` or `column_id` is SQL `NULL` (matching Go `loadColumnStatsUsage`).
// glue: TableInfo-driven v1/v2 mysql.column_stats_usage row decoder
pub fn decode_column_stats_usage_row(
    tbl: &TableInfo,
    key: &[u8],
    val: &[u8],
) -> Result<Option<ColumnStatsUsageRow>, Error> {
    let schema = ColStatsUsageCols::resolve(tbl)?;
    let col_types = schema.col_types();
    let handle_cols = handle_col_ids(tbl);
    let loc = utc();
    let decoded = decode_record_datums(key, val, &col_types, &handle_cols, &loc)?;
    let (Some(table_id), Some(column_id)) = (
        datum_opt_i64(&decoded, schema.table_id.id)?,
        datum_opt_i64(&decoded, schema.column_id.id)?,
    ) else {
        return Ok(None);
    };
    Ok(Some(ColumnStatsUsageRow {
        table_id,
        column_id,
        last_used_at_utc: datum_opt_utc_time(&decoded, schema.last_used_at, &loc)?,
        last_analyzed_at_utc: datum_opt_utc_time(&decoded, schema.last_analyzed_at, &loc)?,
    }))
}

/// Scans `mysql.column_stats_usage` at a fresh TSO snapshot and returns all rows.
///
/// Returns `Ok(Vec::new())` when `InfoSchema` is not initialized or `mysql.column_stats_usage`
/// does not exist in the schema.
// glue: fresh-TSO direct KV scan of mysql.column_stats_usage for SHOW COLUMN_STATS_USAGE
pub async fn load_column_stats_usage(
    store: &Arc<dyn Storage>,
    info_cache: &InfoCache,
    policy: &MetaReadPolicy,
) -> Result<Vec<ColumnStatsUsageRow>, Error> {
    load_column_stats_usage_inner(store, info_cache, policy, None).await
}

/// Loads `mysql.column_stats_usage` rows for a single `table_id` in UTC for `/stats/dump/*`.
// go: pkg/statistics/handle/usage/predicatecolumn/predicate_column.go LoadColumnStatsUsageForTable L2 (direct KV scan of mysql.column_stats_usage filtered by table_id instead of SQL)
pub async fn load_column_stats_usage_for_table(
    store: &Arc<dyn Storage>,
    info_cache: &InfoCache,
    policy: &MetaReadPolicy,
    table_id: i64,
) -> Result<HashMap<TableItemID, ColStatsTimeInfo>, Error> {
    let rows = load_column_stats_usage_inner(store, info_cache, policy, Some(table_id)).await?;
    let mut out = HashMap::with_capacity(rows.len());
    for row in rows {
        let fmt_utc = |opt: Option<gotime::Time>| -> Option<String> {
            opt.map(|gt| {
                let t = new_time(from_go_time(&gt), mysql::TypeTimestamp, DefaultFsp);
                String::from_utf8_lossy(&t.string()).into_owned()
            })
        };
        let key = TableItemID {
            table_id: row.table_id,
            id: row.column_id,
            is_index: false,
            is_sync_load_failed: false,
        };
        out.insert(
            key,
            ColStatsTimeInfo {
                last_used_at: fmt_utc(row.last_used_at_utc),
                last_analyzed_at: fmt_utc(row.last_analyzed_at_utc),
            },
        );
    }
    Ok(out)
}

// glue: checks whether tbl uses a clustered common-handle PK starting with `table_id`
fn clustered_pk_starts_with_table_id(tbl: &TableInfo) -> bool {
    if !tbl.is_common_handle {
        return false;
    }
    let Some(pk) = tbl
        .indices
        .as_deref()
        .unwrap_or(&[])
        .iter()
        .find(|i| i.primary)
    else {
        return false;
    };
    pk.columns
        .as_deref()
        .unwrap_or(&[])
        .first()
        .is_some_and(|c| c.name.l == "table_id")
}

// go: pkg/statistics/handle/usage/predicatecolumn/predicate_column.go loadColumnStatsUsage L2 (direct KV scan of mysql.column_stats_usage with optional table_id prefix seek instead of SQL)
async fn load_column_stats_usage_inner(
    store: &Arc<dyn Storage>,
    info_cache: &InfoCache,
    policy: &MetaReadPolicy,
    table_id_filter: Option<i64>,
) -> Result<Vec<ColumnStatsUsageRow>, Error> {
    let Some(is) = info_cache.get_latest() else {
        return Ok(Vec::new());
    };
    let tbl = match is
        .table_by_name(
            Ctx::background(),
            &CIStr::new("mysql"),
            &CIStr::new("column_stats_usage"),
        )
        .await
    {
        Ok(tbl_ref) => Arc::clone(tbl_ref.meta()),
        Err(_) => return Ok(Vec::new()),
    };

    let schema = ColStatsUsageCols::resolve(&tbl)?;
    let col_types = schema.col_types();
    let handle_cols = handle_col_ids(&tbl);
    let loc = utc();

    let ver = store.current_version(GlobalTxnScope).await?;
    let snap = store.get_snapshot(ver);
    policy.apply_snapshot_options(
        snap.as_ref(),
        MetaReadTier::FullLoad,
        tidb_kv::option::InternalTxnStats,
    );

    let (start, end) = match table_id_filter {
        Some(tid) if clustered_pk_starts_with_table_id(&tbl) => {
            let mut enc = Vec::new();
            encode_key(&loc, &mut enc, &[new_int_datum(tid)])?;
            let s = tc::encode_row_key(tbl.id, &enc);
            let e = s.prefix_next();
            (s, e)
        }
        _ => {
            let s = tc::gen_table_record_prefix(tbl.id);
            let e = s.prefix_next();
            (s, e)
        }
    };
    let mut it = snap.iter(&start, &end).await?;
    let mut rows = Vec::new();
    let mut steps = 0usize;
    while it.valid() {
        let key_bytes = &it.key().0;
        if tc::is_record_key(key_bytes) {
            let decoded =
                decode_record_datums(key_bytes, it.value(), &col_types, &handle_cols, &loc)?;
            if let (Some(table_id), Some(column_id)) = (
                datum_opt_i64(&decoded, schema.table_id.id)?,
                datum_opt_i64(&decoded, schema.column_id.id)?,
            ) && table_id_filter.is_none_or(|want| table_id == want)
            {
                rows.push(ColumnStatsUsageRow {
                    table_id,
                    column_id,
                    last_used_at_utc: datum_opt_utc_time(&decoded, schema.last_used_at, &loc)?,
                    last_analyzed_at_utc: datum_opt_utc_time(
                        &decoded,
                        schema.last_analyzed_at,
                        &loc,
                    )?,
                });
            }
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
    use tidb_kv::key::{Handle, new_common_handle};
    use tidb_model::{IndexColumn, IndexInfo, StatePublic};
    use tidb_tablecodec::rowcodec::Encoder as RowEncoder;
    use tidb_types::datum::{GoValue, new_datum, new_int_datum, new_time_datum};
    use tidb_types::field_type::new_field_type;
    use tidb_types::time::{from_go_time, new_time};

    fn mk_col(id: i64, offset: isize, name: &str, tp: u8) -> Arc<ColumnInfo> {
        Arc::new(ColumnInfo {
            id,
            name: CIStr::new(name),
            offset,
            field_type: new_field_type(tp),
            state: StatePublic,
            ..ColumnInfo::default()
        })
    }

    #[test]
    fn decode_common_handle_column_stats_usage_row() {
        let tbl = TableInfo {
            id: 91,
            name: CIStr::new("column_stats_usage"),
            is_common_handle: true,
            columns: Some(vec![
                mk_col(1, 0, "table_id", mysql::TypeLonglong),
                mk_col(2, 1, "column_id", mysql::TypeLonglong),
                mk_col(3, 2, "last_used_at", mysql::TypeTimestamp),
                mk_col(4, 3, "last_analyzed_at", mysql::TypeTimestamp),
            ]),
            indices: Some(vec![Arc::new(IndexInfo {
                id: 1,
                name: CIStr::new("PRIMARY"),
                primary: true,
                unique: true,
                state: StatePublic,
                columns: Some(vec![
                    IndexColumn {
                        name: CIStr::new("table_id"),
                        offset: 0,
                        length: -1,
                        use_changing_type: false,
                    },
                    IndexColumn {
                        name: CIStr::new("column_id"),
                        offset: 1,
                        length: -1,
                        use_changing_type: false,
                    },
                ]),
                ..IndexInfo::default()
            })]),
            ..TableInfo::default()
        };

        let loc = utc();
        let mut encoded_pk = Vec::new();
        encode_key(
            &loc,
            &mut encoded_pk,
            &[new_int_datum(42), new_int_datum(7)],
        )
        .unwrap();
        let ch = Handle::Common(Arc::new(new_common_handle(encoded_pk).unwrap()));
        let key = tc::encode_row_key(tbl.id, &ch.encoded());

        let used_t = gotime::date(2026, 6, 15, 10, 20, 30, 0, &loc);
        let analyzed_t = gotime::date(2026, 6, 15, 12, 0, 0, 0, &loc);
        let mut enc = RowEncoder::with_enable(true);
        let val = tc::encode_row(
            Some(&loc),
            &[
                new_time_datum(new_time(from_go_time(&used_t), mysql::TypeTimestamp, 0)),
                new_time_datum(new_time(from_go_time(&analyzed_t), mysql::TypeTimestamp, 0)),
            ],
            &[3, 4],
            None,
            Some(&mut enc),
        )
        .unwrap();

        let row = decode_column_stats_usage_row(&tbl, &key.0, &val)
            .unwrap()
            .expect("row present");
        assert_eq!(row.table_id, 42);
        assert_eq!(row.column_id, 7);
        assert_eq!(
            row.last_used_at_utc.as_ref().map(|t| t.unix()),
            Some(used_t.unix())
        );
        assert_eq!(
            row.last_analyzed_at_utc.as_ref().map(|t| t.unix()),
            Some(analyzed_t.unix())
        );

        // NULL timestamps decode to None.
        let val_null = tc::encode_row(
            Some(&loc),
            &[new_datum(GoValue::Nil), new_datum(GoValue::Nil)],
            &[3, 4],
            None,
            Some(&mut enc),
        )
        .unwrap();
        let row_null = decode_column_stats_usage_row(&tbl, &key.0, &val_null)
            .unwrap()
            .expect("row present");
        assert!(row_null.last_used_at_utc.is_none());
        assert!(row_null.last_analyzed_at_utc.is_none());
    }
}
