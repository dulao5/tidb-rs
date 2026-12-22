//! Direct read-only KV loader for `mysql.analyze_jobs` (`D12.13 CSD3`,
//! `specs/D12.13-infoschema-reader/cluster-storage-diag-spec.md` §4.2).
//!
//! Scans `mysql.analyze_jobs` at a fresh TSO snapshot using `TableInfo`-driven column metadata
//! (supporting v1/v2 row formats), decodes `TIMESTAMP` columns in UTC so downstream formatting
//! avoids double timezone shifts, sorts by `(update_time DESC, id DESC)`, and returns the latest
//! `MAX_ANALYZE_JOBS` (30) rows without internal SQL execution.

use std::collections::HashMap;
use std::sync::Arc;

use tidb_base::Error;
use tidb_base::gostd::time::{self as gotime, Location, utc};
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
    Datum, KindBytes, KindInt64, KindMysqlEnum, KindMysqlTime, KindString, KindUint64,
};

use crate::meta_policy::{MetaReadPolicy, MetaReadTier};

const YIELD_STRIDE: usize = 256;

/// Matches Go `dataForAnalyzeStatusHelper` `const maxAnalyzeJobs = 30`.
pub const MAX_ANALYZE_JOBS: usize = 30;

/// One decoded row from `mysql.analyze_jobs` for `INFORMATION_SCHEMA.ANALYZE_STATUS`.
#[derive(Clone, Debug, PartialEq)]
pub struct AnalyzeJobRow {
    pub id: u64,
    pub update_time_utc: Option<gotime::Time>,
    pub table_schema: String,
    pub table_name: String,
    pub partition_name: String,
    pub job_info: String,
    pub processed_rows: i64,
    pub start_time_utc: Option<gotime::Time>,
    pub end_time_utc: Option<gotime::Time>,
    pub state: String,
    pub fail_reason: Option<String>,
    pub instance: String,
    pub process_id: Option<u64>,
}

struct AnalyzeJobCols<'a> {
    id: &'a ColumnInfo,
    update_time: &'a ColumnInfo,
    table_schema: &'a ColumnInfo,
    table_name: &'a ColumnInfo,
    partition_name: &'a ColumnInfo,
    job_info: &'a ColumnInfo,
    processed_rows: &'a ColumnInfo,
    start_time: &'a ColumnInfo,
    end_time: &'a ColumnInfo,
    state: &'a ColumnInfo,
    fail_reason: &'a ColumnInfo,
    instance: &'a ColumnInfo,
    process_id: &'a ColumnInfo,
}

impl<'a> AnalyzeJobCols<'a> {
    // glue: resolve mysql.analyze_jobs columns by lowercase name from TableInfo
    fn resolve(tbl: &'a TableInfo) -> Result<Self, Error> {
        Ok(Self {
            id: req_col(tbl, "id")?,
            update_time: req_col(tbl, "update_time")?,
            table_schema: req_col(tbl, "table_schema")?,
            table_name: req_col(tbl, "table_name")?,
            partition_name: req_col(tbl, "partition_name")?,
            job_info: req_col(tbl, "job_info")?,
            processed_rows: req_col(tbl, "processed_rows")?,
            start_time: req_col(tbl, "start_time")?,
            end_time: req_col(tbl, "end_time")?,
            state: req_col(tbl, "state")?,
            fail_reason: req_col(tbl, "fail_reason")?,
            instance: req_col(tbl, "instance")?,
            process_id: req_col(tbl, "process_id")?,
        })
    }

    // glue: build colID -> &FieldType map for tablecodec::decode_row_to_datum_map
    fn col_types(&self) -> HashMap<i64, &'a FieldType> {
        let mut m = HashMap::with_capacity(13);
        m.insert(self.id.id, &self.id.field_type);
        m.insert(self.update_time.id, &self.update_time.field_type);
        m.insert(self.table_schema.id, &self.table_schema.field_type);
        m.insert(self.table_name.id, &self.table_name.field_type);
        m.insert(self.partition_name.id, &self.partition_name.field_type);
        m.insert(self.job_info.id, &self.job_info.field_type);
        m.insert(self.processed_rows.id, &self.processed_rows.field_type);
        m.insert(self.start_time.id, &self.start_time.field_type);
        m.insert(self.end_time.id, &self.end_time.field_type);
        m.insert(self.state.id, &self.state.field_type);
        m.insert(self.fail_reason.id, &self.fail_reason.field_type);
        m.insert(self.instance.id, &self.instance.field_type);
        m.insert(self.process_id.id, &self.process_id.field_type);
        m
    }
}

// glue: find required column in TableInfo by lowercase name
fn req_col<'a>(tbl: &'a TableInfo, name: &str) -> Result<&'a ColumnInfo, Error> {
    tbl.columns
        .as_deref()
        .unwrap_or(&[])
        .iter()
        .find(|c| c.name.l == name)
        .map(|c| c.as_ref())
        .ok_or_else(|| {
            tidb_base::errors::new(format!("mysql.{} has no {} column", tbl.name.l, name))
        })
}

// glue: compute handle column IDs from TableInfo (supports both int-handle and clustered common-handle)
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

// glue: extract optional UTF-8 string from Datum
fn datum_opt_string(row: &HashMap<i64, Datum>, col_id: i64) -> Result<Option<String>, Error> {
    let Some(d) = row.get(&col_id) else {
        return Ok(None);
    };
    if d.is_null() {
        return Ok(None);
    }
    match d.kind() {
        k if k == KindString => Ok(Some(String::from_utf8_lossy(d.get_string()).into_owned())),
        k if k == KindBytes => Ok(Some(String::from_utf8_lossy(d.get_bytes()).into_owned())),
        other => Err(tidb_base::errors::new(format!(
            "unexpected datum kind {other} for string column {col_id} in mysql.analyze_jobs"
        ))),
    }
}

// glue: extract UTF-8 string from Datum (empty when absent/null)
fn datum_string_or_empty(row: &HashMap<i64, Datum>, col_id: i64) -> Result<String, Error> {
    Ok(datum_opt_string(row, col_id)?.unwrap_or_default())
}

// glue: extract ENUM string from Datum (matches Go chunkRow.GetEnum(7).String())
fn datum_enum_string(row: &HashMap<i64, Datum>, col_id: i64) -> Result<String, Error> {
    let Some(d) = row.get(&col_id) else {
        return Ok(String::new());
    };
    if d.is_null() {
        return Ok(String::new());
    }
    match d.kind() {
        k if k == KindMysqlEnum => {
            Ok(String::from_utf8_lossy(&d.get_mysql_enum().name).into_owned())
        }
        k if k == KindString => Ok(String::from_utf8_lossy(d.get_string()).into_owned()),
        k if k == KindBytes => Ok(String::from_utf8_lossy(d.get_bytes()).into_owned()),
        other => Err(tidb_base::errors::new(format!(
            "unexpected datum kind {other} for enum column {col_id} in mysql.analyze_jobs"
        ))),
    }
}

// glue: extract optional u64 from Datum
fn datum_opt_u64(row: &HashMap<i64, Datum>, col_id: i64) -> Result<Option<u64>, Error> {
    let Some(d) = row.get(&col_id) else {
        return Ok(None);
    };
    if d.is_null() {
        return Ok(None);
    }
    match d.kind() {
        k if k == KindUint64 => Ok(Some(d.get_uint64())),
        k if k == KindInt64 => Ok(Some(d.get_int64() as u64)),
        other => Err(tidb_base::errors::new(format!(
            "unexpected datum kind {other} for integer column {col_id} in mysql.analyze_jobs"
        ))),
    }
}

// glue: extract i64 from Datum (0 when absent/null)
fn datum_i64_or_zero(row: &HashMap<i64, Datum>, col_id: i64) -> Result<i64, Error> {
    Ok(datum_opt_u64(row, col_id)?.map_or(0, |v| v as i64))
}

// glue: decode TIMESTAMP datum into UTC gotime::Time; NULL or zero timestamp maps to Ok(None) (matching CONVERT_TZ)
fn datum_opt_utc_time(
    row: &HashMap<i64, Datum>,
    col_id: i64,
    utc_loc: &Arc<Location>,
) -> Result<Option<gotime::Time>, Error> {
    let Some(d) = row.get(&col_id) else {
        return Ok(None);
    };
    if d.is_null() {
        return Ok(None);
    }
    if d.kind() != KindMysqlTime {
        return Err(tidb_base::errors::new(format!(
            "unexpected datum kind {} for timestamp column {col_id} in mysql.analyze_jobs",
            d.kind()
        )));
    }
    let mt = d.get_mysql_time();
    if mt.is_zero() {
        return Ok(None);
    }
    let (gt, res) = mt.go_time(utc_loc);
    res?;
    Ok(Some(gt))
}

/// Decodes one KV pair from `mysql.analyze_jobs` into an [`AnalyzeJobRow`].
// glue: single-row decoder for mysql.analyze_jobs (unit-testable without TiKV)
pub fn decode_analyze_job_row(
    tbl: &TableInfo,
    key: &[u8],
    val: &[u8],
) -> Result<AnalyzeJobRow, Error> {
    let schema = AnalyzeJobCols::resolve(tbl)?;
    let col_types = schema.col_types();
    let handle_cols = handle_col_ids(tbl);
    let utc_loc = utc();
    decode_analyze_job_with_schema(key, val, &schema, &col_types, &handle_cols, &utc_loc)
}

// glue: inner decoder sharing pre-resolved TableInfo metadata across scan loop
fn decode_analyze_job_with_schema(
    key: &[u8],
    val: &[u8],
    schema: &AnalyzeJobCols<'_>,
    col_types: &HashMap<i64, &FieldType>,
    handle_cols: &[i64],
    utc_loc: &Arc<Location>,
) -> Result<AnalyzeJobRow, Error> {
    let decoded = decode_record_datums(key, val, col_types, handle_cols, utc_loc)?;
    Ok(AnalyzeJobRow {
        id: datum_opt_u64(&decoded, schema.id.id)?.unwrap_or(0),
        update_time_utc: datum_opt_utc_time(&decoded, schema.update_time.id, utc_loc)?,
        table_schema: datum_string_or_empty(&decoded, schema.table_schema.id)?,
        table_name: datum_string_or_empty(&decoded, schema.table_name.id)?,
        partition_name: datum_string_or_empty(&decoded, schema.partition_name.id)?,
        job_info: datum_string_or_empty(&decoded, schema.job_info.id)?,
        processed_rows: datum_i64_or_zero(&decoded, schema.processed_rows.id)?,
        start_time_utc: datum_opt_utc_time(&decoded, schema.start_time.id, utc_loc)?,
        end_time_utc: datum_opt_utc_time(&decoded, schema.end_time.id, utc_loc)?,
        state: datum_enum_string(&decoded, schema.state.id)?,
        fail_reason: datum_opt_string(&decoded, schema.fail_reason.id)?,
        instance: datum_string_or_empty(&decoded, schema.instance.id)?,
        process_id: datum_opt_u64(&decoded, schema.process_id.id)?,
    })
}

/// Ordering key for `ANALYZE_STATUS`: `update_time DESC, id DESC`.
// glue: ordering comparator for ANALYZE_STATUS bounded heap
fn analyze_job_desc_cmp(a: &AnalyzeJobRow, b: &AnalyzeJobRow) -> std::cmp::Ordering {
    let ka = a
        .update_time_utc
        .as_ref()
        .map_or((i64::MIN, 0), |t| (t.unix(), t.nanosecond()));
    let kb = b
        .update_time_utc
        .as_ref()
        .map_or((i64::MIN, 0), |t| (t.unix(), t.nanosecond()));
    kb.cmp(&ka).then_with(|| b.id.cmp(&a.id))
}

/// Wrapper for a bounded max-heap that keeps the top-`limit` rows in descending order
/// (`update_time DESC, id DESC`): `Ord` matches [`analyze_job_desc_cmp`] so `BinaryHeap::peek()`
/// holds the oldest (worst-ranked) kept row and `BinaryHeap::into_sorted_vec()` emits newest first.
struct BoundedAnalyzeJob(AnalyzeJobRow);

impl PartialEq for BoundedAnalyzeJob {
    // glue: PartialEq for BoundedAnalyzeJob heap wrapper
    fn eq(&self, other: &Self) -> bool {
        analyze_job_desc_cmp(&self.0, &other.0) == std::cmp::Ordering::Equal
    }
}

impl Eq for BoundedAnalyzeJob {}

impl PartialOrd for BoundedAnalyzeJob {
    // glue: PartialOrd for BoundedAnalyzeJob heap wrapper
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for BoundedAnalyzeJob {
    // glue: Ord for BoundedAnalyzeJob heap wrapper
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        analyze_job_desc_cmp(&self.0, &other.0)
    }
}

// glue: push row into top-limit analyze job heap
fn push_bounded_analyze_job(
    heap: &mut std::collections::BinaryHeap<BoundedAnalyzeJob>,
    row: AnalyzeJobRow,
    limit: usize,
) {
    if limit == 0 {
        return;
    }
    let candidate = BoundedAnalyzeJob(row);
    if heap.len() < limit {
        heap.push(candidate);
    } else if let Some(worst) = heap.peek()
        && candidate < *worst
    {
        heap.pop();
        heap.push(candidate);
    }
}

/// Sorts analyze job rows by `update_time DESC` (breaking ties by `id DESC`, matching Go's
/// `ORDER BY update_time DESC LIMIT 30` in `pkg/executor/infoschema_reader.go:2548-2550` over
/// `mysql.analyze_jobs`'s `KEY (update_time)` secondary index; tie-break order verified live
/// against Go TiDB v8.5.8 with 4 tied `update_time` rows in PR #1260) and truncates to `limit`.
// glue: matches Go ORDER BY update_time DESC LIMIT 30
pub fn sort_and_limit_analyze_jobs(
    mut rows: Vec<AnalyzeJobRow>,
    limit: usize,
) -> Vec<AnalyzeJobRow> {
    rows.sort_by(analyze_job_desc_cmp);
    rows.truncate(limit);
    rows
}

/// Scans `mysql.analyze_jobs` at a fresh TSO snapshot and returns up to [`MAX_ANALYZE_JOBS`]
/// latest jobs ordered by `update_time DESC`, retaining only a bounded top-30 heap in memory.
///
/// Returns `Ok(Vec::new())` when `InfoSchema` is not yet initialized or `mysql.analyze_jobs`
/// does not exist.
// glue: fresh-TSO direct KV scan of mysql.analyze_jobs for INFORMATION_SCHEMA.ANALYZE_STATUS
pub async fn load_analyze_jobs(
    store: &Arc<dyn Storage>,
    info_cache: &InfoCache,
    policy: &MetaReadPolicy,
) -> Result<Vec<AnalyzeJobRow>, Error> {
    let Some(is) = info_cache.get_latest() else {
        return Ok(Vec::new());
    };
    let tbl = match is
        .table_by_name(
            Ctx::background(),
            &CIStr::new("mysql"),
            &CIStr::new("analyze_jobs"),
        )
        .await
    {
        Ok(tbl_ref) => Arc::clone(tbl_ref.meta()),
        Err(_) => return Ok(Vec::new()),
    };

    let schema = AnalyzeJobCols::resolve(&tbl)?;
    let col_types = schema.col_types();
    let handle_cols = handle_col_ids(&tbl);
    let utc_loc = utc();

    let ver = store.current_version(GlobalTxnScope).await?;
    let snap = store.get_snapshot(ver);
    policy.apply_snapshot_options(
        snap.as_ref(),
        MetaReadTier::FullLoad,
        tidb_kv::option::InternalTxnStats,
    );

    let start = tc::gen_table_record_prefix(tbl.id);
    let end = start.prefix_next();
    let mut it = snap.iter(&start, &end).await?;
    let mut top = std::collections::BinaryHeap::with_capacity(MAX_ANALYZE_JOBS + 1);
    let mut steps = 0usize;
    while it.valid() {
        let key_bytes = &it.key().0;
        if tc::is_record_key(key_bytes) {
            let row = decode_analyze_job_with_schema(
                key_bytes,
                it.value(),
                &schema,
                &col_types,
                &handle_cols,
                &utc_loc,
            )?;
            push_bounded_analyze_job(&mut top, row, MAX_ANALYZE_JOBS);
        }
        it.next().await?;
        steps += 1;
        if steps.is_multiple_of(YIELD_STRIDE) {
            tokio::task::yield_now().await;
        }
    }
    it.close();

    Ok(top.into_sorted_vec().into_iter().map(|b| b.0).collect())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tidb_base::mysql::{self, PriKeyFlag, UnsignedFlag};
    use tidb_kv::key::{Handle, IntHandle};
    use tidb_tablecodec::rowcodec::Encoder as RowEncoder;
    use tidb_types::datum::new_string_datum;
    use tidb_types::enum_type::Enum;
    use tidb_types::field_type::new_field_type;
    use tidb_types::time::{from_go_time, new_time};

    fn make_col(
        id: i64,
        name: &str,
        tp: u8,
        flag: usize,
        elems: Option<Vec<&str>>,
    ) -> Arc<ColumnInfo> {
        let mut ft = new_field_type(tp);
        ft.add_flag(flag);
        if let Some(el) = elems {
            ft.set_elems(Some(
                el.into_iter().map(|s| s.as_bytes().to_vec()).collect(),
            ));
        }
        Arc::new(ColumnInfo {
            id,
            name: CIStr::new(name),
            field_type: ft,
            ..Default::default()
        })
    }

    fn make_analyze_jobs_table() -> TableInfo {
        TableInfo {
            id: 42,
            name: CIStr::new("analyze_jobs"),
            pk_is_handle: true,
            columns: Some(vec![
                make_col(
                    1,
                    "id",
                    mysql::TypeLonglong,
                    PriKeyFlag | UnsignedFlag,
                    None,
                ),
                make_col(2, "update_time", mysql::TypeTimestamp, 0, None),
                make_col(3, "table_schema", mysql::TypeString, 0, None),
                make_col(4, "table_name", mysql::TypeString, 0, None),
                make_col(5, "partition_name", mysql::TypeString, 0, None),
                make_col(6, "job_info", mysql::TypeBlob, 0, None),
                make_col(7, "processed_rows", mysql::TypeLonglong, UnsignedFlag, None),
                make_col(8, "start_time", mysql::TypeTimestamp, 0, None),
                make_col(9, "end_time", mysql::TypeTimestamp, 0, None),
                make_col(
                    10,
                    "state",
                    mysql::TypeEnum,
                    0,
                    Some(vec!["pending", "running", "finished", "failed"]),
                ),
                make_col(11, "fail_reason", mysql::TypeBlob, 0, None),
                make_col(12, "instance", mysql::TypeVarchar, 0, None),
                make_col(13, "process_id", mysql::TypeLonglong, UnsignedFlag, None),
            ]),
            ..Default::default()
        }
    }

    fn ts_datum(unix_sec: i64) -> Datum {
        let gt = gotime::unix(unix_sec, 0).in_loc(&utc());
        let mt = new_time(from_go_time(&gt), mysql::TypeTimestamp, 0);
        let mut d = Datum::default();
        d.set_mysql_time(mt);
        d
    }

    #[test]
    fn decode_analyze_job_row_round_trip() {
        let tbl = make_analyze_jobs_table();
        let key = tc::encode_row_key(tbl.id, &Handle::Int(IntHandle(7)).encoded());
        let mut enc = RowEncoder::with_enable(true);
        let col_ids = vec![2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13];
        let mut state_d = Datum::default();
        state_d.set_mysql_enum(
            Enum {
                name: b"finished".to_vec(),
                value: 3,
            },
            String::new(),
        );
        let mut proc_d = Datum::default();
        proc_d.set_uint64(1024);
        let mut rows_d = Datum::default();
        rows_d.set_uint64(500);
        let row_vals = vec![
            ts_datum(1_700_000_050),
            new_string_datum("test"),
            new_string_datum("t1"),
            new_string_datum("p0"),
            new_string_datum("analyze table all columns"),
            rows_d,
            ts_datum(1_700_000_010),
            ts_datum(1_700_000_040),
            state_d,
            Datum::default(), // NULL fail_reason
            new_string_datum("127.0.0.1:4000"),
            proc_d,
        ];
        let val = tc::encode_row(Some(&utc()), &row_vals, &col_ids, None, Some(&mut enc))
            .expect("encode v2 row");

        let decoded = decode_analyze_job_row(&tbl, &key, &val).expect("decode row");
        assert_eq!(decoded.id, 7);
        assert_eq!(
            decoded.update_time_utc.as_ref().map(|t| t.unix()),
            Some(1_700_000_050)
        );
        assert_eq!(decoded.table_schema, "test");
        assert_eq!(decoded.table_name, "t1");
        assert_eq!(decoded.partition_name, "p0");
        assert_eq!(decoded.job_info, "analyze table all columns");
        assert_eq!(decoded.processed_rows, 500);
        assert_eq!(
            decoded.start_time_utc.as_ref().map(|t| t.unix()),
            Some(1_700_000_010)
        );
        assert_eq!(
            decoded.end_time_utc.as_ref().map(|t| t.unix()),
            Some(1_700_000_040)
        );
        assert_eq!(decoded.state, "finished");
        assert_eq!(decoded.fail_reason, None);
        assert_eq!(decoded.instance, "127.0.0.1:4000");
        assert_eq!(decoded.process_id, Some(1024));
    }

    #[test]
    fn sort_and_limit_orders_desc_with_id_tiebreak() {
        let mut rows = Vec::new();
        for i in 1..=35u64 {
            let ts = if i <= 2 {
                1_700_000_100
            } else {
                1_700_000_000 + i as i64
            };
            rows.push(AnalyzeJobRow {
                id: i,
                update_time_utc: Some(gotime::unix(ts, 0).in_loc(&utc())),
                table_schema: "test".into(),
                table_name: format!("t{i}"),
                partition_name: String::new(),
                job_info: String::new(),
                processed_rows: i as i64,
                start_time_utc: None,
                end_time_utc: None,
                state: "finished".into(),
                fail_reason: None,
                instance: String::new(),
                process_id: None,
            });
        }
        let mut heap = std::collections::BinaryHeap::new();
        for r in rows.iter() {
            push_bounded_analyze_job(
                &mut heap,
                AnalyzeJobRow {
                    id: r.id,
                    update_time_utc: r.update_time_utc.clone(),
                    table_schema: r.table_schema.clone(),
                    table_name: r.table_name.clone(),
                    partition_name: r.partition_name.clone(),
                    job_info: r.job_info.clone(),
                    processed_rows: r.processed_rows,
                    start_time_utc: r.start_time_utc.clone(),
                    end_time_utc: r.end_time_utc.clone(),
                    state: r.state.clone(),
                    fail_reason: r.fail_reason.clone(),
                    instance: r.instance.clone(),
                    process_id: r.process_id,
                },
                MAX_ANALYZE_JOBS,
            );
            assert!(heap.len() <= MAX_ANALYZE_JOBS);
        }
        let heap_ids: Vec<u64> = heap.into_sorted_vec().into_iter().map(|b| b.0.id).collect();
        let top = sort_and_limit_analyze_jobs(rows, MAX_ANALYZE_JOBS);
        let sort_ids: Vec<u64> = top.iter().map(|r| r.id).collect();
        assert_eq!(heap_ids, sort_ids);
        assert_eq!(top.len(), 30);
        assert_eq!(top[0].id, 2);
        assert_eq!(top[1].id, 1);
        assert_eq!(top[2].id, 35);
        assert_eq!(top[29].id, 8);
    }
}
