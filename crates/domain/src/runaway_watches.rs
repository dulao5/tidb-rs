//! Direct read-only KV loader for `mysql.tidb_runaway_watch` (`D12.13 RL6`,
//! `specs/D12.13-infoschema-reader/runtime-local-diag-spec.md` §3.2 Option A & §4.7).
//!
//! Scans `mysql.tidb_runaway_watch` at a fresh TSO snapshot using `TableInfo`-driven column
//! metadata (supporting v1/v2 row formats and legacy schemas missing `switch_group_name` / `rule`)
//! without internal SQL execution or write side effects.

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
use tidb_types::datum::{Datum, KindBytes, KindInt64, KindMysqlTime, KindString, KindUint64};

use crate::meta_policy::{MetaReadPolicy, MetaReadTier};

const YIELD_STRIDE: usize = 256;

/// Matches Go `pkg/resourcegroup/runaway/manager.go` `maxWatchListCap`.
pub const MAX_WATCH_LIST_CAP: usize = 10_000;

/// Matches Go `pkg/resourcegroup/runaway/manager.go` `ManualSource`.
const MANUAL_SOURCE: &str = "manual";

/// One active runaway watch formatted for `INFORMATION_SCHEMA.RUNAWAY_WATCHES`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RunawayWatchRow {
    pub id: i64,
    pub resource_group_name: String,
    /// UTC `YYYY-MM-DD HH:MM:SS` (`time.DateTime`).
    pub start_time: String,
    /// UTC `YYYY-MM-DD HH:MM:SS` or `"UNLIMITED"` when `end_time IS NULL`.
    pub end_time: String,
    /// `"NoneWatch"` | `"Exact"` | `"Similar"` | `"Plan"` (exact `rmpb.RunawayWatchType.String()`).
    pub watch: String,
    pub watch_text: String,
    pub source: String,
    /// `"NoneAction"` | `"DryRun"` | `"CoolDown"` | `"Kill"` | `"SwitchGroup(<name>)"`.
    pub action: String,
    /// `rule` column (`ExceedCause`).
    pub rule: String,
}

/// Raw decoded record from `mysql.tidb_runaway_watch` prior to expiry/dedup/formatting.
#[derive(Clone, Debug)]
pub struct RawRunawayWatch {
    pub id: i64,
    pub resource_group_name: String,
    pub start_time: gotime::Time,
    pub end_time: Option<gotime::Time>,
    pub watch: i64,
    pub watch_text: String,
    pub source: String,
    pub action: i64,
    pub switch_group_name: String,
    pub rule: String,
}

struct RunawayWatchCols<'a> {
    id: &'a ColumnInfo,
    resource_group_name: &'a ColumnInfo,
    start_time: &'a ColumnInfo,
    end_time: &'a ColumnInfo,
    watch: &'a ColumnInfo,
    watch_text: &'a ColumnInfo,
    source: &'a ColumnInfo,
    action: &'a ColumnInfo,
    switch_group_name: Option<&'a ColumnInfo>,
    rule: Option<&'a ColumnInfo>,
}

impl<'a> RunawayWatchCols<'a> {
    // glue: resolve mysql.tidb_runaway_watch columns by lowercase name from TableInfo
    fn resolve(tbl: &'a TableInfo) -> Result<Self, Error> {
        Ok(Self {
            id: req_col(tbl, "id")?,
            resource_group_name: req_col(tbl, "resource_group_name")?,
            start_time: req_col(tbl, "start_time")?,
            end_time: req_col(tbl, "end_time")?,
            watch: req_col(tbl, "watch")?,
            watch_text: req_col(tbl, "watch_text")?,
            source: req_col(tbl, "source")?,
            action: req_col(tbl, "action")?,
            switch_group_name: opt_col(tbl, "switch_group_name"),
            rule: opt_col(tbl, "rule"),
        })
    }

    // glue: build colID -> &FieldType map for tablecodec::decode_row_to_datum_map
    fn col_types(&self) -> HashMap<i64, &'a FieldType> {
        let mut m = HashMap::with_capacity(10);
        m.insert(self.id.id, &self.id.field_type);
        m.insert(
            self.resource_group_name.id,
            &self.resource_group_name.field_type,
        );
        m.insert(self.start_time.id, &self.start_time.field_type);
        m.insert(self.end_time.id, &self.end_time.field_type);
        m.insert(self.watch.id, &self.watch.field_type);
        m.insert(self.watch_text.id, &self.watch_text.field_type);
        m.insert(self.source.id, &self.source.field_type);
        m.insert(self.action.id, &self.action.field_type);
        if let Some(c) = self.switch_group_name {
            m.insert(c.id, &c.field_type);
        }
        if let Some(c) = self.rule {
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
            "unexpected datum kind {other} for string column {col_id} in mysql.tidb_runaway_watch"
        ))),
    }
}

// glue: extract i64 from Datum (0 when absent/null)
fn datum_i64_or_zero(row: &HashMap<i64, Datum>, col_id: i64) -> Result<i64, Error> {
    let Some(d) = row.get(&col_id) else {
        return Ok(0);
    };
    if d.is_null() {
        return Ok(0);
    }
    match d.kind() {
        k if k == KindInt64 => Ok(d.get_int64()),
        k if k == KindUint64 => Ok(d.get_uint64() as i64),
        other => Err(tidb_base::errors::new(format!(
            "unexpected datum kind {other} for integer column {col_id} in mysql.tidb_runaway_watch"
        ))),
    }
}

// glue: decode MySQL DATETIME datum into UTC gotime::Time (returns None on invalid/unparseable time, matching Go decodeQuarantineRecord)
fn datum_utc_time(
    row: &HashMap<i64, Datum>,
    col_id: i64,
    utc_loc: &Arc<Location>,
) -> Option<Option<gotime::Time>> {
    let Some(d) = row.get(&col_id) else {
        return Some(None);
    };
    if d.is_null() {
        return Some(None);
    }
    if d.kind() != KindMysqlTime {
        return None;
    }
    let (gt, res) = d.get_mysql_time().go_time(utc_loc);
    if res.is_err() {
        return None;
    }
    Some(Some(gt))
}

/// Formats a `gotime::Time` as UTC `YYYY-MM-DD HH:MM:SS` (`time.DateTime`).
// glue: matches Go watch.StartTime.UTC().Format(time.DateTime)
pub fn format_utc_datetime(t: &gotime::Time) -> String {
    let u = t.in_loc(&utc());
    let (year, month, day) = u.date();
    let (hour, min, sec) = u.clock();
    format!("{year:04}-{month:02}-{day:02} {hour:02}:{min:02}:{sec:02}")
}

/// Formats `rmpb.RunawayWatchType` with exact Go proto enum casing.
// glue: matches rmpb.RunawayWatchType.String() (kvproto resource_manager.pb.go)
pub fn format_watch_type(watch: i64) -> String {
    match watch {
        0 => "NoneWatch".to_string(),
        1 => "Exact".to_string(),
        2 => "Similar".to_string(),
        3 => "Plan".to_string(),
        other => other.to_string(),
    }
}

/// Formats `rmpb.RunawayAction` + optional `SwitchGroup(<name>)` with exact Go proto enum casing.
// glue: matches QuarantineRecord.GetActionString() (pkg/resourcegroup/runaway/record.go:123-131)
pub fn format_action_string(action: i64, switch_group_name: &str) -> String {
    match action {
        0 => "NoneAction".to_string(),
        1 => "DryRun".to_string(),
        2 => "CoolDown".to_string(),
        3 => "Kill".to_string(),
        4 => format!("SwitchGroup({switch_group_name})"),
        other => other.to_string(),
    }
}

/// Decodes one KV pair from `mysql.tidb_runaway_watch`. Returns `Ok(None)` if `start_time` is
/// missing/null/unparseable or `end_time` is unparseable (matching Go `decodeQuarantineRecord`).
// glue: single-row decoder for mysql.tidb_runaway_watch (unit-testable without TiKV)
pub fn decode_runaway_watch_row(
    tbl: &TableInfo,
    key: &[u8],
    val: &[u8],
) -> Result<Option<RawRunawayWatch>, Error> {
    let schema = RunawayWatchCols::resolve(tbl)?;
    let col_types = schema.col_types();
    let handle_cols = handle_col_ids(tbl);
    let utc_loc = utc();
    decode_runaway_watch_with_schema(key, val, &schema, &col_types, &handle_cols, &utc_loc)
}

// glue: inner decoder sharing pre-resolved TableInfo metadata across scan loop
fn decode_runaway_watch_with_schema(
    key: &[u8],
    val: &[u8],
    schema: &RunawayWatchCols<'_>,
    col_types: &HashMap<i64, &FieldType>,
    handle_cols: &[i64],
    utc_loc: &Arc<Location>,
) -> Result<Option<RawRunawayWatch>, Error> {
    let decoded = decode_record_datums(key, val, col_types, handle_cols, utc_loc)?;
    let Some(Some(start_time)) = datum_utc_time(&decoded, schema.start_time.id, utc_loc) else {
        return Ok(None);
    };
    let Some(end_time) = datum_utc_time(&decoded, schema.end_time.id, utc_loc) else {
        return Ok(None);
    };
    let switch_group_name = match schema.switch_group_name {
        Some(c) => datum_string_or_empty(&decoded, c.id)?,
        None => String::new(),
    };
    let rule = match schema.rule {
        Some(c) => datum_string_or_empty(&decoded, c.id)?,
        None => String::new(),
    };
    Ok(Some(RawRunawayWatch {
        id: datum_i64_or_zero(&decoded, schema.id.id)?,
        resource_group_name: datum_string_or_empty(&decoded, schema.resource_group_name.id)?,
        start_time,
        end_time,
        watch: datum_i64_or_zero(&decoded, schema.watch.id)?,
        watch_text: datum_string_or_empty(&decoded, schema.watch_text.id)?,
        source: datum_string_or_empty(&decoded, schema.source.id)?,
        action: datum_i64_or_zero(&decoded, schema.action.id)?,
        switch_group_name,
        rule,
    }))
}

/// Applies Option A time-window filtering (`start_time < now_utc` and `end_time IS NULL ||
/// end_time > now_utc`), `(start_time, id ASC)` replay ordering, `(resource_group_name,
/// watch_text)` deduplication (manual overrides; non-manual keeps earliest non-zero ID),
/// `MAX_WATCH_LIST_CAP` capping, and string formatting.
///
/// Tie-break note: Go syncs `mysql.tidb_runaway_watch` ordered by `start_time`; when two records
/// share the same `start_time`, we break ties deterministically by `id ASC` (monotonic
/// `AUTO_INCREMENT` insertion order).
// glue: Option A filtering/dedup/formatting matching Go RunawayManager.AddWatch & setDataFromRunawayWatches
pub fn filter_and_dedup_watches(
    raw: Vec<RawRunawayWatch>,
    now_utc: &gotime::Time,
) -> Vec<RunawayWatchRow> {
    // 1. Keep only rows inside the active window matching Go's syncer (`syncer.go:240, 374-377`):
    //    - skip future rows (`start_time >= now_utc`), which can appear under inter-node clock skew;
    //    - skip expired rows (`end_time <= now_utc`); `end_time == None` is UNLIMITED (never expires).
    let mut active: Vec<RawRunawayWatch> = raw
        .into_iter()
        .filter(|r| {
            r.start_time.before(now_utc)
                && match &r.end_time {
                    None => true,
                    Some(et) => et.after(now_utc),
                }
        })
        .collect();

    // 2. Deterministic replay order: `(start_time ASC, id ASC)`.
    active.sort_by(|a, b| {
        (a.start_time.unix(), a.start_time.nanosecond(), a.id).cmp(&(
            b.start_time.unix(),
            b.start_time.nanosecond(),
            b.id,
        ))
    });

    // 3. Deduplicate on `(resource_group_name, watch_text)` matching Go `addWatchList`:
    //    - Uses a structured tuple key rather than Go's `QuarantineRecord.getRecordKey()`
    //      (`ResourceGroupName + "/" + WatchText`, `R97` / #1216) so resource group names
    //      containing `/` cannot collide with `watch_text`. Note: `tidb-rs` is read-only and
    //      never deletes rows; in a mixed cluster a Go node's background sync still deletes the
    //      colliding row directly from `mysql.tidb_runaway_watch`, after which both sides match.
    //    - `source == "manual"` (`force == true`): always overrides existing key (last manual wins).
    //    - non-manual (`force == false`): if key absent, insert; if existing `id == 0`, replace;
    //      otherwise drop later row (earliest non-zero ID wins).
    let mut entries: Vec<Option<RawRunawayWatch>> =
        Vec::with_capacity(active.len().min(MAX_WATCH_LIST_CAP));
    let mut key_to_idx: HashMap<(String, String), usize> =
        HashMap::with_capacity(active.len().min(MAX_WATCH_LIST_CAP));
    let mut live_count = 0usize;
    let mut oldest_cursor = 0usize;

    for rec in active {
        let key = (rec.resource_group_name.clone(), rec.watch_text.clone());
        let is_manual = rec.source == MANUAL_SOURCE;
        if let Some(&idx) = key_to_idx.get(&key) {
            if let Some(existing) = entries[idx].as_ref() {
                if is_manual {
                    if existing.id != rec.id {
                        // Note: Go's ttlcache manual override does Delete + Set (moving the entry
                        // to the newest LRU slot); replacing in place can differ in eviction order
                        // only when > MAX_WATCH_LIST_CAP (10,000) active watches exist.
                        entries[idx] = Some(rec);
                    }
                } else if existing.id == 0 {
                    entries[idx] = Some(rec);
                }
            }
            continue;
        }
        // Evict oldest live slot if at MAX_WATCH_LIST_CAP (matches Go ttlcache capacity 10,000).
        if live_count >= MAX_WATCH_LIST_CAP {
            while oldest_cursor < entries.len() {
                if let Some(evicted) = entries[oldest_cursor].take() {
                    key_to_idx.remove(&(evicted.resource_group_name, evicted.watch_text));
                    live_count -= 1;
                    oldest_cursor += 1;
                    break;
                }
                oldest_cursor += 1;
            }
        }
        let idx = entries.len();
        key_to_idx.insert(key, idx);
        entries.push(Some(rec));
        live_count += 1;
    }

    // 4. Collect live entries in deterministic `(start_time, id ASC)` order and format columns.
    let mut final_recs: Vec<RawRunawayWatch> = entries.into_iter().flatten().collect();
    final_recs.sort_by(|a, b| {
        (a.start_time.unix(), a.start_time.nanosecond(), a.id).cmp(&(
            b.start_time.unix(),
            b.start_time.nanosecond(),
            b.id,
        ))
    });

    final_recs
        .into_iter()
        .map(|rec| RunawayWatchRow {
            id: rec.id,
            resource_group_name: rec.resource_group_name,
            start_time: format_utc_datetime(&rec.start_time),
            end_time: match &rec.end_time {
                None => "UNLIMITED".to_string(),
                Some(et) => format_utc_datetime(et),
            },
            watch: format_watch_type(rec.watch),
            watch_text: rec.watch_text,
            source: rec.source,
            action: format_action_string(rec.action, &rec.switch_group_name),
            rule: rec.rule,
        })
        .collect()
}

/// Scans `mysql.tidb_runaway_watch` at a fresh TSO snapshot and returns active, deduplicated
/// runaway watch rows for `INFORMATION_SCHEMA.RUNAWAY_WATCHES`.
///
/// Returns `Ok(Vec::new())` when `InfoSchema` is not yet initialized or
/// `mysql.tidb_runaway_watch` does not exist.
// glue: fresh-TSO direct KV scan of mysql.tidb_runaway_watch for INFORMATION_SCHEMA.RUNAWAY_WATCHES
pub async fn load_runaway_watches(
    store: &Arc<dyn Storage>,
    info_cache: &InfoCache,
    policy: &MetaReadPolicy,
) -> Result<Vec<RunawayWatchRow>, Error> {
    let Some(is) = info_cache.get_latest() else {
        return Ok(Vec::new());
    };
    let tbl = match is
        .table_by_name(
            Ctx::background(),
            &CIStr::new("mysql"),
            &CIStr::new("tidb_runaway_watch"),
        )
        .await
    {
        Ok(tbl_ref) => Arc::clone(tbl_ref.meta()),
        Err(_) => return Ok(Vec::new()),
    };

    let schema = RunawayWatchCols::resolve(&tbl)?;
    let col_types = schema.col_types();
    let handle_cols = handle_col_ids(&tbl);
    let utc_loc = utc();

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
    let mut raw = Vec::new();
    let mut steps = 0usize;
    while it.valid() {
        let key_bytes = &it.key().0;
        if tc::is_record_key(key_bytes)
            && let Some(rec) = decode_runaway_watch_with_schema(
                key_bytes,
                it.value(),
                &schema,
                &col_types,
                &handle_cols,
                &utc_loc,
            )?
        {
            raw.push(rec);
        }
        it.next().await?;
        steps += 1;
        if steps.is_multiple_of(YIELD_STRIDE) {
            tokio::task::yield_now().await;
        }
    }
    it.close();

    let now_utc = gotime::now().in_loc(&utc_loc);
    Ok(filter_and_dedup_watches(raw, &now_utc))
}

#[cfg(test)]
mod tests {
    use super::*;
    use tidb_base::mysql;
    use tidb_kv::key::{Handle, IntHandle};
    use tidb_model::StatePublic;
    use tidb_tablecodec::rowcodec::Encoder as RowEncoder;
    use tidb_types::datum::{new_int_datum, new_string_datum, new_time_datum};
    use tidb_types::field_type::new_field_type;
    use tidb_types::time::{from_go_time, new_time};

    fn mk_col(id: i64, offset: isize, name: &str, tp: u8, flag: usize) -> Arc<ColumnInfo> {
        let mut ft = new_field_type(tp);
        ft.set_flag(flag);
        if tp == mysql::TypeVarchar || tp == mysql::TypeBlob {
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

    fn runaway_table_info(with_optional_cols: bool) -> TableInfo {
        let mut cols = vec![
            mk_col(
                1,
                0,
                "id",
                mysql::TypeLonglong,
                mysql::NotNullFlag | mysql::PriKeyFlag,
            ),
            mk_col(
                2,
                1,
                "resource_group_name",
                mysql::TypeVarchar,
                mysql::NotNullFlag,
            ),
            mk_col(3, 2, "start_time", mysql::TypeDatetime, mysql::NotNullFlag),
            mk_col(4, 3, "end_time", mysql::TypeDatetime, 0),
            mk_col(5, 4, "watch", mysql::TypeLonglong, mysql::NotNullFlag),
            mk_col(6, 5, "watch_text", mysql::TypeBlob, mysql::NotNullFlag),
            mk_col(7, 6, "source", mysql::TypeVarchar, mysql::NotNullFlag),
            mk_col(8, 7, "action", mysql::TypeLonglong, 0),
        ];
        if with_optional_cols {
            cols.push(mk_col(9, 8, "switch_group_name", mysql::TypeVarchar, 0));
            cols.push(mk_col(10, 9, "rule", mysql::TypeVarchar, 0));
        }
        TableInfo {
            id: 200,
            name: CIStr::new("tidb_runaway_watch"),
            columns: Some(cols),
            pk_is_handle: true,
            ..TableInfo::default()
        }
    }

    fn raw_rec(
        id: i64,
        rg: &str,
        start_sec: i64,
        end_sec: Option<i64>,
        text: &str,
    ) -> RawRunawayWatch {
        let utc_loc = utc();
        RawRunawayWatch {
            id,
            resource_group_name: rg.to_string(),
            start_time: gotime::unix(start_sec, 0).in_loc(&utc_loc),
            end_time: end_sec.map(|s| gotime::unix(s, 0).in_loc(&utc_loc)),
            watch: 1,
            watch_text: text.to_string(),
            source: "manual".to_string(),
            action: 3,
            switch_group_name: String::new(),
            rule: String::new(),
        }
    }

    fn with_meta(
        mut rec: RawRunawayWatch,
        watch: i64,
        source: &str,
        action: i64,
        switch_rg: &str,
        rule: &str,
    ) -> RawRunawayWatch {
        rec.watch = watch;
        rec.source = source.to_string();
        rec.action = action;
        rec.switch_group_name = switch_rg.to_string();
        rec.rule = rule.to_string();
        rec
    }

    #[test]
    fn decode_v2_and_legacy_schema_without_optional_columns() {
        let utc_loc = utc();
        let st = gotime::unix(1_700_000_000, 0).in_loc(&utc_loc);
        let et = gotime::unix(1_700_003_600, 0).in_loc(&utc_loc);
        let key = tc::encode_row_key(200, &Handle::Int(IntHandle(42)).encoded());
        let mut enc = RowEncoder::with_enable(true);

        // Full schema (with switch_group_name + rule)
        let tbl_full = runaway_table_info(true);
        let val = tc::encode_row(
            Some(&utc_loc),
            &[
                new_string_datum("rg1"),
                new_time_datum(new_time(from_go_time(&st), mysql::TypeDatetime, 6)),
                new_time_datum(new_time(from_go_time(&et), mysql::TypeDatetime, 6)),
                new_int_datum(2),
                new_string_datum("digest_abc"),
                new_string_datum("manual"),
                new_int_datum(4),
                new_string_datum("rg_fallback"),
                new_string_datum("exec_elapsed > 1s"),
            ],
            &[2, 3, 4, 5, 6, 7, 8, 9, 10],
            None,
            Some(&mut enc),
        )
        .unwrap();
        let rec = decode_runaway_watch_row(&tbl_full, &key, &val)
            .unwrap()
            .expect("valid row");
        assert_eq!(rec.id, 42);
        assert_eq!(rec.resource_group_name, "rg1");
        assert_eq!(rec.watch, 2);
        assert_eq!(rec.action, 4);
        assert_eq!(rec.switch_group_name, "rg_fallback");
        assert_eq!(rec.rule, "exec_elapsed > 1s");

        // Legacy schema (missing switch_group_name & rule; NULL end_time)
        let tbl_legacy = runaway_table_info(false);
        let val_legacy = tc::encode_row(
            Some(&utc_loc),
            &[
                new_string_datum("default"),
                new_time_datum(new_time(from_go_time(&st), mysql::TypeDatetime, 6)),
                Datum::default(), // NULL end_time -> UNLIMITED
                new_int_datum(1),
                new_string_datum("select 1"),
                new_string_datum("127.0.0.1:4000"),
                new_int_datum(2),
            ],
            &[2, 3, 4, 5, 6, 7, 8],
            None,
            Some(&mut enc),
        )
        .unwrap();
        let rec_legacy = decode_runaway_watch_row(&tbl_legacy, &key, &val_legacy)
            .unwrap()
            .expect("valid legacy row");
        assert_eq!(rec_legacy.id, 42);
        assert!(rec_legacy.end_time.is_none());
        assert_eq!(rec_legacy.switch_group_name, "");
        assert_eq!(rec_legacy.rule, "");
    }

    #[test]
    fn filter_dedup_expiry_manual_override_and_exact_enum_casing() {
        let now = gotime::unix(1_700_001_000, 0).in_loc(&utc());
        let rows = filter_and_dedup_watches(
            vec![
                // Expired (end_time == now): must be skipped.
                raw_rec(
                    1,
                    "default",
                    1_700_000_000,
                    Some(1_700_001_000),
                    "expired_eq",
                ),
                // Expired (end_time < now): must be skipped.
                raw_rec(
                    2,
                    "default",
                    1_700_000_000,
                    Some(1_700_000_500),
                    "expired_lt",
                ),
                // Non-manual pair on same key: keep earliest (id=10), drop later (id=11).
                with_meta(
                    raw_rec(11, "rg_a", 1_700_000_200, Some(1_700_005_000), "q_auto"),
                    2,
                    "node2",
                    3,
                    "",
                    "r2",
                ),
                with_meta(
                    raw_rec(10, "rg_a", 1_700_000_100, Some(1_700_005_000), "q_auto"),
                    2,
                    "node1",
                    2,
                    "",
                    "r1",
                ),
                // Manual overrides auto AND later manual overrides earlier manual (last manual wins).
                with_meta(
                    raw_rec(20, "rg_b", 1_700_000_100, Some(1_700_005_000), "q_man"),
                    3,
                    "node1",
                    1,
                    "",
                    "auto",
                ),
                with_meta(
                    raw_rec(21, "rg_b", 1_700_000_150, Some(1_700_006_000), "q_man"),
                    3,
                    "manual",
                    2,
                    "",
                    "m1",
                ),
                with_meta(
                    raw_rec(22, "rg_b", 1_700_000_150, None, "q_man"),
                    3,
                    "manual",
                    4,
                    "rg_slow",
                    "m2",
                ),
                // Unlimited end_time + NoneWatch / NoneAction.
                with_meta(
                    raw_rec(30, "default", 1_700_000_300, None, "q_none"),
                    0,
                    "manual",
                    0,
                    "",
                    "",
                ),
            ],
            &now,
        );

        assert_eq!(rows.len(), 3);
        // Ordered by (start_time, id ASC): id=10 (t=100), id=22 (t=150), id=30 (t=300)
        assert_eq!(rows[0].id, 10);
        assert_eq!(rows[0].watch, "Similar");
        assert_eq!(rows[0].action, "CoolDown"); // capital D!
        assert_eq!(rows[0].rule, "r1");
        assert_eq!(rows[0].start_time, "2023-11-14 22:15:00");
        assert_eq!(rows[0].end_time, "2023-11-14 23:36:40");

        assert_eq!(rows[1].id, 22);
        assert_eq!(rows[1].watch, "Plan");
        assert_eq!(rows[1].action, "SwitchGroup(rg_slow)");
        assert_eq!(rows[1].end_time, "UNLIMITED");
        assert_eq!(rows[1].rule, "m2");

        assert_eq!(rows[2].id, 30);
        assert_eq!(rows[2].watch, "NoneWatch");
        assert_eq!(rows[2].action, "NoneAction");
        assert_eq!(rows[2].end_time, "UNLIMITED");
    }

    #[test]
    fn filter_skips_future_start_time_and_kills_dedup_order_mutants() {
        let now = gotime::unix(1_700_001_000, 0).in_loc(&utc());
        let rows = filter_and_dedup_watches(
            vec![
                // Future start_time (== now and +40s): must be skipped (Go syncer.go:240,374-377).
                raw_rec(1, "default", 1_700_001_000, None, "future_eq"),
                raw_rec(2, "default", 1_700_001_040, None, "future_gt"),
                // Just before now (-1s): must be kept.
                raw_rec(3, "default", 1_700_000_999, None, "active_just_before_now"),
                // Kills M1 (replay sorted by id only instead of start_time ASC, id ASC):
                // non-manual pair where the EARLIER start_time has the HIGHER id (105 vs 102).
                with_meta(
                    raw_rec(102, "rg_m1", 1_700_000_200, None, "q_m1"),
                    1,
                    "node2",
                    3,
                    "",
                    "later_lower_id",
                ),
                with_meta(
                    raw_rec(105, "rg_m1", 1_700_000_100, None, "q_m1"),
                    1,
                    "node1",
                    2,
                    "",
                    "earlier_higher_id",
                ),
                // Kills M2 (auto after manual overwriting manual):
                // manual arrives earlier (id=200), non-manual arrives later (id=201) -> manual stays.
                with_meta(
                    raw_rec(200, "rg_m2", 1_700_000_120, None, "q_m2"),
                    2,
                    "manual",
                    3,
                    "",
                    "manual_kept",
                ),
                with_meta(
                    raw_rec(201, "rg_m2", 1_700_000_180, None, "q_m2"),
                    2,
                    "node1",
                    1,
                    "",
                    "auto_ignored",
                ),
            ],
            &now,
        );

        assert_eq!(rows.len(), 3);
        assert_eq!(rows[0].id, 105);
        assert_eq!(rows[0].rule, "earlier_higher_id");
        assert_eq!(rows[1].id, 200);
        assert_eq!(rows[1].source, "manual");
        assert_eq!(rows[1].rule, "manual_kept");
        assert_eq!(rows[2].id, 3);
        assert_eq!(rows[2].watch_text, "active_just_before_now");
    }

    #[test]
    fn filter_evicts_oldest_entries_beyond_max_watch_list_cap() {
        // Kills M3 (cap eviction disabled): insert MAX_WATCH_LIST_CAP + 2 distinct active rows
        // and verify oldest 2 are evicted while newest MAX_WATCH_LIST_CAP survive in order.
        let total = MAX_WATCH_LIST_CAP + 2;
        let base = 1_700_000_000i64;
        let now = gotime::unix(base + (total as i64) + 100, 0).in_loc(&utc());
        let raw: Vec<RawRunawayWatch> = (1..=total)
            .map(|i| {
                raw_rec(
                    i as i64,
                    "default",
                    base + (i as i64),
                    None,
                    &format!("q_{i}"),
                )
            })
            .collect();

        let rows = filter_and_dedup_watches(raw, &now);
        assert_eq!(rows.len(), MAX_WATCH_LIST_CAP);
        assert_eq!(rows[0].id, 3);
        assert_eq!(rows[MAX_WATCH_LIST_CAP - 1].id, total as i64);
    }

    #[test]
    fn r97_runaway_watches_tuple_key_avoids_slash_collision() {
        // R97 (#1216): Go's QuarantineRecord.getRecordKey() concatenates `ResourceGroupName +
        // "/" + WatchText`, causing ('rg_a', 'b/c') and ('rg_a/b', 'c') to collide on "rg_a/b/c".
        // tidb-rs keys by the tuple (resource_group_name, watch_text) and preserves both.
        let now = gotime::unix(1_700_001_000, 0).in_loc(&utc());
        let rows = filter_and_dedup_watches(
            vec![
                with_meta(
                    raw_rec(9001, "rg_a", 1_700_000_100, None, "b/c"),
                    1,
                    "auto",
                    3,
                    "",
                    "rule1",
                ),
                with_meta(
                    raw_rec(9002, "rg_a/b", 1_700_000_105, None, "c"),
                    1,
                    "auto",
                    3,
                    "",
                    "rule2",
                ),
            ],
            &now,
        );

        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].id, 9001);
        assert_eq!(rows[0].resource_group_name, "rg_a");
        assert_eq!(rows[0].watch_text, "b/c");
        assert_eq!(rows[1].id, 9002);
        assert_eq!(rows[1].resource_group_name, "rg_a/b");
        assert_eq!(rows[1].watch_text, "c");
    }

    #[test]
    fn format_watch_and_action_enum_fallbacks() {
        assert_eq!(format_watch_type(0), "NoneWatch");
        assert_eq!(format_watch_type(1), "Exact");
        assert_eq!(format_watch_type(2), "Similar");
        assert_eq!(format_watch_type(3), "Plan");
        assert_eq!(format_watch_type(99), "99");

        assert_eq!(format_action_string(0, ""), "NoneAction");
        assert_eq!(format_action_string(1, ""), "DryRun");
        assert_eq!(format_action_string(2, ""), "CoolDown");
        assert_eq!(format_action_string(3, ""), "Kill");
        assert_eq!(format_action_string(4, "rg2"), "SwitchGroup(rg2)");
        assert_eq!(format_action_string(99, ""), "99");
    }
}
