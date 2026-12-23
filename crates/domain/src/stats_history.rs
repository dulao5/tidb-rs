//! Direct read-only KV loader for `mysql.stats_meta_history` and `mysql.stats_history`
//! (block `D03.2` S3, `specs/D03.2-http-status/spec.md` §5.2.2).
//!
//! Reads both tables under a single consistent TSO snapshot using `TableInfo`-driven dual-layout
//! decoding: uses reverse clustered-PK prefix seeks on `(table_id, version[, seq_no])` when the
//! system tables are clustered (TiDB v8.5.8 default), and falls back to full record scans on
//! upgraded legacy non-clustered clusters.

use std::collections::HashMap;
use std::sync::Arc;

use tidb_base::Error;
use tidb_base::gostd::time::{Location, utc};
use tidb_base::mysql::{has_pri_key_flag, has_unsigned_flag};
use tidb_codec::codec::encode_key;
use tidb_infoschema::InfoCache;
use tidb_infoschema::infoschema_v2::Ctx;
use tidb_kv::kv::{Snapshot, Storage};
use tidb_kv::txn_scope_var::GlobalTxnScope;
use tidb_model::{ColumnInfo, TableInfo};
use tidb_parser::model::CIStr;
use tidb_parser::types::FieldType;
use tidb_statistics::json_dump::{JsonTable, blocks_to_json_table};
use tidb_tablecodec::tablecodec as tc;
use tidb_types::datum::{
    Datum, KindBytes, KindInt64, KindString, KindUint64, new_int_datum, new_uint_datum,
};

use crate::meta_policy::{MetaReadPolicy, MetaReadTier};

const YIELD_STRIDE: usize = 256;

struct StatsMetaHistoryCols<'a> {
    table_id: &'a ColumnInfo,
    modify_count: &'a ColumnInfo,
    count: &'a ColumnInfo,
    version: &'a ColumnInfo,
}

impl<'a> StatsMetaHistoryCols<'a> {
    // glue: resolve mysql.stats_meta_history columns by lowercase name
    fn resolve(tbl: &'a TableInfo) -> Result<Self, Error> {
        Ok(Self {
            table_id: req_col(tbl, "table_id")?,
            modify_count: req_col(tbl, "modify_count")?,
            count: req_col(tbl, "count")?,
            version: req_col(tbl, "version")?,
        })
    }

    // glue: build col_id -> FieldType map for row decoding
    fn col_types(&self) -> HashMap<i64, &'a FieldType> {
        let mut m = HashMap::with_capacity(4);
        m.insert(self.table_id.id, &self.table_id.field_type);
        m.insert(self.modify_count.id, &self.modify_count.field_type);
        m.insert(self.count.id, &self.count.field_type);
        m.insert(self.version.id, &self.version.field_type);
        m
    }
}

struct StatsHistoryCols<'a> {
    table_id: &'a ColumnInfo,
    stats_data: &'a ColumnInfo,
    seq_no: &'a ColumnInfo,
    version: &'a ColumnInfo,
}

impl<'a> StatsHistoryCols<'a> {
    // glue: resolve mysql.stats_history columns by lowercase name
    fn resolve(tbl: &'a TableInfo) -> Result<Self, Error> {
        Ok(Self {
            table_id: req_col(tbl, "table_id")?,
            stats_data: req_col(tbl, "stats_data")?,
            seq_no: req_col(tbl, "seq_no")?,
            version: req_col(tbl, "version")?,
        })
    }

    // glue: build col_id -> FieldType map for row decoding
    fn col_types(&self) -> HashMap<i64, &'a FieldType> {
        let mut m = HashMap::with_capacity(4);
        m.insert(self.table_id.id, &self.table_id.field_type);
        m.insert(self.stats_data.id, &self.stats_data.field_type);
        m.insert(self.seq_no.id, &self.seq_no.field_type);
        m.insert(self.version.id, &self.version.field_type);
        m
    }
}

// glue: find required column by lowercase name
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

// glue: check whether clustered PK begins with the given column names in order
fn clustered_pk_starts_with(tbl: &TableInfo, names: &[&str]) -> bool {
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
    let pk_cols = pk.columns.as_deref().unwrap_or(&[]);
    if pk_cols.len() < names.len() {
        return false;
    }
    names
        .iter()
        .enumerate()
        .all(|(i, want)| pk_cols[i].name.l == *want)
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

// glue: extract integer datum as i64
fn datum_i64(row: &HashMap<i64, Datum>, col_id: i64, tbl_name: &str) -> Result<i64, Error> {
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
            "unexpected datum kind {other} for integer column {col_id} in mysql.{tbl_name}"
        ))),
    }
}

// glue: extract version datum as i128 for overflow-free comparison against u64 snapshot
fn datum_version_i128(
    row: &HashMap<i64, Datum>,
    col: &ColumnInfo,
    tbl_name: &str,
) -> Result<i128, Error> {
    let Some(d) = row.get(&col.id) else {
        return Ok(0);
    };
    if d.is_null() {
        return Ok(0);
    }
    match d.kind() {
        k if k == KindInt64 => Ok(i128::from(d.get_int64())),
        k if k == KindUint64 => Ok(i128::from(d.get_uint64())),
        other => Err(tidb_base::errors::new(format!(
            "unexpected datum kind {other} for version column {} in mysql.{tbl_name}",
            col.id
        ))),
    }
}

// glue: extract blob/bytes datum
fn datum_bytes(row: &HashMap<i64, Datum>, col_id: i64, tbl_name: &str) -> Result<Vec<u8>, Error> {
    let Some(d) = row.get(&col_id) else {
        return Ok(Vec::new());
    };
    if d.is_null() {
        return Ok(Vec::new());
    }
    match d.kind() {
        k if k == KindBytes || k == KindString => Ok(d.get_bytes().to_vec()),
        other => Err(tidb_base::errors::new(format!(
            "unexpected datum kind {other} for blob column {col_id} in mysql.{tbl_name}"
        ))),
    }
}

// glue: encode datums with UTC location
fn encode_datums(datums: &[Datum]) -> Result<Vec<u8>, Error> {
    let mut buf = Vec::new();
    encode_key(&utc(), &mut buf, datums)?;
    Ok(buf)
}

// glue: build [start, end) range for clustered PK starting with (table_id, version) with version <= snapshot
fn clustered_table_version_range(
    tbl: &TableInfo,
    ver_col: &ColumnInfo,
    physical_id: i64,
    snapshot: u64,
) -> Result<(tidb_kv::key::Key, tidb_kv::key::Key), Error> {
    let start = tc::encode_row_key(tbl.id, &encode_datums(&[new_int_datum(physical_id)])?);
    let end = if has_unsigned_flag(ver_col.field_type.get_flag()) {
        tc::encode_row_key(
            tbl.id,
            &encode_datums(&[new_int_datum(physical_id), new_uint_datum(snapshot)])?,
        )
        .prefix_next()
    } else if snapshot <= i64::MAX as u64 {
        tc::encode_row_key(
            tbl.id,
            &encode_datums(&[new_int_datum(physical_id), new_int_datum(snapshot as i64)])?,
        )
        .prefix_next()
    } else {
        start.prefix_next()
    };
    Ok((start, end))
}

// glue: read (modify_count, count) for the highest version <= snapshot in mysql.stats_meta_history
async fn read_latest_stats_meta_history(
    snap: &dyn Snapshot,
    tbl: &TableInfo,
    physical_id: i64,
    snapshot: u64,
) -> Result<Option<(i64, i64)>, Error> {
    let schema = StatsMetaHistoryCols::resolve(tbl)?;
    let col_types = schema.col_types();
    let handle_cols = handle_col_ids(tbl);
    let loc = utc();
    let snap_i128 = i128::from(snapshot);

    if clustered_pk_starts_with(tbl, &["table_id", "version"]) {
        let (start, end) =
            clustered_table_version_range(tbl, schema.version, physical_id, snapshot)?;
        let mut it = snap.iter_reverse(&end, &start).await?;
        let mut result = None;
        while it.valid() {
            let key_bytes = &it.key().0;
            if tc::is_record_key(key_bytes) {
                let row =
                    decode_record_datums(key_bytes, it.value(), &col_types, &handle_cols, &loc)?;
                let tid = datum_i64(&row, schema.table_id.id, "stats_meta_history")?;
                let ver = datum_version_i128(&row, schema.version, "stats_meta_history")?;
                if tid == physical_id && ver <= snap_i128 {
                    let modify_count =
                        datum_i64(&row, schema.modify_count.id, "stats_meta_history")?;
                    let count = datum_i64(&row, schema.count.id, "stats_meta_history")?;
                    result = Some((modify_count, count));
                    break;
                }
            }
            it.next().await?;
        }
        it.close();
        return Ok(result);
    }

    // Legacy non-clustered fallback.
    let start = tc::gen_table_record_prefix(tbl.id);
    let end = start.prefix_next();
    let mut it = snap.iter(&start, &end).await?;
    let mut best: Option<(i128, i64, i64)> = None;
    let mut steps = 0usize;
    while it.valid() {
        let key_bytes = &it.key().0;
        if tc::is_record_key(key_bytes) {
            let row = decode_record_datums(key_bytes, it.value(), &col_types, &handle_cols, &loc)?;
            let tid = datum_i64(&row, schema.table_id.id, "stats_meta_history")?;
            let ver = datum_version_i128(&row, schema.version, "stats_meta_history")?;
            if tid == physical_id
                && ver <= snap_i128
                && best.is_none_or(|(best_ver, _, _)| ver > best_ver)
            {
                let modify_count = datum_i64(&row, schema.modify_count.id, "stats_meta_history")?;
                let count = datum_i64(&row, schema.count.id, "stats_meta_history")?;
                best = Some((ver, modify_count, count));
            }
        }
        it.next().await?;
        steps += 1;
        if steps.is_multiple_of(YIELD_STRIDE) {
            tokio::task::yield_now().await;
        }
    }
    it.close();
    Ok(best.map(|(_, m, c)| (m, c)))
}

// glue: read ordered stats_data blocks for the highest version <= snapshot in mysql.stats_history
async fn read_latest_stats_history_blocks(
    snap: &dyn Snapshot,
    tbl: &TableInfo,
    physical_id: i64,
    snapshot: u64,
) -> Result<Option<Vec<Vec<u8>>>, Error> {
    let schema = StatsHistoryCols::resolve(tbl)?;
    let col_types = schema.col_types();
    let handle_cols = handle_col_ids(tbl);
    let loc = utc();
    let snap_i128 = i128::from(snapshot);

    if clustered_pk_starts_with(tbl, &["table_id", "version", "seq_no"]) {
        let (start, end) =
            clustered_table_version_range(tbl, schema.version, physical_id, snapshot)?;
        let mut it = snap.iter_reverse(&end, &start).await?;
        let mut target_ver: Option<i128> = None;
        let mut seq_blocks: Vec<(i64, Vec<u8>)> = Vec::new();
        let mut steps = 0usize;
        while it.valid() {
            let key_bytes = &it.key().0;
            if tc::is_record_key(key_bytes) {
                let row =
                    decode_record_datums(key_bytes, it.value(), &col_types, &handle_cols, &loc)?;
                let tid = datum_i64(&row, schema.table_id.id, "stats_history")?;
                let ver = datum_version_i128(&row, schema.version, "stats_history")?;
                if tid == physical_id && ver <= snap_i128 {
                    match target_ver {
                        None => target_ver = Some(ver),
                        Some(want) if ver != want => break,
                        Some(_) => {}
                    }
                    let seq_no = datum_i64(&row, schema.seq_no.id, "stats_history")?;
                    let data = datum_bytes(&row, schema.stats_data.id, "stats_history")?;
                    seq_blocks.push((seq_no, data));
                }
            }
            it.next().await?;
            steps += 1;
            if steps.is_multiple_of(YIELD_STRIDE) {
                tokio::task::yield_now().await;
            }
        }
        it.close();
        if seq_blocks.is_empty() {
            return Ok(None);
        }
        seq_blocks.sort_by_key(|(seq, _)| *seq);
        return Ok(Some(seq_blocks.into_iter().map(|(_, b)| b).collect()));
    }

    // Legacy non-clustered fallback.
    let start = tc::gen_table_record_prefix(tbl.id);
    let end = start.prefix_next();
    let mut it = snap.iter(&start, &end).await?;
    let mut best_ver: Option<i128> = None;
    let mut seq_blocks: Vec<(i64, Vec<u8>)> = Vec::new();
    let mut steps = 0usize;
    while it.valid() {
        let key_bytes = &it.key().0;
        if tc::is_record_key(key_bytes) {
            let row = decode_record_datums(key_bytes, it.value(), &col_types, &handle_cols, &loc)?;
            let tid = datum_i64(&row, schema.table_id.id, "stats_history")?;
            let ver = datum_version_i128(&row, schema.version, "stats_history")?;
            if tid == physical_id && ver <= snap_i128 {
                let seq_no = datum_i64(&row, schema.seq_no.id, "stats_history")?;
                let data = datum_bytes(&row, schema.stats_data.id, "stats_history")?;
                match best_ver {
                    None => {
                        best_ver = Some(ver);
                        seq_blocks.push((seq_no, data));
                    }
                    Some(cur) if ver > cur => {
                        best_ver = Some(ver);
                        seq_blocks.clear();
                        seq_blocks.push((seq_no, data));
                    }
                    Some(cur) if ver == cur => {
                        seq_blocks.push((seq_no, data));
                    }
                    Some(_) => {}
                }
            }
        }
        it.next().await?;
        steps += 1;
        if steps.is_multiple_of(YIELD_STRIDE) {
            tokio::task::yield_now().await;
        }
    }
    it.close();
    if seq_blocks.is_empty() {
        return Ok(None);
    }
    seq_blocks.sort_by_key(|(seq, _)| *seq);
    Ok(Some(seq_blocks.into_iter().map(|(_, b)| b).collect()))
}

/// Converts the historical stats of `physical_id` at or before `snapshot` into a [`JsonTable`].
///
/// Returns `Ok(None)` when either `mysql.stats_meta_history` or `mysql.stats_history` has no
/// record with `version <= snapshot` (matching Go `TableHistoricalStatsToJSON`'s `exist = false`).
// go: pkg/statistics/handle/storage/json.go TableHistoricalStatsToJSON L2 (direct KV snapshot scan of mysql.stats_meta_history and mysql.stats_history instead of ExecRows)
pub async fn table_historical_stats_to_json(
    store: &Arc<dyn Storage>,
    info_cache: &InfoCache,
    policy: &MetaReadPolicy,
    physical_id: i64,
    snapshot: u64,
) -> Result<Option<JsonTable>, Error> {
    let is = info_cache
        .get_latest()
        .ok_or_else(|| tidb_base::errors::new("infoschema is not initialized"))?;
    let meta_hist_tbl = Arc::clone(
        is.table_by_name(
            Ctx::background(),
            &CIStr::new("mysql"),
            &CIStr::new("stats_meta_history"),
        )
        .await?
        .meta(),
    );
    let stats_hist_tbl = Arc::clone(
        is.table_by_name(
            Ctx::background(),
            &CIStr::new("mysql"),
            &CIStr::new("stats_history"),
        )
        .await?
        .meta(),
    );

    let ver = store.current_version(GlobalTxnScope).await?;
    let snap = store.get_snapshot(ver);
    policy.apply_snapshot_options(
        snap.as_ref(),
        MetaReadTier::FullLoad,
        tidb_kv::option::InternalTxnStats,
    );

    let Some((modify_count, count)) =
        read_latest_stats_meta_history(snap.as_ref(), &meta_hist_tbl, physical_id, snapshot)
            .await?
    else {
        tidb_base::log_warn!(
            "failed to get records of stats_meta_history",
            "table-id" => physical_id,
            "snapshotTS" => snapshot
        );
        return Ok(None);
    };

    let Some(blocks) =
        read_latest_stats_history_blocks(snap.as_ref(), &stats_hist_tbl, physical_id, snapshot)
            .await?
    else {
        tidb_base::log_warn!(
            "failed to get record of stats_history",
            "table-id" => physical_id,
            "snapshotTS" => snapshot
        );
        return Ok(None);
    };

    let mut json_tbl = blocks_to_json_table(&blocks)?;
    json_tbl.count = count;
    json_tbl.modify_count = modify_count;
    json_tbl.is_historical_stats = true;
    Ok(Some(json_tbl))
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::io::Write as _;

    use flate2::Compression;
    use flate2::write::GzEncoder;
    use tidb_base::mysql;
    use tidb_infoschema::autoid::Allocators;
    use tidb_infoschema::cache::new_cache;
    use tidb_infoschema::infoschema_v2::{TableItem, new_data, new_info_schema_v2};
    use tidb_infoschema::table::table_from_meta;
    use tidb_kv::context::Context;
    use tidb_kv::error::ErrNotExist;
    use tidb_kv::key::{Handle, IntHandle, Key, new_common_handle};
    use tidb_kv::kv::{
        BatchGetOption, BatchGetter, Client, GetOption, Getter, Iterator as KvIterator, KvFuture,
        OptionValue, Retriever, Snapshot, Storage, Transaction, TxnOption, ValueEntry,
        new_value_entry,
    };
    use tidb_kv::version::{Version, new_version};
    use tidb_model::{DBInfo, IndexColumn, IndexInfo, StatePublic};
    use tidb_tablecodec::rowcodec::Encoder as RowEncoder;
    use tidb_types::datum::{new_bytes_datum, new_int_datum};
    use tidb_types::field_type::new_field_type;

    use super::*;

    struct MemIter {
        entries: Vec<(Vec<u8>, Vec<u8>)>,
        idx: usize,
        cur_key: Key,
    }

    impl KvIterator for MemIter {
        fn valid(&self) -> bool {
            self.idx < self.entries.len()
        }
        fn key(&self) -> &Key {
            &self.cur_key
        }
        fn value(&self) -> &[u8] {
            self.entries
                .get(self.idx)
                .map_or(&[], |(_, v)| v.as_slice())
        }
        fn next(&mut self) -> KvFuture<'_, ()> {
            self.idx += 1;
            self.cur_key = self
                .entries
                .get(self.idx)
                .map(|(k, _)| Key(k.clone()))
                .unwrap_or_default();
            Box::pin(async { Ok(()) })
        }
        fn close(&mut self) {
            self.idx = self.entries.len();
        }
    }

    struct MemSnap {
        data: Arc<BTreeMap<Vec<u8>, Vec<u8>>>,
    }

    impl Getter for MemSnap {
        fn get<'a>(
            &'a self,
            _: &'a Context,
            k: &'a Key,
            _: &'a [GetOption],
        ) -> KvFuture<'a, ValueEntry> {
            match self.data.get(&k.0) {
                Some(v) => Box::pin(async move { Ok(new_value_entry(v.clone(), 0)) }),
                None => Box::pin(async { Err(ErrNotExist.fast_gen_by_args(vec![])) }),
            }
        }
    }

    impl BatchGetter for MemSnap {
        fn batch_get<'a>(
            &'a self,
            _: &'a Context,
            keys: &'a [Key],
            _: &'a [BatchGetOption],
        ) -> KvFuture<'a, HashMap<Vec<u8>, ValueEntry>> {
            let mut out = HashMap::new();
            for k in keys {
                if let Some(v) = self.data.get(&k.0) {
                    out.insert(k.0.clone(), new_value_entry(v.clone(), 0));
                }
            }
            Box::pin(async move { Ok(out) })
        }
    }

    impl Retriever for MemSnap {
        fn iter<'a: 'f, 'f>(
            &'a self,
            k: &'f Key,
            upper_bound: &'f Key,
        ) -> KvFuture<'f, Box<dyn KvIterator + 'a>> {
            let entries: Vec<(Vec<u8>, Vec<u8>)> = self
                .data
                .range(k.0.clone()..upper_bound.0.clone())
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect();
            let cur_key = Key(entries.first().map(|p| p.0.clone()).unwrap_or_default());
            Box::pin(async move {
                Ok(Box::new(MemIter {
                    entries,
                    idx: 0,
                    cur_key,
                }) as Box<dyn KvIterator + 'a>)
            })
        }

        fn iter_reverse<'a: 'f, 'f>(
            &'a self,
            k: &'f Key,
            lower_bound: &'f Key,
        ) -> KvFuture<'f, Box<dyn KvIterator + 'a>> {
            let entries: Vec<(Vec<u8>, Vec<u8>)> = self
                .data
                .range(lower_bound.0.clone()..k.0.clone())
                .rev()
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect();
            let cur_key = Key(entries.first().map(|p| p.0.clone()).unwrap_or_default());
            Box::pin(async move {
                Ok(Box::new(MemIter {
                    entries,
                    idx: 0,
                    cur_key,
                }) as Box<dyn KvIterator + 'a>)
            })
        }
    }

    impl Snapshot for MemSnap {
        fn set_option(&self, _: isize, _: OptionValue) {}
    }

    struct MemStorage {
        data: Arc<BTreeMap<Vec<u8>, Vec<u8>>>,
    }

    impl Storage for MemStorage {
        fn begin<'a>(&'a self, _: &'a [TxnOption]) -> KvFuture<'a, Box<dyn Transaction>> {
            unimplemented!("unused")
        }
        fn get_snapshot(&self, _: Version) -> Arc<dyn Snapshot> {
            Arc::new(MemSnap {
                data: Arc::clone(&self.data),
            })
        }
        fn get_client(&self) -> Arc<dyn Client> {
            unimplemented!("unused")
        }
        fn close(&self) -> Result<(), Error> {
            Ok(())
        }
        fn uuid(&self) -> String {
            "mem-stats-history".to_owned()
        }
        fn current_version<'a>(&'a self, _: &'a str) -> KvFuture<'a, Version> {
            Box::pin(async { Ok(new_version(999)) })
        }
        fn name(&self) -> String {
            "mem".to_owned()
        }
        fn describe(&self) -> String {
            "mem".to_owned()
        }
        fn get_min_safe_ts(&self, _: &str) -> u64 {
            0
        }
    }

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

    fn build_history_tables(clustered: bool) -> (TableInfo, TableInfo) {
        let meta_tbl = TableInfo {
            id: 70,
            name: CIStr::new("stats_meta_history"),
            state: StatePublic,
            is_common_handle: clustered,
            columns: Some(vec![
                mk_col(1, 0, "table_id", mysql::TypeLonglong),
                mk_col(2, 1, "modify_count", mysql::TypeLonglong),
                mk_col(3, 2, "count", mysql::TypeLonglong),
                mk_col(4, 3, "version", mysql::TypeLonglong),
            ]),
            indices: Some(vec![Arc::new(IndexInfo {
                id: 1,
                name: CIStr::new("PRIMARY"),
                primary: true,
                state: StatePublic,
                columns: Some(vec![
                    IndexColumn {
                        name: CIStr::new("table_id"),
                        offset: 0,
                        length: -1,
                        use_changing_type: false,
                    },
                    IndexColumn {
                        name: CIStr::new("version"),
                        offset: 3,
                        length: -1,
                        use_changing_type: false,
                    },
                ]),
                ..IndexInfo::default()
            })]),
            ..TableInfo::default()
        };
        let stats_tbl = TableInfo {
            id: 71,
            name: CIStr::new("stats_history"),
            state: StatePublic,
            is_common_handle: clustered,
            columns: Some(vec![
                mk_col(1, 0, "table_id", mysql::TypeLonglong),
                mk_col(2, 1, "stats_data", mysql::TypeLongBlob),
                mk_col(3, 2, "seq_no", mysql::TypeLonglong),
                mk_col(4, 3, "version", mysql::TypeLonglong),
            ]),
            indices: Some(vec![Arc::new(IndexInfo {
                id: 1,
                name: CIStr::new("PRIMARY"),
                primary: true,
                state: StatePublic,
                columns: Some(vec![
                    IndexColumn {
                        name: CIStr::new("table_id"),
                        offset: 0,
                        length: -1,
                        use_changing_type: false,
                    },
                    IndexColumn {
                        name: CIStr::new("version"),
                        offset: 3,
                        length: -1,
                        use_changing_type: false,
                    },
                    IndexColumn {
                        name: CIStr::new("seq_no"),
                        offset: 2,
                        length: -1,
                        use_changing_type: false,
                    },
                ]),
                ..IndexInfo::default()
            })]),
            ..TableInfo::default()
        };
        (meta_tbl, stats_tbl)
    }

    fn gzip_bytes(raw: &[u8]) -> Vec<u8> {
        let mut gz = GzEncoder::new(Vec::new(), Compression::default());
        gz.write_all(raw).unwrap();
        gz.finish().unwrap()
    }

    fn put_history_fixture(
        kv: &mut BTreeMap<Vec<u8>, Vec<u8>>,
        meta_tbl: &TableInfo,
        stats_tbl: &TableInfo,
        clustered: bool,
    ) {
        let mut enc = RowEncoder::default();
        enc.enable = true;
        let loc = utc();
        let insert_meta = |kv: &mut BTreeMap<Vec<u8>, Vec<u8>>,
                           enc: &mut RowEncoder,
                           row_id: i64,
                           tid: i64,
                           ver: i64,
                           modify_count: i64,
                           count: i64| {
            let (key, col_ids, vals) = if clustered {
                let enc_pk = encode_datums(&[new_int_datum(tid), new_int_datum(ver)]).unwrap();
                let handle = Handle::Common(Arc::new(new_common_handle(enc_pk).unwrap()));
                (
                    tc::encode_record_key(&tc::gen_table_record_prefix(meta_tbl.id), &handle),
                    vec![2, 3],
                    vec![new_int_datum(modify_count), new_int_datum(count)],
                )
            } else {
                let handle = Handle::Int(IntHandle(row_id));
                (
                    tc::encode_record_key(&tc::gen_table_record_prefix(meta_tbl.id), &handle),
                    vec![1, 2, 3, 4],
                    vec![
                        new_int_datum(tid),
                        new_int_datum(modify_count),
                        new_int_datum(count),
                        new_int_datum(ver),
                    ],
                )
            };
            let val = enc
                .encode(Some(&loc), &col_ids, &vals, None, Vec::new())
                .unwrap();
            kv.insert(key.0, val);
        };

        let insert_stats = |kv: &mut BTreeMap<Vec<u8>, Vec<u8>>,
                            enc: &mut RowEncoder,
                            row_id: i64,
                            tid: i64,
                            ver: i64,
                            seq_no: i64,
                            blob: Vec<u8>| {
            let (key, col_ids, vals) = if clustered {
                let enc_pk = encode_datums(&[
                    new_int_datum(tid),
                    new_int_datum(ver),
                    new_int_datum(seq_no),
                ])
                .unwrap();
                let handle = Handle::Common(Arc::new(new_common_handle(enc_pk).unwrap()));
                (
                    tc::encode_record_key(&tc::gen_table_record_prefix(stats_tbl.id), &handle),
                    vec![2],
                    vec![new_bytes_datum(blob)],
                )
            } else {
                let handle = Handle::Int(IntHandle(row_id));
                (
                    tc::encode_record_key(&tc::gen_table_record_prefix(stats_tbl.id), &handle),
                    vec![1, 2, 3, 4],
                    vec![
                        new_int_datum(tid),
                        new_bytes_datum(blob),
                        new_int_datum(seq_no),
                        new_int_datum(ver),
                    ],
                )
            };
            let val = enc
                .encode(Some(&loc), &col_ids, &vals, None, Vec::new())
                .unwrap();
            kv.insert(key.0, val);
        };

        // Multi-version fixture for table 42 with decoupled meta_history and stats_history versions:
        // - stats_meta_history versions: 100 (count=1000, mod=7), 180 (count=1800, mod=18), 200 (count=2000, mod=20)
        // - stats_history versions:      100 (multi-block),       150 (single-block),       200 (single-block)
        // Plus noise table 99 (meta only, no stats_history).
        insert_meta(kv, &mut enc, 1, 42, 100, 7, 1000);
        insert_meta(kv, &mut enc, 2, 42, 180, 18, 1800);
        insert_meta(kv, &mut enc, 3, 42, 200, 20, 2000);
        insert_meta(kv, &mut enc, 4, 99, 120, 1, 10);

        let v100_json = br#"{"columns":{},"indices":{},"partitions":null,"database_name":"test","table_name":"t1","ext_stats":null,"predicate_columns":[],"count":5,"modify_count":1,"version":100,"is_historical_stats":false}"#;
        let v100_gz = gzip_bytes(v100_json);
        let mid = v100_gz.len() / 2;
        insert_stats(kv, &mut enc, 10, 42, 100, 0, v100_gz[..mid].to_vec());
        insert_stats(kv, &mut enc, 11, 42, 100, 1, v100_gz[mid..].to_vec());

        let v150_json = br#"{"columns":{},"indices":{},"partitions":null,"database_name":"test","table_name":"t1","ext_stats":null,"predicate_columns":[],"count":6,"modify_count":2,"version":150,"is_historical_stats":false}"#;
        insert_stats(kv, &mut enc, 12, 42, 150, 0, gzip_bytes(v150_json));

        let v200_json = br#"{"columns":{},"indices":{},"partitions":null,"database_name":"test","table_name":"t1","ext_stats":null,"predicate_columns":[],"count":8,"modify_count":3,"version":200,"is_historical_stats":false}"#;
        insert_stats(kv, &mut enc, 13, 42, 200, 0, gzip_bytes(v200_json));
    }

    fn build_info_cache(meta_tbl: TableInfo, stats_tbl: TableInfo) -> InfoCache {
        let data = new_data();
        let mysql_db = Arc::new(DBInfo {
            id: 3,
            name: CIStr::new("mysql"),
            state: StatePublic,
            ..DBInfo::default()
        });
        data.add_db_arc(0, Arc::clone(&mysql_db));
        for tbl in [meta_tbl, stats_tbl] {
            let item = TableItem {
                db_name: mysql_db.name.clone(),
                db_id: mysql_db.id,
                table_name: tbl.name.clone(),
                table_id: tbl.id,
                schema_version: 0,
                tomb: false,
            };
            let tbl_ref = table_from_meta(Allocators::default(), Arc::new(tbl)).unwrap();
            data.add(item, tbl_ref);
        }
        let is = new_info_schema_v2(None, None, data);
        let cache = new_cache(None, 4);
        cache.insert(Arc::new(is), 100);
        cache
    }

    #[tokio::test]
    async fn table_historical_stats_to_json_clustered_and_legacy_layouts() {
        for clustered in [true, false] {
            let (meta_tbl, stats_tbl) = build_history_tables(clustered);
            let mut kv = BTreeMap::new();
            put_history_fixture(&mut kv, &meta_tbl, &stats_tbl, clustered);
            let store: Arc<dyn Storage> = Arc::new(MemStorage { data: Arc::new(kv) });
            let cache = build_info_cache(meta_tbl, stats_tbl);
            let policy = MetaReadPolicy::default();

            // 1. Exact boundary snapshot == 100 picks v100 (multi-block) and meta@100 (catches `<=` vs `<`).
            let jt100 = table_historical_stats_to_json(&store, &cache, &policy, 42, 100)
                .await
                .unwrap()
                .expect("should find v100 at exact boundary snapshot == 100");
            assert_eq!(jt100.version, 100);
            assert_eq!(jt100.count, 1000);
            assert_eq!(jt100.modify_count, 7);
            assert!(jt100.is_historical_stats);

            // 2. Snapshot == 150 picks stats@150 (latest of {100, 150}) and meta@100 (different version!).
            let jt150 = table_historical_stats_to_json(&store, &cache, &policy, 42, 150)
                .await
                .unwrap()
                .expect("should find stats@150 + meta@100");
            assert_eq!(jt150.version, 150);
            assert_eq!(jt150.count, 1000);
            assert_eq!(jt150.modify_count, 7);
            assert!(jt150.is_historical_stats);

            // 3. Snapshot == 180 picks stats@150 (NOT meta version 180!) and meta@180 (latest of {100, 180}).
            //    Fails if `ver > best_ver` is inverted, `<=` becomes `<`, or stats is queried at meta_ver.
            let jt180 = table_historical_stats_to_json(&store, &cache, &policy, 42, 180)
                .await
                .unwrap()
                .expect("should find stats@150 + meta@180");
            assert_eq!(jt180.version, 150);
            assert_eq!(jt180.count, 1800);
            assert_eq!(jt180.modify_count, 18);
            assert!(jt180.is_historical_stats);

            // 4. Snapshot == 250 picks latest version 200 across all 3 versions.
            let jt250 = table_historical_stats_to_json(&store, &cache, &policy, 42, 250)
                .await
                .unwrap()
                .expect("should find v200");
            assert_eq!(jt250.version, 200);
            assert_eq!(jt250.count, 2000);
            assert_eq!(jt250.modify_count, 20);
            assert!(jt250.is_historical_stats);

            // 5. Snapshot 50 is before any history -> Ok(None) (triggers fallback).
            let none = table_historical_stats_to_json(&store, &cache, &policy, 42, 50)
                .await
                .unwrap();
            assert!(none.is_none());

            // 6. Table 99 has meta_history but no stats_history -> Ok(None).
            let missing_stats = table_historical_stats_to_json(&store, &cache, &policy, 99, 200)
                .await
                .unwrap();
            assert!(missing_stats.is_none());
        }
    }
}
