//! Mock KV snapshot integration tests for `DomainStatsStorageReader` (`tidb-domain`) paired
//! with `tidb-statistics::handle` (`InitStatsLite`, `InitStats`, `StatsCacheImpl::update`,
//! `LoadNeededHistograms`, `ReloadExtendedStatistics`).
//!
//! Explicitly verifies:
//! 1. **Single snapshot TS per load**: exactly ONE `current_version` acquisition across all
//!    6 `mysql.stats_*` tables and all concurrent paging tasks, with concurrent writes at a
//!    newer TS never tearing an in-flight load.
//! 2. **Clustered (v8.5.8) AND legacy non-clustered (`_tidb_rowid` + secondary/unique index)
//!    layouts**: both layouts produce field-for-field identical `statistics::Table` snapshots.
//! 3. **`idx_ver` range scan for incremental `Update`**: asserts ZERO full-table scans of
//!    `mysql.stats_meta`'s record prefix and verifies strict `> last_version` index seek +
//!    handle lookup (plus N13 `ShallowCopy` fast path when `last_stats_histograms_version` is
//!    unchanged).
//! 4. **Bounded concurrency on a 2-thread `ControlRuntime`**: runs multi-page `InitStats`
//!    concurrently with a 5ms control-plane health probe without starving the runtime.
#![expect(
    clippy::disallowed_methods,
    reason = "test code: blocking waits on the test thread are fine"
)]

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock};
use std::time::{Duration, Instant};

use parking_lot::{Mutex, RwLock};
use protobuf::Message;
use tidb_base::Error;
use tidb_base::config;
use tidb_base::gostd::time::utc;
use tidb_base::mysql::{
    PriKeyFlag, TypeBlob, TypeDouble, TypeLongBlob, TypeLonglong, TypeTiny, TypeVarchar,
    UnsignedFlag,
};
use tidb_codec::codec::encode_key;
use tidb_domain::{DomainStatsStorageReader, MetaReadPolicy};
use tidb_infoschema::infoschema_v2::{TableItem, new_data, new_info_schema_v2};
use tidb_infoschema::tables::table_from_meta;
use tidb_infoschema::{InfoCache, InfoSchemaV2, new_cache};
use tidb_kv::Context;
use tidb_kv::error::ErrNotExist;
use tidb_kv::key::{Handle, IntHandle, Key, new_common_handle};
use tidb_kv::kv::{
    BatchGetOption, BatchGetter, Client, GetOption, Getter, Iterator as KvIterator, KvFuture,
    OptionValue, Retriever, Snapshot, Storage, Transaction, TxnOption, ValueEntry, new_value_entry,
};
use tidb_kv::version::{Version, new_version};
use tidb_model::{ColumnInfo, DBInfo, IndexColumn, IndexInfo, StatePublic, TableInfo, TableItemID};
use tidb_parser::model::CIStr;
use tidb_parser::types::FieldType;
use tidb_runtime::ControlRuntime;
use tidb_statistics::asyncload::AsyncLoadHistogramNeededItems;
use tidb_statistics::handle::bootstrap::reset_max_tid_record_for_test;
use tidb_statistics::handle::new_handle;
use tidb_statistics::handle::storage_read::{
    StatsBucketRow, StatsExtendedRow, StatsFMSketchRow, StatsHistogramRow, StatsMetaRow,
    StatsTopNRow,
};
use tidb_statistics::table::Table;
use tidb_tablecodec::rowcodec::Encoder;
use tidb_tablecodec::tablecodec as tc;
use tidb_types::datum::{
    Datum, new_bytes_datum, new_float64_datum, new_int_datum, new_string_datum, new_uint_datum,
};

static STATS_KV_TEST_LOCK: LazyLock<tokio::sync::Mutex<()>> =
    LazyLock::new(|| tokio::sync::Mutex::new(()));

const MYSQL_DB_ID: i64 = 1;
const USER_DB_ID: i64 = 2;
const STATS_META_TID: i64 = 101;
const STATS_HIST_TID: i64 = 102;
const STATS_BUCKETS_TID: i64 = 103;
const STATS_TOPN_TID: i64 = 104;
const STATS_FM_TID: i64 = 105;
const STATS_EXT_TID: i64 = 106;

type Pairs = BTreeMap<Vec<u8>, Vec<u8>>;

// ---------------------------------------------------------------------------------------------
// MVCC Mock Store with operation recording & concurrency instrumentation

#[derive(Clone, Debug)]
struct ScanRecord {
    snap_ts: u64,
    start: Vec<u8>,
    end: Vec<u8>,
}

struct MockMvccStore {
    /// Committed KV snapshots keyed by TSO.
    versions: RwLock<BTreeMap<u64, Pairs>>,
    latest_ts: AtomicU64,
    current_version_calls: AtomicUsize,
    get_snapshot_calls: Mutex<Vec<u64>>,
    scans: Mutex<Vec<ScanRecord>>,
    gets: Mutex<Vec<(u64, Vec<u8>)>>,
    /// Optional TSO to jump to immediately after the first `current_version` call,
    /// simulating concurrent writes happening mid-load.
    advance_after_first_tso: AtomicU64,
    /// Optional per-scan delay + in-flight concurrency tracking for ControlRuntime tests.
    scan_delay_ms: AtomicU64,
    in_flight_scans: AtomicUsize,
    max_in_flight_scans: AtomicUsize,
}

impl MockMvccStore {
    fn new(initial_ts: u64) -> Arc<Self> {
        let mut versions = BTreeMap::new();
        versions.insert(initial_ts, Pairs::new());
        Arc::new(Self {
            versions: RwLock::new(versions),
            latest_ts: AtomicU64::new(initial_ts),
            current_version_calls: AtomicUsize::new(0),
            get_snapshot_calls: Mutex::new(Vec::new()),
            scans: Mutex::new(Vec::new()),
            gets: Mutex::new(Vec::new()),
            advance_after_first_tso: AtomicU64::new(0),
            scan_delay_ms: AtomicU64::new(0),
            in_flight_scans: AtomicUsize::new(0),
            max_in_flight_scans: AtomicUsize::new(0),
        })
    }

    fn put_snapshot(&self, ts: u64, pairs: Pairs) {
        self.versions.write().insert(ts, pairs);
    }

    fn set_latest_ts(&self, ts: u64) {
        self.latest_ts.store(ts, Ordering::SeqCst);
    }

    fn reset_metrics(&self) {
        self.current_version_calls.store(0, Ordering::SeqCst);
        self.get_snapshot_calls.lock().clear();
        self.scans.lock().clear();
        self.gets.lock().clear();
        self.in_flight_scans.store(0, Ordering::SeqCst);
        self.max_in_flight_scans.store(0, Ordering::SeqCst);
    }

    fn pairs_at(&self, ts: u64) -> Pairs {
        let versions = self.versions.read();
        versions
            .range(..=ts)
            .next_back()
            .map(|(_, p)| p.clone())
            .unwrap_or_default()
    }
}

struct MockSnap {
    ts: u64,
    pairs: Pairs,
    store: Arc<MockMvccStore>,
}

struct MockIter {
    pairs: Vec<(Vec<u8>, Vec<u8>)>,
    i: usize,
    key: Key,
}

impl KvIterator for MockIter {
    fn valid(&self) -> bool {
        self.i < self.pairs.len()
    }
    fn key(&self) -> &Key {
        &self.key
    }
    fn value(&self) -> &[u8] {
        self.pairs.get(self.i).map_or(&[], |p| p.1.as_slice())
    }
    fn next(&mut self) -> KvFuture<'_, ()> {
        self.i += 1;
        self.key = Key(self
            .pairs
            .get(self.i)
            .map(|p| p.0.clone())
            .unwrap_or_default());
        Box::pin(async { Ok(()) })
    }
    fn close(&mut self) {}
}

impl Getter for MockSnap {
    fn get<'a>(
        &'a self,
        _: &'a Context,
        k: &'a Key,
        _: &'a [GetOption],
    ) -> KvFuture<'a, ValueEntry> {
        self.store.gets.lock().push((self.ts, k.0.clone()));
        let res = match self.pairs.get(&k.0) {
            Some(v) => Ok(new_value_entry(v.clone(), 0)),
            None => Err(ErrNotExist.clone()),
        };
        Box::pin(async move { res })
    }
}

impl Retriever for MockSnap {
    fn iter<'a: 'f, 'f>(
        &'a self,
        k: &'f Key,
        upper: &'f Key,
    ) -> KvFuture<'f, Box<dyn KvIterator + 'a>> {
        self.store.scans.lock().push(ScanRecord {
            snap_ts: self.ts,
            start: k.0.clone(),
            end: upper.0.clone(),
        });
        let pairs: Vec<_> = self
            .pairs
            .range(k.0.clone()..)
            .take_while(|(key, _)| upper.0.is_empty() || key.as_slice() < upper.0.as_slice())
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        let key = Key(pairs.first().map(|p| p.0.clone()).unwrap_or_default());
        let delay = self.store.scan_delay_ms.load(Ordering::Relaxed);
        let store = Arc::clone(&self.store);
        Box::pin(async move {
            let cur = store.in_flight_scans.fetch_add(1, Ordering::SeqCst) + 1;
            store.max_in_flight_scans.fetch_max(cur, Ordering::SeqCst);
            if delay > 0 {
                tokio::time::sleep(Duration::from_millis(delay)).await;
            }
            store.in_flight_scans.fetch_sub(1, Ordering::SeqCst);
            Ok(Box::new(MockIter { pairs, i: 0, key }) as Box<dyn KvIterator + 'a>)
        })
    }

    fn iter_reverse<'a: 'f, 'f>(
        &'a self,
        _: &'f Key,
        _: &'f Key,
    ) -> KvFuture<'f, Box<dyn KvIterator + 'a>> {
        unimplemented!()
    }
}

impl BatchGetter for MockSnap {
    fn batch_get<'a>(
        &'a self,
        _: &'a Context,
        keys: &'a [Key],
        _: &'a [BatchGetOption],
    ) -> KvFuture<'a, HashMap<Vec<u8>, ValueEntry>> {
        let mut out = HashMap::new();
        for k in keys {
            if let Some(v) = self.pairs.get(&k.0) {
                out.insert(k.0.clone(), new_value_entry(v.clone(), 0));
            }
        }
        Box::pin(async move { Ok(out) })
    }
}

impl Snapshot for MockSnap {
    fn set_option(&self, _: isize, _: OptionValue) {}
}

impl Storage for MockMvccStore {
    fn begin<'a>(&'a self, _: &'a [TxnOption]) -> KvFuture<'a, Box<dyn Transaction>> {
        Box::pin(async { Err(tidb_base::errors::new("read-only store forbids begin()")) })
    }
    fn get_snapshot(&self, ver: Version) -> Arc<dyn Snapshot> {
        self.get_snapshot_calls.lock().push(ver.ver);
        Arc::new(MockSnap {
            ts: ver.ver,
            pairs: self.pairs_at(ver.ver),
            store: Arc::new(MockMvccStore {
                versions: RwLock::new(BTreeMap::new()),
                latest_ts: AtomicU64::new(0),
                current_version_calls: AtomicUsize::new(0),
                get_snapshot_calls: Mutex::new(Vec::new()),
                scans: Mutex::new(Vec::new()),
                gets: Mutex::new(Vec::new()),
                advance_after_first_tso: AtomicU64::new(0),
                scan_delay_ms: AtomicU64::new(0),
                in_flight_scans: AtomicUsize::new(0),
                max_in_flight_scans: AtomicUsize::new(0),
            }),
        })
    }
    fn get_client(&self) -> Arc<dyn Client> {
        unimplemented!()
    }
    fn close(&self) -> Result<(), Error> {
        Ok(())
    }
    fn uuid(&self) -> String {
        "mock-mvcc-stats-store".to_owned()
    }
    fn current_version<'a>(&'a self, _: &'a str) -> KvFuture<'a, Version> {
        let call_idx = self.current_version_calls.fetch_add(1, Ordering::SeqCst);
        let ts = self.latest_ts.load(Ordering::SeqCst);
        if call_idx == 0 {
            let next_ts = self.advance_after_first_tso.load(Ordering::SeqCst);
            if next_ts > 0 {
                self.latest_ts.store(next_ts, Ordering::SeqCst);
            }
        }
        Box::pin(async move { Ok(new_version(ts)) })
    }
    fn name(&self) -> String {
        "mock-mvcc-stats-store".to_owned()
    }
    fn describe(&self) -> String {
        "mock-mvcc-stats-store".to_owned()
    }
    fn get_min_safe_ts(&self, _: &str) -> u64 {
        0
    }
}

/// Wrapper implementing `Storage` on `Arc<MockMvccStore>` so `MockSnap` records metrics back
/// into the SAME shared `Arc<MockMvccStore>`!
struct SharedMockStore(Arc<MockMvccStore>);

impl Storage for SharedMockStore {
    fn begin<'a>(&'a self, opts: &'a [TxnOption]) -> KvFuture<'a, Box<dyn Transaction>> {
        self.0.begin(opts)
    }
    fn get_snapshot(&self, ver: Version) -> Arc<dyn Snapshot> {
        self.0.get_snapshot_calls.lock().push(ver.ver);
        Arc::new(MockSnap {
            ts: ver.ver,
            pairs: self.0.pairs_at(ver.ver),
            store: Arc::clone(&self.0),
        })
    }
    fn get_client(&self) -> Arc<dyn Client> {
        unimplemented!()
    }
    fn close(&self) -> Result<(), Error> {
        Ok(())
    }
    fn uuid(&self) -> String {
        self.0.uuid()
    }
    fn current_version<'a>(&'a self, scope: &'a str) -> KvFuture<'a, Version> {
        self.0.current_version(scope)
    }
    fn name(&self) -> String {
        self.0.name()
    }
    fn describe(&self) -> String {
        self.0.describe()
    }
    fn get_min_safe_ts(&self, scope: &str) -> u64 {
        self.0.get_min_safe_ts(scope)
    }
}

// ---------------------------------------------------------------------------------------------
// System table schemas (Clustered v8.5.8 vs Legacy Non-Clustered) & KV encoders

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Layout {
    Clustered,
    NonClustered,
}

fn make_col(id: i64, offset: isize, name: &str, tp: u8, flag: usize) -> Arc<ColumnInfo> {
    let mut ft = FieldType::new(tp);
    if flag != 0 {
        ft.add_flag(flag);
    }
    Arc::new(ColumnInfo {
        id,
        offset,
        name: CIStr::new(name),
        field_type: ft,
        state: StatePublic,
        ..ColumnInfo::default()
    })
}

fn make_idx(
    id: i64,
    name: &str,
    primary: bool,
    unique: bool,
    cols: &[(&str, isize)],
) -> Arc<IndexInfo> {
    Arc::new(IndexInfo {
        id,
        name: CIStr::new(name),
        primary,
        unique,
        columns: Some(
            cols.iter()
                .map(|&(cname, offset)| IndexColumn {
                    name: CIStr::new(cname),
                    offset,
                    length: -1,
                    ..IndexColumn::default()
                })
                .collect(),
        ),
        state: StatePublic,
        ..IndexInfo::default()
    })
}

fn build_stats_meta_info(layout: Layout) -> Arc<TableInfo> {
    let pk_flag = if layout == Layout::Clustered {
        PriKeyFlag
    } else {
        0
    };
    let cols = vec![
        make_col(1, 0, "version", TypeLonglong, UnsignedFlag),
        make_col(2, 1, "table_id", TypeLonglong, pk_flag),
        make_col(3, 2, "modify_count", TypeLonglong, 0),
        make_col(4, 3, "count", TypeLonglong, UnsignedFlag),
        make_col(5, 4, "snapshot", TypeLonglong, UnsignedFlag),
        make_col(
            6,
            5,
            "last_stats_histograms_version",
            TypeLonglong,
            UnsignedFlag,
        ),
    ];
    let mut indices = vec![make_idx(1, "idx_ver", false, false, &[("version", 0)])];
    if layout == Layout::NonClustered {
        indices.push(make_idx(2, "tbl", false, true, &[("table_id", 1)]));
    }
    Arc::new(TableInfo {
        id: STATS_META_TID,
        dbid: MYSQL_DB_ID,
        name: CIStr::new("stats_meta"),
        columns: Some(cols),
        indices: Some(indices),
        pk_is_handle: layout == Layout::Clustered,
        is_common_handle: false,
        state: StatePublic,
        ..TableInfo::default()
    })
}

fn build_stats_hist_info(layout: Layout) -> Arc<TableInfo> {
    let cols = vec![
        make_col(1, 0, "table_id", TypeLonglong, 0),
        make_col(2, 1, "is_index", TypeTiny, 0),
        make_col(3, 2, "hist_id", TypeLonglong, 0),
        make_col(4, 3, "distinct_count", TypeLonglong, 0),
        make_col(5, 4, "null_count", TypeLonglong, 0),
        make_col(6, 5, "tot_col_size", TypeLonglong, 0),
        make_col(7, 6, "modify_count", TypeLonglong, 0),
        make_col(8, 7, "version", TypeLonglong, UnsignedFlag),
        make_col(9, 8, "cm_sketch", TypeBlob, 0),
        make_col(10, 9, "stats_ver", TypeLonglong, 0),
        make_col(11, 10, "flag", TypeLonglong, 0),
        make_col(12, 11, "correlation", TypeDouble, 0),
        make_col(13, 12, "last_analyze_pos", TypeLongBlob, 0),
    ];
    let idx = if layout == Layout::Clustered {
        make_idx(
            1,
            "PRIMARY",
            true,
            true,
            &[("table_id", 0), ("is_index", 1), ("hist_id", 2)],
        )
    } else {
        make_idx(
            1,
            "tbl",
            false,
            true,
            &[("table_id", 0), ("is_index", 1), ("hist_id", 2)],
        )
    };
    Arc::new(TableInfo {
        id: STATS_HIST_TID,
        dbid: MYSQL_DB_ID,
        name: CIStr::new("stats_histograms"),
        columns: Some(cols),
        indices: Some(vec![idx]),
        pk_is_handle: false,
        is_common_handle: layout == Layout::Clustered,
        state: StatePublic,
        ..TableInfo::default()
    })
}

fn build_stats_buckets_info(layout: Layout) -> Arc<TableInfo> {
    let cols = vec![
        make_col(1, 0, "table_id", TypeLonglong, 0),
        make_col(2, 1, "is_index", TypeTiny, 0),
        make_col(3, 2, "hist_id", TypeLonglong, 0),
        make_col(4, 3, "bucket_id", TypeLonglong, 0),
        make_col(5, 4, "count", TypeLonglong, 0),
        make_col(6, 5, "repeats", TypeLonglong, 0),
        make_col(7, 6, "upper_bound", TypeLongBlob, 0),
        make_col(8, 7, "lower_bound", TypeLongBlob, 0),
        make_col(9, 8, "ndv", TypeLonglong, 0),
    ];
    let idx = if layout == Layout::Clustered {
        make_idx(
            1,
            "PRIMARY",
            true,
            true,
            &[
                ("table_id", 0),
                ("is_index", 1),
                ("hist_id", 2),
                ("bucket_id", 3),
            ],
        )
    } else {
        make_idx(
            1,
            "tbl",
            false,
            true,
            &[
                ("table_id", 0),
                ("is_index", 1),
                ("hist_id", 2),
                ("bucket_id", 3),
            ],
        )
    };
    Arc::new(TableInfo {
        id: STATS_BUCKETS_TID,
        dbid: MYSQL_DB_ID,
        name: CIStr::new("stats_buckets"),
        columns: Some(cols),
        indices: Some(vec![idx]),
        pk_is_handle: false,
        is_common_handle: layout == Layout::Clustered,
        state: StatePublic,
        ..TableInfo::default()
    })
}

fn build_stats_top_n_info(_layout: Layout) -> Arc<TableInfo> {
    // Even in v8.5.8 fresh bootstrap, stats_top_n uses _tidb_rowid + INDEX tbl(table_id, is_index, hist_id).
    let cols = vec![
        make_col(1, 0, "table_id", TypeLonglong, 0),
        make_col(2, 1, "is_index", TypeTiny, 0),
        make_col(3, 2, "hist_id", TypeLonglong, 0),
        make_col(4, 3, "value", TypeLongBlob, 0),
        make_col(5, 4, "count", TypeLonglong, UnsignedFlag),
    ];
    let idx = make_idx(
        1,
        "tbl",
        false,
        false,
        &[("table_id", 0), ("is_index", 1), ("hist_id", 2)],
    );
    Arc::new(TableInfo {
        id: STATS_TOPN_TID,
        dbid: MYSQL_DB_ID,
        name: CIStr::new("stats_top_n"),
        columns: Some(cols),
        indices: Some(vec![idx]),
        pk_is_handle: false,
        is_common_handle: false,
        state: StatePublic,
        ..TableInfo::default()
    })
}

fn build_stats_fm_info(layout: Layout) -> Arc<TableInfo> {
    let cols = vec![
        make_col(1, 0, "table_id", TypeLonglong, 0),
        make_col(2, 1, "is_index", TypeTiny, 0),
        make_col(3, 2, "hist_id", TypeLonglong, 0),
        make_col(4, 3, "value", TypeLongBlob, 0),
    ];
    let idx = if layout == Layout::Clustered {
        make_idx(
            1,
            "PRIMARY",
            true,
            true,
            &[("table_id", 0), ("is_index", 1), ("hist_id", 2)],
        )
    } else {
        make_idx(
            1,
            "tbl",
            false,
            true,
            &[("table_id", 0), ("is_index", 1), ("hist_id", 2)],
        )
    };
    Arc::new(TableInfo {
        id: STATS_FM_TID,
        dbid: MYSQL_DB_ID,
        name: CIStr::new("stats_fm_sketch"),
        columns: Some(cols),
        indices: Some(vec![idx]),
        pk_is_handle: false,
        is_common_handle: layout == Layout::Clustered,
        state: StatePublic,
        ..TableInfo::default()
    })
}

fn build_stats_ext_info(layout: Layout) -> Arc<TableInfo> {
    let cols = vec![
        make_col(1, 0, "name", TypeVarchar, 0),
        make_col(2, 1, "type", TypeTiny, 0),
        make_col(3, 2, "table_id", TypeLonglong, 0),
        make_col(4, 3, "column_ids", TypeVarchar, 0),
        make_col(5, 4, "stats", TypeBlob, 0),
        make_col(6, 5, "version", TypeLonglong, UnsignedFlag),
        make_col(7, 6, "status", TypeTiny, 0),
    ];
    let mut indices = vec![make_idx(
        2,
        "idx_1",
        false,
        false,
        &[("table_id", 2), ("status", 6), ("version", 5)],
    )];
    if layout == Layout::Clustered {
        indices.insert(
            0,
            make_idx(1, "PRIMARY", true, true, &[("name", 0), ("table_id", 2)]),
        );
    } else {
        indices.insert(
            0,
            make_idx(1, "PRIMARY", false, true, &[("name", 0), ("table_id", 2)]),
        );
    }
    Arc::new(TableInfo {
        id: STATS_EXT_TID,
        dbid: MYSQL_DB_ID,
        name: CIStr::new("stats_extended"),
        columns: Some(cols),
        indices: Some(indices),
        pk_is_handle: false,
        is_common_handle: layout == Layout::Clustered,
        state: StatePublic,
        ..TableInfo::default()
    })
}

fn build_user_table_info(table_id: i64, name: &str) -> Arc<TableInfo> {
    let cols = vec![
        make_col(1, 0, "id", TypeLonglong, PriKeyFlag),
        make_col(2, 1, "k", TypeLonglong, 0),
        make_col(3, 2, "c", TypeVarchar, 0),
        make_col(4, 3, "unanalyzed", TypeLonglong, 0),
    ];
    let indices = vec![make_idx(1, "k_1", false, false, &[("k", 1)])];
    Arc::new(TableInfo {
        id: table_id,
        dbid: USER_DB_ID,
        name: CIStr::new(name),
        columns: Some(cols),
        indices: Some(indices),
        pk_is_handle: true,
        is_common_handle: false,
        state: StatePublic,
        ..TableInfo::default()
    })
}

struct StatsSchemaBundle {
    layout: Layout,
    meta: Arc<TableInfo>,
    hist: Arc<TableInfo>,
    buckets: Arc<TableInfo>,
    top_n: Arc<TableInfo>,
    fm: Arc<TableInfo>,
    ext: Arc<TableInfo>,
    locked: Arc<TableInfo>,
    info_cache: Arc<InfoCache>,
    is: Arc<InfoSchemaV2>,
}

fn build_stats_locked_info(layout: Layout) -> Arc<TableInfo> {
    let pk_flag = if layout == Layout::Clustered {
        PriKeyFlag
    } else {
        0
    };
    let cols = vec![
        make_col(1, 0, "table_id", TypeLonglong, pk_flag),
        make_col(2, 1, "modify_count", TypeLonglong, 0),
        make_col(3, 2, "count", TypeLonglong, 0),
        make_col(4, 3, "version", TypeLonglong, UnsignedFlag),
    ];
    let indices = if layout == Layout::NonClustered {
        vec![make_idx(1, "tbl", false, true, &[("table_id", 0)])]
    } else {
        Vec::new()
    };
    Arc::new(TableInfo {
        id: 17,
        dbid: MYSQL_DB_ID,
        name: CIStr::new("stats_table_locked"),
        columns: Some(cols),
        indices: Some(indices),
        pk_is_handle: layout == Layout::Clustered,
        is_common_handle: false,
        state: StatePublic,
        ..TableInfo::default()
    })
}

impl StatsSchemaBundle {
    fn new(layout: Layout, user_tables: &[Arc<TableInfo>]) -> Self {
        let data = new_data();
        data.add_db_arc(
            0,
            Arc::new(DBInfo {
                id: MYSQL_DB_ID,
                name: CIStr::new("mysql"),
                state: StatePublic,
                ..DBInfo::default()
            }),
        );
        data.add_db_arc(
            0,
            Arc::new(DBInfo {
                id: USER_DB_ID,
                name: CIStr::new("sbtest"),
                state: StatePublic,
                ..DBInfo::default()
            }),
        );
        let meta = build_stats_meta_info(layout);
        let hist = build_stats_hist_info(layout);
        let buckets = build_stats_buckets_info(layout);
        let top_n = build_stats_top_n_info(layout);
        let fm = build_stats_fm_info(layout);
        let ext = build_stats_ext_info(layout);
        let locked = build_stats_locked_info(layout);

        for sys_tbl in [&meta, &hist, &buckets, &top_n, &fm, &ext, &locked] {
            data.add(
                TableItem {
                    db_name: CIStr::new("mysql"),
                    db_id: MYSQL_DB_ID,
                    table_name: sys_tbl.name.clone(),
                    table_id: sys_tbl.id,
                    schema_version: 0,
                    tomb: false,
                },
                table_from_meta(Default::default(), Arc::clone(sys_tbl)).unwrap(),
            );
        }
        for ut in user_tables {
            data.add(
                TableItem {
                    db_name: CIStr::new("sbtest"),
                    db_id: USER_DB_ID,
                    table_name: ut.name.clone(),
                    table_id: ut.id,
                    schema_version: 0,
                    tomb: false,
                },
                table_from_meta(Default::default(), Arc::clone(ut)).unwrap(),
            );
        }

        let is = Arc::new(new_info_schema_v2(None, None, data));
        let info_cache = Arc::new(new_cache(None, 16));
        info_cache.insert(Arc::clone(&is), 1);

        Self {
            layout,
            meta,
            hist,
            buckets,
            top_n,
            fm,
            ext,
            locked,
            info_cache,
            is,
        }
    }
}

/// Helper writing real `rowcodec` + `tablecodec` KV pairs into a `Pairs` map for either layout.
struct KvStatsWriter<'a> {
    bundle: &'a StatsSchemaBundle,
    pairs: Pairs,
    next_rowid: i64,
}

impl<'a> KvStatsWriter<'a> {
    fn new(bundle: &'a StatsSchemaBundle) -> Self {
        Self {
            bundle,
            pairs: Pairs::new(),
            next_rowid: 1,
        }
    }

    fn alloc_rowid(&mut self) -> i64 {
        let id = self.next_rowid;
        self.next_rowid += 1;
        id
    }

    fn encode_key_bytes(datums: &[Datum]) -> Vec<u8> {
        let mut buf = Vec::new();
        encode_key(&utc(), &mut buf, datums).unwrap();
        buf
    }

    fn write_index_entry(
        &mut self,
        tbl_id: i64,
        idx_id: i64,
        unique: bool,
        idx_datums: &[Datum],
        handle: &Handle,
    ) {
        let enc_vals = Self::encode_key_bytes(idx_datums);
        if unique {
            let key = tc::encode_index_seek_key(tbl_id, idx_id, &enc_vals).0;
            let val = tc::encode_handle_in_unique_index_value(handle, false);
            self.pairs.insert(key, val);
        } else {
            let mut key_bytes = tc::encode_index_seek_key(tbl_id, idx_id, &enc_vals).0;
            let handle_datum = if handle.is_int() {
                Self::encode_key_bytes(&[new_int_datum(handle.int_value())])
            } else {
                handle.encoded().to_vec()
            };
            key_bytes.extend_from_slice(&handle_datum);
            self.pairs.insert(key_bytes, vec![0u8]);
        }
    }

    fn write_meta(&mut self, row: &StatsMetaRow) {
        let mut enc = Encoder::default();
        let handle = if self.bundle.layout == Layout::Clustered {
            Handle::Int(IntHandle(row.table_id))
        } else {
            Handle::Int(IntHandle(self.alloc_rowid()))
        };
        let mut col_ids = vec![1i64, 3, 4, 5];
        let mut datums = vec![
            new_uint_datum(row.version),
            new_int_datum(row.modify_count),
            new_uint_datum(row.count as u64),
            new_uint_datum(row.snapshot),
        ];
        if self.bundle.layout == Layout::NonClustered {
            col_ids.push(2);
            datums.push(new_int_datum(row.table_id));
        }
        if let Some(v) = row.last_stats_histograms_version {
            col_ids.push(6);
            datums.push(new_uint_datum(v));
        }
        let val = tc::encode_row(None, &datums, &col_ids, None, Some(&mut enc)).unwrap();
        let rec_key = tc::encode_row_key_with_handle(self.bundle.meta.id, &handle).0;
        self.pairs.insert(rec_key, val);

        // idx_ver(version) — present in BOTH layouts
        self.write_index_entry(
            self.bundle.meta.id,
            1,
            false,
            &[new_uint_datum(row.version)],
            &handle,
        );
        if self.bundle.layout == Layout::NonClustered {
            self.write_index_entry(
                self.bundle.meta.id,
                2,
                true,
                &[new_int_datum(row.table_id)],
                &handle,
            );
        }
    }

    fn write_hist(&mut self, row: &StatsHistogramRow) {
        let mut enc = Encoder::default();
        let pk_datums = [
            new_int_datum(row.table_id),
            new_int_datum(row.is_index),
            new_int_datum(row.hist_id),
        ];
        let handle = if self.bundle.layout == Layout::Clustered {
            Handle::Common(Arc::new(
                new_common_handle(Self::encode_key_bytes(&pk_datums)).unwrap(),
            ))
        } else {
            Handle::Int(IntHandle(self.alloc_rowid()))
        };
        let mut col_ids = vec![4i64, 5, 6, 7, 8, 9, 10, 11, 12];
        let mut datums = vec![
            new_int_datum(row.distinct_count),
            new_int_datum(row.null_count),
            new_int_datum(row.tot_col_size),
            new_int_datum(0),
            new_uint_datum(row.version),
            new_bytes_datum(row.cm_sketch.clone()),
            new_int_datum(row.stats_ver),
            new_int_datum(row.flag),
            new_float64_datum(row.correlation),
        ];
        if let Some(ref pos) = row.last_analyze_pos {
            col_ids.push(13);
            datums.push(new_bytes_datum(pos.clone()));
        }
        if self.bundle.layout == Layout::NonClustered {
            col_ids.extend_from_slice(&[1, 2, 3]);
            datums.extend_from_slice(&pk_datums);
        }
        let val = tc::encode_row(None, &datums, &col_ids, None, Some(&mut enc)).unwrap();
        let rec_key = tc::encode_row_key_with_handle(self.bundle.hist.id, &handle).0;
        self.pairs.insert(rec_key, val);

        if self.bundle.layout == Layout::NonClustered {
            self.write_index_entry(self.bundle.hist.id, 1, true, &pk_datums, &handle);
        }
    }

    fn write_bucket(&mut self, row: &StatsBucketRow) {
        let mut enc = Encoder::default();
        let pk_datums = [
            new_int_datum(row.table_id),
            new_int_datum(row.is_index),
            new_int_datum(row.hist_id),
            new_int_datum(row.bucket_id),
        ];
        let handle = if self.bundle.layout == Layout::Clustered {
            Handle::Common(Arc::new(
                new_common_handle(Self::encode_key_bytes(&pk_datums)).unwrap(),
            ))
        } else {
            Handle::Int(IntHandle(self.alloc_rowid()))
        };
        let mut col_ids = vec![5i64, 6, 7, 8, 9];
        let mut datums = vec![
            new_int_datum(row.count),
            new_int_datum(row.repeats),
            new_bytes_datum(row.upper_bound.clone()),
            match &row.lower_bound {
                Some(b) => new_bytes_datum(b.clone()),
                None => Datum::default(),
            },
            new_int_datum(row.ndv),
        ];
        if self.bundle.layout == Layout::NonClustered {
            col_ids.extend_from_slice(&[1, 2, 3, 4]);
            datums.extend_from_slice(&pk_datums);
        }
        let val = tc::encode_row(None, &datums, &col_ids, None, Some(&mut enc)).unwrap();
        let rec_key = tc::encode_row_key_with_handle(self.bundle.buckets.id, &handle).0;
        self.pairs.insert(rec_key, val);

        if self.bundle.layout == Layout::NonClustered {
            self.write_index_entry(self.bundle.buckets.id, 1, true, &pk_datums, &handle);
        }
    }

    fn write_top_n(&mut self, row: &StatsTopNRow) {
        let mut enc = Encoder::default();
        let handle = Handle::Int(IntHandle(self.alloc_rowid()));
        let col_ids = vec![1i64, 2, 3, 4, 5];
        let datums = vec![
            new_int_datum(row.table_id),
            new_int_datum(row.is_index),
            new_int_datum(row.hist_id),
            new_bytes_datum(row.value.clone()),
            new_uint_datum(row.count),
        ];
        let val = tc::encode_row(None, &datums, &col_ids, None, Some(&mut enc)).unwrap();
        let rec_key = tc::encode_row_key_with_handle(self.bundle.top_n.id, &handle).0;
        self.pairs.insert(rec_key, val);

        self.write_index_entry(
            self.bundle.top_n.id,
            1,
            false,
            &[
                new_int_datum(row.table_id),
                new_int_datum(row.is_index),
                new_int_datum(row.hist_id),
            ],
            &handle,
        );
    }

    fn write_fm_sketch(&mut self, row: &StatsFMSketchRow) {
        let mut enc = Encoder::default();
        let pk_datums = [
            new_int_datum(row.table_id),
            new_int_datum(row.is_index),
            new_int_datum(row.hist_id),
        ];
        let handle = if self.bundle.layout == Layout::Clustered {
            Handle::Common(Arc::new(
                new_common_handle(Self::encode_key_bytes(&pk_datums)).unwrap(),
            ))
        } else {
            Handle::Int(IntHandle(self.alloc_rowid()))
        };
        let mut col_ids = vec![4i64];
        let mut datums = vec![new_bytes_datum(row.value.clone())];
        if self.bundle.layout == Layout::NonClustered {
            col_ids.extend_from_slice(&[1, 2, 3]);
            datums.extend_from_slice(&pk_datums);
        }
        let val = tc::encode_row(None, &datums, &col_ids, None, Some(&mut enc)).unwrap();
        let rec_key = tc::encode_row_key_with_handle(self.bundle.fm.id, &handle).0;
        self.pairs.insert(rec_key, val);

        if self.bundle.layout == Layout::NonClustered {
            self.write_index_entry(self.bundle.fm.id, 1, true, &pk_datums, &handle);
        }
    }

    fn write_extended(&mut self, table_id: i64, row: &StatsExtendedRow) {
        let mut enc = Encoder::default();
        let pk_datums = [new_string_datum(row.name.clone()), new_int_datum(table_id)];
        let handle = if self.bundle.layout == Layout::Clustered {
            Handle::Common(Arc::new(
                new_common_handle(Self::encode_key_bytes(&pk_datums)).unwrap(),
            ))
        } else {
            Handle::Int(IntHandle(self.alloc_rowid()))
        };
        // In TiDB with new collation enabled, VARCHAR PK columns (`need_restored_data == true`)
        // are always stored in the row value even on clustered common-handle tables.
        let mut col_ids = vec![1i64, 2, 4, 5, 6, 7];
        let mut datums = vec![
            new_string_datum(row.name.clone()),
            new_int_datum(i64::from(row.tp)),
            new_string_datum(row.column_ids.clone()),
            new_bytes_datum(row.stats.as_bytes().to_vec()),
            new_uint_datum(row.version),
            new_int_datum(i64::from(row.status)),
        ];
        if self.bundle.layout == Layout::NonClustered {
            col_ids.push(3);
            datums.push(new_int_datum(table_id));
        }
        let val = tc::encode_row(None, &datums, &col_ids, None, Some(&mut enc)).unwrap();
        let rec_key = tc::encode_row_key_with_handle(self.bundle.ext.id, &handle).0;
        self.pairs.insert(rec_key, val);

        // idx_1(table_id, status, version) — present in BOTH layouts
        self.write_index_entry(
            self.bundle.ext.id,
            2,
            false,
            &[
                new_int_datum(table_id),
                new_int_datum(i64::from(row.status)),
                new_uint_datum(row.version),
            ],
            &handle,
        );
    }

    fn finish(self) -> Pairs {
        self.pairs
    }
}

fn sample_fm_sketch_bytes() -> Vec<u8> {
    let mut pb = tipb::FmSketch::new();
    pb.set_mask(0x0f);
    pb.set_hashset(vec![11, 22, 33]);
    pb.write_to_bytes().unwrap()
}

fn sample_cm_sketch_bytes() -> Vec<u8> {
    let mut row = tipb::CmSketchRow::new();
    row.set_counters(vec![1, 2, 3, 4]);
    let mut pb = tipb::CmSketch::new();
    pb.set_rows(protobuf::RepeatedField::from_vec(vec![row]));
    pb.set_default_value(7);
    pb.write_to_bytes().unwrap()
}

fn populate_sample_dataset_into(
    w: &mut KvStatsWriter<'_>,
    table_id: i64,
    ver: u64,
    row_count: i64,
    modify_count: i64,
) {
    w.write_meta(&StatsMetaRow {
        version: ver,
        table_id,
        modify_count,
        count: row_count,
        snapshot: ver,
        last_stats_histograms_version: Some(ver),
    });
    // Column 1 (id INT PK) — stats_ver 2
    w.write_hist(&StatsHistogramRow {
        table_id,
        is_index: 0,
        hist_id: 1,
        distinct_count: row_count,
        version: ver,
        null_count: 0,
        cm_sketch: Vec::new(),
        tot_col_size: row_count * 8,
        stats_ver: 2,
        correlation: 0.99,
        flag: 1,
        last_analyze_pos: Some(b"pos_c1".to_vec()),
    });
    // Column 2 (k INT) — stats_ver 2
    w.write_hist(&StatsHistogramRow {
        table_id,
        is_index: 0,
        hist_id: 2,
        distinct_count: 500,
        version: ver,
        null_count: 5,
        cm_sketch: Vec::new(),
        tot_col_size: row_count * 8,
        stats_ver: 2,
        correlation: 0.25,
        flag: 1,
        last_analyze_pos: None,
    });
    // Column 4 (unanalyzed) — stats_ver 0, ndv 0, null 0
    w.write_hist(&StatsHistogramRow {
        table_id,
        is_index: 0,
        hist_id: 4,
        distinct_count: 0,
        version: ver,
        null_count: 0,
        cm_sketch: Vec::new(),
        tot_col_size: 0,
        stats_ver: 0,
        correlation: 0.0,
        flag: 0,
        last_analyze_pos: None,
    });
    // Index 1 (k_1) — stats_ver 2 with buckets, TopN, FMSketch
    w.write_hist(&StatsHistogramRow {
        table_id,
        is_index: 1,
        hist_id: 1,
        distinct_count: 500,
        version: ver,
        null_count: 0,
        cm_sketch: sample_cm_sketch_bytes(),
        tot_col_size: 0,
        stats_ver: 2,
        correlation: 0.0,
        flag: 1,
        last_analyze_pos: Some(b"pos_idx1".to_vec()),
    });

    // Column 2 buckets (stored as stringified int blobs)
    w.write_bucket(&StatsBucketRow {
        table_id,
        is_index: 0,
        hist_id: 2,
        bucket_id: 0,
        count: 500,
        repeats: 10,
        lower_bound: Some(b"1".to_vec()),
        upper_bound: b"100".to_vec(),
        ndv: 50,
    });
    w.write_bucket(&StatsBucketRow {
        table_id,
        is_index: 0,
        hist_id: 2,
        bucket_id: 1,
        count: 500,
        repeats: 5,
        lower_bound: Some(b"101".to_vec()),
        upper_bound: b"200".to_vec(),
        ndv: 50,
    });

    // Index 1 buckets
    w.write_bucket(&StatsBucketRow {
        table_id,
        is_index: 1,
        hist_id: 1,
        bucket_id: 0,
        count: 400,
        repeats: 4,
        lower_bound: Some(vec![0x01, 0x00, 0x00, 0x01]),
        upper_bound: vec![0x01, 0x00, 0x01, 0x00],
        ndv: 100,
    });
    w.write_bucket(&StatsBucketRow {
        table_id,
        is_index: 1,
        hist_id: 1,
        bucket_id: 1,
        count: 900,
        repeats: 8,
        lower_bound: Some(vec![0x01, 0x00, 0x01, 0x01]),
        upper_bound: vec![0x01, 0x00, 0x02, 0x00],
        ndv: 120,
    });

    // TopN for column 2 and index 1
    w.write_top_n(&StatsTopNRow {
        table_id,
        is_index: 0,
        hist_id: 2,
        value: vec![0x03, 0x80, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x2a],
        count: 77,
    });
    w.write_top_n(&StatsTopNRow {
        table_id,
        is_index: 1,
        hist_id: 1,
        value: vec![0x01, 0x00, 0x00, 0x05],
        count: 150,
    });
    w.write_top_n(&StatsTopNRow {
        table_id,
        is_index: 1,
        hist_id: 1,
        value: vec![0x01, 0x00, 0x00, 0x02],
        count: 250,
    });

    // FMSketch for index 1 and column 2
    let fm_bytes = sample_fm_sketch_bytes();
    w.write_fm_sketch(&StatsFMSketchRow {
        table_id,
        is_index: 1,
        hist_id: 1,
        value: fm_bytes.clone(),
    });
    w.write_fm_sketch(&StatsFMSketchRow {
        table_id,
        is_index: 0,
        hist_id: 2,
        value: fm_bytes,
    });

    // Extended stats
    w.write_extended(
        table_id,
        &StatsExtendedRow {
            name: "corr_id_k".to_owned(),
            status: 1, // ExtendedStatsAnalyzed
            tp: 2,     // Correlation
            column_ids: "[1,2]".to_owned(),
            stats: "0.875".to_owned(),
            version: ver,
        },
    );
}

fn populate_sample_dataset(
    bundle: &StatsSchemaBundle,
    table_id: i64,
    ver: u64,
    row_count: i64,
    modify_count: i64,
) -> Pairs {
    let mut w = KvStatsWriter::new(bundle);
    populate_sample_dataset_into(&mut w, table_id, ver, row_count, modify_count);
    w.finish()
}

fn assert_tables_equivalent(a: &Table, b: &Table) {
    assert_eq!(a.physical_id, b.physical_id);
    assert_eq!(a.version, b.version);
    assert_eq!(a.realtime_count, b.realtime_count);
    assert_eq!(a.modify_count, b.modify_count);
    assert_eq!(a.last_analyze_version, b.last_analyze_version);
    assert_eq!(a.last_stats_hist_version, b.last_stats_hist_version);
    assert_eq!(a.stats_ver, b.stats_ver);
    assert_eq!(a.pseudo, b.pseudo);
    assert_eq!(a.col_and_idx_existence_map, b.col_and_idx_existence_map);
    assert_eq!(a.col_num(), b.col_num());
    assert_eq!(a.idx_num(), b.idx_num());

    for col_a in a.stable_order_col_slice() {
        let col_b = b.get_col(col_a.histogram.id).expect("matching col");
        assert_eq!(col_a.histogram.ndv, col_b.histogram.ndv);
        assert_eq!(col_a.histogram.null_count, col_b.histogram.null_count);
        assert_eq!(col_a.histogram.tot_col_size, col_b.histogram.tot_col_size);
        assert_eq!(col_a.histogram.correlation, col_b.histogram.correlation);
        assert_eq!(col_a.histogram.len(), col_b.histogram.len());
        assert_eq!(col_a.stats_ver, col_b.stats_ver);
        assert_eq!(col_a.stats_loaded_status, col_b.stats_loaded_status);
    }
    for idx_a in a.stable_order_idx_slice() {
        let idx_b = b.get_idx(idx_a.histogram.id).expect("matching idx");
        assert_eq!(idx_a.histogram.ndv, idx_b.histogram.ndv);
        assert_eq!(idx_a.histogram.len(), idx_b.histogram.len());
        assert_eq!(idx_a.histogram.buckets, idx_b.histogram.buckets);
        assert_eq!(idx_a.histogram.scalars, idx_b.histogram.scalars);
        assert_eq!(idx_a.stats_ver, idx_b.stats_ver);
        assert_eq!(idx_a.stats_loaded_status, idx_b.stats_loaded_status);
        assert_eq!(
            idx_a.top_n.as_ref().map(|t| t.top_n()),
            idx_b.top_n.as_ref().map(|t| t.top_n())
        );
        assert_eq!(
            idx_a.fm_sketch.as_ref().map(|f| f.ndv()),
            idx_b.fm_sketch.as_ref().map(|f| f.ndv())
        );
    }
}

// ---------------------------------------------------------------------------------------------
// Test 1: Clustered vs Non-Clustered dual-layout equivalence (InitStatsLite + InitStats)

#[tokio::test]
async fn clustered_and_non_clustered_layouts_produce_identical_table_stats() {
    let _guard = STATS_KV_TEST_LOCK.lock().await;
    reset_max_tid_record_for_test();

    let user_tbl = build_user_table_info(1000, "sbtest1");
    let mut results_lite = Vec::new();
    let mut results_full = Vec::new();

    for layout in [Layout::Clustered, Layout::NonClustered] {
        let bundle = StatsSchemaBundle::new(layout, &[Arc::clone(&user_tbl)]);
        let store = MockMvccStore::new(500);
        store.put_snapshot(500, populate_sample_dataset(&bundle, 1000, 500, 10_000, 42));

        let reader: Arc<dyn tidb_statistics::handle::storage_read::StatsStorageReader> =
            Arc::new(DomainStatsStorageReader::new(
                Arc::new(SharedMockStore(Arc::clone(&store))),
                Arc::clone(&bundle.info_cache),
                MetaReadPolicy::default(),
            ));
        let handle = new_handle(Duration::from_secs(3), reader, None).unwrap();

        // Lite init
        handle.init_stats_lite().await.expect("InitStatsLite");
        let lite_tbl = handle
            .get_non_pseudo_physical_table_stats(1000)
            .expect("table 1000 loaded in lite mode");
        assert_eq!(lite_tbl.realtime_count, 10_000);
        assert_eq!(lite_tbl.modify_count, 42);
        let ex = lite_tbl.col_and_idx_existence_map.as_ref().unwrap();
        assert!(ex.has_analyzed(1, false));
        assert!(ex.has_analyzed(2, false));
        assert!(!ex.has_analyzed(4, false));
        assert!(ex.has_analyzed(1, true));
        results_lite.push(lite_tbl);

        // Full init (with FMSketch enabled)
        let prev_fm = config::get_global_config()
            .performance
            .enable_load_fm_sketch;
        config::update_global(|c| c.performance.enable_load_fm_sketch = true);
        let init_res = handle.init_stats(&bundle.is).await;
        config::update_global(|c| c.performance.enable_load_fm_sketch = prev_fm);
        init_res.expect("InitStats");

        let full_tbl = handle
            .get_non_pseudo_physical_table_stats(1000)
            .expect("table 1000 loaded in full mode");
        let idx1 = full_tbl.get_idx(1).expect("index 1 loaded");
        assert_eq!(idx1.histogram.len(), 2);
        assert!(idx1.is_full_load());
        assert_eq!(idx1.top_n.as_ref().unwrap().top_n().len(), 2);
        // TopN sorted ascending by encoded value bytes.
        assert_eq!(
            idx1.top_n.as_ref().unwrap().top_n()[0].encoded,
            vec![0x01, 0x00, 0x00, 0x02]
        );
        assert_eq!(idx1.fm_sketch.as_ref().unwrap().ndv(), 48);
        results_full.push(full_tbl);
        handle.close();
    }

    assert_tables_equivalent(&results_lite[0], &results_lite[1]);
    assert_tables_equivalent(&results_full[0], &results_full[1]);
}

// ---------------------------------------------------------------------------------------------
// Test 2: Single Snapshot TS per Load across all 6 tables + concurrent paging tasks

#[tokio::test]
async fn single_snapshot_ts_consistency_across_all_six_tables() {
    let _guard = STATS_KV_TEST_LOCK.lock().await;
    reset_max_tid_record_for_test();

    // Two tables spanning two paging windows (tid 100 and tid 700 > INIT_STATS_STEP=500).
    let t1 = build_user_table_info(100, "sbtest_a");
    let t2 = build_user_table_info(700, "sbtest_b");
    let bundle = StatsSchemaBundle::new(Layout::Clustered, &[Arc::clone(&t1), Arc::clone(&t2)]);

    let store = MockMvccStore::new(100);
    // Snapshot TS=100: consistent v1 dataset (count=1000, ver=100)
    let mut w1 = KvStatsWriter::new(&bundle);
    populate_sample_dataset_into(&mut w1, 100, 100, 1000, 10);
    populate_sample_dataset_into(&mut w1, 700, 100, 2000, 20);
    store.put_snapshot(100, w1.finish());

    // Snapshot TS=200: conflicting newer v2 dataset (count=99999, ver=200)
    let mut w2 = KvStatsWriter::new(&bundle);
    populate_sample_dataset_into(&mut w2, 100, 200, 99_999, 999);
    populate_sample_dataset_into(&mut w2, 700, 200, 88_888, 888);
    store.put_snapshot(200, w2.finish());

    let reader = Arc::new(DomainStatsStorageReader::new(
        Arc::new(SharedMockStore(Arc::clone(&store))),
        Arc::clone(&bundle.info_cache),
        MetaReadPolicy::default(),
    ));
    let handle = new_handle(Duration::ZERO, reader, None).unwrap();

    // 1. InitStatsLite: advance store latest_ts to 200 right after first current_version(100).
    store.reset_metrics();
    store.set_latest_ts(100);
    store.advance_after_first_tso.store(200, Ordering::SeqCst);
    handle.init_stats_lite().await.expect("InitStatsLite");

    assert_eq!(store.current_version_calls.load(Ordering::SeqCst), 1);
    assert_eq!(*store.get_snapshot_calls.lock(), vec![100]);
    assert!(store.scans.lock().iter().all(|s| s.snap_ts == 100));
    assert_eq!(
        handle
            .get_non_pseudo_physical_table_stats(100)
            .unwrap()
            .version,
        100
    );

    // 2. InitStats (concurrent multi-page): advance store latest_ts to 200 right after TSO=100.
    store.reset_metrics();
    store.set_latest_ts(100);
    store.advance_after_first_tso.store(200, Ordering::SeqCst);
    let prev_conc = config::get_global_config()
        .performance
        .concurrently_init_stats;
    let prev_fm = config::get_global_config()
        .performance
        .enable_load_fm_sketch;
    config::update_global(|c| {
        c.performance.concurrently_init_stats = true;
        c.performance.enable_load_fm_sketch = true;
    });
    let init_res = handle.init_stats(&bundle.is).await;
    config::update_global(|c| {
        c.performance.concurrently_init_stats = prev_conc;
        c.performance.enable_load_fm_sketch = prev_fm;
    });
    init_res.expect("InitStats concurrent");

    // Exactly ONE TSO & Snapshot across ALL 6 tables and ALL concurrent pages!
    assert_eq!(store.current_version_calls.load(Ordering::SeqCst), 1);
    assert_eq!(*store.get_snapshot_calls.lock(), vec![100]);
    assert!(store.scans.lock().iter().all(|s| s.snap_ts == 100));
    assert!(store.gets.lock().iter().all(|(ts, _)| *ts == 100));
    assert_eq!(
        handle
            .get_non_pseudo_physical_table_stats(100)
            .unwrap()
            .realtime_count,
        1000
    );
    assert_eq!(
        handle
            .get_non_pseudo_physical_table_stats(700)
            .unwrap()
            .realtime_count,
        2000
    );

    // 3. StatsCacheImpl::update at TSO=200 while store jumps to 300 mid-update.
    let mut w3 = KvStatsWriter::new(&bundle);
    populate_sample_dataset_into(&mut w3, 100, 300, 777_777, 777);
    populate_sample_dataset_into(&mut w3, 700, 300, 666_666, 666);
    store.put_snapshot(300, w3.finish());
    store.reset_metrics();
    store.set_latest_ts(200);
    store.advance_after_first_tso.store(300, Ordering::SeqCst);
    handle
        .stats_cache()
        .update(&bundle.is, &[])
        .await
        .expect("StatsCacheImpl::update");

    assert_eq!(store.current_version_calls.load(Ordering::SeqCst), 1);
    assert_eq!(*store.get_snapshot_calls.lock(), vec![200]);
    assert!(store.scans.lock().iter().all(|s| s.snap_ts == 200));
    assert!(store.gets.lock().iter().all(|(ts, _)| *ts == 200));
    let t100 = handle.get_non_pseudo_physical_table_stats(100).unwrap();
    assert_eq!(t100.version, 200);
    assert_eq!(t100.realtime_count, 99_999);
    // Extended stats also loaded from the SAME TSO=200 snapshot.
    assert_eq!(
        t100.extended_stats.as_ref().unwrap().last_update_version,
        200
    );

    // 4. LoadNeededHistograms at TSO=200 while store jumps to 300 mid-load.
    AsyncLoadHistogramNeededItems.clear();
    store.reset_metrics();
    store.set_latest_ts(200);
    store.advance_after_first_tso.store(300, Ordering::SeqCst);
    // Re-init lite at 200 so column 2 is marked analyzed-but-unloaded.
    handle.init_stats_lite().await.unwrap();
    store.reset_metrics();
    store.set_latest_ts(200);
    store.advance_after_first_tso.store(300, Ordering::SeqCst);
    AsyncLoadHistogramNeededItems.insert(
        TableItemID {
            table_id: 100,
            id: 2,
            is_index: false,
            is_sync_load_failed: false,
        },
        true,
    );
    handle
        .stats_reader()
        .load_needed_histograms(&bundle.is)
        .await
        .expect("LoadNeededHistograms");
    assert_eq!(store.current_version_calls.load(Ordering::SeqCst), 1);
    assert_eq!(*store.get_snapshot_calls.lock(), vec![200]);
    assert!(store.scans.lock().iter().all(|s| s.snap_ts == 200));
    assert!(store.gets.lock().iter().all(|(ts, _)| *ts == 200));
    handle.close();
}

// ---------------------------------------------------------------------------------------------
// Test 3: Incremental Update uses idx_ver range scan (NEVER full table scan) + ShallowCopy fast path

#[tokio::test]
async fn incremental_update_uses_idx_ver_range_scan_never_full_table_scan() {
    let _guard = STATS_KV_TEST_LOCK.lock().await;
    reset_max_tid_record_for_test();

    let t1 = build_user_table_info(10, "t1");
    let t2 = build_user_table_info(20, "t2");
    let t3 = build_user_table_info(30, "t3");

    for layout in [Layout::Clustered, Layout::NonClustered] {
        let bundle =
            StatsSchemaBundle::new(layout, &[Arc::clone(&t1), Arc::clone(&t2), Arc::clone(&t3)]);
        let store = MockMvccStore::new(50);

        // Initial snapshot at TS=50: t1(ver=10), t2(ver=20), t3(ver=50).
        let mut w1 = KvStatsWriter::new(&bundle);
        populate_sample_dataset_into(&mut w1, 10, 10, 100, 1);
        populate_sample_dataset_into(&mut w1, 20, 20, 200, 2);
        populate_sample_dataset_into(&mut w1, 30, 50, 300, 3);
        store.put_snapshot(50, w1.finish());

        let reader: Arc<dyn tidb_statistics::handle::storage_read::StatsStorageReader> =
            Arc::new(DomainStatsStorageReader::new(
                Arc::new(SharedMockStore(Arc::clone(&store))),
                Arc::clone(&bundle.info_cache),
                MetaReadPolicy::default(),
            ));
        // Lease=0 so GetNextCheckVersionWithOffset == MaxTableStatsVersion exactly.
        let handle = new_handle(Duration::ZERO, Arc::clone(&reader), None).unwrap();

        // First Update loads all 3 tables (last_version = 0).
        store.reset_metrics();
        handle
            .stats_cache()
            .update(&bundle.is, &[])
            .await
            .expect("first Update");
        assert_eq!(handle.stats_cache().max_table_stats_version(), 50);

        // Verify ZERO full-table scans of mysql.stats_meta record prefix!
        let meta_rec_prefix = tc::gen_table_record_prefix(STATS_META_TID).0;
        let idx_ver_prefix = tc::encode_table_index_prefix(STATS_META_TID, 1).0;
        {
            let scans = store.scans.lock();
            assert!(
                !scans.iter().any(|s| s.start.starts_with(&meta_rec_prefix)),
                "layout={layout:?}: Update MUST NOT scan mysql.stats_meta record prefix!"
            );
            assert!(
                scans.iter().any(|s| s.start.starts_with(&idx_ver_prefix)),
                "layout={layout:?}: Update MUST scan mysql.stats_meta idx_ver!"
            );
        }

        // Now write TS=80 where ONLY t2 updates its count/modify_count (same last_stats_histograms_version=20)
        // and t3 gets a new histogram version=80.
        let snap_t2_before = handle.get_non_pseudo_physical_table_stats(20).unwrap();
        let mut w = KvStatsWriter::new(&bundle);
        // Keep t1 at ver=10
        w.write_meta(&StatsMetaRow {
            version: 10,
            table_id: 10,
            modify_count: 1,
            count: 100,
            snapshot: 10,
            last_stats_histograms_version: Some(10),
        });
        // t2: version=70, count=250, modify_count=52, SAME last_stats_histograms_version=20 (triggers ShallowCopy!)
        w.write_meta(&StatsMetaRow {
            version: 70,
            table_id: 20,
            modify_count: 52,
            count: 250,
            snapshot: 20,
            last_stats_histograms_version: Some(20),
        });
        populate_sample_dataset_into(&mut w, 30, 80, 999, 99);
        store.put_snapshot(80, w.finish());
        store.set_latest_ts(80);
        store.reset_metrics();

        handle
            .stats_cache()
            .update(&bundle.is, &[])
            .await
            .expect("second incremental Update");

        // Assert again: ZERO scans of mysql.stats_meta record prefix, strict idx_ver range > 50!
        {
            let scans = store.scans.lock();
            assert!(
                !scans.iter().any(|s| s.start.starts_with(&meta_rec_prefix)),
                "layout={layout:?}: incremental Update MUST NOT full-scan mysql.stats_meta!"
            );
            let idx_ver_scan = scans
                .iter()
                .find(|s| s.start.starts_with(&idx_ver_prefix))
                .expect("idx_ver scan must occur");
            let idx_ver_end = tc::encode_table_index_prefix(STATS_META_TID, 1)
                .prefix_next()
                .0;
            // Verify start key is strictly past encoded(50) and bounded by idx_ver prefix_next!
            let mut enc_50 = Vec::new();
            encode_key(&utc(), &mut enc_50, &[new_uint_datum(50)]).unwrap();
            let key_50 = tc::encode_index_seek_key(STATS_META_TID, 1, &enc_50).0;
            assert!(idx_ver_scan.start > key_50);
            assert_eq!(idx_ver_scan.end, idx_ver_end);
        }

        // t2 used ShallowCopy: updated count/version, untouched old Arc<Table> snapshot!
        let snap_t2_after = handle.get_non_pseudo_physical_table_stats(20).unwrap();
        assert!(!Arc::ptr_eq(&snap_t2_before, &snap_t2_after));
        assert_eq!(snap_t2_before.realtime_count, 200);
        assert_eq!(snap_t2_before.version, 20);
        assert_eq!(snap_t2_after.realtime_count, 250);
        assert_eq!(snap_t2_after.modify_count, 52);
        assert_eq!(snap_t2_after.version, 70);

        // t3 fully reloaded to version 80.
        let snap_t3_after = handle.get_non_pseudo_physical_table_stats(30).unwrap();
        assert_eq!(snap_t3_after.version, 80);
        assert_eq!(snap_t3_after.realtime_count, 999);
        assert_eq!(handle.stats_cache().max_table_stats_version(), 80);

        // Direct read_stats_meta_since must handle unsorted table_ids slices safely.
        let direct_snap = reader.open_snapshot(None).await.expect("open_snapshot");
        let unsorted_rows = direct_snap
            .read_stats_meta_since(0, Some(&[30, 10]))
            .await
            .expect("read_stats_meta_since unsorted");
        let got_ids: Vec<i64> = unsorted_rows.iter().map(|r| r.table_id).collect();
        assert_eq!(got_ids, vec![10, 30]);
        handle.close();
    }
}

// ---------------------------------------------------------------------------------------------
// Test 4: LoadNeededHistograms (column full/meta/unanalyzed + index) & ReloadExtendedStatistics

#[tokio::test]
async fn load_needed_histograms_and_reload_extended_statistics() {
    let _guard = STATS_KV_TEST_LOCK.lock().await;
    reset_max_tid_record_for_test();
    AsyncLoadHistogramNeededItems.clear();

    let user_tbl = build_user_table_info(400, "sbtest1");
    let bundle = StatsSchemaBundle::new(Layout::Clustered, &[Arc::clone(&user_tbl)]);
    let store = MockMvccStore::new(100);
    store.put_snapshot(100, populate_sample_dataset(&bundle, 400, 100, 5000, 12));

    let reader = Arc::new(DomainStatsStorageReader::new(
        Arc::new(SharedMockStore(Arc::clone(&store))),
        Arc::clone(&bundle.info_cache),
        MetaReadPolicy::default(),
    ));
    let handle = new_handle(Duration::from_secs(3), reader, None).unwrap();

    handle.init_stats_lite().await.expect("InitStatsLite");
    let snap_before = handle.get_non_pseudo_physical_table_stats(400).unwrap();
    assert!(snap_before.get_col(2).is_none());
    assert!(snap_before.get_idx(1).is_none());

    // Queue analyzed column 2 (full_load=true), unanalyzed column 4, and index 1.
    AsyncLoadHistogramNeededItems.insert(
        TableItemID {
            table_id: 400,
            id: 2,
            is_index: false,
            is_sync_load_failed: false,
        },
        true,
    );
    AsyncLoadHistogramNeededItems.insert(
        TableItemID {
            table_id: 400,
            id: 4,
            is_index: false,
            is_sync_load_failed: false,
        },
        true,
    );
    AsyncLoadHistogramNeededItems.insert(
        TableItemID {
            table_id: 400,
            id: 1,
            is_index: true,
            is_sync_load_failed: false,
        },
        true,
    );

    let prev_fm = config::get_global_config()
        .performance
        .enable_load_fm_sketch;
    config::update_global(|c| c.performance.enable_load_fm_sketch = true);
    let res = handle
        .stats_reader()
        .load_needed_histograms(&bundle.is)
        .await;
    config::update_global(|c| c.performance.enable_load_fm_sketch = prev_fm);
    res.expect("LoadNeededHistograms");

    // Queue drained completely.
    assert_eq!(AsyncLoadHistogramNeededItems.length(), 0);

    // Old Arc<Table> snapshot untouched (N13).
    assert!(snap_before.get_col(2).is_none());
    assert!(snap_before.get_idx(1).is_none());

    // New snapshot has full column 2 (2 int buckets + TopN + FMSketch), empty placeholder for
    // unanalyzed column 4, and full index 1.
    let snap_after = handle.get_non_pseudo_physical_table_stats(400).unwrap();
    let col2 = snap_after.get_col(2).expect("col 2 loaded");
    assert!(col2.is_full_load());
    assert_eq!(col2.histogram.len(), 2);
    assert_eq!(col2.histogram.get_lower(0).get_int64(), 1);
    assert_eq!(col2.histogram.get_upper(1).get_int64(), 200);
    assert_eq!(col2.top_n.as_ref().unwrap().top_n().len(), 1);
    assert_eq!(col2.fm_sketch.as_ref().unwrap().ndv(), 48);

    let col4 = snap_after
        .get_col(4)
        .expect("unanalyzed placeholder inserted");
    assert_eq!(col4.histogram.len(), 0);
    assert!(!col4.is_stats_initialized());

    let idx1 = snap_after.get_idx(1).expect("idx 1 loaded");
    assert!(idx1.is_full_load());
    assert_eq!(idx1.histogram.len(), 2);
    assert_eq!(idx1.top_n.as_ref().unwrap().top_n().len(), 2);

    // ReloadExtendedStatistics populates correlation extended stat.
    handle
        .stats_reader()
        .reload_extended_statistics()
        .await
        .expect("ReloadExtendedStatistics");
    let snap_ext = handle.get_non_pseudo_physical_table_stats(400).unwrap();
    let ext = snap_ext
        .extended_stats
        .as_ref()
        .expect("extended_stats loaded");
    let item = ext.stats.get("corr_id_k").expect("corr_id_k present");
    assert_eq!(item.col_ids, vec![1, 2]);
    assert!((item.scalar_vals - 0.875).abs() < 1e-12);
    handle.close();
}

// ---------------------------------------------------------------------------------------------
// Test 5: Bounded Concurrency on 2-thread ControlRuntime (no starvation of health probes)

#[test]
fn init_stats_bounded_concurrency_on_two_thread_control_runtime() {
    let ctrl = ControlRuntime::new().expect("ControlRuntime::new");
    assert_eq!(ctrl.worker_threads(), 2);

    ctrl.block_on(async {
        let _guard = STATS_KV_TEST_LOCK.lock().await;
        reset_max_tid_record_for_test();

        // 1,200 tables (IDs 1001..=2200, non-overlapping with mysql.stats_* IDs 101..106)
        // spanning 3+ paging windows (INIT_STATS_STEP = 500).
        let base_tid = 1_001i64;
        let num_tables = 1_200i64;
        let user_tables: Vec<Arc<TableInfo>> = (base_tid..base_tid + num_tables)
            .map(|id| build_user_table_info(id, &format!("t_{id}")))
            .collect();
        let bundle = StatsSchemaBundle::new(Layout::Clustered, &user_tables);

        let mut w = KvStatsWriter::new(&bundle);
        for id in base_tid..base_tid + num_tables {
            w.write_meta(&StatsMetaRow {
                version: 100,
                table_id: id,
                modify_count: 1,
                count: 100,
                snapshot: 100,
                last_stats_histograms_version: Some(100),
            });
            w.write_hist(&StatsHistogramRow {
                table_id: id,
                is_index: 1,
                hist_id: 1,
                distinct_count: 50,
                version: 100,
                null_count: 0,
                cm_sketch: Vec::new(),
                tot_col_size: 0,
                stats_ver: 2,
                correlation: 0.0,
                flag: 1,
                last_analyze_pos: None,
            });
            w.write_bucket(&StatsBucketRow {
                table_id: id,
                is_index: 1,
                hist_id: 1,
                bucket_id: 0,
                count: 100,
                repeats: 2,
                lower_bound: Some(vec![0x01, 0x01]),
                upper_bound: vec![0x01, 0x10],
                ndv: 50,
            });
        }
        let store = MockMvccStore::new(100);
        store.put_snapshot(100, w.finish());
        // Add a small scan delay so concurrent paging tasks overlap in flight.
        store.scan_delay_ms.store(15, Ordering::Relaxed);

        let reader: Arc<dyn tidb_statistics::handle::storage_read::StatsStorageReader> =
            Arc::new(DomainStatsStorageReader::new(
                Arc::new(SharedMockStore(Arc::clone(&store))),
                Arc::clone(&bundle.info_cache),
                MetaReadPolicy::default(),
            ));
        let handle = new_handle(Duration::from_secs(3), reader, None).unwrap();
        handle.set_init_stats_max_concurrency(2);

        let stop_probe = Arc::new(AtomicBool::new(false));
        let probe_ticks = Arc::new(AtomicUsize::new(0));
        let max_probe_gap_ms = Arc::new(AtomicU64::new(0));

        let probe_handle = tokio::spawn({
            let stop = Arc::clone(&stop_probe);
            let ticks = Arc::clone(&probe_ticks);
            let max_gap = Arc::clone(&max_probe_gap_ms);
            async move {
                let mut last = Instant::now();
                while !stop.load(Ordering::Relaxed) {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                    let gap = last.elapsed().as_millis() as u64;
                    max_gap.fetch_max(gap, Ordering::Relaxed);
                    last = Instant::now();
                    ticks.fetch_add(1, Ordering::Relaxed);
                }
            }
        });

        let prev_conc = config::get_global_config()
            .performance
            .concurrently_init_stats;
        config::update_global(|c| c.performance.concurrently_init_stats = true);
        let init_res = handle.init_stats(&bundle.is).await;
        config::update_global(|c| c.performance.concurrently_init_stats = prev_conc);
        init_res.expect("InitStats on 2-thread ControlRuntime");

        stop_probe.store(true, Ordering::Relaxed);
        probe_handle.await.expect("probe task joined");

        // Bounded concurrency honored!
        let max_in_flight = store.max_in_flight_scans.load(Ordering::SeqCst);
        assert!(
            max_in_flight <= 2,
            "expected max_in_flight_scans <= 2, got {max_in_flight}"
        );
        // Single snapshot TS across all 3 pages!
        assert_eq!(store.current_version_calls.load(Ordering::SeqCst), 1);
        assert_eq!(*store.get_snapshot_calls.lock(), vec![100]);
        // All 1,200 tables loaded!
        assert_eq!(handle.stats_cache().len(), num_tables as usize);
        // Health probes stayed responsive (never starved on 2-thread ControlRuntime).
        assert!(probe_ticks.load(Ordering::Relaxed) >= 2);
        assert!(
            max_probe_gap_ms.load(Ordering::Relaxed) < 500,
            "health probe starved: max gap = {}ms",
            max_probe_gap_ms.load(Ordering::Relaxed)
        );
        handle.close();
    });

    ctrl.shutdown_timeout(Duration::from_secs(2));
}

// ---------------------------------------------------------------------------------------------
// Test 6: Domain stats background loops (InitStatsLite -> SubLoadWorker -> loadStatsWorker idx_ver)
//         across BOTH Clustered (v8.5.8) and legacy NonClustered layouts

#[test]
fn domain_stats_loops_cold_lite_syncload_and_incremental_idx_ver_both_layouts() {
    use tidb_model::StatsLoadItem;
    use tidb_sessionctx::stmtctx::new_stmt_ctx;

    for layout in [Layout::Clustered, Layout::NonClustered] {
        let ctrl = ControlRuntime::new().expect("ControlRuntime::new");
        assert_eq!(ctrl.worker_threads(), 2);

        let user_tbl = build_user_table_info(410, "sbtest1");
        let bundle = StatsSchemaBundle::new(layout, &[Arc::clone(&user_tbl)]);
        let store = MockMvccStore::new(100);
        store.put_snapshot(100, populate_sample_dataset(&bundle, 410, 100, 10_000, 5));

        let domain = Arc::new(tidb_domain::new_domain(Arc::new(SharedMockStore(
            Arc::clone(&store),
        ))));
        domain.info_cache().insert(Arc::clone(&bundle.is), 100);
        domain.set_stats_lease(Some(Duration::from_millis(40)));

        ctrl.block_on(async {
            let _guard = STATS_KV_TEST_LOCK.lock().await;
            let prev_lite = config::get_global_config().performance.lite_init_stats;
            config::update_global(|c| c.performance.lite_init_stats = true);
            reset_max_tid_record_for_test();
            domain
                .load_and_update_stats_loop(&ctrl.handle())
                .expect("LoadAndUpdateStatsLoop");
            assert!(domain.stats_updating());
            let stats_handle = domain.stats_handle().expect("StatsHandle initialized");
            let wait_res =
                tokio::time::timeout(Duration::from_secs(5), stats_handle.wait_init_stats_done())
                    .await;
            config::update_global(|c| c.performance.lite_init_stats = prev_lite);
            wait_res.expect("InitStatsLite completed");
            assert!(stats_handle.is_init_stats_done());
        });

        let stats_handle = domain.stats_handle().expect("StatsHandle");
        let cold_snap = stats_handle
            .get_non_pseudo_physical_table_stats(410)
            .expect("table 410 loaded by InitStatsLite");
        assert_eq!(cold_snap.version, 100);
        assert_eq!(cold_snap.realtime_count, 10_000);
        assert!(
            cold_snap.get_col(2).is_none(),
            "layout={layout:?}: InitStatsLite must not eagerly load column 2"
        );
        assert!(
            cold_snap.get_idx(1).is_none(),
            "layout={layout:?}: InitStatsLite must not eagerly load index 1"
        );

        // Synchronous on-demand load from outside ControlRuntime (simulating planner thread
        // talking to SubLoadWorker tasks running on the 2-thread ControlRuntime).
        let items = vec![
            StatsLoadItem {
                table_item_id: TableItemID {
                    table_id: 410,
                    id: 2,
                    is_index: false,
                    is_sync_load_failed: false,
                },
                full_load: true,
            },
            StatsLoadItem {
                table_item_id: TableItemID {
                    table_id: 410,
                    id: 1,
                    is_index: true,
                    is_sync_load_failed: false,
                },
                full_load: true,
            },
        ];
        let mut sc = new_stmt_ctx();
        stats_handle
            .send_load_requests(&mut sc, &items, Duration::from_secs(2))
            .expect("SendLoadRequests");
        stats_handle
            .sync_wait_stats_load(&mut sc)
            .expect("SyncWaitStatsLoad");

        let synced_snap = stats_handle
            .get_non_pseudo_physical_table_stats(410)
            .expect("table 410 after syncload");
        let col2 = synced_snap.get_col(2).expect("col 2 sync-loaded");
        assert!(col2.is_full_load(), "layout={layout:?}");
        assert_eq!(col2.histogram.len(), 2, "layout={layout:?}");
        assert_eq!(col2.top_n.as_ref().unwrap().top_n().len(), 1);
        let idx1 = synced_snap.get_idx(1).expect("idx 1 sync-loaded");
        assert!(idx1.is_full_load(), "layout={layout:?}");
        assert_eq!(idx1.histogram.len(), 2, "layout={layout:?}");
        assert_eq!(idx1.top_n.as_ref().unwrap().top_n().len(), 2);

        // Simulate ANALYZE TABLE bumping version 100 -> 200 in mock KV (indexed by idx_ver).
        store.reset_metrics();
        store.put_snapshot(200, populate_sample_dataset(&bundle, 410, 200, 25_000, 0));
        store.set_latest_ts(200);

        // Wait for loadStatsWorker's 40ms background loop to refresh via idx_ver.
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            let cur = stats_handle
                .get_non_pseudo_physical_table_stats(410)
                .expect("table 410");
            if cur.version >= 200 {
                assert_eq!(cur.version, 200, "layout={layout:?}");
                assert_eq!(cur.realtime_count, 25_000, "layout={layout:?}");
                break;
            }
            assert!(
                Instant::now() < deadline,
                "layout={layout:?}: loadStatsWorker did not advance version to 200 (stuck at {})",
                cur.version
            );
            std::thread::sleep(Duration::from_millis(20));
        }

        // Assert ZERO full-table scans of mysql.stats_meta record prefix during incremental update!
        let meta_rec_prefix = tc::gen_table_record_prefix(STATS_META_TID).0;
        let scans = store.scans.lock().clone();
        for s in &scans {
            assert_ne!(
                s.start, meta_rec_prefix,
                "layout={layout:?}: incremental loadStatsWorker must use idx_ver, never full-scan stats_meta"
            );
        }

        ctrl.block_on(async {
            domain.close().await;
        });
        assert!(
            !domain.stats_updating(),
            "layout={layout:?}: Domain::close must reset stats_updating to false"
        );
        ctrl.shutdown_timeout(Duration::from_secs(2));
    }
}

// ---------------------------------------------------------------------------------------------
// Test 7: 10,000-table InitStatsLite & InitStats capacity sizing benchmark on 2-thread ControlRuntime
//         (plan.md §4.3 & §6.2 #5)

fn read_process_rss_kib() -> (u64, u64) {
    let mut vm_rss = 0u64;
    let mut vm_hwm = 0u64;
    if let Ok(status) = std::fs::read_to_string("/proc/self/status") {
        for line in status.lines() {
            if let Some(rest) = line.strip_prefix("VmRSS:") {
                vm_rss = rest
                    .split_whitespace()
                    .next()
                    .and_then(|s| s.parse().ok())
                    .unwrap_or(0);
            } else if let Some(rest) = line.strip_prefix("VmHWM:") {
                vm_hwm = rest
                    .split_whitespace()
                    .next()
                    .and_then(|s| s.parse().ok())
                    .unwrap_or(0);
            }
        }
    }
    (vm_rss, vm_hwm)
}

#[test]
fn init_stats_10000_tables_on_two_thread_control_runtime() {
    let ctrl = ControlRuntime::new().expect("ControlRuntime::new");
    assert_eq!(ctrl.worker_threads(), 2);

    ctrl.block_on(async {
        let _guard = STATS_KV_TEST_LOCK.lock().await;
        reset_max_tid_record_for_test();

        const BASE_TID: i64 = 1_001;
        const NUM_TABLES: i64 = 10_000;

        let setup_start = Instant::now();
        let user_tables: Vec<Arc<TableInfo>> = (BASE_TID..BASE_TID + NUM_TABLES)
            .map(|id| build_user_table_info(id, &format!("t_{id}")))
            .collect();
        let bundle = StatsSchemaBundle::new(Layout::Clustered, &user_tables);

        // Pre-encode one int TopN value and index bucket bounds for fast 10k-table generation.
        let mut encoded_col_topn = Vec::new();
        tidb_codec::number::encode_int(&mut encoded_col_topn, 42);
        let mut encoded_idx_topn = Vec::new();
        encode_key(&utc(), &mut encoded_idx_topn, &[new_int_datum(42)]).unwrap();
        let mut idx_lo = Vec::new();
        encode_key(&utc(), &mut idx_lo, &[new_int_datum(1)]).unwrap();
        let mut idx_hi = Vec::new();
        encode_key(&utc(), &mut idx_hi, &[new_int_datum(1000)]).unwrap();

        let mut w = KvStatsWriter::new(&bundle);
        for id in BASE_TID..BASE_TID + NUM_TABLES {
            w.write_meta(&StatsMetaRow {
                version: 100,
                table_id: id,
                modify_count: 5,
                count: 10_000,
                snapshot: 100,
                last_stats_histograms_version: Some(100),
            });
            // Column histogram (col 2: `k`) + TopN + bucket
            w.write_hist(&StatsHistogramRow {
                table_id: id,
                is_index: 0,
                hist_id: 2,
                distinct_count: 500,
                version: 100,
                null_count: 0,
                cm_sketch: Vec::new(),
                tot_col_size: 80_000,
                stats_ver: 2,
                correlation: 0.25,
                flag: 1,
                last_analyze_pos: None,
            });
            w.write_top_n(&StatsTopNRow {
                table_id: id,
                is_index: 0,
                hist_id: 2,
                value: encoded_col_topn.clone(),
                count: 1_500,
            });
            w.write_bucket(&StatsBucketRow {
                table_id: id,
                is_index: 0,
                hist_id: 2,
                bucket_id: 0,
                count: 8_500,
                repeats: 10,
                lower_bound: Some(b"1".to_vec()),
                upper_bound: b"1000".to_vec(),
                ndv: 499,
            });
            // Secondary index histogram (idx 1: `k_1`) + TopN + bucket
            w.write_hist(&StatsHistogramRow {
                table_id: id,
                is_index: 1,
                hist_id: 1,
                distinct_count: 500,
                version: 100,
                null_count: 0,
                cm_sketch: Vec::new(),
                tot_col_size: 0,
                stats_ver: 2,
                correlation: 0.0,
                flag: 1,
                last_analyze_pos: None,
            });
            w.write_top_n(&StatsTopNRow {
                table_id: id,
                is_index: 1,
                hist_id: 1,
                value: encoded_idx_topn.clone(),
                count: 1_500,
            });
            w.write_bucket(&StatsBucketRow {
                table_id: id,
                is_index: 1,
                hist_id: 1,
                bucket_id: 0,
                count: 8_500,
                repeats: 10,
                lower_bound: Some(idx_lo.clone()),
                upper_bound: idx_hi.clone(),
                ndv: 499,
            });
        }
        let store = MockMvccStore::new(100);
        store.put_snapshot(100, w.finish());
        let setup_ms = setup_start.elapsed().as_millis();

        let reader = Arc::new(DomainStatsStorageReader::new(
            Arc::new(SharedMockStore(Arc::clone(&store))),
            Arc::clone(&bundle.info_cache),
            MetaReadPolicy::default(),
        ));

        // Helper spawning a 50ms MDL/health heartbeat task on the 2-thread ControlRuntime.
        let run_heartbeat = |stop: Arc<AtomicBool>,
                             ticks: Arc<AtomicUsize>,
                             max_lag_ms: Arc<AtomicU64>| {
            tokio::spawn(async move {
                let mut ticker = tokio::time::interval(Duration::from_millis(50));
                ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                ticker.tick().await;
                let mut last = Instant::now();
                while !stop.load(Ordering::Relaxed) {
                    ticker.tick().await;
                    let elapsed = last.elapsed().as_millis() as u64;
                    let lag = elapsed.saturating_sub(50);
                    max_lag_ms.fetch_max(lag, Ordering::Relaxed);
                    last = Instant::now();
                    ticks.fetch_add(1, Ordering::Relaxed);
                }
            })
        };

        // --- Phase 1: InitStatsLite (10,000 tables) ---
        store.reset_metrics();
        let handle_lite = new_handle(Duration::from_secs(3), Arc::clone(&reader) as _, None).unwrap();
        let stop_lite = Arc::new(AtomicBool::new(false));
        let ticks_lite = Arc::new(AtomicUsize::new(0));
        let max_lag_lite = Arc::new(AtomicU64::new(0));
        let hb_lite = run_heartbeat(
            Arc::clone(&stop_lite),
            Arc::clone(&ticks_lite),
            Arc::clone(&max_lag_lite),
        );

        let t0 = Instant::now();
        let h_lite = Arc::clone(&handle_lite);
        tokio::spawn(async move { h_lite.init_stats_lite().await })
            .await
            .expect("InitStatsLite task joined")
            .expect("InitStatsLite 10k tables");
        let lite_ms = t0.elapsed().as_millis();

        stop_lite.store(true, Ordering::Relaxed);
        hb_lite.await.expect("lite heartbeat joined");
        let (rss_after_lite_kib, hwm_after_lite_kib) = read_process_rss_kib();

        assert_eq!(handle_lite.stats_cache().len(), NUM_TABLES as usize);
        assert_eq!(store.current_version_calls.load(Ordering::SeqCst), 1);
        let sample_lite = handle_lite
            .get_non_pseudo_physical_table_stats(BASE_TID + 5_000)
            .expect("sample table in lite cache");
        assert_eq!(sample_lite.realtime_count, 10_000);
        assert!(sample_lite.col_and_idx_existence_map.as_ref().unwrap().has_analyzed(2, false));
        assert!(sample_lite.col_and_idx_existence_map.as_ref().unwrap().has_analyzed(1, true));
        assert!(
            max_lag_lite.load(Ordering::Relaxed) < 1_000,
            "InitStatsLite starved 50ms heartbeat: max_lag={}ms",
            max_lag_lite.load(Ordering::Relaxed)
        );
        handle_lite.close();

        // --- Phase 2: Full InitStats (10,000 tables, concurrent paging bounded to 4) ---
        store.reset_metrics();
        reset_max_tid_record_for_test();
        let handle_full = new_handle(Duration::from_secs(3), reader, None).unwrap();
        handle_full.set_init_stats_max_concurrency(4);
        let stop_full = Arc::new(AtomicBool::new(false));
        let ticks_full = Arc::new(AtomicUsize::new(0));
        let max_lag_full = Arc::new(AtomicU64::new(0));
        let hb_full = run_heartbeat(
            Arc::clone(&stop_full),
            Arc::clone(&ticks_full),
            Arc::clone(&max_lag_full),
        );

        let prev_conc = config::get_global_config()
            .performance
            .concurrently_init_stats;
        config::update_global(|c| c.performance.concurrently_init_stats = true);
        let t1 = Instant::now();
        let h_full = Arc::clone(&handle_full);
        let is_full = Arc::clone(&bundle.is);
        let full_res = tokio::spawn(async move { h_full.init_stats(&is_full).await })
            .await
            .expect("InitStats task joined");
        let full_ms = t1.elapsed().as_millis();
        config::update_global(|c| c.performance.concurrently_init_stats = prev_conc);
        full_res.expect("InitStats 10k tables");

        stop_full.store(true, Ordering::Relaxed);
        hb_full.await.expect("full heartbeat joined");
        let (rss_after_full_kib, hwm_after_full_kib) = read_process_rss_kib();

        assert_eq!(handle_full.stats_cache().len(), NUM_TABLES as usize);
        assert_eq!(store.current_version_calls.load(Ordering::SeqCst), 1);
        let max_in_flight = store.max_in_flight_scans.load(Ordering::SeqCst);
        assert!(
            max_in_flight <= 4,
            "expected max_in_flight_scans <= 4, got {max_in_flight}"
        );
        let sample_full = handle_full
            .get_non_pseudo_physical_table_stats(BASE_TID + 5_000)
            .expect("sample table in full cache");
        let idx1 = sample_full.get_idx(1).expect("sample idx 1 loaded");
        assert!(idx1.is_full_load());
        assert_eq!(idx1.histogram.len(), 1);
        assert_eq!(idx1.top_n.as_ref().unwrap().top_n().len(), 1);
        assert!(
            max_lag_full.load(Ordering::Relaxed) < 1_000,
            "InitStats starved 50ms heartbeat: max_lag={}ms",
            max_lag_full.load(Ordering::Relaxed)
        );
        handle_full.close();

        eprintln!(
            "[10k-table ControlRuntime(2 threads) sizing] setup={setup_ms}ms | \
             InitStatsLite: wall={lite_ms}ms hb_ticks={} hb_max_lag={}ms rss={:.1}MiB hwm={:.1}MiB | \
             InitStats(full, max_conc=4): wall={full_ms}ms hb_ticks={} hb_max_lag={}ms max_in_flight={max_in_flight} rss={:.1}MiB hwm={:.1}MiB",
            ticks_lite.load(Ordering::Relaxed),
            max_lag_lite.load(Ordering::Relaxed),
            rss_after_lite_kib as f64 / 1024.0,
            hwm_after_lite_kib as f64 / 1024.0,
            ticks_full.load(Ordering::Relaxed),
            max_lag_full.load(Ordering::Relaxed),
            rss_after_full_kib as f64 / 1024.0,
            hwm_after_full_kib as f64 / 1024.0,
        );
    });

    ctrl.shutdown_timeout(Duration::from_secs(2));
}

#[tokio::test]
async fn stats_buckets_null_lower_bound_stays_null() {
    let _guard = STATS_KV_TEST_LOCK.lock().await;
    for layout in [Layout::Clustered, Layout::NonClustered] {
        let user_tbl = build_user_table_info(510, "t510");
        let bundle = StatsSchemaBundle::new(layout, &[user_tbl]);
        let mut w = KvStatsWriter::new(&bundle);
        w.write_meta(&StatsMetaRow {
            version: 100,
            table_id: 510,
            modify_count: 0,
            count: 500,
            snapshot: 0,
            last_stats_histograms_version: Some(100),
        });
        // Column 2 (INT) and Index 1 histograms + buckets with SQL NULL lower_bound.
        w.write_hist(&StatsHistogramRow {
            table_id: 510,
            is_index: 0,
            hist_id: 2,
            distinct_count: 100,
            version: 100,
            null_count: 10,
            cm_sketch: Vec::new(),
            tot_col_size: 4000,
            stats_ver: 2,
            correlation: 0.0,
            flag: 1,
            last_analyze_pos: None,
        });
        w.write_hist(&StatsHistogramRow {
            table_id: 510,
            is_index: 1,
            hist_id: 1,
            distinct_count: 100,
            version: 100,
            null_count: 10,
            cm_sketch: Vec::new(),
            tot_col_size: 0,
            stats_ver: 2,
            correlation: 0.0,
            flag: 1,
            last_analyze_pos: None,
        });
        w.write_bucket(&StatsBucketRow {
            table_id: 510,
            is_index: 0,
            hist_id: 2,
            bucket_id: 0,
            count: 500,
            repeats: 5,
            lower_bound: None,
            upper_bound: b"100".to_vec(),
            ndv: 100,
        });
        w.write_bucket(&StatsBucketRow {
            table_id: 510,
            is_index: 1,
            hist_id: 1,
            bucket_id: 0,
            count: 500,
            repeats: 5,
            lower_bound: None,
            upper_bound: vec![0x01, 0x00, 0x01, 0x00],
            ndv: 100,
        });

        let store = MockMvccStore::new(100);
        store.put_snapshot(100, w.finish());
        let reader = Arc::new(DomainStatsStorageReader::new(
            Arc::new(SharedMockStore(Arc::clone(&store))),
            Arc::clone(&bundle.info_cache),
            MetaReadPolicy::default(),
        ));

        // 1. Direct snapshot read preserves lower_bound = None (not Some(vec![])).
        let snap = tidb_statistics::handle::storage_read::StatsStorageReader::open_snapshot(
            reader.as_ref(),
            None,
        )
        .await
        .expect("open snapshot");
        let col_rows = snap.read_stats_buckets(510, 0, 2, 0).await.unwrap();
        assert_eq!(col_rows.len(), 1);
        assert!(
            col_rows[0].lower_bound.is_none(),
            "layout={layout:?}: NULL column lower_bound must decode as None"
        );
        let idx_rows = snap.read_stats_buckets(510, 1, 1, 0).await.unwrap();
        assert_eq!(idx_rows.len(), 1);
        assert!(
            idx_rows[0].lower_bound.is_none(),
            "layout={layout:?}: NULL index lower_bound must decode as None"
        );

        // 2. histogram_from_storage_with_priority (syncload/full-load path) keeps NULL datum
        //    for both INT column and index buckets.
        let int_tp = FieldType::new(TypeLonglong);
        let col_hg = tidb_statistics::handle::storage_read::histogram_from_storage_with_priority(
            snap.as_ref(),
            510,
            2,
            &int_tp,
            100,
            0,
            100,
            10,
            4000,
            0.0,
            0,
        )
        .await
        .expect("load INT column histogram with NULL lower_bound");
        assert_eq!(col_hg.len(), 1);
        assert!(
            col_hg.get_lower(0).is_null(),
            "layout={layout:?}: column bucket lower_bound must be KindNull"
        );
        assert_eq!(col_hg.get_upper(0).get_int64(), 100);

        let blob_tp = FieldType::new(TypeBlob);
        let idx_hg = tidb_statistics::handle::storage_read::histogram_from_storage_with_priority(
            snap.as_ref(),
            510,
            1,
            &blob_tp,
            100,
            1,
            100,
            10,
            0,
            0.0,
            0,
        )
        .await
        .expect("load index histogram with NULL lower_bound");
        assert_eq!(idx_hg.len(), 1);
        assert!(
            idx_hg.get_lower(0).is_null(),
            "layout={layout:?}: index bucket lower_bound must be KindNull"
        );

        // 3. InitStats bootstrap path keeps NULL datum for index bucket lower_bound too.
        reset_max_tid_record_for_test();
        let handle = new_handle(Duration::from_secs(3), reader, None).unwrap();
        handle.init_stats(&bundle.is).await.expect("InitStats");
        let tbl = handle
            .get_non_pseudo_physical_table_stats(510)
            .expect("table 510 loaded");
        let idx1 = tbl.get_idx(1).expect("idx 1 loaded");
        assert_eq!(idx1.histogram.len(), 1);
        assert!(
            idx1.histogram.get_lower(0).is_null(),
            "layout={layout:?}: InitStats index bucket lower_bound must be KindNull"
        );
        handle.close();
    }
}

#[tokio::test]
async fn dangling_stats_index_entry_logs_warning_and_continues() {
    let _guard = STATS_KV_TEST_LOCK.lock().await;
    let sink = tidb_log::sink::MemorySink::new();
    let cfg = tidb_base::config::LogConfig {
        level: "debug".to_owned(),
        format: "text".to_owned(),
        disable_timestamp: true,
        disable_error_verbose: true,
        ..tidb_base::config::LogConfig::default()
    };
    tidb_log::init_logger_with_sinks(
        &cfg,
        "",
        Arc::clone(&sink) as Arc<dyn tidb_log::LogSink>,
        None,
    )
    .unwrap();

    let user_tbl = build_user_table_info(610, "t610");
    let bundle = StatsSchemaBundle::new(Layout::NonClustered, &[user_tbl]);
    let mut w = KvStatsWriter::new(&bundle);
    w.write_meta(&StatsMetaRow {
        version: 200,
        table_id: 610,
        modify_count: 1,
        count: 1000,
        snapshot: 0,
        last_stats_histograms_version: Some(200),
    });
    // Inject a dangling `idx_ver` index entry whose table row record is missing.
    w.write_index_entry(
        bundle.meta.id,
        1,
        false,
        &[new_uint_datum(150)],
        &Handle::Int(IntHandle(999_999)),
    );

    let store = MockMvccStore::new(200);
    store.put_snapshot(200, w.finish());
    let reader = DomainStatsStorageReader::new(
        Arc::new(SharedMockStore(Arc::clone(&store))),
        Arc::clone(&bundle.info_cache),
        MetaReadPolicy::default(),
    );

    let snap =
        tidb_statistics::handle::storage_read::StatsStorageReader::open_snapshot(&reader, None)
            .await
            .expect("open snapshot");
    let rows = snap
        .read_stats_meta_since(100, None)
        .await
        .expect("dangling index entry must log and skip without aborting scan");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].table_id, 610);
    assert_eq!(rows[0].version, 200);

    let output = sink.snapshot_string();
    assert!(
        output.contains("stats index entry points to missing table row"),
        "expected missing-row warning log, got: {output}"
    );
    assert!(
        output.contains("idx_ver"),
        "expected index name in warning log, got: {output}"
    );
}

impl KvStatsWriter<'_> {
    fn write_locked(&mut self, table_id: i64, modify_count: i64, count: i64, version: u64) {
        let mut enc = Encoder::default();
        let handle = if self.bundle.layout == Layout::Clustered {
            Handle::Int(IntHandle(table_id))
        } else {
            Handle::Int(IntHandle(self.alloc_rowid()))
        };
        let mut col_ids = vec![2i64, 3, 4];
        let mut datums = vec![
            new_int_datum(modify_count),
            new_int_datum(count),
            new_uint_datum(version),
        ];
        if self.bundle.layout == Layout::NonClustered {
            col_ids.push(1);
            datums.push(new_int_datum(table_id));
        }
        let val = tc::encode_row(None, &datums, &col_ids, None, Some(&mut enc)).unwrap();
        let rec_key = tc::encode_row_key_with_handle(self.bundle.locked.id, &handle).0;
        self.pairs.insert(rec_key, val);
    }
}

#[tokio::test]
async fn read_stats_table_locked_and_get_locked_tables_both_layouts() {
    let _guard = STATS_KV_TEST_LOCK.lock().await;
    for layout in [Layout::Clustered, Layout::NonClustered] {
        let t1 = build_user_table_info(701, "t701");
        let t2 = build_user_table_info(702, "t702");
        let t3 = build_user_table_info(703, "t703");
        let bundle = StatsSchemaBundle::new(layout, &[t1, t2, t3]);
        let mut w = KvStatsWriter::new(&bundle);
        w.write_locked(701, 5, 100, 10);
        w.write_locked(703, 0, 50, 20);

        let store = MockMvccStore::new(300);
        store.put_snapshot(300, w.finish());
        let reader = Arc::new(DomainStatsStorageReader::new(
            Arc::new(SharedMockStore(Arc::clone(&store))),
            Arc::clone(&bundle.info_cache),
            MetaReadPolicy::default(),
        ));
        let handle = new_handle(Duration::from_secs(3), reader, None).unwrap();
        let locked = handle
            .get_locked_tables(&[701, 702, 703, 999])
            .await
            .expect("get_locked_tables");
        let mut sorted: Vec<i64> = locked.into_iter().collect();
        sorted.sort_unstable();
        assert_eq!(sorted, vec![701, 703], "layout={layout:?}");
    }
}
