//! End-to-end mock-KV + `Domain` + 2-thread `ControlRuntime` + `tidb-planner` integration tests
//! for synchronous statistics loading (`syncload`, `CollectPredicateColumnsPoint`,
//! `SyncWaitStatsLoadPoint`), `getStatsTable`, `getLatestVersionFromStatsTable` plan-cache
//! invalidation, `CollectDependingVirtualCols`, and `LoadTableStats`.
//!
//! Covers both v8.5.8 clustered (`PKIsHandle` / `IsCommonHandle`) and legacy non-clustered
//! (`_tidb_rowid` + secondary/unique index) `mysql.stats_*` table layouts.
#![expect(
    clippy::disallowed_methods,
    reason = "test code: blocking waits on the test thread are fine"
)]

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock};
use std::time::{Duration, Instant};

use parking_lot::{Mutex, RwLock};
use tidb_base::Error;
use tidb_base::config;
use tidb_base::gostd::time::utc;
use tidb_base::mysql::{
    PriKeyFlag, TypeBlob, TypeDouble, TypeLongBlob, TypeLonglong, TypeTiny, TypeVarchar,
    UnsignedFlag,
};
use tidb_codec::codec::encode_key;
use tidb_domain::Domain;
use tidb_infoschema::infoschema_v2::{TableItem, new_data, new_info_schema_v2};
use tidb_infoschema::tables::table_from_meta;
use tidb_kv::Context;
use tidb_kv::error::ErrNotExist;
use tidb_kv::key::{Handle, IntHandle, Key, new_common_handle};
use tidb_kv::kv::{
    BatchGetOption, BatchGetter, Client, ClientSendOption, GetOption, Getter,
    Iterator as KvIterator, KvFuture, OptionValue, Request, Response, Retriever, Snapshot, Storage,
    Transaction, TxnOption, ValueEntry, new_value_entry,
};
use tidb_kv::version::{Version, new_version};
use tidb_model::{
    ColumnInfo, DBInfo, IndexColumn, IndexInfo, StatePublic, StatsLoadItem, TableInfo, TableItemID,
};
use tidb_parser::model::CIStr;
use tidb_parser::types::FieldType;
use tidb_planner::core::logical_plan_builder::{
    get_latest_version_from_stats_table, get_stats_table,
};
use tidb_planner::core::plan_cache::get_plan_from_plan_cache;
use tidb_planner::core::plan_cache_instance::new_instance_plan_cache;
use tidb_planner::core::plan_cache_utils::{
    InfoSchemaLookup, PlanCacheKeyEnv, generate_plan_cache_stmt_with_ast, new_plan_cache_key,
};
use tidb_planner::core::preprocess::{
    PreprocessorReturn, preprocess, with_domain_info_schema, with_preprocessor_return,
};
use tidb_planner::core::resolve::new_node_w;
use tidb_planner::core::rule_collect_plan_stats::{
    collect_depending_virtual_cols, request_load_stats, sync_wait_stats_load,
};
use tidb_planner::optimize::optimize_ast_node;
use tidb_planner::planctx::{PlanCtx, SessionPlanCtx};
use tidb_runtime::ControlRuntime;
use tidb_sessionctx::exprstatic as es;
use tidb_sessionctx::variable::session::{GlobalVarAccessor, SessionVars};
use tidb_sessionctx::variable::tidb_vars::StatsLoadPseudoTimeout;
use tidb_statistics::handle::bootstrap::reset_max_tid_record_for_test;
use tidb_statistics::handle::storage_read::{
    StatsBucketRow, StatsHistogramRow, StatsMetaRow, StatsTopNRow,
};
use tidb_tablecodec::rowcodec::Encoder;
use tidb_tablecodec::tablecodec as tc;
use tidb_types::datum::{Datum, new_bytes_datum, new_float64_datum, new_int_datum, new_uint_datum};

static PLANNER_SYNCLOAD_TEST_LOCK: LazyLock<Mutex<()>> = LazyLock::new(|| Mutex::new(()));

const MYSQL_DB_ID: i64 = 1;
const USER_DB_ID: i64 = 2;
const STATS_META_TID: i64 = 101;
const STATS_HIST_TID: i64 = 102;
const STATS_BUCKETS_TID: i64 = 103;
const STATS_TOPN_TID: i64 = 104;
const STATS_FM_TID: i64 = 105;
const STATS_EXT_TID: i64 = 106;
const SBTEST_TID: i64 = 500;

type Pairs = BTreeMap<Vec<u8>, Vec<u8>>;
type ScanEntry = (u64, Vec<u8>, Vec<u8>);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Layout {
    Clustered,
    NonClustered,
}

struct MockMvccStore {
    versions: RwLock<BTreeMap<u64, Pairs>>,
    latest_ts: AtomicU64,
    scans: Mutex<Vec<ScanEntry>>,
}

impl MockMvccStore {
    fn new(ts: u64) -> Arc<Self> {
        let mut versions = BTreeMap::new();
        versions.insert(ts, Pairs::new());
        Arc::new(Self {
            versions: RwLock::new(versions),
            latest_ts: AtomicU64::new(ts),
            scans: Mutex::new(Vec::new()),
        })
    }

    fn put_snapshot(&self, ts: u64, pairs: Pairs) {
        self.versions.write().insert(ts, pairs);
    }

    fn set_latest_ts(&self, ts: u64) {
        self.latest_ts.store(ts, Ordering::SeqCst);
    }

    fn clear_scans(&self) {
        self.scans.lock().clear();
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
        _ctx: &'a Context,
        k: &'a Key,
        _opts: &'a [GetOption],
    ) -> KvFuture<'a, ValueEntry> {
        let res = match self.pairs.get(&k.0) {
            Some(v) => Ok(new_value_entry(v.clone(), 0)),
            None => Err(ErrNotExist.clone()),
        };
        Box::pin(async move { res })
    }
}

impl BatchGetter for MockSnap {
    fn batch_get<'a>(
        &'a self,
        _ctx: &'a Context,
        keys: &'a [Key],
        _opts: &'a [BatchGetOption],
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

impl Retriever for MockSnap {
    fn iter<'a: 'f, 'f>(
        &'a self,
        k: &'f Key,
        upper_bound: &'f Key,
    ) -> KvFuture<'f, Box<dyn KvIterator + 'a>> {
        self.store
            .scans
            .lock()
            .push((self.ts, k.0.clone(), upper_bound.0.clone()));
        let pairs: Vec<_> = self
            .pairs
            .range(k.0.clone()..)
            .take_while(|(key, _)| {
                upper_bound.0.is_empty() || key.as_slice() < upper_bound.0.as_slice()
            })
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        let key = Key(pairs.first().map(|p| p.0.clone()).unwrap_or_default());
        Box::pin(
            async move { Ok(Box::new(MockIter { pairs, i: 0, key }) as Box<dyn KvIterator + 'a>) },
        )
    }

    fn iter_reverse<'a: 'f, 'f>(
        &'a self,
        _k: &'f Key,
        _lower_bound: &'f Key,
    ) -> KvFuture<'f, Box<dyn KvIterator + 'a>> {
        Box::pin(async move {
            Ok(Box::new(MockIter {
                pairs: Vec::new(),
                i: 0,
                key: Key::default(),
            }) as Box<dyn KvIterator + 'a>)
        })
    }
}

impl Snapshot for MockSnap {
    fn set_option(&self, _opt: isize, _val: OptionValue) {}
}

struct MockClient;
impl Client for MockClient {
    fn send(
        &self,
        _ctx: &Context,
        _req: &Request,
        _vars: Option<OptionValue>,
        _option: &ClientSendOption,
    ) -> Box<dyn Response> {
        unreachable!("MockClient::send not called during planning")
    }
    fn is_request_type_supported(&self, req_type: i64, sub_type: i64) -> bool {
        let _ = (req_type, sub_type);
        true
    }
}

struct SharedMockStore(Arc<MockMvccStore>);

impl Storage for SharedMockStore {
    fn begin<'a>(&'a self, _: &'a [TxnOption]) -> KvFuture<'a, Box<dyn Transaction>> {
        Box::pin(async { Err(Error::plain("read-only mock")) })
    }
    fn get_snapshot(&self, ver: Version) -> Arc<dyn Snapshot> {
        let pairs = self.0.pairs_at(ver.ver);
        Arc::new(MockSnap {
            ts: ver.ver,
            pairs,
            store: Arc::clone(&self.0),
        })
    }
    fn get_client(&self) -> Arc<dyn Client> {
        Arc::new(MockClient)
    }
    fn close(&self) -> Result<(), Error> {
        Ok(())
    }
    fn uuid(&self) -> String {
        "planner-syncload-mock".to_owned()
    }
    fn current_version<'a>(&'a self, _txn_scope: &'a str) -> KvFuture<'a, Version> {
        Box::pin(async move { Ok(new_version(self.0.latest_ts.load(Ordering::SeqCst))) })
    }
    fn name(&self) -> String {
        "planner-syncload-mock".to_owned()
    }
    fn describe(&self) -> String {
        "planner-syncload-mock".to_owned()
    }
    fn get_min_safe_ts(&self, _txn_scope: &str) -> u64 {
        0
    }
}

// ---------------------------------------------------------------------------------------------
// Table schemas & row/index encoding helpers

fn make_col(id: i64, offset: isize, name: &str, tp: u8, flag: usize) -> Arc<ColumnInfo> {
    let mut ft = FieldType::new(tp);
    ft.set_flag(flag);
    Arc::new(ColumnInfo {
        id,
        name: CIStr::new(name),
        offset,
        field_type: ft,
        state: StatePublic,
        ..Default::default()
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
        state: StatePublic,
        columns: Some(
            cols.iter()
                .map(|(n, off)| IndexColumn {
                    name: CIStr::new(n),
                    offset: *off,
                    length: -1,
                    use_changing_type: false,
                })
                .collect(),
        ),
        ..Default::default()
    })
}

fn build_sbtest_table() -> Arc<TableInfo> {
    Arc::new(TableInfo {
        id: SBTEST_TID,
        dbid: USER_DB_ID,
        name: CIStr::new("sbtest1"),
        pk_is_handle: true,
        state: StatePublic,
        columns: Some(vec![
            make_col(1, 0, "id", TypeLonglong, PriKeyFlag),
            make_col(2, 1, "k", TypeLonglong, 0),
            make_col(3, 2, "c", TypeVarchar, 0),
        ]),
        indices: Some(vec![make_idx(1, "k_1", false, false, &[("k", 1)])]),
        ..Default::default()
    })
}

/// `sbtest1` plus `v BIGINT AS (k + 1) VIRTUAL` (column 4) and its index `v_1` (index 2).
fn build_sbtest_table_with_virtual_column() -> Arc<TableInfo> {
    let base = build_sbtest_table();
    let mut v = (*make_col(4, 3, "v", TypeLonglong, 0)).clone();
    v.generated_expr_string = "`k` + 1".to_owned();
    v.generated_stored = false;
    let mut deps = BTreeMap::new();
    deps.insert("k".to_owned(), ());
    v.dependences = Some(Box::new(deps));
    let mut columns = base.columns.clone().unwrap_or_default();
    columns.push(Arc::new(v));
    let mut indices = base.indices.clone().unwrap_or_default();
    indices.push(make_idx(2, "v_1", false, false, &[("v", 3)]));
    let mut tbl = (*base).clone();
    tbl.columns = Some(columns);
    tbl.indices = Some(indices);
    Arc::new(tbl)
}

fn build_stats_meta_table(layout: Layout) -> Arc<TableInfo> {
    let clustered = layout == Layout::Clustered;
    let mut indices = vec![make_idx(1, "idx_ver", false, false, &[("version", 0)])];
    if !clustered {
        indices.push(make_idx(2, "tbl", false, true, &[("table_id", 1)]));
    }
    Arc::new(TableInfo {
        id: STATS_META_TID,
        dbid: MYSQL_DB_ID,
        name: CIStr::new("stats_meta"),
        pk_is_handle: clustered,
        is_common_handle: false,
        state: StatePublic,
        columns: Some(vec![
            make_col(1, 0, "version", TypeLonglong, UnsignedFlag),
            make_col(
                2,
                1,
                "table_id",
                TypeLonglong,
                if clustered { PriKeyFlag } else { 0 },
            ),
            make_col(3, 2, "modify_count", TypeLonglong, 0),
            make_col(4, 3, "count", TypeLonglong, 0),
            make_col(5, 4, "snapshot", TypeLonglong, UnsignedFlag),
            make_col(
                6,
                5,
                "last_stats_histograms_version",
                TypeLonglong,
                UnsignedFlag,
            ),
        ]),
        indices: Some(indices),
        ..Default::default()
    })
}

fn build_stats_histograms_table(layout: Layout) -> Arc<TableInfo> {
    let clustered = layout == Layout::Clustered;
    let idx = if clustered {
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
        pk_is_handle: false,
        is_common_handle: clustered,
        state: StatePublic,
        columns: Some(vec![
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
            make_col(13, 12, "last_analyze_pos", TypeBlob, 0),
        ]),
        indices: Some(vec![idx]),
        ..Default::default()
    })
}

fn build_stats_buckets_table(layout: Layout) -> Arc<TableInfo> {
    let clustered = layout == Layout::Clustered;
    let idx = if clustered {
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
        pk_is_handle: false,
        is_common_handle: clustered,
        state: StatePublic,
        columns: Some(vec![
            make_col(1, 0, "table_id", TypeLonglong, 0),
            make_col(2, 1, "is_index", TypeTiny, 0),
            make_col(3, 2, "hist_id", TypeLonglong, 0),
            make_col(4, 3, "bucket_id", TypeLonglong, 0),
            make_col(5, 4, "count", TypeLonglong, 0),
            make_col(6, 5, "repeats", TypeLonglong, 0),
            make_col(7, 6, "upper_bound", TypeBlob, 0),
            make_col(8, 7, "lower_bound", TypeBlob, 0),
            make_col(9, 8, "ndv", TypeLonglong, 0),
        ]),
        indices: Some(vec![idx]),
        ..Default::default()
    })
}

fn build_stats_top_n_table() -> Arc<TableInfo> {
    Arc::new(TableInfo {
        id: STATS_TOPN_TID,
        dbid: MYSQL_DB_ID,
        name: CIStr::new("stats_top_n"),
        pk_is_handle: false,
        is_common_handle: false,
        state: StatePublic,
        columns: Some(vec![
            make_col(1, 0, "table_id", TypeLonglong, 0),
            make_col(2, 1, "is_index", TypeTiny, 0),
            make_col(3, 2, "hist_id", TypeLonglong, 0),
            make_col(4, 3, "value", TypeLongBlob, 0),
            make_col(5, 4, "count", TypeLonglong, UnsignedFlag),
        ]),
        indices: Some(vec![make_idx(
            1,
            "tbl",
            false,
            false,
            &[("table_id", 0), ("is_index", 1), ("hist_id", 2)],
        )]),
        ..Default::default()
    })
}

fn build_stats_fm_sketch_table(layout: Layout) -> Arc<TableInfo> {
    let clustered = layout == Layout::Clustered;
    Arc::new(TableInfo {
        id: STATS_FM_TID,
        dbid: MYSQL_DB_ID,
        name: CIStr::new("stats_fm_sketch"),
        pk_is_handle: false,
        is_common_handle: clustered,
        state: StatePublic,
        columns: Some(vec![
            make_col(1, 0, "table_id", TypeLonglong, 0),
            make_col(2, 1, "is_index", TypeTiny, 0),
            make_col(3, 2, "hist_id", TypeLonglong, 0),
            make_col(4, 3, "value", TypeLongBlob, 0),
        ]),
        indices: Some(vec![make_idx(
            1,
            if clustered { "PRIMARY" } else { "tbl" },
            clustered,
            true,
            &[("table_id", 0), ("is_index", 1), ("hist_id", 2)],
        )]),
        ..Default::default()
    })
}

fn build_stats_extended_table() -> Arc<TableInfo> {
    Arc::new(TableInfo {
        id: STATS_EXT_TID,
        dbid: MYSQL_DB_ID,
        name: CIStr::new("stats_extended"),
        pk_is_handle: false,
        is_common_handle: false,
        state: StatePublic,
        columns: Some(vec![
            make_col(1, 0, "name", TypeVarchar, 0),
            make_col(2, 1, "type", TypeTiny, 0),
            make_col(3, 2, "table_id", TypeLonglong, 0),
            make_col(4, 3, "column_ids", TypeVarchar, 0),
            make_col(5, 4, "stats", TypeLongBlob, 0),
            make_col(6, 5, "version", TypeLonglong, UnsignedFlag),
            make_col(7, 6, "status", TypeTiny, 0),
        ]),
        indices: Some(vec![make_idx(1, "idx_1", false, false, &[("table_id", 2)])]),
        ..Default::default()
    })
}

struct StatsEnv {
    layout: Layout,
    meta_tbl: Arc<TableInfo>,
    hist_tbl: Arc<TableInfo>,
    buckets_tbl: Arc<TableInfo>,
    topn_tbl: Arc<TableInfo>,
    sbtest_tbl: Arc<TableInfo>,
    is: Arc<tidb_infoschema::InfoSchemaV2>,
}

impl StatsEnv {
    fn new(layout: Layout) -> Self {
        Self::with_sbtest(layout, build_sbtest_table())
    }

    fn with_sbtest(layout: Layout, sbtest_tbl: Arc<TableInfo>) -> Self {
        let meta_tbl = build_stats_meta_table(layout);
        let hist_tbl = build_stats_histograms_table(layout);
        let buckets_tbl = build_stats_buckets_table(layout);
        let topn_tbl = build_stats_top_n_table();
        let fm_tbl = build_stats_fm_sketch_table(layout);
        let ext_tbl = build_stats_extended_table();

        let data = new_data();
        data.add_db(
            0,
            DBInfo {
                id: MYSQL_DB_ID,
                name: CIStr::new("mysql"),
                state: StatePublic,
                ..Default::default()
            },
        );
        data.add_db(
            0,
            DBInfo {
                id: USER_DB_ID,
                name: CIStr::new("sbtest"),
                state: StatePublic,
                ..Default::default()
            },
        );
        for tbl in [
            &meta_tbl,
            &hist_tbl,
            &buckets_tbl,
            &topn_tbl,
            &fm_tbl,
            &ext_tbl,
        ] {
            data.add(
                TableItem {
                    db_name: CIStr::new("mysql"),
                    db_id: MYSQL_DB_ID,
                    table_name: tbl.name.clone(),
                    table_id: tbl.id,
                    schema_version: 0,
                    tomb: false,
                },
                table_from_meta(Default::default(), Arc::clone(tbl)).unwrap(),
            );
        }
        data.add(
            TableItem {
                db_name: CIStr::new("sbtest"),
                db_id: USER_DB_ID,
                table_name: sbtest_tbl.name.clone(),
                table_id: sbtest_tbl.id,
                schema_version: 0,
                tomb: false,
            },
            table_from_meta(Default::default(), Arc::clone(&sbtest_tbl)).unwrap(),
        );
        let is = Arc::new(new_info_schema_v2(None, None, data));
        Self {
            layout,
            meta_tbl,
            hist_tbl,
            buckets_tbl,
            topn_tbl,
            sbtest_tbl,
            is,
        }
    }

    fn write_dataset(&self, version: u64, count: i64, topn_k42_count: u64) -> Pairs {
        let mut pairs = Pairs::new();
        let mut next_rowid = 1i64;
        let loc = utc();

        fn encode_row(
            pairs: &mut Pairs,
            loc: &Arc<tidb_base::gostd::time::Location>,
            tbl: &TableInfo,
            handle: &Handle,
            col_ids: &[i64],
            vals: &[Datum],
        ) {
            let mut enc = Encoder::default();
            let buf = enc
                .encode(Some(loc), col_ids, vals, None, Vec::new())
                .unwrap();
            let key = tc::encode_row_key_with_handle(tbl.id, handle);
            pairs.insert(key.0, buf);
        }

        fn write_idx(
            pairs: &mut Pairs,
            loc: &Arc<tidb_base::gostd::time::Location>,
            tbl: &TableInfo,
            idx: &IndexInfo,
            vals: &[Datum],
            handle: &Handle,
        ) {
            let mut enc_vals = Vec::new();
            encode_key(loc, &mut enc_vals, vals).unwrap();
            if idx.unique {
                let key = tc::encode_index_seek_key(tbl.id, idx.id, &enc_vals).0;
                let mut val = Vec::new();
                match handle {
                    Handle::Int(h) => val.extend_from_slice(&h.0.to_be_bytes()),
                    Handle::Common(ch) => {
                        let encoded = ch.encoded();
                        val.push(127);
                        val.extend_from_slice(&(encoded.len() as u16).to_be_bytes());
                        val.extend_from_slice(encoded);
                    }
                    _ => unreachable!(),
                }
                pairs.insert(key, val);
            } else {
                let mut key = tc::encode_index_seek_key(tbl.id, idx.id, &enc_vals).0;
                match handle {
                    Handle::Int(h) => {
                        encode_key(loc, &mut key, &[new_int_datum(h.0)]).unwrap();
                    }
                    Handle::Common(ch) => {
                        key.extend_from_slice(ch.encoded());
                    }
                    _ => unreachable!(),
                }
                pairs.insert(key, vec![0]);
            }
        }

        // 1. stats_meta
        let meta = StatsMetaRow {
            version,
            table_id: SBTEST_TID,
            modify_count: 0,
            count,
            snapshot: version,
            last_stats_histograms_version: Some(version),
        };
        let meta_handle = if self.layout == Layout::Clustered {
            Handle::Int(IntHandle(meta.table_id))
        } else {
            let h = Handle::Int(IntHandle(next_rowid));
            next_rowid += 1;
            h
        };
        encode_row(
            &mut pairs,
            &loc,
            &self.meta_tbl,
            &meta_handle,
            &[1, 2, 3, 4, 5, 6],
            &[
                new_uint_datum(meta.version),
                new_int_datum(meta.table_id),
                new_int_datum(meta.modify_count),
                new_int_datum(meta.count),
                new_uint_datum(meta.snapshot),
                new_uint_datum(meta.last_stats_histograms_version.unwrap()),
            ],
        );
        for idx in self.meta_tbl.indices.as_deref().unwrap_or(&[]) {
            if idx.name.l == "idx_ver" {
                write_idx(
                    &mut pairs,
                    &loc,
                    &self.meta_tbl,
                    idx,
                    &[new_uint_datum(meta.version)],
                    &meta_handle,
                );
            } else if idx.name.l == "tbl" {
                write_idx(
                    &mut pairs,
                    &loc,
                    &self.meta_tbl,
                    idx,
                    &[new_int_datum(meta.table_id)],
                    &meta_handle,
                );
            }
        }

        // 2. stats_histograms: col 2 (`k`) & idx 1 (`k_1`); with the virtual column `v`, also the
        //    zero placeholder row ANALYZE writes for `v` (stats_ver 0, NDV 0, no NULLs) and the
        //    analyzed row of its index `v_1`.
        let mut hists = vec![
            StatsHistogramRow {
                table_id: SBTEST_TID,
                is_index: 0,
                hist_id: 2,
                distinct_count: 1000,
                version,
                null_count: 0,
                cm_sketch: Vec::new(),
                tot_col_size: count * 8,
                stats_ver: 2,
                correlation: 0.0,
                flag: 1,
                last_analyze_pos: None,
            },
            StatsHistogramRow {
                table_id: SBTEST_TID,
                is_index: 1,
                hist_id: 1,
                distinct_count: 1000,
                version,
                null_count: 0,
                cm_sketch: Vec::new(),
                tot_col_size: 0,
                stats_ver: 2,
                correlation: 0.0,
                flag: 1,
                last_analyze_pos: None,
            },
        ];
        if self.sbtest_tbl.find_index_by_id(2).is_some() {
            hists.push(StatsHistogramRow {
                table_id: SBTEST_TID,
                is_index: 0,
                hist_id: 4,
                distinct_count: 0,
                version,
                null_count: 0,
                cm_sketch: Vec::new(),
                tot_col_size: 0,
                stats_ver: 0,
                correlation: 0.0,
                flag: 0,
                last_analyze_pos: None,
            });
            hists.push(StatsHistogramRow {
                table_id: SBTEST_TID,
                is_index: 1,
                hist_id: 2,
                distinct_count: 1000,
                version,
                null_count: 0,
                cm_sketch: Vec::new(),
                tot_col_size: 0,
                stats_ver: 2,
                correlation: 0.0,
                flag: 1,
                last_analyze_pos: None,
            });
        }
        for hist in hists {
            let handle = if self.layout == Layout::Clustered {
                let mut enc = Vec::new();
                encode_key(
                    &loc,
                    &mut enc,
                    &[
                        new_int_datum(hist.table_id),
                        new_int_datum(hist.is_index),
                        new_int_datum(hist.hist_id),
                    ],
                )
                .unwrap();
                Handle::Common(Arc::new(new_common_handle(enc).unwrap()))
            } else {
                let h = Handle::Int(IntHandle(next_rowid));
                next_rowid += 1;
                h
            };
            encode_row(
                &mut pairs,
                &loc,
                &self.hist_tbl,
                &handle,
                &[1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13],
                &[
                    new_int_datum(hist.table_id),
                    new_int_datum(hist.is_index),
                    new_int_datum(hist.hist_id),
                    new_int_datum(hist.distinct_count),
                    new_int_datum(hist.null_count),
                    new_int_datum(hist.tot_col_size),
                    new_int_datum(0),
                    new_uint_datum(hist.version),
                    new_bytes_datum(hist.cm_sketch),
                    new_int_datum(hist.stats_ver),
                    new_int_datum(hist.flag),
                    new_float64_datum(hist.correlation),
                    Datum::default(),
                ],
            );
            if self.layout == Layout::NonClustered {
                let idx = &self.hist_tbl.indices.as_deref().unwrap()[0];
                write_idx(
                    &mut pairs,
                    &loc,
                    &self.hist_tbl,
                    idx,
                    &[
                        new_int_datum(hist.table_id),
                        new_int_datum(hist.is_index),
                        new_int_datum(hist.hist_id),
                    ],
                    &handle,
                );
            }
        }

        // 3. stats_buckets: col 2 (`k`) & idx 1 (`k_1`)
        let mut idx_lo = Vec::new();
        encode_key(&loc, &mut idx_lo, &[new_int_datum(1)]).unwrap();
        let mut idx_hi = Vec::new();
        encode_key(&loc, &mut idx_hi, &[new_int_datum(1000)]).unwrap();
        let bucket_count = (count as u64).saturating_sub(topn_k42_count) as i64;
        for b in [
            StatsBucketRow {
                table_id: SBTEST_TID,
                is_index: 0,
                hist_id: 2,
                bucket_id: 0,
                count: bucket_count,
                repeats: 5,
                lower_bound: Some(b"1".to_vec()),
                upper_bound: b"1000".to_vec(),
                ndv: 999,
            },
            StatsBucketRow {
                table_id: SBTEST_TID,
                is_index: 1,
                hist_id: 1,
                bucket_id: 0,
                count: bucket_count,
                repeats: 5,
                lower_bound: Some(idx_lo),
                upper_bound: idx_hi,
                ndv: 999,
            },
        ] {
            let handle = if self.layout == Layout::Clustered {
                let mut enc = Vec::new();
                encode_key(
                    &loc,
                    &mut enc,
                    &[
                        new_int_datum(b.table_id),
                        new_int_datum(b.is_index),
                        new_int_datum(b.hist_id),
                        new_int_datum(b.bucket_id),
                    ],
                )
                .unwrap();
                Handle::Common(Arc::new(new_common_handle(enc).unwrap()))
            } else {
                let h = Handle::Int(IntHandle(next_rowid));
                next_rowid += 1;
                h
            };
            encode_row(
                &mut pairs,
                &loc,
                &self.buckets_tbl,
                &handle,
                &[1, 2, 3, 4, 5, 6, 7, 8, 9],
                &[
                    new_int_datum(b.table_id),
                    new_int_datum(b.is_index),
                    new_int_datum(b.hist_id),
                    new_int_datum(b.bucket_id),
                    new_int_datum(b.count),
                    new_int_datum(b.repeats),
                    new_bytes_datum(b.upper_bound),
                    match b.lower_bound {
                        Some(v) => new_bytes_datum(v),
                        None => Datum::default(),
                    },
                    new_int_datum(b.ndv),
                ],
            );
            if self.layout == Layout::NonClustered {
                let idx = &self.buckets_tbl.indices.as_deref().unwrap()[0];
                write_idx(
                    &mut pairs,
                    &loc,
                    &self.buckets_tbl,
                    idx,
                    &[
                        new_int_datum(b.table_id),
                        new_int_datum(b.is_index),
                        new_int_datum(b.hist_id),
                        new_int_datum(b.bucket_id),
                    ],
                    &handle,
                );
            }
        }

        // 4. stats_top_n: k = 42 has a heavy TopN count (`topn_k42_count`)
        let mut col_topn_val = Vec::new();
        tidb_codec::number::encode_int(&mut col_topn_val, 42);
        let mut idx_topn_val = Vec::new();
        encode_key(&loc, &mut idx_topn_val, &[new_int_datum(42)]).unwrap();
        for t in [
            StatsTopNRow {
                table_id: SBTEST_TID,
                is_index: 0,
                hist_id: 2,
                value: col_topn_val,
                count: topn_k42_count,
            },
            StatsTopNRow {
                table_id: SBTEST_TID,
                is_index: 1,
                hist_id: 1,
                value: idx_topn_val,
                count: topn_k42_count,
            },
        ] {
            let handle = Handle::Int(IntHandle(next_rowid));
            next_rowid += 1;
            encode_row(
                &mut pairs,
                &loc,
                &self.topn_tbl,
                &handle,
                &[1, 2, 3, 4, 5],
                &[
                    new_int_datum(t.table_id),
                    new_int_datum(t.is_index),
                    new_int_datum(t.hist_id),
                    new_bytes_datum(t.value),
                    new_uint_datum(t.count),
                ],
            );
            let idx = &self.topn_tbl.indices.as_deref().unwrap()[0];
            write_idx(
                &mut pairs,
                &loc,
                &self.topn_tbl,
                idx,
                &[
                    new_int_datum(t.table_id),
                    new_int_datum(t.is_index),
                    new_int_datum(t.hist_id),
                ],
                &handle,
            );
        }

        pairs
    }
}

struct MockAcc;
impl GlobalVarAccessor for MockAcc {
    fn get_global_sys_var(&self, _: &str) -> Result<String, Error> {
        Ok(String::new())
    }
    fn set_global_sys_var_only(&mut self, _: &str, _: &str, _: bool) -> Result<(), Error> {
        Ok(())
    }
    fn get_tidb_table_value(&self, _: &str) -> Result<String, Error> {
        Ok(String::new())
    }
    fn set_tidb_table_value(&mut self, _: &str, _: &str, _: &str) -> Result<(), Error> {
        Ok(())
    }
}

struct SimpleIS {
    sbtest: Arc<TableInfo>,
}

impl InfoSchemaLookup for SimpleIS {
    fn table_by_name(&self, db: &CIStr, tbl: &CIStr) -> Result<Arc<TableInfo>, Error> {
        if db.l == "sbtest" && tbl.l == "sbtest1" {
            return Ok(Arc::clone(&self.sbtest));
        }
        Err(Error::plain(format!("unknown table {}.{}", db.o, tbl.o)))
    }
    fn table_by_id(&self, id: i64) -> Result<Option<Arc<TableInfo>>, Error> {
        if id == self.sbtest.id {
            return Ok(Some(Arc::clone(&self.sbtest)));
        }
        Ok(None)
    }
    fn schema_name_by_id(&self, id: i64) -> Option<CIStr> {
        if id == USER_DB_ID {
            Some(CIStr::new("sbtest"))
        } else {
            None
        }
    }
    fn schema_meta_version(&self) -> i64 {
        1
    }
    fn snapshot(&self) -> Arc<dyn InfoSchemaLookup> {
        Arc::new(SimpleIS {
            sbtest: Arc::clone(&self.sbtest),
        })
    }
}

fn new_vars() -> SessionVars {
    let mut vars = SessionVars::new(Box::new(MockAcc));
    vars.current_db = "sbtest".to_owned();
    vars.enable_prepared_plan_cache = true;
    vars.plan_cache_invalidation_on_fresh_stats = true;
    vars.state.stats_load_sync_wait = 500;
    vars
}

fn make_parts(
    vars: &SessionVars,
    is: &Arc<dyn InfoSchemaLookup>,
    domain: &Arc<Domain>,
    cache: Option<Arc<dyn tidb_sessionctx::context::InstancePlanCache>>,
    params: &[Datum],
) -> SessionPlanCtx {
    let ev = es::new_eval_context(vec![es::with_param_list(params)]);
    let expr_ctx = es::new_expr_context(vec![
        es::with_eval_ctx(ev),
        es::with_plan_cache_tracker(Arc::clone(&vars.stmt_ctx().plan_cache_tracker)),
        es::with_charset("utf8mb4".to_owned(), "utf8mb4_bin".to_owned()),
        es::with_default_collation_for_utf8mb4("utf8mb4_bin".to_owned()),
    ]);
    SessionPlanCtx {
        expr_ctx,
        refresh_expr_ctx: None,
        client: Some(Arc::new(MockClient)),
        has_dirty_content: Some(Arc::new(|_| false)),
        advise_txn_warmup: None,
        domain_info_schema: Some(Arc::clone(is)),
        instance_plan_cache: cache,
        privilege_manager: None,
        session_manager: None,
        domain_accessor: None,
        stats_handle: domain.stats_handle(),
        eval_subquery_first_row: None,
        plan_cache_stale_read: None,
    }
}

#[test]
fn cold_start_init_stats_lite_first_query_syncload_both_layouts() {
    let _guard = PLANNER_SYNCLOAD_TEST_LOCK.lock();

    for layout in [Layout::Clustered, Layout::NonClustered] {
        reset_max_tid_record_for_test();
        let ctrl = ControlRuntime::new().expect("ControlRuntime::new");
        let env = StatsEnv::new(layout);
        let store = MockMvccStore::new(100);
        // 100,000 rows total; k = 42 appears 15,000 times in TopN.
        store.put_snapshot(100, env.write_dataset(100, 100_000, 15_000));

        let domain = Arc::new(tidb_domain::new_domain(Arc::new(SharedMockStore(
            Arc::clone(&store),
        ))));
        domain.info_cache().insert(Arc::clone(&env.is), 100);
        domain.set_stats_lease(Some(Duration::from_secs(60)));

        let prev_lite = config::get_global_config().performance.lite_init_stats;
        config::update_global(|c| c.performance.lite_init_stats = true);
        ctrl.block_on(async {
            domain
                .load_and_update_stats_loop(&ctrl.handle())
                .expect("LoadAndUpdateStatsLoop");
            let sh = domain.stats_handle().unwrap();
            tokio::time::timeout(Duration::from_secs(5), sh.wait_init_stats_done())
                .await
                .expect("InitStatsLite done");
        });
        config::update_global(|c| c.performance.lite_init_stats = prev_lite);

        // Before first query: col 2 (`k`) and idx 1 (`k_1`) are NOT full-loaded yet!
        let sh = domain.stats_handle().unwrap();
        let before = sh.get_non_pseudo_physical_table_stats(SBTEST_TID).unwrap();
        assert!(before.get_col(2).is_none(), "layout={layout:?}");
        assert!(before.get_idx(1).is_none(), "layout={layout:?}");

        // First query hits CollectPredicateColumnsPoint -> RequestLoadStats -> SubLoadWorker -> SyncWaitStatsLoadPoint!
        let is_dyn: Arc<dyn InfoSchemaLookup> = Arc::new(SimpleIS {
            sbtest: Arc::clone(&env.sbtest_tbl),
        });
        let sql = "SELECT c FROM sbtest1 WHERE k = 42";
        let out = tidb_parser::parse(sql, &tidb_parser::ParseOptions::default()).unwrap();
        let mut stmt = out.stmts.into_iter().next().unwrap();
        let mut vars = new_vars();
        let mut node_w = new_node_w(&mut stmt);
        node_w.set_text(sql);
        let ret = PreprocessorReturn {
            info_schema: Some(tidb_planner::core::preprocess::InfoSchemaHandle(
                Arc::clone(&is_dyn),
            )),
            ..Default::default()
        };
        let (_, res) = preprocess(
            &mut vars,
            &mut node_w,
            vec![
                with_preprocessor_return(ret),
                with_domain_info_schema(Arc::clone(&is_dyn)),
            ],
        );
        res.expect("preprocess");

        let parts = make_parts(&vars, &is_dyn, &domain, None, &[]);
        let (plan, _names) =
            optimize_ast_node(&parts, &mut vars, &mut node_w, &*is_dyn).expect("optimize");

        // After first query: real histogram + TopN for col 2 & idx 1 were sync-loaded!
        let after = sh.get_non_pseudo_physical_table_stats(SBTEST_TID).unwrap();
        let col_k = after.get_col(2).expect("col k sync-loaded");
        assert!(col_k.is_full_load(), "layout={layout:?}");
        assert_eq!(col_k.histogram.len(), 1, "layout={layout:?}");
        assert_eq!(col_k.top_n.as_ref().unwrap().top_n()[0].count, 15_000);

        let idx_k1 = after.get_idx(1).expect("idx k_1 sync-loaded");
        assert!(idx_k1.is_full_load(), "layout={layout:?}");
        assert_eq!(idx_k1.histogram.len(), 1, "layout={layout:?}");
        assert_eq!(idx_k1.top_n.as_ref().unwrap().top_n()[0].count, 15_000);

        // And the physical plan's estimated row count reflects the real TopN (15,000), not pseudo (100)!
        let est_rows = plan.stats_info().expect("plan stats").row_count;
        assert!(
            (est_rows - 15_000.0).abs() < 1.0,
            "layout={layout:?}: expected estRows ~ 15000.0 from sync-loaded TopN, got {est_rows}"
        );

        // get_stats_table returns real non-pseudo stats with version 100.
        let pctx = parts.plan_ctx(&mut vars);
        let st = get_stats_table(&pctx, &env.sbtest_tbl, SBTEST_TID).unwrap();
        assert!(!st.hist_coll.pseudo);
        assert_eq!(st.version, 100);
        assert_eq!(st.hist_coll.realtime_count, 100_000);

        ctrl.block_on(async {
            domain.close().await;
        });
        ctrl.shutdown_timeout(Duration::from_secs(2));
    }
}

#[test]
fn simulated_analyze_idx_ver_update_invalidates_plan_cache_both_layouts() {
    let _guard = PLANNER_SYNCLOAD_TEST_LOCK.lock();

    for layout in [Layout::Clustered, Layout::NonClustered] {
        reset_max_tid_record_for_test();
        let ctrl = ControlRuntime::new().expect("ControlRuntime::new");
        let env = StatsEnv::new(layout);
        let store = MockMvccStore::new(100);
        store.put_snapshot(100, env.write_dataset(100, 100_000, 15_000));

        let domain = Arc::new(tidb_domain::new_domain(Arc::new(SharedMockStore(
            Arc::clone(&store),
        ))));
        domain.info_cache().insert(Arc::clone(&env.is), 100);
        domain.set_stats_lease(Some(Duration::from_millis(40)));

        let prev_lite = config::get_global_config().performance.lite_init_stats;
        config::update_global(|c| c.performance.lite_init_stats = true);
        ctrl.block_on(async {
            domain
                .load_and_update_stats_loop(&ctrl.handle())
                .expect("LoadAndUpdateStatsLoop");
            let sh = domain.stats_handle().unwrap();
            tokio::time::timeout(Duration::from_secs(5), sh.wait_init_stats_done())
                .await
                .expect("InitStatsLite done");
        });
        config::update_global(|c| c.performance.lite_init_stats = prev_lite);

        let sh = domain.stats_handle().unwrap();
        let is_dyn: Arc<dyn InfoSchemaLookup> = Arc::new(SimpleIS {
            sbtest: Arc::clone(&env.sbtest_tbl),
        });
        let cache: Arc<dyn tidb_sessionctx::context::InstancePlanCache> =
            Arc::new(new_instance_plan_cache(16 * 1024 * 1024, 32 * 1024 * 1024));

        let sql = "SELECT c FROM sbtest1 WHERE k = ?";
        let mut vars = new_vars();
        let params = vec![new_int_datum(42)];
        let prep_out = tidb_parser::parse(sql, &tidb_parser::ParseOptions::default()).unwrap();
        let prep_markers = prep_out.param_markers;
        let prep_stmt_ast = prep_out.stmts.into_iter().next().unwrap();
        let prep_parts = make_parts(&vars, &is_dyn, &domain, Some(Arc::clone(&cache)), &[]);
        let (mut pc_stmt, _, _) = {
            let mut pctx = prep_parts.plan_ctx(&mut vars);
            generate_plan_cache_stmt_with_ast(
                &mut pctx,
                true,
                sql,
                prep_stmt_ast,
                prep_markers,
                &*is_dyn,
                Some(&*is_dyn),
            )
            .expect("prepare")
        };

        // 1st EXECUTE (cold lite): computes stats_ver_hash=0 before syncload, sync-loads col k & idx k_1 (v100).
        vars.stmt_ctx_mut().reset();
        let param_exprs = tidb_planner::core::plan_cache::datums_to_const_exprs(&params);
        vars.found_in_plan_cache = false;
        let exec1_parts = make_parts(&vars, &is_dyn, &domain, Some(Arc::clone(&cache)), &params);
        get_plan_from_plan_cache(
            &exec1_parts,
            &mut vars,
            false,
            &*is_dyn,
            Some(&*is_dyn),
            &mut pc_stmt,
            &param_exprs,
            &mut |v, node, is| optimize_ast_node(&exec1_parts, v, node, is),
        )
        .expect("exec1");
        assert!(
            !vars.found_in_plan_cache,
            "layout={layout:?}: 1st execute is a cache miss"
        );
        assert_eq!(
            get_latest_version_from_stats_table(Some(&sh), &vars, &env.sbtest_tbl, SBTEST_TID),
            100,
            "layout={layout:?}"
        );

        // 2nd EXECUTE (warm at v100): populates cache key at stats_ver_hash=100.
        vars.stmt_ctx_mut().reset();
        vars.found_in_plan_cache = false;
        let exec2_parts = make_parts(&vars, &is_dyn, &domain, Some(Arc::clone(&cache)), &params);
        get_plan_from_plan_cache(
            &exec2_parts,
            &mut vars,
            false,
            &*is_dyn,
            Some(&*is_dyn),
            &mut pc_stmt,
            &param_exprs,
            &mut |v, node, is| optimize_ast_node(&exec2_parts, v, node, is),
        )
        .expect("exec2");
        let key_v100_stmt = pc_stmt.cache_key.clone();

        // 3rd EXECUTE: cache HIT at version 100!
        vars.stmt_ctx_mut().reset();
        vars.found_in_plan_cache = false;
        let exec2b_parts = make_parts(&vars, &is_dyn, &domain, Some(Arc::clone(&cache)), &params);
        get_plan_from_plan_cache(
            &exec2b_parts,
            &mut vars,
            false,
            &*is_dyn,
            Some(&*is_dyn),
            &mut pc_stmt,
            &param_exprs,
            &mut |v, node, is| optimize_ast_node(&exec2b_parts, v, node, is),
        )
        .expect("exec2b");
        assert!(
            vars.found_in_plan_cache,
            "layout={layout:?}: repeat execute at v100 must hit plan cache"
        );

        // Simulate ANALYZE TABLE bumping stats_meta.version 100 -> 200 via idx_ver!
        store.clear_scans();
        store.put_snapshot(200, env.write_dataset(200, 200_000, 30_000));
        store.set_latest_ts(200);

        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            let v =
                get_latest_version_from_stats_table(Some(&sh), &vars, &env.sbtest_tbl, SBTEST_TID);
            if v >= 200 {
                assert_eq!(v, 200, "layout={layout:?}");
                break;
            }
            assert!(
                Instant::now() < deadline,
                "layout={layout:?}: getLatestVersionFromStatsTable did not advance to 200 (still {v})"
            );
            std::thread::sleep(Duration::from_millis(20));
        }

        // Verify zero full scans of mysql.stats_meta during incremental idx_ver refresh.
        let meta_rec_prefix = tc::gen_table_record_prefix(STATS_META_TID).0;
        for (_, start, _) in store.scans.lock().iter() {
            assert_ne!(
                start, &meta_rec_prefix,
                "layout={layout:?}: must scan idx_ver, not full table"
            );
        }

        // Cache key changes with fresh stats version 200!
        vars.stmt_ctx_mut().reset();
        new_plan_cache_key(
            &mut vars,
            &mut pc_stmt,
            &PlanCacheKeyEnv {
                domain_is: Some(&*is_dyn),
                stats_handle: Some(&sh),
                domain_accessor: None,
            },
        )
        .unwrap();
        assert_ne!(
            key_v100_stmt, pc_stmt.cache_key,
            "layout={layout:?}: fresh stats version 200 must change PlanCacheKey"
        );

        // 4th EXECUTE: plan cache INVALIDATED by fresh stats (miss -> re-plan -> re-cache at v200)!
        vars.stmt_ctx_mut().reset();
        vars.found_in_plan_cache = false;
        let exec3_parts = make_parts(&vars, &is_dyn, &domain, Some(Arc::clone(&cache)), &params);
        get_plan_from_plan_cache(
            &exec3_parts,
            &mut vars,
            false,
            &*is_dyn,
            Some(&*is_dyn),
            &mut pc_stmt,
            &param_exprs,
            &mut |v, node, is| optimize_ast_node(&exec3_parts, v, node, is),
        )
        .expect("exec3");
        assert!(
            !vars.found_in_plan_cache,
            "layout={layout:?}: fresh stats must invalidate cached plan"
        );

        // 5th EXECUTE: cache HIT at version 200!
        vars.stmt_ctx_mut().reset();
        vars.found_in_plan_cache = false;
        let exec4_parts = make_parts(&vars, &is_dyn, &domain, Some(Arc::clone(&cache)), &params);
        get_plan_from_plan_cache(
            &exec4_parts,
            &mut vars,
            false,
            &*is_dyn,
            Some(&*is_dyn),
            &mut pc_stmt,
            &param_exprs,
            &mut |v, node, is| optimize_ast_node(&exec4_parts, v, node, is),
        )
        .expect("exec4");
        assert!(
            vars.found_in_plan_cache,
            "layout={layout:?}: 5th execute must hit refreshed plan cache entry"
        );

        ctrl.block_on(async {
            domain.close().await;
        });
        ctrl.shutdown_timeout(Duration::from_secs(2));
    }
}

#[test]
fn virtual_cols_timeout_pseudo_fallback_and_used_stats_info() {
    let _guard = PLANNER_SYNCLOAD_TEST_LOCK.lock();

    // 1. CollectDependingVirtualCols picks up direct virtual generated columns only.
    let mut vcol = (*make_col(3, 2, "vc", TypeLonglong, 0)).clone();
    vcol.generated_expr_string = "a + 1".to_owned();
    vcol.generated_stored = false;
    let mut deps = BTreeMap::new();
    deps.insert("a".to_owned(), ());
    vcol.dependences = Some(Box::new(deps));

    let mut stored_col = (*make_col(4, 3, "sc", TypeLonglong, 0)).clone();
    stored_col.generated_expr_string = "a + 2".to_owned();
    stored_col.generated_stored = true;
    let mut deps2 = BTreeMap::new();
    deps2.insert("a".to_owned(), ());
    stored_col.dependences = Some(Box::new(deps2));

    let tbl = Arc::new(TableInfo {
        id: 777,
        name: CIStr::new("tv"),
        state: StatePublic,
        columns: Some(vec![
            make_col(1, 0, "a", TypeLonglong, 0),
            make_col(2, 1, "b", TypeLonglong, 0),
            Arc::new(vcol),
            Arc::new(stored_col),
        ]),
        ..Default::default()
    });
    let mut map = HashMap::new();
    map.insert(777, Arc::clone(&tbl));
    let needed = vec![StatsLoadItem {
        table_item_id: TableItemID {
            table_id: 777,
            id: 1,
            is_index: false,
            is_sync_load_failed: false,
        },
        full_load: true,
    }];
    let vcols = collect_depending_virtual_cols(&map, &needed);
    assert_eq!(vcols.len(), 1);
    assert_eq!(vcols[0].table_item_id.id, 3);
    assert!(vcols[0].full_load);

    // 2. SyncWaitStatsLoad timeout honors StatsLoadPseudoTimeout (ON -> warning + skip plan cache; OFF -> error).
    let ctrl = ControlRuntime::new().expect("ControlRuntime::new");
    let env = StatsEnv::new(Layout::Clustered);
    let store = MockMvccStore::new(100);
    store.put_snapshot(100, env.write_dataset(100, 10_000, 500));
    let domain = Arc::new(tidb_domain::new_domain(Arc::new(SharedMockStore(
        Arc::clone(&store),
    ))));
    domain.info_cache().insert(Arc::clone(&env.is), 100);
    // Create stats handle + InitStatsLite WITHOUT starting SubLoadWorkers so sync-wait times out.
    domain.create_stats_handle().unwrap();
    let sh = domain.stats_handle().unwrap();
    ctrl.block_on(async {
        sh.init_stats_lite().await.unwrap();
    });

    let prev_pseudo_timeout = StatsLoadPseudoTimeout.load(Ordering::SeqCst);

    // 2a. Slow/unserved leader group: per-group deadline fires at or before statement timeout,
    //     logging "sync load took too long to return" and returning Ok(()) even when
    //     StatsLoadPseudoTimeout = false (matching Go DoChan timer semantics).
    StatsLoadPseudoTimeout.store(false, Ordering::SeqCst);
    {
        let mut vars = new_vars();
        let mut pctx = PlanCtx::new(&mut vars, es::new_expr_context(Vec::new()));
        pctx.stats_handle = Some(Arc::clone(&sh));
        let item = StatsLoadItem {
            table_item_id: TableItemID {
                table_id: SBTEST_TID,
                id: 2,
                is_index: false,
                is_sync_load_failed: false,
            },
            full_load: true,
        };
        request_load_stats(&mut pctx, &[item], 15).unwrap();
        sync_wait_stats_load(&mut pctx)
            .expect("leader group timeout logs and continues like Go DoChan");
        assert!(!pctx.vars.stmt_ctx().is_sync_stats_failed);
    }

    // 2b. Statement timeout firing strictly before an existing shared singleflight group's
    //     deadline honors StatsLoadPseudoTimeout (ON -> warning + skip plan cache; OFF -> error).
    let item_col = StatsLoadItem {
        table_item_id: TableItemID {
            table_id: SBTEST_TID,
            id: 2,
            is_index: false,
            is_sync_load_failed: false,
        },
        full_load: true,
    };
    let item_idx = StatsLoadItem {
        table_item_id: TableItemID {
            table_id: SBTEST_TID,
            id: 1,
            is_index: true,
            is_sync_load_failed: false,
        },
        full_load: true,
    };
    // Prime in-flight groups that outlive the whole test, so the shorter (15ms) statements below
    // always join them and hit the statement timeout. Logging the first timeout resolves a full
    // debug backtrace, which took more than 5s on a CI runner: a 5s group had expired by then, and
    // the next statement became the leader of a new group and returned Ok (as in 2a).
    {
        let mut leader_vars = new_vars();
        let mut leader_pctx = PlanCtx::new(&mut leader_vars, es::new_expr_context(Vec::new()));
        leader_pctx.stats_handle = Some(Arc::clone(&sh));
        request_load_stats(
            &mut leader_pctx,
            &[item_col.clone(), item_idx.clone()],
            600_000,
        )
        .unwrap();
    }

    // StatsLoadPseudoTimeout = true -> Ok(()), sets IsSyncStatsFailed & warning.
    StatsLoadPseudoTimeout.store(true, Ordering::SeqCst);
    {
        let mut vars = new_vars();
        let mut pctx = PlanCtx::new(&mut vars, es::new_expr_context(Vec::new()));
        pctx.stats_handle = Some(Arc::clone(&sh));
        request_load_stats(&mut pctx, &[item_col], 15).unwrap();
        sync_wait_stats_load(&mut pctx).expect("pseudo timeout fallback returns Ok");
        assert!(pctx.vars.stmt_ctx().is_sync_stats_failed);
        assert!(pctx.vars.stmt_ctx().warning_count() > 0);
    }

    // StatsLoadPseudoTimeout = false -> returns timeout error.
    StatsLoadPseudoTimeout.store(false, Ordering::SeqCst);
    {
        let mut vars = new_vars();
        let mut pctx = PlanCtx::new(&mut vars, es::new_expr_context(Vec::new()));
        pctx.stats_handle = Some(Arc::clone(&sh));
        request_load_stats(&mut pctx, &[item_idx], 15).unwrap();
        let err = sync_wait_stats_load(&mut pctx).unwrap_err();
        assert!(err.to_string().contains("sync load stats timeout"));
        assert!(pctx.vars.stmt_ctx().is_sync_stats_failed);
    }
    StatsLoadPseudoTimeout.store(prev_pseudo_timeout, Ordering::SeqCst);

    // 3. load_table_stats records PseudoVersion when lite stats are uninitialized, and real version
    //    (100) once full InitStats initializes column/index stats.
    {
        let mut vars = new_vars();
        let mut pctx = PlanCtx::new(&mut vars, es::new_expr_context(Vec::new()));
        pctx.stats_handle = Some(Arc::clone(&sh));
        tidb_planner::core::stats::load_table_stats(&pctx, &env.sbtest_tbl, SBTEST_TID).unwrap();
        let used = pctx
            .vars
            .stmt_ctx()
            .get_used_stats_info(false)
            .expect("UsedStatsInfo populated");
        let entry = used.get_used_info(SBTEST_TID).expect("sbtest1 recorded");
        let guard = entry.lock().unwrap();
        assert_eq!(guard.name, "sbtest1");
        assert_eq!(guard.version, tidb_statistics::table::PseudoVersion);
        assert_eq!(guard.realtime_count, 10_000);
    }
    ctrl.block_on(async {
        sh.init_stats(&env.is).await.unwrap();
    });
    {
        let mut vars = new_vars();
        let mut pctx = PlanCtx::new(&mut vars, es::new_expr_context(Vec::new()));
        pctx.stats_handle = Some(Arc::clone(&sh));
        tidb_planner::core::stats::load_table_stats(&pctx, &env.sbtest_tbl, SBTEST_TID).unwrap();
        let used = pctx
            .vars
            .stmt_ctx()
            .get_used_stats_info(false)
            .expect("UsedStatsInfo populated");
        let entry = used.get_used_info(SBTEST_TID).expect("sbtest1 recorded");
        let guard = entry.lock().unwrap();
        assert_eq!(guard.name, "sbtest1");
        assert_eq!(guard.version, 100);
        assert_eq!(guard.realtime_count, 10_000);
    }

    ctrl.block_on(async {
        domain.close().await;
    });
    ctrl.shutdown_timeout(Duration::from_secs(2));
}

#[test]
fn explain_records_used_stats_pseudo_partial_and_full() {
    let _guard = PLANNER_SYNCLOAD_TEST_LOCK.lock();
    let env = StatsEnv::new(Layout::Clustered);
    let pairs = env.write_dataset(100, 10_000, 5_000);
    let store = MockMvccStore::new(100);
    store.put_snapshot(100, pairs);
    let ctrl = tidb_runtime::ControlRuntime::new().unwrap();
    let domain = Arc::new(tidb_domain::new_domain(Arc::new(SharedMockStore(
        Arc::clone(&store),
    ))));
    domain.info_cache().insert(Arc::clone(&env.is), 100);
    let is_lookup: Arc<dyn InfoSchemaLookup> = Arc::new(SimpleIS {
        sbtest: Arc::clone(&env.sbtest_tbl),
    });

    let run_explain = |stats_handle: Option<Arc<tidb_statistics::handle::Handle>>,
                       sync_wait_ms: i64|
     -> (Vec<Vec<String>>, Option<u64>, String) {
        let mut vars = new_vars();
        vars.state.stats_load_sync_wait = sync_wait_ms;
        let sql = "EXPLAIN SELECT k FROM sbtest1 WHERE k = 42";
        let mut parsed = tidb_parser::parse(sql, &Default::default()).unwrap();
        let mut node = new_node_w(&mut parsed.stmts[0]);
        node.set_text(sql);
        let mut parts = make_parts(&vars, &is_lookup, &domain, None, &[]);
        parts.stats_handle = stats_handle;
        let mut ctx = parts.plan_ctx(&mut vars);
        let (plan, _) =
            tidb_planner::optimize::optimize_stmt(&mut ctx, &mut node, is_lookup.as_ref(), None)
                .unwrap();
        let tidb_planner::optimize::OptimizedPlan::Physical(phys) = plan else {
            panic!("expected physical Explain plan");
        };
        let explain = phys
            .as_any()
            .downcast_ref::<tidb_planner::core::common_plans::Explain>()
            .expect("Explain plan");
        let rows = explain.render_result(&ctx).unwrap();
        let (ver, fmt) = ctx
            .vars
            .stmt_ctx()
            .get_used_stats_info(false)
            .and_then(|u| u.get_used_info(SBTEST_TID))
            .map(|e| {
                let g = e.lock().unwrap();
                (Some(g.version), g.format_for_explain())
            })
            .unwrap_or((None, String::new()));
        (rows, ver, fmt)
    };

    // 1. Pseudo stats (no stats handle): EXPLAIN shows stats:pseudo and records version 0.
    let (rows, ver, fmt) = run_explain(None, 0);
    assert_eq!(ver, Some(tidb_statistics::table::PseudoVersion));
    assert_eq!(fmt, "stats:pseudo");
    let joined: String = rows
        .iter()
        .map(|r| r.join(" | "))
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        joined.contains("stats:pseudo"),
        "expected stats:pseudo in EXPLAIN:\n{joined}"
    );

    // 2. Index-only InitStats with sync_wait=0 (index k_1 full-loaded, column k still allEvicted):
    //    real version (100), EXPLAIN shows `stats:partial[k:allEvicted]`.
    domain.create_stats_handle().unwrap();
    let sh = domain.stats_handle().unwrap();
    ctrl.block_on(async {
        sh.init_stats(&env.is).await.unwrap();
    });
    let (rows, ver, fmt) = run_explain(Some(Arc::clone(&sh)), 0);
    assert_eq!(ver, Some(100));
    assert_eq!(
        fmt, "stats:partial[k:allEvicted]",
        "expected stats:partial[k:allEvicted] from FormatForExplain, got {fmt:?}"
    );
    let joined: String = rows
        .iter()
        .map(|r| r.join(" | "))
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        joined.contains("stats:partial[k:allEvicted]"),
        "expected stats:partial[k:allEvicted] in EXPLAIN:\n{joined}"
    );

    // 3. Start SubLoadWorkers via LoadAndUpdateStatsLoop and run with sync_wait=500:
    //    syncload fills column k -> real version (100), no stats:pseudo or stats:partial.
    domain.set_stats_lease(Some(Duration::from_secs(60)));
    let prev_lite = config::get_global_config().performance.lite_init_stats;
    config::update_global(|c| c.performance.lite_init_stats = false);
    ctrl.block_on(async {
        domain
            .load_and_update_stats_loop(&ctrl.handle())
            .expect("LoadAndUpdateStatsLoop");
        let sh2 = domain.stats_handle().unwrap();
        tokio::time::timeout(Duration::from_secs(5), sh2.wait_init_stats_done())
            .await
            .expect("InitStats done");
    });
    config::update_global(|c| c.performance.lite_init_stats = prev_lite);
    let sh = domain.stats_handle().unwrap();
    let (rows, ver, fmt) = run_explain(Some(Arc::clone(&sh)), 500);
    assert_eq!(ver, Some(100));
    assert_eq!(fmt, "");
    let joined: String = rows
        .iter()
        .map(|r| r.join(" | "))
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        !joined.contains("stats:pseudo") && !joined.contains("stats:partial"),
        "expected full stats (no pseudo/partial tag) in EXPLAIN:\n{joined}"
    );

    ctrl.block_on(async {
        domain.close().await;
    });
    ctrl.shutdown_timeout(Duration::from_secs(2));
}

/// After ANALYZE, `mysql.stats_histograms` holds a zero placeholder row for a virtual generated
/// column (`stats_ver` 0, NDV 0, no NULLs). Go v8.5.8 loads it as a column that exists but is not
/// analyzed; the predicate on it triggers a sync load that installs an empty column
/// (`statistics.EmptyColumn`, status unInitialized), so `EXPLAIN` over the index on the column
/// prints `stats:partial[v:unInitialized]`, not `stats:partial[v:missing]`.
#[test]
fn explain_over_an_indexed_virtual_column_reports_it_uninitialized() {
    let _guard = PLANNER_SYNCLOAD_TEST_LOCK.lock();
    let env = StatsEnv::with_sbtest(Layout::Clustered, build_sbtest_table_with_virtual_column());
    let store = MockMvccStore::new(100);
    store.put_snapshot(100, env.write_dataset(100, 10_000, 5_000));
    let ctrl = tidb_runtime::ControlRuntime::new().unwrap();
    let domain = Arc::new(tidb_domain::new_domain(Arc::new(SharedMockStore(
        Arc::clone(&store),
    ))));
    domain.info_cache().insert(Arc::clone(&env.is), 100);
    let is_lookup: Arc<dyn InfoSchemaLookup> = Arc::new(SimpleIS {
        sbtest: Arc::clone(&env.sbtest_tbl),
    });

    // Start the stats workers (InitStats + SubLoadWorkers) as the server does.
    domain.set_stats_lease(Some(Duration::from_secs(60)));
    ctrl.block_on(async {
        domain
            .load_and_update_stats_loop(&ctrl.handle())
            .expect("LoadAndUpdateStatsLoop");
        let sh = domain.stats_handle().unwrap();
        tokio::time::timeout(Duration::from_secs(5), sh.wait_init_stats_done())
            .await
            .expect("InitStats done");
    });
    let sh = domain.stats_handle().unwrap();

    let mut vars = new_vars();
    vars.state.stats_load_sync_wait = 500;
    let sql = "EXPLAIN SELECT k FROM sbtest1 WHERE v = 43";
    let mut parsed = tidb_parser::parse(sql, &Default::default()).unwrap();
    let mut node = new_node_w(&mut parsed.stmts[0]);
    node.set_text(sql);
    let mut parts = make_parts(&vars, &is_lookup, &domain, None, &[]);
    parts.stats_handle = Some(Arc::clone(&sh));
    let mut ctx = parts.plan_ctx(&mut vars);
    let (plan, _) =
        tidb_planner::optimize::optimize_stmt(&mut ctx, &mut node, is_lookup.as_ref(), None)
            .unwrap();
    let tidb_planner::optimize::OptimizedPlan::Physical(phys) = plan else {
        panic!("expected physical Explain plan");
    };
    let explain = phys
        .as_any()
        .downcast_ref::<tidb_planner::core::common_plans::Explain>()
        .expect("Explain plan");
    let rows = explain.render_result(&ctx).unwrap();
    let joined: String = rows
        .iter()
        .map(|r| r.join(" | "))
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        joined.contains("v_1") && joined.contains("stats:partial[v:unInitialized]"),
        "expected an index range over v_1 with stats:partial[v:unInitialized]:\n{joined}"
    );

    ctrl.block_on(async {
        domain.close().await;
    });
    ctrl.shutdown_timeout(Duration::from_secs(2));
}
