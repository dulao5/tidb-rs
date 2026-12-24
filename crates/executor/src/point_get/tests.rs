//! Tests of the point get executor over an in-memory snapshot: the builder (snapshot and
//! its options, the checks before it), `Next` (handle path, a missing row, defaults of added
//! columns, the stubs), `Init` on reuse, the shared field types (N13).

use std::collections::HashMap;
use std::sync::Arc;

use parking_lot::Mutex;
use tidb_base::Error;
use tidb_base::blocked::blocked_by;
use tidb_chunk::chunk::Chunk;
use tidb_expression::Column;
use tidb_expression::schema::new_schema;
use tidb_kv::context::Context;
use tidb_kv::error::ErrNotExist;
use tidb_kv::key::{Handle, IntHandle, Key};
use tidb_kv::kv::Iterator as KvIterator;
use tidb_kv::kv::{
    BatchGetOption, BatchGetter, GetOption, Getter, KvFuture, OptionValue, Retriever, Snapshot,
    ValueEntry,
};
use tidb_kv::option as kvopt;
use tidb_model::{IndexInfo, TableInfo};
use tidb_tablecodec::rowcodec::Encoder;
use tidb_tablecodec::tablecodec;
use tidb_types::datum::Datum;

use super::*;
use crate::adapter::TelemetryInfo;
use crate::adapter::tests::MockSession;
use crate::builder::new_executor_builder;
use crate::exec::ExecCtx;
use crate::internal::exec::executor as exec;

/// A snapshot over a map; records the keys read and the options set.
#[derive(Default)]
pub(crate) struct MemSnapshot {
    pub data: HashMap<Vec<u8>, Vec<u8>>,
    pub gets: Mutex<Vec<Vec<u8>>>,
    pub options: Mutex<Vec<isize>>,
    pub replica_reads: Mutex<Vec<kvopt::ReplicaReadType>>,
    pub match_labels: Mutex<Vec<Vec<tikv_client::proto::metapb::StoreLabel>>>,
    pub read_timeouts: Mutex<Vec<u64>>,
    pub runtime_stats: Mutex<Option<Arc<SnapshotRuntimeStats>>>,
    pub process_time_ns: std::sync::atomic::AtomicI64,
}

impl Getter for MemSnapshot {
    fn get<'a>(
        &'a self,
        _: &'a Context,
        k: &'a Key,
        _: &'a [GetOption],
    ) -> KvFuture<'a, ValueEntry> {
        self.gets.lock().push(k.0.clone());
        let proc_ns = self
            .process_time_ns
            .load(std::sync::atomic::Ordering::Relaxed);
        if proc_ns > 0
            && let Some(stats) = self.runtime_stats.lock().as_ref()
        {
            stats.record_time_detail(tidb_execdetails::clientgo::TimeDetail {
                process_time: proc_ns,
                ..Default::default()
            });
        }
        let v = self.data.get(&k.0).cloned();
        Box::pin(async move {
            match v {
                Some(value) => Ok(ValueEntry {
                    value,
                    commit_ts: 0,
                }),
                None => Err(ErrNotExist.clone()),
            }
        })
    }
}
impl Retriever for MemSnapshot {
    fn iter<'a: 'f, 'f>(
        &'a self,
        _: &'f Key,
        _: &'f Key,
    ) -> KvFuture<'f, Box<dyn KvIterator + 'a>> {
        unimplemented!()
    }
    fn iter_reverse<'a: 'f, 'f>(
        &'a self,
        _: &'f Key,
        _: &'f Key,
    ) -> KvFuture<'f, Box<dyn KvIterator + 'a>> {
        unimplemented!()
    }
}
impl BatchGetter for MemSnapshot {
    fn batch_get<'a>(
        &'a self,
        _: &'a Context,
        _: &'a [Key],
        _: &'a [BatchGetOption],
    ) -> KvFuture<'a, HashMap<Vec<u8>, ValueEntry>> {
        unimplemented!()
    }
}
impl Snapshot for MemSnapshot {
    fn set_option(&self, opt: isize, val: OptionValue) {
        self.options.lock().push(opt);
        if opt == kvopt::ReplicaRead
            && let Some(&rr) = val.downcast_ref::<kvopt::ReplicaReadType>()
        {
            self.replica_reads.lock().push(rr);
        } else if opt == kvopt::MatchStoreLabels
            && let Some(labels) = val.downcast_ref::<Vec<tikv_client::proto::metapb::StoreLabel>>()
        {
            self.match_labels.lock().push(labels.clone());
        } else if opt == kvopt::TiKVClientReadTimeout
            && let Some(&ms) = val.downcast_ref::<u64>()
        {
            self.read_timeouts.lock().push(ms);
        } else if opt == kvopt::CollectRuntimeStats {
            if let Some(stats) = val.downcast_ref::<Option<Arc<SnapshotRuntimeStats>>>() {
                *self.runtime_stats.lock() = stats.clone();
            } else if let Some(stats) = val.downcast_ref::<Arc<SnapshotRuntimeStats>>() {
                *self.runtime_stats.lock() = Some(Arc::clone(stats));
            }
        }
    }
}

/// t(id BIGINT PRIMARY KEY (the int handle), c VARCHAR(10), d INT DEFAULT 7 added later,
/// v INT AS (d + 1) VIRTUAL, u INT UNIQUE KEY).
const TABLE: &str = r#"{"id":100,"name":{"O":"t","L":"t"},"charset":"utf8mb4","collate":"utf8mb4_bin","pk_is_handle":true,"state":5,"version":5,
"cols":[
 {"id":1,"name":{"O":"id","L":"id"},"offset":0,"type":{"Tp":8,"Flag":3,"Flen":20,"Decimal":0,"Charset":"binary","Collate":"binary"},"state":5,"version":2},
 {"id":2,"name":{"O":"c","L":"c"},"offset":1,"type":{"Tp":15,"Flag":0,"Flen":10,"Decimal":0,"Charset":"utf8mb4","Collate":"utf8mb4_bin"},"state":5,"version":2},
 {"id":3,"name":{"O":"d","L":"d"},"offset":2,"origin_default":"7","default":"7","type":{"Tp":3,"Flag":0,"Flen":11,"Decimal":0,"Charset":"binary","Collate":"binary"},"state":5,"version":2},
 {"id":4,"name":{"O":"v","L":"v"},"offset":3,"generated_expr_string":"`d` + 1","generated_stored":false,"type":{"Tp":3,"Flag":0,"Flen":11,"Decimal":0,"Charset":"binary","Collate":"binary"},"state":5,"version":2},
 {"id":5,"name":{"O":"u","L":"u"},"offset":4,"type":{"Tp":3,"Flag":4,"Flen":11,"Decimal":0,"Charset":"binary","Collate":"binary"},"state":5,"version":2}],
"index_info":[
 {"id":1,"idx_name":{"O":"PRIMARY","L":"primary"},"idx_cols":[{"name":{"O":"id","L":"id"},"offset":0,"length":-1}],"is_unique":true,"is_primary":true,"state":5},
 {"id":2,"idx_name":{"O":"u","L":"u"},"idx_cols":[{"name":{"O":"u","L":"u"},"offset":4,"length":-1}],"is_unique":true,"state":5}]}"#;

fn table() -> Arc<TableInfo> {
    let mut t = TableInfo::default();
    t.unmarshal_json(TABLE.as_bytes()).unwrap();
    Arc::new(t)
}

fn tweak(f: impl FnOnce(&mut TableInfo)) -> Arc<TableInfo> {
    let mut t = TableInfo::clone(&table());
    f(&mut t);
    Arc::new(t)
}

/// The plan schema of the public columns at `offs` (Go's `colInfoToColumn`). The virtual
/// column `v` stands for `d` (its expression reads `d`'s schema column).
fn plan(tbl: &Arc<TableInfo>, offs: &[usize], handle: i64) -> PointGetPlan {
    let cols = tbl.columns.as_deref().unwrap();
    let mk = |i: usize, o: usize| Column {
        ret_type: Arc::new(cols[o].field_type.clone()),
        id: cols[o].id,
        unique_id: 10 + i as i64,
        index: i as isize,
        ..Column::default()
    };
    let schema = new_schema(
        offs.iter()
            .enumerate()
            .map(|(i, &o)| {
                let mut c = mk(i, o);
                if o == 3 {
                    let d = offs.iter().position(|&x| x == 2).expect("v needs d");
                    c.virtual_expr = Some(Arc::new(tidb_expression::expression::Expr::Column(mk(
                        d, 2,
                    ))));
                }
                Arc::new(c)
            })
            .collect(),
    );
    let mut p = PointGetPlan {
        schema,
        tbl_info: Arc::clone(tbl),
        handle: Some(Handle::Int(IntHandle(handle))),
        columns: cols.to_vec().into(),
        ..PointGetPlan::default()
    };
    p.set_id(7);
    p
}

/// The stored row of handle `h` (row format v2): only `c` (d was added later).
fn snapshot_with_row(tbl_id: i64, h: i64, c: &str) -> MemSnapshot {
    let mut enc = Encoder::default();
    enc.enable = true;
    let mut d = Datum::default();
    d.set_string(c.as_bytes().to_vec(), "utf8mb4_bin".to_owned());
    let val = tablecodec::encode_row(None, &[d], &[2], None, Some(&mut enc)).unwrap();
    let key = tablecodec::encode_row_key_with_handle(tbl_id, &Handle::Int(IntHandle(h)));
    let mut s = MemSnapshot::default();
    s.data.insert(key.0, val);
    s
}

async fn build(s: &mut MockSession, p: PointGetPlan) -> Result<Box<dyn Executor>, Error> {
    let mut b = new_executor_builder(s, None, Arc::new(TelemetryInfo::default()));
    let plan: crate::glue::Plan = Arc::new(p);
    let e = b.build(s, Some(&plan)).await;
    match b.err {
        Some(err) => Err(err),
        None => Ok(e.expect("built")),
    }
}

async fn rows(e: &mut dyn Executor, s: &MockSession) -> Vec<Vec<Datum>> {
    let ctx = ExecCtx::new(s.vars.stmt_ctx_arc());
    exec::open(&ctx, e).await.unwrap();
    let mut out = Vec::new();
    let mut chk: Chunk = exec::new_first_chunk(e);
    loop {
        exec::next(&ctx, e, &mut chk).await.unwrap();
        if chk.num_rows() == 0 {
            break;
        }
        let fts: Vec<_> = e.ret_field_types().iter().map(|f| (**f).clone()).collect();
        for r in 0..chk.num_rows() {
            out.push(chk.get_row(r).get_datum_row(&fts));
        }
    }
    exec::close(e).await.unwrap();
    out
}

fn ints(r: &[Datum]) -> Vec<String> {
    r.iter()
        .map(|d| {
            if d.is_null() {
                "NULL".to_owned()
            } else {
                String::from_utf8_lossy(&d.to_string().unwrap()).into_owned()
            }
        })
        .collect()
}

#[tokio::test]
async fn reads_the_row_of_an_int_handle() {
    let tbl = table();
    let snap = Arc::new(snapshot_with_row(100, 5, "x"));
    let mut s = MockSession::new(u64::MAX);
    s.snapshot = Some(Arc::clone(&snap) as Arc<dyn Snapshot>);
    let mut e = build(&mut s, plan(&tbl, &[0, 1, 2], 5)).await.unwrap();
    let got = rows(e.as_mut(), &s).await;
    // id from the handle, c from the row, d (added column) from its origin default.
    assert_eq!(got.len(), 1);
    assert_eq!(ints(&got[0]), ["5", "x", "7"]);
    // One read, of the record key of (100, 5).
    let key = tablecodec::encode_row_key_with_handle(100, &Handle::Int(IntHandle(5)));
    assert_eq!(*snap.gets.lock(), vec![key.0]);
    // getSnapshot's options, then Close's CollectRuntimeStats reset is not set (no stats).
    let opts = snap.options.lock().clone();
    for o in [
        kvopt::ReadReplicaScope,
        kvopt::TaskID,
        kvopt::TiKVClientReadTimeout,
        kvopt::ResourceGroupName,
        kvopt::ExplicitRequestSourceType,
        kvopt::ResourceGroupTagger,
    ] {
        assert!(opts.contains(&o), "option {o} not set: {opts:?}");
    }
    assert!(!opts.contains(&kvopt::MatchStoreLabels));
    assert!(
        s.vars
            .stmt_ctx()
            .is_tikv
            .load(std::sync::atomic::Ordering::SeqCst)
    );
}

#[tokio::test]
async fn a_missing_row_gives_no_rows() {
    let tbl = table();
    let mut s = MockSession::new(u64::MAX);
    s.snapshot = Some(Arc::new(snapshot_with_row(100, 5, "x")));
    let mut e = build(&mut s, plan(&tbl, &[0, 1], 6)).await.unwrap();
    assert!(rows(e.as_mut(), &s).await.is_empty());
}

#[tokio::test]
async fn reinit_reads_the_new_handle_and_fills_virtual_columns() {
    let tbl = table();
    let mut snap = snapshot_with_row(100, 5, "x");
    let other = snapshot_with_row(100, 9, "y");
    snap.data.extend(other.data);
    let mut s = MockSession::new(u64::MAX);
    s.snapshot = Some(Arc::new(snap));
    let mut e = build(&mut s, plan(&tbl, &[3, 0, 1, 2], 5)).await.unwrap();
    // v (virtual, = d) is filled after the decode.
    assert_eq!(ints(&rows(e.as_mut(), &s).await[0]), ["7", "5", "x", "7"]);

    // ExecStmt.PointGet's reuse at MaxTS: Init with the next execution's plan.
    let p2: crate::glue::Plan = Arc::new(plan(&tbl, &[3, 0, 1, 2], 9));
    e.as_point_get().unwrap().init(&mut s, &p2).unwrap();
    assert_eq!(ints(&rows(e.as_mut(), &s).await[0]), ["7", "9", "y", "7"]);
    assert!(!e.as_point_get().unwrap().is_partitioned());
}

#[test]
fn init_shares_the_schema_field_types() {
    let tbl = table();
    let mut s = MockSession::new(u64::MAX);
    let p = plan(&tbl, &[0, 3, 2], 5);
    let mut e = PointGetExecutor::new(&mut s, &p, None);
    e.init(&mut s, &p);
    // The virtual column's type is the schema column's own (N13: shared, not copied).
    assert_eq!(e.virtual_column_index, vec![1]);
    assert!(Arc::ptr_eq(
        &e.virtual_column_ret_field_types[0],
        &p.schema.columns[1].ret_type
    ));
    // So are the executor's result field types.
    assert!(Arc::ptr_eq(
        &e.ret_field_types()[2],
        &p.schema.columns[2].ret_type
    ));
}

#[tokio::test]
async fn locks_and_unported_paths_stop_at_their_blocks() {
    let tbl = table();
    let mut s = MockSession::new(u64::MAX);
    s.snapshot = Some(Arc::new(MemSnapshot::default()));

    // SELECT ... FOR UPDATE: the write path.
    let mut p = plan(&tbl, &[0], 5);
    p.lock = true;
    let err = build(&mut s, p).await.err().unwrap();
    assert_eq!(blocked_by(&err), Some("X"));

    // Partitioned table with global unique index: PointGetExecutor preserves the L1 global-index
    // read path (tested by govec_fastplan_uidx); SQL global-index queries are gated in the planner.
    let pt = tweak(|t| {
        t.partition = Some(Box::new(tidb_model::PartitionInfo {
            enable: true,
            ..Default::default()
        }))
    });
    let mut gp = plan(&pt, &[0], 5);
    let mut gidx = (*pt.indices.as_ref().unwrap()[1]).clone();
    gidx.global = true;
    gp.index_info = Some(Arc::new(gidx));
    assert!(build(&mut s, gp).await.is_ok());

    // Cached table with no InfoSchema attached: Go `getCacheTable` reports ErrTableNotExists.
    let ct = tweak(|t| t.table_cache_status_type = tidb_model::TableCacheStatusEnable);
    let err = build(&mut s, plan(&ct, &[0], 5)).await.err().unwrap();
    assert!(
        tidb_infoschema::error::ErrTableNotExists.equal(&err),
        "expected ErrTableNotExists without InfoSchema, got {err}"
    );

    // Local temporary table under tidb_snapshot: Go's error.
    let lt = tweak(|t| t.temp_table_type = tidb_model::TempTableLocal);
    s.vars.snapshot_ts = 1;
    let err = build(&mut s, plan(&lt, &[0], 5)).await.err().unwrap();
    assert_eq!(
        err.to_string(),
        "can not read local temporary table when 'tidb_snapshot' is set"
    );
    s.vars.snapshot_ts = 0;
}

/// A unique index point get (`u = 3`): the index key, the handle in the index value, the row;
/// no index entry; an index entry without its row (the inconsistency error).
#[tokio::test]
async fn unique_index_point_get() {
    let tbl = table();
    let idx = Arc::clone(&tbl.indices.as_ref().unwrap()[1]);
    let mut d = Datum::default();
    d.set_int64(3);
    let mut enc_d = Vec::new();
    tidb_codec::encode_key(&tidb_base::gostd::time::utc(), &mut enc_d, &[d.clone()]).unwrap();
    let idx_key = tablecodec::encode_index_seek_key(100, 2, &enc_d).0;
    let idx_val =
        tablecodec::encode_handle_in_unique_index_value(&Handle::Int(IntHandle(5)), false);
    let row_key = tablecodec::encode_row_key_with_handle(100, &Handle::Int(IntHandle(5))).0;
    let mk_plan = || {
        let mut p = plan(&tbl, &[0, 1], 0);
        p.handle = None;
        p.index_info = Some(Arc::clone(&idx));
        p.index_values = vec![d.clone()];
        p
    };
    async fn run(
        snap: MemSnapshot,
        p: PointGetPlan,
    ) -> (MockSession, Result<Vec<Vec<Datum>>, Error>, Vec<Vec<u8>>) {
        let snap = Arc::new(snap);
        let mut s = MockSession::new(u64::MAX);
        s.snapshot = Some(Arc::clone(&snap) as Arc<dyn Snapshot>);
        let s = &mut s;
        let mut e = build(s, p).await.unwrap();
        let ctx = ExecCtx::new(s.vars.stmt_ctx_arc());
        exec::open(&ctx, e.as_mut()).await.unwrap();
        let mut chk = exec::new_first_chunk(e.as_ref());
        let res = exec::next(&ctx, e.as_mut(), &mut chk).await.map(|()| {
            let fts = [
                tidb_types::field_type::new_field_type(tidb_base::mysql::TypeLonglong),
                tidb_types::field_type::new_field_type(tidb_base::mysql::TypeVarchar),
            ];
            (0..chk.num_rows())
                .map(|i| chk.get_row(i).get_datum_row(&fts))
                .collect()
        });
        drop(e);
        let gets = snap.gets.lock().clone();
        (std::mem::replace(s, MockSession::new(u64::MAX)), res, gets)
    }

    // The index entry and the row.
    let mut snap = snapshot_with_row(100, 5, "x");
    snap.data.insert(idx_key.clone(), idx_val.clone());
    let (s, rows, gets) = run(snap, mk_plan()).await;
    let rows = rows.unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0][0].get_int64(), 5);
    assert_eq!(rows[0][1].get_string(), b"x");
    assert_eq!(gets, [idx_key.clone(), row_key.clone()]);
    assert_eq!(s.vars.stmt_ctx().index_names(), ["t:u"]);

    // No index entry: no row, the row key is not read.
    let (_, rows, gets) = run(MemSnapshot::default(), mk_plan()).await;
    assert!(rows.unwrap().is_empty());
    assert_eq!(gets, std::slice::from_ref(&idx_key));

    // The index entry without its row: Go's ReportLookupInconsistent error.
    let mut snap = MemSnapshot::default();
    snap.data.insert(idx_key.clone(), idx_val);
    let (_, rows, gets) = run(snap, mk_plan()).await;
    let err = rows.unwrap_err();
    assert_eq!(
        err.to_string(),
        "[executor:8133]data inconsistency in table: t, index: u, index-count:1 != record-count:0"
    );
    assert_eq!(gets, [idx_key, row_key]);
}

#[test]
fn phys_id_and_partition_names() {
    let tbl = table();
    assert_eq!(get_phys_id(&tbl, None), 100);
    let pi: tidb_model::PartitionInfo = tidb_model::PartitionInfo {
        enable: true,
        definitions: Some(vec![
            tidb_model::PartitionDefinition {
                id: 101,
                name: CIStr::new("p0"),
                ..Default::default()
            },
            tidb_model::PartitionDefinition {
                id: 102,
                name: CIStr::new("p1"),
                ..Default::default()
            },
        ]),
        ..Default::default()
    };
    let pt = tweak(|t| t.partition = Some(Box::new(pi.clone())));
    assert_eq!(get_phys_id(&pt, Some(1)), 102);
    assert!(match_partition_names(102, &[], &pi));
    assert!(match_partition_names(102, &[CIStr::new("P1")], &pi));
    assert!(!match_partition_names(102, &[CIStr::new("p0")], &pi));
    assert!(!match_partition_names(103, &[CIStr::new("p0")], &pi));
}

#[test]
fn runtime_stats_with_snapshot() {
    let mut a = RuntimeStatsWithSnapshot::default();
    assert_eq!(a.string(), "");
    assert_eq!(a.tp(), TpRuntimeStatsWithSnapshot);
    let b = RuntimeStatsWithSnapshot {
        snapshot_runtime_stats: Some(Arc::new(SnapshotRuntimeStats::new())),
    };
    a.merge(&b);
    assert!(a.snapshot_runtime_stats.is_some());
    let c = a.clone_stats();
    assert!(
        c.as_any()
            .downcast_ref::<RuntimeStatsWithSnapshot>()
            .unwrap()
            .snapshot_runtime_stats
            .is_some()
    );
}

#[test]
fn index_info_is_shared() {
    let tbl = table();
    let idx: &Arc<IndexInfo> = &tbl.indices.as_ref().unwrap()[1];
    let mut p = plan(&tbl, &[0], 1);
    p.index_info = Some(Arc::clone(idx));
    assert!(Arc::ptr_eq(p.index_info.as_ref().unwrap(), idx));
}

#[test]
fn verify_txn_scope_uses_distsql_and_blocks_on_placement_bundle() {
    struct MockMetaIS {
        bundle_for: Option<i64>,
    }
    impl tidb_sessionctx::expropt::MetaOnlyInfoSchema for MockMetaIS {
        fn schema_meta_version(&self) -> i64 {
            1
        }
        fn as_any(&self) -> &dyn std::any::Any {
            self
        }
    }
    impl tidb_infoschema::context::MetaOnlyInfoSchema for MockMetaIS {
        fn placement_bundle_by_physical_table_id(
            &self,
            id: i64,
        ) -> Option<Arc<tidb_infoschema::placement::Bundle>> {
            (self.bundle_for == Some(id)).then(|| {
                Arc::new(tidb_infoschema::placement::Bundle {
                    policy_id: 1,
                    ids: vec![id],
                })
            })
        }
    }

    let tbl = table();
    let mut s = MockSession::new(1);
    let mut exec = PointGetExecutor::new(&mut s, &plan(&tbl, &[0], 1), None);

    // Empty and "global" txn_scope pass even with a placement bundle.
    exec.info_schema = Some(Arc::new(MockMetaIS {
        bundle_for: Some(100),
    }));
    exec.txn_scope = String::new();
    assert!(exec.verify_txn_scope().is_ok());
    exec.txn_scope = "global".to_string();
    assert!(exec.verify_txn_scope().is_ok());

    // Non-global txn_scope without placement bundle passes.
    exec.txn_scope = "dc-west".to_string();
    exec.info_schema = Some(Arc::new(MockMetaIS { bundle_for: None }));
    assert!(exec.verify_txn_scope().is_ok());

    // Non-global txn_scope with a placement bundle on table 100 returns blocked("X", ...).
    exec.info_schema = Some(Arc::new(MockMetaIS {
        bundle_for: Some(100),
    }));
    let err = exec.verify_txn_scope().unwrap_err();
    assert_eq!(blocked_by(&err), Some("X"));
}

#[tokio::test]
async fn closest_adaptive_falls_back_to_leader_and_reinit_refreshes_replica_read_options() {
    use tidb_sessionctx::stmtctx::new_stmt_ctx;

    let reset_stmt = |s: &mut MockSession, hint_adaptive: bool| {
        let mut sc = new_stmt_ctx();
        sc.is_read_only = true;
        if hint_adaptive {
            sc.stmt_hints.has_replica_read_hint = true;
            sc.stmt_hints.replica_read = kvopt::ReplicaReadClosestAdaptive.0;
        }
        s.vars.set_stmt_ctx(Arc::new(sc));
    };

    let tbl = table();
    let mut snap = snapshot_with_row(100, 5, "x");
    snap.data.extend(snapshot_with_row(100, 9, "y").data);
    let snap = Arc::new(snap);
    let mut s = MockSession::new(u64::MAX);
    s.snapshot = Some(Arc::clone(&snap) as Arc<dyn Snapshot>);

    // 1. `closest-adaptive` on PointGet hits the D10.5 avg_row_size block and routes to leader
    // rather than failing the query (intentional go-gap vs Go's unlabeled Mixed; parity §3.1.4 item 2).
    reset_stmt(&mut s, true);
    let mut e = build(&mut s, plan(&tbl, &[0, 1], 5)).await.unwrap();
    assert_eq!(
        snap.replica_reads.lock().last().copied(),
        Some(kvopt::ReplicaReadLeader)
    );
    assert_eq!(ints(&rows(e.as_mut(), &s).await[0]), ["5", "x"]);

    // 2. Prepared reuse: change session replica_read and tikv_client_read_timeout, then re-init.
    reset_stmt(&mut s, false);
    s.vars
        .set_system_var("tidb_replica_read", "follower")
        .unwrap();
    s.vars
        .set_system_var("tikv_client_read_timeout", "250")
        .unwrap();
    let p2: crate::glue::Plan = Arc::new(plan(&tbl, &[0, 1], 9));
    e.as_point_get().unwrap().init(&mut s, &p2).unwrap();
    assert_eq!(
        snap.replica_reads.lock().last().copied(),
        Some(kvopt::ReplicaReadFollower)
    );
    assert_eq!(snap.read_timeouts.lock().last().copied(), Some(250));
    assert_eq!(
        snap.match_labels.lock().last().map(Vec::as_slice),
        Some(&[][..])
    );
    assert_eq!(ints(&rows(e.as_mut(), &s).await[0]), ["9", "y"]);

    // 3. Re-init under `closest-adaptive` resets back to leader as well.
    reset_stmt(&mut s, true);
    e.as_point_get().unwrap().init(&mut s, &p2).unwrap();
    assert_eq!(
        snap.replica_reads.lock().last().copied(),
        Some(kvopt::ReplicaReadLeader)
    );
}

#[tokio::test]
async fn close_merges_snapshot_tikv_cpu_time_when_runtime_stats_enabled() {
    use std::sync::atomic::Ordering;
    use std::time::Duration;
    use tidb_execdetails::execdetails::RuntimeStatsColl;
    use tidb_sessionctx::stmtctx::new_stmt_ctx;

    let tbl = table();
    let mut snap_val = snapshot_with_row(100, 5, "x");
    snap_val.data.extend(snapshot_with_row(100, 9, "y").data);
    snap_val.process_time_ns.store(2_500_000, Ordering::Relaxed);
    let snap = Arc::new(snap_val);

    // 1. Without RuntimeStatsColl (e.runtime_stats() == None): CollectRuntimeStats is not set
    //    and SQLCPUUsages stays 0 (matches Go point_get.go:259-269).
    let mut s_off = MockSession::new(u64::MAX);
    s_off.snapshot = Some(Arc::clone(&snap) as Arc<dyn Snapshot>);
    let mut e_off = build(&mut s_off, plan(&tbl, &[0, 1], 5)).await.unwrap();
    assert_eq!(ints(&rows(e_off.as_mut(), &s_off).await[0]), ["5", "x"]);
    assert_eq!(
        s_off.vars.sql_cpu_usages.get_cpu_usages().tikv_cpu_time,
        Duration::ZERO
    );
    assert!(snap.runtime_stats.lock().is_none());

    // 2. With RuntimeStatsColl enabled: two PointGetExecutors in the same statement each
    //    collect ONLY their own snapshot's process_time and sum cleanly without double counting.
    let mut s = MockSession::new(u64::MAX);
    let mut sc = new_stmt_ctx();
    sc.runtime_stats_coll = Some(RuntimeStatsColl::new(None));
    s.vars.set_stmt_ctx(Arc::new(sc));
    s.snapshot = Some(Arc::clone(&snap) as Arc<dyn Snapshot>);

    let mut e1 = build(&mut s, plan(&tbl, &[0, 1], 5)).await.unwrap();
    assert!(snap.runtime_stats.lock().is_some());
    assert_eq!(ints(&rows(e1.as_mut(), &s).await[0]), ["5", "x"]);
    // Close clears CollectRuntimeStats on the snapshot.
    assert!(snap.runtime_stats.lock().is_none());
    assert_eq!(
        s.vars.sql_cpu_usages.get_cpu_usages().tikv_cpu_time,
        Duration::from_nanos(2_500_000)
    );

    snap.process_time_ns.store(4_000_000, Ordering::Relaxed);
    let mut e2 = build(&mut s, plan(&tbl, &[0, 1], 9)).await.unwrap();
    assert_eq!(ints(&rows(e2.as_mut(), &s).await[0]), ["9", "y"]);
    assert_eq!(
        s.vars.sql_cpu_usages.get_cpu_usages().tikv_cpu_time,
        Duration::from_nanos(6_500_000)
    );

    // 3. Cached reuse via Init() (upstream pitfall #907, go-bug-kept): matches Go v8.5.8
    //    `PointGetExecutor.Init` (`point_get.go:207-231`), which does not reset `e.stats` or
    //    re-attach `CollectRuntimeStats` after `Close()` cleared it — so reused execution merges
    //    execution #1's stale `process_time` (2_500_000) rather than the new snapshot's 1_200_000.
    s.vars.sql_cpu_usages.reset_cpu_times();
    snap.process_time_ns.store(1_200_000, Ordering::Relaxed);
    let p2: crate::glue::Plan = Arc::new(plan(&tbl, &[0, 1], 9));
    e1.as_point_get().unwrap().init(&mut s, &p2).unwrap();
    assert!(snap.runtime_stats.lock().is_none());
    assert_eq!(ints(&rows(e1.as_mut(), &s).await[0]), ["9", "y"]);
    assert!(snap.runtime_stats.lock().is_none());
    assert_eq!(
        s.vars.sql_cpu_usages.get_cpu_usages().tikv_cpu_time,
        Duration::from_nanos(2_500_000)
    );

    // 4. Cached reuse of an executor built without RuntimeStatsColl (#907, go-bug-kept):
    //    `e_off.stats` stays `None` even when reused under a session with RuntimeStatsColl,
    //    so `CollectRuntimeStats` is not attached and `tikv_cpu_time` stays 0 (matches Go).
    s.vars.sql_cpu_usages.reset_cpu_times();
    snap.process_time_ns.store(1_750_000, Ordering::Relaxed);
    e_off.as_point_get().unwrap().init(&mut s, &p2).unwrap();
    assert!(snap.runtime_stats.lock().is_none());
    assert_eq!(ints(&rows(e_off.as_mut(), &s).await[0]), ["9", "y"]);
    assert!(snap.runtime_stats.lock().is_none());
    assert_eq!(
        s.vars.sql_cpu_usages.get_cpu_usages().tikv_cpu_time,
        Duration::ZERO
    );
}

/// Regression test for #1533: both `EXPLAIN ANALYZE` and `EXPLAIN FOR CONNECTION`
/// (`Explain { analyze: false, runtime_stats_coll: Some(coll), .. }`) render `Point_Get`'s
/// `RU`, `Get:{num_rpc, total_time}`, `time_detail`, and `scan_detail` in `execution info`.
#[tokio::test]
async fn explain_analyze_and_explain_for_connection_render_point_get_snapshot_stats_and_ru() {
    use tidb_execdetails::clientgo::{AtomicRUDetails, RUDetails, ScanDetail, TimeDetail};
    use tidb_execdetails::execdetails::RuntimeStatsColl;
    use tidb_planner::core::common_plans::Explain;

    struct StatsSnapshot {
        inner: MemSnapshot,
    }
    impl Getter for StatsSnapshot {
        fn get<'a>(
            &'a self,
            ctx: &'a Context,
            k: &'a Key,
            opts: &'a [GetOption],
        ) -> KvFuture<'a, ValueEntry> {
            if let Some(stats) = self.inner.runtime_stats.lock().as_ref() {
                stats.record_rpc("Get", 324_300);
                stats.record_time_detail(TimeDetail {
                    process_time: 44_300,
                    wait_time: 60_400,
                    kv_read_wall_time: 108_900,
                    total_rpc_wall_time: 159_500,
                    ..Default::default()
                });
                stats.record_scan_detail(ScanDetail {
                    total_keys: 1,
                    processed_keys: 1,
                    processed_keys_size: 41,
                    get_snapshot_duration: 15_700,
                    rocksdb_block_cache_hit_count: 2,
                    ..Default::default()
                });
            }
            if let Some(ru) = ctx.ru_details() {
                ru.add(RUDetails::new_with(0.48, 0.0, 0));
            }
            self.inner.get(ctx, k, opts)
        }
    }
    impl Retriever for StatsSnapshot {
        fn iter<'a: 'f, 'f>(
            &'a self,
            k: &'f Key,
            u: &'f Key,
        ) -> KvFuture<'f, Box<dyn KvIterator + 'a>> {
            self.inner.iter(k, u)
        }
        fn iter_reverse<'a: 'f, 'f>(
            &'a self,
            k: &'f Key,
            l: &'f Key,
        ) -> KvFuture<'f, Box<dyn KvIterator + 'a>> {
            self.inner.iter_reverse(k, l)
        }
    }
    impl BatchGetter for StatsSnapshot {
        fn batch_get<'a>(
            &'a self,
            ctx: &'a Context,
            keys: &'a [Key],
            opts: &'a [BatchGetOption],
        ) -> KvFuture<'a, HashMap<Vec<u8>, ValueEntry>> {
            self.inner.batch_get(ctx, keys, opts)
        }
    }
    impl Snapshot for StatsSnapshot {
        fn set_option(&self, opt: isize, val: OptionValue) {
            self.inner.set_option(opt, val);
        }
    }

    let tbl = table();
    let snap = Arc::new(StatsSnapshot {
        inner: snapshot_with_row(tbl.id, 2, "b2"),
    });

    // 1. EXPLAIN ANALYZE executes Point_Get and renders RU + Get RPC + time_detail + scan_detail.
    let mut s = MockSession::new(u64::MAX);
    let mut sc = tidb_sessionctx::stmtctx::new_stmt_ctx();
    sc.runtime_stats_coll = Some(RuntimeStatsColl::new(None));
    s.vars.set_stmt_ctx(Arc::new(sc));
    s.snapshot = Some(Arc::clone(&snap) as Arc<dyn Snapshot>);

    let target: crate::glue::Plan = Arc::new(plan(&tbl, &[0, 1], 2));
    let mut explain = Explain {
        target_plan: Some(Arc::clone(&target)),
        format: "row".to_owned(),
        analyze: true,
        ..Default::default()
    };
    explain.prepare_schema().unwrap();
    let explain_plan: crate::glue::Plan = Arc::new(explain);

    let mut b = new_executor_builder(&s, None, Arc::new(TelemetryInfo::default()));
    let mut e = b.build(&mut s, Some(&explain_plan)).await.expect("built");
    assert!(b.err.is_none());

    let mut ctx = ExecCtx::new(s.vars.stmt_ctx_arc());
    ctx.ru_details = Some(Arc::new(AtomicRUDetails::default()));
    exec::open(&ctx, e.as_mut()).await.unwrap();
    let mut chk = exec::new_first_chunk(e.as_ref());
    exec::next(&ctx, e.as_mut(), &mut chk).await.unwrap();
    exec::close(e.as_mut()).await.unwrap();

    assert_eq!(chk.num_rows(), 1);
    let exec_info = std::str::from_utf8(chk.get_row(0).get_string(5)).unwrap();
    assert!(exec_info.contains("RU:0.48"), "exec_info={exec_info}");
    assert!(
        exec_info.contains("Get:{num_rpc:1, total_time:324.3µs}"),
        "exec_info={exec_info}"
    );
    assert!(
        exec_info.contains(
            "time_detail: {total_process_time: 44.3µs, total_wait_time: 60.4µs, total_kv_read_wall_time: 108.9µs, tikv_wall_time: 159.5µs}"
        ),
        "exec_info={exec_info}"
    );
    assert!(
        exec_info.contains(
            "scan_detail: {total_process_keys: 1, total_process_keys_size: 41, total_keys: 1, get_snapshot_time: 15.7µs, rocksdb: {block: {cache_hit_count: 2}}}"
        ),
        "exec_info={exec_info}"
    );

    // 2. EXPLAIN FOR CONNECTION renders the recorded RuntimeStatsColl with the same fields.
    let recorded_coll = s
        .vars
        .stmt_ctx()
        .runtime_stats_coll
        .clone()
        .expect("recorded coll");
    let mut s_obs = MockSession::new(u64::MAX);
    let mut efc = Explain {
        target_plan: Some(target),
        format: "row".to_owned(),
        analyze: false,
        runtime_stats_coll: Some(recorded_coll),
        ..Default::default()
    };
    efc.prepare_schema().unwrap();
    let efc_plan: crate::glue::Plan = Arc::new(efc);
    let mut b_obs = new_executor_builder(&s_obs, None, Arc::new(TelemetryInfo::default()));
    let mut e_obs = b_obs
        .build(&mut s_obs, Some(&efc_plan))
        .await
        .expect("built");
    assert!(b_obs.err.is_none());
    let ctx_obs = ExecCtx::new(s_obs.vars.stmt_ctx_arc());
    exec::open(&ctx_obs, e_obs.as_mut()).await.unwrap();
    let mut chk_obs = exec::new_first_chunk(e_obs.as_ref());
    exec::next(&ctx_obs, e_obs.as_mut(), &mut chk_obs)
        .await
        .unwrap();
    exec::close(e_obs.as_mut()).await.unwrap();

    assert_eq!(chk_obs.num_rows(), 1);
    assert_eq!(
        std::str::from_utf8(chk_obs.get_row(0).get_string(5)).unwrap(),
        exec_info
    );
}

#[test]
fn sealed_point_get_concurrent_build_and_decode_matches_unsealed() {
    use tidb_planner::core::plan_cache_heap_size::seal_plan;

    let tbl = table();
    // Columns [0=id(PK), 1=c(stored), 2=d(origin default via def_val), 3=v(virtual)].
    let unsealed_plan = plan(&tbl, &[0, 1, 2, 3], 7);
    assert!(unsealed_plan.sealed_ret_field_types().is_none());
    assert!(unsealed_plan.sealed_row_decoder_meta().is_none());

    let sealed_plan = Arc::new(plan(&tbl, &[0, 1, 2, 3], 7));
    seal_plan(sealed_plan.as_ref());
    let expected_ret = Arc::clone(sealed_plan.sealed_ret_field_types().unwrap());
    assert!(sealed_plan.sealed_row_decoder_meta().is_some());

    // Reference result from unsealed plan.
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let ref_row = rt.block_on(async {
        let mut s = MockSession::new(10);
        s.snapshot = Some(Arc::new(snapshot_with_row(tbl.id, 7, "hello-wide")));
        let mut b = new_executor_builder(&s, None, Arc::new(TelemetryInfo::default()));
        let mut e = b.build_point_get(&mut s, &unsealed_plan).await.unwrap();
        assert_eq!(e.init_cap(), 1);
        assert_eq!(e.max_chunk_size(), 1);
        let out = rows(e.as_mut(), &s).await;
        assert_eq!(out.len(), 1);
        ints(&out[0])
    });
    assert_eq!(ref_row, vec!["7", "hello-wide", "7", "7"]);

    // 8 concurrent threads build & decode from the same sealed PointGetPlan.
    let handles: Vec<_> = (0..8)
        .map(|tid| {
            let sealed_plan = Arc::clone(&sealed_plan);
            let expected_ret = Arc::clone(&expected_ret);
            let expected_row = ref_row.clone();
            let tbl_id = tbl.id;
            std::thread::spawn(move || {
                let rt = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap();
                rt.block_on(async move {
                    let mut s = MockSession::new(20 + tid);
                    s.snapshot = Some(Arc::new(snapshot_with_row(tbl_id, 7, "hello-wide")));
                    for _ in 0..32 {
                        let mut b =
                            new_executor_builder(&s, None, Arc::new(TelemetryInfo::default()));
                        let mut e = b.build_point_get(&mut s, &sealed_plan).await.unwrap();
                        assert_eq!(e.init_cap(), 1);
                        assert_eq!(e.max_chunk_size(), 1);
                        assert_eq!(e.ret_field_types().len(), expected_ret.len());
                        for (a, b) in e.ret_field_types().iter().zip(expected_ret.iter()) {
                            assert!(Arc::ptr_eq(a, b));
                        }
                        let out = rows(e.as_mut(), &s).await;
                        assert_eq!(out.len(), 1);
                        assert_eq!(ints(&out[0]), expected_row);
                    }
                });
            })
        })
        .collect();
    for h in handles {
        h.join().unwrap();
    }
}
