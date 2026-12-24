//! Tests of the batch point get executor over an in-memory snapshot: the handle path (the
//! IN list's order, a missing row, `keepOrder` with signed and unsigned handles), the unique
//! index path (duplicate keys, a missing entry, an entry without its row), the boundaries
//! (locking, cached and partitioned tables, the LOCK TABLES cache), and the deferred reset
//! of `inSelectLockStmt`.

use std::collections::HashMap;
use std::sync::Arc;

use parking_lot::Mutex;
use tidb_base::Error;
use tidb_base::blocked::blocked_by;
use tidb_base::mysql::SQLMode;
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
use tidb_model::TableInfo;
use tidb_tablecodec::rowcodec::Encoder;
use tidb_tablecodec::tablecodec;
use tidb_types::datum::{Datum, new_int_datum};

use super::*;
use crate::adapter::TelemetryInfo;
use crate::adapter::tests::MockSession;
use crate::builder::new_executor_builder;
use crate::exec::ExecCtx;
use crate::internal::exec::executor as exec;

/// A snapshot over a map; records the keys of every batch get.
#[derive(Default)]
struct MemSnapshot {
    data: HashMap<Vec<u8>, Vec<u8>>,
    gets: Mutex<Vec<Vec<u8>>>,
    batch_gets: Mutex<Vec<Vec<Vec<u8>>>>,
    runtime_stats: Mutex<Option<Arc<SnapshotRuntimeStats>>>,
    process_time_ns: std::sync::atomic::AtomicI64,
}

impl Getter for MemSnapshot {
    fn get<'a>(
        &'a self,
        _: &'a Context,
        k: &'a Key,
        _: &'a [GetOption],
    ) -> KvFuture<'a, ValueEntry> {
        self.gets.lock().push(k.0.clone());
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
        keys: &'a [Key],
        _: &'a [BatchGetOption],
    ) -> KvFuture<'a, HashMap<Vec<u8>, ValueEntry>> {
        self.batch_gets
            .lock()
            .push(keys.iter().map(|k| k.0.clone()).collect());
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
        let found = keys
            .iter()
            .filter_map(|k| {
                self.data.get(&k.0).map(|v| {
                    (
                        k.0.clone(),
                        ValueEntry {
                            value: v.clone(),
                            commit_ts: 0,
                        },
                    )
                })
            })
            .collect();
        Box::pin(async move { Ok(found) })
    }
}
impl Snapshot for MemSnapshot {
    fn set_option(&self, opt: isize, val: OptionValue) {
        if opt == tidb_kv::option::CollectRuntimeStats {
            if let Some(stats) = val.downcast_ref::<Option<Arc<SnapshotRuntimeStats>>>() {
                *self.runtime_stats.lock() = stats.clone();
            } else if let Some(stats) = val.downcast_ref::<Arc<SnapshotRuntimeStats>>() {
                *self.runtime_stats.lock() = Some(Arc::clone(stats));
            }
        }
    }
}

/// t(id BIGINT PRIMARY KEY (the int handle), c VARCHAR(10), u INT UNIQUE KEY).
const TABLE: &str = r#"{"id":100,"name":{"O":"t","L":"t"},"charset":"utf8mb4","collate":"utf8mb4_bin","pk_is_handle":true,"state":5,"version":5,
"cols":[
 {"id":1,"name":{"O":"id","L":"id"},"offset":0,"type":{"Tp":8,"Flag":3,"Flen":20,"Decimal":0,"Charset":"binary","Collate":"binary"},"state":5,"version":2},
 {"id":2,"name":{"O":"c","L":"c"},"offset":1,"type":{"Tp":15,"Flag":0,"Flen":10,"Decimal":0,"Charset":"utf8mb4","Collate":"utf8mb4_bin"},"state":5,"version":2},
 {"id":3,"name":{"O":"u","L":"u"},"offset":2,"type":{"Tp":3,"Flag":4,"Flen":11,"Decimal":0,"Charset":"binary","Collate":"binary"},"state":5,"version":2}],
"index_info":[
 {"id":1,"idx_name":{"O":"PRIMARY","L":"primary"},"idx_cols":[{"name":{"O":"id","L":"id"},"offset":0,"length":-1}],"is_unique":true,"is_primary":true,"state":5},
 {"id":2,"idx_name":{"O":"u","L":"u"},"idx_cols":[{"name":{"O":"u","L":"u"},"offset":2,"length":-1}],"is_unique":true,"state":5}]}"#;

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

/// The plan of `SELECT id, c FROM t WHERE id IN (handles...)` (the handle path).
fn plan(tbl: &Arc<TableInfo>, handles: &[i64]) -> BatchPointGetPlan {
    let cols = tbl.columns.as_deref().unwrap();
    let schema = new_schema(
        [0usize, 1]
            .iter()
            .map(|&o| {
                Arc::new(Column {
                    ret_type: Arc::new(cols[o].field_type.clone()),
                    id: cols[o].id,
                    unique_id: 10 + o as i64,
                    index: o as isize,
                    ..Column::default()
                })
            })
            .collect(),
    );
    let mut p = BatchPointGetPlan {
        schema,
        tbl_info: Arc::clone(tbl),
        handles: handles.iter().map(|&h| Handle::Int(IntHandle(h))).collect(),
        columns: cols.to_vec().into(),
        ..BatchPointGetPlan::default()
    };
    p.set_id(9);
    p
}

/// The plan of `SELECT id, c FROM t WHERE u IN (values...)` (the unique index path).
fn index_plan(tbl: &Arc<TableInfo>, values: &[i64]) -> BatchPointGetPlan {
    let mut p = plan(tbl, &[]);
    p.index_info = Some(Arc::clone(&tbl.indices.as_deref().unwrap()[1]));
    p.index_values = values.iter().map(|&v| vec![new_int_datum(v)]).collect();
    p
}

/// The stored row of handle `h` of table 100 (row format v2): only `c`.
fn put_row(s: &mut MemSnapshot, h: i64, c: &str) {
    let mut enc = Encoder::default();
    enc.enable = true;
    let mut d = Datum::default();
    d.set_string(c.as_bytes().to_vec(), "utf8mb4_bin".to_owned());
    let val = tablecodec::encode_row(None, &[d], &[2], None, Some(&mut enc)).unwrap();
    let key = tablecodec::encode_row_key_with_handle(100, &Handle::Int(IntHandle(h)));
    s.data.insert(key.0, val);
}

/// The unique index entry `u = v` → handle `h` (index 2 of table 100).
fn put_index(s: &mut MemSnapshot, v: i64, h: i64) {
    let tbl = table();
    let idx = &tbl.indices.as_deref().unwrap()[1];
    let sc = tidb_sessionctx::stmtctx::new_stmt_ctx();
    let key = encode_unique_index_key(&sc, SQLMode(0), 0, &tbl, idx, &mut [new_int_datum(v)], 100)
        .unwrap();
    s.data.insert(key, (h as u64).to_be_bytes().to_vec());
}

async fn build(s: &mut MockSession, p: BatchPointGetPlan) -> Result<Box<dyn Executor>, Error> {
    let mut b = new_executor_builder(s, None, Arc::new(TelemetryInfo::default()));
    let plan: crate::glue::Plan = Arc::new(p);
    let e = b.build(s, Some(&plan)).await;
    assert!(
        !b.in_select_lock_stmt,
        "the deferred reset of inSelectLockStmt ran"
    );
    match b.err {
        Some(err) => Err(err),
        None => Ok(e.expect("built")),
    }
}

/// The rows as `id:c`, or the first error of open / next.
async fn rows(e: &mut dyn Executor, s: &MockSession) -> Result<Vec<String>, Error> {
    let ctx = ExecCtx::new(s.vars.stmt_ctx_arc());
    exec::open(&ctx, e).await?;
    let mut out = Vec::new();
    let mut chk: Chunk = exec::new_first_chunk(e);
    loop {
        exec::next(&ctx, e, &mut chk).await?;
        if chk.num_rows() == 0 {
            break;
        }
        for r in 0..chk.num_rows() {
            let row = chk.get_row(r);
            out.push(format!(
                "{}:{}",
                row.get_int64(0),
                String::from_utf8_lossy(row.get_string(1))
            ));
        }
    }
    exec::close(e).await?;
    Ok(out)
}

fn session(snap: MemSnapshot) -> (MockSession, Arc<MemSnapshot>) {
    let snap = Arc::new(snap);
    let mut s = MockSession::new(u64::MAX);
    s.snapshot = Some(Arc::clone(&snap) as Arc<dyn Snapshot>);
    (s, snap)
}

#[tokio::test]
async fn handles_are_read_in_one_batch_in_the_plan_order() {
    let mut snap = MemSnapshot::default();
    put_row(&mut snap, 1, "a");
    put_row(&mut snap, 3, "c");
    let (mut s, snap) = session(snap);

    let mut e = build(&mut s, plan(&table(), &[3, 9, 1])).await.unwrap();
    // The capacity of the chunks is the number of handles.
    assert_eq!(e.base().alloc.max_chunk_size(), 3);
    assert_eq!(rows(&mut *e, &s).await.unwrap(), vec!["3:c", "1:a"]);
    let gets = snap.batch_gets.lock().clone();
    assert_eq!(gets.len(), 1, "one batch get of the row keys");
    let key = |h| tablecodec::encode_row_key_with_handle(100, &Handle::Int(IntHandle(h))).0;
    assert_eq!(gets[0], vec![key(3), key(9), key(1)]);
}

#[tokio::test]
async fn keep_order_sorts_signed_and_unsigned_handles() {
    let mut snap = MemSnapshot::default();
    for h in [-1, 1, 5] {
        put_row(&mut snap, h, &format!("r{h}"));
    }
    let (mut s, _snap) = session(snap);

    let mut p = plan(&table(), &[5, -1, 1]);
    p.keep_order = true;
    let mut e = build(&mut s, p.clone()).await.unwrap();
    assert_eq!(
        rows(&mut *e, &s).await.unwrap(),
        vec!["-1:r-1", "1:r1", "5:r5"]
    );
    p.desc = true;
    let mut e = build(&mut s, p).await.unwrap();
    assert_eq!(
        rows(&mut *e, &s).await.unwrap(),
        vec!["5:r5", "1:r1", "-1:r-1"]
    );

    // An unsigned primary key: -1 is 18446744073709551615, the largest.
    let ut = tweak(|t| {
        let cols = t.columns.as_mut().unwrap();
        let mut c = (*cols[0]).clone();
        c.field_type.add_flag(tidb_base::mysql::UnsignedFlag);
        cols[0] = Arc::new(c);
    });
    let mut p = plan(&ut, &[5, -1, 1]);
    p.keep_order = true;
    let mut e = build(&mut s, p).await.unwrap();
    assert_eq!(
        rows(&mut *e, &s).await.unwrap(),
        vec!["1:r1", "5:r5", "-1:r-1"]
    );
}

#[tokio::test]
async fn a_unique_index_reads_handles_then_rows() {
    let mut snap = MemSnapshot::default();
    put_index(&mut snap, 30, 3);
    put_index(&mut snap, 10, 1);
    put_row(&mut snap, 1, "a");
    put_row(&mut snap, 3, "c");
    let (mut s, snap) = session(snap);

    // u IN (30, 10, 30, 99): the duplicate key is fetched once, 99 has no entry.
    let mut e = build(&mut s, index_plan(&table(), &[30, 10, 30, 99]))
        .await
        .unwrap();
    assert_eq!(rows(&mut *e, &s).await.unwrap(), vec!["3:c", "1:a"]);
    let gets = snap.batch_gets.lock().clone();
    assert_eq!(gets.len(), 2, "the index keys, then the row keys");
    assert_eq!(gets[0].len(), 3, "duplicate index keys are fetched once");
    assert_eq!(s.vars.stmt_ctx().index_names(), vec!["t:u"]);
    // The executor shares the statement context; the next statement's build writes it.
    drop(e);

    // keepOrder sorts the index keys (the encoded values).
    let mut p = index_plan(&table(), &[30, 10]);
    p.keep_order = true;
    p.desc = true;
    let mut e = build(&mut s, p).await.unwrap();
    assert_eq!(rows(&mut *e, &s).await.unwrap(), vec!["3:c", "1:a"]);
}

#[tokio::test]
async fn an_index_entry_without_its_row_is_reported() {
    let mut snap = MemSnapshot::default();
    put_index(&mut snap, 70, 7);
    let (mut s, _snap) = session(snap);
    let mut e = build(&mut s, index_plan(&table(), &[70])).await.unwrap();
    let err = rows(&mut *e, &s).await.unwrap_err();
    assert_eq!(
        err.to_string(),
        "[executor:8133]data inconsistency in table: t, index: u, index-count:1 != record-count:0"
    );
}

#[tokio::test]
async fn boundaries_stop_at_their_blocks() {
    let (mut s, _snap) = session(MemSnapshot::default());

    // SELECT ... FOR UPDATE: the for-update snapshot (the write path). `build` checks that
    // inSelectLockStmt is reset on this error return.
    let mut p = plan(&table(), &[1]);
    p.lock = true;
    let err = build(&mut s, p).await.err().unwrap();
    assert_eq!(blocked_by(&err), Some("X"));

    // Partitioned table with global unique index: BatchPointGetExec preserves the L1 global-index
    // read path; SQL global-index queries are gated pre-open in the planner.
    let pt = tweak(|t| {
        t.partition = Some(Box::new(tidb_model::PartitionInfo {
            enable: true,
            ..Default::default()
        }))
    });
    let mut gp = plan(&pt, &[1]);
    let mut gidx = (*pt.indices.as_ref().unwrap()[0]).clone();
    gidx.global = true;
    gp.index_info = Some(Arc::new(gidx));
    assert!(build(&mut s, gp).await.is_ok());

    // Cached table with no InfoSchema attached: Go `getCacheTable` reports ErrTableNotExists.
    let ct = tweak(|t| t.table_cache_status_type = tidb_model::TableCacheStatusEnable);
    let err = build(&mut s, plan(&ct, &[1])).await.err().unwrap();
    assert!(
        tidb_infoschema::error::ErrTableNotExists.equal(&err),
        "expected ErrTableNotExists without InfoSchema, got {err}"
    );

    // A table under LOCK TABLES READ with tidb_enable_point_get_cache: the store's memory
    // cache (newCacheBatchGetter) in Open.
    let lt = tweak(|t| {
        t.lock = Some(Box::new(tidb_model::TableLockInfo {
            tp: TableLockRead,
            ..Default::default()
        }))
    });
    s.vars.enable_point_get_cache = true;
    let mut e = build(&mut s, plan(&lt, &[1])).await.unwrap();
    let err = rows(&mut *e, &s).await.unwrap_err();
    assert_eq!(blocked_by(&err), Some("X"));
    s.vars.enable_point_get_cache = false;
}

/// The drop guard of Go's deferred `b.inSelectLockStmt = false`: it resets the flag only
/// when this build set it, on every return.
#[test]
fn in_select_lock_stmt_is_reset_only_by_the_build_that_set_it() {
    let s = MockSession::new(u64::MAX);
    let mut b = new_executor_builder(&s, None, Arc::new(TelemetryInfo::default()));
    {
        let mut g = InSelectLockStmtReset {
            builder: &mut b,
            reset: false,
        };
        g.in_select_lock_stmt = true;
        g.reset = true;
        assert!(g.in_select_lock_stmt);
    }
    assert!(!b.in_select_lock_stmt, "reset when the guard is dropped");

    // Already set by an outer statement (SELECT ... FOR UPDATE): left as it is.
    b.in_select_lock_stmt = true;
    {
        let g = InSelectLockStmtReset {
            builder: &mut b,
            reset: false,
        };
        assert!(g.in_select_lock_stmt);
    }
    assert!(
        b.in_select_lock_stmt,
        "not reset by a build that did not set it"
    );
}

#[tokio::test]
async fn close_merges_snapshot_tikv_cpu_time_when_runtime_stats_enabled() {
    use std::sync::atomic::Ordering;
    use std::time::Duration;
    use tidb_execdetails::execdetails::RuntimeStatsColl;
    use tidb_sessionctx::stmtctx::new_stmt_ctx;

    let tbl = table();
    let mut snap_val = MemSnapshot::default();
    put_row(&mut snap_val, 1, "a");
    put_row(&mut snap_val, 2, "b");
    snap_val.process_time_ns.store(3_200_000, Ordering::Relaxed);
    let snap = Arc::new(snap_val);

    // 1. Without RuntimeStatsColl (e.runtime_stats() == None): CollectRuntimeStats is not set
    //    and SQLCPUUsages stays 0 (matches Go batch_point_get.go:181-191).
    let mut s_off = MockSession::new(u64::MAX);
    s_off.snapshot = Some(Arc::clone(&snap) as Arc<dyn Snapshot>);
    let mut e_off = build(&mut s_off, plan(&tbl, &[1, 2])).await.unwrap();
    assert_eq!(rows(e_off.as_mut(), &s_off).await.unwrap().len(), 2);
    assert_eq!(
        s_off.vars.sql_cpu_usages.get_cpu_usages().tikv_cpu_time,
        Duration::ZERO
    );
    assert!(snap.runtime_stats.lock().is_none());

    // 2. With RuntimeStatsColl enabled: Close registers stats, merges ProcessTime into
    //    SQLCPUUsages, and clears CollectRuntimeStats on the snapshot.
    let mut s = MockSession::new(u64::MAX);
    let mut sc = new_stmt_ctx();
    sc.runtime_stats_coll = Some(RuntimeStatsColl::new(None));
    s.vars.set_stmt_ctx(Arc::new(sc));
    s.snapshot = Some(Arc::clone(&snap) as Arc<dyn Snapshot>);

    let mut e = build(&mut s, plan(&tbl, &[1, 2])).await.unwrap();
    assert!(snap.runtime_stats.lock().is_some());
    assert_eq!(rows(e.as_mut(), &s).await.unwrap().len(), 2);
    assert!(snap.runtime_stats.lock().is_none());
    assert_eq!(
        s.vars.sql_cpu_usages.get_cpu_usages().tikv_cpu_time,
        Duration::from_nanos(3_200_000)
    );
}

mod cached_table_point_get_tests {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::time::Duration;

    use async_trait::async_trait;
    use tidb_infoschema::table::{
        CachedTableLockType, CancellationToken, ImmutableKvCache, ImmutableKvCacheBuilder,
        TableCacheMetaRow, TableCacheMetaStore, TableCacheMetaTxn, TableCacheRuntime,
        TableSnapshotLoader,
    };
    use tidb_infoschema::{new_builder, new_data, table_cache_factory};
    use tidb_kv::context::Context;
    use tidb_kv::error::ErrNotExist;
    use tidb_kv::key::{Handle, IntHandle, Key};
    use tidb_kv::kv::{BatchGetOption, BatchGetter, GetOption, Getter, Snapshot};
    use tidb_model::{
        DBInfo, StatePublic, TableCacheStatusEnable, TableCacheStatusSwitching, TableInfo,
    };
    use tidb_parser::model::CIStr;
    use tidb_planner::core::point_get_plan::PointGetPlan;
    use tokio::sync::watch;

    use super::*;

    fn ts_ms(ms: u64) -> u64 {
        ms << 18
    }

    pub(super) fn make_bench_runtime(
        pairs: Vec<(Vec<u8>, Vec<u8>)>,
        now_ts: u64,
        handle: tokio::runtime::Handle,
    ) -> Arc<TableCacheRuntime> {
        let meta_store = Arc::new(MockMetaStore {
            lock_calls: AtomicUsize::new(0),
            now_ts,
        });
        let (entered_tx, _entered_rx) = watch::channel(false);
        let (_release_tx, release_rx) = watch::channel(true);
        let loader = Arc::new(GatedSnapshotLoader {
            pairs,
            scan_start_ts: now_ts,
            use_gate: AtomicBool::new(false),
            entered_tx,
            release_rx: parking_lot::Mutex::new(release_rx),
        });
        Arc::new(TableCacheRuntime::new(
            meta_store as Arc<dyn TableCacheMetaStore>,
            loader as Arc<dyn TableSnapshotLoader>,
            handle,
            CancellationToken::new(),
        ))
    }

    struct MockMetaStore {
        lock_calls: AtomicUsize,
        now_ts: u64,
    }

    struct MockMetaTxn {
        start_ts: u64,
    }

    #[async_trait]
    impl TableCacheMetaTxn for MockMetaTxn {
        fn start_ts(&self) -> u64 {
            self.start_ts
        }
        async fn load_meta_row(&mut self, _tid: i64) -> Result<TableCacheMetaRow, Error> {
            Ok(TableCacheMetaRow {
                lock_type: CachedTableLockType::None,
                lease: 0,
                old_read_lease: 0,
            })
        }
        async fn update_meta_row(
            &mut self,
            _tid: i64,
            _lock_type: CachedTableLockType,
            _lease: u64,
            _old_read_lease: u64,
        ) -> Result<(), Error> {
            Ok(())
        }
        async fn commit(self: Box<Self>) -> Result<(), Error> {
            Ok(())
        }
        async fn rollback(self: Box<Self>) -> Result<(), Error> {
            Ok(())
        }
    }

    #[async_trait]
    impl TableCacheMetaStore for MockMetaStore {
        async fn begin_optimistic(&self) -> Result<Box<dyn TableCacheMetaTxn>, Error> {
            self.lock_calls.fetch_add(1, Ordering::SeqCst);
            Ok(Box::new(MockMetaTxn {
                start_ts: self.now_ts,
            }))
        }
        async fn load_meta_row(&self, _tid: i64) -> Result<TableCacheMetaRow, Error> {
            Ok(TableCacheMetaRow {
                lock_type: CachedTableLockType::None,
                lease: 0,
                old_read_lease: 0,
            })
        }
    }

    struct GatedSnapshotLoader {
        pairs: Vec<(Vec<u8>, Vec<u8>)>,
        scan_start_ts: u64,
        use_gate: AtomicBool,
        entered_tx: watch::Sender<bool>,
        release_rx: parking_lot::Mutex<watch::Receiver<bool>>,
    }

    #[async_trait]
    impl TableSnapshotLoader for GatedSnapshotLoader {
        async fn scan_table_kv(
            &self,
            _table_id: i64,
            max_bytes: usize,
            _cancel: &CancellationToken,
        ) -> Result<(ImmutableKvCache, u64), Error> {
            if self.use_gate.load(Ordering::SeqCst) {
                self.entered_tx.send_replace(true);
                let mut rx = self.release_rx.lock().clone();
                let _ = rx.wait_for(|v| *v).await;
            }
            let mut b = ImmutableKvCacheBuilder::new(max_bytes);
            for (k, v) in &self.pairs {
                b.push(k, v)?;
            }
            Ok((b.finish(), self.scan_start_ts))
        }
    }

    #[tokio::test]
    async fn cache_table_snapshot_get_batch_get_and_return_commit_ts_errors() {
        let base_snap: Arc<dyn Snapshot> = Arc::new(MemSnapshot::default());
        let mut b = ImmutableKvCacheBuilder::new(1024);
        b.push(b"k1", b"v1").unwrap();
        b.push(b"k2", b"").unwrap();
        b.push(b"k3", b"v3").unwrap();
        let cache = Arc::new(b.finish());

        let snap = mock_new_cache_table_snapshot(Arc::clone(&base_snap), Some(cache));
        let ctx = Context::background();

        // Get hit / miss.
        let v1 = snap.get(&ctx, &Key(b"k1".to_vec()), &[]).await.unwrap();
        assert_eq!(v1.value, b"v1");
        assert_eq!(v1.commit_ts, 0);
        let err = snap
            .get(&ctx, &Key(b"missing".to_vec()), &[])
            .await
            .unwrap_err();
        assert!(ErrNotExist.equal(&err));

        // Get WithReturnCommitTS returns Go's exact error message.
        let err = snap
            .get(&ctx, &Key(b"k1".to_vec()), &[GetOption::ReturnCommitTS])
            .await
            .unwrap_err();
        assert_eq!(
            err.to_string(),
            "WithReturnCommitTS option is not supported for cacheTableSnapshot.Get"
        );

        // BatchGet hit / skip empty / skip missing.
        let map = snap
            .batch_get(
                &ctx,
                &[
                    Key(b"k1".to_vec()),
                    Key(b"k2".to_vec()),
                    Key(b"k3".to_vec()),
                    Key(b"missing".to_vec()),
                ],
                &[],
            )
            .await
            .unwrap();
        assert_eq!(map.len(), 2);
        assert_eq!(map.get(b"k1".as_slice()).unwrap().value, b"v1");
        assert_eq!(map.get(b"k3".as_slice()).unwrap().value, b"v3");
        assert!(!map.contains_key(b"k2".as_slice()));

        // BatchGet WithReturnCommitTS returns Go's exact error message.
        let err = snap
            .batch_get(
                &ctx,
                &[Key(b"k1".to_vec())],
                &[BatchGetOption::ReturnCommitTS],
            )
            .await
            .unwrap_err();
        assert_eq!(
            err.to_string(),
            "WithReturnCommitTS option is not supported for cacheTableSnapshot.BatchGet"
        );

        // Empty cache (None) returns empty map on BatchGet and ErrNotExist on Get.
        let empty_snap = mock_new_cache_table_snapshot(base_snap, None);
        assert!(
            empty_snap
                .batch_get(&ctx, &[Key(b"k1".to_vec())], &[])
                .await
                .unwrap()
                .is_empty()
        );
        assert!(
            ErrNotExist.equal(
                &empty_snap
                    .get(&ctx, &Key(b"k1".to_vec()), &[])
                    .await
                    .unwrap_err()
            )
        );
    }

    pub(super) fn make_point_get_plan(tbl: &Arc<TableInfo>, handle: i64) -> PointGetPlan {
        let cols = tbl.columns.as_deref().unwrap();
        let schema = new_schema(
            [0usize, 1]
                .iter()
                .map(|&o| {
                    Arc::new(Column {
                        ret_type: Arc::new(cols[o].field_type.clone()),
                        id: cols[o].id,
                        unique_id: 10 + o as i64,
                        index: o as isize,
                        ..Column::default()
                    })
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
        p.set_id(8);
        p
    }

    fn make_point_get_index_plan(tbl: &Arc<TableInfo>, u_val: i64) -> PointGetPlan {
        let mut p = make_point_get_plan(tbl, 0);
        p.handle = None;
        p.index_info = Some(Arc::clone(&tbl.indices.as_deref().unwrap()[1]));
        p.index_values = vec![new_int_datum(u_val)];
        p
    }

    #[tokio::test]
    async fn cached_table_point_get_and_batch_point_get_full_lifecycle_and_metrics() {
        let mut tbl_raw: TableInfo = (*table()).clone();
        tbl_raw.id = 100;
        tbl_raw.table_cache_status_type = TableCacheStatusEnable;
        let tbl = Arc::new(tbl_raw);

        // Seed 2 rows (id=1, id=2) + unique index entries (u=10 -> id=1, u=20 -> id=2)
        // using the exact tablecodec encoding helpers exercised by batch_point_get tests.
        let mut batch_snap_raw = MemSnapshot::default();
        put_row(&mut batch_snap_raw, 1, "alpha");
        put_row(&mut batch_snap_raw, 2, "beta");
        put_index(&mut batch_snap_raw, 10, 1);
        put_index(&mut batch_snap_raw, 20, 2);

        let mut pairs: Vec<(Vec<u8>, Vec<u8>)> = batch_snap_raw
            .data
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        pairs.sort_by(|a, b| a.0.cmp(&b.0));

        let tikv_batch_snap = Arc::new(batch_snap_raw);
        let tikv_point_snap = Arc::clone(&tikv_batch_snap);

        let meta_store = Arc::new(MockMetaStore {
            lock_calls: AtomicUsize::new(0),
            now_ts: ts_ms(10_000),
        });
        let (entered_tx, mut entered_rx) = watch::channel(false);
        let (release_tx, release_rx) = watch::channel(false);
        let loader = Arc::new(GatedSnapshotLoader {
            pairs: pairs.clone(),
            scan_start_ts: ts_ms(10_000),
            use_gate: AtomicBool::new(true),
            entered_tx,
            release_rx: parking_lot::Mutex::new(release_rx),
        });
        let rt = Arc::new(TableCacheRuntime::new(
            Arc::clone(&meta_store) as Arc<dyn TableCacheMetaStore>,
            Arc::clone(&loader) as Arc<dyn TableSnapshotLoader>,
            tokio::runtime::Handle::current(),
            CancellationToken::new(),
        ));

        let data = new_data();
        let mut db = DBInfo {
            id: 1,
            name: CIStr::new("test"),
            state: StatePublic,
            ..Default::default()
        };
        db.deprecated.tables = Some(vec![Arc::clone(&tbl)]);
        let mut is_builder = new_builder(None, Some(table_cache_factory(rt)), data);
        is_builder
            .init_with_db_infos(vec![db], Vec::new(), Vec::new(), 1)
            .await
            .unwrap();
        let is = Arc::new(is_builder.build(ts_ms(10_000)).await);

        async fn build_pg(
            s: &mut MockSession,
            is: &Arc<tidb_infoschema::infoschema_v2::InfoSchemaV2>,
            p: PointGetPlan,
        ) -> Result<Box<dyn Executor>, Error> {
            let mut b =
                new_executor_builder(s, Some(Arc::clone(is)), Arc::new(TelemetryInfo::default()));
            let e = b.build_point_get(s, &p).await;
            if let Some(err) = b.err {
                Err(err)
            } else {
                Ok(e.unwrap())
            }
        }

        // 1. EXPLAIN on cold cache: reads TiKV, must NOT call UpdateLockForRead.
        {
            let mut s = MockSession::new(ts_ms(10_000));
            s.snapshot = Some(Arc::clone(&tikv_point_snap) as Arc<dyn Snapshot>);
            s.vars.stmt_ctx_mut().in_explain_stmt = true;
            let mut e = build_pg(&mut s, &is, make_point_get_plan(&tbl, 1))
                .await
                .unwrap();
            assert!(
                !s.vars
                    .stmt_ctx()
                    .read_from_table_cache
                    .load(Ordering::Relaxed)
            );
            let out = rows(e.as_mut(), &s).await.unwrap();
            assert_eq!(out, vec!["1:alpha"]);
            assert_eq!(meta_store.lock_calls.load(Ordering::SeqCst), 0);
        }

        // 2. Non-EXPLAIN cold miss: reads TiKV AND triggers UpdateLockForRead once.
        {
            let mut s = MockSession::new(ts_ms(10_000));
            s.snapshot = Some(Arc::clone(&tikv_point_snap) as Arc<dyn Snapshot>);
            let gets_before = tikv_point_snap.gets.lock().len();
            let mut e = build_pg(&mut s, &is, make_point_get_plan(&tbl, 1))
                .await
                .unwrap();
            assert!(
                !s.vars
                    .stmt_ctx()
                    .read_from_table_cache
                    .load(Ordering::Relaxed)
            );
            let out = rows(e.as_mut(), &s).await.unwrap();
            assert_eq!(out, vec!["1:alpha"]);
            assert!(tikv_point_snap.gets.lock().len() > gets_before);
            entered_rx.wait_for(|v| *v).await.unwrap();
            assert_eq!(meta_store.lock_calls.load(Ordering::SeqCst), 1);
        }

        // 3. Loading in progress: falls back to TiKV WITHOUT re-triggering UpdateLockForRead.
        {
            let mut s = MockSession::new(ts_ms(10_100));
            s.snapshot = Some(Arc::clone(&tikv_point_snap) as Arc<dyn Snapshot>);
            let gets_before = tikv_point_snap.gets.lock().len();
            let mut e = build_pg(&mut s, &is, make_point_get_plan(&tbl, 1))
                .await
                .unwrap();
            assert!(
                !s.vars
                    .stmt_ctx()
                    .read_from_table_cache
                    .load(Ordering::Relaxed)
            );
            let out = rows(e.as_mut(), &s).await.unwrap();
            assert_eq!(out, vec!["1:alpha"]);
            assert!(tikv_point_snap.gets.lock().len() > gets_before);
            assert_eq!(
                meta_store.lock_calls.load(Ordering::SeqCst),
                1,
                "Loading state must NOT re-trigger UpdateLockForRead"
            );
        }

        // Release loader and wait for snapshot publication.
        release_tx.send_replace(true);
        let ct_ref = is
            .table_by_id(tidb_infoschema::infoschema_v2::Ctx::default(), 100)
            .await
            .unwrap();
        for _ in 0..100 {
            if ct_ref
                .as_cached_table()
                .unwrap()
                .try_read_from_cache(ts_ms(10_200), Duration::from_secs(3))
                .0
                .is_some()
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }

        // 4. Cache hit on PointGet (PK) + ReadFromTableCacheCounter metric.
        {
            let mut s = MockSession::new(ts_ms(10_200));
            s.snapshot = Some(Arc::clone(&tikv_point_snap) as Arc<dyn Snapshot>);
            let gets_before = tikv_point_snap.gets.lock().len();
            let metric_before = tidb_metrics::read_from_table_cache_total();

            let pg_plan: crate::glue::Plan = Arc::new(make_point_get_plan(&tbl, 1));
            let mut e = build_pg(&mut s, &is, make_point_get_plan(&tbl, 1))
                .await
                .unwrap();
            assert!(
                s.vars
                    .stmt_ctx()
                    .read_from_table_cache
                    .load(Ordering::Relaxed)
            );
            let out = rows(e.as_mut(), &s).await.unwrap();
            assert_eq!(out, vec!["1:alpha"]);
            assert_eq!(
                tikv_point_snap.gets.lock().len(),
                gets_before,
                "PointGet PK cache hit must issue 0 TiKV Get RPCs"
            );

            // Drop the executor (releasing its shared StmtCtx Arc) before finish_execute_stmt,
            // matching ExecStmt::close_record_set's lifecycle. Wrap in TestExecStmt so concurrent
            // tests that toggle global logger / slow-log / stmt-summary settings are isolated.
            drop(e);
            let mut stmt = crate::testutil::TestExecStmt::new(
                "SELECT id, c FROM t WHERE id = 1".to_owned(),
                Some(pg_plan),
                Some(Arc::clone(&is)),
            )
            .await;
            stmt.finish_execute_stmt(&mut s, ts_ms(10_200), None, false);
            assert_eq!(
                tidb_metrics::read_from_table_cache_total(),
                metric_before + 1
            );
        }

        // 4b. Cache hit on PointGet (Unique Index u = 10) with 0 TiKV RPCs.
        {
            let mut s = MockSession::new(ts_ms(10_200));
            s.snapshot = Some(Arc::clone(&tikv_point_snap) as Arc<dyn Snapshot>);
            let gets_before = tikv_point_snap.gets.lock().len();
            let mut e = build_pg(&mut s, &is, make_point_get_index_plan(&tbl, 10))
                .await
                .unwrap();
            assert!(
                s.vars
                    .stmt_ctx()
                    .read_from_table_cache
                    .load(Ordering::Relaxed)
            );
            let out = rows(e.as_mut(), &s).await.unwrap();
            assert_eq!(out, vec!["1:alpha"]);
            assert_eq!(
                tikv_point_snap.gets.lock().len(),
                gets_before,
                "PointGet Unique Index cache hit must issue 0 TiKV Get RPCs"
            );
        }

        // 5. Cache hit on BatchPointGet (PK handles [1, 2]) with 0 TiKV BatchGet RPCs.
        {
            let mut s = MockSession::new(ts_ms(10_200));
            s.snapshot = Some(Arc::clone(&tikv_batch_snap) as Arc<dyn Snapshot>);
            let calls_before = tikv_batch_snap.batch_gets.lock().len();
            let mut b = new_executor_builder(
                &s,
                Some(Arc::clone(&is)),
                Arc::new(TelemetryInfo::default()),
            );
            let mut e = b
                .build_batch_point_get(&mut s, &plan(&tbl, &[1, 2]))
                .await
                .unwrap();
            assert!(b.err.is_none());
            assert!(
                s.vars
                    .stmt_ctx()
                    .read_from_table_cache
                    .load(Ordering::Relaxed)
            );
            let out = rows(e.as_mut(), &s).await.unwrap();
            assert_eq!(out, vec!["1:alpha", "2:beta"]);
            assert_eq!(
                tikv_batch_snap.batch_gets.lock().len(),
                calls_before,
                "BatchPointGet PK cache hit must issue 0 TiKV BatchGet RPCs"
            );
        }

        // 5b. Cache hit on BatchPointGet (Unique Index u IN (20, 10)) with 0 TiKV BatchGet RPCs.
        {
            let mut s = MockSession::new(ts_ms(10_200));
            s.snapshot = Some(Arc::clone(&tikv_batch_snap) as Arc<dyn Snapshot>);
            let calls_before = tikv_batch_snap.batch_gets.lock().len();
            let mut b = new_executor_builder(
                &s,
                Some(Arc::clone(&is)),
                Arc::new(TelemetryInfo::default()),
            );
            let mut e = b
                .build_batch_point_get(&mut s, &index_plan(&tbl, &[20, 10]))
                .await
                .unwrap();
            assert!(b.err.is_none());
            assert!(
                s.vars
                    .stmt_ctx()
                    .read_from_table_cache
                    .load(Ordering::Relaxed)
            );
            let out = rows(e.as_mut(), &s).await.unwrap();
            assert_eq!(out, vec!["2:beta", "1:alpha"]);
            assert_eq!(
                tikv_batch_snap.batch_gets.lock().len(),
                calls_before,
                "BatchPointGet Unique Index cache hit must issue 0 TiKV BatchGet RPCs"
            );
        }

        // 5c. Missing keys on PointGet (PK & Unique Index) and BatchPointGet (mixed hit/miss +
        // duplicate handles + multi-chunk pagination + close/re-open) via zero-copy cache path.
        {
            // PointGet PK miss & Unique Index miss -> 0 rows, 0 TiKV RPCs.
            let mut s = MockSession::new(ts_ms(10_200));
            s.snapshot = Some(Arc::clone(&tikv_point_snap) as Arc<dyn Snapshot>);
            let gets_before = tikv_point_snap.gets.lock().len();
            let mut e_pk_miss = build_pg(&mut s, &is, make_point_get_plan(&tbl, 999))
                .await
                .unwrap();
            assert!(rows(e_pk_miss.as_mut(), &s).await.unwrap().is_empty());
            let mut e_idx_miss = build_pg(&mut s, &is, make_point_get_index_plan(&tbl, 999))
                .await
                .unwrap();
            assert!(rows(e_idx_miss.as_mut(), &s).await.unwrap().is_empty());
            assert_eq!(tikv_point_snap.gets.lock().len(), gets_before);

            // BatchPointGet mixed hit/miss + duplicate handle [2, 999, 1, 2], paginated 1 row per
            // chunk, then closed and re-opened to verify cached_value_indices reset cleanly.
            let mut s = MockSession::new(ts_ms(10_200));
            s.snapshot = Some(Arc::clone(&tikv_batch_snap) as Arc<dyn Snapshot>);
            let calls_before = tikv_batch_snap.batch_gets.lock().len();
            let mut b = new_executor_builder(
                &s,
                Some(Arc::clone(&is)),
                Arc::new(TelemetryInfo::default()),
            );
            let mut e = b
                .build_batch_point_get(&mut s, &plan(&tbl, &[2, 999, 1, 2]))
                .await
                .unwrap();
            assert!(b.err.is_none());
            for pass in 0..2 {
                let ctx = ExecCtx::new(s.vars.stmt_ctx_arc());
                exec::open(&ctx, e.as_mut()).await.unwrap();
                let mut got = Vec::new();
                loop {
                    let mut chk = tidb_chunk::chunk::new_chunk_with_capacity(
                        e.base().meta.ret_field_types(),
                        1,
                    );
                    exec::next(&ctx, e.as_mut(), &mut chk).await.unwrap();
                    if chk.num_rows() == 0 {
                        break;
                    }
                    assert_eq!(chk.num_rows(), 1);
                    let r = chk.get_row(0);
                    got.push(format!(
                        "{}:{}",
                        r.get_int64(0),
                        std::str::from_utf8(r.get_string(1)).unwrap()
                    ));
                }
                exec::close(e.as_mut()).await.unwrap();
                assert_eq!(
                    got,
                    vec!["2:beta", "1:alpha"],
                    "pass {pass} mismatch on paginated cached BatchPointGet"
                );
            }
            assert_eq!(tikv_batch_snap.batch_gets.lock().len(), calls_before);

            // BatchPointGet Unique Index mixed hit/miss [999, 20, 10, 20] (deduped).
            let mut s = MockSession::new(ts_ms(10_200));
            s.snapshot = Some(Arc::clone(&tikv_batch_snap) as Arc<dyn Snapshot>);
            let mut b = new_executor_builder(
                &s,
                Some(Arc::clone(&is)),
                Arc::new(TelemetryInfo::default()),
            );
            let mut e = b
                .build_batch_point_get(&mut s, &index_plan(&tbl, &[999, 20, 10, 20]))
                .await
                .unwrap();
            assert!(b.err.is_none());
            let out = rows(e.as_mut(), &s).await.unwrap();
            assert_eq!(out, vec!["2:beta", "1:alpha"]);
            assert_eq!(tikv_batch_snap.batch_gets.lock().len(), calls_before);
        }

        // 6. TableCacheStatusSwitching skips cache and reads TiKV directly.
        {
            let mut sw_tbl = (*tbl).clone();
            sw_tbl.table_cache_status_type = TableCacheStatusSwitching;
            let sw_tbl = Arc::new(sw_tbl);
            let mut s = MockSession::new(ts_ms(10_200));
            s.snapshot = Some(Arc::clone(&tikv_point_snap) as Arc<dyn Snapshot>);
            let gets_before = tikv_point_snap.gets.lock().len();
            let mut e = build_pg(&mut s, &is, make_point_get_plan(&sw_tbl, 1))
                .await
                .unwrap();
            assert!(
                !s.vars
                    .stmt_ctx()
                    .read_from_table_cache
                    .load(Ordering::Relaxed)
            );
            let out = rows(e.as_mut(), &s).await.unwrap();
            assert_eq!(out, vec!["1:alpha"]);
            assert!(tikv_point_snap.gets.lock().len() > gets_before);
        }

        // 7. Stale read on cached table is rejected with Go's exact error.
        {
            let mut s = MockSession::new(ts_ms(10_200));
            s.snapshot = Some(Arc::clone(&tikv_point_snap) as Arc<dyn Snapshot>);
            s.vars.state.txn_ctx.is_staleness = true;
            let err = build_pg(&mut s, &is, make_point_get_plan(&tbl, 1))
                .await
                .err()
                .unwrap();
            assert_eq!(err.to_string(), "can not stale read cache table");
        }
    }
}

/// Regression test for #1533: both `EXPLAIN ANALYZE` and `EXPLAIN FOR CONNECTION` render
/// `Batch_Point_Get`'s `RU`, `BatchGet:{num_rpc, total_time}`, `time_detail`, and `scan_detail`.
#[tokio::test]
async fn explain_analyze_and_explain_for_connection_render_batch_point_get_snapshot_stats_and_ru() {
    use tidb_execdetails::clientgo::{AtomicRUDetails, RUDetails, ScanDetail, TimeDetail};
    use tidb_execdetails::execdetails::RuntimeStatsColl;
    use tidb_planner::core::common_plans::Explain;

    struct StatsBatchSnapshot {
        inner: MemSnapshot,
    }
    impl Getter for StatsBatchSnapshot {
        fn get<'a>(
            &'a self,
            ctx: &'a Context,
            k: &'a Key,
            opts: &'a [GetOption],
        ) -> KvFuture<'a, ValueEntry> {
            self.inner.get(ctx, k, opts)
        }
    }
    impl Retriever for StatsBatchSnapshot {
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
    impl BatchGetter for StatsBatchSnapshot {
        fn batch_get<'a>(
            &'a self,
            ctx: &'a Context,
            keys: &'a [Key],
            opts: &'a [BatchGetOption],
        ) -> KvFuture<'a, HashMap<Vec<u8>, ValueEntry>> {
            if let Some(stats) = self.inner.runtime_stats.lock().as_ref() {
                stats.record_rpc("BatchGet", 230_000);
                stats.record_time_detail(TimeDetail {
                    kv_read_wall_time: 90_000,
                    total_rpc_wall_time: 105_000,
                    ..Default::default()
                });
                stats.record_scan_detail(ScanDetail {
                    total_keys: keys.len() as i64,
                    processed_keys: keys.len() as i64,
                    processed_keys_size: (keys.len() as i64) * 42,
                    get_snapshot_duration: 7_500,
                    rocksdb_block_cache_hit_count: 3,
                    ..Default::default()
                });
            }
            if let Some(ru) = ctx.ru_details() {
                ru.add(RUDetails::new_with(0.475, 0.0, 0));
            }
            self.inner.batch_get(ctx, keys, opts)
        }
    }
    impl Snapshot for StatsBatchSnapshot {
        fn set_option(&self, opt: isize, val: OptionValue) {
            self.inner.set_option(opt, val);
        }
    }

    let tbl = table();
    let mut inner = MemSnapshot::default();
    for (h, u, c) in [(1, 10, "a"), (2, 20, "b"), (3, 30, "c")] {
        put_row(&mut inner, h, c);
        put_index(&mut inner, u, h);
    }
    let snap = Arc::new(StatsBatchSnapshot { inner });

    // Unique index lookup triggers 2 BatchGet RPCs (index keys + record keys).
    let mut s = MockSession::new(u64::MAX);
    let mut sc = tidb_sessionctx::stmtctx::new_stmt_ctx();
    sc.runtime_stats_coll = Some(RuntimeStatsColl::new(None));
    s.vars.set_stmt_ctx(Arc::new(sc));
    s.snapshot = Some(Arc::clone(&snap) as Arc<dyn Snapshot>);

    let mut bp = index_plan(&tbl, &[20, 30]);
    bp.base
        .plan
        .set_stats(Some(Arc::new(tidb_planner::property::StatsInfo {
            row_count: 2.0,
            ..Default::default()
        })));
    let target: crate::glue::Plan = Arc::new(bp);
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
    assert!(exec_info.contains("RU:0.95"), "exec_info={exec_info}");
    assert!(
        exec_info.contains("BatchGet:{num_rpc:2, total_time:460µs}"),
        "exec_info={exec_info}"
    );
    assert!(
        exec_info.contains("time_detail: {total_kv_read_wall_time: 180µs, tikv_wall_time: 210µs}"),
        "exec_info={exec_info}"
    );
    assert!(
        exec_info.contains(
            "scan_detail: {total_process_keys: 4, total_process_keys_size: 168, total_keys: 4, get_snapshot_time: 15µs, rocksdb: {block: {cache_hit_count: 6}}}"
        ),
        "exec_info={exec_info}"
    );

    // EXPLAIN FOR CONNECTION renders the recorded RuntimeStatsColl identically.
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

/// Release microbenchmark for #658 P2: compares `PointGetExecutor` and `BatchPointGetExec`
/// (10-key) on a 10,000-row cached table BEFORE (`CacheTableSnapshot` wrapper) vs AFTER
/// (direct zero-copy `ImmutableKvCache` read) at `t = 1, 4, 8` (3-run median).
#[test]
#[ignore]
fn bench_658_p2_cached_table_point_and_batch_point_get() {
    use std::sync::Barrier;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::{Duration, Instant};
    use tidb_infoschema::autoid::Allocators;
    use tidb_infoschema::table::ImmutableKvCacheBuilder;
    use tidb_infoschema::tables::table_from_meta;
    use tidb_kv::key::{Handle, IntHandle};
    use tidb_kv::kv::Snapshot;

    const ROWS: i64 = 10_000;
    const BATCH_KEYS: usize = 10;
    const THREADS: [usize; 3] = [1, 4, 8];
    const RUNS: usize = 3;
    const SECS: f64 = 1.5;

    let tbl = table();
    let mut mem = MemSnapshot::default();
    for id in 1..=ROWS {
        let val_str = format!("row-payload-value-{id:06}-padding-for-realistic-size");
        put_row(&mut mem, id, &val_str);
    }
    let mut kvs: Vec<(Vec<u8>, Vec<u8>)> = mem
        .data
        .iter()
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    kvs.sort_by(|a, b| a.0.cmp(&b.0));
    let mut builder = ImmutableKvCacheBuilder::new(64 * 1024 * 1024);
    for (k, v) in &kvs {
        builder.push(k, v).unwrap();
    }
    let cache = Arc::new(builder.finish());
    let base_snap: Arc<dyn Snapshot> = Arc::new(MemSnapshot::default());
    let wrapped_snap: Arc<dyn Snapshot> = Arc::new(CacheTableSnapshot::new(
        Arc::clone(&base_snap),
        Some(Arc::clone(&cache)),
    ));

    let median = |mut v: Vec<f64>| -> f64 {
        v.sort_by(|a, b| a.total_cmp(b));
        v[v.len() / 2]
    };

    let run_mt = |name: &str, make_worker: &(dyn Fn(usize) -> Box<dyn FnMut() + Send> + Sync)| {
        println!("\n--- {name} ---");
        let mut meds = Vec::new();
        for &t in &THREADS {
            let mut runs = Vec::with_capacity(RUNS);
            for _ in 0..RUNS {
                let barrier = Arc::new(Barrier::new(t + 1));
                let stop = Arc::new(AtomicBool::new(false));
                let mut hs = Vec::with_capacity(t);
                for tid in 0..t {
                    let b = Arc::clone(&barrier);
                    let st = Arc::clone(&stop);
                    let mut step = make_worker(tid);
                    hs.push(std::thread::spawn(move || {
                        b.wait();
                        let mut ops = 0u64;
                        while !st.load(Ordering::Relaxed) {
                            for _ in 0..32 {
                                step();
                                ops += 1;
                            }
                        }
                        ops
                    }));
                }
                barrier.wait();
                let t0 = Instant::now();
                // Synchronous OS-thread benchmark driver (not a Tokio worker).
                #[allow(clippy::disallowed_methods)]
                std::thread::sleep(Duration::from_secs_f64(SECS));
                stop.store(true, Ordering::Relaxed);
                let total: u64 = hs.into_iter().map(|h| h.join().unwrap()).sum();
                runs.push(total as f64 / t0.elapsed().as_secs_f64());
            }
            let med = median(runs.clone());
            meds.push(med);
            println!(
                "  t={t}: {:>9.1} kops/s (runs: {:.1}/{:.1}/{:.1})",
                med / 1e3,
                runs[0] / 1e3,
                runs[1] / 1e3,
                runs[2] / 1e3
            );
        }
        println!("  summary: t8/t1 = {:.2}x", meds[2] / meds[0]);
        meds
    };

    // 1. PointGetExecutor BEFORE (CacheTableSnapshot) vs AFTER (direct zero-copy cache_table).
    let make_pg_worker = |use_direct: bool| {
        let tbl = Arc::clone(&tbl);
        let cache = Arc::clone(&cache);
        let base_snap = Arc::clone(&base_snap);
        let wrapped_snap = Arc::clone(&wrapped_snap);
        move |tid: usize| -> Box<dyn FnMut() + Send> {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            let mut s = MockSession::new(u64::MAX);
            s.snapshot = Some(if use_direct {
                Arc::clone(&base_snap)
            } else {
                Arc::clone(&wrapped_snap)
            });
            let mut p = cached_table_point_get_tests::make_point_get_plan(&tbl, 1);
            let mut b = new_executor_builder(&s, None, Arc::new(TelemetryInfo::default()));
            let mut exec_box = rt.block_on(b.build_point_get(&mut s, &p)).unwrap();
            if use_direct {
                let pg = exec_box
                    .as_any_mut()
                    .unwrap()
                    .downcast_mut::<crate::point_get::PointGetExecutor>()
                    .unwrap();
                pg.set_cache_table_for_bench(Arc::clone(&cache));
            }
            let mut chk = exec::new_first_chunk(exec_box.as_ref());
            let ctx = ExecCtx::new(s.vars.stmt_ctx_arc());
            let mut state = ((tid as u64 + 1) * 0x9E37_79B9_7F4A_7C15) | 1;
            Box::new(move || {
                state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
                let id = ((state >> 33) as i64 % ROWS) + 1;
                p.handle = Some(Handle::Int(IntHandle(id)));
                exec_box
                    .as_any_mut()
                    .unwrap()
                    .downcast_mut::<crate::point_get::PointGetExecutor>()
                    .unwrap()
                    .init(&mut s, &p);
                rt.block_on(async {
                    exec::open(&ctx, exec_box.as_mut()).await.unwrap();
                    exec::next(&ctx, exec_box.as_mut(), &mut chk).await.unwrap();
                    exec::close(exec_box.as_mut()).await.unwrap();
                });
                std::hint::black_box(chk.num_rows());
            })
        }
    };

    let pg_before = run_mt(
        "PointGetExecutor (10k cached rows) BEFORE: CacheTableSnapshot",
        &make_pg_worker(false),
    );
    let pg_after = run_mt(
        "PointGetExecutor (10k cached rows) AFTER: direct zero-copy ImmutableKvCache",
        &make_pg_worker(true),
    );
    println!(
        "\nPointGet speedup: t1={:.2}x  t4={:.2}x  t8={:.2}x",
        pg_after[0] / pg_before[0],
        pg_after[1] / pg_before[1],
        pg_after[2] / pg_before[2]
    );

    // 2. BatchPointGetExec (10 keys) BEFORE (CacheTableSnapshot) vs AFTER (direct zero-copy).
    let make_bpg_worker = |use_direct: bool| {
        let tbl = Arc::clone(&tbl);
        let cache = Arc::clone(&cache);
        let base_snap = Arc::clone(&base_snap);
        let wrapped_snap = Arc::clone(&wrapped_snap);
        move |tid: usize| -> Box<dyn FnMut() + Send> {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            let mut s = MockSession::new(u64::MAX);
            s.snapshot = Some(if use_direct {
                Arc::clone(&base_snap)
            } else {
                Arc::clone(&wrapped_snap)
            });
            let base_id = ((tid as i64 * 977) % (ROWS - BATCH_KEYS as i64)) + 1;
            let handles: Vec<i64> = (0..BATCH_KEYS as i64).map(|i| base_id + i).collect();
            let bp = plan(&tbl, &handles);
            let mut b = new_executor_builder(&s, None, Arc::new(TelemetryInfo::default()));
            let mut exec_box = rt.block_on(b.build_batch_point_get(&mut s, &bp)).unwrap();
            if use_direct {
                let bpg = exec_box
                    .as_any_mut()
                    .unwrap()
                    .downcast_mut::<BatchPointGetExec>()
                    .unwrap();
                bpg.set_cache_table_for_bench(Arc::clone(&cache));
            }
            let mut chk = exec::new_first_chunk(exec_box.as_ref());
            let ctx = ExecCtx::new(s.vars.stmt_ctx_arc());
            Box::new(move || {
                rt.block_on(async {
                    exec::open(&ctx, exec_box.as_mut()).await.unwrap();
                    exec::next(&ctx, exec_box.as_mut(), &mut chk).await.unwrap();
                    exec::close(exec_box.as_mut()).await.unwrap();
                });
                std::hint::black_box(chk.num_rows());
            })
        }
    };

    let bpg_before = run_mt(
        "BatchPointGetExec (10 keys, 10k cached rows) BEFORE: CacheTableSnapshot",
        &make_bpg_worker(false),
    );
    let bpg_after = run_mt(
        "BatchPointGetExec (10 keys, 10k cached rows) AFTER: direct zero-copy ImmutableKvCache",
        &make_bpg_worker(true),
    );
    println!(
        "\nBatchPointGet(10) speedup: t1={:.2}x  t4={:.2}x  t8={:.2}x",
        bpg_after[0] / bpg_before[0],
        bpg_after[1] / bpg_before[1],
        bpg_after[2] / bpg_before[2]
    );

    // 3. CachedTableImpl::try_read_from_cache (ArcSwap Guard) scaling at t=1/4/8.
    let ct_rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let mut cached_tbl_info = (*tbl).clone();
    cached_tbl_info.table_cache_status_type = tidb_model::TableCacheStatusEnable;
    let ts_ms = |ms: u64| ms << 18;
    let runtime = cached_table_point_get_tests::make_bench_runtime(
        kvs,
        ts_ms(10_000),
        ct_rt.handle().clone(),
    );
    let tbl_ref = table_from_meta(Allocators::default(), Arc::new(cached_tbl_info)).unwrap();
    let ct = tbl_ref.as_cached_table().unwrap();
    ct.init(runtime).unwrap();
    ct.update_lock_for_read(ts_ms(10_000), Duration::from_secs(60));
    ct_rt.block_on(async {
        for _ in 0..200 {
            if ct
                .try_read_from_cache(ts_ms(10_100), Duration::from_secs(60))
                .0
                .is_some()
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    });
    assert!(
        ct.try_read_from_cache(ts_ms(10_100), Duration::from_secs(60))
            .0
            .is_some()
    );
    let make_try_read_worker = {
        let tbl_ref = Arc::clone(&tbl_ref);
        move |_tid: usize| -> Box<dyn FnMut() + Send> {
            let tbl_ref = Arc::clone(&tbl_ref);
            Box::new(move || {
                let (snap, _) = tbl_ref
                    .as_cached_table()
                    .unwrap()
                    .try_read_from_cache(ts_ms(10_100), Duration::from_secs(60));
                std::hint::black_box(snap);
            })
        }
    };
    run_mt(
        "CachedTableImpl::try_read_from_cache AFTER: ArcSwap::load() guard",
        &make_try_read_worker,
    );
}
