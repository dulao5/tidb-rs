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
        columns: cols.to_vec(),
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

    // Cached table: D06.4 part 2.
    let ct = tweak(|t| t.table_cache_status_type = tidb_model::TableCacheStatusEnable);
    let err = build(&mut s, plan(&ct, &[1])).await.err().unwrap();
    assert_eq!(blocked_by(&err), Some("D06.4"));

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
    assert_eq!(blocked_by(&err), Some("D06.4"));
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
