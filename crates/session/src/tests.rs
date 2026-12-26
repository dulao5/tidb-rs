//! Unit tests of the session (`specs/D05.3-session/spec.md` §3.4, §5): the statement path
//! over a mock store and TSO, the fallback checkpoint (VS1 plan §4.6), the result dropped
//! half-way, the kill signal of the coprocessor client, and end-to-end statement execution
//! (with `tidb_executor::testutil::MockPhysicalPlan` for step-by-step executor driver tests).
#![expect(
    clippy::disallowed_methods,
    reason = "test code: blocking waits on the test thread are fine"
)]

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::Ordering::SeqCst;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize};

use futures::FutureExt;
use parking_lot::Mutex;
use tidb_base::Error;
use tidb_base::blocked::blocked_by;
use tidb_executor::adapter::ExecStmt;
use tidb_executor::glue::SessionContext;
use tidb_executor::select::reset_context_of_stmt;
use tidb_executor::testutil::{mock_plan, mock_plan_of_kind};
use tidb_kv::Context;
use tidb_kv::key::Key;
use tidb_kv::kv::{
    BatchGetOption, BatchGetter, Client, GetOption, Getter, Iterator as KvIterator, KvFuture,
    OptionValue, Retriever, Snapshot, Storage, Transaction, TxnOption, ValueEntry,
};
use tidb_kv::version::Version;
use tidb_parser::ast;
use tidb_sessionctx::variable::session::GlobalVarAccessor;
use tidb_sessiontxn::sctx::{Oracle, TsFuture};

use crate::session::run_stmt;
use crate::{Dialect, Session};

/// The executors' tasks on the session's ExecPool (#363).
mod exec_pool;

// ---------------------------------------------------------------- mocks

struct Defaults;

impl GlobalVarAccessor for Defaults {
    fn get_global_sys_var(&self, name: &str) -> Result<String, Error> {
        Ok(tidb_sessionctx::variable::get_sys_var(name)
            .map(|v| v.value.clone())
            .unwrap_or_default())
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

/// The rows of the mock store (key → value), shared by its snapshots.
type MockRows = Arc<Mutex<HashMap<Vec<u8>, Vec<u8>>>>;

/// Captured `(op, encoded_resource_group_tag)` per KV / coprocessor request sent through
/// [`MockStore`].
type CapturedTags = Arc<Mutex<Vec<(&'static str, Vec<u8>)>>>;

/// Captured `(op, trace_info)` per KV / coprocessor request sent through [`MockStore`].
type CapturedTraceInfos = Arc<Mutex<Vec<(&'static str, Option<tidb_kv::TraceInfo>)>>>;

/// A snapshot of the mock store: it has the rows a test put there (none by default).
struct MockSnapshot {
    rows: MockRows,
    tagger: Mutex<Option<Arc<tidb_kv::copr::ResourceGroupTagBuilder>>>,
    captured_tags: CapturedTags,
    captured_trace_infos: CapturedTraceInfos,
}

impl MockSnapshot {
    fn new(
        rows: MockRows,
        captured_tags: CapturedTags,
        captured_trace_infos: CapturedTraceInfos,
    ) -> Self {
        Self {
            rows,
            tagger: Mutex::new(None),
            captured_tags,
            captured_trace_infos,
        }
    }

    fn record_tag(&self, op: &'static str, first_key: &[u8]) {
        let tag = self.tagger.lock().as_ref().map_or_else(Vec::new, |t| {
            tidb_store::util::resourcegrouptag::encode_tag_with_key(t, first_key)
        });
        self.captured_tags.lock().push((op, tag));
    }
}

impl Getter for MockSnapshot {
    fn get<'a>(
        &'a self,
        ctx: &'a Context,
        k: &'a Key,
        _: &'a [GetOption],
    ) -> KvFuture<'a, ValueEntry> {
        self.record_tag("get", &k.0);
        self.captured_trace_infos
            .lock()
            .push(("get", ctx.trace_info().cloned()));
        let v = self.rows.lock().get(&k.0).cloned();
        Box::pin(async move {
            match v {
                Some(v) => Ok(tidb_kv::kv::new_value_entry(v, 0)),
                None => Err(tidb_kv::error::ErrNotExist.clone()),
            }
        })
    }
}
/// An iterator over a sorted copy of the mock store's rows in a key range.
struct MockIter {
    rows: Vec<(Key, Vec<u8>)>,
    pos: usize,
}

static MOCK_EMPTY_KEY: Key = Key(Vec::new());

impl KvIterator for MockIter {
    fn valid(&self) -> bool {
        self.pos < self.rows.len()
    }
    fn key(&self) -> &Key {
        self.rows.get(self.pos).map_or(&MOCK_EMPTY_KEY, |r| &r.0)
    }
    fn value(&self) -> &[u8] {
        self.rows.get(self.pos).map_or(&[], |r| &r.1)
    }
    fn next(&mut self) -> KvFuture<'_, ()> {
        self.pos += 1;
        Box::pin(async { Ok(()) })
    }
    fn close(&mut self) {}
}

impl Retriever for MockSnapshot {
    /// The rows in `[k, upper_bound)` (an empty upper bound is unbounded), in key order.
    fn iter<'a: 'f, 'f>(
        &'a self,
        k: &'f Key,
        upper_bound: &'f Key,
    ) -> KvFuture<'f, Box<dyn KvIterator + 'a>> {
        self.record_tag("iter", &k.0);
        let mut rows: Vec<(Key, Vec<u8>)> = self
            .rows
            .lock()
            .iter()
            .filter(|(key, _)| {
                key.as_slice() >= k.0.as_slice()
                    && (upper_bound.0.is_empty() || key.as_slice() < upper_bound.0.as_slice())
            })
            .map(|(key, v)| (Key(key.clone()), v.clone()))
            .collect();
        rows.sort_by(|a, b| a.0.0.cmp(&b.0.0));
        Box::pin(async move { Ok(Box::new(MockIter { rows, pos: 0 }) as Box<dyn KvIterator>) })
    }
    fn iter_reverse<'a: 'f, 'f>(
        &'a self,
        k: &'f Key,
        lower_bound: &'f Key,
    ) -> KvFuture<'f, Box<dyn KvIterator + 'a>> {
        self.record_tag("iter_reverse", &k.0);
        let mut rows: Vec<(Key, Vec<u8>)> = self
            .rows
            .lock()
            .iter()
            .filter(|(key, _)| {
                (k.0.is_empty() || key.as_slice() < k.0.as_slice())
                    && key.as_slice() >= lower_bound.0.as_slice()
            })
            .map(|(key, v)| (Key(key.clone()), v.clone()))
            .collect();
        rows.sort_by(|a, b| b.0.0.cmp(&a.0.0));
        Box::pin(async move { Ok(Box::new(MockIter { rows, pos: 0 }) as Box<dyn KvIterator>) })
    }
}
impl BatchGetter for MockSnapshot {
    /// The rows of `keys` that the store has (a missing key is not in the map, as client-go's).
    fn batch_get<'a>(
        &'a self,
        ctx: &'a Context,
        keys: &'a [Key],
        _: &'a [BatchGetOption],
    ) -> KvFuture<'a, HashMap<Vec<u8>, ValueEntry>> {
        let first_key = keys.first().map_or(&[][..], |k| k.0.as_slice());
        self.record_tag("batch_get", first_key);
        self.captured_trace_infos
            .lock()
            .push(("batch_get", ctx.trace_info().cloned()));
        let rows = self.rows.lock();
        let found: HashMap<Vec<u8>, ValueEntry> = keys
            .iter()
            .filter_map(|k| {
                rows.get(&k.0)
                    .map(|v| (k.0.clone(), tidb_kv::kv::new_value_entry(v.clone(), 0)))
            })
            .collect();
        Box::pin(async move { Ok(found) })
    }
}
impl Snapshot for MockSnapshot {
    fn set_option(&self, opt: isize, val: OptionValue) {
        if opt == tidb_kv::option::ResourceGroupTagger {
            if let Some(tagger) = val.downcast_ref::<Arc<tidb_kv::copr::ResourceGroupTagBuilder>>()
            {
                *self.tagger.lock() = Some(Arc::clone(tagger));
            } else if let Some(tagger) =
                val.downcast_ref::<Option<Arc<tidb_kv::copr::ResourceGroupTagBuilder>>>()
            {
                *self.tagger.lock() = tagger.clone();
            }
        }
    }
}

/// A read-only transaction.
struct MockTxn {
    start_ts: u64,
    /// The transaction has writes (`MockStore::writes` when it began).
    writes: bool,
    log: Arc<Mutex<Vec<String>>>,
    rows: MockRows,
    captured_tags: CapturedTags,
    captured_trace_infos: CapturedTraceInfos,
}

impl Getter for MockTxn {
    fn get<'a>(
        &'a self,
        _: &'a Context,
        _: &'a Key,
        _: &'a [GetOption],
    ) -> KvFuture<'a, ValueEntry> {
        unimplemented!()
    }
}
impl Retriever for MockTxn {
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
impl BatchGetter for MockTxn {
    fn batch_get<'a>(
        &'a self,
        _: &'a Context,
        _: &'a [Key],
        _: &'a [BatchGetOption],
    ) -> KvFuture<'a, HashMap<Vec<u8>, ValueEntry>> {
        unimplemented!()
    }
}
impl Transaction for MockTxn {
    fn size(&self) -> isize {
        0
    }
    fn len(&self) -> isize {
        0
    }
    fn commit<'a>(&'a mut self, _: &'a Context) -> KvFuture<'a, ()> {
        self.log.lock().push(format!("commit {}", self.start_ts));
        Box::pin(async { Ok(()) })
    }
    fn rollback(&mut self) -> Result<(), Error> {
        self.log.lock().push(format!("rollback {}", self.start_ts));
        Ok(())
    }
    fn string(&self) -> String {
        format!("txn {}", self.start_ts)
    }
    fn set_option(&mut self, _: isize, _: OptionValue) {}
    fn get_option(&self, _: isize) -> Option<&(dyn std::any::Any + Send + Sync)> {
        None
    }
    fn is_read_only(&self) -> bool {
        !self.writes
    }
    fn start_ts(&self) -> u64 {
        self.start_ts
    }
    fn valid(&self) -> bool {
        true
    }
    fn get_snapshot(&self) -> Arc<dyn Snapshot> {
        Arc::new(MockSnapshot::new(
            Arc::clone(&self.rows),
            Arc::clone(&self.captured_tags),
            Arc::clone(&self.captured_trace_infos),
        ))
    }
    fn is_pessimistic(&self) -> bool {
        false
    }
}

type TidbCopHandler = Arc<dyn Fn(&tidb_kv::kv::Request) -> Vec<u8> + Send + Sync>;

/// A store whose TSO counts requests and waits; each request gets `step` more than the last
/// (`step == 0`: always 100).
#[derive(Default)]
struct MockStore {
    next: AtomicU64,
    /// The transactions it begins have writes.
    writes: AtomicBool,
    step: u64,
    requests: AtomicUsize,
    waits: Arc<AtomicUsize>,
    log: Arc<Mutex<Vec<String>>>,
    rows: MockRows,
    captured_tags: CapturedTags,
    captured_trace_infos: CapturedTraceInfos,
    /// The region split keys of a TiKV-like store (`store.(tikv.Storage)`): `None` is a
    /// store without a region cache.
    region_splits: Mutex<Option<Vec<Vec<u8>>>>,
    /// Optional handler for `kv.TiDB` cluster-table DAG coprocessor requests in tests.
    tidb_cop_handler: Mutex<Option<TidbCopHandler>>,
}

impl tidb_kv::kv::RegionCacheStorage for MockStore {
    /// The regions between consecutive split keys that overlap `[start_key, end_key)`; the
    /// first region starts at the empty key and the last ends at it.
    fn load_regions_in_key_range<'a>(
        &'a self,
        _max_sleep_ms: isize,
        start_key: &'a Key,
        end_key: &'a Key,
    ) -> KvFuture<'a, Vec<tidb_kv::KeyRange>> {
        let mut bounds = vec![Vec::new()];
        let mut splits = self.region_splits.lock().clone().unwrap_or_default();
        splits.sort();
        bounds.extend(splits);
        bounds.push(Vec::new());
        let regions: Vec<tidb_kv::KeyRange> = bounds
            .windows(2)
            .filter(|w| {
                (w[1].is_empty() || w[1].as_slice() > start_key.0.as_slice())
                    && (end_key.0.is_empty() || w[0].as_slice() < end_key.0.as_slice())
            })
            .map(|w| tidb_kv::KeyRange {
                start_key: Key(w[0].clone()),
                end_key: Key(w[1].clone()),
            })
            .collect();
        Box::pin(async move { Ok(regions) })
    }
}

impl MockStore {
    fn new(step: u64) -> Arc<MockStore> {
        Arc::new(MockStore {
            step,
            ..MockStore::default()
        })
    }
}

impl Oracle for MockStore {
    fn get_timestamp_async(&self, _: &str) -> TsFuture {
        self.requests.fetch_add(1, SeqCst);
        let ts = if self.step == 0 {
            100
        } else {
            self.next.fetch_add(self.step, SeqCst) + self.step
        };
        let waits = Arc::clone(&self.waits);
        async move {
            waits.fetch_add(1, SeqCst);
            Ok(ts)
        }
        .boxed()
    }
    fn get_low_resolution_timestamp_async(&self, s: &str) -> TsFuture {
        self.get_timestamp_async(s)
    }
}

impl Storage for MockStore {
    fn begin<'a>(&'a self, opts: &'a [TxnOption]) -> KvFuture<'a, Box<dyn Transaction>> {
        let start_ts = opts
            .iter()
            .find_map(|o| match o {
                TxnOption::StartTS(ts) => Some(*ts),
                _ => None,
            })
            .expect("a start ts");
        self.log.lock().push(format!("begin {start_ts}"));
        let log = Arc::clone(&self.log);
        let rows = Arc::clone(&self.rows);
        let captured_tags = Arc::clone(&self.captured_tags);
        let captured_trace_infos = Arc::clone(&self.captured_trace_infos);
        Box::pin(async move {
            Ok(Box::new(MockTxn {
                start_ts,
                writes: self.writes.load(SeqCst),
                log,
                rows,
                captured_tags,
                captured_trace_infos,
            }) as Box<dyn Transaction>)
        })
    }
    fn get_snapshot(&self, _: Version) -> Arc<dyn Snapshot> {
        Arc::new(MockSnapshot::new(
            Arc::clone(&self.rows),
            Arc::clone(&self.captured_tags),
            Arc::clone(&self.captured_trace_infos),
        ))
    }
    fn get_client(&self) -> Arc<dyn Client> {
        Arc::new(MockClient {
            rows: Arc::clone(&self.rows),
            captured_tags: Arc::clone(&self.captured_tags),
            captured_trace_infos: Arc::clone(&self.captured_trace_infos),
            tidb_cop_handler: self.tidb_cop_handler.lock().clone(),
        })
    }
    fn close(&self) -> Result<(), Error> {
        Ok(())
    }
    fn uuid(&self) -> String {
        "mock".into()
    }
    fn current_version<'a>(&'a self, _: &'a str) -> KvFuture<'a, Version> {
        let ts = if self.step == 0 {
            100
        } else {
            self.next.fetch_add(self.step, SeqCst) + self.step
        };
        Box::pin(async move { Ok(Version { ver: ts }) })
    }
    fn name(&self) -> String {
        "mock".into()
    }
    fn describe(&self) -> String {
        "mock".into()
    }
    fn get_min_safe_ts(&self, _: &str) -> u64 {
        0
    }
    fn as_region_cache_storage(&self) -> Option<&dyn tidb_kv::kv::RegionCacheStorage> {
        if self.region_splits.lock().is_some() {
            Some(self)
        } else {
            None
        }
    }
}

fn session(store: &Arc<MockStore>) -> Session {
    let mut s = Session::with_store(
        Dialect::MySQL,
        Box::new(Defaults),
        Arc::clone(store) as Arc<dyn Storage>,
        Arc::clone(store) as Arc<dyn Oracle>,
    );
    s.core.sctx.set_connection_id(1);
    s
}

fn parse(sql: &str) -> ast::Stmt {
    tidb_parser::parse(sql, &Default::default())
        .unwrap()
        .stmts
        .remove(0)
}

fn block_on<T>(f: impl std::future::Future<Output = T>) -> T {
    futures::executor::block_on(f)
}

/// `ExecuteStmt` up to and including `Compile` for a plan returning `rows` rows: what Go's
/// `ExecuteStmt` does before `runStmt`, with the planner's part (`AdviseWarmup`,
/// `AdviseOptimizeWithPlan`) done on the mock plan.
fn compile(s: &mut Session, sql: &str, rows: i64) -> ExecStmt {
    compile_counted(s, sql, rows).0
}

/// [`compile`], with the counters of the plan's executors.
fn compile_counted(
    s: &mut Session,
    sql: &str,
    rows: i64,
) -> (ExecStmt, Arc<tidb_executor::testutil::MockCounters>) {
    block_on(s.finish_unfinished_stmt());
    // `sessionVars.StartTime` (ExecuteStmt sets it first): the statement's total cost is
    // measured from it, which decides whether the slow log writes a record.
    s.core.sctx.vars.start_time = tidb_base::gostd::time::now();
    block_on(s.core.prepare_txn_ctx()).unwrap();
    let node = parse(sql);
    reset_context_of_stmt(&mut s.core, &node, sql).unwrap();
    s.core
        .txn_manager
        .on_stmt_start(&mut s.core.sctx, Some(&node))
        .unwrap();
    let (plan, counters) = mock_plan(rows);
    s.core
        .advise_optimize_with_plan_and_then_warm_up(&plan)
        .unwrap();
    let mut stmt = ExecStmt::new(sql.to_owned(), Some(plan), None);
    let node = Arc::new(node);
    s.core.txn_manager.set_current_stmt(Some(Arc::clone(&node)));
    stmt.stmt_node = Some(node);
    stmt.output_names = vec![Arc::new(tidb_types::field_name::FieldName {
        col_name: tidb_parser::model::CIStr::new("a"),
        ..Default::default()
    })]
    .into();
    (stmt, counters)
}

/// Reads every row of a result.
fn drain(s: &mut Session, rs: &mut crate::ExecStmtResult) -> Vec<i64> {
    let mut out = Vec::new();
    let mut chk = rs.new_chunk().unwrap();
    loop {
        block_on(rs.next(s, &mut chk)).unwrap();
        if chk.num_rows() == 0 {
            return out;
        }
        out.push(chk.get_row(0).get_int64(0));
    }
}

/// The lines of two snapshots that differ (for assertion messages).
fn diff(a: &str, b: &str) -> String {
    let (la, lb): (Vec<&str>, Vec<&str>) = (a.lines().collect(), b.lines().collect());
    let mut out = String::new();
    for i in 0..la.len().max(lb.len()) {
        let (x, y) = (la.get(i).copied(), lb.get(i).copied());
        if x != y {
            let (x, y) = (x.unwrap_or(""), y.unwrap_or(""));
            let at = x.bytes().zip(y.bytes()).take_while(|(p, q)| p == q).count();
            let from = at.saturating_sub(60);
            out.push_str(&format!(
                "- ...{:?}\n+ ...{:?}\n",
                x.get(from..(at + 120).min(x.len())).unwrap_or(x),
                y.get(from..(at + 120).min(y.len())).unwrap_or(y)
            ));
        }
    }
    out
}

fn blocked(e: &Error) -> Option<&str> {
    blocked_by(e)
}

// ---------------------------------------------------------------- statement path

/// An autocommit read: `PrepareTxnCtx` enters a lazy optimistic transaction (no TSO), the
/// warm-up before planning issues the TSO (prefetch), the first read waits for it and
/// begins the transaction at that ts. After the statement the session is idle again: the
/// transaction is gone, no provider, not in a transaction.
#[test]
fn autocommit_read_prefetches_tso_and_ends_idle() {
    let store = MockStore::new(10);
    let mut s = session(&store);
    let stmt = compile(&mut s, "SELECT a FROM t", 2);
    assert_eq!(store.requests.load(SeqCst), 1, "TSO issued at warm-up");
    assert_eq!(store.waits.load(SeqCst), 0, "not waited yet");
    assert!(s.core.sctx.lazy_txn().pending());
    assert!(!s.in_txn());

    // The executors read at the statement's ts (Go's builder asks GetStmtReadTS).
    let ts = block_on(s.core.get_stmt_read_ts()).unwrap();
    assert_eq!(ts, 10);
    assert_eq!(store.waits.load(SeqCst), 1);
    assert!(s.core.sctx.lazy_txn().valid());
    assert_eq!(s.vars().state.txn_ctx.start_ts, 10);
    assert_eq!(store.log.lock().as_slice(), ["begin 10"]);

    let mut rs = block_on(run_stmt(&mut s, stmt)).unwrap().expect("rows");
    assert!(s.has_unfinished_stmt());
    assert_eq!(drain(&mut s, &mut rs), vec![0, 1]);
    assert_eq!(s.vars().last_found_rows, 2);
    // `finishStmt` asks `IsReadOnly` (a SELECT is read only) and the autocommit
    // transaction is committed.
    block_on(rs.close(&mut s)).unwrap();
    assert!(s.is_idle(), "{}", s.state_snapshot());
    assert!(!s.in_txn());
    assert_eq!(s.vars().last_query_info.start_ts, 10);
    assert_eq!(store.log.lock().as_slice(), ["begin 10"]);
    assert_eq!(store.requests.load(SeqCst), 1);
}

/// VS1 plan §4.3: the executed-statement count (the router's "an executor opened" check)
/// moves only after the executor was built and opened. A builder error before opening an
/// executor (here a non-executable `NominalSort` plan returning `ErrUnknownPlan`) must not
/// increment `executed_stmts`.
#[test]
fn executed_stmts_counts_only_opened_executors() {
    let store = MockStore::new(10);
    let mut s = session(&store);
    assert_eq!(s.executed_stmts(), 0);
    let mut stmt = compile(&mut s, "SELECT a FROM t", 0);
    stmt.plan = Some(mock_plan_of_kind(0, tidb_planner::PhysicalKind::NominalSort).0);
    let Err(e) = block_on(run_stmt(&mut s, stmt)) else {
        panic!("a non-executable NominalSort plan must return ErrUnknownPlan");
    };
    assert!(
        tidb_base::dbterror::exeerrors::ErrUnknownPlan.equal(&e),
        "expected ErrUnknownPlan, got: {e}"
    );
    assert!(
        e.to_string().contains("Unknown Plan *core.NominalSort"),
        "unexpected ErrUnknownPlan text: {e}"
    );
    assert_eq!(
        s.executed_stmts(),
        0,
        "a builder failure is not an opened executor"
    );

    let stmt = compile(&mut s, "SELECT a FROM t", 1);
    let rs = block_on(run_stmt(&mut s, stmt)).unwrap().expect("rows");
    assert_eq!(s.executed_stmts(), 1);
    let _ = block_on(rs.close(&mut s));
}

/// Statements that read no table run on the basic executors (D12.2, VS1-35) through the
/// session: Projection over TableDual, with LIMIT 0 and a WHERE folded to false (an empty
/// TableDual). Each opened an executor, returns its rows and leaves the session idle.
#[test]
fn statements_without_a_table_run_on_the_basic_executors() {
    let cases: [(&str, Vec<i64>); 3] = [
        ("SELECT 1", vec![1]),
        ("SELECT 1 LIMIT 0", vec![]),
        ("SELECT 1 FROM DUAL WHERE 1 = 0", vec![]),
    ];
    for (sql, rows) in cases {
        let store = MockStore::new(10);
        let mut s = session(&store);
        let mut rs = block_on(s.execute_stmt(parse(sql), sql))
            .unwrap_or_else(|e| panic!("{sql}: {e}"))
            .unwrap_or_else(|| panic!("{sql}: no record set"));
        assert_eq!(s.executed_stmts(), 1, "{sql}");
        assert_eq!(drain(&mut s, &mut rs), rows, "{sql}");
        block_on(rs.close(&mut s)).unwrap();
        assert!(s.is_idle(), "{sql}: {}", s.state_snapshot());
    }
}

/// `autoCommitAfterStmt` without an error commits the autocommit transaction (`CommitTxn`):
/// the transaction ends, the manager's provider is cleared, `TxnCtx` is cleaned up.
#[test]
fn auto_commit_after_stmt_commits() {
    let store = MockStore::new(10);
    let mut s = session(&store);
    let stmt = compile(&mut s, "SELECT a FROM t", 0);
    block_on(s.core.get_stmt_read_ts()).unwrap();
    block_on(crate::tidb::auto_commit_after_stmt(
        &mut s.core,
        None,
        &stmt,
    ))
    .unwrap();
    assert!(s.is_idle());
    // A read-only transaction commits without a commit request (Go doCommit: IsReadOnly).
    assert_eq!(store.log.lock().as_slice(), ["begin 10"]);

    // With an error: rolled back, the error returned.
    let stmt = compile(&mut s, "SELECT a FROM t", 0);
    block_on(s.core.get_stmt_read_ts()).unwrap();
    let e = block_on(crate::tidb::auto_commit_after_stmt(
        &mut s.core,
        Some(Error::plain("boom")),
        &stmt,
    ))
    .unwrap_err();
    assert_eq!(e.to_string(), "boom");
    assert!(s.is_idle());
    assert_eq!(
        store.log.lock().as_slice(),
        ["begin 10", "begin 20", "rollback 20"]
    );
}

/// The value of one series in the process's `/metrics` text, if it is exposed.
fn metric_value(series: &str) -> Option<f64> {
    tidb_metrics::gather_text().lines().find_map(|l| {
        l.strip_prefix(series)
            .and_then(|v| v.strip_prefix(' '))
            .and_then(|v| v.parse().ok())
    })
}

/// A committed transaction observes its statement count in
/// `tidb_session_transaction_statement_num` (Go `recordOnTransactionExecution`, called by
/// `doCommitWithRetry`, `session.go:839-841`): an autocommit `SELECT` is one statement in an
/// optimistic, successful, general transaction.
#[test]
fn commit_observes_statements_per_transaction() {
    const COUNT: &str = r#"tidb_session_transaction_statement_num_count{scope="general",txn_mode="optimistic",type="ok"}"#;
    const SUM: &str = r#"tidb_session_transaction_statement_num_sum{scope="general",txn_mode="optimistic",type="ok"}"#;
    let (count, sum) = (metric_value(COUNT), metric_value(SUM));
    let store = MockStore::new(10);
    let mut s = session(&store);
    let stmt = compile(&mut s, "SELECT a FROM t", 2);
    // The executors read at the statement's ts: the transaction begins.
    block_on(s.core.get_stmt_read_ts()).unwrap();
    let mut rs = block_on(run_stmt(&mut s, stmt)).unwrap().expect("rows");
    assert_eq!(drain(&mut s, &mut rs), vec![0, 1]);
    block_on(rs.close(&mut s)).unwrap();
    assert!(s.is_idle(), "{}", s.state_snapshot());
    // Other tests of this binary commit too: at least this transaction, of one statement.
    let after = (metric_value(COUNT), metric_value(SUM));
    let (Some(c1), Some(s1)) = after else {
        panic!("not exposed: {after:?}");
    };
    assert!(c1 - count.unwrap_or(0.0) >= 1.0, "count {count:?} -> {c1}");
    assert!(s1 - sum.unwrap_or(0.0) >= 1.0, "sum {sum:?} -> {s1}");
}

/// `autoCommitAfterStmt`: a failed commit of a `COMMIT` names the session's previous
/// statement (`errors.Annotatef(err, "previous statement: %s", PrevStmt)`, `tidb.go:342`).
/// The only commit that fails on this node is one with writes (a boundary).
#[test]
fn failed_commit_names_the_previous_statement() {
    let store = MockStore::new(10);
    let mut s = session(&store);
    let mut stmt = compile(&mut s, "SELECT a FROM t", 0);
    store.writes.store(true, SeqCst);
    block_on(s.core.get_stmt_read_ts()).unwrap();
    stmt.stmt_node = Some(Arc::new(parse("COMMIT")));
    let mut prev = tidb_sessionctx::variable::lazy_text::LazyStmtText::default();
    prev.update("OFF", b"SELECT a FROM t", None);
    s.core.sctx.vars.prev_stmt = Some(prev);
    let e = block_on(crate::tidb::auto_commit_after_stmt(
        &mut s.core,
        None,
        &stmt,
    ))
    .unwrap_err();
    assert_eq!(
        e.to_string(),
        "previous statement: SELECT a FROM t: [blocked-by:X]This version of TiDB doesn't yet \
         support 'committing a transaction with writes (blocked-by:X)'"
    );
    assert_eq!(tidb_base::blocked::blocked_by(&e), Some("X"));
}

/// A statement that never needed its prefetched ts: `finishStmt` drops the pending future
/// (Go: "Reset txn state to invalid to dispose the pending start ts"), no transaction begins.
#[test]
fn unused_prefetched_ts_is_disposed() {
    let store = MockStore::new(10);
    let mut s = session(&store);
    let stmt = compile(&mut s, "SELECT 1", 0);
    assert!(s.core.sctx.lazy_txn().pending());
    let _ = block_on(crate::tidb::finish_stmt(&mut s.core, None, &stmt));
    assert!(s.is_idle());
    assert_eq!(store.waits.load(SeqCst), 0);
    assert!(store.log.lock().is_empty());
}

/// `Compile` fails (the preprocessor's "No database selected"): `rollbackOnError` ends the lazy
/// transaction, so the next statement starts a new one; no TSO was requested.
#[test]
fn compile_error_rolls_back() {
    let store = MockStore::new(10);
    let mut s = session(&store);
    let e = block_on(s.execute_stmt(parse("SELECT a FROM t"), "SELECT a FROM t"))
        .err()
        .unwrap();
    // The statement is handed over to Compile (spec §9.2); without a database the
    // preprocessor answers Go's 1046.
    assert_eq!(e.code(), 1046, "{e}");
    assert!(s.is_idle(), "{}", s.state_snapshot());
    assert_eq!(store.requests.load(SeqCst), 0);
    // ResetContextOfStmt ran: the new statement context is a SELECT's.
    assert!(s.vars().stmt_ctx().in_select_stmt);
    assert_eq!(s.vars().stmt_ctx().original_sql, "SELECT a FROM t");
}

/// A result dropped after its first row (KILL, a disconnect, a cancelled future): the next
/// statement first finishes it (`finishStmt`, `CloseRecordSet`), so the session is idle and
/// the last query info is written before the next statement starts (#222, spec §2.3).
#[test]
fn dropped_result_is_finished_before_the_next_statement() {
    let store = MockStore::new(10);
    let mut s = session(&store);
    let stmt = compile(&mut s, "SELECT a FROM t", 5);
    block_on(s.core.get_stmt_read_ts()).unwrap();
    let mut rs = block_on(run_stmt(&mut s, stmt)).unwrap().expect("rows");
    let mut chk = rs.new_chunk().unwrap();
    block_on(rs.next(&mut s, &mut chk)).unwrap();
    drop(rs);
    assert!(s.has_unfinished_stmt());
    assert!(
        s.core.sctx.lazy_txn().valid(),
        "the transaction is still open"
    );

    // The next statement (it fails at Compile) finishes the dropped one first: the dropped
    // SELECT is read only, so its autocommit transaction is committed.
    let e = block_on(s.execute_stmt(parse("SELECT b FROM t"), "SELECT b FROM t"))
        .err()
        .unwrap();
    assert_eq!(e.code(), 1046, "{e}");
    assert!(!s.has_unfinished_stmt());
    assert!(s.is_idle());
    assert_eq!(s.vars().last_query_info.start_ts, 10);
    assert_eq!(store.log.lock().as_slice(), ["begin 10"]);

    // Same with an explicit call, as the router does before a checkpoint.
    let stmt = compile(&mut s, "SELECT a FROM t", 5);
    block_on(s.core.get_stmt_read_ts()).unwrap();
    let rs = block_on(run_stmt(&mut s, stmt)).unwrap().expect("rows");
    drop(rs);
    block_on(s.finish_unfinished_stmt());
    assert!(s.is_idle());
}

/// Lucky (#235): a result is bound to its statement. Keep result A, execute B (which
/// finishes A first, as `ExecuteStmt` does), then use A: `next` and `fields` fail, `close`
/// does nothing, and B's own result still reads and closes its statement.
#[test]
fn an_old_result_does_not_touch_a_newer_statement() {
    let store = MockStore::new(10);
    let mut s = session(&store);
    let (stmt, a_counters) = compile_counted(&mut s, "SELECT a FROM t", 3);
    block_on(s.core.get_stmt_read_ts()).unwrap();
    let mut a = block_on(run_stmt(&mut s, stmt)).unwrap().expect("rows");
    let mut chk = a.new_chunk().unwrap();
    block_on(a.next(&mut s, &mut chk)).unwrap();
    assert_eq!(chk.num_rows(), 1);

    let stmt = compile(&mut s, "SELECT b FROM t", 2);
    block_on(s.core.get_stmt_read_ts()).unwrap();
    let mut b = block_on(run_stmt(&mut s, stmt)).unwrap().expect("rows");
    // A was kept, not dropped: B's start finished it with its record set, executors closed.
    assert_eq!(a_counters.closed.load(SeqCst), 1);

    let e = block_on(a.next(&mut s, &mut chk)).unwrap_err();
    assert_eq!(e.to_string(), "the record set is closed");
    assert!(a.fields(&s).is_err());
    block_on(a.close(&mut s)).unwrap();
    assert!(s.has_unfinished_stmt(), "A's close left B running");

    assert_eq!(b.fields(&s).unwrap().len(), 1);
    assert_eq!(drain(&mut s, &mut b), vec![0, 1]);
    let _ = block_on(b.close(&mut s));
    assert!(!s.has_unfinished_stmt());
    assert!(s.is_idle());
}

/// #1050: a statement that writes a slow log record encodes its plan (`getPlanTree`, with
/// `tidb_record_plan_in_slow_log` on by default), which reads each operator's estimated rows
/// (`GetEstRowCountForDisplay` → `StatsCount`). Every physical plan the optimizer returns
/// carries its `StatsInfo`, so the test plan carries one too; without it, any test statement
/// that a slow runner pushed over the 300 ms slow log threshold panicked in `stats_count`.
/// The `WRITE_SLOW_LOG` hint takes the same path as a statement over the threshold, without
/// depending on the clock or on the process-wide `enable_slow_log` switch.
///
/// With `tidb_generate_binary_plan` ON (the default) the slow log also builds the binary plan
/// (`getBinaryPlan`), whose operator info and access object come from Go's type switch on
/// the plan's concrete type: the mock, which reports a `TableReader` kind without being a
/// `PhysicalTableReader`, takes the default arm (`ExplainInfo`, no access object).
#[test]
fn a_statement_written_to_the_slow_log_encodes_its_plan() {
    use std::sync::atomic::Ordering;
    use tidb_sessionctx::variable::hook_state::GenerateBinaryPlan;
    // The process-wide flag as the server sets it (the global default, ON), whatever the
    // tests that ran before left.
    tidb_sessionctx::variable::session::sync_readonly_memory_globals(|_| None);
    assert!(GenerateBinaryPlan.load(Ordering::SeqCst));
    let store = MockStore::new(10);
    let mut s = session(&store);
    let stmt = compile(&mut s, "SELECT a FROM t", 2);
    s.vars_mut().stmt_ctx_mut().stmt_hints.write_slow_log = true;
    block_on(s.core.get_stmt_read_ts()).unwrap();
    let mut rs = block_on(run_stmt(&mut s, stmt)).unwrap().expect("rows");
    assert_eq!(drain(&mut s, &mut rs), vec![0, 1]);
    block_on(rs.close(&mut s)).unwrap();
    assert!(s.is_idle(), "{}", s.state_snapshot());
    let encoded = s.vars().stmt_ctx().get_encoded_plan().to_owned();
    assert!(!encoded.is_empty(), "the slow log encoded the plan");
    assert_eq!(
        tidb_executor::adapter::get_plan_tree(&mut s.core),
        format!("tidb_decode_plan('{encoded}')")
    );
    let binary = s.vars().stmt_ctx().get_binary_plan().to_owned();
    assert!(!binary.is_empty(), "the slow log built the binary plan");
    assert_eq!(
        tidb_executor::adapter::get_binary_plan(&mut s.core).unwrap(),
        binary
    );
}

/// A statement written to the slow log observes its total time and its coprocessor process and
/// wait times in `tidb_server_slow_query_{process,cop,wait}_duration_seconds{sql_type="general"}`
/// (Go `ExecStmt.LogSlowQuery`, `adapter.go:1826-1835`).
#[test]
fn a_statement_written_to_the_slow_log_observes_its_total_and_cop_times() {
    const TOTAL: &str =
        r#"tidb_server_slow_query_process_duration_seconds_count{sql_type="general"}"#;
    const COP: &str = r#"tidb_server_slow_query_cop_duration_seconds_count{sql_type="general"}"#;
    const WAIT: &str = r#"tidb_server_slow_query_wait_duration_seconds_count{sql_type="general"}"#;
    // The value of one series in the process's `/metrics` text, if it is exposed.
    let metric_value = |series: &str| -> Option<f64> {
        tidb_metrics::gather_text().lines().find_map(|l| {
            l.strip_prefix(series)
                .and_then(|v| v.strip_prefix(' '))
                .and_then(|v| v.parse().ok())
        })
    };
    let (total, cop, wait) = (metric_value(TOTAL), metric_value(COP), metric_value(WAIT));
    let store = MockStore::new(10);
    let mut s = session(&store);
    let stmt = compile(&mut s, "SELECT a FROM t", 2);
    // The WRITE_SLOW_LOG hint: written whatever the threshold.
    s.vars_mut().stmt_ctx_mut().stmt_hints.write_slow_log = true;
    block_on(s.core.get_stmt_read_ts()).unwrap();
    let mut rs = block_on(run_stmt(&mut s, stmt)).unwrap().expect("rows");
    assert_eq!(drain(&mut s, &mut rs), vec![0, 1]);
    block_on(rs.close(&mut s)).unwrap();
    assert!(s.is_idle(), "{}", s.state_snapshot());
    // Other tests of this binary write slow logs too: at least this statement.
    let after = (metric_value(TOTAL), metric_value(COP), metric_value(WAIT));
    let (Some(t1), Some(c1), Some(w1)) = after else {
        panic!("not exposed: {after:?}");
    };
    assert!(t1 - total.unwrap_or(0.0) >= 1.0, "total {total:?} -> {t1}");
    assert!(c1 - cop.unwrap_or(0.0) >= 1.0, "cop {cop:?} -> {c1}");
    assert!(w1 - wait.unwrap_or(0.0) >= 1.0, "wait {wait:?} -> {w1}");
}

/// KILL reaches the coprocessor client: its variables share the session's kill signal
/// (Go `tikv.Variables.Killed = &SQLKiller.Signal`), and the next statement resets it.
#[test]
fn kill_signal_reaches_the_coprocessor_variables() {
    let store = MockStore::new(10);
    let mut s = session(&store);
    let vars = s.sctx().copr_vars();
    let killed = vars.killed.expect("the session's kill signal");
    assert_eq!(killed.load(SeqCst), 0);
    s.sql_killer()
        .send_kill_signal(tidb_memory::sqlkiller::QueryInterrupted);
    assert_ne!(killed.load(SeqCst), 0);
    assert_eq!(vars.backoff_weight, 2);
    // ResetContextOfStmt resets the killer for the next statement.
    let _ = block_on(s.execute_stmt(parse("SELECT 1"), "SELECT 1"));
    assert_eq!(killed.load(SeqCst), 0);
}

/// `ResetContextOfStmt`: the warning and error counts of the previous statement become
/// `@@warning_count` / `@@error_count`; a SELECT's `ROW_COUNT()` is -1; SHOW WARNINGS keeps
/// the previous warnings; `SQL_NO_CACHE` / `HIGH_PRIORITY`.
#[test]
fn reset_context_of_stmt_counts_and_flags() {
    let store = MockStore::new(10);
    let mut s = session(&store);
    let sc = s.vars().stmt_ctx_arc();
    sc.append_warning(Error::plain("w1"));
    sc.append_warning(Error::plain("w2"));
    sc.append_error(Error::plain("e1"));
    drop(sc);
    let node = parse("SELECT SQL_NO_CACHE HIGH_PRIORITY 1");
    reset_context_of_stmt(&mut s.core, &node, "x").unwrap();
    assert_eq!(s.vars().sys_warning_count, 3);
    assert_eq!(s.vars().sys_error_count, 1);
    let sc = s.vars().stmt_ctx();
    assert!(sc.in_select_stmt && sc.not_fill_cache);
    assert_eq!(sc.priority, tidb_base::mysql::HighPriority);
    assert_eq!(sc.prev_affected_rows, 0);
    sc.append_warning(Error::plain("w3"));

    let node = parse("SHOW WARNINGS");
    reset_context_of_stmt(&mut s.core, &node, "SHOW WARNINGS").unwrap();
    assert_eq!(s.vars().stmt_ctx().prev_affected_rows, -1);
    assert!(s.vars().stmt_ctx().in_show_warning);
    // WarningCount is 0 inside SHOW WARNINGS (Go); the warnings themselves are kept.
    assert_eq!(s.vars().stmt_ctx().warning_count(), 0);
    assert_eq!(s.vars().stmt_ctx().get_warnings().len(), 1);
    assert_eq!(s.vars().sys_warning_count, 1);

    // Parsed DML statements succeed in ResetContextOfStmt for read-only PREPARE (#978, #979),
    // while other unported statements (e.g. DDL) remain a D09.15 boundary stub.
    let node = unported();
    reset_context_of_stmt(&mut s.core, &node, "INSERT").unwrap();
    let ddl = parse("CREATE TABLE unported_ddl (id INT)");
    let e =
        reset_context_of_stmt(&mut s.core, &ddl, "CREATE TABLE unported_ddl (id INT)").unwrap_err();
    assert_eq!(blocked(&e), Some("D09.15"));
}

/// The transaction manager: the provider of each mode, Go's errors without a provider and
/// for an unknown mode.
#[test]
fn txn_manager_providers_and_errors() {
    let store = MockStore::new(10);
    let mut s = session(&store);
    let e = s
        .core
        .txn_manager
        .on_stmt_start(&mut s.core.sctx, None)
        .unwrap_err();
    assert_eq!(e.to_string(), "context provider not set");
    let e = block_on(s.core.get_stmt_read_ts()).unwrap_err();
    assert_eq!(e.to_string(), "context provider not set");
    assert_eq!(s.core.get_txn_scope(), "global");

    let req = |mode: &str| tidb_sessiontxn::EnterNewTxnRequest {
        tp: tidb_sessiontxn::EnterNewTxnType::EnterNewTxnBeforeStmt,
        provider: None,
        txn_mode: mode.to_owned(),
        causal_consistency_only: false,
        stale_read_ts: 0,
    };
    let e = block_on(
        s.core
            .txn_manager
            .enter_new_txn(&mut s.core.sctx, req("BAD")),
    )
    .unwrap_err();
    assert_eq!(e.to_string(), "Invalid txn mode 'BAD'");

    s.vars_mut()
        .set_system_var("tidb_skip_isolation_level_check", "1")
        .unwrap();
    for (isolation, expected) in [
        ("READ-COMMITTED", "READ-COMMITTED"),
        ("SERIALIZABLE", "SERIALIZABLE"),
        ("REPEATABLE-READ", "REPEATABLE-READ"),
    ] {
        s.vars_mut()
            .set_system_var("transaction_isolation", isolation)
            .unwrap();
        block_on(
            s.core
                .txn_manager
                .enter_new_txn(&mut s.core.sctx, req("PESSIMISTIC")),
        )
        .unwrap();
        assert_eq!(s.vars().state.txn_ctx.isolation, expected);
        assert!(s.vars().state.txn_ctx.is_pessimistic);
        s.core.rollback_txn();
    }
    block_on(
        s.core
            .txn_manager
            .enter_new_txn(&mut s.core.sctx, req("OPTIMISTIC")),
    )
    .unwrap();
    assert!(!s.vars().state.txn_ctx.is_pessimistic);
    assert!(!s.core.txn_manager.is_idle());
    s.core.rollback_txn();
    assert!(s.core.txn_manager.is_idle());
}

/// `LazyTxn`: invalid → pending → valid, `String`, `GetOption(TxnScope)` without a
/// transaction.
#[test]
fn lazy_txn_states() {
    let store = MockStore::new(10);
    let mut s = session(&store);
    let txn = s.core.sctx.lazy_txn();
    assert_eq!(txn.string(), "invalid transaction");
    let scope = txn.get_option(tidb_kv::option::TxnScope).unwrap();
    assert_eq!(scope.downcast_ref::<String>().map(String::as_str), Some(""));
    assert!(txn.get_option(tidb_kv::option::Pessimistic).is_none());
    s.core
        .sctx
        .prepare_ts_future(tidb_sessiontxn::sctx::TxnTsFuture::Constant(42), "global")
        .unwrap();
    assert_eq!(s.core.sctx.lazy_txn().string(), "txnFuture");
    assert!(s.core.sctx.get_prepared_txn_future());
    let mut vars = std::mem::replace(
        &mut s.core.sctx.vars,
        tidb_sessionctx::variable::session::SessionVars::new(Box::new(Defaults)),
    );
    block_on(s.core.sctx.txn.wait(&mut vars)).unwrap();
    s.core.sctx.vars = vars;
    assert_eq!(s.core.sctx.lazy_txn().string(), "txn 42");
    let e = s
        .core
        .sctx
        .prepare_ts_future(tidb_sessiontxn::sctx::TxnTsFuture::Constant(43), "global")
        .unwrap_err();
    assert_eq!(e.to_string(), "cannot prepare ts future when txn is valid");
    s.core.rollback_txn();
    let e = block_on(s.core.sctx.txn.wait(&mut s.core.sctx.vars)).unwrap_err();
    assert_eq!(e.code(), tidb_kv::error::ErrInvalidTxn.code());
}

// ---------------------------------------------------------------- §4.6 checkpoint

/// Each place a statement can fall back (a boundary stub before `Compile`, in `Compile`,
/// after the warm-up issued a TSO): restoring the checkpoint gives back the session exactly
/// (the serialized snapshot), and the session is idle again.
#[test]
fn every_fallback_point_restores_the_session() {
    type Step = fn(&mut Session) -> &'static str;
    let points: Vec<(&str, Step)> = vec![
        ("before Compile (ResetContextOfStmt)", |s| {
            // A statement outside the Rust AST is blocked in ResetContextOfStmt, after the
            // transaction was entered.
            let e = block_on(s.execute_stmt(unported(), "INSERT INTO t VALUES (1)"))
                .err()
                .unwrap();
            assert_eq!(blocked(&e), Some("D09.15"));
            "D09.15"
        }),
        (
            "after Compile (derived table: FOR UPDATE lock boundary stub)",
            |s| {
                // A derived table is built on the new stack (buildResultSetNode); a locking
                // read (`SELECT ... FOR UPDATE`, the write path X) stops at the lock operator's
                // physical plan while the plan is built, before any executor opens.
                let sql = "SELECT x.c FROM (SELECT c FROM sbtest1 FOR UPDATE) x";
                let e = block_on(s.execute_stmt(parse(sql), sql)).err().unwrap();
                assert_eq!(blocked(&e), Some("X"), "{e:?}");
                "X"
            },
        ),
        ("after the warm-up (TSO pending)", |s| {
            let _ = compile(s, "SELECT a FROM t", 1);
            assert!(s.core.sctx.lazy_txn().pending());
            "warm-up"
        }),
        ("after activation (transaction begun)", |s| {
            let _ = compile(s, "SELECT a FROM t", 1);
            block_on(s.core.get_stmt_read_ts()).unwrap();
            assert!(s.core.sctx.lazy_txn().valid());
            "activated"
        }),
    ];
    for (name, step) in points {
        let store = MockStore::new(10);
        let mut s = if name.starts_with("after Compile") {
            sbtest_session(&store)
        } else {
            session(&store)
        };
        // Some state left by earlier statements.
        s.vars_mut().last_found_rows = 3;
        s.vars().stmt_ctx().append_warning(Error::plain("earlier"));
        let before = s.state_snapshot();
        let cp = s.checkpoint();
        let _ = step(&mut s);
        assert_ne!(
            s.state_snapshot(),
            before,
            "{name}: the step changed nothing"
        );
        s.restore(cp).unwrap();
        assert_eq!(s.state_snapshot(), before, "{name}");
        assert!(s.is_idle(), "{name}");
        assert_eq!(s.vars().stmt_ctx().warning_count(), 1, "{name}");
        // Planning sends the timestamp request, activation waits for it (the last two points
        // use a mock plan instead of the planner).
        assert_eq!(
            store.waits.load(SeqCst),
            usize::from(name.starts_with("after Compile") || name.starts_with("after activation")),
            "{name}"
        );
    }
}

/// The privilege errors of a join come from the plan build on the new stack and are
/// returned, not a fallback (`specs/D09.3-join-build/spec.md` §6.4): 1143 for a USING column
/// (both sides are registered), 1143 for `_tidb_rowid` of a joined table (ruling R32), 1142
/// for a table without read access, and 1142 for a table placed after a joined subtree even
/// when a column of the subtree is denied too (ruling R30 over the whole statement). The
/// session is idle afterwards and keeps no warning.
#[test]
fn join_privilege_errors_come_from_the_new_stack() {
    use tidb_base::mysql::{PrivilegeType, SelectPriv};
    use tidb_parser::auth::UserIdentity;
    use tidb_privilege::{ColumnsPrivRecord, Handle, MySQLPrivilege, UserPrivileges, UserRecord};

    let mut p = MySQLPrivilege::new();
    // SELECT(id) on sbtest1 and SELECT(a) on t2.
    p.add_user(UserRecord::new("%", "u_cols", PrivilegeType(0)));
    p.add_column_priv(ColumnsPrivRecord::new(
        "u_cols", "%", "test", "sbtest1", "id", SelectPriv,
    ));
    p.add_column_priv(ColumnsPrivRecord::new(
        "u_cols", "%", "test", "t2", "a", SelectPriv,
    ));
    // SELECT(id) on sbtest1 only.
    p.add_user(UserRecord::new("%", "u_sb", PrivilegeType(0)));
    p.add_column_priv(ColumnsPrivRecord::new(
        "u_sb", "%", "test", "sbtest1", "id", SelectPriv,
    ));
    let handle = Arc::new(Handle::new(p));

    for (user, sql, code, want) in [
        (
            "u_cols",
            "SELECT s1.id FROM sbtest1 s1 JOIN sbtest1 s2 USING (c)",
            1143,
            "for column 'c' in table 'sbtest1'",
        ),
        (
            "u_cols",
            "SELECT t2._tidb_rowid FROM sbtest1 JOIN t2 ON sbtest1.id = t2.a",
            1143,
            "for column '_tidb_rowid' in table 't2'",
        ),
        (
            "u_sb",
            "SELECT 1 FROM sbtest1 JOIN t2 ON sbtest1.id = t2.a",
            1142,
            "for table 't2'",
        ),
        (
            "u_sb",
            "SELECT 1 FROM sbtest1 s1 JOIN sbtest1 s2 USING (c) JOIN t2",
            1142,
            "for table 't2'",
        ),
    ] {
        let store = MockStore::new(10);
        tidb_sessionctx::variable::tidb_vars::EnableMDL.store(true, SeqCst);
        let mut s = session(&store);
        s.set_domain_info_schema(join_info_schema());
        s.vars_mut().current_db = "test".to_owned();
        s.core.sctx.vars.user = Some(UserIdentity {
            username: user.to_owned(),
            hostname: "%".to_owned(),
            ..Default::default()
        });
        s.set_privilege_manager(Some(Arc::new(UserPrivileges::new(
            user,
            "%",
            Arc::clone(&handle),
        ))));
        let err = block_on(s.execute_stmt(parse(sql), sql))
            .err()
            .unwrap_or_else(|| panic!("{user} `{sql}` must be denied"));
        assert_eq!(blocked(&err), None, "{user} `{sql}`: {err:?}");
        assert_eq!(err.code(), code, "{user} `{sql}`: {err}");
        let msg = String::from_utf8_lossy(&err.error()).into_owned();
        assert!(msg.contains(want), "{user} `{sql}`: {msg}");
        assert!(s.is_idle(), "{user} `{sql}`: {}", s.state_snapshot());
        assert_eq!(s.vars().stmt_ctx().warning_count(), 0, "{user} `{sql}`");
    }
}

/// A statement outside the Rust AST (`Stmt::Unported`).
fn unported() -> ast::Stmt {
    let node = parse("INSERT INTO t VALUES (1)");
    assert!(matches!(node, ast::Stmt::Unported(_)));
    node
}

/// Lucky's requirement (#205): after a fallback the session equals a fresh session, item by
/// item: transaction, autocommit, snapshot, previous-statement state.
#[test]
fn fallback_leaves_a_fresh_session() {
    let store = MockStore::new(10);
    let mut s = session(&store);
    let mut fresh = session(&MockStore::new(10));
    // The session's random seed differs per session (rand_seed1 / rand_seed2).
    fresh.vars_mut().state.rng = s.vars().state.rng.clone();
    let cp = s.checkpoint();
    let _ = compile(&mut s, "SELECT a FROM t", 1);
    block_on(s.core.get_stmt_read_ts()).unwrap();
    s.restore(cp).unwrap();

    assert!(
        s.state_snapshot() == fresh.state_snapshot(),
        "{}",
        diff(&s.state_snapshot(), &fresh.state_snapshot())
    );
    let (v, f) = (s.vars(), fresh.vars());
    // Transaction.
    assert!(!s.in_txn());
    assert_eq!(v.state.txn_ctx, f.state.txn_ctx);
    assert!(!s.core.sctx.lazy_txn().valid_or_pending());
    assert!(s.core.txn_manager.is_idle());
    assert!(!s.has_unfinished_stmt());
    // Autocommit and the server status.
    assert!(s.is_autocommit());
    assert_eq!(v.status(), f.status());
    // Snapshot reads.
    assert_eq!(v.snapshot_ts, 0);
    assert_eq!(v.state.txn_read_ts, f.state.txn_read_ts);
    // The previous statement.
    assert_eq!(v.sys_warning_count, f.sys_warning_count);
    assert_eq!(v.sys_error_count, f.sys_error_count);
    assert_eq!(
        v.stmt_ctx().prev_affected_rows,
        f.stmt_ctx().prev_affected_rows
    );
    assert_eq!(v.last_found_rows, f.last_found_rows);
    assert_eq!(v.last_query_info, f.last_query_info);
    assert_eq!(v.found_in_plan_cache, f.found_in_plan_cache);
    assert_eq!(v.prev_found_in_plan_cache, f.prev_found_in_plan_cache);
    assert_eq!(v.stmt_ctx().warning_count(), 0);
}

/// A checkpoint of a session that is not idle cannot be restored (the router reports a bug).
#[test]
fn checkpoint_of_a_busy_session_is_refused() {
    let store = MockStore::new(10);
    let mut s = session(&store);
    let _ = compile(&mut s, "SELECT a FROM t", 1);
    let cp = s.checkpoint();
    assert!(s.restore(cp).is_err());
}

/// Random interleavings of statements that run on the new stack, fall back, or run on the
/// PoC (its state is written as the router's sync writes it): every fallback leaves the
/// session as it was, and the session ends equal to one that never saw the fallbacks.
#[test]
fn random_interleaving_of_new_fallback_and_poc() {
    let mut seed: u64 = 0x5eed_1234;
    let mut next = move |n: u64| {
        seed = seed
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        (seed >> 33) % n
    };
    for round in 0..30 {
        let (sa, sb) = (MockStore::new(0), MockStore::new(0));
        let mut a = session(&sa);
        let mut b = session(&sb);
        b.vars_mut().state.rng = a.vars().state.rng.clone();
        for step in 0..12 {
            match next(4) {
                // New stack: a statement that reads its rows and closes.
                0 => {
                    for s in [&mut a, &mut b] {
                        let stmt = compile(s, "SELECT a FROM t", 2);
                        block_on(s.core.get_stmt_read_ts()).unwrap();
                        let mut rs = block_on(run_stmt(s, stmt)).unwrap().unwrap();
                        drain(s, &mut rs);
                        let _ = block_on(rs.close(s));
                    }
                }
                // PoC: the router writes the previous statement's state.
                1 => {
                    let rows = next(100);
                    for s in [&mut a, &mut b] {
                        let vars = s.vars_mut();
                        vars.last_found_rows = rows;
                        vars.set_stmt_ctx(Arc::new(tidb_sessionctx::stmtctx::new_stmt_ctx()));
                        vars.stmt_ctx()
                            .append_warning(Error::plain(format!("poc {rows}")));
                    }
                }
                // A fallback on `a` only, at a random point.
                k => {
                    let before = a.state_snapshot();
                    let cp = a.checkpoint();
                    if k == 2 {
                        let _ =
                            block_on(a.execute_stmt(parse("SELECT a FROM t"), "SELECT a FROM t"));
                    } else {
                        let _ = compile(&mut a, "SELECT a FROM t", 1);
                    }
                    a.restore(cp).unwrap();
                    assert_eq!(a.state_snapshot(), before, "round {round} step {step}");
                }
            }
        }
        // The durations (DurationWaitTS, DurationCompile) and wall-clock `create_time` are timings.
        let timeless = |s: &Session| {
            s.state_snapshot()
                .lines()
                .filter(|l| !l.starts_with("Duration"))
                .map(|l| {
                    if let Some((head, rest)) = l.split_once("create_time: Some(SystemTime {")
                        && let Some((_, tail)) = rest.split_once("}), ")
                    {
                        format!("{head}create_time: Some(<TIME>), {tail}")
                    } else {
                        l.to_owned()
                    }
                })
                .collect::<Vec<_>>()
                .join("\n")
        };
        assert!(
            timeless(&a) == timeless(&b),
            "round {round}: {}",
            diff(&timeless(&a), &timeless(&b))
        );
    }
}

// ---------------------------------------------------------------- prepared statements

/// Set in the child process that [`runs_in_own_process`] starts.
const OWN_PROCESS_ENV: &str = "TIDB_SESSION_TEST_IN_OWN_PROCESS";

/// The prepared-statement count (`PreparedStmtCount`) and limit (`MaxPreparedStmtCountValue`)
/// are process-wide, and every `PREPARE` of every test in this binary reads and moves them. A
/// test that lowers the limit, or checks the count exactly, therefore runs alone in a child
/// process of this test binary: the tests running in parallel here never see the lowered limit
/// (error 1461), and cannot move the count under the test's checks.
///
/// Call it first in such a test, as `if runs_in_own_process("<test fn name>") { return; }`.
/// In this process it runs the named test alone in a child and fails if the child fails; it
/// returns `true` and the caller returns. In the child it returns `false`, and the caller runs
/// its body.
fn runs_in_own_process(test: &str) -> bool {
    if std::env::var_os(OWN_PROCESS_ENV).is_some() {
        return false;
    }
    let exe = std::env::current_exe().expect("locate the current test binary");
    let output = std::process::Command::new(exe)
        .args([
            "--exact",
            &format!("tests::{test}"),
            "--test-threads=1",
            "--nocapture",
        ])
        .env(OWN_PROCESS_ENV, "1")
        .output()
        .expect("start the child test process");
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        output.status.success(),
        "{test} failed in its own process ({}):\nstdout:\n{stdout}\nstderr:\n{stderr}",
        output.status
    );
    // A name that matches no test passes with 0 tests run.
    assert!(
        stdout.contains("test result: ok. 1 passed;"),
        "{test}: the child process did not run exactly this test:\nstdout:\n{stdout}"
    );
    true
}

/// Restores `MaxPreparedStmtCountValue` when dropped (including on panic).
struct MaxPreparedStmtCountGuard(i64);

impl MaxPreparedStmtCountGuard {
    fn save() -> Self {
        Self(tidb_sessionctx::variable::tidb_vars::MaxPreparedStmtCountValue.load(SeqCst))
    }
}

impl Drop for MaxPreparedStmtCountGuard {
    fn drop(&mut self) {
        tidb_sessionctx::variable::tidb_vars::MaxPreparedStmtCountValue.store(self.0, SeqCst);
    }
}

/// Go's deferred `DropPreparedStmt` (spec §6.1): `BEGIN; PREPARE → 1; CLOSE 1; EXECUTE 1`
/// still finds statement 1, and it still counts toward `max_prepared_stmt_count`, until the
/// transaction ends. Each end removes it — commit, rollback, the end of an autocommit
/// statement — but closing the session does not clean (Go: `inCloseSession`; `Close`
/// withdraws every statement instead).
#[test]
fn closed_prepared_stmt_lives_until_txn_end() {
    use tidb_sessionctx::variable::session_methods::PreparedStmtCount;
    // Checks the process-wide count exactly.
    if runs_in_own_process("closed_prepared_stmt_lives_until_txn_end") {
        return;
    }
    let store = MockStore::new(10);
    let found = |s: &mut Session| match block_on(s.execute_prepared_stmt(1, vec![])) {
        Ok(_) => true,
        Err(e) => e.code() != 8111,
    };
    let prepare_and_close = |s: &mut Session| {
        // PREPARE (the plan-cache statement is prepared-statement planning, VS1-15).
        s.vars_mut().add_prepared_stmt(1, Arc::new(())).unwrap();
        s.drop_prepared_stmt(1).unwrap();
    };
    for end in ["commit", "rollback", "autocommit statement", "close"] {
        let mut s = session(&store);
        if end != "autocommit statement" {
            s.vars_mut().set_in_txn(true); // BEGIN
        }
        let before = PreparedStmtCount.load(SeqCst);
        prepare_and_close(&mut s);
        assert!(
            found(&mut s),
            "{end}: EXECUTE after CLOSE in the transaction"
        );
        assert_eq!(s.vars().state.prepared_stmts.len(), 1, "{end}");
        assert_eq!(
            PreparedStmtCount.load(SeqCst),
            before + 1,
            "{end}: still counted"
        );
        match end {
            "commit" => block_on(s.core.commit_txn()).unwrap(),
            "rollback" => s.core.rollback_txn(),
            "autocommit statement" => {
                let stmt = compile(&mut s, "SELECT 1", 0);
                let _ = block_on(crate::tidb::finish_stmt(&mut s.core, None, &stmt));
            }
            _ => {
                s.close();
                // Not cleaned: still recorded, and Close withdrew it from the count.
                assert_eq!(s.vars().state.retry_info.dropped_prepared_stmt_ids, [1]);
                assert_eq!(PreparedStmtCount.load(SeqCst), before);
                continue;
            }
        }
        assert!(!found(&mut s), "{end}: EXECUTE after the transaction ended");
        assert!(s.vars().state.prepared_stmts.is_empty(), "{end}");
        assert!(
            s.vars()
                .state
                .retry_info
                .dropped_prepared_stmt_ids
                .is_empty()
        );
        assert_eq!(PreparedStmtCount.load(SeqCst), before, "{end}: uncounted");
        assert_eq!(s.drop_prepared_stmt(1).unwrap_err().code(), 8111);
    }
}

/// A prepared statement on the plan cache's side (`PlanCacheStmt`) with `sql` as its text.
fn plan_cache_stmt(sql: &str) -> Arc<dyn std::any::Any + Send + Sync> {
    let st = tidb_planner::core::plan_cache_utils::PlanCacheStmt {
        stmt_text: sql.to_owned(),
        stmt_raw_bytes: Arc::from(sql.as_bytes()),
        stmt_db: "test".to_owned(),
        ..Default::default()
    };
    Arc::new(Mutex::new(st))
}

/// Go v8.5.8's `cleanRetryInfo` (D13.1 tasks, possibly an upstream bug, kept as it is): with
/// two statements closed in one transaction, the plan cache key is computed from the first
/// statement both times, so the first statement's plan is deleted twice and the second's is
/// never deleted. Both statements are removed.
#[test]
fn clean_retry_info_deletes_the_first_closed_stmt_plan_each_time() {
    let store = MockStore::new(10);
    let mut s = session(&store);
    s.vars_mut().enable_prepared_plan_cache = true;
    s.vars_mut().set_in_txn(true); // BEGIN
    s.vars_mut()
        .add_prepared_stmt(1, plan_cache_stmt("select 1"))
        .unwrap();
    s.vars_mut()
        .add_prepared_stmt(2, plan_cache_stmt("select 2"))
        .unwrap();
    s.drop_prepared_stmt(1).unwrap();
    s.drop_prepared_stmt(2).unwrap();
    s.core.rollback_txn();
    let key = |sql: &str| {
        let st = tidb_planner::core::plan_cache_utils::PlanCacheStmt {
            stmt_text: sql.to_owned(),
            stmt_raw_bytes: Arc::from(sql.as_bytes()),
            stmt_db: "test".to_owned(),
            ..Default::default()
        };
        tidb_planner::core::plan_cache_utils::session_plan_cache_key(&st)
            .unwrap()
            .0
    };
    let first = key("select 1");
    assert_ne!(first, key("select 2"));
    assert!(s.vars().state.prepared_stmts.is_empty());
    assert_eq!(
        s.get_session_plan_cache().unwrap().deleted_keys,
        vec![first.clone(), first]
    );

    // tidb_ignore_prepared_cache_close_stmt keeps the plans; the statements still go.
    s.vars_mut().ignore_prepared_cache_close_stmt = true;
    s.vars_mut()
        .add_prepared_stmt(3, plan_cache_stmt("select 3"))
        .unwrap();
    s.drop_prepared_stmt(3).unwrap();
    s.core.rollback_txn();
    assert!(s.vars().state.prepared_stmts.is_empty());
    assert_eq!(s.get_session_plan_cache().unwrap().deleted_keys.len(), 2);
}

/// `PrepareExec` adds the statement with `AddPreparedStmt`, which checks
/// `max_prepared_stmt_count` (1461); a closed statement still counts until the transaction
/// ends (spec §6.1).
#[test]
fn max_prepared_stmt_count_counts_closed_stmts() {
    use tidb_sessionctx::variable::session_methods::PreparedStmtCount;
    use tidb_sessionctx::variable::tidb_vars::MaxPreparedStmtCountValue;
    // Lowers the process-wide limit.
    if runs_in_own_process("max_prepared_stmt_count_counts_closed_stmts") {
        return;
    }
    let _max_guard = MaxPreparedStmtCountGuard::save();
    let store = MockStore::new(10);
    let mut s = session(&store);
    s.vars_mut().set_in_txn(true); // BEGIN
    MaxPreparedStmtCountValue.store(PreparedStmtCount.load(SeqCst) + 1, SeqCst);
    s.vars_mut()
        .add_prepared_stmt(1, plan_cache_stmt("select 1"))
        .unwrap();
    s.drop_prepared_stmt(1).unwrap();
    let e = s
        .vars_mut()
        .add_prepared_stmt(2, plan_cache_stmt("select 2"))
        .unwrap_err();
    assert_eq!(e.code(), 1461, "{e}");
    s.core.rollback_txn();
    assert!(s.vars().state.prepared_stmts.is_empty());
}

/// Regression test for `#964`: `sync_readonly_memory_globals` (invoked by `SysVarSync::rebuild`)
/// updates `MaxPreparedStmtCountValue` so prepared-statement creation enforces error `1461`.
#[test]
fn sync_readonly_memory_globals_enforces_max_prepared_stmt_count() {
    use tidb_sessionctx::variable::session::sync_readonly_memory_globals;
    use tidb_sessionctx::variable::session_methods::PreparedStmtCount;
    use tidb_sessionctx::variable::tidb_vars::MaxPreparedStmtCountValue;

    // Lowers the process-wide limit.
    if runs_in_own_process("sync_readonly_memory_globals_enforces_max_prepared_stmt_count") {
        return;
    }
    let _max_guard = MaxPreparedStmtCountGuard::save();
    let cap = PreparedStmtCount.load(SeqCst) + 2;
    let cap_str = cap.to_string();
    sync_readonly_memory_globals(|name| {
        (name == "max_prepared_stmt_count").then(|| cap_str.clone())
    });
    assert_eq!(MaxPreparedStmtCountValue.load(SeqCst), cap);

    let store = MockStore::new(10);
    let mut s = session(&store);
    s.vars_mut()
        .add_prepared_stmt(1, plan_cache_stmt("select 1"))
        .unwrap();
    s.vars_mut()
        .add_prepared_stmt(2, plan_cache_stmt("select 2"))
        .unwrap();
    let err = s
        .vars_mut()
        .add_prepared_stmt(3, plan_cache_stmt("select 3"))
        .unwrap_err();
    assert_eq!(err.code(), 1461, "{err}");

    s.drop_prepared_stmt(1).unwrap();
    s.drop_prepared_stmt(2).unwrap();
    s.clean_closed_prepared_stmts();
}

#[test]
fn max_prepared_stmt_count_guard_restores_on_panic() {
    use tidb_sessionctx::variable::tidb_vars::MaxPreparedStmtCountValue;
    // Lowers the process-wide limit.
    if runs_in_own_process("max_prepared_stmt_count_guard_restores_on_panic") {
        return;
    }
    let before = MaxPreparedStmtCountValue.load(SeqCst);
    let res = std::panic::catch_unwind(|| {
        let _guard = MaxPreparedStmtCountGuard::save();
        MaxPreparedStmtCountValue.store(1, SeqCst);
        panic!("simulated failure after lowering max_prepared_stmt_count");
    });
    assert!(res.is_err());
    assert_eq!(MaxPreparedStmtCountValue.load(SeqCst), before);
}

/// The real `PrepareStmt` runs the prepare executor: a SELECT without a table is built by
/// `PlanBuilder.Build` in the planning context the session hands the planner (the prepared
/// statement is added with its column definitions), one with a table that the (empty)
/// InfoSchema does not have stops at the privilege check of a missing table (D04.1); two
/// statements are Go's `ErrPrepareMulti`.
#[test]
fn prepare_stmt_runs_the_prepare_executor() {
    let store = MockStore::new(10);
    let mut s = session(&store);
    s.vars_mut().current_db = "test".to_owned();
    let info = block_on(s.prepare_stmt("select ?")).unwrap();
    assert_eq!(info.param_count, 1);
    let names: Vec<&str> = info
        .fields
        .iter()
        .map(|f| f.column_name.o.as_str())
        .collect();
    assert_eq!(names, ["?"]);
    assert_eq!(s.vars().state.prepared_stmts.len(), 1);
    s.drop_prepared_stmt(info.stmt_id).unwrap();
    let e = block_on(s.prepare_stmt("select c from sbtest1 where id = ?")).unwrap_err();
    assert_eq!(e.code(), 1146, "{e}");
    let e = block_on(s.prepare_stmt("select 1; select 2")).unwrap_err();
    assert_eq!(e.code(), 8115, "{e}");
    assert!(s.is_idle());
}

// ---------------------------------------------------------------- metadata lock, MaxTS

/// An InfoSchema (version 1) with `test.sbtest1 (id BIGINT PRIMARY KEY, c CHAR)`, the table
/// resident in the cache (as the router's tests build it).
fn sbtest_info_schema() -> Arc<tidb_infoschema::InfoSchemaV2> {
    sbtest_info_schema_at(1)
}

/// `sbtest_info_schema` at the schema version `version` (as after a DDL).
fn sbtest_info_schema_at(version: i64) -> Arc<tidb_infoschema::InfoSchemaV2> {
    sbtest_info_schema_with(version, None)
}

/// `sbtest_info_schema` with `c CHAR CHARACTER SET utf8mb4 COLLATE utf8mb4_bin`: a condition
/// on `c` needs the column's collation (the ranger builds a field type from it; the plain
/// fixture's `c` has none).
fn sbtest_info_schema_collated() -> Arc<tidb_infoschema::InfoSchemaV2> {
    sbtest_info_schema_with(1, Some(("utf8mb4", "utf8mb4_bin")))
}

/// `sbtest_info_schema_at(version)`, `c` with the charset and collation `c_collation`.
fn sbtest_info_schema_with(
    version: i64,
    c_collation: Option<(&str, &str)>,
) -> Arc<tidb_infoschema::InfoSchemaV2> {
    sbtest_info_schema_and(version, c_collation, Vec::new())
}

/// `sbtest_info_schema` with `test.t2(a INT, b INT)` (id 111, no primary key, so it has
/// `_tidb_rowid`): two tables to join.
fn join_info_schema() -> Arc<tidb_infoschema::InfoSchemaV2> {
    use tidb_model::{ColumnInfo, StatePublic, TableInfo};
    use tidb_parser::model::CIStr;
    use tidb_parser::types::FieldType;
    let col = |id: i64, name: &str| {
        Arc::new(ColumnInfo {
            id,
            name: CIStr::new(name),
            offset: (id - 1) as isize,
            field_type: FieldType::new(tidb_base::mysql::TypeLong),
            state: StatePublic,
            ..Default::default()
        })
    };
    let t2 = TableInfo {
        id: 111,
        dbid: 2,
        name: CIStr::new("t2"),
        columns: Some(vec![col(1, "a"), col(2, "b")]),
        state: StatePublic,
        version: 5,
        max_column_id: 2,
        ..Default::default()
    };
    sbtest_info_schema_and(1, None, vec![t2])
}

/// `sbtest_info_schema_with(version, c_collation)` with the tables `extra` in `test` too.
fn sbtest_info_schema_and(
    version: i64,
    c_collation: Option<(&str, &str)>,
    extra: Vec<tidb_model::TableInfo>,
) -> Arc<tidb_infoschema::InfoSchemaV2> {
    use tidb_model::{ColumnInfo, DBInfo, StatePublic, TableInfo};
    use tidb_parser::model::CIStr;
    use tidb_parser::types::FieldType;
    let col = |id: i64, name: &str, tp: u8| {
        let mut field_type = FieldType::new(tp);
        if id == 1 {
            // The handle: `id INT PRIMARY KEY` (pk_is_handle).
            field_type.add_flag(tidb_base::mysql::PriKeyFlag | tidb_base::mysql::NotNullFlag);
        } else if let Some((charset, collation)) = c_collation {
            field_type.set_charset(charset);
            field_type.set_collate(collation);
        }
        Arc::new(ColumnInfo {
            id,
            name: CIStr::new(name),
            offset: (id - 1) as isize,
            field_type,
            state: StatePublic,
            ..Default::default()
        })
    };
    let t = TableInfo {
        id: 110,
        // The database's id, as the InfoSchema loader sets it.
        dbid: 2,
        name: CIStr::new("sbtest1"),
        columns: Some(vec![
            col(1, "id", tidb_base::mysql::TypeLonglong),
            col(2, "c", tidb_base::mysql::TypeString),
        ]),
        pk_is_handle: true,
        state: StatePublic,
        version: 5,
        max_column_id: 2,
        ..Default::default()
    };
    let mut db = DBInfo {
        id: 2,
        name: CIStr::new("test"),
        state: StatePublic,
        ..Default::default()
    };
    let mut tables = vec![Arc::new(t)];
    tables.extend(extra.into_iter().map(Arc::new));
    db.deprecated.tables = Some(tables);
    let mut b = tidb_infoschema::new_builder(None, None, tidb_infoschema::new_data());
    block_on(b.init_with_db_infos(vec![db], vec![], vec![], version)).unwrap();
    Arc::new(block_on(b.build(1)))
}

/// Repro, not a fix: a condition on a string column whose `FieldType` has an empty collation
/// panics in the planner (`invalid memory address or nil pointer dereference`, raised by
/// `new_field_type_with_collation`, crates/types/src/field_type.rs). Path: statistics
/// derivation of the DataSource (`derive_stats_by_filter` -> `selectivity` ->
/// `get_mask_and_ranges` -> `build_column_range` -> ranger `new_field_type_for_ranger`), which
/// builds the range field type with `NewFieldTypeWithCollation(tp, col.GetCollate(), ...)`.
/// Go v8.5.8 does the same (`util/ranger/ranger.go:797`, `types/field_type.go:56`: the
/// `*Collation` of an unknown name is nil and `coll.CharsetName` dereferences it), so this is
/// Go's behaviour. Only the hand-built fixture (`sbtest_info_schema`, `c` without charset and
/// collation) reaches it here: TiDB's DDL always fills the collation of a string column. Kept
/// ignored as a record until the maintainer decides; run with `--ignored` to see the panic.
#[test]
#[ignore = "repro of a panic Go has too; only a fixture without collation reaches it"]
#[should_panic(expected = "invalid memory address or nil pointer dereference")]
fn string_condition_on_a_column_without_collation_panics() {
    let store = MockStore::new(10);
    let mut s = sbtest_session(&store);
    let sql = "SELECT c FROM sbtest1 WHERE c = 'c03'";
    let _ = block_on(s.execute_stmt(parse(sql), sql));
}

/// A session over `store` whose domain InfoSchema has `test.sbtest1`, with
/// `tidb_enable_metadata_lock` on (Go's default; read at transaction start).
fn sbtest_session(store: &Arc<MockStore>) -> Session {
    tidb_sessionctx::variable::tidb_vars::EnableMDL.store(true, SeqCst);
    let mut s = session(store);
    s.set_domain_info_schema(sbtest_info_schema());
    s.vars_mut().current_db = "test".to_owned();
    s
}

const SBTEST_POINT: &str = "SELECT c FROM sbtest1 WHERE id=?";

/// The table IDs and versions registered in the session's metadata-lock table.
fn mdl_entries(s: &Session) -> Option<Vec<(i64, i64)>> {
    let m = s.vars().state.txn_ctx.related_table_for_mdl()?;
    let mut v: Vec<_> = m.0.lock().iter().map(|(k, v)| (*k, *v)).collect();
    v.sort();
    Some(v)
}

/// `PREPARE` registers the table (Go: a fresh statement context is not read-only, so the
/// lock branch runs) with the domain's schema version while the prepare executor runs, and
/// `PrepareStmt` clears it at the end (`rollbackOnError` → `RollbackTxn`), also when the
/// statement fails. The statement passes the metadata lock and stops at the next boundary
/// stub (see `prepare_of_the_sbtest_point_select_stops_after_the_lock`).
#[test]
fn prepare_registers_the_table_and_clears_it_at_the_end() {
    let store = MockStore::new(10);
    let mut s = sbtest_session(&store);
    // PrepareStmt's steps up to the prepare executor.
    let core = &mut s.core;
    core.sctx.vars.state.txn_ctx.info_schema = Some(
        tidb_sessionctx::variable::session_state::TxnInfoSchema(core.sctx.get_domain_info_schema()),
    );
    block_on(core.prepare_txn_ctx()).unwrap();
    assert!(core.sctx.vars.state.txn_ctx.enable_mdl);
    let mut exec = tidb_executor::prepared::new_prepare_exec(SBTEST_POINT);
    let res = block_on(exec.next(core));
    assert!(!core.sctx.vars.stmt_ctx().is_read_only);
    assert_eq!(mdl_entries(&s), Some(vec![(110, 1)]), "{res:?}");
    assert!(s.vars().stmt_ctx().related_table_ids.contains(&110));
    s.core.rollback_on_error();
    assert_eq!(mdl_entries(&s), None);

    // The whole PrepareStmt: cleared at the end, whether it succeeds or not.
    let _ = block_on(s.prepare_stmt(SBTEST_POINT));
    assert_eq!(mdl_entries(&s), None);
    assert!(s.is_idle());
    // A failing PREPARE (a table that does not exist) leaves nothing either.
    let _ = block_on(s.prepare_stmt("SELECT c FROM nosuch WHERE id=?"));
    assert_eq!(mdl_entries(&s), None);
    s.close();
}

/// Which path an EXECUTE of the session's running statement took (D05.3 spec §10.1).
#[derive(Debug, PartialEq)]
enum ExecutePath {
    /// The point plan short path: `PsStmt` set, `ExecStmt.PointGet`, a bare record set.
    PointGetShortPath,
    /// `runStmt` → `ExecStmt.Exec` → `finishStmt`.
    Normal,
}

/// The path of the running statement, checked against everything each path leaves behind:
/// the short path keeps the Execute plan in the statement context, runs at high priority and
/// is not a prepared statement for the slow log (`isPreparedStmt` false); the normal path
/// replaced both plans with the point get (`inheritContextFromExecuteStmt`).
fn execute_path(s: &Session) -> ExecutePath {
    let run = s.running.as_ref().expect("a running statement");
    let ctx_plan = s.vars().stmt_ctx().get_plan().expect("a plan");
    let ctx_plan_is_execute = ctx_plan
        .downcast_ref::<tidb_planner::core::common_plans::Execute>()
        .is_some();
    let ctx_plan_is_point_get = ctx_plan
        .downcast_ref::<tidb_planner::PhysicalPlanRef>()
        .is_some_and(|p| p.kind() == tidb_planner::PhysicalKind::PointGet);
    assert!(
        run.stmt
            .plan
            .as_ref()
            .is_some_and(|p| p.kind() == tidb_planner::PhysicalKind::PointGet)
    );
    assert!(run.stmt.execute_plan.is_none());
    if run.stmt.ps_stmt.is_some() {
        assert!(!run.wrapped, "a bare record set");
        assert!(!run.stmt.is_prepared(), "Prepared is false (slow log)");
        assert!(
            ctx_plan_is_execute,
            "the statement context keeps the Execute plan"
        );
        assert_eq!(s.vars().stmt_ctx().priority, tidb_base::mysql::HighPriority);
        ExecutePath::PointGetShortPath
    } else {
        assert!(run.wrapped, "an execStmtResult");
        assert!(run.stmt.is_prepared(), "inheritContextFromExecuteStmt");
        assert!(ctx_plan_is_point_get, "inheritContextFromExecuteStmt");
        assert_ne!(s.vars().stmt_ctx().priority, tidb_base::mysql::HighPriority);
        ExecutePath::Normal
    }
}

/// `f` over the session's prepared statement `stmt_id` (`PlanCacheStmt`).
fn prepared_of<R>(
    s: &Session,
    stmt_id: u32,
    f: impl FnOnce(&tidb_planner::core::plan_cache_utils::PlanCacheStmt) -> R,
) -> R {
    let ps = s.vars().get_prepared_stmt_by_id(stmt_id).unwrap();
    let ps = ps
        .downcast_ref::<parking_lot::Mutex<tidb_planner::core::plan_cache_utils::PlanCacheStmt>>()
        .unwrap();
    f(&ps.lock())
}

/// EXECUTE of the prepared point select, read to the end (the mock store has no row).
fn execute_point_select(s: &mut Session, stmt_id: u32) -> ExecutePath {
    let mut rs =
        block_on(s.execute_prepared_stmt(stmt_id, vec![tidb_types::datum::new_int_datum(1)]))
            .unwrap()
            .expect("a result set");
    let path = execute_path(s);
    let mut chk = rs.new_chunk().unwrap();
    block_on(rs.next(s, &mut chk)).unwrap();
    assert_eq!(chk.num_rows(), 0);
    block_on(rs.close(s)).unwrap();
    path
}

/// `PREPARE` + `EXECUTE` of the sysbench point select on the real session over the sbtest
/// InfoSchema (mock store): PREPARE passes the metadata lock and builds the plan (the column
/// `c` of `sbtest1`); EXECUTE plans the point get on the fast path with the parameter's
/// value. The statement is an autocommit read, not stale, at the schema version it was
/// prepared with, so `Compile` takes Go's point plan short path (D05.3 spec §10.1): the
/// session calls `ExecStmt.PointGet`, which builds and opens a point get executor, reads the
/// mock store (no row), and keeps the executor in the prepared statement (MaxTS); the
/// session is idle after the close. The second EXECUTE takes the same path and reuses it.
#[test]
fn prepare_of_the_sbtest_point_select_builds_the_plan() {
    let store = MockStore::new(10);
    let mut s = sbtest_session(&store);
    let info = block_on(s.prepare_stmt(SBTEST_POINT)).unwrap();
    let names: Vec<&str> = info
        .fields
        .iter()
        .map(|f| f.column_name.o.as_str())
        .collect();
    assert_eq!(names, ["c"]);
    assert_eq!(info.fields[0].table_name.o, "sbtest1");
    assert_eq!(mdl_entries(&s), None);
    for round in 1..=2 {
        assert_eq!(
            execute_point_select(&mut s, info.stmt_id),
            ExecutePath::PointGetShortPath
        );
        assert_eq!(params_of(&s), vec!["1".to_owned()]);
        assert_eq!(
            s.executed_stmts(),
            round,
            "the point get executor was opened"
        );
        assert!(s.is_idle(), "{}", s.state_snapshot());
        assert!(
            prepared_of(&s, info.stmt_id, |p| p.point_get.executor.is_some()),
            "the MaxTS point get executor is kept in the prepared statement for the next EXECUTE"
        );
    }
    s.drop_prepared_stmt(info.stmt_id).unwrap();
}

/// Puts the row `(handle, c)` of `table_id` (row format v2, `c` is column 2) into the mock
/// store.
fn put_row(store: &MockStore, table_id: i64, handle: i64, col_id: i64, c: &str) {
    let mut enc = tidb_tablecodec::rowcodec::Encoder::default();
    enc.enable = true;
    let mut d = tidb_types::datum::Datum::default();
    d.set_string(c.as_bytes().to_vec(), "utf8mb4_bin".to_owned());
    let val = tidb_tablecodec::encode_row(None, &[d], &[col_id], None, Some(&mut enc)).unwrap();
    let key = tidb_tablecodec::encode_row_key_with_handle(
        table_id,
        &tidb_kv::Handle::Int(tidb_kv::key::IntHandle(handle)),
    );
    store.rows.lock().insert(key.0, val);
}

/// EXECUTE of a one-parameter prepared statement read to the end: the first column of every
/// row as text, and whether the plan came from the instance plan cache.
fn execute_rows(
    s: &mut Session,
    stmt_id: u32,
    param: tidb_types::datum::Datum,
) -> (Vec<String>, bool) {
    let mut rs = block_on(s.execute_prepared_stmt(stmt_id, vec![param]))
        .unwrap()
        .expect("a result set");
    let found = s.vars().found_in_plan_cache;
    let mut out = Vec::new();
    loop {
        let mut chk = rs.new_chunk().unwrap();
        block_on(rs.next(s, &mut chk)).unwrap();
        if chk.num_rows() == 0 {
            break;
        }
        for i in 0..chk.num_rows() {
            out.push(String::from_utf8_lossy(chk.get_row(i).get_string(0)).into_owned());
        }
    }
    block_on(rs.close(s)).unwrap();
    assert!(s.is_idle(), "{}", s.state_snapshot());
    (out, found)
}

/// Go's point get executor reuse (`ExecStmt.PointGet`, D05.3 spec §10.1 item 3): the first
/// EXECUTE of the autocommit primary-key point get (MaxTS) builds the executor and keeps it
/// in the session's prepared statement; the next ones take it back and `Init` it from the
/// current plan, which is the instance plan cache's shared plan (a hit) rebuilt for the
/// parameter. Every parameter reads its own row (1, 2, a missing id, 1 again: no handle or
/// `done` flag from the previous execution leaks), only one executor is ever built, and the
/// cached plan's structural hash never changes (the executor only reads the plan).
#[test]
fn point_get_executor_is_reused_with_the_current_plan() {
    let store = MockStore::new(10);
    put_row(&store, 110, 1, 2, "one");
    put_row(&store, 110, 2, 2, "two");
    let cache = new_test_cache();
    let mut s = cached_session(&store, sbtest_info_schema(), &cache);
    let int = tidb_types::datum::new_int_datum;
    let p = block_on(s.prepare_stmt(SBTEST_POINT)).unwrap();
    let kept = |s: &Session| prepared_of(s, p.stmt_id, |p| p.point_get.executor.is_some());

    assert_eq!(
        execute_rows(&mut s, p.stmt_id, int(1)),
        (vec!["one".to_owned()], false)
    );
    assert!(kept(&s), "kept after the first EXECUTE");
    let before = cached_hashes(&cache);
    for (param, want) in [
        (2, Some("two")),
        (3, None),
        (1, Some("one")),
        (2, Some("two")),
    ] {
        let want: Vec<String> = want.into_iter().map(str::to_owned).collect();
        assert_eq!(
            execute_rows(&mut s, p.stmt_id, int(param)),
            (want, true),
            "id = {param}"
        );
        assert!(kept(&s), "given back after id = {param}");
    }
    assert_eq!(
        cached_hashes(&cache),
        before,
        "the cached plan is never written"
    );
    assert_eq!(s.executed_stmts(), 5);
    s.drop_prepared_stmt(p.stmt_id).unwrap();
}

/// What a statement leaves in the session for later statements, the slow log, the statement
/// summary and the metrics, while its rows are still open.
fn compile_effects(s: &Session) -> String {
    let vars = s.vars();
    let sc = vars.stmt_ctx();
    let plan = sc.get_plan().expect("a plan");
    let execute = plan
        .downcast_ref::<tidb_planner::core::common_plans::Execute>()
        .expect("the Execute plan");
    let run = s.running.as_ref().expect("a running statement");
    let related: std::collections::BTreeSet<i64> = sc.related_table_ids.iter().copied().collect();
    format!(
        "path {:?} name {:?} text {:?} params {:?} names {} plan {:?} own plan {:?} text {:?} lower {} \
         tables {:?} related {related:?} read only {} stale {} type {:?} digest {:?} use cache {} \
         slot {} hit {} binding {} preloaded {} warnings {:?} extra {} counted {} compiled {} \
         duration {} plan id {} column id {} last plan {:?} current {} node {:?} schema {:?}",
        execute_path(s),
        execute.name,
        execute.stmt_text,
        params_of(s),
        execute.output_names.len(),
        execute.plan,
        run.stmt.plan,
        run.stmt.origin_text(),
        run.stmt.lower_priority,
        sc.tables,
        sc.is_read_only,
        sc.is_staleness,
        sc.stmt_type(),
        sc.get_plan_digest(),
        sc.plan_cache_tracker.use_cache(),
        sc.plan_cache_col_slot().is_some(),
        vars.found_in_plan_cache,
        vars.found_in_binding,
        vars.binding_preloaded_from_storage,
        sc.get_warnings(),
        sc.extra_warn_handler.warning_count(),
        vars.last_stmt_node_counted,
        vars.last_compile_duration_recorded,
        vars.duration_compile > 0,
        vars.state.plan_id.0.load(SeqCst),
        vars.state.plan_column_id.0.load(SeqCst),
        s.core.sctx.last_executed_plan,
        s.core.sctx.current_plan.is_some(),
        run.stmt.stmt_node.is_some(),
        s.core.sctx.external_read.compiled_schema_version,
    )
}

/// The short compile path of a cached point get leaves the session exactly as the general one,
/// for the cached parameter, another one and a missing row.
#[test]
fn cached_point_get_compiles_with_the_same_effects_on_both_paths() {
    use tidb_types::datum::new_int_datum as int;
    let store = MockStore::new(10);
    put_row(&store, 110, 1, 2, "one");
    put_row(&store, 110, 2, 2, "two");
    let run = |general: bool| {
        let cache = new_test_cache();
        let mut s = cached_session(&store, sbtest_info_schema(), &cache);
        s.general_compile_only = general;
        let p = block_on(s.prepare_stmt(SBTEST_POINT)).unwrap();
        let mut out = Vec::new();
        for param in [int(1), int(1), int(2), int(3), int(2)] {
            let short_before = s.short_compiles;
            let mut rs = block_on(s.execute_prepared_stmt(p.stmt_id, vec![param]))
                .unwrap()
                .expect("a result set");
            let effects = compile_effects(&s);
            let mut chk = rs.new_chunk().unwrap();
            block_on(rs.next(&mut s, &mut chk)).unwrap();
            let rows: Vec<_> = (0..chk.num_rows())
                .map(|i| String::from_utf8_lossy(chk.get_row(i).get_string(0)).into_owned())
                .collect();
            block_on(rs.close(&mut s)).unwrap();
            assert!(s.is_idle(), "{}", s.state_snapshot());
            out.push((effects, rows, s.short_compiles - short_before));
        }
        out
    };
    let (short, general) = (run(false), run(true));
    let took: Vec<u64> = short.iter().map(|r| r.2).collect();
    assert_eq!(took, [0, 1, 1, 1, 1], "the first EXECUTE plans");
    assert!(general.iter().all(|r| r.2 == 0));
    for (i, (a, b)) in short.iter().zip(&general).enumerate() {
        assert_eq!(a.0, b.0, "effects of EXECUTE {i}");
        assert_eq!(a.1, b.1, "rows of EXECUTE {i}");
    }
    assert_eq!(short[2].1, ["two"]);
}

/// Each condition the short compile path does not handle sends the statement to the general
/// path, and the next plain statement takes the short one again.
#[test]
fn cached_point_get_takes_the_general_compile_path_when_something_asks_for_it() {
    let store = MockStore::new(10);
    put_row(&store, 110, 1, 2, "one");
    let cache = new_test_cache();
    let mut s = cached_session(&store, sbtest_info_schema(), &cache);
    let int = tidb_types::datum::new_int_datum;
    let one = || vec!["one".to_owned()];
    let p = block_on(s.prepare_stmt(SBTEST_POINT)).unwrap();
    execute_rows(&mut s, p.stmt_id, int(1));
    let took = |s: &mut Session, hit: bool| {
        let before = s.short_compiles;
        assert_eq!(execute_rows(s, p.stmt_id, int(1)), (one(), hit));
        s.short_compiles - before
    };
    assert_eq!(took(&mut s, true), 1);

    // The plan cache is off in the session.
    s.vars_mut().enable_prepared_plan_cache = false;
    assert_eq!(took(&mut s, false), 0);
    s.vars_mut().enable_prepared_plan_cache = true;
    assert_eq!(took(&mut s, true), 1);

    // The cache was flushed: the general path plans and caches again.
    cache.delete_all();
    assert_eq!(took(&mut s, false), 0);
    assert_eq!(took(&mut s, true), 1);

    // A variable of the cache key changed.
    let sql_mode = s.vars().sql_mode;
    s.vars_mut().sql_mode = 0;
    assert_eq!(took(&mut s, false), 0);
    assert_eq!(took(&mut s, true), 1);
    s.vars_mut().sql_mode = sql_mode;
    assert_eq!(took(&mut s, true), 1);

    // Reads of a closest replica may warn about a missing zone label.
    s.vars_mut()
        .set_replica_read(tidb_kv::option::ReplicaReadClosest);
    assert_eq!(took(&mut s, true), 0);
    s.vars_mut()
        .set_replica_read(tidb_kv::option::ReplicaReadLeader);
    assert_eq!(took(&mut s, true), 1);

    // A wrong number of parameters is the general path's error.
    let before = s.short_compiles;
    let err = block_on(s.execute_prepared_stmt(p.stmt_id, vec![]))
        .map(drop)
        .unwrap_err();
    assert!(tidb_base::dbterror::plannererrors::ErrWrongParamCount.equal(&err));
    assert_eq!(s.short_compiles, before);
    assert_eq!(took(&mut s, true), 1);

    // A new schema version drops the kept executor and preprocesses the statement again.
    s.set_domain_info_schema(sbtest_info_schema_at(99));
    assert_eq!(took(&mut s, false), 0);
    assert_eq!(took(&mut s, true), 1);
}

/// A parameter whose conversion to the key's type fails ends the short path after it has
/// started; the general path then reports the same warnings, once.
#[test]
fn cached_point_get_that_cannot_be_rebuilt_reports_its_warnings_once() {
    let store = MockStore::new(10);
    put_row(&store, 110, 1, 2, "one");
    let run = |general: bool| {
        let cache = new_test_cache();
        let mut s = cached_session(&store, sbtest_info_schema(), &cache);
        s.general_compile_only = general;
        let p = block_on(s.prepare_stmt(SBTEST_POINT)).unwrap();
        use tidb_types::datum::{Datum, new_string_datum as str};
        let mut out = Vec::new();
        let texts = ["1", "1", "abc", "1x", "1.5", "99999999999999999999", "1"];
        for param in texts
            .map(str)
            .into_iter()
            .chain([Datum::default(), str("1")])
        {
            let shown = format!("{param:?}");
            let rows = execute_rows(&mut s, p.stmt_id, param);
            let warnings = format!("{:?}", s.vars().stmt_ctx().get_warnings());
            out.push((shown, rows, warnings));
        }
        out
    };
    assert_eq!(run(false), run(true));
}

/// A point get by a secondary unique index reads at a TSO (not MaxTS), so its executor is
/// neither kept nor reused (Go's `useMaxTS`); every EXECUTE builds a new one, reads its own
/// row through the index, and the cached plan's index values are not written (A3 §2.3 9a).
#[test]
fn unique_index_point_get_is_not_reused_and_reads_its_own_row() {
    let store = MockStore::new(10);
    for (k, h, c) in [(7, 1, "seven"), (8, 2, "eight")] {
        let mut d = tidb_types::datum::Datum::default();
        d.set_int64(k);
        let mut enc = Vec::new();
        tidb_codec::encode_key(&tidb_base::gostd::time::utc(), &mut enc, &[d]).unwrap();
        let handle = tidb_kv::Handle::Int(tidb_kv::key::IntHandle(h));
        store.rows.lock().insert(
            tidb_tablecodec::encode_index_seek_key(111, 1, &enc).0,
            tidb_tablecodec::encode_handle_in_unique_index_value(&handle, false),
        );
        put_row(&store, 111, h, 3, c);
    }
    let cache = new_test_cache();
    let mut s = cached_session(&store, uk_info_schema(), &cache);
    let int = tidb_types::datum::new_int_datum;
    let p = block_on(s.prepare_stmt("SELECT c FROM uk1 WHERE k = ?")).unwrap();
    assert_eq!(
        execute_rows(&mut s, p.stmt_id, int(7)),
        (vec!["seven".to_owned()], false)
    );
    let before = cached_hashes(&cache);
    for (param, want) in [(8, Some("eight")), (9, None), (7, Some("seven"))] {
        let want: Vec<String> = want.into_iter().map(str::to_owned).collect();
        assert_eq!(
            execute_rows(&mut s, p.stmt_id, int(param)),
            (want, true),
            "k = {param}"
        );
        assert!(prepared_of(&s, p.stmt_id, |p| p
            .point_get
            .executor
            .is_none()));
    }
    assert_eq!(cached_hashes(&cache), before);
    s.drop_prepared_stmt(p.stmt_id).unwrap();
}

/// Outside an autocommit transaction (`autocommit = 0`, or after `BEGIN`) the same EXECUTE
/// takes the normal path: `IsSafeToReusePointGetExecutor` answers false, the statement keeps
/// the Execute plan and `Exec` replaces it with the point get.
#[test]
fn prepared_point_get_outside_autocommit_takes_the_normal_path() {
    for case in ["autocommit = 0", "begin"] {
        let store = MockStore::new(10);
        let mut s = sbtest_session(&store);
        let info = block_on(s.prepare_stmt(SBTEST_POINT)).unwrap();
        match case {
            "begin" => s.vars_mut().set_in_txn(true),
            _ => s
                .vars_mut()
                .set_status_flag(tidb_base::mysql::ServerStatusAutocommit, false),
        }
        assert_eq!(
            execute_point_select(&mut s, info.stmt_id),
            ExecutePath::Normal,
            "{case}"
        );
        assert_eq!(s.executed_stmts(), 1, "{case}");
        s.core.rollback_txn();
        s.drop_prepared_stmt(info.stmt_id).unwrap();
    }
}

/// After a schema change the EXECUTE re-preprocesses the prepared statement and records the
/// new schema version (`planCachePreprocess` step 4) before `Compile` compares it, so it
/// still takes the short path, as Go.
#[test]
fn prepared_point_get_after_a_schema_change_takes_the_short_path() {
    let store = MockStore::new(10);
    let mut s = sbtest_session(&store);
    let info = block_on(s.prepare_stmt(SBTEST_POINT)).unwrap();
    s.set_domain_info_schema(sbtest_info_schema_at(2));
    assert_eq!(
        execute_point_select(&mut s, info.stmt_id),
        ExecutePath::PointGetShortPath
    );
    assert_eq!(prepared_of(&s, info.stmt_id, |p| p.schema_version), 2);
    s.drop_prepared_stmt(info.stmt_id).unwrap();
}

/// `IsSafeToReusePointGetExecutor`'s three conditions one by one: a stale read, a session
/// outside an autocommit transaction, and a prepared statement of another schema version
/// each answer false (stale reads do not reach `Compile` on the new stack yet: the
/// preprocessor's stale-read branch is a boundary stub).
#[test]
fn is_safe_to_reuse_point_get_executor_checks_three_conditions() {
    use tidb_planner::core::plan_cache::is_safe_to_reuse_point_get_executor as safe;
    use tidb_planner::core::plan_cache_utils::PlanCacheStmt;
    let store = MockStore::new(10);
    let mut s = sbtest_session(&store);
    let is = sbtest_info_schema();
    let stmt = PlanCacheStmt {
        schema_version: 1,
        ..Default::default()
    };
    assert!(safe(s.vars(), is.as_ref(), &stmt));

    s.vars_mut().stmt_ctx_mut().is_staleness = true;
    assert!(!safe(s.vars(), is.as_ref(), &stmt), "stale read");
    s.vars_mut().stmt_ctx_mut().is_staleness = false;

    s.vars_mut().set_in_txn(true);
    assert!(!safe(s.vars(), is.as_ref(), &stmt), "explicit transaction");
    s.vars_mut().set_in_txn(false);
    s.vars_mut()
        .set_status_flag(tidb_base::mysql::ServerStatusAutocommit, false);
    assert!(!safe(s.vars(), is.as_ref(), &stmt), "autocommit = 0");
    s.vars_mut()
        .set_status_flag(tidb_base::mysql::ServerStatusAutocommit, true);

    let old = PlanCacheStmt {
        schema_version: 0,
        ..Default::default()
    };
    assert!(!safe(s.vars(), is.as_ref(), &old), "another schema version");
    assert!(safe(s.vars(), is.as_ref(), &stmt));
}

/// The text-protocol point select on the real session over the sbtest InfoSchema (mock store,
/// spec §9.2): the statement is handed over to `Compile`, planned on the fast path and frozen;
/// the transaction manager's current statement is then the very `Arc` of the `ExecStmt`. The
/// point get executor is built and opened, reads the mock store (no row), and the statement
/// ends with its autocommit transaction.
#[test]
fn text_protocol_point_select_runs_to_the_end() {
    let store = MockStore::new(10);
    let mut s = sbtest_session(&store);
    let sql = "SELECT c FROM sbtest1 WHERE id=10";
    let mut rs = block_on(s.execute_stmt(parse(sql), sql))
        .unwrap()
        .expect("a result set");
    assert_eq!(
        s.executed_stmts(),
        1,
        "the point get executor was built and opened"
    );
    assert!(
        s.vars().stmt_ctx().get_plan().is_some_and(|p| p
            .downcast_ref::<tidb_planner::PhysicalPlanRef>()
            .is_some_and(|p| p.kind() == tidb_planner::PhysicalKind::PointGet)),
        "the fast plan's point get"
    );
    let frozen = s.running.as_ref().unwrap().stmt.stmt_node.as_ref().unwrap();
    let current = s.core.txn_manager.get_current_stmt().unwrap();
    assert!(Arc::ptr_eq(frozen, current), "one frozen statement");
    let mut chk = rs.new_chunk().unwrap();
    block_on(rs.next(&mut s, &mut chk)).unwrap();
    assert_eq!(chk.num_rows(), 0);
    block_on(rs.close(&mut s)).unwrap();
    assert!(s.is_idle(), "{}", s.state_snapshot());
}

/// The outcome the router takes for a fallback (VS1 plan §4.3): the statement ends with a
/// boundary stub's error and the executed-statement count did not move (no executor opened).
/// Any other error (such as a 1105 "cannot find the reference" from `ResolveIndices`) would
/// reach the client instead of falling back. Returns the stub's block.
fn assert_falls_back<T>(s: &Session, what: &str, before: u64, r: Result<T, Error>) -> String {
    let e = match r {
        Ok(_) => panic!("{what}: ran on the new stack, expected a fallback"),
        Err(e) => e,
    };
    let Some(block) = blocked(&e) else {
        panic!("{what}: an error ({}) instead of a fallback: {e}", e.code());
    };
    assert_eq!(s.executed_stmts(), before, "{what}: an executor opened");
    assert!(s.is_idle(), "{what}: {}", s.state_snapshot());
    block.to_owned()
}

/// Range scans and `ORDER BY ... LIMIT` over the sbtest table now execute end-to-end on the
/// new stack (D12.1 Part 2A `TableReaderExecutor` + D07.3 `distsql` + D12.2/D12.5 root
/// operators) over the in-memory coprocessor `MockStore`, both as text queries and as
/// prepared statements (including plan cache hits on the second EXECUTE).
#[test]
fn range_and_order_by_limit_queries_run_on_new_stack() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let _enter = rt.enter();
    use tidb_types::datum::new_int_datum;
    let store = MockStore::new(10);
    for id in 1..=10 {
        put_row(&store, 110, id, 2, &format!("c{id:02}"));
    }
    let mut s = sbtest_session(&store);
    let text_cases: [(&str, Vec<String>); 4] = [
        (
            "SELECT c FROM sbtest1 WHERE id BETWEEN 1 AND 5",
            (1..=5).map(|i| format!("c{i:02}")).collect(),
        ),
        (
            "SELECT c FROM sbtest1 WHERE id BETWEEN 1 AND 5 ORDER BY c",
            (1..=5).map(|i| format!("c{i:02}")).collect(),
        ),
        (
            "SELECT c FROM sbtest1 ORDER BY id LIMIT 5",
            (1..=5).map(|i| format!("c{i:02}")).collect(),
        ),
        (
            "SELECT id, c FROM sbtest1 WHERE id BETWEEN 1 AND 10 ORDER BY c LIMIT 3",
            (1..=3).map(|i| format!("c{i:02}")).collect(),
        ),
    ];
    for (sql, want_c) in text_cases {
        let mut rs = block_on(s.execute_stmt(parse(sql), sql))
            .unwrap_or_else(|e| panic!("{sql}: {e}"))
            .expect("a result set");
        let fields = rs.fields(&s).unwrap();
        let c_idx = fields.len() - 1;
        let mut chk = rs.new_chunk().unwrap();
        let mut got = Vec::new();
        loop {
            block_on(rs.next(&mut s, &mut chk)).unwrap();
            if chk.num_rows() == 0 {
                break;
            }
            for i in 0..chk.num_rows() {
                got.push(String::from_utf8_lossy(chk.get_row(i).get_string(c_idx)).into_owned());
            }
        }
        block_on(rs.close(&mut s)).unwrap();
        assert!(s.is_idle(), "{sql}: {}", s.state_snapshot());
        assert_eq!(got, want_c, "{sql}");
    }
    let prepared = [
        ("SELECT c FROM sbtest1 WHERE id BETWEEN ? AND ?", 2),
        (
            "SELECT c FROM sbtest1 WHERE id BETWEEN ? AND ? ORDER BY c",
            2,
        ),
        (
            "SELECT id, c FROM sbtest1 WHERE id BETWEEN ? AND ? ORDER BY c LIMIT 3",
            2,
        ),
        ("SELECT c FROM sbtest1 WHERE id > ? ORDER BY id LIMIT 5", 1),
    ];
    for (sql, n) in prepared {
        let info = block_on(s.prepare_stmt(sql)).unwrap();
        for round in 1..=2 {
            let params = (0..n).map(|i| new_int_datum(1 + 9 * i)).collect();
            let mut rs = block_on(s.execute_prepared_stmt(info.stmt_id, params))
                .unwrap_or_else(|e| panic!("EXECUTE {sql} (round {round}): {e}"))
                .expect("a result set");
            let mut chk = rs.new_chunk().unwrap();
            let mut count = 0usize;
            loop {
                block_on(rs.next(&mut s, &mut chk)).unwrap();
                if chk.num_rows() == 0 {
                    break;
                }
                count += chk.num_rows();
            }
            block_on(rs.close(&mut s)).unwrap();
            assert!(s.is_idle());
            assert!(count > 0, "EXECUTE {sql} (round {round}): expected rows");
        }
        s.drop_prepared_stmt(info.stmt_id).unwrap();
    }
    // Parameter marker in LIMIT executes on the new stack.
    let sql = "SELECT c FROM sbtest1 ORDER BY id LIMIT ?";
    let info = block_on(s.prepare_stmt(sql)).unwrap();
    for round in 1..=2 {
        let mut rs = block_on(s.execute_prepared_stmt(info.stmt_id, vec![new_int_datum(5)]))
            .unwrap_or_else(|e| panic!("EXECUTE {sql} (round {round}): {e}"))
            .expect("a result set");
        let mut chk = rs.new_chunk().unwrap();
        let mut count = 0usize;
        loop {
            block_on(rs.next(&mut s, &mut chk)).unwrap();
            if chk.num_rows() == 0 {
                break;
            }
            count += chk.num_rows();
        }
        block_on(rs.close(&mut s)).unwrap();
        assert!(s.is_idle());
        assert_eq!(count, 5, "EXECUTE {sql} (round {round})");
    }
    s.drop_prepared_stmt(info.stmt_id).unwrap();
    assert!(s.executed_stmts() > 0);
}

/// What an EXECUTE of a prepared statement did: the rows `(id, c)` it returned when it ran
/// to the end on the new stack, or the block of the boundary stub it fell back at (checked
/// with [`assert_falls_back`]: no executor opened, the session idle); with
/// `FoundInPlanCache`.
fn execute_id_c_rows(
    s: &mut Session,
    stmt_id: u32,
    params: Vec<tidb_types::datum::Datum>,
    what: &str,
) -> (Result<Vec<(i64, String)>, String>, bool) {
    let before = s.executed_stmts();
    let r = block_on(s.execute_prepared_stmt(stmt_id, params));
    let found = s.vars().found_in_plan_cache;
    let mut rs = match r {
        Ok(rs) => rs.expect("a result set"),
        Err(e) => {
            let block = assert_falls_back::<()>(s, what, before, Err(e));
            return (Err(block), found);
        }
    };
    let mut out = Vec::new();
    loop {
        let mut chk = rs.new_chunk().unwrap();
        block_on(rs.next(s, &mut chk)).unwrap();
        if chk.num_rows() == 0 {
            break;
        }
        for i in 0..chk.num_rows() {
            let row = chk.get_row(i);
            let c = String::from_utf8_lossy(row.get_string(1)).into_owned();
            out.push((row.get_int64(0), c));
        }
    }
    block_on(rs.close(s)).unwrap();
    assert!(s.is_idle(), "{what}: {}", s.state_snapshot());
    (Ok(out), found)
}

/// Every `?` of a prepared statement reads its own parameter (Go numbers the markers by
/// position in `GeneratePlanCacheStmtWithAST`, `SetOrder`; #352: every marker read the first
/// parameter, so `id BETWEEN ? AND ?` became the range `[first, first]` and a point get that
/// returned one row). The table has the rows 1..=10 (`c` = "c<id>"). Each statement runs
/// twice with different values: the first EXECUTE optimizes (a plan cache miss), the second
/// meets the cached plan where it is cacheable (a hit, its ranges rebuilt for the new
/// values). Each EXECUTE either returns exactly the rows Go returns or falls back before any
/// executor opened, at the stub pinned here (the router then runs it on Go TiDB): it never
/// returns other rows.
#[test]
fn prepared_statement_markers_read_their_own_parameters() {
    use tidb_types::datum::{Datum, new_int_datum, new_string_datum};
    let store = MockStore::new(10);
    for id in 1..=10 {
        put_row(&store, 110, id, 2, &format!("c{id}"));
    }
    let cache = new_test_cache();
    let mut s = cached_session(&store, sbtest_info_schema_collated(), &cache);
    let int = new_int_datum;
    let str = new_string_datum;
    let rows = |ids: std::ops::RangeInclusive<i64>| -> Vec<(i64, String)> {
        ids.map(|id| (id, format!("c{id}"))).collect()
    };
    type Round = (Vec<Datum>, Vec<(i64, String)>, Option<&'static str>, bool);
    let cases: Vec<(&str, Vec<Round>)> = vec![
        // A table range scan [3, 7], then [2, 9] (Go: TableReader > TableRangeScan); both now
        // run end-to-end on the new stack, and the second is a plan cache hit.
        (
            "SELECT id, c FROM sbtest1 WHERE id BETWEEN ? AND ?",
            vec![
                (vec![int(3), int(7)], rows(3..=7), None, false),
                (vec![int(2), int(9)], rows(2..=9), None, true),
            ],
        ),
        (
            "SELECT id, c FROM sbtest1 WHERE id >= ? AND id <= ?",
            vec![
                (vec![int(3), int(7)], rows(3..=7), None, false),
                (vec![int(2), int(9)], rows(2..=9), None, true),
            ],
        ),
        // Markers not all in the range: the third parameter is the upper bound.
        (
            "SELECT id, c FROM sbtest1 WHERE c = ? AND id BETWEEN ? AND ?",
            vec![
                (vec![str("c5"), int(3), int(7)], rows(5..=5), None, false),
                (vec![str("c8"), int(2), int(9)], rows(8..=8), None, true),
            ],
        ),
        // Two equal conditions on the handle: the same value is a point get of that row,
        // run to the end on the new stack; different values are an empty range (Go: a
        // TableDual, not cached), now run by the basic executors (D12.2) and read as no rows.
        // With every marker reading the first parameter, the second EXECUTE returned the row 5.
        (
            "SELECT id, c FROM sbtest1 WHERE id = ? AND id = ?",
            vec![
                (vec![int(4), int(4)], rows(4..=4), None, false),
                (vec![int(5), int(6)], vec![], None, false),
            ],
        ),
    ];
    for (sql, rounds) in cases {
        let info = block_on(s.prepare_stmt(sql)).unwrap();
        for (round, (params, want, stop, hit)) in rounds.into_iter().enumerate() {
            let what = format!("EXECUTE {sql} (round {})", round + 1);
            let (got, found) = execute_id_c_rows(&mut s, info.stmt_id, params, &what);
            match got {
                Ok(got) => assert_eq!(got, want, "{what}: the rows"),
                Err(block) => {
                    assert_eq!(Some(block.as_str()), stop, "{what}: Go returns {want:?}")
                }
            }
            assert_eq!(found, hit, "{what}: FoundInPlanCache");
        }
        s.drop_prepared_stmt(info.stmt_id).unwrap();
    }
}

/// The parameter values in the session (`SessionVars.PlanCacheParams`), as text.
fn params_of(s: &Session) -> Vec<String> {
    s.vars()
        .state
        .plan_cache_params
        .lock()
        .all_param_values()
        .iter()
        .map(datum_text)
        .collect()
}

/// A datum as text (`NULL` for the null datum).
fn datum_text(d: &tidb_types::datum::Datum) -> String {
    if d.is_null() {
        return "NULL".to_owned();
    }
    String::from_utf8_lossy(&d.to_string().unwrap()).into_owned()
}

/// A real-session EXECUTE reads its parameters (D05.3 spec §8–§9): for an int, a string and
/// NULL, the plan cache's miss path sets the values into the session; the planning context
/// the session hands the planner (its `sessionexpr` context) reads them, and a `?` the
/// planner's expression rewriter builds in that context is a constant of the parameter's
/// value and type (Go's `ParamMarkerExpression`); planning goes on to the physical
/// optimization boundary, before anything ran.
#[test]
fn execute_reads_the_parameters_through_the_session_expression_context() {
    use tidb_sessionctx::exprctx::BuildContext;
    use tidb_types::datum::{Datum, new_int_datum, new_string_datum};
    let store = MockStore::new(10);
    let mut s = sbtest_session(&store);
    let info = block_on(s.prepare_stmt("SELECT c FROM sbtest1 WHERE id > ?")).unwrap();
    let select_marker = parse("SELECT ?");
    let ast::Stmt::Select(sel) = &select_marker else {
        unreachable!()
    };
    let marker = sel.fields.fields[0].expr.as_ref().unwrap();
    let cases: [(Datum, &str, u8); 3] = [
        (new_int_datum(7), "7", tidb_base::mysql::TypeLonglong),
        (new_string_datum("a"), "a", tidb_base::mysql::TypeVarString),
        // Go's InferParamTypeFromUnderlyingValue: a NULL parameter is a VARCHAR.
        (Datum::default(), "NULL", tidb_base::mysql::TypeVarString),
    ];
    for (param, text, tp) in cases {
        match block_on(s.execute_prepared_stmt(info.stmt_id, vec![param])) {
            Err(e) => {
                assert!(
                    PHYSICAL_BOUNDARIES.contains(&blocked(&e).unwrap_or_default()),
                    "{text}: {e}"
                );
                assert_eq!(s.executed_stmts(), 0, "{text}");
            }
            // With TableReaderExecutor (D12.1 Part 2A), `SELECT c FROM sbtest1 WHERE id > ?`
            // runs to completion on the new stack (empty table here, so 0 rows).
            Ok(rs) => {
                let mut rs = rs.expect("rows");
                let mut chk = rs.new_chunk().unwrap();
                block_on(rs.next(&mut s, &mut chk)).unwrap();
                assert_eq!(chk.num_rows(), 0, "{text}");
                block_on(rs.close(&mut s)).unwrap();
            }
        }
        assert!(s.is_idle(), "{text}");
        // The value the plan cache set (planCachePreprocess) ...
        let expected = vec![text.to_owned()];
        assert_eq!(params_of(&s), expected, "{text}");
        // ... is what the session's planning context reads ...
        let ctx = s.core.get_plan_ctx().expr_ctx;
        let v = ctx.get_eval_ctx().get_param_value(0).unwrap();
        assert_eq!(datum_text(&v), expected[0], "{text}");
        assert!(ctx.get_eval_ctx().get_param_value(1).is_err());
        // ... and what the planner builds a parameter marker from.
        let (expr, _) = tidb_planner::core::expression_rewriter::rewrite_ast_expr_with_plan_ctx(
            &*ctx as &dyn BuildContext,
            None,
            marker,
            None,
            &[],
            false,
        )
        .unwrap();
        let tidb_expression::Expr::Constant(c) = &*expr else {
            panic!("{text}: {expr:?}");
        };
        assert_eq!(datum_text(&c.value), expected[0], "{text}");
        assert_eq!(c.ret_type.get_type(), tp, "{text}");
    }
    s.drop_prepared_stmt(info.stmt_id).unwrap();
}

/// An autocommit read (`EXECUTE`, a plain SELECT) registers nothing: its statement context is
/// read-only and the session is not in a transaction (Go returns before the lock branch).
/// A statement of an explicit transaction registers (and keeps it to the end of the
/// transaction).
#[test]
fn autocommit_read_registers_nothing_explicit_txn_does() {
    use tidb_planner::core::plan_cache_utils::InfoSchemaLookup;
    use tidb_planner::core::preprocess::try_lock_mdl_and_update_schema_if_necessary as lock;
    let store = MockStore::new(10);
    let mut s = sbtest_session(&store);
    let is = sbtest_info_schema();
    let db = tidb_parser::model::CIStr::new("test");
    let tbl = InfoSchemaLookup::table_by_name(
        is.as_ref(),
        &db,
        &tidb_parser::model::CIStr::new("sbtest1"),
    )
    .unwrap();
    // Autocommit read (what EXECUTE of the point select is).
    let _ = compile(&mut s, "SELECT c FROM sbtest1 WHERE id = 1", 0);
    // Mark read-only explicitly for this unit test over the mock store (no coprocessor client).
    s.vars_mut().stmt_ctx_mut().is_read_only = true;
    let t = lock(
        &mut s.core.sctx.vars,
        &db,
        Arc::clone(&tbl),
        is.as_ref(),
        Some(is.as_ref()),
        None,
    )
    .unwrap();
    assert!(Arc::ptr_eq(&t, &tbl));
    assert_eq!(mdl_entries(&s).unwrap_or_default(), vec![]);
    assert!(s.vars().stmt_ctx().related_table_ids.contains(&110));
    s.core.rollback_txn();

    // In an explicit transaction the same read registers.
    s.vars_mut().set_in_txn(true);
    s.vars_mut().state.txn_ctx.enable_mdl = true;
    lock(
        &mut s.core.sctx.vars,
        &db,
        tbl,
        is.as_ref(),
        Some(is.as_ref()),
        None,
    )
    .unwrap();
    assert_eq!(mdl_entries(&s), Some(vec![(110, 1)]));
    // Reported per Go: a DDL job on the table at version 2 is held back by this session.
    let mut job2ver = HashMap::from([(7, 2), (8, 2)]);
    let job2ids = HashMap::from([(7, [110].into()), (8, [111].into())]);
    let mdl_state = s.vars().live_mdl_slot().lock().clone();
    crate::session::remove_lock_ddl_jobs_from_state(
        &mdl_state,
        s.vars().connection_id,
        &mut job2ver,
        &job2ids,
        false,
    );
    assert_eq!(job2ver, HashMap::from([(8, 2)]));
    s.core.rollback_txn();
    assert_eq!(mdl_entries(&s), None);
}

/// A point get by the integer primary key, and by the primary key of a clustered table, read
/// at MaxTS with no TSO request (Go `IsPointGetWithPKOrUniqueKeyByAutoCommit`); a point get
/// by a secondary unique index needs a second read and takes a TSO, as Go.
#[test]
fn autocommit_point_get_by_primary_key_reads_at_max_ts() {
    use tidb_planner::core::point_get_plan::PointGetPlan;
    let tbl = sbtest_info_schema()
        .table_by_name_resident(
            &tidb_parser::model::CIStr::new("test"),
            &tidb_parser::model::CIStr::new("sbtest1"),
        )
        .unwrap()
        .map(|t| Arc::clone(t.meta()))
        .unwrap();
    let uk = Arc::new(tidb_model::IndexInfo {
        id: 1,
        name: tidb_parser::model::CIStr::new("k"),
        unique: true,
        state: tidb_model::StatePublic,
        ..Default::default()
    });
    let mut clustered = tidb_model::TableInfo::clone(&tbl);
    clustered.is_common_handle = true;
    let pk = Arc::new(tidb_model::IndexInfo {
        primary: true,
        ..(*uk).clone()
    });
    let cases: Vec<(&str, PointGetPlan, usize, bool)> = vec![
        (
            "int handle",
            PointGetPlan {
                tbl_info: Arc::clone(&tbl),
                handle: Some(tidb_kv::Handle::Int(tidb_kv::key::IntHandle(1))),
                ..PointGetPlan::default()
            },
            0,
            true,
        ),
        (
            "clustered primary key",
            PointGetPlan {
                tbl_info: Arc::new(clustered),
                index_info: Some(pk),
                ..PointGetPlan::default()
            },
            0,
            true,
        ),
        (
            "secondary unique index",
            PointGetPlan {
                tbl_info: Arc::clone(&tbl),
                index_info: Some(uk),
                ..PointGetPlan::default()
            },
            1,
            false,
        ),
    ];
    for (name, plan, tso, max_ts) in cases {
        let store = MockStore::new(10);
        let mut s = session(&store);
        block_on(s.core.prepare_txn_ctx()).unwrap();
        let node = parse("SELECT c FROM sbtest1 WHERE id = 1");
        reset_context_of_stmt(&mut s.core, &node, "").unwrap();
        s.core
            .txn_manager
            .on_stmt_start(&mut s.core.sctx, Some(&node))
            .unwrap();
        let plan: tidb_planner::PhysicalPlanRef = Arc::new(plan);
        s.core
            .advise_optimize_with_plan_and_then_warm_up(&plan)
            .unwrap();
        let ts = block_on(s.core.get_stmt_read_ts()).unwrap();
        assert_eq!(ts == u64::MAX, max_ts, "{name}: ts {ts}");
        assert_eq!(store.requests.load(SeqCst), tso, "{name}");
        s.core.rollback_txn();
    }
}

/// A prepared statement as PREPARE leaves it in the session (on a real session PREPARE
/// still stops at the plan builder, so the test builds the `PlanCacheStmt`).
fn register_prepared(s: &mut Session, id: u32, sql: &str) {
    let mut ps = tidb_planner::core::plan_cache_utils::PlanCacheStmt::default();
    ps.prepared_ast.stmt = Box::new(parse(sql));
    ps.prepared_ast.stmt_type = "Select".to_owned();
    ps.stmt_text = sql.to_owned();
    ps.stmt_raw_bytes = Arc::from(sql.as_bytes());
    ps.params = sql.match_indices('?').map(|(i, _)| i).collect();
    s.vars_mut()
        .add_prepared_stmt(id, Arc::new(parking_lot::Mutex::new(ps)))
        .unwrap();
}

/// Where an EXECUTE that is not a point get stops while the planner and the executors are not
/// finished: the statistics derivation (D10.6), FindBestTask (D10.2), ResolveIndices
/// (D10.9) or the cost (D10.5), in that order; with a finished plan, building an executor
/// not ported yet in `Exec` (the table reader D12.1, VS1-34). Every one of them comes before an executor opened, so the caller falls
/// back. The plan replayer capture (`recordTableRuntimeStats`) no longer stops it (see
/// `plan_replayer_capture_records_the_table_stats_and_goes_on`).
const PHYSICAL_BOUNDARIES: [&str; 5] = ["D10.6", "D10.2", "D10.9", "D10.5", "D12.1"];

/// With the plan replayer capture on (Go's default once the session loaded the global
/// values), the column statistics usage records the statistics of the visited tables in
/// `StmtCtx.TableStats` (`recordTableRuntimeStats`: the pseudo table, as Go's nil statistics
/// handle gives) and the statement goes on: without a capture task (the new stack loads
/// none) neither the planner nor the capture check of `Exec` stops it, and a non-point
/// EXECUTE is planned to the end and stops when `Exec` builds the table reader executor
/// (D12.1), before any executor opened.
#[test]
fn plan_replayer_capture_records_the_table_stats_and_goes_on() {
    let store = MockStore::new(10);
    let mut s = sbtest_session(&store);
    s.vars_mut().enable_plan_replayer_capture = true;
    assert!(s.vars().is_plan_replayer_capture_enabled());
    let info = block_on(s.prepare_stmt("SELECT c FROM sbtest1 WHERE id > ?")).unwrap();
    let mut rs =
        block_on(s.execute_prepared_stmt(info.stmt_id, vec![tidb_types::datum::new_int_datum(1)]))
            .unwrap()
            .expect("a result set");
    let mut chk = rs.new_chunk().unwrap();
    block_on(rs.next(&mut s, &mut chk)).unwrap();
    block_on(rs.close(&mut s)).unwrap();
    let sc = s.vars().stmt_ctx();
    assert_eq!(sc.table_stats.len(), 1);
    let stats = sc.table_stats[&110]
        .downcast_ref::<Option<Arc<tidb_statistics::Table>>>()
        .expect("a statistics table")
        .as_ref()
        .expect("the pseudo table");
    assert!(stats.hist_coll.pseudo);
    assert_eq!(stats.hist_coll.physical_id, 110);
    assert!(s.is_idle());
    s.drop_prepared_stmt(info.stmt_id).unwrap();
    s.clean_closed_prepared_stmts();
}

/// The binary protocol's EXECUTE of a prepared statement runs through `ExecuteStmt` with an
/// EXECUTE node (Go `ExecutePreparedStmt`): `ResetContextOfStmt` works on the prepared
/// SELECT and its text, and `Compile` runs `IsReadOnly`, the preprocessor and
/// `planner.Optimize` (the plan cache's miss path) up to the physical optimization
/// boundary, so the caller falls back; restoring the checkpoint gives the session back
/// exactly (also the parameter values the planner set). The statement-level helpers read the
/// prepared statement too.
#[test]
fn execute_of_a_prepared_stmt_reaches_the_planner() {
    let store = MockStore::new(10);
    let mut s = sbtest_session(&store);
    // Prepare under default settings, then switch to cost_model_version=1 (EXC.B) before
    // EXECUTE so EXECUTE reaches physical planning and falls back, exercising checkpoint /
    // restore now that TableReader executes `SELECT c FROM sbtest1 WHERE id > ?`.
    let sql = "SELECT c FROM sbtest1 WHERE id > ?";
    let info = block_on(s.prepare_stmt(sql)).unwrap();
    s.vars_mut().cost_model_version = 1;
    s.vars().stmt_ctx().append_warning(Error::plain("earlier"));
    let before = s.state_snapshot();
    let cp = s.checkpoint();
    let e =
        block_on(s.execute_prepared_stmt(info.stmt_id, vec![tidb_types::datum::new_int_datum(1)]))
            .err()
            .unwrap();
    assert_eq!(blocked(&e), Some("EXC.B"), "{e}");
    let sc = s.vars().stmt_ctx();
    assert!(sc.in_select_stmt);
    assert!(sc.is_read_only, "Compile ran planner.IsReadOnly");
    assert_eq!(sc.original_sql, sql);
    assert_eq!(s.executed_stmts(), 0);
    assert!(
        s.is_idle(),
        "rollbackOnError ended the statement's transaction"
    );
    assert_eq!(
        s.vars()
            .state
            .plan_cache_params
            .lock()
            .all_param_values()
            .len(),
        1
    );
    s.restore(cp).unwrap();
    assert_eq!(s.state_snapshot(), before);
    assert!(s.is_idle());
    assert_eq!(s.vars().stmt_ctx().warning_count(), 1);

    // isEndTxnStmt of an EXECUTE is that of its statement; an unknown name is Go's 8111.
    let exec_of = |s: &Session, id: u32| {
        ast::Stmt::Execute(Box::new(ast::ExecuteStmt {
            prep_stmt: Some(s.vars().get_prepared_stmt_by_id(id).unwrap()),
            prep_stmt_id: id,
            ..Default::default()
        }))
    };
    assert!(!crate::session::is_end_txn_stmt(&exec_of(&s, info.stmt_id), s.vars()).unwrap());
    register_prepared(&mut s, 2, "COMMIT");
    assert!(crate::session::is_end_txn_stmt(&exec_of(&s, 2), s.vars()).unwrap());
    let by_name = ast::Stmt::Execute(Box::new(ast::ExecuteStmt {
        name: "nope".to_owned(),
        ..Default::default()
    }));
    let e = crate::session::is_end_txn_stmt(&by_name, s.vars()).unwrap_err();
    assert_eq!(e.code(), 8111);
    assert!(matches!(
        crate::session::resolve_prepared_stmt(Some(&exec_of(&s, 2)), Some(s.vars())),
        Ok(Some(crate::session::ResolvedStmt::Prepared(_)))
    ));
    assert!(matches!(
        crate::session::resolve_prepared_stmt(Some(&exec_of(&s, 2)), None),
        Ok(None)
    ));

    // A value that is not a plan-cache statement is refused before anything runs.
    s.vars_mut().add_prepared_stmt(3, Arc::new(())).unwrap();
    let e = block_on(s.execute_prepared_stmt(3, vec![])).err().unwrap();
    assert!(e.to_string().contains("invalid PlanCacheStmt type"), "{e}");
    s.drop_prepared_stmt(info.stmt_id).unwrap();
    s.drop_prepared_stmt(2).unwrap();
    s.drop_prepared_stmt(3).unwrap();
    s.clean_closed_prepared_stmts();
}

/// A BIGINT overflow inside a coprocessor request: `id + 9223372036854775807 > 0` is pushed
/// down, TiKV answers with `SelectResponse.error` (1690 and TiKV's message), and the
/// statement fails with the error distsql's select result makes of it
/// (`ClassTiKV.Synthesize`). Go's `terror.ToSQLError`, which `clientConn.writeError` sends,
/// gives the client code 1690, SQLSTATE `22003` and TiKV's message (#486: tidb-rs sent
/// `HY000`; the router's conversion is tested in poc-session).
#[test]
fn pushed_down_overflow_is_tikv_error_with_sqlstate_22003() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let _enter = rt.enter();
    let store = MockStore::new(10);
    for id in 1..=3 {
        put_row(&store, 110, id, 2, &format!("c{id:02}"));
    }
    let mut s = sbtest_session(&store);
    let sql = "SELECT c FROM sbtest1 WHERE id + 9223372036854775807 > 0";
    let err = match block_on(s.execute_stmt(parse(sql), sql)) {
        Err(e) => e,
        Ok(rs) => {
            let mut rs = rs.expect("a result set");
            let mut chk = rs.new_chunk().unwrap();
            let err = loop {
                match block_on(rs.next(&mut s, &mut chk)) {
                    Err(e) => break e,
                    Ok(()) if chk.num_rows() == 0 => panic!("{sql}: no error"),
                    Ok(()) => {}
                }
            };
            let _ = block_on(rs.close(&mut s));
            err
        }
    };
    let msg = "BIGINT value is out of range in '(1 + 9223372036854775807)'";
    assert!(err.is_normalized(), "{err}");
    assert_eq!(err.code(), 1690, "{err}");
    // From the coprocessor (TiKV's message, class tikv), not evaluated by TiDB (whose
    // message names the column: `(test.sbtest1.id + 9223372036854775807)`).
    assert_eq!(err.rfc_code(), "tikv:1690");
    assert_eq!(String::from_utf8(err.get_msg()).unwrap(), msg);
    let m = tidb_base::terror::to_sql_error(&err);
    assert_eq!(
        (
            m.code,
            m.state.as_str(),
            String::from_utf8(m.message).unwrap()
        ),
        (1690, "22003", msg.to_owned())
    );
}

/// The coprocessor client of [`MockStore`]: the planner keeps it in the planning context;
/// no test sends a request.
/// In-memory coprocessor client over [`MockRows`]: decodes `tipb::DagRequest`, scans matching
/// key ranges from `MockStore.rows`, executes pushed-down `TableScan` / `Selection` / `TopN`
/// / `Limit`, and encodes the result as a `tipb::SelectResponse` (`TypeChunk` or
/// `TypeDefault`). Used by session integration tests (`sbtest_results`, range queries).
struct MockClient {
    rows: MockRows,
    captured_tags: CapturedTags,
    captured_trace_infos: CapturedTraceInfos,
    tidb_cop_handler: Option<TidbCopHandler>,
}

struct MockCopSubset(Vec<u8>);

impl tidb_kv::kv::ResultSubset for MockCopSubset {
    fn get_data(&self) -> &[u8] {
        &self.0
    }
    fn get_start_key(&self) -> &Key {
        static EMPTY: Key = Key(Vec::new());
        &EMPTY
    }
    fn mem_size(&self) -> i64 {
        self.0.len() as i64
    }
    fn resp_time(&self) -> std::time::Duration {
        std::time::Duration::ZERO
    }
}

struct MockCopResponse {
    data: Option<Vec<u8>>,
}

impl tidb_kv::kv::Response for MockCopResponse {
    fn next<'a>(
        &'a mut self,
        _: &'a tidb_kv::Context,
    ) -> KvFuture<'a, Option<Box<dyn tidb_kv::kv::ResultSubset>>> {
        let data = self.data.take();
        Box::pin(async move {
            Ok(data.map(|d| Box::new(MockCopSubset(d)) as Box<dyn tidb_kv::kv::ResultSubset>))
        })
    }
    fn close(&mut self) -> Result<(), Error> {
        self.data = None;
        Ok(())
    }
}

fn tipb_col_to_field_type(col: &tipb::ColumnInfo) -> tidb_parser::types::FieldType {
    let mut ft = tidb_types::field_type::new_field_type(col.get_tp() as u8);
    ft.set_flag(col.get_flag() as usize);
    ft.set_flen(col.get_column_len() as isize);
    ft.set_decimal(col.get_decimal() as isize);
    if matches!(
        ft.get_type(),
        tidb_base::mysql::TypeString
            | tidb_base::mysql::TypeVarchar
            | tidb_base::mysql::TypeVarString
    ) {
        ft.set_charset("utf8mb4");
        ft.set_collate("utf8mb4_bin");
    }
    ft
}

thread_local! {
    /// The first evaluation error of the coprocessor request [`MockClient::send`] is running:
    /// TiKV's `EvaluateError::Custom { code, msg }`, which ends the request with
    /// `SelectResponse.error` set (TiKV `handle_qe_response`).
    static COP_EVAL_ERROR: std::cell::RefCell<Option<(i32, String)>> =
        const { std::cell::RefCell::new(None) };
}

fn eval_tipb_expr(expr: &tipb::Expr, row: &[tidb_types::datum::Datum]) -> tidb_types::datum::Datum {
    use tidb_types::datum::{Datum, new_bytes_datum, new_int_datum, new_uint_datum};
    match expr.get_tp() {
        tipb::ExprType::ColumnRef => {
            let (_, idx) = tidb_codec::number::decode_int(expr.get_val()).unwrap();
            row[idx as usize].clone()
        }
        tipb::ExprType::Int64 => {
            let (_, v) = tidb_codec::number::decode_int(expr.get_val()).unwrap();
            new_int_datum(v)
        }
        tipb::ExprType::Uint64 => {
            let (_, v) = tidb_codec::number::decode_uint(expr.get_val()).unwrap();
            new_uint_datum(v)
        }
        tipb::ExprType::String | tipb::ExprType::Bytes => new_bytes_datum(expr.get_val().to_vec()),
        tipb::ExprType::Null => Datum::default(),
        tipb::ExprType::ScalarFunc => {
            let children = expr.get_children();
            let sig = expr.get_sig();
            match sig {
                tipb::ScalarFuncSig::EqInt
                | tipb::ScalarFuncSig::NeInt
                | tipb::ScalarFuncSig::LtInt
                | tipb::ScalarFuncSig::LeInt
                | tipb::ScalarFuncSig::GtInt
                | tipb::ScalarFuncSig::GeInt => {
                    let a = eval_tipb_expr(&children[0], row);
                    let b = eval_tipb_expr(&children[1], row);
                    if a.is_null() || b.is_null() {
                        return Datum::default();
                    }
                    let (av, bv) = (a.get_int64(), b.get_int64());
                    let res = match sig {
                        tipb::ScalarFuncSig::EqInt => av == bv,
                        tipb::ScalarFuncSig::NeInt => av != bv,
                        tipb::ScalarFuncSig::LtInt => av < bv,
                        tipb::ScalarFuncSig::LeInt => av <= bv,
                        tipb::ScalarFuncSig::GtInt => av > bv,
                        tipb::ScalarFuncSig::GeInt => av >= bv,
                        _ => unreachable!(),
                    };
                    new_int_datum(i64::from(res))
                }
                tipb::ScalarFuncSig::EqString
                | tipb::ScalarFuncSig::NeString
                | tipb::ScalarFuncSig::LtString
                | tipb::ScalarFuncSig::LeString
                | tipb::ScalarFuncSig::GtString
                | tipb::ScalarFuncSig::GeString => {
                    let a = eval_tipb_expr(&children[0], row);
                    let b = eval_tipb_expr(&children[1], row);
                    if a.is_null() || b.is_null() {
                        return Datum::default();
                    }
                    let (av, bv) = (a.get_bytes(), b.get_bytes());
                    let res = match sig {
                        tipb::ScalarFuncSig::EqString => av == bv,
                        tipb::ScalarFuncSig::NeString => av != bv,
                        tipb::ScalarFuncSig::LtString => av < bv,
                        tipb::ScalarFuncSig::LeString => av <= bv,
                        tipb::ScalarFuncSig::GtString => av > bv,
                        tipb::ScalarFuncSig::GeString => av >= bv,
                        _ => unreachable!(),
                    };
                    new_int_datum(i64::from(res))
                }
                tipb::ScalarFuncSig::PlusInt => {
                    let a = eval_tipb_expr(&children[0], row);
                    let b = eval_tipb_expr(&children[1], row);
                    if a.is_null() || b.is_null() {
                        return Datum::default();
                    }
                    let (av, bv) = (a.get_int64(), b.get_int64());
                    match av.checked_add(bv) {
                        Some(v) => new_int_datum(v),
                        None => {
                            // TiKV `IntIntPlus::calc`: `Error::overflow("BIGINT", "(a + b)")`,
                            // code `ERR_DATA_OUT_OF_RANGE` (1690).
                            COP_EVAL_ERROR.with_borrow_mut(|e| {
                                e.get_or_insert_with(|| {
                                    (
                                        1690,
                                        format!("BIGINT value is out of range in '({av} + {bv})'"),
                                    )
                                });
                            });
                            Datum::default()
                        }
                    }
                }
                tipb::ScalarFuncSig::CastIntAsDecimal => {
                    let a = eval_tipb_expr(&children[0], row);
                    if a.is_null() {
                        return Datum::default();
                    }
                    let mut dec = tidb_types::MyDecimal::default();
                    dec.from_int(a.get_int64());
                    let mut d = Datum::default();
                    d.set_mysql_decimal(dec);
                    d
                }
                tipb::ScalarFuncSig::CastIntAsReal => {
                    let a = eval_tipb_expr(&children[0], row);
                    if a.is_null() {
                        return Datum::default();
                    }
                    let mut d = Datum::default();
                    d.set_float64(a.get_int64() as f64);
                    d
                }
                tipb::ScalarFuncSig::LogicalAnd => {
                    let a = eval_tipb_expr(&children[0], row);
                    let b = eval_tipb_expr(&children[1], row);
                    let av = !a.is_null() && a.get_int64() != 0;
                    let bv = !b.is_null() && b.get_int64() != 0;
                    new_int_datum(i64::from(av && bv))
                }
                tipb::ScalarFuncSig::LogicalOr => {
                    let a = eval_tipb_expr(&children[0], row);
                    let b = eval_tipb_expr(&children[1], row);
                    let av = !a.is_null() && a.get_int64() != 0;
                    let bv = !b.is_null() && b.get_int64() != 0;
                    new_int_datum(i64::from(av || bv))
                }
                // `ISNULL` of an INT, a REAL or a string (TiKV `int_is_null`, `real_is_null`,
                // `string_is_null`): 1 for NULL, else 0, never NULL.
                tipb::ScalarFuncSig::IntIsNull
                | tipb::ScalarFuncSig::RealIsNull
                | tipb::ScalarFuncSig::StringIsNull => {
                    let a = eval_tipb_expr(&children[0], row);
                    new_int_datum(i64::from(a.is_null()))
                }
                tipb::ScalarFuncSig::UnaryNotInt => {
                    let a = eval_tipb_expr(&children[0], row);
                    if a.is_null() {
                        return Datum::default();
                    }
                    new_int_datum(i64::from(a.get_int64() == 0))
                }
                // `LIKE` over the mock's utf8mb4_bin strings (TiKV `like`).
                tipb::ScalarFuncSig::LikeSig => {
                    let v = eval_tipb_expr(&children[0], row);
                    let p = eval_tipb_expr(&children[1], row);
                    let e = eval_tipb_expr(&children[2], row);
                    if v.is_null() || p.is_null() || e.is_null() {
                        return Datum::default();
                    }
                    let mut pattern = tidb_types::collate::get_collator("utf8mb4_bin").pattern();
                    pattern.compile(p.get_bytes(), e.get_int64() as u8);
                    new_int_datum(i64::from(pattern.do_match(v.get_bytes())))
                }
                // `IN` over INT as TiKV evaluates it (`compare_in_int_type_by_hash`,
                // `init_compare_in_data` in third_party impl_compare_in.rs): the constant items
                // go into a map keyed by their int64 bits, where the first constant of a bit
                // pattern keeps its unsigned flag; the value matches a map entry when it is not
                // negative or the flags agree, and then each non-constant item with the same
                // rule. So a pushed `IN (18446744073709551615, -1)` misses the signed -1, as
                // TiKV does (#765, a Go and TiKV fault kept as Go has it, go-bug-kept).
                tipb::ScalarFuncSig::InInt => {
                    let v = eval_tipb_expr(&children[0], row);
                    if v.is_null() {
                        return Datum::default();
                    }
                    let unsigned = |e: &tipb::Expr| {
                        tidb_base::mysql::has_unsigned_flag(e.get_field_type().get_flag() as usize)
                    };
                    let (base, base_unsigned) = (v.get_int64(), unsigned(&children[0]));
                    let matches = |item_unsigned: bool| base >= 0 || base_unsigned == item_unsigned;
                    let mut has_null = false;
                    let mut lookup: HashMap<i64, bool> = HashMap::new();
                    let mut non_const = Vec::new();
                    for c in children[1..].iter().rev() {
                        match c.get_tp() {
                            tipb::ExprType::ScalarFunc | tipb::ExprType::ColumnRef => {
                                non_const.push(c)
                            }
                            tipb::ExprType::Null => has_null = true,
                            _ => {
                                lookup.insert(eval_tipb_expr(c, row).get_int64(), unsigned(c));
                            }
                        }
                    }
                    if lookup.get(&base).is_some_and(|&u| matches(u)) {
                        return new_int_datum(1);
                    }
                    for c in non_const.into_iter().rev() {
                        let x = eval_tipb_expr(c, row);
                        if x.is_null() {
                            has_null = true;
                        } else if x.get_int64() == base && matches(unsigned(c)) {
                            return new_int_datum(1);
                        }
                    }
                    if has_null {
                        Datum::default()
                    } else {
                        new_int_datum(0)
                    }
                }
                // `IN` (TiKV `in_string` over utf8mb4_bin): 1 on a match, else NULL when the
                // value or an item is NULL, else 0.
                tipb::ScalarFuncSig::InString => {
                    let v = eval_tipb_expr(&children[0], row);
                    if v.is_null() {
                        return Datum::default();
                    }
                    let mut has_null = false;
                    for c in &children[1..] {
                        let x = eval_tipb_expr(c, row);
                        if x.is_null() {
                            has_null = true;
                        } else if x.get_bytes() == v.get_bytes() {
                            return new_int_datum(1);
                        }
                    }
                    if has_null {
                        Datum::default()
                    } else {
                        new_int_datum(0)
                    }
                }
                // `CASE WHEN` (TiKV `case_when`): the THEN of the first WHEN that is true (not
                // NULL, not 0), else the ELSE, else NULL. The WHENs are integers (Go wraps the
                // others in `istrue_with_null`).
                tipb::ScalarFuncSig::CaseWhenInt | tipb::ScalarFuncSig::CaseWhenString => {
                    let mut i = 0;
                    while i + 1 < children.len() {
                        let w = eval_tipb_expr(&children[i], row);
                        if !w.is_null() && w.get_int64() != 0 {
                            return eval_tipb_expr(&children[i + 1], row);
                        }
                        i += 2;
                    }
                    if children.len() % 2 == 1 {
                        eval_tipb_expr(&children[children.len() - 1], row)
                    } else {
                        Datum::default()
                    }
                }
                other => panic!("MockClient: unsupported ScalarFuncSig {other:?}"),
            }
        }
        other => panic!("MockClient: unsupported ExprType {other:?}"),
    }
}

impl Client for MockClient {
    fn send(
        &self,
        ctx: &tidb_kv::Context,
        req: &tidb_kv::kv::Request,
        _: Option<tidb_kv::kv::OptionValue>,
        _: &tidb_kv::kv::ClientSendOption,
    ) -> Box<dyn tidb_kv::kv::Response> {
        self.captured_trace_infos
            .lock()
            .push(("cop", ctx.trace_info().cloned()));
        if req.store_type == tidb_base::kv::TiDB
            && let Some(handler) = &self.tidb_cop_handler
        {
            return Box::new(MockCopResponse {
                data: Some(handler(req)),
            });
        }
        use protobuf::Message;
        COP_EVAL_ERROR.with_borrow_mut(|e| *e = None);
        let mut dag = tipb::DagRequest::default();
        dag.merge_from_bytes(&req.data).expect("valid DAGRequest");
        let execs = dag.get_executors();
        let key_ranges = req
            .key_ranges
            .as_ref()
            .map(|krs| krs.clone().append_self_to(Vec::new()))
            .unwrap_or_default();
        let first_key = key_ranges
            .first()
            .map_or(&[][..], |kr| kr.start_key.0.as_slice());
        let cop_tag = req
            .resource_group_tagger
            .as_ref()
            .map_or_else(Vec::new, |t| {
                tidb_store::util::resourcegrouptag::encode_tag_with_key(t, first_key)
            });
        self.captured_tags.lock().push(("cop", cop_tag));
        let mut matched: Vec<(Vec<u8>, Vec<u8>)> = {
            let store = self.rows.lock();
            store
                .iter()
                .filter(|(k, _)| {
                    key_ranges.iter().any(|kr| {
                        k.as_slice() >= kr.start_key.0.as_slice()
                            && k.as_slice() < kr.end_key.0.as_slice()
                    })
                })
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect()
        };
        if req.desc {
            matched.sort_by(|a, b| b.0.cmp(&a.0));
        } else {
            matched.sort_by(|a, b| a.0.cmp(&b.0));
        }

        let mut col_fts: Vec<tidb_parser::types::FieldType>;
        let mut rows: Vec<Vec<tidb_types::datum::Datum>> = Vec::with_capacity(matched.len());
        match execs[0].get_tp() {
            tipb::ExecType::TypeTableScan => {
                let scan = execs[0].get_tbl_scan();
                let cols = scan.get_columns();
                col_fts = cols.iter().map(tipb_col_to_field_type).collect();
                let pk_col_ids: Vec<i64> = cols
                    .iter()
                    .filter(|c| c.get_pk_handle())
                    .map(|c| c.get_column_id())
                    .collect();
                let decoder_cols: Vec<tidb_tablecodec::rowcodec::decoder::ColInfo> = cols
                    .iter()
                    .zip(col_fts.iter())
                    .map(|(c, ft)| tidb_tablecodec::rowcodec::decoder::ColInfo {
                        id: c.get_column_id(),
                        ft: Arc::new(ft.clone()),
                        ..Default::default()
                    })
                    .collect();
                let has_pk_col = !pk_col_ids.is_empty();
                let decoder = tidb_tablecodec::rowcodec::decoder::new_chunk_decoder(
                    decoder_cols,
                    pk_col_ids,
                    None,
                    None,
                );
                let mut tmp_chk = tidb_chunk::chunk::new_chunk_with_capacity(&col_fts, 1);
                for (k, v) in &matched {
                    let handle =
                        tidb_tablecodec::decode_row_key(&tidb_kv::key::Key(k.clone())).unwrap();
                    tmp_chk.reset();
                    let pass_handle = has_pk_col.then_some(&handle);
                    decoder
                        .decode_to_chunk(v, 0, pass_handle, &mut tmp_chk)
                        .unwrap();
                    let row = tmp_chk.get_row(0);
                    let datums = col_fts
                        .iter()
                        .enumerate()
                        .map(|(i, ft)| row.get_datum(i, ft))
                        .collect();
                    rows.push(datums);
                }
            }
            tipb::ExecType::TypeIndexScan => {
                let scan = execs[0].get_idx_scan();
                let cols = scan.get_columns();
                col_fts = cols.iter().map(tipb_col_to_field_type).collect();
                for (k, _v) in &matched {
                    // Strip 't'(1) + table_id(8) + "_i"(2) + index_id(8) = 19-byte prefix.
                    let mut rest = &k[19..];
                    let mut datums = Vec::with_capacity(cols.len());
                    for _ in 0..cols.len() {
                        let (next_rest, d, err) = tidb_codec::codec::decode_one(rest);
                        err.unwrap();
                        datums.push(d);
                        rest = next_rest;
                    }
                    rows.push(datums);
                }
            }
            other => panic!("MockClient: unsupported scan executor {other:?}"),
        }

        for exec in &execs[1..] {
            match exec.get_tp() {
                tipb::ExecType::TypeSelection => {
                    let conds = exec.get_selection().get_conditions();
                    rows.retain(|r| {
                        conds.iter().all(|c| {
                            let v = eval_tipb_expr(c, r);
                            !v.is_null() && v.get_int64() != 0
                        })
                    });
                }
                tipb::ExecType::TypeProjection => {
                    let exprs = exec.get_projection().get_exprs();
                    rows = rows
                        .iter()
                        .map(|r| exprs.iter().map(|e| eval_tipb_expr(e, r)).collect())
                        .collect();
                    col_fts = exprs
                        .iter()
                        .map(|e| {
                            if e.has_field_type() {
                                let pft = e.get_field_type();
                                let mut ft =
                                    tidb_types::field_type::new_field_type(pft.get_tp() as u8);
                                ft.set_flag(pft.get_flag() as usize);
                                ft.set_flen(pft.get_flen() as isize);
                                ft.set_decimal(pft.get_decimal() as isize);
                                if matches!(
                                    ft.get_type(),
                                    tidb_base::mysql::TypeString
                                        | tidb_base::mysql::TypeVarchar
                                        | tidb_base::mysql::TypeVarString
                                ) {
                                    ft.set_charset("utf8mb4");
                                    ft.set_collate("utf8mb4_bin");
                                }
                                ft
                            } else if e.get_tp() == tipb::ExprType::ColumnRef {
                                let (_, idx) = tidb_codec::number::decode_int(e.get_val()).unwrap();
                                col_fts[idx as usize].clone()
                            } else {
                                tidb_types::field_type::new_field_type(
                                    tidb_base::mysql::TypeLonglong,
                                )
                            }
                        })
                        .collect();
                }
                tipb::ExecType::TypeLimit => {
                    rows.truncate(exec.get_limit().get_limit() as usize);
                }
                tipb::ExecType::TypeTopN => {
                    let topn = exec.get_top_n();
                    let order_by = topn.get_order_by();
                    rows.sort_by(|a, b| {
                        for item in order_by {
                            let va = eval_tipb_expr(item.get_expr(), a);
                            let vb = eval_tipb_expr(item.get_expr(), b);
                            let ord = match (va.is_null(), vb.is_null()) {
                                (true, true) => std::cmp::Ordering::Equal,
                                (true, false) => std::cmp::Ordering::Less,
                                (false, true) => std::cmp::Ordering::Greater,
                                (false, false) => {
                                    if va.kind() == tidb_types::datum::KindInt64 {
                                        va.get_int64().cmp(&vb.get_int64())
                                    } else {
                                        va.get_bytes().cmp(vb.get_bytes())
                                    }
                                }
                            };
                            let ord = if item.get_desc() { ord.reverse() } else { ord };
                            if ord != std::cmp::Ordering::Equal {
                                return ord;
                            }
                        }
                        std::cmp::Ordering::Equal
                    });
                    rows.truncate(topn.get_limit() as usize);
                }
                tipb::ExecType::TypeAggregation | tipb::ExecType::TypeStreamAgg => {
                    let agg = exec.get_aggregation();
                    let agg_funcs = agg.get_agg_func();
                    let group_by = agg.get_group_by();
                    let tipb_expr_ft = |e: &tipb::Expr,
                                        in_fts: &[tidb_parser::types::FieldType]|
                     -> tidb_parser::types::FieldType {
                        if e.has_field_type() {
                            let pft = e.get_field_type();
                            let mut ft = tidb_types::field_type::new_field_type(pft.get_tp() as u8);
                            ft.set_flag(pft.get_flag() as usize);
                            ft.set_flen(pft.get_flen() as isize);
                            ft.set_decimal(pft.get_decimal() as isize);
                            if matches!(
                                ft.get_type(),
                                tidb_base::mysql::TypeString
                                    | tidb_base::mysql::TypeVarchar
                                    | tidb_base::mysql::TypeVarString
                            ) {
                                ft.set_charset("utf8mb4");
                                ft.set_collate("utf8mb4_bin");
                            }
                            ft
                        } else if e.get_tp() == tipb::ExprType::ColumnRef {
                            let (_, idx) = tidb_codec::number::decode_int(e.get_val()).unwrap();
                            in_fts[idx as usize].clone()
                        } else {
                            tidb_types::field_type::new_field_type(tidb_base::mysql::TypeLonglong)
                        }
                    };
                    let mut next_fts = Vec::with_capacity(agg_funcs.len() + group_by.len());
                    for af in agg_funcs {
                        next_fts.push(tipb_expr_ft(af, &col_fts));
                    }
                    for gb in group_by {
                        next_fts.push(tipb_expr_ft(gb, &col_fts));
                    }
                    // Partition input rows into groups while preserving first-seen order.
                    let mut group_keys: Vec<(Vec<u8>, Vec<tidb_types::datum::Datum>)> = Vec::new();
                    let mut group_rows: Vec<Vec<usize>> = Vec::new();
                    let mut key_to_idx: std::collections::HashMap<Vec<u8>, usize> =
                        std::collections::HashMap::new();
                    if group_by.is_empty() {
                        if !rows.is_empty() {
                            group_keys.push((Vec::new(), Vec::new()));
                            group_rows.push((0..rows.len()).collect());
                        }
                    } else {
                        for (row_idx, r) in rows.iter().enumerate() {
                            let gb_vals: Vec<tidb_types::datum::Datum> =
                                group_by.iter().map(|g| eval_tipb_expr(g, r)).collect();
                            let mut enc_key = Vec::new();
                            tidb_codec::codec::encode_value(
                                &tidb_base::gostd::time::utc(),
                                &mut enc_key,
                                &gb_vals,
                            )
                            .unwrap();
                            if let Some(&gi) = key_to_idx.get(&enc_key) {
                                group_rows[gi].push(row_idx);
                            } else {
                                let gi = group_rows.len();
                                key_to_idx.insert(enc_key.clone(), gi);
                                group_keys.push((enc_key, gb_vals));
                                group_rows.push(vec![row_idx]);
                            }
                        }
                    }
                    let mut out_rows: Vec<Vec<tidb_types::datum::Datum>> =
                        Vec::with_capacity(group_rows.len());
                    for (gi, idxs) in group_rows.iter().enumerate() {
                        let mut out_row = Vec::with_capacity(agg_funcs.len() + group_by.len());
                        for (afi, af) in agg_funcs.iter().enumerate() {
                            let children = af.get_children();
                            let out_ft = &next_fts[afi];
                            let d = match af.get_tp() {
                                tipb::ExprType::Count => {
                                    let mut cnt: i64 = 0;
                                    for &ri in idxs {
                                        let all_non_null = children
                                            .iter()
                                            .all(|c| !eval_tipb_expr(c, &rows[ri]).is_null());
                                        if all_non_null {
                                            cnt += 1;
                                        }
                                    }
                                    tidb_types::datum::new_int_datum(cnt)
                                }
                                tipb::ExprType::Sum => {
                                    if out_ft.get_type() == tidb_base::mysql::TypeNewDecimal {
                                        let mut acc = tidb_types::MyDecimal::default();
                                        let mut any = false;
                                        for &ri in idxs {
                                            let v = eval_tipb_expr(&children[0], &rows[ri]);
                                            if v.is_null() {
                                                continue;
                                            }
                                            any = true;
                                            let elem = if v.kind()
                                                == tidb_types::datum::KindMysqlDecimal
                                            {
                                                *v.get_mysql_decimal()
                                            } else {
                                                let mut dec = tidb_types::MyDecimal::default();
                                                dec.from_int(v.get_int64());
                                                dec
                                            };
                                            let mut sum = tidb_types::MyDecimal::default();
                                            tidb_types::mydecimal::decimal_add(
                                                &acc, &elem, &mut sum,
                                            )
                                            .unwrap();
                                            acc = sum;
                                        }
                                        if any {
                                            let mut d = tidb_types::datum::Datum::default();
                                            d.set_mysql_decimal(acc);
                                            d
                                        } else {
                                            tidb_types::datum::Datum::default()
                                        }
                                    } else {
                                        let mut acc = 0.0f64;
                                        let mut any = false;
                                        for &ri in idxs {
                                            let v = eval_tipb_expr(&children[0], &rows[ri]);
                                            if v.is_null() {
                                                continue;
                                            }
                                            any = true;
                                            acc += if v.kind() == tidb_types::datum::KindFloat64 {
                                                v.get_float64()
                                            } else {
                                                v.get_int64() as f64
                                            };
                                        }
                                        if any {
                                            let mut d = tidb_types::datum::Datum::default();
                                            d.set_float64(acc);
                                            d
                                        } else {
                                            tidb_types::datum::Datum::default()
                                        }
                                    }
                                }
                                tipb::ExprType::Min | tipb::ExprType::Max => {
                                    let is_max = af.get_tp() == tipb::ExprType::Max;
                                    let mut best: Option<tidb_types::datum::Datum> = None;
                                    for &ri in idxs {
                                        let v = eval_tipb_expr(&children[0], &rows[ri]);
                                        if v.is_null() {
                                            continue;
                                        }
                                        best = match best {
                                            None => Some(v),
                                            Some(cur) => {
                                                let ord =
                                                    if cur.kind() == tidb_types::datum::KindInt64 {
                                                        v.get_int64().cmp(&cur.get_int64())
                                                    } else {
                                                        v.get_bytes().cmp(cur.get_bytes())
                                                    };
                                                if (is_max && ord.is_gt())
                                                    || (!is_max && ord.is_lt())
                                                {
                                                    Some(v)
                                                } else {
                                                    Some(cur)
                                                }
                                            }
                                        };
                                    }
                                    best.unwrap_or_default()
                                }
                                tipb::ExprType::First => {
                                    eval_tipb_expr(&children[0], &rows[idxs[0]])
                                }
                                other => {
                                    panic!("MockClient: unsupported partial agg expr {other:?}")
                                }
                            };
                            out_row.push(d);
                        }
                        out_row.extend(group_keys[gi].1.iter().cloned());
                        out_rows.push(out_row);
                    }
                    rows = out_rows;
                    col_fts = next_fts;
                }
                other => panic!("MockClient: unsupported pushed-down executor {other:?}"),
            }
        }

        if let Some((code, msg)) = COP_EVAL_ERROR.with_borrow_mut(Option::take) {
            let mut resp = tipb::SelectResponse::default();
            resp.mut_error().set_code(code);
            resp.mut_error().set_msg(msg);
            let bytes = resp.write_to_bytes().unwrap();
            return Box::new(MockCopResponse { data: Some(bytes) });
        }

        let out_offsets: Vec<usize> = dag
            .get_output_offsets()
            .iter()
            .map(|&o| o as usize)
            .collect();
        let out_fts: Vec<tidb_parser::types::FieldType> =
            out_offsets.iter().map(|&o| col_fts[o].clone()).collect();
        let mut resp = tipb::SelectResponse::default();
        resp.set_encode_type(dag.get_encode_type());
        if !rows.is_empty() {
            let mut pb_chunk = tipb::Chunk::default();
            if dag.get_encode_type() == tipb::EncodeType::TypeChunk {
                let mut chk = tidb_chunk::chunk::new_chunk_with_capacity(&out_fts, rows.len());
                for r in &rows {
                    for (j, &off) in out_offsets.iter().enumerate() {
                        chk.append_datum(j, &r[off]);
                    }
                }
                let codec = tidb_chunk::codec::new_codec(out_fts);
                pb_chunk.set_rows_data(codec.encode(&chk));
            } else {
                let mut buf = Vec::new();
                for r in &rows {
                    for &off in &out_offsets {
                        tidb_codec::codec::encode_value(
                            &tidb_base::gostd::time::utc(),
                            &mut buf,
                            &[r[off].clone()],
                        )
                        .unwrap();
                    }
                }
                pb_chunk.set_rows_data(buf);
            }
            resp.mut_chunks().push(pb_chunk);
        }
        let bytes = resp.write_to_bytes().unwrap();
        Box::new(MockCopResponse { data: Some(bytes) })
    }
    fn is_request_type_supported(&self, _: i64, _: i64) -> bool {
        true
    }
}

// ---------------------------------------------------------------- sessionexpr (spec §8)

/// Go `TestSessionEvalContextBasic`, on a view built after the variables are set (the
/// scalar variables are a snapshot, spec §8.1): the fields, and the warnings, which go to the
/// statement context and back.
#[test]
fn session_eval_context_basic() {
    use tidb_base::contextutil::{WarnAppender, WarnHandler, WarnLevelWarning};
    use tidb_sessionctx::exprctx::EvalContext as _;
    let store = MockStore::new(10);
    let mut s = session(&store);
    s.vars_mut().sql_mode =
        (tidb_base::mysql::ModeStrictTransTables | tidb_base::mysql::ModeNoZeroDate).0;
    s.vars_mut().current_db = "db1".to_owned();
    s.vars_mut().max_allowed_packet = 123456;
    let ctx = s.core.sctx.expr_ctx();
    let imp = ctx.eval();
    assert_eq!(imp.sql_mode().0, s.vars().sql_mode);
    assert_eq!(imp.current_db(), "db1");
    assert_eq!(imp.get_max_allowed_packet(), 123456);
    assert_eq!(
        imp.location().string(),
        s.vars().stmt_ctx().time_zone().string()
    );
    assert_eq!(imp.get_default_week_format_mode(), "0");
    s.vars_mut()
        .set_system_var("default_week_format", "5")
        .unwrap();
    assert_eq!(
        s.core.sctx.expr_ctx().eval().get_default_week_format_mode(),
        "5"
    );
    assert!(Arc::ptr_eq(
        &(imp.get_user_vars_reader()),
        &(Arc::clone(&s.vars().state.user_vars)
            as tidb_sessionctx::variable::uservars::UserVarsReaderRef)
    ));

    // handle warnings: the statement context's handler, both ways.
    assert_eq!(imp.warning_count(), 0);
    imp.append_warning(Error::plain("err1"));
    assert_eq!(imp.warning_count(), 1);
    s.vars().stmt_ctx().append_warning(Error::plain("err2"));
    assert_eq!(imp.warning_count(), 2);
    assert_eq!(s.vars().stmt_ctx().warning_count(), 2);
    let warnings = imp.copy_warnings(Vec::new());
    assert_eq!(warnings.len(), 2);
    assert!(warnings.iter().all(|w| w.level == WarnLevelWarning));
    let warnings = imp.truncate_warnings(1);
    assert_eq!(warnings.len(), 1);
    assert_eq!(warnings[0].err.to_string(), "err2");
    assert_eq!(imp.warning_count(), 1);
}

#[test]
fn session_get_dist_sql_ctx_caches_and_resets_on_retry() {
    let store = MockStore::new(10);
    let mut s = session(&store);
    s.vars_mut().enable_chunk_rpc = true;
    s.vars_mut().set_dist_sql_scan_concurrency(7);
    s.vars_mut().stmt_ctx_mut().task_id = 42;

    let dctx1 = s.core.get_dist_sql_ctx();
    let dctx2 = s.core.get_dist_sql_ctx();
    assert!(Arc::ptr_eq(&dctx1, &dctx2));
    assert_eq!(dctx1.dist_sql_concurrency, 7);
    assert_eq!(dctx1.task_id, 42);
    assert!(dctx1.enable_chunk_rpc);
    assert!(dctx1.runaway_checker.is_none());
    assert!(dctx1.resource_group_tagger.is_some());
    assert!(Arc::ptr_eq(
        dctx1.kv_vars.killed.as_ref().unwrap(),
        &s.core.sctx.killer.signal_handle()
    ));

    dctx1.append_warning(Error::plain("distsql warn"));
    assert_eq!(s.vars().stmt_ctx().warning_count(), 1);

    // Drop shared Arcs so reset_for_retry can mutate StmtCtx, then verify cache invalidates.
    let old_task_id = dctx1.task_id;
    drop(dctx1);
    drop(dctx2);
    s.vars_mut().stmt_ctx_mut().reset_for_retry();
    let dctx3 = s.core.get_dist_sql_ctx();
    assert_ne!(dctx3.task_id, old_task_id);
}

/// The session's stale-read context (D05.4 stale read SR1): `CalculateAsOfTsExpr` evaluates
/// the `AS OF` expression with the planner over the session's expression context, in the
/// session's time zone, at millisecond precision; NULL is 8135; `GetExprCtx` reads the
/// statement time (`timestamp` variable here).
#[test]
fn session_stale_read_ctx_evaluates_as_of() {
    use tidb_sessiontxn::sctx::StaleReadCtx as _;
    use tidb_sessiontxn::staleread::calculate_as_of_ts_expr;
    let store = MockStore::new(10);
    let mut s = session(&store);
    s.vars_mut().set_system_var("time_zone", "+00:00").unwrap();
    let expr_of = |sql: &str| {
        let ast::Stmt::Select(mut sel) = parse(sql) else {
            unreachable!()
        };
        sel.fields.fields.remove(0).expr.unwrap()
    };
    let e = expr_of("SELECT date_add('2021-04-27 12:00:00', interval 123456 microsecond)");
    let ts = calculate_as_of_ts_expr(&mut s.core.sctx, &e).unwrap();
    // oracle.GoTimeToTS(2021-04-27 12:00:00.123 UTC)
    assert_eq!(ts, 1_619_524_800_123u64 << 18);

    s.vars_mut().set_system_var("time_zone", "+08:00").unwrap();
    let ts = calculate_as_of_ts_expr(&mut s.core.sctx, &e).unwrap();
    assert_eq!(ts, (1_619_524_800_123u64 - 8 * 3_600_000) << 18);

    let err = calculate_as_of_ts_expr(&mut s.core.sctx, &expr_of("SELECT NULL")).unwrap_err();
    assert_eq!(
        err.to_string(),
        "[planner:8135]invalid as of timestamp: as of timestamp cannot be NULL"
    );

    s.vars_mut().stmt_ctx_mut().reset();
    s.vars_mut()
        .set_system_var("timestamp", "7654321.875")
        .unwrap();
    let now = tidb_expression::builtin_time_clock::get_stmt_timestamp_tz(
        &*s.core.sctx.get_expr_ctx().get_eval_ctx(),
    )
    .unwrap();
    assert_eq!((now.unix(), now.nanosecond()), (7_654_321, 875_000_000));
}

/// Go `TestSessionEvalContextCurrentTime`: the stale read TSO (evaluated once), else the
/// `timestamp` variable, else the current time.
#[test]
fn session_eval_context_current_time() {
    use tidb_sessionctx::exprctx::EvalContext as _;
    let store = MockStore::new(10);
    let mut s = session(&store);
    let calls = Arc::new(AtomicUsize::new(0));
    let c = Arc::clone(&calls);
    s.vars()
        .stmt_ctx()
        .set_stale_tso_provider_if_not_exist(Box::new(move || {
            c.fetch_add(1, SeqCst);
            // oracle.GoTimeToTS(time.UnixMilli(123456789))
            Ok(123_456_789u64 << 18)
        }));
    let imp = s.core.sctx.expr_ctx();
    for _ in 0..2 {
        let tm = imp.eval().current_time().unwrap();
        assert_eq!((tm.unix(), tm.nanosecond()), (123_456, 789_000_000));
    }
    assert_eq!(calls.load(SeqCst), 1);

    // The "timestamp" variable when it is set.
    s.vars_mut().stmt_ctx_mut().reset();
    s.vars_mut()
        .set_system_var("timestamp", "7654321.875")
        .unwrap();
    let tm = s.core.sctx.expr_ctx().eval().current_time().unwrap();
    assert_eq!((tm.unix(), tm.nanosecond()), (7_654_321, 875_000_000));

    // The current time otherwise.
    s.vars_mut().set_system_var("timestamp", "0").unwrap();
    let tm = s.core.sctx.expr_ctx().eval().current_time().unwrap();
    let now = tidb_base::gostd::time::now().unix();
    assert!((tm.unix() - now).abs() <= 5, "{} {now}", tm.unix());
}

/// Go `TestSessionEvalContextPrivilegeCheck` (no privilege manager: every check passes) and
/// `TestSessionEvalContextOptProps`: all nine properties exist, the five the session cannot
/// back answer a boundary error (spec §8.3).
#[test]
fn session_eval_context_privileges_and_optional_props() {
    use tidb_sessionctx::exprctx::{
        EvalContext as _, OptPropAdvisoryLock, OptPropCurrentUser, OptPropDDLOwnerInfo,
        OptPropInfoSchema, OptPropKVStore, OptPropPrivilegeChecker, OptPropSQLExecutor,
        OptPropSequenceOperator, OptPropSessionVars,
    };
    use tidb_sessionctx::expropt::{
        AdvisoryLockPropReader, CurrentUserPropReader, DDLOwnerPropReader, InfoSchemaPropReader,
        PrivilegeChecker, PrivilegeCheckerPropReader, SQLExecutorPropReader,
        SequenceOperatorPropReader, SessionVarsPropReader,
    };
    let store = MockStore::new(10);
    let s = sbtest_session(&store);
    let ctx = s.core.sctx.expr_ctx();
    let imp = ctx.eval();
    assert!(imp.request_verification("test", "tbl1", "col1", tidb_base::mysql::SuperPriv));
    assert!(imp.request_dynamic_verification("RESTRICTED_TABLES_ADMIN", true));

    // Every property exists (Go code branches on that), as in Go.
    let set = imp.get_optional_prop_set();
    assert!(set.is_full());
    for key in [
        OptPropInfoSchema,
        OptPropKVStore,
        OptPropSQLExecutor,
        OptPropSequenceOperator,
        OptPropDDLOwnerInfo,
        OptPropPrivilegeChecker,
        OptPropCurrentUser,
        OptPropSessionVars,
        OptPropAdvisoryLock,
    ] {
        assert!(set.contains(key), "{key}");
        assert_eq!(
            imp.get_optional_prop_provider(key).unwrap().desc().key(),
            key
        );
    }
    let dyn_ctx: &dyn tidb_sessionctx::exprctx::EvalContext = &**imp;
    // CurrentUserPropReader is backed by SessionVars.user / active_roles (D08.9 MISC5a).
    assert_eq!(CurrentUserPropReader.current_user(dyn_ctx).unwrap(), None);
    assert!(
        CurrentUserPropReader
            .active_roles(dyn_ctx)
            .unwrap()
            .is_empty()
    );
    // Advisory locks: `RELEASE_LOCK` / `RELEASE_ALL_LOCKS` return `false` / `0` (session never
    // holds a lock); `GET_LOCK` / `IS_FREE_LOCK` / `IS_USED_LOCK` write to `mysql.advisory_locks`
    // and stay permanently blocked (X).
    let lock_ctx = AdvisoryLockPropReader.advisory_lock_ctx(dyn_ctx).unwrap();
    assert!(!lock_ctx.release_advisory_lock("k"));
    assert_eq!(lock_ctx.release_all_advisory_locks(), 0);
    assert_eq!(
        blocked(&lock_ctx.get_advisory_lock("k", 0).unwrap_err()),
        Some("X")
    );
    assert_eq!(
        blocked(&lock_ctx.is_used_advisory_lock("k").unwrap_err()),
        Some("X")
    );
    use tidb_sessionctx::exprctx::UserVarsReader as _;
    let sv = SessionVarsPropReader.get_session_vars(dyn_ctx).unwrap();
    sv.set_string_user_var("Foo", b"bar", "");
    assert_eq!(
        s.core
            .sctx
            .vars
            .state
            .user_vars
            .get_user_var_val("foo")
            .unwrap()
            .get_string(),
        b"bar"
    );
    assert_eq!(
        InfoSchemaPropReader
            .get_session_info_schema(dyn_ctx)
            .unwrap()
            .unwrap()
            .schema_meta_version(),
        1
    );
    assert!(!DDLOwnerPropReader.is_ddl_owner(dyn_ctx).unwrap());
    let checker = PrivilegeCheckerPropReader
        .get_privilege_checker(dyn_ctx)
        .unwrap();
    assert!(checker.request_verification("db", "t", "c", tidb_base::mysql::CreatePriv));
    let sql_exec = SQLExecutorPropReader
        .get_sql_executor(dyn_ctx)
        .expect("SQLExecutorPropReader returns non-blocking PrefetchedOnlySqlExecutor");
    // Outside compile-time folding or an operator's ArmedSqlDigestEvalContext, calling the base
    // synchronous executor fails loudly rather than silently returning empty results.
    let unarmed_err = sql_exec.exec_restricted_sql("", &[]).unwrap_err();
    assert!(
        unarmed_err.to_string().contains("async prefetch"),
        "expected unarmed async-prefetch error, got {unarmed_err:?}"
    );
    let e = SequenceOperatorPropReader
        .get_sequence_operator(dyn_ctx, "test", "seq")
        .err()
        .unwrap();
    assert!(
        tidb_infoschema::error::ErrTableNotExists.equal(&e),
        "expected ErrTableNotExists for missing sequence, got {e:?}"
    );
}

#[test]
fn session_eval_context_tracks_user_roles_privilege_manager_and_cache_invalidation() {
    use tidb_base::mysql::{PrivilegeType, ProcessPriv, SuperPriv};
    use tidb_parser::auth::{RoleIdentity, UserIdentity};
    use tidb_privilege::PrivilegeManager;
    use tidb_sessionctx::expropt::{
        CurrentUserPropReader, PrivilegeChecker, PrivilegeCheckerPropReader, SessionVarsPropReader,
    };

    struct DenyProcessPriv;
    impl PrivilegeManager for DenyProcessPriv {
        fn request_verification(
            &self,
            active_roles: &[RoleIdentity],
            _db: &str,
            _table: &str,
            _column: &str,
            priv_: PrivilegeType,
        ) -> bool {
            if priv_ == ProcessPriv {
                return active_roles.iter().any(|r| r.username == "proc_role");
            }
            true
        }
        fn request_verification_with_user(
            &self,
            _db: &str,
            _table: &str,
            _column: &str,
            _priv: PrivilegeType,
            _user: Option<&UserIdentity>,
        ) -> bool {
            true
        }
        fn request_dynamic_verification(
            &self,
            active_roles: &[RoleIdentity],
            priv_name: &str,
            _grantable: bool,
        ) -> bool {
            if priv_name == "ROLE_DYN" {
                return active_roles.iter().any(|r| r.username == "proc_role");
            }
            priv_name != "DENIED_DYN"
        }
        fn request_dynamic_verification_with_user(
            &self,
            _priv_name: &str,
            _grantable: bool,
            _user: Option<&UserIdentity>,
        ) -> bool {
            true
        }
        fn db_is_visible(&self, _active_roles: &[RoleIdentity], _db: &str) -> bool {
            true
        }
    }

    let store = MockStore::new(10);
    let mut s = sbtest_session(&store);
    let c0 = s.core.sctx.expr_ctx();

    // Updating user / roles / last_found_rows / resource_group / max_execution_time invalidates cached ExprContext.
    s.vars_mut().user = Some(UserIdentity {
        username: "alice".to_owned(),
        hostname: "127.0.0.1".to_owned(),
        auth_username: "alice".to_owned(),
        auth_hostname: "%".to_owned(),
        ..Default::default()
    });
    let c1 = s.core.sctx.expr_ctx();
    assert!(!Arc::ptr_eq(&c0, &c1));
    let d1: &dyn tidb_sessionctx::exprctx::EvalContext = &**c1.eval();
    assert_eq!(
        CurrentUserPropReader
            .current_user(d1)
            .unwrap()
            .unwrap()
            .login_string(),
        "alice@127.0.0.1"
    );

    s.vars_mut().last_found_rows = 77;
    s.vars_mut().max_execution_time = 1500;
    s.vars_mut().stmt_ctx_mut().resource_group_name = "rg_a".to_owned();
    let c2 = s.core.sctx.expr_ctx();
    assert!(!Arc::ptr_eq(&c1, &c2));
    let d2: &dyn tidb_sessionctx::exprctx::EvalContext = &**c2.eval();
    let sv2 = SessionVarsPropReader.get_session_vars(d2).unwrap();
    assert_eq!(sv2.last_found_rows(), 77);
    assert_eq!(sv2.max_execution_time(), 1500);
    assert_eq!(sv2.hint_resource_group_name(), "rg_a");

    // Binding a PrivilegeManager invalidates cache and enforces ProcessPriv / dynamic checks.
    s.set_privilege_manager(Some(Arc::new(DenyProcessPriv)));
    let c3 = s.core.sctx.expr_ctx();
    assert!(!Arc::ptr_eq(&c2, &c3));
    let d3: &dyn tidb_sessionctx::exprctx::EvalContext = &**c3.eval();
    let pc3 = PrivilegeCheckerPropReader
        .get_privilege_checker(d3)
        .unwrap();
    assert!(!pc3.request_verification("", "", "", ProcessPriv));
    assert!(pc3.request_verification("", "", "", SuperPriv));
    assert!(!pc3.request_dynamic_verification("DENIED_DYN", false));
    assert!(!pc3.request_dynamic_verification("ROLE_DYN", false));
    assert!(!c3.eval().request_verification("", "", "", ProcessPriv));
    assert!(!c3.eval().request_dynamic_verification("ROLE_DYN", false));

    // Activating the role invalidates cache and allows ProcessPriv and ROLE_DYN.
    s.vars_mut().active_roles = vec![RoleIdentity {
        username: "proc_role".to_owned(),
        hostname: "%".to_owned(),
    }];
    let c4 = s.core.sctx.expr_ctx();
    assert!(!Arc::ptr_eq(&c3, &c4));
    let d4: &dyn tidb_sessionctx::exprctx::EvalContext = &**c4.eval();
    let pc4 = PrivilegeCheckerPropReader
        .get_privilege_checker(d4)
        .unwrap();
    assert!(pc4.request_verification("", "", "", ProcessPriv));
    assert!(pc4.request_dynamic_verification("ROLE_DYN", false));
    assert!(c4.eval().request_dynamic_verification("ROLE_DYN", false));
    assert_eq!(
        CurrentUserPropReader.active_roles(d4).unwrap()[0].to_string(),
        "`proc_role`@`%`"
    );
}

#[test]
fn session_eval_context_sequence_operator_and_lastval() {
    use tidb_expression::ast_funcs as ast;
    use tidb_expression::constant::Constant;
    use tidb_expression::expression::{EvalState, Expr};
    use tidb_expression::scalar_function::new_function;
    use tidb_model::{DBInfo, SequenceInfo, StatePublic, TableInfo};
    use tidb_parser::model::CIStr;
    use tidb_sessionctx::expropt::SequenceOperatorPropReader;
    use tidb_types::datum::new_string_datum;
    use tidb_types::field_type::new_field_type;

    let store = MockStore::new(10);
    let regular_tbl = TableInfo {
        id: 201,
        name: CIStr::new("t1"),
        dbid: 1,
        state: StatePublic,
        ..Default::default()
    };
    let seq_tbl = TableInfo {
        id: 202,
        name: CIStr::new("s1"),
        dbid: 1,
        sequence: Some(Box::new(SequenceInfo {
            start: 1,
            increment: 1,
            max_value: i64::MAX,
            min_value: 1,
            cache: true,
            cache_value: 1000,
            ..Default::default()
        })),
        state: StatePublic,
        ..Default::default()
    };
    let mut db = DBInfo {
        id: 1,
        name: CIStr::new("test"),
        state: StatePublic,
        ..Default::default()
    };
    db.deprecated.tables = Some(vec![Arc::new(regular_tbl), Arc::new(seq_tbl)]);
    let data = tidb_infoschema::new_data();
    let mut b = tidb_infoschema::builder::new_builder(None, None, data);
    block_on(b.init_with_db_infos(vec![db], vec![], vec![], 1)).unwrap();
    let is = Arc::new(block_on(b.build(0)));

    let mut s = session(&store);
    s.set_domain_info_schema(is);
    s.vars_mut().current_db = "test".to_owned();
    let ctx = s.core.sctx.expr_ctx();
    let ev: &dyn tidb_sessionctx::exprctx::EvalContext = &**ctx.eval();

    // Missing sequence -> 1146 ErrTableNotExists.
    let err_missing = SequenceOperatorPropReader
        .get_sequence_operator(ev, "test", "missing_seq")
        .err()
        .unwrap();
    assert!(tidb_infoschema::error::ErrTableNotExists.equal(&err_missing));

    // Regular table -> 1347 ErrWrongObject.
    let err_wrong = SequenceOperatorPropReader
        .get_sequence_operator(ev, "test", "t1")
        .err()
        .unwrap();
    assert!(tidb_infoschema::error::ErrWrongObject.equal(&err_wrong));

    // Real sequence -> get_sequence_id succeeds; NEXTVAL/SETVAL return blocked("X").
    let op = SequenceOperatorPropReader
        .get_sequence_operator(ev, "test", "s1")
        .unwrap();
    assert_eq!(op.get_sequence_id(), 202);
    assert_eq!(blocked(&op.get_sequence_next_val().unwrap_err()), Some("X"));
    assert_eq!(blocked(&op.set_sequence_val(10).unwrap_err()), Some("X"));

    // LASTVAL('s1') returns NULL before state is populated, and stored value once updated.
    let arg = Arc::new(Expr::Constant(Constant::new(
        new_string_datum(b"s1".to_vec()),
        new_field_type(tidb_base::mysql::TypeVarchar),
    )));
    let lv = new_function(
        &*ctx,
        ast::LastVal,
        new_field_type(tidb_base::mysql::TypeUnspecified),
        vec![arg],
    )
    .unwrap();
    let mut chk = tidb_chunk::chunk::new_chunk_with_capacity(
        &[new_field_type(tidb_base::mysql::TypeLonglong)],
        1,
    );
    chk.append_int64(0, 0);
    let st = EvalState::default();
    assert_eq!(lv.eval_int(ev, &st, chk.get_row(0)).unwrap(), None);

    s.vars().sequence_state.update_state(202, 77);
    assert_eq!(lv.eval_int(ev, &st, chk.get_row(0)).unwrap(), Some(77));
}

/// Go `TestSessionBuildContext`: the build context's variables, and the parts it shares with
/// the session (the random generator, the plan cache tracker, the plan column ids, the
/// parameter values) read and write the session's own.
#[test]
fn session_build_context_shares_the_session_state() {
    use tidb_sessionctx::exprctx::{BuildContext, ParamValues, StaticConvertibleExprContext};
    let store = MockStore::new(10);
    let mut s = session(&store);
    s.vars_mut().default_collation_for_utf8mb4 = "utf8mb4_0900_ai_ci".to_owned();
    s.vars_mut().sysdate_is_now = true;
    s.vars_mut().noop_funcs_mode = 2;
    s.core.sctx.set_connection_id(123);
    let imp = s.core.sctx.expr_ctx();
    assert_eq!(imp.get_charset_info(), s.vars().get_charset_info());
    assert_eq!(
        imp.get_default_collation_for_utf8mb4(),
        "utf8mb4_0900_ai_ci"
    );
    assert!(imp.get_sysdate_is_now());
    assert_eq!(imp.get_noop_funcs_mode(), 2);
    assert_eq!(imp.connection_id(), 123);
    assert!(!imp.is_in_null_reject_check());
    assert!(!imp.is_constant_propagate_check());

    // Rng: the session's generator.
    assert!(Arc::ptr_eq(&imp.rng(), &s.vars().state.rng.share()));

    // PlanCache: the statement's tracker.
    s.vars().stmt_ctx().plan_cache_tracker.enable_plan_cache();
    assert!(imp.is_use_cache());
    imp.set_skip_plan_cache("mockReason");
    assert!(!imp.is_use_cache());
    assert!(!s.vars().stmt_ctx().plan_cache_tracker.use_cache());

    // Alloc column id: the session's counter.
    let prev = s.vars().state.plan_column_id.0.load(SeqCst);
    assert_eq!(imp.alloc_plan_column_id(), prev + 1);
    assert_eq!(imp.alloc_plan_column_id(), prev + 2);
    s.vars().alloc_plan_column_id();
    assert_eq!(imp.alloc_plan_column_id(), prev + 4);
    assert_eq!(imp.get_last_plan_column_id(), prev + 4);

    // The parameter values as they are now (set after the context was built).
    assert!(imp.eval().get_param_value(0).is_err());
    s.vars()
        .state
        .plan_cache_params
        .lock()
        .append(&[tidb_types::datum::new_int_datum(9)]);
    assert_eq!(imp.eval().get_param_value(0).unwrap().get_int64(), 9);

    // IsReadonlyUserVar: the map the preprocessor handed the session; Reset forgets it.
    use tidb_executor::glue::SessionContext;
    s.core
        .set_readonly_user_var_map(std::collections::HashSet::from(["a".to_owned()]));
    assert!(s.core.sctx.expr_ctx().is_readonly_user_var("a"));
    assert!(!s.core.sctx.expr_ctx().is_readonly_user_var("b"));
    s.core.reset_plan_ctx();
    assert!(!s.core.sctx.expr_ctx().is_readonly_user_var("a"));

    // IntoStatic keeps the values.
    let st = imp.into_static();
    assert_eq!(st.connection_id(), 123);
}

/// Restoring a checkpoint writes the saved values back into the cells the session shares
/// with its expression contexts (parameters, plan column ids, `RAND()` generator, user
/// variables): a context built before the statement sees the restored values.
#[test]
fn restore_writes_back_into_the_shared_cells() {
    use tidb_sessionctx::exprctx::{
        BuildContext, EvalContext as _, ParamValues, StaticConvertibleExprContext,
    };
    let store = MockStore::new(10);
    let mut s = session(&store);
    s.vars()
        .state
        .user_vars
        .set_user_var_val("a", tidb_types::datum::new_int_datum(1));
    let holder = s.core.sctx.expr_ctx();
    let rng_before = s.vars().state.rng.lock().clone();
    let col_before = holder.alloc_plan_column_id();
    let cp = s.checkpoint();
    // What a statement changes before it falls back.
    s.vars()
        .state
        .plan_cache_params
        .lock()
        .append(&[tidb_types::datum::new_int_datum(5)]);
    holder.alloc_plan_column_id();
    holder.rng().lock().r#gen();
    s.vars()
        .state
        .user_vars
        .set_user_var_val("a", tidb_types::datum::new_int_datum(2));
    s.restore(cp).unwrap();
    // The holder's cells are still the session's, with the values of the checkpoint.
    assert!(Arc::ptr_eq(&holder.rng(), &s.vars().state.rng.share()));
    assert_eq!(*holder.rng().lock(), rng_before);
    assert!(holder.eval().get_param_value(0).is_err());
    assert_eq!(holder.get_last_plan_column_id(), col_before);
    assert_eq!(s.vars().state.plan_column_id.0.load(SeqCst), col_before);
    let a = holder
        .eval()
        .get_user_vars_reader()
        .get_user_var_val("a")
        .unwrap();
    assert_eq!(a.get_int64(), 1);
}

/// `SessionView::get_global_sys_var` lazily reads live cluster global system variables via
/// the session's `GlobalVarAccessor` instead of falling back to compiled-in defaults or
/// eagerly locking/reading on `expr_ctx()` construction.
#[test]
fn session_view_reads_live_global_sys_var_lazily() {
    use std::sync::atomic::AtomicUsize;
    use tidb_sessionctx::expropt::SessionVarsPropReader;
    use tidb_sessionctx::variable::error::ErrUnknownSystemVar;
    use tidb_sessionctx::variable::expr_vars::ExprSessionVars;

    struct LiveGlobals {
        values: Arc<Mutex<HashMap<String, String>>>,
        reads: Arc<AtomicUsize>,
    }

    impl GlobalVarAccessor for LiveGlobals {
        fn get_global_sys_var(&self, name: &str) -> Result<String, Error> {
            self.reads.fetch_add(1, SeqCst);
            if let Some(v) = self.values.lock().get(&name.to_ascii_lowercase()) {
                return Ok(v.clone());
            }
            tidb_sessionctx::variable::get_sys_var(name)
                .map(|sv| sv.value.clone())
                .ok_or_else(|| {
                    ErrUnknownSystemVar.gen_with_stack_by_args(vec![name.to_owned().into()])
                })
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

    let values = Arc::new(Mutex::new(HashMap::from([(
        "validate_password.enable".to_owned(),
        "ON".to_owned(),
    )])));
    let reads = Arc::new(AtomicUsize::new(0));
    let store = MockStore::new(10);
    let mut s = Session::with_store(
        Dialect::MySQL,
        Box::new(LiveGlobals {
            values: Arc::clone(&values),
            reads: Arc::clone(&reads),
        }),
        Arc::clone(&store) as Arc<dyn Storage>,
        Arc::clone(&store) as Arc<dyn Oracle>,
    );
    s.core.sctx.set_connection_id(1);
    reads.store(0, SeqCst);

    // Building the statement's ExprContext must NOT eagerly read global sysvars.
    let ctx = s.core.sctx.expr_ctx();
    assert_eq!(
        reads.load(SeqCst),
        0,
        "SessionView::new must not eagerly read global sysvars on the hot path"
    );

    // Reading through SessionView / OptPropSessionVars must return the live global override,
    // NOT the compiled-in default ("OFF").
    let vars = SessionVarsPropReader
        .get_session_vars(ctx.eval().as_ref())
        .expect("OptPropSessionVars provider");
    assert_eq!(
        vars.get_global_sys_var("validate_password.enable").unwrap(),
        "ON"
    );
    assert_eq!(reads.load(SeqCst), 1);

    // Subsequent live global changes are observed lazily without rebuilding the view.
    values
        .lock()
        .insert("validate_password.policy".to_owned(), "STRONG".to_owned());
    assert_eq!(
        ctx.eval()
            .sctx()
            .get_global_sys_var("validate_password.policy")
            .unwrap(),
        "STRONG"
    );
    assert_eq!(reads.load(SeqCst), 2);

    // Unknown system variable errors propagate directly from GlobalVarAccessor.
    let err = vars
        .get_global_sys_var("nonexistent_global_var_misc3a")
        .unwrap_err();
    assert!(
        ErrUnknownSystemVar.equal(&err),
        "expected ErrUnknownSystemVar, got {err:?}"
    );
}

/// `SessionView::mem_tracker` forwards `StmtCtx.MemTracker` through `OptPropSessionVars`
/// so `UNCOMPRESS()` tracks and enforces the statement's memory quota on the live session path.
#[test]
fn session_view_forwards_mem_tracker_to_uncompress() {
    use tidb_base::mysql::{TypeLonglong, TypeUnspecified, TypeVarString};
    use tidb_chunk::chunk::new_chunk_with_capacity;
    use tidb_expression::Constant;
    use tidb_expression::ast_funcs as ast;
    use tidb_expression::eval::{RpnState, rt};
    use tidb_expression::expression::{EvalState, Expr, eval_expr};
    use tidb_expression::scalar_function::new_function_base;
    use tidb_memory::tracker::new_tracker;
    use tidb_parser::types::ETString;
    use tidb_sessionctx::expropt::SessionVarsPropReader;
    use tidb_types::datum::new_bytes_datum;
    use tidb_types::field_type::new_field_type;

    let store = MockStore::new(10);
    let mut s = Session::with_store(
        Dialect::MySQL,
        Box::new(Defaults),
        Arc::clone(&store) as Arc<dyn Storage>,
        Arc::clone(&store) as Arc<dyn Oracle>,
    );
    let tracker = new_tracker(100, 1024);
    s.core.sctx.vars.stmt_ctx_mut().mem_tracker = Some(Arc::clone(&tracker));

    let ctx = s.core.sctx.expr_ctx();
    let vars = SessionVarsPropReader
        .get_session_vars(ctx.eval().as_ref())
        .expect("OptPropSessionVars provider");
    let got_tracker = vars
        .mem_tracker()
        .expect("SessionView must forward stmt_ctx.mem_tracker");
    assert!(Arc::ptr_eq(&got_tracker, &tracker));

    // Evaluate UNCOMPRESS('hello world') via SessionView and confirm tracker accounting.
    let mysql_hello = [
        0x0b, 0x00, 0x00, 0x00, 0x78, 0x9c, 0xcb, 0x48, 0xcd, 0xc9, 0xc9, 0x57, 0x28, 0xcf, 0x2f,
        0xca, 0x49, 0x01, 0x00, 0x1a, 0x0b, 0x04, 0x5d,
    ];
    let expr = new_function_base(
        &*ctx,
        ast::Uncompress,
        new_field_type(TypeUnspecified),
        vec![Arc::new(Expr::Constant(Constant::new(
            new_bytes_datum(mysql_hello.to_vec()),
            new_field_type(TypeVarString),
        )))],
    )
    .unwrap();
    let st = EvalState::new();
    let mut chk = new_chunk_with_capacity(&[new_field_type(TypeLonglong)], 1);
    chk.append_int64(0, 0);
    let mut rpn = RpnState::default();
    let mut out = rt::empty_column();
    eval_expr(
        ctx.eval().as_ref(),
        &st,
        &mut rpn,
        true,
        &expr,
        ETString,
        &chk,
        &mut out,
    )
    .unwrap();
    assert_eq!(out.get_bytes(0), b"hello world");
    assert_eq!(tracker.bytes_consumed(), 0);
    assert!(tracker.max_consumed() >= 11);
}

#[test]
fn session_expr_ctx_reuses_cached_context_and_invalidates_on_mutations() {
    use tidb_sessionctx::exprctx::{BuildContext, EvalContext as EvalContextTrait};

    let store = MockStore::new(10);
    let mut s = Session::with_store(
        Dialect::MySQL,
        Box::new(Defaults),
        Arc::clone(&store) as Arc<dyn Storage>,
        Arc::clone(&store) as Arc<dyn Oracle>,
    );

    let c1 = s.core.sctx.expr_ctx();
    let c2 = s.core.sctx.expr_ctx();
    assert!(
        Arc::ptr_eq(&c1, &c2),
        "repeated expr_ctx() with unchanged session must reuse cached Arc"
    );

    // Changing current_db invalidates the cache.
    s.core.sctx.vars.current_db = "sbtest".to_owned();
    let c3 = s.core.sctx.expr_ctx();
    assert!(!Arc::ptr_eq(&c2, &c3));
    assert_eq!(c3.eval().current_db(), "sbtest");
    assert!(Arc::ptr_eq(&c3, &s.core.sctx.expr_ctx()));

    // Changing sql_mode invalidates the cache.
    s.core.sctx.vars.sql_mode ^= tidb_base::mysql::ModeStrictTransTables.0;
    let c4 = s.core.sctx.expr_ctx();
    assert!(!Arc::ptr_eq(&c3, &c4));

    // Changing default_week_format / block_encryption_mode / timestamp / charset invalidates.
    s.core
        .sctx
        .vars
        .set_system_var_for_test("default_week_format", "3");
    let c5 = s.core.sctx.expr_ctx();
    assert!(!Arc::ptr_eq(&c4, &c5));
    assert_eq!(c5.eval().get_default_week_format_mode(), "3");

    s.core
        .sctx
        .vars
        .set_system_var_for_test("block_encryption_mode", "aes-256-cbc");
    let c6 = s.core.sctx.expr_ctx();
    assert!(!Arc::ptr_eq(&c5, &c6));
    assert_eq!(c6.get_block_encryption_mode(), "aes-256-cbc");

    s.core
        .sctx
        .vars
        .set_system_var_for_test("timestamp", "1700000000");
    let c7 = s.core.sctx.expr_ctx();
    assert!(!Arc::ptr_eq(&c6, &c7));

    s.core
        .sctx
        .vars
        .set_system_var_for_test("character_set_connection", "latin1");
    let c8 = s.core.sctx.expr_ctx();
    assert!(!Arc::ptr_eq(&c7, &c8));
    assert_eq!(c8.get_charset_info().0, "latin1");

    // A new start_ts (the statement's transaction starts after planning) keeps the context, which
    // then shows the new value, also to whoever took it before.
    let current_ts = |c: &crate::sessionexpr::ExprContext| {
        tidb_sessionctx::variable::expr_vars::ExprSessionVars::get_system_var(
            c.sctx(),
            "tidb_current_ts",
        )
    };
    assert_eq!(current_ts(&c8), ("0".to_owned(), true));
    s.core.sctx.vars.state.txn_ctx.start_ts = 42;
    let c9 = s.core.sctx.expr_ctx();
    assert!(Arc::ptr_eq(&c8, &c9));
    assert_eq!(current_ts(&c8), ("42".to_owned(), true));

    // The preprocessor of nearly every statement finds no read-only variable: still the same.
    s.core
        .set_readonly_user_var_map(std::collections::HashSet::new());
    assert!(Arc::ptr_eq(&c9, &s.core.sctx.expr_ctx()));

    // Setting readonly_user_vars bypasses the cache without polluting it.
    let mut ro = std::collections::HashSet::new();
    ro.insert("x".to_owned());
    s.core.set_readonly_user_var_map(ro);
    let c10 = s.core.sctx.expr_ctx();
    assert!(!Arc::ptr_eq(&c9, &c10));
    assert!(c10.is_readonly_user_var("x"));
    s.core.reset_plan_ctx();
    let c11 = s.core.sctx.expr_ctx();
    assert!(Arc::ptr_eq(&c9, &c11));
    assert!(!c11.is_readonly_user_var("x"));
}

// ---------------------------------------------------------------- instance plan cache

/// An InfoSchema (version 1) with `test.uk1 (id BIGINT PRIMARY KEY, k INT NOT NULL, c CHAR,
/// UNIQUE KEY uk(k))`.
fn uk_info_schema() -> Arc<tidb_infoschema::InfoSchemaV2> {
    use tidb_model::{ColumnInfo, DBInfo, IndexColumn, IndexInfo, StatePublic, TableInfo};
    use tidb_parser::model::CIStr;
    use tidb_parser::types::FieldType;
    let col = |id: i64, name: &str, tp: u8, flag: usize| {
        let mut field_type = FieldType::new(tp);
        field_type.add_flag(flag);
        Arc::new(ColumnInfo {
            id,
            name: CIStr::new(name),
            offset: (id - 1) as isize,
            field_type,
            state: StatePublic,
            ..Default::default()
        })
    };
    use tidb_base::mysql::{NotNullFlag, PriKeyFlag, UniqueKeyFlag};
    let t = TableInfo {
        id: 111,
        dbid: 2,
        name: CIStr::new("uk1"),
        columns: Some(vec![
            col(
                1,
                "id",
                tidb_base::mysql::TypeLonglong,
                PriKeyFlag | NotNullFlag,
            ),
            col(
                2,
                "k",
                tidb_base::mysql::TypeLong,
                UniqueKeyFlag | NotNullFlag,
            ),
            col(3, "c", tidb_base::mysql::TypeString, 0),
        ]),
        indices: Some(vec![Arc::new(IndexInfo {
            id: 1,
            name: CIStr::new("uk"),
            table: CIStr::new("uk1"),
            columns: Some(vec![IndexColumn {
                name: CIStr::new("k"),
                offset: 1,
                length: -1,
                ..Default::default()
            }]),
            state: StatePublic,
            unique: true,
            ..Default::default()
        })]),
        pk_is_handle: true,
        state: StatePublic,
        version: 5,
        max_column_id: 3,
        max_index_id: 1,
        ..Default::default()
    };
    let mut db = DBInfo {
        id: 2,
        name: CIStr::new("test"),
        state: StatePublic,
        ..Default::default()
    };
    db.deprecated.tables = Some(vec![Arc::new(t)]);
    let mut b = tidb_infoschema::new_builder(None, None, tidb_infoschema::new_data());
    block_on(b.init_with_db_infos(vec![db], vec![], vec![], 1)).unwrap();
    Arc::new(block_on(b.build(1)))
}

/// A session over `store` and `is` that uses `cache`, with the prepared plan cache on
/// (Go's default; the test sessions do not load the global values).
fn cached_session(
    store: &Arc<MockStore>,
    is: Arc<tidb_infoschema::InfoSchemaV2>,
    cache: &Arc<dyn tidb_sessionctx::context::InstancePlanCache>,
) -> Session {
    tidb_sessionctx::variable::tidb_vars::EnableMDL.store(true, SeqCst);
    let mut s = session(store);
    s.set_domain_info_schema(is);
    s.vars_mut().current_db = "test".to_owned();
    s.vars_mut().enable_prepared_plan_cache = true;
    s.set_instance_plan_cache(Some(Arc::clone(cache)));
    s
}

/// Runs a prepared statement to the end; returns `FoundInPlanCache`.
fn execute_to_end(s: &mut Session, stmt_id: u32, param: tidb_types::datum::Datum) -> bool {
    let mut rs = block_on(s.execute_prepared_stmt(stmt_id, vec![param]))
        .unwrap()
        .expect("a result set");
    let found = s.vars().found_in_plan_cache;
    let mut chk = rs.new_chunk().unwrap();
    block_on(rs.next(s, &mut chk)).unwrap();
    block_on(rs.close(s)).unwrap();
    assert!(s.is_idle(), "{}", s.state_snapshot());
    found
}

/// The structural hashes of every plan in the cache.
fn cached_hashes(cache: &Arc<dyn tidb_sessionctx::context::InstancePlanCache>) -> Vec<u64> {
    let c = cache
        .as_any()
        .downcast_ref::<tidb_planner::core::plan_cache_instance::InstancePlanCacheImpl>()
        .unwrap();
    let mut v: Vec<u64> = c
        .values()
        .iter()
        .map(|v| tidb_planner::core::plan_cache_heap_size::plan_structure_hash(v.plan.as_ref()))
        .collect();
    v.sort_unstable();
    v
}

/// Test-only reader-writer lock for process-wide globals included in `NewPlanCacheKey`
/// (`VarTiDBSuperReadOnly`, `RestrictedReadOnly`, `ExprPushDownBlackListReloadTimeStamp`,
/// `PessimisticAutoCommit`).
///
/// - Tests mutating any of those globals acquire a write guard and restore the original value
///   inside a `Drop` guard while still holding the write lock (so even a panic cannot leak state).
/// - Plan-cache tests hold a read guard automatically via [`new_test_cache`] (so every test in
///   `tests.rs`, `sbtest_results.rs`, `table_sample_results.rs`, and `non_prepared_plan_cache.rs`
///   is protected without modifying every call site).
///
/// Uses a `Mutex + Condvar` reader counter rather than `parking_lot::RwLockReadGuard` so the read
/// guard is `Send + Sync` (embeddable inside `Arc<dyn InstancePlanCache>`) and a thread that
/// already holds one test cache can create a second without deadlocking against a waiting writer.
struct PlanCacheKeyGlobalsLock {
    state: parking_lot::Mutex<PlanCacheKeyGlobalsState>,
    cvar: parking_lot::Condvar,
}

struct PlanCacheKeyGlobalsState {
    readers: usize,
    writer_active: bool,
}

static PLAN_CACHE_KEY_GLOBALS_LOCK: PlanCacheKeyGlobalsLock = PlanCacheKeyGlobalsLock {
    state: parking_lot::Mutex::new(PlanCacheKeyGlobalsState {
        readers: 0,
        writer_active: false,
    }),
    cvar: parking_lot::Condvar::new(),
};

struct PlanCacheKeyGlobalsReadGuard;

impl Drop for PlanCacheKeyGlobalsReadGuard {
    fn drop(&mut self) {
        let mut state = PLAN_CACHE_KEY_GLOBALS_LOCK.state.lock();
        state.readers -= 1;
        if state.readers == 0 {
            PLAN_CACHE_KEY_GLOBALS_LOCK.cvar.notify_all();
        }
    }
}

struct PlanCacheKeyGlobalsWriteGuard;

impl Drop for PlanCacheKeyGlobalsWriteGuard {
    fn drop(&mut self) {
        let mut state = PLAN_CACHE_KEY_GLOBALS_LOCK.state.lock();
        state.writer_active = false;
        PLAN_CACHE_KEY_GLOBALS_LOCK.cvar.notify_all();
    }
}

fn lock_plan_cache_key_globals_read() -> PlanCacheKeyGlobalsReadGuard {
    let mut state = PLAN_CACHE_KEY_GLOBALS_LOCK.state.lock();
    while state.writer_active {
        PLAN_CACHE_KEY_GLOBALS_LOCK.cvar.wait(&mut state);
    }
    state.readers += 1;
    PlanCacheKeyGlobalsReadGuard
}

fn lock_plan_cache_key_globals_write() -> PlanCacheKeyGlobalsWriteGuard {
    let mut state = PLAN_CACHE_KEY_GLOBALS_LOCK.state.lock();
    while state.writer_active || state.readers > 0 {
        PLAN_CACHE_KEY_GLOBALS_LOCK.cvar.wait(&mut state);
    }
    state.writer_active = true;
    PlanCacheKeyGlobalsWriteGuard
}

/// Write-locked RAII guard for temporarily toggling `VarTiDBSuperReadOnly` in tests.
///
/// `Drop::drop` restores `VarTiDBSuperReadOnly` before `_write_lock` is dropped, so no concurrent
/// plan-cache reader can observe the mutated value even when unwinding from a panic.
struct SuperReadOnlyWriteGuard {
    prev: bool,
    _write_lock: PlanCacheKeyGlobalsWriteGuard,
}

impl SuperReadOnlyWriteGuard {
    fn enable() -> Self {
        let write_lock = lock_plan_cache_key_globals_write();
        let prev = tidb_sessionctx::variable::tidb_vars::VarTiDBSuperReadOnly.swap(true, SeqCst);
        Self {
            prev,
            _write_lock: write_lock,
        }
    }
}

impl Drop for SuperReadOnlyWriteGuard {
    fn drop(&mut self) {
        tidb_sessionctx::variable::tidb_vars::VarTiDBSuperReadOnly.store(self.prev, SeqCst);
    }
}

/// Write-locked RAII guard for temporarily toggling `RestrictedReadOnly` in tests.
///
/// `Drop::drop` restores `RestrictedReadOnly` before `_write_lock` is dropped, so no concurrent
/// plan-cache reader or sibling test can observe the mutated value even when unwinding from a panic.
struct RestrictedReadOnlyWriteGuard {
    prev: bool,
    _write_lock: PlanCacheKeyGlobalsWriteGuard,
}

impl RestrictedReadOnlyWriteGuard {
    fn set(val: bool) -> Self {
        let write_lock = lock_plan_cache_key_globals_write();
        let prev = tidb_sessionctx::variable::tidb_vars::RestrictedReadOnly.swap(val, SeqCst);
        Self {
            prev,
            _write_lock: write_lock,
        }
    }

    fn set_value(&mut self, val: bool) {
        tidb_sessionctx::variable::tidb_vars::RestrictedReadOnly.store(val, SeqCst);
    }
}

impl Drop for RestrictedReadOnlyWriteGuard {
    fn drop(&mut self) {
        tidb_sessionctx::variable::tidb_vars::RestrictedReadOnly.store(self.prev, SeqCst);
    }
}

struct GuardedTestCache {
    inner: tidb_planner::core::plan_cache_instance::InstancePlanCacheImpl,
    _globals_read_guard: PlanCacheKeyGlobalsReadGuard,
}

impl tidb_sessionctx::context::InstancePlanCache for GuardedTestCache {
    fn evict(&self) -> (String, usize) {
        self.inner.evict()
    }
    fn size(&self) -> i64 {
        self.inner.size()
    }
    fn mem_usage(&self) -> i64 {
        self.inner.mem_usage()
    }
    fn get_limits(&self) -> (i64, i64) {
        self.inner.get_limits()
    }
    fn set_limits(&self, soft_limit: i64, hard_limit: i64) {
        self.inner.set_limits(soft_limit, hard_limit)
    }
    fn delete_all(&self) -> usize {
        self.inner.delete_all()
    }
    fn as_any(&self) -> &dyn std::any::Any {
        self.inner.as_any()
    }
}

fn new_test_cache() -> Arc<dyn tidb_sessionctx::context::InstancePlanCache> {
    let globals_read_guard = lock_plan_cache_key_globals_read();
    Arc::new(GuardedTestCache {
        inner: tidb_planner::core::plan_cache_instance::new_instance_plan_cache(
            90 << 20,
            100 << 20,
        ),
        _globals_read_guard: globals_read_guard,
    })
}

#[test]
fn plan_cache_key_globals_lock_blocks_writer_during_read_and_restores_on_panic() {
    use std::sync::atomic::AtomicBool;
    use tidb_sessionctx::variable::tidb_vars::VarTiDBSuperReadOnly;

    let cache = new_test_cache();
    let writer_entered = Arc::new(AtomicBool::new(false));
    let writer_entered_bg = Arc::clone(&writer_entered);
    let writer = std::thread::spawn(move || {
        let _guard = SuperReadOnlyWriteGuard::enable();
        writer_entered_bg.store(true, SeqCst);
        assert!(VarTiDBSuperReadOnly.load(SeqCst));
        panic!("intentional panic to verify Drop restoration");
    });

    std::thread::sleep(std::time::Duration::from_millis(25));
    assert!(
        !writer_entered.load(SeqCst),
        "writer must block while a plan-cache test holds new_test_cache()"
    );
    drop(cache);

    assert!(
        writer.join().is_err(),
        "writer thread should propagate its intentional panic"
    );
    assert!(writer_entered.load(SeqCst));
    // Re-acquiring read lock verifies the write lock was released and VarTiDBSuperReadOnly was
    // restored to false before the write lock dropped.
    let _read = lock_plan_cache_key_globals_read();
    assert!(
        !VarTiDBSuperReadOnly.load(SeqCst),
        "SuperReadOnlyWriteGuard must restore VarTiDBSuperReadOnly on panic unwind"
    );
}

/// The instance plan cache (the plan-cache exception A3, first stage) on the sysbench point
/// select: the first EXECUTE optimizes and puts the plan, the next ones hit, also in another
/// session (the cache is per instance); a hit with another parameter copies only the point
/// get (path copying), one with the cached parameter copies nothing; executing the cached
/// plan leaves it unchanged (structural hash).
#[test]
fn instance_plan_cache_point_get_is_shared_by_sessions() {
    let store = MockStore::new(10);
    let cache = new_test_cache();
    let mut a = cached_session(&store, sbtest_info_schema(), &cache);
    let mut b = cached_session(&store, sbtest_info_schema(), &cache);
    let int = tidb_types::datum::new_int_datum;

    let pa = block_on(a.prepare_stmt(SBTEST_POINT)).unwrap();
    assert!(
        !execute_to_end(&mut a, pa.stmt_id, int(1)),
        "the first EXECUTE optimizes"
    );
    assert_eq!(cache.size(), 1);
    assert!(cache.mem_usage() > 0);
    let before = cached_hashes(&cache);

    let copies = tidb_planner::physicalop::clone_node_calls();
    assert!(
        execute_to_end(&mut a, pa.stmt_id, int(1)),
        "same parameter: a hit"
    );
    assert_eq!(tidb_planner::physicalop::clone_node_calls() - copies, 0);
    let copies = tidb_planner::physicalop::clone_node_calls();
    assert!(
        execute_to_end(&mut a, pa.stmt_id, int(2)),
        "another parameter: a hit"
    );
    assert_eq!(
        tidb_planner::physicalop::clone_node_calls() - copies,
        1,
        "the point get only"
    );

    // Another session: its first EXECUTE hits the plan the first session put.
    let pb = block_on(b.prepare_stmt(SBTEST_POINT)).unwrap();
    assert!(execute_to_end(&mut b, pb.stmt_id, int(3)));
    assert_eq!(cache.size(), 1);
    assert_eq!(
        cached_hashes(&cache),
        before,
        "the cached plan is never written"
    );

    // A parameter of another type is another plan of the same key.
    assert!(!execute_to_end(
        &mut b,
        pb.stmt_id,
        tidb_types::datum::new_string_datum("4")
    ));
    assert_eq!(cache.size(), 2);

    // ADMIN FLUSH INSTANCE PLAN_CACHE (A3 decision 8): the next EXECUTE optimizes again.
    assert_eq!(cache.delete_all(), 2);
    assert!(!execute_to_end(&mut a, pa.stmt_id, int(1)));
    assert!(execute_to_end(&mut b, pb.stmt_id, int(1)));

    // tidb_enable_prepared_plan_cache = OFF in a session: no lookup there.
    b.vars_mut().enable_prepared_plan_cache = false;
    assert!(!execute_to_end(&mut b, pb.stmt_id, int(1)));
    a.drop_prepared_stmt(pa.stmt_id).unwrap();
    b.drop_prepared_stmt(pb.stmt_id).unwrap();
}

/// A3 spec §2.3 row 9a: the unique-index point get executor converts the index values into
/// its own vector (`EncodeUniqueIndexValuesForKey`), never into the cached plan's
/// `IndexValues`: after executing a cached plan with a parameter that needs a conversion
/// (a string for an INT column), the cached plan's structural hash is unchanged.
#[test]
fn unique_index_point_get_does_not_write_the_cached_index_values() {
    let store = MockStore::new(10);
    let cache = new_test_cache();
    let mut s = cached_session(&store, uk_info_schema(), &cache);
    let p = block_on(s.prepare_stmt("SELECT c FROM uk1 WHERE k = ?")).unwrap();
    let int = tidb_types::datum::new_int_datum;
    assert!(!execute_to_end(&mut s, p.stmt_id, int(7)));
    assert_eq!(cache.size(), 1, "a unique-index point get is cacheable");
    let before = cached_hashes(&cache);
    assert!(execute_to_end(&mut s, p.stmt_id, int(8)));
    assert!(execute_to_end(&mut s, p.stmt_id, int(7)));
    assert_eq!(cached_hashes(&cache), before);
    // A string parameter: another plan; executing it twice leaves both plans unchanged.
    let str_ = tidb_types::datum::new_string_datum;
    assert!(!execute_to_end(&mut s, p.stmt_id, str_("9")));
    let before = cached_hashes(&cache);
    assert!(execute_to_end(&mut s, p.stmt_id, str_("10")));
    assert_eq!(cached_hashes(&cache), before);
    s.drop_prepared_stmt(p.stmt_id).unwrap();
}

/// A prepared batch point get over a unique secondary index (`k IN (?, ?)` on `uk1`) keeps its
/// cached plan after an EXECUTE with a NULL value (#756, D10.8 §9.5 item 1). Go's
/// `PrunePartitionsAndValues` drops the NULL index values in place (`x IN (NULL)` is NULL,
/// `point_get_plan.go:746-753`). Go v8.5.8 with the instance plan cache on clones the plan
/// before `Put` (`plan_cache.go:320-328`) and on every hit (`plan_cache.go:253-256`;
/// `BatchPointGetPlan.CloneForPlanCache` deep-copies `IndexValues`,
/// `plan_clone_generated.go:301-304`), so the filter writes a copy: `(NULL, 1)` then
/// `(NULL, 2)` hits the cache with no warning. Go's default session-level cache keeps the
/// filtered values in the cached plan and warns `skip plan-cache: plan rebuild failed,
/// rebuild to get an unsafe range, IndexValue length diff` on the next EXECUTE (the rebuild,
/// `plan_cache_rebuild.go:240-260`, which is not ported); tidb-rs ports only the
/// instance-level cache (A3, the plan cache's architecture exception; ledger R14, the
/// instance cache on by default, R48 and R56, the session cache's warnings).
///
/// `(NULL, 1)` then `(1, 2)` misses instead, in Go's session and instance modes alike, and
/// with no warning: a NULL parameter takes the type VAR_STRING (utf8mb4; `ExecBinaryParam`,
/// `InferParamTypeFromUnderlyingValue`, `expression/util.go:2157-2160`,
/// `types/field_type.go:196-203`), an integer LONGLONG, and both caches return a plan only to
/// parameters of compatible types (`checkTypesCompatibility4PC`, `plan_cache_utils.go:661-688`;
/// the instance cache's `getPlanFromList`, `plan_cache_instance.go:89-96`), so the EXECUTE
/// plans again and puts a second plan under the same key.
///
/// The rows are Go's: NULL never matches, the values in the IN list's order.
#[test]
fn prepared_unique_index_batch_point_get_after_a_null_value_still_hits_the_cache() {
    use tidb_planner::base::PhysicalKind;
    use tidb_types::datum::{Datum, new_int_datum as int};
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let _enter = rt.enter();
    let store = MockStore::new(10);
    // `(k, id, c)`: the handle differs from `k`, so the rows are read through the index.
    for (k, h, c) in [(1, 10, "one"), (2, 20, "two")] {
        let mut enc = Vec::new();
        tidb_codec::encode_key(&tidb_base::gostd::time::utc(), &mut enc, &[int(k)]).unwrap();
        let handle = tidb_kv::Handle::Int(tidb_kv::key::IntHandle(h));
        store.rows.lock().insert(
            tidb_tablecodec::encode_index_seek_key(111, 1, &enc).0,
            tidb_tablecodec::encode_handle_in_unique_index_value(&handle, false),
        );
        put_row(&store, 111, h, 3, c);
    }
    let null = Datum::default;
    // One EXECUTE: its parameters, the rows it must return, FoundInPlanCache and the number
    // of plans in the cache after it.
    type Execution = (Vec<Datum>, Vec<&'static str>, bool, i64);
    let sequences: [(&str, Vec<Execution>); 2] = [
        (
            "the same parameter types: a hit",
            vec![
                (vec![null(), int(1)], vec!["one"], false, 1),
                (vec![null(), int(2)], vec!["two"], true, 1),
            ],
        ),
        (
            "other parameter types: a miss",
            vec![
                (vec![null(), int(1)], vec!["one"], false, 1),
                (vec![int(1), int(2)], vec!["one", "two"], false, 2),
            ],
        ),
    ];
    for (name, executions) in sequences {
        let cache = new_test_cache();
        let mut s = cached_session(&store, uk_info_schema(), &cache);
        let p = block_on(s.prepare_stmt("SELECT c FROM uk1 WHERE k IN (?, ?)")).unwrap();
        for (params, want, hit, plans) in executions {
            let what = format!("{name}: {params:?}");
            let mut rs = block_on(s.execute_prepared_stmt(p.stmt_id, params))
                .unwrap_or_else(|e| panic!("{what}: {e}"))
                .expect("a result set");
            let mut rows = Vec::new();
            loop {
                let mut chk = rs.new_chunk().unwrap();
                block_on(rs.next(&mut s, &mut chk)).unwrap();
                if chk.num_rows() == 0 {
                    break;
                }
                for i in 0..chk.num_rows() {
                    rows.push(String::from_utf8_lossy(chk.get_row(i).get_string(0)).into_owned());
                }
            }
            block_on(rs.close(&mut s)).unwrap();
            assert!(s.is_idle(), "{what}: {}", s.state_snapshot());
            assert!(
                s.vars().stmt_ctx().get_plan().is_some_and(|p| p
                    .downcast_ref::<tidb_planner::PhysicalPlanRef>()
                    .is_some_and(|p| p.kind() == PhysicalKind::BatchPointGet)),
                "{what}: the fast plan's batch point get"
            );
            assert_eq!(rows, want, "{what}");
            assert_eq!(
                s.vars().found_in_plan_cache,
                hit,
                "{what}: FoundInPlanCache"
            );
            assert_eq!(
                s.vars().stmt_ctx().warning_count(),
                0,
                "{what}: warning_count"
            );
            assert_eq!(cache.size(), plans, "{what}: plans in the cache");
        }
        s.drop_prepared_stmt(p.stmt_id).unwrap();
    }
}

/// Counts the bytes this thread frees while [`FREED`] is armed (the accuracy test of the
/// plan cache's memory accounting).
struct CountingAlloc;

thread_local! {
    static FREED: std::cell::Cell<Option<u64>> = const { std::cell::Cell::new(None) };
}

// SAFETY: forwards every call to the system allocator unchanged.
#[allow(unsafe_code)]
unsafe impl std::alloc::GlobalAlloc for CountingAlloc {
    unsafe fn alloc(&self, layout: std::alloc::Layout) -> *mut u8 {
        // SAFETY: the caller's contract is the system allocator's.
        unsafe { std::alloc::System.alloc(layout) }
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: std::alloc::Layout) {
        let _ = FREED.try_with(|f| {
            if let Some(n) = f.get() {
                f.set(Some(n + layout.size() as u64));
            }
        });
        // SAFETY: the caller's contract is the system allocator's.
        unsafe { std::alloc::System.dealloc(ptr, layout) }
    }
}

#[global_allocator]
static ALLOC: CountingAlloc = CountingAlloc;

/// A3 spec §3.5, §5.3: the bytes an entry is charged (`PlanCacheValue.MemoryUsage`) are the
/// bytes freed when its last reference goes (the InfoSchema, whose metadata the plan shares
/// and is not charged for, stays alive), within 10% (spec §5.3).
#[test]
fn plan_cache_entry_memory_is_what_its_drop_frees() {
    let store = MockStore::new(10);
    for (is, sql) in [
        (sbtest_info_schema(), SBTEST_POINT),
        (uk_info_schema(), "SELECT c FROM uk1 WHERE k = ?"),
    ] {
        let cache = new_test_cache();
        // The InfoSchema outlives the entry: its metadata (TableInfo, ...) is not the entry's.
        let mut s = cached_session(&store, Arc::clone(&is), &cache);
        let p = block_on(s.prepare_stmt(sql)).unwrap();
        execute_to_end(&mut s, p.stmt_id, tidb_types::datum::new_int_datum(1));
        let values = cache
            .as_any()
            .downcast_ref::<tidb_planner::core::plan_cache_instance::InstancePlanCacheImpl>()
            .unwrap()
            .values();
        assert_eq!(values.len(), 1);
        s.drop_prepared_stmt(p.stmt_id).unwrap();
        s.clean_closed_prepared_stmts();
        drop(s);
        cache.delete_all();
        let v = values.into_iter().next().unwrap();
        assert_eq!(Arc::strong_count(&v), 1, "{sql}");
        assert_eq!(Arc::strong_count(&v.plan), 1, "{sql}");
        assert!(
            v.server_col_cache.inner.get().is_none(),
            "{sql}: session-only execution should leave server_col_cache slot unpopulated"
        );
        let lazy_col_reserved =
            tidb_planner::core::plan_cache_heap_size::server_col_cache_lazy_payload_reserved_bytes(
                &v,
            );
        let charged = (v.memory_usage() - lazy_col_reserved) as f64;
        FREED.with(|f| f.set(Some(0)));
        drop(v);
        let freed = FREED.with(|f| f.replace(None)).unwrap() as f64;
        eprintln!(
            "{sql}: charged {charged} bytes (excl. {lazy_col_reserved} B lazy server_col_cache), freed {freed} bytes"
        );
        assert!(
            (charged - freed).abs() <= 0.10 * freed,
            "{sql}: charged {charged}, freed {freed}"
        );
    }
}

// ------------------------------------------------- expression column names (statement text)

/// Runs a statement through the session's steps up to and including `Compile` (the same
/// steps as `ExecuteStmt`), ends its transaction as a failed statement does, and returns the
/// names of the result columns (`ExecStmt.OutputNames`, whose `ColName` the result fields
/// take as their names). The names are fixed by the planner, before any executor is built;
/// the same names read from the record sets of these statements, which now run (the basic
/// executors, D12.2), are checked in `sbtest_results`.
fn compiled_column_names(s: &mut Session, node: ast::Stmt, text: &str) -> Vec<String> {
    block_on(s.finish_unfinished_stmt());
    block_on(s.core.prepare_txn_ctx()).unwrap();
    reset_context_of_stmt(&mut s.core, &node, text).unwrap();
    s.core
        .txn_manager
        .on_stmt_start(&mut s.core.sctx, Some(&node))
        .unwrap();
    let text = s.vars().stmt_ctx().original_sql.clone();
    let stmt = tidb_executor::compiler::Compiler
        .compile(&mut s.core, node, &text)
        .unwrap_or_else(|e| panic!("{text}: {e}"));
    s.core.rollback_on_error();
    s.core.txn_manager.on_stmt_end();
    assert!(s.is_idle(), "{text}: {}", s.state_snapshot());
    stmt.output_names
        .iter()
        .map(|n| n.col_name.o.clone())
        .collect()
}

/// The EXECUTE node of the prepared statement `stmt_id`, as `ExecutePreparedStmt` builds it.
fn execute_node(stmt_id: u32, s: &Session) -> ast::Stmt {
    let prep_stmt = s.vars().get_prepared_stmt_by_id(stmt_id).unwrap();
    ast::Stmt::Execute(Box::new(ast::ExecuteStmt {
        binary_args: Some(Arc::new(Vec::<tidb_types::datum::Datum>::new())),
        prep_stmt: Some(prep_stmt),
        prep_stmt_id: stmt_id,
        ..Default::default()
    }))
}

/// The name of an expression column is the text of its select field, as Go v8.5.8 sends it
/// (`buildProjectionFieldNameFromExpressions` takes `SelectField.Text()`,
/// `pkg/planner/core/logical_plan_builder.go:1462`): on the text protocol, at PREPARE, and
/// at EXECUTE both when the plan cache misses (the prepared statement is planned again from
/// its text) and when it hits (the names cached by the miss). The Rust AST keeps byte spans
/// into the statement's text, which the node wrapper carries to the planner (D09.13 spec
/// §5.1); without it the text protocol and EXECUTE gave empty names. The expected names are
/// what a v8.5.8 server sent for each statement (text, `COM_STMT_PREPARE`,
/// `COM_STMT_EXECUTE`); that server also missed the plan cache on the first EXECUTE and hit
/// it on the second (`@@last_plan_from_cache` 0, then 1), as the session does here.
#[test]
fn expression_columns_are_named_by_their_text() {
    let store = MockStore::new(10);
    let cache = new_test_cache();
    let mut s = cached_session(&store, sbtest_info_schema(), &cache);
    for (sql, names) in [
        ("SELECT 1", vec!["1"]),
        ("SELECT -42", vec!["-42"]),
        ("SELECT 1, 2, 3", vec!["1", "2", "3"]),
        ("SELECT 1 + 1", vec!["1 + 1"]),
        // Leading whitespace and a comment are not part of the select field's text.
        ("  /* x */ SELECT 1 + 1", vec!["1 + 1"]),
        ("SELECT 1.5", vec!["1.5"]),
        ("SELECT 1 LIMIT 1", vec!["1"]),
        ("SELECT id + 1 FROM sbtest1 WHERE id = 1", vec!["id + 1"]),
        ("SELECT c, 1 FROM sbtest1 WHERE id = 1", vec!["c", "1"]),
    ] {
        let got = compiled_column_names(&mut s, parse(sql), sql);
        assert_eq!(got, names, "text: {sql}");

        let info = block_on(s.prepare_stmt(sql)).unwrap();
        let got: Vec<&str> = info
            .fields
            .iter()
            .map(|f| f.column_as_name.o.as_str())
            .collect();
        assert_eq!(got, names, "PREPARE: {sql}");

        let node = execute_node(info.stmt_id, &s);
        let got = compiled_column_names(&mut s, node, "");
        assert!(
            !s.vars().found_in_plan_cache,
            "the first EXECUTE misses: {sql}"
        );
        assert_eq!(got, names, "EXECUTE (miss): {sql}");

        let node = execute_node(info.stmt_id, &s);
        let got = compiled_column_names(&mut s, node, "");
        assert!(
            s.vars().found_in_plan_cache,
            "the second EXECUTE hits (as in Go): {sql}"
        );
        assert_eq!(got, names, "EXECUTE (hit): {sql}");
        s.drop_prepared_stmt(info.stmt_id).unwrap();
        s.clean_closed_prepared_stmts();
    }
}

/// Full `sbtest1` schema matching sysbench (`id INT NOT NULL AUTO_INCREMENT, k INT NOT NULL
/// DEFAULT '0', c CHAR(120), pad CHAR(60), PRIMARY KEY (id), KEY k_1 (k)`) plus a single-path
/// clustered composite-PK table `tc_pk (a INT, b INT, c INT, PRIMARY KEY (a, b) CLUSTERED)`.
fn sbtest_with_secondary_index_info_schema() -> Arc<tidb_infoschema::InfoSchemaV2> {
    use tidb_base::mysql::{
        AutoIncrementFlag, MultipleKeyFlag, NotNullFlag, PriKeyFlag, TypeLong, TypeString,
    };
    use tidb_model::{ColumnInfo, DBInfo, IndexColumn, IndexInfo, StatePublic, TableInfo};
    use tidb_parser::model::CIStr;
    use tidb_parser::types::{FieldType, UnspecifiedLength};

    let mk_int = |id: i64, name: &str, offset: isize, flags: usize| {
        let mut ft = FieldType::new(TypeLong);
        ft.set_flen(11);
        ft.set_decimal(0);
        ft.set_charset("binary");
        ft.set_collate("binary");
        ft.add_flag(flags);
        Arc::new(ColumnInfo {
            id,
            name: CIStr::new(name),
            offset,
            field_type: ft,
            state: StatePublic,
            ..Default::default()
        })
    };
    let mk_char = |id: i64, name: &str, offset: isize, flen: isize| {
        let mut ft = FieldType::new(TypeString);
        ft.set_flen(flen);
        ft.set_decimal(0);
        ft.set_charset("utf8mb4");
        ft.set_collate("utf8mb4_bin");
        ft.add_flag(NotNullFlag);
        Arc::new(ColumnInfo {
            id,
            name: CIStr::new(name),
            offset,
            field_type: ft,
            state: StatePublic,
            ..Default::default()
        })
    };

    let sbtest1 = TableInfo {
        id: 110,
        dbid: 2,
        name: CIStr::new("sbtest1"),
        columns: Some(vec![
            mk_int(1, "id", 0, NotNullFlag | PriKeyFlag | AutoIncrementFlag),
            mk_int(2, "k", 1, NotNullFlag | MultipleKeyFlag),
            mk_char(3, "c", 2, 120),
            mk_char(4, "pad", 3, 60),
        ]),
        indices: Some(vec![Arc::new(IndexInfo {
            id: 1,
            name: CIStr::new("k_1"),
            table: CIStr::new("sbtest1"),
            columns: Some(vec![IndexColumn {
                name: CIStr::new("k"),
                offset: 1,
                length: UnspecifiedLength,
                ..Default::default()
            }]),
            state: StatePublic,
            ..Default::default()
        })]),
        pk_is_handle: true,
        state: StatePublic,
        version: 5,
        max_column_id: 4,
        max_index_id: 1,
        ..Default::default()
    };

    let tc_pk = TableInfo {
        id: 111,
        dbid: 2,
        name: CIStr::new("tc_pk"),
        columns: Some(vec![
            mk_int(1, "a", 0, NotNullFlag | PriKeyFlag),
            mk_int(2, "b", 1, NotNullFlag | PriKeyFlag),
            mk_int(3, "c", 2, 0),
        ]),
        indices: Some(vec![Arc::new(IndexInfo {
            id: 1,
            name: CIStr::new("PRIMARY"),
            table: CIStr::new("tc_pk"),
            primary: true,
            unique: true,
            columns: Some(vec![
                IndexColumn {
                    name: CIStr::new("a"),
                    offset: 0,
                    length: UnspecifiedLength,
                    ..Default::default()
                },
                IndexColumn {
                    name: CIStr::new("b"),
                    offset: 1,
                    length: UnspecifiedLength,
                    ..Default::default()
                },
            ]),
            state: StatePublic,
            ..Default::default()
        })]),
        pk_is_handle: false,
        is_common_handle: true,
        common_handle_version: 1,
        state: StatePublic,
        version: 5,
        max_column_id: 3,
        max_index_id: 1,
        ..Default::default()
    };

    let mut db = DBInfo {
        id: 2,
        name: CIStr::new("test"),
        state: StatePublic,
        ..Default::default()
    };
    db.deprecated.tables = Some(vec![Arc::new(sbtest1), Arc::new(tc_pk)]);
    let mut b = tidb_infoschema::new_builder(None, None, tidb_infoschema::new_data());
    block_on(b.init_with_db_infos(vec![db], vec![], vec![], 1)).unwrap();
    Arc::new(block_on(b.build(1)))
}

/// Pinned field-by-field against live Go TiDB v8.5.8 `COM_STMT_PREPARE` column definitions
/// for single-read `IndexReader` queries on `sbtest1`.
#[test]
fn prepare_index_reader_column_metadata_matches_tidb_v858() {
    let store = MockStore::new(10);
    let cache = new_test_cache();
    let mut s = cached_session(&store, sbtest_with_secondary_index_info_schema(), &cache);

    // Live Go TiDB v8.5.8 capture for `SELECT k FROM sbtest1 WHERE k BETWEEN ? AND ?`:
    //   num_params=2, num_cols=1
    //   col[0]: schema=test, table=sbtest1, org_table=sbtest1, name=k, org_name=k,
    //           charset=63 (binary), flen=11, type=3 (TypeLong), flags=9, decimal=0
    let info1 = block_on(s.prepare_stmt("SELECT k FROM sbtest1 WHERE k BETWEEN ? AND ?")).unwrap();
    assert_eq!(info1.param_count, 2);
    assert_eq!(info1.fields.len(), 1);
    let f = &info1.fields[0];
    assert_eq!(f.db_name.o, "test");
    assert_eq!(f.table_name.o, "sbtest1");
    assert_eq!(f.table_as_name.o, "sbtest1");
    assert_eq!(f.column_name.o, "k");
    assert_eq!(f.column_as_name.o, "k");
    assert_eq!(f.column_type.get_type(), 3);
    assert_eq!(f.column_type.get_flag(), 9);
    assert_eq!(f.column_type.get_flen(), 11);
    assert_eq!(f.column_type.get_decimal(), 0);
    assert_eq!(f.column_type.get_charset(), "binary");
    assert_eq!(f.column_type.get_collate(), "binary");
    s.drop_prepared_stmt(info1.stmt_id).unwrap();

    // Live Go TiDB v8.5.8 capture for `SELECT id, k FROM sbtest1 WHERE k BETWEEN ? AND ?`:
    //   num_params=2, num_cols=2
    //   col[0]: name=id, org_name=id, type=3, flags=515, flen=11, decimal=0, binary
    //   col[1]: name=k,  org_name=k,  type=3, flags=9,   flen=11, decimal=0, binary
    let info2 =
        block_on(s.prepare_stmt("SELECT id, k FROM sbtest1 WHERE k BETWEEN ? AND ?")).unwrap();
    assert_eq!(info2.param_count, 2);
    assert_eq!(info2.fields.len(), 2);
    let f0 = &info2.fields[0];
    assert_eq!(f0.db_name.o, "test");
    assert_eq!(f0.table_name.o, "sbtest1");
    assert_eq!(f0.table_as_name.o, "sbtest1");
    assert_eq!(f0.column_name.o, "id");
    assert_eq!(f0.column_as_name.o, "id");
    assert_eq!(f0.column_type.get_type(), 3);
    assert_eq!(f0.column_type.get_flag(), 515);
    assert_eq!(f0.column_type.get_flen(), 11);
    assert_eq!(f0.column_type.get_decimal(), 0);
    assert_eq!(f0.column_type.get_charset(), "binary");
    assert_eq!(f0.column_type.get_collate(), "binary");
    let f1 = &info2.fields[1];
    assert_eq!(f1.column_name.o, "k");
    assert_eq!(f1.column_as_name.o, "k");
    assert_eq!(f1.column_type.get_type(), 3);
    assert_eq!(f1.column_type.get_flag(), 9);
    s.drop_prepared_stmt(info2.stmt_id).unwrap();
    s.clean_closed_prepared_stmts();
    assert!(s.is_idle(), "{}", s.state_snapshot());
}

/// Seeds secondary index k_1 (index_id=1) entries and record rows for sbtest1 (table_id=110)
/// of [`sbtest_with_secondary_index_info_schema`]: (id, k=10*id, c="row-{id}") for id 1..=5.
fn seed_sbtest1_with_k_1(store: &MockStore) {
    use tidb_types::datum::new_int_datum;
    for id in 1..=5_i64 {
        let mut encoded = Vec::new();
        tidb_codec::codec::encode_key(
            &tidb_base::gostd::time::utc(),
            &mut encoded,
            &[new_int_datum(id * 10), new_int_datum(id)],
        )
        .unwrap();
        let idx_key = tidb_tablecodec::encode_index_seek_key(110, 1, &encoded);
        store.rows.lock().insert(idx_key.0, vec![b'0']);
        let mut enc = tidb_tablecodec::rowcodec::Encoder::default();
        enc.enable = true;
        let mut c_val = tidb_types::datum::Datum::default();
        c_val.set_string(format!("row-{id}").into_bytes(), "utf8mb4_bin".to_owned());
        let val = tidb_tablecodec::encode_row(
            None,
            &[new_int_datum(id * 10), c_val],
            &[2, 3],
            None,
            Some(&mut enc),
        )
        .unwrap();
        let row_key = tidb_tablecodec::encode_row_key_with_handle(
            110,
            &tidb_kv::Handle::Int(tidb_kv::key::IntHandle(id)),
        );
        store.rows.lock().insert(row_key.0, val);
    }
}

/// The batch point get end to end (the batch point get plan and executor, VSJ-06):
/// `SELECT ... WHERE id IN (...)` on the integer primary key is planned on the fast path as a
/// `BatchPointGetPlan`, built and run by `BatchPointGetExec` over the mock store. Go v8.5.8
/// returns the rows in the order of the IN list with duplicates removed, skips a missing
/// handle, and gives the columns' own metadata (the same as the live capture of
/// `prepare_index_reader_column_metadata_matches_tidb_v858`: `id` type 3 flags 515, `k` type 3
/// flags 9, both flen 11, binary).
#[test]
fn batch_point_get_by_primary_key_returns_go_rows_and_columns() {
    use std::sync::atomic::Ordering;
    use tidb_planner::base::PhysicalKind;

    let store = MockStore::new(10);
    seed_sbtest1_with_k_1(&store);
    let cache = new_test_cache();
    let mut s = cached_session(&store, sbtest_with_secondary_index_info_schema(), &cache);

    let run =
        |s: &mut Session, sql: &str| -> (Vec<(i64, i64)>, Vec<tidb_executor::glue::ResultField>) {
            let mut rs = block_on(s.execute_stmt(parse(sql), sql))
                .unwrap_or_else(|e| panic!("{sql}: {e}"))
                .expect("a result set");
            assert!(
                s.vars().stmt_ctx().get_plan().is_some_and(|p| p
                    .downcast_ref::<tidb_planner::PhysicalPlanRef>()
                    .is_some_and(|p| p.kind() == PhysicalKind::BatchPointGet)),
                "{sql}: the fast plan's batch point get"
            );
            assert!(s.vars().stmt_ctx().is_tikv.load(Ordering::Relaxed), "{sql}");
            let fields = rs.fields(s).unwrap();
            let mut got = Vec::new();
            loop {
                let mut chk = rs.new_chunk().unwrap();
                block_on(rs.next(s, &mut chk)).unwrap();
                if chk.num_rows() == 0 {
                    break;
                }
                for i in 0..chk.num_rows() {
                    let row = chk.get_row(i);
                    got.push((row.get_int64(0), row.get_int64(1)));
                }
            }
            block_on(rs.close(s)).unwrap();
            assert!(s.is_idle(), "{sql}: {}", s.state_snapshot());
            (got, fields)
        };

    let (rows, fields) = run(&mut s, "SELECT id, k FROM sbtest1 WHERE id IN (1,2,3)");
    assert_eq!(rows, vec![(1, 10), (2, 20), (3, 30)]);
    assert_eq!(fields.len(), 2);
    for (f, name, flag) in [(&fields[0], "id", 515), (&fields[1], "k", 9)] {
        assert_eq!(f.db_name.o, "test");
        assert_eq!(f.table_name.o, "sbtest1");
        assert_eq!(f.table_as_name.o, "sbtest1");
        assert_eq!(f.column_name.o, name);
        assert_eq!(f.column_as_name.o, name);
        assert_eq!(f.column_type.get_type(), 3, "{name}");
        assert_eq!(f.column_type.get_flag(), flag, "{name}");
        assert_eq!(f.column_type.get_flen(), 11, "{name}");
        assert_eq!(f.column_type.get_decimal(), 0, "{name}");
        assert_eq!(f.column_type.get_charset(), "binary", "{name}");
        assert_eq!(f.column_type.get_collate(), "binary", "{name}");
    }

    // The IN list's order, a duplicate read once, a missing handle (9) skipped.
    let (rows, _) = run(&mut s, "SELECT id, k FROM sbtest1 WHERE id IN (3, 1, 9, 3)");
    assert_eq!(rows, vec![(3, 30), (1, 10)]);
}

/// Executing a covering `IndexReader` query plans a `PhysicalIndexReader`, builds and runs
/// `IndexReaderExecutor` end-to-end on the Rust stack, populates `StatementContext.is_tikv`
/// and `index_names`, returns exact rows, and leaves the session idle.
/// Unported double-read queries (`SELECT c FROM sbtest1 WHERE k BETWEEN 1 AND 100`) still
/// stop before any executor opens without mutating `StatementContext`.
#[test]
fn index_reader_executes_and_double_read_stops_without_mutating_stmt_ctx() {
    use std::sync::atomic::Ordering;
    use tidb_planner::base::PhysicalKind;
    use tidb_types::datum::new_int_datum;

    let store = MockStore::new(10);
    seed_sbtest1_with_k_1(&store);

    let cache = new_test_cache();
    let mut s = cached_session(&store, sbtest_with_secondary_index_info_schema(), &cache);
    let sql = "SELECT k FROM sbtest1 WHERE k BETWEEN 20 AND 40";

    // Compile produces a PhysicalIndexReader.
    block_on(s.finish_unfinished_stmt());
    // `sessionVars.StartTime` (ExecuteStmt sets it first): the statement's total cost is
    // measured from it, which decides whether the slow log writes a record.
    s.core.sctx.vars.start_time = tidb_base::gostd::time::now();
    block_on(s.core.prepare_txn_ctx()).unwrap();
    let node = parse(sql);
    reset_context_of_stmt(&mut s.core, &node, sql).unwrap();
    s.core
        .txn_manager
        .on_stmt_start(&mut s.core.sctx, Some(&node))
        .unwrap();
    let stmt = tidb_executor::compiler::Compiler
        .compile(&mut s.core, node, sql)
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    let plan = stmt.plan.as_ref().expect("compiled plan");
    assert_eq!(plan.kind(), PhysicalKind::IndexReader);
    s.core.rollback_on_error();
    s.core.txn_manager.on_stmt_end();
    assert!(s.is_idle(), "{}", s.state_snapshot());

    // End-to-end execute_stmt runs IndexReaderExecutor and returns exact rows [20, 30, 40].
    let mut rs = block_on(s.execute_stmt(parse(sql), sql))
        .unwrap()
        .expect("result set");
    assert!(s.vars().stmt_ctx().is_tikv.load(Ordering::Relaxed));
    assert_eq!(s.vars().stmt_ctx().index_names(), vec!["sbtest1:k_1"]);
    let mut chk = rs.new_chunk().unwrap();
    let mut got = Vec::new();
    loop {
        block_on(rs.next(&mut s, &mut chk)).unwrap();
        if chk.num_rows() == 0 {
            break;
        }
        for i in 0..chk.num_rows() {
            got.push(chk.get_row(i).get_int64(0));
        }
    }
    block_on(rs.close(&mut s)).unwrap();
    assert_eq!(got, vec![20, 30, 40]);
    assert!(s.is_idle(), "{}", s.state_snapshot());

    // Double-read IndexLookUp query (needs column c not in index k_1): planned as
    // PhysicalIndexLookUpReader (or Projection over it) and now executed end-to-end by
    // IndexLookUpExecutor (D12.1 Part 2C).
    let double_read_sql = "SELECT c FROM sbtest1 WHERE k = 20";
    {
        block_on(s.finish_unfinished_stmt());
        block_on(s.core.prepare_txn_ctx()).unwrap();
        let node = parse(double_read_sql);
        reset_context_of_stmt(&mut s.core, &node, double_read_sql).unwrap();
        s.core
            .txn_manager
            .on_stmt_start(&mut s.core.sctx, Some(&node))
            .unwrap();
        let stmt = tidb_executor::compiler::Compiler
            .compile(&mut s.core, node, double_read_sql)
            .unwrap_or_else(|e| panic!("{double_read_sql}: {e}"));
        let plan = stmt.plan.as_ref().expect("compiled plan");
        let has_lookup = plan.kind() == PhysicalKind::IndexLookUpReader
            || plan
                .children()
                .iter()
                .any(|c| c.kind() == PhysicalKind::IndexLookUpReader);
        assert!(
            has_lookup,
            "expected IndexLookUpReader, got {:?}",
            plan.kind()
        );
        s.core.rollback_on_error();
        s.core.txn_manager.on_stmt_end();
        assert!(s.is_idle(), "{}", s.state_snapshot());
    }
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let got_c = rt.block_on(async {
        let mut rs = s
            .execute_stmt(parse(double_read_sql), double_read_sql)
            .await
            .unwrap()
            .expect("result set");
        assert!(s.vars().stmt_ctx().is_tikv.load(Ordering::Relaxed));
        assert_eq!(s.vars().stmt_ctx().index_names(), vec!["sbtest1:k_1"]);
        assert_eq!(s.vars().stmt_ctx().table_ids(), vec![110]);
        let mut chk = rs.new_chunk().unwrap();
        let mut out = Vec::new();
        loop {
            rs.next(&mut s, &mut chk).await.unwrap();
            if chk.num_rows() == 0 {
                break;
            }
            for i in 0..chk.num_rows() {
                out.push(chk.get_row(i).get_string(0).to_owned());
            }
        }
        rs.close(&mut s).await.unwrap();
        out
    });
    assert_eq!(got_c, vec![b"row-2".to_vec()]);
    assert!(s.is_idle(), "{}", s.state_snapshot());

    // Double-read IndexLookUp with ORDER BY k DESC LIMIT 3 preserves descending index order
    // without a Sort/TopN operator (keep_order && desc on IndexLookUpReader).
    let desc_sql = "SELECT c FROM sbtest1 WHERE k BETWEEN 20 AND 40 ORDER BY k DESC LIMIT 3";
    {
        use tidb_planner::core::physical_plans::{PhysicalIndexLookUpReader, PhysicalIndexScan};
        fn find_lookup(p: &tidb_planner::PhysicalPlanRef) -> Option<&PhysicalIndexLookUpReader> {
            assert_ne!(
                p.kind(),
                PhysicalKind::Sort,
                "DESC IndexLookUp query must not add Sort"
            );
            assert_ne!(
                p.kind(),
                PhysicalKind::TopN,
                "DESC IndexLookUp query must not add TopN"
            );
            if let Some(ilu) = p.as_any().downcast_ref::<PhysicalIndexLookUpReader>() {
                return Some(ilu);
            }
            p.children().iter().find_map(find_lookup)
        }
        block_on(s.finish_unfinished_stmt());
        block_on(s.core.prepare_txn_ctx()).unwrap();
        let node = parse(desc_sql);
        reset_context_of_stmt(&mut s.core, &node, desc_sql).unwrap();
        s.core
            .txn_manager
            .on_stmt_start(&mut s.core.sctx, Some(&node))
            .unwrap();
        let stmt = tidb_executor::compiler::Compiler
            .compile(&mut s.core, node, desc_sql)
            .unwrap_or_else(|e| panic!("{desc_sql}: {e}"));
        let plan = stmt.plan.as_ref().expect("compiled DESC plan");
        let ilu = find_lookup(plan)
            .unwrap_or_else(|| panic!("expected PhysicalIndexLookUpReader, got {:?}", plan.kind()));
        assert!(ilu.keep_order, "DESC IndexLookUpReader must set keep_order");
        let iscan = ilu.index_plans[0]
            .as_any()
            .downcast_ref::<PhysicalIndexScan>()
            .expect("PhysicalIndexScan downcast");
        assert!(iscan.desc, "DESC IndexLookUpReader must scan index in DESC");
        s.core.rollback_on_error();
        s.core.txn_manager.on_stmt_end();
        assert!(s.is_idle(), "{}", s.state_snapshot());
    }
    let got_desc = rt.block_on(async {
        let mut rs = s
            .execute_stmt(parse(desc_sql), desc_sql)
            .await
            .unwrap()
            .expect("result set");
        let mut chk = rs.new_chunk().unwrap();
        let mut out = Vec::new();
        loop {
            rs.next(&mut s, &mut chk).await.unwrap();
            if chk.num_rows() == 0 {
                break;
            }
            for i in 0..chk.num_rows() {
                out.push(chk.get_row(i).get_string(0).to_owned());
            }
        }
        rs.close(&mut s).await.unwrap();
        out
    });
    assert_eq!(
        got_desc,
        vec![b"row-4".to_vec(), b"row-3".to_vec(), b"row-2".to_vec()]
    );
    assert!(s.is_idle(), "{}", s.state_snapshot());

    // Pinned field-by-field against Go TiDB v8.5.8 COM_STMT_PREPARE metadata for a
    // double-read IndexLookUp query on sbtest1 (`SELECT c FROM sbtest1 WHERE k BETWEEN ? AND ?`):
    //   num_params=2, num_cols=1
    //   col[0]: schema=test, table=sbtest1, org_table=sbtest1, name=c, org_name=c,
    //           type=254 (TypeString), flen=120, decimal=0, flags=1 (NotNullFlag),
    //           charset=utf8mb4, collate=utf8mb4_bin.
    {
        let info =
            block_on(s.prepare_stmt("SELECT c FROM sbtest1 WHERE k BETWEEN ? AND ?")).unwrap();
        assert_eq!(info.param_count, 2);
        assert_eq!(info.fields.len(), 1);
        let f = &info.fields[0];
        assert_eq!(f.db_name.o, "test");
        assert_eq!(f.table_name.o, "sbtest1");
        assert_eq!(f.table_as_name.o, "sbtest1");
        assert_eq!(f.column_name.o, "c");
        assert_eq!(f.column_as_name.o, "c");
        assert_eq!(f.column_type.get_type(), 254);
        assert_eq!(f.column_type.get_flag(), 1);
        assert_eq!(f.column_type.get_flen(), 120);
        assert_eq!(f.column_type.get_decimal(), 0);
        assert_eq!(f.column_type.get_charset(), "utf8mb4");
        assert_eq!(f.column_type.get_collate(), "utf8mb4_bin");
        let mut got_prep = rt.block_on(async {
            let mut rs = s
                .execute_prepared_stmt(info.stmt_id, vec![new_int_datum(20), new_int_datum(40)])
                .await
                .unwrap()
                .expect("prepared result set");
            let mut chk = rs.new_chunk().unwrap();
            let mut out = Vec::new();
            loop {
                rs.next(&mut s, &mut chk).await.unwrap();
                if chk.num_rows() == 0 {
                    break;
                }
                for i in 0..chk.num_rows() {
                    out.push(chk.get_row(i).get_string(0).to_owned());
                }
            }
            rs.close(&mut s).await.unwrap();
            out
        });
        got_prep.sort();
        assert_eq!(
            got_prep,
            vec![b"row-2".to_vec(), b"row-3".to_vec(), b"row-4".to_vec()]
        );
        assert!(
            !s.vars().found_in_plan_cache,
            "first EXECUTE should populate plan cache (miss)"
        );
        // Second execute exercises cached-plan range rebuild with different parameters.
        let mut got_prep2 = rt.block_on(async {
            let mut rs = s
                .execute_prepared_stmt(info.stmt_id, vec![new_int_datum(10), new_int_datum(20)])
                .await
                .unwrap()
                .expect("prepared result set 2");
            let mut chk = rs.new_chunk().unwrap();
            let mut out = Vec::new();
            loop {
                rs.next(&mut s, &mut chk).await.unwrap();
                if chk.num_rows() == 0 {
                    break;
                }
                for i in 0..chk.num_rows() {
                    out.push(chk.get_row(i).get_string(0).to_owned());
                }
            }
            rs.close(&mut s).await.unwrap();
            out
        });
        assert!(
            s.vars().found_in_plan_cache,
            "second EXECUTE must hit instance plan cache and exercise range rebuild"
        );
        got_prep2.sort();
        assert_eq!(got_prep2, vec![b"row-1".to_vec(), b"row-2".to_vec()]);
        s.drop_prepared_stmt(info.stmt_id).unwrap();
        s.clean_closed_prepared_stmts();
        assert!(s.is_idle(), "{}", s.state_snapshot());
    }
}

/// The kind of the top plan operator `sql` compiles to; the statement is not run and the
/// session is left idle.
fn compiled_plan_kind(s: &mut Session, sql: &str) -> tidb_planner::base::PhysicalKind {
    block_on(s.finish_unfinished_stmt());
    // `sessionVars.StartTime` (ExecuteStmt sets it first): the statement's total cost is
    // measured from it, which decides whether the slow log writes a record.
    s.core.sctx.vars.start_time = tidb_base::gostd::time::now();
    block_on(s.core.prepare_txn_ctx()).unwrap();
    let node = parse(sql);
    reset_context_of_stmt(&mut s.core, &node, sql).unwrap();
    s.core
        .txn_manager
        .on_stmt_start(&mut s.core.sctx, Some(&node))
        .unwrap();
    let stmt = tidb_executor::compiler::Compiler
        .compile(&mut s.core, node, sql)
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    let kind = stmt.plan.as_ref().expect("compiled plan").kind();
    s.core.rollback_on_error();
    s.core.txn_manager.on_stmt_end();
    assert!(s.is_idle(), "{}", s.state_snapshot());
    kind
}

/// Index hints of the table name (`USE / FORCE / IGNORE INDEX`, #489) as Go's
/// `getPossibleAccessPaths` applies them: a name no index of the table has (nor a unique
/// prefix of one) is `ErrKeyDoesNotExist`, which the client gets as
/// `1176 (42000) Key 'nosuch' doesn't exist in table 'sbtest1'` (the name as written, the
/// table's own name even under an alias); `IGNORE INDEX (k_1)`, `USE INDEX ()` and
/// `USE INDEX (PRIMARY)` leave only the table path, `USE / FORCE INDEX (k_1)` (or its unique
/// prefix `k`) only the index. The statements run to the end with the hinted plan: the
/// rows, the column name and type, and the session is idle after each.
#[test]
fn index_hints_pick_access_paths_and_unknown_index_is_1176() {
    use tidb_planner::base::PhysicalKind;

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let _enter = rt.enter();
    let store = MockStore::new(10);
    seed_sbtest1_with_k_1(&store);
    let cache = new_test_cache();
    let mut s = cached_session(&store, sbtest_with_secondary_index_info_schema(), &cache);

    for (sql, name) in [
        ("SELECT * FROM sbtest1 USE INDEX (nosuch)", "nosuch"),
        (
            "SELECT k FROM sbtest1 AS t FORCE INDEX (NoSuch) WHERE k = 1",
            "NoSuch",
        ),
        // The name is looked up before IGNORE is considered.
        ("SELECT k FROM sbtest1 IGNORE INDEX (k_1, nosuch)", "nosuch"),
        // `k_` would be a unique prefix of `k_1`; `k_12` is not.
        ("SELECT k FROM sbtest1 USE INDEX (k_12)", "k_12"),
    ] {
        let err = match block_on(s.execute_stmt(parse(sql), sql)) {
            Err(e) => e,
            Ok(_) => panic!("{sql}: no error"),
        };
        let msg = format!("Key '{name}' doesn't exist in table 'sbtest1'");
        assert!(err.is_normalized(), "{sql}: {err}");
        assert_eq!(err.code(), 1176, "{sql}: {err}");
        assert_eq!(String::from_utf8(err.get_msg()).unwrap(), msg, "{sql}");
        let m = tidb_base::terror::to_sql_error(&err);
        assert_eq!(
            (
                m.code,
                m.state.as_str(),
                String::from_utf8(m.message).unwrap()
            ),
            (1176, "42000", msg),
            "{sql}"
        );
        assert!(s.is_idle(), "{sql}: {}", s.state_snapshot());
    }

    for (sql, kind) in [
        (
            "SELECT k FROM sbtest1 IGNORE INDEX (k_1)",
            PhysicalKind::TableReader,
        ),
        (
            "SELECT k FROM sbtest1 USE INDEX ()",
            PhysicalKind::TableReader,
        ),
        (
            "SELECT k FROM sbtest1 USE INDEX (PRIMARY)",
            PhysicalKind::TableReader,
        ),
        (
            "SELECT k FROM sbtest1 USE INDEX (k_1)",
            PhysicalKind::IndexReader,
        ),
        (
            "SELECT k FROM sbtest1 FORCE INDEX (k)",
            PhysicalKind::IndexReader,
        ),
        (
            "SELECT k FROM sbtest1 USE INDEX FOR ORDER BY (nosuch) USE INDEX (k_1)",
            PhysicalKind::IndexReader,
        ),
    ] {
        assert_eq!(compiled_plan_kind(&mut s, sql), kind, "{sql}");
        let mut rs = block_on(s.execute_stmt(parse(sql), sql))
            .unwrap_or_else(|e| panic!("{sql}: {e}"))
            .expect("a result set");
        let fields = rs.fields(&s).unwrap();
        assert_eq!(fields.len(), 1, "{sql}");
        assert_eq!(fields[0].column_name.o, "k", "{sql}");
        assert_eq!(fields[0].column_as_name.o, "k", "{sql}");
        assert_eq!(fields[0].table_name.o, "sbtest1", "{sql}");
        assert_eq!(fields[0].column_type.get_type(), 3, "{sql}");
        assert_eq!(fields[0].column_type.get_flag(), 9, "{sql}");
        assert_eq!(fields[0].column_type.get_flen(), 11, "{sql}");
        let mut chk = rs.new_chunk().unwrap();
        let mut got = Vec::new();
        loop {
            block_on(rs.next(&mut s, &mut chk)).unwrap();
            if chk.num_rows() == 0 {
                break;
            }
            for i in 0..chk.num_rows() {
                got.push(chk.get_row(i).get_int64(0));
            }
        }
        block_on(rs.close(&mut s)).unwrap();
        got.sort_unstable();
        assert_eq!(got, vec![10, 20, 30, 40, 50], "{sql}");
        assert!(s.is_idle(), "{sql}: {}", s.state_snapshot());
    }
}

/// Multi-group `GroupRangesByCols` on a clustered common-handle `TableReader` produces
/// grouped ranges in the planner and now builds and executes cleanly via
/// `distsql::new_sorted_select_results` (`D07.3` retired in A3 `PART3`).
#[test]
fn multi_group_table_reader_builds_and_executes_with_sorted_merge() {
    use tidb_planner::base::{PhysicalKind, PhysicalPlan};
    use tidb_planner::core::physical_plans::{PhysicalTableReader, PhysicalTableScan};

    let store = MockStore::new(10);
    let cache = new_test_cache();
    let is = sbtest_with_secondary_index_info_schema();
    let mut s = cached_session(&store, Arc::clone(&is), &cache);
    // Use non-adjacent keys (1 and 3) so ranger keeps two separate point ranges instead of
    // coalescing adjacent integers [1,1] U [2,2] into a single range [1,2].
    let sql = "SELECT * FROM tc_pk WHERE (a = 1 OR a = 3) ORDER BY b LIMIT 3";

    block_on(s.finish_unfinished_stmt());
    // `sessionVars.StartTime` (ExecuteStmt sets it first): the statement's total cost is
    // measured from it, which decides whether the slow log writes a record.
    s.core.sctx.vars.start_time = tidb_base::gostd::time::now();
    block_on(s.core.prepare_txn_ctx()).unwrap();
    let node = parse(sql);
    reset_context_of_stmt(&mut s.core, &node, sql).unwrap();
    s.core
        .txn_manager
        .on_stmt_start(&mut s.core.sctx, Some(&node))
        .unwrap();
    let stmt = tidb_executor::compiler::Compiler
        .compile(&mut s.core, node, sql)
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    let plan = stmt.plan.as_ref().expect("compiled plan");

    fn find_table_reader(p: &dyn PhysicalPlan) -> Option<&PhysicalTableReader> {
        if let Some(tr) = p.as_any().downcast_ref::<PhysicalTableReader>() {
            return Some(tr);
        }
        p.children().iter().find_map(|c| find_table_reader(&**c))
    }
    let tr = find_table_reader(&**plan).expect("expected TableReader in plan");
    let ts = tr.table_plans[0]
        .as_any()
        .downcast_ref::<PhysicalTableScan>()
        .expect("expected TableScan inside TableReader");
    assert_eq!(ts.group_by_col_idxs, vec![0]);
    assert_eq!(ts.grouped_ranges.len(), 2);
    assert_eq!(plan.kind(), PhysicalKind::Limit);

    let mut b = tidb_executor::builder::new_executor_builder(
        &s.core,
        Some(is as tidb_executor::glue::InfoSchemaRef),
        Arc::new(tidb_executor::adapter::TelemetryInfo::default()),
    );
    let exec = block_on(b.build(&mut s.core, Some(plan)));
    assert!(exec.is_some(), "unexpected build error: {:?}", b.err);
    assert!(b.err.is_none());
    s.core.rollback_on_error();
    s.core.txn_manager.on_stmt_end();
    assert!(s.is_idle(), "{}", s.state_snapshot());

    let mut rs = block_on(s.execute_stmt(parse(sql), sql))
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .expect("a result set");
    let mut chk = rs.new_chunk().unwrap();
    block_on(rs.next(&mut s, &mut chk)).unwrap();
    assert_eq!(chk.num_rows(), 0);
    block_on(rs.close(&mut s)).unwrap();
    assert!(s.is_idle(), "{}", s.state_snapshot());
}

/// End-to-end session test for D04.1 / D13.1 (`specs/D04.1-privilege/spec.md` §5.2 item 8):
/// `PREPARE -> EXECUTE (miss) -> EXECUTE (plan cache hit + PointGet executor reuse) -> live REVOKE
/// -> EXECUTE` must reject with `1142` BEFORE `is_safe_to_reuse_point_get_executor` / `ExecStmt::point_get`
/// can reuse the cached PointGet executor, including for `SELECT 1 FROM sbtest1 WHERE id = ?` (R29).
/// Two sessions with different users sharing one `InstancePlanCacheImpl` must not share cached plans.
#[test]
fn point_get_executor_reuse_blocked_immediately_after_revoke() {
    use tidb_base::mysql::{PrivilegeType, SelectPriv};
    use tidb_parser::auth::UserIdentity;
    use tidb_privilege::{Handle, MySQLPrivilege, TablesPrivRecord, UserPrivileges, UserRecord};

    let store = MockStore::new(10);
    put_row(&store, 110, 1, 2, "one");
    put_row(&store, 110, 2, 2, "two");
    let cache = new_test_cache();

    let make_priv = |users: &[&str]| {
        let mut p = MySQLPrivilege::new();
        for u in users {
            p.add_user(UserRecord::new("%", *u, PrivilegeType(0)));
            p.add_table_priv(TablesPrivRecord::new(
                *u, "%", "test", "sbtest1", SelectPriv,
            ));
        }
        p
    };

    let handle = Arc::new(Handle::new(make_priv(&["u_tbl", "u_other"])));
    let bind_user = |s: &mut Session, user: &str| {
        s.core.sctx.vars.user = Some(UserIdentity {
            username: user.to_owned(),
            hostname: "%".to_owned(),
            ..Default::default()
        });
        let up = UserPrivileges::new(user, "%", Arc::clone(&handle));
        s.set_privilege_manager(Some(Arc::new(up)));
    };

    let mut s1 = cached_session(&store, sbtest_info_schema(), &cache);
    bind_user(&mut s1, "u_tbl");
    let int = tidb_types::datum::new_int_datum;

    // Prepare both column-reading and constant-projection (R29) point gets.
    let p_col = block_on(s1.prepare_stmt(SBTEST_POINT)).unwrap();
    let p_const = block_on(s1.prepare_stmt("SELECT 1 FROM sbtest1 WHERE id = ?")).unwrap();

    // 1st EXECUTE (miss) + 2nd EXECUTE (plan cache hit + cached PointGet executor reuse).
    assert_eq!(
        execute_rows(&mut s1, p_col.stmt_id, int(1)),
        (vec!["one".to_owned()], false)
    );
    assert!(prepared_of(&s1, p_col.stmt_id, |p| p
        .point_get
        .executor
        .is_some()));
    assert_eq!(
        execute_rows(&mut s1, p_col.stmt_id, int(2)),
        (vec!["two".to_owned()], true)
    );

    // Same for R29 constant projection `SELECT 1 FROM sbtest1 WHERE id = ?` (Projection over PointGet).
    {
        let mut rs = block_on(s1.execute_prepared_stmt(p_const.stmt_id, vec![int(1)]))
            .unwrap()
            .expect("result set");
        let mut chk = rs.new_chunk().unwrap();
        block_on(rs.next(&mut s1, &mut chk)).unwrap();
        assert_eq!(chk.num_rows(), 1);
        assert_eq!(chk.get_row(0).get_int64(0), 1);
        block_on(rs.close(&mut s1)).unwrap();
        assert!(!s1.vars().found_in_plan_cache);

        let mut rs = block_on(s1.execute_prepared_stmt(p_const.stmt_id, vec![int(2)]))
            .unwrap()
            .expect("result set");
        let mut chk = rs.new_chunk().unwrap();
        block_on(rs.next(&mut s1, &mut chk)).unwrap();
        assert_eq!(chk.num_rows(), 1);
        assert_eq!(chk.get_row(0).get_int64(0), 1);
        block_on(rs.close(&mut s1)).unwrap();
        assert!(s1.vars().found_in_plan_cache);
    }

    // Cross-user isolation: u_other sharing the same InstancePlanCacheImpl must miss on 1st EXECUTE.
    let mut s2 = cached_session(&store, sbtest_info_schema(), &cache);
    bind_user(&mut s2, "u_other");
    let p_other = block_on(s2.prepare_stmt(SBTEST_POINT)).unwrap();
    assert_eq!(
        execute_rows(&mut s2, p_other.stmt_id, int(1)),
        (vec!["one".to_owned()], false)
    );

    // Live REVOKE u_tbl (u_other keeps SELECT): cached PointGetExecutor MUST NOT execute for u_tbl!
    handle.replace(make_priv(&["u_other"]));

    for stmt_id in [p_col.stmt_id, p_const.stmt_id] {
        let err = block_on(s1.execute_prepared_stmt(stmt_id, vec![int(1)]))
            .err()
            .expect("revoked user must be denied before PointGet executor reuse");
        assert_eq!(err.code(), 1142, "stmt_id={stmt_id} err={err}");
        assert!(!s1.vars().found_in_plan_cache);
        assert!(s1.is_idle(), "{}", s1.state_snapshot());
    }

    // u_other is unaffected and still hits its own cached plan.
    assert_eq!(
        execute_rows(&mut s2, p_other.stmt_id, int(2)),
        (vec!["two".to_owned()], true)
    );
    s1.drop_prepared_stmt(p_col.stmt_id).unwrap();
    s1.drop_prepared_stmt(p_const.stmt_id).unwrap();
    s2.drop_prepared_stmt(p_other.stmt_id).unwrap();
}

/// KillCancel paired with Session's SqlKiller wakes on kill and never spuriously wakes on reset;
/// Session::restore detaches trackers without clearing an in-flight SqlKiller signal.
#[test]
fn kill_cancel_and_restore_preserve_in_flight_signal() {
    use tidb_memory::sqlkiller::QueryInterrupted;
    use tidb_memory::tracker::{LabelForSQLText, new_tracker};

    let store = MockStore::new(10);
    let mut s = session(&store);
    let cp = s.checkpoint();
    let cancel = s.kill_cancel();
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();

    rt.block_on(async {
        let c1 = cancel.clone();
        // Resetting when signal is 0 must NOT spuriously resolve cancelled().
        s.sql_killer().reset();
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(20), c1.cancelled())
                .await
                .is_err(),
            "reset must not trigger KillCancel"
        );

        // Sending a kill signal wakes KillCancel.
        let killer = s.sql_killer();
        let wake = tokio::spawn(async move { c1.cancelled().await });
        tokio::task::yield_now().await;
        killer.send_kill_signal(QueryInterrupted);
        tokio::time::timeout(std::time::Duration::from_secs(1), wake)
            .await
            .expect("KillCancel should wake")
            .unwrap();
    });

    // Attach a parent tracker to a fresh StatementContext and set a kill signal, then restore().
    let parent = new_tracker(LabelForSQLText, -1);
    let child = new_tracker(LabelForSQLText, -1);
    child.attach_to(&parent).unwrap();
    child.consume(512).unwrap();
    let mut sc = tidb_sessionctx::stmtctx::new_stmt_ctx();
    sc.mem_tracker = Some(child);
    s.vars_mut().set_stmt_ctx(Arc::new(sc));
    s.sql_killer().send_kill_signal(QueryInterrupted);

    s.restore(cp).unwrap();
    assert_eq!(
        s.sql_killer().get_kill_signal(),
        QueryInterrupted,
        "restore must NOT clear an in-flight kill signal"
    );
    assert_eq!(
        parent.get_children_for_test().len(),
        0,
        "restore must detach aborted tracker from parent"
    );

    // Also verify with the real persistent `vars.mem_root` via `reset_context_of_stmt` + `restore()`.
    s.sql_killer().reset();
    let cp2 = s.checkpoint();
    let sel = parse("SELECT 1");
    tidb_executor::select::reset_context_of_stmt(s.core_mut(), &sel, "SELECT 1").unwrap();
    assert_eq!(
        s.vars().mem_root.get_children_for_test().len(),
        1,
        "reset_context_of_stmt must attach sc.mem_tracker to vars.mem_root"
    );
    s.sql_killer().send_kill_signal(QueryInterrupted);
    s.restore(cp2).unwrap();
    assert_eq!(
        s.sql_killer().get_kill_signal(),
        QueryInterrupted,
        "restore must preserve in-flight kill signal when detaching from vars.mem_root"
    );
    assert!(
        s.vars().mem_root.get_children_for_test().is_empty(),
        "restore must detach abandoned stmt_ctx from vars.mem_root"
    );
    s.sql_killer().reset();
}

#[test]
fn full_path_detach_on_close_early_error_and_session_close() {
    let store = MockStore::new(10);
    let mut s = session(&store);
    s.load_common_global_variables_if_needed().unwrap();

    // 1. Normal SELECT -> RecordSet -> CloseRecordSet detaches from mem_root.
    let rs = block_on(s.execute_stmt(parse("SELECT 1"), "SELECT 1"))
        .unwrap()
        .expect("result set");
    assert_eq!(s.vars().mem_root.get_children_for_test().len(), 1);
    block_on(rs.close(&mut s)).unwrap();
    assert!(s.vars().mem_root.get_children_for_test().is_empty());
    assert_eq!(s.vars().mem_root.bytes_consumed(), 0);

    // 2. Compile error (unknown table) detaches immediately via OnStmtEnd guard.
    let err = block_on(s.execute_stmt(
        parse("SELECT * FROM test.no_such_tbl"),
        "SELECT * FROM test.no_such_tbl",
    ));
    assert!(err.is_err());
    assert!(
        s.vars().mem_root.get_children_for_test().is_empty(),
        "compile error path must detach stmt tracker from mem_root"
    );

    // 3. Session::close() detaches an open statement cleanly.
    let _rs2 = block_on(s.execute_stmt(parse("SELECT 1"), "SELECT 1"))
        .unwrap()
        .expect("result set");
    assert_eq!(s.vars().mem_root.get_children_for_test().len(), 1);
    s.close();
    assert!(s.vars().mem_root.get_children_for_test().is_empty());
}

/// Serializes tests that observe or mutate process-wide OOM / temporary-storage globals
/// (`OOMAction`, `EnableTmpStorageOnOOM`, `temp_storage_path`, `GLOBAL_DISK_USAGE_TRACKER`).
static GLOBAL_OOM_TEST_LOCK: parking_lot::Mutex<()> = parking_lot::Mutex::new(());

/// Should-Fix #5: `reset_context_of_stmt` installs `PanicOnExceed` (killing with `8175`) for
/// `"CANCEL"` and lowercase `"cancel"`, and `LogOnExceed` (logging without killing) for `"LOG"`
/// and lowercase `"log"`.
#[test]
fn reset_context_of_stmt_oom_action_cancel_log_and_lowercase() {
    use std::sync::atomic::Ordering;

    let _guard = GLOBAL_OOM_TEST_LOCK.lock();

    let prev_oom = tidb_sessionctx::variable::tidb_vars::OOMAction.load();
    let store = MockStore::new(10);

    for (action_val, expect_cancel) in [
        ("CANCEL", true),
        ("cancel", true),
        ("LOG", false),
        ("log", false),
    ] {
        tidb_sessionctx::variable::tidb_vars::OOMAction.store(action_val.to_owned());
        let mut s = session(&store);
        s.set_domain_info_schema(sbtest_info_schema());
        s.load_common_global_variables_if_needed().unwrap();
        s.vars_mut().connection_id = 909;
        s.vars_mut().mem_quota_query = 1024;

        let stmt = parse("SELECT 1");
        tidb_executor::select::reset_context_of_stmt(s.core_mut(), &stmt, "SELECT 1").unwrap();
        assert_eq!(s.vars().mem_root.get_bytes_limit(), 1024);

        let stmt_tracker = s.vars().stmt_ctx().mem_tracker.clone().expect("attached");
        let consume_res = stmt_tracker.consume(4096);
        if expect_cancel {
            let err = consume_res.expect_err("CANCEL/cancel must return 8175");
            assert_eq!(err.code(), 8175, "action={action_val}: {err}");
            assert_eq!(
                s.core().sql_killer().get_kill_signal(),
                tidb_memory::sqlkiller::QueryMemoryExceeded,
                "action={action_val}"
            );
        } else {
            consume_res.expect("LOG/log must not cancel query");
            assert_eq!(
                s.core().sql_killer().get_kill_signal(),
                0,
                "action={action_val} must not set kill signal"
            );
        }
        s.vars().stmt_ctx().detach_mem_disk_tracker();
        assert!(s.vars().mem_root.get_children_for_test().is_empty());
        assert_eq!(s.core().sql_killer().conn_id.load(Ordering::SeqCst), 909);
    }

    tidb_sessionctx::variable::tidb_vars::OOMAction.store(prev_oom);
}

/// Must-Fix #1, #2 & Should-Fix #3 on the new stack:
/// - Production `prepare_txn_ctx` populates `TransactionContext.create_time` and exposes it via
///   `ProcessInfo.cur_txn_create_time` (including when idle in an open transaction).
/// - Compiled table-scan plans populate `ProcessInfo.stats_info` via `collect_plan_stats_version`.
/// - Binary `COM_STMT_EXECUTE` starts `ProcessInfo` with empty SQL before planning and updates to
///   unpacked SQL at execution start (resetting `pi.time` so planning time is not charged).
#[test]
fn new_stack_txn_create_time_stats_info_and_binary_exec_process_info() {
    use std::time::{Duration, SystemTime};
    use tidb_types::datum::new_int_datum;

    let store = MockStore::new(10);
    put_row(&store, 110, 1, 2, "one");

    let mut s = session(&store);
    s.set_domain_info_schema(sbtest_info_schema());
    s.load_common_global_variables_if_needed().unwrap();
    s.vars_mut().current_db = "test".to_owned();
    s.vars_mut().connection_id = 31415;
    s.vars_mut().command_value = u32::from(tidb_base::mysql::ComQuery);

    // 1. Real query on `sbtest1` populates both `cur_txn_create_time` and `stats_info`.
    let before = SystemTime::now() - Duration::from_secs(1);
    let rs = block_on(s.execute_stmt(
        parse("SELECT c FROM sbtest1 ORDER BY id"),
        "SELECT c FROM sbtest1 ORDER BY id",
    ))
    .unwrap()
    .expect("result set");
    let pi = s.core().show_process_info().expect("process info");
    assert!(
        pi.cur_txn_create_time.is_some_and(|t| t >= before),
        "expected production cur_txn_create_time, got {:?}",
        pi.cur_txn_create_time
    );
    assert!(
        pi.stats_info.contains("sbtest1:pseudo"),
        "expected stats_info with sbtest1:pseudo, got {:?}",
        pi.stats_info
    );
    block_on(rs.close(&mut s)).unwrap();

    // 2. Idle in an open transaction keeps `cur_txn_create_time` visible under ComSleep.
    s.vars_mut().set_in_txn(true);
    s.core_mut()
        .set_process_info("", SystemTime::now(), tidb_base::mysql::ComSleep, 0);
    let idle_pi = s.core().show_process_info().expect("idle process info");
    assert_eq!(idle_pi.command, tidb_base::mysql::ComSleep);
    assert_eq!(idle_pi.info, "");
    assert!(
        idle_pi.cur_txn_create_time.is_some(),
        "idle-in-txn session must retain cur_txn_create_time"
    );
    s.vars_mut().set_in_txn(false);

    // 3. Binary COM_STMT_EXECUTE: `execute_prepared_stmt` passes empty `text` before planning,
    //    then `ExecStmt::exec` sets the unpacked SQL text and resets `pi.time`.
    let prep = block_on(s.prepare_stmt("SELECT c FROM sbtest1 WHERE id = ? ORDER BY id")).unwrap();
    s.vars_mut().command_value = u32::from(tidb_base::mysql::ComStmtExecute);
    s.vars_mut().max_execution_time = 2500;
    let rs2 = block_on(s.execute_prepared_stmt(prep.stmt_id, vec![new_int_datum(1)]))
        .unwrap()
        .expect("result set");
    let exec_pi = s.core().show_process_info().expect("exec process info");
    assert_eq!(exec_pi.command, tidb_base::mysql::ComStmtExecute);
    assert_eq!(
        exec_pi.info,
        "SELECT c FROM sbtest1 WHERE id = ? ORDER BY id"
    );
    assert_eq!(exec_pi.max_execution_time, 2500);
    block_on(rs2.close(&mut s)).unwrap();
    s.drop_prepared_stmt(prep.stmt_id).unwrap();
}

/// #509 Step 2: `Session::prepare_stmt` (both table preloading and `PrepareExec::next`) respects
/// the session's `sql_mode` for every parser/lexer mode bit.
#[test]
fn prepare_stmt_and_execute_respect_session_sql_mode() {
    use tidb_base::mysql::{
        ModeANSIQuotes, ModeHighNotPrecedence, ModeIgnoreSpace, ModeNoBackslashEscapes,
        ModePipesAsConcat, ModeRealAsFloat, TypeDouble, TypeFloat, TypeVarString,
    };
    use tidb_types::datum::new_int_datum;

    let store = MockStore::new(10);
    put_row(&store, 110, 1, 2, "one");

    // 1. ANSI_QUOTES: quoted column & table identifiers resolve and execute against sbtest1.
    let mut s = session(&store);
    s.set_domain_info_schema(sbtest_info_schema());
    s.load_common_global_variables_if_needed().unwrap();
    s.vars_mut().current_db = "test".to_owned();
    s.vars_mut().sql_mode = ModeANSIQuotes.0;
    let info = block_on(s.prepare_stmt(r#"SELECT "c" FROM "sbtest1" WHERE "id" = ?"#)).unwrap();
    assert_eq!(info.fields[0].column_name.o, "c");
    let mut rs = block_on(s.execute_prepared_stmt(info.stmt_id, vec![new_int_datum(1)]))
        .unwrap()
        .expect("result set");
    let mut chk = rs.new_chunk().unwrap();
    block_on(rs.next(&mut s, &mut chk)).unwrap();
    assert_eq!(chk.num_rows(), 1);
    assert_eq!(chk.get_row(0).get_string(0), b"one");
    block_on(rs.close(&mut s)).unwrap();
    s.drop_prepared_stmt(info.stmt_id).unwrap();

    // 2. REAL_AS_FLOAT: `CAST(? AS REAL)` produces `TypeFloat` vs `TypeDouble` under default mode.
    s.vars_mut().sql_mode = 0;
    let def_real = block_on(s.prepare_stmt("SELECT CAST(? AS REAL)")).unwrap();
    assert_eq!(def_real.fields[0].column_type.get_type(), TypeDouble);
    s.drop_prepared_stmt(def_real.stmt_id).unwrap();

    s.vars_mut().sql_mode = ModeRealAsFloat.0;
    let flt_real = block_on(s.prepare_stmt("SELECT CAST(? AS REAL)")).unwrap();
    assert_eq!(flt_real.fields[0].column_type.get_type(), TypeFloat);
    s.drop_prepared_stmt(flt_real.stmt_id).unwrap();

    // 3. IGNORE_SPACE: `CAST (? AS CHAR)` fails with syntax error 1064 without IGNORE_SPACE and
    //    succeeds with it.
    s.vars_mut().sql_mode = 0;
    let err = block_on(s.prepare_stmt("SELECT CAST (? AS CHAR)"))
        .err()
        .unwrap();
    assert_eq!(err.code(), tidb_base::errno::ErrParse as isize, "{err}");

    s.vars_mut().sql_mode = ModeIgnoreSpace.0;
    let ign = block_on(s.prepare_stmt("SELECT CAST (? AS CHAR)")).unwrap();
    assert_eq!(ign.fields[0].column_type.get_type(), TypeVarString);
    s.drop_prepared_stmt(ign.stmt_id).unwrap();

    // 4. HIGH_NOT_PRECEDENCE, NO_BACKSLASH_ESCAPES, PIPES_AS_CONCAT during prepare & execute.
    s.vars_mut().sql_mode = ModeHighNotPrecedence.0;
    let high_not = block_on(s.prepare_stmt("SELECT NOT ? BETWEEN -5 AND 5")).unwrap();
    let mut rs = block_on(s.execute_prepared_stmt(high_not.stmt_id, vec![new_int_datum(1)]))
        .unwrap()
        .expect("result set");
    assert_eq!(drain(&mut s, &mut rs), vec![1]);
    block_on(rs.close(&mut s)).unwrap();
    s.drop_prepared_stmt(high_not.stmt_id).unwrap();

    s.vars_mut().sql_mode = ModeNoBackslashEscapes.0;
    let nbe = block_on(s.prepare_stmt(r"SELECT '\n'")).unwrap();
    let mut rs = block_on(s.execute_prepared_stmt(nbe.stmt_id, vec![]))
        .unwrap()
        .expect("result set");
    let mut chk = rs.new_chunk().unwrap();
    block_on(rs.next(&mut s, &mut chk)).unwrap();
    assert_eq!(chk.get_row(0).get_string(0), br"\n");
    block_on(rs.close(&mut s)).unwrap();
    s.drop_prepared_stmt(nbe.stmt_id).unwrap();

    s.vars_mut().sql_mode = ModePipesAsConcat.0;
    let concat = block_on(s.prepare_stmt("SELECT 'a' || 'b'")).unwrap();
    let mut rs = block_on(s.execute_prepared_stmt(concat.stmt_id, vec![]))
        .unwrap()
        .expect("result set");
    let mut chk = rs.new_chunk().unwrap();
    block_on(rs.next(&mut s, &mut chk)).unwrap();
    assert_eq!(chk.get_row(0).get_string(0), b"ab");
    block_on(rs.close(&mut s)).unwrap();
    s.drop_prepared_stmt(concat.stmt_id).unwrap();
}

#[test]
fn session_core_forwards_live_ddl_owner_fn_to_table_reader_context() {
    use std::sync::atomic::{AtomicU64, Ordering};
    use tidb_executor::glue::SessionContext as _;
    use tidb_executor::table_reader::new_table_reader_executor_context;

    let store = MockStore::new(1);
    let mut s = session(&store);
    assert!(s.core.get_ddl_owner_fn().is_none());
    let ctx_before = new_table_reader_executor_context(&s.core).unwrap();
    assert!(ctx_before.get_ddl_owner.is_none());

    let owner_id = Arc::new(AtomicU64::new(42));
    let owner_id_cb = Arc::clone(&owner_id);
    s.set_ddl_owner_fn(Some(Arc::new(move |_ctx| {
        Ok(owner_id_cb.load(Ordering::SeqCst))
    })));

    let ctx_after = new_table_reader_executor_context(&s.core).unwrap();
    let cb = ctx_after
        .get_ddl_owner
        .expect("table_reader context must receive live GetDDLOwnerFn");
    let kv_ctx = tidb_kv::Context::background();
    assert_eq!(cb(&kv_ctx).unwrap(), 42);

    owner_id.store(99, Ordering::SeqCst);
    assert_eq!(cb(&kv_ctx).unwrap(), 99);
}

#[test]
fn set_collation_sets_charset_and_collation_and_rejects_unknown_id() {
    let store = MockStore::new(10);
    let mut s = session(&store);

    // Valid collations update character_set_{client,connection,results} and collation_connection.
    for (co_id, expected_cs, expected_co) in [
        (45, "utf8mb4", "utf8mb4_general_ci"),
        (46, "utf8mb4", "utf8mb4_bin"),
        (33, "utf8", "utf8_general_ci"),
        (47, "latin1", "latin1_bin"),
        (63, "binary", "binary"),
    ] {
        s.set_collation(co_id).unwrap();
        assert_eq!(
            s.vars_mut()
                .get_session_or_global_system_var("character_set_client")
                .unwrap(),
            expected_cs,
            "co_id={co_id}"
        );
        assert_eq!(
            s.vars_mut()
                .get_session_or_global_system_var("character_set_connection")
                .unwrap(),
            expected_cs,
            "co_id={co_id}"
        );
        assert_eq!(
            s.vars_mut()
                .get_session_or_global_system_var("character_set_results")
                .unwrap(),
            expected_cs,
            "co_id={co_id}"
        );
        assert_eq!(
            s.vars_mut()
                .get_session_or_global_system_var("collation_connection")
                .unwrap(),
            expected_co,
            "co_id={co_id}"
        );
    }

    // Unknown collation ID returns Go's "Unknown collation id <id>" error.
    let err = s.set_collation(99_999).expect_err("unknown collation ID");
    assert!(
        err.to_string().contains("Unknown collation id 99999"),
        "unexpected error: {err}"
    );
}

#[test]
fn on_stmt_error_for_next_action_and_retry_path_wire_to_txn_manager() {
    use tidb_sessiontxn::{
        EnterNewTxnRequest, EnterNewTxnType, StmtErrorAction, StmtErrorHandlePoint,
    };

    let store = MockStore::new(10);
    let mut s = session(&store);
    s.vars_mut()
        .set_system_var("tidb_skip_isolation_level_check", "1")
        .unwrap();
    s.vars_mut()
        .set_system_var("transaction_isolation", "READ-COMMITTED")
        .unwrap();
    let req = EnterNewTxnRequest {
        tp: EnterNewTxnType::EnterNewTxnDefault,
        provider: None,
        txn_mode: "PESSIMISTIC".to_owned(),
        causal_consistency_only: false,
        stale_read_ts: 0,
    };
    block_on(s.core.txn_manager.enter_new_txn(&mut s.core.sctx, req)).unwrap();

    // Non-RC-check_ts or non-conflict error -> StmtActionNoIdea.
    let (action, res) = s.on_stmt_error_for_next_action(
        StmtErrorHandlePoint::StmtErrAfterQuery,
        tidb_kv::error::ErrWriteConflict.clone(),
    );
    assert_eq!(action, StmtErrorAction::StmtActionNoIdea);
    assert!(res.is_ok());

    // RC read with rc_check_ts = true and ErrWriteConflict -> StmtActionRetryReady.
    s.vars_mut().stmt_ctx_mut().rc_check_ts = true;
    let (action, res) = s.on_stmt_error_for_next_action(
        StmtErrorHandlePoint::StmtErrAfterQuery,
        tidb_kv::error::ErrWriteConflict.clone(),
    );
    assert_eq!(action, StmtErrorAction::StmtActionRetryReady);
    assert!(res.is_ok());

    // When RetryInfo.retrying == true, on_txn_manager_stmt_start_or_retry invokes OnStmtRetry
    // (which does not record a new "stmt start" event).
    let stmt = tidb_parser::parse("SELECT 1", &tidb_parser::ParseOptions::default())
        .unwrap()
        .stmts
        .pop()
        .unwrap();
    let events_before = s.core.txn_manager.events.as_ref().map_or(0, Vec::len);
    s.vars_mut().state.retry_info.retrying = true;
    s.core.on_txn_manager_stmt_start_or_retry(&stmt).unwrap();
    assert_eq!(
        s.core.txn_manager.events.as_ref().map_or(0, Vec::len),
        events_before
    );
    s.vars_mut().state.retry_info.retrying = false;
    s.core.rollback_txn();
}

#[test]
fn execute_prepared_stmt_binary_uses_current_type_ctx_and_keeps_truncation_warning() {
    use tidb_expression::param::BinaryParam;

    let store = MockStore::new(10);
    let mut s = session(&store);
    s.set_domain_info_schema(sbtest_info_schema());
    s.load_common_global_variables_if_needed().unwrap();

    // Prepare `SELECT ?`, then reset context with a non-SELECT (`SHOW VARIABLES`) whose
    // `reset_context_of_stmt` sets `ignore_truncate_err = true` (leaving `truncate_as_warning = false`)
    // and attach a stale warning to prove `reset_context_of_stmt` runs before `exec_binary_param`.
    let info = block_on(s.prepare_stmt("SELECT ?")).unwrap();
    let show_stmt = tidb_parser::parse("SHOW VARIABLES", &tidb_parser::ParseOptions::default())
        .unwrap()
        .stmts
        .pop()
        .unwrap();
    tidb_executor::select::reset_context_of_stmt(s.core_mut(), &show_stmt, "SHOW VARIABLES")
        .unwrap();
    s.vars_mut()
        .stmt_ctx()
        .append_warning(tidb_base::errors::new("stale warning"));
    assert!(!s.vars().stmt_ctx().type_flags().truncate_as_warning());
    assert!(s.vars().stmt_ctx().type_flags().ignore_truncate_err());

    let over_precise = format!("0.{}", "1".repeat(90)).into_bytes();
    let bin = vec![BinaryParam {
        tp: tidb_base::mysql::TypeNewDecimal,
        is_unsigned: false,
        is_null: false,
        val: over_precise,
    }];
    let rs = block_on(s.execute_prepared_stmt_binary(info.stmt_id, bin))
        .unwrap()
        .expect("result set");
    assert!(s.vars().stmt_ctx().type_flags().truncate_as_warning());
    let warns = s.vars().stmt_ctx().get_warnings();
    assert!(
        warns
            .iter()
            .all(|w| !w.err.to_string().contains("stale warning")),
        "reset_context_of_stmt must clear prior statement warnings: {warns:?}"
    );
    assert_eq!(
        warns[0].err.code(),
        tidb_base::mysql::WarnDataTruncated as isize,
        "expected ExecBinaryParam WarnDataTruncated (1265), got: {warns:?}"
    );
    block_on(rs.close(&mut s)).unwrap();
    s.drop_prepared_stmt(info.stmt_id).unwrap();
}

/// Named text `PREPARE` (e.g. `SET SESSION_STATES` restoring UTF-8 `StmtText`) passes
/// `need_reset = false` so `PrepareExec` parses with UTF-8 `charset_client` rather than
/// double-decoding under the connection's `character_set_client` (Go `prepared.go:97-105`),
/// whereas binary `COM_STMT_PREPARE` (`prepare_stmt_bytes`) uses `need_reset = true` and
/// applies `character_set_client = "gbk"` strictly.
#[test]
fn prepare_named_stmt_uses_utf8_client_under_gbk_session() {
    let store = MockStore::new(10);
    let mut s = session(&store);
    s.set_domain_info_schema(sbtest_info_schema());
    s.load_common_global_variables_if_needed().unwrap();
    s.vars_mut()
        .set_system_var("sql_mode", "STRICT_TRANS_TABLES")
        .unwrap();
    s.vars_mut()
        .set_system_var("character_set_client", "gbk")
        .unwrap();
    s.vars_mut()
        .set_system_var("character_set_connection", "gbk")
        .unwrap();
    s.vars_mut()
        .set_system_var("collation_connection", "gbk_chinese_ci")
        .unwrap();

    // UTF-8 '乗' is 3 bytes (0xE4 0xB9 0x97): invalid as raw GBK, valid as already-decoded UTF-8.
    let utf8_sql = "SELECT '乗'";
    let err = block_on(s.prepare_stmt_bytes(utf8_sql.as_bytes())).unwrap_err();
    assert_eq!(
        err.code(),
        1300,
        "binary COM_STMT_PREPARE under strict gbk must reject UTF-8 bytes with 1300, got {err}"
    );

    // Also attach a stale warning to confirm `need_reset = false` does not invoke ResetContextOfStmt.
    s.vars_mut()
        .stmt_ctx()
        .append_warning(tidb_base::errors::new("keep-me"));
    let named = block_on(s.prepare_named_stmt("s_utf8", utf8_sql))
        .expect("named prepare must parse UTF-8 StmtText even when character_set_client=gbk");
    assert!(
        s.vars()
            .stmt_ctx()
            .get_warnings()
            .iter()
            .any(|w| w.err.to_string().contains("keep-me")),
        "named prepare (need_reset=false) must not run ResetContextOfStmt"
    );
    s.drop_prepared_stmt(named.stmt_id).unwrap();
}

/// #685 / #612 (I1): `StatementContext`, its `mem_tracker`/`disk_tracker`, `RuntimeStatsColl`,
/// `PlanCacheTracker`/`RangeFallbackHandler`, `SyncExecDetails`, and `mem_root` OOM actions
/// are reused in place via ping-pong caching when unshared, reset completely with zero field
/// leakage across statements, and cleanly fall back to fresh allocations whenever any external
/// holder (`ProcessInfo`, `StmtCheckpoint`, `could_retry`, cursor, or tracker clone) retains
/// a reference.
#[test]
fn i1_stmt_ctx_and_trackers_reuse_in_place_and_fallback_when_shared() {
    let store = MockStore::new(10);
    let mut s = session(&store);
    s.set_domain_info_schema(sbtest_info_schema());
    s.load_common_global_variables_if_needed().unwrap();
    s.vars_mut().connection_id = 4242;
    s.vars_mut().mem_quota_query = 1024 * 1024;
    let stmt = parse("SELECT 1");

    // Statement 1: installs slot A (fresh), populates dirty state across fields/trackers/handlers.
    reset_context_of_stmt(s.core_mut(), &stmt, "SELECT 1 /* stmt1 */").unwrap();
    let sc1_ptr = Arc::as_ptr(&s.vars().stmt_ctx_arc());
    let mem1_ptr = Arc::as_ptr(s.vars().stmt_ctx().mem_tracker.as_ref().unwrap());
    let disk1_ptr = Arc::as_ptr(s.vars().stmt_ctx().disk_tracker.as_ref().unwrap());
    let rsc1_ptr = s
        .vars()
        .stmt_ctx()
        .runtime_stats_coll
        .as_ref()
        .map(Arc::as_ptr);
    let pct1_ptr = Arc::as_ptr(&s.vars().stmt_ctx().plan_cache_tracker);
    let rfh1_ptr = Arc::as_ptr(&s.vars().stmt_ctx().range_fallback_handler);
    let sed1_ptr = Arc::as_ptr(&s.vars().stmt_ctx().sync_exec_details);
    {
        let sc = s.vars().stmt_ctx();
        sc.append_warning(tidb_base::errors::new("w1"));
        sc.append_extra_warning(tidb_base::errors::new("ew1"));
        sc.plan_cache_tracker.enable_plan_cache();
        sc.plan_cache_tracker.set_skip_plan_cache("reason1");
        sc.range_fallback_handler.record_range_fallback(128);
        sc.sync_exec_details.merge_exec_details(
            Some(&tidb_execdetails::execdetails::ExecDetails {
                request_count: 7,
                ..Default::default()
            }),
            None,
        );
        let _ = sc.get_used_stats_info(true);
        sc.mem_tracker.as_ref().unwrap().consume(256).unwrap();
    }
    s.vars().stmt_ctx().detach_mem_disk_tracker();

    // Statement 2: installs slot B (ping-pong partner of slot A; slot A moves to spare cache).
    reset_context_of_stmt(s.core_mut(), &stmt, "SELECT 1 /* stmt2 */").unwrap();
    let sc2_ptr = Arc::as_ptr(&s.vars().stmt_ctx_arc());
    assert_ne!(sc1_ptr, sc2_ptr, "consecutive statements must ping-pong");
    s.vars().stmt_ctx().detach_mem_disk_tracker();

    // Statement 3: reuses slot A in place (same Arc pointers, zero field leakage).
    reset_context_of_stmt(s.core_mut(), &stmt, "SELECT 1 /* stmt3 */").unwrap();
    let sc3_arc = s.vars().stmt_ctx_arc();
    assert_eq!(
        Arc::as_ptr(&sc3_arc),
        sc1_ptr,
        "slot A StatementContext must be reused in place"
    );
    assert_eq!(
        Arc::as_ptr(sc3_arc.mem_tracker.as_ref().unwrap()),
        mem1_ptr,
        "mem_tracker must be reused in place"
    );
    assert_eq!(
        Arc::as_ptr(sc3_arc.disk_tracker.as_ref().unwrap()),
        disk1_ptr,
        "disk_tracker must be reused in place"
    );
    assert_eq!(
        sc3_arc.runtime_stats_coll.as_ref().map(Arc::as_ptr),
        rsc1_ptr,
        "RuntimeStatsColl must be reused in place"
    );
    assert_eq!(
        Arc::as_ptr(&sc3_arc.plan_cache_tracker),
        pct1_ptr,
        "PlanCacheTracker must be reused in place"
    );
    assert_eq!(
        Arc::as_ptr(&sc3_arc.range_fallback_handler),
        rfh1_ptr,
        "RangeFallbackHandler must be reused in place"
    );
    assert_eq!(
        Arc::as_ptr(&sc3_arc.sync_exec_details),
        sed1_ptr,
        "SyncExecDetails must be reused in place"
    );
    // Verify every dirty field from Statement 1 was cleared.
    assert_eq!(sc3_arc.original_sql, "SELECT 1 /* stmt3 */");
    assert!(sc3_arc.get_warnings().is_empty());
    assert!(sc3_arc.get_extra_warnings().is_empty());
    assert!(
        sc3_arc
            .plan_cache_tracker
            .plan_cache_unqualified()
            .is_empty()
    );
    assert_eq!(sc3_arc.get_exec_details().request_count, 0);
    assert!(sc3_arc.get_used_stats_info(false).is_none());
    assert_eq!(sc3_arc.mem_tracker.as_ref().unwrap().bytes_consumed(), 0);
    assert_eq!(sc3_arc.mem_tracker.as_ref().unwrap().max_consumed(), 0);
    // One-shot RangeFallbackHandler must fire again on the reused StatementContext.
    sc3_arc.range_fallback_handler.record_range_fallback(256);
    assert_eq!(
        sc3_arc.get_warnings().len(),
        1,
        "reused RangeFallbackHandler must re-arm its one-shot warning"
    );
    drop(sc3_arc);
    s.vars().stmt_ctx().detach_mem_disk_tracker();

    // Statement 4: while an external holder (e.g. ProcessInfo / StmtCheckpoint) holds slot A,
    // slot B is installed on stmt 4, then stmt 5 must NOT mutate the held slot A and must
    // allocate a fresh StatementContext.
    let held_sc = s.vars().stmt_ctx_arc();
    let held_sql = held_sc.original_sql.clone();
    reset_context_of_stmt(s.core_mut(), &stmt, "SELECT 1 /* stmt4 */").unwrap();
    s.vars().stmt_ctx().detach_mem_disk_tracker();
    reset_context_of_stmt(s.core_mut(), &stmt, "SELECT 1 /* stmt5 */").unwrap();
    assert_ne!(
        Arc::as_ptr(&s.vars().stmt_ctx_arc()),
        Arc::as_ptr(&held_sc),
        "held StatementContext must not be reused while external ref exists"
    );
    assert_eq!(
        held_sc.original_sql, held_sql,
        "held StatementContext snapshot must stay untouched"
    );
    drop(held_sc);
    s.vars().stmt_ctx().detach_mem_disk_tracker();

    // Holding a clone of `mem_tracker` forces a fresh Tracker on reuse without mutating the held one.
    let held_tracker = Arc::clone(s.vars().stmt_ctx().mem_tracker.as_ref().unwrap());
    reset_context_of_stmt(s.core_mut(), &stmt, "SELECT 1 /* stmt6 */").unwrap();
    s.vars().stmt_ctx().detach_mem_disk_tracker();
    reset_context_of_stmt(s.core_mut(), &stmt, "SELECT 1 /* stmt7 */").unwrap();
    assert_ne!(
        Arc::as_ptr(s.vars().stmt_ctx().mem_tracker.as_ref().unwrap()),
        Arc::as_ptr(&held_tracker),
        "held mem_tracker must not be reused while external ref exists"
    );
    drop(held_tracker);
    s.vars().stmt_ctx().detach_mem_disk_tracker();
}

/// VS2-09: end-to-end explicit read-only transactions (`BEGIN`, `START TRANSACTION [READ ONLY]`,
/// `COMMIT`, `ROLLBACK`), both text (`COM_QUERY`) and prepared (`COM_STMT_PREPARE` /
/// `COM_STMT_EXECUTE`), optimistic & default pessimistic modes (`adapter.rs` fix), `Fix49736`
/// plan-cache non-caching, `autocommit=0` lazy activation, RR vs Pessimistic RC read timestamps,
/// nested `BEGIN`, `SERVER_STATUS_IN_TRANS` 0->1->0, `@@tidb_current_ts`, `@@tidb_last_txn_info`,
/// `Session::txn_info()`, `Session::check_txn_aborted()`, 1792 writes & locking reads, and
/// `ROLLBACK TO SAVEPOINT` write fence.
#[test]
fn vs2_09_explicit_ro_txn_text_prepared_rr_rc_autocommit_and_invariants() {
    use tidb_base::mysql::{
        ErrCantExecuteInReadOnlyTransaction, ServerStatusAutocommit, ServerStatusInTrans,
    };
    use tidb_planner::core::plan_cache_instance::new_instance_plan_cache;
    use tidb_types::datum::new_int_datum;

    let store = MockStore::new(10);
    put_row(&store, 110, 1, 2, "one");
    put_row(&store, 110, 2, 2, "two");

    // Helper: execute a SELECT and return its single row's first column as UTF-8 string.
    let read_one_str = |s: &mut Session, sql: &str| -> String {
        let mut rs = block_on(s.execute_stmt(parse(sql), sql))
            .unwrap_or_else(|e| panic!("{sql} failed: {e}"))
            .expect("result set");
        let mut chk = rs.new_chunk().unwrap();
        block_on(rs.next(s, &mut chk)).unwrap();
        let val = String::from_utf8(chk.get_row(0).get_string(0).to_vec()).unwrap();
        block_on(rs.close(s)).unwrap();
        val
    };

    // 1. Default Pessimistic mode + Optimistic mode: text & prepared BEGIN/SELECT/COMMIT/ROLLBACK.
    let _plan_cache_globals = lock_plan_cache_key_globals_read();
    for txn_mode in ["PESSIMISTIC", "OPTIMISTIC"] {
        let mut s = session(&store);
        s.set_domain_info_schema(sbtest_info_schema());
        let ipc = Arc::new(new_instance_plan_cache(64 << 20, 128 << 20));
        s.set_instance_plan_cache(Some(Arc::clone(&ipc) as _));
        s.load_common_global_variables_if_needed().unwrap();
        s.vars_mut().current_db = "test".to_owned();
        s.vars_mut().connection_id = 42;
        s.vars_mut().txn_mode = txn_mode.to_owned();
        s.vars_mut().enable_prepared_plan_cache = true;
        s.vars_mut().last_txn_info = "{\"start_ts\":77}".to_owned();

        // Prepare BEGIN, COMMIT, ROLLBACK, and SELECT.
        let p_begin = block_on(s.prepare_stmt("BEGIN")).unwrap();
        let p_commit = block_on(s.prepare_stmt("COMMIT")).unwrap();
        let p_rollback = block_on(s.prepare_stmt("ROLLBACK")).unwrap();
        let p_sel = block_on(s.prepare_stmt("SELECT c FROM sbtest1 WHERE id = ?")).unwrap();
        assert_eq!(p_begin.param_count, 0);
        assert!(
            p_begin.fields.is_empty(),
            "PREPARE BEGIN must return 0 cols"
        );
        assert!(
            p_commit.fields.is_empty(),
            "PREPARE COMMIT must return 0 cols"
        );
        assert!(
            p_rollback.fields.is_empty(),
            "PREPARE ROLLBACK must return 0 cols"
        );

        assert_eq!(s.vars().status() & ServerStatusInTrans, 0);
        assert!(s.txn_info().is_none());

        // Execute prepared BEGIN.
        assert!(
            block_on(s.execute_prepared_stmt(p_begin.stmt_id, vec![]))
                .unwrap()
                .is_none()
        );
        assert!(!s.vars().found_in_plan_cache, "@@last_plan_from_cache == 0");
        assert_ne!(s.vars().status() & ServerStatusInTrans, 0);
        assert!(s.vars().in_txn());
        assert!(s.vars().state.txn_ctx.create_time.is_some());
        let start_ts = s.vars().state.txn_ctx.start_ts;
        assert!(start_ts > 0);
        assert_eq!(
            read_one_str(&mut s, "SELECT @@tidb_current_ts"),
            start_ts.to_string()
        );
        assert_eq!(
            read_one_str(&mut s, "SELECT @@tidb_last_txn_info"),
            "{\"start_ts\":77}"
        );

        // Execute prepared SELECT twice inside RR / Optimistic txn -> reuses exact start_ts.
        for id in [1i64, 2i64] {
            let mut rs = block_on(s.execute_prepared_stmt(p_sel.stmt_id, vec![new_int_datum(id)]))
                .unwrap()
                .expect("result set");
            let mut chk = rs.new_chunk().unwrap();
            block_on(rs.next(&mut s, &mut chk)).unwrap();
            assert_eq!(chk.num_rows(), 1);
            block_on(rs.close(&mut s)).unwrap();
            assert_eq!(s.vars().state.txn_ctx.start_ts, start_ts);
        }

        // Session::txn_info() returns populated TxnInfo with ProcessInfo & RelatedTableForMDL.
        let ti = s.txn_info().expect("active TxnInfo");
        assert_eq!(ti.start_ts, start_ts);
        let pi = ti.process_info.expect("TxnProcessInfo");
        assert_eq!(pi.connection_id, 42);
        assert_eq!(pi.current_db, "test");

        // Writes & locking reads inside read-only txn return 1792 without ending the txn.
        for bad_sql in [
            "INSERT INTO sbtest1 VALUES (9, 9, 'x', 'y')",
            "UPDATE sbtest1 SET k = 1 WHERE id = 1",
            "DELETE FROM sbtest1 WHERE id = 1",
            "SELECT c FROM sbtest1 WHERE id = 1 FOR UPDATE",
            "SELECT c FROM sbtest1 WHERE id = 1 LOCK IN SHARE MODE",
        ] {
            let err = block_on(s.execute_stmt(parse(bad_sql), bad_sql))
                .err()
                .unwrap_or_else(|| panic!("{bad_sql} must fail with 1792"));
            assert_eq!(
                err.code(),
                ErrCantExecuteInReadOnlyTransaction as isize,
                "mode={txn_mode} {bad_sql}: {err}"
            );
            assert!(s.vars().in_txn(), "1792 must not end active txn");
            assert_eq!(s.vars().state.txn_ctx.start_ts, start_ts);
        }

        // Nested BEGIN commits old txn and starts a brand new txn with a newer start_ts.
        assert!(
            block_on(s.execute_stmt(parse("BEGIN"), "BEGIN"))
                .unwrap()
                .is_none()
        );
        let start_ts2 = s.vars().state.txn_ctx.start_ts;
        assert!(
            start_ts2 > start_ts,
            "nested BEGIN must allocate fresh start_ts: {start_ts2} vs {start_ts}"
        );
        assert!(s.vars().in_txn());

        // Execute prepared COMMIT (works in both optimistic and pessimistic modes!).
        assert!(
            block_on(s.execute_prepared_stmt(p_commit.stmt_id, vec![]))
                .unwrap()
                .is_none()
        );
        assert!(!s.vars().in_txn());
        assert_eq!(s.vars().status() & ServerStatusInTrans, 0);
        assert!(!s.vars().found_in_plan_cache);
        assert!(s.txn_info().is_none());
        assert_eq!(read_one_str(&mut s, "SELECT @@tidb_current_ts"), "0");

        // Prepared BEGIN + prepared ROLLBACK.
        assert!(
            block_on(s.execute_prepared_stmt(p_begin.stmt_id, vec![]))
                .unwrap()
                .is_none()
        );
        assert!(s.vars().in_txn());
        let rb_err = block_on(s.execute_stmt(parse("ROLLBACK TO sp1"), "ROLLBACK TO sp1"))
            .err()
            .expect("ROLLBACK TO SAVEPOINT must hit write fence");
        assert_eq!(blocked_by(&rb_err), Some("X"), "{rb_err}");
        assert!(
            s.vars().in_txn(),
            "failed savepoint must preserve active txn"
        );

        assert!(
            block_on(s.execute_prepared_stmt(p_rollback.stmt_id, vec![]))
                .unwrap()
                .is_none()
        );
        assert!(!s.vars().in_txn());
        assert_eq!(s.vars().status() & ServerStatusInTrans, 0);
        assert!(!s.vars().found_in_plan_cache);

        // Fix49736 enabled: Simple still never enters instance plan cache & @@last_plan_from_cache == 0.
        s.vars_mut()
            .state
            .optimizer_fix_control
            .insert(tidb_planner::util::fixcontrol::Fix49736, "ON".to_owned());
        let p_begin_fix = block_on(s.prepare_stmt("BEGIN")).unwrap();
        let p_commit_fix = block_on(s.prepare_stmt("COMMIT")).unwrap();
        let before_entries = ipc.values().len();
        block_on(s.execute_prepared_stmt(p_begin_fix.stmt_id, vec![])).unwrap();
        assert!(!s.vars().found_in_plan_cache);
        block_on(s.execute_prepared_stmt(p_commit_fix.stmt_id, vec![])).unwrap();
        assert!(!s.vars().found_in_plan_cache);
        assert_eq!(
            ipc.values().len(),
            before_entries,
            "Simple plans must never be inserted into instance plan cache under Fix49736"
        );

        s.drop_prepared_stmt(p_begin.stmt_id).unwrap();
        s.drop_prepared_stmt(p_commit.stmt_id).unwrap();
        s.drop_prepared_stmt(p_rollback.stmt_id).unwrap();
        s.drop_prepared_stmt(p_sel.stmt_id).unwrap();
        s.drop_prepared_stmt(p_begin_fix.stmt_id).unwrap();
        s.drop_prepared_stmt(p_commit_fix.stmt_id).unwrap();
    }

    // 2. START TRANSACTION READ ONLY + NoopFuncsMode (OFF -> error, WARN -> warning, ON -> clean).
    {
        let mut s = session(&store);
        s.set_domain_info_schema(sbtest_info_schema());
        s.load_common_global_variables_if_needed().unwrap();
        s.vars_mut().current_db = "test".to_owned();

        // OFF (0): rejected with ErrFunctionsNoopImpl (1235).
        s.vars_mut().noop_funcs_mode = tidb_sessionctx::variable::varsutil::OffInt;
        let err = block_on(s.execute_stmt(
            parse("START TRANSACTION READ ONLY"),
            "START TRANSACTION READ ONLY",
        ))
        .err()
        .expect("READ ONLY with NoopFuncsMode=OFF must error");
        assert_eq!(
            err.code(),
            tidb_base::mysql::ErrNotSupportedYet as isize,
            "{err}"
        );
        assert!(!s.vars().in_txn());

        // WARN (2): succeeds with warning.
        s.vars_mut().noop_funcs_mode = tidb_sessionctx::variable::varsutil::WarnInt;
        block_on(s.execute_stmt(
            parse("START TRANSACTION READ ONLY"),
            "START TRANSACTION READ ONLY",
        ))
        .unwrap();
        assert!(s.vars().in_txn());
        assert_eq!(s.vars().stmt_ctx().warning_count(), 1);
        block_on(s.execute_stmt(parse("COMMIT"), "COMMIT")).unwrap();

        // ON (1): succeeds with 0 warnings.
        s.vars_mut().noop_funcs_mode = tidb_sessionctx::variable::varsutil::OnInt;
        block_on(s.execute_stmt(
            parse("START TRANSACTION READ ONLY"),
            "START TRANSACTION READ ONLY",
        ))
        .unwrap();
        assert!(s.vars().in_txn());
        assert_eq!(s.vars().stmt_ctx().warning_count(), 0);
        block_on(s.execute_stmt(parse("COMMIT"), "COMMIT")).unwrap();
    }

    // 3. autocommit=0 lazy activation & Pessimistic RC fresh TSO per statement.
    {
        let mut s = session(&store);
        s.set_domain_info_schema(sbtest_info_schema());
        s.load_common_global_variables_if_needed().unwrap();
        s.vars_mut().current_db = "test".to_owned();
        s.vars_mut().txn_mode = "PESSIMISTIC".to_owned();
        s.vars_mut().set_status_flag(ServerStatusAutocommit, false);

        // SELECT 'ok' does not activate a lazy txn.
        assert_eq!(read_one_str(&mut s, "SELECT 'ok'"), "ok");
        assert!(!s.vars().in_txn());

        // First table read activates the txn lazily.
        assert_eq!(
            read_one_str(&mut s, "SELECT c FROM sbtest1 WHERE id = 1"),
            "one"
        );
        assert!(s.vars().in_txn());
        let ts1 = s.vars().state.txn_ctx.start_ts;
        assert!(ts1 > 0);
        // Second read in RR reuses the same start_ts.
        assert_eq!(
            read_one_str(&mut s, "SELECT c FROM sbtest1 WHERE id = 2"),
            "two"
        );
        assert_eq!(s.vars().state.txn_ctx.start_ts, ts1);
        block_on(s.execute_stmt(parse("COMMIT"), "COMMIT")).unwrap();
        assert!(!s.vars().in_txn());

        // Pessimistic RC: each statement inside BEGIN ... COMMIT fetches a fresh TSO.
        s.vars_mut().set_status_flag(ServerStatusAutocommit, true);
        s.vars_mut()
            .set_system_var("transaction_isolation", "READ-COMMITTED")
            .unwrap();
        block_on(s.execute_stmt(parse("BEGIN"), "BEGIN")).unwrap();
        let rc_start_ts = s.vars().state.txn_ctx.start_ts;
        assert_eq!(
            read_one_str(&mut s, "SELECT c FROM sbtest1 WHERE id = 1"),
            "one"
        );
        let stmt1_ts = s.vars().state.txn_ctx.get_for_update_ts();
        assert_eq!(
            read_one_str(&mut s, "SELECT c FROM sbtest1 WHERE id = 2"),
            "two"
        );
        let stmt2_ts = s.vars().state.txn_ctx.get_for_update_ts();
        assert!(
            stmt1_ts > rc_start_ts && stmt2_ts > stmt1_ts,
            "Pessimistic RC must advance stmt TSO: start={rc_start_ts} stmt1={stmt1_ts} stmt2={stmt2_ts}"
        );
        block_on(s.execute_stmt(parse("COMMIT"), "COMMIT")).unwrap();
    }

    // 4. Session::check_txn_aborted: lock_expire != 0 blocks SELECT with ErrLockExpire (8229),
    //    while allowing text and prepared COMMIT / ROLLBACK.
    {
        let mut s = session(&store);
        s.set_domain_info_schema(sbtest_info_schema());
        s.load_common_global_variables_if_needed().unwrap();
        s.vars_mut().current_db = "test".to_owned();
        let p_rollback = block_on(s.prepare_stmt("ROLLBACK")).unwrap();

        block_on(s.execute_stmt(parse("BEGIN"), "BEGIN")).unwrap();
        s.vars_mut().state.txn_ctx.lock_expire = 1;

        let err = block_on(s.execute_stmt(parse("SELECT 1"), "SELECT 1"))
            .err()
            .expect("SELECT must fail when lock_expire != 0");
        assert!(
            tidb_kv::error::ErrLockExpire.equal(&err),
            "expected ErrLockExpire (8229), got {err}"
        );
        // Prepared ROLLBACK is still allowed to end the aborted transaction.
        block_on(s.execute_prepared_stmt(p_rollback.stmt_id, vec![])).unwrap();
        assert!(!s.vars().in_txn());
        s.drop_prepared_stmt(p_rollback.stmt_id).unwrap();
    }
}

mod decode_sql_digests;
mod derived_table_results;
mod join_results;
mod non_prepared_plan_cache;
mod prepared_show;
mod sbtest_results;
mod table_sample_results;
mod window_results;

/// An equi-join on the primary key is planned as a merge join (pseudo statistics: both
/// sides are read in key order, D10.3) and now runs end-to-end on the new stack (D12.8
/// merge join executor over two `TableReaderExecutor`s, the second child built while the
/// first already shares the statement context), for an inner and a left outer join.
#[test]
fn join_on_the_primary_key_runs_as_a_merge_join() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let _enter = rt.enter();
    let store = MockStore::new(10);
    for id in 1..=10 {
        put_row(&store, 110, id, 2, &format!("c{id:02}"));
    }
    let mut s = sbtest_session(&store);
    for sql in [
        "SELECT s1.c, s2.c FROM sbtest1 s1 JOIN sbtest1 s2 ON s1.id = s2.id",
        "SELECT s1.c, s2.c FROM sbtest1 s1 LEFT JOIN sbtest1 s2 ON s1.id = s2.id",
    ] {
        let mut rs = block_on(s.execute_stmt(parse(sql), sql))
            .unwrap_or_else(|e| panic!("{sql}: {e}"))
            .expect("a result set");
        let mut chk = rs.new_chunk().unwrap();
        let mut got = Vec::new();
        loop {
            block_on(rs.next(&mut s, &mut chk)).unwrap();
            if chk.num_rows() == 0 {
                break;
            }
            for i in 0..chk.num_rows() {
                let row = chk.get_row(i);
                got.push((
                    String::from_utf8_lossy(row.get_string(0)).into_owned(),
                    String::from_utf8_lossy(row.get_string(1)).into_owned(),
                ));
            }
        }
        block_on(rs.close(&mut s)).unwrap();
        assert!(s.is_idle(), "{sql}: {}", s.state_snapshot());
        let want: Vec<_> = (1..=10)
            .map(|i| (format!("c{i:02}"), format!("c{i:02}")))
            .collect();
        assert_eq!(got, want, "{sql}");
        assert_eq!(s.vars().stmt_ctx().table_ids(), vec![110, 110], "{sql}");
    }
}

// ---------------------------------------------------------------- statements summary

/// Every row of a result, each value as its text (`NULL` for a null).
fn drain_text(s: &mut Session, rs: &mut crate::ExecStmtResult) -> Vec<Vec<String>> {
    let types: Vec<_> = rs
        .fields(s)
        .unwrap()
        .into_iter()
        .map(|f| f.column_type)
        .collect();
    let mut out = Vec::new();
    let mut chk = rs.new_chunk().unwrap();
    loop {
        block_on(rs.next(s, &mut chk)).unwrap();
        if chk.num_rows() == 0 {
            return out;
        }
        for i in 0..chk.num_rows() {
            let row = chk.get_row(i);
            out.push(
                types
                    .iter()
                    .enumerate()
                    .map(|(c, tp)| {
                        let d = row.get_datum(c, tp);
                        if d.is_null() {
                            "NULL".to_owned()
                        } else {
                            String::from_utf8(d.to_string().unwrap()).unwrap()
                        }
                    })
                    .collect(),
            );
        }
    }
}

/// The digest and the plan digest of `SELECT 1` (`select ?`, a Projection over a TableDual)
/// as a Go v8.5.8 server reports them in `statements_summary`.
const GO_SELECT_LITERAL_DIGEST: &str =
    "e1c71d1661ae46e09b7aaec1c390957f0d6260410df4e4bc71b9c8d681021471";
const GO_SELECT_LITERAL_PLAN_DIGEST: &str =
    "4df89435536060a4528770d1c135410a71890415043b7cd580da88c2e5ebcfbf";

/// A statement that finishes on the new stack is summarized (`ExecStmt.SummaryStmt`, called
/// by `FinishExecuteStmt`), and `information_schema.statements_summary` reads it back on the
/// new stack: the result columns have Go's names and types (`stmtSummaryCols`,
/// `pkg/infoschema/tables.go:1310-1401`), the row has the statement's type, its lower-cased
/// schema, its normalized text and digest, its execution count, its first sampled text and
/// the plan digest Go computes for the same statement (read from a v8.5.8 server).
#[test]
fn finished_statements_are_read_back_from_statements_summary() {
    use tidb_base::mysql;
    use tidb_parser::auth::UserIdentity;
    let store = MockStore::new(10);
    let mut s = session(&store);
    s.set_domain_info_schema(sbtest_info_schema());
    // A schema no other test uses keeps this test's rows apart in the process-wide summary.
    s.vars_mut().current_db = "StmtSummaryTest".to_owned();
    s.core.sctx.vars.user = Some(UserIdentity {
        username: "root".to_owned(),
        hostname: "%".to_owned(),
        ..Default::default()
    });
    for sql in ["SELECT 1", "select 2"] {
        let mut rs = block_on(s.execute_stmt(parse(sql), sql))
            .unwrap_or_else(|e| panic!("{sql}: {e}"))
            .unwrap_or_else(|| panic!("{sql}: no record set"));
        drain_text(&mut s, &mut rs);
        block_on(rs.close(&mut s)).unwrap();
    }
    let sql = "SELECT STMT_TYPE, SCHEMA_NAME, DIGEST, DIGEST_TEXT, EXEC_COUNT, SUM_ERRORS, \
               QUERY_SAMPLE_TEXT, PLAN_DIGEST FROM information_schema.statements_summary \
               WHERE SCHEMA_NAME = 'stmtsummarytest' AND DIGEST_TEXT = 'select ?'";
    let mut rs = block_on(s.execute_stmt(parse(sql), sql))
        .unwrap_or_else(|e| panic!("{e}"))
        .expect("a record set");
    let fields: Vec<_> = rs
        .fields(&s)
        .unwrap()
        .into_iter()
        .map(|f| {
            let t = &f.column_type;
            (
                f.column_name.o.clone(),
                t.get_type(),
                t.get_flen(),
                t.get_flag() & (mysql::NotNullFlag | mysql::UnsignedFlag),
                t.get_charset().to_owned(),
            )
        })
        .collect();
    let not_null = mysql::NotNullFlag;
    let unsigned = mysql::NotNullFlag | mysql::UnsignedFlag;
    let (utf8mb4, binary) = ("utf8mb4", "binary");
    let want: Vec<(String, u8, isize, usize, String)> = [
        ("STMT_TYPE", mysql::TypeVarchar, 64, not_null, utf8mb4),
        ("SCHEMA_NAME", mysql::TypeVarchar, 64, 0, utf8mb4),
        ("DIGEST", mysql::TypeVarchar, 64, 0, utf8mb4),
        ("DIGEST_TEXT", mysql::TypeBlob, -1, not_null, utf8mb4),
        ("EXEC_COUNT", mysql::TypeLonglong, 20, unsigned, binary),
        ("SUM_ERRORS", mysql::TypeLong, 11, unsigned, binary),
        ("QUERY_SAMPLE_TEXT", mysql::TypeBlob, -1, 0, utf8mb4),
        ("PLAN_DIGEST", mysql::TypeVarchar, 64, 0, utf8mb4),
    ]
    .into_iter()
    .map(|(n, tp, flen, flag, cs)| (n.to_owned(), tp, flen, flag, cs.to_owned()))
    .collect();
    assert_eq!(fields, want);
    let rows = drain_text(&mut s, &mut rs);
    block_on(rs.close(&mut s)).unwrap();
    assert_eq!(
        rows,
        vec![vec![
            "Select".to_owned(),
            "stmtsummarytest".to_owned(),
            GO_SELECT_LITERAL_DIGEST.to_owned(),
            "select ?".to_owned(),
            "2".to_owned(),
            "0".to_owned(),
            "SELECT 1".to_owned(),
            GO_SELECT_LITERAL_PLAN_DIGEST.to_owned(),
        ]]
    );
}

/// `ExecStmt::summary_stmt` wires `StmtExecDetails.WriteSQLRespDuration` and `ExecStmt`'s
/// captured `kv_exec_details` (`WaitKVRespDuration`, `WaitPDRespDuration`, `BackoffDuration`)
/// into `information_schema.statements_summary` so `AVG_KV_TIME`, `AVG_PD_TIME`,
/// `AVG_BACKOFF_TOTAL_TIME`, and `AVG_WRITE_SQL_RESP_TIME` return Go's `avgInt(sum, commitCount)`
/// without hitting a boundary stub.
#[test]
fn summary_stmt_wires_kv_pd_backoff_and_write_sql_resp_timings() {
    use tidb_base::mysql;
    use tidb_execdetails::clientgo::{
        AtomicExecDetails, CommitDetails, ExecDetails as TiKVDetails,
    };
    use tidb_execdetails::execdetails::StmtExecDetails;
    use tidb_parser::auth::UserIdentity;

    // The projection over the summary reader runs its workers on the runtime.
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let _enter = rt.enter();
    let store = MockStore::new(10);
    let mut s = session(&store);
    s.set_domain_info_schema(sbtest_info_schema());
    s.vars_mut().current_db = "StmtSummaryTimingTest".to_owned();
    s.core.sctx.vars.user = Some(UserIdentity {
        username: "root".to_owned(),
        hostname: "%".to_owned(),
        ..Default::default()
    });

    // 1. Read-only SELECT (`commit_count == 0`): columns are unblocked and return 0.
    let mut rs = block_on(s.execute_stmt(parse("SELECT 7"), "SELECT 7"))
        .unwrap()
        .expect("a record set");
    drain_text(&mut s, &mut rs);
    block_on(rs.close(&mut s)).unwrap();
    let compiled_plan = s.vars().stmt_ctx().get_plan();

    // 2. Two committed ExecStmt summaries with distinct captured kv_exec_details and
    //    StmtExecDetails.write_sql_resp_duration (even after the session handle is swapped).
    for (kv, pd, bo, wr) in [(1_000, 400, 100, 250), (3_000, 800, 500, 750)] {
        let mut sc = tidb_sessionctx::stmtctx::new_stmt_ctx();
        sc.set_stmt_type("Insert".to_owned());
        sc.set_plan(compiled_plan.clone());
        sc.init_sql_digest(
            "insert into `t` values ( ? )".to_owned(),
            tidb_parser::new_digest(vec![0xAB; 32]),
        );
        sc.sync_exec_details.merge_exec_details(
            None,
            Some(&CommitDetails {
                commit_time: 10,
                ..CommitDetails::default()
            }),
        );
        s.vars_mut().set_stmt_ctx(Arc::new(sc));
        s.core.sctx.stmt_exec_details = Some(StmtExecDetails {
            write_sql_resp_duration: wr,
        });
        let captured = Arc::new(AtomicExecDetails::default());
        captured.add(TiKVDetails {
            wait_kv_resp_duration: kv,
            wait_pd_resp_duration: pd,
            backoff_duration: bo,
            ..TiKVDetails::default()
        });
        // Swap the session's accumulator to unrelated values to pin ExecStmt-scoped capture.
        s.core.sctx.reset_kv_exec_details();
        s.core.sctx.kv_exec_details.add(TiKVDetails {
            wait_kv_resp_duration: 999_999,
            wait_pd_resp_duration: 999_999,
            backoff_duration: 999_999,
            ..TiKVDetails::default()
        });
        let mut stmt = ExecStmt::new("INSERT INTO t VALUES (1)".to_owned(), None, None);
        stmt.kv_exec_details = Some(captured);
        stmt.summary_stmt(&mut s.core, true);
    }

    let sql = "SELECT DIGEST_TEXT, EXEC_COUNT, AVG_KV_TIME, AVG_PD_TIME, \
               AVG_BACKOFF_TOTAL_TIME, AVG_WRITE_SQL_RESP_TIME \
               FROM information_schema.statements_summary \
               WHERE SCHEMA_NAME = 'stmtsummarytimingtest'";
    let mut rs = block_on(s.execute_stmt(parse(sql), sql))
        .unwrap_or_else(|e| panic!("{e}"))
        .expect("a record set");
    let fields: Vec<_> = rs
        .fields(&s)
        .unwrap()
        .into_iter()
        .map(|f| {
            let t = &f.column_type;
            (
                f.column_name.o.clone(),
                t.get_type(),
                t.get_flen(),
                t.get_flag() & (mysql::NotNullFlag | mysql::UnsignedFlag),
                t.get_charset().to_owned(),
            )
        })
        .collect();
    let not_null = mysql::NotNullFlag;
    let unsigned = mysql::NotNullFlag | mysql::UnsignedFlag;
    let want_fields: Vec<(String, u8, isize, usize, String)> = [
        ("DIGEST_TEXT", mysql::TypeBlob, -1, not_null, "utf8mb4"),
        ("EXEC_COUNT", mysql::TypeLonglong, 20, unsigned, "binary"),
        ("AVG_KV_TIME", mysql::TypeLonglong, 22, unsigned, "binary"),
        ("AVG_PD_TIME", mysql::TypeLonglong, 22, unsigned, "binary"),
        (
            "AVG_BACKOFF_TOTAL_TIME",
            mysql::TypeLonglong,
            22,
            unsigned,
            "binary",
        ),
        (
            "AVG_WRITE_SQL_RESP_TIME",
            mysql::TypeLonglong,
            22,
            unsigned,
            "binary",
        ),
    ]
    .into_iter()
    .map(|(n, tp, flen, flag, cs)| (n.to_owned(), tp, flen, flag, cs.to_owned()))
    .collect();
    assert_eq!(fields, want_fields);

    let mut rows = drain_text(&mut s, &mut rs);
    block_on(rs.close(&mut s)).unwrap();
    rows.sort();
    assert_eq!(
        rows,
        vec![
            vec![
                "insert into `t` values ( ? )".to_owned(),
                "2".to_owned(),
                "2000".to_owned(),
                "600".to_owned(),
                "300".to_owned(),
                "500".to_owned(),
            ],
            vec![
                "select ?".to_owned(),
                "1".to_owned(),
                "0".to_owned(),
                "0".to_owned(),
                "0".to_owned(),
                "0".to_owned(),
            ],
        ]
    );
}

/// `ExecStmt::summary_stmt` wires `SessionVars.sql_cpu_usages.get_cpu_usages()` into
/// `information_schema.statements_summary` so `AVG_TIKV_CPU_TIME` returns Go's
static TOPSQL_SESSION_TEST_LOCK: parking_lot::Mutex<()> = parking_lot::Mutex::new(());

/// `avgInt(sumTikvCPU, execCount)` (including for read-only statements with `commit_count == 0`)
/// and `AVG_TIDB_CPU_TIME` (D14.3 Top SQL).
#[test]
fn summary_stmt_wires_tikv_cpu_time_and_blocks_tidb_cpu_time() {
    let _topsql_lock = TOPSQL_SESSION_TEST_LOCK.lock();
    use std::time::Duration as StdDuration;
    use tidb_base::mysql;
    use tidb_parser::auth::UserIdentity;

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let _enter = rt.enter();
    let store = MockStore::new(10);
    let mut s = session(&store);
    s.set_domain_info_schema(sbtest_info_schema());
    s.vars_mut().current_db = "StmtSummaryTikvCpuTest".to_owned();
    s.core.sctx.vars.user = Some(UserIdentity {
        username: "root".to_owned(),
        hostname: "%".to_owned(),
        ..Default::default()
    });

    // Compile one plan to satisfy ExecStmt::summary_stmt's encoded-plan extraction.
    let mut rs = block_on(s.execute_stmt(parse("SELECT 7"), "SELECT 7"))
        .unwrap()
        .expect("a record set");
    drain_text(&mut s, &mut rs);
    block_on(rs.close(&mut s)).unwrap();
    let compiled_plan = s.vars().stmt_ctx().get_plan();

    // Two read-only ExecStmt summaries (`commit_count == 0`, `exec_count == 2`) with distinct
    // TiKV CPU times merged into SessionVars.sql_cpu_usages.
    for tikv_ns in [1_500_u64, 4_500] {
        let mut sc = tidb_sessionctx::stmtctx::new_stmt_ctx();
        sc.set_stmt_type("Select".to_owned());
        sc.set_plan(compiled_plan.clone());
        sc.init_sql_digest(
            "select `a` from `t` where `a` = ?".to_owned(),
            tidb_parser::new_digest(vec![0xCD; 32]),
        );
        s.vars_mut().set_stmt_ctx(Arc::new(sc));
        s.vars().sql_cpu_usages.reset_cpu_times();
        s.vars()
            .sql_cpu_usages
            .merge_tikv_cpu_time(StdDuration::from_nanos(tikv_ns));
        let mut stmt = ExecStmt::new("SELECT a FROM t WHERE a = 1".to_owned(), None, None);
        stmt.summary_stmt(&mut s.core, true);
    }

    let sql = "SELECT DIGEST_TEXT, EXEC_COUNT, AVG_TIKV_CPU_TIME \
               FROM information_schema.statements_summary \
               WHERE SCHEMA_NAME = 'stmtsummarytikvcputest'";
    let mut rs = block_on(s.execute_stmt(parse(sql), sql))
        .unwrap_or_else(|e| panic!("{e}"))
        .expect("a record set");
    let fields: Vec<_> = rs
        .fields(&s)
        .unwrap()
        .into_iter()
        .map(|f| {
            let t = &f.column_type;
            (
                f.column_name.o.clone(),
                t.get_type(),
                t.get_flen(),
                t.get_flag() & (mysql::NotNullFlag | mysql::UnsignedFlag),
                t.get_charset().to_owned(),
            )
        })
        .collect();
    let not_null = mysql::NotNullFlag;
    let unsigned = mysql::NotNullFlag | mysql::UnsignedFlag;
    assert_eq!(
        fields,
        vec![
            (
                "DIGEST_TEXT".to_owned(),
                mysql::TypeBlob,
                -1,
                not_null,
                "utf8mb4".to_owned()
            ),
            (
                "EXEC_COUNT".to_owned(),
                mysql::TypeLonglong,
                20,
                unsigned,
                "binary".to_owned()
            ),
            (
                "AVG_TIKV_CPU_TIME".to_owned(),
                mysql::TypeLonglong,
                22,
                unsigned,
                "binary".to_owned()
            ),
        ]
    );
    let mut rows = drain_text(&mut s, &mut rs);
    block_on(rs.close(&mut s)).unwrap();
    rows.sort();
    assert_eq!(
        rows,
        vec![
            vec!["select ?".to_owned(), "1".to_owned(), "0".to_owned(),],
            vec![
                "select `a` from `t` where `a` = ?".to_owned(),
                "2".to_owned(),
                "3000".to_owned(),
            ],
        ]
    );

    // AVG_TIDB_CPU_TIME:
    // - with tidb_enable_top_sql = OFF (default): returns 0 (matching Go v8.5.8).
    // - with tidb_enable_top_sql = ON: succeeds and reports real accounted TiDB CPU time (D14.3).
    struct TopSqlRestore(bool);
    impl Drop for TopSqlRestore {
        fn drop(&mut self) {
            if self.0 {
                tidb_sessionctx::topsql_state::enable_top_sql();
            } else {
                tidb_sessionctx::topsql_state::disable_top_sql();
            }
        }
    }
    let _restore_top_sql = TopSqlRestore(tidb_sessionctx::topsql_state::top_sql_enabled());

    tidb_sessionctx::topsql_state::disable_top_sql();
    let mut rs_cpu = block_on(s.execute_stmt(
        parse("SELECT AVG_TIDB_CPU_TIME FROM information_schema.statements_summary WHERE SCHEMA_NAME = 'stmtsummarytikvcputest'"),
        "SELECT AVG_TIDB_CPU_TIME FROM information_schema.statements_summary WHERE SCHEMA_NAME = 'stmtsummarytikvcputest'",
    ))
    .unwrap_or_else(|e| panic!("AVG_TIDB_CPU_TIME must succeed when Top SQL is OFF: {e}"))
    .expect("record set");
    let cpu_rows = drain_text(&mut s, &mut rs_cpu);
    block_on(rs_cpu.close(&mut s)).unwrap();
    assert!(!cpu_rows.is_empty());
    assert!(
        cpu_rows.iter().all(|r| r == &vec!["0".to_owned()]),
        "{cpu_rows:?}"
    );

    tidb_sessionctx::topsql_state::enable_top_sql();
    let mut rs_cpu_on = block_on(s.execute_stmt(
        parse("SELECT AVG_TIDB_CPU_TIME FROM information_schema.statements_summary WHERE SCHEMA_NAME = 'stmtsummarytikvcputest'"),
        "SELECT AVG_TIDB_CPU_TIME FROM information_schema.statements_summary WHERE SCHEMA_NAME = 'stmtsummarytikvcputest'",
    ))
    .unwrap_or_else(|e| panic!("AVG_TIDB_CPU_TIME must succeed when Top SQL is ON: {e}"))
    .expect("record set");
    let cpu_rows_on = drain_text(&mut s, &mut rs_cpu_on);
    block_on(rs_cpu_on.close(&mut s)).unwrap();
    assert!(!cpu_rows_on.is_empty());
    assert!(
        cpu_rows_on
            .iter()
            .all(|r| r.len() == 1 && r[0].parse::<i64>().is_ok_and(|v| v >= 0)),
        "{cpu_rows_on:?}"
    );
}

/// The summary row of a `COMMIT` samples the previous statement of the session
/// (`PREV_SAMPLE_TEXT`: `SummaryStmt` reads `SessionVars.PrevStmt`, which `updatePrevStmt`
/// set when the previous statement finished, formatted by `FormatSQL`) and is keyed by its
/// digest (`PrevStmtDigest`). The column has Go's name and type (`stmtSummaryCols`).
#[test]
fn commit_summary_samples_the_previous_statement() {
    use tidb_base::mysql;
    use tidb_parser::auth::UserIdentity;
    // The projection over the summary reader runs its workers on the runtime.
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let _enter = rt.enter();
    let store = MockStore::new(10);
    let mut s = session(&store);
    s.set_domain_info_schema(sbtest_info_schema());
    // A schema no other test uses keeps this test's rows apart in the process-wide summary.
    s.vars_mut().current_db = "PrevSampleTest".to_owned();
    s.core.sctx.vars.user = Some(UserIdentity {
        username: "root".to_owned(),
        hostname: "%".to_owned(),
        ..Default::default()
    });
    let select = "SELECT 'prev sample marker',\n\t1";
    let mut rs = block_on(s.execute_stmt(parse(select), select))
        .unwrap()
        .expect("a record set");
    drain_text(&mut s, &mut rs);
    block_on(rs.close(&mut s)).unwrap();
    assert!(
        block_on(s.execute_stmt(parse("COMMIT"), "COMMIT"))
            .unwrap()
            .is_none()
    );
    // The COMMIT is the previous statement now.
    assert_eq!(
        tidb_sessionctx::variable::lazy_text::LazyStmtText::string(s.vars_mut().prev_stmt.as_mut()),
        b"COMMIT"
    );
    let sql = "SELECT STMT_TYPE, DIGEST_TEXT, EXEC_COUNT, PREV_SAMPLE_TEXT \
               FROM information_schema.statements_summary \
               WHERE SCHEMA_NAME = 'prevsampletest' AND STMT_TYPE = 'Commit'";
    let mut rs = block_on(s.execute_stmt(parse(sql), sql))
        .unwrap_or_else(|e| panic!("{e}"))
        .expect("a record set");
    let fields: Vec<_> = rs
        .fields(&s)
        .unwrap()
        .into_iter()
        .map(|f| {
            let t = &f.column_type;
            (
                f.column_name.o.clone(),
                t.get_type(),
                t.get_flen(),
                t.get_flag() & (mysql::NotNullFlag | mysql::UnsignedFlag),
                t.get_charset().to_owned(),
            )
        })
        .collect();
    let want: Vec<(String, u8, isize, usize, String)> = [
        (
            "STMT_TYPE",
            mysql::TypeVarchar,
            64,
            mysql::NotNullFlag,
            "utf8mb4",
        ),
        (
            "DIGEST_TEXT",
            mysql::TypeBlob,
            -1,
            mysql::NotNullFlag,
            "utf8mb4",
        ),
        (
            "EXEC_COUNT",
            mysql::TypeLonglong,
            20,
            mysql::NotNullFlag | mysql::UnsignedFlag,
            "binary",
        ),
        ("PREV_SAMPLE_TEXT", mysql::TypeBlob, -1, 0, "utf8mb4"),
    ]
    .into_iter()
    .map(|(n, tp, flen, flag, cs)| (n.to_owned(), tp, flen, flag, cs.to_owned()))
    .collect();
    assert_eq!(fields, want);
    let rows = drain_text(&mut s, &mut rs);
    block_on(rs.close(&mut s)).unwrap();
    assert_eq!(
        rows,
        vec![vec![
            "Commit".to_owned(),
            "commit".to_owned(),
            "1".to_owned(),
            "SELECT 'prev sample marker',  1".to_owned(),
        ]]
    );
}

/// The `PLAN` column of a statement that finished on the new stack: the summary samples the
/// encoded plan (`ExecStmt.GetEncodedPlan`, `EncodeFlatPlan` of the flattened plan, with the
/// runtime columns of the statement's runtime stats) and the reader decodes it
/// (`plancodec.DecodePlan`). The value read back is compared whole with the decoding of the
/// encoded plan the statement context keeps afterwards (`SetEncodedPlan`, written back after
/// the summary), which the slow log's `getPlanTree` wraps; its static columns (id, task, estRows, operator info) are Go's for `SELECT 1`
/// (a Projection over a TableDual); the runtime columns vary per run (time) and their
/// encoding is pinned by the govec `plan_encode` records.
#[test]
fn plan_column_is_read_back_from_statements_summary() {
    use tidb_base::mysql;
    use tidb_parser::auth::UserIdentity;
    // The projection over the summary reader runs its workers on the runtime.
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let _enter = rt.enter();
    let store = MockStore::new(10);
    let mut s = session(&store);
    s.set_domain_info_schema(sbtest_info_schema());
    // A schema no other test uses keeps this test's rows apart in the process-wide summary.
    s.vars_mut().current_db = "StmtSummaryPlan".to_owned();
    s.core.sctx.vars.user = Some(UserIdentity {
        username: "root".to_owned(),
        hostname: "%".to_owned(),
        ..Default::default()
    });
    let sql = "SELECT 1";
    let mut rs = block_on(s.execute_stmt(parse(sql), sql))
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .unwrap_or_else(|| panic!("{sql}: no record set"));
    drain_text(&mut s, &mut rs);
    block_on(rs.close(&mut s)).unwrap();
    let encoded = s.vars().stmt_ctx().get_encoded_plan().to_owned();
    assert!(
        !encoded.is_empty(),
        "the summary wrote the encoded plan back"
    );
    // The slow log's `Plan` value (getPlanTree, tidb_record_plan_in_slow_log ON by default)
    // reuses the kept encoded plan.
    assert_eq!(
        tidb_executor::adapter::get_plan_tree(&mut s.core),
        format!("tidb_decode_plan('{encoded}')")
    );
    let want =
        String::from_utf8(tidb_observe::plancodec::codec::decode_plan(&encoded).unwrap()).unwrap();

    let sql = "SELECT PLAN FROM information_schema.statements_summary \
               WHERE SCHEMA_NAME = 'stmtsummaryplan'";
    let mut rs = block_on(s.execute_stmt(parse(sql), sql))
        .unwrap_or_else(|e| panic!("{e}"))
        .expect("a record set");
    let fields: Vec<_> = rs
        .fields(&s)
        .unwrap()
        .into_iter()
        .map(|f| {
            let t = &f.column_type;
            (
                f.column_name.o.clone(),
                t.get_type(),
                t.get_flen(),
                t.get_charset().to_owned(),
            )
        })
        .collect();
    assert_eq!(
        fields,
        vec![("PLAN".to_owned(), mysql::TypeBlob, -1, "utf8mb4".to_owned())]
    );
    let rows = drain_text(&mut s, &mut rs);
    block_on(rs.close(&mut s)).unwrap();
    assert_eq!(rows, vec![vec![want.clone()]]);

    // The static columns of each line (id, task, estRows, operator info).
    let static_cols: Vec<Vec<String>> = want
        .lines()
        .map(|l| {
            l.split('\t')
                .skip(1)
                .take(4)
                .map(|c| c.trim_end().to_owned())
                .collect()
        })
        .collect();
    assert_eq!(
        static_cols,
        vec![
            vec!["id", "task", "estRows", "operator info"],
            vec!["Projection_3", "root", "1", "1->Column#1"],
            vec!["└─TableDual_4", "root", "1", "rows:1"],
        ]
    );
}

/// The `BINARY_PLAN` column of a statement that finished on the new stack, with
/// `tidb_generate_binary_plan` on: the summary samples the binary plan
/// (`ExecStmt.GetBinaryPlan`, `BinaryPlanStrFromFlatPlan` of the flattened plan, with the
/// runtime info of the statement's runtime stats) and the reader returns it as is. The value
/// read back is compared whole with the binary plan the statement context keeps afterwards
/// (`SetBinaryPlan`, written back after the summary), which the slow log's `getBinaryPlan`
/// reuses; its static fields (names, task and store types, estimated rows, cost, operator
/// info) are Go's for `SELECT 1` (a Projection over a TableDual); the runtime fields vary per
/// run (time) and their encoding is pinned by the govec `binary_plan` records.
#[test]
fn binary_plan_column_is_read_back_from_statements_summary() {
    use std::sync::atomic::Ordering;
    use tidb_base::mysql;
    use tidb_parser::auth::UserIdentity;
    use tidb_sessionctx::variable::hook_state::GenerateBinaryPlan;
    // As the server starts (`crates/poc/server/src/main.rs`) and the sysvar loader rebuilds:
    // the global default (ON) reaches the flag through its SetGlobal hook, no explicit store.
    tidb_sessionctx::variable::session::sync_readonly_memory_globals(|_| None);
    assert!(GenerateBinaryPlan.load(Ordering::SeqCst));
    // The projection over the summary reader runs its workers on the runtime.
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let _enter = rt.enter();
    let store = MockStore::new(10);
    let mut s = session(&store);
    s.set_domain_info_schema(sbtest_info_schema());
    // A schema no other test uses keeps this test's rows apart in the process-wide summary.
    s.vars_mut().current_db = "StmtSummaryBinaryPlan".to_owned();
    s.core.sctx.vars.user = Some(UserIdentity {
        username: "root".to_owned(),
        hostname: "%".to_owned(),
        ..Default::default()
    });
    let sql = "SELECT 1";
    let mut rs = block_on(s.execute_stmt(parse(sql), sql))
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .unwrap_or_else(|| panic!("{sql}: no record set"));
    drain_text(&mut s, &mut rs);
    block_on(rs.close(&mut s)).unwrap();
    let want = s.vars().stmt_ctx().get_binary_plan().to_owned();
    assert!(!want.is_empty(), "the summary wrote the binary plan back");
    // The slow log's `Binary_plan` value (getBinaryPlan) reuses the kept binary plan.
    assert_eq!(
        tidb_executor::adapter::get_binary_plan(&mut s.core).unwrap(),
        want
    );

    let sql = "SELECT BINARY_PLAN FROM information_schema.statements_summary \
               WHERE SCHEMA_NAME = 'stmtsummarybinaryplan'";
    let mut rs = block_on(s.execute_stmt(parse(sql), sql))
        .unwrap_or_else(|e| panic!("{e}"))
        .expect("a record set");
    let fields: Vec<_> = rs
        .fields(&s)
        .unwrap()
        .into_iter()
        .map(|f| {
            let t = &f.column_type;
            (
                f.column_name.o.clone(),
                t.get_type(),
                t.get_flen(),
                t.get_charset().to_owned(),
            )
        })
        .collect();
    assert_eq!(
        fields,
        vec![(
            "BINARY_PLAN".to_owned(),
            mysql::TypeBlob,
            -1,
            "utf8mb4".to_owned()
        )]
    );
    let rows = drain_text(&mut s, &mut rs);
    block_on(rs.close(&mut s)).unwrap();
    assert_eq!(rows, vec![vec![want.clone()]]);

    // The static fields of each operator.
    let raw = tidb_base::gostd::json::base64_std_decode(want.as_bytes()).unwrap();
    let pb = tidb_observe::snappy::decode(&raw).unwrap();
    let data: tipb::ExplainData = protobuf::parse_from_bytes(&pb).unwrap();
    assert!(data.get_with_runtime_stats());
    fn ops(op: &tipb::ExplainOperator, out: &mut Vec<(String, String, String, String, String)>) {
        out.push((
            op.get_name().to_owned(),
            format!("{:?}/{:?}", op.get_task_type(), op.get_store_type()),
            op.get_est_rows().to_string(),
            op.get_cost().to_string(),
            op.get_operator_info().to_owned(),
        ));
        for c in op.get_children() {
            ops(c, out);
        }
    }
    let mut got = Vec::new();
    ops(data.get_main(), &mut got);
    // The projection's cost is per column: Go's binary plan of `SELECT 1, 2 + 3` (govec
    // `binary_plan` record) has 0.1996 for its two columns.
    let o = |s: &str| s.to_owned();
    assert_eq!(
        got,
        vec![
            (
                o("Projection_3"),
                o("Root/Tidb"),
                o("1"),
                o("0.0998"),
                o("1->Column#1")
            ),
            (
                o("TableDual_4"),
                o("Root/Tidb"),
                o("1"),
                o("0"),
                o("rows:1")
            ),
        ]
    );
}

/// Reading RU columns in `information_schema.statements_summary` succeeds after D15.2 and
/// returns the statement's recorded RU totals.
#[test]
fn ru_summary_columns_succeed_after_d152() {
    use tidb_parser::auth::UserIdentity;
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let _enter = rt.enter();
    let store = MockStore::new(10);
    let mut s = session(&store);
    s.set_domain_info_schema(sbtest_info_schema());
    // A schema no other test uses keeps this test's rows apart in the process-wide summary.
    s.vars_mut().current_db = "StmtSummaryRuD152".to_owned();
    s.core.sctx.vars.user = Some(UserIdentity {
        username: "root".to_owned(),
        hostname: "%".to_owned(),
        ..Default::default()
    });
    let sql = "SELECT AVG_REQUEST_UNIT_READ, MAX_REQUEST_UNIT_READ, AVG_REQUEST_UNIT_WRITE, \
               MAX_REQUEST_UNIT_WRITE, AVG_QUEUED_RC_TIME, MAX_QUEUED_RC_TIME \
               FROM information_schema.statements_summary WHERE SCHEMA_NAME = 'stmtsummaryrud152'";
    let mut rs = block_on(s.execute_stmt(parse(sql), sql))
        .unwrap_or_else(|e| panic!("{e}"))
        .expect("a record set");
    let _rows = drain_text(&mut s, &mut rs);
    block_on(rs.close(&mut s)).unwrap();
}

/// New-stack statements populate `PLAN_HINT` in `information_schema.statements_summary` (with
/// non-NULL `""` for hintless statements like `SELECT 1`), and `EXPLAIN [ANALYZE] FORMAT='hint'`
/// returns the single-column `hint` row matching Go v8.5.8 (D14.2 spec §6).
#[test]
fn plan_hint_column_is_read_back_from_statements_summary() {
    use tidb_base::mysql;
    use tidb_parser::auth::UserIdentity;
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let _enter = rt.enter();
    let store = MockStore::new(10);
    let mut s = session(&store);
    s.set_domain_info_schema(sbtest_info_schema());
    s.vars_mut().current_db = "StmtSummaryPlanHint".to_owned();
    s.core.sctx.vars.user = Some(UserIdentity {
        username: "root".to_owned(),
        hostname: "%".to_owned(),
        ..Default::default()
    });

    // 1. Range scan on test.sbtest1 -> TableReader with clustered PK.
    let range_sql = "SELECT c FROM test.sbtest1 WHERE id BETWEEN 1 AND 10";
    let mut rs = block_on(s.execute_stmt(parse(range_sql), range_sql))
        .unwrap_or_else(|e| panic!("{range_sql}: {e}"))
        .expect("record set");
    drain_text(&mut s, &mut rs);
    block_on(rs.close(&mut s)).unwrap();
    let want_range_hint = "use_index(@`sel_1` `test`.`sbtest1` ), no_order_index(@`sel_1` `test`.`sbtest1` `primary`)";
    assert_eq!(s.vars().stmt_ctx().get_plan_hint(), (want_range_hint, true));

    // 2. Hintless query (`SELECT 1`) -> empty string "" (not NULL).
    let const_sql = "SELECT 1";
    let mut rs = block_on(s.execute_stmt(parse(const_sql), const_sql))
        .unwrap_or_else(|e| panic!("{const_sql}: {e}"))
        .expect("record set");
    drain_text(&mut s, &mut rs);
    block_on(rs.close(&mut s)).unwrap();
    assert_eq!(s.vars().stmt_ctx().get_plan_hint(), ("", true));

    // Read PLAN_HINT back from statements_summary and verify metadata + non-NULL empty string.
    let query = "SELECT DIGEST_TEXT, PLAN_HINT, PLAN_HINT IS NULL \
                 FROM information_schema.statements_summary \
                 WHERE SCHEMA_NAME = 'stmtsummaryplanhint' \
                 ORDER BY DIGEST_TEXT";
    let mut rs = block_on(s.execute_stmt(parse(query), query))
        .unwrap_or_else(|e| panic!("{e}"))
        .expect("record set");
    let fields: Vec<_> = rs
        .fields(&s)
        .unwrap()
        .into_iter()
        .map(|f| (f.column_name.o.clone(), f.column_type.get_type()))
        .collect();
    assert_eq!(fields[1], ("PLAN_HINT".to_owned(), mysql::TypeVarchar));
    let rows = drain_text(&mut s, &mut rs);
    block_on(rs.close(&mut s)).unwrap();
    assert_eq!(
        rows,
        vec![
            vec!["select ?".to_owned(), String::new(), "0".to_owned()],
            vec![
                "select `c` from `test` . `sbtest1` where `id` between ? and ?".to_owned(),
                want_range_hint.to_owned(),
                "0".to_owned(),
            ],
        ]
    );

    // 3. EXPLAIN FORMAT='hint' and EXPLAIN ANALYZE FORMAT='hint' both return column `hint`.
    for explain_sql in [
        format!("EXPLAIN FORMAT = 'hint' {range_sql}"),
        format!("EXPLAIN ANALYZE FORMAT = 'hint' {range_sql}"),
    ] {
        let mut rs = block_on(s.execute_stmt(parse(&explain_sql), &explain_sql))
            .unwrap_or_else(|e| panic!("{explain_sql}: {e}"))
            .expect("record set");
        let col_names: Vec<_> = rs
            .fields(&s)
            .unwrap()
            .into_iter()
            .map(|f| f.column_name.o.clone())
            .collect();
        assert_eq!(col_names, vec!["hint".to_owned()], "{explain_sql}");
        let rows = drain_text(&mut s, &mut rs);
        block_on(rs.close(&mut s)).unwrap();
        assert_eq!(
            rows,
            vec![vec![want_range_hint.to_owned()]],
            "{explain_sql}"
        );
    }
}

/// Regression test (#878, Go `pkg/executor/adapter.go:getEncodedPlan`): `statements_summary.PLAN_HINT`
/// appends Go's 9 preserved `OriginalTableHints` (`memory_quota`, `use_toja`, `no_index_merge`,
/// `max_execution_time`, `ignore_index`, `read_from_storage`, `merge`, `semi_join_rewrite`,
/// `no_decorrelate`) after `GenHintsFromFlatPlan`, and omits non-preserved hints such as
/// `agg_to_cop` unless generated from the flat plan.
#[test]
fn plan_hint_preserves_original_table_hints_in_statements_summary() {
    use tidb_parser::auth::UserIdentity;
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let _enter = rt.enter();
    let store = MockStore::new(10);
    let mut s = session(&store);
    s.set_domain_info_schema(sbtest_info_schema());
    s.vars_mut().current_db = "StmtSummaryOrigHints".to_owned();
    s.core.sctx.vars.user = Some(UserIdentity {
        username: "root".to_owned(),
        hostname: "%".to_owned(),
        ..Default::default()
    });

    // Include all 9 preserved hints plus a non-preserved hint (`AGG_TO_COP()`) that does not
    // apply to this query's flat plan.
    let sql = "SELECT /*+ MEMORY_QUOTA(1024 MB) USE_TOJA(TRUE) NO_INDEX_MERGE() \
               MAX_EXECUTION_TIME(5000) IGNORE_INDEX(sbtest1, k_1) \
               READ_FROM_STORAGE(TIKV[sbtest1]) MERGE() SEMI_JOIN_REWRITE() \
               NO_DECORRELATE() AGG_TO_COP() */ c \
               FROM test.sbtest1 WHERE id BETWEEN 1 AND 10";
    let mut rs = block_on(s.execute_stmt(parse(sql), sql))
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .expect("record set");
    drain_text(&mut s, &mut rs);
    block_on(rs.close(&mut s)).unwrap();

    let (plan_hint, hint_set) = {
        let (h, set) = s.vars().stmt_ctx().get_plan_hint();
        (h.to_owned(), set)
    };
    assert!(hint_set);
    for expected in [
        "memory_quota(1024 mb)",
        "use_toja(true)",
        "no_index_merge()",
        "max_execution_time(5000)",
        "ignore_index(`sbtest1` `k_1`)",
        "read_from_storage(tikv[`sbtest1`])",
        "merge()",
        "semi_join_rewrite()",
        "no_decorrelate()",
    ] {
        assert!(
            plan_hint.contains(expected),
            "PLAN_HINT missing preserved original hint `{expected}`: {plan_hint:?}"
        );
    }
    assert!(
        !plan_hint.contains("agg_to_cop"),
        "non-preserved hint `agg_to_cop` must not be copied directly from OriginalTableHints: {plan_hint:?}"
    );

    let query = "SELECT PLAN_HINT FROM information_schema.statements_summary \
                 WHERE SCHEMA_NAME = 'stmtsummaryorighints'";
    let mut rs = block_on(s.execute_stmt(parse(query), query))
        .unwrap_or_else(|e| panic!("{e}"))
        .expect("record set");
    let rows = drain_text(&mut s, &mut rs);
    block_on(rs.close(&mut s)).unwrap();
    assert_eq!(rows, vec![vec![plan_hint.to_owned()]]);
}

/// Regression test (#878, Go `pkg/executor/adapter.go:SummaryStmt`): text-protocol `PREPARE`
/// statements are ignored by `statements_summary`, while `EXECUTE` statements are recorded.
#[test]
fn summary_stmt_skips_prepare_and_records_execute() {
    use tidb_parser::auth::UserIdentity;
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let _enter = rt.enter();
    let store = MockStore::new(10);
    let mut s = session(&store);
    s.set_domain_info_schema(sbtest_info_schema());
    s.vars_mut().current_db = "StmtSummarySkipPrepare".to_owned();
    s.core.sctx.vars.user = Some(UserIdentity {
        username: "root".to_owned(),
        hostname: "%".to_owned(),
        ..Default::default()
    });

    let prep_sql = "PREPARE s_skip FROM 'SELECT 1'";
    assert!(
        block_on(s.execute_stmt(parse(prep_sql), prep_sql))
            .unwrap_or_else(|e| panic!("{prep_sql}: {e}"))
            .is_none()
    );

    let exec_sql = "EXECUTE s_skip";
    let mut rs = block_on(s.execute_stmt(parse(exec_sql), exec_sql))
        .unwrap_or_else(|e| panic!("{exec_sql}: {e}"))
        .expect("record set");
    let exec_rows = drain_text(&mut s, &mut rs);
    block_on(rs.close(&mut s)).unwrap();
    assert_eq!(exec_rows, vec![vec!["1".to_owned()]]);

    let query = "SELECT STMT_TYPE, DIGEST_TEXT FROM information_schema.statements_summary \
                 WHERE SCHEMA_NAME = 'stmtsummaryskipprepare' \
                 ORDER BY STMT_TYPE, DIGEST_TEXT";
    let mut rs = block_on(s.execute_stmt(parse(query), query))
        .unwrap_or_else(|e| panic!("{e}"))
        .expect("record set");
    let rows = drain_text(&mut s, &mut rs);
    block_on(rs.close(&mut s)).unwrap();
    assert!(
        !rows.iter().any(|r| r[0].eq_ignore_ascii_case("Prepare")),
        "PREPARE must not be recorded in statements_summary, got: {rows:?}"
    );
    assert_eq!(
        rows,
        vec![vec!["Select".to_owned(), "select ?".to_owned()]],
        "EXECUTE should be recorded in statements_summary"
    );
    let dealloc_sql = "DEALLOCATE PREPARE s_skip";
    assert!(
        block_on(s.execute_stmt(parse(dealloc_sql), dealloc_sql))
            .unwrap_or_else(|e| panic!("{dealloc_sql}: {e}"))
            .is_none()
    );
}

/// Runs prepared statement `stmt_id` with `params` to the end; returns `FoundInPlanCache`
/// and the plan digest the statement context recorded.
fn execute_params_to_end(
    s: &mut Session,
    stmt_id: u32,
    params: Vec<tidb_types::datum::Datum>,
) -> (bool, Option<String>) {
    let mut rs = block_on(s.execute_prepared_stmt(stmt_id, params))
        .unwrap()
        .expect("a result set");
    let found = s.vars().found_in_plan_cache;
    drain_text(s, &mut rs);
    block_on(rs.close(s)).unwrap();
    assert!(s.is_idle(), "{}", s.state_snapshot());
    let (_, digest) = s.vars().stmt_ctx().get_plan_digest();
    (found, digest.map(|d| d.string().to_owned()))
}

/// A session that hits a plan another session put into the instance-wide cache reports the
/// plan digest recorded when that plan was generated, not one recomputed from the rebuilt
/// plan (#869). Session A executes `id BETWEEN 1 AND 10` (generates and caches the range
/// scan); a fresh session B executes `id BETWEEN 20 AND 10`: the rebuilt plan has an empty
/// range, whose recomputed digest Go never reports (Go's session-level cache misses there).
/// The statements summary has one plan digest for the statement, the planning one.
#[test]
fn plan_cache_hit_from_another_session_reports_the_planning_digest() {
    use tidb_parser::auth::UserIdentity;
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let _enter = rt.enter();
    let store = MockStore::new(10);
    let cache = new_test_cache();
    let mut a = cached_session(&store, sbtest_info_schema(), &cache);
    let mut b = cached_session(&store, sbtest_info_schema(), &cache);
    for s in [&mut a, &mut b] {
        // A schema no other test uses keeps this test's rows apart in the process-wide summary.
        s.vars_mut().current_db = "PlanDigestOfHit".to_owned();
        s.core.sctx.vars.user = Some(UserIdentity {
            username: "root".to_owned(),
            hostname: "%".to_owned(),
            ..Default::default()
        });
    }
    let sql = "select c from test.sbtest1 where id between ? and ?";
    let int = tidb_types::datum::new_int_datum;

    let pa = block_on(a.prepare_stmt(sql)).unwrap();
    let (found, planned) = execute_params_to_end(&mut a, pa.stmt_id, vec![int(1), int(10)]);
    assert!(!found, "the first EXECUTE optimizes");
    let planned = planned.expect("a plan digest");
    assert_eq!(cache.size(), 1);

    let pb = block_on(b.prepare_stmt(sql)).unwrap();
    let (found, hit) = execute_params_to_end(&mut b, pb.stmt_id, vec![int(20), int(10)]);
    assert!(found, "session B hits session A's plan");
    assert_eq!(hit.as_deref(), Some(planned.as_str()));
    // Session A's own hit with the empty range reports its statement's digest, as Go does.
    let (found, again) = execute_params_to_end(&mut a, pa.stmt_id, vec![int(20), int(10)]);
    assert!(found);
    assert_eq!(again.as_deref(), Some(planned.as_str()));

    let q = "SELECT EXEC_COUNT, PLAN_DIGEST FROM information_schema.statements_summary \
             WHERE SCHEMA_NAME = 'plandigestofhit'";
    let mut rs = block_on(a.execute_stmt(parse(q), q))
        .unwrap_or_else(|e| panic!("{e}"))
        .expect("a record set");
    let rows = drain_text(&mut a, &mut rs);
    block_on(rs.close(&mut a)).unwrap();
    assert_eq!(rows, vec![vec!["3".to_owned(), planned]]);
    a.drop_prepared_stmt(pa.stmt_id).unwrap();
    b.drop_prepared_stmt(pb.stmt_id).unwrap();
}

/// The statement's SQL digest (`StmtCtx.SQLDigest`) is the process info's digest
/// (`SetProcessInfo`, `information_schema.processlist.DIGEST`); for `SELECT 1` it is the
/// digest a Go v8.5.8 server reports. EXECUTE of a prepared statement takes the normalized
/// SQL and digest PREPARE computed (`GeneratePlanCacheStmtWithAST` -> `NormalizeDigest`,
/// `ResetContextOfStmt` -> `InitSQLDigest`) instead of normalizing its text again.
#[test]
fn statement_sql_digest_reaches_the_process_info_and_execute() {
    let store = MockStore::new(10);
    let mut s = sbtest_session(&store);
    let sql = "SELECT 1";
    let mut rs = block_on(s.execute_stmt(parse(sql), sql))
        .unwrap()
        .expect("a record set");
    let pi = s.core().show_process_info().expect("process info");
    assert_eq!(pi.digest, GO_SELECT_LITERAL_DIGEST);
    drain_text(&mut s, &mut rs);
    block_on(rs.close(&mut s)).unwrap();
    let (normalized, digest) = s.vars().stmt_ctx().sql_digest();
    assert_eq!(
        (normalized, digest.string()),
        ("select ?", GO_SELECT_LITERAL_DIGEST)
    );

    let info = block_on(s.prepare_stmt(SBTEST_POINT)).unwrap();
    let normalized = "select `c` from `sbtest1` where `id` = ?";
    let digest = tidb_parser::digest_normalized(normalized);
    assert_eq!(
        prepared_of(&s, info.stmt_id, |p| (
            p.normalized_sql.clone(),
            p.sql_digest.clone()
        )),
        (normalized.to_owned(), digest.clone())
    );
    // A different value in the prepared statement shows EXECUTE reads it (InitSQLDigest).
    {
        let ps = s.vars().get_prepared_stmt_by_id(info.stmt_id).unwrap();
        let ps = ps
            .downcast_ref::<parking_lot::Mutex<tidb_planner::core::plan_cache_utils::PlanCacheStmt>>()
            .unwrap();
        let mut ps = ps.lock();
        ps.normalized_sql = "prepared".to_owned();
        ps.sql_digest = tidb_parser::digest_normalized("prepared");
    }
    execute_point_select(&mut s, info.stmt_id);
    let (n, d) = s.vars().stmt_ctx().sql_digest();
    assert_eq!(
        (n, d),
        ("prepared", &tidb_parser::digest_normalized("prepared"))
    );
    s.drop_prepared_stmt(info.stmt_id).unwrap();
}

/// End-to-end mock-store check that `tipb.ResourceGroupTag` carries both SQL and plan digests
/// (along with `table_id` and row/index `label`) across coprocessor, point get (PK, unique
/// index, and prepared fast path with cached executor reuse), and batch point get (PK and
/// unique index) requests (#874).
#[test]
fn resource_group_tag_reaches_mock_store_on_cop_point_get_and_batch_point_get() {
    use protobuf::Message as _;
    use tidb_model::{ColumnInfo, IndexColumn, IndexInfo, StatePublic, TableInfo};
    use tidb_parser::model::CIStr;
    use tidb_parser::types::FieldType;

    let store = MockStore::new(10);

    let table_id = 120i64;
    let uk_index_id = 2i64;
    let col = |id: i64, name: &str, tp: u8, flags: usize| {
        let mut ft = FieldType::new(tp);
        ft.add_flag(flags);
        if tp == tidb_base::mysql::TypeString {
            ft.set_flen(16);
            ft.set_charset("utf8mb4");
            ft.set_collate("utf8mb4_bin");
        }
        Arc::new(ColumnInfo {
            id,
            name: CIStr::new(name),
            offset: (id - 1) as isize,
            field_type: ft,
            state: StatePublic,
            ..Default::default()
        })
    };
    let uk_idx = Arc::new(IndexInfo {
        id: uk_index_id,
        name: CIStr::new("uk_u"),
        table: CIStr::new("t_rg"),
        columns: Some(vec![IndexColumn {
            name: CIStr::new("u"),
            offset: 2,
            length: -1,
            ..Default::default()
        }]),
        state: StatePublic,
        unique: true,
        ..Default::default()
    });
    let t_rg = TableInfo {
        id: table_id,
        dbid: 2,
        name: CIStr::new("t_rg"),
        columns: Some(vec![
            col(
                1,
                "id",
                tidb_base::mysql::TypeLonglong,
                tidb_base::mysql::PriKeyFlag | tidb_base::mysql::NotNullFlag,
            ),
            col(2, "c", tidb_base::mysql::TypeString, 0),
            col(
                3,
                "u",
                tidb_base::mysql::TypeLonglong,
                tidb_base::mysql::UniqueKeyFlag | tidb_base::mysql::NotNullFlag,
            ),
        ]),
        indices: Some(vec![Arc::clone(&uk_idx)]),
        pk_is_handle: true,
        state: StatePublic,
        version: 5,
        max_column_id: 3,
        ..Default::default()
    };

    // Seed rows (1, "a", 10), (2, "b", 20) and unique index entries for u = 10, 20.
    for (id, c, u) in [(1i64, "a", 10i64), (2, "b", 20)] {
        let mut enc = tidb_tablecodec::rowcodec::Encoder::default();
        enc.enable = true;
        let mut dc = tidb_types::datum::Datum::default();
        dc.set_string(c.as_bytes().to_vec(), "utf8mb4_bin".to_owned());
        let du = tidb_types::datum::new_int_datum(u);
        let row_val =
            tidb_tablecodec::encode_row(None, &[dc, du.clone()], &[2, 3], None, Some(&mut enc))
                .unwrap();
        let handle = tidb_kv::Handle::Int(tidb_kv::key::IntHandle(id));
        let row_key = tidb_tablecodec::encode_row_key_with_handle(table_id, &handle);
        store.rows.lock().insert(row_key.0, row_val);

        let mut enc_u = Vec::new();
        tidb_codec::encode_key(&tidb_base::gostd::time::utc(), &mut enc_u, &[du]).unwrap();
        let idx_key = tidb_tablecodec::encode_index_seek_key(table_id, uk_index_id, &enc_u);
        let idx_val = tidb_tablecodec::encode_handle_in_unique_index_value(&handle, false);
        store.rows.lock().insert(idx_key.0, idx_val);
    }

    let is = sbtest_info_schema_and(1, Some(("utf8mb4", "utf8mb4_bin")), vec![t_rg]);
    let cache = new_test_cache();
    let mut s = cached_session(&store, is, &cache);
    s.vars_mut().current_db = "test".to_owned();

    let expected_tag_bytes =
        |sql_digest: &[u8], plan_digest: &[u8], label: tipb::ResourceGroupTagLabel| -> Vec<u8> {
            let mut tag = tipb::ResourceGroupTag::default();
            tag.set_sql_digest(sql_digest.to_vec());
            tag.set_plan_digest(plan_digest.to_vec());
            tag.set_table_id(table_id);
            tag.set_label(label);
            tag.write_to_bytes().unwrap()
        };

    let run_query = |s: &mut Session, sql: &str| -> (Vec<Vec<String>>, Vec<u8>, Vec<u8>) {
        let mut rs = block_on(s.execute_stmt(parse(sql), sql))
            .unwrap_or_else(|e| panic!("{sql}: {e}"))
            .expect("a result set");
        let fields = rs.fields(s).unwrap();
        assert_eq!(fields.len(), 1);
        assert_eq!(fields[0].column_name.l, "c");
        assert_eq!(
            fields[0].column_type.get_type(),
            tidb_base::mysql::TypeString
        );
        let rows = drain_text(s, &mut rs);
        block_on(rs.close(s)).unwrap();
        let (_, sql_digest) = s.vars().stmt_ctx().sql_digest();
        let (_, plan_digest) = s.vars().stmt_ctx().get_plan_digest();
        let sql_bytes = sql_digest.bytes().to_vec();
        let plan_bytes = plan_digest.expect("plan digest computed").bytes().to_vec();
        assert_eq!(sql_bytes.len(), 32, "{sql}");
        assert_eq!(plan_bytes.len(), 32, "{sql}");
        (rows, sql_bytes, plan_bytes)
    };

    // 1. Coprocessor range scan: DistSQLContext captures tagger after GetPlanDigest.
    store.captured_tags.lock().clear();
    let (rows, sql_d, plan_d) = run_query(&mut s, "SELECT c FROM t_rg WHERE id BETWEEN 1 AND 2");
    assert_eq!(rows, vec![vec!["a".to_owned()], vec!["b".to_owned()]]);
    let captured = std::mem::take(&mut *store.captured_tags.lock());
    assert_eq!(captured.len(), 1, "{captured:?}");
    assert_eq!(captured[0].0, "cop");
    assert_eq!(
        captured[0].1,
        expected_tag_bytes(
            &sql_d,
            &plan_d,
            tipb::ResourceGroupTagLabel::ResourceGroupTagLabelRow
        )
    );

    // 2. PointGet by PK (text protocol).
    let (rows, sql_d, plan_d) = run_query(&mut s, "SELECT c FROM t_rg WHERE id = 1");
    assert_eq!(rows, vec![vec!["a".to_owned()]]);
    let captured = std::mem::take(&mut *store.captured_tags.lock());
    assert_eq!(captured.len(), 1, "{captured:?}");
    assert_eq!(captured[0].0, "get");
    assert_eq!(
        captured[0].1,
        expected_tag_bytes(
            &sql_d,
            &plan_d,
            tipb::ResourceGroupTagLabel::ResourceGroupTagLabelRow
        )
    );

    // 3. PointGet by unique index: index Get carries LabelIndex, row Get carries LabelRow.
    let (rows, sql_d, plan_d) = run_query(&mut s, "SELECT c FROM t_rg WHERE u = 10");
    assert_eq!(rows, vec![vec!["a".to_owned()]]);
    let captured = std::mem::take(&mut *store.captured_tags.lock());
    assert_eq!(captured.len(), 2, "{captured:?}");
    assert_eq!(captured[0].0, "get");
    assert_eq!(
        captured[0].1,
        expected_tag_bytes(
            &sql_d,
            &plan_d,
            tipb::ResourceGroupTagLabel::ResourceGroupTagLabelIndex
        )
    );
    assert_eq!(captured[1].0, "get");
    assert_eq!(
        captured[1].1,
        expected_tag_bytes(
            &sql_d,
            &plan_d,
            tipb::ResourceGroupTagLabel::ResourceGroupTagLabelRow
        )
    );

    // 4. Prepared PointGet fast path (ExecStmt.PointGet) + cached PointGetExecutor reuse.
    let info = block_on(s.prepare_stmt("SELECT c FROM t_rg WHERE id = ?")).unwrap();
    for (param_id, expected_c) in [(1i64, "a"), (2, "b")] {
        store.captured_tags.lock().clear();
        let mut rs = block_on(s.execute_prepared_stmt(
            info.stmt_id,
            vec![tidb_types::datum::new_int_datum(param_id)],
        ))
        .unwrap()
        .expect("a result set");
        let fields = rs.fields(&s).unwrap();
        assert_eq!(fields.len(), 1);
        assert_eq!(fields[0].column_name.l, "c");
        assert_eq!(
            fields[0].column_type.get_type(),
            tidb_base::mysql::TypeString
        );
        let rows = drain_text(&mut s, &mut rs);
        block_on(rs.close(&mut s)).unwrap();
        assert_eq!(rows, vec![vec![expected_c.to_owned()]]);
        let (_, sql_d) = s.vars().stmt_ctx().sql_digest();
        let (_, plan_d) = s.vars().stmt_ctx().get_plan_digest();
        let captured = std::mem::take(&mut *store.captured_tags.lock());
        assert_eq!(captured.len(), 1, "param {param_id}: {captured:?}");
        assert_eq!(captured[0].0, "get");
        assert_eq!(
            captured[0].1,
            expected_tag_bytes(
                sql_d.bytes(),
                plan_d.expect("plan digest").bytes(),
                tipb::ResourceGroupTagLabel::ResourceGroupTagLabelRow
            )
        );
    }
    s.drop_prepared_stmt(info.stmt_id).unwrap();

    // 5. BatchPointGet by PK.
    let (mut rows, sql_d, plan_d) = run_query(&mut s, "SELECT c FROM t_rg WHERE id IN (1, 2)");
    rows.sort();
    assert_eq!(rows, vec![vec!["a".to_owned()], vec!["b".to_owned()]]);
    let captured = std::mem::take(&mut *store.captured_tags.lock());
    assert_eq!(captured.len(), 1, "{captured:?}");
    assert_eq!(captured[0].0, "batch_get");
    assert_eq!(
        captured[0].1,
        expected_tag_bytes(
            &sql_d,
            &plan_d,
            tipb::ResourceGroupTagLabel::ResourceGroupTagLabelRow
        )
    );

    // 6. BatchPointGet by unique index: BatchGet on index keys (LabelIndex) then row keys (LabelRow).
    let (mut rows, sql_d, plan_d) = run_query(&mut s, "SELECT c FROM t_rg WHERE u IN (10, 20)");
    rows.sort();
    assert_eq!(rows, vec![vec!["a".to_owned()], vec!["b".to_owned()]]);
    let captured = std::mem::take(&mut *store.captured_tags.lock());
    assert_eq!(captured.len(), 2, "{captured:?}");
    assert_eq!(captured[0].0, "batch_get");
    assert_eq!(
        captured[0].1,
        expected_tag_bytes(
            &sql_d,
            &plan_d,
            tipb::ResourceGroupTagLabel::ResourceGroupTagLabelIndex
        )
    );
    assert_eq!(captured[1].0, "batch_get");
    assert_eq!(
        captured[1].1,
        expected_tag_bytes(
            &sql_d,
            &plan_d,
            tipb::ResourceGroupTagLabel::ResourceGroupTagLabelRow
        )
    );

    // 7. Explicit transaction (non-MaxTS snapshot) for PointGet & BatchPointGet by unique index:
    //    both phases carry the current statement's digests and the right row/index label.
    assert!(
        block_on(s.execute_stmt(parse("BEGIN"), "BEGIN"))
            .unwrap()
            .is_none()
    );
    let (rows, sql_d, plan_d) = run_query(&mut s, "SELECT c FROM t_rg WHERE u = 20");
    assert_eq!(rows, vec![vec!["b".to_owned()]]);
    let captured = std::mem::take(&mut *store.captured_tags.lock());
    assert_eq!(captured.len(), 2, "{captured:?}");
    assert_eq!(captured[0].0, "get");
    assert_eq!(
        captured[0].1,
        expected_tag_bytes(
            &sql_d,
            &plan_d,
            tipb::ResourceGroupTagLabel::ResourceGroupTagLabelIndex
        )
    );
    assert_eq!(captured[1].0, "get");
    assert_eq!(
        captured[1].1,
        expected_tag_bytes(
            &sql_d,
            &plan_d,
            tipb::ResourceGroupTagLabel::ResourceGroupTagLabelRow
        )
    );
    assert!(
        block_on(s.execute_stmt(parse("COMMIT"), "COMMIT"))
            .unwrap()
            .is_none()
    );
}

/// Fixture with `sbtest.sbtest1`, `tpch.{lineitem,part}`, and `tpcc.{customer,warehouse}` for
/// `statements_summary.TABLE_NAMES` and table-read privilege (ruling R29) parity tests (#892).
fn table_names_parity_info_schema() -> Arc<tidb_infoschema::InfoSchemaV2> {
    use tidb_model::{ColumnInfo, DBInfo, StatePublic, TableInfo};
    use tidb_parser::model::CIStr;
    use tidb_parser::types::FieldType;

    let col = |id: i64, name: &str, tp: u8, pk: bool| {
        let mut field_type = FieldType::new(tp);
        if pk {
            field_type.add_flag(tidb_base::mysql::PriKeyFlag | tidb_base::mysql::NotNullFlag);
        }
        Arc::new(ColumnInfo {
            id,
            name: CIStr::new(name),
            offset: (id - 1) as isize,
            field_type,
            state: StatePublic,
            ..Default::default()
        })
    };
    let make_table =
        |id: i64, dbid: i64, name: &str, cols: Vec<Arc<ColumnInfo>>, pk_is_handle: bool| {
            let max_column_id = cols.len() as i64;
            Arc::new(TableInfo {
                id,
                dbid,
                name: CIStr::new(name),
                columns: Some(cols),
                pk_is_handle,
                state: StatePublic,
                version: 5,
                max_column_id,
                ..Default::default()
            })
        };
    let make_db = |id: i64, name: &str, tables: Vec<Arc<TableInfo>>| {
        let mut db = DBInfo {
            id,
            name: CIStr::new(name),
            state: StatePublic,
            ..Default::default()
        };
        db.deprecated.tables = Some(tables);
        db
    };

    let sbtest = make_db(
        10,
        "sbtest",
        vec![make_table(
            110,
            10,
            "sbtest1",
            vec![
                col(1, "id", tidb_base::mysql::TypeLonglong, true),
                col(2, "k", tidb_base::mysql::TypeLong, false),
            ],
            true,
        )],
    );
    let tpch = make_db(
        11,
        "tpch",
        vec![
            make_table(
                111,
                11,
                "lineitem",
                vec![
                    col(1, "l_orderkey", tidb_base::mysql::TypeLong, false),
                    col(2, "l_partkey", tidb_base::mysql::TypeLong, false),
                    col(3, "l_shipmode", tidb_base::mysql::TypeLong, false),
                ],
                false,
            ),
            make_table(
                112,
                11,
                "part",
                vec![col(1, "p_partkey", tidb_base::mysql::TypeLong, true)],
                true,
            ),
            make_table(
                115,
                11,
                "orders",
                vec![
                    col(1, "o_orderkey", tidb_base::mysql::TypeLong, true),
                    col(2, "o_orderpriority", tidb_base::mysql::TypeLong, false),
                ],
                true,
            ),
        ],
    );
    let tpcc = make_db(
        12,
        "tpcc",
        vec![
            make_table(
                113,
                12,
                "customer",
                vec![
                    col(1, "c_w_id", tidb_base::mysql::TypeLong, false),
                    col(2, "c_discount", tidb_base::mysql::TypeLong, false),
                ],
                false,
            ),
            make_table(
                114,
                12,
                "warehouse",
                vec![
                    col(1, "w_id", tidb_base::mysql::TypeLong, true),
                    col(2, "w_tax", tidb_base::mysql::TypeLong, false),
                ],
                true,
            ),
        ],
    );

    let mut b = tidb_infoschema::new_builder(None, None, tidb_infoschema::new_data());
    block_on(b.init_with_db_infos(vec![sbtest, tpch, tpcc], vec![], vec![], 1)).unwrap();
    Arc::new(block_on(b.build(1)))
}

/// `statements_summary.TABLE_NAMES` matches Go v8.5.8 in both membership and table order (#892):
/// - uppercase `SELECT COUNT(*)` produces an empty `StmtCtx.tables` list and SQL `NULL` for
///   `TABLE_NAMES` (Go v8.5.8's `convertEmptyToNil` at `pkg/util/stmtsummary/reader.go:363` /
///   `v2/column.go:183`), matching Go's case-sensitive `expressionRewriter.Leave` check
///   (`v.F == "count"`);
/// - lowercase `SELECT count(*)` records `sbtest.sbtest1` (Go's `collectPrivsForCount` path);
/// - multi-table joins order tables by `WHERE`/expression column-visit order rather than `FROM`
///   order (`tpch.part,tpch.lineitem` for Q19; `tpcc.warehouse,tpcc.customer` for TPC-C).
#[test]
fn statements_summary_table_names_matches_go_membership_and_order() {
    use tidb_parser::auth::UserIdentity;

    // HashAgg / HashJoin workers run on the Tokio runtime.
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let _enter = rt.enter();

    let is = table_names_parity_info_schema();
    // Reads a single nullable text column (`Option<String>`) so SQL `NULL` (`None`) is
    // distinguished explicitly from `Some("")` or `Some("NULL")`.
    let read_nullable_col =
        |s: &mut Session, rs: &mut crate::ExecStmtResult| -> Vec<Option<String>> {
            let tp = rs.fields(s).unwrap()[0].column_type.clone();
            let mut out = Vec::new();
            let mut chk = rs.new_chunk().unwrap();
            loop {
                block_on(rs.next(s, &mut chk)).unwrap();
                if chk.num_rows() == 0 {
                    return out;
                }
                for i in 0..chk.num_rows() {
                    let d = chk.get_row(i).get_datum(0, &tp);
                    if d.is_null() {
                        out.push(None);
                    } else {
                        out.push(Some(String::from_utf8(d.to_string().unwrap()).unwrap()));
                    }
                }
            }
        };

    // Distinct current_db per case isolates process-wide statements_summary buckets (in
    // particular, uppercase and lowercase COUNT(*) share one normalized SQL digest).
    let cases: [(&str, &str, Option<&str>); 6] = [
        (
            "TableNamesCountUpper",
            "SELECT COUNT(*) FROM sbtest.sbtest1",
            None,
        ),
        (
            "TableNamesCountLower",
            "SELECT count(*) FROM sbtest.sbtest1",
            Some("sbtest.sbtest1"),
        ),
        (
            "TableNamesTpchQ19",
            "SELECT l_orderkey FROM tpch.lineitem, tpch.part WHERE p_partkey = l_partkey",
            Some("tpch.part,tpch.lineitem"),
        ),
        (
            "TableNamesTpccJoin",
            "SELECT w_tax, c_discount FROM tpcc.customer, tpcc.warehouse WHERE w_id = 1 AND c_w_id = w_id",
            Some("tpcc.warehouse,tpcc.customer"),
        ),
        (
            "TableNamesTpchQ12",
            "SELECT l_shipmode, SUM(CASE WHEN o_orderpriority = 1 THEN 1 ELSE 0 END) \
             FROM tpch.orders, tpch.lineitem WHERE o_orderkey = l_orderkey \
             GROUP BY l_shipmode ORDER BY l_shipmode",
            Some("tpch.orders,tpch.lineitem"),
        ),
        (
            "TableNamesGroupBySelectOrder",
            "SELECT l_shipmode FROM tpch.orders, tpch.lineitem \
             WHERE o_orderkey = 1 GROUP BY l_shipmode",
            Some("tpch.orders,tpch.lineitem"),
        ),
    ];

    for (schema, sql, want_table_names) in cases {
        let store = MockStore::new(10);
        let mut s = session(&store);
        s.set_domain_info_schema(Arc::clone(&is));
        s.vars_mut().current_db = schema.to_owned();
        s.core.sctx.vars.user = Some(UserIdentity {
            username: "root".to_owned(),
            hostname: "%".to_owned(),
            ..Default::default()
        });
        let mut rs = block_on(s.execute_stmt(parse(sql), sql))
            .unwrap_or_else(|e| panic!("{sql}: {e}"))
            .unwrap_or_else(|| panic!("{sql}: no record set"));
        drain_text(&mut s, &mut rs);
        block_on(rs.close(&mut s)).unwrap();
        if want_table_names.is_none() {
            assert!(
                s.vars().stmt_ctx().tables.is_empty(),
                "sql={sql}: expected empty StmtCtx.tables"
            );
        }

        let query = format!(
            "SELECT TABLE_NAMES FROM information_schema.statements_summary \
             WHERE SCHEMA_NAME = '{}'",
            schema.to_ascii_lowercase()
        );
        let mut rs = block_on(s.execute_stmt(parse(&query), &query))
            .unwrap_or_else(|e| panic!("{query}: {e}"))
            .expect("statements_summary record set");
        let rows = read_nullable_col(&mut s, &mut rs);
        block_on(rs.close(&mut s)).unwrap();
        assert_eq!(rows, vec![want_table_names.map(str::to_owned)], "sql={sql}");
    }

    // Prepared path: PlanCacheStmt.visit_infos must preserve `table_read_check_only` across
    // PREPARE -> EXECUTE.
    {
        let store = MockStore::new(10);
        let mut s = session(&store);
        s.set_domain_info_schema(Arc::clone(&is));
        s.vars_mut().current_db = "TableNamesTpccPrep".to_owned();
        s.core.sctx.vars.user = Some(UserIdentity {
            username: "root".to_owned(),
            hostname: "%".to_owned(),
            ..Default::default()
        });
        let prep_sql = "SELECT w_tax, c_discount FROM tpcc.customer, tpcc.warehouse \
                        WHERE w_id = ? AND c_w_id = w_id";
        let info = block_on(s.prepare_stmt(prep_sql)).unwrap();
        let mut rs = block_on(
            s.execute_prepared_stmt(info.stmt_id, vec![tidb_types::datum::new_int_datum(1)]),
        )
        .unwrap()
        .expect("prepared join record set");
        drain_text(&mut s, &mut rs);
        block_on(rs.close(&mut s)).unwrap();
        s.drop_prepared_stmt(info.stmt_id).unwrap();
        s.clean_closed_prepared_stmts();

        let query = "SELECT TABLE_NAMES FROM information_schema.statements_summary \
                     WHERE SCHEMA_NAME = 'tablenamestpccprep'";
        let mut rs = block_on(s.execute_stmt(parse(query), query))
            .unwrap()
            .expect("statements_summary record set");
        let rows = read_nullable_col(&mut s, &mut rs);
        block_on(rs.close(&mut s)).unwrap();
        assert_eq!(
            rows,
            vec![Some("tpcc.warehouse,tpcc.customer".to_owned())],
            "prepared sql={prep_sql}"
        );
    }
}

/// Skipping `table_read_check_only` entries in `get_db_table_info` does not relax table-read
/// privilege enforcement (ruling R29): a user without `SELECT` privilege still gets error `1142`
/// on uppercase `COUNT(*)`, lowercase `count(*)`, and both joins (#892).
#[test]
fn unauthorized_user_still_gets_1142_for_count_and_joins() {
    use tidb_base::mysql::PrivilegeType;
    use tidb_parser::auth::UserIdentity;
    use tidb_privilege::{Handle, MySQLPrivilege, UserPrivileges, UserRecord};

    let is = table_names_parity_info_schema();
    let mut p = MySQLPrivilege::new();
    p.add_user(UserRecord::new("%", "u_none", PrivilegeType(0)));
    let handle = Arc::new(Handle::new(p));

    for sql in [
        "SELECT COUNT(*) FROM sbtest.sbtest1",
        "SELECT count(*) FROM sbtest.sbtest1",
        "SELECT l_orderkey FROM tpch.lineitem, tpch.part WHERE p_partkey = l_partkey",
        "SELECT w_tax, c_discount FROM tpcc.customer, tpcc.warehouse WHERE w_id = 1 AND c_w_id = w_id",
    ] {
        let store = MockStore::new(10);
        let mut s = session(&store);
        s.set_domain_info_schema(Arc::clone(&is));
        s.vars_mut().current_db = "sbtest".to_owned();
        s.core.sctx.vars.user = Some(UserIdentity {
            username: "u_none".to_owned(),
            hostname: "%".to_owned(),
            ..Default::default()
        });
        s.set_privilege_manager(Some(Arc::new(UserPrivileges::new(
            "u_none",
            "%",
            Arc::clone(&handle),
        ))));
        let err = block_on(s.execute_stmt(parse(sql), sql))
            .err()
            .unwrap_or_else(|| panic!("`{sql}` must be denied for unauthorized user"));
        assert_eq!(blocked(&err), None, "`{sql}`: {err:?}");
        assert_eq!(err.code(), 1142, "`{sql}`: {err}");
        assert!(s.is_idle(), "`{sql}`: {}", s.state_snapshot());
        assert_eq!(s.vars().stmt_ctx().warning_count(), 0, "`{sql}`");
    }
}

/// Marking `rewrite_gby_exprs`'s column visits `table_read_check_only` preserves ruling R29's
/// column-level privilege enforcement: a user with `SELECT(id)` only still gets error `1143`
/// when grouping by an unauthorized column `k`.
#[test]
fn group_by_column_still_requires_select_privilege() {
    use tidb_base::mysql::{PrivilegeType, SelectPriv};
    use tidb_parser::auth::UserIdentity;
    use tidb_privilege::{ColumnsPrivRecord, Handle, MySQLPrivilege, UserPrivileges, UserRecord};

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let _enter = rt.enter();

    let is = table_names_parity_info_schema();
    let mut p = MySQLPrivilege::new();
    p.add_user(UserRecord::new("%", "u_id_only", PrivilegeType(0)));
    p.add_column_priv(ColumnsPrivRecord::new(
        "u_id_only",
        "%",
        "sbtest",
        "sbtest1",
        "id",
        SelectPriv,
    ));
    let handle = Arc::new(Handle::new(p));

    // Denied: `k` is referenced only in `GROUP BY`.
    {
        let store = MockStore::new(10);
        let mut s = session(&store);
        s.set_domain_info_schema(Arc::clone(&is));
        s.vars_mut().current_db = "sbtest".to_owned();
        s.core.sctx.vars.user = Some(UserIdentity {
            username: "u_id_only".to_owned(),
            hostname: "%".to_owned(),
            ..Default::default()
        });
        s.set_privilege_manager(Some(Arc::new(UserPrivileges::new(
            "u_id_only",
            "%",
            Arc::clone(&handle),
        ))));
        let sql = "SELECT COUNT(id) FROM sbtest.sbtest1 GROUP BY k";
        let err = block_on(s.execute_stmt(parse(sql), sql))
            .err()
            .unwrap_or_else(|| panic!("`{sql}` must be denied for SELECT(id)-only user"));
        assert_eq!(blocked(&err), None, "`{sql}`: {err:?}");
        assert_eq!(err.code(), 1143, "`{sql}`: {err}");
        assert!(
            err.to_string()
                .contains("for column 'k' in table 'sbtest1'"),
            "`{sql}`: {err}"
        );
        assert!(s.is_idle(), "`{sql}`: {}", s.state_snapshot());
    }

    // Allowed: grouping by the permitted column `id` succeeds.
    {
        let store = MockStore::new(10);
        let mut s = session(&store);
        s.set_domain_info_schema(Arc::clone(&is));
        s.vars_mut().current_db = "sbtest".to_owned();
        s.core.sctx.vars.user = Some(UserIdentity {
            username: "u_id_only".to_owned(),
            hostname: "%".to_owned(),
            ..Default::default()
        });
        s.set_privilege_manager(Some(Arc::new(UserPrivileges::new(
            "u_id_only",
            "%",
            Arc::clone(&handle),
        ))));
        let sql = "SELECT id FROM sbtest.sbtest1 GROUP BY id";
        let mut rs = block_on(s.execute_stmt(parse(sql), sql))
            .unwrap_or_else(|e| panic!("`{sql}` should succeed for SELECT(id)-only user: {e}"))
            .expect("record set");
        drain_text(&mut s, &mut rs);
        block_on(rs.close(&mut s)).unwrap();
    }
}

#[test]
fn set_var_div_precision_increment_affects_constant_folding_and_restores() {
    let store = MockStore::new(10);
    let mut s = session(&store);
    s.set_domain_info_schema(sbtest_info_schema());
    s.vars_mut().current_db = "sbtest".to_owned();

    // SET_VAR(div_precision_increment=8) refreshes SessionExprCtx before constant folding.
    let sql = "SELECT /*+ SET_VAR(div_precision_increment=8) */ 1/3";
    let mut rs = block_on(s.execute_stmt(parse(sql), sql))
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .expect("record set");
    let rows = drain_text(&mut s, &mut rs);
    block_on(rs.close(&mut s)).unwrap();
    assert_eq!(rows, vec![vec!["0.33333333".to_owned()]]);

    // After the statement closes, div_precision_increment is restored to 4.
    let sql2 = "SELECT 1/3";
    let mut rs2 = block_on(s.execute_stmt(parse(sql2), sql2))
        .unwrap_or_else(|e| panic!("{sql2}: {e}"))
        .expect("record set");
    let rows2 = drain_text(&mut s, &mut rs2);
    block_on(rs2.close(&mut s)).unwrap();
    assert_eq!(rows2, vec![vec!["0.3333".to_owned()]]);
}

/// SHOW1A (`specs/D12.12-show/spec.md`): `SHOW CREATE VIEW`, `SHOW CREATE SEQUENCE`, and
/// `SHOW CREATE DATABASE [IF NOT EXISTS]` through `Session` + `RecordSet`, verifying:
/// 1. Post-`next()` dynamic `VARCHAR` `flen` widening via `RecordSet::fields()` (including when
///    wrapped in `ProjectionExec` + `SelectionExec` from a `WHERE` clause),
/// 2. `1347` (`ErrWrongObject`) and `1049` (`ErrBadDB`),
/// 3. Dual `SELECT` + `SHOW VIEW` check on `SHOW CREATE VIEW` (`1142`), `AllPrivMask` check on
///    `SHOW CREATE SEQUENCE` (`1142`), and `db_is_visible` check on `SHOW CREATE DATABASE` (`1044`).
#[test]
fn show_create_view_sequence_database_runtime_flen_and_privileges() {
    use tidb_base::mysql::{
        InsertPriv, PrivilegeType, SelectPriv, ShowViewPriv, TypeLong, TypeLonglong, TypeVarchar,
    };
    use tidb_infoschema::infoschema_v2::{TableItem, new_data, new_info_schema_v2};
    use tidb_infoschema::tables::mock_table_from_meta;
    use tidb_model::{ColumnInfo, DBInfo, SequenceInfo, StatePublic, TableInfo, ViewInfo};
    use tidb_parser::auth::UserIdentity;
    use tidb_parser::model::{AlgorithmMerge, CIStr, SecurityInvoker};
    use tidb_privilege::{
        DbRecord, Handle, MySQLPrivilege, TablesPrivRecord, UserPrivileges, UserRecord,
    };
    use tidb_types::field_type::new_field_type;

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let _enter = rt.enter();

    let data = new_data();
    data.add_db(
        0,
        DBInfo {
            id: 1,
            name: CIStr::new("test"),
            charset: "utf8mb4".to_owned(),
            collate: "utf8mb4_bin".to_owned(),
            state: StatePublic,
            ..Default::default()
        },
    );
    data.add_db(
        0,
        DBInfo {
            id: 2,
            name: CIStr::new("secret_db"),
            charset: "latin1".to_owned(),
            collate: "latin1_bin".to_owned(),
            state: StatePublic,
            ..Default::default()
        },
    );

    let col = |id: i64, name: &str, offset: isize, tp: u8| {
        Arc::new(ColumnInfo {
            id,
            name: CIStr::new(name),
            offset,
            state: StatePublic,
            field_type: new_field_type(tp),
            ..Default::default()
        })
    };
    let tbl_base = Arc::new(TableInfo {
        id: 101,
        name: CIStr::new("tbl_base"),
        charset: "utf8mb4".to_owned(),
        collate: "utf8mb4_bin".to_owned(),
        state: StatePublic,
        columns: Some(vec![col(1, "id", 0, TypeLong)]),
        ..Default::default()
    });
    let v_alg = Arc::new(TableInfo {
        id: 102,
        name: CIStr::new("v_alg"),
        charset: "utf8mb4".to_owned(),
        collate: "utf8mb4_general_ci".to_owned(),
        state: StatePublic,
        columns: Some(vec![
            col(1, "c1", 0, TypeLong),
            col(2, "c2", 1, TypeVarchar),
        ]),
        view: Some(Box::new(ViewInfo {
            algorithm: AlgorithmMerge,
            definer: Some(Box::new(UserIdentity {
                username: "alice".to_owned(),
                hostname: "127.0.0.1".to_owned(),
                ..Default::default()
            })),
            security: SecurityInvoker,
            select_stmt: "SELECT `id` AS `c1`, 'ok' AS `c2` FROM `test`.`tbl_base`".to_owned(),
            ..Default::default()
        })),
        ..Default::default()
    });
    let seq_1 = Arc::new(TableInfo {
        id: 103,
        name: CIStr::new("seq_1"),
        charset: "utf8mb4".to_owned(),
        collate: "utf8mb4_bin".to_owned(),
        state: StatePublic,
        columns: Some(vec![col(1, "next_not_cached_value", 0, TypeLonglong)]),
        sequence: Some(Box::new(SequenceInfo {
            start: 1,
            increment: 1,
            min_value: 1,
            max_value: 1000,
            cache: true,
            cache_value: 10,
            cycle: false,
            comment: "seq comment".to_owned(),
        })),
        ..Default::default()
    });
    for ti in [tbl_base, v_alg, seq_1] {
        let item = TableItem {
            db_name: CIStr::new("test"),
            db_id: 1,
            table_name: ti.name.clone(),
            table_id: ti.id,
            schema_version: 0,
            tomb: false,
        };
        data.add(item, mock_table_from_meta(ti).unwrap());
    }
    let is = Arc::new(new_info_schema_v2(None, None, data));

    // 1. Execution + dynamic VARCHAR Flen widening (both direct ShowExec and ProjectionExec
    //    above LimitExec when sql_select_limit is active on NeedLimitRSRow statements).
    for (sql, select_limit) in [
        ("SHOW CREATE VIEW v_alg", u64::MAX),
        ("SHOW CREATE VIEW v_alg", 1),
        ("SHOW CREATE SEQUENCE seq_1", u64::MAX),
        ("SHOW CREATE DATABASE IF NOT EXISTS test", u64::MAX),
    ] {
        let store = MockStore::new(10);
        let mut s = session(&store);
        s.set_domain_info_schema(Arc::clone(&is));
        s.vars_mut().current_db = "test".to_owned();
        s.vars_mut().select_limit = select_limit;
        let mut rs = block_on(s.execute_stmt(parse(sql), sql))
            .unwrap_or_else(|e| panic!("`{sql}` failed: {e}"))
            .expect("record set");
        let mut chk = rs.new_chunk().unwrap();
        block_on(rs.next(&mut s, &mut chk)).unwrap();
        assert_eq!(chk.num_rows(), 1, "`{sql}` should return 1 row");
        let ddl_len = chk.get_row(0).get_bytes(1).len() as isize;
        assert!(ddl_len > 20, "unexpected short DDL ({ddl_len}) for `{sql}`");
        // As in Go `writeChunks`, `rs.Fields()` is read after the first `rs.Next()` so it
        // captures `ShowExec`'s widened runtime `VARCHAR` column length (not the plan's `5`).
        assert_eq!(
            rs.fields(&s).unwrap()[1].column_type.get_flen(),
            ddl_len,
            "post-next widened flen must match DDL byte length for `{sql}`"
        );
        block_on(rs.close(&mut s)).unwrap();
        assert!(s.is_idle(), "`{sql}`: {}", s.state_snapshot());
    }

    // 2. Wrong object (1347) and unknown database (1049).
    {
        let store = MockStore::new(10);
        let mut s = session(&store);
        s.set_domain_info_schema(Arc::clone(&is));
        s.vars_mut().current_db = "test".to_owned();
        for (sql, want_code) in [
            ("SHOW CREATE VIEW tbl_base", 1347),
            ("SHOW CREATE SEQUENCE v_alg", 1347),
            ("SHOW CREATE DATABASE nosuchdb", 1049),
        ] {
            let rs_or_err = block_on(s.execute_stmt(parse(sql), sql));
            let err = match rs_or_err {
                Err(e) => e,
                Ok(Some(mut rs)) => {
                    let mut chk = rs.new_chunk().unwrap();
                    let err = block_on(rs.next(&mut s, &mut chk)).unwrap_err();
                    let _ = block_on(rs.close(&mut s));
                    err
                }
                Ok(None) => panic!("`{sql}` returned Ok(None)"),
            };
            assert_eq!(err.code(), want_code, "`{sql}`: {err}");
        }
    }

    // 3. Privilege checks:
    //    - u_sel_only: SELECT only on test.v_alg -> denied (1142, needs SHOW VIEW too)
    //    - u_view_only: SHOW VIEW only on test.v_alg -> denied (1142, needs SELECT too)
    //    - u_both: SELECT | SHOW VIEW on test.v_alg -> allowed!
    //    - u_seq: InsertPriv on test.seq_1 -> allowed on seq_1, denied (1044) on invisible secret_db!
    let mut privs = MySQLPrivilege::new();
    for u in ["u_sel_only", "u_view_only", "u_both", "u_seq"] {
        privs.add_user(UserRecord::new("%", u, PrivilegeType(0)));
    }
    privs.add_table_priv(TablesPrivRecord::new(
        "u_sel_only",
        "%",
        "test",
        "v_alg",
        SelectPriv,
    ));
    privs.add_table_priv(TablesPrivRecord::new(
        "u_view_only",
        "%",
        "test",
        "v_alg",
        ShowViewPriv,
    ));
    privs.add_table_priv(TablesPrivRecord::new(
        "u_both",
        "%",
        "test",
        "v_alg",
        PrivilegeType(SelectPriv.0 | ShowViewPriv.0),
    ));
    privs.add_db(DbRecord::new("u_seq", "%", "test", InsertPriv));
    let handle = Arc::new(Handle::new(privs));

    let run_as = |user: &str, sql: &str| -> Result<(), Error> {
        let store = MockStore::new(10);
        let mut s = session(&store);
        s.set_domain_info_schema(Arc::clone(&is));
        s.vars_mut().current_db = "test".to_owned();
        s.core.sctx.vars.user = Some(UserIdentity {
            username: user.to_owned(),
            hostname: "%".to_owned(),
            auth_username: user.to_owned(),
            auth_hostname: "%".to_owned(),
            ..Default::default()
        });
        s.set_privilege_manager(Some(Arc::new(UserPrivileges::new(
            user,
            "%",
            Arc::clone(&handle),
        ))));
        let mut rs = block_on(s.execute_stmt(parse(sql), sql))?.expect("record set");
        let mut chk = rs.new_chunk().unwrap();
        let res = block_on(rs.next(&mut s, &mut chk));
        let _ = block_on(rs.close(&mut s));
        res
    };

    let e1 = run_as("u_sel_only", "SHOW CREATE VIEW v_alg").unwrap_err();
    assert_eq!(e1.code(), 1142, "{e1}");
    let e2 = run_as("u_view_only", "SHOW CREATE VIEW v_alg").unwrap_err();
    assert_eq!(e2.code(), 1142, "{e2}");
    run_as("u_both", "SHOW CREATE VIEW v_alg")
        .expect("SELECT + SHOW VIEW must allow SHOW CREATE VIEW");

    let e3 = run_as("u_sel_only", "SHOW CREATE SEQUENCE seq_1").unwrap_err();
    assert_eq!(e3.code(), 1142, "{e3}");
    run_as("u_seq", "SHOW CREATE SEQUENCE seq_1")
        .expect("AllPrivMask on test must allow SHOW CREATE SEQUENCE");

    run_as("u_seq", "SHOW CREATE DATABASE test")
        .expect("visible test db must allow SHOW CREATE DATABASE");
    let e4 = run_as("u_seq", "SHOW CREATE DATABASE secret_db").unwrap_err();
    assert_eq!(e4.code(), 1044, "{e4}");
}

/// User-variable `SET` with subqueries, multi-row `@acc := @acc + id`, compile-retry
/// `UserVars.types` rollback, and column metadata checks.
#[test]
fn set_subquery_and_multi_row_user_vars() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let store = MockStore::new(10);
    put_row(&store, 110, 1, 2, "one");
    put_row(&store, 110, 2, 2, "two");
    put_row(&store, 110, 3, 2, "three");

    let mut s = session(&store);
    s.set_domain_info_schema(sbtest_info_schema());
    s.load_common_global_variables_if_needed().unwrap();
    s.vars_mut().current_db = "test".to_owned();

    let read_i64_col = |s: &mut Session, sql: &str, expect_col_name: &str| -> Vec<i64> {
        let mut rs = rt
            .block_on(s.execute_stmt(parse(sql), sql))
            .unwrap_or_else(|e| panic!("{sql} failed: {e}"))
            .expect("result set");
        let fields = rs.fields(s).unwrap();
        assert_eq!(fields.len(), 1, "{sql}");
        assert_eq!(fields[0].column_as_name.o, expect_col_name, "{sql}");
        assert_eq!(
            fields[0].column_type.get_type(),
            tidb_base::mysql::TypeLonglong,
            "{sql}"
        );
        let mut out = Vec::new();
        let mut chk = rs.new_chunk().unwrap();
        loop {
            rt.block_on(rs.next(s, &mut chk)).unwrap();
            if chk.num_rows() == 0 {
                break;
            }
            for i in 0..chk.num_rows() {
                out.push(chk.get_row(i).get_int64(0));
            }
        }
        rt.block_on(rs.close(s)).unwrap();
        out
    };

    // 1. Autocommit `SET @v = (EXISTS (SELECT 1 FROM sbtest1))` evaluates a KV subquery via
    //    `stmt_has_subquery` + lazy `GetStmtReadTS` retry loop.
    assert!(
        rt.block_on(s.execute_stmt(
            parse("SET @v = (EXISTS (SELECT 1 FROM sbtest1))"),
            "SET @v = (EXISTS (SELECT 1 FROM sbtest1))"
        ))
        .unwrap()
        .is_none()
    );
    assert_eq!(read_i64_col(&mut s, "SELECT @v", "@v"), vec![1]);

    // 2. Inside explicit RR transaction, `SET @v2 = (EXISTS (SELECT 1 FROM sbtest1 WHERE id = 2))`
    //    reuses the transaction's exact `start_ts` without advancing the snapshot.
    rt.block_on(s.execute_stmt(parse("BEGIN"), "BEGIN"))
        .unwrap();
    let txn_start_ts = s.vars().state.txn_ctx.start_ts;
    assert!(txn_start_ts > 0);
    rt.block_on(s.execute_stmt(
        parse("SET @v2 = (EXISTS (SELECT 1 FROM sbtest1 WHERE id = 2))"),
        "SET @v2 = (EXISTS (SELECT 1 FROM sbtest1 WHERE id = 2))",
    ))
    .unwrap();
    assert_eq!(s.vars().state.txn_ctx.start_ts, txn_start_ts);
    assert_eq!(read_i64_col(&mut s, "SELECT @v2", "@v2"), vec![1]);
    rt.block_on(s.execute_stmt(parse("COMMIT"), "COMMIT"))
        .unwrap();

    // 3. Multi-row `SELECT @acc := @acc + id FROM sbtest1 ORDER BY id` accumulates 1, 3, 6.
    rt.block_on(s.execute_stmt(parse("SET @acc = 0"), "SET @acc = 0"))
        .unwrap();
    assert_eq!(
        read_i64_col(
            &mut s,
            "SELECT @acc := @acc + id FROM sbtest1 ORDER BY id",
            "@acc := @acc + id",
        ),
        vec![1, 3, 6]
    );
    assert_eq!(read_i64_col(&mut s, "SELECT @acc", "@acc"), vec![6]);

    // 4. Compile retry (`is_subquery_needs_read_ts`) restores `UserVars` before pass 2 so
    //    `SELECT @a, (@b := 456), EXISTS(SELECT 1 FROM sbtest1)` reads `@a` as string `'hello'`,
    //    writes `@b = 456` once, and returns matching column metadata on all three columns.
    rt.block_on(s.execute_stmt(parse("SET @a = 'hello'"), "SET @a = 'hello'"))
        .unwrap();
    let sql_retry = "SELECT @a, (@b := 456), EXISTS(SELECT 1 FROM sbtest1)";
    let mut rs = rt
        .block_on(s.execute_stmt(parse(sql_retry), sql_retry))
        .unwrap()
        .expect("result set");
    let fields = rs.fields(&s).unwrap();
    assert_eq!(fields.len(), 3);
    assert_eq!(fields[0].column_as_name.o, "@a");
    assert_eq!(
        fields[0].column_type.get_type(),
        tidb_base::mysql::TypeVarString
    );
    assert_eq!(
        fields[1].column_type.get_type(),
        tidb_base::mysql::TypeLonglong
    );
    let mut chk = rs.new_chunk().unwrap();
    rt.block_on(rs.next(&mut s, &mut chk)).unwrap();
    assert_eq!(chk.num_rows(), 1);
    assert_eq!(chk.get_row(0).get_string(0), b"hello");
    assert_eq!(chk.get_row(0).get_int64(1), 456);
    assert_eq!(chk.get_row(0).get_int64(2), 1);
    rt.block_on(rs.close(&mut s)).unwrap();
    assert_eq!(read_i64_col(&mut s, "SELECT @b", "@b"), vec![456]);

    // 5. `SET @a = ?` outside a prepared statement fails with Go's exact 1149 (not Blocked).
    let err = rt
        .block_on(s.execute_stmt(parse("SET @a = ?"), "SET @a = ?"))
        .err()
        .expect("SET @a = ? outside prepared statement must error");
    assert_eq!(err.code(), 1149, "{err}");
    assert!(
        tidb_base::blocked::blocked_by(&err).is_none(),
        "SET @a = ? must return a Go error, not Blocked: {err}"
    );

    // 6.-7. #1627 R1-S4: the uncorrelated KV subquery makes the statement plan twice (lazy
    //    `GetStmtReadTS`), but an assignment in a derived table or a CTE body runs in the
    //    executor, after the retry: it runs once.
    for (init, sql, var) in [
        (
            "SET @d = 0",
            "SELECT x.n FROM (SELECT @d := @d + 1 AS n) x WHERE EXISTS (SELECT 1 FROM sbtest1)",
            "@d",
        ),
        (
            "SET @c = 0",
            "WITH w AS (SELECT @c := @c + 1 AS n) SELECT n FROM w WHERE EXISTS (SELECT 1 FROM sbtest1)",
            "@c",
        ),
    ] {
        rt.block_on(s.execute_stmt(parse(init), init)).unwrap();
        assert_eq!(read_i64_col(&mut s, sql, "n"), vec![1], "{sql}");
        let check = format!("SELECT {var}");
        assert_eq!(read_i64_col(&mut s, &check, var), vec![1], "{sql}");
    }

    // 8. The same assignment in a scalar subquery would run once per plan: refused before
    //    planning (`tidb_executor::retry_guard`), and the variable is untouched.
    rt.block_on(s.execute_stmt(parse("SET @r = 0"), "SET @r = 0"))
        .unwrap();
    let sql = "SELECT (SELECT @r := @r + 1), EXISTS (SELECT 1 FROM sbtest1)";
    let err = rt
        .block_on(s.execute_stmt(parse(sql), sql))
        .err()
        .expect("retry-unsafe subquery must be refused");
    assert_eq!(err.code(), 1235, "{err}");
    assert!(
        String::from_utf8_lossy(&err.get_msg())
            .contains("a user variable assignment inside a subquery on tidb-rs"),
        "{err}"
    );
    assert_eq!(read_i64_col(&mut s, "SELECT @r", "@r"), vec![0]);
}

#[test]
fn text_protocol_prepare_execute_deallocate_parity() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let store = MockStore::new(10);
    put_row(&store, 110, 1, 2, "one");
    put_row(&store, 110, 2, 2, "two");
    put_row(&store, 110, 3, 2, "three");
    let mut s = session(&store);
    s.set_domain_info_schema(sbtest_info_schema());
    s.load_common_global_variables_if_needed().unwrap();
    s.vars_mut().current_db = "test".to_owned();
    let parse = |sql: &str| {
        tidb_parser::parse(sql, &tidb_parser::ParseOptions::default())
            .unwrap()
            .stmts
            .remove(0)
    };
    let exec_ok = |s: &mut Session, sql: &str| {
        let rs = rt
            .block_on(s.execute_stmt(parse(sql), sql))
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
        if let Some(mut rs) = rs {
            let mut chk = rs.new_chunk().unwrap();
            rt.block_on(rs.next(s, &mut chk)).unwrap();
            rt.block_on(rs.close(s)).unwrap();
        }
    };
    let exec_err = |s: &mut Session, sql: &str| {
        rt.block_on(s.execute_stmt(parse(sql), sql))
            .err()
            .unwrap_or_else(|| panic!("expected error for `{sql}`"))
    };
    let query_i64 = |s: &mut Session, sql: &str| -> Vec<Option<i64>> {
        let mut rs = rt
            .block_on(s.execute_stmt(parse(sql), sql))
            .unwrap_or_else(|e| panic!("{sql}: {e}"))
            .expect("expected result set");
        let mut out = Vec::new();
        let mut chk = rs.new_chunk().unwrap();
        loop {
            rt.block_on(rs.next(s, &mut chk)).unwrap();
            if chk.num_rows() == 0 {
                break;
            }
            for i in 0..chk.num_rows() {
                let row = chk.get_row(i);
                out.push(if row.is_null(0) {
                    None
                } else {
                    Some(row.get_int64(0))
                });
            }
        }
        rt.block_on(rs.close(s)).unwrap();
        out
    };
    let query_str = |s: &mut Session, sql: &str| -> Vec<Option<Vec<u8>>> {
        let mut rs = rt
            .block_on(s.execute_stmt(parse(sql), sql))
            .unwrap_or_else(|e| panic!("{sql}: {e}"))
            .expect("expected result set");
        let mut out = Vec::new();
        let mut chk = rs.new_chunk().unwrap();
        loop {
            rt.block_on(rs.next(s, &mut chk)).unwrap();
            if chk.num_rows() == 0 {
                break;
            }
            for i in 0..chk.num_rows() {
                let row = chk.get_row(i);
                out.push(if row.is_null(0) {
                    None
                } else {
                    Some(row.get_string(0).to_vec())
                });
            }
        }
        rt.block_on(rs.close(s)).unwrap();
        out
    };

    // 1. Basic PREPARE + EXECUTE ... USING + case-sensitive name + DEALLOCATE / DROP PREPARE.
    exec_ok(
        &mut s,
        "PREPARE s1 FROM 'SELECT c FROM sbtest1 WHERE id = ?'",
    );
    exec_ok(&mut s, "SET @id = 2");
    assert_eq!(
        query_str(&mut s, "EXECUTE s1 USING @id"),
        vec![Some(b"two".to_vec())]
    );

    // Case-sensitive statement names: `S1` != `s1` -> 8111 (ErrStmtNotFound).
    assert_eq!(exec_err(&mut s, "EXECUTE S1 USING @id").code(), 8111);
    assert_eq!(exec_err(&mut s, "DEALLOCATE PREPARE S1").code(), 8111);

    // Parameter count mismatch -> 8112.
    assert_eq!(exec_err(&mut s, "EXECUTE s1").code(), 8112);
    assert_eq!(exec_err(&mut s, "EXECUTE s1 USING @id, @id").code(), 8112);

    // Undefined USING variable evaluates to NULL.
    exec_ok(&mut s, "PREPARE s_null FROM 'SELECT ?'");
    assert_eq!(
        query_str(&mut s, "EXECUTE s_null USING @no_such_var"),
        vec![None]
    );
    exec_ok(&mut s, "DROP PREPARE s_null");
    assert_eq!(exec_err(&mut s, "DEALLOCATE PREPARE s_null").code(), 8111);

    // 2. Binary literal preserved across `SET @h = 0x6162; EXECUTE ... USING @h`.
    exec_ok(&mut s, "SET @h = 0x6162");
    exec_ok(&mut s, "PREPARE s_hex FROM 'SELECT ?'");
    assert_eq!(
        query_str(&mut s, "EXECUTE s_hex USING @h"),
        vec![Some(b"ab".to_vec())]
    );
    exec_ok(&mut s, "DEALLOCATE PREPARE s_hex");

    // 3. `PREPARE s FROM @sql_var`: valid string, unset -> syntax error near 'NULL',
    //    explicit NULL -> syntax error near 'NULL', numeric -> syntax error near '123'.
    exec_ok(&mut s, "SET @sql = 'SELECT ? + 10'");
    exec_ok(&mut s, "PREPARE s_var FROM @sql");
    exec_ok(&mut s, "SET @x = 5");
    assert_eq!(query_i64(&mut s, "EXECUTE s_var USING @x"), vec![Some(15)]);
    // Non-PointGet `EXECUTE` sets `QueryString` to the prepared statement's SQL text
    // (`executePlan.Stmt.Text()`, Go `pkg/executor/adapter.go:678`).
    let qs = s
        .core
        .sctx
        .value(crate::session::QueryString)
        .and_then(|v| v.downcast_ref::<String>())
        .cloned()
        .unwrap_or_default();
    assert_eq!(qs, "SELECT ? + 10");
    exec_ok(&mut s, "DEALLOCATE PREPARE s_var");

    assert_eq!(
        exec_err(&mut s, "PREPARE s_bad1 FROM @unset_var").code(),
        1064
    );
    exec_ok(&mut s, "SET @null_sql = NULL");
    assert_eq!(
        exec_err(&mut s, "PREPARE s_bad2 FROM @null_sql").code(),
        1064
    );
    exec_ok(&mut s, "SET @num_sql = 123");
    assert_eq!(
        exec_err(&mut s, "PREPARE s_bad3 FROM @num_sql").code(),
        1064
    );

    // 4. Multi-statement rejected (8115) and nested PREPARE/EXECUTE/DEALLOCATE rejected (1295).
    assert_eq!(
        exec_err(&mut s, "PREPARE s_multi FROM 'SELECT 1; SELECT 2'").code(),
        8115
    );
    assert_eq!(
        exec_err(
            &mut s,
            "PREPARE s_nest1 FROM 'PREPARE s2 FROM \"SELECT 1\"'"
        )
        .code(),
        1295
    );
    assert_eq!(
        exec_err(&mut s, "PREPARE s_nest2 FROM 'EXECUTE s1'").code(),
        1295
    );
    assert_eq!(
        exec_err(&mut s, "PREPARE s_nest3 FROM 'DEALLOCATE PREPARE s1'").code(),
        1295
    );

    // 5. Explicit transaction: BEGIN; SET; PREPARE; EXECUTE; immediate DEALLOCATE; COMMIT.
    exec_ok(&mut s, "BEGIN");
    exec_ok(&mut s, "SET @txv = 3");
    exec_ok(
        &mut s,
        "PREPARE s_tx FROM 'SELECT c FROM sbtest1 WHERE id = ?'",
    );
    assert_eq!(
        query_str(&mut s, "EXECUTE s_tx USING @txv"),
        vec![Some(b"three".to_vec())]
    );
    exec_ok(&mut s, "DEALLOCATE PREPARE s_tx");
    // Unlike binary COM_STMT_CLOSE, text DEALLOCATE removes immediately even inside a txn.
    assert_eq!(exec_err(&mut s, "EXECUTE s_tx USING @txv").code(), 8111);
    exec_ok(&mut s, "COMMIT");

    // 6. PREPARE wrapping EXPLAIN, SHOW, SET @a = ?, and SET @v = (SELECT COUNT(*) FROM sbtest1).
    exec_ok(
        &mut s,
        "PREPARE s_exp FROM 'EXPLAIN SELECT c FROM sbtest1 WHERE id = ?'",
    );
    exec_ok(&mut s, "EXECUTE s_exp USING @id");
    exec_ok(&mut s, "DEALLOCATE PREPARE s_exp");

    exec_ok(&mut s, "PREPARE s_show FROM 'SHOW DATABASES'");
    exec_ok(&mut s, "EXECUTE s_show");
    exec_ok(&mut s, "DEALLOCATE PREPARE s_show");

    exec_ok(&mut s, "PREPARE s_set FROM 'SET @out_v = ? + 1'");
    exec_ok(&mut s, "EXECUTE s_set USING @id");
    assert_eq!(query_i64(&mut s, "SELECT @out_v"), vec![Some(3)]);
    exec_ok(&mut s, "DEALLOCATE PREPARE s_set");

    exec_ok(
        &mut s,
        "PREPARE s_subq FROM 'SET @cnt = (SELECT COUNT(*) FROM sbtest1)'",
    );
    exec_ok(&mut s, "EXECUTE s_subq");
    assert_eq!(query_i64(&mut s, "SELECT @cnt"), vec![Some(3)]);
    exec_ok(&mut s, "DEALLOCATE PREPARE s_subq");

    // 7. Type change on USING variable recompiles cleanly (INT -> VARCHAR).
    exec_ok(&mut s, "PREPARE s_tc FROM 'SELECT ?'");
    exec_ok(&mut s, "SET @tc = 100");
    assert_eq!(query_i64(&mut s, "EXECUTE s_tc USING @tc"), vec![Some(100)]);
    exec_ok(&mut s, "SET @tc = 'abc'");
    assert_eq!(
        query_str(&mut s, "EXECUTE s_tc USING @tc"),
        vec![Some(b"abc".to_vec())]
    );
    exec_ok(&mut s, "DEALLOCATE PREPARE s_tc");
    exec_ok(&mut s, "DEALLOCATE PREPARE s1");

    // 8. Go-bug-kept #934: repeated same-name PREPARE leaks old IDs in `prepared_stmts`
    //    (without mutating process-global `MaxPreparedStmtCountValue` across parallel tests),
    //    and a dangling `prepared_stmt_name_to_id` entry (the state left when `AddPreparedStmt`
    //    rejects with 1461) causes `DEALLOCATE PREPARE` to return 1105 `invalid PlanCacheStmt type`.
    let before_cnt = s.vars().state.prepared_stmts.len();
    exec_ok(&mut s, "PREPARE leak_s FROM 'SELECT 1'");
    exec_ok(&mut s, "PREPARE leak_s FROM 'SELECT 2'");
    exec_ok(&mut s, "PREPARE leak_s FROM 'SELECT 3'");
    assert_eq!(
        s.vars().state.prepared_stmts.len(),
        before_cnt + 3,
        "repeated same-name PREPARE must leak old IDs in prepared_stmts (Go #934)"
    );
    s.vars_mut()
        .state
        .prepared_stmt_name_to_id
        .insert("dangling_1461".to_owned(), u32::MAX);
    let err_1105 = exec_err(&mut s, "DEALLOCATE PREPARE dangling_1461");
    assert_eq!(
        tidb_base::terror::to_sql_error(&err_1105).code,
        1105,
        "{err_1105}"
    );
    assert!(
        err_1105.to_string().contains("invalid PlanCacheStmt type"),
        "{err_1105}"
    );
    // Withdraw the three intentionally leaked `leak_s` statements from global `PreparedStmtCount`.
    s.close();
}

#[test]
fn hypo_index_ddl_explain_and_show_create_table() {
    use tidb_model::{ColumnInfo, StatePublic, TableInfo};
    use tidb_parser::model::CIStr;
    use tidb_parser::types::FieldType;

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let store = MockStore::new(100);
    let make_t = |id: i64| {
        let col = |cid: i64, name: &str| {
            Arc::new(ColumnInfo {
                id: cid,
                name: CIStr::new(name),
                offset: (cid - 1) as isize,
                field_type: FieldType::new(tidb_base::mysql::TypeLong),
                state: StatePublic,
                ..Default::default()
            })
        };
        TableInfo {
            id,
            dbid: 2,
            name: CIStr::new("t"),
            columns: Some(vec![col(1, "a"), col(2, "b"), col(3, "c")]),
            state: StatePublic,
            version: 5,
            max_column_id: 3,
            ..Default::default()
        }
    };
    let mut s = session(&store);
    s.set_domain_info_schema(sbtest_info_schema_and(1, None, vec![make_t(120)]));
    s.load_common_global_variables_if_needed().unwrap();
    s.vars_mut().current_db = "test".to_owned();

    let parse = |sql: &str| {
        tidb_parser::parse(sql, &tidb_parser::ParseOptions::default())
            .unwrap()
            .stmts
            .remove(0)
    };
    let exec_ok = |s: &mut Session, sql: &str| {
        let rs = rt
            .block_on(s.execute_stmt(parse(sql), sql))
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
        if let Some(mut rs) = rs {
            let mut chk = rs.new_chunk().unwrap();
            rt.block_on(rs.next(s, &mut chk)).unwrap();
            rt.block_on(rs.close(s)).unwrap();
        }
    };
    let exec_err = |s: &mut Session, sql: &str| {
        rt.block_on(s.execute_stmt(parse(sql), sql))
            .err()
            .unwrap_or_else(|| panic!("expected error for `{sql}`"))
    };
    let query_rows = |s: &mut Session, sql: &str| -> Vec<Vec<String>> {
        let mut rs = rt
            .block_on(s.execute_stmt(parse(sql), sql))
            .unwrap_or_else(|e| panic!("{sql}: {e}"))
            .expect("expected result set");
        let ncols = rs.fields(s).unwrap().len();
        let mut out = Vec::new();
        let mut chk = rs.new_chunk().unwrap();
        loop {
            rt.block_on(rs.next(s, &mut chk)).unwrap();
            if chk.num_rows() == 0 {
                break;
            }
            for i in 0..chk.num_rows() {
                let row = chk.get_row(i);
                let mut r = Vec::with_capacity(ncols);
                for c in 0..ncols {
                    r.push(if row.is_null(c) {
                        "NULL".to_owned()
                    } else {
                        String::from_utf8_lossy(row.get_string(c)).into_owned()
                    });
                }
                out.push(r);
            }
        }
        rt.block_on(rs.close(s)).unwrap();
        out
    };

    // 1. Baseline EXPLAIN before hypo index: TableFullScan.
    let plan0 = query_rows(&mut s, "EXPLAIN SELECT a FROM t WHERE a = 1");
    assert!(
        plan0.iter().any(|r| r[0].contains("TableFullScan")),
        "expected TableFullScan before hypo index: {plan0:?}"
    );

    // 2. CREATE INDEX ... TYPE HYPO + SHOW CREATE TABLE + EXPLAIN (plan:136-149).
    exec_ok(&mut s, "CREATE INDEX hypo_a TYPE HYPO ON t (a)");
    exec_ok(&mut s, "CREATE INDEX hypo_bc TYPE HYPO ON t (b, c)");
    let show = query_rows(&mut s, "SHOW CREATE TABLE t");
    let ddl = &show[0][1];
    assert!(
        ddl.contains("KEY `hypo_a` (`a`) /* HYPO INDEX */")
            && ddl.contains("KEY `hypo_bc` (`b`,`c`) /* HYPO INDEX */"),
        "expected hypo indexes in SHOW CREATE TABLE:\n{ddl}"
    );
    let plan1 = query_rows(&mut s, "EXPLAIN SELECT a FROM t WHERE a = 1");
    assert!(
        plan1
            .iter()
            .any(|r| r[0].contains("IndexRangeScan") && r[3].contains("index:hypo_a(a)")),
        "expected IndexRangeScan on hypo_a: {plan1:?}"
    );

    // Duplicate hypo index name returns Go's conflict error.
    let dup = exec_err(&mut s, "CREATE INDEX hypo_a TYPE HYPO ON t (a)");
    assert!(
        dup.to_string().contains("conflict hypo index name hypo_a"),
        "unexpected duplicate error: {dup}"
    );

    // 3. DROP HYPO INDEX + missing error (1091) vs IF EXISTS (plan:139-141, 150).
    exec_ok(&mut s, "DROP HYPO INDEX hypo_a ON t");
    exec_ok(&mut s, "DROP HYPO INDEX hypo_bc ON t");
    let show_after = query_rows(&mut s, "SHOW CREATE TABLE t");
    assert!(
        !show_after[0][1].contains("HYPO INDEX"),
        "expected no hypo indexes after drop:\n{}",
        show_after[0][1]
    );
    let missing = exec_err(&mut s, "DROP HYPO INDEX hypo_a ON t");
    assert_eq!(
        tidb_base::terror::to_sql_error(&missing).code,
        1091,
        "{missing}"
    );
    exec_ok(&mut s, "DROP HYPO INDEX IF EXISTS hypo_a ON t");

    // 4. CREATE UNIQUE INDEX ... TYPE HYPO -> EXPLAIN picks Point_Get (plan:151-152).
    exec_ok(&mut s, "CREATE UNIQUE INDEX hypo_a TYPE HYPO ON t (a)");
    let plan2 = query_rows(&mut s, "EXPLAIN SELECT a FROM t WHERE a = 1");
    assert!(
        plan2
            .iter()
            .any(|r| r[0].contains("Point_Get") && r[3].contains("index:hypo_a(a)")),
        "expected Point_Get on unique hypo_a: {plan2:?}"
    );

    // 5. Recreating table t (new table ID) preserves SessionVars.hypo_indexes (plan:155-162).
    s.set_domain_info_schema(sbtest_info_schema_and(2, None, vec![make_t(121)]));
    let plan3 = query_rows(&mut s, "EXPLAIN SELECT a FROM t");
    assert!(
        plan3
            .iter()
            .any(|r| r[0].contains("IndexFullScan") && r[3].contains("index:hypo_a(a)")),
        "expected IndexFullScan on persisted hypo_a after table recreate: {plan3:?}"
    );

    // 6. Plain SELECT ignores hypothetical indexes (Go planbuilder.go:1343 InExplainStmt gate).
    let rows = query_rows(&mut s, "SELECT a FROM t WHERE a = 1");
    assert!(rows.is_empty(), "empty mock table returns 0 rows: {rows:?}");

    // 7. Options (COMMENT, INVISIBLE) and Go-aligned validation errors.
    exec_ok(
        &mut s,
        "CREATE INDEX hypo_opt ON t (b) COMMENT 'note' INVISIBLE TYPE HYPO",
    );
    let show_opt = query_rows(&mut s, "SHOW CREATE TABLE t");
    assert!(
        show_opt[0][1]
            .contains("KEY `hypo_opt` (`b`) /*!80000 INVISIBLE */ COMMENT 'note' /* HYPO INDEX */"),
        "expected COMMENT + INVISIBLE + HYPO INDEX in SHOW CREATE TABLE:\n{}",
        show_opt[0][1]
    );
    assert_eq!(
        tidb_base::terror::to_sql_error(&exec_err(
            &mut s,
            "CREATE INDEX bad_col TYPE HYPO ON t (no_such_col)"
        ))
        .code,
        1072
    );
    assert_eq!(
        tidb_base::terror::to_sql_error(&exec_err(
            &mut s,
            "CREATE INDEX dup_col TYPE HYPO ON t (a, a)"
        ))
        .code,
        1060
    );
    assert_eq!(
        tidb_base::terror::to_sql_error(&exec_err(
            &mut s,
            "CREATE INDEX `PRIMARY` TYPE HYPO ON t (a)"
        ))
        .code,
        1280
    );
    assert_eq!(
        tidb_base::terror::to_sql_error(&exec_err(
            &mut s,
            "CREATE FULLTEXT INDEX ft_idx TYPE HYPO ON t (a)"
        ))
        .code,
        8200
    );
    assert_eq!(
        tidb_base::terror::to_sql_error(&exec_err(
            &mut s,
            "CREATE INDEX glob_idx TYPE HYPO ON t (a) GLOBAL"
        ))
        .code,
        8200
    );
    // Non-hypo CREATE INDEX / DROP INDEX remain refused by the read-only planner.
    assert!(
        exec_err(&mut s, "CREATE INDEX real_idx ON t (a)")
            .to_string()
            .contains("blocked-by:X")
    );
    assert!(
        exec_err(&mut s, "DROP INDEX real_idx ON t")
            .to_string()
            .contains("blocked-by:X")
    );
}

#[test]
fn hypo_index_ddl_ends_open_txn_on_error() {
    use tidb_model::{ColumnInfo, StatePublic, TableInfo};
    use tidb_parser::model::CIStr;
    use tidb_parser::types::FieldType;
    use tidb_sessiontxn::sctx::LazyTxn as _;

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let store = MockStore::new(100);
    let col = |cid: i64, name: &str| {
        Arc::new(ColumnInfo {
            id: cid,
            name: CIStr::new(name),
            offset: (cid - 1) as isize,
            field_type: FieldType::new(tidb_base::mysql::TypeLong),
            state: StatePublic,
            ..Default::default()
        })
    };
    let tbl = TableInfo {
        id: 120,
        dbid: 2,
        name: CIStr::new("t"),
        columns: Some(vec![col(1, "a"), col(2, "b")]),
        state: StatePublic,
        version: 5,
        max_column_id: 2,
        ..Default::default()
    };
    let mut s = session(&store);
    s.set_domain_info_schema(sbtest_info_schema_and(1, None, vec![tbl]));
    s.load_common_global_variables_if_needed().unwrap();
    s.vars_mut().current_db = "test".to_owned();

    let parse = |sql: &str| {
        tidb_parser::parse(sql, &tidb_parser::ParseOptions::default())
            .unwrap()
            .stmts
            .remove(0)
    };
    let exec_ok = |s: &mut Session, sql: &str| {
        let rs = rt
            .block_on(s.execute_stmt(parse(sql), sql))
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
        if let Some(mut rs) = rs {
            let mut chk = rs.new_chunk().unwrap();
            rt.block_on(rs.next(s, &mut chk)).unwrap();
            rt.block_on(rs.close(s)).unwrap();
        }
    };
    let exec_err = |s: &mut Session, sql: &str| {
        rt.block_on(s.execute_stmt(parse(sql), sql))
            .err()
            .unwrap_or_else(|| panic!("expected error for `{sql}`"))
    };

    // 1. Succeeding hypo DDL inside BEGIN ends the explicit transaction.
    exec_ok(&mut s, "BEGIN");
    exec_ok(&mut s, "SELECT a FROM t");
    assert!(s.vars().in_txn() && s.core.sctx.txn.valid());
    exec_ok(&mut s, "CREATE INDEX hypo_a TYPE HYPO ON t (a)");
    assert!(!s.vars().in_txn(), "succeeding hypo DDL must clear in_txn");
    assert!(!s.core.sctx.txn.valid(), "succeeding hypo DDL must end txn");

    // 2. Failing CREATE INDEX ... TYPE HYPO (duplicate name) inside BEGIN must still end
    //    the transaction (Go DDLExec.Next calls sessiontxn.NewTxnInStmt before execution).
    exec_ok(&mut s, "BEGIN");
    exec_ok(&mut s, "SELECT a FROM t");
    assert!(s.vars().in_txn() && s.core.sctx.txn.valid());
    let ts_before_dup = s.core.sctx.txn.start_ts();
    let dup = exec_err(&mut s, "CREATE INDEX hypo_a TYPE HYPO ON t (a)");
    assert!(dup.to_string().contains("conflict hypo index name hypo_a"));
    assert!(
        !s.vars().in_txn(),
        "failing CREATE HYPO INDEX must end explicit txn (in_txn=false)"
    );
    assert!(
        !s.core.sctx.txn.valid(),
        "failing CREATE HYPO INDEX must invalidate txn"
    );
    // Next SELECT runs in a fresh autocommit snapshot (not the old BEGIN start_ts).
    let log_len_before_select = store.log.lock().len();
    exec_ok(&mut s, "SELECT a FROM t");
    let new_begins: Vec<String> = store.log.lock()[log_len_before_select..]
        .iter()
        .filter(|e| e.starts_with("begin "))
        .cloned()
        .collect();
    assert!(
        !new_begins.is_empty(),
        "expected fresh snapshot begin after failing hypo DDL, log={:?}",
        &store.log.lock()[log_len_before_select..]
    );
    let fresh_ts: u64 = new_begins[0]
        .strip_prefix("begin ")
        .unwrap()
        .parse()
        .unwrap();
    assert!(
        fresh_ts > ts_before_dup,
        "expected fresh_ts ({fresh_ts}) > ts_before_dup ({ts_before_dup})"
    );
    assert!(!s.vars().in_txn() && !s.core.sctx.txn.valid());

    // 3. Failing DROP HYPO INDEX (1091 missing) inside BEGIN must also end the transaction.
    exec_ok(&mut s, "BEGIN");
    exec_ok(&mut s, "SELECT a FROM t");
    assert!(s.vars().in_txn() && s.core.sctx.txn.valid());
    let missing = exec_err(&mut s, "DROP HYPO INDEX nosuch ON t");
    assert_eq!(tidb_base::terror::to_sql_error(&missing).code, 1091);
    assert!(
        !s.vars().in_txn(),
        "failing DROP HYPO INDEX must end explicit txn (in_txn=false)"
    );
    assert!(
        !s.core.sctx.txn.valid(),
        "failing DROP HYPO INDEX must invalidate txn"
    );

    // 4. Same under autocommit = 0: failing hypo DDL ends the implicit txn and the next
    //    SELECT opens a fresh snapshot.
    s.vars_mut()
        .set_status_flag(tidb_base::mysql::ServerStatusAutocommit, false);
    exec_ok(&mut s, "SELECT a FROM t");
    assert!(s.vars().in_txn() && s.core.sctx.txn.valid());
    let ts_ac0 = s.core.sctx.txn.start_ts();
    let dup2 = exec_err(&mut s, "CREATE INDEX hypo_a TYPE HYPO ON t (a)");
    assert!(dup2.to_string().contains("conflict hypo index name hypo_a"));
    assert!(
        !s.vars().in_txn(),
        "failing hypo DDL under autocommit=0 must clear in_txn"
    );
    assert!(
        !s.core.sctx.txn.valid(),
        "failing hypo DDL under autocommit=0 must end txn"
    );
    exec_ok(&mut s, "SELECT a FROM t");
    assert!(s.vars().in_txn() && s.core.sctx.txn.valid());
    let ts_ac0_after = s.core.sctx.txn.start_ts();
    assert!(
        ts_ac0_after > ts_ac0,
        "expected fresh snapshot under autocommit=0: {ts_ac0_after} > {ts_ac0}"
    );
}

#[test]
fn csd1_metrics_tables_and_tidb_servers_info_sql_e2e() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let store = MockStore::new(100);
    let mut s = session(&store);
    s.set_domain_info_schema(sbtest_info_schema_and(1, None, Vec::new()));
    s.load_common_global_variables_if_needed().unwrap();

    let parse = |sql: &str| {
        tidb_parser::parse(sql, &tidb_parser::ParseOptions::default())
            .unwrap()
            .stmts
            .remove(0)
    };
    let query_rows = |s: &mut Session, sql: &str| -> Vec<Vec<String>> {
        let mut rs = rt
            .block_on(s.execute_stmt(parse(sql), sql))
            .unwrap_or_else(|e| panic!("{sql}: {e}"))
            .expect("query returns recordset");
        let fields = rs.fields(s).unwrap();
        let mut out = Vec::new();
        let mut chk = rs.new_chunk().unwrap();
        loop {
            rt.block_on(rs.next(s, &mut chk)).unwrap();
            if chk.num_rows() == 0 {
                break;
            }
            for r in 0..chk.num_rows() {
                let row = chk.get_row(r);
                let mut vals = Vec::with_capacity(fields.len());
                for (c, f) in fields.iter().enumerate() {
                    if row.is_null(c) {
                        vals.push("<NULL>".to_owned());
                    } else {
                        let d = row.get_datum(c, &f.column_type);
                        vals.push(
                            String::from_utf8_lossy(&d.to_string().unwrap_or_default())
                                .into_owned(),
                        );
                    }
                }
                out.push(vals);
            }
        }
        rt.block_on(rs.close(s)).unwrap();
        out
    };

    let cnt = query_rows(
        &mut s,
        "SELECT COUNT(*) FROM INFORMATION_SCHEMA.METRICS_TABLES",
    );
    assert_eq!(
        cnt,
        vec![vec![
            tidb_infoschema::metric_table_def::METRIC_TABLE_MAP
                .len()
                .to_string()
        ]]
    );
    let wal = query_rows(
        &mut s,
        "SELECT TABLE_NAME, LABELS, QUANTILE FROM INFORMATION_SCHEMA.METRICS_TABLES WHERE TABLE_NAME = 'etcd_wal_fsync_duration'",
    );
    assert_eq!(
        wal,
        vec![vec![
            "etcd_wal_fsync_duration".to_owned(),
            "instance".to_owned(),
            "0.99".to_owned(),
        ]]
    );

    // Ensure no global InfoSyncer is registered so the `--schema-sync=false` fallback runs.
    tidb_domain::infosync::clear_global_info_syncer();
    let servers = query_rows(
        &mut s,
        "SELECT DDL_ID, LABELS FROM INFORMATION_SCHEMA.TIDB_SERVERS_INFO",
    );
    assert_eq!(servers.len(), 1);
    assert_eq!(servers[0][0], "local");
    assert!(
        servers[0][1].contains("role=read-only"),
        "expected role=read-only label in local fallback, got: {:?}",
        servers[0]
    );
}

/// Session-scope system-variable `SET`, `SET NAMES` and `SET CHARACTER SET` run on the new stack
/// (`SetExecutor.setSysVariable` / `setCharset` / `getVarValue`, `pkg/executor/set.go`);
/// `SET GLOBAL`, `tidb_snapshot` and `tx_read_ts` stop at the planner boundary before open.
#[test]
fn session_system_variable_set() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let store = MockStore::new(10);
    let mut s = session(&store);
    s.load_common_global_variables_if_needed().unwrap();
    let exec = |s: &mut Session, sql: &str| -> Result<(), tidb_base::Error> {
        let r = rt.block_on(s.execute_stmt(parse(sql), sql))?;
        assert!(r.is_none(), "{sql} returned a result set");
        Ok(())
    };
    let sys = |s: &Session, name: &str| s.vars().get_system_var(name).0;

    // `SET x`, `SET SESSION x`, `SET @@session.x`, `SET LOCAL x`; the hooks run (sql_mode bits).
    exec(&mut s, "SET sql_mode = 'ansi_quotes,no_backslash_escapes'").unwrap();
    assert_eq!(sys(&s, "sql_mode"), "ANSI_QUOTES,NO_BACKSLASH_ESCAPES");
    assert!(tidb_base::mysql::SQLMode(s.vars().sql_mode).has_ansi_quotes_mode());
    exec(&mut s, "SET SESSION div_precision_increment = 8").unwrap();
    assert_eq!(sys(&s, "div_precision_increment"), "8");
    assert_eq!(s.vars().div_precision_increment, 8);
    exec(&mut s, "SET @@session.time_zone = '+08:00'").unwrap();
    assert_eq!(sys(&s, "time_zone"), "+08:00");
    exec(&mut s, "SET LOCAL group_concat_max_len = 2048").unwrap();
    assert_eq!(sys(&s, "group_concat_max_len"), "2048");
    // A bare identifier is its text (`PlanBuilder.buildSet`); `ON` and `TRUE` normalize.
    exec(&mut s, "SET sql_mode = ansi").unwrap();
    assert_eq!(
        sys(&s, "sql_mode"),
        "REAL_AS_FLOAT,PIPES_AS_CONCAT,ANSI_QUOTES,IGNORE_SPACE,ONLY_FULL_GROUP_BY,ANSI"
    );
    exec(
        &mut s,
        "SET tidb_enable_window_function = OFF, autocommit = TRUE",
    )
    .unwrap();
    assert_eq!(sys(&s, "tidb_enable_window_function"), "OFF");
    assert_eq!(sys(&s, "autocommit"), "ON");
    // `DEFAULT` is the global value (`getVarValue` with no sysVar: `GetGlobalSystemVar`).
    exec(
        &mut s,
        "SET sql_mode = DEFAULT, div_precision_increment = DEFAULT",
    )
    .unwrap();
    assert_eq!(
        sys(&s, "sql_mode"),
        tidb_sessionctx::variable::get_sys_var("sql_mode")
            .unwrap()
            .value
            .clone()
    );
    assert_eq!(sys(&s, "div_precision_increment"), "4");

    // SET NAMES / SET CHARACTER SET (`setCharset`).
    exec(&mut s, "SET NAMES latin1").unwrap();
    for v in [
        "character_set_client",
        "character_set_connection",
        "character_set_results",
    ] {
        assert_eq!(sys(&s, v), "latin1", "{v}");
    }
    assert_eq!(sys(&s, "collation_connection"), "latin1_bin");
    exec(&mut s, "SET NAMES utf8mb4 COLLATE utf8mb4_general_ci").unwrap();
    assert_eq!(sys(&s, "character_set_connection"), "utf8mb4");
    assert_eq!(sys(&s, "collation_connection"), "utf8mb4_general_ci");
    exec(&mut s, "SET NAMES DEFAULT").unwrap();
    assert_eq!(sys(&s, "character_set_client"), "utf8mb4");
    assert_eq!(
        sys(&s, "collation_connection"),
        s.vars().default_collation_for_utf8mb4.clone()
    );
    let err = exec(&mut s, "SET NAMES utf8mb4 COLLATE latin1_bin").unwrap_err();
    assert_eq!(err.code(), 1253, "{err}");
    assert_eq!(
        String::from_utf8_lossy(&err.get_msg()),
        "COLLATION 'latin1_bin' is not valid for CHARACTER SET 'utf8mb4'"
    );
    exec(&mut s, "SET CHARACTER SET gbk").unwrap();
    assert_eq!(sys(&s, "character_set_client"), "gbk");
    assert_eq!(sys(&s, "character_set_results"), "gbk");
    // The connection takes the database's global charset and collation.
    assert_eq!(sys(&s, "character_set_connection"), "utf8mb4");
    assert_eq!(sys(&s, "collation_connection"), "utf8mb4_bin");

    // Errors: unknown (1193), wrong value (1231 / 1232); the assignments before the failing one
    // stay applied (`SetExecutor.Next` returns at the first error).
    let err = exec(&mut s, "SET div_precision_increment = 5, no_such_var = 1").unwrap_err();
    assert_eq!(err.code(), 1193, "{err}");
    assert_eq!(
        String::from_utf8_lossy(&err.get_msg()),
        "Unknown system variable 'no_such_var'"
    );
    assert_eq!(sys(&s, "div_precision_increment"), "5");
    // The parser's `ErrWrongValueForVar` (`mysql.NewErr`, an `*SQLError`, not a terror).
    let err = exec(&mut s, "SET sql_mode = 'nosuchmode'").unwrap_err();
    assert_eq!(
        err.to_string(),
        "ERROR 1231 (42000): Variable 'sql_mode' can't be set to the value of 'NOSUCHMODE'"
    );
    let err = exec(&mut s, "SET max_execution_time = 1.5").unwrap_err();
    assert_eq!(err.code(), 1232, "{err}");
    // A removed variable is parsed and ignored.
    exec(&mut s, "SET tidb_enable_alter_placement = 1").unwrap();

    // In a transaction the one-shot isolation level is refused (1568).
    exec(&mut s, "BEGIN").unwrap();
    let err = exec(&mut s, "SET TRANSACTION ISOLATION LEVEL READ COMMITTED").unwrap_err();
    assert_eq!(err.code(), 1568, "{err}");
    exec(&mut s, "COMMIT").unwrap();
    exec(&mut s, "SET TRANSACTION ISOLATION LEVEL READ COMMITTED").unwrap();
    assert_eq!(sys(&s, "tx_isolation_one_shot"), "READ-COMMITTED");

    // A SET GLOBAL that would write is refused, after Go's own checks (code, message: compared
    // with Go v8.5.8 for all but the 1235 rows).
    let not_supported =
        "This version of TiDB doesn't yet support 'SET GLOBAL on tidb-rs; run it on Go TiDB'";
    for (sql, code, msg) in [
        (
            "SET GLOBAL no_such_var = 1",
            1193,
            "Unknown system variable 'no_such_var'",
        ),
        (
            "SET GLOBAL port = 4001",
            1238,
            "Variable 'port' is a read only variable",
        ),
        (
            "SET GLOBAL tidb_config = 'x'",
            1238,
            "Variable 'tidb_config' is a read only variable",
        ),
        (
            "SET GLOBAL timestamp = 1",
            1228,
            "Variable 'timestamp' is a SESSION variable and can't be used with SET GLOBAL",
        ),
        (
            "SET tidb_gc_life_time = '20m'",
            1229,
            "Variable 'tidb_gc_life_time' is a GLOBAL variable and should be set with SET GLOBAL",
        ),
        (
            "SET GLOBAL max_execution_time = 'bad'",
            1232,
            "Incorrect argument type to variable 'max_execution_time'",
        ),
        (
            "SET GLOBAL max_execution_time = (SELECT 'bad')",
            1232,
            "Incorrect argument type to variable 'max_execution_time'",
        ),
        (
            "SET GLOBAL tidb_enable_ddl = 'x'",
            1231,
            "Variable 'tidb_enable_ddl' can't be set to the value of 'x'",
        ),
        (
            "SET GLOBAL div_precision_increment = 9",
            1235,
            not_supported,
        ),
        (
            "SET GLOBAL div_precision_increment = DEFAULT",
            1235,
            not_supported,
        ),
        ("SET @@global.sql_mode = ''", 1235, not_supported),
        (
            "SET GLOBAL tidb_service_scope = 'background'",
            1235,
            "This version of TiDB doesn't yet support 'SET GLOBAL tidb_service_scope on tidb-rs'",
        ),
    ] {
        let err = exec(&mut s, sql).unwrap_err();
        assert_eq!(err.code(), code, "{sql}: {err}");
        assert_eq!(String::from_utf8_lossy(&err.get_msg()), msg, "{sql}");
        assert_eq!(tidb_base::blocked::blocked_by(&err), None, "{sql}");
        assert_eq!(sys(&s, "div_precision_increment"), "5", "{sql}");
    }
    // As in Go, the assignments before the failing one are kept.
    let err = exec(
        &mut s,
        "SET div_precision_increment = 7, GLOBAL sql_mode = ''",
    )
    .unwrap_err();
    assert_eq!(err.code(), 1235, "{err}");
    assert_eq!(sys(&s, "div_precision_increment"), "7");
    // A removed variable is parsed and ignored with GLOBAL too.
    exec(&mut s, "SET GLOBAL tidb_enable_streaming = 1").unwrap();

    // D05.4 stale/historical read SET statements now run on the new stack.
    exec(&mut s, "SET tidb_snapshot = ''").unwrap();
    assert_eq!(sys(&s, "tidb_snapshot"), "");
    exec(&mut s, "SET tidb_read_staleness = -5").unwrap();
    assert_eq!(sys(&s, "tidb_read_staleness"), "-5");
    exec(&mut s, "SET tidb_enable_external_ts_read = ON").unwrap();
    assert_eq!(sys(&s, "tidb_enable_external_ts_read"), "ON");
}

/// `SET SESSION_STATES` changes the session's resource group only when the user holds
/// `RESOURCE_GROUP_ADMIN` or `RESOURCE_GROUP_USER` while `tidb_resource_control_strict_mode` is
/// on (its default); otherwise the resource group is kept and the rest of the states are still
/// restored. Go v8.5.8 applies the resource group unconditionally; the check is the later
/// upstream fix `59601`.
#[test]
fn set_session_states_resource_group_needs_privilege_in_strict_mode() {
    use tidb_base::mysql::PrivilegeType;
    use tidb_parser::auth::UserIdentity;
    use tidb_privilege::{DynamicPrivRecord, Handle, MySQLPrivilege, UserPrivileges, UserRecord};
    use tidb_sessionctx::sessionstates::SessionStates;
    use tidb_sessionctx::variable::tidb_vars::EnableResourceControlStrictMode;

    assert!(
        EnableResourceControlStrictMode.load(SeqCst),
        "tidb_resource_control_strict_mode defaults to ON"
    );
    let mut p = MySQLPrivilege::new();
    for u in ["u_plain", "u_rg_user", "u_rg_admin"] {
        p.add_user(UserRecord::new("%", u, PrivilegeType(0)));
    }
    p.add_dynamic_priv(DynamicPrivRecord::new(
        "u_rg_user",
        "%",
        "RESOURCE_GROUP_USER",
        false,
    ));
    p.add_dynamic_priv(DynamicPrivRecord::new(
        "u_rg_admin",
        "%",
        "RESOURCE_GROUP_ADMIN",
        false,
    ));
    let handle = Arc::new(Handle::new(p));

    for (user, want_rg) in [
        ("u_plain", "default"),
        ("u_rg_user", "rg_high"),
        ("u_rg_admin", "rg_high"),
    ] {
        let store = MockStore::new(10);
        let mut s = session(&store);
        s.core.sctx.vars.user = Some(UserIdentity {
            username: user.to_owned(),
            hostname: "%".to_owned(),
            auth_username: user.to_owned(),
            auth_hostname: "%".to_owned(),
            ..Default::default()
        });
        s.set_privilege_manager(Some(Arc::new(UserPrivileges::new(
            user,
            "%",
            Arc::clone(&handle),
        ))));
        s.vars_mut().set_resource_group_name("default");
        let states = SessionStates {
            resource_group_name: "rg_high".to_owned(),
            current_db: "restored_db".to_owned(),
            ..Default::default()
        };
        s.decode_session_states(&states).unwrap();
        assert_eq!(s.vars().resource_group_name, want_rg, "{user}");
        // The rest of the states is restored either way.
        assert_eq!(s.vars().current_db, "restored_db", "{user}");
    }
}

// ---------------------------------------------------------------- stale reads (D05.4 SR3a)

/// Go `TestValidateReadOnlyInStalenessTransaction` (`validateStatementReadOnlyInStaleness`):
/// in a stale read transaction (or with `tx_read_ts`, or external ts read) only read-only
/// statements pass; a locking read and the DML statements (still `Unported` nodes of the Rust
/// AST) are refused with Go's messages; outside those states, and for internal statements,
/// everything passes.
#[test]
fn validate_statement_read_only_in_staleness_cases() {
    use crate::session::validate_statement_read_only_in_staleness as validate;
    const READ_ONLY: &str =
        "only support read-only statement during read-only staleness transactions";
    const LOCK: &str = "select lock hasn't been supported in stale read yet";
    let store = MockStore::new(10);
    let mut s = session(&store);
    let cases: [(&str, Option<&str>); 17] = [
        ("select * from t1", None),
        ("select * from t1 union select * from t2", None),
        (
            "(select * from t1) union (select * from t2 for update)",
            Some(READ_ONLY),
        ),
        ("select * from t1 for update", Some(LOCK)),
        ("select * from t1 lock in share mode", Some(LOCK)),
        ("explain select * from t1", None),
        ("show tables", None),
        ("do 1", None),
        ("split table t1 between (0) and (100) regions 2", None),
        ("insert into t1 values (1)", Some(READ_ONLY)),
        ("replace into t1 values (1)", Some(READ_ONLY)),
        ("update t1 set a = 1", Some(READ_ONLY)),
        ("delete from t1", Some(READ_ONLY)),
        ("execute s_not_prepared", Some(READ_ONLY)),
        ("set @a = 1", None),
        ("begin", None),
        ("use test", None),
    ];
    s.vars_mut().state.txn_ctx.is_staleness = true;
    for (sql, want) in cases {
        let got = validate(s.vars(), &parse(sql)).err().map(|e| e.to_string());
        assert_eq!(got.as_deref(), want, "{sql}");
    }
    // Internal statements and sessions without a stale read state are not checked.
    s.vars_mut().in_restricted_sql = true;
    assert!(validate(s.vars(), &parse("insert into t1 values (1)")).is_ok());
    s.vars_mut().in_restricted_sql = false;
    s.vars_mut().state.txn_ctx.is_staleness = false;
    assert!(validate(s.vars(), &parse("insert into t1 values (1)")).is_ok());
    assert!(validate(s.vars(), &parse("select * from t1 for update")).is_ok());
    s.vars_mut().enable_external_ts_read = true;
    assert_eq!(
        validate(s.vars(), &parse("delete from t1"))
            .unwrap_err()
            .to_string(),
        READ_ONLY
    );
}

/// The prepared AST taken out while the session evaluates the stale read inputs over it is put
/// back, with its nodes where they were, when the guard drops: at the end, and when the
/// evaluation is cancelled half-way.
#[test]
fn taken_prepared_ast_is_put_back_on_drop_and_cancel() {
    use crate::session::TakenPreparedAst;
    let prepared = Arc::new(Mutex::new(
        tidb_planner::core::plan_cache_utils::PlanCacheStmt::default(),
    ));
    *prepared.lock().prepared_ast.stmt = parse("select * from t1");
    let node = |p: &tidb_planner::core::plan_cache_utils::PlanCacheStmtRef| {
        std::ptr::from_ref(&*p.lock().prepared_ast.stmt) as usize
    };
    let before = node(&prepared);
    {
        let taken = TakenPreparedAst::take(&prepared);
        assert_eq!(std::ptr::from_ref(taken.stmt()) as usize, before);
        assert!(matches!(
            *prepared.lock().prepared_ast.stmt,
            ast::Stmt::Commit(_)
        ));
    }
    assert_eq!(node(&prepared), before);

    let fut = {
        let prepared = Arc::clone(&prepared);
        async move {
            let _taken = TakenPreparedAst::take(&prepared);
            futures::future::pending::<()>().await;
        }
    };
    let mut fut = Box::pin(fut);
    assert!(fut.as_mut().now_or_never().is_none());
    assert!(matches!(
        *prepared.lock().prepared_ast.stmt,
        ast::Stmt::Commit(_)
    ));
    drop(fut);
    assert_eq!(node(&prepared), before);
    assert!(matches!(
        *prepared.lock().prepared_ast.stmt,
        ast::Stmt::Select(_)
    ));
}

#[test]
fn trace_plan_end_to_end_errors_d143_guards_and_super_read_only() {
    use std::io::Read as _;

    let store = MockStore::new(10);
    let mut s = session(&store);
    s.set_domain_info_schema(sbtest_info_schema());
    s.load_common_global_variables_if_needed().unwrap();
    s.vars_mut().current_db = "test".to_owned();

    // 1. Default TRACE PLAN SELECT writes a valid deflate zip with trace.json (escape_html = false + '\n').
    let sql = "TRACE PLAN SELECT id FROM sbtest1 WHERE id < 10";
    let mut rs = block_on(s.execute_stmt(parse(sql), sql))
        .unwrap()
        .expect("rows");
    let mut chk = rs.new_chunk().unwrap();
    block_on(rs.next(&mut s, &mut chk)).unwrap();
    assert_eq!(chk.num_rows(), 1);
    let file_name = std::str::from_utf8(chk.get_row(0).get_bytes(0))
        .unwrap()
        .to_owned();
    assert!(file_name.starts_with("optimizer_trace_"), "{file_name}");
    assert!(file_name.ends_with(".zip"), "{file_name}");
    block_on(rs.close(&mut s)).unwrap();

    let zip_path = tidb_domain::optimize_trace::get_optimizer_trace_dir_name().join(&file_name);
    let zip = std::fs::read(&zip_path).expect("optimizer trace zip should exist");
    let _ = std::fs::remove_file(&zip_path);
    assert_eq!(&zip[0..4], b"PK\x03\x04");
    let name_len = u16::from_le_bytes([zip[26], zip[27]]) as usize;
    assert_eq!(&zip[30..30 + name_len], b"trace.json");
    let comp_len = u32::from_le_bytes([zip[18], zip[19], zip[20], zip[21]]) as usize;
    let mut decoder =
        flate2::read::DeflateDecoder::new(&zip[30 + name_len..30 + name_len + comp_len]);
    let mut trace_json = String::new();
    decoder.read_to_string(&mut trace_json).unwrap();
    assert!(trace_json.ends_with('\n'), "expected trailing newline");
    assert!(
        !trace_json.contains("\\u003c"),
        "SetEscapeHTML(false) must not escape '<': {trace_json}"
    );
    let parsed: serde_json::Value = serde_json::from_str(&trace_json).expect("valid JSON");
    assert!(parsed.get("final").is_some(), "{trace_json}");
    assert!(parsed.get("logical").is_some(), "{trace_json}");
    assert!(parsed.get("physical").is_some(), "{trace_json}");
    // Inner enable_optimize_trace must be restored after TRACE PLAN.
    assert!(!s.vars().stmt_ctx().enable_optimize_trace);

    // 2. Inner statement not running do_optimize (SET @a = 1) produces "null\n".
    let set_sql = "TRACE PLAN SET @a = 1";
    let mut rs = block_on(s.execute_stmt(parse(set_sql), set_sql))
        .unwrap()
        .expect("rows");
    let mut chk = rs.new_chunk().unwrap();
    block_on(rs.next(&mut s, &mut chk)).unwrap();
    let set_file = std::str::from_utf8(chk.get_row(0).get_bytes(0))
        .unwrap()
        .to_owned();
    block_on(rs.close(&mut s)).unwrap();
    let set_zip_path = tidb_domain::optimize_trace::get_optimizer_trace_dir_name().join(&set_file);
    let set_zip = std::fs::read(&set_zip_path).expect("set trace zip should exist");
    let _ = std::fs::remove_file(&set_zip_path);
    let name_len = u16::from_le_bytes([set_zip[26], set_zip[27]]) as usize;
    let comp_len =
        u32::from_le_bytes([set_zip[18], set_zip[19], set_zip[20], set_zip[21]]) as usize;
    let mut decoder =
        flate2::read::DeflateDecoder::new(&set_zip[30 + name_len..30 + name_len + comp_len]);
    let mut set_json = String::new();
    decoder.read_to_string(&mut set_json).unwrap();
    assert_eq!(set_json, "null\n");

    // 3. Invalid TARGET and invalid FORMAT return Go's exact errors before D14.3 guards.
    let err_target = block_on(s.execute_stmt(
        parse("TRACE PLAN TARGET = 'bogus' SELECT 1"),
        "TRACE PLAN TARGET = 'bogus' SELECT 1",
    ))
    .err()
    .expect("invalid target must error");
    assert!(
        err_target
            .to_string()
            .contains("trace plan target should only be 'estimation'"),
        "{err_target}"
    );
    let err_fmt = block_on(s.execute_stmt(
        parse("TRACE FORMAT = 'xml' SELECT 1"),
        "TRACE FORMAT = 'xml' SELECT 1",
    ))
    .err()
    .expect("invalid format must error");
    assert!(
        err_fmt
            .to_string()
            .contains("trace format should be one of 'row', 'log' or 'json'"),
        "{err_fmt}"
    );

    // 4. Runtime TRACE [FORMAT='row'|'json'|'log'] executes and returns spans (D14.3 TR-4).
    {
        // 4a-row: TRACE SELECT 1
        let mut rs = block_on(s.execute_stmt(parse("TRACE SELECT 1"), "TRACE SELECT 1"))
            .unwrap()
            .expect("TRACE SELECT 1 rows");
        let mut chk = rs.new_chunk().unwrap();
        let mut ops = Vec::new();
        loop {
            block_on(rs.next(&mut s, &mut chk)).unwrap();
            if chk.num_rows() == 0 {
                break;
            }
            for r in 0..chk.num_rows() {
                let row = chk.get_row(r);
                ops.push(String::from_utf8_lossy(row.get_string(0)).into_owned());
                let start_ts = String::from_utf8_lossy(row.get_string(1));
                assert_eq!(start_ts.len(), 15, "unexpected startTS format: {start_ts}");
                assert!(!row.get_string(2).is_empty(), "duration must be non-empty");
            }
        }
        block_on(rs.close(&mut s)).unwrap();
        assert!(ops.first().is_some_and(|op| op == "trace"), "ops={ops:?}");
        for expected in [
            "session.ExecuteStmt",
            "executor.Compile",
            "planner.Preprocess",
            "planner.Optimize",
            "session.runStmt",
            "*executor.ProjectionExec.Next",
        ] {
            assert!(
                ops.iter().any(|op| op.ends_with(expected)),
                "missing span {expected} in {ops:?}"
            );
        }

        // 4a-json: TRACE FORMAT = 'json' SELECT 1
        let mut rs = block_on(s.execute_stmt(
            parse("TRACE FORMAT = 'json' SELECT 1"),
            "TRACE FORMAT = 'json' SELECT 1",
        ))
        .unwrap()
        .expect("TRACE FORMAT='json' rows");
        let mut chk = rs.new_chunk().unwrap();
        let mut json_buf = Vec::new();
        loop {
            block_on(rs.next(&mut s, &mut chk)).unwrap();
            if chk.num_rows() == 0 {
                break;
            }
            for r in 0..chk.num_rows() {
                json_buf.extend_from_slice(chk.get_row(r).get_string(0));
            }
        }
        block_on(rs.close(&mut s)).unwrap();
        let trace_json: serde_json::Value =
            serde_json::from_slice(&json_buf).expect("valid appdash JSON");
        let roots = trace_json.as_array().expect("top-level JSON array");
        assert_eq!(roots.len(), 1);

        // 4a-log: TRACE FORMAT = 'log' SELECT 1 (sorted by time via SortExec, which requires a tokio runtime)
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let mut rs = rt
            .block_on(s.execute_stmt(
                parse("TRACE FORMAT = 'log' SELECT 1"),
                "TRACE FORMAT = 'log' SELECT 1",
            ))
            .unwrap()
            .expect("TRACE FORMAT='log' rows");
        let mut chk = rs.new_chunk().unwrap();
        let mut log_events = Vec::new();
        let mut prev_ts = None;
        loop {
            rt.block_on(rs.next(&mut s, &mut chk)).unwrap();
            if chk.num_rows() == 0 {
                break;
            }
            for r in 0..chk.num_rows() {
                let row = chk.get_row(r);
                let ts = String::from_utf8_lossy(&row.get_time(0).string()).into_owned();
                if let Some(prev) = &prev_ts {
                    assert!(prev <= &ts, "log timestamps not sorted: {prev} > {ts}");
                }
                prev_ts = Some(ts);
                log_events.push(String::from_utf8_lossy(row.get_string(1)).into_owned());
            }
        }
        rt.block_on(rs.close(&mut s)).unwrap();
        assert!(
            log_events.iter().any(|e| e == "--- start span trace ----"),
            "log_events={log_events:?}"
        );
        assert!(
            log_events
                .iter()
                .any(|e| e == "execute done, ReturnRow: 1, ModifyRow: 0"),
            "log_events={log_events:?}"
        );
        assert!(
            log_events
                .iter()
                .any(|e| e == "execute done, modify row: 0"),
            "log_events={log_events:?}"
        );
        assert!(s.vars().stmt_ctx().warning_count() == 0);

        // 4a-blocked: blocked inner statement propagates cleanly without leaking trace state
        let blocked_sql = "TRACE INSERT INTO sbtest1 VALUES (1, 1, 'a', 'b')";
        let err = block_on(s.execute_stmt(parse(blocked_sql), blocked_sql))
            .err()
            .expect("blocked inner DML must propagate");
        assert!(
            blocked(&err).is_some(),
            "expected blocked error, got: {err}"
        );
        assert!(!s.vars().in_restricted_sql);
    }

    // 4a. TRACE PLAN TARGET = 'debug' returns Go-compatible optimizer debug trace JSON
    //     and cleanly restores enable_optimizer_debug_trace / optimizer_debug_trace.
    let dbg_sel1_sql = "TRACE PLAN TARGET = 'debug' SELECT 1";
    let mut dbg_rs = block_on(s.execute_stmt(parse(dbg_sel1_sql), dbg_sel1_sql))
        .unwrap()
        .expect("rows");
    let mut dbg_chk = dbg_rs.new_chunk().unwrap();
    block_on(dbg_rs.next(&mut s, &mut dbg_chk)).unwrap();
    assert_eq!(dbg_chk.num_rows(), 1);
    let dbg_sel1_json = std::str::from_utf8(dbg_chk.get_row(0).get_bytes(0))
        .unwrap()
        .to_owned();
    block_on(dbg_rs.close(&mut s)).unwrap();
    assert!(dbg_sel1_json.ends_with('\n'), "{dbg_sel1_json}");
    assert!(
        dbg_sel1_json.contains("github.com/pingcap/tidb/pkg/planner.Optimize")
            && dbg_sel1_json.contains("github.com/pingcap/tidb/pkg/planner/core.DoOptimize")
            && dbg_sel1_json.contains("github.com/pingcap/tidb/pkg/planner/core.logicalOptimize")
            && dbg_sel1_json.contains("github.com/pingcap/tidb/pkg/planner/core.physicalOptimize"),
        "expected optimizer debug trace tree for SELECT 1: {dbg_sel1_json}"
    );
    let _: serde_json::Value =
        serde_json::from_str(&dbg_sel1_json).expect("valid debug trace JSON");
    assert!(!s.vars().stmt_ctx().enable_optimizer_debug_trace);
    assert!(s.vars().stmt_ctx().optimizer_debug_trace.is_none());

    let dbg_tbl_sql = "TRACE PLAN TARGET = 'debug' SELECT id FROM sbtest1 WHERE id < 10";
    let mut dbg_tbl_rs = block_on(s.execute_stmt(parse(dbg_tbl_sql), dbg_tbl_sql))
        .unwrap()
        .expect("rows");
    let mut dbg_tbl_chk = dbg_tbl_rs.new_chunk().unwrap();
    block_on(dbg_tbl_rs.next(&mut s, &mut dbg_tbl_chk)).unwrap();
    assert_eq!(dbg_tbl_chk.num_rows(), 1);
    let dbg_tbl_json = std::str::from_utf8(dbg_tbl_chk.get_row(0).get_bytes(0))
        .unwrap()
        .to_owned();
    block_on(dbg_tbl_rs.close(&mut s)).unwrap();
    assert!(dbg_tbl_json.ends_with('\n'), "{dbg_tbl_json}");
    assert!(
        !dbg_tbl_json.contains("\\u003c"),
        "SetEscapeHTML(false) must not escape '<': {dbg_tbl_json}"
    );
    assert!(
        dbg_tbl_json.contains("github.com/pingcap/tidb/pkg/planner/core.getStatsTable")
            && dbg_tbl_json
                .contains("github.com/pingcap/tidb/pkg/planner/core.deriveStats4DataSource")
            && dbg_tbl_json.contains("\"Access paths\"")
            && dbg_tbl_json.contains(
                "github.com/pingcap/tidb/pkg/planner/cardinality.GetRowCountByIntColumnRanges"
            ),
        "expected stats & cardinality debug trace steps: {dbg_tbl_json}"
    );
    let _: serde_json::Value =
        serde_json::from_str(&dbg_tbl_json).expect("valid table debug trace JSON");
    assert!(!s.vars().stmt_ctx().enable_optimizer_debug_trace);
    assert!(s.vars().stmt_ctx().optimizer_debug_trace.is_none());

    // 4b. TRACE PLAN TARGET = 'estimation' returns deduplicated, sorted CETraceRecord JSON array
    //     with table_name populated and escape_html = false, and "null\n" when doOptimize is skipped.
    let est_sql = "TRACE PLAN TARGET = 'estimation' SELECT id FROM sbtest1 WHERE id < 10";
    let mut est_rs = block_on(s.execute_stmt(parse(est_sql), est_sql))
        .unwrap()
        .expect("rows");
    let mut est_chk = est_rs.new_chunk().unwrap();
    block_on(est_rs.next(&mut s, &mut est_chk)).unwrap();
    assert_eq!(est_chk.num_rows(), 1);
    let ce_json = std::str::from_utf8(est_chk.get_row(0).get_bytes(0))
        .unwrap()
        .to_owned();
    block_on(est_rs.close(&mut s)).unwrap();
    assert!(
        ce_json.ends_with('\n'),
        "expected trailing newline: {ce_json}"
    );
    assert!(
        !ce_json.contains("\\u003c"),
        "SetEscapeHTML(false) must not escape '<': {ce_json}"
    );
    let ce_val: serde_json::Value = serde_json::from_str(&ce_json).expect("valid CE trace JSON");
    let ce_arr = ce_val.as_array().expect("CE trace should be JSON array");
    assert!(!ce_arr.is_empty(), "expected non-empty CE trace: {ce_json}");
    assert!(
        ce_arr.iter().any(|rec| rec["table_name"] == "sbtest1"),
        "expected table_name=sbtest1 in CE trace: {ce_json}"
    );
    assert!(!s.vars().stmt_ctx().enable_optimizer_ce_trace);
    assert!(s.vars().stmt_ctx().optimizer_ce_trace.is_none());

    let est_set_sql = "TRACE PLAN TARGET = 'estimation' SET @a = 1";
    let mut est_set_rs = block_on(s.execute_stmt(parse(est_set_sql), est_set_sql))
        .unwrap()
        .expect("rows");
    let mut est_set_chk = est_set_rs.new_chunk().unwrap();
    block_on(est_set_rs.next(&mut s, &mut est_set_chk)).unwrap();
    let ce_set_json = std::str::from_utf8(est_set_chk.get_row(0).get_bytes(0))
        .unwrap()
        .to_owned();
    block_on(est_set_rs.close(&mut s)).unwrap();
    assert_eq!(ce_set_json, "null\n");

    // 5. tidb_super_read_only=ON with privilege manager rejects TRACE PLAN with ErrSQLInReadOnlyMode (1836).
    struct DenyDynamicPrivMgr;
    impl tidb_privilege::PrivilegeManager for DenyDynamicPrivMgr {
        fn request_verification(
            &self,
            _: &[tidb_parser::auth::RoleIdentity],
            _: &str,
            _: &str,
            _: &str,
            _: tidb_base::mysql::PrivilegeType,
        ) -> bool {
            true
        }
        fn request_verification_with_user(
            &self,
            _: &str,
            _: &str,
            _: &str,
            _: tidb_base::mysql::PrivilegeType,
            _: Option<&tidb_parser::auth::UserIdentity>,
        ) -> bool {
            true
        }
        fn request_dynamic_verification(
            &self,
            _: &[tidb_parser::auth::RoleIdentity],
            _: &str,
            _: bool,
        ) -> bool {
            false
        }
        fn request_dynamic_verification_with_user(
            &self,
            _: &str,
            _: bool,
            _: Option<&tidb_parser::auth::UserIdentity>,
        ) -> bool {
            false
        }
        fn db_is_visible(&self, _: &[tidb_parser::auth::RoleIdentity], _: &str) -> bool {
            true
        }
    }
    s.set_privilege_manager(Some(Arc::new(DenyDynamicPrivMgr)));
    let sro_err = {
        let _sro_guard = SuperReadOnlyWriteGuard::enable();
        block_on(s.execute_stmt(parse("TRACE PLAN SELECT 1"), "TRACE PLAN SELECT 1"))
            .err()
            .expect("TRACE PLAN under tidb_super_read_only=ON must fail")
    };
    assert!(
        sro_err.to_string().contains("read-only mode"),
        "expected ErrSQLInReadOnlyMode, got: {sro_err}"
    );
}

#[test]
fn runtime_trace_inner_sql_and_prepared_trace_parity() {
    use tidb_parser::gocharset::encoding::{Encoding, OpEncode};

    // B2: Go `parser.y:5473, 5483` sets inner text to `string(parser.src[startOffset:])`,
    // verbatim to the end of the whole batch, untrimmed.
    let batch1 = "TRACE FORMAT='json' SELECT * FROM t WHERE id = 1; SELECT 2";
    assert_eq!(
        crate::session::extract_runtime_trace_inner_sql(
            "TRACE FORMAT='json' SELECT * FROM t WHERE id = 1;",
            batch1.as_bytes(),
            Encoding::UTF8,
            "TRACE FORMAT='json' ".len(),
        ),
        "SELECT * FROM t WHERE id = 1; SELECT 2"
    );

    // Trailing spaces preserved verbatim (untrimmed).
    let batch2 = "TRACE FORMAT='json' SELECT 1 ;  ";
    assert_eq!(
        crate::session::extract_runtime_trace_inner_sql(
            "TRACE FORMAT='json' SELECT 1 ;",
            batch2.as_bytes(),
            Encoding::UTF8,
            "TRACE FORMAT='json' ".len(),
        ),
        "SELECT 1 ;  "
    );

    // Multiple TRACE statements in one batch: 1st includes the remainder; 2nd ends at batch end.
    let batch3 = "SELECT 0; TRACE FORMAT='json' SELECT 1; TRACE FORMAT='json' SELECT 1";
    assert_eq!(
        crate::session::extract_runtime_trace_inner_sql(
            "TRACE FORMAT='json' SELECT 1;",
            batch3.as_bytes(),
            Encoding::UTF8,
            "SELECT 0; TRACE FORMAT='json' ".len(),
        ),
        "SELECT 1; TRACE FORMAT='json' SELECT 1"
    );
    assert_eq!(
        crate::session::extract_runtime_trace_inner_sql(
            "TRACE FORMAT='json' SELECT 1",
            batch3.as_bytes(),
            Encoding::UTF8,
            "SELECT 0; TRACE FORMAT='json' SELECT 1; TRACE FORMAT='json' ".len(),
        ),
        "SELECT 1"
    );

    // Comment + multibyte literal in UTF-8 and GBK multi-statement batch.
    let cmt_stmt = "TRACE FORMAT='json' /*c*/ SELECT s FROM t WHERE s='中文';";
    let cmt_batch = "TRACE FORMAT='json' /*c*/ SELECT s FROM t WHERE s='中文'; SELECT 3";
    let cmt_start = "TRACE FORMAT='json' /*c*/ ".len();
    assert_eq!(
        crate::session::extract_runtime_trace_inner_sql(
            cmt_stmt,
            cmt_batch.as_bytes(),
            Encoding::UTF8,
            cmt_start,
        ),
        "SELECT s FROM t WHERE s='中文'; SELECT 3"
    );
    let (gbk_raw, _) = Encoding::GBK.transform(cmt_batch.as_bytes(), OpEncode);
    assert_eq!(
        crate::session::extract_runtime_trace_inner_sql(
            cmt_stmt,
            &gbk_raw,
            Encoding::GBK,
            cmt_start,
        ),
        "SELECT s FROM t WHERE s='中文'; SELECT 3"
    );

    // Mismatched raw_span_bytes (e.g., PREPARE/EXECUTE where raw_span is "EXECUTE p"):
    // slices origin_text instead of corrupting EXECUTE bytes.
    let inner_exec = crate::session::extract_runtime_trace_inner_sql(
        "TRACE SELECT 1",
        b"EXECUTE p",
        Encoding::UTF8,
        "TRACE ".len(),
    );
    assert_eq!(inner_exec, "SELECT 1");

    // End-to-end autocommit TRACE SELECT 1 + PREPARE/EXECUTE TRACE SELECT 1:
    // B1 regression — autocommit statements returning rows finish via Go's
    // `execStmtResult.Finish -> finishStmt(context.Background(), ...)` and must NOT emit
    // `session.CommitTxn` or `session.doCommitWithRetry` spans.
    let store = MockStore::new(10);
    let mut s = session(&store);
    s.set_domain_info_schema(sbtest_info_schema());
    s.load_common_global_variables_if_needed().unwrap();
    s.vars_mut().current_db = "test".to_owned();

    let collect_ops = |s: &mut Session, sql: &str| -> Vec<String> {
        let mut rs = block_on(s.execute_stmt(parse(sql), sql))
            .unwrap()
            .expect("TRACE rows");
        let mut chk = rs.new_chunk().unwrap();
        let mut ops = Vec::new();
        loop {
            block_on(rs.next(s, &mut chk)).unwrap();
            if chk.num_rows() == 0 {
                break;
            }
            for r in 0..chk.num_rows() {
                ops.push(String::from_utf8_lossy(chk.get_row(r).get_string(0)).into_owned());
            }
        }
        block_on(rs.close(s)).unwrap();
        ops
    };

    let direct_ops = collect_ops(&mut s, "TRACE SELECT 1");
    assert!(
        direct_ops.first().is_some_and(|op| op == "trace"),
        "direct_ops={direct_ops:?}"
    );
    assert!(
        direct_ops
            .iter()
            .any(|op| op.ends_with("*executor.ProjectionExec.Next")),
        "missing ProjectionExec span in {direct_ops:?}"
    );
    assert!(
        !direct_ops
            .iter()
            .any(|op| op.contains("session.CommitTxn") || op.contains("session.doCommitWithRetry")),
        "autocommit row-returning TRACE must not emit CommitTxn spans: {direct_ops:?}"
    );

    let prep_sql = "PREPARE p FROM 'TRACE SELECT 1'";
    assert!(
        block_on(s.execute_stmt(parse(prep_sql), prep_sql))
            .unwrap()
            .is_none()
    );
    let ops = collect_ops(&mut s, "EXECUTE p");
    assert!(ops.first().is_some_and(|op| op == "trace"), "ops={ops:?}");
    assert!(
        ops.iter()
            .any(|op| op.ends_with("*executor.ProjectionExec.Next")),
        "missing ProjectionExec span in {ops:?}"
    );
    assert!(
        !ops.iter()
            .any(|op| op.contains("session.CommitTxn") || op.contains("session.doCommitWithRetry")),
        "prepared autocommit TRACE must not emit CommitTxn spans: {ops:?}"
    );
    assert!(!s.vars().in_restricted_sql);
}

/// While planning runs a subquery, the process list shows the start time of the transaction, as
/// it does later for the statement. The subquery fails here, so nothing else sets it.
#[test]
fn a_subquery_run_by_planning_shows_the_transaction_in_the_process_list() {
    let store = MockStore::new(10);
    put_row(&store, 110, 1, 10, "one");
    put_row(&store, 110, 2, 20, "two");
    let sql = "SELECT a FROM t2 WHERE a = (SELECT id FROM sbtest1)";
    let multi_thread = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let current_thread = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    // Planning waits for the subquery on the first runtime and is repeated on the second.
    for rt in [multi_thread, current_thread] {
        let mut s = session(&store);
        s.set_domain_info_schema(join_info_schema());
        s.load_common_global_variables_if_needed().unwrap();
        s.vars_mut().current_db = "test".to_owned();
        s.set_process_info(
            sql,
            std::time::SystemTime::now(),
            tidb_base::mysql::ComQuery,
            0,
        );
        assert_eq!(s.show_process().unwrap().cur_txn_start_ts, 0);

        let err = rt
            .block_on(s.execute_stmt(parse(sql), sql))
            .err()
            .expect("more than one row");
        assert_eq!(tidb_base::terror::to_sql_error(&err).code, 1242, "{err}");
        let start_ts = s.vars().state.txn_ctx.start_ts;
        let shown = s.show_process().unwrap();
        assert_ne!(shown.cur_txn_start_ts, 0);
        assert_eq!(shown.cur_txn_start_ts, start_ts);
        assert_eq!(shown.info, sql);
    }
}

#[test]
fn trace_plan_uncorrelated_scalar_subquery_resolves_read_ts() {
    use std::io::Read as _;

    let store = MockStore::new(10);
    put_row(&store, 110, 1, 10, "one");
    put_row(&store, 110, 2, 20, "two");
    put_row(&store, 110, 3, 30, "three");

    let mut s = session(&store);
    s.set_domain_info_schema(join_info_schema());
    s.load_common_global_variables_if_needed().unwrap();
    s.vars_mut().current_db = "test".to_owned();

    let est_sql =
        "TRACE PLAN TARGET = 'estimation' SELECT a FROM t2 WHERE a = (SELECT max(id) FROM sbtest1)";
    let plan_sql = "TRACE PLAN SELECT a FROM t2 WHERE a = (SELECT max(id) FROM sbtest1)";

    let assert_trace_zip = |file_name: &str| {
        assert!(file_name.starts_with("optimizer_trace_"), "{file_name}");
        assert!(file_name.ends_with(".zip"), "{file_name}");
        let zip_path = tidb_domain::optimize_trace::get_optimizer_trace_dir_name().join(file_name);
        let zip = std::fs::read(&zip_path).expect("optimizer trace zip should exist");
        let _ = std::fs::remove_file(&zip_path);
        assert_eq!(&zip[0..4], b"PK\x03\x04");
        let name_len = u16::from_le_bytes([zip[26], zip[27]]) as usize;
        assert_eq!(&zip[30..30 + name_len], b"trace.json");
        let comp_len = u32::from_le_bytes([zip[18], zip[19], zip[20], zip[21]]) as usize;
        let mut decoder =
            flate2::read::DeflateDecoder::new(&zip[30 + name_len..30 + name_len + comp_len]);
        let mut trace_json = String::new();
        decoder.read_to_string(&mut trace_json).unwrap();
        let parsed: serde_json::Value = serde_json::from_str(&trace_json).expect("valid JSON");
        assert!(parsed.get("final").is_some(), "{trace_json}");
        assert!(parsed.get("logical").is_some(), "{trace_json}");
        assert!(parsed.get("physical").is_some(), "{trace_json}");
        assert!(
            trace_json.contains("eq(test.t2.a, 3)"),
            "expected folded subquery max(id)=3 in trace.json: {trace_json}"
        );
    };

    let assert_ce_json = |ce_json: &str| {
        assert!(
            ce_json.ends_with('\n'),
            "expected trailing newline: {ce_json}"
        );
        let ce_val: serde_json::Value = serde_json::from_str(ce_json).expect("valid CE trace JSON");
        let ce_arr = ce_val.as_array().expect("CE trace should be JSON array");
        assert!(!ce_arr.is_empty(), "expected non-empty CE trace: {ce_json}");
        assert!(
            ce_arr.iter().any(|rec| {
                rec["table_name"] == "t2"
                    && rec["expr"].as_str().is_some_and(|e| e.contains("a = 3"))
            }),
            "expected folded subquery constant a = 3 on t2 in CE trace: {ce_json}"
        );
    };

    // 1. Multi-thread runtime (live server path: `block_in_place` + `is_subquery_needs_read_ts`).
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    {
        let mut rs = rt
            .block_on(s.execute_stmt(parse(est_sql), est_sql))
            .unwrap_or_else(|e| panic!("multi-thread estimation trace failed: {e}"))
            .expect("rows");
        let mut chk = rs.new_chunk().unwrap();
        rt.block_on(rs.next(&mut s, &mut chk)).unwrap();
        let ce_json = std::str::from_utf8(chk.get_row(0).get_bytes(0))
            .unwrap()
            .to_owned();
        rt.block_on(rs.close(&mut s)).unwrap();
        assert_ce_json(&ce_json);

        let mut rs = rt
            .block_on(s.execute_stmt(parse(plan_sql), plan_sql))
            .unwrap_or_else(|e| panic!("multi-thread default TRACE PLAN failed: {e}"))
            .expect("rows");
        let mut chk = rs.new_chunk().unwrap();
        rt.block_on(rs.next(&mut s, &mut chk)).unwrap();
        let file_name = std::str::from_utf8(chk.get_row(0).get_bytes(0))
            .unwrap()
            .to_owned();
        rt.block_on(rs.close(&mut s)).unwrap();
        assert_trace_zip(&file_name);

        // Explicit transaction preserves its start_ts across TRACE PLAN subquery evaluation.
        rt.block_on(s.execute_stmt(parse("BEGIN"), "BEGIN"))
            .unwrap();
        let txn_start_ts = s.vars().state.txn_ctx.start_ts;
        assert!(txn_start_ts > 0);
        let mut rs = rt
            .block_on(s.execute_stmt(parse(est_sql), est_sql))
            .unwrap_or_else(|e| panic!("explicit txn estimation trace failed: {e}"))
            .expect("rows");
        let mut chk = rs.new_chunk().unwrap();
        rt.block_on(rs.next(&mut s, &mut chk)).unwrap();
        let ce_json = std::str::from_utf8(chk.get_row(0).get_bytes(0))
            .unwrap()
            .to_owned();
        rt.block_on(rs.close(&mut s)).unwrap();
        assert_ce_json(&ce_json);
        assert_eq!(s.vars().state.txn_ctx.start_ts, txn_start_ts);
        rt.block_on(s.execute_stmt(parse("COMMIT"), "COMMIT"))
            .unwrap();
    }

    // 2. Non-multi-thread runtime (async subquery trampoline path: `handle_subquery_async_eval_retry`).
    {
        let mut rs = block_on(s.execute_stmt(parse(est_sql), est_sql))
            .unwrap_or_else(|e| panic!("async-trampoline estimation trace failed: {e}"))
            .expect("rows");
        let mut chk = rs.new_chunk().unwrap();
        block_on(rs.next(&mut s, &mut chk)).unwrap();
        let ce_json = std::str::from_utf8(chk.get_row(0).get_bytes(0))
            .unwrap()
            .to_owned();
        block_on(rs.close(&mut s)).unwrap();
        assert_ce_json(&ce_json);

        let mut rs = block_on(s.execute_stmt(parse(plan_sql), plan_sql))
            .unwrap_or_else(|e| panic!("async-trampoline default TRACE PLAN failed: {e}"))
            .expect("rows");
        let mut chk = rs.new_chunk().unwrap();
        block_on(rs.next(&mut s, &mut chk)).unwrap();
        let file_name = std::str::from_utf8(chk.get_row(0).get_bytes(0))
            .unwrap()
            .to_owned();
        block_on(rs.close(&mut s)).unwrap();
        assert_trace_zip(&file_name);
    }
}

#[tokio::test]
async fn admin_show_slow_end_to_end_records_and_queries_domain() {
    async fn exec_show_slow(s: &mut Session, sql: &str) -> Vec<Vec<String>> {
        let mut rs = s
            .execute_stmt(parse(sql), sql)
            .await
            .unwrap()
            .expect("rows");
        let mut rows = Vec::new();
        loop {
            let mut chk = rs.new_chunk().unwrap();
            rs.next(s, &mut chk).await.unwrap();
            if chk.num_rows() == 0 {
                break;
            }
            for i in 0..chk.num_rows() {
                let row = chk.get_row(i);
                let mut cols = Vec::with_capacity(chk.num_cols());
                for c in 0..chk.num_cols() {
                    let s = match c {
                        1 => String::from_utf8_lossy(&row.get_time(c).string()).into_owned(),
                        2 => String::from_utf8_lossy(&row.get_duration(c, 6).string()).into_owned(),
                        4 | 11 => row.get_int64(c).to_string(),
                        5 | 6 => row.get_uint64(c).to_string(),
                        _ => String::from_utf8_lossy(row.get_string(c)).into_owned(),
                    };
                    cols.push(s);
                }
                rows.push(cols);
            }
        }
        rs.close(s).await.unwrap();
        rows
    }

    let store = MockStore::new(10);
    let domain = Arc::new(tidb_domain::new_domain(
        Arc::clone(&store) as Arc<dyn tidb_kv::kv::Storage>
    ));
    domain
        .bind_info_cache()
        .store(tidb_domain::BindInfoSnapshot::default());

    // Record user and internal slow queries through the real DomainAccessor path.
    let mut s = session(&store);
    s.set_domain(Some(Arc::clone(&domain)));
    s.set_domain_info_schema(sbtest_info_schema());
    s.vars_mut().current_db = "test".to_owned();
    s.vars_mut().connection_id = 77;
    s.vars_mut()
        .set_system_var("tidb_session_alias", "o4a")
        .unwrap();
    s.core.sctx.vars.user = Some(tidb_parser::auth::UserIdentity {
        username: "root".to_owned(),
        hostname: "127.0.0.1".to_owned(),
        auth_username: "root".to_owned(),
        auth_hostname: "%".to_owned(),
        ..Default::default()
    });

    // Use the per-statement `WRITE_SLOW_LOG` hint rather than mutating process-wide
    // `instance.slow_threshold`: parallel tests (`exec_pool` toggles `enable_slow_log = false`,
    // spill tests replace the global `Config` via `store_global_config`) otherwise race with
    // the threshold/enable check in `ExecStmt::log_slow_query`.
    let sql_probe = "SELECT /*+ WRITE_SLOW_LOG */ 1 AS o4a_user_probe";
    let mut rs = s
        .execute_stmt(parse(sql_probe), sql_probe)
        .await
        .unwrap()
        .expect("rows");
    let mut chk = rs.new_chunk().unwrap();
    rs.next(&mut s, &mut chk).await.unwrap();
    rs.close(&mut s).await.unwrap();

    // Also seed an internal slow query directly on Domain to exercise TOP INTERNAL / TOP ALL.
    domain.log_slow_query(tidb_domain::SlowQueryInfo {
        sql: "SELECT 99 AS o4a_internal_probe".to_owned(),
        start: tidb_base::gostd::time::now(),
        duration: 5 * tidb_base::gostd::time::SECOND,
        conn_id: 0,
        user: String::new(),
        db: "mysql".to_owned(),
        digest: "internal_digest".to_owned(),
        internal: true,
        succ: true,
        ..Default::default()
    });

    // ADMIN SHOW SLOW RECENT 5 returns newest first (internal then user).
    let recent = exec_show_slow(&mut s, "ADMIN SHOW SLOW RECENT 5").await;
    assert_eq!(
        recent.len(),
        2,
        "expected 2 recent slow queries: {recent:?}"
    );
    assert_eq!(recent[0].len(), 14);
    assert_eq!(recent[0][0], "SELECT 99 AS o4a_internal_probe");
    assert_eq!(recent[0][11], "1");
    assert_eq!(recent[1][0], sql_probe);
    assert_eq!(recent[1][4], "1");
    assert_eq!(recent[1][5], "77");
    assert_eq!(recent[1][7], "root@%");
    assert_eq!(recent[1][8], "test");
    assert_eq!(recent[1][11], "0");
    assert_eq!(recent[1][13], "o4a");

    // ADMIN SHOW SLOW TOP 5 returns only user queries (not internal).
    let top_user = exec_show_slow(&mut s, "ADMIN SHOW SLOW TOP 5").await;
    assert_eq!(top_user.len(), 1);
    assert_eq!(top_user[0][0], sql_probe);

    // ADMIN SHOW SLOW TOP INTERNAL 5 returns only internal queries.
    let top_int = exec_show_slow(&mut s, "ADMIN SHOW SLOW TOP INTERNAL 5").await;
    assert_eq!(top_int.len(), 1);
    assert_eq!(top_int[0][0], "SELECT 99 AS o4a_internal_probe");

    // ADMIN SHOW SLOW TOP ALL 5 returns both sorted by duration descending (5s internal first).
    let top_all = exec_show_slow(&mut s, "ADMIN SHOW SLOW TOP ALL 5").await;
    assert_eq!(top_all.len(), 2);
    assert_eq!(top_all[0][0], "SELECT 99 AS o4a_internal_probe");
    assert_eq!(top_all[1][0], sql_probe);
}

/// D16.1 PR-2 (Item 1): verifies all 3 Go `session.go:1464-1481` `SetProcessInfo` carry-over
/// and reset rules on BOTH the in-place `Arc::get_mut` reuse fast path (`strong_count == 1`)
/// and the COW fallback path (while a reader holds an `Arc<ProcessInfo>` snapshot clone).
#[test]
fn d161_set_process_info_carryover_reset_rules_in_place_and_cow() {
    use std::time::{Duration, SystemTime};

    let store = MockStore::new(10);
    let mut s = session(&store);
    let t1 = SystemTime::UNIX_EPOCH + Duration::from_secs(1_700_000_001);
    let t2 = SystemTime::UNIX_EPOCH + Duration::from_secs(1_700_000_002);
    let t3 = SystemTime::UNIX_EPOCH + Duration::from_secs(1_700_000_003);
    let log_t1 = SystemTime::UNIX_EPOCH + Duration::from_secs(1_700_000_010);
    let txn_log_t1 = SystemTime::UNIX_EPOCH + Duration::from_secs(1_700_000_020);

    // Seed initial ProcessInfo inside txn 100.
    s.vars_mut().state.txn_ctx.start_ts = 100;
    s.set_process_info("SELECT 1", t1, tidb_base::mysql::ComQuery, 0);
    let ptr_initial = {
        let snap = s.core().show_process_info().expect("initial pi");
        snap.expensive_log_time.store(Some(log_t1));
        snap.expensive_txn_log_time.store(Some(txn_log_t1));
        assert_eq!(snap.time, t1);
        Arc::as_ptr(&snap)
    };

    // 1. In-place fast path (strong_count == 1): same (info, command) and same txn 100.
    //    - Rule (a): expensive_log_time MUST reset to None.
    //    - Rule (b): expensive_txn_log_time MUST carry over (cur_txn_start_ts == 100 != 0).
    //    - Rule (c): time MUST carry over (info & command match).
    s.set_process_info("SELECT 1", t2, tidb_base::mysql::ComQuery, 0);
    let ptr_reused = {
        let snap = s.core().show_process_info().expect("in-place pi");
        assert_eq!(
            Arc::as_ptr(&snap),
            ptr_initial,
            "unique Arc<ProcessInfo> must reuse allocation in place"
        );
        assert_eq!(snap.expensive_log_time.load(), None);
        assert_eq!(snap.expensive_txn_log_time.load(), Some(txn_log_t1));
        assert_eq!(snap.time, t1);
        snap.expensive_log_time.store(Some(log_t1));
        Arc::as_ptr(&snap)
    };

    // 2. In-place fast path: different SQL, same txn 100 -> time updates, txn_log_time kept,
    //    expensive_log_time reset.
    s.set_process_info("SELECT 2", t2, tidb_base::mysql::ComQuery, 0);
    {
        let snap = s.core().show_process_info().expect("in-place sql change");
        assert_eq!(Arc::as_ptr(&snap), ptr_reused);
        assert_eq!(snap.time, t2);
        assert_eq!(snap.expensive_log_time.load(), None);
        assert_eq!(snap.expensive_txn_log_time.load(), Some(txn_log_t1));
    }

    // 3. In-place fast path: switching to txn 200 -> expensive_txn_log_time MUST reset.
    s.vars_mut().state.txn_ctx.start_ts = 200;
    s.set_process_info("SELECT 2", t3, tidb_base::mysql::ComQuery, 0);
    {
        let snap = s.core().show_process_info().expect("in-place txn switch");
        assert_eq!(Arc::as_ptr(&snap), ptr_reused);
        assert_eq!(snap.time, t2, "same (info, command) keeps time");
        assert_eq!(snap.cur_txn_start_ts, 200);
        assert_eq!(snap.expensive_txn_log_time.load(), None);
        // Set both timestamps again for COW check below.
        snap.expensive_log_time.store(Some(log_t1));
        snap.expensive_txn_log_time.store(Some(txn_log_t1));
    }

    // 4. COW fallback path (strong_count > 1): hold an outstanding snapshot clone while updating.
    let held = s.core().show_process_info().expect("held snapshot");
    s.set_process_info("SELECT 2", t3, tidb_base::mysql::ComStmtExecute, 50);
    let after_cow = s.core().show_process_info().expect("cow snapshot");
    assert!(
        !Arc::ptr_eq(&held, &after_cow),
        "held snapshot must trigger COW without mutating reader's Arc"
    );
    // Held snapshot remains intact.
    assert_eq!(held.command, tidb_base::mysql::ComQuery);
    assert_eq!(held.time, t2);
    assert_eq!(held.expensive_log_time.load(), Some(log_t1));
    // New COW snapshot follows all 3 rules (command changed -> time = t3; same txn 200 -> kept;
    // expensive_log_time -> None).
    assert_eq!(after_cow.command, tidb_base::mysql::ComStmtExecute);
    assert_eq!(after_cow.time, t3);
    assert_eq!(after_cow.max_execution_time, 50);
    assert_eq!(after_cow.expensive_log_time.load(), None);
    assert_eq!(after_cow.expensive_txn_log_time.load(), Some(txn_log_t1));

    // 5. cur_txn_start_ts == 0 must NEVER carry expensive_txn_log_time across non-txn calls.
    drop(held);
    drop(after_cow);
    s.vars_mut().state.txn_ctx.start_ts = 0;
    s.set_process_info("SELECT 3", t3, tidb_base::mysql::ComQuery, 0);
    {
        let snap = s.core().show_process_info().expect("zero txn pi");
        assert_eq!(snap.cur_txn_start_ts, 0);
        assert_eq!(snap.expensive_txn_log_time.load(), None);
        snap.expensive_txn_log_time.store(Some(txn_log_t1));
    }
    s.set_process_info("SELECT 4", t3, tidb_base::mysql::ComQuery, 0);
    let snap_after_zero = s.core().show_process_info().expect("zero txn pi 2");
    assert_eq!(snap_after_zero.expensive_txn_log_time.load(), None);
}

#[test]
fn d152_set_process_info_propagates_and_clears_runaway_checker_in_place_and_cow() {
    use std::time::{Duration, SystemTime};
    use tidb_kv::copr::{RunawayAction, RunawayChecker, RunawayCopRequestMut};

    #[derive(Debug)]
    struct DummyChecker;
    impl RunawayChecker for DummyChecker {
        fn before_executor(&self) -> Result<String, tidb_base::Error> {
            Ok(String::new())
        }
        fn before_cop_request(
            &self,
            _req: &mut RunawayCopRequestMut<'_>,
        ) -> Result<(), tidb_base::Error> {
            Ok(())
        }
        fn check_thresholds(
            &self,
            _ru_detail: Option<&tidb_execdetails::clientgo::RUDetails>,
            _process_keys: i64,
            _err: Option<&tidb_base::Error>,
        ) -> Result<(), tidb_base::Error> {
            Ok(())
        }
        fn reset_total_processed_keys(&self) {}
        fn check_action(&self) -> RunawayAction {
            RunawayAction::NoneAction
        }
        fn check_rule_kill_action(&self) -> (String, bool) {
            (String::new(), false)
        }
    }

    let store = MockStore::new(10);
    let mut s = session(&store);
    let t1 = SystemTime::UNIX_EPOCH + Duration::from_secs(1_700_000_001);

    // Seed initial ProcessInfo with no runaway_checker.
    s.set_process_info("SELECT 1", t1, tidb_base::mysql::ComQuery, 0);
    let ptr_initial = {
        let snap = s.core().show_process_info().expect("initial pi");
        assert!(snap.runaway_checker.is_none());
        Arc::as_ptr(&snap)
    };

    // In-place fast path (strong_count == 1): attaching a checker must update ProcessInfo in place.
    let checker: Arc<dyn RunawayChecker> = Arc::new(DummyChecker);
    s.vars_mut()
        .stmt_ctx_mut()
        .set_runaway_checker(Some(Arc::clone(&checker)));
    s.set_process_info(
        "SELECT SLEEP(3) FROM t LIMIT 1",
        t1,
        tidb_base::mysql::ComQuery,
        0,
    );
    {
        let snap = s.core().show_process_info().expect("in-place set checker");
        assert_eq!(Arc::as_ptr(&snap), ptr_initial, "must reuse Arc in place");
        let attached = snap
            .runaway_checker
            .as_ref()
            .expect("runaway_checker must be set in place");
        assert!(Arc::ptr_eq(attached, &checker));
    }

    // In-place fast path: clearing the checker (e.g. ComSleep / next stmt) must clear ProcessInfo.
    s.vars_mut().stmt_ctx_mut().set_runaway_checker(None);
    s.set_process_info("", t1, tidb_base::mysql::ComSleep, 0);
    {
        let snap = s
            .core()
            .show_process_info()
            .expect("in-place clear checker");
        assert_eq!(Arc::as_ptr(&snap), ptr_initial, "must reuse Arc in place");
        assert!(
            snap.runaway_checker.is_none(),
            "stale runaway_checker must be cleared"
        );
    }

    // COW path (strong_count > 1): attaching a checker while a reader holds a snapshot must copy.
    let held = s.core().show_process_info().expect("held snapshot");
    s.vars_mut()
        .stmt_ctx_mut()
        .set_runaway_checker(Some(Arc::clone(&checker)));
    s.set_process_info("SELECT 2", t1, tidb_base::mysql::ComQuery, 0);
    let after_cow = s.core().show_process_info().expect("cow snapshot");
    assert!(!Arc::ptr_eq(&held, &after_cow));
    assert!(held.runaway_checker.is_none());
    assert!(Arc::ptr_eq(
        after_cow
            .runaway_checker
            .as_ref()
            .expect("cow runaway_checker"),
        &checker
    ));
}

/// D16.1 PR-2 (Item 1): concurrent writer (`set_process_info`) + 4 readers (`load_full`)
/// exercising both in-place `Arc::get_mut` and COW paths without torn reads or panics.
#[test]
fn d161_process_info_slot_concurrent_in_place_and_cow_stress() {
    use std::sync::Barrier;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::time::{Duration, SystemTime};

    let store = MockStore::new(10);
    let mut s = session(&store);
    let base = SystemTime::UNIX_EPOCH + Duration::from_secs(1_700_000_000);
    // Publish an initial ProcessInfo before starting readers so `load_full()` is never `None`.
    s.set_process_info(
        "SELECT k FROM tc WHERE id = ?",
        base,
        tidb_base::mysql::ComStmtExecute,
        0,
    );
    let slot = s.process_info_slot();
    const NUM_READERS: usize = 4;
    let start_barrier = Arc::new(Barrier::new(NUM_READERS + 1));
    let readers_started_reading = Arc::new(AtomicUsize::new(0));
    let done = Arc::new(AtomicBool::new(false));
    let mut readers = Vec::with_capacity(NUM_READERS);
    for _ in 0..NUM_READERS {
        let sl = Arc::clone(&slot);
        let barrier = Arc::clone(&start_barrier);
        let started = Arc::clone(&readers_started_reading);
        let d = Arc::clone(&done);
        readers.push(std::thread::spawn(move || {
            barrier.wait();
            let mut seen = 0usize;
            loop {
                if let Some(pi) = sl.load_full() {
                    assert!(
                        pi.info.is_empty() || pi.info.starts_with("SELECT "),
                        "unexpected torn sql: {:?}",
                        pi.info
                    );
                    seen += 1;
                    if seen == 1 {
                        started.fetch_add(1, Ordering::Release);
                    }
                }
                if seen >= 1 && d.load(Ordering::Acquire) {
                    break;
                }
            }
            seen
        }));
    }

    start_barrier.wait();
    let mut i = 0u64;
    while i < 4_000 || readers_started_reading.load(Ordering::Acquire) < NUM_READERS {
        s.vars_mut().state.txn_ctx.start_ts = (i / 10) + 1;
        let sql = if i.is_multiple_of(2) {
            "SELECT k FROM tc WHERE id = ?"
        } else {
            ""
        };
        let cmd = if i.is_multiple_of(2) {
            tidb_base::mysql::ComStmtExecute
        } else {
            tidb_base::mysql::ComSleep
        };
        s.set_process_info(sql, base + Duration::from_millis(i), cmd, i % 100);
        if i >= 4_000 {
            std::thread::yield_now();
        }
        i += 1;
    }
    done.store(true, Ordering::Release);
    let mut total_reads = 0usize;
    for h in readers {
        let seen = h.join().unwrap();
        assert!(
            seen > 0,
            "every reader thread must observe at least one read"
        );
        total_reads += seen;
    }
    assert!(total_reads >= NUM_READERS);
}

/// D13.2 Slice 3 (Decision 3A): `ADMIN RELOAD BINDINGS` refreshes `Domain::bind_info_cache()`
/// on demand without requiring `SuperPriv` (Go `planbuilder.go:1728-1729`) and executes cleanly
/// both in autocommit mode and inside a `BEGIN PESSIMISTIC` transaction.
#[tokio::test]
async fn d132_s3_admin_reload_bindings_reloads_cache_without_super_priv_and_in_pessimistic_txn() {
    use tidb_model::{ColumnInfo, DBInfo, StatePublic, TableInfo};
    use tidb_parser::model::CIStr;
    use tidb_privilege::{Handle as PrivHandle, MySQLPrivilege, UserPrivileges, UserRecord};
    use tidb_types::field_type::new_field_type;

    let store = MockStore::new(10);
    let domain = Arc::new(tidb_domain::new_domain(
        Arc::clone(&store) as Arc<dyn tidb_kv::kv::Storage>
    ));

    // Build an InfoSchema containing both `test.sbtest1` and `mysql.bind_info` (tid=101).
    let bind_cols: Vec<Arc<ColumnInfo>> = [
        ("original_sql", tidb_base::mysql::TypeBlob),
        ("bind_sql", tidb_base::mysql::TypeBlob),
        ("default_db", tidb_base::mysql::TypeBlob),
        ("status", tidb_base::mysql::TypeBlob),
        ("create_time", tidb_base::mysql::TypeTimestamp),
        ("update_time", tidb_base::mysql::TypeTimestamp),
        ("charset", tidb_base::mysql::TypeBlob),
        ("collation", tidb_base::mysql::TypeBlob),
        ("source", tidb_base::mysql::TypeVarchar),
        ("sql_digest", tidb_base::mysql::TypeVarchar),
        ("plan_digest", tidb_base::mysql::TypeVarchar),
    ]
    .into_iter()
    .enumerate()
    .map(|(i, (name, tp))| {
        Arc::new(ColumnInfo {
            id: (i + 1) as i64,
            name: CIStr::new(name),
            offset: i as isize,
            field_type: new_field_type(tp),
            state: StatePublic,
            ..Default::default()
        })
    })
    .collect();
    let bind_tbl = Arc::new(TableInfo {
        id: 101,
        name: CIStr::new("bind_info"),
        columns: Some(bind_cols),
        state: StatePublic,
        ..Default::default()
    });
    let mut mysql_db = DBInfo {
        id: 2,
        name: CIStr::new("mysql"),
        state: StatePublic,
        ..Default::default()
    };
    mysql_db.deprecated.tables = Some(vec![bind_tbl]);

    let sb_col = Arc::new(ColumnInfo {
        id: 1,
        name: CIStr::new("id"),
        offset: 0,
        field_type: new_field_type(tidb_base::mysql::TypeLonglong),
        state: StatePublic,
        ..Default::default()
    });
    let sb_col_c = Arc::new(ColumnInfo {
        id: 2,
        name: CIStr::new("c"),
        offset: 1,
        field_type: new_field_type(tidb_base::mysql::TypeLonglong),
        state: StatePublic,
        ..Default::default()
    });
    let sb_tbl = Arc::new(TableInfo {
        id: 200,
        name: CIStr::new("t_bind"),
        columns: Some(vec![sb_col, sb_col_c]),
        state: StatePublic,
        ..Default::default()
    });
    let mut test_db = DBInfo {
        id: 3,
        name: CIStr::new("test"),
        state: StatePublic,
        ..Default::default()
    };
    test_db.deprecated.tables = Some(vec![sb_tbl]);

    let mut is_builder =
        tidb_infoschema::new_builder(None, None, tidb_infoschema::infoschema_v2::new_data());
    is_builder
        .init_with_db_infos(vec![mysql_db, test_db], Vec::new(), Vec::new(), 1)
        .await
        .unwrap();
    let is: tidb_executor::glue::InfoSchemaRef = Arc::new(is_builder.build(u64::MAX).await);
    domain.info_cache().insert(Arc::clone(&is), 0);

    // Seed initial empty bind_info snapshot on Domain.
    domain.reload_bind_info().await.unwrap();
    assert_eq!(domain.bind_info_cache().load().enabled_count(), 0);

    // Unprivileged user (SELECT on `test`, NO SuperPriv).
    let mut priv_snap = MySQLPrivilege::new();
    priv_snap.add_user(UserRecord::new(
        "%",
        "non_super",
        tidb_base::mysql::SelectPriv,
    ));
    let priv_handle = Arc::new(PrivHandle::new(priv_snap));

    let mut s = session(&store);
    s.set_domain(Some(Arc::clone(&domain)));
    s.set_domain_info_schema(Arc::clone(&is));
    s.set_privilege_manager(Some(Arc::new(UserPrivileges::new(
        "non_super",
        "%",
        priv_handle,
    ))));
    s.vars_mut().user = Some(tidb_parser::auth::UserIdentity {
        username: "non_super".to_owned(),
        hostname: "%".to_owned(),
        ..Default::default()
    });
    s.vars_mut().current_db = "test".to_owned();

    // Insert a new global binding directly into MockStore's `mysql.bind_info` KV space.
    let (orig, dig) =
        tidb_parser::normalize_digest_for_binding("SELECT * FROM `test`.`t_bind` WHERE `id` = 1");
    let ts = tidb_types::time::new_time(
        tidb_types::time::from_date(2026, 4, 1, 12, 0, 0, 0),
        tidb_base::mysql::TypeTimestamp,
        3,
    );
    let col_ids: Vec<i64> = (1..=11).collect();
    let row_vals = vec![
        tidb_types::datum::new_string_datum(orig),
        tidb_types::datum::new_string_datum(
            "SELECT /*+ MAX_EXECUTION_TIME(1500) */ * FROM `test`.`t_bind` WHERE `id` = 1"
                .to_owned(),
        ),
        tidb_types::datum::new_string_datum("test".to_owned()),
        tidb_types::datum::new_string_datum("enabled".to_owned()),
        tidb_types::datum::new_time_datum(ts),
        tidb_types::datum::new_time_datum(ts),
        tidb_types::datum::new_string_datum("utf8mb4".to_owned()),
        tidb_types::datum::new_string_datum("utf8mb4_bin".to_owned()),
        tidb_types::datum::new_string_datum("manual".to_owned()),
        tidb_types::datum::new_string_datum(dig.string().to_owned()),
        tidb_types::datum::new_string_datum(String::new()),
    ];
    let key = tidb_tablecodec::encode_row_key_with_handle(
        101,
        &tidb_kv::Handle::Int(tidb_kv::key::IntHandle(1)),
    );
    let mut enc = tidb_tablecodec::rowcodec::Encoder::default();
    let val = enc
        .encode(
            Some(&tidb_base::gostd::time::utc()),
            &col_ids,
            &row_vals,
            None,
            Vec::new(),
        )
        .unwrap();
    store.rows.lock().insert(key.0, val);

    // Before ADMIN RELOAD BINDINGS: cache still has 0 bindings.
    assert_eq!(domain.bind_info_cache().load().enabled_count(), 0);

    // 1. Autocommit `ADMIN RELOAD BINDINGS` as non-SUPER user succeeds and refreshes cache.
    let rs = s
        .execute_stmt(parse("ADMIN RELOAD BINDINGS"), "ADMIN RELOAD BINDINGS")
        .await
        .expect("ADMIN RELOAD BINDINGS must succeed without SuperPriv");
    assert!(rs.is_none());
    assert_eq!(domain.bind_info_cache().load().enabled_count(), 1);

    // Next query immediately matches the newly reloaded global binding.
    let explain_sql = "EXPLAIN SELECT * FROM t_bind WHERE id = 42";
    let rs = s
        .execute_stmt(parse(explain_sql), explain_sql)
        .await
        .unwrap()
        .expect("EXPLAIN rows");
    rs.close(&mut s).await.unwrap();
    assert!(
        s.vars().found_in_binding,
        "EXPLAIN after ADMIN RELOAD BINDINGS must match the newly reloaded binding"
    );

    // 2. Also succeeds inside a `BEGIN PESSIMISTIC` transaction (not misclassified as DML).
    s.execute_stmt(parse("BEGIN PESSIMISTIC"), "BEGIN PESSIMISTIC")
        .await
        .unwrap();
    let rs_txn = s
        .execute_stmt(parse("ADMIN RELOAD BINDINGS"), "ADMIN RELOAD BINDINGS")
        .await
        .expect("ADMIN RELOAD BINDINGS must succeed inside BEGIN PESSIMISTIC");
    assert!(rs_txn.is_none());
    s.execute_stmt(parse("ROLLBACK"), "ROLLBACK").await.unwrap();

    // 3. B1 regression: when quota caused eviction, raising `tidb_mem_quota_binding_cache` and
    //    running `ADMIN RELOAD BINDINGS` with NO change in `mysql.bind_info` MUST perform a full
    //    rebuild (`store_full`) and refill all bindings into the LRU cache (Go `LoadFromStorageToCache(true)`).
    let (orig2, dig2) =
        tidb_parser::normalize_digest_for_binding("SELECT * FROM `test`.`t_bind` WHERE `c` = 1");
    let ts2 = tidb_types::time::new_time(
        tidb_types::time::from_date(2026, 4, 1, 12, 0, 5, 0),
        tidb_base::mysql::TypeTimestamp,
        3,
    );
    let row_vals2 = vec![
        tidb_types::datum::new_string_datum(orig2),
        tidb_types::datum::new_string_datum(
            "SELECT /*+ MAX_EXECUTION_TIME(2500) */ * FROM `test`.`t_bind` WHERE `c` = 1"
                .to_owned(),
        ),
        tidb_types::datum::new_string_datum("test".to_owned()),
        tidb_types::datum::new_string_datum("enabled".to_owned()),
        tidb_types::datum::new_time_datum(ts2),
        tidb_types::datum::new_time_datum(ts2),
        tidb_types::datum::new_string_datum("utf8mb4".to_owned()),
        tidb_types::datum::new_string_datum("utf8mb4_bin".to_owned()),
        tidb_types::datum::new_string_datum("manual".to_owned()),
        tidb_types::datum::new_string_datum(dig2.string().to_owned()),
        tidb_types::datum::new_string_datum(String::new()),
    ];
    let key2 = tidb_tablecodec::encode_row_key_with_handle(
        101,
        &tidb_kv::Handle::Int(tidb_kv::key::IntHandle(2)),
    );
    let mut enc2 = tidb_tablecodec::rowcodec::Encoder::default();
    let val2 = enc2
        .encode(
            Some(&tidb_base::gostd::time::utc()),
            &col_ids,
            &row_vals2,
            None,
            Vec::new(),
        )
        .unwrap();
    store.rows.lock().insert(key2.0, val2);

    // Load both rows with a tight quota that fits only 1 binding -> 1 evicted.
    let all_now = domain.bind_info_cache().all_bindings();
    let one_mem =
        tidb_domain::calc_bind_cache_kv_mem(&all_now[0].sql_digest, &[Arc::clone(&all_now[0])]);
    domain
        .bind_info_cache()
        .set_binding_cache_capacity(one_mem + 16);
    domain.reload_bind_info().await.unwrap();
    assert_eq!(domain.bind_info_cache().enabled_count(), 1);
    assert!(domain.bind_info_cache().has_evicted());

    // Raise quota WITHOUT changing `mysql.bind_info`, then run `ADMIN RELOAD BINDINGS`.
    domain
        .bind_info_cache()
        .set_binding_cache_capacity(64 * 1024 * 1024);
    assert_eq!(
        domain.bind_info_cache().enabled_count(),
        1,
        "raising capacity alone does not backfill evicted bindings"
    );
    s.execute_stmt(parse("ADMIN RELOAD BINDINGS"), "ADMIN RELOAD BINDINGS")
        .await
        .expect("ADMIN RELOAD BINDINGS after quota raise succeeds");
    assert_eq!(
        domain.bind_info_cache().enabled_count(),
        2,
        "ADMIN RELOAD BINDINGS must perform a full rebuild and refill evicted bindings even when mysql.bind_info fingerprint is unchanged"
    );
    assert!(
        !domain.bind_info_cache().has_evicted(),
        "evicted flag must be cleared after full rebuild fits all bindings"
    );
    domain.close().await;
}

/// D14.3 T-5 end-to-end Top SQL session/executor/runtime wiring test:
/// - OFF mode: zero SQL/Plan metadata registration, zero stmtstats, `AVG_TIDB_CPU_TIME == 0`.
/// - ON mode (100%): `SQLMeta` & `PlanMeta` registered, `StatementStats` records execution,
///   `DistSQLContext` cache invalidated so `kv_exec_counter` propagates even after early cache init,
///   `ExecPool` + `credit_current_stmt_tail_and_seal` populates `Tidb_cpu_time > 0` and
///   `INFORMATION_SCHEMA.STATEMENTS_SUMMARY.AVG_TIDB_CPU_TIME > 0`.
/// - Sampling rate 0% vs 50% (`#116` & `#122`): metadata always registered; 0% skips stmtstats
///   and `Tidb_cpu_time`; 50% accounts `Tidb_cpu_time` on all executions and weights sampled
///   `stmtstats` by `2`.
/// - Dropping a `Session` without `close()` marks `StatementStats::finished() == true`.
#[test]
fn topsql_end_to_end_session_lifecycle_sampling_and_dist_sql_invalidation() {
    use tidb_observe::topsql::collector::ProcessCpuTimeUpdater;
    use tidb_observe::topsql::reporter::TopSqlReporter;
    use tidb_observe::topsql::stmtstats::StatementStatsMap;
    use tidb_observe::topsql::{collector::SqlCpuTimeRecord, setup_top_sql_for_test};

    type RecordedSql = (Vec<u8>, Vec<u8>, bool);
    type RecordedPlan = (Vec<u8>, String, bool);

    struct SpyReporter {
        sqls: parking_lot::Mutex<Vec<RecordedSql>>,
        plans: parking_lot::Mutex<Vec<RecordedPlan>>,
    }
    impl SpyReporter {
        fn new() -> Self {
            Self {
                sqls: parking_lot::Mutex::new(Vec::new()),
                plans: parking_lot::Mutex::new(Vec::new()),
            }
        }
    }
    impl tidb_observe::topsql::collector::Collector for SpyReporter {
        fn collect(&self, _data: Vec<SqlCpuTimeRecord>) {}
    }
    impl tidb_observe::topsql::stmtstats::Collector for SpyReporter {
        fn collect_stmt_stats_map(&self, _data: StatementStatsMap) {}
    }
    impl TopSqlReporter for SpyReporter {
        fn start(&self) {}
        fn bind_process_cpu_time_updater(&self, _updater: Option<Arc<dyn ProcessCpuTimeUpdater>>) {}
        fn register_sql(&self, sql_digest: &[u8], normalized_sql: &[u8], is_internal: bool) {
            self.sqls
                .lock()
                .push((sql_digest.to_vec(), normalized_sql.to_vec(), is_internal));
        }
        fn register_plan(&self, plan_digest: &[u8], normalized_plan: &str, is_large: bool) {
            self.plans
                .lock()
                .push((plan_digest.to_vec(), normalized_plan.to_owned(), is_large));
        }
        fn close(&self) {}
    }

    let _topsql_lock = TOPSQL_SESSION_TEST_LOCK.lock();
    let prev_enabled = tidb_sessionctx::topsql_state::top_sql_enabled();
    let prev_rate = tidb_sessionctx::topsql_state::top_sql_sample_rate();
    let prev_runtime = tidb_runtime::topsql_cpu::is_enabled();
    let spy = Arc::new(SpyReporter::new());
    let prev_reporter = setup_top_sql_for_test(Arc::clone(&spy) as Arc<dyn TopSqlReporter>);
    struct Restore {
        enabled: bool,
        rate: f64,
        runtime: bool,
        reporter: Option<Arc<dyn TopSqlReporter>>,
    }
    impl Drop for Restore {
        fn drop(&mut self) {
            if let Some(r) = self.reporter.take() {
                let _ = setup_top_sql_for_test(r);
            }
            tidb_runtime::topsql_cpu::set_enabled(self.runtime);
            tidb_sessionctx::topsql_state::set_top_sql_sample_rate(self.rate);
            if self.enabled {
                tidb_sessionctx::topsql_state::enable_top_sql();
            } else {
                tidb_sessionctx::topsql_state::disable_top_sql();
            }
        }
    }
    let _restore = Restore {
        enabled: prev_enabled,
        rate: prev_rate,
        runtime: prev_runtime,
        reporter: Some(prev_reporter),
    };

    let rt = tidb_runtime::Runtime::new(tidb_runtime::RuntimeConfig {
        worker_threads: 2,
        ..Default::default()
    })
    .unwrap();

    let spy_clone = Arc::clone(&spy);
    rt.block_on(async move {
        async fn drain_async(s: &mut Session, rs: &mut crate::ExecStmtResult) {
            let mut chk = rs.new_chunk().unwrap();
            loop {
                rs.next(s, &mut chk).await.unwrap();
                if chk.num_rows() == 0 {
                    break;
                }
            }
        }

        let store = MockStore::new(100);
        let mut s = session(&store);
        s.core.sctx.vars.current_db = "topsql_t5_test".to_owned();
        let stmt_stats = Arc::clone(&s.core.sctx.stmt_stats);

        // 1. OFF mode: fast plan skips metadata registration, stmtstats, and KvExecCounter.
        tidb_sessionctx::topsql_state::disable_top_sql();
        tidb_runtime::topsql_cpu::set_enabled(false);
        tidb_sessionctx::topsql_state::set_top_sql_sample_rate(100.0);
        let mut rs = s
            .execute_stmt(parse("SELECT 1"), "SELECT 1")
            .await
            .unwrap()
            .expect("record set");
        drain_async(&mut s, &mut rs).await;
        rs.close(&mut s).await.unwrap();
        assert!(
            spy_clone.sqls.lock().is_empty(),
            "OFF must not register SQL"
        );
        assert!(
            spy_clone.plans.lock().is_empty(),
            "OFF must not register plan"
        );
        assert!(
            stmt_stats.take().is_empty(),
            "OFF must not record stmtstats"
        );
        assert!(s.core.sctx.vars.stmt_ctx().kv_exec_counter().is_none());

        // 2. ON mode (100%): DistSQLContext invalidation + CPU accounting + metadata + stmtstats.
        tidb_sessionctx::topsql_state::enable_top_sql();
        tidb_runtime::topsql_cpu::set_enabled(true);
        // Pre-populate dist_sql_ctx_cache before statement execution to verify invalidation.
        let cached_before = s.core.get_dist_sql_ctx();
        assert!(cached_before.kv_exec_counter.is_none());

        // Execute a real query that burns a bit of CPU in expression evaluation so the
        // zero-syscall tail credit records positive `Tidb_cpu_time`.
        let sql = "SELECT SHA2(REPEAT('a', 10000), 256)";
        s.core.sctx.vars.sql_cpu_usages.reset_cpu_times();
        let mut rs = s
            .execute_stmt(parse(sql), sql)
            .await
            .unwrap()
            .expect("record set");
        drain_async(&mut s, &mut rs).await;
        // Verify DistSQLContext now carries the statement's KvExecCounter.
        assert!(
            s.core.get_dist_sql_ctx().kv_exec_counter.is_some(),
            "set_kv_exec_counter must invalidate cached DistSQLContext"
        );
        rs.close(&mut s).await.unwrap();

        assert!(
            !spy_clone.sqls.lock().is_empty(),
            "ON mode must register SQLMeta"
        );
        assert!(
            !spy_clone.plans.lock().is_empty(),
            "ON mode must register PlanMeta"
        );
        let taken = stmt_stats.take();
        let total_exec: u64 = taken.values().map(|v| v.exec_count).sum();
        assert_eq!(total_exec, 1, "ON 100% must record exec_count == 1");
        let cpu = s.core.sctx.vars.sql_cpu_usages.get_cpu_usages();
        assert!(
            cpu.tidb_cpu_time > std::time::Duration::ZERO,
            "ExecPool tail crediting must populate positive tidb_cpu_time"
        );

        // 3. Sampling rate = 0%: metadata still registered, stmtstats & Tidb_cpu_time skipped (#122).
        spy_clone.sqls.lock().clear();
        spy_clone.plans.lock().clear();
        tidb_sessionctx::topsql_state::set_top_sql_sample_rate(0.0);
        s.core.sctx.vars.sql_cpu_usages.reset_cpu_times();
        let mut rs0 = s
            .execute_stmt(parse("SELECT 2"), "SELECT 2")
            .await
            .unwrap()
            .expect("record set");
        drain_async(&mut s, &mut rs0).await;
        rs0.close(&mut s).await.unwrap();
        assert!(
            !spy_clone.sqls.lock().is_empty(),
            "SQLMeta must still register even at 0% sample rate"
        );
        assert!(
            stmt_stats.take().is_empty(),
            "0% sample rate must skip stmtstats"
        );
        assert_eq!(
            s.core
                .sctx
                .vars
                .sql_cpu_usages
                .get_cpu_usages()
                .tidb_cpu_time,
            std::time::Duration::ZERO,
            "0% sample rate must not account tidb_cpu_time (#122)"
        );

        // 4. Sampling rate = 50% (#116 & #122): sampled stmtstats entries carry weight 2.
        tidb_sessionctx::topsql_state::set_top_sql_sample_rate(50.0);
        let mut saw_positive_cpu = false;
        for _ in 0..30 {
            s.core.sctx.vars.sql_cpu_usages.reset_cpu_times();
            let mut rs50 = s
                .execute_stmt(parse(sql), sql)
                .await
                .unwrap()
                .expect("record set");
            drain_async(&mut s, &mut rs50).await;
            rs50.close(&mut s).await.unwrap();
            if s.core
                .sctx
                .vars
                .sql_cpu_usages
                .get_cpu_usages()
                .tidb_cpu_time
                > std::time::Duration::ZERO
            {
                saw_positive_cpu = true;
            }
        }
        assert!(
            saw_positive_cpu,
            "50% sample rate must account Tidb_cpu_time (#122)"
        );
        let taken50 = stmt_stats.take();
        let exec50: u64 = taken50.values().map(|v| v.exec_count).sum();
        assert_eq!(
            exec50 % 2,
            0,
            "50% sample rate must extrapolate each sampled execution by weight 2 (got {exec50})"
        );

        // 5. Dropping Session without close() must mark StatementStats finished.
        assert!(!stmt_stats.finished());
        drop(s);
        assert!(stmt_stats.finished());
    });
}

/// D13.2 Slice 5 end-to-end session execution test:
/// - `CREATE/DROP [SESSION|GLOBAL] BINDING` (SQL + shorthand `USING` + `SQL DIGEST` + `@user_var`)
/// - `SET BINDING [DISABLED|ENABLED]` (SQL + `SQL DIGEST`) with Go v8.5.8 `go-bug-kept` always-warn
/// - `ADMIN FLUSH BINDINGS` draining `InvalidBindingCache` + reloading cache
/// - `SuperPriv` enforcement on `CREATE/DROP/SET` vs no `SuperPriv` on `ADMIN FLUSH/EVOLVE/RELOAD`
/// - `validate_create_sql_binding_details` failing on nonexistent table / invalid hint without mutating cache
/// - Query matching created binding (`@@last_plan_from_binding`) and dropping nonexistent returns 0 rows without error
#[tokio::test]
async fn d132_s5_session_and_global_binding_ddl_e2e() {
    use std::sync::atomic::{AtomicI64, Ordering};
    use tidb_domain::bind_info_write::{
        BindInfoStore, BindInfoTxnError, BindInfoWriteSchema, BindInfoWriteTxn,
        encode_bind_info_record, encode_sql_index_kv, encode_time_index_kv,
        utc_timestamp3_from_system_time,
    };
    use tidb_domain::{BUILTIN_PSEUDO_SQL_FOR_BIND_LOCK, BindInfoRow};
    use tidb_model::{ColumnInfo, DBInfo, IndexColumn, IndexInfo, StatePublic, TableInfo};
    use tidb_parser::model::CIStr;
    use tidb_privilege::{Handle as PrivHandle, MySQLPrivilege, UserPrivileges, UserRecord};
    use tidb_types::field_type::new_field_type;

    /// Minimal `BindInfoStore` backed directly by `MockStore.rows` so `Domain`'s KV reads and
    /// `BindInfoWriteTxn` writes share the exact same in-memory KV state.
    struct MockSessionBindStore {
        kv: Arc<MockStore>,
        next_row_id: AtomicI64,
    }
    struct MockSessionBindTxn {
        kv: Arc<MockStore>,
        staged_puts: Vec<(Vec<u8>, Vec<u8>)>,
        staged_deletes: Vec<Vec<u8>>,
    }

    #[async_trait::async_trait]
    impl BindInfoWriteTxn for MockSessionBindTxn {
        async fn lock_keys(&mut self, _keys: Vec<Vec<u8>>) -> Result<(), BindInfoTxnError> {
            Ok(())
        }
        async fn refresh_current_read_ts(&mut self) -> Result<(), BindInfoTxnError> {
            Ok(())
        }
        async fn current_read_scan(
            &mut self,
            start: Vec<u8>,
            end: Vec<u8>,
        ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, BindInfoTxnError> {
            let mut rows: Vec<(Vec<u8>, Vec<u8>)> = self
                .kv
                .rows
                .lock()
                .iter()
                .filter(|(k, _)| k.as_slice() >= start.as_slice() && k.as_slice() < end.as_slice())
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect();
            rows.sort_by(|a, b| a.0.cmp(&b.0));
            Ok(rows)
        }
        async fn current_read_get(
            &mut self,
            key: Vec<u8>,
        ) -> Result<Option<Vec<u8>>, BindInfoTxnError> {
            Ok(self.kv.rows.lock().get(&key).cloned())
        }
        async fn put(&mut self, key: Vec<u8>, val: Vec<u8>) -> Result<(), BindInfoTxnError> {
            self.staged_puts.push((key, val));
            Ok(())
        }
        async fn insert(&mut self, key: Vec<u8>, val: Vec<u8>) -> Result<(), BindInfoTxnError> {
            self.staged_puts.push((key, val));
            Ok(())
        }
        async fn delete(&mut self, key: Vec<u8>) -> Result<(), BindInfoTxnError> {
            self.staged_deletes.push(key);
            Ok(())
        }
        async fn verify_table_info_unchanged(
            &mut self,
            _db_id: i64,
            _table_id: i64,
            _expected_json: &[u8],
        ) -> Result<(), BindInfoTxnError> {
            Ok(())
        }
        async fn commit(self: Box<Self>) -> Result<(), BindInfoTxnError> {
            let mut map = self.kv.rows.lock();
            for k in self.staged_deletes {
                map.remove(&k);
            }
            for (k, v) in self.staged_puts {
                map.insert(k, v);
            }
            Ok(())
        }
        async fn rollback(self: Box<Self>) {}
    }

    #[async_trait::async_trait]
    impl BindInfoStore for MockSessionBindStore {
        async fn load_table_info_raw(
            &self,
            _db_id: i64,
            _table_id: i64,
        ) -> Result<Option<Vec<u8>>, tidb_base::Error> {
            Ok(None)
        }
        async fn begin_pessimistic(&self) -> Result<Box<dyn BindInfoWriteTxn>, BindInfoTxnError> {
            Ok(Box::new(MockSessionBindTxn {
                kv: Arc::clone(&self.kv),
                staged_puts: Vec::new(),
                staged_deletes: Vec::new(),
            }))
        }
        async fn alloc_row_ids(
            &self,
            _db_id: i64,
            _table_id: i64,
            count: u64,
            _auto_id_cache: i64,
            _table_version: u16,
        ) -> Result<(i64, i64), tidb_base::Error> {
            let base = self.next_row_id.fetch_add(count as i64, Ordering::SeqCst);
            Ok((base, base + count as i64))
        }
    }

    let store = MockStore::new(10);
    let domain = Arc::new(tidb_domain::new_domain(
        Arc::clone(&store) as Arc<dyn tidb_kv::kv::Storage>
    ));

    // Build `mysql.bind_info` (tid=101, 11 cols + sql_index + time_index) and `test.t_bind` (tid=200).
    let bind_cols: Vec<Arc<ColumnInfo>> = [
        ("original_sql", tidb_base::mysql::TypeBlob),
        ("bind_sql", tidb_base::mysql::TypeBlob),
        ("default_db", tidb_base::mysql::TypeBlob),
        ("status", tidb_base::mysql::TypeBlob),
        ("create_time", tidb_base::mysql::TypeTimestamp),
        ("update_time", tidb_base::mysql::TypeTimestamp),
        ("charset", tidb_base::mysql::TypeBlob),
        ("collation", tidb_base::mysql::TypeBlob),
        ("source", tidb_base::mysql::TypeVarchar),
        ("sql_digest", tidb_base::mysql::TypeVarchar),
        ("plan_digest", tidb_base::mysql::TypeVarchar),
    ]
    .into_iter()
    .enumerate()
    .map(|(i, (name, tp))| {
        Arc::new(ColumnInfo {
            id: (i + 1) as i64,
            name: CIStr::new(name),
            offset: i as isize,
            field_type: new_field_type(tp),
            state: StatePublic,
            ..Default::default()
        })
    })
    .collect();
    let sql_index = Arc::new(IndexInfo {
        id: 1,
        name: CIStr::new("sql_index"),
        table: CIStr::new("bind_info"),
        columns: Some(vec![
            IndexColumn {
                name: CIStr::new("original_sql"),
                offset: 0,
                length: 700,
                use_changing_type: false,
            },
            IndexColumn {
                name: CIStr::new("default_db"),
                offset: 2,
                length: 68,
                use_changing_type: false,
            },
        ]),
        state: StatePublic,
        ..Default::default()
    });
    let time_index = Arc::new(IndexInfo {
        id: 2,
        name: CIStr::new("time_index"),
        table: CIStr::new("bind_info"),
        columns: Some(vec![IndexColumn {
            name: CIStr::new("update_time"),
            offset: 5,
            length: -1,
            use_changing_type: false,
        }]),
        state: StatePublic,
        ..Default::default()
    });
    let bind_tbl = Arc::new(TableInfo {
        id: 101,
        name: CIStr::new("bind_info"),
        columns: Some(bind_cols),
        indices: Some(vec![sql_index, time_index]),
        state: StatePublic,
        version: 5,
        max_column_id: 11,
        ..Default::default()
    });
    let mut mysql_db = DBInfo {
        id: 2,
        name: CIStr::new("mysql"),
        state: StatePublic,
        ..Default::default()
    };
    mysql_db.deprecated.tables = Some(vec![Arc::clone(&bind_tbl)]);

    let t_bind_col = Arc::new(ColumnInfo {
        id: 1,
        name: CIStr::new("id"),
        offset: 0,
        field_type: new_field_type(tidb_base::mysql::TypeLonglong),
        state: StatePublic,
        ..Default::default()
    });
    let t_bind = Arc::new(TableInfo {
        id: 200,
        name: CIStr::new("t_bind"),
        columns: Some(vec![t_bind_col]),
        state: StatePublic,
        ..Default::default()
    });
    let mut test_db = DBInfo {
        id: 3,
        name: CIStr::new("test"),
        state: StatePublic,
        ..Default::default()
    };
    test_db.deprecated.tables = Some(vec![t_bind]);

    let mut is_builder =
        tidb_infoschema::new_builder(None, None, tidb_infoschema::infoschema_v2::new_data());
    is_builder
        .init_with_db_infos(vec![mysql_db, test_db], Vec::new(), Vec::new(), 1)
        .await
        .unwrap();
    let is: tidb_executor::glue::InfoSchemaRef = Arc::new(is_builder.build(u64::MAX).await);
    domain.info_cache().insert(Arc::clone(&is), 0);

    // Seed the builtin lock row required by `LockBindInfoSQL` (`D13.2` S4).
    let schema = BindInfoWriteSchema::resolve(2, Arc::clone(&bind_tbl)).unwrap();
    let lock_ts = utc_timestamp3_from_system_time(std::time::SystemTime::now());
    let lock_row = BindInfoRow {
        original_sql: BUILTIN_PSEUDO_SQL_FOR_BIND_LOCK.to_owned(),
        bind_sql: "builtin_pseudo_sql_for_bind_lock".to_owned(),
        default_db: "mysql".to_owned(),
        status: "builtin".to_owned(),
        create_time: lock_ts,
        update_time: lock_ts,
        charset: String::new(),
        collation: String::new(),
        source: "builtin".to_owned(),
        sql_digest: String::new(),
        plan_digest: String::new(),
    };
    let (lock_rec_key, lock_rec_val) = encode_bind_info_record(&schema, &lock_row, 1).unwrap();
    let (sql_ik, sql_iv) = encode_sql_index_kv(&schema, &lock_row, 1).unwrap();
    let (time_ik, time_iv) = encode_time_index_kv(&schema, &lock_row, 1).unwrap();
    {
        let mut map = store.rows.lock();
        map.insert(lock_rec_key, lock_rec_val);
        map.insert(sql_ik, sql_iv);
        map.insert(time_ik, time_iv);
    }

    let bind_store = Arc::new(MockSessionBindStore {
        kv: Arc::clone(&store),
        next_row_id: AtomicI64::new(10),
    });
    domain.set_bind_info_store(Some(bind_store));
    domain.reload_bind_info().await.unwrap();

    // Helper: execute SQL and drain result rows as strings.
    let parse_one = |sql: &str| {
        tidb_parser::parse(sql, &tidb_parser::ParseOptions::default())
            .unwrap_or_else(|e| panic!("parse `{sql}` failed: {e}"))
            .stmts
            .pop()
            .unwrap()
    };

    // --- Part 1: Privilege check (non-SUPER user rejected on CREATE/DROP/SET, allowed on ADMIN FLUSH) ---
    let mut priv_snap = MySQLPrivilege::new();
    priv_snap.add_user(UserRecord::new(
        "%",
        "non_super",
        tidb_base::mysql::SelectPriv,
    ));
    priv_snap.add_user(UserRecord::new(
        "%",
        "root",
        tidb_base::mysql::SuperPriv | tidb_base::mysql::SelectPriv,
    ));
    let priv_handle = Arc::new(PrivHandle::new(priv_snap));

    let mut unpriv = session(&store);
    unpriv.set_domain(Some(Arc::clone(&domain)));
    unpriv.set_domain_info_schema(Arc::clone(&is));
    unpriv.set_privilege_manager(Some(Arc::new(UserPrivileges::new(
        "non_super",
        "%",
        Arc::clone(&priv_handle),
    ))));
    unpriv.vars_mut().user = Some(tidb_parser::auth::UserIdentity {
        username: "non_super".to_owned(),
        hostname: "%".to_owned(),
        ..Default::default()
    });
    unpriv.vars_mut().current_db = "test".to_owned();

    for denied_sql in [
        "CREATE SESSION BINDING FOR SELECT * FROM t_bind WHERE id = 1 USING SELECT * FROM t_bind WHERE id = 1",
        "DROP SESSION BINDING FOR SELECT * FROM t_bind WHERE id = 1",
        "SET BINDING DISABLED FOR SELECT * FROM t_bind WHERE id = 1",
    ] {
        let err = unpriv
            .execute_stmt(parse_one(denied_sql), denied_sql)
            .await
            .err()
            .unwrap_or_else(|| panic!("expected privilege error for `{denied_sql}`"));
        assert!(
            err.to_string().contains("privilege check for 'Super'")
                || err.to_string().contains("Access denied"),
            "unexpected error for `{denied_sql}`: {err}"
        );
    }
    unpriv
        .execute_stmt(parse_one("ADMIN FLUSH BINDINGS"), "ADMIN FLUSH BINDINGS")
        .await
        .expect("ADMIN FLUSH BINDINGS must succeed without SuperPriv");

    // --- Part 2: Privileged session (root) — Session Binding DDL E2E ---
    let mut s = session(&store);
    s.set_domain(Some(Arc::clone(&domain)));
    s.set_domain_info_schema(Arc::clone(&is));
    s.set_privilege_manager(Some(Arc::new(UserPrivileges::new(
        "root",
        "%",
        Arc::clone(&priv_handle),
    ))));
    s.vars_mut().user = Some(tidb_parser::auth::UserIdentity {
        username: "root".to_owned(),
        hostname: "%".to_owned(),
        ..Default::default()
    });
    s.vars_mut().current_db = "test".to_owned();

    // Invalid hint fails without mutating session binding handle.
    let bad_hint_sql = "CREATE SESSION BINDING FOR SELECT * FROM t_bind WHERE id = 1 USING SELECT /*+ non_exist_hint() */ * FROM t_bind WHERE id = 1";
    assert!(
        s.execute_stmt(parse_one(bad_hint_sql), bad_hint_sql)
            .await
            .is_err()
    );
    assert!(
        s.vars()
            .state
            .session_binding_handle
            .as_ref()
            .unwrap()
            .get_all_session_bindings()
            .is_empty()
    );

    // Nonexistent table fails during `validate_create_sql_binding_details` (`get_hints_for_sql`) without mutating cache.
    let bad_tbl_sql =
        "CREATE SESSION BINDING FOR SELECT * FROM no_such_tbl USING SELECT * FROM no_such_tbl";
    assert!(
        s.execute_stmt(parse_one(bad_tbl_sql), bad_tbl_sql)
            .await
            .is_err()
    );
    assert!(
        s.vars()
            .state
            .session_binding_handle
            .as_ref()
            .unwrap()
            .get_all_session_bindings()
            .is_empty()
    );

    // Create session binding (shorthand `USING`), verify `SHOW SESSION BINDINGS` + query hit.
    let create_sess = "CREATE SESSION BINDING USING SELECT /*+ MAX_EXECUTION_TIME(2000) */ * FROM t_bind WHERE id = 1";
    s.execute_stmt(parse_one(create_sess), create_sess)
        .await
        .expect("CREATE SESSION BINDING succeeds");
    let sess_bindings = s
        .vars()
        .state
        .session_binding_handle
        .as_ref()
        .unwrap()
        .get_all_session_bindings();
    assert_eq!(sess_bindings.len(), 1);
    let sess_digest = sess_bindings[0].sql_digest.clone();

    let rs = s
        .execute_stmt(
            parse_one("SELECT * FROM t_bind WHERE id = 42"),
            "SELECT * FROM t_bind WHERE id = 42",
        )
        .await
        .expect("bound SELECT succeeds")
        .unwrap();
    let _ = rs.close(&mut s).await;
    assert!(
        s.vars().found_in_binding,
        "SELECT matching session binding must set found_in_binding"
    );

    // Drop session binding by `@user_var` digest, then dropping again succeeds with no error.
    s.vars_mut()
        .set_string_user_var("sd", sess_digest.as_bytes(), "");
    s.execute_stmt(
        parse_one("DROP SESSION BINDING FOR SQL DIGEST @sd"),
        "DROP SESSION BINDING FOR SQL DIGEST @sd",
    )
    .await
    .expect("DROP SESSION BINDING FOR SQL DIGEST @sd succeeds");
    assert!(
        s.vars()
            .state
            .session_binding_handle
            .as_ref()
            .unwrap()
            .get_all_session_bindings()
            .is_empty()
    );
    s.execute_stmt(
        parse_one("DROP SESSION BINDING FOR SELECT * FROM t_bind WHERE id = 1"),
        "DROP SESSION BINDING FOR SELECT * FROM t_bind WHERE id = 1",
    )
    .await
    .expect("dropping nonexistent session binding succeeds without error");

    // --- Part 3: Global Binding DDL + SET BINDING + ADMIN FLUSH E2E ---
    // Note: `mysql.bind_info.update_time` has `TIMESTAMP(3)` (1ms) resolution and Go's
    // `WHERE update_time < now` requires strictly increasing timestamps across consecutive writes.
    let tick_ms = || tokio::time::sleep(std::time::Duration::from_millis(2));

    let create_glob = "CREATE GLOBAL BINDING FOR SELECT * FROM t_bind WHERE id = 1 USING SELECT /*+ MAX_EXECUTION_TIME(3000) */ * FROM t_bind WHERE id = 1";
    s.execute_stmt(parse_one(create_glob), create_glob)
        .await
        .expect("CREATE GLOBAL BINDING succeeds");
    assert_eq!(domain.bind_info_cache().enabled_count(), 1);
    let glob_digest = domain.bind_info_cache().all_bindings()[0]
        .sql_digest
        .clone();

    // `SET BINDING DISABLED` updates status in storage+cache AND emits Go v8.5.8 always-warn.
    tick_ms().await;
    let set_dis = "SET BINDING DISABLED FOR SELECT * FROM t_bind WHERE id = 1";
    s.execute_stmt(parse_one(set_dis), set_dis)
        .await
        .expect("SET BINDING DISABLED succeeds");
    let warns: Vec<String> = s
        .vars()
        .stmt_ctx()
        .get_warnings()
        .into_iter()
        .map(|w| w.err.to_string())
        .collect();
    assert!(
        warns.iter().any(|w| w
            .contains("There are no bindings can be set the status. Please check the SQL text")),
        "SET BINDING DISABLED must emit Go v8.5.8 go-bug-kept always-warn, got {warns:?}"
    );
    assert_eq!(domain.bind_info_cache().enabled_count(), 0);
    assert_eq!(
        domain.bind_info_cache().all_bindings()[0].status,
        "disabled"
    );

    // `SET BINDING ENABLED FOR SQL DIGEST` re-enables it AND emits the same always-warn.
    tick_ms().await;
    let set_en = format!("SET BINDING ENABLED FOR SQL DIGEST '{glob_digest}'");
    s.execute_stmt(parse_one(&set_en), &set_en)
        .await
        .expect("SET BINDING ENABLED FOR SQL DIGEST succeeds");
    assert_eq!(domain.bind_info_cache().enabled_count(), 1);
    let warns2: Vec<String> = s
        .vars()
        .stmt_ctx()
        .get_warnings()
        .into_iter()
        .map(|w| w.err.to_string())
        .collect();
    assert!(
        warns2.iter().any(|w| w
            .contains("There are no bindings can be set the status. Please check the SQL text")),
        "SET BINDING ENABLED FOR SQL DIGEST must emit always-warn, got {warns2:?}"
    );

    // `ADMIN FLUSH BINDINGS` drains `InvalidBindingCache` and soft-deletes the queued binding.
    tick_ms().await;
    let active_entry = Arc::clone(&domain.bind_info_cache().all_bindings()[0]);
    domain.add_invalid_global_binding(active_entry);
    s.execute_stmt(parse_one("ADMIN FLUSH BINDINGS"), "ADMIN FLUSH BINDINGS")
        .await
        .expect("ADMIN FLUSH BINDINGS succeeds");
    assert_eq!(
        domain.bind_info_cache().enabled_count(),
        0,
        "ADMIN FLUSH BINDINGS must drop queued invalid global binding and refresh cache"
    );

    // Re-create global binding, verify `DROP GLOBAL BINDING` reports affected_rows = 1 then 0.
    tick_ms().await;
    s.execute_stmt(parse_one(create_glob), create_glob)
        .await
        .expect("re-create global binding succeeds");
    assert_eq!(domain.bind_info_cache().enabled_count(), 1);

    tick_ms().await;
    let drop_glob = "DROP GLOBAL BINDING FOR SELECT * FROM t_bind WHERE id = 1";
    s.execute_stmt(parse_one(drop_glob), drop_glob)
        .await
        .expect("DROP GLOBAL BINDING succeeds");
    assert_eq!(s.vars().stmt_ctx().affected_rows(), 1);
    assert_eq!(domain.bind_info_cache().enabled_count(), 0);

    s.execute_stmt(parse_one(drop_glob), drop_glob)
        .await
        .expect("dropping nonexistent global binding succeeds with 0 affected rows");
    assert_eq!(s.vars().stmt_ctx().affected_rows(), 0);

    // `ADMIN EVOLVE BINDINGS` returns Go's exact not-GA error.
    let err = s
        .execute_stmt(parse_one("ADMIN EVOLVE BINDINGS"), "ADMIN EVOLVE BINDINGS")
        .await
        .err()
        .expect("ADMIN EVOLVE BINDINGS must error when CheckTableBeforeDrop is false");
    assert_eq!(
        err.to_string(),
        "Cannot enable baseline evolution feature, it is not generally available now"
    );

    domain.close().await;
}

/// D13.2 Slice 6 E2E:
/// - `ADMIN CAPTURE BINDINGS` (no `SuperPriv` required) captures a frequent SELECT recorded in
///   `StmtSummaryByDigestMap` into `mysql.bind_info` with `source = "capture"`, while honoring
///   `mysql.capture_plan_baselines_blacklist`.
/// - `CREATE GLOBAL BINDING FROM HISTORY USING PLAN DIGEST '<digest>'` runs the internal
///   `information_schema.cluster_statements_summary UNION DISTINCT cluster_statements_summary_history`
///   query end-to-end, validates hints, and persists the binding with `source = "history"` and
///   `plan_digest` populated; unknown digests return Go's `"can't find any plans for '...'"`.
#[tokio::test]
async fn d132_s6_admin_capture_bindings_and_create_from_history_e2e() {
    use std::sync::atomic::{AtomicI64, Ordering};
    use tidb_domain::bind_info_write::{
        BindInfoStore, BindInfoTxnError, BindInfoWriteSchema, BindInfoWriteTxn,
        encode_bind_info_record, encode_sql_index_kv, encode_time_index_kv,
        utc_timestamp3_from_system_time,
    };
    use tidb_domain::{BUILTIN_PSEUDO_SQL_FOR_BIND_LOCK, BindInfoRow};
    use tidb_model::{ColumnInfo, DBInfo, IndexColumn, IndexInfo, StatePublic, TableInfo};
    use tidb_parser::model::CIStr;
    use tidb_privilege::{Handle as PrivHandle, MySQLPrivilege, UserPrivileges, UserRecord};
    use tidb_types::field_type::new_field_type;

    struct MockS6BindStore {
        kv: Arc<MockStore>,
        next_row_id: AtomicI64,
    }
    struct MockS6BindTxn {
        kv: Arc<MockStore>,
        staged_puts: Vec<(Vec<u8>, Vec<u8>)>,
        staged_deletes: Vec<Vec<u8>>,
    }

    #[async_trait::async_trait]
    impl BindInfoWriteTxn for MockS6BindTxn {
        async fn lock_keys(&mut self, _keys: Vec<Vec<u8>>) -> Result<(), BindInfoTxnError> {
            Ok(())
        }
        async fn refresh_current_read_ts(&mut self) -> Result<(), BindInfoTxnError> {
            Ok(())
        }
        async fn current_read_scan(
            &mut self,
            start: Vec<u8>,
            end: Vec<u8>,
        ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, BindInfoTxnError> {
            let mut rows: Vec<(Vec<u8>, Vec<u8>)> = self
                .kv
                .rows
                .lock()
                .iter()
                .filter(|(k, _)| k.as_slice() >= start.as_slice() && k.as_slice() < end.as_slice())
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect();
            rows.sort_by(|a, b| a.0.cmp(&b.0));
            Ok(rows)
        }
        async fn current_read_get(
            &mut self,
            key: Vec<u8>,
        ) -> Result<Option<Vec<u8>>, BindInfoTxnError> {
            Ok(self.kv.rows.lock().get(&key).cloned())
        }
        async fn put(&mut self, key: Vec<u8>, val: Vec<u8>) -> Result<(), BindInfoTxnError> {
            self.staged_puts.push((key, val));
            Ok(())
        }
        async fn insert(&mut self, key: Vec<u8>, val: Vec<u8>) -> Result<(), BindInfoTxnError> {
            self.staged_puts.push((key, val));
            Ok(())
        }
        async fn delete(&mut self, key: Vec<u8>) -> Result<(), BindInfoTxnError> {
            self.staged_deletes.push(key);
            Ok(())
        }
        async fn verify_table_info_unchanged(
            &mut self,
            _db_id: i64,
            _table_id: i64,
            _expected_json: &[u8],
        ) -> Result<(), BindInfoTxnError> {
            Ok(())
        }
        async fn commit(self: Box<Self>) -> Result<(), BindInfoTxnError> {
            let mut map = self.kv.rows.lock();
            for k in self.staged_deletes {
                map.remove(&k);
            }
            for (k, v) in self.staged_puts {
                map.insert(k, v);
            }
            Ok(())
        }
        async fn rollback(self: Box<Self>) {}
    }

    #[async_trait::async_trait]
    impl BindInfoStore for MockS6BindStore {
        async fn load_table_info_raw(
            &self,
            _db_id: i64,
            _table_id: i64,
        ) -> Result<Option<Vec<u8>>, tidb_base::Error> {
            Ok(None)
        }
        async fn begin_pessimistic(&self) -> Result<Box<dyn BindInfoWriteTxn>, BindInfoTxnError> {
            Ok(Box::new(MockS6BindTxn {
                kv: Arc::clone(&self.kv),
                staged_puts: Vec::new(),
                staged_deletes: Vec::new(),
            }))
        }
        async fn alloc_row_ids(
            &self,
            _db_id: i64,
            _table_id: i64,
            count: u64,
            _auto_id_cache: i64,
            _table_version: u16,
        ) -> Result<(i64, i64), tidb_base::Error> {
            let base = self.next_row_id.fetch_add(count as i64, Ordering::SeqCst);
            Ok((base, base + count as i64))
        }
    }

    let store = MockStore::new(10);
    let domain = Arc::new(tidb_domain::new_domain_with_lease(
        Arc::clone(&store) as Arc<dyn tidb_kv::kv::Storage>,
        std::time::Duration::from_secs(45),
    ));

    let col = |id: i64, name: &str, offset: isize, tp: u8| {
        Arc::new(ColumnInfo {
            id,
            name: CIStr::new(name),
            offset,
            field_type: new_field_type(tp),
            state: StatePublic,
            ..Default::default()
        })
    };
    let bind_tbl = Arc::new(TableInfo {
        id: 108,
        name: CIStr::new("bind_info"),
        columns: Some(vec![
            col(1, "original_sql", 0, tidb_base::mysql::TypeLongBlob),
            col(2, "bind_sql", 1, tidb_base::mysql::TypeLongBlob),
            col(3, "default_db", 2, tidb_base::mysql::TypeLongBlob),
            col(4, "status", 3, tidb_base::mysql::TypeVarchar),
            col(5, "create_time", 4, tidb_base::mysql::TypeTimestamp),
            col(6, "update_time", 5, tidb_base::mysql::TypeTimestamp),
            col(7, "charset", 6, tidb_base::mysql::TypeVarchar),
            col(8, "collation", 7, tidb_base::mysql::TypeVarchar),
            col(9, "source", 8, tidb_base::mysql::TypeVarchar),
            col(10, "sql_digest", 9, tidb_base::mysql::TypeVarchar),
            col(11, "plan_digest", 10, tidb_base::mysql::TypeVarchar),
        ]),
        indices: Some(vec![
            Arc::new(IndexInfo {
                id: 1,
                name: CIStr::new("sql_index"),
                table: CIStr::new("bind_info"),
                columns: Some(vec![
                    IndexColumn {
                        name: CIStr::new("original_sql"),
                        offset: 0,
                        length: 700,
                        use_changing_type: false,
                    },
                    IndexColumn {
                        name: CIStr::new("default_db"),
                        offset: 2,
                        length: 68,
                        use_changing_type: false,
                    },
                ]),
                state: StatePublic,
                ..Default::default()
            }),
            Arc::new(IndexInfo {
                id: 2,
                name: CIStr::new("time_index"),
                table: CIStr::new("bind_info"),
                columns: Some(vec![IndexColumn {
                    name: CIStr::new("update_time"),
                    offset: 5,
                    length: -1,
                    use_changing_type: false,
                }]),
                state: StatePublic,
                ..Default::default()
            }),
        ]),
        state: StatePublic,
        version: 5,
        max_column_id: 11,
        ..Default::default()
    });
    let bl_tbl = Arc::new(TableInfo {
        id: 109,
        name: CIStr::new("capture_plan_baselines_blacklist"),
        columns: Some(vec![
            col(1, "filter_type", 0, tidb_base::mysql::TypeVarchar),
            col(2, "filter_value", 1, tidb_base::mysql::TypeVarchar),
        ]),
        state: StatePublic,
        ..Default::default()
    });
    let mut mysql_db = DBInfo {
        id: 2,
        name: CIStr::new("mysql"),
        state: StatePublic,
        ..Default::default()
    };
    mysql_db.deprecated.tables = Some(vec![Arc::clone(&bind_tbl), Arc::clone(&bl_tbl)]);

    let make_tbl = |id: i64, name: &str| {
        Arc::new(TableInfo {
            id,
            name: CIStr::new(name),
            columns: Some(vec![col(1, "id", 0, tidb_base::mysql::TypeLonglong)]),
            state: StatePublic,
            ..Default::default()
        })
    };
    let mut test_db = DBInfo {
        id: 3,
        name: CIStr::new("test"),
        state: StatePublic,
        ..Default::default()
    };
    test_db.deprecated.tables = Some(vec![make_tbl(210, "t_cap"), make_tbl(211, "t_hist")]);

    let mut is_builder =
        tidb_infoschema::new_builder(None, None, tidb_infoschema::infoschema_v2::new_data());
    is_builder
        .init_with_db_infos(vec![mysql_db, test_db], Vec::new(), Vec::new(), 1)
        .await
        .unwrap();
    let is: tidb_executor::glue::InfoSchemaRef = Arc::new(is_builder.build(u64::MAX).await);
    domain.info_cache().insert(Arc::clone(&is), 0);

    // Seed builtin lock row for `mysql.bind_info`.
    let schema = BindInfoWriteSchema::resolve(2, Arc::clone(&bind_tbl)).unwrap();
    let lock_ts = utc_timestamp3_from_system_time(std::time::SystemTime::now());
    let lock_row = BindInfoRow {
        original_sql: BUILTIN_PSEUDO_SQL_FOR_BIND_LOCK.to_owned(),
        bind_sql: "builtin_pseudo_sql_for_bind_lock".to_owned(),
        default_db: "mysql".to_owned(),
        status: "builtin".to_owned(),
        create_time: lock_ts,
        update_time: lock_ts,
        charset: String::new(),
        collation: String::new(),
        source: "builtin".to_owned(),
        sql_digest: String::new(),
        plan_digest: String::new(),
    };
    let (rk, rv) = encode_bind_info_record(&schema, &lock_row, 1).unwrap();
    let (sk, sv) = encode_sql_index_kv(&schema, &lock_row, 1).unwrap();
    let (tk, tv) = encode_time_index_kv(&schema, &lock_row, 1).unwrap();
    {
        let mut map = store.rows.lock();
        map.insert(rk, rv);
        map.insert(sk, sv);
        map.insert(tk, tv);
    }

    let bind_store = Arc::new(MockS6BindStore {
        kv: Arc::clone(&store),
        next_row_id: AtomicI64::new(10),
    });
    domain.set_bind_info_store(Some(bind_store));
    domain.reload_bind_info().await.unwrap();

    // Wire `kv.TiDB` coprocessor requests on `MockStore` through the real `CoprocessorDAGHandler`
    // so `information_schema.cluster_statements_summary[_history]` executes end-to-end.
    {
        let cop_store = Arc::clone(&store);
        let cop_domain = Arc::clone(&domain);
        let cop_is = Arc::clone(&is);
        *store.tidb_cop_handler.lock() = Some(Arc::new(move |req: &tidb_kv::kv::Request| {
            let mut cop_sess = session(&cop_store);
            cop_sess.set_domain(Some(Arc::clone(&cop_domain)));
            cop_sess.set_domain_info_schema(Arc::clone(&cop_is));
            cop_sess.core.sctx.instance_addr = Some("127.0.0.1:10080".to_owned());
            futures::executor::block_on(
                tidb_executor::coprocessor::new_coprocessor_dag_handler(&mut cop_sess.core)
                    .handle_request_bytes(req.tp, req.data.clone()),
            )
            .expect("cluster_statements_summary DAG execution")
        }));
    }

    // Statement summary is enabled by default; record 2 executions of `t_cap` + 1 of `t_hist`.
    let parse_one = |sql: &str| {
        tidb_parser::parse(sql, &tidb_parser::ParseOptions::default())
            .unwrap_or_else(|e| panic!("parse `{sql}` failed: {e}"))
            .stmts
            .pop()
            .unwrap()
    };

    let mut priv_snap = MySQLPrivilege::new();
    priv_snap.add_user(UserRecord::new(
        "%",
        "root",
        tidb_base::mysql::SuperPriv | tidb_base::mysql::SelectPriv,
    ));
    priv_snap.add_user(UserRecord::new("%", "unpriv", tidb_base::mysql::SelectPriv));
    let priv_handle = Arc::new(PrivHandle::new(priv_snap));

    let mut s = session(&store);
    s.set_domain(Some(Arc::clone(&domain)));
    s.set_domain_info_schema(Arc::clone(&is));
    s.vars_mut().current_db = "test".to_owned();
    s.vars_mut().user = Some(tidb_parser::auth::UserIdentity {
        username: "root".to_owned(),
        hostname: "%".to_owned(),
        ..Default::default()
    });
    s.set_privilege_manager(Some(Arc::new(UserPrivileges::new(
        "root",
        "%",
        Arc::clone(&priv_handle),
    ))));

    // Execute `t_cap` twice so it exceeds capture frequency threshold 1, and `t_hist` once for FROM HISTORY.
    for sql in [
        "SELECT id FROM t_cap WHERE id = 101",
        "SELECT id FROM t_cap WHERE id = 102",
        "SELECT id FROM t_hist WHERE id = 201",
    ] {
        let rs = s.execute_stmt(parse_one(sql), sql).await.unwrap();
        if let Some(mut rs) = rs {
            let mut chk = rs.new_chunk().unwrap();
            let _ = rs.next(&mut s, &mut chk).await;
            let _ = rs.close(&mut s).await;
        }
    }

    // Grab the real recorded plan_digest of `t_hist` via `information_schema.statements_summary`.
    let hist_plan_digest = {
        let q = "SELECT plan_digest FROM information_schema.statements_summary WHERE digest_text LIKE '%t_hist%'";
        let mut rs = s
            .execute_stmt(parse_one(q), q)
            .await
            .unwrap()
            .expect("statements_summary recordset");
        let mut chk = rs.new_chunk().unwrap();
        let mut found = None;
        loop {
            rs.next(&mut s, &mut chk).await.unwrap();
            if chk.num_rows() == 0 {
                break;
            }
            for r in 0..chk.num_rows() {
                let pd = String::from_utf8_lossy(chk.get_row(r).get_string(0)).into_owned();
                if !pd.is_empty() {
                    found = Some(pd);
                    break;
                }
            }
            if found.is_some() {
                break;
            }
        }
        let _ = rs.close(&mut s).await;
        found.expect("t_hist must be recorded in statements_summary with plan_digest")
    };

    // 1. Non-SUPER user executes `ADMIN CAPTURE BINDINGS` (no SuperPriv required!) -> captures `t_cap`.
    s.vars_mut().user = Some(tidb_parser::auth::UserIdentity {
        username: "unpriv".to_owned(),
        hostname: "%".to_owned(),
        ..Default::default()
    });
    s.set_privilege_manager(Some(Arc::new(UserPrivileges::new(
        "unpriv",
        "%",
        Arc::clone(&priv_handle),
    ))));
    s.execute_stmt(
        parse_one("ADMIN CAPTURE BINDINGS"),
        "ADMIN CAPTURE BINDINGS",
    )
    .await
    .expect("ADMIN CAPTURE BINDINGS must succeed without SuperPriv");
    domain.reload_bind_info().await.unwrap();
    let captured = domain.list_global_bindings();
    assert!(
        captured
            .iter()
            .any(|b| b.source == "capture" && b.original_sql.contains("t_cap")),
        "ADMIN CAPTURE BINDINGS must capture t_cap into mysql.bind_info, got {captured:?}"
    );

    // 2. Switch back to root and run `CREATE GLOBAL BINDING FROM HISTORY USING PLAN DIGEST`.
    s.vars_mut().user = Some(tidb_parser::auth::UserIdentity {
        username: "root".to_owned(),
        hostname: "%".to_owned(),
        ..Default::default()
    });
    s.set_privilege_manager(Some(Arc::new(UserPrivileges::new(
        "root",
        "%",
        Arc::clone(&priv_handle),
    ))));

    tokio::time::sleep(std::time::Duration::from_millis(2)).await;
    let create_hist =
        format!("CREATE GLOBAL BINDING FROM HISTORY USING PLAN DIGEST '{hist_plan_digest}'");
    s.execute_stmt(parse_one(&create_hist), &create_hist)
        .await
        .expect("CREATE GLOBAL BINDING FROM HISTORY must succeed end-to-end");
    domain.reload_bind_info().await.unwrap();
    let all = domain.list_global_bindings();
    let hist_entry = all
        .iter()
        .find(|b| b.source == "history" && b.original_sql.contains("t_hist"))
        .unwrap_or_else(|| panic!("expected history binding for t_hist, got {all:?}"));
    assert_eq!(hist_entry.plan_digest, hist_plan_digest);

    // 3. Unknown plan digest returns Go's exact error message.
    let err = s
        .execute_stmt(
            parse_one("CREATE GLOBAL BINDING FROM HISTORY USING PLAN DIGEST '0000deadbeef'"),
            "CREATE GLOBAL BINDING FROM HISTORY USING PLAN DIGEST '0000deadbeef'",
        )
        .await
        .err()
        .expect("unknown plan digest must fail");
    assert_eq!(err.to_string(), "can't find any plans for '0000deadbeef'");

    domain.close().await;
}

/// Pins the two Go v8.5.8 prepared-plan-cache + SQL-binding quirks documented in
/// `specs/D13.2-sql-binding/spec.md` §3.3 #1 and §3.3 #3:
/// 1. (`go-bug-kept`) `stmt.plan_digest` across bindings: when a prepared statement misses under
///    binding B (updating `stmt.plan_digest = D_B`) and then hits an earlier cached plan under
///    no binding (digest `D_A != D_B`), Go (`pkg/planner/core/plan_cache.go:285,317`) and Rust
///    (`crates/planner/src/core/plan_cache.rs:559-561`) reuse `stmt.plan_digest` (`D_B`) rather
///    than `cached_val.plan_digest` (`D_A`).
/// 2. `PointGet` fast-plan order (`pkg/planner/optimize.go:250-262` / `optimize.rs:462-485`):
///    on cache miss, `try_fast_plan` runs before `match_sql_binding` and caches `PointGetPlan`
///    under key `(..., bind_sql)` without setting `found_in_binding`, whereas a subsequent cache
///    hit sets `found_in_binding = !bind_sql.is_empty()` (`true`).
#[tokio::test]
async fn d132_s7_plan_cache_binding_quirks_go_bug_kept() {
    use tidb_planner::session_binding::{SessionBindingSpec, new_session_binding_handle};
    use tidb_privilege::{Handle as PrivHandle, MySQLPrivilege, UserPrivileges, UserRecord};

    let parse_one = |sql: &str| {
        tidb_parser::parse(sql, &tidb_parser::ParseOptions::default())
            .unwrap()
            .stmts
            .into_iter()
            .next()
            .unwrap()
    };

    // Schema `test.sbtest1(id BIGINT PK, c CHAR)` + `test.t2(a INT, b INT)` via `join_info_schema()`.
    let store = MockStore::new(10);
    put_row(&store, 110, 1, 2, "one");
    put_row(&store, 110, 2, 2, "two");
    let cache = new_test_cache();
    let is = join_info_schema();

    let mut priv_snap = MySQLPrivilege::new();
    priv_snap.add_user(UserRecord::new(
        "%",
        "root",
        tidb_base::mysql::SuperPriv | tidb_base::mysql::SelectPriv,
    ));
    let priv_handle = Arc::new(PrivHandle::new(priv_snap));

    let mut s = cached_session(&store, Arc::clone(&is), &cache);
    s.set_domain_info_schema(Arc::clone(&is));
    s.vars_mut().user = Some(tidb_parser::auth::UserIdentity {
        username: "root".to_owned(),
        hostname: "%".to_owned(),
        ..Default::default()
    });
    s.set_privilege_manager(Some(Arc::new(UserPrivileges::new(
        "root",
        "%",
        Arc::clone(&priv_handle),
    ))));
    let sess_handle = Arc::new(new_session_binding_handle());
    s.vars_mut().state.session_binding_handle = Some(Arc::clone(&sess_handle) as _);

    // --- Quirk 1 (§3.3 #1 go-bug-kept): `stmt.plan_digest` stale across bindings on cache hit ---
    // Use a join (`HashJoin` by default vs `MERGE_JOIN` under binding) so both plans are distinct
    // and cached in the instance plan cache.
    let prep = s
        .prepare_stmt("SELECT sbtest1.id FROM sbtest1 JOIN t2 ON sbtest1.id = t2.a WHERE t2.b = ?")
        .await
        .expect("prepare join query");

    async fn run_exec(s: &mut Session, stmt_id: u32, arg: i64) -> (bool, bool, String) {
        let mut rs = s
            .execute_prepared_stmt(stmt_id, vec![tidb_types::datum::new_int_datum(arg)])
            .await
            .expect("execute succeeds")
            .expect("result set");
        let mut chk = rs.new_chunk().unwrap();
        let _ = rs.next(s, &mut chk).await;
        let _ = rs.close(s).await;
        let (_, digest) = s.vars().stmt_ctx().get_plan_digest();
        (
            s.vars().found_in_plan_cache,
            s.vars().found_in_binding,
            digest.map(|d| d.string().to_owned()).unwrap_or_default(),
        )
    }

    // Execute #1 (no binding -> miss, caches HashJoin with digest `d_none`, sets `stmt.plan_digest = d_none`).
    let (hit1, bound1, d_none) = run_exec(&mut s, prep.stmt_id, 10).await;
    assert!(!hit1 && !bound1);
    assert!(!d_none.is_empty(), "miss #1 must record plan_digest");

    // Add a session binding forcing `MERGE_JOIN(sbtest1, t2)` -> produces a different plan digest `d_bound`.
    let bind_mj = "SELECT /*+ MERGE_JOIN(sbtest1, t2) */ sbtest1.id FROM `test`.`sbtest1` JOIN `test`.`t2` ON `sbtest1`.`id` = `t2`.`a` WHERE `t2`.`b` = ?";
    let (orig_norm, orig_digest) = tidb_parser::normalize_stmt_for_binding(
        &parse_one("SELECT sbtest1.id FROM sbtest1 JOIN t2 ON sbtest1.id = t2.a WHERE t2.b = 1"),
        "test",
        false,
    )
    .unwrap();
    sess_handle
        .create_session_binding(
            vec![SessionBindingSpec {
                original_sql: orig_norm,
                bind_sql: bind_mj.to_owned(),
                default_db: "test".to_owned(),
                status: "enabled".to_owned(),
                charset: "utf8mb4".to_owned(),
                collation: "utf8mb4_bin".to_owned(),
                source: "manual".to_owned(),
                sql_digest: orig_digest.clone(),
                plan_digest: String::new(),
            }],
            &tidb_base::gostd::time::utc(),
        )
        .unwrap();

    // Execute #2 (with binding -> miss under new cache key, sets `stmt.plan_digest = d_bound`).
    let (hit2, bound2, d_bound) = run_exec(&mut s, prep.stmt_id, 20).await;
    assert!(!hit2, "new bind_sql must miss plan cache");
    assert!(bound2, "binding must be applied on miss #2");
    assert!(!d_bound.is_empty());
    assert_ne!(
        d_none, d_bound,
        "MERGE_JOIN binding must change plan digest from {d_none}"
    );

    // Drop session binding -> Execute #3 HITS the original no-binding cached plan in instance plan cache,
    // and reproduces Go v8.5.8 `go-bug-kept`: `stmt_ctx` receives stale `stmt.plan_digest` (`d_bound`),
    // NOT `cached_val.plan_digest` (`d_none`).
    sess_handle.drop_session_binding(&[orig_digest]).unwrap();
    let (hit3, bound3, d_hit3) = run_exec(&mut s, prep.stmt_id, 10).await;
    assert!(
        hit3,
        "dropping binding must hit earlier no-binding cached plan"
    );
    assert!(!bound3);
    assert_eq!(
        d_hit3, d_bound,
        "Go v8.5.8 go-bug-kept: cache hit reuses stale stmt.plan_digest ({d_bound}) instead of cached_val.plan_digest ({d_none})"
    );

    // --- Quirk 2 (§3.3 #3): `PointGet` fast-plan runs before `match_sql_binding` on miss ---
    let prep_pg = s
        .prepare_stmt("SELECT c FROM sbtest1 WHERE id = ?")
        .await
        .expect("prepare point-get query");
    let (pg_orig, pg_digest) = tidb_parser::normalize_stmt_for_binding(
        &parse_one("SELECT c FROM sbtest1 WHERE id = 1"),
        "test",
        false,
    )
    .unwrap();
    sess_handle
        .create_session_binding(
            vec![SessionBindingSpec {
                original_sql: pg_orig,
                bind_sql:
                    "SELECT /*+ MAX_EXECUTION_TIME(1000) */ c FROM `test`.`sbtest1` WHERE `id` = ?"
                        .to_owned(),
                default_db: "test".to_owned(),
                status: "enabled".to_owned(),
                charset: "utf8mb4".to_owned(),
                collation: "utf8mb4_bin".to_owned(),
                source: "manual".to_owned(),
                sql_digest: pg_digest,
                plan_digest: String::new(),
            }],
            &tidb_base::gostd::time::utc(),
        )
        .unwrap();

    // Miss: `try_fast_plan` returns `PointGetPlan` before `match_sql_binding` -> `found_in_binding == false`,
    // while `generate_new_plan` still caches it under the key containing `bind_sql`.
    let (pg_hit1, pg_bound1, _) = run_exec(&mut s, prep_pg.stmt_id, 1).await;
    assert!(!pg_hit1, "first PointGet execute must miss plan cache");
    assert!(
        !pg_bound1,
        "Go v8.5.8 quirk: PointGet fast-plan miss does not set found_in_binding"
    );

    // Hit: `get_plan_from_plan_cache_with_privs` hits `(..., bind_sql)` and sets `found_in_binding = true`.
    let (pg_hit2, pg_bound2, _) = run_exec(&mut s, prep_pg.stmt_id, 2).await;
    assert!(pg_hit2, "second PointGet execute must hit plan cache");
    assert!(
        pg_bound2,
        "Go v8.5.8 quirk: PointGet plan-cache hit sets found_in_binding = !bind_sql.is_empty()"
    );
}

#[tokio::test]
async fn show_global_bindings_visible_checker_fails_closed_on_metadata_errors() {
    use tidb_base::mysql;
    use tidb_domain::BindInfoRow;
    use tidb_domain::bind_info_write::utc_timestamp3_from_system_time;
    use tidb_infoschema::autoid::Requirement;
    use tidb_infoschema::infoschema_v2::{IncompatibleTableEntry, TableItem, new_data};
    use tidb_model::{ColumnInfo, DBInfo, IndexColumn, IndexInfo, StatePublic, TableInfo};
    use tidb_parser::model::CIStr;
    use tidb_privilege::{Handle as PrivHandle, MySQLPrivilege, UserPrivileges, UserRecord};
    use tidb_types::field_type::new_field_type;

    /// Snapshot wrapper that delegates reads to `MockStore` or injects a transient TiKV read error.
    struct MetaSnapshot {
        inner: Arc<dyn Snapshot>,
        fail_err: Option<String>,
    }

    impl Getter for MetaSnapshot {
        fn get<'a>(
            &'a self,
            ctx: &'a Context,
            k: &'a Key,
            opts: &'a [GetOption],
        ) -> KvFuture<'a, ValueEntry> {
            if let Some(msg) = self.fail_err.clone() {
                return Box::pin(async move { Err(tidb_base::errors::new(msg)) });
            }
            self.inner.get(ctx, k, opts)
        }
    }

    impl BatchGetter for MetaSnapshot {
        fn batch_get<'a>(
            &'a self,
            ctx: &'a Context,
            keys: &'a [Key],
            opts: &'a [BatchGetOption],
        ) -> KvFuture<'a, HashMap<Vec<u8>, ValueEntry>> {
            if let Some(msg) = self.fail_err.clone() {
                return Box::pin(async move { Err(tidb_base::errors::new(msg)) });
            }
            self.inner.batch_get(ctx, keys, opts)
        }
    }

    impl Retriever for MetaSnapshot {
        fn iter<'a: 'f, 'f>(
            &'a self,
            k: &'f Key,
            upper: &'f Key,
        ) -> KvFuture<'f, Box<dyn KvIterator + 'a>> {
            if let Some(msg) = self.fail_err.clone() {
                return Box::pin(async move { Err(tidb_base::errors::new(msg)) });
            }
            self.inner.iter(k, upper)
        }
        fn iter_reverse<'a: 'f, 'f>(
            &'a self,
            k: &'f Key,
            lower: &'f Key,
        ) -> KvFuture<'f, Box<dyn KvIterator + 'a>> {
            if let Some(msg) = self.fail_err.clone() {
                return Box::pin(async move { Err(tidb_base::errors::new(msg)) });
            }
            self.inner.iter_reverse(k, lower)
        }
    }

    impl Snapshot for MetaSnapshot {
        fn set_option(&self, opt: isize, val: OptionValue) {
            self.inner.set_option(opt, val);
        }
    }

    struct MetaReqStore {
        base: Arc<MockStore>,
        fail_err: Mutex<Option<String>>,
    }

    impl Oracle for MetaReqStore {
        fn get_timestamp_async(&self, scope: &str) -> TsFuture {
            self.base.get_timestamp_async(scope)
        }
        fn get_low_resolution_timestamp_async(&self, scope: &str) -> TsFuture {
            self.base.get_low_resolution_timestamp_async(scope)
        }
    }

    impl Storage for MetaReqStore {
        fn begin<'a>(&'a self, opts: &'a [TxnOption]) -> KvFuture<'a, Box<dyn Transaction>> {
            self.base.begin(opts)
        }
        fn get_snapshot(&self, ver: Version) -> Arc<dyn Snapshot> {
            Arc::new(MetaSnapshot {
                inner: self.base.get_snapshot(ver),
                fail_err: self.fail_err.lock().clone(),
            })
        }
        fn get_client(&self) -> Arc<dyn Client> {
            self.base.get_client()
        }
        fn close(&self) -> Result<(), Error> {
            self.base.close()
        }
        fn uuid(&self) -> String {
            self.base.uuid()
        }
        fn current_version<'a>(&'a self, scope: &'a str) -> KvFuture<'a, Version> {
            self.base.current_version(scope)
        }
        fn name(&self) -> String {
            self.base.name()
        }
        fn describe(&self) -> String {
            self.base.describe()
        }
        fn get_min_safe_ts(&self, scope: &str) -> u64 {
            self.base.get_min_safe_ts(scope)
        }
    }

    struct MetaReq(Arc<MetaReqStore>);
    impl Requirement for MetaReq {
        fn store(&self) -> Arc<dyn Storage> {
            Arc::clone(&self.0) as Arc<dyn Storage>
        }
    }

    let make_col = |id: i64, offset: isize, name: &str, tp: u8| -> Arc<ColumnInfo> {
        Arc::new(ColumnInfo {
            id,
            name: CIStr::new(name),
            offset,
            field_type: new_field_type(tp),
            state: StatePublic,
            ..Default::default()
        })
    };

    // Build `mysql.bind_info` schema for seeding real global bindings.
    let bind_cols = vec![
        make_col(1, 0, "original_sql", mysql::TypeBlob),
        make_col(2, 1, "bind_sql", mysql::TypeBlob),
        make_col(3, 2, "default_db", mysql::TypeBlob),
        make_col(4, 3, "status", mysql::TypeBlob),
        make_col(5, 4, "create_time", mysql::TypeTimestamp),
        make_col(6, 5, "update_time", mysql::TypeTimestamp),
        make_col(7, 6, "charset", mysql::TypeBlob),
        make_col(8, 7, "collation", mysql::TypeBlob),
        make_col(9, 8, "source", mysql::TypeVarchar),
        make_col(10, 9, "sql_digest", mysql::TypeVarchar),
        make_col(11, 10, "plan_digest", mysql::TypeVarchar),
    ];
    let sql_index = Arc::new(IndexInfo {
        id: 1,
        name: CIStr::new("sql_index"),
        table: CIStr::new("bind_info"),
        columns: Some(vec![
            IndexColumn {
                name: CIStr::new("original_sql"),
                offset: 0,
                length: 700,
                use_changing_type: false,
            },
            IndexColumn {
                name: CIStr::new("default_db"),
                offset: 2,
                length: 68,
                use_changing_type: false,
            },
        ]),
        state: StatePublic,
        ..Default::default()
    });
    let time_index = Arc::new(IndexInfo {
        id: 2,
        name: CIStr::new("time_index"),
        table: CIStr::new("bind_info"),
        columns: Some(vec![IndexColumn {
            name: CIStr::new("update_time"),
            offset: 5,
            length: -1,
            use_changing_type: false,
        }]),
        state: StatePublic,
        ..Default::default()
    });
    let bind_tbl = Arc::new(TableInfo {
        id: 201,
        dbid: 1,
        name: CIStr::new("bind_info"),
        columns: Some(bind_cols),
        indices: Some(vec![sql_index, time_index]),
        state: StatePublic,
        version: 5,
        max_column_id: 11,
        ..Default::default()
    });
    let mut mysql_db = DBInfo {
        id: 1,
        name: CIStr::new("mysql"),
        state: StatePublic,
        ..Default::default()
    };
    mysql_db.deprecated.tables = Some(vec![Arc::clone(&bind_tbl)]);

    // Compatible resident table `secret_db.secret_ok`.
    let secret_ok = Arc::new(TableInfo {
        id: 301,
        dbid: 2,
        name: CIStr::new("secret_ok"),
        columns: Some(vec![make_col(1, 0, "id", mysql::TypeLong)]),
        state: StatePublic,
        version: 5,
        ..Default::default()
    });
    let mut secret_db = DBInfo {
        id: 2,
        name: CIStr::new("secret_db"),
        state: StatePublic,
        ..Default::default()
    };
    secret_db.deprecated.tables = Some(vec![Arc::clone(&secret_ok)]);

    // Set up KV stores: `store` holds `mysql.bind_info` rows, `meta_store` backs InfoSchemaV2 cold loads.
    let store = MockStore::new(10);
    let meta_kv = MockStore::new(10);
    let meta_store = Arc::new(MetaReqStore {
        base: Arc::clone(&meta_kv),
        fail_err: Mutex::new(None),
    });

    // Encode raw TiDB meta hash entries into `meta_kv` for the two cold tables:
    // 1. `secret_db.secret_unknown_field` (id 303): version=5 with an unknown non-zero JSON field.
    // 2. `secret_db.secret_transient` (id 304): valid version=5 table whose read will hit injected TiKV error.
    {
        let st = tidb_infoschema::structure::new_structure(
            meta_kv.get_snapshot(Version { ver: u64::MAX }),
            b"m",
        );
        let unknown_field_tbl = TableInfo {
            id: 303,
            dbid: 2,
            name: CIStr::new("secret_unknown_field"),
            columns: Some(vec![make_col(1, 0, "id", mysql::TypeLong)]),
            state: StatePublic,
            version: 5,
            ..Default::default()
        };
        let mut unknown_json = unknown_field_tbl.marshal_json().unwrap();
        assert!(unknown_json.ends_with('}'));
        unknown_json.pop();
        unknown_json.push_str(r#","future_visibility_flag":1}"#);

        let transient_tbl = TableInfo {
            id: 304,
            dbid: 2,
            name: CIStr::new("secret_transient"),
            columns: Some(vec![make_col(1, 0, "id", mysql::TypeLong)]),
            state: StatePublic,
            version: 5,
            ..Default::default()
        };
        let transient_json = transient_tbl.marshal_json().unwrap();

        let mut map = meta_kv.rows.lock();
        map.insert(
            st.encode_hash_data_key(b"DBs", &tidb_infoschema::meta::db_key_of(2)),
            secret_db.marshal_json().unwrap().into_bytes(),
        );
        map.insert(
            st.encode_hash_data_key(
                &tidb_infoschema::meta::db_key_of(2),
                &tidb_infoschema::meta::table_key_of(303),
            ),
            unknown_json.into_bytes(),
        );
        map.insert(
            st.encode_hash_data_key(
                &tidb_infoschema::meta::db_key_of(2),
                &tidb_infoschema::meta::table_key_of(304),
            ),
            transient_json.into_bytes(),
        );
    }

    // Build InfoSchemaV2 with `MetaReq` backing cold-table loads.
    let data = new_data();
    let mut is_builder = tidb_infoschema::new_builder(
        Some(Arc::new(MetaReq(Arc::clone(&meta_store)))),
        None,
        Arc::clone(&data),
    );
    is_builder
        .init_with_db_infos(vec![mysql_db, secret_db], Vec::new(), Vec::new(), 1)
        .await
        .unwrap();

    // Case 1a: full-load isolated incompatible table `secret_db.secret_v6` (version 6, not in `by_name`).
    let _ = data.record_incompatible_table(IncompatibleTableEntry {
        db_name: "secret_db".to_owned(),
        table_name: "secret_v6".to_owned(),
        table_id: 302,
        version: 6,
        error: "unsupported table version 6".to_owned(),
    });
    // Case 1b: cold table `secret_db.secret_unknown_field` in `by_name`, not cached in SIEVE.
    data.add_name_only(TableItem {
        db_name: CIStr::new("secret_db"),
        db_id: 2,
        table_name: CIStr::new("secret_unknown_field"),
        table_id: 303,
        schema_version: 1,
        tomb: false,
    });
    // Case 2: cold compatible table `secret_db.secret_transient` in `by_name`, not cached in SIEVE.
    data.add_name_only(TableItem {
        db_name: CIStr::new("secret_db"),
        db_id: 2,
        table_name: CIStr::new("secret_transient"),
        table_id: 304,
        schema_version: 1,
        tomb: false,
    });

    let is: tidb_executor::glue::InfoSchemaRef = Arc::new(is_builder.build(u64::MAX).await);

    let domain = Arc::new(tidb_domain::new_domain(
        Arc::clone(&store) as Arc<dyn tidb_kv::kv::Storage>
    ));
    domain.info_cache().insert(Arc::clone(&is), 0);

    let seed_single_binding = |tbl: &str| {
        let ts = utc_timestamp3_from_system_time(std::time::SystemTime::now());
        let row = BindInfoRow {
            original_sql: format!("select * from `secret_db` . `{tbl}` where `id` = ?"),
            bind_sql: format!(
                "SELECT /*+ USE_INDEX({tbl}, idx_secret) */ * FROM `secret_db`.`{tbl}` WHERE `id` = 1"
            ),
            default_db: "secret_db".to_owned(),
            status: "enabled".to_owned(),
            create_time: ts,
            update_time: ts,
            charset: "utf8mb4".to_owned(),
            collation: "utf8mb4_bin".to_owned(),
            source: "manual".to_owned(),
            sql_digest: format!("digest_{tbl}"),
            plan_digest: String::new(),
        };
        // Seed BindInfoCache directly (simulating a binding already cached before DROP TABLE or
        // metadata upgrade) so this test exercises VisibleChecker independently of #1329 load
        // validation.
        domain
            .bind_info_cache()
            .store_full(tidb_domain::BindInfoSnapshot::from_rows(vec![row]));
    };

    // Privileges: `low_priv` has NO privileges on `secret_db`; `root` has `SelectPriv`.
    let mut priv_snap = MySQLPrivilege::new();
    priv_snap.add_user(UserRecord::new("%", "low_priv", mysql::PrivilegeType(0)));
    priv_snap.add_user(UserRecord::new("%", "root", mysql::SelectPriv));
    let priv_handle = Arc::new(PrivHandle::new(priv_snap));

    let make_user_session = |user: &str| {
        let mut s = session(&store);
        s.set_domain(Some(Arc::clone(&domain)));
        s.set_domain_info_schema(Arc::clone(&is));
        s.set_privilege_manager(Some(Arc::new(UserPrivileges::new(
            user,
            "%",
            Arc::clone(&priv_handle),
        ))));
        s.vars_mut().user = Some(tidb_parser::auth::UserIdentity {
            username: user.to_owned(),
            hostname: "%".to_owned(),
            ..Default::default()
        });
        s
    };

    let run_show_global_bindings = |user: &str| {
        let mut s = make_user_session(user);
        async move {
            let stmt = parse("SHOW GLOBAL BINDINGS");
            let mut rs = s
                .execute_stmt(stmt, "SHOW GLOBAL BINDINGS")
                .await?
                .expect("SHOW GLOBAL BINDINGS must return a result set");
            let mut chk = rs.new_chunk()?;
            let mut rows = Vec::new();
            loop {
                rs.next(&mut s, &mut chk).await?;
                if chk.num_rows() == 0 {
                    break;
                }
                for r in 0..chk.num_rows() {
                    rows.push(String::from_utf8_lossy(chk.get_row(r).get_string(1)).into_owned());
                }
            }
            let _ = rs.close(&mut s).await;
            Ok::<Vec<String>, Error>(rows)
        }
    };

    // Control 1: compatible table `secret_ok` — hidden from `low_priv`, visible to `root`.
    seed_single_binding("secret_ok");
    let rows_low = run_show_global_bindings("low_priv").await.unwrap();
    assert!(
        rows_low.is_empty(),
        "control: low_priv must not see binding for compatible secret_ok, got {rows_low:?}"
    );
    let rows_root = run_show_global_bindings("root").await.unwrap();
    assert_eq!(
        rows_root.len(),
        1,
        "control: root must see secret_ok binding"
    );

    // Control 2: genuinely dropped/nonexistent table — VisibleChecker allows absent tables.
    seed_single_binding("dropped_tbl");
    let rows_dropped = run_show_global_bindings("low_priv").await.unwrap();
    assert_eq!(
        rows_dropped.len(),
        1,
        "control: binding referencing non-existent table stays visible"
    );

    // Trigger 1a: full-load isolated incompatible table (`version = 6`): falls through to
    // SelectPriv check -> `low_priv` gets 0 rows (no error leaking table name), `root` gets 1 row.
    seed_single_binding("secret_v6");
    let rows_v6_low = run_show_global_bindings("low_priv").await.unwrap();
    assert!(
        rows_v6_low.is_empty(),
        "low_priv must NOT see binding for incompatible version-6 table, got {rows_v6_low:?}"
    );
    let rows_v6_root = run_show_global_bindings("root").await.unwrap();
    assert_eq!(
        rows_v6_root.len(),
        1,
        "root must still see secret_v6 binding"
    );

    // Trigger 1b: cold table with `version = 5` + unknown non-zero JSON field: falls through to
    // SelectPriv check -> `low_priv` gets 0 rows (no error leaking table name), `root` gets 1 row.
    seed_single_binding("secret_unknown_field");
    let rows_unknown_low = run_show_global_bindings("low_priv").await.unwrap();
    assert!(
        rows_unknown_low.is_empty(),
        "low_priv must NOT see binding for cold table with unknown JSON field, got {rows_unknown_low:?}"
    );
    let rows_unknown_root = run_show_global_bindings("root").await.unwrap();
    assert_eq!(
        rows_unknown_root.len(),
        1,
        "root must still see secret_unknown_field binding"
    );

    // Trigger 2: transient storage read error on cold compatible table: falls through to
    // SelectPriv check -> `low_priv` gets 0 rows, `root` still sees its binding.
    seed_single_binding("secret_transient");
    *meta_store.fail_err.lock() = Some("injected tikv transient rpc timeout".to_owned());
    let rows_transient_low = run_show_global_bindings("low_priv").await.unwrap();
    assert!(
        rows_transient_low.is_empty(),
        "low_priv must NOT see binding on transient storage error, got {rows_transient_low:?}"
    );
    let rows_transient_root = run_show_global_bindings("root").await.unwrap();
    assert_eq!(
        rows_transient_root.len(),
        1,
        "root must still see secret_transient binding on transient storage error"
    );
    *meta_store.fail_err.lock() = None;

    // Once transient error clears, normal SelectPriv check continues to hold.
    let rows_recovered_low = run_show_global_bindings("low_priv").await.unwrap();
    assert!(
        rows_recovered_low.is_empty(),
        "after transient error clears, low_priv must not see secret_transient binding"
    );
    let rows_recovered_root = run_show_global_bindings("root").await.unwrap();
    assert_eq!(rows_recovered_root.len(), 1);
}

#[tokio::test]
async fn d1329_planner_load_validation_dropped_table_subquery_and_1000_bindings_timing() {
    use tidb_base::mysql;
    use tidb_domain::BindInfoRow;
    use tidb_domain::bind_info_write::{
        BindInfoWriteSchema, encode_bind_info_record, encode_sql_index_kv, encode_time_index_kv,
    };
    use tidb_infoschema::infoschema_v2::new_data;
    use tidb_model::{ColumnInfo, DBInfo, IndexColumn, IndexInfo, StatePublic, TableInfo};
    use tidb_parser::model::CIStr;
    use tidb_types::field_type::new_field_type;
    use tidb_types::time::{Time, from_date_checked, new_time};

    tidb_planner::bindinfo::register_binding_hint_preparer();
    assert!(
        tidb_domain::is_binding_hint_preparer_registered(),
        "planner binding validator hook must be registered before first reload"
    );

    let make_ts = |sec: isize| -> Time {
        let (ct, _) = from_date_checked(2026, 4, 1, 10, 0, sec, 0);
        new_time(ct, mysql::TypeTimestamp, 3)
    };
    let make_col = |id: i64, offset: isize, name: &str, tp: u8| -> Arc<ColumnInfo> {
        Arc::new(ColumnInfo {
            id,
            name: CIStr::new(name),
            offset,
            field_type: new_field_type(tp),
            state: StatePublic,
            ..Default::default()
        })
    };
    let make_table = |id: i64, dbid: i64, name: &str| -> Arc<TableInfo> {
        let mut id_col = (*make_col(1, 0, "id", mysql::TypeLonglong)).clone();
        id_col
            .field_type
            .add_flag(mysql::PriKeyFlag | mysql::NotNullFlag);
        let a_col = make_col(2, 1, "a", mysql::TypeLonglong);
        let idx_a = Arc::new(IndexInfo {
            id: 1,
            name: CIStr::new("idx_a"),
            table: CIStr::new(name),
            columns: Some(vec![IndexColumn {
                name: CIStr::new("a"),
                offset: 1,
                length: -1,
                use_changing_type: false,
            }]),
            state: StatePublic,
            ..Default::default()
        });
        Arc::new(TableInfo {
            id,
            dbid,
            name: CIStr::new(name),
            columns: Some(vec![Arc::new(id_col), a_col]),
            indices: Some(vec![idx_a]),
            pk_is_handle: true,
            state: StatePublic,
            version: 5,
            max_column_id: 2,
            ..Default::default()
        })
    };

    let bind_cols = vec![
        make_col(1, 0, "original_sql", mysql::TypeBlob),
        make_col(2, 1, "bind_sql", mysql::TypeBlob),
        make_col(3, 2, "default_db", mysql::TypeBlob),
        make_col(4, 3, "status", mysql::TypeBlob),
        make_col(5, 4, "create_time", mysql::TypeTimestamp),
        make_col(6, 5, "update_time", mysql::TypeTimestamp),
        make_col(7, 6, "charset", mysql::TypeBlob),
        make_col(8, 7, "collation", mysql::TypeBlob),
        make_col(9, 8, "source", mysql::TypeVarchar),
        make_col(10, 9, "sql_digest", mysql::TypeVarchar),
        make_col(11, 10, "plan_digest", mysql::TypeVarchar),
    ];
    let sql_index = Arc::new(IndexInfo {
        id: 1,
        name: CIStr::new("sql_index"),
        table: CIStr::new("bind_info"),
        columns: Some(vec![
            IndexColumn {
                name: CIStr::new("original_sql"),
                offset: 0,
                length: 700,
                use_changing_type: false,
            },
            IndexColumn {
                name: CIStr::new("default_db"),
                offset: 2,
                length: 68,
                use_changing_type: false,
            },
        ]),
        state: StatePublic,
        ..Default::default()
    });
    let time_index = Arc::new(IndexInfo {
        id: 2,
        name: CIStr::new("time_index"),
        table: CIStr::new("bind_info"),
        columns: Some(vec![IndexColumn {
            name: CIStr::new("update_time"),
            offset: 5,
            length: -1,
            use_changing_type: false,
        }]),
        state: StatePublic,
        ..Default::default()
    });
    let bind_tbl = Arc::new(TableInfo {
        id: 42,
        dbid: 1,
        name: CIStr::new("bind_info"),
        columns: Some(bind_cols),
        indices: Some(vec![sql_index, time_index]),
        state: StatePublic,
        version: 5,
        max_column_id: 11,
        ..Default::default()
    });

    let build_is = |tables: Vec<Arc<TableInfo>>, schema_ver: i64| {
        let bind_tbl = Arc::clone(&bind_tbl);
        async move {
            let mut mysql_db = DBInfo {
                id: 1,
                name: CIStr::new("mysql"),
                state: StatePublic,
                ..Default::default()
            };
            mysql_db.deprecated.tables = Some(vec![bind_tbl]);
            let mut app_db = DBInfo {
                id: 2,
                name: CIStr::new("db1"),
                state: StatePublic,
                ..Default::default()
            };
            app_db.deprecated.tables = Some(tables);
            let mut b = tidb_infoschema::new_builder(None, None, new_data());
            b.init_with_db_infos(vec![mysql_db, app_db], vec![], vec![], schema_ver)
                .await
                .unwrap();
            Arc::new(b.build(u64::MAX).await)
        }
    };

    let t_keep = make_table(201, 2, "t_keep");
    let t_drop = make_table(202, 2, "t_drop");
    let t_sub = make_table(203, 2, "t_sub");

    let store = MockStore::new(10);
    let bind_schema = BindInfoWriteSchema::resolve(1, Arc::clone(&bind_tbl)).unwrap();
    let seed_rows = |rows: &[BindInfoRow]| {
        let mut map = store.rows.lock();
        map.clear();
        for (idx, row) in rows.iter().enumerate() {
            let rid = (idx + 1) as i64;
            let (rk, rv) = encode_bind_info_record(&bind_schema, row, rid).unwrap();
            let (sik, siv) = encode_sql_index_kv(&bind_schema, row, rid).unwrap();
            let (tik, tiv) = encode_time_index_kv(&bind_schema, row, rid).unwrap();
            map.insert(rk, rv);
            map.insert(sik, siv);
            map.insert(tik, tiv);
        }
    };
    let make_row = |bind_sql: &str, default_db: &str, sec: isize| -> BindInfoRow {
        let (orig, dig) = tidb_parser::normalize_digest_for_binding(bind_sql);
        let ts = make_ts(sec);
        BindInfoRow {
            original_sql: orig,
            bind_sql: bind_sql.to_owned(),
            default_db: default_db.to_owned(),
            status: "enabled".to_owned(),
            create_time: ts,
            update_time: ts,
            charset: "utf8mb4".to_owned(),
            collation: "utf8mb4_bin".to_owned(),
            source: "manual".to_owned(),
            sql_digest: dig.string().to_owned(),
            plan_digest: String::new(),
        }
    };

    // --- Scenario 1: Fresh startup / initial load with dropped table, bad syntax, bad hint,
    //     valid table, universal binding, parameterized binding, and scalar subquery binding ---
    let is_initial = build_is(vec![Arc::clone(&t_keep), Arc::clone(&t_sub)], 1).await;
    let domain = Arc::new(tidb_domain::new_domain(
        Arc::clone(&store) as Arc<dyn Storage>
    ));
    domain.set_require_binding_validator(true);
    domain.info_cache().insert(Arc::clone(&is_initial), 0);
    // Pin the bind_info time zone to UTC so the assertions do not depend on the host time zone.
    domain
        .sys_var_cache()
        .rebuild(None, &mut || {
            Ok(HashMap::from([("time_zone".to_owned(), "UTC".to_owned())]))
        })
        .unwrap();

    let row_keep = make_row(
        "SELECT /*+ USE_INDEX(t_keep, idx_a) */ * FROM `db1`.`t_keep` WHERE `a` = 1",
        "db1",
        1,
    );
    let row_dropped = make_row(
        "SELECT /*+ USE_INDEX(t_missing, idx_a) */ * FROM `db1`.`t_missing` WHERE `a` = 1",
        "db1",
        2,
    );
    let mut row_bad_syntax = make_row("SELECT `id` FROM `db1`.`t_keep` WHERE `id` = 2", "db1", 3);
    row_bad_syntax.bind_sql = "SELECT FROM ??? BROKEN".to_owned();
    let row_bad_hint = make_row(
        "SELECT /*+ non_exist_hint() */ `a` FROM `db1`.`t_keep` WHERE `id` = 3",
        "db1",
        4,
    );
    let row_universal = make_row(
        "SELECT /*+ USE_INDEX(t_missing, idx_a) */ * FROM `*`.`t_missing` WHERE `a` = 1",
        "*",
        5,
    );
    let row_param = make_row(
        "SELECT /*+ USE_INDEX(t_missing, idx_a) */ * FROM `db1`.`t_missing` WHERE `a` = ?",
        "db1",
        6,
    );
    let row_subquery = make_row(
        "SELECT /*+ USE_INDEX(t_keep, idx_a) */ (SELECT `a` FROM `db1`.`t_sub` LIMIT 1) FROM `db1`.`t_keep` WHERE `a` = 9",
        "db1",
        7,
    );
    // Newest row is an invalid dropped-table binding at sec=8 -> must still advance last_update_time.
    let row_dropped_newest = make_row(
        "SELECT /*+ USE_INDEX(t_missing2, idx_a) */ * FROM `db1`.`t_missing2` WHERE `a` = 1",
        "db1",
        8,
    );

    seed_rows(&[
        row_keep.clone(),
        row_dropped,
        row_bad_syntax,
        row_bad_hint,
        row_universal.clone(),
        row_param.clone(),
        row_subquery.clone(),
        row_dropped_newest,
    ]);
    domain.reload_bind_info().await.unwrap();

    let loaded = domain.list_global_bindings();
    assert_eq!(
        loaded.len(),
        4,
        "expected valid t_keep + universal + parameterized + subquery bindings; got {loaded:?}"
    );
    assert!(loaded.iter().any(|b| b.bind_sql == row_keep.bind_sql));
    assert!(loaded.iter().any(|b| b.bind_sql == row_universal.bind_sql));
    assert!(loaded.iter().any(|b| b.bind_sql == row_param.bind_sql));
    assert!(loaded.iter().any(|b| b.bind_sql == row_subquery.bind_sql));
    assert_eq!(
        domain
            .bind_info_cache()
            .get_last_update_time()
            .compare(&make_ts(8)),
        0,
        "last_plan_binding_update_time must advance to newest skipped invalid row (sec=8)"
    );
    assert_eq!(domain.bind_info_cache().load().raw_enabled_table_count(), 8);
    assert_eq!(domain.bind_info_cache().enabled_count(), 4);

    // Verify SHOW BINDING_CACHE STATUS reports Bindings_in_cache=4 vs Bindings_in_table=8.
    {
        let mut s = session(&store);
        s.set_domain(Some(Arc::clone(&domain)));
        s.set_domain_info_schema(Arc::clone(&is_initial));
        let stmt = parse("SHOW BINDING_CACHE STATUS");
        let mut rs = s
            .execute_stmt(stmt, "SHOW BINDING_CACHE STATUS")
            .await
            .unwrap()
            .unwrap();
        let mut chk = rs.new_chunk().unwrap();
        rs.next(&mut s, &mut chk).await.unwrap();
        let _ = rs.close(&mut s).await;
        assert_eq!(chk.num_rows(), 1);
        assert_eq!(chk.get_row(0).get_int64(0), 4, "Bindings_in_cache");
        assert_eq!(chk.get_row(0).get_int64(1), 8, "Bindings_in_table");
    }

    // --- Scenario 2: Table exists at load time -> DROP TABLE -> periodic reload keeps cached ->
    //     ADMIN RELOAD BINDINGS drops t_drop & subquery-on-t_drop while keeping t_keep ---
    let is_with_drop = build_is(vec![Arc::clone(&t_keep), Arc::clone(&t_drop)], 2).await;
    domain.info_cache().insert(Arc::clone(&is_with_drop), 0);
    let row_t_drop = make_row(
        "SELECT /*+ USE_INDEX(t_drop, idx_a) */ * FROM `db1`.`t_drop` WHERE `a` = 1",
        "db1",
        10,
    );
    let row_sub_drop = make_row(
        "SELECT /*+ USE_INDEX(t_keep, idx_a) */ (SELECT `a` FROM `db1`.`t_drop` LIMIT 1) FROM `db1`.`t_keep` WHERE `a` = 11",
        "db1",
        11,
    );
    seed_rows(&[row_keep.clone(), row_t_drop.clone(), row_sub_drop.clone()]);
    domain.reload_bind_info_full().await.unwrap();
    assert_eq!(domain.list_global_bindings().len(), 3);

    // Drop `db1.t_drop` from InfoSchema.
    let is_after_drop = build_is(vec![Arc::clone(&t_keep)], 3).await;
    domain.info_cache().insert(Arc::clone(&is_after_drop), 0);

    // Periodic incremental reload: cached bindings stay (matching Go LoadFromStorageToCache(false)).
    domain.reload_bind_info().await.unwrap();
    assert_eq!(
        domain.list_global_bindings().len(),
        3,
        "periodic reload must retain already-cached bindings after DROP TABLE"
    );

    // ADMIN RELOAD BINDINGS (full reload): dropped table & subquery referencing it disappear,
    // while `db1.t_keep` in the same DB stays unaffected.
    domain.reload_bind_info_full().await.unwrap();
    let after_full = domain.list_global_bindings();
    assert_eq!(after_full.len(), 1);
    assert_eq!(after_full[0].bind_sql, row_keep.bind_sql);

    // --- Scenario 2b (M2): Evicted binding -> DROP TABLE -> query sets schema-versioned negative
    //     marker (no storage re-read while schema version unchanged) -> CREATE TABLE advances
    //     schema version -> very next query reloads and applies the binding ---
    {
        let is_both = build_is(vec![Arc::clone(&t_keep), Arc::clone(&t_drop)], 4).await;
        domain.info_cache().insert(Arc::clone(&is_both), 0);
        let row_evict_drop = make_row(
            "SELECT /*+ USE_INDEX(t_drop, idx_a) */ * FROM `db1`.`t_drop` WHERE `a` = 1",
            "db1",
            12,
        );
        let row_stay_keep = make_row(
            "SELECT /*+ USE_INDEX(t_keep, idx_a) */ * FROM `db1`.`t_keep` WHERE `a` = 1",
            "db1",
            13,
        );
        seed_rows(&[row_evict_drop.clone(), row_stay_keep.clone()]);
        domain
            .bind_info_cache()
            .set_binding_cache_capacity(64 * 1024 * 1024);
        domain.reload_bind_info_full().await.unwrap();
        let all2 = domain.list_global_bindings();
        assert_eq!(all2.len(), 2);
        let one_mem = tidb_domain::calc_bind_cache_kv_mem(
            &row_stay_keep.sql_digest,
            &[Arc::clone(
                all2.iter()
                    .find(|b| b.sql_digest == row_stay_keep.sql_digest)
                    .unwrap(),
            )],
        );
        domain
            .bind_info_cache()
            .set_binding_cache_capacity(one_mem + 16);
        domain.reload_bind_info_full().await.unwrap();
        assert!(domain.bind_info_cache().has_evicted());
        assert_eq!(domain.list_global_bindings().len(), 1);
        assert_eq!(
            domain.list_global_bindings()[0].sql_digest,
            row_stay_keep.sql_digest
        );

        let stmt_drop = parse("SELECT * FROM `db1`.`t_drop` WHERE `a` = 99");
        let (_, drop_fuzzy) =
            tidb_parser::normalize_stmt_for_binding(&stmt_drop, "", true).unwrap();

        // Drop `db1.t_drop` (schema version 5).
        let is_dropped = build_is(vec![Arc::clone(&t_keep)], 5).await;
        domain.info_cache().insert(Arc::clone(&is_dropped), 0);

        let mut s = session(&store);
        s.set_domain(Some(Arc::clone(&domain)));
        s.set_domain_info_schema(Arc::clone(&is_dropped));
        // Query 1 after drop: triggers on-demand preload, fails validation, records negative
        // marker at schema_ver=5 (keeping fuzzy2sql_digests intact).
        let _ = s
            .execute_stmt(
                parse("EXPLAIN SELECT * FROM `db1`.`t_drop` WHERE `a` = 99"),
                "EXPLAIN SELECT * FROM `db1`.`t_drop` WHERE `a` = 99",
            )
            .await;
        // Same schema version 5: must NOT re-scan mysql.bind_info.
        assert!(
            domain
                .bind_info_cache()
                .fuzzy_cache()
                .missing_sql_digests_at_schema_version(&drop_fuzzy, Some(5))
                .is_empty(),
            "negative marker must suppress repeat scans at unchanged schema version 5"
        );
        assert!(
            domain
                .preload_evicted_bindings(&drop_fuzzy, 5_000)
                .await
                .is_none(),
            "preload_evicted_bindings must be a no-op while schema version is still 5"
        );

        // Recreate `db1.t_drop` (schema version 6): very next query reloads & applies binding!
        let is_recreated = build_is(vec![Arc::clone(&t_keep), Arc::clone(&t_drop)], 6).await;
        domain.info_cache().insert(Arc::clone(&is_recreated), 0);
        s.set_domain_info_schema(Arc::clone(&is_recreated));
        let mut rs = s
            .execute_stmt(
                parse("EXPLAIN SELECT * FROM `db1`.`t_drop` WHERE `a` = 99"),
                "EXPLAIN SELECT * FROM `db1`.`t_drop` WHERE `a` = 99",
            )
            .await
            .unwrap()
            .unwrap();
        let mut chk = rs.new_chunk().unwrap();
        let mut plan_text = String::new();
        loop {
            rs.next(&mut s, &mut chk).await.unwrap();
            if chk.num_rows() == 0 {
                break;
            }
            for r in 0..chk.num_rows() {
                let row = chk.get_row(r);
                for c in 0..chk.num_cols() {
                    plan_text.push_str(&String::from_utf8_lossy(row.get_string(c)));
                    plan_text.push(' ');
                }
                plan_text.push('\n');
            }
        }
        let _ = rs.close(&mut s).await;
        assert!(
            plan_text.contains("idx_a"),
            "next query after recreating dropped table must reload and apply the binding; plan:\n{plan_text}"
        );
        assert!(
            domain
                .list_global_bindings()
                .iter()
                .any(|b| b.sql_digest == row_evict_drop.sql_digest),
            "reloaded binding must be back in LRU cache"
        );
        // Restore default 64 MiB binding cache capacity for Scenario 3.
        domain
            .bind_info_cache()
            .set_binding_cache_capacity(64 * 1024 * 1024);
    }

    // --- Scenario 3: Measure first-load overhead for 1,000 distinct bindings ---
    let thousand_rows: Vec<BindInfoRow> = (0..1000)
        .map(|i| {
            let bind_sql = format!(
                "SELECT /*+ USE_INDEX(t_keep, idx_a) */ `id` AS `c_{i:04}` FROM `db1`.`t_keep` WHERE `a` = 1"
            );
            make_row(&bind_sql, "db1", 20)
        })
        .collect();
    seed_rows(&thousand_rows);

    let t_val_start = std::time::Instant::now();
    domain.reload_bind_info_full().await.unwrap();
    let validated_ms = t_val_start.elapsed().as_secs_f64() * 1000.0;
    assert_eq!(domain.list_global_bindings().len(), 1000);

    domain.set_require_binding_validator(false);
    domain.set_binding_validator_override(Some(None));
    let t_noval_start = std::time::Instant::now();
    domain.reload_bind_info_full().await.unwrap();
    let unvalidated_ms = t_noval_start.elapsed().as_secs_f64() * 1000.0;
    assert_eq!(domain.list_global_bindings().len(), 1000);
    domain.set_binding_validator_override(None);

    eprintln!(
        "d1329_1000_bindings_first_load: validated={validated_ms:.1}ms unvalidated={unvalidated_ms:.1}ms extra={:.1}ms",
        validated_ms - unvalidated_ms
    );
}

#[tokio::test]
async fn strict_decode_and_1105_propagation_across_show_is_ddl_and_domain() {
    use tidb_base::incompatible_metadata::is_incompatible_metadata;
    use tidb_base::mysql;
    use tidb_infoschema::autoid::Requirement;
    use tidb_infoschema::infoschema_v2::{TableItem, new_data};
    use tidb_model::{
        ColumnInfo, DBInfo, PartitionDefinition, PartitionInfo, StatePublic, TableInfo,
    };
    use tidb_parser::model::CIStr;
    use tidb_sessionctx::context::{DomainAccessor, LatestTableByNameLookup, LatestTableLookup};
    use tidb_types::field_type::new_field_type;

    struct KvReq(Arc<MockStore>);
    impl Requirement for KvReq {
        fn store(&self) -> Arc<dyn Storage> {
            Arc::clone(&self.0) as Arc<dyn Storage>
        }
    }

    let make_col = |id: i64, offset: isize, name: &str| -> Arc<ColumnInfo> {
        Arc::new(ColumnInfo {
            id,
            name: CIStr::new(name),
            offset,
            field_type: new_field_type(mysql::TypeLong),
            state: StatePublic,
            ..Default::default()
        })
    };

    let test_db = DBInfo {
        id: 10,
        name: CIStr::new("test"),
        state: StatePublic,
        ..Default::default()
    };
    let ok_tbl = TableInfo {
        id: 4001,
        dbid: 10,
        name: CIStr::new("ok_tbl"),
        columns: Some(vec![make_col(1, 0, "id")]),
        state: StatePublic,
        version: 5,
        ..Default::default()
    };
    let v6_tbl = TableInfo {
        id: 4002,
        dbid: 10,
        name: CIStr::new("v6_tbl"),
        columns: Some(vec![make_col(1, 0, "id")]),
        state: StatePublic,
        version: 6,
        ..Default::default()
    };
    let unknown_tbl = TableInfo {
        id: 4003,
        dbid: 10,
        name: CIStr::new("unknown_tbl"),
        columns: Some(vec![make_col(1, 0, "id")]),
        state: StatePublic,
        version: 5,
        ..Default::default()
    };
    let mut unknown_json = unknown_tbl.marshal_json().unwrap();
    assert!(unknown_json.ends_with('}'));
    unknown_json.pop();
    unknown_json.push_str(r#","future_visibility":1}"#);

    let part_v6_tbl = TableInfo {
        id: 4004,
        dbid: 10,
        name: CIStr::new("part_v6"),
        columns: Some(vec![make_col(1, 0, "id")]),
        state: StatePublic,
        version: 6,
        partition: Some(Box::new(PartitionInfo {
            enable: true,
            definitions: Some(vec![PartitionDefinition {
                id: 40040,
                name: CIStr::new("p0"),
                ..Default::default()
            }]),
            ..Default::default()
        })),
        ..Default::default()
    };

    let store = MockStore::new(10);
    {
        let st = tidb_infoschema::structure::new_structure(
            store.get_snapshot(Version { ver: u64::MAX }),
            b"m",
        );
        let mut map = store.rows.lock();
        map.insert(
            st.encode_hash_data_key(b"DBs", &tidb_infoschema::meta::db_key_of(10)),
            test_db.marshal_json().unwrap().into_bytes(),
        );
        map.insert(
            st.encode_hash_data_key(
                &tidb_infoschema::meta::db_key_of(10),
                &tidb_infoschema::meta::table_key_of(4001),
            ),
            ok_tbl.marshal_json().unwrap().into_bytes(),
        );
        map.insert(
            st.encode_hash_data_key(
                &tidb_infoschema::meta::db_key_of(10),
                &tidb_infoschema::meta::table_key_of(4002),
            ),
            v6_tbl.marshal_json().unwrap().into_bytes(),
        );
        map.insert(
            st.encode_hash_data_key(
                &tidb_infoschema::meta::db_key_of(10),
                &tidb_infoschema::meta::table_key_of(4003),
            ),
            unknown_json.into_bytes(),
        );
        map.insert(
            st.encode_hash_data_key(
                &tidb_infoschema::meta::db_key_of(10),
                &tidb_infoschema::meta::table_key_of(4004),
            ),
            part_v6_tbl.marshal_json().unwrap().into_bytes(),
        );
    }

    let data = new_data();
    let mut is_builder = tidb_infoschema::new_builder(
        Some(Arc::new(KvReq(Arc::clone(&store)))),
        None,
        Arc::clone(&data),
    );
    let mut init_db = test_db.clone();
    init_db.deprecated.tables = Some(vec![Arc::new(ok_tbl.clone())]);
    is_builder
        .init_with_db_infos(vec![init_db], Vec::new(), Vec::new(), 1)
        .await
        .unwrap();
    // Register `v6_tbl`, `unknown_tbl`, `part_v6` as cold name-only entries (simulating
    // a cold table written by a newer Go version after full load).
    for (tid, name) in [(4002, "v6_tbl"), (4003, "unknown_tbl"), (4004, "part_v6")] {
        data.add_name_only(TableItem {
            db_name: CIStr::new("test"),
            db_id: 10,
            table_name: CIStr::new(name),
            table_id: tid,
            schema_version: 1,
            tomb: false,
        });
    }
    let is: tidb_executor::glue::InfoSchemaRef = Arc::new(is_builder.build(u64::MAX).await);

    let domain = Arc::new(tidb_domain::new_domain(
        Arc::clone(&store) as Arc<dyn tidb_kv::kv::Storage>
    ));
    domain.info_cache().insert(Arc::clone(&is), 0);

    let mut s = session(&store);
    s.set_domain(Some(Arc::clone(&domain)));
    s.set_domain_info_schema(Arc::clone(&is));
    s.vars_mut().current_db = "test".to_owned();

    async fn query_col0(s: &mut Session, sql: &str) -> Result<Vec<String>, Error> {
        let mut rs = s.execute_stmt(parse(sql), sql).await?.expect("result set");
        let mut chk = rs.new_chunk()?;
        let mut out = Vec::new();
        loop {
            rs.next(s, &mut chk).await?;
            if chk.num_rows() == 0 {
                break;
            }
            for r in 0..chk.num_rows() {
                out.push(String::from_utf8_lossy(chk.get_row(r).get_string(0)).into_owned());
            }
        }
        let _ = rs.close(s).await;
        Ok(out)
    }

    // 1. Slow paths through `schema_table_infos`: I_S.TABLES (with ENGINE), I_S.COLUMNS,
    //    SHOW FULL TABLES, SHOW TABLE STATUS must strictly decode, isolate v6_tbl/unknown_tbl/part_v6,
    //    and return ONLY `ok_tbl` (never silently expose newer-version tables).
    let is_tables_slow = query_col0(
        &mut s,
        "SELECT TABLE_NAME, ENGINE FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = 'test'",
    )
    .await
    .unwrap();
    assert_eq!(is_tables_slow, vec!["ok_tbl"]);

    let is_cols_slow = query_col0(
        &mut s,
        "SELECT TABLE_NAME, COLUMN_NAME FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_SCHEMA = 'test'",
    )
    .await
    .unwrap();
    assert_eq!(is_cols_slow, vec!["ok_tbl"]);

    let show_full = query_col0(&mut s, "SHOW FULL TABLES FROM test")
        .await
        .unwrap();
    assert_eq!(show_full, vec!["ok_tbl"]);

    let show_status = query_col0(&mut s, "SHOW TABLE STATUS FROM test")
        .await
        .unwrap();
    assert_eq!(show_status, vec!["ok_tbl"]);

    // 2. Name-only listings AFTER lazy isolation (`record_incompatible_table`):
    //    `SHOW TABLES` (`schema_simple_table_infos`) and `I_S.TABLES` fast path (`iterate_all_table_items`)
    //    must immediately hide `v6_tbl`, `unknown_tbl`, and `part_v6`.
    let show_tables = query_col0(&mut s, "SHOW TABLES FROM test").await.unwrap();
    assert_eq!(show_tables, vec!["ok_tbl"]);

    let is_tables_fast = query_col0(
        &mut s,
        "SELECT TABLE_NAME FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = 'test'",
    )
    .await
    .unwrap();
    assert_eq!(is_tables_fast, vec!["ok_tbl"]);

    // 3. Direct queries & I_S ID lookups must STILL return `1105` (never `1146` or empty).
    for sql in [
        "SELECT * FROM test.v6_tbl",
        "SELECT * FROM test.unknown_tbl",
        "SELECT TABLE_NAME FROM INFORMATION_SCHEMA.TABLES WHERE TIDB_TABLE_ID = 4002",
        "SELECT TABLE_NAME FROM INFORMATION_SCHEMA.TABLES WHERE TIDB_TABLE_ID = 4003",
        "SHOW TABLE test.v6_tbl NEXT_ROW_ID",
        "CREATE INDEX idx_h ON test.v6_tbl(id) TYPE HYPO",
        "DROP HYPO INDEX IF EXISTS idx_h ON test.v6_tbl",
    ] {
        let err = query_col0(&mut s, sql)
            .await
            .err()
            .unwrap_or_else(|| panic!("expected 1105 error for `{sql}`"));
        assert!(
            is_incompatible_metadata(&err),
            "expected 1105 for `{sql}`, got {err:?}"
        );
    }

    // 4. `DomainAccessor::latest_table_by_name_resident` and `latest_table_by_id_resident`
    //    must return `Incompatible(1105)` instead of `NotFound`.
    for (tid, name) in [(4002, "v6_tbl"), (4003, "unknown_tbl")] {
        assert!(matches!(
            domain.latest_table_by_id_resident(tid),
            LatestTableLookup::Incompatible(ref e) if is_incompatible_metadata(e)
        ));
        assert!(matches!(
            domain.latest_table_by_name_resident(&CIStr::new("test"), &CIStr::new(name)),
            LatestTableByNameLookup::Incompatible(ref e) if is_incompatible_metadata(e)
        ));
    }

    // 5. `keydecoder::decode_key` must propagate `1105` on an incompatible table record key.
    let mut enc_handle = Vec::new();
    tidb_codec::encode_int(&mut enc_handle, 1);
    let rec_key = tidb_tablecodec::encode_row_key(4002, &enc_handle);
    let kd_err = tidb_executor::keydecoder::decode_key(&rec_key, is.as_ref())
        .await
        .unwrap_err();
    assert!(
        is_incompatible_metadata(&kd_err),
        "keydecoder must propagate 1105, got {kd_err:?}"
    );
}

#[tokio::test]
async fn restricted_sql_executor_runs_isolated_internal_session_and_propagates_warnings() {
    use tidb_executor::glue::SessionContext as _;
    use tidb_parser::auth::{RoleIdentity, UserIdentity};
    use tidb_privilege::PrivilegeManager;
    use tidb_sessionctx::expropt::RestrictedSqlOptions;
    use tidb_sessionctx::variable::session::InspectionTableSnapshot;

    struct DenyAllPriv;
    impl PrivilegeManager for DenyAllPriv {
        fn request_verification(
            &self,
            _active_roles: &[RoleIdentity],
            _db: &str,
            _table: &str,
            _column: &str,
            _priv: tidb_base::mysql::PrivilegeType,
        ) -> bool {
            false
        }
        fn request_verification_with_user(
            &self,
            _db: &str,
            _table: &str,
            _column: &str,
            _priv: tidb_base::mysql::PrivilegeType,
            _user: Option<&UserIdentity>,
        ) -> bool {
            false
        }
        fn request_dynamic_verification(
            &self,
            _active_roles: &[RoleIdentity],
            _priv_name: &str,
            _grantable: bool,
        ) -> bool {
            false
        }
        fn request_dynamic_verification_with_user(
            &self,
            _priv_name: &str,
            _grantable: bool,
            _user: Option<&UserIdentity>,
        ) -> bool {
            false
        }
        fn db_is_visible(&self, _active_roles: &[RoleIdentity], _db: &str) -> bool {
            false
        }
    }

    let store = MockStore::new(10);
    let mut s = sbtest_session(&store);
    // Configure caller with a non-PROCESS user, restrictive privilege manager, custom DB,
    // custom sql_mode / time_zone, and an active InspectionTableCache.
    s.core.sctx.vars.user = Some(UserIdentity {
        username: "unprivileged_reader".to_owned(),
        hostname: "%".to_owned(),
        ..Default::default()
    });
    s.set_privilege_manager(Some(Arc::new(DenyAllPriv)));
    s.core.sctx.vars.current_db = "caller_db".to_owned();
    s.core.sctx.vars.sql_mode = 0;
    s.core.sctx.vars.time_zone = Some(tidb_base::gostd::time::fixed_zone(
        "UTC+05:30",
        5 * 3600 + 1800,
    ));
    s.core.sctx.vars.optimizer_use_invisible_indexes = true;
    s.core.sctx.vars.skip_missing_partition_stats = false;
    let cache = Arc::new(parking_lot::Mutex::new(std::collections::HashMap::from([
        (
            "cluster_config".to_owned(),
            InspectionTableSnapshot {
                rows: Vec::new(),
                err: None,
            },
        ),
    ])));
    s.core.sctx.vars.inspection_table_cache = Some(Arc::clone(&cache));
    assert_eq!(Arc::strong_count(&cache), 2);

    // 0. Sanity: caller session itself is denied on INFORMATION_SCHEMA.DATA_LOCK_WAITS (1142/1227).
    let lw_sql = "SELECT * FROM INFORMATION_SCHEMA.DATA_LOCK_WAITS";
    let caller_denied = async {
        let mut rs = s.execute_stmt(parse(lw_sql), lw_sql).await?.unwrap();
        let mut chk = rs.new_chunk()?;
        let res = rs.next(&mut s, &mut chk).await;
        let _ = rs.close(&mut s).await;
        res
    }
    .await
    .unwrap_err();
    assert!(
        caller_denied.to_string().contains("denied"),
        "expected caller session privilege denial, got: {caller_denied}"
    );

    // Apply caller overrides after initial session bootstrap (`loadCommonGlobalVariablesIfNeeded`).
    s.core.sctx.vars.current_db = "caller_db".to_owned();
    s.core.sctx.vars.sql_mode = 0;
    s.core.sctx.vars.time_zone = Some(tidb_base::gostd::time::fixed_zone(
        "UTC+05:30",
        5 * 3600 + 1800,
    ));
    s.core
        .sctx
        .vars
        .set_system_var("tidb_opt_use_invisible_indexes", "ON")
        .unwrap();
    s.core
        .sctx
        .vars
        .set_system_var("tidb_skip_missing_partition_stats", "OFF")
        .unwrap();

    // 1. Querying restricted SQL succeeds even though caller lacks PROCESS privilege,
    //    uses internal default current_db ("") & time_zone & sql_mode (NOT caller's),
    //    and leaves caller's session state intact.
    let exec = s
        .core
        .get_restricted_sql_executor()
        .expect("SessionCore provides restricted SQL executor");
    let lw_res = exec
        .exec_restricted_sql_async(
            "SELECT * FROM INFORMATION_SCHEMA.DATA_LOCK_WAITS",
            &[],
            RestrictedSqlOptions::default(),
        )
        .await;
    // MockStore does not implement `get_lock_waits` (returns kv:8026), proving internal session
    // bypassed both planner 1142 and executor 1227 PROCESS privilege checks!
    if let Err(err) = lw_res {
        assert!(
            !err.to_string().contains("denied") && !err.to_string().contains("PROCESS"),
            "internal session must bypass caller privilege checks on DATA_LOCK_WAITS, got: {err}"
        );
    }
    let schemata_res = exec
        .exec_restricted_sql_async(
            "SELECT SCHEMA_NAME FROM INFORMATION_SCHEMA.SCHEMATA ORDER BY SCHEMA_NAME",
            &[],
            RestrictedSqlOptions::default(),
        )
        .await
        .expect("internal session must read INFORMATION_SCHEMA.SCHEMATA without privilege denial");
    assert!(!schemata_res.rows.is_empty());

    // Internal session has `User == nil`, so `CURRENT_USER()` returns Go's missing-user error.
    let cu_err = exec
        .exec_restricted_sql_async(
            "SELECT CURRENT_USER()",
            &[],
            RestrictedSqlOptions::default(),
        )
        .await
        .unwrap_err();
    assert!(
        cu_err.to_string().contains("Missing session variable"),
        "expected internal session User == nil, got: {cu_err}"
    );

    let res = exec
        .exec_restricted_sql_async(
            "SELECT DATABASE() AS db, @@session.time_zone AS tz, @@session.tidb_opt_use_invisible_indexes AS inv, 1 + 1 AS sum_col, @@session.tidb_constraint_check_in_place_pessimistic AS ccp",
            &[],
            RestrictedSqlOptions::default(),
        )
        .await
        .expect("restricted SQL must execute on isolated internal session without privilege denial");
    assert_eq!(res.columns, vec!["db", "tz", "inv", "sum_col", "ccp"]);
    assert_eq!(res.rows.len(), 1);
    assert!(
        res.rows[0][0].is_null(),
        "isolated internal session always starts with empty DATABASE()"
    );
    assert_ne!(
        res.rows[0][1].get_string(),
        b"+05:30",
        "internal session must not inherit caller's custom time_zone"
    );
    assert_eq!(
        res.rows[0][2].to_string().unwrap(),
        b"1",
        "internal session must share optimizer_use_invisible_indexes"
    );
    assert_eq!(res.rows[0][3].get_int64(), 2);
    assert_eq!(
        res.rows[0][4].to_string().unwrap(),
        b"1",
        "internal session must set tidb_constraint_check_in_place_pessimistic=ON matching Go createSessionFunc"
    );

    // 2. RAII guard clears internal session's inspection_table_cache reference immediately.
    drop(exec);
    assert_eq!(
        Arc::strong_count(&cache),
        2,
        "internal session must not retain inspection_table_cache after exit"
    );
    assert_eq!(s.core.sctx.vars.current_db, "caller_db");
    assert_eq!(s.core.sctx.vars.sql_mode, 0);

    // 3. Parameterized `%?` / `%n` / `%%` escaping executes safely at the API boundary (including
    //    arbitrary non-UTF-8 raw bytes via `X'...'`).
    let exec_param = s.core.get_restricted_sql_executor().unwrap();
    let injected = "a' OR '1'='1";
    let raw_bytes: &[u8] = &[0x00, 0x80, 0xff, b'\''];
    let res_param = exec_param
        .exec_restricted_sql_async(
            "SELECT %? AS %n, %? AS num, %? AS bin, %? AS empty_bin, %? + 0 AS num_bin, %? = '1' AS str_cmp",
            &[
                tidb_sessionctx::expropt::RestrictedSqlArg::Str(injected),
                tidb_sessionctx::expropt::RestrictedSqlArg::Str("ali`as"),
                tidb_sessionctx::expropt::RestrictedSqlArg::Int(7),
                tidb_sessionctx::expropt::RestrictedSqlArg::Bytes(raw_bytes),
                tidb_sessionctx::expropt::RestrictedSqlArg::Bytes(&[]),
                tidb_sessionctx::expropt::RestrictedSqlArg::Bytes(b"1"),
                tidb_sessionctx::expropt::RestrictedSqlArg::Bytes(b"1"),
            ],
            RestrictedSqlOptions::default(),
        )
        .await
        .unwrap();
    assert_eq!(
        res_param.columns,
        vec!["ali`as", "num", "bin", "empty_bin", "num_bin", "str_cmp"]
    );
    assert_eq!(res_param.rows[0][0].get_string(), injected.as_bytes());
    assert_eq!(res_param.rows[0][1].get_int64(), 7);
    assert_eq!(res_param.rows[0][2].get_bytes(), raw_bytes);
    assert_eq!(res_param.rows[0][3].get_bytes(), b"");
    // Must evaluate as binary string in numeric context (`1`, matching Go `_binary'1' + 0`),
    // NOT as hex numeric literal `X'31' + 0 = 49`.
    assert_eq!(res_param.rows[0][4].get_float64(), 1.0);
    assert_eq!(res_param.rows[0][5].get_int64(), 1);

    // 4. Warning propagation: non-ignored warnings copy back to caller StatementContext;
    //    `ignore_warning = true` suppresses copying.
    let caller_sc = s.core.sctx.vars.stmt_ctx_arc();
    caller_sc.set_warnings(Vec::new());
    let res_ignored = exec_param
        .exec_restricted_sql_async(
            "SELECT 1 / 0",
            &[],
            RestrictedSqlOptions {
                ignore_warning: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(res_ignored.warnings.is_empty());
    assert!(
        caller_sc.get_warnings().is_empty(),
        "ignore_warning=true must not copy warnings to caller"
    );

    let res_warn = exec_param
        .exec_restricted_sql_async("SELECT 1 / 0", &[], RestrictedSqlOptions::default())
        .await
        .unwrap();
    assert!(
        !res_warn.warnings.is_empty(),
        "division by zero on internal session must emit warning"
    );
    assert_eq!(
        caller_sc.get_warnings().len(),
        res_warn.warnings.len(),
        "non-ignored warnings must be copied back to caller StatementContext"
    );

    // 5. Internal session syntax error still drops inspection_table_cache cleanly.
    assert!(
        exec_param
            .exec_restricted_sql_async("SELECT ; SELECT 1", &[], RestrictedSqlOptions::default())
            .await
            .is_err()
    );
    drop(exec_param);
    assert_eq!(Arc::strong_count(&cache), 2);
}

#[tokio::test]
async fn source_stmt_trace_info_propagates_across_point_get_batch_point_get_and_coprocessor() {
    let store = MockStore::new(10);
    let mut s = sbtest_session(&store);
    s.core.sctx.set_connection_id(77);

    async fn run_all(s: &mut Session, sql: &str) {
        if let Some(mut rs) = s.execute_stmt(parse(sql), sql).await.unwrap() {
            let mut chk = rs.new_chunk().unwrap();
            loop {
                rs.next(s, &mut chk).await.unwrap();
                if chk.num_rows() == 0 {
                    break;
                }
            }
            rs.close(s).await.unwrap();
        }
    }

    run_all(&mut s, "SET @@tidb_session_alias = 'alias_v1'").await;
    store.captured_trace_infos.lock().clear();

    // 1. PointGet -> Snapshot::get
    run_all(&mut s, "SELECT * FROM sbtest1 WHERE id = 1").await;
    // 2. BatchPointGet -> Snapshot::batch_get
    run_all(&mut s, "SELECT * FROM sbtest1 WHERE id IN (1, 2)").await;
    // 3. TableReader coprocessor -> Client::send
    run_all(&mut s, "SELECT COUNT(*) FROM sbtest1").await;

    let expected_v1 = Some(tidb_kv::TraceInfo {
        connection_id: 77,
        session_alias: "alias_v1".to_owned(),
    });
    let captured_v1 = std::mem::take(&mut *store.captured_trace_infos.lock());
    assert!(
        captured_v1.iter().any(|(op, _)| *op == "get")
            && captured_v1.iter().any(|(op, _)| *op == "batch_get")
            && captured_v1.iter().any(|(op, _)| *op == "cop"),
        "expected get, batch_get, and cop requests, got: {captured_v1:?}"
    );
    assert!(
        captured_v1.iter().all(|(_, info)| *info == expected_v1),
        "every get/batch_get/cop must carry TraceInfo v1, got: {captured_v1:?}"
    );

    // 4. Inside an explicit transaction (separate commands), changing tidb_session_alias
    //    updates subsequent KV & cop RPCs.
    run_all(&mut s, "BEGIN").await;
    run_all(&mut s, "SET @@tidb_session_alias = 'alias_v2'").await;
    store.captured_trace_infos.lock().clear();
    run_all(&mut s, "SELECT * FROM sbtest1 WHERE id = 1").await;
    run_all(&mut s, "SELECT COUNT(*) FROM sbtest1").await;
    run_all(&mut s, "COMMIT").await;

    let expected_v2 = Some(tidb_kv::TraceInfo {
        connection_id: 77,
        session_alias: "alias_v2".to_owned(),
    });
    let captured_v2 = std::mem::take(&mut *store.captured_trace_infos.lock());
    assert!(
        captured_v2.iter().any(|(op, _)| *op == "get")
            && captured_v2.iter().any(|(op, _)| *op == "cop"),
        "expected in-txn get and cop requests, got: {captured_v2:?}"
    );
    assert!(
        captured_v2.iter().all(|(_, info)| *info == expected_v2),
        "every in-txn get/cop must carry TraceInfo v2, got: {captured_v2:?}"
    );

    // 5. Multi-statement command parity (Go pkg/server/conn.go:1103-1112):
    //    when a single COM_QUERY packet runs `SET @@tidb_session_alias = 'alias_v3'; SELECT ...`,
    //    Context.source_stmt stays pinned to the command-entry alias (`alias_v2`) for the rest of
    //    that packet, while DistSQLContext.session_alias (`coprocessor.Request.connection_alias`)
    //    already sees `alias_v3`, and the next command snapshots `alias_v3`.
    {
        let _cmd_guard = s.enter_command_trace_info();
        run_all(&mut s, "SET @@tidb_session_alias = 'alias_v3'").await;
        assert_eq!(s.core.sctx.vars.session_alias, "alias_v3");
        store.captured_trace_infos.lock().clear();
        run_all(&mut s, "SELECT * FROM sbtest1 WHERE id = 1").await;
        run_all(&mut s, "SELECT COUNT(*) FROM sbtest1").await;
        let captured_multi = std::mem::take(&mut *store.captured_trace_infos.lock());
        assert!(
            captured_multi.iter().any(|(op, _)| *op == "get")
                && captured_multi.iter().any(|(op, _)| *op == "cop"),
            "expected multi-stmt get and cop requests, got: {captured_multi:?}"
        );
        assert!(
            captured_multi.iter().all(|(_, info)| *info == expected_v2),
            "within the same command packet, TraceInfo must stay pinned to alias_v2, got: {captured_multi:?}"
        );
    }

    // Next command snapshots the updated `alias_v3`.
    {
        let _cmd_guard2 = s.enter_command_trace_info();
        store.captured_trace_infos.lock().clear();
        run_all(&mut s, "SELECT * FROM sbtest1 WHERE id = 1").await;
        run_all(&mut s, "SELECT COUNT(*) FROM sbtest1").await;
        let expected_v3 = Some(tidb_kv::TraceInfo {
            connection_id: 77,
            session_alias: "alias_v3".to_owned(),
        });
        let captured_next = std::mem::take(&mut *store.captured_trace_infos.lock());
        assert!(
            captured_next.iter().any(|(op, _)| *op == "get")
                && captured_next.iter().any(|(op, _)| *op == "cop"),
            "expected next-command get and cop requests, got: {captured_next:?}"
        );
        assert!(
            captured_next.iter().all(|(_, info)| *info == expected_v3),
            "next command must snapshot updated alias_v3, got: {captured_next:?}"
        );
    }
}

#[tokio::test]
async fn set_role_end_to_end_privileges_current_role_show_grants_and_errors() {
    use tidb_base::mysql::{PrivilegeType, SelectPriv};
    use tidb_parser::auth::{RoleIdentity, UserIdentity};
    use tidb_privilege::{
        DynamicPrivRecord, Handle as PrivHandle, MySQLPrivilege, TablesPrivRecord, UserPrivileges,
        UserRecord,
    };

    let mut rro_guard = RestrictedReadOnlyWriteGuard::set(false);
    let mut mp = MySQLPrivilege::new();
    mp.add_user(UserRecord::new("%", "u1", PrivilegeType(0)));
    mp.add_user(UserRecord::new("%", "r1", PrivilegeType(0)));
    mp.add_user(UserRecord::new("%", "r2", PrivilegeType(0)));
    mp.add_user(UserRecord::new("%", "r_parent", PrivilegeType(0)));
    mp.add_user(UserRecord::new("%", "r_ungranted", PrivilegeType(0)));
    // r1 grants SELECT on test.sbtest1; r_parent grants SELECT on test.t2 via r2 -> r_parent.
    mp.add_table_priv(TablesPrivRecord::new(
        "r1", "%", "test", "sbtest1", SelectPriv,
    ));
    mp.add_table_priv(TablesPrivRecord::new(
        "r_parent", "%", "test", "t2", SelectPriv,
    ));
    mp.add_role_edge("r1", "%", "u1", "%");
    mp.add_role_edge("r2", "%", "u1", "%");
    mp.add_role_edge("r_parent", "%", "r2", "%");
    mp.add_default_role("u1", "%", "r1", "%");
    mp.sort_all();

    let priv_handle = Arc::new(PrivHandle::new(mp));
    let pm = Arc::new(UserPrivileges::new("u1", "%", Arc::clone(&priv_handle)));

    let store = MockStore::new(100);
    let mut s = session(&store);
    s.set_domain_info_schema(join_info_schema());
    s.set_privilege_manager(Some(pm));
    s.vars_mut().current_db = "test".to_owned();
    s.vars_mut().user = Some(UserIdentity {
        username: "u1".to_owned(),
        hostname: "127.0.0.1".to_owned(),
        current_user: false,
        auth_username: "u1".to_owned(),
        auth_hostname: "%".to_owned(),
        auth_plugin: String::new(),
    });
    s.vars_mut().active_roles = vec![RoleIdentity {
        username: "r1".to_owned(),
        hostname: "%".to_owned(),
    }];

    async fn query_strings(s: &mut Session, sql: &str) -> Result<Vec<String>, tidb_base::Error> {
        let mut out = Vec::new();
        if let Some(mut rs) = s.execute_stmt(parse(sql), sql).await? {
            let mut chk = rs.new_chunk()?;
            loop {
                rs.next(s, &mut chk).await?;
                if chk.num_rows() == 0 {
                    break;
                }
                for row in 0..chk.num_rows() {
                    out.push(String::from_utf8_lossy(chk.get_row(row).get_string(0)).into_owned());
                }
            }
            rs.close(s).await?;
        }
        Ok(out)
    }

    // Initially default role r1 is active: SELECT on test.sbtest1 allowed, test.t2 denied (1142).
    assert_eq!(
        query_strings(&mut s, "SELECT CURRENT_ROLE()")
            .await
            .unwrap(),
        vec!["`r1`@`%`"]
    );
    assert!(
        query_strings(&mut s, "SELECT 1 FROM test.sbtest1")
            .await
            .is_ok()
    );
    let err = query_strings(&mut s, "SELECT 1 FROM test.t2")
        .await
        .unwrap_err();
    assert_eq!(err.code(), 1142);

    // SET ROLE NONE clears active roles and immediately revokes test.sbtest1 access.
    query_strings(&mut s, "SET ROLE NONE").await.unwrap();
    assert_eq!(
        query_strings(&mut s, "SELECT CURRENT_ROLE()")
            .await
            .unwrap(),
        vec!["NONE"]
    );
    assert_eq!(
        query_strings(&mut s, "SELECT 1 FROM test.sbtest1")
            .await
            .unwrap_err()
            .code(),
        1142
    );

    // SET ROLE r2, r2 (duplicate dedup) activates transitive r_parent -> test.t2 allowed, test.sbtest1 denied.
    query_strings(&mut s, "SET ROLE r2, r2").await.unwrap();
    assert_eq!(
        query_strings(&mut s, "SELECT CURRENT_ROLE()")
            .await
            .unwrap(),
        vec!["`r2`@`%`"]
    );
    assert!(query_strings(&mut s, "SELECT 1 FROM test.t2").await.is_ok());
    assert_eq!(
        query_strings(&mut s, "SELECT 1 FROM test.sbtest1")
            .await
            .unwrap_err()
            .code(),
        1142
    );
    let grants = query_strings(&mut s, "SHOW GRANTS").await.unwrap();
    assert!(
        grants
            .iter()
            .any(|g| g.contains("GRANT SELECT ON `test`.`t2` TO 'u1'@'%'")),
        "SHOW GRANTS should reflect active role r2 -> r_parent: {grants:?}"
    );

    // SET ROLE ALL activates both r1 and r2.
    query_strings(&mut s, "SET ROLE ALL").await.unwrap();
    assert_eq!(
        query_strings(&mut s, "SELECT CURRENT_ROLE()")
            .await
            .unwrap(),
        vec!["`r1`@`%`,`r2`@`%`"]
    );
    assert!(
        query_strings(&mut s, "SELECT 1 FROM test.sbtest1")
            .await
            .is_ok()
    );
    assert!(query_strings(&mut s, "SELECT 1 FROM test.t2").await.is_ok());

    // SET ROLE ALL EXCEPT r2, nonexistent_role keeps only r1 (nonexistent in EXCEPT is ignored).
    query_strings(&mut s, "SET ROLE ALL EXCEPT r2, nonexistent_role")
        .await
        .unwrap();
    assert_eq!(
        query_strings(&mut s, "SELECT CURRENT_ROLE()")
            .await
            .unwrap(),
        vec!["`r1`@`%`"]
    );
    assert!(
        query_strings(&mut s, "SELECT 1 FROM test.sbtest1")
            .await
            .is_ok()
    );
    assert_eq!(
        query_strings(&mut s, "SELECT 1 FROM test.t2")
            .await
            .unwrap_err()
            .code(),
        1142
    );

    // Ungranted direct role, transitive-only role, and nonexistent role fail with 3530 and preserve active_roles.
    for bad_sql in [
        "SET ROLE r_ungranted",
        "SET ROLE r_parent",
        "SET ROLE no_such_role",
        "SET ROLE r1, no_such_role",
    ] {
        let err = query_strings(&mut s, bad_sql).await.unwrap_err();
        assert_eq!(err.code(), 3530, "expected 3530 for `{bad_sql}`, got {err}");
        assert_eq!(
            query_strings(&mut s, "SELECT CURRENT_ROLE()")
                .await
                .unwrap(),
            vec!["`r1`@`%`"],
            "failed `{bad_sql}` must not clobber active_roles"
        );
    }

    // SET ROLE DEFAULT restores r1 after switching to NONE.
    query_strings(&mut s, "SET ROLE NONE").await.unwrap();
    query_strings(&mut s, "SET ROLE DEFAULT").await.unwrap();
    assert_eq!(
        query_strings(&mut s, "SELECT CURRENT_ROLE()")
            .await
            .unwrap(),
        vec!["`r1`@`%`"]
    );

    // PREPARE / EXECUTE SET ROLE works on the new stack.
    query_strings(&mut s, "PREPARE p_role FROM 'SET ROLE r2'")
        .await
        .unwrap();
    query_strings(&mut s, "EXECUTE p_role").await.unwrap();
    assert_eq!(
        query_strings(&mut s, "SELECT CURRENT_ROLE()")
            .await
            .unwrap(),
        vec!["`r2`@`%`"]
    );
    query_strings(&mut s, "DEALLOCATE PREPARE p_role")
        .await
        .unwrap();

    // Under tidb_restricted_read_only = ON, SET ROLE returns 1836 (ErrReadOnlyMode) unless RESTRICTED_REPLICA_WRITER_ADMIN is held.
    rro_guard.set_value(true);
    let rro_err = query_strings(&mut s, "SET ROLE NONE").await;
    // Grant RESTRICTED_REPLICA_WRITER_ADMIN to u1 -> allowed under read-only mode.
    let mut mp2 = (*priv_handle.get()).clone();
    mp2.add_dynamic_priv(DynamicPrivRecord::new(
        "u1",
        "%",
        "RESTRICTED_REPLICA_WRITER_ADMIN",
        false,
    ));
    mp2.sort_all();
    priv_handle.replace(mp2);
    let rro_ok = query_strings(&mut s, "SET ROLE NONE").await;
    drop(rro_guard);
    assert_eq!(rro_err.unwrap_err().code(), 1836);
    rro_ok.unwrap();
    assert_eq!(
        query_strings(&mut s, "SELECT CURRENT_ROLE()")
            .await
            .unwrap(),
        vec!["NONE"]
    );
}

#[tokio::test]
async fn set_resource_group_and_hint_end_to_end() {
    use std::sync::atomic::Ordering::SeqCst;
    use tidb_base::mysql::PrivilegeType;
    use tidb_model::{ResourceGroupInfo, ResourceGroupSettings, StatePublic};
    use tidb_parser::auth::UserIdentity;
    use tidb_parser::model::CIStr;
    use tidb_privilege::{
        DynamicPrivRecord, Handle as PrivHandle, MySQLPrivilege, UserPrivileges, UserRecord,
    };
    use tidb_sessionctx::variable::tidb_vars::{
        EnableResourceControl, EnableResourceControlStrictMode,
    };

    struct GlobalRestore(bool, bool);
    impl Drop for GlobalRestore {
        fn drop(&mut self) {
            EnableResourceControl.store(self.0, SeqCst);
            EnableResourceControlStrictMode.store(self.1, SeqCst);
        }
    }
    let mut rro_guard = RestrictedReadOnlyWriteGuard::set(false);
    let _guard = GlobalRestore(
        EnableResourceControl.load(SeqCst),
        EnableResourceControlStrictMode.load(SeqCst),
    );
    EnableResourceControl.store(true, SeqCst);
    EnableResourceControlStrictMode.store(true, SeqCst);

    let mut mp = MySQLPrivilege::new();
    mp.add_user(UserRecord::new("%", "u_none", PrivilegeType(0)));
    mp.add_user(UserRecord::new("%", "u_rg", PrivilegeType(0)));
    mp.add_dynamic_priv(DynamicPrivRecord::new(
        "u_rg",
        "%",
        "RESOURCE_GROUP_USER",
        false,
    ));
    mp.sort_all();
    let priv_handle = Arc::new(PrivHandle::new(mp));

    let make_rg = |id: i64, name: &str| ResourceGroupInfo {
        id,
        name: CIStr::new(name),
        resource_group_settings: Some(Box::new(ResourceGroupSettings {
            ru_rate: 1000,
            priority: tidb_parser::model::MediumPriorityValue,
            ..Default::default()
        })),
        state: StatePublic,
    };
    let db_test = tidb_model::DBInfo {
        id: 1,
        name: CIStr::new("test"),
        state: StatePublic,
        ..Default::default()
    };
    let mut b = tidb_infoschema::new_builder(None, None, tidb_infoschema::new_data());
    b.init_with_db_infos(
        vec![db_test],
        vec![],
        vec![make_rg(1, "default"), make_rg(2, "rg1"), make_rg(3, "rg2")],
        1,
    )
    .await
    .unwrap();
    let is = Arc::new(b.build(1).await);

    let store = MockStore::new(100);
    let make_user_session = |user: &str| {
        let mut s = session(&store);
        s.set_domain_info_schema(Arc::clone(&is));
        let pm = Arc::new(UserPrivileges::new(user, "%", Arc::clone(&priv_handle)));
        s.set_privilege_manager(Some(pm));
        s.vars_mut().current_db = "test".to_owned();
        s.vars_mut().user = Some(UserIdentity {
            username: user.to_owned(),
            hostname: "127.0.0.1".to_owned(),
            current_user: false,
            auth_username: user.to_owned(),
            auth_hostname: "%".to_owned(),
            auth_plugin: String::new(),
        });
        s
    };

    let query_scalar = |s: &mut Session, sql: &str| {
        let mut rs = block_on(s.execute_stmt(parse(sql), sql))
            .unwrap_or_else(|e| panic!("{sql}: {e}"))
            .expect("record set");
        let rows = drain_text(s, &mut rs);
        block_on(rs.close(s)).unwrap();
        rows[0][0].clone()
    };

    // 1. Strict mode ON: u_none gets 1227 on SET RESOURCE GROUP and warning 1227 on hint.
    let mut s_none = make_user_session("u_none");
    let err = s_none
        .execute_stmt(parse("SET RESOURCE GROUP rg1"), "SET RESOURCE GROUP rg1")
        .await
        .err()
        .expect("u_none must be denied SET RESOURCE GROUP under strict mode");
    assert_eq!(
        tidb_base::terror::to_sql_error(&err).code,
        tidb_base::errno::ErrSpecificAccessDenied
    );
    let _ = query_scalar(&mut s_none, "SELECT /*+ RESOURCE_GROUP(rg1) */ 1");
    let warns = s_none.vars().stmt_ctx().get_warnings();
    assert_eq!(warns.len(), 1, "expected 1227 warning, got {warns:?}");
    assert_eq!(
        tidb_base::terror::to_sql_error(&warns[0].err).code,
        tidb_base::errno::ErrSpecificAccessDenied
    );
    assert_eq!(s_none.vars().stmt_ctx().resource_group_name, "default");

    // 2. u_rg (has RESOURCE_GROUP_USER): SET RESOURCE GROUP succeeds, case-folded, unknown -> 8249.
    let mut s_rg = make_user_session("u_rg");
    assert_eq!(
        query_scalar(&mut s_rg, "SELECT CURRENT_RESOURCE_GROUP()"),
        "default"
    );

    assert!(
        s_rg.execute_stmt(parse("SET RESOURCE GROUP Rg1"), "SET RESOURCE GROUP Rg1")
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(s_rg.vars().resource_group_name, "rg1");
    assert_eq!(
        query_scalar(&mut s_rg, "SELECT CURRENT_RESOURCE_GROUP()"),
        "rg1"
    );

    let err = s_rg
        .execute_stmt(
            parse("SET RESOURCE GROUP no_such_rg"),
            "SET RESOURCE GROUP no_such_rg",
        )
        .await
        .err()
        .expect("unknown resource group must fail with 8249");
    assert_eq!(
        tidb_base::terror::to_sql_error(&err).code,
        tidb_base::errno::ErrResourceGroupNotExists
    );
    assert_eq!(s_rg.vars().resource_group_name, "rg1");

    // 3. Valid RESOURCE_GROUP(rg2) hint overrides stmt_ctx only (does not mutate session group).
    let val = query_scalar(
        &mut s_rg,
        "SELECT /*+ RESOURCE_GROUP(rg2) */ CURRENT_RESOURCE_GROUP()",
    );
    assert_eq!(val, "rg2");
    assert_eq!(s_rg.vars().stmt_ctx().resource_group_name, "rg2");
    assert!(s_rg.vars().stmt_ctx().get_warnings().is_empty());
    assert_eq!(s_rg.vars().resource_group_name, "rg1");

    // 4. Unknown RESOURCE_GROUP(no_such_rg) hint falls back stmt_ctx to session group with 0 SQL warnings.
    let _ = query_scalar(&mut s_rg, "SELECT /*+ RESOURCE_GROUP(no_such_rg) */ 1");
    assert_eq!(s_rg.vars().stmt_ctx().resource_group_name, "rg1");
    assert!(s_rg.vars().stmt_ctx().get_warnings().is_empty());

    // 5. PREPARE / EXECUTE of SET RESOURCE GROUP.
    assert!(
        s_rg.execute_stmt(
            parse("PREPARE p_rg FROM 'SET RESOURCE GROUP rg2'"),
            "PREPARE p_rg FROM 'SET RESOURCE GROUP rg2'",
        )
        .await
        .unwrap()
        .is_none()
    );
    assert!(
        s_rg.execute_stmt(parse("EXECUTE p_rg"), "EXECUTE p_rg")
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(s_rg.vars().resource_group_name, "rg2");

    // 6. EnableResourceControl = OFF: hint emits 8250 warning; SET RESOURCE GROUP still works.
    EnableResourceControl.store(false, SeqCst);
    let _ = query_scalar(&mut s_rg, "SELECT /*+ RESOURCE_GROUP(rg1) */ 1");
    let warns = s_rg.vars().stmt_ctx().get_warnings();
    assert_eq!(warns.len(), 1, "expected 8250 warning, got {warns:?}");
    assert_eq!(
        tidb_base::terror::to_sql_error(&warns[0].err).code,
        tidb_base::errno::ErrResourceGroupSupportDisabled
    );
    assert_eq!(s_rg.vars().stmt_ctx().resource_group_name, "rg2");

    assert!(
        s_rg.execute_stmt(
            parse("SET RESOURCE GROUP default"),
            "SET RESOURCE GROUP default",
        )
        .await
        .unwrap()
        .is_none()
    );
    assert_eq!(s_rg.vars().resource_group_name, "default");

    // 7. tidb_restricted_read_only = ON rejects SET RESOURCE GROUP with 1836.
    rro_guard.set_value(true);
    let err = s_rg
        .execute_stmt(parse("SET RESOURCE GROUP rg1"), "SET RESOURCE GROUP rg1")
        .await
        .err()
        .expect("restricted read-only must reject SET RESOURCE GROUP with 1836");
    assert_eq!(
        tidb_base::terror::to_sql_error(&err).code,
        tidb_base::errno::ErrReadOnlyMode
    );
}

#[tokio::test]
async fn d053_c1_parse_bytes_loads_global_sql_mode_metrics_and_rollback() {
    use std::sync::atomic::{AtomicBool, Ordering};
    use tidb_parser::ast;

    struct CustomGlobal {
        sql_mode: String,
        fail_load: Arc<AtomicBool>,
    }
    impl GlobalVarAccessor for CustomGlobal {
        fn get_global_sys_var(&self, name: &str) -> Result<String, Error> {
            if self.fail_load.load(Ordering::SeqCst) {
                return Err(tidb_base::errors::new("injected global sysvar load error"));
            }
            if name == "sql_mode" {
                return Ok(self.sql_mode.clone());
            }
            Defaults.get_global_sys_var(name)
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

    let store = MockStore::new(100);
    let fail_load = Arc::new(AtomicBool::new(false));
    let mut s = Session::with_store(
        Dialect::MySQL,
        Box::new(CustomGlobal {
            sql_mode: "ANSI_QUOTES".to_owned(),
            fail_load: Arc::clone(&fail_load),
        }),
        Arc::clone(&store) as Arc<dyn Storage>,
        Arc::clone(&store) as Arc<dyn Oracle>,
    );
    s.core.sctx.set_connection_id(41);

    // 1. First parse on a fresh session loads global `sql_mode = ANSI_QUOTES` before parsing so
    // `"a"` is parsed as an identifier (`ColumnNameExpr`), not a string literal.
    crate::metrics::init();
    let parse_count = |sql_type: &str| -> u64 {
        let prefix =
            format!("tidb_session_parse_duration_seconds_count{{sql_type=\"{sql_type}\"}} ");
        tidb_metrics::gather_text()
            .lines()
            .find_map(|l| l.strip_prefix(&prefix)?.trim().parse::<u64>().ok())
            .unwrap_or(0)
    };
    let before_general = parse_count("general");
    let parsed = s
        .parse_bytes(b"SELECT \"a\" FROM t")
        .expect("parse with global ANSI_QUOTES");
    let ast::Stmt::Select(sel) = &parsed.output.stmts[0] else {
        panic!("expected SELECT stmt");
    };
    assert!(
        matches!(sel.fields.fields[0].expr, Some(ast::Expr::Column(_))),
        "expected ANSI_QUOTES identifier column, got {:?}",
        sel.fields.fields[0].expr
    );
    assert!(s.vars().duration_parse > 0);
    assert!(parse_count("general") > before_general);

    // 2. Internal session strips ModeNoBackslashEscapes in `parse_sql` (Go session.go:1394-1396)
    // and records parse duration under `sql_type="internal"`.
    s.vars_mut().in_restricted_sql = true;
    s.vars_mut().sql_mode |= tidb_base::mysql::ModeNoBackslashEscapes.0;
    let before_internal = parse_count("internal");
    let internal_parsed = s
        .parse_bytes(b"SELECT '\\''")
        .expect("internal session must ignore ModeNoBackslashEscapes");
    assert_eq!(internal_parsed.output.stmts.len(), 1);
    assert!(parse_count("internal") > before_internal);
    s.vars_mut().in_restricted_sql = false;

    // 3. Syntax error calls `rollback_on_error()`: rolls back a pending non-explicit txn
    // (`!in_txn()`) and appends the syntax error to StmtCtx when `!in_restricted_sql`.
    let pending_req = || tidb_sessiontxn::EnterNewTxnRequest {
        tp: tidb_sessiontxn::EnterNewTxnType::EnterNewTxnDefault,
        provider: None,
        txn_mode: String::new(),
        causal_consistency_only: false,
        stale_read_ts: 0,
    };
    s.core
        .txn_manager
        .enter_new_txn(&mut s.core.sctx, pending_req())
        .await
        .unwrap();
    assert!(!s.vars().in_txn());
    assert!(s.core.sctx.txn.valid_or_pending());
    let err = s.parse_bytes(b"SELECT FROM").err().expect("syntax error");
    assert_eq!(err.code(), 1064, "expected syntax error 1064, got {err}");
    assert!(
        !s.core.sctx.txn.valid_or_pending(),
        "syntax error in parse_bytes must call rollback_on_error() on pending non-explicit txn"
    );
    assert!(
        s.vars()
            .stmt_ctx()
            .get_warnings()
            .iter()
            .any(|w| w.err.code() == 1064),
        "syntax error must be recorded in StmtCtx when !in_restricted_sql"
    );

    // 4. Error from `load_common_global_variables_if_needed` returns before parsing with NO
    // rollback even when `!in_txn()` and a pending txn is present (Go session.go:1578-1580).
    let fail_load2 = Arc::new(AtomicBool::new(true));
    let mut s2 = Session::with_store(
        Dialect::MySQL,
        Box::new(CustomGlobal {
            sql_mode: String::new(),
            fail_load: Arc::clone(&fail_load2),
        }),
        Arc::clone(&store) as Arc<dyn Storage>,
        Arc::clone(&store) as Arc<dyn Oracle>,
    );
    s2.core
        .txn_manager
        .enter_new_txn(&mut s2.core.sctx, pending_req())
        .await
        .unwrap();
    assert!(!s2.vars().in_txn());
    assert!(s2.core.sctx.txn.valid_or_pending());
    let err = s2
        .parse_bytes(b"SELECT 1")
        .err()
        .expect("load error must fail parse_bytes");
    assert!(
        err.to_string()
            .contains("injected global sysvar load error"),
        "unexpected error: {err}"
    );
    assert!(
        s2.core.sctx.txn.valid_or_pending(),
        "load_common_global_variables_if_needed error must NOT call rollback_on_error()"
    );
}

#[tokio::test]
async fn d053_c1_set_global_instance_scope_and_privileges() {
    use tidb_base::mysql::PrivilegeType;
    use tidb_parser::auth::UserIdentity;
    use tidb_privilege::{
        DynamicPrivRecord, Handle as PrivHandle, MySQLPrivilege, UserPrivileges, UserRecord,
    };

    struct RestoreSlowThreshold(u64);
    impl Drop for RestoreSlowThreshold {
        fn drop(&mut self) {
            let v = self.0;
            tidb_base::config::update_global_config(|c| c.instance.slow_threshold = v);
        }
    }

    let orig = tidb_base::config::get_global_config()
        .instance
        .slow_threshold;
    let _guard = RestoreSlowThreshold(orig);

    let store = MockStore::new(100);
    let mut s = session(&store);
    s.set_domain_info_schema(join_info_schema());

    // 1. SET GLOBAL on an INSTANCE-scope variable executes through SetExecutor -> Session::set_global_sys_var.
    s.execute_stmt(
        parse("SET GLOBAL tidb_slow_log_threshold = 4321"),
        "SET GLOBAL tidb_slow_log_threshold = 4321",
    )
    .await
    .unwrap();
    assert_eq!(
        tidb_base::config::get_global_config()
            .instance
            .slow_threshold,
        4321
    );

    // 2. SET GLOBAL <instance_var> = DEFAULT resets to compiled-in default (300).
    s.execute_stmt(
        parse("SET GLOBAL tidb_slow_log_threshold = DEFAULT"),
        "SET GLOBAL tidb_slow_log_threshold = DEFAULT",
    )
    .await
    .unwrap();
    assert_eq!(
        tidb_base::config::get_global_config()
            .instance
            .slow_threshold,
        300
    );

    // 3. Legacy instance scope (`SET tidb_slow_log_threshold = 4322` with
    // `tidb_enable_legacy_instance_scope = ON`) promotes to global and appends ErrInstanceScope warning.
    s.execute_stmt(
        parse("SET tidb_slow_log_threshold = 4322"),
        "SET tidb_slow_log_threshold = 4322",
    )
    .await
    .unwrap();
    assert_eq!(
        tidb_base::config::get_global_config()
            .instance
            .slow_threshold,
        4322
    );
    assert!(
        s.vars()
            .stmt_ctx()
            .get_warnings()
            .iter()
            .any(|w| w.err.code() == 8142),
        "expected ErrInstanceScope (8142) warning, got {:?}",
        s.vars().stmt_ctx().get_warnings()
    );

    // 4. With `tidb_enable_legacy_instance_scope = OFF`, non-GLOBAL SET fails with ErrIncorrectGlobalLocalVar (1229).
    s.execute_stmt(
        parse("SET tidb_enable_legacy_instance_scope = OFF"),
        "SET tidb_enable_legacy_instance_scope = OFF",
    )
    .await
    .unwrap();
    let err = s
        .execute_stmt(
            parse("SET tidb_slow_log_threshold = 4323"),
            "SET tidb_slow_log_threshold = 4323",
        )
        .await
        .err()
        .expect("non-GLOBAL SET of INSTANCE var with legacy switch OFF must fail");
    assert_eq!(
        err.code(),
        1229,
        "expected ErrIncorrectGlobalLocalVar, got {err}"
    );

    // 5. Privilege check: unprivileged user is denied `SET GLOBAL <instance_var>` with 1227
    // (SUPER or SYSTEM_VARIABLES_ADMIN), and allowed once SYSTEM_VARIABLES_ADMIN is granted.
    let mut mp = MySQLPrivilege::new();
    mp.add_user(UserRecord::new("%", "u_nopriv", PrivilegeType(0)));
    mp.sort_all();
    let priv_handle = Arc::new(PrivHandle::new(mp));
    let pm = Arc::new(UserPrivileges::new(
        "u_nopriv",
        "%",
        Arc::clone(&priv_handle),
    ));
    s.set_privilege_manager(Some(pm));
    s.vars_mut().user = Some(UserIdentity {
        username: "u_nopriv".to_owned(),
        hostname: "127.0.0.1".to_owned(),
        current_user: false,
        auth_username: "u_nopriv".to_owned(),
        auth_hostname: "%".to_owned(),
        auth_plugin: String::new(),
    });
    let err = s
        .execute_stmt(
            parse("SET GLOBAL tidb_slow_log_threshold = 4324"),
            "SET GLOBAL tidb_slow_log_threshold = 4324",
        )
        .await
        .err()
        .expect("unprivileged SET GLOBAL must fail");
    assert_eq!(
        err.code(),
        1227,
        "expected ErrSpecificAccessDenied 1227, got {err}"
    );

    let mut mp2 = (*priv_handle.get()).clone();
    mp2.add_dynamic_priv(DynamicPrivRecord::new(
        "u_nopriv",
        "%",
        "SYSTEM_VARIABLES_ADMIN",
        false,
    ));
    mp2.sort_all();
    priv_handle.replace(mp2);
    s.execute_stmt(
        parse("SET GLOBAL tidb_slow_log_threshold = 4324"),
        "SET GLOBAL tidb_slow_log_threshold = 4324",
    )
    .await
    .unwrap();
    assert_eq!(
        tidb_base::config::get_global_config()
            .instance
            .slow_threshold,
        4324
    );

    // 6. Non-instance SET GLOBAL and excluded ScopeInstance vars are refused with 1235,
    // while read-only ScopeInstance returns 1238 and unknown global sysvar returns Go's 1193.
    for sql in [
        "SET GLOBAL max_allowed_packet = 67108864",
        "SET GLOBAL tidb_enable_ddl = OFF",
        "SET GLOBAL tidb_service_scope = 'background'",
    ] {
        let err = s
            .execute_stmt(parse(sql), sql)
            .await
            .err()
            .expect("non-instance / excluded SET GLOBAL must fail");
        assert_eq!(err.code(), 1235, "{sql}: {err}");
        assert_eq!(tidb_base::blocked::blocked_by(&err), None, "{sql}: {err}");
    }
    let err = s
        .execute_stmt(
            parse("SET GLOBAL tidb_config = 'x'"),
            "SET GLOBAL tidb_config = 'x'",
        )
        .await
        .err()
        .expect("read-only ScopeInstance var must fail with 1238");
    assert_eq!(
        err.code(),
        1238,
        "expected 1238 for read-only ScopeInstance, got {err}"
    );
    let err = s
        .execute_stmt(
            parse("SET GLOBAL no_such_d053_sysvar = 1"),
            "SET GLOBAL no_such_d053_sysvar = 1",
        )
        .await
        .err()
        .expect("unknown SET GLOBAL var must fail with 1193");
    assert_eq!(
        err.code(),
        1193,
        "expected 1193 for unknown SET GLOBAL var, got {err}"
    );
}

#[tokio::test]
async fn d053_c1_advisory_lock_release_zero_and_acquire_blocked() {
    let store = MockStore::new(100);
    let mut s = session(&store);
    s.set_domain_info_schema(join_info_schema());

    async fn query_i64(s: &mut Session, sql: &str) -> Result<i64, tidb_base::Error> {
        let mut rs = s
            .execute_stmt(parse(sql), sql)
            .await?
            .expect("SELECT must return a RecordSet");
        let mut chk = rs.new_chunk()?;
        rs.next(s, &mut chk).await?;
        let val = chk.get_row(0).get_int64(0);
        rs.close(s).await?;
        Ok(val)
    }

    // RELEASE_LOCK and RELEASE_ALL_LOCKS return 0 on the read-only node (session never holds a lock).
    assert_eq!(
        query_i64(&mut s, "SELECT RELEASE_LOCK('k')").await.unwrap(),
        0
    );
    assert_eq!(
        query_i64(&mut s, "SELECT RELEASE_ALL_LOCKS()")
            .await
            .unwrap(),
        0
    );

    // GET_LOCK, IS_FREE_LOCK, and IS_USED_LOCK stay permanently refused with 1235 (`blocked-by:X`).
    for sql in [
        "SELECT GET_LOCK('k', 0)",
        "SELECT IS_FREE_LOCK('k')",
        "SELECT IS_USED_LOCK('k')",
    ] {
        let err = query_i64(&mut s, sql).await.unwrap_err();
        assert_eq!(
            tidb_base::blocked::blocked_by(&err),
            Some("X"),
            "{sql} must return blocked-by:X, got {err}"
        );
        assert_eq!(err.code(), 1235, "{sql} must return 1235, got {err}");
    }

    assert!(!s.release_advisory_lock("k"));
    assert_eq!(s.release_all_advisory_locks(), 0);
    s.close();
}

#[test]
fn d053_c1_last_insert_id_and_session_accessors() {
    let store = MockStore::new(100);
    let mut s = session(&store);

    // LastInsertID falls back to StmtCtx.insert_id when LastInsertID == 0 (Go session.go:355-360).
    s.vars().stmt_ctx().set_last_insert_id(0);
    s.vars_mut().stmt_ctx_mut().insert_id = 77;
    assert_eq!(s.last_insert_id(), 77);
    s.vars().stmt_ctx().set_last_insert_id(99);
    assert_eq!(s.last_insert_id(), 99);

    s.set_port("54321");
    assert_eq!(s.vars().port, "54321");
    s.set_compression_algorithm(2);
    assert_eq!(s.vars().compression_algorithm, 2);
    s.set_compression_level(6);
    assert_eq!(s.vars().compression_level, 6);
    s.set_tls_state(None);
    assert!(s.vars().tls_connection_state.is_none());
    assert!(!s.is_ddl_owner());
    assert_eq!(crate::session::get_db_names(s.vars()), vec![String::new()]);
}

#[tokio::test]
async fn d0916_do_stmt_executes_side_effects_aggs_and_subqueries_without_result_set() {
    let store = MockStore::new(100);
    let mut s = session(&store);

    let query_scalar = |s: &mut Session, sql: &str| {
        let mut rs = block_on(s.execute_stmt(parse(sql), sql))
            .unwrap_or_else(|e| panic!("{sql}: {e}"))
            .expect("record set");
        let rows = drain_text(s, &mut rs);
        block_on(rs.close(s)).unwrap();
        rows[0][0].clone()
    };

    // 1. DO evaluates multiple expressions with side effects and returns no result set.
    let rs = s
        .execute_stmt(
            parse("DO 1, @a := 42, @b := @a + 8"),
            "DO 1, @a := 42, @b := @a + 8",
        )
        .await
        .expect("DO with user vars");
    assert!(rs.is_none(), "DO must return no result set");
    assert_eq!(query_scalar(&mut s, "SELECT @a"), "42");
    assert_eq!(query_scalar(&mut s, "SELECT @b"), "50");

    // 2. DO with aggregate functions (PlanBuilder.buildDo agg path).
    let rs = s
        .execute_stmt(parse("DO COUNT(1), SUM(10)"), "DO COUNT(1), SUM(10)")
        .await
        .expect("DO with aggregates");
    assert!(rs.is_none());

    // 3. DO with scalar subquery.
    let rs = s
        .execute_stmt(parse("DO (SELECT 7)"), "DO (SELECT 7)")
        .await
        .expect("DO with subquery");
    assert!(rs.is_none());

    // 4. Prepared DO statement (`PREPARE ... FROM 'DO ...'`).
    assert!(
        s.execute_stmt(
            parse("PREPARE p_do FROM 'DO @p_out := ?'"),
            "PREPARE p_do FROM 'DO @p_out := ?'",
        )
        .await
        .expect("PREPARE DO")
        .is_none()
    );
    assert!(
        s.execute_stmt(parse("SET @p_in = 99"), "SET @p_in = 99")
            .await
            .expect("SET @p_in")
            .is_none()
    );
    assert!(
        s.execute_stmt(
            parse("EXECUTE p_do USING @p_in"),
            "EXECUTE p_do USING @p_in",
        )
        .await
        .expect("EXECUTE DO")
        .is_none()
    );
    assert_eq!(query_scalar(&mut s, "SELECT @p_out"), "99");

    // 5. DO inside an explicit read-only transaction succeeds.
    assert!(
        s.execute_stmt(parse("BEGIN"), "BEGIN")
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        s.execute_stmt(parse("DO @in_txn := 123"), "DO @in_txn := 123")
            .await
            .expect("DO in txn")
            .is_none()
    );
    assert!(
        s.execute_stmt(parse("COMMIT"), "COMMIT")
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(query_scalar(&mut s, "SELECT @in_txn"), "123");

    // 6. SELECT ... INTO OUTFILE is tagged blocked-by:D09.15 (write path), not D09.16.
    let err = s
        .execute_stmt(
            parse("SELECT 1 INTO OUTFILE '/tmp/d0916_not_supported.out'"),
            "SELECT 1 INTO OUTFILE '/tmp/d0916_not_supported.out'",
        )
        .await
        .err()
        .expect("SELECT INTO OUTFILE must be blocked");
    assert_eq!(tidb_base::blocked::blocked_by(&err), Some("D09.15"));
}

#[tokio::test]
async fn d0916_explain_for_connection_end_to_end_matches_go() {
    use std::collections::HashMap;
    use tidb_base::mysql::{PrivilegeType, SuperPriv};
    use tidb_parser::auth::UserIdentity;
    use tidb_privilege::{Handle as PrivHandle, MySQLPrivilege, UserPrivileges, UserRecord};
    use tidb_sessionctx::session_mgr::{ProcessInfo, ProcessInfoSlot, SessionManager};

    struct MapSessionManager {
        slots: parking_lot::Mutex<HashMap<u64, Arc<ProcessInfoSlot>>>,
    }
    impl MapSessionManager {
        fn new() -> Self {
            Self {
                slots: parking_lot::Mutex::new(HashMap::new()),
            }
        }
        fn register(&self, id: u64, slot: Arc<ProcessInfoSlot>) {
            self.slots.lock().insert(id, slot);
        }
    }
    impl SessionManager for MapSessionManager {
        fn show_process_list(&self) -> HashMap<u64, Arc<ProcessInfo>> {
            self.slots
                .lock()
                .iter()
                .filter_map(|(&id, slot)| slot.load_full().map(|pi| (id, pi)))
                .collect()
        }
        fn get_process_info(&self, id: u64) -> Option<Arc<ProcessInfo>> {
            self.slots.lock().get(&id).and_then(|s| s.load_full())
        }
        fn kill(&self, _: u64, _: bool, _: bool, _: bool) {}
        fn kill_all_connections(&self) {}
        fn server_id(&self) -> u64 {
            1
        }
    }

    let mut mp = MySQLPrivilege::new();
    mp.add_user(UserRecord::new("%", "alice", PrivilegeType(0)));
    mp.add_user(UserRecord::new("%", "bob", PrivilegeType(0)));
    mp.add_user(UserRecord::new("%", "admin", SuperPriv));
    mp.sort_all();
    let priv_handle = Arc::new(PrivHandle::new(mp));

    let store = MockStore::new(100);
    let sm = Arc::new(MapSessionManager::new());

    let make_session = |conn_id: u64, user: &str| {
        let mut s = session(&store);
        s.vars_mut().connection_id = conn_id;
        s.vars_mut().user = Some(UserIdentity {
            username: user.to_owned(),
            hostname: "127.0.0.1".to_owned(),
            auth_username: user.to_owned(),
            auth_hostname: "%".to_owned(),
            ..Default::default()
        });
        s.set_privilege_manager(Some(Arc::new(UserPrivileges::new(
            user,
            "%",
            Arc::clone(&priv_handle),
        ))));
        s.set_session_manager(Some(Arc::clone(&sm) as Arc<dyn SessionManager>));
        s
    };

    let query_scalar = |s: &mut Session, sql: &str| {
        let mut rs = block_on(s.execute_stmt(parse(sql), sql))
            .unwrap_or_else(|e| panic!("{sql}: {e}"))
            .expect("record set");
        let rows = drain_text(s, &mut rs);
        block_on(rs.close(s)).unwrap();
        rows[0][0].clone()
    };

    let mut target = make_session(101, "alice");
    let target_slot = Arc::new(ProcessInfoSlot::empty());
    target.set_process_info_slot(Arc::clone(&target_slot));
    sm.register(101, Arc::clone(&target_slot));

    let mut observer = make_session(102, "alice");

    // 1. Unknown connection ID returns ErrNoSuchThread (1094).
    let err = observer
        .execute_stmt(
            parse("EXPLAIN FOR CONNECTION 9999"),
            "EXPLAIN FOR CONNECTION 9999",
        )
        .await
        .err()
        .expect("unknown connection must error");
    assert_eq!(
        tidb_base::terror::to_sql_error(&err).code,
        tidb_base::errno::ErrNoSuchThread
    );

    // 2. Idle connection with no prior plan returns empty Explain (0-col schema -> no RecordSet).
    target.set_process_info(
        "",
        std::time::SystemTime::now(),
        tidb_base::mysql::ComSleep,
        0,
    );
    let rs = observer
        .execute_stmt(
            parse("EXPLAIN FOR CONNECTION 101"),
            "EXPLAIN FOR CONNECTION 101",
        )
        .await
        .expect("idle connection EXPLAIN FOR CONNECTION");
    assert!(rs.is_none(), "idle Explain has 0-col schema (no RecordSet)");

    // 2b. The same without autocommit (a pessimistic transaction): Go runs it as well.
    observer
        .vars_mut()
        .set_system_var("autocommit", "0")
        .unwrap();
    let rs = observer
        .execute_stmt(
            parse("EXPLAIN FOR CONNECTION 101"),
            "EXPLAIN FOR CONNECTION 101",
        )
        .await
        .expect("idle connection EXPLAIN FOR CONNECTION with autocommit = 0");
    assert!(rs.is_none(), "idle Explain has 0-col schema (no RecordSet)");
    observer
        .vars_mut()
        .set_system_var("autocommit", "1")
        .unwrap();

    // 3. Target runs SELECT 1 + 2, then transitions to ComSleep: ProcessInfo keeps the last plan.
    assert_eq!(query_scalar(&mut target, "SELECT 1 + 2"), "3");
    target.set_process_info(
        "",
        std::time::SystemTime::now(),
        tidb_base::mysql::ComSleep,
        0,
    );

    // 3a. Default format ('row') from observer (same user) returns plan + runtime stats columns.
    let mut rs = observer
        .execute_stmt(
            parse("EXPLAIN FOR CONNECTION 101"),
            "EXPLAIN FOR CONNECTION 101",
        )
        .await
        .expect("EXPLAIN FOR CONNECTION 101")
        .expect("record set");
    let col_names: Vec<String> = rs
        .fields(&observer)
        .unwrap()
        .iter()
        .map(|f| f.column_name.o.clone())
        .collect();
    assert_eq!(
        col_names,
        vec![
            "id",
            "estRows",
            "actRows",
            "task",
            "access object",
            "execution info",
            "operator info",
            "memory",
            "disk",
        ]
    );
    let rows = drain_text(&mut observer, &mut rs);
    rs.close(&mut observer).await.unwrap();
    assert!(!rows.is_empty(), "expected plan rows for SELECT 1 + 2");
    assert!(
        rows[0][0].contains("Projection"),
        "expected Projection operator, got {:?}",
        rows[0]
    );

    // 3b. FORMAT = 'verbose' includes estCost.
    let mut rs = observer
        .execute_stmt(
            parse("EXPLAIN FORMAT = 'verbose' FOR CONNECTION 101"),
            "EXPLAIN FORMAT = 'verbose' FOR CONNECTION 101",
        )
        .await
        .expect("EXPLAIN FORMAT='verbose' FOR CONNECTION 101")
        .expect("record set");
    let col_names: Vec<String> = rs
        .fields(&observer)
        .unwrap()
        .iter()
        .map(|f| f.column_name.o.clone())
        .collect();
    assert!(
        col_names.contains(&"estCost".to_owned()),
        "got {col_names:?}"
    );
    let rows = drain_text(&mut observer, &mut rs);
    rs.close(&mut observer).await.unwrap();
    assert!(!rows.is_empty());

    // 3c. FORMAT = 'dot' returns dot contents.
    let mut rs = observer
        .execute_stmt(
            parse("EXPLAIN FORMAT = dot FOR CONNECTION 101"),
            "EXPLAIN FORMAT = dot FOR CONNECTION 101",
        )
        .await
        .expect("EXPLAIN FORMAT=dot FOR CONNECTION 101")
        .expect("record set");
    let col_names: Vec<String> = rs
        .fields(&observer)
        .unwrap()
        .iter()
        .map(|f| f.column_name.o.clone())
        .collect();
    assert_eq!(col_names, vec!["dot contents"]);
    let rows = drain_text(&mut observer, &mut rs);
    rs.close(&mut observer).await.unwrap();
    assert_eq!(rows.len(), 1);
    assert!(rows[0][0].contains("digraph"), "got {:?}", rows[0]);

    // 3d. FORMAT = 'true_card_cost' without ANALYZE returns Go's error.
    let err = observer
        .execute_stmt(
            parse("EXPLAIN FORMAT = 'true_card_cost' FOR CONNECTION 101"),
            "EXPLAIN FORMAT = 'true_card_cost' FOR CONNECTION 101",
        )
        .await
        .err()
        .expect("true_card_cost without analyze must error");
    assert!(
        err.to_string().contains("cannot work without 'analyze'"),
        "unexpected error: {err}"
    );

    // 3e. Unknown format returns Go's 'is not supported now' error.
    let err = observer
        .execute_stmt(
            parse("EXPLAIN FORMAT = 'bogus' FOR CONNECTION 101"),
            "EXPLAIN FORMAT = 'bogus' FOR CONNECTION 101",
        )
        .await
        .err()
        .expect("invalid format must error");
    assert!(
        err.to_string().contains("is not supported now"),
        "unexpected error: {err}"
    );

    // 3f. Go keeps the Execute plan of a text EXECUTE: the rows are those of the plan inside, and
    //     an Execute plan has no dot or binary form. Plans without an operator ID (SET, USE,
    //     PREPARE, ...) have no row. Every expected value was read from Go v8.5.8.
    let mut explain_target = |format: &str| {
        let sql = format!("EXPLAIN FORMAT = '{format}' FOR CONNECTION 101");
        let mut rs = block_on(observer.execute_stmt(parse(&sql), &sql))
            .unwrap_or_else(|e| panic!("{sql}: {e}"))
            .expect("record set");
        let names: Vec<String> = rs
            .fields(&observer)
            .unwrap()
            .iter()
            .map(|f| f.column_name.o.clone())
            .collect();
        let mut rows = drain_text(&mut observer, &mut rs);
        block_on(rs.close(&mut observer)).unwrap();
        // The run time of the operator differs from run to run.
        if let Some(i) = names.iter().position(|n| n == "execution info") {
            rows.iter_mut().for_each(|r| drop(r.remove(i)));
        }
        rows
    };
    // As the connection sets it: without it every statement would look finished (ComSleep).
    target.set_command_value(tidb_base::mysql::ComQuery);
    // EXECUTE needs an information schema with a version.
    target.set_domain_info_schema(sbtest_info_schema());
    let run_target = |target: &mut Session, sql: &str| {
        if let Some(mut rs) =
            block_on(target.execute_stmt(parse(sql), sql)).unwrap_or_else(|e| panic!("{sql}: {e}"))
        {
            drain_text(target, &mut rs);
            block_on(rs.close(target)).unwrap();
        }
        target.set_process_info(
            "",
            std::time::SystemTime::now(),
            tidb_base::mysql::ComSleep,
            0,
        );
    };
    run_target(&mut target, "PREPARE s FROM 'SELECT ? + 2'");
    run_target(&mut target, "SET @p = 1");
    run_target(&mut target, "EXECUTE s USING @p");
    for format in ["row", "brief", "plan_cache"] {
        assert_eq!(
            explain_target(format),
            [
                [
                    "Projection_3",
                    "1.00",
                    "1",
                    "root",
                    "",
                    "plus(1, 2)->Column#1",
                    "N/A",
                    "N/A"
                ],
                [
                    "└─TableDual_4",
                    "1.00",
                    "1",
                    "root",
                    "",
                    "rows:1",
                    "N/A",
                    "N/A"
                ],
            ],
            "{format}"
        );
    }
    assert!(explain_target("dot").is_empty());
    assert_eq!(explain_target("binary"), vec![vec![String::new()]]);
    let json = explain_target("tidb_json");
    assert!(json[0][0].contains("\"id\": \"Projection_3\""), "{json:?}");

    // The plan of the last statement that had one stays after a failed statement, but the
    // parameters are gone: only the rows kept for the `row` format still show them.
    let sql = "SELECT * FROM nosuch";
    assert!(block_on(target.execute_stmt(parse(sql), sql)).is_err());
    target.set_process_info(
        "",
        std::time::SystemTime::now(),
        tidb_base::mysql::ComSleep,
        0,
    );
    assert_eq!(explain_target("row")[0][5], "plus(1, 2)->Column#1");
    assert_eq!(explain_target("brief")[0][5], "plus(?, 2)->Column#1");

    for sql in [
        "SET @p = 2",
        "PREPARE s2 FROM 'SELECT 1'",
        "DEALLOCATE PREPARE s2",
        "BEGIN",
        "COMMIT",
    ] {
        run_target(&mut target, sql);
        for format in ["row", "brief", "dot"] {
            let rows = explain_target(format);
            assert!(rows.is_empty(), "{sql} {format}: {rows:?}");
        }
        assert_eq!(
            explain_target("tidb_json"),
            vec![vec!["null\n".to_owned()]],
            "{sql}"
        );
    }

    // 4. Target runs EXPLAIN ANALYZE SELECT 10 + 20: SetProcessInfo unwraps TargetPlan so
    //    EXPLAIN FOR CONNECTION explains the inner Projection plan.
    {
        let mut rs = target
            .execute_stmt(
                parse("EXPLAIN ANALYZE SELECT 10 + 20"),
                "EXPLAIN ANALYZE SELECT 10 + 20",
            )
            .await
            .expect("EXPLAIN ANALYZE")
            .expect("record set");
        let _ = drain_text(&mut target, &mut rs);
        rs.close(&mut target).await.unwrap();
    }
    target.set_process_info(
        "",
        std::time::SystemTime::now(),
        tidb_base::mysql::ComSleep,
        0,
    );
    let mut rs = observer
        .execute_stmt(
            parse("EXPLAIN FOR CONNECTION 101"),
            "EXPLAIN FOR CONNECTION 101",
        )
        .await
        .expect("EXPLAIN FOR CONNECTION after EXPLAIN ANALYZE")
        .expect("record set");
    let rows = drain_text(&mut observer, &mut rs);
    rs.close(&mut observer).await.unwrap();
    assert!(!rows.is_empty());
    assert!(
        rows[0][0].contains("Projection"),
        "expected unwrapped Projection plan, got {:?}",
        rows[0]
    );

    // 5. Same connection explaining itself works (RuntimeStatsColl is not reset for reuse).
    let mut rs = target
        .execute_stmt(
            parse("EXPLAIN FOR CONNECTION 101"),
            "EXPLAIN FOR CONNECTION 101",
        )
        .await
        .expect("self EXPLAIN FOR CONNECTION")
        .expect("record set");
    let rows = drain_text(&mut target, &mut rs);
    rs.close(&mut target).await.unwrap();
    assert!(!rows.is_empty());

    // 6. Refresh target's last plan, then check cross-user privileges:
    //    different user without SUPER fails with ErrAccessDenied; user with SUPER succeeds.
    assert_eq!(query_scalar(&mut target, "SELECT 100 + 200"), "300");
    target.set_process_info(
        "",
        std::time::SystemTime::now(),
        tidb_base::mysql::ComSleep,
        0,
    );

    let mut bob = make_session(103, "bob");
    let err = bob
        .execute_stmt(
            parse("EXPLAIN FOR CONNECTION 101"),
            "EXPLAIN FOR CONNECTION 101",
        )
        .await
        .err()
        .expect("other user without SUPER must be denied");
    assert_eq!(
        tidb_base::terror::to_sql_error(&err).code,
        tidb_base::errno::ErrAccessDenied
    );

    let mut admin = make_session(104, "admin");
    let mut rs = admin
        .execute_stmt(
            parse("EXPLAIN FOR CONNECTION 101"),
            "EXPLAIN FOR CONNECTION 101",
        )
        .await
        .expect("SUPER user must be allowed to EXPLAIN FOR CONNECTION of another user")
        .expect("record set");
    let rows = drain_text(&mut admin, &mut rs);
    rs.close(&mut admin).await.unwrap();
    assert!(!rows.is_empty());
}

/// D02.1 M1 end-to-end session regression:
/// 1. `SET tidb_cloud_storage_uri = 's3://...?access-key=...&secret-access-key=...'` fails on the
///    new stack with error 1229 (GLOBAL-only variable), and even on this error path ProcessInfo,
///    `PrevStmt`, and `statements_summary` record Go's redacted `SecureText()` with no secret keys.
/// 2. Ordinary session-scope `SET` records Go's restored text in ProcessInfo and `PrevStmt`.
#[test]
fn d021_set_stmt_redacts_cloud_storage_uri_on_error_and_restores_ordinary_set() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let _enter = rt.enter();
    let store = MockStore::new(10);
    let mut s = session(&store);
    s.set_domain_info_schema(sbtest_info_schema());
    s.load_common_global_variables_if_needed().unwrap();
    // Unique schema isolates this test's rows in the process-wide statements_summary.
    s.vars_mut().current_db = "D021SetSecureTextTest".to_owned();
    s.core.sctx.vars.user = Some(tidb_parser::auth::UserIdentity {
        username: "root".to_owned(),
        hostname: "%".to_owned(),
        ..Default::default()
    });

    let secret_sql = "SET tidb_cloud_storage_uri = 's3://bucket/path?access-key=AKIAE2EKEY&secret-access-key=SUPERSECRETKEY&region=us-east-1'";
    let expected_redacted = "SET @@SESSION.`tidb_cloud_storage_uri`=s3://bucket/path?access-key=xxxxxx&region=us-east-1&secret-access-key=xxxxxx";
    let err = rt
        .block_on(s.execute_stmt(parse(secret_sql), secret_sql))
        .err()
        .expect("session-scope SET of GLOBAL-only tidb_cloud_storage_uri must error 1229");
    assert_eq!(
        tidb_base::terror::to_sql_error(&err).code,
        tidb_base::errno::ErrGlobalVariable,
        "unexpected error: {err}"
    );

    // 1. ProcessInfo must contain the redacted restored SQL, never raw keys.
    let pi = s.core().show_process_info().expect("process info");
    assert_eq!(pi.info, expected_redacted);
    assert!(!pi.info.contains("AKIAE2EKEY") && !pi.info.contains("SUPERSECRETKEY"));

    // 2. PrevStmt (updated on error path by finish_execute_stmt -> update_prev_stmt) must be redacted.
    let prev = String::from_utf8(tidb_sessionctx::variable::lazy_text::LazyStmtText::string(
        s.vars_mut().prev_stmt.as_mut(),
    ))
    .unwrap();
    assert_eq!(prev, expected_redacted);
    assert!(!prev.contains("AKIAE2EKEY") && !prev.contains("SUPERSECRETKEY"));

    // 3. Statement summary (recorded on error path by finish_execute_stmt -> summary_stmt) must
    //    never contain raw keys and must store the redacted restored SQL as QUERY_SAMPLE_TEXT.
    let q_summary = "SELECT QUERY_SAMPLE_TEXT FROM information_schema.statements_summary \
                     WHERE SCHEMA_NAME = 'd021setsecuretexttest'";
    let mut rs = rt
        .block_on(s.execute_stmt(parse(q_summary), q_summary))
        .expect("query statements_summary")
        .expect("record set");
    let rows = drain_text(&mut s, &mut rs);
    rt.block_on(rs.close(&mut s)).unwrap();
    let sample_sql = rows
        .iter()
        .find_map(|r| {
            r.first()
                .filter(|txt| txt.contains("tidb_cloud_storage_uri"))
        })
        .unwrap_or_else(|| {
            panic!("failed SET tidb_cloud_storage_uri not found in statements_summary: {rows:?}")
        });
    assert_eq!(sample_sql, expected_redacted);
    assert!(!sample_sql.contains("AKIAE2EKEY") && !sample_sql.contains("SUPERSECRETKEY"));

    // 4. Ordinary SET records restored text in ProcessInfo and PrevStmt, matching Go.
    let plain_sql = "SET sql_mode = 'STRICT_TRANS_TABLES'";
    let expected_plain = "SET @@SESSION.`sql_mode`=_UTF8MB4'STRICT_TRANS_TABLES'";
    let res = rt
        .block_on(s.execute_stmt(parse(plain_sql), plain_sql))
        .expect("ordinary SET must succeed");
    assert!(res.is_none());
    let pi_plain = s.core().show_process_info().expect("process info");
    assert_eq!(pi_plain.info, expected_plain);
    let prev_plain = String::from_utf8(tidb_sessionctx::variable::lazy_text::LazyStmtText::string(
        s.vars_mut().prev_stmt.as_mut(),
    ))
    .unwrap();
    assert_eq!(prev_plain, expected_plain);
}

/// PR-a (`#658`): verifies `load_stmt_tables_into` fast path, precomputed `PlanCacheStmt`
/// targets, and every invalidation / fallback boundary:
/// 1. Prepared `EXECUTE` without `stmt_db` resolves against live `USE db1` / `USE db2`.
/// 2. DDL schema version bump updates pinned `TableRef` on repeated `EXECUTE`.
/// 3. `CachedTableImpl` pins cleanly and releases its `Arc` immediately on `stmt_pinned.clear()`.
/// 4. SQL View falls through the single-table fast path to recursive BFS, lazily builds
///    `ParseOptions` honoring live `sql_mode`, preloads inner tables when authorized, and
///    respects R29/R30 privilege denial without preloading inner tables.
/// 5. Local temporary table shadows the base table on repeated `EXECUTE` and disappears after drop.
#[test]
fn pr_a_load_stmt_tables_invalidation_matrix() {
    use tidb_infoschema::infoschema_v2::TableItem;
    use tidb_infoschema::tables::table_from_meta;
    use tidb_model::{
        ColumnInfo, DBInfo, StatePublic, TableCacheStatusEnable, TableInfo, TempTableLocal,
        ViewInfo,
    };
    use tidb_parser::ast;
    use tidb_parser::auth::{RoleIdentity, UserIdentity};
    use tidb_parser::model::{AlgorithmUndefined, CIStr, SecurityDefiner};
    use tidb_planner::core::plan_cache_utils::{InfoSchemaLookup as _, SessionExtendedLookup};
    use tidb_privilege::PrivilegeManager;

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();

    let make_col = |id: i64, name: &str| {
        Arc::new(ColumnInfo {
            id,
            name: CIStr::new(name),
            offset: 0,
            state: StatePublic,
            field_type: tidb_types::field_type::new_field_type(tidb_base::mysql::TypeLong),
            ..Default::default()
        })
    };
    let make_tbl_info = |dbid: i64, id: i64, name: &str, rev: u64| {
        Arc::new(TableInfo {
            id,
            dbid,
            name: CIStr::new(name),
            revision: rev,
            state: StatePublic,
            columns: Some(vec![make_col(1, "a")]),
            ..Default::default()
        })
    };

    let data = tidb_infoschema::new_data();
    let db1 = DBInfo {
        id: 1,
        name: CIStr::new("db1"),
        charset: "utf8mb4".into(),
        collate: "utf8mb4_bin".into(),
        state: StatePublic,
        ..Default::default()
    };
    let db2 = DBInfo {
        id: 2,
        name: CIStr::new("db2"),
        charset: "utf8mb4".into(),
        collate: "utf8mb4_bin".into(),
        state: StatePublic,
        ..Default::default()
    };
    let mut b = tidb_infoschema::new_builder(None, None, Arc::clone(&data));
    rt.block_on(b.init_with_db_infos(vec![db1.clone(), db2.clone()], vec![], vec![], 1))
        .unwrap();

    let add_tbl = |db: &DBInfo, info: Arc<TableInfo>, ver: i64| {
        let tbl = table_from_meta(
            tidb_infoschema::autoid::new_allocators_from_tbl_info(None, db.id, &info),
            Arc::clone(&info),
        )
        .unwrap();
        data.add(
            TableItem {
                db_name: db.name.clone(),
                db_id: db.id,
                table_name: info.name.clone(),
                table_id: info.id,
                schema_version: ver,
                tomb: false,
            },
            tbl,
        );
    };

    add_tbl(&db1, make_tbl_info(1, 101, "t", 1), 1);
    add_tbl(&db2, make_tbl_info(2, 201, "t", 1), 1);
    add_tbl(&db1, make_tbl_info(1, 102, "inner_t", 1), 1);

    // Cached table (`ALTER TABLE ... CACHE`).
    let cached_info = Arc::new(TableInfo {
        id: 103,
        dbid: 1,
        name: CIStr::new("cached_t"),
        state: StatePublic,
        table_cache_status_type: TableCacheStatusEnable,
        columns: Some(vec![make_col(1, "a")]),
        ..Default::default()
    });
    add_tbl(&db1, cached_info, 1);

    // SQL View referencing `inner_t` using double-quoted identifier (requires ANSI_QUOTES
    // in lazy `ParseOptions` to parse cleanly when `sql_mode = 'ANSI_QUOTES'`).
    let view_info = Arc::new(TableInfo {
        id: 104,
        dbid: 1,
        name: CIStr::new("v_ansi"),
        state: StatePublic,
        columns: Some(vec![make_col(1, "a")]),
        view: Some(Box::new(ViewInfo {
            algorithm: AlgorithmUndefined,
            security: SecurityDefiner,
            select_stmt: "SELECT \"a\" FROM \"db1\".\"inner_t\"".to_owned(),
            ..Default::default()
        })),
        ..Default::default()
    });
    add_tbl(&db1, view_info, 1);

    let is_v1 = Arc::new(rt.block_on(b.build(1)));
    let store = MockStore::new(10);
    let mut s = sbtest_session(&store);
    s.set_domain_info_schema(Arc::clone(&is_v1));

    // Helper: register a prepared statement with precomputed `preload_tables` as PREPARE does.
    let register_prep = |s: &mut Session, id: u32, sql: &str, stmt_db: &str| {
        let parsed = parse(sql);
        let preload_tables =
            tidb_planner::core::plan_cache_utils::extract_preload_tables(&parsed, stmt_db);
        let ps = tidb_planner::core::plan_cache_utils::PlanCacheStmt {
            prepared_ast: tidb_planner::core::plan_cache_utils::Prepared {
                stmt: Box::new(parsed),
                stmt_type: "Select".to_owned(),
            },
            stmt_db: stmt_db.to_owned(),
            preload_tables: Some(preload_tables),
            ..Default::default()
        };
        s.vars_mut()
            .add_prepared_stmt(id, Arc::new(parking_lot::Mutex::new(ps)))
            .unwrap();
    };
    let exec_stmt = |s: &Session, id: u32| {
        ast::Stmt::Execute(Box::new(ast::ExecuteStmt {
            prep_stmt: Some(s.vars().get_prepared_stmt_by_id(id).unwrap()),
            prep_stmt_id: id,
            ..Default::default()
        }))
    };

    // 1. Prepared without default DB (`stmt_db = ""`): USE db1 vs USE db2 resolves live DB.
    register_prep(&mut s, 1, "SELECT a FROM t", "");
    s.vars_mut().current_db = "db1".to_owned();
    rt.block_on(crate::session::load_stmt_tables(
        s.sctx(),
        &exec_stmt(&s, 1),
    ))
    .unwrap();
    {
        let pinned = s
            .sctx()
            .stmt_pinned
            .lock()
            .for_version(1)
            .expect("db1.t pinned");
        assert_eq!(pinned.get_by_name("db1", "t").unwrap().meta().id, 101);
    }
    s.sctx().stmt_pinned.lock().clear();

    s.vars_mut().current_db = "db2".to_owned();
    rt.block_on(crate::session::load_stmt_tables(
        s.sctx(),
        &exec_stmt(&s, 1),
    ))
    .unwrap();
    {
        let pinned = s
            .sctx()
            .stmt_pinned
            .lock()
            .for_version(1)
            .expect("db2.t pinned");
        assert_eq!(pinned.get_by_name("db2", "t").unwrap().meta().id, 201);
    }
    s.sctx().stmt_pinned.lock().clear();

    // 2. DDL schema version bump: repeated EXECUTE sees rev=2 on is_v2.
    let mut b2 = tidb_infoschema::new_builder(None, None, Arc::clone(&data));
    rt.block_on(b2.init_with_db_infos(vec![db1.clone(), db2.clone()], vec![], vec![], 2))
        .unwrap();
    add_tbl(&db1, make_tbl_info(1, 101, "t", 2), 2);
    add_tbl(&db2, make_tbl_info(2, 201, "t", 1), 2);
    add_tbl(&db1, make_tbl_info(1, 102, "inner_t", 1), 2);
    let cached_info_v2 = Arc::new(TableInfo {
        id: 103,
        dbid: 1,
        name: CIStr::new("cached_t"),
        state: StatePublic,
        table_cache_status_type: TableCacheStatusEnable,
        columns: Some(vec![make_col(1, "a")]),
        ..Default::default()
    });
    add_tbl(&db1, cached_info_v2, 2);
    let view_info_v2 = Arc::new(TableInfo {
        id: 104,
        dbid: 1,
        name: CIStr::new("v_ansi"),
        state: StatePublic,
        columns: Some(vec![make_col(1, "a")]),
        view: Some(Box::new(ViewInfo {
            algorithm: AlgorithmUndefined,
            security: SecurityDefiner,
            select_stmt: "SELECT \"a\" FROM \"db1\".\"inner_t\"".to_owned(),
            ..Default::default()
        })),
        ..Default::default()
    });
    add_tbl(&db1, view_info_v2, 2);
    let is_v2 = Arc::new(rt.block_on(b2.build(2)));
    s.set_domain_info_schema(Arc::clone(&is_v2));
    s.vars_mut().current_db = "db1".to_owned();
    rt.block_on(crate::session::load_stmt_tables(
        s.sctx(),
        &exec_stmt(&s, 1),
    ))
    .unwrap();
    {
        let pinned = s
            .sctx()
            .stmt_pinned
            .lock()
            .for_version(2)
            .expect("db1.t v2 pinned");
        assert_eq!(pinned.get_by_name("db1", "t").unwrap().meta().revision, 2);
    }
    s.sctx().stmt_pinned.lock().clear();

    // 3. CachedTableImpl pins cleanly and releases its Arc ref immediately on clear().
    register_prep(&mut s, 2, "SELECT a FROM cached_t", "db1");
    let baseline_ref = is_v2
        .table_by_name_resident(&CIStr::new("db1"), &CIStr::new("cached_t"))
        .unwrap()
        .unwrap();
    let count_before = Arc::strong_count(&baseline_ref);
    rt.block_on(crate::session::load_stmt_tables(
        s.sctx(),
        &exec_stmt(&s, 2),
    ))
    .unwrap();
    assert_eq!(
        Arc::strong_count(&baseline_ref),
        count_before + 1,
        "stmt_pinned holds exactly 1 ref during compile frame"
    );
    s.sctx().stmt_pinned.lock().clear();
    assert_eq!(
        Arc::strong_count(&baseline_ref),
        count_before,
        "CachedTableImpl Arc ref must drop immediately when stmt_pinned clears"
    );
    drop(baseline_ref);

    // 4. SQL View falls through to recursive BFS, honors live ANSI_QUOTES in lazy ParseOptions,
    //    and respects R29/R30 privilege denial.
    struct MockPm {
        allow_view: bool,
    }
    impl PrivilegeManager for MockPm {
        fn request_verification(
            &self,
            _active_roles: &[RoleIdentity],
            _db: &str,
            table: &str,
            _column: &str,
            _priv_: tidb_base::mysql::PrivilegeType,
        ) -> bool {
            if table == "v_ansi" {
                self.allow_view
            } else {
                true
            }
        }
        fn request_verification_with_user(
            &self,
            _db: &str,
            _table: &str,
            _column: &str,
            _priv_: tidb_base::mysql::PrivilegeType,
            _user: Option<&UserIdentity>,
        ) -> bool {
            self.allow_view
        }
        fn request_dynamic_verification(
            &self,
            _active_roles: &[RoleIdentity],
            _priv_name: &str,
            _grantable: bool,
        ) -> bool {
            true
        }
        fn request_dynamic_verification_with_user(
            &self,
            _priv_name: &str,
            _grantable: bool,
            _user: Option<&UserIdentity>,
        ) -> bool {
            true
        }
        fn db_is_visible(&self, _active_roles: &[RoleIdentity], _db: &str) -> bool {
            true
        }
    }

    register_prep(&mut s, 3, "SELECT a FROM v_ansi", "db1");
    s.vars_mut().sql_mode = tidb_base::mysql::ModeANSIQuotes.0;
    s.set_privilege_manager(Some(Arc::new(MockPm { allow_view: true })));
    rt.block_on(crate::session::load_stmt_tables(
        s.sctx(),
        &exec_stmt(&s, 3),
    ))
    .unwrap();
    {
        let pinned = s
            .sctx()
            .stmt_pinned
            .lock()
            .for_version(2)
            .expect("view + inner_t pinned");
        assert!(pinned.get_by_name("db1", "v_ansi").is_some());
        assert!(
            pinned.get_by_name("db1", "inner_t").is_some(),
            "lazy ParseOptions must honor ANSI_QUOTES and preload inner_t"
        );
    }
    s.sctx().stmt_pinned.lock().clear();

    // Denied view privilege: inner_t must NOT be preloaded (R29/R30 1142 preservation).
    s.set_privilege_manager(Some(Arc::new(MockPm { allow_view: false })));
    rt.block_on(crate::session::load_stmt_tables(
        s.sctx(),
        &exec_stmt(&s, 3),
    ))
    .unwrap();
    {
        let pinned = s
            .sctx()
            .stmt_pinned
            .lock()
            .for_version(2)
            .expect("view pinned");
        assert!(pinned.get_by_name("db1", "v_ansi").is_some());
        assert!(
            pinned.get_by_name("db1", "inner_t").is_none(),
            "R29/R30: denied view must not preload inner_t"
        );
    }
    s.sctx().stmt_pinned.lock().clear();
    s.set_privilege_manager(None);

    // 5. Local temporary table shadowing base table `db1.t` on repeated EXECUTE:
    //    `SessionExtendedLookup` resolves temp table over `stmt_pinned`, and after temp table
    //    removal, resolves the base table cleanly.
    let mut temp_info = (*make_tbl_info(1, 999, "t", 7)).clone();
    temp_info.temp_table_type = TempTableLocal;
    let temp_info = Arc::new(temp_info);
    let temp_tbl = table_from_meta(
        tidb_infoschema::autoid::new_allocators_from_tbl_info(None, 1, &temp_info),
        Arc::clone(&temp_info),
    )
    .unwrap();
    let mut temp_map = tidb_infoschema::new_session_tables();
    temp_map.add_table(Arc::new(db1.clone()), temp_tbl).unwrap();
    let local_temps: tidb_infoschema::SharedSessionTables =
        Arc::new(parking_lot::RwLock::new(Some(temp_map)));
    let empty_mdl: tidb_infoschema::SharedSessionTables = Arc::new(parking_lot::RwLock::new(None));

    rt.block_on(crate::session::load_stmt_tables(
        s.sctx(),
        &exec_stmt(&s, 1),
    ))
    .unwrap();
    let pinned_with_temp = s.sctx().stmt_pinned.lock().for_version(2);
    let lookup_with_temp = SessionExtendedLookup::new(
        Arc::clone(&is_v2) as Arc<dyn tidb_planner::core::plan_cache_utils::InfoSchemaLookup>,
        Arc::clone(&local_temps),
        Arc::clone(&empty_mdl),
    )
    .with_pinned(pinned_with_temp);
    assert_eq!(
        lookup_with_temp
            .table_by_name(&CIStr::new("db1"), &CIStr::new("t"))
            .unwrap()
            .id,
        999,
        "local temp table must shadow base table pinned by fast path"
    );
    s.sctx().stmt_pinned.lock().clear();

    // Remove temporary table: next EXECUTE resolves base table (id=101, rev=2).
    *local_temps.write() = None;
    rt.block_on(crate::session::load_stmt_tables(
        s.sctx(),
        &exec_stmt(&s, 1),
    ))
    .unwrap();
    let pinned_without_temp = s.sctx().stmt_pinned.lock().for_version(2);
    let lookup_without_temp = SessionExtendedLookup::new(
        Arc::clone(&is_v2) as Arc<dyn tidb_planner::core::plan_cache_utils::InfoSchemaLookup>,
        Arc::clone(&local_temps),
        Arc::clone(&empty_mdl),
    )
    .with_pinned(pinned_without_temp);
    let resolved = lookup_without_temp
        .table_by_name(&CIStr::new("db1"), &CIStr::new("t"))
        .unwrap();
    assert_eq!((resolved.id, resolved.revision), (101, 2));
    s.sctx().stmt_pinned.lock().clear();
}

/// Regression test for `#1600` R2: verifies `load_stmt_tables` records the exact same SIEVE cache
/// hit/miss counts as `main` across all three single-table paths:
/// - Resident non-view table: 1 hit, 0 misses
/// - Resident single-table view (with no inner table): 2 hits, 0 misses (same as `main`: single
///   probe in `load_tables` + BFS probe)
/// - Evicted single table: 0 hits, 1 miss (same as `main`: single miss in `table_by_name`)
#[test]
fn pr_a_load_stmt_tables_cache_hit_miss_parity() {
    use std::sync::atomic::{AtomicU64, Ordering};
    use tidb_infoschema::infoschema_v2::TableItem;
    use tidb_infoschema::sieve::SieveStatusHook;
    use tidb_infoschema::tables::table_from_meta;
    use tidb_model::{ColumnInfo, DBInfo, StatePublic, TableInfo, ViewInfo};
    use tidb_parser::model::CIStr;

    struct Hook {
        hits: Arc<AtomicU64>,
        misses: Arc<AtomicU64>,
    }
    impl SieveStatusHook for Hook {
        fn on_hit(&self) {
            self.hits.fetch_add(1, Ordering::Relaxed);
        }
        fn on_miss(&self) {
            self.misses.fetch_add(1, Ordering::Relaxed);
        }
        fn on_evict(&self) {}
        fn on_update_size(&self, _: u64) {}
        fn on_update_limit(&self, _: u64) {}
    }

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let store = MockStore::new(10);
    let mut s = sbtest_session(&store);
    s.vars_mut().current_db = "db1".to_owned();

    struct StoreReq(Arc<dyn tidb_kv::kv::Storage>);
    impl tidb_infoschema::autoid::Requirement for StoreReq {
        fn store(&self) -> Arc<dyn tidb_kv::kv::Storage> {
            Arc::clone(&self.0)
        }
    }
    let req: Arc<dyn tidb_infoschema::autoid::Requirement> =
        Arc::new(StoreReq(Arc::clone(&store) as Arc<dyn tidb_kv::kv::Storage>));

    let hits = Arc::new(AtomicU64::new(0));
    let misses = Arc::new(AtomicU64::new(0));
    let data = tidb_infoschema::new_data();
    data.set_cache_status_hook(Box::new(Hook {
        hits: Arc::clone(&hits),
        misses: Arc::clone(&misses),
    }));

    let db1 = DBInfo {
        id: 1,
        name: CIStr::new("db1"),
        charset: "utf8mb4".into(),
        collate: "utf8mb4_bin".into(),
        state: StatePublic,
        ..Default::default()
    };
    let mut b = tidb_infoschema::new_builder(Some(req), None, Arc::clone(&data));
    rt.block_on(b.init_with_db_infos(vec![db1], vec![], vec![], 1))
        .unwrap();

    let make_tbl = |id: i64, name: &str| {
        let info = Arc::new(TableInfo {
            id,
            dbid: 1,
            name: CIStr::new(name),
            state: StatePublic,
            columns: Some(vec![Arc::new(ColumnInfo {
                id: 1,
                name: CIStr::new("a"),
                state: StatePublic,
                ..Default::default()
            })]),
            ..Default::default()
        });
        table_from_meta(
            tidb_infoschema::autoid::new_allocators_from_tbl_info(None, 1, &info),
            info,
        )
        .unwrap()
    };
    let make_view = |id: i64, name: &str, select_stmt: &str| {
        let info = Arc::new(TableInfo {
            id,
            dbid: 1,
            name: CIStr::new(name),
            state: StatePublic,
            view: Some(Box::new(ViewInfo {
                select_stmt: select_stmt.to_owned(),
                ..Default::default()
            })),
            ..Default::default()
        });
        table_from_meta(
            tidb_infoschema::autoid::new_allocators_from_tbl_info(None, 1, &info),
            info,
        )
        .unwrap()
    };

    data.add(
        TableItem {
            db_name: CIStr::new("db1"),
            db_id: 1,
            table_name: CIStr::new("t1"),
            table_id: 101,
            schema_version: 1,
            tomb: false,
        },
        make_tbl(101, "t1"),
    );
    data.add(
        TableItem {
            db_name: CIStr::new("db1"),
            db_id: 1,
            table_name: CIStr::new("v1"),
            table_id: 102,
            schema_version: 1,
            tomb: false,
        },
        make_view(102, "v1", "SELECT 1"),
    );

    let is = Arc::new(rt.block_on(b.build(1)));
    s.set_domain_info_schema(Arc::clone(&is));

    let reset_counts = || {
        hits.store(0, Ordering::Relaxed);
        misses.store(0, Ordering::Relaxed);
    };

    // 1. Single resident non-view table: 1 hit, 0 misses (both cold SIEVE and warm VersionHotCache).
    reset_counts();
    rt.block_on(crate::session::load_stmt_tables(
        s.sctx(),
        &parse("SELECT a FROM t1"),
    ))
    .unwrap();
    assert_eq!(
        (hits.load(Ordering::Relaxed), misses.load(Ordering::Relaxed)),
        (1, 0),
        "resident non-view table (SIEVE) must record exactly 1 hit, 0 misses"
    );
    s.sctx().stmt_pinned.lock().clear();

    reset_counts();
    rt.block_on(crate::session::load_stmt_tables(
        s.sctx(),
        &parse("SELECT a FROM t1"),
    ))
    .unwrap();
    assert_eq!(
        (hits.load(Ordering::Relaxed), misses.load(Ordering::Relaxed)),
        (1, 0),
        "resident non-view table (VersionHotCache) must record exactly 1 hit, 0 misses"
    );
    s.sctx().stmt_pinned.lock().clear();

    // 2. Single-table view: 2 hits, 0 misses (exact parity with main: load_tables + BFS).
    reset_counts();
    rt.block_on(crate::session::load_stmt_tables(
        s.sctx(),
        &parse("SELECT * FROM v1"),
    ))
    .unwrap();
    assert_eq!(
        (hits.load(Ordering::Relaxed), misses.load(Ordering::Relaxed)),
        (2, 0),
        "single-table view must record exactly 2 hits, 0 misses (same as main)"
    );
    s.sctx().stmt_pinned.lock().clear();

    // Repeat when view is warm in VersionHotCache: still exactly 2 hits, 0 misses.
    reset_counts();
    rt.block_on(crate::session::load_stmt_tables(
        s.sctx(),
        &parse("SELECT * FROM v1"),
    ))
    .unwrap();
    assert_eq!(
        (hits.load(Ordering::Relaxed), misses.load(Ordering::Relaxed)),
        (2, 0),
        "warm single-table view must still record exactly 2 hits, 0 misses"
    );
    s.sctx().stmt_pinned.lock().clear();

    // 3. Evicted single table: 0 hits, 1 miss (exact parity with main).
    is.evict_table(&CIStr::new("db1"), &CIStr::new("t1"));
    reset_counts();
    rt.block_on(crate::session::load_stmt_tables(
        s.sctx(),
        &parse("SELECT a FROM t1"),
    ))
    .unwrap();
    assert_eq!(
        (hits.load(Ordering::Relaxed), misses.load(Ordering::Relaxed)),
        (0, 1),
        "evicted single table must record exactly 0 hits, 1 miss (same as main)"
    );
    s.sctx().stmt_pinned.lock().clear();
}

#[test]
fn mid_statement_ddl_keeps_txn_and_planner_on_statement_start_schema_version() {
    use tidb_executor::glue::SessionContext as _;

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let store = MockStore::new(100);
    let is_v1 = sbtest_info_schema_at(10);
    let is_v2 = sbtest_info_schema_at(11);
    assert_eq!(is_v1.schema_meta_version(), 10);
    assert_eq!(is_v2.schema_meta_version(), 11);

    let domain = Arc::new(tidb_domain::new_domain(
        Arc::clone(&store) as Arc<dyn tidb_kv::kv::Storage>
    ));
    domain.info_cache().insert(Arc::clone(&is_v1), 100);

    // 1. Statement-execution path (`SessionCtx::get_domain_info_schema` / `on_initialize_base`):
    //    session starts with v1 (`refresh_info_schema`), then a DDL advances Domain to v2 before
    //    the transaction initializes. Both txn and planner must stay on v1 while still recording
    //    the Go-parity `InfoCache.GetLatest` count.
    let mut s = session(&store);
    s.set_domain(Some(Arc::clone(&domain)));
    s.set_domain_info_schema(Arc::clone(&is_v1));
    s.vars_mut().current_db = "test".to_owned();

    // Advance Domain to v2 after statement start.
    domain.info_cache().insert(Arc::clone(&is_v2), 200);
    assert_eq!(
        domain
            .info_schema_uncounted()
            .unwrap()
            .schema_meta_version(),
        11
    );

    let m = tidb_infoschema::metrics_vars::metrics_vars();
    let get_before = m.get_latest_counter.get();
    let hit_before = m.hit_latest_counter.get();

    // Direct trait call used by `sessiontxn::isolation::base::on_initialize_base`:
    let txn_is = tidb_sessiontxn::sctx::SessionCtx::get_domain_info_schema(s.sctx());
    let plan_is = s
        .core
        .get_plan_ctx()
        .domain_info_schema
        .expect("planner domain_info_schema");
    assert_eq!(
        txn_is.schema_meta_version(),
        10,
        "txn must keep statement-start schema v1 even after Domain advances to v2"
    );
    assert_eq!(
        plan_is.schema_meta_version(),
        txn_is.schema_meta_version(),
        "planner and txn must observe the exact same schema version"
    );
    assert!(
        m.get_latest_counter.get() > get_before && m.hit_latest_counter.get() > hit_before,
        "SessionCtx::get_domain_info_schema must still record InfoCache.GetLatest counter"
    );

    // Full `execute_stmt` path: txn_ctx.info_schema and planner domain_info_schema both stay v1.
    let rs = rt
        .block_on(s.execute_stmt(
            parse("SELECT id FROM sbtest1 WHERE id = 1"),
            "SELECT id FROM sbtest1 WHERE id = 1",
        ))
        .unwrap();
    if let Some(rs) = rs {
        rt.block_on(rs.close(&mut s)).unwrap();
    }
    assert_eq!(
        s.sctx().get_info_schema().schema_meta_version(),
        10,
        "execute_stmt txn_ctx.info_schema must remain on v1"
    );
    assert_eq!(
        s.core
            .get_plan_ctx()
            .domain_info_schema
            .expect("planner domain_info_schema")
            .schema_meta_version(),
        10,
        "execute_stmt planner domain_info_schema must remain on v1"
    );

    // 2. `prepare_stmt` path when `txn_ctx.info_schema` is `None`: must also pin v1 (matching
    //    planner `domain_info_schema`) and increment `get_latest_counter`.
    let mut s_prep = session(&store);
    s_prep.set_domain(Some(Arc::clone(&domain)));
    s_prep.set_domain_info_schema(Arc::clone(&is_v1));
    s_prep.vars_mut().current_db = "test".to_owned();
    assert!(s_prep.vars().state.txn_ctx.info_schema.is_none());

    let prep_get_before = m.get_latest_counter.get();
    rt.block_on(s_prep.prepare_stmt("SELECT id FROM sbtest1 WHERE id = ?"))
        .unwrap();
    let prep_txn_ver = s_prep.sctx().get_info_schema().schema_meta_version();
    let prep_plan_ver = s_prep
        .core
        .get_plan_ctx()
        .domain_info_schema
        .expect("planner domain_info_schema")
        .schema_meta_version();
    assert_eq!(
        prep_txn_ver, 10,
        "prepare_stmt txn_ctx.info_schema must remain on statement-start v1"
    );
    assert_eq!(
        prep_plan_ver, prep_txn_ver,
        "prepare_stmt planner and txn must observe the same schema version"
    );
    assert!(
        m.get_latest_counter.get() > prep_get_before,
        "prepare_stmt must still record InfoCache.GetLatest counter"
    );
}

#[tokio::test]
async fn pr_c_lazy_optional_props_and_invalidation_matrix() {
    use tidb_base::mysql::{PrivilegeType, SelectPriv};
    use tidb_parser::auth::{RoleIdentity, UserIdentity};
    use tidb_privilege::{
        Handle as PrivHandle, MySQLPrivilege, TablesPrivRecord, UserPrivileges, UserRecord,
    };
    use tidb_sessionctx::exprctx::{
        BuildContext as _, OptPropAdvisoryLock, OptPropCurrentUser, OptPropDDLOwnerInfo,
        OptPropInfoSchema, OptPropKVStore, OptPropPrivilegeChecker, OptPropSQLExecutor,
        OptPropSequenceOperator, OptPropSessionVars,
    };

    async fn query_first_str(s: &mut Session, sql: &str) -> Result<String, tidb_base::Error> {
        let opts = s.vars().parse_options(true);
        let stmt = tidb_parser::parse(sql, &opts).unwrap().stmts.remove(0);
        let mut out = String::new();
        if let Some(mut rs) = s.execute_stmt(stmt, sql).await? {
            let mut chk = rs.new_chunk()?;
            rs.next(s, &mut chk).await?;
            if chk.num_rows() > 0 {
                let row = chk.get_row(0);
                let fields = rs.fields(s)?;
                let col_ft = &fields[0].column_type;
                let d = row.get_datum(0, col_ft);
                out = String::from_utf8_lossy(&d.to_string().unwrap_or_default()).into_owned();
            }
            rs.close(s).await?;
        }
        Ok(out)
    }

    let mut mp = MySQLPrivilege::new();
    mp.add_user(UserRecord::new("%", "u1", PrivilegeType(0)));
    mp.add_user(UserRecord::new("%", "u2", PrivilegeType(0)));
    mp.add_user(UserRecord::new("%", "r1", PrivilegeType(0)));
    mp.add_user(UserRecord::new("%", "r2", PrivilegeType(0)));
    mp.add_table_priv(TablesPrivRecord::new(
        "r1", "%", "test", "sbtest1", SelectPriv,
    ));
    mp.add_table_priv(TablesPrivRecord::new("r2", "%", "test", "t2", SelectPriv));
    mp.add_role_edge("r1", "%", "u1", "%");
    mp.add_role_edge("r2", "%", "u1", "%");
    mp.add_role_edge("r2", "%", "u2", "%");
    mp.add_default_role("u1", "%", "r1", "%");
    mp.add_default_role("u2", "%", "r2", "%");
    mp.sort_all();

    let priv_handle = Arc::new(PrivHandle::new(mp));
    let pm_u1 = Arc::new(UserPrivileges::new("u1", "%", Arc::clone(&priv_handle)));

    let store = MockStore::new(100);
    let mut s = session(&store);
    s.set_domain_info_schema(join_info_schema());
    s.set_privilege_manager(Some(pm_u1));
    s.vars_mut().current_db = "test".to_owned();
    s.vars_mut().user = Some(UserIdentity {
        username: "u1".to_owned(),
        hostname: "127.0.0.1".to_owned(),
        current_user: false,
        auth_username: "u1".to_owned(),
        auth_hostname: "%".to_owned(),
        auth_plugin: String::new(),
    });
    s.vars_mut().active_roles = vec![RoleIdentity {
        username: "r1".to_owned(),
        hostname: "%".to_owned(),
    }];

    // 1. Lazy optional eval prop providers expose the exact full 9-key set and cache each
    // session-dependent provider on first access.
    let ectx = s.sctx().expr_ctx();
    let eval = ectx.get_eval_ctx();
    let prop_set = eval.get_optional_prop_set();
    assert!(prop_set.is_full(), "expected all 9 optional props in set");
    for key in [
        OptPropCurrentUser,
        OptPropSessionVars,
        OptPropInfoSchema,
        OptPropKVStore,
        OptPropSQLExecutor,
        OptPropSequenceOperator,
        OptPropAdvisoryLock,
        OptPropDDLOwnerInfo,
        OptPropPrivilegeChecker,
    ] {
        assert!(prop_set.contains(key), "missing key {key:?}");
        let p1 = eval
            .get_optional_prop_provider(key)
            .unwrap_or_else(|| panic!("provider missing for {key:?}"));
        assert_eq!(p1.desc().key(), key);
        let p2 = eval.get_optional_prop_provider(key).unwrap();
        assert!(
            Arc::ptr_eq(&p1, &p2),
            "provider for {key:?} must be cached after lazy init"
        );
    }

    // 2. SET invalidation for the 5 hot expression sysvars.
    let e0 = s.sctx().expr_ctx();
    assert!(Arc::ptr_eq(&e0, &s.sctx().expr_ctx()));

    query_first_str(&mut s, "SET @@timestamp = 1700000000")
        .await
        .unwrap();
    let e1 = s.sctx().expr_ctx();
    assert!(!Arc::ptr_eq(&e0, &e1));
    assert_eq!(
        query_first_str(&mut s, "SELECT UNIX_TIMESTAMP()")
            .await
            .unwrap(),
        "1700000000"
    );

    query_first_str(&mut s, "SET @@default_week_format = 3")
        .await
        .unwrap();
    let e2 = s.sctx().expr_ctx();
    assert!(!Arc::ptr_eq(&e1, &e2));
    assert_eq!(e2.get_eval_ctx().get_default_week_format_mode(), "3");

    query_first_str(&mut s, "SET @@block_encryption_mode = 'aes-256-ecb'")
        .await
        .unwrap();
    let e3 = s.sctx().expr_ctx();
    assert!(!Arc::ptr_eq(&e2, &e3));
    assert_eq!(e3.get_block_encryption_mode(), "aes-256-ecb");

    // 3. SET NAMES invalidation (updates character_set_connection & collation_connection).
    query_first_str(&mut s, "SET NAMES latin1").await.unwrap();
    let e4 = s.sctx().expr_ctx();
    assert!(!Arc::ptr_eq(&e3, &e4));
    assert_eq!(e4.get_charset_info().0, "latin1");
    assert_eq!(
        query_first_str(&mut s, "SELECT COLLATION('a')")
            .await
            .unwrap(),
        "latin1_bin"
    );

    query_first_str(&mut s, "SET NAMES utf8mb4 COLLATE utf8mb4_general_ci")
        .await
        .unwrap();
    let e5 = s.sctx().expr_ctx();
    assert!(!Arc::ptr_eq(&e4, &e5));
    assert_eq!(
        e5.get_charset_info(),
        ("utf8mb4".to_owned(), "utf8mb4_general_ci".to_owned())
    );
    assert_eq!(
        query_first_str(&mut s, "SELECT COLLATION('a')")
            .await
            .unwrap(),
        "utf8mb4_general_ci"
    );

    // 4. SET_VAR hint override & restore on the following statement.
    query_first_str(&mut s, "SET @@default_week_format = 0")
        .await
        .unwrap();
    let week_default = query_first_str(&mut s, "SELECT WEEK('2026-01-01')")
        .await
        .unwrap();
    let week_hint = query_first_str(
        &mut s,
        "SELECT /*+ SET_VAR(default_week_format=3) */ WEEK('2026-01-01')",
    )
    .await
    .unwrap();
    assert_ne!(
        week_default, week_hint,
        "SET_VAR(default_week_format=3) must change WEEK('2026-01-01')"
    );
    assert_eq!(
        query_first_str(&mut s, "SELECT WEEK('2026-01-01')")
            .await
            .unwrap(),
        week_default
    );
    assert_eq!(
        s.sctx()
            .expr_ctx()
            .get_eval_ctx()
            .get_default_week_format_mode(),
        "0",
        "default_week_format must restore in expr_ctx after SET_VAR statement completes"
    );

    let ts_hint = query_first_str(
        &mut s,
        "SELECT /*+ SET_VAR(timestamp=1600000000) */ UNIX_TIMESTAMP()",
    )
    .await
    .unwrap();
    assert_eq!(ts_hint, "1600000000");
    assert_eq!(
        query_first_str(&mut s, "SELECT UNIX_TIMESTAMP()")
            .await
            .unwrap(),
        "1700000000",
        "timestamp must restore to session value after SET_VAR statement completes"
    );

    // 5. SET ROLE invalidation (updates lazy OptPropCurrentUser & OptPropPrivilegeChecker).
    assert_eq!(
        query_first_str(&mut s, "SELECT CURRENT_ROLE()")
            .await
            .unwrap(),
        "`r1`@`%`"
    );
    assert!(
        query_first_str(&mut s, "SELECT 1 FROM test.sbtest1")
            .await
            .is_ok()
    );
    assert_eq!(
        query_first_str(&mut s, "SELECT 1 FROM test.t2")
            .await
            .unwrap_err()
            .code(),
        1142
    );

    let e_before_role = s.sctx().expr_ctx();
    query_first_str(&mut s, "SET ROLE r2").await.unwrap();
    let e_after_role = s.sctx().expr_ctx();
    assert!(!Arc::ptr_eq(&e_before_role, &e_after_role));
    assert_eq!(
        query_first_str(&mut s, "SELECT CURRENT_ROLE()")
            .await
            .unwrap(),
        "`r2`@`%`"
    );
    assert!(
        query_first_str(&mut s, "SELECT 1 FROM test.t2")
            .await
            .is_ok()
    );
    assert_eq!(
        query_first_str(&mut s, "SELECT 1 FROM test.sbtest1")
            .await
            .unwrap_err()
            .code(),
        1142
    );

    query_first_str(&mut s, "SET ROLE NONE").await.unwrap();
    assert_eq!(
        query_first_str(&mut s, "SELECT CURRENT_ROLE()")
            .await
            .unwrap(),
        "NONE"
    );

    // 6. CHANGE USER (`auth_without_verification`) invalidation.
    let e_before_cu = s.sctx().expr_ctx();
    let u2 = UserIdentity {
        username: "u2".to_owned(),
        hostname: "127.0.0.1".to_owned(),
        current_user: false,
        auth_username: "u2".to_owned(),
        auth_hostname: "%".to_owned(),
        auth_plugin: String::new(),
    };
    assert!(s.auth_without_verification(Some(&priv_handle), &u2));
    let e_after_cu = s.sctx().expr_ctx();
    assert!(!Arc::ptr_eq(&e_before_cu, &e_after_cu));
    assert_eq!(
        query_first_str(&mut s, "SELECT CURRENT_USER()")
            .await
            .unwrap(),
        "u2@%"
    );
    assert_eq!(
        query_first_str(&mut s, "SELECT CURRENT_ROLE()")
            .await
            .unwrap(),
        "`r2`@`%`"
    );
    assert!(
        query_first_str(&mut s, "SELECT 1 FROM test.t2")
            .await
            .is_ok()
    );
    assert_eq!(
        query_first_str(&mut s, "SELECT 1 FROM test.sbtest1")
            .await
            .unwrap_err()
            .code(),
        1142
    );
}
