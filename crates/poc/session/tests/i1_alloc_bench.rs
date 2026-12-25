//! Allocation & latency benchmark for I1 (#685 / #612 / #53):
//! 1. `eval_expr` / `vectorized_filter` over repeated chunks (`RpnProgram` cache in `RpnState`)
//! 2. `reset_context_of_stmt` + `detach_mem_disk_tracker` (`StatementContext` & tracker reuse)
//! 3. Full `Router::execute` cached prepared `Point_Get` in `--new-stack=fallback` and `--new-stack=strict`
//!
//! Run with:
//! `cargo test --release --locked -p poc-session --test i1_alloc_bench -- --ignored --nocapture`
#![expect(
    clippy::disallowed_methods,
    reason = "test code: blocking waits on the test thread are fine"
)]

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::collections::HashMap;
use std::hint::black_box;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use futures::executor::block_on;
use poc_session::router::newstack::ClusterGlobals;
use poc_session::router::{
    BoxFut, NewPrepared, NewStack, NewStackMode, PocEngine, PocValues, Router,
};
use tidb_base::Error;
use tidb_chunk::chunk::new_chunk_with_capacity;
use tidb_chunk::column::new_empty_column;
use tidb_executor::select::reset_context_of_stmt;
use tidb_expression::chunk_executor::vectorized_filter;
use tidb_expression::eval::{BuiltinFunc, RpnState};
use tidb_expression::expression::{EvalState, eval_expr};
use tidb_expression::param::BinaryParam;
use tidb_expression::{Column, Expr, ExprRef, ScalarFunction, builtin_compare};
use tidb_metrics::StmtType;
use tidb_mysql_protocol::{
    ColumnDef, ColumnType, OkInfo, Param, PreparedInfo, RawParams, Response, ResultSet, SqlError,
    Value,
};
use tidb_parser::ast;
use tidb_parser::types::ETInt;
use tidb_session::Session;
use tidb_sessionctx::exprstatic::new_eval_context;
use tidb_sessiontxn::sctx::{Oracle, TsFuture};
use tidb_sql::Lowered;
use tidb_systable::sysvar_cache::SysVarCache;
use tidb_types::field_type::new_field_type;

struct CountingAlloc;

static COUNTING: AtomicBool = AtomicBool::new(false);
static ALLOC_COUNT: AtomicUsize = AtomicUsize::new(0);
static ALLOC_BYTES: AtomicUsize = AtomicUsize::new(0);
static MEASURE_LOCK: Mutex<()> = Mutex::new(());

thread_local! {
    static COUNT_THIS_THREAD: Cell<bool> = const { Cell::new(false) };
}

#[inline]
fn should_count() -> bool {
    COUNTING.load(Ordering::Relaxed)
        && COUNT_THIS_THREAD
            .try_with(|flag| flag.get())
            .unwrap_or(false)
}

unsafe impl GlobalAlloc for CountingAlloc {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        if should_count() {
            ALLOC_COUNT.fetch_add(1, Ordering::Relaxed);
            ALLOC_BYTES.fetch_add(layout.size(), Ordering::Relaxed);
        }
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        if should_count() {
            ALLOC_COUNT.fetch_add(1, Ordering::Relaxed);
            ALLOC_BYTES.fetch_add(layout.size(), Ordering::Relaxed);
        }
        unsafe { System.alloc_zeroed(layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        if should_count() {
            ALLOC_COUNT.fetch_add(1, Ordering::Relaxed);
            ALLOC_BYTES.fetch_add(new_size, Ordering::Relaxed);
        }
        unsafe { System.realloc(ptr, layout, new_size) }
    }
}

#[global_allocator]
static GLOBAL: CountingAlloc = CountingAlloc;

fn count_allocs<F: FnMut()>(warmup: usize, iters: usize, mut f: F) -> (f64, f64) {
    let _guard = MEASURE_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    for _ in 0..warmup {
        f();
    }
    // Touch TLS before enabling COUNTING so TLS initialization never allocates while counting.
    COUNT_THIS_THREAD.with(|flag| flag.set(true));
    ALLOC_COUNT.store(0, Ordering::SeqCst);
    ALLOC_BYTES.store(0, Ordering::SeqCst);
    COUNTING.store(true, Ordering::SeqCst);
    for _ in 0..iters {
        f();
    }
    COUNTING.store(false, Ordering::SeqCst);
    COUNT_THIS_THREAD.with(|flag| flag.set(false));
    let allocs = ALLOC_COUNT.load(Ordering::SeqCst) as f64 / iters as f64;
    let bytes = ALLOC_BYTES.load(Ordering::SeqCst) as f64 / iters as f64;
    (allocs, bytes)
}

fn measure<F: FnMut()>(name: &str, warmup: usize, iters: usize, mut f: F) -> (f64, f64, f64) {
    let (allocs, bytes) = count_allocs(warmup, iters, &mut f);

    // Separate timing pass without allocation-counter atomic overhead.
    let mut best_ns = f64::MAX;
    for _ in 0..5 {
        let start = Instant::now();
        for _ in 0..iters {
            f();
        }
        let ns = start.elapsed().as_nanos() as f64 / iters as f64;
        if ns < best_ns {
            best_ns = ns;
        }
    }
    println!("{name:<42} allocs={allocs:7.2}  bytes={bytes:9.1}  ns/op={best_ns:9.1}");
    (allocs, bytes, best_ns)
}

#[derive(Default)]
struct BenchPoc {
    values: PocValues,
    prepared: HashMap<u32, Lowered>,
}

impl BenchPoc {
    fn new() -> Self {
        Self {
            values: PocValues {
                current_db: Some("test".into()),
                collation_database: None,
                charset: "utf8mb4".into(),
                collation: "utf8mb4_bin".into(),
                results_charset: Some("utf8mb4".into()),
            },
            prepared: HashMap::new(),
        }
    }
}

impl PocEngine for BenchPoc {
    fn admissible_schema_version(&self) -> Option<i64> {
        Some(1)
    }
    fn in_txn(&self) -> bool {
        false
    }
    fn txn_write_error(&mut self, _stmt: &ast::Stmt) -> Option<SqlError> {
        None
    }
    fn values(&self) -> PocValues {
        self.values.clone()
    }
    fn set_applied(&self) -> usize {
        0
    }
    fn begin_command(&mut self) {}
    fn start_statement(&mut self, _kind: StmtType, _parse: Duration) {}
    fn start_new_stack_statement(&mut self, _kind: StmtType, _parse: Duration) {}
    fn start_fallback_statement(
        &mut self,
        _kind: StmtType,
        _parse: Duration,
        _stmt_already_counted: bool,
        _compile_already_recorded: bool,
    ) {
    }
    fn run<'a>(&'a mut self, _lowered: &'a Lowered) -> BoxFut<'a, Result<Response, SqlError>> {
        Box::pin(async move {
            Ok(Response::Ok(OkInfo {
                affected_rows: 0,
                last_insert_id: 0,
                warnings: 0,
                info: String::new(),
            }))
        })
    }
    fn prepare<'a>(
        &'a mut self,
        stmt_id: u32,
        lowered: Lowered,
    ) -> BoxFut<'a, Result<PreparedInfo, SqlError>> {
        Box::pin(async move {
            let param_count = lowered.param_count as u16;
            self.prepared.insert(stmt_id, lowered);
            Ok(PreparedInfo {
                param_count,
                columns: vec![ColumnDef::new("c", ColumnType::String)],
                ..Default::default()
            })
        })
    }
    fn execute(
        &mut self,
        _stmt_id: u32,
        _params: Vec<Param>,
    ) -> BoxFut<'_, Result<Response, SqlError>> {
        Box::pin(async move {
            Ok(Response::ResultSet(ResultSet {
                columns: vec![ColumnDef::new("c", ColumnType::String)],
                rows: vec![vec![Value::Bytes(b"x".to_vec())]],
                warnings: 0,
            }))
        })
    }
    fn execute_binary(
        &mut self,
        _stmt_id: u32,
        _args: Vec<BinaryParam>,
    ) -> BoxFut<'_, Result<Response, SqlError>> {
        Box::pin(async move {
            Ok(Response::ResultSet(ResultSet {
                columns: vec![ColumnDef::new("c", ColumnType::String)],
                rows: vec![vec![Value::Bytes(b"x".to_vec())]],
                warnings: 0,
            }))
        })
    }
    fn close(&mut self, stmt_id: u32) {
        self.prepared.remove(&stmt_id);
    }
    fn clear_warnings(&mut self) {}
    fn set_cacheability(
        &mut self,
        _stmt_id: u32,
        _c: poc_session::plan_cache::PrepareCacheability,
    ) {
    }
    fn append_error_warning(&mut self, _warn: tidb_base::contextutil::SQLWarn) {}
}

struct EmptyClient;
impl tidb_kv::kv::Client for EmptyClient {
    fn send(
        &self,
        _: &tidb_kv::Context,
        _: &tidb_kv::kv::Request,
        _: Option<tidb_kv::kv::OptionValue>,
        _: &tidb_kv::kv::ClientSendOption,
    ) -> Box<dyn tidb_kv::kv::Response> {
        struct EmptyResp;
        impl tidb_kv::kv::Response for EmptyResp {
            fn next<'a>(
                &'a mut self,
                _: &'a tidb_kv::Context,
            ) -> tidb_kv::kv::KvFuture<'a, Option<Box<dyn tidb_kv::kv::ResultSubset>>> {
                Box::pin(async { Ok(None) })
            }
            fn close(&mut self) -> Result<(), Error> {
                Ok(())
            }
        }
        Box::new(EmptyResp)
    }
    fn is_request_type_supported(&self, _: i64, _: i64) -> bool {
        true
    }
}

struct EmptySnapshot;
impl tidb_kv::kv::Getter for EmptySnapshot {
    fn get<'a>(
        &'a self,
        _: &'a tidb_kv::Context,
        _: &'a tidb_kv::Key,
        _: &'a [tidb_kv::kv::GetOption],
    ) -> tidb_kv::kv::KvFuture<'a, tidb_kv::kv::ValueEntry> {
        Box::pin(async { Err(tidb_kv::error::ErrNotExist.clone()) })
    }
}
impl tidb_kv::kv::Retriever for EmptySnapshot {
    fn iter<'a: 'f, 'f>(
        &'a self,
        _: &'f tidb_kv::Key,
        _: &'f tidb_kv::Key,
    ) -> tidb_kv::kv::KvFuture<'f, Box<dyn tidb_kv::kv::Iterator + 'a>> {
        Box::pin(async { Err(tidb_base::errors::new("empty iter")) })
    }
    fn iter_reverse<'a: 'f, 'f>(
        &'a self,
        _: &'f tidb_kv::Key,
        _: &'f tidb_kv::Key,
    ) -> tidb_kv::kv::KvFuture<'f, Box<dyn tidb_kv::kv::Iterator + 'a>> {
        Box::pin(async { Err(tidb_base::errors::new("empty iter_reverse")) })
    }
}
impl tidb_kv::kv::BatchGetter for EmptySnapshot {
    fn batch_get<'a>(
        &'a self,
        _: &'a tidb_kv::Context,
        _: &'a [tidb_kv::Key],
        _: &'a [tidb_kv::kv::BatchGetOption],
    ) -> tidb_kv::kv::KvFuture<'a, HashMap<Vec<u8>, tidb_kv::kv::ValueEntry>> {
        Box::pin(async { Ok(HashMap::new()) })
    }
}
impl tidb_kv::kv::Snapshot for EmptySnapshot {
    fn set_option(&self, _: isize, _: tidb_kv::kv::OptionValue) {}
}

struct EmptyTxn;
impl tidb_kv::kv::Getter for EmptyTxn {
    fn get<'a>(
        &'a self,
        _: &'a tidb_kv::Context,
        _: &'a tidb_kv::Key,
        _: &'a [tidb_kv::kv::GetOption],
    ) -> tidb_kv::kv::KvFuture<'a, tidb_kv::kv::ValueEntry> {
        Box::pin(async { Err(tidb_kv::error::ErrNotExist.clone()) })
    }
}
impl tidb_kv::kv::Retriever for EmptyTxn {
    fn iter<'a: 'f, 'f>(
        &'a self,
        _: &'f tidb_kv::Key,
        _: &'f tidb_kv::Key,
    ) -> tidb_kv::kv::KvFuture<'f, Box<dyn tidb_kv::kv::Iterator + 'a>> {
        Box::pin(async { Err(tidb_base::errors::new("empty txn iter")) })
    }
    fn iter_reverse<'a: 'f, 'f>(
        &'a self,
        _: &'f tidb_kv::Key,
        _: &'f tidb_kv::Key,
    ) -> tidb_kv::kv::KvFuture<'f, Box<dyn tidb_kv::kv::Iterator + 'a>> {
        Box::pin(async { Err(tidb_base::errors::new("empty txn iter_reverse")) })
    }
}
impl tidb_kv::kv::BatchGetter for EmptyTxn {
    fn batch_get<'a>(
        &'a self,
        _: &'a tidb_kv::Context,
        _: &'a [tidb_kv::Key],
        _: &'a [tidb_kv::kv::BatchGetOption],
    ) -> tidb_kv::kv::KvFuture<'a, HashMap<Vec<u8>, tidb_kv::kv::ValueEntry>> {
        Box::pin(async { Ok(HashMap::new()) })
    }
}
impl tidb_kv::kv::Transaction for EmptyTxn {
    fn size(&self) -> isize {
        0
    }
    fn len(&self) -> isize {
        0
    }
    fn commit<'a>(&'a mut self, _: &'a tidb_kv::Context) -> tidb_kv::kv::KvFuture<'a, ()> {
        Box::pin(async { Ok(()) })
    }
    fn rollback(&mut self) -> Result<(), Error> {
        Ok(())
    }
    fn string(&self) -> String {
        "empty-txn".to_owned()
    }
    fn set_option(&mut self, _: isize, _: tidb_kv::kv::OptionValue) {}
    fn get_option(&self, _: isize) -> Option<&(dyn std::any::Any + Send + Sync)> {
        None
    }
    fn is_read_only(&self) -> bool {
        true
    }
    fn start_ts(&self) -> u64 {
        100
    }
    fn valid(&self) -> bool {
        true
    }
    fn get_snapshot(&self) -> Arc<dyn tidb_kv::kv::Snapshot> {
        Arc::new(EmptySnapshot)
    }
    fn is_pessimistic(&self) -> bool {
        false
    }
}

struct EmptyStore;
impl Oracle for EmptyStore {
    fn get_timestamp_async(&self, _: &str) -> TsFuture {
        Box::pin(async { Ok(100) })
    }
    fn get_low_resolution_timestamp_async(&self, _: &str) -> TsFuture {
        Box::pin(async { Ok(100) })
    }
}
impl tidb_kv::kv::Storage for EmptyStore {
    fn begin<'a>(
        &'a self,
        _: &'a [tidb_kv::kv::TxnOption],
    ) -> tidb_kv::kv::KvFuture<'a, Box<dyn tidb_kv::kv::Transaction>> {
        Box::pin(async { Ok(Box::new(EmptyTxn) as Box<dyn tidb_kv::kv::Transaction>) })
    }
    fn get_snapshot(&self, _: tidb_kv::version::Version) -> Arc<dyn tidb_kv::kv::Snapshot> {
        Arc::new(EmptySnapshot)
    }
    fn get_client(&self) -> Arc<dyn tidb_kv::kv::Client> {
        Arc::new(EmptyClient)
    }
    fn close(&self) -> Result<(), Error> {
        Ok(())
    }
    fn uuid(&self) -> String {
        "empty-bench-store".to_owned()
    }
    fn current_version<'a>(
        &'a self,
        _: &'a str,
    ) -> tidb_kv::kv::KvFuture<'a, tidb_kv::version::Version> {
        Box::pin(async { Ok(tidb_kv::version::new_version(100)) })
    }
    fn name(&self) -> String {
        "empty-bench-store".to_owned()
    }
    fn describe(&self) -> String {
        "in-memory empty store for I1 benchmark".to_owned()
    }
    fn get_min_safe_ts(&self, _: &str) -> u64 {
        0
    }
}

struct BenchNewStack {
    session: Session,
}

impl NewStack for BenchNewStack {
    fn session(&self) -> &Session {
        &self.session
    }
    fn session_mut(&mut self) -> &mut Session {
        &mut self.session
    }
    fn info_schema_version(&self) -> Option<i64> {
        Some(
            self.session
                .sctx()
                .get_domain_info_schema()
                .schema_meta_version(),
        )
    }
    fn execute<'a>(
        &'a mut self,
        stmt: ast::Stmt,
        sql: &'a str,
    ) -> BoxFut<'a, Result<Response, Error>> {
        Box::pin(async move {
            let rs = self.session.execute_stmt(stmt, sql).await?;
            if let Some(rs) = rs {
                let _ = rs.close(&mut self.session).await;
            }
            Ok(Response::Ok(OkInfo {
                affected_rows: 0,
                last_insert_id: 0,
                warnings: 0,
                info: String::new(),
            }))
        })
    }
    fn prepare<'a>(&'a mut self, sql: &'a str) -> BoxFut<'a, Result<NewPrepared, Error>> {
        Box::pin(async move {
            let info = self.session.prepare_stmt(sql).await?;
            Ok(NewPrepared {
                stmt_id: info.stmt_id,
                info: PreparedInfo {
                    param_count: info.param_count as u16,
                    columns: info
                        .fields
                        .iter()
                        .map(|f| ColumnDef::new(f.column_as_name.o.as_str(), ColumnType::String))
                        .collect(),
                    ..Default::default()
                },
                column_infos: Vec::new(),
            })
        })
    }
    fn execute_prepared<'a>(
        &'a mut self,
        stmt_id: u32,
        params: &'a [Param],
        raw: &'a RawParams,
    ) -> BoxFut<'a, Result<Response, Error>> {
        Box::pin(async move {
            let n = params.len();
            let mut binary_params = vec![BinaryParam::default(); n];
            if n > 0 {
                let mut bound = raw.bound.clone();
                bound.resize(n, None);
                tidb_server::params::parse_binary_params(
                    &mut binary_params,
                    &bound,
                    &raw.null_bitmap,
                    &raw.param_types,
                    &raw.param_values,
                    None,
                )?;
            }
            let rs = self
                .session
                .execute_prepared_stmt_binary(stmt_id, binary_params)
                .await?;
            if let Some(mut rs) = rs {
                let mut chk = rs.new_chunk()?;
                loop {
                    rs.next(&mut self.session, &mut chk).await?;
                    if chk.num_rows() == 0 {
                        break;
                    }
                }
                let _ = rs.close(&mut self.session).await;
            }
            Ok(Response::Ok(OkInfo {
                affected_rows: 0,
                last_insert_id: 0,
                warnings: 0,
                info: String::new(),
            }))
        })
    }
    fn close(&mut self, stmt_id: u32) {
        let _ = self.session.drop_prepared_stmt(stmt_id);
    }
}

fn sbtest_info_schema() -> Arc<tidb_infoschema::InfoSchemaV2> {
    use tidb_model::{ColumnInfo, DBInfo, StatePublic, TableInfo};
    use tidb_parser::model::CIStr;
    use tidb_parser::types::FieldType;

    let col = |id: i64, name: &str, tp: u8, flags: usize| {
        let mut field_type = FieldType::new(tp);
        field_type.add_flag(flags);
        if tp == tidb_base::mysql::TypeString {
            field_type.set_charset("utf8mb4");
            field_type.set_collate("utf8mb4_bin");
        } else {
            field_type.set_charset("binary");
            field_type.set_collate("binary");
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
        dbid: 2,
        name: CIStr::new("sbtest1"),
        columns: Some(vec![
            col(
                1,
                "id",
                tidb_base::mysql::TypeLonglong,
                tidb_base::mysql::PriKeyFlag | tidb_base::mysql::NotNullFlag,
            ),
            col(2, "k", tidb_base::mysql::TypeLonglong, 0),
            col(3, "c", tidb_base::mysql::TypeString, 0),
        ]),
        pk_is_handle: true,
        state: StatePublic,
        version: 5,
        max_column_id: 3,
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

fn compiled_defaults_cache() -> Arc<SysVarCache> {
    let cache = SysVarCache::new();
    cache
        .rebuild(None, &mut || Ok(HashMap::new()))
        .expect("empty sysvar cache rebuild");
    Arc::new(cache)
}

fn make_router(mode: NewStackMode, poc: &BenchPoc) -> Router {
    tidb_sessionctx::variable::tidb_vars::EnableMDL
        .store(true, std::sync::atomic::Ordering::SeqCst);
    tidb_planner::core::plan_cache_instance::register_instance_plan_cache_factory();
    let store = Arc::new(EmptyStore);
    let accessor = Box::new(ClusterGlobals::new(compiled_defaults_cache()));
    let mut session = Session::with_store(
        tidb_session::Dialect::MySQL,
        accessor,
        Arc::clone(&store) as Arc<dyn tidb_kv::kv::Storage>,
        store,
    );
    session.set_store_wired_for_test(true);
    session.set_domain_info_schema(sbtest_info_schema());
    let cache = tidb_planner::core::plan_cache_instance::new_instance_plan_cache(
        1024 * 1024,
        100 * 1024 * 1024,
    );
    session.set_instance_plan_cache(Some(Arc::new(cache)));
    Router::new(mode, Box::new(BenchNewStack { session }), &poc.values())
}

fn int_param(v: i64) -> Param {
    Param {
        ty: ColumnType::LongLong,
        unsigned: false,
        value: Value::Int(v),
    }
}

fn raw_i64(v: i64) -> RawParams {
    RawParams {
        null_bitmap: vec![0],
        param_types: vec![tidb_base::mysql::TypeLonglong, 0],
        param_values: v.to_le_bytes().to_vec(),
        bound: vec![None],
    }
}

#[test]
#[ignore = "benchmark harness; run explicitly with --release -- --ignored --nocapture"]
fn bench_i1_allocations() {
    println!("=== I1 Point-Get Allocation & Latency Benchmark ===");

    // 1. Expression eval_expr & vectorized_filter over repeated 1024-row chunks.
    let ctx = new_eval_context(vec![]);
    let st = EvalState::new();
    let int_tp = new_field_type(tidb_base::mysql::TypeLonglong);
    let mut chunk = new_chunk_with_capacity(&[int_tp.clone(), int_tp.clone()], 1024);
    for i in 0..1024_i64 {
        chunk.append_int64(0, i);
        chunk.append_int64(1, 512);
    }
    let c0: ExprRef = Arc::new(Expr::Column(Column {
        index: 0,
        ret_type: Arc::new(int_tp.clone()),
        ..Column::default()
    }));
    let c1: ExprRef = Arc::new(Expr::Column(Column {
        index: 1,
        ret_type: Arc::new(int_tp.clone()),
        ..Column::default()
    }));
    let func = BuiltinFunc::new(
        &builtin_compare::builtinLTIntSig,
        vec![c0, c1],
        int_tp.clone(),
        "utf8mb4",
        "utf8mb4_bin",
    );
    let lt_expr: ExprRef = Arc::new(Expr::ScalarFunction(ScalarFunction::new(
        "lt",
        int_tp.clone(),
        func,
    )));

    let mut rpn = RpnState::default();
    let mut result_col = new_empty_column(&int_tp);
    measure("1a. eval_expr(c0 < c1, 1024 rows)", 200, 2000, || {
        eval_expr(
            &*ctx,
            &st,
            &mut rpn,
            true,
            &lt_expr,
            ETInt,
            &chunk,
            &mut result_col,
        )
        .unwrap();
        black_box(result_col.int64s().len());
    });

    let mut rpn_f = RpnState::default();
    let filters = [Arc::clone(&lt_expr)];
    let mut selected = Vec::with_capacity(1024);
    measure(
        "1b. vectorized_filter(c0 < c1, 1024 rows)",
        200,
        2000,
        || {
            selected = vectorized_filter(
                &*ctx,
                &st,
                &mut rpn_f,
                true,
                &filters,
                &mut chunk,
                std::mem::take(&mut selected),
            )
            .unwrap();
            black_box(selected.len());
        },
    );

    // 2. reset_context_of_stmt + detach_mem_disk_tracker steady-state loop.
    let mut poc = BenchPoc::new();
    let mut r_reset = make_router(NewStackMode::Strict, &poc);
    let stmt_node = tidb_sql::ir::parse_one("SELECT c FROM sbtest1 WHERE id = 1").unwrap();
    let sql = "SELECT c FROM sbtest1 WHERE id = 1";
    measure("2.  reset_context_of_stmt + detach", 500, 5000, || {
        let sess = r_reset.new_stack_mut().session_mut();
        reset_context_of_stmt(sess.core_mut(), &stmt_node, sql).unwrap();
        sess.vars().stmt_ctx().detach_mem_disk_tracker();
    });

    // 3. Full Router::execute cached prepared Point_Get in Fallback vs Strict mode.
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    for (label, mode) in [
        (
            "3a. Router::execute point-get (fallback)",
            NewStackMode::Fallback,
        ),
        (
            "3b. Router::execute point-get (strict)  ",
            NewStackMode::Strict,
        ),
    ] {
        let mut r = make_router(mode, &poc);
        rt.block_on(r.prepare(&mut poc, 1, "SELECT c FROM sbtest1 WHERE id = ?"))
            .unwrap();
        // Warm up plan cache and confirm hit.
        for id in 1..=5_i64 {
            r.set_execute_raw_params(raw_i64(id));
            let resp = rt
                .block_on(r.execute(&mut poc, 1, vec![int_param(id)]))
                .unwrap();
            black_box(resp);
        }
        assert!(
            r.new_stack().session().vars().found_in_plan_cache,
            "{label}: expected plan cache hit"
        );
        let mut id = 1_i64;
        measure(label, 500, 5000, || {
            id = (id % 100) + 1;
            r.set_execute_raw_params(raw_i64(id));
            let resp = rt
                .block_on(r.execute(&mut poc, 1, vec![int_param(id)]))
                .unwrap();
            black_box(resp);
        });
    }
}

fn run_prepared_select_allocs_guardrail(
    label: &str,
    sql: &str,
    expected_kind: tidb_planner::PhysicalKind,
    max_allocs: f64,
) {
    use tidb_base::mysql::SelectPriv;
    use tidb_privilege::cache::{Handle, MySQLPrivilege, UserRecord};
    use tidb_privilege::privileges::UserPrivileges;

    let mut poc = BenchPoc::new();
    let mut r = make_router(NewStackMode::Fallback, &poc);
    // Wire a live PrivilegeManager (matching production server sessions) so privilege
    // re-verification on plan cache hits is covered by the allocation budget too.
    let mut priv_data = MySQLPrivilege::new();
    priv_data.add_user(UserRecord::new("%", "root", SelectPriv));
    let handle = Arc::new(Handle::new(priv_data));
    let pm = Arc::new(UserPrivileges::new("root", "%", handle));
    let sess = r.new_stack_mut().session_mut();
    sess.vars_mut().user = Some(tidb_parser::auth::UserIdentity {
        username: "root".into(),
        hostname: "%".into(),
        ..Default::default()
    });
    sess.set_privilege_manager(Some(pm));

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(r.prepare(&mut poc, 1, sql)).unwrap();

    // Warm up plan cache and confirm both cache hit and expected physical plan (#1416).
    for id in 1..=5_i64 {
        r.set_execute_raw_params(raw_i64(id));
        let resp = rt
            .block_on(r.execute(&mut poc, 1, vec![int_param(id)]))
            .unwrap();
        black_box(resp);
    }
    assert!(
        r.new_stack().session().vars().found_in_plan_cache,
        "{label}: guardrail must measure steady-state prepared plan cache hits"
    );
    let actual_kind = r
        .new_stack()
        .session()
        .last_executed_plan()
        .map(|p| p.kind());
    assert_eq!(
        actual_kind,
        Some(expected_kind),
        "{label}: expected `{sql}` to plan as {expected_kind:?}, got {actual_kind:?}"
    );

    let mut id = 1_i64;
    let (allocs_per_stmt, bytes_per_stmt) = count_allocs(20, 200, || {
        id = (id % 100) + 1;
        r.set_execute_raw_params(raw_i64(id));
        let resp = rt
            .block_on(r.execute(&mut poc, 1, vec![int_param(id)]))
            .unwrap();
        black_box(resp);
    });
    eprintln!(
        "{label}: plan={expected_kind:?} allocs/stmt={allocs_per_stmt:.1} \
         bytes/stmt={bytes_per_stmt:.1} (cap={max_allocs:.1})"
    );
    assert!(
        allocs_per_stmt <= max_allocs,
        "{label} ({expected_kind:?}) allocations regressed: {allocs_per_stmt:.1} allocs/stmt \
         exceeds guardrail {max_allocs:.1} ({bytes_per_stmt:.1} bytes/stmt). \
         Inspect the added hot-path allocations or justify raising the guardrail cap."
    );
}

/// CI regression guardrail for prepared `Point_Get` heap allocations per statement
/// (`Router::execute` in `--new-stack=fallback` with live privilege verification enabled).
///
/// The budget is set to ~12% above the measured steady-state allocation count.
/// If this test fails, investigate the new hot-path allocation first; if an intentional
/// increase is unavoidable, explain why in the PR description and explicitly raise the cap.
#[test]
fn prepared_point_select_allocs_per_stmt_guardrail() {
    // Re-baselined after #1416 fixed `sbtest1.id` to carry `PriKeyFlag | NotNullFlag` so the
    // statement genuinely executes on the `Point_Get` fast plan (measured 226.0 allocs/stmt,
    // ~12% headroom -> 255.0).
    const MAX_FALLBACK_POINT_SELECT_ALLOCS: f64 = 255.0;
    run_prepared_select_allocs_guardrail(
        "prepared_point_select_allocs_per_stmt_guardrail",
        "SELECT c FROM sbtest1 WHERE id = ?",
        tidb_planner::PhysicalKind::PointGet,
        MAX_FALLBACK_POINT_SELECT_ALLOCS,
    );
}

/// CI regression guardrail for prepared non-fast-plan (`TableReader`) heap allocations per
/// statement (`Router::execute` in `--new-stack=fallback` with live privilege verification),
/// covering the non-`Point_Get` execution path separately from `Point_Get` (#1416).
#[test]
fn prepared_table_reader_select_allocs_per_stmt_guardrail() {
    // Measured 435.0 allocs/stmt on `SELECT c FROM sbtest1 WHERE k = ?` (~12% headroom -> 490.0).
    const MAX_FALLBACK_TABLE_READER_ALLOCS: f64 = 490.0;
    run_prepared_select_allocs_guardrail(
        "prepared_table_reader_select_allocs_per_stmt_guardrail",
        "SELECT c FROM sbtest1 WHERE k = ?",
        tidb_planner::PhysicalKind::TableReader,
        MAX_FALLBACK_TABLE_READER_ALLOCS,
    );
}
