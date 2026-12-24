//! Multi-threaded 147-column wide-table instance plan cache HIT benchmark (H1-H3).
//!
//! Measures single- and multi-threaded throughput and scaling efficiency (`QPS(t) / (t * QPS(1))`)
//! when all worker threads concurrently hit the SAME shared `InstancePlanCache` entry with
//! changing parameters (forcing `rebuild_plan4_cached_plan` path-copying via `make_mut_plan`),
//! compared against `PRIVATE` per-thread cache entries (isolating cross-core `Arc` contention).
//!
//! Three 147-column wide-table shapes target the H1-H3 hotspots:
//! - `point_get`    (H2): `SELECT WideT.* FROM WideT WHERE itemId = <k>`
//! - `index_lookup` (H1): `SELECT WideT.* FROM WideT WHERE groupId = <k> ORDER BY itemId`
//! - `proj_range`   (H1+H3): `SELECT itemId + 1, WideT.* FROM WideT WHERE itemId >= <k> AND itemId < <k+10>`
//!
//! Usage:
//!   cargo run --release -p tidb-planner --example wide_table_plancache_bench -- \
//!     [--secs 3] [--threads 1,2,4,8] [--mode e2e|rebuild|both] [--compare-private]

#![allow(clippy::disallowed_methods)]

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Barrier};
use std::time::{Duration, Instant};

use tidb_base::Error;
use tidb_base::contextutil::{SQLWarn, WarnAppender, WarnHandler};
use tidb_base::gostd::time::utc;
use tidb_base::mysql::{NotNullFlag, PriKeyFlag, TypeLong, TypeLonglong, TypeVarchar};
use tidb_kv::checker::RequestTypeSupportedChecker;
use tidb_kv::kv::{Client, ClientSendOption, Request, Response};
use tidb_model::{ColumnInfo, IndexColumn, IndexInfo, StatePublic, TableInfo};
use tidb_parser::model::CIStr;
use tidb_parser::types::FieldType;
use tidb_parser::{ParseOptions, parse};
use tidb_planner::core::plan_cache_instance::{InstancePlanCacheImpl, new_instance_plan_cache};
use tidb_planner::core::plan_cache_rebuild::rebuild_plan4_cached_plan;
use tidb_planner::core::plan_cache_utils::{InfoSchemaLookup, PlanCacheKey};
use tidb_planner::core::resolve::new_node_w;
use tidb_planner::optimize::{OptimizedPlan, optimize_stmt};
use tidb_planner::{PhysicalKind, PhysicalPlanRef, PlanCtx};
use tidb_sessionctx::context::InstancePlanCache;
use tidb_sessionctx::errctx;
use tidb_sessionctx::exprctx::{
    BuildContext, EvalContext, EvalContextRef, ExprContext, MysqlRngRef, OptionalEvalPropKey,
    OptionalEvalPropKeySet, OptionalEvalPropProviderRef, ParamValues,
    err_param_index_exceed_param_counts,
};
use tidb_sessionctx::exprstatic as es;
use tidb_sessionctx::stmtctx::new_stmt_ctx_with_time_zone;
use tidb_sessionctx::variable::plan_cache_params::PlanCacheParamList;
use tidb_sessionctx::variable::session::{GlobalVarAccessor, SessionVars};
use tidb_sessionctx::variable::uservars::UserVarsReaderRef;
use tidb_types::datum::{Datum, new_int_datum};

const NUM_COLS: usize = 147;
const SQL_POOL_LEN: usize = 64;

#[derive(Clone, Copy, Debug)]
enum Shape {
    PointGet,
    IndexLookup,
    ProjRange,
    SelProjRange,
}

impl Shape {
    const ALL: [Shape; 4] = [
        Shape::PointGet,
        Shape::IndexLookup,
        Shape::ProjRange,
        Shape::SelProjRange,
    ];

    fn name(self) -> &'static str {
        match self {
            Shape::PointGet => "point_get (H2)",
            Shape::IndexLookup => "index_lookup (H1)",
            Shape::ProjRange => "proj_range (H1+H3)",
            Shape::SelProjRange => "sel_proj_range (H4)",
        }
    }

    fn sql_for(self, k: usize) -> String {
        let v = 1000 + k;
        match self {
            Shape::PointGet => format!("SELECT WideT.* FROM WideT WHERE itemId = {v}"),
            Shape::IndexLookup => {
                format!("SELECT WideT.* FROM WideT WHERE groupId = {v} ORDER BY itemId")
            }
            Shape::ProjRange => format!(
                "SELECT itemId + 1, WideT.* FROM WideT WHERE itemId >= {v} AND itemId < {}",
                v + 10
            ),
            Shape::SelProjRange => format!(
                "SELECT itemId + 1, col_002 + 2, col_005 + 3, WideT.* FROM WideT \
                 WHERE itemId >= {v} AND itemId < {} \
                 AND col_002 > {v} AND col_004 > {} AND col_005 > {} AND col_007 > {} \
                 AND col_008 > {} AND col_010 > {} AND col_011 > {} AND col_013 > {}",
                v + 10,
                v + 1,
                v + 2,
                v + 3,
                v + 4,
                v + 5,
                v + 6,
                v + 7
            ),
        }
    }

    fn params_for(self, k: usize) -> Vec<Datum> {
        let v = (1000 + k) as i64;
        match self {
            Shape::PointGet | Shape::IndexLookup => vec![new_int_datum(v)],
            Shape::ProjRange => vec![new_int_datum(1), new_int_datum(v), new_int_datum(v + 10)],
            Shape::SelProjRange => vec![
                new_int_datum(1),
                new_int_datum(2),
                new_int_datum(3),
                new_int_datum(v),
                new_int_datum(v + 10),
                new_int_datum(v),
                new_int_datum(v + 1),
                new_int_datum(v + 2),
                new_int_datum(v + 3),
                new_int_datum(v + 4),
                new_int_datum(v + 5),
                new_int_datum(v + 6),
                new_int_datum(v + 7),
            ],
        }
    }
}

struct DummyGlobals;
impl GlobalVarAccessor for DummyGlobals {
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

struct MockClient;
impl Client for MockClient {
    fn send(
        &self,
        _: &tidb_kv::Context,
        _: &Request,
        _: Option<tidb_kv::kv::OptionValue>,
        _: &ClientSendOption,
    ) -> Box<dyn Response> {
        unreachable!("MockClient::send")
    }
    fn is_request_type_supported(&self, req_type: i64, sub_type: i64) -> bool {
        RequestTypeSupportedChecker.is_request_type_supported(req_type, sub_type)
    }
}

#[derive(Clone)]
struct WideTableIS {
    tbl: Arc<TableInfo>,
    table_ref: tidb_infoschema::table::TableRef,
}

impl WideTableIS {
    fn new(tbl: Arc<TableInfo>) -> Self {
        let table_ref = tidb_infoschema::table::mock_table_from_meta(Arc::clone(&tbl))
            .expect("mock_table_from_meta");
        Self { tbl, table_ref }
    }
}

impl InfoSchemaLookup for WideTableIS {
    fn table_by_name(&self, schema: &CIStr, table: &CIStr) -> Result<Arc<TableInfo>, Error> {
        if schema.l == "test" && table.l == "widet" {
            return Ok(Arc::clone(&self.tbl));
        }
        Err(tidb_base::errors::new(format!(
            "table {}.{} not found",
            schema.o, table.o
        )))
    }
    fn full_table_by_name(
        &self,
        schema: &CIStr,
        table: &CIStr,
    ) -> Result<Option<tidb_infoschema::table::TableRef>, Error> {
        if schema.l == "test" && table.l == "widet" {
            return Ok(Some(Arc::clone(&self.table_ref)));
        }
        Err(tidb_base::errors::new(format!(
            "table {}.{} not found",
            schema.o, table.o
        )))
    }
    fn table_by_id(&self, id: i64) -> Result<Option<Arc<TableInfo>>, Error> {
        Ok((id == self.tbl.id).then(|| Arc::clone(&self.tbl)))
    }
    fn full_table_by_id(&self, id: i64) -> Result<Option<tidb_infoschema::table::TableRef>, Error> {
        Ok((id == self.tbl.id).then(|| Arc::clone(&self.table_ref)))
    }
    fn schema_name_by_id(&self, _id: i64) -> Option<CIStr> {
        Some(CIStr::new("test"))
    }
    fn schema_meta_version(&self) -> i64 {
        1
    }
    fn snapshot(&self) -> Arc<dyn InfoSchemaLookup> {
        Arc::new(self.clone())
    }
}

fn make_wide_table() -> Arc<TableInfo> {
    let mut cols = Vec::with_capacity(NUM_COLS);
    for i in 0..NUM_COLS {
        let id = (i + 1) as i64;
        let (name, mut ft) = if i == 0 {
            let mut ft = FieldType::new(TypeLonglong);
            ft.set_flag(PriKeyFlag | NotNullFlag);
            ("itemId".to_owned(), ft)
        } else if i == 1 {
            let mut ft = FieldType::new(TypeLonglong);
            ft.set_flag(NotNullFlag);
            ("groupId".to_owned(), ft)
        } else if i % 3 == 0 {
            let mut ft = FieldType::new(TypeVarchar);
            ft.set_flen(64);
            ft.set_charset("utf8mb4");
            ft.set_collate("utf8mb4_bin");
            (format!("col_{i:03}"), ft)
        } else {
            (format!("col_{i:03}"), FieldType::new(TypeLong))
        };
        if ft.get_charset().is_empty() {
            ft.set_charset("binary");
            ft.set_collate("binary");
        }
        cols.push(Arc::new(ColumnInfo {
            id,
            name: CIStr::new(&name),
            offset: i as isize,
            field_type: ft,
            state: StatePublic,
            ..Default::default()
        }));
    }
    let idx_group = Arc::new(IndexInfo {
        id: 1,
        name: CIStr::new("idx_group"),
        table: CIStr::new("WideT"),
        columns: Some(vec![IndexColumn {
            name: CIStr::new("groupId"),
            offset: 1,
            length: -1,
            use_changing_type: false,
        }]),
        state: StatePublic,
        ..Default::default()
    });
    Arc::new(TableInfo {
        id: 100,
        name: CIStr::new("WideT"),
        columns: Some(cols),
        indices: Some(vec![idx_group]),
        pk_is_handle: true,
        state: StatePublic,
        version: 5,
        max_column_id: NUM_COLS as i64,
        ..Default::default()
    })
}

fn make_session_vars() -> SessionVars {
    let mut vars = SessionVars::new(Box::new(DummyGlobals));
    vars.current_db = "test".to_owned();
    vars.enable_non_prepared_plan_cache = true;
    vars.session_plan_cache_size = 100;
    vars
}

fn new_cache() -> Arc<dyn InstancePlanCache> {
    Arc::new(new_instance_plan_cache(64 * 1024 * 1024, 128 * 1024 * 1024))
}

fn describe_plan(p: &PhysicalPlanRef, out: &mut Vec<String>) {
    out.push(format!("{:?}", p.kind()));
    for c in p.children() {
        describe_plan(c, out);
    }
    match p.kind() {
        PhysicalKind::TableReader => {
            if let Some(tr) = p
                .as_any()
                .downcast_ref::<tidb_planner::core::physical_plans::PhysicalTableReader>()
                && let Some(tp) = &tr.table_plan
            {
                describe_plan(tp, out);
            }
        }
        PhysicalKind::IndexLookUpReader => {
            if let Some(il) =
                p.as_any()
                    .downcast_ref::<tidb_planner::core::physical_plans::PhysicalIndexLookUpReader>()
            {
                if let Some(ip) = &il.index_plan {
                    describe_plan(ip, out);
                }
                if let Some(tp) = &il.table_plan {
                    describe_plan(tp, out);
                }
            }
        }
        _ => {}
    }
}

struct BenchEvalCtx {
    inner: Arc<es::EvalContext>,
    params: Arc<parking_lot::Mutex<PlanCacheParamList>>,
}

impl WarnAppender for BenchEvalCtx {
    fn append_warning(&self, err: Error) {
        self.inner.append_warning(err);
    }
    fn append_note(&self, msg: Error) {
        self.inner.append_note(msg);
    }
}

impl WarnHandler for BenchEvalCtx {
    fn warning_count(&self) -> i64 {
        self.inner.warning_count()
    }
    fn truncate_warnings(&self, start: i64) -> Vec<SQLWarn> {
        self.inner.truncate_warnings(start)
    }
    fn copy_warnings(&self, dst: Vec<SQLWarn>) -> Vec<SQLWarn> {
        self.inner.copy_warnings(dst)
    }
}

impl ParamValues for BenchEvalCtx {
    fn get_param_value(&self, idx: i64) -> Result<Datum, Error> {
        let guard = self.params.lock();
        let vals = guard.all_param_values();
        match usize::try_from(idx).ok().and_then(|i| vals.get(i)) {
            Some(d) => Ok(d.clone()),
            None => Err(err_param_index_exceed_param_counts()),
        }
    }
}

impl EvalContext for BenchEvalCtx {
    fn ctx_id(&self) -> u64 {
        self.inner.ctx_id()
    }
    fn sql_mode(&self) -> tidb_base::mysql::SQLMode {
        self.inner.sql_mode()
    }
    fn type_ctx(&self) -> tidb_types::context::Context {
        self.inner.type_ctx()
    }
    fn err_ctx(&self) -> errctx::Context {
        self.inner.err_ctx()
    }
    fn location(&self) -> Arc<tidb_base::gostd::time::Location> {
        self.inner.location()
    }
    fn current_db(&self) -> String {
        self.inner.current_db()
    }
    fn current_time(&self) -> Result<tidb_base::gostd::time::Time, Error> {
        self.inner.current_time()
    }
    fn get_max_allowed_packet(&self) -> u64 {
        self.inner.get_max_allowed_packet()
    }
    fn get_tidb_redact_log(&self) -> String {
        self.inner.get_tidb_redact_log()
    }
    fn get_default_week_format_mode(&self) -> String {
        self.inner.get_default_week_format_mode()
    }
    fn get_div_precision_increment(&self) -> i64 {
        self.inner.get_div_precision_increment()
    }
    fn get_user_vars_reader(&self) -> UserVarsReaderRef {
        self.inner.get_user_vars_reader()
    }
    fn get_optional_prop_set(&self) -> OptionalEvalPropKeySet {
        self.inner.get_optional_prop_set()
    }
    fn get_optional_prop_provider(
        &self,
        key: OptionalEvalPropKey,
    ) -> Option<OptionalEvalPropProviderRef> {
        self.inner.get_optional_prop_provider(key)
    }
}

struct BenchExprCtx {
    inner: Arc<es::ExprContext>,
    eval: EvalContextRef,
}

impl BuildContext for BenchExprCtx {
    fn get_eval_ctx(&self) -> EvalContextRef {
        Arc::clone(&self.eval)
    }
    fn get_charset_info(&self) -> (String, String) {
        self.inner.get_charset_info()
    }
    fn get_default_collation_for_utf8mb4(&self) -> String {
        self.inner.get_default_collation_for_utf8mb4()
    }
    fn get_block_encryption_mode(&self) -> String {
        self.inner.get_block_encryption_mode()
    }
    fn get_sysdate_is_now(&self) -> bool {
        self.inner.get_sysdate_is_now()
    }
    fn get_noop_funcs_mode(&self) -> i64 {
        self.inner.get_noop_funcs_mode()
    }
    fn rng(&self) -> MysqlRngRef {
        self.inner.rng()
    }
    fn is_use_cache(&self) -> bool {
        self.inner.is_use_cache()
    }
    fn set_skip_plan_cache(&self, reason: &str) {
        self.inner.set_skip_plan_cache(reason);
    }
    fn alloc_plan_column_id(&self) -> i64 {
        self.inner.alloc_plan_column_id()
    }
    fn is_in_null_reject_check(&self) -> bool {
        self.inner.is_in_null_reject_check()
    }
    fn is_constant_propagate_check(&self) -> bool {
        self.inner.is_constant_propagate_check()
    }
    fn connection_id(&self) -> u64 {
        self.inner.connection_id()
    }
    fn is_readonly_user_var(&self, name: &str) -> bool {
        self.inner.is_readonly_user_var(name)
    }
}

impl ExprContext for BenchExprCtx {
    fn get_windowing_use_high_precision(&self) -> bool {
        self.inner.get_windowing_use_high_precision()
    }
    fn get_group_concat_max_len(&self) -> u64 {
        self.inner.get_group_concat_max_len()
    }
}

fn make_expr_ctx(vars: &SessionVars) -> Arc<dyn ExprContext> {
    let ev_inner = es::new_eval_context(vec![]);
    let eval: EvalContextRef = Arc::new(BenchEvalCtx {
        inner: Arc::clone(&ev_inner),
        params: vars.state.plan_cache_params.share(),
    });
    let inner = es::new_expr_context(vec![
        es::with_eval_ctx(ev_inner),
        es::with_plan_cache_tracker(Arc::clone(&vars.stmt_ctx().plan_cache_tracker)),
    ]);
    Arc::new(BenchExprCtx { inner, eval })
}

fn run_one_e2e(
    vars: &mut SessionVars,
    is: &WideTableIS,
    pc: &Arc<dyn InstancePlanCache>,
    client: &Arc<dyn Client>,
    opts: &ParseOptions,
    sql: &str,
) -> (PhysicalPlanRef, bool) {
    let mut stmt = parse(sql, opts).expect("parse").stmts.remove(0);
    vars.set_stmt_ctx(Arc::new(new_stmt_ctx_with_time_zone(utc())));
    vars.found_in_plan_cache = false;
    let expr_ctx = make_expr_ctx(vars);
    let mut ctx = PlanCtx::new(vars, expr_ctx);
    ctx.client = Some(Arc::clone(client));
    ctx.has_dirty_content = Some(Arc::new(|_| false));
    ctx.instance_plan_cache = Some(Arc::clone(pc));
    let mut node = new_node_w(&mut stmt);
    let (plan, names) = optimize_stmt(&mut ctx, &mut node, is, Some(is)).expect("optimize_stmt");
    let hit = ctx.vars.found_in_plan_cache;
    let phys = match plan {
        OptimizedPlan::Physical(p) => p,
        _ => panic!("expected physical plan"),
    };
    std::hint::black_box(&names);
    (phys, hit)
}

fn warm_cached_plan(
    shape: Shape,
    is: &WideTableIS,
    pc: &Arc<dyn InstancePlanCache>,
) -> PhysicalPlanRef {
    let mut vars = make_session_vars();
    let client: Arc<dyn Client> = Arc::new(MockClient);
    let opts = ParseOptions::default();
    let (p0, hit0) = run_one_e2e(&mut vars, is, pc, &client, &opts, &shape.sql_for(0));
    assert!(
        !hit0,
        "{}: first execution should populate cache",
        shape.name()
    );
    let (p1, hit1) = run_one_e2e(&mut vars, is, pc, &client, &opts, &shape.sql_for(1));
    assert!(
        hit1,
        "{}: second execution must hit non-prepared plan cache!",
        shape.name()
    );
    assert!(
        !Arc::ptr_eq(&p0, &p1),
        "{}: changing parameter must trigger path-copying rebuild",
        shape.name()
    );
    // Re-fetch with same param 0 to get the sealed cached root Arc (no rebuild copy).
    let (cached, hit2) = run_one_e2e(&mut vars, is, pc, &client, &opts, &shape.sql_for(0));
    assert!(hit2);
    cached
}

fn bench_e2e(
    shape: Shape,
    shared: Option<(&Arc<WideTableIS>, &Arc<dyn InstancePlanCache>)>,
    threads: usize,
    duration: Duration,
) -> (f64, f64) {
    let sqls: Arc<Vec<String>> = Arc::new((0..SQL_POOL_LEN).map(|k| shape.sql_for(k)).collect());
    let stop = Arc::new(AtomicBool::new(false));
    let start_barrier = Arc::new(Barrier::new(threads + 1));
    let mut handles = Vec::with_capacity(threads);

    for tid in 0..threads {
        let (is, pc) = match shared {
            Some((s_is, s_pc)) => (Arc::clone(s_is), Arc::clone(s_pc)),
            None => {
                let p_is = Arc::new(WideTableIS::new(make_wide_table()));
                let p_pc = new_cache();
                let _ = warm_cached_plan(shape, &p_is, &p_pc);
                (p_is, p_pc)
            }
        };
        let sqls = Arc::clone(&sqls);
        let client: Arc<dyn Client> = Arc::new(MockClient);
        let stop = Arc::clone(&stop);
        let barrier = Arc::clone(&start_barrier);
        handles.push(std::thread::spawn(move || {
            let mut vars = make_session_vars();
            let opts = ParseOptions::default();
            // Warm this session's non-prepared AST cache and verify cache hit.
            for k in 0..4 {
                let (p, hit) = run_one_e2e(&mut vars, &is, &pc, &client, &opts, &sqls[k]);
                assert!(hit, "thread {tid} warmup expected plan cache hit");
                std::hint::black_box(p);
            }
            barrier.wait();
            let mut count: u64 = 0;
            let mut idx = (tid * 7) % SQL_POOL_LEN;
            while !stop.load(Ordering::Relaxed) {
                let (p, hit) = run_one_e2e(&mut vars, &is, &pc, &client, &opts, &sqls[idx]);
                debug_assert!(hit);
                std::hint::black_box(p);
                idx = (idx + 1) % SQL_POOL_LEN;
                count += 1;
            }
            count
        }));
    }

    start_barrier.wait();
    let t0 = Instant::now();
    std::thread::sleep(duration);
    stop.store(true, Ordering::Relaxed);
    let total: u64 = handles.into_iter().map(|h| h.join().unwrap()).sum();
    let elapsed = t0.elapsed().as_secs_f64();
    let total_qps = total as f64 / elapsed;
    (total_qps, total_qps / threads as f64)
}

fn bench_rebuild_only(
    shape: Shape,
    shared_cached: Option<&PhysicalPlanRef>,
    threads: usize,
    duration: Duration,
) -> (f64, f64) {
    let param_pool: Arc<Vec<Vec<Datum>>> =
        Arc::new((1..=SQL_POOL_LEN).map(|k| shape.params_for(k)).collect());
    let stop = Arc::new(AtomicBool::new(false));
    let start_barrier = Arc::new(Barrier::new(threads + 1));
    let mut handles = Vec::with_capacity(threads);

    for tid in 0..threads {
        let cached = match shared_cached {
            Some(c) => Arc::clone(c),
            None => {
                let p_is = WideTableIS::new(make_wide_table());
                let p_pc = new_cache();
                warm_cached_plan(shape, &p_is, &p_pc)
            }
        };
        let param_pool = Arc::clone(&param_pool);
        let client: Arc<dyn Client> = Arc::new(MockClient);
        let stop = Arc::clone(&stop);
        let barrier = Arc::clone(&start_barrier);
        handles.push(std::thread::spawn(move || {
            let mut vars = make_session_vars();
            // Verify rebuild actually produces a path-copied plan (not identical Arc).
            {
                let sc = new_stmt_ctx_with_time_zone(utc());
                sc.plan_cache_tracker.enable_plan_cache();
                vars.set_stmt_ctx(Arc::new(sc));
                {
                    let mut params = vars.state.plan_cache_params.lock();
                    params.reset();
                    params.append(&param_pool[0]);
                }
                let ev = es::new_eval_context(vec![es::with_param_list(&param_pool[0])]);
                let expr_ctx = es::new_expr_context(vec![es::with_eval_ctx(ev)]);
                let mut ctx = PlanCtx::new(&mut vars, expr_ctx);
                ctx.client = Some(Arc::clone(&client));
                let rebuilt = rebuild_plan4_cached_plan(&mut ctx, &cached)
                    .expect("rebuild")
                    .expect("cacheable rebuild");
                assert!(
                    !Arc::ptr_eq(&rebuilt, &cached),
                    "thread {tid}: rebuild_plan4_cached_plan must path-copy when params change"
                );
                std::hint::black_box(rebuilt);
            }
            barrier.wait();
            let mut count: u64 = 0;
            let mut idx = (tid * 7) % param_pool.len();
            while !stop.load(Ordering::Relaxed) {
                let sc = new_stmt_ctx_with_time_zone(utc());
                sc.plan_cache_tracker.enable_plan_cache();
                vars.set_stmt_ctx(Arc::new(sc));
                {
                    let mut params = vars.state.plan_cache_params.lock();
                    params.reset();
                    params.append(&param_pool[idx]);
                }
                let ev = es::new_eval_context(vec![es::with_param_list(&param_pool[idx])]);
                let expr_ctx = es::new_expr_context(vec![es::with_eval_ctx(ev)]);
                let mut ctx = PlanCtx::new(&mut vars, expr_ctx);
                ctx.client = Some(Arc::clone(&client));
                let rebuilt = rebuild_plan4_cached_plan(&mut ctx, &cached)
                    .expect("rebuild")
                    .expect("rebuilt plan");
                std::hint::black_box(rebuilt);
                idx = (idx + 1) % param_pool.len();
                count += 1;
            }
            count
        }));
    }

    start_barrier.wait();
    let t0 = Instant::now();
    std::thread::sleep(duration);
    stop.store(true, Ordering::Relaxed);
    let total: u64 = handles.into_iter().map(|h| h.join().unwrap()).sum();
    let elapsed = t0.elapsed().as_secs_f64();
    let total_qps = total as f64 / elapsed;
    (total_qps, total_qps / threads as f64)
}

fn bench_cache_get_only(
    shared_pc: Option<&Arc<InstancePlanCacheImpl>>,
    param_types: &[tidb_parser::types::FieldType],
    use_borrowed: bool,
    with_metric: bool,
    threads: usize,
    duration: Duration,
) -> (f64, f64) {
    let stop = Arc::new(AtomicBool::new(false));
    let start_barrier = Arc::new(Barrier::new(threads + 1));
    let mut handles = Vec::with_capacity(threads);

    let key = PlanCacheKey::default();
    let param_types = param_types.to_vec();

    for _tid in 0..threads {
        let pc = match shared_pc {
            Some(c) => Arc::clone(c),
            None => {
                let p_is = WideTableIS::new(make_wide_table());
                let p_pc_dyn = new_cache();
                let _ = warm_cached_plan(Shape::PointGet, &p_is, &p_pc_dyn);
                let raw = p_pc_dyn
                    .as_any()
                    .downcast_ref::<InstancePlanCacheImpl>()
                    .expect("InstancePlanCacheImpl");
                let val = Arc::clone(&raw.values()[0]);
                let p_pc = Arc::new(new_instance_plan_cache(64 * 1024 * 1024, 128 * 1024 * 1024));
                let g = p_pc.flush_generation();
                assert!(p_pc.put(&key, val, &param_types, g));
                p_pc
            }
        };
        let key = key.clone();
        let param_types = param_types.clone();
        let stop = Arc::clone(&stop);
        let barrier = Arc::clone(&start_barrier);
        handles.push(std::thread::spawn(move || {
            assert!(pc.get(&key, &param_types).is_some());
            barrier.wait();
            let mut count: u64 = 0;
            while !stop.load(Ordering::Relaxed) {
                if use_borrowed {
                    let id = pc.with_cached_value(&key, &param_types, |v| v.plan.id());
                    debug_assert!(id.is_some());
                    if with_metric {
                        tidb_metrics::plan_cache_hit_counter(true).inc();
                    }
                    std::hint::black_box(id);
                } else {
                    let v = pc.get(&key, &param_types);
                    debug_assert!(v.is_some());
                    if with_metric {
                        tidb_metrics::plan_cache_hit_counter(true).inc();
                    }
                    std::hint::black_box(v);
                }
                count += 1;
            }
            count
        }));
    }

    start_barrier.wait();
    let t0 = Instant::now();
    std::thread::sleep(duration);
    stop.store(true, Ordering::Relaxed);
    let total: u64 = handles.into_iter().map(|h| h.join().unwrap()).sum();
    let elapsed = t0.elapsed().as_secs_f64();
    let total_qps = total as f64 / elapsed;
    (total_qps, total_qps / threads as f64)
}

fn bench_cache_miss_put(
    shared_is: &WideTableIS,
    sample_val: &Arc<tidb_planner::core::plan_cache_utils::PlanCacheValue>,
    keys_per_shard: usize,
    threads: usize,
    duration: Duration,
) -> (f64, f64, usize) {
    let shards = 64usize;
    let total_keys = shards * keys_per_shard;
    let mut vars = make_session_vars();
    let expr_ctx = make_expr_ctx(&vars);
    let mut ctx = PlanCtx::new(&mut vars, expr_ctx);
    ctx.has_dirty_content = Some(Arc::new(|_| false));
    let sql0 = Shape::PointGet.sql_for(0);
    let stmt_ast = parse(&sql0, &ParseOptions::default())
        .expect("parse")
        .stmts
        .remove(0);
    let (mut pc_stmt, _, _) =
        tidb_planner::core::plan_cache_utils::generate_plan_cache_stmt_with_ast(
            &mut ctx, true, &sql0, stmt_ast, 0, shared_is, None,
        )
        .unwrap();
    let env = tidb_planner::core::plan_cache_utils::PlanCacheKeyEnv {
        domain_is: None,
        stats_handle: None,
        domain_accessor: None,
    };
    let mut keys = Vec::with_capacity(total_keys);
    for i in 0..total_keys {
        let s = format!("SELECT * FROM WideT WHERE id = ? /* miss_k_{i} */");
        pc_stmt.stmt_raw_bytes = Arc::from(s.as_bytes());
        pc_stmt.stmt_text = s;
        let _ =
            tidb_planner::core::plan_cache_utils::new_plan_cache_key(ctx.vars, &mut pc_stmt, &env)
                .unwrap();
        keys.push(pc_stmt.cache_key.clone());
    }
    let keys = Arc::new(keys);
    // Large limits so puts succeed during fill and measure full CoW shard-map clone cost.
    let pc = Arc::new(
        tidb_planner::core::plan_cache_instance::new_instance_plan_cache_with_shards(
            512 * 1024 * 1024,
            1024 * 1024 * 1024,
            shards,
        ),
    );
    // Pre-populate half the keys so shards already carry realistic occupancy.
    let prefill = total_keys / 2;
    let g0 = pc.flush_generation();
    for k in keys.iter().take(prefill) {
        let _ = pc.put(k, Arc::clone(sample_val), &sample_val.param_types, g0);
    }

    let stop = Arc::new(AtomicBool::new(false));
    let start_barrier = Arc::new(Barrier::new(threads + 1));
    let next_idx = Arc::new(std::sync::atomic::AtomicUsize::new(prefill));
    let mut handles = Vec::with_capacity(threads);

    for _ in 0..threads {
        let pc = Arc::clone(&pc);
        let keys = Arc::clone(&keys);
        let sample_val = Arc::clone(sample_val);
        let stop = Arc::clone(&stop);
        let barrier = Arc::clone(&start_barrier);
        let next_idx = Arc::clone(&next_idx);
        handles.push(std::thread::spawn(move || {
            barrier.wait();
            let mut count: u64 = 0;
            while !stop.load(Ordering::Relaxed) {
                let idx = next_idx.fetch_add(1, Ordering::Relaxed);
                if idx >= keys.len() {
                    // Flush cache and restart miss-put cycle so every op is a genuine miss+put.
                    pc.delete_all();
                    next_idx.store(0, Ordering::Relaxed);
                    continue;
                }
                let k = &keys[idx];
                let hit = pc.with_cached_value(k, &sample_val.param_types, |v| v.plan.id());
                if hit.is_none() {
                    let g = pc.flush_generation();
                    let _ = pc.put(k, Arc::clone(&sample_val), &sample_val.param_types, g);
                }
                count += 1;
            }
            count
        }));
    }

    start_barrier.wait();
    let t0 = Instant::now();
    std::thread::sleep(duration);
    stop.store(true, Ordering::Relaxed);
    let total: u64 = handles.into_iter().map(|h| h.join().unwrap()).sum();
    let elapsed = t0.elapsed().as_secs_f64();
    let total_qps = total as f64 / elapsed;
    (total_qps, total_qps / threads as f64, total_keys)
}

fn main() {
    let mut secs: u64 = 3;
    let mut threads_list: Vec<usize> = vec![1, 2, 4, 8];
    let mut mode = "both".to_owned();
    let mut compare_private = true;

    let args: Vec<String> = std::env::args().collect();
    let mut i = 1;
    while i < args.len() {
        match args[i].as_str() {
            "--secs" => {
                i += 1;
                secs = args[i].parse().expect("valid --secs");
            }
            "--threads" => {
                i += 1;
                threads_list = args[i]
                    .split(',')
                    .map(|s| s.parse().expect("valid thread count"))
                    .collect();
            }
            "--mode" => {
                i += 1;
                mode = args[i].clone();
            }
            "--no-private" => {
                compare_private = false;
            }
            "--compare-private" => {
                compare_private = true;
            }
            other => panic!("unknown arg: {other}"),
        }
        i += 1;
    }

    let duration = Duration::from_secs(secs);
    let shared_is = Arc::new(WideTableIS::new(make_wide_table()));
    let shared_pc = new_cache();

    println!(
        "=== 147-col Wide-Table Instance Plan Cache HIT Bench ({}s/point, threads={:?}, mode={}) ===",
        secs, threads_list, mode
    );

    if mode == "cache-get" || mode == "all" {
        let tmp_pc = new_cache();
        let _ = warm_cached_plan(Shape::PointGet, &shared_is, &tmp_pc);
        let raw_pc = tmp_pc
            .as_any()
            .downcast_ref::<InstancePlanCacheImpl>()
            .expect("InstancePlanCacheImpl");
        let sample_val = Arc::clone(&raw_pc.values()[0]);
        let key = PlanCacheKey::default();
        let single_pc = Arc::new(new_instance_plan_cache(64 * 1024 * 1024, 128 * 1024 * 1024));
        let g = single_pc.flush_generation();
        assert!(single_pc.put(&key, Arc::clone(&sample_val), &sample_val.param_types, g));

        for (label, use_borrowed, with_metric) in [
            (
                "cache_get_only (with_cached_value: ArcSwap, 0 Arc bump)",
                true,
                false,
            ),
            (
                "cache_get_only (get: ArcSwap + Arc<PlanCacheValue>)",
                false,
                false,
            ),
            (
                "cache_get_plus_metric (with_cached_value + plan_cache_hit_non_prepared)",
                true,
                true,
            ),
        ] {
            println!("\n--- {label} ---");
            let mut base_shared = 0.0;
            for &t in &threads_list {
                let (s_qps, s_per) = bench_cache_get_only(
                    Some(&single_pc),
                    &sample_val.param_types,
                    use_borrowed,
                    with_metric,
                    t,
                    duration,
                );
                if t == threads_list[0] {
                    base_shared = s_per;
                }
                let s_eff = 100.0 * s_per / base_shared;
                if compare_private && t > 1 {
                    let (p_qps, p_per) = bench_cache_get_only(
                        None,
                        &sample_val.param_types,
                        use_borrowed,
                        with_metric,
                        t,
                        duration,
                    );
                    let gap = 100.0 * (s_qps - p_qps) / p_qps;
                    println!(
                        "    t={t}: SHARED {s_qps:11.1} qps ({s_per:10.1}/t, {s_eff:5.1}% eff) | PRIVATE {p_qps:11.1} qps ({p_per:10.1}/t) | gap={gap:+5.1}%"
                    );
                } else {
                    println!(
                        "    t={t}: SHARED {s_qps:11.1} qps ({s_per:10.1}/t, {s_eff:5.1}% eff)"
                    );
                }
            }
        }
        if mode == "cache-get" {
            return;
        }
    }

    if mode == "cache-miss-put" {
        let tmp_pc = new_cache();
        let _ = warm_cached_plan(Shape::PointGet, &shared_is, &tmp_pc);
        let raw_pc = tmp_pc
            .as_any()
            .downcast_ref::<InstancePlanCacheImpl>()
            .expect("InstancePlanCacheImpl");
        let sample_val = Arc::clone(&raw_pc.values()[0]);
        for keys_per_shard in [16usize, 64usize] {
            println!(
                "\n--- cache_miss_put (100% miss+put, 64 shards x {keys_per_shard} keys/shard = {} keys) ---",
                64 * keys_per_shard
            );
            for &t in &threads_list {
                let (qps, per, _) =
                    bench_cache_miss_put(&shared_is, &sample_val, keys_per_shard, t, duration);
                println!("    t={t}: {qps:11.1} ops/s ({per:10.1}/t)");
            }
        }
        return;
    }

    for shape in Shape::ALL {
        let cached = warm_cached_plan(shape, &shared_is, &shared_pc);
        let mut ops = Vec::new();
        describe_plan(&cached, &mut ops);
        println!(
            "\n--- {} | cached plan: {} ---",
            shape.name(),
            ops.join(" -> ")
        );

        if mode == "both" || mode == "e2e" || mode == "all" {
            println!("  [E2E non-prepared plan-cache HIT: parse + optimize_stmt + rebuild]");
            let mut base_shared = 0.0;
            for &t in &threads_list {
                let (s_qps, s_per) = bench_e2e(shape, Some((&shared_is, &shared_pc)), t, duration);
                if t == threads_list[0] {
                    base_shared = s_per;
                }
                let s_eff = 100.0 * s_per / base_shared;
                if compare_private && t > 1 {
                    let (p_qps, p_per) = bench_e2e(shape, None, t, duration);
                    let gap = 100.0 * (s_qps - p_qps) / p_qps;
                    println!(
                        "    t={t}: SHARED {s_qps:9.1} qps ({s_per:8.1}/t, {s_eff:5.1}% eff) | PRIVATE {p_qps:9.1} qps ({p_per:8.1}/t) | gap={gap:+5.1}%"
                    );
                } else {
                    println!("    t={t}: SHARED {s_qps:9.1} qps ({s_per:8.1}/t, {s_eff:5.1}% eff)");
                }
            }
        }

        if mode == "both" || mode == "rebuild" || mode == "all" {
            println!("  [REBUILD-ONLY: rebuild_plan4_cached_plan + drop(rebuilt)]");
            let mut base_shared = 0.0;
            for &t in &threads_list {
                let (s_qps, s_per) = bench_rebuild_only(shape, Some(&cached), t, duration);
                if t == threads_list[0] {
                    base_shared = s_per;
                }
                let s_eff = 100.0 * s_per / base_shared;
                if compare_private && t > 1 {
                    let (p_qps, p_per) = bench_rebuild_only(shape, None, t, duration);
                    let gap = 100.0 * (s_qps - p_qps) / p_qps;
                    println!(
                        "    t={t}: SHARED {s_qps:9.1} qps ({s_per:8.1}/t, {s_eff:5.1}% eff) | PRIVATE {p_qps:9.1} qps ({p_per:8.1}/t) | gap={gap:+5.1}%"
                    );
                } else {
                    println!("    t={t}: SHARED {s_qps:9.1} qps ({s_per:8.1}/t, {s_eff:5.1}% eff)");
                }
            }
        }
    }
}
