//! Multi-threaded H5 benchmark: InfoSchemaV2 read-side scaling + ExecutorBuilder construction
//! on 147-column wide-table plans (`dulao5/tidb-rs#1571`).
//!
//! Measures single- and multi-threaded throughput and scaling efficiency (`QPS(t) / (t * QPS(1))`)
//! comparing `SHARED` (all threads share one `InfoSchemaV2` / `PhysicalPlanRef`) vs `PRIVATE`
//! (per-thread `InfoSchemaV2` / `PhysicalPlanRef`):
//! 1. `infoschema_v2`: `table_by_id_checked` and `table_by_name` on a shared `InfoSchemaV2`
//! 2. `executor_build`: `ExecutorBuilder::build` for `point_get`, `index_lookup`, `proj_range`,
//!    and `sel_proj_range` on a 147-column wide table (`WideT`).
//!
//! Usage:
//!   cargo run --release -p tidb-executor --example wide_table_h5_bench -- \
//!     [--secs 2] [--threads 1,4,8] [--mode all|infoschema|builder] [--compare-private]

#![allow(clippy::disallowed_methods)]

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Barrier};
use std::time::{Duration, Instant, SystemTime};

use tidb_base::Error;
use tidb_base::gostd::time::utc;
use tidb_base::mysql::{NotNullFlag, PriKeyFlag, TypeLong, TypeLonglong, TypeVarchar};
use tidb_executor::adapter::TelemetryInfo;
use tidb_executor::builder::new_executor_builder;
use tidb_executor::glue::{InfoSchemaRef, Plan, SessionContext};
use tidb_infoschema::builder::new_builder;
use tidb_infoschema::infoschema_v2::{Ctx as IsCtx, TableItem, new_data};
use tidb_infoschema::table::mock_table_from_meta;
use tidb_kv::checker::RequestTypeSupportedChecker;
use tidb_kv::key::Key;
use tidb_kv::kv::{
    BatchGetOption, BatchGetter, Client, ClientSendOption, GetOption, Getter,
    Iterator as KvIterator, KvFuture, OptionValue, Request, Response, Retriever, Snapshot,
    ValueEntry,
};
use tidb_memory::sqlkiller::SqlKiller;
use tidb_model::{ColumnInfo, DBInfo, IndexColumn, IndexInfo, StatePublic, TableInfo};
use tidb_parser::model::CIStr;
use tidb_parser::types::FieldType;
use tidb_parser::{ParseOptions, parse};
use tidb_planner::core::plan_cache_instance::new_instance_plan_cache;
use tidb_planner::core::plan_cache_utils::InfoSchemaLookup;
use tidb_planner::core::resolve::new_node_w;
use tidb_planner::optimize::{OptimizedPlan, optimize_stmt};
use tidb_planner::{PhysicalPlanRef, PlanCtx};
use tidb_sessionctx::context::InstancePlanCache;
use tidb_sessionctx::exprctx::{
    BuildContext, EvalContext, EvalContextRef, ExprContext, ExprContextRef, MysqlRngRef,
    OptionalEvalPropKey, OptionalEvalPropKeySet, OptionalEvalPropProviderRef, ParamValues,
    err_param_index_exceed_param_counts,
};
use tidb_sessionctx::exprstatic as es;
use tidb_sessionctx::stmtctx::new_stmt_ctx_with_time_zone;
use tidb_sessionctx::variable::plan_cache_params::PlanCacheParamList;
use tidb_sessionctx::variable::session::{GlobalVarAccessor, SessionVars};
use tidb_sessionctx::variable::uservars::UserVarsReaderRef;
use tidb_types::datum::Datum;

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
            Shape::PointGet => "point_get",
            Shape::IndexLookup => "index_lookup",
            Shape::ProjRange => "proj_range",
            Shape::SelProjRange => "sel_proj_range",
        }
    }

    fn sql(self) -> &'static str {
        match self {
            Shape::PointGet => "SELECT WideT.* FROM WideT WHERE itemId = 1001",
            Shape::IndexLookup => "SELECT WideT.* FROM WideT WHERE groupId = 1001 ORDER BY itemId",
            Shape::ProjRange => {
                "SELECT itemId + 1, WideT.* FROM WideT WHERE itemId >= 1001 AND itemId < 1011"
            }
            Shape::SelProjRange => {
                "SELECT itemId + 1, col_002 + 2, col_005 + 3, WideT.* FROM WideT \
                 WHERE itemId >= 1001 AND itemId < 1011 \
                 AND col_002 > 1001 AND col_004 > 1002 AND col_005 > 1003 AND col_007 > 1004 \
                 AND col_008 > 1005 AND col_010 > 1006 AND col_011 > 1007 AND col_013 > 1008"
            }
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
        _: Option<OptionValue>,
        _: &ClientSendOption,
    ) -> Box<dyn Response> {
        unreachable!("MockClient::send")
    }
    fn is_request_type_supported(&self, req_type: i64, sub_type: i64) -> bool {
        RequestTypeSupportedChecker.is_request_type_supported(req_type, sub_type)
    }
}

struct EmptySnap;
impl Getter for EmptySnap {
    fn get<'a>(
        &'a self,
        _: &'a tidb_kv::Context,
        _: &'a Key,
        _: &'a [GetOption],
    ) -> KvFuture<'a, ValueEntry> {
        Box::pin(async { Err(tidb_kv::error::ErrNotExist.clone()) })
    }
}
impl BatchGetter for EmptySnap {
    fn batch_get<'a>(
        &'a self,
        _: &'a tidb_kv::Context,
        _: &'a [Key],
        _: &'a [BatchGetOption],
    ) -> KvFuture<'a, HashMap<Vec<u8>, ValueEntry>> {
        Box::pin(async { Ok(HashMap::new()) })
    }
}
impl Retriever for EmptySnap {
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
impl Snapshot for EmptySnap {
    fn set_option(&self, _: isize, _: OptionValue) {}
}

struct BenchSession {
    vars: SessionVars,
    killer: Arc<SqlKiller>,
    expr_ctx: ExprContextRef,
    client: Arc<dyn Client>,
    snapshot: Arc<dyn Snapshot>,
    info_schema: InfoSchemaRef,
}

impl BenchSession {
    fn new(is: InfoSchemaRef) -> Self {
        let mut vars = SessionVars::new(Box::new(DummyGlobals));
        vars.current_db = "test".to_owned();
        vars.start_time = tidb_base::gostd::time::now();
        vars.set_stmt_ctx(Arc::new(new_stmt_ctx_with_time_zone(utc())));
        Self {
            vars,
            killer: SqlKiller::new(),
            expr_ctx: es::new_expr_context(Vec::new()),
            client: Arc::new(MockClient),
            snapshot: Arc::new(EmptySnap),
            info_schema: is,
        }
    }
}

impl SessionContext for BenchSession {
    fn get_session_vars(&self) -> &SessionVars {
        &self.vars
    }
    fn get_session_vars_mut(&mut self) -> &mut SessionVars {
        &mut self.vars
    }
    fn sql_killer(&self) -> Arc<SqlKiller> {
        Arc::clone(&self.killer)
    }
    fn get_stmt_read_ts(&mut self) -> futures::future::BoxFuture<'_, Result<u64, Error>> {
        Box::pin(async { Ok(100) })
    }
    fn get_txn_info_schema(&mut self) -> Option<InfoSchemaRef> {
        Some(Arc::clone(&self.info_schema))
    }
    fn get_txn_scope(&self) -> String {
        "global".to_owned()
    }
    fn get_read_replica_scope(&self) -> String {
        "global".to_owned()
    }
    fn is_stmt_staleness(&self) -> bool {
        false
    }
    fn txn_start_ts(&mut self) -> Result<Option<u64>, Error> {
        Ok(Some(100))
    }
    fn set_process_info(&mut self, _: &str, _: SystemTime, _: u8, _: u64) {}
    fn advise_optimize_with_plan_and_then_warm_up(&mut self, _: &Plan) -> Result<(), Error> {
        Ok(())
    }
    fn get_expr_ctx(&self) -> ExprContextRef {
        Arc::clone(&self.expr_ctx)
    }
    fn get_dist_sql_ctx(&self) -> Arc<tidb_sessionctx::distsql_ctx::DistSQLContext> {
        let sc = self.vars.stmt_ctx();
        Arc::new(tidb_sessionctx::distsql_ctx::DistSQLContext {
            enable_chunk_rpc: self.vars.enable_chunk_rpc,
            dist_sql_concurrency: self.vars.dist_sql_scan_concurrency() as isize,
            replica_read_type: self.vars.get_replica_read(),
            enable_paging: self.vars.enable_paging,
            min_paging_size: self.vars.min_paging_size as isize,
            max_paging_size: self.vars.max_paging_size as isize,
            replica_closest_read_threshold: self.vars.replica_closest_read_threshold,
            runtime_stats_coll: sc.runtime_stats_coll.clone(),
            location: self.vars.location(),
            err_ctx: sc.err_ctx(),
            ..Default::default()
        })
    }
    fn get_build_pb_ctx(&self) -> Result<Arc<tidb_sessionctx::planctx::BuildPBContext>, Error> {
        let sc = self.vars.stmt_ctx();
        Ok(Arc::new(tidb_sessionctx::planctx::BuildPBContext {
            expr_ctx: Arc::clone(&self.expr_ctx) as tidb_sessionctx::exprctx::BuildContextRef,
            client: Arc::clone(&self.client),
            tiflash_fast_scan: self.vars.tiflash_fast_scan,
            tiflash_fine_grained_shuffle_batch_size: self
                .vars
                .tiflash_fine_grained_shuffle_batch_size,
            group_concat_max_len: self.vars.group_concat_max_len,
            in_explain_stmt: sc.in_explain_stmt,
            warn_handler: Some(sc.warn_handler() as tidb_base::contextutil::WarnAppenderRef),
            extra_warnghandler: Some(
                Arc::clone(&sc.extra_warn_handler) as tidb_base::contextutil::WarnAppenderRef
            ),
            corr_values: None,
        }))
    }
    fn get_ranger_ctx(&self) -> Arc<tidb_sessionctx::ranger::context::RangerContext> {
        let sc = self.vars.stmt_ctx();
        Arc::new(tidb_sessionctx::ranger::context::RangerContext {
            type_ctx: sc.type_ctx(),
            err_ctx: sc.err_ctx(),
            expr_ctx: Arc::clone(&self.expr_ctx) as tidb_sessionctx::exprctx::BuildContextRef,
            range_fallback_handler: Arc::clone(&sc.range_fallback_handler),
            plan_cache_tracker: Arc::clone(&sc.plan_cache_tracker),
            optimizer_fix_control: self.vars.get_optimizer_fix_control_map().clone(),
            use_cache: false,
            in_prepared_plan_building: sc.in_prepared_plan_building,
            regard_null_as_point: self.vars.regard_null_as_point,
            opt_prefix_index_single_scan: self.vars.opt_prefix_index_single_scan,
        })
    }
    fn get_info_schema(&self) -> Option<InfoSchemaRef> {
        Some(Arc::clone(&self.info_schema))
    }
    fn get_plan_ctx(&self) -> tidb_planner::planctx::SessionPlanCtx {
        tidb_planner::planctx::SessionPlanCtx {
            expr_ctx: Arc::clone(&self.expr_ctx),
            refresh_expr_ctx: None,
            client: Some(Arc::clone(&self.client)),
            has_dirty_content: None,
            advise_txn_warmup: None,
            domain_info_schema: None,
            instance_plan_cache: None,
            privilege_manager: None,
            session_manager: None,
            domain_accessor: None,
            stats_handle: None,
            eval_subquery_first_row: None,
            plan_cache_stale_read: None,
        }
    }
    fn get_snapshot_with_stmt_read_ts(
        &mut self,
    ) -> futures::future::BoxFuture<'_, Result<Arc<dyn Snapshot>, Error>> {
        let snap = Arc::clone(&self.snapshot);
        Box::pin(async move { Ok(snap) })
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
        dbid: 1,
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

fn make_infoschema_v2() -> InfoSchemaRef {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let tbl = make_wide_table();
    let table_ref = mock_table_from_meta(Arc::clone(&tbl)).expect("mock_table_from_meta");
    let data = new_data();
    let db = DBInfo {
        id: 1,
        name: CIStr::new("test"),
        state: StatePublic,
        ..Default::default()
    };
    data.add_db(1, db);
    data.add(
        TableItem {
            db_name: CIStr::new("test"),
            db_id: 1,
            table_name: CIStr::new("WideT"),
            table_id: tbl.id,
            schema_version: 1,
            tomb: false,
        },
        table_ref,
    );
    let mut b = new_builder(None, None, data);
    b.set_schema_version(1);
    let is = rt.block_on(b.build(100));
    Arc::new(is)
}

struct BenchEvalCtx {
    inner: Arc<es::EvalContext>,
    params: Arc<parking_lot::Mutex<PlanCacheParamList>>,
}
impl tidb_base::contextutil::WarnAppender for BenchEvalCtx {
    fn append_warning(&self, err: Error) {
        self.inner.append_warning(err);
    }
    fn append_note(&self, msg: Error) {
        self.inner.append_note(msg);
    }
}
impl tidb_base::contextutil::WarnHandler for BenchEvalCtx {
    fn warning_count(&self) -> i64 {
        self.inner.warning_count()
    }
    fn truncate_warnings(&self, start: i64) -> Vec<tidb_base::contextutil::SQLWarn> {
        self.inner.truncate_warnings(start)
    }
    fn copy_warnings(
        &self,
        dst: Vec<tidb_base::contextutil::SQLWarn>,
    ) -> Vec<tidb_base::contextutil::SQLWarn> {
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
    fn err_ctx(&self) -> tidb_sessionctx::errctx::Context {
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

fn make_plan_cache_expr_ctx(vars: &SessionVars) -> ExprContextRef {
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

fn new_plan_cache() -> Arc<dyn InstancePlanCache> {
    Arc::new(new_instance_plan_cache(64 * 1024 * 1024, 128 * 1024 * 1024))
}

fn run_one_e2e_wide(
    rt: &tokio::runtime::Runtime,
    sctx: &mut BenchSession,
    lookup: &WideLookup,
    pc: &Arc<dyn InstancePlanCache>,
    ti: &Arc<TelemetryInfo>,
    opts: &ParseOptions,
    sql: &str,
) -> bool {
    let mut stmt = parse(sql, opts).expect("parse").stmts.remove(0);
    sctx.vars
        .set_stmt_ctx(Arc::new(new_stmt_ctx_with_time_zone(utc())));
    sctx.vars.found_in_plan_cache = false;
    let expr_ctx = make_plan_cache_expr_ctx(&sctx.vars);
    sctx.expr_ctx = Arc::clone(&expr_ctx);
    let plan = {
        let mut ctx = PlanCtx::new(&mut sctx.vars, expr_ctx);
        ctx.client = Some(Arc::clone(&sctx.client));
        ctx.has_dirty_content = Some(Arc::new(|_| false));
        ctx.instance_plan_cache = Some(Arc::clone(pc));
        let mut node = new_node_w(&mut stmt);
        let (plan, names) = optimize_stmt(&mut ctx, &mut node, lookup, Some(lookup)).expect("opt");
        std::hint::black_box(&names);
        match plan {
            OptimizedPlan::Physical(p) => p,
            _ => panic!("expected physical plan"),
        }
    };
    let hit = sctx.vars.found_in_plan_cache;
    let mut b = new_executor_builder(sctx, Some(Arc::clone(&sctx.info_schema)), Arc::clone(ti));
    let exec = rt.block_on(b.build(sctx, Some(&plan)));
    debug_assert!(b.err.is_none() && exec.is_some());
    std::hint::black_box(exec);
    hit
}

fn bench_e2e_wide(
    shape: Shape,
    shared: Option<(&InfoSchemaRef, &Arc<dyn InstancePlanCache>)>,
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
                let p_is = make_infoschema_v2();
                let p_pc = new_plan_cache();
                let rt = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap();
                let mut sctx = BenchSession::new(Arc::clone(&p_is));
                sctx.vars.enable_non_prepared_plan_cache = true;
                sctx.vars.session_plan_cache_size = 100;
                let lookup = WideLookup(Arc::clone(&p_is));
                let ti = Arc::new(TelemetryInfo::default());
                let opts = ParseOptions::default();
                let hit0 = run_one_e2e_wide(&rt, &mut sctx, &lookup, &p_pc, &ti, &opts, &sqls[0]);
                assert!(!hit0);
                (p_is, p_pc)
            }
        };
        let sqls = Arc::clone(&sqls);
        let stop = Arc::clone(&stop);
        let barrier = Arc::clone(&start_barrier);
        handles.push(std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            let mut sctx = BenchSession::new(Arc::clone(&is));
            sctx.vars.enable_non_prepared_plan_cache = true;
            sctx.vars.session_plan_cache_size = 100;
            let lookup = WideLookup(Arc::clone(&is));
            let ti = Arc::new(TelemetryInfo::default());
            let opts = ParseOptions::default();
            for k in 1..5 {
                let hit = run_one_e2e_wide(&rt, &mut sctx, &lookup, &pc, &ti, &opts, &sqls[k]);
                assert!(hit, "thread {tid} warmup expected plan cache hit");
            }
            barrier.wait();
            let mut count: u64 = 0;
            let mut idx = (tid * 7) % SQL_POOL_LEN;
            while !stop.load(Ordering::Relaxed) {
                let hit = run_one_e2e_wide(&rt, &mut sctx, &lookup, &pc, &ti, &opts, &sqls[idx]);
                debug_assert!(hit);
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

struct WideLookup(InfoSchemaRef);
impl InfoSchemaLookup for WideLookup {
    fn table_by_name(&self, schema: &CIStr, table: &CIStr) -> Result<Arc<TableInfo>, Error> {
        <tidb_infoschema::InfoSchemaV2 as InfoSchemaLookup>::table_by_name(&self.0, schema, table)
    }
    fn full_table_by_name(
        &self,
        schema: &CIStr,
        table: &CIStr,
    ) -> Result<Option<tidb_infoschema::table::TableRef>, Error> {
        <tidb_infoschema::InfoSchemaV2 as InfoSchemaLookup>::full_table_by_name(
            &self.0, schema, table,
        )
    }
    fn table_by_id(&self, id: i64) -> Result<Option<Arc<TableInfo>>, Error> {
        <tidb_infoschema::InfoSchemaV2 as InfoSchemaLookup>::table_by_id(&self.0, id)
    }
    fn full_table_by_id(&self, id: i64) -> Result<Option<tidb_infoschema::table::TableRef>, Error> {
        <tidb_infoschema::InfoSchemaV2 as InfoSchemaLookup>::full_table_by_id(&self.0, id)
    }
    fn schema_name_by_id(&self, id: i64) -> Option<CIStr> {
        <tidb_infoschema::InfoSchemaV2 as InfoSchemaLookup>::schema_name_by_id(&self.0, id)
    }
    fn schema_meta_version(&self) -> i64 {
        self.0.schema_meta_version()
    }
    fn snapshot(&self) -> Arc<dyn InfoSchemaLookup> {
        Arc::new(WideLookup(Arc::clone(&self.0)))
    }
}

fn compile_plan(shape: Shape, is: &InfoSchemaRef) -> PhysicalPlanRef {
    let mut vars = SessionVars::new(Box::new(DummyGlobals));
    vars.current_db = "test".to_owned();
    vars.set_stmt_ctx(Arc::new(new_stmt_ctx_with_time_zone(utc())));
    let expr_ctx = es::new_expr_context(Vec::new());
    let mut ctx = PlanCtx::new(&mut vars, expr_ctx);
    ctx.client = Some(Arc::new(MockClient));
    ctx.has_dirty_content = Some(Arc::new(|_| false));
    let mut stmt = parse(shape.sql(), &ParseOptions::default())
        .expect("parse")
        .stmts
        .remove(0);
    let mut node = new_node_w(&mut stmt);
    let lookup = WideLookup(Arc::clone(is));
    let (plan, _) = optimize_stmt(&mut ctx, &mut node, &lookup, Some(&lookup)).expect("optimize");
    match plan {
        OptimizedPlan::Physical(p) => p,
        _ => panic!("expected physical plan"),
    }
}

fn bench_infoschema(
    by_name: bool,
    shared: Option<&InfoSchemaRef>,
    threads: usize,
    duration: Duration,
) -> (f64, f64) {
    let stop = Arc::new(AtomicBool::new(false));
    let start_barrier = Arc::new(Barrier::new(threads + 1));
    let mut handles = Vec::with_capacity(threads);

    for _ in 0..threads {
        let is = match shared {
            Some(s) => Arc::clone(s),
            None => make_infoschema_v2(),
        };
        let stop = Arc::clone(&stop);
        let barrier = Arc::clone(&start_barrier);
        handles.push(std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            let db = CIStr::new("test");
            let tbl = CIStr::new("WideT");
            // Warmup & assert hit.
            if by_name {
                assert!(
                    rt.block_on(is.table_by_name(IsCtx::background(), &db, &tbl))
                        .is_ok()
                );
            } else {
                assert!(
                    rt.block_on(is.table_by_id_checked(IsCtx::background(), 100))
                        .unwrap()
                        .is_some()
                );
            }
            barrier.wait();
            let mut count: u64 = 0;
            while !stop.load(Ordering::Relaxed) {
                if by_name {
                    let t = rt
                        .block_on(is.table_by_name(IsCtx::background(), &db, &tbl))
                        .unwrap();
                    std::hint::black_box(t);
                } else {
                    let t = rt
                        .block_on(is.table_by_id_checked(IsCtx::background(), 100))
                        .unwrap();
                    std::hint::black_box(t);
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

fn bench_executor_build(
    shape: Shape,
    shared: Option<(&InfoSchemaRef, &PhysicalPlanRef)>,
    threads: usize,
    duration: Duration,
) -> (f64, f64) {
    let stop = Arc::new(AtomicBool::new(false));
    let start_barrier = Arc::new(Barrier::new(threads + 1));
    let mut handles = Vec::with_capacity(threads);

    for _ in 0..threads {
        let (is, plan) = match shared {
            Some((s_is, s_p)) => (Arc::clone(s_is), Arc::clone(s_p)),
            None => {
                let p_is = make_infoschema_v2();
                let p_plan = compile_plan(shape, &p_is);
                (p_is, p_plan)
            }
        };
        let stop = Arc::clone(&stop);
        let barrier = Arc::clone(&start_barrier);
        handles.push(std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            let mut sctx = BenchSession::new(Arc::clone(&is));
            let ti = Arc::new(TelemetryInfo::default());
            // Warmup & assert build succeeds.
            {
                let mut b = new_executor_builder(&sctx, Some(Arc::clone(&is)), Arc::clone(&ti));
                let exec = rt.block_on(b.build(&mut sctx, Some(&plan)));
                assert!(
                    b.err.is_none() && exec.is_some(),
                    "{}: builder err={:?}",
                    shape.name(),
                    b.err
                );
                std::hint::black_box(exec);
            }
            barrier.wait();
            let mut count: u64 = 0;
            while !stop.load(Ordering::Relaxed) {
                sctx.vars
                    .set_stmt_ctx(Arc::new(new_stmt_ctx_with_time_zone(utc())));
                let mut b = new_executor_builder(&sctx, Some(Arc::clone(&is)), Arc::clone(&ti));
                let exec = rt.block_on(b.build(&mut sctx, Some(&plan)));
                debug_assert!(b.err.is_none() && exec.is_some());
                std::hint::black_box(exec);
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

fn main() {
    let mut secs: u64 = 2;
    let mut threads_list: Vec<usize> = vec![1, 4, 8];
    let mut mode = "all".to_owned();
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
            "--no-private" => compare_private = false,
            "--compare-private" => compare_private = true,
            other => panic!("unknown arg: {other}"),
        }
        i += 1;
    }

    let duration = Duration::from_secs(secs);
    let shared_is = make_infoschema_v2();

    println!(
        "=== 147-col Wide-Table H5 Bench: InfoSchemaV2 + ExecutorBuilder ({}s/point, threads={:?}, mode={}) ===",
        secs, threads_list, mode
    );

    if mode == "all" || mode == "infoschema" {
        for (label, by_name) in [
            ("infoschema_v2::table_by_id_checked", false),
            ("infoschema_v2::table_by_name", true),
        ] {
            println!("\n--- {label} ---");
            let mut base_shared = 0.0;
            for &t in &threads_list {
                let (s_qps, s_per) = bench_infoschema(by_name, Some(&shared_is), t, duration);
                if t == threads_list[0] {
                    base_shared = s_per;
                }
                let s_eff = 100.0 * s_per / base_shared;
                if compare_private && t > 1 {
                    let (p_qps, p_per) = bench_infoschema(by_name, None, t, duration);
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
    }

    if mode == "all" || mode == "builder" {
        for shape in Shape::ALL {
            let plan = compile_plan(shape, &shared_is);
            println!("\n--- executor_build: {} ---", shape.name());
            let mut base_shared = 0.0;
            for &t in &threads_list {
                let (s_qps, s_per) =
                    bench_executor_build(shape, Some((&shared_is, &plan)), t, duration);
                if t == threads_list[0] {
                    base_shared = s_per;
                }
                let s_eff = 100.0 * s_per / base_shared;
                if compare_private && t > 1 {
                    let (p_qps, p_per) = bench_executor_build(shape, None, t, duration);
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
    }

    if mode == "all" || mode == "e2e-wide" {
        let shared_pc = new_plan_cache();
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let mut warm_sctx = BenchSession::new(Arc::clone(&shared_is));
        warm_sctx.vars.enable_non_prepared_plan_cache = true;
        warm_sctx.vars.session_plan_cache_size = 100;
        let warm_lookup = WideLookup(Arc::clone(&shared_is));
        let warm_ti = Arc::new(TelemetryInfo::default());
        let warm_opts = ParseOptions::default();
        for shape in Shape::ALL {
            let hit0 = run_one_e2e_wide(
                &rt,
                &mut warm_sctx,
                &warm_lookup,
                &shared_pc,
                &warm_ti,
                &warm_opts,
                &shape.sql_for(0),
            );
            assert!(!hit0, "{}: first run must populate cache", shape.name());
            let hit1 = run_one_e2e_wide(
                &rt,
                &mut warm_sctx,
                &warm_lookup,
                &shared_pc,
                &warm_ti,
                &warm_opts,
                &shape.sql_for(1),
            );
            assert!(hit1, "{}: second run must hit cache", shape.name());
            println!(
                "\n--- e2e_wide (parse+opt+rebuild+build): {} ---",
                shape.name()
            );
            let mut base_shared = 0.0;
            for &t in &threads_list {
                let (s_qps, s_per) =
                    bench_e2e_wide(shape, Some((&shared_is, &shared_pc)), t, duration);
                if t == threads_list[0] {
                    base_shared = s_per;
                }
                let s_eff = 100.0 * s_per / base_shared;
                if compare_private && t > 1 {
                    let (p_qps, p_per) = bench_e2e_wide(shape, None, t, duration);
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
    }
}
