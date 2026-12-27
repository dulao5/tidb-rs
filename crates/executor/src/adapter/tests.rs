//! Tests of `ExecStmt` / `recordSet` and the shared test doubles of the crate: a session
//! ([`MockSession`]), a physical plan that builds its own executor ([`MockPhysicalPlan`], Go's
//! `testutil.MockPhysicalPlan`), and executors.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::SystemTime;

use async_trait::async_trait;
use tidb_base::Error;
use tidb_base::mysql::{HighPriority, TypeLonglong};
use tidb_chunk::chunk::Chunk;
use tidb_expression::Column;
use tidb_expression::schema::new_schema;
use tidb_memory::sqlkiller::SqlKiller;
use tidb_parser::model::CIStr;
use tidb_planner::physicalop::BasePhysicalPlan;
use tidb_planner::{
    PhysicalKind, PhysicalPlan, PhysicalPlanRef, Schema, physical_plan_boilerplate,
};
use tidb_sessionctx::variable::session::{GlobalVarAccessor, SessionVars};
use tidb_types::field_name::FieldName;
use tidb_types::field_type::new_field_type;

use super::*;
use crate::exec::ExecCtx;
use crate::glue::{InfoSchemaRef, Plan, PlanCacheStmt, PointGetExecutor, SessionContext};
use crate::internal::exec::executor::{
    self as exec, BaseExecutorV2, Executor, new_base_executor_v2,
};

pub(crate) struct Acc;

impl GlobalVarAccessor for Acc {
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

pub(crate) struct MockKvClient;

impl tidb_kv::kv::Client for MockKvClient {
    fn send(
        &self,
        _: &tidb_kv::Context,
        _: &tidb_kv::kv::Request,
        _: Option<tidb_kv::kv::OptionValue>,
        _: &tidb_kv::kv::ClientSendOption,
    ) -> Box<dyn tidb_kv::kv::Response> {
        unimplemented!("MockKvClient.send")
    }
    fn is_request_type_supported(&self, _: i64, _: i64) -> bool {
        true
    }
}

/// A session whose transaction manager reads at `read_ts` (`u64::MAX`: the MaxTS of an
/// autocommit point get).
pub(crate) struct MockSession {
    pub vars: SessionVars,
    pub killer: Arc<SqlKiller>,
    pub read_ts: u64,
    pub process_info: Vec<String>,
    /// `GetExprCtx()`: a static expression context.
    pub expr_ctx: tidb_sessionctx::exprctx::ExprContextRef,
    /// The snapshot `GetSnapshotWithStmtReadTS` gives (`None`: an error).
    pub snapshot: Option<Arc<dyn tidb_kv::kv::Snapshot>>,
    /// `GetPlanReplayerHandle()` (`None`: no handle, as in tidb-rs).
    pub plan_replayer_handle: Option<Arc<dyn crate::glue::PlanReplayerHandle>>,
    /// Optional `DistSQLContext` override for tests.
    pub dist_sql_ctx: Option<Arc<tidb_sessionctx::distsql_ctx::DistSQLContext>>,
    /// Optional `InfoSchemaV2` for tests.
    pub info_schema: Option<InfoSchemaRef>,
    /// Optional `PrivilegeManagerRef` for tests.
    pub privilege_manager: Option<tidb_privilege::PrivilegeManagerRef>,
    /// Optional `IP:StatusPort` instance address for cluster-table tests.
    pub instance_addr: Option<String>,
}

impl MockSession {
    pub(crate) fn new(read_ts: u64) -> MockSession {
        let mut vars = SessionVars::new(Box::new(Acc));
        // `sessionVars.StartTime` (the session's ExecuteStmt sets it): the statement's total
        // cost, which decides whether the slow log writes a record, is measured from it.
        vars.start_time = tidb_base::gostd::time::now();
        MockSession {
            vars,
            killer: SqlKiller::new(),
            read_ts,
            process_info: Vec::new(),
            expr_ctx: tidb_sessionctx::exprstatic::new_expr_context(Vec::new()),
            snapshot: None,
            plan_replayer_handle: None,
            dist_sql_ctx: None,
            info_schema: None,
            privilege_manager: None,
            instance_addr: None,
        }
    }
}

impl SessionContext for MockSession {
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
        let ts = self.read_ts;
        Box::pin(async move { Ok(ts) })
    }
    fn get_txn_info_schema(&mut self) -> Option<InfoSchemaRef> {
        self.info_schema.clone()
    }
    fn get_privilege_manager(&self) -> Option<tidb_privilege::PrivilegeManagerRef> {
        self.privilege_manager.as_ref().map(Arc::clone)
    }
    fn set_privilege_manager(&mut self, pm: Option<tidb_privilege::PrivilegeManagerRef>) {
        self.privilege_manager = pm;
    }
    fn get_instance_addr(&self) -> Result<String, Error> {
        self.instance_addr
            .clone()
            .ok_or_else(|| tidb_base::errors::new("info syncer is not initialized"))
    }
    fn get_txn_scope(&self) -> String {
        "global".to_owned()
    }
    fn get_plan_replayer_handle(&self) -> Option<Arc<dyn crate::glue::PlanReplayerHandle>> {
        self.plan_replayer_handle.clone()
    }
    fn get_read_replica_scope(&self) -> String {
        "global".to_owned()
    }
    fn is_stmt_staleness(&self) -> bool {
        false
    }
    fn txn_start_ts(&mut self) -> Result<Option<u64>, Error> {
        Ok(Some(self.read_ts))
    }
    fn set_process_info(&mut self, sql: &str, _: SystemTime, _: u8, _: u64) {
        self.process_info.push(sql.to_owned());
    }
    fn advise_optimize_with_plan_and_then_warm_up(&mut self, _: &Plan) -> Result<(), Error> {
        Ok(())
    }
    fn get_expr_ctx(&self) -> tidb_sessionctx::exprctx::ExprContextRef {
        Arc::clone(&self.expr_ctx)
    }
    fn get_dist_sql_ctx(&self) -> Arc<tidb_sessionctx::distsql_ctx::DistSQLContext> {
        if let Some(dctx) = &self.dist_sql_ctx {
            return Arc::clone(dctx);
        }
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
            client: Arc::new(MockKvClient),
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
        self.info_schema.clone()
    }
    fn get_plan_ctx(&self) -> tidb_planner::planctx::SessionPlanCtx {
        tidb_planner::planctx::SessionPlanCtx {
            expr_ctx: Arc::clone(&self.expr_ctx),
            refresh_expr_ctx: None,
            client: None,
            has_dirty_content: None,
            advise_txn_warmup: None,
            domain_info_schema: None,
            instance_plan_cache: None,
            privilege_manager: self.privilege_manager.as_ref().map(Arc::clone),
            session_manager: None,
            domain_accessor: None,
            stats_handle: None,
            eval_subquery_first_row: None,
            plan_cache_stale_read: None,
        }
    }
    fn get_snapshot_with_stmt_read_ts(
        &mut self,
    ) -> futures::future::BoxFuture<'_, Result<Arc<dyn tidb_kv::kv::Snapshot>, Error>> {
        let snap = self.snapshot.clone();
        Box::pin(async move { snap.ok_or_else(|| Error::plain("MockSession: no snapshot")) })
    }
}

fn col(id: i64) -> Arc<Column> {
    Arc::new(Column {
        unique_id: id,
        ret_type: Arc::new(new_field_type(TypeLonglong)),
        ..Column::default()
    })
}

/// Counts executor builds and point get re-inits.
#[derive(Default)]
pub(crate) struct Counters {
    pub built: AtomicUsize,
    pub inits: AtomicUsize,
}

/// Go's `testutil.MockPhysicalPlan`: builds its executor itself (`GetExecutor`). `kind` is
/// what the plan reports.
#[derive(Clone)]
pub(crate) struct MockPhysicalPlan {
    base: BasePhysicalPlan,
    id: i32,
    kind: PhysicalKind,
    schema: Schema,
    children: Vec<PhysicalPlanRef>,
    rows: i64,
    point_get: bool,
    counters: Arc<Counters>,
}

impl MockPhysicalPlan {
    pub(crate) fn get_executor(&self) -> Box<dyn Executor> {
        self.counters.built.fetch_add(1, Ordering::SeqCst);
        let vars = SessionVars::new(Box::new(Acc));
        Box::new(Numbers {
            base: new_base_executor_v2(
                &vars,
                &SqlKiller::new(),
                Some(self.schema.clone()),
                self.id as isize,
                Vec::new(),
            ),
            next: 0,
            n: self.rows,
            point_get: self.point_get,
            counters: Arc::clone(&self.counters),
        })
    }
}

impl PhysicalPlan for MockPhysicalPlan {
    // A mock is matched before the kinds (Go's `default` branch).
    fn kind(&self) -> PhysicalKind {
        self.kind
    }
    fn id(&self) -> i32 {
        self.id
    }
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
    fn as_any_mut(&mut self) -> &mut dyn std::any::Any {
        self
    }
    fn schema(&self) -> &Schema {
        &self.schema
    }
    fn set_schema(&mut self, schema: Schema) {
        self.schema = schema;
    }
    fn children(&self) -> &[PhysicalPlanRef] {
        &self.children
    }
    fn children_mut(&mut self) -> &mut Vec<PhysicalPlanRef> {
        &mut self.children
    }
    fn as_dyn(&self) -> &dyn PhysicalPlan {
        self
    }
    fn base_physical(&self) -> &BasePhysicalPlan {
        &self.base
    }
    fn base_physical_mut(&mut self) -> &mut BasePhysicalPlan {
        &mut self.base
    }
    fn clone_node(&self) -> PhysicalPlanRef {
        Arc::new(self.clone())
    }
}

/// A plain plan of `kind` (no executor of its own).
#[derive(Clone)]
struct KindPlan {
    base: BasePhysicalPlan,
    id: i32,
    kind: PhysicalKind,
    schema: Schema,
    children: Vec<PhysicalPlanRef>,
}

impl PhysicalPlan for KindPlan {
    fn kind(&self) -> PhysicalKind {
        self.kind
    }
    fn id(&self) -> i32 {
        self.id
    }
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
    fn as_any_mut(&mut self) -> &mut dyn std::any::Any {
        self
    }
    fn schema(&self) -> &Schema {
        &self.schema
    }
    fn set_schema(&mut self, schema: Schema) {
        self.schema = schema;
    }
    fn children(&self) -> &[PhysicalPlanRef] {
        &self.children
    }
    fn children_mut(&mut self) -> &mut Vec<PhysicalPlanRef> {
        &mut self.children
    }
    fn as_dyn(&self) -> &dyn PhysicalPlan {
        self
    }
    fn base_physical(&self) -> &BasePhysicalPlan {
        &self.base
    }
    fn base_physical_mut(&mut self) -> &mut BasePhysicalPlan {
        &mut self.base
    }
    fn clone_node(&self) -> PhysicalPlanRef {
        Arc::new(self.clone())
    }
}

#[allow(dead_code)]
// glue: keeps the boilerplate macro in use for a plain operator
fn _boilerplate_compiles() {
    #[derive(Clone)]
    struct P {
        base: BasePhysicalPlan,
    }
    impl PhysicalPlan for P {
        physical_plan_boilerplate!(TableDual);
    }
}

pub(crate) fn test_plan(kind: PhysicalKind) -> Plan {
    let mut base = BasePhysicalPlan::default();
    base.plan
        .set_stats(Some(Arc::new(tidb_planner::property::StatsInfo {
            row_count: 1.0,
            ..Default::default()
        })));
    Arc::new(KindPlan {
        base,
        id: 1,
        kind,
        schema: new_schema(vec![col(1)]),
        children: Vec::new(),
    })
}

fn mock_plan(rows: i64, columns: usize, point_get: bool, counters: &Arc<Counters>) -> Plan {
    let mut base = BasePhysicalPlan::default();
    base.plan
        .set_stats(Some(Arc::new(tidb_planner::property::StatsInfo {
            row_count: rows as f64,
            ..Default::default()
        })));
    Arc::new(MockPhysicalPlan {
        base,
        id: 3,
        kind: PhysicalKind::PointGet,
        schema: new_schema((0..columns as i64).map(col).collect()),
        children: Vec::new(),
        rows,
        point_get,
        counters: Arc::clone(counters),
    })
}

/// Produces 0..n, one row per Next; a point get executor when `point_get`.
struct Numbers {
    base: BaseExecutorV2,
    next: i64,
    n: i64,
    point_get: bool,
    counters: Arc<Counters>,
}

impl PointGetExecutor for Numbers {
    fn init(&mut self, _sctx: &mut dyn SessionContext, _plan: &Plan) -> Result<(), Error> {
        self.counters.inits.fetch_add(1, Ordering::SeqCst);
        self.next = 0;
        Ok(())
    }
    fn is_partitioned(&self) -> bool {
        false
    }
    fn release_stmt_state(&mut self) {}
}

#[async_trait]
impl Executor for Numbers {
    // glue: Go reflect.TypeOf(e).String() for Next tracing span name
    fn go_type_name(&self) -> &'static str {
        "*test.Numbers"
    }

    fn base(&self) -> &BaseExecutorV2 {
        &self.base
    }
    fn base_mut(&mut self) -> &mut BaseExecutorV2 {
        &mut self.base
    }
    async fn next(&mut self, _ctx: &ExecCtx, req: &mut Chunk) -> Result<(), Error> {
        req.reset();
        if self.next < self.n && !self.base.meta.ret_field_types().is_empty() {
            req.append_int64(0, self.next);
        }
        self.next += 1;
        Ok(())
    }
    fn as_point_get(&mut self) -> Option<&mut dyn PointGetExecutor> {
        if self.point_get { Some(self) } else { None }
    }
}

async fn drain(rs: &mut RecordSet, stmt: &mut ExecStmt, s: &mut MockSession) -> Vec<i64> {
    let mut out = Vec::new();
    let mut chk = rs.new_chunk(None);
    loop {
        rs.next(stmt, s, &mut chk).await.unwrap();
        if chk.num_rows() == 0 {
            return out;
        }
        out.push(chk.get_row(0).get_int64(0));
    }
}

async fn point_stmt(plan: Plan) -> crate::testutil::TestExecStmt {
    let mut stmt = crate::testutil::TestExecStmt::new(
        "select c from t where id = 1".to_owned(),
        Some(plan),
        None,
    )
    .await;
    stmt.ps_stmt = Some(Arc::new(parking_lot::Mutex::new(PlanCacheStmt::default())));
    stmt
}

/// The MaxTS decision of `ExecStmt.PointGet` (`useMaxTS := startTs == math.MaxUint64`): with
/// MaxTS the point get executor is cached in the prepared statement and reused (re-init) by
/// the next execution; the statement runs at high priority.
#[tokio::test]
async fn point_get_with_max_ts_caches_the_executor() {
    let counters = Arc::new(Counters::default());
    let plan = mock_plan(2, 1, true, &counters);
    let mut s = MockSession::new(u64::MAX);
    let mut stmt = point_stmt(plan).await;

    let mut rs = stmt.point_get(&mut s).await.unwrap();
    assert_eq!(s.vars.stmt_ctx().priority, HighPriority);
    assert_eq!(rs.txn_start_ts(), u64::MAX);
    assert_eq!(drain(&mut rs, &mut stmt, &mut s).await, vec![0, 1]);
    assert_eq!(s.vars.last_found_rows, 2);
    rs.close(&mut stmt, &mut s).await.unwrap();
    assert!(
        stmt.ps_stmt
            .as_ref()
            .unwrap()
            .lock()
            .point_get
            .executor
            .is_some()
    );
    assert_eq!(counters.built.load(Ordering::SeqCst), 1);

    // The second execution reuses the cached executor.
    let mut rs = stmt.point_get(&mut s).await.unwrap();
    assert_eq!(drain(&mut rs, &mut stmt, &mut s).await, vec![0, 1]);
    rs.close(&mut stmt, &mut s).await.unwrap();
    assert_eq!(counters.built.load(Ordering::SeqCst), 1);
    assert_eq!(counters.inits.load(Ordering::SeqCst), 1);
    assert_eq!(s.process_info.len(), 2);
}

/// With a TSO read ts the executor is neither cached nor reused, even if the cache has one.
#[tokio::test]
async fn point_get_with_a_tso_does_not_cache() {
    let counters = Arc::new(Counters::default());
    let plan = mock_plan(1, 1, true, &counters);
    let mut s = MockSession::new(449_000_000_000_000_000);
    let mut stmt = point_stmt(Arc::clone(&plan)).await;
    crate::glue::set_cached_point_get_executor(
        &mut stmt.ps_stmt.as_ref().unwrap().lock(),
        Some(
            plan.as_any()
                .downcast_ref::<MockPhysicalPlan>()
                .unwrap()
                .get_executor(),
        ),
    );
    let built_before = counters.built.load(Ordering::SeqCst);

    let mut rs = stmt.point_get(&mut s).await.unwrap();
    assert_eq!(drain(&mut rs, &mut stmt, &mut s).await, vec![0]);
    rs.close(&mut stmt, &mut s).await.unwrap();
    assert_eq!(counters.built.load(Ordering::SeqCst), built_before + 1);
    assert_eq!(counters.inits.load(Ordering::SeqCst), 0);
    // The cache entry is left alone (it is only read at MaxTS).
    assert!(
        stmt.ps_stmt
            .as_ref()
            .unwrap()
            .lock()
            .point_get
            .executor
            .is_some()
    );
}

/// A table dual (not a point get executor) is never cached, even at MaxTS.
#[tokio::test]
async fn point_get_does_not_cache_other_executors() {
    let counters = Arc::new(Counters::default());
    let plan = mock_plan(0, 1, false, &counters);
    let mut s = MockSession::new(u64::MAX);
    let mut stmt = point_stmt(plan).await;
    let mut rs = stmt.point_get(&mut s).await.unwrap();
    assert!(drain(&mut rs, &mut stmt, &mut s).await.is_empty());
    rs.close(&mut stmt, &mut s).await.unwrap();
    assert!(
        stmt.ps_stmt
            .as_ref()
            .unwrap()
            .lock()
            .point_get
            .executor
            .is_none()
    );
}

#[tokio::test]
async fn exec_returns_a_record_set_or_runs_without_delay() {
    let counters = Arc::new(Counters::default());
    let mut s = MockSession::new(42);
    {
        let mut stmt = crate::testutil::TestExecStmt::new(
            "select".to_owned(),
            Some(mock_plan(3, 1, false, &counters)),
            None,
        )
        .await;
        let mut rs = stmt.exec(&mut s).await.unwrap().expect("a record set");
        assert_eq!(rs.txn_start_ts(), 42);
        assert_eq!(drain(&mut rs, &mut stmt, &mut s).await, vec![0, 1, 2]);
        assert_eq!(s.vars.stmt_ctx().found_rows(), 3);
        rs.close(&mut stmt, &mut s).await.unwrap();
        assert!(
            stmt.phase_build_durations[0] > std::time::Duration::ZERO
                || counters.built.load(Ordering::SeqCst) == 1
        );
    }

    // An executor without columns runs in Exec and returns no record set.
    {
        let mut stmt = crate::testutil::TestExecStmt::new(
            "do".to_owned(),
            Some(mock_plan(3, 0, false, &counters)),
            None,
        )
        .await;
        assert!(stmt.exec(&mut s).await.unwrap().is_none());
    }

    // Plans without an executor case hit Go's `default` branch (`ErrUnknownPlan`) with Go `%T`.
    for (kind, expected_type) in [
        (PhysicalKind::NominalSort, "Unknown Plan *core.NominalSort"),
        (
            PhysicalKind::ScalarSubQuery,
            "Unknown Plan *core.ScalarSubqueryEvalCtx",
        ),
        (
            PhysicalKind::CTEDefinition,
            "Unknown Plan *core.CTEDefinition",
        ),
    ] {
        let mut stmt =
            crate::testutil::TestExecStmt::new("select".to_owned(), Some(test_plan(kind)), None)
                .await;
        let err = stmt.exec(&mut s).await.err().unwrap();
        assert!(
            tidb_base::dbterror::exeerrors::ErrUnknownPlan.equal(&err),
            "expected ErrUnknownPlan for {kind:?}, got: {err}"
        );
        assert!(
            err.to_string().contains(expected_type),
            "unexpected ErrUnknownPlan text for {kind:?}: {err}"
        );
    }
}

#[tokio::test]
async fn killed_statement_stops_next() {
    let counters = Arc::new(Counters::default());
    let mut s = MockSession::new(1);
    let mut stmt = crate::testutil::TestExecStmt::new(
        "select".to_owned(),
        Some(mock_plan(3, 1, false, &counters)),
        None,
    )
    .await;
    let mut rs = stmt.exec(&mut s).await.unwrap().unwrap();
    s.killer
        .send_kill_signal(tidb_memory::sqlkiller::QueryInterrupted);
    let mut chk = rs.new_chunk(None);
    let err = rs.next(&mut stmt, &mut s, &mut chk).await.unwrap_err();
    assert!(
        tidb_base::dbterror::exeerrors::ErrQueryInterrupted.equal(&err),
        "{err}"
    );
}

#[test]
fn fast_plans() {
    assert!(is_fast_plan(&test_plan(PhysicalKind::PointGet)));
    assert!(is_fast_plan(&test_plan(PhysicalKind::TableDual)));
    assert!(!is_fast_plan(&test_plan(PhysicalKind::TableReader)));
    let proj: Plan = Arc::new(KindPlan {
        base: BasePhysicalPlan::default(),
        id: 2,
        kind: PhysicalKind::Projection,
        schema: new_schema(vec![col(1)]),
        children: vec![test_plan(PhysicalKind::PointGet)],
    });
    assert!(is_fast_plan(&proj));
    assert!(!is_no_result_plan(&proj));
    let empty: Plan = Arc::new(KindPlan {
        base: BasePhysicalPlan::default(),
        id: 3,
        kind: PhysicalKind::TableDual,
        schema: new_schema(Vec::new()),
        children: Vec::new(),
    });
    assert!(is_no_result_plan(&empty));
}

#[test]
fn result_fields() {
    let schema = new_schema(vec![col(1), col(2)]);
    let long = "c".repeat(300);
    let names = vec![
        FieldName {
            tbl_name: CIStr::new("t"),
            orig_tbl_name: CIStr::new("T0"),
            col_name: CIStr::new("A"),
            orig_col_name: CIStr::new("a"),
            ..Default::default()
        },
        FieldName {
            col_name: CIStr::new(&long),
            ..Default::default()
        },
    ];
    let names: Vec<_> = names.into_iter().map(Arc::new).collect();
    let rfs = col_names2_result_fields(&schema, &names, "Test");
    assert_eq!(rfs[0].db_name, CIStr::new("Test"));
    assert_eq!(rfs[0].column_name, CIStr::new("a"));
    assert!(!rfs[0].empty_org_name);
    assert_eq!(rfs[0].table_name, CIStr::new("T0"));
    assert_eq!(rfs[1].db_name, CIStr::default());
    assert!(rfs[1].empty_org_name);
    assert_eq!(rfs[1].column_name.o.len(), 300);
    assert_eq!(rfs[1].column_as_name.o.len(), 256);
    assert_eq!(rfs[1].column_as_name.l.len(), 256);
}

#[test]
fn format_sql_truncates_and_replaces() {
    {
        let _obs = crate::testutil::ObserveGlobalsFixture::acquire_blocking();
        assert_eq!(format_sql("select\t1\r\n"), "select 1  ");
    }
    let max_len = crate::testutil::QueryLogMaxLenGuard::acquire_blocking(6);
    assert_eq!(format_sql("select 1\n"), "select(len:9)");
    max_len.set(0);
    assert_eq!(format_sql("select 1\n"), "select 1 ");
    drop(max_len);
    let _obs = crate::testutil::ObserveGlobalsFixture::acquire_blocking();
    assert_eq!(format_sql_lazy("a\tb".to_owned())(), "a b");
}

#[test]
fn phase_durations() {
    let mut stmt = crate::testutil::TestExecStmt::new_blocking(String::new(), None, None);
    stmt.phase_open_durations[0] = std::time::Duration::from_millis(3);
    stmt.reset_phase_durations();
    assert_eq!(
        stmt.phase_open_durations,
        [
            std::time::Duration::ZERO,
            std::time::Duration::from_millis(3)
        ]
    );
    assert_eq!(
        get_phase_duration_observer("open:final", true).labels,
        vec!["open:final", "1"]
    );
    assert_eq!(
        get_phase_duration_observer("x", false).labels,
        vec!["unknown", "0"]
    );
}

/// The base executor wrappers: Next records the runtime stats and checks the killer before
/// and after the call.
#[tokio::test]
async fn next_wrapper_records_stats() {
    let mut vars = SessionVars::new(Box::new(Acc));
    vars.stmt_ctx_mut().runtime_stats_coll =
        Some(tidb_execdetails::execdetails::RuntimeStatsColl::new(None));
    let killer = SqlKiller::new();
    let mut e = Numbers {
        base: new_base_executor_v2(
            &vars,
            &killer,
            Some(new_schema(vec![col(1)])),
            5,
            Vec::new(),
        ),
        next: 0,
        n: 2,
        point_get: false,
        counters: Arc::new(Counters::default()),
    };
    let ctx = ExecCtx::new(vars.stmt_ctx_arc());
    let mut chk = exec::new_first_chunk(&e);
    exec::open(&ctx, &mut e).await.unwrap();
    exec::next(&ctx, &mut e, &mut chk).await.unwrap();
    assert_eq!(chk.num_rows(), 1);
    assert!(e.runtime_stats().is_some());
    killer.send_kill_signal(tidb_memory::sqlkiller::QueryInterrupted);
    assert!(exec::next(&ctx, &mut e, &mut chk).await.is_err());
    exec::close(&mut e).await.unwrap();
    assert_eq!(e.base().meta.id(), 5);
    assert_eq!(e.init_cap(), vars.init_chunk_size as isize);
    assert!(e.detach().is_none());
}

/// A plan replayer handle whose collector loaded `tasks` (a simulated
/// `mysql.plan_replayer_task`).
struct MockPlanReplayerHandle {
    tasks: Vec<PlanReplayerTaskKey>,
}

impl crate::glue::PlanReplayerHandle for MockPlanReplayerHandle {
    fn get_tasks(&self) -> Vec<PlanReplayerTaskKey> {
        self.tasks.clone()
    }
}

/// The plan replayer capture check of `Exec` / `PointGet` (Go's `checkPlanReplayerCapture`
/// of `FinishExecuteStmt`, run before the statement executes). With the capture on (Go's
/// default) and no handle (tidb-rs) or a handle without tasks, the statement runs. A
/// task matching the statement's SQL digest and plan digest (or `*`) sends the dump task, which
/// is a boundary: the statement stops there before any executor is built or the start ts is
/// read, so the refusal has no effect. A task that does not match lets it run. Restricted SQL
/// is never captured.
#[tokio::test]
async fn plan_replayer_capture_stops_only_with_a_matching_task() {
    let _obs = crate::testutil::ObserveGlobalsFixture::acquire().await;
    let counters = Arc::new(Counters::default());
    let select = |counters: &Arc<Counters>| {
        ExecStmt::new(
            "select".to_owned(),
            Some(mock_plan(1, 1, false, counters)),
            None,
        )
    };
    let mut s = MockSession::new(42);
    s.vars.enable_plan_replayer_capture = true;
    s.vars.stmt_ctx_mut().original_sql = "select 1".to_owned();

    // No handle: the statement runs.
    let mut stmt = select(&counters);
    let mut rs = stmt.exec(&mut s).await.unwrap().expect("a record set");
    rs.close(&mut stmt, &mut s).await.unwrap();
    assert_eq!(counters.built.load(Ordering::SeqCst), 1);

    // A handle without tasks: the statement runs.
    s.plan_replayer_handle = Some(Arc::new(MockPlanReplayerHandle { tasks: Vec::new() }));
    let mut stmt = select(&counters);
    let mut rs = stmt.exec(&mut s).await.unwrap().expect("a record set");
    rs.close(&mut stmt, &mut s).await.unwrap();
    assert_eq!(counters.built.load(Ordering::SeqCst), 2);

    // The statement's digests: the SQL digest of its text, the plan digest `Exec` computed.
    let sql_digest = tidb_parser::normalize_digest("select 1")
        .1
        .string()
        .to_owned();
    assert_eq!(
        s.vars.stmt_ctx().sql_digest().1.string(),
        sql_digest.as_str()
    );
    let plan_digest = s
        .vars
        .stmt_ctx()
        .get_plan_digest()
        .1
        .expect("computed by Exec")
        .string()
        .to_owned();
    let task = |sql: &str, plan: &str| PlanReplayerTaskKey {
        sql_digest: sql.to_owned(),
        plan_digest: plan.to_owned(),
    };

    // Tasks that do not match (another SQL digest; the SQL digest with another plan digest):
    // the statement runs.
    s.plan_replayer_handle = Some(Arc::new(MockPlanReplayerHandle {
        tasks: vec![
            task(tidb_parser::normalize_digest("select 2, 3").1.string(), "*"),
            task(&sql_digest, "0123"),
        ],
    }));
    let mut stmt = select(&counters);
    let mut rs = stmt.exec(&mut s).await.unwrap().expect("a record set");
    rs.close(&mut stmt, &mut s).await.unwrap();
    assert_eq!(counters.built.load(Ordering::SeqCst), 3);

    // A matching capture task (any plan, or this plan): the dump task's boundary, before the
    // executor is built.
    for plan in ["*", plan_digest.as_str()] {
        s.plan_replayer_handle = Some(Arc::new(MockPlanReplayerHandle {
            tasks: vec![task(&sql_digest, plan)],
        }));
        let process_info = s.process_info.len();
        let mut stmt = select(&counters);
        let err = stmt.exec(&mut s).await.err().unwrap();
        assert_eq!(tidb_base::blocked::blocked_by(&err), Some("X"), "{err}");
        assert_eq!(counters.built.load(Ordering::SeqCst), 3);
        assert!(!stmt.executor_opened);
        assert_eq!(s.process_info.len(), process_info);
    }

    // The point get short path stops before reading the start ts.
    s.plan_replayer_handle = Some(Arc::new(MockPlanReplayerHandle {
        tasks: vec![task(&sql_digest, "*")],
    }));
    s.read_ts = u64::MAX;
    let mut stmt = ExecStmt::new(
        "select c from t where id = 1".to_owned(),
        Some(mock_plan(1, 1, true, &counters)),
        None,
    );
    stmt.ps_stmt = Some(Arc::new(parking_lot::Mutex::new(PlanCacheStmt::default())));
    let err = stmt.point_get(&mut s).await.err().unwrap();
    assert_eq!(tidb_base::blocked::blocked_by(&err), Some("X"), "{err}");
    assert_eq!(s.vars.stmt_ctx().priority, NoPriority);
    assert_eq!(counters.built.load(Ordering::SeqCst), 3);

    // Restricted SQL or the capture off: no check.
    s.vars.in_restricted_sql = true;
    let mut stmt = select(&counters);
    let mut rs = stmt.exec(&mut s).await.unwrap().expect("a record set");
    rs.close(&mut stmt, &mut s).await.unwrap();
    s.vars.in_restricted_sql = false;
    s.vars.enable_plan_replayer_capture = false;
    let mut stmt = select(&counters);
    let mut rs = stmt.exec(&mut s).await.unwrap().expect("a record set");
    rs.close(&mut stmt, &mut s).await.unwrap();
    assert_eq!(counters.built.load(Ordering::SeqCst), 5);

    // The continuous capture with a handle: SELECT and EXECUTE are captured once per
    // (SQL digest, plan digest); a statement without a node is not captured.
    s.vars.enable_plan_replayer_capture = true;
    s.vars.enable_plan_replayed_continues_capture = true;
    s.plan_replayer_handle = Some(Arc::new(MockPlanReplayerHandle { tasks: Vec::new() }));
    let mut stmt = select(&counters);
    let mut rs = stmt.exec(&mut s).await.unwrap().expect("a record set");
    rs.close(&mut stmt, &mut s).await.unwrap();
    assert_eq!(counters.built.load(Ordering::SeqCst), 6);
    assert!(check_plan_replayer_continues_capture_valid_stmt(Some(
        &ast::Stmt::Select(Box::default())
    )));
    assert!(!check_plan_replayer_continues_capture_valid_stmt(Some(
        &ast::Stmt::Begin(Box::default())
    )));
    let err = check_plan_replayer_continues_capture(&mut s).err().unwrap();
    assert_eq!(tidb_base::blocked::blocked_by(&err), Some("X"), "{err}");
    // A key already captured in this session is not sent again.
    s.vars
        .add_plan_replayer_finished_task_key(task(&sql_digest, &plan_digest));
    check_plan_replayer_continues_capture(&mut s).unwrap();
}

/// `Exec` computes the plan digest of the statement context's plan before the executor runs
/// (Go's `observeStmtBeginForTopSQL` -> `GetPlanDigest`) and keeps it there with the flat
/// plan; the point get short path of a prepared statement digests the `Execute` plan, whose
/// inner plan Go flattens at depth 1.
#[tokio::test]
async fn plan_digest_is_computed_before_execution() {
    let counters = Arc::new(Counters::default());

    // Exec: the physical plan, depth 0.
    let (normalized, digest) = {
        let mut s = MockSession::new(42);
        let plan = mock_plan(1, 1, false, &counters);
        s.vars
            .stmt_ctx_mut()
            .set_plan(Some(Arc::new(Arc::clone(&plan))));
        let mut stmt =
            crate::testutil::TestExecStmt::new("select".to_owned(), Some(plan), None).await;
        let mut rs = stmt.exec(&mut s).await.unwrap().expect("a record set");
        let (normalized, digest) = {
            let (n, d) = s.vars.stmt_ctx().get_plan_digest();
            (n.to_owned(), d.cloned().expect("a plan digest"))
        };
        assert!(normalized.starts_with("0\t"), "{normalized:?}");
        assert_eq!(digest, tidb_parser::digest_normalized(&normalized));
        assert!(s.vars.stmt_ctx().get_flat_plan().is_some());
        // A second call returns the kept digest.
        assert_eq!(
            get_plan_digest(&mut s),
            (normalized.clone(), digest.clone())
        );
        rs.close(&mut stmt, &mut s).await.unwrap();
        (normalized, digest)
    };

    // PointGet with the Execute plan in the statement context: the same operator at depth 1.
    let mut s = MockSession::new(u64::MAX);
    let plan = mock_plan(1, 1, true, &counters);
    let execute = Execute {
        name: "stmt".to_owned(),
        params: Vec::new(),
        prep_stmt: Arc::new(parking_lot::Mutex::new(PlanCacheStmt::default())),
        plan: Some(Arc::clone(&plan)),
        output_names: tidb_types::field_name::NameSlice::new(),
        stmt_text: String::new(),
    };
    s.vars.stmt_ctx_mut().set_plan(Some(Arc::new(execute)));
    let mut stmt = point_stmt(plan).await;
    let mut rs = stmt.point_get(&mut s).await.unwrap();
    let (exec_normalized, exec_digest) = {
        let (n, d) = s.vars.stmt_ctx().get_plan_digest();
        (n.to_owned(), d.cloned().expect("a plan digest"))
    };
    assert_eq!(exec_normalized, format!("1{}", &normalized[1..]));
    assert_ne!(exec_digest, digest);
    rs.close(&mut stmt, &mut s).await.unwrap();
}

/// `GetTextToLog(false)` and the lazy text of `GetOriginalSQL` with `tidb_redact_log = ON`
/// are the statement context's normalized SQL (`StmtCtx.SQLDigest`); `GetTextToLog(true)`
/// uses `parser.NormalizeKeepHint` (preserving optimizer hints for the slow log). OFF and
/// MARKER redact the original text.
#[test]
fn text_to_log_with_redact_on_is_the_normalized_sql() {
    let counters = Arc::new(Counters::default());
    let stmt = crate::testutil::TestExecStmt::new_blocking(
        "select".to_owned(),
        Some(mock_plan(1, 1, false, &counters)),
        None,
    );
    let mut s = MockSession::new(42);
    s.vars.stmt_ctx_mut().original_sql =
        "SELECT /*+ use_index(t, a) */ a, 'x' FROM t WHERE b IN (1, 2, 3);".to_owned();

    s.vars.enable_redact_log = tidb_base::errors::RedactLogDisable.to_owned();
    assert_eq!(
        stmt.get_text_to_log(&s, false),
        "SELECT /*+ use_index(t, a) */ a, 'x' FROM t WHERE b IN (1, 2, 3);"
    );
    s.vars.enable_redact_log = tidb_base::errors::RedactLogMarker.to_owned();
    assert_eq!(
        stmt.get_text_to_log(&s, false),
        "‹SELECT /*+ use_index(t, a) */ a, 'x' FROM t WHERE b IN (1, 2, 3);›"
    );

    s.vars.enable_redact_log = tidb_base::errors::RedactLogEnable.to_owned();
    let normalized = "select `a` , ? from `t` where `b` in ( ... )";
    assert_eq!(stmt.get_text_to_log(&s, false), normalized);
    assert_eq!(stmt.get_original_sql(&s).unwrap(), normalized);
    assert_eq!(s.vars.stmt_ctx().sql_digest().0, normalized);
    assert_eq!(
        stmt.get_text_to_log(&s, true),
        "select /*+ use_index(t, a) */ `a` , ? from `t` where `b` in ( ... )"
    );
}

/// Regression test: when wall-clock elapsed time exceeds `slow_threshold` (default 300ms),
/// `finish_execute_stmt` -> `log_slow_query` -> `set_slow_log_items` encodes both text and binary
/// plans (`get_plan_tree` / `get_binary_plan`), which call `BasePhysicalPlan::stats_count()`.
/// `mock_plan` and `test_plan` must populate minimal `StatsInfo` so slow-log encoding never
/// panics under CI load.
#[tokio::test]
async fn mock_plan_and_test_plan_survive_slow_log_encoding() {
    let counters = Arc::new(Counters::default());
    let mut s = MockSession::new(42);
    // Force `get_total_cost_duration()` well past default `slow_threshold` (300ms).
    s.vars.start_time = tidb_base::gostd::time::now().add(-10 * tidb_base::gostd::time::SECOND);

    let mut stmt = crate::testutil::TestExecStmt::new(
        "select".to_owned(),
        Some(mock_plan(3, 1, false, &counters)),
        None,
    )
    .await;
    let mut rs = stmt.exec(&mut s).await.unwrap().expect("a record set");
    assert_eq!(drain(&mut rs, &mut stmt, &mut s).await, vec![0, 1, 2]);
    rs.close(&mut stmt, &mut s).await.unwrap();

    // Also exercise `test_plan` directly through slow-log plan encoding.
    let plan: Arc<dyn std::any::Any + Send + Sync> = Arc::new(test_plan(PhysicalKind::NominalSort));
    s.vars.stmt_ctx_mut().set_plan(Some(plan));
    s.vars.stmt_ctx_mut().set_encoded_plan(String::new());
    s.vars.stmt_ctx_mut().set_binary_plan(String::new());
    assert!(!get_plan_tree(&mut s).is_empty());
    assert!(!get_binary_plan(&mut s).unwrap().is_empty());

    // Exercise `ExecStmt::get_sql_plan_digest` and `select::{start,stop}` lifecycle hooks (D12.0).
    let (sql_d, plan_d) = stmt.get_sql_plan_digest(&s);
    assert!(!sql_d.is_empty());
    assert!(!plan_d.is_empty());
    crate::select::start();
    crate::select::stop();
}

/// D02.1 M1 regression: `Stmt::Set` implements Go `ast.SensitiveStmtNode`, so all four
/// `ExecStmt` text-formatting paths (`get_sql_for_process_info`, `get_text_to_log`,
/// `get_lazy_stmt_text` / `get_original_sql`, and `update_prev_stmt`) must use `SecureText()`
/// (redacting `tidb_cloud_storage_uri` credentials and emitting restored SQL for ordinary `SET`).
#[test]
fn set_stmt_uses_secure_text_across_all_four_adapter_paths() {
    // Go redacts only the lower-case name (ruling R118).
    for name in ["tidb_cloud_storage_uri", "TiDB_Cloud_Storage_URI"] {
        check_storage_uri_is_redacted(name);
    }
}

fn check_storage_uri_is_redacted(name: &str) {
    let raw_secret = &format!(
        "SET {name} = 's3://bucket/path?access-key=AKIASECRET&secret-access-key=TOPSECRET&region=us-east-1'"
    );
    let parsed = tidb_parser::parse(raw_secret, &tidb_parser::ParseOptions::default()).unwrap();
    let mut stmt = ExecStmt::new(raw_secret.to_owned(), None, None);
    stmt.stmt_node = Some(Arc::new(parsed.stmts.into_iter().next().unwrap()));

    let mut s = MockSession::new(77);
    s.vars.stmt_ctx_mut().original_sql = raw_secret.to_owned();
    let expected_redacted = format!(
        "SET @@SESSION.`{name}`=s3://bucket/path?access-key=xxxxxx&region=us-east-1&secret-access-key=xxxxxx"
    );
    let expected_redacted = expected_redacted.as_str();

    for rmode in [
        tidb_base::errors::RedactLogDisable,
        tidb_base::errors::RedactLogMarker,
    ] {
        s.vars.enable_redact_log = rmode.to_owned();
        let proc_sql = stmt.get_sql_for_process_info();
        let log_sql = stmt.get_text_to_log(&s, false);
        let log_sql_hint = stmt.get_text_to_log(&s, true);
        let lazy_sql = stmt.get_original_sql(&s).unwrap();
        stmt.update_prev_stmt(&mut s);
        let prev_sql = String::from_utf8(
            tidb_sessionctx::variable::lazy_text::LazyStmtText::string(s.vars.prev_stmt.as_mut()),
        )
        .unwrap();

        for (label, got) in [
            ("process_info", &proc_sql),
            ("text_to_log(false)", &log_sql),
            ("text_to_log(true)", &log_sql_hint),
            ("lazy_stmt_text", &lazy_sql),
            ("prev_stmt", &prev_sql),
        ] {
            assert_eq!(got, expected_redacted, "rmode={rmode} path={label}");
            assert!(
                !got.contains("AKIASECRET") && !got.contains("TOPSECRET"),
                "secret leaked in rmode={rmode} path={label}: {got}"
            );
        }
    }

    // With tidb_redact_log = ON, Go uses the normalized SQL (not SecureText) for logs/lazy/prev,
    // while process info still uses SecureText.
    s.vars.enable_redact_log = tidb_base::errors::RedactLogEnable.to_owned();
    let normalized = s.vars.stmt_ctx().sql_digest().0.to_owned();
    assert_eq!(stmt.get_sql_for_process_info(), expected_redacted);
    assert_eq!(stmt.get_text_to_log(&s, false), normalized);
    assert_eq!(stmt.get_original_sql(&s).unwrap(), normalized);
    stmt.update_prev_stmt(&mut s);
    let prev_on = String::from_utf8(tidb_sessionctx::variable::lazy_text::LazyStmtText::string(
        s.vars.prev_stmt.as_mut(),
    ))
    .unwrap();
    assert_eq!(prev_on, normalized);

    // Ordinary SET shows restored SQL (not original raw SQL) across all four paths, matching Go.
    let raw_plain = "SET sql_mode = 'STRICT_TRANS_TABLES'";
    let parsed_plain =
        tidb_parser::parse(raw_plain, &tidb_parser::ParseOptions::default()).unwrap();
    let mut stmt_plain = ExecStmt::new(raw_plain.to_owned(), None, None);
    stmt_plain.stmt_node = Some(Arc::new(parsed_plain.stmts.into_iter().next().unwrap()));
    s.vars.enable_redact_log = tidb_base::errors::RedactLogDisable.to_owned();
    s.vars.stmt_ctx_mut().original_sql = raw_plain.to_owned();
    let expected_plain = "SET @@SESSION.`sql_mode`=_UTF8MB4'STRICT_TRANS_TABLES'";
    assert_eq!(stmt_plain.get_sql_for_process_info(), expected_plain);
    assert_eq!(stmt_plain.get_text_to_log(&s, false), expected_plain);
    assert_eq!(stmt_plain.get_original_sql(&s).unwrap(), expected_plain);
    stmt_plain.update_prev_stmt(&mut s);
    let prev_plain = String::from_utf8(tidb_sessionctx::variable::lazy_text::LazyStmtText::string(
        s.vars.prev_stmt.as_mut(),
    ))
    .unwrap();
    assert_eq!(prev_plain, expected_plain);
}
