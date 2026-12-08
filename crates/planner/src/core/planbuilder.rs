//! go-file: pkg/planner/core/planbuilder.go
//!
//! The VS1-10 skeleton of the plan builder: the `PlanBuilder` state the SELECT builder
//! (VS1-21) fills, its construction / reuse, the visit-info helpers and `Build`'s dispatch.
//! `Build` sends a SELECT to `buildSelect` (D09.1, VS1-21) and every other statement to its
//! block; until those are ported each arm is a boundary stub.
//!
//! - `b.ctx` / `b.is`: the planner gets `&mut PlanCtx` per call (`M-CTX`); the InfoSchema is
//!   D06.3 part 2 (VS1-17).
//! - `hint.QBHintHandler` / `QBHintBuildState` are the hint skeleton (D13.3, `crate::hint`);
//!   `SessionVars.PlannerSelectBlockAsName` (the query block names the hints generated from a
//!   plan read, SQL bindings D13.2) is not on the Rust session vars.

use std::collections::{BTreeMap, HashMap};

use std::sync::Arc;
use tidb_base::Error;
use tidb_base::blocked::blocked;

use tidb_base::dbterror::plannererrors::{ErrInternal, ErrKeyDoesNotExist};
use tidb_base::{Arg, errors, go_args, kv, mysql};
use tidb_execdetails::execdetails::RuntimeStatsColl;
use tidb_model::{StatePublic, TableInfo};
use tidb_parser::ast::{
    ColumnName, ExecuteStmt, ExplainStmt, Expr, IndexHint, IndexHintScope, IndexHintType, KillStmt,
    Op, SelectLockInfo, SelectLockType, SelectStmt, SetSessionStatesStmt, Stmt,
};
use tidb_parser::model::CIStr;
use tidb_sessionctx::variable::names::TiDBIsolationReadEngines;
use tidb_types::datum::Datum;
use tidb_types::explain_format::{ExplainFormatCostTrace, ExplainFormatTrueCardCost};
use tidb_types::field_name::NameSlice;

use crate::PhysicalPlanRef;
use crate::arena::PlanId;
use crate::core::common_plans::{Execute, Explain, Simple};
use crate::core::plan_cache_utils::{InfoSchemaLookup, get_prepared_stmt};
use crate::core::preprocess::InfoSchemaHandle;
use crate::core::resolve::new_node_w_with_ctx;
use crate::core::rule::logical_rules::FlagPruneColumns;
use crate::hint::{HintedTable, PlanHints, QBHintBuildState, QBHintHandler};
use crate::planctx::PlanCtx;
use crate::util::path::{INDEX_LOOK_UP_PUSH_DOWN_BY_HINT, INDEX_LOOK_UP_PUSH_DOWN_BY_SYS_VAR};
use crate::util::{AccessPath, HandleCols};
use tidb_sessionctx::stmtctx::TableEntry;
use tidb_sessionctx::variable::session::SessionVars;

use crate::core::expression_rewriter::{ByAddr, CheckSelectColumnPrivOption, ClauseCode};
use crate::core::logical_plan_builder::WindowSpecW;
use crate::core::resolve::ContextRef;

/// visitInfo is used for privilege check.
#[derive(Clone, Debug, Default)]
pub struct VisitInfo {
    /// privilege.
    pub privilege: u64,
    /// db.
    pub db: String,
    /// table.
    pub table: String,
    /// column.
    pub column: String,
    /// err: the error `CheckPrivilege` returns when the privilege is missing (the full
    /// error: the client sees its code and SQLSTATE).
    pub err: Option<Error>,
    /// alterWritable.
    pub alter_writable: bool,
    /// dynamicPrivs.
    pub dynamic_privs: Vec<String>,
    /// dynamicWithGrant.
    pub dynamic_with_grant: bool,
    /// `true` when this entry was added solely for table-read `SELECT` privilege registration
    /// (ruling R29, at a data-source / PointGet boundary) and not also registered by Go's own
    /// path (such as lowercase `count(...)` via `collectPrivsForCount`). `get_db_table_info`
    /// skips `table_read_check_only` entries so `StmtCtx.Tables` /
    /// `statements_summary.TABLE_NAMES` matches Go v8.5.8 while keeping table-read privilege
    /// enforcement (ruling R29) unchanged (#892).
    // glue: table-read-check-only marker so GetDBTableInfo matches Go without altering privilege checks (#892)
    pub table_read_check_only: bool,
}

impl VisitInfo {
    /// Go compares `err` by identity (`==` on the interface); Rust errors have no identity,
    /// so two errors are equal when their code and message are.
    // go: visitInfo.Equals L2 (err compared by code and message: Rust errors have no identity)
    pub fn equals(&self, other: &VisitInfo) -> bool {
        self.privilege == other.privilege
            && self.db == other.db
            && self.table == other.table
            && self.column == other.column
            && match (&self.err, &other.err) {
                (None, None) => true,
                (Some(a), Some(b)) => a.code() == b.code() && a.error() == b.error(),
                _ => false,
            }
            && self.alter_writable == other.alter_writable
            && self.dynamic_privs == other.dynamic_privs
            && self.dynamic_with_grant == other.dynamic_with_grant
    }
}

/// `appendVisitInfoIsRestrictedUser` asks the privilege manager (D04.1) whether a user is
/// RESTRICTED (SEM).
// glue: stub of appendVisitInfoIsRestrictedUser, blocked-by:D04.1 (privilege manager, SEM)
pub fn append_visit_info_is_restricted_user() -> Result<(), Error> {
    Err(blocked(
        "D04.1",
        "appendVisitInfoIsRestrictedUser (privilege manager)",
    ))
}

/// GetDBTableInfo gets the accessed dbs and tables info.
// go: GetDBTableInfo L2 (skips table_read_check_only entries so StmtCtx.Tables matches Go while keeping table-read privilege checks (R29), #892)
pub fn get_db_table_info(visit_info: &[VisitInfo]) -> Vec<TableEntry> {
    let mut tables: Vec<TableEntry> = Vec::new();
    let exists_func = |tbls: &[TableEntry], tbl: &TableEntry| tbls.iter().any(|t| t == tbl);
    for v in visit_info {
        if v.table_read_check_only || (v.db.is_empty() && v.table.is_empty()) {
            // Skip table-read-check-only entries (not in Go's visitInfo) and dynamic privileges.
            continue;
        }

        let tbl = TableEntry {
            db: v.db.clone(),
            table: v.table.clone(),
        };
        if !exists_func(&tables, &tbl) {
            tables.push(tbl);
        }
    }
    tables
}

/// handleColHelper is used to collect the handle columns of the tables in a query block
/// (SELECT ... FOR UPDATE and the DML statements read them).
#[derive(Debug, Default)]
pub struct HandleColHelper {
    /// id2HandleMapStack (a nil map is `None`).
    pub id2_handle_map_stack: Vec<Option<HashMap<i64, Vec<HandleCols>>>>,
    /// stackTail.
    pub stack_tail: usize,
}

impl HandleColHelper {
    // go: handleColHelper.resetForReuse L1
    pub fn reset_for_reuse(&mut self) {
        self.id2_handle_map_stack.clear();
        self.stack_tail = 0;
    }

    // go: handleColHelper.popMap L1
    pub fn pop_map(&mut self) -> Option<HashMap<i64, Vec<HandleCols>>> {
        let ret = self.id2_handle_map_stack[self.stack_tail - 1].take();
        self.stack_tail -= 1;
        self.id2_handle_map_stack.truncate(self.stack_tail);
        ret
    }

    // go: handleColHelper.pushMap L1
    pub fn push_map(&mut self, m: Option<HashMap<i64, Vec<HandleCols>>>) {
        self.id2_handle_map_stack.push(m);
        self.stack_tail += 1;
    }

    // go: handleColHelper.mergeAndPush L1
    pub fn merge_and_push(
        &mut self,
        m1: Option<&HashMap<i64, Vec<HandleCols>>>,
        m2: Option<&HashMap<i64, Vec<HandleCols>>>,
    ) {
        let cap = m1.map_or(0, HashMap::len).max(m2.map_or(0, HashMap::len));
        let mut new_map: HashMap<i64, Vec<HandleCols>> = HashMap::with_capacity(cap);
        for (k, v) in m1.into_iter().flatten() {
            new_map.insert(*k, v.clone());
        }
        for (k, v) in m2.into_iter().flatten() {
            new_map.entry(*k).or_default().extend(v.iter().cloned());
        }
        self.push_map(Some(new_map));
    }

    // go: handleColHelper.tailMap L1
    pub fn tail_map(&self) -> Option<&HashMap<i64, Vec<HandleCols>>> {
        self.id2_handle_map_stack[self.stack_tail - 1].as_ref()
    }
}

/// PlanBuilder builds Plan from an ast.Node.
/// It just builds the ast node straightforwardly.
///
/// The fields of the SELECT builder (VS1-21); the fields of the other statements, of hints
/// (D13.3), CTEs (D09.5), subqueries (D09.6), windows and aggregations (D09.4) come with
/// those blocks (D09.1 spec §3).
#[derive(Debug, Default)]
pub struct PlanBuilder<'ast> {
    /// is: the InfoSchema of the statement (`Init`'s argument).
    pub is: Option<InfoSchemaHandle>,
    /// The domain's newest InfoSchema for the metadata lock (`domain.GetDomain(sctx)` in
    /// `tryLockMDLAndUpdateSchemaIfNecessary`): the caller hands it in, as to the
    /// preprocessor (`with_domain_info_schema`).
    pub domain_is: Option<InfoSchemaHandle>,
    /// The raw SQL bytes the statement's AST was parsed from: Go keeps a node's text and
    /// parse-time `Encoding` in the node (`ast.Node.SetText(enc, raw)`), while the Rust AST
    /// keeps byte spans into these raw bytes.
    pub raw_sql: &'ast [u8],
    /// Parse/prepare-time `character_set_client` encoding used to lazily decode `SelectField`
    /// spans (`None` defaults to `Encoding::UTF8`).
    pub client_enc: Option<tidb_parser::gocharset::encoding::Encoding>,
    /// visitInfo is used for privilege check.
    pub visit_info: Vec<VisitInfo>,
    /// Session user and host from `SessionVars.user` (populated in `init`), used when
    /// formatting privilege-denied errors (`1142` / `1143`).
    pub user_name: String,
    pub host_name: String,
    /// optFlag.
    pub opt_flag: u64,
    /// isForUpdateRead should be true in either of the following situations
    /// 1. use `inside insert`, `update`, `delete` or `select for update` statement
    /// 2. isolation level is RC
    pub is_for_update_read: bool,
    /// qbOffset is the offsets of current processing select stmts.
    pub qb_offset: Vec<isize>,
    /// isSampling indicates whether the query is sampling.
    pub is_sampling: bool,
    /// noDecorrelate.
    pub no_decorrelate: bool,
    /// disableSubQueryPreprocessing indicates whether to pre-process uncorrelated sub-queries in rewriting stage.
    pub disable_sub_query_preprocessing: bool,
    /// allowBuildCastArray indicates whether allow cast(... as ... array).
    pub allow_build_cast_array: bool,
    /// curClause: the clause being built (the expression rewriter's error texts, D09.2).
    pub cur_clause: ClauseCode,
    /// checkColPriv.
    pub check_col_priv: CheckSelectColumnPrivOption,
    /// colMapper stores the column that must be pre-resolved, keyed by the `ColumnNameExpr`
    /// node's identity (Go: the node pointer; D09.2 spec §3 item 4): the key borrows the
    /// node from the statement's AST (`'ast`).
    pub col_mapper: HashMap<ByAddr<'ast, ColumnName>, usize>,
    /// inStraightJoin represents whether the current "SELECT" statement has
    /// "STRAIGHT_JOIN" option.
    pub in_straight_join: bool,
    /// handleHelper records the handle column position for tables. Delete/Update/SelectLock/UnionScan may need this information.
    /// It collects the information by the following procedure:
    ///
    /// ```text
    ///   Since we build the plan tree from bottom to top, we maintain a stack to record the current handle information.
    ///   If it's a dataSource/tableDual node, we create a new map.
    ///   If it's an aggregation, we pop the map and push a nil map since no handle information left.
    ///   If it's a union, we pop all children's and push a nil map.
    ///   If it's a join, we pop its children's out then merge them and push the new map to stack.
    ///   If we meet a subquery, it's clearly that it's an independent problem so we just pop one map out when we finish building the subquery.
    /// ```
    pub handle_helper: HandleColHelper,
    /// allNames: the output names of the plans the query blocks being built read
    /// (`evalDefaultExpr` reads them, D09.15).
    pub all_names: Vec<NameSlice>,
    /// hintProcessor: the query block hints of the statement (`hint.QBHintHandler`, D13.3),
    /// shared by the build rounds of one statement (it keeps only AST-derived metadata).
    pub hint_processor: Option<Arc<QBHintHandler>>,
    /// hintState: the per-build state of the query block hints (`hint.QBHintBuildState`),
    /// created by `Init` when there is a hint processor.
    pub hint_state: Option<QBHintBuildState>,
    /// tableHintInfo: stack of active per-SELECT `PlanHints` (`pushTableHints` / `popTableHints`).
    /// Shared via `Arc` so every `LogicalJoin` in the same query block holds the same pointer
    /// (matching Go's `*hint.TableHints` pointer identity in `CheckAndGenerateLeadingHint`).
    pub table_hint_info: Vec<Arc<PlanHints>>,
    /// subQueryHintFlags: accumulated subquery hint flags (`HintFlagSemiJoinRewrite` / `HintFlagNoDecorrelate`).
    pub sub_query_hint_flags: u64,
    /// resolveCtx: the statement's semantic resolve context (`resolve.Context`), populated by
    /// the preprocessor and read by `tblInfoFromCol` for `ONLY_FULL_GROUP_BY` functional
    /// dependency checks.
    pub resolve_ctx: Option<ContextRef>,
    /// windowSpecs: resolved named window specifications of the current SELECT in declaration
    /// order (`M-MAPORDER`), indexed by lower-case window name via `window_spec_index`.
    pub window_specs: Vec<WindowSpecW<'ast>>,
    /// Index from lower-case window name to position in `window_specs`.
    pub window_spec_index: BTreeMap<String, usize>,
    /// R32 (D5 option A): maps each implicit hidden `_tidb_rowid` column's `unique_id` to its
    /// physical lowercase table name so `precollect_col_names` enforces full-table `SELECT`
    /// without polluting `FieldName.orig_tbl_name` (which stays `""` on the MySQL wire, matching Go).
    pub rowid_orig_tbl: BTreeMap<i64, String>,
}

/// PlanBuilderOpt is used to adjust the plan builder.
pub trait PlanBuilderOpt {
    /// Apply.
    // glue: interface method of PlanBuilderOpt
    fn apply(&self, builder: &mut PlanBuilder<'_>);
}

/// PlanBuilderOptNoExecution means the plan builder should not run any executor during Build().
#[derive(Clone, Copy, Debug, Default)]
pub struct PlanBuilderOptNoExecution;

impl PlanBuilderOpt for PlanBuilderOptNoExecution {
    /// Apply implements the interface PlanBuilderOpt.
    // go: PlanBuilderOptNoExecution.Apply L1
    fn apply(&self, builder: &mut PlanBuilder<'_>) {
        builder.disable_sub_query_preprocessing = true;
    }
}

/// PlanBuilderOptAllowCastArray means the plan builder should allow build cast(... as ... array).
#[derive(Clone, Copy, Debug, Default)]
pub struct PlanBuilderOptAllowCastArray;

impl PlanBuilderOpt for PlanBuilderOptAllowCastArray {
    /// Apply implements the interface PlanBuilderOpt.
    // go: PlanBuilderOptAllowCastArray.Apply L1
    fn apply(&self, builder: &mut PlanBuilder<'_>) {
        builder.allow_build_cast_array = true;
    }
}

/// NewPlanBuilder creates a new PlanBuilder.
///
/// Go also allocates `outerCTEs`, `colMapper`, `handleHelper` and `correlatedAggMapper`;
/// those fields come with the SELECT builder (VS1-21).
// go: NewPlanBuilder L1
pub fn new_plan_builder<'ast>(opts: &[&dyn PlanBuilderOpt]) -> PlanBuilder<'ast> {
    let mut builder = PlanBuilder::default();
    for opt in opts {
        opt.apply(&mut builder);
    }
    builder
}

/// Collects `CONNECTION_ADMIN` dynamic privilege visit info for `KILL <id>` when targeting
/// another user's session (matching Go `PlanBuilder.Build` `*ast.KillStmt`).
// go-part: PlanBuilder.Build (KillStmt; auto-analyze & SEM checks omitted until ported)
pub fn collect_kill_visit_info(
    sm: Option<&dyn tidb_sessionctx::session_mgr::SessionManager>,
    login_user: Option<&str>,
    connection_id: u64,
    has_expr: bool,
) -> Vec<VisitInfo> {
    let mut visit_info = Vec::new();
    if let Some(sm) = sm
        && !has_expr
        && let Some(pi) = sm.get_process_info(connection_id)
        && let Some(user) = login_user
        && pi.user != user
    {
        let err = tidb_base::dbterror::plannererrors::ErrSpecificAccessDenied
            .gen_with_stack_by_args(tidb_base::go_args!["SUPER or CONNECTION_ADMIN"]);
        crate::core::logical_plan_builder::append_dynamic_visit_info(
            &mut visit_info,
            vec!["CONNECTION_ADMIN".to_owned()],
            false,
            Some(err),
        );
    }
    visit_info
}

/// Shared `KILL` privilege check (allows when `privilege_manager` is `None`, matching the
/// new stack's `check_build_privileges_and_mode`).
// glue: shared Kill privilege check across new stack and PoC
pub fn check_kill_privilege(
    active_roles: &[tidb_parser::auth::RoleIdentity],
    privilege_manager: Option<&dyn tidb_privilege::PrivilegeManager>,
    session_manager: Option<&dyn tidb_sessionctx::session_mgr::SessionManager>,
    login_user: Option<&str>,
    connection_id: u64,
    has_expr: bool,
) -> Result<(), Error> {
    let Some(pm) = privilege_manager else {
        return Ok(());
    };
    let visit_info = collect_kill_visit_info(session_manager, login_user, connection_id, has_expr);
    crate::core::optimizer::check_privilege(active_roles, pm, &visit_info)
}

impl<'ast> PlanBuilder<'ast> {
    /// Init initialize a PlanBuilder.
    /// Return the original PlannerSelectBlockAsName as well, callers decide if
    /// PlannerSelectBlockAsName should be restored after using this builder.
    // go: PlanBuilder.Init L1
    pub fn init(
        &mut self,
        vars: &mut SessionVars,
        is: Option<InfoSchemaHandle>,
        processor: Option<Arc<QBHintHandler>>,
    ) -> Option<Vec<crate::hint::HintTable>> {
        self.is = is;
        let saved_block_names = vars.planner_select_block_as_name.take();
        if let Some(processor) = &processor {
            let max_off = processor.max_select_stmt_offset().max(0) as usize;
            vars.planner_select_block_as_name =
                Some(vec![crate::hint::HintTable::default(); max_off + 1]);
            self.hint_state = Some(processor.new_build_state());
        } else {
            vars.planner_select_block_as_name = Some(Vec::new());
        }
        self.hint_processor = processor;
        self.is_for_update_read = vars.is_pessimistic_read_consistency();
        self.no_decorrelate = vars.enable_no_decorrelate_in_select;
        (self.user_name, self.host_name) =
            tidb_parser::auth::get_user_and_host_name(vars.user.as_ref());
        saved_block_names
    }

    /// ResetForReuse reset the plan builder, put it into pool for reuse.
    /// After reset for reuse, the object should be equal to a object returned by NewPlanBuilder().
    // go: PlanBuilder.ResetForReuse L1
    pub fn reset_for_reuse(&mut self) -> &mut PlanBuilder<'ast> {
        // Reset ALL the fields.
        *self = PlanBuilder::default();
        self.no_decorrelate = false;
        self
    }

    /// Build builds the ast node to a Plan.
    ///
    /// The logical plans are in the planning context's arena: a SELECT returns the root's
    /// [`PlanId`]. The other statements (and `SELECT ... INTO`, set operations) are boundary
    /// stubs of their blocks. Go sets `b.resolveCtx` here; only the lock clause and the
    /// write path read it, which are boundary stubs, so the builder does not keep it.
    // go: PlanBuilder.Build L2 (only SELECT is built; the other statements are boundary stubs)
    pub fn build(&mut self, ctx: &mut PlanCtx<'_>, node: &'ast Stmt) -> Result<PlanId, Error> {
        self.opt_flag |= FlagPruneColumns;
        match node {
            Stmt::Select(x) => {
                if x.select_into_opt.is_some() {
                    // glue: blocked-by:D09.16 (SELECT ... INTO: buildSelectInto)
                    return Err(blocked("D09.16", "SELECT ... INTO (buildSelectInto)"));
                }
                self.build_select(ctx, x)
            }
            Stmt::SetOpr(_) => {
                // glue: blocked-by:D09.5 (set operations: buildSetOpr)
                Err(blocked("D09.5", "a set operation (buildSetOpr)"))
            }
            Stmt::Use(raw) => {
                if raw.db_name.is_empty() {
                    return Err(tidb_base::dbterror::plannererrors::ErrNoDB.clone());
                }
                Err(blocked("D12.12", "the Simple plan"))
            }
            _ => Err(blocked("D12.12", "the plan of this statement")),
        }
    }

    /// `PlanBuilder.buildSimple` (`pkg/planner/core/planbuilder.go:3848`): builds a [`Simple`]
    /// physical plan for non-relational statements (`KILL`, `BEGIN`, `COMMIT`, `ROLLBACK`, `USE`).
    // go: PlanBuilder.buildSimple L2 (covers KillStmt, BeginStmt, CommitStmt, RollbackStmt, and UseStmt; ACL/BRIE/Flush/stale-read AS OF remain stubs)
    pub fn build_simple(&mut self, ctx: &mut PlanCtx<'_>, node: &Stmt) -> Result<Simple, Error> {
        let resolve_ctx = self.resolve_ctx.as_ref().map(Arc::clone);
        match node {
            Stmt::Kill(raw) => Ok(self.build_kill(ctx, raw)),
            Stmt::Begin(raw) => {
                let read_ts = ctx
                    .vars
                    .state
                    .txn_read_ts
                    .as_ref()
                    .map_or(0, |t| t.peak_txn_read_ts());
                let stale_reason = if raw.as_of.is_some() {
                    Some("START TRANSACTION ... AS OF")
                } else if read_ts == 0
                    && ctx.vars.enable_external_ts_read
                    && !ctx.vars.in_restricted_sql
                {
                    Some("external timestamp read in BEGIN")
                } else {
                    None
                };
                if let Some(reason) = stale_reason {
                    return Err(blocked("D05.4", reason));
                }
                let stale_txn_start_ts = if read_ts > 0 {
                    // consume read ts here
                    tidb_sessionctx::variable::session_state::TxnReadTS::use_txn_read_ts(
                        ctx.vars.state.txn_read_ts.as_mut(),
                    );
                    read_ts
                } else {
                    0
                };
                Ok(Simple::from_begin(
                    ctx,
                    raw,
                    stale_txn_start_ts,
                    resolve_ctx,
                ))
            }
            Stmt::Commit(raw) => Ok(Simple::from_commit(ctx, raw, resolve_ctx)),
            Stmt::Rollback(raw) => Ok(Simple::from_rollback(ctx, raw, resolve_ctx)),
            Stmt::Use(raw) => {
                if raw.db_name.is_empty() {
                    return Err(tidb_base::dbterror::plannererrors::ErrNoDB.clone());
                }
                Ok(Simple::from_use(ctx, raw, resolve_ctx))
            }
            _ => Err(blocked("D12.12", "the Simple plan of this statement")),
        }
    }

    /// Privilege-checked `KILL` builder (Go `PlanBuilder.buildSimple` `*ast.KillStmt` arm).
    // go-part: PlanBuilder.buildSimple (KillStmt; auto-analyze & SEM checks omitted until ported)
    pub fn build_kill(&mut self, ctx: &PlanCtx<'_>, raw: &KillStmt) -> Simple {
        self.visit_info.extend(collect_kill_visit_info(
            ctx.session_manager.as_deref(),
            ctx.vars.user.as_ref().map(|u| u.username.as_str()),
            raw.connection_id,
            raw.expr.is_some(),
        ));
        let mut simple = Simple::from_kill(ctx, raw);
        simple.resolve_ctx = self.resolve_ctx.as_ref().map(Arc::clone);
        simple
    }

    /// Builds a [`Simple`] plan for `SET SESSION_STATES` (Go `PlanBuilder.Build` `*ast.SetSessionStatesStmt` arm).
    // go-part: PlanBuilder.Build (SetSessionStatesStmt)
    pub fn build_set_session_states(
        &mut self,
        ctx: &PlanCtx<'_>,
        raw: &SetSessionStatesStmt,
    ) -> Simple {
        let mut simple = Simple::from_set_session_states(ctx, raw);
        simple.resolve_ctx = self.resolve_ctx.as_ref().map(Arc::clone);
        simple
    }

    /// buildExplainPlan builds an `Explain` plan for `target_plan`.
    // go: PlanBuilder.buildExplainPlan L1 [M-CTX]
    pub fn build_explain_plan(
        &mut self,
        target_plan: Option<PhysicalPlanRef>,
        format: &str,
        explain_rows: Vec<Vec<String>>,
        analyze: bool,
        runtime_stats: Option<Arc<RuntimeStatsColl>>,
    ) -> Result<Explain, Error> {
        let format = format.to_lowercase();
        if format == ExplainFormatTrueCardCost && !analyze {
            return Err(errors::errorf(
                "'explain format=%s' cannot work without 'analyze', please use 'explain analyze format=%s'",
                &[
                    Arg::go_string(format.as_bytes().to_vec()),
                    Arg::go_string(format.as_bytes().to_vec()),
                ],
            ));
        }
        let mut p = Explain {
            target_plan,
            format,
            analyze,
            explain_rows,
            runtime_stats_coll: runtime_stats,
            ..Default::default()
        };
        p.prepare_schema()?;
        Ok(p)
    }

    /// buildExplain builds an `Explain` plan by optimizing the inner statement.
    // go: PlanBuilder.buildExplain L1 [M-CTX]
    pub fn build_explain(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        explain: &mut ExplainStmt,
        is: &dyn InfoSchemaLookup,
    ) -> Result<Explain, Error> {
        if matches!(explain.stmt, Stmt::Show(_)) {
            return Err(blocked("D09.16", "PlanBuilder.buildShow"));
        }
        let is_cost_trace = explain.format.eq_ignore_ascii_case(ExplainFormatCostTrace);
        let origin_trace = ctx.vars.stmt_ctx().enable_optimize_trace;
        if is_cost_trace {
            ctx.vars.stmt_ctx_mut().enable_optimize_trace = true;
        }
        let resolve_ctx = self.resolve_ctx.clone().unwrap_or_default();
        let mut node_w = new_node_w_with_ctx(&mut explain.stmt, resolve_ctx);
        node_w.set_raw_sql(
            self.raw_sql,
            self.client_enc
                .unwrap_or(tidb_parser::gocharset::encoding::Encoding::UTF8),
        );
        let opt_res = crate::optimize::optimize_stmt_for_explain(ctx, &mut node_w, is);
        if is_cost_trace {
            ctx.vars.stmt_ctx_mut().enable_optimize_trace = origin_trace;
        }
        let (opt_plan, _) = opt_res?;
        let target_plan = match opt_plan {
            crate::optimize::OptimizedPlan::Physical(p) => Some(p),
            crate::optimize::OptimizedPlan::Execute(e) => e.plan,
        };
        self.build_explain_plan(
            target_plan,
            &explain.format,
            Vec::new(),
            explain.analyze,
            None,
        )
    }

    /// buildExecute: the `Execute` plan of an `EXECUTE` statement. `Build` returns no plan
    /// yet (its arms are other blocks), so `OptimizeExecStmt` calls this arm directly.
    ///
    /// The text protocol's `USING @var, ...` needs the expression rewriter (`b.rewrite`, D09.2);
    /// the binary protocol's arguments are the values of constants (see [`Execute`]).
    // go: PlanBuilder.buildExecute L2 (USING variables need the expression rewriter; the binary arguments are values)
    pub fn build_execute(&mut self, vars: &SessionVars, v: &ExecuteStmt) -> Result<Execute, Error> {
        let mut params: Vec<Datum> = Vec::with_capacity(v.using_vars.len());
        if !v.using_vars.is_empty() {
            // newExpr, _, err := b.rewrite(ctx, expr, nil, nil, true) for each variable.
            // glue: blocked-by:D09.2 (the expression rewriter, b.rewrite of EXECUTE ... USING)
            return Err(blocked("D09.2", "b.rewrite of EXECUTE ... USING"));
        }

        let prep_stmt = get_prepared_stmt(v, vars)?;
        if let Some(args) = &v.binary_args {
            // v.BinaryArgs.([]expression.Expression): Go's type assertion panics on another
            // type; the session always sets the values.
            let Some(args) = args.downcast_ref::<Vec<Datum>>() else {
                return Err(tidb_base::errors::new(
                    "invalid EXECUTE binary arguments".to_owned(),
                ));
            };
            params = args.clone();
        }
        Ok(Execute {
            name: v.name.clone(),
            params,
            prep_stmt,
            plan: None,
            output_names: NameSlice::default(),
        })
    }

    /// GetOptFlag gets the OptFlag of the PlanBuilder.
    // go: PlanBuilder.GetOptFlag L1
    pub fn get_opt_flag(&self) -> u64 {
        if self.is_sampling {
            // Disable logical optimization to avoid the optimizer
            // push down/eliminate operands like Selection, Limit or Sort.
            return 0;
        }
        self.opt_flag
    }

    /// GetVisitInfo gets the visitInfo of the PlanBuilder.
    // go: PlanBuilder.GetVisitInfo L1
    pub fn get_visit_info(&self) -> &[VisitInfo] {
        &self.visit_info
    }

    /// GetIsForUpdateRead gets if the PlanBuilder use forUpdateRead
    // go: PlanBuilder.GetIsForUpdateRead L1
    pub fn get_is_for_update_read(&self) -> bool {
        self.is_for_update_read
    }

    /// GetHintState gets the HintState from the PlanBuilder.
    // go: PlanBuilder.GetHintState L1
    pub fn get_hint_state(&self) -> Option<&QBHintBuildState> {
        self.hint_state.as_ref()
    }

    /// HandleUnusedViewHints appends warnings for unused view hints in the current build.
    ///
    /// The warning handler Go's hint processor keeps is the statement context (`vars`).
    // go: PlanBuilder.HandleUnusedViewHints L1 [M-CTX]
    pub fn handle_unused_view_hints(&self, vars: &SessionVars) {
        let Some(hp) = &self.hint_processor else {
            return;
        };
        let sc = vars.stmt_ctx();
        let warns = hp.handle_unused_view_hints(self.hint_state.as_ref(), Some(sc), Vec::new());
        hp.set_warns(Some(sc), &warns);
    }

    // go: PlanBuilder.getSelectOffset L1
    pub fn get_select_offset(&self) -> isize {
        if let Some(o) = self.qb_offset.last() {
            return *o;
        }
        -1
    }

    // go: PlanBuilder.pushSelectOffset L1
    pub fn push_select_offset(&mut self, offset: isize) {
        self.qb_offset.push(offset);
    }

    // go: PlanBuilder.popSelectOffset L1
    pub fn pop_select_offset(&mut self) {
        self.qb_offset.pop();
    }

    /// detectSelectAgg detects an aggregate function or GROUP BY clause.
    // go: PlanBuilder.detectSelectAgg L1
    pub fn detect_select_agg(&self, sel: &SelectStmt) -> bool {
        if sel.group_by.is_some() {
            return true;
        }
        for f in &sel.fields.fields {
            if f.wild_card.is_some() {
                continue;
            }
            if f.expr.as_ref().is_some_and(has_agg_flag) {
                return true;
            }
        }
        if let Some(h) = &sel.having
            && has_agg_flag(&h.expr)
        {
            return true;
        }
        if let Some(o) = &sel.order_by {
            for item in &o.items {
                if has_agg_flag(&item.expr) {
                    return true;
                }
            }
        }
        false
    }

    /// `detectAggInExprNode`: the `AggregateFuncExtractor` visitor of `util.go` (D09.4);
    /// the flag check below answers whether any aggregate is inside.
    // go: PlanBuilder.detectAggInExprNode L2 (the AST has no visitor: a recursive check of the aggregate flag)
    pub fn detect_agg_in_expr_node(&self, exprs: &[Expr]) -> bool {
        exprs.iter().any(has_agg_flag)
    }

    // go: PlanBuilder.detectSelectWindow L1
    pub fn detect_select_window(&self, sel: &SelectStmt) -> bool {
        for f in &sel.fields.fields {
            if f.expr.as_ref().is_some_and(has_window_flag) {
                return true;
            }
        }
        if let Some(o) = &sel.order_by {
            for item in &o.items {
                if has_window_flag(&item.expr) {
                    return true;
                }
            }
        }
        false
    }
}

/// `ast.HasWindowFlag`: whether a window function is in `e`, outside subqueries (the parser
/// sets `FlagHasWindowFunc` bottom-up; the Rust AST has no flags, D02.2).
// glue: ast.HasWindowFlag over the Rust AST (parser flags, D02.2)
pub fn has_window_flag(e: &Expr) -> bool {
    match e {
        Expr::Window(_) => true,
        Expr::Aggregate(a) => a.args.iter().any(has_window_flag),
        Expr::Binary(b) => has_window_flag(&b.l) || has_window_flag(&b.r),
        Expr::Unary(u) => has_window_flag(&u.v),
        Expr::Paren(p) => has_window_flag(p),
        Expr::FuncCall(f) => f.args.iter().any(has_window_flag),
        Expr::FuncCast(c) => has_window_flag(&c.expr),
        Expr::IsNull(x) => has_window_flag(&x.expr),
        Expr::IsTruth(x) => has_window_flag(&x.expr),
        Expr::Between(x) => {
            has_window_flag(&x.expr) || has_window_flag(&x.left) || has_window_flag(&x.right)
        }
        Expr::PatternIn(x) => has_window_flag(&x.expr) || x.list.iter().any(has_window_flag),
        Expr::PatternLike(x) => has_window_flag(&x.expr) || has_window_flag(&x.pattern),
        Expr::PatternRegexp(x) => has_window_flag(&x.expr) || has_window_flag(&x.pattern),
        Expr::Row(r) => r.values.iter().any(has_window_flag),
        Expr::SetCollation(x) => has_window_flag(&x.expr),
        Expr::Case(c) => {
            c.value.as_ref().is_some_and(has_window_flag)
                || c.when_clauses
                    .iter()
                    .any(|w| has_window_flag(&w.expr) || has_window_flag(&w.result))
                || c.else_clause.as_ref().is_some_and(has_window_flag)
        }
        _ => false,
    }
}

/// `ast.ReadCommitted`.
#[allow(non_upper_case_globals)]
const ReadCommitted: &str = "READ-COMMITTED";

// go: fillContentForTablePath L1
fn fill_content_for_table_path(table_path: &mut AccessPath, tbl_info: &TableInfo) {
    if tbl_info.is_common_handle {
        table_path.is_common_handle_path = true;
        for index in tbl_info.indices.iter().flatten() {
            if index.primary {
                table_path.index = Some(Arc::clone(index));
                break;
            }
        }
    } else {
        table_path.is_int_handle_path = true;
    }
}

// go: genTiFlashPath L1
fn gen_tiflash_path(tbl_info: &TableInfo) -> AccessPath {
    let mut tiflash_path = AccessPath {
        store_type: kv::TiFlash,
        ..AccessPath::default()
    };
    fill_content_for_table_path(&mut tiflash_path, tbl_info);
    tiflash_path
}

/// isForUpdateReadSelectLock checks if the lock type need to use forUpdateRead
// go: isForUpdateReadSelectLock L1
pub fn is_for_update_read_select_lock(lock: Option<&SelectLockInfo>) -> bool {
    let Some(lock) = lock else {
        return false;
    };
    lock.lock_type == SelectLockType::ForUpdate
        || lock.lock_type == SelectLockType::ForUpdateNoWait
        || lock.lock_type == SelectLockType::ForUpdateWaitN
}

// go: getPathByIndexName L1
fn get_path_by_index_name<'p>(
    paths: &'p [AccessPath],
    idx_name: &str,
    tbl_info: &TableInfo,
) -> Option<&'p AccessPath> {
    let mut index_prefix_path = None;
    let mut prefix_matches = 0;
    for path in paths {
        // Only accept tikv's primary key table path.
        if path.is_tikv_table_path() && is_primary_index(idx_name) && tbl_info.has_clustered_index()
        {
            return Some(path);
        }
        // If it's not a tikv table path and the index is nil, it could not be any index path.
        let Some(index) = &path.index else {
            continue;
        };
        if index.name.l == idx_name {
            return Some(path);
        }
        if index.name.l.starts_with(idx_name) {
            index_prefix_path = Some(path);
            prefix_matches += 1;
        }
    }

    // Return only unique prefix matches
    if prefix_matches == 1 {
        return index_prefix_path;
    }
    None
}

// go: isPrimaryIndex L1
fn is_primary_index(index_name: &str) -> bool {
    index_name == "primary"
}

/// `ast.RepeatableRead`.
const REPEATABLE_READ: &str = "REPEATABLE-READ";

/// `checkIndexLookUpPushDownSupported` checks whether pushing down an index lookup to TiKV is
/// supported for this session, table, and index.
// go: checkIndexLookUpPushDownSupported L1 [M-CTX]
pub(crate) fn check_index_look_up_push_down_supported(
    vars: &mut SessionVars,
    tbl_info: &TableInfo,
    index: &tidb_model::IndexInfo,
    suppress_warning: bool,
) -> bool {
    let un_supported_reason: Option<&str> =
        if tbl_info.is_common_handle && tbl_info.common_handle_version < 1 {
            Some("common handle table with old encoding version is not supported")
        } else if index.global {
            Some("the global index in partition table is not supported")
        } else if tbl_info.temp_table_type != tidb_model::TempTableNone {
            Some("temporary table is not supported")
        } else if tbl_info.table_cache_status_type != tidb_model::TableCacheStatusDisable {
            Some("cached table is not supported")
        } else if index.mv_index {
            Some("multi-valued index is not supported")
        } else if !vars.is_isolation(REPEATABLE_READ) {
            Some("transaction isolation level is not REPEATABLE-READ")
        } else if vars.get_replica_read() != tidb_kv::option::ReplicaReadLeader {
            Some("only leader read is supported")
        } else if vars.state.txn_ctx.is_staleness {
            Some("stale read is not supported")
        } else if vars.snapshot_ts != 0 {
            Some("historical read is not supported")
        } else {
            None
        };

    if let Some(reason) = un_supported_reason {
        if !suppress_warning {
            vars.stmt_ctx().set_hint_warning(&format!(
                "hint INDEX_LOOKUP_PUSHDOWN is inapplicable, {reason}"
            ));
        }
        return false;
    }
    true
}

/// `checkAutoForceIndexLookUpPushDown`.
// go: checkAutoForceIndexLookUpPushDown L1 [M-CTX]
fn check_auto_force_index_look_up_push_down(
    vars: &mut SessionVars,
    tbl_info: &TableInfo,
    index: &tidb_model::IndexInfo,
) -> bool {
    match vars.index_look_up_push_down_policy.as_str() {
        "force" => check_index_look_up_push_down_supported(vars, tbl_info, index, true),
        "affinity-force" => {
            if tbl_info.affinity.is_none() {
                return false;
            }
            check_index_look_up_push_down_supported(vars, tbl_info, index, true)
        }
        _ => false,
    }
}

/// getPossibleAccessPaths: the table path, the TiFlash path when the table has an available
/// replica, and a path for each public index the optimizer may use (D09.1 spec §4).
///
/// The planner has the table's meta (`tbl.Meta()`); a cluster table (`tbl.Type()
/// .IsClusterTable()`) is a memory table, which the builder stops at before. The index hints
/// `getPossibleAccessPaths` builds the table's access paths and applies both table-level
/// (`USE / FORCE / IGNORE INDEX`) and comment-style (`/*+ USE_INDEX(...) */`,
/// `NO_INDEX_LOOKUP_PUSHDOWN`, `INDEX_LOOKUP_PUSHDOWN`, `HYPO_INDEX`) hints.
/// Boundary stubs (D09.1 spec §5): session-level hypothetical indexes and TiFlash replicas
/// (EXPLAIN only) remain `blocked-by:D10.2`.
// go: getPossibleAccessPaths L2 (session-level hypothetical indexes/TiFlash replicas are D10.2 stubs; paths picked by hints are indexes into publicPaths)
#[allow(clippy::too_many_arguments)]
pub fn get_possible_access_paths(
    vars: &mut SessionVars,
    table_hints: Option<&PlanHints>,
    index_hints: &[IndexHint],
    tbl_info: &TableInfo,
    db_name: &CIStr,
    tbl_name: &CIStr,
    check: bool,
    has_flag_partition_processor: bool,
    domain_accessor: Option<&dyn tidb_sessionctx::context::DomainAccessor>,
) -> Result<Vec<AccessPath>, Error> {
    let mut public_paths: Vec<AccessPath> =
        Vec::with_capacity(tbl_info.indices.iter().flatten().count() + 2);
    // tbl.Type().IsClusterTable(): cluster tables are memory tables (see the doc).
    let tp = kv::TiKV;
    let mut table_path = AccessPath {
        store_type: tp,
        ..AccessPath::default()
    };
    fill_content_for_table_path(&mut table_path, tbl_info);
    public_paths.push(table_path);

    match &tbl_info.tiflash_replica {
        None => vars.raise_warning_when_mpp_enforced(&format!(
            "MPP mode may be blocked because there aren't tiflash replicas of table `{}`.",
            tbl_info.name.o
        )),
        Some(r) if !r.available => vars.raise_warning_when_mpp_enforced(&format!(
            "MPP mode may be blocked because tiflash replicas of table `{}` not ready.",
            tbl_info.name.o
        )),
        Some(_) => public_paths.push(gen_tiflash_path(tbl_info)),
    }

    // consider hypo TiFlash replicas
    if vars.stmt_ctx().in_explain_stmt && vars.hypo_tiflash_replicas.is_some() {
        // glue: blocked-by:D10.2 (hypothetical TiFlash replicas of EXPLAIN)
        return Err(blocked("D10.2", "hypothetical TiFlash replicas (EXPLAIN)"));
    }

    let optimizer_use_invisible_indexes = vars.optimizer_use_invisible_indexes;

    let mut check = check || vars.is_isolation(ReadCommitted);
    check = check && vars.connection_id > 0;
    let mut latest_indexes: Option<std::collections::HashMap<i64, Arc<tidb_model::IndexInfo>>> =
        None;

    // When NO_INDEX_LOOKUP_PUSHDOWN hint is specified, set `force_no_index_look_up_push_down = true`
    // to avoid using index lookup pushdown even if other hints or sysvar try to enable it.
    let mut force_no_index_look_up_push_down = false;
    if let Some(th) = table_hints
        && !th.no_index_look_up_push_down.is_empty()
    {
        let probe = HintedTable {
            db_name: db_name.clone(),
            tbl_name: tbl_name.clone(),
            ..Default::default()
        };
        if th.if_no_index_look_up_push_down(&[Some(&probe)]) {
            force_no_index_look_up_push_down = true;
        }
    }

    for index in tbl_info.indices.iter().flatten() {
        if index.state == StatePublic {
            // Filter out invisible index, because they are not visible for optimizer
            if !optimizer_use_invisible_indexes && index.invisible {
                continue;
            }
            if tbl_info.is_common_handle && index.primary {
                continue;
            }
            if check && latest_indexes.is_none() {
                let (indexes, should_check) = crate::util::domainmisc::get_latest_index_info(
                    domain_accessor,
                    tbl_info.id,
                    0,
                )?;
                latest_indexes = indexes;
                check = should_check;
            }
            if check {
                let ok = latest_indexes
                    .as_ref()
                    .and_then(|m| m.get(&index.id))
                    .is_some_and(|latest_idx| latest_idx.state == StatePublic);
                if !ok {
                    continue;
                }
            }
            if index.vector_info.is_some() {
                // Because the value of `TiFlashReplica.Available` changes as the user modify replica, it is not ideal if the state of index changes accordingly.
                // So the current way to use the vector indexes is to require the TiFlash Replica to be available.
                if !tbl_info
                    .tiflash_replica
                    .as_ref()
                    .is_some_and(|r| r.available)
                {
                    continue;
                }
                let mut path = gen_tiflash_path(tbl_info);
                path.store_type = kv::TiFlash;
                path.index = Some(Arc::clone(index));
                public_paths.push(path);
                continue;
            }
            let mut path = AccessPath {
                index: Some(Arc::clone(index)),
                ..AccessPath::default()
            };
            if !force_no_index_look_up_push_down
                && check_auto_force_index_look_up_push_down(vars, tbl_info, index)
            {
                path.index_look_up_push_down_by = INDEX_LOOK_UP_PUSH_DOWN_BY_SYS_VAR;
            }
            public_paths.push(path);
        }
    }

    // consider hypo-indexes
    if vars.stmt_ctx().in_explain_stmt && vars.hypo_indexes.is_some() {
        // glue: blocked-by:D10.2 (hypothetical indexes of EXPLAIN)
        return Err(blocked("D10.2", "hypothetical indexes (EXPLAIN)"));
    }
    let has_hinted_hypo = vars
        .stmt_ctx()
        .stmt_hints
        .hinted_hypo_indexes
        .as_ref()
        .is_some_and(|m| !m.is_empty());
    if has_hinted_hypo {
        if !vars.stmt_ctx().in_explain_stmt {
            vars.stmt_ctx().append_warning(tidb_base::errors::new(
                "can only use HYPO_INDEX hint in explain-statements",
            ));
        } else if let Some(tbl_map) = vars
            .stmt_ctx()
            .stmt_hints
            .hinted_hypo_indexes
            .as_ref()
            .and_then(|dbs| dbs.get(&db_name.l))
            .and_then(|tbls| tbls.get(&tbl_info.name.l))
        {
            let mut entries: Vec<(&String, &Arc<tidb_model::IndexInfo>)> = tbl_map.iter().collect();
            entries.sort_by_key(|(a, _)| *a);
            for (_, index) in entries {
                public_paths.push(AccessPath {
                    index: Some(Arc::clone(index)),
                    ..AccessPath::default()
                });
            }
        }
    }

    // Go's `available` / `ignored` hold pointers into `publicPaths`, and a hint sets `Forced`
    // (and the keep-order flags) on the shared path; here they hold indexes into
    // `public_paths`, and the paths are taken out after the loop, with every flag set.
    let mut has_scan_hint = false;
    let mut has_use_or_force = false;
    let mut available_idx: Vec<usize> = Vec::with_capacity(public_paths.len());
    let mut ignored_idx: Vec<usize> = Vec::with_capacity(public_paths.len());

    // Extract comment-style index hint like /*+ USE_INDEX(t, idx1, idx2) */.
    let index_hints_len = index_hints.len();
    let mut all_index_hints: Vec<IndexHint> = index_hints.to_vec();
    let mut index_look_up_push_down_hints: std::collections::HashSet<usize> =
        std::collections::HashSet::new();
    if let Some(th) = table_hints {
        for hint in &th.index_hint_list {
            if hint.matches(db_name, tbl_name)
                && let Some(ih) = hint.index_hint.as_deref()
            {
                all_index_hints.push(ih.clone());
                hint.matched.set(true);
                if hint.should_push_down_index_look_up() {
                    index_look_up_push_down_hints.insert(all_index_hints.len() - 1);
                }
            }
        }
    }

    let isolation_read_engines_has_tikv = vars.get_isolation_read_engines().contains(&kv::TiKV);
    for (i, hint) in all_index_hints.iter().enumerate() {
        if hint.hint_scope != IndexHintScope::ForScan {
            continue;
        }

        has_scan_hint = true;

        // It is syntactically valid to omit index_list for USE INDEX, which means “use no indexes”.
        // Omitting index_list for FORCE INDEX or IGNORE INDEX is a syntax error.
        // See https://dev.mysql.com/doc/refman/8.0/en/index-hints.html.
        // (Go's `hint.IndexNames == nil`: the parser gives an empty list for `()`.)
        if !isolation_read_engines_has_tikv && hint.index_names.is_empty() {
            continue;
        }
        if hint.index_names.is_empty()
            && hint.hint_type != IndexHintType::Ignore
            && let Some(p) = path_position(&public_paths, get_table_path(&public_paths))
        {
            has_use_or_force = true;
            public_paths[p].forced = true;
            available_idx.push(p);
        }
        for idx_name in &hint.index_names {
            // The AST's name stand-in as a `model.CIStr` (its lower-case form is Go's).
            let idx_name = CIStr::new(&idx_name.o);
            let idx_name = &idx_name;
            let found = get_path_by_index_name(&public_paths, &idx_name.l, tbl_info);
            let Some(p) = path_position(&public_paths, found) else {
                let err = ErrKeyDoesNotExist
                    .fast_gen_by_args(go_args![idx_name.o.clone(), tbl_info.name.o.clone()]);
                // if hint is from comment-style sql hints, we should throw a warning instead of error.
                if i < index_hints_len {
                    return Err(err);
                }
                vars.stmt_ctx().append_warning(err);
                continue;
            };
            if hint.hint_type == IndexHintType::Ignore {
                // Collect all the ignored index hints.
                ignored_idx.push(p);
                continue;
            }
            if is_tikv_index_by_name(idx_name, public_paths[p].index.as_deref(), tbl_info)
                && !isolation_read_engines_has_tikv
            {
                let (engine_vals, _) = vars.get_system_var(TiDBIsolationReadEngines);
                // fmt.Errorf: `%v` of a CIStr is its original text.
                let err = tidb_base::errors::new(format!(
                    "TiDB doesn't support index '{}' in the isolation read engines(value: '{}')",
                    idx_name.o, engine_vals
                ));
                if i < index_hints_len {
                    return Err(err);
                }
                vars.stmt_ctx().append_warning(err);
                continue;
            }
            // Currently we don't distinguish between "FORCE" and "USE" because
            // our cost estimation is not reliable.
            has_use_or_force = true;
            public_paths[p].forced = true;
            if hint.hint_type == IndexHintType::OrderIndex {
                public_paths[p].force_keep_order = true;
            }
            if hint.hint_type == IndexHintType::NoOrderIndex {
                public_paths[p].force_no_keep_order = true;
            }
            if i >= index_hints_len && index_look_up_push_down_hints.contains(&i) {
                if force_no_index_look_up_push_down {
                    vars.stmt_ctx().set_hint_warning(
                        "hint INDEX_LOOKUP_PUSHDOWN cannot be inapplicable, NO_INDEX_LOOKUP_PUSHDOWN is specified",
                    );
                    continue;
                }
                if let Some(idx) = public_paths[p].index.as_deref() {
                    if !check_index_look_up_push_down_supported(vars, tbl_info, idx, false) {
                        continue;
                    }
                    public_paths[p].index_look_up_push_down_by = INDEX_LOOK_UP_PUSH_DOWN_BY_HINT;
                } else {
                    continue;
                }
            }
            available_idx.push(p);
        }
    }

    // Go's `tablePath` is the first public path, with the flags a hint set on it.
    let table_path = public_paths[0].clone();
    let ignored: Vec<AccessPath> = ignored_idx
        .iter()
        .map(|&p| public_paths[p].clone())
        .collect();
    let mut available: Vec<AccessPath> = if !has_scan_hint || !has_use_or_force {
        public_paths
    } else {
        available_idx
            .iter()
            .map(|&p| public_paths[p].clone())
            .collect()
    };

    available = remove_ignored_paths(available, &ignored, tbl_info);

    // global index must not use partition pruning optimization, as LogicalPartitionAll not suitable for global index.
    // ignore global index if flagPartitionProcessor exists.
    if has_flag_partition_processor {
        available = remove_global_index_paths(available);
    }

    // If we have got "FORCE" or "USE" index hint but got no available index,
    // we have to use table scan.
    if available.is_empty() {
        available.push(table_path.clone());
    }

    // If all available paths are Multi-Valued Index, Partial index or other index that need to check its usability in later phase,
    // it's possible that all these path are inapplicable,
    // so that the table paths are still added here to avoid failing to find any physical plan.
    let mut all_undetermined_path = true;
    for available_path in &available {
        if !available_path.is_undetermined() {
            all_undetermined_path = false;
            break;
        }
    }
    if all_undetermined_path {
        available.push(table_path);
    }

    Ok(available)
}

// go: filterPathByIsolationRead L1
pub fn filter_path_by_isolation_read(
    vars: &mut SessionVars,
    mut paths: Vec<AccessPath>,
    tbl_name: &CIStr,
    db_name: &CIStr,
) -> Result<Vec<AccessPath>, Error> {
    // TODO: filter paths with isolation read locations.
    if is_sys_db(&db_name.l) {
        return Ok(paths);
    }
    let isolation_read_engines = vars.get_isolation_read_engines().clone();
    let mut available_engine: Vec<kv::StoreType> = Vec::new();
    let mut available_engine_str = String::new();
    let mut i = paths.len();
    while i > 0 {
        i -= 1;
        // availableEngineStr is for warning message.
        if !available_engine.contains(&paths[i].store_type) {
            available_engine.push(paths[i].store_type);
            if !available_engine_str.is_empty() {
                available_engine_str.push_str(", ");
            }
            available_engine_str.push_str(paths[i].store_type.name());
        }
        if !isolation_read_engines.contains(&paths[i].store_type) && paths[i].store_type != kv::TiDB
        {
            paths.remove(i);
        }
    }
    // glue: remember that a TiFlash path survived the filter, for the session's TiKV-only
    // re-plan of a statement that stops at a TiFlash / MPP boundary (ruling R62, D05.3 spec §12)
    if paths.iter().any(|p| p.store_type == kv::TiFlash) {
        vars.stmt_ctx()
            .tiflash_access_path_kept
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }
    let mut err = None;
    let (engine_vals, _) = vars.get_system_var(TiDBIsolationReadEngines);
    if paths.is_empty() {
        let mut help_msg = String::new();
        if engine_vals == "tiflash" {
            help_msg = ". Please check tiflash replica".to_owned();
            if vars
                .stmt_ctx()
                .tiflash_engine_removed_due_to_strict_sql_mode
            {
                help_msg += " or check if the query is not readonly and sql mode is strict";
            }
        }
        err = Some(ErrInternal.gen_with_stack_by_args(go_args![format!(
            "No access path for table '{}' is found with '{}' = '{}', valid values can be '{}'{}.",
            tbl_name.o, TiDBIsolationReadEngines, engine_vals, available_engine_str, help_msg
        )]));
    }
    if !isolation_read_engines.contains(&kv::TiFlash) {
        if vars
            .stmt_ctx()
            .tiflash_engine_removed_due_to_strict_sql_mode
        {
            vars.raise_warning_when_mpp_enforced(
                "MPP mode may be blocked because the query is not readonly and sql mode is strict.",
            );
        } else {
            vars.raise_warning_when_mpp_enforced(&format!(
                "MPP mode may be blocked because '{}'(value: '{}') not match, need 'tiflash'.",
                TiDBIsolationReadEngines, engine_vals
            ));
        }
    }
    match err {
        Some(e) => Err(e),
        None => Ok(paths),
    }
}

/// The position in `paths` of a path [`get_table_path`] / [`get_path_by_index_name`] found
/// in it (Go keeps the pointer itself).
// glue: Go's *AccessPath into publicPaths, as an index
fn path_position(paths: &[AccessPath], found: Option<&AccessPath>) -> Option<usize> {
    let found = found?;
    paths.iter().position(|p| std::ptr::eq(p, found))
}

// go: removeIgnoredPaths L1
fn remove_ignored_paths(
    paths: Vec<AccessPath>,
    ignored_paths: &[AccessPath],
    tbl_info: &TableInfo,
) -> Vec<AccessPath> {
    if ignored_paths.is_empty() {
        return paths;
    }
    let mut remained_paths = Vec::with_capacity(paths.len());
    for path in paths {
        if path.is_tikv_table_path()
            || path.is_tiflash_simple_table_path()
            || get_path_by_index_name(
                ignored_paths,
                &path.index.as_ref().expect("an index path").name.l,
                tbl_info,
            )
            .is_none()
        {
            remained_paths.push(path);
        }
    }
    remained_paths
}

// go: removeGlobalIndexPaths L1
fn remove_global_index_paths(paths: Vec<AccessPath>) -> Vec<AccessPath> {
    paths
        .into_iter()
        .filter(|path| !path.index.as_ref().is_some_and(|i| i.global))
        .collect()
}

/// `util.IsSysDB` (`pkg/util/misc.go`).
// go-dep: pkg/util IsSysDB
fn is_sys_db(db_lower_name: &str) -> bool {
    db_lower_name == mysql::SystemDB || db_lower_name == mysql::SysDB
}

/// `ast.HasAggFlag`: whether an aggregate function is in `e`, outside subqueries (the parser
/// sets `FlagHasAggregateFunc` bottom-up; the Rust AST has no flags, D02.2).
// glue: ast.HasAggFlag over the Rust AST (parser flags, D02.2)
pub(crate) fn has_agg_flag(e: &Expr) -> bool {
    match e {
        Expr::Aggregate(_) => true,
        Expr::Window(w) => w.args.iter().any(has_agg_flag),
        Expr::Binary(b) => has_agg_flag(&b.l) || has_agg_flag(&b.r),
        Expr::Unary(u) => has_agg_flag(&u.v),
        Expr::Paren(p) => has_agg_flag(p),
        Expr::FuncCall(f) => f.args.iter().any(has_agg_flag),
        Expr::FuncCast(c) => has_agg_flag(&c.expr),
        Expr::IsNull(x) => has_agg_flag(&x.expr),
        Expr::IsTruth(x) => has_agg_flag(&x.expr),
        Expr::Between(x) => {
            has_agg_flag(&x.expr) || has_agg_flag(&x.left) || has_agg_flag(&x.right)
        }
        Expr::PatternIn(x) => has_agg_flag(&x.expr) || x.list.iter().any(has_agg_flag),
        Expr::PatternLike(x) => has_agg_flag(&x.expr) || has_agg_flag(&x.pattern),
        Expr::PatternRegexp(x) => has_agg_flag(&x.expr) || has_agg_flag(&x.pattern),
        Expr::Row(r) => r.values.iter().any(has_agg_flag),
        // Go's flagSetter.Leave (parser/ast/flag.go) has no case for SetCollateExpr, so
        // `SELECT GROUP_CONCAT(c) COLLATE utf8mb4_bin FROM t` is not marked as an aggregate.
        Expr::Variable(v) => v.value.as_ref().is_some_and(has_agg_flag),
        Expr::Case(c) => {
            c.value.as_ref().is_some_and(has_agg_flag)
                || c.when_clauses
                    .iter()
                    .any(|w| has_agg_flag(&w.expr) || has_agg_flag(&w.result))
                || c.else_clause.as_ref().is_some_and(has_agg_flag)
        }
        _ => false,
    }
}

/// splitWhere split a where expression to a list of AND conditions.
// go: splitWhere L1
pub fn split_where(where_: Option<&Expr>) -> Vec<&Expr> {
    let mut conditions = Vec::new();
    match where_ {
        None => {}
        Some(Expr::Binary(x)) => {
            if x.op == Op::LogicAnd {
                conditions.extend(split_where(Some(&x.l)));
                conditions.extend(split_where(Some(&x.r)));
            } else {
                conditions.push(where_.expect("some"));
            }
        }
        Some(Expr::Paren(x)) => conditions.extend(split_where(Some(x))),
        Some(w) => conditions.push(w),
    }
    conditions
}

/// `checkHintedSQL` parses and validates the hints of a binding SQL (`hint.ParseHintsSet`).
// go: checkHintedSQL L1
pub fn check_hinted_sql(sql: &str, charset: &str, collation: &str, db: &str) -> Result<(), Error> {
    let (hints_set, _, warns) = crate::hint::parse_hints_set(sql, charset, collation, db)?;
    let hints_str = hints_set.restore()?;
    if hints_str.is_empty() && !warns.is_empty() {
        return Err(warns.into_iter().next().expect("non-empty warns"));
    }
    Ok(())
}

// go: isTiKVIndexByName L1
pub fn is_tikv_index_by_name(
    idx_name: &CIStr,
    index_info: Option<&tidb_model::IndexInfo>,
    tbl_info: &TableInfo,
) -> bool {
    // when the PKIsHandle of table is true, the primary key is not in the indices list.
    if idx_name.l == "primary" && tbl_info.pk_is_handle {
        return true;
    }
    index_info.is_some_and(|i| !i.is_tiflash_local_index())
}

// go: tryGetPkExtraColumn L1
pub fn try_get_pk_extra_column(
    sv: &SessionVars,
    tbl_info: &TableInfo,
) -> Option<(tidb_model::ColumnInfo, tidb_expression::Column)> {
    if tbl_info.is_common_handle || tbl_info.pk_is_handle {
        return None;
    }
    let info = tidb_model::new_extra_handle_col_info();
    let exp_col = tidb_expression::Column {
        ret_type: Arc::new(tidb_types::field_type::new_field_type(
            tidb_base::mysql::TypeLonglong,
        )),
        unique_id: sv.alloc_plan_column_id(),
        id: tidb_model::ExtraHandleID as i64,
        ..Default::default()
    };
    Some((info, exp_col))
}

// go: tryGetPkHandleCol L1
pub fn try_get_pk_handle_col(
    tbl_info: &TableInfo,
    all_col_schema: &tidb_expression::Schema,
) -> Option<(Arc<tidb_model::ColumnInfo>, Arc<tidb_expression::Column>)> {
    if !tbl_info.pk_is_handle {
        return None;
    }
    for (i, c) in tbl_info.columns.iter().flatten().enumerate() {
        if tidb_base::mysql::has_pri_key_flag(c.get_flag()) {
            return Some((Arc::clone(c), Arc::clone(&all_col_schema.columns[i])));
        }
    }
    None
}

// go: getTablePath L1
pub fn get_table_path(paths: &[AccessPath]) -> Option<&AccessPath> {
    paths.iter().find(|p| p.is_table_path())
}

// glue: stub of tryGetCommonHandleCols, blocked-by:D06.4 (tables.TryGetCommonPkColumns; only ADMIN CHECK and the DML statements read it)
// glue: stub of setExtraPhysTblIDColsOnDataSource, blocked-by:D09.12 (the physical table id column of partitioned tables)
// glue: stub of PlanBuilder.addColumnsWithVirtualExprs, blocked-by:D09.17 (ANALYZE: the virtual columns of the analyzed indexes)
// glue: stub of checkIsAllSpecialGlobalIndex, blocked-by:D09.17 (ANALYZE of global indexes)
/// The planbuilder helpers of ADMIN, ANALYZE, the DML statements and partitioned tables
/// (registered with the access paths): their callers are outside the first slice.
pub fn planbuilder_helper_boundary(what: &str, block: &str) -> Error {
    blocked(block, what)
}
