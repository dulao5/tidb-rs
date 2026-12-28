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

use std::collections::{BTreeMap, HashMap, HashSet};

use std::sync::Arc;
use tidb_base::Error;
use tidb_base::blocked::blocked;

use tidb_base::dbterror::plannererrors::{ErrInternal, ErrKeyDoesNotExist};
use tidb_base::{Arg, errors, go_args, kv, mysql};
use tidb_execdetails::execdetails::RuntimeStatsColl;
use tidb_expression::column::CorrelatedColumn;
use tidb_expression::{ExprRef, Schema};
use tidb_model::{StatePublic, TableInfo};
use tidb_parser::ast::{
    AggregateFuncExpr, ColumnName, ExecuteStmt, ExplainStmt, Expr, IndexHint, IndexHintScope,
    IndexHintType, KillStmt, Op, SelectLockInfo, SelectLockType, SelectStmt, SetSessionStatesStmt,
    Stmt,
};
use tidb_parser::model::CIStr;
use tidb_sessionctx::variable::names::TiDBIsolationReadEngines;
use tidb_types::datum::Datum;
use tidb_types::explain_format::{ExplainFormatCostTrace, ExplainFormatTrueCardCost};
use tidb_types::field_name::NameSlice;

use crate::PhysicalPlanRef;
use crate::arena::PlanId;
use crate::core::common_plans::{Execute, Explain, Simple, uninitialized_base_plan};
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

/// appendVisitInfoIsRestrictedUser appends additional visitInfo if the user has a
/// special privilege called "RESTRICTED_USER_ADMIN". It only applies when SEM is enabled.
// go: appendVisitInfoIsRestrictedUser L1
pub fn append_visit_info_is_restricted_user(
    visit_info: &mut Vec<VisitInfo>,
    checker: Option<&dyn tidb_privilege::PrivilegeManager>,
    user: &tidb_parser::auth::UserIdentity,
    priv_: &str,
) {
    if !tidb_base::sem::is_enabled() {
        return;
    }
    if checker.is_some_and(|c| {
        c.request_dynamic_verification_with_user("RESTRICTED_USER_ADMIN", false, Some(user))
    }) {
        let err = tidb_base::dbterror::plannererrors::ErrSpecificAccessDenied
            .gen_with_stack_by_args(tidb_base::go_args![priv_.to_owned()]);
        crate::core::logical_plan_builder::append_dynamic_visit_info(
            visit_info,
            vec![priv_.to_owned()],
            false,
            Some(err),
        );
    }
}

/// The visit info of reading or setting `name_in_lower`, a system variable hidden by SEM.
// go-part: PlanBuilder.buildSet, expressionRewriter.rewriteSystemVariable (the SEM check)
pub(crate) fn append_visit_info_of_invisible_sys_var(
    visit_info: &mut Vec<VisitInfo>,
    name_in_lower: &str,
) {
    if tidb_base::sem::is_enabled() && tidb_base::sem::is_invisible_sys_var(name_in_lower) {
        let err = tidb_base::dbterror::plannererrors::ErrSpecificAccessDenied
            .gen_with_stack_by_args(tidb_base::go_args!["RESTRICTED_VARIABLES_ADMIN"]);
        crate::core::logical_plan_builder::append_dynamic_visit_info(
            visit_info,
            vec!["RESTRICTED_VARIABLES_ADMIN".to_owned()],
            false,
            Some(err),
        );
    }
}

/// GetDBTableInfo gets the accessed dbs and tables info.
// go: GetDBTableInfo L2 (skips table_read_check_only entries so StmtCtx.Tables matches Go while keeping table-read privilege checks (R29), #892)
pub fn get_db_table_info(visit_info: &[VisitInfo]) -> Vec<TableEntry> {
    let mut tables: Vec<TableEntry> = Vec::new();
    for v in visit_info {
        if v.table_read_check_only || (v.db.is_empty() && v.table.is_empty()) {
            // Skip table-read-check-only entries (not in Go's visitInfo) and dynamic privileges.
            continue;
        }
        if !tables.iter().any(|t| t.db == v.db && t.table == v.table) {
            tables.push(TableEntry {
                db: v.db.clone(),
                table: v.table.clone(),
            });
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

/// subQueryCtx tracks which kind of subquery the builder is currently building
/// (Go: `subQueryCtx` constants in `planbuilder.go`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum SubQueryCtx {
    #[default]
    NotHandlingSubquery,
    HandlingExistsSubquery,
    HandlingCompareSubquery,
    HandlingInSubquery,
    HandlingScalarSubquery,
}

/// `cteInfo` records state while building a CTE in [`PlanBuilder`].
// go-part: cteInfo (planbuilder.go) L1
#[derive(Debug)]
pub struct CteInfo<'ast> {
    pub def: &'ast tidb_parser::ast::CommonTableExpression,
    /// `nonRecursive`: if a CTE starts with `WITH RECURSIVE`, this is false so it is visible in its definition.
    pub non_recursive: bool,
    /// `useRecursive`: whether a sub-select in the CTE definition refers to itself.
    pub use_recursive: bool,
    pub is_building: bool,
    /// `isDistinct`: whether the union between seed part and recursive part is DISTINCT.
    pub is_distinct: bool,
    /// `seedLP`: logical plan of the seed part.
    pub seed_lp: Option<PlanId>,
    /// `recurLP`: logical plan of the recursive part.
    pub recur_lp: Option<PlanId>,
    /// `storageID`: storage ID for this CTE.
    pub storage_id: isize,
    /// `optFlag`: optimization flag for the whole CTE.
    pub opt_flag: u64,
    /// `enterSubquery` and `recursiveRef`: used for recursive CTE single-reference validation.
    pub enter_subquery: bool,
    pub recursive_ref: bool,
    pub limit_lp: Option<PlanId>,
    /// `seedStat`: shared between `LogicalCTE` and `LogicalCTETable`.
    pub seed_stat: crate::logicalop::SeedStatRef,
    /// `cteClass`: shared across all `LogicalCTE` references to the same CTE.
    pub cte_class: Option<crate::logicalop::CTEClassRef>,
    /// `isInline`: whether the CTE can be inlined at use sites.
    pub is_inline: bool,
    /// `forceInlineByHintOrVar`: true when `/*+ MERGE() */` or `tidb_opt_force_inline_cte` is set.
    pub force_inline_by_hint_or_var: bool,
    /// `containRecursiveForbiddenOperator`: true if CTE contains agg/window/order by/distinct/limit.
    pub contain_recursive_forbidden_operator: bool,
    /// `consumerCount`: number of consumers computed during preprocess (0 when skipped, e.g. inside a view).
    pub consumer_count: isize,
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
    /// Single-entry cache of `(db.l, tbl.l, is_view)` to avoid repeated `InfoSchema::table_by_name`
    /// lookups across wide-table column privilege collection (`rs-native-opt`).
    pub(crate) is_view_cache: Option<(String, String, bool)>,
    /// Single-entry cache of `(table_name, ErrTableaccessDenied)` for `SELECT *` column visits
    /// (`rs-native-opt`).
    pub(crate) table_access_err_cache: Option<(String, Error)>,
    /// colMapper stores the column that must be pre-resolved, keyed by the `ColumnNameExpr`
    /// node's identity (Go: the node pointer; D09.2 spec §3 item 4): the key borrows the
    /// node from the statement's AST (`'ast`).
    pub col_mapper: HashMap<ByAddr<'ast, ColumnName>, usize>,
    /// inStraightJoin represents whether the current "SELECT" statement has
    /// "STRAIGHT_JOIN" option.
    pub in_straight_join: bool,
    /// Whether the current query built any partitioned table (`len(b.partitionedTable) > 0`),
    /// used by `build_select_lock` to attach extra `_tidb_tid` columns on partitioned DataSources.
    pub has_partitioned_table: bool,
    /// partitionedTable: the partitioned tables built so far (only the table sample reads it;
    /// a table found without an info schema is not listed).
    pub partitioned_table: crate::util::tablesampler::PartitionedTables,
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
    /// outerSchemas / outerNames: enclosing query blocks' schemas and field names visible to
    /// correlated column references inside a subquery or LATERAL derived table.
    pub outer_schemas: Vec<Schema>,
    pub outer_names: Vec<NameSlice>,
    /// outerBlockExpand / currentBlockExpand: the ROLLUP Expand operators (`LogicalExpand`
    /// in the arena) of the enclosing query blocks and of the current one. Go never resets
    /// `currentBlockExpand` at the end of a query block.
    pub outer_block_expand: Vec<Option<PlanId>>,
    pub current_block_expand: Option<PlanId>,
    /// outerCTEs: visible CTE definitions from enclosing WITH clauses.
    pub outer_ctes: Vec<CteInfo<'ast>>,
    /// allocIDForCTEStorage: next storage ID for a CTE in this statement.
    pub alloc_id_for_cte_storage: isize,
    /// buildingRecursivePartForCTE: whether currently building the recursive part of a CTE.
    pub building_recursive_part_for_cte: bool,
    /// buildingCTE: whether currently building a CTE definition.
    pub building_cte: bool,
    /// isCTE: whether the current building query is directly a CTE query.
    pub is_cte: bool,
    /// nameMapCTE: CTE table names in lower case for the active WITH clause.
    pub name_map_cte: HashSet<String>,
    /// buildingLateralSubquery indicates we're currently building a LATERAL derived table
    /// subquery, which allows ORDER BY / LIMIT inside the recursive part of a CTE.
    pub building_lateral_subquery: bool,
    /// lateralOuterCount tracks how many of the last entries in outerSchemas were pushed by
    /// buildJoin for LATERAL purposes. Non-LATERAL derived tables hide them.
    pub lateral_outer_count: usize,
    /// subQueryCtx: kind of subquery currently being built (for subquery hint validation).
    pub sub_query_ctx: SubQueryCtx,
    /// correlatedAggMapper maps correlated aggregate expressions inside subqueries to the
    /// corresponding `CorrelatedColumn` computed by an outer query block.
    pub correlated_agg_mapper: HashMap<ByAddr<'ast, AggregateFuncExpr>, Arc<CorrelatedColumn>>,
    /// SavedViews is a stack of `(db_name, view_name)` currently being expanded, used to know
    /// whether the AST node is under a view and report `1356 ErrViewInvalid` for inner privileges.
    pub saved_views: Vec<(CIStr, CIStr)>,
    /// buildingViewStack tracks `db.view` (lowercase) currently being built to detect recursive views.
    pub building_view_stack: HashSet<String>,
    /// Underlying `VisitInfo`s collected while expanding `SQL SECURITY DEFINER` views, preserved
    /// for `PlanCacheStmt` re-verification (`specs/D04.1-privilege/spec.md` §5.2 item 8).
    // glue: definer view inner VisitInfo for PlanCacheStmt re-verification (R29/R30)
    pub definer_visit_infos: Vec<DefinerViewVisitInfo>,
    /// When `true`, `build_data_source_from_view` skips the immediate top-level R29 `SelectPriv`
    /// check so metadata callers (`SHOW COLUMNS`, `INFORMATION_SCHEMA.COLUMNS`) that only hold
    /// `SHOW VIEW` can resolve view column types without requiring `SELECT` on the view.
    // glue: metadata-caller opt-out for immediate view SelectPriv check
    pub skip_view_select_priv_check: bool,
}

/// Underlying `VisitInfo`s collected while expanding a `SQL SECURITY DEFINER` view, saved on
/// [`crate::core::plan_cache_utils::PlanCacheStmt`] so `check_prepared_priv` re-verifies the
/// definer's privileges on every cached `EXECUTE` (`specs/D04.1-privilege/spec.md` §5.2 item 8).
// glue: definer view inner VisitInfo for PlanCacheStmt re-verification (R29/R30)
#[derive(Clone, Debug)]
pub struct DefinerViewVisitInfo {
    /// View database original name (for `1356 ErrViewInvalid`).
    pub db: String,
    /// View table original name (for `1356 ErrViewInvalid`).
    pub view: String,
    /// View definer identity.
    pub definer: Option<tidb_parser::auth::UserIdentity>,
    /// Inner `VisitInfo`s required of `definer`.
    pub visit_infos: Vec<VisitInfo>,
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
// go-part: PlanBuilder.Build (KillStmt; auto-analyze check omitted until ported)
pub fn collect_kill_visit_info(
    sm: Option<&dyn tidb_sessionctx::session_mgr::SessionManager>,
    checker: Option<&dyn tidb_privilege::PrivilegeManager>,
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
        append_visit_info_is_restricted_user(
            &mut visit_info,
            checker,
            &tidb_parser::auth::UserIdentity {
                username: pi.user.clone(),
                hostname: pi.host.clone(),
                ..Default::default()
            },
            "RESTRICTED_CONNECTION_ADMIN",
        );
    }
    visit_info
}

/// Whether a writable `ScopeInstance` system variable is allowed to run in-process via
/// `SET GLOBAL` (or legacy non-`GLOBAL` when `tidb_enable_legacy_instance_scope` is ON) on the
/// read-only node (#890, Constitution Art. 5):
/// - Included (11): writable `ScopeInstance` variables whose `set_global` hook is ported AND
///   whose updated process-global state is actively consumed by `tidb-rs`.
/// - Excluded / stays `X` (`1235`) (6): `tidb_service_scope` (writes disttask cluster metadata
///   via `taskMgr.InitMetaSession`), `tidb_rc_read_check_ts` (fenced in `FENCED_SYSVARS`,
///   `N11 D11`), and `tidb_pprof_sql_cpu` / `ddl_slow_threshold` / `tidb_enable_ddl` /
///   `tidb_enable_stats_owner` (subsystems not ported on the read-only node; accepting would
///   silently no-op).
// glue: ScopeInstance allowlist for read-only SET GLOBAL (#890, Constitution Art. 5)
pub fn is_supported_instance_scope_set(sv: &tidb_sessionctx::variable::SysVar) -> bool {
    sv.has_instance_scope()
        && !sv.read_only
        && sv.set_global.is_some()
        && matches!(
            sv.name,
            "tidb_log_file_max_days"
                | "tidb_general_log"
                | "tidb_slow_log_threshold"
                | "tidb_record_plan_in_slow_log"
                | "tidb_enable_slow_log"
                | "tidb_check_mb4_value_in_utf8"
                | "tidb_force_priority"
                | "tidb_expensive_query_time_threshold"
                | "tidb_expensive_txn_time_threshold"
                | "tidb_enable_collect_execution_info"
                | "max_connections"
        )
}

/// The `SET` assignment syntax tidb-rs does not build yet: `(block, reason)`, or `None`.
/// A `SET GLOBAL` that would write is built and refused by `SetExecutor`, after Go's own checks.
// glue: boundary of the SET syntax the parser marks unported
pub fn set_stmt_unported(
    var: &tidb_parser::ast::VariableAssignment,
) -> Option<(&'static str, &'static str)> {
    var.unported
        .is_some()
        .then_some(("X", "this SET assignment syntax"))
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
                    if tidb_base::sem::is_enabled() {
                        return Err(tidb_base::dbterror::plannererrors::ErrNotSupportedWithSem
                            .gen_with_stack_by_args(tidb_base::go_args!["SELECT INTO"]));
                    }
                    // glue: blocked-by:D09.15 (SELECT ... INTO OUTFILE: buildSelectInto)
                    return Err(blocked("D09.15", "SELECT ... INTO OUTFILE"));
                }
                self.build_select(ctx, x)
            }
            Stmt::SetOpr(x) => self.build_set_opr(ctx, x),
            Stmt::Show(x) => self.build_show(ctx, x),
            Stmt::Do(x) => self.build_do(ctx, x),
            Stmt::Admin(x) if x.tp == tidb_parser::ast::AdminStmtType::AdminShowDDLJobs => {
                self.build_admin_show_ddl_jobs(ctx, x)
            }
            Stmt::Explain(x) => match &x.stmt {
                Stmt::Show(s) => self.build_show(ctx, s),
                Stmt::Unported(n) => {
                    let name = tidb_sessionctx::stmtctx::unported_stmt_name(n.kind);
                    Err(blocked("X", &format!("EXPLAIN {name}")))
                }
                _ => Err(blocked("X", "unported write/DDL Explain statement")),
            },
            Stmt::Unported(n) => Err(blocked(
                "X",
                &tidb_sessionctx::stmtctx::unported_stmt_name(n.kind),
            )),
            x => Err(blocked(
                "X",
                &format!(
                    "a {} statement",
                    tidb_parser::ast::get_stmt_label(x).unwrap_or("write")
                ),
            )),
        }
    }

    /// `PlanBuilder.buildDo` (`pkg/planner/core/planbuilder.go:678`): builds a
    /// `calculate_no_delay` [`LogicalProjection`] over a 1-row [`LogicalTableDual`] (and an
    /// intermediate [`LogicalAggregation`] when any expression contains an aggregate function).
    // go: PlanBuilder.buildDo L1 [M-CTX]
    pub fn build_do(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        v: &'ast tidb_parser::ast::DoStmt,
    ) -> Result<PlanId, Error> {
        use std::collections::HashMap;
        use tidb_expression::{Column, new_schema};
        use tidb_types::field_name::EmptyName;

        let mut dual = crate::logicalop::logical_table_dual::LogicalTableDual::init(
            ctx,
            self.get_select_offset(),
        );
        dual.row_count = 1;
        dual.sp.set_schema(Some(new_schema(Vec::new())));
        let mut p = ctx.arena.alloc(Box::new(dual));

        let mut proj = crate::logicalop::LogicalProjection::init(
            Vec::with_capacity(v.exprs.len()),
            ctx,
            self.get_select_offset(),
        );
        proj.sp
            .set_output_names(vec![EmptyName.clone(); v.exprs.len()].into());
        let mut schema = new_schema(Vec::with_capacity(v.exprs.len()));

        // Since DO statement only contains an expression list and may contain aggFunc, detect
        // and build the aggMapper first.
        let has_agg = self.detect_agg_in_expr_node(&v.exprs);
        let mut need_build_agg = has_agg;
        let mut agg_funcs = Vec::new();
        let mut total_map = crate::core::expression_rewriter::AggMapper::new();
        if has_agg {
            if self.building_recursive_part_for_cte {
                return Err(
                    tidb_base::dbterror::plannererrors::ErrCTERecursiveForbidsAggregation
                        .gen_with_stack_by_args(vec![Arg::go_string(
                            self.gen_cte_table_name_for_error().into_bytes(),
                        )]),
                );
            }
            (agg_funcs, total_map) = self.extract_agg_funcs_in_exprs(&v.exprs);
            if agg_funcs.is_empty() {
                need_build_agg = false;
            }
        }
        if need_build_agg {
            let (np, agg_index_map) =
                self.build_aggregation(ctx, p, &agg_funcs, Vec::new(), None, &[], &HashMap::new())?;
            p = np;
            for idx in total_map.values_mut() {
                *idx = agg_index_map[&(*idx as usize)] as isize;
            }
        }

        let agg_mapper = need_build_agg.then_some(&total_map);
        for ast_expr in &v.exprs {
            let (rewritten, np) = self.rewrite_in_plan(
                ctx,
                crate::core::expression_rewriter::VisitExpr::Ast(ast_expr),
                p,
                agg_mapper,
                true,
            )?;
            p = np;
            let expr = rewritten.ok_or_else(|| {
                tidb_base::errors::new("DO expression rewrote to empty".to_owned())
            })?;
            let ret_type = Arc::new(expr.get_type(&*ctx.expr_ctx.get_eval_ctx()).into_owned());
            proj.exprs.push(expr);
            schema.append([Arc::new(Column {
                unique_id: ctx.vars.alloc_plan_column_id(),
                ret_type,
                ..Column::default()
            })]);
        }
        proj.base.set_children(vec![p]);
        proj.sp.set_schema(Some(schema));
        proj.calculate_no_delay = true;
        Ok(ctx.arena.alloc(Box::new(proj)))
    }

    /// `PlanBuilder.buildSet` (`pkg/planner/core/planbuilder.go:736`): builds a [`Set`] plan.
    ///
    /// User variables (`SET @var = <expr>`, including scalar subqueries via
    /// `EvalSubqueryFirstRow`), session-scope system variables (`SET x = ...`,
    /// `SET @@session.x = ...`, including stale-read variables), instance-scope `SET GLOBAL`
    /// (with `SYSTEM_VARIABLES_ADMIN` / `SUPER` privilege enforcement), and `SET NAMES` /
    /// `SET CHARSET` are built. A `SET GLOBAL` that would write is refused by `SetExecutor`.
    // go: PlanBuilder.buildSet L2 (the SEM check is append_visit_info_of_invisible_sys_var)
    pub fn build_set(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        v: &'ast tidb_parser::ast::SetStmt,
    ) -> Result<crate::core::common_plans::Set, Error> {
        let mut var_assigns = Vec::with_capacity(v.variables.len());
        for var in &v.variables {
            // glue: stub, blocked-by:X (SET syntax the parser marks unported)
            if let Some((block, reason)) = set_stmt_unported(var) {
                return Err(blocked(block, reason));
            }
            if var.is_global {
                let err = tidb_base::dbterror::plannererrors::ErrSpecificAccessDenied
                    .gen_with_stack_by_args(tidb_base::go_args!["SUPER or SYSTEM_VARIABLES_ADMIN"]);
                crate::core::logical_plan_builder::append_dynamic_visit_info(
                    &mut self.visit_info,
                    vec!["SYSTEM_VARIABLES_ADMIN".to_owned()],
                    false,
                    Some(err),
                );
            }
            append_visit_info_of_invisible_sys_var(&mut self.visit_info, &var.name.to_lowercase());
            let mut assign = tidb_expression::VarAssignment {
                name: var.name.clone(),
                expr: None,
                is_default: false,
                is_global: var.is_global,
                is_system: var.is_system,
                extend_value: None,
            };
            if matches!(var.value, tidb_parser::ast::Expr::Default(_)) {
                assign.is_default = true;
            } else {
                // Convert bare `ColumnNameExpr` (no table qualifier) to string constant using
                // the session's connection charset and collation (Go `planbuilder.go:753-757`).
                if let tidb_parser::ast::Expr::Column(cn) = &var.value
                    && cn.table.l().is_empty()
                {
                    let (cs, co) = ctx.vars.get_charset_info();
                    let mut ft = tidb_types::etc::FieldType::new(tidb_base::mysql::TypeVarString);
                    ft.set_flen(cn.name.o.len() as isize);
                    ft.set_charset(&cs);
                    ft.set_collate(&co);
                    ft.add_flag(tidb_base::mysql::NotNullFlag);
                    let dt = tidb_types::datum::new_collation_string_datum(
                        cn.name.o.as_bytes().to_vec(),
                        co,
                    );
                    let mut c = tidb_expression::Constant::new(dt, ft);
                    crate::core::expression_rewriter::init_constant_repertoire(
                        &*ctx.expr_ctx.get_eval_ctx(),
                        &mut c,
                    );
                    assign.expr = Some(Arc::new(tidb_expression::Expr::Constant(c)));
                } else {
                    // The mocked plan needs one output for complex subquery cases.
                    let mut dual = crate::logicalop::logical_table_dual::LogicalTableDual::init(
                        ctx,
                        self.get_select_offset(),
                    );
                    dual.row_count = 1;
                    let mock_table_plan = ctx.arena.alloc(Box::new(dual));
                    let (rewritten, possible_plan) = self.rewrite_in_plan(
                        ctx,
                        crate::core::expression_rewriter::VisitExpr::Ast(&var.value),
                        mock_table_plan,
                        None,
                        true,
                    )?;
                    let mut expr = rewritten.ok_or_else(|| {
                        tidb_base::errors::new(
                            "SET assignment expression rewrote to empty".to_owned(),
                        )
                    })?;
                    // If a complex subquery wrapped `mock_table_plan`, optimize and evaluate its first row.
                    let is_dual = ctx
                        .arena
                        .get(possible_plan)
                        .as_any()
                        .is::<crate::logicalop::logical_table_dual::LogicalTableDual>();
                    if !is_dual {
                        let (physical_plan, _) = crate::core::optimizer::do_optimize_plan(
                            ctx,
                            self.opt_flag,
                            possible_plan,
                        )?;
                        let eval_fn = ctx.eval_subquery_first_row.clone().ok_or_else(|| {
                            tidb_base::errors::new(
                                "EvalSubqueryFirstRow callback is not set for SET subquery"
                                    .to_owned(),
                            )
                        })?;
                        let row = ctx.eval_subquery_first_row(
                            &eval_fn,
                            &physical_plan,
                            self.is.as_ref(),
                        )?;
                        let val = row
                            .and_then(|mut r| (!r.is_empty()).then(|| r.remove(0)))
                            .unwrap_or_default();
                        let ret_tp = expr.get_type(&*ctx.expr_ctx.get_eval_ctx()).into_owned();
                        expr = Arc::new(tidb_expression::Expr::Constant(
                            tidb_expression::Constant::new(val, ret_tp),
                        ));
                    }
                    assign.expr = Some(expr);
                }
            }
            if let Some(ext) = &var.extend_value {
                let mut dt = tidb_types::datum::Datum::default();
                if let tidb_parser::ast::Datum::Str(s) = &ext.datum {
                    dt.set_string(s.as_bytes().to_vec(), ext.collate.to_owned());
                }
                let mut ft = tidb_types::etc::FieldType::new(tidb_base::mysql::TypeVarString);
                ft.set_charset(ext.charset);
                ft.set_collate(ext.collate);
                assign.extend_value = Some(tidb_expression::Constant::new(dt, ft));
            }
            var_assigns.push(assign);
        }
        Ok(crate::core::common_plans::Set::new(var_assigns))
    }

    /// `PlanBuilder.buildSimple` (`pkg/planner/core/planbuilder.go:3848`): builds a [`Simple`]
    /// physical plan for non-relational statements (`KILL`, `BEGIN`, `COMMIT`, `ROLLBACK`, `USE`, `SET ROLE`).
    // go: PlanBuilder.buildSimple L2 (covers KillStmt, BeginStmt incl. stale-read AS OF / tx_read_ts / external ts via async prefetch, CommitStmt, RollbackStmt, UseStmt, and SetRoleStmt; ACL/BRIE/Flush remain X stubs)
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
                let stale_txn_start_ts = if raw.as_of.is_some() {
                    match ctx.vars.state.prefetched_begin_stale_ts.take() {
                        Some(Ok(ts)) => ts,
                        Some(Err(err)) => return Err(err),
                        None => {
                            if let Some(slot) = &ctx.plan_cache_stale_read
                                && !slot.lock().begin_prefetched
                            {
                                return Err(
                                    crate::core::plan_cache::err_plan_cache_needs_stale_read_inputs(
                                    ),
                                );
                            }
                            return Err(tidb_base::dbterror::plannererrors::ErrInternal
                                .gen_with_stack(
                                    "stale read: START TRANSACTION AS OF timestamp was not prefetched",
                                    vec![],
                                ));
                        }
                    }
                } else if read_ts > 0 {
                    // consume read ts here
                    tidb_sessionctx::variable::session_state::TxnReadTS::use_txn_read_ts(
                        ctx.vars.state.txn_read_ts.as_mut(),
                    );
                    read_ts
                } else if ctx.vars.enable_external_ts_read && !ctx.vars.in_restricted_sql {
                    match ctx.vars.state.prefetched_begin_stale_ts.take() {
                        Some(Ok(ts)) => ts,
                        Some(Err(err)) => return Err(err),
                        None => {
                            if let Some(slot) = &ctx.plan_cache_stale_read
                                && !slot.lock().begin_prefetched
                            {
                                return Err(
                                    crate::core::plan_cache::err_plan_cache_needs_stale_read_inputs(
                                    ),
                                );
                            }
                            return Err(tidb_base::dbterror::plannererrors::ErrInternal
                                .gen_with_stack(
                                    "stale read: BEGIN external timestamp was not prefetched",
                                    vec![],
                                ));
                        }
                    }
                } else {
                    0
                };
                Ok(Simple::from_begin(raw, stale_txn_start_ts, resolve_ctx))
            }
            Stmt::Commit(raw) => Ok(Simple::from_commit(raw, resolve_ctx)),
            Stmt::Rollback(raw) if !raw.savepoint_name.is_empty() => {
                Err(blocked("X", "ROLLBACK TO SAVEPOINT"))
            }
            Stmt::Rollback(raw) => Ok(Simple::from_rollback(raw, resolve_ctx)),
            Stmt::Use(raw) => {
                if raw.db_name.is_empty() {
                    return Err(tidb_base::dbterror::plannererrors::ErrNoDB.clone());
                }
                Ok(Simple::from_use(raw, resolve_ctx))
            }
            Stmt::SetResourceGroup(raw) => {
                if tidb_sessionctx::variable::tidb_vars::EnableResourceControlStrictMode
                    .load(std::sync::atomic::Ordering::SeqCst)
                {
                    let err = tidb_base::dbterror::plannererrors::ErrSpecificAccessDenied
                        .gen_with_stack_by_args(tidb_base::go_args![
                            "SUPER or RESOURCE_GROUP_ADMIN or RESOURCE_GROUP_USER"
                        ]);
                    crate::core::logical_plan_builder::append_dynamic_visit_info(
                        &mut self.visit_info,
                        vec![
                            "RESOURCE_GROUP_ADMIN".to_owned(),
                            "RESOURCE_GROUP_USER".to_owned(),
                        ],
                        false,
                        Some(err),
                    );
                }
                Ok(Simple::from_set_resource_group(raw, resolve_ctx))
            }
            Stmt::DropQueryWatch(raw) => {
                let err = tidb_base::dbterror::plannererrors::ErrSpecificAccessDenied
                    .gen_with_stack_by_args(tidb_base::go_args!["SUPER or RESOURCE_GROUP_ADMIN"]);
                crate::core::logical_plan_builder::append_dynamic_visit_info(
                    &mut self.visit_info,
                    vec!["RESOURCE_GROUP_ADMIN".to_owned()],
                    false,
                    Some(err),
                );
                Ok(Simple::from_drop_query_watch(raw, resolve_ctx))
            }
            Stmt::SetRole(raw) => Ok(Simple::from_set_role(raw, resolve_ctx)),
            _ => Err(blocked("X", "unported write/ACL/DDL Simple statement")),
        }
    }

    /// Privilege-checked `KILL` builder (Go `PlanBuilder.buildSimple` `*ast.KillStmt` arm).
    // go-part: PlanBuilder.buildSimple (KillStmt; auto-analyze check omitted until ported)
    pub fn build_kill(&mut self, ctx: &PlanCtx<'_>, raw: &KillStmt) -> Simple {
        self.visit_info.extend(collect_kill_visit_info(
            ctx.session_manager.as_deref(),
            ctx.privilege_manager.as_deref(),
            ctx.vars.user.as_ref().map(|u| u.username.as_str()),
            raw.connection_id,
            raw.expr.is_some(),
        ));
        let mut simple = Simple::from_kill(raw);
        simple.resolve_ctx = self.resolve_ctx.as_ref().map(Arc::clone);
        simple
    }

    /// Builds a [`Simple`] plan for `SET SESSION_STATES` (Go `PlanBuilder.Build` `*ast.SetSessionStatesStmt` arm).
    // go-part: PlanBuilder.Build (SetSessionStatesStmt)
    pub fn build_set_session_states(&mut self, raw: &SetSessionStatesStmt) -> Simple {
        let mut simple = Simple::from_set_session_states(raw);
        simple.resolve_ctx = self.resolve_ctx.as_ref().map(Arc::clone);
        simple
    }

    /// Builds a [`Trace`](crate::core::common_plans::Trace) physical plan (`pkg/planner/core/planbuilder.go:5781`).
    ///
    /// Does not perform `SuperPriv` or extra privilege checks (matching Go; inner table
    /// privileges are checked when `TraceExec` optimizes the inner statement). Validates
    /// `trace_plan_target` and `format` with Go's exact error messages before moving `trace.stmt`.
    // go: PlanBuilder.buildTrace L1
    pub fn build_trace(
        &mut self,
        trace: &mut tidb_parser::ast::TraceStmt,
    ) -> Result<crate::core::common_plans::Trace, Error> {
        let (schema, names) = if trace.trace_plan {
            match trace.trace_plan_target.as_str() {
                "" => {
                    let mut schema = new_columns_with_names(1);
                    schema.append(build_column_with_name(
                        "",
                        "Dump_link",
                        mysql::TypeVarchar,
                        128,
                    ));
                    (schema.col2_schema(), schema.names)
                }
                TRACE_PLAN_TARGET_ESTIMATION => {
                    let mut schema = new_columns_with_names(1);
                    schema.append(build_column_with_name(
                        "",
                        "CE_trace",
                        mysql::TypeVarchar,
                        mysql::MaxBlobWidth,
                    ));
                    (schema.col2_schema(), schema.names)
                }
                TRACE_PLAN_TARGET_DEBUG => {
                    let mut schema = new_columns_with_names(1);
                    schema.append(build_column_with_name(
                        "",
                        "Debug_trace",
                        mysql::TypeVarchar,
                        mysql::MaxBlobWidth,
                    ));
                    (schema.col2_schema(), schema.names)
                }
                _ => {
                    return Err(tidb_base::errors::new(
                        "trace plan target should only be 'estimation'",
                    ));
                }
            }
        } else {
            match trace.format.as_str() {
                TRACE_FORMAT_ROW => {
                    let mut schema = new_columns_with_names(3);
                    schema.append(build_column_with_name(
                        "",
                        "operation",
                        mysql::TypeString,
                        mysql::MaxBlobWidth,
                    ));
                    schema.append(build_column_with_name(
                        "",
                        "startTS",
                        mysql::TypeString,
                        mysql::MaxBlobWidth,
                    ));
                    schema.append(build_column_with_name(
                        "",
                        "duration",
                        mysql::TypeString,
                        mysql::MaxBlobWidth,
                    ));
                    (schema.col2_schema(), schema.names)
                }
                TRACE_FORMAT_JSON => {
                    let mut schema = new_columns_with_names(1);
                    schema.append(build_column_with_name(
                        "",
                        "operation",
                        mysql::TypeString,
                        mysql::MaxBlobWidth,
                    ));
                    (schema.col2_schema(), schema.names)
                }
                TRACE_FORMAT_LOG => {
                    let mut schema = new_columns_with_names(4);
                    schema.append(build_column_with_name(
                        "",
                        "time",
                        mysql::TypeTimestamp,
                        mysql::MaxBlobWidth,
                    ));
                    schema.append(build_column_with_name(
                        "",
                        "event",
                        mysql::TypeString,
                        mysql::MaxBlobWidth,
                    ));
                    schema.append(build_column_with_name(
                        "",
                        "tags",
                        mysql::TypeString,
                        mysql::MaxBlobWidth,
                    ));
                    schema.append(build_column_with_name(
                        "",
                        "spanName",
                        mysql::TypeString,
                        mysql::MaxBlobWidth,
                    ));
                    (schema.col2_schema(), schema.names)
                }
                _ => {
                    return Err(tidb_base::errors::new(
                        "trace format should be one of 'row', 'log' or 'json'",
                    ));
                }
            }
        };

        let inner = trace.take_stmt();
        Ok(crate::core::common_plans::Trace {
            base: uninitialized_base_plan(),
            schema,
            output_names: names,
            stmt_node: Arc::new(parking_lot::Mutex::new(Some(inner))),
            resolve_ctx: self.resolve_ctx.as_ref().map(Arc::clone),
            format: trace.format.clone(),
            optimizer_trace: trace.trace_plan,
            optimizer_trace_target: trace.trace_plan_target.clone(),
            inner_start_offset: trace.inner_start_offset,
            runtime_trace: Arc::new(parking_lot::Mutex::new(None)),
        })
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
        exec_stmt_hints: Vec<tidb_parser::ast::TableOptimizerHint>,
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
            exec_stmt_hints,
            ..Default::default()
        };
        p.prepare_schema()?;
        Ok(p)
    }

    /// `buildExplainFor` gets the last (running or finished) query plan from connection
    /// `#connection_id` (`pkg/planner/core/planbuilder.go:5859`).
    // go: PlanBuilder.buildExplainFor L1 [M-CTX]
    pub fn build_explain_for(
        &mut self,
        ctx: &PlanCtx<'_>,
        explain_for: &tidb_parser::ast::ExplainForStmt,
    ) -> Result<Explain, Error> {
        let Some(process_info) = ctx
            .session_manager
            .as_ref()
            .and_then(|sm| sm.get_process_info(explain_for.connection_id))
        else {
            return Err(tidb_base::dbterror::plannererrors::ErrNoSuchThread
                .gen_with_stack_by_args(vec![Arg::Uint(explain_for.connection_id, "uint64")]));
        };
        if let Some(user) = &ctx.vars.user
            && user.username != process_info.user
        {
            let err =
                tidb_base::dbterror::plannererrors::ErrAccessDenied.gen_with_stack_by_args(vec![
                    Arg::go_string(user.username.as_bytes().to_vec()),
                    Arg::go_string(user.hostname.as_bytes().to_vec()),
                ]);
            // Different from MySQL's behavior and document.
            crate::core::logical_plan_builder::append_visit_info(
                &mut self.visit_info,
                tidb_base::mysql::SuperPriv.0,
                "",
                "",
                "",
                Some(err),
            );
        }

        // Go keeps the Execute plan of a text EXECUTE; its rows are those of the plan inside.
        let execute = process_info
            .plan
            .as_ref()
            .and_then(|p| p.downcast_ref::<crate::core::common_plans::ProcessExecute>());
        let target_plan = match execute {
            Some(execute) => execute.plan.clone(),
            None => process_info
                .plan
                .as_ref()
                .and_then(|p| p.downcast_ref::<PhysicalPlanRef>())
                .cloned(),
        };
        let explain_for_format = explain_for.format.to_lowercase();
        let Some(target_plan) = target_plan else {
            return Ok(Explain {
                format: explain_for_format,
                ..Default::default()
            });
        };
        let explain_rows = if explain_for_format == tidb_types::explain_format::ExplainFormatROW {
            process_info
                .plan_explain_rows
                .as_ref()
                .map(|r| r.rows().to_vec())
                .unwrap_or_default()
        } else {
            Vec::new()
        };
        let mut explain = self.build_explain_plan(
            Some(target_plan),
            &explain_for_format,
            explain_rows,
            false,
            process_info.runtime_stats_coll.clone(),
            Vec::new(),
        )?;
        explain.execute_params = execute.map(|e| Arc::clone(&e.params));
        Ok(explain)
    }

    /// buildExplain builds an `Explain` plan by optimizing the inner statement.
    // go: PlanBuilder.buildExplain L1 [M-CTX]
    pub fn build_explain(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        explain: &mut ExplainStmt,
        is: &dyn InfoSchemaLookup,
    ) -> Result<Explain, Error> {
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
        let opt_res = crate::optimize::optimize_stmt_for_explain(
            ctx,
            &mut node_w,
            is,
            self.domain_is.as_ref().map(|h| h.0.as_ref()),
        );
        if is_cost_trace {
            ctx.vars.stmt_ctx_mut().enable_optimize_trace = origin_trace;
        }
        let (opt_plan, _) = opt_res?;
        let target_plan = match opt_plan {
            crate::optimize::OptimizedPlan::Physical(p) => Some(p),
            crate::optimize::OptimizedPlan::Execute(e) => e.plan,
        };
        let exec_stmt_hints = crate::hint::extract_table_hints_from_stmt_node(&explain.stmt)
            .into_iter()
            .cloned()
            .collect();
        self.build_explain_plan(
            target_plan,
            &explain.format,
            Vec::new(),
            explain.analyze,
            None,
            exec_stmt_hints,
        )
    }

    /// buildPrepare builds a [`Prepare`] plan (`pkg/planner/core/planbuilder.go:1607`).
    // go: PlanBuilder.buildPrepare L1
    pub fn build_prepare(
        &mut self,
        ctx: &PlanCtx<'_>,
        x: &tidb_parser::ast::PrepareStmt,
    ) -> crate::core::common_plans::Prepare {
        use tidb_sessionctx::exprctx::UserVarsReader as _;
        let sql_text = if let Some(sql_var) = &x.sql_var {
            let key = tidb_base::gostd::to_lower(&sql_var.name);
            if let Some(v) = ctx.vars.state.user_vars.get_user_var_val(&key) {
                match v.to_string() {
                    Ok(bytes) => String::from_utf8_lossy(&bytes).into_owned(),
                    Err(err) => {
                        ctx.vars.stmt_ctx().append_warning(err);
                        "NULL".to_owned()
                    }
                }
            } else {
                "NULL".to_owned()
            }
        } else {
            x.sql_text.clone()
        };
        crate::core::common_plans::Prepare::new(x.name.clone(), sql_text)
    }

    /// Builds a [`Deallocate`] plan (`pkg/planner/core/planbuilder.go:563`).
    // go-part: PlanBuilder.Build (DeallocateStmt)
    pub fn build_deallocate(
        &mut self,
        x: &tidb_parser::ast::DeallocateStmt,
    ) -> crate::core::common_plans::Deallocate {
        crate::core::common_plans::Deallocate::new(x.name.clone())
    }

    /// `PlanBuilder.buildDDL` (`pkg/planner/core/planbuilder.go:5518`): builds a [`DDL`] plan for
    /// session-only hypothetical index statements (`CREATE [UNIQUE] INDEX ... TYPE HYPO` and
    /// `DROP HYPO INDEX`), recording `mysql::IndexPriv` in `visit_info` as Go does.
    // go: PlanBuilder.buildDDL L2 (covers session-only hypothetical index DDL; cluster DDL stays out of scope)
    pub fn build_ddl(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        node: &Stmt,
    ) -> Result<crate::core::common_plans::DDL, Error> {
        use crate::core::logical_plan_builder::append_visit_info;
        match node {
            Stmt::CreateIndex(v) if v.is_hypo() => {
                let auth_err = ctx.vars.user.as_ref().map(|u| {
                    tidb_base::dbterror::plannererrors::ErrTableaccessDenied.gen_with_stack_by_args(
                        tidb_base::go_args![
                            "INDEX",
                            u.auth_username.clone(),
                            u.auth_hostname.clone(),
                            v.table.name.l()
                        ],
                    )
                });
                append_visit_info(
                    &mut self.visit_info,
                    tidb_base::mysql::IndexPriv.0,
                    &v.table.schema.l(),
                    &v.table.name.l(),
                    "",
                    auth_err,
                );
                Ok(crate::core::common_plans::DDL::from_create_hypo_index(v))
            }
            Stmt::DropIndex(v) if v.is_hypo => {
                let auth_err = ctx.vars.user.as_ref().map(|u| {
                    tidb_base::dbterror::plannererrors::ErrTableaccessDenied.gen_with_stack_by_args(
                        tidb_base::go_args![
                            "INDEX",
                            u.auth_username.clone(),
                            u.auth_hostname.clone(),
                            v.table.name.l()
                        ],
                    )
                });
                append_visit_info(
                    &mut self.visit_info,
                    tidb_base::mysql::IndexPriv.0,
                    &v.table.schema.l(),
                    &v.table.name.l(),
                    "",
                    auth_err,
                );
                Ok(crate::core::common_plans::DDL::from_drop_hypo_index(v))
            }
            _ => Err(tidb_base::dbterror::ErrNotSupportedYet
                .gen_with_stack_by_args(tidb_base::go_args!["non-hypothetical DDL statement"])),
        }
    }

    /// buildExecute: the `Execute` plan of an `EXECUTE` statement (`pkg/planner/core/planbuilder.go:657`).
    // go: PlanBuilder.buildExecute L1
    pub fn build_execute(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        v: &ExecuteStmt,
    ) -> Result<Execute, Error> {
        let mut params: Vec<ExprRef> = Vec::with_capacity(v.using_vars.len());
        if !v.using_vars.is_empty() {
            let empty_schema = tidb_expression::new_schema(Vec::new());
            let expr_ctx = Arc::clone(&ctx.expr_ctx);
            for expr in &v.using_vars {
                let p = crate::core::expression_rewriter::RewritePlan {
                    id: None,
                    arena: None,
                    schema: &empty_schema,
                    names: &[],
                };
                let new_expr = self
                    .rewrite(expr_ctx.as_ref(), Some(&mut *ctx.vars), expr, p, None, true)?
                    .ok_or_else(|| {
                        tidb_base::errors::new("empty EXECUTE USING expression".to_owned())
                    })?;
                params.push(new_expr);
            }
        }

        let prep_stmt = get_prepared_stmt(v, ctx.vars)?;
        if let Some(args) = &v.binary_args {
            if let Some(exprs) = args.downcast_ref::<Vec<ExprRef>>() {
                params = exprs.clone();
            } else if let Some(datums) = args.downcast_ref::<Vec<Datum>>() {
                params = datums
                    .iter()
                    .map(|d| {
                        let mut ft = tidb_types::etc::FieldType::default();
                        tidb_types::field_type::infer_param_type_from_underlying_value(
                            &d.get_value(),
                            &mut ft,
                        );
                        Arc::new(tidb_expression::Expr::Constant(
                            tidb_expression::Constant::new(d.clone(), ft),
                        )) as ExprRef
                    })
                    .collect();
            } else {
                return Err(tidb_base::errors::new(
                    "invalid EXECUTE binary arguments".to_owned(),
                ));
            }
        }
        Ok(Execute {
            name: v.name.clone(),
            params,
            prep_stmt,
            plan: None,
            output_names: NameSlice::default(),
            stmt_text: String::new(),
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
// go: pkg/parser/ast/flag.go HasWindowFlag L2 (walks immutable Rust AST on demand instead of precomputed parser flag bits)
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
/// Under `EXPLAIN`, a session-level hypothetical TiFlash replica of the table (`HypoTiFlashReplicas`,
/// set through `SET SESSION_STATES`) adds the same TiFlash path as a real available replica.
// go: getPossibleAccessPaths L2 (paths picked by hints are indexes into publicPaths)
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
    let tp = if tidb_infoschema::cluster::is_cluster_table_by_name(&db_name.o, &tbl_info.name.o) {
        kv::TiDB
    } else {
        kv::TiKV
    };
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
    if vars.stmt_ctx().in_explain_stmt
        && let Some(hypo_replicas) = &vars.hypo_tiflash_replicas
    {
        let original_table_name = &tbl_info.name.l;
        if let Some(tables) = hypo_replicas.get(&db_name.l)
            && tables.contains(original_table_name)
        {
            public_paths.push(gen_tiflash_path(tbl_info));
        }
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
    if vars.stmt_ctx().in_explain_stmt
        && let Some(tbl_map) = vars
            .hypo_indexes
            .as_ref()
            .and_then(|dbs| dbs.get(&db_name.l))
            .and_then(|tbls| tbls.get(&tbl_info.name.l))
    {
        let mut entries: Vec<(&String, &tidb_model::IndexInfo)> = tbl_map.iter().collect();
        entries.sort_by_key(|(a, _)| *a);
        for (_, index) in entries {
            public_paths.push(AccessPath {
                index: Some(Arc::new(index.clone())),
                ..AccessPath::default()
            });
        }
    }
    let has_hinted_hypo = vars
        .stmt_ctx()
        .stmt_hints
        .hinted_hypo_indexes
        .as_ref()
        .is_some_and(|m| !m.is_empty());
    if has_hinted_hypo {
        if !vars.stmt_ctx().in_explain_stmt {
            vars.stmt_ctx()
                .append_warning(tidb_base::errors::new_no_stack_error(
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
// go: pkg/parser/ast/flag.go HasAggFlag L2 (walks immutable Rust AST on demand instead of precomputed parser flag bits)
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

/// `utilparser.GetDefaultDB` (`pkg/util/parser/ast.go:27-34`): returns `current_db` if any
/// `TableName` in `stmt` has an empty schema qualifier, else `""`.
// go: pkg/util/parser/ast.go GetDefaultDB L1
fn binding_default_db(stmt: &Stmt, current_db: &str) -> String {
    if tidb_parser::collect_table_names(stmt)
        .iter()
        .any(|(db, _)| db.is_empty())
    {
        current_db.to_owned()
    } else {
        String::new()
    }
}

/// `collectStrOrUserVarList` (`pkg/planner/core/planbuilder.go:917-943`): resolves string literals
/// and `@user_var` elements, splits each by `,`, trims whitespace, and drops empty entries.
// go: collectStrOrUserVarList L1
pub fn collect_str_or_user_var_list_from_vars(
    vars: &SessionVars,
    list: &[tidb_parser::ast::StringOrUserVar],
) -> Result<Vec<String>, Error> {
    let mut result = Vec::with_capacity(list.len());
    for single in list {
        let s = if let Some(uv) = &single.user_var {
            use tidb_sessionctx::variable::uservars::UserVarsReader as _;
            let Some(val) = vars
                .state
                .user_vars
                .get_user_var_val(&uv.name.to_lowercase())
            else {
                return Err(Error::plain(format!(
                    "can't find specified user variable: {}",
                    uv.name
                )));
            };
            String::from_utf8_lossy(&val.to_string()?).into_owned()
        } else {
            single.string_lit.clone()
        };
        for part in s.split(',') {
            let trimmed = part.trim();
            if !trimmed.is_empty() {
                result.push(trimmed.to_owned());
            }
        }
    }
    Ok(result)
}

// glue: collect_str_or_user_var_list_from_vars over the planning context's session variables
fn collect_str_or_user_var_list(
    ctx: &PlanCtx<'_>,
    list: &[tidb_parser::ast::StringOrUserVar],
) -> Result<Vec<String>, Error> {
    collect_str_or_user_var_list_from_vars(ctx.vars, list)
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

/// Builds a schema column and `INFORMATION_SCHEMA` [`FieldName`] (`pkg/planner/core/planbuilder.go:3603`).
// go: buildColumnWithName L1
pub fn build_column_with_name(
    table_name: &str,
    name: &str,
    tp: u8,
    size: isize,
) -> (
    Arc<tidb_expression::Column>,
    Arc<tidb_types::field_name::FieldName>,
) {
    let (mut cs, mut cl) = tidb_types::field_type::default_charset_for_type(tp);
    let mut flag = mysql::UnsignedFlag;
    if tp == mysql::TypeVarchar || tp == mysql::TypeBlob {
        cs = "utf8mb4";
        cl = "utf8mb4_bin";
        flag = 0;
    }
    let mut field_type = tidb_types::etc::FieldType::default();
    field_type.set_type(tp);
    field_type.set_charset(cs);
    field_type.set_collate(cl);
    field_type.set_flen(size);
    field_type.set_flag(flag);
    let col = Arc::new(tidb_expression::Column {
        ret_type: Arc::new(field_type),
        ..Default::default()
    });
    let field_name = Arc::new(tidb_types::field_name::FieldName {
        db_name: tidb_infoschema::metadef::InformationSchemaName.clone(),
        tbl_name: CIStr::new(table_name),
        col_name: CIStr::new(name),
        ..Default::default()
    });
    (col, field_name)
}

struct ColumnsWithNames {
    cols: Vec<Arc<tidb_expression::Column>>,
    names: NameSlice,
}

// go: newColumnsWithNames L1
fn new_columns_with_names(_cap: usize) -> ColumnsWithNames {
    ColumnsWithNames {
        cols: Vec::with_capacity(2),
        names: NameSlice::with_capacity(2),
    }
}

impl ColumnsWithNames {
    // go: columnsWithNames.Append L1
    fn append(
        &mut self,
        (col, name): (
            Arc<tidb_expression::Column>,
            Arc<tidb_types::field_name::FieldName>,
        ),
    ) {
        self.cols.push(col);
        self.names.push(name);
    }

    // go: columnsWithNames.col2Schema L1
    fn col2_schema(&self) -> tidb_expression::Schema {
        tidb_expression::new_schema(self.cols.clone())
    }
}

// go: buildTableDistributionSchema L1
fn build_table_distribution_schema() -> (tidb_expression::Schema, NameSlice) {
    let mut schema = new_columns_with_names(14);
    schema.append(build_column_with_name(
        "",
        "PARTITION_NAME",
        mysql::TypeVarchar,
        4,
    ));
    schema.append(build_column_with_name(
        "",
        "STORE_ID",
        mysql::TypeLonglong,
        4,
    ));
    schema.append(build_column_with_name(
        "",
        "STORE_TYPE",
        mysql::TypeVarchar,
        64,
    ));
    schema.append(build_column_with_name(
        "",
        "REGION_LEADER_COUNT",
        mysql::TypeLonglong,
        4,
    ));
    schema.append(build_column_with_name(
        "",
        "REGION_PEER_COUNT",
        mysql::TypeLonglong,
        4,
    ));
    schema.append(build_column_with_name(
        "",
        "REGION_WRITE_BYTES",
        mysql::TypeLonglong,
        4,
    ));
    schema.append(build_column_with_name(
        "",
        "REGION_WRITE_KEYS",
        mysql::TypeLonglong,
        4,
    ));
    schema.append(build_column_with_name(
        "",
        "REGION_WRITE_QUERY",
        mysql::TypeLonglong,
        4,
    ));
    schema.append(build_column_with_name(
        "",
        "REGION_LEADER_READ_BYTES",
        mysql::TypeLonglong,
        4,
    ));
    schema.append(build_column_with_name(
        "",
        "REGION_LEADER_READ_KEYS",
        mysql::TypeLonglong,
        4,
    ));
    schema.append(build_column_with_name(
        "",
        "REGION_LEADER_READ_QUERY",
        mysql::TypeLonglong,
        4,
    ));
    schema.append(build_column_with_name(
        "",
        "REGION_PEER_READ_BYTES",
        mysql::TypeLonglong,
        4,
    ));
    schema.append(build_column_with_name(
        "",
        "REGION_PEER_READ_KEYS",
        mysql::TypeLonglong,
        4,
    ));
    schema.append(build_column_with_name(
        "",
        "REGION_PEER_READ_QUERY",
        mysql::TypeLonglong,
        4,
    ));
    (schema.col2_schema(), schema.names)
}

// go: buildTableRegionsSchema L1
fn build_table_regions_schema() -> (tidb_expression::Schema, NameSlice) {
    let mut schema = new_columns_with_names(13);
    schema.append(build_column_with_name(
        "",
        "REGION_ID",
        mysql::TypeLonglong,
        4,
    ));
    schema.append(build_column_with_name(
        "",
        "START_KEY",
        mysql::TypeVarchar,
        64,
    ));
    schema.append(build_column_with_name(
        "",
        "END_KEY",
        mysql::TypeVarchar,
        64,
    ));
    schema.append(build_column_with_name(
        "",
        "LEADER_ID",
        mysql::TypeLonglong,
        4,
    ));
    schema.append(build_column_with_name(
        "",
        "LEADER_STORE_ID",
        mysql::TypeLonglong,
        4,
    ));
    schema.append(build_column_with_name("", "PEERS", mysql::TypeVarchar, 64));
    schema.append(build_column_with_name("", "SCATTERING", mysql::TypeTiny, 1));
    schema.append(build_column_with_name(
        "",
        "WRITTEN_BYTES",
        mysql::TypeLonglong,
        4,
    ));
    schema.append(build_column_with_name(
        "",
        "READ_BYTES",
        mysql::TypeLonglong,
        4,
    ));
    schema.append(build_column_with_name(
        "",
        "APPROXIMATE_SIZE(MB)",
        mysql::TypeLonglong,
        4,
    ));
    schema.append(build_column_with_name(
        "",
        "APPROXIMATE_KEYS",
        mysql::TypeLonglong,
        4,
    ));
    schema.append(build_column_with_name(
        "",
        "SCHEDULING_CONSTRAINTS",
        mysql::TypeVarchar,
        256,
    ));
    schema.append(build_column_with_name(
        "",
        "SCHEDULING_STATE",
        mysql::TypeVarchar,
        16,
    ));
    (schema.col2_schema(), schema.names)
}

// go: buildShowProcedureSchema L1
fn build_show_procedure_schema() -> (tidb_expression::Schema, NameSlice) {
    let tbl_name = "ROUTINES";
    let mut schema = new_columns_with_names(11);
    schema.append(build_column_with_name(
        tbl_name,
        "Db",
        mysql::TypeVarchar,
        128,
    ));
    schema.append(build_column_with_name(
        tbl_name,
        "Name",
        mysql::TypeVarchar,
        128,
    ));
    schema.append(build_column_with_name(
        tbl_name,
        "Type",
        mysql::TypeVarchar,
        128,
    ));
    schema.append(build_column_with_name(
        tbl_name,
        "Definer",
        mysql::TypeVarchar,
        128,
    ));
    schema.append(build_column_with_name(
        tbl_name,
        "Modified",
        mysql::TypeDatetime,
        19,
    ));
    schema.append(build_column_with_name(
        tbl_name,
        "Created",
        mysql::TypeDatetime,
        19,
    ));
    schema.append(build_column_with_name(
        tbl_name,
        "Security_type",
        mysql::TypeVarchar,
        128,
    ));
    schema.append(build_column_with_name(
        tbl_name,
        "Comment",
        mysql::TypeBlob,
        196605,
    ));
    schema.append(build_column_with_name(
        tbl_name,
        "character_set_client",
        mysql::TypeVarchar,
        32,
    ));
    schema.append(build_column_with_name(
        tbl_name,
        "collation_connection",
        mysql::TypeVarchar,
        32,
    ));
    schema.append(build_column_with_name(
        tbl_name,
        "Database Collation",
        mysql::TypeVarchar,
        32,
    ));
    (schema.col2_schema(), schema.names)
}

// go: buildShowTriggerSchema L1
fn build_show_trigger_schema() -> (tidb_expression::Schema, NameSlice) {
    let tbl_name = "TRIGGERS";
    let mut schema = new_columns_with_names(11);
    schema.append(build_column_with_name(
        tbl_name,
        "Trigger",
        mysql::TypeVarchar,
        128,
    ));
    schema.append(build_column_with_name(
        tbl_name,
        "Event",
        mysql::TypeVarchar,
        128,
    ));
    schema.append(build_column_with_name(
        tbl_name,
        "Table",
        mysql::TypeVarchar,
        128,
    ));
    schema.append(build_column_with_name(
        tbl_name,
        "Statement",
        mysql::TypeBlob,
        196605,
    ));
    schema.append(build_column_with_name(
        tbl_name,
        "Timing",
        mysql::TypeVarchar,
        128,
    ));
    schema.append(build_column_with_name(
        tbl_name,
        "Created",
        mysql::TypeDatetime,
        19,
    ));
    schema.append(build_column_with_name(
        tbl_name,
        "sql_mode",
        mysql::TypeBlob,
        8192,
    ));
    schema.append(build_column_with_name(
        tbl_name,
        "Definer",
        mysql::TypeVarchar,
        128,
    ));
    schema.append(build_column_with_name(
        tbl_name,
        "character_set_client",
        mysql::TypeVarchar,
        32,
    ));
    schema.append(build_column_with_name(
        tbl_name,
        "collation_connection",
        mysql::TypeVarchar,
        32,
    ));
    schema.append(build_column_with_name(
        tbl_name,
        "Database Collation",
        mysql::TypeVarchar,
        32,
    ));
    (schema.col2_schema(), schema.names)
}

// go: buildShowEventsSchema L1
fn build_show_events_schema() -> (tidb_expression::Schema, NameSlice) {
    let tbl_name = "EVENTS";
    let mut schema = new_columns_with_names(15);
    schema.append(build_column_with_name(
        tbl_name,
        "Db",
        mysql::TypeVarchar,
        128,
    ));
    schema.append(build_column_with_name(
        tbl_name,
        "Name",
        mysql::TypeVarchar,
        128,
    ));
    schema.append(build_column_with_name(
        tbl_name,
        "Time zone",
        mysql::TypeVarchar,
        32,
    ));
    schema.append(build_column_with_name(
        tbl_name,
        "Definer",
        mysql::TypeVarchar,
        128,
    ));
    schema.append(build_column_with_name(
        tbl_name,
        "Type",
        mysql::TypeVarchar,
        128,
    ));
    schema.append(build_column_with_name(
        tbl_name,
        "Execute At",
        mysql::TypeDatetime,
        19,
    ));
    schema.append(build_column_with_name(
        tbl_name,
        "Interval Value",
        mysql::TypeVarchar,
        128,
    ));
    schema.append(build_column_with_name(
        tbl_name,
        "Interval Field",
        mysql::TypeVarchar,
        128,
    ));
    schema.append(build_column_with_name(
        tbl_name,
        "Starts",
        mysql::TypeDatetime,
        19,
    ));
    schema.append(build_column_with_name(
        tbl_name,
        "Ends",
        mysql::TypeDatetime,
        19,
    ));
    schema.append(build_column_with_name(
        tbl_name,
        "Status",
        mysql::TypeVarchar,
        32,
    ));
    schema.append(build_column_with_name(
        tbl_name,
        "Originator",
        mysql::TypeInt24,
        4,
    ));
    schema.append(build_column_with_name(
        tbl_name,
        "character_set_client",
        mysql::TypeVarchar,
        32,
    ));
    schema.append(build_column_with_name(
        tbl_name,
        "collation_connection",
        mysql::TypeVarchar,
        32,
    ));
    schema.append(build_column_with_name(
        tbl_name,
        "Database Collation",
        mysql::TypeVarchar,
        32,
    ));
    (schema.col2_schema(), schema.names)
}

// go: buildShowWarningsSchema L1
fn build_show_warnings_schema() -> (tidb_expression::Schema, NameSlice) {
    let tbl_name = "WARNINGS";
    let mut schema = new_columns_with_names(3);
    schema.append(build_column_with_name(
        tbl_name,
        "Level",
        mysql::TypeVarchar,
        64,
    ));
    schema.append(build_column_with_name(
        tbl_name,
        "Code",
        mysql::TypeLong,
        19,
    ));
    schema.append(build_column_with_name(
        tbl_name,
        "Message",
        mysql::TypeVarchar,
        64,
    ));
    (schema.col2_schema(), schema.names)
}

/// Trace output format constants (`pkg/planner/core/planbuilder.go:5768-5776`).
pub const TRACE_FORMAT_ROW: &str = "row";
pub const TRACE_FORMAT_JSON: &str = "json";
pub const TRACE_FORMAT_LOG: &str = "log";
pub const TRACE_PLAN_TARGET_ESTIMATION: &str = "estimation";
pub const TRACE_PLAN_TARGET_DEBUG: &str = "debug";

// go: buildShowDDLFields L1
pub fn build_show_ddl_fields() -> (tidb_expression::Schema, NameSlice) {
    let mut schema = new_columns_with_names(6);
    schema.append(build_column_with_name(
        "",
        "SCHEMA_VER",
        mysql::TypeLonglong,
        4,
    ));
    schema.append(build_column_with_name(
        "",
        "OWNER_ID",
        mysql::TypeVarchar,
        64,
    ));
    schema.append(build_column_with_name(
        "",
        "OWNER_ADDRESS",
        mysql::TypeVarchar,
        32,
    ));
    schema.append(build_column_with_name(
        "",
        "RUNNING_JOBS",
        mysql::TypeVarchar,
        256,
    ));
    schema.append(build_column_with_name(
        "",
        "SELF_ID",
        mysql::TypeVarchar,
        64,
    ));
    schema.append(build_column_with_name("", "QUERY", mysql::TypeVarchar, 256));
    (schema.col2_schema(), schema.names)
}

// go: buildShowDDLJobsFields L1
pub fn build_show_ddl_jobs_fields() -> (tidb_expression::Schema, NameSlice) {
    let mut schema = new_columns_with_names(13);
    schema.append(build_column_with_name("", "JOB_ID", mysql::TypeLonglong, 4));
    schema.append(build_column_with_name(
        "",
        "DB_NAME",
        mysql::TypeVarchar,
        64,
    ));
    schema.append(build_column_with_name(
        "",
        "TABLE_NAME",
        mysql::TypeVarchar,
        64,
    ));
    schema.append(build_column_with_name(
        "",
        "JOB_TYPE",
        mysql::TypeVarchar,
        64,
    ));
    schema.append(build_column_with_name(
        "",
        "SCHEMA_STATE",
        mysql::TypeVarchar,
        64,
    ));
    schema.append(build_column_with_name(
        "",
        "SCHEMA_ID",
        mysql::TypeLonglong,
        4,
    ));
    schema.append(build_column_with_name(
        "",
        "TABLE_ID",
        mysql::TypeLonglong,
        4,
    ));
    schema.append(build_column_with_name(
        "",
        "ROW_COUNT",
        mysql::TypeLonglong,
        4,
    ));
    schema.append(build_column_with_name(
        "",
        "CREATE_TIME",
        mysql::TypeDatetime,
        19,
    ));
    schema.append(build_column_with_name(
        "",
        "START_TIME",
        mysql::TypeDatetime,
        19,
    ));
    schema.append(build_column_with_name(
        "",
        "END_TIME",
        mysql::TypeDatetime,
        19,
    ));
    schema.append(build_column_with_name("", "STATE", mysql::TypeVarchar, 64));
    schema.append(build_column_with_name(
        "",
        "COMMENTS",
        mysql::TypeVarchar,
        65535,
    ));
    (schema.col2_schema(), schema.names)
}

// go: buildShowDDLJobQueriesFields L1
pub fn build_show_ddl_job_queries_fields() -> (tidb_expression::Schema, NameSlice) {
    let mut schema = new_columns_with_names(1);
    schema.append(build_column_with_name("", "QUERY", mysql::TypeVarchar, 256));
    (schema.col2_schema(), schema.names)
}

// go: buildShowDDLJobQueriesWithRangeFields L1
pub fn build_show_ddl_job_queries_with_range_fields() -> (tidb_expression::Schema, NameSlice) {
    let mut schema = new_columns_with_names(2);
    schema.append(build_column_with_name("", "JOB_ID", mysql::TypeVarchar, 64));
    schema.append(build_column_with_name("", "QUERY", mysql::TypeVarchar, 256));
    (schema.col2_schema(), schema.names)
}

// go: buildAdminShowBDRRoleFields L1
pub fn build_admin_show_bdr_role_fields() -> (tidb_expression::Schema, NameSlice) {
    let mut schema = new_columns_with_names(1);
    schema.append(build_column_with_name("", "BDR_ROLE", mysql::TypeString, 1));
    (schema.col2_schema(), schema.names)
}

// go: buildShowSlowSchema L1
pub fn build_show_slow_schema() -> (tidb_expression::Schema, NameSlice) {
    let (longlong_size, _) = mysql::get_default_field_length_and_decimal(mysql::TypeLonglong);
    let (tiny_size, _) = mysql::get_default_field_length_and_decimal(mysql::TypeTiny);
    let (timestamp_size, _) = mysql::get_default_field_length_and_decimal(mysql::TypeTimestamp);
    let (duration_size, _) = mysql::get_default_field_length_and_decimal(mysql::TypeDuration);

    let mut schema = new_columns_with_names(14);
    schema.append(build_column_with_name("", "SQL", mysql::TypeVarchar, 4096));
    schema.append(build_column_with_name(
        "",
        "START",
        mysql::TypeTimestamp,
        timestamp_size,
    ));
    schema.append(build_column_with_name(
        "",
        "DURATION",
        mysql::TypeDuration,
        duration_size,
    ));
    schema.append(build_column_with_name(
        "",
        "DETAILS",
        mysql::TypeVarchar,
        256,
    ));
    schema.append(build_column_with_name(
        "",
        "SUCC",
        mysql::TypeTiny,
        tiny_size,
    ));
    schema.append(build_column_with_name(
        "",
        "CONN_ID",
        mysql::TypeLonglong,
        longlong_size,
    ));
    schema.append(build_column_with_name(
        "",
        "TRANSACTION_TS",
        mysql::TypeLonglong,
        longlong_size,
    ));
    schema.append(build_column_with_name("", "USER", mysql::TypeVarchar, 32));
    schema.append(build_column_with_name("", "DB", mysql::TypeVarchar, 64));
    schema.append(build_column_with_name(
        "",
        "TABLE_IDS",
        mysql::TypeVarchar,
        256,
    ));
    schema.append(build_column_with_name(
        "",
        "INDEX_IDS",
        mysql::TypeVarchar,
        256,
    ));
    schema.append(build_column_with_name(
        "",
        "INTERNAL",
        mysql::TypeTiny,
        tiny_size,
    ));
    schema.append(build_column_with_name("", "DIGEST", mysql::TypeVarchar, 64));
    schema.append(build_column_with_name(
        "",
        "SESSION_ALIAS",
        mysql::TypeVarchar,
        64,
    ));
    (schema.col2_schema(), schema.names)
}

// go: buildShowNextRowID L1
pub fn build_show_next_row_id() -> (tidb_expression::Schema, NameSlice) {
    let mut schema = new_columns_with_names(4);
    schema.append(build_column_with_name(
        "",
        "DB_NAME",
        mysql::TypeVarchar,
        mysql::MaxDatabaseNameLength,
    ));
    schema.append(build_column_with_name(
        "",
        "TABLE_NAME",
        mysql::TypeVarchar,
        mysql::MaxTableNameLength,
    ));
    schema.append(build_column_with_name(
        "",
        "COLUMN_NAME",
        mysql::TypeVarchar,
        mysql::MaxColumnNameLength,
    ));
    schema.append(build_column_with_name(
        "",
        "NEXT_GLOBAL_ROW_ID",
        mysql::TypeLonglong,
        4,
    ));
    schema.append(build_column_with_name(
        "",
        "ID_TYPE",
        mysql::TypeVarchar,
        15,
    ));
    (schema.col2_schema(), schema.names)
}

// go: extractPatternLikeOrIlikeName L1
fn extract_pattern_like_or_ilike_name(pattern_like: Option<&Expr>) -> String {
    let Some(Expr::Value(v)) = pattern_like else {
        return String::new();
    };
    v.datum
        .as_str_bytes()
        .map(|b| String::from_utf8_lossy(b).into_owned())
        .unwrap_or_default()
}

// go: convert2OutputSchemasAndNames L1
pub fn convert2_output_schemas_and_names(
    names: &[String],
    ftypes: &[u8],
    flags: &[usize],
) -> (tidb_expression::Schema, NameSlice) {
    let mut cols = Vec::with_capacity(names.len());
    let mut output_names = Vec::with_capacity(names.len());
    for (i, name) in names.iter().enumerate() {
        output_names.push(Arc::new(tidb_types::field_name::FieldName {
            col_name: CIStr::new(name),
            ..Default::default()
        }));
        // Use varchar as the default return column type.
        let mut tp = mysql::TypeVarchar;
        if !ftypes.is_empty() && ftypes[i] != mysql::TypeUnspecified {
            tp = ftypes[i];
        }
        let mut field_type = tidb_types::field_type::new_field_type(tp);
        let (flen, decimal) = mysql::get_default_field_length_and_decimal(tp);
        field_type.set_flen(flen);
        field_type.set_decimal(decimal);
        let (charset, collate) = tidb_types::field_type::default_charset_for_type(tp);
        field_type.set_charset(charset);
        field_type.set_collate(collate);
        if !flags.is_empty() {
            field_type.set_flag(flags[i]);
        }
        cols.push(Arc::new(tidb_expression::Column {
            ret_type: Arc::new(field_type),
            ..Default::default()
        }));
    }
    (tidb_expression::new_schema(cols), output_names.into())
}

/// buildShowSchema builds column info for ShowStmt including column name and type.
// go: buildShowSchema L1
pub fn build_show_schema(
    s: &tidb_parser::ast::ShowStmt,
    is_view: bool,
    is_sequence: bool,
) -> (tidb_expression::Schema, NameSlice) {
    use tidb_parser::ast::ShowStmtType as T;
    let strs = |xs: &[&str]| -> Vec<String> { xs.iter().map(|&x| x.to_owned()).collect() };
    let mut names: Vec<String> = Vec::new();
    let mut ftypes: Vec<u8> = Vec::new();
    let mut flags: Vec<usize> = Vec::new();

    match s.tp {
        T::BinlogStatus => {
            names = strs(&[
                "File",
                "Position",
                "Binlog_Do_DB",
                "Binlog_Ignore_DB",
                "Executed_Gtid_Set",
            ]);
            ftypes = vec![
                mysql::TypeVarchar,
                mysql::TypeLonglong,
                mysql::TypeVarchar,
                mysql::TypeVarchar,
                mysql::TypeVarchar,
            ];
        }
        T::ProcedureStatus | T::FunctionStatus => return build_show_procedure_schema(),
        T::Triggers => return build_show_trigger_schema(),
        T::Events => return build_show_events_schema(),
        T::Warnings | T::Errors => {
            if s.count_warnings_or_errors {
                names = strs(&["Count"]);
                ftypes = vec![mysql::TypeLong];
            } else {
                return build_show_warnings_schema();
            }
        }
        T::Regions => return build_table_regions_schema(),
        T::Distributions => return build_table_distribution_schema(),
        T::Engines => {
            names = strs(&[
                "Engine",
                "Support",
                "Comment",
                "Transactions",
                "XA",
                "Savepoints",
            ]);
        }
        T::Config => {
            names = strs(&["Type", "Instance", "Name", "Value"]);
        }
        T::Databases => {
            let mut field_db = "Database".to_owned();
            let pattern_name = extract_pattern_like_or_ilike_name(s.pattern.as_ref());
            if !pattern_name.is_empty() {
                field_db = format!("{field_db} ({pattern_name})");
            }
            names = vec![field_db];
        }
        T::OpenTables => {
            names = strs(&["Database", "Table", "In_use", "Name_locked"]);
            ftypes = vec![
                mysql::TypeVarchar,
                mysql::TypeVarchar,
                mysql::TypeLong,
                mysql::TypeLong,
            ];
        }
        T::Tables => {
            let mut field_table = format!("Tables_in_{}", s.db_name);
            let pattern_name = extract_pattern_like_or_ilike_name(s.pattern.as_ref());
            if !pattern_name.is_empty() {
                field_table = format!("{field_table} ({pattern_name})");
            }
            names = vec![field_table];
            if s.full {
                names.push("Table_type".to_owned());
            }
        }
        T::TableStatus => {
            names = strs(&[
                "Name",
                "Engine",
                "Version",
                "Row_format",
                "Rows",
                "Avg_row_length",
                "Data_length",
                "Max_data_length",
                "Index_length",
                "Data_free",
                "Auto_increment",
                "Create_time",
                "Update_time",
                "Check_time",
                "Collation",
                "Checksum",
                "Create_options",
                "Comment",
            ]);
            ftypes = vec![
                mysql::TypeVarchar,
                mysql::TypeVarchar,
                mysql::TypeLonglong,
                mysql::TypeVarchar,
                mysql::TypeLonglong,
                mysql::TypeLonglong,
                mysql::TypeLonglong,
                mysql::TypeLonglong,
                mysql::TypeLonglong,
                mysql::TypeLonglong,
                mysql::TypeLonglong,
                mysql::TypeDatetime,
                mysql::TypeDatetime,
                mysql::TypeDatetime,
                mysql::TypeVarchar,
                mysql::TypeVarchar,
                mysql::TypeVarchar,
                mysql::TypeVarchar,
            ];
        }
        T::Columns => {
            names = strs(&tidb_infoschema::table::column::col_desc_field_names(
                s.full,
            ));
        }
        T::Charset => {
            names = strs(&["Charset", "Description", "Default collation", "Maxlen"]);
            ftypes = vec![
                mysql::TypeVarchar,
                mysql::TypeVarchar,
                mysql::TypeVarchar,
                mysql::TypeLonglong,
            ];
        }
        T::Variables | T::Status => {
            names = strs(&["Variable_name", "Value"]);
        }
        T::Collation => {
            names = strs(&[
                "Collation",
                "Charset",
                "Id",
                "Default",
                "Compiled",
                "Sortlen",
                "Pad_attribute",
            ]);
            ftypes = vec![
                mysql::TypeVarchar,
                mysql::TypeVarchar,
                mysql::TypeLonglong,
                mysql::TypeVarchar,
                mysql::TypeVarchar,
                mysql::TypeLonglong,
                mysql::TypeVarchar,
            ];
            flags = vec![0, 0, mysql::UnsignedFlag | mysql::NotNullFlag, 0, 0, 0, 0];
        }
        T::CreateTable | T::CreateSequence => {
            if is_sequence {
                names = strs(&["Sequence", "Create Sequence"]);
            } else if is_view {
                names = strs(&[
                    "View",
                    "Create View",
                    "character_set_client",
                    "collation_connection",
                ]);
            } else {
                names = strs(&["Table", "Create Table"]);
            }
        }
        T::CreatePlacementPolicy => {
            names = strs(&["Policy", "Create Policy"]);
        }
        T::CreateResourceGroup => {
            names = strs(&["Resource_Group", "Create Resource Group"]);
        }
        T::CreateUser => {
            if let Some(u) = &s.user {
                names = vec![format!("CREATE USER for {}", u.to_string())];
            }
        }
        T::CreateView => {
            names = strs(&[
                "View",
                "Create View",
                "character_set_client",
                "collation_connection",
            ]);
        }
        T::CreateDatabase => {
            names = strs(&["Database", "Create Database"]);
        }
        T::Grants => {
            if let Some(u) = &s.user {
                names = vec![format!("Grants for {}", u.to_string())];
            } else {
                // Don't know the name yet, so just say "user"
                names = strs(&["Grants for User"]);
            }
        }
        T::Index => {
            names = strs(&[
                "Table",
                "Non_unique",
                "Key_name",
                "Seq_in_index",
                "Column_name",
                "Collation",
                "Cardinality",
                "Sub_part",
                "Packed",
                "Null",
                "Index_type",
                "Comment",
                "Index_comment",
                "Visible",
                "Expression",
                "Clustered",
                "Global",
            ]);
            ftypes = vec![
                mysql::TypeVarchar,
                mysql::TypeLonglong,
                mysql::TypeVarchar,
                mysql::TypeLonglong,
                mysql::TypeVarchar,
                mysql::TypeVarchar,
                mysql::TypeLonglong,
                mysql::TypeLonglong,
                mysql::TypeVarchar,
                mysql::TypeVarchar,
                mysql::TypeVarchar,
                mysql::TypeVarchar,
                mysql::TypeVarchar,
                mysql::TypeVarchar,
                mysql::TypeVarchar,
                mysql::TypeVarchar,
                mysql::TypeVarchar,
            ];
        }
        T::Plugins => {
            names = strs(&["Name", "Status", "Type", "Library", "License", "Version"]);
            ftypes = vec![
                mysql::TypeVarchar,
                mysql::TypeVarchar,
                mysql::TypeVarchar,
                mysql::TypeVarchar,
                mysql::TypeVarchar,
                mysql::TypeVarchar,
            ];
        }
        T::ProcessList => {
            names = strs(&[
                "Id", "User", "Host", "db", "Command", "Time", "State", "Info",
            ]);
            ftypes = vec![
                mysql::TypeLonglong,
                mysql::TypeVarchar,
                mysql::TypeVarchar,
                mysql::TypeVarchar,
                mysql::TypeVarchar,
                mysql::TypeLong,
                mysql::TypeVarchar,
                mysql::TypeString,
            ];
        }
        T::StatsMeta => {
            names = strs(&[
                "Db_name",
                "Table_name",
                "Partition_name",
                "Update_time",
                "Modify_count",
                "Row_count",
                "Last_analyze_time",
            ]);
            ftypes = vec![
                mysql::TypeVarchar,
                mysql::TypeVarchar,
                mysql::TypeVarchar,
                mysql::TypeDatetime,
                mysql::TypeLonglong,
                mysql::TypeLonglong,
                mysql::TypeDatetime,
            ];
        }
        T::StatsExtended => {
            names = strs(&[
                "Db_name",
                "Table_name",
                "Stats_name",
                "Column_names",
                "Stats_type",
                "Stats_val",
                "Last_update_version",
            ]);
            ftypes = vec![
                mysql::TypeVarchar,
                mysql::TypeVarchar,
                mysql::TypeVarchar,
                mysql::TypeVarchar,
                mysql::TypeVarchar,
                mysql::TypeVarchar,
                mysql::TypeLonglong,
            ];
        }
        T::StatsHistograms => {
            names = strs(&[
                "Db_name",
                "Table_name",
                "Partition_name",
                "Column_name",
                "Is_index",
                "Update_time",
                "Distinct_count",
                "Null_count",
                "Avg_col_size",
                "Correlation",
                "Load_status",
                "Total_mem_usage",
                "Hist_mem_usage",
                "Topn_mem_usage",
                "Cms_mem_usage",
            ]);
            ftypes = vec![
                mysql::TypeVarchar,
                mysql::TypeVarchar,
                mysql::TypeVarchar,
                mysql::TypeVarchar,
                mysql::TypeTiny,
                mysql::TypeDatetime,
                mysql::TypeLonglong,
                mysql::TypeLonglong,
                mysql::TypeDouble,
                mysql::TypeDouble,
                mysql::TypeVarchar,
                mysql::TypeLonglong,
                mysql::TypeLonglong,
                mysql::TypeLonglong,
                mysql::TypeLonglong,
            ];
        }
        T::StatsBuckets => {
            names = strs(&[
                "Db_name",
                "Table_name",
                "Partition_name",
                "Column_name",
                "Is_index",
                "Bucket_id",
                "Count",
                "Repeats",
                "Lower_Bound",
                "Upper_Bound",
                "Ndv",
            ]);
            ftypes = vec![
                mysql::TypeVarchar,
                mysql::TypeVarchar,
                mysql::TypeVarchar,
                mysql::TypeVarchar,
                mysql::TypeTiny,
                mysql::TypeLonglong,
                mysql::TypeLonglong,
                mysql::TypeLonglong,
                mysql::TypeVarchar,
                mysql::TypeVarchar,
                mysql::TypeLonglong,
            ];
        }
        T::StatsTopN => {
            names = strs(&[
                "Db_name",
                "Table_name",
                "Partition_name",
                "Column_name",
                "Is_index",
                "Value",
                "Count",
            ]);
            ftypes = vec![
                mysql::TypeVarchar,
                mysql::TypeVarchar,
                mysql::TypeVarchar,
                mysql::TypeVarchar,
                mysql::TypeTiny,
                mysql::TypeVarchar,
                mysql::TypeLonglong,
            ];
        }
        T::StatsHealthy => {
            names = strs(&["Db_name", "Table_name", "Partition_name", "Healthy"]);
            ftypes = vec![
                mysql::TypeVarchar,
                mysql::TypeVarchar,
                mysql::TypeVarchar,
                mysql::TypeLonglong,
            ];
        }
        T::HistogramsInFlight => {
            names = strs(&["HistogramsInFlight"]);
            ftypes = vec![mysql::TypeLonglong];
        }
        T::ColumnStatsUsage => {
            names = strs(&[
                "Db_name",
                "Table_name",
                "Partition_name",
                "Column_name",
                "Last_used_at",
                "Last_analyzed_at",
            ]);
            ftypes = vec![
                mysql::TypeVarchar,
                mysql::TypeVarchar,
                mysql::TypeVarchar,
                mysql::TypeVarchar,
                mysql::TypeDatetime,
                mysql::TypeDatetime,
            ];
        }
        T::StatsLocked => {
            names = strs(&["Db_name", "Table_name", "Partition_name", "Status"]);
            ftypes = vec![
                mysql::TypeVarchar,
                mysql::TypeVarchar,
                mysql::TypeVarchar,
                mysql::TypeVarchar,
            ];
        }
        T::Profiles => {
            names = strs(&["Query_ID", "Duration", "Query"]);
            ftypes = vec![mysql::TypeLong, mysql::TypeDouble, mysql::TypeVarchar];
        }
        T::MasterStatus => {
            names = strs(&[
                "File",
                "Position",
                "Binlog_Do_DB",
                "Binlog_Ignore_DB",
                "Executed_Gtid_Set",
            ]);
            ftypes = vec![
                mysql::TypeVarchar,
                mysql::TypeLonglong,
                mysql::TypeVarchar,
                mysql::TypeVarchar,
                mysql::TypeVarchar,
            ];
        }
        T::Privileges => {
            names = strs(&["Privilege", "Context", "Comment"]);
            ftypes = vec![mysql::TypeVarchar, mysql::TypeVarchar, mysql::TypeVarchar];
        }
        T::Bindings => {
            names = strs(&[
                "Original_sql",
                "Bind_sql",
                "Default_db",
                "Status",
                "Create_time",
                "Update_time",
                "Charset",
                "Collation",
                "Source",
                "Sql_digest",
                "Plan_digest",
            ]);
            ftypes = vec![
                mysql::TypeVarchar,
                mysql::TypeVarchar,
                mysql::TypeVarchar,
                mysql::TypeVarchar,
                mysql::TypeDatetime,
                mysql::TypeDatetime,
                mysql::TypeVarchar,
                mysql::TypeVarchar,
                mysql::TypeVarchar,
                mysql::TypeVarchar,
                mysql::TypeVarchar,
            ];
        }
        T::BindingCacheStatus => {
            names = strs(&[
                "bindings_in_cache",
                "bindings_in_table",
                "memory_usage",
                "memory_quota",
            ]);
            ftypes = vec![
                mysql::TypeLonglong,
                mysql::TypeLonglong,
                mysql::TypeVarchar,
                mysql::TypeVarchar,
            ];
        }
        T::AnalyzeStatus => {
            names = strs(&[
                "Table_schema",
                "Table_name",
                "Partition_name",
                "Job_info",
                "Processed_rows",
                "Start_time",
                "End_time",
                "State",
                "Fail_reason",
                "Instance",
                "Process_ID",
                "Remaining_seconds",
                "Progress",
                "Estimated_total_rows",
            ]);
            ftypes = vec![
                mysql::TypeVarchar,
                mysql::TypeVarchar,
                mysql::TypeVarchar,
                mysql::TypeVarchar,
                mysql::TypeLonglong,
                mysql::TypeDatetime,
                mysql::TypeDatetime,
                mysql::TypeVarchar,
                mysql::TypeVarchar,
                mysql::TypeVarchar,
                mysql::TypeLonglong,
                mysql::TypeVarchar,
                mysql::TypeDouble,
                mysql::TypeLonglong,
            ];
        }
        T::Builtins => {
            names = strs(&["Supported_builtin_functions"]);
            ftypes = vec![mysql::TypeVarchar];
        }
        T::Backups | T::Restores => {
            names = strs(&[
                "Id",
                "Destination",
                "State",
                "Progress",
                "Queue_time",
                "Execution_time",
                "Finish_time",
                "Connection",
                "Message",
            ]);
            ftypes = vec![
                mysql::TypeLonglong,
                mysql::TypeVarchar,
                mysql::TypeVarchar,
                mysql::TypeDouble,
                mysql::TypeDatetime,
                mysql::TypeDatetime,
                mysql::TypeDatetime,
                mysql::TypeLonglong,
                mysql::TypeVarchar,
            ];
        }
        T::PlacementLabels => {
            names = strs(&["Key", "Values"]);
            ftypes = vec![mysql::TypeVarchar, mysql::TypeJSON];
        }
        T::Placement
        | T::PlacementForDatabase
        | T::PlacementForTable
        | T::PlacementForPartition => {
            names = strs(&["Target", "Placement", "Scheduling_State"]);
            ftypes = vec![mysql::TypeVarchar, mysql::TypeVarchar, mysql::TypeVarchar];
        }
        T::SessionStates => {
            names = strs(&["Session_states", "Session_token"]);
            ftypes = vec![mysql::TypeJSON, mysql::TypeJSON];
        }
        T::ImportJobs => {
            names = strs(&[
                "Job_ID",
                "Data_Source",
                "Target_Table",
                "Table_ID",
                "Phase",
                "Status",
                "Source_File_Size",
                "Imported_Rows",
                "Result_Message",
                "Create_Time",
                "Start_Time",
                "End_Time",
                "Created_By",
            ]);
            ftypes = vec![
                mysql::TypeLonglong,
                mysql::TypeString,
                mysql::TypeString,
                mysql::TypeLonglong,
                mysql::TypeString,
                mysql::TypeString,
                mysql::TypeString,
                mysql::TypeLonglong,
                mysql::TypeString,
                mysql::TypeTimestamp,
                mysql::TypeTimestamp,
                mysql::TypeTimestamp,
                mysql::TypeString,
            ];
        }
        T::DistributionJobs => {
            names = strs(&[
                "Job_ID",
                "Database",
                "Table",
                "Partition_List",
                "Engine",
                "Rule",
                "Status",
                "Timeout",
                "Create_Time",
                "Start_Time",
                "Finish_Time",
            ]);
            ftypes = vec![
                mysql::TypeLonglong,
                mysql::TypeString,
                mysql::TypeString,
                mysql::TypeString,
                mysql::TypeString,
                mysql::TypeString,
                mysql::TypeString,
                mysql::TypeString,
                mysql::TypeTimestamp,
                mysql::TypeTimestamp,
                mysql::TypeTimestamp,
            ];
        }
        T::Affinity => {
            names = strs(&[
                "Db_name",
                "Table_name",
                "Partition_name",
                "Leader_store_id",
                "Voter_store_ids",
                "Status",
                "Region_count",
                "Affinity_region_count",
            ]);
            ftypes = vec![
                mysql::TypeVarchar,
                mysql::TypeVarchar,
                mysql::TypeVarchar,
                mysql::TypeLonglong,
                mysql::TypeVarchar,
                mysql::TypeVarchar,
                mysql::TypeLonglong,
                mysql::TypeLonglong,
            ];
        }
        _ => {}
    }
    convert2_output_schemas_and_names(&names, &ftypes, &flags)
}

impl<'ast> PlanBuilder<'ast> {
    /// Builds a leaf physical plan for read-only `ADMIN SHOW` statements other than
    /// `ADMIN SHOW DDL JOBS` (which goes through [`Self::build_admin_show_ddl_jobs`] so a
    /// `WHERE` clause compiles as a `LogicalSelection`).
    // go: PlanBuilder.buildAdmin L2 (ADMIN SHOW, binding and blacklist reload forms; the other ADMIN forms remain unported D02.2/X)
    pub fn build_admin(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        admin: &tidb_parser::ast::AdminStmt,
    ) -> Result<PhysicalPlanRef, Error> {
        use crate::core::common_plans::{
            AdminShowBDRRole, ReloadExprPushdownBlacklist, ReloadOptRuleBlacklist, SQLBindOpType,
            SQLBindPlan, ShowDDL, ShowDDLJobQueries, ShowDDLJobQueriesWithRange, ShowSlow,
        };
        use crate::core::logical_plan_builder::append_visit_info;
        use tidb_parser::ast::AdminStmtType as A;

        let alloc_ids = |ctx: &mut PlanCtx<'_>, mut schema: tidb_expression::Schema| {
            for col in &mut schema.columns {
                let mut c = (**col).clone();
                c.unique_id = ctx.vars.alloc_plan_column_id();
                *col = Arc::new(c);
            }
            schema
        };

        let plan: PhysicalPlanRef = match admin.tp {
            A::AdminShowDDL => {
                let (schema, output_names) = build_show_ddl_fields();
                Arc::new(ShowDDL {
                    base: uninitialized_base_plan(),
                    schema: alloc_ids(ctx, schema),
                    output_names,
                })
            }
            A::AdminShowDDLJobQueries => {
                let (schema, output_names) = build_show_ddl_job_queries_fields();
                Arc::new(ShowDDLJobQueries {
                    base: uninitialized_base_plan(),
                    schema: alloc_ids(ctx, schema),
                    output_names,
                    job_ids: admin.job_ids.clone(),
                })
            }
            A::AdminShowDDLJobQueriesWithRange => {
                let (schema, output_names) = build_show_ddl_job_queries_with_range_fields();
                Arc::new(ShowDDLJobQueriesWithRange {
                    base: uninitialized_base_plan(),
                    schema: alloc_ids(ctx, schema),
                    output_names,
                    limit: admin.limit_simple.count,
                    offset: admin.limit_simple.offset,
                })
            }
            A::AdminShowBDRRole => {
                let (schema, output_names) = build_admin_show_bdr_role_fields();
                Arc::new(AdminShowBDRRole {
                    base: uninitialized_base_plan(),
                    schema: alloc_ids(ctx, schema),
                    output_names,
                })
            }
            A::AdminShowSlow => {
                let (schema, output_names) = build_show_slow_schema();
                let show_slow = admin.show_slow.as_deref().copied().unwrap_or_default();
                Arc::new(ShowSlow {
                    base: uninitialized_base_plan(),
                    schema: alloc_ids(ctx, schema),
                    output_names,
                    show_slow,
                })
            }
            // Go returns both before the SUPER check (`planbuilder.go:1709-1712`).
            A::AdminReloadExprPushdownBlacklist => {
                return Ok(Arc::new(ReloadExprPushdownBlacklist {
                    base: uninitialized_base_plan(),
                    schema: tidb_expression::Schema::default(),
                    output_names: NameSlice::new(),
                }));
            }
            A::AdminReloadOptRuleBlacklist => {
                return Ok(Arc::new(ReloadOptRuleBlacklist {
                    base: uninitialized_base_plan(),
                    schema: tidb_expression::Schema::default(),
                    output_names: NameSlice::new(),
                }));
            }
            A::AdminFlushBindings => {
                // Match Go `PlanBuilder.buildAdmin` (`planbuilder.go:1717-1718`): returns early
                // before `appendVisitInfo(..., mysql.SuperPriv, ...)`, requiring no SuperPriv.
                return Ok(Arc::new(SQLBindPlan {
                    base: uninitialized_base_plan(),
                    schema: tidb_expression::Schema::default(),
                    output_names: NameSlice::new(),
                    sql_bind_op: SQLBindOpType::OpFlushBindings,
                    is_global: true,
                    details: Vec::new(),
                }));
            }
            A::AdminCaptureBindings => {
                // Match Go `PlanBuilder.buildAdmin` (`planbuilder.go:1719-1720`): no SuperPriv.
                return Ok(Arc::new(SQLBindPlan {
                    base: uninitialized_base_plan(),
                    schema: tidb_expression::Schema::default(),
                    output_names: NameSlice::new(),
                    sql_bind_op: SQLBindOpType::OpCaptureBindings,
                    is_global: true,
                    details: Vec::new(),
                }));
            }
            A::AdminEvolveBindings => {
                // Match Go `PlanBuilder.buildAdmin` (`planbuilder.go:1721-1727`): returns early
                // before `appendVisitInfo(..., mysql.SuperPriv, ...)`. When `CheckTableBeforeDrop`
                // is false (the default), returns the not-GA error; otherwise returns
                // `OpEvolveBindings` (which executes as a no-op in `SQLBindExec`).
                if !tidb_base::config::CheckTableBeforeDrop
                    .load(std::sync::atomic::Ordering::SeqCst)
                {
                    return Err(Error::plain(
                        "Cannot enable baseline evolution feature, it is not generally available now",
                    ));
                }
                return Ok(Arc::new(SQLBindPlan {
                    base: uninitialized_base_plan(),
                    schema: tidb_expression::Schema::default(),
                    output_names: NameSlice::new(),
                    sql_bind_op: SQLBindOpType::OpEvolveBindings,
                    is_global: true,
                    details: Vec::new(),
                }));
            }
            A::AdminReloadBindings => {
                // Match Go `PlanBuilder.buildAdmin` (`planbuilder.go:1728-1729`): returns early
                // before `appendVisitInfo(..., mysql.SuperPriv, ...)`, requiring no SuperPriv.
                return Ok(Arc::new(SQLBindPlan {
                    base: uninitialized_base_plan(),
                    schema: tidb_expression::Schema::default(),
                    output_names: NameSlice::new(),
                    sql_bind_op: SQLBindOpType::OpReloadBindings,
                    is_global: true,
                    details: Vec::new(),
                }));
            }
            A::AdminShowDDLJobs => {
                return Err(tidb_base::errors::new(
                    "AdminShowDDLJobs must be built via build_admin_show_ddl_jobs",
                ));
            }
        };
        // Admin command can only be executed by administrator.
        append_visit_info(&mut self.visit_info, mysql::SuperPriv.0, "", "", "", None);
        Ok(plan)
    }

    /// `PlanBuilder.buildCreateBindPlan` (`pkg/planner/core/planbuilder.go:1043-1078`).
    // go: PlanBuilder.buildCreateBindPlan L1
    pub fn build_create_bind_plan(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        v: &tidb_parser::ast::CreateBindingStmt,
    ) -> Result<PhysicalPlanRef, Error> {
        use crate::core::common_plans::{SQLBindOpDetail, SQLBindOpType, SQLBindPlan};
        use crate::core::logical_plan_builder::append_visit_info;

        if v.hinted_node.is_none() {
            return self.build_create_bind_plan_from_plan_digest(ctx, v);
        }
        let origin = v.effective_origin().expect("hinted_node is Some");
        let hinted = v.hinted_node.as_deref().expect("hinted_node is Some");
        if matches!(origin, Stmt::Unported(_)) {
            return Err(crate::bindinfo::unported_binding_ast_error(
                v.effective_origin_text(),
                "CREATE BINDING on unported/DML statement",
            ));
        }
        if matches!(hinted, Stmt::Unported(_)) {
            return Err(crate::bindinfo::unported_binding_ast_error(
                &v.hinted_text,
                "CREATE BINDING on unported/DML statement",
            ));
        }
        let (charset, collation) = ctx.vars.get_charset_info();
        let current_db = ctx.vars.current_db.clone();
        check_hinted_sql(&v.hinted_text, &charset, &collation, &current_db)?;

        let restored_sql = origin
            .restore_with_default_db(&current_db)
            .unwrap_or_default();
        let bind_sql = hinted
            .restore_with_default_db(&current_db)
            .unwrap_or_default();
        let db = binding_default_db(origin, &current_db);
        let (normd_orig_sql, sql_digest) = tidb_parser::normalize_digest_for_binding(&restored_sql);

        let plan = SQLBindPlan {
            base: uninitialized_base_plan(),
            schema: tidb_expression::Schema::default(),
            output_names: NameSlice::new(),
            sql_bind_op: SQLBindOpType::OpSQLBindCreate,
            is_global: v.global_scope,
            details: vec![SQLBindOpDetail {
                normd_orig_sql,
                bind_sql,
                db,
                charset,
                collation,
                source: "manual".to_owned(),
                sql_digest: sql_digest.string().to_owned(),
                plan_digest: String::new(),
                new_status: String::new(),
            }],
        };
        append_visit_info(&mut self.visit_info, mysql::SuperPriv.0, "", "", "", None);
        Ok(Arc::new(plan))
    }

    /// `constructSQLBindOPFromPlanDigest` (`pkg/planner/core/planbuilder.go:950-1011`).
    // go: constructSQLBindOPFromPlanDigest L2 (cluster_statements_summary rows prefetched asynchronously in Session before planning)
    fn construct_sql_bind_op_from_plan_digest(
        ctx: &mut PlanCtx<'_>,
        plan_digest: &str,
        handled_sql_digests: &mut HashSet<String>,
    ) -> Result<Option<crate::core::common_plans::SQLBindOpDetail>, Error> {
        let Some(bindable_stmt) = ctx
            .vars
            .state
            .prefetched_history_bindings
            .as_ref()
            .and_then(|m| m.get(plan_digest))
            .and_then(|opt| opt.as_ref())
            .cloned()
        else {
            return Err(Error::plain(format!(
                "can't find any plans for '{plan_digest}'"
            )));
        };

        let parse_opts = tidb_parser::ParseOptions::default().with_charsets(
            "utf8mb4",
            &bindable_stmt.charset,
            &bindable_stmt.collation,
        );
        let parsed_orig = tidb_parser::parse(&bindable_stmt.query, &parse_opts).map_err(|pe| {
            let err = tidb_parser::format_parse_error(&bindable_stmt.query, &pe);
            tidb_base::errors::new_no_stack_error(format!(
                "binding failed: {err}. Plan Digest: {plan_digest}"
            ))
        })?;
        if parsed_orig.stmts.len() != 1 {
            let err = tidb_base::terror::ClassParser.new_std(tidb_base::errno::ErrSyntax);
            return Err(tidb_base::errors::new_no_stack_error(format!(
                "binding failed: {err}. Plan Digest: {plan_digest}"
            )));
        }
        let mut origin_node = parsed_orig.stmts.into_iter().next().expect("1 stmt");
        if matches!(origin_node, Stmt::Unported(_)) {
            return Err(crate::bindinfo::unported_binding_ast_error(
                &bindable_stmt.query,
                "CREATE BINDING FROM HISTORY on unported/DML statement",
            ));
        }
        let (complete, reason) = crate::hint::check_binding_from_history_complete(
            &origin_node,
            &bindable_stmt.plan_hint,
        );
        let raw_bind_sql = tidb_domain::generate_binding_sql(
            &mut origin_node,
            &bindable_stmt.plan_hint,
            true,
            &bindable_stmt.schema,
        );
        let parsed_hint = tidb_parser::parse(&raw_bind_sql, &parse_opts).map_err(|pe| {
            let err = tidb_parser::format_parse_error(&raw_bind_sql, &pe);
            tidb_base::errors::new_no_stack_error(format!(
                "binding failed: {err}. Plan Digest: {plan_digest}"
            ))
        })?;
        if parsed_hint.stmts.len() != 1 {
            let err = tidb_base::terror::ClassParser.new_std(tidb_base::errno::ErrSyntax);
            return Err(tidb_base::errors::new_no_stack_error(format!(
                "binding failed: {err}. Plan Digest: {plan_digest}"
            )));
        }
        let hint_node = parsed_hint.stmts.into_iter().next().expect("1 stmt");
        let restored_sql = origin_node
            .restore_with_default_db(&bindable_stmt.schema)
            .unwrap_or_default();
        let bind_sql = hint_node
            .restore_with_default_db(&bindable_stmt.schema)
            .unwrap_or_default();
        let db = binding_default_db(&origin_node, &bindable_stmt.schema);
        let (normd_orig_sql, sql_digest_with_db) =
            tidb_parser::normalize_digest_for_binding(&restored_sql);
        let sql_digest_str = sql_digest_with_db.string().to_owned();
        if handled_sql_digests.contains(&sql_digest_str) {
            ctx.vars.stmt_ctx().append_warning(tidb_base::errors::new_no_stack_error(format!(
                "{plan_digest} is ignored because it corresponds to the same SQL digest as another Plan Digest"
            )));
            return Ok(None);
        }
        handled_sql_digests.insert(sql_digest_str.clone());
        if !complete {
            ctx.vars
                .stmt_ctx()
                .append_warning(tidb_base::errors::new_no_stack_error(format!(
                    "{reason}. Plan Digest: {plan_digest}"
                )));
        }
        Ok(Some(crate::core::common_plans::SQLBindOpDetail {
            normd_orig_sql,
            bind_sql,
            db,
            charset: bindable_stmt.charset,
            collation: bindable_stmt.collation,
            source: "history".to_owned(),
            sql_digest: sql_digest_str,
            plan_digest: plan_digest.to_owned(),
            new_status: String::new(),
        }))
    }

    /// `PlanBuilder.buildCreateBindPlanFromPlanDigest` (`pkg/planner/core/planbuilder.go:1013-1041`).
    // go: PlanBuilder.buildCreateBindPlanFromPlanDigest L1
    fn build_create_bind_plan_from_plan_digest(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        v: &tidb_parser::ast::CreateBindingStmt,
    ) -> Result<PhysicalPlanRef, Error> {
        use crate::core::common_plans::{SQLBindOpType, SQLBindPlan};
        use crate::core::logical_plan_builder::append_visit_info;

        let plan_digests = collect_str_or_user_var_list(ctx, &v.plan_digests)?;
        if plan_digests.is_empty() {
            return Err(Error::plain("plan digest is empty"));
        }
        let mut handled_sql_digests = HashSet::with_capacity(plan_digests.len());
        let mut op_details = Vec::with_capacity(plan_digests.len());
        for plan_digest in &plan_digests {
            if let Some(op) = Self::construct_sql_bind_op_from_plan_digest(
                ctx,
                plan_digest,
                &mut handled_sql_digests,
            )? {
                op_details.push(op);
            }
        }
        let plan = SQLBindPlan {
            base: uninitialized_base_plan(),
            schema: tidb_expression::Schema::default(),
            output_names: NameSlice::new(),
            sql_bind_op: SQLBindOpType::OpSQLBindCreate,
            is_global: v.global_scope,
            details: op_details,
        };
        append_visit_info(&mut self.visit_info, mysql::SuperPriv.0, "", "", "", None);
        Ok(Arc::new(plan))
    }

    /// `PlanBuilder.buildDropBindPlan` (`pkg/planner/core/planbuilder.go:797-837`).
    // go: PlanBuilder.buildDropBindPlan L1
    pub fn build_drop_bind_plan(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        v: &tidb_parser::ast::DropBindingStmt,
    ) -> Result<PhysicalPlanRef, Error> {
        use crate::core::common_plans::{SQLBindOpDetail, SQLBindOpType, SQLBindPlan};
        use crate::core::logical_plan_builder::append_visit_info;

        let current_db = ctx.vars.current_db.clone();
        let plan = if let Some(origin) = v.origin_node.as_deref() {
            if matches!(origin, Stmt::Unported(_)) {
                return Err(crate::bindinfo::unported_binding_ast_error(
                    &v.origin_text,
                    "DROP BINDING on unported/DML statement",
                ));
            }
            let (normd_orig_sql, sql_digest_with_db) =
                tidb_parser::normalize_stmt_for_binding(origin, &current_db, false).ok_or_else(
                    || Error::plain("failed to normalize statement for DROP BINDING"),
                )?;
            let mut detail = SQLBindOpDetail {
                normd_orig_sql,
                db: binding_default_db(origin, &current_db),
                sql_digest: sql_digest_with_db,
                ..Default::default()
            };
            if let Some(hinted) = v.hinted_node.as_deref() {
                if matches!(hinted, Stmt::Unported(_)) {
                    return Err(crate::bindinfo::unported_binding_ast_error(
                        &v.hinted_text,
                        "DROP BINDING USING on unported/DML statement",
                    ));
                }
                detail.bind_sql = hinted
                    .restore_with_default_db(&current_db)
                    .unwrap_or_default();
            }
            SQLBindPlan {
                base: uninitialized_base_plan(),
                schema: tidb_expression::Schema::default(),
                output_names: NameSlice::new(),
                sql_bind_op: SQLBindOpType::OpSQLBindDrop,
                is_global: v.global_scope,
                details: vec![detail],
            }
        } else {
            let sql_digests = collect_str_or_user_var_list(ctx, &v.sql_digests)?;
            if sql_digests.is_empty() {
                return Err(Error::plain("sql digest is empty"));
            }
            let details = sql_digests
                .into_iter()
                .map(|sql_digest| SQLBindOpDetail {
                    sql_digest,
                    ..Default::default()
                })
                .collect();
            SQLBindPlan {
                base: uninitialized_base_plan(),
                schema: tidb_expression::Schema::default(),
                output_names: NameSlice::new(),
                sql_bind_op: SQLBindOpType::OpSQLBindDropByDigest,
                is_global: v.global_scope,
                details,
            }
        };
        append_visit_info(&mut self.visit_info, mysql::SuperPriv.0, "", "", "", None);
        Ok(Arc::new(plan))
    }

    /// `PlanBuilder.buildSetBindingStatusPlan` (`pkg/planner/core/planbuilder.go:839-873`).
    // go: PlanBuilder.buildSetBindingStatusPlan L1
    pub fn build_set_binding_status_plan(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        v: &tidb_parser::ast::SetBindingStmt,
    ) -> Result<PhysicalPlanRef, Error> {
        use crate::core::common_plans::{SQLBindOpDetail, SQLBindOpType, SQLBindPlan};
        use crate::core::logical_plan_builder::append_visit_info;

        let current_db = ctx.vars.current_db.clone();
        let (sql_bind_op, mut detail) = if let Some(origin) = v.origin_node.as_deref() {
            if matches!(origin, Stmt::Unported(_)) {
                return Err(crate::bindinfo::unported_binding_ast_error(
                    &v.origin_text,
                    "SET BINDING on unported/DML statement",
                ));
            }
            let restored = origin
                .restore_with_default_db(&current_db)
                .unwrap_or_default();
            (
                SQLBindOpType::OpSetBindingStatus,
                SQLBindOpDetail {
                    normd_orig_sql: tidb_parser::normalize_for_binding(&restored, false),
                    db: binding_default_db(origin, &current_db),
                    ..Default::default()
                },
            )
        } else if !v.sql_digest.is_empty() {
            (
                SQLBindOpType::OpSetBindingStatusByDigest,
                SQLBindOpDetail {
                    sql_digest: v.sql_digest.clone(),
                    ..Default::default()
                },
            )
        } else {
            return Err(Error::plain("sql digest is empty"));
        };
        detail.new_status = match v.binding_status_type {
            tidb_parser::ast::BindingStatusType::Enabled => "enabled".to_owned(),
            tidb_parser::ast::BindingStatusType::Disabled => "disabled".to_owned(),
        };
        if let Some(hinted) = v.hinted_node.as_deref() {
            if matches!(hinted, Stmt::Unported(_)) {
                return Err(crate::bindinfo::unported_binding_ast_error(
                    &v.hinted_text,
                    "SET BINDING USING on unported/DML statement",
                ));
            }
            detail.bind_sql = hinted
                .restore_with_default_db(&current_db)
                .unwrap_or_default();
        }
        let plan = SQLBindPlan {
            base: uninitialized_base_plan(),
            schema: tidb_expression::Schema::default(),
            output_names: NameSlice::new(),
            sql_bind_op,
            is_global: true,
            details: vec![detail],
        };
        append_visit_info(&mut self.visit_info, mysql::SuperPriv.0, "", "", "", None);
        Ok(Arc::new(plan))
    }

    /// Logical plan arm of `PlanBuilder.buildAdmin` for `ADMIN SHOW DDL JOBS [num] [WHERE ...]`.
    // glue: PlanBuilder.buildAdmin AdminShowDDLJobs arm returning LogicalShowDDLJobs (+ optional LogicalSelection)
    pub fn build_admin_show_ddl_jobs(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        admin: &'ast tidb_parser::ast::AdminStmt,
    ) -> Result<PlanId, Error> {
        use crate::core::logical_plan_builder::append_visit_info;
        use crate::logicalop::LogicalShowDDLJobs;

        let mut p_node = LogicalShowDDLJobs::init(ctx, admin.job_number);
        let (mut schema, names) = build_show_ddl_jobs_fields();
        for col in &mut schema.columns {
            let mut c = (**col).clone();
            c.unique_id = ctx.vars.alloc_plan_column_id();
            *col = Arc::new(c);
        }
        p_node.sp.set_schema(Some(schema));
        p_node.sp.set_output_names(names);
        let mut ret = ctx.arena.alloc(Box::new(p_node));
        if let Some(ref w) = admin.where_ {
            ret = self.build_selection(ctx, ret, w, None)?;
        }
        append_visit_info(&mut self.visit_info, mysql::SuperPriv.0, "", "", "", None);
        Ok(ret)
    }

    /// Builds a [`ShowNextRowID`](crate::core::common_plans::ShowNextRowID) physical plan for
    /// `SHOW TABLE ... NEXT_ROW_ID` (`pkg/planner/core/planbuilder.go:3740-3744`).
    // glue: PlanBuilder.buildShow ShowTableNextRowId arm returning non-logical ShowNextRowID
    pub fn build_show_next_row_id_plan(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        show: &tidb_parser::ast::ShowStmt,
    ) -> crate::core::common_plans::ShowNextRowID {
        use crate::core::logical_plan_builder::append_visit_info;
        use tidb_base::dbterror::plannererrors::ErrPrivilegeCheckFail;

        let tbl = show
            .table
            .as_deref()
            .expect("SHOW TABLE ... NEXT_ROW_ID must carry a TableName");
        let table_schema = if tbl.schema.l().is_empty() && !show.db_name.is_empty() {
            CIStr::new(&show.db_name)
        } else {
            CIStr::new(&tbl.schema.o)
        };
        let table_name = CIStr::new(&tbl.name.o);
        let (mut schema, output_names) = build_show_next_row_id();
        for col in &mut schema.columns {
            let mut c = (**col).clone();
            c.unique_id = ctx.vars.alloc_plan_column_id();
            *col = Arc::new(c);
        }
        append_visit_info(
            &mut self.visit_info,
            mysql::SelectPriv.0,
            &table_schema.l,
            &table_name.l,
            "",
            Some(ErrPrivilegeCheckFail.clone()),
        );
        crate::core::common_plans::ShowNextRowID {
            base: uninitialized_base_plan(),
            schema,
            output_names,
            table_schema,
            table_name,
        }
    }

    /// Builds a logical `SHOW` plan (`pkg/planner/core/planbuilder.go:3664`).
    // go: PlanBuilder.buildShow L2 (ShowTableNextRowId dispatches via build_show_next_row_id_plan)
    pub fn build_show(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        show: &'ast tidb_parser::ast::ShowStmt,
    ) -> Result<PlanId, Error> {
        use crate::core::logical_plan_builder::{append_dynamic_visit_info, append_visit_info};
        use crate::core::rule::logical_rules::FlagEliminateProjection;
        use crate::core::show_predicate_extractor::new_show_base_extractor;
        use crate::logicalop::{LogicalProjection, LogicalShow, LogicalSort, ShowContents};
        use crate::util::ByItems;
        use tidb_base::dbterror::plannererrors::{
            ErrDBaccessDenied, ErrNoDB, ErrOptOnTemporaryTable, ErrSpecificAccessDenied,
            ErrTableaccessDenied,
        };
        use tidb_parser::ast::ShowStmtType as T;

        let tn_w = show.table.as_ref().and_then(|tn| {
            self.resolve_ctx
                .as_ref()
                .and_then(|rc| rc.lock().get_table_name(tn).cloned())
        });
        let partition_names = show
            .table
            .as_ref()
            .map(|tn| {
                tn.partition_names
                    .iter()
                    .map(|p| CIStr::new(&p.o))
                    .collect()
            })
            .unwrap_or_default();
        let contents = ShowContents {
            tp: show.tp,
            count_warnings_or_errors: show.count_warnings_or_errors,
            db_name: show.db_name.clone(),
            table: tn_w,
            partition: CIStr::new(&show.partition.o),
            partition_names,
            column: show.column.as_ref().map(|c| CIStr::new(&c.name.o)),
            index_name: CIStr::new(&show.index_name.o),
            resource_group_name: show.resource_group_name.clone(),
            flag: 0,
            user: show.user.as_deref().cloned(),
            roles: show.roles.clone(),
            full: show.full,
            if_not_exists: show.if_not_exists,
            global_scope: show.global_scope,
            extended: show.extended,
            has_limit: show.limit.is_some(),
            import_job_id: show.import_job_id,
            distribution_job_id: show.distribution_job_id,
        };
        let mut is_view = false;
        let mut is_sequence = false;
        // It depends on ShowPredicateExtractor now
        let mut build_pattern = true;
        let mut extractor = None;

        match show.tp {
            T::Databases
            | T::Variables
            | T::Tables
            | T::Columns
            | T::TableStatus
            | T::Collation
            | T::Affinity => {
                if matches!(show.tp, T::Tables | T::TableStatus) && contents.db_name.is_empty() {
                    return Err(ErrNoDB.clone());
                }
                let mut ext = new_show_base_extractor(show);
                if ext.extract() {
                    extractor = Some(Arc::new(ext));
                    build_pattern = false;
                }
            }
            T::CreateTable
            | T::CreateSequence
            | T::PlacementForTable
            | T::PlacementForPartition => {
                let tbl = show
                    .table
                    .as_ref()
                    .expect("SHOW CREATE TABLE/SEQUENCE must carry a TableName");
                if let Some(is) = self.is.as_ref() {
                    match is
                        .0
                        .table_by_name(&CIStr::new(&tbl.schema.o), &CIStr::new(&tbl.name.o))
                    {
                        Ok(table_info) => {
                            is_view = table_info.is_view();
                            is_sequence = table_info.is_sequence();
                        }
                        Err(err)
                            if crate::core::plan_cache_utils::is_table_not_resident(&err)
                                .is_some()
                                || tidb_base::incompatible_metadata::is_incompatible_metadata(
                                    &err,
                                ) =>
                        {
                            return Err(err);
                        }
                        Err(_) => {}
                    }
                }
                let user = ctx.vars.user.as_ref();
                if is_view {
                    let err = user.map(|u| {
                        ErrTableaccessDenied.gen_with_stack_by_args(go_args![
                            "SHOW VIEW",
                            u.auth_username.clone(),
                            u.auth_hostname.clone(),
                            tbl.name.l()
                        ])
                    });
                    append_visit_info(
                        &mut self.visit_info,
                        mysql::ShowViewPriv.0,
                        &tbl.schema.l(),
                        &tbl.name.l(),
                        "",
                        err,
                    );
                } else {
                    let err = user.map(|u| {
                        ErrTableaccessDenied.gen_with_stack_by_args(go_args![
                            "SHOW",
                            u.auth_username.clone(),
                            u.auth_hostname.clone(),
                            tbl.name.l()
                        ])
                    });
                    append_visit_info(
                        &mut self.visit_info,
                        mysql::AllPrivMask.0,
                        &tbl.schema.l(),
                        &tbl.name.l(),
                        "",
                        err,
                    );
                }
            }
            T::Config => {
                let priv_err = ErrSpecificAccessDenied.gen_with_stack_by_args(go_args!["CONFIG"]);
                append_visit_info(
                    &mut self.visit_info,
                    mysql::ConfigPriv.0,
                    "",
                    "",
                    "",
                    Some(priv_err),
                );
            }
            T::CreateView => {
                let tbl = show
                    .table
                    .as_ref()
                    .expect("SHOW CREATE VIEW must carry a TableName");
                let user = ctx.vars.user.as_ref();
                let err_sel = user.map(|u| {
                    ErrTableaccessDenied.gen_with_stack_by_args(go_args![
                        "SELECT",
                        u.auth_username.clone(),
                        u.auth_hostname.clone(),
                        tbl.name.l()
                    ])
                });
                append_visit_info(
                    &mut self.visit_info,
                    mysql::SelectPriv.0,
                    &tbl.schema.l(),
                    &tbl.name.l(),
                    "",
                    err_sel,
                );
                let err_view = user.map(|u| {
                    ErrTableaccessDenied.gen_with_stack_by_args(go_args![
                        "SHOW VIEW",
                        u.auth_username.clone(),
                        u.auth_hostname.clone(),
                        tbl.name.l()
                    ])
                });
                append_visit_info(
                    &mut self.visit_info,
                    mysql::ShowViewPriv.0,
                    &tbl.schema.l(),
                    &tbl.name.l(),
                    "",
                    err_view,
                );
            }
            T::Backups => {
                let err = ErrSpecificAccessDenied
                    .gen_with_stack_by_args(go_args!["SUPER or BACKUP_ADMIN"]);
                append_dynamic_visit_info(
                    &mut self.visit_info,
                    vec!["BACKUP_ADMIN".to_owned()],
                    false,
                    Some(err),
                );
            }
            T::Restores => {
                let err = ErrSpecificAccessDenied
                    .gen_with_stack_by_args(go_args!["SUPER or RESTORE_ADMIN"]);
                append_dynamic_visit_info(
                    &mut self.visit_info,
                    vec!["RESTORE_ADMIN".to_owned()],
                    false,
                    Some(err),
                );
            }
            T::Regions => {
                let tbl = show
                    .table
                    .as_ref()
                    .expect("SHOW TABLE REGIONS must carry a TableName");
                if let Some(is) = self.is.as_ref() {
                    let table_info =
                        is.0.table_by_name(&CIStr::new(&tbl.schema.o), &CIStr::new(&tbl.name.o))?;
                    if table_info.temp_table_type != tidb_model::TempTableNone {
                        return Err(ErrOptOnTemporaryTable
                            .gen_with_stack_by_args(go_args!["show table regions"]));
                    }
                }
            }
            T::Distributions => {
                let tbl = show
                    .table
                    .as_ref()
                    .expect("SHOW TABLE DISTRIBUTIONS must carry a TableName");
                if let Some(is) = self.is.as_ref() {
                    let table_info =
                        is.0.table_by_name(&CIStr::new(&tbl.schema.o), &CIStr::new(&tbl.name.o))?;
                    if table_info.temp_table_type != tidb_model::TempTableNone {
                        return Err(ErrOptOnTemporaryTable
                            .gen_with_stack_by_args(go_args!["show table distributions"]));
                    }
                }
            }
            T::StatsExtended
            | T::StatsHealthy
            | T::StatsTopN
            | T::HistogramsInFlight
            | T::ColumnStatsUsage => {
                let err = ctx.vars.user.as_ref().map(|u| {
                    ErrDBaccessDenied.gen_with_stack_by_args(go_args![
                        u.auth_username.clone(),
                        u.auth_hostname.clone(),
                        mysql::SystemDB
                    ])
                });
                append_visit_info(
                    &mut self.visit_info,
                    mysql::SelectPriv.0,
                    mysql::SystemDB,
                    "",
                    "",
                    err,
                );
                if show.tp == T::StatsHealthy {
                    let mut ext = new_show_base_extractor(show);
                    if ext.extract() {
                        extractor = Some(Arc::new(ext));
                        build_pattern = false;
                    }
                }
            }
            T::StatsBuckets | T::StatsHistograms | T::StatsMeta | T::StatsLocked => {
                let tbl = show
                    .table
                    .as_ref()
                    .expect("SHOW STATS_* must carry mysql.STATS_* TableName");
                let err = ctx.vars.user.as_ref().map(|u| {
                    ErrTableaccessDenied.gen_with_stack_by_args(go_args![
                        "SHOW",
                        u.auth_username.clone(),
                        u.auth_hostname.clone(),
                        tbl.name.l()
                    ])
                });
                append_visit_info(
                    &mut self.visit_info,
                    mysql::SelectPriv.0,
                    &tbl.schema.l(),
                    &tbl.name.l(),
                    "",
                    err,
                );
                if show.tp == T::StatsMeta {
                    let mut ext = new_show_base_extractor(show);
                    if ext.extract() {
                        extractor = Some(Arc::new(ext));
                        build_pattern = false;
                    }
                }
            }
            T::ReplicaStatus => {
                return Err(tidb_base::dbterror::ErrNotSupportedYet
                    .gen_with_stack_by_args(go_args!["SHOW {REPLICA | SLAVE} STATUS"]));
            }
            _ => {}
        }

        let (mut schema, names) = build_show_schema(show, is_view, is_sequence);
        for col in &mut schema.columns {
            let mut c = (**col).clone();
            c.unique_id = ctx.vars.alloc_plan_column_id();
            *col = Arc::new(c);
        }
        let col0_name = names
            .first()
            .map(|f| f.col_name.clone())
            .unwrap_or_default();
        let show_cols = schema.columns.clone();

        let mut p_node = LogicalShow::init(ctx, contents, extractor);
        p_node.sp.set_schema(Some(schema));
        p_node.sp.set_output_names(names);
        let p = ctx.arena.alloc(Box::new(p_node));

        let mut np = p;
        // If we have ShowPredicateExtractor, we do not buildSelection with Pattern
        if let Some(ref pat) = show.pattern
            && build_pattern
        {
            np = self.build_show_pattern_selection(ctx, np, col0_name, pat)?;
        }
        if let Some(ref w) = show.where_ {
            np = self.build_selection(ctx, np, w, None)?;
        }
        if let Some(ref l) = show.limit {
            np = self.build_limit(ctx, np, l)?;
        }
        if np != p {
            self.opt_flag |= FlagEliminateProjection;
            let fields_len = show_cols.len();
            let mut exprs = Vec::with_capacity(fields_len);
            let mut proj_cols = Vec::with_capacity(fields_len);
            for col in &show_cols {
                exprs.push(tidb_expression::Expr::Column((**col).clone()).into_ref());
                let mut new_col = (**col).clone();
                new_col.unique_id = ctx.vars.alloc_plan_column_id();
                proj_cols.push(Arc::new(new_col));
            }
            let out_names = ctx.arena.get(np).output_names(&ctx.arena).clone();
            let mut proj = LogicalProjection::init(exprs, ctx, 0);
            proj.sp
                .set_schema(Some(tidb_expression::new_schema(proj_cols)));
            proj.base.set_children(vec![np]);
            proj.sp.set_output_names(out_names);
            np = ctx.arena.alloc(Box::new(proj));
        }
        if matches!(show.tp, T::Variables | T::Status) {
            self.cur_clause = ClauseCode::OrderByClause;
            let order_by_col = (*ctx.arena.get(np).schema(&ctx.arena).columns[0]).clone();
            let by_items = vec![ByItems {
                expr: tidb_expression::Expr::Column(order_by_col).into_ref(),
                desc: false,
            }];
            let mut sort = LogicalSort::init(by_items, ctx, self.get_select_offset());
            sort.base.set_children(vec![np]);
            np = ctx.arena.alloc(Box::new(sort));
        }
        Ok(np)
    }
    /// `buildSelectLock` (`pkg/planner/core/planbuilder.go:1570`): wraps `src` in a
    /// [`crate::logicalop::LogicalLock`] collecting handle columns from `handle_helper` and
    /// attaching `_tidb_tid` columns on partitioned DataSources when needed.
    // go: PlanBuilder.buildSelectLock L1 [M-PLAN]
    pub fn build_select_lock(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        src: PlanId,
        lock: &SelectLockInfo,
    ) -> Result<PlanId, Error> {
        let mut tbl_id2_phys_tbl_id_col = HashMap::new();
        if self.has_partitioned_table {
            set_extra_phys_tbl_id_cols_on_data_source(ctx, src, &mut tbl_id2_phys_tbl_id_col);
        }
        let tbl_id2_handle = self.handle_helper.tail_map().cloned().unwrap_or_default();
        let mut select_lock = crate::logicalop::LogicalLock::init(
            ctx,
            lock.lock_type,
            lock.wait_sec,
            tbl_id2_handle,
            tbl_id2_phys_tbl_id_col,
        );
        select_lock.base.set_children(vec![src]);
        Ok(ctx.arena.alloc(Box::new(select_lock)))
    }
}

/// `setExtraPhysTblIDColsOnDataSource` (`pkg/planner/core/planbuilder.go:1593`).
// go: setExtraPhysTblIDColsOnDataSource L1 [M-PLAN]
fn set_extra_phys_tbl_id_cols_on_data_source(
    ctx: &mut PlanCtx<'_>,
    p: PlanId,
    tbl_id2_phys_tbl_id_col: &mut HashMap<i64, Arc<tidb_expression::Column>>,
) {
    if ctx.arena.get(p).kind() == crate::base::LogicalKind::DataSource {
        let (has_part, tbl_id) = {
            let ds = ctx
                .arena
                .get(p)
                .as_any()
                .downcast_ref::<crate::logicalop::DataSource>()
                .expect("DataSource");
            (
                ds.table_info.get_partition_info().is_some(),
                ds.table_info.id,
            )
        };
        if !has_part {
            return;
        }
        let col_id = ctx.vars.alloc_plan_column_id();
        let ds = ctx
            .arena
            .get_mut(p)
            .as_any_mut()
            .downcast_mut::<crate::logicalop::DataSource>()
            .expect("DataSource");
        let pid_col =
            crate::core::logical_plan_builder::add_extra_phys_tbl_id_column4_ds(ds, col_id);
        tbl_id2_phys_tbl_id_col.insert(tbl_id, pid_col);
        return;
    }
    let children: Vec<PlanId> = ctx.arena.get(p).children().to_vec();
    for child in children {
        set_extra_phys_tbl_id_cols_on_data_source(ctx, child, tbl_id2_phys_tbl_id_col);
    }
}

// glue: stub of tryGetCommonHandleCols, blocked-by:X (D12.14 ADMIN CHECK only: planbuilder.go:1763 -> 1963/1972 -> 2016/2018)
// glue: stub of PlanBuilder.addColumnsWithVirtualExprs, blocked-by:D09.17 (ANALYZE: the virtual columns of the analyzed indexes)
// glue: stub of checkIsAllSpecialGlobalIndex, blocked-by:D09.17 (ANALYZE of global indexes)

/// The planbuilder helpers of ADMIN, ANALYZE, the DML statements and partitioned tables
/// (registered with the access paths): their callers are outside the first slice.
// glue: the error of the planbuilder helper stubs above (tidb_base::blocked)
pub fn planbuilder_helper_boundary(what: &str, block: &str) -> Error {
    blocked(block, what)
}

#[cfg(test)]
mod show_regions_distribution_schema_tests {
    use super::*;

    #[test]
    fn table_regions_and_distribution_schemas_match_go_v858() {
        let (reg_schema, reg_names) = build_table_regions_schema();
        assert_eq!(reg_schema.columns.len(), 13);
        let reg_col_names: Vec<&str> = reg_names.iter().map(|n| n.col_name.o.as_str()).collect();
        assert_eq!(
            reg_col_names,
            vec![
                "REGION_ID",
                "START_KEY",
                "END_KEY",
                "LEADER_ID",
                "LEADER_STORE_ID",
                "PEERS",
                "SCATTERING",
                "WRITTEN_BYTES",
                "READ_BYTES",
                "APPROXIMATE_SIZE(MB)",
                "APPROXIMATE_KEYS",
                "SCHEDULING_CONSTRAINTS",
                "SCHEDULING_STATE",
            ]
        );
        assert_eq!(
            reg_schema.columns[0].ret_type.get_type(),
            mysql::TypeLonglong
        );
        assert_eq!(reg_schema.columns[0].ret_type.get_flen(), 4);
        assert_eq!(
            reg_schema.columns[0].ret_type.get_flag(),
            mysql::UnsignedFlag
        );
        assert_eq!(reg_schema.columns[6].ret_type.get_type(), mysql::TypeTiny);
        assert_eq!(reg_schema.columns[6].ret_type.get_flen(), 1);
        assert_eq!(
            reg_schema.columns[11].ret_type.get_type(),
            mysql::TypeVarchar
        );
        assert_eq!(reg_schema.columns[11].ret_type.get_flen(), 256);
        assert_eq!(reg_schema.columns[11].ret_type.get_flag(), 0);
        assert_eq!(reg_schema.columns[12].ret_type.get_flen(), 16);

        let (dist_schema, dist_names) = build_table_distribution_schema();
        assert_eq!(dist_schema.columns.len(), 14);
        let dist_col_names: Vec<&str> = dist_names.iter().map(|n| n.col_name.o.as_str()).collect();
        assert_eq!(
            dist_col_names,
            vec![
                "PARTITION_NAME",
                "STORE_ID",
                "STORE_TYPE",
                "REGION_LEADER_COUNT",
                "REGION_PEER_COUNT",
                "REGION_WRITE_BYTES",
                "REGION_WRITE_KEYS",
                "REGION_WRITE_QUERY",
                "REGION_LEADER_READ_BYTES",
                "REGION_LEADER_READ_KEYS",
                "REGION_LEADER_READ_QUERY",
                "REGION_PEER_READ_BYTES",
                "REGION_PEER_READ_KEYS",
                "REGION_PEER_READ_QUERY",
            ]
        );
        assert_eq!(
            dist_schema.columns[0].ret_type.get_type(),
            mysql::TypeVarchar
        );
        assert_eq!(dist_schema.columns[0].ret_type.get_flen(), 4);
        assert_eq!(dist_schema.columns[0].ret_type.get_flag(), 0);
        assert_eq!(
            dist_schema.columns[1].ret_type.get_type(),
            mysql::TypeLonglong
        );
        assert_eq!(dist_schema.columns[1].ret_type.get_flen(), 4);
        assert_eq!(
            dist_schema.columns[1].ret_type.get_flag(),
            mysql::UnsignedFlag
        );
        assert_eq!(dist_schema.columns[2].ret_type.get_flen(), 64);
    }
}
