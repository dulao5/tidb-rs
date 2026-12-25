//! go-file: pkg/planner/core/preprocess.go
//!
//! The VS1-10 part of the preprocessor: name resolution and the checks a SELECT (or set
//! operation) goes through. The DDL / DML / binding / repair / sequence checks of the file
//! are the rest of D09.0.
//!
//! Mapping:
//! - Go's `preprocessor` is an `ast.Visitor` and the AST nodes' `Accept` methods drive it.
//!   The Rust AST (tidb-parser, the hand-written SELECT subset) has no visitor yet (D02.2),
//!   so [`Walker`] calls `Enter` / `Leave` in the order of Go's `Accept` methods for the
//!   nodes it has: `Enter` returning skip-children leaves the node at once, a `Leave`
//!   returning not-ok stops the walk (glue, `walk_*`).
//! - `p.sctx` is the session's `&mut SessionVars` (`M-CTX`). `sctx.GetPlanCtx()
//!   .SetReadonlyUserVarMap` has no plan context to go to before the session (VS1-14): the
//!   read-only variables are returned in `PreprocessorReturn::readonly_user_vars`.
//! - `PreprocessorReturn.InfoSchema` is the narrow [`InfoSchemaLookup`] of the plan cache
//!   (a shared value, [`InfoSchemaHandle`]); `TableByName` gives the table's meta (Go's
//!   `table.Table.Meta()`). The lookup is synchronous: the session loads the statement's
//!   tables into the InfoSchema's table cache before planning (D06.3 spec §11.2). A missing
//!   InfoSchema (`sessiontxn.GetTxnManager(...).GetTxnInfoSchema()`, never nil in Go) is an
//!   internal error.
//! - The stale read processor (`staleread.Processor`, D05.4): Go's processor reads PD / TiKV
//!   and the domain while the walk goes on; the session evaluates those values before each
//!   `Preprocess` run ([`stale_read_call_sites`] lists the processor calls the walk will make)
//!   and hands them in with [`with_stale_read_inputs`] (D05.4 stale read spec §2.7). The
//!   provider switch of `updateStateFromStaleReadProcessor` is returned to the caller
//!   ([`PreprocessorReturn::stale_read_provider`]): the preprocessor has no transaction
//!   manager.
//! - The metadata lock (`tryLockMDLAndUpdateSchemaIfNecessary`, per Go v8.5.8; the gaps Go
//!   leaves are recorded in #252, label `go-gap`): Go reads the newest InfoSchema from
//!   `domain.GetDomain(sctx)`; the preprocessor has no session, so the caller hands the
//!   session's domain InfoSchema in with [`with_domain_info_schema`] (glue).
//! - The AST's `WithClause` is shared (`Arc`, as Go shares the `*WithClause`) and has no
//!   `ConsumerCount`: the counts `UpdateCTEConsumerCount` keeps are a side table keyed by the
//!   CTE (L2; the CTE builder, D09.5, reads them).

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, LazyLock};

use tidb_base::blocked::blocked;
use tidb_base::dbterror::ErrDerivedMustHaveAlias;
use tidb_base::dbterror::plannererrors::{
    ErrInternal, ErrNoDB, ErrNonUniqTable, ErrTableaccessDenied, ErrUnknownTable,
    ErrWrongArguments, ErrWrongUsage,
};
use tidb_base::go_args;
use tidb_base::gofmt::Arg;
use tidb_base::mysql::{self, ModeOracle, SQLMode};
use tidb_base::terror::ClassParser;
use tidb_base::{Error, errno};
use tidb_expression::errors::{
    ErrFunctionNotExists, ErrFunctionsNoopImpl, ErrIncorrectParameterCount,
};
use tidb_parser::ast::{
    self, CommonTableExpression, Expr, FuncCastExpr, GroupByClause, Join, ResultSetNode,
    SelectLockType, SelectStmt, SetOprNode, SetOprSelectList, SetOprStmt, Stmt, TableName,
    TableSource, WithClause, funcs as ast_funcs,
};
use tidb_parser::types::{ETDatetime, ETDecimal};
use tidb_sessionctx::variable::session::SessionVars;
use tidb_sessionctx::variable::varsutil::{OffInt, OnInt};
use tidb_sessiontxn::sctx::InfoSchemaRef;
use tidb_sessiontxn::staleread::{
    Processor, StaleReadInputs, StaleReadProcessor, StalenessTSEvaluator, new_stale_read_processor,
};
use tidb_types::errors::{ErrMBiggerThanD, ErrTooBigPrecision, ErrTooBigScale};
use tidb_types::fsp::MaxFsp;

use super::plan_cache_utils::{InfoSchemaLookup, PlanCacheStmtRef, get_prepared_stmt};
use super::resolve::{ContextRef, NodeW, TableNameKey, TableNameW, table_name_key};

/// `parser.ErrSyntax` (`pkg/parser/yy_parser.go`: `terror.ClassParser.NewStd(mysql.ErrSyntax)`).
#[allow(non_upper_case_globals)]
static ErrSyntax: LazyLock<Error> = LazyLock::new(|| ClassParser.new_std(errno::ErrSyntax));

/// PreprocessOpt presents optional parameters to `Preprocess` method.
pub type PreprocessOpt = Box<dyn FnOnce(&mut Preprocessor<'_>)>;

/// InPrepare is a PreprocessOpt that indicates preprocess is executing under prepare statement.
// go: InPrepare L1
pub fn in_prepare(p: &mut Preprocessor<'_>) {
    p.flag |= IN_PREPARE;
}

/// InTxnRetry is a PreprocessOpt that indicates preprocess is executing under transaction retry.
// go: InTxnRetry L1
pub fn in_txn_retry(p: &mut Preprocessor<'_>) {
    p.flag |= IN_TXN_RETRY;
}

/// InitTxnContextProvider is a PreprocessOpt that indicates preprocess should init transaction's context
// go: InitTxnContextProvider L1
pub fn init_txn_context_provider(p: &mut Preprocessor<'_>) {
    p.flag |= INIT_TXN_CONTEXT_PROVIDER;
}

/// WithPreprocessorReturn returns a PreprocessOpt to initialize the PreprocessorReturn.
///
/// Go hands in a pointer the caller reads afterwards; the result is returned by
/// [`preprocess`] instead, so the option sets the initial value.
// go: WithPreprocessorReturn L1
pub fn with_preprocessor_return(ret: PreprocessorReturn) -> PreprocessOpt {
    Box::new(move |p| p.ret = Some(ret))
}

/// The stale read processor's inputs for this `Preprocess` run, evaluated by the session
/// before it (D05.4 stale read spec §2.7; Go's processor evaluates them during the walk).
/// Without them the processor has none: a statement that is not a stale read needs none, and
/// any other stops with an internal error (never a normal read).
// glue: D05.4 stale read spec §2.7 (the prefetched inputs of staleread.NewStaleReadProcessor)
pub fn with_stale_read_inputs(inputs: StaleReadInputs) -> PreprocessOpt {
    Box::new(move |p| p.stale_read_processor = new_stale_read_processor(inputs))
}

/// The session's domain InfoSchema (Go `domain.GetDomain(sctx).InfoSchema()`), read by the
/// metadata lock (see the module doc). When omitted, `try_lock_mdl_inner` falls back to
/// [`with_domain_accessor`] if provided.
// glue: domain.GetDomain(sctx) for the preprocessor (M-CTX)
pub fn with_domain_info_schema(is: Arc<dyn InfoSchemaLookup>) -> PreprocessOpt {
    Box::new(move |p| p.domain_info_schema = Some(is))
}

/// The session's [`DomainAccessor`](tidb_sessionctx::context::DomainAccessor) fallback for
/// metadata-lock table lookup when no pre-snapshotted `domain_info_schema` is passed.
// glue: domain.GetDomain(sctx) fallback for the preprocessor (M-CTX)
pub fn with_domain_accessor(
    domain: Arc<dyn tidb_sessionctx::context::DomainAccessor>,
) -> PreprocessOpt {
    Box::new(move |p| p.domain_accessor = Some(domain))
}

/// The session's privilege manager (`privilege.GetPrivilegeManager(sctx)`), used by
/// `table_by_name` to avoid leaking missing-table existence (`1142` vs `1146`, R31).
// glue: privilege.GetPrivilegeManager(sctx) for the preprocessor (M-CTX)
pub fn with_privilege_manager(pm: tidb_privilege::PrivilegeManagerRef) -> PreprocessOpt {
    Box::new(move |p| p.privilege_manager = Some(pm))
}

/// Active `TRACE` span handle (`None` outside `TRACE`) for recording `planner.Preprocess` (D14.3).
// glue: D14.3 TRACE span propagation into planner.Preprocess
pub fn with_trace_span(span: Option<tidb_execdetails::tracing::util::SpanHandle>) -> PreprocessOpt {
    Box::new(move |p| p.trace_span = span)
}

/// The LIMIT that `TryAddExtraLimit` sets on a copy of the statement when it is empty; `None` for
/// a statement it leaves alone, and for EXPLAIN (Go changes the statement inside it for good).
// glue: the statement kinds Go's TryAddExtraLimit copies, shared with the caller that undoes it
pub(crate) fn extra_limit_slot(node: &mut Stmt) -> Option<&mut Option<Box<ast::Limit>>> {
    match node {
        Stmt::Select(sel) if sel.select_into_opt.is_none() => Some(&mut sel.limit),
        Stmt::SetOpr(set_opr) => Some(&mut set_opr.limit),
        Stmt::Show(show) if show.need_limit_rs_row() => Some(&mut show.limit),
        _ => None,
    }
}

/// TryAddExtraLimit trys to add an extra limit for SELECT or UNION statement when sql_select_limit is set.
///
/// Go returns a shallow copy of the statement with `Limit` set; the statement is changed in
/// place here, and `Optimize` takes the LIMIT out again after planning, because a prepared
/// statement is planned again later. Under EXPLAIN, Go stores the copy in the EXPLAIN, so there
/// the LIMIT stays: a prepared EXPLAIN keeps the limit of its first EXECUTE.
// go: TryAddExtraLimit L2 (changes the statement in place, see above)
pub fn try_add_extra_limit(vars: &SessionVars, node: &mut Stmt) {
    if vars.select_limit == u64::MAX || vars.in_restricted_sql {
        return;
    }
    if let Stmt::Explain(explain) = node {
        try_add_extra_limit(vars, &mut explain.stmt);
        return;
    }
    if let Some(limit) = extra_limit_slot(node)
        && limit.is_none()
    {
        *limit = Some(Box::new(ast::Limit {
            count: Expr::Value(Box::new(ast::ValueExpr::new(
                ast::Datum::Uint(vars.select_limit),
                "",
                "",
            ))),
            offset: None,
        }));
    }
}

/// Preprocess resolves table names of the node, and checks some statements' validation.
/// preprocessReturn used to extract the infoschema for the tableName and the timestamp from the asof clause.
///
/// Returns the `PreprocessorReturn` (Go fills the caller's) and the first error.
// go: Preprocess L1 [M-CTX]
pub fn preprocess(
    vars: &mut SessionVars,
    node: &mut NodeW<'_>,
    preprocess_opt: Vec<PreprocessOpt>,
) -> (PreprocessorReturn, Result<(), Error>) {
    let mut v = Preprocessor {
        vars,
        flag: 0,
        stmt_tp: TYPE_INVALID,
        show_tp: ast::ShowStmtType::None,
        table_alias_in_join: Vec::new(),
        preprocess_with: PreprocessWith::default(),
        lock_select_ctx_stack: Vec::new(),
        stale_read_processor: new_stale_read_processor(StaleReadInputs::default()),
        vars_mutable: HashSet::new(),
        vars_readonly: HashSet::new(),
        ret: None,
        err: None,
        resolve_ctx: node.get_resolve_context(),
        domain_info_schema: None,
        domain_accessor: None,
        privilege_manager: None,
        trace_span: None,
    };
    for opt_fn in preprocess_opt {
        opt_fn(&mut v);
    }
    let _trace_region =
        tidb_execdetails::tracing::util::start_region(v.trace_span.as_ref(), "planner.Preprocess");
    // PreprocessorReturn must be non-nil before preprocessing
    if v.ret.is_none() {
        v.ret = Some(PreprocessorReturn::default());
    }
    Walker(&mut v).stmt(node.node);
    // InfoSchema must be non-nil after preprocessing
    if let Err(e) = v.ensure_info_schema().map(drop)
        && v.err.is_none()
    {
        v.err = Some(e);
    }
    let mut ret = v.ret.take().expect("set above");
    ret.readonly_user_vars = v.vars_readonly.clone();
    if !v.preprocess_with.consumer_count.is_empty() {
        v.resolve_ctx
            .lock()
            .set_cte_consumer_counts(std::mem::take(&mut v.preprocess_with.consumer_count));
    }
    if !v.vars_readonly.is_empty() {
        v.vars
            .stmt_ctx()
            .plan_cache_tracker
            .set_skip_plan_cache("read-only variables are used");
    }
    (ret, v.err.map_or(Ok(()), Err))
}

type PreprocessorFlag = u64;

/// inPrepare is set when visiting in prepare statement.
const IN_PREPARE: PreprocessorFlag = 1;
/// inTxnRetry is set when visiting in transaction retry.
const IN_TXN_RETRY: PreprocessorFlag = 1 << 1;
/// inCreateOrDropTable is set when visiting create/drop table/view/sequence,
/// rename table, alter table add foreign key, and BR restore.
const IN_CREATE_OR_DROP_TABLE: PreprocessorFlag = 1 << 2;
/// parentIsJoin is set when visiting node's parent is join.
const PARENT_IS_JOIN: PreprocessorFlag = 1 << 3;
/// inRepairTable is set when visiting a repair table statement.
const IN_REPAIR_TABLE: PreprocessorFlag = 1 << 4;
/// inSequenceFunction is set when visiting a sequence function.
/// This flag indicates the tableName in these function should be checked as sequence object.
const IN_SEQUENCE_FUNCTION: PreprocessorFlag = 1 << 5;
/// initTxnContextProvider is set when we should init txn context in preprocess
const INIT_TXN_CONTEXT_PROVIDER: PreprocessorFlag = 1 << 6;
/// inImportInto is set when visiting an import into statement.
const IN_IMPORT_INTO: PreprocessorFlag = 1 << 7;
/// inAnalyze is set when visiting an analyze statement.
const IN_ANALYZE: PreprocessorFlag = 1 << 8;

/// An InfoSchema handed around by value (Go's `infoschema.InfoSchema` interface value).
#[derive(Clone)]
pub struct InfoSchemaHandle(pub Arc<dyn InfoSchemaLookup>);

impl std::fmt::Debug for InfoSchemaHandle {
    // glue: Debug of the interface value
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "InfoSchema(v{})", self.0.schema_meta_version())
    }
}

/// The provider switch `updateStateFromStaleReadProcessor` makes for an autocommit stale read
/// (`txnManager.EnterNewTxn` with `EnterNewTxnWithReplaceProvider` and a
/// `StalenessTxnContextProvider(ts, is)`, then `OnStmtStart`). The preprocessor changes the
/// transaction context as the provider's `OnInitialize` does; the caller installs the
/// provider (D05.4 stale read spec §2.7 item 3).
#[derive(Clone)]
pub struct StaleReadProviderRequest {
    /// `p.LastSnapshotTS`.
    pub ts: u64,
    /// `p.InfoSchema` (the InfoSchema at `ts`).
    pub is: InfoSchemaRef,
}

impl std::fmt::Debug for StaleReadProviderRequest {
    // glue: Debug of the request
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "StaleReadProviderRequest(ts {}, InfoSchema v{})",
            self.ts,
            self.is.schema_meta_version()
        )
    }
}

/// PreprocessorReturn is used to retain information obtained in the preprocessor.
///
/// `readonly_user_vars` is what Go hands to `SetReadonlyUserVarMap`; `stale_read_provider`
/// is the provider switch the caller makes (see the module doc).
#[derive(Clone, Debug, Default)]
pub struct PreprocessorReturn {
    /// initedLastSnapshotTS.
    pub inited_last_snapshot_ts: bool,
    /// IsStaleness.
    pub is_staleness: bool,
    /// LastSnapshotTS is the last evaluated snapshotTS if any
    /// otherwise it defaults to zero
    pub last_snapshot_ts: u64,
    /// SnapshotTSEvaluator.
    pub snapshot_ts_evaluator: Option<StalenessTSEvaluator>,
    /// InfoSchema.
    pub info_schema: Option<InfoSchemaHandle>,
    /// The read-only user variables (Go: `sctx.GetPlanCtx().SetReadonlyUserVarMap`).
    pub readonly_user_vars: HashSet<String>,
    /// The provider switch for the caller to make (see [`StaleReadProviderRequest`]).
    pub stale_read_provider: Option<StaleReadProviderRequest>,
    /// The table name nodes the stale read processor's `OnSelectTable` saw, in order (their
    /// addresses): what [`stale_read_call_sites`] must list.
    #[cfg(test)]
    pub select_table_sites: Vec<usize>,
}

/// preprocessWith is used to record info from WITH statements like CTE name.
#[derive(Debug, Default)]
pub struct PreprocessWith {
    cte_can_used: Vec<String>,
    cte_before_offset: Vec<usize>,
    /// A stack is implemented using a two-dimensional array.
    /// Each layer stores `(cte.name.l(), cte_ptr)` of the current query block without
    /// cloning the `Arc<WithClause>` (so `Arc::get_mut` remains unique during AST walk).
    /// ** Only the cteStack of SelectStmt and SetOprStmt will be set. **
    cte_stack: Vec<Vec<(String, usize)>>,
    /// `CommonTableExpression.ConsumerCount`, by CTE (see the module doc).
    pub consumer_count: HashMap<usize, isize>,
}

impl PreprocessWith {
    // glue: push current query block's CTE entries without bumping Arc<WithClause> refcount
    fn push_with(&mut self, with: &WithClause) {
        let entries = with
            .ctes
            .iter()
            .map(|cte| (cte.name.l(), cte as *const CommonTableExpression as usize))
            .collect();
        self.cte_stack.push(entries);
    }

    // go: preprocessWith.UpdateCTEConsumerCount L2 (ConsumerCount is a side table, module doc)
    pub fn update_cte_consumer_count(&mut self, table_name: &str) {
        // must search from the back to the front (from the inner layer to the outer layer)
        for ctes in self.cte_stack.iter().rev() {
            for (name, ptr) in ctes {
                if name == table_name {
                    *self.consumer_count.entry(*ptr).or_insert(0) += 1;
                    return;
                }
            }
        }
    }
}

/// Records the FROM table and its alias (if any) for lock-clause name resolution.
#[derive(Clone, Debug)]
struct LockRef {
    table_key: TableNameKey,
    table_name_l: String,
    alias: ast::CIStr,
}

#[derive(Default)]
struct LockSelectCtx {
    /// `TableName` keys syntactically belonging to this SELECT's locking clause.
    /// They skip `handle_table_name` because they are resolved later against the FROM clause.
    lock_clause_tables: HashSet<TableNameKey>,
    alias_map: HashMap<String, LockRef>,
    qualified_map: HashMap<String, LockRef>,
    /// Preserves the left-to-right FROM order for unqualified OF fallback.
    ordered_refs: Vec<LockRef>,
}

// go: newLockSelectCtx L1
fn new_lock_select_ctx(lock_tables: &[TableName]) -> LockSelectCtx {
    let mut lock_clause_tables = HashSet::with_capacity(lock_tables.len());
    for tn in lock_tables {
        lock_clause_tables.insert(table_name_key(tn));
    }
    LockSelectCtx {
        lock_clause_tables,
        alias_map: HashMap::new(),
        qualified_map: HashMap::new(),
        ordered_refs: Vec::new(),
    }
}

impl LockSelectCtx {
    // go: lockSelectCtx.collect L1
    fn collect(&mut self, table_name: &TableName, as_name: &ast::CIStr) {
        let as_l = as_name.l();
        let name_l = table_name.name.l();
        let schema_l = table_name.schema.l();
        let r = LockRef {
            table_key: table_name_key(table_name),
            table_name_l: name_l.clone(),
            alias: as_name.clone(),
        };
        if !as_l.is_empty() {
            self.alias_map.insert(as_l.clone(), r.clone());
        }
        if !schema_l.is_empty() {
            let qualified_key = format!("{schema_l}.{name_l}");
            // Prefer an exact unaliased `schema.table` entry. If only aliased references exist in
            // FROM, keep one as the backward-compatibility fallback for `OF schema.table`.
            if as_l.is_empty() || !self.qualified_map.contains_key(&qualified_key) {
                self.qualified_map.insert(qualified_key, r.clone());
            }
            if !as_l.is_empty() {
                // Keep backward compatibility for `OF schema.table` while also supporting
                // `OF schema.alias`.
                self.qualified_map
                    .insert(format!("{schema_l}.{as_l}"), r.clone());
            }
        }
        self.ordered_refs.push(r);
    }
}

/// preprocessor is an ast.Visitor that preprocess
/// ast Nodes parsed from parser.
pub struct Preprocessor<'a> {
    vars: &'a mut SessionVars,
    flag: PreprocessorFlag,
    stmt_tp: u8,
    show_tp: ast::ShowStmtType,

    /// tableAliasInJoin is a stack that keeps the table alias names for joins.
    /// len(tableAliasInJoin) may bigger than 1 because the left/right child of join may be subquery that contains `JOIN`
    table_alias_in_join: Vec<HashSet<String>>,
    preprocess_with: PreprocessWith,
    /// Tracks lock-clause resolution state for each SELECT (`Enter` pushes, `Leave` binds & pops).
    lock_select_ctx_stack: Vec<LockSelectCtx>,
    stale_read_processor: StaleReadProcessor,

    vars_mutable: HashSet<String>,
    vars_readonly: HashSet<String>,

    // values that may be returned
    ret: Option<PreprocessorReturn>,
    err: Option<Error>,

    resolve_ctx: ContextRef,
    /// The session's domain InfoSchema ([`with_domain_info_schema`]).
    domain_info_schema: Option<Arc<dyn InfoSchemaLookup>>,
    /// The session's domain accessor fallback ([`with_domain_accessor`]).
    domain_accessor: Option<Arc<dyn tidb_sessionctx::context::DomainAccessor>>,
    /// The session's privilege manager ([`with_privilege_manager`]).
    privilege_manager: Option<tidb_privilege::PrivilegeManagerRef>,
    /// Active `TRACE` span handle ([`with_trace_span`], D14.3).
    trace_span: Option<tidb_execdetails::tracing::util::SpanHandle>,
}

/// A node the walker hands to `Enter` / `Leave` (Go: `ast.Node`).
enum PNode<'n> {
    Select(&'n mut SelectStmt),
    SetOpr(&'n SetOprStmt),
    SetOprList(&'n SetOprSelectList),
    Join(&'n Join),
    TableSource(&'n TableSource),
    TableName(&'n mut TableName),
    FuncCast(&'n FuncCastExpr),
    FuncCall(&'n ast::FuncCallExpr),
    ParamMarker,
    GroupBy(&'n GroupByClause),
    Cte(&'n CommonTableExpression),
    Subquery,
    Variable(&'n ast::VariableExpr),
    Execute(&'n ast::ExecuteStmt),
    Explain(&'n ast::ExplainStmt),
    Show(&'n mut ast::ShowStmt),
    CreateIndex(&'n ast::CreateIndexStmt),
    CreateBinding(&'n mut ast::CreateBindingStmt),
    DropBinding(&'n mut ast::DropBindingStmt),
    Begin(&'n ast::BeginStmt),
    Other,
}

impl Preprocessor<'_> {
    // go: preprocessor.Enter L1
    fn enter(&mut self, input: PNode<'_>) -> bool {
        match input {
            PNode::CreateIndex(node) => {
                self.stmt_tp = TYPE_CREATE;
                self.check_create_index_grammar(node);
            }
            PNode::CreateBinding(node) => {
                self.stmt_tp = TYPE_CREATE;
                if node.hinted_node.is_some() {
                    erase_last_semicolon(&mut node.origin_text);
                    erase_last_semicolon(&mut node.hinted_text);
                    let default_db = self.vars.current_db.clone();
                    let origin_text = node.effective_origin_text().to_owned();
                    let hinted_text = node.hinted_text.clone();
                    if let (Some(orig), Some(hinted)) =
                        (node.effective_origin(), node.hinted_node.as_deref())
                    {
                        self.check_bind_grammar(
                            orig,
                            &origin_text,
                            hinted,
                            &hinted_text,
                            &default_db,
                        );
                    }
                }
                return true;
            }
            PNode::DropBinding(node) => {
                self.stmt_tp = TYPE_DROP;
                if node.origin_node.is_some() {
                    erase_last_semicolon(&mut node.origin_text);
                    if let Some(orig) = node.origin_node.as_deref()
                        && matches!(orig, Stmt::Unported(_))
                    {
                        self.err = Some(crate::bindinfo::unported_binding_ast_error(
                            &node.origin_text,
                            "DROP BINDING on unported/DML statement",
                        ));
                    } else if node.hinted_node.is_some() {
                        erase_last_semicolon(&mut node.hinted_text);
                        let default_db = self.vars.current_db.clone();
                        let origin_text = node.origin_text.clone();
                        let hinted_text = node.hinted_text.clone();
                        if let (Some(orig), Some(hinted)) =
                            (node.origin_node.as_deref(), node.hinted_node.as_deref())
                        {
                            self.check_bind_grammar(
                                orig,
                                &origin_text,
                                hinted,
                                &hinted_text,
                                &default_db,
                            );
                        }
                    }
                }
                return true;
            }
            PNode::Select(node) => {
                self.stmt_tp = TYPE_SELECT;
                if let Some(with) = &node.with {
                    self.preprocess_with.push_with(with);
                }
                self.check_select_noop_funcs(node);
                // SelectStmt.Accept visits FROM before LockInfo, so one per-SELECT context can
                // collect FROM table refs during traversal and later bind LockInfo targets without
                // re-walking the FROM tree.
                self.push_lock_select_ctx(node);
            }
            PNode::SetOpr(node) => {
                if let Some(with) = &node.with {
                    self.preprocess_with.push_with(with);
                }
            }
            PNode::SetOprList(node) => {
                if let Some(with) = &node.with {
                    self.preprocess_with.push_with(with);
                }
                self.check_set_opr_select_list(node);
            }
            PNode::Execute(node) => {
                self.stmt_tp = TYPE_EXECUTE;
                self.resolve_execute_stmt(node);
            }
            PNode::Show(node) => {
                self.flag &= !PARENT_IS_JOIN;
                self.stmt_tp = TYPE_SHOW;
                self.show_tp = node.tp;
                self.resolve_show_stmt(node);
            }
            PNode::Join(node) => self.check_non_uniq_table_alias(node),
            PNode::FuncCast(node) => self.check_func_cast_expr(node),
            PNode::FuncCall(node) => {
                let l = node.fn_name.l();
                if l == ast_funcs::NextVal || l == ast_funcs::LastVal || l == ast_funcs::SetVal {
                    self.flag |= IN_SEQUENCE_FUNCTION;
                }
                // not support procedure right now.
                if !node.schema.l().is_empty() {
                    self.err = Some(ErrFunctionNotExists.gen_with_stack_by_args(vec![
                        Arg::from("FUNCTION"),
                        Arg::go_string(format!("{}.{}", node.schema.l(), l).into_bytes()),
                    ]));
                }
            }
            PNode::TableSource(node) => {
                let is_mode_oracle = SQLMode(self.vars.sql_mode) & ModeOracle != SQLMode(0);
                if matches!(node.source, ResultSetNode::Select(_))
                    && !is_mode_oracle
                    && node.as_name.l().is_empty()
                {
                    self.err = Some(ErrDerivedMustHaveAlias.gen_with_stack_by_args(vec![]));
                }
                if let ResultSetNode::TableName(v) = &node.source
                    && let Some(ts) = &v.table_sample
                {
                    match ts.sample_method {
                        ast::SampleMethodType::TiDBRegion => {}
                        _ => {
                            self.err = Some(
                                tidb_expression::errors::ErrInvalidTableSample
                                    .gen_with_stack_by_args(go_args![
                                        "Only supports REGIONS sampling method"
                                    ]),
                            );
                        }
                    }
                }
            }
            PNode::GroupBy(node) => self.check_group_by(node),
            PNode::Cte(node) => {
                let with = &mut self.preprocess_with;
                let before_offset = with.cte_can_used.len();
                with.cte_before_offset.push(before_offset);
                if node.is_recursive {
                    with.cte_can_used.push(node.name.l());
                }
            }
            PNode::Subquery => {
                let with = &mut self.preprocess_with;
                let before_offset = with.cte_can_used.len();
                with.cte_before_offset.push(before_offset);
            }
            PNode::Begin(node) => {
                // If the begin statement was like:
                //   start transaction read only as of timestamp ...
                // or:
                //   set transaction read only as of timestamp ...; begin
                // set StmtCtx.IsStaleness = true to avoid taking TSO in PrepareTSFuture.
                if node.as_of.is_some()
                    || self
                        .vars
                        .state
                        .txn_read_ts
                        .as_ref()
                        .is_some_and(|t| t.peak_txn_read_ts() > 0)
                {
                    self.vars.stmt_ctx_mut().is_staleness = true;
                    if let Some(ret) = self.ret.as_mut() {
                        ret.is_staleness = true;
                    }
                }
            }
            PNode::Variable(node) => {
                // Use lowercase for consistency with how user variables are stored (session.go) and
                // looked up in convertReadonlyVarToConst (builtin_other.go), which uses the lowercased
                // name from the GetVar expression.
                let name_lower = tidb_base::gostd::to_lower(&node.name);
                if node.value.is_some() {
                    self.vars_readonly.remove(&name_lower);
                    self.vars_mutable.insert(name_lower);
                } else if self.stmt_tp == TYPE_SELECT {
                    // Only check the variable in select statement.
                    if !self.vars_mutable.contains(&name_lower) {
                        self.vars_readonly.insert(name_lower);
                    }
                }
            }
            PNode::TableName(_) | PNode::ParamMarker | PNode::Explain(_) | PNode::Other => {
                self.flag &= !PARENT_IS_JOIN;
            }
        }
        self.err.is_some()
    }

    // go: preprocessor.Leave L1
    fn leave(&mut self, input: PNode<'_>) -> bool {
        match input {
            PNode::ParamMarker => {
                if self.flag & IN_PREPARE == 0 {
                    self.err =
                        Some(ErrSyntax.gen_with_stack("syntax error, unexpected '?'", vec![]));
                    return false;
                }
            }
            PNode::TableName(x) => {
                // Skip resolving TableName nodes that come from locking clauses; they are bound
                // later against FROM aliases.
                let key = table_name_key(x);
                if self
                    .get_lock_select_ctx_stack_top()
                    .is_some_and(|ctx| ctx.lock_clause_tables.contains(&key))
                {
                    return self.err.is_none();
                }
                self.handle_table_name(x);
            }
            PNode::TableSource(x) => {
                if let Some(lock_ctx) = self.get_lock_select_ctx_stack_top()
                    && let ResultSetNode::TableName(v) = &x.source
                {
                    lock_ctx.collect(v, &x.as_name);
                }
            }
            PNode::Join(_) => {
                self.table_alias_in_join.pop();
            }
            PNode::FuncCall(x) => {
                let l = x.fn_name.l();
                // The arguments for builtin NAME_CONST should be constants
                // See https://dev.mysql.com/doc/refman/5.7/en/miscellaneous-functions.html#function_name-const for details
                if l == ast_funcs::NameConst {
                    if x.args.len() != 2 {
                        self.err = Some(
                            ErrIncorrectParameterCount
                                .gen_with_stack_by_args(vec![Arg::go_string(l.into_bytes())]),
                        );
                    } else {
                        let is_value_expr1 = matches!(x.args[0], Expr::Value(_));
                        let is_value_expr2 = matches!(x.args[1], Expr::Value(_) | Expr::Unary(_));
                        if !is_value_expr1 || !is_value_expr2 {
                            self.err = Some(
                                ErrWrongArguments
                                    .gen_with_stack_by_args(vec![Arg::from("NAME_CONST")]),
                            );
                        }
                    }
                    return self.err.is_none();
                }
                // no need sleep when retry transaction and avoid unexpect sleep caused by retry:
                // Go rewrites the argument of SLEEP to 0 under inTxnRetry; the walker only
                // reads the AST (the rewrite comes with the session's retry, D05.3).
                if l == ast_funcs::NextVal || l == ast_funcs::LastVal || l == ast_funcs::SetVal {
                    self.flag &= !IN_SEQUENCE_FUNCTION;
                }
            }
            PNode::Cte(_) | PNode::Subquery => {
                let with = &mut self.preprocess_with;
                let len_with_cte_before_offset = with.cte_before_offset.len();
                if len_with_cte_before_offset < 1 {
                    self.err = Some(ErrInternal.gen_with_stack(
                        "len(cteBeforeOffset) is less than one.Maybe it was deleted in somewhere.Should match in Enter and Leave",
                        vec![],
                    ));
                    return self.err.is_none();
                }
                let before_offset = with.cte_before_offset[len_with_cte_before_offset - 1];
                with.cte_before_offset
                    .truncate(len_with_cte_before_offset - 1);
                with.cte_can_used.truncate(before_offset);
                if let PNode::Cte(cte_node) = input {
                    with.cte_can_used.push(cte_node.name.l());
                }
            }
            PNode::Select(x) => {
                if x.with.is_some() {
                    self.preprocess_with.cte_stack.pop();
                }
                if let Some(lock_ctx) = self.pop_lock_select_ctx() {
                    self.check_lock_clause_tables(x, Some(&lock_ctx));
                }
            }
            PNode::SetOpr(x) if x.with.is_some() => {
                self.preprocess_with.cte_stack.pop();
            }
            PNode::SetOprList(x) if x.with.is_some() => {
                self.preprocess_with.cte_stack.pop();
            }
            PNode::Explain(x) if !matches!(x.stmt, Stmt::Show(_)) => {
                let fmt_lower = x.format.to_lowercase();
                let valid = tidb_types::explain_format::ExplainFormats
                    .iter()
                    .any(|&f| fmt_lower == f);
                if !valid {
                    self.err = Some(
                        tidb_base::dbterror::plannererrors::ErrUnknownExplainFormat
                            .gen_with_stack_by_args(vec![Arg::go_string(
                                x.format.as_bytes().to_vec(),
                            )]),
                    );
                }
            }
            _ => {}
        }
        self.err.is_none()
    }

    // go: preprocessor.resolveShowStmt L2 (User/CurrentUser waits for ShowStmt.User in D02.2)
    fn resolve_show_stmt(&mut self, node: &mut ast::ShowStmt) {
        let _ = self.show_tp;
        if node.db_name.is_empty() {
            if let Some(table) = &node.table
                && !table.schema.l().is_empty()
            {
                node.db_name = table.schema.o.clone();
            } else {
                node.db_name = self.vars.current_db.clone();
            }
        } else if let Some(table) = &mut node.table
            && table.schema.l().is_empty()
        {
            table.schema = ast::CIStr::new(&node.db_name);
        }
        if let Some(user) = &mut node.user
            && user.current_user
            && let Some(current_user) = &self.vars.user
        {
            user.username = current_user.username.clone();
            user.hostname = current_user.hostname.clone();
            user.auth_username = current_user.auth_username.clone();
            user.auth_hostname = current_user.auth_hostname.clone();
        }
    }

    // go: preprocessor.checkSetOprSelectList L1
    fn check_set_opr_select_list(&mut self, stmt: &SetOprSelectList) {
        let n = stmt.selects.len();
        for sel in &stmt.selects[..n.saturating_sub(1)] {
            match sel {
                SetOprNode::Select(s) => {
                    if s.select_into_opt.is_some() {
                        self.err =
                            Some(ErrWrongUsage.gen_with_stack_by_args(vec![
                                Arg::from("UNION"),
                                Arg::from("INTO"),
                            ]));
                        return;
                    }
                    if s.is_in_braces {
                        continue;
                    }
                    if s.limit.is_some() {
                        self.err =
                            Some(ErrWrongUsage.gen_with_stack_by_args(vec![
                                Arg::from("UNION"),
                                Arg::from("LIMIT"),
                            ]));
                        return;
                    }
                    if s.order_by.is_some() {
                        self.err = Some(ErrWrongUsage.gen_with_stack_by_args(vec![
                            Arg::from("UNION"),
                            Arg::from("ORDER BY"),
                        ]));
                        return;
                    }
                }
                SetOprNode::List(s) => self.check_set_opr_select_list(s),
                SetOprNode::Unported(_) => {}
            }
        }
    }

    // go: preprocessor.checkNonUniqTableAlias L1
    fn check_non_uniq_table_alias(&mut self, stmt: &Join) {
        if self.flag & PARENT_IS_JOIN == 0 {
            self.table_alias_in_join.push(HashSet::new());
        }
        let is_oracle_mode = SQLMode(self.vars.sql_mode) & ModeOracle != SQLMode(0);
        let table_aliases = self.table_alias_in_join.last_mut().expect("pushed");
        if !is_oracle_mode {
            if let Err(err) = is_table_alias_duplicate(stmt.left.as_ref(), table_aliases) {
                self.err = Some(err);
                return;
            }
            if let Err(err) = is_table_alias_duplicate(stmt.right.as_ref(), table_aliases) {
                self.err = Some(err);
                return;
            }
        }
        self.flag |= PARENT_IS_JOIN;
    }

    // go: preprocessor.checkSelectNoopFuncs L1
    fn check_select_noop_funcs(&mut self, stmt: &SelectStmt) {
        let noop_funcs_mode = self.vars.noop_funcs_mode;
        let for_share = stmt.lock_info.as_ref().is_some_and(|l| {
            l.lock_type == SelectLockType::ForShare || l.lock_type == SelectLockType::ForShareNoWait
        });
        if noop_funcs_mode == OnInt {
            // Set `ForShareLockEnabledByNoop` properly before returning.
            // When `tidb_enable_shared_lock_promotion` is enabled, the `for share` statements would be
            // executed as `for update` statements despite setting of noop functions.
            if for_share && !self.vars.shared_lock_promotion {
                self.vars.stmt_ctx_mut().for_share_lock_enabled_by_noop = true;
            }
            return;
        }
        if stmt.select_stmt_opts.calc_found_rows {
            let err =
                ErrFunctionsNoopImpl.gen_with_stack_by_args(vec![Arg::from("SQL_CALC_FOUND_ROWS")]);
            if noop_funcs_mode == OffInt {
                self.err = Some(err);
                return;
            }
            // NoopFuncsMode is Warn, append an error
            self.vars.stmt_ctx().append_warning(err);
        }

        // When `tidb_enable_shared_lock_promotion` is enabled, the `for share` statements would be
        // executed as `for update` statements.
        if for_share && !self.vars.shared_lock_promotion {
            let err =
                ErrFunctionsNoopImpl.gen_with_stack_by_args(vec![Arg::from("LOCK IN SHARE MODE")]);
            if noop_funcs_mode == OffInt {
                self.err = Some(err);
                return;
            }
            // NoopFuncsMode is Warn, append an error
            self.vars.stmt_ctx().append_warning(err);
            self.vars.stmt_ctx_mut().for_share_lock_enabled_by_noop = true;
        }
    }

    // go: preprocessor.checkGroupBy L1
    fn check_group_by(&mut self, stmt: &GroupByClause) {
        let noop_funcs_mode = self.vars.noop_funcs_mode;
        for item in &stmt.items {
            if !item.null_order && noop_funcs_mode != OnInt {
                let err = ErrFunctionsNoopImpl
                    .gen_with_stack_by_args(vec![Arg::from("GROUP BY expr ASC|DESC")]);
                if noop_funcs_mode == OffInt {
                    self.err = Some(err);
                    return;
                }
                // NoopFuncsMode is Warn, append an error
                self.vars.stmt_ctx().append_warning(err);
            }
        }
    }

    // go: preprocessor.stmtType L1
    fn stmt_type(&self) -> &'static str {
        match self.stmt_tp {
            TYPE_DELETE => "DELETE",
            TYPE_UPDATE => "UPDATE",
            TYPE_INSERT => "INSERT",
            TYPE_DROP => "DROP",
            TYPE_CREATE => "CREATE",
            TYPE_ALTER => "ALTER",
            TYPE_RENAME => "DROP, ALTER",
            TYPE_REPAIR => "SELECT, INSERT",
            TYPE_SHOW => "SHOW",
            TYPE_IMPORT_INTO => "IMPORT INTO",
            _ => "SELECT", // matches Select and uncaught cases.
        }
    }

    // go: preprocessor.checkCreateIndexGrammar L1
    fn check_create_index_grammar(&mut self, stmt: &ast::CreateIndexStmt) {
        let t_name = &stmt.table.name.o;
        if t_name.is_empty() || t_name.ends_with(' ') {
            self.err = Some(
                tidb_base::dbterror::ErrWrongTableName
                    .gen_with_stack_by_args(tidb_base::go_args![t_name.clone()]),
            );
            return;
        }
        if stmt.index_name.is_empty() {
            self.err = Some(
                tidb_base::dbterror::ErrWrongNameForIndex
                    .gen_with_stack_by_args(tidb_base::go_args![stmt.index_name.clone()]),
            );
            return;
        }
        if let Err(err) = check_index_info(&stmt.index_name, &stmt.index_part_specifications) {
            self.err = Some(err);
        }
    }

    /// Validates grammar, table temporary-ness, and hint-stripped normalized SQL equality for
    /// `CREATE BINDING` / `DROP BINDING ... USING ...` (`pkg/planner/core/preprocess.go:558-611`).
    // go: preprocessor.checkBindGrammar L2 (DML ASTs fail closed via unported_binding_ast_error -> blocked-by:D09.15)
    fn check_bind_grammar(
        &mut self,
        origin_node: &Stmt,
        origin_text: &str,
        hinted_node: &Stmt,
        hinted_text: &str,
        default_db: &str,
    ) {
        let orig_tp = bindable_stmt_type(origin_node);
        let hinted_tp = bindable_stmt_type(hinted_node);
        if orig_tp == TYPE_INVALID || hinted_tp == TYPE_INVALID {
            self.err = Some(Error::plain(
                "create binding doesn't support this type of query",
            ));
            return;
        }
        if orig_tp != hinted_tp {
            self.err = Some(Error::plain(
                "hinted sql and original sql have different query types",
            ));
            return;
        }
        if matches!(origin_node, Stmt::Unported(_)) {
            self.err = Some(crate::bindinfo::unported_binding_ast_error(
                origin_text,
                "CREATE/DROP BINDING on unported/DML statement",
            ));
            return;
        }
        if matches!(hinted_node, Stmt::Unported(_)) {
            self.err = Some(crate::bindinfo::unported_binding_ast_error(
                hinted_text,
                "CREATE/DROP BINDING on unported/DML statement",
            ));
            return;
        }

        // Check the bind operation is not on any temporary table (ignore ErrTableNotExists so
        // `DROP TABLE t; DROP BINDING FOR ... t` succeeds, matching Go preprocess.go:580-595).
        for (schema, name) in tidb_parser::collect_table_names(origin_node) {
            let tn = TableName {
                schema: tidb_parser::ast::CIStr::new(&schema),
                name: tidb_parser::ast::CIStr::new(&name),
                ..Default::default()
            };
            match self.table_by_name(&tn) {
                Ok(tbl) => {
                    if tbl.temp_table_type != tidb_model::TempTableNone {
                        self.err = Some(
                            tidb_base::dbterror::plannererrors::ErrOptOnTemporaryTable
                                .gen_with_stack_by_args(tidb_base::go_args!["create binding"]),
                        );
                        return;
                    }
                }
                Err(err) => {
                    if tidb_infoschema::error::ErrTableNotExists.equal(&err) {
                        continue;
                    }
                    self.err = Some(err);
                    return;
                }
            }
        }

        let origin_restored = origin_node
            .restore_with_default_db(default_db)
            .unwrap_or_default();
        let hinted_restored = hinted_node
            .restore_with_default_db(default_db)
            .unwrap_or_default();
        let origin_sql = tidb_parser::normalize_for_binding(&origin_restored, false);
        let hinted_sql = tidb_parser::normalize_for_binding(&hinted_restored, false);
        if origin_sql != hinted_sql {
            self.err = Some(Error::plain(format!(
                "hinted sql and origin sql don't match when hinted sql erase the hint info, after erase hint info, originSQL:{origin_sql}, hintedSQL:{hinted_sql}"
            )));
        }
    }

    // go: preprocessor.handleTableName L1
    fn handle_table_name(&mut self, tn: &mut TableName) {
        if tn.schema.l().is_empty() {
            for cte in &self.preprocess_with.cte_can_used {
                if *cte == tn.name.l() {
                    let name = tn.name.l();
                    self.preprocess_with.update_cte_consumer_count(&name);
                    return;
                }
            }

            let current_db = self.vars.current_db.clone();
            if current_db.is_empty() {
                self.err = Some(ErrNoDB.clone());
                return;
            }

            tn.schema = ast::CIStr::new(current_db);
        }

        if self.flag & IN_CREATE_OR_DROP_TABLE > 0 {
            // The table may not exist in create table or drop table statement (DDL, D09.0
            // outside VS1-10; repair mode is permanently disabled in tidb-rs).
            if let Err(err) = check_not_in_repair() {
                self.err = Some(err);
            }
            return;
        }
        // repairStmt: admin repair table A create table B ... (outside VS1-10).
        if self.flag & IN_REPAIR_TABLE > 0 {
            return;
        }

        if self.stmt_tp == TYPE_SELECT {
            #[cfg(test)]
            if let Some(ret) = self.ret.as_mut() {
                ret.select_table_sites
                    .push(std::ptr::from_ref(&*tn) as usize);
            }
            if let Err(e) = self.stale_read_processor.on_select_table(self.vars, tn) {
                self.err = Some(e);
                return;
            }
            if let Err(e) = self.update_state_from_stale_read_processor() {
                self.err = Some(e);
                return;
            }
        }

        let table = match self.table_by_name(tn) {
            Ok(t) => t,
            Err(err) => {
                self.err = Some(err);
                return;
            }
        };
        let mut table = table;
        if !self.skip_lock_mdl() {
            let is = match self.ensure_info_schema() {
                Ok(is) => is,
                Err(err) => {
                    self.err = Some(err);
                    return;
                }
            };
            let domain_is = self.domain_info_schema.clone();
            let domain_accessor = self.domain_accessor.clone();
            match try_lock_mdl_and_update_schema_if_necessary(
                self.vars,
                &tidb_parser::model::CIStr::new(&tn.schema.l()),
                table,
                is.as_ref(),
                domain_is.as_deref(),
                domain_accessor.as_deref(),
            ) {
                Ok(t) => table = t,
                Err(err) => {
                    self.err = Some(err);
                    return;
                }
            }
        }

        let table_info = table;
        // infoschema.SchemaByTable(p.ensureInfoSchema(), tableInfo)
        let db_info = match self.ensure_info_schema() {
            Ok(is) => is.schema_by_id(table_info.dbid),
            Err(err) => {
                self.err = Some(err);
                return;
            }
        };
        // tableName should be checked as sequence object.
        if self.flag & IN_SEQUENCE_FUNCTION > 0 && !table_info.is_sequence() {
            let db_name = db_info
                .as_ref()
                .map(|d| d.name.o.clone())
                .unwrap_or_default();
            self.err = Some(
                tidb_infoschema::error::ErrWrongObject.gen_with_stack_by_args(vec![
                    Arg::from(db_name),
                    Arg::from(table_info.name.o.clone()),
                    Arg::from("SEQUENCE"),
                ]),
            );
            return;
        }
        self.resolve_ctx.lock().add_table_name(TableNameW {
            table_name: table_name_key(tn),
            db_info,
            table_info,
        });
    }

    /// Returns the statement-appropriate `(privilege, column)` required to inspect a missing
    /// table without leaking `1146 Table '...' doesn't exist` (R31, D4 option A;
    /// `specs/D04.1-privilege/spec.md` §6.1 D4).
    // glue: R31 missing-table statement-appropriate privilege check
    fn missing_table_check_priv(&self) -> (mysql::PrivilegeType, &'static str) {
        match self.stmt_tp {
            TYPE_DELETE => (mysql::DeletePriv, ""),
            TYPE_UPDATE => (mysql::UpdatePriv, ""),
            TYPE_INSERT => (mysql::InsertPriv, ""),
            TYPE_DROP => (mysql::DropPriv, ""),
            TYPE_CREATE => (mysql::CreatePriv, ""),
            TYPE_ALTER => (mysql::AlterPriv, ""),
            TYPE_RENAME => (
                mysql::PrivilegeType(mysql::DropPriv.0 | mysql::AlterPriv.0),
                "",
            ),
            TYPE_REPAIR => (
                mysql::PrivilegeType(mysql::SelectPriv.0 | mysql::InsertPriv.0),
                "",
            ),
            TYPE_SHOW => (mysql::AllPrivMask, ""),
            TYPE_IMPORT_INTO => (mysql::InsertPriv, ""),
            // Read statements (`TYPE_SELECT` and uncaught read cases): check `SelectPriv` with
            // `column = "*"` instead of Go's `AllPrivMask` so users holding non-SELECT grants
            // (e.g. `INSERT ON test.*`) receive `1142` instead of `1146`.
            _ => (mysql::SelectPriv, "*"),
        }
    }

    /// The table's meta (Go returns the `table.Table`; the callers here use its `Meta()`).
    ///
    /// When the lookup fails and a `PrivilegeManager` is bound, checks the statement's required
    /// privilege (`SelectPriv` with `column = "*"` for read statements per ruling R31 / D4 A) so
    /// unauthorized users receive `1142` rather than `1146` table-existence leakage.
    // go: preprocessor.tableByName L2 (R31: checks statement-appropriate privilege instead of AllPrivMask)
    fn table_by_name(&mut self, tn: &TableName) -> Result<Arc<tidb_model::TableInfo>, Error> {
        let mut current_db = self.vars.current_db.clone();
        if !tn.schema.o.is_empty() {
            current_db = tn.schema.l();
        }
        if current_db.is_empty() {
            return Err(ErrNoDB.clone());
        }
        let s_name = tidb_parser::model::CIStr::new(&current_db);
        let is = self.ensure_info_schema()?;
        match is.table_by_name(&s_name, &tidb_parser::model::CIStr::new(&tn.name.o)) {
            Ok(tbl) => Ok(tbl),
            Err(err) => {
                if tidb_base::blocked::blocked_by(&err).is_some()
                    || tidb_base::incompatible_metadata::is_incompatible_metadata(&err)
                    || crate::core::plan_cache_utils::is_table_not_resident(&err).is_some()
                {
                    return Err(err);
                }
                if let Some(pm) = self.privilege_manager.as_deref() {
                    let (req_priv, col) = self.missing_table_check_priv();
                    if !pm.request_verification(
                        &self.vars.active_roles,
                        &s_name.l,
                        &tn.name.o,
                        col,
                        req_priv,
                    ) {
                        let (u, h) =
                            tidb_parser::auth::get_user_and_host_name(self.vars.user.as_ref());
                        return Err(ErrTableaccessDenied.gen_with_stack_by_args(go_args![
                            self.stmt_type(),
                            u,
                            h,
                            tn.name.o.clone()
                        ]));
                    }
                }
                Err(err)
            }
        }
    }

    // go: preprocessor.checkFuncCastExpr L1
    fn check_func_cast_expr(&mut self, node: &FuncCastExpr) {
        let tp = &node.tp;
        let eval_type = tidb_types::field_type::new_field_type(tp.tp).eval_type();
        let (flen, decimal) = (tp.flen as isize, tp.decimal as isize);
        if eval_type == ETDecimal {
            if flen >= decimal
                && flen <= mysql::MaxDecimalWidth
                && decimal <= mysql::MaxDecimalScale
            {
                // valid
                return;
            }

            let mut buf = String::new();
            if let Err(err) = node.expr.restore(&mut buf) {
                self.err = Some(Error::plain(err.to_string()));
                return;
            }
            if flen < decimal {
                self.err = Some(
                    ErrMBiggerThanD.gen_with_stack_by_args(vec![Arg::go_string(buf.into_bytes())]),
                );
                return;
            }
            if flen > mysql::MaxDecimalWidth {
                self.err = Some(ErrTooBigPrecision.gen_with_stack_by_args(vec![
                    Arg::Int(flen as i64, "int"),
                    Arg::go_string(buf.into_bytes()),
                    Arg::Int(mysql::MaxDecimalWidth as i64, "int"),
                ]));
                return;
            }
            if decimal > mysql::MaxDecimalScale {
                self.err = Some(ErrTooBigScale.gen_with_stack_by_args(vec![
                    Arg::Int(decimal as i64, "int"),
                    Arg::go_string(buf.into_bytes()),
                    Arg::Int(mysql::MaxDecimalScale as i64, "int"),
                ]));
                return;
            }
        }
        if eval_type == ETDatetime && decimal > MaxFsp {
            self.err = Some(ErrTooBigPrecision.gen_with_stack_by_args(vec![
                Arg::Int(decimal as i64, "int"),
                Arg::from("CAST"),
                Arg::Int(MaxFsp as i64, "int"),
            ]));
        }
    }

    // go: preprocessor.ensureInfoSchema L1
    fn ensure_info_schema(&mut self) -> Result<Arc<dyn InfoSchemaLookup>, Error> {
        if let Some(is) = self.ret.as_ref().and_then(|r| r.info_schema.as_ref()) {
            return Ok(Arc::clone(&is.0));
        }
        // sessiontxn.GetTxnManager(p.sctx).GetTxnInfoSchema() never returns nil in Go; the
        // caller hands the transaction's InfoSchema in, so a missing one is an internal
        // error (D05.4 stale read spec §1.3).
        Err(ErrInternal.gen_with_stack("the preprocessor has no transaction InfoSchema", vec![]))
    }

    /// The provider switch (`txnManager.EnterNewTxn` with `EnterNewTxnWithReplaceProvider`,
    /// then `OnStmtStart`) is the caller's: the preprocessor has no transaction manager. It
    /// makes the transaction context changes of the new provider's `OnInitialize`
    /// (`enterNewStaleTxnWithReplaceProvider`: the scope, `IsStaleness`, the InfoSchema) here,
    /// where Go makes them, so what the walk does next sees them (the metadata lock skips a
    /// stale read), and returns the provider to install ([`StaleReadProviderRequest`]).
    /// `InfoSchema` is wrapped in `SessionExtendedLookup` so MDL updates during `PREPARE ... AS OF`
    /// attach into the stale read's extended InfoSchema, matching Go (D06.3 Part 2 §2.1).
    // go: preprocessor.updateStateFromStaleReadProcessor L2 (the provider is installed by the caller: no transaction manager in the preprocessor)
    fn update_state_from_stale_read_processor(&mut self) -> Result<(), Error> {
        let ret = self.ret.as_mut().expect("set by preprocess");
        if ret.inited_last_snapshot_ts {
            return Ok(());
        }

        ret.is_staleness = self.stale_read_processor.is_staleness();
        if ret.is_staleness {
            ret.last_snapshot_ts = self.stale_read_processor.get_staleness_read_ts();
            ret.snapshot_ts_evaluator = self
                .stale_read_processor
                .get_staleness_ts_evaluator_for_prepare();
            let is = self.stale_read_processor.get_staleness_info_schema();
            let prev_is = ret.info_schema.as_ref().map(|h| Arc::clone(&h.0));
            ret.info_schema = is.as_ref().map(|is| {
                let wrapped = match prev_is.as_deref() {
                    Some(prev) => prev.wrap_stale_info_schema(Arc::clone(is)),
                    None => Arc::new(crate::core::plan_cache_utils::SessionExtendedLookup::empty(
                        Arc::clone(is) as Arc<dyn InfoSchemaLookup>,
                    )),
                };
                InfoSchemaHandle(wrapped)
            });
            // If the select statement was like 'select * from t as of timestamp ...' or in a stale read transaction
            // or is affected by the tidb_read_staleness session variable, then the statement will be makred as isStaleness
            // in stmtCtx
            if self.flag & INIT_TXN_CONTEXT_PROVIDER != 0 {
                self.vars.stmt_ctx_mut().is_staleness = true;
                if !self.vars.in_txn() {
                    let Some(is) = is else {
                        return Err(
                            ErrInternal.gen_with_stack("stale read without an InfoSchema", vec![])
                        );
                    };
                    // txnManager.EnterNewTxn(EnterNewTxnWithReplaceProvider,
                    // NewStalenessTxnContextProvider(p.sctx, p.LastSnapshotTS, p.InfoSchema)):
                    // the provider's enterNewStaleTxnWithReplaceProvider changes the
                    // transaction context; installing it and OnStmtStart are the caller's.
                    let txn_ctx = &mut self.vars.state.txn_ctx;
                    txn_ctx.txn_scope = tidb_kv::txn_scope_var::GlobalTxnScope.to_owned();
                    txn_ctx.is_staleness = true;
                    txn_ctx.info_schema =
                        Some(tidb_sessionctx::variable::session_state::TxnInfoSchema(
                            std::sync::Arc::<tidb_infoschema::InfoSchemaV2>::clone(&is),
                        ));
                    ret.stale_read_provider = Some(StaleReadProviderRequest {
                        ts: ret.last_snapshot_ts,
                        is,
                    });
                    self.vars.state.txn_ctx.stale_read_ts = ret.last_snapshot_ts;
                }
            }
        }
        ret.inited_last_snapshot_ts = true;
        Ok(())
    }

    // go: preprocessor.resolveExecuteStmt L1
    fn resolve_execute_stmt(&mut self, node: &ast::ExecuteStmt) {
        let prepared = match get_prepared_stmt(node, self.vars) {
            Ok(p) => p,
            Err(err) => {
                self.err = Some(err);
                return;
            }
        };

        let evaluator = prepared.lock().snapshot_ts_evaluator.clone();
        match self
            .stale_read_processor
            .on_execute_prepared_stmt(self.vars, evaluator.as_ref())
        {
            Ok(()) => {
                if let Err(err) = self.update_state_from_stale_read_processor() {
                    self.err = Some(err);
                }
            }
            Err(err) => self.err = Some(err),
        }
    }

    // go: preprocessor.skipLockMDL L1
    fn skip_lock_mdl(&self) -> bool {
        // skip lock mdl for IMPORT INTO statement,
        // because it's a batch process and will do both DML and DDL.
        // skip lock mdl for ANALYZE statement.
        self.flag & IN_IMPORT_INTO > 0 || self.flag & IN_ANALYZE > 0
    }

    // go: preprocessor.pushLockSelectCtx L1
    fn push_lock_select_ctx(&mut self, sel: &SelectStmt) {
        let lock_tables: &[TableName] = sel
            .lock_info
            .as_ref()
            .map_or(&[], |li| li.tables.as_slice());
        self.lock_select_ctx_stack
            .push(new_lock_select_ctx(lock_tables));
    }

    // go: preprocessor.getLockSelectCtxStackTop L1
    fn get_lock_select_ctx_stack_top(&mut self) -> Option<&mut LockSelectCtx> {
        self.lock_select_ctx_stack.last_mut()
    }

    // go: preprocessor.popLockSelectCtx L1
    fn pop_lock_select_ctx(&mut self) -> Option<LockSelectCtx> {
        self.lock_select_ctx_stack.pop()
    }

    /// Validates and attaches tables referenced by `SELECT ... FOR UPDATE/LOCK IN SHARE MODE`.
    /// Binds lock targets to the tables in FROM and keeps backward compatibility by accepting
    /// base-table names even when aliases exist, with a warning to guide users to explicit aliases.
    // go: preprocessor.checkLockClauseTables L1
    fn check_lock_clause_tables(
        &mut self,
        stmt: &mut SelectStmt,
        lock_ctx: Option<&LockSelectCtx>,
    ) {
        let Some(lock_info) = stmt.lock_info.as_mut() else {
            return;
        };
        if lock_info.lock_type == SelectLockType::None || lock_info.tables.is_empty() {
            return;
        }
        let empty_ctx;
        let lock_ctx = match lock_ctx {
            Some(ctx) => ctx,
            None => {
                empty_ctx = new_lock_select_ctx(&[]);
                &empty_ctx
            }
        };
        let mut warned_compat_refs: HashSet<String> = HashSet::new();

        for lock_ref in &mut lock_info.tables {
            let mut matched: Option<&LockRef> = None;
            let mut matched_by_alias = false;
            let ref_schema_l = lock_ref.schema.l();
            let ref_name_l = lock_ref.name.l();

            if !ref_schema_l.is_empty() {
                let name = format!("{ref_schema_l}.{ref_name_l}");
                if let Some(m) = lock_ctx.qualified_map.get(&name) {
                    matched = Some(m);
                    let m_alias_l = m.alias.l();
                    matched_by_alias = !m_alias_l.is_empty() && ref_name_l == m_alias_l;
                    if matched_by_alias {
                        lock_ref.is_alias = true;
                    }
                }
            } else if let Some(t) = lock_ctx.alias_map.get(&ref_name_l) {
                lock_ref.is_alias = true;
                matched = Some(t);
                matched_by_alias = true;
            }

            // If still not found and the lock clause is unqualified, first try an exact unaliased
            // match. Only if no unaliased entry exists do we fall back to aliased entries for
            // backward compatibility. `ordered_refs` preserves left-to-right FROM order.
            if matched.is_none() && ref_schema_l.is_empty() {
                for tbl_ref in &lock_ctx.ordered_refs {
                    if tbl_ref.alias.l().is_empty() && tbl_ref.table_name_l == ref_name_l {
                        matched = Some(tbl_ref);
                        break;
                    }
                }
                if matched.is_none() {
                    for tbl_ref in &lock_ctx.ordered_refs {
                        if !tbl_ref.alias.l().is_empty() && tbl_ref.table_name_l == ref_name_l {
                            matched = Some(tbl_ref);
                            break;
                        }
                    }
                }
            }

            let Some(matched) = matched else {
                let err_name = if !ref_schema_l.is_empty() {
                    format!("{}.{}", lock_ref.schema.o, lock_ref.name.o)
                } else {
                    lock_ref.name.o.clone()
                };
                self.err = Some(ErrUnknownTable.gen_with_stack_by_args(vec![
                    Arg::go_string(err_name.into_bytes()),
                    Arg::from("locking clause"),
                ]));
                break;
            };

            // Keep backward compatibility: if an aliased table is referenced by its base name
            // in OF, accept it and emit a warning to guide users to the alias form.
            let matched_alias_l = matched.alias.l();
            if !matched_by_alias && !matched_alias_l.is_empty() {
                let warn_key = format!("{ref_schema_l}.{ref_name_l}->{matched_alias_l}");
                if warned_compat_refs.insert(warn_key) {
                    self.vars.stmt_ctx().append_warning(tidb_base::errors::new_no_stack_error(format!(
                        "FOR UPDATE OF references the base table name while the table is aliased. Use the alias '{}' in OF to make the lock target explicit.",
                        matched.alias.o
                    )));
                }
            }

            let resolved = {
                let ctx = self.resolve_ctx.lock();
                ctx.get_table_names().get(&matched.table_key).cloned()
            };
            let Some(t_name_w) = resolved else {
                // CTE has no resolved TableNameW; skip it.
                continue;
            };

            self.resolve_ctx.lock().add_table_name(TableNameW {
                table_name: table_name_key(lock_ref),
                db_info: t_name_w.db_info,
                table_info: t_name_w.table_info,
            });
        }
    }
}

// go: isTableAliasDuplicate L1
fn is_table_alias_duplicate(
    node: Option<&ResultSetNode>,
    table_aliases: &mut HashSet<String>,
) -> Result<(), Error> {
    if let Some(ResultSetNode::TableSource(ts)) = node {
        let mut tab_name_o = ts.as_name.o.clone();
        let mut tab_name_l = ts.as_name.l();
        if tab_name_l.is_empty()
            && let ResultSetNode::TableName(table_node) = &ts.source
        {
            if !table_node.schema.l().is_empty() {
                tab_name_o = format!("{}.{}", table_node.schema.l(), table_node.name.l());
                tab_name_l = tidb_base::gostd::to_lower(&tab_name_o);
            } else {
                tab_name_o = table_node.name.o.clone();
                tab_name_l = table_node.name.l();
            }
        }
        let exists = table_aliases.contains(&tab_name_l);
        if !tab_name_l.is_empty() && exists {
            return Err(ErrNonUniqTable
                .gen_with_stack_by_args(vec![Arg::go_string(tab_name_o.into_bytes())]));
        }
        table_aliases.insert(tab_name_l);
    }
    Ok(())
}

// go: checkDuplicateColumnName L1
fn check_duplicate_column_name(
    index_part_specifications: &[ast::IndexPartSpecification],
) -> Result<(), Error> {
    let mut col_names = std::collections::HashSet::with_capacity(index_part_specifications.len());
    for spec in index_part_specifications {
        if let Some(col) = &spec.column {
            let lower = col.name.l();
            if !col_names.insert(lower) {
                return Err(tidb_infoschema::error::ErrColumnExists
                    .gen_with_stack_by_args(tidb_base::go_args![col.name.o.clone()]));
            }
        }
    }
    Ok(())
}

// go: checkIndexInfo L1
fn check_index_info(
    index_name: &str,
    index_part_specifications: &[ast::IndexPartSpecification],
) -> Result<(), Error> {
    if index_name.eq_ignore_ascii_case(tidb_base::mysql::PrimaryKeyName) {
        return Err(tidb_base::dbterror::ErrWrongNameForIndex
            .gen_with_stack_by_args(tidb_base::go_args![index_name.to_owned()]));
    }
    if index_part_specifications.len() > tidb_base::mysql::MaxKeyParts as usize {
        return Err(tidb_infoschema::error::ErrTooManyKeyParts
            .gen_with_stack_by_args(tidb_base::go_args![tidb_base::mysql::MaxKeyParts as i64]));
    }
    for idx_spec in index_part_specifications {
        if idx_spec.expr.is_none() && idx_spec.length == 0 {
            let col_name = idx_spec
                .column
                .as_ref()
                .map(|c| c.name.o.clone())
                .unwrap_or_default();
            return Err(tidb_base::dbterror::plannererrors::ErrKeyPart0
                .gen_with_stack_by_args(tidb_base::go_args![col_name]));
        }
    }
    check_duplicate_column_name(index_part_specifications)
}

/// EraseLastSemicolon removes last semicolon of sql (`pkg/planner/core/preprocess.go:463`).
// go: EraseLastSemicolon L1
// go: pkg/bindinfo/norm/normalize.go eraseLastSemicolon L1
pub fn erase_last_semicolon(sql: &mut String) {
    if sql.ends_with(';') {
        sql.pop();
    }
}

/// EraseLastSemicolonInSQL removes last semicolon of the SQL.
// go: EraseLastSemicolonInSQL L1
pub fn erase_last_semicolon_in_sql(sql: &str) -> &str {
    if !sql.is_empty() && sql.as_bytes()[sql.len() - 1] == b';' {
        return &sql[..sql.len() - 1];
    }
    sql
}

/// TypeInvalid for unexpected types.
pub const TYPE_INVALID: u8 = 0;
/// TypeSelect for SelectStmt.
pub const TYPE_SELECT: u8 = 1;
/// TypeSetOpr for SetOprStmt.
pub const TYPE_SET_OPR: u8 = 2;
/// TypeDelete for DeleteStmt.
pub const TYPE_DELETE: u8 = 3;
/// TypeUpdate for UpdateStmt.
pub const TYPE_UPDATE: u8 = 4;
/// TypeInsert for InsertStmt.
pub const TYPE_INSERT: u8 = 5;
/// TypeDrop for DropStmt
pub const TYPE_DROP: u8 = 6;
/// TypeCreate for CreateStmt
pub const TYPE_CREATE: u8 = 7;
/// TypeAlter for AlterStmt
pub const TYPE_ALTER: u8 = 8;
/// TypeRename for RenameStmt
pub const TYPE_RENAME: u8 = 9;
/// TypeRepair for RepairStmt
pub const TYPE_REPAIR: u8 = 10;
/// TypeShow for ShowStmt
pub const TYPE_SHOW: u8 = 11;
/// TypeExecute for ExecuteStmt
pub const TYPE_EXECUTE: u8 = 12;
/// TypeImportInto for ImportIntoStmt
pub const TYPE_IMPORT_INTO: u8 = 13;

/// Maps a parsed statement to its bindable type tag (`pkg/planner/core/preprocess.go:509-523`).
/// Unported DML statements (`DELETE` / `UPDATE` / `INSERT` / `REPLACE`) are classified from their
/// parser node kind so `check_bind_grammar` reports Go's `"different query types"` error before
/// failing closed on `blocked-by:D09.15`.
// go: bindableStmtType L1
pub fn bindable_stmt_type(node: &Stmt) -> u8 {
    match node {
        Stmt::Select(_) => TYPE_SELECT,
        Stmt::SetOpr(_) => TYPE_SET_OPR,
        Stmt::Unported(_) => match crate::core::plan_cache_utils::unported_dml_label(node) {
            Some("Delete") => TYPE_DELETE,
            Some("Update") => TYPE_UPDATE,
            Some("Insert") | Some("Replace") => TYPE_INSERT,
            _ => TYPE_INVALID,
        },
        _ => TYPE_INVALID,
    }
}

/// `aliasChecker.Enter`: only DELETE statements are rewritten (DML write path, D09.15).
// glue: stub of aliasChecker.Enter, blocked-by:D09.15 (ast.DeleteStmt)
pub fn alias_checker_enter() -> Result<(), Error> {
    Err(blocked("D09.15", "aliasChecker (ast.DeleteStmt)"))
}

// go: aliasChecker.Leave L1
pub fn alias_checker_leave() -> bool {
    true
}

// go: getTableRefsAlias L1
pub fn get_table_refs_alias(table_refs: &ResultSetNode) -> Option<&ast::CIStr> {
    match table_refs {
        ResultSetNode::Join(v) => {
            if let Some(left) = &v.left {
                return get_table_refs_alias(left);
            }
        }
        ResultSetNode::TableSource(v) => return Some(&v.as_name),
        _ => {}
    }
    None
}

/// `preprocessor.checkNotInRepair`: repair mode (`domainutil.RepairInfo`) is permanently
/// disabled in tidb-rs (`D06.5` spec §2.0.1 / §6 #5).
// go: preprocessor.checkNotInRepair L2 (repair mode is permanently disabled in tidb-rs)
pub fn check_not_in_repair() -> Result<(), Error> {
    Ok(())
}

/// `preprocessor.hasAutoConvertWarning` reads a column definition (`ast.ColumnDef`, DDL, D09.17).
// glue: stub of preprocessor.hasAutoConvertWarning, blocked-by:D09.17 (ast.ColumnDef)
pub fn has_auto_convert_warning() -> Result<(), Error> {
    Err(blocked("D09.17", "hasAutoConvertWarning (ast.ColumnDef)"))
}

/// `tryLockMDLAndUpdateSchemaIfNecessary`: registers the table a statement uses in the
/// session's metadata-lock table (Go `SessionVars.GetRelatedTableForMDL()`, a map of table ID
/// to the schema version in use, which the DDL owner's check reads) and switches to the
/// domain's newest definition of the table. Per Go v8.5.8 (`preprocess.go:2057-2180`); the
/// gaps of Go's rule (an autocommit read registers nothing) are recorded in #252
/// (`go-gap`). The sessiontxn spec (D05.4) §3a.
///
/// The registration lives in the session's own transaction context (no lock shared by the
/// read path). Who registers, as Go:
/// - `PREPARE`: a fresh statement context has `IsReadOnly` false, so the lock branch runs;
///   the registration is cleared when `PrepareStmt` ends (`rollbackOnError` → `RollbackTxn`
///   → `TxnCtx.Cleanup`);
/// - `EXECUTE` and other autocommit reads: `IsReadOnly` is true, nothing is registered;
/// - DML and statements of explicit transactions: registered until the transaction ends.
///
/// Reporting the registrations to the cluster (Go `RemoveLockDDLJobs`, which the domain's
/// MDL check loop runs over all sessions via `SessionManager::check_old_running_txn`) uses
/// `tidb_session::session::remove_lock_ddl_jobs_from_state`.
///
/// Differences:
/// - `domain.GetDomain(sctx)` uses the domain InfoSchema handed in when present, falling back to
///   `domain_accessor.latest_table_by_name_resident(...)` when `domain_is` is `None`.
/// - Global temporary tables (`TempTableGlobal`) set `skip_lock = true`, skip MDL map writes
///   (matching Go's `!skipLock` guards), check `is.mdl_table_by_id(table_info.id)` to skip
///   re-attaching, and attach newer definitions via `SessionExtendedInfoSchema.UpdateTableInfo`.
/// - `check_table_change` builds a fresh `TableRef` when a new public index must be hidden so
///   the shared `Arc<TableInfo>` in the domain cache is never mutated (N13).
/// - `SessionExtendedInfoSchema.UpdateTableInfo` attaches the domain's table definition into
///   the transaction's shared `mdl_tables` via [`InfoSchemaLookup::update_table_info`] so later
///   statements in the same transaction see the updated definition.
/// - `curTxn.SetOption(kv.TableToColumnMaps, nil)` resets a cache of the write path: a
///   read-only session never sets it.
// go: tryLockMDLAndUpdateSchemaIfNecessary L2 (the domain is passed in; read-only session skips write-path TableToColumnMaps reset)
pub fn try_lock_mdl_and_update_schema_if_necessary(
    vars: &mut SessionVars,
    db_name: &tidb_parser::model::CIStr,
    tbl: Arc<tidb_model::TableInfo>,
    is: &dyn InfoSchemaLookup,
    domain_is: Option<&dyn InfoSchemaLookup>,
    domain_accessor: Option<&dyn tidb_sessionctx::context::DomainAccessor>,
) -> Result<Arc<tidb_model::TableInfo>, Error> {
    let mut locked_id: i64 = 0;
    let mut res = try_lock_mdl_inner(
        vars,
        db_name,
        tbl,
        is,
        domain_is,
        domain_accessor,
        &mut locked_id,
    );

    // defer:
    // if the table is not in public state, avoid running any queries on it. This verification is actually
    // not related to the MDL, but it's a good place to put it.
    //
    // This function may return a new table, so we need to check the return value in the `defer` block.
    if let Ok(ret_tbl) = &res
        && ret_tbl.state != tidb_model::StatePublic
    {
        res = Err(
            tidb_infoschema::error::ErrTableNotExists.fast_gen_by_args(vec![
                Arg::from(db_name.l.clone()),
                Arg::from(ret_tbl.name.l.clone()),
            ]),
        );
    }
    if let Ok(ret_tbl) = &res {
        vars.stmt_ctx_mut().related_table_ids.insert(ret_tbl.id);
    }
    if locked_id != 0 && res.is_err() {
        // because `err != nil`, the `retTbl` is `nil` and the `tbl` can also be `nil` here. We use the `lockedID` instead.
        vars.get_related_table_for_mdl().0.lock().remove(&locked_id);
    }
    res
}

/// Synchronous `SchemaByTable` helper over [`InfoSchemaLookup`] (matching Go's
/// `infoschema.SchemaByTable`: `dbid > 0` -> `schema_by_id`, else `table_by_id` -> `schema_by_id`).
// glue: synchronous SchemaByTable helper for try_lock_mdl_inner
fn schema_by_table_lookup(
    is: &dyn InfoSchemaLookup,
    tbl: &tidb_model::TableInfo,
) -> Option<Arc<tidb_model::DBInfo>> {
    if tbl.dbid > 0 {
        return is.schema_by_id(tbl.dbid);
    }
    let found = is.table_by_id(tbl.id).ok().flatten()?;
    is.schema_by_id(found.dbid)
}

/// The body of [`try_lock_mdl_and_update_schema_if_necessary`] before Go's `defer`.
// go-part: tryLockMDLAndUpdateSchemaIfNecessary
fn try_lock_mdl_inner(
    vars: &mut SessionVars,
    db_name: &tidb_parser::model::CIStr,
    tbl: Arc<tidb_model::TableInfo>,
    is: &dyn InfoSchemaLookup,
    domain_is: Option<&dyn InfoSchemaLookup>,
    domain_accessor: Option<&dyn tidb_sessionctx::context::DomainAccessor>,
    locked_id: &mut i64,
) -> Result<Arc<tidb_model::TableInfo>, Error> {
    let mut skip_lock = false;
    if !vars.state.txn_ctx.enable_mdl {
        return Ok(tbl);
    }
    if is.schema_meta_version() == 0 {
        return Ok(tbl);
    }
    if vars.state.snapshot_infoschema.is_some() {
        return Ok(tbl);
    }
    if vars.state.txn_ctx.is_staleness {
        return Ok(tbl);
    }
    if tbl.temp_table_type == tidb_model::TempTableLocal {
        // Don't attach, don't lock.
        return Ok(tbl);
    } else if tbl.temp_table_type == tidb_model::TempTableGlobal {
        skip_lock = true;
    }
    if super::common_plans::is_auto_commit_txn(vars) && vars.stmt_ctx().is_read_only {
        return Ok(tbl);
    }
    let table_info = tbl;
    let mdl = vars.get_related_table_for_mdl();
    if mdl.0.lock().contains_key(&table_info.id) {
        return Ok(table_info);
    }
    if skip_lock && is.mdl_table_by_id(table_info.id).is_some() {
        // Already attach.
        return Ok(table_info);
    }
    // We need to write 0 to the map to block the txn.
    // If we don't write 0, consider the following case:
    // the background mdl check loop gets the mdl lock from this txn. But the domain infoSchema may be changed before writing the ver to the map.
    // In this case, this TiDB wrongly gets the mdl lock.
    if !skip_lock {
        mdl.0.lock().insert(table_info.id, 0);
        *locked_id = table_info.id;
    }
    // Go: pkg/planner/core/preprocess.go:2122 (`domainSchema := dom.InfoSchema()`)
    if let Some(accessor) = domain_accessor {
        accessor.note_domain_info_schema_access();
    }
    // Go (`pkg/planner/core/preprocess.go:2118-2133`) reads `domain.GetDomain(sctx).InfoSchema()`
    // *after* writing `0` into `relatedTableForMDL`. When a concurrent DDL has already advanced
    // `Domain` past the statement-start `domain_is` (`live_ver > domain_is.schema_meta_version()`),
    // consult `domain_accessor` (live `Domain`) so MDL locks the latest schema version and runs
    // `check_table_change` against it (#1612).
    let use_live_domain = domain_accessor.is_some_and(|accessor| {
        match (accessor.latest_schema_version(), domain_is) {
            (Some(live_ver), Some(domain_schema)) => live_ver > domain_schema.schema_meta_version(),
            (Some(_), None) => true,
            (None, _) => false,
        }
    });
    let (domain_schema_ver, mut tbl, orig_tbl_ref) = if use_live_domain {
        let accessor = domain_accessor.expect("checked above");
        let ver = accessor
            .latest_schema_version()
            .ok_or_else(|| tidb_base::errors::new("domain not found for ctx"))?;
        match accessor.latest_table_by_name_resident(db_name, &table_info.name) {
            tidb_sessionctx::context::LatestTableByNameLookup::Found(t) => (ver, t, None),
            tidb_sessionctx::context::LatestTableByNameLookup::NotFound => {
                return Err(
                    tidb_infoschema::error::ErrTableNotExists.fast_gen_by_args(vec![
                        Arg::from(db_name.o.clone()),
                        Arg::from(table_info.name.o.clone()),
                    ]),
                );
            }
            tidb_sessionctx::context::LatestTableByNameLookup::NotResident { schema_version } => {
                return Err(crate::util::domainmisc::latest_table_not_resident_error(
                    table_info.id,
                    schema_version,
                ));
            }
            tidb_sessionctx::context::LatestTableByNameLookup::Incompatible(err) => {
                return Err(err);
            }
        }
    } else if let Some(domain_schema) = domain_is {
        let ver = domain_schema.schema_meta_version();
        let (t, r) = match domain_schema.full_table_by_name(db_name, &table_info.name)? {
            Some(r) => (Arc::clone(r.meta()), Some(r)),
            None => (
                domain_schema.table_by_name(db_name, &table_info.name)?,
                None,
            ),
        };
        (ver, t, r)
    } else {
        return Err(tidb_base::errors::new("domain not found for ctx"));
    };
    if !skip_lock {
        mdl.0.lock().insert(tbl.id, domain_schema_ver);
        *locked_id = tbl.id;
    }
    // Check the table change, if adding new public index or modify a column, we need to handle them.
    if tbl.revision != table_info.revision && !vars.is_pessimistic_read_consistency() {
        tbl = check_table_change(&table_info, tbl)?;
    }

    // se, ok := is.(*infoschema.SessionExtendedInfoSchema); se.UpdateTableInfo(db, tbl)
    let same_table = Arc::ptr_eq(&tbl, &table_info)
        || (tbl.id == table_info.id
            && tbl.revision == table_info.revision
            && tbl.update_ts == table_info.update_ts);
    if is.supports_update_table_info() {
        let tbl_ref = match orig_tbl_ref {
            Some(r) if Arc::ptr_eq(r.meta(), &tbl) => Some(r),
            _ => tidb_infoschema::table::table_from_meta(Default::default(), Arc::clone(&tbl))
                .ok()
                .or_else(|| tidb_infoschema::table::mock_table_from_meta(Arc::clone(&tbl))),
        };
        // Go's `SessionExtendedInfoSchema.UpdateTableInfo(db *model.DBInfo, tbl table.Table)`
        // passes `is.SchemaByTable(tbl.Meta())` directly (which can be `nil` in synthetic or
        // mismatched-schema cases). Rust's `SessionTables::add_table` requires a non-null
        // `Arc<DBInfo>`, so when `schema_by_table_lookup` / `latest_schema_by_id` cannot find one,
        // synthesize a minimal `DBInfo` from `db_name` (when non-empty) rather than spuriously
        // failing with "InfoSchema is not SessionExtendedInfoSchema".
        let db = domain_is
            .and_then(|d| schema_by_table_lookup(d, &tbl))
            .or_else(|| domain_accessor.and_then(|a| a.latest_schema_by_id(tbl.dbid)))
            .or_else(|| schema_by_table_lookup(is, &tbl))
            .or_else(|| {
                (!db_name.o.is_empty()).then(|| {
                    Arc::new(tidb_model::DBInfo {
                        id: tbl.dbid,
                        name: db_name.clone(),
                        ..Default::default()
                    })
                })
            });
        if let (Some(db), Some(tbl_ref)) = (db, tbl_ref) {
            if let Some(res) = is.update_table_info(db, tbl_ref) {
                res?;
            }
        } else if !same_table {
            tidb_base::log_error!("InfoSchema is not SessionExtendedInfoSchema");
            return Err(tidb_base::errors::new(
                "InfoSchema is not SessionExtendedInfoSchema",
            ));
        }
    } else if !same_table {
        tidb_base::log_error!("InfoSchema is not SessionExtendedInfoSchema");
        return Err(tidb_base::errors::new(
            "InfoSchema is not SessionExtendedInfoSchema",
        ));
    }
    // curTxn.SetOption(kv.TableToColumnMaps, nil): the write path (see the doc comment).
    Ok(tbl)
}

/// The table-change check of `tryLockMDLAndUpdateSchemaIfNecessary` when the domain's table
/// has another `Revision` than the transaction's (`table_info`): an index that is public in
/// the domain's table but not in the transaction's is hidden (a copy of the table with the
/// index in `WriteReorganization`; the shared definition is not changed, N13), and a public
/// column whose ID changed is `ErrInfoSchemaChanged` (8028).
// go-part: tryLockMDLAndUpdateSchemaIfNecessary
pub fn check_table_change(
    table_info: &tidb_model::TableInfo,
    mut tbl: Arc<tidb_model::TableInfo>,
) -> Result<Arc<tidb_model::TableInfo>, Error> {
    let mut copy_table_info: Option<tidb_model::TableInfo> = None;

    let mut info_indices = HashMap::new();
    for idx in table_info.indices.iter().flatten() {
        info_indices.insert(idx.name.l.clone(), idx.id);
    }

    for (i, idx) in tbl.indices.iter().flatten().enumerate() {
        if idx.state != tidb_model::StatePublic {
            continue;
        }
        let found = info_indices.get(&idx.name.l);
        if found != Some(&idx.id) {
            // Go `tbl.Meta().Clone()`: a deep copy, the shared definition is not changed (N13).
            let copy = copy_table_info.get_or_insert_with(|| tidb_model::TableInfo::clone(&tbl));
            if let Some(indices) = copy.indices.as_mut() {
                tidb_model::make_mut(&mut indices[i]).state = tidb_model::StateWriteReorganization;
            }
        }
    }
    if let Some(copy) = copy_table_info {
        // table.TableFromMeta(allocs, copyTableInfo): the meta only (see the doc comment).
        tbl = Arc::new(copy);
    }
    // Check the column change.
    let mut info_columns = HashMap::new();
    for col in table_info.columns.iter().flatten() {
        info_columns.insert(col.name.l.clone(), col.id);
    }
    for col in tbl.columns.iter().flatten() {
        if col.state != tidb_model::StatePublic {
            continue;
        }
        if let Some(&colid) = info_columns.get(&col.name.l)
            && colid != col.id
        {
            tidb_base::log_info!(
                "public column changed",
                "column" => col.name.l.as_str(),
                "old_col" => col.name.l.as_str(),
                "new id" => col.id,
                "old id" => col.id,
            );
            return Err(tidb_domain::ErrInfoSchemaChanged.gen_with_stack(
                "public column %s has changed",
                vec![Arg::from(col.name.o.clone())],
            ));
        }
    }
    Ok(tbl)
}

/// Calls `Enter` / `Leave` of the preprocessor in the order of Go's `Accept` methods (see
/// the module doc). Every method returns Go's `ok`: false stops the walk.
///
/// Every node `Enter` does not name (Go's `default` arm) clears `parentIsJoin`, so the walker
/// visits exactly the nodes Go's `Accept` visits, intermediate ones included (`WithClause`,
/// `TableOptimizerHint`, `FieldList`, `SelectField`, `TableRefsClause`, `OnCondition`, the
/// `USING` columns, `HavingClause`, `OrderByClause`, `ByItem`, `Limit`, `WindowSpec` and its
/// `PartitionByClause` / `FrameClause`, `AsOfClause`, `ColumnNameExpr` + `ColumnName`).
/// Audit (review of #224): the walker visits no node that Go's `Accept` does not visit, so
/// there is no extra clearing of `parentIsJoin`. It visits fewer nodes in two places, both
/// inside subtrees whose root (a `default` node) has already cleared the flag, so the result
/// is the same: the internals of `TableOptimizerHint` and `FrameClause` (not ported in the
/// Rust AST). Fixed in the audit: the children of `PatternLike` / `PatternRegexp` /
/// `SetCollation` / `WindowFuncExpr` / `MatchAgainst` / `DefaultExpr`,
/// the `ORDER BY` of an aggregate, `WindowSpec`, `AsOfClause`, the `ColumnName` under a
/// column expression, and the `TableName` of a sequence function (`TableNameExpr`), which
/// Go resolves with `handleTableName`.
struct Walker<'p, 'a>(&'p mut Preprocessor<'a>);

impl Walker<'_, '_> {
    /// `node.Accept(v)` for a statement; statements other than SELECT and set operations
    /// are visited as leaves (their `Enter` arms are outside VS1-10).
    // glue: AST walk (Go Accept)
    fn stmt(&mut self, s: &mut Stmt) -> bool {
        match s {
            Stmt::Select(sel) => self.select(sel),
            Stmt::SetOpr(set_opr) => self.set_opr(set_opr),
            Stmt::Execute(exec) => self.execute(exec),
            Stmt::Prepare(prep) => self.prepare(prep),
            Stmt::Deallocate(_) => {
                if self.0.enter(PNode::Other) {
                    return self.0.leave(PNode::Other);
                }
                self.0.leave(PNode::Other)
            }
            Stmt::Explain(explain) => self.explain(explain),
            Stmt::ExplainFor(_) => {
                if self.0.enter(PNode::Other) {
                    return self.0.leave(PNode::Other);
                }
                self.0.leave(PNode::Other)
            }
            Stmt::Do(do_stmt) => {
                if self.0.enter(PNode::Other) {
                    return self.0.leave(PNode::Other);
                }
                for expr in &mut do_stmt.exprs {
                    if !self.expr(expr) {
                        return false;
                    }
                }
                self.0.leave(PNode::Other)
            }
            Stmt::Trace(trace) => {
                if self.0.enter(PNode::Other) {
                    return self.0.leave(PNode::Other);
                }
                if !self.stmt(&mut trace.stmt) {
                    return false;
                }
                self.0.leave(PNode::Other)
            }
            Stmt::Show(show) => self.show(show),
            Stmt::Set(set) => self.set_stmt(set),
            Stmt::CreateIndex(create_idx) => self.create_index(create_idx),
            Stmt::DropIndex(drop_idx) => self.drop_index(drop_idx),
            Stmt::CreateBinding(cb) => {
                if self.0.enter(PNode::CreateBinding(cb)) {
                    return self.0.leave(PNode::Other);
                }
                self.0.leave(PNode::Other)
            }
            Stmt::DropBinding(db) => {
                if self.0.enter(PNode::DropBinding(db)) {
                    return self.0.leave(PNode::Other);
                }
                self.0.leave(PNode::Other)
            }
            Stmt::SetBinding(sb) => {
                if self.0.enter(PNode::Other) {
                    return self.0.leave(PNode::Other);
                }
                if let Some(orig) = sb.origin_node.as_mut() {
                    if matches!(**orig, Stmt::Unported(_)) {
                        self.0.err = Some(crate::bindinfo::unported_binding_ast_error(
                            &sb.origin_text,
                            "SET BINDING on unported/DML statement",
                        ));
                        return false;
                    }
                    if !self.stmt(orig) {
                        return false;
                    }
                }
                if let Some(hinted) = sb.hinted_node.as_mut() {
                    if matches!(**hinted, Stmt::Unported(_)) {
                        self.0.err = Some(crate::bindinfo::unported_binding_ast_error(
                            &sb.hinted_text,
                            "SET BINDING on unported/DML statement",
                        ));
                        return false;
                    }
                    if !self.stmt(hinted) {
                        return false;
                    }
                }
                self.0.leave(PNode::Other)
            }
            Stmt::Admin(admin) => {
                if self.0.enter(PNode::Other) {
                    return self.0.leave(PNode::Other);
                }
                if let Some(w) = &mut admin.where_
                    && !self.expr(w)
                {
                    return false;
                }
                self.0.leave(PNode::Other)
            }
            Stmt::Begin(b) => {
                if self.0.enter(PNode::Begin(b)) {
                    return self.0.leave(PNode::Other);
                }
                if let Some(as_of) = &mut b.as_of
                    && !self.expr(&mut as_of.ts_expr)
                {
                    return false;
                }
                self.0.leave(PNode::Other)
            }
            _ => {
                if self.0.enter(PNode::Other) {
                    return self.0.leave(PNode::Other);
                }
                self.0.leave(PNode::Other)
            }
        }
    }

    /// `PrepareStmt.Accept`: visits `SQLVar` when present.
    // glue: AST walk (Go Accept)
    fn prepare(&mut self, n: &mut ast::PrepareStmt) -> bool {
        if self.0.enter(PNode::Other) {
            return self.0.leave(PNode::Other);
        }
        if let Some(v) = &mut n.sql_var {
            if self.0.enter(PNode::Variable(v)) {
                if !self.0.leave(PNode::Variable(v)) {
                    return false;
                }
            } else {
                if let Some(val) = &mut v.value
                    && !self.expr(val)
                {
                    return false;
                }
                if !self.0.leave(PNode::Variable(v)) {
                    return false;
                }
            }
        }
        self.0.leave(PNode::Other)
    }

    /// `SetStmt.Accept`: visits each `VariableAssignment.value`.
    // glue: AST walk (Go Accept)
    fn set_stmt(&mut self, n: &mut ast::SetStmt) -> bool {
        if self.0.enter(PNode::Other) {
            return self.0.leave(PNode::Other);
        }
        for v in &mut n.variables {
            if !self.expr(&mut v.value) {
                return false;
            }
        }
        self.0.leave(PNode::Other)
    }

    /// `ExecuteStmt.Accept`: the `USING` variables.
    // glue: AST walk (Go Accept)
    fn execute(&mut self, n: &mut ast::ExecuteStmt) -> bool {
        if self.0.enter(PNode::Execute(n)) {
            return self.0.leave(PNode::Execute(n));
        }
        for val in &mut n.using_vars {
            if !self.expr(val) {
                return false;
            }
        }
        self.0.leave(PNode::Execute(n))
    }

    /// `ExplainStmt.Accept`: visits the inner statement then leaves `ExplainStmt`.
    // glue: AST walk (Go Accept)
    fn explain(&mut self, n: &mut ast::ExplainStmt) -> bool {
        if self.0.enter(PNode::Explain(n)) {
            return self.0.leave(PNode::Explain(n));
        }
        if !self.stmt(&mut n.stmt) {
            return false;
        }
        self.0.leave(PNode::Explain(n))
    }

    /// `CreateIndexStmt.Accept`: visits `Table`, index part expressions, and index option condition.
    // glue: AST walk (Go Accept)
    fn create_index(&mut self, n: &mut ast::CreateIndexStmt) -> bool {
        if self.0.enter(PNode::CreateIndex(n)) {
            return self.0.leave(PNode::Other);
        }
        if !self.table_name(&mut n.table) {
            return false;
        }
        for part in &mut n.index_part_specifications {
            if let Some(expr) = &mut part.expr
                && !self.expr(expr)
            {
                return false;
            }
        }
        if let Some(opt) = &mut n.index_option
            && let Some(cond) = &mut opt.condition
            && !self.expr(cond)
        {
            return false;
        }
        self.0.leave(PNode::Other)
    }

    /// `DropIndexStmt.Accept`: visits `Table`.
    // glue: AST walk (Go Accept)
    fn drop_index(&mut self, n: &mut ast::DropIndexStmt) -> bool {
        if self.0.enter(PNode::Other) {
            return self.0.leave(PNode::Other);
        }
        if !self.table_name(&mut n.table) {
            return false;
        }
        self.0.leave(PNode::Other)
    }

    /// `ShowStmt.Accept`: Table, Column, Pattern, Where, Limit.
    // glue: AST walk (Go Accept)
    fn show(&mut self, n: &mut ast::ShowStmt) -> bool {
        if self.0.enter(PNode::Show(n)) {
            return self.0.leave(PNode::Show(n));
        }
        if let Some(t) = &mut n.table
            && !self.table_name(t)
        {
            return false;
        }
        if n.column.is_some() && !self.other(|_| true) {
            return false;
        }
        if let Some(pat) = &mut n.pattern
            && !self.other(|w| w.expr(pat))
        {
            return false;
        }
        if let Some(w) = &mut n.where_
            && !self.expr(w)
        {
            return false;
        }
        if let Some(l) = &mut n.limit
            && !self.limit(l)
        {
            return false;
        }
        self.0.leave(PNode::Show(n))
    }

    /// `WithClause.Accept` (the clause itself is a plain node for the preprocessor).
    // glue: AST walk (Go Accept)
    fn with(&mut self, with: &mut Arc<WithClause>) -> bool {
        if self.0.enter(PNode::Other) {
            return self.0.leave(PNode::Other);
        }
        let Some(with) = Arc::get_mut(with) else {
            self.0.err =
                Some(ErrInternal.gen_with_stack("shared WithClause during preprocess", vec![]));
            return false;
        };
        for cte in &mut with.ctes {
            if self.0.enter(PNode::Cte(cte)) {
                if !self.0.leave(PNode::Cte(cte)) {
                    return false;
                }
                continue;
            }
            if !self.expr(&mut cte.query) {
                return false;
            }
            if !self.0.leave(PNode::Cte(cte)) {
                return false;
            }
        }
        self.0.leave(PNode::Other)
    }

    /// A node the preprocessor does not look at (Go's `default` arm of `Enter`, which clears
    /// `parentIsJoin`) with `children` inside.
    // glue: AST walk (Go Accept)
    fn other(&mut self, children: impl FnOnce(&mut Self) -> bool) -> bool {
        if self.0.enter(PNode::Other) {
            return self.0.leave(PNode::Other);
        }
        if !children(self) {
            return false;
        }
        self.0.leave(PNode::Other)
    }

    /// `OrderByClause.Accept` / `GroupByClause` items: each `ByItem` node with its expression.
    // glue: AST walk (Go Accept)
    fn by_items(&mut self, items: &mut [ast::ByItem]) -> bool {
        for item in items {
            if !self.other(|w| w.expr(&mut item.expr)) {
                return false;
            }
        }
        true
    }

    /// `Limit.Accept`.
    // glue: AST walk (Go Accept)
    fn limit(&mut self, l: &mut ast::Limit) -> bool {
        self.other(|w| {
            if !w.expr(&mut l.count) {
                return false;
            }
            if let Some(off) = &mut l.offset {
                return w.expr(off);
            }
            true
        })
    }

    /// `WindowSpec.Accept`: PartitionBy, OrderBy, Frame.
    // glue: AST walk (Go Accept)
    fn window_spec(&mut self, spec: &mut ast::WindowSpec) -> bool {
        self.other(|w| {
            if let Some(p) = &mut spec.partition_by
                && !w.other(|w| w.by_items(&mut p.items))
            {
                return false;
            }
            if let Some(o) = &mut spec.order_by
                && !w.other(|w| w.by_items(&mut o.items))
            {
                return false;
            }
            if spec.frame.is_some() && !w.other(|_| true) {
                return false;
            }
            true
        })
    }

    /// `SelectStmt.Accept`.
    // glue: AST walk (Go Accept)
    fn select(&mut self, n: &mut SelectStmt) -> bool {
        if self.0.enter(PNode::Select(n)) {
            return self.0.leave(PNode::Select(n));
        }
        if let Some(with) = &mut n.with
            && !self.with(with)
        {
            return false;
        }
        // TableHints: leaves for the preprocessor (parsed in AST; planner wiring in Step 3 of #832).
        for _ in &n.table_hints {
            if !self.other(|_| true) {
                return false;
            }
        }
        let fields = &mut n.fields.fields;
        if !self.other(|w| {
            for f in fields.iter_mut() {
                if !w.other(|w| f.expr.as_mut().is_none_or(|e| w.expr(e))) {
                    return false;
                }
            }
            true
        }) {
            return false;
        }
        if let Some(from) = &mut n.from
            && !self.other(|w| w.join(&mut from.table_refs))
        {
            return false;
        }
        if let Some(w) = &mut n.where_
            && !self.expr(w)
        {
            return false;
        }
        if let Some(g) = &mut n.group_by {
            if !self.0.enter(PNode::GroupBy(g)) && !self.by_items(&mut g.items) {
                return false;
            }
            if !self.0.leave(PNode::GroupBy(g)) {
                return false;
            }
        }
        if let Some(h) = &mut n.having
            && !self.other(|w| w.expr(&mut h.expr))
        {
            return false;
        }
        for list in &mut n.lists {
            if !self.other(|w| list.values.iter_mut().all(|v| w.expr(v))) {
                return false;
            }
        }
        for spec in &mut n.window_specs {
            if !self.window_spec(spec) {
                return false;
            }
        }
        if let Some(o) = &mut n.order_by
            && !self.other(|w| w.by_items(&mut o.items))
        {
            return false;
        }
        if let Some(l) = &mut n.limit
            && !self.limit(l)
        {
            return false;
        }
        if let Some(lock) = &mut n.lock_info {
            for t in &mut lock.tables {
                if !self.table_name(t) {
                    return false;
                }
            }
        }
        self.0.leave(PNode::Select(n))
    }

    /// `SetOprStmt.Accept`.
    // glue: AST walk (Go Accept)
    fn set_opr(&mut self, n: &mut SetOprStmt) -> bool {
        if self.0.enter(PNode::SetOpr(n)) {
            return self.0.leave(PNode::SetOpr(n));
        }
        if let Some(with) = &mut n.with
            && !self.with(with)
        {
            return false;
        }
        if !self.set_opr_list(&mut n.select_list) {
            return false;
        }
        if let Some(o) = &mut n.order_by
            && !self.other(|w| w.by_items(&mut o.items))
        {
            return false;
        }
        if let Some(l) = &mut n.limit
            && !self.limit(l)
        {
            return false;
        }
        self.0.leave(PNode::SetOpr(n))
    }

    /// `SetOprSelectList.Accept`.
    // glue: AST walk (Go Accept)
    fn set_opr_list(&mut self, n: &mut SetOprSelectList) -> bool {
        fn detach_shared_with(
            nodes: &mut [SetOprNode],
            target: &Arc<WithClause>,
        ) -> Vec<Vec<usize>> {
            fn rec(
                nodes: &mut [SetOprNode],
                target: &Arc<WithClause>,
                path: &mut Vec<usize>,
                out: &mut Vec<Vec<usize>>,
            ) {
                for (i, node) in nodes.iter_mut().enumerate() {
                    path.push(i);
                    match node {
                        SetOprNode::Select(sel) => {
                            if sel.with.as_ref().is_some_and(|sw| Arc::ptr_eq(sw, target)) {
                                sel.with = None;
                                out.push(path.clone());
                            }
                        }
                        SetOprNode::List(sub) => {
                            if sub.with.as_ref().is_some_and(|sw| Arc::ptr_eq(sw, target)) {
                                sub.with = None;
                                out.push(path.clone());
                            }
                            rec(&mut sub.selects, target, path, out);
                        }
                        SetOprNode::Unported(_) => {}
                    }
                    path.pop();
                }
            }
            let mut out = Vec::new();
            rec(nodes, target, &mut Vec::new(), &mut out);
            out
        }
        fn reattach_shared_with(
            nodes: &mut [SetOprNode],
            paths: &[Vec<usize>],
            w: &Arc<WithClause>,
        ) {
            for path in paths {
                let mut cur = &mut *nodes;
                for (depth, &idx) in path.iter().enumerate() {
                    let is_last = depth + 1 == path.len();
                    match &mut cur[idx] {
                        SetOprNode::Select(sel) if is_last => {
                            sel.with = Some(Arc::clone(w));
                            break;
                        }
                        SetOprNode::List(sub) if is_last => {
                            sub.with = Some(Arc::clone(w));
                            break;
                        }
                        SetOprNode::List(sub) => {
                            cur = &mut sub.selects;
                        }
                        _ => break,
                    }
                }
            }
        }
        fn get_with_at(nodes: &[SetOprNode], path: &[usize]) -> Option<Arc<WithClause>> {
            let mut cur = nodes;
            for (depth, &idx) in path.iter().enumerate() {
                let is_last = depth + 1 == path.len();
                match &cur[idx] {
                    SetOprNode::Select(sel) if is_last => {
                        return sel.with.as_ref().map(Arc::clone);
                    }
                    SetOprNode::List(sub) if is_last => {
                        return sub.with.as_ref().map(Arc::clone);
                    }
                    SetOprNode::List(sub) => cur = &sub.selects,
                    _ => return None,
                }
            }
            None
        }

        if self.0.enter(PNode::SetOprList(n)) {
            return self.0.leave(PNode::SetOprList(n));
        }
        let mut restore_from: Option<Result<Vec<usize>, Arc<WithClause>>> = None;
        if let Some(mut with) = n.with.take() {
            let shared_paths = detach_shared_with(&mut n.selects, &with);
            let ok = self.with(&mut with);
            reattach_shared_with(&mut n.selects, &shared_paths, &with);
            if !ok {
                n.with = Some(with);
                return false;
            }
            if let Some(first) = shared_paths.first() {
                drop(with);
                restore_from = Some(Ok(first.clone()));
            } else {
                restore_from = Some(Err(with));
            }
        }
        let mut ok = true;
        for sel in &mut n.selects {
            let sel_ok = match sel {
                SetOprNode::Select(s) => self.select(s),
                SetOprNode::List(l) => self.set_opr_list(l),
                SetOprNode::Unported(_) => true,
            };
            if !sel_ok {
                ok = false;
                break;
            }
        }
        if let Some(r) = restore_from {
            n.with = match r {
                Ok(path) => get_with_at(&n.selects, &path),
                Err(w) => Some(w),
            };
        }
        if !ok {
            return false;
        }
        if let Some(o) = &mut n.order_by
            && !self.other(|w| w.by_items(&mut o.items))
        {
            return false;
        }
        if let Some(l) = &mut n.limit
            && !self.limit(l)
        {
            return false;
        }
        self.0.leave(PNode::SetOprList(n))
    }

    /// `ResultSetNode.Accept`.
    // glue: AST walk (Go Accept)
    fn result_set(&mut self, n: &mut ResultSetNode) -> bool {
        match n {
            ResultSetNode::TableName(t) => self.table_name(t),
            ResultSetNode::TableSource(ts) => {
                if self.0.enter(PNode::TableSource(ts)) {
                    return self.0.leave(PNode::TableSource(ts));
                }
                if !self.result_set(&mut ts.source) {
                    return false;
                }
                self.0.leave(PNode::TableSource(ts))
            }
            ResultSetNode::Join(j) => self.join(j),
            ResultSetNode::Select(s) => self.select(s),
            ResultSetNode::SetOpr(s) => self.set_opr(s),
            ResultSetNode::Unported(_) => true,
        }
    }

    /// `Join.Accept`.
    // glue: AST walk (Go Accept)
    fn join(&mut self, n: &mut Join) -> bool {
        if self.0.enter(PNode::Join(n)) {
            return self.0.leave(PNode::Join(n));
        }
        if let Some(l) = &mut n.left
            && !self.result_set(l)
        {
            return false;
        }
        if let Some(r) = &mut n.right
            && !self.result_set(r)
        {
            return false;
        }
        if let Some(on) = &mut n.on
            && !self.other(|w| w.expr(&mut on.expr))
        {
            return false;
        }
        for _ in &n.using {
            if !self.other(|_| true) {
                return false;
            }
        }
        self.0.leave(PNode::Join(n))
    }

    /// `TableName.Accept`.
    // glue: AST walk (Go Accept)
    fn table_name(&mut self, n: &mut TableName) -> bool {
        if self.0.enter(PNode::TableName(n)) {
            return self.0.leave(PNode::TableName(n));
        }
        if let Some(ts) = &mut n.table_sample {
            // `TableSample.Accept`: Expr, then RepeatableSeed.
            let ok = self.other(|w| {
                if let Some(e) = &mut ts.expr
                    && !w.expr(e)
                {
                    return false;
                }
                if let Some(e) = &mut ts.repeatable_seed
                    && !w.expr(e)
                {
                    return false;
                }
                true
            });
            if !ok {
                return false;
            }
        }
        if let Some(as_of) = &mut n.as_of {
            // Go treats the AsOfClause's ok as skipChildren and leaves either way.
            let _ = self.other(|w| w.expr(&mut as_of.ts_expr));
        }
        self.0.leave(PNode::TableName(n))
    }

    /// `ExprNode.Accept`: the children in the order of the Go nodes' fields.
    // glue: AST walk (Go Accept)
    fn expr(&mut self, e: &mut Expr) -> bool {
        macro_rules! leaf {
            ($node:expr) => {{
                if self.0.enter($node) {
                    return self.0.leave($node);
                }
                self.0.leave($node)
            }};
        }
        macro_rules! children {
            ($($child:expr),*) => {{
                if self.0.enter(PNode::Other) {
                    return self.0.leave(PNode::Other);
                }
                $(if !self.expr($child) { return false; })*
                self.0.leave(PNode::Other)
            }};
        }
        match e {
            Expr::ParamMarker(_) => leaf!(PNode::ParamMarker),
            Expr::FuncCast(c) => {
                if self.0.enter(PNode::FuncCast(c)) {
                    return self.0.leave(PNode::FuncCast(c));
                }
                if !self.expr(&mut c.expr) {
                    return false;
                }
                self.0.leave(PNode::FuncCast(c))
            }
            Expr::FuncCall(f) => {
                if self.0.enter(PNode::FuncCall(f)) {
                    return self.0.leave(PNode::FuncCall(f));
                }
                for a in &mut f.args {
                    if !self.expr(a) {
                        return false;
                    }
                }
                self.0.leave(PNode::FuncCall(f))
            }
            Expr::Variable(v) => {
                if self.0.enter(PNode::Variable(v)) {
                    return self.0.leave(PNode::Variable(v));
                }
                if let Some(val) = &mut v.value
                    && !self.expr(val)
                {
                    return false;
                }
                self.0.leave(PNode::Variable(v))
            }
            Expr::Subquery(s) => {
                if self.0.enter(PNode::Subquery) {
                    return self.0.leave(PNode::Subquery);
                }
                if !self.result_set(&mut s.query) {
                    return false;
                }
                self.0.leave(PNode::Subquery)
            }
            Expr::Binary(b) => children!(&mut b.l, &mut b.r),
            Expr::Unary(u) => children!(&mut u.v),
            Expr::Paren(p) => children!(p),
            Expr::IsNull(x) => children!(&mut x.expr),
            Expr::IsTruth(x) => children!(&mut x.expr),
            Expr::Between(x) => children!(&mut x.expr, &mut x.left, &mut x.right),
            Expr::Exists(x) => children!(&mut x.sel),
            Expr::CompareSubquery(x) => children!(&mut x.l, &mut x.r),
            Expr::PatternIn(x) => {
                if self.0.enter(PNode::Other) {
                    return self.0.leave(PNode::Other);
                }
                if !self.expr(&mut x.expr) {
                    return false;
                }
                for v in &mut x.list {
                    if !self.expr(v) {
                        return false;
                    }
                }
                if let Some(s) = &mut x.sel
                    && !self.expr(s)
                {
                    return false;
                }
                self.0.leave(PNode::Other)
            }
            Expr::Row(r) => {
                if self.0.enter(PNode::Other) {
                    return self.0.leave(PNode::Other);
                }
                for v in &mut r.values {
                    if !self.expr(v) {
                        return false;
                    }
                }
                self.0.leave(PNode::Other)
            }
            Expr::Aggregate(a) => {
                if self.0.enter(PNode::Other) {
                    return self.0.leave(PNode::Other);
                }
                for v in &mut a.args {
                    if !self.expr(v) {
                        return false;
                    }
                }
                if let Some(o) = &mut a.order
                    && !self.other(|w| w.by_items(&mut o.items))
                {
                    return false;
                }
                self.0.leave(PNode::Other)
            }
            Expr::Case(c) => {
                if self.0.enter(PNode::Other) {
                    return self.0.leave(PNode::Other);
                }
                if let Some(v) = &mut c.value
                    && !self.expr(v)
                {
                    return false;
                }
                for w in &mut c.when_clauses {
                    if !self.expr(&mut w.expr) || !self.expr(&mut w.result) {
                        return false;
                    }
                }
                if let Some(v) = &mut c.else_clause
                    && !self.expr(v)
                {
                    return false;
                }
                self.0.leave(PNode::Other)
            }
            // ColumnNameExpr and its ColumnName.
            Expr::Column(_) | Expr::Values(_) => self.other(|w| w.other(|_| true)),
            Expr::PatternLike(x) => children!(&mut x.expr, &mut x.pattern),
            Expr::PatternRegexp(x) => children!(&mut x.expr, &mut x.pattern),
            Expr::SetCollation(x) => children!(&mut x.expr),
            Expr::Window(x) => {
                let (args, spec) = (&mut x.args, &mut x.spec);
                self.other(|w| args.iter_mut().all(|a| w.expr(a)) && w.window_spec(spec))
            }
            Expr::Default(x) => {
                let has_name = x.name.is_some();
                self.other(|w| !has_name || w.other(|_| true))
            }
            Expr::MatchAgainst(x) => {
                let (cols, against) = (x.column_names.len(), &mut x.against);
                self.other(|w| (0..cols).all(|_| w.other(|_| true)) && w.expr(against))
            }
            // TableNameExpr (sequence functions): its TableName is resolved like any other.
            Expr::TableName(t) => self.other(|w| w.table_name(t)),
            _ => leaf!(PNode::Other),
        }
    }
}

/// The stale read processor calls one `Preprocess` run over a statement makes (D05.4 stale
/// read spec §2.7), for the session to evaluate their inputs before it.
pub enum StaleReadCallSites<'a> {
    /// The `OnSelectTable` calls, in the walk's order, on the table name nodes of the
    /// statement the walk visits (not a copy: the processor checks the nodes).
    SelectTables(Vec<&'a TableName>),
    /// The `OnExecutePreparedStmt(prepared.SnapshotTSEvaluator)` call of an `EXECUTE`, with its
    /// prepared statement.
    ExecutePrepared(PlanCacheStmtRef),
}

/// The processor calls of `Preprocess` over `stmt`: the table names on which
/// `handleTableName` reaches `staleReadProcessor.OnSelectTable` (a `SELECT` part of the
/// statement, not a CTE reference; the walk stops at a table name without a database when
/// there is no current database, `ErrNoDB`), or the `EXECUTE`'s `OnExecutePreparedStmt`
/// (none when its prepared statement is not found: `resolveExecuteStmt` stops there). The
/// nodes are visited in the walker's order ([`Walker`]) with the state `handleTableName`
/// reads (`stmtTp`, `cteCanUsed`); errors the walk meets on other nodes are not followed
/// (spec §2.7 item 4). `inCreateOrDropTable` / `inRepairTable` are never set by the walker's
/// statements.
// glue: D05.4 stale read spec §2.7 (the processor calls of a Preprocess run)
pub fn stale_read_call_sites<'a>(vars: &SessionVars, stmt: &'a Stmt) -> StaleReadCallSites<'a> {
    let mut c = CallSiteCollector::new(vars, false);
    c.stmt(stmt);
    match c.execute {
        Some(prepared) => StaleReadCallSites::ExecutePrepared(prepared),
        None => StaleReadCallSites::SelectTables(c.tables),
    }
}

/// The `AS OF` clause a prepared statement's
/// [`StalenessTSEvaluator::AsOf`] evaluator refers to: the one of the table name of its
/// `OnSelectTable` call with `table_ordinal` in `PREPARE`'s walk of `stmt` (the prepared AST).
/// Go's closure holds that table name; the Rust evaluator holds its ordinal. `PREPARE`'s walk
/// did not stop before it, so the current database (which may have changed since) does not
/// stop this one either.
// glue: the table name a StalenessTSEvaluator closure captures (D05.4 stale read spec §2.7)
pub fn prepared_stale_read_as_of<'a>(
    vars: &SessionVars,
    stmt: &'a Stmt,
    table_ordinal: usize,
) -> Option<&'a ast::AsOfClause> {
    let mut c = CallSiteCollector::new(vars, true);
    c.stmt(stmt);
    c.tables
        .get(table_ordinal)
        .and_then(|tn| tn.as_of.as_deref())
}

/// The read-only walk of [`stale_read_call_sites`]: the node order of [`Walker`], keeping only
/// the state `handleTableName` reads before `OnSelectTable`.
struct CallSiteCollector<'a, 'v> {
    vars: &'v SessionVars,
    stmt_tp: u8,
    cte_can_used: Vec<String>,
    cte_before_offset: Vec<usize>,
    tables: Vec<&'a TableName>,
    execute: Option<PlanCacheStmtRef>,
    /// The walk stopped (`p.err` of `handleTableName` / `resolveExecuteStmt`).
    stopped: bool,
    /// A table name without a database does not stop the walk ([`prepared_stale_read_as_of`]).
    ignore_no_db: bool,
}

impl<'a, 'v> CallSiteCollector<'a, 'v> {
    // glue: constructor
    fn new(vars: &'v SessionVars, ignore_no_db: bool) -> Self {
        CallSiteCollector {
            vars,
            stmt_tp: TYPE_INVALID,
            cte_can_used: Vec::new(),
            cte_before_offset: Vec::new(),
            tables: Vec::new(),
            execute: None,
            stopped: false,
            ignore_no_db,
        }
    }
}

impl<'a> CallSiteCollector<'a, '_> {
    // glue: Walker::stmt
    fn stmt(&mut self, s: &'a Stmt) {
        match s {
            Stmt::Select(sel) => self.select(sel),
            Stmt::SetOpr(set_opr) => self.set_opr(set_opr),
            Stmt::Execute(exec) => {
                self.stmt_tp = TYPE_EXECUTE;
                match get_prepared_stmt(exec, self.vars) {
                    Ok(prepared) => self.execute = Some(prepared),
                    Err(_) => self.stopped = true,
                }
            }
            Stmt::Prepare(prep) => {
                if let Some(v) = prep.sql_var.as_ref().and_then(|v| v.value.as_ref()) {
                    self.expr(v);
                }
            }
            Stmt::Explain(explain) => self.stmt(&explain.stmt),
            Stmt::ExplainFor(_) => {}
            Stmt::Do(do_stmt) => {
                for expr in &do_stmt.exprs {
                    self.expr(expr);
                }
            }
            Stmt::Trace(trace) => self.stmt(&trace.stmt),
            Stmt::Show(show) => self.show(show),
            Stmt::Set(set) => {
                for v in &set.variables {
                    self.expr(&v.value);
                }
            }
            Stmt::CreateIndex(n) => {
                self.stmt_tp = TYPE_CREATE;
                self.table_name(&n.table, false);
                for part in &n.index_part_specifications {
                    if let Some(e) = &part.expr {
                        self.expr(e);
                    }
                }
                if let Some(cond) = n.index_option.as_ref().and_then(|o| o.condition.as_ref()) {
                    self.expr(cond);
                }
            }
            Stmt::DropIndex(n) => self.table_name(&n.table, false),
            Stmt::Admin(n) => {
                if let Some(w) = &n.where_ {
                    self.expr(w);
                }
            }
            _ => {}
        }
    }

    // glue: Walker::show (Enter's resolveShowStmt fills the table's database from DBName)
    fn show(&mut self, n: &'a ast::ShowStmt) {
        self.stmt_tp = TYPE_SHOW;
        if let Some(t) = &n.table {
            self.table_name(t, !n.db_name.is_empty());
        }
        if let Some(p) = &n.pattern {
            self.expr(p);
        }
        if let Some(w) = &n.where_ {
            self.expr(w);
        }
        if let Some(l) = &n.limit {
            self.limit(l);
        }
    }

    // glue: Walker::with
    fn with(&mut self, with: &'a WithClause) {
        for cte in &with.ctes {
            // Enter
            self.cte_before_offset.push(self.cte_can_used.len());
            if cte.is_recursive {
                self.cte_can_used.push(cte.name.l());
            }
            self.expr(&cte.query);
            // Leave
            self.leave_scope();
            self.cte_can_used.push(cte.name.l());
        }
    }

    /// `Leave` of a CTE or a subquery: `cteCanUsed` back to its length at `Enter`.
    // glue: Preprocessor::leave (CommonTableExpression / SubqueryExpr)
    fn leave_scope(&mut self) {
        if let Some(before_offset) = self.cte_before_offset.pop() {
            self.cte_can_used.truncate(before_offset);
        }
    }

    // glue: Walker::limit
    fn limit(&mut self, l: &'a ast::Limit) {
        self.expr(&l.count);
        if let Some(off) = &l.offset {
            self.expr(off);
        }
    }

    // glue: Walker::by_items
    fn by_items(&mut self, items: &'a [ast::ByItem]) {
        for item in items {
            self.expr(&item.expr);
        }
    }

    // glue: Walker::window_spec
    fn window_spec(&mut self, spec: &'a ast::WindowSpec) {
        if let Some(p) = &spec.partition_by {
            self.by_items(&p.items);
        }
        if let Some(o) = &spec.order_by {
            self.by_items(&o.items);
        }
    }

    // glue: Walker::select
    fn select(&mut self, n: &'a SelectStmt) {
        self.stmt_tp = TYPE_SELECT;
        if let Some(with) = &n.with {
            self.with(with);
        }
        for f in &n.fields.fields {
            if let Some(e) = &f.expr {
                self.expr(e);
            }
        }
        if let Some(from) = &n.from {
            self.join(&from.table_refs);
        }
        if let Some(w) = &n.where_ {
            self.expr(w);
        }
        if let Some(g) = &n.group_by {
            self.by_items(&g.items);
        }
        if let Some(h) = &n.having {
            self.expr(&h.expr);
        }
        for list in &n.lists {
            for v in &list.values {
                self.expr(v);
            }
        }
        for spec in &n.window_specs {
            self.window_spec(spec);
        }
        if let Some(o) = &n.order_by {
            self.by_items(&o.items);
        }
        if let Some(l) = &n.limit {
            self.limit(l);
        }
        if let Some(lock) = &n.lock_info {
            for t in &lock.tables {
                self.table_name(t, false);
            }
        }
    }

    // glue: Walker::set_opr
    fn set_opr(&mut self, n: &'a SetOprStmt) {
        if let Some(with) = &n.with {
            self.with(with);
        }
        self.set_opr_list(&n.select_list);
        if let Some(o) = &n.order_by {
            self.by_items(&o.items);
        }
        if let Some(l) = &n.limit {
            self.limit(l);
        }
    }

    // glue: Walker::set_opr_list
    fn set_opr_list(&mut self, n: &'a SetOprSelectList) {
        if let Some(with) = &n.with {
            self.with(with);
        }
        for sel in &n.selects {
            match sel {
                SetOprNode::Select(s) => self.select(s),
                SetOprNode::List(l) => self.set_opr_list(l),
                SetOprNode::Unported(_) => {}
            }
        }
        if let Some(o) = &n.order_by {
            self.by_items(&o.items);
        }
        if let Some(l) = &n.limit {
            self.limit(l);
        }
    }

    // glue: Walker::result_set
    fn result_set(&mut self, n: &'a ResultSetNode) {
        match n {
            ResultSetNode::TableName(t) => self.table_name(t, false),
            ResultSetNode::TableSource(ts) => self.result_set(&ts.source),
            ResultSetNode::Join(j) => self.join(j),
            ResultSetNode::Select(s) => self.select(s),
            ResultSetNode::SetOpr(s) => self.set_opr(s),
            ResultSetNode::Unported(_) => {}
        }
    }

    // glue: Walker::join
    fn join(&mut self, n: &'a Join) {
        if let Some(l) = &n.left {
            self.result_set(l);
        }
        if let Some(r) = &n.right {
            self.result_set(r);
        }
        if let Some(on) = &n.on {
            self.expr(&on.expr);
        }
    }

    /// `TableName.Accept`: the `AS OF` expression, then `Leave` (`handleTableName`) up to
    /// `OnSelectTable`. `schema_filled`: `Enter` of a `SHOW` filled the database.
    // glue: Walker::table_name and preprocessor.handleTableName up to OnSelectTable
    fn table_name(&mut self, tn: &'a TableName, schema_filled: bool) {
        if let Some(as_of) = &tn.as_of {
            self.expr(&as_of.ts_expr);
        }
        if self.stopped {
            return;
        }
        if tn.schema.l().is_empty() && !schema_filled {
            let name = tn.name.l();
            if self.cte_can_used.contains(&name) {
                return;
            }
            if self.vars.current_db.is_empty() && !self.ignore_no_db {
                // ErrNoDB: the walk stops.
                self.stopped = true;
                return;
            }
        }
        if self.stmt_tp == TYPE_SELECT {
            self.tables.push(tn);
        }
    }

    // glue: Walker::expr
    fn expr(&mut self, e: &'a Expr) {
        if self.stopped {
            return;
        }
        match e {
            Expr::FuncCast(c) => self.expr(&c.expr),
            Expr::FuncCall(f) => {
                for a in &f.args {
                    self.expr(a);
                }
            }
            Expr::Variable(v) => {
                if let Some(val) = &v.value {
                    self.expr(val);
                }
            }
            Expr::Subquery(s) => {
                // Enter / Leave of the SubqueryExpr
                self.cte_before_offset.push(self.cte_can_used.len());
                self.result_set(&s.query);
                self.leave_scope();
            }
            Expr::Binary(b) => {
                self.expr(&b.l);
                self.expr(&b.r);
            }
            Expr::Unary(u) => self.expr(&u.v),
            Expr::Paren(p) => self.expr(p),
            Expr::IsNull(x) => self.expr(&x.expr),
            Expr::IsTruth(x) => self.expr(&x.expr),
            Expr::Between(x) => {
                self.expr(&x.expr);
                self.expr(&x.left);
                self.expr(&x.right);
            }
            Expr::Exists(x) => self.expr(&x.sel),
            Expr::CompareSubquery(x) => {
                self.expr(&x.l);
                self.expr(&x.r);
            }
            Expr::PatternIn(x) => {
                self.expr(&x.expr);
                for v in &x.list {
                    self.expr(v);
                }
                if let Some(s) = &x.sel {
                    self.expr(s);
                }
            }
            Expr::Row(r) => {
                for v in &r.values {
                    self.expr(v);
                }
            }
            Expr::Aggregate(a) => {
                for v in &a.args {
                    self.expr(v);
                }
                if let Some(o) = &a.order {
                    self.by_items(&o.items);
                }
            }
            Expr::Case(c) => {
                if let Some(v) = &c.value {
                    self.expr(v);
                }
                for w in &c.when_clauses {
                    self.expr(&w.expr);
                    self.expr(&w.result);
                }
                if let Some(v) = &c.else_clause {
                    self.expr(v);
                }
            }
            Expr::PatternLike(x) => {
                self.expr(&x.expr);
                self.expr(&x.pattern);
            }
            Expr::PatternRegexp(x) => {
                self.expr(&x.expr);
                self.expr(&x.pattern);
            }
            Expr::SetCollation(x) => self.expr(&x.expr),
            Expr::Window(x) => {
                for a in &x.args {
                    self.expr(a);
                }
                self.window_spec(&x.spec);
            }
            Expr::MatchAgainst(x) => self.expr(&x.against),
            Expr::TableName(t) => self.table_name(t, false),
            _ => {}
        }
    }
}
