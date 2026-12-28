//! go-file: pkg/planner/core/expression_rewriter.go
//!
//! The expression rewriter (D09.2 part 1, VS1-22): an AST expression (a WHERE condition, a
//! select field, an ORDER BY item) becomes a planner expression. Design: D09.2 spec §3.
//!
//! - Go walks the AST with `Accept` (`Enter`, the children, `Leave`); the Rust AST has no
//!   visitor, so [`ExpressionRewriter::visit`] recurses over the children in the order of
//!   Go's `Accept` and runs the `Enter` / `Leave` code around them. Go's `er.err` stops the
//!   walk at the next `Leave`; here the first error is returned with `?` (spec §3 item 1).
//! - `rewrite` takes the schema and output names of the plan instead of the plan (the Rust
//!   logical plans have no output names yet, spec §3 item 2).
//! - The AST-node-keyed maps (`aggMapper`, `windowMapper`, `colMapper`) key by
//!   [`ByAddr`]: the node's identity, borrowed so that a key cannot outlive its node
//!   (spec §3 item 4).
//! - Subqueries (correlated `Apply`, uncorrelated `EvalSubqueryFirstRow`, and
//!   `ExplainNonEvaledSubQuery` placeholders) are rewritten here (D09.6).

#![allow(non_upper_case_globals)]

use std::borrow::{Borrow, Cow};
use std::collections::HashMap;
use std::hash::{Hash, Hasher};
use std::marker::PhantomData;
use std::sync::Arc;

use tidb_base::Error;
use tidb_base::blocked::blocked;
use tidb_base::dbterror::plannererrors::{
    ErrAmbiguous, ErrColumnaccessDenied, ErrInvalidGroupFuncUse, ErrInvalidNumberOfArgs,
    ErrTableaccessDenied, ErrTooBigPrecision, ErrUnknownColumn, ErrViewInvalid,
    ErrWindowInvalidWindowFuncUse,
};
use tidb_base::errors::{RedactLogDisable, errorf};
use tidb_base::go_args;
use tidb_base::mysql::{
    self, NotNullFlag, SelectPriv, TypeDatetime, TypeDuration, TypeEnum, TypeJSON, TypeLongBlob,
    TypeNull, TypeSet, TypeString, TypeTiny, TypeUnspecified, TypeVarString, TypeVarchar,
    UnderScoreCharsetFlag, has_not_null_flag,
};
use tidb_chunk::Row;
use tidb_expression::aggregation::new_agg_func_desc;
use tidb_expression::builtin_cast::{
    build_cast_collation_function, build_cast_function, build_cast_function_with_check,
    wrap_with_cast_as_decimal, wrap_with_cast_as_int, wrap_with_cast_as_real,
    wrap_with_cast_as_string, wrap_with_cast_as_time,
};
use tidb_expression::builtin_compare::{
    arg_after_eq, get_accurate_cmp_type, refine_compared_constant, remove_mutable_const,
    resolve_type4_between,
};
use tidb_expression::builtin_control::infer_type4_control_funcs;
use tidb_expression::collation::{
    ASCII, Coercibility, CoercibilityExplicit, CoercibilityImplicit, CoercibilityNumeric,
    ExprCollation, Repertoire, UNICODE, check_and_derive_collation_from_exprs,
};
use tidb_expression::column::{Column, CorrelatedColumn};
use tidb_expression::column2_exprs;
use tidb_expression::constant::{
    Constant, new_null, new_one, new_signed_one, new_signed_zero, new_zero,
};
use tidb_expression::constant_fold::maybe_over_optimized4_plan_cache;
use tidb_expression::context::BuildContext;
use tidb_expression::errors::{ErrIncorrectParameterCount, ErrNotSupportedYet, ErrOperandColumns};
use tidb_expression::expression::{
    EvalState, Expr, ExprRef, compose_cnf_condition, compose_dnf_condition, expr_not_null,
    split_cnf_items,
};
use tidb_expression::function_traits::{
    DisableFoldFunctions, TryFoldFunctions, is_deferred_functions,
};
use tidb_expression::scalar_function::{
    ScalarFunction, ScalarFunctionCallBack, new_function, new_function_base, new_function_try_fold,
    new_function_with_init,
};
use tidb_expression::schema::{Schema, merge_schema, new_schema};
use tidb_expression::simple_rewriter::{
    column_name_orig_col_name, column_name_string, find_field_name,
};
use tidb_expression::util::{
    check_args_not_multi_column_row, datum_to_constant, get_func_arg, get_int_from_constant,
    get_row_len, param_marker_expression, set_expr_column_in_operand,
};
use tidb_model::TableInfo;
use tidb_parser::ast::funcs as fnames;
use tidb_parser::ast::{self, Expr as AstExpr, Op};
use tidb_parser::gocharset::{
    CharsetBin, CharsetUTF8MB4, CollationBin, ErrCollationCharsetMismatch,
};
use tidb_parser::types::{ETDatetime, ETDecimal, ETDuration, ETInt, ETReal, ETString};
use tidb_sessionctx::variable::session::SessionVars;
use tidb_types::collate::{compatible_collate, get_collation_by_name, new_collation_enabled};
use tidb_types::datum::{GoValue, new_datum, new_int_datum, new_string_datum};
use tidb_types::etc::{FieldType, op_name};
use tidb_types::field_name::{FieldName, NameSlice, empty_name};
use tidb_types::field_type::{default_type_for_value, new_field_type, set_bin_chs_cln_flag};
use tidb_types::fsp::MaxFsp;
use tidb_types::stringutil::{compile_pattern, is_exact_match};

use crate::arena::{PlanArena, PlanId};
use crate::base::{LogicalKind, LogicalPlan};
use crate::core::logical_plan_builder::append_visit_info;
use crate::core::optimizer::do_optimize_plan;
use crate::core::planbuilder::{PlanBuilder, SubQueryCtx, VisitInfo};
use crate::core::point_get_plan::value_expr_datum;
use crate::core::rule::logical_rules::{
    FlagEliminateAgg, FlagEliminateProjection, FlagJoinReOrder,
};
use crate::hint::hint::{HintFlagNoDecorrelate, HintFlagSemiJoinRewrite};
use crate::logicalop::LogicalExpand;
use crate::logicalop::{
    JoinType, LogicalAggregation, LogicalApply, LogicalJoin, LogicalProjection, LogicalTableDual,
};
use crate::planctx::PlanCtx;
use crate::util::coreusage::{
    extract_cor_columns_by_schema4_logical_plan, extract_correlated_cols4_logical_plan,
};

/// An AST node as the key of Go's pointer-keyed maps (spec §3 item 4): equal and hashed by
/// the node's address, and holding a borrow of the node, so that the borrow checker keeps
/// every keyed node alive as long as the map (Go's map holds the pointer, which keeps the
/// node alive). A key therefore never meets a later node allocated at a freed node's
/// address. Lookups pass the address of a live node ([`node_addr`]).
pub struct ByAddr<'a, T> {
    addr: usize,
    _node: PhantomData<&'a T>,
}

impl<'a, T> ByAddr<'a, T> {
    /// The key of `node`.
    // glue: Go map keyed by an AST node pointer
    pub fn new(node: &'a T) -> ByAddr<'a, T> {
        ByAddr {
            addr: node_addr(node),
            _node: PhantomData,
        }
    }
}

impl<T> Clone for ByAddr<'_, T> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<T> Copy for ByAddr<'_, T> {}

impl<T> PartialEq for ByAddr<'_, T> {
    // glue: pointer equality of Go map keys
    fn eq(&self, other: &Self) -> bool {
        self.addr == other.addr
    }
}

impl<T> Eq for ByAddr<'_, T> {}

impl<T> Hash for ByAddr<'_, T> {
    // glue: pointer hash of Go map keys (the same as the address's, see `Borrow`)
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.addr.hash(state);
    }
}

impl<T> Borrow<usize> for ByAddr<'_, T> {
    // glue: lookup of a Go map key by the address of a live node
    fn borrow(&self) -> &usize {
        &self.addr
    }
}

impl<T> std::fmt::Debug for ByAddr<'_, T> {
    // glue: Debug of a map key
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "ByAddr({:#x})", self.addr)
    }
}

/// The address of a live AST node: looks a [`ByAddr`] key up.
// glue: Go map keyed by an AST node pointer
pub fn node_addr<T>(n: &T) -> usize {
    n as *const T as usize
}

/// `map[*ast.AggregateFuncExpr]int`: the offset of each aggregate in the plan's schema.
pub type AggMapper<'a> = HashMap<ByAddr<'a, ast::AggregateFuncExpr>, isize>;
/// `map[*ast.WindowFuncExpr]int`.
pub type WindowMapper<'a> = HashMap<ByAddr<'a, ast::WindowFuncExpr>, isize>;

/// clauseCode (planbuilder.go): which part of the query is being processed.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum ClauseCode {
    #[default]
    UnknowClause,
    FieldList,
    HavingClause,
    OnClause,
    OrderByClause,
    WhereClause,
    GroupByClause,
    ShowStatement,
    GlobalOrderByClause,
    ExpressionClause,
    WindowOrderByClause,
    PartitionByClause,
}

/// clauseMsg (planbuilder.go).
// glue: the clauseMsg map
pub fn clause_msg(c: ClauseCode) -> &'static str {
    match c {
        ClauseCode::UnknowClause => "",
        ClauseCode::FieldList => "field list",
        ClauseCode::HavingClause => "having clause",
        ClauseCode::OnClause => "on clause",
        ClauseCode::OrderByClause => "order clause",
        ClauseCode::WhereClause => "where clause",
        ClauseCode::GroupByClause => "group statement",
        ClauseCode::ShowStatement => "show statement",
        ClauseCode::GlobalOrderByClause => "global ORDER clause",
        ClauseCode::ExpressionClause => "expression",
        ClauseCode::WindowOrderByClause => "window order by",
        ClauseCode::PartitionByClause => "window partition by",
    }
}

/// checkSelectColumnPrivOption (planbuilder.go).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum CheckSelectColumnPrivOption {
    #[default]
    NoCheckOption,
    ReportColumnErrOption,
    /// Same `1143` column-privilege check as `ReportColumnErrOption`, but marks appended
    /// `VisitInfo` entries `table_read_check_only = true` so `get_db_table_info` skips them.
    /// Used by `rewrite_gby_exprs` (where ruling R29 adds column-privilege checking that Go v8.5.8
    /// omitted) so `StmtCtx.Tables` / `statements_summary.TABLE_NAMES` preserves Go's visit order.
    ReportColumnErrCheckOnlyOption,
    ReportTableErrOption,
}

/// A visited column for the lazy privilege check (Go builds an `*ast.ColumnName`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct VisitedColumn {
    /// Schema.L.
    pub schema: String,
    /// Table.L.
    pub table: String,
    /// Name.L.
    pub name: String,
}

/// The plan a rewrite resolves names against: Go's `p` (its `Schema()` and `OutputNames()`,
/// and the plan itself for `findFieldNameFromNaturalUsingJoin`). spec §3 item 2.
#[derive(Clone, Copy)]
pub struct RewritePlan<'a> {
    /// The plan, when the caller has one in the arena (Go's fake TableDual has none).
    pub id: Option<PlanId>,
    /// The arena of `id`.
    pub arena: Option<&'a PlanArena>,
    /// `p.Schema()`.
    pub schema: &'a Schema,
    /// `p.OutputNames()`.
    pub names: &'a [Arc<FieldName>],
}

/// An AST expression reference passed to [`ExpressionRewriter`]: either directly borrowing
/// from the statement's AST (`'ast`, so subqueries can invoke `PlanBuilder::build_result_set_node`)
/// or a locally synthesized expression (e.g. a wildcard-expanded column name, which never
/// contains subqueries).
#[derive(Clone, Copy)]
pub enum VisitExpr<'a, 'ast> {
    Ast(&'ast AstExpr),
    Local(&'a AstExpr),
}

impl<'a, 'ast> VisitExpr<'a, 'ast> {
    #[inline]
    pub fn as_expr(&self) -> &AstExpr {
        match self {
            VisitExpr::Ast(e) => e,
            VisitExpr::Local(e) => e,
        }
    }
}

/// exprRewriterPlanCtx.
///
/// `insertPlan` (INSERT ... ON DUPLICATE KEY UPDATE) is not here: its branch is a stub
/// (spec §4).
pub struct ExprRewriterPlanCtx<'b, 's, 'ast> {
    /// plan (see [`RewritePlan`]). Updated in place when subqueries wrap the outer plan.
    pub plan: Option<PlanId>,
    /// builder.
    pub builder: &'b mut PlanBuilder<'ast>,
    /// Full planning context (`PlanCtx`) when rewriting inside `PlanBuilder` (gives mutable
    /// access to `arena`, `vars`, `expr_ctx`, and `eval_subquery_first_row`).
    pub pctx: Option<&'b mut PlanCtx<'s>>,
    /// Fallback session variables when called without a full `PlanCtx`.
    pub vars: Option<&'b mut SessionVars>,
    /// curClause tracks which part of the query is being processed
    pub cur_clause: ClauseCode,
    /// aggrMap.
    pub aggr_map: Option<&'b AggMapper<'b>>,
    /// windowMap.
    pub window_map: Option<&'b WindowMapper<'b>>,
    /// colNamesForLazilyPrivilegeCheck pre-collects the visited columns during rewriting, These columns
    /// will be added to PlanBuilder.visitInfo, and be later checked in CheckPrivilege after building plan.
    pub col_names_for_lazily_privilege_check: Vec<VisitedColumn>,
    /// rollExpand: the current block's ROLLUP Expand (`LogicalExpand` in the arena) when the
    /// rewriter was made (`b.currentBlockExpand`).
    pub roll_expand: Option<PlanId>,
}

impl<'b, 's, 'ast> ExprRewriterPlanCtx<'b, 's, 'ast> {
    fn vars_mut(&mut self) -> Option<&mut SessionVars> {
        if let Some(pctx) = self.pctx.as_mut() {
            Some(&mut *pctx.vars)
        } else {
            self.vars.as_deref_mut()
        }
    }

    fn arena(&self) -> Option<&PlanArena> {
        self.pctx.as_ref().map(|c| &c.arena)
    }
}

/// `map[*ast.ColumnNameExpr]ast.ExprNode`: local AST column-alias replacements for an
/// immutable AST (`havingWindowAndOrderbyExprResolver.Leave` inside aggregates, and
/// `gbyResolver` for `GROUP BY` aliases/positions, D09.4 spec §4.3).
pub type ColReplacements<'a, 'ast> = HashMap<ByAddr<'a, ast::ColumnName>, VisitExpr<'a, 'ast>>;

/// Compact O(1) lookup index for `Schema::column_index` on wide schemas (`rs-native-opt`).
///
/// Matches Go `Schema.ColumnIndex` (`crates/expression/src/schema.rs:column_index`):
/// the first non-prefix column wins; when every occurrence of a `unique_id` is a prefix
/// column, the last prefix column wins.
// glue: O(1) unique_id -> index map matching Schema::column_index (rs-native-opt)
pub(crate) fn build_col_uid_index(cols: &[Arc<Column>]) -> HashMap<i64, usize> {
    let mut m = HashMap::with_capacity(cols.len());
    for (i, c) in cols.iter().enumerate() {
        match m.entry(c.unique_id) {
            std::collections::hash_map::Entry::Vacant(e) => {
                e.insert(i);
            }
            std::collections::hash_map::Entry::Occupied(mut e) => {
                if cols[*e.get()].is_prefix {
                    e.insert(i);
                }
            }
        }
    }
    m
}

/// Compact O(1) lookup index for `find_field_name` on wide schemas (`rs-native-opt`).
///
/// Mirrors `tidb_expression::simple_rewriter::find_field_name` semantics identically,
/// including duplicate/redundant column resolution and ambiguity errors.
// glue: O(1) field-name lookup index for wide-table projection rewrites (rs-native-opt)
pub(crate) struct FieldNameIndex {
    by_col: HashMap<String, FieldNameSlot>,
}

enum FieldNameSlot {
    One(usize),
    Many(Vec<usize>),
}

/// Returns `s` borrowed when empty or already lowercase ASCII, avoiding heap allocations on
/// `ast::CIStr` comparisons (`rs-native-opt`).
// glue: zero-alloc ASCII lowercase helper for FieldNameIndex lookups (rs-native-opt)
#[inline]
fn to_lower_cow(s: &str) -> Cow<'_, str> {
    if s.bytes().all(|b| b.is_ascii() && !b.is_ascii_uppercase()) {
        Cow::Borrowed(s)
    } else {
        Cow::Owned(s.to_lowercase())
    }
}

impl FieldNameIndex {
    pub(crate) fn build(names: &[Arc<FieldName>]) -> Self {
        let mut by_col: HashMap<String, FieldNameSlot> = HashMap::with_capacity(names.len());
        for (i, name) in names.iter().enumerate() {
            if name.not_explicit_usable {
                continue;
            }
            match by_col.get_mut(&name.col_name.l) {
                None => {
                    by_col.insert(name.col_name.l.clone(), FieldNameSlot::One(i));
                }
                Some(FieldNameSlot::One(prev)) => {
                    let prev_idx = *prev;
                    *by_col.get_mut(&name.col_name.l).expect("just matched") =
                        FieldNameSlot::Many(vec![prev_idx, i]);
                }
                Some(FieldNameSlot::Many(v)) => {
                    v.push(i);
                }
            }
        }
        Self { by_col }
    }

    pub(crate) fn find(
        &self,
        names: &[Arc<FieldName>],
        ast_col: &ast::ColumnName,
    ) -> Result<isize, Error> {
        let col_name = to_lower_cow(&ast_col.name.o);
        let Some(slot) = self.by_col.get(col_name.as_ref()) else {
            return Ok(-1);
        };
        let db_name = to_lower_cow(&ast_col.schema.o);
        let tbl_name = to_lower_cow(&ast_col.table.o);
        match slot {
            FieldNameSlot::One(i) => {
                let name = &names[*i];
                if (db_name.is_empty() || db_name.as_ref() == name.db_name.l)
                    && (tbl_name.is_empty() || tbl_name.as_ref() == name.tbl_name.l)
                {
                    Ok(*i as isize)
                } else {
                    Ok(-1)
                }
            }
            FieldNameSlot::Many(indices) => {
                let mut idx: isize = -1;
                for &i in indices {
                    let name = &names[i];
                    if (db_name.is_empty() || db_name.as_ref() == name.db_name.l)
                        && (tbl_name.is_empty() || tbl_name.as_ref() == name.tbl_name.l)
                    {
                        if idx != -1 {
                            if names[idx as usize].redundant || name.redundant {
                                if !name.redundant {
                                    idx = i as isize;
                                }
                                continue;
                            }
                            return Err(ErrAmbiguous.gen_with_stack_by_args(go_args![
                                ast_col.name.o.clone(),
                                clause_msg(ClauseCode::FieldList)
                            ]));
                        }
                        idx = i as isize;
                    }
                }
                Ok(idx)
            }
        }
    }
}

/// expressionRewriter.
///
/// `ctx` (`context.Context`) is not needed; `preprocess` is the hook of
/// `rewriteWithPreprocess` (a closure over the AST, D09.4's resolver passes it).
pub struct ExpressionRewriter<'a, 'b, 's, 'ast> {
    ctx_stack: Vec<ExprRef>,
    ctx_name_stk: Vec<Arc<FieldName>>,
    schema: Option<Cow<'a, Schema>>,
    names: Option<Cow<'a, [Arc<FieldName>]>>,
    /// Initial plan in `plan_ctx.pctx.arena` when `schema`/`names` are borrowed lazily (zero
    /// per-field `Vec<Arc<Column>>` / `Vec<Arc<FieldName>>` cloning in `build_projection`).
    source_plan: Option<PlanId>,
    /// Optional O(1) lookup index over `names_ref()` for wide-table `build_projection`.
    name_index: Option<&'a FieldNameIndex>,
    /// Optional read-only arena reference for legacy callers without `pctx`.
    readonly_arena: Option<&'a PlanArena>,

    sctx: &'a dyn BuildContext,

    /// asScalar indicates the return value must be a scalar value.
    /// NOTE: This value can be changed during expression rewritten.
    as_scalar: bool,
    /// allowBuildCastArray indicates whether allow cast(... as ... array).
    allow_build_cast_array: bool,
    /// sourceTable is only used to build simple expression without all columns from a single table
    source_table: Option<&'a TableInfo>,

    /// disableFoldCounter controls fold-disabled scope. If > 0, rewriter will NOT do constant folding.
    /// Typically, during visiting AST, while entering the scope(disable), the counter will +1; while
    /// leaving the scope(enable again), the counter will -1.
    /// NOTE: This value can be changed during expression rewritten.
    disable_fold_counter: i32,
    try_fold_counter: i32,

    /// Optional local column-alias replacement table for immutable ASTs (D09.4 spec §4.3).
    col_replacements: Option<&'a ColReplacements<'a, 'ast>>,

    plan_ctx: Option<ExprRewriterPlanCtx<'b, 's, 'ast>>,
}

/// The plan builder's state the rewriter reads (Go reads `b.*` through `planCtx.builder`).
impl<'ast> PlanBuilder<'ast> {
    /// rewrite function rewrites ast expr to expression.Expression (plan-mutating path with
    /// full `PlanCtx`, supporting subqueries).
    // go: PlanBuilder.rewrite L1 [M-PLAN, M-CTX]
    pub fn rewrite_in_plan(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        expr_node: VisitExpr<'_, 'ast>,
        p: PlanId,
        agg_mapper: Option<&AggMapper<'_>>,
        as_scalar: bool,
    ) -> Result<(Option<ExprRef>, PlanId), Error> {
        self.rewrite_with_preprocess_in_plan(ctx, expr_node, p, agg_mapper, None, None, as_scalar)
    }

    /// rewriteWithPreprocess (plan-mutating path with full `PlanCtx`, supporting subqueries
    /// and local immutable-AST column-alias replacements).
    // go: PlanBuilder.rewriteWithPreprocess L2 (no preprocess hook; no rewriter pool, M-POOL)
    #[allow(clippy::too_many_arguments)]
    pub fn rewrite_with_preprocess_in_plan(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        expr_node: VisitExpr<'_, 'ast>,
        p: PlanId,
        agg_mapper: Option<&AggMapper<'_>>,
        window_mapper: Option<&WindowMapper<'_>>,
        col_replacements: Option<&ColReplacements<'_, 'ast>>,
        as_scalar: bool,
    ) -> Result<(Option<ExprRef>, PlanId), Error> {
        self.rewrite_with_preprocess_in_plan_indexed(
            ctx,
            expr_node,
            p,
            agg_mapper,
            window_mapper,
            col_replacements,
            None,
            as_scalar,
        )
    }

    /// Variant of [`PlanBuilder::rewrite_with_preprocess_in_plan`] accepting a pre-built
    /// [`FieldNameIndex`] for O(1) column resolution on wide schemas (`rs-native-opt`).
    // glue: indexed variant of rewriteWithPreprocess for wide-table build_projection (rs-native-opt)
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn rewrite_with_preprocess_in_plan_indexed(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        expr_node: VisitExpr<'_, 'ast>,
        p: PlanId,
        agg_mapper: Option<&AggMapper<'_>>,
        window_mapper: Option<&WindowMapper<'_>>,
        col_replacements: Option<&ColReplacements<'_, 'ast>>,
        name_index: Option<&FieldNameIndex>,
        as_scalar: bool,
    ) -> Result<(Option<ExprRef>, PlanId), Error> {
        let allow_build_cast_array = self.allow_build_cast_array;
        let cur_clause = self.cur_clause;
        let roll_expand = self.current_block_expand;
        let expr_ctx = Arc::clone(&ctx.expr_ctx);
        let sctx: &dyn BuildContext = expr_ctx.as_ref();
        let mut rewriter = ExpressionRewriter {
            ctx_stack: Vec::new(),
            ctx_name_stk: Vec::new(),
            schema: None,
            names: None,
            source_plan: Some(p),
            name_index,
            readonly_arena: None,
            sctx,
            as_scalar,
            allow_build_cast_array,
            source_table: None,
            disable_fold_counter: 0,
            try_fold_counter: 0,
            col_replacements,
            plan_ctx: Some(ExprRewriterPlanCtx {
                plan: Some(p),
                builder: self,
                pctx: Some(ctx),
                vars: None,
                cur_clause,
                aggr_map: agg_mapper,
                window_map: window_mapper,
                col_names_for_lazily_privilege_check: Vec::new(),
                roll_expand,
            }),
        };
        let (expr, new_plan) = rewrite_expr_node_in_plan(&mut rewriter, expr_node, as_scalar)?;
        Ok((expr, new_plan.unwrap_or(p)))
    }

    /// Standalone rewrite without a mutable `PlanCtx` (cannot rewrite subqueries).
    // glue: PlanBuilder.rewrite without PlanCtx (for standalone callers without an arena)
    pub fn rewrite(
        &mut self,
        sctx: &dyn BuildContext,
        vars: Option<&mut SessionVars>,
        expr_node: &AstExpr,
        p: RewritePlan<'_>,
        agg_mapper: Option<&AggMapper<'_>>,
        as_scalar: bool,
    ) -> Result<Option<ExprRef>, Error> {
        self.rewrite_with_preprocess(sctx, vars, expr_node, p, agg_mapper, None, as_scalar)
    }

    /// Standalone `rewriteWithPreprocess` without a mutable `PlanCtx`.
    // glue: PlanBuilder.rewriteWithPreprocess without PlanCtx
    #[allow(clippy::too_many_arguments)]
    pub fn rewrite_with_preprocess(
        &mut self,
        sctx: &dyn BuildContext,
        vars: Option<&mut SessionVars>,
        expr_node: &AstExpr,
        p: RewritePlan<'_>,
        agg_mapper: Option<&AggMapper<'_>>,
        window_mapper: Option<&WindowMapper<'_>>,
        as_scalar: bool,
    ) -> Result<Option<ExprRef>, Error> {
        // b.rewriterCounter++ / the pool: M-POOL (spec §3 item 3).
        let allow_build_cast_array = self.allow_build_cast_array;
        let mut rewriter = self.get_expression_rewriter(sctx, p);
        if let Some(pc) = rewriter.plan_ctx.as_mut() {
            pc.vars = vars;
            pc.aggr_map = agg_mapper;
            pc.window_map = window_mapper;
        }
        rewriter.as_scalar = as_scalar;
        rewriter.allow_build_cast_array = allow_build_cast_array;
        rewrite_expr_node(&mut rewriter, expr_node, as_scalar)
    }

    /// Variant of [`PlanBuilder::rewrite`] that applies local AST column-alias replacements
    /// without mutating the AST (`agg_col_replacements` and `gby_col_replacements`, D09.4 §4.3).
    // glue: immutable-AST helper for PlanBuilder.rewrite with local column replacements
    #[allow(clippy::too_many_arguments)]
    pub fn rewrite_with_col_replacements<'a>(
        &mut self,
        sctx: &'a dyn BuildContext,
        vars: Option<&mut SessionVars>,
        expr_node: &'a AstExpr,
        p: RewritePlan<'a>,
        agg_mapper: Option<&AggMapper<'_>>,
        col_replacements: Option<&'a ColReplacements<'a, 'ast>>,
        as_scalar: bool,
    ) -> Result<Option<ExprRef>, Error> {
        let allow_build_cast_array = self.allow_build_cast_array;
        let mut rewriter = self.get_expression_rewriter(sctx, p);
        if let Some(pc) = rewriter.plan_ctx.as_mut() {
            pc.vars = vars;
            pc.aggr_map = agg_mapper;
        }
        rewriter.as_scalar = as_scalar;
        rewriter.allow_build_cast_array = allow_build_cast_array;
        rewriter.col_replacements = col_replacements;
        rewrite_expr_node(&mut rewriter, expr_node, as_scalar)
    }

    /// getExpressionRewriter: a fresh rewriter (Go reuses pooled ones and resets every
    /// field, which is the same thing, M-POOL).
    // go: PlanBuilder.getExpressionRewriter L2 (no pool, M-POOL)
    pub fn get_expression_rewriter<'a, 'b, 's>(
        &'b mut self,
        sctx: &'a dyn BuildContext,
        p: RewritePlan<'a>,
    ) -> ExpressionRewriter<'a, 'b, 's, 'ast>
    where
        'a: 'b,
    {
        let cur_clause = self.cur_clause;
        let roll_expand = self.current_block_expand;
        ExpressionRewriter {
            ctx_stack: Vec::new(),
            ctx_name_stk: Vec::new(),
            schema: Some(Cow::Borrowed(p.schema)),
            names: Some(Cow::Borrowed(p.names)),
            source_plan: None,
            name_index: None,
            readonly_arena: p.arena,
            sctx,
            as_scalar: false,
            allow_build_cast_array: false,
            source_table: None,
            disable_fold_counter: 0,
            try_fold_counter: 0,
            col_replacements: None,
            plan_ctx: Some(ExprRewriterPlanCtx {
                plan: p.id,
                builder: self,
                pctx: None,
                vars: None,
                cur_clause,
                aggr_map: None,
                window_map: None,
                col_names_for_lazily_privilege_check: Vec::with_capacity(8),
                roll_expand,
            }),
        }
    }

    /// Cached `table_is_view` lookup avoiding N redundant `InfoSchema::table_by_name` calls
    /// when collecting privilege visit info across wide-table columns (`rs-native-opt`).
    // glue: 1-entry table_is_view cache for wide-table privilege collection (rs-native-opt)
    pub(crate) fn check_table_is_view(
        &mut self,
        db_name: &tidb_parser::model::CIStr,
        tbl_name: &tidb_parser::model::CIStr,
    ) -> Result<bool, Error> {
        if db_name.l.is_empty() || tbl_name.l.is_empty() {
            return Ok(false);
        }
        if let Some((cached_db, cached_tbl, cached_val)) = &self.is_view_cache
            && cached_db == &db_name.l
            && cached_tbl == &tbl_name.l
        {
            return Ok(*cached_val);
        }
        let is_view = match self.is.as_ref() {
            Some(is) => {
                match crate::core::plan_cache_utils::table_is_view(&*is.0, db_name, tbl_name) {
                    Ok(v) => v,
                    Err(err)
                        if tidb_base::incompatible_metadata::is_incompatible_metadata(&err)
                            || crate::core::plan_cache_utils::is_table_not_resident(&err)
                                .is_some() =>
                    {
                        return Err(err);
                    }
                    Err(_) => false,
                }
            }
            None => false,
        };
        self.is_view_cache = Some((db_name.l.clone(), tbl_name.l.clone(), is_view));
        Ok(is_view)
    }

    /// Returns a cached `ErrTableaccessDenied` for `(user, host, table)` (`rs-native-opt`).
    // glue: 1-entry table-access denial error cache for wide SELECT * visit_info (rs-native-opt)
    fn cached_table_access_err(&mut self, table: &str) -> Error {
        if let Some((cached_tbl, cached_err)) = &self.table_access_err_cache
            && cached_tbl == table
        {
            return cached_err.clone();
        }
        let gs = |s: &str| tidb_base::gofmt::Arg::from(s.to_owned());
        let err = ErrTableaccessDenied.fast_gen_by_args(vec![
            gs("SELECT"),
            gs(self.user_name.as_str()),
            gs(self.host_name.as_str()),
            gs(table),
        ]);
        self.table_access_err_cache = Some((table.to_owned(), err.clone()));
        err
    }

    /// Direct single-column privilege visit info recording for the `build_projection` fast path
    /// (identical to `precollect_col_names` + `append_col_names_to_visit_info` without temporary
    /// Resolves `(schema, table, column_name)` for privilege visit-info collection, returning
    /// `None` when the column belongs to a derived table or CTE (checked in their definition).
    /// Shared by `expressionRewriter::precollect_col_names` (slow path) and
    /// `PlanBuilder::record_col_visit_info` (fast path) so both paths share one implementation.
    // glue: shared visited-column resolution for precollect_col_names and record_col_visit_info (rs-native-opt)
    #[allow(clippy::type_complexity)]
    pub(crate) fn resolve_visited_col<'a>(
        &mut self,
        field_name: &'a FieldName,
        col_unique_id: Option<i64>,
    ) -> Result<Option<(&'a str, Cow<'a, str>, &'a str)>, Error> {
        let schema = field_name.db_name.l.as_str();
        if schema.is_empty() {
            return Ok(None);
        }
        let is_view = self.check_table_is_view(&field_name.db_name, &field_name.tbl_name)?;
        let (name_ref, table_cow): (&'a str, Cow<'a, str>) = if is_view {
            (
                field_name.col_name.l.as_str(),
                Cow::Borrowed(field_name.tbl_name.l.as_str()),
            )
        } else {
            // R32 (D5 option A): `_tidb_rowid` keeps `orig_tbl_name == ""` on the wire (matching Go),
            // so resolve its physical table name via `PlanBuilder.rowid_orig_tbl`.
            let table = if !field_name.orig_tbl_name.l.is_empty() {
                Cow::Borrowed(field_name.orig_tbl_name.l.as_str())
            } else if field_name.orig_col_name.l == tidb_model::ExtraHandleName.l
                && let Some(uid) = col_unique_id
                && let Some(tbl) = self.rowid_orig_tbl.get(&uid)
            {
                Cow::Owned(tbl.clone())
            } else {
                Cow::Borrowed("")
            };
            (field_name.orig_col_name.l.as_str(), table)
        };
        if name_ref.is_empty() || table_cow.is_empty() {
            return Ok(None);
        }
        // The column privilege is checked in the definition of CTE.
        if self.name_map_cte.contains(table_cow.as_ref()) {
            return Ok(None);
        }
        Ok(Some((schema, table_cow, name_ref)))
    }

    /// Appends one column's privilege `VisitInfo` entry according to `saved_views` and
    /// `check_col_priv`. Shared by `append_col_names_to_visit_info` (slow path) and
    /// `record_col_visit_info` (fast path).
    // glue: shared single-column visit_info appender (rs-native-opt)
    fn append_one_col_visit_info(&mut self, schema: &str, table: &str, name: &str) {
        // R32 (D5 option A): hidden `_tidb_rowid` requires full-table SELECT (`column = ""`)
        // while reporting `1143 for column '_tidb_rowid' in table '...'` for partial-column users.
        let check_col = if name == tidb_model::ExtraHandleName.l {
            ""
        } else {
            name
        };
        let check_only =
            self.check_col_priv == CheckSelectColumnPrivOption::ReportColumnErrCheckOnlyOption;
        let gs = |s: &str| tidb_base::gofmt::Arg::from(s.to_owned());
        if let Some((view_db, view_name)) = self.saved_views.last() {
            let err = ErrViewInvalid.gen_with_stack_by_args(vec![gs(&view_db.o), gs(&view_name.o)]);
            append_visit_info(
                &mut self.visit_info,
                SelectPriv.0,
                schema,
                table,
                check_col,
                Some(err),
            );
            if check_only && let Some(last) = self.visit_info.last_mut() {
                last.table_read_check_only = true;
            }
            return;
        }
        match self.check_col_priv {
            CheckSelectColumnPrivOption::ReportTableErrOption => {
                let err = self.cached_table_access_err(table);
                append_visit_info(
                    &mut self.visit_info,
                    SelectPriv.0,
                    schema,
                    table,
                    check_col,
                    Some(err),
                );
            }
            _ => {
                let err = ErrColumnaccessDenied.fast_gen_by_args(vec![
                    gs("SELECT"),
                    gs(self.user_name.as_str()),
                    gs(self.host_name.as_str()),
                    gs(name),
                    gs(table),
                ]);
                append_visit_info(
                    &mut self.visit_info,
                    SelectPriv.0,
                    schema,
                    table,
                    check_col,
                    Some(err),
                );
                if check_only && let Some(last) = self.visit_info.last_mut() {
                    last.table_read_check_only = true;
                }
            }
        }
    }

    /// Fuses `precollect_col_names` + `append_col_names_to_visit_info` for a single column
    /// reference in the wide-table `build_projection` fast path (avoiding intermediate
    /// `VisitedColumn` / `Vec` allocations, `rs-native-opt`).
    // glue: fused precollect + append_col_names_to_visit_info for wide-table projections (rs-native-opt)
    pub(crate) fn record_col_visit_info(
        &mut self,
        field_name: &FieldName,
        col_unique_id: Option<i64>,
    ) -> Result<(), Error> {
        if let Some((schema, table, name)) = self.resolve_visited_col(field_name, col_unique_id)? {
            self.append_one_col_visit_info(schema, table.as_ref(), name);
        }
        Ok(())
    }

    /// appendColNamesToVisitInfo.
    // go: PlanBuilder.appendColNamesToVisitInfo L1
    pub fn append_col_names_to_visit_info(&mut self, column_visited: &[VisitedColumn]) {
        if column_visited.is_empty() {
            return;
        }
        self.visit_info.reserve(column_visited.len());
        for col_name in column_visited {
            self.append_one_col_visit_info(&col_name.schema, &col_name.table, &col_name.name);
        }
    }
}

/// evalAstExprWithPlanCtx evaluates ast expression with plan context.
/// Different with expression.EvalSimpleAst, it uses planner context and is more powerful to build some special expressions
/// like subquery, window function, etc.
// go: evalAstExprWithPlanCtx L1
pub fn eval_ast_expr_with_plan_ctx(
    sctx: &dyn BuildContext,
    vars: Option<&mut SessionVars>,
    expr: &AstExpr,
) -> Result<tidb_types::datum::Datum, Error> {
    if let AstExpr::Value(val) = expr {
        return Ok(value_expr_datum(val));
    }
    let (new_expr, _) = rewrite_ast_expr_with_plan_ctx(sctx, vars, expr, None, &[], false)?;
    new_expr.eval(&*sctx.get_eval_ctx(), &EvalState::new(), Row::default())
}

/// evalAstExpr evaluates ast expression directly.
// go: evalAstExpr L1
pub fn eval_ast_expr(
    ctx: &dyn BuildContext,
    expr: &AstExpr,
) -> Result<tidb_types::datum::Datum, Error> {
    if let AstExpr::Value(val) = expr {
        return Ok(value_expr_datum(val));
    }
    let mut rewriter = ExpressionRewriter {
        ctx_stack: Vec::new(),
        ctx_name_stk: Vec::new(),
        schema: Some(Cow::Owned(new_schema(Vec::new()))),
        names: Some(Cow::Borrowed(&[])),
        source_plan: None,
        name_index: None,
        readonly_arena: None,
        sctx: ctx,
        as_scalar: true,
        allow_build_cast_array: false,
        source_table: None,
        disable_fold_counter: 0,
        try_fold_counter: 0,
        col_replacements: None,
        plan_ctx: None,
    };
    let new_expr = rewrite_expr_node(&mut rewriter, expr, true)?
        .ok_or_else(|| tidb_base::errors::new("expression node should be present"))?;
    new_expr.eval(&*ctx.get_eval_ctx(), &EvalState::new(), Row::default())
}

/// Evaluates a borrowed `*ast.UnaryOperationExpr` through the same plan-less rewriter as
/// [`eval_ast_expr`] (used by `expression::helper::get_time_value`).
// glue: borrowed-UnaryOperationExpr entry to evalAstExpr
fn eval_unary_ast_expr(
    ctx: &dyn BuildContext,
    unary: &ast::UnaryOperationExpr,
) -> Result<tidb_types::datum::Datum, Error> {
    let mut rewriter = ExpressionRewriter {
        ctx_stack: Vec::new(),
        ctx_name_stk: Vec::new(),
        schema: Some(Cow::Owned(new_schema(Vec::new()))),
        names: Some(Cow::Borrowed(&[])),
        source_plan: None,
        name_index: None,
        readonly_arena: None,
        sctx: ctx,
        as_scalar: true,
        allow_build_cast_array: false,
        source_table: None,
        disable_fold_counter: 0,
        try_fold_counter: 0,
        col_replacements: None,
        plan_ctx: None,
    };
    let inner = rewrite_expr_node(&mut rewriter, &unary.v, true)?
        .ok_or_else(|| tidb_base::errors::new("expression node should be present"))?;
    rewriter.ctx_stack_append(inner, empty_name());
    rewriter.unary_op_to_expression(unary)?;
    let new_expr = rewriter
        .ctx_stack
        .pop()
        .ok_or_else(|| tidb_base::errors::new("expression node should be present"))?;
    new_expr.eval(&*ctx.get_eval_ctx(), &EvalState::new(), Row::default())
}

/// buildSimpleExpr builds a simple expression from an AST node without a logical plan
/// (`pkg/planner/core/expression_rewriter.go:buildSimpleExpr`).
// go: buildSimpleExpr L1
pub fn build_simple_expr(
    ctx: &tidb_sessionctx::exprctx::BuildContextRef,
    node: &AstExpr,
    options: &tidb_expression::simple_rewriter::BuildOptions<'_>,
) -> Result<ExprRef, Error> {
    let input_names_slice = options.input_names.unwrap_or(&[]);
    if options.input_schema.is_none() && !input_names_slice.is_empty() {
        return Err(tidb_base::errors::new(
            "InputSchema and InputNames should be specified at the same time",
        ));
    }
    if let Some(schema) = options.input_schema
        && schema.len() != input_names_slice.len()
    {
        return Err(tidb_base::errors::new(
            "InputSchema and InputNames should be the same length",
        ));
    }

    let (schema, names): (Cow<'_, Schema>, Cow<'_, [Arc<FieldName>]>) = if let (Some(tbl), None) =
        (options.source_table, options.input_schema)
    {
        let col_refs: Vec<&tidb_model::ColumnInfo> =
            tbl.cols().into_iter().flatten().map(Arc::as_ref).collect();
        let (cols, built_names) = tidb_expression::expression::column_infos_to_columns_and_names(
            ctx,
            &options.source_table_db,
            &tbl.name,
            &col_refs,
            tbl,
        )?;
        (
            Cow::Owned(new_schema(cols)),
            Cow::Owned(built_names.into_iter().map(Arc::new).collect()),
        )
    } else if let Some(s) = options.input_schema {
        (Cow::Borrowed(s), Cow::Borrowed(input_names_slice))
    } else {
        (Cow::Owned(new_schema(Vec::new())), Cow::Borrowed(&[]))
    };

    let mut rewriter = ExpressionRewriter {
        ctx_stack: Vec::new(),
        ctx_name_stk: Vec::new(),
        schema: Some(schema),
        names: Some(names),
        source_plan: None,
        name_index: None,
        readonly_arena: None,
        sctx: ctx.as_ref(),
        as_scalar: true,
        allow_build_cast_array: options.allow_cast_array,
        source_table: options.source_table,
        disable_fold_counter: 0,
        try_fold_counter: 0,
        col_replacements: None,
        plan_ctx: None,
    };

    let mut expr = rewrite_expr_node(&mut rewriter, node, true)?
        .ok_or_else(|| tidb_base::errors::new("expression node should be present"))?;

    if let Some(ft) = options.target_field_type {
        expr = build_cast_function(ctx.as_ref(), expr, ft.clone())?;
    }

    Ok(expr)
}

/// Registers planner-side expression hooks in `tidb-expression` (Go's `pkg/planner/core`
/// `init()` assignments to `expression.BuildSimpleExpr` and `expression.EvalSimpleAst`) as well
/// as the `mysql.bind_info` load-time validator (`register_binding_hint_preparer`), which
/// `tidb-server-bin` relies on before starting `Domain`. Idempotent.
// glue: pkg/planner/core init() registration of expression.BuildSimpleExpr and expression.EvalSimpleAst
pub fn register_expression_hooks() {
    tidb_expression::simple_rewriter::register_simple_expr_builder(Box::new(build_simple_expr));
    tidb_expression::simple_rewriter::register_eval_simple_ast(Box::new(eval_ast_expr));
    tidb_expression::simple_rewriter::register_eval_simple_unary_ast(Box::new(eval_unary_ast_expr));
    crate::core::expression_codec_fn::register_codec_hooks();
    crate::bindinfo::register_binding_hint_preparer();
    tidb_expression::builtin_info::register_decode_plan_hook(Arc::new(
        tidb_observe::plancodec::codec::decode_plan,
    ));
    tidb_expression::builtin_info::register_decode_binary_plan_hook(Arc::new(
        tidb_observe::plancodec::binary_plan_decode::decode_binary_plan,
    ));
    tidb_expression::expression::register_build_simple_expr(Box::new(
        |ctx, col, tbl_info, schema, names| {
            if col.generated_expr_string.is_empty() {
                return Ok(None);
            }
            let expr =
                tidb_infoschema::util::generatedexpr::parse_expression(&col.generated_expr_string)?;
            let expr = tidb_infoschema::util::generatedexpr::simple_resolve_name(expr, tbl_info)?;
            let arc_names: Vec<Arc<FieldName>> = names.iter().cloned().map(Arc::new).collect();
            let opts = tidb_expression::simple_rewriter::BuildOptions::with_input_schema_and_names(
                Some(schema),
                Some(&arc_names),
                Some(tbl_info),
            )
            .with_allow_cast_array(true);
            let built = build_simple_expr(ctx, &expr, &opts)?;
            Ok(Some(built))
        },
    ));
}

/// Standalone `rewriteAstExprWithPlanCtx` wrapper for callers without a mutable `PlanCtx`
/// (reuses the plan-less `RewritePlan` path; see [`rewrite_ast_expr_with_full_plan_ctx`] for
/// the full `PlanCtx` translation).
// glue: standalone wrapper of rewriteAstExprWithPlanCtx without PlanCtx
pub fn rewrite_ast_expr_with_plan_ctx(
    sctx: &dyn BuildContext,
    vars: Option<&mut SessionVars>,
    expr: &AstExpr,
    schema: Option<&Schema>,
    names: &[Arc<FieldName>],
    allow_cast_array: bool,
) -> Result<(ExprRef, Vec<VisitInfo>), Error> {
    let mut b = PlanBuilder {
        allow_build_cast_array: allow_cast_array,
        cur_clause: ClauseCode::ExpressionClause,
        check_col_priv: CheckSelectColumnPrivOption::ReportColumnErrOption,
        ..PlanBuilder::default()
    };
    let empty = Schema::default();
    let (schema, names) = match schema {
        Some(s) => (s, names),
        None => (&empty, &[][..]),
    };
    let p = RewritePlan {
        id: None,
        arena: None,
        schema,
        names,
    };
    let new_expr = b.rewrite(sctx, vars, expr, p, None, true)?;
    let new_expr = new_expr.expect("asScalar rewrite returns an expression");
    Ok((new_expr, b.visit_info))
}

/// `rewriteAstExprWithPlanCtx` with a full `PlanCtx` (supports subqueries by constructing
/// a fake `LogicalTableDual` in `ctx.arena`, matching Go `expression_rewriter.go:85`).
// go: rewriteAstExprWithPlanCtx L1 [M-PLAN, M-CTX]
pub fn rewrite_ast_expr_with_full_plan_ctx(
    ctx: &mut PlanCtx<'_>,
    expr: &AstExpr,
    schema: Option<&Schema>,
    names: &[Arc<FieldName>],
    allow_cast_array: bool,
) -> Result<(ExprRef, Vec<VisitInfo>), Error> {
    let mut b = PlanBuilder::default();
    let saved_block_names = b.init(ctx.vars, None, None);
    b.allow_build_cast_array = allow_cast_array;
    let mut fake_plan = LogicalTableDual::init(ctx, 0);
    if let Some(s) = schema {
        fake_plan.sp.set_schema(Some(s.clone()));
        fake_plan.sp.set_output_names(names.into());
    }
    let fake_id = ctx.arena.alloc(Box::new(fake_plan));
    b.cur_clause = ClauseCode::ExpressionClause;
    b.check_col_priv = CheckSelectColumnPrivOption::ReportColumnErrOption;
    let res = b.rewrite_in_plan(ctx, VisitExpr::Ast(expr), fake_id, None, true);
    ctx.vars.planner_select_block_as_name = saved_block_names;
    let (new_expr, _) = res?;
    let new_expr = new_expr.expect("asScalar rewrite returns an expression");
    Ok((new_expr, b.visit_info))
}

/// rewriteExprNode (plan-mutating path with full `PlanCtx` and deferred output-name reset).
// go: rewriteExprNode L1 [M-PLAN, M-CTX]
pub fn rewrite_expr_node_in_plan<'a, 'b, 's, 'ast>(
    rewriter: &mut ExpressionRewriter<'a, 'b, 's, 'ast>,
    expr_node: VisitExpr<'_, 'ast>,
    as_scalar: bool,
) -> Result<(Option<ExprRef>, Option<PlanId>), Error> {
    let cur_col_len = rewriter
        .plan_ctx
        .as_ref()
        .and_then(|pc| Some((pc.plan?, pc.arena()?)))
        .map(|(pid, arena)| arena.get(pid).schema(arena).len());

    let res = rewriter.visit_expr(expr_node);

    // Deferred cleanup (runs on both Ok and Err, matching Go's `defer`).
    if let Some(pc) = rewriter.plan_ctx.as_mut() {
        if let (Some(cur_col_len), Some(pid), Some(pctx)) = (cur_col_len, pc.plan, pc.pctx.as_mut())
        {
            let schema_len = pctx.arena.get(pid).schema(&pctx.arena).len();
            let old_names = pctx.arena.get(pid).output_names(&pctx.arena);
            let keep = cur_col_len.min(old_names.len());
            let mut names = Vec::with_capacity(schema_len.max(keep));
            names.extend_from_slice(&old_names[..keep]);
            for _ in keep..schema_len {
                names.push(empty_name());
            }
            pctx.arena.set_output_names(pid, names.into());
        }
        if !pc.col_names_for_lazily_privilege_check.is_empty()
            && pc.builder.check_col_priv != CheckSelectColumnPrivOption::NoCheckOption
        {
            let cols = std::mem::take(&mut pc.col_names_for_lazily_privilege_check);
            pc.builder.append_col_names_to_visit_info(&cols);
        }
    }
    res?;

    let plan = rewriter.plan_ctx.as_ref().and_then(|pc| pc.plan);

    if !as_scalar && rewriter.ctx_stack.is_empty() {
        return Ok((None, plan));
    }
    if rewriter.ctx_stack.len() != 1 {
        return Err(go_errorf(
            "context len %v is invalid",
            go_args![rewriter.ctx_stack.len() as i64],
        ));
    }
    check_args_not_multi_column_row(&rewriter.ctx_stack[..1])?;
    Ok((Some(Arc::clone(&rewriter.ctx_stack[0])), plan))
}

/// rewriteExprNode (standalone path without a mutable `PlanCtx`).
// glue: rewriteExprNode without PlanCtx
pub fn rewrite_expr_node(
    rewriter: &mut ExpressionRewriter<'_, '_, '_, '_>,
    expr_node: &AstExpr,
    as_scalar: bool,
) -> Result<Option<ExprRef>, Error> {
    let (expr, _) = rewrite_expr_node_in_plan(rewriter, VisitExpr::Local(expr_node), as_scalar)?;
    Ok(expr)
}

/// Go's `%T` of the AST node for the error texts.
// glue: fmt %T of an ast node
fn node_type_name(e: &AstExpr) -> &'static str {
    match e {
        AstExpr::Column(_) => "*ast.ColumnNameExpr",
        AstExpr::Value(_) => "*driver.ValueExpr",
        AstExpr::ParamMarker(_) => "*driver.ParamMarkerExpr",
        AstExpr::Binary(_) => "*ast.BinaryOperationExpr",
        AstExpr::Unary(_) => "*ast.UnaryOperationExpr",
        AstExpr::FuncCall(_) => "*ast.FuncCallExpr",
        AstExpr::FuncCast(_) => "*ast.FuncCastExpr",
        AstExpr::Aggregate(_) => "*ast.AggregateFuncExpr",
        AstExpr::Window(_) => "*ast.WindowFuncExpr",
        AstExpr::Paren(_) => "*ast.ParenthesesExpr",
        AstExpr::PatternIn(_) => "*ast.PatternInExpr",
        AstExpr::PatternLike(_) => "*ast.PatternLikeOrIlikeExpr",
        AstExpr::PatternRegexp(_) => "*ast.PatternRegexpExpr",
        AstExpr::Between(_) => "*ast.BetweenExpr",
        AstExpr::IsNull(_) => "*ast.IsNullExpr",
        AstExpr::IsTruth(_) => "*ast.IsTruthExpr",
        AstExpr::Case(_) => "*ast.CaseExpr",
        AstExpr::Subquery(_) => "*ast.SubqueryExpr",
        AstExpr::Exists(_) => "*ast.ExistsSubqueryExpr",
        AstExpr::CompareSubquery(_) => "*ast.CompareSubqueryExpr",
        AstExpr::Variable(_) => "*ast.VariableExpr",
        AstExpr::Row(_) => "*ast.RowExpr",
        AstExpr::SetCollation(_) => "*ast.SetCollationExpr",
        AstExpr::Default(_) => "*ast.DefaultExpr",
        AstExpr::Values(_) => "*ast.ValuesExpr",
        AstExpr::MatchAgainst(_) => "*ast.MatchAgainst",
        AstExpr::TableName(_) => "*ast.TableName",
        AstExpr::TimeUnit(_) => "*ast.TimeUnitExpr",
        AstExpr::GetFormatSelector(_) => "*ast.GetFormatSelectorExpr",
        AstExpr::TrimDirection(_) => "*ast.TrimDirectionExpr",
        AstExpr::Position(_) => "*ast.PositionExpr",
        AstExpr::Unported(_) => "ast.Node",
    }
}

/// `errors.Errorf(format, args...)`.
// glue: errors.Errorf
fn go_errorf(format: &str, args: Vec<tidb_base::gofmt::Arg>) -> Error {
    errorf(format, &args)
}

// glue: Go's map membership test on DisableFoldFunctions / TryFoldFunctions
fn in_set(set: &[&str], name: &str) -> bool {
    set.contains(&name)
}

/// `expr.SetCoercibility(c)` on any expression (`Coercibility` is atomic, as Go's write
/// through the shared pointer).
// glue: Expression.SetCoercibility
fn set_coercibility(e: &Expr, c: Coercibility) {
    match e {
        Expr::Column(v) => v.collation_info.set_coercibility(c),
        Expr::CorrelatedColumn(v) => v.column.collation_info.set_coercibility(c),
        Expr::Constant(v) => v.collation_info.set_coercibility(c),
        Expr::ScalarFunction(v) => v.set_coercibility(c),
        Expr::ScalarSubQuery(v) => v.constant.collation_info.set_coercibility(c),
    }
}

/// `expr.SetRepertoire(r)`: the node the rewriter just built (only the stack holds it, so
/// `make_mut` does not copy, spec §3 item 9).
// glue: Expression.SetRepertoire
fn set_repertoire(e: &mut ExprRef, r: Repertoire) {
    match Arc::make_mut(e) {
        Expr::Column(v) => v.collation_info.set_repertoire(r),
        Expr::CorrelatedColumn(v) => v.column.collation_info.set_repertoire(r),
        Expr::Constant(v) => v.collation_info.set_repertoire(r),
        Expr::ScalarFunction(v) => v.set_repertoire(r),
        Expr::ScalarSubQuery(v) => v.constant.collation_info.set_repertoire(r),
    }
}

/// `expr.SetCharsetAndCollation(chs, coll)` (see [`set_repertoire`]).
// glue: Expression.SetCharsetAndCollation
fn set_charset_and_collation(e: &mut ExprRef, chs: &str, coll: &str) {
    match Arc::make_mut(e) {
        Expr::Column(v) => v.collation_info.set_charset_and_collation(chs, coll),
        Expr::CorrelatedColumn(v) => v.column.collation_info.set_charset_and_collation(chs, coll),
        Expr::Constant(v) => v.collation_info.set_charset_and_collation(chs, coll),
        Expr::ScalarFunction(v) => v.set_charset_and_collation(chs, coll),
        Expr::ScalarSubQuery(v) => v
            .constant
            .collation_info
            .set_charset_and_collation(chs, coll),
    }
}

/// initConstantRepertoire.
// go: initConstantRepertoire L1
pub(crate) fn init_constant_repertoire(
    ctx: &dyn tidb_expression::context::EvalContext,
    c: &mut Constant,
) {
    c.collation_info.set_repertoire(ASCII);
    if c.ret_type.eval_type() == ETString {
        let _ = ctx;
        for b in c.value.get_bytes() {
            // if any character in constant is not ascii, set the repertoire to UNICODE.
            if *b >= 0x80 {
                c.collation_info.set_repertoire(UNICODE);
                break;
            }
        }
    }
}

/// The literal's Go value (`driver.ValueExpr` holds it as `Datum`, the parser built it from
/// this value), for `DefaultTypeForValue` (spec §3 item 7).
// glue: the value the parser passes to ast.NewValueExpr
pub(crate) fn value_expr_go_value(v: &ast::ValueExpr) -> GoValue {
    use tidb_types::binary_literal::{BitLiteral, HexLiteral};
    match &v.datum {
        ast::Datum::Null => GoValue::Nil,
        ast::Datum::Bool(b) => GoValue::Bool(*b),
        ast::Datum::Int(i) => GoValue::Int64(*i),
        ast::Datum::Uint(u) => GoValue::Uint64(*u),
        ast::Datum::Float(f) => GoValue::Float64(*f),
        ast::Datum::Decimal(s) => {
            let mut dec = tidb_types::mydecimal::MyDecimal::default();
            let _ = dec.from_string(s.as_bytes());
            GoValue::Decimal(Box::new(dec))
        }
        ast::Datum::Str(s) => GoValue::String(s.as_bytes().to_vec()),
        ast::Datum::RawBytes(b) => GoValue::String(b.clone()),
        ast::Datum::Hex(b) => GoValue::HexLiteral(HexLiteral(b.clone())),
        ast::Datum::Bit(b) => GoValue::BitLiteral(BitLiteral(b.clone())),
    }
}

/// The `types.FieldType` of a CAST target (the Rust AST keeps its own copy of the fields the
/// parser sets).
// glue: ast.FuncCastExpr.Tp (the Rust AST's FieldType stand-in, D02.2)
fn cast_target_type(tp: &ast::FieldType) -> Result<FieldType, Error> {
    if let Some(kind) = tp.unported {
        return Err(Error::plain(format!(
            "internal: unported CAST target type {kind}"
        )));
    }
    let mut ft = FieldType::default();
    ft.set_type(tp.tp);
    ft.set_flag(tp.flag as usize);
    ft.set_flen(tp.flen as isize);
    ft.set_decimal(tp.decimal as isize);
    ft.set_charset(&tp.charset);
    ft.set_collate(&tp.collate);
    ft.set_array(tp.array);
    Ok(ft)
}

impl<'a, 'b, 's, 'ast> ExpressionRewriter<'a, 'b, 's, 'ast> {
    /// A rewriter without a plan context (`buildSimpleExpr`): only the schema and names.
    // glue: the expressionRewriter literal of buildSimpleExpr
    pub fn new_simple(
        sctx: &'a dyn BuildContext,
        schema: &'a Schema,
        names: &'a [Arc<FieldName>],
        source_table: Option<&'a TableInfo>,
        allow_cast_array: bool,
    ) -> ExpressionRewriter<'a, 'b, 's, 'ast> {
        ExpressionRewriter {
            ctx_stack: Vec::new(),
            ctx_name_stk: Vec::new(),
            schema: Some(Cow::Borrowed(schema)),
            names: Some(Cow::Borrowed(names)),
            source_plan: None,
            name_index: None,
            readonly_arena: None,
            sctx,
            as_scalar: true,
            allow_build_cast_array: allow_cast_array,
            source_table,
            disable_fold_counter: 0,
            try_fold_counter: 0,
            col_replacements: None,
            plan_ctx: None,
        }
    }

    // glue: borrow input schema without cloning Vec<Arc<Column>> on every rewrite (rs-native-opt)
    #[inline]
    fn schema_ref(&self) -> &Schema {
        if let Some(s) = self.schema.as_deref() {
            return s;
        }
        let p = self
            .source_plan
            .expect("source_plan set when schema is None");
        let arena = self
            .plan_ctx
            .as_ref()
            .and_then(|pc| pc.arena())
            .expect("arena set when schema is None");
        arena.get(p).schema(arena)
    }

    // glue: borrow input output_names without cloning Vec<Arc<FieldName>> on every rewrite (rs-native-opt)
    #[inline]
    fn names_ref(&self) -> &[Arc<FieldName>] {
        if let Some(n) = self.names.as_deref() {
            return n;
        }
        let p = self
            .source_plan
            .expect("source_plan set when names is None");
        let arena = self
            .plan_ctx
            .as_ref()
            .and_then(|pc| pc.arena())
            .expect("arena set when names is None");
        arena.get(p).output_names(arena)
    }

    // go: expressionRewriter.ctxStackLen L1
    fn ctx_stack_len(&self) -> usize {
        self.ctx_stack.len()
    }

    // go: expressionRewriter.ctxStackPop L1
    fn ctx_stack_pop(&mut self, num: usize) {
        let l = self.ctx_stack_len();
        self.ctx_stack.truncate(l - num);
        self.ctx_name_stk.truncate(l - num);
    }

    // go: expressionRewriter.ctxStackAppend L1
    fn ctx_stack_append(&mut self, col: ExprRef, name: Arc<FieldName>) {
        self.ctx_stack.push(col);
        self.ctx_name_stk.push(name);
    }

    // glue: er.sctx.GetEvalCtx()
    fn eval_ctx(&self) -> tidb_sessionctx::exprctx::EvalContextRef {
        self.sctx.get_eval_ctx()
    }

    /// constructBinaryOpFunction converts binary operator functions
    ///
    /// ```text
    /// The algorithm is as follows:
    /// 1. If the length of the two sides of the expression is 1, return l op r directly.
    /// 2. If the length of the two sides of the expression is not equal, return an error.
    /// 3. If the operator is EQ, NE, or NullEQ, converts (a0,a1,a2) op (b0,b1,b2) to (a0 op b0) and (a1 op b1) and (a2 op b2)
    /// 4. If the operator is not EQ, NE, or NullEQ,
    ///    converts (a0,a1,a2) op (b0,b1,b2) to (a0 > b0) or (a0 = b0 and a1 > b1) or (a0 = b0 and a1 = b1 and a2 op b2)
    ///    Especially, op is GE or LE, the prefix element will be converted to > or <.
    ///    converts (a0,a1,a2) >= (b0,b1,b2) to (a0 > b0) or (a0 = b0 and a1 > b1) or (a0 = b0 and a1 = b1 and a2 >= b2)
    ///    The only different between >= and > is that >= additional include the (x,y,z) = (a,b,c).
    /// ```
    // go: expressionRewriter.constructBinaryOpFunction L1
    fn construct_binary_op_function(
        &mut self,
        l: &ExprRef,
        r: &ExprRef,
        op: &str,
    ) -> Result<ExprRef, Error> {
        let (l_len, r_len) = (get_row_len(l), get_row_len(r));
        if l_len == 1 && r_len == 1 {
            return self.new_function(
                op,
                new_field_type(TypeTiny),
                vec![Arc::clone(l), Arc::clone(r)],
            );
        } else if r_len != l_len {
            return Err(ErrOperandColumns.gen_with_stack_by_args(go_args![l_len as i64]));
        }
        let arg = |e: &ExprRef, i: usize| get_func_arg(e, i).expect("row function");
        match op {
            fnames::EQ | fnames::NE | fnames::NullEQ => {
                let mut funcs = Vec::with_capacity(l_len);
                for i in 0..l_len {
                    funcs.push(self.construct_binary_op_function(&arg(l, i), &arg(r, i), op)?);
                }
                if op == fnames::NE {
                    return Ok(compose_dnf_condition(self.sctx, &funcs).expect("non-empty"));
                }
                Ok(compose_cnf_condition(self.sctx, &funcs).expect("non-empty"))
            }
            _ => {
                // The algorithm is as follows:
                // 1. Iterate over i left columns and construct his own CNF for each left column.
                //    1.1 Iterate over j (every i-1 columns) to l[j]=r[j]
                //    1.2 Build current i column with op to l[i] op r[i]
                //    1.3 Combine 1.1 and 1.2 predicates with AND operator
                // 2. Combine every i CNF with OR operator.
                let mut result_dnf_list = Vec::with_capacity(l_len);
                // Step 1
                for i in 0..l_len {
                    let mut expr_list = Vec::with_capacity(i + 1);
                    // Step 1.1 build prefix equal conditions
                    // (l[0], ... , l[i-1], ...) op (r[0], ... , r[i-1], ...) should be convert to
                    // l[0] = r[0] and l[1] = r[1] and ... and l[i-1] = r[i-1]
                    for j in 0..i {
                        let j_expr =
                            self.construct_binary_op_function(&arg(l, j), &arg(r, j), fnames::EQ)?;
                        expr_list.push(j_expr);
                    }

                    // Especially, op is GE or LE, the prefix element will be converted to > or <.
                    let mut degenerated_op = op;
                    if i < l_len - 1 {
                        match op {
                            fnames::GE => degenerated_op = fnames::GT,
                            fnames::LE => degenerated_op = fnames::LT,
                            _ => {}
                        }
                    }
                    // Step 1.2
                    let current_index_expr =
                        self.construct_binary_op_function(&arg(l, i), &arg(r, i), degenerated_op)?;
                    expr_list.push(current_index_expr);
                    // Step 1.3
                    let current_expr =
                        compose_cnf_condition(self.sctx, &expr_list).expect("non-empty");
                    result_dnf_list.push(current_expr);
                }
                // Step 2
                Ok(compose_dnf_condition(self.sctx, &result_dnf_list).expect("non-empty"))
            }
        }
    }

    /// requirePlanCtx.
    // go: expressionRewriter.requirePlanCtx L1
    fn require_plan_ctx(&self, in_node: &AstExpr, detail: &str) -> Result<(), Error> {
        if self.plan_ctx.is_none() {
            let detail = if detail.is_empty() {
                String::new()
            } else {
                format!(", {detail}")
            };
            return Err(go_errorf(
                "planCtx is required when rewriting node: '%s'%s",
                go_args![node_type_name(in_node), detail],
            ));
        }
        Ok(())
    }

    /// One AST node: Go's `Accept` with this rewriter as the visitor (`Enter`, the children
    /// in `Accept`'s order unless `Enter` skips them, `Leave`).
    // glue: ast.Node.Accept (the Rust AST has no visitor, spec §3 item 1)
    pub fn visit(&mut self, node: &AstExpr) -> Result<(), Error> {
        self.visit_expr(VisitExpr::Local(node))
    }

    /// Like [`visit`], preserving `'ast` borrows so subquery nodes can invoke
    /// `PlanBuilder::build_result_set_node`.
    // glue: ast.Node.Accept preserving 'ast lifetime for subqueries
    pub fn visit_expr(&mut self, node: VisitExpr<'_, 'ast>) -> Result<(), Error> {
        if let AstExpr::Column(v) = node.as_expr()
            && let Some(repl) = self
                .col_replacements
                .and_then(|m| m.get(&node_addr(&**v)).copied())
        {
            let saved = self.col_replacements.take();
            let res = self.visit_expr(repl);
            self.col_replacements = saved;
            return res;
        }
        let skip = self.enter(node)?;
        if !skip {
            self.visit_children(node)?;
        }
        self.leave(node.as_expr())
    }

    /// The children of `node` in the order of its Go `Accept`.
    // glue: the child order of each ast node's Accept
    fn visit_children(&mut self, node: VisitExpr<'_, 'ast>) -> Result<(), Error> {
        match node {
            VisitExpr::Ast(ast_node) => self.visit_children_ast(ast_node),
            VisitExpr::Local(local_node) => self.visit_children_local(local_node),
        }
    }

    fn visit_children_ast(&mut self, node: &'ast AstExpr) -> Result<(), Error> {
        match node {
            AstExpr::Column(c) => self.visit_column_name(c),
            AstExpr::Binary(b) => {
                self.visit_expr(VisitExpr::Ast(&b.l))?;
                self.visit_expr(VisitExpr::Ast(&b.r))
            }
            AstExpr::Unary(u) => self.visit_expr(VisitExpr::Ast(&u.v)),
            AstExpr::FuncCall(f) => f
                .args
                .iter()
                .try_for_each(|a| self.visit_expr(VisitExpr::Ast(a))),
            AstExpr::FuncCast(c) => self.visit_expr(VisitExpr::Ast(&c.expr)),
            AstExpr::Aggregate(a) => a
                .args
                .iter()
                .try_for_each(|x| self.visit_expr(VisitExpr::Ast(x))),
            AstExpr::Window(w) => w
                .args
                .iter()
                .try_for_each(|x| self.visit_expr(VisitExpr::Ast(x))),
            AstExpr::Paren(p) => self.visit_expr(VisitExpr::Ast(p)),
            AstExpr::PatternIn(p) => {
                self.visit_expr(VisitExpr::Ast(&p.expr))?;
                p.list
                    .iter()
                    .try_for_each(|x| self.visit_expr(VisitExpr::Ast(x)))
            }
            AstExpr::PatternLike(p) => {
                self.visit_expr(VisitExpr::Ast(&p.expr))?;
                self.visit_expr(VisitExpr::Ast(&p.pattern))
            }
            AstExpr::PatternRegexp(p) => {
                self.visit_expr(VisitExpr::Ast(&p.expr))?;
                self.visit_expr(VisitExpr::Ast(&p.pattern))
            }
            AstExpr::Between(b) => {
                self.visit_expr(VisitExpr::Ast(&b.expr))?;
                self.visit_expr(VisitExpr::Ast(&b.left))?;
                self.visit_expr(VisitExpr::Ast(&b.right))
            }
            AstExpr::IsNull(x) => self.visit_expr(VisitExpr::Ast(&x.expr)),
            AstExpr::IsTruth(x) => self.visit_expr(VisitExpr::Ast(&x.expr)),
            AstExpr::Case(c) => {
                if let Some(v) = &c.value {
                    self.visit_expr(VisitExpr::Ast(v))?;
                }
                for w in &c.when_clauses {
                    // WhenClause: Enter's default branch, then Expr and Result; Leave does nothing.
                    self.as_scalar = true;
                    self.visit_expr(VisitExpr::Ast(&w.expr))?;
                    self.visit_expr(VisitExpr::Ast(&w.result))?;
                }
                if let Some(e) = &c.else_clause {
                    self.visit_expr(VisitExpr::Ast(e))?;
                }
                Ok(())
            }
            AstExpr::Variable(v) => match &v.value {
                Some(x) => self.visit_expr(VisitExpr::Ast(x)),
                None => Ok(()),
            },
            AstExpr::Row(r) => r
                .values
                .iter()
                .try_for_each(|x| self.visit_expr(VisitExpr::Ast(x))),
            AstExpr::SetCollation(s) => self.visit_expr(VisitExpr::Ast(&s.expr)),
            // DefaultExpr.Accept does not visit its name.
            AstExpr::Default(_) => Ok(()),
            AstExpr::MatchAgainst(m) => {
                for c in &m.column_names {
                    self.visit_column_name(c)?;
                }
                self.visit_expr(VisitExpr::Ast(&m.against))
            }
            AstExpr::Position(v) => match &v.p {
                Some(x) => self.visit_expr(VisitExpr::Ast(x)),
                None => Ok(()),
            },
            // Leaves & subquery nodes handled in `enter`.
            AstExpr::Value(_)
            | AstExpr::ParamMarker(_)
            | AstExpr::Subquery(_)
            | AstExpr::Exists(_)
            | AstExpr::CompareSubquery(_)
            | AstExpr::Values(_)
            | AstExpr::TableName(_)
            | AstExpr::TimeUnit(_)
            | AstExpr::GetFormatSelector(_)
            | AstExpr::TrimDirection(_)
            | AstExpr::Unported(_) => Ok(()),
        }
    }

    fn visit_children_local(&mut self, node: &AstExpr) -> Result<(), Error> {
        match node {
            AstExpr::Column(c) => self.visit_column_name(c),
            AstExpr::Binary(b) => {
                self.visit(&b.l)?;
                self.visit(&b.r)
            }
            AstExpr::Unary(u) => self.visit(&u.v),
            AstExpr::FuncCall(f) => f.args.iter().try_for_each(|a| self.visit(a)),
            AstExpr::FuncCast(c) => self.visit(&c.expr),
            AstExpr::Aggregate(a) => a.args.iter().try_for_each(|x| self.visit(x)),
            AstExpr::Window(w) => w.args.iter().try_for_each(|x| self.visit(x)),
            AstExpr::Paren(p) => self.visit(p),
            AstExpr::PatternIn(p) => {
                self.visit(&p.expr)?;
                p.list.iter().try_for_each(|x| self.visit(x))
            }
            AstExpr::PatternLike(p) => {
                self.visit(&p.expr)?;
                self.visit(&p.pattern)
            }
            AstExpr::PatternRegexp(p) => {
                self.visit(&p.expr)?;
                self.visit(&p.pattern)
            }
            AstExpr::Between(b) => {
                self.visit(&b.expr)?;
                self.visit(&b.left)?;
                self.visit(&b.right)
            }
            AstExpr::IsNull(x) => self.visit(&x.expr),
            AstExpr::IsTruth(x) => self.visit(&x.expr),
            AstExpr::Case(c) => {
                if let Some(v) = &c.value {
                    self.visit(v)?;
                }
                for w in &c.when_clauses {
                    // WhenClause: Enter's default branch, then Expr and Result; Leave does nothing.
                    self.as_scalar = true;
                    self.visit(&w.expr)?;
                    self.visit(&w.result)?;
                }
                if let Some(e) = &c.else_clause {
                    self.visit(e)?;
                }
                Ok(())
            }
            AstExpr::Variable(v) => match &v.value {
                Some(x) => self.visit(x),
                None => Ok(()),
            },
            AstExpr::Row(r) => r.values.iter().try_for_each(|x| self.visit(x)),
            AstExpr::SetCollation(s) => self.visit(&s.expr),
            // DefaultExpr.Accept does not visit its name.
            AstExpr::Default(_) => Ok(()),
            AstExpr::MatchAgainst(m) => {
                for c in &m.column_names {
                    self.visit_column_name(c)?;
                }
                self.visit(&m.against)
            }
            AstExpr::Position(v) => match &v.p {
                Some(x) => self.visit(x),
                None => Ok(()),
            },
            // Leaves & subquery nodes handled in `enter`.
            AstExpr::Value(_)
            | AstExpr::ParamMarker(_)
            | AstExpr::Subquery(_)
            | AstExpr::Exists(_)
            | AstExpr::CompareSubquery(_)
            | AstExpr::Values(_)
            | AstExpr::TableName(_)
            | AstExpr::TimeUnit(_)
            | AstExpr::GetFormatSelector(_)
            | AstExpr::TrimDirection(_)
            | AstExpr::Unported(_) => Ok(()),
        }
    }

    /// `*ast.ColumnName` as a node: `Enter`'s default branch, no children, `Leave` →
    /// `toColumn`.
    // glue: ast.ColumnName.Accept
    fn visit_column_name(&mut self, c: &ast::ColumnName) -> Result<(), Error> {
        self.as_scalar = true;
        self.to_column(c)
    }

    /// Enter implements Visitor interface. Returns Go's `skipChildren`.
    // go: expressionRewriter.Enter L2 (INSERT VALUES() is blocked-by:D09.15)
    fn enter(&mut self, in_expr: VisitExpr<'_, 'ast>) -> Result<bool, Error> {
        let in_node = in_expr.as_expr();
        match in_node {
            AstExpr::Aggregate(v) => {
                self.require_plan_ctx(in_node, "")?;
                let pc = self.plan_ctx.as_ref().expect("plan ctx");
                let (mut index, mut ok) = (-1isize, false);
                if let Some(m) = pc.aggr_map
                    && let Some(i) = m.get(&node_addr(&**v))
                {
                    (index, ok) = (*i, true);
                }
                if ok {
                    // index < 0 indicates this is a correlated aggregate belonging to outer query,
                    // for which a correlated column will be created later, so we append a null constant
                    // as a temporary result expression.
                    if index < 0 {
                        self.ctx_stack_append(Expr::Constant(new_null()).into_ref(), empty_name());
                    } else {
                        // index >= 0 indicates this is a regular aggregate column
                        let i = index as usize;
                        let col = Expr::Column((*self.schema_ref().columns[i]).clone()).into_ref();
                        let name = Arc::clone(&self.names_ref()[i]);
                        self.ctx_stack_append(col, name);
                    }
                    return Ok(true);
                }
                // replace correlated aggregate in sub-query with its corresponding correlated column
                if let Some(cor_col) = pc.builder.correlated_agg_mapper.get(&node_addr(&**v)) {
                    let expr = Expr::CorrelatedColumn((**cor_col).clone()).into_ref();
                    self.ctx_stack_append(expr, empty_name());
                    return Ok(true);
                }
                Err(ErrInvalidGroupFuncUse.clone())
            }
            AstExpr::Column(v) => {
                if let Some(pc) = self.plan_ctx.as_ref()
                    && let Some(index) = pc.builder.col_mapper.get(&node_addr(&**v))
                {
                    let i = *index;
                    let col = Expr::Column((*self.schema_ref().columns[i]).clone()).into_ref();
                    let name = Arc::clone(&self.names_ref()[i]);
                    self.ctx_stack_append(col, name);
                    return Ok(true);
                }
                Ok(false)
            }
            AstExpr::CompareSubquery(_) => {
                self.require_plan_ctx(in_node, "")?;
                let VisitExpr::Ast(AstExpr::CompareSubquery(v)) = in_expr else {
                    return Err(Error::plain(
                        "CompareSubquery requires an AST-backed PlanCtx rewrite",
                    ));
                };
                self.handle_compare_subquery(v)
            }
            AstExpr::Exists(_) => {
                self.require_plan_ctx(in_node, "")?;
                let VisitExpr::Ast(AstExpr::Exists(v)) = in_expr else {
                    return Err(Error::plain(
                        "ExistsSubquery requires an AST-backed PlanCtx rewrite",
                    ));
                };
                self.handle_exist_subquery(v)
            }
            AstExpr::PatternIn(v) => {
                if v.sel.is_some() {
                    self.require_plan_ctx(in_node, "")?;
                    let VisitExpr::Ast(AstExpr::PatternIn(pv)) = in_expr else {
                        return Err(Error::plain(
                            "IN subquery requires an AST-backed PlanCtx rewrite",
                        ));
                    };
                    let sel = pv.sel.as_ref().expect("sel is Some");
                    return self.handle_in_subquery(pv, sel);
                }
                if v.list.len() != 1 {
                    // IN-list operands are scalar expression children. A nested IN-subquery on the left
                    // must therefore append its boolean result for this parent IN expression.
                    self.as_scalar = true;
                    return Ok(false);
                }
                // For 10 in ((select * from t)), the parser won't set v.Sel.
                // So we must process this case here.
                if unwrap_paren_subquery(&v.list).is_some() {
                    self.require_plan_ctx(in_node, "")?;
                    let VisitExpr::Ast(AstExpr::PatternIn(pv)) = in_expr else {
                        return Err(Error::plain(
                            "IN subquery requires an AST-backed PlanCtx rewrite",
                        ));
                    };
                    let sel = unwrap_paren_subquery(&pv.list).expect("subquery");
                    return self.handle_in_subquery(pv, sel);
                }
                Ok(false)
            }
            AstExpr::Subquery(_) => {
                self.require_plan_ctx(in_node, "")?;
                let VisitExpr::Ast(AstExpr::Subquery(v)) = in_expr else {
                    return Err(Error::plain(
                        "Subquery requires an AST-backed PlanCtx rewrite",
                    ));
                };
                self.handle_scalar_subquery(v)
            }
            AstExpr::Paren(_) => Ok(false),
            AstExpr::Values(_) => {
                self.require_plan_ctx(in_node, "")?;
                // glue: blocked-by:D09.15 (VALUES(col) is INSERT ... ON DUPLICATE KEY UPDATE's)
                Err(blocked(
                    "D09.15",
                    "VALUES(col) (NewValuesFunc, used by INSERT ... ON DUPLICATE KEY UPDATE)",
                ))
            }
            AstExpr::Window(v) => {
                self.require_plan_ctx(in_node, "")?;
                let pc = self.plan_ctx.as_ref().expect("plan ctx");
                let index = pc.window_map.and_then(|m| m.get(&node_addr(&**v)).copied());
                let Some(index) = index else {
                    return Err(ErrWindowInvalidWindowFuncUse
                        .gen_with_stack_by_args(go_args![v.name.to_lowercase()]));
                };
                let i = index as usize;
                let col = Expr::Column((*self.schema_ref().columns[i]).clone()).into_ref();
                let name = Arc::clone(&self.names_ref()[i]);
                self.ctx_stack_append(col, name);
                Ok(true)
            }
            AstExpr::FuncCall(v) => {
                self.as_scalar = true;
                let l = v.fn_name.l();
                if in_set(DisableFoldFunctions, &l) {
                    self.disable_fold_counter += 1;
                }
                if in_set(TryFoldFunctions, &l) {
                    self.try_fold_counter += 1;
                }
                Ok(false)
            }
            AstExpr::Case(_) => {
                self.as_scalar = true;
                if in_set(DisableFoldFunctions, "case") {
                    self.disable_fold_counter += 1;
                }
                if in_set(TryFoldFunctions, "case") {
                    self.try_fold_counter += 1;
                }
                Ok(false)
            }
            AstExpr::Binary(v) => {
                self.as_scalar = true;
                if v.op == Op::LogicAnd || v.op == Op::LogicOr {
                    self.try_fold_counter += 1;
                }
                Ok(false)
            }
            AstExpr::SetCollation(_) => {
                // Do nothing
                Ok(false)
            }
            _ => {
                self.as_scalar = true;
                Ok(false)
            }
        }
    }

    /// adjustUTF8MB4Collation.
    // go: expressionRewriter.adjustUTF8MB4Collation L1
    fn adjust_utf8mb4_collation(&self, tp: &mut FieldType) {
        if tp.get_flag() & UnderScoreCharsetFlag > 0 && CharsetUTF8MB4 == tp.get_charset() {
            tp.set_collate(&self.sctx.get_default_collation_for_utf8mb4());
        }
    }

    /// Leave implements Visitor interface.
    // go: expressionRewriter.Leave L2 (DEFAULT(), GROUPING() and ORDER BY ? are stubs, spec §4)
    fn leave(&mut self, in_node: &AstExpr) -> Result<(), Error> {
        match in_node {
            AstExpr::Aggregate(v) => {
                // Table-read SELECT privilege is registered unconditionally at DataSource and
                // PointGet boundaries (specs/D04.1-privilege/spec.md §5.2 item 1, §5.3 item 2,
                // ruling R29), superseding Go's case-sensitive `collectPrivsForCount` patch.
                // For lowercase `count` (`v.f == AggFuncCount`, exact Go condition at
                // expression_rewriter.go:1517), Go's `collectPrivsForCount` would also register
                // `(db, table, "*")`, so clear `table_read_check_only` on any table not already
                // present in Go's column visit order (#892).
                if v.f == tidb_parser::ast::funcs::AggFuncCount {
                    self.unmark_table_read_check_for_count()?;
                }
            }
            AstExpr::Column(_)
            | AstExpr::Paren(_)
            | AstExpr::Subquery(_)
            | AstExpr::Exists(_)
            | AstExpr::CompareSubquery(_)
            | AstExpr::Values(_)
            | AstExpr::Window(_) => {}
            AstExpr::Value(v) => {
                // set right not null flag for constant value
                let go_val = value_expr_go_value(v);
                let mut ret_type = FieldType::default();
                default_type_for_value(&go_val, &mut ret_type, v.charset, v.collate);
                if v.underscore_charset {
                    // The parser's `UNDERSCORE_CHARSET` productions (`tp.SetCharset` /
                    // `SetCollate` / `AddFlag` after `NewValueExpr`).
                    ret_type.set_charset(v.charset);
                    ret_type.set_collate(v.collate);
                    ret_type.add_flag(UnderScoreCharsetFlag);
                    if ret_type.get_collate() == tidb_parser::gocharset::CollationBin {
                        ret_type.add_flag(mysql::BinaryFlag);
                    }
                }
                let mut datum = value_expr_datum(v);
                if datum.is_null() {
                    ret_type.del_flag(NotNullFlag);
                } else {
                    ret_type.add_flag(NotNullFlag);
                }
                let val = datum.get_value();
                datum.set_value(val, &ret_type);
                let mut value = Constant::new(datum, ret_type);
                init_constant_repertoire(&*self.eval_ctx(), &mut value);
                // Go adjusts `retType` after the constant took it by pointer: the constant's
                // type changes too.
                let mut tp = std::mem::take(&mut value.ret_type);
                self.adjust_utf8mb4_collation(&mut tp);
                value.ret_type = tp;
                self.ctx_stack_append(Expr::Constant(value).into_ref(), empty_name());
            }
            AstExpr::ParamMarker(v) => self.to_param_marker(v)?,
            AstExpr::Variable(v) => {
                if v.is_system {
                    self.require_plan_ctx(
                        in_node,
                        "accessing system variable requires plan context",
                    )?;
                    self.rewrite_system_variable(v)?;
                } else {
                    self.rewrite_user_variable(v)?;
                }
            }
            AstExpr::FuncCall(v) => {
                let l = v.fn_name.l();
                if l == fnames::Grouping {
                    self.require_plan_ctx(in_node, "grouping function requires plan context")?;
                    self.func_call_to_expression_with_plan_ctx(v)?;
                    return Ok(());
                }
                if in_set(TryFoldFunctions, &l) {
                    self.try_fold_counter -= 1;
                }
                self.func_call_to_expression(v)?;
                if in_set(DisableFoldFunctions, &l) {
                    self.disable_fold_counter -= 1;
                }
            }
            AstExpr::TableName(v) => self.to_table(v),
            AstExpr::Unary(v) => self.unary_op_to_expression(v)?,
            AstExpr::Binary(v) => {
                if v.op == Op::LogicAnd || v.op == Op::LogicOr {
                    self.try_fold_counter -= 1;
                }
                self.binary_op_to_expression(v)?;
            }
            AstExpr::Between(v) => self.between_to_expression(v)?,
            AstExpr::Case(v) => {
                if in_set(TryFoldFunctions, "case") {
                    self.try_fold_counter -= 1;
                }
                self.case_to_expression(v)?;
                if in_set(DisableFoldFunctions, "case") {
                    self.disable_fold_counter -= 1;
                }
            }
            AstExpr::FuncCast(v) => {
                let tp = cast_target_type(&v.tp)?;
                if tp.is_array() && !self.allow_build_cast_array {
                    return Err(ErrNotSupportedYet.gen_with_stack_by_args(go_args![
                        "Use of CAST( .. AS .. ARRAY) outside of functional index in CREATE(non-SELECT)/ALTER TABLE or in general expressions"
                    ]));
                }
                let arg = Arc::clone(self.ctx_stack.last().expect("cast argument"));
                check_args_not_multi_column_row(std::slice::from_ref(&arg))?;

                // check the decimal precision of "CAST(AS TIME)".
                self.check_time_precision(&tp)?;

                let tp_eval_type = tp.eval_type();
                let tp_charset = tp.get_charset().to_owned();
                let mut cast_function =
                    build_cast_function_with_check(self.sctx, arg, tp, false, v.explicit_char_set)?;
                if tp_eval_type == ETString {
                    set_coercibility(&cast_function, CoercibilityImplicit);
                    if tp_charset == tidb_parser::gocharset::CharsetASCII {
                        set_repertoire(&mut cast_function, ASCII);
                    } else {
                        set_repertoire(&mut cast_function, UNICODE);
                    }
                } else {
                    set_coercibility(&cast_function, CoercibilityNumeric);
                    set_repertoire(&mut cast_function, ASCII);
                }

                let n = self.ctx_stack.len();
                self.ctx_stack[n - 1] = cast_function;
                self.ctx_name_stk[n - 1] = empty_name();
            }
            AstExpr::PatternLike(v) => self.pattern_like_or_ilike_to_expression(v)?,
            AstExpr::PatternRegexp(v) => self.regexp_to_scalar_func(v)?,
            AstExpr::Row(v) => self.row_to_scalar_func(v)?,
            AstExpr::PatternIn(v) => {
                if v.sel.is_none() && unwrap_paren_subquery(&v.list).is_none() {
                    self.in_to_expression(v.list.len(), v.not)?;
                }
            }
            AstExpr::Position(v) => {
                self.require_plan_ctx(in_node, "")?;
                self.position_to_scalar_func(v)?;
            }
            AstExpr::IsNull(v) => self.is_null_to_expression(v)?,
            AstExpr::IsTruth(v) => self.is_true_to_scalar_func(v)?,
            AstExpr::Default(v) => {
                if self.plan_ctx.is_none() {
                    let Some(src_tbl) = self.source_table else {
                        return Err(go_errorf(
                            "Unsupported expr %s when source table not provided",
                            go_args!["*ast.DefaultExpr"],
                        ));
                    };
                    self.eval_default_expr_for_table(v, src_tbl)?;
                } else {
                    self.eval_default_expr_with_plan_ctx(v)?;
                }
            }
            // TODO: Perhaps we don't need to transcode these back to generic integers/strings
            AstExpr::TrimDirection(d) => {
                let c = Constant::new(new_int_datum(*d as i64), new_field_type(TypeTiny));
                self.ctx_stack_append(Expr::Constant(c).into_ref(), empty_name());
            }
            AstExpr::TimeUnit(u) => {
                let c = Constant::new(new_string_datum(u.as_str()), new_field_type(TypeVarchar));
                self.ctx_stack_append(Expr::Constant(c).into_ref(), empty_name());
            }
            AstExpr::GetFormatSelector(s) => {
                let c = Constant::new(new_string_datum(s.as_str()), new_field_type(TypeVarchar));
                self.ctx_stack_append(Expr::Constant(c).into_ref(), empty_name());
            }
            AstExpr::SetCollation(v) => self.set_collation(v)?,
            AstExpr::Unported(_) => {
                // glue: blocked-by:D09.15 (DML/DDL/CALL expression placeholder not reached on read path)
                return Err(blocked(
                    "D09.15",
                    "an expression node the parser does not model yet",
                ));
            }
            AstExpr::MatchAgainst(_) => {
                return Err(go_errorf(
                    "UnknownType: %s",
                    go_args![node_type_name(in_node)],
                ));
            }
        }
        Ok(())
    }

    /// The `*ast.SetCollationExpr` branch of `Leave`.
    // glue: a branch of expressionRewriter.Leave
    fn set_collation(&mut self, v: &ast::SetCollationExpr) -> Result<(), Error> {
        let ectx = self.eval_ctx();
        let n = self.ctx_stack.len();
        let mut arg = Arc::clone(&self.ctx_stack[n - 1]);
        let arg_tp = arg.get_type(&*ectx).into_owned();
        if new_collation_enabled() {
            // TODO(bb7133): use charset.ValidCharsetAndCollation when its bug is fixed.
            let coll_info = get_collation_by_name(&v.collate)?;
            let mut chs = arg_tp.get_charset().to_owned();
            // if the field is json, the charset is always utf8mb4.
            if arg_tp.get_type() == TypeJSON {
                chs = mysql::UTF8MB4Charset.to_owned();
            }
            if !chs.is_empty() && coll_info.charset_name != chs {
                return Err(ErrCollationCharsetMismatch
                    .gen_with_stack_by_args(go_args![coll_info.name.clone(), chs]));
            }
        }
        // SetCollationExpr sets the collation explicitly, even when the evaluation type of the expression is non-string.
        if matches!(&*arg, Expr::Column(_)) || arg_tp.get_type() == TypeJSON {
            if arg_tp.get_type() == TypeEnum || arg_tp.get_type() == TypeSet {
                return Err(tidb_base::dbterror::plannererrors::ErrNotSupportedYet
                    .gen_with_stack_by_args(go_args!["use collate clause for enum or set"]));
            }
            // Wrap a cast here to avoid changing the original FieldType of the column expression.
            let mut expr_type = arg_tp.clone();
            // if arg type is json, we should cast it to longtext if there is collate clause.
            if arg_tp.get_type() == TypeJSON {
                expr_type = new_field_type(TypeLongBlob);
                expr_type.set_charset(mysql::UTF8MB4Charset);
            }
            expr_type.set_collate(&v.collate);
            let casted = build_cast_function(self.sctx, arg, expr_type)?;
            arg = Arc::clone(&casted);
            self.ctx_stack_pop(1);
            self.ctx_stack_append(casted, empty_name());
        } else {
            // For constant and scalar function, we can set its collate directly.
            // Go writes through the shared pointer; the node is the rewriter's own
            // (spec §3 item 9). A constant from a parameter marker keeps its type in Go's
            // `GetType` too (`with_type_mut` skips it).
            let n = self.ctx_stack.len();
            let collate = v.collate.clone();
            set_type_collate(&mut self.ctx_stack[n - 1], &collate);
            arg = Arc::clone(&self.ctx_stack[n - 1]);
        }
        let n = self.ctx_stack.len();
        set_coercibility(&self.ctx_stack[n - 1], CoercibilityExplicit);
        let arg_tp = arg.get_type(&*ectx).into_owned();
        set_charset_and_collation(
            &mut self.ctx_stack[n - 1],
            arg_tp.get_charset(),
            arg_tp.get_collate(),
        );
        Ok(())
    }

    // go: expressionRewriter.rewriteUserVariable L1
    fn rewrite_user_variable(&mut self, v: &ast::VariableExpr) -> Result<(), Error> {
        let stk_len = self.ctx_stack.len();
        let name = tidb_base::gostd::to_lower(&v.name);
        let eval_ctx = self.eval_ctx();
        if v.value.is_some() {
            let opt_key = tidb_sessionctx::exprctx::OptPropSessionVars;
            if !eval_ctx.get_optional_prop_set().contains(opt_key) {
                return Err(tidb_base::errors::new(format!(
                    "rewriting user variable requires '{}' in evalCtx",
                    opt_key.string()
                )));
            }
            let session_vars =
                tidb_sessionctx::expropt::SessionVarsPropReader.get_session_vars(&*eval_ctx)?;
            let rhs = Arc::clone(&self.ctx_stack[stk_len - 1]);
            let tp = rhs.get_type(&*eval_ctx).into_owned();
            drop(eval_ctx);
            let name_const = Expr::Constant(datum_to_constant(
                new_string_datum(name.as_bytes().to_vec()),
                mysql::TypeString,
                0,
            ))
            .into_ref();
            let f = self.new_function(fnames::SetVar, tp.clone(), vec![name_const, rhs])?;
            self.ctx_stack[stk_len - 1] = f;
            self.ctx_name_stk[stk_len - 1] = empty_name();
            // Store the field type of the variable into SessionVars.UserVarTypes.
            // Normally we can infer the type from SessionVars.User, but we need SessionVars.UserVarTypes when
            // GetVar has not been executed to fill the SessionVars.Users.
            session_vars.user_vars().set_user_var_type(&name, tp);
            return Ok(());
        }
        let tp = eval_ctx
            .get_user_vars_reader()
            .get_user_var_type(&name)
            .unwrap_or_else(|| {
                let mut ft = FieldType::new(mysql::TypeVarString);
                ft.set_flen(mysql::MaxFieldVarCharLength);
                ft
            });
        drop(eval_ctx);
        let name_const = Expr::Constant(datum_to_constant(
            new_string_datum(name.as_bytes().to_vec()),
            mysql::TypeString,
            0,
        ))
        .into_ref();
        let f = self.new_function(fnames::GetVar, tp, vec![name_const])?;
        set_coercibility(&f, tidb_expression::CoercibilityImplicit);
        self.ctx_stack_append(f, empty_name());
        Ok(())
    }

    /// newFunctionWithInit chooses which expression.NewFunctionImpl() will be used.
    ///
    /// `BuiltinFunctionUsageInc` is telemetry (spec §5 item 2).
    // go: expressionRewriter.rewriteSystemVariable L2 (the SEM check is append_visit_info_of_invisible_sys_var)
    fn rewrite_system_variable(&mut self, v: &ast::VariableExpr) -> Result<(), Error> {
        let name = v.name.to_lowercase();
        // Go appends this after the unknown-variable error, which drops the visit info anyway.
        if let Some(pc) = self.plan_ctx.as_mut() {
            crate::core::planbuilder::append_visit_info_of_invisible_sys_var(
                &mut pc.builder.visit_info,
                &name,
            );
        }
        let Some(vars) = self.plan_ctx.as_mut().and_then(|pc| pc.vars_mut()) else {
            return Err(tidb_base::errors::new(
                "session vars required for system variable rewrite",
            ));
        };
        let Some(sys_var) = tidb_sessionctx::variable::get_sys_var(&name) else {
            let mut err = tidb_sessionctx::variable::error::ErrUnknownSystemVar
                .fast_gen_by_args(go_args![name.clone()]);
            if let Err(removed) =
                tidb_sessionctx::variable::removed::check_sys_var_is_removed(&name)
            {
                // Removed vars still return an error, but we customize it from
                // "unknown" to an explanation of why it is not supported.
                // This is important so users at least know they had the name correct.
                err = removed;
            }
            return Err(err);
        };
        if sys_var.is_noop && !vars.is_noop_variables_enabled() {
            // The variable does nothing, append a warning to the statement output.
            vars.stmt_ctx().append_warning(
                tidb_base::dbterror::plannererrors::ErrGettingNoopVariable
                    .fast_gen_by_args(go_args![sys_var.name.to_owned()]),
            );
        }
        if v.explicit_scope && !sys_var.has_none_scope() {
            if v.is_global && !(sys_var.has_global_scope() || sys_var.has_instance_scope()) {
                return Err(tidb_sessionctx::variable::error::ErrIncorrectScope
                    .gen_with_stack_by_args(go_args![name, "SESSION"]));
            }
            if !v.is_global && !sys_var.has_session_scope() {
                return Err(tidb_sessionctx::variable::error::ErrIncorrectScope
                    .gen_with_stack_by_args(go_args![name, "GLOBAL"]));
            }
        }
        let val = if sys_var.has_none_scope() {
            sys_var.value.clone()
        } else if v.is_global {
            vars.get_global_system_var(&name)?
        } else {
            vars.get_session_or_global_system_var(&name)?
        };
        let (native_val, native_type, native_flag) = sys_var.get_native_val_type(&val);
        let mut e = datum_to_constant(native_val, native_type, native_flag);
        match native_type {
            mysql::TypeVarString => {
                let (charset, _) =
                    vars.get_system_var(tidb_sessionctx::variable::names::CharacterSetConnection);
                e.ret_type.set_charset(&charset);
                let (collate, _) =
                    vars.get_system_var(tidb_sessionctx::variable::names::CollationConnection);
                e.ret_type.set_collate(&collate);
            }
            mysql::TypeLong | mysql::TypeLonglong => {
                e.ret_type.set_charset(CharsetBin);
                e.ret_type.set_collate(CollationBin);
            }
            _ => {
                return Err(go_errorf(
                    "Not supported type(%x) in GetNativeValType() function",
                    go_args![i64::from(native_type)],
                ));
            }
        }
        self.ctx_stack_append(Expr::Constant(e).into_ref(), empty_name());
        Ok(())
    }

    // go: expressionRewriter.newFunctionWithInit L2 (no builtin function usage telemetry)
    fn new_function_with_init(
        &mut self,
        func_name: &str,
        ret_type: FieldType,
        init: Option<ScalarFunctionCallBack<'_>>,
        args: Vec<ExprRef>,
    ) -> Result<ExprRef, Error> {
        if init.is_some() {
            new_function_with_init(self.sctx, func_name, ret_type, init, args)
        } else if self.disable_fold_counter > 0 {
            new_function_base(self.sctx, func_name, ret_type, args)
        } else if self.try_fold_counter > 0 {
            new_function_try_fold(self.sctx, func_name, ret_type, args)
        } else {
            new_function(self.sctx, func_name, ret_type, args)
        }
    }

    /// newFunction is being redirected to newFunctionWithInit.
    // go: expressionRewriter.newFunction L1
    fn new_function(
        &mut self,
        func_name: &str,
        ret_type: FieldType,
        args: Vec<ExprRef>,
    ) -> Result<ExprRef, Error> {
        self.new_function_with_init(func_name, ret_type, None, args)
    }

    // go: expressionRewriter.checkTimePrecision L1
    fn check_time_precision(&self, ft: &FieldType) -> Result<(), Error> {
        if ft.eval_type() == ETDuration && ft.get_decimal() > MaxFsp {
            return Err(ErrTooBigPrecision.gen_with_stack_by_args(go_args![
                ft.get_decimal() as i64,
                "CAST",
                MaxFsp as i64
            ]));
        }
        Ok(())
    }

    // go: expressionRewriter.useCache L1
    fn use_cache(&self) -> bool {
        self.sctx.is_use_cache()
    }

    // go: expressionRewriter.unaryOpToExpression L1
    fn unary_op_to_expression(&mut self, v: &ast::UnaryOperationExpr) -> Result<(), Error> {
        let stk_len = self.ctx_stack.len();
        let op = match v.op {
            Op::Plus => {
                // expression (+ a) is equal to a
                return Ok(());
            }
            Op::Minus => fnames::UnaryMinus,
            Op::BitNeg => fnames::BitNeg,
            Op::Not | Op::Not2 => fnames::UnaryNot,
            _ => {
                return Err(go_errorf("Unknown Unary Op %s", go_args!["opcode.Op"]));
            }
        };
        if get_row_len(&self.ctx_stack[stk_len - 1]) != 1 {
            return Err(ErrOperandColumns.gen_with_stack_by_args(go_args![1i64]));
        }
        let arg = Arc::clone(&self.ctx_stack[stk_len - 1]);
        self.ctx_stack[stk_len - 1] = self.new_function(op, FieldType::default(), vec![arg])?;
        self.ctx_name_stk[stk_len - 1] = empty_name();
        Ok(())
    }

    // go: expressionRewriter.binaryOpToExpression L1
    fn binary_op_to_expression(&mut self, v: &ast::BinaryOperationExpr) -> Result<(), Error> {
        let stk_len = self.ctx_stack.len();
        let l = Arc::clone(&self.ctx_stack[stk_len - 2]);
        let r = Arc::clone(&self.ctx_stack[stk_len - 1]);
        let function = match v.op {
            Op::EQ | Op::NE | Op::NullEQ | Op::GT | Op::GE | Op::LT | Op::LE => {
                self.construct_binary_op_function(&l, &r, op_name(v.op))?
            }
            _ => {
                let l_len = get_row_len(&l);
                let r_len = get_row_len(&r);
                if l_len != 1 || r_len != 1 {
                    return Err(ErrOperandColumns.gen_with_stack_by_args(go_args![1i64]));
                }
                self.new_function(op_name(v.op), new_field_type(TypeUnspecified), vec![l, r])?
            }
        };
        self.ctx_stack_pop(2);
        self.ctx_stack_append(function, empty_name());
        Ok(())
    }

    // go: expressionRewriter.notToExpression L1
    fn not_to_expression(
        &mut self,
        has_not: bool,
        op: &str,
        tp: FieldType,
        args: Vec<ExprRef>,
    ) -> Result<ExprRef, Error> {
        let op_func = self.new_function(op, tp.clone(), args)?;
        if !has_not {
            return Ok(op_func);
        }
        self.new_function(fnames::UnaryNot, tp, vec![op_func])
    }

    // go: expressionRewriter.isNullToExpression L1
    fn is_null_to_expression(&mut self, v: &ast::IsNullExpr) -> Result<(), Error> {
        let stk_len = self.ctx_stack.len();
        if get_row_len(&self.ctx_stack[stk_len - 1]) != 1 {
            return Err(ErrOperandColumns.gen_with_stack_by_args(go_args![1i64]));
        }
        let arg = Arc::clone(&self.ctx_stack[stk_len - 1]);
        let function =
            self.not_to_expression(v.not, fnames::IsNull, FieldType::default(), vec![arg])?;
        self.ctx_stack_pop(1);
        self.ctx_stack_append(function, empty_name());
        Ok(())
    }

    // go: expressionRewriter.positionToScalarFunc L1
    fn position_to_scalar_func(&mut self, v: &ast::PositionExpr) -> Result<(), Error> {
        let mut pos = v.n as isize;
        let mut str_ = pos.to_string();
        let mut err: Option<Error> = None;
        if v.p.is_some() {
            let stk_len = self.ctx_stack.len();
            let val = Arc::clone(&self.ctx_stack[stk_len - 1]);
            str_ = "?".to_owned();
            match get_int_from_constant(&*self.eval_ctx(), &val) {
                Ok((int_num, is_null)) => {
                    if is_null {
                        return Ok(());
                    }
                    pos = int_num as isize;
                    self.ctx_stack_pop(1);
                }
                Err(e) => err = Some(e),
            }
        }
        let pc = self.plan_ctx.as_ref().expect("plan ctx");
        let schema_cols = &self.schema_ref().columns;
        if err.is_none()
            && pos > 0
            && (pos as usize) <= schema_cols.len()
            && !schema_cols[pos as usize - 1].is_hidden
        {
            let i = pos as usize - 1;
            let col = Expr::Column((*schema_cols[i]).clone()).into_ref();
            let name = Arc::clone(&self.names_ref()[i]);
            self.ctx_stack_append(col, name);
            Ok(())
        } else {
            Err(ErrUnknownColumn
                .gen_with_stack_by_args(go_args![str_, clause_msg(pc.builder.cur_clause)]))
        }
    }

    // go: expressionRewriter.isTrueToScalarFunc L1
    fn is_true_to_scalar_func(&mut self, v: &ast::IsTruthExpr) -> Result<(), Error> {
        let stk_len = self.ctx_stack.len();
        let mut op = fnames::IsTruthWithoutNull;
        if v.true_ == 0 {
            op = fnames::IsFalsity;
        }
        if get_row_len(&self.ctx_stack[stk_len - 1]) != 1 {
            return Err(ErrOperandColumns.gen_with_stack_by_args(go_args![1i64]));
        }
        let arg = Arc::clone(&self.ctx_stack[stk_len - 1]);
        let function = self.not_to_expression(v.not, op, FieldType::default(), vec![arg])?;
        self.ctx_stack_pop(1);
        self.ctx_stack_append(function, empty_name());
        Ok(())
    }

    /// inToExpression converts in expression to a scalar function. The argument lLen means the length of in list.
    /// The argument not means if the expression is not in. The tp stands for the expression type, which is always bool.
    /// a in (b, c, d) will be rewritten as `(a = b) or (a = c) or (a = d)`.
    ///
    /// Go's `args` aliases the top of `ctxStack`: the refined constants are written into
    /// the stack, as here.
    // go: expressionRewriter.inToExpression L1
    fn in_to_expression(&mut self, l_len: usize, not: bool) -> Result<(), Error> {
        let tp = FieldType::default();
        let ectx = self.eval_ctx();
        let stk_len = self.ctx_stack.len();
        let base = stk_len - l_len - 1;
        let l = get_row_len(&self.ctx_stack[base]);
        for i in 0..l_len {
            if l != get_row_len(&self.ctx_stack[stk_len - l_len + i]) {
                return Err(ErrOperandColumns.gen_with_stack_by_args(go_args![l as i64]));
            }
        }
        let left_ft = self.ctx_stack[base].get_type(&*ectx).into_owned();
        let (left_et, left_is_null) = (left_ft.eval_type(), left_ft.get_type() == TypeNull);
        if left_is_null {
            self.ctx_stack_pop(l_len + 1);
            self.ctx_stack_append(Expr::Constant(new_null()).into_ref(), empty_name());
            return Ok(());
        }
        if left_et == ETInt {
            for i in base + 1..stk_len {
                if !matches!(&*self.ctx_stack[i], Expr::Constant(_)) {
                    continue;
                }
                if maybe_over_optimized4_plan_cache(
                    self.sctx,
                    std::slice::from_ref(&self.ctx_stack[i]),
                ) {
                    if self.ctx_stack[i].get_type(&*ectx).eval_type() == ETInt {
                        continue; // no need to refine it
                    }
                    let c_str = self.ctx_stack[i].string_with_ctx(&*ectx, RedactLogDisable);
                    self.sctx.set_skip_plan_cache(&format!(
                        "'{}' may be converted to INT",
                        String::from_utf8_lossy(&c_str)
                    ));
                    remove_mutable_const(self.sctx, std::slice::from_mut(&mut self.ctx_stack[i]))?;
                }
                let Expr::Constant(c) = &*self.ctx_stack[i] else {
                    continue;
                };
                let (refined, is_exceptional) =
                    refine_compared_constant(self.sctx, left_ft.clone(), c, Op::EQ);
                if !is_exceptional {
                    self.ctx_stack[i] = Expr::Constant(refined).into_ref();
                }
            }
        }
        let mut all_same_type = true;
        for i in base + 1..stk_len {
            let arg = &self.ctx_stack[i];
            if arg.get_type(&*ectx).get_type() != TypeNull
                && get_accurate_cmp_type(&*ectx, &self.ctx_stack[base], arg) != left_et
            {
                all_same_type = false;
                break;
            }
        }
        let function = if all_same_type && l == 1 && l_len > 1 {
            let args = self.ctx_stack[base..].to_vec();
            self.not_to_expression(not, fnames::In, tp, args)?
        } else {
            // If we rewrite IN to EQ, we need to decide what's the collation EQ uses.
            let coll = self.derive_collation_for_in(l, l_len, base)?;
            self.cast_collation_for_in(l, l_len, stk_len, coll.as_ref())?;
            let mut eq_functions = Vec::with_capacity(l_len);
            let left = Arc::clone(&self.ctx_stack[base]);
            for i in stk_len - l_len..stk_len {
                let right = Arc::clone(&self.ctx_stack[i]);
                let expr = self.construct_binary_op_function(&left, &right, fnames::EQ)?;
                eq_functions.push(expr);
            }
            let mut f = compose_dnf_condition(self.sctx, &eq_functions).expect("non-empty");
            if not {
                f = self.new_function(fnames::UnaryNot, tp, vec![f])?;
            }
            f
        };
        self.ctx_stack_pop(l_len + 1);
        self.ctx_stack_append(function, empty_name());
        Ok(())
    }

    /// deriveCollationForIn derives collation for in expression.
    /// We don't handle the cases if the element is a tuple, such as (a, b, c) in ((x1, y1, z1), (x2, y2, z2)).
    // go: expressionRewriter.deriveCollationForIn L1
    fn derive_collation_for_in(
        &self,
        col_len: usize,
        _elem_cnt: usize,
        base: usize,
    ) -> Result<Option<ExprCollation>, Error> {
        if col_len == 1 {
            // a in (x, y, z) => coll[0]
            let coll2 = check_and_derive_collation_from_exprs(
                self.sctx,
                "IN",
                ETInt,
                &self.ctx_stack[base..],
            )?;
            return Ok(Some(coll2));
        }
        Ok(None)
    }

    /// castCollationForIn casts collation info for arguments in the `in clause` to make sure the used collation is correct after we
    /// rewrite it to equal expression.
    // go: expressionRewriter.castCollationForIn L1
    fn cast_collation_for_in(
        &mut self,
        col_len: usize,
        elem_cnt: usize,
        stk_len: usize,
        coll: Option<&ExprCollation>,
    ) -> Result<(), Error> {
        // We don't handle the cases if the element is a tuple, such as (a, b, c) in ((x1, y1, z1), (x2, y2, z2)).
        if col_len != 1 {
            return Ok(());
        }
        if !new_collation_enabled() {
            // This function will apply CoercibilityExplicit to the casted expression, but some checks(during ColumnSubstituteImpl) is missed when the new
            // collation is disabled, then lead to panic.
            // To work around this issue, we can skip the function, it should be good since the collation is disabled.
            return Ok(());
        }
        let coll = coll.expect("derived for one column");
        let ectx = self.eval_ctx();
        for i in stk_len - elem_cnt..stk_len {
            // todo: consider refining the code and reusing expression.BuildCollationFunction here
            let ft = self.ctx_stack[i].get_type(&*ectx).into_owned();
            if ft.eval_type() == ETString {
                if let Expr::ScalarFunction(f) = &*self.ctx_stack[i]
                    && f.func_name.l == fnames::RowFunc
                {
                    continue;
                }
                // Don't convert it if it's charset is binary. So that we don't convert 0x12 to a string.
                if ft.get_collate() == coll.collation {
                    continue;
                }
                let mut tp = ft.clone();
                if ft.hybrid() {
                    if get_accurate_cmp_type(
                        &*ectx,
                        &self.ctx_stack[stk_len - elem_cnt - 1],
                        &self.ctx_stack[i],
                    ) != ETString
                    {
                        continue;
                    }
                    tp = new_field_type(TypeVarString);
                } else if coll.charset == CharsetBin {
                    // When cast character string to binary string, if we still use fixed length representation,
                    // then 0 padding will be used, which can affect later execution.
                    // On the other hand, we can not directly return origin expr back,
                    // since we need binary collation to do string comparison later.
                    // Here we use VarString type of cast, i.e `cast(a as binary)`, to avoid this problem.
                    tp.set_type(TypeVarString);
                }
                tp.set_charset(&coll.charset);
                tp.set_collate(&coll.collation);
                let arg = Arc::clone(&self.ctx_stack[i]);
                self.ctx_stack[i] = build_cast_function(self.sctx, arg, tp)?;
                set_coercibility(&self.ctx_stack[i], CoercibilityExplicit);
            }
        }
        Ok(())
    }

    // go: expressionRewriter.caseToExpression L1
    fn case_to_expression(&mut self, v: &ast::CaseExpr) -> Result<(), Error> {
        let stk_len = self.ctx_stack.len();
        let mut args_len = 2 * v.when_clauses.len();
        if v.else_clause.is_some() {
            args_len += 1;
        }
        check_args_not_multi_column_row(&self.ctx_stack[stk_len - args_len..])?;

        // value                          -> ctxStack[stkLen-argsLen-1]
        // when clause(condition, result) -> ctxStack[stkLen-argsLen:stkLen-1];
        // else clause                    -> ctxStack[stkLen-1]
        let args: Vec<ExprRef>;
        if v.value.is_some() {
            // args:  eq scalar func(args: value, condition1), result1,
            //        eq scalar func(args: value, condition2), result2,
            //        ...
            //        else clause
            let value = Arc::clone(&self.ctx_stack[stk_len - args_len - 1]);
            let mut a = Vec::with_capacity(args_len);
            let mut i = stk_len - args_len;
            while i + 1 < stk_len {
                let cond = Arc::clone(&self.ctx_stack[i]);
                let arg = self.new_function(
                    fnames::EQ,
                    new_field_type(TypeTiny),
                    vec![Arc::clone(&value), cond],
                )?;
                a.push(arg);
                a.push(Arc::clone(&self.ctx_stack[i + 1]));
                i += 2;
            }
            if v.else_clause.is_some() {
                a.push(Arc::clone(&self.ctx_stack[stk_len - 1]));
            }
            args = a;
            args_len += 1; // for trimming the value element later
        } else {
            // args:  condition1, result1,
            //        condition2, result2,
            //        ...
            //        else clause
            args = self.ctx_stack[stk_len - args_len..].to_vec();
        }
        let function = self.new_function(fnames::Case, FieldType::default(), args)?;
        self.ctx_stack_pop(args_len);
        self.ctx_stack_append(function, empty_name());
        Ok(())
    }

    // go: expressionRewriter.patternLikeOrIlikeToExpression L1
    fn pattern_like_or_ilike_to_expression(
        &mut self,
        v: &ast::PatternLikeOrIlikeExpr,
    ) -> Result<(), Error> {
        let l = self.ctx_stack.len();
        check_args_not_multi_column_row(&self.ctx_stack[l - 2..])?;

        let (chs, col) = self.sctx.get_charset_info();
        let ectx = self.eval_ctx();
        let mut function: Option<ExprRef> = None;
        let mut field_type = FieldType::default();
        let mut is_pattern_exact_match = false;
        // Treat predicate 'like' or 'ilike' the same way as predicate '=' when it is an exact match and new collation is not enabled.
        if let Expr::Constant(pat_expression) = &*self.ctx_stack[l - 1]
            && !new_collation_enabled()
        {
            let pat_string =
                pat_expression.eval_string(&*ectx, &EvalState::new(), Row::default())?;
            if let Some(pat_string) = pat_string {
                let (pat_value, pat_types) = compile_pattern(&pat_string, v.escape);
                if is_exact_match(&pat_types)
                    && self.ctx_stack[l - 2].get_type(&*ectx).eval_type() == ETString
                {
                    let op = if v.not { fnames::NE } else { fnames::EQ };
                    let pat: String = pat_value.iter().collect();
                    default_type_for_value(
                        &GoValue::String(pat.as_bytes().to_vec()),
                        &mut field_type,
                        &chs,
                        &col,
                    );
                    let lhs = Arc::clone(&self.ctx_stack[l - 2]);
                    let c = Expr::Constant(Constant::new(
                        new_string_datum(pat.into_bytes()),
                        field_type.clone(),
                    ))
                    .into_ref();
                    function = Some(self.construct_binary_op_function(&lhs, &c, op)?);
                    is_pattern_exact_match = true;
                }
            }
        }
        if !is_pattern_exact_match {
            let func_name = if v.is_like {
                fnames::Like
            } else {
                fnames::Ilike
            };
            default_type_for_value(
                &GoValue::Int(i64::from(v.escape)),
                &mut field_type,
                &chs,
                &col,
            );
            let args = vec![
                Arc::clone(&self.ctx_stack[l - 2]),
                Arc::clone(&self.ctx_stack[l - 1]),
                Expr::Constant(Constant::new(
                    new_int_datum(i64::from(v.escape)),
                    field_type,
                ))
                .into_ref(),
            ];
            function =
                Some(self.not_to_expression(v.not, func_name, FieldType::default(), args)?);
        }

        self.ctx_stack_pop(2);
        self.ctx_stack_append(function.expect("built"), empty_name());
        Ok(())
    }

    // go: expressionRewriter.regexpToScalarFunc L1
    fn regexp_to_scalar_func(&mut self, v: &ast::PatternRegexpExpr) -> Result<(), Error> {
        let l = self.ctx_stack.len();
        check_args_not_multi_column_row(&self.ctx_stack[l - 2..])?;
        let args = self.ctx_stack[l - 2..].to_vec();
        let function = self.not_to_expression(v.not, fnames::Regexp, FieldType::default(), args)?;
        self.ctx_stack_pop(2);
        self.ctx_stack_append(function, empty_name());
        Ok(())
    }

    // go: expressionRewriter.rowToScalarFunc L1
    fn row_to_scalar_func(&mut self, v: &ast::RowExpr) -> Result<(), Error> {
        let stk_len = self.ctx_stack.len();
        let length = v.values.len();
        let rows: Vec<ExprRef> = self.ctx_stack[stk_len - length..].to_vec();
        self.ctx_stack_pop(length);
        let tp = rows[0].get_type(&*self.eval_ctx()).into_owned();
        let function = self.new_function(fnames::RowFunc, tp, rows)?;
        self.ctx_stack_append(function, empty_name());
        Ok(())
    }

    // go: expressionRewriter.wrapExpWithCast L1
    fn wrap_exp_with_cast(&self) -> Result<(ExprRef, ExprRef, ExprRef), Error> {
        let stk_len = self.ctx_stack.len();
        let (mut expr, mut lexp, mut rexp) = (
            Arc::clone(&self.ctx_stack[stk_len - 3]),
            Arc::clone(&self.ctx_stack[stk_len - 2]),
            Arc::clone(&self.ctx_stack[stk_len - 1]),
        );
        let ectx = self.eval_ctx();
        let et = resolve_type4_between(&*ectx, [&*expr, &*lexp, &*rexp]);
        let cast_func: fn(&dyn BuildContext, ExprRef) -> Result<ExprRef, Error> = match et {
            ETInt => wrap_with_cast_as_int,
            ETReal => wrap_with_cast_as_real,
            ETDecimal => wrap_with_cast_as_decimal,
            ETString => {
                let f = |ctx: &dyn BuildContext, e: ExprRef| -> Result<ExprRef, Error> {
                    // string kind expression do not need cast
                    if e.get_type(&*ctx.get_eval_ctx())
                        .eval_type()
                        .is_string_kind()
                    {
                        return Ok(e);
                    }
                    wrap_with_cast_as_string(ctx, e)
                };
                expr = f(self.sctx, expr)?;
                lexp = f(self.sctx, lexp)?;
                rexp = f(self.sctx, rexp)?;
                return Ok((expr, lexp, rexp));
            }
            ETDuration => {
                expr = wrap_with_cast_as_time(self.sctx, expr, new_field_type(TypeDuration))?;
                lexp = wrap_with_cast_as_time(self.sctx, lexp, new_field_type(TypeDuration))?;
                rexp = wrap_with_cast_as_time(self.sctx, rexp, new_field_type(TypeDuration))?;
                return Ok((expr, lexp, rexp));
            }
            ETDatetime => {
                expr = wrap_with_cast_as_time(self.sctx, expr, new_field_type(TypeDatetime))?;
                lexp = wrap_with_cast_as_time(self.sctx, lexp, new_field_type(TypeDatetime))?;
                rexp = wrap_with_cast_as_time(self.sctx, rexp, new_field_type(TypeDatetime))?;
                return Ok((expr, lexp, rexp));
            }
            _ => return Ok((expr, lexp, rexp)),
        };

        expr = cast_func(self.sctx, expr)?;
        lexp = cast_func(self.sctx, lexp)?;
        rexp = cast_func(self.sctx, rexp)?;
        Ok((expr, lexp, rexp))
    }

    // go: expressionRewriter.betweenToExpression L1
    fn between_to_expression(&mut self, v: &ast::BetweenExpr) -> Result<(), Error> {
        let stk_len = self.ctx_stack.len();
        check_args_not_multi_column_row(&self.ctx_stack[stk_len - 3..])?;

        let (mut expr, mut lexp, mut rexp) = self.wrap_exp_with_cast()?;

        let coll = check_and_derive_collation_from_exprs(
            self.sctx,
            "BETWEEN",
            ETInt,
            &[Arc::clone(&expr), Arc::clone(&lexp), Arc::clone(&rexp)],
        )?;

        // Handle enum or set. We need to know their real type to decide whether to cast them.
        let ectx = self.eval_ctx();
        let lt = get_accurate_cmp_type(&*ectx, &expr, &lexp);
        let rt = get_accurate_cmp_type(&*ectx, &expr, &rexp);
        let enum_or_set_real_type_is_str = lt != ETInt && rt != ETInt;

        expr = build_cast_collation_function(self.sctx, expr, &coll, enum_or_set_real_type_is_str)?;
        lexp = build_cast_collation_function(self.sctx, lexp, &coll, enum_or_set_real_type_is_str)?;
        rexp = build_cast_collation_function(self.sctx, rexp, &coll, enum_or_set_real_type_is_str)?;

        let l = new_function(
            self.sctx,
            fnames::GE,
            FieldType::default(),
            vec![Arc::clone(&expr), lexp],
        )?;
        let r = new_function(
            self.sctx,
            fnames::LE,
            FieldType::default(),
            vec![expr, rexp],
        )?;
        let mut function = self.new_function(fnames::LogicAnd, FieldType::default(), vec![l, r])?;
        if v.not {
            function = self.new_function(fnames::UnaryNot, FieldType::default(), vec![function])?;
        }
        self.ctx_stack_pop(3);
        self.ctx_stack_append(function, empty_name());
        Ok(())
    }

    /// rewriteFuncCall handles a FuncCallExpr and generates a customized function.
    /// It should return true if for the given FuncCallExpr a rewrite is performed so that original behavior is skipped.
    /// Otherwise it should return false to indicate (the caller) that original behavior needs to be performed.
    // go: expressionRewriter.rewriteFuncCall L1
    fn rewrite_func_call(&mut self, v: &ast::FuncCallExpr) -> Result<bool, Error> {
        let ectx = self.eval_ctx();
        match v.fn_name.l().as_str() {
            // when column is not null, ifnull on such column can be optimized to a cast.
            fnames::Ifnull => {
                if v.args.len() != 2 {
                    return Err(ErrIncorrectParameterCount
                        .gen_with_stack_by_args(go_args![v.fn_name.o.clone()]));
                }
                let stack_len = self.ctx_stack.len();
                let lhs = Arc::clone(&self.ctx_stack[stack_len - 2]);
                let rhs = Arc::clone(&self.ctx_stack[stack_len - 1]);
                let lhs_tp = lhs.get_type(&*ectx).into_owned();
                let rhs_tp = rhs.get_type(&*ectx).into_owned();
                let is_enum_set = lhs_tp.get_type() == TypeEnum || lhs_tp.get_type() == TypeSet;
                // if expr1 is a column with not null flag, then we can optimize it as a cast.
                if let Expr::Column(col) = &*lhs
                    && !is_enum_set
                    && has_not_null_flag(col.ret_type.get_flag())
                {
                    let mut ret_tp = infer_type4_control_funcs(
                        self.sctx,
                        fnames::Ifnull,
                        &[Arc::clone(&lhs), Arc::clone(&rhs)],
                    )?;
                    ret_tp.add_flag(
                        (lhs_tp.get_flag() & NotNullFlag) | (rhs_tp.get_flag() & NotNullFlag),
                    );
                    if lhs_tp.get_type() == TypeNull && rhs_tp.get_type() == TypeNull {
                        ret_tp.set_type(TypeNull);
                        ret_tp.set_flen(0);
                        ret_tp.set_decimal(0);
                        set_bin_chs_cln_flag(&mut ret_tp);
                    }
                    self.ctx_stack_pop(v.args.len());
                    let casted = build_cast_function(self.sctx, lhs, ret_tp)?;
                    self.ctx_stack_append(casted, empty_name());
                    return Ok(true);
                }

                Ok(false)
            }
            fnames::Nullif => {
                if v.args.len() != 2 {
                    return Err(ErrIncorrectParameterCount
                        .gen_with_stack_by_args(go_args![v.fn_name.o.clone()]));
                }
                let stack_len = self.ctx_stack.len();
                let param1 = Arc::clone(&self.ctx_stack[stack_len - 2]);
                let param2 = Arc::clone(&self.ctx_stack[stack_len - 1]);
                // param1 = param2
                let func_compare =
                    self.construct_binary_op_function(&param1, &param2, fnames::EQ)?;
                // Go's comparison may have changed param1's type in place.
                let param1 = arg_after_eq(self.sctx, &param1, &param2);
                // NULL
                let mut null_tp = new_field_type(TypeNull);
                let (flen, decimal) = mysql::get_default_field_length_and_decimal(TypeNull);
                null_tp.set_flen(flen);
                null_tp.set_decimal(decimal);
                let param_null =
                    Expr::Constant(Constant::new(new_datum(GoValue::Nil), null_tp)).into_ref();
                // if(param1 = param2, NULL, param1)
                let func_if = self.new_function(
                    fnames::If,
                    FieldType::default(),
                    vec![func_compare, param_null, param1],
                )?;
                self.ctx_stack_pop(v.args.len());
                self.ctx_stack_append(func_if, empty_name());
                Ok(true)
            }
            _ => Ok(false),
        }
    }

    /// funcCallToExpressionWithPlanCtx: the functions that need the plan context (only
    /// `GROUPING()`, which reads the grouping sets of the block's ROLLUP Expand).
    // go: expressionRewriter.funcCallToExpressionWithPlanCtx L1 [M-PLAN]
    fn func_call_to_expression_with_plan_ctx(
        &mut self,
        v: &ast::FuncCallExpr,
    ) -> Result<(), Error> {
        let stack_len = self.ctx_stack.len();
        let args: Vec<ExprRef> = self.ctx_stack[stack_len - v.args.len()..].to_vec();
        check_args_not_multi_column_row(&args)?;

        self.ctx_stack_pop(v.args.len());
        let fn_l = v.fn_name.l();
        if fn_l == fnames::Grouping {
            // grouping function should fetch the underlying grouping-sets meta and rewrite the args here.
            // eg: grouping(a) actually is try to find in which grouping-set that the column 'a' is remained,
            // collecting those gid as a collection and filling it into the grouping function meta. Besides,
            // the first arg of grouping function should be rewritten as gid column defined/passed by Expand
            // from the bottom up.
            let plan_ctx = self.plan_ctx.as_ref().expect("planCtx is not nil");
            let Some(roll_expand) = plan_ctx.roll_expand else {
                return Err(ErrInvalidGroupFuncUse.clone());
            };
            let arena = plan_ctx
                .arena()
                .or(self.readonly_arena)
                .expect("the arena of the plan being built");
            let roll_expand = arena
                .downcast_ref::<LogicalExpand>(roll_expand)
                .expect("rollExpand is a LogicalExpand");
            // whether there is some duplicate grouping sets, gpos is only be used in shuffle keys and group keys
            // rather than grouping function.
            if args.len() > 64 {
                return Err(ErrInvalidNumberOfArgs.gen_with_stack_by_args(go_args!["GROUPING", 64]));
            }
            // resolve grouping args in group by items or not.
            let resolved_cols = roll_expand.resolve_grouping_func_args_in_group_by(&args)?;
            // Go hashed the args (`CanonicalHashCode`), which are the plan's schema columns.
            if let Some(plan) = plan_ctx.plan {
                for arg in &args {
                    crate::core::logical_plan_builder::cache_hash_codes_of_schema_columns(
                        arena, plan, arg,
                    );
                }
            }
            let mut gid = Column::clone(roll_expand.gid.as_ref().expect("Expand has a gid column"));
            gid.detach_ptr_identity();
            let new_arg = Expr::Column(gid).into_ref();
            let grouping_mode = roll_expand.grouping_mode;
            let grouping_marks = roll_expand.generate_grouping_marks(&resolved_cols);
            let init = move |mut grouping_func: ScalarFunction| -> Result<ExprRef, Error> {
                grouping_func
                    .function
                    .set_grouping_metadata(grouping_mode, grouping_marks.clone())?;
                Ok(Expr::ScalarFunction(grouping_func).into_ref())
            };
            let function = self.new_function_with_init(
                &fn_l,
                FieldType::default(),
                Some(&init),
                vec![new_arg],
            )?;
            self.ctx_stack_append(function, empty_name());
            return Ok(());
        }
        Err(go_errorf(
            "invalid function: %s",
            go_args![fn_l.to_string()],
        ))
    }

    // go: expressionRewriter.funcCallToExpression L1
    fn func_call_to_expression(&mut self, v: &ast::FuncCallExpr) -> Result<(), Error> {
        let stack_len = self.ctx_stack.len();
        let args: Vec<ExprRef> = self.ctx_stack[stack_len - v.args.len()..].to_vec();
        check_args_not_multi_column_row(&args)?;

        if self.rewrite_func_call(v)? {
            return Ok(());
        }

        let fn_l = v.fn_name.l();
        self.ctx_stack_pop(v.args.len());
        let ok = is_deferred_functions(self.sctx, &fn_l);
        if self.use_cache() && ok {
            // When the expression is unix_timestamp and the number of argument is not zero,
            // we deal with it as normal expression.
            if fn_l == fnames::UnixTimestamp && !v.args.is_empty() {
                let function = self.new_function(&fn_l, FieldType::default(), args)?;
                self.ctx_stack_append(function, empty_name());
            } else {
                let function = new_function_base(self.sctx, &fn_l, FieldType::default(), args)?;
                let tp = function.get_type(&*self.eval_ctx()).into_owned();
                let mut c = Constant::new(new_datum(GoValue::Nil), tp);
                c.deferred_expr = Some(function);
                self.ctx_stack_append(Expr::Constant(c).into_ref(), empty_name());
            }
        } else {
            let function = self.new_function(&fn_l, FieldType::default(), args)?;
            self.ctx_stack_append(function, empty_name());
        }
        Ok(())
    }

    // go-exception: R29 expressionRewriter.collectPrivsForCount (replaced by single-point table-read SelectPriv registration at DataSource/PointGet boundaries; specs/D04.1-privilege/spec.md §5.3 item 2, §6.2 item 3)
    /// Clears `table_read_check_only` on table-read `(db, table, "*")` entries (ruling R29) for
    /// tables referenced in `self.names` when Go's lowercase `collectPrivsForCount` would also
    /// have registered them, preserving Go's `StmtCtx.Tables` /
    /// `statements_summary.TABLE_NAMES` without duplicating `VisitInfo` entries (#892). Tables
    /// that already have an unmarked (Go-path) entry keep their expression-visit order.
    // glue: clear table_read_check_only for Go's lowercase collectPrivsForCount (#892)
    fn unmark_table_read_check_for_count(&mut self) -> Result<(), Error> {
        let Some(pc) = self.plan_ctx.as_mut() else {
            return Ok(());
        };
        let names: &[Arc<FieldName>] = match self.names.as_deref() {
            Some(n) => n,
            None => {
                let p = self
                    .source_plan
                    .expect("source_plan set when names is None");
                let arena = &pc.pctx.as_deref().expect("pctx set").arena;
                arena.get(p).output_names(arena)
            }
        };
        let b = &mut pc.builder;
        for field_name in names.iter() {
            let db = field_name.db_name.l.as_str();
            let is_view = match b.is.as_ref() {
                Some(is) => match crate::core::plan_cache_utils::table_is_view(
                    &*is.0,
                    &field_name.db_name,
                    &field_name.tbl_name,
                ) {
                    Ok(v) => v,
                    Err(err)
                        if tidb_base::incompatible_metadata::is_incompatible_metadata(&err)
                            || crate::core::plan_cache_utils::is_table_not_resident(&err)
                                .is_some() =>
                    {
                        return Err(err);
                    }
                    Err(_) => false,
                },
                None => false,
            };
            let tbl = if is_view {
                field_name.tbl_name.l.as_str()
            } else {
                field_name.orig_tbl_name.l.as_str()
            };
            if db.is_empty() || tbl.is_empty() {
                continue;
            }
            let already_unmarked = b
                .visit_info
                .iter()
                .any(|vi| !vi.table_read_check_only && vi.db == db && vi.table == tbl);
            if already_unmarked {
                continue;
            }
            for vi in &mut b.visit_info {
                if vi.table_read_check_only && vi.db == db && vi.table == tbl && vi.column == "*" {
                    vi.table_read_check_only = false;
                }
            }
        }
        Ok(())
    }

    /// Now TableName in expression only used by sequence function like nextval(seq).
    /// The function arg should be evaluated as a table name rather than normal column name like mysql does.
    // go: expressionRewriter.toTable L1
    #[allow(clippy::wrong_self_convention)] // the Go method name
    fn to_table(&mut self, v: &ast::TableName) {
        let mut full_name = v.name.l();
        if !v.schema.o.is_empty() {
            full_name = format!("{}.{}", v.schema.l(), full_name);
        }
        let val = Constant::new(
            new_datum(GoValue::String(full_name.into_bytes())),
            new_field_type(TypeString),
        );
        self.ctx_stack_append(Expr::Constant(val).into_ref(), empty_name());
    }

    // go: expressionRewriter.toParamMarker L1
    #[allow(clippy::wrong_self_convention)] // the Go method name
    fn to_param_marker(&mut self, v: &ast::ParamMarkerExpr) -> Result<(), Error> {
        let mut value = param_marker_expression(self.sctx, v.order(), false)?;
        init_constant_repertoire(&*self.eval_ctx(), &mut value);
        let mut tp = std::mem::take(&mut value.ret_type);
        self.adjust_utf8mb4_collation(&mut tp);
        value.ret_type = tp;
        self.ctx_stack_append(Expr::Constant(value).into_ref(), empty_name());
        Ok(())
    }

    // go: expressionRewriter.clause L1
    fn clause(&self) -> ClauseCode {
        if let Some(pc) = &self.plan_ctx {
            return pc.builder.cur_clause;
        }
        ClauseCode::ExpressionClause
    }

    /// toColumn.
    ///
    /// The outer schemas (`b.outerSchemas`) are only non-empty inside a subquery (D09.6,
    /// spec §4): that loop never finds a column here.
    // go: expressionRewriter.toColumn L2 (no outer schemas outside subqueries; UNION's plan is not built yet)
    #[allow(clippy::wrong_self_convention)] // the Go method name
    fn to_column(&mut self, v: &ast::ColumnName) -> Result<(), Error> {
        let lookup = match self.name_index {
            Some(index) => index.find(self.names_ref(), v),
            None => find_field_name(self.names_ref(), v),
        };
        let idx = match lookup {
            Ok(i) => i,
            Err(_) => {
                return Err(ErrAmbiguous.gen_with_stack_by_args(go_args![
                    v.name.o.clone(),
                    clause_msg(ClauseCode::FieldList)
                ]));
            }
        };
        if idx >= 0 {
            let i = idx as usize;
            let (col, col_uid) = {
                let column = &self.schema_ref().columns[i];
                if column.is_hidden {
                    return Err(ErrUnknownColumn.gen_with_stack_by_args(go_args![
                        v.name.o.clone(),
                        clause_msg(self.clause())
                    ]));
                }
                (
                    Expr::Column((**column).clone()).into_ref(),
                    column.unique_id,
                )
            };
            let name = Arc::clone(&self.names_ref()[i]);
            self.ctx_stack_append(col, Arc::clone(&name));
            self.precollect_col_names(&name, Some(col_uid))?;
            return Ok(());
        } else if self.plan_ctx.is_none()
            && let Some(src) = self.source_table
            && (v.table.o.is_empty() || src.name.l == v.table.l())
        {
            let col_info = src.find_public_column_by_name(&v.name.l());
            let Some(col_info) = col_info.filter(|c| !c.hidden) else {
                return Err(ErrUnknownColumn.gen_with_stack_by_args(go_args![
                    v.name.o.clone(),
                    clause_msg(self.clause())
                ]));
            };
            let col = Expr::Column(tidb_expression::column::Column {
                ret_type: Arc::new(col_info.field_type.clone()),
                id: col_info.id,
                unique_id: col_info.id,
                ..Default::default()
            })
            .into_ref();
            let name = Arc::new(FieldName {
                col_name: tidb_parser::model::CIStr::new(&v.name.o),
                ..Default::default()
            });
            self.ctx_stack_append(col, name);
            return Ok(());
        }

        if self.plan_ctx.is_none() {
            return Err(ErrUnknownColumn.gen_with_stack_by_args(go_args![
                column_name_string(v),
                clause_msg(self.clause())
            ]));
        }

        let (plan, arena_ref) = {
            let pc = self.plan_ctx.as_ref().expect("plan ctx");
            (pc.plan, pc.arena().or(self.readonly_arena))
        };
        if let Some((col, name)) = find_field_name_from_natural_using_join(arena_ref, plan, v)? {
            let col_uid = match col.as_ref() {
                Expr::Column(c) => Some(c.unique_id),
                _ => None,
            };
            self.ctx_stack_append(col, Arc::clone(&name));
            self.precollect_col_names(&name, col_uid)?;
            return Ok(());
        }
        // Check outer query schemas for correlated column references.
        let mut found_cor: Option<(ExprRef, Arc<FieldName>, i64)> = None;
        {
            let pc = self.plan_ctx.as_ref().expect("plan ctx");
            for i in (0..pc.builder.outer_schemas.len()).rev() {
                let outer_schema = &pc.builder.outer_schemas[i];
                let outer_name = &pc.builder.outer_names[i];
                let idx_res = find_field_name(outer_name, v);
                match idx_res {
                    Ok(idx) if idx >= 0 => {
                        let column = &outer_schema.columns[idx as usize];
                        let cor = Expr::CorrelatedColumn(CorrelatedColumn::new((**column).clone()))
                            .into_ref();
                        found_cor =
                            Some((cor, Arc::clone(&outer_name[idx as usize]), column.unique_id));
                        break;
                    }
                    Err(_) => {
                        return Err(ErrAmbiguous.gen_with_stack_by_args(go_args![
                            v.name.o.clone(),
                            clause_msg(ClauseCode::FieldList)
                        ]));
                    }
                    Ok(_) => {}
                }
            }
        }
        if let Some((cor, name, col_uid)) = found_cor {
            self.ctx_stack_append(cor, Arc::clone(&name));
            self.precollect_col_names(&name, Some(col_uid))?;
            return Ok(());
        }
        let is_union_all = self.plan_ctx.as_ref().is_some_and(|pc| {
            pc.plan
                .zip(pc.arena())
                .is_some_and(|(p, a)| a.get(p).kind() == crate::base::LogicalKind::UnionAll)
        });
        let pc = self.plan_ctx.as_mut().expect("plan ctx");
        if is_union_all && !v.table.o.is_empty() {
            return Err(
                tidb_base::dbterror::plannererrors::ErrTablenameNotAllowedHere
                    .gen_with_stack_by_args(go_args![
                        v.table.o.clone(),
                        "SELECT",
                        clause_msg(pc.builder.cur_clause)
                    ]),
            );
        }
        if pc.builder.cur_clause == ClauseCode::GlobalOrderByClause {
            pc.builder.cur_clause = ClauseCode::OrderByClause;
        }
        let _ = column_name_orig_col_name;
        Err(ErrUnknownColumn.gen_with_stack_by_args(go_args![
            column_name_string(v),
            clause_msg(pc.builder.cur_clause)
        ]))
    }

    /// precollectColNames.
    // go: expressionRewriter.precollectColNames L1
    fn precollect_col_names(
        &mut self,
        field_name: &FieldName,
        col_unique_id: Option<i64>,
    ) -> Result<(), Error> {
        let Some(pc) = self.plan_ctx.as_mut() else {
            return Ok(());
        };
        if let Some((schema, table, name)) =
            pc.builder.resolve_visited_col(field_name, col_unique_id)?
        {
            pc.col_names_for_lazily_privilege_check.push(VisitedColumn {
                name: name.to_owned(),
                table: table.into_owned(),
                schema: schema.to_owned(),
            });
        }
        Ok(())
    }

    /// buildSubquery translates the subquery ast to plan.
    /// Subquery related hints are returned through `hint_flags`.
    // go: expressionRewriter.buildSubquery L1 [M-PLAN, M-CTX]
    fn build_subquery(
        &mut self,
        subq: &'ast ast::SubqueryExpr,
        subquery_ctx: SubQueryCtx,
    ) -> Result<(PlanId, u64), Error> {
        let outer_schema = self.schema_ref().clone();
        let outer_names = self.names_ref().to_vec();
        let pc = self.plan_ctx.as_mut().expect("plan ctx");
        let pctx = pc.pctx.as_deref_mut().ok_or_else(|| {
            Error::plain("PlanCtx is required when rewriting a subquery expression")
        })?;
        let b = &mut *pc.builder;

        b.outer_schemas.push(outer_schema);
        b.outer_names.push(outer_names.into());
        b.outer_block_expand.push(b.current_block_expand);
        // set it to nil, otherwise, inner qb will use outer expand meta to rewrite expressions.
        b.current_block_expand = None;
        let old_subq_ctx = b.sub_query_ctx;
        b.sub_query_ctx = subquery_ctx;
        let old_hint_flags = b.sub_query_hint_flags;
        b.sub_query_hint_flags = 0;
        let outer_window_specs = std::mem::take(&mut b.window_specs);
        let outer_window_spec_index = std::mem::take(&mut b.window_spec_index);
        let modified_ctes = b.prepare_cte_check_for_sub_query();

        let build_res = b.build_result_set_node(
            pctx,
            crate::core::logical_plan_builder::ResultSetRef::Node(&subq.query),
            false,
        );
        let hint_flags = b.sub_query_hint_flags;

        // Always restore builder stacks/state (Go `defer`).
        b.reset_cte_check_for_sub_query(&modified_ctes);
        b.window_specs = outer_window_specs;
        b.window_spec_index = outer_window_spec_index;
        b.sub_query_ctx = old_subq_ctx;
        b.sub_query_hint_flags = old_hint_flags;
        b.outer_schemas.pop();
        b.outer_names.pop();
        b.current_block_expand = b.outer_block_expand.pop().expect("pushed above");

        let np = build_res?;
        // Pop the handle map generated by the subquery.
        b.handle_helper.pop_map();
        Ok((np, hint_flags))
    }

    // go: expressionRewriter.buildSemiApplyFromEqualSubq L1 [M-PLAN, M-CTX]
    fn build_semi_apply_from_equal_subq(
        &mut self,
        np: PlanId,
        mut l: ExprRef,
        mut r: ExprRef,
        not: bool,
        mark_no_decorrelate: bool,
    ) -> Result<(), Error> {
        if self.as_scalar || not {
            let eval_ctx = self.eval_ctx();
            if get_row_len(&r) == 1 {
                let r_col = r.as_column().expect("single column rexpr");
                // If both input columns of `!= all / = any` expression are not null, we can treat the expression
                // as normal column equal condition.
                if !expr_not_null(&*eval_ctx, &l) || !expr_not_null(&*eval_ctx, &r) {
                    let mut r_col_copy = r_col.clone();
                    r_col_copy.in_operand = true;
                    r = Expr::Column(r_col_copy).into_ref();
                    l = set_expr_column_in_operand(&l);
                }
            } else {
                let row_func = r.as_scalar_function().expect("row function rexpr");
                let rargs = row_func.get_args();
                let mut args = Vec::with_capacity(rargs.len());
                let mut modified = false;
                for (i, rarg) in rargs.iter().enumerate() {
                    let larg = get_func_arg(&l, i);
                    let larg_not_null = larg
                        .as_ref()
                        .is_some_and(|la| expr_not_null(&*eval_ctx, la));
                    if !larg_not_null || !expr_not_null(&*eval_ctx, rarg) {
                        let mut r_col_copy = rarg.as_column().expect("row arg column").clone();
                        r_col_copy.in_operand = true;
                        args.push(Expr::Column(r_col_copy).into_ref());
                        modified = true;
                    } else {
                        args.push(Arc::clone(rarg));
                    }
                }
                if modified {
                    let ret_tp = args[0].get_type(&*eval_ctx).into_owned();
                    r = self.new_function(fnames::RowFunc, ret_tp, args)?;
                    l = set_expr_column_in_operand(&l);
                }
            }
        }
        let condition = self.construct_binary_op_function(&l, &r, fnames::EQ)?;
        let as_scalar = self.as_scalar;
        let pc = self.plan_ctx.as_mut().expect("plan ctx");
        let cur_plan = pc.plan.expect("outer plan");
        let pctx = pc.pctx.as_deref_mut().expect("PlanCtx");
        let new_plan = pc.builder.build_semi_apply(
            pctx,
            cur_plan,
            np,
            vec![condition],
            as_scalar,
            not,
            false,
            mark_no_decorrelate,
        )?;
        pc.plan = Some(new_plan);
        Ok(())
    }

    // go: expressionRewriter.handleCompareSubquery L1 [M-PLAN, M-CTX]
    fn handle_compare_subquery(
        &mut self,
        v: &'ast ast::CompareSubqueryExpr,
    ) -> Result<bool, Error> {
        self.visit_expr(VisitExpr::Ast(&v.l))?;
        let lexpr = Arc::clone(self.ctx_stack.last().expect("lexpr on ctx_stack"));
        let AstExpr::Subquery(subq) = &v.r else {
            return Err(go_errorf(
                "Unknown compare type %s",
                go_args![node_type_name(&v.r)],
            ));
        };
        let (np, hint_flags) = self.build_subquery(subq, SubQueryCtx::HandlingCompareSubquery)?;
        let (no_decorrelate, np_cols) = {
            let pc = self.plan_ctx.as_mut().expect("plan ctx");
            let cur_plan = pc.plan.expect("outer plan");
            let pctx = pc.pctx.as_deref_mut().expect("PlanCtx");
            let outer_schema = pctx.arena.get(cur_plan).schema(&pctx.arena).clone();
            let cor_cols =
                extract_cor_columns_by_schema4_logical_plan(&pctx.arena, np, &outer_schema);
            let no_decor = is_no_decorrelate(
                pc.cur_clause,
                pctx.vars,
                &cor_cols,
                hint_flags,
                SubQueryCtx::HandlingCompareSubquery,
            );
            let cols = pctx.arena.get(np).schema(&pctx.arena).columns.clone();
            (no_decor, cols)
        };

        // Only (a,b,c) = any (...) and (a,b,c) != all (...) can use row expression.
        let can_multi_col = (!v.all && v.op == Op::EQ) || (v.all && v.op == Op::NE);
        let l_len = get_row_len(&lexpr);
        if !can_multi_col && (l_len != 1 || np_cols.len() != 1) {
            return Err(ErrOperandColumns.gen_with_stack_by_args(go_args![1i64]));
        }
        if l_len != np_cols.len() {
            return Err(ErrOperandColumns.gen_with_stack_by_args(go_args![l_len as i64]));
        }
        let rexpr = if np_cols.len() == 1 {
            Expr::Column((*np_cols[0]).clone()).into_ref()
        } else {
            let args: Vec<ExprRef> = np_cols
                .iter()
                .map(|c| Expr::Column((**c).clone()).into_ref())
                .collect();
            let ret_tp = args[0].get_type(&*self.eval_ctx()).into_owned();
            self.new_function(fnames::RowFunc, ret_tp, args)?
        };

        // Lexpr cannot compare with rexpr by different collate
        let op_str = v.op.literal().0;
        let _ = check_and_derive_collation_from_exprs(
            self.sctx,
            op_str,
            ETInt,
            &[Arc::clone(&lexpr), Arc::clone(&rexpr)],
        )?;

        match v.op {
            // Only EQ, NE and NullEQ can be composed with and.
            Op::EQ => {
                if v.all {
                    self.handle_eq_all(lexpr, rexpr, np, no_decorrelate)?;
                } else {
                    // `a = any(subq)` will be rewriten as `a in (subq)`.
                    self.as_scalar = true;
                    self.build_semi_apply_from_equal_subq(np, lexpr, rexpr, false, no_decorrelate)?;
                }
            }
            Op::NE => {
                if v.all {
                    // `a != all(subq)` will be rewriten as `a not in (subq)`.
                    self.as_scalar = true;
                    self.build_semi_apply_from_equal_subq(np, lexpr, rexpr, true, no_decorrelate)?;
                } else {
                    self.handle_ne_any(lexpr, rexpr, np, no_decorrelate)?;
                }
            }
            Op::NullEQ => {
                return Err(Error::plain("We don't support <=> all or <=> any now"));
            }
            _ => {
                // When < all or > any , the agg function should use min.
                let use_min = ((v.op == Op::LT || v.op == Op::LE) && v.all)
                    || ((v.op == Op::GT || v.op == Op::GE) && !v.all);
                self.handle_other_comparable_subq(
                    lexpr,
                    rexpr,
                    np,
                    use_min,
                    op_name(v.op),
                    v.all,
                    no_decorrelate,
                )?;
            }
        }
        if self.as_scalar {
            // The parent expression only use the last column in schema, which represents whether the condition is matched.
            let (last_col, last_name) = {
                let pc = self.plan_ctx.as_ref().expect("plan ctx");
                let cur_plan = pc.plan.expect("outer plan");
                let arena = pc.arena().expect("arena");
                let node = arena.get(cur_plan);
                let schema = node.schema(arena);
                let names = node.output_names(arena);
                let last = schema.len() - 1;
                (
                    Expr::Column((*schema.columns[last]).clone()).into_ref(),
                    Arc::clone(&names[last]),
                )
            };
            let top = self.ctx_stack.len() - 1;
            self.ctx_stack[top] = last_col;
            self.ctx_name_stk[top] = last_name;
        }
        Ok(true)
    }

    /// handleOtherComparableSubq handles the queries like `< any`, `< all`, etc.
    // go: expressionRewriter.handleOtherComparableSubq L1 [M-PLAN, M-CTX]
    #[allow(clippy::too_many_arguments)]
    fn handle_other_comparable_subq(
        &mut self,
        lexpr: ExprRef,
        rexpr: ExprRef,
        np: PlanId,
        use_min: bool,
        cmp_func: &str,
        all: bool,
        mark_no_decorrelate: bool,
    ) -> Result<(), Error> {
        let func_name = if use_min {
            fnames::AggFuncMin
        } else {
            fnames::AggFuncMax
        };
        let (plan4_agg, col_max_or_min) = {
            let pc = self.plan_ctx.as_mut().expect("plan ctx");
            let offset = pc.builder.get_select_offset();
            let hints = pc.builder.table_hints().cloned();
            let pctx = pc.pctx.as_deref_mut().expect("PlanCtx");
            let func_max_or_min =
                new_agg_func_desc(&*pctx.expr_ctx, func_name, vec![Arc::clone(&rexpr)], false)?;
            let col_max_or_min = Column {
                unique_id: pctx.vars.alloc_plan_column_id(),
                ret_type: Arc::clone(&func_max_or_min.base.ret_tp),
                ..Default::default()
            };
            col_max_or_min
                .collation_info
                .set_coercibility(rexpr.coercibility());
            let col_arc = Arc::new(col_max_or_min);
            let mut plan4_agg =
                LogicalAggregation::init(vec![func_max_or_min], Vec::new(), pctx, offset);
            if let Some(hint_info) = hints {
                plan4_agg.prefer_agg_type = hint_info.prefer_agg_type;
                plan4_agg.prefer_agg_to_cop = hint_info.prefer_agg_to_cop;
            }
            plan4_agg.set_children(vec![np]);
            plan4_agg.sp.set_output_names(vec![empty_name()].into());
            plan4_agg
                .sp
                .set_schema(Some(new_schema(vec![Arc::clone(&col_arc)])));
            (plan4_agg, col_arc)
        };
        let cond = new_function(
            self.sctx,
            cmp_func,
            new_field_type(TypeTiny),
            vec![
                Arc::clone(&lexpr),
                Expr::Column((*col_max_or_min).clone()).into_ref(),
            ],
        )?;
        self.build_quantifier_plan(plan4_agg, cond, lexpr, rexpr, all, mark_no_decorrelate)
    }

    /// buildQuantifierPlan adds extra condition for any / all subquery.
    // go: expressionRewriter.buildQuantifierPlan L1 [M-PLAN, M-CTX]
    fn build_quantifier_plan(
        &mut self,
        mut plan4_agg: LogicalAggregation,
        mut cond: ExprRef,
        lexpr: ExprRef,
        rexpr: ExprRef,
        all: bool,
        mark_no_decorrelate: bool,
    ) -> Result<(), Error> {
        let inner_is_null = new_function(
            self.sctx,
            fnames::IsNull,
            new_field_type(TypeTiny),
            vec![rexpr],
        )?;
        let outer_is_null = new_function(
            self.sctx,
            fnames::IsNull,
            new_field_type(TypeTiny),
            vec![lexpr],
        )?;

        let (col_sum, col_count) = {
            let pc = self.plan_ctx.as_mut().expect("plan ctx");
            let pctx = pc.pctx.as_deref_mut().expect("PlanCtx");
            let func_sum = new_agg_func_desc(
                &*pctx.expr_ctx,
                fnames::AggFuncSum,
                vec![inner_is_null],
                false,
            )?;
            let col_sum = Arc::new(Column {
                unique_id: pctx.vars.alloc_plan_column_id(),
                ret_type: Arc::clone(&func_sum.base.ret_tp),
                ..Default::default()
            });
            plan4_agg.agg_funcs.push(func_sum);
            plan4_agg
                .sp
                .schema_cell_mut()
                .append([Arc::clone(&col_sum)]);

            let func_count = new_agg_func_desc(
                &*pctx.expr_ctx,
                fnames::AggFuncCount,
                vec![Expr::Constant(new_one()).into_ref()],
                false,
            )?;
            let col_count = Arc::new(Column {
                unique_id: pctx.vars.alloc_plan_column_id(),
                ret_type: Arc::clone(&func_count.base.ret_tp),
                ..Default::default()
            });
            plan4_agg.agg_funcs.push(func_count);
            plan4_agg
                .sp
                .schema_cell_mut()
                .append([Arc::clone(&col_count)]);
            (col_sum, col_count)
        };

        let inner_has_null = new_function(
            self.sctx,
            fnames::NE,
            new_field_type(TypeTiny),
            vec![
                Expr::Column((*col_sum).clone()).into_ref(),
                Expr::Constant(new_zero()).into_ref(),
            ],
        )?;

        if all {
            // All of the inner record set should not contain null value. So for t.id < all(select s.id from s), it
            // should be rewrote to t.id < min(s.id) and if(sum(s.id is null) != 0, null, true).
            let inner_null_checker = new_function(
                self.sctx,
                fnames::If,
                new_field_type(TypeTiny),
                vec![
                    inner_has_null,
                    Expr::Constant(new_null()).into_ref(),
                    Expr::Constant(new_one()).into_ref(),
                ],
            )?;
            cond = compose_cnf_condition(self.sctx, &[cond, inner_null_checker]).expect("cnf");
            // If the subquery is empty, it should always return true.
            let empty_checker = new_function(
                self.sctx,
                fnames::EQ,
                new_field_type(TypeTiny),
                vec![
                    Expr::Column((*col_count).clone()).into_ref(),
                    Expr::Constant(new_zero()).into_ref(),
                ],
            )?;
            // If outer key is null, and subquery is not empty, it should always return null, even when it is `null = all (1, 2)`.
            let outer_null_checker = new_function(
                self.sctx,
                fnames::If,
                new_field_type(TypeTiny),
                vec![
                    outer_is_null,
                    Expr::Constant(new_null()).into_ref(),
                    Expr::Constant(new_zero()).into_ref(),
                ],
            )?;
            cond = compose_dnf_condition(self.sctx, &[cond, empty_checker, outer_null_checker])
                .expect("dnf");
        } else {
            // For "any" expression, if the subquery has null and the cond returns false, the result should be NULL.
            let inner_null_checker = new_function(
                self.sctx,
                fnames::If,
                new_field_type(TypeTiny),
                vec![
                    inner_has_null,
                    Expr::Constant(new_null()).into_ref(),
                    Expr::Constant(new_zero()).into_ref(),
                ],
            )?;
            cond = compose_dnf_condition(self.sctx, &[cond, inner_null_checker]).expect("dnf");
            // If the subquery is empty, it should always return false.
            let empty_checker = new_function(
                self.sctx,
                fnames::NE,
                new_field_type(TypeTiny),
                vec![
                    Expr::Column((*col_count).clone()).into_ref(),
                    Expr::Constant(new_zero()).into_ref(),
                ],
            )?;
            // If outer key is null, and subquery is not empty, it should return null.
            let outer_null_checker = new_function(
                self.sctx,
                fnames::If,
                new_field_type(TypeTiny),
                vec![
                    outer_is_null,
                    Expr::Constant(new_null()).into_ref(),
                    Expr::Constant(new_one()).into_ref(),
                ],
            )?;
            cond = compose_cnf_condition(self.sctx, &[cond, empty_checker, outer_null_checker])
                .expect("cnf");
        }

        let as_scalar = self.as_scalar;
        let cond_ret_tp = cond.get_type(&*self.eval_ctx()).into_owned();
        let pc = self.plan_ctx.as_mut().expect("plan ctx");
        let cur_plan = pc.plan.expect("outer plan");
        let pctx = pc.pctx.as_deref_mut().expect("PlanCtx");
        let agg_id = pctx.arena.alloc(Box::new(plan4_agg));
        if !as_scalar {
            // For Semi LogicalApply without aux column, the result is no matter false or null. So we can add it to join predicate.
            let new_plan = pc.builder.build_semi_apply(
                pctx,
                cur_plan,
                agg_id,
                vec![cond],
                false,
                false,
                false,
                mark_no_decorrelate,
            )?;
            pc.plan = Some(new_plan);
            return Ok(());
        }
        // If we treat the result as a scalar value, we will add a projection with an extra column to output true, false or null.
        let outer_schema_len = pctx.arena.get(cur_plan).schema(&pctx.arena).len();
        let apply_id = pc.builder.build_apply_with_join_type(
            pctx,
            cur_plan,
            agg_id,
            JoinType::InnerJoin,
            mark_no_decorrelate,
        );
        let join_cols: Vec<Arc<Column>> =
            pctx.arena.get(apply_id).schema(&pctx.arena).columns[..outer_schema_len].to_vec();
        let mut names: NameSlice = NameSlice::with_capacity(outer_schema_len + 1);
        names.extend_from_slice(
            &pctx.arena.get(apply_id).output_names(&pctx.arena)[..outer_schema_len],
        );
        names.push(empty_name());
        let mut proj_exprs = column2_exprs(&join_cols);
        proj_exprs.push(cond);
        let mut proj_schema = new_schema(join_cols);
        proj_schema.append([Arc::new(Column {
            unique_id: pctx.vars.alloc_plan_column_id(),
            ret_type: Arc::new(cond_ret_tp),
            ..Default::default()
        })]);
        let offset = pc.builder.get_select_offset();
        let mut proj = LogicalProjection::init(proj_exprs, pctx, offset);
        proj.sp.set_output_names(names);
        proj.sp.set_schema(Some(proj_schema));
        proj.set_children(vec![apply_id]);
        pc.plan = Some(pctx.arena.alloc(Box::new(proj)));
        Ok(())
    }

    /// handleNEAny handles the case of `!= any`.
    // go: expressionRewriter.handleNEAny L1 [M-PLAN, M-CTX]
    fn handle_ne_any(
        &mut self,
        lexpr: ExprRef,
        rexpr: ExprRef,
        np: PlanId,
        mark_no_decorrelate: bool,
    ) -> Result<(), Error> {
        let (plan4_agg, max_result_col, count_col) = {
            let pc = self.plan_ctx.as_mut().expect("plan ctx");
            let offset = pc.builder.get_select_offset();
            let hints = pc.builder.table_hints().cloned();
            let pctx = pc.pctx.as_deref_mut().expect("PlanCtx");
            let max_func = new_agg_func_desc(
                &*pctx.expr_ctx,
                fnames::AggFuncMax,
                vec![Arc::clone(&rexpr)],
                false,
            )?;
            let count_func = new_agg_func_desc(
                &*pctx.expr_ctx,
                fnames::AggFuncCount,
                vec![Arc::clone(&rexpr)],
                true,
            )?;
            let max_result_col = Column {
                unique_id: pctx.vars.alloc_plan_column_id(),
                ret_type: Arc::clone(&max_func.base.ret_tp),
                ..Default::default()
            };
            max_result_col
                .collation_info
                .set_coercibility(rexpr.coercibility());
            let max_arc = Arc::new(max_result_col);
            let count_arc = Arc::new(Column {
                unique_id: pctx.vars.alloc_plan_column_id(),
                ret_type: Arc::clone(&count_func.base.ret_tp),
                ..Default::default()
            });
            let mut plan4_agg =
                LogicalAggregation::init(vec![max_func, count_func], Vec::new(), pctx, offset);
            if let Some(hint_info) = hints {
                plan4_agg.prefer_agg_type = hint_info.prefer_agg_type;
                plan4_agg.prefer_agg_to_cop = hint_info.prefer_agg_to_cop;
            }
            plan4_agg.set_children(vec![np]);
            plan4_agg
                .sp
                .set_output_names(vec![empty_name(), empty_name()].into());
            plan4_agg.sp.set_schema(Some(new_schema(vec![
                Arc::clone(&max_arc),
                Arc::clone(&count_arc),
            ])));
            (plan4_agg, max_arc, count_arc)
        };
        let gt_func = new_function(
            self.sctx,
            fnames::GT,
            new_field_type(TypeTiny),
            vec![
                Expr::Column((*count_col).clone()).into_ref(),
                Expr::Constant(new_one()).into_ref(),
            ],
        )?;
        let ne_cond = new_function(
            self.sctx,
            fnames::NE,
            new_field_type(TypeTiny),
            vec![
                Arc::clone(&lexpr),
                Expr::Column((*max_result_col).clone()).into_ref(),
            ],
        )?;
        let cond = compose_dnf_condition(self.sctx, &[gt_func, ne_cond]).expect("dnf");
        self.build_quantifier_plan(plan4_agg, cond, lexpr, rexpr, false, mark_no_decorrelate)
    }

    /// handleEQAll handles the case of `= all`.
    // go: expressionRewriter.handleEQAll L1 [M-PLAN, M-CTX]
    fn handle_eq_all(
        &mut self,
        lexpr: ExprRef,
        rexpr: ExprRef,
        np: PlanId,
        mark_no_decorrelate: bool,
    ) -> Result<(), Error> {
        let (plan4_agg, max_result_col, count_col) = {
            let pc = self.plan_ctx.as_mut().expect("plan ctx");
            let offset = pc.builder.get_select_offset();
            let hints = pc.builder.table_hints().cloned();
            let pctx = pc.pctx.as_deref_mut().expect("PlanCtx");
            let max_func = new_agg_func_desc(
                &*pctx.expr_ctx,
                fnames::AggFuncMax,
                vec![Arc::clone(&rexpr)],
                false,
            )?;
            let count_func = new_agg_func_desc(
                &*pctx.expr_ctx,
                fnames::AggFuncCount,
                vec![Arc::clone(&rexpr)],
                true,
            )?;
            let max_result_col = Column {
                unique_id: pctx.vars.alloc_plan_column_id(),
                ret_type: Arc::clone(&max_func.base.ret_tp),
                ..Default::default()
            };
            max_result_col
                .collation_info
                .set_coercibility(rexpr.coercibility());
            let max_arc = Arc::new(max_result_col);
            let count_arc = Arc::new(Column {
                unique_id: pctx.vars.alloc_plan_column_id(),
                ret_type: Arc::clone(&count_func.base.ret_tp),
                ..Default::default()
            });
            let mut plan4_agg =
                LogicalAggregation::init(vec![max_func, count_func], Vec::new(), pctx, offset);
            if let Some(hint_info) = hints {
                plan4_agg.prefer_agg_type = hint_info.prefer_agg_type;
                plan4_agg.prefer_agg_to_cop = hint_info.prefer_agg_to_cop;
            }
            plan4_agg.set_children(vec![np]);
            plan4_agg
                .sp
                .set_output_names(vec![empty_name(), empty_name()].into());
            plan4_agg.sp.set_schema(Some(new_schema(vec![
                Arc::clone(&max_arc),
                Arc::clone(&count_arc),
            ])));
            (plan4_agg, max_arc, count_arc)
        };
        let le_func = new_function(
            self.sctx,
            fnames::LE,
            new_field_type(TypeTiny),
            vec![
                Expr::Column((*count_col).clone()).into_ref(),
                Expr::Constant(new_one()).into_ref(),
            ],
        )?;
        let eq_cond = new_function(
            self.sctx,
            fnames::EQ,
            new_field_type(TypeTiny),
            vec![
                Arc::clone(&lexpr),
                Expr::Column((*max_result_col).clone()).into_ref(),
            ],
        )?;
        let cond = compose_cnf_condition(self.sctx, &[le_func, eq_cond]).expect("cnf");
        self.build_quantifier_plan(plan4_agg, cond, lexpr, rexpr, true, mark_no_decorrelate)
    }

    // go: expressionRewriter.handleExistSubquery L1 [M-PLAN, M-CTX]
    fn handle_exist_subquery(&mut self, v: &'ast ast::ExistsSubqueryExpr) -> Result<bool, Error> {
        let AstExpr::Subquery(subq) = &v.sel else {
            return Err(go_errorf(
                "Unknown exists type %s",
                go_args![node_type_name(&v.sel)],
            ));
        };
        let (mut np, hint_flags) =
            self.build_subquery(subq, SubQueryCtx::HandlingExistsSubquery)?;
        let as_scalar = self.as_scalar;

        let pc = self.plan_ctx.as_mut().expect("plan ctx");
        let cur_plan = pc.plan.expect("outer plan");
        let pctx = pc.pctx.as_deref_mut().expect("PlanCtx");
        let outer_schema = pctx.arena.get(cur_plan).schema(&pctx.arena).clone();
        let cor_cols = extract_cor_columns_by_schema4_logical_plan(&pctx.arena, np, &outer_schema);
        let mut no_decorrelate = is_no_decorrelate(
            pc.cur_clause,
            pctx.vars,
            &cor_cols,
            hint_flags,
            SubQueryCtx::HandlingExistsSubquery,
        );
        // When EnableCorrelateSubquery is ON (set by the correlate alternative round),
        // prevent decorrelation of correlated subqueries so they stay as Apply with index lookups.
        let semi_join_rewrite_hint = (hint_flags & HintFlagSemiJoinRewrite) > 0;
        if !no_decorrelate
            && !cor_cols.is_empty()
            && !semi_join_rewrite_hint
            && pctx.vars.enable_correlate_subquery
        {
            no_decorrelate = true;
        }
        if no_decorrelate && !has_limit(&pctx.arena, np) {
            let limit_clause = ast::Limit {
                count: AstExpr::Value(Box::new(ast::ValueExpr {
                    datum: ast::Datum::Int(1),
                    charset: "",
                    collate: "",
                    underscore_charset: false,
                    projection_offset: 0,
                })),
                offset: None,
            };
            np = pc.builder.build_limit(pctx, np, &limit_clause)?;
        }
        np = pop_exists_sub_plan(pc.builder, pctx, np);
        let mut semi_join_rewrite = semi_join_rewrite_hint;
        if semi_join_rewrite && (hint_flags & HintFlagNoDecorrelate) > 0 {
            pctx.vars.stmt_ctx().set_hint_warning(
                "NO_DECORRELATE() and SEMI_JOIN_REWRITE() are in conflict. Both will be ineffective.",
            );
            no_decorrelate = false;
            semi_join_rewrite = false;
        }

        if pc.builder.disable_sub_query_preprocessing
            || !extract_correlated_cols4_logical_plan(&pctx.arena, np).is_empty()
            || has_cte_consumer_in_sub_plan(&pctx.arena, np)
        {
            let new_plan = pc.builder.build_semi_apply(
                pctx,
                cur_plan,
                np,
                Vec::new(),
                as_scalar,
                v.not,
                semi_join_rewrite,
                no_decorrelate,
            )?;
            pc.plan = Some(new_plan);
            if !as_scalar {
                return Ok(true);
            }
            let node = pctx.arena.get(new_plan);
            let schema = node.schema(&pctx.arena);
            let names = node.output_names(&pctx.arena);
            let last = schema.len() - 1;
            let col = Expr::Column((*schema.columns[last]).clone()).into_ref();
            let name = Arc::clone(&names[last]);
            self.ctx_stack_append(col, name);
            return Ok(true);
        }

        // Uncorrelated EXISTS: optimize and evaluate (or create ScalarSubQueryExpr under EXPLAIN).
        let nth_plan_backup = pctx.vars.stmt_ctx().stmt_hints.force_nth_plan;
        pctx.vars.stmt_ctx_mut().stmt_hints.force_nth_plan = -1;
        let opt_res = do_optimize_plan(pctx, pc.builder.opt_flag, np);
        pctx.vars.stmt_ctx_mut().stmt_hints.force_nth_plan = nth_plan_backup;
        let (physical_plan, _) = opt_res?;

        if pctx.vars.stmt_ctx().in_explain_stmt
            && !pctx.vars.stmt_ctx().in_explain_analyze_stmt
            && pctx.vars.explain_non_evaled_sub_query
        {
            let new_col_id = pctx.vars.alloc_plan_column_id();
            let np_offset = pctx.arena.get(np).query_block_offset();
            let (ret_tp, coercibility) = pctx
                .arena
                .get(np)
                .schema(&pctx.arena)
                .columns
                .first()
                .map(|c| ((*c.ret_type).clone(), c.coercibility()))
                .unwrap_or_else(|| {
                    (
                        new_field_type(TypeTiny),
                        tidb_expression::CoercibilityNumeric,
                    )
                });
            let subquery_ctx = Arc::new(
                crate::core::scalar_subq_expression::ScalarSubqueryEvalCtx::new(
                    physical_plan,
                    pc.builder.is.clone(),
                    vec![new_col_id],
                )
                .init(pctx, np_offset),
            );
            pctx.vars
                .register_scalar_sub_q(Arc::clone(&subquery_ctx) as _);
            let scalar_sub_q = Expr::ScalarSubQuery(tidb_expression::ScalarSubQuery::new(
                new_col_id,
                ret_tp,
                coercibility,
            ))
            .into_ref();
            if v.not {
                let not_wrapped = new_function(
                    self.sctx,
                    fnames::UnaryNot,
                    new_field_type(TypeTiny),
                    vec![scalar_sub_q],
                )?;
                self.ctx_stack_append(not_wrapped, empty_name());
            } else {
                self.ctx_stack_append(scalar_sub_q, empty_name());
            }
            return Ok(true);
        }

        let eval_fn = pctx.eval_subquery_first_row.clone().ok_or_else(|| {
            tidb_base::errors::new("EvalSubqueryFirstRow callback is not configured")
        })?;
        let row = pctx.eval_subquery_first_row(&eval_fn, &physical_plan, pc.builder.is.as_ref())?;
        if (row.is_some() && !v.not) || (row.is_none() && v.not) {
            self.ctx_stack_append(Expr::Constant(new_signed_one()).into_ref(), empty_name());
        } else {
            self.ctx_stack_append(Expr::Constant(new_signed_zero()).into_ref(), empty_name());
        }
        Ok(true)
    }

    // go: expressionRewriter.handleInSubquery L1 [M-PLAN, M-CTX]
    fn handle_in_subquery(
        &mut self,
        v: &'ast ast::PatternInExpr,
        sel_expr: &'ast AstExpr,
    ) -> Result<bool, Error> {
        let as_scalar = self.as_scalar;
        self.as_scalar = true;
        self.visit_expr(VisitExpr::Ast(&v.expr))?;
        let mut lexpr = Arc::clone(self.ctx_stack.last().expect("lexpr on ctx_stack"));
        let AstExpr::Subquery(subq) = sel_expr else {
            return Err(go_errorf(
                "Unknown compare type %s",
                go_args![node_type_name(sel_expr)],
            ));
        };
        let (np, hint_flags) = self.build_subquery(subq, SubQueryCtx::HandlingInSubquery)?;
        let np_cols: Vec<Arc<Column>> = {
            let pc = self.plan_ctx.as_ref().expect("plan ctx");
            let arena = pc.arena().expect("arena");
            arena.get(np).schema(arena).columns.to_vec()
        };
        let l_len = get_row_len(&lexpr);
        if l_len != np_cols.len() {
            return Err(ErrOperandColumns.gen_with_stack_by_args(go_args![l_len as i64]));
        }
        let eval_ctx = self.eval_ctx();
        let rexpr = if np_cols.len() == 1 {
            let mut r_col = (*np_cols[0]).clone();
            if v.not || as_scalar {
                let r_expr = Expr::Column(r_col.clone()).into_ref();
                if !expr_not_null(&*eval_ctx, &lexpr) || !expr_not_null(&*eval_ctx, &r_expr) {
                    r_col.in_operand = true;
                    lexpr = set_expr_column_in_operand(&lexpr);
                }
            }
            Expr::Column(r_col).into_ref()
        } else {
            let mut args = Vec::with_capacity(np_cols.len());
            let mut new_largs: Option<Vec<ExprRef>> = None;
            for (i, col) in np_cols.iter().enumerate() {
                let mut col_copy = (**col).clone();
                if v.not || as_scalar {
                    let larg = get_func_arg(&lexpr, i);
                    let r_expr = Expr::Column(col_copy.clone()).into_ref();
                    let larg_not_null = larg
                        .as_ref()
                        .is_some_and(|la| expr_not_null(&*eval_ctx, la));
                    if !larg_not_null || !expr_not_null(&*eval_ctx, &r_expr) {
                        col_copy.in_operand = true;
                        if let Some(la) = larg {
                            let l_vec = new_largs.get_or_insert_with(|| {
                                lexpr
                                    .as_scalar_function()
                                    .expect("row lexpr")
                                    .get_args()
                                    .to_vec()
                            });
                            l_vec[i] = set_expr_column_in_operand(&la);
                        }
                    }
                }
                args.push(Expr::Column(col_copy).into_ref());
            }
            if let Some(l_vec) = new_largs {
                let l_ret_tp = l_vec[0].get_type(&*eval_ctx).into_owned();
                lexpr = self.new_function(fnames::RowFunc, l_ret_tp, l_vec)?;
            }
            let ret_tp = args[0].get_type(&*eval_ctx).into_owned();
            self.new_function(fnames::RowFunc, ret_tp, args)?
        };
        let check_condition = self.construct_binary_op_function(&lexpr, &rexpr, fnames::EQ)?;

        let lt = lexpr.get_type(&*eval_ctx);
        let rt = rexpr.get_type(&*eval_ctx);
        let coll_flag = compatible_collate(lt.get_collate(), rt.get_collate());

        let scalar_out: Option<(ExprRef, Arc<FieldName>)> = {
            let pc = self.plan_ctx.as_mut().expect("plan ctx");
            let cur_plan = pc.plan.expect("outer plan");
            let pctx = pc.pctx.as_deref_mut().expect("PlanCtx");
            let outer_schema = pctx.arena.get(cur_plan).schema(&pctx.arena).clone();
            let cor_cols =
                extract_cor_columns_by_schema4_logical_plan(&pctx.arena, np, &outer_schema);
            let mut no_decorrelate = is_no_decorrelate(
                pc.cur_clause,
                pctx.vars,
                &cor_cols,
                hint_flags,
                SubQueryCtx::HandlingInSubquery,
            );
            if !no_decorrelate && !cor_cols.is_empty() && !v.not {
                if pctx.vars.enable_alternative_logical_plans {
                    pctx.vars
                        .stmt_ctx_mut()
                        .mark_alternative_logical_plan_prefer_correlate();
                }
                if pctx.vars.enable_correlate_subquery {
                    no_decorrelate = true;
                }
            }

            let can_rewrite_to_join_agg = pctx.vars.get_allow_in_subq_to_join_and_agg()
                && !v.not
                && !as_scalar
                && cor_cols.is_empty()
                && coll_flag;
            if can_rewrite_to_join_agg && pctx.vars.enable_alternative_logical_plans {
                pctx.vars
                    .stmt_ctx_mut()
                    .mark_alternative_logical_plan_prefer_correlate();
            }
            let new_plan = if can_rewrite_to_join_agg && !pctx.vars.enable_correlate_subquery {
                pc.builder.opt_flag |= FlagEliminateAgg | FlagEliminateProjection | FlagJoinReOrder;
                let np_len = pctx.arena.get(np).schema(&pctx.arena).len();
                let agg = pc.builder.build_distinct(pctx, np, np_len)?;
                let mut join = LogicalJoin::init(pctx, pc.builder.get_select_offset());
                join.join_type = JoinType::InnerJoin;
                join.set_children(vec![cur_plan, agg]);
                let merged_schema = merge_schema(
                    Some(pctx.arena.get(cur_plan).schema(&pctx.arena)),
                    Some(pctx.arena.get(agg).schema(&pctx.arena)),
                )
                .expect("both schemas set");
                let mut output_names: NameSlice = NameSlice::with_capacity(merged_schema.len());
                output_names.extend_from_slice(pctx.arena.get(cur_plan).output_names(&pctx.arena));
                output_names.extend_from_slice(pctx.arena.get(agg).output_names(&pctx.arena));
                join.sp.set_schema(Some(merged_schema));
                join.sp.set_output_names(output_names);
                join.attach_on_conds(pctx, &split_cnf_items(&check_condition))?;
                // set FullSchema and FullNames for this join
                if let Some(left) = pctx.arena.downcast_ref::<LogicalJoin>(cur_plan)
                    && left.full_schema.is_some()
                {
                    join.full_schema = left.full_schema.clone();
                    join.full_names = left.full_names.clone();
                }
                if let Some(hints) = pc.builder.table_hints() {
                    join.set_preferred_join_type_and_order(pctx, Some(hints));
                }
                pctx.arena.alloc(Box::new(join))
            } else {
                let semi_rewrite = (hint_flags & HintFlagSemiJoinRewrite) > 0;
                let ap_id = pc.builder.build_semi_apply(
                    pctx,
                    cur_plan,
                    np,
                    split_cnf_items(&check_condition),
                    as_scalar,
                    v.not,
                    semi_rewrite,
                    no_decorrelate,
                )?;
                if cor_cols.is_empty()
                    && !v.not
                    && pctx.vars.enable_correlate_subquery
                    && let Some(ap) = pctx.arena.downcast_mut::<LogicalApply>(ap_id)
                {
                    ap.join.prefer_correlate = true;
                }
                ap_id
            };
            pc.plan = Some(new_plan);
            if as_scalar {
                let node = pctx.arena.get(new_plan);
                let schema = node.schema(&pctx.arena);
                let names = node.output_names(&pctx.arena);
                let last = schema.len() - 1;
                Some((
                    Expr::Column((*schema.columns[last]).clone()).into_ref(),
                    Arc::clone(&names[last]),
                ))
            } else {
                None
            }
        };

        self.ctx_stack_pop(1);
        if let Some((col, name)) = scalar_out {
            self.ctx_stack_append(col, name);
        }
        Ok(true)
    }

    // go: expressionRewriter.handleScalarSubquery L1 [M-PLAN, M-CTX]
    fn handle_scalar_subquery(&mut self, v: &'ast ast::SubqueryExpr) -> Result<bool, Error> {
        let (np, hint_flags) = self.build_subquery(v, SubQueryCtx::HandlingScalarSubquery)?;
        let eval_ctx = self.eval_ctx();

        enum ScalarOutcome {
            ApplySingle(ExprRef, Arc<FieldName>),
            ApplyMulti(Vec<ExprRef>),
            EvalSingle(Box<Constant>),
            EvalMulti(Vec<ExprRef>),
            ExplainNonEvaledSingle(ExprRef),
            ExplainNonEvaledMulti(Vec<ExprRef>),
        }

        let outcome = {
            let pc = self.plan_ctx.as_mut().expect("plan ctx");
            let cur_plan = pc.plan.expect("outer plan");
            let pctx = pc.pctx.as_deref_mut().expect("PlanCtx");
            let np = pc.builder.build_max_one_row(pctx, np);
            let outer_schema = pctx.arena.get(cur_plan).schema(&pctx.arena).clone();
            let cor_cols =
                extract_cor_columns_by_schema4_logical_plan(&pctx.arena, np, &outer_schema);
            let no_decorrelate = is_no_decorrelate(
                pc.cur_clause,
                pctx.vars,
                &cor_cols,
                hint_flags,
                SubQueryCtx::HandlingScalarSubquery,
            );

            if pc.builder.disable_sub_query_preprocessing
                || !extract_correlated_cols4_logical_plan(&pctx.arena, np).is_empty()
                || has_cte_consumer_in_sub_plan(&pctx.arena, np)
            {
                let ap_id = pc.builder.build_apply_with_join_type(
                    pctx,
                    cur_plan,
                    np,
                    JoinType::LeftOuterJoin,
                    no_decorrelate,
                );
                pc.plan = Some(ap_id);
                let np_cols = pctx.arena.get(np).schema(&pctx.arena).columns.clone();
                if np_cols.len() > 1 {
                    let new_cols: Vec<ExprRef> = np_cols
                        .iter()
                        .map(|c| Expr::Column((**c).clone()).into_ref())
                        .collect();
                    ScalarOutcome::ApplyMulti(new_cols)
                } else {
                    let node = pctx.arena.get(ap_id);
                    let schema = node.schema(&pctx.arena);
                    let names = node.output_names(&pctx.arena);
                    let last = schema.len() - 1;
                    ScalarOutcome::ApplySingle(
                        Expr::Column((*schema.columns[last]).clone()).into_ref(),
                        Arc::clone(&names[last]),
                    )
                }
            } else {
                let nth_plan_backup = pctx.vars.stmt_ctx().stmt_hints.force_nth_plan;
                pctx.vars.stmt_ctx_mut().stmt_hints.force_nth_plan = -1;
                let opt_res = do_optimize_plan(pctx, pc.builder.opt_flag, np);
                pctx.vars.stmt_ctx_mut().stmt_hints.force_nth_plan = nth_plan_backup;
                let (physical_plan, _) = opt_res?;

                if pctx.vars.stmt_ctx().in_explain_stmt
                    && !pctx.vars.stmt_ctx().in_explain_analyze_stmt
                    && pctx.vars.explain_non_evaled_sub_query
                {
                    let np_offset = pctx.arena.get(np).query_block_offset();
                    let np_cols = pctx.arena.get(np).schema(&pctx.arena).columns.clone();
                    let mut new_col_ids = Vec::with_capacity(np_cols.len());
                    let mut new_exprs = Vec::with_capacity(np_cols.len());
                    for col in &np_cols {
                        let new_col_id = pctx.vars.alloc_plan_column_id();
                        new_col_ids.push(new_col_id);
                        new_exprs.push(
                            Expr::ScalarSubQuery(tidb_expression::ScalarSubQuery::new(
                                new_col_id,
                                (*col.ret_type).clone(),
                                col.coercibility(),
                            ))
                            .into_ref(),
                        );
                    }
                    let subquery_ctx = Arc::new(
                        crate::core::scalar_subq_expression::ScalarSubqueryEvalCtx::new(
                            physical_plan,
                            pc.builder.is.clone(),
                            new_col_ids,
                        )
                        .init(pctx, np_offset),
                    );
                    pctx.vars
                        .register_scalar_sub_q(Arc::clone(&subquery_ctx) as _);
                    if new_exprs.len() == 1 {
                        ScalarOutcome::ExplainNonEvaledSingle(new_exprs.remove(0))
                    } else {
                        ScalarOutcome::ExplainNonEvaledMulti(new_exprs)
                    }
                } else {
                    let eval_fn = pctx.eval_subquery_first_row.clone().ok_or_else(|| {
                        tidb_base::errors::new("EvalSubqueryFirstRow callback is not configured")
                    })?;
                    let mut row_iter = pctx
                        .eval_subquery_first_row(&eval_fn, &physical_plan, pc.builder.is.as_ref())?
                        .unwrap_or_default()
                        .into_iter();
                    let np_cols = pctx.arena.get(np).schema(&pctx.arena).columns.clone();
                    if np_cols.len() > 1 {
                        let mut new_cols = Vec::with_capacity(np_cols.len());
                        for col in &np_cols {
                            let data = row_iter.next().unwrap_or_default();
                            let c = Constant::new(data, (*col.ret_type).clone());
                            c.collation_info.set_coercibility(col.coercibility());
                            new_cols.push(Expr::Constant(c).into_ref());
                        }
                        ScalarOutcome::EvalMulti(new_cols)
                    } else {
                        let datum = row_iter.next().unwrap_or_default();
                        let c = Constant::new(datum, (*np_cols[0].ret_type).clone());
                        c.collation_info.set_coercibility(np_cols[0].coercibility());
                        ScalarOutcome::EvalSingle(Box::new(c))
                    }
                }
            }
        };

        match outcome {
            ScalarOutcome::ApplySingle(col, name) => self.ctx_stack_append(col, name),
            ScalarOutcome::ApplyMulti(new_cols)
            | ScalarOutcome::EvalMulti(new_cols)
            | ScalarOutcome::ExplainNonEvaledMulti(new_cols) => {
                let ret_tp = new_cols[0].get_type(&*eval_ctx).into_owned();
                let row_expr = self.new_function(fnames::RowFunc, ret_tp, new_cols)?;
                self.ctx_stack_append(row_expr, empty_name());
            }
            ScalarOutcome::EvalSingle(c) => {
                self.ctx_stack_append(Expr::Constant(*c).into_ref(), empty_name());
            }
            ScalarOutcome::ExplainNonEvaledSingle(expr) => {
                self.ctx_stack_append(expr, empty_name());
            }
        }
        Ok(true)
    }

    // go: expressionRewriter.evalDefaultExprForTable L1
    fn eval_default_expr_for_table(
        &mut self,
        v: &ast::DefaultExpr,
        tbl: &tidb_model::TableInfo,
    ) -> Result<(), Error> {
        let Some(col_name) = v.name.as_deref() else {
            return Err(go_errorf(
                "Unsupported expr %s",
                go_args!["*ast.DefaultExpr"],
            ));
        };
        let idx = find_field_name(self.names_ref(), col_name)?;
        if idx < 0 {
            return Err(ErrUnknownColumn.gen_with_stack_by_args(go_args![
                column_name_orig_col_name(col_name),
                "field list"
            ]));
        }
        let name = Arc::clone(&self.names_ref()[idx as usize]);
        self.eval_field_default_value(&name, tbl)
    }

    // go: expressionRewriter.evalDefaultExprWithPlanCtx L1 [M-CTX]
    fn eval_default_expr_with_plan_ctx(&mut self, v: &ast::DefaultExpr) -> Result<(), Error> {
        let Some(col_name) = v.name.as_deref() else {
            return Err(go_errorf(
                "Unsupported expr %s",
                go_args!["*ast.DefaultExpr"],
            ));
        };
        let mut found: Option<Arc<FieldName>> = None;
        if let Some(pc) = self.plan_ctx.as_ref() {
            for names in pc.builder.all_names.iter().rev() {
                let idx = find_field_name(names, col_name)?;
                if idx >= 0 {
                    found = Some(Arc::clone(&names[idx as usize]));
                    break;
                }
            }
        }
        let name = match found {
            Some(n) => n,
            None => {
                let idx = find_field_name(self.names_ref(), col_name)?;
                if idx < 0 {
                    return Err(ErrUnknownColumn.gen_with_stack_by_args(go_args![
                        column_name_orig_col_name(col_name),
                        "field list"
                    ]));
                }
                Arc::clone(&self.names_ref()[idx as usize])
            }
        };

        let mut db_name = name.db_name.clone();
        if db_name.o.is_empty() {
            let current_db = self
                .plan_ctx
                .as_ref()
                .and_then(|pc| {
                    pc.pctx
                        .as_ref()
                        .map(|p| p.vars.current_db.as_str())
                        .or_else(|| pc.vars.as_ref().map(|v| v.current_db.as_str()))
                })
                .unwrap_or("");
            db_name = tidb_parser::model::CIStr::new(current_db);
        }
        if name.orig_tbl_name.o.is_empty() {
            return Err(tidb_infoschema::table::ErrNoDefaultValue
                .gen_with_stack_by_args(go_args![name.col_name.o.clone()]));
        }
        let tbl_meta = match self.plan_ctx.as_ref().and_then(|pc| pc.builder.is.as_ref()) {
            Some(is) => is.0.table_by_name(&db_name, &name.orig_tbl_name)?,
            None => {
                return Err(tidb_infoschema::error::ErrTableNotExists
                    .fast_gen_by_args(go_args![db_name.o, name.orig_tbl_name.o.clone()]));
            }
        };
        self.eval_field_default_value(&name, &tbl_meta)
    }

    // go: expressionRewriter.evalFieldDefaultValue L1
    fn eval_field_default_value(
        &mut self,
        field: &FieldName,
        tbl_info: &tidb_model::TableInfo,
    ) -> Result<(), Error> {
        let col_name = if field.orig_col_name.l.is_empty() {
            field.col_name.l.as_str()
        } else {
            field.orig_col_name.l.as_str()
        };
        let Some(col) = tbl_info.find_public_column_by_name(col_name) else {
            return Err(ErrUnknownColumn
                .gen_with_stack_by_args(go_args![col_name.to_owned(), "field_list"]));
        };
        let is_current_timestamp = has_current_datetime_default(col);
        let col_tp = col.field_type.get_type();
        let val = if is_current_timestamp
            && (col_tp == TypeDatetime || col_tp == tidb_base::mysql::TypeTimestamp)
        {
            let Ok(t) = tidb_expression::helper::get_time_value(
                self.sctx,
                tidb_expression::helper::TimeValueArg::Str(ast::funcs::CurrentTimestamp),
                col_tp,
                col.field_type.get_decimal(),
                None,
            ) else {
                // Go expression_rewriter.go:2765-2767 returns early without setting er.err.
                return Ok(());
            };
            Constant::new(t, new_field_type(col_tp))
        } else {
            let d = tidb_infoschema::table::column::get_col_default_value(self.sctx, col)?;
            Constant::new(d, col.field_type.clone())
        };
        self.ctx_stack_append(Expr::Constant(val).into_ref(), empty_name());
        Ok(())
    }
}

/// hasCurrentDatetimeDefault checks if column has current_timestamp default value.
// go: hasCurrentDatetimeDefault L1
pub fn has_current_datetime_default(col: &tidb_model::ColumnInfo) -> bool {
    match col.get_default_value() {
        tidb_model::DefaultValueRef::Value(tidb_model::AnyValue::Value(
            tidb_base::gostd::json::Value::String(s),
        )) => s.to_lowercase() == ast::funcs::CurrentTimestamp,
        _ => false,
    }
}

/// Unwraps `((SELECT ...))` inside a 1-element `PatternInExpr.list` (Go `expression_rewriter.go:598-611`).
// glue: immutable-AST helper for PatternInExpr parenthesized subquery
fn unwrap_paren_subquery(list: &[AstExpr]) -> Option<&AstExpr> {
    if list.len() != 1 {
        return None;
    }
    let mut x = &list[0];
    loop {
        match x {
            AstExpr::Subquery(_) => return Some(x),
            AstExpr::Paren(y) => x = y,
            _ => return None,
        }
    }
}

/// `hasCTEConsumerInSubPlan` checks whether a subquery plan contains a `LogicalCTE` consumer.
// go: hasCTEConsumerInSubPlan L1
fn has_cte_consumer_in_sub_plan(arena: &crate::arena::PlanArena, p: PlanId) -> bool {
    if arena.get(p).kind() == LogicalKind::CTE {
        return true;
    }
    for &child in arena.get(p).children() {
        if has_cte_consumer_in_sub_plan(arena, child) {
            return true;
        }
    }
    false
}

/// popExistsSubPlan will remove the useless plan in exist's child.
// go: expressionRewriter.popExistsSubPlan L1 [M-PLAN, M-CTX]
fn pop_exists_sub_plan(builder: &PlanBuilder<'_>, ctx: &mut PlanCtx<'_>, mut p: PlanId) -> PlanId {
    loop {
        match ctx.arena.get(p).kind() {
            // This can be removed when in exists clause,
            // e.g. exists(select count(*) from t order by a) is equal to exists t.
            LogicalKind::Projection | LogicalKind::Sort => {
                p = ctx.arena.get(p).children()[0];
            }
            LogicalKind::Aggregation => {
                let agg = ctx
                    .arena
                    .downcast_ref::<LogicalAggregation>(p)
                    .expect("LogicalAggregation");
                if agg.group_by_items.is_empty() {
                    let mut dual = LogicalTableDual::init(ctx, builder.get_select_offset());
                    dual.row_count = 1;
                    p = ctx.arena.alloc(Box::new(dual));
                    break;
                }
                p = ctx.arena.get(p).children()[0];
            }
            _ => break,
        }
    }
    p
}

// go: isNoDecorrelate L1 [M-CTX]
fn is_no_decorrelate(
    cur_clause: ClauseCode,
    vars: &mut SessionVars,
    cor_cols: &[Arc<CorrelatedColumn>],
    hint_flags: u64,
    s_ctx: SubQueryCtx,
) -> bool {
    let mut no_decorrelate = (hint_flags & HintFlagNoDecorrelate) > 0;
    if cor_cols.is_empty() {
        if no_decorrelate {
            vars.stmt_ctx().set_hint_warning(
                "NO_DECORRELATE() is inapplicable because there are no correlated columns.",
            );
            no_decorrelate = false;
        }
    } else {
        let semi_join_rewrite = (hint_flags & HintFlagSemiJoinRewrite) > 0;
        if !(semi_join_rewrite && s_ctx == SubQueryCtx::HandlingExistsSubquery) {
            let valid_subq_type = matches!(
                s_ctx,
                SubQueryCtx::HandlingScalarSubquery | SubQueryCtx::HandlingExistsSubquery
            );
            if valid_subq_type
                && cur_clause == ClauseCode::FieldList
                && !no_decorrelate
                && vars.enable_no_decorrelate_in_select
            {
                no_decorrelate = true;
            }
        }
    }
    no_decorrelate
}

/// hasLimit checks whether `plan` or any descendant in the logical plan tree is a `LogicalLimit`.
// go: hasLimit L1 [M-PLAN]
pub(crate) fn has_limit(arena: &PlanArena, plan: PlanId) -> bool {
    let node = arena.get(plan);
    if node.kind() == LogicalKind::Limit {
        return true;
    }
    node.children().iter().any(|&child| has_limit(arena, child))
}

/// `arg.GetType().SetCollate(c)` on the rewriter's own node (spec §3 item 9). Go's
/// `Constant.GetType` of a parameter marker returns a fresh type, so the write is lost
/// there, as in `with_type_mut`.
// glue: Expression.GetType().SetCollate
fn set_type_collate(e: &mut ExprRef, collate: &str) {
    match Arc::make_mut(e) {
        Expr::Column(c) => c.ret_type_mut().set_collate(collate),
        Expr::CorrelatedColumn(c) => c.column.ret_type_mut().set_collate(collate),
        Expr::Constant(c) => {
            if c.param_marker.is_none() {
                c.ret_type.set_collate(collate);
            }
        }
        Expr::ScalarFunction(sf) => sf.ret_type_mut().set_collate(collate),
        Expr::ScalarSubQuery(s) => s.constant.ret_type.set_collate(collate),
    }
}

/// findFieldNameFromNaturalUsingJoin.
///
/// Walks down Limit / Selection / TopN / Sort / MaxOneRow to a join/apply's full schema
/// (the merged columns of NATURAL JOIN / USING).
// go: findFieldNameFromNaturalUsingJoin L1 [M-PLAN]
pub fn find_field_name_from_natural_using_join(
    arena: Option<&PlanArena>,
    p: Option<PlanId>,
    v: &ast::ColumnName,
) -> Result<Option<(ExprRef, Arc<FieldName>)>, Error> {
    let (Some(arena), Some(p)) = (arena, p) else {
        return Ok(None);
    };
    let plan = arena.get(p);
    match plan.kind() {
        LogicalKind::Limit
        | LogicalKind::Selection
        | LogicalKind::TopN
        | LogicalKind::Sort
        | LogicalKind::MaxOneRow => {
            find_field_name_from_natural_using_join(Some(arena), Some(plan.children()[0]), v)
        }
        LogicalKind::Join => {
            let x = plan
                .as_any()
                .downcast_ref::<crate::logicalop::LogicalJoin>()
                .expect("LogicalJoin");
            if let Some(full_schema) = &x.full_schema {
                let idx = tidb_expression::simple_rewriter::find_field_name(&x.full_names, v)?;
                if idx >= 0 {
                    return Ok(Some((
                        Arc::new(Expr::Column((*full_schema.columns[idx as usize]).clone())),
                        Arc::clone(&x.full_names[idx as usize]),
                    )));
                }
            }
            Ok(None)
        }
        LogicalKind::Apply => {
            // LogicalApply embeds LogicalJoin, so it also has FullSchema/FullNames for USING/NATURAL joins.
            // When FullSchema is nil, treat Apply as a transparent wrapper and recurse into the outer
            // (left) child, which may itself be a LogicalJoin with FullSchema for a USING/NATURAL join.
            let x = plan
                .as_any()
                .downcast_ref::<crate::logicalop::LogicalApply>()
                .expect("LogicalApply");
            let Some(full_schema) = &x.join.full_schema else {
                return find_field_name_from_natural_using_join(
                    Some(arena),
                    Some(plan.children()[0]),
                    v,
                );
            };
            let idx = tidb_expression::simple_rewriter::find_field_name(&x.join.full_names, v)?;
            if idx >= 0 {
                return Ok(Some((
                    Arc::new(Expr::Column((*full_schema.columns[idx as usize]).clone())),
                    Arc::clone(&x.join.full_names[idx as usize]),
                )));
            }
            Ok(None)
        }
        _ => Ok(None),
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use tidb_base::Error;
    use tidb_sessionctx::exprstatic as es;
    use tidb_sessionctx::variable::session::{GlobalVarAccessor, SessionVars};

    use super::eval_ast_expr_with_plan_ctx;

    struct StaticAcc(HashMap<String, String>);
    impl GlobalVarAccessor for StaticAcc {
        fn get_global_sys_var(&self, name: &str) -> Result<String, Error> {
            Ok(self.0.get(name).cloned().unwrap_or_default())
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

    #[test]
    fn eval_ast_expr_with_plan_ctx_handles_sysvar_without_panic() {
        let ev = es::new_eval_context(vec![
            es::with_type_flags(tidb_types::context::DefaultStmtFlags),
            es::with_location(Some(tidb_base::gostd::time::utc())),
            es::with_current_db("test".to_owned()),
        ]);
        let expr_ctx = es::new_expr_context(vec![es::with_eval_ctx(ev)]);

        let stmt = tidb_parser::parse(
            "SELECT @@max_execution_time",
            &tidb_parser::ParseOptions::default(),
        )
        .unwrap()
        .stmts
        .remove(0);
        let tidb_parser::ast::Stmt::Select(mut sel) = stmt else {
            panic!("expected SELECT");
        };
        let var_expr = sel.fields.fields.remove(0).expr.unwrap();

        // Missing SessionVars returns an explicit error instead of panicking.
        let err = eval_ast_expr_with_plan_ctx(&*expr_ctx, None, &var_expr).unwrap_err();
        assert!(
            err.to_string()
                .contains("session vars required for system variable rewrite"),
            "{err}"
        );

        // When SessionVars is threaded through, system variables evaluate normally.
        let mut vars = SessionVars::new(Box::new(StaticAcc(HashMap::new())));
        vars.set_system_var("max_execution_time", "500").unwrap();
        let datum = eval_ast_expr_with_plan_ctx(&*expr_ctx, Some(&mut vars), &var_expr).unwrap();
        assert_eq!(datum.get_uint64(), 500);
    }

    #[test]
    fn field_name_index_matches_find_field_name_semantics() {
        use std::sync::Arc;

        use tidb_expression::simple_rewriter::find_field_name;
        use tidb_parser::ast;
        use tidb_parser::model::CIStr as MCIStr;
        use tidb_types::field_name::FieldName;

        use super::FieldNameIndex;

        let mk = |db: &str, tbl: &str, col: &str, redundant: bool, not_explicit: bool| {
            Arc::new(FieldName {
                db_name: MCIStr::new(db),
                tbl_name: MCIStr::new(tbl),
                col_name: MCIStr::new(col),
                redundant,
                not_explicit_usable: not_explicit,
                ..Default::default()
            })
        };
        let names = vec![
            mk("db1", "t1", "id", false, false),
            mk("db1", "t1", "dup", false, false),
            mk("db1", "t2", "dup", false, false),
            mk("db1", "t1", "red", true, false),
            mk("db1", "t2", "red", false, false),
            mk("db1", "t1", "hidden_col", false, true),
            mk("db1", "t1", "MixedCase", false, false),
        ];
        let index = FieldNameIndex::build(&names);

        let mk_ast = |db: &str, tbl: &str, col: &str| ast::ColumnName {
            schema: ast::CIStr { o: db.to_owned() },
            table: ast::CIStr { o: tbl.to_owned() },
            name: ast::CIStr { o: col.to_owned() },
        };
        for q in [
            mk_ast("", "", "id"),
            mk_ast("", "t1", "id"),
            mk_ast("db1", "t1", "id"),
            mk_ast("db2", "t1", "id"),
            mk_ast("", "", "dup"),
            mk_ast("", "t1", "dup"),
            mk_ast("", "t2", "dup"),
            mk_ast("", "", "red"),
            mk_ast("", "", "hidden_col"),
            mk_ast("", "", "MIXEDCASE"),
            mk_ast("", "T1", "mixedcase"),
            mk_ast("", "", "missing"),
        ] {
            let expected = find_field_name(&names, &q);
            let actual = index.find(&names, &q);
            match (expected, actual) {
                (Ok(e), Ok(a)) => assert_eq!(e, a, "query={q:?}"),
                (Err(_), Err(_)) => {}
                (e, a) => panic!("mismatch for {q:?}: expected={e:?}, actual={a:?}"),
            }
        }
    }

    #[test]
    fn build_col_uid_index_matches_schema_column_index() {
        use std::sync::Arc;

        use tidb_expression::{Column, new_schema};

        use super::build_col_uid_index;

        let mk = |uid: i64, is_prefix: bool| {
            Arc::new(Column {
                unique_id: uid,
                is_prefix,
                ..Column::default()
            })
        };

        type Case<'a> = (&'a str, Vec<Arc<Column>>, &'a [i64]);
        let cases: &[Case<'_>] = &[
            ("prefix_prefix", vec![mk(1, true), mk(1, true)], &[1, 99]),
            (
                "prefix_full_prefix",
                vec![mk(2, true), mk(2, false), mk(2, true)],
                &[2, 99],
            ),
            (
                "full_prefix_full",
                vec![mk(3, false), mk(3, true), mk(3, false)],
                &[3, 99],
            ),
            (
                "mixed_multi",
                vec![
                    mk(10, true),
                    mk(20, false),
                    mk(10, true),
                    mk(30, true),
                    mk(30, false),
                    mk(30, true),
                    mk(10, true),
                ],
                &[10, 20, 30, 40],
            ),
        ];

        for (label, cols, queries) in cases {
            let schema = new_schema(cols.clone());
            let map = build_col_uid_index(&schema.columns);
            for &uid in *queries {
                let target = Column {
                    unique_id: uid,
                    ..Column::default()
                };
                let expected = schema.column_index(&target);
                let actual = map.get(&uid).map_or(-1, |&i| i as isize);
                assert_eq!(actual, expected, "case={label} uid={uid}");
            }
        }
    }

    #[test]
    fn wide_projection_fast_and_slow_paths_match_visit_info_names_and_uids() {
        use std::sync::Arc;

        use tidb_base::Error;
        use tidb_base::mysql::TypeLong;
        use tidb_model::{ColumnInfo, StatePublic, TableInfo, ViewInfo};
        use tidb_parser::auth::UserIdentity;
        use tidb_parser::model::{AlgorithmUndefined, CIStr as MCIStr, SecurityDefiner};
        use tidb_parser::types::FieldType;
        use tidb_parser::{ParseOptions, parse};
        use tidb_sessionctx::exprstatic as es;
        use tidb_sessionctx::variable::session::SessionVars;

        use crate::core::logical_plan_builder::{ResultSetRef, SelectFieldW};
        use crate::core::plan_cache_utils::InfoSchemaLookup;
        use crate::core::planbuilder::new_plan_builder;
        use crate::core::preprocess::{
            InfoSchemaHandle, PreprocessorReturn, preprocess, with_domain_info_schema,
            with_preprocessor_return,
        };
        use crate::core::resolve::new_node_w;
        use crate::planctx::PlanCtx;

        const N: usize = 16;

        #[derive(Clone)]
        struct TestIS {
            tbl: Arc<TableInfo>,
            view: Arc<TableInfo>,
        }
        impl InfoSchemaLookup for TestIS {
            fn table_by_name(
                &self,
                schema: &MCIStr,
                table: &MCIStr,
            ) -> Result<Arc<TableInfo>, Error> {
                if schema.l == "test" {
                    if table.l == "t" {
                        return Ok(Arc::clone(&self.tbl));
                    }
                    if table.l == "v" {
                        return Ok(Arc::clone(&self.view));
                    }
                }
                Err(tidb_base::errors::new(format!(
                    "table {}.{} not found",
                    schema.o, table.o
                )))
            }
            fn table_by_id(&self, id: i64) -> Result<Option<Arc<TableInfo>>, Error> {
                if id == self.tbl.id {
                    Ok(Some(Arc::clone(&self.tbl)))
                } else if id == self.view.id {
                    Ok(Some(Arc::clone(&self.view)))
                } else {
                    Ok(None)
                }
            }
            fn schema_name_by_id(&self, _id: i64) -> Option<MCIStr> {
                Some(MCIStr::new("test"))
            }
            fn schema_meta_version(&self) -> i64 {
                1
            }
            fn snapshot(&self) -> Arc<dyn InfoSchemaLookup> {
                Arc::new(self.clone())
            }
        }

        let cols: Vec<Arc<ColumnInfo>> = (0..N)
            .map(|i| {
                let mut ft = FieldType::new(TypeLong);
                ft.set_charset("binary");
                ft.set_collate("binary");
                Arc::new(ColumnInfo {
                    id: (i + 1) as i64,
                    name: MCIStr::new(&format!("c{i}")),
                    offset: i as isize,
                    field_type: ft,
                    state: StatePublic,
                    ..Default::default()
                })
            })
            .collect();
        let col_list: String = (0..N)
            .map(|i| format!("c{i}"))
            .collect::<Vec<_>>()
            .join(", ");
        let paren_col_list: String = (0..N)
            .map(|i| format!("(c{i})"))
            .collect::<Vec<_>>()
            .join(", ");

        let tbl = Arc::new(TableInfo {
            id: 100,
            dbid: 1,
            name: MCIStr::new("t"),
            columns: Some(cols.clone()),
            pk_is_handle: false,
            state: StatePublic,
            version: 5,
            max_column_id: N as i64,
            ..Default::default()
        });
        let view = Arc::new(TableInfo {
            id: 101,
            dbid: 1,
            name: MCIStr::new("v"),
            columns: Some(cols),
            state: StatePublic,
            version: 5,
            max_column_id: N as i64,
            view: Some(Box::new(ViewInfo {
                algorithm: AlgorithmUndefined,
                definer: Some(Box::new(UserIdentity {
                    username: "root".to_owned(),
                    hostname: "%".to_owned(),
                    ..Default::default()
                })),
                security: SecurityDefiner,
                select_stmt: format!("SELECT {col_list} FROM `test`.`t`"),
                ..Default::default()
            })),
            ..Default::default()
        });
        let is = Arc::new(TestIS { tbl, view });

        #[derive(Debug, PartialEq, Eq)]
        struct Snapshot {
            visit_info: Vec<(u64, String, String, String, Option<String>, bool)>,
            names: Vec<(String, String, String, String, String)>,
            uids: Vec<i64>,
        }

        let run_sql = |sql: &str| -> Snapshot {
            let mut vars = SessionVars::new(Box::new(StaticAcc(HashMap::new())));
            vars.current_db = "test".to_owned();
            vars.allow_write_row_id = true;
            vars.user = Some(UserIdentity {
                username: "u1".to_owned(),
                hostname: "%".to_owned(),
                ..Default::default()
            });
            let mut stmt = parse(sql, &ParseOptions::default())
                .unwrap()
                .stmts
                .remove(0);
            let mut nw = new_node_w(&mut stmt);
            let (_, err) = preprocess(
                &mut vars,
                &mut nw,
                vec![
                    with_preprocessor_return(PreprocessorReturn {
                        info_schema: Some(InfoSchemaHandle(is.snapshot())),
                        ..Default::default()
                    }),
                    with_domain_info_schema(is.snapshot()),
                ],
            );
            err.unwrap();
            let expr_ctx = es::new_expr_context(Vec::new());
            let mut ctx = PlanCtx::new(&mut vars, expr_ctx);
            ctx.has_dirty_content = Some(Arc::new(|_| false));
            let mut builder = new_plan_builder(&[]);
            builder.init(ctx.vars, Some(InfoSchemaHandle(is.snapshot())), None);
            builder.resolve_ctx = Some(nw.get_resolve_context());
            let plan_id = builder.build(&mut ctx, nw.node).unwrap();
            let names = ctx
                .arena
                .get(plan_id)
                .output_names(&ctx.arena)
                .iter()
                .map(|n| {
                    (
                        n.db_name.l.clone(),
                        n.tbl_name.l.clone(),
                        n.col_name.l.clone(),
                        n.orig_tbl_name.l.clone(),
                        n.orig_col_name.l.clone(),
                    )
                })
                .collect();
            let uids = ctx
                .arena
                .get(plan_id)
                .schema(&ctx.arena)
                .columns
                .iter()
                .map(|c| c.unique_id)
                .collect();
            let visit_info = builder
                .get_visit_info()
                .iter()
                .map(|v| {
                    (
                        v.privilege,
                        v.db.clone(),
                        v.table.clone(),
                        v.column.clone(),
                        v.err.as_ref().map(ToString::to_string),
                        v.table_read_check_only,
                    )
                })
                .collect();
            Snapshot {
                visit_info,
                names,
                uids,
            }
        };

        // 1. Explicit 16-column projection on a base table.
        assert_eq!(
            run_sql(&format!("SELECT {col_list} FROM t")),
            run_sql(&format!("SELECT {paren_col_list} FROM t")),
            "explicit column list fast vs slow mismatch"
        );
        // 2. View (16 columns).
        assert_eq!(
            run_sql(&format!("SELECT {col_list} FROM v")),
            run_sql(&format!("SELECT {paren_col_list} FROM v")),
            "view projection fast vs slow mismatch"
        );
        // 3. CTE (16 columns, verifies CTE visit-info skip).
        assert_eq!(
            run_sql(&format!(
                "WITH cte AS (SELECT {col_list} FROM t) SELECT {col_list} FROM cte"
            )),
            run_sql(&format!(
                "WITH cte AS (SELECT {col_list} FROM t) SELECT {paren_col_list} FROM cte"
            )),
            "CTE projection fast vs slow mismatch"
        );
        // 4. `_tidb_rowid` + 16 columns (verifies `rowid_orig_tbl` + `check_col = ""`).
        assert_eq!(
            run_sql(&format!("SELECT _tidb_rowid, {col_list} FROM t")),
            run_sql(&format!("SELECT (_tidb_rowid), {paren_col_list} FROM t")),
            "_tidb_rowid projection fast vs slow mismatch"
        );
        // 5. `SELECT *` (`ReportTableErrOption`): compare direct `SELECT *` (fast path) against
        // `build_projection` on the same 16 parenthesized wildcard-unfolded fields (slow path).
        let star_fast = run_sql("SELECT * FROM t");
        let star_slow = {
            let fast_sql = format!("SELECT {paren_col_list} FROM t");
            let mut vars = SessionVars::new(Box::new(StaticAcc(HashMap::new())));
            vars.current_db = "test".to_owned();
            vars.user = Some(UserIdentity {
                username: "u1".to_owned(),
                hostname: "%".to_owned(),
                ..Default::default()
            });
            let mut stmt = parse(&fast_sql, &ParseOptions::default())
                .unwrap()
                .stmts
                .remove(0);
            let mut nw = new_node_w(&mut stmt);
            let (_, err) = preprocess(
                &mut vars,
                &mut nw,
                vec![
                    with_preprocessor_return(PreprocessorReturn {
                        info_schema: Some(InfoSchemaHandle(is.snapshot())),
                        ..Default::default()
                    }),
                    with_domain_info_schema(is.snapshot()),
                ],
            );
            err.unwrap();
            let expr_ctx = es::new_expr_context(Vec::new());
            let mut ctx = PlanCtx::new(&mut vars, expr_ctx);
            ctx.has_dirty_content = Some(Arc::new(|_| false));
            let mut builder = new_plan_builder(&[]);
            builder.init(ctx.vars, Some(InfoSchemaHandle(is.snapshot())), None);
            builder.resolve_ctx = Some(nw.get_resolve_context());
            let tidb_parser::ast::Stmt::Select(sel) = &*nw.node else {
                panic!("expected SELECT");
            };
            let p = builder
                .build_result_set_node(
                    &mut ctx,
                    ResultSetRef::Join(sel.from.as_ref().unwrap().table_refs.as_ref()),
                    false,
                )
                .unwrap();
            let fields: Vec<SelectFieldW<'_>> = sel
                .fields
                .fields
                .iter()
                .map(|f| {
                    let mut sf = SelectFieldW::of_ast(
                        f,
                        fast_sql.as_bytes(),
                        tidb_parser::gocharset::encoding::Encoding::UTF8,
                    );
                    sf.is_unfold_from_wild_card = true;
                    sf
                })
                .collect();
            let (plan_id, _, _) = builder
                .build_projection(&mut ctx, p, &fields, None, None, false, false)
                .unwrap();
            let names = ctx
                .arena
                .get(plan_id)
                .output_names(&ctx.arena)
                .iter()
                .map(|n| {
                    (
                        n.db_name.l.clone(),
                        n.tbl_name.l.clone(),
                        n.col_name.l.clone(),
                        n.orig_tbl_name.l.clone(),
                        n.orig_col_name.l.clone(),
                    )
                })
                .collect();
            let uids = ctx
                .arena
                .get(plan_id)
                .schema(&ctx.arena)
                .columns
                .iter()
                .map(|c| c.unique_id)
                .collect();
            let visit_info = builder
                .get_visit_info()
                .iter()
                .map(|v| {
                    (
                        v.privilege,
                        v.db.clone(),
                        v.table.clone(),
                        v.column.clone(),
                        v.err.as_ref().map(ToString::to_string),
                        v.table_read_check_only,
                    )
                })
                .collect();
            Snapshot {
                visit_info,
                names,
                uids,
            }
        };
        assert_eq!(star_fast, star_slow, "SELECT * fast vs slow mismatch");
    }

    #[test]
    fn d092_eval_ast_expr_time_unary_col_default_and_default_func() {
        use std::sync::Arc;
        use tidb_base::gostd::json::Value;
        use tidb_base::mysql::{TypeDatetime, TypeLong, TypeLonglong, TypeTimestamp, TypeVarchar};
        use tidb_chunk::Row;
        use tidb_expression::EvalState;
        use tidb_expression::helper::{TimeValueArg, get_time_value};
        use tidb_expression::simple_rewriter::{BuildOptions, parse_simple_expr};
        use tidb_infoschema::table::column::{eval_col_default_expr, get_col_default_value};
        use tidb_model::{AnyValue, ColumnInfo, StatePublic, TableInfo};
        use tidb_parser::model::CIStr;
        use tidb_parser::{ParseOptions, ast, parse};
        use tidb_sessionctx::exprctx::BuildContext;
        use tidb_types::field_type::new_field_type;

        super::register_expression_hooks();
        let expr_ctx = es::new_expr_context(Vec::new());

        // 1. eval_ast_expr: literal fast-path + unary + arithmetic + function call
        let parse_expr = |e: &str| -> ast::Expr {
            let mut out = parse(&format!("SELECT {e}"), &ParseOptions::default()).unwrap();
            let ast::Stmt::Select(sel) = out.stmts.remove(0) else {
                panic!("expected select");
            };
            sel.fields.fields.into_iter().next().unwrap().expr.unwrap()
        };

        let d_lit = super::eval_ast_expr(&*expr_ctx, &parse_expr("42")).unwrap();
        assert_eq!(d_lit.get_int64(), 42);

        let d_arith = super::eval_ast_expr(&*expr_ctx, &parse_expr("1 + 2 * 3")).unwrap();
        assert_eq!(d_arith.get_int64(), 7);

        let d_neg = super::eval_ast_expr(&*expr_ctx, &parse_expr("-1")).unwrap();
        assert_eq!(d_neg.get_int64(), -1);

        // 2. GetTimeValue with TimeValueArg::UnaryOperation (`+20200101` -> 2020-01-01; `-1` -> invalid time error, NOT blocked-by:D09.2)
        let ast::Expr::Unary(u_valid) = parse_expr("+20200101") else {
            panic!("expected unary expr");
        };
        let d_valid = get_time_value(
            &*expr_ctx,
            TimeValueArg::UnaryOperation(&u_valid),
            TypeDatetime,
            0,
            None,
        )
        .unwrap();
        assert_eq!(d_valid.get_mysql_time().year(), 2020);
        assert_eq!(d_valid.get_mysql_time().month(), 1);
        assert_eq!(d_valid.get_mysql_time().day(), 1);

        let ast::Expr::Unary(u_neg1) = parse_expr("-1") else {
            panic!("expected unary expr");
        };
        let err_neg1 = get_time_value(
            &*expr_ctx,
            TimeValueArg::UnaryOperation(&u_neg1),
            TypeDatetime,
            0,
            None,
        )
        .unwrap_err();
        assert!(
            tidb_base::blocked::blocked_by(&err_neg1).is_none(),
            "unexpected blocked error: {err_neg1:?}"
        );

        // 3. eval_col_default_expr & get_col_default_value (default_is_expr = true)
        let expr_int_col = ColumnInfo {
            id: 1,
            offset: 0,
            name: CIStr::new("c_expr_int"),
            state: StatePublic,
            field_type: new_field_type(TypeLonglong),
            default_is_expr: true,
            default_value: AnyValue::Value(Value::String("10 + 32".to_owned())),
            ..ColumnInfo::default()
        };
        let d_def = get_col_default_value(&*expr_ctx, &expr_int_col).unwrap();
        assert_eq!(d_def.get_int64(), 42);

        let d_eval_expr =
            eval_col_default_expr(&*expr_ctx, &expr_int_col, &parse_expr("100 - 1")).unwrap();
        assert_eq!(d_eval_expr.get_int64(), 99);

        let ts_expr_col = ColumnInfo {
            id: 2,
            offset: 1,
            name: CIStr::new("c_ts"),
            state: StatePublic,
            field_type: new_field_type(TypeTimestamp),
            default_is_expr: true,
            default_value: AnyValue::Value(Value::String(
                "str_to_date('1980-01-01','%Y-%m-%d')".to_owned(),
            )),
            ..ColumnInfo::default()
        };
        let d_ts = get_col_default_value(&*expr_ctx, &ts_expr_col).unwrap();
        assert_eq!(d_ts.get_mysql_time().year(), 1980);
        assert_eq!(d_ts.get_mysql_time().month(), 1);
        assert_eq!(d_ts.get_mysql_time().day(), 1);

        // 4. has_current_datetime_default + DEFAULT(col) via buildSimpleExpr (evalDefaultExprForTable)
        let cur_ts_col = ColumnInfo {
            id: 3,
            offset: 2,
            name: CIStr::new("c_cur_ts"),
            state: StatePublic,
            field_type: new_field_type(TypeTimestamp),
            default_value: AnyValue::Value(Value::String("CURRENT_TIMESTAMP".to_owned())),
            ..ColumnInfo::default()
        };
        assert!(super::has_current_datetime_default(&cur_ts_col));
        assert!(!super::has_current_datetime_default(&expr_int_col));

        let tbl = TableInfo {
            id: 1,
            name: CIStr::new("t_def"),
            state: StatePublic,
            columns: Some(vec![
                Arc::new(ColumnInfo {
                    id: 1,
                    offset: 0,
                    name: CIStr::new("a"),
                    state: StatePublic,
                    field_type: new_field_type(TypeLong),
                    default_value: AnyValue::Value(Value::String("77".to_owned())),
                    ..ColumnInfo::default()
                }),
                Arc::new(ColumnInfo {
                    id: 2,
                    offset: 1,
                    name: CIStr::new("s"),
                    state: StatePublic,
                    field_type: new_field_type(TypeVarchar),
                    default_value: AnyValue::Value(Value::String("hi".to_owned())),
                    ..ColumnInfo::default()
                }),
                Arc::new(cur_ts_col),
            ]),
            ..TableInfo::default()
        };
        let ctx_ref: tidb_sessionctx::exprctx::BuildContextRef = Arc::clone(&expr_ctx) as _;
        let opts = BuildOptions::with_table_info("test", &tbl);
        let e_a = parse_simple_expr(&ctx_ref, "DEFAULT(a)", &opts).unwrap();
        let v_a = e_a
            .eval(&*expr_ctx.get_eval_ctx(), &EvalState::new(), Row::default())
            .unwrap();
        assert_eq!(v_a.get_int64(), 77);

        let e_s = parse_simple_expr(&ctx_ref, "DEFAULT(s)", &opts).unwrap();
        let v_s = e_s
            .eval(&*expr_ctx.get_eval_ctx(), &EvalState::new(), Row::default())
            .unwrap();
        assert_eq!(v_s.get_string(), b"hi");

        let e_ts = parse_simple_expr(&ctx_ref, "DEFAULT(c_cur_ts)", &opts).unwrap();
        let v_ts = e_ts
            .eval(&*expr_ctx.get_eval_ctx(), &EvalState::new(), Row::default())
            .unwrap();
        assert!(!v_ts.get_mysql_time().is_zero());
    }
}
