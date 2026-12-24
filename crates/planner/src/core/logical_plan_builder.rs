//! go-file: pkg/planner/core/logical_plan_builder.go
//!
//! The SELECT builder (D09.1 part 1, VS1-21; design: D09.1 spec §3): `buildSelect` and what
//! it needs for a single-table query block — the data source, the WHERE / HAVING selection,
//! the projection with wildcard expansion, ORDER BY and LIMIT — plus `resolveHavingAndOrderBy`
//! (D09.4), and the LIMIT helpers of the point get fast path (VS1-11).
//!
//! - Go appends select fields to the AST (`sel.Fields.Fields`, wildcard expansion and the
//!   auxiliary fields of HAVING / ORDER BY) and restores them at the end. The Rust AST is
//!   borrowed, so the builder keeps its own field list ([`SelectFieldW`]) whose entries borrow
//!   the AST's nodes or own the column-name nodes it creates (spec §3 item 2).
//! - Joins of two sources with ON / USING / NATURAL (the join builder, D09.3 part A; spec
//!   `specs/D09.3-join-build/spec.md`) are built here; LATERAL and the apply builder (D09.3
//!   part C), subqueries (D09.6), ROLLUP and correlated aggregates (D09.4), CTEs and
//!   set operations (D09.5), views, virtual generated columns, locks, hints (D13.3),
//!   partitioned tables (D09.12) and the other branches the slice does not need are boundary
//!   stubs at the place Go takes them (spec §5).

#![allow(non_upper_case_globals)]

use std::borrow::Cow;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

use tidb_base::Error;
use tidb_base::blocked::{blocked, blocked_by};
use tidb_base::dbterror::ErrViewWrongList;
use tidb_base::dbterror::plannererrors::{
    ErrAggregateInOrderNotSelect, ErrAggregateOrderNonAggQuery, ErrAmbiguous, ErrBadTable,
    ErrCTERecursiveForbiddenJoinOrder, ErrCTERecursiveForbidsAggregation,
    ErrCTERecursiveRequiresNonRecursiveFirst, ErrCTERecursiveRequiresUnion, ErrDupFieldName,
    ErrFieldInGroupingNotGroupBy, ErrFieldInOrderNotSelect, ErrFieldNotInGroupBy,
    ErrIllegalReference, ErrInternal, ErrInvalidLateralJoin, ErrInvalidRequiresSingleReference,
    ErrInvalidWildCard, ErrMixOfGroupFuncAndFields, ErrNoSuchTable, ErrNonUniqTable,
    ErrNotSupportedYet, ErrPartitionClauseOnNonpartitioned, ErrTableaccessDenied, ErrUnknown,
    ErrUnknownColumn, ErrUnsupportedType, ErrViewInvalid, ErrViewNoExplain, ErrViewRecursive,
    ErrWindowCircularityInWindowGraph, ErrWindowDuplicateName, ErrWindowFrameEndIllegal,
    ErrWindowFrameIllegal, ErrWindowFrameStartIllegal, ErrWindowFunctionIgnoresFrame,
    ErrWindowInvalidWindowFuncAliasUse, ErrWindowInvalidWindowFuncUse,
    ErrWindowNoChildPartitioning, ErrWindowNoInherentFrame, ErrWindowNoRedefineOrderBy,
    ErrWindowNoSuchWindow, ErrWindowRangeBoundNotConstant, ErrWindowRangeFrameNumericType,
    ErrWindowRangeFrameOrderType, ErrWindowRangeFrameTemporalType, ErrWindowRowsIntervalUse,
    ErrWrongArguments, ErrWrongGroupField, ErrWrongNumberOfColumnsInSelect,
};
use tidb_base::go_args;
use tidb_base::gostd::is_one_of;
use tidb_base::mysql::{
    DefaultCharset, DefaultCollationName, DeletePriv, ExtendedPriv, LockTablesPriv, MaxRealWidth,
    NotNullFlag, PrivilegeType, RangeGraph, SQLMode, SelectPriv, ShowViewPriv, TypeDouble,
    TypeLonglong, TypeNull, TypeTiny, TypeVarchar, UnsignedFlag, UpdatePriv, has_not_null_flag,
    has_pri_key_flag,
};
use tidb_chunk::Row;
use tidb_expression::aggregation::{
    need_frame, new_agg_func_desc, new_window_func_desc, use_default_frame,
};
use tidb_expression::builtin_cast::try_push_cast_into_control_function_for_hybrid_type;
use tidb_expression::builtin_compare::{get_accurate_cmp_type, get_cmp_function};
use tidb_expression::builtin_grouping::{GROUPING_MODE_BIT_AND, GROUPING_MODE_NUMERIC_SET};
use tidb_expression::constant::{Constant, new_zero};
use tidb_expression::expression::{EvalState, TraverseAction, split_cnf_items};
use tidb_expression::grouping_sets::{
    adjust_nullability_from_grouping_sets, deduplicate_gby_expression, restore_gby_expression,
    rollup_grouping_sets,
};
use tidb_expression::scalar_function::{new_function, new_function_base};
use tidb_expression::simple_rewriter::{
    column_name_orig_col_name, column_name_string, find_field_name, find_field_name_idx_by_col_name,
};
use tidb_expression::util::{
    ParamMarkerInPrepareChecker, const_expr_consider_plan_cache, construct_position_expr,
    extract_columns, extract_cor_columns, get_string_from_constant, param_marker_expression,
    pos_from_position_expr,
};
use tidb_expression::{
    Column, CorrelatedColumn, Expr as PExpr, ExprRef, Schema, column2_exprs, eval_bool,
    gc_column_expr_is_tidb_shard, merge_schema, new_schema,
};
use tidb_infoschema::metadef::is_mem_db;
use tidb_infoschema::tables::find_primary_index;
use tidb_model::{
    ColumnInfo, ExtraHandleID, ExtraHandleName, ExtraPhysTblID, ExtraPhysTblIDName, StatePublic,
    TableCacheStatusEnable, TableInfo, TempTableLocal, new_extra_handle_col_info,
    new_extra_phys_tbl_id_col_info,
};
use tidb_parser::ast::{self, Expr, expression_deep_equal_with};
use tidb_parser::model::CIStr;
use tidb_parser::restore_window_spec_raw;
use tidb_parser::types::ETString;
use tidb_parser::types::UnspecifiedLength;
use tidb_sessionctx::errctx;
use tidb_sessionctx::exprctx::{BuildContext, ctx_with_handle_truncate_err_level};
use tidb_types::convert::str_to_uint;
use tidb_types::datum::new_string_datum;
use tidb_types::etc::{FieldType, is_type_numeric, is_type_temporal};
use tidb_types::field_name::{EmptyName, FieldName, NameSlice};
use tidb_types::field_type::{default_type_for_value, new_field_type, set_bin_chs_cln_flag};

use crate::arena::{PlanArena, PlanId, with_detached};
use crate::base::{LogicalKind, LogicalPlan};
use crate::core::expression_rewriter::{
    AggMapper, ByAddr, CheckSelectColumnPrivOption, ClauseCode, ColReplacements, VisitExpr,
    VisitedColumn, WindowMapper, clause_msg, eval_ast_expr, eval_ast_expr_with_plan_ctx, node_addr,
    value_expr_go_value,
};
use crate::core::find_best_task::compare_bool;
use crate::core::plan_cache_utils::table_is_view;
use crate::core::planbuilder::{
    CteInfo, DefinerViewVisitInfo, PlanBuilder, SubQueryCtx, VisitInfo,
    filter_path_by_isolation_read, get_possible_access_paths, has_agg_flag, has_window_flag,
    is_for_update_read_select_lock, split_where,
};
use crate::core::point_get_plan::value_expr_datum;
use crate::core::preprocess::try_lock_mdl_and_update_schema_if_necessary;
use crate::core::resolve::ContextRef;
use crate::core::rule::logical_rules::{
    FlagBuildKeyInfo, FlagConstantPropagation, FlagDecorrelate, FlagDeriveTopNFromWindow,
    FlagEliminateAgg, FlagEliminateOuterJoin, FlagEliminateProjection, FlagGcSubstitute,
    FlagJoinReOrder, FlagMaxMinEliminate, FlagPredicatePushDown, FlagPredicateSimplification,
    FlagPruneColumns, FlagPushDownAgg, FlagPushDownTopN, FlagResolveExpand, FlagSemiJoinRewrite,
    FlagSkewDistinctAgg,
};
use crate::core::util::{AggregateFuncExtractor, WindowFuncExtractor, table_has_dirty_content};
use crate::hint::hint::{
    PreferBCJoin, PreferHashJoin, PreferLeftAsHJBuild, PreferLeftAsHJProbe, PreferRewriteSemiJoin,
    PreferRightAsHJBuild, PreferRightAsHJProbe, PreferShuffleJoin, PreferTiFlash, PreferTiKV,
};
use crate::hint::{
    HintedIndex, HintedTable, PlanHints, collect_unmatched_hint_warnings, parse_plan_hints,
};
use crate::logicalop::{
    CTEClass, DataSource, FrameBound, JoinType, LogicalAggregation, LogicalApply, LogicalCTE,
    LogicalCTETable, LogicalExpand, LogicalJoin, LogicalLimit, LogicalMaxOneRow, LogicalProjection,
    LogicalSelection, LogicalSort, LogicalTableDual, LogicalTopN, LogicalWindow, WindowFrame,
};
use crate::planctx::PlanCtx;
use crate::property::SortItem;
use crate::util::column::index_info2_full_cols;
use crate::util::coreusage::{
    extract_cor_columns_by_schema4_logical_plan, extract_correlated_cols4_logical_plan,
};
use crate::util::handle_cols::{new_common_handle_cols, new_int_handle_cols};
use crate::util::null_misc::reset_not_null_flag;
use crate::util::{ByItems, HandleCols};

/// ErrExprInSelect is in select fields for the error of ErrFieldNotInGroupBy.
pub const ErrExprInSelect: &str = "SELECT list";
/// ErrExprInOrderBy is in order by items for the error of ErrFieldNotInGroupBy.
pub const ErrExprInOrderBy: &str = "ORDER BY";

/// getUintFromNode gets uint64 value from ast.Node.
/// For ordinary statement, node should be uint64 constant value.
/// For prepared statement, node is string. We should convert it to uint64.
///
/// Returns `(uVal, isNull, isExpectedType)`. Go's `ParamMarkerExpr.InExecute` lives on the
/// AST node (false during PREPARE, true during EXECUTE); the Rust AST keeps no value or flag
/// on the marker, so callers pass `in_execute` (`StmtContext.in_prepared_plan_building`) and
/// the parameter value is read from `PlanCacheParams` by `m.order()`.
// go: getUintFromNode L2 (in_execute passed by caller; parameter value read from PlanCacheParams)
pub fn get_uint_from_node(
    ctx: &dyn BuildContext,
    n: &Expr,
    must_int64_or_uint64: bool,
    in_execute: bool,
) -> (u64, bool, bool) {
    match n {
        // val = v.GetValue()
        Expr::Value(v) => match &v.datum {
            ast::Datum::Uint(v) => (*v, false, true),
            ast::Datum::Int(v) if *v >= 0 => (*v as u64, false, true),
            // TRUE / FALSE are int64 datums in Go (Datum.SetValue of a bool).
            ast::Datum::Bool(b) => (u64::from(*b), false, true),
            ast::Datum::Str(v) => {
                let (u_val, err) = str_to_uint(&ctx.get_eval_ctx().type_ctx(), v.as_bytes(), false);
                if err.is_err() {
                    return (0, false, false);
                }
                (u_val, false, true)
            }
            ast::Datum::RawBytes(v) => {
                let (u_val, err) = str_to_uint(&ctx.get_eval_ctx().type_ctx(), v.as_slice(), false);
                if err.is_err() {
                    return (0, false, false);
                }
                (u_val, false, true)
            }
            _ => (0, false, false),
        },
        Expr::ParamMarker(m) => {
            if !in_execute {
                return (0, false, true);
            }
            if must_int64_or_uint64 {
                let datum = ctx
                    .get_eval_ctx()
                    .get_param_value(m.order() as i64)
                    .unwrap_or_default();
                let (expected, _) = check_param_type_int64_or_uint64(&datum);
                if !expected {
                    return (0, false, false);
                }
            }
            let Ok(param) = param_marker_expression(ctx, m.order(), false) else {
                return (0, false, false);
            };
            let Ok((s, is_null)) =
                get_string_from_constant(&*ctx.get_eval_ctx(), &PExpr::Constant(param))
            else {
                return (0, false, false);
            };
            if is_null {
                return (0, true, true);
            }
            let (u_val, err) = str_to_uint(&ctx.get_eval_ctx().type_ctx(), &s, false);
            if err.is_err() {
                return (0, false, false);
            }
            (u_val, false, true)
        }
        _ => (0, false, false),
    }
}

// go: extractLimitCountOffset L1
pub fn extract_limit_count_offset(
    ctx: &dyn BuildContext,
    limit: &ast::Limit,
    in_execute: bool,
) -> Result<(u64, u64), Error> {
    let mut offset = 0;
    // limit.Count != nil: always set by the parser.
    let (c, _, is_expected_type) = get_uint_from_node(ctx, &limit.count, true, in_execute);
    if !is_expected_type {
        return Err(ErrWrongArguments.gen_with_stack_by_args(tidb_base::go_args!["LIMIT"]));
    }
    let count = c;
    if let Some(o) = &limit.offset {
        let (o, _, is_expected_type) = get_uint_from_node(ctx, o, true, in_execute);
        if !is_expected_type {
            return Err(ErrWrongArguments.gen_with_stack_by_args(tidb_base::go_args!["LIMIT"]));
        }
        offset = o;
    }
    Ok((count, offset))
}

/// appendVisitInfo.
// go: appendVisitInfo L1
pub fn append_visit_info(
    vi: &mut Vec<VisitInfo>,
    privilege: u64,
    db: &str,
    tbl: &str,
    col: &str,
    err: Option<Error>,
) {
    vi.push(VisitInfo {
        privilege,
        db: db.to_owned(),
        table: tbl.to_owned(),
        column: col.to_owned(),
        err,
        ..Default::default()
    });
}

impl PlanBuilder<'_> {
    /// Registers the table-read `SELECT` privilege entry (`column = "*"`) at a data-source
    /// boundary so queries without column references (e.g. `SELECT 1 FROM t`,
    /// `SELECT COUNT(*) FROM t`, `SUM(1)`, `EXISTS(SELECT 1 FROM t)`) cannot bypass table
    /// privilege checks (specs/D04.1-privilege/spec.md §5.2 items 1 & 3, ruling R29/R30).
    ///
    /// When `self.saved_views` is non-empty (expanding inside a view), the denial error is
    /// `1356 ErrViewInvalid` for the enclosing view instead of `1142` for the underlying table.
    // glue: R29/R30 table-read SelectPriv single-point registration
    pub fn append_table_select_visit_info(&mut self, db: &str, table: &str) {
        let gs = |s: &str| tidb_base::gofmt::Arg::from(s.to_owned());
        let err = if let Some((view_db, view_name)) = self.saved_views.last() {
            ErrViewInvalid.gen_with_stack_by_args(vec![gs(&view_db.o), gs(&view_name.o)])
        } else {
            ErrTableaccessDenied.fast_gen_by_args(vec![
                gs("SELECT"),
                gs(&self.user_name),
                gs(&self.host_name),
                gs(table),
            ])
        };
        append_visit_info(
            &mut self.visit_info,
            SelectPriv.0,
            db,
            table,
            "*",
            Some(err),
        );
        // Mark as table-read-check-only (ruling R29) so `get_db_table_info` preserves Go's
        // `StmtCtx.Tables` order and membership (#892); `unmark_table_read_check_for_count`
        // clears the mark when Go's own lowercase `count(...)` path would also register it.
        if let Some(last) = self.visit_info.last_mut() {
            last.table_read_check_only = true;
        }
    }
}

// ---------------------------------------------------------------- select fields

/// The expression of a [`SelectFieldW`]: a node of the statement's AST, or a column name the
/// builder created (Go allocates an `*ast.ColumnNameExpr`).
#[derive(Debug)]
pub enum FieldExpr<'a> {
    /// A node of the statement's AST.
    Ast(&'a Expr),
    /// A node the builder created.
    Built(Box<Expr>),
}

impl<'a> FieldExpr<'a> {
    /// The node.
    // glue: accessor of the builder's select field
    pub fn get(&self) -> &Expr {
        match self {
            FieldExpr::Ast(e) => e,
            FieldExpr::Built(e) => e,
        }
    }

    /// The node wrapped as a [`VisitExpr`] preserving `'a` for statement AST nodes.
    // glue: VisitExpr accessor for FieldExpr
    pub fn visit(&self) -> VisitExpr<'_, 'a> {
        match self {
            FieldExpr::Ast(e) => VisitExpr::Ast(e),
            FieldExpr::Built(e) => VisitExpr::Local(e),
        }
    }
}

/// A select field of the query block being built: Go's `*ast.SelectField`, including the
/// fields only the builder sets (`Auxiliary`, `AuxiliaryColInAgg`, `AuxiliaryColInOrderBy`,
/// `IsUnfoldFromWildCard`). See the module doc.
#[derive(Debug)]
pub struct SelectFieldW<'a> {
    /// WildCard.
    pub wild_card: Option<&'a ast::WildCardField>,
    /// Expr.
    pub expr: Option<FieldExpr<'a>>,
    /// AsName.
    pub as_name: ast::CIStr,
    /// Raw alias bytes when a string/backtick alias contains non-UTF-8 bytes.
    pub as_name_raw: Option<Vec<u8>>,
    /// The field's text (`Text()`), decoded with parse/prepare-time `character_set_client`.
    pub text: Cow<'a, str>,
    /// Raw expression header bytes when `latin1`/`binary` `OpDecodeReplace` leaves non-UTF-8 bytes.
    pub text_raw: Option<Vec<u8>>,
    /// Auxiliary means if this field is added by the planner.
    pub auxiliary: bool,
    /// AuxiliaryColInAgg means if this column is added to the select fields because it is
    /// referred by an aggregate function in HAVING / ORDER BY.
    pub auxiliary_col_in_agg: bool,
    /// AuxiliaryColInOrderBy means if this column is added to the select fields because it is
    /// referred by ORDER BY.
    pub auxiliary_col_in_order_by: bool,
    /// IsUnfoldFromWildCard means if this field is unfolded from a wildcard.
    pub is_unfold_from_wild_card: bool,
}

impl<'a> SelectFieldW<'a> {
    /// The field of the AST node `f`; `raw_sql` is the statement's raw SQL bytes and `client_enc`
    /// is the parse/prepare-time `character_set_client` encoding (Go `ast.Node.SetText(enc, raw)`).
    // glue: the builder's view of an ast.SelectField
    pub fn of_ast(
        f: &'a ast::SelectField,
        raw_sql: &'a [u8],
        client_enc: tidb_parser::gocharset::encoding::Encoding,
    ) -> SelectFieldW<'a> {
        let slice = f
            .text
            .and_then(|sp| raw_sql.get(sp.start()..sp.end()))
            .unwrap_or(&[]);
        let (decoded, _) =
            client_enc.transform(slice, tidb_parser::gocharset::encoding::OpDecodeReplace);
        let (text, text_raw) = match decoded {
            Cow::Borrowed(_) => match std::str::from_utf8(slice) {
                Ok(s) => (Cow::Borrowed(s), None),
                Err(_) => (
                    Cow::Owned(tidb_parser::go_utf8_replace_per_byte(slice)),
                    Some(slice.to_vec()),
                ),
            },
            Cow::Owned(bytes) => match String::from_utf8(bytes) {
                Ok(s) => (Cow::Owned(s), None),
                Err(e) => {
                    let raw = e.into_bytes();
                    (
                        Cow::Owned(tidb_parser::go_utf8_replace_per_byte(&raw)),
                        Some(raw),
                    )
                }
            },
        };
        SelectFieldW {
            wild_card: f.wild_card.as_deref(),
            expr: f.expr.as_ref().map(FieldExpr::Ast),
            as_name: f.as_name.clone(),
            as_name_raw: f.as_name_raw.clone(),
            text,
            text_raw,
            auxiliary: false,
            auxiliary_col_in_agg: false,
            auxiliary_col_in_order_by: false,
            is_unfold_from_wild_card: false,
        }
    }

    /// An auxiliary field with `expr`.
    // glue: Go's &ast.SelectField{Auxiliary: true, Expr: ...}
    fn auxiliary(expr: FieldExpr<'a>) -> SelectFieldW<'a> {
        SelectFieldW {
            wild_card: None,
            expr: Some(expr),
            as_name: ast::CIStr::default(),
            as_name_raw: None,
            text: Cow::Borrowed(""),
            text_raw: None,
            auxiliary: true,
            auxiliary_col_in_agg: false,
            auxiliary_col_in_order_by: false,
            is_unfold_from_wild_card: false,
        }
    }

    /// `field.Expr`.
    // glue: accessor of the builder's select field
    pub fn expr(&self) -> Option<&Expr> {
        self.expr.as_ref().map(FieldExpr::get)
    }

    /// `field.Expr` wrapped as a [`VisitExpr`] preserving `'a` for statement AST nodes.
    // glue: VisitExpr accessor of the builder's select field
    pub fn visit_expr(&self) -> Option<VisitExpr<'_, 'a>> {
        self.expr.as_ref().map(FieldExpr::visit)
    }

    /// Match checks if this field matches the column name expression (`ast.SelectField.Match`).
    // go: pkg/parser/ast/dml.go SelectField.Match L1
    pub fn match_column(&self, col: &ast::ColumnName, ignore_as_name: bool) -> bool {
        // if col specify a table name, resolve from table source directly.
        if col.table.l().is_empty() {
            if self.as_name.l().is_empty() || ignore_as_name {
                match self.expr() {
                    Some(Expr::Column(cur_col)) => return cur_col.name.l() == col.name.l(),
                    Some(Expr::FuncCall(_)) => {
                        // Fix issue 7331
                        // If there are some function calls in SelectField, we check if
                        // ColumnNameExpr in GroupByClause matches one of these function calls.
                        // Example: select concat(k1,k2) from t group by `concat(k1,k2)`,
                        // `concat(k1,k2)` matches with function call concat(k1, k2).
                        return self.text.to_lowercase() == col.name.l();
                    }
                    // a expression without as name can't be matched.
                    _ => return false,
                }
            }
            return self.as_name.l() == col.name.l();
        }
        false
    }
}

/// `ast.ColumnName.Match`: means that if a match b, e.g. t.a can match test.t.a but
/// test.t.a can't match t.a. Because column a want column from database test exactly.
// go: pkg/parser/ast/expressions.go ColumnName.Match L1
pub fn column_name_match(a: &ast::ColumnName, b: &ast::ColumnName) -> bool {
    if (a.schema.l().is_empty() || a.schema.l() == b.schema.l())
        && (a.table.l().is_empty() || a.table.l() == b.table.l())
    {
        return a.name.l() == b.name.l();
    }
    false
}

/// `parser.SpecFieldPattern.ReplaceAllStringFunc(text, parser.TrimComment)`: removes the
/// MySQL special comment markers (`/*!`, `/*!50100`, `/*!M50100`, `*/`) from a field's text.
// glue: parser.SpecFieldPattern with parser.TrimComment (yy_parser.go, D02.2)
fn trim_spec_field_comments(text: &str) -> String {
    let b = text.as_bytes();
    let mut out = String::with_capacity(text.len());
    let mut i = 0;
    while i < b.len() {
        if b[i..].starts_with(b"*/") {
            i += 2;
            continue;
        }
        if b[i..].starts_with(b"/*!") {
            // (\/\*!(M?[0-9]{5,6})?: the optional version, greedy.
            let mut j = i + 3;
            if j < b.len() && b[j] == b'M' {
                j += 1;
            }
            let digits = b[j..]
                .iter()
                .take(6)
                .take_while(|c| c.is_ascii_digit())
                .count();
            i = if digits >= 5 { j + digits } else { i + 3 };
            continue;
        }
        let ch = text[i..].chars().next().expect("char");
        out.push(ch);
        i += ch.len_utf8();
    }
    out
}

/// Byte-preserving counterpart of [`trim_spec_field_comments`] for non-UTF-8 `latin1`/`binary`
/// expression headers (e.g. `SELECT HEX('\xe9\xff')`).
// glue: parser.SpecFieldPattern with parser.TrimComment over raw bytes (yy_parser.go, D02.2)
fn trim_spec_field_comments_bytes(b: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        if b[i..].starts_with(b"*/") {
            i += 2;
            continue;
        }
        if b[i..].starts_with(b"/*!") {
            let mut j = i + 3;
            if j < b.len() && b[j] == b'M' {
                j += 1;
            }
            let digits = b[j..]
                .iter()
                .take(6)
                .take_while(|c| c.is_ascii_digit())
                .count();
            i = if digits >= 5 { j + digits } else { i + 3 };
            continue;
        }
        out.push(b[i]);
        i += 1;
    }
    out
}

/// The schema of plan `p`.
// glue: p.Schema() over the arena (N1)
fn schema_of(arena: &PlanArena, p: PlanId) -> &Schema {
    arena.get(p).schema(arena)
}

/// The output names of plan `p`.
// glue: p.OutputNames() over the arena (N1)
fn names_of(arena: &PlanArena, p: PlanId) -> &NameSlice {
    arena.get(p).output_names(arena)
}

/// buildExpandFieldName names a column of the ROLLUP Expand: `ex_<name>` for a grouping set
/// column, `ex_<expr>` for a projected expression, and the column's string for `gid` / `gpos`.
// go: buildExpandFieldName L1
fn build_expand_field_name(
    ctx: &dyn tidb_expression::EvalContext,
    expr: &ExprRef,
    name: Option<&Arc<FieldName>>,
    gen_name: &str,
) -> FieldName {
    let is_col = expr.as_column().is_some();
    let (mut orig_tbl_name, mut orig_col_name, mut db_name, mut tbl_name) = (
        CIStr::default(),
        CIStr::default(),
        CIStr::default(),
        CIStr::default(),
    );
    let col_name = if !gen_name.is_empty() {
        // for case like: gid_, gpos_
        CIStr::new(&String::from_utf8_lossy(
            &expr.string_with_ctx(ctx, tidb_base::errors::RedactLogDisable),
        ))
    } else if is_col {
        // col ref to original col, while its nullability may be changed.
        let name = name.expect("the field name of a grouping set column");
        orig_tbl_name = name.orig_tbl_name.clone();
        orig_col_name = name.orig_col_name.clone();
        db_name = name.db_name.clone();
        tbl_name = CIStr::new(&format!("ex_{}", name.tbl_name.o));
        CIStr::new(&format!("ex_{}", name.col_name.o))
    } else {
        // Other: complicated expression.
        CIStr::new(&format!(
            "ex_{}",
            String::from_utf8_lossy(
                &expr.string_with_ctx(ctx, tidb_base::errors::RedactLogDisable)
            )
        ))
    };
    FieldName {
        tbl_name,
        orig_tbl_name,
        col_name,
        orig_col_name,
        db_name,
        ..FieldName::default()
    }
}

/// resolveGroupingTraverseAction substitutes the grouping set columns of the current block's
/// Expand into an expression.
struct ResolveGroupingTraverseAction<'a> {
    current_block_expand: &'a LogicalExpand,
}

impl TraverseAction for ResolveGroupingTraverseAction<'_> {
    // go: resolveGroupingTraverseAction.Transform L1 [M-EXPR]
    fn transform(&mut self, expr: &ExprRef) -> ExprRef {
        match &**expr {
            // when meeting a column, judge whether it's a relate grouping set col.
            // eg: select a, b from t group by a, c with rollup, here a is, while b is not.
            // in underlying Expand schema (a,b,c,a',c'), a select list should be resolved to a'.
            PExpr::Column(_) => {
                self.current_block_expand
                    .try_substitute_expr_with_grouping_set_col(expr)
                    .0
            }
            // select 1 in (select t2.a from t group by t2.a, b with rollup) from t2;
            // in this case: group by item has correlated column t2.a, and it's select list contains t2.a as well.
            PExpr::CorrelatedColumn(_) => {
                self.current_block_expand
                    .try_substitute_expr_with_grouping_set_col(expr)
                    .0
            }
            // constant just keep it real: select 1 from t group by a, b with rollup.
            PExpr::Constant(_) | PExpr::ScalarSubQuery(_) => Arc::clone(expr),
            // scalar function just try to resolve itself first, then if not changed, trying resolve its children.
            PExpr::ScalarFunction(_) => {
                let (res, substituted) = self
                    .current_block_expand
                    .try_substitute_expr_with_grouping_set_col(expr);
                if substituted {
                    return res;
                }
                // if not changed, try to resolve it children.
                // select a+1, grouping(b) from t group by a+1 (projected as c), b with rollup: in this case, a+1 is resolved as c as a whole.
                // select a+1, grouping(b) from t group by a(projected as a'), b with rollup  : in this case, a+1 is resolved as a'+ 1.
                // Go changes the arguments in place (keeping the cached hash codes).
                let mut res = res;
                if let PExpr::ScalarFunction(x) = Arc::make_mut(&mut res) {
                    for i in 0..x.function.args.len() {
                        let arg = Arc::clone(&x.function.args[i]);
                        x.function.args[i] = self.transform(&arg);
                    }
                }
                res
            }
        }
    }
}

/// Go's traverse below hashes every column of `expr` (`CanonicalHashCode` in
/// `TrySubstituteExprWithGroupingSetCol`) and caches the hash code in the `*Column`, which is
/// the very object of `p`'s schema the rewriter returned. A later `Schema.Clone()` that
/// re-allocates unique ids (the projection trimming the hidden columns at the end of
/// `buildSelect`) copies that cached hash, so the projection eliminator maps the new column
/// back to the old one. Rust expressions hold column copies, so the hash is cached on the
/// schema's column here too.
// glue: M-EXPR (Go *Column shared between an expression and a schema caches one hash code)
fn cache_hash_codes_of_shared_columns(ctx: &PlanCtx<'_>, p: PlanId, expr: &ExprRef) {
    cache_hash_codes_of_schema_columns(&ctx.arena, p, expr);
}

/// Caches the hash code of the columns of `p`'s schema that `expr` refers to: Go hashed the
/// shared `*Column` (see `cache_hash_codes_of_shared_columns`).
// glue: M-EXPR (Go *Column shared between an expression and a schema caches one hash code)
pub(crate) fn cache_hash_codes_of_schema_columns(arena: &PlanArena, p: PlanId, expr: &ExprRef) {
    let schema = schema_of(arena, p);
    for col in extract_columns(expr) {
        if let Some(sc) = schema.columns.iter().find(|sc| sc.same_ptr_identity(&col)) {
            let _ = sc.hash_code();
        }
    }
}

/// A model `CIStr` of an AST one.
// glue: the AST's CIStr (original string only) as the model's
fn ci(s: &ast::CIStr) -> CIStr {
    CIStr::new(&s.o)
}

/// `&ast.ColumnName{Schema: name.DBName, Table: name.TblName, Name: name.ColName}`.
// glue: an AST column name of a field name
fn column_name_of(name: &FieldName) -> ast::ColumnName {
    ast::ColumnName {
        schema: ast::CIStr::new(name.db_name.o.clone()),
        table: ast::CIStr::new(name.tbl_name.o.clone()),
        name: ast::CIStr::new(name.col_name.o.clone()),
    }
}

/// The expression children of `e` in the order of its Go `Accept`. A subquery
/// (`SubqueryExpr`) is a leaf; the window specification of a window function and the
/// ORDER BY of an aggregate are not expression children (the visitors that need them walk
/// them).
///
/// `VALUES(col)` is a leaf too: Go's `ValuesExpr.Accept` visits its `ColumnNameExpr`, but the
/// Rust AST keeps a bare column name there, not an expression node. The only effect is on
/// the HAVING / ORDER BY resolver and the ONLY_FULL_GROUP_BY walk, which would resolve that
/// column first: a statement with `VALUES(col)` stops at the rewriter's boundary
/// (`blocked-by:D09.15`, INSERT ... ON DUPLICATE KEY UPDATE only) instead of, for an unknown
/// column, Go's error, and the router's fallback then gives Go's answer.
// glue: the child order of each ast node's Accept (the Rust AST has no visitor, D02.2)
fn expr_children(e: &Expr) -> Vec<&Expr> {
    match e {
        Expr::Binary(b) => vec![&b.l, &b.r],
        Expr::Unary(u) => vec![&u.v],
        Expr::FuncCall(f) => f.args.iter().collect(),
        Expr::FuncCast(c) => vec![&c.expr],
        Expr::Aggregate(a) => a.args.iter().collect(),
        Expr::Window(w) => w.args.iter().collect(),
        Expr::Paren(p) => vec![&**p],
        Expr::PatternIn(p) => {
            let mut v = vec![&p.expr];
            v.extend(p.list.iter());
            v.extend(p.sel.iter());
            v
        }
        Expr::PatternLike(p) => vec![&p.expr, &p.pattern],
        Expr::PatternRegexp(p) => vec![&p.expr, &p.pattern],
        Expr::Between(b) => vec![&b.expr, &b.left, &b.right],
        Expr::IsNull(x) => vec![&x.expr],
        Expr::IsTruth(x) => vec![&x.expr],
        Expr::Case(c) => {
            let mut v: Vec<&Expr> = c.value.iter().collect();
            for w in &c.when_clauses {
                v.push(&w.expr);
                v.push(&w.result);
            }
            v.extend(c.else_clause.iter());
            v
        }
        Expr::Exists(x) => vec![&x.sel],
        Expr::CompareSubquery(x) => vec![&x.l, &x.r],
        Expr::Variable(v) => v.value.iter().collect(),
        Expr::Row(r) => r.values.iter().collect(),
        Expr::SetCollation(s) => vec![&s.expr],
        Expr::MatchAgainst(m) => vec![&m.against],
        Expr::Position(v) => v.p.iter().collect(),
        Expr::Column(_)
        | Expr::Value(_)
        | Expr::ParamMarker(_)
        | Expr::Subquery(_)
        | Expr::Values(_)
        | Expr::Default(_)
        | Expr::TableName(_)
        | Expr::TimeUnit(_)
        | Expr::GetFormatSelector(_)
        | Expr::TrimDirection(_)
        | Expr::Unported(_) => Vec::new(),
    }
}

/// The output names of `p` (and of the plans below it that share them) with `TblName` set to
/// `as_name`, except the hidden ones.
///
/// Go writes `name.TblName = x.AsName` through the shared `*types.FieldName`s, so every plan
/// of the derived table that holds the same names sees the new table name (`resolveFromPlan`
/// walks down through Selection / Sort / Limit and reads them). The names are shared `Arc`s
/// here; this replaces each renamed name by its new value in every plan of the subtree that
/// holds the same `Arc` (D09.1 spec §3 item 4, M-FT).
///
/// `shared_roots` are other plans that may hold the same names without being below `p`: the
/// seed part of a recursive CTE being built, whose names Go's `tryBuildCTE` hands to the
/// `LogicalCTETable` of the recursive self-reference without copying them
/// (`logical_plan_builder.go:4905-4907`). Go's write therefore reaches the seed too, and every
/// later reference of the CTE copies the renamed names (#1025).
// glue: Go's in-place write through shared *types.FieldName pointers
fn set_tbl_name_shared(arena: &mut PlanArena, p: PlanId, shared_roots: &[PlanId], as_name: &CIStr) {
    let renamed: Vec<(Arc<FieldName>, Arc<FieldName>)> = names_of(arena, p)
        .iter()
        .filter(|name| !name.hidden)
        .map(|name| {
            let mut n = FieldName::clone(name);
            n.tbl_name = as_name.clone();
            (Arc::clone(name), Arc::new(n))
        })
        .collect();
    let mut stack = vec![p];
    stack.extend_from_slice(shared_roots);
    while let Some(id) = stack.pop() {
        let node = arena.get(id);
        stack.extend(node.children().iter().copied());
        if node.schema_producer().is_none() {
            continue;
        }
        let names = node.output_names(arena);
        if !names
            .iter()
            .any(|n| renamed.iter().any(|(old, _)| Arc::ptr_eq(n, old)))
        {
            continue;
        }
        let new_names: NameSlice = names
            .iter()
            .map(|n| {
                renamed
                    .iter()
                    .find(|(old, _)| Arc::ptr_eq(n, old))
                    .map_or_else(|| Arc::clone(n), |(_, new)| Arc::clone(new))
            })
            .collect();
        arena.set_output_names(id, new_names);
    }
}

/// `setIsInApplyForCTE` indicates a CTE is on the inner side of an Apply and correlated,
/// so its storage must be reset for each outer row.
// go: setIsInApplyForCTE L1
fn set_is_in_apply_for_cte(arena: &PlanArena, p: PlanId, ap_schema: &Schema) {
    if let Some(cte_node) = arena.downcast_ref::<LogicalCTE>(p) {
        let has_cor = !extract_cor_columns_by_schema4_logical_plan(arena, p, ap_schema).is_empty();
        let (seed_lp, recur_lp) = {
            let mut cte = cte_node.cte.lock();
            if has_cor {
                cte.is_in_apply = true;
            }
            (cte.seed_part_logical_plan, cte.recursive_part_logical_plan)
        };
        set_is_in_apply_for_cte(arena, seed_lp, ap_schema);
        if let Some(recur) = recur_lp {
            set_is_in_apply_for_cte(arena, recur, ap_schema);
        }
        return;
    }
    for &child in arena.get(p).children() {
        set_is_in_apply_for_cte(arena, child, ap_schema);
    }
}

/// The recursive part/CTE's schema is nullable, and the UID should be unique.
// go: getResultCTESchema L1
fn get_result_cte_schema(
    seed_schema: &Schema,
    svar: &tidb_sessionctx::variable::session::SessionVars,
) -> Schema {
    let mut res = seed_schema.clone_schema();
    for col in &mut res.columns {
        let c = Arc::make_mut(col);
        c.unique_id = svar.alloc_plan_column_id();
        Arc::make_mut(&mut c.ret_type).del_flag(NotNullFlag);
        // Since we reallocated unique id here, the old cached hash code is no longer valid.
        c.clean_hash_code();
    }
    res
}

// ---------------------------------------------------------------- building

impl<'ast> PlanBuilder<'ast> {
    // go: PlanBuilder.buildTableRefs L1 [M-CTX]
    pub fn build_table_refs(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        from: Option<&'ast ast::TableRefsClause>,
    ) -> Result<PlanId, Error> {
        let Some(from) = from else {
            return Ok(self.build_table_dual(ctx));
        };
        let res = self.build_result_set_node(ctx, ResultSetRef::Join(&from.table_refs), false);
        // After build the resultSetNode, need to reset it so that it can be referenced by outer level.
        for cte in &mut self.outer_ctes {
            cte.recursive_ref = false;
        }
        res
    }

    /// buildResultSetNode.
    ///
    /// L2: the `*ast.TableSource` arm is [`Self::build_table_source`]; the LATERAL scope
    /// that Go restores in `defer` is restored here after it returns (also on error), in Go's
    /// order (after the CTE check reset that `build_table_source` does).
    // go: PlanBuilder.buildResultSetNode L2 (the TableSource arm is build_table_source; the LATERAL scope's defers run after it returns)
    pub fn build_result_set_node(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        node: ResultSetRef<'ast>,
        is_cte: bool,
    ) -> Result<PlanId, Error> {
        // If it is building the CTE queries, we will mark them.
        self.is_cte = is_cte;
        match node {
            ResultSetRef::Join(x) => self.build_join(ctx, x),
            ResultSetRef::Node(ast::ResultSetNode::Join(x)) => self.build_join(ctx, x),
            ResultSetRef::Node(ast::ResultSetNode::TableSource(x)) => {
                // Scope lateral outer schemas based on whether this table source is LATERAL.
                if self.lateral_outer_count == 0 {
                    return self.build_table_source(ctx, x);
                }
                if !x.lateral {
                    // Non-LATERAL derived table: temporarily hide outer schemas pushed
                    // for LATERAL so the subquery cannot resolve outer columns that are
                    // only available to LATERAL siblings.
                    let n = self.lateral_outer_count;
                    let saved_schemas = self.outer_schemas.split_off(self.outer_schemas.len() - n);
                    let saved_names = self.outer_names.split_off(self.outer_names.len() - n);
                    let saved_count = self.lateral_outer_count;
                    self.lateral_outer_count = 0;
                    let res = self.build_table_source(ctx, x);
                    self.outer_schemas.extend(saved_schemas);
                    self.outer_names.extend(saved_names);
                    self.lateral_outer_count = saved_count;
                    res
                } else {
                    // LATERAL derived table: "adopt" the lateral outer schemas into
                    // regular correlated scope so that non-LATERAL subqueries nested
                    // inside this LATERAL table can still resolve outer columns.
                    let saved_count = self.lateral_outer_count;
                    self.lateral_outer_count = 0;
                    // Set flag to allow ORDER BY/LIMIT in this specific LATERAL subquery
                    // within recursive CTEs. Scoped to this TableSource only.
                    let save_building_lateral = self.building_lateral_subquery;
                    self.building_lateral_subquery = true;
                    let res = self.build_table_source(ctx, x);
                    self.lateral_outer_count = saved_count;
                    self.building_lateral_subquery = save_building_lateral;
                    res
                }
            }
            ResultSetRef::Node(ast::ResultSetNode::Select(x)) => self.build_select(ctx, x),
            ResultSetRef::Node(ast::ResultSetNode::SetOpr(x)) => self.build_set_opr(ctx, x),
            ResultSetRef::Node(ast::ResultSetNode::Unported(_)) => {
                Err(Error::plain("internal: unported ResultSetNode in SELECT"))
            }
            ResultSetRef::Node(ast::ResultSetNode::TableName(_)) => Err(ErrUnsupportedType
                .gen_with_stack(
                    "Unsupported ast.ResultSetNode(%T) for buildResultSetNode()",
                    go_args!["*ast.TableName"],
                )),
        }
    }

    /// The `*ast.TableSource` arm of buildResultSetNode (Go's lines 476-582 of
    /// `logical_plan_builder.go`), called by [`Self::build_result_set_node`] inside the
    /// LATERAL scope.
    // glue: the *ast.TableSource arm of PlanBuilder.buildResultSetNode (split out so the LATERAL scope's defers run after it)
    fn build_table_source(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        x: &'ast ast::TableSource,
    ) -> Result<PlanId, Error> {
        let mut is_table_name = false;
        let p = match &x.source {
            ast::ResultSetNode::Select(v) => {
                let ci = self.prepare_cte_check_for_sub_query();
                self.opt_flag |= FlagConstantPropagation;
                let r = self.build_select(ctx, v);
                self.reset_cte_check_for_sub_query(&ci);
                r?
            }
            ast::ResultSetNode::SetOpr(v) => {
                let ci = self.prepare_cte_check_for_sub_query();
                self.opt_flag |= FlagConstantPropagation;
                let r = self.build_set_opr(ctx, v);
                self.reset_cte_check_for_sub_query(&ci);
                r?
            }
            ast::ResultSetNode::TableName(v) => {
                is_table_name = true;
                self.build_data_source(ctx, v, &x.as_name)?
            }
            other => {
                return Err(
                    ErrUnsupportedType.gen_with_stack_by_args(go_args![format!("{other:?}")])
                );
            }
        };
        if !x.as_name.l().is_empty() {
            if x.lateral {
                // LATERAL derived tables: clone output names to avoid mutating shared
                // structs across correlated re-executions, and clear DBName so that
                // error messages show "alias.col" not "db.alias.col".
                let as_name = ci(&x.as_name);
                let cloned_names: NameSlice = names_of(&ctx.arena, p)
                    .iter()
                    .map(|name| {
                        if name.hidden {
                            return Arc::clone(name);
                        }
                        let db_name = if is_table_name {
                            name.db_name.clone()
                        } else {
                            CIStr::default()
                        };
                        Arc::new(FieldName {
                            db_name,
                            orig_tbl_name: name.orig_tbl_name.clone(),
                            orig_col_name: name.orig_col_name.clone(),
                            tbl_name: as_name.clone(),
                            col_name: name.col_name.clone(),
                            raw_col_name: name.raw_col_name.clone(),
                            not_explicit_usable: name.not_explicit_usable,
                            redundant: name.redundant,
                            hidden: name.hidden,
                        })
                    })
                    .collect();
                ctx.arena.set_output_names(p, cloned_names);
            } else {
                // Non-LATERAL: preserve original behavior — update TblName in place
                // (`logical_plan_builder.go:526-533`). The names of a recursive CTE's
                // self-reference are the seed part's own (`tryBuildCTE`, `:4905-4907`),
                // so the write reaches the seed of every CTE being built as well.
                let seeds: Vec<PlanId> = self
                    .outer_ctes
                    .iter()
                    .filter(|cte| cte.is_building)
                    .filter_map(|cte| cte.seed_lp)
                    .collect();
                set_tbl_name_shared(&mut ctx.arena, p, &seeds, &ci(&x.as_name));
            }
        }
        // Apply column alias list from AS dt(c1, c2, ...) syntax.
        // Only valid for derived tables (not table names); parser enforces this.
        if !is_table_name && !x.column_names.is_empty() {
            // Count visible output columns to validate against the alias list.
            let names = names_of(&ctx.arena, p);
            let visible_count = names.iter().filter(|name| !name.hidden).count();
            if visible_count != x.column_names.len() {
                return Err((*ErrViewWrongList).clone());
            }
            // Go writes the (LATERAL-cloned) FieldName structs in place; the names are
            // replaced here (the column alias list exists only on LATERAL tables, whose
            // names were just cloned).
            let mut aliases = x.column_names.iter();
            let aliased: NameSlice = names
                .iter()
                .map(|name| {
                    if name.hidden {
                        return Arc::clone(name);
                    }
                    let alias = ci(aliases.next().expect("one alias per visible column"));
                    let mut n = FieldName::clone(name);
                    n.col_name = alias.clone();
                    n.orig_col_name = alias;
                    n.raw_col_name = None;
                    Arc::new(n)
                })
                .collect();
            ctx.arena.set_output_names(p, aliased);
        }
        // `TableName` is not a select block, so we do not need to handle it.
        let current_db = CIStr::new(&ctx.vars.current_db);
        if !is_table_name
            && let Some(block_as_names) = ctx.vars.planner_select_block_as_name.as_mut()
            && !block_as_names.is_empty()
        {
            let qb_off = ctx.arena.get(p).query_block_offset();
            if qb_off >= 0 && (qb_off as usize) < block_as_names.len() {
                let out_names = names_of(&ctx.arena, p);
                if let Some(first) = out_names.first() {
                    let db_name = if x.lateral {
                        // LATERAL derived tables clear DBName on output names, so use CurrentDB
                        // for hint generation (e.g. leading()) which needs the qualified form.
                        current_db
                    } else {
                        first.db_name.clone()
                    };
                    block_as_names[qb_off as usize] = crate::hint::HintTable {
                        db_name,
                        table_name: first.tbl_name.clone(),
                        ..Default::default()
                    };
                }
            }
        }
        // Duplicate column name in one table is not allowed.
        // "select * from (select 1, 1) as a;" is duplicate
        let mut dup_names: Vec<&str> = Vec::with_capacity(schema_of(&ctx.arena, p).columns.len());
        for name in names_of(&ctx.arena, p) {
            let col_name = name.col_name.o.as_str();
            if dup_names.contains(&col_name) {
                return Err(ErrDupFieldName.gen_with_stack_by_args(go_args![col_name.to_owned()]));
            }
            dup_names.push(col_name);
        }
        Ok(p)
    }

    /// buildJoin.
    ///
    /// L2 (each unreachable or not-yet-ported branch is named, none is skipped silently):
    /// - LATERAL: Go's defer that pops the outer schema pushed for the right side runs after
    ///   the Apply decision and `buildLateralJoin` (both inside the deferred scope); here the
    ///   pop follows them, also on error.
    /// - The recursive CTE on the right side of a LEFT JOIN (`:818-820`): Rust has no
    ///   `LogicalCTETable` yet (CTEs, D09.5), so the right plan is never one.
    /// - The `LogicalApply` arms of the full-schema merge: there is no `LogicalApply` yet
    ///   (the apply builder, D09.3 part C; correlated subqueries, D09.6).
    /// - `newPlan != joinPlan` after the ON rewrite (1105 "ON condition doesn't support
    ///   subqueries yet"): checked directly when the rewriter returns a modified plan.
    /// - The join is put into the arena before the ON rewrite, because the rewriter resolves
    ///   names against it (its full schema included); the plan ids are allocated in Go's
    ///   order (left, right, join, then the selection of an inner join's ON).
    // go: PlanBuilder.buildJoin L2 (see above: the LATERAL scope's defer, the CTE and apply branches)
    pub fn build_join(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        join_node: &'ast ast::Join,
    ) -> Result<PlanId, Error> {
        // We will construct a "Join" node for some statements like "INSERT",
        // "DELETE", "UPDATE", "REPLACE". For this scenario "joinNode.Right" is nil
        // and we only build the left "ResultSetNode".
        // (Go's `Left` is never nil; the Rust AST's is an `Option`, checked once here for both
        // cases.)
        let Some(left) = &join_node.left else {
            return Err(Error::plain("internal: Join node missing left side"));
        };
        let Some(right) = &join_node.right else {
            return self.build_result_set_node(ctx, ResultSetRef::Node(left), false);
        };

        // Detect whether the right subtree contains any LATERAL table source.
        // This is used only to decide whether to push outerSchemas before building
        // the right side, so that nested LATERAL sources can resolve outer columns.
        let is_lateral = contains_lateral_table_source(right);

        self.opt_flag |= FlagPredicatePushDown;
        // Don't enable join reorder for LATERAL (similar to StraightJoin)
        // LATERAL has order dependencies: right side can reference left side
        if !is_lateral {
            self.opt_flag |= FlagJoinReOrder;
        }
        self.opt_flag |= FlagPredicateSimplification;

        let left_plan = self.build_result_set_node(ctx, ResultSetRef::Node(left), false)?;

        // For LATERAL: Push left side schema onto outerSchemas stack
        // This makes left-side columns visible when building right-side subquery
        let right_plan = if is_lateral {
            // For USING/NATURAL joins, use FullSchema/FullNames which include redundant columns
            // that were merged (e.g., both t1.a and t2.a from JOIN ... USING(a))
            // Walk through wrapper operators (e.g., LogicalSelection from ON clauses) to find
            // the underlying LogicalJoin/LogicalApply that may carry FullSchema.
            let (outer_schema, outer_names) = match find_join_full_schema(&ctx.arena, left_plan) {
                Some((full_schema, full_names)) => (full_schema.clone(), full_names.clone()),
                None => (
                    schema_of(&ctx.arena, left_plan).clone(),
                    names_of(&ctx.arena, left_plan).clone(),
                ),
            };
            self.outer_schemas.push(outer_schema);
            self.outer_names.push(outer_names);
            self.lateral_outer_count += 1;
            // Go's single defer: the cleanup runs in all paths (success and error).
            // Note: buildingLateralSubquery is NOT set here — it is set per-TableSource in
            // buildResultSetNode when x.Lateral is true, so non-LATERAL siblings don't
            // bypass recursive-CTE ORDER BY/LIMIT checks.
            let res = self.build_result_set_node(ctx, ResultSetRef::Node(right), false);
            let res = res.and_then(|right_plan| {
                // Decide whether this join should produce a LogicalApply.
                // containsLateralTableSource (isLateral) was used above only to decide
                // whether to push outerSchemas. The LogicalApply decision requires a
                // tighter check so that a LATERAL nested *inside* the right subtree —
                // one that correlates only with something inside that subtree, not with
                // the current left side — does not cause the outer join to be mis-classified
                // as a lateral apply.
                //
                // We call buildLateralJoin only when:
                //   (a) the immediate right operand is itself a LATERAL TableSource, OR
                //   (b) rightPlan carries correlated columns that reference the left schema.
                //
                // Condition (b) is the safety net: if a nested LATERAL inside the right
                // subtree does reference the current left schema (unusual but possible),
                // we still produce the correct LogicalApply.
                let outer_schema = match find_join_full_schema(&ctx.arena, left_plan) {
                    Some((full_schema, _)) => full_schema,
                    None => schema_of(&ctx.arena, left_plan),
                };
                let immediate_is_lateral = is_immediate_lateral_table_source(right);
                let cor_cols = crate::util::coreusage::extract_cor_columns_by_schema4_logical_plan(
                    &ctx.arena,
                    right_plan,
                    outer_schema,
                );
                if immediate_is_lateral || !cor_cols.is_empty() {
                    return self
                        .build_lateral_join(ctx, left_plan, right_plan, join_node)
                        .map(Err);
                }
                // No direct lateral correlation with the left side; fall through to a
                // normal LogicalJoin.  The nested LATERAL was already handled by its
                // own buildJoin call and is now encapsulated inside rightPlan.
                Ok(Ok(right_plan))
            });
            self.outer_schemas.pop();
            self.outer_names.pop();
            self.lateral_outer_count -= 1;
            match res? {
                Ok(right_plan) => right_plan,
                Err(apply) => return Ok(apply),
            }
        } else {
            self.build_result_set_node(ctx, ResultSetRef::Node(right), false)?
        };

        // The recursive part in CTE must not be on the right side of a LEFT JOIN.
        if join_node.tp == ast::JoinType::LeftJoin
            && let Some(lc) = ctx.arena.downcast_ref::<LogicalCTETable>(right_plan)
        {
            return Err(
                ErrCTERecursiveForbiddenJoinOrder.gen_with_stack_by_args(go_args![lc.name.clone()])
            );
        }

        let handle_map1 = self.handle_helper.pop_map();
        let handle_map2 = self.handle_helper.pop_map();
        self.handle_helper
            .merge_and_push(handle_map1.as_ref(), handle_map2.as_ref());

        let mut join_plan = LogicalJoin::init(ctx, self.get_select_offset());
        join_plan.straight_join = join_node.straight_join || self.in_straight_join;
        join_plan.set_children(vec![left_plan, right_plan]);
        let left_len = schema_of(&ctx.arena, left_plan).len();
        let right_len = schema_of(&ctx.arena, right_plan).len();
        let mut join_schema = merge_schema(
            Some(schema_of(&ctx.arena, left_plan)),
            Some(schema_of(&ctx.arena, right_plan)),
        )
        .expect("both schemas are set");
        let mut output_names: NameSlice = NameSlice::with_capacity(left_len + right_len);
        output_names.extend(names_of(&ctx.arena, left_plan).iter().cloned());
        output_names.extend(names_of(&ctx.arena, right_plan).iter().cloned());

        // Set join type.
        match join_node.tp {
            ast::JoinType::LeftJoin => {
                // left outer join need to be checked elimination
                self.opt_flag |= FlagEliminateOuterJoin;
                join_plan.join_type = JoinType::LeftOuterJoin;
                let len = join_schema.len();
                reset_not_null_flag(&mut join_schema, left_len, len);
            }
            ast::JoinType::RightJoin => {
                // right outer join need to be checked elimination
                self.opt_flag |= FlagEliminateOuterJoin;
                join_plan.join_type = JoinType::RightOuterJoin;
                reset_not_null_flag(&mut join_schema, 0, left_len);
            }
            ast::JoinType::CrossJoin => {
                join_plan.join_type = JoinType::InnerJoin;
            }
        }
        join_plan.sp.set_schema(Some(join_schema));
        join_plan.sp.set_output_names(output_names);

        // Merge sub-plan's FullSchema into this join plan.
        // Please read the comment of LogicalJoin.FullSchema for the details.
        let full_of = |p: PlanId| -> (&Schema, &NameSlice) {
            if let Some(x) = ctx.arena.downcast_ref::<LogicalJoin>(p)
                && let Some(full_schema) = &x.full_schema
            {
                return (full_schema, &x.full_names);
            }
            if let Some(x) = ctx.arena.downcast_ref::<LogicalApply>(p)
                && let Some(full_schema) = &x.join.full_schema
            {
                return (full_schema, &x.join.full_names);
            }
            (schema_of(&ctx.arena, p), names_of(&ctx.arena, p))
        };
        let (mut l_full_schema, mut l_full_names) = full_of(left_plan);
        let (mut r_full_schema, mut r_full_names) = full_of(right_plan);
        if join_node.tp == ast::JoinType::RightJoin {
            // Make sure lFullSchema means outer full schema and rFullSchema means inner full schema.
            std::mem::swap(&mut l_full_schema, &mut r_full_schema);
            std::mem::swap(&mut l_full_names, &mut r_full_names);
        }
        let mut full_schema =
            merge_schema(Some(l_full_schema), Some(r_full_schema)).expect("both schemas are set");

        // Clear NotNull flag for the inner side schema if it's an outer join.
        if join_node.tp == ast::JoinType::LeftJoin || join_node.tp == ast::JoinType::RightJoin {
            let len = full_schema.len();
            reset_not_null_flag(&mut full_schema, l_full_schema.len(), len);
        }

        // Merge sub-plan's FullNames into this join plan, similar to the FullSchema logic above.
        let mut full_names: NameSlice =
            NameSlice::with_capacity(l_full_names.len() + r_full_names.len());
        for l_name in l_full_names {
            full_names.push(Arc::new(FieldName::clone(l_name)));
        }
        for r_name in r_full_names {
            full_names.push(Arc::new(FieldName::clone(r_name)));
        }
        join_plan.full_schema = Some(full_schema);
        join_plan.full_names = full_names;

        // Set preferred join algorithm if some join hints is specified by user.
        join_plan.set_preferred_join_type_and_order(ctx, self.table_hints());

        // "NATURAL JOIN" doesn't have "ON" or "USING" conditions.
        //
        // The "NATURAL [LEFT] JOIN" of two tables is defined to be semantically
        // equivalent to an "INNER JOIN" or a "LEFT JOIN" with a "USING" clause
        // that names all columns that exist in both tables.
        //
        // See https://dev.mysql.com/doc/refman/5.7/en/join.html for more detail.
        if join_node.natural_join {
            self.build_natural_join(ctx, &mut join_plan, left_plan, right_plan, join_node)?;
        } else if !join_node.using.is_empty() {
            self.build_using_clause(ctx, &mut join_plan, left_plan, right_plan, join_node)?;
        } else if let Some(on) = &join_node.on {
            let join_id = ctx.arena.alloc(Box::new(join_plan));
            self.cur_clause = ClauseCode::OnClause;
            let origin_col_priv = self.check_col_priv;
            self.check_col_priv = CheckSelectColumnPrivOption::ReportColumnErrOption;
            let res = self.rewrite_in_plan(ctx, VisitExpr::Ast(&on.expr), join_id, None, false);
            self.check_col_priv = origin_col_priv;
            let (on_expr, new_plan) = res?;
            if new_plan != join_id {
                return Err(Error::plain("ON condition doesn't support subqueries yet"));
            }
            let on_expr = on_expr.expect("an ON condition rewrites to an expression");
            let on_condition = split_cnf_items(&on_expr);
            // Keep these expressions as a LogicalSelection upon the inner join, in order to apply
            // possible decorrelate optimizations. The ON clause is actually treated as a WHERE clause now.
            let join_type = ctx
                .arena
                .downcast_ref::<LogicalJoin>(join_id)
                .expect("the join just built")
                .join_type;
            if join_type == JoinType::InnerJoin {
                let mut sel = LogicalSelection::init(on_condition, ctx, self.get_select_offset());
                sel.set_children(vec![join_id]);
                return Ok(ctx.arena.alloc(Box::new(sel)));
            }
            with_detached(ctx, join_id, |node, ctx| {
                node.as_any_mut()
                    .downcast_mut::<LogicalJoin>()
                    .expect("the join just built")
                    .attach_on_conds(ctx, &on_condition)
            })?;
            return Ok(join_id);
        } else if join_plan.join_type == JoinType::InnerJoin {
            // If a inner join without "ON" or "USING" clause, it's a cartesian
            // product over the join tables.
            join_plan.cartesian_join = true;
        }

        Ok(ctx.arena.alloc(Box::new(join_plan)))
    }

    /// buildLateralJoin builds a LogicalApply for LATERAL derived tables.
    /// LATERAL makes left-side columns available to the right-side subquery,
    /// which is semantically equivalent to a correlated subquery.
    ///
    /// The Apply is put into the arena before the ON rewrite, because the rewriter resolves
    /// names against it (as in `build_join`); Go's plan ids come in the same order.
    // go: PlanBuilder.buildLateralJoin L1 [M-PLAN, M-CTX]
    fn build_lateral_join(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        left_plan: PlanId,
        right_plan: PlanId,
        join_node: &'ast ast::Join,
    ) -> Result<PlanId, Error> {
        // NATURAL JOIN and USING clauses are not supported with LATERAL derived tables.
        // These clauses match columns by name between two tables, but LATERAL subqueries
        // define their own output column names which typically don't match the left-side table.
        if join_node.natural_join {
            return Err(ErrInvalidLateralJoin
                .gen_with_stack_by_args(go_args!["NATURAL JOIN is not supported with LATERAL"]));
        }
        if !join_node.using.is_empty() {
            return Err(ErrInvalidLateralJoin
                .gen_with_stack_by_args(go_args!["USING clause is not supported with LATERAL"]));
        }

        // Extract correlated columns from right side that reference left side.
        // Use FullSchema when leftPlan contains a USING/NATURAL join, so we capture
        // correlated columns that reference the redundant (merged) join columns.
        // Walk through wrapper operators (e.g., LogicalSelection) to find FullSchema.
        let outer_schema = match find_join_full_schema(&ctx.arena, left_plan) {
            Some((full_schema, _)) => full_schema,
            None => schema_of(&ctx.arena, left_plan),
        };
        let cor_cols = crate::util::coreusage::extract_cor_columns_by_schema4_logical_plan(
            &ctx.arena,
            right_plan,
            outer_schema,
        );

        // Determine join type based on AST.
        // Currently supports INNER JOIN and comma syntax (which the parser represents as CrossJoin).
        // LEFT/RIGHT JOIN will be added in a follow-up PR.
        let join_type = match join_node.tp {
            ast::JoinType::LeftJoin => {
                return Err(ErrInvalidLateralJoin
                    .gen_with_stack_by_args(go_args!["LEFT JOIN is not supported with LATERAL"]));
            }
            ast::JoinType::RightJoin => {
                return Err(ErrInvalidLateralJoin
                    .gen_with_stack_by_args(go_args!["RIGHT JOIN is not supported with LATERAL"]));
            }
            // Comma syntax (ast.CrossJoin) and explicit INNER JOIN
            ast::JoinType::CrossJoin => JoinType::InnerJoin,
        };

        // Build LogicalApply (leveraging existing correlated subquery infrastructure)
        // Note: We enable decorrelation optimization, which will attempt to convert the
        // nested loop (LogicalApply) into a more efficient join when safe. The decorrelator
        // is conservative and will only transform patterns it can prove are semantically equivalent.
        // Complex cases (aggregates with correlation, non-deterministic functions, etc.) will
        // remain as Apply and use nested loop execution.
        self.opt_flag |=
            FlagPredicatePushDown | FlagBuildKeyInfo | FlagDecorrelate | FlagConstantPropagation;

        let mut ap = LogicalApply::init(ctx, self.get_select_offset());
        ap.join.join_type = join_type;
        ap.cor_cols = cor_cols;
        ap.no_decorrelate = false; // Allow decorrelation; optimizer will decide if safe
        ap.is_lateral = true; // Mark as LATERAL join to prevent unsafe elimination in PruneColumns

        ap.set_children(vec![left_plan, right_plan]);
        ap.join.sp.set_schema(Some(
            merge_schema(
                Some(schema_of(&ctx.arena, left_plan)),
                Some(schema_of(&ctx.arena, right_plan)),
            )
            .expect("both schemas are set"),
        ));

        // Note: nullability adjustment is not needed for InnerJoin (the only type supported currently).
        // When LEFT/RIGHT JOIN support is added, ResetNotNullFlag must be called here.

        // Clone output names to avoid sharing FieldName structs that might be mutated later.
        // Do NOT override DBName here: derived-table outputs already carry DBName="" from
        // buildResultSetNode, and real-table columns inside a nested right subtree (e.g.
        // t2 in "t2 CROSS JOIN LATERAL(...)") must keep their original DBName so that
        // schema-qualified references like ORDER BY test.t2.a continue to resolve.
        let left_len = schema_of(&ctx.arena, left_plan).len();
        let right_len = schema_of(&ctx.arena, right_plan).len();
        let mut output_names: NameSlice = vec![EmptyName.clone(); left_len + right_len].into();
        for (i, name) in names_of(&ctx.arena, left_plan).iter().enumerate() {
            output_names[i] = Arc::new(FieldName::clone(name));
        }
        for (i, name) in names_of(&ctx.arena, right_plan).iter().enumerate() {
            output_names[left_len + i] = Arc::new(FieldName::clone(name));
        }
        ap.join.sp.set_output_names(output_names);

        // Set FullSchema and FullNames for USING clause handling (consistent with buildJoin).
        // Even though LATERAL typically doesn't use USING, LogicalApply extends LogicalJoin
        // which has these fields, so we should set them for correctness.
        let (l_full_schema, l_full_names) = match find_join_full_schema(&ctx.arena, left_plan) {
            Some(full) => full,
            None => (
                schema_of(&ctx.arena, left_plan),
                names_of(&ctx.arena, left_plan),
            ),
        };
        // When buildLateralJoin is triggered by condition (b) (correlated columns in a nested
        // right subtree), rightPlan may itself be a LogicalJoin or LogicalApply with its own
        // FullSchema from a USING/NATURAL join on the right side. Propagate it upward the same
        // way buildJoin does for the right child.
        let (r_full_schema, r_full_names) = match find_join_full_schema(&ctx.arena, right_plan) {
            Some(full) => full,
            None => (
                schema_of(&ctx.arena, right_plan),
                names_of(&ctx.arena, right_plan),
            ),
        };

        let full_schema =
            merge_schema(Some(l_full_schema), Some(r_full_schema)).expect("both schemas are set");

        // Mark inner CTEs against FullSchema so correlations via USING/NATURAL
        // merged columns are detected and the CTE storage is reset per outer row.
        set_is_in_apply_for_cte(&ctx.arena, right_plan, &full_schema);

        // Note: FullSchema nullability adjustment is not needed for InnerJoin.
        // When LEFT/RIGHT JOIN support is added, ResetNotNullFlag must be called here.

        let mut full_names: NameSlice =
            NameSlice::with_capacity(l_full_names.len() + r_full_names.len());
        for l_name in l_full_names {
            full_names.push(Arc::new(FieldName::clone(l_name)));
        }
        for r_name in r_full_names {
            full_names.push(Arc::new(FieldName::clone(r_name)));
        }
        ap.join.full_schema = Some(full_schema);
        ap.join.full_names = full_names;

        let ap_id = ctx.arena.alloc(Box::new(ap));

        // Handle ON conditions if present
        if let Some(on) = &join_node.on {
            self.cur_clause = ClauseCode::OnClause;
            // Known difference from Go (ruling R36, spec D09.3 §4.8 item 6 and §7 item 10):
            // Go's buildLateralJoin rewrites ON without switching checkColPriv
            // (logical_plan_builder.go:1068-1070), so the ON columns register no column
            // privilege. tidb-rs checks them like an ordinary JOIN ... ON (buildJoin:923-926):
            // the option is switched for the rewrite and restored on success and on error.
            let origin_col_priv = self.check_col_priv;
            self.check_col_priv = CheckSelectColumnPrivOption::ReportColumnErrOption;
            let res = self.rewrite_in_plan(ctx, VisitExpr::Ast(&on.expr), ap_id, None, false);
            self.check_col_priv = origin_col_priv;
            let (on_expr, new_plan) = res?;
            if new_plan != ap_id {
                return Err(ErrInvalidLateralJoin
                    .gen_with_stack_by_args(go_args!["ON condition contains subqueries"]));
            }
            let on_expr = on_expr.expect("an ON condition rewrites to an expression");
            let on_condition = split_cnf_items(&on_expr);
            with_detached(ctx, ap_id, |node, ctx| {
                node.as_any_mut()
                    .downcast_mut::<LogicalApply>()
                    .expect("the apply just built")
                    .join
                    .attach_on_conds(ctx, &on_condition)
            })?;
        }

        // Note: nullability reset for outer joins not needed for InnerJoin.

        // Merge handle maps (copied from buildJoin)
        let handle_map1 = self.handle_helper.pop_map();
        let handle_map2 = self.handle_helper.pop_map();
        self.handle_helper
            .merge_and_push(handle_map1.as_ref(), handle_map2.as_ref());

        // Set join hints if any
        let table_hints = self.table_hints().cloned();
        with_detached(ctx, ap_id, |node, ctx| {
            node.as_any_mut()
                .downcast_mut::<LogicalApply>()
                .expect("the apply just built")
                .join
                .set_preferred_join_type_and_order(ctx, table_hints.as_ref());
        });

        Ok(ap_id)
    }

    /// TableHints returns the *PlanHints of PlanBuilder for the current SELECT block.
    // go: PlanBuilder.TableHints L1
    pub(crate) fn table_hints(&self) -> Option<&Arc<PlanHints>> {
        self.table_hint_info.last()
    }

    /// buildUsingClause eliminate the redundant columns and ordering columns based
    /// on the "USING" clause.
    ///
    /// According to the standard SQL, columns are ordered in the following way:
    ///  1. coalesced common columns of "leftPlan" and "rightPlan", in the order they
    ///     appears in "leftPlan".
    ///  2. the rest columns in "leftPlan", in the order they appears in "leftPlan".
    ///  3. the rest columns in "rightPlan", in the order they appears in "rightPlan".
    ///
    /// L2: the filter keeps the USING order (M-MAPORDER, see `coalesce_common_columns`); the
    /// `inUpdateStmt || inDeleteStmt` branch is the write path's (UPDATE / DELETE planning,
    /// D09.15), which this read-only builder never runs, so it has neither flag.
    // go: PlanBuilder.buildUsingClause L2 (ordered filter; the UPDATE / DELETE branch is the write path's)
    fn build_using_clause(
        &mut self,
        ctx: &PlanCtx<'_>,
        p: &mut LogicalJoin,
        left_plan: PlanId,
        right_plan: PlanId,
        join: &ast::Join,
    ) -> Result<(), Error> {
        let mut filter: Vec<(String, bool)> = Vec::with_capacity(join.using.len());
        for col in &join.using {
            let l = col.name.l();
            if !filter.iter().any(|(c, _)| *c == l) {
                filter.push((l, true));
            }
        }
        self.coalesce_common_columns(ctx, p, left_plan, right_plan, join.tp, Some(filter))?;
        // We do not need to coalesce columns for update and delete: not built here (see above).
        Ok(())
    }

    /// buildNaturalJoin builds natural join output schema. It finds out all the common columns
    /// then using the same mechanism as buildUsingClause to eliminate redundant columns and build join conditions.
    /// According to standard SQL, producing this display order:
    ///
    ///  All the common columns
    ///  Every column in the first (left) table that is not a common column
    ///  Every column in the second (right) table that is not a common column
    // go: PlanBuilder.buildNaturalJoin L2 (the UPDATE / DELETE branch is the write path's, see buildUsingClause)
    fn build_natural_join(
        &mut self,
        ctx: &PlanCtx<'_>,
        p: &mut LogicalJoin,
        left_plan: PlanId,
        right_plan: PlanId,
        join: &ast::Join,
    ) -> Result<(), Error> {
        self.coalesce_common_columns(ctx, p, left_plan, right_plan, join.tp, None)?;
        // We do not need to coalesce columns for update and delete: not built here.
        Ok(())
    }

    /// coalesceCommonColumns is used by buildUsingClause and buildNaturalJoin. The filter is used by buildUsingClause.
    ///
    /// L2:
    /// - The filter is an ordered list of `(column, not yet found)` in USING order instead of
    ///   a map (M-MAPORDER): with several unknown USING columns Go reports any one of them;
    ///   this reports the first in USING order.
    /// - Go moves the common columns in place with `copy` on the cloned column slices; for a
    ///   RIGHT JOIN `lColumns` is the same array as `rsc.Columns`. Here the moves are
    ///   `rotate_right` on the same two vectors and the swap exchanges references to them,
    ///   so `lc` is always the original left table's column and `rc` the right one's.
    /// - `b.nameMapCTE` is always empty (CTEs, D09.5); `TableIsView` returns a `blocked`
    ///   lookup error instead of treating it as "not a view".
    /// - Go restores `checkColPriv` in a `defer`; here a drop guard (M-DEFER).
    // go: PlanBuilder.coalesceCommonColumns L2 (see above: ordered filter, no CTE names, drop guard)
    fn coalesce_common_columns(
        &mut self,
        ctx: &PlanCtx<'_>,
        p: &mut LogicalJoin,
        left_plan: PlanId,
        right_plan: PlanId,
        join_tp: ast::JoinType,
        filter: Option<Vec<(String, bool)>>,
    ) -> Result<(), Error> {
        let mut lsc = schema_of(&ctx.arena, left_plan).clone_schema();
        let mut rsc = schema_of(&ctx.arena, right_plan).clone_schema();
        if join_tp == ast::JoinType::LeftJoin {
            let len = rsc.len();
            reset_not_null_flag(&mut rsc, 0, len);
        } else if join_tp == ast::JoinType::RightJoin {
            let len = lsc.len();
            reset_not_null_flag(&mut lsc, 0, len);
        }
        let mut lsc_columns = std::mem::take(&mut lsc.columns);
        let mut rsc_columns = std::mem::take(&mut rsc.columns);
        let mut l_names: NameSlice = names_of(&ctx.arena, left_plan).clone();
        let mut r_names: NameSlice = names_of(&ctx.arena, right_plan).clone();
        let right_join = join_tp == ast::JoinType::RightJoin;
        if right_join {
            std::mem::swap(&mut l_names, &mut r_names);
        }

        // Check using clause with ambiguous columns.
        if let Some(filter) = &filter {
            let check_ambiguous = |names: &NameSlice| -> Result<(), Error> {
                let mut column_name_in_filter: HashSet<&str> = HashSet::new();
                for name in names {
                    let l = name.col_name.l.as_str();
                    if !filter.iter().any(|(c, _)| c == l) {
                        continue;
                    }
                    if !column_name_in_filter.insert(l) {
                        return Err(ErrAmbiguous
                            .gen_with_stack_by_args(go_args![l.to_owned(), "from clause"]));
                    }
                }
                Ok(())
            };
            check_ambiguous(&l_names)?;
            check_ambiguous(&r_names)?;
        } else {
            let (l_columns, r_columns) = if right_join {
                (&rsc_columns, &lsc_columns)
            } else {
                (&lsc_columns, &rsc_columns)
            };
            // Even with no using filter, we still should check the checkAmbiguous name before we try to find the common column from both side.
            // (t3 cross join t4) natural join t1
            //  t1 natural join (t3 cross join t4)
            // t3 and t4 may generate the same name column from cross join.
            // for every common column of natural join, the name from right or left should be exactly one.
            let mut common_names: Vec<&str> = Vec::with_capacity(l_names.len());
            let mut l_name_map: HashMap<&str, usize> = HashMap::with_capacity(l_names.len());
            let mut r_name_map: HashMap<&str, usize> = HashMap::with_capacity(r_names.len());
            for (i, name) in l_names.iter().enumerate() {
                // Natural join should ignore _tidb_rowid
                if name.col_name.l == "_tidb_rowid" {
                    continue;
                }
                if l_columns[i].is_hidden {
                    continue;
                }
                // record left map
                *l_name_map.entry(name.col_name.l.as_str()).or_insert(0) += 1;
            }
            for (i, name) in r_names.iter().enumerate() {
                // Natural join should ignore _tidb_rowid
                if name.col_name.l == "_tidb_rowid" {
                    continue;
                }
                if r_columns[i].is_hidden {
                    continue;
                }
                // record right map
                *r_name_map.entry(name.col_name.l.as_str()).or_insert(0) += 1;
                // check left map
                if let Some(&cnt) = l_name_map.get(name.col_name.l.as_str()) {
                    if cnt > 1 {
                        return Err(ErrAmbiguous.gen_with_stack_by_args(go_args![
                            name.col_name.l.clone(),
                            "from clause"
                        ]));
                    }
                    common_names.push(name.col_name.l.as_str());
                }
            }
            // check right map
            for common_name in common_names {
                if r_name_map.get(common_name).copied().unwrap_or(0) > 1 {
                    return Err(ErrAmbiguous
                        .gen_with_stack_by_args(go_args![common_name.to_owned(), "from clause"]));
                }
            }
        }

        let origin_col_priv = self.check_col_priv;
        self.check_col_priv = CheckSelectColumnPrivOption::ReportColumnErrOption;
        let mut b = RestoreCheckColPriv {
            b: self,
            origin: origin_col_priv,
        };
        b.coalesce_common_columns_rest(
            ctx,
            p,
            join_tp,
            filter,
            &mut lsc_columns,
            &mut rsc_columns,
            l_names,
            r_names,
        )
    }

    /// The part of `coalesceCommonColumns` after `checkColPriv` is switched (its `defer` is
    /// the caller's [`RestoreCheckColPriv`] guard).
    // go-part: PlanBuilder.coalesceCommonColumns
    #[allow(clippy::too_many_arguments)]
    fn coalesce_common_columns_rest(
        &mut self,
        ctx: &PlanCtx<'_>,
        p: &mut LogicalJoin,
        join_tp: ast::JoinType,
        mut filter: Option<Vec<(String, bool)>>,
        lsc_columns: &mut [Arc<Column>],
        rsc_columns: &mut [Arc<Column>],
        mut l_names: NameSlice,
        mut r_names: NameSlice,
    ) -> Result<(), Error> {
        let right_join = join_tp == ast::JoinType::RightJoin;
        let (l_columns, r_columns) = if right_join {
            (&mut *rsc_columns, &mut *lsc_columns)
        } else {
            (&mut *lsc_columns, &mut *rsc_columns)
        };
        // Find out all the common columns and put them ahead.
        let mut common_len = 0usize;
        for i in 0..l_names.len() {
            // Natural join should ignore _tidb_rowid
            if l_names[i].col_name.l == "_tidb_rowid" {
                continue;
            }
            // Hidden columns are internal-only and shuold not participate in NATURAL/USING column matching.
            if l_columns[i].is_hidden {
                continue;
            }
            for j in common_len..r_names.len() {
                if r_columns[j].is_hidden {
                    continue;
                }
                if l_names[i].col_name.l != r_names[j].col_name.l {
                    continue;
                }

                if let Some(filter) = filter.as_mut().filter(|f| !f.is_empty()) {
                    let entry = filter.iter_mut().find(|(c, _)| *c == l_names[i].col_name.l);
                    match entry {
                        Some((_, not_found)) if *not_found => {
                            // Mark this column exist.
                            *not_found = false;
                        }
                        _ => break,
                    }
                }

                l_columns[common_len..=i].rotate_right(1);
                l_names[common_len..=i].rotate_right(1);
                r_columns[common_len..=j].rotate_right(1);
                r_names[common_len..=j].rotate_right(1);

                for field_name in [&l_names[common_len], &r_names[common_len]] {
                    let mut col_name = (
                        field_name.orig_col_name.clone(),
                        field_name.orig_tbl_name.clone(),
                        field_name.db_name.clone(),
                    );
                    if let Some(is) = &self.is
                        && table_is_view(&*is.0, &field_name.db_name, &field_name.tbl_name)?
                    {
                        col_name.0 = field_name.col_name.clone();
                        col_name.1 = field_name.tbl_name.clone();
                    }
                    let (name, table, schema) = col_name;
                    if !name.l.is_empty() && !table.l.is_empty() && !schema.l.is_empty() {
                        // The column privilege is checked in the definition of CTE: b.nameMapCTE
                        // is always empty here (CTEs, D09.5).
                        self.append_col_names_to_visit_info(&[VisitedColumn {
                            schema: schema.l,
                            table: table.l,
                            name: name.l,
                        }]);
                    }
                }

                common_len += 1;
                break;
            }
        }

        if let Some(filter) = &filter
            && !filter.is_empty()
            && filter.len() != common_len
        {
            for (col, not_exist) in filter {
                if *not_exist {
                    return Err(ErrUnknownColumn
                        .gen_with_stack_by_args(go_args![col.clone(), "from clause"]));
                }
            }
        }

        let mut schema_cols: Vec<Arc<Column>> =
            Vec::with_capacity(l_columns.len() + r_columns.len() - common_len);
        schema_cols.extend(l_columns.iter().cloned());
        schema_cols.extend(r_columns[common_len..].iter().cloned());
        let mut names: NameSlice = NameSlice::with_capacity(schema_cols.len());
        names.extend(l_names.iter().cloned());
        names.extend(r_names[common_len..].iter().cloned());

        let mut conds: Vec<ExprRef> = Vec::with_capacity(common_len);
        for i in 0..common_len {
            let (lc, rc) = (&lsc_columns[i], &rsc_columns[i]);
            let cond = new_function(
                &*ctx.expr_ctx,
                ast::funcs::EQ,
                new_field_type(TypeTiny),
                vec![
                    Arc::new(PExpr::Column(Column::clone(lc))),
                    Arc::new(PExpr::Column(Column::clone(rc))),
                ],
            )?;
            conds.push(cond);
            if let Some(full_schema) = &p.full_schema {
                // since FullSchema is derived from left and right schema in upper layer, so rc/lc must be in FullSchema.
                let idx = if right_join {
                    full_schema.column_index(lc)
                } else {
                    full_schema.column_index(rc)
                };
                let name = &mut p.full_names[usize::try_from(idx).expect("in FullSchema")];
                // FullNames are this join's own copies (buildJoin), never shared (M-FT).
                Arc::make_mut(name).redundant = true;
            }
        }

        p.sp.set_schema(Some(new_schema(schema_cols)));
        p.sp.set_output_names(names);

        conds.append(&mut p.other_conditions);
        p.other_conditions = conds;

        Ok(())
    }

    /// buildJoinFuncDepend builds the functional dependencies of the top join's ON
    /// equalities for `ONLY_FULL_GROUP_BY`. Go's nil map is an empty map.
    // go: PlanBuilder.buildJoinFuncDepend L1
    fn build_join_func_depend(
        &self,
        arena: &PlanArena,
        p: PlanId,
        from: ResultSetRef<'_>,
    ) -> Result<HashMap<FieldNamePtr, FieldNamePtr>, Error> {
        let x: &ast::Join = match from {
            ResultSetRef::Join(x) => x,
            ResultSetRef::Node(ast::ResultSetNode::Join(x)) => x,
            ResultSetRef::Node(_) => return Ok(HashMap::new()),
        };
        let Some(on) = &x.on else {
            return Ok(HashMap::new());
        };
        let on_conditions = split_where(Some(&on.expr));
        let mut col_depend_map = HashMap::with_capacity(on_conditions.len());
        for cond in on_conditions {
            let Some((mut l_col, mut r_col)) = build_func_depend_col(arena, p, cond)? else {
                continue;
            };
            let l_tbl = match &x.left {
                Some(left) => {
                    let l_name = names_of(arena, p)
                        .iter()
                        .find(|n| field_name_ptr(n) == l_col)
                        .expect("buildFuncDependCol returns an output name of p");
                    self.tbl_info_from_col(ResultSetRef::Node(left), l_name)?
                }
                None => None,
            };
            if l_tbl.is_none() {
                std::mem::swap(&mut l_col, &mut r_col);
            }
            match x.tp {
                ast::JoinType::CrossJoin => {
                    col_depend_map.insert(l_col, r_col);
                    col_depend_map.insert(r_col, l_col);
                }
                ast::JoinType::LeftJoin => {
                    col_depend_map.insert(r_col, l_col);
                }
                ast::JoinType::RightJoin => {
                    col_depend_map.insert(l_col, r_col);
                }
            }
        }
        Ok(col_depend_map)
    }

    /// buildSelection.
    // go: PlanBuilder.buildSelection L1 [M-CTX]
    pub fn build_selection(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        mut p: PlanId,
        where_: &'ast Expr,
        agg_mapper: Option<&AggMapper<'_>>,
    ) -> Result<PlanId, Error> {
        self.opt_flag |= FlagPredicatePushDown;
        self.opt_flag |= FlagDeriveTopNFromWindow;
        self.opt_flag |= FlagPredicateSimplification;
        if self.cur_clause != ClauseCode::HavingClause {
            self.cur_clause = ClauseCode::WhereClause;
        }
        let origin_col_priv = self.check_col_priv;
        self.check_col_priv = CheckSelectColumnPrivOption::ReportColumnErrOption;
        let res = self.build_selection_inner(ctx, &mut p, where_, agg_mapper);
        self.check_col_priv = origin_col_priv;
        res
    }

    // go-part: PlanBuilder.buildSelection
    fn build_selection_inner(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        p: &mut PlanId,
        where_: &'ast Expr,
        agg_mapper: Option<&AggMapper<'_>>,
    ) -> Result<PlanId, Error> {
        let conditions = split_where(Some(where_));
        let mut expressions: Vec<ExprRef> = Vec::with_capacity(conditions.len());
        let selection = LogicalSelection::init(Vec::new(), ctx, self.get_select_offset());
        for cond in conditions {
            let (expr, np) =
                self.rewrite_in_plan(ctx, VisitExpr::Ast(cond), *p, agg_mapper, false)?;
            // for case: explain SELECT year+2 as y, SUM(profit) AS profit FROM sales GROUP BY year+2, year+profit WITH ROLLUP having y > 2002;
            // In expand, we will additionally project (year+2) out as a new column, let's say grouping_col here, and we wanna it can substitute any upper layer's (year+2)
            let expr = expr.map(|e| self.replace_grouping_func(ctx, np, e));

            *p = np;
            let Some(expr) = expr else {
                continue;
            };
            expressions.push(expr);
        }
        self.finish_selection_from_expressions(ctx, p, selection, &expressions)
    }

    /// Rewrites and attaches `col0 LIKE pattern_expr ESCAPE '\\'` as a `LogicalSelection`
    /// without mutating or cloning the AST (`PlanBuilder.buildShow`).
    // glue: immutable-AST helper for PlanBuilder.buildShow LIKE selection
    pub(crate) fn build_show_pattern_selection(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        mut p: PlanId,
        col0_name: CIStr,
        pattern_expr: &'ast Expr,
    ) -> Result<PlanId, Error> {
        self.opt_flag |= FlagPredicatePushDown;
        self.opt_flag |= FlagDeriveTopNFromWindow;
        self.opt_flag |= FlagPredicateSimplification;
        if self.cur_clause != ClauseCode::HavingClause {
            self.cur_clause = ClauseCode::WhereClause;
        }
        let origin_col_priv = self.check_col_priv;
        self.check_col_priv = CheckSelectColumnPrivOption::ReportColumnErrOption;

        let res = (|| -> Result<PlanId, Error> {
            let selection = LogicalSelection::init(Vec::new(), ctx, self.get_select_offset());
            let like_expr = Expr::PatternLike(Box::new(ast::PatternLikeOrIlikeExpr {
                expr: Expr::Column(Box::new(ast::ColumnName {
                    name: ast::CIStr::new(&col0_name.o),
                    ..Default::default()
                })),
                pattern: Expr::Column(Box::new(ast::ColumnName {
                    name: ast::CIStr::new("__show_pattern__"),
                    ..Default::default()
                })),
                not: false,
                escape: b'\\',
                is_like: true,
            }));
            let mut repl = ColReplacements::new();
            if let Expr::PatternLike(ref pl) = like_expr
                && let Expr::Column(ref placeholder_col) = pl.pattern
            {
                repl.insert(
                    ByAddr::new(&**placeholder_col),
                    VisitExpr::Ast(pattern_expr),
                );
            }
            let mut expressions = Vec::with_capacity(1);
            let (expr, np) = self.rewrite_with_preprocess_in_plan(
                ctx,
                VisitExpr::Local(&like_expr),
                p,
                None,
                None,
                Some(&repl),
                false,
            )?;
            p = np;
            if let Some(expr) = expr {
                expressions.push(expr);
            }
            self.finish_selection_from_expressions(ctx, &mut p, selection, &expressions)
        })();
        self.check_col_priv = origin_col_priv;
        res
    }

    // go-part: PlanBuilder.buildSelection (CNF split, constant-false TableDual fold, hybrid-type cast)
    fn finish_selection_from_expressions(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        p: &mut PlanId,
        mut selection: LogicalSelection,
        expressions: &[ExprRef],
    ) -> Result<PlanId, Error> {
        let mut cnf_expres: Vec<ExprRef> = Vec::new();
        let use_cache = ctx.vars.stmt_ctx().plan_cache_tracker.use_cache();
        for expr in expressions {
            let cnf_items = split_cnf_items(expr);
            for item in cnf_items {
                if let Some(con) = item.as_constant()
                    && const_expr_consider_plan_cache(&item, use_cache)
                {
                    let _ = con;
                    let (ret, _) = eval_bool(
                        &*ctx.eval_ctx(),
                        &EvalState::new(),
                        std::slice::from_ref(&item),
                        Row::default(),
                    )?;
                    if ret {
                        continue;
                    }
                    // If there is condition which is always false, return dual plan directly.
                    let mut dual = LogicalTableDual::init(ctx, self.get_select_offset());
                    dual.sp.set_output_names(names_of(&ctx.arena, *p).clone());
                    // dual.SetSchema(p.Schema()): Go shares the *Schema; a copy here (no
                    // rule writes it while both are in the tree, M-FT).
                    dual.sp
                        .set_schema(Some(schema_of(&ctx.arena, *p).clone_schema()));
                    return Ok(ctx.arena.alloc(Box::new(dual)));
                }
                cnf_expres.push(item);
            }
        }
        if cnf_expres.is_empty() {
            return Ok(*p);
        }
        let eval_ctx = ctx.eval_ctx();
        // check expr field types.
        for expr in cnf_expres.iter_mut() {
            if expr.get_type(&*eval_ctx).eval_type() == ETString {
                let mut tp = FieldType::default();
                tp.set_type(TypeDouble);
                tp.set_flag(expr.get_type(&*eval_ctx).get_flag());
                tp.set_flen(MaxRealWidth);
                tp.set_decimal(UnspecifiedLength);
                set_bin_chs_cln_flag(&mut tp);
                *expr = try_push_cast_into_control_function_for_hybrid_type(
                    &*ctx.expr_ctx,
                    Arc::clone(expr),
                    &tp,
                );
            }
        }
        selection.conditions = cnf_expres;
        selection.set_children(vec![*p]);
        Ok(ctx.arena.alloc(Box::new(selection)))
    }

    /// buildProjectionFieldNameFromColumns builds the field name, table name and database name when field expression is a column reference.
    // go: PlanBuilder.buildProjectionFieldNameFromColumns L1
    fn build_projection_field_name_from_columns(
        &self,
        orig_field: &SelectFieldW<'_>,
        col_name_field: &ast::ColumnName,
        name: &FieldName,
    ) -> (CIStr, CIStr, CIStr, CIStr, CIStr) {
        let (orig_tbl_name, orig_col_name, db_name) = (
            name.orig_tbl_name.clone(),
            name.orig_col_name.clone(),
            name.db_name.clone(),
        );
        let col_name = if orig_field.as_name.o.is_empty() {
            if col_name_field.name.o == name.col_name.o {
                name.col_name.clone()
            } else {
                ci(&col_name_field.name)
            }
        } else {
            ci(&orig_field.as_name)
        };
        // tblName is the zero value here, so Go always takes the first branch.
        let tbl_name = name.tbl_name.clone();
        (col_name, orig_col_name, tbl_name, orig_tbl_name, db_name)
    }

    /// buildProjectionFieldNameFromExpressions builds the field name when field expression is a normal expression.
    // go: PlanBuilder.buildProjectionFieldNameFromExpressions L1
    fn build_projection_field_name_from_expressions(
        &self,
        expr_ctx: &dyn BuildContext,
        field: &SelectFieldW<'_>,
    ) -> Result<(CIStr, Option<Vec<u8>>), Error> {
        let fexpr = field.expr().expect("field expression");
        if let Expr::Aggregate(agg) = fexpr
            && agg.f == ast::funcs::AggFuncFirstRow
        {
            // When the query is select t.a from t group by a; The Column Name should be a but not t.a;
            if let Some(Expr::Column(c)) = agg.args.first() {
                return Ok((ci(&c.name), None));
            }
        }

        let inner_expr = get_inner_from_parentheses_and_unary_plus(fexpr);
        // When used to produce a result set column, NAME_CONST() causes the column to have the given name.
        // See https://dev.mysql.com/doc/refman/5.7/en/miscellaneous-functions.html#function_name-const for details
        if let Expr::FuncCall(func_call) = inner_expr
            && func_call.fn_name.l() == ast::funcs::NameConst
        {
            if let Some(arg0) = func_call.args.first()
                && let Ok(v) = eval_ast_expr(expr_ctx, arg0)
                && let Ok(s) = v.to_string()
            {
                let col = CIStr::new(&tidb_parser::go_utf8_replace_per_byte(&s));
                let raw_out = if std::str::from_utf8(&s).is_err() {
                    Some(s)
                } else {
                    None
                };
                return Ok((col, raw_out));
            }
            return Err(ErrWrongArguments.gen_with_stack_by_args(go_args!["NAME_CONST"]));
        }
        let Expr::Value(value_expr) = inner_expr else {
            // Non-literal: Output as inputed, except that comments need to be removed.
            if let Some(raw) = &field.text_raw {
                let trimmed = trim_spec_field_comments_bytes(raw);
                let col = CIStr::new(&tidb_parser::go_utf8_replace_per_byte(&trimmed));
                let raw_out = if std::str::from_utf8(&trimmed).is_err() {
                    Some(trimmed)
                } else {
                    None
                };
                return Ok((col, raw_out));
            }
            return Ok((CIStr::new(&trim_spec_field_comments(&field.text)), None));
        };

        // Literal: Need special processing
        match &value_expr.datum {
            ast::Datum::Str(s) => {
                let mut proj_name: &str = s;
                let proj_offset = value_expr.projection_offset;
                if proj_offset >= 0 {
                    proj_name = proj_name.get(..proj_offset as usize).unwrap_or(proj_name);
                }
                // See #3686, #3994:
                // For string literals, string content is used as column name. Non-graph initial characters are trimmed.
                let field_name = proj_name.trim_start_matches(|r: char| !is_one_of(&RangeGraph, r));
                Ok((CIStr::new(field_name), None))
            }
            ast::Datum::RawBytes(b) => {
                // Apply `projection_offset` BEFORE `RangeGraph` leading trimming so adjacent
                // concatenation (`SELECT '\xff' 'a'`) keeps only the first literal's raw bytes.
                let proj_offset = value_expr.projection_offset;
                let slice: &[u8] = if proj_offset >= 0 {
                    b.get(..proj_offset as usize).unwrap_or(b.as_slice())
                } else {
                    b.as_slice()
                };
                let start = match std::str::from_utf8(slice) {
                    Ok(s) => {
                        let trimmed = s.trim_start_matches(|r: char| !is_one_of(&RangeGraph, r));
                        slice.len() - trimmed.len()
                    }
                    Err(e) => {
                        let valid_prefix = std::str::from_utf8(&slice[..e.valid_up_to()])
                            .expect("valid_up_to guarantees valid utf-8");
                        let trimmed =
                            valid_prefix.trim_start_matches(|r: char| !is_one_of(&RangeGraph, r));
                        if !trimmed.is_empty() {
                            valid_prefix.len() - trimmed.len()
                        } else {
                            // Reached an invalid UTF-8 byte: Go decodes it as U+FFFD (So ⊂ RangeGraph),
                            // so trimming stops here and preserves the remaining raw bytes.
                            e.valid_up_to()
                        }
                    }
                };
                let trimmed = &slice[start..];
                let col = CIStr::new(&tidb_parser::go_utf8_replace_per_byte(trimmed));
                let raw_out = if std::str::from_utf8(trimmed).is_err() {
                    Some(trimmed.to_vec())
                } else {
                    None
                };
                Ok((col, raw_out))
            }
            // See #4053, #3685
            ast::Datum::Null => Ok((CIStr::new("NULL"), None)),
            // Don't rewrite BIT literal or HEX literals
            ast::Datum::Hex(_) | ast::Datum::Bit(_) => {
                Ok((CIStr::new(&field.text), field.text_raw.clone()))
            }
            // See #9683
            // TRUE or FALSE can be a int64
            ast::Datum::Bool(b) => Ok((CIStr::new(if *b { "TRUE" } else { "FALSE" }), None)),
            _ => {
                let field_name = field.text.trim_start_matches(['\t', '\n', ' ', '+', '(']);
                let field_name = field_name.trim_end_matches(['\t', '\n', ' ', ')']);
                let raw_out = field.text_raw.as_ref().and_then(|raw| {
                    let mut slice = raw.as_slice();
                    while let Some(&b) = slice.first() {
                        if matches!(b, b'\t' | b'\n' | b' ' | b'+' | b'(') {
                            slice = &slice[1..];
                        } else {
                            break;
                        }
                    }
                    while let Some(&b) = slice.last() {
                        if matches!(b, b'\t' | b'\n' | b' ' | b')') {
                            slice = &slice[..slice.len() - 1];
                        } else {
                            break;
                        }
                    }
                    if std::str::from_utf8(slice).is_err() {
                        Some(slice.to_vec())
                    } else {
                        None
                    }
                });
                Ok((CIStr::new(field_name), raw_out))
            }
        }
    }

    /// buildProjectionField builds the field object according to SelectField in projection.
    /// Correlated columns exist only in subqueries (D09.6), so the correlated-column arm is
    /// not here. A column found neither in the plan's schema nor in a NATURAL / USING join's
    /// full schema is an internal error where Go dereferences the nil name and panics
    /// (#1203, CONSTITUTION art. 9.3: a reproduced panic, fixed as go-bug-fixed).
    // go: PlanBuilder.buildProjectionField L2 (correlated columns are subqueries'; a nil name is ErrInternal instead of Go's panic, #1203)
    fn build_projection_field(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        p: PlanId,
        field: &SelectFieldW<'_>,
        expr: Option<&ExprRef>,
        col_uid_to_idx: Option<&HashMap<i64, usize>>,
    ) -> Result<(Option<Arc<Column>>, FieldName), Error> {
        let inner_node = get_inner_from_parentheses_and_unary_plus(field.expr().expect("expr"));
        let col = expr.and_then(|e| e.as_column());
        let only_col_name = |(col_name, raw_col_name): (CIStr, Option<Vec<u8>>)| {
            (
                col_name,
                CIStr::default(),
                CIStr::default(),
                CIStr::default(),
                CIStr::default(),
                raw_col_name,
            )
        };
        let mut reused_schema_col: Option<Arc<Column>> = None;
        let (col_name, orig_col_name, tbl_name, orig_tbl_name, db_name, raw_col_name) =
            if let (Expr::Column(col_name_field), Some(col)) = (inner_node, col) {
                // Field is a column reference.
                let idx = match col_uid_to_idx {
                    Some(map) => map.get(&col.unique_id).map_or(-1, |&i| i as isize),
                    None => schema_of(&ctx.arena, p).column_index(col),
                };
                // The column maybe the one from join's redundant part.
                let name = if idx == -1 {
                    // Go dereferences a nil name here (#1203): an internal error, not a panic.
                    find_col_from_natural_using_join(&ctx.arena, p, col).ok_or_else(|| {
                        ErrInternal.gen_with_stack("select field not in the full schema", vec![])
                    })?
                } else {
                    let schema_col = &schema_of(&ctx.arena, p).columns[idx as usize];
                    if schema_col.unique_id == col.unique_id
                        && schema_col.index == col.index
                        && schema_col.in_operand == col.in_operand
                        && schema_col.is_hidden == col.is_hidden
                        && Arc::ptr_eq(&schema_col.ret_type, &col.ret_type)
                    {
                        reused_schema_col = Some(Arc::clone(schema_col));
                    }
                    Arc::clone(&names_of(&ctx.arena, p)[idx as usize])
                };
                let (c, oc, t, ot, d) =
                    self.build_projection_field_name_from_columns(field, col_name_field, &name);
                let raw = if field.as_name.o.is_empty() {
                    name.raw_col_name.clone()
                } else {
                    field.as_name_raw.clone()
                };
                (c, oc, t, ot, d, raw)
            } else if let Expr::Column(col_name_field) = inner_node {
                if matches!(expr.map(AsRef::as_ref), Some(PExpr::CorrelatedColumn(_))) {
                    // Correlated column reference (e.g., `t.a` in correlated/LATERAL subquery).
                    // Use the AST column name ("a") not the expression text ("t.a").
                    if !field.as_name.o.is_empty() {
                        only_col_name((ci(&field.as_name), field.as_name_raw.clone()))
                    } else {
                        only_col_name((ci(&col_name_field.name), None))
                    }
                } else if !field.as_name.o.is_empty() {
                    only_col_name((ci(&field.as_name), field.as_name_raw.clone()))
                } else {
                    only_col_name(self.build_projection_field_name_from_expressions(
                        ctx.expr_ctx.as_ref(),
                        field,
                    )?)
                }
            } else if !field.as_name.o.is_empty() {
                // Field has alias.
                only_col_name((ci(&field.as_name), field.as_name_raw.clone()))
            } else {
                // Other: field is an expression.
                only_col_name(
                    self.build_projection_field_name_from_expressions(
                        ctx.expr_ctx.as_ref(),
                        field,
                    )?,
                )
            };
        let name = FieldName {
            tbl_name,
            orig_tbl_name,
            col_name,
            orig_col_name,
            db_name,
            raw_col_name,
            ..FieldName::default()
        };
        if let Some(col) = col {
            return Ok((
                Some(reused_schema_col.unwrap_or_else(|| Arc::new(col.clone()))),
                name,
            ));
        }
        let Some(expr) = expr else {
            return Ok((None, name));
        };
        // invalid unique id
        let correlated_col_unique_id = match expr.as_ref() {
            tidb_expression::Expr::CorrelatedColumn(cc) => cc.column.unique_id,
            _ => 0,
        };
        // for expr projection, we should record the map relationship <hashcode, uniqueID> down.
        let new_col = Column {
            unique_id: ctx.vars.alloc_plan_column_id(),
            ret_type: Arc::new(expr.get_type(&*ctx.eval_ctx()).into_owned()),
            correlated_col_unique_id,
            ..Column::default()
        };
        if ctx.vars.optimizer_enable_new_only_full_group_by_check {
            ctx.vars
                .state
                .map_hash_code_to_unique_id_4_extended_col
                .insert(expr.hash_code().to_vec(), new_col.unique_id as isize);
        }
        new_col.collation_info.set_coercibility(expr.coercibility());
        Ok((Some(Arc::new(new_col)), name))
    }

    /// preprocessUserVarTypes: rewrites the user variable assignments (`@a := expr`) of the
    /// select fields first (Go's `userVarTypeProcessor`). The rewriter's user variables are
    /// `blocked-by:D08.9` (D09.2 spec §4).
    // go: PlanBuilder.preprocessUserVarTypes L1 [M-CTX]
    fn preprocess_user_var_types(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        p: PlanId,
        fields: &[SelectFieldW<'ast>],
        mapper: Option<&AggMapper<'_>>,
    ) -> Result<(), Error> {
        let mut processor = UserVarTypeProcessor { plan: p, mapper };
        for field in fields {
            processor.accept(self, ctx, field.visit_expr().expect("expr"))?;
        }
        Ok(())
    }

    /// buildProjection returns a Projection plan and non-aux columns length.
    // go: PlanBuilder.buildProjection L1 [M-CTX]
    #[allow(clippy::too_many_arguments)]
    pub fn build_projection(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        mut p: PlanId,
        fields: &[SelectFieldW<'ast>],
        mapper: Option<&AggMapper<'_>>,
        mut window_mapper: Option<&mut WindowMapper<'ast>>,
        consider_window: bool,
        expand_generate_column: bool,
    ) -> Result<(PlanId, Vec<ExprRef>, usize), Error> {
        self.preprocess_user_var_types(ctx, p, fields, mapper)?;
        self.opt_flag |= FlagEliminateProjection;
        self.cur_clause = ClauseCode::FieldList;
        let mut proj = LogicalProjection::init(
            Vec::with_capacity(fields.len()),
            ctx,
            self.get_select_offset(),
        );
        let mut schema = new_schema(Vec::with_capacity(fields.len()));
        let mut old_len = 0;
        let mut new_names: NameSlice = NameSlice::with_capacity(fields.len());
        let use_wide_index = fields.len() >= 16 && names_of(&ctx.arena, p).len() >= 16;
        let mut name_index = use_wide_index.then(|| {
            crate::core::expression_rewriter::FieldNameIndex::build(names_of(&ctx.arena, p))
        });
        let mut col_uid_to_idx = use_wide_index.then(|| {
            crate::core::expression_rewriter::build_col_uid_index(&schema_of(&ctx.arena, p).columns)
        });
        for (i, field) in fields.iter().enumerate() {
            if !field.auxiliary {
                old_len += 1;
            }

            let fexpr = field.expr().expect("expr");
            let is_window_func_field = has_window_flag(fexpr);
            // Although window functions occurs in the select fields, but it has to be processed after having clause.
            // So when we build the projection for select fields, we need to skip the window function.
            // When `considerWindow` is false, we will only build fields for non-window functions, so we add fake placeholders.
            // for window functions. These fake placeholders will be erased in column pruning.
            // When `considerWindow` is true, all the non-window fields have been built, so we just use the schema columns.
            if consider_window && !is_window_func_field {
                let col = Arc::clone(&schema_of(&ctx.arena, p).columns[i]);
                proj.exprs
                    .push(PExpr::Column(Column::clone(&col)).into_ref());
                schema.append([col]);
                new_names.push(Arc::clone(&names_of(&ctx.arena, p)[i]));
                continue;
            } else if !consider_window && is_window_func_field {
                let expr = PExpr::Constant(new_zero()).into_ref();
                proj.exprs.push(Arc::clone(&expr));
                let (col, name) = self.build_projection_field(
                    ctx,
                    p,
                    field,
                    Some(&expr),
                    col_uid_to_idx.as_ref(),
                )?;
                schema.append(col);
                new_names.push(Arc::new(name));
                continue;
            }
            let origin_col_priv = self.check_col_priv;
            if field.is_unfold_from_wild_card {
                self.check_col_priv = CheckSelectColumnPrivOption::ReportTableErrOption;
            } else {
                self.check_col_priv = CheckSelectColumnPrivOption::ReportColumnErrOption;
            }
            // Fast path for direct column references on wide schemas (e.g. `SELECT t.*`):
            // avoids per-column `ExpressionRewriter` construction, AST visitor dispatch,
            // temporary `Vec` allocations, and `schema.column_index` re-lookup (`rs-native-opt`).
            if self.current_block_expand.is_none()
                && let Expr::Column(col_name_field) = fexpr
                && (self.col_mapper.is_empty()
                    || !self
                        .col_mapper
                        .contains_key(&ByAddr::new(&**col_name_field)))
                && let Some(idx_map) = name_index.as_ref()
                && let Ok(found_idx) = idx_map.find(names_of(&ctx.arena, p), col_name_field)
                && found_idx >= 0
            {
                let idx = found_idx as usize;
                let col_ref = &schema_of(&ctx.arena, p).columns[idx];
                if !col_ref.is_hidden {
                    let col_arc = Arc::clone(col_ref);
                    let src_name = Arc::clone(&names_of(&ctx.arena, p)[idx]);
                    self.record_col_visit_info(&src_name, Some(col_arc.unique_id))?;
                    self.check_col_priv = origin_col_priv;
                    proj.exprs
                        .push(PExpr::Column((**col_ref).clone()).into_ref());
                    let (c, oc, t, ot, d) = self.build_projection_field_name_from_columns(
                        field,
                        col_name_field,
                        &src_name,
                    );
                    let raw = if field.as_name.o.is_empty() {
                        src_name.raw_col_name.clone()
                    } else {
                        field.as_name_raw.clone()
                    };
                    schema.append([col_arc]);
                    new_names.push(Arc::new(FieldName {
                        tbl_name: t,
                        orig_tbl_name: ot,
                        col_name: c,
                        orig_col_name: oc,
                        db_name: d,
                        raw_col_name: raw,
                        ..FieldName::default()
                    }));
                    continue;
                }
            }
            let res = self.rewrite_with_preprocess_in_plan_indexed(
                ctx,
                field.visit_expr().expect("expr"),
                p,
                mapper,
                window_mapper.as_deref(),
                None,
                name_index.as_ref(),
                true,
            );
            self.check_col_priv = origin_col_priv;
            let (new_expr, np) = res?;
            let new_expr = new_expr.expect("asScalar rewrite returns an expression");

            // for case: select a+1, b, sum(b), grouping(a) from t group by a, b with rollup.
            // the column inside aggregate (only sum(b) here) should be resolved to original source column,
            // while for others, just use expanded columns if exists: a'+ 1, b', group(gid)
            let new_expr = self.replace_grouping_func(ctx, np, new_expr);

            // For window functions in the order by clause, we will append an field for it.
            // We need rewrite the window mapper here so order by clause could find the added field.
            if consider_window
                && is_window_func_field
                && field.auxiliary
                && let Some(FieldExpr::Ast(Expr::Window(window_expr))) = &field.expr
                && let Some(wm) = window_mapper.as_deref_mut()
            {
                wm.insert(ByAddr::new(&**window_expr), i as isize);
            }

            if np != p {
                p = np;
                if use_wide_index {
                    name_index = Some(crate::core::expression_rewriter::FieldNameIndex::build(
                        names_of(&ctx.arena, p),
                    ));
                    col_uid_to_idx = Some(crate::core::expression_rewriter::build_col_uid_index(
                        &schema_of(&ctx.arena, p).columns,
                    ));
                }
            }
            proj.exprs.push(Arc::clone(&new_expr));

            let (col, name) = self.build_projection_field(
                ctx,
                p,
                field,
                Some(&new_expr),
                col_uid_to_idx.as_ref(),
            )?;
            schema.append(col);
            new_names.push(Arc::new(name));
        }
        // implicitly project expand grouping set cols, if not used later, it will being pruned out in logical column pruner.
        self.implicit_project_grouping_set_cols(ctx, &mut schema, &mut new_names, &mut proj.exprs);

        proj.sp.set_schema(Some(schema));
        proj.sp.set_output_names(new_names);
        if expand_generate_column {
            // Sometimes we need to add some fields to the projection so that we can use generate column substitute
            // optimization. For example: select a+1 from t order by a+1, with a virtual generate column c as (a+1) and
            // an index on c. We need to add c into the projection so that we can replace a+1 with c.
            let mut expr_to_column = Vec::new();
            crate::core::rule_generate_column_substitute::collect_generate_column(
                ctx,
                p,
                &mut expr_to_column,
            );
            if !expr_to_column.is_empty() {
                let p_schema = ctx.arena.get(p).schema(&ctx.arena).clone_schema();
                let p_names = ctx.arena.get(p).output_names(&ctx.arena).to_vec();
                for (expr, col) in expr_to_column {
                    let idx = p_schema.column_index(&col);
                    if idx == -1 {
                        continue;
                    }
                    if proj.sp.schema_opt().is_some_and(|s| s.contains(&col)) {
                        continue;
                    }
                    proj.sp.schema_cell_mut().append([Arc::clone(&col)]);
                    proj.exprs.push(expr);
                    let mut out_names = proj.sp.output_names_opt().cloned().unwrap_or_default();
                    out_names.push(Arc::clone(&p_names[idx as usize]));
                    proj.sp.set_output_names(out_names);
                }
            }
        }
        proj.set_children(vec![p]);
        let exprs = proj.exprs.clone();
        let proj_id = ctx.arena.alloc(Box::new(proj));
        // delay the only-full-group-by-check in create view statement to later query.
        // (b.isCreateView is CREATE VIEW's, D09.15.)
        if ctx.vars.optimizer_enable_new_only_full_group_by_check
            && SQLMode(ctx.vars.sql_mode).has_only_full_group_by()
        {
            let mut fds = crate::base::extract_fd(ctx, proj_id)?;
            // Projection -> Children -> ...
            // Let the projection itself evaluate the whole FD, which builds the connection:
            // 1: from select-expr to registered-expr
            // 2: from base-column to select-expr
            if fds.has_agg_built {
                for (offset, expr) in exprs[..fields.len()].iter().enumerate() {
                    // skip the auxiliary column in agg appended to select fields, which mainly comes from two kinds of cases:
                    // 1: having agg(t.a), this appends t.a to the select fields if it isn't here.
                    // 2: order by agg(t.a), this appends t.a to the select fields if it isn't here.
                    if fields[offset].auxiliary_col_in_agg {
                        continue;
                    }
                    let mut item = tidb_base::intset::new_fast_int_set(&[]);
                    match &**expr {
                        tidb_expression::Expr::Column(x) => {
                            item.insert(x.unique_id as isize);
                        }
                        tidb_expression::Expr::ScalarFunction(x) => {
                            if tidb_expression::util::check_func_in_expr(
                                expr,
                                tidb_parser::ast::funcs::AnyValue,
                            ) {
                                continue;
                            }
                            let (scalar_unique_id, ok) = fds.is_hash_code_registered(x.hash_code());
                            if !ok {
                                tidb_base::log_warn!(
                                    "Error occurred while maintaining the functional dependency"
                                );
                                continue;
                            }
                            item.insert(scalar_unique_id);
                        }
                        _ => {}
                    }
                    // Rule #1, if there are no group cols, the col in the order by shouldn't be limited.
                    if fds.group_by_cols.only1_zero() && fields[offset].auxiliary_col_in_order_by {
                        continue;
                    }

                    // Rule #2, if select fields are constant, it's ok.
                    if item.subset_of(&fds.constant_cols()) {
                        continue;
                    }

                    // Rule #3, if select fields are subset of group by items, it's ok.
                    if item.subset_of(&fds.group_by_cols) {
                        continue;
                    }

                    // Rule #4, if select fields are dependencies of Strict FD with determinants in group-by items, it's ok.
                    // lax FD couldn't be done here, eg: for unique key (b), index key NULL & NULL are different rows with
                    // uncertain other column values.
                    let strict_closure = fds.closure_of_strict(&fds.group_by_cols);
                    if item.subset_of(&strict_closure) {
                        continue;
                    }
                    // locate the base col that is not in (constant list / group by list / strict fd closure) for error show.
                    let base_cols = extract_columns(expr);
                    // R88 (#1155, Constitution Art. 9.3, Option A): Go v8.5.8 panics on `baseCols[0]`
                    // for 0-column non-deterministic scalar functions (e.g. `RAND()`, `UUID()`,
                    // `1 + RAND()`, `SLEEP(0)`). Skip the error when no base column exists, matching
                    // Go OFF and MySQL 8.0 while keeping column-bearing expressions (e.g. `RAND(a)`,
                    // `COUNT(*) + RAND()`, `SUM(a) + RAND()`) identical to Go ON.
                    if base_cols.is_empty() {
                        continue;
                    }
                    let mut err_show_col = &base_cols[0];
                    for col in &base_cols {
                        let col_set =
                            tidb_base::intset::new_fast_int_set(&[col.unique_id as isize]);
                        if !col_set.subset_of(&strict_closure) {
                            err_show_col = col;
                            break;
                        }
                    }
                    // better use the schema alias name firstly if any.
                    let mut name = String::new();
                    let proj_node = ctx.arena.get(proj_id);
                    let proj_schema = proj_node.schema(&ctx.arena);
                    let proj_names = proj_node.output_names(&ctx.arena);
                    for (idx, schema_col) in proj_schema.columns.iter().enumerate() {
                        if schema_col.unique_id == err_show_col.unique_id {
                            name = proj_names[idx].string();
                            break;
                        }
                    }
                    if name.is_empty() {
                        name.clone_from(&err_show_col.orig_name);
                    }
                    // Only1Zero is to judge whether it's no-group-by-items case.
                    if !fds.group_by_cols.only1_zero() {
                        return Err(ErrFieldNotInGroupBy.gen_with_stack_by_args(go_args![
                            offset + 1,
                            ErrExprInSelect,
                            name
                        ]));
                    }
                    return Err(ErrMixOfGroupFuncAndFields
                        .gen_with_stack_by_args(go_args![offset + 1, name]));
                }
                if fds.group_by_cols.only1_zero() {
                    // maxOneRow is delayed from agg's ExtractFD logic since some details listed in it.
                    let mut projection_unique_ids = tidb_base::intset::new_fast_int_set(&[]);
                    for expr in &exprs {
                        match &**expr {
                            tidb_expression::Expr::Column(x) => {
                                projection_unique_ids.insert(x.unique_id as isize);
                            }
                            tidb_expression::Expr::ScalarFunction(x) => {
                                let (scalar_unique_id, ok) =
                                    fds.is_hash_code_registered(x.hash_code());
                                if !ok {
                                    tidb_base::log_warn!(
                                        "Error occurred while maintaining the functional dependency"
                                    );
                                    continue;
                                }
                                projection_unique_ids.insert(scalar_unique_id);
                            }
                            _ => {}
                        }
                    }
                    fds.max_one_row(projection_unique_ids);
                }
                // for select * from view (include agg), outer projection doesn't have to check select list with the inner group-by flag.
                fds.has_agg_built = false;
                ctx.arena.get_mut(proj_id).set_fds(fds);
            }
        }
        Ok((proj_id, exprs, old_len))
    }

    /// Set the flen of the union column using the max flen in children.
    // go: PlanBuilder.setUnionFlen L1 [M-CTX]
    fn set_union_flen(&self, ctx: &PlanCtx<'_>, result_tp: &mut FieldType, cols: &[ExprRef]) {
        if result_tp.get_flen() == -1 {
            return;
        }
        let is_binary = result_tp.get_charset() == tidb_parser::gocharset::CharsetBin;
        let eval_ctx = ctx.eval_ctx();
        let infos = tidb_parser::gocharset::character_set_infos().read();
        for col in cols {
            let child_tp = col.get_type(&*eval_ctx);
            let mut child_tp_char_len = 1isize;
            if is_binary && let Some(charset_info) = infos.get(child_tp.get_charset()) {
                child_tp_char_len = charset_info.maxlen;
            }
            let flen = result_tp
                .get_flen()
                .max(child_tp_char_len * child_tp.get_flen());
            result_tp.set_flen(flen);
        }
    }

    // go: PlanBuilder.buildProjection4Union L1 [M-PLAN, M-CTX]
    fn build_projection4_union(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        u_id: PlanId,
    ) -> Result<(), Error> {
        let children = ctx.arena.get(u_id).children().to_vec();
        let first_cols = schema_of(&ctx.arena, children[0]).columns.clone();
        let first_names = names_of(&ctx.arena, children[0]).to_vec();
        let mut union_cols: Vec<Arc<Column>> = Vec::with_capacity(first_cols.len());
        let mut names: Vec<Arc<FieldName>> = Vec::with_capacity(first_cols.len());

        // Infer union result types by its children's schema.
        for (i, col) in first_cols.iter().enumerate() {
            let mut tmp_exprs: Vec<ExprRef> = Vec::with_capacity(children.len());
            tmp_exprs.push(tidb_expression::Expr::Column((**col).clone()).into_ref());
            let mut result_tp = (*col.ret_type).clone();
            for &ch in &children[1..] {
                let ch_col = &schema_of(&ctx.arena, ch).columns[i];
                tmp_exprs.push(tidb_expression::Expr::Column((**ch_col).clone()).into_ref());
                result_tp = union_join_field_type(&result_tp, &ch_col.ret_type);
            }
            let collation = tidb_expression::collation::check_and_derive_collation_from_exprs(
                ctx.expr_ctx.as_ref(),
                "UNION",
                result_tp.eval_type(),
                &tmp_exprs,
            );
            let collation = match collation {
                Ok(c) if c.coer != tidb_expression::collation::CoercibilityNone => c,
                _ => {
                    return Err(tidb_types::collate::ErrIllegalMixCollation
                        .gen_with_stack_by_args(go_args!["UNION"]));
                }
            };
            result_tp.set_charset(&collation.charset);
            result_tp.set_collate(&collation.collation);
            self.set_union_flen(ctx, &mut result_tp, &tmp_exprs);
            names.push(Arc::new(FieldName {
                col_name: first_names[i].col_name.clone(),
                ..Default::default()
            }));
            union_cols.push(Arc::new(Column {
                ret_type: Arc::new(result_tp),
                unique_id: ctx.vars.alloc_plan_column_id(),
                ..Column::default()
            }));
        }
        // Process each child and add a projection above original child.
        // So the schema of `UnionAll` can be the same with its children's.
        let mut new_children = Vec::with_capacity(children.len());
        let eval_ctx = ctx.eval_ctx();
        for child in children {
            let child_cols = schema_of(&ctx.arena, child).columns.clone();
            let mut exprs: Vec<ExprRef> = Vec::with_capacity(child_cols.len());
            for (i, src_col) in child_cols.iter().enumerate() {
                let dst_type = &union_cols[i].ret_type;
                let src_type = &src_col.ret_type;
                let src_expr = tidb_expression::Expr::Column((**src_col).clone()).into_ref();
                if !src_type.equal(dst_type) {
                    let cast_expr = tidb_expression::builtin_cast::build_cast_function4_union(
                        ctx.expr_ctx.as_ref(),
                        src_expr,
                        (**dst_type).clone(),
                    )?;
                    // Go aliasing (M-FT): `BuildCastFunction4Union` passes `unionCols[i].RetType`
                    // by pointer into `BuildCastFunctionWithCheck`, which mutates it in place
                    // (clearing `NotNullFlag` when a branch is nullable such as `TypeNull`, and
                    // adjusting `flen` for `TypeBit` -> `ETString`). Reflect that mutation back
                    // onto `union_cols[i]` so `u.schema()` and subsequent branches match Go.
                    Arc::make_mut(&mut union_cols[i]).ret_type =
                        Arc::new(cast_expr.get_type(&*eval_ctx).into_owned());
                    exprs.push(cast_expr);
                } else {
                    exprs.push(src_expr);
                }
            }
            self.opt_flag |= FlagEliminateProjection;
            let mut proj_schema = new_schema(union_cols.clone());
            // reset the schema type to make the "not null" flag right.
            for (i, expr) in exprs.iter().enumerate() {
                Arc::make_mut(&mut proj_schema.columns[i]).ret_type =
                    Arc::new(expr.get_type(&*eval_ctx).into_owned());
            }
            let mut proj = LogicalProjection::init(exprs, ctx, self.get_select_offset());
            proj.sp.set_schema(Some(proj_schema));
            proj.set_children(vec![child]);
            new_children.push(ctx.arena.alloc(Box::new(proj)));
        }
        {
            let u = ctx
                .arena
                .downcast_mut::<crate::logicalop::LogicalUnionAll>(u_id)
                .expect("a LogicalUnionAll");
            u.sp.set_schema(Some(new_schema(union_cols)));
            u.sp.set_output_names(names.into());
        }
        ctx.arena.get_mut(u_id).set_children(new_children);
        Ok(())
    }

    // go: PlanBuilder.buildSetOpr L1
    pub fn build_set_opr(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        set_opr: &'ast ast::SetOprStmt,
    ) -> Result<PlanId, Error> {
        self.build_set_opr_parts(
            ctx,
            &set_opr.select_list,
            set_opr.with.as_ref(),
            set_opr.order_by.as_deref(),
            set_opr.limit.as_deref(),
        )
    }

    // glue: lifetime-safe helper for recursive SetOprSelectList without synthesizing a temporary SetOprStmt
    fn build_set_opr_parts(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        select_list: &'ast ast::SetOprSelectList,
        with: Option<&'ast Arc<ast::WithClause>>,
        order_by: Option<&'ast ast::OrderByClause>,
        limit: Option<&'ast ast::Limit>,
    ) -> Result<PlanId, Error> {
        let saved_outer_ctes_len = self.outer_ctes.len();
        if let Some(w) = with
            && let Err(e) = self.build_with(ctx, w)
        {
            self.outer_ctes.truncate(saved_outer_ctes_len);
            return Err(e);
        }
        let res = self.build_set_opr_parts_body(ctx, select_list, order_by, limit);
        self.outer_ctes.truncate(saved_outer_ctes_len);
        res
    }

    // go-part: PlanBuilder.buildSetOpr
    fn build_set_opr_parts_body(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        select_list: &'ast ast::SetOprSelectList,
        order_by: Option<&'ast ast::OrderByClause>,
        limit: Option<&'ast ast::Limit>,
    ) -> Result<PlanId, Error> {
        self.build_set_opr_selects(ctx, &select_list.selects, order_by, limit)
    }

    // go-part: PlanBuilder.buildSetOpr
    fn build_set_opr_selects(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        selects: &'ast [ast::SetOprNode],
        order_by: Option<&'ast ast::OrderByClause>,
        limit: Option<&'ast ast::Limit>,
    ) -> Result<PlanId, Error> {
        // Because INTERSECT has higher precedence than UNION and EXCEPT. We build it first.
        let mut select_plans: Vec<PlanId> = Vec::with_capacity(selects.len());
        let mut after_set_oprs: Vec<Option<ast::SetOprType>> = Vec::with_capacity(selects.len());
        let mut i = 0;
        while i < selects.len() {
            let mut intersects: Vec<&'ast ast::SetOprNode> = vec![&selects[i]];
            while i + 1 < selects.len() {
                let mut break_iteration = false;
                match &selects[i + 1] {
                    ast::SetOprNode::Select(x) => {
                        if !matches!(
                            x.after_set_operator,
                            Some(ast::SetOprType::Intersect | ast::SetOprType::IntersectAll)
                        ) {
                            break_iteration = true;
                        }
                    }
                    ast::SetOprNode::List(x) => {
                        if !matches!(
                            x.after_set_operator,
                            Some(ast::SetOprType::Intersect | ast::SetOprType::IntersectAll)
                        ) {
                            break_iteration = true;
                        }
                        if x.limit.is_some() || x.order_by.is_some() {
                            // when SetOprSelectList's limit and order-by is not nil, it means itself is converted from
                            // an independent ast.SetOprStmt in parser, its data should be evaluated first, and ordered
                            // by given items and conduct a limit on it, then it can only be integrated with other brothers.
                            break_iteration = true;
                        }
                    }
                    ast::SetOprNode::Unported(_) => {
                        return Err(Error::plain("internal: unported SetOprNode"));
                    }
                }
                if break_iteration {
                    break;
                }
                intersects.push(&selects[i + 1]);
                i += 1;
            }
            let (select_plan, after_set_opr) = self.build_intersect(ctx, &intersects)?;
            select_plans.push(select_plan);
            after_set_oprs.push(after_set_opr);
            i += 1;
        }
        let mut set_opr_plan = self.build_except(ctx, &select_plans, &after_set_oprs)?;

        let old_len = schema_of(&ctx.arena, set_opr_plan).len();

        for _ in 0..selects.len() {
            self.handle_helper.pop_map();
        }
        self.handle_helper.push_map(None);

        if let Some(ob) = order_by {
            set_opr_plan = self.build_sort(ctx, set_opr_plan, &ob.items, None, None)?;
        }

        if let Some(lim) = limit {
            set_opr_plan = self.build_limit(ctx, set_opr_plan, lim)?;
        }

        // Fix issue #8189: if there are extra expressions generated from `ORDER BY` clause,
        // generate a `Projection` to remove them.
        if old_len != schema_of(&ctx.arena, set_opr_plan).len() {
            let src_cols = schema_of(&ctx.arena, set_opr_plan).columns[..old_len].to_vec();
            let src_names = names_of(&ctx.arena, set_opr_plan)[..old_len].to_vec();
            let exprs = column2_exprs(&src_cols);
            let mut new_cols = Vec::with_capacity(old_len);
            for c in &src_cols {
                let mut cloned = (**c).clone();
                cloned.unique_id = ctx.vars.alloc_plan_column_id();
                new_cols.push(Arc::new(cloned));
            }
            let mut proj = LogicalProjection::init(exprs, ctx, self.get_select_offset());
            proj.set_children(vec![set_opr_plan]);
            proj.sp.set_output_names(src_names.into());
            proj.sp.set_schema(Some(new_schema(new_cols)));
            return Ok(ctx.arena.alloc(Box::new(proj)));
        }
        Ok(set_opr_plan)
    }

    // go: PlanBuilder.buildSemiJoinForSetOperator L1 [M-PLAN, M-CTX]
    fn build_semi_join_for_set_operator(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        left_origin_plan: PlanId,
        right_plan: PlanId,
        join_type: JoinType,
    ) -> Result<PlanId, Error> {
        let left_len = schema_of(&ctx.arena, left_origin_plan).len();
        let left_plan = self.build_distinct(ctx, left_origin_plan, left_len)?;

        let left_schema = schema_of(&ctx.arena, left_plan).clone_schema();
        let left_names = names_of(&ctx.arena, left_plan).to_vec();
        let right_cols = schema_of(&ctx.arena, right_plan).columns.clone();

        let mut join_plan = LogicalJoin::init(ctx, self.get_select_offset());
        join_plan.join_type = join_type;
        join_plan.set_children(vec![left_plan, right_plan]);
        join_plan.sp.set_schema(Some(left_schema.clone_schema()));
        join_plan.sp.set_output_names(left_names.into());

        for (j, right_col) in right_cols.iter().enumerate() {
            let left_col = &left_schema.columns[j];
            let eq_cond = tidb_expression::scalar_function::new_function(
                ctx.expr_ctx.as_ref(),
                tidb_expression::scalar_function::ast_func::NullEQ,
                new_field_type(tidb_base::mysql::TypeTiny),
                vec![
                    tidb_expression::Expr::Column((**left_col).clone()).into_ref(),
                    tidb_expression::Expr::Column((**right_col).clone()).into_ref(),
                ],
            )?;
            let args_are_cols = eq_cond.as_scalar_function().is_some_and(|sf| {
                sf.get_args().len() == 2
                    && matches!(&*sf.get_args()[0], tidb_expression::Expr::Column(_))
                    && matches!(&*sf.get_args()[1], tidb_expression::Expr::Column(_))
            });
            if left_col.ret_type.get_type() != right_col.ret_type.get_type() || !args_are_cols {
                join_plan.other_conditions.push(eq_cond);
            } else {
                join_plan.equal_conditions.push(eq_cond);
            }
        }
        Ok(ctx.arena.alloc(Box::new(join_plan)))
    }

    /// buildIntersect builds the set operator for 'intersect'. It is called before buildExcept
    /// and buildUnion because of its higher precedence.
    // go: PlanBuilder.buildIntersect L1 [M-PLAN, M-CTX]
    fn build_intersect(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        selects: &[&'ast ast::SetOprNode],
    ) -> Result<(PlanId, Option<ast::SetOprType>), Error> {
        let (mut left_plan, after_set_operator) = match selects[0] {
            ast::SetOprNode::Select(x) => (self.build_select(ctx, x)?, x.after_set_operator),
            ast::SetOprNode::List(x) => (
                self.build_set_opr_parts(
                    ctx,
                    x,
                    x.with.as_ref(),
                    x.order_by.as_deref(),
                    x.limit.as_deref(),
                )?,
                x.after_set_operator,
            ),
            ast::SetOprNode::Unported(_) => {
                return Err(Error::plain("internal: unported SetOprNode"));
            }
        };
        if selects.len() == 1 {
            return Ok((left_plan, after_set_operator));
        }

        let column_nums = schema_of(&ctx.arena, left_plan).len();
        for node in &selects[1..] {
            let right_plan = match node {
                ast::SetOprNode::Select(x) => {
                    if x.after_set_operator == Some(ast::SetOprType::IntersectAll) {
                        return Err(Error::plain("TiDB do not support intersect all"));
                    }
                    self.build_select(ctx, x)?
                }
                ast::SetOprNode::List(x) => {
                    if x.after_set_operator == Some(ast::SetOprType::IntersectAll) {
                        return Err(Error::plain("TiDB do not support intersect all"));
                    }
                    self.build_set_opr_parts(
                        ctx,
                        x,
                        x.with.as_ref(),
                        x.order_by.as_deref(),
                        x.limit.as_deref(),
                    )?
                }
                ast::SetOprNode::Unported(_) => {
                    return Err(Error::plain("internal: unported SetOprNode"));
                }
            };
            if schema_of(&ctx.arena, right_plan).len() != column_nums {
                return Err(
                    tidb_base::dbterror::plannererrors::ErrWrongNumberOfColumnsInSelect
                        .gen_with_stack_by_args(go_args![]),
                );
            }
            left_plan = self.build_semi_join_for_set_operator(
                ctx,
                left_plan,
                right_plan,
                JoinType::SemiJoin,
            )?;
        }
        Ok((left_plan, after_set_operator))
    }

    /// buildExcept builds the set operators for 'except', calling buildUnion at the same time
    /// because UNION and EXCEPT have the same precedence.
    // go: PlanBuilder.buildExcept L1 [M-PLAN, M-CTX]
    fn build_except(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        selects: &[PlanId],
        after_set_opts: &[Option<ast::SetOprType>],
    ) -> Result<PlanId, Error> {
        let mut union_plans: Vec<PlanId> = vec![selects[0]];
        let mut tmp_after_set_opts: Vec<Option<ast::SetOprType>> = vec![None];
        let column_nums = schema_of(&ctx.arena, selects[0]).len();
        for i in 1..selects.len() {
            let right_plan = selects[i];
            if schema_of(&ctx.arena, right_plan).len() != column_nums {
                return Err(
                    tidb_base::dbterror::plannererrors::ErrWrongNumberOfColumnsInSelect
                        .gen_with_stack_by_args(go_args![]),
                );
            }
            if after_set_opts[i] == Some(ast::SetOprType::Except) {
                let left_plan = self.build_union(ctx, &union_plans, &tmp_after_set_opts)?;
                let left_plan = self.build_semi_join_for_set_operator(
                    ctx,
                    left_plan,
                    right_plan,
                    JoinType::AntiSemiJoin,
                )?;
                union_plans = vec![left_plan];
                tmp_after_set_opts = vec![None];
            } else if after_set_opts[i] == Some(ast::SetOprType::ExceptAll) {
                return Err(Error::plain("TiDB do not support except all"));
            } else {
                union_plans.push(right_plan);
                tmp_after_set_opts.push(after_set_opts[i]);
            }
        }
        self.build_union(ctx, &union_plans, &tmp_after_set_opts)
    }

    // go: PlanBuilder.buildUnion L1 [M-PLAN, M-CTX]
    fn build_union(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        selects: &[PlanId],
        after_set_opts: &[Option<ast::SetOprType>],
    ) -> Result<PlanId, Error> {
        if selects.len() == 1 {
            return Ok(selects[0]);
        }
        let (distinct_select_plans, mut all_select_plans) =
            self.divide_union_select_plans(ctx, selects, after_set_opts)?;
        let mut union_distinct_plan = self.build_union_all(ctx, &distinct_select_plans)?;
        if let Some(ud) = union_distinct_plan {
            let ud_len = schema_of(&ctx.arena, ud).len();
            let ud = self.build_distinct(ctx, ud, ud_len)?;
            union_distinct_plan = Some(ud);
            if !all_select_plans.is_empty() {
                // Can't change the statements order in order to get the correct column info.
                all_select_plans.insert(0, ud);
            }
        }
        let union_all_plan = self.build_union_all(ctx, &all_select_plans)?;
        Ok(union_all_plan
            .or(union_distinct_plan)
            .expect("selects.len() > 1 guarantees a union plan"))
    }

    /// divideUnionSelectPlans divides result plans into "union-distinct" and "union-all" parts.
    /// "Mixed UNION types are treated such that a DISTINCT union overrides any ALL union to its left."
    // go: PlanBuilder.divideUnionSelectPlans L1
    fn divide_union_select_plans(
        &self,
        ctx: &PlanCtx<'_>,
        selects: &[PlanId],
        set_opr_types: &[Option<ast::SetOprType>],
    ) -> Result<(Vec<PlanId>, Vec<PlanId>), Error> {
        let mut first_union_all_idx = 0usize;
        let column_nums = schema_of(&ctx.arena, selects[0]).len();
        for i in (1..selects.len()).rev() {
            if first_union_all_idx == 0 && set_opr_types[i] != Some(ast::SetOprType::UnionAll) {
                first_union_all_idx = i + 1;
            }
            if schema_of(&ctx.arena, selects[i]).len() != column_nums {
                return Err(
                    tidb_base::dbterror::plannererrors::ErrWrongNumberOfColumnsInSelect
                        .gen_with_stack_by_args(go_args![]),
                );
            }
        }
        Ok((
            selects[..first_union_all_idx].to_vec(),
            selects[first_union_all_idx..].to_vec(),
        ))
    }

    // go: PlanBuilder.buildUnionAll L1 [M-PLAN, M-CTX]
    fn build_union_all(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        sub_plans: &[PlanId],
    ) -> Result<Option<PlanId>, Error> {
        if sub_plans.is_empty() {
            return Ok(None);
        }
        let mut u = crate::logicalop::LogicalUnionAll::init(ctx, self.get_select_offset());
        u.set_children(sub_plans.to_vec());
        let u_id = ctx.arena.alloc(Box::new(u));
        self.build_projection4_union(ctx, u_id)?;
        Ok(Some(u_id))
    }

    // go: PlanBuilder.buildSort L1 [M-CTX]
    pub fn build_sort(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        p: PlanId,
        by_items: &'ast [ast::ByItem],
        agg_mapper: Option<&AggMapper<'_>>,
        window_mapper: Option<&WindowMapper<'_>>,
    ) -> Result<PlanId, Error> {
        self.build_sort_with_check(ctx, p, by_items, agg_mapper, window_mapper, None, 0, false)
    }

    // go: PlanBuilder.buildSortWithCheck L1 [M-CTX]
    #[allow(clippy::too_many_arguments)]
    pub fn build_sort_with_check(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        p: PlanId,
        by_items: &'ast [ast::ByItem],
        agg_mapper: Option<&AggMapper<'_>>,
        window_mapper: Option<&WindowMapper<'_>>,
        proj_exprs: Option<&[ExprRef]>,
        old_len: usize,
        has_distinct: bool,
    ) -> Result<PlanId, Error> {
        let origin_col_priv = self.check_col_priv;
        self.check_col_priv = CheckSelectColumnPrivOption::ReportColumnErrOption;
        let res = self.build_sort_inner(
            ctx,
            p,
            by_items,
            agg_mapper,
            window_mapper,
            proj_exprs,
            old_len,
            has_distinct,
        );
        self.check_col_priv = origin_col_priv;
        res
    }

    // go-part: PlanBuilder.buildSortWithCheck
    #[allow(clippy::too_many_arguments)]
    fn build_sort_inner(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        mut p: PlanId,
        by_items: &'ast [ast::ByItem],
        agg_mapper: Option<&AggMapper<'_>>,
        window_mapper: Option<&WindowMapper<'_>>,
        proj_exprs: Option<&[ExprRef]>,
        old_len: usize,
        has_distinct: bool,
    ) -> Result<PlanId, Error> {
        self.cur_clause = if ctx.arena.get(p).kind() == LogicalKind::UnionAll {
            ClauseCode::GlobalOrderByClause
        } else {
            ClauseCode::OrderByClause
        };
        let mut sort = LogicalSort::init(Vec::new(), ctx, self.get_select_offset());
        let mut exprs: Vec<ByItems> = Vec::with_capacity(by_items.len());
        for (i, item) in by_items.iter().enumerate() {
            let new_expr = ItemTransformer.accept(&item.expr);
            let item_expr = match &new_expr {
                Some(e) => VisitExpr::Local(e),
                None => VisitExpr::Ast(&item.expr),
            };
            let (it, np) = self.rewrite_with_preprocess_in_plan(
                ctx,
                item_expr,
                p,
                agg_mapper,
                window_mapper,
                None,
                true,
            )?;
            let it = it.expect("asScalar rewrite returns an expression");
            // for case: select a+1, b, sum(b) from t group by a+1, b with rollup order by a+1.
            // currently, we fail to resolve (a+1) in order-by to projection item (a+1), and adding
            // another a' in the select fields instead, leading finally resolved expr is a'+1 here.
            //
            // Anyway, a and a' has the same column unique id, so we can do the replacement work like
            // we did in build projection phase.
            let it = self.replace_grouping_func(ctx, np, it);

            // check whether ORDER BY items show up in SELECT DISTINCT fields, see #12442
            if has_distinct && let Some(orig) = proj_exprs {
                self.check_order_by_in_distinct(ctx, item, i, &it, p, orig, old_len)?;
            }

            p = np;
            exprs.push(ByItems {
                expr: it,
                desc: item.desc,
            });
        }
        sort.by_items = exprs;
        sort.set_children(vec![p]);
        Ok(ctx.arena.alloc(Box::new(sort)))
    }

    // go: PlanBuilder.buildLimit L1 [M-CTX]
    pub fn build_limit(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        src: PlanId,
        limit: &ast::Limit,
    ) -> Result<PlanId, Error> {
        self.opt_flag |= FlagPushDownTopN;
        // flag it if cte contain limit
        if self.building_cte
            && let Some(cur) = self.outer_ctes.last_mut()
        {
            cur.contain_recursive_forbidden_operator = true;
        }
        // flag it if cte contain limit (no CTE is being built, D09.5)
        let (mut count, offset) = extract_limit_count_offset(
            &*ctx.expr_ctx,
            limit,
            ctx.vars.stmt_ctx().in_prepared_plan_building,
        )?;

        if count > u64::MAX - offset {
            count = u64::MAX - offset;
        }
        if offset + count == 0 {
            let mut table_dual = LogicalTableDual::init(ctx, self.get_select_offset());
            table_dual.row_count = 0;
            table_dual
                .sp
                .set_schema(Some(schema_of(&ctx.arena, src).clone_schema()));
            table_dual
                .sp
                .set_output_names(names_of(&ctx.arena, src).clone());
            return Ok(ctx.arena.alloc(Box::new(table_dual)));
        }
        let mut li = LogicalLimit::init(offset, count, ctx, self.get_select_offset());
        if let Some(hint) = self.table_hints() {
            li.prefer_limit_to_cop = hint.prefer_limit_to_cop;
        }
        li.set_children(vec![src]);
        Ok(ctx.arena.alloc(Box::new(li)))
    }
}

/// A result set node to build: Go's `ast.ResultSetNode` interface, whose `*ast.Join` the
/// Rust AST holds outside the enum in a FROM clause (`TableRefsClause.TableRefs`).
#[derive(Clone, Copy, Debug)]
pub enum ResultSetRef<'a> {
    /// A `*ast.Join`.
    Join(&'a ast::Join),
    /// Another node.
    Node(&'a ast::ResultSetNode),
}

/// userVarTypeProcessor.
struct UserVarTypeProcessor<'m, 'k> {
    plan: PlanId,
    mapper: Option<&'m AggMapper<'k>>,
}

impl UserVarTypeProcessor<'_, '_> {
    /// `Accept` with this visitor: `Enter`, the children unless skipped, `Leave`.
    // glue: ast.Node.Accept (the Rust AST has no visitor, D02.2)
    fn accept<'ast>(
        &mut self,
        b: &mut PlanBuilder<'ast>,
        ctx: &mut PlanCtx<'_>,
        e: VisitExpr<'_, 'ast>,
    ) -> Result<(), Error> {
        if !self.enter(b, ctx, e)? {
            match e {
                VisitExpr::Ast(a) => {
                    for c in expr_children(a) {
                        self.accept(b, ctx, VisitExpr::Ast(c))?;
                    }
                }
                VisitExpr::Local(l) => {
                    for c in expr_children(l) {
                        self.accept(b, ctx, VisitExpr::Local(c))?;
                    }
                }
            }
        }
        let _ = self.leave();
        Ok(())
    }

    /// Returns whether to skip the children; Go's `p.err` is the `Result`.
    // go: userVarTypeProcessor.Enter L1
    fn enter<'ast>(
        &mut self,
        b: &mut PlanBuilder<'ast>,
        ctx: &mut PlanCtx<'_>,
        e: VisitExpr<'_, 'ast>,
    ) -> Result<bool, Error> {
        let Expr::Variable(v) = e.as_expr() else {
            return Ok(false);
        };
        if v.is_system || v.value.is_none() {
            return Ok(true);
        }
        let (_, new_plan) = b.rewrite_in_plan(ctx, e, self.plan, self.mapper, true)?;
        self.plan = new_plan;
        Ok(true)
    }

    /// `return in, p.err == nil`: an error has already returned from `enter`.
    // go: userVarTypeProcessor.Leave L1
    fn leave(&self) -> bool {
        true
    }
}

/// itemTransformer transforms ParamMarkerExpr to PositionExpr in the context of ByItem.
/// Its `Leave` returns false, which stops the walk below the root, so Go replaces only a
/// top-level `?` (`ORDER BY ?`).
struct ItemTransformer;

impl ItemTransformer {
    /// `item.Expr.Accept(transformer)`: the node that replaces the item's expression (the
    /// `PositionExpr` of a top-level `?`), or `None` when it stays as it is. Go writes the
    /// result back into `item.Expr`; the Rust AST is shared and immutable, so the caller
    /// rewrites the returned node instead (D02.2 spec §3).
    // glue: ast.Node.Accept (the Rust AST has no visitor, D02.2)
    fn accept(&self, e: &Expr) -> Option<Expr> {
        let new_node = self.enter(e);
        let _ = self.leave();
        new_node
    }

    // go: itemTransformer.Enter L2 (returns the new node instead of replacing it in the AST)
    fn enter(&self, in_node: &Expr) -> Option<Expr> {
        if let Expr::ParamMarker(n) = in_node {
            let new_node = construct_position_expr(n);
            return Some(Expr::Position(Box::new(new_node)));
        }
        None
    }

    // go: itemTransformer.Leave L1
    fn leave(&self) -> bool {
        false
    }
}

/// aggOrderByResolver is currently resolving expressions of order by clause
/// in aggregate function GROUP_CONCAT.
struct AggOrderByResolver<'c, 'a> {
    ctx: &'c dyn BuildContext,
    in_execute: bool,
    args: &'a [Expr],
    expr_depth: usize,
}

impl<'a> AggOrderByResolver<'_, 'a> {
    /// Walk `expr` with this resolver and return the resolved expression (`retExpr`).
    // glue: ast.Node.Accept for aggOrderByResolver (the Rust AST is immutable)
    fn resolve(&mut self, expr: &'a Expr) -> Result<&'a Expr, Error> {
        self.expr_depth = 0;
        self.accept(expr)
    }

    /// Only a top-level PositionExpr / ParamMarker is replaced; the results of the child
    /// expressions are not used (Go's aggOrderByResolver only transforms a top-level
    /// ParamMarkerExpr or PositionExpr). A `?` that `Enter` replaces skips its children and
    /// goes to `Leave` as the new PositionExpr.
    // glue: recursive AST walk helper for aggOrderByResolver.resolve (immutable AST)
    fn accept(&mut self, expr: &'a Expr) -> Result<&'a Expr, Error> {
        if let Some(new_node) = self.enter(expr) {
            return self.leave_position(&new_node, expr);
        }
        for c in expr_children(expr) {
            let _ = self.accept(c)?;
        }
        self.leave(expr)
    }

    // go: aggOrderByResolver.Enter L2 (returns the new PositionExpr, whose Leave the walk calls, instead of replacing the node)
    fn enter(&mut self, in_node: &'a Expr) -> Option<ast::PositionExpr> {
        self.expr_depth += 1;
        if let Expr::ParamMarker(n) = in_node
            && self.expr_depth == 1
        {
            let (_, is_null, is_expected_type) =
                get_uint_from_node(self.ctx, in_node, false, self.in_execute);
            // For constant uint expression in top level, it should be treated as position expression.
            if !is_null && is_expected_type {
                return Some(construct_position_expr(n));
            }
        }
        None
    }

    // go: aggOrderByResolver.Leave L1
    fn leave(&mut self, in_node: &'a Expr) -> Result<&'a Expr, Error> {
        if let Expr::Position(v) = in_node {
            return self.leave_position(v, in_node);
        }
        Ok(in_node)
    }

    /// The `*ast.PositionExpr` arm of `Leave`. `in_node` is what the walk returns when the
    /// position does not resolve: the parser's PositionExpr, or the `?` a PositionExpr was
    /// built from, whose rewrite gives the same NULL constant as Go's PositionExpr
    /// (`positionToScalarFunc` leaves the marker's constant on the stack when it is NULL).
    // go-part: aggOrderByResolver.Leave
    fn leave_position(
        &mut self,
        v: &ast::PositionExpr,
        in_node: &'a Expr,
    ) -> Result<&'a Expr, Error> {
        let (pos, is_null) = pos_from_position_expr(self.ctx, v)?;
        if is_null {
            return Ok(in_node);
        }
        if pos < 1 || pos as usize > self.args.len() {
            let mut err_pos = pos.to_string();
            if v.p.is_some() {
                err_pos = "?".to_owned();
            }
            return Err(ErrUnknownColumn.fast_gen_by_args(go_args![err_pos, "order clause"]));
        }
        Ok(&self.args[pos as usize - 1])
    }
}

/// Walk `expr` with an [`AggregateFuncExtractor`].
// glue: ast.Node.Accept for AggregateFuncExtractor (the Rust AST has no visitor, D02.2)
fn accept_agg_extractor<'a>(extractor: &mut AggregateFuncExtractor<'a>, expr: &'a Expr) {
    if !extractor.enter(expr) {
        for c in expr_children(expr) {
            accept_agg_extractor(extractor, c);
        }
        match expr {
            Expr::Aggregate(a) => {
                if let Some(o) = &a.order {
                    for item in &o.items {
                        accept_agg_extractor(extractor, &item.expr);
                    }
                }
            }
            Expr::Window(w) => {
                if let Some(pb) = &w.spec.partition_by {
                    for item in &pb.items {
                        accept_agg_extractor(extractor, &item.expr);
                    }
                }
                if let Some(ob) = &w.spec.order_by {
                    for item in &ob.items {
                        accept_agg_extractor(extractor, &item.expr);
                    }
                }
                if let Some(fr) = &w.spec.frame {
                    if let Some(e) = &fr.extent.start.expr {
                        accept_agg_extractor(extractor, e);
                    }
                    if let Some(e) = &fr.extent.end.expr {
                        accept_agg_extractor(extractor, e);
                    }
                }
            }
            _ => {}
        }
    }
    let _ = extractor.leave(expr);
}

impl<'ast> PlanBuilder<'ast> {
    /// buildExpand builds the ROLLUP Expand operator (and the projection below it that makes
    /// every group-by item a column); returns the Expand and the new group-by items.
    // go: PlanBuilder.buildExpand L2 (the grouping mode follows the distinct grouping-set count, ruling R98)
    pub fn build_expand(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        p: PlanId,
        gby_items: Vec<ExprRef>,
    ) -> Result<(PlanId, Vec<ExprRef>), Error> {
        let ectx = ctx.eval_ctx();
        self.opt_flag |= FlagResolveExpand;

        // Rollup syntax require expand OP to do the data expansion, different data replica supply the different grouping layout.
        let (distinct_gby_exprs, gby_exprs_ref_pos) = deduplicate_gby_expression(&gby_items);
        // build another projection below.
        let p_schema = schema_of(&ctx.arena, p).clone_schema();
        let mut proj = LogicalProjection::init(
            Vec::with_capacity(p_schema.len() + distinct_gby_exprs.len()),
            ctx,
            self.get_select_offset(),
        );
        // project: child's output and distinct GbyExprs in advance. (make every group-by item to be a column)
        let mut proj_schema = p_schema.clone_schema();
        let mut names: NameSlice = names_of(&ctx.arena, p).clone();
        for col in &proj_schema.columns {
            proj.exprs
                .push(PExpr::Column(Column::clone(col)).into_ref());
        }
        let mut distinct_gby_col_names: NameSlice =
            NameSlice::with_capacity(distinct_gby_exprs.len());
        let mut distinct_gby_cols: Vec<Arc<Column>> = Vec::with_capacity(distinct_gby_exprs.len());
        for expr in &distinct_gby_exprs {
            // distinct group expr has been resolved in resolveGby.
            proj.exprs.push(Arc::clone(expr));

            // add the newly appended names.
            let name = if let Some(c) = expr.as_column() {
                let idx = p_schema.column_index(c);
                build_expand_field_name(&*ectx, expr, Some(&names[idx as usize]), "")
            } else {
                build_expand_field_name(&*ectx, expr, None, "")
            };
            let name = Arc::new(name);
            names.push(Arc::clone(&name));
            distinct_gby_col_names.push(name);

            // since we will change the nullability of source col, proj it with a new col id.
            let col = Arc::new(Column {
                unique_id: ctx.vars.alloc_plan_column_id(),
                // clone it rather than using it directly,
                ret_type: Arc::new(expr.get_type(&*ectx).into_owned()),
                ..Column::default()
            });

            proj_schema.append([Arc::clone(&col)]);
            distinct_gby_cols.push(col);
        }
        let mut new_gby_items = restore_gby_expression(&distinct_gby_cols, &gby_exprs_ref_pos);

        // build expand.
        let mut rollup_grouping_sets = rollup_grouping_sets(&new_gby_items);
        // eg: <a,b,c> with rollup => {},{a},{a,b},{a,b,c}
        // for every grouping set above, we should individually set those not-needed grouping-set col as null value.
        let mut expand_schema = proj_schema.clone_schema();
        adjust_nullability_from_grouping_sets(&rollup_grouping_sets, &mut expand_schema);
        // Go aliasing (M-FT): grouping_sets.go:506 clears NotNullFlag on the *FieldType that the
        // Proj4Expand schema, DistinctGroupByCol, RollupGroupingSets and newGbyItems share
        // with the Expand schema; copy the cleared flags to them by UniqueID (D09.4 spec §5).
        let cleared: HashMap<i64, Arc<FieldType>> = expand_schema
            .columns
            .iter()
            .zip(&proj_schema.columns)
            .filter(|(e, p)| e.ret_type.get_flag() != p.ret_type.get_flag())
            .map(|(e, _)| (e.unique_id, Arc::clone(&e.ret_type)))
            .collect();
        if !cleared.is_empty() {
            for col in proj_schema
                .columns
                .iter_mut()
                .chain(distinct_gby_cols.iter_mut())
            {
                if let Some(tp) = cleared.get(&col.unique_id) {
                    Arc::make_mut(col).ret_type = Arc::clone(tp);
                }
            }
            new_gby_items = restore_gby_expression(&distinct_gby_cols, &gby_exprs_ref_pos);
            rollup_grouping_sets = self::rollup_grouping_sets(&new_gby_items);
        }
        proj.sp.set_schema(Some(proj_schema));
        proj.set_children(vec![p]);
        proj.proj4_expand = true;
        let proj_id = ctx.arena.alloc(Box::new(proj));

        let mut expand = LogicalExpand::init(
            rollup_grouping_sets,
            distinct_gby_cols,
            distinct_gby_col_names,
            // for resolving grouping function args.
            distinct_gby_exprs,
            ctx,
            self.get_select_offset(),
        );

        (
            expand.distinct_size,
            expand.rollup_grouping_ids,
            expand.rollup_id2_gids,
        ) = expand.rollup_grouping_sets.distinct_size();
        // if we want to use bitAnd for the quick computation of grouping function, then the maximum capacity of num of grouping is about 64.
        // Ruling R98 (owner decision, #412, D09.4 spec §9.1 item 1): Go switches to the numeric-set
        // mode on `len(RollupGroupingSets) > 64` (logical_plan_builder.go:205-208) while
        // `DistinctSize` fills `RollupGroupingIDs` only for more than 64 distinct grouping sets,
        // so 64+ items with at most 64 distinct sets panic in `GenLevelProjections` (1105). Both
        // use the distinct count here, computed first.
        expand.grouping_mode = GROUPING_MODE_BIT_AND;
        if expand.distinct_size > 64 {
            expand.grouping_mode = GROUPING_MODE_NUMERIC_SET;
        }
        let has_duplicate_grouping_set =
            expand.rollup_grouping_sets.0.len() as isize != expand.distinct_size;
        // append the generated column for logical Expand.
        let mut tp = new_field_type(TypeLonglong);
        tp.set_flag(UnsignedFlag | NotNullFlag);
        let tp = Arc::new(tp);
        let gid = Arc::new(Column {
            unique_id: ctx.vars.alloc_plan_column_id(),
            ret_type: Arc::clone(&tp),
            orig_name: "gid".to_owned(),
            ..Column::default()
        });
        expand.gid = Some(Arc::clone(&gid));
        expand_schema.append([Arc::clone(&gid)]);
        expand.extra_grouping_col_names.push(gid.orig_name.clone());
        let gid_expr = PExpr::Column(Column::clone(&gid)).into_ref();
        names.push(Arc::new(build_expand_field_name(
            &*ectx, &gid_expr, None, "gid_",
        )));
        expand.gid_name = names.last().cloned();
        if has_duplicate_grouping_set {
            // the last two col of the schema should be gid & gpos
            let gpos = Arc::new(Column {
                unique_id: ctx.vars.alloc_plan_column_id(),
                ret_type: Arc::new(FieldType::clone(&tp)),
                orig_name: "gpos".to_owned(),
                ..Column::default()
            });
            expand.gpos = Some(Arc::clone(&gpos));
            expand_schema.append([Arc::clone(&gpos)]);
            expand.extra_grouping_col_names.push(gpos.orig_name.clone());
            let gpos_expr = PExpr::Column(Column::clone(&gpos)).into_ref();
            names.push(Arc::new(build_expand_field_name(
                &*ectx, &gpos_expr, None, "gpos_",
            )));
            expand.gpos_name = names.last().cloned();
        }
        expand.set_children(vec![proj_id]);
        expand.sp.set_schema(Some(expand_schema));
        expand.sp.set_output_names(names);
        let expand_id = ctx.arena.alloc(Box::new(expand));

        // register current rollup Expand operator in current select block.
        self.current_block_expand = Some(expand_id);

        // defer generating level-projection as last logical optimization rule.
        Ok((expand_id, new_gby_items))
    }

    /// replaceGroupingFunc resolves the grouping set columns (and `GROUPING()`) of the current
    /// block's Expand in an expression built above it.
    // go: PlanBuilder.replaceGroupingFunc L1 [M-PLAN]
    ///
    /// `p` is the plan `expr` was resolved against (glue, see
    /// `cache_hash_codes_of_shared_columns`).
    pub fn replace_grouping_func(&self, ctx: &PlanCtx<'_>, p: PlanId, expr: ExprRef) -> ExprRef {
        // current block doesn't have an expand OP, just return it.
        let Some(expand_id) = self.current_block_expand else {
            return expr;
        };
        cache_hash_codes_of_shared_columns(ctx, p, &expr);
        let expand = ctx
            .arena
            .downcast_ref::<LogicalExpand>(expand_id)
            .expect("currentBlockExpand is a LogicalExpand");
        // curExpand can supply the DistinctGbyExprs and gid col.
        let mut traverse_action = ResolveGroupingTraverseAction {
            current_block_expand: expand,
        };
        expr.traverse(&mut traverse_action)
    }

    /// implicitProjectGroupingSetCols appends the grouping set columns, gid and gpos of the
    /// current block's Expand to a projection being built.
    // go: PlanBuilder.implicitProjectGroupingSetCols L1 [M-PLAN]
    pub fn implicit_project_grouping_set_cols(
        &self,
        ctx: &PlanCtx<'_>,
        proj_schema: &mut Schema,
        proj_names: &mut NameSlice,
        proj_exprs: &mut Vec<ExprRef>,
    ) {
        let Some(expand_id) = self.current_block_expand else {
            return;
        };
        let expand = ctx
            .arena
            .downcast_ref::<LogicalExpand>(expand_id)
            .expect("currentBlockExpand is a LogicalExpand");
        let m: HashSet<i64> = proj_schema.columns.iter().map(|c| c.unique_id).collect();
        for (idx, g_col) in expand.distinct_group_by_col.iter().enumerate() {
            if m.contains(&g_col.unique_id) {
                // grouping col has been explicitly projected, not need to reserve it here for later order-by item (a+1)
                // like: select a+1, b from t group by a+1 order by a+1.
                continue;
            }
            // project the grouping col out implicitly here. If it's not used by later OP, it will be cleaned in column pruner.
            proj_schema.append([Arc::clone(g_col)]);
            proj_exprs.push(PExpr::Column(Column::clone(g_col)).into_ref());
            proj_names.push(Arc::clone(&expand.distinct_gby_col_names[idx]));
        }
        // project GID.
        let gid = expand.gid.as_ref().expect("Expand has a gid column");
        proj_schema.append([Arc::clone(gid)]);
        proj_exprs.push(PExpr::Column(Column::clone(gid)).into_ref());
        proj_names.push(Arc::clone(expand.gid_name.as_ref().expect("gid name")));
        // project GPos if any.
        if let Some(gpos) = &expand.gpos {
            proj_schema.append([Arc::clone(gpos)]);
            proj_exprs.push(PExpr::Column(Column::clone(gpos)).into_ref());
            proj_names.push(Arc::clone(expand.gpos_name.as_ref().expect("gpos name")));
        }
    }
}

impl<'ast> PlanBuilder<'ast> {
    /// buildAggregation builds a LogicalAggregation plan and returns the plan id and
    /// `aggIndexMap` (mapping input index in `agg_func_list` to deduplicated index in
    /// `plan4Agg.agg_funcs`).
    // go: PlanBuilder.buildAggregation L2 (ROLLUP Expand is Part C; immutable AST uses agg_col_replacements)
    #[allow(clippy::too_many_arguments)]
    pub fn build_aggregation(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        p: PlanId,
        agg_func_list: &[&'ast ast::AggregateFuncExpr],
        gby_items: Vec<ExprRef>,
        correlated_agg_map: Option<&HashMap<ByAddr<'ast, ast::AggregateFuncExpr>, usize>>,
        fields: &[SelectFieldW<'ast>],
        agg_col_replacements: &HashMap<ByAddr<'ast, ast::ColumnName>, usize>,
    ) -> Result<(PlanId, HashMap<usize, usize>), Error> {
        self.opt_flag |= FlagBuildKeyInfo;
        self.opt_flag |= FlagPushDownAgg;
        // We may apply aggregation eliminate optimization.
        // So we add the flagMaxMinEliminate to try to convert max/min to topn and flagPushDownTopN to handle the newly added topn operator.
        self.opt_flag |= FlagMaxMinEliminate;
        self.opt_flag |= FlagPushDownTopN;
        // when we eliminate the max and min we may add `is not null` filter.
        self.opt_flag |= FlagPredicatePushDown;
        self.opt_flag |= FlagEliminateAgg;
        self.opt_flag |= FlagEliminateProjection;
        // flag it if cte contain aggregation
        if self.building_cte
            && let Some(cur) = self.outer_ctes.last_mut()
        {
            cur.contain_recursive_forbidden_operator = true;
        }

        let origin_col_priv = self.check_col_priv;
        self.check_col_priv = CheckSelectColumnPrivOption::ReportColumnErrOption;
        let res = self.build_aggregation_inner(
            ctx,
            p,
            agg_func_list,
            gby_items,
            correlated_agg_map,
            fields,
            agg_col_replacements,
        );
        self.check_col_priv = origin_col_priv;
        res
    }

    // go-part: PlanBuilder.buildAggregation
    #[allow(clippy::too_many_arguments)]
    fn build_aggregation_inner(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        mut p: PlanId,
        agg_func_list: &[&'ast ast::AggregateFuncExpr],
        gby_items: Vec<ExprRef>,
        correlated_agg_map: Option<&HashMap<ByAddr<'ast, ast::AggregateFuncExpr>, usize>>,
        fields: &[SelectFieldW<'ast>],
        agg_col_replacements: &HashMap<ByAddr<'ast, ast::ColumnName>, usize>,
    ) -> Result<(PlanId, HashMap<usize, usize>), Error> {
        if ctx.vars.enable_skew_distinct_agg {
            self.opt_flag |= FlagSkewDistinctAgg;
        }
        // flag it if cte contain aggregation (no CTE is built yet, D09.5)
        let rollup_expand = ctx
            .arena
            .downcast_ref::<LogicalExpand>(p)
            .map(|expand| (expand.gid.clone(), expand.gpos.clone()));

        let mut plan4_agg = LogicalAggregation::init(
            Vec::with_capacity(agg_func_list.len()),
            Vec::new(),
            ctx,
            self.get_select_offset(),
        );
        if let Some(hintinfo) = self.table_hints() {
            plan4_agg.prefer_agg_type = hintinfo.prefer_agg_type;
            plan4_agg.prefer_agg_to_cop = hintinfo.prefer_agg_to_cop;
        }

        let p_schema_len = schema_of(&ctx.arena, p).len();
        let mut schema4_agg = new_schema(Vec::with_capacity(agg_func_list.len() + p_schema_len));
        let mut names: NameSlice = NameSlice::with_capacity(agg_func_list.len() + p_schema_len);
        // aggIdxMap maps the old index to new index after applying common aggregation functions elimination.
        let mut agg_index_map: HashMap<usize, usize> = HashMap::new();

        // Build local column-alias replacement lookup (`ByAddr<ColumnName> -> VisitExpr`) for
        // immutable AST rewriting inside aggregates (D09.4 spec §4.3).
        let col_repl_map: ColReplacements<'_, 'ast> = agg_col_replacements
            .iter()
            .filter_map(|(k, &idx)| fields.get(idx)?.visit_expr().map(|e| (*k, e)))
            .collect();
        let col_repl = (!col_repl_map.is_empty()).then_some(&col_repl_map);

        let mut all_aggs_first_row = true;
        let in_execute = ctx.vars.stmt_ctx().in_prepared_plan_building;
        for (i, agg_func) in agg_func_list.iter().enumerate() {
            let mut new_arg_list = Vec::with_capacity(agg_func.args.len());
            for arg in &agg_func.args {
                let (new_arg, np) = self.rewrite_with_preprocess_in_plan(
                    ctx,
                    VisitExpr::Ast(arg),
                    p,
                    None,
                    None,
                    col_repl,
                    true,
                )?;
                p = np;
                let new_arg = new_arg.expect("asScalar rewrite returns an expression");
                new_arg_list.push(new_arg);
            }
            let mut new_func =
                new_agg_func_desc(&*ctx.expr_ctx, &agg_func.f, new_arg_list, agg_func.distinct)?;
            if new_func.base.name != ast::funcs::AggFuncFirstRow {
                all_aggs_first_row = false;
            }
            if let Some(order) = &agg_func.order {
                let true_args = &agg_func.args[..agg_func.args.len().saturating_sub(1)]; // the last argument is SEPARATOR, remove it.
                let expr_ctx = Arc::clone(&ctx.expr_ctx);
                let mut resolver = AggOrderByResolver {
                    ctx: &*expr_ctx,
                    in_execute,
                    args: true_args,
                    expr_depth: 0,
                };
                for by_item in &order.items {
                    let ret_expr = resolver.resolve(&by_item.expr)?;
                    let (new_by_item, np) = self.rewrite_with_preprocess_in_plan(
                        ctx,
                        VisitExpr::Ast(ret_expr),
                        p,
                        None,
                        None,
                        col_repl,
                        true,
                    )?;
                    p = np;
                    let new_by_item = new_by_item.expect("asScalar rewrite returns an expression");
                    new_func.order_by_items.push(ByItems {
                        expr: new_by_item,
                        desc: by_item.desc,
                    });
                }
            }
            // combine identical aggregate functions
            let mut combined = false;
            {
                let eval_ctx = ctx.eval_ctx();
                for j in 0..i {
                    let old_idx = agg_index_map[&j];
                    if plan4_agg.agg_funcs[old_idx].equal(&*eval_ctx, &new_func) {
                        agg_index_map.insert(i, old_idx);
                        combined = true;
                        if correlated_agg_map
                            .is_some_and(|m| m.contains_key(&ByAddr::new(*agg_func)))
                        {
                            let prev_key = ByAddr::new(agg_func_list[j]);
                            let cor = Arc::clone(
                                self.correlated_agg_mapper
                                    .entry(prev_key)
                                    .or_insert_with(|| {
                                        Arc::new(CorrelatedColumn::new(
                                            (*schema4_agg.columns[old_idx]).clone(),
                                        ))
                                    }),
                            );
                            self.correlated_agg_mapper
                                .insert(ByAddr::new(*agg_func), cor);
                        }
                        break;
                    }
                }
            }
            // create new columns for aggregate functions which show up first
            if !combined {
                let position = plan4_agg.agg_funcs.len();
                agg_index_map.insert(i, position);
                let ret_tp = Arc::clone(&new_func.base.ret_tp);
                plan4_agg.agg_funcs.push(new_func);
                let column = Column {
                    unique_id: ctx.vars.alloc_plan_column_id(),
                    ret_type: ret_tp,
                    ..Column::default()
                };
                schema4_agg.append([Arc::new(column.clone())]);
                names.push(EmptyName.clone());
                if correlated_agg_map.is_some_and(|m| m.contains_key(&ByAddr::new(*agg_func))) {
                    self.correlated_agg_mapper.insert(
                        ByAddr::new(*agg_func),
                        Arc::new(CorrelatedColumn::new(column)),
                    );
                }
            }
        }
        let p_cols: Vec<Arc<Column>> = schema_of(&ctx.arena, p).columns.to_vec();
        let p_names: NameSlice = names_of(&ctx.arena, p).clone();
        for (i, col) in p_cols.iter().enumerate() {
            let new_func = new_agg_func_desc(
                &*ctx.expr_ctx,
                ast::funcs::AggFuncFirstRow,
                vec![PExpr::Column(Column::clone(col)).into_ref()],
                false,
            )?;
            let ret_tp = Arc::clone(&new_func.base.ret_tp);
            plan4_agg.agg_funcs.push(new_func);
            let mut new_col = Column::clone(col);
            new_col.ret_type = ret_tp;
            schema4_agg.append([Arc::new(new_col)]);
            names.push(Arc::clone(&p_names[i]));
        }
        // findJoinFullSchema walks through LogicalSelection wrappers and handles
        // both LogicalJoin and LogicalApply, so USING/NATURAL JOIN redundant columns
        // are included in the aggregate schema regardless of wrapping.
        if let Some((full_schema, full_names)) = find_join_full_schema(&ctx.arena, p) {
            let p_schema = schema_of(&ctx.arena, p);
            for (i, col) in full_schema.columns.iter().enumerate() {
                if p_schema.contains(col) {
                    continue;
                }
                let new_func = new_agg_func_desc(
                    &*ctx.expr_ctx,
                    ast::funcs::AggFuncFirstRow,
                    vec![PExpr::Column(Column::clone(col)).into_ref()],
                    false,
                )?;
                let ret_tp = Arc::clone(&new_func.base.ret_tp);
                plan4_agg.agg_funcs.push(new_func);
                let mut new_col = Column::clone(col);
                new_col.ret_type = ret_tp;
                schema4_agg.append([Arc::new(new_col)]);
                names.push(Arc::clone(&full_names[i]));
            }
        }
        let has_group_by = !gby_items.is_empty();
        for (i, agg_func) in plan4_agg.agg_funcs.iter_mut().enumerate() {
            agg_func.update_not_null_flag4_ret_type(has_group_by, all_aggs_first_row)?;
            Arc::make_mut(&mut schema4_agg.columns[i]).ret_type = Arc::clone(&agg_func.base.ret_tp);
        }
        plan4_agg.sp.set_output_names(names);
        plan4_agg.set_children(vec![p]);
        if let Some((gid, gpos)) = rollup_expand {
            // append gid and gpos as the group keys if any.
            let mut gby_items = gby_items;
            let gid = gid.expect("Expand has a gid column");
            gby_items.push(PExpr::Column(Column::clone(&gid)).into_ref());
            if let Some(gpos) = gpos {
                gby_items.push(PExpr::Column(Column::clone(&gpos)).into_ref());
            }
            plan4_agg.group_by_items = gby_items;
        } else {
            plan4_agg.group_by_items = gby_items;
        }
        plan4_agg.sp.set_schema(Some(schema4_agg));
        Ok((ctx.arena.alloc(Box::new(plan4_agg)), agg_index_map))
    }

    /// buildDistinct builds a LogicalAggregation for SELECT DISTINCT.
    // go: PlanBuilder.buildDistinct L1 [M-PLAN, M-CTX]
    pub fn build_distinct(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        child: PlanId,
        length: usize,
    ) -> Result<PlanId, Error> {
        self.opt_flag |= FlagBuildKeyInfo;
        self.opt_flag |= FlagPushDownAgg;
        // flag it if cte contain distinct
        if self.building_cte
            && let Some(cur) = self.outer_ctes.last_mut()
        {
            cur.contain_recursive_forbidden_operator = true;
        }
        let child_qb = ctx.arena.get(child).query_block_offset();
        let child_schema_clone = schema_of(&ctx.arena, child).clone_schema();
        let child_names = names_of(&ctx.arena, child).clone();
        let group_by_items = column2_exprs(&child_schema_clone.columns[..length]);
        let mut plan4_agg = LogicalAggregation::init(
            Vec::with_capacity(child_schema_clone.len()),
            group_by_items,
            ctx,
            child_qb,
        );
        if let Some(hintinfo) = self.table_hints() {
            plan4_agg.prefer_agg_type = hintinfo.prefer_agg_type;
            plan4_agg.prefer_agg_to_cop = hintinfo.prefer_agg_to_cop;
        }
        for col in &child_schema_clone.columns {
            let agg_desc = new_agg_func_desc(
                &*ctx.expr_ctx,
                ast::funcs::AggFuncFirstRow,
                vec![PExpr::Column(Column::clone(col)).into_ref()],
                false,
            )?;
            plan4_agg.agg_funcs.push(agg_desc);
        }
        plan4_agg.set_children(vec![child]);
        let mut agg_schema = child_schema_clone;
        // Distinct will be rewritten as first_row, we reset the type here since the return type
        // of first_row is not always the same as the column arg of first_row.
        for (i, col) in agg_schema.columns.iter_mut().enumerate() {
            Arc::make_mut(col).ret_type = Arc::clone(&plan4_agg.agg_funcs[i].base.ret_tp);
        }
        plan4_agg.sp.set_schema(Some(agg_schema));
        plan4_agg.sp.set_output_names(child_names);
        Ok(ctx.arena.alloc(Box::new(plan4_agg)))
    }

    /// checkOrderByInDistinct checks whether ORDER BY has conflicts with DISTINCT.
    // go: PlanBuilder.checkOrderByInDistinct L1 [M-CTX]
    #[allow(clippy::too_many_arguments)]
    pub fn check_order_by_in_distinct(
        &self,
        ctx: &PlanCtx<'_>,
        by_item: &ast::ByItem,
        idx: usize,
        expr: &ExprRef,
        p: PlanId,
        original_exprs: &[ExprRef],
        length: usize,
    ) -> Result<(), Error> {
        let eval_ctx = ctx.eval_ctx();
        let schema = schema_of(&ctx.arena, p);
        for (j, orig_expr) in original_exprs.iter().enumerate().take(length) {
            // both check original expression & as name
            if expr.equal(&*eval_ctx, orig_expr)
                || expr.equal(
                    &*eval_ctx,
                    &PExpr::Column(Column::clone(&schema.columns[j])),
                )
            {
                return Ok(());
            }
        }

        // Check if referenced columns of expressions in ORDER BY whole match some fields in DISTINCT,
        // both original expression and alias can be referenced.
        let cols = extract_columns(expr);
        'check_referenced: for col in &cols {
            for (j, orig_expr) in original_exprs.iter().enumerate().take(length) {
                if col.equal(orig_expr)
                    || col.equal(&PExpr::Column(Column::clone(&schema.columns[j])))
                {
                    continue 'check_referenced;
                }
            }

            // Failed cases
            if matches!(by_item.expr, Expr::Aggregate(_)) {
                return Err(ErrAggregateInOrderNotSelect
                    .gen_with_stack_by_args(go_args![idx as i64 + 1, "DISTINCT"]));
            }
            return Err(ErrFieldInOrderNotSelect.gen_with_stack_by_args(go_args![
                idx as i64 + 1,
                col.orig_name.clone(),
                "DISTINCT"
            ]));
        }
        Ok(())
    }

    // go: PlanBuilder.extractAggFuncsInExprs L1
    pub fn extract_agg_funcs_in_exprs(
        &self,
        exprs: &'ast [Expr],
    ) -> (Vec<&'ast ast::AggregateFuncExpr>, AggMapper<'ast>) {
        let mut extractor = AggregateFuncExtractor {
            skip_agg_map: self.correlated_agg_mapper.keys().copied().collect(),
            agg_funcs: Vec::new(),
        };
        for expr in exprs {
            accept_agg_extractor(&mut extractor, expr);
        }
        let agg_list = extractor.agg_funcs;
        let mut total_agg_mapper = AggMapper::with_capacity(agg_list.len());
        for (i, agg) in agg_list.iter().enumerate() {
            total_agg_mapper.insert(ByAddr::new(*agg), i as isize);
        }
        (agg_list, total_agg_mapper)
    }

    // go: PlanBuilder.extractAggFuncsInSelectFields L1
    pub fn extract_agg_funcs_in_select_fields(
        &self,
        fields: &[SelectFieldW<'ast>],
    ) -> (Vec<&'ast ast::AggregateFuncExpr>, AggMapper<'ast>) {
        let mut extractor = AggregateFuncExtractor {
            skip_agg_map: self.correlated_agg_mapper.keys().copied().collect(),
            agg_funcs: Vec::new(),
        };
        for f in fields {
            if let Some(FieldExpr::Ast(expr)) = &f.expr {
                accept_agg_extractor(&mut extractor, expr);
            }
        }
        let agg_list = extractor.agg_funcs;
        let mut total_agg_mapper = AggMapper::with_capacity(agg_list.len());
        for (i, agg) in agg_list.iter().enumerate() {
            total_agg_mapper.insert(ByAddr::new(*agg), i as isize);
        }
        (agg_list, total_agg_mapper)
    }

    // go: PlanBuilder.extractAggFuncsInByItems L1
    pub fn extract_agg_funcs_in_by_items(
        &self,
        by_items: &'ast [ast::ByItem],
    ) -> Vec<&'ast ast::AggregateFuncExpr> {
        let mut extractor = AggregateFuncExtractor {
            skip_agg_map: self.correlated_agg_mapper.keys().copied().collect(),
            agg_funcs: Vec::new(),
        };
        for f in by_items {
            accept_agg_extractor(&mut extractor, &f.expr);
        }
        extractor.agg_funcs
    }
}

/// CheckParamTypeInt64orUint64 check param type for plan cache limit, only allow int64 and
/// uint64 now. The Rust parameter marker carries no value: the caller passes the parameter's
/// value (`SessionVars.PlanCacheParams` at the marker's order).
// go: CheckParamTypeInt64orUint64 L2 (the parameter's value instead of the marker)
pub fn check_param_type_int64_or_uint64(val: &tidb_types::datum::Datum) -> (bool, u64) {
    use tidb_types::datum::{KindInt64, KindUint64};
    let k = val.kind();
    if k == KindInt64 {
        let v = val.get_int64();
        if v >= 0 {
            return (true, v as u64);
        }
    } else if k == KindUint64 {
        return (true, val.get_uint64());
    }
    (false, 0)
}

// ---------------------------------------------------------------- HAVING / ORDER BY

/// resolveFromSelectFields returns the index of v in fields
// go: resolveFromSelectFields L1
fn resolve_from_select_fields(
    v: &ast::ColumnName,
    fields: &[SelectFieldW<'_>],
    ignore_as_name: bool,
) -> Result<isize, Error> {
    let mut matched_expr: Option<&ast::ColumnName> = None;
    let mut index: isize = -1;
    for (i, field) in fields.iter().enumerate() {
        if field.auxiliary {
            continue;
        }
        if field.match_column(v, ignore_as_name) {
            let Some(Expr::Column(cur_col)) = field.expr() else {
                return Ok(i as isize);
            };
            match matched_expr {
                None => {
                    matched_expr = Some(cur_col);
                    index = i as isize;
                }
                Some(m) => {
                    if !column_name_match(m, cur_col) && !column_name_match(cur_col, m) {
                        return Err(ErrAmbiguous.gen_with_stack_by_args(go_args![
                            cur_col.name.l(),
                            clause_msg(ClauseCode::FieldList)
                        ]));
                    }
                }
            }
        }
    }
    Ok(index)
}

/// A resolved GROUP BY item expression under an immutable AST (D09.4 spec §4.3): either
/// the original AST expression (`Ast`) or a select field it resolved to (`Field(idx)`).
#[derive(Clone, Copy, Debug)]
pub enum ResolvedExpr<'a> {
    /// Original expression in the statement AST (possibly with inner column-alias
    /// replacements recorded in `gby_col_replacements`).
    Ast(&'a Expr),
    /// Resolved to `fields[idx].expr()`.
    Field(usize),
}

impl<'a> ResolvedExpr<'a> {
    /// Returns the underlying AST expression.
    // glue: accessor for ResolvedExpr
    fn get<'f>(&self, fields: &'f [SelectFieldW<'a>]) -> &'f Expr
    where
        'a: 'f,
    {
        match *self {
            ResolvedExpr::Ast(e) => e,
            ResolvedExpr::Field(idx) => fields[idx].expr().expect("resolved field has expr"),
        }
    }

    /// Returns the underlying expression as a [`VisitExpr`] preserving `'a` for AST nodes.
    // glue: VisitExpr accessor for ResolvedExpr
    fn visit<'f>(&self, fields: &'f [SelectFieldW<'a>]) -> VisitExpr<'f, 'a> {
        match *self {
            ResolvedExpr::Ast(e) => VisitExpr::Ast(e),
            ResolvedExpr::Field(idx) => fields[idx].visit_expr().expect("resolved field has expr"),
        }
    }
}

/// havingWindowAndOrderbyExprResolver visits Expr tree.
/// It converts ColumnNameExpr to AggregateFuncExpr and collects AggregateFuncExpr.
///
/// Go's `err` field is the `Result` of the walk.
struct HavingWindowAndOrderbyExprResolver<'r, 'ast> {
    in_agg_func: bool,
    in_window_func: bool,
    in_window_spec: bool,
    in_expr: bool,
    p: PlanId,
    arena: &'r PlanArena,
    select_fields: Vec<SelectFieldW<'ast>>,
    agg_mapper: AggMapper<'ast>,
    col_mapper: &'r mut HashMap<ByAddr<'ast, ast::ColumnName>, usize>,
    agg_col_replacements: &'r mut HashMap<ByAddr<'ast, ast::ColumnName>, usize>,
    gby_items: &'r [ResolvedExpr<'ast>],
    gby_col_replacements: &'r HashMap<ByAddr<'ast, ast::ColumnName>, usize>,
    outer_names: &'r [NameSlice],
    cur_clause: ClauseCode,
    prev_clause: Vec<ClauseCode>,
}

impl<'ast> HavingWindowAndOrderbyExprResolver<'_, 'ast> {
    // go: havingWindowAndOrderbyExprResolver.pushCurClause L1
    fn push_cur_clause(&mut self, new_clause: ClauseCode) {
        self.prev_clause.push(self.cur_clause);
        self.cur_clause = new_clause;
    }

    // go: havingWindowAndOrderbyExprResolver.popCurClause L1
    fn pop_cur_clause(&mut self) {
        self.cur_clause = self.prev_clause.pop().expect("a pushed clause");
    }

    /// `n.Accept(a)`: `Enter`, the children in Go's order, `Leave`. The window
    /// specification of a window function and the ORDER BY of an aggregate are walked after
    /// the arguments, as their `Accept` does.
    // glue: ast.Node.Accept (the Rust AST has no visitor, D02.2)
    fn accept(&mut self, n: &'ast Expr) -> Result<(), Error> {
        if !self.enter(n) {
            for c in expr_children(n) {
                self.accept(c)?;
            }
            match n {
                Expr::Window(w) => self.accept_window_spec(&w.spec)?,
                Expr::Aggregate(a) => {
                    if let Some(o) = &a.order {
                        self.accept_order_by_clause(o)?;
                    }
                }
                _ => {}
            }
        }
        self.leave(n)
    }

    /// `WindowSpec.Accept`: `Enter` sets `inWindowSpec`; PARTITION BY, ORDER BY and the
    /// frame; `Leave` clears it.
    // glue: ast.WindowSpec.Accept with this visitor
    fn accept_window_spec(&mut self, spec: &'ast ast::WindowSpec) -> Result<(), Error> {
        self.in_window_spec = true;
        if let Some(pb) = &spec.partition_by {
            self.push_cur_clause(ClauseCode::PartitionByClause);
            self.accept_by_items(&pb.items)?;
            self.pop_cur_clause();
        }
        if let Some(o) = &spec.order_by {
            self.accept_order_by_clause(o)?;
        }
        if let Some(f) = &spec.frame {
            // FrameClause and FrameBound: Enter's default branch.
            self.in_expr = true;
            for bound in [&f.extent.start, &f.extent.end] {
                if let Some(e) = &bound.expr {
                    self.accept(e)?;
                }
            }
        }
        self.in_window_spec = false;
        Ok(())
    }

    /// `OrderByClause.Accept`: a window's ORDER BY switches the clause.
    // glue: ast.OrderByClause.Accept with this visitor
    fn accept_order_by_clause(&mut self, o: &'ast ast::OrderByClause) -> Result<(), Error> {
        let in_window_spec = self.in_window_spec;
        if in_window_spec {
            self.push_cur_clause(ClauseCode::WindowOrderByClause);
        }
        self.accept_by_items(&o.items)?;
        if in_window_spec {
            self.pop_cur_clause();
        }
        Ok(())
    }

    /// `ByItem.Accept`: `Enter`'s default branch, then the expression.
    // glue: ast.ByItem.Accept with this visitor
    fn accept_by_items(&mut self, items: &'ast [ast::ByItem]) -> Result<(), Error> {
        for item in items {
            self.in_expr = true;
            self.accept(&item.expr)?;
        }
        Ok(())
    }

    /// Enter implements Visitor interface. Returns whether to skip the children.
    // go: havingWindowAndOrderbyExprResolver.Enter L1
    fn enter(&mut self, n: &Expr) -> bool {
        match n {
            Expr::Aggregate(_) => self.in_agg_func = true,
            Expr::Window(_) => self.in_window_func = true,
            Expr::ParamMarker(_) | Expr::Column(_) => {}
            Expr::Subquery(_) | Expr::Exists(_) => {
                // Enter a new context, skip it.
                // For example: select sum(c) + c + exists(select c from t) from t;
                return true;
            }
            _ => self.in_expr = true,
        }
        false
    }

    // go: havingWindowAndOrderbyExprResolver.resolveFromPlan L2 (no LogicalMaxOneRow or LogicalApply arm yet: subqueries and the apply part)
    fn resolve_from_plan(
        &mut self,
        v: &ast::ColumnName,
        p: PlanId,
        resolve_fields_first: bool,
    ) -> Result<isize, Error> {
        let arena = self.arena;
        let mut idx = find_field_name(names_of(arena, p), v)?;
        let (mut schema_cols, mut output_names) =
            (&schema_of(arena, p).columns, names_of(arena, p));
        if idx < 0 {
            // For SQL like `select t2.a from t1 join t2 using(a) where t2.a > 0
            // order by t2.a`, the query plan will be `join->selection->sort`. The
            // schema of selection will be `[t1.a]`, thus we need to recursively
            // retrieve the `t2.a` from the underlying join.
            match arena.get(p).kind() {
                LogicalKind::Limit
                | LogicalKind::Selection
                | LogicalKind::TopN
                | LogicalKind::Sort
                | LogicalKind::MaxOneRow => {
                    let child = arena.get(p).children()[0];
                    return self.resolve_from_plan(v, child, resolve_fields_first);
                }
                LogicalKind::Join => {
                    let x = arena
                        .downcast_ref::<LogicalJoin>(p)
                        .expect("a Join is a LogicalJoin");
                    if !x.full_names.is_empty() {
                        idx = find_field_name(&x.full_names, v)?;
                        schema_cols = &x
                            .full_schema
                            .as_ref()
                            .expect("a join with FullNames has a FullSchema")
                            .columns;
                        output_names = &x.full_names;
                    }
                }
                LogicalKind::Apply => {
                    let x = arena
                        .downcast_ref::<LogicalApply>(p)
                        .expect("an Apply is a LogicalApply");
                    if !x.join.full_names.is_empty() {
                        idx = find_field_name(&x.join.full_names, v)?;
                        schema_cols = &x
                            .join
                            .full_schema
                            .as_ref()
                            .expect("an apply with FullNames has a FullSchema")
                            .columns;
                        output_names = &x.join.full_names;
                    }
                }
                _ => {}
            }
            if idx < 0 {
                // nowhere to be found.
                return Ok(-1);
            }
        }
        let idx = idx as usize;
        let col = &schema_cols[idx];
        if col.is_hidden {
            return Err(ErrUnknownColumn.gen_with_stack_by_args(go_args![
                column_name_string(v),
                clause_msg(self.cur_clause)
            ]));
        }
        let name = &output_names[idx];
        let new_col_name = column_name_of(name);
        for (i, field) in self.select_fields.iter().enumerate() {
            if let Some(Expr::Column(c)) = field.expr()
                && column_name_match(c, &new_col_name)
            {
                return Ok(i as isize);
            }
        }
        // From https://github.com/pingcap/tidb/issues/51107
        // You should make the column in the having clause as the correlated column
        // which is not relation with select's fields and GroupBy's fields.
        // For SQLs like:
        //     SELECT * FROM `t1` WHERE NOT (`t1`.`col_1`>= (
        //          SELECT `t2`.`col_7`
        //             FROM (`t1`)
        //             JOIN `t2`
        //             WHERE ISNULL(`t2`.`col_3`) HAVING `t1`.`col_6`>1951988)
        //     ) ;
        //
        // if resolveFieldsFirst is false, the groupby is not nil.
        if resolve_fields_first && self.cur_clause == ClauseCode::HavingClause {
            return Ok(-1);
        }
        let mut sf = SelectFieldW::auxiliary(FieldExpr::Built(Box::new(Expr::Column(Box::new(
            new_col_name,
        )))));
        // appended with new select fields. set them with flag.
        if self.in_agg_func {
            // should skip check in FD for only full group by.
            sf.auxiliary_col_in_agg = true;
        } else if self.cur_clause == ClauseCode::OrderByClause {
            // should skip check in FD for only full group by only when group by item are empty.
            sf.auxiliary_col_in_order_by = true;
        }
        // sf.Expr.SetType(col.GetStaticType()): the AST type of a column name is not read.
        self.select_fields.push(sf);
        Ok(self.select_fields.len() as isize - 1)
    }

    /// Leave implements Visitor interface.
    ///
    /// Inside an aggregate, Go replaces the column name in place with `selectFields[index].Expr`
    /// (`select a+1 as b from t having sum(b) < 0` aggregates `a+1`). Because the Rust AST is
    /// immutable, this records `v -> index` in `agg_col_replacements` for `buildAggregation`
    /// (D09.4 spec §4.3).
    // go: havingWindowAndOrderbyExprResolver.Leave L1
    fn leave(&mut self, n: &'ast Expr) -> Result<(), Error> {
        match n {
            Expr::Aggregate(v) => {
                self.in_agg_func = false;
                self.agg_mapper
                    .insert(ByAddr::new(&**v), self.select_fields.len() as isize);
                let mut f = SelectFieldW::auxiliary(FieldExpr::Ast(n));
                f.as_name = ast::CIStr::new(format!("sel_agg_{}", self.select_fields.len()));
                self.select_fields.push(f);
            }
            Expr::Window(v) => {
                self.in_window_func = false;
                if self.cur_clause == ClauseCode::HavingClause {
                    return Err(ErrWindowInvalidWindowFuncUse
                        .gen_with_stack_by_args(go_args![v.name.to_lowercase()]));
                }
                if self.cur_clause == ClauseCode::OrderByClause {
                    let mut f = SelectFieldW::auxiliary(FieldExpr::Ast(n));
                    f.as_name = ast::CIStr::new(format!("sel_window_{}", self.select_fields.len()));
                    self.select_fields.push(f);
                }
            }
            Expr::Column(v) => return self.leave_column(v),
            _ => {}
        }
        Ok(())
    }

    // go-part: havingWindowAndOrderbyExprResolver.Leave
    fn leave_column(&mut self, v: &'ast ast::ColumnName) -> Result<(), Error> {
        let mut resolve_fields_first = true;
        if self.in_agg_func
            || self.in_window_func
            || self.in_window_spec
            || (self.cur_clause == ClauseCode::OrderByClause && self.in_expr)
            || self.cur_clause == ClauseCode::FieldList
        {
            resolve_fields_first = false;
        }
        if !self.in_agg_func && self.cur_clause != ClauseCode::OrderByClause {
            for item in self.gby_items {
                let mut expr = item.get(&self.select_fields);
                if let Expr::Column(c) = expr
                    && let Some(&idx) = self.gby_col_replacements.get(&node_addr(&**c))
                {
                    expr = self.select_fields[idx]
                        .expr()
                        .expect("resolved field has expr");
                }
                if let Expr::Column(col) = expr
                    && (column_name_match(v, col) || column_name_match(col, v))
                {
                    resolve_fields_first = false;
                    break;
                }
            }
        }
        let mut index: isize;
        if resolve_fields_first {
            index = resolve_from_select_fields(v, &self.select_fields, false)?;
            if index != -1
                && self.cur_clause == ClauseCode::HavingClause
                && self.select_fields[index as usize]
                    .expr()
                    .is_some_and(has_window_flag)
            {
                return Err(ErrWindowInvalidWindowFuncAliasUse
                    .gen_with_stack_by_args(go_args![v.name.o.clone()]));
            }
            if index == -1 {
                if self.cur_clause == ClauseCode::OrderByClause {
                    index = self.resolve_from_plan(v, self.p, resolve_fields_first)?;
                } else if self.cur_clause == ClauseCode::HavingClause && !v.table.l().is_empty() {
                    // For SQLs like:
                    //   select a from t b having b.a;
                    index = self.resolve_from_plan(v, self.p, resolve_fields_first)?;
                    if index != -1 {
                        // For SQLs like:
                        //   select a+1 from t having t.a;
                        let field = &self.select_fields[index as usize];
                        if field.auxiliary {
                            // having can't use auxiliary field
                            index = -1;
                        }
                    }
                } else {
                    index = resolve_from_select_fields(v, &self.select_fields, true)?;
                }
            }
        } else {
            // We should ignore the err when resolving from schema. Because we could resolve successfully
            // when considering select fields. (A boundary is not an error to ignore.)
            index = match self.resolve_from_plan(v, self.p, resolve_fields_first) {
                Ok(i) => i,
                Err(e) if blocked_by(&e).is_some() => return Err(e),
                Err(_) => -1,
            };
            if index == -1
                && self.cur_clause != ClauseCode::FieldList
                && self.cur_clause != ClauseCode::WindowOrderByClause
                && self.cur_clause != ClauseCode::PartitionByClause
            {
                index = resolve_from_select_fields(v, &self.select_fields, false)?;
                if index != -1
                    && self.cur_clause == ClauseCode::HavingClause
                    && self.select_fields[index as usize]
                        .expr()
                        .is_some_and(has_window_flag)
                {
                    return Err(ErrWindowInvalidWindowFuncAliasUse
                        .gen_with_stack_by_args(go_args![v.name.o.clone()]));
                }
            }
        }
        if index == -1 {
            // If we can't find it any where, it may be a correlated columns.
            for names in self.outer_names {
                let idx = find_field_name(names, v)?;
                if idx >= 0 {
                    return Ok(());
                }
            }
            return Err(ErrUnknownColumn.gen_with_stack_by_args(go_args![
                column_name_orig_col_name(v),
                clause_msg(self.cur_clause)
            ]));
        }
        if self.in_agg_func {
            self.agg_col_replacements
                .insert(ByAddr::new(v), index as usize);
            return Ok(());
        }
        self.col_mapper.insert(ByAddr::new(v), index as usize);
        Ok(())
    }
}

/// colResolverForOnlyFullGroupBy visits Expr tree to find out if an Expr tree is an aggregation function.
/// If so, find out the first column name that not in an aggregation function.
struct ColResolverForOnlyFullGroupBy {
    non_agg_cols: Vec<ast::ColumnName>,
    expr_idx: usize,
    non_agg_col_idxs: Vec<usize>,
    has_agg_func_or_any_value: bool,
    first_order_by_agg_col_idx: isize,
    cur_clause: ClauseCode,
}

impl ColResolverForOnlyFullGroupBy {
    /// `Accept` with this visitor.
    // glue: ast.Node.Accept (the Rust AST has no visitor, D02.2)
    fn accept(&mut self, node: &Expr) {
        if !self.enter(node) {
            for c in expr_children(node) {
                self.accept(c);
            }
        }
        let _ = self.leave(node);
    }

    /// Returns whether to skip the children.
    // go: colResolverForOnlyFullGroupBy.Enter L1
    fn enter(&mut self, node: &Expr) -> bool {
        match node {
            Expr::Aggregate(_) => {
                self.has_agg_func_or_any_value = true;
                if self.cur_clause == ClauseCode::OrderByClause {
                    // Go overwrites on every aggregate in ORDER BY, reporting the last one
                    // (go-bug-kept, #428, D09.4 spec §8 item 3).
                    self.first_order_by_agg_col_idx = self.expr_idx as isize;
                }
                return true;
            }
            Expr::FuncCall(t) => {
                // enable function `any_value` in aggregation even `ONLY_FULL_GROUP_BY` is set
                if t.fn_name.l() == ast::funcs::AnyValue {
                    self.has_agg_func_or_any_value = true;
                    return true;
                }
            }
            Expr::Column(t) => {
                self.non_agg_cols.push(ast::ColumnName::clone(t));
                self.non_agg_col_idxs.push(self.expr_idx);
                return true;
            }
            Expr::Subquery(_) => return true,
            _ => {}
        }
        false
    }

    // go: colResolverForOnlyFullGroupBy.Leave L1
    fn leave(&mut self, _node: &Expr) -> bool {
        true
    }
}

/// Identity key for a `*types.FieldName` in `p.OutputNames()` (`Arc::as_ptr`).
type FieldNamePtr = usize;

// glue: pointer identity key for FieldName in ONLY_FULL_GROUP_BY sets
fn field_name_ptr(name: &Arc<FieldName>) -> FieldNamePtr {
    Arc::as_ptr(name) as usize
}

/// Ordered set of `FieldName` entries keyed by pointer identity (`M-MAPORDER`).
#[derive(Default)]
struct OrderedFieldNameSet {
    seen: HashSet<FieldNamePtr>,
    entries: Vec<(FieldNamePtr, Arc<FieldName>)>,
}

impl OrderedFieldNameSet {
    // glue: deterministic insertion helper for OrderedFieldNameSet (M-MAPORDER)
    fn insert(&mut self, name: &Arc<FieldName>) {
        let key = field_name_ptr(name);
        if self.seen.insert(key) {
            self.entries.push((key, Arc::clone(name)));
        }
    }
}

/// ErrExprLoc is for generating the ErrFieldNotInGroupBy error info.
#[derive(Clone, Copy, Debug)]
struct ErrExprLoc {
    offset: usize,
    loc: &'static str,
}

/// Ordered map of `FieldName -> ErrExprLoc` keyed by pointer identity (`M-MAPORDER`):
/// preserves first-insertion order while updating `ErrExprLoc` in place on duplicate keys
/// (matching Go's map overwrite when ORDER BY overwrites SELECT for the same column).
#[derive(Default)]
struct OrderedErrExprLocMap {
    index: HashMap<FieldNamePtr, usize>,
    entries: Vec<(FieldNamePtr, Arc<FieldName>, ErrExprLoc)>,
}

impl OrderedErrExprLocMap {
    // glue: deterministic insert-or-overwrite helper for OrderedErrExprLocMap (M-MAPORDER)
    fn insert(&mut self, name: &Arc<FieldName>, loc: ErrExprLoc) {
        let key = field_name_ptr(name);
        if let Some(&pos) = self.index.get(&key) {
            self.entries[pos].2 = loc;
        } else {
            let pos = self.entries.len();
            self.index.insert(key, pos);
            self.entries.push((key, Arc::clone(name), loc));
        }
    }

    // glue: emptiness check for OrderedErrExprLocMap (M-MAPORDER)
    fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }
}

/// colNameResolver collects all columns from an expression node (skipping subqueries and
/// aggregate functions) for `ONLY_FULL_GROUP_BY`.
struct ColNameResolver<'a> {
    arena: &'a PlanArena,
    p: PlanId,
    names: &'a mut OrderedFieldNameSet,
}

impl<'a> ColNameResolver<'a> {
    // glue: ast.Node.Accept for colNameResolver (the Rust AST has no visitor, D02.2)
    fn accept(&mut self, n: &Expr) -> Result<(), Error> {
        if !self.enter(n) {
            for c in expr_children(n) {
                self.accept(c)?;
            }
        }
        self.leave(n)
    }

    // go: colNameResolver.Enter L1
    fn enter(&mut self, in_node: &Expr) -> bool {
        matches!(
            in_node,
            Expr::Column(_) | Expr::Subquery(_) | Expr::Aggregate(_)
        )
    }

    // go: colNameResolver.Leave L1
    fn leave(&mut self, in_node: &Expr) -> Result<(), Error> {
        if let Expr::Column(v) = in_node {
            let output_names = names_of(self.arena, self.p);
            match find_field_name(output_names, v) {
                Ok(idx) if idx >= 0 => {
                    self.names.insert(&output_names[idx as usize]);
                }
                Err(e) if blocked_by(&e).is_some() => return Err(e),
                _ => {}
            }
        }
        Ok(())
    }
}

// go: allColFromExprNode L1 [M-MAPORDER]
fn all_col_from_expr_node(
    arena: &PlanArena,
    p: PlanId,
    n: &Expr,
    names: &mut OrderedFieldNameSet,
) -> Result<(), Error> {
    let mut extractor = ColNameResolver { arena, p, names };
    extractor.accept(n)
}

/// Whether `e` satisfies Go's `ast.ValueExpr` interface (`*driver.ValueExpr` or
/// `*driver.ParamMarkerExpr`).
// glue: Go ast.ValueExpr type-assertion helper for extractSingeValueColNamesFromWhere
fn is_ast_value_expr(e: &Expr) -> bool {
    matches!(e, Expr::Value(_) | Expr::ParamMarker(_))
}

// go: addGbyOrSingleValueColName L1
fn add_gby_or_single_value_col_name(
    arena: &PlanArena,
    p: PlanId,
    col_name: &ast::ColumnName,
    gby_or_single_value_col_names: &mut HashSet<FieldNamePtr>,
) -> Result<(), Error> {
    let output_names = names_of(arena, p);
    let idx = match find_field_name(output_names, col_name) {
        Ok(i) => i,
        Err(e) if blocked_by(&e).is_some() => return Err(e),
        Err(_) => return Ok(()),
    };
    if idx < 0 {
        return Ok(());
    }
    gby_or_single_value_col_names.insert(field_name_ptr(&output_names[idx as usize]));
    Ok(())
}

// go: extractSingeValueColNamesFromWhere L1
fn extract_singe_value_col_names_from_where(
    arena: &PlanArena,
    p: PlanId,
    where_: Option<&Expr>,
    gby_or_single_value_col_names: &mut HashSet<FieldNamePtr>,
) -> Result<(), Error> {
    let where_conditions = split_where(where_);
    for cond in where_conditions {
        let Expr::Binary(bin_op_expr) = cond else {
            continue;
        };
        if bin_op_expr.op != ast::Op::EQ {
            continue;
        }
        if let Expr::Column(col_expr) = &bin_op_expr.l {
            // a = value
            if is_ast_value_expr(&bin_op_expr.r) {
                add_gby_or_single_value_col_name(
                    arena,
                    p,
                    col_expr,
                    gby_or_single_value_col_names,
                )?;
            }
            // a = - value
            if let Expr::Unary(u) = &bin_op_expr.r
                && is_ast_value_expr(&u.v)
            {
                add_gby_or_single_value_col_name(
                    arena,
                    p,
                    col_expr,
                    gby_or_single_value_col_names,
                )?;
            }
        } else if let Expr::Column(col_expr) = &bin_op_expr.r {
            // value = a
            if is_ast_value_expr(&bin_op_expr.l) {
                add_gby_or_single_value_col_name(
                    arena,
                    p,
                    col_expr,
                    gby_or_single_value_col_names,
                )?;
            }
            // - value = a
            if let Expr::Unary(u) = &bin_op_expr.l
                && is_ast_value_expr(&u.v)
            {
                add_gby_or_single_value_col_name(
                    arena,
                    p,
                    col_expr,
                    gby_or_single_value_col_names,
                )?;
            }
        }
    }
    Ok(())
}

// go: buildFuncDependCol L1
fn build_func_depend_col(
    arena: &PlanArena,
    p: PlanId,
    cond: &Expr,
) -> Result<Option<(FieldNamePtr, FieldNamePtr)>, Error> {
    let Expr::Binary(bin_op_expr) = cond else {
        return Ok(None);
    };
    if bin_op_expr.op != ast::Op::EQ {
        return Ok(None);
    }
    let Expr::Column(l_col_expr) = &bin_op_expr.l else {
        return Ok(None);
    };
    let Expr::Column(r_col_expr) = &bin_op_expr.r else {
        return Ok(None);
    };
    let output_names = names_of(arena, p);
    let l_idx = find_field_name(output_names, l_col_expr)?;
    let r_idx = find_field_name(output_names, r_col_expr)?;
    if l_idx == -1 {
        return Err(ErrUnknownColumn
            .gen_with_stack_by_args(go_args![column_name_string(l_col_expr), "where clause"]));
    }
    if r_idx == -1 {
        return Err(ErrUnknownColumn
            .gen_with_stack_by_args(go_args![column_name_string(r_col_expr), "where clause"]));
    }
    Ok(Some((
        field_name_ptr(&output_names[l_idx as usize]),
        field_name_ptr(&output_names[r_idx as usize]),
    )))
}

// go: buildWhereFuncDepend L1
fn build_where_func_depend(
    arena: &PlanArena,
    p: PlanId,
    where_: Option<&Expr>,
) -> Result<HashMap<FieldNamePtr, FieldNamePtr>, Error> {
    let where_conditions = split_where(where_);
    let mut col_depend_map = HashMap::with_capacity(2 * where_conditions.len());
    for cond in where_conditions {
        let Some((l_col, r_col)) = build_func_depend_col(arena, p, cond)? else {
            continue;
        };
        col_depend_map.insert(l_col, r_col);
        col_depend_map.insert(r_col, l_col);
    }
    Ok(col_depend_map)
}

// go: checkColFuncDepend L1
fn check_col_func_depend(
    arena: &PlanArena,
    p: PlanId,
    name: &FieldName,
    tbl_info: &TableInfo,
    gby_or_single_value_col_names: &HashSet<FieldNamePtr>,
    where_depend_names: &HashMap<FieldNamePtr, FieldNamePtr>,
    join_depend_names: &HashMap<FieldNamePtr, FieldNamePtr>,
) -> Result<bool, Error> {
    let output_names = names_of(arena, p);
    let tbl_cols = tbl_info.columns.as_deref().unwrap_or(&[]);
    for index in tbl_info.indices.iter().flatten() {
        if !index.unique {
            continue;
        }
        let mut func_depend = true;
        // if all columns of some unique/pri indexes are determined, all columns left are check-passed.
        for index_col in index.columns.iter().flatten() {
            let i_col_info = &tbl_cols[index_col.offset as usize];
            if !has_not_null_flag(i_col_info.get_flag()) {
                func_depend = false;
                break;
            }
            let cn = ast::ColumnName {
                schema: ast::CIStr::new(name.db_name.o.clone()),
                table: ast::CIStr::new(name.tbl_name.o.clone()),
                name: ast::CIStr::new(i_col_info.name.o.clone()),
            };
            let i_idx = match find_field_name(output_names, &cn) {
                Ok(i) => i,
                Err(e) if blocked_by(&e).is_some() => return Err(e),
                Err(_) => {
                    func_depend = false;
                    break;
                }
            };
            if i_idx < 0 {
                func_depend = false;
                break;
            }
            let i_name = field_name_ptr(&output_names[i_idx as usize]);
            if gby_or_single_value_col_names.contains(&i_name) {
                continue;
            }
            if let Some(w_col) = where_depend_names.get(&i_name)
                && gby_or_single_value_col_names.contains(w_col)
            {
                continue;
            }
            if let Some(j_col) = join_depend_names.get(&i_name)
                && gby_or_single_value_col_names.contains(j_col)
            {
                continue;
            }
            func_depend = false;
            break;
        }
        if func_depend {
            return Ok(true);
        }
    }
    let mut primary_func_depend = true;
    let mut has_primary_field = false;
    for col_info in tbl_cols {
        if !has_pri_key_flag(col_info.get_flag()) {
            continue;
        }
        has_primary_field = true;
        let pk_name = ast::ColumnName {
            schema: ast::CIStr::new(name.db_name.o.clone()),
            table: ast::CIStr::new(name.tbl_name.o.clone()),
            name: ast::CIStr::new(col_info.name.o.clone()),
        };
        let p_idx = match find_field_name(output_names, &pk_name) {
            Ok(i) => i,
            Err(e) if blocked_by(&e).is_some() => return Err(e),
            Err(_) => {
                primary_func_depend = false;
                break;
            }
        };
        if p_idx < 0 {
            primary_func_depend = false;
            break;
        }
        let p_col = field_name_ptr(&output_names[p_idx as usize]);
        if gby_or_single_value_col_names.contains(&p_col) {
            continue;
        }
        if let Some(w_col) = where_depend_names.get(&p_col)
            && gby_or_single_value_col_names.contains(w_col)
        {
            continue;
        }
        if let Some(j_col) = join_depend_names.get(&p_col)
            && gby_or_single_value_col_names.contains(j_col)
        {
            continue;
        }
        primary_func_depend = false;
        break;
    }
    Ok(primary_func_depend && has_primary_field)
}

// go: checkExprInGroupByOrIsSingleValue L1 [M-MAPORDER]
#[allow(clippy::too_many_arguments)]
fn check_expr_in_group_by_or_is_single_value<'a>(
    arena: &PlanArena,
    p: PlanId,
    expr: &'a Expr,
    offset: usize,
    loc: &'static str,
    gby_or_single_value_col_names: &HashSet<FieldNamePtr>,
    gby_exprs: &[&'a Expr],
    fields: &'a [SelectFieldW<'_>],
    gby_col_replacements: &HashMap<ByAddr<'_, ast::ColumnName>, usize>,
    not_in_gby_or_single_value_col_names: &mut OrderedErrExprLocMap,
) -> Result<(), Error> {
    if matches!(expr, Expr::Aggregate(_)) {
        return Ok(());
    }
    if let Expr::FuncCall(f) = expr
        && f.fn_name.l() == ast::funcs::Grouping
    {
        // just skip grouping function check here, because later in building plan phase, we
        // will do the grouping function valid check.
        return Ok(());
    }
    if !matches!(expr, Expr::Column(_)) {
        let resolve_gby = |e: &'a Expr| -> &'a Expr {
            if let Expr::Column(c) = e
                && let Some(&idx) = gby_col_replacements.get(&node_addr(&**c))
            {
                return fields[idx].expr().expect("resolved field has expr");
            }
            e
        };
        for &gby_expr in gby_exprs {
            if expression_deep_equal_with(gby_expr, expr, &resolve_gby) {
                return Ok(());
            }
        }
    }
    // Function `any_value` can be used in aggregation, even `ONLY_FULL_GROUP_BY` is set.
    if let Expr::FuncCall(f) = expr
        && f.fn_name.l() == ast::funcs::AnyValue
    {
        return Ok(());
    }
    let mut col_map = OrderedFieldNameSet::default();
    all_col_from_expr_node(arena, p, expr, &mut col_map)?;
    for (key, col) in col_map.entries {
        if !gby_or_single_value_col_names.contains(&key) {
            not_in_gby_or_single_value_col_names.insert(&col, ErrExprLoc { offset, loc });
        }
    }
    Ok(())
}

/// An entry extracted by [`extract_table_list`]: the table's effective schema and name (or
/// alias when `as_name` is true) plus the resolved `TableInfo` if found in `resolve_ctx`.
#[derive(Clone, Debug)]
pub struct ExtractedTable {
    pub schema: CIStr,
    pub name: CIStr,
    pub table_info: Option<Arc<TableInfo>>,
}

/// tableListExtractor extracts all the TableNames from a read-only AST node without mutating
/// the AST or `resolveCtx` (D09.4 spec §2.2, `M-MAPORDER`).
struct TableListExtractor<'a> {
    as_name: bool,
    table_names: Vec<ExtractedTable>,
    resolve_ctx: Option<&'a ContextRef>,
}

impl<'a> TableListExtractor<'a> {
    // glue: recursive extraction helper for TableListExtractor (immutable AST)
    fn inner_extract(&self, node: ResultSetRef<'_>) -> Vec<ExtractedTable> {
        let mut inner = TableListExtractor {
            as_name: self.as_name,
            table_names: Vec::new(),
            resolve_ctx: self.resolve_ctx,
        };
        inner.walk_result_set(node);
        inner.table_names
    }

    // glue: resolveCtx lookup helper for TableListExtractor
    fn lookup_table_info(&self, tn: &ast::TableName) -> Option<Arc<TableInfo>> {
        let rc = self.resolve_ctx?;
        let guard = rc.lock();
        guard.get_table_name(tn).map(|w| Arc::clone(&w.table_info))
    }

    // glue: ast.Node.Accept traversal for TableListExtractor (the Rust AST has no visitor, D02.2)
    fn walk_result_set(&mut self, node: ResultSetRef<'_>) {
        if !self.enter(node) {
            match node {
                ResultSetRef::Join(j) => {
                    if let Some(l) = &j.left {
                        self.walk_result_set(ResultSetRef::Node(l));
                    }
                    if let Some(r) = &j.right {
                        self.walk_result_set(ResultSetRef::Node(r));
                    }
                }
                ResultSetRef::Node(ast::ResultSetNode::Join(j)) => {
                    if let Some(l) = &j.left {
                        self.walk_result_set(ResultSetRef::Node(l));
                    }
                    if let Some(r) = &j.right {
                        self.walk_result_set(ResultSetRef::Node(r));
                    }
                }
                ResultSetRef::Node(ast::ResultSetNode::Select(s)) => {
                    if let Some(from) = &s.from {
                        self.walk_result_set(ResultSetRef::Join(&from.table_refs));
                    }
                }
                _ => {}
            }
        }
        let _ = self.leave(node);
    }

    // go: tableListExtractor.Enter L2 (read-only traversal over ResultSetRef for SELECT/FROM path; avoids Go's temporary resolveCtx mutation)
    fn enter(&mut self, n: ResultSetRef<'_>) -> bool {
        match n {
            ResultSetRef::Node(ast::ResultSetNode::TableName(x)) => {
                self.table_names.push(ExtractedTable {
                    schema: ci(&x.schema),
                    name: ci(&x.name),
                    table_info: self.lookup_table_info(x),
                });
                false
            }
            ResultSetRef::Node(ast::ResultSetNode::TableSource(x)) => {
                match &x.source {
                    ast::ResultSetNode::TableName(s) => {
                        let table_info = self.lookup_table_info(s);
                        if !x.as_name.l().is_empty() && self.as_name {
                            self.table_names.push(ExtractedTable {
                                schema: CIStr::new(""),
                                name: ci(&x.as_name),
                                table_info,
                            });
                        } else {
                            self.table_names.push(ExtractedTable {
                                schema: ci(&s.schema),
                                name: ci(&s.name),
                                table_info,
                            });
                        }
                    }
                    ast::ResultSetNode::Select(s) => {
                        if let Some(from) = &s.from {
                            let inner_list =
                                self.inner_extract(ResultSetRef::Join(&from.table_refs));
                            if let Some(first) = inner_list.into_iter().next() {
                                let inner_table = if !x.as_name.l().is_empty() && self.as_name {
                                    ExtractedTable {
                                        schema: CIStr::new(""),
                                        name: ci(&x.as_name),
                                        table_info: first.table_info,
                                    }
                                } else {
                                    first
                                };
                                self.table_names.push(inner_table);
                            }
                        }
                    }
                    _ => {}
                }
                true
            }
            _ => false,
        }
    }

    // go: tableListExtractor.Leave L1
    fn leave(&mut self, _n: ResultSetRef<'_>) -> bool {
        true
    }
}

/// ExtractTableList is a wrapper for tableListExtractor and removes duplicate TableName.
/// If `as_name` is true, extract AsName prior to OrigName.
// go: ExtractTableList L2 (read-only ResultSetRef traversal and deterministic deduplication order, M-MAPORDER)
pub fn extract_table_list(
    node: ResultSetRef<'_>,
    resolve_ctx: Option<&ContextRef>,
    as_name: bool,
) -> Vec<ExtractedTable> {
    let mut e = TableListExtractor {
        as_name,
        table_names: Vec::new(),
        resolve_ctx,
    };
    e.walk_result_set(node);
    let mut index: HashMap<(String, String), usize> = HashMap::new();
    let mut deduped: Vec<ExtractedTable> = Vec::new();
    for x in e.table_names {
        let k1 = x.schema.l.clone();
        let k2 = x.name.l.clone();
        // allow empty schema name OR empty table name
        if !k1.is_empty() || !k2.is_empty() {
            if let Some(&pos) = index.get(&(k1.clone(), k2.clone())) {
                deduped[pos] = x;
            } else {
                let pos = deduped.len();
                index.insert((k1, k2), pos);
                deduped.push(x);
            }
        }
    }
    deduped
}

/// gbyResolver resolves GROUP BY expressions (aliases and 1-based positions) without
/// mutating the AST (D09.4 spec §4.3).
struct GbyResolver<'r, 'ast> {
    ctx: &'r dyn BuildContext,
    in_execute: bool,
    fields: &'r [SelectFieldW<'ast>],
    names: &'r [Arc<FieldName>],
    err: Option<Error>,
    in_expr: bool,
    is_param: bool,
    skip_agg_map: &'r HashMap<ByAddr<'ast, ast::AggregateFuncExpr>, Arc<CorrelatedColumn>>,
    expr_depth: usize,
    use_as_value_in_gby: HashSet<ByAddr<'ast, ast::ParamMarkerExpr>>,
    col_replacements: &'r mut HashMap<ByAddr<'ast, ast::ColumnName>, usize>,
}

impl<'ast> GbyResolver<'_, 'ast> {
    /// Walk a top-level GROUP BY item expression and return its resolved form.
    // glue: ast.Node.Accept for gbyResolver (immutable AST)
    fn resolve_item(&mut self, expr: &'ast Expr) -> Result<ResolvedExpr<'ast>, Error> {
        self.in_expr = false;
        self.expr_depth = 0;
        self.is_param = false;
        self.err = None;
        let (resolved, _ok) = self.accept(expr, true)?;
        if let Some(err) = self.err.take() {
            return Err(err);
        }
        Ok(resolved)
    }

    // glue: recursive AST walk helper for gbyResolver (immutable AST)
    fn accept(
        &mut self,
        in_node: &'ast Expr,
        is_root: bool,
    ) -> Result<(ResolvedExpr<'ast>, bool), Error> {
        let (new_node, skip) = self.enter(in_node);
        if let Some(v) = new_node {
            // Enter replaced a top-level `?`: Accept calls Leave with the new PositionExpr.
            return self.leave_position(&v, in_node);
        }
        if !skip {
            for c in expr_children(in_node) {
                let (_, ok) = self.accept(c, false)?;
                if !ok {
                    return Ok((ResolvedExpr::Ast(in_node), false));
                }
            }
        }
        self.leave(in_node, is_root)
    }

    /// Returns the PositionExpr that replaces a top-level `?` (its children are skipped) and
    /// whether to skip the children.
    // go: gbyResolver.Enter L2 (returns the new PositionExpr, whose Leave the walk calls, instead of replacing the node)
    fn enter(&mut self, in_node: &'ast Expr) -> (Option<ast::PositionExpr>, bool) {
        self.expr_depth += 1;
        match in_node {
            Expr::Subquery(_) | Expr::CompareSubquery(_) | Expr::Exists(_) => return (None, true),
            Expr::ParamMarker(n) => {
                self.is_param = true;
                if self.expr_depth == 1 && !self.use_as_value_in_gby.contains(&ByAddr::new(&**n)) {
                    let (_, is_null, is_expected_type) =
                        get_uint_from_node(self.ctx, in_node, false, self.in_execute);
                    // For constant uint expression in top level, it should be treated as position expression.
                    if !is_null && is_expected_type {
                        return (Some(construct_position_expr(n)), true);
                    }
                }
                return (None, true);
            }
            Expr::Value(_) | Expr::Column(_) | Expr::Paren(_) => {}
            _ => {
                self.in_expr = true;
            }
        }
        (None, false)
    }

    // go: gbyResolver.Leave L2 (immutable AST records alias/position replacements via ResolvedExpr and gby_col_replacements)
    fn leave(
        &mut self,
        in_node: &'ast Expr,
        is_root: bool,
    ) -> Result<(ResolvedExpr<'ast>, bool), Error> {
        let mut extractor = AggregateFuncExtractor {
            skip_agg_map: self.skip_agg_map.keys().copied().collect(),
            agg_funcs: Vec::new(),
        };
        match in_node {
            Expr::Column(v) => {
                let (idx, mut err) = match find_field_name(self.names, v) {
                    Ok(i) => (i, None),
                    Err(e) if blocked_by(&e).is_some() => return Err(e),
                    Err(e) => (-1, Some(e)),
                };
                if idx < 0 || !self.in_expr {
                    let index = match resolve_from_select_fields(v, self.fields, false) {
                        Ok(i) => i,
                        Err(e) if blocked_by(&e).is_some() => return Err(e),
                        Err(_) => {
                            self.err = Some(ErrAmbiguous.gen_with_stack_by_args(go_args![
                                v.name.l(),
                                clause_msg(ClauseCode::GroupByClause)
                            ]));
                            return Ok((ResolvedExpr::Ast(in_node), false));
                        }
                    };
                    if idx >= 0 {
                        return Ok((ResolvedExpr::Ast(in_node), true));
                    }
                    if index != -1 {
                        let field_idx = index as usize;
                        let ret = self.fields[field_idx]
                            .expr()
                            .expect("resolved select field has expr");
                        accept_agg_extractor(&mut extractor, ret);
                        if !extractor.agg_funcs.is_empty() {
                            err = Some(ErrIllegalReference.gen_with_stack_by_args(go_args![
                                column_name_orig_col_name(v),
                                "reference to group function"
                            ]));
                        } else if has_window_flag(ret) {
                            err = Some(ErrIllegalReference.gen_with_stack_by_args(go_args![
                                column_name_orig_col_name(v),
                                "reference to window function"
                            ]));
                        } else {
                            if let Some(FieldExpr::Ast(Expr::ParamMarker(pm))) =
                                &self.fields[field_idx].expr
                            {
                                self.use_as_value_in_gby.insert(ByAddr::new(&**pm));
                            }
                            if !is_root {
                                self.col_replacements.insert(ByAddr::new(&**v), field_idx);
                            }
                            return Ok((ResolvedExpr::Field(field_idx), true));
                        }
                    }
                    self.err = err;
                    return Ok((ResolvedExpr::Ast(in_node), false));
                }
            }
            Expr::Position(v) => return self.leave_position(v, in_node),
            Expr::Values(v)
                if v.name.o.is_empty() && v.table.o.is_empty() && v.schema.o.is_empty() =>
            {
                self.err = Some(
                    ErrUnknownColumn.gen_with_stack_by_args(go_args!["", "VALUES() function"]),
                );
            }
            _ => {}
        }
        Ok((ResolvedExpr::Ast(in_node), true))
    }

    /// The `*ast.PositionExpr` arm of `Leave`. `in_node` is what the walk returns when the
    /// position does not resolve: the parser's PositionExpr, or the `?` a PositionExpr was
    /// built from, whose rewrite gives the same NULL constant as Go's PositionExpr
    /// (`positionToScalarFunc` leaves the marker's constant on the stack when it is NULL).
    // go-part: gbyResolver.Leave
    fn leave_position(
        &mut self,
        v: &ast::PositionExpr,
        in_node: &'ast Expr,
    ) -> Result<(ResolvedExpr<'ast>, bool), Error> {
        let mut extractor = AggregateFuncExtractor {
            skip_agg_map: self.skip_agg_map.keys().copied().collect(),
            agg_funcs: Vec::new(),
        };
        let (pos, is_null) = match pos_from_position_expr(self.ctx, v) {
            Ok(v) => v,
            Err(e) if blocked_by(&e).is_some() => return Err(e),
            Err(_) => {
                self.err = Some(ErrUnknown.gen_with_stack_by_args(go_args![]));
                return Ok((ResolvedExpr::Ast(in_node), false));
            }
        };
        if is_null {
            return Ok((ResolvedExpr::Ast(in_node), false));
        }
        if pos < 1 || pos as usize > self.fields.len() {
            self.err = Some(Error::plain(format!(
                "Unknown column '{pos}' in 'group statement'"
            )));
            return Ok((ResolvedExpr::Ast(in_node), false));
        }
        let field_idx = pos as usize - 1;
        let ret = self.fields[field_idx]
            .expr()
            .expect("resolved select field has expr");
        accept_agg_extractor(&mut extractor, ret);
        if !extractor.agg_funcs.is_empty() || has_window_flag(ret) {
            let field_name = if !self.fields[field_idx].as_name.o.is_empty() {
                self.fields[field_idx].as_name.o.clone()
            } else {
                self.fields[field_idx].text.to_string()
            };
            self.err = Some(ErrWrongGroupField.gen_with_stack_by_args(go_args![field_name]));
            return Ok((ResolvedExpr::Ast(in_node), false));
        }
        Ok((ResolvedExpr::Field(field_idx), true))
    }
}

impl<'ast> PlanBuilder<'ast> {
    /// resolveHavingAndOrderBy will process aggregate functions and resolve the columns that don't exist in select fields.
    /// If we found some columns that are not in select fields, we will append it to select fields and update the colMapper.
    /// When we rewrite the order by / having expression, we will find column in map at first.
    ///
    /// Returns the aggregate mappers of HAVING and ORDER BY, the select fields with auxiliary
    /// fields appended, and the immutable-AST column replacement map for columns inside
    /// aggregates.
    // go: PlanBuilder.resolveHavingAndOrderBy L1 [M-CTX]
    #[allow(clippy::type_complexity)]
    pub fn resolve_having_and_order_by(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        sel: &'ast ast::SelectStmt,
        p: PlanId,
        fields: Vec<SelectFieldW<'ast>>,
        resolved_gby_items: &[ResolvedExpr<'ast>],
        gby_col_replacements: &HashMap<ByAddr<'ast, ast::ColumnName>, usize>,
    ) -> Result<
        (
            AggMapper<'ast>,
            AggMapper<'ast>,
            Vec<SelectFieldW<'ast>>,
            HashMap<ByAddr<'ast, ast::ColumnName>, usize>,
        ),
        Error,
    > {
        let mut agg_col_replacements = HashMap::new();
        let mut extractor = HavingWindowAndOrderbyExprResolver {
            in_agg_func: false,
            in_window_func: false,
            in_window_spec: false,
            in_expr: false,
            p,
            arena: &ctx.arena,
            select_fields: fields,
            agg_mapper: AggMapper::new(),
            col_mapper: &mut self.col_mapper,
            agg_col_replacements: &mut agg_col_replacements,
            gby_items: resolved_gby_items,
            gby_col_replacements,
            outer_names: &self.outer_names,
            cur_clause: ClauseCode::UnknowClause,
            prev_clause: Vec::new(),
        };
        // Extract agg funcs from having clause.
        if let Some(h) = &sel.having {
            extractor.cur_clause = ClauseCode::HavingClause;
            extractor.accept(&h.expr)?;
        }
        let having_agg_mapper = std::mem::take(&mut extractor.agg_mapper);
        // Extract agg funcs from order by clause.
        if let Some(o) = &sel.order_by {
            extractor.cur_clause = ClauseCode::OrderByClause;
            for item in &o.items {
                extractor.in_expr = false;
                if has_window_flag(&item.expr) {
                    continue;
                }
                extractor.accept(&item.expr)?;
            }
        }
        let order_agg_mapper = std::mem::take(&mut extractor.agg_mapper);
        let mut fields = extractor.select_fields;
        // this part is used to fetch correlated column from sub-query item in order-by clause, and append the origin
        // auxiliary select filed in select list, otherwise, sub-query itself won't get the name resolved in outer schema.
        if let Some(o) = &sel.order_by {
            let origin_col_priv = self.check_col_priv;
            self.check_col_priv = CheckSelectColumnPrivOption::ReportColumnErrOption;
            let res: Result<(), Error> = (|| {
                for by_item in &o.items {
                    if let Expr::Subquery(_) = &by_item.expr {
                        // correlated agg will be extracted completely latter.
                        let (_, np) = self.rewrite_in_plan(
                            ctx,
                            VisitExpr::Ast(&by_item.expr),
                            p,
                            None,
                            true,
                        )?;
                        let correlated_cols = extract_correlated_cols4_logical_plan(&ctx.arena, np);
                        for cone in correlated_cols {
                            let col_name =
                                find_column_name_by_unique_id(&ctx.arena, p, cone.column.unique_id);
                            if let Some(col_name) = col_name {
                                let mut dup = false;
                                for field in &fields {
                                    if let Some(Expr::Column(c)) = field.expr()
                                        && column_name_match(c, &col_name)
                                        && field.as_name.l().is_empty()
                                    {
                                        // deduplicate select fields: don't append it once it already has one.
                                        dup = true;
                                        break;
                                    }
                                }
                                if !dup {
                                    fields.push(SelectFieldW::auxiliary(FieldExpr::Built(
                                        Box::new(Expr::Column(Box::new(col_name))),
                                    )));
                                }
                            }
                        }
                    }
                }
                Ok(())
            })();
            self.check_col_priv = origin_col_priv;
            res?;
        }
        Ok((
            having_agg_mapper,
            order_agg_mapper,
            fields,
            agg_col_replacements,
        ))
    }

    // go: PlanBuilder.tblInfoFromCol L2 (read-only ExtractTableList; b.isCreateView is D09.15)
    fn tbl_info_from_col(
        &self,
        from: ResultSetRef<'_>,
        name: &FieldName,
    ) -> Result<Option<Arc<TableInfo>>, Error> {
        let table_list = extract_table_list(from, self.resolve_ctx.as_ref(), true);
        for field in table_list {
            if field.name.l == name.tbl_name.l {
                if let Some(tbl_info) = field.table_info {
                    return Ok(Some(tbl_info));
                }
                // when the Select is inside a view, it's not pre-processed, tnW is nil.
                // (b.isCreateView is CREATE VIEW's, D09.15.)
                if let Some(is) = &self.is {
                    match is.0.table_by_name(&name.db_name, &name.tbl_name) {
                        Ok(tbl_info) => return Ok(Some(tbl_info)),
                        Err(e)
                            if blocked_by(&e).is_some()
                                || tidb_base::incompatible_metadata::is_incompatible_metadata(
                                    &e,
                                )
                                || crate::core::plan_cache_utils::is_table_not_resident(&e)
                                    .is_some() =>
                        {
                            return Err(e);
                        }
                        Err(_) => return Ok(None),
                    }
                }
                return Ok(None);
            }
        }
        Ok(None)
    }

    // go: PlanBuilder.checkOnlyFullGroupBy L1
    fn check_only_full_group_by(
        &self,
        arena: &PlanArena,
        p: PlanId,
        sel: &'ast ast::SelectStmt,
        fields: &[SelectFieldW<'ast>],
        resolved_gby_items: &[ResolvedExpr<'ast>],
        gby_col_replacements: &HashMap<ByAddr<'ast, ast::ColumnName>, usize>,
    ) -> Result<(), Error> {
        if sel.group_by.is_some() {
            self.check_only_full_group_by_with_group_clause(
                arena,
                p,
                sel,
                fields,
                resolved_gby_items,
                gby_col_replacements,
            )
        } else {
            self.check_only_full_group_by_with_out_group_clause(arena, p, sel, fields)
        }
    }

    // go: PlanBuilder.checkOnlyFullGroupByWithGroupClause L2 (deterministic iteration order, M-MAPORDER)
    fn check_only_full_group_by_with_group_clause(
        &self,
        arena: &PlanArena,
        p: PlanId,
        sel: &'ast ast::SelectStmt,
        fields: &[SelectFieldW<'ast>],
        resolved_gby_items: &[ResolvedExpr<'ast>],
        gby_col_replacements: &HashMap<ByAddr<'ast, ast::ColumnName>, usize>,
    ) -> Result<(), Error> {
        let mut gby_or_single_value_col_names: HashSet<FieldNamePtr> =
            HashSet::with_capacity(fields.len());
        let mut gby_exprs: Vec<&Expr> = Vec::with_capacity(fields.len());
        for by_item in resolved_gby_items {
            let mut expr = get_inner_from_parentheses_and_unary_plus(by_item.get(fields));
            if let Expr::Column(c) = expr
                && let Some(&idx) = gby_col_replacements.get(&node_addr(&**c))
            {
                expr = get_inner_from_parentheses_and_unary_plus(
                    fields[idx].expr().expect("resolved field has expr"),
                );
            }
            if let Expr::Column(col_expr) = expr {
                add_gby_or_single_value_col_name(
                    arena,
                    p,
                    col_expr,
                    &mut gby_or_single_value_col_names,
                )?;
            } else {
                gby_exprs.push(expr);
            }
        }
        // MySQL permits a nonaggregate column not named in a GROUP BY clause when ONLY_FULL_GROUP_BY SQL mode is enabled,
        // provided that this column is limited to a single value.
        extract_singe_value_col_names_from_where(
            arena,
            p,
            sel.where_.as_ref(),
            &mut gby_or_single_value_col_names,
        )?;

        let mut not_in_gby_or_single_value_col_names = OrderedErrExprLocMap::default();
        for (offset, field) in fields.iter().enumerate() {
            if field.auxiliary {
                continue;
            }
            if let Some(fexpr) = field.expr() {
                check_expr_in_group_by_or_is_single_value(
                    arena,
                    p,
                    get_inner_from_parentheses_and_unary_plus(fexpr),
                    offset,
                    ErrExprInSelect,
                    &gby_or_single_value_col_names,
                    &gby_exprs,
                    fields,
                    gby_col_replacements,
                    &mut not_in_gby_or_single_value_col_names,
                )?;
            }
        }

        if let Some(o) = &sel.order_by {
            for (offset, item) in o.items.iter().enumerate() {
                if let Expr::Column(col_name) = &item.expr {
                    let index = resolve_from_select_fields(col_name, fields, false)?;
                    // If the ByItem is in fields list, it has been checked already in above.
                    if index >= 0 {
                        continue;
                    }
                }
                check_expr_in_group_by_or_is_single_value(
                    arena,
                    p,
                    get_inner_from_parentheses_and_unary_plus(&item.expr),
                    offset,
                    ErrExprInOrderBy,
                    &gby_or_single_value_col_names,
                    &gby_exprs,
                    fields,
                    gby_col_replacements,
                    &mut not_in_gby_or_single_value_col_names,
                )?;
            }
        }
        if not_in_gby_or_single_value_col_names.is_empty() {
            return Ok(());
        }

        let where_depends = build_where_func_depend(arena, p, sel.where_.as_ref())?;
        let from_ref = ResultSetRef::Join(&sel.from.as_ref().expect("sel.from").table_refs);
        let join_depends = self.build_join_func_depend(arena, p, from_ref)?;
        let rollup = sel.group_by.as_ref().is_some_and(|g| g.rollup);
        let mut tbl_map: HashSet<usize> =
            HashSet::with_capacity(not_in_gby_or_single_value_col_names.entries.len());
        for (_, name, err_expr_loc) in not_in_gby_or_single_value_col_names.entries {
            let Some(tbl_info) = self.tbl_info_from_col(from_ref, &name)? else {
                continue;
            };
            let tbl_key = Arc::as_ptr(&tbl_info) as usize;
            if tbl_map.contains(&tbl_key) {
                continue;
            }
            if check_col_func_depend(
                arena,
                p,
                &name,
                &tbl_info,
                &gby_or_single_value_col_names,
                &where_depends,
                &join_depends,
            )? {
                tbl_map.insert(tbl_key);
                continue;
            }
            match err_expr_loc.loc {
                ErrExprInSelect => {
                    if rollup {
                        return Err(
                            ErrFieldInGroupingNotGroupBy.gen_with_stack_by_args(go_args![
                                (err_expr_loc.offset + 1).to_string()
                            ]),
                        );
                    }
                    // OrigColName is empty for derived-table columns (e.g. aliased aggregates
                    // like `MAX(...) AS col2`). Fall back to ColName so the error message
                    // includes the full identifier rather than the truncated "tbl." form.
                    let col_part = if name.orig_col_name.o.is_empty() {
                        name.col_name.o.as_str()
                    } else {
                        name.orig_col_name.o.as_str()
                    };
                    let mut col_ref = format!("{}.{}", name.tbl_name.o, col_part);
                    if !name.db_name.o.is_empty() {
                        col_ref = format!("{}.{}", name.db_name.o, col_ref);
                    }
                    return Err(ErrFieldNotInGroupBy.gen_with_stack_by_args(go_args![
                        err_expr_loc.offset as i64 + 1,
                        err_expr_loc.loc,
                        col_ref
                    ]));
                }
                ErrExprInOrderBy => {
                    // Go passes `sel.OrderBy.Items[errExprLoc.Offset].Expr.Text()`, which is
                    // always empty in v8.5.8 because parser does not call SetText on ORDER BY
                    // item expressions (go-bug-kept, #429, D09.4 spec §8 item 4).
                    return Err(ErrFieldNotInGroupBy.gen_with_stack_by_args(go_args![
                        err_expr_loc.offset as i64 + 1,
                        err_expr_loc.loc,
                        ""
                    ]));
                }
                _ => return Ok(()),
            }
        }
        Ok(())
    }

    // go: PlanBuilder.checkOnlyFullGroupByWithOutGroupClause L2 (a blocked error of FindFieldName is returned, not turned into ErrMixOfGroupFuncAndFields)
    fn check_only_full_group_by_with_out_group_clause(
        &self,
        arena: &PlanArena,
        p: PlanId,
        sel: &ast::SelectStmt,
        fields: &[SelectFieldW<'_>],
    ) -> Result<(), Error> {
        let mut resolver = ColResolverForOnlyFullGroupBy {
            non_agg_cols: Vec::new(),
            expr_idx: 0,
            non_agg_col_idxs: Vec::new(),
            has_agg_func_or_any_value: false,
            first_order_by_agg_col_idx: -1,
            cur_clause: ClauseCode::FieldList,
        };
        for (idx, field) in fields.iter().enumerate() {
            resolver.expr_idx = idx;
            if let Some(e) = field.expr() {
                resolver.accept(e);
            }
        }
        if !resolver.non_agg_cols.is_empty() {
            if let Some(h) = &sel.having {
                // Go leaves curClause=FieldList and exprIdx at the last SELECT field index
                // when walking HAVING (go-bug-kept, #428, D09.4 spec §8 item 3).
                resolver.accept(&h.expr);
            }
            if let Some(o) = &sel.order_by {
                resolver.cur_clause = ClauseCode::OrderByClause;
                for (idx, by_item) in o.items.iter().enumerate() {
                    resolver.expr_idx = idx;
                    resolver.accept(&by_item.expr);
                }
            }
        }
        if resolver.first_order_by_agg_col_idx != -1 && !resolver.non_agg_cols.is_empty() {
            // SQL like `select a from t where a = 1 order by count(b)` is illegal.
            return Err(ErrAggregateOrderNonAggQuery
                .gen_with_stack_by_args(go_args![resolver.first_order_by_agg_col_idx + 1]));
        }
        if !resolver.has_agg_func_or_any_value || resolver.non_agg_cols.is_empty() {
            return Ok(());
        }
        let mut single_value_col_names: HashSet<FieldNamePtr> =
            HashSet::with_capacity(fields.len());
        extract_singe_value_col_names_from_where(
            arena,
            p,
            sel.where_.as_ref(),
            &mut single_value_col_names,
        )?;
        let where_depends = build_where_func_depend(arena, p, sel.where_.as_ref())?;
        let from_ref = ResultSetRef::Join(&sel.from.as_ref().expect("sel.from").table_refs);
        let join_depends = self.build_join_func_depend(arena, p, from_ref)?;
        let output_names = names_of(arena, p);
        let mut tbl_map: HashSet<usize> = HashSet::with_capacity(resolver.non_agg_cols.len());
        for (i, col_name) in resolver.non_agg_cols.iter().enumerate() {
            let idx = match find_field_name(output_names, col_name) {
                Ok(i) => i,
                Err(e) if blocked_by(&e).is_some() => return Err(e),
                Err(_) => -1,
            };
            if idx < 0 {
                return Err(ErrMixOfGroupFuncAndFields.gen_with_stack_by_args(go_args![
                    resolver.non_agg_col_idxs[i] as i64 + 1,
                    col_name.name.o.clone()
                ]));
            }
            let field_name = &output_names[idx as usize];
            if single_value_col_names.contains(&field_name_ptr(field_name)) {
                continue;
            }
            let Some(tbl_info) = self.tbl_info_from_col(from_ref, field_name)? else {
                continue;
            };
            let tbl_key = Arc::as_ptr(&tbl_info) as usize;
            if tbl_map.contains(&tbl_key) {
                continue;
            }
            if check_col_func_depend(
                arena,
                p,
                field_name,
                &tbl_info,
                &single_value_col_names,
                &where_depends,
                &join_depends,
            )? {
                tbl_map.insert(tbl_key);
                continue;
            }
            return Err(ErrMixOfGroupFuncAndFields.gen_with_stack_by_args(go_args![
                resolver.non_agg_col_idxs[i] as i64 + 1,
                col_name.name.o.clone()
            ]));
        }
        Ok(())
    }

    /// resolveGbyExprs resolves group by expressions from the group by clause of a select statement.
    /// Returns `(gby_exprs, resolved_gby_items, gby_col_replacements)`:
    /// - `gby_exprs` is passed to `rewrite_gby_exprs`.
    /// - `resolved_gby_items` mirrors Go's in-place update of `gby.Items[i].Expr` when `!isParam`.
    /// - `gby_col_replacements` stores inner column-alias replacements for an immutable AST.
    // go: PlanBuilder.resolveGbyExprs L2 (immutable AST returns gby_exprs, resolved_gby_items and gby_col_replacements)
    #[allow(clippy::type_complexity)]
    pub fn resolve_gby_exprs(
        &mut self,
        ctx: &PlanCtx<'_>,
        p: PlanId,
        gby: &'ast ast::GroupByClause,
        fields: &[SelectFieldW<'ast>],
    ) -> Result<
        (
            Vec<ResolvedExpr<'ast>>,
            Vec<ResolvedExpr<'ast>>,
            HashMap<ByAddr<'ast, ast::ColumnName>, usize>,
        ),
        Error,
    > {
        self.cur_clause = ClauseCode::GroupByClause;
        let origin_col_priv = self.check_col_priv;
        self.check_col_priv = CheckSelectColumnPrivOption::ReportColumnErrOption;
        let res = self.resolve_gby_exprs_inner(ctx, p, gby, fields);
        self.check_col_priv = origin_col_priv;
        res
    }

    // go-part: PlanBuilder.resolveGbyExprs
    #[allow(clippy::type_complexity)]
    fn resolve_gby_exprs_inner(
        &mut self,
        ctx: &PlanCtx<'_>,
        p: PlanId,
        gby: &'ast ast::GroupByClause,
        fields: &[SelectFieldW<'ast>],
    ) -> Result<
        (
            Vec<ResolvedExpr<'ast>>,
            Vec<ResolvedExpr<'ast>>,
            HashMap<ByAddr<'ast, ast::ColumnName>, usize>,
        ),
        Error,
    > {
        let mut exprs = Vec::with_capacity(gby.items.len());
        let mut resolved_items = Vec::with_capacity(gby.items.len());
        let mut col_replacements = HashMap::new();
        let mut names = names_of(&ctx.arena, p);
        // findJoinFullSchema walks through transparent wrappers (LogicalSelection)
        // and handles both LogicalJoin and LogicalApply, so GROUP BY resolution sees
        // redundant USING/NATURAL JOIN columns even when a Selection sits above the join.
        // (The resolver reads no schema, only the names.)
        if let Some((_, full_names)) = find_join_full_schema(&ctx.arena, p) {
            names = full_names;
        }
        let in_execute = ctx.vars.stmt_ctx().in_prepared_plan_building;
        let mut resolver = GbyResolver {
            ctx: &*ctx.expr_ctx,
            in_execute,
            fields,
            names,
            err: None,
            in_expr: false,
            is_param: false,
            skip_agg_map: &self.correlated_agg_mapper,
            expr_depth: 0,
            use_as_value_in_gby: HashSet::new(),
            col_replacements: &mut col_replacements,
        };
        for item in &gby.items {
            let ret_expr = resolver.resolve_item(&item.expr)?;
            if !resolver.is_param {
                resolved_items.push(ret_expr);
            } else {
                resolved_items.push(ResolvedExpr::Ast(&item.expr));
            }
            exprs.push(ret_expr);
        }
        Ok((exprs, resolved_items, col_replacements))
    }

    // go: PlanBuilder.rewriteGbyExprs L2 (R29: enables privilege-check-only column visits during GROUP BY rewrites when caller had NoCheckOption; Go v8.5.8 guarded resolveGbyExprs instead, where no expression rewriting runs)
    pub fn rewrite_gby_exprs(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        p: PlanId,
        gby: &ast::GroupByClause,
        items: &[ResolvedExpr<'ast>],
        fields: &[SelectFieldW<'ast>],
        gby_col_replacements: &HashMap<ByAddr<'ast, ast::ColumnName>, usize>,
    ) -> Result<(PlanId, Vec<ExprRef>, bool), Error> {
        let origin_col_priv = self.check_col_priv;
        if origin_col_priv == CheckSelectColumnPrivOption::NoCheckOption {
            self.check_col_priv = CheckSelectColumnPrivOption::ReportColumnErrCheckOnlyOption;
        }
        let res = self.rewrite_gby_exprs_inner(ctx, p, gby, items, fields, gby_col_replacements);
        self.check_col_priv = origin_col_priv;
        res
    }

    // go-part: PlanBuilder.rewriteGbyExprs
    fn rewrite_gby_exprs_inner(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        mut p: PlanId,
        gby: &ast::GroupByClause,
        items: &[ResolvedExpr<'ast>],
        fields: &[SelectFieldW<'ast>],
        gby_col_replacements: &HashMap<ByAddr<'ast, ast::ColumnName>, usize>,
    ) -> Result<(PlanId, Vec<ExprRef>, bool), Error> {
        let mut exprs = Vec::with_capacity(gby.items.len());
        let col_repl_map: ColReplacements<'_, 'ast> = gby_col_replacements
            .iter()
            .filter_map(|(k, &idx)| fields.get(idx)?.visit_expr().map(|e| (*k, e)))
            .collect();
        let col_repl = (!col_repl_map.is_empty()).then_some(&col_repl_map);

        for item in items {
            let expr_node = item.visit(fields);
            let (expr, np) = self
                .rewrite_with_preprocess_in_plan(ctx, expr_node, p, None, None, col_repl, true)?;
            p = np;
            let expr = expr.expect("asScalar rewrite returns an expression");
            exprs.push(expr);
        }
        Ok((p, exprs, gby.rollup))
    }

    /// extractCorrelatedAggFuncs extracts correlated aggregates which belong to outer query
    /// from aggregate function list.
    // go: PlanBuilder.extractCorrelatedAggFuncs L1 [M-CTX]
    fn extract_correlated_agg_funcs(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        p: PlanId,
        agg_funcs: &[(&'ast ast::AggregateFuncExpr, &'ast Expr)],
    ) -> Result<Vec<(&'ast ast::AggregateFuncExpr, &'ast Expr)>, Error> {
        let mut outer = Vec::new();
        let mut cor_cols = Vec::with_capacity(agg_funcs.len());
        let mut cols = Vec::with_capacity(agg_funcs.len());
        let mut agg_mapper: AggMapper<'ast> = AggMapper::new();
        let origin_col_priv = self.check_col_priv;
        self.check_col_priv = CheckSelectColumnPrivOption::ReportColumnErrOption;
        let no_decorrelate = ctx.vars.enable_no_decorrelate_in_select;
        let res: Result<(), Error> = (|| {
            for &(agg, agg_expr) in agg_funcs {
                for arg in &agg.args {
                    let (expr, _) =
                        self.rewrite_in_plan(ctx, VisitExpr::Ast(arg), p, Some(&agg_mapper), true)?;
                    if let Some(expr) = expr {
                        cor_cols.extend(extract_cor_columns(&expr));
                        cols.extend(extract_columns(&expr));
                    }
                }
                // If decorrelation is disabled, don't extract correlated aggregates
                if no_decorrelate && !cor_cols.is_empty() {
                    cor_cols.clear();
                    cols.clear();
                    continue;
                }
                if !cor_cols.is_empty() && cols.is_empty() {
                    outer.push((agg, agg_expr));
                }
                agg_mapper.insert(ByAddr::new(agg), -1);
                cor_cols.clear();
                cols.clear();
            }
            Ok(())
        })();
        self.check_col_priv = origin_col_priv;
        res?;
        Ok(outer)
    }

    /// resolveCorrelatedAggregates finds and collects all correlated aggregates which should
    /// be evaluated in the outer query from all the sub-queries inside SELECT fields, HAVING,
    /// and ORDER BY.
    // go: PlanBuilder.resolveCorrelatedAggregates L1 [M-CTX]
    fn resolve_correlated_aggregates(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        sel: &'ast ast::SelectStmt,
        p: PlanId,
        fields: &mut Vec<SelectFieldW<'ast>>,
    ) -> Result<HashMap<ByAddr<'ast, ast::AggregateFuncExpr>, usize>, Error> {
        let mut resolver = CorrelatedAggregateResolver {
            b: self,
            outer_plan: Some(p),
            correlated_agg_funcs: Vec::new(),
        };
        let mut correlated_agg_list: Vec<(&'ast ast::AggregateFuncExpr, &'ast Expr)> = Vec::new();
        for field in fields.iter() {
            if let Some(FieldExpr::Ast(e)) = field.expr {
                resolver.accept_expr(ctx, e)?;
            }
            correlated_agg_list.extend_from_slice(&resolver.correlated_agg_funcs);
        }
        if let Some(h) = &sel.having {
            resolver.accept_expr(ctx, &h.expr)?;
            correlated_agg_list.extend_from_slice(&resolver.correlated_agg_funcs);
        }
        if let Some(o) = &sel.order_by {
            for item in &o.items {
                resolver.accept_expr(ctx, &item.expr)?;
                correlated_agg_list.extend_from_slice(&resolver.correlated_agg_funcs);
            }
        }
        let mut correlated_agg_map: HashMap<ByAddr<'ast, ast::AggregateFuncExpr>, usize> =
            HashMap::new();
        for (agg_func, agg_expr) in correlated_agg_list {
            let mut seen: HashSet<FieldNamePtr> = HashSet::new();
            let mut cols: Vec<Arc<FieldName>> = Vec::new();
            all_col_from_agg_expr_node(&ctx.arena, p, agg_expr, &mut seen, &mut cols);
            for k in cols {
                let col_name = column_name_of(&k);
                // Add the column referred in the agg func into the select list. So that we can resolve the agg func correctly.
                // And we need set the AuxiliaryColInAgg to true to help our only_full_group_by checker work correctly.
                let mut sf = SelectFieldW::auxiliary(FieldExpr::Built(Box::new(Expr::Column(
                    Box::new(col_name),
                ))));
                sf.auxiliary_col_in_agg = true;
                fields.push(sf);
            }
            let idx = fields.len();
            correlated_agg_map.insert(ByAddr::new(agg_func), idx);
            let mut sf = SelectFieldW::auxiliary(FieldExpr::Ast(agg_expr));
            sf.as_name = ast::CIStr::new(format!("sel_subq_agg_{idx}"));
            fields.push(sf);
        }
        Ok(correlated_agg_map)
    }

    // go: PlanBuilder.unfoldWildStar L1
    fn unfold_wild_star(
        &self,
        arena: &PlanArena,
        p: PlanId,
        select_fields: Vec<SelectFieldW<'ast>>,
    ) -> Result<Vec<SelectFieldW<'ast>>, Error> {
        // Extract FullSchema/FullNames from LogicalJoin or LogicalApply (which embeds LogicalJoin).
        let (full_schema, full_names) = if let Some(x) = arena.downcast_ref::<LogicalJoin>(p) {
            (x.full_schema.as_ref(), Some(&x.full_names))
        } else if let Some(x) = arena.downcast_ref::<LogicalApply>(p) {
            (x.join.full_schema.as_ref(), Some(&x.join.full_names))
        } else {
            (None, None)
        };
        let mut result_list = Vec::with_capacity(select_fields.len().max(2));
        for (i, field) in select_fields.into_iter().enumerate() {
            let Some(wild_card) = field.wild_card else {
                result_list.push(field);
                continue;
            };
            if wild_card.table.l().is_empty() && i > 0 {
                return Err(ErrInvalidWildCard.clone());
            }
            let mut list =
                unfold_wild_star(wild_card, names_of(arena, p), &schema_of(arena, p).columns);
            // For sql like `select t1.*, t2.* from t1 join t2 using(a)` or `select t1.*, t2.* from t1 natual join t2`,
            // the schema of the Join doesn't contain enough columns because the join keys are coalesced in this schema.
            // We should collect the columns from the FullSchema.
            if let (Some(full_schema), Some(full_names)) = (full_schema, full_names)
                && !wild_card.table.l().is_empty()
            {
                list = unfold_wild_star(wild_card, full_names, &full_schema.columns);
            }
            if list.is_empty() {
                return Err(ErrBadTable.gen_with_stack_by_args(go_args![wild_card.table.o.clone()]));
            }
            result_list.extend(list);
        }
        Ok(result_list)
    }

    // go: PlanBuilder.popVisitInfo L1
    pub fn pop_visit_info(&mut self) {
        if self.visit_info.is_empty() {
            return;
        }
        self.visit_info.pop();
    }
}

// go: unfoldWildStar L1
fn unfold_wild_star<'a>(
    wild_card: &ast::WildCardField,
    output_name: &[Arc<FieldName>],
    column: &[Arc<Column>],
) -> Vec<SelectFieldW<'a>> {
    let mut result_list = Vec::with_capacity(output_name.len());
    let (db_name, tbl_name) = (wild_card.schema.l(), wild_card.table.l());
    for (i, name) in output_name.iter().enumerate() {
        let col = &column[i];
        if col.is_hidden {
            continue;
        }
        if (db_name.is_empty() || db_name == name.db_name.l)
            && (tbl_name.is_empty() || tbl_name == name.tbl_name.l)
            && col.id != ExtraHandleID as i64
            && col.id != ExtraPhysTblID as i64
        {
            let col_name = column_name_of(name);
            // colName.SetType(col.GetStaticType()): the AST type of a column name is not read.
            let mut field = SelectFieldW::auxiliary(FieldExpr::Built(Box::new(Expr::Column(
                Box::new(col_name),
            ))));
            field.auxiliary = false;
            field.is_unfold_from_wild_card = true;
            field.text = Cow::Owned(name.col_name.o.clone());
            result_list.push(field);
        }
    }
    result_list
}

/// addAliasName adds an alias to each select field when a view is created (`capFlag &
/// canExpandAST`, set only by CREATE VIEW).
// glue: stub of PlanBuilder.addAliasName, blocked-by:D09.15 (CREATE VIEW)
pub fn add_alias_name() -> Result<(), Error> {
    Err(blocked("D09.15", "addAliasName (CREATE VIEW)"))
}

/// Extract `(&AggregateFuncExpr, &Expr)` pairs from `expr` skipping `skip_agg_map` and
/// `SubqueryExpr` subtrees, matching [`AggregateFuncExtractor`].
// glue: AggregateFuncExtractor paired with its wrapping ast::Expr for immutable-AST pointer identity
fn extract_agg_expr_pairs<'a>(
    skip: &HashMap<ByAddr<'a, ast::AggregateFuncExpr>, Arc<CorrelatedColumn>>,
    expr: &'a Expr,
    out: &mut Vec<(&'a ast::AggregateFuncExpr, &'a Expr)>,
) {
    if matches!(expr, Expr::Subquery(_)) {
        return;
    }
    for c in expr_children(expr) {
        extract_agg_expr_pairs(skip, c, out);
    }
    match expr {
        Expr::Aggregate(a) => {
            if let Some(o) = &a.order {
                for item in &o.items {
                    extract_agg_expr_pairs(skip, &item.expr, out);
                }
            }
            if !skip.contains_key(&ByAddr::new(&**a)) {
                out.push((a, expr));
            }
        }
        Expr::Window(w) => {
            if let Some(pb) = &w.spec.partition_by {
                for item in &pb.items {
                    extract_agg_expr_pairs(skip, &item.expr, out);
                }
            }
            if let Some(ob) = &w.spec.order_by {
                for item in &ob.items {
                    extract_agg_expr_pairs(skip, &item.expr, out);
                }
            }
            if let Some(fr) = &w.spec.frame {
                if let Some(e) = &fr.extent.start.expr {
                    extract_agg_expr_pairs(skip, e, out);
                }
                if let Some(e) = &fr.extent.end.expr {
                    extract_agg_expr_pairs(skip, e, out);
                }
            }
        }
        _ => {}
    }
}

/// correlatedAggregateResolver visits Expr tree.
/// It finds and collects all correlated aggregates which should be evaluated in the outer query.
struct CorrelatedAggregateResolver<'b, 'ast> {
    b: &'b mut PlanBuilder<'ast>,
    outer_plan: Option<PlanId>,
    correlated_agg_funcs: Vec<(&'ast ast::AggregateFuncExpr, &'ast Expr)>,
}

impl<'ast> CorrelatedAggregateResolver<'_, 'ast> {
    // glue: ast.Node.Accept for correlatedAggregateResolver
    fn accept_expr(&mut self, ctx: &mut PlanCtx<'_>, e: &'ast Expr) -> Result<(), Error> {
        match e {
            Expr::Subquery(sq) => self.accept_result_set_node(ctx, &sq.query),
            _ => {
                for c in expr_children(e) {
                    self.accept_expr(ctx, c)?;
                }
                match e {
                    Expr::Aggregate(a) => {
                        if let Some(o) = &a.order {
                            for item in &o.items {
                                self.accept_expr(ctx, &item.expr)?;
                            }
                        }
                    }
                    Expr::Window(w) => {
                        if let Some(pb) = &w.spec.partition_by {
                            for item in &pb.items {
                                self.accept_expr(ctx, &item.expr)?;
                            }
                        }
                        if let Some(ob) = &w.spec.order_by {
                            for item in &ob.items {
                                self.accept_expr(ctx, &item.expr)?;
                            }
                        }
                        if let Some(fr) = &w.spec.frame {
                            if let Some(s) = &fr.extent.start.expr {
                                self.accept_expr(ctx, s)?;
                            }
                            if let Some(en) = &fr.extent.end.expr {
                                self.accept_expr(ctx, en)?;
                            }
                        }
                    }
                    _ => {}
                }
                Ok(())
            }
        }
    }

    // glue: ast.Node.Accept for ResultSetNode
    fn accept_result_set_node(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        node: &'ast ast::ResultSetNode,
    ) -> Result<(), Error> {
        match node {
            ast::ResultSetNode::Select(sel) => self.accept_select(ctx, sel),
            ast::ResultSetNode::SetOpr(so) => {
                if let Some(w) = &so.with {
                    for cte in &w.ctes {
                        self.accept_expr(ctx, &cte.query)?;
                    }
                }
                self.accept_set_opr_list(ctx, &so.select_list)?;
                if let Some(ob) = &so.order_by {
                    for item in &ob.items {
                        self.accept_expr(ctx, &item.expr)?;
                    }
                }
                if let Some(lim) = &so.limit {
                    self.accept_expr(ctx, &lim.count)?;
                    if let Some(off) = &lim.offset {
                        self.accept_expr(ctx, off)?;
                    }
                }
                Ok(())
            }
            ast::ResultSetNode::Join(j) => self.accept_join(ctx, j),
            ast::ResultSetNode::TableSource(ts) => self.accept_result_set_node(ctx, &ts.source),
            ast::ResultSetNode::TableName(_) | ast::ResultSetNode::Unported(_) => Ok(()),
        }
    }

    // glue: ast.Node.Accept for SetOprSelectList
    fn accept_set_opr_list(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        list: &'ast ast::SetOprSelectList,
    ) -> Result<(), Error> {
        for s in &list.selects {
            match s {
                ast::SetOprNode::Select(sel) => self.accept_select(ctx, sel)?,
                ast::SetOprNode::List(inner) => self.accept_set_opr_list(ctx, inner)?,
                ast::SetOprNode::Unported(_) => {}
            }
        }
        Ok(())
    }

    // glue: ast.Node.Accept for Join
    fn accept_join(&mut self, ctx: &mut PlanCtx<'_>, j: &'ast ast::Join) -> Result<(), Error> {
        if let Some(l) = &j.left {
            self.accept_result_set_node(ctx, l)?;
        }
        if let Some(r) = &j.right {
            self.accept_result_set_node(ctx, r)?;
        }
        if let Some(on) = &j.on {
            self.accept_expr(ctx, &on.expr)?;
        }
        Ok(())
    }

    // go: correlatedAggregateResolver.Enter L1 [M-CTX]
    // go: correlatedAggregateResolver.Leave L1
    fn accept_select(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        sel: &'ast ast::SelectStmt,
    ) -> Result<(), Error> {
        if let Some(outer_plan) = self.outer_plan {
            let outer_schema = schema_of(&ctx.arena, outer_plan).clone();
            let outer_names = names_of(&ctx.arena, outer_plan).clone();
            self.b.outer_schemas.push(outer_schema);
            self.b.outer_names.push(outer_names);
            self.b.outer_block_expand.push(self.b.current_block_expand);
        }
        let res = self.resolve_select(ctx, sel);
        if self.outer_plan.is_some() {
            self.b.outer_schemas.pop();
            self.b.outer_names.pop();
            self.b.current_block_expand = self.b.outer_block_expand.pop().expect("pushed above");
        }
        res
    }

    // go: correlatedAggregateResolver.resolveSelect L1 [M-CTX]
    fn resolve_select(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        sel: &'ast ast::SelectStmt,
    ) -> Result<(), Error> {
        let saved_outer_ctes_len = self.b.outer_ctes.len();
        if let Some(w) = &sel.with
            && let Err(e) = self.b.build_with(ctx, w)
        {
            self.b.outer_ctes.truncate(saved_outer_ctes_len);
            return Err(e);
        }
        let res = self.resolve_select_body(ctx, sel);
        self.b.outer_ctes.truncate(saved_outer_ctes_len);
        res
    }

    // go-part: correlatedAggregateResolver.resolveSelect
    fn resolve_select_body(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        sel: &'ast ast::SelectStmt,
    ) -> Result<(), Error> {
        // collect correlated aggregate from sub-queries inside FROM clause.
        self.collect_from_table_refs(ctx, sel.from.as_deref())?;
        let p = self.b.build_table_refs(ctx, sel.from.as_deref())?;

        let client_enc = self
            .b
            .client_enc
            .unwrap_or(tidb_parser::gocharset::encoding::Encoding::UTF8);
        let fields: Vec<SelectFieldW<'ast>> = sel
            .fields
            .fields
            .iter()
            .map(|f| SelectFieldW::of_ast(f, self.b.raw_sql, client_enc))
            .collect();
        let mut fields = self.b.unfold_wild_star(&ctx.arena, p, fields)?;

        let has_window_func_field = self.b.detect_select_window(sel);
        if has_window_func_field {
            let (_, new_fields, _) = self.b.resolve_window_function(ctx, sel, p, fields)?;
            fields = new_fields;
        }

        let gby_items: Vec<ResolvedExpr<'ast>> = sel
            .group_by
            .as_deref()
            .map(|g| {
                g.items
                    .iter()
                    .map(|it| ResolvedExpr::Ast(&it.expr))
                    .collect()
            })
            .unwrap_or_default();
        let empty_repl = HashMap::new();
        let (_, _, mut fields, _) =
            self.b
                .resolve_having_and_order_by(ctx, sel, p, fields, &gby_items, &empty_repl)?;

        // find and collect correlated aggregates recursively in sub-queries
        let _ = self
            .b
            .resolve_correlated_aggregates(ctx, sel, p, &mut fields)?;

        // collect from SELECT fields, HAVING, ORDER BY and window functions
        let has_agg = self.b.detect_select_agg(sel)
            || fields
                .iter()
                .any(|f| f.wild_card.is_none() && f.expr().is_some_and(has_agg_flag));
        if has_agg {
            self.collect_from_select_fields(ctx, p, &fields)?;
        }

        // collect from WHERE
        self.collect_from_where(ctx, p, sel.where_.as_ref())?;

        // collect from GROUP BY
        self.collect_from_group_by(ctx, p, sel.group_by.as_deref())?;

        // restore the sub-query
        self.b.handle_helper.pop_map();
        Ok(())
    }

    // go: correlatedAggregateResolver.collectFromTableRefs L1 [M-CTX]
    fn collect_from_table_refs(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        from: Option<&'ast ast::TableRefsClause>,
    ) -> Result<(), Error> {
        let Some(from) = from else {
            return Ok(());
        };
        let mut sub_resolver = CorrelatedAggregateResolver {
            b: self.b,
            outer_plan: None,
            correlated_agg_funcs: Vec::new(),
        };
        sub_resolver.accept_join(ctx, &from.table_refs)?;
        if !sub_resolver.correlated_agg_funcs.is_empty() {
            self.correlated_agg_funcs
                .extend(sub_resolver.correlated_agg_funcs);
        }
        Ok(())
    }

    // go: correlatedAggregateResolver.collectFromSelectFields L1 [M-CTX]
    fn collect_from_select_fields(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        p: PlanId,
        fields: &[SelectFieldW<'ast>],
    ) -> Result<(), Error> {
        let mut agg_list = Vec::new();
        for f in fields {
            if let Some(FieldExpr::Ast(e)) = f.expr {
                extract_agg_expr_pairs(&self.b.correlated_agg_mapper, e, &mut agg_list);
            }
        }
        self.b.cur_clause = ClauseCode::FieldList;
        match self.b.extract_correlated_agg_funcs(ctx, p, &agg_list) {
            Ok(outer_agg_funcs) => {
                self.correlated_agg_funcs.extend(outer_agg_funcs);
                Ok(())
            }
            Err(e)
                if blocked_by(&e).is_some()
                    || crate::planctx::is_subquery_retry_sentinel(&e)
                    || crate::planctx::is_stats_load_needs_async_wait(&e) =>
            {
                Err(e)
            }
            Err(_) => Ok(()),
        }
    }

    // go: correlatedAggregateResolver.collectFromGroupBy L1 [M-CTX]
    fn collect_from_group_by(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        p: PlanId,
        group_by: Option<&'ast ast::GroupByClause>,
    ) -> Result<(), Error> {
        let Some(group_by) = group_by else {
            return Ok(());
        };
        let mut agg_list = Vec::new();
        for item in &group_by.items {
            extract_agg_expr_pairs(&self.b.correlated_agg_mapper, &item.expr, &mut agg_list);
        }
        self.b.cur_clause = ClauseCode::GroupByClause;
        match self.b.extract_correlated_agg_funcs(ctx, p, &agg_list) {
            Ok(outer_agg_funcs) => {
                self.correlated_agg_funcs.extend(outer_agg_funcs);
                Ok(())
            }
            Err(e)
                if blocked_by(&e).is_some()
                    || crate::planctx::is_subquery_retry_sentinel(&e)
                    || crate::planctx::is_stats_load_needs_async_wait(&e) =>
            {
                Err(e)
            }
            Err(_) => Ok(()),
        }
    }

    // go: correlatedAggregateResolver.collectFromWhere L1 [M-CTX]
    fn collect_from_where(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        p: PlanId,
        where_: Option<&'ast Expr>,
    ) -> Result<(), Error> {
        let Some(where_) = where_ else {
            return Ok(());
        };
        let mut agg_list = Vec::new();
        extract_agg_expr_pairs(&self.b.correlated_agg_mapper, where_, &mut agg_list);
        self.b.cur_clause = ClauseCode::WhereClause;
        let outer_agg_funcs = self.b.extract_correlated_agg_funcs(ctx, p, &agg_list)?;
        self.correlated_agg_funcs.extend(outer_agg_funcs);
        Ok(())
    }
}

/// Collects top-level subquery AST expressions (`Subquery`, `ExistsSubquery`,
/// `CompareSubquery`, `PatternIn` with a subquery `sel`) without descending into them.
struct SubqueryExprExtractor<'a> {
    exprs: Vec<&'a Expr>,
}

impl<'a> SubqueryExprExtractor<'a> {
    /// Enter implements Visitor interface. Returns `skip_children`.
    // go: subqueryExprExtractor.Enter L1
    fn enter(&mut self, n: &'a Expr) -> bool {
        match n {
            Expr::Subquery(_) | Expr::Exists(_) | Expr::CompareSubquery(_) => {
                self.exprs.push(n);
                true
            }
            Expr::PatternIn(subq) => {
                if subq.sel.is_none() {
                    return false;
                }
                self.exprs.push(n);
                true
            }
            _ => false,
        }
    }

    /// Leave implements Visitor interface.
    // go: subqueryExprExtractor.Leave L1
    fn leave(&mut self, _n: &'a Expr) -> bool {
        true
    }

    // glue: immutable-AST recursive driver calling Enter/Leave on Expr subtrees
    fn walk(&mut self, n: &'a Expr) {
        if self.enter(n) {
            let _ = self.leave(n);
            return;
        }
        match n {
            Expr::Binary(b) => {
                self.walk(&b.l);
                self.walk(&b.r);
            }
            Expr::Unary(u) => self.walk(&u.v),
            Expr::Paren(inner) => self.walk(inner),
            Expr::Between(b) => {
                self.walk(&b.expr);
                self.walk(&b.left);
                self.walk(&b.right);
            }
            Expr::IsNull(x) => self.walk(&x.expr),
            Expr::IsTruth(x) => self.walk(&x.expr),
            Expr::FuncCall(f) => {
                for a in &f.args {
                    self.walk(a);
                }
            }
            Expr::FuncCast(f) => self.walk(&f.expr),
            Expr::Aggregate(a) => {
                for arg in &a.args {
                    self.walk(arg);
                }
                if let Some(ob) = &a.order {
                    for item in &ob.items {
                        self.walk(&item.expr);
                    }
                }
            }
            Expr::Window(w) => {
                for arg in &w.args {
                    self.walk(arg);
                }
                if let Some(pb) = &w.spec.partition_by {
                    for item in &pb.items {
                        self.walk(&item.expr);
                    }
                }
                if let Some(ob) = &w.spec.order_by {
                    for item in &ob.items {
                        self.walk(&item.expr);
                    }
                }
            }
            Expr::Case(c) => {
                if let Some(v) = &c.value {
                    self.walk(v);
                }
                for w in &c.when_clauses {
                    self.walk(&w.expr);
                    self.walk(&w.result);
                }
                if let Some(e) = &c.else_clause {
                    self.walk(e);
                }
            }
            Expr::PatternIn(p) => {
                self.walk(&p.expr);
                for item in &p.list {
                    self.walk(item);
                }
            }
            Expr::PatternLike(p) => {
                self.walk(&p.expr);
                self.walk(&p.pattern);
            }
            Expr::PatternRegexp(p) => {
                self.walk(&p.expr);
                self.walk(&p.pattern);
            }
            Expr::Row(r) => {
                for v in &r.values {
                    self.walk(v);
                }
            }
            Expr::SetCollation(s) => self.walk(&s.expr),
            Expr::Variable(v) => {
                if let Some(e) = &v.value {
                    self.walk(e);
                }
            }
            Expr::MatchAgainst(m) => self.walk(&m.against),
            Expr::Value(_)
            | Expr::ParamMarker(_)
            | Expr::Column(_)
            | Expr::Position(_)
            | Expr::Default(_)
            | Expr::Values(_)
            | Expr::TableName(_)
            | Expr::TrimDirection(_)
            | Expr::TimeUnit(_)
            | Expr::GetFormatSelector(_)
            | Expr::Subquery(_)
            | Expr::Exists(_)
            | Expr::CompareSubquery(_)
            | Expr::Unported(_) => {}
        }
        let _ = self.leave(n);
    }
}

/// findColumnNameByUniqueID finds the name of an outer column referred by a subquery.
// go: findColumnNameByUniqueID L1 [M-PLAN]
pub fn find_column_name_by_unique_id(
    arena: &PlanArena,
    p: PlanId,
    unique_id: i64,
) -> Option<ast::ColumnName> {
    let cols = &schema_of(arena, p).columns;
    let out_names = names_of(arena, p);
    for (idx, p_col) in cols.iter().enumerate() {
        if unique_id != p_col.unique_id {
            continue;
        }
        let p_name = &out_names[idx];
        return Some(column_name_of(p_name));
    }
    // USING/NATURAL JOIN can keep table-qualified outer references only in FullSchema/FullNames.
    // LogicalApply embeds LogicalJoin and may carry the same FullSchema/FullNames when a
    // LATERAL join sits on top of a USING/NATURAL join on the left side.
    let (full_schema, full_names) = if let Some(x) = arena.downcast_ref::<LogicalJoin>(p) {
        (x.full_schema.as_ref(), Some(&x.full_names))
    } else if let Some(x) = arena.downcast_ref::<LogicalApply>(p) {
        (x.join.full_schema.as_ref(), Some(&x.join.full_names))
    } else {
        (None, None)
    };
    if let (Some(full_schema), Some(full_names)) = (full_schema, full_names)
        && !full_names.is_empty()
    {
        for (idx, p_col) in full_schema.columns.iter().enumerate() {
            if unique_id != p_col.unique_id {
                continue;
            }
            return Some(column_name_of(&full_names[idx]));
        }
    }
    // Selection/Projection/Window and similar unary wrappers can sit above the join that keeps
    // redundant USING/NATURAL JOIN columns only in FullSchema/FullNames.
    let children = arena.get(p).children();
    if children.len() == 1 {
        return find_column_name_by_unique_id(arena, children[0], unique_id);
    }
    None
}

impl<'a> PlanBuilder<'a> {
    /// Extracts correlated outer columns referenced by subqueries in `nodes` and appends
    /// missing ones as auxiliary select fields so deferred expressions can resolve them.
    // go: PlanBuilder.appendAuxiliaryFieldsForSubqueries L1 [M-PLAN, M-CTX]
    pub fn append_auxiliary_fields_for_subqueries(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        p: PlanId,
        mut select_fields: Vec<SelectFieldW<'a>>,
        nodes: &[&'a Expr],
    ) -> Result<Vec<SelectFieldW<'a>>, Error> {
        for &node in nodes {
            let mut extractor = SubqueryExprExtractor { exprs: Vec::new() };
            extractor.walk(node);
            for expr in extractor.exprs {
                // Correlated aggregates are handled separately; here we only need the outer columns
                // so subqueries inside deferred window expressions can still resolve against this query block.
                let (_, np) = self.rewrite_in_plan(ctx, VisitExpr::Ast(expr), p, None, true)?;
                let correlated_cols =
                    crate::util::coreusage::extract_correlated_cols4_logical_plan(&ctx.arena, np);
                for cor_col in correlated_cols {
                    let Some(col_name) =
                        find_column_name_by_unique_id(&ctx.arena, p, cor_col.column.unique_id)
                    else {
                        continue;
                    };
                    let mut duplicate = false;
                    for field in &select_fields {
                        if let Some(Expr::Column(c)) = field.expr()
                            && column_name_match(c, &col_name)
                            && field.as_name.l().is_empty()
                        {
                            duplicate = true;
                            break;
                        }
                    }
                    if !duplicate {
                        select_fields.push(SelectFieldW::auxiliary(FieldExpr::Built(Box::new(
                            Expr::Column(Box::new(col_name)),
                        ))));
                    }
                }
            }
        }
        Ok(select_fields)
    }
}

/// `aggColNameResolver.Enter`: stops AST descent at column-name leaves so only the
/// column reference itself is resolved (`pkg/planner/core/logical_plan_builder.go:4055-4060`).
// go: aggColNameResolver.Enter L1
fn agg_col_name_resolver_enter(n: &Expr) -> bool {
    matches!(n, Expr::Column(_))
}

/// allColFromAggExprNode collects every outer column name referenced inside `n`.
// go: allColFromAggExprNode L1 [M-PLAN]
pub fn all_col_from_agg_expr_node(
    arena: &PlanArena,
    p: PlanId,
    n: &Expr,
    seen: &mut HashSet<FieldNamePtr>,
    names: &mut Vec<Arc<FieldName>>,
) {
    if agg_col_name_resolver_enter(n) {
        if let Expr::Column(v) = n {
            let out_names = names_of(arena, p);
            if let Ok(idx) = find_field_name(out_names, v)
                && idx >= 0
            {
                let f = &out_names[idx as usize];
                if seen.insert(field_name_ptr(f)) {
                    names.push(Arc::clone(f));
                }
            }
        }
        return;
    }
    for c in expr_children(n) {
        all_col_from_agg_expr_node(arena, p, c, seen, names);
    }
    match n {
        Expr::Aggregate(a) => {
            if let Some(o) = &a.order {
                for item in &o.items {
                    all_col_from_agg_expr_node(arena, p, &item.expr, seen, names);
                }
            }
        }
        Expr::Window(w) => {
            if let Some(pb) = &w.spec.partition_by {
                for item in &pb.items {
                    all_col_from_agg_expr_node(arena, p, &item.expr, seen, names);
                }
            }
            if let Some(ob) = &w.spec.order_by {
                for item in &ob.items {
                    all_col_from_agg_expr_node(arena, p, &item.expr, seen, names);
                }
            }
            if let Some(fr) = &w.spec.frame {
                if let Some(e) = &fr.extent.start.expr {
                    all_col_from_agg_expr_node(arena, p, e, seen, names);
                }
                if let Some(e) = &fr.extent.end.expr {
                    all_col_from_agg_expr_node(arena, p, e, seen, names);
                }
            }
        }
        _ => {}
    }
}

// ---------------------------------------------------------------- window plan building (D09.4 part B)

/// Frame clause held by [`WindowSpecW`]: either borrowed from the statement AST or owned
/// (synthesized by `handle_default_frame` without mutating the AST, D09.4 spec §4.3).
#[derive(Debug)]
pub enum CowFrame<'ast> {
    /// Borrowed from the parsed statement AST.
    Borrowed(&'ast ast::FrameClause),
    /// Synthesized default frame clause (`RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW`
    /// or `ROWS BETWEEN CURRENT ROW AND CURRENT ROW`).
    Owned(ast::FrameClause),
}

impl CowFrame<'_> {
    /// Borrow the underlying [`ast::FrameClause`].
    // glue: accessor for CowFrame
    pub fn as_frame(&self) -> &ast::FrameClause {
        match self {
            CowFrame::Borrowed(f) => f,
            CowFrame::Owned(f) => f,
        }
    }
}

/// Builder-local view of `*ast.WindowSpec` so `merge_window_spec` and `handle_default_frame`
/// never mutate the statement AST (D09.4 spec §4.3 item 4).
#[derive(Debug, Default)]
pub struct WindowSpecW<'ast> {
    /// Window name (`spec.Name`).
    pub name: ast::CIStr,
    /// Referenced window name (`spec.Ref`); cleared after merging.
    pub ref_: ast::CIStr,
    /// Partition-by clause borrowed from the AST.
    pub partition_by: Option<&'ast ast::PartitionByClause>,
    /// Order-by clause borrowed from the AST.
    pub order_by: Option<&'ast ast::OrderByClause>,
    /// Frame clause (borrowed from AST or owned default frame).
    pub frame: Option<CowFrame<'ast>>,
    /// Whether `OVER w` (alias only) vs `OVER (...)`.
    pub only_alias: bool,
}

impl<'ast> WindowSpecW<'ast> {
    /// Construct a builder-local view of an AST `WindowSpec`.
    // glue: constructor for WindowSpecW
    pub fn of_ast(spec: &'ast ast::WindowSpec) -> Self {
        WindowSpecW {
            name: spec.name.clone(),
            ref_: spec.ref_.clone(),
            partition_by: spec.partition_by.as_deref(),
            order_by: spec.order_by.as_deref(),
            frame: spec.frame.as_deref().map(CowFrame::Borrowed),
            only_alias: spec.only_alias,
        }
    }

    /// Shallow-copy metadata + clause pointers with a replacement frame (never clones AST exprs).
    // glue: copy helper for handleDefaultFrame (immutable AST)
    fn with_frame(&self, frame: Option<CowFrame<'ast>>) -> Self {
        WindowSpecW {
            name: self.name.clone(),
            ref_: self.ref_.clone(),
            partition_by: self.partition_by,
            order_by: self.order_by,
            frame,
            only_alias: self.only_alias,
        }
    }

    /// Restore using Go's `format.NewRestoreCtx(0, ...)` (flags = 0).
    // glue: flags=0 restore of WindowSpecW for specEqual
    fn restore_raw(&self, out: &mut String) -> Result<(), String> {
        restore_window_spec_raw(
            &self.name.o,
            self.only_alias,
            &self.ref_.o,
            self.partition_by,
            self.order_by,
            self.frame.as_ref().map(CowFrame::as_frame),
            out,
        )
    }
}

/// Identity handle for a [`WindowSpecW`] in `group_window_funcs` / `build_window_functions`
/// (replaces Go's `*ast.WindowSpec` pointer keys under an immutable AST).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum WindowSpecId {
    /// Index into `PlanBuilder.window_specs` (named window specs of the SELECT).
    Named(usize),
    /// Index into the local `local_specs` pool created by `group_window_funcs`.
    Local(usize),
}

// glue: resolve WindowSpecId against PlanBuilder.window_specs and local_specs
fn resolve_spec_id<'a, 'ast>(
    id: WindowSpecId,
    named_specs: &'a [WindowSpecW<'ast>],
    local_specs: &'a [WindowSpecW<'ast>],
) -> &'a WindowSpecW<'ast> {
    match id {
        WindowSpecId::Named(i) => &named_specs[i],
        WindowSpecId::Local(i) => &local_specs[i],
    }
}

/// Walk `expr` with a [`WindowFuncExtractor`].
// glue: ast.Node.Accept for WindowFuncExtractor (the Rust AST has no visitor, D02.2)
fn accept_window_extractor<'a>(extractor: &mut WindowFuncExtractor<'a>, expr: &'a Expr) {
    if !extractor.enter(expr) {
        for c in expr_children(expr) {
            accept_window_extractor(extractor, c);
        }
        match expr {
            Expr::Aggregate(a) => {
                if let Some(o) = &a.order {
                    for item in &o.items {
                        accept_window_extractor(extractor, &item.expr);
                    }
                }
            }
            Expr::Window(w) => {
                if let Some(pb) = &w.spec.partition_by {
                    for item in &pb.items {
                        accept_window_extractor(extractor, &item.expr);
                    }
                }
                if let Some(ob) = &w.spec.order_by {
                    for item in &ob.items {
                        accept_window_extractor(extractor, &item.expr);
                    }
                }
                if let Some(fr) = &w.spec.frame {
                    if let Some(e) = &fr.extent.start.expr {
                        accept_window_extractor(extractor, e);
                    }
                    if let Some(e) = &fr.extent.end.expr {
                        accept_window_extractor(extractor, e);
                    }
                }
            }
            _ => {}
        }
    }
    let _ = extractor.leave(expr);
}

// go: getWindowName L1
fn get_window_name(name: &str) -> &str {
    if name.is_empty() {
        return "<unnamed window>";
    }
    name
}

// go: getAllByItems L1
pub fn get_all_by_items<'a, 'ast>(
    items_buf: &'a mut Vec<&'ast ast::ByItem>,
    spec: &WindowSpecW<'ast>,
) -> &'a [&'ast ast::ByItem] {
    items_buf.clear();
    if let Some(pb) = spec.partition_by {
        items_buf.extend(pb.items.iter());
    }
    if let Some(ob) = spec.order_by {
        items_buf.extend(ob.items.iter());
    }
    items_buf.as_slice()
}

// go: restoreByItemText L1
pub fn restore_by_item_text(item: &ast::ByItem) -> String {
    let mut sb = String::new();
    if item.expr.restore_raw(&mut sb).is_err() {
        return String::new();
    }
    sb
}

// go: compareItems L1
pub fn compare_items(l_items: &[&ast::ByItem], r_items: &[&ast::ByItem]) -> bool {
    let min_len = l_items.len().min(r_items.len());
    for i in 0..min_len {
        let cmp = restore_by_item_text(l_items[i]).cmp(&restore_by_item_text(r_items[i]));
        if cmp != std::cmp::Ordering::Equal {
            return cmp == std::cmp::Ordering::Less;
        }
        let res = compare_bool(l_items[i].desc, r_items[i].desc);
        if res != 0 {
            return res < 0;
        }
    }
    l_items.len() < r_items.len()
}

/// Grouped window specification and its associated window functions.
struct WindowFuncsGroup<'ast> {
    spec: WindowSpecId,
    funcs: Vec<&'ast ast::WindowFuncExpr>,
}

/// sortWindowSpecs sorts the window specifications by reversed alphabetical order, then we could add less `Sort` operator
/// in physical plan because the window functions with the same partition by and order by clause will be at near places.
// go: sortWindowSpecs L1 [M-PLAN]
fn sort_window_specs<'ast>(
    grouped_funcs: &HashMap<WindowSpecId, Vec<&'ast ast::WindowFuncExpr>>,
    ordered_spec: &[WindowSpecId],
    named_specs: &[WindowSpecW<'ast>],
    local_specs: &[WindowSpecW<'ast>],
) -> Vec<WindowFuncsGroup<'ast>> {
    let mut windows = Vec::with_capacity(grouped_funcs.len());
    for &spec in ordered_spec {
        windows.push(WindowFuncsGroup {
            spec,
            funcs: grouped_funcs.get(&spec).cloned().unwrap_or_default(),
        });
    }
    let mut l_items_buf = Vec::with_capacity(4);
    let mut r_items_buf = Vec::with_capacity(4);
    // Note: Go uses sort.SliceStable with non-strict `!compareItems`; up to 20 window groups both
    // Go's sort.SliceStable and Rust's slice::sort_by use insertion sort and match, whereas >20
    // groups can differ in order because Go uses symMerge while Rust uses a different merge sort.
    windows.sort_by(|a, b| {
        let sa = resolve_spec_id(a.spec, named_specs, local_specs);
        let sb = resolve_spec_id(b.spec, named_specs, local_specs);
        let l_less = {
            let l_items = get_all_by_items(&mut l_items_buf, sa);
            let r_items = get_all_by_items(&mut r_items_buf, sb);
            !compare_items(l_items, r_items)
        };
        if l_less {
            return std::cmp::Ordering::Less;
        }
        let r_less = {
            let l_items = get_all_by_items(&mut l_items_buf, sb);
            let r_items = get_all_by_items(&mut r_items_buf, sa);
            !compare_items(l_items, r_items)
        };
        if r_less {
            std::cmp::Ordering::Greater
        } else {
            std::cmp::Ordering::Equal
        }
    });
    windows
}

// go: extractWindowFuncs L1
fn extract_window_funcs<'ast>(fields: &[SelectFieldW<'ast>]) -> Vec<&'ast ast::WindowFuncExpr> {
    let mut extractor = WindowFuncExtractor::default();
    for f in fields {
        // Window functions only come from parsed AST expressions (built fields are bare ColumnName).
        if let Some(FieldExpr::Ast(e)) = &f.expr {
            accept_window_extractor(&mut extractor, e);
        }
    }
    extractor.window_funcs
}

/// append WindowSpecId to Vec<WindowSpecId> if absent.
// go: appendIfAbsentWindowSpec L1
fn append_if_absent_window_spec(specs: &mut Vec<WindowSpecId>, ns: WindowSpecId) {
    if !specs.contains(&ns) {
        specs.push(ns);
    }
}

// go: specEqual L1
fn spec_equal(s1: Option<&WindowSpecW<'_>>, s2: Option<&WindowSpecW<'_>>) -> Result<bool, Error> {
    let (Some(s1), Some(s2)) = (s1, s2) else {
        return Ok(s1.is_none() && s2.is_none());
    };
    let mut sb1 = String::new();
    let mut sb2 = String::new();
    s1.restore_raw(&mut sb1).map_err(Error::plain)?;
    s2.restore_raw(&mut sb2).map_err(Error::plain)?;
    Ok(sb1 == sb2)
}

/// resolveWindowSpec resolve window specifications for sql like `select ... from t window w1 as (w2), w2 as (partition by a)`.
/// We need to resolve the referenced window to get the definition of current window spec.
// go: resolveWindowSpec L1
fn resolve_window_spec<'ast>(
    spec_idx: usize,
    specs: &mut [WindowSpecW<'ast>],
    index: &BTreeMap<String, usize>,
    in_stack: &mut HashMap<String, bool>,
) -> Result<(), Error> {
    let spec_name_l = specs[spec_idx].name.l();
    if in_stack.get(&spec_name_l).copied().unwrap_or(false) {
        return Err(ErrWindowCircularityInWindowGraph.clone());
    }
    let ref_l = specs[spec_idx].ref_.l();
    if ref_l.is_empty() {
        return Ok(());
    }
    let Some(&ref_idx) = index.get(&ref_l) else {
        let ref_o = specs[spec_idx].ref_.o.clone();
        return Err(ErrWindowNoSuchWindow.gen_with_stack_by_args(go_args![ref_o]));
    };
    in_stack.insert(spec_name_l.clone(), true);
    resolve_window_spec(ref_idx, specs, index, in_stack)?;
    in_stack.insert(spec_name_l, false);
    // Copy the read-only fields from `specs[ref_idx]` before mutating `specs[spec_idx]`.
    let ref_snapshot = WindowSpecW {
        name: specs[ref_idx].name.clone(),
        ref_: specs[ref_idx].ref_.clone(),
        partition_by: specs[ref_idx].partition_by,
        order_by: specs[ref_idx].order_by,
        frame: specs[ref_idx].frame.as_ref().map(|f| match f {
            CowFrame::Borrowed(b) => CowFrame::Borrowed(b),
            CowFrame::Owned(_) => unreachable!("buildWindowSpecs only holds borrowed frames"),
        }),
        only_alias: specs[ref_idx].only_alias,
    };
    merge_window_spec(&mut specs[spec_idx], &ref_snapshot)
}

// go: mergeWindowSpec L1
fn merge_window_spec<'ast>(
    spec: &mut WindowSpecW<'ast>,
    ref_spec: &WindowSpecW<'ast>,
) -> Result<(), Error> {
    if ref_spec.frame.is_some() {
        return Err(
            ErrWindowNoInherentFrame.gen_with_stack_by_args(go_args![ref_spec.name.o.clone()])
        );
    }
    if spec.partition_by.is_some() {
        return Err(ErrWindowNoChildPartitioning.clone());
    }
    if ref_spec.order_by.is_some() {
        if spec.order_by.is_some() {
            return Err(ErrWindowNoRedefineOrderBy.gen_with_stack_by_args(go_args![
                get_window_name(&spec.name.o).to_owned(),
                ref_spec.name.o.clone()
            ]));
        }
        spec.order_by = ref_spec.order_by;
    }
    spec.partition_by = ref_spec.partition_by;
    spec.ref_ = ast::CIStr::default();
    Ok(())
}

// go: buildWindowSpecs L2 (deterministic declaration-order iteration, M-MAPORDER; immutable AST via WindowSpecW)
fn build_window_specs<'ast>(
    specs: &'ast [ast::WindowSpec],
) -> Result<(Vec<WindowSpecW<'ast>>, BTreeMap<String, usize>), Error> {
    let mut specs_vec = Vec::with_capacity(specs.len());
    let mut index = BTreeMap::new();
    for spec in specs {
        let key = spec.name.l();
        if index.contains_key(&key) {
            return Err(
                ErrWindowDuplicateName.gen_with_stack_by_args(go_args![spec.name.o.clone()])
            );
        }
        let idx = specs_vec.len();
        specs_vec.push(WindowSpecW::of_ast(spec));
        index.insert(key, idx);
    }
    let mut in_stack = HashMap::with_capacity(specs.len());
    for i in 0..specs_vec.len() {
        resolve_window_spec(i, &mut specs_vec, &index, &mut in_stack)?;
    }
    Ok((specs_vec, index))
}

/// Evaluate a RANGE window frame bound expression into a [`Constant`].
///
/// Strictly for compound decimal `INTERVAL` expressions (e.g. `INTERVAL 1.0+0.5 DAY`),
/// derives `RetType` from the evaluated `Datum` (`KindMysqlDecimal -> TypeNewDecimal`)
/// instead of Go's zero-value `FieldType` (`TypeUnspecified -> ETString`, which selects
/// `SubDateDatetimeString`/`AddDateDatetimeString` and truncates `"1.5"` to 1 day;
/// Divergence ruling R28 / #413, owner decision 2026-11-26 option A). All other non-literal
/// bounds (numeric RANGE bounds, non-decimal INTERVALs, parenthesized literals such as
/// `INTERVAL (1.5) DAY`, and parameter markers such as `INTERVAL ? DAY`) keep Go's
/// zero-value `FieldType`.
// go-part: PlanBuilder.buildWindowFunctionFrameBound
pub(crate) fn eval_window_range_bound_constant(
    ctx: &dyn BuildContext,
    vars: Option<&mut tidb_sessionctx::variable::session::SessionVars>,
    bound_expr: &Expr,
    spec_name: &str,
    in_prepare_stmt: bool,
    is_interval: bool,
) -> Result<Constant, Error> {
    if let Expr::Value(v) = bound_expr {
        let go_val = value_expr_go_value(v);
        let mut ret_type = FieldType::default();
        default_type_for_value(&go_val, &mut ret_type, v.charset, v.collate);
        let mut val = value_expr_datum(v);
        let gv = val.get_value();
        val.set_value(gv, &ret_type);
        return Ok(Constant::new(val, ret_type));
    }
    let val = match eval_ast_expr_with_plan_ctx(ctx, vars, bound_expr) {
        Ok(v) => v,
        Err(e) if blocked_by(&e).is_some() => return Err(e),
        Err(_) => {
            return Err(ErrWindowRangeBoundNotConstant
                .gen_with_stack_by_args(go_args![get_window_name(spec_name).to_owned()]));
        }
    };
    let mut ret_type = FieldType::default();
    // Divergence ruling R28 (#413, owner decision 2026-11-26 option A): strictly for a
    // compound decimal INTERVAL bound (not numeric RANGE, not non-decimal INTERVAL, not a
    // parenthesized literal like `INTERVAL (1.5) DAY`, and not a ParamMarker like
    // `INTERVAL ? DAY`), infer Constant.RetType from the evaluated Decimal Datum so
    // DateSub/DateAdd selects SubDateDatetimeDecimal/AddDateDatetimeDecimal (2 days)
    // instead of Go's SubDateDatetimeString/AddDateDatetimeString (1 day). Neither String
    // nor Decimal signatures are pushed down to TiFlash.
    if is_interval
        && !in_prepare_stmt
        && val.kind() == tidb_types::datum::KindMysqlDecimal
        && !matches!(bound_expr, Expr::ParamMarker(_) | Expr::Paren(_))
    {
        default_type_for_value(
            &val.get_value(),
            &mut ret_type,
            DefaultCharset,
            DefaultCollationName,
        );
    }
    Ok(Constant::new(val, ret_type))
}

/// Clear `NotNullFlag` on any column matching `target_uid` inside an expression tree.
// glue: Go aliasing (M-FT) helper for window_func.go:76 & logical_plan_builder.go:7251 (#402)
fn clear_not_null_in_expr(expr: &mut ExprRef, target_uid: i64) {
    match Arc::make_mut(expr) {
        PExpr::Column(c) if c.unique_id == target_uid => {
            Arc::make_mut(&mut c.ret_type).del_flag(NotNullFlag);
        }
        PExpr::ScalarFunction(sf) => {
            for arg in &mut sf.function.args {
                clear_not_null_in_expr(arg, target_uid);
            }
        }
        _ => {}
    }
}

/// Clear `NotNullFlag` on any column matching `target_uid` inside a `WindowFrame`.
// glue: Go aliasing (M-FT) helper for window_func.go:76 & logical_plan_builder.go:7251 (#402)
fn clear_not_null_in_frame(frame: &mut Option<WindowFrame>, target_uid: i64) {
    if let Some(fr) = frame {
        for bound in [&mut fr.start, &mut fr.end].into_iter().flatten() {
            for e in bound
                .calc_funcs
                .iter_mut()
                .chain(bound.compare_cols.iter_mut())
            {
                clear_not_null_in_expr(e, target_uid);
            }
        }
    }
}

/// Propagate `NotNullFlag` removal on `target_uid` through the subtree below a `LogicalWindow`
/// (`np` down to `DataSource`), emulating Go's shared `*FieldType` pointer mutation in
/// `NewWindowFuncDesc` for `first_value` / `last_value` / `nth_value` (`M-FT`, confirmed V1 #402).
/// Does not modify `TableInfo` or `ColumnInfo`.
// glue: Go aliasing (M-FT): window_func.go:76 & logical_plan_builder.go:7251 (#402)
fn clear_not_null_in_subtree(arena: &mut PlanArena, root: PlanId, target_uid: i64) {
    let mut stack = vec![root];
    while let Some(id) = stack.pop() {
        let children = arena.get(id).children().to_vec();
        stack.extend(children);

        if arena.get(id).schema_producer().is_some() {
            let schema = arena.schema_mut(id);
            for col in &mut schema.columns {
                if col.unique_id == target_uid && has_not_null_flag(col.ret_type.get_flag()) {
                    Arc::make_mut(&mut Arc::make_mut(col).ret_type).del_flag(NotNullFlag);
                }
            }
        }

        let node = arena.get_mut(id);
        match node.kind() {
            LogicalKind::DataSource => {
                let ds = node.as_any_mut().downcast_mut::<DataSource>().unwrap();
                for col in &mut ds.tbl_cols {
                    if col.unique_id == target_uid && has_not_null_flag(col.ret_type.get_flag()) {
                        Arc::make_mut(&mut Arc::make_mut(col).ret_type).del_flag(NotNullFlag);
                    }
                }
                for col in &mut ds.common_handle_cols {
                    if col.unique_id == target_uid && has_not_null_flag(col.ret_type.get_flag()) {
                        Arc::make_mut(&mut Arc::make_mut(col).ret_type).del_flag(NotNullFlag);
                    }
                }
                for path in ds
                    .all_possible_access_paths
                    .iter_mut()
                    .chain(ds.possible_access_paths.iter_mut())
                {
                    for col_opt in &mut path.full_idx_cols {
                        if let Some(col) = col_opt
                            && col.unique_id == target_uid
                            && has_not_null_flag(col.ret_type.get_flag())
                        {
                            Arc::make_mut(&mut Arc::make_mut(col).ret_type).del_flag(NotNullFlag);
                        }
                    }
                }
                for hc in [&mut ds.handle_cols, &mut ds.un_mutable_handle_cols]
                    .into_iter()
                    .flatten()
                {
                    hc.clear_col_not_null_flag(target_uid);
                }
                for cond in ds
                    .pushed_down_conds
                    .iter_mut()
                    .chain(ds.all_conds.iter_mut())
                {
                    clear_not_null_in_expr(cond, target_uid);
                }
            }
            LogicalKind::Projection => {
                let proj = node
                    .as_any_mut()
                    .downcast_mut::<LogicalProjection>()
                    .unwrap();
                let schema_uids: Vec<i64> = proj
                    .sp
                    .schema_opt()
                    .map(|s| s.columns.iter().map(|c| c.unique_id).collect())
                    .unwrap_or_default();
                for (idx, expr) in proj.exprs.iter_mut().enumerate() {
                    clear_not_null_in_expr(expr, target_uid);
                    if schema_uids.get(idx).copied() == Some(target_uid)
                        && let PExpr::ScalarFunction(sf) = Arc::make_mut(expr)
                        && has_not_null_flag(sf.function.tp.get_flag())
                    {
                        Arc::make_mut(&mut sf.function.tp).del_flag(NotNullFlag);
                    }
                }
            }
            LogicalKind::Selection => {
                let sel = node
                    .as_any_mut()
                    .downcast_mut::<LogicalSelection>()
                    .unwrap();
                for cond in &mut sel.conditions {
                    clear_not_null_in_expr(cond, target_uid);
                }
            }
            LogicalKind::Aggregation => {
                let agg = node
                    .as_any_mut()
                    .downcast_mut::<LogicalAggregation>()
                    .unwrap();
                for item in &mut agg.group_by_items {
                    clear_not_null_in_expr(item, target_uid);
                }
                for desc in &mut agg.agg_funcs {
                    for arg in &mut desc.base.args {
                        clear_not_null_in_expr(arg, target_uid);
                    }
                    for item in &mut desc.order_by_items {
                        clear_not_null_in_expr(&mut item.expr, target_uid);
                    }
                }
            }
            LogicalKind::Window => {
                let win = node.as_any_mut().downcast_mut::<LogicalWindow>().unwrap();
                for item in win.partition_by.iter_mut().chain(win.order_by.iter_mut()) {
                    if item.col.unique_id == target_uid
                        && has_not_null_flag(item.col.ret_type.get_flag())
                    {
                        Arc::make_mut(&mut Arc::make_mut(&mut item.col).ret_type)
                            .del_flag(NotNullFlag);
                    }
                }
                for desc in &mut win.window_func_descs {
                    for arg in &mut desc.base.args {
                        clear_not_null_in_expr(arg, target_uid);
                    }
                }
                clear_not_null_in_frame(&mut win.frame, target_uid);
            }
            LogicalKind::Join | LogicalKind::Apply => {
                // The join/apply's conditions hold the children's columns, and `FullSchema` is a
                // `MergeSchema` of the children's (full) schemas: Go's column copies share the
                // `*FieldType` (`Column.Clone` is shallow), except the null-supplying side of an
                // outer join, which `ResetNotNullFlag` copied and which has no NOT NULL flag.
                let join = if node.kind() == LogicalKind::Apply {
                    let ap = node.as_any_mut().downcast_mut::<LogicalApply>().unwrap();
                    for cor in &mut ap.cor_cols {
                        if cor.column.unique_id == target_uid
                            && has_not_null_flag(cor.column.ret_type.get_flag())
                        {
                            Arc::make_mut(&mut Arc::make_mut(cor).column.ret_type)
                                .del_flag(NotNullFlag);
                        }
                    }
                    &mut ap.join
                } else {
                    node.as_any_mut().downcast_mut::<LogicalJoin>().unwrap()
                };
                for cond in join
                    .equal_conditions
                    .iter_mut()
                    .chain(join.na_eq_conditions.iter_mut())
                    .chain(join.left_conditions.iter_mut())
                    .chain(join.right_conditions.iter_mut())
                    .chain(join.other_conditions.iter_mut())
                {
                    clear_not_null_in_expr(cond, target_uid);
                }
                if let Some(full_schema) = &mut join.full_schema {
                    for col in &mut full_schema.columns {
                        if col.unique_id == target_uid && has_not_null_flag(col.ret_type.get_flag())
                        {
                            Arc::make_mut(&mut Arc::make_mut(col).ret_type).del_flag(NotNullFlag);
                        }
                    }
                }
            }
            LogicalKind::Sort => {
                let sort = node.as_any_mut().downcast_mut::<LogicalSort>().unwrap();
                for item in &mut sort.by_items {
                    clear_not_null_in_expr(&mut item.expr, target_uid);
                }
            }
            LogicalKind::TopN => {
                let topn = node.as_any_mut().downcast_mut::<LogicalTopN>().unwrap();
                for item in &mut topn.by_items {
                    clear_not_null_in_expr(&mut item.expr, target_uid);
                }
            }
            LogicalKind::Limit
            | LogicalKind::MaxOneRow
            | LogicalKind::Lock
            | LogicalKind::TableDual
            | LogicalKind::MemTable
            | LogicalKind::Show
            | LogicalKind::ShowDDLJobs
            | LogicalKind::UnionAll
            | LogicalKind::UnionScan
            | LogicalKind::CTE
            | LogicalKind::CTETable => {}
            LogicalKind::Expand => {
                let expand = node.as_any_mut().downcast_mut::<LogicalExpand>().unwrap();
                for col in &mut expand.distinct_group_by_col {
                    if col.unique_id == target_uid && has_not_null_flag(col.ret_type.get_flag()) {
                        Arc::make_mut(&mut Arc::make_mut(col).ret_type).del_flag(NotNullFlag);
                    }
                }
                for e in expand.distinct_gby_exprs.iter_mut() {
                    clear_not_null_in_expr(e, target_uid);
                }
                for set in expand.rollup_grouping_sets.0.iter_mut() {
                    for exprs in set.0.iter_mut() {
                        for e in exprs.0.iter_mut() {
                            clear_not_null_in_expr(e, target_uid);
                        }
                    }
                }
            }
        }
    }
}

impl<'ast> PlanBuilder<'ast> {
    /// resolveWindowFunction will process window functions and resolve the columns that don't exist in select fields.
    // go: PlanBuilder.resolveWindowFunction L2 (immutable AST returns updated fields and agg_col_replacements)
    #[allow(clippy::type_complexity)]
    pub fn resolve_window_function(
        &mut self,
        ctx: &PlanCtx<'_>,
        sel: &'ast ast::SelectStmt,
        p: PlanId,
        fields: Vec<SelectFieldW<'ast>>,
    ) -> Result<
        (
            AggMapper<'ast>,
            Vec<SelectFieldW<'ast>>,
            HashMap<ByAddr<'ast, ast::ColumnName>, usize>,
        ),
        Error,
    > {
        let orig_len = fields.len();
        let mut agg_col_replacements = HashMap::new();
        let empty_gby_repl = HashMap::new();
        let mut extractor = HavingWindowAndOrderbyExprResolver {
            in_agg_func: false,
            in_window_func: false,
            in_window_spec: false,
            in_expr: false,
            p,
            arena: &ctx.arena,
            select_fields: fields,
            agg_mapper: AggMapper::new(),
            col_mapper: &mut self.col_mapper,
            agg_col_replacements: &mut agg_col_replacements,
            gby_items: &[],
            gby_col_replacements: &empty_gby_repl,
            outer_names: &self.outer_names,
            cur_clause: ClauseCode::FieldList,
            prev_clause: Vec::new(),
        };
        for i in 0..orig_len {
            let Some(FieldExpr::Ast(e)) = extractor.select_fields[i].expr else {
                continue;
            };
            if !has_window_flag(e) {
                continue;
            }
            extractor.accept(e)?;
        }
        for spec in &sel.window_specs {
            extractor.accept_window_spec(spec)?;
        }
        if let Some(o) = &sel.order_by {
            extractor.cur_clause = ClauseCode::OrderByClause;
            for item in &o.items {
                if !has_window_flag(&item.expr) {
                    continue;
                }
                extractor.accept(&item.expr)?;
            }
        }
        Ok((
            extractor.agg_mapper,
            extractor.select_fields,
            agg_col_replacements,
        ))
    }

    /// buildProjectionForWindow builds the projection for expressions in the window specification that is not an column,
    /// so after the projection, window functions only needs to deal with columns.
    // go: PlanBuilder.buildProjectionForWindow L1 [M-PLAN, M-CTX]
    #[allow(clippy::type_complexity)]
    fn build_projection_for_window(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        mut p: PlanId,
        spec: &WindowSpecW<'ast>,
        args: &[&'ast Expr],
        agg_map: Option<&AggMapper<'_>>,
    ) -> Result<(PlanId, Vec<SortItem>, Vec<SortItem>, Vec<ExprRef>), Error> {
        self.opt_flag |= FlagEliminateProjection;

        let partition_items: &[ast::ByItem] = spec.partition_by.map_or(&[], |pb| &pb.items);
        let order_items: &[ast::ByItem] = spec.order_by.map_or(&[], |ob| &ob.items);

        let p_schema_cols = schema_of(&ctx.arena, p).columns.clone();
        let p_names = names_of(&ctx.arena, p).clone();
        let proj_len = p_schema_cols.len() + partition_items.len() + order_items.len() + args.len();
        let mut proj =
            LogicalProjection::init(Vec::with_capacity(proj_len), ctx, self.get_select_offset());
        let mut proj_schema = new_schema(Vec::with_capacity(proj_len));
        let mut proj_names = NameSlice::with_capacity(proj_len);
        for col in &p_schema_cols {
            proj.exprs
                .push(PExpr::Column(Column::clone(col)).into_ref());
            proj_schema.append([Arc::clone(col)]);
        }
        proj_names.extend(p_names);

        let mut property_items = Vec::with_capacity(partition_items.len() + order_items.len());
        p = self.build_by_items_for_window(
            ctx,
            p,
            &mut proj,
            &mut proj_schema,
            &mut proj_names,
            partition_items,
            &mut property_items,
            agg_map,
        )?;
        let len_partition = property_items.len();
        p = self.build_by_items_for_window(
            ctx,
            p,
            &mut proj,
            &mut proj_schema,
            &mut proj_names,
            order_items,
            &mut property_items,
            agg_map,
        )?;

        let mut new_arg_list = Vec::with_capacity(args.len());
        for &arg in args {
            let (new_arg, np) = self.rewrite_in_plan(ctx, VisitExpr::Ast(arg), p, agg_map, true)?;
            p = np;
            let new_arg = new_arg.expect("asScalar rewrite returns an expression");
            if matches!(&*new_arg, PExpr::Column(_) | PExpr::Constant(_)) {
                new_arg_list.push(Arc::new((*new_arg).clone()));
                continue;
            }
            let ret_type = Arc::new(new_arg.get_type(&*ctx.eval_ctx()).into_owned());
            proj.exprs.push(new_arg);
            proj_names.push(EmptyName.clone());
            let col = Arc::new(Column {
                unique_id: ctx.vars.alloc_plan_column_id(),
                ret_type,
                ..Column::default()
            });
            proj_schema.append([Arc::clone(&col)]);
            new_arg_list.push(PExpr::Column(Column::clone(&col)).into_ref());
        }

        proj.sp.set_schema(Some(proj_schema));
        proj.sp.set_output_names(proj_names);
        proj.set_children(vec![p]);
        let order_by = property_items.split_off(len_partition);
        let partition_by = property_items;
        Ok((
            ctx.arena.alloc(Box::new(proj)),
            partition_by,
            order_by,
            new_arg_list,
        ))
    }

    // go: PlanBuilder.buildArgs4WindowFunc L1 [M-CTX]
    fn build_args4_window_func(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        mut p: PlanId,
        args: &'ast [Expr],
        agg_map: Option<&AggMapper<'_>>,
    ) -> Result<Vec<ExprRef>, Error> {
        self.opt_flag |= FlagEliminateProjection;

        let mut new_arg_list = Vec::with_capacity(args.len());
        for arg in args {
            let (new_arg, np) = self.rewrite_in_plan(ctx, VisitExpr::Ast(arg), p, agg_map, true)?;
            p = np;
            let new_arg = new_arg.expect("asScalar rewrite returns an expression");
            if matches!(&*new_arg, PExpr::Column(_) | PExpr::Constant(_)) {
                new_arg_list.push(Arc::new((*new_arg).clone()));
                continue;
            }
            let ret_type = Arc::new(new_arg.get_type(&*ctx.eval_ctx()).into_owned());
            let col = Column {
                unique_id: ctx.vars.alloc_plan_column_id(),
                ret_type,
                ..Column::default()
            };
            new_arg_list.push(PExpr::Column(col).into_ref());
        }
        Ok(new_arg_list)
    }

    // go: PlanBuilder.buildByItemsForWindow L1 [M-CTX]
    #[allow(clippy::too_many_arguments)]
    fn build_by_items_for_window(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        mut p: PlanId,
        proj: &mut LogicalProjection,
        proj_schema: &mut Schema,
        proj_names: &mut NameSlice,
        items: &'ast [ast::ByItem],
        ret_items: &mut Vec<SortItem>,
        agg_map: Option<&AggMapper<'_>>,
    ) -> Result<PlanId, Error> {
        for item in items {
            let new_expr = ItemTransformer.accept(&item.expr);
            let item_expr = match &new_expr {
                Some(e) => VisitExpr::Local(e),
                None => VisitExpr::Ast(&item.expr),
            };
            let (it, np) = self.rewrite_in_plan(ctx, item_expr, p, agg_map, true)?;
            p = np;
            let it = it.expect("asScalar rewrite returns an expression");
            if it.get_type(&*ctx.eval_ctx()).get_type() == TypeNull {
                continue;
            }
            if let PExpr::Column(col) = &*it {
                let col_arc = Arc::new(col.clone());
                ret_items.push(SortItem {
                    col: Arc::clone(&col_arc),
                    desc: item.desc,
                });
                // We need to attempt to add this column because a subquery may be created during the expression rewrite process.
                // Therefore, we need to ensure that the column from the newly created query plan is added.
                // If the column is already in the schema, we don't need to add it again.
                if !proj_schema.contains(&col_arc) {
                    proj.exprs.push(it);
                    proj_names.push(EmptyName.clone());
                    proj_schema.append([col_arc]);
                }
                continue;
            }
            let ret_type = Arc::new(it.get_type(&*ctx.eval_ctx()).into_owned());
            proj.exprs.push(it);
            proj_names.push(EmptyName.clone());
            let col = Arc::new(Column {
                unique_id: ctx.vars.alloc_plan_column_id(),
                ret_type,
                ..Column::default()
            });
            proj_schema.append([Arc::clone(&col)]);
            ret_items.push(SortItem {
                col,
                desc: item.desc,
            });
        }
        Ok(p)
    }

    /// buildWindowFunctionFrameBound builds the bounds of window function frames.
    /// For type `Rows`, the bound expr must be an unsigned integer.
    /// For type `Range`, the bound expr must be temporal or numeric types.
    // go: PlanBuilder.buildWindowFunctionFrameBound L1 [M-CTX]
    fn build_window_function_frame_bound(
        &self,
        ctx: &mut PlanCtx<'_>,
        spec: &WindowSpecW<'ast>,
        order_by_items: &[SortItem],
        bound_clause: &ast::FrameBound,
    ) -> Result<FrameBound, Error> {
        let frame_type = spec.frame.as_ref().expect("frame").as_frame().tp;
        let mut bound = FrameBound {
            tp: bound_clause.tp,
            unbounded: bound_clause.unbounded,
            is_explicit_range: false,
            ..FrameBound::default()
        };
        if bound.unbounded {
            return Ok(bound);
        }

        let in_execute = ctx.vars.stmt_ctx().in_prepared_plan_building;
        if frame_type == ast::FrameType::Rows {
            if bound.tp == ast::BoundType::CurrentRow {
                return Ok(bound);
            }
            let (num_rows, _, _) = get_uint_from_node(
                &*ctx.expr_ctx,
                bound_clause.expr.as_ref().expect("rows bound expr"),
                false,
                in_execute,
            );
            bound.num = num_rows;
            return Ok(bound);
        }

        bound.calc_funcs = Vec::with_capacity(order_by_items.len());
        bound.cmp_funcs = vec![None; order_by_items.len()];
        if bound.tp == ast::BoundType::CurrentRow {
            for (i, item) in order_by_items.iter().enumerate() {
                let col_expr = PExpr::Column(Column::clone(&item.col)).into_ref();
                bound.cmp_funcs[i] = Some(get_cmp_function(&*ctx.expr_ctx, &col_expr, &col_expr));
                bound.calc_funcs.push(col_expr);
            }
            return Ok(bound);
        }

        let col = &order_by_items[0].col;
        let bound_expr = bound_clause.expr.as_ref().expect("range bound expr");

        let mut checker = ParamMarkerInPrepareChecker::new(in_execute);
        checker.accept(bound_expr);

        let expr = eval_window_range_bound_constant(
            &*ctx.expr_ctx,
            Some(&mut *ctx.vars),
            bound_expr,
            &spec.name.o,
            checker.in_prepare_stmt,
            bound_clause.unit != ast::TimeUnitType::Invalid,
        )?;

        // If it has paramMarker and is in prepare stmt. We don't need to eval it since its value is not decided yet.
        if !checker.in_prepare_stmt {
            // Do not raise warnings for truncate.
            let expr_ctx = ctx_with_handle_truncate_err_level(
                Arc::clone(&ctx.expr_ctx) as tidb_sessionctx::exprctx::BuildContextRef,
                errctx::LevelIgnore,
            );
            match expr.eval_int(&*expr_ctx.get_eval_ctx(), &EvalState::new(), Row::default()) {
                Ok(Some(u_val)) if u_val >= 0 => {}
                Err(e) if blocked_by(&e).is_some() => return Err(e),
                _ => {
                    return Err(ErrWindowFrameIllegal.gen_with_stack_by_args(go_args![
                        get_window_name(&spec.name.o).to_owned()
                    ]));
                }
            }
        }

        bound.is_explicit_range = true;
        let desc = order_by_items[0].desc;
        let col_expr = PExpr::Column(Column::clone(col)).into_ref();
        let const_expr = PExpr::Constant(expr).into_ref();
        let calc_func = if bound_clause.unit != ast::TimeUnitType::Invalid {
            let unit_val = bound_clause.unit.as_str();
            let unit = PExpr::Constant(Constant::new(
                new_string_datum(unit_val),
                new_field_type(TypeVarchar),
            ))
            .into_ref();

            // When the order is asc:
            //   `+` for following, and `-` for the preceding
            // When the order is desc, `+` becomes `-` and vice-versa.
            let func_name = if (!desc && bound.tp == ast::BoundType::Preceding)
                || (desc && bound.tp == ast::BoundType::Following)
            {
                ast::funcs::DateSub
            } else {
                ast::funcs::DateAdd
            };

            new_function_base(
                &*ctx.expr_ctx,
                func_name,
                (*col.ret_type).clone(),
                vec![Arc::clone(&col_expr), const_expr, unit],
            )?
        } else {
            // When the order is asc:
            //   `+` for following, and `-` for the preceding
            // When the order is desc, `+` becomes `-` and vice-versa.
            let func_name = if (!desc && bound.tp == ast::BoundType::Preceding)
                || (desc && bound.tp == ast::BoundType::Following)
            {
                ast::funcs::Minus
            } else {
                ast::funcs::Plus
            };

            new_function_base(
                &*ctx.expr_ctx,
                func_name,
                (*col.ret_type).clone(),
                vec![Arc::clone(&col_expr), const_expr],
            )?
        };
        bound.calc_funcs.push(calc_func);

        let cmp_data_type =
            get_accurate_cmp_type(&*ctx.eval_ctx(), &col_expr, &bound.calc_funcs[0]);
        bound.update_cmp_funcs_and_cmp_data_type(cmp_data_type);
        Ok(bound)
    }

    /// buildWindowFunctionFrame builds the window function frames.
    // go: PlanBuilder.buildWindowFunctionFrame L1 [M-CTX]
    fn build_window_function_frame(
        &self,
        ctx: &mut PlanCtx<'_>,
        spec: &WindowSpecW<'ast>,
        order_by_items: &[SortItem],
    ) -> Result<Option<WindowFrame>, Error> {
        let Some(frame_clause) = spec.frame.as_ref().map(CowFrame::as_frame) else {
            return Ok(None);
        };
        let start = self.build_window_function_frame_bound(
            ctx,
            spec,
            order_by_items,
            &frame_clause.extent.start,
        )?;
        let end = self.build_window_function_frame_bound(
            ctx,
            spec,
            order_by_items,
            &frame_clause.extent.end,
        )?;
        Ok(Some(WindowFrame {
            tp: frame_clause.tp,
            start: Some(start),
            end: Some(end),
        }))
    }

    // go: PlanBuilder.checkWindowFuncArgs L1 [M-DEFER, M-CTX]
    fn check_window_func_args(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        p: PlanId,
        window_func_exprs: &[&'ast ast::WindowFuncExpr],
        window_agg_map: Option<&AggMapper<'_>>,
    ) -> Result<(), Error> {
        let origin_col_priv = self.check_col_priv;
        self.check_col_priv = CheckSelectColumnPrivOption::ReportColumnErrOption;
        let res = self.check_window_func_args_inner(ctx, p, window_func_exprs, window_agg_map);
        self.check_col_priv = origin_col_priv;
        res
    }

    // go-part: PlanBuilder.checkWindowFuncArgs
    fn check_window_func_args_inner(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        p: PlanId,
        window_func_exprs: &[&'ast ast::WindowFuncExpr],
        window_agg_map: Option<&AggMapper<'_>>,
    ) -> Result<(), Error> {
        let in_execute = ctx.vars.stmt_ctx().in_prepared_plan_building;
        let mut checker = ParamMarkerInPrepareChecker::new(in_execute);
        for window_func_expr in window_func_exprs {
            if window_func_expr.name.to_lowercase() == ast::funcs::AggFuncGroupConcat {
                return Err(ErrNotSupportedYet
                    .gen_with_stack_by_args(go_args!["group_concat as window function"]));
            }
            let args =
                self.build_args4_window_func(ctx, p, &window_func_expr.args, window_agg_map)?;
            let arg0_not_null_uid = args.first().and_then(|e| match &**e {
                PExpr::Column(c) if has_not_null_flag(c.ret_type.get_flag()) => Some(c.unique_id),
                _ => None,
            });
            checker.in_prepare_stmt = false;
            for expr in &window_func_expr.args {
                checker.accept(expr);
            }
            let Some(desc) = new_window_func_desc(
                &*ctx.expr_ctx,
                &window_func_expr.name,
                args,
                checker.in_prepare_stmt,
            )?
            else {
                return Err(ErrWrongArguments
                    .gen_with_stack_by_args(go_args![window_func_expr.name.to_lowercase()]));
            };
            // Go aliasing (M-FT): window_func.go:76 & logical_plan_builder.go:7136 (#402).
            // Go strips NotNullFlag via NewWindowFuncDesc inside checkWindowFuncArgs — before ANY
            // window group is built — mutating the shared *FieldType pointer of args[0]. Clearing
            // NotNullFlag on `p` right here ensures every window group (even one built before the
            // first_value/last_value/nth_value group, e.g.
            // `SELECT LEAD(k,1,0) OVER (ORDER BY k), FIRST_VALUE(k) OVER (ORDER BY id) FROM sbtest1`)
            // sees the nullable column type when building its own projection and descriptors.
            // Note: in Go, shared *FieldType aliasing can also reach a DataSource column or an
            // aggregation's `firstrow` column with a different unique_id (e.g.
            // `SELECT FIRST_VALUE(a) OVER () FROM t GROUP BY a`, currently blocked at D09.13);
            // verify that path when D09.13 opens.
            if let Some(uid) = arg0_not_null_uid
                && desc
                    .base
                    .args
                    .first()
                    .is_some_and(|e| !has_not_null_flag(e.get_type(&*ctx.eval_ctx()).get_flag()))
            {
                clear_not_null_in_subtree(&mut ctx.arena, p, uid);
            }
        }
        Ok(())
    }

    // go: PlanBuilder.buildWindowFunctions L1 [M-DEFER, M-FT, M-PLAN, M-CTX]
    #[allow(clippy::too_many_arguments)]
    fn build_window_functions(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        p: PlanId,
        grouped_funcs: &HashMap<WindowSpecId, Vec<&'ast ast::WindowFuncExpr>>,
        ordered_spec: &[WindowSpecId],
        local_specs: &[WindowSpecW<'ast>],
        agg_map: Option<&AggMapper<'_>>,
    ) -> Result<(PlanId, WindowMapper<'ast>), Error> {
        if self.building_cte
            && let Some(cur) = self.outer_ctes.last_mut()
        {
            cur.contain_recursive_forbidden_operator = true;
        }
        let origin_col_priv = self.check_col_priv;
        self.check_col_priv = CheckSelectColumnPrivOption::ReportColumnErrOption;
        let res = self.build_window_functions_inner(
            ctx,
            p,
            grouped_funcs,
            ordered_spec,
            local_specs,
            agg_map,
        );
        self.check_col_priv = origin_col_priv;
        res
    }

    // go-part: PlanBuilder.buildWindowFunctions
    #[allow(clippy::too_many_arguments)]
    fn build_window_functions_inner(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        mut p: PlanId,
        grouped_funcs: &HashMap<WindowSpecId, Vec<&'ast ast::WindowFuncExpr>>,
        ordered_spec: &[WindowSpecId],
        local_specs: &[WindowSpecW<'ast>],
        agg_map: Option<&AggMapper<'_>>,
    ) -> Result<(PlanId, WindowMapper<'ast>), Error> {
        let mut args: Vec<&'ast Expr> = Vec::with_capacity(4);
        let mut window_map: WindowMapper<'ast> = WindowMapper::new();
        let in_execute = ctx.vars.stmt_ctx().in_prepared_plan_building;
        let sorted =
            sort_window_specs(grouped_funcs, ordered_spec, &self.window_specs, local_specs);
        for window_group in sorted {
            args.clear();
            let funcs = window_group.funcs;
            for window_func in &funcs {
                args.extend(window_func.args.iter());
            }
            // Borrow spec by copying its lightweight handles before calling `&mut self` methods.
            let spec_view = {
                let s = resolve_spec_id(window_group.spec, &self.window_specs, local_specs);
                WindowSpecW {
                    name: s.name.clone(),
                    ref_: s.ref_.clone(),
                    partition_by: s.partition_by,
                    order_by: s.order_by,
                    frame: None,
                    only_alias: s.only_alias,
                }
            };
            let (np, partition_by, order_by, mut built_args) =
                self.build_projection_for_window(ctx, p, &spec_view, &args, agg_map)?;
            if funcs.is_empty() {
                // len(funcs) == 0 indicates this an unused named window spec,
                // so we just check for its validity and don't have to build plan for it.
                let spec = resolve_spec_id(window_group.spec, &self.window_specs, local_specs);
                self.check_origin_window_spec(ctx, spec, &order_by)?;
                continue;
            }
            self.check_origin_window_funcs(ctx, &funcs, &order_by)?;
            let frame = {
                let spec = resolve_spec_id(window_group.spec, &self.window_specs, local_specs);
                self.build_window_function_frame(ctx, spec, &order_by)?
            };

            let mut window = LogicalWindow::init(
                Vec::new(),
                partition_by,
                order_by,
                frame,
                ctx,
                self.get_select_offset(),
            );
            let mut window_names = names_of(&ctx.arena, np).clone();
            let mut schema = schema_of(&ctx.arena, np).clone_schema();
            let mut descs: Vec<tidb_expression::aggregation::WindowFuncDesc> =
                Vec::with_capacity(funcs.len());
            let mut pre_args = 0usize;
            let mut checker = ParamMarkerInPrepareChecker::new(in_execute);
            for window_func in funcs {
                checker.in_prepare_stmt = false;
                for expr in &window_func.args {
                    checker.accept(expr);
                }
                let next_pre = pre_args + window_func.args.len();
                let wf_args: Vec<ExprRef> = built_args[pre_args..next_pre].to_vec();
                let arg0_not_null_uid = wf_args.first().and_then(|e| match &**e {
                    PExpr::Column(c) if has_not_null_flag(c.ret_type.get_flag()) => {
                        Some(c.unique_id)
                    }
                    _ => None,
                });
                let Some(mut desc) = new_window_func_desc(
                    &*ctx.expr_ctx,
                    &window_func.name,
                    wf_args,
                    checker.in_prepare_stmt,
                )?
                else {
                    return Err(ErrWrongArguments
                        .gen_with_stack_by_args(go_args![window_func.name.to_lowercase()]));
                };
                // Go aliasing (M-FT): window_func.go:76 & logical_plan_builder.go:7251 (#402).
                // For first_value/last_value/nth_value (non-enum/set), Go's DelFlag(NotNullFlag)
                // mutates the shared *FieldType pointer of args[0], clearing NotNullFlag on the
                // source column across the LogicalWindow schema and all descendants down to
                // DataSource (without touching TableInfo). Propagate it so ColumnPruner and
                // ProjectionEliminator cannot restore NotNullFlag from child schemas.
                if let Some(uid) = arg0_not_null_uid
                    && desc.base.args.first().is_some_and(|e| {
                        !has_not_null_flag(e.get_type(&*ctx.eval_ctx()).get_flag())
                    })
                {
                    for col in &mut schema.columns {
                        if col.unique_id == uid && has_not_null_flag(col.ret_type.get_flag()) {
                            Arc::make_mut(&mut Arc::make_mut(col).ret_type).del_flag(NotNullFlag);
                        }
                    }
                    for item in window
                        .partition_by
                        .iter_mut()
                        .chain(window.order_by.iter_mut())
                    {
                        if item.col.unique_id == uid
                            && has_not_null_flag(item.col.ret_type.get_flag())
                        {
                            Arc::make_mut(&mut Arc::make_mut(&mut item.col).ret_type)
                                .del_flag(NotNullFlag);
                        }
                    }
                    for prev_desc in &mut descs {
                        for arg in &mut prev_desc.base.args {
                            clear_not_null_in_expr(arg, uid);
                        }
                    }
                    for rem_arg in &mut built_args[next_pre..] {
                        clear_not_null_in_expr(rem_arg, uid);
                    }
                    clear_not_null_in_frame(&mut window.frame, uid);
                    clear_not_null_in_subtree(&mut ctx.arena, np, uid);
                }
                pre_args = next_pre;
                desc.wrap_cast_for_agg_args(&*ctx.expr_ctx)?;
                let ret_tp = Arc::clone(&desc.base.ret_tp);
                descs.push(desc);
                window_map.insert(ByAddr::new(window_func), schema.len() as isize);
                schema.append([Arc::new(Column {
                    unique_id: ctx.vars.alloc_plan_column_id(),
                    ret_type: ret_tp,
                    ..Column::default()
                })]);
                window_names.push(EmptyName.clone());
            }
            window.window_func_descs = descs;
            window.set_children(vec![np]);
            window.sp.set_schema(Some(schema));
            window.sp.set_output_names(window_names);
            p = ctx.arena.alloc(Box::new(window));
        }
        Ok((p, window_map))
    }

    /// checkOriginWindowFuncs checks the validity for original window specifications for a group of functions.
    /// Because the grouped specification is different from them, we should especially check them before build window frame.
    // go: PlanBuilder.checkOriginWindowFuncs L1
    fn check_origin_window_funcs(
        &self,
        ctx: &PlanCtx<'_>,
        funcs: &[&'ast ast::WindowFuncExpr],
        order_by_items: &[SortItem],
    ) -> Result<(), Error> {
        for f in funcs {
            if f.ignore_null {
                return Err(ErrNotSupportedYet.gen_with_stack_by_args(go_args!["IGNORE NULLS"]));
            }
            if f.distinct {
                return Err(ErrNotSupportedYet
                    .gen_with_stack_by_args(go_args!["<window function>(DISTINCT ..)"]));
            }
            if f.from_last {
                return Err(ErrNotSupportedYet.gen_with_stack_by_args(go_args!["FROM LAST"]));
            }
            let name_l = f.spec.name.l();
            if !name_l.is_empty() {
                let spec = &self.window_specs[self.window_spec_index[&name_l]];
                self.check_origin_window_spec(ctx, spec, order_by_items)?;
            } else {
                let spec = WindowSpecW::of_ast(&f.spec);
                self.check_origin_window_spec(ctx, &spec, order_by_items)?;
            }
        }
        Ok(())
    }

    /// checkOriginWindowSpec checks the validity for given window specification.
    // go: PlanBuilder.checkOriginWindowSpec L1
    fn check_origin_window_spec(
        &self,
        ctx: &PlanCtx<'_>,
        spec: &WindowSpecW<'ast>,
        order_by_items: &[SortItem],
    ) -> Result<(), Error> {
        let Some(frame) = spec.frame.as_ref().map(CowFrame::as_frame) else {
            return Ok(());
        };
        if frame.tp == ast::FrameType::Groups {
            return Err(ErrNotSupportedYet.gen_with_stack_by_args(go_args!["GROUPS"]));
        }
        let (start, end) = (&frame.extent.start, &frame.extent.end);
        if start.tp == ast::BoundType::Following && start.unbounded {
            return Err(ErrWindowFrameStartIllegal
                .gen_with_stack_by_args(go_args![get_window_name(&spec.name.o).to_owned()]));
        }
        if end.tp == ast::BoundType::Preceding && end.unbounded {
            return Err(ErrWindowFrameEndIllegal
                .gen_with_stack_by_args(go_args![get_window_name(&spec.name.o).to_owned()]));
        }
        if start.tp == ast::BoundType::Following
            && (end.tp == ast::BoundType::Preceding || end.tp == ast::BoundType::CurrentRow)
        {
            return Err(ErrWindowFrameIllegal
                .gen_with_stack_by_args(go_args![get_window_name(&spec.name.o).to_owned()]));
        }
        if (start.tp == ast::BoundType::Following || start.tp == ast::BoundType::CurrentRow)
            && end.tp == ast::BoundType::Preceding
        {
            return Err(ErrWindowFrameIllegal
                .gen_with_stack_by_args(go_args![get_window_name(&spec.name.o).to_owned()]));
        }

        self.check_origin_window_frame_bound(ctx, start, spec, order_by_items)?;
        self.check_origin_window_frame_bound(ctx, end, spec, order_by_items)?;
        Ok(())
    }

    // go: PlanBuilder.checkOriginWindowFrameBound L1 [M-CTX]
    fn check_origin_window_frame_bound(
        &self,
        ctx: &PlanCtx<'_>,
        bound: &ast::FrameBound,
        spec: &WindowSpecW<'ast>,
        order_by_items: &[SortItem],
    ) -> Result<(), Error> {
        if bound.tp == ast::BoundType::CurrentRow || bound.unbounded {
            return Ok(());
        }

        let frame_type = spec.frame.as_ref().expect("frame").as_frame().tp;
        if frame_type == ast::FrameType::Rows {
            if bound.unit != ast::TimeUnitType::Invalid {
                return Err(ErrWindowRowsIntervalUse
                    .gen_with_stack_by_args(go_args![get_window_name(&spec.name.o).to_owned()]));
            }
            let in_execute = ctx.vars.stmt_ctx().in_prepared_plan_building;
            let (_, is_null, is_expected_type) = get_uint_from_node(
                &*ctx.expr_ctx,
                bound.expr.as_ref().expect("rows bound expr"),
                false,
                in_execute,
            );
            if is_null || !is_expected_type {
                return Err(ErrWindowFrameIllegal
                    .gen_with_stack_by_args(go_args![get_window_name(&spec.name.o).to_owned()]));
            }
            return Ok(());
        }

        if order_by_items.len() != 1 {
            return Err(ErrWindowRangeFrameOrderType
                .gen_with_stack_by_args(go_args![get_window_name(&spec.name.o).to_owned()]));
        }
        let order_item_type = order_by_items[0].col.ret_type.get_type();
        let (is_numeric, is_temporal) = (
            is_type_numeric(order_item_type),
            is_type_temporal(order_item_type),
        );
        if !is_numeric && !is_temporal {
            return Err(ErrWindowRangeFrameOrderType
                .gen_with_stack_by_args(go_args![get_window_name(&spec.name.o).to_owned()]));
        }
        if bound.unit != ast::TimeUnitType::Invalid && !is_temporal {
            return Err(ErrWindowRangeFrameNumericType
                .gen_with_stack_by_args(go_args![get_window_name(&spec.name.o).to_owned()]));
        }
        if bound.unit == ast::TimeUnitType::Invalid && !is_numeric {
            return Err(ErrWindowRangeFrameTemporalType
                .gen_with_stack_by_args(go_args![get_window_name(&spec.name.o).to_owned()]));
        }
        Ok(())
    }

    // go: PlanBuilder.handleDefaultFrame L1 [M-CTX]
    fn handle_default_frame(
        &self,
        ctx: &PlanCtx<'_>,
        spec: &WindowSpecW<'ast>,
        window_func_name: &str,
    ) -> Option<WindowSpecW<'ast>> {
        let need = need_frame(window_func_name);
        // According to MySQL, In the absence of a frame clause, the default frame depends on whether an ORDER BY clause is present:
        //   (1) With order by, the default frame is equivalent to "RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW";
        //   (2) Without order by, the default frame includes all partition rows, equivalent to "RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING",
        //       or "ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING", which is the same as an empty frame.
        if need && spec.frame.is_none() && spec.order_by.is_some() {
            return Some(spec.with_frame(Some(CowFrame::Owned(ast::FrameClause {
                tp: ast::FrameType::Ranges,
                extent: ast::FrameExtent {
                    start: ast::FrameBound {
                        tp: ast::BoundType::Preceding,
                        unbounded: true,
                        ..Default::default()
                    },
                    end: ast::FrameBound {
                        tp: ast::BoundType::CurrentRow,
                        ..Default::default()
                    },
                },
            }))));
        }
        // "RANGE/ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING" is equivalent to empty frame.
        if need
            && let Some(f) = spec.frame.as_ref().map(CowFrame::as_frame)
            && f.extent.start.unbounded
            && f.extent.end.unbounded
        {
            return Some(spec.with_frame(None));
        }
        if !need {
            let mut updated = false;
            let mut new_frame: Option<CowFrame<'ast>> = None;

            // For functions that operate on the entire partition, the frame clause will be ignored.
            if spec.frame.is_some() {
                let spec_name = &spec.name.o;
                ctx.vars
                    .stmt_ctx()
                    .append_note(ErrWindowFunctionIgnoresFrame.fast_gen_by_args(go_args![
                        window_func_name.to_owned(),
                        get_window_name(spec_name).to_owned()
                    ]));
                updated = true;
            }
            if ctx.vars.enable_pipelined_window_exec {
                let (use_def, default_frame) = use_default_frame(window_func_name);
                if use_def {
                    new_frame = Some(CowFrame::Owned(default_frame));
                    updated = true;
                }
            }
            if updated {
                return Some(spec.with_frame(new_frame));
            }
        }
        None
    }

    /// groupWindowFuncs groups the window functions according to the window specification name.
    // go: PlanBuilder.groupWindowFuncs L2 (immutable AST uses WindowSpecId and local_specs; deterministic unused-window order, M-MAPORDER)
    #[allow(clippy::type_complexity)]
    fn group_window_funcs(
        &self,
        ctx: &PlanCtx<'_>,
        window_funcs: &[&'ast ast::WindowFuncExpr],
    ) -> Result<
        (
            HashMap<WindowSpecId, Vec<&'ast ast::WindowFuncExpr>>,
            Vec<WindowSpecId>,
            Vec<WindowSpecW<'ast>>,
        ),
        Error,
    > {
        // updatedSpecMap is used to handle the specifications that have frame clause changed.
        let mut updated_spec_map: HashMap<String, Vec<WindowSpecId>> = HashMap::new();
        let mut grouped_window: HashMap<WindowSpecId, Vec<&'ast ast::WindowFuncExpr>> =
            HashMap::new();
        let mut ordered_spec: Vec<WindowSpecId> = Vec::with_capacity(window_funcs.len());
        let mut local_specs: Vec<WindowSpecW<'ast>> = Vec::new();

        for &window_func in window_funcs {
            if window_func.spec.name.l().is_empty() {
                let mut spec = WindowSpecW::of_ast(&window_func.spec);
                let ref_l = spec.ref_.l();
                if !ref_l.is_empty() {
                    let Some(&ref_idx) = self.window_spec_index.get(&ref_l) else {
                        return Err(ErrWindowNoSuchWindow.gen_with_stack_by_args(go_args![
                            get_window_name(&spec.ref_.o).to_owned()
                        ]));
                    };
                    merge_window_spec(&mut spec, &self.window_specs[ref_idx])?;
                }
                if let Some(new_spec) = self.handle_default_frame(ctx, &spec, &window_func.name) {
                    spec = new_spec;
                }
                let id = WindowSpecId::Local(local_specs.len());
                local_specs.push(spec);
                grouped_window.entry(id).or_default().push(window_func);
                append_if_absent_window_spec(&mut ordered_spec, id);
                continue;
            }

            let name = window_func.spec.name.l();
            let Some(&named_idx) = self.window_spec_index.get(&name) else {
                return Err(ErrWindowNoSuchWindow
                    .gen_with_stack_by_args(go_args![window_func.spec.name.o.clone()]));
            };
            let named_id = WindowSpecId::Named(named_idx);
            let spec = &self.window_specs[named_idx];
            match self.handle_default_frame(ctx, spec, &window_func.name) {
                None => {
                    grouped_window
                        .entry(named_id)
                        .or_default()
                        .push(window_func);
                    append_if_absent_window_spec(&mut ordered_spec, named_id);
                }
                Some(new_spec) => {
                    let updated_id = if let Some(existing_ids) = updated_spec_map.get_mut(&name) {
                        let mut found = None;
                        for &cand_id in existing_ids.iter() {
                            let cand = resolve_spec_id(cand_id, &self.window_specs, &local_specs);
                            if spec_equal(Some(cand), Some(&new_spec))? {
                                found = Some(cand_id);
                                break;
                            }
                        }
                        if let Some(id) = found {
                            id
                        } else {
                            let id = WindowSpecId::Local(local_specs.len());
                            local_specs.push(new_spec);
                            existing_ids.push(id);
                            id
                        }
                    } else {
                        let id = WindowSpecId::Local(local_specs.len());
                        local_specs.push(new_spec);
                        updated_spec_map.insert(name, vec![id]);
                        id
                    };
                    grouped_window
                        .entry(updated_id)
                        .or_default()
                        .push(window_func);
                    append_if_absent_window_spec(&mut ordered_spec, updated_id);
                }
            }
        }
        // Unused window specs should also be checked in b.buildWindowFunctions,
        // so we add them to `groupedWindow` with empty window functions (declaration order, M-MAPORDER).
        for (i, spec) in self.window_specs.iter().enumerate() {
            let id = WindowSpecId::Named(i);
            if !grouped_window.contains_key(&id) && !updated_spec_map.contains_key(&spec.name.l()) {
                grouped_window.insert(id, Vec::new());
                append_if_absent_window_spec(&mut ordered_spec, id);
            }
        }
        Ok((grouped_window, ordered_spec, local_specs))
    }
}

/// `addExtraPhysTblIDColumn4DS` (`pkg/planner/core/logical_plan_builder.go:4725`): appends
/// the `_tidb_tid` extra physical table ID column to a partitioned `DataSource` (for
/// `SELECT ... FOR UPDATE` and union scans of partitioned tables).
// go: addExtraPhysTblIDColumn4DS L1 [M-CTX]
pub fn add_extra_phys_tbl_id_column4_ds(ds: &mut DataSource, unique_id: i64) -> Arc<Column> {
    // Avoid adding multiple times (should never happen!)
    for col in ds.tbl_cols.iter().rev() {
        if col.id == ExtraPhysTblID as i64 {
            return Arc::clone(col);
        }
    }
    let pid_col = Arc::new(Column {
        ret_type: Arc::new(new_field_type(TypeLonglong)),
        unique_id,
        id: ExtraPhysTblID as i64,
        orig_name: format!(
            "{}.{}.{}",
            ds.db_name.o, ds.table_info.name.o, ExtraPhysTblIDName.o
        ),
        ..Default::default()
    });

    ds.columns.push(Arc::new(new_extra_phys_tbl_id_col_info()));
    if ds.sp.schema_opt().is_some() {
        ds.sp.schema_cell_mut().append([Arc::clone(&pid_col)]);
    }
    let mut names = ds.sp.output_names_opt().cloned().unwrap_or_default();
    names.push(Arc::new(FieldName {
        db_name: ds.db_name.clone(),
        tbl_name: ds.table_info.name.clone(),
        col_name: ExtraPhysTblIDName.clone(),
        orig_col_name: ExtraPhysTblIDName.clone(),
        ..Default::default()
    }));
    ds.sp.set_output_names(names);
    ds.append_table_col(Arc::clone(&pid_col));
    pid_col
}

/// UPDATE / DELETE helpers.
// glue: stub of getTableOffset, blocked-by:D09.15 (UPDATE / DELETE)
// glue: stub of collectTableName, blocked-by:D09.15 (UPDATE / DELETE)
pub fn get_table_offset() -> Result<(), Error> {
    Err(blocked("D09.15", "getTableOffset (UPDATE / DELETE)"))
}

// go: appendDynamicVisitInfo L1
pub fn append_dynamic_visit_info(
    vi: &mut Vec<VisitInfo>,
    privs: Vec<String>,
    with_grant: bool,
    err: Option<Error>,
) {
    vi.push(VisitInfo {
        privilege: ExtendedPriv.0,
        dynamic_privs: privs,
        dynamic_with_grant: with_grant,
        err,
        ..Default::default()
    });
}

// go: appendMultiColumns2VisitInfo L1
pub fn append_multi_columns2_visit_info(
    vi: &mut Vec<VisitInfo>,
    privilege: u64,
    db: &str,
    tbl: &str,
    cols: &[Arc<ColumnInfo>],
    err: Option<Error>,
) {
    for col in cols {
        vi.push(VisitInfo {
            privilege,
            db: db.to_owned(),
            table: tbl.to_owned(),
            column: col.name.l.clone(),
            err: err.clone(),
            ..Default::default()
        });
    }
}

// go: getInnerFromParenthesesAndUnaryPlus L1
pub fn get_inner_from_parentheses_and_unary_plus(expr: &Expr) -> &Expr {
    if let Expr::Paren(pexpr) = expr {
        return get_inner_from_parentheses_and_unary_plus(pexpr);
    }
    if let Expr::Unary(uexpr) = expr
        && uexpr.op == ast::Op::Plus
    {
        return get_inner_from_parentheses_and_unary_plus(&uexpr.v);
    }
    expr
}

// go: hasMPPJoinHints L1
pub fn has_mpp_join_hints(prefer_join_type: u64) -> bool {
    (prefer_join_type & PreferBCJoin > 0) || (prefer_join_type & PreferShuffleJoin > 0)
}

/// isJoinHintSupportedInMPPMode is used to check if the specified join hint is available under MPP mode.
// go: isJoinHintSupportedInMPPMode L1
pub fn is_join_hint_supported_in_mpp_mode(prefer_join_type: u64) -> bool {
    if prefer_join_type == 0 {
        return true;
    }
    let mpp_mask = PreferShuffleJoin ^ PreferBCJoin;
    // Currently, TiFlash only supports HASH JOIN, so the hint for HASH JOIN is available while other join method hints are forbidden.
    let join_method_hint_supported_by_tiflash = PreferHashJoin
        ^ PreferLeftAsHJBuild
        ^ PreferRightAsHJBuild
        ^ PreferLeftAsHJProbe
        ^ PreferRightAsHJProbe;
    let ones_count =
        (prefer_join_type & !join_method_hint_supported_by_tiflash & !mpp_mask).count_ones();
    ones_count < 1
}

// ---------------------------------------------------------------- SELECT and data source

impl<'ast> PlanBuilder<'ast> {
    /// buildSelect. The branches the slice does not need stop at the place Go takes them
    /// (D09.1 spec §5): WITH (D09.5), GROUP BY, window functions, aggregation and DISTINCT
    /// (D09.4), subqueries (D09.6), the lock clause (the lock operator, D09.14). The
    /// recursive-CTE checks and `tryToBuildSequence` only act inside CTEs, which are not built
    /// yet.
    ///
    /// `sel.QueryBlockOffset` is the hint handler's ([`QBHintHandler::query_block_offset`],
    /// D13.3): 0 without a handler or for a SELECT it did not walk, as with Go's
    /// `BuildLogicalPlanForTest`. `push_table_hints` resolves current-block hints through
    /// `GetCurrentStmtHints` and `ParsePlanHints`, and `pop_table_hints` reports unmatched
    /// table/index/storage hints on exit.
    // go: PlanBuilder.buildSelect L2 (CTEs, windows, ROLLUP, subqueries and locks are boundary stubs)
    pub fn build_select(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        sel: &'ast ast::SelectStmt,
    ) -> Result<PlanId, Error> {
        let qb_offset = self
            .hint_processor
            .as_ref()
            .map_or(0, |hp| hp.query_block_offset(sel));
        self.push_select_offset(qb_offset);
        self.push_table_hints(ctx, sel, qb_offset);
        let origin = self.in_straight_join;
        self.in_straight_join = sel.select_stmt_opts.straight_join;
        let res = self.build_select_inner(ctx, sel);
        self.in_straight_join = origin;
        self.pop_select_offset();
        // table hints are only visible in the current SELECT statement.
        self.pop_table_hints(ctx);
        res
    }

    // go: PlanBuilder.pushTableHints L1
    fn push_table_hints(
        &mut self,
        ctx: &PlanCtx<'_>,
        sel: &'ast ast::SelectStmt,
        current_level: isize,
    ) {
        let sc = ctx.vars.stmt_ctx();
        let hints: Vec<tidb_parser::ast::TableOptimizerHint> = match &self.hint_processor {
            Some(hp) => {
                let raw_with_addrs: Vec<(
                    crate::hint::HintAddr,
                    tidb_parser::ast::TableOptimizerHint,
                )> = if let Some(left) = hp.select_left_hints(sel) {
                    left.to_vec()
                } else {
                    sel.table_hints
                        .iter()
                        .chain(sel.select_stmt_opts.table_hints.iter())
                        .map(|h| (h as *const _ as usize, h.clone()))
                        .collect()
                };
                hp.get_current_stmt_hints(
                    &raw_with_addrs,
                    current_level,
                    self.hint_state.as_mut(),
                    Some(sc),
                )
            }
            None => sel
                .table_hints
                .iter()
                .chain(sel.select_stmt_opts.table_hints.iter())
                .cloned()
                .collect(),
        };
        let current_db = &ctx.vars.current_db;
        let (plan_hints, sub_query_hint_flags) = parse_plan_hints(
            &hints,
            current_level,
            current_db,
            self.hint_processor.as_deref(),
            sc.stmt_hints.straight_join_order,
            self.sub_query_ctx == SubQueryCtx::HandlingInSubquery,
            self.sub_query_ctx == SubQueryCtx::HandlingExistsSubquery,
            self.sub_query_ctx == SubQueryCtx::NotHandlingSubquery,
            sc,
        );
        self.table_hint_info.push(Arc::new(plan_hints));
        self.sub_query_hint_flags |= sub_query_hint_flags;
    }

    // go: PlanBuilder.popTableHints L1
    fn pop_table_hints(&mut self, ctx: &PlanCtx<'_>) {
        if let Some(hint_info) = self.table_hint_info.pop() {
            for warning in collect_unmatched_hint_warnings(&hint_info) {
                ctx.vars.stmt_ctx().set_hint_warning(&warning);
            }
        }
    }

    // go-part: PlanBuilder.buildSelect
    fn build_select_inner(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        sel: &'ast ast::SelectStmt,
    ) -> Result<PlanId, Error> {
        if self.building_recursive_part_for_cte {
            // Check for DISTINCT
            if sel.distinct {
                return Err(ErrNotSupportedYet.gen_with_stack_by_args(go_args![
                    "ORDER BY / LIMIT / SELECT DISTINCT in recursive query block of Common Table Expression"
                ]));
            }
            // Check for ORDER BY and LIMIT - allow them only within LATERAL subqueries
            if (sel.order_by.is_some() || sel.limit.is_some()) && !self.building_lateral_subquery {
                return Err(ErrNotSupportedYet.gen_with_stack_by_args(go_args![
                    "ORDER BY / LIMIT / SELECT DISTINCT in recursive query block of Common Table Expression"
                ]));
            }
            if sel.group_by.is_some() {
                return Err(ErrCTERecursiveForbidsAggregation
                    .fast_gen_by_args(go_args![self.gen_cte_table_name_for_error()]));
            }
        }

        // set for update read to true before building result set node
        if is_for_update_read_select_lock(sel.lock_info.as_deref()) {
            self.is_for_update_read = true;
        }

        if self.table_hints().is_some_and(|h| h.cte_merge) {
            if self.building_cte {
                if self.is_cte {
                    if let Some(cur) = self.outer_ctes.last_mut() {
                        cur.force_inline_by_hint_or_var = true;
                    }
                } else if !self.building_recursive_part_for_cte {
                    // If there has subquery which is not CTE and using `MERGE()` hint, show warning.
                    ctx.vars.stmt_ctx().set_hint_warning(
                        "Hint merge() is inapplicable. Please check whether the hint is used in the right place, you should use this hint inside the CTE.",
                    );
                }
            } else if !self.building_cte && !self.is_cte {
                ctx.vars.stmt_ctx().set_hint_warning(
                    "Hint merge() is inapplicable. Please check whether the hint is used in the right place, you should use this hint inside the CTE.",
                );
            }
        }

        let saved_outer_ctes_len = self.outer_ctes.len();
        let current_layer_ctes = if let Some(with) = &sel.with {
            match self.build_with(ctx, with) {
                Ok(range) => Some(range),
                Err(e) => {
                    self.outer_ctes.truncate(saved_outer_ctes_len);
                    return Err(e);
                }
            }
        } else {
            None
        };
        let res = self.build_select_after_with(ctx, sel, current_layer_ctes);
        self.outer_ctes.truncate(saved_outer_ctes_len);
        res
    }

    // go-part: PlanBuilder.buildSelect
    fn build_select_after_with(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        sel: &'ast ast::SelectStmt,
        current_layer_ctes: Option<std::ops::Range<usize>>,
    ) -> Result<PlanId, Error> {
        let mut p = self.build_table_refs(ctx, sel.from.as_deref())?;

        let client_enc = self
            .client_enc
            .unwrap_or(tidb_parser::gocharset::encoding::Encoding::UTF8);
        let fields: Vec<SelectFieldW<'ast>> = sel
            .fields
            .fields
            .iter()
            .map(|f| SelectFieldW::of_ast(f, self.raw_sql, client_enc))
            .collect();
        let fields = self.unfold_wild_star(&ctx.arena, p, fields)?;
        // b.capFlag&canExpandAST: set only by CREATE VIEW (addAliasName, D09.15).

        let (gby_exprs, resolved_gby_items, gby_col_replacements) = if let Some(gby) = &sel.group_by
        {
            self.resolve_gby_exprs(ctx, p, gby, &fields)?
        } else {
            (Vec::new(), Vec::new(), HashMap::new())
        };

        // `checkOnlyFullGroupBy` should be executed before rewrite gbyExprs, because the field type of the fields
        // may change. For example, the length of a string field may change in `adjustRetFtForCastString`
        if SQLMode(ctx.vars.sql_mode).has_only_full_group_by()
            && sel.from.is_some()
            && !ctx.vars.optimizer_enable_new_only_full_group_by_check
        {
            self.check_only_full_group_by(
                &ctx.arena,
                p,
                sel,
                &fields,
                &resolved_gby_items,
                &gby_col_replacements,
            )?;
        }

        let (gby_cols, rollup) = if let Some(gby) = &sel.group_by {
            let (np, cols, r) =
                self.rewrite_gby_exprs(ctx, p, gby, &gby_exprs, &fields, &gby_col_replacements)?;
            p = np;
            (cols, r)
        } else {
            (Vec::new(), false)
        };

        let has_window_func_field = self.detect_select_window(sel);
        // Some SQL statements define WINDOW but do not use them. But we also need to check the window specification list.
        // For example: select id from t group by id WINDOW w AS (ORDER BY uids DESC) ORDER BY id;
        // We don't use the WINDOW w, but if the 'uids' column is not in the table t, we still need to report an error.
        let (window_agg_map, fields, window_agg_col_replacements) =
            if has_window_func_field || !sel.window_specs.is_empty() {
                if self.building_recursive_part_for_cte {
                    return Err(ErrCTERecursiveForbidsAggregation
                        .fast_gen_by_args(go_args![self.gen_cte_table_name_for_error()]));
                }
                self.resolve_window_function(ctx, sel, p, fields)?
            } else {
                (AggMapper::new(), fields, HashMap::new())
            };
        // We must resolve having and order by clause before build projection,
        // because when the query is "select a+1 as b from t having sum(b) < 0", we must replace sum(b) to sum(a+1),
        // which only can be done before building projection and extracting Agg functions.
        let (having_map, order_map, mut fields, mut agg_col_replacements) = self
            .resolve_having_and_order_by(
                ctx,
                sel,
                p,
                fields,
                &resolved_gby_items,
                &gby_col_replacements,
            )?;
        agg_col_replacements.extend(window_agg_col_replacements);

        // We have to resolve correlated aggregate inside sub-queries before building aggregation and building projection,
        // for instance, count(a) inside the sub-query of "select (select count(a)) from t" should be evaluated within
        // the context of the outer query. So we have to extract such aggregates from sub-queries and put them into
        // SELECT field list.
        let correlated_agg_map = self.resolve_correlated_aggregates(ctx, sel, p, &mut fields)?;

        // b.allNames will be used in evalDefaultExpr(). Default function is special because it needs to find the
        // corresponding column name, but does not need the value in the column.
        // For example, select a from t order by default(b), the column b will not be in select fields. Also because
        // buildSort is after buildProjection, so we need get OutputNames before BuildProjection and store in allNames.
        // Otherwise, we will get select fields instead of all OutputNames, so that we can't find the column b in the
        // above example.
        self.all_names.push(names_of(&ctx.arena, p).clone());
        let res = self.build_select_rest(
            ctx,
            sel,
            p,
            &fields,
            gby_cols,
            rollup,
            has_window_func_field,
            &window_agg_map,
            &having_map,
            &order_map,
            &correlated_agg_map,
            &agg_col_replacements,
        );
        self.all_names.pop();
        let p = res?;
        self.try_to_build_sequence(ctx, current_layer_ctes, p)
    }

    // go-part: PlanBuilder.buildSelect
    #[allow(clippy::too_many_arguments)]
    fn build_select_rest(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        sel: &'ast ast::SelectStmt,
        mut p: PlanId,
        fields: &[SelectFieldW<'ast>],
        mut gby_cols: Vec<ExprRef>,
        rollup: bool,
        has_window_func_field: bool,
        window_agg_map: &AggMapper<'ast>,
        having_map: &AggMapper<'ast>,
        order_map: &AggMapper<'ast>,
        correlated_agg_map: &HashMap<ByAddr<'ast, ast::AggregateFuncExpr>, usize>,
        agg_col_replacements: &HashMap<ByAddr<'ast, ast::ColumnName>, usize>,
    ) -> Result<PlanId, Error> {
        if let Some(w) = &sel.where_ {
            p = self.build_selection(ctx, p, w, None)?;
        }
        if let Some(l) = &sel.lock_info
            && l.lock_type != ast::SelectLockType::None
        {
            for t_name in &l.tables {
                // CTE has no *model.HintedTable, we need to skip it.
                let resolved = self.resolve_ctx.as_ref().and_then(|rc| {
                    let guard = rc.lock();
                    guard.get_table_name(t_name).map(|w| {
                        (
                            w.table_info.id,
                            w.table_info.name.l.clone(),
                            w.db_info.as_ref().map(|d| d.name.l.clone()),
                        )
                    })
                });
                let Some((tbl_id, tbl_name_l, db_name_opt)) = resolved else {
                    continue;
                };
                ctx.vars.stmt_ctx_mut().lock_table_ids.insert(tbl_id);
                let db_name = db_name_opt.unwrap_or_else(|| {
                    crate::core::util::get_lower_db(&ci(&t_name.schema), ctx.vars)
                });
                let auth_err = ctx.vars.user.as_ref().map(|user| {
                    ErrTableaccessDenied.gen_with_stack_by_args(go_args![
                        "SELECT with locking clause",
                        user.auth_username.clone(),
                        user.auth_hostname.clone(),
                        tbl_name_l.clone(),
                    ])
                });
                append_visit_info(
                    &mut self.visit_info,
                    (DeletePriv | UpdatePriv | LockTablesPriv).0,
                    &db_name,
                    &tbl_name_l,
                    "",
                    auth_err,
                );
            }
            p = self.build_select_lock(ctx, p, l)?;
        }
        self.handle_helper.pop_map();
        self.handle_helper.push_map(None);

        // Include auxiliary fields appended by resolveWindowFunction / resolveHavingAndOrderBy
        // (Go's detectSelectAgg sees them because Go appends into sel.Fields.Fields in place).
        let has_agg = self.detect_select_agg(sel)
            || fields
                .iter()
                .any(|f| f.wild_card.is_none() && f.expr().is_some_and(has_agg_flag));
        let mut need_build_agg = has_agg;
        let mut agg_funcs = Vec::new();
        let mut total_map = AggMapper::new();
        if has_agg {
            if self.building_recursive_part_for_cte {
                return Err(ErrCTERecursiveForbidsAggregation
                    .gen_with_stack_by_args(go_args![self.gen_cte_table_name_for_error()]));
            }
            (agg_funcs, total_map) = self.extract_agg_funcs_in_select_fields(fields);
            // len(aggFuncs) == 0 and sel.GroupBy == nil indicates that all the aggregate functions inside the SELECT fields
            // are actually correlated aggregates from the outer query, which have already been built in the outer query.
            if agg_funcs.is_empty() && sel.group_by.is_none() {
                need_build_agg = false;
            }
        }
        if need_build_agg {
            // if rollup syntax is specified, Expand OP is required to replicate the data to feed different grouping layout.
            if rollup {
                let (np, new_gby_cols) = self.build_expand(ctx, p, gby_cols)?;
                p = np;
                gby_cols = new_gby_cols;
            }
            let (np, agg_index_map) = self.build_aggregation(
                ctx,
                p,
                &agg_funcs,
                gby_cols,
                Some(correlated_agg_map),
                fields,
                agg_col_replacements,
            )?;
            p = np;
            for idx in total_map.values_mut() {
                *idx = agg_index_map[&(*idx as usize)] as isize;
            }
        }

        // According to https://dev.mysql.com/doc/refman/8.0/en/window-functions-usage.html,
        // we can only process window functions after having clause, so `considerWindow` is false now.
        let (np, mut proj_exprs, mut old_len) = self.build_projection(
            ctx,
            p,
            fields,
            need_build_agg.then_some(&total_map),
            None,
            false,
            sel.order_by.is_some(),
        )?;
        p = np;

        if let Some(h) = &sel.having {
            self.cur_clause = ClauseCode::HavingClause;
            p = self.build_selection(ctx, p, &h.expr, Some(having_map))?;
        }

        let (window_specs, window_spec_index) = build_window_specs(&sel.window_specs)?;
        self.window_specs = window_specs;
        self.window_spec_index = window_spec_index;

        let mut window_mapper: Option<WindowMapper<'ast>> = None;
        if has_window_func_field || !sel.window_specs.is_empty() {
            let window_funcs = extract_window_funcs(fields);
            // we need to check the func args first before we check the window spec
            self.check_window_func_args(ctx, p, &window_funcs, Some(window_agg_map))?;
            let (grouped_funcs, ordered_spec, local_specs) =
                self.group_window_funcs(ctx, &window_funcs)?;
            let (np, mut wm) = self.build_window_functions(
                ctx,
                p,
                &grouped_funcs,
                &ordered_spec,
                &local_specs,
                Some(window_agg_map),
            )?;
            p = np;
            // `hasWindowFuncField == false` means there's only unused named window specs without window functions.
            // In such case plan `p` is not changed, so we don't have to build another projection.
            if has_window_func_field {
                // Now we build the window function fields.
                let (np, pe, ol) = self.build_projection(
                    ctx,
                    p,
                    fields,
                    Some(window_agg_map),
                    Some(&mut wm),
                    true,
                    false,
                )?;
                p = np;
                proj_exprs = pe;
                old_len = ol;
            }
            window_mapper = Some(wm);
        }

        if sel.distinct {
            p = self.build_distinct(ctx, p, old_len)?;
        }

        if let Some(o) = &sel.order_by {
            // flag it if cte contain order by
            if self.building_cte
                && let Some(cur) = self.outer_ctes.last_mut()
            {
                cur.contain_recursive_forbidden_operator = true;
            }

            // We need to keep the ORDER BY clause for the following cases:
            // 1. The select is top level query, order should be honored
            // 2. The query has LIMIT clause
            // 3. The control flag requires keeping ORDER BY explicitly
            if self.qb_offset.len() == 1
                || sel.limit.is_some()
                || !ctx.vars.remove_orderby_in_subquery
            {
                if SQLMode(ctx.vars.sql_mode).has_only_full_group_by() {
                    p = self.build_sort_with_check(
                        ctx,
                        p,
                        &o.items,
                        Some(order_map),
                        window_mapper.as_ref(),
                        Some(&proj_exprs),
                        old_len,
                        sel.distinct,
                    )?;
                } else {
                    p =
                        self.build_sort(ctx, p, &o.items, Some(order_map), window_mapper.as_ref())?;
                }
            }
        }

        if let Some(l) = &sel.limit {
            p = self.build_limit(ctx, p, l)?;
        }

        // sel.Fields.Fields = originalFields: the builder's field list is dropped.
        if old_len != schema_of(&ctx.arena, p).len() {
            let exprs = column2_exprs(&schema_of(&ctx.arena, p).columns[..old_len]);
            let mut proj = LogicalProjection::init(exprs, ctx, self.get_select_offset());
            proj.set_children(vec![p]);
            let mut schema =
                new_schema(schema_of(&ctx.arena, p).clone_schema().columns[..old_len].to_vec());
            for col in schema.columns.iter_mut() {
                Arc::make_mut(col).unique_id = ctx.vars.alloc_plan_column_id();
            }
            proj.sp
                .set_output_names(names_of(&ctx.arena, p)[..old_len].into());
            proj.sp.set_schema(Some(schema));
            return Ok(ctx.arena.alloc(Box::new(proj)));
        }

        Ok(p)
    }

    /// buildMemTable. Admits the statements summary tables (D14.2) and the 8 core
    /// `INFORMATION_SCHEMA` tables (`D12.13` IS1); the other memory tables remain at the
    /// existing boundary stub, checked first so their extractors and retrievers are
    /// never needed.
    // go: PlanBuilder.buildMemTable L2 (statements summary + core 8 IS tables; the others are blocked-by:D10.11)
    pub fn build_mem_table(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        db_name: CIStr,
        table_info: Arc<TableInfo>,
    ) -> Result<PlanId, Error> {
        use crate::core::memtable_infoschema_extractor::{
            InfoSchemaCheckConstraintsExtractor, InfoSchemaColumnsExtractor,
            InfoSchemaDDLExtractor, InfoSchemaIndexesExtractor, InfoSchemaKeyColumnUsageExtractor,
            InfoSchemaPartitionsExtractor, InfoSchemaReferConstExtractor,
            InfoSchemaSchemataExtractor, InfoSchemaSequenceExtractor,
            InfoSchemaStatisticsExtractor, InfoSchemaTableConstraintsExtractor,
            InfoSchemaTablesExtractor, InfoSchemaTiDBCheckConstraintsExtractor,
            InfoSchemaViewsExtractor,
        };
        use crate::core::memtable_predicate_extractor::{
            ClusterLogTableExtractor, ClusterTableExtractor, HotRegionsHistoryTableExtractor,
            InspectionResultTableExtractor, InspectionRuleTableExtractor,
            InspectionSummaryTableExtractor, MemTablePredicateExtractor,
            MetricSummaryTableExtractor, MetricTableExtractor, SlowQueryExtractor,
            StatementsSummaryExtractor, TableStorageStatsExtractor, TiFlashSystemTableExtractor,
            TiKVRegionStatusExtractor, TikvRegionPeersExtractor,
        };
        use tidb_infoschema::memtables::{
            TableAnalyzeStatus, TableAttributes, TableCharacterSets, TableCheckConstraints,
            TableClientErrorsSummaryByHost, TableClientErrorsSummaryByUser,
            TableClientErrorsSummaryGlobal, TableClusterConfig, TableClusterHardware,
            TableClusterInfo, TableClusterLoad, TableClusterLog, TableClusterSystemInfo,
            TableCollationCharacterSetApplicability, TableCollations, TableColumnPrivileges,
            TableColumns, TableConstraints, TableDDLJobs, TableDataLockWaits, TableDeadlocks,
            TableEngines, TableInspectionResult, TableInspectionRules, TableInspectionSummary,
            TableKeyColumn, TableKeywords, TableMemoryUsage, TableMemoryUsageOpsHistory,
            TableMetricSummary, TableMetricSummaryByLabel, TableMetricTables, TablePartitions,
            TablePlacementPolicies, TableProcesslist, TableProfiling, TableReferConst,
            TableResourceGroups, TableRunawayWatches, TableSchemaPrivileges, TableSchemata,
            TableSequences, TableSessionVar, TableSlowQuery, TableStatementsSummary,
            TableStatementsSummaryEvicted, TableStatementsSummaryHistory, TableStatistics,
            TableStorageStats, TableTablePrivileges, TableTables, TableTiDBCheckConstraints,
            TableTiDBHotRegions, TableTiDBHotRegionsHistory, TableTiDBIndexUsage, TableTiDBIndexes,
            TableTiDBServersInfo, TableTiDBTrx, TableTiFlashIndexes, TableTiFlashSegments,
            TableTiFlashTables, TableTiKVRegionPeers, TableTiKVRegionStatus, TableTiKVStoreStatus,
            TableTrxSummary, TableUserAttributes, TableUserPrivileges, TableVariablesInfo,
            TableViews, is_empty_information_schema_table,
        };

        let up_tbl = table_info.name.o.to_uppercase();
        let mut query_time_range = crate::util::misc::QueryTimeRange::default();
        let (allow_mem_table, extractor_opt): (bool, Option<Box<dyn MemTablePredicateExtractor>>) =
            if db_name.l == tidb_infoschema::metadef::MetricSchemaName.l {
                (
                    true,
                    Some(Box::new(MetricTableExtractor::with_explain_ctx(
                        ctx.vars.stmt_ctx().time_zone(),
                        ctx.vars.fields.metric_schema_range_duration,
                        ctx.vars.fields.metric_schema_step,
                    ))),
                )
            } else if db_name.l == tidb_infoschema::metadef::InformationSchemaName.l {
                match up_tbl.as_str() {
                    TableStatementsSummary | TableStatementsSummaryHistory => {
                        (true, Some(Box::new(StatementsSummaryExtractor::default())))
                    }
                    TableInspectionResult => {
                        query_time_range = self.time_range_for_summary_table(ctx);
                        (
                            true,
                            Some(Box::new(InspectionResultTableExtractor::default())),
                        )
                    }
                    TableInspectionSummary => {
                        query_time_range = self.time_range_for_summary_table(ctx);
                        (
                            true,
                            Some(Box::new(InspectionSummaryTableExtractor::default())),
                        )
                    }
                    TableInspectionRules => (
                        true,
                        Some(Box::new(InspectionRuleTableExtractor::default())),
                    ),
                    TableMetricSummary | TableMetricSummaryByLabel => {
                        query_time_range = self.time_range_for_summary_table(ctx);
                        (true, Some(Box::new(MetricSummaryTableExtractor::default())))
                    }
                    TableColumns => (true, Some(Box::new(InfoSchemaColumnsExtractor::new()))),
                    TableTables => (true, Some(Box::new(InfoSchemaTablesExtractor::new()))),
                    TablePartitions => (true, Some(Box::new(InfoSchemaPartitionsExtractor::new()))),
                    TableStatistics => (true, Some(Box::new(InfoSchemaStatisticsExtractor::new()))),
                    TableSchemata => (true, Some(Box::new(InfoSchemaSchemataExtractor::new()))),
                    TableReferConst => (true, Some(Box::new(InfoSchemaReferConstExtractor::new()))),
                    TableTiDBIndexes => (true, Some(Box::new(InfoSchemaIndexesExtractor::new()))),
                    TableKeyColumn => (
                        true,
                        Some(Box::new(InfoSchemaKeyColumnUsageExtractor::new())),
                    ),
                    TableViews => (true, Some(Box::new(InfoSchemaViewsExtractor::new()))),
                    TableDDLJobs => (true, Some(Box::new(InfoSchemaDDLExtractor::new()))),
                    TableSequences => (true, Some(Box::new(InfoSchemaSequenceExtractor::new()))),
                    TableConstraints => (
                        true,
                        Some(Box::new(InfoSchemaTableConstraintsExtractor::new())),
                    ),
                    TableCheckConstraints => (
                        true,
                        Some(Box::new(InfoSchemaCheckConstraintsExtractor::new())),
                    ),
                    TableTiDBCheckConstraints => (
                        true,
                        Some(Box::new(InfoSchemaTiDBCheckConstraintsExtractor::new())),
                    ),
                    TableTiFlashTables | TableTiFlashSegments | TableTiFlashIndexes => {
                        (true, Some(Box::new(TiFlashSystemTableExtractor::default())))
                    }
                    TableClusterConfig
                    | TableClusterLoad
                    | TableClusterHardware
                    | TableClusterSystemInfo => {
                        (true, Some(Box::new(ClusterTableExtractor::default())))
                    }
                    TableClusterLog => (true, Some(Box::new(ClusterLogTableExtractor::default()))),
                    TableTiKVRegionStatus => {
                        (true, Some(Box::new(TiKVRegionStatusExtractor::default())))
                    }
                    TableTiDBHotRegionsHistory => (
                        true,
                        Some(Box::new(HotRegionsHistoryTableExtractor::default())),
                    ),
                    TableTiKVRegionPeers => {
                        (true, Some(Box::new(TikvRegionPeersExtractor::default())))
                    }
                    TableStorageStats => {
                        (true, Some(Box::new(TableStorageStatsExtractor::default())))
                    }
                    TableSlowQuery => (
                        true,
                        Some(Box::new(SlowQueryExtractor::with_explain_ctx(
                            ctx.vars.stmt_ctx().time_zone(),
                            ctx.vars.fields.slow_query_file.clone(),
                        ))),
                    ),
                    // Ported extractor-less INFORMATION_SCHEMA tables (`p.Extractor == nil` in Go
                    // `logical_plan_builder.go:5541-5602`, D12.13 SM1–SM4 + RL1–RL2 + CSD1/CSD2a/CSD5/CSD6).
                    TableEngines
                    | TableCharacterSets
                    | TableCollations
                    | TableCollationCharacterSetApplicability
                    | TableProfiling
                    | TableVariablesInfo
                    | TableKeywords
                    | TablePlacementPolicies
                    | TableUserPrivileges
                    | TableSchemaPrivileges
                    | TableTablePrivileges
                    | TableColumnPrivileges
                    | TableUserAttributes
                    | TableProcesslist
                    | TableMemoryUsage
                    | TableMemoryUsageOpsHistory
                    | TableClientErrorsSummaryGlobal
                    | TableClientErrorsSummaryByUser
                    | TableClientErrorsSummaryByHost
                    | TableStatementsSummaryEvicted
                    | TableTiDBTrx
                    | TableTrxSummary
                    | TableDeadlocks
                    | TableDataLockWaits
                    | TableRunawayWatches
                    | TableMetricTables
                    | TableTiDBServersInfo
                    | TableTiKVStoreStatus
                    | TableTiDBHotRegions
                    | TableClusterInfo
                    | TableAnalyzeStatus
                    | TableAttributes
                    | TableResourceGroups
                    | TableSessionVar
                    | TableTiDBIndexUsage => (true, None),
                    name if is_empty_information_schema_table(name) => (true, None),
                    _ => (false, None),
                }
            } else if db_name.l == tidb_infoschema::metadef::PerformanceSchemaName.l {
                (true, None)
            } else {
                (false, None)
            };
        if !allow_mem_table {
            // glue: blocked-by:D10.11 (memory tables other than statements summary + core 8 IS + SM1 tables: buildMemTable)
            return Err(blocked("D10.11", "a memory table (buildMemTable)"));
        }

        // We can use the `TableInfo.Columns` directly because the memory table has
        // a stable schema and there is no online DDL on the memory table.
        let table_columns: Vec<Arc<ColumnInfo>> = table_info
            .columns
            .iter()
            .flatten()
            .map(Arc::clone)
            .collect();
        let mut schema = new_schema(Vec::with_capacity(table_columns.len()));
        let mut names: NameSlice = NameSlice::with_capacity(table_columns.len());
        let mut handle_cols: Option<HandleCols> = None;
        for col in &table_columns {
            names.push(Arc::new(FieldName {
                db_name: db_name.clone(),
                tbl_name: table_info.name.clone(),
                col_name: col.name.clone(),
                orig_tbl_name: table_info.name.clone(),
                orig_col_name: col.name.clone(),
                ..FieldName::default()
            }));
            // NOTE: Rewrite the expression if memory table supports generated columns in the future
            let new_col = Arc::new(Column {
                unique_id: ctx.vars.alloc_plan_column_id(),
                id: col.id,
                ret_type: Arc::new(col.field_type.clone()),
                ..Column::default()
            });
            if table_info.pk_is_handle && tidb_base::mysql::has_pri_key_flag(col.get_flag()) {
                handle_cols = Some(crate::util::handle_cols::new_int_handle_cols(Arc::clone(
                    &new_col,
                )));
            }
            schema.append([new_col]);
        }

        if let Some(handle_cols) = handle_cols {
            let mut handle_map = HashMap::new();
            handle_map.insert(table_info.id, vec![handle_cols]);
            self.handle_helper.push_map(Some(handle_map));
        } else {
            self.handle_helper.push_map(None);
        }

        // NOTE: Add a `LogicalUnionScan` if we support update memory table in the future
        let mut p = crate::logicalop::LogicalMemTable::init(
            ctx,
            self.get_select_offset(),
            db_name.clone(),
            Arc::clone(&table_info),
            table_columns,
        );
        p.sp.set_schema(Some(schema));
        p.sp.set_output_names(names);
        p.extractor = extractor_opt;
        p.query_time_range = query_time_range;
        Ok(ctx.arena.alloc(Box::new(p)))
    }

    /// Parses the `TIME_RANGE(from, to)` optimizer hint for summary/inspection memory tables
    /// (Go `PlanBuilder.timeRangeForSummaryTable`, `pkg/planner/core/logical_plan_builder.go:5459-5490`).
    // glue: Go PlanBuilder.timeRangeForSummaryTable (D10.11 HOLD; used by D12.15 P3/P4/P5)
    pub(crate) fn time_range_for_summary_table(
        &self,
        ctx: &mut PlanCtx<'_>,
    ) -> crate::util::misc::QueryTimeRange {
        use tidb_base::gostd::time as gotime;

        const DEFAULT_SUMMARY_DURATION: gotime::Duration = 30 * gotime::MINUTE;
        let hints = self.table_hints();
        if hints
            .is_none_or(|h| h.time_range_hint.from.is_empty() && h.time_range_hint.to.is_empty())
        {
            let to = gotime::now();
            let from = to.add(-DEFAULT_SUMMARY_DURATION);
            return crate::util::misc::QueryTimeRange { from, to };
        }
        let tr = &hints.expect("checked above").time_range_hint;
        let local = gotime::local();
        let parse = |s: &str| -> (gotime::Time, bool) {
            match crate::util::misc::parse_metric_time_in_location(s, &local) {
                Ok(t) => (t, true),
                Err(err) => {
                    ctx.vars.stmt_ctx().append_warning(err);
                    (gotime::Time::default(), false)
                }
            }
        };
        let (mut from, from_valid) = parse(&tr.from);
        let (mut to, to_valid) = parse(&tr.to);
        match (from_valid, to_valid) {
            (false, false) => {
                to = gotime::now();
                from = to.add(-DEFAULT_SUMMARY_DURATION);
            }
            (true, false) => {
                to = from.add(DEFAULT_SUMMARY_DURATION);
            }
            (false, true) => {
                from = to.add(-DEFAULT_SUMMARY_DURATION);
            }
            (true, true) => {}
        }
        crate::util::misc::QueryTimeRange { from, to }
    }

    // go: PlanBuilder.buildTableDual L1
    pub fn build_table_dual(&mut self, ctx: &mut PlanCtx<'_>) -> PlanId {
        self.handle_helper.push_map(None);
        let mut dual = LogicalTableDual::init(ctx, self.get_select_offset());
        dual.row_count = 1;
        ctx.arena.alloc(Box::new(dual))
    }

    /// buildDataSource: the data source of a table (D09.1 spec §4). Views expand via
    /// [`Self::build_data_source_from_view`]. Boundary stubs (spec §5): CTE names (D09.5),
    /// memory tables (D10.11), partitioned tables (D09.12), virtual generated columns (part 2),
    /// table samples (D02.2) and the union scan of a table the transaction wrote, of a local
    /// temporary table or of a cached table (`LogicalUnionScan`, D06.4 part 2). The statement's tables
    /// are read through the InfoSchema lookup ([`PlanBuilder::is`]).
    // go: PlanBuilder.buildDataSource L2 (CTEs, memory tables, partitions, virtual generated columns, samples and union scans are boundary stubs)
    pub fn build_data_source(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        tn: &'ast ast::TableName,
        as_name: &'ast ast::CIStr,
    ) -> Result<PlanId, Error> {
        self.opt_flag |= FlagPredicateSimplification;
        let mut db_name = ci(&tn.schema);

        if db_name.l.is_empty() {
            // Try CTE.
            if let Some(p) = self.try_build_cte(ctx, tn, as_name)? {
                return Ok(p);
            }
            db_name = CIStr::new(&ctx.vars.current_db);
        }

        // is := b.is
        // Note: when `!self.building_view_stack.is_empty()`, Go detaches local temporary tables
        // (`temptable.DetachLocalTemporaryTableInfoSchema(is)`, logical_plan_builder.go:5088-5093).
        // Local temporary tables are not yet ported in tidb-rs (D06.4 part 2); wire
        // detachment here when they land.
        let Some(is) = self.is.clone() else {
            // PlanBuilder.Init always gets the statement's InfoSchema in Go: an internal
            // error (D05.4 stale read spec §1.3).
            return Err(ErrInternal.gen_with_stack("the plan builder has no InfoSchema", vec![]));
        };

        let tbl = is.0.table_by_name(&db_name, &ci(&tn.name))?;

        let table_info = try_lock_mdl_and_update_schema_if_necessary(
            ctx.vars,
            &db_name,
            tbl,
            &*is.0,
            self.domain_is
                .as_ref()
                .map(|d| &*d.0)
                .or(ctx.domain_info_schema.as_deref()),
            ctx.domain_accessor.as_deref(),
        )?;

        // b.isCreateView && tableInfo.TempTableType == model.TempTableLocal: CREATE VIEW (D09.15).

        // tbl.Type().IsVirtualTable(): virtual memory tables go to buildMemTable, while
        // ClusterTable tables (`CLUSTER_*` AllTiDB tables and `TIFLASH_REPLICA`) fall through
        // into DataSource with `StoreType = kv.TiDB` (Go `logical_plan_builder.go:5109`).
        let is_cluster_table =
            tidb_infoschema::cluster::is_cluster_table_by_name(&db_name.o, &table_info.name.o);
        if is_mem_db(&db_name.l) && !is_cluster_table {
            if tn.table_sample.is_some() {
                return Err(
                    tidb_expression::errors::ErrInvalidTableSample.gen_with_stack_by_args(
                        tidb_base::go_args!["Unsupported TABLESAMPLE in virtual tables"],
                    ),
                );
            }
            return self.build_mem_table(ctx, db_name, table_info);
        }

        let tbl_name = if as_name.l().is_empty() {
            ci(&tn.name)
        } else {
            ci(as_name)
        };

        let mut full_tbl_opt: Option<tidb_infoschema::table::TableRef> = None;
        if table_info.get_partition_info().is_some() {
            self.has_partitioned_table = true;
            // Go `logical_plan_builder.go:5121-5175`: dynamic partition pruning check,
            // global stats check, and explicit `PARTITION (...)` validation.
            if !ctx.vars.is_dynamic_partition_prune_enabled()
                || !ctx.vars.stmt_ctx().use_dynamic_partition_prune()
            {
                self.opt_flag |= crate::core::rule::logical_rules::FlagPartitionProcessor;
            } else {
                let is_dynamic_enabled = ctx.vars.is_dynamic_partition_prune_enabled();
                let global_stats_ready = ctx
                    .stats_handle
                    .as_deref()
                    .map(|h| {
                        h.get_physical_table_stats(table_info.id, &table_info)
                            .is_analyzed()
                    })
                    .unwrap_or(false);
                let skip_missing_partition = ctx.vars.skip_missing_partition_stats;
                let allow_dynamic_without_stats = crate::util::fixcontrol::get_bool_with_default(
                    &ctx.vars.state.optimizer_fix_control,
                    crate::util::fixcontrol::Fix44262,
                    skip_missing_partition,
                );
                let use_partition_processor =
                    !is_dynamic_enabled || (!global_stats_ready && !allow_dynamic_without_stats);
                if use_partition_processor {
                    self.opt_flag |= crate::core::rule::logical_rules::FlagPartitionProcessor;
                    ctx.vars.stmt_ctx_mut().use_dynamic_prune_mode = false;
                    if is_dynamic_enabled {
                        ctx.vars
                            .stmt_ctx()
                            .append_warning(tidb_base::Error::plain(format!(
                                "disable dynamic pruning due to {} has no global stats",
                                table_info.name.o
                            )));
                    }
                }
            }
            let tbl_ref = match self.is {
                Some(ref is) => is.0.full_table_by_name(&db_name, &table_info.name)?,
                None => None,
            }
            .or_else(|| tidb_infoschema::table::mock_table_from_meta(Arc::clone(&table_info)));
            if !tn.partition_names.is_empty() {
                let mut pids = HashSet::with_capacity(tn.partition_names.len());
                for name in &tn.partition_names {
                    let pid = tidb_infoschema::tables::partition::find_partition_by_name(
                        &table_info,
                        &name.l(),
                    )?;
                    pids.insert(pid);
                }
                if let Some(t) = tbl_ref {
                    full_tbl_opt = Some(
                        tidb_infoschema::tables::partition::new_partition_table_with_given_sets(
                            t, pids,
                        ),
                    );
                }
            } else {
                full_tbl_opt = tbl_ref;
            }
            if let Some(pt) = &full_tbl_opt {
                self.partitioned_table.0.push(Arc::clone(pt));
            }
        } else if !tn.partition_names.is_empty() {
            return Err(ErrPartitionClauseOnNonpartitioned.clone());
        }

        let mut possible_paths = get_possible_access_paths(
            ctx.vars,
            self.table_hints().map(Arc::as_ref),
            &tn.index_hints,
            &table_info,
            &db_name,
            &tbl_name,
            self.is_for_update_read,
            self.opt_flag & crate::core::rule::logical_rules::FlagPartitionProcessor > 0,
            ctx.domain_accessor.as_deref(),
        )?;

        if table_info.is_view() {
            if tn.table_sample.is_some() {
                return Err(tidb_expression::errors::ErrInvalidTableSample
                    .gen_with_stack_by_args(go_args!["Unsupported TABLESAMPLE in views"]));
            }
            // Get the hints belonging to the current view.
            let mut current_qb_name_map4_view: HashMap<String, Vec<crate::hint::HintTable>> =
                HashMap::new();
            let mut current_view_hints: HashMap<String, Vec<ast::TableOptimizerHint>> =
                HashMap::new();
            if let Some(hp) = self.hint_processor.clone()
                && let Some(view_tables) = &hp.view_qb_name_to_table
            {
                let view_select_offset = self.get_select_offset();
                for (qb_name, view_qb_name_hint_table) in view_tables {
                    if view_qb_name_hint_table.is_empty() {
                        continue;
                    }
                    let view_hint_select_offset = if view_qb_name_hint_table[0].qb_name.l.is_empty()
                    {
                        // If we do not explicitly set the qbName, set the empty qb name to @sel_1.
                        1
                    } else {
                        hp.get_hint_offset(&view_qb_name_hint_table[0].qb_name, view_select_offset)
                    };
                    // Check whether the current view can match the view name in the hint.
                    if view_qb_name_hint_table[0].table_name.l == tbl_name.l
                        && view_hint_select_offset == view_select_offset
                    {
                        current_qb_name_map4_view
                            .insert(qb_name.clone(), view_qb_name_hint_table[1..].to_vec());
                        if let Some(hints) = hp
                            .view_qb_name_to_hints
                            .as_ref()
                            .and_then(|m| m.get(qb_name))
                        {
                            current_view_hints.insert(qb_name.clone(), hints.clone());
                        }
                        hp.mark_view_qb_name_used(qb_name, self.hint_state.as_mut());
                    }
                }
            }
            return self.build_data_source_from_view(
                ctx,
                db_name,
                table_info,
                current_qb_name_map4_view,
                current_view_hints,
            );
        }

        // Single-point table-read SELECT privilege registration (R29, specs/D04.1-privilege/spec.md
        // §5.2 items 1–2): registered unconditionally for base tables and sequences (before
        // sequence -> TableDual conversion and before any expression rewrite / pruning).
        // Future D10.11 (buildMemTable) and D09.12 (partitioned tables) branches must reuse this.
        self.append_table_select_visit_info(&db_name.l, &table_info.name.l);

        if table_info.is_sequence() {
            if tn.table_sample.is_some() {
                return Err(tidb_expression::errors::ErrInvalidTableSample
                    .gen_with_stack_by_args(go_args!["Unsupported TABLESAMPLE in sequences"]));
            }
            // When the source is a Sequence, we convert it to a TableDual, as what most databases do.
            return Ok(self.build_table_dual(ctx));
        }

        // remain tikv access path to generate point get acceess path if existed
        // see detail in issue: https://github.com/pingcap/tidb/issues/39543
        if !(self.is_for_update_read && ctx.vars.state.txn_ctx.is_explicit) {
            // Skip storage engine check for CreateView (capFlag: CREATE VIEW only).
            possible_paths =
                filter_path_by_isolation_read(ctx.vars, possible_paths, &tbl_name, &db_name)?;
        }

        // Try to substitute generate column only if there is an index on generate column.
        let tbl_cols = table_info.cols();
        for index in table_info.indices.iter().flatten() {
            if index.state != StatePublic {
                continue;
            }
            for index_col in index.columns.iter().flatten() {
                let col_info =
                    tbl_cols[index_col.offset as usize].expect("Go reads a nil *table.Column");
                if col_info.is_generated() && !col_info.generated_stored {
                    self.opt_flag |= FlagGcSubstitute;
                    break;
                }
            }
        }

        // b.inUpdateStmt / b.inDeleteStmt: the write path (D09.15); tbl.Cols().
        let columns: Vec<&Arc<ColumnInfo>> = table_info
            .columns
            .iter()
            .flatten()
            .filter(|c| c.state == StatePublic)
            .collect();
        // extract the IndexMergeHint
        let mut index_merge_hints: Vec<HintedIndex> = Vec::new();
        if let Some(hints) = self.table_hints() {
            for hint in &hints.index_merge_hint_list {
                if hint.matches(&db_name, &tbl_name) {
                    hint.matched.set(true);
                    let mut invalid_idx_names: Vec<String> = Vec::new();
                    if let Some(ih) = hint.index_hint.as_deref() {
                        for idx_name in &ih.index_names {
                            let idx_name_l = idx_name.l();
                            let mut has_idx_name = false;
                            for path in &possible_paths {
                                if path.is_table_path() {
                                    if idx_name_l == "primary" {
                                        has_idx_name = true;
                                        break;
                                    }
                                    continue;
                                }
                                if path
                                    .index
                                    .as_deref()
                                    .is_some_and(|idx| idx_name_l == idx.name.l)
                                {
                                    has_idx_name = true;
                                    break;
                                }
                            }
                            if !has_idx_name {
                                invalid_idx_names.push(idx_name.o.clone());
                            }
                        }
                    }
                    if invalid_idx_names.is_empty() {
                        index_merge_hints.push(hint.clone());
                    } else {
                        let err_msg = format!(
                            "use_index_merge({}) is inapplicable, check whether the indexes ({}) exist, or the indexes are conflicted with use_index/ignore_index/force_index hints.",
                            hint.index_string(),
                            invalid_idx_names.join(", "),
                        );
                        ctx.vars.stmt_ctx().set_hint_warning(&err_msg);
                    }
                }
            }
        }
        let all_paths: Vec<_> = possible_paths.clone();
        let ds_index_hints = self
            .table_hints()
            .map(|h| h.index_hint_list.clone())
            .unwrap_or_default();

        let all_table_cols = table_info
            .columns
            .as_deref()
            .is_some_and(|tc| tc.len() == columns.len());
        let initial_cols = if all_table_cols {
            tidb_model::ColInfos::from_table(Arc::clone(&table_info))
        } else {
            tidb_model::ColInfos::from(columns.iter().map(|c| Arc::clone(c)).collect::<Vec<_>>())
        };
        let mut ds = DataSource::init(
            ctx,
            Arc::clone(&table_info),
            db_name.clone(),
            initial_cols,
            new_schema(Vec::new()),
            self.get_select_offset(),
        );
        ds.table = full_tbl_opt;
        ds.is_cluster_table = is_cluster_table;
        ds.table_as_name = Some(ci(as_name));
        ds.index_hints = ds_index_hints;
        ds.index_merge_hints = index_merge_hints;
        ds.possible_access_paths = possible_paths;
        ds.all_possible_access_paths = all_paths;
        ds.partition_names = tn.partition_names.iter().map(ci).collect();
        ds.is_for_update_read = self.is_for_update_read;
        let mut handle_cols: Option<HandleCols> = None;
        let mut schema = new_schema(Vec::with_capacity(columns.len()));
        let mut names: NameSlice = NameSlice::with_capacity(columns.len());
        let mut tbl_cols_vec: Vec<Arc<Column>> = Vec::with_capacity(columns.len() + 1);
        ds.tbl_cols_by_id.reserve(columns.len() + 1);
        for (i, col) in columns.iter().enumerate() {
            names.push(Arc::new(FieldName {
                db_name: db_name.clone(),
                tbl_name: table_info.name.clone(),
                col_name: col.name.clone(),
                orig_tbl_name: table_info.name.clone(),
                orig_col_name: col.name.clone(),
                // For update statement and delete statement, internal version should see the special middle state column, while user doesn't.
                not_explicit_usable: col.state != StatePublic,
                ..FieldName::default()
            }));
            let mut new_col = Column::with_ret_type(Arc::new(col.field_type.clone()));
            new_col.unique_id = ctx.vars.alloc_plan_column_id();
            new_col.id = col.id;
            new_col.orig_name = names[i].string();
            new_col.is_hidden = col.hidden;
            let new_col = Arc::new(new_col);
            // col.IsPKHandleColumn(tableInfo)
            if table_info.pk_is_handle && has_pri_key_flag(col.field_type.get_flag()) {
                handle_cols = Some(new_int_handle_cols(Arc::clone(&new_col)));
            }
            schema.append([Arc::clone(&new_col)]);
            ds.tbl_cols_by_id.insert(new_col.id, Arc::clone(&new_col));
            tbl_cols_vec.push(new_col);
        }
        ds.tbl_cols = tidb_types::CowVec::from(tbl_cols_vec);
        // We append an extra handle column to the schema when the handle
        // column is not the primary key of "ds".
        if handle_cols.is_none() {
            if table_info.is_common_handle {
                let primary_idx =
                    find_primary_index(&table_info).expect("a clustered table has a primary index");
                handle_cols = Some(HandleCols::Common(new_common_handle_cols(
                    Arc::clone(&table_info),
                    Arc::clone(primary_idx),
                    &ds.tbl_cols,
                )));
            } else {
                let extra_col = Arc::new(ds.new_extra_handle_schema_col(ctx));
                // R32 (D5 option A): track physical table by unique_id so privilege collection
                // enforces full-table SELECT on `_tidb_rowid` while keeping `orig_tbl_name == ""`
                // on the wire (matching Go MySQL column metadata).
                self.rowid_orig_tbl
                    .insert(extra_col.unique_id, table_info.name.l.clone());
                handle_cols = Some(new_int_handle_cols(Arc::clone(&extra_col)));
                ds.columns.push(Arc::new(new_extra_handle_col_info()));
                schema.append([Arc::clone(&extra_col)]);
                names.push(Arc::new(FieldName {
                    db_name: db_name.clone(),
                    tbl_name: table_info.name.clone(),
                    col_name: ExtraHandleName.clone(),
                    orig_col_name: ExtraHandleName.clone(),
                    ..FieldName::default()
                }));
                ds.append_table_col(extra_col);
            }
        }
        let handle_cols = handle_cols.expect("set above");
        ds.handle_cols = Some(handle_cols.clone());
        ds.un_mutable_handle_cols = Some(handle_cols.clone());
        let mut handle_map: HashMap<i64, Vec<HandleCols>> = HashMap::new();
        handle_map.insert(table_info.id, vec![handle_cols]);
        self.handle_helper.push_map(Some(handle_map));
        // NewTableSampleInfo clones the schema set here (computed first: the schema moves).
        let sample_info = crate::util::tablesampler::new_table_sample_info(
            tn.table_sample.as_deref(),
            &schema,
            &self.partitioned_table,
        );
        ds.sp.set_schema(Some(schema));
        ds.sp.set_output_names(names);
        // setPreferredStoreType will mark user preferred path, which should be shared by all ds alternative. Here
        // we only mark it for the AllPossibleAccessPaths(since the element inside is shared by PossibleAccessPaths),
        // and the following ds alternative will clone/inherit this mark from DS copying.
        set_preferred_store_type(&mut ds, ctx, self.table_hints().map(Arc::as_ref));
        ds.sample_info = sample_info;
        self.is_sampling = ds.sample_info.is_some();

        let origin_col_priv = self.check_col_priv;
        for (i, col) in columns.iter().enumerate() {
            if col.is_generated() && !col.generated_stored {
                let gen_ast = tidb_infoschema::util::generatedexpr::parse_expression(
                    &col.generated_expr_string,
                )?;
                let gen_ast = tidb_infoschema::util::generatedexpr::simple_resolve_name(
                    gen_ast,
                    &table_info,
                )?;
                let origin_val = self.allow_build_cast_array;
                self.allow_build_cast_array = true;
                let rp = crate::core::expression_rewriter::RewritePlan {
                    id: None,
                    arena: None,
                    schema: ds.sp.schema_opt().expect("ds schema set above"),
                    names: ds.sp.output_names_opt().expect("ds names set above"),
                };
                let expr_res =
                    self.rewrite(&*ctx.expr_ctx, Some(ctx.vars), &gen_ast, rp, None, true);
                self.allow_build_cast_array = origin_val;
                let expr = expr_res?.expect("generated column expression must rewrite to Expr");
                let mut updated =
                    (*ds.sp.schema_opt().expect("ds schema set above").columns[i]).clone();
                updated.virtual_expr = Some(expr);
                let updated = Arc::new(updated);
                ds.sp.schema_cell_mut().columns[i] = Arc::clone(&updated);
                ds.tbl_cols[i] = Arc::clone(&updated);
                ds.tbl_cols_by_id.insert(updated.id, updated);
            }
        }
        self.check_col_priv = origin_col_priv;

        // Init CommonHandleCols and CommonHandleLens for data source.
        if table_info.is_common_handle {
            let primary_idx =
                find_primary_index(&table_info).expect("a clustered table has a primary index");
            let schema_cols = &ds.sp.schema_opt().expect("ds schema set above").columns;
            let (cols, lens) = index_info2_full_cols(&ds.columns, schema_cols, primary_idx);
            if cols.iter().any(Option::is_none) {
                // Go keeps the nil entry that `indexInfo2ColsImpl` (pkg/planner/util/column.go)
                // puts for a primary key column missing from the public columns. In Go v8.5.8 no
                // DDL leaves a column of a clustered primary key in a non-public state:
                // `onModifyColumn` cancels a reorg of a primary key column
                // (pkg/ddl/modify_column.go:345-347, also checkModifyTypes at 1966-1968) and
                // `isColumnCanDropWithIndex` rejects dropping it (pkg/ddl/column.go:1186-1196).
                // A SELECT cannot reach this: an internal invariant error (D09.1 spec section 7).
                return Err(ErrInternal.gen_with_stack(
                    "a column of the clustered primary key is not public",
                    vec![],
                ));
            }
            ds.common_handle_cols = cols.into_iter().flatten().collect();
            ds.common_handle_lens = lens;
        }
        // Init FullIdxCols, FullIdxColLens for accessPaths.
        let mut contain_expr_prefix_uk = false;
        let schema_cols = &ds.sp.schema_opt().expect("ds schema set above").columns;
        for path in ds.all_possible_access_paths.iter_mut() {
            if !path.is_int_handle_path {
                let index = Arc::clone(path.index.as_ref().expect("an index path"));
                (path.full_idx_cols, path.full_idx_col_lens) =
                    index_info2_full_cols(&ds.columns, schema_cols, &index);

                // check whether the path's index has a tidb_shard() prefix and the index column count
                // more than 1. e.g. index(tidb_shard(a), a)
                // set UkShardIndexPath only for unique secondary index
                if !path.is_common_handle_path {
                    // tidb_shard expression must be first column of index
                    if let Some(Some(col)) = path.full_idx_cols.first()
                        && gc_column_expr_is_tidb_shard(col.virtual_expr.as_deref())
                        && index.columns.iter().flatten().count() > 1
                        && index.unique
                    {
                        path.is_uk_shard_index_path = true;
                        contain_expr_prefix_uk = true;
                    }
                }
            }
        }
        if contain_expr_prefix_uk {
            ds.contain_expr_prefix_uk = true;
        }
        // Go shares each *AccessPath between AllPossibleAccessPaths and PossibleAccessPaths
        // (they are copies of the same slice), so the writes above are seen through both.
        ds.possible_access_paths = ds.all_possible_access_paths.clone();

        let dirty = table_has_dirty_content(ctx, &table_info)?;
        let handle_cols = ds.handle_cols.clone();
        let ds_id = ctx.arena.alloc(Box::new(ds));
        if table_info.temp_table_type == TempTableLocal {
            return Err(blocked("X", "UnionScan for local temporary table"));
        }
        if dirty || table_info.table_cache_status_type == TableCacheStatusEnable {
            let mut us = crate::logicalop::LogicalUnionScan::init(
                ctx,
                self.get_select_offset(),
                handle_cols,
            );
            us.base.set_children(vec![ds_id]);
            return Ok(ctx.arena.alloc(Box::new(us)));
        }

        // Adding ExtraPhysTblIDCol for SelectLock (SELECT FOR UPDATE) is done when building SelectLock

        Ok(ds_id)
    }

    /// buildApplyWithJoinType builds apply plan with outerPlan and innerPlan, which apply join with
    /// particular join type for every row from outerPlan and the whole innerPlan.
    // go: PlanBuilder.buildApplyWithJoinType L1 [M-PLAN, M-CTX]
    pub fn build_apply_with_join_type(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        outer_plan: PlanId,
        inner_plan: PlanId,
        tp: JoinType,
        mark_no_decorrelate: bool,
    ) -> PlanId {
        self.opt_flag |=
            FlagPredicatePushDown | FlagBuildKeyInfo | FlagDecorrelate | FlagConstantPropagation;
        let mut ap = LogicalApply::init(ctx, self.get_select_offset());
        ap.join.join_type = tp;
        ap.no_decorrelate = mark_no_decorrelate;
        ap.set_children(vec![outer_plan, inner_plan]);

        let outer_schema = schema_of(&ctx.arena, outer_plan);
        let inner_schema = schema_of(&ctx.arena, inner_plan);
        let outer_len = outer_schema.len();
        let inner_len = inner_schema.len();
        let mut output_names: NameSlice = NameSlice::with_capacity(outer_len + inner_len);
        output_names.extend_from_slice(names_of(&ctx.arena, outer_plan));
        output_names.resize_with(outer_len + inner_len, || EmptyName.clone());
        let mut ap_schema =
            merge_schema(Some(outer_schema), Some(inner_schema)).expect("both schemas are set");
        set_is_in_apply_for_cte(&ctx.arena, inner_plan, &ap_schema);
        // Note that, tp can only be LeftOuterJoin or InnerJoin, so we don't consider other outer joins.
        if tp == JoinType::LeftOuterJoin {
            self.opt_flag |= FlagEliminateOuterJoin;
            let len = ap_schema.len();
            reset_not_null_flag(&mut ap_schema, outer_len, len);
        }
        ap.join.sp.set_output_names(output_names);
        ap.join.sp.set_schema(Some(ap_schema));
        ap.join
            .set_preferred_join_type_and_order(ctx, self.table_hints());
        ctx.arena.alloc(Box::new(ap))
    }

    /// buildSemiApply builds apply plan with outerPlan and innerPlan, which apply semi-join for
    /// every row from outerPlan and the whole innerPlan.
    // go: PlanBuilder.buildSemiApply L1 [M-PLAN, M-CTX]
    #[allow(clippy::too_many_arguments)]
    pub fn build_semi_apply(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        outer_plan: PlanId,
        inner_plan: PlanId,
        condition: Vec<ExprRef>,
        as_scalar: bool,
        not: bool,
        consider_rewrite: bool,
        mark_no_decorrelate: bool,
    ) -> Result<PlanId, Error> {
        self.opt_flag |= FlagPredicatePushDown | FlagBuildKeyInfo | FlagDecorrelate;
        let join = self.build_semi_join(
            ctx,
            outer_plan,
            inner_plan,
            condition,
            as_scalar,
            not,
            consider_rewrite,
        )?;
        let join_schema = join.schema(&ctx.arena).clone_schema();
        set_is_in_apply_for_cte(&ctx.arena, inner_plan, &join_schema);
        let ap = LogicalApply::from_join(join, mark_no_decorrelate);
        Ok(ctx.arena.alloc(Box::new(ap)))
    }

    /// buildMaxOneRow wraps `p` in a `LogicalMaxOneRow` sharing `p`'s query block offset.
    // go: PlanBuilder.buildMaxOneRow L1 [M-PLAN, M-CTX]
    pub fn build_max_one_row(&self, ctx: &mut PlanCtx<'_>, p: PlanId) -> PlanId {
        // The query block of the MaxOneRow operator should be the same as that of its child.
        let offset = ctx.arena.get(p).query_block_offset();
        let mut max_one_row = LogicalMaxOneRow::init(ctx, offset);
        max_one_row.set_children(vec![p]);
        ctx.arena.alloc(Box::new(max_one_row))
    }

    // go: PlanBuilder.tryToBuildSequence L2 (MPP LogicalSequence is blocked-by:DEF.MPP)
    fn try_to_build_sequence(
        &self,
        ctx: &PlanCtx<'_>,
        current_layer_ctes: Option<std::ops::Range<usize>>,
        p: PlanId,
    ) -> Result<PlanId, Error> {
        if !ctx.vars.enable_mpp_shared_cte_execution {
            return Ok(p);
        }
        let Some(range) = current_layer_ctes else {
            return Ok(p);
        };
        for cte in self.outer_ctes[range].iter().rev() {
            if !cte.non_recursive || cte.is_inline || cte.cte_class.is_none() {
                continue;
            }
            // glue: blocked-by:DEF.MPP (LogicalSequence for tidb_opt_enable_mpp_shared_cte_execution)
            return Err(blocked(
                "DEF.MPP",
                "MPP shared CTE execution (LogicalSequence)",
            ));
        }
        Ok(p)
    }

    /// `buildWith` builds the CTEs of a `WITH` clause and returns their index range in `outer_ctes`.
    // go: PlanBuilder.buildWith L1
    pub fn build_with(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        w: &'ast ast::WithClause,
    ) -> Result<std::ops::Range<usize>, Error> {
        // Check CTE name must be unique.
        self.name_map_cte.clear();
        for cte in &w.ctes {
            let name_l = cte.name.l();
            if !self.name_map_cte.insert(name_l) {
                return Err((*ErrNonUniqTable).clone());
            }
        }
        let start = self.outer_ctes.len();
        for cte in &w.ctes {
            let consumer_count = self
                .resolve_ctx
                .as_ref()
                .map(|rc| rc.lock().cte_consumer_count(cte))
                .unwrap_or(0);
            let storage_id = self.alloc_id_for_cte_storage;
            self.alloc_id_for_cte_storage += 1;
            self.outer_ctes.push(CteInfo {
                def: cte,
                non_recursive: !w.is_recursive,
                use_recursive: false,
                is_building: true,
                is_distinct: false,
                seed_lp: None,
                recur_lp: None,
                storage_id,
                opt_flag: 0,
                enter_subquery: false,
                recursive_ref: false,
                limit_lp: None,
                seed_stat: Arc::new(parking_lot::Mutex::new(None)),
                cte_class: None,
                is_inline: false,
                force_inline_by_hint_or_var: ctx.vars.enable_force_inline_cte(),
                contain_recursive_forbidden_operator: false,
                consumer_count,
            });
            let save_flag = self.opt_flag;
            // Init the flag to FlagPruneColumns, otherwise it's missing.
            self.opt_flag = FlagPruneColumns;
            let build_res = self.build_cte(ctx, cte, w.is_recursive);
            let cte_opt_flag = self.opt_flag;
            self.opt_flag = save_flag;
            build_res?;
            if let Some(cur) = self.outer_ctes.last_mut() {
                cur.opt_flag = cte_opt_flag;
                cur.is_building = false;
            }
            // buildCte() pushes one entry into handleHelper; pop it so buildWith() does not
            // modify the handleColHelper stack.
            self.handle_helper.pop_map();
        }
        Ok(start..self.outer_ctes.len())
    }

    /// `buildCte` prepares for a CTE. Works together with `build_with`.
    /// It pushes one entry into `self.handle_helper`.
    // go: PlanBuilder.buildCte L1
    fn build_cte(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        cte: &'ast ast::CommonTableExpression,
        is_recursive: bool,
    ) -> Result<(), Error> {
        let save_building_cte = self.building_cte;
        self.building_cte = true;
        let res = (|| -> Result<(), Error> {
            let Expr::Subquery(sq) = &cte.query else {
                return Err(ErrInternal.gen_with_stack("CTE query is not a subquery", vec![]));
            };
            if is_recursive {
                // buildingRecursivePartForCTE acts like a stack for nested recursive CTEs.
                let save_check = self.building_recursive_part_for_cte;
                self.building_recursive_part_for_cte = false;
                let r = self.build_recursive_cte(ctx, &sq.query);
                self.building_recursive_part_for_cte = save_check;
                r
            } else {
                let p = self.build_result_set_node(ctx, ResultSetRef::Node(&sq.query), true)?;
                let p = self.adjust_cte_plan_output_name(ctx, p, cte)?;
                if let Some(c_info) = self.outer_ctes.last_mut() {
                    c_info.seed_lp = Some(p);
                }
                Ok(())
            }
        })();
        self.building_cte = save_building_cte;
        res
    }

    /// `buildRecursiveCTE` handles `WITH RECURSIVE xxx AS (...)`.
    /// It pushes one entry into `self.handle_helper`.
    // go: PlanBuilder.buildRecursiveCTE L1
    fn build_recursive_cte(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        cte: &'ast ast::ResultSetNode,
    ) -> Result<(), Error> {
        self.is_cte = true;
        let c_info_idx = self.outer_ctes.len() - 1;
        let cte_name_o = self.outer_ctes[c_info_idx].def.name.o.clone();
        match cte {
            ast::ResultSetNode::SetOpr(x) => {
                // 1. Handle the WITH clause if exists (without mutating borrowed AST).
                let saved_outer_ctes_len = self.outer_ctes.len();
                if let Some(w) = &x.with
                    && let Err(e) = self.build_with(ctx, w)
                {
                    self.outer_ctes.truncate(saved_outer_ctes_len);
                    return Err(e);
                }
                let res = self.build_recursive_cte_set_opr_body(ctx, x, c_info_idx, &cte_name_o);
                self.outer_ctes.truncate(saved_outer_ctes_len);
                res
            }
            other => {
                let p = match self.build_result_set_node(ctx, ResultSetRef::Node(other), true) {
                    Ok(p) => p,
                    Err(err) => {
                        if ErrCTERecursiveRequiresNonRecursiveFirst.equal(&err) {
                            return Err(ErrCTERecursiveRequiresUnion
                                .gen_with_stack_by_args(go_args![cte_name_o]));
                        }
                        return Err(err);
                    }
                };
                let cte_def = self.outer_ctes[c_info_idx].def;
                let p = self.adjust_cte_plan_output_name(ctx, p, cte_def)?;
                self.outer_ctes[c_info_idx].seed_lp = Some(p);
                Ok(())
            }
        }
    }

    // go-part: PlanBuilder.buildRecursiveCTE
    fn build_recursive_cte_set_opr_body(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        x: &'ast ast::SetOprStmt,
        c_info_idx: usize,
        cte_name_o: &str,
    ) -> Result<(), Error> {
        let mut recursive: Vec<PlanId> = Vec::new();
        let mut tmp_after_set_opts_for_recur: Vec<Option<ast::SetOprType>> = vec![None];
        let mut expect_seed = true;

        let mut i = 0;
        while i < x.select_list.selects.len() {
            let original_len = self.handle_helper.stack_tail;
            let (build_res, after_opr) = match &x.select_list.selects[i] {
                ast::SetOprNode::Select(y) => (self.build_select(ctx, y), y.after_set_operator),
                ast::SetOprNode::List(y) => (
                    self.build_set_opr_parts(
                        ctx,
                        y,
                        y.with.as_ref(),
                        y.order_by.as_deref(),
                        y.limit.as_deref(),
                    ),
                    y.after_set_operator,
                ),
                ast::SetOprNode::Unported(_) => {
                    (Err(Error::plain("internal: unported SetOprNode")), None)
                }
            };

            if build_res.is_ok() {
                self.handle_helper.pop_map();
            } else {
                // Restore handleHelper stack on expected error when first hitting recursive part.
                while self.handle_helper.stack_tail > original_len {
                    self.handle_helper.pop_map();
                }
            }

            if expect_seed {
                if self.outer_ctes[c_info_idx].use_recursive {
                    if i == 0 {
                        return Err(ErrCTERecursiveRequiresNonRecursiveFirst
                            .gen_with_stack_by_args(go_args![cte_name_o.to_owned()]));
                    }
                    if x.order_by.is_some() {
                        return Err(ErrNotSupportedYet.gen_with_stack_by_args(go_args![
                            "ORDER BY over UNION in recursive Common Table Expression"
                        ]));
                    }
                    if let Some(op) = after_opr {
                        if !matches!(op, ast::SetOprType::Union | ast::SetOprType::UnionAll) {
                            return Err(ErrNotSupportedYet.gen_with_stack_by_args(go_args![
                                format!(
                                    "{} between seed part and recursive part, hint: The operator between seed part and recursive part must bu UNION[DISTINCT] or UNION ALL",
                                    op.as_str()
                                )
                            ]));
                        }
                        self.outer_ctes[c_info_idx].is_distinct = op == ast::SetOprType::Union;
                    }
                    expect_seed = false;
                    self.outer_ctes[c_info_idx].use_recursive = false;

                    // Build seed part plan without outer LIMIT (LIMIT applies to whole CTE).
                    let p = self.build_set_opr_selects(
                        ctx,
                        &x.select_list.selects[..i],
                        x.order_by.as_deref(),
                        None,
                    )?;
                    self.handle_helper.pop_map();
                    let cte_def = self.outer_ctes[c_info_idx].def;
                    let p = self.adjust_cte_plan_output_name(ctx, p, cte_def)?;
                    self.outer_ctes[c_info_idx].seed_lp = Some(p);

                    // Rebuild the current branch as the first recursive term.
                    self.building_recursive_part_for_cte = true;
                    continue;
                }
                build_res?;
            } else {
                let p = build_res?;
                if let Some(op) = after_opr
                    && !matches!(op, ast::SetOprType::Union | ast::SetOprType::UnionAll)
                {
                    return Err(ErrNotSupportedYet.gen_with_stack_by_args(go_args![
                        format!(
                            "{} between recursive part's selects, hint: The operator between recursive part's selects must bu UNION[DISTINCT] or UNION ALL",
                            op.as_str()
                        )
                    ]));
                }
                if !self.outer_ctes[c_info_idx].use_recursive {
                    return Err(ErrCTERecursiveRequiresNonRecursiveFirst
                        .gen_with_stack_by_args(go_args![cte_name_o.to_owned()]));
                }
                self.outer_ctes[c_info_idx].use_recursive = false;
                recursive.push(p);
                tmp_after_set_opts_for_recur.push(after_opr);
            }
            i += 1;
        }

        if recursive.is_empty() {
            // Even if SQL specifies "WITH RECURSIVE", the CTE is non-recursive.
            let p = self.build_set_opr_selects(
                ctx,
                &x.select_list.selects,
                x.order_by.as_deref(),
                x.limit.as_deref(),
            )?;
            let cte_def = self.outer_ctes[c_info_idx].def;
            let p = self.adjust_cte_plan_output_name(ctx, p, cte_def)?;
            self.outer_ctes[c_info_idx].seed_lp = Some(p);
            return Ok(());
        }

        let recur_part = self.build_union(ctx, &recursive, &tmp_after_set_opts_for_recur)?;
        let seed_lp = self.outer_ctes[c_info_idx]
            .seed_lp
            .expect("seed_lp set above");
        let recur_part = self.build_projection4_cte_union(ctx, seed_lp, recur_part)?;
        self.outer_ctes[c_info_idx].recur_lp = Some(recur_part);

        if let Some(lim) = &x.limit {
            let limit_id = self.build_limit(ctx, seed_lp, lim)?;
            ctx.arena.get_mut(limit_id).set_children(Vec::new());
            self.outer_ctes[c_info_idx].limit_lp = Some(limit_id);
        }
        self.handle_helper.push_map(None);
        Ok(())
    }

    /// `buildProjection4CTEUnion` wraps the recursive part in a `LogicalProjection` matching the
    /// seed part's schema types (adding casts where needed).
    // go: PlanBuilder.buildProjection4CTEUnion L1
    fn build_projection4_cte_union(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        seed: PlanId,
        recur: PlanId,
    ) -> Result<PlanId, Error> {
        let seed_schema = schema_of(&ctx.arena, seed).clone_schema();
        let recur_schema = schema_of(&ctx.arena, recur).clone_schema();
        if seed_schema.len() != recur_schema.len() {
            return Err(ErrWrongNumberOfColumnsInSelect.gen_with_stack_by_args(go_args![]));
        }
        let res_schema = get_result_cte_schema(&seed_schema, ctx.vars);
        let mut exprs = Vec::with_capacity(seed_schema.len());
        for (i, col) in recur_schema.columns.iter().enumerate() {
            let col_expr = PExpr::Column((**col).clone()).into_ref();
            if !res_schema.columns[i].ret_type.equal(&col.ret_type) {
                exprs.push(tidb_expression::builtin_cast::build_cast_function4_union(
                    ctx.expr_ctx.as_ref(),
                    col_expr,
                    (*res_schema.columns[i].ret_type).clone(),
                )?);
            } else {
                exprs.push(col_expr);
            }
        }
        self.opt_flag |= FlagEliminateProjection;
        let mut proj = LogicalProjection::init(exprs, ctx, self.get_select_offset());
        proj.sp.set_schema(Some(res_schema));
        proj.set_children(vec![recur]);
        Ok(ctx.arena.alloc(Box::new(proj)))
    }

    /// `prepareCTECheckForSubQuery` marks all currently-building CTEs as having entered a subquery
    /// so recursive self-references inside subqueries are rejected.
    // go: PlanBuilder.prepareCTECheckForSubQuery L1
    pub(crate) fn prepare_cte_check_for_sub_query(&mut self) -> Vec<usize> {
        let mut modified = Vec::new();
        for (i, cte) in self.outer_ctes.iter_mut().enumerate() {
            if cte.is_building && !cte.enter_subquery {
                cte.enter_subquery = true;
                modified.push(i);
            }
        }
        modified
    }

    /// `resetCTECheckForSubQuery` resets `enter_subquery` on the CTEs marked by
    /// [`Self::prepare_cte_check_for_sub_query`].
    // go: resetCTECheckForSubQuery L1
    pub(crate) fn reset_cte_check_for_sub_query(&mut self, indices: &[usize]) {
        for &i in indices {
            if let Some(cte) = self.outer_ctes.get_mut(i) {
                cte.enter_subquery = false;
            }
        }
    }

    /// `genCTETableNameForError` finds the nearest CTE name currently being built.
    // go: PlanBuilder.genCTETableNameForError L1
    pub(crate) fn gen_cte_table_name_for_error(&self) -> String {
        for cte in self.outer_ctes.iter().rev() {
            if cte.is_building {
                return cte.def.name.o.clone();
            }
        }
        String::new()
    }

    /// `adjustCTEPlanOutputName` sets CTE output table/DB names and applies any explicit CTE column list.
    // go: PlanBuilder.adjustCTEPlanOutputName L1
    fn adjust_cte_plan_output_name(
        &self,
        ctx: &mut PlanCtx<'_>,
        p: PlanId,
        def: &'ast ast::CommonTableExpression,
    ) -> Result<PlanId, Error> {
        let out_put_names = names_of(&ctx.arena, p);
        let cte_name = ci(&def.name);
        let current_db = CIStr::new(&ctx.vars.current_db);
        let mut cloned_names: Vec<FieldName> = out_put_names
            .iter()
            .map(|name| {
                let mut f = FieldName {
                    db_name: name.db_name.clone(),
                    orig_tbl_name: name.orig_tbl_name.clone(),
                    orig_col_name: name.orig_col_name.clone(),
                    tbl_name: cte_name.clone(),
                    col_name: name.col_name.clone(),
                    raw_col_name: name.raw_col_name.clone(),
                    not_explicit_usable: name.not_explicit_usable,
                    redundant: name.redundant,
                    hidden: name.hidden,
                };
                if f.db_name.o.is_empty() {
                    f.db_name = current_db.clone();
                }
                f
            })
            .collect();
        if !def.col_name_list.is_empty() {
            if def.col_name_list.len() != cloned_names.len() {
                return Err((*ErrViewWrongList).clone());
            }
            for (i, n) in def.col_name_list.iter().enumerate() {
                let col_ci = ci(n);
                cloned_names[i].col_name = col_ci.clone();
                cloned_names[i].orig_col_name = col_ci;
            }
        }
        ctx.arena
            .set_output_names(p, cloned_names.into_iter().map(Arc::new).collect());
        Ok(p)
    }

    /// `tryBuildCTE` considers `tn` as a reference to a CTE and builds a `LogicalCTE` (or inlines it),
    /// or builds a `LogicalCTETable` for a recursive self-reference.
    /// Pushes an entry into `handle_helper` when returning `Ok(Some(_))`.
    // go: PlanBuilder.tryBuildCTE L1
    fn try_build_cte(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        tn: &'ast ast::TableName,
        as_name: &'ast ast::CIStr,
    ) -> Result<Option<PlanId>, Error> {
        let tn_name_l = tn.name.l();
        for i in (0..self.outer_ctes.len()).rev() {
            if self.outer_ctes[i].def.name.l() != tn_name_l {
                continue;
            }
            if self.outer_ctes[i].is_building {
                if self.outer_ctes[i].non_recursive {
                    // Can't see this CTE, try outer definition.
                    continue;
                }
                // Building the recursive part.
                self.outer_ctes[i].use_recursive = true;
                let Some(seed_lp) = self.outer_ctes[i].seed_lp else {
                    return Err(ErrCTERecursiveRequiresNonRecursiveFirst
                        .fast_gen_by_args(go_args![tn.name.o.clone()]));
                };
                if self.outer_ctes[i].enter_subquery || self.outer_ctes[i].recursive_ref {
                    return Err(ErrInvalidRequiresSingleReference
                        .fast_gen_by_args(go_args![tn.name.o.clone()]));
                }
                self.outer_ctes[i].recursive_ref = true;
                let cte_name_o = self.outer_ctes[i].def.name.o.clone();
                let storage_id = self.outer_ctes[i].storage_id;
                let seed_stat = Arc::clone(&self.outer_ctes[i].seed_stat);
                let seed_schema = schema_of(&ctx.arena, seed_lp).clone_schema();
                let seed_names = names_of(&ctx.arena, seed_lp).clone();
                let mut p = LogicalCTETable::init(
                    ctx,
                    self.get_select_offset(),
                    cte_name_o,
                    storage_id,
                    seed_stat,
                    seed_schema.clone_schema(),
                );
                p.sp.set_schema(Some(get_result_cte_schema(&seed_schema, ctx.vars)));
                p.sp.set_output_names(seed_names);
                self.handle_helper.push_map(None);
                return Ok(Some(ctx.arena.alloc(Box::new(p))));
            }

            self.handle_helper.push_map(None);

            let mut has_limit = false;
            let mut limit_beg = 0u64;
            let mut limit_end = 0u64;
            if let Some(limit_lp) = self.outer_ctes[i].limit_lp {
                has_limit = true;
                match ctx.arena.get(limit_lp).kind() {
                    LogicalKind::Limit => {
                        let x = ctx
                            .arena
                            .downcast_ref::<LogicalLimit>(limit_lp)
                            .expect("LogicalLimit");
                        limit_beg = x.offset;
                        limit_end = x.offset + x.count;
                    }
                    LogicalKind::TableDual => {
                        // Beg and End will both be 0.
                    }
                    LogicalKind::Sort => {
                        let children = ctx.arena.get(limit_lp).children();
                        if let Some(&child) = children.first()
                            && ctx.arena.get(child).kind() == LogicalKind::Limit
                        {
                            let lc = ctx
                                .arena
                                .downcast_ref::<LogicalLimit>(child)
                                .expect("LogicalLimit");
                            limit_beg = lc.offset;
                            limit_end = lc.offset + lc.count;
                        } else {
                            has_limit = false;
                        }
                    }
                    other => {
                        return Err(Error::plain(format!(
                            "invalid type for limit plan: {other:?}"
                        )));
                    }
                }
            }

            let seed_lp = self.outer_ctes[i]
                .seed_lp
                .expect("completed CTE must have seed_lp");
            let recur_lp = self.outer_ctes[i].recur_lp;
            if self.outer_ctes[i].cte_class.is_none() {
                let cte = &self.outer_ctes[i];
                let class = Arc::new(parking_lot::Mutex::new(CTEClass {
                    is_distinct: cte.is_distinct,
                    seed_part_logical_plan: seed_lp,
                    recursive_part_logical_plan: cte.recur_lp,
                    seed_part_physical_plan: None,
                    recursive_part_physical_plan: None,
                    id_for_storage: cte.storage_id,
                    opt_flag: cte.opt_flag,
                    has_limit,
                    limit_beg,
                    limit_end,
                    is_in_apply: false,
                    push_down_predicates: Vec::new(),
                    column_map: HashMap::new(),
                    is_outer_most_cte: false,
                }));
                self.outer_ctes[i].cte_class = Some(class);
            }
            let cte_class = Arc::clone(self.outer_ctes[i].cte_class.as_ref().expect("set above"));
            let seed_stat = Arc::clone(&self.outer_ctes[i].seed_stat);
            let tn_ci = ci(&tn.name);
            let mut lp = LogicalCTE::init(
                ctx,
                self.get_select_offset(),
                Arc::clone(&cte_class),
                tn_ci.clone(),
                tn_ci,
                seed_stat,
            );
            // Use cteClass.SeedPartLogicalPlan.Schema() so all references to the same CTE
            // use a consistent schema.
            let class_seed_lp = cte_class.lock().seed_part_logical_plan;
            let prev_schema = schema_of(&ctx.arena, class_seed_lp).clone_schema();
            let result_schema = get_result_cte_schema(&prev_schema, ctx.vars);
            let result_cols = result_schema.columns.clone();
            lp.sp.set_schema(Some(result_schema));

            // If current CTE query contains another CTE which has containRecursiveForbiddenOperator,
            // propagate it to the current CTE.
            if self.building_cte {
                let forbidden = self.outer_ctes[i].contain_recursive_forbidden_operator;
                if let Some(cur) = self.outer_ctes.last_mut() {
                    cur.contain_recursive_forbidden_operator =
                        forbidden || cur.contain_recursive_forbidden_operator;
                }
            }
            // Compute CTE inline flag.
            self.compute_cte_inline_flag(ctx, i);

            if recur_lp.is_none() && self.outer_ctes[i].is_inline {
                let cte_def = self.outer_ctes[i].def;
                let save_cte = self.outer_ctes.split_off(i);
                let saved_building = self.building_cte;
                self.building_cte = false;
                let res = self.build_data_source_from_cte_merge(ctx, cte_def);
                self.outer_ctes.extend(save_cte);
                self.building_cte = saved_building;
                return res.map(Some);
            }

            {
                let mut guard = cte_class.lock();
                for (idx, col) in result_cols.iter().enumerate() {
                    guard.column_map.insert(
                        col.hash_code().to_vec(),
                        Arc::clone(&prev_schema.columns[idx]),
                    );
                }
            }
            let mut out_names = names_of(&ctx.arena, seed_lp).clone();
            if !as_name.o.is_empty() {
                let as_ci = ci(as_name);
                lp.cte_as_name = as_ci.clone();
                out_names = out_names
                    .into_iter()
                    .map(|name| {
                        let mut cp = (*name).clone();
                        cp.tbl_name = as_ci.clone();
                        Arc::new(cp)
                    })
                    .collect();
            }
            lp.sp.set_output_names(out_names);
            return Ok(Some(ctx.arena.alloc(Box::new(lp))));
        }
        Ok(None)
    }

    /// `computeCTEInlineFlag` combines the declaration and use of a CTE to decide whether it can be inlined.
    // go: PlanBuilder.computeCTEInlineFlag L1
    fn compute_cte_inline_flag(&mut self, ctx: &PlanCtx<'_>, idx: usize) {
        let building_recur = self.building_recursive_part_for_cte;
        let cte = &mut self.outer_ctes[idx];
        if cte.recur_lp.is_some() {
            if cte.force_inline_by_hint_or_var {
                ctx.vars.stmt_ctx().set_hint_warning(&format!(
                    "Recursive CTE {} can not be inlined by merge() or tidb_opt_force_inline_cte.",
                    cte.def.name.o
                ));
            }
            cte.is_inline = false;
        } else if cte.contain_recursive_forbidden_operator && building_recur {
            if cte.force_inline_by_hint_or_var {
                ctx.vars.stmt_ctx().append_warning(
                    ErrCTERecursiveForbidsAggregation
                        .fast_gen_by_args(go_args![cte.def.name.o.clone()]),
                );
            }
            cte.is_inline = false;
        } else if cte.consumer_count != 1 {
            if cte.force_inline_by_hint_or_var {
                cte.is_inline = true;
            } else {
                // Consumer count > 1 or = 0 (e.g. inside a view where UpdateCTEConsumerCount is skipped).
                cte.is_inline = false;
            }
        } else {
            cte.is_inline = true;
        }
    }

    /// `buildDataSourceFromCTEMerge` inlines a non-recursive CTE directly as a derived-table query.
    // go: PlanBuilder.buildDataSourceFromCTEMerge L1
    fn build_data_source_from_cte_merge(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        cte: &'ast ast::CommonTableExpression,
    ) -> Result<PlanId, Error> {
        let Expr::Subquery(sq) = &cte.query else {
            return Err(ErrInternal.gen_with_stack("CTE query is not a subquery", vec![]));
        };
        let p = self.build_result_set_node(ctx, ResultSetRef::Node(&sq.query), true)?;
        self.handle_helper.pop_map();
        let cte_name = ci(&cte.name);
        let current_db = CIStr::new(&ctx.vars.current_db);
        let mut out_put_names: Vec<FieldName> = names_of(&ctx.arena, p)
            .iter()
            .map(|name| {
                let mut f = (**name).clone();
                f.tbl_name = cte_name.clone();
                f.db_name = current_db.clone();
                f
            })
            .collect();
        if !cte.col_name_list.is_empty() {
            if cte.col_name_list.len() != out_put_names.len() {
                return Err(Error::plain("CTE columns length is not consistent"));
            }
            for (i, n) in cte.col_name_list.iter().enumerate() {
                out_put_names[i].col_name = ci(n);
            }
        }
        ctx.arena
            .set_output_names(p, out_put_names.into_iter().map(Arc::new).collect());
        Ok(p)
    }

    /// buildSemiJoin builds a `LogicalJoin` for semi-join / anti-semi-join / left-outer-semi-join.
    // go: PlanBuilder.buildSemiJoin L1 [M-PLAN, M-CTX]
    #[allow(clippy::too_many_arguments)]
    pub fn build_semi_join(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        outer_plan: PlanId,
        inner_plan: PlanId,
        mut on_condition: Vec<ExprRef>,
        as_scalar: bool,
        not: bool,
        force_rewrite: bool,
    ) -> Result<LogicalJoin, Error> {
        let mut join_plan = LogicalJoin::init(ctx, self.get_select_offset());
        let outer_schema = schema_of(&ctx.arena, outer_plan).clone();
        for expr in &mut on_condition {
            *expr = expr.decorrelate(&outer_schema);
        }
        join_plan.set_children(vec![outer_plan, inner_plan]);
        join_plan.attach_on_conds(ctx, &on_condition)?;
        let outer_len = outer_schema.len();
        let inner_len = schema_of(&ctx.arena, inner_plan).len();
        let mut output_names: NameSlice = NameSlice::with_capacity(outer_len + inner_len + 1);
        output_names.extend_from_slice(names_of(&ctx.arena, outer_plan));
        if as_scalar {
            let mut new_schema = outer_schema.clone();
            new_schema.append([Arc::new(Column {
                ret_type: Arc::new(new_field_type(TypeTiny)),
                unique_id: ctx.vars.alloc_plan_column_id(),
                ..Default::default()
            })]);
            output_names.push(EmptyName.clone());
            join_plan.sp.set_output_names(output_names);
            join_plan.sp.set_schema(Some(new_schema));
            join_plan.join_type = if not {
                JoinType::AntiLeftOuterSemiJoin
            } else {
                JoinType::LeftOuterSemiJoin
            };
        } else {
            join_plan.sp.set_output_names(output_names);
            join_plan.sp.set_schema(Some(outer_schema));
            join_plan.join_type = if not {
                JoinType::AntiSemiJoin
            } else {
                JoinType::SemiJoin
            };
        }
        // Apply forces to choose hash join currently, so don't worry the hints will take effect if the semi join is in one apply.
        join_plan.set_preferred_join_type_and_order(ctx, self.table_hints());
        // Make the session variable behave like the hint by setting the same prefer bit.
        if force_rewrite || ctx.vars.enable_semi_join_rewrite {
            join_plan.prefer_join_type |= PreferRewriteSemiJoin;
            self.opt_flag |= FlagSemiJoinRewrite;
        }
        Ok(join_plan)
    }

    /// checkRecursiveView checks whether this view is recursively defined.
    ///
    /// L2: `renameView` (`RENAME TABLE` DDL) is not ported in the read-only builder.
    // go: PlanBuilder.checkRecursiveView L2 (renameView DDL is not ported)
    fn check_recursive_view(
        &mut self,
        db_name: &CIStr,
        table_name: &CIStr,
    ) -> Result<String, Error> {
        let view_full_name = format!("{}.{}", db_name.l, table_name.l);
        if self.building_view_stack.contains(&view_full_name) {
            return Err(ErrViewRecursive
                .gen_with_stack_by_args(go_args![db_name.o.clone(), table_name.o.clone()]));
        }
        self.building_view_stack.insert(view_full_name.clone());
        Ok(view_full_name)
    }

    /// BuildDataSourceFromView is used to build a `LogicalPlan` from a view.
    ///
    /// `qb_name_map4_view` and `view_hints` are used for view-targeted optimizer hints.
    ///
    /// L2: per R29/R30 (`specs/D04.1-privilege/spec.md` §5.2 item 3 & item 8), registers caller
    /// `SelectPriv` on the view itself before inner expansion, enforces it immediately at top
    /// level (`view_depth == 0`) when a `PrivilegeManager` is present to prevent `1356` probing
    /// of broken/revoked `DEFINER` views, preserves `blocked-by` / incompatible-metadata errors
    /// when inner expansion hits an unported boundary, and records `DEFINER` inner `VisitInfo`s
    /// for `PlanCacheStmt` re-verification.
    // go: PlanBuilder.BuildDataSourceFromView L2 (R29/R30 caller SelectPriv on view before expansion; preserves blocked-by errors; definer VisitInfo recorded for PlanCacheStmt)
    pub fn build_data_source_from_view(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        db_name: CIStr,
        table_info: Arc<TableInfo>,
        mut qb_name_map4_view: HashMap<String, Vec<crate::hint::HintTable>>,
        mut view_hints: HashMap<String, Vec<ast::TableOptimizerHint>>,
    ) -> Result<PlanId, Error> {
        let view_depth = self.saved_views.len();

        // R29/R30 (§5.2 item 3): register caller (or enclosing view's) SelectPriv on the view
        // itself before pushing onto `saved_views` or expanding the inner SelectStmt.
        self.append_table_select_visit_info(&db_name.l, &table_info.name.l);
        if view_depth == 0
            && !self.skip_view_select_priv_check
            && let Some(pm) = ctx.privilege_manager.as_deref()
            && !pm.request_verification(
                &ctx.vars.active_roles,
                &db_name.l,
                &table_info.name.l,
                "*",
                SelectPriv,
            )
        {
            return Err(ErrTableaccessDenied.fast_gen_by_args(go_args![
                "SELECT",
                self.user_name.clone(),
                self.host_name.clone(),
                table_info.name.l.clone()
            ]));
        }

        let Some(view_info) = table_info.view.as_deref() else {
            return Err(ErrViewInvalid
                .gen_with_stack_by_args(go_args![db_name.o.clone(), table_info.name.o.clone()]));
        };

        let view_full_name = self.check_recursive_view(&db_name, &table_info.name)?;
        self.saved_views
            .push((db_name.clone(), table_info.name.clone()));

        let parse_opts = ctx.vars.parse_options(false);
        let parsed = match tidb_parser::parse(&view_info.select_stmt, &parse_opts) {
            Ok(out) => out,
            Err(e) => {
                self.saved_views.pop();
                self.building_view_stack.remove(&view_full_name);
                return Err(tidb_parser::format_parse_error_bytes(
                    view_info.select_stmt.as_bytes(),
                    &e,
                ));
            }
        };
        if parsed.stmts.len() != 1 {
            self.saved_views.pop();
            self.building_view_stack.remove(&view_full_name);
            return Err(ErrViewInvalid
                .gen_with_stack_by_args(go_args![db_name.o.clone(), table_info.name.o.clone()]));
        }
        let select_node = &parsed.stmts[0];

        // Set up view query-block hint handler (Go lines 5668-5716).
        let mut view_hp = crate::hint::hint_query_block::new_qb_hint_handler();
        if let Err(e) = view_hp.accept(select_node, Some(ctx.vars.stmt_ctx())) {
            self.saved_views.pop();
            self.building_view_stack.remove(&view_full_name);
            return Err(e);
        }
        let mut current_qb_hints: HashMap<
            isize,
            Vec<(crate::hint::HintAddr, ast::TableOptimizerHint)>,
        > = HashMap::new();
        let mut current_qb_name_map: HashMap<String, isize> = HashMap::new();
        let mut next_hint_addr: usize = 1;
        let qb_names: Vec<String> = qb_name_map4_view.keys().cloned().collect();
        for qb_name in qb_names {
            let view_qb_name_hint = &qb_name_map4_view[&qb_name];
            let qb_offset = if view_qb_name_hint.is_empty() {
                1
            } else if view_qb_name_hint.len() == 1 && view_qb_name_hint[0].table_name.l.is_empty() {
                view_hp.get_hint_offset(&view_qb_name_hint[0].qb_name, -1)
            } else {
                -1
            };
            if qb_offset != -1 {
                if let Some(hints) = view_hints.remove(&qb_name) {
                    let entry = current_qb_hints.entry(qb_offset).or_default();
                    for h in hints {
                        let addr = next_hint_addr;
                        next_hint_addr += 1;
                        entry.push((addr, h));
                    }
                }
                current_qb_name_map.insert(qb_name.clone(), qb_offset);
                qb_name_map4_view.remove(&qb_name);
            }
        }
        if !qb_name_map4_view.is_empty() {
            view_hp.view_qb_name_to_table = Some(qb_name_map4_view);
        }
        if !view_hints.is_empty() {
            view_hp.view_qb_name_to_hints = Some(view_hints);
        }
        if !current_qb_name_map.is_empty() {
            view_hp.qb_name_to_sel_offset = Some(current_qb_name_map);
        }
        let mut view_hint_state = view_hp.new_build_state();
        if !current_qb_hints.is_empty() {
            view_hint_state.qb_offset_to_hints = Some(current_qb_hints);
        }
        let max_off = view_hp.max_select_stmt_offset().max(0) as usize;
        let view_hp = Arc::new(view_hp);

        let origin_block_as_names = ctx
            .vars
            .planner_select_block_as_name
            .replace(vec![crate::hint::HintTable::default(); max_off + 1]);

        // Build the view's inner SELECT in a child PlanBuilder borrowing the parsed view AST.
        let mut child = PlanBuilder {
            is: self.is.clone(),
            domain_is: self.domain_is.clone(),
            raw_sql: view_info.select_stmt.as_bytes(),
            client_enc: None,
            visit_info: Vec::new(),
            user_name: self.user_name.clone(),
            host_name: self.host_name.clone(),
            opt_flag: self.opt_flag,
            is_for_update_read: self.is_for_update_read,
            qb_offset: std::mem::take(&mut self.qb_offset),
            is_sampling: self.is_sampling,
            no_decorrelate: self.no_decorrelate,
            disable_sub_query_preprocessing: self.disable_sub_query_preprocessing,
            allow_build_cast_array: self.allow_build_cast_array,
            cur_clause: ClauseCode::FieldList,
            check_col_priv: self.check_col_priv,
            is_view_cache: None,
            table_access_err_cache: None,
            col_mapper: HashMap::new(),
            in_straight_join: self.in_straight_join,
            has_partitioned_table: false,
            partitioned_table: Default::default(),
            handle_helper: std::mem::take(&mut self.handle_helper),
            all_names: Vec::new(),
            hint_processor: Some(Arc::clone(&view_hp)),
            hint_state: Some(view_hint_state),
            table_hint_info: std::mem::take(&mut self.table_hint_info),
            sub_query_hint_flags: self.sub_query_hint_flags,
            resolve_ctx: None,
            window_specs: Vec::new(),
            window_spec_index: BTreeMap::new(),
            rowid_orig_tbl: std::mem::take(&mut self.rowid_orig_tbl),
            // Deliberately empty: a view body is self-contained and must not bind columns from
            // an enclosing outer query block (matches MySQL; Go reuses the same builder).
            outer_schemas: Vec::new(),
            outer_names: Vec::new(),
            // Go reuses the same builder: the current block's Expand (ROLLUP) is seen by, and
            // left behind by, the view's query blocks.
            outer_block_expand: std::mem::take(&mut self.outer_block_expand),
            current_block_expand: self.current_block_expand,
            outer_ctes: Vec::new(),
            alloc_id_for_cte_storage: self.alloc_id_for_cte_storage,
            building_recursive_part_for_cte: false,
            building_cte: false,
            is_cte: false,
            name_map_cte: HashSet::new(),
            building_lateral_subquery: false,
            lateral_outer_count: 0,
            sub_query_ctx: SubQueryCtx::default(),
            correlated_agg_mapper: HashMap::new(),
            saved_views: std::mem::take(&mut self.saved_views),
            building_view_stack: std::mem::take(&mut self.building_view_stack),
            definer_visit_infos: Vec::new(),
            skip_view_select_priv_check: false,
        };

        let build_res = child.build(ctx, select_node);

        // Always restore builder state, unused-view-hint warnings, and PlannerSelectBlockAsName.
        if let Some(hp) = &child.hint_processor {
            let warns = hp.handle_unused_view_hints(
                child.hint_state.as_ref(),
                Some(ctx.vars.stmt_ctx()),
                Vec::new(),
            );
            hp.set_warns(Some(ctx.vars.stmt_ctx()), &warns);
        }
        ctx.vars.planner_select_block_as_name = origin_block_as_names;

        self.opt_flag |= child.opt_flag;
        self.alloc_id_for_cte_storage = child.alloc_id_for_cte_storage;
        self.sub_query_hint_flags |= child.sub_query_hint_flags;
        self.qb_offset = child.qb_offset;
        self.handle_helper = child.handle_helper;
        self.table_hint_info = child.table_hint_info;
        self.rowid_orig_tbl = child.rowid_orig_tbl;
        self.outer_block_expand = child.outer_block_expand;
        self.current_block_expand = child.current_block_expand;
        self.saved_views = child.saved_views;
        self.saved_views.pop();
        self.building_view_stack = child.building_view_stack;
        self.building_view_stack.remove(&view_full_name);
        self.definer_visit_infos.extend(child.definer_visit_infos);
        let child_visit_info = child.visit_info;

        let select_logical_plan = match build_res {
            Ok(p) => p,
            Err(err) => {
                // Internal retry sentinels (lazy read-TS for EvalSubqueryFirstRow, SIEVE
                // table-cache miss) must propagate unmodified without logging or remapping to
                // 1356 ErrViewInvalid so Session can resolve and retry compilation.
                if crate::planctx::is_subquery_retry_sentinel(&err)
                    || crate::planctx::is_stats_load_needs_async_wait(&err)
                    || crate::util::domainmisc::is_latest_table_not_resident(&err).is_some()
                    || crate::core::plan_cache_utils::is_table_not_resident(&err).is_some()
                {
                    return Err(err);
                }
                tidb_base::log_error!("build plan for view failed", "error" => &err);
                let preserve = blocked_by(&err).is_some()
                    || tidb_base::incompatible_metadata::is_incompatible_metadata(&err)
                    || ErrViewRecursive.equal(&err)
                    || ErrNoSuchTable.equal(&err)
                    || ErrInternal.equal(&err)
                    || ErrFieldNotInGroupBy.equal(&err)
                    || ErrMixOfGroupFuncAndFields.equal(&err)
                    || ErrViewNoExplain.equal(&err)
                    || ErrNotSupportedYet.equal(&err);
                if !preserve {
                    return Err(ErrViewInvalid.gen_with_stack_by_args(go_args![
                        db_name.o.clone(),
                        table_info.name.o.clone()
                    ]));
                }
                return Err(err);
            }
        };

        let in_explain_stmt = ctx.vars.stmt_ctx().in_explain_stmt;
        if view_depth > 0
            && in_explain_stmt
            && let Some(pm) = ctx.privilege_manager.as_deref()
            && !pm.request_verification(
                &ctx.vars.active_roles,
                &db_name.l,
                &table_info.name.l,
                "",
                SelectPriv,
            )
        {
            return Err(ErrViewNoExplain.clone());
        }

        if view_info.security == tidb_parser::model::SecurityDefiner {
            if let Some(pm) = ctx.privilege_manager.as_deref() {
                // DEFINER VIEWs always use default roles.
                for v in &child_visit_info {
                    if !pm.request_verification_with_user(
                        &v.db,
                        &v.table,
                        &v.column,
                        PrivilegeType(v.privilege),
                        view_info.definer.as_deref(),
                    ) {
                        return Err(ErrViewInvalid.gen_with_stack_by_args(go_args![
                            db_name.o.clone(),
                            table_info.name.o.clone()
                        ]));
                    }
                }
            }
            self.definer_visit_infos.push(DefinerViewVisitInfo {
                db: db_name.o.clone(),
                view: table_info.name.o.clone(),
                definer: view_info.definer.as_deref().cloned(),
                visit_infos: child_visit_info,
            });
        } else {
            self.visit_info.extend(child_visit_info);
        }

        if in_explain_stmt {
            append_visit_info(
                &mut self.visit_info,
                ShowViewPriv.0,
                &db_name.l,
                &table_info.name.l,
                "",
                Some(ErrViewNoExplain.clone()),
            );
        }

        let view_col_count = table_info.columns.as_ref().map_or(0, Vec::len);
        if view_col_count != schema_of(&ctx.arena, select_logical_plan).len() {
            return Err(ErrViewInvalid
                .gen_with_stack_by_args(go_args![db_name.o.clone(), table_info.name.o.clone()]));
        }

        self.build_proj_upon_view(ctx, &db_name, &table_info, select_logical_plan)
    }

    // go: PlanBuilder.buildProjUponView L1 [M-PLAN, M-CTX]
    fn build_proj_upon_view(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        db_name: &CIStr,
        table_info: &TableInfo,
        select_logical_plan: PlanId,
    ) -> Result<PlanId, Error> {
        let column_info = table_info.cols();
        let src_schema = schema_of(&ctx.arena, select_logical_plan);
        let src_names = names_of(&ctx.arena, select_logical_plan);
        let mut cols: Vec<Arc<Column>> = src_schema.columns.to_vec();
        let mut output_names_of_underlying_select: NameSlice = src_names.clone();
        let view_cols = table_info.view.as_deref().and_then(|v| v.cols.as_deref());
        // In the old version of VIEW implementation, TableInfo.View.Cols is used to
        // store the origin columns' names of the underlying SelectStmt used when
        // creating the view.
        if view_cols.is_some() {
            cols.clear();
            output_names_of_underlying_select.clear();
            for info in &column_info {
                let Some(info) = info else {
                    return Err(ErrViewInvalid.gen_with_stack_by_args(go_args![
                        db_name.o.clone(),
                        table_info.name.o.clone()
                    ]));
                };
                let idx = find_field_name_idx_by_col_name(src_names, &info.name.l);
                if idx == -1 {
                    return Err(ErrViewInvalid.gen_with_stack_by_args(go_args![
                        db_name.o.clone(),
                        table_info.name.o.clone()
                    ]));
                }
                let idx = idx as usize;
                cols.push(Arc::clone(&src_schema.columns[idx]));
                output_names_of_underlying_select.push(Arc::clone(&src_names[idx]));
            }
        }

        let col_count = table_info.columns.as_ref().map_or(0, Vec::len);
        let mut proj_schema = new_schema(Vec::with_capacity(col_count));
        let mut proj_exprs: Vec<ExprRef> = Vec::with_capacity(col_count);
        let mut proj_names: NameSlice = NameSlice::with_capacity(col_count);
        for (i, name) in output_names_of_underlying_select.iter().enumerate() {
            let orig_col_name = match view_cols {
                Some(vc) => vc.get(i).cloned().unwrap_or_else(|| name.col_name.clone()),
                None => name.col_name.clone(),
            };
            let col_name = column_info[i].map(|c| c.name.clone()).unwrap_or_default();
            proj_names.push(Arc::new(FieldName {
                // TblName is that of the view instead of the underlying table.
                tbl_name: table_info.name.clone(),
                orig_tbl_name: name.orig_tbl_name.clone(),
                col_name,
                orig_col_name,
                db_name: db_name.clone(),
                ..Default::default()
            }));
            proj_schema.append([Arc::new(Column {
                unique_id: cols[i].unique_id,
                ret_type: Arc::clone(&cols[i].ret_type),
                ..Default::default()
            })]);
            proj_exprs.push(Arc::new(PExpr::Column((*cols[i]).clone())));
        }

        let mut proj_upon_view = LogicalProjection::init(proj_exprs, ctx, self.get_select_offset());
        proj_upon_view.sp.set_output_names(proj_names);
        proj_upon_view.set_children(vec![select_logical_plan]);
        proj_upon_view.sp.set_schema(Some(proj_schema));
        Ok(ctx.arena.alloc(Box::new(proj_upon_view)))
    }
}

/// The `defer` of `coalesceCommonColumns` that restores `checkColPriv` on every return,
/// errors included (M-DEFER: `defer` → drop guard).
// glue: M-DEFER drop guard for PlanBuilder.coalesceCommonColumns
struct RestoreCheckColPriv<'a, 'ast> {
    b: &'a mut PlanBuilder<'ast>,
    origin: CheckSelectColumnPrivOption,
}

impl Drop for RestoreCheckColPriv<'_, '_> {
    // glue: the deferred b.checkColPriv = originColPriv
    fn drop(&mut self) {
        self.b.check_col_priv = self.origin;
    }
}

impl<'ast> std::ops::Deref for RestoreCheckColPriv<'_, 'ast> {
    type Target = PlanBuilder<'ast>;
    // glue: access to the builder through the guard
    fn deref(&self) -> &PlanBuilder<'ast> {
        self.b
    }
}

impl std::ops::DerefMut for RestoreCheckColPriv<'_, '_> {
    // glue: access to the builder through the guard
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.b
    }
}

/// findJoinFullSchema walks through single-child wrapper operators (e.g., LogicalSelection
/// created by ON clauses on inner joins) to find an underlying LogicalJoin or LogicalApply
/// with FullSchema. This is needed because USING/NATURAL joins set FullSchema on the
/// LogicalJoin, but when that join has an ON condition with InnerJoin type, the result is
/// wrapped in a LogicalSelection, hiding the FullSchema from direct type assertions.
// go: findJoinFullSchema L1 [M-PLAN]
pub(crate) fn find_join_full_schema(
    arena: &PlanArena,
    mut p: PlanId,
) -> Option<(&Schema, &NameSlice)> {
    loop {
        let node = arena.get(p);
        match node.kind() {
            LogicalKind::Join => {
                let x = arena
                    .downcast_ref::<LogicalJoin>(p)
                    .expect("a Join is a LogicalJoin");
                return x.full_schema.as_ref().map(|s| (s, &x.full_names));
            }
            LogicalKind::Apply => {
                let x = arena
                    .downcast_ref::<LogicalApply>(p)
                    .expect("an Apply is a LogicalApply");
                return x.join.full_schema.as_ref().map(|s| (s, &x.join.full_names));
            }
            LogicalKind::Selection => {
                // LogicalSelection is a transparent wrapper (e.g., from ON clauses); look through it.
                // Do NOT walk through LogicalProjection: it represents a derived table boundary,
                // and exposing its inner join's FullSchema would leak inner table aliases.
                let children = node.children();
                if children.len() != 1 {
                    return None;
                }
                p = children[0];
            }
            _ => return None,
        }
    }
}

/// containsLateralTableSource checks if a ResultSetNode contains a LATERAL table source
/// anywhere in its subtree. Used only to decide whether to push outerSchemas before
/// building the right side, so nested LATERAL sources can resolve outer columns.
// go: containsLateralTableSource L1
fn contains_lateral_table_source(node: &ast::ResultSetNode) -> bool {
    match node {
        ast::ResultSetNode::TableSource(n) => {
            if n.lateral {
                return true;
            }
            // Descend into the inner source (derived table / set-op) so nested
            // LATERAL inside a subquery or set-op used as a table source is detected.
            contains_lateral_table_source(&n.source)
        }
        ast::ResultSetNode::Join(n) => {
            let left = n.left.as_ref().is_some_and(contains_lateral_table_source);
            // For parenthesized single table refs, the parser creates Join{Left: TableSource, Right: nil}
            match &n.right {
                None => left,
                // Check both sides for nested LATERAL
                Some(right) => left || contains_lateral_table_source(right),
            }
        }
        _ => false,
    }
}

/// isImmediateLateralTableSource checks whether the top-level ResultSetNode is itself a
/// LATERAL TableSource, without recursing into both sides of a multi-table nested join.
/// A parenthesized single-table form (Join{Left: source, Right: nil}) is transparent and
/// is unwrapped, but a multi-table join on the right side is not itself a LATERAL source.
/// This is used after rightPlan is built to decide whether to produce a LogicalApply.
// go: isImmediateLateralTableSource L1
fn is_immediate_lateral_table_source(node: &ast::ResultSetNode) -> bool {
    match node {
        ast::ResultSetNode::TableSource(n) => n.lateral,
        ast::ResultSetNode::Join(n) => {
            // Parenthesized single-table ref: parser creates Join{Left: source, Right: nil}
            if n.right.is_none() {
                return n
                    .left
                    .as_ref()
                    .is_some_and(is_immediate_lateral_table_source);
            }
            // A multi-table join is not itself a single LATERAL source
            false
        }
        _ => false,
    }
}

// go: unionJoinFieldType L1
fn union_join_field_type(a: &FieldType, b: &FieldType) -> FieldType {
    // We ignore the pure NULL type.
    if a.get_type() == tidb_base::mysql::TypeNull {
        return b.clone();
    } else if b.get_type() == tidb_base::mysql::TypeNull {
        return a.clone();
    }
    let mut result_tp = tidb_types::field_type::agg_field_type(&[a, b]);
    // This logic will be intelligible when it is associated with the buildProjection4Union logic.
    if result_tp.get_type() == tidb_base::mysql::TypeNewDecimal {
        // The decimal result type will be unsigned only when all the decimals to be united are unsigned.
        result_tp.and_flag(b.get_flag() & tidb_base::mysql::UnsignedFlag);
    } else {
        // Non-decimal results will be unsigned when a,b both unsigned.
        result_tp.add_flag(
            (a.get_flag() & tidb_base::mysql::UnsignedFlag)
                & (b.get_flag() & tidb_base::mysql::UnsignedFlag),
        );
    }
    result_tp.set_decimal_under_limit(a.get_decimal().max(b.get_decimal()));
    // `flen - decimal` is the fraction before '.'
    if a.get_flen() == -1 || b.get_flen() == -1 {
        result_tp.set_flen_under_limit(-1);
    } else {
        result_tp.set_flen_under_limit(
            (a.get_flen() - a.get_decimal()).max(b.get_flen() - b.get_decimal())
                + result_tp.get_decimal(),
        );
    }
    tidb_types::field_type::try_to_fix_flen_of_datetime(&mut result_tp);
    if result_tp.eval_type() != tidb_parser::types::ETInt
        && (a.eval_type() == tidb_parser::types::ETInt
            || b.eval_type() == tidb_parser::types::ETInt)
        && result_tp.get_flen() < tidb_base::mysql::MaxIntWidth
        && result_tp.get_flen() != tidb_types::field_type::UnspecifiedLength
    {
        result_tp.set_flen(tidb_base::mysql::MaxIntWidth);
    }
    tidb_expression::builtin_string::set_bin_flag_or_bin_str(b, &mut result_tp);
    result_tp
}

/// findColFromNaturalUsingJoin is used to recursively find the column from the
/// underlying natural-using-join.
/// e.g. For SQL like `select t2.a from t1 join t2 using(a) where t2.a > 0`, the
/// plan will be `join->selection->projection`. The schema of the `selection`
/// will be `[t1.a]`, thus we need to recursively retrieve the `t2.a` from the
/// underlying join.
///
/// Go v8.5.8 has no `*LogicalApply` case, so a select field naming the redundant column of a
/// USING / NATURAL join below a LATERAL apply gets a nil name and Go panics (#1203,
/// CONSTITUTION art. 9.3, go-bug-fixed). tidb-rs looks into the apply the way Go's
/// findFieldNameFromNaturalUsingJoin (expression_rewriter.go:2663-2678) does when it resolved
/// the same column: the apply's own full schema (a LATERAL join over a USING / NATURAL join),
/// or, without one, its outer (left) child. A column not in the full schema returns `None`
/// (Go would index the names with -1).
// go: findColFromNaturalUsingJoin L2 (M-PLAN; adds the LogicalApply case of findFieldNameFromNaturalUsingJoin, #1203)
fn find_col_from_natural_using_join(
    arena: &PlanArena,
    p: PlanId,
    col: &Column,
) -> Option<Arc<FieldName>> {
    let node = arena.get(p);
    match node.kind() {
        LogicalKind::Limit
        | LogicalKind::Selection
        | LogicalKind::TopN
        | LogicalKind::Sort
        | LogicalKind::MaxOneRow => {
            find_col_from_natural_using_join(arena, node.children()[0], col)
        }
        LogicalKind::Join => {
            let x = arena
                .downcast_ref::<LogicalJoin>(p)
                .expect("a Join is a LogicalJoin");
            let full_schema = x.full_schema.as_ref()?;
            let idx = usize::try_from(full_schema.column_index(col)).ok()?;
            Some(Arc::clone(&x.full_names[idx]))
        }
        LogicalKind::Apply => {
            let x = arena
                .downcast_ref::<LogicalApply>(p)
                .expect("an Apply is a LogicalApply");
            let Some(full_schema) = x.join.full_schema.as_ref() else {
                return find_col_from_natural_using_join(arena, node.children()[0], col);
            };
            let idx = usize::try_from(full_schema.column_index(col)).ok()?;
            Some(Arc::clone(&x.join.full_names[idx]))
        }
        _ => None,
    }
}

/// Formats Go `map[kv.StoreType]struct{}` with `%v` (`map[0:{} 1:{} 2:{}]`).
// glue: fmt %v of the isolation-read-engines map in Go's error messages
fn format_isolation_read_engines_map(
    engines: &std::collections::BTreeSet<tidb_base::kv::StoreType>,
) -> String {
    let mut keys: Vec<u8> = engines.iter().map(|s| s.0).collect();
    keys.sort_unstable();
    let entries: Vec<String> = keys.into_iter().map(|k| format!("{k}:{{}}")).collect();
    format!("map[{}]", entries.join(" "))
}

/// setPreferredStoreType marks the storage the `READ_FROM_STORAGE` hint prefers.
// go: setPreferredStoreType L1 [M-CTX]
fn set_preferred_store_type(ds: &mut DataSource, ctx: &PlanCtx<'_>, hint_info: Option<&PlanHints>) {
    let Some(hint_info) = hint_info else {
        return;
    };

    let tbl_name = match &ds.table_as_name {
        Some(as_name) if !as_name.l.is_empty() => as_name.clone(),
        _ => ds.table_info.name.clone(),
    };
    let alias = HintedTable {
        db_name: ds.db_name.clone(),
        tbl_name,
        select_offset: ds.query_block_offset(),
        ..Default::default()
    };

    if let Some(hint_tbl) = hint_info.if_prefer_tikv(Some(&alias)) {
        for path in &ds.all_possible_access_paths {
            if path.store_type == tidb_base::kv::TiKV {
                ds.prefer_store_type |= PreferTiKV;
                ds.prefer_partitions
                    .insert(PreferTiKV, hint_tbl.partitions.clone());
                break;
            }
        }
        if ds.prefer_store_type & PreferTiKV == 0 {
            let err_msg = format!(
                "No available path for table {}.{} with the store type {} of the hint /*+ read_from_storage */, please check the status of the table replica and variable value of tidb_isolation_read_engines({})",
                ds.db_name.o,
                ds.table_info.name.o,
                tidb_base::kv::TiKV.name(),
                format_isolation_read_engines_map(ctx.vars.get_isolation_read_engines()),
            );
            ctx.vars.stmt_ctx().set_hint_warning(&err_msg);
        } else {
            ctx.vars.raise_warning_when_mpp_enforced(&format!(
                "MPP mode may be blocked because you have set a hint to read table `{}` from TiKV.",
                hint_tbl.tbl_name.o
            ));
        }
    }

    if let Some(hint_tbl) = hint_info.if_prefer_tiflash(Some(&alias)) {
        if ds.prefer_store_type != 0 {
            ctx.vars.stmt_ctx().set_hint_warning(&format!(
                "Storage hints are conflict, you can only specify one storage type of table {}.{}",
                alias.db_name.l, alias.tbl_name.l
            ));
            ds.prefer_store_type = 0;
            return;
        }
        for path in &ds.all_possible_access_paths {
            if path.store_type == tidb_base::kv::TiFlash {
                ds.prefer_store_type |= PreferTiFlash;
                ds.prefer_partitions
                    .insert(PreferTiFlash, hint_tbl.partitions.clone());
                break;
            }
        }
        if ds.prefer_store_type & PreferTiFlash == 0 {
            let err_msg = format!(
                "No available path for table {}.{} with the store type {} of the hint /*+ read_from_storage */, please check the status of the table replica and variable value of tidb_isolation_read_engines({})",
                ds.db_name.o,
                ds.table_info.name.o,
                tidb_base::kv::TiFlash.name(),
                format_isolation_read_engines_map(ctx.vars.get_isolation_read_engines()),
            );
            ctx.vars.stmt_ctx().set_hint_warning(&err_msg);
        }
    }
}

/// getStatsTable gets statistics information for a table specified by "tableID".
/// A pseudo statistics table is returned in any of the following scenario:
/// 1. tidb-server started and statistics handle has not been initialized.
/// 2. table row count from statistics is zero.
/// 3. statistics is outdated.
///
/// Note: please also update [`get_latest_version_from_stats_table`] when logic in this
/// function changes.
// go: getStatsTable L1
pub fn get_stats_table(
    ctx: &PlanCtx<'_>,
    tbl_info: &tidb_model::TableInfo,
    pid: i64,
) -> Result<tidb_statistics::Table, Error> {
    let debug_trace = ctx.vars.stmt_ctx().enable_optimizer_debug_trace;
    let _trace_guard = if debug_trace {
        Some(tidb_sessionctx::debugtrace::enter_context_common(
            ctx.vars.stmt_ctx(),
            "github.com/pingcap/tidb/pkg/planner/core.getStatsTable",
        ))
    } else {
        None
    };
    let handle_is_nil = ctx.stats_handle.is_none();
    let mut use_partition_stats = false;
    let mut count_is_0 = false;
    let mut pseudo_stats_for_uninitialized = false;
    let mut pseudo_stats_for_outdated = false;
    let mut traced_stats_tbl: Option<tidb_statistics::Table> = None;

    let res = (|| -> Result<tidb_statistics::Table, Error> {
        // 1. tidb-server started and statistics handle has not been initialized.
        let Some(stats_handle) = ctx.stats_handle.as_deref() else {
            return Ok(tidb_statistics::table::pseudo_table(tbl_info, false, true));
        };

        let target_pid = if pid == tbl_info.id || ctx.vars.stmt_ctx().use_dynamic_prune_mode {
            tbl_info.id
        } else {
            use_partition_stats = true;
            pid
        };
        let stats_arc = stats_handle.get_physical_table_stats(target_pid, tbl_info);
        let mut stats_tbl = stats_arc.shallow_copy();

        let mut allow_pseudo_tbl_trigger_loading = false;
        // In OptObjectiveDeterminate mode, ignore real-time stats by resetting ModifyCount to 0 and
        // RealtimeCount to the row count from ANALYZE (fetched from loaded stats in GetAnalyzeRowCount()).
        if ctx.vars.get_opt_objective() == "determinate" {
            let analyze_count = (stats_tbl.get_analyze_row_count() as i64).max(0);
            if stats_tbl.hist_coll.realtime_count != analyze_count
                || stats_tbl.hist_coll.modify_count != 0
            {
                if !stats_tbl.hist_coll.pseudo
                    && stats_tbl.hist_coll.realtime_count > 0
                    && analyze_count == 0
                {
                    allow_pseudo_tbl_trigger_loading = true;
                }
                stats_tbl.hist_coll.realtime_count = analyze_count;
                stats_tbl.hist_coll.modify_count = 0;
            }
        }

        // 2. table row count from statistics is zero.
        if stats_tbl.hist_coll.realtime_count == 0 {
            count_is_0 = true;
            if debug_trace {
                traced_stats_tbl = Some(stats_tbl);
            }
            super::metrics::pseudo_estimation_not_available().inc();
            return Ok(tidb_statistics::table::pseudo_table(
                tbl_info,
                allow_pseudo_tbl_trigger_loading,
                true,
            ));
        }

        // 3. statistics is uninitialized or outdated.
        pseudo_stats_for_uninitialized = !stats_tbl.is_initialized();
        pseudo_stats_for_outdated =
            ctx.vars.get_enable_pseudo_for_outdated_stats() && stats_tbl.is_outdated();
        if pseudo_stats_for_uninitialized || pseudo_stats_for_outdated {
            stats_tbl.hist_coll.pseudo = true;
            if pseudo_stats_for_uninitialized {
                super::metrics::pseudo_estimation_not_available().inc();
            } else {
                super::metrics::pseudo_estimation_outdate().inc();
            }
        }

        if debug_trace {
            traced_stats_tbl = Some(stats_tbl.shallow_copy());
        }
        Ok(stats_tbl)
    })();

    if debug_trace {
        crate::core::debugtrace::debug_trace_get_stats_tbl(
            ctx,
            tbl_info,
            pid,
            handle_is_nil,
            use_partition_stats,
            count_is_0,
            pseudo_stats_for_uninitialized,
            pseudo_stats_for_outdated,
            traced_stats_tbl.as_ref(),
        );
    }
    res
}

/// getLatestVersionFromStatsTable gets statistics information for a table specified by "tableID",
/// and returns the max `LastUpdateVersion` among all Columns and Indices in it.
/// During plan cache matching, only the latest version is needed and no metrics are modified.
// go: getLatestVersionFromStatsTable L1
pub fn get_latest_version_from_stats_table(
    stats_handle: Option<&tidb_statistics::handle::Handle>,
    vars: &tidb_sessionctx::variable::session::SessionVars,
    tbl_info: &tidb_model::TableInfo,
    pid: i64,
) -> u64 {
    // 1. tidb-server started and statistics handle has not been initialized. Pseudo stats table.
    let Some(stats_handle) = stats_handle else {
        return 0;
    };

    let target_pid = if pid == tbl_info.id || vars.stmt_ctx().use_dynamic_prune_mode {
        tbl_info.id
    } else {
        pid
    };
    let stats_tbl = stats_handle.get_physical_table_stats(target_pid, tbl_info);

    // 2. Table row count from statistics is zero. Pseudo stats table.
    let mut realtime_row_count = stats_tbl.hist_coll.realtime_count;
    if vars.get_opt_objective() == "determinate" {
        realtime_row_count = (stats_tbl.get_analyze_row_count() as i64).max(0);
    }
    if realtime_row_count == 0 {
        return 0;
    }

    // 3. Not pseudo stats table. Return the max LastUpdateVersion among all Columns and Indices.
    let mut version: u64 = 0;
    stats_tbl.for_each_column_immutable(|_, col| {
        version = version.max(col.histogram.last_update_version);
        false
    });
    stats_tbl.for_each_index_immutable(|_, idx| {
        version = version.max(idx.histogram.last_update_version);
        false
    });
    version
}

/// hasPriv: whether the session holds the global privilege `priv_` (no privilege manager:
/// an internal session, always allowed). The session's privilege manager and active roles
/// are passed (the planner and the executor both call it).
// go: pkg/executor/infoschema_reader.go hasPriv L1 [M-CTX]
pub fn has_priv(
    privilege_manager: Option<&dyn tidb_privilege::PrivilegeManager>,
    active_roles: &[tidb_parser::auth::RoleIdentity],
    priv_: tidb_base::mysql::PrivilegeType,
) -> bool {
    let Some(pm) = privilege_manager else {
        // internal session created with createSession doesn't has the PrivilegeManager. For most experienced cases before,
        // we use it like this:
        // ```text
        // checker := privilege.GetPrivilegeManager(ctx)
        // if checker != nil && !checker.RequestVerification(ctx.GetSessionVars().ActiveRoles, schema.Name.L, table.Name.L, "", mysql.AllPrivMask) {
        //	  continue
        // }
        // do something.
        // ```
        // So once the privilege manager is nil, it's a signature of internal sql, so just passing the checker through.
        return true;
    };
    pm.request_verification(active_roles, "", "", "", priv_)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::expression_rewriter::node_addr;
    use crate::core::planbuilder::{HandleColHelper, new_plan_builder};

    /// Two nodes with the same content are different keys (Go's pointer identity), and a
    /// lookup by the address of a live node finds its key.
    #[test]
    fn by_addr_keys_by_identity() {
        let a = Box::new(ast::ColumnName {
            name: ast::CIStr::new("a"),
            ..Default::default()
        });
        let b = Box::new(ast::ColumnName::clone(&a));
        let mut m: HashMap<ByAddr<'_, ast::ColumnName>, usize> = HashMap::new();
        m.insert(ByAddr::new(&a), 1);
        m.insert(ByAddr::new(&b), 2);
        assert_eq!(m.len(), 2);
        assert_eq!(m.get(&node_addr(&*a)), Some(&1));
        assert_eq!(m.get(&node_addr(&*b)), Some(&2));
    }

    #[test]
    fn spec_field_comments() {
        for (text, want) in [
            ("/*!40001 a */", " a "),
            ("/*!40001a*/", "a"),
            ("/*!M500001a*/", "a"),
            ("/*!1234a*/", "1234a"),
            ("a /* c */ + 1", "a /* c  + 1"),
            ("b'101'", "b'101'"),
        ] {
            assert_eq!(trim_spec_field_comments(text), want, "{text}");
        }
    }

    #[test]
    fn visit_info_helpers() {
        let mut vi = Vec::new();
        append_dynamic_visit_info(&mut vi, vec!["BACKUP_ADMIN".to_owned()], true, None);
        assert_eq!(vi[0].privilege, ExtendedPriv.0);
        assert_eq!(vi[0].dynamic_privs, vec!["BACKUP_ADMIN".to_owned()]);
        assert!(vi[0].dynamic_with_grant);
        let cols = vec![
            Arc::new(ColumnInfo {
                name: CIStr::new("A"),
                ..ColumnInfo::default()
            }),
            Arc::new(ColumnInfo {
                name: CIStr::new("b"),
                ..ColumnInfo::default()
            }),
        ];
        append_multi_columns2_visit_info(&mut vi, 1, "db", "t", &cols, None);
        assert_eq!(vi.len(), 3);
        assert_eq!((vi[1].column.as_str(), vi[2].column.as_str()), ("a", "b"));
        let mut b = new_plan_builder(&[]);
        b.visit_info = vi;
        b.pop_visit_info();
        assert_eq!(b.visit_info.len(), 2);
        b.visit_info.clear();
        b.pop_visit_info();
        assert!(b.visit_info.is_empty());
    }

    /// containsLateralTableSource looks into every subtree; isImmediateLateralTableSource
    /// only through the parenthesized single-table form (Go `:683-724`).
    #[test]
    fn lateral_table_source_detection() {
        let ts = |lateral: bool| {
            ast::ResultSetNode::TableSource(Box::new(ast::TableSource {
                source: ast::ResultSetNode::TableName(Box::default()),
                as_name: ast::CIStr::default(),
                lateral,
                column_names: Vec::new(),
            }))
        };
        let join = |left: ast::ResultSetNode, right: Option<ast::ResultSetNode>| {
            ast::ResultSetNode::Join(Box::new(ast::Join {
                left: Some(left),
                right,
                ..ast::Join::default()
            }))
        };
        assert!(!contains_lateral_table_source(&ts(false)));
        assert!(contains_lateral_table_source(&ts(true)));
        assert!(is_immediate_lateral_table_source(&ts(true)));
        // Parenthesized single table: transparent for both.
        let paren = join(ts(true), None);
        assert!(contains_lateral_table_source(&paren));
        assert!(is_immediate_lateral_table_source(&paren));
        // A LATERAL nested in a multi-table join: contained, not immediate.
        let nested = join(ts(false), Some(ts(true)));
        assert!(contains_lateral_table_source(&nested));
        assert!(!is_immediate_lateral_table_source(&nested));
        assert!(!contains_lateral_table_source(&join(
            ts(false),
            Some(ts(false))
        )));
        // A LATERAL inside a derived table's source.
        let derived = ast::ResultSetNode::TableSource(Box::new(ast::TableSource {
            source: join(ts(false), Some(ts(true))),
            as_name: ast::CIStr::default(),
            lateral: false,
            column_names: Vec::new(),
        }));
        assert!(contains_lateral_table_source(&derived));
        assert!(!is_immediate_lateral_table_source(&derived));
    }

    #[test]
    fn handle_col_helper_stack() {
        let mut h = HandleColHelper::default();
        h.push_map(None);
        h.push_map(Some(HashMap::new()));
        assert!(h.pop_map().is_some());
        assert!(h.pop_map().is_none());
        assert_eq!((h.stack_tail, h.id2_handle_map_stack.len()), (0, 0));
    }

    // ---- D09.4 part A unit tests (spec §6.3 & ruling R27 / #425) ----

    struct TestAcc;
    impl tidb_sessionctx::variable::session::GlobalVarAccessor for TestAcc {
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

    struct SingleTableIS(Arc<tidb_model::TableInfo>);
    impl crate::core::plan_cache_utils::InfoSchemaLookup for SingleTableIS {
        fn table_by_name(
            &self,
            schema: &CIStr,
            table: &CIStr,
        ) -> Result<Arc<tidb_model::TableInfo>, Error> {
            if schema.l == "test" && table.l == self.0.name.l {
                return Ok(Arc::clone(&self.0));
            }
            Err(
                tidb_infoschema::error::ErrTableNotExists.fast_gen_by_args(vec![
                    tidb_base::gofmt::Arg::from(schema.o.clone()),
                    tidb_base::gofmt::Arg::from(table.o.clone()),
                ]),
            )
        }
        fn table_by_id(&self, id: i64) -> Result<Option<Arc<tidb_model::TableInfo>>, Error> {
            Ok((self.0.id == id).then(|| Arc::clone(&self.0)))
        }
        fn schema_name_by_id(&self, id: i64) -> Option<CIStr> {
            (id == 1).then(|| CIStr::new("test"))
        }
        fn schema_meta_version(&self) -> i64 {
            0
        }
        fn snapshot(&self) -> Arc<dyn crate::core::plan_cache_utils::InfoSchemaLookup> {
            Arc::new(SingleTableIS(Arc::clone(&self.0)))
        }
    }

    fn make_test_table_t() -> Arc<tidb_model::TableInfo> {
        let col = |id: i64, offset: isize, name: &str| {
            let mut ft = FieldType::default();
            ft.set_type(tidb_base::mysql::TypeLong);
            ft.set_flen(11);
            ft.set_charset("binary");
            ft.set_collate("binary");
            Arc::new(ColumnInfo {
                id,
                name: CIStr::new(name),
                offset,
                field_type: ft,
                state: tidb_model::StatePublic,
                ..ColumnInfo::default()
            })
        };
        Arc::new(tidb_model::TableInfo {
            id: 100,
            name: CIStr::new("t"),
            columns: Some(vec![col(1, 0, "a"), col(2, 1, "b")]),
            state: tidb_model::StatePublic,
            ..tidb_model::TableInfo::default()
        })
    }

    fn parse_and_preprocess_t_opts(
        sql: &str,
        is: &crate::core::preprocess::InfoSchemaHandle,
        prepare: bool,
    ) -> (ast::Stmt, crate::core::resolve::ContextRef) {
        let mut stmt = tidb_parser::parse(sql, &tidb_parser::ParseOptions::default())
            .unwrap()
            .stmts
            .remove(0);
        let mut vars = tidb_sessionctx::variable::session::SessionVars::new(Box::new(TestAcc));
        vars.current_db = "test".to_owned();
        let mut node = crate::core::resolve::new_node_w(&mut stmt);
        let mut opts: Vec<crate::core::preprocess::PreprocessOpt> =
            vec![crate::core::preprocess::with_preprocessor_return(
                crate::core::preprocess::PreprocessorReturn {
                    info_schema: Some(is.clone()),
                    ..Default::default()
                },
            )];
        if prepare {
            opts.push(Box::new(crate::core::preprocess::in_prepare));
        }
        let (_, res) = crate::core::preprocess::preprocess(&mut vars, &mut node, opts);
        res.unwrap();
        let rctx = node.get_resolve_context();
        (stmt, rctx)
    }

    fn parse_and_preprocess_t(
        sql: &str,
        is: &crate::core::preprocess::InfoSchemaHandle,
    ) -> (ast::Stmt, crate::core::resolve::ContextRef) {
        parse_and_preprocess_t_opts(sql, is, false)
    }

    fn build_stmt_once(
        stmt: &ast::Stmt,
        sql: &str,
        rctx: &crate::core::resolve::ContextRef,
        is: &crate::core::preprocess::InfoSchemaHandle,
        sql_mode: i64,
        params: Vec<tidb_types::datum::Datum>,
        in_execute: bool,
    ) -> Result<String, Error> {
        use std::sync::atomic::Ordering;
        use tidb_base::errors::RedactLogDisable;
        use tidb_sessionctx::exprstatic as es;

        let mut vars = tidb_sessionctx::variable::session::SessionVars::new(Box::new(TestAcc));
        vars.current_db = "test".to_owned();
        vars.sql_mode = sql_mode;
        vars.state.plan_id.0.store(0, Ordering::SeqCst);
        vars.state.plan_column_id.0.store(0, Ordering::SeqCst);
        vars.stmt_ctx_mut().in_prepared_plan_building = in_execute;

        let mut builder = new_plan_builder(&[]);
        builder.init(&mut vars, Some(is.clone()), None);
        builder.raw_sql = sql.as_bytes();
        builder.resolve_ctx = Some(Arc::clone(rctx));

        let ev = es::new_eval_context(vec![
            es::with_type_flags(tidb_types::context::DefaultStmtFlags),
            es::with_sql_mode(SQLMode(sql_mode)),
            es::with_location(Some(tidb_base::gostd::time::utc())),
            es::with_current_db("test".to_owned()),
            es::with_param_list(&params),
        ]);
        let expr_ctx = es::new_expr_context(vec![
            es::with_eval_ctx(ev),
            es::with_charset("utf8mb4".to_owned(), "utf8mb4_bin".to_owned()),
            es::with_default_collation_for_utf8mb4("utf8mb4_bin".to_owned()),
        ]);
        let mut ctx = PlanCtx::new(&mut vars, expr_ctx);
        ctx.has_dirty_content = Some(Arc::new(|_| false));
        let root = builder.build(&mut ctx, stmt)?;
        // Summarize LogicalAggregation agg_funcs and group_by_items for deterministic assertions.
        fn find_agg_summary(ctx: &PlanCtx<'_>, p: PlanId) -> Option<String> {
            let node = ctx.arena.get(p);
            if node.kind() == crate::LogicalKind::Aggregation {
                let agg = node.as_any().downcast_ref::<LogicalAggregation>().unwrap();
                let ectx = ctx.eval_ctx();
                let aggs: Vec<String> = agg
                    .agg_funcs
                    .iter()
                    .map(|a| {
                        let args: Vec<String> = a
                            .base
                            .args
                            .iter()
                            .map(|e| {
                                String::from_utf8_lossy(
                                    &e.string_with_ctx(&*ectx, RedactLogDisable),
                                )
                                .into_owned()
                            })
                            .collect();
                        format!("{}({})", a.base.name, args.join(","))
                    })
                    .collect();
                let gby: Vec<String> = agg
                    .group_by_items
                    .iter()
                    .map(|e| {
                        String::from_utf8_lossy(&e.string_with_ctx(&*ectx, RedactLogDisable))
                            .into_owned()
                    })
                    .collect();
                return Some(format!("aggs=[{}] gby=[{}]", aggs.join(";"), gby.join(",")));
            }
            node.children()
                .iter()
                .find_map(|&c| find_agg_summary(ctx, c))
        }
        Ok(find_agg_summary(&ctx, root).unwrap_or_default())
    }

    #[test]
    fn agg_col_replacements_having_alias_and_nested() {
        let is = crate::core::preprocess::InfoSchemaHandle(Arc::new(SingleTableIS(
            make_test_table_t(),
        )) as _);
        let sql1 = "SELECT a + 1 AS x FROM t HAVING SUM(x) < 0";
        let (stmt1, rctx1) = parse_and_preprocess_t(sql1, &is);
        let s1 = build_stmt_once(&stmt1, sql1, &rctx1, &is, 0, vec![], false).unwrap();
        assert!(
            s1.contains("sum(plus(test.t.a, 1))"),
            "expected alias x rewritten to a + 1, got {s1}"
        );

        // Nested expression inside SUM(x + 2): x is rewritten once, inner column a is not re-replaced.
        let sql2 = "SELECT a + 1 AS x FROM t HAVING SUM(x + 2) < 0";
        let (stmt2, rctx2) = parse_and_preprocess_t(sql2, &is);
        let s2 = build_stmt_once(&stmt2, sql2, &rctx2, &is, 0, vec![], false).unwrap();
        assert!(
            s2.contains("sum(plus(plus(test.t.a, 1), 2))"),
            "expected nested alias x rewritten cleanly, got {s2}"
        );
    }

    #[test]
    fn prepared_repeated_execute_group_by_alias_and_position_idempotent() {
        let is = crate::core::preprocess::InfoSchemaHandle(Arc::new(SingleTableIS(
            make_test_table_t(),
        )) as _);
        for sql in [
            "SELECT a + 1 AS x FROM t GROUP BY x",
            "SELECT a + 1 AS x FROM t GROUP BY 1",
        ] {
            let (stmt, rctx) = parse_and_preprocess_t(sql, &is);
            let run1 = build_stmt_once(
                &stmt,
                sql,
                &rctx,
                &is,
                tidb_base::mysql::ModeOnlyFullGroupBy.0,
                vec![],
                true,
            )
            .unwrap();
            let run2 = build_stmt_once(
                &stmt,
                sql,
                &rctx,
                &is,
                tidb_base::mysql::ModeOnlyFullGroupBy.0,
                vec![],
                true,
            )
            .unwrap();
            assert_eq!(run1, run2, "repeated EXECUTE must be idempotent for {sql}");
            assert!(
                run1.contains("gby=[plus(test.t.a, 1)]"),
                "unexpected GROUP BY plan: {run1}"
            );
        }
    }

    #[test]
    fn prepared_repeated_execute_having_agg_alias_with_shadowed_col_idempotent() {
        let is = crate::core::preprocess::InfoSchemaHandle(Arc::new(SingleTableIS(
            make_test_table_t(),
        )) as _);
        // sql_mode = '' with shadowed table column `a`: `x` expands to `a + 1`, where `a`
        // resolves to table column `t.a` (not alias `a + 100`) on every EXECUTE.
        let sql1 = "SELECT a + 1 AS x, a + 100 AS a FROM t HAVING SUM(x) = 5";
        let (stmt1, rctx1) = parse_and_preprocess_t(sql1, &is);
        let r1a = build_stmt_once(&stmt1, sql1, &rctx1, &is, 0, vec![], true).unwrap();
        let r1b = build_stmt_once(&stmt1, sql1, &rctx1, &is, 0, vec![], true).unwrap();
        assert_eq!(r1a, r1b);
        assert!(r1a.contains("sum(plus(test.t.a, 1))"), "got {r1a}");

        // Default ONLY_FULL_GROUP_BY with WHERE a = 1 (single-value column).
        let sql2 = "SELECT a + 1 AS x, a + 100 AS a FROM t WHERE a = 1 HAVING SUM(x) = 5";
        let (stmt2, rctx2) = parse_and_preprocess_t(sql2, &is);
        let r2a = build_stmt_once(
            &stmt2,
            sql2,
            &rctx2,
            &is,
            tidb_base::mysql::ModeOnlyFullGroupBy.0,
            vec![],
            true,
        )
        .unwrap();
        let r2b = build_stmt_once(
            &stmt2,
            sql2,
            &rctx2,
            &is,
            tidb_base::mysql::ModeOnlyFullGroupBy.0,
            vec![],
            true,
        )
        .unwrap();
        assert_eq!(r2a, r2b);
        assert!(r2a.contains("sum(plus(test.t.a, 1))"), "got {r2a}");

        // R27 (#437): Go TiDB v8.5.8 fails with ERROR 1055 from the second EXECUTE onward
        // because resolving `x` inside `SUM(x)` shares the SELECT field's AST node and mutates
        // it in place. tidb-rs keeps the AST immutable so every build succeeds identically.
        let sql3 = "SELECT a+1 AS x FROM t GROUP BY a+1 HAVING SUM(x) > 0";
        let (stmt3, rctx3) = parse_and_preprocess_t(sql3, &is);
        let r3a = build_stmt_once(
            &stmt3,
            sql3,
            &rctx3,
            &is,
            tidb_base::mysql::ModeOnlyFullGroupBy.0,
            vec![],
            true,
        )
        .unwrap();
        let r3b = build_stmt_once(
            &stmt3,
            sql3,
            &rctx3,
            &is,
            tidb_base::mysql::ModeOnlyFullGroupBy.0,
            vec![],
            true,
        )
        .unwrap();
        assert_eq!(r3a, r3b);
        assert!(r3a.contains("sum(plus(test.t.a, 1))"), "got {r3a}");
        assert!(r3a.contains("gby=[plus(test.t.a, 1)]"), "got {r3a}");
    }

    /// Ruling R27 (#425, D09.4 spec §8 item 7 & §9.1 item 3, owner decision 2026-11-26 option A):
    /// `PREPARE s FROM 'SELECT ? AS z FROM t GROUP BY 1'` with plan cache OFF succeeds on
    /// repeated EXECUTE for both `@p = 1` and `@p = 99` (Go v8.5.8 fails with error 1105 on 99).
    #[test]
    fn prepared_group_by_position_pointing_to_param_marker() {
        let is = crate::core::preprocess::InfoSchemaHandle(Arc::new(SingleTableIS(
            make_test_table_t(),
        )) as _);
        let sql = "SELECT ? AS z FROM t GROUP BY 1";
        let (stmt, rctx) = parse_and_preprocess_t_opts(sql, &is, true);
        let mode = tidb_base::mysql::ModeOnlyFullGroupBy.0;
        let run1 = build_stmt_once(
            &stmt,
            sql,
            &rctx,
            &is,
            mode,
            vec![tidb_types::datum::new_int_datum(1)],
            true,
        )
        .expect("EXECUTE with @p = 1 must succeed");
        let run2 = build_stmt_once(
            &stmt,
            sql,
            &rctx,
            &is,
            mode,
            vec![tidb_types::datum::new_int_datum(99)],
            true,
        )
        .expect("EXECUTE with @p = 99 must succeed under R27 (#425)");
        assert!(run1.contains("gby=[1]"), "expected gby=[1], got {run1}");
        assert!(run2.contains("gby=[99]"), "expected gby=[99], got {run2}");
    }

    #[test]
    fn defer_guard_restores_check_col_priv_on_error() {
        use tidb_sessionctx::exprstatic as es;

        let is = crate::core::preprocess::InfoSchemaHandle(Arc::new(SingleTableIS(
            make_test_table_t(),
        )) as _);
        for sql in [
            // Fails inside build_aggregation when rewriting unknown column `missing`.
            "SELECT SUM(missing) FROM t",
            // Fails inside resolve_gby_exprs on out-of-range position 9.
            "SELECT a FROM t GROUP BY 9",
            // Fails inside rewrite_gby_exprs on unknown column `missing`.
            "SELECT COUNT(*) FROM t GROUP BY missing",
            // Fails inside check_window_func_args (NTILE requires positive argument).
            "SELECT NTILE(0) OVER () FROM t",
            // Fails inside build_window_functions (unknown column in ORDER BY).
            "SELECT ROW_NUMBER() OVER (ORDER BY missing) FROM t",
        ] {
            let (stmt, rctx) = parse_and_preprocess_t(sql, &is);
            let mut vars = tidb_sessionctx::variable::session::SessionVars::new(Box::new(TestAcc));
            vars.current_db = "test".to_owned();
            vars.sql_mode = tidb_base::mysql::ModeOnlyFullGroupBy.0;
            let mut builder = new_plan_builder(&[]);
            builder.init(&mut vars, Some(is.clone()), None);
            builder.raw_sql = sql.as_bytes();
            builder.resolve_ctx = Some(rctx);
            builder.check_col_priv = CheckSelectColumnPrivOption::ReportTableErrOption;

            let ev = es::new_eval_context(vec![
                es::with_type_flags(tidb_types::context::DefaultStmtFlags),
                es::with_sql_mode(SQLMode(tidb_base::mysql::ModeOnlyFullGroupBy.0)),
                es::with_location(Some(tidb_base::gostd::time::utc())),
                es::with_current_db("test".to_owned()),
            ]);
            let expr_ctx = es::new_expr_context(vec![
                es::with_eval_ctx(ev),
                es::with_charset("utf8mb4".to_owned(), "utf8mb4_bin".to_owned()),
                es::with_default_collation_for_utf8mb4("utf8mb4_bin".to_owned()),
            ]);
            let mut ctx = PlanCtx::new(&mut vars, expr_ctx);
            ctx.has_dirty_content = Some(Arc::new(|_| false));
            assert!(
                builder.build(&mut ctx, &stmt).is_err(),
                "expected error for {sql}"
            );
            assert_eq!(
                builder.check_col_priv,
                CheckSelectColumnPrivOption::ReportTableErrOption,
                "check_col_priv must be restored on error for {sql}"
            );
        }
    }

    #[test]
    fn extract_agg_funcs_in_exprs_and_by_items() {
        let stmt = tidb_parser::parse(
            "SELECT SUM(a) + COUNT(b) FROM t ORDER BY MAX(a), MIN(b) DESC",
            &tidb_parser::ParseOptions::default(),
        )
        .unwrap()
        .stmts
        .remove(0);
        let ast::Stmt::Select(sel) = stmt else {
            panic!("expected SELECT");
        };
        let b = new_plan_builder(&[]);
        let exprs: Vec<Expr> = sel
            .fields
            .fields
            .into_iter()
            .filter_map(|f| f.expr)
            .collect();
        let (aggs, mapper) = b.extract_agg_funcs_in_exprs(&exprs);
        assert_eq!(aggs.len(), 2);
        assert_eq!(mapper.len(), 2);
        let by_items = &sel.order_by.as_ref().unwrap().items;
        let by_aggs = b.extract_agg_funcs_in_by_items(by_items);
        assert_eq!(by_aggs.len(), 2);
    }

    #[test]
    fn logical_aggregation_extract_correlated_cols_unit() {
        use tidb_expression::{
            CorrelatedColumn,
            aggregation::{AggFuncDesc, BaseFuncDesc},
        };
        use tidb_sessionctx::exprstatic as es;

        let mut vars = tidb_sessionctx::variable::session::SessionVars::new(Box::new(TestAcc));
        let expr_ctx = es::new_expr_context(vec![
            es::with_eval_ctx(es::new_eval_context(vec![])),
            es::with_charset("utf8mb4".to_owned(), "utf8mb4_bin".to_owned()),
            es::with_default_collation_for_utf8mb4("utf8mb4_bin".to_owned()),
        ]);
        let mut ctx = PlanCtx::new(&mut vars, expr_ctx);
        let mk_cor = |uid: i64| {
            PExpr::CorrelatedColumn(CorrelatedColumn::new(Column {
                unique_id: uid,
                ..Column::default()
            }))
            .into_ref()
        };
        let mut agg_desc = AggFuncDesc::from_base(
            BaseFuncDesc::from_parts(
                "sum".to_owned(),
                vec![mk_cor(20)],
                Some(Arc::new(FieldType::default())),
            ),
            false,
        );
        agg_desc.order_by_items.push(ByItems {
            expr: mk_cor(30),
            desc: false,
        });
        let agg = LogicalAggregation::init(vec![agg_desc], vec![mk_cor(10)], &mut ctx, 0);
        let uids: Vec<i64> = agg
            .extract_correlated_cols()
            .iter()
            .map(|c| c.column.unique_id)
            .collect();
        assert_eq!(uids, vec![10, 20, 30]);
    }

    /// Ruling R28 (#413, D09.4 spec §7 item 7 & §9.1 item 2, owner decision 2026-11-26):
    /// A compound decimal expression in a window RANGE INTERVAL bound (e.g. `INTERVAL 1.0+0.5 DAY`)
    /// R28 (#413): For compound decimal `INTERVAL` bounds (e.g. `INTERVAL 1.0+0.5 DAY`), tidb-rs
    /// derives `Constant.ret_type` from the evaluated `Datum` (`TypeNewDecimal` / `ETDecimal`),
    /// matching literal `INTERVAL 1.5 DAY` and `DATE_SUB` (2 days) rather than Go's `TypeUnspecified`
    /// (`ETString` -> `SubDateDatetimeString`, which truncates `"1.5"` to 1 day). Neither
    /// `SubDateDatetimeString` nor `SubDateDatetimeDecimal` is in the TiFlash allowlist, so Go does
    /// not push these windows down either. All non-ruled shapes (`1+1 PRECEDING`, `INTERVAL 1+1 DAY`,
    /// `INTERVAL (1.5) DAY`, prepared `INTERVAL ? DAY` with `1.5`) keep Go's zero `FieldType`.
    #[test]
    fn window_range_compound_decimal_interval_uses_decimal_date_func() {
        use tidb_expression::eval::{ArgsFallback, BuiltinFunc, SigDesc, SigDrivers};
        use tidb_expression::scalar_function::ScalarFunction;
        use tidb_sessionctx::exprstatic as es;

        let make_expr_ctx = |params: Vec<tidb_types::datum::Datum>| {
            let mut opts = vec![
                es::with_type_flags(tidb_types::context::DefaultStmtFlags),
                es::with_location(Some(tidb_base::gostd::time::utc())),
                es::with_current_db("test".to_owned()),
            ];
            if !params.is_empty() {
                opts.push(es::with_param_list(&params));
            }
            let ev = es::new_eval_context(opts);
            es::new_expr_context(vec![
                es::with_eval_ctx(ev),
                es::with_charset("utf8mb4".to_owned(), "utf8mb4_bin".to_owned()),
                es::with_default_collation_for_utf8mb4("utf8mb4_bin".to_owned()),
            ])
        };
        let expr_ctx = make_expr_ctx(vec![]);

        let extract_start_bound = |sql: &str| -> (ast::Expr, bool) {
            let stmt = tidb_parser::parse(sql, &tidb_parser::ParseOptions::default())
                .unwrap()
                .stmts
                .remove(0);
            let ast::Stmt::Select(mut sel) = stmt else {
                panic!("expected SELECT");
            };
            let Some(ast::Expr::Window(wf)) = sel.fields.fields.remove(0).expr else {
                panic!("expected window function");
            };
            let start = wf.spec.frame.unwrap().extent.start;
            (
                start.expr.unwrap(),
                start.unit != ast::TimeUnitType::Invalid,
            )
        };

        // Verify Go's zero-value FieldType evaluates as ETString (field_type.go:429-453), so Go
        // selects SubDateDatetimeString rather than SubDateDatetimeInt.
        let go_zero_ft = FieldType::default();
        assert_eq!(go_zero_ft.get_type(), tidb_base::mysql::TypeUnspecified);
        assert_eq!(go_zero_ft.eval_type(), tidb_parser::types::ETString);

        let (compound_expr, compound_is_iv) = extract_start_bound(
            "SELECT SUM(a) OVER (ORDER BY d RANGE BETWEEN INTERVAL 1.0+0.5 DAY PRECEDING AND CURRENT ROW) FROM t",
        );
        let (literal_expr, literal_is_iv) = extract_start_bound(
            "SELECT SUM(a) OVER (ORDER BY d RANGE BETWEEN INTERVAL 1.5 DAY PRECEDING AND CURRENT ROW) FROM t",
        );
        assert!(compound_is_iv && literal_is_iv);

        let compound_const =
            eval_window_range_bound_constant(&*expr_ctx, None, &compound_expr, "", false, true)
                .unwrap();
        let literal_const =
            eval_window_range_bound_constant(&*expr_ctx, None, &literal_expr, "", false, true)
                .unwrap();

        assert_eq!(
            compound_const.ret_type.get_type(),
            tidb_base::mysql::TypeNewDecimal
        );
        assert_eq!(
            compound_const.ret_type.eval_type(),
            tidb_parser::types::ETDecimal
        );
        assert_eq!(
            compound_const.ret_type.get_type(),
            literal_const.ret_type.get_type()
        );
        assert_eq!(
            compound_const.value.to_string().unwrap(),
            literal_const.value.to_string().unwrap()
        );

        // Non-ruled shapes MUST keep Go's zero-value FieldType (TypeUnspecified / ETString):
        // (a) compound integer INTERVAL (`INTERVAL 1+1 DAY`), (b) parenthesized literal
        // (`INTERVAL (1.5) DAY`), (c) non-INTERVAL numeric RANGE (`1+1` or `?` with is_interval=false),
        // and (d) prepared `INTERVAL ? DAY` with Decimal(1.5).
        for (label, sql) in [
            (
                "compound integer INTERVAL 1+1 DAY",
                "SELECT SUM(a) OVER (ORDER BY d RANGE BETWEEN INTERVAL 1+1 DAY PRECEDING AND CURRENT ROW) FROM t",
            ),
            (
                "parenthesized literal INTERVAL (1.5) DAY",
                "SELECT SUM(a) OVER (ORDER BY d RANGE BETWEEN INTERVAL (1.5) DAY PRECEDING AND CURRENT ROW) FROM t",
            ),
        ] {
            let (expr, is_iv) = extract_start_bound(sql);
            assert!(is_iv);
            let c = eval_window_range_bound_constant(&*expr_ctx, None, &expr, "", false, is_iv)
                .unwrap();
            assert_eq!(
                c.ret_type.get_type(),
                tidb_base::mysql::TypeUnspecified,
                "{label} must keep Go zero FieldType"
            );
            assert_eq!(
                c.ret_type.eval_type(),
                tidb_parser::types::ETString,
                "{label} must keep ETString"
            );
        }

        // Non-INTERVAL numeric RANGE bound (e.g. `1+1` or `1.0+0.5` with is_interval = false,
        // and SQL `RANGE BETWEEN ? PRECEDING`) keeps Go's zero FieldType.
        let non_interval_const =
            eval_window_range_bound_constant(&*expr_ctx, None, &compound_expr, "", false, false)
                .unwrap();
        assert_eq!(
            non_interval_const.ret_type.get_type(),
            tidb_base::mysql::TypeUnspecified,
            "non-INTERVAL numeric RANGE bound must keep Go zero FieldType"
        );
        let (range_param_expr, range_param_is_iv) = extract_start_bound(
            "SELECT SUM(a) OVER (ORDER BY a RANGE BETWEEN ? PRECEDING AND CURRENT ROW) FROM t",
        );
        assert!(!range_param_is_iv);
        let mut dec_0_3 = tidb_types::MyDecimal::default();
        dec_0_3.from_string(b"0.3").unwrap();
        let range_param_ctx = make_expr_ctx(vec![tidb_types::datum::new_decimal_datum(dec_0_3)]);
        let range_param_const = eval_window_range_bound_constant(
            &*range_param_ctx,
            None,
            &range_param_expr,
            "",
            false,
            false,
        )
        .unwrap();
        assert_eq!(
            range_param_const.ret_type.get_type(),
            tidb_base::mysql::TypeUnspecified,
            "RANGE BETWEEN ? PRECEDING must keep Go zero FieldType"
        );

        // Prepared `INTERVAL ? DAY` with bound Decimal(1.5) also stays outside R28 (zero FieldType).
        let (param_expr, param_is_iv) = extract_start_bound(
            "SELECT SUM(a) OVER (ORDER BY d RANGE BETWEEN INTERVAL ? DAY PRECEDING AND CURRENT ROW) FROM t",
        );
        assert!(param_is_iv);
        let mut dec_1_5 = tidb_types::MyDecimal::default();
        dec_1_5.from_string(b"1.5").unwrap();
        let param_ctx = make_expr_ctx(vec![tidb_types::datum::new_decimal_datum(dec_1_5)]);
        let param_const =
            eval_window_range_bound_constant(&*param_ctx, None, &param_expr, "", false, true)
                .unwrap();
        assert_eq!(
            param_const.ret_type.get_type(),
            tidb_base::mysql::TypeUnspecified,
            "INTERVAL ? DAY must keep Go zero FieldType"
        );
        assert_eq!(
            param_const.ret_type.eval_type(),
            tidb_parser::types::ETString
        );

        // Verify neither Go's SubDateDatetimeString nor tidb-rs's SubDateDatetimeDecimal is in the
        // TiFlash pushdown allowlist (infer_pushdown.go:356-364), so R28 has no TiFlash pushdown cost.
        static SIG_SUB_STR: SigDesc = SigDesc {
            name: "builtinSubDateDatetimeStringSig",
            pb_code: tipb::ScalarFuncSig::SubDateDatetimeString as i32,
            vectorized: false,
            drivers: SigDrivers::None,
            args_fallback: ArgsFallback::None,
        };
        static SIG_SUB_DEC: SigDesc = SigDesc {
            name: "builtinSubDateDatetimeDecimalSig",
            pb_code: tipb::ScalarFuncSig::SubDateDatetimeDecimal as i32,
            vectorized: false,
            drivers: SigDrivers::None,
            args_fallback: ArgsFallback::None,
        };
        let dt_ft = new_field_type(tidb_base::mysql::TypeDatetime);
        let sf_str = ScalarFunction::new(
            tidb_parser::ast::funcs::DateSub,
            dt_ft.clone(),
            BuiltinFunc::new(&SIG_SUB_STR, vec![], dt_ft.clone(), "binary", "binary"),
        );
        let sf_dec = ScalarFunction::new(
            tidb_parser::ast::funcs::DateSub,
            dt_ft.clone(),
            BuiltinFunc::new(&SIG_SUB_DEC, vec![], dt_ft, "binary", "binary"),
        );
        let ectx = expr_ctx.get_eval_ctx();
        assert!(!tidb_expr_pushdown::scalar_expr_supported_by_flash(
            &*ectx, &sf_str
        ));
        assert!(!tidb_expr_pushdown::scalar_expr_supported_by_flash(
            &*ectx, &sf_dec
        ));

        // Verify full plan building now builds the plan, including the DateSub of the bound (the
        // DATE_ADD / DATE_SUB function class, D08.7, previously blocked here).
        let mut dt_col_ft = FieldType::default();
        dt_col_ft.set_type(tidb_base::mysql::TypeDatetime);
        dt_col_ft.set_charset("binary");
        dt_col_ft.set_collate("binary");
        let mut tbl = (*make_test_table_t()).clone();
        tbl.columns.as_mut().unwrap().push(Arc::new(ColumnInfo {
            id: 3,
            name: CIStr::new("d"),
            offset: 2,
            field_type: dt_col_ft,
            state: tidb_model::StatePublic,
            ..ColumnInfo::default()
        }));
        let is =
            crate::core::preprocess::InfoSchemaHandle(Arc::new(SingleTableIS(Arc::new(tbl))) as _);
        let sql = "SELECT SUM(a) OVER (ORDER BY d RANGE BETWEEN INTERVAL 1.0+0.5 DAY PRECEDING AND CURRENT ROW) FROM t";
        let (stmt, rctx) = parse_and_preprocess_t(sql, &is);
        build_stmt_once(&stmt, sql, &rctx, &is, 0, vec![], false).unwrap();

        // Verify system-variable INTERVAL RANGE bound evaluates cleanly when SessionVars is
        // provided, and returns a non-constant error (no panic) when SessionVars is absent.
        let (var_bound_expr, var_is_iv) = extract_start_bound(
            "SELECT SUM(a) OVER (ORDER BY d RANGE BETWEEN INTERVAL @@div_precision_increment DAY PRECEDING AND CURRENT ROW) FROM t",
        );
        assert!(var_is_iv);
        let mut vars = tidb_sessionctx::variable::session::SessionVars::new(Box::new(TestAcc));
        vars.set_system_var("div_precision_increment", "6").unwrap();
        let var_const = eval_window_range_bound_constant(
            &*expr_ctx,
            Some(&mut vars),
            &var_bound_expr,
            "",
            false,
            var_is_iv,
        )
        .unwrap();
        assert_eq!(var_const.value.get_int64(), 6);
        assert!(
            eval_window_range_bound_constant(
                &*expr_ctx,
                None,
                &var_bound_expr,
                "",
                false,
                var_is_iv,
            )
            .is_err()
        );
    }

    /// Emulation of Go's shared `*FieldType` mutation (`M-FT`, #402): `first_value` / `last_value` /
    /// `nth_value` strip `NotNullFlag` from the source column in `LogicalWindow.schema` and
    /// descendants down to `DataSource` (without mutating `TableInfo`), and that persists across
    /// `ColumnPruner` and `ProjectionEliminator`. Other window functions (e.g. `max`, `lead`) do not.
    #[test]
    fn window_first_last_nth_value_clears_schema_source_col_not_null() {
        use tidb_sessionctx::exprstatic as es;

        let make_nn_table = || {
            let mut ft = FieldType::default();
            ft.set_type(tidb_base::mysql::TypeLong);
            ft.set_flen(11);
            ft.add_flag(NotNullFlag);
            ft.set_charset("binary");
            ft.set_collate("binary");
            Arc::new(tidb_model::TableInfo {
                id: 100,
                name: CIStr::new("t"),
                columns: Some(vec![
                    Arc::new(ColumnInfo {
                        id: 1,
                        name: CIStr::new("a"),
                        offset: 0,
                        field_type: ft.clone(),
                        state: tidb_model::StatePublic,
                        ..ColumnInfo::default()
                    }),
                    Arc::new(ColumnInfo {
                        id: 2,
                        name: CIStr::new("b"),
                        offset: 1,
                        field_type: ft,
                        state: tidb_model::StatePublic,
                        ..ColumnInfo::default()
                    }),
                ]),
                state: tidb_model::StatePublic,
                ..tidb_model::TableInfo::default()
            })
        };

        let check = |sql: &str, expect_a_not_null: bool| {
            let tbl = make_nn_table();
            let is = crate::core::preprocess::InfoSchemaHandle(Arc::new(SingleTableIS(Arc::clone(
                &tbl,
            ))) as _);
            let (stmt, rctx) = parse_and_preprocess_t(sql, &is);
            let mut vars = tidb_sessionctx::variable::session::SessionVars::new(Box::new(TestAcc));
            vars.current_db = "test".to_owned();
            let mut builder = new_plan_builder(&[]);
            builder.init(&mut vars, Some(is), None);
            builder.raw_sql = sql.as_bytes();
            builder.resolve_ctx = Some(rctx);
            let ev = es::new_eval_context(vec![
                es::with_type_flags(tidb_types::context::DefaultStmtFlags),
                es::with_location(Some(tidb_base::gostd::time::utc())),
                es::with_current_db("test".to_owned()),
            ]);
            let expr_ctx = es::new_expr_context(vec![
                es::with_eval_ctx(ev),
                es::with_charset("utf8mb4".to_owned(), "utf8mb4_bin".to_owned()),
                es::with_default_collation_for_utf8mb4("utf8mb4_bin".to_owned()),
            ]);
            let mut ctx = PlanCtx::new(&mut vars, expr_ctx);
            ctx.has_dirty_content = Some(Arc::new(|_| false));
            let root = builder.build(&mut ctx, &stmt).unwrap();

            // TableInfo must never be mutated.
            assert!(has_not_null_flag(
                tbl.columns.as_ref().unwrap()[0].field_type.get_flag()
            ));

            // Check DataSource and LogicalWindow schemas before optimization.
            let mut stack = vec![root];
            let mut saw_win = false;
            let mut saw_ds = false;
            while let Some(id) = stack.pop() {
                let node = ctx.arena.get(id);
                stack.extend(node.children().iter().copied());
                if matches!(
                    node.kind(),
                    crate::LogicalKind::Window | crate::LogicalKind::DataSource
                ) {
                    if node.kind() == crate::LogicalKind::Window {
                        saw_win = true;
                    } else {
                        saw_ds = true;
                    }
                    let a_col = node
                        .schema(&ctx.arena)
                        .columns
                        .iter()
                        .find(|c| c.orig_name.ends_with(".a"))
                        .expect("column a in schema");
                    assert_eq!(
                        has_not_null_flag(a_col.ret_type.get_flag()),
                        expect_a_not_null,
                        "before opt ({:?}) for {sql}",
                        node.kind()
                    );
                }
            }
            assert!(saw_win && saw_ds);

            // Check after ColumnPruner + ProjectionEliminator.
            use crate::base::LogicalOptRule;
            let opt = crate::util::optimizetrace::default_logical_optimize_option();
            let used = ctx.arena.get(root).schema(&ctx.arena).columns.to_vec();
            let pruned = crate::base::prune_columns(&mut ctx, root, used, &opt).unwrap();
            let (elim, _) = crate::core::rule_eliminate_projection::ProjectionEliminator
                .optimize(&mut ctx, pruned, &opt)
                .unwrap();
            let a_col = ctx
                .arena
                .get(elim)
                .schema(&ctx.arena)
                .columns
                .iter()
                .find(|c| c.orig_name.ends_with(".a"))
                .expect("column a in final schema");
            assert_eq!(
                has_not_null_flag(a_col.ret_type.get_flag()),
                expect_a_not_null,
                "after prune+elim for {sql}"
            );
        };

        check("SELECT a, FIRST_VALUE(a) OVER (ORDER BY b) FROM t", false);
        check("SELECT a, LAST_VALUE(a) OVER (ORDER BY b) FROM t", false);
        check("SELECT a, NTH_VALUE(a, 1) OVER (ORDER BY b) FROM t", false);
        check("SELECT a, MAX(a) OVER (ORDER BY b) FROM t", true);
        check("SELECT a, LEAD(a, 1) OVER (ORDER BY b) FROM t", true);

        // Cross-group ordering (#402): LEAD's group is built before FIRST_VALUE's group,
        // so stripping NotNullFlag during check_window_func_args makes the LEAD output nullable.
        let tbl = make_nn_table();
        let is = crate::core::preprocess::InfoSchemaHandle(Arc::new(SingleTableIS(tbl)) as _);
        let sql = "SELECT LEAD(a, 1, 0) OVER (ORDER BY a), FIRST_VALUE(a) OVER (ORDER BY b) FROM t";
        let (stmt, rctx) = parse_and_preprocess_t(sql, &is);
        let mut vars = tidb_sessionctx::variable::session::SessionVars::new(Box::new(TestAcc));
        vars.current_db = "test".to_owned();
        let mut builder = new_plan_builder(&[]);
        builder.init(&mut vars, Some(is), None);
        builder.raw_sql = sql.as_bytes();
        builder.resolve_ctx = Some(rctx);
        let ev = es::new_eval_context(vec![
            es::with_type_flags(tidb_types::context::DefaultStmtFlags),
            es::with_location(Some(tidb_base::gostd::time::utc())),
            es::with_current_db("test".to_owned()),
        ]);
        let expr_ctx = es::new_expr_context(vec![
            es::with_eval_ctx(ev),
            es::with_charset("utf8mb4".to_owned(), "utf8mb4_bin".to_owned()),
            es::with_default_collation_for_utf8mb4("utf8mb4_bin".to_owned()),
        ]);
        let mut ctx = PlanCtx::new(&mut vars, expr_ctx);
        ctx.has_dirty_content = Some(Arc::new(|_| false));
        let root = builder.build(&mut ctx, &stmt).unwrap();
        let out_cols = &ctx.arena.get(root).schema(&ctx.arena).columns;
        assert_eq!(out_cols.len(), 2);
        assert!(
            !has_not_null_flag(out_cols[0].ret_type.get_flag()),
            "LEAD output column must be nullable because FIRST_VALUE cleared NotNullFlag in check_window_func_args"
        );
        assert!(
            !has_not_null_flag(out_cols[1].ret_type.get_flag()),
            "FIRST_VALUE output column must be nullable"
        );
    }

    #[test]
    fn prepared_repeated_execute_named_window_idempotent() {
        let is = crate::core::preprocess::InfoSchemaHandle(Arc::new(SingleTableIS(
            make_test_table_t(),
        )) as _);
        for sql in [
            "SELECT SUM(a) OVER (w ORDER BY b) FROM t WINDOW w AS (PARTITION BY a)",
            "SELECT ROW_NUMBER() OVER w, SUM(a) OVER (w1 ROWS 1 PRECEDING) FROM t WINDOW w AS (PARTITION BY a ORDER BY b), w1 AS (w)",
        ] {
            let (stmt, rctx) = parse_and_preprocess_t(sql, &is);
            let run = || {
                let mut vars =
                    tidb_sessionctx::variable::session::SessionVars::new(Box::new(TestAcc));
                vars.current_db = "test".to_owned();
                vars.sql_mode = tidb_base::mysql::ModeOnlyFullGroupBy.0;
                vars.state
                    .plan_id
                    .0
                    .store(0, std::sync::atomic::Ordering::SeqCst);
                vars.state
                    .plan_column_id
                    .0
                    .store(0, std::sync::atomic::Ordering::SeqCst);
                vars.stmt_ctx_mut().in_prepared_plan_building = true;
                let mut builder = new_plan_builder(&[]);
                builder.init(&mut vars, Some(is.clone()), None);
                builder.raw_sql = sql.as_bytes();
                builder.resolve_ctx = Some(Arc::clone(&rctx));
                let ev = tidb_sessionctx::exprstatic::new_eval_context(vec![
                    tidb_sessionctx::exprstatic::with_type_flags(
                        tidb_types::context::DefaultStmtFlags,
                    ),
                    tidb_sessionctx::exprstatic::with_sql_mode(SQLMode(
                        tidb_base::mysql::ModeOnlyFullGroupBy.0,
                    )),
                    tidb_sessionctx::exprstatic::with_location(Some(tidb_base::gostd::time::utc())),
                    tidb_sessionctx::exprstatic::with_current_db("test".to_owned()),
                ]);
                let expr_ctx = tidb_sessionctx::exprstatic::new_expr_context(vec![
                    tidb_sessionctx::exprstatic::with_eval_ctx(ev),
                    tidb_sessionctx::exprstatic::with_charset(
                        "utf8mb4".to_owned(),
                        "utf8mb4_bin".to_owned(),
                    ),
                    tidb_sessionctx::exprstatic::with_default_collation_for_utf8mb4(
                        "utf8mb4_bin".to_owned(),
                    ),
                ]);
                let mut ctx = PlanCtx::new(&mut vars, expr_ctx);
                ctx.has_dirty_content = Some(Arc::new(|_| false));
                let root = builder.build(&mut ctx, &stmt).unwrap();
                let mut summary = Vec::new();
                let mut stack = vec![root];
                while let Some(id) = stack.pop() {
                    let node = ctx.arena.get(id);
                    summary.push((
                        node.tp().to_owned(),
                        node.id(),
                        node.schema(&ctx.arena).len(),
                    ));
                    stack.extend(node.children().iter().copied());
                }
                summary
            };
            assert_eq!(run(), run(), "repeated EXECUTE must be identical for {sql}");
        }
    }

    #[test]
    fn d096_subquery_expr_extractor_and_append_auxiliary_fields() {
        let is = crate::core::preprocess::InfoSchemaHandle(Arc::new(SingleTableIS(
            make_test_table_t(),
        )) as _);

        // 1. SubqueryExprExtractor covers Scalar, Exists, CompareSubquery, PatternIn(sel),
        // and recurses through PatternIn(list) without extracting the list itself.
        let extract_count = |sql: &str| -> usize {
            let (stmt, _) = parse_and_preprocess_t(sql, &is);
            let ast::Stmt::Select(sel) = stmt else {
                panic!("expected select");
            };
            let mut ex = SubqueryExprExtractor { exprs: Vec::new() };
            ex.walk(sel.fields.fields[0].expr.as_ref().unwrap());
            ex.exprs.len()
        };
        assert_eq!(extract_count("SELECT (SELECT 1)"), 1);
        assert_eq!(extract_count("SELECT EXISTS (SELECT 1)"), 1);
        assert_eq!(extract_count("SELECT a = ANY (SELECT 1) FROM t"), 1);
        assert_eq!(extract_count("SELECT a IN (SELECT 1) FROM t"), 1);
        assert_eq!(extract_count("SELECT a IN (1, 2) FROM t"), 0);
        assert_eq!(extract_count("SELECT a IN ((SELECT 1), 2) FROM t"), 1);

        // 2. PlanBuilder::append_auxiliary_fields_for_subqueries extracts correlated outer
        // columns, deduplicates unaliased fields, preserves aliased fields, and resolves
        // USING-join columns via full_schema/full_names.
        let run_append = |select_sql: &str, expr_sql: &str| -> Vec<(bool, String)> {
            let (stmt_base, rctx_base) = parse_and_preprocess_t(select_sql, &is);
            let (stmt_expr, _) = parse_and_preprocess_t(expr_sql, &is);
            let ast::Stmt::Select(sel_base) = &stmt_base else {
                panic!("expected select");
            };
            let ast::Stmt::Select(sel_expr) = &stmt_expr else {
                panic!("expected select");
            };
            let mut vars = tidb_sessionctx::variable::session::SessionVars::new(Box::new(TestAcc));
            vars.current_db = "test".to_owned();
            let mut builder = new_plan_builder(&[]);
            builder.init(&mut vars, Some(is.clone()), None);
            builder.raw_sql = select_sql.as_bytes();
            builder.resolve_ctx = Some(rctx_base);
            let ev = tidb_sessionctx::exprstatic::new_eval_context(vec![
                tidb_sessionctx::exprstatic::with_type_flags(tidb_types::context::DefaultStmtFlags),
                tidb_sessionctx::exprstatic::with_sql_mode(SQLMode(0)),
                tidb_sessionctx::exprstatic::with_location(Some(tidb_base::gostd::time::utc())),
                tidb_sessionctx::exprstatic::with_current_db("test".to_owned()),
            ]);
            let expr_ctx = tidb_sessionctx::exprstatic::new_expr_context(vec![
                tidb_sessionctx::exprstatic::with_eval_ctx(ev),
                tidb_sessionctx::exprstatic::with_charset(
                    "utf8mb4".to_owned(),
                    "utf8mb4_bin".to_owned(),
                ),
                tidb_sessionctx::exprstatic::with_default_collation_for_utf8mb4(
                    "utf8mb4_bin".to_owned(),
                ),
            ]);
            let mut ctx = PlanCtx::new(&mut vars, expr_ctx);
            ctx.has_dirty_content = Some(Arc::new(|_| false));
            let from = sel_base.from.as_ref().unwrap();
            let p = builder
                .build_result_set_node(&mut ctx, ResultSetRef::Join(&from.table_refs), false)
                .unwrap();
            let fields: Vec<SelectFieldW<'_>> = sel_base
                .fields
                .fields
                .iter()
                .map(|f| {
                    SelectFieldW::of_ast(
                        f,
                        select_sql.as_bytes(),
                        tidb_parser::gocharset::encoding::Encoding::UTF8,
                    )
                })
                .collect();
            let node = sel_expr.fields.fields[0].expr.as_ref().unwrap();
            let out = builder
                .append_auxiliary_fields_for_subqueries(&mut ctx, p, fields, &[node])
                .unwrap();
            out.into_iter()
                .map(|f| {
                    let col = match f.expr() {
                        Some(Expr::Column(c)) => c.name.l().to_owned(),
                        _ => String::new(),
                    };
                    (f.auxiliary, col)
                })
                .collect()
        };

        // Missing outer column `b` is appended as auxiliary for EXISTS / IN / CompareSubquery.
        for subq in [
            "SELECT EXISTS (SELECT 1 FROM t t2 WHERE t2.b = t.b)",
            "SELECT t.a IN (SELECT t2.a FROM t t2 WHERE t2.b = t.b)",
            "SELECT t.a = ANY (SELECT t2.a FROM t t2 WHERE t2.b = t.b)",
        ] {
            let res = run_append("SELECT a FROM t", subq);
            assert_eq!(
                res,
                vec![(false, "a".to_owned()), (true, "b".to_owned())],
                "subq={subq}"
            );
        }

        // Deduplicated when `b` is already an unaliased SELECT field.
        let res_dedup = run_append(
            "SELECT a, b FROM t",
            "SELECT EXISTS (SELECT 1 FROM t t2 WHERE t2.b = t.b)",
        );
        assert_eq!(
            res_dedup,
            vec![(false, "a".to_owned()), (false, "b".to_owned())]
        );

        // NOT deduplicated when `b` carries an alias (`b AS bx`), matching Go.
        let res_alias = run_append(
            "SELECT b AS bx FROM t",
            "SELECT EXISTS (SELECT 1 FROM t t2 WHERE t2.b = t.b)",
        );
        assert_eq!(
            res_alias,
            vec![(false, "b".to_owned()), (true, "b".to_owned())]
        );

        // USING join resolves qualified column via output schema and `find_column_name_by_unique_id`
        // resolves hidden right-side USING column via `full_schema` / `full_names`.
        let res_using = run_append(
            "SELECT t1.b FROM t t1 JOIN t t2 USING (a)",
            "SELECT EXISTS (SELECT 1 FROM t t3 WHERE t3.a = t1.a)",
        );
        assert_eq!(
            res_using,
            vec![(false, "b".to_owned()), (true, "a".to_owned())]
        );

        // Directly verify `find_column_name_by_unique_id` falls back to `full_schema` / `full_names`
        // for the hidden right-side USING column `t2.a`.
        {
            let sql = "SELECT t1.b FROM t t1 JOIN t t2 USING (a)";
            let (stmt_base, rctx_base) = parse_and_preprocess_t(sql, &is);
            let ast::Stmt::Select(sel_base) = &stmt_base else {
                panic!("expected select");
            };
            let mut vars = tidb_sessionctx::variable::session::SessionVars::new(Box::new(TestAcc));
            vars.current_db = "test".to_owned();
            let mut builder = new_plan_builder(&[]);
            builder.init(&mut vars, Some(is.clone()), None);
            builder.raw_sql = sql.as_bytes();
            builder.resolve_ctx = Some(rctx_base);
            let expr_ctx = tidb_sessionctx::exprstatic::new_expr_context(Vec::new());
            let mut ctx = PlanCtx::new(&mut vars, expr_ctx);
            ctx.has_dirty_content = Some(Arc::new(|_| false));
            let from = sel_base.from.as_ref().unwrap();
            let p = builder
                .build_result_set_node(&mut ctx, ResultSetRef::Join(&from.table_refs), false)
                .unwrap();
            let join = ctx.arena.downcast_ref::<LogicalJoin>(p).unwrap();
            let full_schema = join.full_schema.as_ref().expect("USING join full_schema");
            let t2_a_idx = join
                .full_names
                .iter()
                .position(|n| n.tbl_name.l == "t2" && n.col_name.l == "a")
                .expect("t2.a in full_names");
            let t2_a_uid = full_schema.columns[t2_a_idx].unique_id;
            let resolved =
                find_column_name_by_unique_id(&ctx.arena, p, t2_a_uid).expect("resolved t2.a");
            assert_eq!(resolved.table.l(), "t2");
            assert_eq!(resolved.name.l(), "a");
        }
    }
}
