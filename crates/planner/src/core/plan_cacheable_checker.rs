//! go-file: pkg/planner/core/plan_cacheable_checker.go
//!
//! The cacheability check of a prepared statement (block D13.1, the plan cache; the part that
//! prepared-statement planning needs, VS1-15). The check decides whether a statement's plan
//! may be cached and, when not, the reason that becomes the `skip prepared plan-cache: ...`
//! warning; nothing is cached on the new stack (the cache itself waits for the plan-cache
//! exception A3).
//!
//! Mapping:
//! - Go's `cacheableChecker` is an `ast.Visitor`; the Rust AST has no visitor yet (D02.2,
//!   the parser's AST walk), so [`Walker`] calls `enter` / `leave` in the order of Go's
//!   `Accept` methods for the nodes the checker looks at (the order decides which reason is
//!   reported first).
//! - Statements and expressions the Rust AST does not have (`Unported` nodes) cannot be
//!   checked: the result is `blocked-by:D02.2` (the parser's AST), never a guess.
//! - `infoschema.InfoSchema` is the narrow [`InfoSchemaLookup`] (see plan_cache_utils).
//! - The non-prepared plan cache checks (`NonPreparedPlanCacheableWithCtx` and its checker)
//!   use a dedicated read-only AST walker matching Go's `SelectStmt.Accept` / `TableName.Accept`
//!   traversal order and strict node allowlist (`specs/D13.1-plancache/non-prepared-spec.md`).

use std::sync::Arc;

use tidb_base::Error;
use tidb_base::blocked::blocked;
use tidb_expression::function_traits::UnCacheableFunctions;
use tidb_model::{TableInfo, TempTableNone};
use tidb_parser::ast::{
    self, Expr, Join, ResultSetNode, SelectStmt, SetOprNode, SetOprSelectList, SetOprStmt, Stmt,
    TableName,
};
use tidb_parser::model::CIStr as ModelCIStr;
use tidb_sessionctx::variable::session::SessionVars;

use crate::PhysicalPlanRef;
use crate::base::PhysicalKind;
use crate::core::plan_cache_utils::InfoSchemaLookup;
use crate::util::fixcontrol;

/// `h.HintIgnorePlanCache`.
#[allow(non_upper_case_globals)] // M-GONAME
pub const HintIgnorePlanCache: &str = "ignore_plan_cache";

/// IsASTCacheable checks whether the input ast(query) is cacheable.
/// Handle "ignore_plan_cache()" hint
/// If there are multiple hints, only one will take effect
///
/// `sctx` is the session's variables (Go's `base.PlanContext`, `M-CTX`); Go's tests pass a
/// nil context, which only `getMaxParamLimit` tolerates: the Rust callers always have one.
// go: IsASTCacheable L1 [M-CTX]
pub fn is_ast_cacheable(
    vars: &SessionVars,
    node: &Stmt,
    is: Option<&dyn InfoSchemaLookup>,
) -> Result<(bool, String), Error> {
    match node {
        Stmt::Select(_) | Stmt::SetOpr(_) => {}
        Stmt::Unported(n) if is_unported_dml(n.kind) => {
            // UPDATE / INSERT / DELETE are cacheable statements in Go; DML write path is D09.15
            // (the read-only node never prepares them on the new stack).
            return Err(blocked("D09.15", "DML statements in the Rust AST"));
        }
        _ => {
            return Ok((
                false,
                "not a SELECT/UPDATE/INSERT/DELETE/SET statement".to_owned(),
            ));
        }
    }
    let mut checker = CacheableChecker {
        sctx: vars,
        cacheable: true,
        schema: is,
        reason: String::new(),
        sum_in_list_len: 0,
        max_num_param: get_max_param_limit(Some(vars)),
        err: None,
    };
    Walker(&mut checker).stmt(node);
    if let Some(e) = checker.err {
        return Err(e);
    }
    Ok((checker.cacheable, checker.reason))
}

/// Whether an unported statement of the grammar is one of Go's cacheable DML kinds.
// glue: the kind names of the parser's unported productions (D02.2)
fn is_unported_dml(kind: &str) -> bool {
    ["Insert", "Replace", "Update", "Delete"]
        .iter()
        .any(|p| kind.starts_with(p))
}

/// cacheableChecker checks whether a query can be cached:
struct CacheableChecker<'a> {
    sctx: &'a SessionVars,
    cacheable: bool,
    schema: Option<&'a dyn InfoSchemaLookup>,
    /// reason why cannot use plan-cache
    reason: String,

    /// the accumulated number of elements in all in-lists
    sum_in_list_len: usize,
    max_num_param: usize,
    /// A boundary stub reached during the walk (stops it).
    err: Option<Error>,
}

/// The nodes the plan-cache visitors distinguish (Go type-switches on `ast.Node`).
#[derive(Clone, Copy)]
pub(crate) enum CNode<'n> {
    Select(&'n SelectStmt),
    PatternIn(&'n ast::PatternInExpr),
    Variable(&'n ast::VariableExpr),
    Subquery,
    FuncCall(&'n ast::FuncCallExpr),
    OrderBy(&'n [ast::ByItem]),
    GroupBy(&'n [ast::ByItem]),
    Limit(&'n ast::Limit),
    FrameBound(&'n ast::FrameBound),
    TableName(&'n TableName),
    ParamMarker(&'n ast::ParamMarkerExpr),
    Explain,
    Other,
}

/// Go's `ast.Visitor` for the plan-cache visitors over the Rust AST (see the module doc).
// glue: ast.Visitor (D02.2)
pub(crate) trait Visit {
    /// `Enter`: returns skipChildren.
    // glue: ast.Visitor
    fn enter(&mut self, n: CNode<'_>) -> bool;
    /// `Leave`: returns ok.
    // glue: ast.Visitor
    fn leave(&mut self, n: CNode<'_>) -> bool;
    /// A boundary stub reached during the walk (a node the Rust AST does not have).
    // glue: ast.Visitor
    fn fail(&mut self, e: Error);
}

impl Visit for CacheableChecker<'_> {
    // glue: ast.Visitor
    fn enter(&mut self, n: CNode<'_>) -> bool {
        CacheableChecker::enter(self, n)
    }
    // glue: ast.Visitor
    fn leave(&mut self, _: CNode<'_>) -> bool {
        CacheableChecker::leave(self)
    }
    // glue: ast.Visitor (a boundary stub reached during the walk)
    fn fail(&mut self, e: Error) {
        self.err = Some(e);
        self.cacheable = false;
    }
}

impl CacheableChecker<'_> {
    /// Enter implements Visitor interface. Returns skipChildren.
    // go: cacheableChecker.Enter L2 (DELETE / UPDATE / INSERT are not in the Rust AST)
    fn enter(&mut self, input: CNode<'_>) -> bool {
        match input {
            CNode::Select(node) => {
                for hints in &node.table_hints {
                    if hints.hint_name.l == crate::hint::HintIgnorePlanCache {
                        self.cacheable = false;
                        self.reason = "ignore plan cache by hint".to_owned();
                        return true;
                    }
                }
            }
            CNode::PatternIn(node) => {
                self.sum_in_list_len += node.list.len();
                if self.sum_in_list_len > self.max_num_param {
                    // to save memory
                    self.cacheable = false;
                    self.reason = "too many values in in-list".to_owned();
                    return true;
                }
            }
            CNode::Variable(_) => {
                self.cacheable = false;
                self.reason = "query has user-defined variables is un-cacheable".to_owned();
                return true;
            }
            CNode::Subquery => {
                if !self.sctx.enable_plan_cache_for_subquery {
                    self.cacheable = false;
                    self.reason = "query has sub-queries is un-cacheable".to_owned();
                    return true;
                }
                return false;
            }
            CNode::FuncCall(node) => {
                if UnCacheableFunctions.contains(&node.fn_name.l().as_str()) {
                    self.cacheable = false;
                    self.reason = format!("query has '{}' is un-cacheable", node.fn_name.l());
                    return true;
                }
            }
            CNode::OrderBy(items) => {
                for item in items {
                    if matches!(item.expr, Expr::ParamMarker(_)) {
                        self.cacheable = false;
                        self.reason = "query has 'order by ?' is un-cacheable".to_owned();
                        return true;
                    }
                }
            }
            CNode::GroupBy(items) => {
                for item in items {
                    if matches!(item.expr, Expr::ParamMarker(_)) {
                        self.cacheable = false;
                        self.reason = "query has 'group by ?' is un-cacheable".to_owned();
                        return true;
                    }
                }
            }
            CNode::Limit(node) => {
                // node.Count != nil: a LIMIT always has a count in the Rust AST.
                if matches!(node.count, Expr::ParamMarker(_))
                    && !self.sctx.enable_plan_cache_for_param_limit
                {
                    self.cacheable = false;
                    self.reason = "query has 'limit ?' is un-cacheable".to_owned();
                    return true;
                }
                if let Some(offset) = &node.offset
                    && matches!(offset, Expr::ParamMarker(_))
                    && !self.sctx.enable_plan_cache_for_param_limit
                {
                    self.cacheable = false;
                    self.reason = "query has 'limit ?, 10' is un-cacheable".to_owned();
                    return true;
                }
            }
            CNode::FrameBound(node) => {
                if matches!(node.expr, Some(Expr::ParamMarker(_))) {
                    self.cacheable = false;
                    self.reason =
                        "query has ? in window function frames is un-cacheable".to_owned();
                    return true;
                }
            }
            CNode::TableName(node) => {
                if let Some(schema) = self.schema {
                    match check_table_cacheable(self.sctx, schema, node, false) {
                        Ok((cacheable, reason)) => {
                            self.cacheable = cacheable;
                            self.reason = reason;
                        }
                        Err(e) => {
                            self.err = Some(e);
                            self.cacheable = false;
                        }
                    }
                    if !self.cacheable {
                        return true;
                    }
                }
            }
            CNode::ParamMarker(_) | CNode::Explain | CNode::Other => {}
        }
        false
    }

    /// Leave implements Visitor interface.
    // go: cacheableChecker.Leave L1
    fn leave(&mut self) -> bool {
        self.cacheable
    }
}

/// Calls `enter` / `leave` in the order of Go's `Accept` methods. Every method returns Go's
/// `ok`: false stops the walk.
pub(crate) struct Walker<'c, V: Visit>(pub(crate) &'c mut V);

impl<V: Visit> Walker<'_, V> {
    /// `n.Accept(v)` for a node: `enter`, the children unless skipped, `leave`.
    // glue: AST walk (Go Accept)
    fn node(&mut self, n: CNode<'_>, children: impl FnOnce(&mut Self) -> bool) -> bool {
        if self.0.enter(n) {
            return self.0.leave(n);
        }
        if !children(self) {
            return false;
        }
        self.0.leave(n)
    }

    /// A node of the Rust AST that stands for an unported DML/DDL/write-path production.
    // glue: AST walk (Unported nodes)
    fn unported(&mut self) -> bool {
        self.0.fail(blocked("D09.15", "a node not in the Rust AST"));
        false
    }

    // glue: AST walk (Go Accept)
    pub(crate) fn stmt(&mut self, s: &Stmt) -> bool {
        match s {
            Stmt::Select(sel) => self.select(sel),
            Stmt::SetOpr(set_opr) => self.set_opr(set_opr),
            // ExecuteStmt.Accept: the USING variables.
            Stmt::Execute(exec) => {
                self.node(CNode::Other, |w| exec.using_vars.iter().all(|v| w.expr(v)))
            }
            // PrepareStmt.Accept: SQLVar when present.
            Stmt::Prepare(prep) => self.node(CNode::Other, |w| {
                prep.sql_var.as_ref().is_none_or(|v| {
                    w.node(CNode::Variable(v), |w| {
                        v.value.as_ref().is_none_or(|x| w.expr(x))
                    })
                })
            }),
            // DeallocateStmt.Accept: leaf statement.
            Stmt::Deallocate(_) => self.node(CNode::Other, |_| true),
            // SetStmt.Accept: the VariableAssignment values.
            Stmt::Set(set) => self.node(CNode::Other, |w| {
                set.variables.iter().all(|v| {
                    if v.unported.is_some() {
                        return w.unported();
                    }
                    w.node(CNode::Other, |w| w.expr(&v.value))
                })
            }),
            // ExplainStmt.Accept: visit the inner statement so TableNameCollector preloads its tables;
            // QBHintHandler skips CNode::Explain so EXPLAIN does not double-walk the inner query.
            Stmt::Explain(explain) => self.node(CNode::Explain, |w| w.stmt(&explain.stmt)),
            // ExplainForStmt.Accept: leaf statement.
            Stmt::ExplainFor(_) => self.node(CNode::Other, |_| true),
            // DoStmt.Accept: visit each expression in order.
            Stmt::Do(do_stmt) => {
                self.node(CNode::Other, |w| do_stmt.exprs.iter().all(|e| w.expr(e)))
            }
            Stmt::Trace(trace) => self.node(CNode::Other, |w| w.stmt(&trace.stmt)),
            // ShowStmt.Accept: Table, Column, Pattern, Where, Limit.
            Stmt::Show(show) => {
                if show.unported.is_some() {
                    return self.unported();
                }
                self.node(CNode::Other, |w| {
                    if let Some(t) = &show.table
                        && !w.table_name(t)
                    {
                        return false;
                    }
                    if show.column.is_some() && !w.node(CNode::Other, |_| true) {
                        return false;
                    }
                    if let Some(p) = &show.pattern
                        && !w.node(CNode::Other, |w| w.expr(p))
                    {
                        return false;
                    }
                    if let Some(e) = &show.where_
                        && !w.expr(e)
                    {
                        return false;
                    }
                    show.limit.as_ref().is_none_or(|l| w.limit(l))
                })
            }
            // BeginStmt.Accept (pkg/parser/ast/misc.go:642-657): visit AsOf.TsExpr when present.
            Stmt::Begin(b) => self.node(CNode::Other, |w| {
                b.as_of
                    .as_ref()
                    .is_none_or(|as_of| w.node(CNode::Other, |w| w.expr(&as_of.ts_expr)))
            }),
            // CreateIndexStmt.Accept (pkg/parser/ast/ddl.go:1902-1917): visit Table and each
            // IndexPartSpecification.Expr (ddl.go:330-343). Go's IndexOption.Accept
            // (ddl.go:841-848) intentionally does NOT visit Condition, so c.index_option.condition
            // is intentionally skipped here.
            Stmt::CreateIndex(c) => self.node(CNode::Other, |w| {
                if !w.table_name(&c.table) {
                    return false;
                }
                c.index_part_specifications.iter().all(|spec| {
                    w.node(CNode::Other, |w| {
                        spec.expr.as_ref().is_none_or(|e| w.expr(e))
                    })
                })
            }),
            // DropIndexStmt.Accept: visit Table so TableNameCollector preloads it before Preprocess.
            Stmt::DropIndex(d) => self.node(CNode::Other, |w| w.table_name(&d.table)),
            // KillStmt.Accept (pkg/parser/ast/misc.go:1051-1058) intentionally does NOT visit
            // Expr (so `PREPARE s FROM 'KILL ABS(?)'` yields 0 params on Go v8.5.8).
            Stmt::Kill(_) => self.node(CNode::Other, |_| true),
            Stmt::Admin(a) => self.node(CNode::Other, |w| {
                a.where_.as_ref().is_none_or(|e| w.expr(e))
            }),
            // CreateBindingStmt.Accept (pkg/parser/ast/misc.go:2139-2165): visit OriginNode and
            // HintedNode so TableNameCollector preloads their tables before Preprocess/PlanBuilder.
            // In the `CREATE BINDING USING <stmt>` shorthand, `origin_node` is `None` and the
            // statement lives in `hinted_node`.
            Stmt::CreateBinding(cb) => self.node(CNode::Other, |w| {
                if let Some(orig) = cb.origin_node.as_deref()
                    && !w.stmt(orig)
                {
                    return false;
                }
                cb.hinted_node.as_deref().is_none_or(|h| w.stmt(h))
            }),
            // DropBindingStmt.Accept (pkg/parser/ast/misc.go:2210-2239): visit OriginNode and
            // HintedNode.
            Stmt::DropBinding(db) => self.node(CNode::Other, |w| {
                if let Some(orig) = db.origin_node.as_deref()
                    && !w.stmt(orig)
                {
                    return false;
                }
                db.hinted_node.as_deref().is_none_or(|h| w.stmt(h))
            }),
            // SetBindingStmt.Accept (pkg/parser/ast/misc.go:2288-2310): visit OriginNode and
            // HintedNode.
            Stmt::SetBinding(sb) => self.node(CNode::Other, |w| {
                if let Some(orig) = sb.origin_node.as_deref()
                    && !w.stmt(orig)
                {
                    return false;
                }
                sb.hinted_node.as_deref().is_none_or(|h| w.stmt(h))
            }),
            _ => self.node(CNode::Other, |_| true),
        }
    }

    // glue: AST walk (Go Accept)
    fn with(&mut self, with: &ast::WithClause) -> bool {
        self.node(CNode::Other, |w| {
            with.ctes
                .iter()
                .all(|cte| w.node(CNode::Other, |w| w.expr(&cte.query)))
        })
    }

    // glue: AST walk (Go Accept)
    fn by_items(&mut self, items: &[ast::ByItem]) -> bool {
        items
            .iter()
            .all(|item| self.node(CNode::Other, |w| w.expr(&item.expr)))
    }

    /// `OrderByClause.Accept`.
    // glue: AST walk (Go Accept)
    fn order_by(&mut self, o: &ast::OrderByClause) -> bool {
        self.node(CNode::OrderBy(&o.items), |w| w.by_items(&o.items))
    }

    /// `Limit.Accept`.
    // glue: AST walk (Go Accept)
    fn limit(&mut self, l: &ast::Limit) -> bool {
        self.node(CNode::Limit(l), |w| {
            w.expr(&l.count) && l.offset.as_ref().is_none_or(|o| w.expr(o))
        })
    }

    /// `WindowSpec.Accept`: PartitionBy, OrderBy, Frame.
    // glue: AST walk (Go Accept)
    fn window_spec(&mut self, spec: &ast::WindowSpec) -> bool {
        if spec.unported.is_some() {
            return self.unported();
        }
        self.node(CNode::Other, |w| {
            if let Some(p) = &spec.partition_by
                && !w.node(CNode::Other, |w| w.by_items(&p.items))
            {
                return false;
            }
            if let Some(o) = &spec.order_by
                && !w.order_by(o)
            {
                return false;
            }
            if let Some(f) = &spec.frame {
                return w.node(CNode::Other, |w| {
                    w.frame_bound(&f.extent.start) && w.frame_bound(&f.extent.end)
                });
            }
            true
        })
    }

    /// `FrameBound.Accept`.
    // glue: AST walk (Go Accept)
    fn frame_bound(&mut self, b: &ast::FrameBound) -> bool {
        self.node(CNode::FrameBound(b), |w| {
            b.expr.as_ref().is_none_or(|e| w.expr(e))
        })
    }

    /// `SelectStmt.Accept`.
    // glue: AST walk (Go Accept)
    pub(crate) fn select(&mut self, n: &SelectStmt) -> bool {
        self.node(CNode::Select(n), |w| {
            if let Some(with) = &n.with
                && !w.with(with)
            {
                return false;
            }
            // TableHints: a non-empty list stopped the walk in enter.
            let fields_ok = w.node(CNode::Other, |w| {
                n.fields
                    .fields
                    .iter()
                    .all(|f| w.node(CNode::Other, |w| f.expr.as_ref().is_none_or(|e| w.expr(e))))
            });
            if !fields_ok {
                return false;
            }
            if let Some(from) = &n.from
                && !w.node(CNode::Other, |w| w.join(&from.table_refs))
            {
                return false;
            }
            if let Some(e) = &n.where_
                && !w.expr(e)
            {
                return false;
            }
            if let Some(g) = &n.group_by
                && !w.node(CNode::GroupBy(&g.items), |w| w.by_items(&g.items))
            {
                return false;
            }
            if let Some(h) = &n.having
                && !w.node(CNode::Other, |w| w.expr(&h.expr))
            {
                return false;
            }
            for list in &n.lists {
                if !w.node(CNode::Other, |w| list.values.iter().all(|v| w.expr(v))) {
                    return false;
                }
            }
            for spec in &n.window_specs {
                if !w.window_spec(spec) {
                    return false;
                }
            }
            if let Some(o) = &n.order_by
                && !w.order_by(o)
            {
                return false;
            }
            if let Some(l) = &n.limit
                && !w.limit(l)
            {
                return false;
            }
            if let Some(lock) = &n.lock_info {
                if lock.unported.is_some() {
                    return w.unported();
                }
                for t in &lock.tables {
                    if !w.table_name(t) {
                        return false;
                    }
                }
            }
            true
        })
    }

    /// `SetOprStmt.Accept`.
    // glue: AST walk (Go Accept)
    fn set_opr(&mut self, n: &SetOprStmt) -> bool {
        self.node(CNode::Other, |w| {
            if let Some(with) = &n.with
                && !w.with(with)
            {
                return false;
            }
            if !w.set_opr_list(&n.select_list) {
                return false;
            }
            if let Some(o) = &n.order_by
                && !w.order_by(o)
            {
                return false;
            }
            n.limit.as_ref().is_none_or(|l| w.limit(l))
        })
    }

    /// `SetOprSelectList.Accept`.
    // glue: AST walk (Go Accept)
    fn set_opr_list(&mut self, n: &SetOprSelectList) -> bool {
        self.node(CNode::Other, |w| {
            if let Some(with) = &n.with
                && !w.with(with)
            {
                return false;
            }
            for sel in &n.selects {
                let ok = match sel {
                    SetOprNode::Select(s) => w.select(s),
                    SetOprNode::List(l) => w.set_opr_list(l),
                    SetOprNode::Unported(_) => w.unported(),
                };
                if !ok {
                    return false;
                }
            }
            if let Some(o) = &n.order_by
                && !w.order_by(o)
            {
                return false;
            }
            n.limit.as_ref().is_none_or(|l| w.limit(l))
        })
    }

    /// `ResultSetNode.Accept`.
    // glue: AST walk (Go Accept)
    fn result_set(&mut self, n: &ResultSetNode) -> bool {
        match n {
            ResultSetNode::TableName(t) => self.table_name(t),
            ResultSetNode::TableSource(ts) => self.node(CNode::Other, |w| w.result_set(&ts.source)),
            ResultSetNode::Join(j) => self.join(j),
            ResultSetNode::Select(s) => self.select(s),
            ResultSetNode::SetOpr(s) => self.set_opr(s),
            ResultSetNode::Unported(_) => self.unported(),
        }
    }

    /// `Join.Accept`.
    // glue: AST walk (Go Accept)
    fn join(&mut self, n: &Join) -> bool {
        self.node(CNode::Other, |w| {
            if let Some(l) = &n.left
                && !w.result_set(l)
            {
                return false;
            }
            if let Some(r) = &n.right
                && !w.result_set(r)
            {
                return false;
            }
            if let Some(on) = &n.on
                && !w.node(CNode::Other, |w| w.expr(&on.expr))
            {
                return false;
            }
            n.using.iter().all(|_| w.node(CNode::Other, |_| true))
        })
    }

    /// `TableName.Accept`.
    // glue: AST walk (Go Accept)
    fn table_name(&mut self, n: &TableName) -> bool {
        self.node(CNode::TableName(n), |w| {
            if let Some(ts) = &n.table_sample {
                // `TableSample.Accept`: Expr, then RepeatableSeed.
                let ok = w.node(CNode::Other, |w| {
                    if let Some(e) = &ts.expr
                        && !w.expr(e)
                    {
                        return false;
                    }
                    if let Some(e) = &ts.repeatable_seed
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
            if let Some(as_of) = &n.as_of {
                // Go ignores the AsOfClause's ok.
                let _ = w.node(CNode::Other, |w| w.expr(&as_of.ts_expr));
            }
            true
        })
    }

    /// `ExprNode.Accept`: the children in the order of the Go nodes' fields.
    // glue: AST walk (Go Accept)
    fn expr(&mut self, e: &Expr) -> bool {
        match e {
            Expr::FuncCall(f) => {
                self.node(CNode::FuncCall(f), |w| f.args.iter().all(|a| w.expr(a)))
            }
            Expr::FuncCast(c) => self.node(CNode::Other, |w| w.expr(&c.expr)),
            Expr::Variable(v) => self.node(CNode::Variable(v), |w| {
                v.value.as_ref().is_none_or(|x| w.expr(x))
            }),
            Expr::Subquery(s) => self.node(CNode::Subquery, |w| w.result_set(&s.query)),
            Expr::Exists(x) => self.node(CNode::Subquery, |w| w.expr(&x.sel)),
            Expr::Binary(b) => self.node(CNode::Other, |w| w.expr(&b.l) && w.expr(&b.r)),
            Expr::Unary(u) => self.node(CNode::Other, |w| w.expr(&u.v)),
            Expr::Paren(p) => self.node(CNode::Other, |w| w.expr(p)),
            Expr::IsNull(x) => self.node(CNode::Other, |w| w.expr(&x.expr)),
            Expr::IsTruth(x) => self.node(CNode::Other, |w| w.expr(&x.expr)),
            Expr::Between(x) => self.node(CNode::Other, |w| {
                w.expr(&x.expr) && w.expr(&x.left) && w.expr(&x.right)
            }),
            Expr::CompareSubquery(x) => self.node(CNode::Other, |w| w.expr(&x.l) && w.expr(&x.r)),
            Expr::PatternIn(x) => self.node(CNode::PatternIn(x), |w| {
                w.expr(&x.expr)
                    && x.list.iter().all(|v| w.expr(v))
                    && x.sel.as_ref().is_none_or(|s| w.expr(s))
            }),
            Expr::Row(r) => self.node(CNode::Other, |w| r.values.iter().all(|v| w.expr(v))),
            Expr::Aggregate(a) => self.node(CNode::Other, |w| {
                a.args.iter().all(|v| w.expr(v)) && a.order.as_ref().is_none_or(|o| w.order_by(o))
            }),
            Expr::Case(c) => self.node(CNode::Other, |w| {
                c.value.as_ref().is_none_or(|v| w.expr(v))
                    && c.when_clauses
                        .iter()
                        .all(|wc| w.node(CNode::Other, |w| w.expr(&wc.expr) && w.expr(&wc.result)))
                    && c.else_clause.as_ref().is_none_or(|v| w.expr(v))
            }),
            Expr::Column(_) | Expr::Values(_) => {
                self.node(CNode::Other, |w| w.node(CNode::Other, |_| true))
            }
            Expr::PatternLike(x) => {
                self.node(CNode::Other, |w| w.expr(&x.expr) && w.expr(&x.pattern))
            }
            Expr::PatternRegexp(x) => {
                self.node(CNode::Other, |w| w.expr(&x.expr) && w.expr(&x.pattern))
            }
            Expr::SetCollation(x) => self.node(CNode::Other, |w| w.expr(&x.expr)),
            Expr::Window(x) => self.node(CNode::Other, |w| {
                x.args.iter().all(|a| w.expr(a)) && w.window_spec(&x.spec)
            }),
            Expr::Default(x) => {
                let has_name = x.name.is_some();
                self.node(CNode::Other, |w| {
                    !has_name || w.node(CNode::Other, |_| true)
                })
            }
            Expr::MatchAgainst(x) => self.node(CNode::Other, |w| {
                (0..x.column_names.len()).all(|_| w.node(CNode::Other, |_| true))
                    && w.expr(&x.against)
            }),
            Expr::TableName(t) => self.node(CNode::Other, |w| w.table_name(t)),
            Expr::Unported(_) => self.unported(),
            Expr::ParamMarker(m) => self.node(CNode::ParamMarker(m), |_| true),
            Expr::Value(_)
            | Expr::TimeUnit(_)
            | Expr::GetFormatSelector(_)
            | Expr::TrimDirection(_)
            | Expr::Position(_) => self.node(CNode::Other, |_| true),
        }
    }
}

/// isPlanCacheable returns whether this plan is cacheable and the reason if not.
///
/// The new stack builds physical plans only (no `Insert` / `Update` / `Delete`: the
/// read-only node), so `p` is always Go's `base.PhysicalPlan` arm.
// go: isPlanCacheable L1 [M-CTX]
pub fn is_plan_cacheable(
    sctx: &SessionVars,
    p: &PhysicalPlanRef,
    param_num: usize,
    limit_param_num: usize,
    has_sub_query: bool,
) -> Result<(bool, String), Error> {
    let pp = p;
    if limit_param_num != 0 && !sctx.enable_plan_cache_for_param_limit {
        return Ok((
            false,
            "the switch 'tidb_enable_plan_cache_for_param_limit' is off".to_owned(),
        ));
    }
    if has_sub_query && !sctx.enable_plan_cache_for_subquery {
        return Ok((
            false,
            "the switch 'tidb_enable_plan_cache_for_subquery' is off".to_owned(),
        ));
    }
    if sctx.plan_cache_max_plan_size > 0 && pp.memory_usage() as u64 > sctx.plan_cache_max_plan_size
    {
        // to save memory
        return Ok((
            false,
            "plan is too large(decided by the variable @@tidb_plan_cache_max_plan_size)".to_owned(),
        ));
    }
    // glue: a plan made again with TiKV-only access paths stands in for Go's TiFlash plan,
    // which isPhysicalPlanCacheable rejects at its TiFlash TableReader: keep Go's answer
    // (ruling R62, D05.3 spec §12)
    if sctx
        .stmt_ctx()
        .tiflash_replanned
        .load(std::sync::atomic::Ordering::SeqCst)
    {
        return Ok((false, "TiFlash plan is un-cacheable".to_owned()));
    }
    is_physical_plan_cacheable(sctx, pp, param_num, limit_param_num, false)
}

/// isPhysicalPlanCacheable returns whether this physical plan is cacheable and return the
/// reason if not.
///
/// The operators of the new stack (`PhysicalKind`) are the point get and the operators of
/// the first vertical slice. Go's arms for operators the new stack does not build
/// (IndexReader, IndexLookUp, IndexMerge, IndexScan, Shuffle, MemTable, Apply) cannot be
/// reached; without an index merge `underIndexMerge` stays false, so the table scan's
/// `isFullScan` (D10.9) is a boundary stub that cannot be reached either.
// go: isPhysicalPlanCacheable L1
#[allow(clippy::only_used_in_recursion)] // limit_param_num matches Go's signature
pub fn is_physical_plan_cacheable(
    sctx: &SessionVars,
    p: &PhysicalPlanRef,
    param_num: usize,
    limit_param_num: usize,
    mut under_index_merge: bool,
) -> Result<(bool, String), Error> {
    let mut sub_plans: Vec<&PhysicalPlanRef> = Vec::new();
    match p.kind() {
        PhysicalKind::TableDual => {
            if param_num > 0 {
                return Ok((false, "get a TableDual plan".to_owned()));
            }
        }
        PhysicalKind::MemTable => {
            return Ok((false, "PhysicalMemTable plan is un-cacheable".to_owned()));
        }
        PhysicalKind::TableReader => {
            let x = p
                .as_any()
                .downcast_ref::<crate::core::physical_plans::PhysicalTableReader>()
                .expect("PhysicalTableReader");
            if x.store_type == tidb_base::kv::TiFlash {
                return Ok((false, "TiFlash plan is un-cacheable".to_owned()));
            }
            if let Some(table_plan) = &x.table_plan {
                sub_plans.push(table_plan);
            }
        }
        PhysicalKind::IndexReader => {
            let x = p
                .as_any()
                .downcast_ref::<crate::core::physical_plans::PhysicalIndexReader>()
                .expect("PhysicalIndexReader");
            if let Some(index_plan) = &x.index_plan {
                sub_plans.push(index_plan);
            }
        }
        PhysicalKind::IndexLookUpReader => {
            let x = p
                .as_any()
                .downcast_ref::<crate::core::physical_plans::PhysicalIndexLookUpReader>()
                .expect("PhysicalIndexLookUpReader");
            if let Some(index_plan) = &x.index_plan {
                sub_plans.push(index_plan);
            }
            if let Some(table_plan) = &x.table_plan {
                sub_plans.push(table_plan);
            }
        }
        PhysicalKind::IndexMergeReader => {
            let x = p
                .as_any()
                .downcast_ref::<crate::core::physical_plans::PhysicalIndexMergeReader>()
                .expect("PhysicalIndexMergeReader");
            if x.access_mv_index && !enable_plan_cache_for_generated_cols(Some(sctx)) {
                return Ok((
                    false,
                    "the plan with IndexMerge accessing Multi-Valued Index is un-cacheable"
                        .to_owned(),
                ));
            }
            under_index_merge = true;
            sub_plans.extend(x.partial_plans.iter());
        }
        PhysicalKind::LocalIndexLookUp => {}
        PhysicalKind::IndexScan => {
            let x = p
                .as_any()
                .downcast_ref::<crate::core::physical_plans::PhysicalIndexScan>()
                .expect("PhysicalIndexScan");
            if under_index_merge && crate::core::explain::index_scan_is_full_scan(x) {
                return Ok((
                    false,
                    "IndexMerge plan with full-scan is un-cacheable".to_owned(),
                ));
            }
            if x.index.has_condition() && x.not_always_valid {
                return Ok((
                    false,
                    "IndexScan of partial index is un-cacheable".to_owned(),
                ));
            }
        }
        PhysicalKind::TableScan => {
            let x = p
                .as_any()
                .downcast_ref::<crate::core::physical_plans::PhysicalTableScan>()
                .expect("PhysicalTableScan");
            if under_index_merge && crate::core::explain::is_full_scan(x) {
                return Ok((
                    false,
                    "IndexMerge plan with full-scan is un-cacheable".to_owned(),
                ));
            }
        }
        PhysicalKind::Apply | PhysicalKind::ScalarSubQuery => {
            return Ok((false, "PhysicalApply plan is un-cacheable".to_owned()));
        }
        PhysicalKind::Shuffle | PhysicalKind::ShuffleReceiverStub => {
            return Ok((false, "get a Shuffle plan".to_owned()));
        }
        PhysicalKind::PointGet
        | PhysicalKind::BatchPointGet
        | PhysicalKind::Selection
        | PhysicalKind::UnionScan
        | PhysicalKind::Projection
        | PhysicalKind::Limit
        | PhysicalKind::MaxOneRow
        | PhysicalKind::Sort
        | PhysicalKind::TopN
        | PhysicalKind::NominalSort
        | PhysicalKind::HashAgg
        | PhysicalKind::StreamAgg
        | PhysicalKind::HashJoin
        | PhysicalKind::MergeJoin
        | PhysicalKind::IndexJoin
        | PhysicalKind::IndexHashJoin
        | PhysicalKind::IndexMergeJoin
        | PhysicalKind::Simple
        | PhysicalKind::Set
        | PhysicalKind::Prepare
        | PhysicalKind::Deallocate
        | PhysicalKind::DDL
        | PhysicalKind::ShowNextRowID
        | PhysicalKind::Trace
        | PhysicalKind::ShowDDL
        | PhysicalKind::ShowDDLJobs
        | PhysicalKind::ShowDDLJobQueries
        | PhysicalKind::ShowDDLJobQueriesWithRange
        | PhysicalKind::AdminShowBDRRole
        | PhysicalKind::ShowSlow
        | PhysicalKind::SQLBindPlan
        | PhysicalKind::Explain
        | PhysicalKind::Show
        | PhysicalKind::UnionAll
        | PhysicalKind::CTE
        | PhysicalKind::CTEDefinition
        | PhysicalKind::CTETable
        | PhysicalKind::TableSample
        | PhysicalKind::Window
        | PhysicalKind::Expand => {}
    }

    sub_plans.extend(p.children());
    for c in sub_plans {
        let (cacheable, reason) =
            is_physical_plan_cacheable(sctx, c, param_num, limit_param_num, under_index_merge)?;
        if !cacheable {
            return Ok((cacheable, reason));
        }
    }
    Ok((true, String::new()))
}

/// getMaxParamLimit returns the maximum number of parameters for a query that can be cached
/// in the Plan Cache.
// go: getMaxParamLimit L1 [M-CTX]
pub fn get_max_param_limit(sctx: Option<&SessionVars>) -> usize {
    let mut v: usize = 200;
    let Some(vars) = sctx else {
        return v;
    };
    let n = fixcontrol::get_int_with_default(
        &vars.state.optimizer_fix_control,
        fixcontrol::Fix44823,
        v as i64,
    );
    if n == 0 {
        v = i32::MAX as usize; // no limitation
    } else if n > 0 {
        v = n as usize;
    }
    v
}

/// enablePlanCacheForGeneratedCols: disable this by default since it's not well tested.
// go: enablePlanCacheForGeneratedCols L1 [M-CTX]
pub fn enable_plan_cache_for_generated_cols(sctx: Option<&SessionVars>) -> bool {
    let default_val = true;
    let Some(vars) = sctx else {
        return default_val;
    };
    fixcontrol::get_bool_with_default(
        &vars.state.optimizer_fix_control,
        fixcontrol::Fix45798,
        default_val,
    )
}

/// checkTableCacheable checks whether a query accessing this table is cacheable.
///
/// The test-only `PlanCacheKeyTestIssue46760` failure is not ported (a Go test hook).
// go: checkTableCacheable L1 [M-CTX]
pub fn check_table_cacheable(
    sctx: &SessionVars,
    schema: &dyn InfoSchemaLookup,
    node: &TableName,
    is_non_prep: bool,
) -> Result<(bool, String), Error> {
    let (ok, reason, _) = check_table_cacheable_with_info(sctx, schema, node, is_non_prep)?;
    Ok((ok, reason))
}

fn check_table_cacheable_with_info(
    sctx: &SessionVars,
    schema: &dyn InfoSchemaLookup,
    node: &TableName,
    is_non_prep: bool,
) -> Result<(bool, String, Option<Arc<TableInfo>>), Error> {
    let mut table_schema = ModelCIStr::new(&node.schema.o);
    if table_schema.l.is_empty() {
        table_schema = ModelCIStr::new(&sctx.current_db);
    }
    let name = ModelCIStr::new(&node.name.o);
    let tb: Arc<TableInfo> = match schema.table_by_name(&table_schema, &name) {
        Ok(tb) => tb,
        Err(err) => {
            if tidb_base::blocked::blocked_by(&err).is_some()
                || tidb_base::incompatible_metadata::is_incompatible_metadata(&err)
                || crate::core::plan_cache_utils::is_table_not_resident(&err).is_some()
            {
                return Err(err);
            }
            let orig_sql = sctx.stmt_ctx().original_sql.as_bytes();
            let sql_prefix = &orig_sql[..orig_sql.len().min(256)];
            tidb_base::log_warn!(
                "find table failed",
                "error" => &err,
                "sql" => tidb_base::structured_log::LogValue::Bytes(sql_prefix),
                "table_schema" => table_schema.o.as_str(),
                "table_name" => node.name.o.as_str(),
            );
            return Ok((
                false,
                format!(
                    "find table {}.{} failed: {}",
                    table_schema.o,
                    node.name.o,
                    String::from_utf8_lossy(&err.error())
                ),
                None,
            ));
        }
    };

    if tb.get_partition_info().is_some() {
        if !sctx.is_dynamic_partition_prune_enabled() {
            return Ok((
                false,
                "query accesses partitioned tables is un-cacheable if tidb_partition_pruning_mode = 'static'".to_owned(),
                None,
            ));
        }
        if fixcontrol::get_bool_with_default(
            &sctx.state.optimizer_fix_control,
            fixcontrol::Fix33031,
            false,
        ) {
            return Ok((
                false,
                "Fix33031 fix-control set and partitioned table".to_owned(),
                None,
            ));
        }
    }

    if !enable_plan_cache_for_generated_cols(Some(sctx)) {
        for col in tb
            .columns
            .iter()
            .flatten()
            .filter(|c| c.state == tidb_model::StatePublic)
        {
            if col.is_generated() {
                return Ok((
                    false,
                    "query accesses generated columns is un-cacheable".to_owned(),
                    None,
                ));
            }
        }
    }
    if tb.temp_table_type != TempTableNone {
        return Ok((
            false,
            "query accesses temporary tables is un-cacheable".to_owned(),
            None,
        ));
    }

    if is_non_prep {
        // non-prep plan cache is stricter: views and in-memory tables are not supported
        // (Go plan_cacheable_checker.go:702-709).
        if tb.is_view() {
            return Ok((
                false,
                "queries that access views are not supported".to_owned(),
                None,
            ));
        }
        match schema.full_table_by_name(&table_schema, &name) {
            Ok(Some(t)) if !t.type_().is_normal_table() => {
                return Ok((
                    false,
                    "queries that access in-memory tables".to_owned(),
                    None,
                ));
            }
            Ok(_) => {}
            Err(err)
                if tidb_base::blocked::blocked_by(&err).is_some()
                    || tidb_base::incompatible_metadata::is_incompatible_metadata(&err)
                    || crate::core::plan_cache_utils::is_table_not_resident(&err).is_some() =>
            {
                return Err(err);
            }
            Err(_) => {}
        }
    }

    Ok((true, String::new(), Some(tb)))
}

/// CacheableWithCtx checks whether the input ast(query) is cacheable.
// go: CacheableWithCtx L1 [M-CTX]
pub fn cacheable_with_ctx(
    sctx: &SessionVars,
    node: &Stmt,
    is: Option<&dyn InfoSchemaLookup>,
) -> Result<(bool, String), Error> {
    is_ast_cacheable(sctx, node, is)
}

/// `Cacheable`: Go's test helper with a nil context (only `getMaxParamLimit` tolerates it);
/// the Rust callers always have a session, see [`cacheable_with_ctx`].
// glue: stub of Cacheable, blocked-by:EXC.A3 (a test helper with a nil context: not used)
pub fn cacheable() -> Result<bool, Error> {
    Err(blocked("EXC.A3", "Cacheable (test helper)"))
}

/// NonPreparedPlanCacheableWithCtx checks whether this SQL is cacheable for non-prepared plan cache.
///
/// Write DML (`INSERT`/`UPDATE`/`DELETE`) is unported (`Stmt::Unported`) on the read-only node
/// and therefore hits the `default` branch, returning `"not a SELECT/UPDATE/INSERT/DELETE statement"`
/// (or `"not a SELECT statement"` when `tidb_enable_non_prepared_plan_cache_for_dml = OFF`) and
/// falling back cleanly without `EXC.A3`.
// go: NonPreparedPlanCacheableWithCtx L1 [M-CTX]
pub fn non_prepared_plan_cacheable_with_ctx(
    vars: &SessionVars,
    node: &Stmt,
    is: Option<&dyn InfoSchemaLookup>,
) -> Result<(bool, String), Error> {
    let sel_stmt = match node {
        Stmt::Select(s) => Some(s.as_ref()),
        _ => None,
    };
    if !vars.enable_non_prepared_plan_cache_for_dml
        && sel_stmt.is_none_or(|s| s.lock_info.is_some())
    {
        return Ok((false, "not a SELECT statement".to_owned()));
    }

    let max_num_param = get_max_param_limit(Some(vars));
    let Some(select_stmt) = sel_stmt else {
        return Ok((
            false,
            "not a SELECT/UPDATE/INSERT/DELETE statement".to_owned(),
        ));
    };
    let (table_nodes, ok, reason) = is_select_stmt_non_prep_cacheable_fast_check(vars, select_stmt);
    if !ok {
        return Ok((false, reason));
    }

    let mut checker = NonPreparedPlanCacheableChecker {
        sctx: vars,
        cacheable: true,
        reason: String::new(),
        schema: is,
        table_nodes: Vec::new(),
        checked_tables: Vec::new(),
        const_cnt: 0,
        filter_cnt: 0,
        max_number_param: 0,
        err: None,
    };
    checker.reset(vars, is, table_nodes, max_num_param);
    checker.walk_select(select_stmt);

    if let Some(err) = checker.err {
        return Err(err);
    }
    if !checker.cacheable {
        // this metrics can measure the extra overhead of non-prep plan cache.
        super::metrics::get_non_prep_plan_cache_unsupported_counter().inc();
    }
    Ok((checker.cacheable, checker.reason))
}

/// isSelectStmtNonPrepCacheableFastCheck checks whether the input select statement is cacheable
/// for non-prepared plan cache.
// go: isSelectStmtNonPrepCacheableFastCheck L1 [M-CTX]
fn is_select_stmt_non_prep_cacheable_fast_check<'n>(
    vars: &SessionVars,
    select_stmt: &'n SelectStmt,
) -> (Vec<&'n TableName>, bool, String) {
    if select_stmt.kind != ast::SelectStmtKind::Select {
        return (Vec::new(), false, "not a select statement".to_owned());
    }
    let hints = if !select_stmt.table_hints.is_empty() {
        &select_stmt.table_hints
    } else {
        &select_stmt.select_stmt_opts.table_hints
    };
    if !non_prepared_plan_cacheable_table_hints(hints)
        || select_stmt.having.is_some()
        || !select_stmt.window_specs.is_empty()
        || (select_stmt.limit.is_some() && !vars.enable_plan_cache_for_param_limit)
        || select_stmt.select_into_opt.is_some()
    {
        return (
            Vec::new(),
            false,
            "queries that have hints, having-clause, window-function are not supported".to_owned(),
        );
    }
    let Some(from) = &select_stmt.from else {
        return (
            Vec::new(),
            false,
            "queries that have sub-queries are not supported".to_owned(),
        );
    };
    // match table names, currently only support 2 tables (2-way join) at most.
    let (table_names, ok, reason) = extract_table_names_from_join(&from.table_refs, Vec::new());
    if !ok {
        return (Vec::new(), false, reason);
    }
    (table_names, true, String::new())
}

// go: nonPreparedPlanCacheableTableHints L1
fn non_prepared_plan_cacheable_table_hints(hints: &[ast::TableOptimizerHint]) -> bool {
    for hint in hints {
        match hint.hint_name.l.as_str() {
            "set_var" | "resource_group" => {}
            _ => return false,
        }
    }
    true
}

// go-part: extractTableNames
fn extract_table_names_from_join<'n>(
    j: &'n Join,
    mut names: Vec<&'n TableName>,
) -> (Vec<&'n TableName>, bool, String) {
    if let Some(left) = &j.left {
        let (n, ok, reason) = extract_table_names(left, names);
        if !ok {
            return (Vec::new(), false, reason);
        }
        names = n;
    }
    if let Some(right) = &j.right {
        let (n, ok, reason) = extract_table_names(right, names);
        if !ok {
            return (Vec::new(), false, reason);
        }
        names = n;
    }
    if names.len() > 2 {
        return (
            names,
            false,
            "queries that have more than 2 tables are not supported".to_owned(),
        );
    }
    (names, true, String::new())
}

/// extractTableNames extracts table names from the input node.
/// Currently support 2 tables (2-way join) at most.
// go: extractTableNames L1
pub(crate) fn extract_table_names<'n>(
    node: &'n ResultSetNode,
    mut names: Vec<&'n TableName>,
) -> (Vec<&'n TableName>, bool, String) {
    match node {
        ResultSetNode::TableSource(ts) => match &ts.source {
            ResultSetNode::TableName(tn) => names.push(tn),
            other => {
                let (n, ok, reason) = extract_table_names(other, names);
                if !ok {
                    return (Vec::new(), false, reason);
                }
                names = n;
            }
        },
        ResultSetNode::Join(j) => return extract_table_names_from_join(j, names),
        _ => {
            return (
                names,
                false,
                "queries that have sub-queries are not supported".to_owned(),
            );
        }
    }
    if names.len() > 2 {
        return (
            names,
            false,
            "queries that have more than 2 tables are not supported".to_owned(),
        );
    }
    (names, true, String::new())
}

/// nonPreparedPlanCacheableChecker checks whether a query's plan can be cached for
/// non-prepared plan cache.
struct NonPreparedPlanCacheableChecker<'a, 'n> {
    sctx: &'a SessionVars,
    cacheable: bool,
    reason: String,
    schema: Option<&'a dyn InfoSchemaLookup>,
    table_nodes: Vec<&'n TableName>,
    /// Per-check cache of `TableInfo` already fetched by `walk_table_name`, avoiding redundant
    /// `InfoSchemaLookup::table_by_name` (`Arc<TableInfo>` clones) in `get_col_type`
    /// (`rs-native-opt`).
    checked_tables: Vec<(*const TableName, Arc<TableInfo>)>,
    const_cnt: usize,
    filter_cnt: usize,
    max_number_param: usize,
    err: Option<Error>,
}

impl<'a, 'n> NonPreparedPlanCacheableChecker<'a, 'n> {
    // go: nonPreparedPlanCacheableChecker.reset L1 [M-CTX]
    fn reset(
        &mut self,
        sctx: &'a SessionVars,
        schema: Option<&'a dyn InfoSchemaLookup>,
        table_nodes: Vec<&'n TableName>,
        max_number_param: usize,
    ) {
        self.sctx = sctx;
        self.cacheable = true;
        self.schema = schema;
        self.reason.clear();
        self.table_nodes = table_nodes;
        self.checked_tables.clear();
        self.const_cnt = 0;
        self.filter_cnt = 0;
        self.max_number_param = max_number_param;
        self.err = None;
    }

    fn stopped(&self) -> bool {
        !self.cacheable || self.err.is_some()
    }

    fn reject(&mut self, reason: &str) {
        self.cacheable = false;
        self.reason = reason.to_owned();
    }

    // go: nonPreparedPlanCacheableChecker.isFilterNode L2 (dispatched over &Expr arms)
    fn is_filter_expr(expr: &Expr) -> bool {
        matches!(
            expr,
            Expr::Between(_) | Expr::PatternIn(_) | Expr::Binary(_)
        )
    }

    // go: nonPreparedPlanCacheableChecker.Enter L2 (dedicated read-only AST walker matching Go SelectStmt.Accept / TableName.Accept traversal order and strict node allowlist)
    // go: nonPreparedPlanCacheableChecker.Leave L2 (filter_cnt balanced around filter expressions)
    fn walk_select(&mut self, sel: &'n SelectStmt) {
        if self.stopped() {
            return;
        }
        if sel.with.is_some() {
            self.reject("query has some unsupported Node");
            return;
        }
        // TableHints are allowed nodes (already checked by fast check); no child AST nodes.
        for field in &sel.fields.fields {
            if self.stopped() {
                return;
            }
            if let Some(expr) = &field.expr {
                self.walk_expr(expr);
            }
        }
        if let Some(from) = &sel.from {
            if self.stopped() {
                return;
            }
            self.walk_join(&from.table_refs);
        }
        if let Some(w) = &sel.where_ {
            if self.stopped() {
                return;
            }
            self.walk_expr(w);
        }
        if let Some(g) = &sel.group_by {
            if self.stopped() {
                return;
            }
            self.walk_group_by(g);
        }
        if sel.having.is_some() {
            if self.stopped() {
                return;
            }
            self.reject("query has some unsupported Node");
            return;
        }
        for row in &sel.lists {
            if self.stopped() {
                return;
            }
            for v in &row.values {
                if self.stopped() {
                    return;
                }
                self.walk_expr(v);
            }
        }
        if !sel.window_specs.is_empty() {
            if self.stopped() {
                return;
            }
            self.reject("query has some unsupported Node");
            return;
        }
        if let Some(ob) = &sel.order_by {
            if self.stopped() {
                return;
            }
            self.walk_order_by(ob);
        }
        if let Some(limit) = &sel.limit {
            if self.stopped() {
                return;
            }
            if !self.sctx.enable_plan_cache_for_param_limit {
                self.reject("query has 'limit ?' is un-cacheable");
                return;
            }
            self.walk_expr(&limit.count);
            if let Some(off) = &limit.offset {
                if self.stopped() {
                    return;
                }
                self.walk_expr(off);
            }
        }
        if let Some(lock_info) = &sel.lock_info {
            for t in &lock_info.tables {
                if self.stopped() {
                    return;
                }
                self.walk_table_name(t);
            }
        }
    }

    fn walk_group_by(&mut self, g: &'n ast::GroupByClause) {
        for item in &g.items {
            if !matches!(item.expr, Expr::Column(_)) {
                self.reject("only support group by {columns}'");
                return;
            }
        }
        for item in &g.items {
            if self.stopped() {
                return;
            }
            self.walk_expr(&item.expr);
        }
    }

    fn walk_order_by(&mut self, ob: &'n ast::OrderByClause) {
        for item in &ob.items {
            if !matches!(item.expr, Expr::Column(_)) {
                self.reject("only support order by {columns}'");
                return;
            }
        }
        for item in &ob.items {
            if self.stopped() {
                return;
            }
            self.walk_expr(&item.expr);
        }
    }

    fn walk_join(&mut self, j: &'n Join) {
        if self.stopped() {
            return;
        }
        if let Some(left) = &j.left {
            self.walk_result_set(left);
        }
        if self.stopped() {
            return;
        }
        if let Some(right) = &j.right {
            self.walk_result_set(right);
        }
        if self.stopped() {
            return;
        }
        if let Some(on) = &j.on {
            self.walk_expr(&on.expr);
        }
        if self.stopped() {
            return;
        }
        for col in &j.using {
            self.walk_column_name(col);
            if self.stopped() {
                return;
            }
        }
    }

    fn walk_result_set(&mut self, rs: &'n ResultSetNode) {
        if self.stopped() {
            return;
        }
        match rs {
            ResultSetNode::TableName(tn) => self.walk_table_name(tn),
            ResultSetNode::TableSource(ts) => self.walk_result_set(&ts.source),
            ResultSetNode::Join(j) => self.walk_join(j),
            _ => self.reject("query has some unsupported Node"),
        }
    }

    fn walk_table_name(&mut self, tn: &'n TableName) {
        if self.stopped() {
            return;
        }
        let db = if tn.schema.o.is_empty() {
            self.sctx.current_db.as_str()
        } else {
            tn.schema.o.as_str()
        };
        if crate::core::collect_column_stats_usage::is_system_schema(db) {
            self.reject("access tables in system schema");
            return;
        }
        if let Some(schema) = self.schema {
            match check_table_cacheable_with_info(self.sctx, schema, tn, true) {
                Ok((ok, reason, tb)) => {
                    self.cacheable = ok;
                    self.reason = reason;
                    if let Some(tb) = tb {
                        self.checked_tables.push((std::ptr::from_ref(tn), tb));
                    }
                }
                Err(e) => {
                    self.err = Some(e);
                    return;
                }
            }
        }
        if self.stopped() {
            return;
        }
        if tn.table_sample.is_some() || tn.as_of.is_some() {
            self.reject("query has some unsupported Node");
        }
    }

    fn walk_column_name(&mut self, col: &ast::ColumnName) {
        if self.stopped() || self.filter_cnt == 0 {
            return;
        }
        let Some(schema) = self.schema else {
            self.reject("some column is not found in table schema");
            return;
        };
        let mut col_found = false;
        let mut unsupported_col_type = false;
        for &table_node in &self.table_nodes {
            let res = if let Some((_, tb)) = self
                .checked_tables
                .iter()
                .find(|(ptr, _)| *ptr == std::ptr::from_ref(table_node))
            {
                let col_l = col.name.l();
                Ok(tb
                    .columns
                    .iter()
                    .flatten()
                    .find(|c| c.state == tidb_model::StatePublic && c.name.l == col_l)
                    .map(|c| c.field_type.get_type()))
            } else {
                get_col_type(self.sctx, schema, table_node, col)
            };
            match res {
                Ok(Some(col_type)) => {
                    col_found = true;
                    if matches!(
                        col_type,
                        tidb_base::mysql::TypeJSON
                            | tidb_base::mysql::TypeEnum
                            | tidb_base::mysql::TypeSet
                            | tidb_base::mysql::TypeBit
                    ) {
                        unsupported_col_type = true;
                    }
                }
                Ok(None) => {}
                Err(e) => {
                    self.err = Some(e);
                    return;
                }
            }
        }
        if unsupported_col_type {
            self.reject("query has some filters with JSON, Enum, Set or Bit columns");
        }
        if !col_found {
            self.reject("some column is not found in table schema");
        }
    }

    fn walk_expr(&mut self, expr: &'n Expr) {
        if self.stopped() {
            return;
        }
        let is_filter = Self::is_filter_expr(expr);
        if is_filter {
            self.filter_cnt += 1;
        }
        match expr {
            Expr::Between(b) => {
                self.walk_expr(&b.expr);
                self.walk_expr(&b.left);
                self.walk_expr(&b.right);
            }
            Expr::PatternIn(p) => {
                self.walk_expr(&p.expr);
                if p.sel.is_some() {
                    if !self.stopped() {
                        self.reject("query has some unsupported Node");
                    }
                } else {
                    for e in &p.list {
                        if self.stopped() {
                            break;
                        }
                        self.walk_expr(e);
                    }
                }
            }
            Expr::Binary(b) => {
                self.walk_expr(&b.l);
                self.walk_expr(&b.r);
            }
            Expr::Paren(inner) => self.walk_expr(inner),
            Expr::Row(r) => {
                for v in &r.values {
                    if self.stopped() {
                        break;
                    }
                    self.walk_expr(v);
                }
            }
            Expr::Column(c) => self.walk_column_name(c),
            Expr::Aggregate(a) => {
                for arg in &a.args {
                    if self.stopped() {
                        break;
                    }
                    self.walk_expr(arg);
                }
                if !self.stopped()
                    && let Some(ob) = &a.order
                {
                    self.walk_order_by(ob);
                }
            }
            Expr::FuncCall(f) => {
                if UnCacheableFunctions.contains(&f.fn_name.l().as_str()) {
                    self.reject("query has un-cacheable functions");
                } else {
                    for arg in &f.args {
                        if self.stopped() {
                            break;
                        }
                        self.walk_expr(arg);
                    }
                }
            }
            Expr::Value(v) => {
                if v.underscore_charset {
                    // for safety, not support values with under-score charsets, e.g. select _latin1'abc' from t.
                    self.reject("query has values with under-score charset");
                }
                if matches!(v.datum, ast::Datum::Hex(_) | ast::Datum::Bit(_)) {
                    // for safety, BIT / HEX literals are not supported.
                    self.reject("query has BIT / HEX literals are not supported");
                }
                if matches!(v.datum, ast::Datum::Null) {
                    self.reject("query has null constants");
                }
                self.const_cnt += 1;
                if self.max_number_param > 0 && self.const_cnt > self.max_number_param {
                    self.reject("query has too many constants");
                }
            }
            _ => self.reject("query has some unsupported Node"),
        }
        if is_filter {
            self.filter_cnt -= 1;
        }
    }
}

/// `getColType` (`pkg/planner/core/plan_cacheable_checker.go:530`).
///
/// Falls back to `sctx.current_db` when `tbl.schema` is empty (Rust `Preprocessor` is read-only)
/// and propagates `blocked_by` / `incompatible_metadata` errors instead of swallowing them.
// go: getColType L1 [M-CTX]
fn get_col_type(
    sctx: &SessionVars,
    schema: &dyn InfoSchemaLookup,
    tbl: &TableName,
    col: &ast::ColumnName,
) -> Result<Option<u8>, Error> {
    let db = if tbl.schema.o.is_empty() {
        ModelCIStr::new(&sctx.current_db)
    } else {
        ModelCIStr::new(&tbl.schema.o)
    };
    let name = ModelCIStr::new(&tbl.name.o);
    let col_l = col.name.l();
    let mut found_tp: Option<u8> = None;
    match schema.with_table_by_name(&db, &name, &mut |tb| {
        for c in tb
            .columns
            .iter()
            .flatten()
            .filter(|c| c.state == tidb_model::StatePublic)
        {
            if c.name.l == col_l {
                found_tp = Some(c.field_type.get_type());
                break;
            }
        }
    }) {
        Ok(()) => Ok(found_tp),
        Err(err) => {
            if tidb_base::blocked::blocked_by(&err).is_some()
                || tidb_base::incompatible_metadata::is_incompatible_metadata(&err)
                || crate::core::plan_cache_utils::is_table_not_resident(&err).is_some()
            {
                return Err(err);
            }
            Ok(None)
        }
    }
}
