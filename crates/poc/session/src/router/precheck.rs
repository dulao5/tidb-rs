//! Steps 1 and 2 of the routing order (VS1 plan §4.3): the statement kind and the AST
//! pre-check. A cheap syntactic filter only: it sends obvious non-VS1 statements to the PoC
//! without entering the new planner, and carries no semantics. Anything it lets through can
//! still come back from the planner as `Blocked`.

use tidb_parser::ast::{
    Expr, ResultSetNode, SelectLockType, SelectStmt, SelectStmtKind, SetOprNode, SetOprSelectList,
    SetOprStmt, Stmt, TableName, WithClause,
};

/// A query statement candidate for the new stack: `SELECT` or a set operation (`UNION` /
/// `INTERSECT` / `EXCEPT`).
pub(super) enum QueryStmt<'a> {
    Select(&'a SelectStmt),
    SetOpr(&'a SetOprStmt),
}

/// Step 1: `SELECT`, set operations (`UNION`/`INTERSECT`/`EXCEPT`), and
/// `EXPLAIN [ANALYZE] <SELECT | SetOpr>` statements are candidates (EXPLAIN ANALYZE of
/// other statements, DML, stays with the PoC). Prepared statements (`allow_params == true`)
/// do not accept `EXPLAIN`.
pub(super) fn query_of(stmt: &Stmt, allow_params: bool) -> Option<QueryStmt<'_>> {
    match stmt {
        Stmt::Select(sel) => Some(QueryStmt::Select(sel)),
        Stmt::SetOpr(set) => Some(QueryStmt::SetOpr(set)),
        Stmt::Explain(explain) if !allow_params => match &explain.stmt {
            Stmt::Select(sel) => Some(QueryStmt::Select(sel)),
            Stmt::SetOpr(set) => Some(QueryStmt::SetOpr(set)),
            _ => None,
        },
        _ => None,
    }
}

/// Result of a failed step 1–2 precheck: the routing [`super::Reason`] plus, when the AST
/// precheck rejected an unported function call, that function's normalized lowercase name
/// so PoC 1235 refusals can attribute the error to the actual unported function (#983).
pub(super) struct Reject {
    pub reason: super::Reason,
    pub unported_fn: Option<String>,
}

impl Reject {
    pub(super) fn reason(reason: super::Reason) -> Self {
        Self {
            reason,
            unported_fn: None,
        }
    }

    fn ast(msg: &'static str, unported_fn: Option<String>) -> Self {
        Self {
            reason: super::Reason::Ast(msg),
            unported_fn,
        }
    }
}

/// Step 2: why `q` is not a VS1/D09.5 shape, or `Ok`. `allow_params`: `?` is allowed
/// (prepared statements); in `COM_QUERY` it is left to the PoC, which reports Go's 1064.
pub(super) fn ast_precheck(q: QueryStmt<'_>, allow_params: bool) -> Result<(), Reject> {
    let mut v = Walker::new(allow_params);
    let res = match q {
        QueryStmt::Select(sel) => ast_precheck_inner(sel, false, &mut v),
        QueryStmt::SetOpr(set) => set_opr_precheck_stmt(set, &mut v),
    };
    v.check(res)?;
    // Lazy statement read-TS resolution in `Session` retries planning after activating the
    // transaction when an uncorrelated subquery reads TiKV; any `@@tidb_current_ts` evaluated
    // before that subquery would see a non-zero TS instead of Go's 0. Keep the combination on
    // the PoC so results stay identical to Go.
    if v.has_subquery && v.reads_tidb_current_ts {
        return Err(Reject::reason(super::Reason::Ast(
            "tidb_current_ts with subquery",
        )));
    }
    Ok(())
}

fn with_precheck(w: &WithClause, v: &mut Walker) -> Result<(), &'static str> {
    if w.unported.is_some() {
        return Err("unported syntax");
    }
    for cte in &w.ctes {
        v.expr(&cte.query)?;
    }
    Ok(())
}

fn set_opr_precheck_stmt(set: &SetOprStmt, v: &mut Walker) -> Result<(), &'static str> {
    if let Some(w) = &set.with {
        with_precheck(w, v)?;
    }
    set_opr_precheck_list(&set.select_list, v)?;
    if let Some(o) = &set.order_by {
        for item in &o.items {
            v.expr(&item.expr)?;
        }
    }
    if let Some(l) = &set.limit {
        v.expr(&l.count)?;
        if let Some(o) = &l.offset {
            v.expr(o)?;
        }
    }
    Ok(())
}

fn set_opr_precheck_list(list: &SetOprSelectList, v: &mut Walker) -> Result<(), &'static str> {
    if let Some(w) = &list.with {
        with_precheck(w, v)?;
    }
    for node in &list.selects {
        match node {
            SetOprNode::Select(sel) => ast_precheck_inner(sel, true, v)?,
            SetOprNode::List(sub) => set_opr_precheck_list(sub, v)?,
            SetOprNode::Unported(_) => return Err("unported syntax"),
        }
    }
    if let Some(o) = &list.order_by {
        for item in &o.items {
            v.expr(&item.expr)?;
        }
    }
    if let Some(l) = &list.limit {
        v.expr(&l.count)?;
        if let Some(o) = &l.offset {
            v.expr(o)?;
        }
    }
    Ok(())
}

fn ast_precheck_inner(
    sel: &SelectStmt,
    in_set_opr: bool,
    v: &mut Walker,
) -> Result<(), &'static str> {
    if sel.kind != SelectStmtKind::Select {
        return Err("TABLE / VALUES statement");
    }
    if let Some(w) = &sel.with {
        with_precheck(w, v)?;
    }
    if !in_set_opr && sel.after_set_operator.is_some() {
        return Err("set operation");
    }
    if let Some(g) = &sel.group_by
        && g.rollup
    {
        return Err("WITH ROLLUP");
    }
    if !sel.window_specs.is_empty() {
        return Err("window");
    }
    if !v.allow_params
        && let Some(lock) = &sel.lock_info
        && (lock.lock_type != SelectLockType::None || lock.unported.is_some())
    {
        return Err("locking clause");
    }
    if sel.select_into_opt.is_some() {
        return Err("SELECT INTO");
    }
    if let Some(from) = &sel.from {
        table_refs(&from.table_refs, v)?;
    }
    for f in &sel.fields.fields {
        if let Some(e) = &f.expr {
            v.expr(e)?;
        }
    }
    if let Some(e) = &sel.where_ {
        v.expr(e)?;
    }
    if let Some(g) = &sel.group_by {
        for item in &g.items {
            v.expr(&item.expr)?;
        }
    }
    if let Some(h) = &sel.having {
        v.expr(&h.expr)?;
    }
    if let Some(o) = &sel.order_by {
        for item in &o.items {
            v.expr(&item.expr)?;
        }
    }
    if let Some(l) = &sel.limit {
        v.expr(&l.count)?;
        if let Some(o) = &l.offset {
            v.expr(o)?;
        }
    }
    Ok(())
}

/// Step 1–2 for `SHOW` statements (`specs/D12.12-show/spec.md` §1.5):
/// - Prepared `SHOW` (`allow_params == true`) stays on PoC (`Reason::Kind`).
/// - `SHOW VARIABLES` and non-`COUNT(*)` `SHOW WARNINGS` / `SHOW ERRORS` stay on PoC so
///   previous-statement diagnostics and existing PoC `SHOW` coverage remain untouched.
/// - All other parsed `SHOW` statements validate their `Table`, `Pattern`, `Where`, and
///   `Limit` expressions before entering the new stack (unported `ShowStmtType` variants
///   stop at `ExecutorBuilder::build_show` before `open` and fall back cleanly in `fallback`
///   mode).
pub(super) fn show_precheck(
    show: &tidb_parser::ast::ShowStmt,
    allow_params: bool,
    current_db: &str,
) -> Result<(), Reject> {
    use tidb_parser::ast::ShowStmtType as T;
    if allow_params {
        return Err(Reject::reason(super::Reason::Kind));
    }
    if show.unported.is_some() {
        return Err(Reject::reason(super::Reason::Ast("unported syntax")));
    }
    if show.tp == T::Variables
        || (matches!(show.tp, T::Warnings | T::Errors) && !show.count_warnings_or_errors)
    {
        return Err(Reject::reason(super::Reason::Kind));
    }
    let mut v = Walker::new(false);
    if let Some(t) = &show.table {
        table_name(t).map_err(|msg| Reject::reason(super::Reason::Ast(msg)))?;
        if matches!(
            show.tp,
            T::Columns
                | T::Index
                | T::CreateTable
                | T::CreateView
                | T::CreateSequence
                | T::TableNextRowId
        ) {
            let schema = if !t.schema.o.is_empty() {
                t.schema.o.as_str()
            } else if !show.db_name.is_empty() {
                show.db_name.as_str()
            } else {
                current_db
            };
            if schema.eq_ignore_ascii_case("information_schema")
                && tidb_infoschema::memtables::is_unported_information_schema_table(&t.name.o)
            {
                return Err(Reject::reason(super::Reason::Blocked("D06.6".to_owned())));
            }
        }
    }
    if let Some(pat) = &show.pattern {
        let res = v.expr(pat);
        v.check(res)?;
    }
    if let Some(w) = &show.where_ {
        let res = v.expr(w);
        v.check(res)?;
    }
    if let Some(l) = &show.limit {
        let res = v.expr(&l.count);
        v.check(res)?;
        if let Some(o) = &l.offset {
            let res = v.expr(o);
            v.check(res)?;
        }
    }
    if v.has_subquery && v.reads_tidb_current_ts {
        return Err(Reject::reason(super::Reason::Ast(
            "tidb_current_ts with subquery",
        )));
    }
    Ok(())
}

/// Step 1–2 for `SET` statements (`specs/D12.12-prepare/spec.md` §1.6):
/// - Any assignment touching a system variable (`v.is_system`) or unported syntax stays on the
///   PoC+sync path (`Reason::Kind`).
/// - Pure user-variable `SET @var = <expr>` statements route to the new stack after checking
///   each RHS expression with [`Walker`] (keeping `@a := ...` blocked inside any subquery body).
pub(super) fn set_precheck(
    set: &tidb_parser::ast::SetStmt,
    _allow_params: bool,
) -> Result<(), Reject> {
    if set.variables.is_empty()
        || set.variables.iter().any(|v| {
            v.is_system
                || v.unported.is_some()
                || v.name == tidb_parser::ast::SET_NAMES
                || v.name == tidb_parser::ast::SET_CHARSET
        })
    {
        return Err(Reject::reason(super::Reason::Kind));
    }
    // Admit `?` on the new stack for pure user-variable `SET`: the PoC rejects user variables
    // with 1235 before checking parameter markers, whereas the new stack's ported preprocessor
    // returns Go's exact 1149 (`syntax error, unexpected '?'`) in COM_QUERY and binds `?` in
    // COM_STMT_PREPARE.
    let mut v = Walker::new(true);
    for assign in &set.variables {
        let res = v.expr(&assign.value);
        v.check(res)?;
    }
    if v.has_subquery && v.reads_tidb_current_ts {
        return Err(Reject::reason(super::Reason::Ast(
            "tidb_current_ts with subquery",
        )));
    }
    Ok(())
}

/// Step 1–2 for text-protocol `PREPARE <name> FROM '...' | @var`.
///
/// Unported inner statements (DML/DDL) stop at `PrepareExec::next` before registering a
/// prepared statement (`id == 0`), resetting `executor_opened = false` for clean pre-open
/// `Blocked` handling.
pub(super) fn prepare_precheck(prep: &tidb_parser::ast::PrepareStmt) -> Result<(), Reject> {
    if let Some(var) = &prep.sql_var
        && (var.is_system || var.value.is_some())
    {
        return Err(Reject::reason(super::Reason::Ast("variable")));
    }
    Ok(())
}

/// Step 1–2 for text-protocol `EXECUTE <name> [USING @v1, ...]`.
pub(super) fn execute_precheck(exec: &tidb_parser::ast::ExecuteStmt) -> Result<(), Reject> {
    let mut v = Walker::new(false);
    for expr in &exec.using_vars {
        let res = v.expr(expr);
        v.check(res)?;
    }
    Ok(())
}

/// Guards prepared inner statements against retry-unsafe subquery shapes (`@var := ...` inside a
/// subquery body, or `@@tidb_current_ts` paired with a subquery) and unported `SHOW` / `SET` /
/// set-operation shapes when executed via text-protocol `EXECUTE`.
pub(super) fn check_prepared_inner_stmt(stmt: &Stmt, current_db: &str) -> Result<(), Reject> {
    match stmt {
        Stmt::Select(sel) => ast_precheck(QueryStmt::Select(sel), true),
        Stmt::SetOpr(set) => ast_precheck(QueryStmt::SetOpr(set), true),
        Stmt::Set(set) => set_precheck(set, true),
        Stmt::Show(show) => show_precheck(show, true, current_db),
        Stmt::Explain(ex) => check_prepared_inner_stmt(&ex.stmt, current_db),
        _ => Ok(()),
    }
}

/// FROM is base tables and derived tables, joined or not (VS-Join plan §4.1 rule b: joins route
/// to the new stack once their EXPLAIN and executors are ported, VSJ-07; derived tables since
/// VSJ-12). A derived table's `SELECT` is checked like the statement itself (no CTE, set
/// operation, window, ...); a derived set operation is rejected.
/// Subqueries in expressions (D09.6) are admitted and their inner `SELECT` goes through the
/// same check; unported subquery execution shapes (Apply / MaxOneRow / outer-semi / NAAJ)
/// return `Blocked` from the planner or executor builder before opening.
fn table_refs(j: &tidb_parser::ast::Join, v: &mut Walker) -> Result<(), &'static str> {
    match &j.left {
        Some(node) => result_set_node(node, v)?,
        None => return Err("unported syntax"),
    }
    if let Some(right) = &j.right {
        result_set_node(right, v)?;
    }
    if let Some(on) = &j.on {
        v.expr(&on.expr)?;
    }
    Ok(())
}

/// One side of a join: a base table (with or without an alias), a derived table or a nested
/// join.
fn result_set_node(n: &ResultSetNode, v: &mut Walker) -> Result<(), &'static str> {
    match n {
        ResultSetNode::TableName(t) => table_name(t),
        ResultSetNode::TableSource(ts) => match &ts.source {
            ResultSetNode::TableName(t) => table_name(t),
            ResultSetNode::Join(inner) => table_refs(inner, v),
            ResultSetNode::Select(sel) => ast_precheck_inner(sel, false, v),
            ResultSetNode::SetOpr(set) => set_opr_precheck_stmt(set, v),
            ResultSetNode::TableSource(_) | ResultSetNode::Unported(_) => Err("unported syntax"),
        },
        ResultSetNode::Join(inner) => table_refs(inner, v),
        ResultSetNode::Select(sel) => ast_precheck_inner(sel, false, v),
        ResultSetNode::SetOpr(set) => set_opr_precheck_stmt(set, v),
        ResultSetNode::Unported(_) => Err("unported syntax"),
    }
}

fn table_name(t: &TableName) -> Result<(), &'static str> {
    if t.as_of.is_some() {
        return Err("AS OF");
    }
    Ok(())
}

struct Walker {
    allow_params: bool,
    in_subquery: usize,
    has_subquery: bool,
    reads_tidb_current_ts: bool,
    unported_fn: Option<String>,
}

impl Walker {
    fn new(allow_params: bool) -> Self {
        Self {
            allow_params,
            in_subquery: 0,
            has_subquery: false,
            reads_tidb_current_ts: false,
            unported_fn: None,
        }
    }

    fn check(&mut self, res: Result<(), &'static str>) -> Result<(), Reject> {
        res.map_err(|msg| Reject::ast(msg, self.unported_fn.take()))
    }

    fn exprs<'a>(&mut self, es: impl IntoIterator<Item = &'a Expr>) -> Result<(), &'static str> {
        es.into_iter().try_for_each(|e| self.expr(e))
    }

    /// No window function or unported node; functions are in the new stack's registry;
    /// subqueries recurse into their inner `ResultSetNode` using the same precheck.
    ///
    /// TODO(VS1-22): operators (`a + b`, `a = b`) are left to the planner; the expression
    /// rewriter maps them to functions and returns `Blocked` for unported ones.
    fn expr(&mut self, e: &Expr) -> Result<(), &'static str> {
        match e {
            Expr::Subquery(sq) => {
                self.has_subquery = true;
                self.in_subquery += 1;
                let res = result_set_node(&sq.query, self);
                self.in_subquery -= 1;
                res
            }
            Expr::Exists(ex) => {
                self.has_subquery = true;
                self.in_subquery += 1;
                let res = self.expr(&ex.sel);
                self.in_subquery -= 1;
                res
            }
            Expr::CompareSubquery(cs) => {
                self.has_subquery = true;
                self.expr(&cs.l)?;
                self.in_subquery += 1;
                let res = self.expr(&cs.r);
                self.in_subquery -= 1;
                res
            }
            Expr::Aggregate(a) => {
                self.exprs(&a.args)?;
                if let Some(o) = &a.order {
                    for item in &o.items {
                        self.expr(&item.expr)?;
                    }
                }
                Ok(())
            }
            Expr::Window(_) => Err("window"),
            Expr::Unported(_) => Err("unported syntax"),
            Expr::ParamMarker(_) if !self.allow_params => Err("parameter marker"),
            Expr::FuncCall(f) => {
                let name = f.fn_name.l();
                if tidb_expression::builtin_registry::function_class(&name).is_none() {
                    self.unported_fn = Some(name);
                    return Err("function not ported");
                }
                if name == "tidb_current_tso" {
                    self.reads_tidb_current_ts = true;
                }
                self.exprs(&f.args)
            }
            Expr::PatternIn(p) => {
                self.expr(&p.expr)?;
                if let Some(sel) = &p.sel {
                    self.expr(sel)?;
                }
                self.exprs(&p.list)
            }
            Expr::Binary(b) => {
                self.expr(&b.l)?;
                self.expr(&b.r)
            }
            Expr::Unary(u) => self.expr(&u.v),
            Expr::FuncCast(c) => self.expr(&c.expr),
            Expr::Paren(e) => self.expr(e),
            Expr::PatternLike(p) => {
                self.expr(&p.expr)?;
                self.expr(&p.pattern)
            }
            Expr::PatternRegexp(p) => {
                self.expr(&p.expr)?;
                self.expr(&p.pattern)
            }
            Expr::Between(b) => {
                self.expr(&b.expr)?;
                self.expr(&b.left)?;
                self.expr(&b.right)
            }
            Expr::IsNull(i) => self.expr(&i.expr),
            Expr::IsTruth(i) => self.expr(&i.expr),
            Expr::Case(c) => {
                if let Some(v) = &c.value {
                    self.expr(v)?;
                }
                for w in &c.when_clauses {
                    self.expr(&w.expr)?;
                    self.expr(&w.result)?;
                }
                match &c.else_clause {
                    Some(e) => self.expr(e),
                    None => Ok(()),
                }
            }
            Expr::Row(r) => self.exprs(&r.values),
            Expr::SetCollation(s) => self.expr(&s.expr),
            // User-defined `@var` reads run on the new stack everywhere; outer-query `@var := expr`
            // assignments run at execution time (after any compile retries). Keeping user-variable
            // writes (`SetVar`) blocked inside subquery bodies preserves retry safety for
            // `EvalSubqueryFirstRow` (#929 lazy read-TS retry, SIEVE-miss retry, TiFlash replan).
            // System variables `@@var` run on the new stack (`expression_rewriter::rewrite_system_variable`),
            // except `@@tidb_current_ts` combined with a subquery (checked at the top level).
            Expr::Variable(v) if !v.is_system => {
                if let Some(val) = &v.value {
                    if self.in_subquery > 0 {
                        return Err("variable");
                    }
                    self.expr(val)?;
                }
                Ok(())
            }
            Expr::Variable(v) => {
                if v.is_system && v.name.eq_ignore_ascii_case("tidb_current_ts") {
                    self.reads_tidb_current_ts = true;
                }
                Ok(())
            }
            Expr::MatchAgainst(m) => self.expr(&m.against),
            Expr::Column(_)
            | Expr::Value(_)
            | Expr::ParamMarker(_)
            | Expr::Default(_)
            | Expr::Values(_)
            | Expr::TableName(_)
            | Expr::TimeUnit(_)
            | Expr::GetFormatSelector(_)
            | Expr::TrimDirection(_)
            | Expr::Position(_) => Ok(()),
        }
    }
}
