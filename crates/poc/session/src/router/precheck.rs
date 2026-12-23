//! Steps 1 and 2 of the routing order (VS1 plan §4.3): the statement kind and the AST
//! pre-check. A cheap syntactic filter only: it sends obvious non-VS1 statements to the PoC
//! without entering the new planner, and carries no semantics. Anything it lets through can
//! still come back from the planner as `Blocked`.

use tidb_parser::ast::{
    Expr, ResultSetNode, SelectLockType, SelectStmt, SelectStmtKind, SetOprNode, SetOprSelectList,
    SetOprStmt, Stmt, WithClause,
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
        Stmt::Trace(trace) if !allow_params => match &trace.stmt {
            Stmt::Select(sel) => Some(QueryStmt::Select(sel)),
            Stmt::SetOpr(set) => Some(QueryStmt::SetOpr(set)),
            _ => None,
        },
        _ => None,
    }
}

/// Unported function names collected when the AST precheck rejects a statement on
/// `Reason::Ast("function not ported")` (#983):
/// - `first`: first unported function encountered in AST order (used when the new stack itself
///   refuses the statement inside an active new-stack transaction);
/// - `for_poc`: unported function to attribute when the PoC refuses the statement with a
///   misleading 1235 — `Some` for the first unported function the PoC does not support as a
///   standalone 0-arg call, or the first PoC-supported 0-arg function nested inside a ported outer
///   function; `None` when every unported function in the statement is a top-level PoC-supported
///   0-arg function (in which case any PoC 1235 came from something else and must not be
///   overwritten).
#[derive(Clone, Debug)]
pub(super) struct UnportedFnInfo {
    pub first: String,
    pub for_poc: Option<String>,
}

/// Result of a failed step 1–2 precheck: the routing [`super::Reason`] plus, when the AST
/// precheck rejected an unported function call, the collected unported function names (#983).
pub(super) struct Reject {
    pub reason: super::Reason,
    pub unported_fn: Option<UnportedFnInfo>,
}

impl Reject {
    pub(super) fn reason(reason: super::Reason) -> Self {
        Self {
            reason,
            unported_fn: None,
        }
    }

    fn unported_fn(info: UnportedFnInfo) -> Self {
        Self {
            reason: super::Reason::Ast("function not ported"),
            unported_fn: Some(info),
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
    v.finish(res)?;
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
        return v.reject("unported syntax");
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
            SetOprNode::Unported(_) => return v.reject("unported syntax"),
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

fn window_spec(spec: &tidb_parser::ast::WindowSpec, v: &mut Walker) -> Result<(), &'static str> {
    if spec.unported.is_some() {
        return v.reject("unported syntax");
    }
    if let Some(p) = &spec.partition_by {
        for item in &p.items {
            v.expr(&item.expr)?;
        }
    }
    if let Some(o) = &spec.order_by {
        for item in &o.items {
            v.expr(&item.expr)?;
        }
    }
    if let Some(f) = &spec.frame {
        if let Some(e) = &f.extent.start.expr {
            v.expr(e)?;
        }
        if let Some(e) = &f.extent.end.expr {
            v.expr(e)?;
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
        return v.reject("TABLE / VALUES statement");
    }
    if let Some(w) = &sel.with {
        with_precheck(w, v)?;
    }
    if !in_set_opr && sel.after_set_operator.is_some() {
        return v.reject("set operation");
    }
    for spec in &sel.window_specs {
        window_spec(spec, v)?;
    }
    if !v.allow_params
        && let Some(lock) = &sel.lock_info
        && (lock.lock_type != SelectLockType::None || lock.unported.is_some())
    {
        return v.reject("locking clause");
    }
    if sel.select_into_opt.is_some() {
        return v.reject("SELECT INTO");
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
/// - Non-`COUNT(*)` `SHOW WARNINGS` / `SHOW ERRORS` stay on the router/PoC warnings path so
///   previous-statement diagnostics remain intact (`SHOW [GLOBAL|SESSION] VARIABLES` routes to
///   the new stack's `ShowExec::fetch_show_variables`).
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
    if matches!(show.tp, T::Warnings | T::Errors) && !show.count_warnings_or_errors {
        return Err(Reject::reason(super::Reason::Kind));
    }
    let mut v = Walker::new(false);
    if let Some(t) = &show.table
        && matches!(
            show.tp,
            T::Columns
                | T::Index
                | T::CreateTable
                | T::CreateView
                | T::CreateSequence
                | T::TableNextRowId
        )
    {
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
    if let Some(pat) = &show.pattern {
        v.step(pat)?;
    }
    if let Some(w) = &show.where_ {
        v.step(w)?;
    }
    if let Some(l) = &show.limit {
        v.step(&l.count)?;
        if let Some(o) = &l.offset {
            v.step(o)?;
        }
    }
    v.finish(Ok(()))?;
    if v.has_subquery && v.reads_tidb_current_ts {
        return Err(Reject::reason(super::Reason::Ast(
            "tidb_current_ts with subquery",
        )));
    }
    Ok(())
}

/// Step 1–2 for read-only `ADMIN SHOW` statements (`D12.12 Slice 4`):
/// - Prepared `ADMIN SHOW` (`allow_params == true`) stays on PoC (`Reason::Kind`).
/// - Validates any `WHERE` expression on `ADMIN SHOW DDL JOBS [num] WHERE ...`.
pub(super) fn admin_precheck(
    admin: &tidb_parser::ast::AdminStmt,
    allow_params: bool,
) -> Result<(), Reject> {
    if allow_params {
        return Err(Reject::reason(super::Reason::Kind));
    }
    if let Some(w) = &admin.where_ {
        let mut v = Walker::new(false);
        v.step(w)?;
        v.finish(Ok(()))?;
    }
    Ok(())
}

/// Step 1–2 for `SET` statements (`specs/D12.12-prepare/spec.md` §1.6, `specs/D12.12-set`
/// §3.2 & §3.4):
/// - An assignment `set_stmt_unported` refuses (GLOBAL, legacy instance scope, stale-read
///   variables) keeps the statement on the PoC+sync path (`Reason::Kind`).
/// - All other statements (user variables, all session-scope system variables, `SET NAMES` /
///   `SET CHARACTER SET`, `SET TRANSACTION`) route to the new stack after checking each RHS
///   expression with [`Walker`] (keeping `@a := ...` blocked inside any subquery body).
pub(super) fn set_precheck(
    set: &tidb_parser::ast::SetStmt,
    _allow_params: bool,
) -> Result<(), Reject> {
    // System-variable SET (D12.12 SET2, `specs/D12.12-set` §3.2 & §3.4): an assignment the
    // planner refuses (`set_stmt_unported`: GLOBAL, instance scope, stale-read variables) keeps
    // the whole statement on the PoC. All session-scope system variables, `SET NAMES` / `SET
    // CHARACTER SET`, removed variables (ignored) and unknown names (1193) run on the new stack;
    // the router copies PoC-visible changes back (`Router::sync_set_back`) and guards PoC
    // fallback whenever any unsynced session variable differs from its compile-time default.
    if set.variables.is_empty()
        || set
            .variables
            .iter()
            .any(|v| tidb_planner::core::planbuilder::set_stmt_unported(v).is_some())
    {
        return Err(Reject::reason(super::Reason::Kind));
    }
    // Admit `?` on the new stack for pure user-variable `SET`: the PoC rejects user variables
    // with 1235 before checking parameter markers, whereas the new stack's ported preprocessor
    // returns Go's exact 1149 (`syntax error, unexpected '?'`) in COM_QUERY and binds `?` in
    // COM_STMT_PREPARE.
    let mut v = Walker::new(true);
    for assign in &set.variables {
        v.step(&assign.value)?;
    }
    v.finish(Ok(()))?;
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
        v.step(expr)?;
    }
    v.finish(Ok(()))
}

/// Guards prepared inner statements against retry-unsafe subquery shapes (`@var := ...` inside a
/// subquery body, or `@@tidb_current_ts` paired with a subquery) and unported `SHOW` / `SET` /
/// set-operation shapes when executed via text-protocol `EXECUTE`.
pub(super) fn do_precheck(
    do_stmt: &tidb_parser::ast::DoStmt,
    allow_params: bool,
) -> Result<(), Reject> {
    let mut v = Walker::new(allow_params);
    for expr in &do_stmt.exprs {
        v.step(expr)?;
    }
    Ok(())
}

pub(super) fn check_prepared_inner_stmt(stmt: &Stmt, current_db: &str) -> Result<(), Reject> {
    match stmt {
        Stmt::Select(sel) => ast_precheck(QueryStmt::Select(sel), true),
        Stmt::SetOpr(set) => ast_precheck(QueryStmt::SetOpr(set), true),
        Stmt::Set(set) => set_precheck(set, true),
        Stmt::Show(show) => show_precheck(show, true, current_db),
        Stmt::Admin(admin) => admin_precheck(admin, true),
        Stmt::Do(do_stmt) => do_precheck(do_stmt, true),
        Stmt::ExplainFor(_) => Ok(()),
        Stmt::CreateBinding(_) | Stmt::DropBinding(_) | Stmt::SetBinding(_) => {
            Err(Reject::reason(super::Reason::Kind))
        }
        Stmt::Explain(ex) => check_prepared_inner_stmt(&ex.stmt, current_db),
        Stmt::Trace(tr) => check_prepared_inner_stmt(&tr.stmt, current_db),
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
        None => return v.reject("unported syntax"),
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
/// join. A base table with `AS OF TIMESTAMP` is admitted (D05.4 stale read spec §4 SR3: the
/// new stack runs the stale read, and the router never falls back to the PoC for it,
/// [`super::Router::stale_read_as_of`]).
fn result_set_node(n: &ResultSetNode, v: &mut Walker) -> Result<(), &'static str> {
    match n {
        ResultSetNode::TableName(_) => Ok(()),
        ResultSetNode::TableSource(ts) => match &ts.source {
            ResultSetNode::TableName(_) => Ok(()),
            ResultSetNode::Join(inner) => table_refs(inner, v),
            ResultSetNode::Select(sel) => ast_precheck_inner(sel, false, v),
            ResultSetNode::SetOpr(set) => set_opr_precheck_stmt(set, v),
            ResultSetNode::TableSource(_) | ResultSetNode::Unported(_) => {
                v.reject("unported syntax")
            }
        },
        ResultSetNode::Join(inner) => table_refs(inner, v),
        ResultSetNode::Select(sel) => ast_precheck_inner(sel, false, v),
        ResultSetNode::SetOpr(set) => set_opr_precheck_stmt(set, v),
        ResultSetNode::Unported(_) => v.reject("unported syntax"),
    }
}

struct Walker {
    allow_params: bool,
    in_subquery: usize,
    has_subquery: bool,
    reads_tidb_current_ts: bool,
    ported_fn_depth: usize,
    first_unported: Option<String>,
    first_non_poc_0arg: Option<String>,
    first_nested_poc_0arg: Option<String>,
}

impl Walker {
    fn new(allow_params: bool) -> Self {
        Self {
            allow_params,
            in_subquery: 0,
            has_subquery: false,
            reads_tidb_current_ts: false,
            ported_fn_depth: 0,
            first_unported: None,
            first_non_poc_0arg: None,
            first_nested_poc_0arg: None,
        }
    }

    /// Returns `Err(msg)` unless an earlier unported function was already recorded, in which case
    /// walking continues so later unported functions in the statement are still collected while
    /// keeping the original `"function not ported"` routing reason.
    fn reject(&self, msg: &'static str) -> Result<(), &'static str> {
        if self.first_unported.is_some() {
            Ok(())
        } else {
            Err(msg)
        }
    }

    fn record_unported_fn(&mut self, name: String, poc_0arg: bool, nested_in_ported: bool) {
        if !poc_0arg && self.first_non_poc_0arg.is_none() {
            self.first_non_poc_0arg = Some(name.clone());
        } else if poc_0arg && nested_in_ported && self.first_nested_poc_0arg.is_none() {
            self.first_nested_poc_0arg = Some(name.clone());
        }
        if self.first_unported.is_none() {
            self.first_unported = Some(name);
        }
    }

    fn step(&mut self, e: &Expr) -> Result<(), Reject> {
        self.expr(e)
            .map_err(|msg| Reject::reason(super::Reason::Ast(msg)))
    }

    fn finish(&mut self, res: Result<(), &'static str>) -> Result<(), Reject> {
        res.map_err(|msg| Reject::reason(super::Reason::Ast(msg)))?;
        if let Some(first) = self.first_unported.take() {
            let for_poc = self
                .first_non_poc_0arg
                .take()
                .or_else(|| self.first_nested_poc_0arg.take());
            return Err(Reject::unported_fn(UnportedFnInfo { first, for_poc }));
        }
        Ok(())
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
            Expr::Window(w) => {
                self.exprs(&w.args)?;
                window_spec(&w.spec, self)
            }
            Expr::Unported(_) => self.reject("unported syntax"),
            Expr::ParamMarker(_) if !self.allow_params => self.reject("parameter marker"),
            Expr::FuncCall(f) => {
                let name = f.fn_name.l();
                // Only reject genuine Go v8.5.8 built-ins that are registered in Go's `funcs` map
                // (`lookup().is_some()`) yet not ported (`function_class().is_none()`).
                // - `NULLIF` is absent from `funcs` because Go and tidb-rs rewrite it in
                //   `expression_rewriter`, so it routes to the new stack.
                // - Schema-qualified calls (`db.fn()`) and functions absent from Go v8.5.8's
                //   `funcs` (e.g. `uuid_version`, `uuid_timestamp`) route to the new stack and
                //   return Go's exact 1305 (`FUNCTION <db>.<name> does not exist`) or 1046.
                if f.schema.o.is_empty()
                    && tidb_expression::builtin_registry::lookup(&name).is_some()
                    && tidb_expression::builtin_registry::function_class(&name).is_none()
                {
                    let poc_0arg =
                        f.args.is_empty() && crate::constant::is_poc_supported_func(&name);
                    let nested = self.ported_fn_depth > 0;
                    self.record_unported_fn(name, poc_0arg, nested);
                    return self.exprs(&f.args);
                }
                if name == "tidb_current_tso" {
                    self.reads_tidb_current_ts = true;
                }
                // Side-effecting functions inside subqueries must remain off the new stack so
                // compile-time retry (`EvalSubqueryFirstRow` after lazy `GetStmtReadTS`, SIEVE
                // cache miss, or TiFlash replan) cannot replay side effects (wall-clock sleep or
                // advisory lock mutations).
                if self.in_subquery > 0
                    && matches!(
                        name.as_str(),
                        "sleep" | "get_lock" | "release_lock" | "release_all_locks"
                    )
                {
                    self.reject("side-effecting function in subquery")?;
                }
                self.ported_fn_depth += 1;
                let res = self.exprs(&f.args);
                self.ported_fn_depth -= 1;
                res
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
                        return self.reject("variable");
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
