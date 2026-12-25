//! glue: refusal of the statements whose uncorrelated subqueries are unsafe to evaluate more
//! than once (#1627 R1-S4; support tracked in #1633).
//!
//! Go plans a statement once. tidb-rs may plan it again before anything runs: the lazy
//! statement read-TS (the first subquery that reads TiKV activates the transaction and the
//! statement is planned again), a SIEVE table-cache miss, an external schema lag, and the TiFlash
//! re-plan. An uncorrelated subquery is evaluated while planning (`EvalSubqueryFirstRow`), so
//! each retry evaluates it again. That is harmless for a pure read, but not for:
//!
//! - a function with a side effect inside a subquery (`SLEEP`, `GET_LOCK`, `RELEASE_LOCK`,
//!   `RELEASE_ALL_LOCKS`): it would sleep twice or take and release a lock twice;
//! - a user-variable assignment (`@v := ...`) inside a subquery: the second evaluation sees the
//!   value the first one wrote;
//! - `@@tidb_current_ts` (or `TIDB_CURRENT_TSO()`) in a statement with a subquery: an expression
//!   planned before the subquery activated the transaction reads Go's 0 on the first plan and
//!   the start TS on the retry.
//!
//! Such statements are refused with 1235 before planning, in text and prepared form (at
//! `PREPARE`, which also plans the statement). An assignment or a side-effect function outside
//! any subquery is not affected: it runs in the executor, after every retry.

use tidb_base::Error;
use tidb_base::dbterror::plannererrors::ErrNotSupportedYet;
use tidb_parser::ast;

/// The end of every refusal text of [`check_retry_safe_subqueries`] (each names "a subquery").
const REFUSAL_TAIL: &str = " on tidb-rs";

/// Whether `err` is a refusal of [`check_retry_safe_subqueries`]: a statement Go runs, which
/// shadow execution counts as unsupported, not as a mismatch.
// glue: classifier of the retry guard's 1235 (shadow verdicts)
pub fn is_retry_unsafe_error(err: &Error) -> bool {
    err.code() == tidb_base::errno::ErrNotSupportedYet as isize
        && String::from_utf8_lossy(&err.get_msg()).contains(&format!("a subquery{REFUSAL_TAIL}"))
}

/// The 1235 error for a statement whose subqueries are not safe to plan more than once, or
/// `None`. Only statements with a subquery can be refused, so callers may skip the walk when
/// the statement has none.
// glue: compile-retry safety of uncorrelated subqueries (#1633)
pub fn check_retry_safe_subqueries(stmt: &ast::Stmt) -> Result<(), Error> {
    let mut w = Walker::default();
    w.stmt(stmt);
    let what = match w.unsafe_in_subquery {
        Some(what) => what,
        None if w.has_subquery && w.reads_current_ts => {
            "@@tidb_current_ts or TIDB_CURRENT_TSO() together with a subquery".to_owned()
        }
        None => return Ok(()),
    };
    Err(ErrNotSupportedYet
        .gen_with_stack_by_args(tidb_base::go_args![format!("{what}{REFUSAL_TAIL}")]))
}

#[derive(Default)]
struct Walker {
    in_subquery: usize,
    has_subquery: bool,
    reads_current_ts: bool,
    /// The first side effect found inside a subquery.
    unsafe_in_subquery: Option<String>,
}

impl Walker {
    fn stmt(&mut self, stmt: &ast::Stmt) {
        match stmt {
            ast::Stmt::Select(sel) => self.select(sel),
            ast::Stmt::SetOpr(set) => self.set_opr(set),
            ast::Stmt::Explain(ex) => self.stmt(&ex.stmt),
            ast::Stmt::Trace(tr) => self.stmt(&tr.stmt),
            ast::Stmt::Show(show) => {
                self.opt_expr(show.pattern.as_ref());
                self.opt_expr(show.where_.as_ref());
                self.limit(show.limit.as_deref());
                self.limit(show.show_profile_limit.as_deref());
            }
            ast::Stmt::Admin(admin) => self.opt_expr(admin.where_.as_ref()),
            ast::Stmt::Set(set) => set.variables.iter().for_each(|v| self.expr(&v.value)),
            ast::Stmt::Do(do_stmt) => do_stmt.exprs.iter().for_each(|e| self.expr(e)),
            _ => {}
        }
    }

    fn with(&mut self, w: Option<&ast::WithClause>) {
        // A CTE body is planned like a derived table: its subqueries are evaluated while
        // planning, its own SELECT is not.
        for cte in w.iter().flat_map(|w| &w.ctes) {
            match &cte.query {
                ast::Expr::Subquery(sq) => self.result_set(&sq.query),
                other => self.expr(other),
            }
        }
    }

    fn select(&mut self, sel: &ast::SelectStmt) {
        self.with(sel.with.as_deref());
        for row in &sel.lists {
            row.values.iter().for_each(|e| self.expr(e));
        }
        if let Some(from) = &sel.from {
            self.join(&from.table_refs);
        }
        for f in &sel.fields.fields {
            self.opt_expr(f.expr.as_ref());
        }
        self.opt_expr(sel.where_.as_ref());
        for item in sel.group_by.iter().flat_map(|g| &g.items) {
            self.expr(&item.expr);
        }
        if let Some(h) = &sel.having {
            self.expr(&h.expr);
        }
        for spec in &sel.window_specs {
            self.window_spec(spec);
        }
        self.order_by(sel.order_by.as_deref());
        self.limit(sel.limit.as_deref());
    }

    fn set_opr(&mut self, set: &ast::SetOprStmt) {
        self.with(set.with.as_deref());
        self.set_opr_list(&set.select_list);
        self.order_by(set.order_by.as_deref());
        self.limit(set.limit.as_deref());
    }

    fn set_opr_list(&mut self, list: &ast::SetOprSelectList) {
        self.with(list.with.as_deref());
        for node in &list.selects {
            match node {
                ast::SetOprNode::Select(sel) => self.select(sel),
                ast::SetOprNode::List(sub) => self.set_opr_list(sub),
                ast::SetOprNode::Unported(_) => {}
            }
        }
        self.order_by(list.order_by.as_deref());
        self.limit(list.limit.as_deref());
    }

    fn join(&mut self, j: &ast::Join) {
        if let Some(l) = &j.left {
            self.result_set(l);
        }
        if let Some(r) = &j.right {
            self.result_set(r);
        }
        if let Some(on) = &j.on {
            self.expr(&on.expr);
        }
    }

    fn result_set(&mut self, n: &ast::ResultSetNode) {
        match n {
            ast::ResultSetNode::TableSource(ts) => self.result_set(&ts.source),
            ast::ResultSetNode::Join(j) => self.join(j),
            ast::ResultSetNode::Select(sel) => self.select(sel),
            ast::ResultSetNode::SetOpr(set) => self.set_opr(set),
            ast::ResultSetNode::TableName(_) | ast::ResultSetNode::Unported(_) => {}
        }
    }

    fn window_spec(&mut self, spec: &ast::WindowSpec) {
        for item in spec.partition_by.iter().flat_map(|p| &p.items) {
            self.expr(&item.expr);
        }
        self.order_by(spec.order_by.as_deref());
        if let Some(f) = &spec.frame {
            self.opt_expr(f.extent.start.expr.as_ref());
            self.opt_expr(f.extent.end.expr.as_ref());
        }
    }

    fn order_by(&mut self, o: Option<&ast::OrderByClause>) {
        for item in o.iter().flat_map(|o| &o.items) {
            self.expr(&item.expr);
        }
    }

    fn limit(&mut self, l: Option<&ast::Limit>) {
        if let Some(l) = l {
            self.expr(&l.count);
            self.opt_expr(l.offset.as_ref());
        }
    }

    fn opt_expr(&mut self, e: Option<&ast::Expr>) {
        if let Some(e) = e {
            self.expr(e);
        }
    }

    fn subquery(&mut self, f: impl FnOnce(&mut Self)) {
        self.has_subquery = true;
        self.in_subquery += 1;
        f(self);
        self.in_subquery -= 1;
    }

    fn side_effect(&mut self, what: impl FnOnce() -> String) {
        if self.in_subquery > 0 && self.unsafe_in_subquery.is_none() {
            self.unsafe_in_subquery = Some(what());
        }
    }

    fn expr(&mut self, e: &ast::Expr) {
        match e {
            ast::Expr::Subquery(sq) => self.subquery(|w| w.result_set(&sq.query)),
            ast::Expr::Exists(ex) => self.subquery(|w| w.expr(&ex.sel)),
            ast::Expr::CompareSubquery(cs) => {
                self.expr(&cs.l);
                self.subquery(|w| w.expr(&cs.r));
            }
            ast::Expr::FuncCall(f) => {
                let name = f.fn_name.l();
                match name.as_str() {
                    "sleep" | "get_lock" | "release_lock" | "release_all_locks" => {
                        self.side_effect(|| format!("{}() inside a subquery", name.to_uppercase()));
                    }
                    "tidb_current_tso" => self.reads_current_ts = true,
                    _ => {}
                }
                f.args.iter().for_each(|a| self.expr(a));
            }
            ast::Expr::Variable(v) if v.is_system => {
                if v.name.eq_ignore_ascii_case("tidb_current_ts") {
                    self.reads_current_ts = true;
                }
            }
            ast::Expr::Variable(v) => {
                if let Some(val) = &v.value {
                    self.side_effect(|| "a user variable assignment inside a subquery".to_owned());
                    self.expr(val);
                }
            }
            ast::Expr::Aggregate(a) => {
                a.args.iter().for_each(|e| self.expr(e));
                self.order_by(a.order.as_deref());
            }
            ast::Expr::Window(w) => {
                w.args.iter().for_each(|e| self.expr(e));
                self.window_spec(&w.spec);
            }
            ast::Expr::PatternIn(p) => {
                self.expr(&p.expr);
                self.opt_expr(p.sel.as_ref());
                p.list.iter().for_each(|e| self.expr(e));
            }
            ast::Expr::Binary(b) => {
                self.expr(&b.l);
                self.expr(&b.r);
            }
            ast::Expr::Unary(u) => self.expr(&u.v),
            ast::Expr::FuncCast(c) => self.expr(&c.expr),
            ast::Expr::Paren(e) => self.expr(e),
            ast::Expr::PatternLike(p) => {
                self.expr(&p.expr);
                self.expr(&p.pattern);
            }
            ast::Expr::PatternRegexp(p) => {
                self.expr(&p.expr);
                self.expr(&p.pattern);
            }
            ast::Expr::Between(b) => {
                self.expr(&b.expr);
                self.expr(&b.left);
                self.expr(&b.right);
            }
            ast::Expr::IsNull(i) => self.expr(&i.expr),
            ast::Expr::IsTruth(i) => self.expr(&i.expr),
            ast::Expr::Case(c) => {
                self.opt_expr(c.value.as_ref());
                for w in &c.when_clauses {
                    self.expr(&w.expr);
                    self.expr(&w.result);
                }
                self.opt_expr(c.else_clause.as_ref());
            }
            ast::Expr::Row(r) => r.values.iter().for_each(|e| self.expr(e)),
            ast::Expr::SetCollation(s) => self.expr(&s.expr),
            ast::Expr::MatchAgainst(m) => self.expr(&m.against),
            ast::Expr::Column(_)
            | ast::Expr::Value(_)
            | ast::Expr::ParamMarker(_)
            | ast::Expr::Default(_)
            | ast::Expr::Values(_)
            | ast::Expr::TableName(_)
            | ast::Expr::TimeUnit(_)
            | ast::Expr::GetFormatSelector(_)
            | ast::Expr::TrimDirection(_)
            | ast::Expr::Position(_)
            | ast::Expr::Unported(_) => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{check_retry_safe_subqueries, is_retry_unsafe_error};

    #[test]
    fn classifies_its_own_refusals_only() {
        for sql in [
            "SELECT (SELECT SLEEP(0))",
            "SELECT (SELECT @v := 1)",
            "SELECT @@tidb_current_ts, (SELECT 1)",
        ] {
            let parsed = tidb_parser::parse(sql, &Default::default()).unwrap();
            let err = check_retry_safe_subqueries(&parsed.stmts[0]).unwrap_err();
            assert!(is_retry_unsafe_error(&err), "{sql}: {err}");
        }
        let other = tidb_base::dbterror::plannererrors::ErrNotSupportedYet
            .gen_with_stack_by_args(tidb_base::go_args!["something else"]);
        assert!(!is_retry_unsafe_error(&other));
    }

    fn check(sql: &str) -> Result<(), String> {
        let parsed = tidb_parser::parse(sql, &Default::default()).unwrap();
        check_retry_safe_subqueries(&parsed.stmts[0]).map_err(|e| e.to_string())
    }

    #[test]
    fn refuses_side_effects_inside_subqueries() {
        for (sql, what) in [
            ("SELECT (SELECT SLEEP(0))", "SLEEP() inside a subquery"),
            (
                "SELECT 1 FROM t WHERE a IN (SELECT GET_LOCK('l', 0))",
                "GET_LOCK() inside a subquery",
            ),
            (
                "SELECT EXISTS (SELECT RELEASE_LOCK('l'))",
                "RELEASE_LOCK() inside a subquery",
            ),
            (
                "SELECT 1 > ALL (SELECT RELEASE_ALL_LOCKS())",
                "RELEASE_ALL_LOCKS() inside a subquery",
            ),
            (
                "SELECT * FROM (SELECT (SELECT SLEEP(0))) d",
                "SLEEP() inside a subquery",
            ),
            (
                "SELECT (SELECT @v := 1)",
                "a user variable assignment inside a subquery",
            ),
            (
                "SET @a = (SELECT @v := 1)",
                "a user variable assignment inside a subquery",
            ),
            ("DO (SELECT SLEEP(0))", "SLEEP() inside a subquery"),
            (
                "SHOW TABLES WHERE Tables_in_test IN (SELECT SLEEP(0))",
                "SLEEP() inside a subquery",
            ),
            (
                "ADMIN SHOW DDL JOBS WHERE JOB_ID = (SELECT GET_LOCK('l', 0))",
                "GET_LOCK() inside a subquery",
            ),
            (
                "EXPLAIN SELECT (SELECT SLEEP(0))",
                "SLEEP() inside a subquery",
            ),
            (
                "SELECT 1 UNION SELECT (SELECT SLEEP(0))",
                "SLEEP() inside a subquery",
            ),
            (
                "WITH c AS (SELECT (SELECT SLEEP(0)) x) SELECT * FROM c",
                "SLEEP() inside a subquery",
            ),
            (
                "SELECT @@tidb_current_ts, (SELECT 1)",
                "@@tidb_current_ts or TIDB_CURRENT_TSO() together with a subquery",
            ),
            (
                "SELECT TIDB_CURRENT_TSO() FROM t WHERE EXISTS (SELECT 1)",
                "@@tidb_current_ts or TIDB_CURRENT_TSO() together with a subquery",
            ),
        ] {
            let err = check(sql).expect_err(sql);
            assert!(
                err.contains(&format!("'{what} on tidb-rs'")),
                "{sql}: {err}"
            );
            assert!(err.contains("1235"), "{sql}: {err}");
        }
    }

    #[test]
    fn admits_what_runs_after_every_retry() {
        for sql in [
            "SELECT SLEEP(0)",
            "SELECT GET_LOCK('l', 0), RELEASE_LOCK('l')",
            "SELECT @v := 1",
            "SELECT @v := a FROM t WHERE a IN (SELECT 1)",
            "SELECT @@tidb_current_ts",
            "SELECT TIDB_CURRENT_TSO()",
            "SELECT (SELECT @v)",
            // A derived table runs in the executor, not while planning.
            "SELECT * FROM (SELECT SLEEP(0), @v := 1) d",
            "WITH c AS (SELECT SLEEP(0)) SELECT * FROM c",
            "SELECT (SELECT @@sql_mode)",
            "SET @a = SLEEP(0)",
            "DO SLEEP(0)",
        ] {
            assert_eq!(check(sql), Ok(()), "{sql}");
        }
    }
}
