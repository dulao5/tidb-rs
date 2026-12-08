//! SQL-binding normalization and table-name collection helpers over the parsed AST.
//!
//! Used by the `D13.2` binding-fallback check (Option 2 of `#832`) to match statements
//! against enabled global bindings in `mysql.bind_info` with the same normalization and
//! fuzzy table-name rules as Go TiDB v8.5.8 (`pkg/bindinfo/norm/normalize.go` and
//! `pkg/bindinfo/binding_match.go:CollectTableNames`).

use crate::ast::{
    ByItem, Expr, Join, ResultSetNode, SelectStmt, SetOprNode, SetOprStmt, Stmt, TableName,
    WithClause,
};
use crate::digester::{digest_normalized, normalize_digest_for_binding};

/// Normalizes a statement AST for SQL binding lookup, returning `(normalized_sql, sha256_hex)`.
///
/// Mirrors Go's `pkg/bindinfo/norm/normalize.go:NormalizeStmtForBinding`:
/// - Only `SELECT`, set operations (`UNION`/`EXCEPT`/`INTERSECT`), and `EXPLAIN` wrapping them
///   participate in SQL binding lookup on the read-only stack; other statements return `None`.
/// - When `fuzzy` is `false`, unqualified non-CTE table names are qualified with `default_db`
///   (`RestoreWithDefaultDB`).
/// - When `fuzzy` is `true`, schema names are stripped (`RestoreWithoutDB`) for fuzzy matching.
// glue: D13.2 binding-fallback normalization helper (mirrors pkg/bindinfo/norm/normalize.go)
pub fn normalize_stmt_for_binding(
    stmt: &Stmt,
    default_db: &str,
    fuzzy: bool,
) -> Option<(String, String)> {
    let normalize_one = |s: &Stmt| -> Option<(String, String)> {
        let restored = if fuzzy {
            s.restore_without_db().ok()?
        } else {
            s.restore_with_default_db(default_db).ok()?
        };
        let (norm, digest) = normalize_digest_for_binding(&restored);
        Some((norm, digest.string().to_owned()))
    };

    match stmt {
        Stmt::Explain(ex) => match &ex.stmt {
            Stmt::Select(_) => normalize_one(&ex.stmt),
            Stmt::SetOpr(_) => {
                // Mirrors Go `normalize.go:90-105`: restore/normalize EXPLAIN SetOpr, then
                // slice from the first `select` or `(` (whichever comes earlier).
                let (norm_explain, _) = normalize_one(stmt)?;
                let sel_idx = norm_explain.find("select");
                let paren_idx = norm_explain.find('(');
                let idx = match (sel_idx, paren_idx) {
                    (Some(s), Some(p)) if p < s => Some(p),
                    (Some(s), _) => Some(s),
                    (None, _) => None,
                };
                match idx {
                    None => {
                        let d = digest_normalized(&norm_explain);
                        Some((norm_explain, d.string().to_owned()))
                    }
                    Some(i) => {
                        let sliced = norm_explain[i..].to_owned();
                        let d = digest_normalized(&sliced);
                        Some((sliced, d.string().to_owned()))
                    }
                }
            }
            _ => None,
        },
        Stmt::Select(_) | Stmt::SetOpr(_) => normalize_one(stmt),
        _ => None,
    }
}

/// Collects all `(schema_lower, table_lower)` references from a statement AST in Go `Accept`
/// pre-order, mirroring `pkg/bindinfo/binding_match.go:CollectTableNames`.
// glue: D13.2 binding-fallback table-name collector (mirrors pkg/bindinfo.CollectTableNames)
pub fn collect_table_names(stmt: &Stmt) -> Vec<(String, String)> {
    let mut out = Vec::new();
    let _ = walk_stmt(stmt, &mut out, false);
    out
}

/// Like [`collect_table_names`], but fails closed (`None`) whenever the statement is not a
/// `SELECT` / set-operation / `EXPLAIN` or contains any unported AST placeholder whose children
/// cannot be inspected (used by `ShowExec.fetchShowBind`'s `visibleChecker` so unported DML
/// bindings never bypass `SelectPriv` filtering).
// glue: fail-closed AST table-name collector for ShowExec.fetchShowBind visibleChecker
pub fn collect_table_names_checked(stmt: &Stmt) -> Option<Vec<(String, String)>> {
    let mut out = Vec::new();
    walk_stmt(stmt, &mut out, true).then_some(out)
}

fn push_table_name(tn: &TableName, out: &mut Vec<(String, String)>) {
    // Match Go `pkg/bindinfo/binding_match.go:164-168` and `pkg/executor/show.go:310-326`:
    // return `skipChildren = true` on `*ast.TableName`, so subqueries inside
    // `AS OF TIMESTAMP (...)` are not visited here.
    out.push((tn.schema.l(), tn.name.l()));
}

fn walk_stmt(stmt: &Stmt, out: &mut Vec<(String, String)>, checked: bool) -> bool {
    match stmt {
        Stmt::Select(s) => walk_select(s, out, checked),
        Stmt::SetOpr(s) => walk_set_opr(s, out, checked),
        Stmt::Explain(e) => walk_stmt(&e.stmt, out, checked),
        _ => !checked,
    }
}

fn walk_with(w: &WithClause, out: &mut Vec<(String, String)>, checked: bool) -> bool {
    if checked && w.unported.is_some() {
        return false;
    }
    for cte in &w.ctes {
        if !walk_expr(&cte.query, out, checked) {
            return false;
        }
    }
    true
}

fn walk_window_spec(
    ws: &crate::ast::WindowSpec,
    out: &mut Vec<(String, String)>,
    checked: bool,
) -> bool {
    if checked && ws.unported.is_some() {
        return false;
    }
    if let Some(pb) = &ws.partition_by
        && !walk_by_items(&pb.items, out, checked)
    {
        return false;
    }
    if let Some(ob) = &ws.order_by
        && !walk_by_items(&ob.items, out, checked)
    {
        return false;
    }
    if let Some(frame) = &ws.frame {
        if let Some(e) = &frame.extent.start.expr
            && !walk_expr(e, out, checked)
        {
            return false;
        }
        if let Some(e) = &frame.extent.end.expr
            && !walk_expr(e, out, checked)
        {
            return false;
        }
    }
    true
}

fn walk_select(s: &SelectStmt, out: &mut Vec<(String, String)>, checked: bool) -> bool {
    // Match Go `SelectStmt.Accept` order:
    // With -> Fields -> From -> Where -> GroupBy -> Having -> Lists -> WindowSpecs -> OrderBy -> Limit -> LockInfo.Tables
    if let Some(w) = &s.with
        && !walk_with(w, out, checked)
    {
        return false;
    }
    for f in &s.fields.fields {
        if let Some(e) = &f.expr
            && !walk_expr(e, out, checked)
        {
            return false;
        }
    }
    if let Some(from) = &s.from
        && !walk_join(&from.table_refs, out, checked)
    {
        return false;
    }
    if let Some(where_) = &s.where_
        && !walk_expr(where_, out, checked)
    {
        return false;
    }
    if let Some(gb) = &s.group_by
        && !walk_by_items(&gb.items, out, checked)
    {
        return false;
    }
    if let Some(hv) = &s.having
        && !walk_expr(&hv.expr, out, checked)
    {
        return false;
    }
    for row in &s.lists {
        for e in &row.values {
            if !walk_expr(e, out, checked) {
                return false;
            }
        }
    }
    for ws in &s.window_specs {
        if !walk_window_spec(ws, out, checked) {
            return false;
        }
    }
    if let Some(ob) = &s.order_by
        && !walk_by_items(&ob.items, out, checked)
    {
        return false;
    }
    if let Some(lim) = &s.limit {
        if !walk_expr(&lim.count, out, checked) {
            return false;
        }
        if let Some(off) = &lim.offset
            && !walk_expr(off, out, checked)
        {
            return false;
        }
    }
    if let Some(lock) = &s.lock_info {
        if checked && lock.unported.is_some() {
            return false;
        }
        for tn in &lock.tables {
            push_table_name(tn, out);
        }
    }
    true
}

fn walk_set_opr(s: &SetOprStmt, out: &mut Vec<(String, String)>, checked: bool) -> bool {
    if let Some(w) = &s.with
        && !walk_with(w, out, checked)
    {
        return false;
    }
    for node in &s.select_list.selects {
        if !walk_set_opr_node(node, out, checked) {
            return false;
        }
    }
    if let Some(ob) = &s.order_by
        && !walk_by_items(&ob.items, out, checked)
    {
        return false;
    }
    if let Some(lim) = &s.limit {
        if !walk_expr(&lim.count, out, checked) {
            return false;
        }
        if let Some(off) = &lim.offset
            && !walk_expr(off, out, checked)
        {
            return false;
        }
    }
    true
}

fn walk_set_opr_node(node: &SetOprNode, out: &mut Vec<(String, String)>, checked: bool) -> bool {
    match node {
        SetOprNode::Select(s) => walk_select(s, out, checked),
        SetOprNode::List(list) => {
            if let Some(w) = &list.with
                && !walk_with(w, out, checked)
            {
                return false;
            }
            for child in &list.selects {
                if !walk_set_opr_node(child, out, checked) {
                    return false;
                }
            }
            if let Some(ob) = &list.order_by
                && !walk_by_items(&ob.items, out, checked)
            {
                return false;
            }
            if let Some(lim) = &list.limit {
                if !walk_expr(&lim.count, out, checked) {
                    return false;
                }
                if let Some(off) = &lim.offset
                    && !walk_expr(off, out, checked)
                {
                    return false;
                }
            }
            true
        }
        SetOprNode::Unported(_) => !checked,
    }
}

fn walk_join(j: &Join, out: &mut Vec<(String, String)>, checked: bool) -> bool {
    if let Some(left) = &j.left
        && !walk_result_set(left, out, checked)
    {
        return false;
    }
    if let Some(right) = &j.right
        && !walk_result_set(right, out, checked)
    {
        return false;
    }
    if let Some(on) = &j.on
        && !walk_expr(&on.expr, out, checked)
    {
        return false;
    }
    true
}

fn walk_result_set(rs: &ResultSetNode, out: &mut Vec<(String, String)>, checked: bool) -> bool {
    match rs {
        ResultSetNode::TableName(tn) => {
            push_table_name(tn, out);
            true
        }
        ResultSetNode::TableSource(ts) => walk_result_set(&ts.source, out, checked),
        ResultSetNode::Join(j) => walk_join(j, out, checked),
        ResultSetNode::Select(s) => walk_select(s, out, checked),
        ResultSetNode::SetOpr(s) => walk_set_opr(s, out, checked),
        ResultSetNode::Unported(_) => !checked,
    }
}

fn walk_by_items(items: &[ByItem], out: &mut Vec<(String, String)>, checked: bool) -> bool {
    for item in items {
        if !walk_expr(&item.expr, out, checked) {
            return false;
        }
    }
    true
}

fn walk_expr(expr: &Expr, out: &mut Vec<(String, String)>, checked: bool) -> bool {
    match expr {
        Expr::Binary(b) => walk_expr(&b.l, out, checked) && walk_expr(&b.r, out, checked),
        Expr::Unary(u) => walk_expr(&u.v, out, checked),
        Expr::FuncCall(f) => f.args.iter().all(|a| walk_expr(a, out, checked)),
        Expr::FuncCast(c) => walk_expr(&c.expr, out, checked),
        Expr::JSONSumCrc32(j) => walk_expr(&j.expr, out, checked),
        Expr::Aggregate(a) => {
            a.args.iter().all(|arg| walk_expr(arg, out, checked))
                && a.order
                    .as_ref()
                    .is_none_or(|ob| walk_by_items(&ob.items, out, checked))
        }
        Expr::Window(w) => {
            w.args.iter().all(|arg| walk_expr(arg, out, checked))
                && walk_window_spec(&w.spec, out, checked)
        }
        Expr::Paren(inner) => walk_expr(inner, out, checked),
        Expr::PatternIn(p) => {
            walk_expr(&p.expr, out, checked)
                && p.list.iter().all(|item| walk_expr(item, out, checked))
                && p.sel
                    .as_ref()
                    .is_none_or(|sel| walk_expr(sel, out, checked))
        }
        Expr::PatternLike(p) => {
            walk_expr(&p.expr, out, checked) && walk_expr(&p.pattern, out, checked)
        }
        Expr::PatternRegexp(p) => {
            walk_expr(&p.expr, out, checked) && walk_expr(&p.pattern, out, checked)
        }
        Expr::Between(b) => {
            walk_expr(&b.expr, out, checked)
                && walk_expr(&b.left, out, checked)
                && walk_expr(&b.right, out, checked)
        }
        Expr::IsNull(n) => walk_expr(&n.expr, out, checked),
        Expr::IsTruth(t) => walk_expr(&t.expr, out, checked),
        Expr::Case(c) => {
            c.value.as_ref().is_none_or(|v| walk_expr(v, out, checked))
                && c.when_clauses
                    .iter()
                    .all(|w| walk_expr(&w.expr, out, checked) && walk_expr(&w.result, out, checked))
                && c.else_clause
                    .as_ref()
                    .is_none_or(|e| walk_expr(e, out, checked))
        }
        Expr::Subquery(sq) => walk_result_set(&sq.query, out, checked),
        Expr::Exists(ex) => walk_expr(&ex.sel, out, checked),
        Expr::CompareSubquery(cs) => {
            walk_expr(&cs.l, out, checked) && walk_expr(&cs.r, out, checked)
        }
        Expr::Variable(v) => v
            .value
            .as_ref()
            .is_none_or(|val| walk_expr(val, out, checked)),
        Expr::Row(r) => r.values.iter().all(|e| walk_expr(e, out, checked)),
        Expr::SetCollation(sc) => walk_expr(&sc.expr, out, checked),
        Expr::MatchAgainst(m) => walk_expr(&m.against, out, checked),
        Expr::TableName(tn) => {
            push_table_name(tn, out);
            true
        }
        Expr::Column(_)
        | Expr::Value(_)
        | Expr::ParamMarker(_)
        | Expr::Default(_)
        | Expr::Values(_)
        | Expr::TimeUnit(_)
        | Expr::GetFormatSelector(_)
        | Expr::TrimDirection(_)
        | Expr::Position(_) => true,
        Expr::Unported(_) => !checked,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{ParseOptions, parse};

    #[test]
    fn collect_table_names_follows_go_accept_order() {
        let sql = "WITH c AS (SELECT a FROM d0.t0) \
                   SELECT (SELECT x FROM d1.t1) FROM d2.t2 \
                   WHERE a IN (SELECT y FROM d3.t3) FOR UPDATE OF d4.t4";
        let stmt = parse(sql, &ParseOptions::default())
            .unwrap()
            .stmts
            .pop()
            .unwrap();
        let got = collect_table_names(&stmt);
        let expected = vec![
            ("d0".to_owned(), "t0".to_owned()),
            ("d1".to_owned(), "t1".to_owned()),
            ("d2".to_owned(), "t2".to_owned()),
            ("d3".to_owned(), "t3".to_owned()),
            ("d4".to_owned(), "t4".to_owned()),
        ];
        assert_eq!(got, expected);
        assert_eq!(collect_table_names_checked(&stmt), Some(expected));
    }

    #[test]
    fn collect_table_names_skips_as_of_subquery() {
        let sql = "SELECT * FROM t1 AS OF TIMESTAMP (SELECT MAX(ts) FROM t9)";
        let stmt = parse(sql, &ParseOptions::default())
            .unwrap()
            .stmts
            .pop()
            .unwrap();
        assert_eq!(
            collect_table_names(&stmt),
            vec![(String::new(), "t1".to_owned())]
        );
        assert_eq!(
            collect_table_names_checked(&stmt),
            Some(vec![(String::new(), "t1".to_owned())])
        );
    }

    #[test]
    fn collect_table_names_checked_fails_closed_on_unported_dml() {
        for sql in [
            "DELETE FROM d1.t1 WHERE a = 1",
            "UPDATE d1.t1 SET a = 2 WHERE b = 1",
            "INSERT INTO d1.t1 SELECT * FROM d2.t2",
            "REPLACE INTO d1.t1 SELECT * FROM d2.t2",
        ] {
            let stmt = parse(sql, &ParseOptions::default())
                .unwrap()
                .stmts
                .pop()
                .unwrap();
            assert_eq!(
                collect_table_names_checked(&stmt),
                None,
                "`{sql}` must fail closed until DML AST nodes are ported"
            );
        }
    }
}
