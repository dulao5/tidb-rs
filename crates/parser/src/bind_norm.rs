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
    walk_stmt(stmt, &mut out);
    out
}

fn push_table_name(tn: &TableName, out: &mut Vec<(String, String)>) {
    // Match Go `pkg/bindinfo/binding_match.go:164-168`: return `skipChildren = true` on
    // `*ast.TableName`, so subqueries inside `AS OF TIMESTAMP (...)` are not visited here.
    out.push((tn.schema.l(), tn.name.l()));
}

fn walk_stmt(stmt: &Stmt, out: &mut Vec<(String, String)>) {
    match stmt {
        Stmt::Select(s) => walk_select(s, out),
        Stmt::SetOpr(s) => walk_set_opr(s, out),
        Stmt::Explain(e) => walk_stmt(&e.stmt, out),
        _ => {}
    }
}

fn walk_with(w: &WithClause, out: &mut Vec<(String, String)>) {
    for cte in &w.ctes {
        walk_expr(&cte.query, out);
    }
}

fn walk_window_spec(ws: &crate::ast::WindowSpec, out: &mut Vec<(String, String)>) {
    if let Some(pb) = &ws.partition_by {
        walk_by_items(&pb.items, out);
    }
    if let Some(ob) = &ws.order_by {
        walk_by_items(&ob.items, out);
    }
    if let Some(frame) = &ws.frame {
        if let Some(e) = &frame.extent.start.expr {
            walk_expr(e, out);
        }
        if let Some(e) = &frame.extent.end.expr {
            walk_expr(e, out);
        }
    }
}

fn walk_select(s: &SelectStmt, out: &mut Vec<(String, String)>) {
    // Match Go `SelectStmt.Accept` order:
    // With -> Fields -> From -> Where -> GroupBy -> Having -> Lists -> WindowSpecs -> OrderBy -> Limit -> LockInfo.Tables
    if let Some(w) = &s.with {
        walk_with(w, out);
    }
    for f in &s.fields.fields {
        if let Some(e) = &f.expr {
            walk_expr(e, out);
        }
    }
    if let Some(from) = &s.from {
        walk_join(&from.table_refs, out);
    }
    if let Some(where_) = &s.where_ {
        walk_expr(where_, out);
    }
    if let Some(gb) = &s.group_by {
        walk_by_items(&gb.items, out);
    }
    if let Some(hv) = &s.having {
        walk_expr(&hv.expr, out);
    }
    for row in &s.lists {
        for e in &row.values {
            walk_expr(e, out);
        }
    }
    for ws in &s.window_specs {
        walk_window_spec(ws, out);
    }
    if let Some(ob) = &s.order_by {
        walk_by_items(&ob.items, out);
    }
    if let Some(lim) = &s.limit {
        walk_expr(&lim.count, out);
        if let Some(off) = &lim.offset {
            walk_expr(off, out);
        }
    }
    if let Some(lock) = &s.lock_info {
        for tn in &lock.tables {
            push_table_name(tn, out);
        }
    }
}

fn walk_set_opr(s: &SetOprStmt, out: &mut Vec<(String, String)>) {
    if let Some(w) = &s.with {
        walk_with(w, out);
    }
    for node in &s.select_list.selects {
        walk_set_opr_node(node, out);
    }
    if let Some(ob) = &s.order_by {
        walk_by_items(&ob.items, out);
    }
    if let Some(lim) = &s.limit {
        walk_expr(&lim.count, out);
        if let Some(off) = &lim.offset {
            walk_expr(off, out);
        }
    }
}

fn walk_set_opr_node(node: &SetOprNode, out: &mut Vec<(String, String)>) {
    match node {
        SetOprNode::Select(s) => walk_select(s, out),
        SetOprNode::List(list) => {
            if let Some(w) = &list.with {
                walk_with(w, out);
            }
            for child in &list.selects {
                walk_set_opr_node(child, out);
            }
            if let Some(ob) = &list.order_by {
                walk_by_items(&ob.items, out);
            }
            if let Some(lim) = &list.limit {
                walk_expr(&lim.count, out);
                if let Some(off) = &lim.offset {
                    walk_expr(off, out);
                }
            }
        }
        SetOprNode::Unported(_) => {}
    }
}

fn walk_join(j: &Join, out: &mut Vec<(String, String)>) {
    if let Some(left) = &j.left {
        walk_result_set(left, out);
    }
    if let Some(right) = &j.right {
        walk_result_set(right, out);
    }
    if let Some(on) = &j.on {
        walk_expr(&on.expr, out);
    }
}

fn walk_result_set(rs: &ResultSetNode, out: &mut Vec<(String, String)>) {
    match rs {
        ResultSetNode::TableName(tn) => push_table_name(tn, out),
        ResultSetNode::TableSource(ts) => walk_result_set(&ts.source, out),
        ResultSetNode::Join(j) => walk_join(j, out),
        ResultSetNode::Select(s) => walk_select(s, out),
        ResultSetNode::SetOpr(s) => walk_set_opr(s, out),
        ResultSetNode::Unported(_) => {}
    }
}

fn walk_by_items(items: &[ByItem], out: &mut Vec<(String, String)>) {
    for item in items {
        walk_expr(&item.expr, out);
    }
}

fn walk_expr(expr: &Expr, out: &mut Vec<(String, String)>) {
    match expr {
        Expr::Binary(b) => {
            walk_expr(&b.l, out);
            walk_expr(&b.r, out);
        }
        Expr::Unary(u) => walk_expr(&u.v, out),
        Expr::FuncCall(f) => {
            for a in &f.args {
                walk_expr(a, out);
            }
        }
        Expr::FuncCast(c) => walk_expr(&c.expr, out),
        Expr::JSONSumCrc32(j) => walk_expr(&j.expr, out),
        Expr::Aggregate(a) => {
            for arg in &a.args {
                walk_expr(arg, out);
            }
            if let Some(ob) = &a.order {
                walk_by_items(&ob.items, out);
            }
        }
        Expr::Window(w) => {
            for arg in &w.args {
                walk_expr(arg, out);
            }
            walk_window_spec(&w.spec, out);
        }
        Expr::Paren(inner) => walk_expr(inner, out),
        Expr::PatternIn(p) => {
            walk_expr(&p.expr, out);
            for item in &p.list {
                walk_expr(item, out);
            }
            if let Some(sel) = &p.sel {
                walk_expr(sel, out);
            }
        }
        Expr::PatternLike(p) => {
            walk_expr(&p.expr, out);
            walk_expr(&p.pattern, out);
        }
        Expr::PatternRegexp(p) => {
            walk_expr(&p.expr, out);
            walk_expr(&p.pattern, out);
        }
        Expr::Between(b) => {
            walk_expr(&b.expr, out);
            walk_expr(&b.left, out);
            walk_expr(&b.right, out);
        }
        Expr::IsNull(n) => walk_expr(&n.expr, out),
        Expr::IsTruth(t) => walk_expr(&t.expr, out),
        Expr::Case(c) => {
            if let Some(v) = &c.value {
                walk_expr(v, out);
            }
            for w in &c.when_clauses {
                walk_expr(&w.expr, out);
                walk_expr(&w.result, out);
            }
            if let Some(e) = &c.else_clause {
                walk_expr(e, out);
            }
        }
        Expr::Subquery(sq) => walk_result_set(&sq.query, out),
        Expr::Exists(ex) => walk_expr(&ex.sel, out),
        Expr::CompareSubquery(cs) => {
            walk_expr(&cs.l, out);
            walk_expr(&cs.r, out);
        }
        Expr::Variable(v) => {
            if let Some(val) = &v.value {
                walk_expr(val, out);
            }
        }
        Expr::Row(r) => {
            for e in &r.values {
                walk_expr(e, out);
            }
        }
        Expr::SetCollation(sc) => walk_expr(&sc.expr, out),
        Expr::MatchAgainst(m) => walk_expr(&m.against, out),
        Expr::TableName(tn) => push_table_name(tn, out),
        Expr::Column(_)
        | Expr::Value(_)
        | Expr::ParamMarker(_)
        | Expr::Default(_)
        | Expr::Values(_)
        | Expr::TimeUnit(_)
        | Expr::GetFormatSelector(_)
        | Expr::TrimDirection(_)
        | Expr::Position(_)
        | Expr::Unported(_) => {}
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
        assert_eq!(
            got,
            vec![
                ("d0".to_owned(), "t0".to_owned()),
                ("d1".to_owned(), "t1".to_owned()),
                ("d2".to_owned(), "t2".to_owned()),
                ("d3".to_owned(), "t3".to_owned()),
                ("d4".to_owned(), "t4".to_owned()),
            ]
        );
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
    }
}
