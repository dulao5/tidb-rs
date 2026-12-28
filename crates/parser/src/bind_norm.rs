//! go-file: pkg/bindinfo/norm/normalize.go
//! go-file: pkg/bindinfo/binding_match.go
//!
//! SQL-binding normalization and table-name collection helpers over the parsed AST.
//!
//! Used by the `D13.2` binding-fallback check (Option 2 of `#832`) to match statements
//! against enabled global bindings in `mysql.bind_info` with the same normalization and
//! fuzzy table-name rules as Go TiDB v8.5.8 (`pkg/bindinfo/norm/normalize.go` and
//! `pkg/bindinfo/binding_match.go:CollectTableNames`).

use std::any::Any;

use crate::actions_rt::Node;
use crate::ast::{
    ByItem, CIStr, ColumnName, Expr, IndexHint, Join, Limit, OrderByClause, ResultSetNode,
    SelectStmt, SetOprNode, SetOprStmt, Stmt, TableName, WithClause,
};
use crate::digester::{digest_normalized, normalize_digest_for_binding};
use crate::gen_types::{Assignment, InsertStmt};
use crate::hint_ast::TableOptimizerHint;

/// Normalizes a statement AST for SQL binding lookup, returning `(normalized_sql, sha256_hex)`.
///
/// Mirrors Go's `pkg/bindinfo/norm/normalize.go:NormalizeStmtForBinding`:
/// - Only `SELECT`, set operations (`UNION`/`EXCEPT`/`INTERSECT`), and `EXPLAIN` wrapping them
///   participate in SQL binding lookup on the read-only stack; other statements return `None`.
/// - When `fuzzy` is `false`, unqualified non-CTE table names are qualified with `default_db`
///   (`RestoreWithDefaultDB`).
/// - When `fuzzy` is `true`, schema names are stripped (`RestoreWithoutDB`) for fuzzy matching.
// go: pkg/bindinfo/norm/normalize.go NormalizeStmtForBinding L1
// go: pkg/bindinfo/norm/normalize.go normalizeStmt L1
// go: pkg/bindinfo/norm/normalize.go WithFuzz L2 (passed as fuzzy: bool parameter)
// go: pkg/bindinfo/norm/normalize.go WithSpecifiedDB L2 (passed as default_db: &str parameter)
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
// go: pkg/bindinfo/binding_match.go CollectTableNames L1
// go: pkg/bindinfo/binding_match.go newCollectTableName L2 (uses Vec<(String, String)> directly instead of Go visitor struct)
pub fn collect_table_names(stmt: &Stmt) -> Vec<(String, String)> {
    let mut out = Vec::new();
    let _ = walk_stmt(stmt, &mut out, false);
    out
}

/// Like [`collect_table_names`], but also collects the tables of `INSERT` / `REPLACE` / `UPDATE` /
/// `DELETE`, and fails closed (`None`) on any other statement and on any unported AST placeholder
/// whose children cannot be inspected (used by `ShowExec.fetchShowBind`'s `visibleChecker`, so
/// that no binding bypasses `SelectPriv` filtering). The names of a DML statement are not in Go's
/// visiting order.
// glue: fail-closed AST table-name collector for ShowExec.fetchShowBind visibleChecker
pub fn collect_table_names_checked(stmt: &Stmt) -> Option<Vec<(String, String)>> {
    let mut out = Vec::new();
    walk_stmt(stmt, &mut out, true).then_some(out)
}

// go: pkg/bindinfo/binding_match.go tableNameCollector.Enter L1
// go: pkg/bindinfo/binding_match.go tableNameCollector.Leave L1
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
        Stmt::Trace(t) => walk_stmt(&t.stmt, out, checked),
        Stmt::Unported(n) => !checked || walk_dml_node(n, out),
        _ => !checked,
    }
}

/// The productions of `INSERT` / `REPLACE` / `UPDATE` / `DELETE` that [`walk_dml_node`] reads.
/// Their children hold every table name of the statement.
const DML_RULES: [&str; 12] = [
    "DeleteFromStmt",
    "DeleteWithoutUsingStmt",
    "DeleteWithUsingStmt",
    "UpdateStmt",
    "UpdateStmtNoWith",
    "InsertIntoStmt",
    "ReplaceIntoStmt",
    "InsertValues",
    "ValuesList",
    "ColumnSetValueList",
    "AssignmentList",
    "Assignment",
];

/// Collects the table names of a DML statement from the placeholder nodes its productions build
/// (the DML AST is not ported). Fails closed (`false`) on a production outside [`DML_RULES`] and
/// on a child of a type it does not know, so that no table name is ever passed over silently.
// glue: table names of the unported DML AST (Go walks ast.InsertStmt / UpdateStmt / DeleteStmt)
fn walk_dml_node(n: &Node, out: &mut Vec<(String, String)>) -> bool {
    let rule = n.kind.split('#').next().unwrap_or_default();
    DML_RULES.contains(&rule) && n.children.iter().all(|c| walk_dml_child(&**c, out))
}

fn walk_dml_child(c: &(dyn Any + Send + Sync), out: &mut Vec<(String, String)>) -> bool {
    let assignment = |a: &Assignment, out: &mut Vec<(String, String)>| {
        a.0.as_ref().is_some_and(|n| walk_dml_node(n, out))
    };
    if let Some(s) = c.downcast_ref::<Stmt>() {
        walk_stmt(s, out, true)
    } else if let Some(e) = c.downcast_ref::<Expr>() {
        walk_expr(e, out, true)
    } else if let Some(e) = c.downcast_ref::<Option<Expr>>() {
        e.as_ref().is_none_or(|e| walk_expr(e, out, true))
    } else if let Some(rows) = c.downcast_ref::<Vec<Vec<Expr>>>() {
        rows.iter().flatten().all(|e| walk_expr(e, out, true))
    } else if let Some(row) = c.downcast_ref::<Vec<Expr>>() {
        row.iter().all(|e| walk_expr(e, out, true))
    } else if let Some(tn) = c.downcast_ref::<Box<TableName>>() {
        push_table_name(tn, out);
        true
    } else if let Some(tns) = c.downcast_ref::<Vec<TableName>>() {
        for tn in tns {
            push_table_name(tn, out);
        }
        true
    } else if let Some(r) = c.downcast_ref::<ResultSetNode>() {
        walk_result_set(r, out, true)
    } else if let Some(j) = c.downcast_ref::<Box<Join>>() {
        walk_join(j, out, true)
    } else if let Some(w) = c.downcast_ref::<Box<WithClause>>() {
        walk_with(w, out, true)
    } else if let Some(ob) = c.downcast_ref::<Option<Box<OrderByClause>>>() {
        ob.as_ref()
            .is_none_or(|ob| walk_by_items(&ob.items, out, true))
    } else if let Some(l) = c.downcast_ref::<Option<Box<Limit>>>() {
        l.as_ref().is_none_or(|l| {
            walk_expr(&l.count, out, true)
                && l.offset.as_ref().is_none_or(|o| walk_expr(o, out, true))
        })
    } else if let Some(i) = c.downcast_ref::<Box<InsertStmt>>() {
        i.0.as_ref().is_some_and(|n| walk_dml_node(n, out))
    } else if let Some(a) = c.downcast_ref::<Box<Assignment>>() {
        assignment(a, out)
    } else if let Some(l) = c.downcast_ref::<Vec<Assignment>>() {
        l.iter().all(|a| assignment(a, out))
    } else {
        // Children that cannot hold a table name: modifiers, column names, partition names, the
        // alias, and hints (Go's visitors do not enter them).
        c.is::<bool>()
            || c.is::<u8>()
            || c.is::<String>()
            || c.is::<CIStr>()
            || c.is::<Vec<CIStr>>()
            || c.is::<Box<ColumnName>>()
            || c.is::<Vec<ColumnName>>()
            || c.is::<Vec<IndexHint>>()
            || c.is::<Vec<TableOptimizerHint>>()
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
        // `VALUES (...), (...)` of an INSERT is a list of placeholders.
        Expr::Unported(n) => !checked || walk_dml_node(n, out),
    }
}

/// Strips all optimizer table hints and index hints from `stmt` in place (equivalent to Go
/// `hint.BindHint(stmt, &hint.HintsSet{})`, used by `D13.2` S6 `GenerateBindingSQL`).
// glue: AST hint-stripper for GenerateBindingSQL
pub fn strip_hints_in_stmt(stmt: &mut Stmt) {
    match stmt {
        Stmt::Select(s) => strip_hints_select(s),
        Stmt::SetOpr(s) => strip_hints_set_opr(s),
        Stmt::Explain(e) => strip_hints_in_stmt(&mut e.stmt),
        Stmt::Trace(t) => strip_hints_in_stmt(&mut t.stmt),
        _ => {}
    }
}

fn strip_hints_with(w: &mut std::sync::Arc<WithClause>) {
    if let Some(w_mut) = std::sync::Arc::get_mut(w) {
        for cte in &mut w_mut.ctes {
            strip_hints_expr(&mut cte.query);
        }
    }
}

fn strip_hints_window_spec(ws: &mut crate::ast::WindowSpec) {
    if let Some(pb) = &mut ws.partition_by {
        for item in &mut pb.items {
            strip_hints_expr(&mut item.expr);
        }
    }
    if let Some(ob) = &mut ws.order_by {
        for item in &mut ob.items {
            strip_hints_expr(&mut item.expr);
        }
    }
    if let Some(frame) = &mut ws.frame {
        if let Some(e) = &mut frame.extent.start.expr {
            strip_hints_expr(e);
        }
        if let Some(e) = &mut frame.extent.end.expr {
            strip_hints_expr(e);
        }
    }
}

fn strip_hints_select(s: &mut SelectStmt) {
    s.table_hints.clear();
    if let Some(w) = &mut s.with {
        strip_hints_with(w);
    }
    for f in &mut s.fields.fields {
        if let Some(e) = &mut f.expr {
            strip_hints_expr(e);
        }
    }
    if let Some(from) = &mut s.from {
        strip_hints_join(&mut from.table_refs);
    }
    if let Some(where_) = &mut s.where_ {
        strip_hints_expr(where_);
    }
    if let Some(gb) = &mut s.group_by {
        for item in &mut gb.items {
            strip_hints_expr(&mut item.expr);
        }
    }
    if let Some(hv) = &mut s.having {
        strip_hints_expr(&mut hv.expr);
    }
    for row in &mut s.lists {
        for e in &mut row.values {
            strip_hints_expr(e);
        }
    }
    for ws in &mut s.window_specs {
        strip_hints_window_spec(ws);
    }
    if let Some(ob) = &mut s.order_by {
        for item in &mut ob.items {
            strip_hints_expr(&mut item.expr);
        }
    }
    if let Some(lim) = &mut s.limit {
        strip_hints_expr(&mut lim.count);
        if let Some(off) = &mut lim.offset {
            strip_hints_expr(off);
        }
    }
}

fn strip_hints_set_opr(s: &mut SetOprStmt) {
    if let Some(w) = &mut s.with {
        strip_hints_with(w);
    }
    for node in &mut s.select_list.selects {
        strip_hints_set_opr_node(node);
    }
    if let Some(ob) = &mut s.order_by {
        for item in &mut ob.items {
            strip_hints_expr(&mut item.expr);
        }
    }
    if let Some(lim) = &mut s.limit {
        strip_hints_expr(&mut lim.count);
        if let Some(off) = &mut lim.offset {
            strip_hints_expr(off);
        }
    }
}

fn strip_hints_set_opr_node(node: &mut SetOprNode) {
    match node {
        SetOprNode::Select(s) => strip_hints_select(s),
        SetOprNode::List(list) => {
            if let Some(w) = &mut list.with {
                strip_hints_with(w);
            }
            for child in &mut list.selects {
                strip_hints_set_opr_node(child);
            }
            if let Some(ob) = &mut list.order_by {
                for item in &mut ob.items {
                    strip_hints_expr(&mut item.expr);
                }
            }
            if let Some(lim) = &mut list.limit {
                strip_hints_expr(&mut lim.count);
                if let Some(off) = &mut lim.offset {
                    strip_hints_expr(off);
                }
            }
        }
        SetOprNode::Unported(_) => {}
    }
}

fn strip_hints_join(j: &mut Join) {
    if let Some(left) = &mut j.left {
        strip_hints_result_set(left);
    }
    if let Some(right) = &mut j.right {
        strip_hints_result_set(right);
    }
    if let Some(on) = &mut j.on {
        strip_hints_expr(&mut on.expr);
    }
}

fn strip_hints_result_set(rs: &mut ResultSetNode) {
    match rs {
        ResultSetNode::TableName(tn) => tn.index_hints.clear(),
        ResultSetNode::TableSource(ts) => strip_hints_result_set(&mut ts.source),
        ResultSetNode::Join(j) => strip_hints_join(j),
        ResultSetNode::Select(s) => strip_hints_select(s),
        ResultSetNode::SetOpr(s) => strip_hints_set_opr(s),
        ResultSetNode::Unported(_) => {}
    }
}

fn strip_hints_expr(e: &mut Expr) {
    match e {
        Expr::Subquery(sq) => strip_hints_result_set(&mut sq.query),
        Expr::Exists(ex) => strip_hints_expr(&mut ex.sel),
        Expr::CompareSubquery(cs) => {
            strip_hints_expr(&mut cs.l);
            strip_hints_expr(&mut cs.r);
        }
        Expr::Binary(b) => {
            strip_hints_expr(&mut b.l);
            strip_hints_expr(&mut b.r);
        }
        Expr::Unary(u) => strip_hints_expr(&mut u.v),
        Expr::Paren(p) => strip_hints_expr(p),
        Expr::FuncCall(f) => {
            for a in &mut f.args {
                strip_hints_expr(a);
            }
        }
        Expr::Aggregate(a) => {
            for arg in &mut a.args {
                strip_hints_expr(arg);
            }
            if let Some(ob) = &mut a.order {
                for item in &mut ob.items {
                    strip_hints_expr(&mut item.expr);
                }
            }
        }
        Expr::Window(w) => {
            for arg in &mut w.args {
                strip_hints_expr(arg);
            }
            strip_hints_window_spec(&mut w.spec);
        }
        Expr::Case(c) => {
            if let Some(v) = &mut c.value {
                strip_hints_expr(v);
            }
            for w in &mut c.when_clauses {
                strip_hints_expr(&mut w.expr);
                strip_hints_expr(&mut w.result);
            }
            if let Some(el) = &mut c.else_clause {
                strip_hints_expr(el);
            }
        }
        Expr::Between(b) => {
            strip_hints_expr(&mut b.expr);
            strip_hints_expr(&mut b.left);
            strip_hints_expr(&mut b.right);
        }
        Expr::PatternIn(p) => {
            strip_hints_expr(&mut p.expr);
            for item in &mut p.list {
                strip_hints_expr(item);
            }
            if let Some(sel) = &mut p.sel {
                strip_hints_expr(sel);
            }
        }
        Expr::PatternLike(p) => {
            strip_hints_expr(&mut p.expr);
            strip_hints_expr(&mut p.pattern);
        }
        Expr::PatternRegexp(p) => {
            strip_hints_expr(&mut p.expr);
            strip_hints_expr(&mut p.pattern);
        }
        Expr::IsNull(n) => strip_hints_expr(&mut n.expr),
        Expr::IsTruth(t) => strip_hints_expr(&mut t.expr),
        Expr::FuncCast(c) => strip_hints_expr(&mut c.expr),
        Expr::Row(r) => {
            for v in &mut r.values {
                strip_hints_expr(v);
            }
        }
        Expr::SetCollation(sc) => strip_hints_expr(&mut sc.expr),
        Expr::Variable(v) => {
            if let Some(val) = &mut v.value {
                strip_hints_expr(val);
            }
        }
        Expr::MatchAgainst(m) => strip_hints_expr(&mut m.against),
        Expr::Values(_)
        | Expr::Value(_)
        | Expr::Column(_)
        | Expr::ParamMarker(_)
        | Expr::Position(_)
        | Expr::Default(_)
        | Expr::TimeUnit(_)
        | Expr::GetFormatSelector(_)
        | Expr::TrimDirection(_)
        | Expr::TableName(_)
        | Expr::Unported(_) => {}
    }
}

/// Returns `true` if `stmt` contains any `?` parameter marker (`Expr::ParamMarker`).
// glue: AST ParamMarker detector for GenerateBindingSQL
pub fn stmt_has_param_marker(stmt: &Stmt) -> bool {
    match stmt {
        Stmt::Select(s) => select_has_param(s),
        Stmt::SetOpr(s) => set_opr_has_param(s),
        Stmt::Explain(e) => stmt_has_param_marker(&e.stmt),
        Stmt::Trace(t) => stmt_has_param_marker(&t.stmt),
        _ => false,
    }
}

fn with_has_param(w: &WithClause) -> bool {
    w.ctes.iter().any(|c| expr_has_param(&c.query))
}

fn window_spec_has_param(ws: &crate::ast::WindowSpec) -> bool {
    ws.partition_by
        .as_ref()
        .is_some_and(|pb| pb.items.iter().any(|i| expr_has_param(&i.expr)))
        || ws
            .order_by
            .as_ref()
            .is_some_and(|ob| ob.items.iter().any(|i| expr_has_param(&i.expr)))
        || ws.frame.as_ref().is_some_and(|f| {
            f.extent.start.expr.as_ref().is_some_and(expr_has_param)
                || f.extent.end.expr.as_ref().is_some_and(expr_has_param)
        })
}

fn select_has_param(s: &SelectStmt) -> bool {
    s.with.as_deref().is_some_and(with_has_param)
        || s.fields
            .fields
            .iter()
            .any(|f| f.expr.as_ref().is_some_and(expr_has_param))
        || s.from
            .as_ref()
            .is_some_and(|f| join_has_param(&f.table_refs))
        || s.where_.as_ref().is_some_and(expr_has_param)
        || s.group_by
            .as_ref()
            .is_some_and(|g| g.items.iter().any(|i| expr_has_param(&i.expr)))
        || s.having.as_ref().is_some_and(|h| expr_has_param(&h.expr))
        || s.lists.iter().any(|r| r.values.iter().any(expr_has_param))
        || s.window_specs.iter().any(window_spec_has_param)
        || s.order_by
            .as_ref()
            .is_some_and(|o| o.items.iter().any(|i| expr_has_param(&i.expr)))
        || s.limit.as_ref().is_some_and(|l| {
            expr_has_param(&l.count) || l.offset.as_ref().is_some_and(expr_has_param)
        })
}

fn set_opr_has_param(s: &SetOprStmt) -> bool {
    s.with.as_deref().is_some_and(with_has_param)
        || s.select_list.selects.iter().any(set_opr_node_has_param)
        || s.order_by
            .as_ref()
            .is_some_and(|o| o.items.iter().any(|i| expr_has_param(&i.expr)))
        || s.limit.as_ref().is_some_and(|l| {
            expr_has_param(&l.count) || l.offset.as_ref().is_some_and(expr_has_param)
        })
}

fn set_opr_node_has_param(n: &SetOprNode) -> bool {
    match n {
        SetOprNode::Select(s) => select_has_param(s),
        SetOprNode::List(l) => {
            l.with.as_deref().is_some_and(with_has_param)
                || l.selects.iter().any(set_opr_node_has_param)
                || l.order_by
                    .as_ref()
                    .is_some_and(|o| o.items.iter().any(|i| expr_has_param(&i.expr)))
                || l.limit.as_ref().is_some_and(|lim| {
                    expr_has_param(&lim.count) || lim.offset.as_ref().is_some_and(expr_has_param)
                })
        }
        SetOprNode::Unported(_) => false,
    }
}

fn join_has_param(j: &Join) -> bool {
    j.left.as_ref().is_some_and(rs_has_param)
        || j.right.as_ref().is_some_and(rs_has_param)
        || j.on.as_ref().is_some_and(|o| expr_has_param(&o.expr))
}

fn rs_has_param(rs: &ResultSetNode) -> bool {
    match rs {
        ResultSetNode::TableSource(ts) => rs_has_param(&ts.source),
        ResultSetNode::Join(j) => join_has_param(j),
        ResultSetNode::Select(s) => select_has_param(s),
        ResultSetNode::SetOpr(s) => set_opr_has_param(s),
        ResultSetNode::TableName(_) | ResultSetNode::Unported(_) => false,
    }
}

fn expr_has_param(e: &Expr) -> bool {
    match e {
        Expr::ParamMarker(_) => true,
        Expr::Subquery(sq) => rs_has_param(&sq.query),
        Expr::Exists(ex) => expr_has_param(&ex.sel),
        Expr::CompareSubquery(cs) => expr_has_param(&cs.l) || expr_has_param(&cs.r),
        Expr::Binary(b) => expr_has_param(&b.l) || expr_has_param(&b.r),
        Expr::Unary(u) => expr_has_param(&u.v),
        Expr::Paren(p) => expr_has_param(p),
        Expr::FuncCall(f) => f.args.iter().any(expr_has_param),
        Expr::Aggregate(a) => {
            a.args.iter().any(expr_has_param)
                || a.order
                    .as_ref()
                    .is_some_and(|o| o.items.iter().any(|i| expr_has_param(&i.expr)))
        }
        Expr::Window(w) => w.args.iter().any(expr_has_param) || window_spec_has_param(&w.spec),
        Expr::Case(c) => {
            c.value.as_ref().is_some_and(expr_has_param)
                || c.when_clauses
                    .iter()
                    .any(|w| expr_has_param(&w.expr) || expr_has_param(&w.result))
                || c.else_clause.as_ref().is_some_and(expr_has_param)
        }
        Expr::Between(b) => {
            expr_has_param(&b.expr) || expr_has_param(&b.left) || expr_has_param(&b.right)
        }
        Expr::PatternIn(p) => {
            expr_has_param(&p.expr)
                || p.list.iter().any(expr_has_param)
                || p.sel.as_ref().is_some_and(expr_has_param)
        }
        Expr::PatternLike(p) => expr_has_param(&p.expr) || expr_has_param(&p.pattern),
        Expr::PatternRegexp(p) => expr_has_param(&p.expr) || expr_has_param(&p.pattern),
        Expr::IsNull(n) => expr_has_param(&n.expr),
        Expr::IsTruth(t) => expr_has_param(&t.expr),
        Expr::FuncCast(c) => expr_has_param(&c.expr),
        Expr::Row(r) => r.values.iter().any(expr_has_param),
        Expr::SetCollation(sc) => expr_has_param(&sc.expr),
        Expr::Variable(v) => v.value.as_ref().is_some_and(expr_has_param),
        Expr::MatchAgainst(m) => expr_has_param(&m.against),
        Expr::Values(_)
        | Expr::Value(_)
        | Expr::Column(_)
        | Expr::Position(_)
        | Expr::Default(_)
        | Expr::TimeUnit(_)
        | Expr::GetFormatSelector(_)
        | Expr::TrimDirection(_)
        | Expr::TableName(_)
        | Expr::Unported(_) => false,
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
    fn collect_table_names_checked_fails_closed_outside_dml() {
        for sql in [
            "CREATE TABLE d1.t1 (a INT)",
            "ALTER TABLE d1.t1 ADD COLUMN b INT",
            "LOAD DATA INFILE 'f' INTO TABLE d1.t1",
            "CREATE VIEW v AS SELECT * FROM t1",
        ] {
            let stmt = parse(sql, &ParseOptions::default())
                .unwrap()
                .stmts
                .pop()
                .unwrap();
            assert_eq!(collect_table_names_checked(&stmt), None, "{sql}");
        }
        // A production or a child the DML walk does not know.
        let node = |kind, children| Node {
            kind,
            span: crate::span::Span::default(),
            children,
        };
        let mut out = Vec::new();
        assert!(!walk_dml_node(&node("JoinTable#0", vec![]), &mut out));
        assert!(!walk_dml_node(
            &node("InsertValues#0", vec![Box::new(1.5f64)]),
            &mut out
        ));
        assert!(walk_dml_node(
            &node("InsertValues#0", vec![Box::new(true)]),
            &mut out
        ));
    }
}
