//! Pins the placeholder labels (`"<Rule>#<alternative index>"`) that code outside the parser
//! matches on. The index is the alternative's position in `grammar/tidb_typed.y`, so a grammar
//! regeneration that adds or drops an earlier alternative renumbers it; these tests make that
//! fail here instead of in the crates that match the label.
use tidb_parser::Node;
use tidb_parser::ast::Stmt;
use tidb_parser::gen_types::StatementScope;
use tidb_parser::{ParseOptions, parse};

fn unported(sql: &str) -> Box<Node> {
    let mut out = parse(sql, &ParseOptions::default()).expect(sql);
    assert_eq!(out.stmts.len(), 1, "{sql}");
    match out.stmts.remove(0) {
        Stmt::Unported(node) => node,
        other => panic!("{sql}: expected a placeholder node, got {other:?}"),
    }
}

/// `admin flush StatementScope planCache` is `AdminStmt#28` with the `StatementScope` as its
/// only child; the PoC router (`admin_flush_plan_cache_scope`) matches both labels.
#[test]
fn admin_flush_plan_cache_label_and_scope_child() {
    for (sql, scope) in [
        ("ADMIN FLUSH INSTANCE PLAN_CACHE", Some("StatementScope#2")),
        ("ADMIN FLUSH GLOBAL PLAN_CACHE", Some("StatementScope#1")),
        ("ADMIN FLUSH SESSION PLAN_CACHE", Some("StatementScope#3")),
        ("ADMIN FLUSH PLAN_CACHE", Some("StatementScope#0")),
    ] {
        let node = unported(sql);
        assert_eq!(node.kind, "AdminStmt#28", "{sql}");
        assert_eq!(node.children.len(), 1, "{sql}");
        let child = node.children[0]
            .downcast_ref::<StatementScope>()
            .unwrap_or_else(|| panic!("{sql}: first child is not a StatementScope"));
        assert_eq!(child.0.as_ref().map(|n| n.kind), scope, "{sql}");
    }
}
