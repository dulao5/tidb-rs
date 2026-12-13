//! Grammar actions whose translation came from a newer Go TiDB than v8.5.8 and differed from
//! the v8.5.8 action of the same rule (found by comparing every hand-ported action in
//! `tools/parser-port/handport.py` with `pkg/parser/parser.y` of Go TiDB v8.5.8).
//!
//! - `@@instance.x`: v8.5.8 has no instance scope. The `doubleAtIdentifier` actions of
//!   `SystemVariable` (`parser.y:11091-11108`) and `VariableAssignment` (`parser.y:10980-10995`)
//!   strip only `@@global.`, `@@session.`, `@@local.` and `@@`, so `@@instance.x` is the system
//!   variable named `instance.x`, with no explicit scope.
//! - `LIKE ... ESCAPE`: v8.5.8's `PatternLikeOrIlikeExpr` has no "explicit escape" field, and its
//!   `Restore` (`pkg/parser/ast/expressions.go:928-932`) writes ` ESCAPE '<byte>'` whenever the
//!   escape byte is not `\`, including the byte 0.
//!
//! Every expected restore text below is what the Go v8.5.8 parser (`parser.New().Parse`, then
//! `Restore` with `format.DefaultRestoreFlags`) gives for the same statement.
use tidb_parser::ast::{Expr, Stmt};
use tidb_parser::{ParseOptions, parse};

fn parse_one(sql: &str) -> Stmt {
    let mut out = parse(sql, &ParseOptions::default()).unwrap_or_else(|e| panic!("{sql}: {e}"));
    assert_eq!(out.stmts.len(), 1, "{sql}");
    out.stmts.remove(0)
}

fn restore(sql: &str) -> String {
    let mut s = String::new();
    parse_one(sql)
        .restore(&mut s)
        .unwrap_or_else(|e| panic!("{sql}: restore: {e}"));
    s
}

fn first_select_expr(sql: &str) -> Expr {
    let Stmt::Select(mut sel) = parse_one(sql) else {
        panic!("{sql}: expected SELECT");
    };
    sel.fields.fields.remove(0).expr.expect("expr field")
}

/// `@@instance.x` reads the system variable `instance.x` (not an instance-scoped `x`).
#[test]
fn double_at_instance_prefix_is_part_of_the_variable_name() {
    for (sql, name, global, explicit) in [
        ("select @@instance.x", "instance.x", false, false),
        (
            "select @@INSTANCE.Max_Connections",
            "instance.max_connections",
            false,
            false,
        ),
        ("select @@global.instance.x", "instance.x", true, true),
        ("select @@session.instance.x", "instance.x", false, true),
    ] {
        let Expr::Variable(v) = first_select_expr(sql) else {
            panic!("{sql}: expected a variable");
        };
        assert_eq!(
            (v.name.as_str(), v.is_global, v.is_system, v.explicit_scope),
            (name, global, true, explicit),
            "{sql}"
        );
    }
    for (sql, want) in [
        ("select @@instance.x", "SELECT @@`instance.x`"),
        (
            "select @@INSTANCE.Max_Connections",
            "SELECT @@`instance.max_connections`",
        ),
        ("select @@global.instance.x", "SELECT @@GLOBAL.`instance.x`"),
        (
            "select @@session.instance.x",
            "SELECT @@SESSION.`instance.x`",
        ),
    ] {
        assert_eq!(restore(sql), want, "{sql}");
    }
}

/// `SET @@instance.x = 1` assigns the session variable `instance.x`.
#[test]
fn set_double_at_instance_prefix_is_part_of_the_variable_name() {
    let Stmt::Set(set) = parse_one("set @@INSTANCE.x = 1, @@global.instance.y = 2") else {
        panic!("expected SET");
    };
    let got: Vec<(&str, bool, bool)> = set
        .variables
        .iter()
        .map(|v| (v.name.as_str(), v.is_global, v.is_system))
        .collect();
    assert_eq!(
        got,
        [("instance.x", false, true), ("instance.y", true, true)]
    );
    for (sql, want) in [
        ("set @@instance.x = 1", "SET @@SESSION.`instance.x`=1"),
        (
            "set @@INSTANCE.x = 1, @@global.instance.y = 2",
            "SET @@SESSION.`instance.x`=1, @@GLOBAL.`instance.y`=2",
        ),
        ("set instance.x = 1", "SET @@SESSION.`instance.x`=1"),
        ("set global instance.x = 1", "SET @@GLOBAL.`instance.x`=1"),
    ] {
        assert_eq!(restore(sql), want, "{sql}");
    }
}

/// `ESCAPE '\0'` keeps the byte 0 and restores it; an absent, empty or `'\\'` escape is `\` and
/// restores nothing.
#[test]
fn like_escape_restores_like_v858() {
    let Expr::PatternLike(p) = first_select_expr(r"select 'a' like 'b' escape '\0'") else {
        panic!("expected LIKE");
    };
    assert_eq!(p.escape, 0);
    for (sql, want) in [
        (
            r"select 'a' like 'b' escape '\0'",
            "SELECT _UTF8MB4'a' LIKE _UTF8MB4'b' ESCAPE '\0'",
        ),
        (
            r"select 'a' ilike 'b' escape '\0'",
            "SELECT _UTF8MB4'a' ILIKE _UTF8MB4'b' ESCAPE '\0'",
        ),
        (
            "select 'a' like 'b' escape 'x'",
            "SELECT _UTF8MB4'a' LIKE _UTF8MB4'b' ESCAPE 'x'",
        ),
        (
            "select 'a' not like 'b' escape '|'",
            "SELECT _UTF8MB4'a' NOT LIKE _UTF8MB4'b' ESCAPE '|'",
        ),
        (
            "select 'a' like 'b' escape ''",
            "SELECT _UTF8MB4'a' LIKE _UTF8MB4'b'",
        ),
        (
            r"select 'a' like 'b' escape '\\'",
            "SELECT _UTF8MB4'a' LIKE _UTF8MB4'b'",
        ),
        ("select 'a' like 'b'", "SELECT _UTF8MB4'a' LIKE _UTF8MB4'b'"),
    ] {
        assert_eq!(restore(sql), want, "{sql}");
    }
}
