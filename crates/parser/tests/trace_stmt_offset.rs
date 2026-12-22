//! Unit tests for `TraceStmt.inner_start_offset` (D14.3, TR-3).

use tidb_parser::ast::Stmt;
use tidb_parser::{ParseOptions, parse};

fn parse_trace_inner_sql(sql: &str) -> (String, bool, String, String) {
    let out = parse(sql, &ParseOptions::default()).expect("parse");
    assert_eq!(out.stmts.len(), 1);
    match &out.stmts[0] {
        Stmt::Trace(t) => (
            t.format.clone(),
            t.trace_plan,
            t.trace_plan_target.clone(),
            sql[t.inner_start_offset..].to_owned(),
        ),
        other => panic!("expected Stmt::Trace, got {other:?}"),
    }
}

#[test]
fn test_trace_stmt_inner_start_offset_all_forms() {
    assert_eq!(
        parse_trace_inner_sql("TRACE SELECT 1"),
        (
            "row".to_owned(),
            false,
            String::new(),
            "SELECT 1".to_owned()
        )
    );
    assert_eq!(
        parse_trace_inner_sql("TRACE   FORMAT = 'log'   SELECT a FROM t WHERE id = 1"),
        (
            "log".to_owned(),
            false,
            String::new(),
            "SELECT a FROM t WHERE id = 1".to_owned()
        )
    );
    assert_eq!(
        parse_trace_inner_sql("TRACE FORMAT='json' (SELECT 1)"),
        (
            "json".to_owned(),
            false,
            String::new(),
            "(SELECT 1)".to_owned()
        )
    );
    assert_eq!(
        parse_trace_inner_sql("TRACE PLAN SELECT * FROM t"),
        (
            String::new(),
            true,
            String::new(),
            "SELECT * FROM t".to_owned()
        )
    );
    assert_eq!(
        parse_trace_inner_sql("TRACE PLAN TARGET = 'debug' SELECT 1 + 2"),
        (
            String::new(),
            true,
            "debug".to_owned(),
            "SELECT 1 + 2".to_owned()
        )
    );
}
