//! Focused tests for the LR driver: error positions, action aborts, stack reuse.
use tidb_parser::{Diagnostic, ParseError, ParseOptions, Parser, parse};

fn err(sql: &str) -> ParseError {
    parse(sql, &ParseOptions::default()).expect_err(sql)
}

#[test]
fn syntax_error_reports_offending_token() {
    assert_eq!(
        err("SELECT * FORM t"),
        ParseError::Syntax {
            pos: 9,
            near: "FORM".into(),
            near_bytes: b"FORM".to_vec(),
        }
    );
}

#[test]
fn syntax_error_at_end_of_input() {
    assert_eq!(
        err("SELECT 1 +"),
        ParseError::Syntax {
            pos: 10,
            near: String::new(),
            near_bytes: Vec::new(),
        }
    );
    assert_eq!(
        err("SELECT a FROM t WHERE"),
        ParseError::Syntax {
            pos: 21,
            near: String::new(),
            near_bytes: Vec::new(),
        }
    );
}

#[test]
fn action_error_aborts_with_position() {
    // goyacc: `yylex.AppendError(ErrWrongUsage...); return 1` in SelectStmtOpts; the TiDB
    // error keeps its code (1221), like `ErrWrongDBName` (1102) below.
    assert_eq!(
        err("SELECT ALL DISTINCT a FROM t"),
        ParseError::Semantic(Diagnostic {
            msg: "Incorrect usage of ALL and DISTINCT".into(),
            pos: 7,
            code: 1221,
            scan: None,
            raw_msg: None,
            class: tidb_base::terror::ClassParser,
        })
    );
    // TableName with an invalid schema name.
    assert_eq!(
        err("SELECT * FROM `a `.t"),
        ParseError::Semantic(Diagnostic {
            msg: "Incorrect database name 'a '".into(),
            pos: 14,
            code: 1102,
            scan: None,
            raw_msg: None,
            class: tidb_base::terror::ClassParser,
        })
    );
}

#[test]
fn charset_and_collation_actions_carry_their_code() {
    // goyacc: `CharsetName` appends `ErrUnknownCharacterSet` (1115), `CollationName` the
    // `ErrUnknownCollation` of `charset.GetCollationByName` (1273).
    assert_eq!(
        err("SET NAMES nosuch"),
        ParseError::Semantic(Diagnostic {
            msg: "Unknown character set: 'nosuch'".into(),
            pos: 10,
            code: 1115,
            scan: None,
            raw_msg: None,
            class: tidb_base::terror::ClassParser,
        })
    );
    assert!(matches!(
        err("SELECT 'a' COLLATE nosuch"),
        ParseError::Semantic(Diagnostic { code: 1273, .. })
    ));
    // The name is cut at 64 characters (`'%-.64s'` of `MySQLErrName`).
    let long = "x".repeat(70);
    assert_eq!(
        err(&format!("SET NAMES {long}")),
        ParseError::Semantic(Diagnostic {
            msg: format!("Unknown character set: '{}'", &long[..64]),
            pos: 10,
            code: 1115,
            scan: None,
            raw_msg: None,
            class: tidb_base::terror::ClassParser,
        })
    );
    // A known introducer without a legacy collation (Go's TestUnderscoreCharset) and
    // `UNICODE` (ucs2) are `ErrUnknownCharacterSet` too.
    assert!(matches!(
        err("select hex(_ujis '3F')"),
        ParseError::Semantic(Diagnostic { code: 1115, ref msg, .. })
            if msg == "Unsupported character introducer: 'ujis'"
    ));
    assert!(matches!(
        err("CREATE TABLE t (a TEXT UNICODE)"),
        ParseError::Semantic(Diagnostic { code: 1115, ref msg, .. })
            if msg == "Unknown character set: 'ucs2'"
    ));
    // TiDB v8.5.8 tests/integrationtest statements (CHAR(... USING), CONVERT(... USING) with
    // a quoted or bare name, an introducer), checked against a live Go TiDB v8.5.8: 1115, not
    // the generic 1064.
    for (sql, want) in [
        (
            "select char(97, null, 100, 256, 89 using tidb)",
            "Unknown character set: 'tidb'",
        ),
        (
            "select convert(\"123\" using \"866\")",
            "Unknown character set: '866'",
        ),
        (
            "select convert(a using a) from t",
            "Unknown character set: 'a'",
        ),
        ("select _gbk 'a'", "Unsupported character introducer: 'gbk'"),
    ] {
        assert!(
            matches!(
                err(sql),
                ParseError::Semantic(Diagnostic { code: 1115, ref msg, .. }) if msg == want
            ),
            "sql={sql:?}"
        );
    }
}

#[test]
fn abort_stops_before_later_syntax_error() {
    // The driver stops right after the aborting reduction, like goyacc's `return 1`, so the
    // syntax error after it is never reached.
    assert!(matches!(
        err("SELECT ALL DISTINCT 1 FROM FROM"),
        ParseError::Semantic(Diagnostic { pos: 7, .. })
    ));
}

#[test]
fn lex_error() {
    assert!(matches!(
        err("SELECT 'abc"),
        ParseError::Lex { pos: 11, .. }
    ));
}

#[test]
fn statement_list() {
    let o = ParseOptions::default();
    assert_eq!(parse("SELECT 1;;SELECT 2;", &o).unwrap().stmts.len(), 2);
    assert_eq!(parse("", &o).unwrap().stmts.len(), 0);
    assert_eq!(parse(";", &o).unwrap().stmts.len(), 0);
}

#[test]
fn parser_is_reusable_after_errors() {
    let o = ParseOptions::default();
    let mut p = Parser::new();
    for _ in 0..3 {
        assert!(p.parse("SELECT ALL DISTINCT 1 FROM FROM", &o).is_err());
        assert!(p.parse("SELECT 1 +", &o).is_err());
        let out = p
            .parse("SELECT a, b FROM t WHERE a > 1 ORDER BY b", &o)
            .unwrap();
        assert_eq!(out.stmts.len(), 1);
        assert!(out.warnings.is_empty());
    }
}

#[test]
fn counts_the_parameter_markers_it_builds() {
    let count = |sql: &str| parse(sql, &ParseOptions::default()).unwrap().param_markers;
    assert_eq!(count("SELECT 1"), 0);
    // A `?` inside a string or a comment is not a marker.
    assert_eq!(count("SELECT '?' /* ? */ FROM t"), 0);
    assert_eq!(count("SELECT c FROM t WHERE id BETWEEN ? AND ?"), 2);
    // Every production that builds a marker: an expression, LIMIT, a window frame bound,
    // LEAD / LAG's offset.
    assert_eq!(count("SELECT a FROM t LIMIT ?, ?"), 2);
    assert_eq!(
        count("SELECT SUM(a) OVER (ORDER BY a ROWS BETWEEN ? PRECEDING AND ? FOLLOWING) FROM t"),
        2
    );
    assert_eq!(count("SELECT LAG(a, ?) OVER (ORDER BY a) FROM t"), 1);
    // Over all the statements of the input; a fresh count on every parse.
    assert_eq!(count("SELECT ?; SELECT ?, ?"), 3);
    let mut p = Parser::new();
    let opts = ParseOptions::default();
    assert_eq!(p.parse("SELECT ?, ?", &opts).unwrap().param_markers, 2);
    assert_eq!(p.parse("SELECT ?", &opts).unwrap().param_markers, 1);
}

/// Go `startWithSlash`'s `'+'` case (`pkg/parser/lexer.go:575-593`): a `/*+` comment not
/// right after SELECT / INSERT / REPLACE / UPDATE / DELETE / CREATE / PARTITION is a plain
/// comment with warning 8066; after `FOR UPDATE` it is a comment with a `near '/*+'` syntax
/// warning, except in `CREATE BINDING FOR UPDATE`.
#[test]
fn misplaced_optimizer_hint_warns() {
    let o = ParseOptions::default();
    let warns = |sql: &str| -> Vec<Diagnostic> { parse(sql, &o).expect(sql).warnings };
    let wrong_pos = Diagnostic {
        msg: "Optimizer hint can only be followed by certain keywords like SELECT, INSERT, etc."
            .into(),
        pos: 14,
        code: 8066,
        scan: None,
        raw_msg: None,
        class: tidb_base::terror::ClassParser,
    };
    assert_eq!(warns("select 1 from /*+ test1() */ t"), vec![wrong_pos]);
    assert_eq!(
        warns("select count(*) /*+ stream_agg() */ from t")
            .iter()
            .map(|d| (d.code, d.pos))
            .collect::<Vec<_>>(),
        vec![(8066, 16)]
    );
    // A second hint comment right after the first one: the last token is the hint.
    assert_eq!(
        warns("select /*+ hash_agg() */ /*+ b() */ 1")
            .iter()
            .map(|d| d.code)
            .collect::<Vec<_>>(),
        vec![8066]
    );
    // Invalid syntax in the first hint emits 1064 before the misplaced second hint emits 8066.
    assert_eq!(
        warns("select /*+ a() */ /*+ b() */ 1")
            .iter()
            .map(|d| d.code)
            .collect::<Vec<_>>(),
        vec![1064, 8066]
    );
    assert!(warns("select /*+ use_index(t) */ * from t").is_empty());
    assert!(warns("select /* not a hint */ 1").is_empty());
    assert_eq!(
        warns("select * from t for update\n/*+ x() */"),
        vec![Diagnostic {
            msg: "near '/*+' at line 2".into(),
            pos: 27,
            code: 0,
            scan: None,
            raw_msg: None,
            class: tidb_base::terror::ClassParser,
        }]
    );
}

#[test]
fn nested_comment_and_utf8_at_in_optimizer_hints() {
    let o = ParseOptions::default();
    for (sql, want_name) in [
        (
            "SELECT /*+ SET_VAR(max_execution_time=1) /* note */ * FROM t WHERE a = 1",
            "set_var",
        ),
        (
            "SELECT /*+ USE_INDEX(t, idx_b) /* pin idx */ * FROM t WHERE a = 1",
            "use_index",
        ),
    ] {
        let out = parse(sql, &o).expect(sql);
        assert!(out.warnings.is_empty(), "{sql}: {:?}", out.warnings);
        let tidb_parser::ast::Stmt::Select(sel) = &out.stmts[0] else {
            panic!("expected Select");
        };
        assert_eq!(sel.table_hints.len(), 1, "{sql}");
        assert_eq!(sel.table_hints[0].hint_name.l, want_name, "{sql}");
    }

    // Multi-byte UTF-8 immediately after `@@` must not slice inside a UTF-8 codepoint.
    let (hints, warns) = tidb_parser::parse_hint(
        "/*+ @@\u{1f680} */",
        tidb_base::mysql::SQLMode(0),
        tidb_parser::Pos {
            line: 1,
            col: 0,
            offset: 0,
        },
    );
    assert!(hints.is_empty());
    assert_eq!(
        warns.iter().map(|d| d.code).collect::<Vec<_>>(),
        vec![8062, 1064]
    );
}
