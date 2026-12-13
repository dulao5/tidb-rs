//! The `WITH PARSER` index option (`IndexOption: "WITH" "PARSER" Identifier`,
//! `pkg/parser/parser.y:6659-6666` of Go TiDB v8.5.8): the statement parses, with the warning
//! `yylex.Errorf("The WITH PARASER clause is parsed but ignored by all storage engines.")` that
//! `parser.lastErrorAsWarn()` moves from the errors to the warnings. The warning is a plain
//! `Scanner.Errorf` error (code `0` here), whose text carries the scanner position: `near`
//! starts at the token read after the identifier. `util.SyntaxWarn` later wraps it as `ErrParse`
//! (1064) for `SHOW WARNINGS`.
//!
//! Every expected text below is the `warns[i].Error()` of the Go v8.5.8 parser
//! (`parser.New().Parse`) for the same statement.
use tidb_parser::{Diagnostic, ParseError, ParseOptions, parse, parse_bytes};

const MSG: &str = "The WITH PARASER clause is parsed but ignored by all storage engines.";

/// The warning text Go gives: `line L column C near "<near>"<msg> `.
fn go_warning(line: usize, col: usize, near: &str) -> String {
    format!("line {line} column {col} near \"{near}\"{MSG} ")
}

fn warnings_of(sql: &str) -> Vec<Diagnostic> {
    match parse(sql, &ParseOptions::default()) {
        Ok(out) => out.warnings,
        Err(e) => panic!("{sql}: expected to parse, got {e}"),
    }
}

fn assert_warnings(sql: &str, expected: &[(usize, usize, &str)]) {
    let got = warnings_of(sql);
    let got: Vec<(u16, &str, bool)> = got
        .iter()
        .map(|d| (d.code, d.msg.as_str(), d.scan.is_some()))
        .collect();
    let want: Vec<String> = expected
        .iter()
        .map(|&(line, col, near)| go_warning(line, col, near))
        .collect();
    let want: Vec<(u16, &str, bool)> = want.iter().map(|m| (0, m.as_str(), false)).collect();
    assert_eq!(got, want, "{sql}");
}

/// The `WITH PARSER` statements of v8.5.8's `parser_test.go` (`TestDDL`, lines 3451-3454): Go
/// accepts them, with one warning each.
#[test]
fn warns_on_the_with_parser_cases_of_the_go_corpus() {
    assert_warnings(
        "CREATE FULLTEXT INDEX idx ON t (a) WITH PARSER ident",
        &[(1, 52, "")],
    );
    assert_warnings(
        "CREATE FULLTEXT INDEX idx ON t (a) WITH PARSER ident comment 'string'",
        &[(1, 60, "comment 'string'")],
    );
    assert_warnings(
        "CREATE FULLTEXT INDEX idx ON t (a) comment 'string' with parser ident",
        &[(1, 69, "")],
    );
    assert_warnings(
        "CREATE FULLTEXT INDEX idx ON t (a) WITH PARSER ident comment 'string' lock default",
        &[(1, 60, "comment 'string' lock default")],
    );
}

/// Every statement whose index options take `WITH PARSER`: CREATE INDEX, an index or key in
/// CREATE TABLE, ALTER TABLE ... ADD INDEX / PRIMARY KEY.
#[test]
fn warns_in_every_index_option_list() {
    assert_warnings(
        "create table t (a int, index idx (a) with parser ngram)",
        &[(1, 55, ")")],
    );
    assert_warnings(
        "create table t (a int, index idx (a) with parser ngram, b int)",
        &[(1, 55, ", b int)")],
    );
    assert_warnings(
        "alter table t add index idx (a) with parser ngram;",
        &[(1, 50, ";")],
    );
    assert_warnings(
        "alter table t add primary key (a) with parser x",
        &[(1, 47, "")],
    );
    assert_warnings(
        "CREATE INDEX idx ON t (a) WITH PARSER `ng ram`",
        &[(1, 46, "")],
    );
}

/// One warning per `WITH PARSER`, in order; `line` / `column` count over the whole input,
/// across lines and statements.
#[test]
fn one_warning_per_clause_with_its_position() {
    assert_warnings(
        "CREATE INDEX idx ON t (a) WITH PARSER ngram WITH PARSER other",
        &[(1, 48, "WITH PARSER other"), (1, 61, "")],
    );
    assert_warnings(
        "create table t (a int, unique key (a) with parser p1, key (a) with parser p2)",
        &[(1, 53, ", key (a) with parser p2)"), (1, 77, ")")],
    );
    assert_warnings(
        "CREATE INDEX idx ON t (a)\nWITH PARSER\n  ngram\n  COMMENT 'x'",
        &[(4, 10, "COMMENT 'x'")],
    );
    assert_warnings(
        "alter table t add index idx (a) with parser ngram; select 1",
        &[(1, 50, "; select 1")],
    );
    assert_warnings(
        "select 1; CREATE INDEX idx ON t (a) WITH PARSER ngram; CREATE INDEX idx2 ON t (b) WITH PARSER ngram2",
        &[
            (1, 54, "; CREATE INDEX idx2 ON t (b) WITH PARSER ngram2"),
            (1, 100, ""),
        ],
    );
}

/// The warning does not fail the parse, and a statement that fails for another reason still
/// fails with that error (Go's session then drops the parser warnings, as tidb-rs does).
#[test]
fn the_warning_is_not_an_error() {
    // The vector-index check rejects this one (ErrSyntax, 1149), not the WITH PARSER option.
    match parse(
        "CREATE VECTOR INDEX idx ON t (a) WITH PARSER ngram",
        &ParseOptions::default(),
    ) {
        Err(ParseError::Semantic(Diagnostic { code: 1149, .. })) => {}
        other => panic!("expected ErrSyntax (1149), got {other:?}"),
    }
    // A syntax error after the option.
    match parse(
        "create table t (a int, index idx (a) with parser ngram) foo",
        &ParseOptions::default(),
    ) {
        Err(ParseError::Syntax { .. }) => {}
        other => panic!("expected a syntax error, got {other:?}"),
    }
    // No warning without WITH PARSER.
    assert!(warnings_of("CREATE INDEX idx ON t (a) COMMENT 'x'").is_empty());
}

/// The `near` text is the raw SQL (`s.r.s[s.lastScanOffset:]`, `pkg/parser/lexer.go:133`): under
/// a gbk client charset its bytes are gbk, not UTF-8, and Go keeps them in the warning text
/// (Go v8.5.8 `ParseSQL` with `CharsetClient("gbk")`). `msg_bytes()` is that exact text; `msg`
/// has the invalid UTF-8 replaced.
#[test]
fn keeps_the_raw_sql_bytes_of_the_near_text() {
    let gbk = ParseOptions {
        charset_client: "gbk",
        ..ParseOptions::default()
    };
    let raw_warnings = |sql: &[u8]| -> Vec<(u16, Vec<u8>)> {
        let out = parse_bytes(sql, &gbk).expect("parses");
        out.warnings
            .iter()
            .map(|d| (d.code, d.msg_bytes().to_vec()))
            .collect()
    };
    let go_warning_bytes = |line: usize, col: usize, near: &[u8]| -> Vec<u8> {
        let mut v = format!("line {line} column {col} near \"").into_bytes();
        v.extend_from_slice(near);
        v.push(b'"');
        v.extend_from_slice(MSG.as_bytes());
        v.push(b' ');
        v
    };
    // `你好` in gbk.
    let sql = b"CREATE INDEX idx ON t (a) WITH PARSER ngram COMMENT '\xc4\xe3\xba\xc3'";
    assert_eq!(
        raw_warnings(sql),
        vec![(0, go_warning_bytes(1, 51, b"COMMENT '\xc4\xe3\xba\xc3'"))]
    );
    let d = &parse_bytes(sql, &gbk).unwrap().warnings[0];
    assert_eq!(
        d.msg,
        go_warning(1, 51, "COMMENT '\u{fffd}\u{fffd}\u{fffd}'"),
        "msg is the lossy view"
    );
    assert_eq!(
        raw_warnings(
            b"create table t (a int, index idx (a) with parser ngram, b varchar(10) comment '\xc4\xe3')"
        ),
        vec![(
            0,
            go_warning_bytes(1, 55, b", b varchar(10) comment '\xc4\xe3')")
        )]
    );
    // An invalid gbk string after the clause: the raw bytes in the WITH PARSER warning, then the
    // lexer's 1300 warning for the string literal (Go's order: the literal is scanned after
    // the reduction).
    assert_eq!(
        raw_warnings(b"CREATE INDEX idx ON t (a) WITH PARSER ngram COMMENT '\xff\x80'"),
        vec![
            (0, go_warning_bytes(1, 51, b"COMMENT '\xff\x80'")),
            (1300, b"Invalid gbk character string: 'FF80'".to_vec()),
        ]
    );
}
