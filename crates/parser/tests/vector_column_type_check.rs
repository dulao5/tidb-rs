//! The element-type check of the VECTOR column type (`StringType: "VECTOR" OptVectorElementType
//! OptFieldLen`, `pkg/parser/parser.y:13315-13326` of Go TiDB v8.5.8): only `VECTOR` /
//! `VECTOR<FLOAT>` is accepted; `VECTOR<DOUBLE>` appends
//! `yylex.Errorf("Only VECTOR is supported for now")` without `return 1`, so the parse goes on
//! and then fails with the first error (`errs[0]`). The error is a plain `Scanner.Errorf` error:
//! `util.SyntaxError` makes it `ErrParse` (1064) with the syntax-error prefix, and its text
//! carries the scanner position (`near` starts at the token read after the type).
//!
//! Every expected outcome below was taken from the Go v8.5.8 parser (`parser.New().Parse`).
use tidb_parser::{ParseOptions, format_parse_error_parts, parse};

const PREFIX: &str = "You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use";
const MSG: &str = "Only VECTOR is supported for now";

/// Rejected with 1064 and Go's `line L column C near "<near>"Only VECTOR is supported for now `.
fn assert_rejected(sql: &str, line: usize, col: usize, near: &str) {
    match parse(sql, &ParseOptions::default()) {
        Ok(_) => panic!("{sql}: expected the VECTOR element-type error, got a parse"),
        Err(e) => assert_eq!(
            format_parse_error_parts(sql, &e),
            (
                1064,
                format!("{PREFIX} line {line} column {col} near \"{near}\"{MSG} ")
            ),
            "{sql}"
        ),
    }
}

fn assert_accepted(sql: &str) {
    if let Err(e) = parse(sql, &ParseOptions::default()) {
        panic!("{sql}: expected to parse, got {e}");
    }
}

/// v8.5.8 `parser_test.go:7792` (`TestVector`), the invalid corpus case.
#[test]
fn rejects_the_vector_double_case_of_the_go_corpus() {
    assert_rejected("CREATE TABLE t (a VECTOR<DOUBLE>)", 1, 33, ")");
}

/// Every statement that takes a column type: CREATE TABLE, ALTER TABLE ADD / MODIFY / CHANGE
/// COLUMN; with a length, column options after it, several lines.
#[test]
fn rejects_vector_double_in_every_column_definition() {
    assert_rejected("CREATE TABLE t (a VECTOR<DOUBLE>(3))", 1, 36, ")");
    assert_rejected(
        "CREATE TABLE t (a VECTOR<DOUBLE>(3), b int)",
        1,
        36,
        ", b int)",
    );
    assert_rejected(
        "CREATE TABLE t (a VECTOR<DOUBLE> NOT NULL)",
        1,
        36,
        "NOT NULL)",
    );
    assert_rejected("CREATE TABLE t (a int,\n b VECTOR<DOUBLE>\n)", 3, 2, ")");
    assert_rejected("ALTER TABLE t ADD COLUMN a VECTOR<DOUBLE>", 1, 41, "");
    assert_rejected("ALTER TABLE t MODIFY COLUMN a VECTOR<DOUBLE>(5)", 1, 47, "");
    assert_rejected("ALTER TABLE t CHANGE a b VECTOR<DOUBLE>", 1, 39, "");
}

/// No `return 1`: the parse goes on, and the first error is the one reported, before a later
/// check error, a later syntax error or a later statement.
#[test]
fn the_first_error_is_reported() {
    assert_rejected(
        "CREATE TABLE t (a VECTOR<double>, b VECTOR<double>)",
        1,
        33,
        ", b VECTOR<double>)",
    );
    assert_rejected("CREATE TABLE t (a VECTOR<DOUBLE>) foo", 1, 33, ") foo");
    assert_rejected("select 1; CREATE TABLE t (a VECTOR<DOUBLE>)", 1, 43, ")");
    assert_rejected(
        "CREATE TABLE t (a VECTOR<DOUBLE>); select 1",
        1,
        33,
        "); select 1",
    );
    // A later vector-index check (ErrSyntax, `return 1`) stops the parse; the first error is
    // still this one.
    assert_rejected(
        "CREATE TABLE t (a VECTOR<DOUBLE>); CREATE VECTOR INDEX idx ON t (a) USING HASH",
        1,
        33,
        "); CREATE VECTOR INDEX idx ON t (a) USING HASH",
    );
    assert_rejected(
        "CREATE TABLE t (a int, index idx (a) with parser x, b VECTOR<DOUBLE>)",
        1,
        69,
        ")",
    );
}

/// `VECTOR`, `VECTOR<FLOAT>`, with or without a length, are accepted.
#[test]
fn accepts_vector_float() {
    for sql in [
        "CREATE TABLE t (a VECTOR<FLOAT>)",
        "CREATE TABLE t (a VECTOR)",
        "CREATE TABLE t (a VECTOR(3))",
        "CREATE TABLE t (a VECTOR<FLOAT>(3))",
    ] {
        assert_accepted(sql);
    }
}
