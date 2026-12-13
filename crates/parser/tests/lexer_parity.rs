//! Lexer checks of Go TiDB v8.5.8 that the hand-written lexer missed (found by comparing
//! `crates/parser/src/lexer.rs` with `pkg/parser/lexer.go` and `misc.go` of v8.5.8):
//!
//! - `Scanner.updateParenthesesDepth` (`lexer.go:342-353`): more than 10000 open parentheses
//!   is `ErrParse` "parentheses nesting depth exceeds maximum 10000".
//! - `startWithNumber` (`lexer.go:849-899`): `0X...` is a hex literal, which `toHex`
//!   (`yy_parser.go:350-358`) rejects ("hex literal: invalid hexadecimal format 0X1F"); a hex
//!   or bit literal followed by '.' is scanned again by `scanFloat` as the decimal `0`.
//! - `toHex` for `x'...'` with an odd number of digits: the error text carries the
//!   `ParseHexStr` message.
//! - `toFloat` (`yy_parser.go:333-347`): a float out of the float64 range is
//!   `ErrIllegalValueForType` (1367).
//! - `startWithDot` (`lexer.go:901-916`): `.5e` (a number that starts with '.' and that
//!   `scanFloat` turns into an identifier) is the token `invalid`.
//!
//! Every expected code and text below is what the Go v8.5.8 parser (`parser.New().Parse`) gives
//! for the same statement: the code of the error (0, a plain `Scanner.Errorf` or syntax error,
//! which the server sends as 1064 with the syntax-error prefix) and its text.
use tidb_parser::{ParseOptions, format_parse_error_parts, parse};

const SYNTAX_PREFIX: &str = "You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use ";

/// `(code, text)` of the parse error, with the syntax-error prefix of a 1064 removed.
fn parse_error(sql: &str) -> (u16, String) {
    let err = match parse(sql, &ParseOptions::default()) {
        Ok(_) => panic!("{sql}: expected a parse error"),
        Err(e) => e,
    };
    let (code, msg) = format_parse_error_parts(sql, &err);
    let msg = msg.strip_prefix(SYNTAX_PREFIX).unwrap_or(&msg).to_owned();
    (code, msg)
}

fn assert_errors(cases: &[(&str, u16, &str)]) {
    for &(sql, code, text) in cases {
        assert_eq!(parse_error(sql), (code, text.to_owned()), "{sql}");
    }
}

fn assert_parses(sqls: &[&str]) {
    for sql in sqls {
        if let Err(e) = parse(sql, &ParseOptions::default()) {
            panic!("{sql}: expected to parse, got {e}");
        }
    }
}

#[test]
fn more_than_10000_open_parentheses_is_a_parse_error() {
    let nested = |n: usize| format!("{}1{}", "(".repeat(n), ")".repeat(n));
    assert_errors(&[(
        &format!("select {}", nested(10001)),
        1064,
        "parentheses nesting depth exceeds maximum 10000",
    )]);
    assert_parses(&[&format!("select {}", nested(10000))]);
    // An error before the 10001st parenthesis is reported first, as Go's parser reads the
    // tokens one by one.
    let sql = format!("select 1 1, {}", nested(10001));
    assert_eq!(parse_error(&sql).0, 1064);
    assert!(
        parse_error(&sql)
            .1
            .starts_with("line 1 column 10 near \"1, ((("),
        "{sql}"
    );
}

#[test]
fn uppercase_0x_is_a_hex_literal_that_to_hex_rejects() {
    assert_errors(&[
        (
            "select 0X1F",
            1064,
            "line 1 column 11 near \"0X1F\"hex literal: invalid hexadecimal format 0X1F ",
        ),
        (
            "select 0Xab from t",
            1064,
            "line 1 column 11 near \"0Xab from t\"hex literal: invalid hexadecimal format 0Xab ",
        ),
        (
            "select a from t where a = 0X0A",
            1064,
            "line 1 column 30 near \"0X0A\"hex literal: invalid hexadecimal format 0X0A ",
        ),
        // A syntax error before it wins.
        (
            "select 1 1, 0X1F",
            1064,
            "line 1 column 10 near \"1, 0X1F\" ",
        ),
    ]);
    // `0X` without hex digits, or followed by an identifier character, is an identifier.
    assert_parses(&[
        "select 0X",
        "select 0Xg",
        "select 0X1g",
        "select 0B1",
        "select 0x1F",
        "select 0x1Fg",
    ]);
}

#[test]
fn odd_length_x_quote_literal_error_carries_the_parse_hex_str_message() {
    assert_errors(&[
        (
            "select x'1'",
            1064,
            "line 1 column 11 near \"x'1'\"hex literal: invalid hexadecimal format, must even numbers, but 1 ",
        ),
        (
            "select X'abc' from t",
            1064,
            "line 1 column 13 near \"X'abc' from t\"hex literal: invalid hexadecimal format, must even numbers, but 3 ",
        ),
        (
            "select 1, x'123'",
            1064,
            "line 1 column 16 near \"x'123'\"hex literal: invalid hexadecimal format, must even numbers, but 3 ",
        ),
        // The first bad literal is reported.
        (
            "select x'1', 1e500",
            1064,
            "line 1 column 11 near \"x'1', 1e500\"hex literal: invalid hexadecimal format, must even numbers, but 1 ",
        ),
    ]);
    assert_parses(&["select x'12'"]);
}

#[test]
fn float_out_of_float64_range_is_illegal_double() {
    assert_errors(&[
        (
            "select 1e500",
            1367,
            "Illegal double '1e500' value found during parsing",
        ),
        (
            "select 1.7976931348623159e308",
            1367,
            "Illegal double '1.7976931348623159e308' value found during parsing",
        ),
        (
            "select -1e309 from t",
            1367,
            "Illegal double '1e309' value found during parsing",
        ),
        (
            "select 1, .9e999",
            1367,
            "Illegal double '.9e999' value found during parsing",
        ),
        (
            "select 1e500, x'1'",
            1367,
            "Illegal double '1e500' value found during parsing",
        ),
    ]);
    // Underflow is not a range error for strconv.ParseFloat here: the value is 0.
    assert_parses(&["select 1e-400", "select 1e308"]);
}

#[test]
fn dot_number_that_becomes_an_identifier_is_invalid() {
    assert_errors(&[
        ("select .5e", 1064, "line 1 column 7 near \".5e\" "),
        (
            "select .5e from t",
            1064,
            "line 1 column 7 near \".5e from t\" ",
        ),
        (
            "select .5ex from t",
            1064,
            "line 1 column 7 near \".5ex from t\" ",
        ),
        ("select 1 + .5E", 1064, "line 1 column 11 near \".5E\" "),
    ]);
    assert_parses(&["select .5e1", "select 1.5e"]);
}

#[test]
fn hex_or_bit_literal_followed_by_a_dot_is_the_decimal_zero() {
    assert_errors(&[
        (
            "select 0x1.5 from t",
            1064,
            "line 1 column 11 near \".5 from t\" ",
        ),
        (
            "select 0x1e.5 from t",
            1064,
            "line 1 column 12 near \".5 from t\" ",
        ),
        (
            "select 0b1.1 from t",
            1064,
            "line 1 column 11 near \".1 from t\" ",
        ),
        ("select 0X1.5", 1064, "line 1 column 11 near \".5\" "),
    ]);
}
