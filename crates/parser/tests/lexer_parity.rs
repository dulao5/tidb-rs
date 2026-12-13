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
//! - `startWithSlash` (`lexer.go:561-571`) with `scanFeatureIDs` (`lexer.go:995-1037`) and
//!   `tidbfeature.CanParseFeature` (`pkg/parser/tidb/features.go`): the body of
//!   `/*T![f1,f2] ... */` is SQL only if every feature is in v8.5.8's list (which has no
//!   `resource_group`); otherwise it is a comment. A malformed list is no list, so the comment
//!   is SQL that starts at the `[`.
//! - `scanFloat` (`lexer.go:938-970`): a number followed by `e` that is not an exponent is the
//!   identifier read from the start of the literal (`1.e` is `` `1`.`e` ``), and `startWithNumber`
//!   (`lexer.go:842-899`) sends a bit literal followed by `e`/`E` to `scanFloat`, which reads the
//!   decimal `0` (`0b1e5` is `0 AS b1e5`).
//!
//! Every expected code and text below is what the Go v8.5.8 parser (`parser.New().Parse`) gives
//! for the same statement: the code of the error (0, a plain `Scanner.Errorf` or syntax error,
//! which the server sends as 1064 with the syntax-error prefix) and its text. Restore texts are
//! Go's `Restore` with `format.DefaultRestoreFlags`, and normalized texts Go's
//! `parser.NormalizeDigest`.
use tidb_parser::{ParseOptions, format_parse_error_parts, normalize_digest, parse};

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

/// `(sql, restore text of its single statement)`.
fn assert_restores(cases: &[(&str, &str)]) {
    for &(sql, want) in cases {
        let out = parse(sql, &ParseOptions::default()).unwrap_or_else(|e| panic!("{sql}: {e}"));
        assert_eq!(out.stmts.len(), 1, "{sql}");
        let mut got = String::new();
        out.stmts[0]
            .restore(&mut got)
            .unwrap_or_else(|e| panic!("{sql}: restore: {e}"));
        assert_eq!(got, want, "{sql}");
    }
}

/// `(sql, Go's NormalizeDigest text)`.
fn assert_normalizes(cases: &[(&str, &str)]) {
    for &(sql, want) in cases {
        assert_eq!(normalize_digest(sql).0, want, "{sql}");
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

#[test]
fn tidb_comment_body_is_sql_only_for_features_the_parser_knows() {
    assert_restores(&[
        ("select 1 /*T![ttl] , 2 */", "SELECT 1,2"),
        (
            "select 1 /*T![auto_rand,auto_id_cache,auto_rand_base,clustered_index,force_inc,placement,ttl,global_index,affinity] , 2 */",
            "SELECT 1,2",
        ),
        // No list: always SQL.
        ("select 1 /*T! , 2 */", "SELECT 1,2"),
        // v8.5.8 does not list `resource_group`; feature IDs are case-sensitive.
        ("select 1 /*T![resource_group] , 2 */", "SELECT 1"),
        ("select 1 /*T![ttl,resource_group] , 2 */", "SELECT 1"),
        ("select 1 /*T![unknown] , 2 */", "SELECT 1"),
        ("select 1 /*T![TTL] , 2 */", "SELECT 1"),
        // A comment after an unknown feature list is never an optimizer hint.
        ("select 1 /*T![resource_group]+ , 2 */", "SELECT 1"),
        ("select /*T![resource_group]+ , 2 */ 1", "SELECT 1"),
        ("select 1 /*Tx , 2 */", "SELECT 1"),
        // An unterminated `/*T!` body ends at the end of the input.
        ("select 1 /*T![ttl]", "SELECT 1"),
    ]);
    // A malformed list is SQL from the `[`.
    assert_errors(&[
        (
            "select 1 /*T![] , 2 */",
            1064,
            "line 1 column 14 near \"[] , 2 */\" ",
        ),
        (
            "select 1 /*T![ttl,] , 2 */",
            1064,
            "line 1 column 14 near \"[ttl,] , 2 */\" ",
        ),
        (
            "select 1 /*T![,ttl] , 2 */",
            1064,
            "line 1 column 14 near \"[,ttl] , 2 */\" ",
        ),
        (
            "select 1 /*T![ttl x] , 2 */",
            1064,
            "line 1 column 14 near \"[ttl x] , 2 */\" ",
        ),
        (
            "select 1 /*T![ttl */",
            1064,
            "line 1 column 14 near \"[ttl */\" ",
        ),
        // An unknown feature makes it a comment, here an unterminated one.
        (
            "select 1 /*T![resource_group]",
            1064,
            "near '/*T![resource_group]' at line 1",
        ),
    ]);
    assert_normalizes(&[
        ("select 1 /*T![ttl] , 2 */", "select ..."),
        ("select 1 /*T![resource_group] , 2 */", "select ?"),
        ("select 1 /*T![] , 2 */", "select ? [ ] , ?"),
        ("select 1 /*T![ttl */", "select ? [ ttl"),
    ]);
}

#[test]
fn number_followed_by_a_dot_or_e_that_is_not_a_float() {
    assert_restores(&[
        ("select 1.e", "SELECT `1`.`e`"),
        ("select 1.5e", "SELECT `1`.`5e`"),
        ("select 1.5ex", "SELECT `1`.`5ex`"),
        ("select 1.5e from t", "SELECT `1`.`5e` FROM `t`"),
        ("select a.5e from t", "SELECT `a`.`5e` FROM `t`"),
        ("select t.1.e from t", "SELECT `t`.`1`.`e` FROM `t`"),
        ("select 0b1e5", "SELECT 0 AS `b1e5`"),
        ("select 0b1E5", "SELECT 0 AS `b1E5`"),
        ("select 0b101e", "SELECT 0 AS `b101e`"),
        // Unchanged: an exponent, an identifier without a '.', hex digits.
        ("select 1e", "SELECT `1e`"),
        ("select 1.e1", "SELECT 1e+01"),
        ("select 12.e5", "SELECT 1.2e+06"),
        ("select 0x1e5", "SELECT x'01e5'"),
        ("select 0b12", "SELECT `0b12`"),
    ]);
    assert_errors(&[("select 1.e+", 1064, "line 1 column 11 near \"\" ")]);
    assert_normalizes(&[
        ("select 1.e", "select `1` . `e`"),
        ("select 1.e+", "select `1` . `e` +"),
        ("select 0b1e5", "select ? `b1e5`"),
        ("select 0b1E5", "select ? `b1e5`"),
        ("select 1e", "select `1e`"),
    ]);
}

/// The digester after a bare `@@` (and `@@global.`, `@@session.`, `@@local.`): Go's digester
/// calls `scan`, where `startWithAt` (`lexer.go:641-679`) returns the next character as the
/// token without reading it, with an empty `lit` (the token 0 at the end of the input), so the
/// digester writes an empty word and then the character again. The parser still rejects these
/// statements with 1064 (ruling R45). Each `(sql, normalized text, digest)` is Go's
/// `NormalizeDigest`.
#[test]
fn digest_keeps_the_empty_token_of_a_bare_double_at() {
    for (sql, text, digest) in [
        (
            "select @@",
            "select ",
            "32c079f2c22dad448b27c3ea7bd10e9a4aa9e7276e3e43c23bcf4c99c379695a",
        ),
        (
            "select @@global.",
            "select ",
            "32c079f2c22dad448b27c3ea7bd10e9a4aa9e7276e3e43c23bcf4c99c379695a",
        ),
        (
            "select @@session.",
            "select ",
            "32c079f2c22dad448b27c3ea7bd10e9a4aa9e7276e3e43c23bcf4c99c379695a",
        ),
        (
            "select @@local.",
            "select ",
            "32c079f2c22dad448b27c3ea7bd10e9a4aa9e7276e3e43c23bcf4c99c379695a",
        ),
        (
            "select @@;",
            "select ",
            "32c079f2c22dad448b27c3ea7bd10e9a4aa9e7276e3e43c23bcf4c99c379695a",
        ),
        (
            "select @@\n",
            "select ",
            "32c079f2c22dad448b27c3ea7bd10e9a4aa9e7276e3e43c23bcf4c99c379695a",
        ),
        (
            "select 1 @@",
            "select ? ",
            "1bbe0f578fe3aa0120e8f64660a10ea43e1c71391d9595f10930134c381593cd",
        ),
        (
            "select 1 @@;",
            "select ? ",
            "1bbe0f578fe3aa0120e8f64660a10ea43e1c71391d9595f10930134c381593cd",
        ),
        (
            "select @@+1",
            "select  + ?",
            "efc94955a6ef2191b0d9caff77b0bdd09ed4299594388ddf9c7317219808207b",
        ),
        (
            "select @@global.+1",
            "select  + ?",
            "efc94955a6ef2191b0d9caff77b0bdd09ed4299594388ddf9c7317219808207b",
        ),
        (
            "select @@(1)",
            "select  ( ? )",
            "636830d2c2363d57d1e40bd24004157cbde06e6df93362938067363143205166",
        ),
        (
            "select @@ 1",
            "select  ?",
            "82fa15da950dfa90fb9dd3100e82be6336c8787b6dce7f95e5258cd59e561177",
        ),
        (
            "select @@+@@-1",
            "select  +  - ?",
            "86761188a01d4f9da82e90758460a7f5f1327f433fe08430069266cc72e0ba43",
        ),
        (
            "select @@@1",
            "select  @1",
            "041020f8ce0e5a3b20b618bb2897b39fab4ba69f5d77efe00034062a1f5c31d1",
        ),
        (
            "select 2 from t where a=@@)",
            "select ? from `t` where `a` =  )",
            "24937770d0f18aec6cd3df40802e3a00017e13d2bf57fd15c9bb334a4e6b90a5",
        ),
    ] {
        let (got_text, got_digest) = normalize_digest(sql);
        assert_eq!(got_text, text, "{sql:?}");
        assert_eq!(got_digest.string(), digest, "{sql:?}");
    }
    // The parser keeps rejecting them (R45).
    for sql in ["select @@", "select @@global.", "select @@+1"] {
        assert_eq!(parse_error(sql).0, 1064, "{sql:?}");
    }
}
