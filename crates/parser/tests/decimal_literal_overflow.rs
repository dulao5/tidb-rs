//! Decimal literals longer than a `MyDecimal` holds (9 words of 9 digits), as Go TiDB v8.5.8's
//! `toDecimal` (`pkg/parser/yy_parser.go:319-331`) converts them with the parser driver's
//! `ast.NewDecimal` (`MyDecimal.FromString`, `pkg/types/parser_driver/value_expr.go:47-54`):
//!
//! - an integer part of more than 81 digits overflows: the warning 1292 `Truncated incorrect
//!   DECIMAL value: '<the last 81 integer digits, without leading zeros>'` and the value
//!   `mysql.DefaultDecimal` (65 nines). An integer literal beyond uint64 is a decimal literal
//!   (`toInt`), so this holds for integers too;
//! - a longer fraction is cut to the words that fit next to the integer part, with no warning.
//!
//! The Go parser's test driver panics on these literals, so the expected values come from a
//! Go v8.5.8 server (`tidb-server --store=unistore` built from the pinned tree): the result
//! value and `SHOW WARNINGS` of `SELECT <literal>`, and the restore text from `SHOW CREATE VIEW`
//! of a view on the same `SELECT`.
use tidb_parser::{ParseOptions, parse};

/// A statement, its restore text and the `(code, text)` of its warnings.
type Case = (String, String, Vec<(u16, String)>);

const NINES65: &str = "99999999999999999999999999999999999999999999999999999999999999999";

/// "1234567890" nine times and "1": 91 digits.
fn digits91() -> String {
    format!("{}1", "1234567890".repeat(9))
}

/// The restore text of the single statement of `sql` and the `(code, text)` of its warnings.
fn parse_restore(sql: &str) -> (String, Vec<(u16, String)>) {
    let out = parse(sql, &ParseOptions::default()).unwrap_or_else(|e| panic!("{sql}: {e}"));
    assert_eq!(out.stmts.len(), 1, "{sql}");
    let mut s = String::new();
    out.stmts[0]
        .restore(&mut s)
        .unwrap_or_else(|e| panic!("{sql}: restore: {e}"));
    let warns = out
        .warnings
        .iter()
        .map(|d| (d.code, d.msg.clone()))
        .collect();
    (s, warns)
}

fn truncated(digits: &str) -> (u16, String) {
    (
        1292,
        format!("Truncated incorrect DECIMAL value: '{digits}'"),
    )
}

/// An integer part of more than 81 digits: `mysql.DefaultDecimal` and warning 1292 with the
/// last 81 integer digits (Go v8.5.8 server: value and `SHOW WARNINGS`).
#[test]
fn integer_part_over_81_digits_is_the_default_decimal_with_a_warning() {
    let d91 = digits91();
    let last81 = &d91[10..];
    let ones81 = "1".repeat(81);
    // The first 81 digits differ from the last 81 here.
    let mixed = format!("9999999998{}", "7".repeat(81));
    let sevens81 = "7".repeat(81);
    let cases: Vec<Case> = vec![
        (
            format!("select {d91}"),
            format!("SELECT {NINES65}"),
            vec![truncated(last81)],
        ),
        (
            format!("select {}", "1".repeat(82)),
            format!("SELECT {NINES65}"),
            vec![truncated(&ones81)],
        ),
        (
            format!("select -{d91}"),
            format!("SELECT -{NINES65}"),
            vec![truncated(last81)],
        ),
        (
            format!("select {d91} + 0"),
            format!("SELECT {NINES65}+0"),
            vec![truncated(last81)],
        ),
        (
            format!("select {mixed}"),
            format!("SELECT {NINES65}"),
            vec![truncated(&sevens81)],
        ),
        // A fraction does not matter once the integer part overflows.
        (
            format!("select {mixed}.55"),
            format!("SELECT {NINES65}"),
            vec![truncated(&sevens81)],
        ),
        (
            format!("select {}.5", "1".repeat(82)),
            format!("SELECT {NINES65}"),
            vec![truncated(&ones81)],
        ),
        // The overflowed decimal prints without leading zeros.
        (
            format!("select 1{}", "0".repeat(81)),
            format!("SELECT {NINES65}"),
            vec![truncated("0")],
        ),
        (
            format!("select 5{}7", "0".repeat(80)),
            format!("SELECT {NINES65}"),
            vec![truncated("7")],
        ),
        // Leading zeros count as digits of `FromString` (the integer `0...0` is an intLit).
        (
            format!("select {}.5", "0".repeat(90)),
            format!("SELECT {NINES65}"),
            vec![truncated("0")],
        ),
        // One warning per literal, in order.
        (
            format!("select 1{} as x, 2{}", "0".repeat(81), "0".repeat(85)),
            format!("SELECT {NINES65} AS `x`,{NINES65}"),
            vec![truncated("0"), truncated("0")],
        ),
        // The window frame bound (`NumLiteral`).
        (
            format!(
                "select sum(a) over (order by a range between {d91} preceding and current row) as s from t"
            ),
            format!(
                "SELECT SUM(`a`) OVER (ORDER BY `a` RANGE BETWEEN {NINES65} PRECEDING AND CURRENT ROW) AS `s` FROM `t`"
            ),
            vec![truncated(last81)],
        ),
    ];
    for (sql, restore, warns) in cases {
        assert_eq!(parse_restore(&sql), (restore, warns), "{sql}");
    }
}

/// Literals that fit, or whose fraction `FromString` cuts without a warning, keep their value
/// (Go v8.5.8 server: value, no warning, and the restore text of a view).
#[test]
fn literals_that_fit_keep_their_value_without_a_warning() {
    let d91 = digits91();
    let cases: Vec<(String, String)> = vec![
        ("1".repeat(81), "1".repeat(81)),
        // A float literal is not a decimal.
        (
            format!("{}e0", "1".repeat(82)),
            "1.111111111111111e+81".into(),
        ),
        (
            format!("0.{}", &d91[..90]),
            "0.123456789012345678901234567890123456789012345678901234567890123456789012".into(),
        ),
        (
            format!("{}.{}", "9".repeat(45), "9".repeat(45)),
            format!("{}.{}", "9".repeat(45), "9".repeat(36)),
        ),
        (
            format!("{}.{}", "1".repeat(65), "1".repeat(16)),
            format!("{}.{}", "1".repeat(65), "1".repeat(9)),
        ),
        (
            format!("0.{}1", "0".repeat(85)),
            format!("0.{}", "0".repeat(72)),
        ),
        (
            format!(".{}", "1".repeat(85)),
            format!("0.{}", "1".repeat(81)),
        ),
        (
            format!("00{}.{}", "1".repeat(10), "5".repeat(80)),
            format!("{}.{}", "1".repeat(10), "5".repeat(63)),
        ),
        ("1.50".into(), "1.50".into()),
        ("0001.5".into(), "1.5".into()),
    ];
    for (lit, value) in cases {
        let sql = format!("select {lit}");
        let (restore, warns) = parse_restore(&sql);
        let restore = restore
            .strip_prefix("SELECT ")
            .unwrap_or(&restore)
            .to_owned();
        assert_eq!((restore, warns), (value, vec![]), "{sql}");
    }
}
