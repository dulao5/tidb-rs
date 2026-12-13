//! The digester after `identifier.`: Go v8.5.8's `sqlDigester` calls `Scanner.scan`, not
//! `Scanner.Lex`, and only `Lex` sets `identifierDot` (`pkg/parser/lexer.go:333`). So for the
//! digester a number after `t.` is a number, not an identifier, and `.5` after `a` is the decimal
//! `.5` (`startWithDot`). The parser still reads `t.1e1` as the column `1e1` of `t`. Every
//! expected text is Go's `parser.NormalizeDigest` (and `Restore` with
//! `format.DefaultRestoreFlags`) for the same statement. `1.e` (`` select `1` . `e` ``) depends on
//! the lexer's `scanFloat` fix and is tested with it, in `lexer_parity.rs`.
use tidb_parser::{ParseOptions, normalize_digest, parse};

#[test]
fn digest_reads_a_number_after_identifier_dot_as_a_number() {
    for (sql, want) in [
        ("select t.1e1 from t", "select `t` ? from `t`"),
        ("select a.5 from t", "select `a` ? from `t`"),
        ("select t.1 from t", "select `t` ? from `t`"),
        ("select t.123 from t", "select `t` ? from `t`"),
        ("select t.1a from t", "select `t` ? `a` from `t`"),
        ("select t.1.5 from t", "select `t` ? ? from `t`"),
        ("select t.0x1 from t", "select `t` ? `x1` from `t`"),
        ("select t.`a`.1e1 from t", "select `t` . `a` ? from `t`"),
        ("select t. 1e1 from t", "select `t` . ? from `t`"),
        ("select t .1e1 from t", "select `t` ? from `t`"),
        ("select t.1e1, a.5 from t", "select `t` ? , `a` ? from `t`"),
        // `.5e` is the token `invalid`, where the digest ends.
        ("select t.5e from t", "select `t`"),
        ("select a.5e from t", "select `a`"),
        // Unchanged: a wildcard and plain numbers.
        ("select t.* from t", "select `t` . * from `t`"),
        ("select 1.e1", "select ?"),
        ("select 1.5", "select ?"),
    ] {
        assert_eq!(normalize_digest(sql).0, want, "{sql:?}");
    }
}

#[test]
fn parser_still_reads_a_number_after_identifier_dot_as_a_name() {
    for (sql, want) in [
        ("select t.1e1 from t", "SELECT `t`.`1e1` FROM `t`"),
        ("select a.5 from t", "SELECT `a`.`5` FROM `t`"),
        ("select t.1.5 from t", "SELECT `t`.`1`.`5` FROM `t`"),
        ("select t. 1e1 from t", "SELECT `t`.`1e1` FROM `t`"),
        (
            "select t.1e1, a.5 from t",
            "SELECT `t`.`1e1`,`a`.`5` FROM `t`",
        ),
    ] {
        let out = parse(sql, &ParseOptions::default()).unwrap_or_else(|e| panic!("{sql:?}: {e}"));
        let mut got = String::new();
        out.stmts[0]
            .restore(&mut got)
            .unwrap_or_else(|e| panic!("{sql:?}: restore: {e}"));
        assert_eq!(got, want, "{sql:?}");
    }
}
