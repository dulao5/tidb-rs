//! The digester writes the name of a user or system variable as Go v8.5.8's `startWithAt`
//! (`pkg/parser/lexer.go:641-679`) gives it in the token's `lit`: a quoted name is unquoted, so
//! `select @@'a'` normalizes like `select @@a`, and the digests are the same. Every expected text
//! is Go's `parser.NormalizeDigest` for the same statement.
use tidb_parser::normalize_digest;

#[test]
fn digest_writes_quoted_variable_names_unquoted() {
    for (sql, want) in [
        ("select @@'a'", "select @@a"),
        ("select @@`a`", "select @@a"),
        ("select @@\"a\"", "select @@a"),
        ("select @@global.'a'", "select @@global.a"),
        ("select @@GLOBAL.'A'", "select @@global.a"),
        ("select @@session.`a`", "select @@session.a"),
        ("select @@local.'a'", "select @@local.a"),
        (
            "select @@global.`max_connections`",
            "select @@global.max_connections",
        ),
        ("select @@'a''b'", "select @@a'b"),
        ("select @@`a``b`", "select @@a`b"),
        ("select @@'a\\'b'", "select @@a'b"),
        ("select @@'A b'", "select @@a b"),
        ("select @@'中'", "select @@中"),
        ("select @@''", "select @@"),
        ("select @'a'", "select @a"),
        ("select @`a`", "select @a"),
        ("select @\"a\"", "select @a"),
        // Unquoted names are unchanged.
        ("select @@a", "select @@a"),
        ("select @@global.a", "select @@global.a"),
        ("select @a", "select @a"),
        ("select @@`A`.b", "select @@a . `b`"),
    ] {
        assert_eq!(normalize_digest(sql).0, want, "{sql:?}");
    }
    // Go's `NormalizeDigest` digest of `select @@'a'`, the same as for `select @@a`.
    for sql in ["select @@'a'", "select @@a"] {
        assert_eq!(
            normalize_digest(sql).1.string(),
            "59262c508d064c21382fe0610871219b9bc5bbb8b5c039fa611212350dd33990",
            "{sql:?}"
        );
    }
}
