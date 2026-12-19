//! The digester's lexer is Go v8.5.8's `NewScanner("")` (`pkg/parser/digester.go:143`), whose
//! `supportWindowFunc` is false: the `windowFuncTokenMap` words (`pkg/parser/misc.go:972-987`:
//! `over`, `rank`, `row_number`, `lead`, `cume_dist`, `window`, ...) are identifiers there, so the
//! digest text back-quotes them. Every expected text and digest is Go's `parser.NormalizeDigest`
//! (`DIGEST_TEXT` / `DIGEST` of `information_schema.statements_summary` on v8.5.8) for the same
//! statement.
use tidb_parser::normalize_digest;

#[test]
fn digest_quotes_window_function_words_as_identifiers() {
    for (sql, want, digest) in [
        (
            "select a, sum(b), rank() over (order by sum(b)) from t group by a with rollup;",
            "select `a` , sum ( `b` ) , `rank` ( ) `over` ( order by sum ( `b` ) ) from `t` group by `a` with rollup",
            "8cab9f5b31cc8cc61f7bbab2986fd84f3dd0c646eaa79b6490534355dafe81df",
        ),
        (
            "select a, sum(b) over () from t group by a, b with rollup;",
            "select `a` , sum ( `b` ) `over` ( ) from `t` group by `a` , `b` with rollup",
            "cbce954ddd3b316da40a8394903852827b4b3c3f5424a9eb68469bc495a3f166",
        ),
        (
            "select row_number() over w, lead(a,1) over (partition by a rows between 1 preceding \
             and current row), cume_dist() over w from w window w as (order by a)",
            "select `row_number` ( ) `over` `w` , `lead` ( `a` , ? ) `over` ( partition by `a` rows \
             between ? preceding and current row ) , `cume_dist` ( ) `over` `w` from `w` `window` \
             `w` as ( order by `a` )",
            "7df9b35ed3c4c2bf0014623e7e03b2cad997cdf9cdab8b3f0ca5eb36dc5593b4",
        ),
    ] {
        let (text, d) = normalize_digest(sql);
        assert_eq!(text, want, "{sql:?}");
        assert_eq!(d.string(), digest, "{sql:?}");
    }
}
