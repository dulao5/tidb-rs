//! The text of the last select field before `FROM DUAL` (Go v8.5.8 `parser.y`
//! `SelectStmtFromDualTable`, `lastEnd := yyS[yypt-1].offset - 1`): it is the source from the
//! field's start up to **one byte before** `FROM`, untrimmed, so it keeps the space and comments
//! before `FROM` except their last byte. The other fields, an aliased last field and every
//! statement without `FROM DUAL` keep the trimmed text. The text is the result column name of an
//! expression field (after the planner removes `/*!` version markers and `*/`), so the expected
//! texts below are the names a Go v8.5.8 server returns, before that removal; the server-level
//! test of the names is `crates/server/tests/literal_column_metadata.rs`.
use tidb_parser::ast::Stmt;
use tidb_parser::{ParseOptions, parse};

/// `(sql, text of each select field of the statement)`.
fn assert_field_texts(cases: &[(&str, &[&str])]) {
    for &(sql, want) in cases {
        let out = parse(sql, &ParseOptions::default()).unwrap_or_else(|e| panic!("{sql:?}: {e}"));
        let Stmt::Select(sel) = &out.stmts[0] else {
            panic!("{sql:?}: expected a SELECT");
        };
        let got: Vec<&str> = sel
            .fields
            .fields
            .iter()
            .map(|f| {
                let sp = f.text.unwrap_or_else(|| panic!("{sql:?}: no field text"));
                &sql[sp.start()..sp.end()]
            })
            .collect();
        assert_eq!(got, want, "{sql:?}");
    }
}

#[test]
fn last_field_before_from_dual_keeps_the_text_up_to_one_byte_before_from() {
    assert_field_texts(&[
        ("select 1+1   from dual", &["1+1  "]),
        ("select 1+1   from dual where 1", &["1+1  "]),
        ("select 1+1   FROM DUAL", &["1+1  "]),
        ("select 1+1   from  dual", &["1+1  "]),
        (
            "select 1+1   from dual where 1 group by 1 order by 1 limit 1",
            &["1+1  "],
        ),
        // Only the last field.
        ("select 1+1  , 2+2   from dual", &["1+1", "2+2  "]),
        ("select 1+1\t\n  from dual", &["1+1\t\n "]),
        // Comments before FROM stay, cut by one byte.
        ("select 1+1 /* c */  from dual", &["1+1 /* c */ "]),
        ("select 1+1 -- c\n  from dual", &["1+1 -- c\n "]),
        ("select 1+1 # c\n  from dual", &["1+1 # c\n "]),
        ("select 1+1 /*!40101  from dual */", &["1+1 /*!40101 "]),
        // With no space before FROM, the field's own last byte goes.
        ("select (1+1)from dual", &["(1+1"]),
        ("select 1+1,(2+2)from dual", &["1+1", "(2+2"]),
        ("select 1+1/* c */from dual", &["1+1/* c *"]),
        ("select 1+1-- c\nfrom dual", &["1+1-- c"]),
        // One space: the text is the trimmed one.
        ("select 1+1 from dual", &["1+1"]),
        ("select 1+1\nfrom dual", &["1+1"]),
        (
            "select concat('a', 'b')   from dual",
            &["concat('a', 'b')  "],
        ),
        (
            "select (select 1+1   from dual)   from dual",
            &["(select 1+1   from dual)  "],
        ),
        // An aliased field keeps its trimmed text.
        ("select 1+1  as x   from dual", &["1+1  as x"]),
    ]);
}

#[test]
fn field_text_without_from_dual_is_trimmed() {
    assert_field_texts(&[
        ("select a+1   from t limit 1", &["a+1"]),
        ("select 1+1   from t limit 1", &["1+1"]),
        ("select a+1   , a+2   from t limit 1", &["a+1", "a+2"]),
        ("select a+1  , 1+1   from t limit 1", &["a+1", "1+1"]),
        ("select a+1   from t order by a limit 1", &["a+1"]),
        ("select a+1   from t group by a limit 1", &["a+1"]),
        ("select a+1   from t where a=1", &["a+1"]),
        (
            "select concat(a, 'b')   from t limit 1",
            &["concat(a, 'b')"],
        ),
        ("select 1+1   ", &["1+1"]),
        ("select 1+1   ;", &["1+1"]),
        ("select 1+1   limit 1", &["1+1"]),
        ("select 1+1   order by 1", &["1+1"]),
        ("select 1+1   group by 1", &["1+1"]),
        ("select (select 1+1   ) from dual", &["(select 1+1   )"]),
    ]);
}
