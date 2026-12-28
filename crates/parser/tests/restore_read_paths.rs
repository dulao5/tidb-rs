//! Restore paths that parser_test.go does not pin (SET tidb_cloud_storage_uri, SELECT ... INTO
//! OUTFILE options, the LOCK / ALGORITHM options of index DDL, locking reads with TABLESAMPLE):
//! every statement of `tests/data/restore_read_paths.sql` must restore like TiDB v8.5.8, or fail
//! with TiDB's error code and message, as recorded by the Go parser in
//! `tests/data/restore_read_paths.jsonl` (see the header of the `.sql` file).
use tidb_parser::{ParseError, ParseOptions, parse};

/// Statements whose restore text differs from v8.5.8 on purpose, with the text we expect.
const KNOWN_DIFFERENCES: &[(&str, &str, &str)] = &[
    (
        "set session tidb_cloud_storage_uri = 'gcs://bucket/prefix?credentials-file=/a/b'",
        "SET @@SESSION.`tidb_cloud_storage_uri`=gcs://bucket/prefix?credentials-file=xxxxxx",
        "RedactURL carries the upstream security fixes after v8.5.8 (ruling R5 \
     redact-url-credentials in docs/testing/rulings.toml): v8.5.8 redacts no option of a \
     gcs URL",
    ),
    (
        "set TiDB_Cloud_Storage_URI = 's3://bucket/p?access-key=a'",
        "SET @@SESSION.`TiDB_Cloud_Storage_URI`=s3://bucket/p?access-key=xxxxxx",
        "v8.5.8 redacts only the lower-case spelling of the name (ruling R118)",
    ),
];

fn restore_all(src: &str) -> Result<String, ParseError> {
    let out = parse(src, &ParseOptions::default())?;
    let mut text = String::new();
    for (i, s) in out.stmts.iter().enumerate() {
        if i != 0 {
            text.push_str("; ");
        }
        s.restore(&mut text)
            .unwrap_or_else(|e| panic!("restore of {src:?}: {e}"));
    }
    Ok(text)
}

#[test]
fn restore_read_paths_like_tidb() {
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/data/restore_read_paths.jsonl"
    );
    let text = std::fs::read_to_string(path).expect("read restore_read_paths.jsonl");
    let mut failures = Vec::new();
    let (mut restored, mut rejected) = (0, 0);
    for line in text.lines().filter(|l| !l.trim().is_empty()) {
        let v: serde_json::Value = serde_json::from_str(line).expect("JSON line");
        let Some(src) = v["src"].as_str() else {
            continue; // provenance record
        };
        let got = restore_all(src);
        if let Some(want) = v["restore"].as_str() {
            restored += 1;
            let want = KNOWN_DIFFERENCES
                .iter()
                .find(|(s, ..)| *s == src)
                .map_or(want, |(_, ours, _)| *ours);
            match got {
                Ok(got) if got == want => {}
                other => failures.push(format!("src : {src}\nwant: {want}\ngot : {other:?}")),
            }
            continue;
        }
        rejected += 1;
        let want = v["error"].as_str().expect("restore or error");
        // `[parser:<code>]<message>` for an error an action appends; anything else is a syntax
        // error, whose position text the driver formats elsewhere.
        let coded = want
            .strip_prefix("[parser:")
            .and_then(|r| r.split_once(']'));
        match (coded, got) {
            (Some((code, msg)), Err(ParseError::Semantic(d)))
                if d.code.to_string() == code && d.msg == msg => {}
            (None, Err(ParseError::Syntax { .. })) => {}
            (_, other) => failures.push(format!("src : {src}\nwant: {want}\ngot : {other:?}")),
        }
    }
    for (src, ..) in KNOWN_DIFFERENCES {
        assert!(
            text.contains(&serde_json::to_string(src).unwrap()),
            "known difference not in the recorded statements: {src}"
        );
    }
    assert!(
        restored >= 35 && rejected >= 9,
        "only {restored} restored and {rejected} rejected statements"
    );
    assert!(
        failures.is_empty(),
        "{} statements differ from TiDB:\n{}",
        failures.len(),
        failures.join("\n\n")
    );
}

/// Go writes the raw bytes of a terminator or of a tidb_cloud_storage_uri value; the restore text
/// is a Rust `String`, so restore returns `Err` for bytes that are not UTF-8. The statement itself
/// is accepted as in Go (a one-byte ENCLOSED BY passes the length check).
#[test]
fn restore_of_non_utf8_bytes_is_an_error() {
    for src in [
        "select 1 into outfile '/tmp/1.csv' fields terminated by 0xff",
        "select 1 into outfile '/tmp/1.csv' fields enclosed by 0xff",
        "select 1 into outfile '/tmp/1.csv' lines starting by b'11111111'",
        "select 1 into outfile '/tmp/1.csv' fields defined null by x'ff'",
        "set tidb_cloud_storage_uri = 0xff",
    ] {
        let out = parse(src, &ParseOptions::default()).unwrap_or_else(|e| panic!("{src}: {e}"));
        let mut text = String::new();
        let err = out.stmts[0].restore(&mut text).unwrap_err();
        assert_eq!(err, "restore of a non-UTF-8 string value", "{src}");
    }
}

/// Go asserts the value of tidb_cloud_storage_uri to `ValueExpr` and panics on anything else;
/// restore returns `Err` instead.
#[test]
fn restore_of_a_non_literal_cloud_storage_uri_is_an_error() {
    for src in [
        "set tidb_cloud_storage_uri = concat('s3://', 'b')",
        "set tidb_cloud_storage_uri = default",
    ] {
        let out = parse(src, &ParseOptions::default()).unwrap_or_else(|e| panic!("{src}: {e}"));
        let mut text = String::new();
        let err = out.stmts[0].restore(&mut text).unwrap_err();
        assert_eq!(
            err, "the value of tidb_cloud_storage_uri is not a ValueExpr",
            "{src}"
        );
    }
}
