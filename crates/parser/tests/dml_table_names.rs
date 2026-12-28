//! `collect_table_names_checked` over INSERT / REPLACE / UPDATE / DELETE, whose AST is not ported:
//! the names must be the ones TiDB v8.5.8 finds in its AST (`tests/data/dml_table_names.jsonl`,
//! see the header of the `.sql` file). `SHOW GLOBAL BINDINGS` checks the SELECT privilege on them.
use tidb_parser::{ParseOptions, collect_table_names_checked, parse};

#[test]
fn dml_table_names_like_tidb() {
    let path = std::env::var("DML_TABLE_NAMES").unwrap_or_else(|_| {
        concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/data/dml_table_names.jsonl"
        )
        .to_owned()
    });
    let text = std::fs::read_to_string(path).expect("read dml_table_names.jsonl");
    let (mut n, mut failures) = (0, Vec::new());
    for line in text.lines() {
        let v: serde_json::Value = serde_json::from_str(line).expect("JSON line");
        let Some(src) = v["src"].as_str() else {
            continue; // provenance record
        };
        n += 1;
        let want: Vec<String> = serde_json::from_value(v["tables"].clone()).unwrap();
        let got = parse(src, &ParseOptions::default())
            .map_err(|e| format!("{e:?}"))
            .map(|out| {
                collect_table_names_checked(&out.stmts[0]).map(|names| {
                    let mut names: Vec<String> =
                        names.iter().map(|(s, t)| format!("{s}.{t}")).collect();
                    names.sort();
                    names
                })
            });
        if got.as_ref().ok().and_then(Option::as_ref) != Some(&want) {
            failures.push(format!("src : {src}\nwant: {want:?}\ngot : {got:?}"));
        }
    }
    assert!(n > 100, "{n} statements");
    assert!(
        failures.is_empty(),
        "{} of {n}:\n{}",
        failures.len(),
        failures.join("\n\n")
    );
}
