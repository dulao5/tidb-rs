//! Replays the Go-generated vectors `tests/vectors/v8.5.8/<target>/hintparser.jsonl.gz`
//! (tracker `govec`, domain "hintparser") against the Rust hint parser and `TableOptimizerHint`
//! / `SelectStmt` `Restore`.

use serde_json::{Map, Value, json};
use std::io::Read;

use tidb_base::mysql::SQLMode;
use tidb_parser::ast::{HintData, HintTable, LeadingItem, LeadingList, Stmt, TableOptimizerHint};
use tidb_parser::model::CIStr;
use tidb_parser::{Diagnostic, ParseOptions, Pos, parse, parse_hint};

const GO_TARGET: &str = if cfg!(target_arch = "x86_64") {
    "amd64"
} else if cfg!(target_arch = "aarch64") {
    "arm64"
} else {
    "unsupported"
};

fn ser_cistr(c: &CIStr) -> Value {
    json!({"o": c.o, "l": c.l})
}

fn ser_table(t: &HintTable) -> Value {
    let mut m = Map::new();
    if !t.db_name.o.is_empty() || !t.db_name.l.is_empty() {
        m.insert("db".into(), ser_cistr(&t.db_name));
    }
    if !t.table_name.o.is_empty() || !t.table_name.l.is_empty() {
        m.insert("tbl".into(), ser_cistr(&t.table_name));
    }
    if !t.qb_name.o.is_empty() || !t.qb_name.l.is_empty() {
        m.insert("qb".into(), ser_cistr(&t.qb_name));
    }
    if !t.partition_list.is_empty() {
        m.insert(
            "parts".into(),
            Value::Array(t.partition_list.iter().map(ser_cistr).collect()),
        );
    }
    Value::Object(m)
}

fn ser_leading(ll: &LeadingList) -> Value {
    // Iterative serialization isn't needed for test vectors (max valid depth is 16),
    // but keep recursion bounded.
    let mut items = Vec::with_capacity(ll.items.len());
    for it in &ll.items {
        match it {
            LeadingItem::Table(t) => items.push(json!({"tbl": ser_table(t)})),
            LeadingItem::List(sub) => items.push(json!({"list": ser_leading(sub)})),
        }
    }
    Value::Array(items)
}

fn ser_hint_data(d: &HintData) -> Value {
    match d {
        HintData::MaxExecutionTime(v) => json!({"u64": v}),
        HintData::MemoryQuota(v) => json!({"i64": v}),
        HintData::NthPlan(v) => json!({"i64": v}),
        HintData::Bool(b) => json!({"bool": b}),
        HintData::ResourceGroup(s) => json!({"str": s}),
        HintData::QueryType(c) | HintData::ReadFromStorage(c) => json!({"cistr": ser_cistr(c)}),
        HintData::SetVar(sv) => json!({"set_var": {"var": sv.var_name, "val": sv.value}}),
        HintData::TimeRange(tr) => json!({"time_range": {"from": tr.from, "to": tr.to}}),
        HintData::Leading(ll) => json!({"leading": ser_leading(ll)}),
    }
}

fn ser_hints(hs: &[TableOptimizerHint]) -> Value {
    if hs.is_empty() {
        return Value::Null;
    }
    let mut out = Vec::with_capacity(hs.len());
    for h in hs {
        let mut r_def = String::new();
        h.restore_with_flags(&mut r_def, false);
        let mut r_noschema = String::new();
        h.restore_with_flags(&mut r_noschema, true);

        let mut m = Map::new();
        m.insert("name".into(), ser_cistr(&h.hint_name));
        if !h.qb_name.o.is_empty() || !h.qb_name.l.is_empty() {
            m.insert("qb".into(), ser_cistr(&h.qb_name));
        }
        if !h.tables.is_empty() {
            m.insert(
                "tables".into(),
                Value::Array(h.tables.iter().map(ser_table).collect()),
            );
        }
        if !h.indexes.is_empty() {
            m.insert(
                "indexes".into(),
                Value::Array(h.indexes.iter().map(ser_cistr).collect()),
            );
        }
        if let Some(d) = &h.hint_data {
            m.insert("data".into(), ser_hint_data(d));
        }
        m.insert("restore_default".into(), json!(r_def));
        m.insert("restore_no_schema".into(), json!(r_noschema));
        out.push(Value::Object(m));
    }
    Value::Array(out)
}

fn ser_warns(ws: &[Diagnostic]) -> Value {
    if ws.is_empty() {
        return Value::Null;
    }
    Value::Array(
        ws.iter()
            .map(|w| {
                let msg = if w.code != 0 {
                    format!("[parser:{}]{}", w.code, w.msg)
                } else {
                    w.msg.clone()
                };
                json!({"code": w.code, "msg": msg})
            })
            .collect(),
    )
}

#[test]
fn govec_hintparser() {
    let path = std::env::var("GOVEC_HINTPARSER_FILE").unwrap_or_else(|_| {
        format!(
            "{}/tests/vectors/v8.5.8/{GO_TARGET}/hintparser.jsonl.gz",
            env!("CARGO_MANIFEST_DIR")
        )
    });
    let raw = std::fs::read(&path).unwrap_or_else(|e| panic!("read {path}: {e}"));
    let mut dec = flate2::read::GzDecoder::new(raw.as_slice());
    let mut text = String::new();
    dec.read_to_string(&mut text).unwrap();

    let mut lines = text.lines();
    let header: Value = serde_json::from_str(lines.next().expect("header")).unwrap();
    let expected_records = header["records"].as_u64().unwrap() as usize;

    let mut checked = 0usize;
    let mut diffs = Vec::new();

    for (idx, line) in lines.enumerate() {
        if line.is_empty() {
            continue;
        }
        let rec: Value = serde_json::from_str(line).unwrap();
        let op = rec["op"].as_str().unwrap();
        let args = rec["args"].as_array().unwrap();
        let want = &rec["out"];

        let got = match op {
            "parse_hint" => {
                let input = args[0].as_str().unwrap();
                let mode = SQLMode(args[1].as_u64().unwrap() as i64);
                let pos = Pos {
                    line: args[2].as_u64().unwrap() as usize,
                    col: args[3].as_u64().unwrap() as usize,
                    offset: args[4].as_u64().unwrap() as usize,
                };
                let (hints, warns) = parse_hint(input, mode, pos);
                json!({
                    "hints": ser_hints(&hints),
                    "warns": ser_warns(&warns),
                })
            }
            "parse_sql_hint" => {
                let sql = args[0].as_str().unwrap();
                let mode = SQLMode(args[1].as_u64().unwrap() as i64);
                let opts = ParseOptions {
                    sql_mode: mode,
                    ..Default::default()
                };
                let out = parse(sql, &opts).unwrap_or_else(|e| {
                    panic!("record {idx} ({op} {sql:?}) failed to parse: {e}");
                });
                assert_eq!(out.stmts.len(), 1, "record {idx}: expected 1 stmt");
                let stmt = &out.stmts[0];
                let hints = match stmt {
                    Stmt::Select(sel) => sel.table_hints.as_slice(),
                    _ => &[],
                };
                let mut restore = String::new();
                stmt.restore(&mut restore).unwrap_or_else(|e| {
                    panic!("record {idx} ({op} {sql:?}) restore failed: {e}");
                });
                json!({
                    "hints": ser_hints(hints),
                    "restore": restore,
                    "warns": ser_warns(&out.warnings),
                })
            }
            other => panic!("unknown op {other}"),
        };

        if &got != want {
            diffs.push(format!(
                "record #{} ({} {:?}):\n  got:  {}\n  want: {}",
                idx + 1,
                op,
                args[0],
                got,
                want
            ));
            if diffs.len() >= 10 {
                break;
            }
        }
        checked += 1;
    }

    assert!(
        diffs.is_empty(),
        "hintparser govec mismatches ({} shown):\n{}",
        diffs.len(),
        diffs.join("\n\n")
    );
    assert_eq!(checked, expected_records);
}
