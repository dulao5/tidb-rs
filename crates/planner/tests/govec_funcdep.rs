//! Replays the govec `funcdep` vectors (tidb-rs-tracker `govec/domains/funcdep.go`):
//! functional dependency graph (`pkg/planner/funcdep/fd_graph.go`, block D09.13 /
//! `specs/D09.14-funcdep/spec.md` Part 1) against Go TiDB v8.5.8.
//!
//! `GOVEC_FUNCDEP_FILES` (comma-separated paths) replays extra artifacts as well.

use std::io::Read;
use std::panic::{AssertUnwindSafe, catch_unwind};

use serde_json::{Map, Value, json};
use tidb_base::intset::{FastIntSet, new_fast_int_set};
use tidb_planner::funcdep::{ArgOpts, FDSet, find_common_equiv_classes};

const GO_TARGET: &str = if cfg!(target_arch = "x86_64") {
    "amd64"
} else if cfg!(target_arch = "aarch64") {
    "arm64"
} else {
    "unsupported"
};

fn vectors() -> String {
    format!(
        "{}/tests/vectors/v8.5.8/{GO_TARGET}/funcdep.jsonl.gz",
        env!("CARGO_MANIFEST_DIR")
    )
}

fn decode_hex(s: &str) -> Vec<u8> {
    assert!(s.len().is_multiple_of(2), "odd hex length: {s}");
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len() / 2);
    for i in (0..bytes.len()).step_by(2) {
        let hi = (bytes[i] as char).to_digit(16).expect("hex digit") as u8;
        let lo = (bytes[i + 1] as char).to_digit(16).expect("hex digit") as u8;
        out.push((hi << 4) | lo);
    }
    out
}

fn int_set_from(v: Option<&Value>) -> FastIntSet {
    let Some(arr) = v.and_then(Value::as_array) else {
        return new_fast_int_set(&[]);
    };
    let vals: Vec<isize> = arr
        .iter()
        .map(|x| x.as_i64().expect("int col") as isize)
        .collect();
    new_fast_int_set(&vals)
}

fn apply_steps(s: &mut FDSet, steps: &[Value]) -> Vec<String> {
    let mut queries = Vec::new();
    for st in steps {
        let op = st["op"].as_str().expect("step op");
        match op {
            "strict" => {
                s.add_strict_functional_dependency(
                    int_set_from(st.get("a")),
                    int_set_from(st.get("b")),
                );
            }
            "lax" => {
                s.add_lax_functional_dependency(
                    int_set_from(st.get("a")),
                    int_set_from(st.get("b")),
                );
            }
            "nc" => {
                s.add_nc_functional_dependency(
                    int_set_from(st.get("a")),
                    int_set_from(st.get("b")),
                    int_set_from(st.get("c")),
                    st.get("strict").and_then(Value::as_bool).unwrap_or(false),
                    st.get("equiv").and_then(Value::as_bool).unwrap_or(false),
                );
            }
            "equiv" => {
                s.add_equivalence(&int_set_from(st.get("a")), &int_set_from(st.get("b")));
            }
            "equiv_union" => {
                s.add_equivalence_union(&int_set_from(st.get("a")));
            }
            "const" => {
                s.add_constants(&int_set_from(st.get("a")));
            }
            "not_null" => {
                s.make_not_null(int_set_from(st.get("a")));
            }
            "nullable" => {
                s.make_nullable(&int_set_from(st.get("a")));
            }
            "project" => {
                s.project_cols(&int_set_from(st.get("a")));
            }
            "max_one_row" => {
                s.max_one_row(int_set_from(st.get("a")));
            }
            "register" => {
                let raw = decode_hex(st.get("hex").and_then(Value::as_str).unwrap_or(""));
                let id = st.get("id").and_then(Value::as_i64).unwrap_or(0) as isize;
                s.register_unique_id(&raw, id);
            }
            "set_meta" => {
                s.group_by_cols = int_set_from(st.get("a"));
                s.has_agg_built = st.get("flag").and_then(Value::as_bool).unwrap_or(false);
            }
            "closure_strict" => {
                queries.push(s.closure_of_strict(&int_set_from(st.get("a"))).string());
            }
            "closure_lax" => {
                queries.push(s.closure_of_lax(&int_set_from(st.get("a"))).string());
            }
            "in_closure" => {
                let ok = s.in_closure(&int_set_from(st.get("a")), &int_set_from(st.get("b")));
                queries.push(ok.to_string());
            }
            "reduce" => {
                queries.push(s.reduce_cols(&int_set_from(st.get("a"))).string());
            }
            "lookup" => {
                let raw = decode_hex(st.get("hex").and_then(Value::as_str).unwrap_or(""));
                let (id, ok) = s.is_hash_code_registered(&raw);
                queries.push(format!("{id}:{ok}"));
            }
            other => panic!("unknown step op {other}"),
        }
    }
    queries
}

fn snapshot_fd(s: &FDSet, queries: Vec<String>) -> Value {
    let equivs: Vec<String> = s
        .equivalence_cols()
        .into_iter()
        .map(FastIntSet::string)
        .collect();
    let pk = s.find_primary_key().map(|p| p.string()).unwrap_or_default();
    let mut obj = Map::new();
    obj.insert("fd".to_owned(), json!(s.string()));
    obj.insert("const".to_owned(), json!(s.constant_cols().string()));
    obj.insert("equivs".to_owned(), json!(equivs));
    obj.insert("not_null".to_owned(), json!(s.not_null_cols.string()));
    obj.insert("all_cols".to_owned(), json!(s.all_cols().string()));
    obj.insert("pk".to_owned(), json!(pk));
    obj.insert("group_by".to_owned(), json!(s.group_by_cols.string()));
    obj.insert("has_agg".to_owned(), json!(s.has_agg_built));
    if !queries.is_empty() {
        obj.insert("queries".to_owned(), json!(queries));
    }
    Value::Object(obj)
}

fn exec_op(op: &str, args: &[Value]) -> Value {
    match op {
        "fd_script" => {
            let steps = args[0].as_array().map(Vec::as_slice).unwrap_or(&[]);
            let mut s = FDSet::default();
            let queries = apply_steps(&mut s, steps);
            snapshot_fd(&s, queries)
        }
        "fd_combine" => {
            let kind = args[0].as_str().expect("kind");
            let lhs_steps = args[1].as_array().map(Vec::as_slice).unwrap_or(&[]);
            let rhs_steps = args[2].as_array().map(Vec::as_slice).unwrap_or(&[]);
            let filter_steps = args[3].as_array().map(Vec::as_slice).unwrap_or(&[]);
            let outer_cols = int_set_from(args.get(4));
            let inner_cols = int_set_from(args.get(5));
            let opts_v = &args[6];
            let opts = ArgOpts {
                skip_fd_rule_331: opts_v
                    .get("skip_fd_rule_331")
                    .and_then(Value::as_bool)
                    .unwrap_or(false),
                only_inner_filter: opts_v
                    .get("only_inner_filter")
                    .and_then(Value::as_bool)
                    .unwrap_or(false),
                inner_is_false: opts_v
                    .get("inner_is_false")
                    .and_then(Value::as_bool)
                    .unwrap_or(false),
            };
            let after_steps = args[7].as_array().map(Vec::as_slice).unwrap_or(&[]);

            let mut lhs = FDSet::default();
            apply_steps(&mut lhs, lhs_steps);
            let mut rhs = FDSet::default();
            apply_steps(&mut rhs, rhs_steps);
            match kind {
                "cartesian" => lhs.make_cartesian_product(&rhs),
                "add_from" => lhs.add_from(&rhs),
                "outer_join" => {
                    let mut filter = FDSet::default();
                    apply_steps(&mut filter, filter_steps);
                    lhs.make_outer_join(&rhs, &filter, &outer_cols, &inner_cols, &opts);
                }
                other => panic!("unknown fd_combine kind {other}"),
            }
            let queries = apply_steps(&mut lhs, after_steps);
            snapshot_fd(&lhs, queries)
        }
        "common_equiv" => {
            let scripts = args[0].as_array().map(Vec::as_slice).unwrap_or(&[]);
            let mut sets = Vec::with_capacity(scripts.len());
            for sc in scripts {
                let mut s = FDSet::default();
                let steps = sc.as_array().map(Vec::as_slice).unwrap_or(&[]);
                apply_steps(&mut s, steps);
                sets.push(s);
            }
            let refs: Vec<&FDSet> = sets.iter().collect();
            let common: Vec<String> = find_common_equiv_classes(&refs)
                .into_iter()
                .map(|c| c.string())
                .collect();
            json!(common)
        }
        other => panic!("unknown op {other}"),
    }
}

fn replay(path: &str) {
    let mut gz = flate2::read::GzDecoder::new(std::fs::File::open(path).expect("vectors"));
    let mut text = String::new();
    gz.read_to_string(&mut text).unwrap();
    let mut lines = text.lines();
    let header: Value = serde_json::from_str(lines.next().unwrap()).unwrap();
    assert_eq!(header["domain"], "funcdep");
    let prev = std::panic::take_hook();
    std::panic::set_hook(Box::new(|_| {}));
    let mut fails = Vec::new();
    let mut n = 0usize;
    for line in lines {
        n += 1;
        let rec: Value = serde_json::from_str(line).unwrap();
        let args = rec["args"].as_array().cloned().unwrap_or_default();
        let op = rec["op"].as_str().unwrap().to_string();
        let got = catch_unwind(AssertUnwindSafe(|| exec_op(&op, &args)));
        let go_panicked = rec["err"]["name"] == "panic";
        match got {
            Err(_) if go_panicked => {}
            Err(e) => {
                let msg = e
                    .downcast_ref::<String>()
                    .cloned()
                    .or_else(|| e.downcast_ref::<&str>().map(|s| s.to_string()));
                fails.push(format!("{line}\n    rust panicked: {msg:?}"));
            }
            Ok(got) if go_panicked => fails.push(format!("{line}\n    rust returned {got}")),
            Ok(got) => {
                if got != rec["out"] {
                    fails.push(format!("{line}\n    got {got}"));
                }
            }
        }
    }
    std::panic::set_hook(prev);
    let shown: Vec<_> = fails
        .iter()
        .take(20)
        .map(|s| s.chars().take(3000).collect::<String>())
        .collect();
    assert!(
        fails.is_empty(),
        "{path}: {} of {n} records differ:\n{}",
        fails.len(),
        shown.join("\n")
    );
    assert_eq!(n as u64, header["records"].as_u64().unwrap());
}

#[test]
fn govec_funcdep() {
    replay(&vectors());
    if let Ok(files) = std::env::var("GOVEC_FUNCDEP_FILES") {
        for f in files.split(',').filter(|f| !f.is_empty()) {
            replay(f);
        }
    }
}
