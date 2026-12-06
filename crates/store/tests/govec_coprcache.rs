//! Replays the govec `coprcache` vectors (tidb-rs-tracker `govec/domains/coprcache.go`):
//! the coprocessor cache (block D07.4, under the cache exception A3) against Go TiDB
//! v8.5.8 — the cache key format (`coprCacheBuildKey`), the nil / error conditions of
//! `newCoprCache`, both admission checks and `Get` / `Set` of entries that fit the
//! capacity. Eviction is not recorded: A3 replaces Go's ristretto policy.

use std::collections::BTreeMap;
use std::io::Read;

use bytes::Bytes;
use serde_json::{Value, json};
use tidb_base::config::TikvCoprocessorCache;
use tidb_store::copr::coprocessor_cache::{
    CoprCache, CoprCacheValue, copr_cache_build_key, new_copr_cache,
};
use tikv_client::proto::coprocessor;

const GO_TARGET: &str = if cfg!(target_arch = "x86_64") {
    "amd64"
} else if cfg!(target_arch = "aarch64") {
    "arm64"
} else {
    "unsupported"
};

fn vectors() -> String {
    format!(
        "{}/tests/vectors/v8.5.8/{GO_TARGET}/coprcache.jsonl.gz",
        env!("CARGO_MANIFEST_DIR")
    )
}

fn unhex(v: &Value) -> Vec<u8> {
    let s = v.as_str().expect("hex string");
    (0..s.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
        .collect()
}

fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

fn config(v: &Value) -> TikvCoprocessorCache {
    TikvCoprocessorCache {
        capacity_mb: v["cap"].as_f64().unwrap(),
        admission_max_ranges: v["ranges"].as_u64().unwrap(),
        admission_max_result_mb: v["result"].as_f64().unwrap(),
        admission_min_process_ms: v["ms"].as_u64().unwrap(),
    }
}

fn cache(v: &Value) -> CoprCache {
    new_copr_cache(Some(&config(v)))
        .unwrap()
        .expect("the record's config enables the cache")
}

/// (out, err message) of one record.
fn exec(op: &str, a: &[Value]) -> (Value, Option<String>) {
    match op {
        "key" => {
            let req = coprocessor::Request {
                tp: a[0].as_i64().unwrap(),
                data: unhex(&a[1]),
                ranges: a[2]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|r| coprocessor::KeyRange {
                        start: unhex(&r[0]),
                        end: unhex(&r[1]),
                    })
                    .collect(),
                paging_size: a[3].as_u64().unwrap(),
                ..Default::default()
            };
            match copr_cache_build_key(&req) {
                Ok(k) => (json!(hex(&k)), None),
                Err(e) => (Value::Null, Some(e.to_string())),
            }
        }
        "new" => match new_copr_cache(Some(&config(&a[0]))) {
            Ok(None) => (json!("nil"), None),
            Ok(Some(_)) => (json!("cache"), None),
            Err(e) => (Value::Null, Some(e.to_string())),
        },
        "reqadm" => (
            json!(cache(&a[0]).check_request_admission(a[1].as_u64().unwrap() as usize)),
            None,
        ),
        "respadm" => (
            json!(cache(&a[0]).check_response_admission(
                a[1].as_u64().unwrap() as usize,
                a[2].as_i64().unwrap(),
                a[3].as_u64().unwrap() as u32,
            )),
            None,
        ),
        "getset" => {
            let c = cache(&a[0]);
            let mut out = Vec::new();
            for st in a[1].as_array().unwrap() {
                let key = unhex(&st[1]);
                match st[0].as_str().unwrap() {
                    "set" => {
                        let v = CoprCacheValue {
                            data: Bytes::from(unhex(&st[2])),
                            time_stamp: st[3].as_u64().unwrap(),
                            region_id: st[4].as_u64().unwrap(),
                            region_data_version: st[5].as_u64().unwrap(),
                            page_start: (!st[6].is_null()).then(|| unhex(&st[6])),
                            page_end: (!st[7].is_null()).then(|| unhex(&st[7])),
                            ..Default::default()
                        };
                        out.push(json!(c.set(Bytes::from(key), v)));
                    }
                    "get" => out.push(match c.get(&key) {
                        None => Value::Null,
                        Some(v) => json!({
                            "data": hex(&v.data),
                            "ts": v.time_stamp,
                            "region": v.region_id,
                            "ver": v.region_data_version,
                            "ps": v.page_start.as_deref().map(hex),
                            "pe": v.page_end.as_deref().map(hex),
                        }),
                    }),
                    s => panic!("unknown getset step {s}"),
                }
            }
            (Value::Array(out), None)
        }
        _ => panic!("unknown op {op}"),
    }
}

#[test]
fn govec_coprcache_replay() {
    let path = vectors();
    let f = std::fs::File::open(&path).unwrap_or_else(|e| {
        panic!("{path}: {e} (the amd64 file comes from the tracker CI artifact)")
    });
    let mut text = String::new();
    flate2::read::GzDecoder::new(f)
        .read_to_string(&mut text)
        .unwrap();
    let mut lines = text.lines();
    let header: Value = serde_json::from_str(lines.next().unwrap()).unwrap();
    assert_eq!(header["domain"], "coprcache");
    let mut per_op: BTreeMap<String, usize> = BTreeMap::new();
    let mut failures = Vec::new();
    for line in lines {
        let rec: Value = serde_json::from_str(line).unwrap();
        let op = rec["op"].as_str().unwrap();
        let args = rec["args"].as_array().unwrap();
        let (out, err) = exec(op, args);
        let want_err = rec["err"]["msg"].as_str().map(str::to_owned);
        if out != rec["out"] || err != want_err {
            failures.push(format!(
                "{op} {}: got {out} / {err:?}, want {} / {want_err:?}",
                rec["src"], rec["out"]
            ));
        }
        *per_op.entry(op.to_owned()).or_default() += 1;
    }
    assert_eq!(
        header["records"].as_u64().unwrap() as usize,
        per_op.values().sum::<usize>()
    );
    for op in ["key", "new", "reqadm", "respadm", "getset"] {
        assert!(per_op.get(op).copied().unwrap_or(0) > 0, "no {op} records");
    }
    assert!(
        failures.is_empty(),
        "{} mismatches:\n{}",
        failures.len(),
        failures[..failures.len().min(20)].join("\n")
    );
}
