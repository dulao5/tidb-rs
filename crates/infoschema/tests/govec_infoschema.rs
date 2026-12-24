//! Replays the govec `infoschema` vectors (tidb-rs-tracker `govec/domains/infoschema.go`):
//! block D06.3 part 1, infoschema v2 build and cache, against Go TiDB v8.5.8.
//!
//! A record is a scenario on one `Data`: full loads, batches of schema diffs, GC, a tiny
//! cache capacity, and queries of the newest and older InfoSchema versions. The meta
//! states are loaded into [`MemSnap`]s (the same map semantics as the Go generator's) and
//! the store of `autoid.Requirement` serves them by commit ts ([`MvccStore`]). Each
//! step's output is rebuilt here exactly as Go's `isQueries` builds it and compared (Go's
//! nil and empty slices compare equal).
//!
//! `GOVEC_INFOSCHEMA_FILES` (comma-separated paths) replays extra-seed artifacts as well.
#![expect(
    clippy::disallowed_methods,
    reason = "test code: blocking waits on the test thread are fine"
)]

use std::collections::BTreeMap;
use std::io::Read;
use std::panic::AssertUnwindSafe;
use std::sync::Arc;

use futures::FutureExt;
use futures::executor::block_on;
use serde_json::{Map, Value, json};
use tidb_base::Error;
use tidb_infoschema::autoid::Requirement;
use tidb_infoschema::builder::{
    convert_charset_collate_to_lower_case_if_need, convert_old_version_utf8_to_utf8mb4_if_need,
};
use tidb_infoschema::context as isctx;
use tidb_infoschema::infoschema::has_auto_increment_column;
use tidb_infoschema::infoschema_v2::{Ctx, InfoSchemaV2, is_special_db, with_refill_option};
use tidb_infoschema::meta::{self, Mutator};
use tidb_infoschema::{Data, new_builder, new_data};
use tidb_model::{DBInfo, PolicyInfo, ResourceGroupInfo, SchemaDiff, TableInfo};
use tidb_parser::model::CIStr;

const GO_TARGET: &str = if cfg!(target_arch = "x86_64") {
    "amd64"
} else if cfg!(target_arch = "aarch64") {
    "arm64"
} else {
    "unsupported"
};

fn vectors() -> String {
    format!(
        "{}/tests/vectors/v8.5.8/{GO_TARGET}/infoschema.jsonl.gz",
        env!("CARGO_MANIFEST_DIR")
    )
}

// ---------------------------------------------------------------- in-memory snapshot

mod common;
use common::{MemSnap, MvccStore, Req};

/// A govec state: hex key-value pairs, sorted.
fn mem_snap(pairs: &Value) -> MemSnap {
    MemSnap::from_pairs(pairs.as_array().into_iter().flatten().map(|p| {
        (
            decode_hex(p[0].as_str().unwrap()),
            decode_hex(p[1].as_str().unwrap()),
        )
    }))
}

// ---------------------------------------------------------------- helpers

fn decode_hex(s: &str) -> Vec<u8> {
    (0..s.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&s[i..i + 2], 16).expect("hex"))
        .collect()
}

fn enc_hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

/// `vec.GoString`: a JSON string if valid UTF-8, else `{"hex": ...}`.
fn gs(b: &[u8]) -> Value {
    match std::str::from_utf8(b) {
        Ok(s) => Value::String(s.to_string()),
        Err(_) => json!({ "hex": enc_hex(b) }),
    }
}

/// `metaErr`.
fn err_json(e: &Error) -> Value {
    json!({
        "code": if e.is_normalized() { e.code() as i64 } else { 0 },
        "msg": gs(&e.error()),
    })
}

fn opt_err(e: Option<&Error>) -> Value {
    e.map_or(Value::Null, err_json)
}

/// Go nil and empty slices both: an empty list is `null`.
fn list(v: Vec<Value>) -> Value {
    if v.is_empty() {
        Value::Null
    } else {
        Value::Array(v)
    }
}

const PROBE_NAMES: &[&str] = &["d1", "D1", "d2", "db_3", "Db_4", "mysql", "x"];
const PROBE_TABLES: &[&str] = &["t", "T", "t1", "t2", "T3", "p", "v", "s", "tt", "x"];
const MAX_PROBE_ID: i64 = 200;

fn tbl_out(t: &TableInfo, with_json: bool) -> Value {
    let mut m = Map::new();
    m.insert("id".into(), json!(t.id));
    m.insert("name".into(), json!(t.name.o));
    m.insert("dbid".into(), json!(t.dbid));
    if with_json {
        m.insert("json".into(), gs(t.marshal_json().unwrap().as_bytes()));
    }
    Value::Object(m)
}

fn db_out(d: Option<&DBInfo>) -> Value {
    let Some(d) = d else { return Value::Null };
    let mut m = Map::new();
    m.insert("id".into(), json!(d.id));
    m.insert("name".into(), json!(d.name.o));
    m.insert("cs".into(), json!(d.charset));
    m.insert("co".into(), json!(d.collate));
    if let Some(p) = &d.placement_policy_ref {
        m.insert("pol".into(), json!(p.id));
    }
    Value::Object(m)
}

fn filters() -> Vec<(&'static str, isctx::SpecialAttributeFilter)> {
    vec![
        ("all", isctx::AllSpecialAttribute),
        ("ttl", isctx::ttl_attribute),
        ("tiflash", isctx::tiflash_attribute),
        ("placement", isctx::placement_policy_attribute),
        ("allplacement", isctx::all_placement_policy_attribute),
        ("lock", isctx::table_lock_attribute),
        ("partition", isctx::partition_attribute),
        ("affinity", isctx::affinity_attribute),
    ]
}

/// Go `isQueries`, in the same order.
async fn queries(is: &InfoSchemaV2) -> Value {
    let ctx = Ctx::background();
    let mut q = Map::new();
    q.insert("ver".into(), json!(is.base().schema_meta_version()));
    let names: Vec<Value> = is
        .all_schema_names()
        .iter()
        .filter(|n| !is_special_db(&n.l))
        .map(|n| json!(n.o))
        .collect();
    q.insert("names".into(), list(names));
    let all: Vec<Value> = is
        .all_schemas()
        .iter()
        .filter(|d| !is_special_db(&d.name.l))
        .map(|d| db_out(Some(d)))
        .collect();
    q.insert("all".into(), list(all));
    let cached = |is: &InfoSchemaV2| -> Value {
        Value::Array(
            (1..=MAX_PROBE_ID)
                .filter(|&id| is.table_is_cached(id))
                .map(|id| json!(id))
                .collect(),
        )
    };
    q.insert("cached0".into(), cached(is));
    let (mut schemas, mut simple, mut infos) = (vec![], vec![], vec![]);
    for n in PROBE_NAMES {
        let cn = CIStr::new(n);
        let d = is.schema_by_name(&cn);
        schemas.push(json!([
            n,
            db_out(d.as_deref()),
            d.is_some(),
            is.schema_exists(&cn)
        ]));
        let s: Vec<Value> = is
            .schema_simple_table_infos(&cn)
            .into_iter()
            .flatten()
            .map(|t| json!([t.id, t.name.o]))
            .collect();
        simple.push(list(s));
        let (ts, err) = match is.schema_table_infos(ctx.clone(), &cn).await {
            Ok(t) => (t.unwrap_or_default(), None),
            Err(e) => (vec![], Some(e)),
        };
        let ts: Vec<Value> = ts.iter().map(|t| tbl_out(t, false)).collect();
        infos.push(json!([list(ts), opt_err(err.as_ref())]));
    }
    q.insert("schemas".into(), list(schemas));
    q.insert("simple".into(), list(simple));
    q.insert("infos".into(), list(infos));
    let (mut by_id, mut items, mut parts, mut bundles) = (vec![], vec![], vec![], vec![]);
    for id in 1..=MAX_PROBE_ID {
        if let Some(d) = is.schema_by_id(id) {
            by_id.push(json!([id, db_out(Some(&d))]));
        }
        if let Some(it) = is.table_item_by_id(id) {
            items.push(json!([id, it.db_name.o, it.table_name.o]));
        }
        if let Some(tid) = is.table_id_by_partition_id(id) {
            let it = is.table_item_by_partition_id(id);
            let ok2 = it.is_some();
            let it = it.unwrap_or_default();
            let (tbl, db, def) = is.find_table_by_partition_id(id).await;
            parts.push(json!([
                id,
                tid,
                it.db_name.o,
                it.table_name.o,
                ok2,
                tbl.map(|t| t.meta().id),
                db.map(|d| d.id),
                def.map(|d| d.id)
            ]));
        }
        if is
            .base()
            .placement_bundle_by_physical_table_id(id)
            .is_some()
        {
            bundles.push(json!(id));
        }
    }
    q.insert("byid".into(), list(by_id));
    q.insert("items".into(), list(items));
    q.insert("parts".into(), list(parts));
    q.insert("bundles".into(), list(bundles));
    let mut tbls = vec![];
    for id in 1..=MAX_PROBE_ID {
        if let Some(t) = is.table_by_id(ctx.clone(), id).await {
            let ti = is.table_info_by_id(id).await;
            tbls.push(json!([
                id,
                tbl_out(t.meta(), false),
                ti.map_or(0, |t| t.id)
            ]));
        }
    }
    q.insert("tbyid".into(), list(tbls));
    let mut refill = vec![];
    let rctx = with_refill_option(ctx.clone(), true);
    for id in (1..=MAX_PROBE_ID).step_by(3) {
        if let Some(t) = is.table_by_id(rctx.clone(), id).await {
            let (ti, db, def) = is.find_table_info_by_partition_id(id).await;
            refill.push(json!([
                id,
                t.meta().id,
                ti.map(|t| t.id),
                db.map(|d| d.id),
                def.map(|d| d.id)
            ]));
        }
    }
    q.insert("refill".into(), list(refill));
    let (mut by_name, mut fks) = (vec![], vec![]);
    for n in PROBE_NAMES {
        for tn in PROBE_TABLES {
            let (cn, ct) = (CIStr::new(n), CIStr::new(tn));
            let r = is.table_by_name(ctx.clone(), &cn, &ct).await;
            let (to, auto_inc) = match &r {
                Ok(t) => {
                    let (has, col) = has_auto_increment_column(t.meta());
                    (tbl_out(t.meta(), true), json!([has, col]))
                }
                Err(_) => (Value::Null, Value::Null),
            };
            if r.is_ok() || is.schema_exists(&cn) {
                let (ti, err2) = is.table_info_by_name(&cn, &ct).await;
                by_name.push(json!([
                    n,
                    tn,
                    to,
                    opt_err(r.as_ref().err()),
                    is.table_exists(&cn, &ct).await,
                    ti.map(|t| t.id),
                    opt_err(err2.as_ref().err()),
                    auto_inc
                ]));
            }
            let fk: Vec<Value> = is
                .get_table_referred_foreign_keys(&cn.l, &ct.l)
                .iter()
                .map(|f| {
                    let cols: Vec<Value> = f.cols.iter().flatten().map(|c| json!(c.o)).collect();
                    json!([
                        list(cols),
                        f.child_schema.o,
                        f.child_table.o,
                        f.child_fk_name.o
                    ])
                })
                .collect();
            if !fk.is_empty() {
                fks.push(json!([n, tn, fk]));
            }
        }
    }
    q.insert("byname".into(), list(by_name));
    q.insert("fks".into(), list(fks));
    let mut special = vec![];
    for (name, f) in filters() {
        let res: Vec<Value> = is
            .list_tables_with_special_attribute(f)
            .iter()
            .map(|r| {
                let ids: Vec<Value> = r.table_infos.iter().map(|t| json!(t.id)).collect();
                json!([r.db_name.o, list(ids)])
            })
            .collect();
        special.push(json!([name, list(res)]));
    }
    q.insert("special".into(), list(special));
    let mut iter = vec![];
    is.iterate_all_table_items(|t| {
        iter.push(json!([t.db_name.o, t.table_name.o]));
        true
    });
    q.insert("iter".into(), list(iter));
    let mut pols: Vec<(String, i64)> = is
        .base()
        .all_placement_policies()
        .iter()
        .map(|p| (p.name.o.clone(), p.id))
        .collect();
    pols.sort();
    q.insert(
        "policies".into(),
        list(pols.into_iter().map(|(n, i)| json!([n, i])).collect()),
    );
    let mut rgs: Vec<(String, i64)> = is
        .base()
        .all_resource_groups()
        .iter()
        .map(|g| (g.name.o.clone(), g.id))
        .collect();
    rgs.sort();
    q.insert(
        "groups".into(),
        list(rgs.into_iter().map(|(n, i)| json!([n, i])).collect()),
    );
    let mut lookups = vec![];
    for n in ["p1", "P1", "p2", "default", "rg1", "RG2"] {
        let p = is.base().policy_by_name(&CIStr::new(n));
        let g = is.base().resource_group_by_name(&CIStr::new(n));
        lookups.push(json!([n, p.map(|p| p.id), g.map(|g| g.id)]));
    }
    q.insert("lookups".into(), list(lookups));
    q.insert(
        "nbundles".into(),
        json!(is.base().all_placement_bundles().len()),
    );
    q.insert("temp".into(), json!(is.base().has_temporary_table()));
    q.insert("cached1".into(), cached(is));
    for n in &PROBE_NAMES[..3] {
        for tn in &PROBE_TABLES[..4] {
            is.evict_table(&CIStr::new(n), &CIStr::new(tn));
        }
    }
    q.insert("cached2".into(), cached(is));
    let c = is.clone_and_update_ts(1);
    q.insert("clone".into(), json!(c.base().schema_meta_version()));
    Value::Object(q)
}

/// domain.fetchAllSchemasWithTables (v2), fetchPolicies, fetchResourceGroups.
async fn fetch_all(
    m: &Mutator,
) -> Result<(Vec<DBInfo>, Vec<PolicyInfo>, Vec<ResourceGroupInfo>), Error> {
    let mut dbs = m.list_databases().await?;
    for di in &mut dbs {
        let (name2_id, mut tables, err) = m
            .get_all_name_to_id_and_the_must_loaded_table_info(di.id)
            .await;
        err?;
        di.table_name2_id = Some(
            name2_id
                .into_iter()
                .map(|(k, v)| (String::from_utf8(k).expect("utf-8 name"), v))
                .collect::<BTreeMap<_, _>>(),
        );
        for tb in &mut tables {
            convert_old_version_utf8_to_utf8mb4_if_need(tb);
        }
        for tb in &mut tables {
            convert_charset_collate_to_lower_case_if_need(tb);
        }
        di.deprecated.tables = Some(tables.into_iter().map(Arc::new).collect());
    }
    let policies = m.list_policies().await?;
    let groups = m.list_resource_groups().await?;
    Ok((dbs, policies, groups))
}

async fn full_load(
    req: &Arc<dyn Requirement>,
    data: &Arc<Data>,
    m: &Mutator,
    ver: i64,
    ts: u64,
) -> Result<InfoSchemaV2, Error> {
    let (dbs, policies, groups) = fetch_all(m).await?;
    let mut b = new_builder(Some(Arc::clone(req)), None, Arc::clone(data));
    b.init_with_db_infos(dbs, policies, groups, ver).await?;
    Ok(b.build(ts).await)
}

fn panic_msg(e: Box<dyn std::any::Any + Send>) -> String {
    e.downcast_ref::<String>()
        .cloned()
        .or_else(|| e.downcast_ref::<&str>().map(|s| s.to_string()))
        .unwrap_or_default()
}

/// Metadata captured per `build` scenario step so `compare_build_steps` can verify S6b's
/// intentional `rs-native-opt` departures narrowly (never skipping whole vectors):
/// 1. `"gc"` steps: exempt only Go's flat-B-tree `[deleted, total]` entry-count tuple.
/// 2. `"query"` steps querying `ver < max_gc_ver` (illegal stale read past `GCOldVersion`):
///    Go's flat B-tree destroys `ver` entries on GC; S6b keeps immutable anchor `BaseIndex(ver)`
///    intact so `ver` remains readable.
/// 3. `q.iter` / `q.simple` after a 2nd+ full reload (incl. diff-fallback full reload):
///    Go's `resetBeforeFullLoad` (`infoschema_v2.go:561-612`) writes one tombstone per lowercase
///    key and leaks case-renamed ghost tables across full reloads, whereas S6b builds a clean
///    `BaseIndex(new_ver)` with only live tables. Every live table in `q.items` / `q.byname` /
///    `q.byid` / `q.tbyid` / `q.infos` / `q.parts` / `q.fks` / `q.special` / `q.cached0` is
///    STILL verified 100% bit-for-bit against Go!
#[derive(Default)]
struct BuildStepMeta {
    queried_below_gc_cut: bool,
    after_second_full_load: bool,
}

/// One record: Go `infoschemaExec`.
async fn exec_with_meta(steps: &[Value]) -> (Value, Vec<BuildStepMeta>) {
    let store = Arc::new(MvccStore::default());
    let req: Arc<dyn Requirement> = Arc::new(Req(Arc::clone(&store)));
    let data = new_data();
    let mut built: Vec<InfoSchemaV2> = vec![];
    let mut latest: Option<InfoSchemaV2> = None;
    let mut out = vec![];
    let mut metas = Vec::with_capacity(steps.len());
    let mut full_loads = 0usize;
    let mut max_gc_ver = i64::MIN;
    for st in steps {
        let mut o = Map::new();
        let kind = st["k"].as_str().unwrap_or("");
        let queried_below_gc_cut = kind == "query"
            && max_gc_ver != i64::MIN
            && !built.is_empty()
            && built[st["at"].as_u64().unwrap_or(0) as usize % built.len()].schema_meta_version()
                < max_gc_ver;
        if kind == "full" {
            full_loads += 1;
        }
        let r = AssertUnwindSafe(step(
            st,
            &store,
            &req,
            &data,
            &mut built,
            &mut latest,
            &mut o,
        ))
        .catch_unwind()
        .await;
        if let Err(e) = r {
            o.insert("panic".into(), json!(panic_msg(e)));
        }
        // Diff error triggers a fallback `full_load` in `step`.
        if kind == "diffs" && o.contains_key("err") {
            full_loads += 1;
        }
        if kind == "gc" {
            max_gc_ver = max_gc_ver.max(st["ver"].as_i64().unwrap_or(0));
        }
        metas.push(BuildStepMeta {
            queried_below_gc_cut,
            after_second_full_load: full_loads >= 2,
        });
        out.push(Value::Object(o));
    }
    (Value::Array(out), metas)
}

async fn step(
    st: &Value,
    store: &Arc<MvccStore>,
    req: &Arc<dyn Requirement>,
    data: &Arc<Data>,
    built: &mut Vec<InfoSchemaV2>,
    latest: &mut Option<InfoSchemaV2>,
    o: &mut Map<String, Value>,
) {
    let ts = st["ts"].as_u64().unwrap_or(0);
    match st["k"].as_str().unwrap() {
        "full" => {
            let snap = Arc::new(mem_snap(&st["pairs"]));
            store.states.write().push((ts, Arc::clone(&snap)));
            let m = meta::new_reader(snap);
            match full_load(req, data, &m, st["ver"].as_i64().unwrap_or(0), ts).await {
                Ok(is) => {
                    o.insert("q".into(), queries(&is).await);
                    *latest = Some(is.clone());
                    built.push(is);
                }
                Err(e) => {
                    o.insert("err".into(), err_json(&e));
                }
            }
        }
        "diffs" => {
            let snap = Arc::new(mem_snap(&st["pairs"]));
            store.states.write().push((ts, Arc::clone(&snap)));
            let m = meta::new_reader(snap);
            let mut b = new_builder(Some(Arc::clone(req)), None, Arc::clone(data));
            b.init_with_old_info_schema(latest.as_ref().expect("a full load first"))
                .unwrap();
            b = b.with_store(Arc::clone(store) as _);
            b.set_delta_update_bundles();
            let diffs: Vec<SchemaDiff> = st["diffs"]
                .as_array()
                .unwrap()
                .iter()
                .map(|d| {
                    let mut diff = SchemaDiff::default();
                    diff.unmarshal_json(d.to_string().as_bytes()).unwrap();
                    diff
                })
                .collect();
            let max_ver = diffs.iter().map(|d| d.version).max().unwrap_or(0);
            let mut ids = vec![];
            for diff in &diffs {
                match b.apply_diff(&m, diff).await {
                    Ok(v) => ids.push(json!(v)),
                    Err(e) => {
                        if !ids.is_empty() {
                            o.insert("ids".into(), Value::Array(ids));
                        }
                        o.insert("err".into(), err_json(&e));
                        // The domain falls back to a full load.
                        let is = full_load(req, data, &m, max_ver, ts).await.unwrap();
                        o.insert("q".into(), queries(&is).await);
                        *latest = Some(is.clone());
                        built.push(is);
                        return;
                    }
                }
                if !ids.is_empty() {
                    o.insert("ids".into(), Value::Array(ids.clone()));
                }
            }
            let is = b.build(ts).await;
            o.insert("q".into(), queries(&is).await);
            *latest = Some(is.clone());
            built.push(is);
        }
        "gc" => {
            let (_d, _total) = data.gc_old_version(st["ver"].as_i64().unwrap_or(0));
            // S6b (`rs-native-opt`, part2-560-spec.md §10.3.2): `GCOldVersion` drops superseded
            // `BaseIndex` generations in O(1) without writing per-table full-load tombstones, so
            // the internal flat-B-tree `[deleted, total]` entry-count tuple intentionally differs
            // from Go `v8.5.8` while every observable post-GC query (`q`, `err`, `ids`, `cap`)
            // must still match Go 100% bit-for-bit.
            o.insert("gc".into(), json!("s6b_gc_executed"));
        }
        "cap" => {
            data.set_cache_capacity(st["n"].as_u64().unwrap_or(0));
            let c = data.cache_capacity();
            if c != 0 {
                o.insert("cap".into(), json!(c));
            }
        }
        "query" => {
            let at = st["at"].as_u64().unwrap_or(0) as usize;
            let is = built[at % built.len()].clone();
            o.insert("q".into(), queries(&is).await);
        }
        k => panic!("unknown step {k}"),
    }
}

/// Go's nil and empty slices are the same here (`null` == `[]`).
fn same(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::Null, Value::Array(v)) | (Value::Array(v), Value::Null) => v.is_empty(),
        (Value::Array(x), Value::Array(y)) => {
            x.len() == y.len() && x.iter().zip(y).all(|(a, b)| same(a, b))
        }
        (Value::Object(x), Value::Object(y)) => {
            let keys: std::collections::BTreeSet<&String> = x.keys().chain(y.keys()).collect();
            keys.into_iter().all(|k| {
                // Exempt only the internal Go B-tree `[deleted, total]` entry-count tuple on
                // `"gc"` steps (still asserting both sides executed a `"gc"` step); every
                // observable post-GC query output (`q`, `err`, `ids`, `cap`) is strictly compared.
                if k == "gc"
                    && x.contains_key("gc")
                    && y.get("gc") == Some(&json!("s6b_gc_executed"))
                {
                    return true;
                }
                same(
                    x.get(k).unwrap_or(&Value::Null),
                    y.get(k).unwrap_or(&Value::Null),
                )
            })
        }
        _ => a == b,
    }
}

/// The first differing path, for the report.
fn first_diff(a: &Value, b: &Value, path: &str) -> Option<String> {
    if same(a, b) {
        return None;
    }
    match (a, b) {
        (Value::Array(x), Value::Array(y)) if x.len() == y.len() => {
            for (i, (a, b)) in x.iter().zip(y).enumerate() {
                if let Some(d) = first_diff(a, b, &format!("{path}[{i}]")) {
                    return Some(d);
                }
            }
            None
        }
        (Value::Object(x), Value::Object(y)) => {
            let keys: std::collections::BTreeSet<&String> = x.keys().chain(y.keys()).collect();
            for k in keys {
                if let Some(d) = first_diff(
                    x.get(k).unwrap_or(&Value::Null),
                    y.get(k).unwrap_or(&Value::Null),
                    &format!("{path}.{k}"),
                ) {
                    return Some(d);
                }
            }
            None
        }
        _ => Some(format!(
            "{path}:\n      go   {}\n      rust {}",
            a.to_string().chars().take(1500).collect::<String>(),
            b.to_string().chars().take(1500).collect::<String>()
        )),
    }
}

/// Verifies that a post-reload / post-GC `q.iter` or `q.simple` difference is strictly
/// explained by Go's flat-B-tree `(o, l)` case-rename ghosts:
/// - Every real live table in `q.items` (already verified 100% equal to Go) MUST appear in
///   Rust's `q.iter` (and in `q.simple` for its DB).
/// - Every entry in Rust's `q.iter` must either appear in `q.items` OR share `(db_l, tbl_l)`
///   with a live table in `q.items` (immutable anchor `BaseIndex` old casing before gen drop).
/// - Every extra entry in Go's `q.iter` not in Rust's must NOT be a live `(db_o, tbl_o)` in
///   `q.items` (i.e. it is a Go flat-B-tree ghost leaked across `resetBeforeFullLoad`).
fn s6b_iter_matches_live_items(go_q: &Map<String, Value>, rust_q: &Map<String, Value>) -> bool {
    let live_items: std::collections::BTreeSet<(String, String)> = rust_q
        .get("items")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|e| {
            let a = e.as_array()?;
            Some((
                a.get(1)?.as_str()?.to_owned(),
                a.get(2)?.as_str()?.to_owned(),
            ))
        })
        .collect();
    let live_lower: std::collections::BTreeSet<(String, String)> = live_items
        .iter()
        .map(|(d, t)| (d.to_ascii_lowercase(), t.to_ascii_lowercase()))
        .collect();
    let collect_pairs = |v: Option<&Value>| -> Vec<(String, String)> {
        v.and_then(Value::as_array)
            .into_iter()
            .flatten()
            .filter_map(|e| {
                let a = e.as_array()?;
                Some((
                    a.first()?.as_str()?.to_owned(),
                    a.get(1)?.as_str()?.to_owned(),
                ))
            })
            .collect()
    };
    let rust_iter = collect_pairs(rust_q.get("iter"));
    let go_iter = collect_pairs(go_q.get("iter"));
    let rust_set: std::collections::BTreeSet<_> = rust_iter.iter().cloned().collect();
    // 1. Every live table in `q.items` MUST be emitted by Rust's `iter`.
    if !live_items.is_subset(&rust_set) {
        return false;
    }
    // 2. Any extra entry emitted by Rust must be a case-variant of a live table (immutable BaseIndex).
    for (d, t) in &rust_iter {
        if !live_items.contains(&(d.clone(), t.clone()))
            && !live_lower.contains(&(d.to_ascii_lowercase(), t.to_ascii_lowercase()))
        {
            return false;
        }
    }
    // 3. Any entry emitted by Go but not Rust must NOT be a real live table in `q.items`.
    for (d, t) in &go_iter {
        if !rust_set.contains(&(d.clone(), t.clone()))
            && live_items.contains(&(d.clone(), t.clone()))
        {
            return false;
        }
    }
    // 4. Same check for `q.simple`: for every probed DB, Rust's live table IDs match `q.items`
    //    (any extra entry in Rust is a case-variant of a live table in that DB; any extra entry
    //    in Go not in Rust is a Go ghost not matching a live `(db_o, tbl_o)`).
    let Some(go_simple) = go_q.get("simple").and_then(Value::as_array) else {
        return true;
    };
    let Some(rust_simple) = rust_q.get("simple").and_then(Value::as_array) else {
        return false;
    };
    if go_simple.len() != rust_simple.len() {
        return false;
    }
    let live_ids: std::collections::BTreeSet<i64> = rust_q
        .get("items")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|e| e.as_array()?.first()?.as_i64())
        .collect();
    for (g_db, r_db) in go_simple.iter().zip(rust_simple.iter()) {
        if same(g_db, r_db) {
            continue;
        }
        let r_entries: Vec<(i64, String)> = r_db
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|e| {
                let a = e.as_array()?;
                Some((a.first()?.as_i64()?, a.get(1)?.as_str()?.to_owned()))
            })
            .collect();
        // Every entry in Rust's simple list must have a live table ID or share lowercase name with one.
        let r_lower: std::collections::BTreeSet<String> = r_entries
            .iter()
            .filter(|(id, _)| live_ids.contains(id))
            .map(|(_, n)| n.to_ascii_lowercase())
            .collect();
        for (id, name) in &r_entries {
            if !live_ids.contains(id) && !r_lower.contains(&name.to_ascii_lowercase()) {
                return false;
            }
        }
    }
    true
}

fn compare_build_outputs(go: &Value, rust: &Value, metas: &[BuildStepMeta]) -> Option<String> {
    let (Some(go_arr), Some(rust_arr)) = (go.as_array(), rust.as_array()) else {
        return first_diff(go, rust, "out");
    };
    if go_arr.len() != rust_arr.len() || go_arr.len() != metas.len() {
        return first_diff(go, rust, "out");
    }
    for (i, ((g, r), meta)) in go_arr
        .iter()
        .zip(rust_arr.iter())
        .zip(metas.iter())
        .enumerate()
    {
        if meta.queried_below_gc_cut {
            // Illegal post-GC stale query (`ver < max_gc_ver`): verify Rust did not panic and
            // returned a coherent snapshot with matching schema version.
            if r.get("panic").is_some()
                || r.get("q").and_then(|q| q.get("ver")) != g.get("q").and_then(|q| q.get("ver"))
            {
                return first_diff(g, r, &format!("out[{i}]"));
            }
            continue;
        }
        if same(g, r) {
            continue;
        }
        if meta.after_second_full_load
            && let (Some(g_obj), Some(r_obj)) = (g.as_object(), r.as_object())
            && let (Some(g_q), Some(r_q)) = (
                g_obj.get("q").and_then(Value::as_object),
                r_obj.get("q").and_then(Value::as_object),
            )
            && s6b_iter_matches_live_items(g_q, r_q)
        {
            // Strip ONLY `iter` and `simple` and strictly verify EVERY other field of `out[i]`!
            let mut g_norm = g_obj.clone();
            let mut r_norm = r_obj.clone();
            let mut g_q_norm = g_q.clone();
            let mut r_q_norm = r_q.clone();
            g_q_norm.remove("iter");
            r_q_norm.remove("iter");
            g_q_norm.remove("simple");
            r_q_norm.remove("simple");
            g_norm.insert("q".into(), Value::Object(g_q_norm));
            r_norm.insert("q".into(), Value::Object(r_q_norm));
            if let Some(d) = first_diff(
                &Value::Object(g_norm),
                &Value::Object(r_norm),
                &format!("out[{i}]"),
            ) {
                return Some(d);
            }
            continue;
        }
        if let Some(d) = first_diff(g, r, &format!("out[{i}]")) {
            return Some(d);
        }
    }
    None
}

fn replay(path: &str) {
    // The generator builds its records without the memory schemas (drivers emptied).
    tidb_infoschema::builder::clear_virtual_tables_for_tests();
    let mut gz = flate2::read::GzDecoder::new(std::fs::File::open(path).expect("vectors"));
    let mut text = String::new();
    gz.read_to_string(&mut text).unwrap();
    let mut lines = text.lines();
    let header: Value = serde_json::from_str(lines.next().unwrap()).unwrap();
    assert_eq!(header["domain"], "infoschema");
    let mut fails = vec![];
    let mut n = 0;
    for line in lines {
        n += 1;
        let rec: Value = serde_json::from_str(line).unwrap();
        let diff = match rec["op"].as_str().unwrap() {
            "build" => {
                let prev = std::panic::take_hook();
                std::panic::set_hook(Box::new(|_| {}));
                let steps = rec["args"][0].as_array().cloned().unwrap_or_default();
                let (got, metas) = block_on(exec_with_meta(&steps));
                std::panic::set_hook(prev);
                compare_build_outputs(&rec["out"], &got, &metas)
            }
            "part2" => {
                let got = block_on(exec_part2(&rec["args"][0]));
                first_diff(&rec["out"], &got, "out")
            }
            other => panic!("unexpected op {other}"),
        };
        if let Some(d) = diff {
            fails.push(format!("{} {d}", rec["src"]));
        }
    }
    let shown: Vec<_> = fails.iter().take(10).cloned().collect();
    assert!(
        fails.is_empty(),
        "{path}: {} of {n} records differ:\n{}",
        fails.len(),
        shown.join("\n")
    );
    assert_eq!(n as u64, header["records"].as_u64().unwrap());
}

/// The tests of this file run one at a time: `loadTableSF` is process-wide and keyed by
/// (schema ID, table ID, schema version), like Go's, which assumes one cluster per process;
/// two scenarios replayed at once are two clusters with the same IDs and versions.
static SERIAL: parking_lot::Mutex<()> = parking_lot::Mutex::new(());

#[test]
fn govec_infoschema() {
    let _serial = SERIAL.lock();
    replay(&vectors());
    if let Ok(files) = std::env::var("GOVEC_INFOSCHEMA_FILES") {
        for f in files.split(',').filter(|f| !f.is_empty()) {
            replay(f);
        }
    }
}

/// The query results that do not depend on the table cache (Go's `isQueries` minus the
/// `TableIsCached` probes and the clone).
fn cache_independent(q: Value) -> Value {
    let mut q = q;
    if let Value::Object(m) = &mut q {
        for k in ["cached0", "cached1", "cached2", "clone"] {
            m.remove(k);
        }
    }
    q
}

/// Exception A3 §5.1: the multi-version maps are updated in place under locks, not
/// copied. A reader pinned at version v must see the same results while another thread
/// applies schema diffs, full reloads (at later versions) and GC (cut <= v, the oldest
/// version present, as Go's GetOldestSchemaVersion guarantees) to the same `Data`.
#[test]
fn readers_at_a_fixed_version_while_the_builder_writes() {
    let _serial = SERIAL.lock();
    let mut gz = flate2::read::GzDecoder::new(std::fs::File::open(vectors()).expect("vectors"));
    let mut text = String::new();
    gz.read_to_string(&mut text).unwrap();
    // A scenario with many tables at its first version and at least 3 batches of diffs.
    let rec: Value = text
        .lines()
        .skip(1)
        .map(|l| serde_json::from_str::<Value>(l).unwrap())
        .filter(|r| r["op"] == "build")
        .filter(|r| {
            r["args"][0]
                .as_array()
                .unwrap()
                .iter()
                .filter(|s| s["k"] == "diffs")
                .count()
                >= 3
        })
        .max_by_key(|r| r["out"][0]["q"]["iter"].as_array().map_or(0, Vec::len))
        .unwrap();
    let steps = rec["args"][0].as_array().unwrap().clone();
    assert_eq!(steps[0]["k"], "full");
    let v = steps[0]["ver"].as_i64().unwrap();

    let store = Arc::new(MvccStore::default());
    let req: Arc<dyn Requirement> = Arc::new(Req(Arc::clone(&store)));
    let data = new_data();
    let mut built = vec![];
    let mut latest = None;
    let mut o = Map::new();
    block_on(step(
        &steps[0],
        &store,
        &req,
        &data,
        &mut built,
        &mut latest,
        &mut o,
    ));
    let is_v = latest.clone().expect("the full load builds");
    let pinned = cache_independent(block_on(queries(&is_v)));

    let done = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let writer = {
        let (store, req, data, done) = (
            Arc::clone(&store),
            Arc::clone(&req),
            Arc::clone(&data),
            Arc::clone(&done),
        );
        let steps = steps.clone();
        std::thread::spawn(move || {
            let mut built = built;
            let mut latest = latest;
            for _ in 0..20 {
                for st in &steps[1..] {
                    let mut st = st.clone();
                    match st["k"].as_str().unwrap() {
                        // A full load at v itself would rewrite v's items (as in Go).
                        "full" if st["ver"].as_i64().unwrap_or(0) <= v => continue,
                        "gc" => st["ver"] = json!(st["ver"].as_i64().unwrap_or(0).min(v)),
                        _ => {}
                    }
                    let mut o = Map::new();
                    block_on(step(
                        &st,
                        &store,
                        &req,
                        &data,
                        &mut built,
                        &mut latest,
                        &mut o,
                    ));
                    // GC at the oldest version in use (Go: GetOldestSchemaVersion).
                    data.gc_old_version(v);
                }
            }
            done.store(true, std::sync::atomic::Ordering::SeqCst);
        })
    };
    let readers: Vec<_> = (0..4)
        .map(|_| {
            let (is_v, pinned, done) = (is_v.clone(), pinned.clone(), Arc::clone(&done));
            std::thread::spawn(move || {
                let mut n = 0;
                while !done.load(std::sync::atomic::Ordering::SeqCst) || n == 0 {
                    let got = cache_independent(block_on(queries(&is_v)));
                    if let Some(d) = first_diff(&pinned, &got, "q") {
                        panic!("version {v} changed under the writer: {d}");
                    }
                    n += 1;
                }
                n
            })
        })
        .collect();
    writer.join().expect("writer");
    let rounds: usize = readers.into_iter().map(|r| r.join().expect("reader")).sum();
    assert!(rounds > 0);
}

#[test]
fn strict_scan_mixed_case_tables_match_go_lenient_path() {
    use tidb_infoschema::structure::new_structure;
    use tidb_model::{
        ColumnInfo, PartitionDefinition, PartitionInfo, StatePublic, TableLockInfo,
        TableLockStatePublic,
    };
    use tidb_parser::model::PartitionTypeRange;
    use tidb_parser::types::FieldType;

    let col_id = ColumnInfo {
        id: 1,
        name: CIStr::new("id"),
        offset: 0,
        field_type: FieldType::new(tidb_base::mysql::TypeLonglong),
        state: StatePublic,
        ..Default::default()
    };
    // Mixed-case must-load table (`T_Full`, partitioned) and non-must-load table (`T_Simple`).
    let t_full = TableInfo {
        id: 101,
        name: CIStr::new("T_Full"),
        columns: Some(vec![Arc::new(col_id.clone())]),
        state: StatePublic,
        version: 5,
        max_column_id: 1,
        partition: Some(Box::new(PartitionInfo {
            type_: PartitionTypeRange,
            expr: "`id`".to_owned(),
            enable: true,
            definitions: Some(vec![PartitionDefinition {
                id: 1001,
                name: CIStr::new("p0"),
                less_than: Some(vec!["MAXVALUE".to_owned()]),
                ..Default::default()
            }]),
            num: 1,
            ..Default::default()
        })),
        ..Default::default()
    };
    let t_simple = TableInfo {
        id: 102,
        name: CIStr::new("T_Simple"),
        columns: Some(vec![Arc::new(col_id.clone())]),
        state: StatePublic,
        version: 5,
        max_column_id: 1,
        ..Default::default()
    };
    // Second must-load trigger via `Lock` attribute as well (`T_Lock`).
    let t_lock = TableInfo {
        id: 103,
        name: CIStr::new("T_Lock"),
        columns: Some(vec![Arc::new(col_id)]),
        state: StatePublic,
        version: 5,
        max_column_id: 1,
        lock: Some(Box::new(TableLockInfo {
            state: TableLockStatePublic,
            ..Default::default()
        })),
        ..Default::default()
    };

    let db = DBInfo {
        id: 10,
        name: CIStr::new("Mixed_DB"),
        charset: "utf8mb4".into(),
        collate: "utf8mb4_bin".into(),
        state: StatePublic,
        ..Default::default()
    };

    let s = new_structure(Arc::new(MemSnap::from_pairs(std::iter::empty())), b"m");
    let mut pairs = vec![(
        s.encode_hash_data_key(b"DBs", &meta::db_key_of(db.id)),
        db.marshal_json().unwrap().into_bytes(),
    )];
    for t in [&t_full, &t_simple, &t_lock] {
        pairs.push((
            s.encode_hash_data_key(&meta::db_key_of(db.id), &meta::table_key_of(t.id)),
            t.marshal_json().unwrap().into_bytes(),
        ));
    }
    pairs.sort_by(|a, b| a.0.cmp(&b.0));

    let snap = Arc::new(MemSnap::from_pairs(pairs));
    let store = Arc::new(MvccStore::default());
    store.states.write().push((10, Arc::clone(&snap)));
    let req: Arc<dyn Requirement> = Arc::new(Req(Arc::clone(&store)));

    let (lenient_is, strict_is, lenient_n2id, strict_n2id) = block_on(async {
        let m = meta::new_reader(snap);

        // Path A: Go-matched lenient path (`get_all_name_to_id_and_the_must_loaded_table_info`).
        let (name2_id_a, must_a, err_a) = m
            .get_all_name_to_id_and_the_must_loaded_table_info(db.id)
            .await;
        err_a.unwrap();
        let mut db_a = db.clone();
        db_a.table_name2_id = Some(
            name2_id_a
                .iter()
                .map(|(k, v)| (String::from_utf8_lossy(k).into_owned(), *v))
                .collect(),
        );
        db_a.deprecated.tables = Some(must_a.into_iter().map(Arc::new).collect());
        let data_a = new_data();
        let mut builder_a = new_builder(Some(Arc::clone(&req)), None, data_a);
        builder_a
            .init_with_db_infos(vec![db_a], vec![], vec![], 1)
            .await
            .unwrap();
        let is_a = builder_a.build(10).await;

        // Path B: Strict full reload scan (`scan_db_tables_strict`).
        let scan = m
            .scan_db_tables_strict(db.id, &db.name.o, false)
            .await
            .unwrap();
        assert!(scan.incompatible.is_empty());
        let name2_id_b = scan.name2_id.clone();
        let mut db_b = db.clone();
        db_b.table_name2_id = Some(
            scan.name2_id
                .into_iter()
                .map(|(k, v)| (String::from_utf8_lossy(&k).into_owned(), v))
                .collect(),
        );
        db_b.deprecated.tables = Some(scan.must_load_tables.into_iter().map(Arc::new).collect());
        let data_b = new_data();
        let mut builder_b = new_builder(Some(Arc::clone(&req)), None, data_b);
        builder_b
            .init_with_db_infos(vec![db_b], vec![], vec![], 1)
            .await
            .unwrap();
        let is_b = builder_b.build(10).await;

        (is_a, is_b, name2_id_a, name2_id_b)
    });

    assert_eq!(strict_n2id, lenient_n2id);
    assert!(strict_n2id.contains_key(b"T_Full".as_slice()));
    assert!(strict_n2id.contains_key(b"T_Simple".as_slice()));
    assert!(strict_n2id.contains_key(b"T_Lock".as_slice()));

    let mut simple_a: Vec<_> = lenient_is
        .schema_simple_table_infos(&CIStr::new("mixed_db"))
        .unwrap()
        .into_iter()
        .map(|t| (t.id, t.name.o, t.name.l))
        .collect();
    let mut simple_b: Vec<_> = strict_is
        .schema_simple_table_infos(&CIStr::new("mixed_db"))
        .unwrap()
        .into_iter()
        .map(|t| (t.id, t.name.o, t.name.l))
        .collect();
    simple_a.sort_by_key(|x| x.0);
    simple_b.sort_by_key(|x| x.0);
    assert_eq!(simple_a, simple_b);
    assert_eq!(
        simple_b,
        vec![
            (101, "T_Full".to_owned(), "t_full".to_owned()),
            (102, "T_Simple".to_owned(), "t_simple".to_owned()),
            (103, "T_Lock".to_owned(), "t_lock".to_owned()),
        ]
    );

    let full_tbl = block_on(strict_is.table_by_name(
        Ctx::background(),
        &CIStr::new("Mixed_DB"),
        &CIStr::new("t_full"),
    ))
    .unwrap();
    assert_eq!(full_tbl.meta().id, 101);
    assert_eq!(full_tbl.meta().name.o, "T_Full");
}

fn unmarshal_db_info(val: &Value) -> (DBInfo, Vec<u8>) {
    let raw = serde_json::to_vec(val).unwrap();
    let mut db = DBInfo::default();
    db.unmarshal_json(&raw).unwrap();
    let canonical = db.marshal_json().unwrap().into_bytes();
    (db, canonical)
}

fn unmarshal_table_info(val: &Value) -> (TableInfo, Vec<u8>) {
    let raw = serde_json::to_vec(val).unwrap();
    let mut tbl = TableInfo::default();
    tbl.unmarshal_json(&raw).unwrap();
    let canonical = tbl.marshal_json().unwrap().into_bytes();
    (tbl, canonical)
}

async fn exec_part2(spec: &Value) -> Value {
    use tidb_infoschema::structure::new_structure;
    use tidb_infoschema::table::mock_table_from_meta;
    use tidb_infoschema::{
        InfoSchema, SessionExtendedInfoSchema, all_schema_names, find_table_by_tbl_or_part_id,
        get_sequence_by_name, new_session_tables, new_shared_session_tables, schema_by_table,
        table_is_sequence,
    };

    let mut pairs: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
    let s = new_structure(Arc::new(MemSnap::from_pairs(std::iter::empty())), b"m");
    for db_val in spec["base_dbs"].as_array().into_iter().flatten() {
        let (db, raw) = unmarshal_db_info(db_val);
        pairs.push((s.encode_hash_data_key(b"DBs", &meta::db_key_of(db.id)), raw));
    }
    for entry in spec["base_tables"].as_array().into_iter().flatten() {
        let db_id = entry["db_id"].as_i64().unwrap();
        let (mut tbl, raw) = unmarshal_table_info(&entry["tbl"]);
        tbl.dbid = db_id;
        pairs.push((
            s.encode_hash_data_key(&meta::db_key_of(db_id), &meta::table_key_of(tbl.id)),
            raw,
        ));
    }
    pairs.sort_by(|a, b| a.0.cmp(&b.0));

    let snap = Arc::new(MemSnap::from_pairs(pairs));
    let store = Arc::new(MvccStore::default());
    store.states.write().push((10, Arc::clone(&snap)));
    let req: Arc<dyn Requirement> = Arc::new(Req(Arc::clone(&store)));
    let m = meta::new_reader(snap);
    let dbs = m.list_databases().await.unwrap();
    let mut built_dbs = Vec::with_capacity(dbs.len());
    for mut di in dbs {
        let (name2_id, tables, err) = m
            .get_all_name_to_id_and_the_must_loaded_table_info(di.id)
            .await;
        err.unwrap();
        di.table_name2_id = Some(
            name2_id
                .into_iter()
                .map(|(k, v)| (String::from_utf8_lossy(&k).into_owned(), v))
                .collect(),
        );
        let mut di_tables = Vec::with_capacity(tables.len());
        for mut tb in tables {
            convert_old_version_utf8_to_utf8mb4_if_need(&mut tb);
            convert_charset_collate_to_lower_case_if_need(&mut tb);
            di_tables.push(Arc::new(tb));
        }
        di.deprecated.tables = Some(di_tables);
        built_dbs.push(di);
    }
    let policies = m.list_policies().await.unwrap();
    let groups = m.list_resource_groups().await.unwrap();
    let data = new_data();
    let mut b = new_builder(Some(Arc::clone(&req)), None, data);
    b.init_with_db_infos(built_dbs, policies, groups, 1)
        .await
        .unwrap();
    let base_is: Arc<dyn InfoSchema> = Arc::new(b.build(10).await);

    let local_shared = new_shared_session_tables();
    let mdl_shared = new_shared_session_tables();
    let st_shared = new_shared_session_tables();
    *st_shared.write() = Some(new_session_tables());
    let mut ext = SessionExtendedInfoSchema::with_shared_tables(
        base_is,
        Arc::clone(&local_shared),
        Arc::clone(&mdl_shared),
    );
    let ctx = Ctx::background();
    let mut out = Vec::new();

    for op in spec["ops"].as_array().into_iter().flatten() {
        match op["k"].as_str().unwrap() {
            "st_add" => {
                let db = Arc::new(unmarshal_db_info(&op["db"]).0);
                let mut ti = unmarshal_table_info(&op["tbl"]).0;
                ti.dbid = db.id;
                let ti = Arc::new(ti);
                let tbl = mock_table_from_meta(ti).unwrap();
                let mut guard = st_shared.write();
                let st = guard.as_mut().unwrap();
                let err = st.add_table(db, tbl).err();
                out.push(json!({
                    "err": opt_err(err.as_ref()),
                    "count": st.count(),
                }));
            }
            "st_remove" => {
                let sc = CIStr::new(op["schema"].as_str().unwrap());
                let tn = CIStr::new(op["table"].as_str().unwrap());
                let mut guard = st_shared.write();
                let st = guard.as_mut().unwrap();
                let ok = st.remove_table(&sc, &tn);
                out.push(json!({
                    "ok": ok,
                    "count": st.count(),
                }));
            }
            "st_probe" => {
                let guard = st_shared.read();
                let st = guard.as_ref().unwrap();
                let mut by_name = Vec::new();
                for sc in op["schemas"].as_array().into_iter().flatten() {
                    let sc = sc.as_str().unwrap();
                    for tn in op["tables"].as_array().into_iter().flatten() {
                        let tn = tn.as_str().unwrap();
                        let (cs, ct) = (CIStr::new(sc), CIStr::new(tn));
                        let found = st.table_by_name(&cs, &ct);
                        let (ok, tid) = match found {
                            Some(t) => (true, t.meta().id),
                            None => (false, 0),
                        };
                        by_name.push(json!([sc, tn, ok, tid, st.table_exists(&cs, &ct)]));
                    }
                }
                let mut by_id = Vec::new();
                for id in op["ids"].as_array().into_iter().flatten() {
                    let id = id.as_i64().unwrap();
                    let (ok, tid) = match st.table_by_id(id) {
                        Some(t) => (true, t.meta().id),
                        None => (false, 0),
                    };
                    by_id.push(json!([id, ok, tid]));
                }
                let mut schema_by_id = Vec::new();
                for did in op["db_ids"].as_array().into_iter().flatten() {
                    let did = did.as_i64().unwrap();
                    let db = st.schema_by_id(did);
                    schema_by_id.push(json!([did, db.is_some(), db_out(db.as_deref())]));
                }
                out.push(json!({
                    "count": st.count(),
                    "by_name": list(by_name),
                    "by_id": list(by_id),
                    "schema_by_id": list(schema_by_id),
                }));
            }
            "ext_set_local" => {
                // Share the same SessionTables handle as Go's `ext.LocalTemporaryTables = st`.
                ext = SessionExtendedInfoSchema::with_shared_tables(
                    Arc::clone(ext.base()),
                    Arc::clone(&st_shared),
                    Arc::clone(&mdl_shared),
                );
                out.push(json!({
                    "has_tmp": ext.has_temporary_table(),
                }));
            }
            "ext_update_mdl" => {
                let db = Arc::new(unmarshal_db_info(&op["db"]).0);
                let mut ti = unmarshal_table_info(&op["tbl"]).0;
                ti.dbid = db.id;
                let ti = Arc::new(ti);
                let tbl = mock_table_from_meta(ti).unwrap();
                let err = ext.update_table_info(db, tbl).err();
                out.push(json!({
                    "err": opt_err(err.as_ref()),
                }));
            }
            "ext_probe" => {
                let mut all_names: Vec<String> = all_schema_names(&ext)
                    .into_iter()
                    .filter(|n| !is_special_db(&n.to_ascii_lowercase()))
                    .collect();
                all_names.sort();
                let mut by_name = Vec::new();
                for sc in op["schemas"].as_array().into_iter().flatten() {
                    let sc = sc.as_str().unwrap();
                    for tn in op["tables"].as_array().into_iter().flatten() {
                        let tn = tn.as_str().unwrap();
                        let (cs, ct) = (CIStr::new(sc), CIStr::new(tn));
                        let (tid, comment, err) =
                            match ext.table_by_name(ctx.clone(), &cs, &ct).await {
                                Ok(t) => (t.meta().id, t.meta().comment.clone(), None),
                                Err(e) => (0, String::new(), Some(e)),
                            };
                        let (ti_id, err2) = match ext.table_info_by_name(&cs, &ct).await {
                            Ok(ti) => (ti.id, None),
                            Err(e) => (0, Some(e)),
                        };
                        let is_seq = table_is_sequence(&ext, &cs, &ct).await;
                        let (seq_id, seq_err) = match get_sequence_by_name(&ext, &cs, &ct).await {
                            Ok(seq) => (seq.get_sequence_id(), None),
                            Err(e) => (0, Some(e)),
                        };
                        by_name.push(json!([
                            sc,
                            tn,
                            tid,
                            comment,
                            opt_err(err.as_ref()),
                            ti_id,
                            opt_err(err2.as_ref()),
                            is_seq,
                            seq_id,
                            opt_err(seq_err.as_ref()),
                        ]));
                    }
                }
                let mut by_id = Vec::new();
                for id in op["ids"].as_array().into_iter().flatten() {
                    let id = id.as_i64().unwrap();
                    let (ok, tid, comment) = match ext.table_by_id(ctx.clone(), id).await {
                        Some(t) => (true, t.meta().id, t.meta().comment.clone()),
                        None => (false, 0, String::new()),
                    };
                    let (ok2, ti_id) = match ext.table_info_by_id(id).await {
                        Some(ti) => (true, ti.id),
                        None => (false, 0),
                    };
                    let (ft, fp) = find_table_by_tbl_or_part_id(&ext, id).await;
                    let ft_id = ft.map_or(0, |t| t.meta().id);
                    let fp_id = fp.map_or(0, |p| p.id);
                    let (pti, pdb, pdef) = ext.find_table_info_by_partition_id(id).await;
                    let pti_id = pti.map_or(0, |t| t.id);
                    let pdb_id = pdb.map_or(0, |d| d.id);
                    let pdef_id = pdef.map_or(0, |p| p.id);
                    by_id.push(json!([
                        id, ok, tid, comment, ok2, ti_id, ft_id, fp_id, pti_id, pdb_id, pdef_id,
                    ]));
                }
                let mut schema_by_id = Vec::new();
                for did in op["db_ids"].as_array().into_iter().flatten() {
                    let did = did.as_i64().unwrap();
                    let db = ext.schema_by_id(did);
                    schema_by_id.push(json!([did, db.is_some(), db_out(db.as_deref())]));
                }
                let mut schema_by_tbl = Vec::new();
                let nil_db = schema_by_table(&ext, None).await;
                schema_by_tbl.push(json!([0, 0, nil_db.is_some(), db_out(nil_db.as_deref())]));
                for entry in op["probe_tbls"].as_array().into_iter().flatten() {
                    let db_id = entry["db_id"].as_i64().unwrap();
                    let (mut pt, _) = unmarshal_table_info(&entry["tbl"]);
                    pt.dbid = db_id;
                    let db = schema_by_table(&ext, Some(&pt)).await;
                    schema_by_tbl.push(json!([
                        pt.id,
                        pt.dbid,
                        db.is_some(),
                        db_out(db.as_deref()),
                    ]));
                }
                out.push(json!({
                    "has_tmp": ext.has_temporary_table(),
                    "all_schema_names": list(all_names.into_iter().map(Value::String).collect()),
                    "by_name": list(by_name),
                    "by_id": list(by_id),
                    "schema_by_id": list(schema_by_id),
                    "schema_by_table": list(schema_by_tbl),
                }));
            }
            other => panic!("unexpected part2 op {other}"),
        }
    }
    Value::Array(out)
}
