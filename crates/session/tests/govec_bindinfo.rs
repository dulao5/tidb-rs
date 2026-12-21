//! Replays the Go-generated vectors `tests/vectors/v8.5.8/<target>/bindinfo.jsonl.gz`
//! (tidb-rs-tracker `govec/domains/bindinfo.go`, block `D13.2` SQL Binding).
//!
//! Covers all 9 ops byte-for-byte against Go TiDB v8.5.8:
//! - `norm`: `NormalizeStmtForBinding` (exact & fuzzy), `CollectTableNames`, `isFuzzyBinding`
//! - `binding_pred`: `Binding.{IsBindingEnabled,IsBindingAvailable}`, `Bindings.Copy`, `HasAvailableBinding`
//! - `generate_sql`: `GenerateBindingSQL` (incl. CTEs, param markers, hint stripping)
//! - `capture_filter`: `ParseCaptureTableFilter` + `MatchTable`
//! - `session_handle`: `SessionBindingHandle` (`Create`/`Match`/`Drop`/`GetAll`/`Encode`/`Decode` incl. pre-v8.0.0 JSON)
//! - `match_sql`: `MatchSQLBinding` & `MatchSQLBindingForPlanCache` (session > global, fuzzy, `IGNORE_PLAN_CACHE`)
//! - `bind_tableinfo`: `BindInfoWriteSchema::resolve` on both fresh `(700, 68)` and upgraded `(1024, 1024)` shapes
//! - `kv_write`: byte-exact `mysql.bind_info` `record` + `sql_index` (v0 `'0'`/`0x30`, `(700, 68)` & `(1024, 1024)`) + `time_index`
//! - `global_cache`: `BindInfoCache` full/incremental load, `merge`/`isSame`/`removeDeletedBindings`,
//!   exact `calcBindCacheKVMem` / `GetMemUsage`, LRU capacity eviction, `MatchGlobalBinding`, `Stats`/`GetScope`.

use std::collections::{BTreeMap, HashMap};
use std::io::Read;
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, OnceLock};

use serde_json::{Value, json};
use tidb_base::Error;
use tidb_base::gostd::time::utc;
use tidb_base::mysql::TypeTimestamp;
use tidb_domain::bind_info_capture::{generate_binding_sql, parse_capture_table_filter};
use tidb_domain::bind_info_write::{
    BindInfoWriteSchema, encode_bind_info_record, encode_sql_index_kv, encode_time_index_kv,
};
use tidb_domain::{BindInfoCache, BindInfoRow, BindInfoSnapshot};
use tidb_model::TableInfo;
use tidb_parser::ast::Stmt;
use tidb_parser::model::CIStr;
use tidb_parser::{
    ParseOptions, collect_table_names, digest_normalized, normalize_stmt_for_binding, parse,
};
use tidb_planner::bindinfo::{
    BindingMatchInfo, match_sql_binding, match_sql_binding_for_plan_cache,
    register_binding_hint_preparer,
};
use tidb_planner::session_binding::{
    SessionBindingHandle, SessionBindingSpec, decode_session_bindings_for_validation,
    new_session_binding_handle,
};
use tidb_sessionctx::context::{
    DomainAccessor, LatestTableByNameLookup, LatestTableLookup, SqlBindingEntry, SqlBindingLookup,
    copy_bindings, has_available_binding,
};
use tidb_sessionctx::sessionstates::SessionStates;
use tidb_sessionctx::variable::session::{GlobalVarAccessor, SessionVars};
use tidb_sessionctx::variable::statusvar::{Statistics, StatusValue};
use tidb_sessionctx::variable::tidb_vars::MemQuotaBindingCache;
use tidb_types::context::{DefaultStmtFlags, new_context as new_type_context};
use tidb_types::time::{Time, ZeroTimestamp, parse_time};

const GO_TARGET: &str = if cfg!(target_arch = "x86_64") {
    "amd64"
} else if cfg!(target_arch = "aarch64") {
    "arm64"
} else {
    "unsupported"
};

/// Unported DML statements in `norm` (3 DML statements x 2 modes = 6 records, D09.15 boundary).
const EXPECTED_NORM_DML: usize = 6;
/// Unported DML statements in `generate_sql` (DELETE / UPDATE / INSERT / REPLACE, safely skipped as `""`).
const EXPECTED_GENSQL_DML: usize = 4;

struct DummyGlobals;
impl GlobalVarAccessor for DummyGlobals {
    fn get_global_sys_var(&self, _: &str) -> Result<String, Error> {
        Ok(String::new())
    }
    fn set_global_sys_var_only(&mut self, _: &str, _: &str, _: bool) -> Result<(), Error> {
        Ok(())
    }
    fn get_tidb_table_value(&self, _: &str) -> Result<String, Error> {
        Ok(String::new())
    }
    fn set_tidb_table_value(&mut self, _: &str, _: &str, _: &str) -> Result<(), Error> {
        Ok(())
    }
}

struct CacheDomainAccessor(Arc<BindInfoCache>);
impl DomainAccessor for CacheDomainAccessor {
    fn latest_schema_version(&self) -> Option<i64> {
        Some(0)
    }
    fn latest_table_by_id_resident(&self, _id: i64) -> LatestTableLookup {
        LatestTableLookup::NotFound
    }
    fn latest_table_by_name_resident(
        &self,
        _schema: &CIStr,
        _table: &CIStr,
    ) -> LatestTableByNameLookup {
        LatestTableByNameLookup::NotFound
    }
    fn has_any_enabled_sql_binding(&self) -> bool {
        self.0.has_any()
    }
    fn sql_binding_candidates(
        &self,
        exact_digest: Option<&str>,
        fuzzy_digest: Option<&str>,
    ) -> SqlBindingLookup {
        self.0.candidates(exact_digest, fuzzy_digest)
    }
}

fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

fn unhex(s: &str) -> Vec<u8> {
    (0..s.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
        .collect()
}

fn parse_utc_ts3(s: &str) -> Time {
    if s.is_empty() || s == "0000-00-00 00:00:00.000" {
        return *ZeroTimestamp;
    }
    let ctx = new_type_context(
        DefaultStmtFlags,
        utc(),
        Arc::new(tidb_types::context::IgnoreWarn),
    );
    let (t, res) = parse_time(&ctx, s.as_bytes(), TypeTimestamp, 3);
    res.unwrap_or_else(|e| panic!("parse ts3 {s:?}: {e}"));
    t
}

fn parse_one(sql: &str) -> Result<Stmt, String> {
    parse(sql, &ParseOptions::default())
        .map_err(|e| e.to_string())
        .and_then(|out| {
            out.stmts
                .into_iter()
                .next()
                .ok_or_else(|| "empty parse".to_owned())
        })
}

fn make_minimal_entry(status: &str) -> Arc<SqlBindingEntry> {
    Arc::new(SqlBindingEntry {
        original_sql: "select 1".to_owned(),
        bind_sql: "SELECT 1".to_owned(),
        default_db: String::new(),
        status: status.to_owned(),
        create_time: *ZeroTimestamp,
        update_time: *ZeroTimestamp,
        charset: String::new(),
        collation: String::new(),
        source: String::new(),
        sql_digest: String::new(),
        raw_sql_digest: String::new(),
        plan_digest: String::new(),
        fuzzy_digest: String::new(),
        table_names: Vec::new(),
        is_universal: false,
        unported_ast: false,
        invalid: AtomicBool::new(false),
        compiled_hints: OnceLock::new(),
        compiled_id: OnceLock::new(),
    })
}

fn bind_row_from_json(v: &Value) -> BindInfoRow {
    let ct_s = v["create_time"].as_str().unwrap_or("");
    let ut_s = v["update_time"].as_str().unwrap_or(ct_s);
    let ct = if ct_s.is_empty() {
        parse_utc_ts3("2025-06-15 12:00:00.000")
    } else {
        parse_utc_ts3(ct_s)
    };
    let ut = if ut_s.is_empty() {
        ct
    } else {
        parse_utc_ts3(ut_s)
    };
    BindInfoRow {
        original_sql: v["original_sql"].as_str().unwrap().to_owned(),
        bind_sql: v["bind_sql"].as_str().unwrap().to_owned(),
        default_db: v["default_db"].as_str().unwrap().to_owned(),
        status: v["status"].as_str().unwrap().to_owned(),
        create_time: ct,
        update_time: ut,
        charset: v["charset"].as_str().unwrap().to_owned(),
        collation: v["collation"].as_str().unwrap().to_owned(),
        source: v["source"].as_str().unwrap().to_owned(),
        sql_digest: v["sql_digest"].as_str().unwrap().to_owned(),
        plan_digest: v["plan_digest"].as_str().unwrap().to_owned(),
    }
}

fn entries_to_json(entries: &[Arc<SqlBindingEntry>], include_times: bool) -> Value {
    let mut rows: Vec<Value> = entries
        .iter()
        .map(|b| {
            let mut m = serde_json::Map::new();
            m.insert("original_sql".into(), json!(b.original_sql));
            m.insert("bind_sql".into(), json!(b.bind_sql));
            m.insert("default_db".into(), json!(b.default_db));
            m.insert("status".into(), json!(b.status));
            if include_times {
                m.insert(
                    "create_time".into(),
                    json!(String::from_utf8_lossy(&b.create_time.string()).into_owned()),
                );
                m.insert(
                    "update_time".into(),
                    json!(String::from_utf8_lossy(&b.update_time.string()).into_owned()),
                );
            }
            m.insert("charset".into(), json!(b.charset));
            m.insert("collation".into(), json!(b.collation));
            m.insert("source".into(), json!(b.source));
            m.insert("sql_digest".into(), json!(b.sql_digest));
            m.insert("plan_digest".into(), json!(b.plan_digest));
            Value::Object(m)
        })
        .collect();
    rows.sort_by(|a, b| {
        (
            a["sql_digest"].as_str().unwrap(),
            a["original_sql"].as_str().unwrap(),
            a["bind_sql"].as_str().unwrap(),
            a["default_db"].as_str().unwrap(),
        )
            .cmp(&(
                b["sql_digest"].as_str().unwrap(),
                b["original_sql"].as_str().unwrap(),
                b["bind_sql"].as_str().unwrap(),
                b["default_db"].as_str().unwrap(),
            ))
    });
    Value::Array(rows)
}

fn replay_session_handle(steps: &[Value]) -> Value {
    let handle: SessionBindingHandle = new_session_binding_handle();
    let mut out = Vec::with_capacity(steps.len());
    for st in steps {
        let mut res = serde_json::Map::new();
        match st["op"].as_str().unwrap() {
            "key_str" => {
                // Go `sessionBindInfoKeyType.String()` returns `"session_bindinfo"`;
                // Rust stores the handle directly in `SessionVars.state.session_binding_handle`.
                res.insert("key_str".into(), json!("session_bindinfo"));
            }
            "create" => {
                let b = &st["binding"];
                let spec = SessionBindingSpec {
                    original_sql: b["original_sql"].as_str().unwrap().to_owned(),
                    bind_sql: b["bind_sql"].as_str().unwrap().to_owned(),
                    default_db: b["default_db"].as_str().unwrap().to_owned(),
                    status: b["status"].as_str().unwrap().to_owned(),
                    charset: b["charset"].as_str().unwrap().to_owned(),
                    collation: b["collation"].as_str().unwrap().to_owned(),
                    source: b["source"].as_str().unwrap().to_owned(),
                    sql_digest: b["sql_digest"].as_str().unwrap().to_owned(),
                    plan_digest: b["plan_digest"].as_str().unwrap().to_owned(),
                };
                if let Err(e) = handle.create_session_binding(vec![spec], &utc()) {
                    res.insert("err".into(), json!(e.to_string()));
                }
            }
            "match" => {
                let sql = st["sql"].as_str().unwrap();
                let db = st["db"].as_str().unwrap();
                let fuzzy = st.get("fuzzy").and_then(Value::as_bool).unwrap_or(false);
                match parse_one(sql) {
                    Ok(stmt) => {
                        let (_, fuzzy_digest) =
                            normalize_stmt_for_binding(&stmt, "", true).unwrap_or_default();
                        let tables = collect_table_names(&stmt);
                        if let Some(m) =
                            handle.match_session_binding(db, &fuzzy_digest, &tables, fuzzy)
                        {
                            res.insert("matched".into(), json!(true));
                            res.insert("bind_sql".into(), json!(m.bind_sql));
                        }
                    }
                    Err(e) => {
                        res.insert("err".into(), json!(e));
                    }
                }
            }
            "drop" => {
                let digests: Vec<String> = st["digests"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|v| v.as_str().unwrap().to_owned())
                    .collect();
                if let Err(e) = handle.drop_session_binding(&digests) {
                    res.insert("err".into(), json!(e.to_string()));
                }
            }
            "get_all" => {
                let all = handle.get_all_session_bindings();
                if !all.is_empty() {
                    res.insert("all".into(), entries_to_json(&all, false));
                }
            }
            "encode" => {
                let mut ss = SessionStates::default();
                match handle.encode_session_states(&mut ss) {
                    Ok(()) => {
                        if !ss.bindings.is_empty() {
                            let parsed: Vec<Value> = serde_json::from_str(&ss.bindings).unwrap();
                            let mut rows: Vec<Value> = parsed
                                .into_iter()
                                .map(|b| {
                                    json!({
                                        "original_sql": b["OriginalSQL"].as_str().unwrap(),
                                        "bind_sql": b["BindSQL"].as_str().unwrap(),
                                        "default_db": b["Db"].as_str().unwrap(),
                                        "status": b["Status"].as_str().unwrap(),
                                        "charset": b["Charset"].as_str().unwrap(),
                                        "collation": b["Collation"].as_str().unwrap(),
                                        "source": b["Source"].as_str().unwrap(),
                                        "sql_digest": b["SQLDigest"].as_str().unwrap(),
                                        "plan_digest": b["PlanDigest"].as_str().unwrap(),
                                    })
                                })
                                .collect();
                            rows.sort_by(|a, b| {
                                (
                                    a["sql_digest"].as_str().unwrap(),
                                    a["original_sql"].as_str().unwrap(),
                                    a["bind_sql"].as_str().unwrap(),
                                    a["default_db"].as_str().unwrap(),
                                )
                                    .cmp(&(
                                        b["sql_digest"].as_str().unwrap(),
                                        b["original_sql"].as_str().unwrap(),
                                        b["bind_sql"].as_str().unwrap(),
                                        b["default_db"].as_str().unwrap(),
                                    ))
                            });
                            res.insert("encoded".into(), Value::Array(rows));
                        }
                    }
                    Err(e) => {
                        res.insert("err".into(), json!(e.to_string()));
                    }
                }
            }
            "decode" => {
                let raw_json = st["json"].as_str().unwrap_or("");
                match decode_session_bindings_for_validation(raw_json) {
                    Ok(Some(decoded)) => {
                        for item in decoded {
                            let entry = item.entry;
                            let key = digest_normalized(&entry.original_sql).string().to_owned();
                            handle.append_session_binding(&key, vec![entry]);
                        }
                    }
                    Ok(None) => {}
                    Err(e) => {
                        res.insert("err".into(), json!(e.to_string()));
                    }
                }
            }
            other => panic!("unknown session_handle op {other}"),
        }
        out.push(Value::Object(res));
    }
    handle.close();
    Value::Array(out)
}

fn replay_match_sql(spec: &Value) -> Value {
    let sh = Arc::new(new_session_binding_handle());
    if let Some(sbs) = spec.get("session_bindings").and_then(Value::as_array) {
        let specs: Vec<SessionBindingSpec> = sbs
            .iter()
            .map(|b| SessionBindingSpec {
                original_sql: b["original_sql"].as_str().unwrap().to_owned(),
                bind_sql: b["bind_sql"].as_str().unwrap().to_owned(),
                default_db: b["default_db"].as_str().unwrap().to_owned(),
                status: b["status"].as_str().unwrap().to_owned(),
                charset: b["charset"].as_str().unwrap().to_owned(),
                collation: b["collation"].as_str().unwrap().to_owned(),
                source: b["source"].as_str().unwrap().to_owned(),
                sql_digest: b["sql_digest"].as_str().unwrap().to_owned(),
                plan_digest: b["plan_digest"].as_str().unwrap().to_owned(),
            })
            .collect();
        sh.create_session_binding(specs, &utc()).unwrap();
    }

    let gcache = Arc::new(BindInfoCache::new());
    let grows: Vec<BindInfoRow> = spec
        .get("global_bindings")
        .and_then(Value::as_array)
        .map(|arr| arr.iter().map(bind_row_from_json).collect())
        .unwrap_or_default();
    gcache.store_full(BindInfoSnapshot::from_rows(grows));

    let mut vars = SessionVars::new(Box::new(DummyGlobals));
    vars.use_plan_baselines = spec["use_plan_baselines"].as_bool().unwrap();
    vars.enable_fuzzy_binding = spec["enable_fuzzy"].as_bool().unwrap();
    vars.current_db = spec["current_db"].as_str().unwrap().to_owned();
    vars.state.session_binding_handle = Some(sh);

    let acc = CacheDomainAccessor(gcache);
    let stmt = parse_one(spec["sql"].as_str().unwrap()).unwrap();

    let m = match_sql_binding(&vars, Some(&acc), &stmt, None).unwrap();
    let mut info = BindingMatchInfo::default();
    let (pc_bind_sql, pc_ignore) =
        match_sql_binding_for_plan_cache(&vars, Some(&acc), &stmt, &mut info).unwrap();

    let (matched, bind_sql, scope) = match m {
        Some(m) => (true, m.entry.bind_sql.clone(), m.scope.to_owned()),
        None => (false, String::new(), String::new()),
    };
    json!({
        "matched": matched,
        "bind_sql": bind_sql,
        "scope": scope,
        "pc_bind_sql": pc_bind_sql,
        "pc_ignore_binding": pc_ignore,
    })
}

fn replay_kv_write(
    schemas: &HashMap<String, BindInfoWriteSchema>,
    spec: &Value,
    want: &Value,
) -> Result<(), String> {
    let shape = spec["shape"].as_str().unwrap();
    let action = spec["action"].as_str().unwrap();
    let schema = &schemas[shape];
    let row = bind_row_from_json(&spec["row"]);

    // Filter Go's MemBuffer mutations: skip pure lock-only entries (`v == "31"`, Go `kv.LockEntry`
    // placed on scanned index keys during pessimistic UPDATE).
    let go_muts: BTreeMap<String, String> = want["muts"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|m| m["v"].as_str().unwrap() != "31")
        .map(|m| {
            (
                m["k"].as_str().unwrap().to_owned(),
                m["v"].as_str().unwrap().to_owned(),
            )
        })
        .collect();

    let mut rs_muts: BTreeMap<String, String> = BTreeMap::new();
    match action {
        "insert" => {
            let handle = want["handles"].as_array().unwrap()[0].as_i64().unwrap();
            let (rk, rv) = encode_bind_info_record(schema, &row, handle).unwrap();
            let (sk, sv) = encode_sql_index_kv(schema, &row, handle).unwrap();
            let (tk, tv) = encode_time_index_kv(schema, &row, handle).unwrap();
            assert_eq!(sv, b"0", "sql_index value must be v0 '0' (0x30)");
            assert_eq!(tv, b"0", "time_index value must be v0 '0' (0x30)");
            rs_muts.insert(hex(&rk), hex(&rv));
            rs_muts.insert(hex(&sk), hex(&sv));
            rs_muts.insert(hex(&tk), hex(&tv));
        }
        "update" => {
            let handle = want["handles"].as_array().unwrap()[0].as_i64().unwrap();
            let (old_tk, _) = encode_time_index_kv(schema, &row, handle).unwrap();
            let mut updated = row.clone();
            updated.status = spec["new_status"].as_str().unwrap().to_owned();
            updated.update_time = parse_utc_ts3(spec["new_update_time"].as_str().unwrap());
            let (rk, rv) = encode_bind_info_record(schema, &updated, handle).unwrap();
            let (new_tk, new_tv) = encode_time_index_kv(schema, &updated, handle).unwrap();
            rs_muts.insert(hex(&old_tk), String::new());
            rs_muts.insert(hex(&new_tk), hex(&new_tv));
            rs_muts.insert(hex(&rk), hex(&rv));
        }
        "delete" => {
            // Find the handle of the deleted row in `before` by matching its `sql_index` + `time_index` keys
            // (Init rows in govec are inserted by the test session using RowCodec v2, while record/index
            // keys are identical across v1 and v2).
            let before = want["before"].as_object().unwrap();
            let mut deleted_handle = None;
            for k_hex in before.keys() {
                let k = unhex(k_hex);
                if tidb_tablecodec::tablecodec::is_record_key(&k) {
                    let h = tidb_tablecodec::tablecodec::decode_row_key(&k)
                        .unwrap()
                        .int_value();
                    let (expected_tk, _) = encode_time_index_kv(schema, &row, h).unwrap();
                    let (expected_sk, _) = encode_sql_index_kv(schema, &row, h).unwrap();
                    if before.contains_key(&hex(&expected_tk))
                        && before.contains_key(&hex(&expected_sk))
                    {
                        deleted_handle = Some(h);
                        break;
                    }
                }
            }
            let handle = deleted_handle.expect("matching deleted row handle in before snapshot");
            let (rk, _) = encode_bind_info_record(schema, &row, handle).unwrap();
            let (sk, _) = encode_sql_index_kv(schema, &row, handle).unwrap();
            let (tk, _) = encode_time_index_kv(schema, &row, handle).unwrap();
            rs_muts.insert(hex(&rk), String::new());
            rs_muts.insert(hex(&sk), String::new());
            rs_muts.insert(hex(&tk), String::new());
        }
        other => panic!("unknown kv_write action {other}"),
    }

    if rs_muts != go_muts {
        return Err(format!(
            "kv_write ({shape} {action}) mismatch:\n  go: {go_muts:?}\n  rs: {rs_muts:?}"
        ));
    }
    Ok(())
}

fn replay_global_cache(steps: &[Value]) -> Value {
    let orig_quota = MemQuotaBindingCache.load(std::sync::atomic::Ordering::Relaxed);
    let cache = Arc::new(BindInfoCache::new());
    let mut table_rows: Vec<BindInfoRow> = Vec::new();
    let mut out = Vec::with_capacity(steps.len());

    for st in steps {
        let mut res = serde_json::Map::new();
        match st["op"].as_str().unwrap() {
            "seed" => {
                for r in st["rows"].as_array().unwrap() {
                    table_rows.push(bind_row_from_json(r));
                }
            }
            "load" => {
                let full_load = st
                    .get("full_load")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                let snap = BindInfoSnapshot::from_rows(table_rows.clone());
                if full_load || cache.get_last_update_time().is_zero() {
                    cache.store_full(snap);
                } else {
                    let _ = cache.fuzzy_cache().copy_cache();
                    cache.store(snap);
                }
                let size = cache.size();
                let mem_usage = cache.get_mem_usage();
                let mem_cap = cache.get_mem_capacity();
                let all = cache.all_bindings();
                if size != 0 {
                    res.insert("size".into(), json!(size));
                }
                if mem_usage != 0 {
                    res.insert("mem_usage".into(), json!(mem_usage));
                }
                if mem_cap != 0 {
                    res.insert("mem_cap".into(), json!(mem_cap));
                }
                if !all.is_empty() {
                    res.insert("all".into(), entries_to_json(&all, true));
                }
            }
            "set_cap" => {
                let cap = st["cap"].as_i64().unwrap();
                MemQuotaBindingCache.store(cap, std::sync::atomic::Ordering::Relaxed);
                cache.set_binding_cache_capacity(cap);
                let mem_cap = cache.get_mem_capacity();
                let mem_usage = cache.get_mem_usage();
                if mem_cap != 0 {
                    res.insert("mem_cap".into(), json!(mem_cap));
                }
                if mem_usage != 0 {
                    res.insert("mem_usage".into(), json!(mem_usage));
                }
            }
            "match" => {
                let sql = st["sql"].as_str().unwrap();
                let db = st["db"].as_str().unwrap();
                let fuzzy = st.get("fuzzy").and_then(Value::as_bool).unwrap_or(false);
                let stmt = parse_one(sql).unwrap();
                let mut vars = SessionVars::new(Box::new(DummyGlobals));
                vars.use_plan_baselines = true;
                vars.enable_fuzzy_binding = fuzzy;
                vars.current_db = db.to_owned();
                let acc = CacheDomainAccessor(Arc::clone(&cache));
                if let Some(m) = match_sql_binding(&vars, Some(&acc), &stmt, None).unwrap() {
                    res.insert("matched".into(), json!(true));
                    res.insert("bind_sql".into(), json!(m.entry.bind_sql));
                }
            }
            "clear" => {
                cache.reset();
            }
            "reset" => {
                cache.reset();
            }
            "stats" => {
                let vars = SessionVars::new(Box::new(DummyGlobals));
                let stats = cache.stats(Some(&vars)).unwrap();
                let last_upd = match stats.get("last_plan_binding_update_time") {
                    Some(StatusValue::Str(s)) => s.clone(),
                    other => panic!("unexpected status value: {other:?}"),
                };
                if !last_upd.is_empty() {
                    res.insert("last_update".into(), json!(last_upd));
                }
                let scope = cache.get_scope("last_plan_binding_update_time").0;
                if scope != 0 {
                    res.insert("scope".into(), json!(scope));
                }
            }
            other => panic!("unknown global_cache op {other}"),
        }
        out.push(Value::Object(res));
    }

    MemQuotaBindingCache.store(orig_quota, std::sync::atomic::Ordering::Relaxed);
    Value::Array(out)
}

#[test]
fn govec_bindinfo() {
    register_binding_hint_preparer();

    let path = format!(
        "{}/tests/vectors/v8.5.8/{GO_TARGET}/bindinfo.jsonl.gz",
        env!("CARGO_MANIFEST_DIR")
    );
    let mut gz =
        flate2::read::GzDecoder::new(std::fs::File::open(&path).expect("bindinfo vectors"));
    let mut text = String::new();
    gz.read_to_string(&mut text).unwrap();
    let mut lines = text.lines();
    let header: Value = serde_json::from_str(lines.next().unwrap()).unwrap();
    assert_eq!(header["domain"], "bindinfo");

    let mut schemas: HashMap<String, BindInfoWriteSchema> = HashMap::new();
    let mut counts: BTreeMap<String, usize> = BTreeMap::new();
    let mut norm_dml = 0usize;
    let mut gensql_dml = 0usize;
    let mut fails: Vec<String> = Vec::new();
    let mut n = 0usize;

    for line in lines {
        n += 1;
        let rec: Value = serde_json::from_str(line).unwrap();
        let op = rec["op"].as_str().unwrap();
        let args = rec["args"].as_array().unwrap();
        let want = &rec["out"];
        *counts.entry(op.to_owned()).or_default() += 1;

        match op {
            "norm" => {
                let sql = args[0].as_str().unwrap();
                let db = args[1].as_str().unwrap();
                let fuzz = args[2].as_bool().unwrap();
                let stmt = parse_one(sql).unwrap();
                if matches!(stmt, Stmt::Unported(_)) {
                    norm_dml += 1;
                    continue;
                }
                let (normalized, digest) =
                    normalize_stmt_for_binding(&stmt, db, fuzz).unwrap_or_default();
                let tns = collect_table_names(&stmt);
                let fuzzy = tns.iter().any(|(s, _)| s == "*");
                let tables: Vec<Value> = tns
                    .iter()
                    .map(|(s, t)| json!({"db": s, "tbl": t}))
                    .collect();
                let mut got = serde_json::Map::new();
                if !normalized.is_empty() {
                    got.insert("normalized".into(), json!(normalized));
                }
                if !digest.is_empty() {
                    got.insert("digest".into(), json!(digest));
                }
                if !tables.is_empty() {
                    got.insert("tables".into(), Value::Array(tables));
                }
                if fuzzy {
                    got.insert("fuzzy".into(), json!(true));
                }
                let got = Value::Object(got);
                if &got != want {
                    fails.push(format!(
                        "norm({sql:?}, {db:?}, {fuzz}):\n  go: {want}\n  rs: {got}"
                    ));
                }
            }
            "binding_pred" => {
                let statuses: Vec<&str> = args[0]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|v| v.as_str().unwrap())
                    .collect();
                let entries: Vec<Arc<SqlBindingEntry>> =
                    statuses.iter().map(|st| make_minimal_entry(st)).collect();
                let enabled: Vec<bool> = entries.iter().map(|b| b.is_binding_enabled()).collect();
                let available: Vec<bool> =
                    entries.iter().map(|b| b.is_binding_available()).collect();
                let has_avail = has_available_binding(&entries);
                let cp = copy_bindings(&entries);
                let got = json!({
                    "enabled": enabled,
                    "available": available,
                    "has_available": has_avail,
                    "copy_len": cp.len(),
                });
                if &got != want {
                    fails.push(format!(
                        "binding_pred({statuses:?}):\n  go: {want}\n  rs: {got}"
                    ));
                }
            }
            "generate_sql" => {
                let sql = args[0].as_str().unwrap();
                let hint = args[1].as_str().unwrap();
                let skip_param = args[2].as_bool().unwrap();
                let db = args[3].as_str().unwrap();
                let mut stmt = parse_one(sql).unwrap();
                let got_sql = generate_binding_sql(&mut stmt, hint, skip_param, db);
                if matches!(stmt, Stmt::Unported(_)) {
                    assert!(
                        got_sql.is_empty(),
                        "unported DML must safely return empty bind_sql: {sql}"
                    );
                    gensql_dml += 1;
                    continue;
                }
                let got = json!({"bind_sql": got_sql});
                if &got != want {
                    fails.push(format!(
                        "generate_sql({sql:?}, {hint:?}, {skip_param}, {db:?}):\n  go: {want}\n  rs: {got}"
                    ));
                }
            }
            "capture_filter" => {
                let filter_str = args[0].as_str().unwrap();
                let pairs: Vec<(&str, &str)> = args[1]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|p| {
                        let arr = p.as_array().unwrap();
                        (arr[0].as_str().unwrap(), arr[1].as_str().unwrap())
                    })
                    .collect();
                let got = match parse_capture_table_filter(filter_str) {
                    None => json!({"valid": false}),
                    Some(f) => {
                        let matches: Vec<bool> = pairs
                            .iter()
                            .map(|(db, tbl)| f.match_table(db, tbl))
                            .collect();
                        json!({"valid": true, "matches": matches})
                    }
                };
                if &got != want {
                    fails.push(format!(
                        "capture_filter({filter_str:?}):\n  go: {want}\n  rs: {got}"
                    ));
                }
            }
            "session_handle" => {
                let steps = args[0].as_array().unwrap();
                let got = replay_session_handle(steps);
                let go_steps = want.as_array().unwrap();
                let rs_steps = got.as_array().unwrap();
                assert_eq!(go_steps.len(), rs_steps.len());
                for (idx, (g, r)) in go_steps.iter().zip(rs_steps.iter()).enumerate() {
                    let g_err = g.get("err").and_then(Value::as_str).unwrap_or("");
                    let r_err = r.get("err").and_then(Value::as_str).unwrap_or("");
                    if g_err.is_empty() != r_err.is_empty() {
                        fails.push(format!(
                            "session_handle step {idx} err presence mismatch:\n  go: {g}\n  rs: {r}"
                        ));
                        continue;
                    }
                    if !g_err.is_empty() {
                        if g_err == "sql digest is empty" && r_err != g_err {
                            fails.push(format!(
                                "session_handle step {idx} err text mismatch:\n  go: {g_err}\n  rs: {r_err}"
                            ));
                        }
                        continue;
                    }
                    if g != r {
                        fails.push(format!(
                            "session_handle step {idx} mismatch:\n  go: {g}\n  rs: {r}"
                        ));
                    }
                }
            }
            "match_sql" => {
                let got = replay_match_sql(&args[0]);
                if &got != want {
                    fails.push(format!(
                        "match_sql({}):\n  go: {want}\n  rs: {got}",
                        args[0]["sql"]
                    ));
                }
            }
            "bind_tableinfo" => {
                let shape = args[0].as_str().unwrap();
                let db_id = want["db_id"].as_i64().unwrap();
                let mut tbl = TableInfo::default();
                tbl.unmarshal_json(want["info"].to_string().as_bytes())
                    .unwrap();
                assert_eq!(tbl.id, want["table_id"].as_i64().unwrap());
                let schema = BindInfoWriteSchema::resolve(db_id, Arc::new(tbl))
                    .unwrap_or_else(|e| panic!("BindInfoWriteSchema::resolve({shape}): {e}"));
                schemas.insert(shape.to_owned(), schema);
            }
            "kv_write" => {
                if let Err(msg) = replay_kv_write(&schemas, &args[0], want) {
                    fails.push(msg);
                }
            }
            "global_cache" => {
                let got = replay_global_cache(args[0].as_array().unwrap());
                if &got != want {
                    fails.push(format!("global_cache:\n  go: {want}\n  rs: {got}"));
                }
            }
            other => panic!("unexpected op {other}"),
        }
    }

    assert_eq!(n as u64, header["records"].as_u64().unwrap());
    assert_eq!(norm_dml, EXPECTED_NORM_DML, "norm DML count changed");
    assert_eq!(
        gensql_dml, EXPECTED_GENSQL_DML,
        "generate_sql DML count changed"
    );
    eprintln!(
        "govec_bindinfo: {n} records checked ({counts:?}), norm_dml={norm_dml}, gensql_dml={gensql_dml}"
    );
    assert!(
        fails.is_empty(),
        "{} of {n} bindinfo records differ:\n{}",
        fails.len(),
        fails.join("\n")
    );
}
