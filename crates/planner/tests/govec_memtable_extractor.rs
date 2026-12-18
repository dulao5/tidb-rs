//! Replays the govec `memtable_extractor` vectors (tidb-rs-tracker
//! `govec/domains/memtable_extractor.go`): D12.13 IS1 (core 8 `INFORMATION_SCHEMA` table
//! definitions, `GetShardingInfo`, `ExtractHelper` LIKE/ILIKE/REGEXP extraction with
//! `tidb_base::gostd::regexp`, `InfoSchemaBaseExtractor`, all 8 core extractors, and
//! `LogicalMemTable` column pruning).

use std::collections::BTreeMap;
use std::io::Read;
use std::sync::Arc;

use serde_json::{Value, json};
use tidb_base::Error;
use tidb_base::gostd::json::Value as GoJsonValue;
use tidb_base::gostd::time::utc;
use tidb_base::mysql::SQLMode;
use tidb_infoschema::InfoSchemaV2;
use tidb_infoschema::memtables::get_sharding_info;
use tidb_kv::checker::RequestTypeSupportedChecker;
use tidb_kv::kv::{Client, ClientSendOption, Request, Response};
use tidb_model::{AnyValue, ColumnInfo, DBInfo, SequenceInfo, TableInfo, ViewInfo};
use tidb_parser::model::CIStr;
use tidb_parser::{ParseOptions, parse};
use tidb_planner::core::memtable_infoschema_extractor::{
    InfoSchemaBaseExtractor, InfoSchemaCheckConstraintsExtractor, InfoSchemaColumnsExtractor,
    InfoSchemaDDLExtractor, InfoSchemaIndexesExtractor, InfoSchemaKeyColumnUsageExtractor,
    InfoSchemaPartitionsExtractor, InfoSchemaReferConstExtractor, InfoSchemaSchemataExtractor,
    InfoSchemaSequenceExtractor, InfoSchemaStatisticsExtractor,
    InfoSchemaTableConstraintsExtractor, InfoSchemaTablesExtractor,
    InfoSchemaTiDBCheckConstraintsExtractor, InfoSchemaViewsExtractor,
};
use tidb_planner::core::physical_plans::{PhysicalMemTable, PhysicalSelection};
use tidb_planner::core::plan_cache_utils::InfoSchemaLookup;
use tidb_planner::core::preprocess::{
    InfoSchemaHandle, PreprocessorReturn, preprocess, with_preprocessor_return,
};
use tidb_planner::core::resolve::new_node_w;
use tidb_planner::optimize::optimize_ast_node;
use tidb_planner::planctx::SessionPlanCtx;
use tidb_planner::{PhysicalKind, PhysicalPlanRef};
use tidb_sessionctx::exprstatic as es;
use tidb_sessionctx::variable::session::{GlobalVarAccessor, SessionVars};

const GO_TARGET: &str = if cfg!(target_arch = "x86_64") {
    "amd64"
} else if cfg!(target_arch = "aarch64") {
    "arm64"
} else {
    "unsupported"
};

struct Acc;
impl GlobalVarAccessor for Acc {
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

struct MockClient;
impl Client for MockClient {
    fn send(
        &self,
        _: &tidb_kv::Context,
        _: &Request,
        _: Option<tidb_kv::kv::OptionValue>,
        _: &ClientSendOption,
    ) -> Box<dyn Response> {
        unreachable!("mock client does not send KV requests during planning")
    }
    fn is_request_type_supported(&self, req_type: i64, sub_type: i64) -> bool {
        RequestTypeSupportedChecker.is_request_type_supported(req_type, sub_type)
    }
}

fn poll_ready<F: std::future::Future>(fut: F) -> F::Output {
    let mut fut = std::pin::pin!(fut);
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    match fut.as_mut().poll(&mut cx) {
        std::task::Poll::Ready(v) => v,
        std::task::Poll::Pending => panic!("unexpected Pending from in-memory InfoSchema builder"),
    }
}

struct MockIs {
    inner: Arc<InfoSchemaV2>,
}

impl MockIs {
    fn new() -> Self {
        let mut builder = tidb_infoschema::new_builder(None, None, tidb_infoschema::new_data());
        poll_ready(builder.init_with_db_infos(Vec::new(), Vec::new(), Vec::new(), 1)).unwrap();
        let inner = Arc::new(poll_ready(builder.build(u64::MAX)));
        Self { inner }
    }
}

impl InfoSchemaLookup for MockIs {
    fn table_by_name(&self, schema: &CIStr, table: &CIStr) -> Result<Arc<TableInfo>, Error> {
        if let Some(t) = self.inner.table_by_name_resident(schema, table)? {
            return Ok(Arc::clone(t.meta()));
        }
        Err(
            tidb_infoschema::error::ErrTableNotExists.fast_gen_by_args(vec![
                tidb_base::gofmt::Arg::from(schema.o.clone()),
                tidb_base::gofmt::Arg::from(table.o.clone()),
            ]),
        )
    }

    fn table_by_id(&self, id: i64) -> Result<Option<Arc<TableInfo>>, Error> {
        Ok(self
            .inner
            .table_by_id_resident(id)
            .ok()
            .flatten()
            .map(|t| Arc::clone(t.meta())))
    }

    fn schema_name_by_id(&self, id: i64) -> Option<CIStr> {
        self.inner.schema_by_id(id).map(|db| db.name.clone())
    }

    fn schema_by_id(&self, id: i64) -> Option<Arc<DBInfo>> {
        self.inner.schema_by_id(id)
    }

    fn schema_meta_version(&self) -> i64 {
        1
    }

    fn snapshot(&self) -> Arc<dyn InfoSchemaLookup> {
        Arc::new(Self {
            inner: Arc::clone(&self.inner),
        })
    }
}

fn any_value_to_json(v: &AnyValue) -> Value {
    match v {
        AnyValue::GoString(b) => json!(String::from_utf8_lossy(b)),
        AnyValue::Value(gv) => match gv {
            GoJsonValue::Null => Value::Null,
            GoJsonValue::Bool(b) => json!(b),
            GoJsonValue::Int(i) => json!(i),
            GoJsonValue::Number(f) => json!(f),
            GoJsonValue::String(s) => json!(s),
            GoJsonValue::Array(_) | GoJsonValue::Object(_) => {
                panic!("unexpected complex default value in information_schema: {gv:?}")
            }
        },
    }
}

fn run_table_meta(mock_is: &MockIs, arg: &Value) -> Value {
    let kind = arg["kind"].as_str().unwrap();
    match kind {
        "schema" => {
            let tbl_name = arg["table_name"].as_str().unwrap();
            let ti = mock_is
                .table_by_name(&CIStr::new("information_schema"), &CIStr::new(tbl_name))
                .unwrap_or_else(|e| panic!("table information_schema.{tbl_name} not found: {e}"));
            let cols: Vec<Value> = ti
                .columns
                .as_deref()
                .unwrap_or(&[])
                .iter()
                .map(|c| {
                    json!({
                        "name": c.name.o,
                        "tp": i64::from(c.field_type.get_type()),
                        "flag": c.field_type.get_flag(),
                        "flen": c.field_type.get_flen(),
                        "decimal": c.field_type.get_decimal(),
                        "charset": c.field_type.get_charset(),
                        "collate": c.field_type.get_collate(),
                        "default": any_value_to_json(&c.default_value),
                    })
                })
                .collect();
            json!({
                "id": ti.id,
                "name": ti.name.o,
                "cols": cols,
            })
        }
        "sharding" => {
            let db = arg["db"].as_str().unwrap_or("");
            let nil_table = arg["nil_table"].as_bool().unwrap_or(false);
            let ti = if nil_table {
                None
            } else {
                let mut t = TableInfo {
                    id: 100,
                    name: CIStr::new("t"),
                    pk_is_handle: arg["pk_is_handle"].as_bool().unwrap_or(false),
                    is_common_handle: arg["common_handle"].as_bool().unwrap_or(false),
                    shard_row_id_bits: arg["shard_bits"].as_u64().unwrap_or(0),
                    auto_random_bits: arg["auto_rand_bits"].as_u64().unwrap_or(0),
                    auto_random_range_bits: arg["auto_rand_range_bits"].as_u64().unwrap_or(0),
                    pre_split_regions: arg["pre_split_regions"].as_u64().unwrap_or(0),
                    ..TableInfo::default()
                };
                if arg["is_view"].as_bool().unwrap_or(false) {
                    t.view = Some(Box::new(ViewInfo::default()));
                }
                if arg["is_sequence"].as_bool().unwrap_or(false) {
                    t.sequence = Some(Box::new(SequenceInfo::default()));
                }
                Some(t)
            };
            let got = get_sharding_info(&CIStr::new(db), ti.as_ref());
            json!({
                "sharding_info": got,
            })
        }
        other => panic!("unknown table_meta kind: {other}"),
    }
}

fn find_physical_mem_table(plan: &PhysicalPlanRef, has_sel: &mut bool) -> Option<PhysicalMemTable> {
    if plan.kind() == PhysicalKind::Selection {
        let _ = plan.as_any().downcast_ref::<PhysicalSelection>();
        *has_sel = true;
    }
    if let Some(pm) = plan.as_any().downcast_ref::<PhysicalMemTable>() {
        return Some(pm.clone());
    }
    for c in plan.children() {
        if let Some(pm) = find_physical_mem_table(c, has_sel) {
            return Some(pm);
        }
    }
    None
}

fn base_extractor_of(
    ext: &dyn tidb_planner::core::memtable_predicate_extractor::MemTablePredicateExtractor,
) -> Option<&InfoSchemaBaseExtractor> {
    if let Some(e) = ext.as_any().downcast_ref::<InfoSchemaTablesExtractor>() {
        return Some(&e.base);
    }
    if let Some(e) = ext.as_any().downcast_ref::<InfoSchemaColumnsExtractor>() {
        return Some(&e.base);
    }
    if let Some(e) = ext.as_any().downcast_ref::<InfoSchemaStatisticsExtractor>() {
        return Some(&e.base);
    }
    if let Some(e) = ext.as_any().downcast_ref::<InfoSchemaPartitionsExtractor>() {
        return Some(&e.base);
    }
    if let Some(e) = ext
        .as_any()
        .downcast_ref::<InfoSchemaKeyColumnUsageExtractor>()
    {
        return Some(&e.base);
    }
    if let Some(e) = ext.as_any().downcast_ref::<InfoSchemaReferConstExtractor>() {
        return Some(&e.base);
    }
    if let Some(e) = ext.as_any().downcast_ref::<InfoSchemaSchemataExtractor>() {
        return Some(&e.base);
    }
    if let Some(e) = ext.as_any().downcast_ref::<InfoSchemaIndexesExtractor>() {
        return Some(&e.base);
    }
    if let Some(e) = ext.as_any().downcast_ref::<InfoSchemaViewsExtractor>() {
        return Some(&e.base);
    }
    if let Some(e) = ext.as_any().downcast_ref::<InfoSchemaSequenceExtractor>() {
        return Some(&e.base);
    }
    if let Some(e) = ext
        .as_any()
        .downcast_ref::<InfoSchemaTableConstraintsExtractor>()
    {
        return Some(&e.base);
    }
    if let Some(e) = ext
        .as_any()
        .downcast_ref::<InfoSchemaCheckConstraintsExtractor>()
    {
        return Some(&e.base);
    }
    if let Some(e) = ext
        .as_any()
        .downcast_ref::<InfoSchemaTiDBCheckConstraintsExtractor>()
    {
        return Some(&e.base);
    }
    if let Some(e) = ext.as_any().downcast_ref::<InfoSchemaDDLExtractor>() {
        return Some(&e.base);
    }
    None
}

fn str_array(arg: &Value, key: &str) -> Vec<String> {
    arg.get(key)
        .and_then(Value::as_array)
        .map(|arr| arr.iter().map(|v| v.as_str().unwrap().to_owned()).collect())
        .unwrap_or_default()
}

fn run_extract(mock_is: &Arc<MockIs>, arg: &Value) -> Value {
    let sql = arg["sql"].as_str().unwrap();
    let parsed =
        parse(sql, &ParseOptions::default()).unwrap_or_else(|e| panic!("parse {sql}: {e}"));
    let mut stmt = parsed.stmts.into_iter().next().unwrap();

    let mut vars = SessionVars::new(Box::new(Acc));
    vars.current_db = "test".to_owned();

    let is_dyn: Arc<dyn InfoSchemaLookup> = Arc::clone(mock_is) as Arc<dyn InfoSchemaLookup>;
    let mut node_w = new_node_w(&mut stmt);
    node_w.set_text(sql);
    let (_, res) = preprocess(
        &mut vars,
        &mut node_w,
        vec![with_preprocessor_return(PreprocessorReturn {
            info_schema: Some(InfoSchemaHandle(Arc::clone(&is_dyn))),
            ..Default::default()
        })],
    );
    res.unwrap_or_else(|e| panic!("preprocess {sql}: {e}"));

    let ev = es::new_eval_context(vec![
        es::with_type_flags(tidb_types::context::DefaultStmtFlags),
        es::with_sql_mode(SQLMode(0)),
        es::with_location(Some(utc())),
        es::with_current_db("test".to_owned()),
    ]);
    let expr_ctx = es::new_expr_context(vec![
        es::with_eval_ctx(ev),
        es::with_charset("utf8mb4".to_owned(), "utf8mb4_bin".to_owned()),
        es::with_default_collation_for_utf8mb4("utf8mb4_bin".to_owned()),
    ]);
    let parts = SessionPlanCtx {
        expr_ctx,
        refresh_expr_ctx: None,
        client: Some(Arc::new(MockClient)),
        has_dirty_content: Some(Arc::new(|_| false)),
        advise_txn_warmup: None,
        domain_info_schema: Some(Arc::clone(&is_dyn)),
        instance_plan_cache: None,
        privilege_manager: None,
        session_manager: None,
        domain_accessor: None,
        stats_handle: None,
        eval_subquery_first_row: None,
        plan_cache_stale_read: None,
    };

    let (phys, _names) = optimize_ast_node(&parts, &mut vars, &mut node_w, &*is_dyn)
        .unwrap_or_else(|e| panic!("optimize {sql}: {e}"));

    let mut has_sel = false;
    let pm = find_physical_mem_table(&phys, &mut has_sel)
        .unwrap_or_else(|| panic!("no PhysicalMemTable in plan for {sql}"));
    let ext = pm
        .extractor
        .as_deref()
        .unwrap_or_else(|| panic!("missing extractor on PhysicalMemTable for {sql}"));

    let pruned_cols: Vec<String> = pm.columns.iter().map(|c| c.name.o.clone()).collect();
    let mut out = serde_json::Map::new();
    out.insert("top_tp".into(), json!(phys.tp()));
    out.insert("has_selection".into(), json!(has_sel));
    out.insert("pruned_cols".into(), json!(pruned_cols));
    out.insert("explain_info".into(), json!(ext.explain_info(&pm)));

    if let Some(b) = base_extractor_of(ext) {
        out.insert("skip_request".into(), json!(b.skip_request));
        let mut col_preds = BTreeMap::new();
        for (k, s) in &b.col_predicates {
            let mut vals: Vec<&String> = s.iter().collect();
            vals.sort();
            col_preds.insert(k.clone(), vals);
        }
        out.insert("col_predicates".into(), json!(col_preds));

        let mut like_pats = BTreeMap::new();
        for (k, pats) in &b.like_patterns {
            let mut cp = pats.clone();
            cp.sort();
            like_pats.insert(k.clone(), cp);
        }
        out.insert("like_patterns".into(), json!(like_pats));
    }

    let mut probes = serde_json::Map::new();
    if let Some(e) = ext.as_any().downcast_ref::<InfoSchemaTablesExtractor>() {
        let tnames = str_array(arg, "table_names");
        if !tnames.is_empty() {
            probes.insert(
                "has_table_name".into(),
                json!(
                    tnames
                        .iter()
                        .map(|n| e.has_table_name(n))
                        .collect::<Vec<_>>()
                ),
            );
        }
        let schemas = str_array(arg, "schemas");
        if !schemas.is_empty() {
            probes.insert(
                "has_table_schema".into(),
                json!(
                    schemas
                        .iter()
                        .map(|n| e.has_table_schema(n))
                        .collect::<Vec<_>>()
                ),
            );
        }
    } else if let Some(e) = ext.as_any().downcast_ref::<InfoSchemaColumnsExtractor>() {
        if arg["check_cols"].as_bool().unwrap_or(false) {
            let sample_tbl = TableInfo {
                id: 999,
                name: CIStr::new("sample"),
                columns: Some(vec![
                    Arc::new(ColumnInfo {
                        id: 1,
                        name: CIStr::new("c1"),
                        hidden: false,
                        ..ColumnInfo::default()
                    }),
                    Arc::new(ColumnInfo {
                        id: 2,
                        name: CIStr::new("_hid"),
                        hidden: true,
                        ..ColumnInfo::default()
                    }),
                    Arc::new(ColumnInfo {
                        id: 3,
                        name: CIStr::new("c2"),
                        hidden: false,
                        ..ColumnInfo::default()
                    }),
                    Arc::new(ColumnInfo {
                        id: 4,
                        name: CIStr::new("c3"),
                        hidden: false,
                        ..ColumnInfo::default()
                    }),
                    Arc::new(ColumnInfo {
                        id: 5,
                        name: CIStr::new("列1"),
                        hidden: false,
                        ..ColumnInfo::default()
                    }),
                ]),
                ..TableInfo::default()
            };
            let (cols, ords) = e.list_columns(&sample_tbl);
            let res: Vec<Value> = cols
                .into_iter()
                .zip(ords)
                .map(|(col, ord)| json!({"name": col.name.o, "ord": ord}))
                .collect();
            probes.insert("list_columns".into(), json!(res));
        }
    } else if let Some(e) = ext.as_any().downcast_ref::<InfoSchemaStatisticsExtractor>() {
        probes.insert("has_primary_key".into(), json!(e.has_primary_key()));
        let indexes = str_array(arg, "indexes");
        if !indexes.is_empty() {
            probes.insert(
                "has_index".into(),
                json!(indexes.iter().map(|n| e.has_index(n)).collect::<Vec<_>>()),
            );
        }
    } else if let Some(e) = ext.as_any().downcast_ref::<InfoSchemaPartitionsExtractor>() {
        probes.insert("has_partition_pred".into(), json!(e.has_partition_pred()));
        let parts = str_array(arg, "partitions");
        if !parts.is_empty() {
            probes.insert(
                "has_partition".into(),
                json!(parts.iter().map(|n| e.has_partition(n)).collect::<Vec<_>>()),
            );
        }
    } else if let Some(e) = ext
        .as_any()
        .downcast_ref::<InfoSchemaKeyColumnUsageExtractor>()
    {
        probes.insert("has_primary_key".into(), json!(e.has_primary_key()));
        let constrs = str_array(arg, "constrs");
        if !constrs.is_empty() {
            probes.insert(
                "has_constraint".into(),
                json!(
                    constrs
                        .iter()
                        .map(|n| e.has_constraint(n))
                        .collect::<Vec<_>>()
                ),
            );
        }
        let cdbs = str_array(arg, "constr_dbs");
        if !cdbs.is_empty() {
            probes.insert(
                "has_constraint_schema".into(),
                json!(
                    cdbs.iter()
                        .map(|n| e.has_constraint_schema(n))
                        .collect::<Vec<_>>()
                ),
            );
        }
    } else if let Some(e) = ext.as_any().downcast_ref::<InfoSchemaReferConstExtractor>() {
        let constrs = str_array(arg, "constrs");
        if !constrs.is_empty() {
            probes.insert(
                "has_constraint".into(),
                json!(
                    constrs
                        .iter()
                        .map(|n| e.has_constraint(n))
                        .collect::<Vec<_>>()
                ),
            );
        }
    } else if let Some(e) = ext
        .as_any()
        .downcast_ref::<InfoSchemaTableConstraintsExtractor>()
    {
        probes.insert("has_primary_key".into(), json!(e.has_primary_key()));
        let constrs = str_array(arg, "constrs");
        if !constrs.is_empty() {
            probes.insert(
                "has_constraint".into(),
                json!(
                    constrs
                        .iter()
                        .map(|n| e.has_constraint(n))
                        .collect::<Vec<_>>()
                ),
            );
        }
        let cdbs = str_array(arg, "constr_dbs");
        if !cdbs.is_empty() {
            probes.insert(
                "has_constraint_schema".into(),
                json!(
                    cdbs.iter()
                        .map(|n| e.has_constraint_schema(n))
                        .collect::<Vec<_>>()
                ),
            );
        }
    } else if let Some(e) = ext
        .as_any()
        .downcast_ref::<InfoSchemaCheckConstraintsExtractor>()
    {
        let constrs = str_array(arg, "constrs");
        if !constrs.is_empty() {
            probes.insert(
                "has_constraint".into(),
                json!(
                    constrs
                        .iter()
                        .map(|n| e.has_constraint(n))
                        .collect::<Vec<_>>()
                ),
            );
        }
    } else if let Some(e) = ext
        .as_any()
        .downcast_ref::<InfoSchemaTiDBCheckConstraintsExtractor>()
    {
        let constrs = str_array(arg, "constrs");
        if !constrs.is_empty() {
            probes.insert(
                "has_constraint".into(),
                json!(
                    constrs
                        .iter()
                        .map(|n| e.has_constraint(n))
                        .collect::<Vec<_>>()
                ),
            );
        }
    } else if let Some(e) = ext
        .as_any()
        .downcast_ref::<tidb_planner::core::memtable_predicate_extractor::TiKVRegionStatusExtractor>(
        )
    {
        probes.insert("tables_id".into(), json!(e.get_tables_id()));
    }

    if !probes.is_empty() {
        out.insert("probes".into(), Value::Object(probes));
    }
    Value::Object(out)
}

#[test]
fn govec_memtable_extractor() {
    let path = format!(
        "{}/tests/vectors/v8.5.8/{GO_TARGET}/memtable_extractor.jsonl.gz",
        env!("CARGO_MANIFEST_DIR")
    );
    let mut gz = flate2::read::GzDecoder::new(std::fs::File::open(&path).expect("vectors"));
    let mut text = String::new();
    gz.read_to_string(&mut text).unwrap();
    let mut lines = text.lines();
    let header: Value = serde_json::from_str(lines.next().unwrap()).unwrap();
    assert_eq!(header["domain"], "memtable_extractor");

    let mock_is = Arc::new(MockIs::new());
    let mut matched = 0usize;
    let mut fails = Vec::new();
    let mut total = 0usize;

    for line in lines {
        total += 1;
        let rec: Value = serde_json::from_str(line).unwrap();
        let op = rec["op"].as_str().unwrap();
        let arg = &rec["args"][0];
        let want = &rec["out"];
        let got = match op {
            "table_meta" => run_table_meta(&mock_is, arg),
            "extract" => run_extract(&mock_is, arg),
            other => panic!("unexpected op: {other}"),
        };
        if got == *want {
            matched += 1;
        } else {
            fails.push(format!(
                "record #{total} ({op}) args={arg}\n  want: {want}\n  got:  {got}"
            ));
        }
    }

    assert_eq!(total as u64, header["records"].as_u64().unwrap());
    eprintln!("memtable_extractor: {matched}/{total} matched (0 diff)");
    assert!(
        fails.is_empty(),
        "{} records differ:\n{}",
        fails.len(),
        fails
            .iter()
            .take(15)
            .cloned()
            .collect::<Vec<_>>()
            .join("\n")
    );
}
