//! Replays the govec `partition` vectors (tidb-rs-tracker `govec/domains/partition.go`):
//! Deep Line A3 PART1 + PART2 — partitioned table read path (`D06.4` `pkg/table/tables/partition.go`,
//! all 77 read-path functions), plan-less simple expression building (`D08.2`
//! `ParseSimpleExpr`/`ParseSimpleExprWithTableInfo`, `D09.2` `buildSimpleExpr`), and dynamic
//! partition pruning + EXPLAIN / Plan Digest (`D09.12` `partition_prune.go`,
//! `rule_partition_processor.go`), against Go TiDB v8.5.8.
//!
//! Lives in `tidb-planner` (rank 13) so `tidb_planner::register_expression_hooks()` can be
//! invoked without adding an upward dev-dependency from `tidb-infoschema` (rank 9, N0 §6).

use std::collections::{HashMap, HashSet};
use std::io::Read;
use std::sync::Arc;

use serde_json::{Value, json};
use tidb_base::Error;
use tidb_base::errors::RedactLogDisable;
use tidb_expression::expression::{column_infos_to_columns_and_names, split_cnf_items};
use tidb_expression::schema::new_schema;
use tidb_expression::simple_rewriter::{
    BuildOptions, parse_simple_expr, parse_simple_expr_with_table_info,
};
use tidb_infoschema::autoid::Allocators;
use tidb_infoschema::table::{TableRef, table_from_meta};
use tidb_infoschema::tables::partition::{
    find_partition_by_name, new_partition_expr_build_ctx, new_partition_table_with_given_sets,
};
use tidb_kv::kv::{Client, ClientSendOption, Request, Response};
use tidb_model::{DBInfo, StatePublic, TableInfo};
use tidb_parser::model::CIStr;
use tidb_parser::types::FieldType;
use tidb_parser::{ParseOptions, parse};
use tidb_planner::core::common_plans::get_explain_rows_for_plan;
use tidb_planner::core::encode::normalize_plan;
use tidb_planner::core::partition_prune::partition_pruning;
use tidb_planner::core::plan_cache_utils::InfoSchemaLookup;
use tidb_planner::core::resolve::new_node_w;
use tidb_planner::optimize::{OptimizedPlan, optimize_stmt};
use tidb_planner::planctx::PlanCtx;
use tidb_sessionctx::exprstatic as es;
use tidb_sessionctx::ranger::Range;
use tidb_sessionctx::variable::session::{GlobalVarAccessor, SessionVars};
use tidb_types::collate;
use tidb_types::datum::{self as dm, Datum};
use tidb_types::field_type_builder::new_field_type_builder;

struct MockClient;
impl Client for MockClient {
    fn send(
        &self,
        _: &tidb_kv::Context,
        _: &Request,
        _: Option<tidb_kv::kv::OptionValue>,
        _: &ClientSendOption,
    ) -> Box<dyn Response> {
        unreachable!("planner govec does not issue KV requests")
    }
    fn is_request_type_supported(&self, _req_type: i64, _sub_type: i64) -> bool {
        true
    }
}

struct NoGlobalVars;
impl GlobalVarAccessor for NoGlobalVars {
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

#[derive(Clone)]
struct MockIS {
    db: Arc<DBInfo>,
    by_name: HashMap<String, Arc<TableInfo>>,
    by_id: HashMap<i64, Arc<TableInfo>>,
    full_by_name: HashMap<String, TableRef>,
    full_by_id: HashMap<i64, TableRef>,
}

impl MockIS {
    fn new(tables: Vec<Arc<TableInfo>>) -> Self {
        let db = Arc::new(DBInfo {
            id: 1,
            name: CIStr::new("test"),
            charset: "utf8mb4".to_owned(),
            collate: "utf8mb4_bin".to_owned(),
            state: StatePublic,
            ..Default::default()
        });
        let mut by_name = HashMap::new();
        let mut by_id = HashMap::new();
        let mut full_by_name = HashMap::new();
        let mut full_by_id = HashMap::new();
        for mut tbl in tables {
            let t = Arc::make_mut(&mut tbl);
            t.dbid = 1;
            let tbl = Arc::new(t.clone());
            let name_l = tbl.name.l.clone();
            let id = tbl.id;
            if let Ok(full) = table_from_meta(Allocators::default(), Arc::clone(&tbl)) {
                full_by_name.insert(name_l.clone(), Arc::clone(&full));
                full_by_id.insert(id, full);
            }
            by_name.insert(name_l, Arc::clone(&tbl));
            by_id.insert(id, tbl);
        }
        Self {
            db,
            by_name,
            by_id,
            full_by_name,
            full_by_id,
        }
    }
}

impl tidb_sessionctx::context::DomainAccessor for MockIS {
    fn latest_schema_version(&self) -> Option<i64> {
        Some(1)
    }
    fn latest_table_by_id_resident(&self, id: i64) -> tidb_sessionctx::context::LatestTableLookup {
        match self.by_id.get(&id) {
            Some(t) => tidb_sessionctx::context::LatestTableLookup::Found(Arc::clone(t)),
            None => tidb_sessionctx::context::LatestTableLookup::NotFound,
        }
    }
    fn latest_table_by_name_resident(
        &self,
        db: &CIStr,
        tbl: &CIStr,
    ) -> tidb_sessionctx::context::LatestTableByNameLookup {
        if db.l != "test" {
            return tidb_sessionctx::context::LatestTableByNameLookup::NotFound;
        }
        match self.by_name.get(&tbl.l) {
            Some(t) => tidb_sessionctx::context::LatestTableByNameLookup::Found(Arc::clone(t)),
            None => tidb_sessionctx::context::LatestTableByNameLookup::NotFound,
        }
    }
}

impl InfoSchemaLookup for MockIS {
    fn schema_by_id(&self, id: i64) -> Option<Arc<DBInfo>> {
        (id == 1).then(|| Arc::clone(&self.db))
    }
    fn table_by_name(&self, schema: &CIStr, table: &CIStr) -> Result<Arc<TableInfo>, Error> {
        if schema.l == "test"
            && let Some(t) = self.by_name.get(&table.l)
        {
            return Ok(Arc::clone(t));
        }
        Err(tidb_base::errors::new(format!(
            "table {}.{} not found",
            schema.o, table.o
        )))
    }
    fn table_by_id(&self, id: i64) -> Result<Option<Arc<TableInfo>>, Error> {
        Ok(self.by_id.get(&id).cloned())
    }
    fn full_table_by_name(&self, schema: &CIStr, table: &CIStr) -> Result<Option<TableRef>, Error> {
        if schema.l == "test" {
            Ok(self.full_by_name.get(&table.l).cloned())
        } else {
            Ok(None)
        }
    }
    fn full_table_by_id(&self, id: i64) -> Result<Option<TableRef>, Error> {
        Ok(self.full_by_id.get(&id).cloned())
    }
    fn schema_name_by_id(&self, id: i64) -> Option<CIStr> {
        (id == 1).then(|| CIStr::new("test"))
    }
    fn schema_meta_version(&self) -> i64 {
        1
    }
    fn snapshot(&self) -> Arc<dyn InfoSchemaLookup> {
        Arc::new(self.clone())
    }
}

fn new_prune_vars() -> SessionVars {
    collate::set_new_collation_enabled_for_test(true);
    let mut vars = SessionVars::new(Box::new(NoGlobalVars));
    vars.current_db = "test".to_owned();
    vars.cost_model_version = 2;
    vars.state
        .isolation_read_engines
        .insert(tidb_base::kv::TiKV);
    vars.state.partition_prune_mode = "dynamic".to_owned();
    vars.skip_missing_partition_stats = true;
    vars.stmt_ctx_mut().use_dynamic_prune_mode = true;
    vars.state
        .plan_id
        .0
        .store(0, std::sync::atomic::Ordering::SeqCst);
    vars.state
        .plan_column_id
        .0
        .store(0, std::sync::atomic::Ordering::SeqCst);
    vars
}

const GO_TARGET: &str = if cfg!(target_arch = "x86_64") {
    "amd64"
} else if cfg!(target_arch = "aarch64") {
    "arm64"
} else {
    "unsupported"
};

fn vectors() -> String {
    format!(
        "{}/tests/vectors/v8.5.8/{GO_TARGET}/partition.jsonl.gz",
        env!("CARGO_MANIFEST_DIR")
    )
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

fn gs(b: &[u8]) -> Value {
    match std::str::from_utf8(b) {
        Ok(s) => json!(s),
        Err(_) => json!({ "hex": hex(b) }),
    }
}

fn ungs(v: &Value) -> Vec<u8> {
    match v {
        Value::String(s) => s.as_bytes().to_vec(),
        Value::Object(m) => unhex(m["hex"].as_str().unwrap()),
        _ => panic!("not a GoString: {v}"),
    }
}

fn err_str(e: Option<&Error>) -> Value {
    match e {
        None => Value::Null,
        Some(err) => gs(&err.error()),
    }
}

fn datum_in(v: &Value) -> Datum {
    let p = v.as_array().unwrap();
    let k = p[0].as_u64().unwrap() as u8;
    let mut d = Datum::default();
    match k {
        dm::KindNull => d.set_null(),
        dm::KindInt64 => d.set_int64(p[1].as_i64().unwrap()),
        dm::KindUint64 => d.set_uint64(p[1].as_u64().unwrap()),
        dm::KindMinNotNull => return dm::min_not_null_datum(),
        dm::KindMaxValue => return dm::max_value_datum(),
        dm::KindString => d.set_string(ungs(&p[1]), p[2].as_str().unwrap().to_owned()),
        _ => panic!("datum_in: unsupported kind {k}"),
    }
    d
}

fn ft_in(v: &Value) -> FieldType {
    let p = v.as_array().unwrap();
    let mut ft = new_field_type_builder()
        .set_type(p[0].as_u64().unwrap() as u8)
        .set_flag(p[1].as_u64().unwrap() as usize)
        .set_flen(p[2].as_i64().unwrap() as isize)
        .set_decimal(p[3].as_i64().unwrap() as isize)
        .set_charset(p[4].as_str().unwrap())
        .set_collate(p[5].as_str().unwrap())
        .build_p();
    if !p[6].is_null() {
        ft.set_elems(Some(p[6].as_array().unwrap().iter().map(ungs).collect()));
    }
    ft
}

fn tbl_in(v: &Value) -> Arc<TableInfo> {
    let mut t = TableInfo::default();
    t.unmarshal_json(v.as_str().unwrap().as_bytes()).unwrap();
    Arc::new(t)
}

fn exec(op: &str, args: &[Value]) -> Value {
    match op {
        "part_meta" => {
            let meta = tbl_in(&args[0]);
            let find_names: Vec<String> = args[1]
                .as_array()
                .unwrap()
                .iter()
                .map(|v| v.as_str().unwrap().to_owned())
                .collect();
            let tbl = match table_from_meta(Allocators::default(), Arc::clone(&meta)) {
                Ok(t) => t,
                Err(err) => return json!({ "err": err_str(Some(&err)) }),
            };
            let Some(pt) = tbl.get_partitioned_table() else {
                return json!({ "partitioned": false });
            };
            let mut all_pids = pt.get_all_partition_ids();
            all_pids.sort();
            let mut part_phys = Vec::with_capacity(all_pids.len());
            for &pid in &all_pids {
                let p = pt.get_partition(pid).unwrap();
                part_phys.push(p.get_physical_id());
            }
            let col_names: Vec<String> = pt
                .get_partition_column_names()
                .into_iter()
                .map(|c| c.o)
                .collect();
            let pe = match pt.partition_expr() {
                Ok(p) => p,
                Err(err) => return json!({ "err": err_str(Some(&err)) }),
            };
            let mut has_orig_expr = false;
            let mut has_expr = false;
            let mut upper_bounds_len = 0usize;
            let mut col_offsets: Option<Vec<usize>> = None;
            let mut range_max_val = false;
            let mut range_unsigned = false;
            let mut range_cols_len = 0usize;
            let mut key_cols_len = 0usize;
            let mut list_default_idx = -1isize;
            let mut list_col_has_default: Option<Vec<bool>> = None;
            if let Some(pe) = pe {
                has_orig_expr = pe.orig_expr.is_some();
                has_expr = pe.expr.is_some();
                upper_bounds_len = pe.upper_bounds.len();
                if !pe.column_offset.is_empty() {
                    col_offsets = Some(pe.column_offset.clone());
                }
                if let Some(frp) = &pe.for_range_pruning {
                    range_max_val = frp.max_value;
                    range_unsigned = frp.unsigned;
                }
                if let Some(frcp) = &pe.for_range_columns_pruning {
                    range_cols_len = frcp.less_than.len();
                }
                if let Some(fkp) = &pe.for_key_pruning {
                    key_cols_len = fkp.key_part_cols.len();
                    let bctx = new_partition_expr_build_ctx();
                    let col_refs: Vec<&_> =
                        meta.cols().into_iter().flatten().map(Arc::as_ref).collect();
                    if let Ok((cols, _)) = column_infos_to_columns_and_names(
                        &bctx,
                        &CIStr::new(""),
                        &meta.name,
                        &col_refs,
                        &meta,
                    ) {
                        let (kcols, klens) = pe.get_part_columns_for_key_partition(&cols);
                        assert_eq!(kcols.len(), klens.len());
                    }
                }
                if let Some(flp) = &pe.for_list_pruning {
                    let cloned = flp.clone();
                    list_default_idx = cloned.get_default_idx();
                    if !cloned.col_prunes.is_empty() {
                        list_col_has_default = Some(
                            cloned
                                .col_prunes
                                .iter()
                                .map(|cp| cp.has_default())
                                .collect(),
                        );
                    }
                }
            }
            let mut find_res = Vec::with_capacity(find_names.len());
            for nm in &find_names {
                match find_partition_by_name(&meta, nm) {
                    Ok(pid) => find_res.push(json!({ "id": pid })),
                    Err(err) => find_res.push(json!({ "err": err_str(Some(&err)) })),
                }
            }
            let phys_id = tbl.as_physical_table().unwrap().get_physical_id();
            json!({
                "physId": phys_id,
                "allPids": all_pids,
                "partPhysIds": part_phys,
                "colIds": pt.get_partition_column_ids(),
                "colNames": col_names,
                "hasOrigExpr": has_orig_expr,
                "hasExpr": has_expr,
                "upperBoundsLen": upper_bounds_len,
                "colOffsets": col_offsets,
                "rangeMaxVal": range_max_val,
                "rangeUnsigned": range_unsigned,
                "rangeColsLen": range_cols_len,
                "keyColsLen": key_cols_len,
                "listDefaultIdx": list_default_idx,
                "listColHasDefault": list_col_has_default,
                "findByName": find_res,
            })
        }

        "locate_row" => {
            let meta = tbl_in(&args[0]);
            let row: Vec<Datum> = args[1].as_array().unwrap().iter().map(datum_in).collect();
            let given_pids: Option<Vec<i64>> = if args[2].is_null() {
                None
            } else {
                Some(
                    args[2]
                        .as_array()
                        .unwrap()
                        .iter()
                        .map(|v| v.as_i64().unwrap())
                        .collect(),
                )
            };
            let tbl = match table_from_meta(Allocators::default(), meta) {
                Ok(t) => t,
                Err(err) => return json!({ "err": err_str(Some(&err)) }),
            };
            let pt = tbl.get_partitioned_table().unwrap();
            let bctx = new_partition_expr_build_ctx();
            let ectx = bctx.get_eval_ctx();
            let (idx, idx_err) = match pt.get_partition_idx_by_row(ectx.as_ref(), &row) {
                Ok(i) => (i, None),
                Err(e) => (-1, Some(e)),
            };
            let p_res = pt.get_partition_by_row(ectx.as_ref(), &row);
            let mut m = serde_json::Map::new();
            m.insert("idx".into(), json!(idx));
            m.insert("idxErr".into(), err_str(idx_err.as_ref()));
            match p_res {
                Ok(p) => {
                    m.insert("pid".into(), json!(p.get_physical_id()));
                    m.insert("pidErr".into(), Value::Null);
                }
                Err(e) => {
                    m.insert("pidErr".into(), err_str(Some(&e)));
                }
            }
            if let Some(gpids) = given_pids {
                let set: HashSet<i64> = gpids.into_iter().collect();
                let gs_tbl = new_partition_table_with_given_sets(Arc::clone(&tbl), set);
                let gs_pt = gs_tbl.get_partitioned_table().unwrap();
                let mut g_all = gs_pt.get_all_partition_ids();
                g_all.sort();
                m.insert("givenAll".into(), json!(g_all));
                match gs_pt.get_partition_by_row(ectx.as_ref(), &row) {
                    Ok(gp) => {
                        m.insert("givenPid".into(), json!(gp.get_physical_id()));
                        m.insert("givenErr".into(), Value::Null);
                    }
                    Err(e) => {
                        m.insert("givenErr".into(), err_str(Some(&e)));
                    }
                }
            }
            Value::Object(m)
        }

        "range_compare" => {
            let meta = tbl_in(&args[0]);
            let vals: Vec<i64> = args[1]
                .as_array()
                .unwrap()
                .iter()
                .map(|v| v.as_i64().unwrap())
                .collect();
            let tbl = table_from_meta(Allocators::default(), meta).unwrap();
            let pe = tbl
                .get_partitioned_table()
                .unwrap()
                .partition_expr()
                .unwrap()
                .unwrap();
            let frp = pe.for_range_pruning.as_ref().unwrap();
            let matrix: Vec<Vec<i32>> = (0..frp.less_than.len())
                .map(|i| {
                    vals.iter()
                        .map(|&v| frp.compare(i, v, frp.unsigned))
                        .collect()
                })
                .collect();
            json!({
                "matrix": matrix,
                "unsigned": frp.unsigned,
                "maxVal": frp.max_value,
            })
        }

        "list_range" => {
            let meta = tbl_in(&args[0]);
            let low = datum_in(&args[1]);
            let high = datum_in(&args[2]);
            let low_excl = args[3].as_bool().unwrap();
            let high_excl = args[4].as_bool().unwrap();
            let tbl = table_from_meta(Allocators::default(), meta).unwrap();
            let pe = tbl
                .get_partitioned_table()
                .unwrap()
                .partition_expr()
                .unwrap()
                .unwrap();
            let bctx = new_partition_expr_build_ctx();
            let ectx = bctx.get_eval_ctx();
            let r = Range {
                low_val: vec![low],
                high_val: vec![high],
                low_exclude: low_excl,
                high_exclude: high_excl,
                ..Default::default()
            };
            match pe
                .for_list_pruning
                .as_ref()
                .unwrap()
                .locate_partition_by_range(ectx.as_ref(), &r)
            {
                Ok(got) => {
                    let mut idxs: Vec<isize> = got.into_iter().collect();
                    idxs.sort();
                    json!({ "idxs": idxs })
                }
                Err(err) => json!({ "err": err_str(Some(&err)) }),
            }
        }

        "list_col_ranges" => {
            let meta = tbl_in(&args[0]);
            let col_idx = args[1].as_u64().unwrap() as usize;
            let low = datum_in(&args[2]);
            let high = datum_in(&args[3]);
            let low_excl = args[4].as_bool().unwrap();
            let high_excl = args[5].as_bool().unwrap();
            let max_idx = args[6].as_i64().unwrap() as isize;
            let tbl = table_from_meta(Allocators::default(), meta).unwrap();
            let pe = tbl
                .get_partitioned_table()
                .unwrap()
                .partition_expr()
                .unwrap()
                .unwrap();
            let bctx = new_partition_expr_build_ctx();
            let ectx = bctx.get_eval_ctx();
            let r = Range {
                low_val: vec![low],
                high_val: vec![high],
                low_exclude: low_excl,
                high_exclude: high_excl,
                ..Default::default()
            };
            let cp = &pe.for_list_pruning.as_ref().unwrap().col_prunes[col_idx];
            match cp.locate_ranges(&ectx.type_ctx(), &ectx.err_ctx(), &r, max_idx) {
                Ok(locs) => {
                    let out: Vec<Vec<Value>> = locs
                        .into_iter()
                        .map(|loc| {
                            loc.0
                                .into_iter()
                                .map(|pg| json!({ "p": pg.part_idx, "g": pg.group_idxs }))
                                .collect()
                        })
                        .collect();
                    json!({ "locs": out })
                }
                Err(err) => json!({ "err": err_str(Some(&err)) }),
            }
        }

        "parse_simple" => {
            let meta = if args[0].is_null() {
                None
            } else {
                Some(tbl_in(&args[0]))
            };
            let expr_str = args[1].as_str().unwrap();
            let cast_ft = if args[2].is_null() {
                None
            } else {
                Some(ft_in(&args[2]))
            };
            let use_with_table_info = args[3].as_bool().unwrap();
            let ctx = new_partition_expr_build_ctx();
            let res = if use_with_table_info {
                parse_simple_expr_with_table_info(&ctx, expr_str, meta.as_deref().unwrap())
            } else {
                let mut opts = match meta.as_deref() {
                    Some(m) => BuildOptions::with_table_info("test", m),
                    None => BuildOptions::default(),
                };
                if let Some(ft) = cast_ft.as_ref() {
                    opts = opts.with_cast_expr_to(ft);
                }
                parse_simple_expr(&ctx, expr_str, &opts)
            };
            match res {
                Ok(e) => {
                    let ectx = ctx.get_eval_ctx();
                    let ft = e.get_type(ectx.as_ref());
                    json!({
                        "s": gs(&e.string_with_ctx(ectx.as_ref(), RedactLogDisable)),
                        "tp": ft.get_type(),
                    })
                }
                Err(err) => json!({ "err": err_str(Some(&err)) }),
            }
        }

        "prune_direct" => {
            let meta = tbl_in(&args[0]);
            let where_expr = args[1].as_str().unwrap();
            let part_names: Vec<CIStr> = args[2]
                .as_array()
                .map(|a| a.iter().map(|v| CIStr::new(v.as_str().unwrap())).collect())
                .unwrap_or_default();
            let tbl = match table_from_meta(Allocators::default(), Arc::clone(&meta)) {
                Ok(t) => t,
                Err(err) => return json!({ "err": err_str(Some(&err)) }),
            };
            let pt = tbl
                .get_partitioned_table()
                .expect("prune_direct: table is not partitioned");
            let mut vars = new_prune_vars();
            let expr_ctx = es::new_expr_context(vec![]);
            let mut ctx = PlanCtx::new(&mut vars, expr_ctx);
            ctx.client = Some(Arc::new(MockClient));
            let col_infos: Vec<_> = meta.cols().into_iter().flatten().map(Arc::as_ref).collect();
            let bctx: Arc<dyn tidb_sessionctx::exprctx::BuildContext> =
                Arc::clone(&ctx.expr_ctx) as _;
            let (cols, raw_names) = match column_infos_to_columns_and_names(
                &bctx,
                &CIStr::new("test"),
                &meta.name,
                &col_infos,
                &meta,
            ) {
                Ok(v) => v,
                Err(err) => return json!({ "err": err_str(Some(&err)) }),
            };
            let names: Vec<Arc<tidb_types::field_name::FieldName>> =
                raw_names.into_iter().map(Arc::new).collect();
            let conds = if where_expr.is_empty() {
                Vec::new()
            } else {
                let schema = new_schema(cols.clone());
                let opts = BuildOptions::with_input_schema_and_names(
                    Some(&schema),
                    Some(&names),
                    Some(&meta),
                );
                match parse_simple_expr(&bctx, where_expr, &opts) {
                    Ok(e) => split_cnf_items(&e),
                    Err(err) => return json!({ "err": err_str(Some(&err)) }),
                }
            };
            match partition_pruning(&ctx, pt, &conds, &part_names, &cols, &names) {
                Ok(used) => json!({ "used": used }),
                Err(err) => json!({ "err": err_str(Some(&err)) }),
            }
        }

        "prune_explain" => {
            let tbl_infos: Vec<Arc<TableInfo>> =
                args[0].as_array().unwrap().iter().map(tbl_in).collect();
            let sql = args[1].as_str().unwrap();
            let is = Arc::new(MockIS::new(tbl_infos));
            let mut vars = new_prune_vars();
            let expr_ctx = es::new_expr_context(vec![]);
            let mut ctx = PlanCtx::new(&mut vars, expr_ctx);
            ctx.client = Some(Arc::new(MockClient));
            ctx.domain_accessor = Some(Arc::clone(&is) as _);
            ctx.has_dirty_content = Some(Arc::new(|_| false));
            ctx.domain_info_schema = Some(Arc::clone(&is) as Arc<dyn InfoSchemaLookup>);

            let mut stmts = match parse(sql, &ParseOptions::default()) {
                Ok(res) => res.stmts,
                Err(err) => {
                    return json!({
                        "err": gs(err.to_string().as_bytes()),
                        "code": 1064,
                    });
                }
            };
            let mut node = new_node_w(&mut stmts[0]);
            let (_, pp_res) = tidb_planner::core::preprocess::preprocess(
                ctx.vars,
                &mut node,
                vec![tidb_planner::core::preprocess::with_preprocessor_return(
                    tidb_planner::core::preprocess::PreprocessorReturn {
                        info_schema: Some(tidb_planner::core::preprocess::InfoSchemaHandle(
                            Arc::clone(&is) as Arc<dyn InfoSchemaLookup>,
                        )),
                        ..Default::default()
                    },
                )],
            );
            if let Err(err) = pp_res {
                return json!({
                    "err": gs(err.to_string().as_bytes()),
                    "code": err.code(),
                });
            }
            let plan = match optimize_stmt(&mut ctx, &mut node, is.as_ref(), Some(is.as_ref())) {
                Ok((OptimizedPlan::Physical(p), _)) => p,
                Ok(_) => panic!("prune_explain: expected Physical plan for {sql}"),
                Err(err) => {
                    return json!({
                        "err": gs(err.to_string().as_bytes()),
                        "code": err.code(),
                    });
                }
            };
            let rows = get_explain_rows_for_plan(&ctx, Some(Arc::clone(&plan)));
            let rows_out: Vec<Vec<Value>> = rows
                .into_iter()
                .map(|r| r.into_iter().map(|c| gs(c.as_bytes())).collect())
                .collect();
            let (norm, digest) = normalize_plan(&ctx, &plan);
            json!({
                "rows": rows_out,
                "norm": gs(norm.as_bytes()),
                "digest": digest.string(),
            })
        }

        "partidx_check" => {
            let meta = tbl_in(&args[0]);
            let pre_expr_str = args[1].as_str().unwrap();
            let filter_strs: Vec<&str> = args[2]
                .as_array()
                .unwrap()
                .iter()
                .map(|v| v.as_str().unwrap())
                .collect();
            let mut vars = new_prune_vars();
            let expr_ctx = es::new_expr_context(vec![]);
            let ctx = PlanCtx::new(&mut vars, expr_ctx);
            let col_infos: Vec<_> = meta.cols().into_iter().flatten().map(Arc::as_ref).collect();
            let bctx: Arc<dyn tidb_sessionctx::exprctx::BuildContext> =
                Arc::clone(&ctx.expr_ctx) as _;
            let (cols, raw_names) = column_infos_to_columns_and_names(
                &bctx,
                &CIStr::new("test"),
                &meta.name,
                &col_infos,
                &meta,
            )
            .expect("partidx_check: ColumnInfos2ColumnsAndNames");
            let names: Vec<Arc<tidb_types::field_name::FieldName>> =
                raw_names.into_iter().map(Arc::new).collect();
            let schema = new_schema(cols);
            let opts =
                BuildOptions::with_input_schema_and_names(Some(&schema), Some(&names), Some(&meta));
            let pre_preds = if pre_expr_str.is_empty() {
                Vec::new()
            } else {
                let e = parse_simple_expr(&bctx, pre_expr_str, &opts)
                    .expect("partidx_check: parse pre expr");
                split_cnf_items(&e)
            };
            let mut filters = Vec::new();
            for fs in filter_strs {
                let e =
                    parse_simple_expr(&bctx, fs, &opts).expect("partidx_check: parse filter expr");
                for c in split_cnf_items(&e) {
                    let pushed = tidb_expression::util::push_down_not(ctx.expr_ctx.as_ref(), &c)
                        .unwrap_or(c);
                    let norm = tidb_expression::util::eliminate_no_precision_loss_cast(
                        ctx.expr_ctx.as_ref(),
                        &pushed,
                    )
                    .unwrap_or(pushed);
                    filters.push(norm);
                }
            }
            json!({
                "check": tidb_planner::core::partidx::check_constraints(&ctx, &pre_preds, &filters),
                "always": tidb_planner::core::partidx::always_meet_constraints(&ctx, &pre_preds, &filters),
            })
        }

        other => panic!("unknown op {other}"),
    }
}

fn check_equal(op: &str, got: &Value, want: &Value) -> bool {
    if got == want {
        return true;
    }
    // Parser error text (code 1064) differs between Go and Rust parsers (D06.4 spec §4).
    if op == "parse_simple"
        && let (Some(ge), Some(we)) = (
            got.get("err").and_then(Value::as_str),
            want.get("err").and_then(Value::as_str),
        )
        && ge.starts_with("[parser:1064]")
        && (we.starts_with("[parser:1064]") || we.contains("near \""))
    {
        return true;
    }
    false
}

#[test]
fn govec_partition() {
    tidb_planner::register_expression_hooks();
    let path = vectors();
    let f = std::fs::File::open(&path).unwrap_or_else(|e| panic!("open {path}: {e}"));
    let mut dec = flate2::read::GzDecoder::new(f);
    let mut text = String::new();
    dec.read_to_string(&mut text).unwrap();

    let mut lines = text.lines();
    let header: Value = serde_json::from_str(lines.next().unwrap()).unwrap();
    assert_eq!(header["domain"], "partition");

    let mut total = 0usize;
    let mut diffs = Vec::new();
    for (idx, line) in lines.enumerate() {
        if line.is_empty() {
            continue;
        }
        let rec: Value = serde_json::from_str(line).unwrap();
        assert!(
            rec["err"].is_null(),
            "record #{idx} ({}) had generator error: {}",
            rec["op"],
            rec["err"]
        );
        let op = rec["op"].as_str().unwrap();
        let args = rec["args"].as_array().unwrap();
        let want = &rec["out"];
        let got = exec(op, args);
        total += 1;
        if !check_equal(op, &got, want) && diffs.len() < 20 {
            diffs.push(format!(
                "record #{idx} ({op}, src={}):\n  want: {want}\n  got:  {got}",
                rec["src"]
            ));
        }
    }
    assert!(total > 0, "no vectors replayed");
    assert!(
        diffs.is_empty(),
        "govec_partition: {} diff(s) out of {total} records:\n{}",
        diffs.len(),
        diffs.join("\n")
    );
}
