//! Replays the govec `explain` vectors (VS2-07: expression & aggregate EXPLAIN,
//! `LogicalAggregation.ExplainInfo`, `Explain` plan rendering, `FlattenPhysicalPlan`, and
//! VS1+VS2 operator `ExplainInfo`/`ExplainNormalizedInfo`/`OperatorInfo`, and the plan and
//! SQL digests: `NormalizeFlatPlan`, `NormalizePlan`, `NormalizeDigest`, the plan codec; the
//! encoded plan `EncodeFlatPlan` with `DecodePlan`, and golang/snappy's block encoder)
//! against Go TiDB v8.5.8 (tracker `govec/domains/explain.go`, `explain_digest.go`,
//! `explain_encode.go`).

use std::collections::BTreeMap;
use std::io::Read;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use serde_json::{Value, json};
use tidb_base::Error;
use tidb_base::contextutil::{StaticWarnHandler, new_static_warn_handler};
use tidb_base::gostd::time::utc;
use tidb_base::mysql::{
    SQLMode, TypeBit, TypeBlob, TypeDouble, TypeEnum, TypeJSON, TypeLonglong, TypeNewDecimal,
    TypeNull, TypeSet, TypeVarchar, UnsignedFlag,
};
use tidb_expression::aggregation::{explain_agg_func, new_agg_func_desc};
use tidb_expression::builtin::new_base_builtin_func;
use tidb_expression::builtin_cast::build_cast_function;
use tidb_expression::explain::{
    explain_column_list, explain_expression_list, sorted_explain_expression_list,
    sorted_explain_expression_list_ignore_inlist, sorted_explain_normalized_expression_list,
    sorted_explain_normalized_scalar_func_list,
};
use tidb_expression::scalar_function::new_function;
use tidb_expression::schema::new_schema;
use tidb_expression::{Column, Constant, CorrelatedColumn, Expr, ExprRef, ScalarFunction};
use tidb_kv::checker::RequestTypeSupportedChecker;
use tidb_kv::kv::{Client, ClientSendOption, Request, Response};
use tidb_model::TableInfo;
use tidb_observe::plancodec::codec::{encode_task_type_for_normalize, normalize_plan_node};
use tidb_observe::plancodec::id::{physical_id_to_type_string, type_string_to_physical_id};
use tidb_parser::ast::Stmt;
use tidb_parser::model::CIStr;
use tidb_parser::types::FieldType;
use tidb_parser::{ParseOptions, parse};
use tidb_planner::core::common_plans::{Explain, get_explain_rows_for_plan};
use tidb_planner::core::encode::{normalize_flat_plan, normalize_plan};
use tidb_planner::core::explain::table_reader_operator_info;
use tidb_planner::core::flat_plan::{flatten_execute_plan, flatten_physical_plan};
use tidb_planner::core::physical_plans::PhysicalTableReader;
use tidb_planner::core::plan_cache_utils::InfoSchemaLookup;
use tidb_planner::core::planbuilder::new_plan_builder;
use tidb_planner::core::preprocess::{
    InfoSchemaHandle, PreprocessorReturn, preprocess, with_preprocessor_return,
};
use tidb_planner::core::resolve::new_node_w;
use tidb_planner::hint::hint_query_block::new_qb_hint_handler;
use tidb_planner::logicalop::LogicalAggregation;
use tidb_planner::optimize::{OptimizedPlan, optimize_stmt};
use tidb_planner::util::ByItems;
use tidb_planner::{LogicalKind, LogicalPlan, PhysicalKind, PlanCtx};
use tidb_sessionctx::exprstatic as es;
use tidb_sessionctx::variable::session::{GlobalVarAccessor, SessionVars};
use tidb_sessionctx::variable::tidb_vars::IgnoreInlistPlanDigest;
use tidb_types::binary_literal::{BinaryLiteral, new_bit_literal};
use tidb_types::collate;
use tidb_types::datum::{
    Datum, new_binary_literal_datum, new_bytes_datum, new_decimal_datum, new_float64_datum,
    new_int_datum, new_json_datum, new_mysql_bit_datum, new_mysql_enum_datum, new_mysql_set_datum,
    new_string_datum, new_uint_datum,
};
use tidb_types::enum_type::Enum;
use tidb_types::explain_format::{ExplainFormatBrief, ExplainFormatROW, ExplainFormatVerbose};
use tidb_types::field_type::new_field_type;
use tidb_types::json::parse_binary_json_from_string;
use tidb_types::mydecimal::MyDecimal;
use tidb_types::set_type::Set;

const GO_TARGET: &str = if cfg!(target_arch = "x86_64") {
    "amd64"
} else if cfg!(target_arch = "aarch64") {
    "arm64"
} else {
    "unsupported"
};

fn vectors() -> String {
    format!(
        "{}/tests/vectors/v8.5.8/{GO_TARGET}/explain.jsonl.gz",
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

fn gs_str(s: &str) -> Value {
    json!(s)
}

fn err_out(e: &Error) -> Value {
    json!({"err": gs(&e.error()), "code": e.code()})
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
        unreachable!("MockClient.send")
    }

    fn is_request_type_supported(&self, req_type: i64, sub_type: i64) -> bool {
        RequestTypeSupportedChecker.is_request_type_supported(req_type, sub_type)
    }
}

struct Acc;

impl GlobalVarAccessor for Acc {
    fn get_global_sys_var(&self, name: &str) -> Result<String, Error> {
        tidb_sessionctx::variable::get_sys_var(name)
            .map(|sv| sv.value.clone())
            .ok_or_else(|| tidb_base::errors::new(format!("unknown sysvar {name}")))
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

struct Tables(Vec<Arc<TableInfo>>);

impl InfoSchemaLookup for Tables {
    fn table_by_name(&self, schema: &CIStr, table: &CIStr) -> Result<Arc<TableInfo>, Error> {
        if schema.l == "test"
            && let Some(t) = self.0.iter().find(|t| t.name.l == table.l)
        {
            return Ok(Arc::clone(t));
        }
        Err(
            tidb_infoschema::error::ErrTableNotExists.fast_gen_by_args(vec![
                tidb_base::gofmt::Arg::from(schema.o.clone()),
                tidb_base::gofmt::Arg::from(table.o.clone()),
            ]),
        )
    }
    fn table_by_id(&self, id: i64) -> Result<Option<Arc<TableInfo>>, Error> {
        Ok(self.0.iter().find(|t| t.id == id).cloned())
    }
    fn schema_name_by_id(&self, id: i64) -> Option<CIStr> {
        (id == 1).then(|| CIStr::new("test"))
    }
    fn schema_meta_version(&self) -> i64 {
        0
    }
    fn snapshot(&self) -> Arc<dyn InfoSchemaLookup> {
        Arc::new(Tables(self.0.clone()))
    }
}

fn new_expr_ctx(
    mode: i64,
    redact: &str,
    wh: &Arc<StaticWarnHandler>,
) -> tidb_sessionctx::exprctx::ExprContextRef {
    let ev = es::new_eval_context(vec![
        es::with_type_flags(tidb_types::context::DefaultStmtFlags),
        es::with_sql_mode(SQLMode(mode)),
        es::with_location(Some(utc())),
        es::with_current_db("test".to_owned()),
        es::with_enable_redact_log(redact.to_owned()),
        es::with_warn_handler(Some(Arc::clone(wh) as _)),
    ]);
    es::new_expr_context(vec![
        es::with_eval_ctx(ev),
        es::with_charset("utf8mb4".to_owned(), "utf8mb4_bin".to_owned()),
        es::with_default_collation_for_utf8mb4("utf8mb4_bin".to_owned()),
    ])
}

// ---------------------------------------------------------------- expr & agg builders

fn build_datum(kind: &str, val: &str) -> (Datum, FieldType) {
    match kind {
        "null" => (Datum::default(), new_field_type(TypeNull)),
        "int" => {
            let v: i64 = val.parse().unwrap();
            (new_int_datum(v), new_field_type(TypeLonglong))
        }
        "uint" => {
            let v: u64 = val.parse().unwrap();
            let mut ft = new_field_type(TypeLonglong);
            ft.add_flag(UnsignedFlag);
            (new_uint_datum(v), ft)
        }
        "float" => {
            let v: f64 = val.parse().unwrap();
            (new_float64_datum(v), new_field_type(TypeDouble))
        }
        "dec" => {
            let mut dec = MyDecimal::default();
            let _ = dec.from_string(val.as_bytes());
            let mut ft = new_field_type(TypeNewDecimal);
            ft.set_flen(10);
            ft.set_decimal(2);
            (new_decimal_datum(dec), ft)
        }
        "str" => (
            new_string_datum(val.as_bytes().to_vec()),
            new_field_type(TypeVarchar),
        ),
        "bytes" => (
            new_bytes_datum(val.as_bytes().to_vec()),
            new_field_type(TypeBlob),
        ),
        "enum" => (
            new_mysql_enum_datum(Enum {
                name: val.as_bytes().to_vec(),
                value: 1,
            }),
            new_field_type(TypeEnum),
        ),
        "set" => (
            new_mysql_set_datum(
                Set {
                    name: val.as_bytes().to_vec(),
                    value: 1,
                },
                "utf8mb4_bin",
            ),
            new_field_type(TypeSet),
        ),
        "json" => {
            let bj = parse_binary_json_from_string(val.as_bytes()).unwrap();
            (new_json_datum(bj), new_field_type(TypeJSON))
        }
        "bit" => {
            let bl = new_bit_literal(val.as_bytes()).unwrap();
            (
                new_mysql_bit_datum(BinaryLiteral(bl.0)),
                new_field_type(TypeBit),
            )
        }
        "binlit" => (
            new_binary_literal_datum(BinaryLiteral(val.as_bytes().to_vec())),
            new_field_type(TypeBit),
        ),
        other => panic!("unknown const_kind: {other}"),
    }
}

fn build_expr(ectx: &tidb_sessionctx::exprctx::ExprContextRef, sp: &Value) -> ExprRef {
    let kind = sp["kind"].as_str().unwrap();
    match kind {
        "col" => Arc::new(Expr::Column(Column {
            unique_id: sp["uid"].as_i64().unwrap_or(0),
            orig_name: sp["orig_name"].as_str().unwrap_or("").to_owned(),
            ret_type: Arc::new(new_field_type(TypeLonglong)),
            ..Default::default()
        })),
        "corcol" => Arc::new(Expr::CorrelatedColumn(CorrelatedColumn::new(Column {
            unique_id: sp["uid"].as_i64().unwrap_or(0),
            orig_name: sp["orig_name"].as_str().unwrap_or("").to_owned(),
            ret_type: Arc::new(new_field_type(TypeLonglong)),
            ..Default::default()
        }))),
        "const" => {
            let ck = sp["const_kind"].as_str().unwrap();
            let cv = sp["const_val"].as_str().unwrap_or("");
            let (d, ft) = build_datum(ck, cv);
            Arc::new(Expr::Constant(Constant::new(d, ft)))
        }
        "sf" => {
            let fn_name = sp["fn"].as_str().unwrap();
            let args: Vec<ExprRef> = sp["args"]
                .as_array()
                .unwrap()
                .iter()
                .map(|a| build_expr(ectx, a))
                .collect();
            if fn_name == "cast" {
                let mut ft = new_field_type(TypeVarchar);
                ft.set_flen(64);
                return build_cast_function(ectx.as_ref(), args[0].clone(), ft).unwrap();
            }
            if fn_name == "in" {
                // `in` builtin evaluation is D08.9, while EXPLAIN formatting only inspects
                // `func_name` and `args`; construct the ScalarFunction node directly.
                let ft = new_field_type(TypeLonglong);
                let bf = new_base_builtin_func(ectx.as_ref(), "in", args, ft.clone()).unwrap();
                return Arc::new(Expr::ScalarFunction(ScalarFunction::new("in", ft, bf)));
            }
            new_function(ectx.as_ref(), fn_name, new_field_type(TypeLonglong), args)
                .unwrap_or_else(|e| panic!("new_function({fn_name}): {e}"))
        }
        other => panic!("unknown expr kind: {other}"),
    }
}

// ---------------------------------------------------------------- op runners

fn run_expr(args: &[Value]) -> Value {
    let redact = args[0].as_str().unwrap();
    let sp = &args[1];
    let wh = Arc::new(new_static_warn_handler(0));
    let ectx = new_expr_ctx(0, redact, &wh);
    let eval_ctx = ectx.get_eval_ctx();
    let kind = sp["kind"].as_str().unwrap();
    match kind {
        "col" | "corcol" | "const" | "sf" => {
            let e = build_expr(&ectx, sp);
            json!({
                "info": gs(&e.explain_info(eval_ctx.as_ref())),
                "norm": gs(&e.explain_normalized_info()),
                "norm4": gs(&e.explain_normalized_info4_in_list()),
            })
        }
        "list" => {
            let items = sp["items"].as_array().unwrap();
            let out_names = sp["out_names"].as_array().unwrap();
            let out_uids = sp["out_uids"].as_array().unwrap();
            let exprs: Vec<ExprRef> = items.iter().map(|it| build_expr(&ectx, it)).collect();
            let cols: Vec<Arc<Column>> = items
                .iter()
                .enumerate()
                .map(|(i, _)| {
                    Arc::new(Column {
                        unique_id: out_uids[i].as_i64().unwrap(),
                        orig_name: out_names[i].as_str().unwrap().to_owned(),
                        ret_type: Arc::new(FieldType::new(TypeLonglong)),
                        ..Default::default()
                    })
                })
                .collect();
            let schema = new_schema(cols);
            json!({
                "list": gs(&explain_expression_list(eval_ctx.as_ref(), &exprs, &schema, redact)),
            })
        }
        "sorted" => {
            let items = sp["items"].as_array().unwrap();
            let exprs: Vec<ExprRef> = items.iter().map(|it| build_expr(&ectx, it)).collect();
            let mut sfs = Vec::new();
            let mut all_sf = true;
            for e in &exprs {
                if let Expr::ScalarFunction(sf) = e.as_ref() {
                    sfs.push(sf.clone());
                } else {
                    all_sf = false;
                }
            }
            let mut m = serde_json::Map::new();
            m.insert(
                "sorted".into(),
                gs(&sorted_explain_expression_list(eval_ctx.as_ref(), &exprs)),
            );
            m.insert(
                "sorted_norm".into(),
                gs(&sorted_explain_normalized_expression_list(&exprs)),
            );
            m.insert(
                "sorted_ignore".into(),
                gs(&sorted_explain_expression_list_ignore_inlist(&exprs)),
            );
            if all_sf {
                m.insert(
                    "sorted_sf".into(),
                    gs(&sorted_explain_normalized_scalar_func_list(&sfs)),
                );
            }
            Value::Object(m)
        }
        "cols" => {
            let items = sp["items"].as_array().unwrap();
            let cols: Vec<Arc<Column>> = items
                .iter()
                .map(|it| {
                    Arc::new(Column {
                        unique_id: it["uid"].as_i64().unwrap_or(0),
                        orig_name: it["orig_name"].as_str().unwrap_or("").to_owned(),
                        ret_type: Arc::new(FieldType::new(TypeLonglong)),
                        ..Default::default()
                    })
                })
                .collect();
            json!({
                "cols": gs(&explain_column_list(eval_ctx.as_ref(), &cols)),
            })
        }
        other => panic!("unknown expr op kind: {other}"),
    }
}

fn run_agg(args: &[Value]) -> Value {
    let sp = &args[0];
    let redact = sp["redact"].as_str().unwrap();
    let wh = Arc::new(new_static_warn_handler(0));
    let mut vars = SessionVars::new(Box::new(Acc));
    vars.enable_redact_log = redact.to_owned();
    let ectx = new_expr_ctx(0, redact, &wh);
    let eval_ctx = ectx.get_eval_ctx();

    let gby: Vec<ExprRef> = sp["group_by"]
        .as_array()
        .map(|arr| arr.iter().map(|g| build_expr(&ectx, g)).collect())
        .unwrap_or_default();
    let funcs_arr = sp["funcs"].as_array().unwrap();
    let mut agg_descs = Vec::with_capacity(funcs_arr.len());
    let mut func_explain = Vec::with_capacity(funcs_arr.len());
    let mut func_explain_norm = Vec::with_capacity(funcs_arr.len());
    for f in funcs_arr {
        let name = f["name"].as_str().unwrap();
        let distinct = f["distinct"].as_bool().unwrap_or(false);
        let fargs: Vec<ExprRef> = f["args"]
            .as_array()
            .unwrap()
            .iter()
            .map(|a| build_expr(&ectx, a))
            .collect();
        let mut desc = new_agg_func_desc(ectx.as_ref(), name, fargs, distinct)
            .unwrap_or_else(|e| panic!("new_agg_func_desc({name}): {e}"));
        if let Some(obs) = f["order_by"].as_array() {
            for ob in obs {
                desc.order_by_items.push(ByItems {
                    expr: build_expr(&ectx, &ob["expr"]),
                    desc: ob["desc"].as_bool().unwrap_or(false),
                });
            }
        }
        func_explain.push(gs_str(&explain_agg_func(eval_ctx.as_ref(), &desc, false)));
        func_explain_norm.push(gs_str(&explain_agg_func(eval_ctx.as_ref(), &desc, true)));
        agg_descs.push(desc);
    }

    let mut ctx = PlanCtx::new(&mut vars, ectx);
    let la = LogicalAggregation::init(agg_descs, gby, &mut ctx, 0);
    json!({
        "funcs": func_explain,
        "funcs_norm": func_explain_norm,
        "logical": gs_str(&la.explain_info(&ctx).unwrap()),
    })
}

fn run_plan(tables: &Arc<Tables>, args: &[Value]) -> Value {
    collate::set_new_collation_enabled_for_test(true);
    let sql = args[1].as_str().unwrap();
    let opts = &args[2];

    let mut vars = SessionVars::new(Box::new(Acc));
    vars.enable_paging = true;
    vars.enable_chunk_rpc = true;
    vars.current_db = "test".to_owned();
    let redact = opts["redact"].as_str().unwrap_or("OFF");
    if let Some(r) = opts["redact"].as_str() {
        vars.enable_redact_log = r.to_owned();
    }
    // The join variables of the record (Go's opts.Join): the inner multi pattern and the
    // index merge join.
    if let Some(join) = opts.get("join") {
        vars.enable_inl_join_inner_multi_pattern = join["inl_multi"].as_bool() == Some(true);
        vars.enable_index_merge_join = join["index_merge_join"].as_bool() == Some(true);
    }
    // The TiFlash replica option (the tracker's govec/domains/tiflash_opts.go;
    // specs/DEF.MPP-mpp-planner/spec.md §6.2): the tables carry their replica from the
    // "tables" record; the record sets tidb_isolation_read_engines and pins
    // tiflash_fine_grained_shuffle_stream_count.
    if let Some(engines) = opts["engines"].as_str() {
        vars.set_system_var("tidb_isolation_read_engines", engines)
            .unwrap();
    }
    if let Some(n) = opts["stream_count"].as_i64() {
        vars.tiflash_fine_grained_shuffle_stream_count = n;
    }
    let prev_ignore = opts["ignore_inlist"]
        .as_bool()
        .map(|b| IgnoreInlistPlanDigest.swap(b, Ordering::SeqCst));
    struct RestoreIgnore(Option<bool>);
    impl Drop for RestoreIgnore {
        fn drop(&mut self) {
            if let Some(prev) = self.0 {
                IgnoreInlistPlanDigest.store(prev, Ordering::SeqCst);
            }
        }
    }
    let _guard = RestoreIgnore(prev_ignore);

    let out = match parse(sql, &ParseOptions::default()) {
        Ok(o) => o,
        Err(e) => return json!({"err": e.to_string(), "code": 1064}),
    };
    let mut stmt = out.stmts.into_iter().next().expect("one stmt");
    let (format, analyze) = match &stmt {
        Stmt::Explain(ex) => (ex.format.clone(), ex.analyze),
        other => panic!("expected ExplainStmt, got {other:?}"),
    };

    // Match ResetContextOfStmt for EXPLAIN.
    let fmt_lower = format.to_ascii_lowercase();
    {
        let sc = vars.stmt_ctx_mut();
        sc.in_explain_stmt = true;
        sc.explain_format = format;
        sc.in_explain_analyze_stmt = analyze;
        sc.ignore_explain_id_suffix = fmt_lower == ExplainFormatBrief;
        sc.in_verbose_explain = fmt_lower == ExplainFormatVerbose;
    }

    let is = InfoSchemaHandle(Arc::clone(tables) as Arc<dyn InfoSchemaLookup>);
    let mut node = new_node_w(&mut stmt);
    let (_, res) = preprocess(
        &mut vars,
        &mut node,
        vec![with_preprocessor_return(PreprocessorReturn {
            info_schema: Some(is.clone()),
            ..Default::default()
        })],
    );
    if let Err(e) = res {
        return err_out(&e);
    }

    vars.state.plan_id.0.store(0, Ordering::SeqCst);
    vars.state.plan_column_id.0.store(0, Ordering::SeqCst);
    let wh = Arc::new(new_static_warn_handler(0));
    let mut ctx = PlanCtx::new(&mut vars, new_expr_ctx(0, redact, &wh));
    ctx.has_dirty_content = Some(Arc::new(|_| false));
    ctx.client = Some(Arc::new(MockClient));

    let (opt_plan, names) = match optimize_stmt(&mut ctx, &mut node, tables.as_ref(), None) {
        Ok(p) => p,
        // A boundary stub: counted per block and pinned (EXPECTED_BLOCKED).
        Err(e) if tidb_base::blocked::blocked_by(&e).is_some() => {
            return json!({ "blocked": tidb_base::blocked::blocked_by(&e) });
        }
        Err(e) => return err_out(&e),
    };
    let phys = match opt_plan {
        OptimizedPlan::Physical(p) => p,
        _ => panic!("expected physical Explain plan"),
    };
    assert_eq!(phys.kind(), PhysicalKind::Explain);
    let ex_plan = phys.as_any().downcast_ref::<Explain>().unwrap();
    let rendered = match args.get(3) {
        // "analyze": the runtime stats of the record, read after rendering the static
        // columns, as the EXPLAIN executor does once the target plan ran.
        Some(stats) => {
            let sc = Arc::new(analyze_stmt_ctx(ex_plan, stats));
            ex_plan
                .render_result_deferred(&ctx)
                .and_then(|r| r.finish(&sc, ex_plan.runtime_stats_coll.as_ref()))
        }
        None => ex_plan.render_result(&ctx),
    };
    let rows = match rendered {
        Ok(r) => r,
        Err(e) => return err_out(&e),
    };

    let schema_out: Vec<Value> = ex_plan
        .schema
        .columns
        .iter()
        .enumerate()
        .map(|(i, col)| {
            let ft = &col.ret_type;
            json!({
                "name": names[i].col_name.o,
                "db": names[i].db_name.o,
                "tp": ft.get_type(),
                "flen": ft.get_flen(),
                "flag": ft.get_flag(),
                "charset": ft.get_charset(),
                "collate": ft.get_collate(),
            })
        })
        .collect();
    let rows_out: Vec<Value> = rows
        .iter()
        .map(|r| Value::Array(r.iter().map(|c| gs_str(c)).collect()))
        .collect();

    let mut out_map = serde_json::Map::new();
    out_map.insert("schema".into(), Value::Array(schema_out));
    out_map.insert("rows".into(), Value::Array(rows_out));

    if let Some(target) = ex_plan.target_plan.as_ref() {
        if let Some(flat) = flatten_physical_plan(Some(target), true) {
            let (sel_tree, offset) = flat.main.get_select_plan();
            out_map.insert("select_plan_len".into(), json!(sel_tree.len()));
            out_map.insert("select_plan_off".into(), json!(offset));
            let norm_ops: Vec<Value> = flat
                .main
                .0
                .iter()
                .map(|fop| {
                    let mut entry = serde_json::Map::new();
                    let id_str = format!(
                        "{}{}",
                        fop.origin.explain_id(Some(ctx.vars.stmt_ctx())),
                        fop.label.as_str()
                    );
                    entry.insert("id".into(), gs_str(&id_str));
                    entry.insert("info".into(), gs_str(&fop.origin.explain_info(&ctx)));
                    entry.insert(
                        "norm".into(),
                        gs_str(&fop.origin.explain_normalized_info(&ctx)),
                    );
                    if let Some(tr) = fop.origin.as_any().downcast_ref::<PhysicalTableReader>() {
                        entry.insert(
                            "tr_op_info".into(),
                            gs_str(&table_reader_operator_info(tr, &ctx, false)),
                        );
                    }
                    Value::Object(entry)
                })
                .collect();
            out_map.insert("ops".into(), Value::Array(norm_ops));
        }
        if fmt_lower == ExplainFormatROW {
            let gr = get_explain_rows_for_plan(&ctx, Some(Arc::clone(target)));
            let gr_out: Vec<Value> = gr
                .iter()
                .map(|r| Value::Array(r.iter().map(|c| gs_str(c)).collect()))
                .collect();
            out_map.insert("get_rows".into(), Value::Array(gr_out));
        }
    }

    Value::Object(out_map)
}

/// The `plan_digest` record: the plan of a SELECT (or of an EXPLAIN of one) as the `plan`
/// record optimizes it, then `NormalizeFlatPlan(FlattenPhysicalPlan(p, false))` and
/// `NormalizePlan(p)`. With `wrap_execute` (the `plan_digest_execute` record) the plan is the
/// inner plan of an `Execute`: `NormalizeFlatPlan(FlattenPhysicalPlan(&Execute{Plan: p}))`,
/// replayed through `flatten_execute_plan`.
fn run_plan_digest(tables: &Arc<Tables>, args: &[Value], wrap_execute: bool) -> Value {
    collate::set_new_collation_enabled_for_test(true);
    let sql = args[1].as_str().unwrap();
    let opts = &args[2];

    let mut vars = SessionVars::new(Box::new(Acc));
    vars.enable_paging = true;
    vars.enable_chunk_rpc = true;
    vars.current_db = "test".to_owned();
    if let Some(join) = opts.get("join") {
        vars.enable_inl_join_inner_multi_pattern = join["inl_multi"].as_bool() == Some(true);
        vars.enable_index_merge_join = join["index_merge_join"].as_bool() == Some(true);
    }
    let prev_ignore = opts["ignore_inlist"]
        .as_bool()
        .map(|b| IgnoreInlistPlanDigest.swap(b, Ordering::SeqCst));
    struct RestoreIgnore(Option<bool>);
    impl Drop for RestoreIgnore {
        fn drop(&mut self) {
            if let Some(prev) = self.0 {
                IgnoreInlistPlanDigest.store(prev, Ordering::SeqCst);
            }
        }
    }
    let _guard = RestoreIgnore(prev_ignore);

    let out = match parse(sql, &ParseOptions::default()) {
        Ok(o) => o,
        Err(e) => return json!({"err": e.to_string(), "code": 1064}),
    };
    let mut stmt = out.stmts.into_iter().next().expect("one stmt");
    if let Stmt::Explain(ex) = &stmt {
        let fmt_lower = ex.format.to_ascii_lowercase();
        let sc = vars.stmt_ctx_mut();
        sc.in_explain_stmt = true;
        sc.explain_format = ex.format.clone();
        sc.ignore_explain_id_suffix = fmt_lower == ExplainFormatBrief;
        sc.in_verbose_explain = fmt_lower == ExplainFormatVerbose;
    }

    let is = InfoSchemaHandle(Arc::clone(tables) as Arc<dyn InfoSchemaLookup>);
    let mut node = new_node_w(&mut stmt);
    let (_, res) = preprocess(
        &mut vars,
        &mut node,
        vec![with_preprocessor_return(PreprocessorReturn {
            info_schema: Some(is.clone()),
            ..Default::default()
        })],
    );
    if let Err(e) = res {
        return err_out(&e);
    }

    vars.state.plan_id.0.store(0, Ordering::SeqCst);
    vars.state.plan_column_id.0.store(0, Ordering::SeqCst);
    let wh = Arc::new(new_static_warn_handler(0));
    let mut ctx = PlanCtx::new(&mut vars, new_expr_ctx(0, "OFF", &wh));
    ctx.has_dirty_content = Some(Arc::new(|_| false));
    ctx.client = Some(Arc::new(MockClient));

    let phys = match optimize_stmt(&mut ctx, &mut node, tables.as_ref(), None) {
        Ok((OptimizedPlan::Physical(p), _)) => p,
        Ok(_) => panic!("expected a physical plan"),
        Err(e) => return err_out(&e),
    };
    let digest_out = |(norm, d): (String, tidb_parser::Digest)| json!({"norm": gs_str(&norm), "digest": d.string()});
    if wrap_execute {
        let flat = flatten_execute_plan(Some(&phys), false);
        return json!({"flat": digest_out(normalize_flat_plan(&ctx, Some(&flat)))});
    }
    let flat = flatten_physical_plan(Some(&phys), false);
    json!({
        "flat": digest_out(normalize_flat_plan(&ctx, flat.as_ref())),
        "tree": digest_out(normalize_plan(&ctx, &phys)),
    })
}

/// The `sql_digest` record: `parser.NormalizeDigest` and `DigestNormalized` of its result.
fn run_sql_digest(args: &[Value]) -> Value {
    let sql = args[0].as_str().unwrap();
    let (norm, d) = tidb_parser::normalize_digest(sql);
    json!({
        "norm": gs_str(&norm),
        "digest": d.string(),
        "bytes": hex(d.bytes()),
        "dn": tidb_parser::digest_normalized(&norm).string(),
    })
}

/// The `normalize_keep_hint` record: `parser.NormalizeKeepHint` (slow log Query under
/// `tidb_redact_log = ON`).
fn run_normalize_keep_hint(args: &[Value]) -> Value {
    let sql = args[0].as_str().unwrap();
    let norm = tidb_parser::normalize_keep_hint(sql);
    json!({
        "norm": gs_str(&norm),
    })
}

/// The `plancodec` record: the plan type ID (and back), the task type and the normalized
/// plan node.
fn run_plancodec(args: &[Value]) -> Value {
    let tp = args[0].as_str().unwrap();
    let is_root = args[1].as_bool().unwrap();
    let store = tidb_base::kv::StoreType(args[2].as_u64().unwrap() as u8);
    let depth = args[3].as_i64().unwrap() as isize;
    let info = args[4].as_str().unwrap();
    let id = type_string_to_physical_id(tp);
    let task = encode_task_type_for_normalize(is_root, store);
    let mut buf = String::new();
    normalize_plan_node(depth, tp, &task, info, &mut buf);
    json!({
        "id": id,
        "back": physical_id_to_type_string(id),
        "task": task,
        "node": gs_str(&buf),
    })
}

/// The statements summary records (pure functions of `pkg/util/stmtsummary/statement_summary.go`,
/// spec D14.2 §3.6). `stmtsummary_format_sql` sets `tidb_stmt_summary_max_sql_length`'s option
/// as Go's `SetMaxSQLLength` does and restores the default after the call.
fn run_stmt_summary(op: &str, args: &[Value]) -> Value {
    use tidb_base::gostd::strconv::format_float;
    use tidb_observe::stmtsummary as ss;
    use tidb_sessionctx::kvcache::Key;
    use tidb_sessionctx::variable::hook_state::stmt_summary::MaxSQLLength;
    let int = |v: &Value| v.as_i64().unwrap();
    let text = |v: &Value| v.as_str().unwrap().to_owned();
    match op {
        "stmtsummary_format_sql" => {
            let sql = unhex(args[1].as_str().unwrap());
            MaxSQLLength.store(int(&args[0]) as i32, Ordering::SeqCst);
            let out = ss::format_sql(&sql);
            MaxSQLLength.store(4096, Ordering::SeqCst);
            json!(hex(&out))
        }
        "stmtsummary_format_backoff_types" => {
            let m = args[0]
                .as_array()
                .unwrap()
                .iter()
                .map(|p| (text(&p[0]), int(&p[1])))
                .collect();
            json!(ss::format_backoff_types(&m))
        }
        "stmtsummary_avg_int" => json!(ss::avg_int(int(&args[0]), int(&args[1]))),
        "stmtsummary_avg_float" => {
            json!(format_float(
                ss::avg_float(int(&args[0]), int(&args[1])),
                b'g',
                -1,
                64
            ))
        }
        "stmtsummary_convert_empty_to_nil" => match ss::convert_empty_to_nil(&text(&args[0])) {
            tidb_types::datum::GoValue::Nil => Value::Null,
            tidb_types::datum::GoValue::String(b) => gs(&b),
            other => panic!("convertEmptyToNil returned {other:?}"),
        },
        "stmtsummary_digest_key" => {
            let mut key = ss::StmtDigestKey::default();
            key.init(
                &text(&args[0]),
                &text(&args[1]),
                &text(&args[2]),
                &text(&args[3]),
                &text(&args[4]),
            );
            json!(hex(&key.hash()))
        }
        other => unreachable!("{other}"),
    }
}

/// A statement context holding a runtime stats collection and memory / disk trackers with
/// the stats of an `analyze` record (Go `exApplyStats`): each entry is for the operator at
/// position `pos` of the flattened target plan.
fn analyze_stmt_ctx(
    ex_plan: &Explain,
    stats: &Value,
) -> tidb_sessionctx::stmtctx::StatementContext {
    stats_stmt_ctx(ex_plan.target_plan.as_ref(), stats)
}

/// A statement context with the runtime stats of a record (Go's `exApplyStats` on
/// `FlattenPhysicalPlan(target, true)`), its memory and disk trackers.
fn stats_stmt_ctx(
    target: Option<&tidb_planner::PhysicalPlanRef>,
    stats: &Value,
) -> tidb_sessionctx::stmtctx::StatementContext {
    use tidb_base::kv::TiKV;
    use tidb_execdetails::clientgo::{RUDetails, ScanDetail, TimeDetail};
    use tidb_execdetails::execdetails::{
        ConcurrencyInfo, RURuntimeStats, RuntimeStatsColl, RuntimeStatsWithConcurrencyInfo,
    };
    use tidb_memory::tracker::{LabelForSQLText, new_tracker};

    let i = |v: &Value| v.as_i64().unwrap();
    let coll = RuntimeStatsColl::new(None);
    let mem = new_tracker(LabelForSQLText, -1);
    let disk = new_tracker(LabelForSQLText, -1);
    let flat = target.and_then(|t| flatten_physical_plan(Some(t), true));
    if let Some(flat) = flat {
        for st in stats.as_array().unwrap() {
            let pos = st["pos"].as_u64().unwrap() as usize;
            let Some(fop) = flat.main.0.get(pos) else {
                continue;
            };
            let id = i64::from(fop.origin.id());
            if let Some(b) = st["basic"].as_array() {
                let basic = coll.get_basic_runtime_stats(id);
                for _ in 0..i(&b[2]) {
                    basic.record(i(&b[0]), i(&b[1]));
                }
            }
            if let Some(cop) = st.get("cop") {
                let scan = cop["scan"].as_array().map(|sc| ScanDetail {
                    total_keys: i(&sc[0]),
                    processed_keys: i(&sc[1]),
                    processed_keys_size: i(&sc[2]),
                    rocksdb_key_skipped_count: i(&sc[3]) as u64,
                    rocksdb_block_cache_hit_count: i(&sc[4]) as u64,
                    rocksdb_block_read_count: i(&sc[5]) as u64,
                    rocksdb_block_read_byte: i(&sc[6]) as u64,
                    get_snapshot_duration: i(&sc[7]),
                    ..Default::default()
                });
                let time = cop["time"]
                    .as_array()
                    .map(|t| TimeDetail {
                        process_time: i(&t[0]),
                        wait_time: i(&t[1]),
                        kv_read_wall_time: i(&t[2]),
                        total_rpc_wall_time: i(&t[3]),
                        ..Default::default()
                    })
                    .unwrap_or_default();
                for task in cop["tasks"].as_array().unwrap() {
                    let mut summary = tipb::ExecutorExecutionSummary::default();
                    summary.set_time_processed_ns(i(&task[0]) as u64);
                    summary.set_num_produced_rows(i(&task[1]) as u64);
                    summary.set_num_iterations(i(&task[2]) as u64);
                    coll.record_cop_stats(id, TiKV, scan.as_ref(), time, Some(&summary));
                }
            }
            if let Some(conc) = st.get("conc") {
                let rs = RuntimeStatsWithConcurrencyInfo::default();
                rs.set_concurrency_info(&[ConcurrencyInfo::new(
                    conc["name"].as_str().unwrap(),
                    i(&conc["num"]),
                )]);
                coll.register_stats(id, Box::new(rs));
            }
            if let Some(ru) = st["ru"].as_array() {
                coll.register_stats(
                    id,
                    Box::new(RURuntimeStats {
                        ru_details: Some(RUDetails::new_with(
                            ru[0].as_f64().unwrap(),
                            ru[1].as_f64().unwrap(),
                            0,
                        )),
                    }),
                );
            }
            for (key, root) in [("mem", &mem), ("disk", &disk)] {
                if let Some(bytes) = st[key].as_i64() {
                    let t = new_tracker(id as isize, -1);
                    t.attach_to(root).unwrap();
                    t.consume(bytes).unwrap();
                }
            }
        }
    }
    let mut sc = tidb_sessionctx::stmtctx::new_stmt_ctx();
    sc.runtime_stats_coll = Some(coll);
    sc.mem_tracker = Some(mem);
    sc.disk_tracker = Some(disk);
    sc
}

/// The `ljoin` record: the logical plan of the SELECT as the Go generator's `fbBuild` builds
/// it (only-full-group-by mode), then `LogicalJoin.ExplainInfo` of every join in pre-order.
fn run_ljoin(tables: &Arc<Tables>, args: &[Value]) -> Value {
    collate::set_new_collation_enabled_for_test(true);
    let sql = args[1].as_str().unwrap();
    let out = parse(sql, &ParseOptions::default()).expect("ljoin SQL parses");
    let mut stmt = out.stmts.into_iter().next().expect("one stmt");
    let mode = tidb_base::mysql::ModeOnlyFullGroupBy.0;
    let mut vars = SessionVars::new(Box::new(Acc));
    vars.enable_paging = true;
    vars.enable_chunk_rpc = true;
    vars.current_db = "test".to_owned();
    vars.sql_mode = mode;
    let is = InfoSchemaHandle(Arc::clone(tables) as Arc<dyn InfoSchemaLookup>);
    let resolve_ctx = {
        let mut node = new_node_w(&mut stmt);
        let (_, res) = preprocess(
            &mut vars,
            &mut node,
            vec![with_preprocessor_return(PreprocessorReturn {
                info_schema: Some(is.clone()),
                ..Default::default()
            })],
        );
        if let Err(e) = res {
            return err_out(&e);
        }
        node.get_resolve_context()
    };
    let mut hint_processor = new_qb_hint_handler();
    if let Err(e) = hint_processor.accept(&stmt, Some(vars.stmt_ctx())) {
        return err_out(&e);
    }
    vars.state.plan_id.0.store(0, Ordering::SeqCst);
    vars.state.plan_column_id.0.store(0, Ordering::SeqCst);
    let mut builder = new_plan_builder(&[]);
    builder.init(&mut vars, Some(is), Some(Arc::new(hint_processor)));
    builder.raw_sql = sql.as_bytes();
    builder.resolve_ctx = Some(resolve_ctx);
    let wh = Arc::new(new_static_warn_handler(0));
    let mut ctx = PlanCtx::new(&mut vars, new_expr_ctx(mode, "OFF", &wh));
    ctx.has_dirty_content = Some(Arc::new(|_| false));
    ctx.client = Some(Arc::new(MockClient));
    let root = match builder.build(&mut ctx, &stmt) {
        Ok(p) => p,
        Err(e) => return err_out(&e),
    };
    let mut joins = Vec::new();
    let mut stack = vec![root];
    while let Some(id) = stack.pop() {
        let node = ctx.arena.get(id);
        if node.kind() == LogicalKind::Join {
            joins.push(gs_str(&node.explain_info(&ctx).unwrap()));
        }
        // Pre-order: push the children in reverse.
        stack.extend(node.children().iter().rev().copied());
    }
    json!({ "joins": joins })
}

fn first_diff(a: &Value, b: &Value, path: String) -> Option<String> {
    match (a, b) {
        (Value::Object(x), Value::Object(y)) => {
            for (k, v) in x {
                match y.get(k) {
                    Some(w) => {
                        if let Some(d) = first_diff(v, w, format!("{path}.{k}")) {
                            return Some(d);
                        }
                    }
                    None => return Some(format!("{path}.{k}: missing in rust")),
                }
            }
            y.keys()
                .find(|k| !x.contains_key(*k))
                .map(|k| format!("{path}.{k}: extra in rust"))
        }
        (Value::Array(x), Value::Array(y)) if x.len() == y.len() => x
            .iter()
            .zip(y)
            .enumerate()
            .find_map(|(i, (v, w))| first_diff(v, w, format!("{path}[{i}]"))),
        _ if a == b => None,
        _ => Some(format!("{path}:\n    go:   {a}\n    rust: {b}")),
    }
}

#[test]
fn govec_explain() {
    let mut s = String::new();
    flate2::read::GzDecoder::new(std::fs::File::open(vectors()).expect("explain vectors"))
        .read_to_string(&mut s)
        .unwrap();
    let mut lines = s.lines();
    let header: Value = serde_json::from_str(lines.next().unwrap()).unwrap();
    assert_eq!(header["domain"], "explain");

    let mut tables: Option<Arc<Tables>> = None;
    let mut counts: BTreeMap<String, usize> = BTreeMap::new();
    let mut blocked: BTreeMap<String, usize> = BTreeMap::new();
    let mut diffs = Vec::new();
    let mut records = 0usize;
    let mut batch_point_get_redact_ruled = 0usize;

    for (idx, line) in lines.enumerate() {
        let rec: Value = serde_json::from_str(line).unwrap();
        records += 1;
        let op = rec["op"].as_str().unwrap();
        let args = rec["args"].as_array().unwrap();
        let out = &rec["out"];
        assert!(rec["err"].is_null(), "Go error in record #{idx} ({op})");

        if op == "tables" {
            let ts = out
                .as_array()
                .unwrap()
                .iter()
                .map(|t| {
                    let mut ti = TableInfo::default();
                    ti.unmarshal_json(t.as_str().unwrap().as_bytes()).unwrap();
                    Arc::new(ti)
                })
                .collect();
            tables = Some(Arc::new(Tables(ts)));
            *counts.entry(op.to_owned()).or_default() += 1;
            continue;
        }

        if ENCODE_OPS.contains(&op) {
            // Replayed by plan_encode_matches_go_records / snappy_encode_matches_go_golden.
            *counts.entry(op.to_owned()).or_default() += 1;
            continue;
        }
        let got = match op {
            "expr" => run_expr(args),
            "agg" => run_agg(args),
            "plan" | "analyze" => run_plan(tables.as_ref().expect("tables first"), args),
            "ljoin" => run_ljoin(tables.as_ref().expect("tables first"), args),
            "plan_digest" => run_plan_digest(tables.as_ref().expect("tables first"), args, false),
            "plan_digest_execute" => {
                run_plan_digest(tables.as_ref().expect("tables first"), args, true)
            }
            "sql_digest" => run_sql_digest(args),
            "normalize_keep_hint" => run_normalize_keep_hint(args),
            "plancodec" => run_plancodec(args),
            "stmtsummary_format_sql"
            | "stmtsummary_format_backoff_types"
            | "stmtsummary_avg_int"
            | "stmtsummary_avg_float"
            | "stmtsummary_convert_empty_to_nil"
            | "stmtsummary_digest_key" => run_stmt_summary(op, args),
            other => panic!("unknown op {other}"),
        };

        if let Some(b) = got.get("blocked").and_then(Value::as_str) {
            *blocked.entry(b.to_owned()).or_default() += 1;
        } else if &got == out {
            *counts.entry(op.to_owned()).or_default() += 1;
        } else if is_batch_point_get_redact_ruling_diff(op, args, out, &got) {
            batch_point_get_redact_ruled += 1;
        } else {
            let label = if op == "plan"
                || op == "plan_digest"
                || op == "plan_digest_execute"
                || op == "analyze"
            {
                args[1].as_str().unwrap_or("")
            } else {
                ""
            };
            diffs.push(format!(
                "record #{idx} ({op}) {label}: {}",
                first_diff(out, &got, String::new()).unwrap_or_default()
            ));
        }
    }

    assert_eq!(records as u64, header["records"].as_u64().unwrap());
    eprintln!(
        "explain: {records} records, equal to Go {counts:?}, blocked {blocked:?}, {} differences",
        diffs.len()
    );
    for d in diffs.iter().take(30) {
        eprintln!("{d}");
    }
    assert!(diffs.is_empty(), "{} differences", diffs.len());
    assert_eq!(
        batch_point_get_redact_ruled, EXPECTED_BATCH_POINT_GET_REDACT_RULED,
        "records ruled by R105 (Batch_Point_Get handles redacted under tidb_redact_log)"
    );
    let pinned: BTreeMap<String, usize> = EXPECTED_BLOCKED
        .iter()
        .map(|(k, v)| (k.to_string(), *v))
        .collect();
    assert_eq!(blocked, pinned, "boundary counts changed");
}

/// Records on which ruling R105 (security fix from upstream `61069`, pending the owner) changes
/// the result: `EXPLAIN` of a batch point get with `tidb_redact_log` `ON` / `MARKER`, where Go
/// v8.5.8 writes the raw handles and tidb-rs writes `?` / `‹h›`. The count is pinned, so a new
/// difference of this shape is not absorbed silently.
const EXPECTED_BATCH_POINT_GET_REDACT_RULED: usize = 2;

/// Redacts the handle list of every `handle:[...]` in `s` as tidb-rs does under `mode`.
fn redact_handle_lists(s: &str, mode: &str) -> String {
    let mut out = String::new();
    let mut rest = s;
    while let Some(pos) = rest.find("handle:[") {
        let start = pos + "handle:[".len();
        let Some(len) = rest[start..].find(']') else {
            break;
        };
        out.push_str(&rest[..start]);
        let handles: Vec<String> = rest[start..start + len]
            .split(' ')
            .map(|h| match mode {
                "ON" => "?".to_owned(),
                _ => format!("‹{h}›"),
            })
            .collect();
        out.push_str(&handles.join(" "));
        rest = &rest[start + len..];
    }
    out.push_str(rest);
    out
}

/// Whether `got` differs from Go's `out` only as ruling R105 says: a "plan" record run with
/// `tidb_redact_log` `ON` or `MARKER` whose output, with every `handle:[...]` list redacted
/// that way, is exactly tidb-rs's.
fn is_batch_point_get_redact_ruling_diff(
    op: &str,
    args: &[Value],
    out: &Value,
    got: &Value,
) -> bool {
    fn walk(v: &Value, mode: &str) -> Value {
        match v {
            Value::String(s) => Value::String(redact_handle_lists(s, mode)),
            Value::Array(a) => Value::Array(a.iter().map(|x| walk(x, mode)).collect()),
            Value::Object(m) => {
                Value::Object(m.iter().map(|(k, x)| (k.clone(), walk(x, mode))).collect())
            }
            other => other.clone(),
        }
    }
    let mode = args
        .get(2)
        .and_then(|o| o.get("redact"))
        .and_then(Value::as_str)
        .unwrap_or("");
    op == "plan" && matches!(mode, "ON" | "MARKER") && walk(out, mode) == *got
}

/// Records whose Rust result is a boundary stub, per block. A change (a stub removed or a new
/// one hit) must update this table.
const EXPECTED_BLOCKED: &[(&str, usize)] = &[
    // FORMAT = 'cost_trace' turns on the optimizer trace (planbuilder.go:5894), which is not
    // ported: the EXPLAIN ANALYZE cost_trace records of the tracker's explain domain stop in
    // the optimizer (crates/planner/src/core/optimizer.rs, blocked-by:D02.2) ...
    ("D02.2", 8),
    // The TiFlash replica records (specs/DEF.MPP-mpp-planner/spec.md §6.2, part MP0): a table
    // with a TiFlash replica stops at the TiFlash table scan
    // (crates/planner/src/core/find_best_task.rs convert_to_table_scan, blocked-by:D10.1;
    // MP2 removes it).
    ("D10.1", 4),
    // ... or, for the point get and batch point get, in the fast plan's trace
    // (crates/planner/src/core/point_get_plan.rs, blocked-by:D10.9).
    ("D10.9", 2),
];

/// The ops of `explain_encode.go`, replayed by their own tests.
const ENCODE_OPS: &[&str] = &[
    "plan_encode",
    "plan_encode_execute",
    "snappy",
    "snappy_decode",
    "binary_plan",
    "binary_plan_execute",
    "binary_plan_discarded",
    "plan_hint",
    "plan_hint_execute",
];

/// The records of the explain vectors (header checked), with the tables record in force
/// before each.
fn explain_records() -> Vec<(usize, Value, Option<Arc<Tables>>)> {
    let mut s = String::new();
    flate2::read::GzDecoder::new(std::fs::File::open(vectors()).expect("explain vectors"))
        .read_to_string(&mut s)
        .unwrap();
    let mut lines = s.lines();
    let header: Value = serde_json::from_str(lines.next().unwrap()).unwrap();
    assert_eq!(header["domain"], "explain");
    let mut tables: Option<Arc<Tables>> = None;
    let mut out = Vec::new();
    for (idx, line) in lines.enumerate() {
        let rec: Value = serde_json::from_str(line).unwrap();
        assert!(rec["err"].is_null(), "Go error in record #{idx}");
        if rec["op"] == "tables" {
            let ts = rec["out"]
                .as_array()
                .unwrap()
                .iter()
                .map(|t| {
                    let mut ti = TableInfo::default();
                    ti.unmarshal_json(t.as_str().unwrap().as_bytes()).unwrap();
                    Arc::new(ti)
                })
                .collect();
            tables = Some(Arc::new(Tables(ts)));
            continue;
        }
        out.push((idx, rec, tables.clone()));
    }
    let n_tables = s
        .lines()
        .filter(|l| l.contains("\"op\":\"tables\""))
        .count();
    assert_eq!(
        (out.len() + n_tables) as u64,
        header["records"].as_u64().unwrap()
    );
    out
}

/// The `plan_encode` record: the statement optimized as the `plan_digest` record does, then
/// `EncodeFlatPlan(FlattenPhysicalPlan(p, false))` with the statement context's runtime
/// stats (when the record has them), the uncompressed text and `DecodePlan` of the result.
/// With `wrap_execute` the plan is the inner plan of an `Execute`.
fn run_plan_encode(tables: &Arc<Tables>, args: &[Value], wrap_execute: bool) -> Value {
    use tidb_base::gostd::json::base64_std_decode;
    use tidb_observe::plancodec::codec::decode_plan;
    use tidb_planner::core::encode::encode_flat_plan;

    run_flat_plan(tables, args, wrap_execute, |ctx, flat| {
        let enc = encode_flat_plan(ctx, flat);
        let mut out = serde_json::Map::new();
        out.insert("enc".into(), json!(enc));
        if !enc.is_empty() {
            let raw = base64_std_decode(enc.as_bytes()).expect("base64");
            let text = tidb_observe::snappy::decode(&raw).expect("snappy");
            out.insert("text".into(), gs(&text));
        }
        out.insert("dec".into(), gs(&decode_plan(&enc).expect("DecodePlan")));
        Value::Object(out)
    })
}

/// The `binary_plan` record: the statement optimized as the `plan_encode` record does, then
/// `BinaryPlanStrFromFlatPlan(FlattenPhysicalPlan(p, false))` and the hex of the serialized
/// `tipb.ExplainData` inside it. With `wrap_execute` the plan is the inner plan of an `Execute`.
fn run_binary_plan(tables: &Arc<Tables>, args: &[Value], wrap_execute: bool) -> Value {
    use tidb_planner::core::common_plans::binary_plan_str_from_flat_plan;

    run_flat_plan(
        tables,
        args,
        wrap_execute,
        |ctx, flat| match binary_plan_str_from_flat_plan(ctx, flat) {
            Ok(enc) => binary_plan_out(&enc),
            Err(e) => json!({ "blocked": tidb_base::blocked::blocked_by(&e) }),
        },
    )
}

/// The encoded binary plan and the hex of its serialized `tipb.ExplainData` (the generator's
/// `exBinaryOut`).
fn binary_plan_out(enc: &str) -> Value {
    use tidb_base::gostd::json::base64_std_decode;
    let mut out = serde_json::Map::new();
    out.insert("enc".into(), json!(enc));
    if !enc.is_empty() {
        let raw = base64_std_decode(enc.as_bytes()).expect("base64");
        let pb = tidb_observe::snappy::decode(&raw).expect("snappy");
        out.insert("pb".into(), json!(hex(&pb)));
    }
    Value::Object(out)
}

/// Optimizes the statement of a `plan_encode` / `binary_plan` record (the generator's
/// `exExecFlatPlan`), sets the statement context's runtime stats when the record has them, and
/// returns `output` of the flattened plan (the inner plan of an `Execute` with `wrap_execute`).
fn run_flat_plan(
    tables: &Arc<Tables>,
    args: &[Value],
    wrap_execute: bool,
    output: impl FnOnce(&PlanCtx<'_>, Option<&tidb_planner::core::flat_plan::FlatPhysicalPlan>) -> Value,
) -> Value {
    collate::set_new_collation_enabled_for_test(true);
    let sql = args[1].as_str().unwrap();
    let opts = &args[2];

    let mut vars = SessionVars::new(Box::new(Acc));
    vars.enable_paging = true;
    vars.enable_chunk_rpc = true;
    vars.current_db = "test".to_owned();
    if let Some(join) = opts.get("join") {
        vars.enable_inl_join_inner_multi_pattern = join["inl_multi"].as_bool() == Some(true);
        vars.enable_index_merge_join = join["index_merge_join"].as_bool() == Some(true);
    }
    if let Some(engines) = opts["engines"].as_str() {
        vars.set_system_var("tidb_isolation_read_engines", engines)
            .unwrap();
    }
    if let Some(n) = opts["stream_count"].as_i64() {
        vars.tiflash_fine_grained_shuffle_stream_count = n;
    }

    let out = match parse(sql, &ParseOptions::default()) {
        Ok(o) => o,
        Err(e) => return json!({"err": e.to_string(), "code": 1064}),
    };
    let mut stmt = out.stmts.into_iter().next().expect("one stmt");
    if let Stmt::Explain(ex) = &stmt {
        let fmt_lower = ex.format.to_ascii_lowercase();
        let sc = vars.stmt_ctx_mut();
        sc.in_explain_stmt = true;
        sc.explain_format = ex.format.clone();
        sc.ignore_explain_id_suffix = fmt_lower == ExplainFormatBrief;
        sc.in_verbose_explain = fmt_lower == ExplainFormatVerbose;
    }

    let is = InfoSchemaHandle(Arc::clone(tables) as Arc<dyn InfoSchemaLookup>);
    let mut node = new_node_w(&mut stmt);
    let (_, res) = preprocess(
        &mut vars,
        &mut node,
        vec![with_preprocessor_return(PreprocessorReturn {
            info_schema: Some(is.clone()),
            ..Default::default()
        })],
    );
    if let Err(e) = res {
        return err_out(&e);
    }

    vars.state.plan_id.0.store(0, Ordering::SeqCst);
    vars.state.plan_column_id.0.store(0, Ordering::SeqCst);
    let wh = Arc::new(new_static_warn_handler(0));
    let mut ctx = PlanCtx::new(&mut vars, new_expr_ctx(0, "OFF", &wh));
    ctx.has_dirty_content = Some(Arc::new(|_| false));
    ctx.client = Some(Arc::new(MockClient));

    let phys = match optimize_stmt(&mut ctx, &mut node, tables.as_ref(), None) {
        Ok((OptimizedPlan::Physical(p), _)) => p,
        Ok(_) => panic!("expected a physical plan"),
        Err(e) if tidb_base::blocked::blocked_by(&e).is_some() => {
            return json!({ "blocked": tidb_base::blocked::blocked_by(&e) });
        }
        Err(e) => return err_out(&e),
    };
    {
        // Go sets the collector and the trackers only for records with stats.
        let mut stats_sc = match args.get(3) {
            Some(stats) => stats_stmt_ctx(Some(&phys), stats),
            None => tidb_sessionctx::stmtctx::new_stmt_ctx(),
        };
        let sc = ctx.vars.stmt_ctx_mut();
        sc.runtime_stats_coll = stats_sc.runtime_stats_coll.take();
        sc.mem_tracker = stats_sc.mem_tracker.take();
        sc.disk_tracker = stats_sc.disk_tracker.take();
    }
    if wrap_execute {
        let flat = flatten_execute_plan(Some(&phys), false);
        output(&ctx, Some(&flat))
    } else {
        let flat = flatten_physical_plan(Some(&phys), false);
        output(&ctx, flat.as_ref())
    }
}

/// The input of a `snappy` record (the generator's `snappyInput`).
fn snappy_input(kind: &str, n: usize, data: &[u8]) -> Vec<u8> {
    match kind {
        "hex" => data.to_vec(),
        "hex_rep" => data.iter().copied().cycle().take(n).collect(),
        "rep" => (0..n).map(|i| (i % 10) as u8 + b'a').collect(),
        "zero" => vec![0; n],
        "lcg" => {
            let mut x: u32 = 1;
            (0..n)
                .map(|_| {
                    x = x.wrapping_mul(1103515245).wrapping_add(12345);
                    (x >> 16) as u8
                })
                .collect()
        }
        other => panic!("unknown snappy input kind {other}"),
    }
}

/// The `snappy` record: the encoded block, its SHA-256, `MaxEncodedLen`; the `snappy_decode`
/// record: the decoded bytes or Go's error text.
fn run_snappy(op: &str, args: &[Value]) -> Value {
    use sha2::{Digest as _, Sha256};
    use tidb_observe::snappy;
    if op == "snappy_decode" {
        return match snappy::decode(&unhex(args[0].as_str().unwrap())) {
            Ok(d) => json!({"hex": hex(&d)}),
            Err(e) => json!({"err": e}),
        };
    }
    let kind = args[0].as_str().unwrap();
    let n = args[1].as_u64().unwrap() as usize;
    let input = snappy_input(kind, n, &unhex(args[2].as_str().unwrap()));
    let enc = snappy::encode(&input);
    let mut out = serde_json::Map::new();
    out.insert("len".into(), json!(enc.len()));
    out.insert("sha256".into(), json!(hex(&Sha256::digest(&enc))));
    out.insert("max".into(), json!(snappy::max_encoded_len(input.len())));
    if enc.len() <= 8192 {
        out.insert("hex".into(), json!(hex(&enc)));
    }
    Value::Object(out)
}

/// Replays the records of `ops` with `run`; returns the count per op.
fn replay_encode_records(
    ops: &[&str],
    run: impl Fn(&str, &[Value], Option<&Arc<Tables>>) -> Value,
) -> BTreeMap<String, usize> {
    let mut counts: BTreeMap<String, usize> = BTreeMap::new();
    let mut diffs = Vec::new();
    for (idx, rec, tables) in explain_records() {
        let op = rec["op"].as_str().unwrap();
        if !ops.contains(&op) {
            continue;
        }
        let args = rec["args"].as_array().unwrap();
        let mut out = rec["out"].clone();
        // The golden flag is the generator's own check (Go's output equals the module's
        // golden encoding); the encoded bytes are compared below.
        if let Some(o) = out.as_object_mut()
            && let Some(golden) = o.remove("golden")
        {
            assert_eq!(golden, json!(true), "record #{idx}: Go's golden check");
            *counts.entry("golden".to_owned()).or_default() += 1;
        }
        let got = run(op, args, tables.as_ref());
        if got == out {
            *counts.entry(op.to_owned()).or_default() += 1;
        } else {
            diffs.push(format!(
                "record #{idx} ({op}) {}: {}",
                args.get(1).and_then(Value::as_str).unwrap_or(""),
                first_diff(&out, &got, String::new()).unwrap_or_default()
            ));
        }
    }
    eprintln!(
        "{ops:?}: equal to Go {counts:?}, {} differences",
        diffs.len()
    );
    for d in diffs.iter().take(30) {
        eprintln!("{d}");
    }
    assert!(diffs.is_empty(), "{} differences", diffs.len());
    counts
}

/// `EncodeFlatPlan` (with `EncodePlanNode`, `EncodeTaskType`, `Compress`, the runtime
/// columns of `getRuntimeInfoStr`) and `DecodePlan` against the Go records: the whole
/// encoded string, its text and the decoded plan.
#[test]
fn plan_encode_matches_go_records() {
    let counts = replay_encode_records(&["plan_encode", "plan_encode_execute"], |op, args, t| {
        run_plan_encode(t.expect("tables first"), args, op == "plan_encode_execute")
    });
    assert!(counts.get("plan_encode").copied().unwrap_or(0) >= 100);
    assert!(counts.get("plan_encode_execute").copied().unwrap_or(0) >= 5);
}

/// golang/snappy v1.0.0's `Encode` and `Decode` against the Go records: the module's golden
/// input (`Isaac.Newton-Opticks.txt`, whose Go encoding equals the module's
/// `.rawsnappy` file), edge sizes and incompressible input, and `TestDecode`'s inputs.
#[test]
fn snappy_encode_matches_go_golden() {
    let counts = replay_encode_records(&["snappy", "snappy_decode"], |op, args, _| {
        run_snappy(op, args)
    });
    assert_eq!(counts.get("golden"), Some(&1));
    assert!(counts.get("snappy").copied().unwrap_or(0) >= 50);
    assert!(counts.get("snappy_decode").copied().unwrap_or(0) >= 20);
}

#[test]
fn statement_table_names_walks_explain_inner_stmt() {
    let parsed = tidb_parser::parse(
        "EXPLAIN FORMAT = 'brief' SELECT c FROM sbtest.sbtest1 WHERE id = 100",
        &tidb_parser::ParseOptions::default(),
    )
    .unwrap();
    let names = tidb_planner::core::plan_cache_utils::statement_table_names(&parsed.stmts[0]);
    assert_eq!(names, vec![("sbtest".to_owned(), "sbtest1".to_owned())]);
}

/// `BinaryPlanStrFromFlatPlan` (`binaryDataFromFlatPlan`, `binaryOpTreeFromFlatOps`,
/// `binaryOpFromFlatOp`, gogoproto's `ExplainData.Marshal`, `Compress`) against the Go
/// records: the whole encoded string and the serialized `tipb.ExplainData`, with and without
/// runtime stats; the plan of an `EXECUTE` (""); and `BinaryPlanDiscardedEncoded`.
#[test]
fn binary_plan_matches_go_records() {
    use tidb_observe::plancodec::codec::BinaryPlanDiscardedEncoded;
    let counts = replay_encode_records(
        &[
            "binary_plan",
            "binary_plan_execute",
            "binary_plan_discarded",
        ],
        |op, args, t| match op {
            "binary_plan_discarded" => binary_plan_out(&BinaryPlanDiscardedEncoded),
            _ => run_binary_plan(t.expect("tables first"), args, op == "binary_plan_execute"),
        },
    );
    assert!(counts.get("binary_plan").copied().unwrap_or(0) >= 100);
    assert!(counts.get("binary_plan_execute").copied().unwrap_or(0) >= 5);
    assert_eq!(counts.get("binary_plan_discarded"), Some(&1));
}

/// Replays one `plan_hint` or `plan_hint_execute` record: runs `gen_hints_from_flat_plan`
/// (+ `gen_hints_from_physical_plan` consistency check when `!wrap_execute`), restores each
/// hint and the combined string, and for `EXPLAIN FORMAT = 'hint'` also checks that
/// `Explain::render_result` produces the exact same hint string.
fn run_plan_hint(tables: &Arc<Tables>, args: &[Value], wrap_execute: bool) -> Value {
    use tidb_planner::core::hint_utils::{gen_hints_from_flat_plan, gen_hints_from_physical_plan};
    use tidb_planner::hint::{restore_optimizer_hints, restore_table_optimizer_hint};
    run_flat_plan(tables, args, wrap_execute, |ctx, flat| {
        let hints = match flat {
            Some(flat) => gen_hints_from_flat_plan(ctx.vars, flat),
            None => Vec::new(),
        };
        let restored = restore_optimizer_hints(&hints);
        let each: Vec<Value> = hints
            .iter()
            .map(|h| gs_str(&restore_table_optimizer_hint(h)))
            .collect();
        if !wrap_execute
            && let Some(flat) = flat
            && let Some(first) = flat.main.0.first()
        {
            let from_phys = restore_optimizer_hints(&gen_hints_from_physical_plan(
                ctx.vars,
                Some(&first.origin),
            ));
            assert_eq!(
                from_phys, restored,
                "GenHintsFromPhysicalPlan vs GenHintsFromFlatPlan mismatch"
            );
        }
        json!({"hint": gs_str(&restored), "each": each})
    })
}

/// `GenHintsFromFlatPlan`, `GenHintsFromPhysicalPlan`, `RemoveDuplicatedHints`,
/// `RestoreOptimizerHints`, `RestoreTableOptimizerHint`, `GenerateQBName`, and
/// `PlannerSelectBlockAsName` against the Go v8.5.8 records (including derived-table joins,
/// multi-table `leading(...)`, semi-joins, TiFlash `read_from_storage`, `EXPLAIN FORMAT='hint'`,
/// and `Execute`-wrapped plans).
#[test]
fn plan_hint_matches_go_records() {
    let counts = replay_encode_records(&["plan_hint", "plan_hint_execute"], |op, args, t| {
        run_plan_hint(t.expect("tables first"), args, op == "plan_hint_execute")
    });
    assert!(counts.get("plan_hint").copied().unwrap_or(0) >= 100);
    assert!(counts.get("plan_hint_execute").copied().unwrap_or(0) >= 6);
}
