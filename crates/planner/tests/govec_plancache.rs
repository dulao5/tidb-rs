//! Replays the govec `plancache` vectors (tidb-rs-tracker `govec/domains/plancache.go`):
//! block D13.1 (the plan cache), the cacheability check of a prepared statement
//! (`plan_cacheable_checker.go` `IsASTCacheable`), against Go TiDB v8.5.8. The cases are
//! those of `plan_cacheable_checker_test.go` `TestCacheable` / `TestFixControl44823`
//! written as SQL, and every reason of the checker.
//!
//! Each record: the session switches, the tables (TableInfo JSON, database `test`) and the
//! SQL; the output is the cacheable flag and the reason (the text of the
//! `skip prepared plan-cache: ...` warning), compared byte for byte. Records whose Rust result
//! is a boundary stub are counted per block and pinned below (constitution §7.3): DML and
//! statements the Rust AST does not have (D02.2), optimizer hints (D13.3). Records Go parses
//! and the Rust parser does not are counted and pinned too (the Rust grammar's SELECT subset).

use std::collections::{BTreeMap, HashMap};
use std::io::Read;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use serde_json::{Value, json};
use tidb_base::Error;
use tidb_base::blocked::blocked_by;
use tidb_base::contextutil::{StaticWarnHandler, new_plan_cache_tracker, new_static_warn_handler};
use tidb_base::gofmt::Arg;
use tidb_base::gostd::time::utc;
use tidb_base::mysql::{ModeOnlyFullGroupBy, SQLMode};
use tidb_kv::checker::RequestTypeSupportedChecker;
use tidb_kv::kv::{Client, ClientSendOption, Request, Response};
use tidb_model::TableInfo;
use tidb_parser::model::CIStr;
use tidb_parser::{ParseOptions, parse};
use tidb_planner::core::optimizer::{adjust_optimization_flags, do_optimize_plan};
use tidb_planner::core::physical_plans::{
    PhysicalIndexLookUpReader, PhysicalIndexMergeReader, PhysicalIndexReader, PhysicalIndexScan,
    PhysicalTableReader, PhysicalTableScan,
};
use tidb_planner::core::plan_cache::set_parameter_values_into_sctx;
use tidb_planner::core::plan_cache_heap_size::{plan_cache_value_heap_size, plan_structure_hash};
use tidb_planner::core::plan_cache_rebuild::rebuild_plan4_cached_plan;
use tidb_planner::core::plan_cache_utils::{
    InfoSchemaLookup, check_types_compatibility4_pc, generate_plan_cache_stmt_with_ast,
    new_plan_cache_value,
};
use tidb_planner::core::plan_cacheable_checker::{is_ast_cacheable, is_plan_cacheable};
use tidb_planner::core::planbuilder::new_plan_builder;
use tidb_planner::core::point_get_plan::PointGetPlan;
use tidb_planner::core::preprocess::{
    InfoSchemaHandle, PreprocessorReturn, in_prepare, preprocess, with_preprocessor_return,
};
use tidb_planner::core::resolve::new_node_w;
use tidb_planner::core::rule::logical_rules::{
    FlagCollectPredicateColumnsPoint, FlagSyncWaitStatsLoadPoint,
};
use tidb_planner::hint::hint_query_block::new_qb_hint_handler;
use tidb_planner::{PhysicalPlan, PhysicalPlanRef, PlanCtx};
use tidb_sessionctx::exprstatic as es;
use tidb_sessionctx::ranger::Range;
use tidb_sessionctx::stmtctx::new_stmt_ctx;
use tidb_sessionctx::variable::session::{GlobalVarAccessor, SessionVars};
use tidb_types::collate;
use tidb_types::datum::{Datum, new_int_datum};

/// The number of records answered by each boundary stub.
const EXPECTED_BLOCKED: [(&str, usize); 1] = [("D09.15", 16)];
/// The number of records Go parses and the Rust parser does not.
const EXPECTED_UNPARSED: usize = 0;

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

/// Go's `infoschema.MockInfoSchema(tables)`: every table in database `test`.
struct MockIs(HashMap<String, Arc<TableInfo>>);

impl InfoSchemaLookup for MockIs {
    fn table_by_name(&self, schema: &CIStr, table: &CIStr) -> Result<Arc<TableInfo>, Error> {
        if schema.l == "test"
            && let Some(t) = self.0.get(&table.l)
        {
            return Ok(Arc::clone(t));
        }
        // ErrTableNotExists.FastGenByArgs(schema, table)
        Err(
            tidb_infoschema::error::ErrTableNotExists.fast_gen_by_args(vec![
                Arg::Stringer(schema.o.clone().into_bytes(), "model.CIStr"),
                Arg::Stringer(table.o.clone().into_bytes(), "model.CIStr"),
            ]),
        )
    }
    fn table_by_id(&self, id: i64) -> Result<Option<Arc<TableInfo>>, Error> {
        Ok(self.0.values().find(|t| t.id == id).cloned())
    }
    fn schema_name_by_id(&self, id: i64) -> Option<CIStr> {
        (id == 0 || id == 1).then(|| CIStr::new("test"))
    }
    fn schema_meta_version(&self) -> i64 {
        0
    }
    fn snapshot(&self) -> Arc<dyn InfoSchemaLookup> {
        Arc::new(MockIs(self.0.clone()))
    }
}

enum Outcome {
    Value(Value),
    Unparsed,
    Blocked(String),
}

/// The field types of a `types_compat` record (`{tp, flag, flen, dec, cs, coll}` each).
fn field_types(v: &Value) -> Vec<tidb_parser::types::FieldType> {
    v.as_array()
        .unwrap()
        .iter()
        .map(|f| {
            let mut t = tidb_parser::types::FieldType::new(f["tp"].as_u64().unwrap() as u8);
            t.set_flag(f["flag"].as_u64().unwrap() as usize);
            t.set_flen(f["flen"].as_i64().unwrap() as isize);
            t.set_decimal(f["dec"].as_i64().unwrap() as isize);
            t.set_charset(f["cs"].as_str().unwrap());
            t.set_collate(f["coll"].as_str().unwrap());
            t
        })
        .collect()
}

fn run(args: &[Value]) -> Outcome {
    let sess = &args[0];
    let sql = args[2].as_str().unwrap();
    let Ok(out) = parse(sql, &ParseOptions::default()) else {
        return Outcome::Unparsed;
    };
    let Some(stmt) = out.stmts.into_iter().next() else {
        return Outcome::Unparsed;
    };
    let tables = args[1]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| {
            let mut ti = TableInfo::default();
            ti.unmarshal_json(t.as_str().unwrap().as_bytes()).unwrap();
            (ti.name.l.clone(), Arc::new(ti))
        })
        .collect();
    let mut vars = SessionVars::new(Box::new(Acc));
    vars.current_db = sess["db"].as_str().unwrap().to_owned();
    vars.enable_plan_cache_for_param_limit = sess["param_limit"].as_bool().unwrap();
    vars.enable_plan_cache_for_subquery = sess["subquery"].as_bool().unwrap();
    vars.state.partition_prune_mode = if sess
        .get("static_prune")
        .is_some_and(|v| v.as_bool().unwrap())
    {
        "static".to_owned()
    } else {
        "dynamic".to_owned()
    };
    if let Some(fix) = sess.get("fix").and_then(Value::as_object) {
        for (k, v) in fix {
            vars.state
                .optimizer_fix_control
                .insert(k.parse().unwrap(), v.as_str().unwrap().to_owned());
        }
    }
    match is_ast_cacheable(&vars, &stmt, Some(&MockIs(tables))) {
        Ok((c, r)) => Outcome::Value(json!({"c": c, "r": r})),
        Err(e) => match blocked_by(&e) {
            Some(b) => Outcome::Blocked(b.to_owned()),
            None => panic!("{sql}: {e}"),
        },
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
        unreachable!("MockClient.send")
    }

    fn is_request_type_supported(&self, req_type: i64, sub_type: i64) -> bool {
        RequestTypeSupportedChecker.is_request_type_supported(req_type, sub_type)
    }
}

fn agg_expr_ctx(
    mode: i64,
    params: Option<&[Datum]>,
    use_cache: bool,
    wh: &Arc<StaticWarnHandler>,
) -> tidb_sessionctx::exprctx::ExprContextRef {
    let mut opts = vec![
        es::with_type_flags(tidb_types::context::DefaultStmtFlags),
        es::with_sql_mode(SQLMode(mode)),
        es::with_location(Some(utc())),
        es::with_current_db("test".to_owned()),
        es::with_warn_handler(Some(Arc::clone(wh) as _)),
    ];
    if let Some(params) = params {
        opts.push(es::with_param_list(params));
    }
    let ev = es::new_eval_context(opts);
    let tracker = new_plan_cache_tracker(None);
    if use_cache {
        tracker.enable_plan_cache();
    }
    es::new_expr_context(vec![
        es::with_eval_ctx(ev),
        es::with_plan_cache_tracker(Arc::new(tracker)),
        es::with_charset("utf8mb4".to_owned(), "utf8mb4_bin".to_owned()),
        es::with_default_collation_for_utf8mb4("utf8mb4_bin".to_owned()),
    ])
}

fn pc_tree(p: &dyn PhysicalPlan) -> Value {
    let mut o = serde_json::Map::new();
    o.insert("tp".into(), json!(p.tp()));
    let any = p.as_any();
    if let Some(tr) = any.downcast_ref::<PhysicalTableReader>()
        && let Some(tp) = &tr.table_plan
    {
        o.insert("tbl".into(), pc_tree(&**tp));
    } else if let Some(ir) = any.downcast_ref::<PhysicalIndexReader>()
        && let Some(ip) = ir.index_plans.last()
    {
        o.insert("idx".into(), pc_tree(&**ip));
    } else if let Some(ilu) = any.downcast_ref::<PhysicalIndexLookUpReader>() {
        if let Some(ip) = ilu.index_plans.last() {
            o.insert("idx".into(), pc_tree(&**ip));
        }
        if let Some(tp) = ilu.table_plans.last() {
            o.insert("tbl".into(), pc_tree(&**tp));
        }
    } else if let Some(imr) = any.downcast_ref::<PhysicalIndexMergeReader>() {
        let parts: Vec<Value> = imr
            .partial_plans_flat
            .iter()
            .filter_map(|pp| pp.last().map(|p| pc_tree(&**p)))
            .collect();
        o.insert("parts".into(), Value::Array(parts));
        if let Some(tp) = imr.table_plans.last() {
            o.insert("tbl".into(), pc_tree(&**tp));
        }
    }
    let kids = p.children().iter().map(|c| pc_tree(&**c)).collect();
    o.insert("children".into(), Value::Array(kids));
    Value::Object(o)
}

fn pc_format_ranges(rs: &[Range]) -> Vec<Value> {
    rs.iter()
        .map(|r| json!(String::from_utf8(r.string()).unwrap()))
        .collect()
}

fn pc_dump_ranges(p: &dyn PhysicalPlan) -> Value {
    fn walk(n: &dyn PhysicalPlan, out: &mut Vec<Value>) {
        let any = n.as_any();
        if let Some(ts) = any.downcast_ref::<PhysicalTableScan>() {
            out.push(json!({"tp": "TableScan", "ranges": pc_format_ranges(&ts.ranges)}));
        } else if let Some(is) = any.downcast_ref::<PhysicalIndexScan>() {
            out.push(json!({"tp": "IndexScan", "ranges": pc_format_ranges(&is.ranges)}));
        } else if let Some(pg) = any.downcast_ref::<PointGetPlan>() {
            if let Some(h) = &pg.handle {
                out.push(json!({"tp": "PointGet", "handle": h.to_string()}));
            } else {
                let vals: Vec<Value> = pg
                    .index_values
                    .iter()
                    .map(|v| json!(String::from_utf8(v.string()).unwrap()))
                    .collect();
                out.push(json!({"tp": "PointGet", "idx_vals": vals}));
            }
        } else if let Some(tr) = any.downcast_ref::<PhysicalTableReader>() {
            if let Some(tp) = &tr.table_plan {
                walk(&**tp, out);
            }
        } else if let Some(ir) = any.downcast_ref::<PhysicalIndexReader>() {
            if let Some(ip) = ir.index_plans.last() {
                walk(&**ip, out);
            }
        } else if let Some(ilu) = any.downcast_ref::<PhysicalIndexLookUpReader>()
            && let Some(ip) = ilu.index_plans.last()
        {
            walk(&**ip, out);
        } else if let Some(imr) = any.downcast_ref::<PhysicalIndexMergeReader>() {
            for pp in &imr.partial_plans_flat {
                if let Some(p) = pp.last() {
                    walk(&**p, out);
                }
            }
        }
        for c in n.children() {
            walk(&**c, out);
        }
    }
    let mut out = Vec::new();
    walk(p, &mut out);
    Value::Array(out)
}

fn run_agg_cache(args: &[Value]) -> Value {
    collate::set_new_collation_enabled_for_test(true);
    let tables: HashMap<String, Arc<TableInfo>> = args[0]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| {
            let mut ti = TableInfo::default();
            ti.unmarshal_json(t.as_str().unwrap().as_bytes()).unwrap();
            (ti.name.l.clone(), Arc::new(ti))
        })
        .collect();
    let is_arc: Arc<dyn InfoSchemaLookup> = Arc::new(MockIs(tables));
    let is = InfoSchemaHandle(Arc::clone(&is_arc));
    let sql = args[1].as_str().unwrap();
    let params_raw: Vec<Vec<i64>> = args[2]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| {
            row.as_array()
                .unwrap()
                .iter()
                .map(|v| v.as_i64().unwrap())
                .collect()
        })
        .collect();
    let params_list: Vec<Vec<Datum>> = params_raw
        .iter()
        .map(|row| row.iter().map(|&v| new_int_datum(v)).collect())
        .collect();

    let out = parse(sql, &ParseOptions::default()).expect("parse sql");
    let stmt = out.stmts.into_iter().next().expect("one stmt");

    let mut vars = SessionVars::new(Box::new(Acc));
    vars.enable_paging = true;
    vars.current_db = "test".to_owned();
    vars.enable_prepared_plan_cache = true;
    let mode = ModeOnlyFullGroupBy.0;
    vars.sql_mode = mode;
    let wh = Arc::new(new_static_warn_handler(0));

    // PREPARE phase (plan cache tracker not enabled yet).
    let (mut pc_stmt, _, _) = {
        let mut ctx = PlanCtx::new(&mut vars, agg_expr_ctx(mode, None, false, &wh));
        ctx.has_dirty_content = Some(Arc::new(|_| false));
        ctx.client = Some(Arc::new(MockClient));
        generate_plan_cache_stmt_with_ast(
            &mut ctx,
            true,
            sql,
            stmt,
            out.param_markers,
            &*is_arc,
            None,
        )
        .expect("generate_plan_cache_stmt_with_ast")
    };

    // EXECUTE #1: bind initial params, optimize, check cacheability & clone.
    let init_params = &params_list[0];
    vars.set_stmt_ctx(Arc::new(new_stmt_ctx()));
    vars.stmt_ctx_mut().plan_cache_tracker.enable_plan_cache();
    let init_exprs = tidb_planner::core::plan_cache::datums_to_const_exprs(init_params);
    let init_ectx = agg_expr_ctx(mode, Some(init_params), true, &wh);
    set_parameter_values_into_sctx(&mut vars, &*init_ectx.get_eval_ctx(), false, &init_exprs)
        .expect("set init params");

    let resolve_ctx = {
        let mut node = new_node_w(&mut pc_stmt.prepared_ast.stmt);
        let (_, res) = preprocess(
            &mut vars,
            &mut node,
            vec![
                Box::new(in_prepare),
                with_preprocessor_return(PreprocessorReturn {
                    info_schema: Some(is.clone()),
                    ..Default::default()
                }),
            ],
        );
        res.expect("preprocess");
        node.get_resolve_context()
    };
    let mut hint_processor = new_qb_hint_handler();
    hint_processor
        .accept(&pc_stmt.prepared_ast.stmt, Some(vars.stmt_ctx()))
        .expect("hints");

    vars.state.plan_id.0.store(0, Ordering::SeqCst);
    vars.state.plan_column_id.0.store(0, Ordering::SeqCst);
    vars.stmt_ctx_mut().in_prepared_plan_building = true;
    let mut builder = new_plan_builder(&[]);
    builder.init(&mut vars, Some(is), Some(Arc::new(hint_processor)));
    builder.raw_sql = sql.as_bytes();
    builder.resolve_ctx = Some(resolve_ctx);

    let final_plan: PhysicalPlanRef = {
        let mut ctx = PlanCtx::new(&mut vars, agg_expr_ctx(mode, Some(init_params), true, &wh));
        ctx.has_dirty_content = Some(Arc::new(|_| false));
        ctx.client = Some(Arc::new(MockClient));
        let p = builder
            .build(&mut ctx, &pc_stmt.prepared_ast.stmt)
            .expect("build");
        let flag = adjust_optimization_flags(ctx.vars, builder.get_opt_flag());
        let run = flag & !(FlagCollectPredicateColumnsPoint | FlagSyncWaitStatsLoadPoint);
        let (plan, _) = do_optimize_plan(&mut ctx, run, p).expect("do_optimize_plan");
        plan
    };
    vars.stmt_ctx_mut().in_prepared_plan_building = false;

    let (cacheable, reason) = is_plan_cacheable(&vars, &final_plan, init_params.len(), 0, false)
        .expect("is_plan_cacheable");
    // Under A3 (immutable Arc<dyn PhysicalPlan>), `instance_cacheable()` is the Rust
    // equivalent of Go's `CloneForPlanCache` success predicate (spec §3.3).
    let clone_ok = final_plan.instance_cacheable();

    let mut rebuilds = Vec::new();
    if cacheable && clone_ok {
        // Seal into an instance-level PlanCacheValue (A3) and verify heap sizing & immutability.
        let pcv = new_plan_cache_value(
            &final_plan,
            &tidb_types::field_name::NameSlice::new(),
            &[],
            &Default::default(),
        )
        .expect("new_plan_cache_value for cacheable agg plan");
        assert!(
            pcv.memory_usage() > 0,
            "{sql}: zero plan cache memory usage"
        );
        assert_eq!(
            pcv.memory_usage(),
            plan_cache_value_heap_size(&pcv),
            "{sql}: memory_usage mismatch"
        );
        let hash_before = plan_structure_hash(&*pcv.plan);

        for (idx, params) in params_list[1..].iter().enumerate() {
            vars.set_stmt_ctx(Arc::new(new_stmt_ctx()));
            vars.stmt_ctx_mut().plan_cache_tracker.enable_plan_cache();
            let param_exprs = tidb_planner::core::plan_cache::datums_to_const_exprs(params);
            let ectx = agg_expr_ctx(mode, Some(params), true, &wh);
            set_parameter_values_into_sctx(&mut vars, &*ectx.get_eval_ctx(), false, &param_exprs)
                .expect("set params");
            let mut ctx = PlanCtx::new(&mut vars, ectx);
            ctx.has_dirty_content = Some(Arc::new(|_| false));
            ctx.client = Some(Arc::new(MockClient));

            match rebuild_plan4_cached_plan(&mut ctx, &pcv.plan).expect("rebuild") {
                Some(rebuilt) => {
                    if params_raw[idx + 1] == params_raw[0] {
                        assert!(
                            Arc::ptr_eq(&rebuilt, &pcv.plan),
                            "{sql}: unchanged params must reuse cached plan with zero copy"
                        );
                    }
                    assert_eq!(
                        plan_structure_hash(&*pcv.plan),
                        hash_before,
                        "{sql}: cached plan mutated by rebuild"
                    );
                    rebuilds.push(json!({
                        "ok": true,
                        "ranges": pc_dump_ranges(&*rebuilt),
                    }));
                }
                None => {
                    assert_eq!(
                        plan_structure_hash(&*pcv.plan),
                        hash_before,
                        "{sql}: cached plan mutated by failed rebuild"
                    );
                    rebuilds.push(json!({"ok": false, "ranges": null}));
                }
            }
        }
    }

    json!({
        "tree": pc_tree(&*final_plan),
        "cacheable": cacheable,
        "reason": reason,
        "clone_ok": clone_ok,
        "init_ranges": pc_dump_ranges(&*final_plan),
        "rebuilds": rebuilds,
    })
}

#[test]
fn govec_plancache() {
    let path = format!(
        "{}/tests/vectors/v8.5.8/{GO_TARGET}/plancache.jsonl.gz",
        env!("CARGO_MANIFEST_DIR")
    );
    let mut gz = flate2::read::GzDecoder::new(std::fs::File::open(&path).expect("vectors"));
    let mut text = String::new();
    gz.read_to_string(&mut text).unwrap();
    let mut lines = text.lines();
    let header: Value = serde_json::from_str(lines.next().unwrap()).unwrap();
    assert_eq!(header["domain"], "plancache");
    let (mut matched, mut unparsed, mut fails) = (0, Vec::new(), Vec::new());
    let mut blocked: BTreeMap<String, Vec<String>> = BTreeMap::new();
    let mut n = 0;
    let (mut types_matched, mut types_fails) = (0, Vec::new());
    let (mut agg_matched, mut agg_fails) = (0, Vec::new());
    for line in lines {
        n += 1;
        let rec: Value = serde_json::from_str(line).unwrap();
        let args = rec["args"].as_array().unwrap();
        if rec["op"] == "types_compat" {
            let got = check_types_compatibility4_pc(&field_types(&args[0]), &field_types(&args[1]));
            if Value::Bool(got) == rec["out"] {
                types_matched += 1;
            } else {
                types_fails.push(format!("{args:?}: go {}, got {got}", rec["out"]));
            }
            continue;
        }
        if rec["op"] == "agg_cache" {
            assert!(
                rec["err"].is_null(),
                "Go error in agg_cache: {}",
                rec["err"]
            );
            let got = run_agg_cache(args);
            if got == rec["out"] {
                agg_matched += 1;
            } else {
                agg_fails.push(format!(
                    "{}\n    go  {}\n    got {got}",
                    args[1], rec["out"]
                ));
            }
            continue;
        }
        let sql = args[2].as_str().unwrap();
        if rec["out"].get("parse").is_some() {
            // Go does not parse it either: nothing to compare.
            continue;
        }
        match run(args) {
            Outcome::Unparsed => unparsed.push(sql.to_string()),
            Outcome::Blocked(b) => blocked.entry(b).or_default().push(sql.to_string()),
            Outcome::Value(got) if got == rec["out"] => matched += 1,
            Outcome::Value(got) => fails.push(format!(
                "{sql} {}\n    go  {}\n    got {got}",
                args[0], rec["out"]
            )),
        }
    }
    assert_eq!(n as u64, header["records"].as_u64().unwrap());
    eprintln!("plancache types_compat: {types_matched} matched");
    assert!(
        types_fails.is_empty(),
        "{} types_compat records differ:\n{}",
        types_fails.len(),
        types_fails.join("\n")
    );
    eprintln!("plancache agg_cache: {agg_matched} matched");
    assert!(
        agg_fails.is_empty(),
        "{} agg_cache records differ:\n{}",
        agg_fails.len(),
        agg_fails.join("\n")
    );
    eprintln!(
        "plancache: {matched} matched, {} blocked ({}), {} not parsed by the Rust parser",
        blocked.values().map(Vec::len).sum::<usize>(),
        blocked
            .iter()
            .map(|(b, v)| format!("{b}: {}", v.len()))
            .collect::<Vec<_>>()
            .join(", "),
        unparsed.len()
    );
    assert!(
        fails.is_empty(),
        "{} of {n} records differ:\n{}",
        fails.len(),
        fails.join("\n")
    );
    assert_eq!(
        unparsed.len(),
        EXPECTED_UNPARSED,
        "Go parses, Rust does not: {unparsed:?}"
    );
    let counts: BTreeMap<&str, usize> =
        blocked.iter().map(|(b, v)| (b.as_str(), v.len())).collect();
    assert_eq!(
        counts,
        BTreeMap::from(EXPECTED_BLOCKED),
        "blocked records: {blocked:?}"
    );
}
