//! Replays the govec `funcdep` vectors (tidb-rs-tracker `govec/domains/funcdep.go` and
//! `funcdep_extract.go`): functional dependency graph (`pkg/planner/funcdep/fd_graph.go`,
//! Part 1) and logical operator `ExtractFD` / `FDToString` (`specs/D09.14-funcdep/spec.md`
//! Part 2) against Go TiDB v8.5.8.
//!
//! `GOVEC_FUNCDEP_FILES` (comma-separated paths) replays extra artifacts as well.

use std::io::Read;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;
use std::sync::atomic::Ordering;

use serde_json::{Map, Value, json};
use tidb_base::Error;
use tidb_base::contextutil::{StaticWarnHandler, new_static_warn_handler};
use tidb_base::gostd::time::utc;
use tidb_base::intset::{FastIntSet, new_fast_int_set};
use tidb_base::mysql::SQLMode;
use tidb_kv::checker::RequestTypeSupportedChecker;
use tidb_kv::kv::{Client, ClientSendOption, Request, Response};
use tidb_model::TableInfo;
use tidb_parser::model::CIStr;
use tidb_parser::{ParseOptions, parse};
use tidb_planner::PlanCtx;
use tidb_planner::base::{self as pbase, LogicalOptRule};
use tidb_planner::core::plan_cache_utils::InfoSchemaLookup;
use tidb_planner::core::planbuilder::new_plan_builder;
use tidb_planner::core::preprocess::{
    InfoSchemaHandle, PreprocessorReturn, preprocess, with_preprocessor_return,
};
use tidb_planner::core::resolve::new_node_w;
use tidb_planner::core::rule_column_pruning::ColumnPruner;
use tidb_planner::core::rule_decorrelate::DecorrelateSolver;
use tidb_planner::core::rule_predicate_push_down::PPDSolver;
use tidb_planner::core::stringer::fd_to_string;
use tidb_planner::funcdep::{ArgOpts, FDSet, find_common_equiv_classes};
use tidb_planner::util::optimizetrace::default_logical_optimize_option;
use tidb_sessionctx::exprstatic as es;
use tidb_sessionctx::variable::session::{GlobalVarAccessor, SessionVars};
use tidb_types::collate;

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
    wh: &Arc<StaticWarnHandler>,
    user_vars: Arc<tidb_sessionctx::variable::uservars::UserVars>,
) -> tidb_sessionctx::exprctx::ExprContextRef {
    let static_sv = Arc::new(tidb_sessionctx::expropt::StaticExprSessionVars::new(
        Arc::clone(&user_vars),
        "utf8mb4".to_owned(),
        "utf8mb4_bin".to_owned(),
    ));
    let ev = es::new_eval_context(vec![
        es::with_type_flags(tidb_types::context::DefaultStmtFlags),
        es::with_sql_mode(SQLMode(0)),
        es::with_location(Some(utc())),
        es::with_current_db("test".to_owned()),
        es::with_warn_handler(Some(Arc::clone(wh) as _)),
        es::with_user_vars_reader(user_vars),
        es::with_optional_property(vec![Arc::new(
            tidb_sessionctx::expropt::new_session_vars_provider(static_sv),
        )]),
    ]);
    es::new_expr_context(vec![
        es::with_eval_ctx(ev),
        es::with_charset("utf8mb4".to_owned(), "utf8mb4_bin".to_owned()),
        es::with_default_collation_for_utf8mb4("utf8mb4_bin".to_owned()),
    ])
}

fn exec_extract_fd(tables: &Arc<Tables>, args: &[Value]) -> Value {
    collate::set_new_collation_enabled_for_test(true);
    let sql = args[1].as_str().expect("sql");
    let opts = &args[2];
    let out = parse(sql, &ParseOptions::default()).unwrap_or_else(|e| panic!("parse {sql}: {e}"));
    let mut stmt = out.stmts.into_iter().next().expect("stmt");

    let mut vars = SessionVars::new(Box::new(Acc));
    vars.current_db = "test".to_owned();
    vars.sql_mode = 0;
    vars.optimizer_enable_new_only_full_group_by_check = false;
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
        res.unwrap_or_else(|e| panic!("preprocess {sql}: {e}"));
        node.get_resolve_context()
    };

    vars.state.plan_id.0.store(0, Ordering::SeqCst);
    vars.state.plan_column_id.0.store(0, Ordering::SeqCst);
    vars.state.map_hash_code_to_unique_id_4_extended_col.clear();
    let mut builder = new_plan_builder(&[]);
    builder.init(&mut vars, Some(is), None);
    builder.raw_sql = sql.as_bytes();
    builder.resolve_ctx = Some(resolve_ctx);

    let wh = Arc::new(new_static_warn_handler(0));
    let expr_ctx = new_expr_ctx(&wh, Arc::clone(&vars.state.user_vars));
    let mut ctx = PlanCtx::new(&mut vars, expr_ctx);
    ctx.client = Some(Arc::new(MockClient));
    ctx.has_dirty_content = Some(Arc::new(|_| false));

    let mut lp = builder
        .build(&mut ctx, &stmt)
        .unwrap_or_else(|e| panic!("build {sql}: {e}"));
    let opt = default_logical_optimize_option();
    if let Some(rules) = opts.get("rules").and_then(Value::as_array) {
        for r in rules {
            let name = r.as_str().expect("rule name");
            let rule: &dyn LogicalOptRule = match name {
                "ppd" => &PPDSolver,
                "column_prune" => &ColumnPruner,
                "decorrelate" => &DecorrelateSolver,
                other => panic!("unknown extract_fd rule {other}"),
            };
            lp = rule
                .optimize(&mut ctx, lp, &opt)
                .unwrap_or_else(|e| panic!("rule {name} on {sql}: {e}"))
                .0;
        }
    }
    let fds = pbase::extract_fd(&mut ctx, lp).unwrap_or_else(|e| panic!("extract_fd {sql}: {e}"));
    let skip_tree = opts
        .get("skip_tree")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let tree = if skip_tree {
        String::new()
    } else {
        fd_to_string(&ctx.arena, lp)
    };
    json!({
        "fd": snapshot_fd(&fds, Vec::new()),
        "tree": tree,
    })
}

fn exec_op(op: &str, args: &[Value], tables: Option<&Arc<Tables>>) -> Value {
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
        "extract_fd" => exec_extract_fd(tables.expect("tables record precedes extract_fd"), args),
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
    let mut tables: Option<Arc<Tables>> = None;
    let mut fails = Vec::new();
    let mut n = 0usize;
    for line in lines {
        n += 1;
        let rec: Value = serde_json::from_str(line).unwrap();
        let args = rec["args"].as_array().cloned().unwrap_or_default();
        let op = rec["op"].as_str().unwrap().to_string();
        if op == "tables" {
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
        let go_panicked = rec["err"]["name"] == "panic";
        let got = if go_panicked {
            let prev = std::panic::take_hook();
            std::panic::set_hook(Box::new(|_| {}));
            let r = catch_unwind(AssertUnwindSafe(|| exec_op(&op, &args, tables.as_ref())));
            std::panic::set_hook(prev);
            r
        } else {
            catch_unwind(AssertUnwindSafe(|| exec_op(&op, &args, tables.as_ref())))
        };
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
