//! Multi-threaded 147-column wide-table optimizer benchmark (Colopl `QuestMaster` shape).
//!
//! Measures single- and multi-threaded `parse + optimize_stmt` throughput and scaling efficiency
//! (`QPS(t) / (t * QPS(1))`) for `SELECT QuestMaster.* FROM QuestMaster WHERE locationId IN (...) ORDER BY questId`
//! when all worker threads share the same `InfoSchema` `Arc<TableInfo>`.
//!
//! Usage:
//!   cargo run --release -p tidb-planner --example wide_table_opt_bench -- [--secs 3] [--threads 1,2,4,8]

#![allow(clippy::disallowed_methods)]

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Barrier};
use std::time::{Duration, Instant};

use tidb_base::Error;
use tidb_base::gostd::time::utc;
use tidb_base::mysql::{NotNullFlag, PriKeyFlag, TypeLong, TypeLonglong, TypeVarchar};
use tidb_kv::checker::RequestTypeSupportedChecker;
use tidb_kv::kv::{Client, ClientSendOption, Request, Response};
use tidb_model::{ColumnInfo, IndexColumn, IndexInfo, StatePublic, TableInfo};
use tidb_parser::model::CIStr;
use tidb_parser::types::FieldType;
use tidb_parser::{ParseOptions, parse};
use tidb_planner::PlanCtx;
use tidb_planner::core::optimizer::{adjust_optimization_flags, logical_optimize, post_optimize};
use tidb_planner::core::plan_cache_utils::InfoSchemaLookup;
use tidb_planner::core::planbuilder::new_plan_builder;
use tidb_planner::core::preprocess::{
    InfoSchemaHandle, PreprocessorReturn, preprocess, with_domain_info_schema,
    with_preprocessor_return,
};
use tidb_planner::core::resolve::new_node_w;
use tidb_planner::optimize::optimize_stmt;
use tidb_sessionctx::exprstatic as es;
use tidb_sessionctx::stmtctx::new_stmt_ctx_with_time_zone;
use tidb_sessionctx::variable::session::{GlobalVarAccessor, SessionVars};

const NUM_COLS: usize = 147;
const SQL: &str =
    "SELECT QuestMaster.* FROM QuestMaster WHERE locationId IN (101, 102, 103) ORDER BY questId";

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

struct MockClient;
impl Client for MockClient {
    fn send(
        &self,
        _: &tidb_kv::Context,
        _: &Request,
        _: Option<tidb_kv::kv::OptionValue>,
        _: &ClientSendOption,
    ) -> Box<dyn Response> {
        unreachable!("MockClient::send")
    }
    fn is_request_type_supported(&self, req_type: i64, sub_type: i64) -> bool {
        RequestTypeSupportedChecker.is_request_type_supported(req_type, sub_type)
    }
}

#[derive(Clone)]
struct WideTableIS {
    tbl: Arc<TableInfo>,
}

impl InfoSchemaLookup for WideTableIS {
    fn table_by_name(&self, schema: &CIStr, table: &CIStr) -> Result<Arc<TableInfo>, Error> {
        if schema.l == "test" && table.l == "questmaster" {
            return Ok(Arc::clone(&self.tbl));
        }
        Err(tidb_base::errors::new(format!(
            "table {}.{} not found",
            schema.o, table.o
        )))
    }
    fn table_by_id(&self, id: i64) -> Result<Option<Arc<TableInfo>>, Error> {
        Ok((id == self.tbl.id).then(|| Arc::clone(&self.tbl)))
    }
    fn schema_name_by_id(&self, _id: i64) -> Option<CIStr> {
        Some(CIStr::new("test"))
    }
    fn schema_meta_version(&self) -> i64 {
        1
    }
    fn snapshot(&self) -> Arc<dyn InfoSchemaLookup> {
        Arc::new(self.clone())
    }
}

fn make_quest_master_table() -> Arc<TableInfo> {
    let mut cols = Vec::with_capacity(NUM_COLS);
    for i in 0..NUM_COLS {
        let id = (i + 1) as i64;
        let (name, mut ft) = if i == 0 {
            let mut ft = FieldType::new(TypeLonglong);
            ft.set_flag(PriKeyFlag | NotNullFlag);
            ("questId".to_owned(), ft)
        } else if i == 1 {
            let mut ft = FieldType::new(TypeLonglong);
            ft.set_flag(NotNullFlag);
            ("locationId".to_owned(), ft)
        } else if i % 3 == 0 {
            let mut ft = FieldType::new(TypeVarchar);
            ft.set_flen(64);
            ft.set_charset("utf8mb4");
            ft.set_collate("utf8mb4_bin");
            (format!("col_{i:03}"), ft)
        } else {
            (format!("col_{i:03}"), FieldType::new(TypeLong))
        };
        if ft.get_charset().is_empty() {
            ft.set_charset("binary");
            ft.set_collate("binary");
        }
        cols.push(Arc::new(ColumnInfo {
            id,
            name: CIStr::new(&name),
            offset: i as isize,
            field_type: ft,
            state: StatePublic,
            ..Default::default()
        }));
    }
    let idx_location = Arc::new(IndexInfo {
        id: 1,
        name: CIStr::new("idx_location"),
        table: CIStr::new("QuestMaster"),
        columns: Some(vec![IndexColumn {
            name: CIStr::new("locationId"),
            offset: 1,
            length: -1,
            use_changing_type: false,
        }]),
        state: StatePublic,
        ..Default::default()
    });
    Arc::new(TableInfo {
        id: 100,
        name: CIStr::new("QuestMaster"),
        columns: Some(cols),
        indices: Some(vec![idx_location]),
        pk_is_handle: true,
        state: StatePublic,
        version: 5,
        max_column_id: NUM_COLS as i64,
        ..Default::default()
    })
}

fn run_one_query(
    vars: &mut SessionVars,
    is: &WideTableIS,
    client: &Arc<dyn Client>,
    opts: &ParseOptions,
) {
    let mut stmt = parse(SQL, opts).expect("parse").stmts.remove(0);
    vars.set_stmt_ctx(Arc::new(new_stmt_ctx_with_time_zone(utc())));
    let ev = es::new_eval_context(vec![]);
    let expr_ctx = es::new_expr_context(vec![es::with_eval_ctx(ev)]);
    let mut ctx = PlanCtx::new(vars, expr_ctx);
    ctx.client = Some(Arc::clone(client));
    ctx.has_dirty_content = Some(Arc::new(|_| false));
    let mut node = new_node_w(&mut stmt);
    let (plan, names) = optimize_stmt(&mut ctx, &mut node, is, None).expect("optimize_stmt");
    std::hint::black_box((plan, names));
}

fn bench_threads(
    shared_is: Option<&Arc<WideTableIS>>,
    threads: usize,
    duration: Duration,
) -> (f64, f64) {
    let stop = Arc::new(AtomicBool::new(false));
    let start_barrier = Arc::new(Barrier::new(threads + 1));
    let mut handles = Vec::with_capacity(threads);

    for _ in 0..threads {
        let is = match shared_is {
            Some(s) => Arc::clone(s),
            None => Arc::new(WideTableIS {
                tbl: make_quest_master_table(),
            }),
        };
        let client: Arc<dyn Client> = Arc::new(MockClient);
        let stop = Arc::clone(&stop);
        let barrier = Arc::clone(&start_barrier);
        handles.push(std::thread::spawn(move || {
            let mut vars = SessionVars::new(Box::new(DummyGlobals));
            vars.current_db = "test".to_owned();
            let opts = ParseOptions::default();
            for _ in 0..10 {
                run_one_query(&mut vars, &is, &client, &opts);
            }
            barrier.wait();
            let mut count: u64 = 0;
            while !stop.load(Ordering::Relaxed) {
                run_one_query(&mut vars, &is, &client, &opts);
                count += 1;
            }
            count
        }));
    }

    start_barrier.wait();
    let t0 = Instant::now();
    std::thread::sleep(duration);
    stop.store(true, Ordering::Relaxed);
    let total: u64 = handles.into_iter().map(|h| h.join().unwrap()).sum();
    let elapsed = t0.elapsed().as_secs_f64();
    let total_qps = total as f64 / elapsed;
    (total_qps, total_qps / threads as f64)
}

fn run_breakdown(is: &Arc<WideTableIS>, iters: usize) {
    let mut vars = SessionVars::new(Box::new(DummyGlobals));
    vars.current_db = "test".to_owned();
    let client: Arc<dyn Client> = Arc::new(MockClient);
    let opts = ParseOptions::default();

    let mut t_parse = 0u128;
    let mut t_setup = 0u128;
    let mut t_prep = 0u128;
    let mut t_build = 0u128;
    let mut t_log = 0u128;
    let mut t_derive = 0u128;
    let mut t_props = 0u128;
    let mut t_fbt = 0u128;
    let mut t_resolve = 0u128;
    let mut t_cost = 0u128;
    let mut t_post = 0u128;
    let mut t_drop = 0u128;

    for i in 0..(iters + 20) {
        let s0 = Instant::now();
        let mut stmt = parse(SQL, &opts).expect("parse").stmts.remove(0);
        let s1 = Instant::now();
        vars.set_stmt_ctx(Arc::new(new_stmt_ctx_with_time_zone(utc())));
        let ev = es::new_eval_context(vec![]);
        let expr_ctx = es::new_expr_context(vec![es::with_eval_ctx(ev)]);
        let mut ctx = PlanCtx::new(&mut vars, expr_ctx);
        ctx.client = Some(Arc::clone(&client));
        ctx.has_dirty_content = Some(Arc::new(|_| false));
        let mut node = new_node_w(&mut stmt);
        let s2 = Instant::now();
        let (_, err) = preprocess(
            ctx.vars,
            &mut node,
            vec![
                with_preprocessor_return(PreprocessorReturn {
                    info_schema: Some(InfoSchemaHandle(is.snapshot())),
                    ..Default::default()
                }),
                with_domain_info_schema(is.snapshot()),
            ],
        );
        err.expect("preprocess");
        let s3 = Instant::now();
        let mut builder = new_plan_builder(&[]);
        builder.init(ctx.vars, Some(InfoSchemaHandle(is.snapshot())), None);
        builder.resolve_ctx = Some(node.get_resolve_context());
        let p = builder.build(&mut ctx, node.node).expect("build");
        let flag = adjust_optimization_flags(ctx.vars, builder.get_opt_flag());
        let s4 = Instant::now();
        let logic = logical_optimize(&mut ctx, flag, p).expect("logical_optimize");
        let s5 = Instant::now();
        tidb_planner::logicalop::base_logical_plan::recursive_derive_stats(&mut ctx, logic, &[])
            .expect("derive_stats");
        let s5a = Instant::now();
        tidb_planner::core::property_cols_prune::prepare_possible_properties(&mut ctx, logic);
        let s5b = Instant::now();
        let prop = tidb_planner::property::PhysicalProperty {
            task_tp: tidb_planner::property::RootTaskType,
            expected_cnt: f64::MAX,
            ..Default::default()
        };
        let opt = tidb_planner::util::optimizetrace::default_physical_optimize_option();
        let mut memo = tidb_planner::logicalop::base_logical_plan::TaskMap::new();
        let mut counter = tidb_sessionctx::planbase::PlanCounterTp(-1);
        let (t, _) = tidb_planner::base::find_best_task(
            &mut ctx,
            logic,
            &mut memo,
            &prop,
            &mut counter,
            &opt,
        )
        .expect("find_best_task");
        drop(memo);
        let s5c = Instant::now();
        let mut phys = match t {
            tidb_planner::core::task_base::Task::Root(mut rt) => rt.take_plan().expect("plan"),
            _ => panic!("expected root task"),
        };
        tidb_planner::physicalop::make_mut_plan(&mut phys)
            .resolve_indices(&ctx)
            .expect("resolve_indices");
        let s5d = Instant::now();
        let _cost = tidb_planner::core::plan_cost_ver2::get_plan_cost_impl(
            &ctx,
            &*phys,
            tidb_planner::property::RootTaskType,
            &tidb_planner::util::optimizetrace::new_default_plan_cost_option(),
        )
        .expect("plan_cost");
        let s6 = Instant::now();
        let final_plan = post_optimize(&mut ctx, phys).expect("post_optimize");
        let s7 = Instant::now();
        drop(final_plan);
        drop(ctx);
        let s8 = Instant::now();

        if i >= 20 {
            t_parse += (s1 - s0).as_nanos();
            t_setup += (s2 - s1).as_nanos();
            t_prep += (s3 - s2).as_nanos();
            t_build += (s4 - s3).as_nanos();
            t_log += (s5 - s4).as_nanos();
            t_derive += (s5a - s5).as_nanos();
            t_props += (s5b - s5a).as_nanos();
            t_fbt += (s5c - s5b).as_nanos();
            t_resolve += (s5d - s5c).as_nanos();
            t_cost += (s6 - s5d).as_nanos();
            t_post += (s7 - s6).as_nanos();
            t_drop += (s8 - s7).as_nanos();
        }
    }
    let t_phys = t_derive + t_props + t_fbt + t_resolve + t_cost;
    let total = (t_parse + t_setup + t_prep + t_build + t_log + t_phys + t_post + t_drop) as f64;
    let n = iters as f64;
    println!("Phase breakdown ({iters} iters, single-threaded):");
    for (name, ns) in [
        ("parse", t_parse),
        ("ctx_setup", t_setup),
        ("preprocess", t_prep),
        ("build_logical", t_build),
        ("logical_opt", t_log),
        ("  derive_stats", t_derive),
        ("  prep_props", t_props),
        ("  find_best", t_fbt),
        ("  resolve_idx", t_resolve),
        ("  plan_cost", t_cost),
        ("physical_opt", t_phys),
        ("post_opt", t_post),
        ("drop_arena", t_drop),
    ] {
        let us = ns as f64 / n / 1000.0;
        let pct = ns as f64 / total * 100.0;
        println!("  {name:<15} {us:7.1} us/q  ({pct:5.1}%)");
    }
    println!(
        "  {:<15} {:7.1} us/q  (100.0%)",
        "TOTAL",
        total / n / 1000.0
    );
}

fn calibrate_cpu(threads: usize, duration: Duration) -> (f64, f64) {
    let stop = Arc::new(AtomicBool::new(false));
    let start_barrier = Arc::new(Barrier::new(threads + 1));
    let mut handles = Vec::with_capacity(threads);
    for tid in 0..threads {
        let stop = Arc::clone(&stop);
        let barrier = Arc::clone(&start_barrier);
        handles.push(std::thread::spawn(move || {
            barrier.wait();
            let mut x: u64 = 0x9e37_79b9_7f4a_7c15 ^ (tid as u64);
            let mut iters: u64 = 0;
            while !stop.load(Ordering::Relaxed) {
                for _ in 0..1024 {
                    x = x
                        .wrapping_mul(6364136223846793005)
                        .wrapping_add(1442695040888963407);
                    x ^= x >> 33;
                }
                iters += 1;
            }
            std::hint::black_box(x);
            iters
        }));
    }
    start_barrier.wait();
    let t0 = Instant::now();
    std::thread::sleep(duration);
    stop.store(true, Ordering::Relaxed);
    let total: u64 = handles.into_iter().map(|h| h.join().unwrap()).sum();
    let elapsed = t0.elapsed().as_secs_f64();
    let total_rate = total as f64 / elapsed;
    (total_rate, total_rate / threads as f64)
}

fn main() {
    let mut secs: u64 = 2;
    let mut thread_counts: Vec<usize> = vec![1, 2, 4, 8];
    let mut compare_private = false;
    let mut breakdown = false;
    let mut calibrate = false;
    let args: Vec<String> = std::env::args().skip(1).collect();
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--secs" => {
                i += 1;
                secs = args[i].parse().expect("valid --secs");
            }
            "--threads" => {
                i += 1;
                thread_counts = args[i]
                    .split(',')
                    .map(|s| s.parse().expect("valid thread count"))
                    .collect();
            }
            "--compare-private" => {
                compare_private = true;
            }
            "--breakdown" => {
                breakdown = true;
            }
            "--calibrate" => {
                calibrate = true;
            }
            other => panic!("unknown arg: {other}"),
        }
        i += 1;
    }

    let is = Arc::new(WideTableIS {
        tbl: make_quest_master_table(),
    });
    let dur = Duration::from_secs(secs);

    if breakdown {
        run_breakdown(&is, 2000);
    }

    if calibrate {
        println!("Pure-CPU scaling calibration (no shared memory, 1s/step):");
        let mut base = None;
        for &t in &thread_counts {
            let (total, per) = calibrate_cpu(t, Duration::from_secs(1));
            let b = *base.get_or_insert(per);
            println!(
                "  t={t:<2}  total={total:11.0} kops/s  per_core={per:10.0}  scaling={:5.1}%",
                per / b * 100.0
            );
        }
    }

    println!("Wide-table optimizer bench [SHARED TableInfo] ({NUM_COLS} cols, {secs}s/step)");
    let mut base_per_thread = None;
    for &t in &thread_counts {
        let (total_qps, per_thread) = bench_threads(Some(&is), t, dur);
        let base = *base_per_thread.get_or_insert(per_thread);
        let scaling = per_thread / base * 100.0;
        println!(
            "  t={t:<2}  total={total_qps:9.1} qps  per_core={per_thread:8.1} qps  scaling={scaling:5.1}%"
        );
    }

    if compare_private {
        println!(
            "Wide-table optimizer bench [PRIVATE TableInfo per thread] ({NUM_COLS} cols, {secs}s/step)"
        );
        let mut base_per_thread = None;
        for &t in &thread_counts {
            let (total_qps, per_thread) = bench_threads(None, t, dur);
            let base = *base_per_thread.get_or_insert(per_thread);
            let scaling = per_thread / base * 100.0;
            println!(
                "  t={t:<2}  total={total_qps:9.1} qps  per_core={per_thread:8.1} qps  scaling={scaling:5.1}%"
            );
        }
    }
}
