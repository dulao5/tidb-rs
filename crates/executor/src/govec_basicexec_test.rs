//! Replays the govec `basicexec` vectors (tidb-rs-tracker `govec/domains/basicexec.go`): the
//! limit, selection and table dual executors (D12.2) built by the executor builder from
//! physical plans and run Open-Next-Close as Go's `executor_required_rows_test.go` runs
//! them, and `LimitExec.adjustRequiredRows` on its boundaries.
//!
//! As in Go, the child of the limit and the selection is the table dual executor the
//! builder built for the plan's child, replaced by a data source that returns, on each
//! `Next`, min(required rows, rows left) rows (Go's `requiredRowsDataSource`).

use std::io::Read;
use std::sync::Arc;

use async_trait::async_trait;
use parking_lot::Mutex;
use serde_json::{Value, json};
use tidb_base::Error;
use tidb_base::mysql::TypeLonglong;
use tidb_chunk::chunk::Chunk;
use tidb_expression::expression::Expr;
use tidb_expression::schema::new_schema;
use tidb_expression::{Column, Constant, ExprRef, Schema};
use tidb_memory::tracker::new_tracker;
use tidb_planner::PhysicalPlan;
use tidb_planner::core::physical_plans::{PhysicalLimit, PhysicalSelection, PhysicalTableDual};
use tidb_planner::property::stats_info::StatsInfo;
use tidb_types::datum::new_int_datum;
use tidb_types::field_type::new_field_type;

use crate::adapter::TelemetryInfo;
use crate::adapter::tests::MockSession;
use crate::builder::new_executor_builder;
use crate::exec::ExecCtx;
use crate::glue::{Plan, SessionContext};
use crate::internal::exec::executor::{
    self as exec, BaseExecutorV2, Executor, new_base_executor, new_base_executor_v2,
};
use crate::select::{LimitExec, new_max_one_row_exec};

const GO_TARGET: &str = if cfg!(target_arch = "x86_64") {
    "amd64"
} else if cfg!(target_arch = "aarch64") {
    "arm64"
} else {
    "unsupported"
};

/// Go's `defaultCtx()` of `executor_required_rows_test.go` with `MaxChunkSize = max`.
fn ctx_with_max(max: i64) -> MockSession {
    let mut ctx = MockSession::new(1);
    let vars = &mut ctx.vars;
    vars.init_chunk_size = 32;
    vars.max_chunk_size = max;
    let quota = vars.mem_quota_query;
    vars.stmt_ctx_mut().mem_tracker = Some(new_tracker(-1, quota));
    vars.snapshot_ts = 1;
    ctx
}

/// `n` BIGINT columns (UniqueID i+1, Index i).
fn schema(n: usize) -> Schema {
    new_schema(
        (0..n)
            .map(|i| {
                Arc::new(Column {
                    unique_id: i as i64 + 1,
                    index: i as isize,
                    ret_type: Arc::new(new_field_type(TypeLonglong)),
                    ..Column::default()
                })
            })
            .collect(),
    )
}

fn stats() -> Arc<StatsInfo> {
    Arc::new(StatsInfo {
        row_count: 1.0,
        ..StatsInfo::default()
    })
}

fn dual(schema: Schema, row_count: isize) -> Plan {
    let mut d = PhysicalTableDual {
        row_count,
        ..PhysicalTableDual::default()
    };
    d.set_schema(schema);
    d.sp.base.plan.set_stats(Some(stats()));
    Arc::new(d)
}

/// The value of row `i`, column `col` (`None` for NULL).
type ValueFn = Box<dyn Fn(usize, usize) -> Option<i64> + Send>;

/// Go's `requiredRowsDataSource` (the govec `beSource`).
struct Source {
    base: BaseExecutorV2,
    total: usize,
    count: usize,
    val: ValueFn,
    returned: Arc<Mutex<Vec<usize>>>,
}

#[async_trait]
impl Executor for Source {
    // glue: Go reflect.TypeOf(e).String() for Next tracing span name
    fn go_type_name(&self) -> &'static str {
        "*test.Source"
    }

    fn base(&self) -> &BaseExecutorV2 {
        &self.base
    }
    fn base_mut(&mut self) -> &mut BaseExecutorV2 {
        &mut self.base
    }
    async fn open(&mut self, _ctx: &ExecCtx) -> Result<(), Error> {
        Ok(())
    }
    async fn next(&mut self, _ctx: &ExecCtx, req: &mut Chunk) -> Result<(), Error> {
        req.reset();
        let mut n = 0;
        if self.count <= self.total {
            n = req.required_rows().min(self.total - self.count);
            for i in 0..n {
                for c in 0..req.num_cols() {
                    match (self.val)(self.count + i, c) {
                        Some(v) => req.append_int64(c, v),
                        None => req.append_null(c),
                    }
                }
            }
            self.count += n;
        }
        self.returned.lock().push(n);
        Ok(())
    }
    async fn close(&mut self) -> Result<(), Error> {
        Ok(())
    }
}

/// Builds `p`, replaces the child by a source, runs Open, a Next per required rows, Close.
async fn run(
    sctx: &mut MockSession,
    p: &Plan,
    child_schema: Schema,
    total: usize,
    val: ValueFn,
    required: &[i64],
    max: usize,
) -> Result<Value, Error> {
    let mut b = new_executor_builder(&*sctx, None, Arc::new(TelemetryInfo::default()));
    let Some(mut e) = b.build(sctx, Some(p)).await else {
        return Err(b.err.expect("no executor without an error"));
    };
    let returned = Arc::new(Mutex::new(Vec::new()));
    // The base of the built table dual: its schema, init cap 0 (its row count).
    let mut base = new_base_executor_v2(
        sctx.get_session_vars(),
        &sctx.sql_killer(),
        Some(child_schema),
        0,
        Vec::new(),
    );
    base.alloc.set_init_cap(0);
    e.set_all_children(vec![Box::new(Source {
        base,
        total,
        count: 0,
        val,
        returned: Arc::clone(&returned),
    })]);
    let ctx = ExecCtx::new(sctx.vars.stmt_ctx_arc());
    e.open(&ctx).await?;
    let mut chk = exec::new_first_chunk(e.as_ref());
    let mut next = Vec::new();
    for &r in required {
        chk.set_required_rows(r as isize, max);
        e.next(&ctx, &mut chk).await?;
        let vals: Vec<Value> = (0..chk.num_rows())
            .map(|i| {
                let row = chk.get_row(i);
                if row.is_null(0) {
                    Value::Null
                } else {
                    json!(row.get_int64(0))
                }
            })
            .collect();
        next.push(Value::Array(vals));
    }
    e.close().await?;
    let ds = returned.lock().clone();
    Ok(json!({"next": next, "ds": ds}))
}

fn ints(v: &Value) -> Vec<i64> {
    v.as_array()
        .map(|a| a.iter().map(|x| x.as_i64().unwrap()).collect())
        .unwrap_or_default()
}

async fn limit(cfg: &Value) -> Result<Value, Error> {
    let max = cfg["max"].as_i64().unwrap();
    let mut sctx = ctx_with_max(max);
    let child = schema(2);
    let cols = ints(&cfg["cols"])
        .into_iter()
        .map(|c| Arc::clone(&child.columns[c as usize]))
        .collect();
    let mut p = PhysicalLimit {
        offset: cfg["offset"].as_u64().unwrap(),
        count: cfg["count"].as_u64().unwrap(),
        ..PhysicalLimit::default()
    };
    p.set_schema(new_schema(cols));
    p.sp.base.children = vec![dual(child.clone(), 0)];
    let p: Plan = Arc::new(p);
    let val: ValueFn = Box::new(|i, c| Some(if c == 1 { -(i as i64) } else { i as i64 }));
    run(
        &mut sctx,
        &p,
        child,
        cfg["total"].as_u64().unwrap() as usize,
        val,
        &ints(&cfg["required"]),
        max as usize,
    )
    .await
}

async fn selection(cfg: &Value) -> Result<Value, Error> {
    let max = cfg["max"].as_i64().unwrap();
    let mut sctx = ctx_with_max(max);
    let child = schema(2);
    let col: ExprRef = Expr::Column(Column::clone(&child.columns[1])).into_ref();
    let mut conds = Vec::new();
    for f in cfg["filters"].as_array().into_iter().flatten() {
        let func = f["fn"].as_str().unwrap();
        let mut args = vec![ExprRef::clone(&col)];
        if func != "isnull" {
            args.push(
                Expr::Constant(Constant::new(
                    new_int_datum(f["val"].as_i64().unwrap()),
                    new_field_type(TypeLonglong),
                ))
                .into_ref(),
            );
        }
        conds.push(tidb_expression::scalar_function::new_function(
            &*sctx.get_expr_ctx(),
            func,
            new_field_type(TypeLonglong),
            args,
        )?);
    }
    let mut p = PhysicalSelection {
        conditions: conds.into(),
        ..PhysicalSelection::default()
    };
    p.base.children = vec![dual(child.clone(), 0)];
    let p: Plan = Arc::new(p);
    let vals: Vec<Option<i64>> = cfg["vals"]
        .as_array()
        .unwrap()
        .iter()
        .map(Value::as_i64)
        .collect();
    let val: ValueFn = Box::new(move |i, c| {
        if c == 0 {
            Some(i as i64)
        } else {
            vals[i % vals.len()]
        }
    });
    run(
        &mut sctx,
        &p,
        child,
        cfg["total"].as_u64().unwrap() as usize,
        val,
        &ints(&cfg["required"]),
        max as usize,
    )
    .await
}

/// A limit as the builder builds it for `Offset = begin, Count = end - begin`, its cursor
/// at `cursor`, adjusting a chunk whose required rows are `required`.
fn adjust_required_rows(a: &[Value]) -> Value {
    let (begin, end, cursor) = (
        a[0].as_u64().unwrap(),
        a[1].as_u64().unwrap(),
        a[2].as_u64().unwrap(),
    );
    let (required, max) = (a[3].as_i64().unwrap(), a[4].as_i64().unwrap());
    let sctx = ctx_with_max(max);
    let count = end.wrapping_sub(begin);
    let mut base = new_base_executor(
        sctx.get_session_vars(),
        &sctx.sql_killer(),
        Some(schema(1)),
        0,
        Vec::new(),
    );
    base.base.alloc.set_init_cap(count.min(max as u64) as isize);
    let e = LimitExec {
        base,
        begin,
        end: begin.wrapping_add(count),
        cursor,
        meet_first_batch: false,
        child_result: None,
        column_idxs_used_by_child: None,
        column_swap_helper: None,
        trace_span: None,
    };
    let mut chk = exec::new_first_chunk(&e);
    chk.set_required_rows(required as isize, max as usize);
    json!(e.adjust_required_rows(&mut chk).required_rows())
}

async fn table_dual(a: &[Value]) -> Result<Value, Error> {
    let row_count = a[0].as_i64().unwrap() as isize;
    let ncols = a[1].as_u64().unwrap() as usize;
    let max = a[2].as_i64().unwrap();
    let nexts = a[3].as_u64().unwrap();
    let mut sctx = ctx_with_max(max);
    let p = dual(schema(ncols), row_count);
    let mut b = new_executor_builder(&sctx, None, Arc::new(TelemetryInfo::default()));
    let Some(mut e) = b.build(&mut sctx, Some(&p)).await else {
        return Err(b.err.expect("no executor without an error"));
    };
    let ctx = ExecCtx::new(sctx.vars.stmt_ctx_arc());
    e.open(&ctx).await?;
    let mut chk = exec::new_first_chunk(e.as_ref());
    let mut out = Vec::new();
    for _ in 0..nexts {
        e.next(&ctx, &mut chk).await?;
        let nulls =
            (0..chk.num_rows()).all(|i| (0..chk.num_cols()).all(|c| chk.get_row(i).is_null(c)));
        out.push(json!({"rows": chk.num_rows(), "cols": chk.num_cols(), "nulls": nulls}));
    }
    e.close().await?;
    Ok(Value::Array(out))
}

/// Fixed-batch child executor for `max_one_row` govec vectors (mirrors `beBatchSource`).
struct BatchSource {
    base: BaseExecutorV2,
    batches: Vec<Vec<Vec<Option<i64>>>>,
    idx: usize,
}

#[async_trait]
impl Executor for BatchSource {
    // glue: Go reflect.TypeOf(e).String() for Next tracing span name
    fn go_type_name(&self) -> &'static str {
        "*test.BatchSource"
    }

    fn base(&self) -> &BaseExecutorV2 {
        &self.base
    }
    fn base_mut(&mut self) -> &mut BaseExecutorV2 {
        &mut self.base
    }
    async fn open(&mut self, _ctx: &ExecCtx) -> Result<(), Error> {
        self.idx = 0;
        Ok(())
    }
    async fn next(&mut self, _ctx: &ExecCtx, req: &mut Chunk) -> Result<(), Error> {
        req.reset();
        if self.idx >= self.batches.len() {
            return Ok(());
        }
        let batch = &self.batches[self.idx];
        self.idx += 1;
        for row in batch {
            for c in 0..req.num_cols() {
                match row.get(c).copied().flatten() {
                    Some(v) => req.append_int64(c, v),
                    None => req.append_null(c),
                }
            }
        }
        Ok(())
    }
    async fn close(&mut self) -> Result<(), Error> {
        Ok(())
    }
}

async fn max_one_row(cfg: &Value) -> Result<Value, Error> {
    let ncols = cfg["ncols"].as_u64().unwrap() as usize;
    let max = cfg["max"].as_i64().unwrap();
    let nexts = cfg["nexts"].as_u64().unwrap() as usize;
    let reopens = cfg["reopens"].as_i64().unwrap_or(1).max(1) as usize;
    let batches: Vec<Vec<Vec<Option<i64>>>> = cfg["batches"]
        .as_array()
        .unwrap()
        .iter()
        .map(|b| {
            b.as_array()
                .unwrap()
                .iter()
                .map(|r| r.as_array().unwrap().iter().map(Value::as_i64).collect())
                .collect()
        })
        .collect();

    let sctx = ctx_with_max(max);
    let sch = schema(ncols);
    let child_base = new_base_executor_v2(
        sctx.get_session_vars(),
        &sctx.sql_killer(),
        Some(sch.clone()),
        1,
        Vec::new(),
    );
    let child = Box::new(BatchSource {
        base: child_base,
        batches,
        idx: 0,
    });
    let mut base = new_base_executor_v2(
        sctx.get_session_vars(),
        &sctx.sql_killer(),
        Some(sch),
        0,
        vec![child],
    );
    base.alloc.set_init_cap(1);
    let mut e = new_max_one_row_exec(base);

    let ctx = ExecCtx::new(sctx.vars.stmt_ctx_arc());
    let mut cycles = Vec::with_capacity(reopens);
    for _ in 0..reopens {
        e.open(&ctx).await?;
        let mut chk = exec::new_first_chunk(&e);
        let mut run_nexts = Vec::with_capacity(nexts);
        for _ in 0..nexts {
            if let Err(err) = e.next(&ctx, &mut chk).await {
                let _ = e.close().await;
                return Err(err);
            }
            let mut rows = Vec::with_capacity(chk.num_rows());
            for i in 0..chk.num_rows() {
                let r = chk.get_row(i);
                let mut vals = Vec::with_capacity(chk.num_cols());
                for c in 0..chk.num_cols() {
                    if r.is_null(c) {
                        vals.push(Value::Null);
                    } else {
                        vals.push(json!(r.get_int64(c)));
                    }
                }
                rows.push(Value::Array(vals));
            }
            run_nexts.push(Value::Array(rows));
        }
        e.close().await?;
        cycles.push(Value::Array(run_nexts));
    }
    Ok(Value::Array(cycles))
}

fn datum_out_val(d: &tidb_types::datum::Datum) -> Value {
    use tidb_types::datum as dm;
    let hex = |b: &[u8]| b.iter().map(|x| format!("{x:02x}")).collect::<String>();
    let gs = |b: &[u8]| match std::str::from_utf8(b) {
        Ok(s) => json!(s),
        Err(_) => json!({ "hex": hex(b) }),
    };
    match d.kind() {
        dm::KindNull => json!([d.kind()]),
        dm::KindInt64 => json!([d.kind(), d.get_int64()]),
        dm::KindUint64 => json!([d.kind(), d.get_uint64()]),
        dm::KindFloat64 => json!([d.kind(), d.get_float64().to_bits()]),
        dm::KindString => json!([d.kind(), gs(d.get_string()), d.collation()]),
        dm::KindMysqlDecimal => json!([d.kind(), d.get_mysql_decimal().string()]),
        dm::KindBytes => json!([d.kind(), hex(d.get_bytes())]),
        dm::KindMysqlTime => json!([d.kind(), d.get_mysql_time().raw().0]),
        dm::KindMysqlDuration => {
            let x = d.get_mysql_duration();
            json!([d.kind(), x.duration, x.fsp])
        }
        dm::KindBinaryLiteral | dm::KindMysqlBit => json!([d.kind(), hex(d.get_bytes())]),
        k => panic!("datum_out_val: unsupported kind {k}"),
    }
}

fn ft_out_val(ft: &tidb_parser::types::FieldType) -> Value {
    let elems = match ft.get_elems() {
        Some(es) => Value::Array(
            es.iter()
                .map(|e| json!(String::from_utf8_lossy(e).into_owned()))
                .collect(),
        ),
        None => Value::Null,
    };
    json!([
        ft.get_type(),
        ft.get_flag(),
        ft.get_flen(),
        ft.get_decimal(),
        ft.get_charset(),
        ft.get_collate(),
        elems
    ])
}

async fn set_user_var(cfg: &Value) -> Result<Value, Error> {
    use tidb_sessionctx::exprctx::UserVarsReader as _;
    use tidb_sessionctx::expropt::{StaticExprSessionVars, new_session_vars_provider};
    use tidb_sessionctx::exprstatic as es;

    let mut sctx = ctx_with_max(1024);
    let _ = sctx
        .vars
        .set_system_var("character_set_connection", "utf8mb4");
    let _ = sctx
        .vars
        .set_system_var("collation_connection", "utf8mb4_bin");
    let _ = sctx.vars.set_system_var(
        "sql_mode",
        "ONLY_FULL_GROUP_BY,STRICT_TRANS_TABLES,NO_ZERO_IN_DATE,NO_ZERO_DATE,ERROR_FOR_DIVISION_BY_ZERO,NO_AUTO_CREATE_USER,NO_ENGINE_SUBSTITUTION",
    );
    sctx.vars.sql_mode = 0;

    let uv = Arc::clone(&sctx.vars.state.user_vars);
    let prov = Arc::new(new_session_vars_provider(Arc::new(
        StaticExprSessionVars::new(Arc::clone(&uv), "utf8mb4", "utf8mb4_bin"),
    )));
    let ev = es::new_eval_context(vec![
        es::with_sql_mode(tidb_base::mysql::SQLMode(0)),
        es::with_param_list(&vec![tidb_types::datum::Datum::default(); 8]),
        es::with_user_vars_reader(Arc::clone(&uv) as _),
        es::with_optional_property(vec![prov]),
    ]);
    sctx.expr_ctx = es::new_expr_context(vec![
        es::with_eval_ctx(ev),
        es::with_charset("utf8mb4".to_owned(), "utf8mb4_bin".to_owned()),
        es::with_default_collation_for_utf8mb4("utf8mb4_bin".to_owned()),
    ]);

    let mut errs = Vec::new();
    for sql_v in cfg["sqls"].as_array().unwrap() {
        let sql = sql_v.as_str().unwrap();
        let parsed = match tidb_parser::parse(sql, &tidb_parser::ParseOptions::default()) {
            Ok(mut r) if !r.stmts.is_empty() => r.stmts.remove(0),
            Ok(_) => {
                errs.push(json!("empty statement"));
                continue;
            }
            Err(e) => {
                errs.push(json!(e.to_string()));
                continue;
            }
        };
        let tidb_parser::ast::Stmt::Set(ref set_stmt) = parsed else {
            errs.push(json!("expected Set stmt"));
            continue;
        };
        let plan_res = {
            let expr_ctx = sctx.get_expr_ctx();
            let mut pctx = tidb_planner::PlanCtx::new(&mut sctx.vars, expr_ctx);
            let mut pb = tidb_planner::core::planbuilder::PlanBuilder::default();
            pb.build_set(&mut pctx, set_stmt)
        };
        let set_plan = match plan_res {
            Ok(p) => Arc::new(p) as Plan,
            Err(e) => {
                errs.push(json!(e.to_string()));
                continue;
            }
        };
        let mut b = new_executor_builder(&sctx, None, Arc::new(TelemetryInfo::default()));
        let mut e = match b.build(&mut sctx, Some(&set_plan)).await {
            Some(e) => e,
            None => {
                errs.push(json!(
                    b.err.expect("no executor without an error").to_string()
                ));
                continue;
            }
        };
        let ctx = ExecCtx::new(sctx.vars.stmt_ctx_arc());
        if let Err(err) = e.open(&ctx).await {
            errs.push(json!(err.to_string()));
            continue;
        }
        let mut chk = exec::new_first_chunk(e.as_ref());
        let step1 = e
            .as_set_mut()
            .unwrap()
            .next_with_sctx(&mut sctx, &mut chk)
            .await;
        if let Err(err) = step1 {
            let _ = e.close().await;
            errs.push(json!(err.to_string()));
            continue;
        }
        // Second Next must be a no-op (SetExecutor.done == true).
        let step2 = e
            .as_set_mut()
            .unwrap()
            .next_with_sctx(&mut sctx, &mut chk)
            .await;
        if let Err(err) = step2 {
            let _ = e.close().await;
            errs.push(json!(err.to_string()));
            continue;
        }
        if let Err(err) = e.close().await {
            errs.push(json!(err.to_string()));
            continue;
        }
        errs.push(json!(""));
    }

    let mut probe: Vec<String> = cfg["probe"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap().to_owned())
        .collect();
    probe.sort();
    let mut vals = Vec::with_capacity(probe.len());
    for k in probe {
        let lk = tidb_base::gostd::to_lower(&k);
        match sctx.vars.state.user_vars.get_user_var_val(&lk) {
            None => vals.push(json!([k, Value::Null, Value::Null])),
            Some(d) => {
                let ft = sctx
                    .vars
                    .state
                    .user_vars
                    .get_user_var_type(&lk)
                    .map(|f| ft_out_val(&f))
                    .unwrap_or(Value::Null);
                vals.push(json!([k, datum_out_val(&d), ft]));
            }
        }
    }
    Ok(json!({ "errs": errs, "vars": vals }))
}

/// Go's `variable.MockGlobalAccessor` (the `mock.Context` one): a global value is the
/// variable's compiled default, `""` for an unknown name.
struct DefaultsAcc;

impl tidb_sessionctx::variable::session::GlobalVarAccessor for DefaultsAcc {
    fn get_global_sys_var(&self, name: &str) -> Result<String, Error> {
        Ok(tidb_sessionctx::variable::get_sys_var(name)
            .map(|sv| sv.value.to_string())
            .unwrap_or_default())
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

/// One `SET` statement planned and run as Go's `beRunSet` runs it (Open, Next twice, Close):
/// `""` when it succeeds, else the error text.
async fn run_one_set(sctx: &mut MockSession, sql: &str) -> String {
    let parsed = match tidb_parser::parse(sql, &tidb_parser::ParseOptions::default()) {
        Ok(mut r) if !r.stmts.is_empty() => r.stmts.remove(0),
        Ok(_) => return "empty statement".to_owned(),
        // Go's parser error is a terror of its class (`[parser:1115]...`).
        Err(tidb_parser::ParseError::Semantic(d)) => {
            return d.class.synthesize(d.code, d.msg).to_string();
        }
        Err(e) => return e.to_string(),
    };
    let tidb_parser::ast::Stmt::Set(ref set_stmt) = parsed else {
        return "expected Set stmt".to_owned();
    };
    let plan_res = {
        let expr_ctx = sctx.get_expr_ctx();
        let mut pctx = tidb_planner::PlanCtx::new(&mut sctx.vars, expr_ctx);
        let mut pb = tidb_planner::core::planbuilder::PlanBuilder::default();
        pb.build_set(&mut pctx, set_stmt)
    };
    let set_plan = match plan_res {
        Ok(p) => Arc::new(p) as Plan,
        Err(e) => return e.to_string(),
    };
    let mut b = new_executor_builder(sctx, None, Arc::new(TelemetryInfo::default()));
    let Some(mut e) = b.build(sctx, Some(&set_plan)).await else {
        return b.err.expect("no executor without an error").to_string();
    };
    let ctx = ExecCtx::new(sctx.vars.stmt_ctx_arc());
    if let Err(err) = e.open(&ctx).await {
        return err.to_string();
    }
    let mut chk = exec::new_first_chunk(e.as_ref());
    for _ in 0..2 {
        if let Err(err) = e.as_set_mut().unwrap().next_with_sctx(sctx, &mut chk).await {
            let _ = e.close().await;
            return err.to_string();
        }
    }
    match e.close().await {
        Ok(()) => String::new(),
        Err(err) => err.to_string(),
    }
}

/// `set_sys_var`: system-variable `SET` and `SET NAMES` / `CHARSET` (D12.12 SET1) on one
/// session over Go's mock global accessor; the statements' errors, the statement context's
/// warnings and the probed session values (`GetSessionOrGlobalSystemVar`).
async fn set_sys_var(cfg: &Value) -> Result<Value, Error> {
    use tidb_sessionctx::expropt::{StaticExprSessionVars, new_session_vars_provider};
    use tidb_sessionctx::exprstatic as es;

    let mut sctx = ctx_with_max(1024);
    sctx.vars.global_vars_accessor =
        tidb_sessionctx::variable::session::SharedGlobalVarAccessor::new(Box::new(DefaultsAcc));
    // `SET sql_mode = @a`: the expression context reads the session's user variables.
    let uv = Arc::clone(&sctx.vars.state.user_vars);
    let prov = Arc::new(new_session_vars_provider(Arc::new(
        StaticExprSessionVars::new(Arc::clone(&uv), "utf8mb4", "utf8mb4_bin"),
    )));
    let ev = es::new_eval_context(vec![
        es::with_sql_mode(tidb_base::mysql::SQLMode(0)),
        es::with_user_vars_reader(Arc::clone(&uv) as _),
        es::with_optional_property(vec![prov]),
    ]);
    sctx.expr_ctx = es::new_expr_context(vec![
        es::with_eval_ctx(ev),
        es::with_charset("utf8mb4".to_owned(), "utf8mb4_bin".to_owned()),
        es::with_default_collation_for_utf8mb4("utf8mb4_bin".to_owned()),
    ]);

    let mut errs = Vec::new();
    for sql in cfg["sqls"].as_array().unwrap() {
        errs.push(json!(run_one_set(&mut sctx, sql.as_str().unwrap()).await));
    }
    let warns: Vec<Value> = sctx
        .vars
        .stmt_ctx()
        .get_warnings()
        .iter()
        .map(|w| json!([w.level.as_ref(), w.err.to_string()]))
        .collect();
    let mut vals = Vec::new();
    for name in cfg["probe"].as_array().unwrap() {
        let name = name.as_str().unwrap();
        match sctx.vars.get_session_or_global_system_var(name) {
            Ok(v) => vals.push(json!([name, v, Value::Null])),
            Err(e) => vals.push(json!([name, Value::Null, e.to_string()])),
        }
    }
    Ok(json!({ "errs": errs, "vars": vals, "warns": warns }))
}

async fn prepare_exec(cfg: &Value) -> Result<Value, Error> {
    use std::sync::atomic::Ordering::SeqCst;
    use tidb_sessionctx::exprctx::UserVarsReader as _;
    use tidb_sessionctx::expropt::{StaticExprSessionVars, new_session_vars_provider};
    use tidb_sessionctx::exprstatic as es;
    use tidb_sessionctx::variable::tidb_vars::MaxPreparedStmtCountValue;

    let mut sctx = ctx_with_max(1024);
    let _ = sctx
        .vars
        .set_system_var("character_set_connection", "utf8mb4");
    let _ = sctx
        .vars
        .set_system_var("collation_connection", "utf8mb4_bin");
    let _ = sctx.vars.set_system_var(
        "sql_mode",
        "ONLY_FULL_GROUP_BY,STRICT_TRANS_TABLES,NO_ZERO_IN_DATE,NO_ZERO_DATE,ERROR_FOR_DIVISION_BY_ZERO,NO_AUTO_CREATE_USER,NO_ENGINE_SUBSTITUTION",
    );
    sctx.vars.sql_mode = 0;

    let mut is_builder = tidb_infoschema::new_builder(None, None, tidb_infoschema::new_data());
    is_builder
        .init_with_db_infos(vec![], vec![], vec![], 1)
        .await
        .unwrap();
    let empty_is = Arc::new(is_builder.build(1).await);
    sctx.info_schema = Some(Arc::clone(&empty_is) as crate::glue::InfoSchemaRef);

    let uv = Arc::clone(&sctx.vars.state.user_vars);
    let prov = Arc::new(new_session_vars_provider(Arc::new(
        StaticExprSessionVars::new(Arc::clone(&uv), "utf8mb4", "utf8mb4_bin"),
    )));
    let ev = es::new_eval_context(vec![
        es::with_sql_mode(tidb_base::mysql::SQLMode(0)),
        es::with_param_list(&vec![tidb_types::datum::Datum::default(); 8]),
        es::with_user_vars_reader(Arc::clone(&uv) as _),
        es::with_optional_property(vec![prov]),
    ]);
    sctx.expr_ctx = es::new_expr_context(vec![
        es::with_eval_ctx(ev),
        es::with_charset("utf8mb4".to_owned(), "utf8mb4_bin".to_owned()),
        es::with_default_collation_for_utf8mb4("utf8mb4_bin".to_owned()),
    ]);

    struct MaxGuard(Option<i64>);
    impl Drop for MaxGuard {
        fn drop(&mut self) {
            if let Some(old) = self.0 {
                MaxPreparedStmtCountValue.store(old, SeqCst);
            }
        }
    }
    let max_stmts = cfg.get("max_stmts").and_then(Value::as_i64).unwrap_or(0);
    let _max_guard = if max_stmts > 0 {
        let old = MaxPreparedStmtCountValue.swap(max_stmts, SeqCst);
        MaxGuard(Some(old))
    } else {
        MaxGuard(None)
    };

    let check_restore = cfg
        .get("check_restore")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let mut errs = Vec::new();
    let mut restored = Vec::new();
    let mut exec_params = Vec::new();

    for sql_v in cfg["sqls"].as_array().unwrap() {
        let sql = sql_v.as_str().unwrap();
        let parsed = match tidb_parser::parse(sql, &tidb_parser::ParseOptions::default()) {
            Ok(mut r) if !r.stmts.is_empty() => r.stmts.remove(0),
            Ok(_) => {
                errs.push(json!("empty statement"));
                exec_params.push(Value::Null);
                continue;
            }
            Err(e) => {
                errs.push(json!(e.to_string()));
                exec_params.push(Value::Null);
                continue;
            }
        };
        if check_restore {
            let mut buf = String::new();
            match parsed.restore(&mut buf) {
                Ok(()) => restored.push(json!(buf)),
                Err(e) => restored.push(json!(format!("ERR:{e}"))),
            }
        }

        match &parsed {
            tidb_parser::ast::Stmt::Execute(exec_stmt) => {
                let expr_ctx = sctx.get_expr_ctx();
                let mut pctx = tidb_planner::PlanCtx::new(&mut sctx.vars, expr_ctx);
                let mut pb = tidb_planner::core::planbuilder::PlanBuilder::default();
                let exec_plan = match pb.build_execute(&mut pctx, exec_stmt) {
                    Ok(p) => p,
                    Err(e) => {
                        errs.push(json!(e.to_string()));
                        exec_params.push(Value::Null);
                        continue;
                    }
                };
                let expected_params = exec_plan.prep_stmt.lock().params.len();
                if exec_plan.params.len() != expected_params {
                    errs.push(json!(
                        tidb_base::dbterror::plannererrors::ErrWrongParamCount
                            .clone()
                            .to_string()
                    ));
                    exec_params.push(Value::Null);
                    continue;
                }
                let eval_ctx = sctx.get_expr_ctx().get_eval_ctx();
                if let Err(e) = tidb_planner::core::plan_cache::set_parameter_values_into_sctx(
                    &mut sctx.vars,
                    eval_ctx.as_ref(),
                    false,
                    &exec_plan.params,
                ) {
                    errs.push(json!(e.to_string()));
                    exec_params.push(Value::Null);
                    continue;
                }
                let mut p_types = Vec::new();
                tidb_planner::core::plan_cache_utils::parse_param_types(
                    &sctx.vars,
                    eval_ctx.as_ref(),
                    &exec_plan.params,
                    &mut p_types,
                );
                let p_vals = sctx
                    .vars
                    .state
                    .plan_cache_params
                    .lock()
                    .all_param_values()
                    .to_vec();
                let out_vals: Vec<Value> = p_vals.iter().map(datum_out_val).collect();
                let out_types: Vec<Value> = p_types.iter().map(ft_out_val).collect();
                exec_params.push(json!({ "vals": out_vals, "types": out_types }));
                errs.push(json!(""));
                continue;
            }
            tidb_parser::ast::Stmt::Set(set_stmt) => {
                let plan_res = {
                    let expr_ctx = sctx.get_expr_ctx();
                    let mut pctx = tidb_planner::PlanCtx::new(&mut sctx.vars, expr_ctx);
                    let mut pb = tidb_planner::core::planbuilder::PlanBuilder::default();
                    pb.build_set(&mut pctx, set_stmt)
                };
                let plan = match plan_res {
                    Ok(p) => Arc::new(p) as Plan,
                    Err(e) => {
                        errs.push(json!(e.to_string()));
                        exec_params.push(Value::Null);
                        continue;
                    }
                };
                let mut b = new_executor_builder(
                    &sctx,
                    sctx.info_schema.clone(),
                    Arc::new(TelemetryInfo::default()),
                );
                let mut e = match b.build(&mut sctx, Some(&plan)).await {
                    Some(e) => e,
                    None => {
                        errs.push(json!(
                            b.err.expect("no executor without an error").to_string()
                        ));
                        exec_params.push(Value::Null);
                        continue;
                    }
                };
                let ctx = ExecCtx::new(sctx.vars.stmt_ctx_arc());
                if let Err(err) = e.open(&ctx).await {
                    errs.push(json!(err.to_string()));
                    exec_params.push(Value::Null);
                    continue;
                }
                let mut chk = exec::new_first_chunk(e.as_ref());
                let r = e
                    .as_set_mut()
                    .unwrap()
                    .next_with_sctx(&mut sctx, &mut chk)
                    .await;
                let _ = e.close().await;
                match r {
                    Ok(()) => errs.push(json!("")),
                    Err(err) => errs.push(json!(err.to_string())),
                }
                exec_params.push(Value::Null);
                continue;
            }
            tidb_parser::ast::Stmt::Prepare(prep_stmt) => {
                let plan: Plan = {
                    let expr_ctx = sctx.get_expr_ctx();
                    let pctx = tidb_planner::PlanCtx::new(&mut sctx.vars, expr_ctx);
                    let mut pb = tidb_planner::core::planbuilder::PlanBuilder::default();
                    Arc::new(pb.build_prepare(&pctx, prep_stmt))
                };
                let mut b = new_executor_builder(
                    &sctx,
                    sctx.info_schema.clone(),
                    Arc::new(TelemetryInfo::default()),
                );
                let mut e = match b.build(&mut sctx, Some(&plan)).await {
                    Some(e) => e,
                    None => {
                        errs.push(json!(
                            b.err.expect("no executor without an error").to_string()
                        ));
                        exec_params.push(Value::Null);
                        continue;
                    }
                };
                let ctx = ExecCtx::new(sctx.vars.stmt_ctx_arc());
                if let Err(err) = e.open(&ctx).await {
                    errs.push(json!(err.to_string()));
                    exec_params.push(Value::Null);
                    continue;
                }
                drop(ctx);
                let prep_exec = e.as_prepare_mut().unwrap();
                prep_exec.base_mut().stats.release_stmt_ctx();
                let r = prep_exec.next(&mut sctx).await;
                let _ = e.close().await;
                match r {
                    Ok(()) => errs.push(json!("")),
                    Err(err) => errs.push(json!(err.to_string())),
                }
                exec_params.push(Value::Null);
                continue;
            }
            tidb_parser::ast::Stmt::Deallocate(dealloc_stmt) => {
                let plan: Plan = {
                    let expr_ctx = sctx.get_expr_ctx();
                    let pctx = tidb_planner::PlanCtx::new(&mut sctx.vars, expr_ctx);
                    let mut pb = tidb_planner::core::planbuilder::PlanBuilder::default();
                    Arc::new(pb.build_deallocate(&pctx, dealloc_stmt))
                };
                let mut b = new_executor_builder(
                    &sctx,
                    sctx.info_schema.clone(),
                    Arc::new(TelemetryInfo::default()),
                );
                let mut e = match b.build(&mut sctx, Some(&plan)).await {
                    Some(e) => e,
                    None => {
                        errs.push(json!(
                            b.err.expect("no executor without an error").to_string()
                        ));
                        exec_params.push(Value::Null);
                        continue;
                    }
                };
                let ctx = ExecCtx::new(sctx.vars.stmt_ctx_arc());
                if let Err(err) = e.open(&ctx).await {
                    errs.push(json!(err.to_string()));
                    exec_params.push(Value::Null);
                    continue;
                }
                let mut chk = exec::new_first_chunk(e.as_ref());
                let r = e
                    .as_deallocate_mut()
                    .unwrap()
                    .next_with_sctx(&mut sctx, &mut chk);
                let _ = e.close().await;
                match r {
                    Ok(()) => errs.push(json!("")),
                    Err(err) => errs.push(json!(err.to_string())),
                }
                exec_params.push(Value::Null);
                continue;
            }
            _ => {
                errs.push(json!("unexpected statement"));
                exec_params.push(Value::Null);
            }
        }
    }

    let stmt_count = sctx.vars.state.prepared_stmts.len();
    let mut names: Vec<String> = sctx
        .vars
        .state
        .prepared_stmt_name_to_id
        .keys()
        .cloned()
        .collect();
    names.sort();

    let mut probe: Vec<String> = cfg
        .get("probe_vars")
        .and_then(Value::as_array)
        .map(|arr| arr.iter().map(|v| v.as_str().unwrap().to_owned()).collect())
        .unwrap_or_default();
    probe.sort();
    let mut vals = Vec::with_capacity(probe.len());
    for k in probe {
        let lk = tidb_base::gostd::to_lower(&k);
        match sctx.vars.state.user_vars.get_user_var_val(&lk) {
            None => vals.push(json!([k, Value::Null, Value::Null])),
            Some(d) => {
                let ft = sctx
                    .vars
                    .state
                    .user_vars
                    .get_user_var_type(&lk)
                    .map(|f| ft_out_val(&f))
                    .unwrap_or(Value::Null);
                vals.push(json!([k, datum_out_val(&d), ft]));
            }
        }
    }

    // Clean up all prepared statements so global PreparedStmtCount returns to 0.
    let ids: Vec<u32> = sctx.vars.state.prepared_stmts.keys().copied().collect();
    for id in ids {
        sctx.vars.remove_prepared_stmt(id);
    }

    let mut out = serde_json::Map::new();
    out.insert("errs".to_owned(), json!(errs));
    out.insert("exec_params".to_owned(), json!(exec_params));
    out.insert("stmt_count".to_owned(), json!(stmt_count));
    out.insert("names".to_owned(), json!(names));
    out.insert("vars".to_owned(), json!(vals));
    if check_restore {
        out.insert("restored".to_owned(), json!(restored));
    }
    Ok(Value::Object(out))
}

const PREPARE_EXEC_OWN_PROCESS_ENV: &str = "TIDB_EXECUTOR_PREPARE_EXEC_OWN_PROCESS";

/// Re-runs `test` alone in a child process of the current test binary so `prepare_exec` vectors
/// that lower process-wide `MaxPreparedStmtCountValue` or depend on `PreparedStmtCount` never
/// race with sibling `tidb-executor` tests (same isolation pattern as `#1382` / `#1128`).
fn runs_in_own_process(test: &str) -> bool {
    if std::env::var_os(PREPARE_EXEC_OWN_PROCESS_ENV).is_some() {
        return false;
    }
    let exe = std::env::current_exe().expect("locate the current test binary");
    let output = std::process::Command::new(exe)
        .args([
            "--exact",
            &format!("govec_basicexec_test::{test}"),
            "--test-threads=1",
            "--nocapture",
        ])
        .env(PREPARE_EXEC_OWN_PROCESS_ENV, "1")
        .output()
        .expect("start the child test process");
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        output.status.success(),
        "{test} failed in its own process ({}):\nstdout:\n{stdout}\nstderr:\n{stderr}",
        output.status
    );
    // A name that matches no test passes with 0 tests run.
    assert!(
        stdout.contains("test result: ok. 1 passed;"),
        "{test}: the child process did not run exactly this test:\nstdout:\n{stdout}"
    );
    true
}

fn load_basicexec_vectors() -> (Value, Vec<String>) {
    let path = format!(
        "{}/tests/vectors/v8.5.8/{GO_TARGET}/basicexec.jsonl.gz",
        env!("CARGO_MANIFEST_DIR")
    );
    let mut gz = flate2::read::GzDecoder::new(std::fs::File::open(&path).expect("vectors"));
    let mut text = String::new();
    gz.read_to_string(&mut text).unwrap();
    let mut lines = text.lines();
    let header: Value = serde_json::from_str(lines.next().unwrap()).unwrap();
    assert_eq!(header["domain"], "basicexec");
    let records: Vec<String> = lines.map(ToOwned::to_owned).collect();
    assert_eq!(records.len() as u64, header["records"].as_u64().unwrap());
    (header, records)
}

#[tokio::test]
async fn govec_basicexec() {
    let (_header, lines) = load_basicexec_vectors();
    for line in lines {
        let rec: Value = serde_json::from_str(&line).unwrap();
        let a = rec["args"].as_array().unwrap();
        let got = match rec["op"].as_str().unwrap() {
            "limit" => limit(&a[0]).await,
            "selection" => selection(&a[0]).await,
            "adjust_required_rows" => Ok(adjust_required_rows(a)),
            "table_dual" => table_dual(a).await,
            "max_one_row" => max_one_row(&a[0]).await,
            "set_user_var" => set_user_var(&a[0]).await,
            "set_sys_var" => set_sys_var(&a[0]).await,
            // Replayed in `govec_basicexec_prepare_exec` in an isolated child process (#1383).
            "prepare_exec" => continue,
            op => panic!("unknown op {op}"),
        };
        match (&rec["err"], got) {
            (Value::Null, Ok(out)) => assert_eq!(out, rec["out"], "{line}"),
            (Value::Null, Err(e)) => panic!("{line}: unexpected error {e}"),
            (err, Ok(out)) => panic!("{line}: Go's error {err}, got {out}"),
            (err, Err(e)) => assert_eq!(e.to_string(), err["msg"].as_str().unwrap(), "{line}"),
        }
    }
}

#[tokio::test]
async fn govec_basicexec_prepare_exec() {
    if runs_in_own_process("govec_basicexec_prepare_exec") {
        return;
    }
    let (_header, lines) = load_basicexec_vectors();
    let mut ran = 0usize;
    for line in lines {
        let rec: Value = serde_json::from_str(&line).unwrap();
        if rec["op"].as_str().unwrap() != "prepare_exec" {
            continue;
        }
        ran += 1;
        let a = rec["args"].as_array().unwrap();
        let got = prepare_exec(&a[0]).await;
        match (&rec["err"], got) {
            (Value::Null, Ok(out)) => assert_eq!(out, rec["out"], "{line}"),
            (Value::Null, Err(e)) => panic!("{line}: unexpected error {e}"),
            (err, Ok(out)) => panic!("{line}: Go's error {err}, got {out}"),
            (err, Err(e)) => assert_eq!(e.to_string(), err["msg"].as_str().unwrap(), "{line}"),
        }
    }
    assert_eq!(ran, 18, "expected all 18 prepare_exec govec vectors to run");
}
