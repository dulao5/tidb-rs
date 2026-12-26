//! Replays the govec `indexmerge` vectors (tidb-rs-tracker `govec/domains/indexmerge.go`):
//! block D12.11 (`IndexMergeReaderExecutor`, `IndexMergeRuntimeStat`, `pushedLimitCountingDown`,
//! `UnionProcessCore`, `OrderByUnionCore`, `IntersectionShardCore`, `IntersectionLimitCore`,
//! `TableTaskReorderCore`) against Go TiDB v8.5.8 (`8b857efa2`).

use std::collections::HashMap;
use std::io::{BufRead, BufReader};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::SystemTime;

use async_trait::async_trait;
use flate2::read::GzDecoder;
use futures::future::BoxFuture;
use serde_json::{Value, json};
use tidb_base::Error;
use tidb_base::mysql::{PriKeyFlag, TypeLonglong};
use tidb_chunk::chunk::{Chunk, new_chunk_with_capacity};
use tidb_execdetails::execdetails::RuntimeStats;
use tidb_executor::adapter::TelemetryInfo;
use tidb_executor::builder::{DataReaderBuilder, new_executor_builder};
use tidb_executor::exec::ExecCtx;
use tidb_executor::glue::{InfoSchemaRef, Plan, SessionContext};
use tidb_executor::index_merge::{IndexMergeReaderExecutor, new_index_merge_executor_context};
use tidb_executor::index_merge_core::{IndexMergeRuntimeStat, pushed_limit_counting_down};
use tidb_executor::internal::exec::executor::new_base_executor_v2;
use tidb_executor::table_reader::SelectResultHook;
use tidb_expression::{Column, Expr, new_schema};
use tidb_infoschema::table::{PhysicalTable, TableRef};
use tidb_infoschema::tables::mock_table_from_meta;
use tidb_kv::key::{Handle, IntHandle};
use tidb_kv::kv::{Client as KvClient, ClientSendOption, OptionValue, Request, Response, Snapshot};
use tidb_memory::sqlkiller::SqlKiller;
use tidb_model::{
    ColumnInfo, IndexColumn, IndexInfo, StatePublic, TableCacheStatusDisable, TableInfo,
};
use tidb_parser::model::CIStr;
use tidb_parser::types::FieldType;
use tidb_planner::base::PhysicalPlan;
use tidb_planner::core::physical_plans::{
    PhysicalIndexScan, PhysicalSelection, PhysicalTableScan, PushedDownLimit,
};
use tidb_planner::property::StatsInfo;
use tidb_planner::util::byitem::ByItems;
use tidb_planner::util::handle_cols::new_int_handle_cols;
use tidb_sessionctx::distsql_ctx::DistSQLContext;
use tidb_sessionctx::exprctx::{BuildContextRef, ExprContextRef};
use tidb_sessionctx::exprstatic as es;
use tidb_sessionctx::planctx::BuildPBContext;
use tidb_sessionctx::ranger::Range;
use tidb_sessionctx::ranger::context::RangerContext;
use tidb_sessionctx::variable::session::{GlobalVarAccessor, SessionVars};
use tidb_store::distsql::{SelectResult, SelectResultIter};
use tidb_types::datum::new_int_datum;
use tidb_types::field_type::new_field_type;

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

struct DummyClient;

impl KvClient for DummyClient {
    fn send(
        &self,
        _: &tidb_kv::Context,
        _: &Request,
        _: Option<OptionValue>,
        _: &ClientSendOption,
    ) -> Box<dyn Response> {
        unreachable!("DummyClient.send should not be called when select_result_hook is installed")
    }
    fn is_request_type_supported(&self, _: i64, _: i64) -> bool {
        true
    }
}

struct ReplaySession {
    vars: SessionVars,
    killer: Arc<SqlKiller>,
    expr_ctx: ExprContextRef,
}

impl SessionContext for ReplaySession {
    fn get_session_vars(&self) -> &SessionVars {
        &self.vars
    }
    fn get_session_vars_mut(&mut self) -> &mut SessionVars {
        &mut self.vars
    }
    fn sql_killer(&self) -> Arc<SqlKiller> {
        Arc::clone(&self.killer)
    }
    fn get_stmt_read_ts(&mut self) -> BoxFuture<'_, Result<u64, Error>> {
        Box::pin(async { Ok(100) })
    }
    fn get_txn_info_schema(&mut self) -> Option<InfoSchemaRef> {
        None
    }
    fn get_txn_scope(&self) -> String {
        "global".to_owned()
    }
    fn get_read_replica_scope(&self) -> String {
        "global".to_owned()
    }
    fn is_stmt_staleness(&self) -> bool {
        false
    }
    fn txn_start_ts(&mut self) -> Result<Option<u64>, Error> {
        Ok(Some(100))
    }
    fn set_process_info(&mut self, _: &str, _: SystemTime, _: u8, _: u64) {}
    fn advise_optimize_with_plan_and_then_warm_up(&mut self, _: &Plan) -> Result<(), Error> {
        Ok(())
    }
    fn get_expr_ctx(&self) -> ExprContextRef {
        Arc::clone(&self.expr_ctx)
    }
    fn get_snapshot_with_stmt_read_ts(
        &mut self,
    ) -> BoxFuture<'_, Result<Arc<dyn Snapshot>, Error>> {
        Box::pin(async { Err(Error::plain("no snapshot")) })
    }
    fn get_plan_ctx(&self) -> tidb_planner::planctx::SessionPlanCtx {
        tidb_planner::planctx::SessionPlanCtx {
            expr_ctx: Arc::clone(&self.expr_ctx),
            refresh_expr_ctx: None,
            client: None,
            has_dirty_content: None,
            advise_txn_warmup: None,
            domain_info_schema: None,
            instance_plan_cache: None,
            privilege_manager: None,
            session_manager: None,
            domain_accessor: None,
            stats_handle: None,
            eval_subquery_first_row: None,
            plan_cache_stale_read: None,
        }
    }
    fn get_dist_sql_ctx(&self) -> Arc<DistSQLContext> {
        let sc = self.vars.stmt_ctx();
        Arc::new(DistSQLContext {
            client: Some(Arc::new(DummyClient)),
            enable_chunk_rpc: self.vars.enable_chunk_rpc,
            dist_sql_concurrency: self.vars.dist_sql_scan_concurrency() as isize,
            replica_read_type: self.vars.get_replica_read(),
            enable_paging: self.vars.enable_paging,
            min_paging_size: self.vars.min_paging_size as isize,
            max_paging_size: self.vars.max_paging_size as isize,
            replica_closest_read_threshold: self.vars.replica_closest_read_threshold,
            runtime_stats_coll: sc.runtime_stats_coll.clone(),
            sql_killer: Some(Arc::clone(&self.killer)),
            location: self.vars.location(),
            err_ctx: sc.err_ctx(),
            ..Default::default()
        })
    }
    fn get_build_pb_ctx(&self) -> Result<Arc<BuildPBContext>, Error> {
        let sc = self.vars.stmt_ctx();
        Ok(Arc::new(BuildPBContext {
            expr_ctx: Arc::clone(&self.expr_ctx) as BuildContextRef,
            client: Arc::new(DummyClient),
            tiflash_fast_scan: self.vars.tiflash_fast_scan,
            tiflash_fine_grained_shuffle_batch_size: self
                .vars
                .tiflash_fine_grained_shuffle_batch_size,
            group_concat_max_len: self.vars.group_concat_max_len,
            in_explain_stmt: sc.in_explain_stmt,
            warn_handler: Some(sc.warn_handler() as tidb_base::contextutil::WarnAppenderRef),
            extra_warnghandler: Some(
                Arc::clone(&sc.extra_warn_handler) as tidb_base::contextutil::WarnAppenderRef
            ),
            corr_values: None,
        }))
    }
    fn get_ranger_ctx(&self) -> Arc<RangerContext> {
        let sc = self.vars.stmt_ctx();
        Arc::new(RangerContext {
            type_ctx: sc.type_ctx(),
            err_ctx: sc.err_ctx(),
            expr_ctx: Arc::clone(&self.expr_ctx) as BuildContextRef,
            range_fallback_handler: Arc::clone(&sc.range_fallback_handler),
            plan_cache_tracker: Arc::clone(&sc.plan_cache_tracker),
            optimizer_fix_control: self.vars.get_optimizer_fix_control_map().clone(),
            use_cache: false,
            in_prepared_plan_building: sc.in_prepared_plan_building,
            regard_null_as_point: self.vars.regard_null_as_point,
            opt_prefix_index_single_scan: self.vars.opt_prefix_index_single_scan,
        })
    }
}

struct VecMockSelectResult {
    rows: Vec<Vec<i64>>,
    pos: usize,
}

#[async_trait]
impl SelectResult for VecMockSelectResult {
    async fn next_raw(&mut self, _ctx: &tidb_kv::Context) -> Result<Option<Vec<u8>>, Error> {
        Ok(None)
    }

    async fn next(&mut self, _ctx: &tidb_kv::Context, chk: &mut Chunk) -> Result<(), Error> {
        chk.reset();
        let take = chk
            .required_rows()
            .min(self.rows.len().saturating_sub(self.pos));
        for r in &self.rows[self.pos..self.pos + take] {
            for (c, &v) in r.iter().enumerate() {
                chk.append_int64(c, v);
            }
        }
        self.pos += take;
        Ok(())
    }

    fn into_iter(
        &mut self,
        _intermediate_field_types: Vec<Vec<Arc<FieldType>>>,
    ) -> Result<Box<dyn SelectResultIter>, Error> {
        Err(Error::plain("not implemented"))
    }

    fn close(&mut self) -> Result<(), Error> {
        Ok(())
    }
}

struct StatSpec {
    process_ns: i64,
    fetch_idx_ns: i64,
    wait_ns: i64,
    fetch_row_ns: i64,
    table_task_num: i64,
    concurrency: isize,
}

fn parse_stat_spec(v: &Value) -> StatSpec {
    StatSpec {
        process_ns: v["process_ns"].as_i64().unwrap_or(0),
        fetch_idx_ns: v["fetch_idx_ns"].as_i64().unwrap_or(0),
        wait_ns: v["wait_ns"].as_i64().unwrap_or(0),
        fetch_row_ns: v["fetch_row_ns"].as_i64().unwrap_or(0),
        table_task_num: v["table_task_num"].as_i64().unwrap_or(0),
        concurrency: v["concurrency"].as_i64().unwrap_or(1) as isize,
    }
}

struct ExecSpec {
    dataset: String,
    mode: String,
    p0_kind: String,
    p0_lo: i64,
    p0_hi: i64,
    p1_kind: String,
    p1_lo: i64,
    p1_hi: i64,
    v_min: Option<i64>,
    order_desc: bool,
    has_limit: bool,
    offset: u64,
    count: u64,
    part_min_id: Option<i64>,
    part_max_id: Option<i64>,
}

fn parse_exec_spec(v: &Value) -> ExecSpec {
    ExecSpec {
        dataset: v["dataset"].as_str().unwrap().to_owned(),
        mode: v["mode"].as_str().unwrap().to_owned(),
        p0_kind: v["p0_kind"].as_str().unwrap().to_owned(),
        p0_lo: v["p0_lo"].as_i64().unwrap(),
        p0_hi: v["p0_hi"].as_i64().unwrap(),
        p1_kind: v["p1_kind"].as_str().unwrap().to_owned(),
        p1_lo: v["p1_lo"].as_i64().unwrap(),
        p1_hi: v["p1_hi"].as_i64().unwrap(),
        v_min: v.get("v_min").and_then(|x| x.as_i64()),
        order_desc: v
            .get("order_desc")
            .and_then(|x| x.as_bool())
            .unwrap_or(false),
        has_limit: v
            .get("has_limit")
            .and_then(|x| x.as_bool())
            .unwrap_or(false),
        offset: v.get("offset").and_then(|x| x.as_u64()).unwrap_or(0),
        count: v.get("count").and_then(|x| x.as_u64()).unwrap_or(0),
        part_min_id: v.get("part_min_id").and_then(|x| x.as_i64()),
        part_max_id: v.get("part_max_id").and_then(|x| x.as_i64()),
    }
}

/// Named predicate matching `isIndexMerge1024Bug` in `govec/domains/indexmerge.go` (#988).
fn is_index_merge_1024_bug(spec: &ExecSpec) -> bool {
    spec.mode == "order_by_union" && spec.has_limit && (spec.offset + spec.count) > 1024
}

fn im_row_vals(dataset: &str, id: i64) -> (i64, i64, i64) {
    if dataset == "big1250" {
        if id % 5 == 0 {
            return (0, 0, id * 2);
        }
        if id % 2 == 0 {
            return (0, 1, id * 2);
        }
        return (1, 0, id * 2);
    }
    let a = (id * 7) % 15;
    let b = (id * 5) % 15;
    let v = (id * 11) % 30;
    (a, b, v)
}

fn int_col(id: i64, index: isize) -> Arc<Column> {
    Arc::new(Column {
        id,
        unique_id: id,
        index,
        ret_type: Arc::new(new_field_type(TypeLonglong)),
        ..Column::default()
    })
}

fn make_table_info(table_id: i64, global_ia: bool) -> Arc<TableInfo> {
    let mut pk_ft = new_field_type(TypeLonglong);
    pk_ft.set_flag(PriKeyFlag);
    let c1 = Arc::new(ColumnInfo {
        id: 1,
        name: CIStr::new("id"),
        offset: 0,
        field_type: pk_ft,
        state: StatePublic,
        ..ColumnInfo::default()
    });
    let c2 = Arc::new(ColumnInfo {
        id: 2,
        name: CIStr::new("a"),
        offset: 1,
        field_type: new_field_type(TypeLonglong),
        state: StatePublic,
        ..ColumnInfo::default()
    });
    let c3 = Arc::new(ColumnInfo {
        id: 3,
        name: CIStr::new("b"),
        offset: 2,
        field_type: new_field_type(TypeLonglong),
        state: StatePublic,
        ..ColumnInfo::default()
    });
    let c4 = Arc::new(ColumnInfo {
        id: 4,
        name: CIStr::new("v"),
        offset: 3,
        field_type: new_field_type(TypeLonglong),
        state: StatePublic,
        ..ColumnInfo::default()
    });
    let idx_a = Arc::new(IndexInfo {
        id: 1,
        name: CIStr::new("ia"),
        table: CIStr::new("t"),
        columns: Some(vec![IndexColumn {
            name: CIStr::new("a"),
            offset: 1,
            length: -1,
            ..IndexColumn::default()
        }]),
        global: global_ia,
        state: StatePublic,
        ..IndexInfo::default()
    });
    let idx_b = Arc::new(IndexInfo {
        id: 2,
        name: CIStr::new("ib"),
        table: CIStr::new("t"),
        columns: Some(vec![IndexColumn {
            name: CIStr::new("b"),
            offset: 2,
            length: -1,
            ..IndexColumn::default()
        }]),
        state: StatePublic,
        ..IndexInfo::default()
    });
    Arc::new(TableInfo {
        id: table_id,
        name: CIStr::new("t"),
        columns: Some(vec![c1, c2, c3, c4]),
        indices: Some(vec![idx_a, idx_b]),
        pk_is_handle: true,
        state: StatePublic,
        table_cache_status_type: TableCacheStatusDisable,
        ..TableInfo::default()
    })
}

struct MockPartition {
    inner: TableRef,
    pid: i64,
}

impl tidb_infoschema::table::Table for MockPartition {
    fn cols(&self) -> &[Arc<tidb_infoschema::table::column::Column>] {
        self.inner.cols()
    }
    fn visible_cols(&self) -> &[Arc<tidb_infoschema::table::column::Column>] {
        self.inner.visible_cols()
    }
    fn writable_cols(&self) -> &[Arc<tidb_infoschema::table::column::Column>] {
        self.inner.writable_cols()
    }
    fn deletable_cols(&self) -> &[Arc<tidb_infoschema::table::column::Column>] {
        self.inner.deletable_cols()
    }
    fn hidden_cols(&self) -> &[Arc<tidb_infoschema::table::column::Column>] {
        self.inner.hidden_cols()
    }
    fn full_hidden_cols_and_visible_cols(&self) -> &[Arc<tidb_infoschema::table::column::Column>] {
        self.inner.full_hidden_cols_and_visible_cols()
    }
    fn indices(&self) -> &[tidb_infoschema::table::IndexRef] {
        self.inner.indices()
    }
    fn deletable_indices(&self) -> &[tidb_infoschema::table::IndexRef] {
        self.inner.deletable_indices()
    }
    fn record_prefix(&self) -> &tidb_kv::key::Key {
        self.inner.record_prefix()
    }
    fn index_prefix(&self) -> &tidb_kv::key::Key {
        self.inner.index_prefix()
    }
    fn allocators(&self) -> tidb_infoschema::autoid::Allocators {
        self.inner.allocators()
    }
    fn meta(&self) -> &Arc<TableInfo> {
        self.inner.meta()
    }
    fn type_(&self) -> tidb_infoschema::table::Type {
        self.inner.type_()
    }
    fn get_partitioned_table(&self) -> Option<&dyn tidb_infoschema::table::PartitionedTable> {
        None
    }
    fn as_physical_table(&self) -> Option<&dyn PhysicalTable> {
        Some(self)
    }
    fn as_cached_table(&self) -> Option<&dyn tidb_infoschema::table::CachedTable> {
        None
    }
    fn mem_size(&self) -> u64 {
        self.inner.mem_size()
    }
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

impl PhysicalTable for MockPartition {
    fn get_physical_id(&self) -> i64 {
        self.pid
    }
}

async fn replay_index_merge_exec(spec: &ExecSpec) -> Vec<i64> {
    let n: i64 = if spec.dataset == "big1250" { 1250 } else { 60 };
    let is_global_part = spec.dataset == "partglobal60";
    let is_part = spec.dataset == "part60" || is_global_part;
    let base_tid: i64 = 500;
    let tbl_info = make_table_info(base_tid, is_global_part);
    let tbl = mock_table_from_meta(Arc::clone(&tbl_info)).unwrap();

    let vars = SessionVars::new(Box::new(Acc));
    let expr_ctx: ExprContextRef = es::new_expr_context(Vec::new());
    let sctx = ReplaySession {
        vars,
        killer: SqlKiller::new(),
        expr_ctx,
    };
    let ctx = ExecCtx::new(sctx.vars.stmt_ctx_arc());

    let all_parts: Vec<(i64, i64, i64)> = if is_part {
        vec![(501, 1, 20), (502, 21, 40), (503, 41, 60)]
    } else {
        vec![(base_tid, 1, n)]
    };

    let active_parts: Vec<(i64, i64, i64)> = all_parts
        .into_iter()
        .filter(|&(_, lo, hi)| {
            if let Some(pmin) = spec.part_min_id
                && hi < pmin
            {
                return false;
            }
            if let Some(pmax) = spec.part_max_id
                && lo > pmax
            {
                return false;
            }
            true
        })
        .collect();

    let pruned_partitions: Vec<Arc<dyn PhysicalTable>> = if is_part {
        active_parts
            .iter()
            .map(|&(pid, _, _)| {
                Arc::new(MockPartition {
                    inner: Arc::clone(&tbl),
                    pid,
                }) as Arc<dyn PhysicalTable>
            })
            .collect()
    } else {
        Vec::new()
    };

    let order_by_in_merge = spec.mode == "order_by_union"
        && (spec.p0_kind == "pk" || spec.p0_lo == spec.p0_hi)
        && spec.p1_lo == spec.p1_hi;
    let need_part_hdl = is_part && order_by_in_merge;

    let mut by_items = Vec::new();
    if order_by_in_merge {
        by_items.push(ByItems {
            expr: Arc::new(Expr::Column((*int_col(1, 0)).clone())),
            desc: spec.order_desc,
        });
    }

    let mut partial_rows: HashMap<(isize, i64), Vec<Vec<i64>>> = HashMap::new();
    let mut table_rows: HashMap<(i64, i64), Vec<i64>> = HashMap::new();

    for &(pid, lo, hi) in &active_parts {
        let mut p0_ids = Vec::new();
        let mut p1_ids = Vec::new();
        for id in lo..=hi {
            let (a, b, v) = im_row_vals(&spec.dataset, id);
            let pass_tbl = spec.v_min.is_none_or(|vm| v >= vm)
                && spec.part_min_id.is_none_or(|pm| id >= pm)
                && spec.part_max_id.is_none_or(|pm| id <= pm);
            if pass_tbl {
                let row = if need_part_hdl {
                    vec![id, a, b, v, pid]
                } else {
                    vec![id, a, b, v]
                };
                table_rows.insert((pid, id), row);
            }
            let p0_match = match spec.p0_kind.as_str() {
                "ia" => a >= spec.p0_lo && a <= spec.p0_hi,
                "ib" => b >= spec.p0_lo && b <= spec.p0_hi,
                "pk" => id >= spec.p0_lo && id <= spec.p0_hi,
                _ => false,
            };
            if p0_match {
                p0_ids.push(id);
            }
            let p1_match = match spec.p1_kind.as_str() {
                "ia" => a >= spec.p1_lo && a <= spec.p1_hi,
                "ib" => b >= spec.p1_lo && b <= spec.p1_hi,
                _ => false,
            };
            if p1_match {
                p1_ids.push(id);
            }
        }
        if order_by_in_merge && spec.order_desc {
            p0_ids.reverse();
            p1_ids.reverse();
        }
        let encode_partial = |kind: &str, ids: &[i64], is_global_col: bool| -> Vec<Vec<i64>> {
            let emit_pid = need_part_hdl || is_global_col;
            ids.iter()
                .map(|&id| {
                    if kind == "pk" {
                        if emit_pid { vec![id, pid] } else { vec![id] }
                    } else if order_by_in_merge {
                        if emit_pid {
                            vec![id, id, pid]
                        } else {
                            vec![id, id]
                        }
                    } else if emit_pid {
                        vec![id, pid]
                    } else {
                        vec![id]
                    }
                })
                .collect()
        };
        if is_global_part && spec.p0_kind == "ia" {
            // Global index `ia` is ONLY stored under base_tid (not under partition IDs);
            // scanning per-partition returns empty and fails the test.
            partial_rows
                .entry((2, base_tid))
                .or_default()
                .extend(encode_partial(&spec.p0_kind, &p0_ids, true));
        } else {
            partial_rows.insert((2, pid), encode_partial(&spec.p0_kind, &p0_ids, false));
        }
        if is_global_part && spec.p1_kind == "ia" {
            partial_rows
                .entry((3, base_tid))
                .or_default()
                .extend(encode_partial(&spec.p1_kind, &p1_ids, true));
        } else {
            partial_rows.insert((3, pid), encode_partial(&spec.p1_kind, &p1_ids, false));
        }
    }

    let partial_rows = Arc::new(partial_rows);
    let table_rows = Arc::new(table_rows);
    let pids_arc = Arc::new(active_parts.iter().map(|&(p, _, _)| p).collect::<Vec<_>>());

    let hook = SelectResultHook {
        select_result_func: Some(Arc::new(
            move |_ctx: &tidb_kv::Context,
                  _dctx: Arc<DistSQLContext>,
                  kv_req: &Request,
                  _tps: Vec<Arc<FieldType>>,
                  cop_plan_ids: Vec<isize>| {
                let partial_rows = Arc::clone(&partial_rows);
                let table_rows = Arc::clone(&table_rows);
                let pids_arc = Arc::clone(&pids_arc);
                let plan_id = cop_plan_ids.first().copied().unwrap_or(0);
                let mut rows = Vec::new();
                if plan_id == 10 {
                    let mut all_keys: Vec<(i64, i64)> = table_rows.keys().copied().collect();
                    all_keys.sort_unstable();
                    for kr in kv_req
                        .key_ranges
                        .as_ref()
                        .into_iter()
                        .flat_map(|krs| krs.ranges().iter())
                        .flat_map(|part| part.iter())
                    {
                        for &(pid, id) in &all_keys {
                            let enc = IntHandle(id).encoded();
                            let rec_key = tidb_tablecodec::encode_row_key(pid, &enc);
                            if rec_key.0 >= kr.start_key.0 && rec_key.0 < kr.end_key.0 {
                                rows.push(table_rows[&(pid, id)].clone());
                            }
                        }
                    }
                } else {
                    let mut matched_pids = Vec::new();
                    for kr in kv_req
                        .key_ranges
                        .as_ref()
                        .into_iter()
                        .flat_map(|krs| krs.ranges().iter())
                        .flat_map(|part| part.iter())
                    {
                        let tid = tidb_tablecodec::decode_table_id(&kr.start_key);
                        if tid > 0 && !matched_pids.contains(&tid) {
                            matched_pids.push(tid);
                        }
                    }
                    if matched_pids.is_empty() {
                        matched_pids.extend(pids_arc.iter().copied());
                    }
                    for pid in matched_pids {
                        if let Some(r) = partial_rows.get(&(plan_id, pid)) {
                            rows.extend(r.iter().cloned());
                        }
                    }
                }
                Box::pin(async move {
                    Ok(Box::new(VecMockSelectResult { rows, pos: 0 }) as Box<dyn SelectResult>)
                })
            },
        )),
    };

    let cols = tbl_info.columns.clone().unwrap();
    let indices = tbl_info.indices.clone().unwrap();

    let mut tbl_schema_cols = vec![int_col(1, 0), int_col(2, 1), int_col(3, 2), int_col(4, 3)];
    if need_part_hdl {
        tbl_schema_cols.push(int_col(tidb_model::ExtraPhysTblID as i64, 4));
    }
    let schema = new_schema(tbl_schema_cols);
    let handle_cols = new_int_handle_cols(int_col(1, 0));

    let make_partial_plan =
        |plan_id: i32, kind: &str| -> (Plan, Option<Arc<IndexInfo>>, tipb::DagRequest) {
            if kind == "pk" {
                let mut ts_cols = vec![int_col(1, 0)];
                if need_part_hdl {
                    ts_cols.push(int_col(tidb_model::ExtraPhysTblID as i64, 1));
                }
                let mut ts = PhysicalTableScan {
                    table: Arc::clone(&tbl_info),
                    columns: vec![Arc::clone(&cols[0])].into(),
                    by_items: by_items.clone(),
                    desc: order_by_in_merge && spec.order_desc,
                    keep_order: order_by_in_merge,
                    ranges: vec![Range {
                        low_val: vec![new_int_datum(0)],
                        high_val: vec![new_int_datum(100_000)],
                        ..Range::default()
                    }],
                    ..PhysicalTableScan::default()
                };
                ts.set_id(plan_id);
                ts.set_schema(new_schema(ts_cols));
                ts.set_stats(Some(Arc::new(StatsInfo {
                    row_count: n as f64,
                    ..StatsInfo::default()
                })));
                let mut dag = tipb::DagRequest::default();
                if need_part_hdl {
                    dag.set_output_offsets(vec![0, 1]);
                } else {
                    dag.set_output_offsets(vec![0]);
                }
                (Arc::new(ts) as Plan, None, dag)
            } else {
                let idx = if kind == "ia" {
                    Arc::clone(&indices[0])
                } else {
                    Arc::clone(&indices[1])
                };
                let mut is = PhysicalIndexScan {
                    table: Arc::clone(&tbl_info),
                    index: Arc::clone(&idx),
                    by_items: by_items.clone(),
                    desc: order_by_in_merge && spec.order_desc,
                    keep_order: order_by_in_merge,
                    ranges: vec![Range {
                        low_val: vec![new_int_datum(0)],
                        high_val: vec![new_int_datum(100_000)],
                        ..Range::default()
                    }],
                    ..PhysicalIndexScan::default()
                };
                is.set_id(plan_id);
                let idx_has_pid = need_part_hdl || idx.global;
                let mut is_cols = vec![int_col(1, 0)];
                if idx_has_pid {
                    is_cols.push(int_col(tidb_model::ExtraPhysTblID as i64, 1));
                }
                is.set_schema(new_schema(is_cols));
                is.set_stats(Some(Arc::new(StatsInfo {
                    row_count: n as f64,
                    ..StatsInfo::default()
                })));
                let mut dag = tipb::DagRequest::default();
                if idx_has_pid {
                    dag.set_output_offsets(vec![0, 1]);
                } else {
                    dag.set_output_offsets(vec![0]);
                }
                (Arc::new(is) as Plan, Some(idx), dag)
            }
        };

    let (p0, idx0, dag0) = make_partial_plan(2, &spec.p0_kind);
    let (p1, idx1, dag1) = make_partial_plan(3, &spec.p1_kind);

    let mut ts = PhysicalTableScan {
        table: Arc::clone(&tbl_info),
        columns: cols.clone().into(),
        ..PhysicalTableScan::default()
    };
    ts.set_id(10);
    ts.set_schema(schema.clone());
    let mut tbl_plans: Vec<Plan> = vec![Arc::new(ts) as Plan];
    if spec.v_min.is_some() || spec.part_min_id.is_some() || spec.part_max_id.is_some() {
        let mut sel = PhysicalSelection::default();
        sel.set_id(11);
        sel.set_children(vec![Arc::clone(&tbl_plans[0])]);
        tbl_plans.push(Arc::new(sel) as Plan);
    }

    let mut tbl_req = tipb::DagRequest::default();
    tbl_req.set_output_offsets((0..schema.columns.len() as u32).collect());

    let pushed_limit = if spec.has_limit && (order_by_in_merge || spec.mode != "order_by_union") {
        Some(PushedDownLimit {
            offset: spec.offset,
            count: spec.count,
        })
    } else {
        None
    };

    let im_ctx = new_index_merge_executor_context(&sctx).unwrap();
    let base = new_base_executor_v2(
        sctx.get_session_vars(),
        &sctx.sql_killer(),
        Some(schema),
        1,
        Vec::new(),
    );
    let builder = new_executor_builder(&sctx, None, Arc::new(TelemetryInfo::default()));
    let drb = DataReaderBuilder {
        plan: None,
        builder,
        dctx: sctx.get_dist_sql_ctx(),
        select_result_hook: hook.clone(),
        index_join_inner: None,
        sql_digest_prefetch: None,
    };

    let mut exec = IndexMergeReaderExecutor::new(
        im_ctx,
        base,
        None,
        tbl,
        vec![idx0, idx1],
        vec![order_by_in_merge && spec.order_desc; 2],
        vec![dag0.into(), dag1.into()],
        42,
        "global".to_owned(),
        "global".to_owned(),
        false,
        tbl_req.into(),
        cols,
        vec![vec![p0], vec![p1]],
        tbl_plans,
        vec![100.0, 100.0],
        32.0,
        drb,
        handle_cols,
        vec![false, false],
        false,
        vec![false, false],
        spec.mode == "intersection",
        by_items,
        pushed_limit,
        order_by_in_merge,
        false,
    );
    exec.ranges = vec![
        vec![Range {
            low_val: vec![new_int_datum(0)],
            high_val: vec![new_int_datum(100_000)],
            ..Range::default()
        }],
        vec![Range {
            low_val: vec![new_int_datum(0)],
            high_val: vec![new_int_datum(100_000)],
            ..Range::default()
        }],
    ];
    if is_part {
        exec.partition_table_mode = true;
        if is_global_part {
            exec.has_global_index = true;
            exec.partition_id_map = active_parts.iter().map(|&(pid, _, _)| pid).collect();
        }
        exec.pruned_partitions = pruned_partitions;
    }
    exec.select_result_hook = hook;

    exec.open_impl(&ctx).await.unwrap();
    let tps = exec.base.meta.ret_field_types().to_vec();
    let mut chk = new_chunk_with_capacity(&tps, 128);
    let mut ids = Vec::new();
    loop {
        exec.next_impl(&ctx, &mut chk).await.unwrap();
        if chk.num_rows() == 0 {
            break;
        }
        for i in 0..chk.num_rows() {
            ids.push(chk.get_row(i).get_int64(0));
        }
    }
    exec.close_impl().await.unwrap();

    if spec.mode == "order_by_union" && !order_by_in_merge {
        if spec.order_desc {
            ids.sort_unstable_by(|a, b| b.cmp(a));
        } else {
            ids.sort_unstable();
        }
        if spec.has_limit {
            let start = (spec.offset as usize).min(ids.len());
            let end = start.saturating_add(spec.count as usize).min(ids.len());
            ids = ids[start..end].to_vec();
        }
    } else if spec.mode != "order_by_union" {
        ids.sort_unstable();
    }
    ids
}

fn vector_path() -> PathBuf {
    let arch = if cfg!(target_arch = "aarch64") {
        "arm64"
    } else {
        "amd64"
    };
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/vectors/v8.5.8")
        .join(arch)
        .join("indexmerge.jsonl.gz")
}

#[tokio::test]
async fn govec_indexmerge() {
    let path = vector_path();
    let file =
        std::fs::File::open(&path).unwrap_or_else(|e| panic!("open {}: {e}", path.display()));
    let reader = BufReader::new(GzDecoder::new(file));

    let mut matched = 0usize;
    let mut bug988_hits = 0usize;
    let mut diffs = Vec::new();

    for (line_no, line) in reader.lines().enumerate() {
        let line = line.unwrap();
        let rec: Value = serde_json::from_str(&line).unwrap();
        if rec.get("govec").is_some() {
            continue;
        }
        let op = rec["op"].as_str().unwrap();
        let args = rec["args"].as_array().unwrap();
        let expected = &rec["out"];
        let src = rec["src"].as_str().unwrap_or("");

        match op {
            "runtime_stat" => {
                let a = parse_stat_spec(&args[0]);
                let b = parse_stat_spec(&args[1]);
                let mut s1 = IndexMergeRuntimeStat::new(a.concurrency);
                s1.index_merge_process
                    .store(a.process_ns, Ordering::Relaxed);
                s1.fetch_idx_time.store(a.fetch_idx_ns, Ordering::Relaxed);
                s1.wait_time.store(a.wait_ns, Ordering::Relaxed);
                s1.fetch_row.store(a.fetch_row_ns, Ordering::Relaxed);
                s1.table_task_num.store(a.table_task_num, Ordering::Relaxed);

                let s2 = IndexMergeRuntimeStat::new(b.concurrency);
                s2.index_merge_process
                    .store(b.process_ns, Ordering::Relaxed);
                s2.fetch_idx_time.store(b.fetch_idx_ns, Ordering::Relaxed);
                s2.wait_time.store(b.wait_ns, Ordering::Relaxed);
                s2.fetch_row.store(b.fetch_row_ns, Ordering::Relaxed);
                s2.table_task_num.store(b.table_task_num, Ordering::Relaxed);

                let str1 = s1.string();
                let clone_str = s1.clone_stats().string();
                s1.merge(&s2);
                let got = json!({
                    "str1": str1,
                    "clone_str": clone_str,
                    "merged_str": s1.string(),
                    "tp": s1.tp(),
                });
                if &got != expected {
                    diffs.push(format!(
                        "line {} ({src}) runtime_stat: got={got} expected={expected}",
                        line_no + 1
                    ));
                } else {
                    matched += 1;
                }
            }
            "pushed_limit" => {
                let offset = args[0].as_u64().unwrap();
                let count = args[1].as_u64().unwrap();
                let batches = args[2].as_array().unwrap();
                let mut lim = PushedDownLimit { offset, count };
                let mut steps = Vec::new();
                for b in batches {
                    let hs: Vec<Handle> = b
                        .as_array()
                        .unwrap()
                        .iter()
                        .map(|v| Handle::Int(IntHandle(v.as_i64().unwrap())))
                        .collect();
                    let (next, out) = pushed_limit_counting_down(&mut lim, hs);
                    let res: Vec<i64> = out.into_iter().map(|h| h.int_value()).collect();
                    steps.push(json!({
                        "next": next,
                        "handles": res,
                        "rem_offset": lim.offset,
                        "rem_count": lim.count,
                    }));
                }
                let got = Value::Array(steps);
                if &got != expected {
                    diffs.push(format!(
                        "line {} ({src}) pushed_limit: got={got} expected={expected}",
                        line_no + 1
                    ));
                } else {
                    matched += 1;
                }
            }
            "index_merge_exec" => {
                let spec = parse_exec_spec(&args[0]);
                let got_ids = replay_index_merge_exec(&spec).await;
                let exp_ids: Vec<i64> = expected["ids"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|v| v.as_i64().unwrap())
                    .collect();
                if is_index_merge_1024_bug(&spec) {
                    assert_eq!(
                        expected.get("is_1024_bug").and_then(|v| v.as_bool()),
                        Some(true),
                        "line {} ({src}): expected is_1024_bug=true",
                        line_no + 1
                    );
                    let full_start = (spec.offset + 1) as i64;
                    let full_end = ((spec.offset + spec.count) as i64).min(1250);
                    let true_ids: Vec<i64> = (full_start..=full_end).collect();
                    let go_end = full_end.min(1024);
                    let go_trunc: Vec<i64> = if full_start <= go_end {
                        (full_start..=go_end).collect()
                    } else {
                        Vec::new()
                    };
                    assert_eq!(exp_ids, go_trunc, "Go #988 truncation shape on {src}");
                    assert_eq!(got_ids, true_ids, "Rust #988 fixed output on {src}");
                    bug988_hits += 1;
                } else if got_ids != exp_ids {
                    diffs.push(format!(
                        "line {} ({src}) index_merge_exec: got len={} {:?} != expected len={} {:?}",
                        line_no + 1,
                        got_ids.len(),
                        &got_ids[..got_ids.len().min(10)],
                        exp_ids.len(),
                        &exp_ids[..exp_ids.len().min(10)],
                    ));
                } else {
                    matched += 1;
                }
            }
            other => panic!("unknown op {other}"),
        }
    }

    assert!(
        diffs.is_empty(),
        "govec_indexmerge found {} diff(s):\n{}",
        diffs.len(),
        diffs.join("\n")
    );
    assert_eq!(bug988_hits, 3, "expected exactly 3 #988 ruled records");
    eprintln!(
        "govec_indexmerge: {} matched, {} ruled (#988 / R67), 0 differences",
        matched, bug988_hits
    );
}
