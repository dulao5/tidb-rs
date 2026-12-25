//! go-file: pkg/executor/detach.go
//!
//! Detaching an executor tree from the session, for a cursor that outlives its statement
//! (`recordSet.TryDetach`).
//!
//! Each supported executor (`TableReaderExecutor`, `IndexReaderExecutor`, `IndexLookUpExecutor`,
//! `ProjectionExec`, `SelectionExec`) detaches its session-backed contexts (`EvalContext` via
//! `detach_into_static`, DistSQL/range/PB contexts via `detach`) and checks optional-property
//! requirements matching Go `pkg/executor/detach.go`.

use std::sync::Arc;

use tidb_expression::eval::RpnState;
use tidb_expression::evaluator::get_optional_eval_props_for_expr;
use tidb_sessionctx::exprctx::BuildContextRef;

use crate::distsql::{
    IndexLookUpExecutor, IndexLookUpExecutorContext, IndexReaderExecutor,
    IndexReaderExecutorContext,
};
use crate::internal::exec::executor::Executor;
use crate::projection::{ProjectionExec, ProjectionExecutorContext};
use crate::select::{SelectionExec, SelectionExecutorContext};
use crate::table_reader::{TableReaderExecutor, TableReaderExecutorContext};

/// Detach detaches the current executor from the session context. After detaching, the
/// session context can be used to execute another statement while this executor is still
/// running. The returning value shows whether this executor is able to be detached.
///
/// NOTE: the implementation of `Detach` should guarantee that no matter whether it returns
/// true or false, both the original executor and the returning executor should be able to be
/// used correctly. This restriction is to make sure that if `Detach(a)` returns `true`, while
/// other children of `a`'s parent returns `false`, the caller can still use the original one.
// go: Detach L1
pub fn detach(original_executor: &dyn Executor) -> Option<Box<dyn Executor>> {
    let mut new_executor = original_executor.detach()?;
    let children = original_executor.all_children();
    let mut new_children = Vec::with_capacity(children.len());
    for child in children {
        let detached = detach(child.as_ref())?;
        new_children.push(detached);
    }
    new_executor.set_all_children(new_children);
    Some(new_executor)
}

/// Recursively checks whether every node in `e`'s executor tree supports detaching.
// glue: phase-1 check ensuring detach_opened leaves the original tree untouched on failure
pub fn can_detach_tree(e: &dyn Executor) -> bool {
    if !e.can_detach() {
        return false;
    }
    e.all_children().iter().all(|c| can_detach_tree(c.as_ref()))
}

/// 2-phase detach for an already-opened executor tree (`recordSet.TryDetach`): verifies the
/// entire tree is detachable first, then transfers owned open streams (`result_handler`,
/// `result`, `IndexLookUp` channels) into the detached tree with zero duplicate DistSQL RPCs.
// glue: 2-phase opened-tree counterpart of Detach for owned Rust DistSQL streams
pub fn detach_opened(original_executor: &mut dyn Executor) -> Option<Box<dyn Executor>> {
    if !can_detach_tree(original_executor) {
        return None;
    }
    detach_opened_unchecked(original_executor)
}

// glue: recursive phase-2 transfer after can_detach_tree returned true
fn detach_opened_unchecked(original_executor: &mut dyn Executor) -> Option<Box<dyn Executor>> {
    let mut new_executor = original_executor.detach_opened()?;
    let children = original_executor.all_children_mut();
    let mut new_children = Vec::with_capacity(children.len());
    for child in children {
        let detached = detach_opened_unchecked(child.as_mut())?;
        new_children.push(detached);
    }
    new_executor.set_all_children(new_children);
    Some(new_executor)
}

/// `tableReaderExecutorContext.Detach`: detaches the table reader's execution context from
/// the session. Under N2 (`M-CTX`) the expression context is already a static snapshot, so
/// this detaches `dctx`, `rctx`, and `build_pb_ctx` and clones the shared handles.
// go: tableReaderExecutorContext.Detach L2 (N2: ExprContext is already static)
pub fn table_reader_executor_context_detach(
    tre_ctx: &TableReaderExecutorContext,
) -> TableReaderExecutorContext {
    let static_expr_ctx: BuildContextRef = Arc::clone(&tre_ctx.ectx) as BuildContextRef;
    TableReaderExecutorContext {
        dctx: Arc::new(tre_ctx.dctx.detach()),
        rctx: Arc::new(tre_ctx.rctx.detach(Arc::clone(&static_expr_ctx))),
        build_pb_ctx: Arc::new(tre_ctx.build_pb_ctx.detach(static_expr_ctx)),
        ectx: Arc::clone(&tre_ctx.ectx),
        stmt_mem_tracker: tre_ctx.stmt_mem_tracker.clone(),
        info_schema: tre_ctx.info_schema.clone(),
        get_ddl_owner: tre_ctx.get_ddl_owner.clone(),
    }
}

/// `indexReaderExecutorContext.Detach`: detaches the index reader's execution context from
/// the session. Under N2 (`M-CTX`) the expression context is already a static snapshot, so
/// this detaches `dctx`, `rctx`, and `build_pb_ctx` and clones the shared handles.
// go: indexReaderExecutorContext.Detach L2 (N2: ExprContext is already static)
pub fn index_reader_executor_context_detach(
    ire_ctx: &IndexReaderExecutorContext,
) -> IndexReaderExecutorContext {
    let static_expr_ctx: BuildContextRef = Arc::clone(&ire_ctx.ectx) as BuildContextRef;
    IndexReaderExecutorContext {
        rctx: Arc::new(ire_ctx.rctx.detach(Arc::clone(&static_expr_ctx))),
        dctx: Arc::new(ire_ctx.dctx.detach()),
        ectx: Arc::clone(&ire_ctx.ectx),
        info_schema: ire_ctx.info_schema.as_ref().map(Arc::clone),
        build_pb_ctx: Arc::new(ire_ctx.build_pb_ctx.detach(static_expr_ctx)),
        stmt_mem_tracker: ire_ctx.stmt_mem_tracker.as_ref().map(Arc::clone),
    }
}

/// `indexLookUpExecutorContext.Detach`: detaches the index lookup's execution context from
/// the session. Under N2 (`M-CTX`) the expression context is already a static snapshot, so
/// this detaches `table_ctx` and returns the detached context cleanly (spec §14 item 6).
// go: indexLookUpExecutorContext.Detach L2 (N2: ExprContext is already static; returns detached context cleanly per spec §14.6)
pub fn index_look_up_executor_context_detach(
    ilu_ctx: &IndexLookUpExecutorContext,
) -> IndexLookUpExecutorContext {
    let mut new_ctx = ilu_ctx.clone();
    new_ctx.table_ctx = table_reader_executor_context_detach(&ilu_ctx.table_ctx);
    new_ctx
}

/// `projectionExecutorContext.Detach`: detaches a session-backed `eval_ctx` into an
/// independent static snapshot (`(*sessionexpr.EvalContext).IntoStatic()`).
// go: projectionExecutorContext.Detach L1 [M-IFACE]
pub fn projection_executor_context_detach(
    p_ctx: &ProjectionExecutorContext,
) -> ProjectionExecutorContext {
    let mut new_ctx = p_ctx.clone();
    if let Some(static_ctx) = p_ctx.eval_ctx.detach_into_static() {
        new_ctx.eval_ctx = static_ctx;
    }
    new_ctx
}

/// `selectionExecutorContext.Detach`: detaches a session-backed `eval_ctx` into an
/// independent static snapshot (`(*sessionexpr.EvalContext).IntoStatic()`).
// go: selectionExecutorContext.Detach L1 [M-IFACE]
pub fn selection_executor_context_detach(
    s_ctx: &SelectionExecutorContext,
) -> SelectionExecutorContext {
    let mut new_ctx = s_ctx.clone();
    new_ctx.armed_eval_ctx = None;
    if let Some(static_ctx) = s_ctx.eval_ctx.detach_into_static() {
        new_ctx.eval_ctx = static_ctx;
    }
    new_ctx
}

/// `TableReaderExecutor.Detach`: detaches the table reader from the session context.
// go: TableReaderExecutor.Detach L1
pub fn table_reader_executor_detach(e: &TableReaderExecutor) -> Option<Box<dyn Executor>> {
    Some(Box::new(table_reader_executor_detach_struct(e)))
}

/// Phase-2 detach for an already-opened `TableReaderExecutor`, transferring `result_handler`.
// glue: transfers owned TableResultHandler without re-opening DistSQL
pub fn table_reader_executor_detach_opened(
    e: &mut TableReaderExecutor,
) -> Option<Box<dyn Executor>> {
    let mut new_exec = table_reader_executor_detach_struct(e);
    new_exec.result_handler = e.result_handler.take();
    Some(Box::new(new_exec))
}

// glue: shared TableReaderExecutor detached clone helper
fn table_reader_executor_detach_struct(e: &TableReaderExecutor) -> TableReaderExecutor {
    TableReaderExecutor {
        ctx: table_reader_executor_context_detach(&e.ctx),
        base: e.base.clone_without_children(),
        index_usage_reporter: e.index_usage_reporter.clone(),
        table: e.table.clone(),
        kv_range_builder: e.kv_range_builder.clone(),
        ranges: e.ranges.clone(),
        grouped_ranges: e.grouped_ranges.clone(),
        group_by_col_idxs: e.group_by_col_idxs.clone(),
        kv_ranges: e.kv_ranges.clone(),
        dag_pb: e.dag_pb.clone(),
        start_ts: e.start_ts,
        txn_scope: e.txn_scope.clone(),
        read_replica_scope: e.read_replica_scope.clone(),
        is_staleness: e.is_staleness,
        net_data_size: e.net_data_size,
        columns: e.columns.clone(),
        result_handler: None,
        plans: e.plans.clone(),
        table_plan: e.table_plan.clone(),
        mem_tracker: e.mem_tracker.clone(),
        select_result_hook: e.select_result_hook.clone(),
        keep_order: e.keep_order,
        desc: e.desc,
        by_items: e.by_items.clone(),
        paging: e.paging,
        store_type: e.store_type,
        cor_col_in_filter: e.cor_col_in_filter,
        cor_col_in_access: e.cor_col_in_access,
        virtual_column_index: e.virtual_column_index.clone(),
        virtual_column_ret_field_types: e.virtual_column_ret_field_types.clone(),
        batch_cop: e.batch_cop,
        dummy: e.dummy,
    }
}

/// `IndexReaderExecutor.Detach`: detaches the index reader from the session context.
// go: IndexReaderExecutor.Detach L1
pub fn index_reader_executor_detach(e: &IndexReaderExecutor) -> Option<Box<dyn Executor>> {
    Some(Box::new(index_reader_executor_detach_struct(e)))
}

/// Phase-2 detach for an already-opened `IndexReaderExecutor`, transferring `result`.
// glue: transfers owned SelectResult without re-opening DistSQL
pub fn index_reader_executor_detach_opened(
    e: &mut IndexReaderExecutor,
) -> Option<Box<dyn Executor>> {
    let mut new_exec = index_reader_executor_detach_struct(e);
    new_exec.result = e.result.take();
    Some(Box::new(new_exec))
}

// glue: shared IndexReaderExecutor detached clone helper
fn index_reader_executor_detach_struct(e: &IndexReaderExecutor) -> IndexReaderExecutor {
    IndexReaderExecutor {
        ctx: index_reader_executor_context_detach(&e.ctx),
        base: e.base.clone_without_children(),
        index_usage_reporter: e.index_usage_reporter.clone(),
        table: e.table.as_ref().map(Arc::clone),
        index: Arc::clone(&e.index),
        physical_table_id: e.physical_table_id,
        ranges: e.ranges.clone(),
        grouped_ranges: e.grouped_ranges.clone(),
        partitions: e.partitions.clone(),
        part_range_map: e.part_range_map.clone(),
        kv_ranges: e.kv_ranges.clone(),
        dag_pb: e.dag_pb.clone(),
        start_ts: e.start_ts,
        txn_scope: e.txn_scope.clone(),
        read_replica_scope: e.read_replica_scope.clone(),
        is_staleness: e.is_staleness,
        net_data_size: e.net_data_size,
        result: None,
        columns: e.columns.clone(),
        output_columns: e.output_columns.clone(),
        partition_id_map: e.partition_id_map.clone(),
        paging: e.paging,
        keep_order: e.keep_order,
        desc: e.desc,
        by_items: e.by_items.clone(),
        cor_col_in_filter: e.cor_col_in_filter,
        cor_col_in_access: e.cor_col_in_access,
        idx_cols: e.idx_cols.clone(),
        col_lens: e.col_lens.clone(),
        plans: e.plans.clone(),
        mem_tracker: e.mem_tracker.as_ref().map(Arc::clone),
        select_result_hook: e.select_result_hook.clone(),
        dummy: e.dummy,
    }
}

/// `IndexLookUpExecutor.Detach`: detaches the index lookup executor from the session context.
// go: IndexLookUpExecutor.Detach L1
pub fn index_look_up_executor_detach(e: &IndexLookUpExecutor) -> Option<Box<dyn Executor>> {
    Some(Box::new(index_look_up_executor_detach_struct(e)))
}

/// Phase-2 detach for an already-opened `IndexLookUpExecutor`, transferring live worker channels.
// glue: transfers owned IndexLookUp channels/worker handles without re-opening DistSQL
pub fn index_look_up_executor_detach_opened(
    e: &mut IndexLookUpExecutor,
) -> Option<Box<dyn Executor>> {
    let mut new_exec = index_look_up_executor_detach_struct(e);
    new_exec.finished_tx = e.finished_tx.take();
    new_exec.result_rx = e.result_rx.take();
    new_exec.result_curr = e.result_curr.take();
    new_exec.idx_worker_handle = e.idx_worker_handle.take();
    new_exec.tbl_worker_handles = std::mem::take(&mut e.tbl_worker_handles);
    new_exec.worker_started = std::mem::take(&mut e.worker_started);
    new_exec.stats = e.stats.take();
    Some(Box::new(new_exec))
}

// glue: shared IndexLookUpExecutor detached clone helper
fn index_look_up_executor_detach_struct(e: &IndexLookUpExecutor) -> IndexLookUpExecutor {
    IndexLookUpExecutor {
        ctx: index_look_up_executor_context_detach(&e.ctx),
        base: e.base.clone_without_children(),
        index_usage_reporter: e.index_usage_reporter.clone(),
        table: e.table.as_ref().map(Arc::clone),
        index: Arc::clone(&e.index),
        ranges: e.ranges.clone(),
        grouped_ranges: e.grouped_ranges.clone(),
        dag_pb: e.dag_pb.clone(),
        start_ts: e.start_ts,
        txn_scope: e.txn_scope.clone(),
        read_replica_scope: e.read_replica_scope.clone(),
        is_staleness: e.is_staleness,
        handle_idx: e.handle_idx.clone(),
        handle_cols: e.handle_cols.clone(),
        primary_key_index: e.primary_key_index.as_ref().map(Arc::clone),
        table_request: e.table_request.clone(),
        columns: e.columns.clone(),
        partition_id_map: e.partition_id_map.clone(),
        data_reader_builder: e.data_reader_builder.clone(),
        idx_net_data_size: e.idx_net_data_size,
        avg_row_size: e.avg_row_size,
        partition_table_mode: e.partition_table_mode,
        pruned_partitions: e.pruned_partitions.clone(),
        partition_range_map: e.partition_range_map.clone(),
        finished_tx: None,
        result_rx: None,
        result_curr: None,
        idx_worker_handle: None,
        tbl_worker_handles: Vec::new(),
        mem_tracker: e.mem_tracker.as_ref().map(Arc::clone),
        check_index_value: e.check_index_value.clone(),
        grouped_kv_ranges: e.grouped_kv_ranges.clone(),
        worker_started: false,
        by_items: e.by_items.clone(),
        keep_order: e.keep_order,
        desc: e.desc,
        index_paging: e.index_paging,
        cor_col_in_idx_side: e.cor_col_in_idx_side,
        cor_col_in_tbl_side: e.cor_col_in_tbl_side,
        cor_col_in_access: e.cor_col_in_access,
        idx_plans: e.idx_plans.clone(),
        idx_plan_un_nature_orders: e.idx_plan_un_nature_orders.clone(),
        tbl_plans: e.tbl_plans.clone(),
        idx_cols: e.idx_cols.clone(),
        col_lens: e.col_lens.clone(),
        pushed_limit: e.pushed_limit,
        stats: None,
        select_result_hook: e.select_result_hook.clone(),
        dummy: e.dummy,
        index_look_up_push_down: e.index_look_up_push_down,
    }
}

/// `ProjectionExec.Detach`: detaches the projection executor from the session context.
/// Returns `None` if any expression requires an optional evaluation property.
// go: ProjectionExec.Detach L1
pub fn projection_exec_detach(e: &ProjectionExec) -> Option<Box<dyn Executor>> {
    // check whether the `Projection` requires any optional property
    // Now, no optional property is copied, so if it requires any optional property, it should return false.
    if !e.evaluator_suit.required_optional_eval_props().is_empty() {
        return None;
    }
    let ctx = projection_executor_context_detach(&e.ctx);
    Some(Box::new(e.detach_struct(ctx)))
}

/// Phase-2 detach for an already-opened `ProjectionExec`, transferring its pre-allocated
/// chunk and memory-tracker ownership cleanly before workers have been spawned.
// glue: transfers owned ProjectionExec open state without leaking FinalDetach
pub fn projection_exec_detach_opened(e: &mut ProjectionExec) -> Option<Box<dyn Executor>> {
    if !e.can_detach_impl() {
        return None;
    }
    let ctx = projection_executor_context_detach(&e.ctx);
    Some(Box::new(e.detach_opened_struct(ctx)))
}

/// `SelectionExec.Detach`: detaches the selection executor from the session context.
/// Returns `None` if any filter expression requires an optional evaluation property.
// go: SelectionExec.Detach L1
pub fn selection_exec_detach(e: &SelectionExec) -> Option<Box<dyn Executor>> {
    // check whether the `Selection` requires any optional property
    // Now, no optional property is copied, so if it requires any optional property, it should return false.
    for expr in &e.filters {
        if !get_optional_eval_props_for_expr(expr).is_empty() {
            return None;
        }
    }
    Some(Box::new(selection_exec_detach_struct(e)))
}

/// Phase-2 detach for an already-opened `SelectionExec`, transferring its buffered chunk
/// and memory-tracker ownership cleanly.
// glue: transfers owned SelectionExec open state without duplicate memory accounting
pub fn selection_exec_detach_opened(e: &mut SelectionExec) -> Option<Box<dyn Executor>> {
    for expr in &e.filters {
        if !get_optional_eval_props_for_expr(expr).is_empty() {
            return None;
        }
    }
    let mut new_exec = selection_exec_detach_struct(e);
    new_exec.selected = std::mem::take(&mut e.selected);
    new_exec.input_row = e.input_row.take();
    new_exec.child_result = e.child_result.take();
    new_exec.mem_tracker = e.mem_tracker.take();
    new_exec.rpn = std::mem::take(&mut e.rpn);
    Some(Box::new(new_exec))
}

// glue: shared SelectionExec detached clone helper
fn selection_exec_detach_struct(e: &SelectionExec) -> SelectionExec {
    SelectionExec {
        ctx: selection_executor_context_detach(&e.ctx),
        base: e.base.clone_without_children(),
        batched: e.batched,
        has_sleep: e.has_sleep,
        has_decode_sql_digests: e.has_decode_sql_digests,
        filters: e.filters.clone(),
        selected: Vec::new(),
        input_row: None,
        child_result: None,
        mem_tracker: None,
        eval_state: e.eval_state.clone(),
        rpn: RpnState::default(),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use async_trait::async_trait;
    use tidb_base::Error;
    use tidb_base::mysql::TypeLonglong;
    use tidb_chunk::chunk::Chunk;
    use tidb_expression::column::Column;
    use tidb_expression::constant::Constant;
    use tidb_expression::evaluator::new_evaluator_suite;
    use tidb_expression::expression::Expr;
    use tidb_expression::scalar_function::new_function;
    use tidb_expression::schema::new_schema;
    use tidb_expression::{ExprRef, Schema};
    use tidb_memory::sqlkiller::SqlKiller;
    use tidb_model::ColumnInfo;
    use tidb_sessionctx::exprctx::{BuildContext, EvalContextRef};
    use tidb_sessionctx::exprstatic::new_expr_context;
    use tidb_sessionctx::variable::session::{GlobalVarAccessor, SessionVars};
    use tidb_types::datum::{Datum, new_int_datum};
    use tidb_types::field_type::new_field_type;

    use super::*;
    use crate::exec::ExecCtx;
    use crate::internal::exec::executor::{
        self as exec, BaseExecutorV2, Executor, new_base_executor, new_base_executor_v2,
    };
    use crate::select::{RecordIterTable, new_table_scan_exec};

    struct NoGlobals;
    impl GlobalVarAccessor for NoGlobals {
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

    fn test_vars_and_killer() -> (SessionVars, Arc<SqlKiller>) {
        (SessionVars::new(Box::new(NoGlobals)), SqlKiller::new())
    }

    /// Minimal detachable in-memory leaf executor yielding fixed `i64` rows.
    struct DetachableRowsExec {
        base: BaseExecutorV2,
        rows: Vec<i64>,
        pos: usize,
    }

    impl DetachableRowsExec {
        fn new(rows: Vec<i64>) -> Self {
            let (vars, killer) = test_vars_and_killer();
            let base = new_base_executor_v2(&vars, &killer, Some(make_int_schema()), 1, Vec::new());
            Self { base, rows, pos: 0 }
        }
    }

    #[async_trait]
    impl Executor for DetachableRowsExec {
        fn go_type_name(&self) -> &'static str {
            "*executor.DetachableRowsExec"
        }
        fn base(&self) -> &BaseExecutorV2 {
            &self.base
        }
        fn base_mut(&mut self) -> &mut BaseExecutorV2 {
            &mut self.base
        }
        async fn open(&mut self, _ctx: &ExecCtx) -> Result<(), Error> {
            self.pos = 0;
            Ok(())
        }
        async fn next(&mut self, _ctx: &ExecCtx, req: &mut Chunk) -> Result<(), Error> {
            req.reset();
            let cap = self.base.alloc.max_chunk_size().max(1) as usize;
            let end = (self.pos + cap).min(self.rows.len());
            for &v in &self.rows[self.pos..end] {
                req.append_int64(0, v);
            }
            self.pos = end;
            Ok(())
        }
        fn detach(&self) -> Option<Box<dyn Executor>> {
            Some(Box::new(Self {
                base: self.base.clone_without_children(),
                rows: self.rows.clone(),
                pos: self.pos,
            }))
        }
        fn can_detach(&self) -> bool {
            true
        }
        fn detach_opened(&mut self) -> Option<Box<dyn Executor>> {
            self.detach()
        }
    }

    fn int_col(index: usize) -> ExprRef {
        Expr::Column(Column {
            unique_id: 1,
            index: index as isize,
            ret_type: Arc::new(new_field_type(TypeLonglong)),
            ..Default::default()
        })
        .into_ref()
    }

    fn int_const(v: i64) -> ExprRef {
        Expr::Constant(Constant::new(
            new_int_datum(v),
            new_field_type(TypeLonglong),
        ))
        .into_ref()
    }

    fn make_int_schema() -> Schema {
        new_schema(vec![Arc::new(Column {
            unique_id: 1,
            index: 0,
            ret_type: Arc::new(new_field_type(TypeLonglong)),
            ..Default::default()
        })])
    }

    async fn collect_i64(e: &mut dyn Executor, ctx: &ExecCtx) -> Vec<i64> {
        let mut out = Vec::new();
        let mut chk = exec::new_first_chunk(e);
        loop {
            exec::next(ctx, e, &mut chk).await.unwrap();
            if chk.num_rows() == 0 {
                break;
            }
            for i in 0..chk.num_rows() {
                out.push(chk.get_row(i).get_int64(0));
            }
        }
        out
    }

    #[tokio::test]
    async fn d122_projection_and_selection_detach_unopened_and_opened() {
        let expr_ctx = new_expr_context(Vec::new());
        let eval_ctx: EvalContextRef = expr_ctx.get_eval_ctx();
        let (vars, killer) = test_vars_and_killer();
        let exec_ctx = ExecCtx::new(vars.stmt_ctx_arc());

        // Filter: col0 > 2
        let gt_expr = new_function(
            expr_ctx.as_ref(),
            "gt",
            new_field_type(TypeLonglong),
            vec![int_col(0), int_const(2)],
        )
        .unwrap();
        // Projection: col0 + 10
        let plus_expr = new_function(
            expr_ctx.as_ref(),
            "plus",
            new_field_type(TypeLonglong),
            vec![int_col(0), int_const(10)],
        )
        .unwrap();

        let make_tree = |num_workers: i64| -> Box<dyn Executor> {
            let leaf: Box<dyn Executor> = Box::new(DetachableRowsExec::new(vec![1, 2, 3, 4, 5]));
            let sel = SelectionExec {
                ctx: SelectionExecutorContext {
                    stmt_mem_tracker: None,
                    eval_ctx: Arc::clone(&eval_ctx),
                    enable_vectorized_expression: true,
                    restricted_sql_executor: None,
                    prefetched_sql_digests: None,
                    armed_eval_ctx: None,
                },
                base: new_base_executor_v2(&vars, &killer, Some(make_int_schema()), 2, vec![leaf]),
                batched: false,
                has_sleep: false,
                has_decode_sql_digests: false,
                filters: vec![Arc::clone(&gt_expr)].into(),
                selected: Vec::new(),
                input_row: None,
                child_result: None,
                mem_tracker: None,
                eval_state: Default::default(),
                rpn: RpnState::default(),
            };
            let proj_ctx = ProjectionExecutorContext {
                stmt_mem_tracker: None,
                stmt_runtime_stats_coll: None,
                eval_ctx: Arc::clone(&eval_ctx),
                enable_vectorized_expression: true,
                restricted_sql_executor: None,
                prefetched_sql_digests: None,
            };
            let suite = new_evaluator_suite(&[Arc::clone(&plus_expr)], false);
            Box::new(ProjectionExec::new(
                proj_ctx,
                new_base_executor_v2(
                    &vars,
                    &killer,
                    Some(make_int_schema()),
                    3,
                    vec![Box::new(sel)],
                ),
                num_workers,
                suite,
                false,
            ))
        };

        // 1. Unopened `detach` leaves both original and detached usable (Go detach.go contract).
        for num_workers in [0i64, 2] {
            let mut orig = make_tree(num_workers);
            assert!(can_detach_tree(orig.as_ref()));
            let mut detached = detach(orig.as_ref()).expect("Projection->Selection must detach");

            exec::open(&exec_ctx, orig.as_mut()).await.unwrap();
            assert_eq!(
                collect_i64(orig.as_mut(), &exec_ctx).await,
                vec![13, 14, 15]
            );
            exec::close(orig.as_mut()).await.unwrap();

            exec::open(&exec_ctx, detached.as_mut()).await.unwrap();
            assert_eq!(
                collect_i64(detached.as_mut(), &exec_ctx).await,
                vec![13, 14, 15]
            );
            exec::close(detached.as_mut()).await.unwrap();
        }

        // 2. Opened `detach_opened` transfers open state cleanly (both unparallel & parallel).
        for num_workers in [0i64, 2] {
            let mut orig = make_tree(num_workers);
            exec::open(&exec_ctx, orig.as_mut()).await.unwrap();
            assert!(can_detach_tree(orig.as_ref()));
            let mut detached =
                detach_opened(orig.as_mut()).expect("opened Projection->Selection must detach");
            // Dropping original after transfer must not break the detached tree.
            drop(orig);
            assert_eq!(
                collect_i64(detached.as_mut(), &exec_ctx).await,
                vec![13, 14, 15]
            );
            exec::close(detached.as_mut()).await.unwrap();
        }
    }

    #[tokio::test]
    async fn d122_projection_and_selection_refuse_detach_on_optional_eval_props() {
        let expr_ctx = new_expr_context(Vec::new());
        let eval_ctx: EvalContextRef = expr_ctx.get_eval_ctx();
        let (vars, killer) = test_vars_and_killer();

        // `CONNECTION_ID()` requires an optional eval property (`OptPropSessionVars` / `ConnectionID`).
        let conn_id_expr = new_function(
            expr_ctx.as_ref(),
            "connection_id",
            new_field_type(TypeLonglong),
            Vec::new(),
        )
        .unwrap();
        assert!(
            !get_optional_eval_props_for_expr(&conn_id_expr).is_empty(),
            "CONNECTION_ID() must require an optional eval prop"
        );

        // Projection with optional prop -> detach returns None.
        let leaf: Box<dyn Executor> = Box::new(DetachableRowsExec::new(vec![1]));
        let proj = ProjectionExec::new(
            ProjectionExecutorContext {
                stmt_mem_tracker: None,
                stmt_runtime_stats_coll: None,
                eval_ctx: Arc::clone(&eval_ctx),
                enable_vectorized_expression: true,
                restricted_sql_executor: None,
                prefetched_sql_digests: None,
            },
            new_base_executor_v2(&vars, &killer, Some(make_int_schema()), 10, vec![leaf]),
            0,
            new_evaluator_suite(&[Arc::clone(&conn_id_expr)], false),
            false,
        );
        assert!(!proj.can_detach());
        assert!(detach(&proj).is_none());

        // Selection with optional prop -> detach returns None.
        let leaf2: Box<dyn Executor> = Box::new(DetachableRowsExec::new(vec![1]));
        let sel = SelectionExec {
            ctx: SelectionExecutorContext {
                stmt_mem_tracker: None,
                eval_ctx: Arc::clone(&eval_ctx),
                enable_vectorized_expression: true,
                restricted_sql_executor: None,
                prefetched_sql_digests: None,
                armed_eval_ctx: None,
            },
            base: new_base_executor_v2(&vars, &killer, Some(make_int_schema()), 11, vec![leaf2]),
            batched: false,
            has_sleep: false,
            has_decode_sql_digests: false,
            filters: vec![conn_id_expr].into(),
            selected: Vec::new(),
            input_row: None,
            child_result: None,
            mem_tracker: None,
            eval_state: Default::default(),
            rpn: RpnState::default(),
        };
        assert!(!sel.can_detach());
        assert!(detach(&sel).is_none());
    }

    #[tokio::test]
    async fn d122_table_scan_exec_iterates_virtual_records_and_reopens() {
        struct StaticVirtualTable(Vec<i64>);
        impl RecordIterTable for StaticVirtualTable {
            fn iter_records(
                &self,
                _cols: &[ColumnInfo],
                f: &mut dyn FnMut(&[Datum]) -> Result<bool, Error>,
            ) -> Result<(), Error> {
                for &v in &self.0 {
                    if !f(&[new_int_datum(v)])? {
                        break;
                    }
                }
                Ok(())
            }
        }

        let (vars, killer) = test_vars_and_killer();
        let exec_ctx = ExecCtx::new(vars.stmt_ctx_arc());
        let base = new_base_executor(&vars, &killer, Some(make_int_schema()), 20, Vec::new());
        let mut scan = new_table_scan_exec(
            base,
            Arc::new(StaticVirtualTable(vec![10, 20, 30, 40, 50])),
            vec![ColumnInfo::default()],
        );

        exec::open(&exec_ctx, &mut scan).await.unwrap();
        assert_eq!(
            collect_i64(&mut scan, &exec_ctx).await,
            vec![10, 20, 30, 40, 50]
        );
        // Matching Go TiDB v8.5.8 TableScanExec.Open: Open clears virtualTableChunkList
        // without resetting virtualTableChunkIdx, so re-opening after draining yields 0 rows.
        exec::open(&exec_ctx, &mut scan).await.unwrap();
        assert!(scan.virtual_table_chunk_list.is_none());
        assert_eq!(collect_i64(&mut scan, &exec_ctx).await, Vec::<i64>::new());
        exec::close(&mut scan).await.unwrap();
    }
}
