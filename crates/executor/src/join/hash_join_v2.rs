//! go-file: pkg/executor/join/hash_join_v2.go
//!
//! `HashJoinV2Exec`, the concurrent worker shell of Hash Join v2 (block D12.6 Slice S3;
//! CLAUDE.md Rule 14; spec `specs/D12.6-hash-join/v2-spec.md` §4.1–§4.7).
//!
//! Architecture & invariants:
//! - Pure computation lives in the synchronous Core (`tagged_ptr`, `join_table_meta`,
//!   `join_row_table`, `row_table_builder`, `hash_table_v2`, `base_join_probe`,
//!   `inner_join_probe`, `outer_join_probe`, `hash_join_v2_core`).
//! - Phase 1 (split & append to row table): 1 build fetcher task feeds `src_chk_ch` (cap=1)
//!   consumed by `concurrency` build workers, each writing into its private partition table
//!   slot (`WorkerRowTables`) with its own `TrackedAlloc::new_account()` (zero cross-worker
//!   contention, §4.5.2).
//! - Phase 2 (merge & parallel bucket build): coordinator merges worker segments, splits
//!   disjoint segment slices into `BuildTaskItem`s, and `concurrency` workers build buckets
//!   in parallel (`SubTable::build_segment_slice`, zero `unsafe`, zero copies), then publishes
//!   one read-only `Arc<PublishedBuildV2>` before closing `build_finished`.
//! - Phase 3 (probe & unmatched scan): reuses `hash_join_base.rs` (`ProbeSideTupleFetcherBase`,
//!   `fetch_probe_side_chunks`, `wait4_build_side`, `ProbeWorkerBase`). Each probe worker
//!   borrows `&HashTableV2` and `&TypeContext` (`type_ctx_ref()`), zero hot-path `Arc` clones.
//! - Lifecycle: `Close` signals `close_ch`, drains channels, joins all tasks, puts children and
//!   workers back for re-`Open`, releases `PublishedBuildV2`, registers `HashJoinRuntimeStatsV2`,
//!   and closes children. `Drop` aborts all spawned tasks; `FinalDetach` (held by the executor,
//!   every task, and `TrackedAlloc::new_holding`) zeros and detaches trackers once the last
//!   owner drops (N3 §3.5).

use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Instant;

use allocator_api2::vec::Vec as AllocVec;
use async_trait::async_trait;
use tidb_base::{Error, mysql};
use tidb_chunk::chunk::{Chunk, new_empty_chunk};
use tidb_chunk::chunk_in_disk::DataInDiskByChunks;
use tidb_execdetails::execdetails::RuntimeStatsColl;
use tidb_expression::ExprRef;
use tidb_expression::eval::RpnState;
use tidb_expression::expression::EvalState;
use tidb_memory::TrackedAlloc;
use tidb_memory::action::{ActionOnExceed, ActionRef};
use tidb_memory::tracker::{Tracker, new_tracker};
use tidb_parser::types::FieldType;
use tidb_planner::logicalop::logical_join::JoinType;
use tidb_runtime::WaitGroup;
use tidb_sessionctx::exprctx::EvalContextRef;
use tidb_sessionctx::variable::tidb_vars::EnableTmpStorageOnOOM;
use tokio::sync::{mpsc, watch};
use tokio::task::{AbortHandle, JoinHandle};

use super::base_join_probe::{JoinProbeV2, new_join_probe};
use super::hash_join_base::{
    BuildWorkerBase, HashJoinCtxBase, HashjoinWorkerResult, ProbeChkResource,
    ProbeSideTupleFetcherBase, ProbeWorkerBase, check_and_spill_row_table_if_needed,
    initialize_for_probe,
};
use super::hash_join_spill::{HashJoinSpillAction, new_hash_join_spill_action};
use super::hash_join_spill_helper::{
    HashJoinSpillHelper, RestorePartition, WorkerRowTablesSlot, close_restored_disk_containers,
    mark_closed_restored_disk_containers, new_hash_join_spill_helper,
};
use super::hash_join_v1::run_in;
use super::hash_join_v2_core::{
    BuildTask, HashJoinCtxV2Core, HashJoinRuntimeStatsV2, HashTableContext,
    SharedHashJoinRuntimeStatsV2, create_build_task_list, set_max_value, setup_partition_info,
};
use super::hash_table_v2::{HashTableV2, SubTable};
use super::join_row_table::{RowTable, RowTableSegment};
use super::join_table_meta::new_table_meta;
use super::row_table_builder::{RowTableBuilder, create_row_table_builder};
use super::tagged_ptr::TagPtrHelper;
use crate::exec::{ExecCtx, spawn_spill_blocking};
use crate::final_detach::{FinalDetach, Owned, OwnedTask};
use crate::internal::exec::executor::{BaseExecutor, BaseExecutorV2, Executor};
use crate::sortexec::sort_util::{FinishCh, get_recover_error, new_finish_ch};

/// Immutable configuration passed from `executorBuilder.buildHashJoinV2` into [`HashJoinV2Exec`].
pub struct HashJoinV2Config {
    pub eval_ctx: EvalContextRef,
    pub enable_vectorized_expression: bool,
    pub init_chunk_size: usize,
    pub max_chunk_size: usize,
    pub join_type: JoinType,
    pub right_as_build_side: bool,
    pub concurrency: usize,
    pub build_side_child: usize,
    pub build_filter: Vec<ExprRef>,
    pub probe_filter: Vec<ExprRef>,
    pub other_condition: Vec<ExprRef>,
    pub l_used: Vec<usize>,
    pub r_used: Vec<usize>,
    pub l_used_in_other_condition: Vec<usize>,
    pub r_used_in_other_condition: Vec<usize>,
    pub build_key_col_idx: Vec<usize>,
    pub build_types: Vec<FieldType>,
    pub build_key_types: Vec<FieldType>,
    pub probe_key_col_idx: Vec<usize>,
    pub probe_key_types: Vec<FieldType>,
    pub joined_types: Vec<FieldType>,
}

/// Published read-only hash table, tag helper, and spilled-partition mask shared by all probe and
/// scan tasks (§4.5.2, §4.7).
pub struct PublishedBuildV2 {
    pub hash_table: HashTableV2,
    pub tag_helper: TagPtrHelper,
    pub spilled_partitions: Vec<bool>,
}

type PublishedBuildSlot = Arc<OnceLock<Arc<PublishedBuildV2>>>;
type TaskAborts = Arc<parking_lot::Mutex<Vec<AbortHandle>>>;

/// Worker-local build state matching Go's `BuildWorkerV2`.
pub struct BuildWorkerV2 {
    pub worker_id: usize,
    pub build_key_col_idx: Vec<usize>,
    pub build_types: Vec<FieldType>,
    pub has_nullable_key: bool,
    pub builder: Option<RowTableBuilder>,
    pub restored_chk_buf: Option<Chunk>,
    pub eval_state: EvalState,
    pub rpn: RpnState,
}

/// Constructs a [`BuildWorkerV2`] matching Go `NewJoinBuildWorkerV2`.
// go: NewJoinBuildWorkerV2 L2 (BuildSideExec stays on the executor's child list until start)
pub fn new_join_build_worker_v2(
    worker_id: usize,
    build_key_col_idx: Vec<usize>,
    build_types: Vec<FieldType>,
) -> BuildWorkerV2 {
    let has_nullable_key = build_key_col_idx
        .iter()
        .any(|&idx| !mysql::has_not_null_flag(build_types[idx].get_flag()));
    BuildWorkerV2 {
        worker_id,
        build_key_col_idx,
        build_types,
        has_nullable_key,
        builder: None,
        restored_chk_buf: None,
        eval_state: EvalState::new(),
        rpn: RpnState::default(),
    }
}

impl BuildWorkerV2 {
    /// Returns finalized/open segments in `worker_tables[part_id]` (used by S4 spill).
    // go: BuildWorkerV2.getSegmentsInRowTable L2 (operates on worker's own partition slice)
    pub fn get_segments_in_row_table<'a>(
        &self,
        worker_tables: &'a [Option<RowTable>],
        part_id: usize,
    ) -> Option<&'a [RowTableSegment]> {
        worker_tables
            .get(part_id)
            .and_then(|opt| opt.as_ref())
            .map(RowTable::get_segments)
    }

    /// Clears segments in `worker_tables[part_id]` (used by S4 spill).
    // go: BuildWorkerV2.clearSegmentsInRowTable L2 (operates on worker's own partition slice)
    pub fn clear_segments_in_row_table(
        &self,
        worker_tables: &mut [Option<RowTable>],
        part_id: usize,
    ) {
        if let Some(Some(rt)) = worker_tables.get_mut(part_id) {
            rt.clear_segments();
        }
    }

    /// Records partition-stage duration into `stats`.
    // go: BuildWorkerV2.updatePartitionData L1
    pub fn update_partition_data(stats: Option<&HashJoinRuntimeStatsV2>, cost: i64) {
        if let Some(s) = stats {
            s.partition_data.fetch_add(cost, Ordering::SeqCst);
            set_max_value(&s.max_partition_data, cost);
        }
    }

    /// Processes one build-side chunk into this worker's private partition tables and updates
    /// `cost` (in nanoseconds).
    // go: BuildWorkerV2.processOneChunk L2 (uses worker-local tables and borrowed Core refs; failpoint not ported)
    #[allow(clippy::too_many_arguments)]
    fn process_one_chunk(
        &mut self,
        chk: &mut Chunk,
        core: &HashJoinCtxV2Core,
        eval_ctx: &dyn tidb_expression::context::EvalContext,
        worker_tables: &mut [Option<RowTable>],
        worker_alloc: &TrackedAlloc,
        killer: &tidb_memory::sqlkiller::SqlKiller,
        cost: &mut i64,
    ) -> Result<(), Error> {
        let start = Instant::now();
        let type_ctx = eval_ctx.type_ctx_ref();
        let builder = self
            .builder
            .as_mut()
            .expect("RowTableBuilder must be initialized before process_one_chunk");
        let res = builder.process_one_chunk_in(
            chk,
            &type_ctx,
            eval_ctx,
            &self.eval_state,
            &mut self.rpn,
            core.enable_vectorized_expression,
            &core.build_filter,
            &core.hash_table_meta,
            core.partition_mask_offset,
            core.partition_number,
            worker_tables,
            worker_alloc,
            killer,
        );
        *cost += start.elapsed().as_nanos() as i64;
        res
    }

    /// Single-chunk body of `splitPartitionAndAppendToRowTable`, signaling `syncer` on exit
    /// (including panic unwind, matching Go's deferred `fetcherAndWorkerSyncer.Done()`).
    // go: BuildWorkerV2.splitPartitionAndAppendToRowTableImpl L2 (triggerIntest not ported; worker-local lock never held across await; panic-safe SyncerDoneGuard [M-DEFER])
    #[allow(clippy::too_many_arguments)]
    fn split_partition_and_append_to_row_table_impl(
        &mut self,
        mut chk: Chunk,
        core: &HashJoinCtxV2Core,
        eval_ctx: &dyn tidb_expression::context::EvalContext,
        worker_slot: &WorkerRowTablesSlot,
        worker_alloc: &TrackedAlloc,
        killer: &tidb_memory::sqlkiller::SqlKiller,
        syncer: Option<&WaitGroup>,
        has_err: bool,
        cost: &mut i64,
    ) -> Result<(), Error> {
        struct SyncerDoneGuard<'a>(Option<&'a WaitGroup>);
        impl Drop for SyncerDoneGuard<'_> {
            // glue: M-DEFER RAII syncer.Done() on normal return or panic unwind
            fn drop(&mut self) {
                if let Some(s) = self.0 {
                    s.done();
                }
            }
        }
        let _done_guard = SyncerDoneGuard(syncer);
        if has_err {
            Ok(())
        } else {
            let mut guard = worker_slot.lock();
            self.process_one_chunk(
                &mut chk,
                core,
                eval_ctx,
                &mut guard,
                worker_alloc,
                killer,
                cost,
            )
        }
    }

    /// Consumes build-side chunks from `src_chk_rx`, partitions rows into `worker_slot`, and
    /// seals remaining segments when the stream finishes.
    // go: BuildWorkerV2.splitPartitionAndAppendToRowTable L2 (shared mpsc::Receiver behind tokio Mutex; parks on spill_helper Notify while InSpilling; drains src_chk_rx on error so syncer.done never leaks)
    #[allow(clippy::too_many_arguments)]
    async fn split_partition_and_append_to_row_table(
        &mut self,
        ctx: &ExecCtx,
        core: &HashJoinCtxV2Core,
        eval_ctx: &EvalContextRef,
        worker_slot: &WorkerRowTablesSlot,
        worker_alloc: &TrackedAlloc,
        syncer: Option<&WaitGroup>,
        spill_helper: Option<&Arc<HashJoinSpillHelper>>,
        mut close_ch: FinishCh,
        src_chk_rx: &Arc<tokio::sync::Mutex<mpsc::Receiver<Chunk>>>,
        err_ch: &mpsc::Sender<Error>,
        done_tx: &watch::Sender<bool>,
        stats: Option<&HashJoinRuntimeStatsV2>,
    ) {
        let mut cost: i64 = 0;
        let mut has_err = false;
        loop {
            if !has_err && let Some(helper) = spill_helper {
                helper.wait_for_spill_done(&mut close_ch).await;
            }
            let chk_opt = {
                let mut rx = src_chk_rx.lock().await;
                rx.recv().await
            };
            let Some(chk) = chk_opt else {
                break;
            };
            if let Err(err) = self.split_partition_and_append_to_row_table_impl(
                chk,
                core,
                &**eval_ctx,
                worker_slot,
                worker_alloc,
                &ctx.killer,
                syncer,
                has_err,
                &mut cost,
            ) {
                has_err = true;
                handle_err(err, err_ch, done_tx).await;
            }
            if !has_err && let Err(err) = ctx.checkpoint().await {
                has_err = true;
                handle_err(err, err_ch, done_tx).await;
                // Do not break early: keep draining src_chk_rx with has_err=true so every
                // chunk that incremented `syncer` still calls `syncer.done()`.
            }
        }

        if !has_err {
            let start = Instant::now();
            let res = {
                let mut guard = worker_slot.lock();
                let builder = self
                    .builder
                    .as_mut()
                    .expect("RowTableBuilder must be initialized");
                builder.append_remaining_row_locations_in(
                    &mut guard,
                    core.hash_table_meta.need_used_flag,
                )
            };
            cost += start.elapsed().as_nanos() as i64;
            if let Err(err) = res {
                handle_err(err, err_ch, done_tx).await;
            }
        }
        Self::update_partition_data(stats, cost);
    }

    /// Re-partitions one restored build chunk from `self.restored_chk_buf` into `worker_tables`
    /// and updates `cost` in nanoseconds (Go `BuildWorkerV2.processOneRestoredChunk`).
    // go: BuildWorkerV2.processOneRestoredChunk L1
    #[allow(clippy::too_many_arguments)]
    fn process_one_restored_chunk(
        &mut self,
        core: &HashJoinCtxV2Core,
        worker_tables: &mut [Option<RowTable>],
        worker_alloc: &TrackedAlloc,
        killer: &tidb_memory::sqlkiller::SqlKiller,
        cost: &mut i64,
    ) -> Result<(), Error> {
        let start = Instant::now();
        let chk = self
            .restored_chk_buf
            .as_ref()
            .expect("restored_chk_buf must be initialized before process_one_restored_chunk");
        let builder = self
            .builder
            .as_mut()
            .expect("RowTableBuilder must be initialized before process_one_restored_chunk");
        let res = builder.process_one_restored_chunk_in(
            chk,
            core.partition_mask_offset,
            core.partition_number,
            core.hash_table_meta.need_used_flag,
            worker_tables,
            worker_alloc,
            killer,
        );
        *cost += start.elapsed().as_nanos() as i64;
        res
    }

    /// Single-chunk restore body of `splitPartitionAndAppendToRowTableForRestore`: reads chunk
    /// `chunk_idx` from `in_disk` on `BlockingPool`, re-partitions it into `worker_slot`, and
    /// always calls `syncer.done()` via RAII guard (including on panic unwind).
    // go: BuildWorkerV2.splitPartitionAndAppendToRowTableForRestoreImpl L2 (offloads in_disk.fill_chunk to BlockingPool; panic-safe SyncerDoneGuard; triggerIntest not ported)
    #[allow(clippy::too_many_arguments)]
    async fn split_partition_and_append_to_row_table_for_restore_impl(
        &mut self,
        chunk_idx: usize,
        in_disk: &Arc<DataInDiskByChunks>,
        ctx: &ExecCtx,
        core: &HashJoinCtxV2Core,
        worker_slot: &WorkerRowTablesSlot,
        worker_alloc: &TrackedAlloc,
        build_spill_field_types: &[FieldType],
        syncer: Option<&WaitGroup>,
        share: &Option<Arc<FinalDetach>>,
        has_err: bool,
        cost: &mut i64,
    ) -> Result<(), Error> {
        struct SyncerDoneGuard<'a>(Option<&'a WaitGroup>);
        impl Drop for SyncerDoneGuard<'_> {
            // glue: M-DEFER RAII syncer.Done() on normal return or panic unwind
            fn drop(&mut self) {
                if let Some(s) = self.0 {
                    s.done();
                }
            }
        }
        let _done_guard = SyncerDoneGuard(syncer);
        if has_err {
            return Ok(());
        }
        let mut buf = self
            .restored_chk_buf
            .take()
            .unwrap_or_else(|| new_empty_chunk(build_spill_field_types));
        buf.reset();
        let disk = Arc::clone(in_disk);
        let detach = share.clone();
        let (buf, fill_res) = spawn_spill_blocking(ctx, move || {
            let _detach = detach;
            let res = disk.fill_chunk(chunk_idx, &mut buf);
            (buf, res)
        })
        .await?;
        self.restored_chk_buf = Some(buf);
        fill_res?;

        let mut guard = worker_slot.lock();
        self.process_one_restored_chunk(core, &mut guard, worker_alloc, &ctx.killer, cost)
    }

    /// Consumes per-chunk pacing tokens from `sync_rx`, reads this worker's restored build chunks
    /// from `in_disk`, re-partitions them into `worker_slot`, waits for `wait_for_controller`
    /// (after `spill_remaining_rows`), and seals remaining open segments
    /// (Go `BuildWorkerV2.splitPartitionAndAppendToRowTableForRestore`).
    // go: BuildWorkerV2.splitPartitionAndAppendToRowTableForRestore L2 (parks on spill_helper Notify while InSpilling; drains remaining tokens on error so syncer.done never leaks)
    #[allow(clippy::too_many_arguments)]
    async fn split_partition_and_append_to_row_table_for_restore(
        &mut self,
        in_disk: Arc<DataInDiskByChunks>,
        ctx: &ExecCtx,
        core: &HashJoinCtxV2Core,
        worker_slot: &WorkerRowTablesSlot,
        worker_alloc: &TrackedAlloc,
        syncer: Option<&WaitGroup>,
        spill_helper: Option<&Arc<HashJoinSpillHelper>>,
        mut close_ch: FinishCh,
        sync_rx: &Arc<tokio::sync::Mutex<mpsc::Receiver<()>>>,
        mut wait_for_controller: FinishCh,
        err_ch: &mpsc::Sender<Error>,
        done_tx: &watch::Sender<bool>,
        stats: Option<&HashJoinRuntimeStatsV2>,
        share: &Option<Arc<FinalDetach>>,
    ) {
        let mut cost: i64 = 0;
        let mut has_err = false;
        let chunk_num = in_disk.num_chunks();
        let field_types: Vec<FieldType> = spill_helper
            .map(|h| h.build_spill_chk_field_types().to_vec())
            .unwrap_or_default();

        for i in 0..chunk_num {
            if !has_err && let Some(helper) = spill_helper {
                helper.wait_for_spill_done(&mut close_ch).await;
            }
            let tok = {
                let mut rx = sync_rx.lock().await;
                rx.recv().await
            };
            if tok.is_none() {
                break;
            }
            let step_res = tidb_base::panic_guard::catch_unwind_future(
                self.split_partition_and_append_to_row_table_for_restore_impl(
                    i,
                    &in_disk,
                    ctx,
                    core,
                    worker_slot,
                    worker_alloc,
                    &field_types,
                    syncer,
                    share,
                    has_err,
                    &mut cost,
                ),
            )
            .await;
            match step_res {
                Ok(Ok(())) => {}
                Ok(Err(err)) => {
                    has_err = true;
                    handle_err(err, err_ch, done_tx).await;
                }
                Err((r, _)) => {
                    has_err = true;
                    handle_err(get_recover_error(r), err_ch, done_tx).await;
                }
            }
            if !has_err && let Err(err) = ctx.checkpoint().await {
                has_err = true;
                handle_err(err, err_ch, done_tx).await;
                // Keep looping so every token paced by control_workers_for_restore still
                // triggers syncer.done() via SyncerDoneGuard.
            }
        }

        // Wait for controller to finish `spill_remaining_rows` before finalizing open segments.
        wait_for_controller.closed().await;

        if !has_err && !close_ch.is_closed() {
            let start = Instant::now();
            let res = {
                let mut guard = worker_slot.lock();
                let builder = self
                    .builder
                    .as_mut()
                    .expect("RowTableBuilder must be initialized");
                builder.append_remaining_row_locations_in(
                    &mut guard,
                    core.hash_table_meta.need_used_flag,
                )
            };
            cost += start.elapsed().as_nanos() as i64;
            if let Err(err) = res {
                handle_err(err, err_ch, done_tx).await;
            }
        }
        Self::update_partition_data(stats, cost);
    }

    /// Consumes disjoint bucket-building tasks and inserts valid-key rows into shared partition
    /// bucket arrays (`SubTable::build_segment_slice`, zero `unsafe`).
    // go: BuildWorkerV2.buildHashTable L2 (moves disjoint segment Vecs safely without unsafe; returns built segments for O(segs) reassembly; failpoint/triggerIntest not ported)
    async fn build_hash_table(
        ctx: &ExecCtx,
        task_rx: &Arc<tokio::sync::Mutex<mpsc::Receiver<BuildTaskItem>>>,
        buckets: &Arc<Vec<PartitionBuckets>>,
        finished: &AtomicBool,
        tag_helper: TagPtrHelper,
        stats: Option<&HashJoinRuntimeStatsV2>,
    ) -> Result<Vec<(usize, usize, Vec<RowTableSegment>)>, Error> {
        let mut cost: i64 = 0;
        let mut completed = Vec::new();
        let mut loop_res: Result<(), Error> = Ok(());
        loop {
            if finished.load(Ordering::SeqCst) {
                break;
            }
            let item_opt = {
                let mut rx = task_rx.lock().await;
                rx.recv().await
            };
            let Some(mut item) = item_opt else {
                break;
            };
            let start = Instant::now();
            let pb = &buckets[item.partition_idx];
            SubTable::build_segment_slice(
                item.seg_start_idx,
                &mut item.segs,
                &pb.hash_table,
                pb.pos_mask,
                item.is_single_task,
                &tag_helper,
            );
            cost += start.elapsed().as_nanos() as i64;
            completed.push((item.partition_idx, item.seg_start_idx, item.segs));
            if let Err(err) = ctx.checkpoint().await {
                loop_res = Err(err);
                break;
            }
        }
        if let Some(s) = stats {
            s.build_hash_table.fetch_add(cost, Ordering::SeqCst);
            set_max_value(&s.max_build_hash_table, cost);
        }
        loop_res?;
        Ok(completed)
    }
}

type BuildTaskRx = Arc<tokio::sync::Mutex<mpsc::Receiver<BuildTaskItem>>>;
type RebuiltSegments = Vec<(usize, usize, Vec<RowTableSegment>)>;
type ProbeWorkerDone = (ProbeWorkerV2, ProbeWorkerBase, bool);

/// Shared read-only bucket arrays for parallel Phase-2 bucket building (zero `unsafe`).
struct PartitionBuckets {
    hash_table: AllocVec<AtomicU64, TrackedAlloc>,
    pos_mask: u64,
    is_row_table_empty: bool,
    is_hash_table_empty: bool,
    total_segments: usize,
}

/// Disjoint segment slice handed to a Phase-2 bucket-building worker.
struct BuildTaskItem {
    partition_idx: usize,
    seg_start_idx: usize,
    is_single_task: bool,
    segs: Vec<RowTableSegment>,
}

/// Sends `err` to `err_ch` (non-blocking; only the first error is consumed) and notifies
/// `done_tx` so producers stop early.
// go: handleErr L2 (watch channel signals done instead of buffered struct{} chan; try_send prevents deadlock on error-then-panic)
async fn handle_err(err: Error, err_ch: &mpsc::Sender<Error>, done_tx: &watch::Sender<bool>) {
    let _ = err_ch.try_send(err);
    done_tx.send_replace(true);
}

/// Probe-side fetcher helper matching Go `ProbeSideTupleFetcherV2.shouldLimitProbeFetchSize`.
// go: ProbeSideTupleFetcherV2.shouldLimitProbeFetchSize L1
#[inline]
pub fn should_limit_probe_fetch_size(join_type: JoinType, right_as_build_side: bool) -> bool {
    (join_type == JoinType::LeftOuterJoin && right_as_build_side)
        || (join_type == JoinType::RightOuterJoin && !right_as_build_side)
}

/// Worker-private probe state matching Go's `ProbeWorkerV2`.
pub struct ProbeWorkerV2 {
    pub worker_id: usize,
    pub join_probe: JoinProbeV2,
    pub restored_chk_buf: Option<Chunk>,
    pub eval_state: EvalState,
    pub rpn: RpnState,
}

impl ProbeWorkerV2 {
    /// Creates a [`ProbeWorkerV2`] wrapping a [`JoinProbeV2`].
    // glue: Go struct literal ProbeWorkerV2{...}
    pub fn new(worker_id: usize, join_probe: JoinProbeV2) -> Self {
        Self {
            worker_id,
            join_probe,
            restored_chk_buf: None,
            eval_state: EvalState::new(),
            rpn: RpnState::default(),
        }
    }

    /// Flushes staged probe spill chunks onto `BlockingPool` and recycles their buffers.
    // glue: async BlockingPool flush for staged probe spill chunks (Rule 14)
    async fn flush_probe_spill_chunks(
        &mut self,
        chunks: Vec<(usize, Chunk)>,
        ctx: &ExecCtx,
        spill_helper: Option<&Arc<HashJoinSpillHelper>>,
        share: &Option<Arc<FinalDetach>>,
    ) -> Result<(), Error> {
        if chunks.is_empty() {
            return Ok(());
        }
        let Some(helper) = spill_helper else {
            return Err(Error::plain(
                "internal error: probe spill chunks staged without spill_helper",
            ));
        };
        for (part_id, chk) in chunks {
            let recycled = helper
                .spill_probe_chk_async(ctx, self.worker_id, part_id, chk, share.clone())
                .await?;
            self.join_probe.recycle_spill_chunk(recycled);
        }
        Ok(())
    }

    /// Updates probe runtime statistics matching Go `ProbeWorkerV2.updateProbeStatistic`.
    // go: ProbeWorkerV2.updateProbeStatistic L1
    fn update_probe_statistic(
        stats: Option<&HashJoinRuntimeStatsV2>,
        start: Instant,
        probe_time: i64,
    ) {
        if let Some(s) = stats {
            let t = start.elapsed().as_nanos() as i64;
            s.base.probe.fetch_add(probe_time, Ordering::SeqCst);
            s.base.fetch_and_probe.fetch_add(t, Ordering::SeqCst);
            set_max_value(&s.base.max_fetch_and_probe, t);
        }
    }

    /// Sends a panic error from a probe worker to `join_result_ch`.
    // go: ProbeWorkerV2.handleProbeWorkerPanic L1 [M-PANIC]
    async fn handle_probe_worker_panic(
        base: &HashJoinCtxBase,
        r: Option<Box<dyn std::any::Any + Send>>,
    ) {
        if let Some(r) = r {
            let _ = base
                .join_result_ch
                .send(HashjoinWorkerResult {
                    err: Some(get_recover_error(r)),
                    ..HashjoinWorkerResult::default()
                })
                .await;
        }
    }

    /// Fetches a reusable output chunk from `wb.join_chk_resource_ch`, aborting on `close_ch`.
    // go: ProbeWorkerV2.getNewJoinResult L1 [M-CH]
    async fn get_new_join_result(
        wb: &mut ProbeWorkerBase,
        close_ch: &mut FinishCh,
    ) -> (bool, HashjoinWorkerResult) {
        let mut join_result = HashjoinWorkerResult {
            src: Some(wb.join_chk_resource_tx.clone()),
            ..HashjoinWorkerResult::default()
        };
        tokio::select! {
            _ = close_ch.closed() => (false, join_result),
            r = wb.join_chk_resource_ch.recv() => match r {
                Some(chk) => {
                    join_result.chk = Some(chk);
                    (true, join_result)
                }
                None => (false, join_result),
            },
        }
    }

    /// Loads `probe_chunk` into `self.join_probe`, flushes any staged probe spill chunks onto
    /// `BlockingPool`, and runs `probe_and_send_result`.
    // go: ProbeWorkerV2.processOneProbeChunk L1
    #[allow(clippy::too_many_arguments)]
    async fn process_one_probe_chunk(
        &mut self,
        probe_chunk: Chunk,
        join_result: HashjoinWorkerResult,
        wb: &mut ProbeWorkerBase,
        ctx: &ExecCtx,
        core: &HashJoinCtxV2Core,
        eval_ctx: &dyn tidb_expression::context::EvalContext,
        published: &PublishedBuildV2,
        base: &HashJoinCtxBase,
        close_ch: &mut FinishCh,
        spill_helper: Option<&Arc<HashJoinSpillHelper>>,
        share: &Option<Arc<FinalDetach>>,
    ) -> (bool, i64, HashjoinWorkerResult) {
        let mut join_result = join_result;
        let type_ctx = eval_ctx.type_ctx_ref();
        if let Err(err) = self.join_probe.set_chunk_for_probe(
            probe_chunk,
            &type_ctx,
            eval_ctx,
            &self.eval_state,
            &mut self.rpn,
            core,
            &published.hash_table,
            &published.tag_helper,
            &published.spilled_partitions,
        ) {
            join_result.err = Some(err);
            return (false, 0, join_result);
        }
        let pending = self.join_probe.take_pending_spill_chunks();
        if let Err(err) = self
            .flush_probe_spill_chunks(pending, ctx, spill_helper, share)
            .await
        {
            join_result.err = Some(err);
            return (false, 0, join_result);
        }
        self.probe_and_send_result(
            join_result,
            wb,
            ctx,
            core,
            eval_ctx,
            published,
            base,
            close_ch,
            spill_helper,
            false,
        )
        .await
    }

    /// Loads `self.restored_chk_buf` into `self.join_probe`, flushes any re-spilled probe chunks
    /// onto `BlockingPool`, and runs `probe_and_send_result`
    /// (Go `ProbeWorkerV2.processOneRestoredProbeChunk`).
    // go: ProbeWorkerV2.processOneRestoredProbeChunk L1
    #[allow(clippy::too_many_arguments)]
    async fn process_one_restored_probe_chunk(
        &mut self,
        join_result: HashjoinWorkerResult,
        wb: &mut ProbeWorkerBase,
        ctx: &ExecCtx,
        core: &HashJoinCtxV2Core,
        eval_ctx: &dyn tidb_expression::context::EvalContext,
        published: &PublishedBuildV2,
        base: &HashJoinCtxBase,
        close_ch: &mut FinishCh,
        spill_helper: Option<&Arc<HashJoinSpillHelper>>,
        share: &Option<Arc<FinalDetach>>,
    ) -> (bool, i64, HashjoinWorkerResult) {
        let mut join_result = join_result;
        let restored = self
            .restored_chk_buf
            .as_ref()
            .expect("restored_chk_buf initialized before process_one_restored_probe_chunk");
        if let Err(err) = self.join_probe.set_restored_chunk_for_probe(
            restored,
            core,
            &published.hash_table,
            &published.tag_helper,
            &published.spilled_partitions,
        ) {
            join_result.err = Some(err);
            return (false, 0, join_result);
        }
        let pending = self.join_probe.take_pending_spill_chunks();
        if let Err(err) = self
            .flush_probe_spill_chunks(pending, ctx, spill_helper, share)
            .await
        {
            join_result.err = Some(err);
            return (false, 0, join_result);
        }
        self.probe_and_send_result(
            join_result,
            wb,
            ctx,
            core,
            eval_ctx,
            published,
            base,
            close_ch,
            spill_helper,
            true,
        )
        .await
    }

    /// Loops `JoinProbeV2::probe` until the current probe chunk finishes, emitting full output
    /// chunks to `join_result_ch` and recycling empty chunks from `join_chk_resource_ch`.
    // go: ProbeWorkerV2.probeAndSendResult L2 (skips Probe loop only in restore rounds when all partitions spilled, fixing Go v8.5.8 hash_join_v2.go:935-941 + base_join_probe.go:175-181 wrong-result bug #1564 / R114 that drops Round-0 outer NULL/filtered probe rows; failpoint not ported)
    #[allow(clippy::too_many_arguments)]
    async fn probe_and_send_result(
        &mut self,
        mut join_result: HashjoinWorkerResult,
        wb: &mut ProbeWorkerBase,
        ctx: &ExecCtx,
        core: &HashJoinCtxV2Core,
        eval_ctx: &dyn tidb_expression::context::EvalContext,
        published: &PublishedBuildV2,
        base: &HashJoinCtxBase,
        close_ch: &mut FinishCh,
        spill_helper: Option<&Arc<HashJoinSpillHelper>>,
        in_restore: bool,
    ) -> (bool, i64, HashjoinWorkerResult) {
        let all_spilled = !published.spilled_partitions.is_empty()
            && published.spilled_partitions.iter().all(|&s| s);
        if in_restore && all_spilled {
            if let Some(helper) = spill_helper {
                helper.mark_skip_probe_in_restore_for_test();
            }
            return (true, 0, join_result);
        }

        let mut wait_time: i64 = 0;
        while !self.join_probe.is_current_chunk_probe_done() {
            let out_chk = join_result
                .chk
                .as_mut()
                .expect("getNewJoinResult gave a chunk");
            if let Err(err) = self.join_probe.probe(
                out_chk,
                eval_ctx,
                &self.eval_state,
                &mut self.rpn,
                core,
                &published.hash_table,
                &published.tag_helper,
                &ctx.killer,
            ) {
                join_result.err = Some(err);
                return (false, wait_time, join_result);
            }
            if out_chk.is_full() {
                let wait_start = Instant::now();
                let _ = base.join_result_ch.send(join_result).await;
                let (ok, next_res) = Self::get_new_join_result(wb, close_ch).await;
                wait_time += wait_start.elapsed().as_nanos() as i64;
                join_result = next_res;
                if !ok {
                    return (false, wait_time, join_result);
                }
            }
        }
        (true, wait_time, join_result)
    }

    /// Main Round-0 probe worker loop: receives probe chunks from `wb.probe_result_ch`, probes
    /// against `published_build`, flushes remaining probe spill chunks, and recycles probe chunks
    /// back to `wb.probe_chk_resource_ch`.
    // go: ProbeWorkerV2.runJoinWorker L2 (flushes staged probe spill chunks via BlockingPool; yields via ctx.checkpoint().await between chunks; failpoint/triggerIntest not ported)
    #[allow(clippy::too_many_arguments)]
    async fn run_join_worker(
        &mut self,
        wb: &mut ProbeWorkerBase,
        ctx: &ExecCtx,
        core: &HashJoinCtxV2Core,
        eval_ctx: &EvalContextRef,
        published_slot: &PublishedBuildSlot,
        base: &HashJoinCtxBase,
        stats: Option<&HashJoinRuntimeStatsV2>,
        spill_helper: Option<&Arc<HashJoinSpillHelper>>,
        share: &Option<Arc<FinalDetach>>,
    ) -> bool {
        let start_all = Instant::now();
        let mut probe_time: i64 = 0;
        let mut close_ch = base.close_ch.clone();
        let (ok, mut join_result) = Self::get_new_join_result(wb, &mut close_ch).await;
        if !ok {
            Self::update_probe_statistic(stats, start_all, probe_time);
            return false;
        }

        let mut published_ref: Option<Arc<PublishedBuildV2>> = None;

        loop {
            let probe_side_result = tokio::select! {
                _ = close_ch.closed() => {
                    Self::update_probe_statistic(stats, start_all, probe_time);
                    return false;
                }
                r = wb.probe_result_ch.recv() => match r {
                    Some(chk) => chk,
                    None => break,
                },
            };

            if published_ref.is_none() {
                let Some(p) = published_slot.get() else {
                    join_result.err = Some(Error::plain(
                        "internal error: hash join v2 probe before build",
                    ));
                    break;
                };
                published_ref = Some(Arc::clone(p));
            }
            let published: &PublishedBuildV2 = published_ref
                .as_deref()
                .expect("published_ref initialized above");

            let start = Instant::now();
            let (ok, wait_time, next_res) = self
                .process_one_probe_chunk(
                    probe_side_result,
                    join_result,
                    wb,
                    ctx,
                    core,
                    &**eval_ctx,
                    published,
                    base,
                    &mut close_ch,
                    spill_helper,
                    share,
                )
                .await;
            join_result = next_res;
            probe_time += start.elapsed().as_nanos() as i64 - wait_time;
            if !ok {
                break;
            }

            if let Some(mut recycled) = self.join_probe.take_current_chunk() {
                recycled.reset();
                let _ = wb
                    .probe_chk_resource_ch
                    .send(ProbeChkResource {
                        chk: recycled,
                        dest: wb.probe_result_dest.clone(),
                    })
                    .await;
            }
            if let Err(err) = ctx.checkpoint().await {
                join_result.err = Some(err);
                let _ = base.join_result_ch.send(join_result).await;
                Self::update_probe_statistic(stats, start_all, probe_time);
                return true;
            }
        }

        if join_result.err.is_none() && !close_ch.is_closed() {
            let remaining = self.join_probe.spill_remaining_probe_chunks();
            if let Err(err) = self
                .flush_probe_spill_chunks(remaining, ctx, spill_helper, share)
                .await
            {
                join_result.err = Some(err);
            }
        }

        let has_err = join_result.err.is_some();
        if has_err || join_result.chk.as_ref().is_some_and(|c| c.num_rows() > 0) {
            let _ = base.join_result_ch.send(join_result).await;
        } else if let Some(chk) = join_result.chk {
            let _ = wb.join_chk_resource_tx.send(chk).await;
        }
        Self::update_probe_statistic(stats, start_all, probe_time);
        has_err
    }

    /// Restore-round probe worker loop: reads spilled probe chunks from `in_disk` on
    /// `BlockingPool`, probes against the rebuilt `published` hash table (re-spilling any newly
    /// spilled partitions), flushes remaining probe spill chunks, and emits results
    /// (Go `ProbeWorkerV2.restoreAndProbe`).
    // go: ProbeWorkerV2.restoreAndProbe L2 (offloads in_disk.fill_chunk and probe spills to BlockingPool; yields via ctx.checkpoint().await; failpoint/triggerIntest not ported)
    #[allow(clippy::too_many_arguments)]
    async fn restore_and_probe(
        &mut self,
        in_disk: Arc<DataInDiskByChunks>,
        wb: &mut ProbeWorkerBase,
        ctx: &ExecCtx,
        core: &HashJoinCtxV2Core,
        eval_ctx: &EvalContextRef,
        published: &PublishedBuildV2,
        base: &HashJoinCtxBase,
        stats: Option<&HashJoinRuntimeStatsV2>,
        spill_helper: Option<&Arc<HashJoinSpillHelper>>,
        share: &Option<Arc<FinalDetach>>,
    ) -> bool {
        let start_all = Instant::now();
        let mut probe_time: i64 = 0;
        let mut close_ch = base.close_ch.clone();
        let (ok, mut join_result) = Self::get_new_join_result(wb, &mut close_ch).await;
        if !ok {
            Self::update_probe_statistic(stats, start_all, probe_time);
            return false;
        }

        let chunk_num = in_disk.num_chunks();
        let field_types: Vec<FieldType> = spill_helper
            .map(|h| h.probe_spill_field_types().to_vec())
            .unwrap_or_default();

        for i in 0..chunk_num {
            if close_ch.is_closed() {
                Self::update_probe_statistic(stats, start_all, probe_time);
                return false;
            }
            let mut buf = self
                .restored_chk_buf
                .take()
                .unwrap_or_else(|| new_empty_chunk(&field_types));
            buf.reset();
            let disk = Arc::clone(&in_disk);
            let detach = share.clone();
            let fill_out = spawn_spill_blocking(ctx, move || {
                let _detach = detach;
                let res = disk.fill_chunk(i, &mut buf);
                (buf, res)
            })
            .await;
            match fill_out {
                Ok((filled, Ok(()))) => {
                    self.restored_chk_buf = Some(filled);
                }
                Ok((filled, Err(err))) => {
                    self.restored_chk_buf = Some(filled);
                    join_result.err = Some(err);
                    break;
                }
                Err(err) => {
                    join_result.err = Some(err);
                    break;
                }
            }

            let start = Instant::now();
            let (ok, wait_time, next_res) = self
                .process_one_restored_probe_chunk(
                    join_result,
                    wb,
                    ctx,
                    core,
                    &**eval_ctx,
                    published,
                    base,
                    &mut close_ch,
                    spill_helper,
                    share,
                )
                .await;
            join_result = next_res;
            probe_time += start.elapsed().as_nanos() as i64 - wait_time;
            let _ = self.join_probe.take_current_chunk();
            if !ok {
                break;
            }

            if let Err(err) = ctx.checkpoint().await {
                join_result.err = Some(err);
                break;
            }
        }

        if join_result.err.is_none() && !close_ch.is_closed() {
            let remaining = self.join_probe.spill_remaining_probe_chunks();
            if let Err(err) = self
                .flush_probe_spill_chunks(remaining, ctx, spill_helper, share)
                .await
            {
                join_result.err = Some(err);
            }
        }

        let has_err = join_result.err.is_some();
        if has_err || join_result.chk.as_ref().is_some_and(|c| c.num_rows() > 0) {
            let _ = base.join_result_ch.send(join_result).await;
        } else if let Some(chk) = join_result.chk {
            let _ = wb.join_chk_resource_tx.send(chk).await;
        }
        Self::update_probe_statistic(stats, start_all, probe_time);
        has_err
    }

    /// Scans this worker's assigned slice of `published.hash_table` after all probe workers finish
    /// to emit unmatched outer-build rows with NULL probe columns. Returns `true` if an error was
    /// emitted to `join_result_ch`.
    // go: ProbeWorkerV2.scanRowTableAfterProbeDone L2 (triggerIntest not ported; yields via ctx.checkpoint().await)
    async fn scan_row_table_after_probe_done(
        &mut self,
        wb: &mut ProbeWorkerBase,
        ctx: &ExecCtx,
        core: &HashJoinCtxV2Core,
        published: &PublishedBuildV2,
        base: &HashJoinCtxBase,
    ) -> bool {
        self.join_probe
            .init_for_scan_row_table(&published.hash_table, core.concurrency);
        let mut close_ch = base.close_ch.clone();
        let (ok, mut join_result) = Self::get_new_join_result(wb, &mut close_ch).await;
        if !ok {
            return false;
        }
        while !self.join_probe.is_scan_row_table_done() {
            let out_chk = join_result
                .chk
                .as_mut()
                .expect("getNewJoinResult gave a chunk");
            if let Err(err) =
                self.join_probe
                    .scan_row_table(out_chk, &published.hash_table, core, &ctx.killer)
            {
                join_result.err = Some(err);
                let _ = base.join_result_ch.send(join_result).await;
                return true;
            }
            if out_chk.is_full() {
                let _ = base.join_result_ch.send(join_result).await;
                let (ok, next_res) = Self::get_new_join_result(wb, &mut close_ch).await;
                join_result = next_res;
                if !ok {
                    return false;
                }
            }
            if let Err(err) = ctx.checkpoint().await {
                join_result.err = Some(err);
                let _ = base.join_result_ch.send(join_result).await;
                return true;
            }
        }

        let has_err = join_result.err.is_some();
        if has_err || join_result.chk.as_ref().is_some_and(|c| c.num_rows() > 0) {
            let _ = base.join_result_ch.send(join_result).await;
        } else if let Some(chk) = join_result.chk {
            let _ = wb.join_chk_resource_tx.send(chk).await;
        }
        has_err
    }
}

/// Output returned by the orchestrator task so `Close` restores children and workers for re-`Open`.
struct OrchestratorOutput {
    build_child: Option<Box<dyn Executor>>,
    probe_child: Option<Box<dyn Executor>>,
    build_workers: Vec<Option<BuildWorkerV2>>,
    probe_workers: Vec<Option<ProbeWorkerV2>>,
}

#[derive(Default)]
struct HashJoinV2Tasks {
    orchestrator: Option<JoinHandle<Owned<OrchestratorOutput>>>,
    aborts: TaskAborts,
}

impl Drop for HashJoinV2Tasks {
    // glue: N3 §3.5 abort all live tasks when dropped without Close
    fn drop(&mut self) {
        for h in self.aborts.lock().iter() {
            h.abort();
        }
    }
}

struct RunStateV2 {
    join_result_ch: mpsc::Receiver<HashjoinWorkerResult>,
    probe_chk_resource_ch: Option<mpsc::Sender<ProbeChkResource>>,
    required_rows: Arc<AtomicI64>,
    tasks: HashJoinV2Tasks,
}

impl Drop for RunStateV2 {
    // glue: N3 §3.5 abort tasks before releasing published build state
    fn drop(&mut self) {
        self.tasks = HashJoinV2Tasks::default();
    }
}

/// `HashJoinV2Exec` implements the optimized partitioned hash join algorithm (block D12.6).
pub struct HashJoinV2Exec {
    pub base: BaseExecutor,
    pub cfg: HashJoinV2Config,
    pub core: Option<Arc<HashJoinCtxV2Core>>,
    pub build_workers: Vec<Option<BuildWorkerV2>>,
    pub probe_workers: Vec<Option<ProbeWorkerV2>>,
    pub prepared: bool,
    pub in_restore: bool,
    pub max_spill_round: usize,

    mem_tracker: Option<Arc<Tracker>>,
    disk_tracker: Option<Arc<Tracker>>,
    spill_helper: Option<Arc<HashJoinSpillHelper>>,
    spill_action: Option<Arc<HashJoinSpillAction>>,
    session_mem_tracker: Option<Arc<Tracker>>,
    close_ch: Option<watch::Sender<bool>>,
    finished: Arc<AtomicBool>,
    stats: Option<Arc<HashJoinRuntimeStatsV2>>,
    stmt_runtime_stats_coll: Option<Arc<RuntimeStatsColl>>,
    run: Option<RunStateV2>,
    worker_wg: Arc<WaitGroup>,
    is_memory_cleared_for_test: Arc<AtomicBool>,
    #[cfg(test)]
    last_owner_gone_tx: parking_lot::Mutex<Option<tokio::sync::oneshot::Sender<()>>>,
    /// Test-only hook: when set, flips `finished = true` right before Phase-2 bucket build starts
    /// so tests can deterministically exercise mid-Phase-2 cancellation (M1 regression test).
    #[cfg(test)]
    cancel_before_phase2_for_test: bool,
    /// Test-only hook: when set, injects a build-side error during the first restore round
    /// (`build_finished_tx`) so tests can deterministically verify Ruling R115 (#1566).
    #[cfg(test)]
    inject_restore_build_error_for_test: bool,
    /// Test-only temp directory override isolating parallel spill tests.
    #[cfg(test)]
    temp_dir_override: Option<std::path::PathBuf>,
    /// Must stay the last field so its `Drop` runs after all executor-owned buffers/tasks.
    final_detach: Option<Arc<FinalDetach>>,
}

/// Constructs a [`HashJoinV2Exec`] (filled by `executorBuilder.buildHashJoinV2`).
// glue: Go struct literal HashJoinV2Exec{...}
pub fn new_hash_join_v2_exec(base: BaseExecutor, cfg: HashJoinV2Config) -> HashJoinV2Exec {
    let concurrency = cfg.concurrency.max(1);
    let build_workers = (0..concurrency)
        .map(|i| {
            Some(new_join_build_worker_v2(
                i,
                cfg.build_key_col_idx.clone(),
                cfg.build_types.clone(),
            ))
        })
        .collect();
    HashJoinV2Exec {
        base,
        cfg,
        core: None,
        build_workers,
        probe_workers: Vec::new(),
        prepared: false,
        in_restore: false,
        max_spill_round: 1,
        mem_tracker: None,
        disk_tracker: None,
        spill_helper: None,
        spill_action: None,
        session_mem_tracker: None,
        close_ch: None,
        finished: Arc::new(AtomicBool::new(false)),
        stats: None,
        stmt_runtime_stats_coll: None,
        run: None,
        worker_wg: Arc::new(WaitGroup::new()),
        is_memory_cleared_for_test: Arc::new(AtomicBool::new(true)),
        #[cfg(test)]
        last_owner_gone_tx: parking_lot::Mutex::new(None),
        #[cfg(test)]
        cancel_before_phase2_for_test: false,
        #[cfg(test)]
        inject_restore_build_error_for_test: false,
        #[cfg(test)]
        temp_dir_override: None,
        final_detach: None,
    }
}

impl HashJoinV2Exec {
    /// Marks `HashJoinSpillAction` finished and unbinds it from `session_mem_tracker` so a
    /// retired executor never intercepts downstream OOM actions or leaks action chains on re-Open.
    // glue: retire & unbind HashJoinSpillAction on Close, Drop, and re-Open
    fn retire_spill_action(&mut self) {
        if let Some(action) = self.spill_action.take() {
            action.set_finished();
            if let Some(sess) = &self.session_mem_tracker {
                let action_ref: ActionRef = action;
                sess.unbind_action_from_hard_limit(&action_ref);
            }
        }
        self.session_mem_tracker = None;
    }
    /// Computes `max_spill_round` matching Go `HashJoinV2Exec.initMaxSpillRound`.
    // go: HashJoinV2Exec.initMaxSpillRound L2 (guards partition_number <= 1 against +Inf float cast; unreachable since spill is only registered when P > 1)
    pub fn init_max_spill_round(&mut self, partition_number: usize) {
        if partition_number <= 1 || partition_number > 1024 {
            self.max_spill_round = 1;
            return;
        }
        self.max_spill_round = (1024.0_f64.ln() / (partition_number as f64).ln()) as usize;
    }

    /// Returns whether probing can be skipped when the hash table has 0 valid keys, matching
    /// Go `HashJoinV2Exec.canSkipProbeIfHashTableIsEmpty`.
    // go: HashJoinV2Exec.canSkipProbeIfHashTableIsEmpty L1
    #[inline]
    pub fn can_skip_probe_if_hash_table_is_empty(&self) -> bool {
        match self.cfg.join_type {
            JoinType::InnerJoin => true,
            JoinType::LeftOuterJoin => !self.cfg.right_as_build_side,
            JoinType::RightOuterJoin => self.cfg.right_as_build_side,
            JoinType::SemiJoin => self.cfg.right_as_build_side,
            _ => false,
        }
    }

    /// Resets transient probe worker buffers between restore rounds (Go `resetProbeStatus`).
    // go: HashJoinV2Exec.resetProbeStatus L1
    pub fn reset_probe_status(probe_workers: &mut [Option<ProbeWorkerV2>], has_other_cond: bool) {
        for pw in probe_workers.iter_mut().flatten() {
            pw.join_probe.reset_probe(has_other_cond);
        }
    }

    /// Releases any restored disk chunks held outside the orchestrator (active restore-round
    /// containers are owned and deterministically closed by `RestoreDiskGuard` inside
    /// `start_build_and_probe` on both normal round exit and early abort/drop).
    // go: HashJoinV2Exec.releaseDisk L2 (orchestrator owns active RestoreDiskGuard for Drop safety; Close also calls spill_helper.close)
    pub fn release_disk(&mut self) {}

    /// Resets round-scoped state between restore rounds (Go `HashJoinV2Exec.reset`), keeping
    /// `ht_ctx.memory_tracker` attached for subsequent restore rounds.
    // go: HashJoinV2Exec.reset L1
    fn reset_round(
        probe_workers: &mut [Option<ProbeWorkerV2>],
        ht_ctx: &mut HashTableContext,
        spill_helper: Option<&HashJoinSpillHelper>,
        has_other_cond: bool,
    ) {
        Self::reset_probe_status(probe_workers, has_other_cond);
        ht_ctx.reset_for_restore();
        if let Some(helper) = spill_helper {
            helper.set_can_spill_flag(true);
        }
    }

    /// Builds `HashJoinCtxBase` for background tasks.
    // glue: shared hashJoinCtxBase constructor
    fn ctx_base(
        &self,
        join_result_ch: &mpsc::Sender<HashjoinWorkerResult>,
        build_finished: &Arc<tokio::sync::Mutex<mpsc::Receiver<Error>>>,
    ) -> HashJoinCtxBase {
        HashJoinCtxBase {
            concurrency: self.cfg.concurrency.max(1),
            join_result_ch: join_result_ch.clone(),
            close_ch: FinishCh::from_sender(self.close_ch.as_ref().expect("Open made closeCh")),
            finished: Arc::clone(&self.finished),
            build_finished: Arc::clone(build_finished),
            join_type: self.cfg.join_type,
            mem_tracker: Arc::clone(self.mem_tracker.as_ref().expect("Open made memTracker")),
            disk_tracker: Arc::clone(self.disk_tracker.as_ref().expect("Open made diskTracker")),
            init_chunk_size: self.cfg.init_chunk_size,
            max_chunk_size: self.cfg.max_chunk_size,
            chunk_alloc_pool: Arc::clone(self.base.base.alloc.alloc_pool()),
        }
    }

    /// Sets up probe fetcher and per-worker probe channels (Go `HashJoinV2Exec.initializeForProbe`).
    // go: HashJoinV2Exec.initializeForProbe L2 (returns channel ends for Rust ownership [M-CH])
    fn initialize_for_probe(
        &mut self,
        probe_child: Box<dyn Executor>,
        join_result_tx: &mpsc::Sender<HashjoinWorkerResult>,
    ) -> (
        ProbeSideTupleFetcherBase,
        mpsc::Sender<ProbeChkResource>,
        Vec<ProbeWorkerBase>,
    ) {
        let concurrency = self.cfg.concurrency.max(1);
        let mut fetcher = ProbeSideTupleFetcherBase::new(probe_child);
        let probe_channels = fetcher.initialize_for_probe_base(concurrency, join_result_tx.clone());
        let mut worker_bases = Vec::with_capacity(concurrency);
        for (i, probe_result_ch) in probe_channels.probe_result_chs.into_iter().enumerate() {
            let dest = fetcher.probe_result_dest(i);
            worker_bases.push(initialize_for_probe(
                i,
                probe_channels.probe_chk_resource_ch.clone(),
                probe_result_ch,
                dest,
                self,
            ));
            if let Some(pw) = self.probe_workers[i].as_mut() {
                pw.join_probe.reset_probe_collision();
            }
        }
        (fetcher, probe_channels.probe_chk_resource_ch, worker_bases)
    }

    /// Starts the background build-and-probe pipeline on the first `Next` call.
    // go-part: HashJoinV2Exec.Next L2 (first-Next pipeline start; tasks registered for Close/Drop)
    fn start(&mut self, ctx: &ExecCtx) -> Result<(), Error> {
        if ctx.pool.is_none() && tokio::runtime::Handle::try_current().is_err() {
            return Err(Error::plain(
                "the hash join v2 needs a tokio runtime to run its tasks",
            ));
        }
        if self.build_workers.iter().any(Option::is_none)
            || self.probe_workers.iter().any(Option::is_none)
        {
            return Err(Error::plain(
                "internal error: a hash join v2 worker did not come back from its task",
            ));
        }
        let core = Arc::clone(
            self.core
                .as_ref()
                .expect("Open initialized HashJoinCtxV2Core"),
        );
        let concurrency = core.concurrency;
        let share = self.final_detach.clone();
        let held_for_alloc: Option<Arc<dyn Send + Sync>> = share
            .as_ref()
            .map(|s| Arc::clone(s) as Arc<dyn Send + Sync>);
        let ht_ctx =
            HashTableContext::new_with_held(concurrency, core.partition_number, held_for_alloc);
        ht_ctx
            .memory_tracker
            .attach_to(self.mem_tracker.as_ref().expect("Open made memTracker"))?;

        let mut children = self.base.base.meta.take_all_children();
        if children.len() != 2 {
            self.base.base.meta.set_all_children(children);
            return Err(Error::plain("internal error: a hash join has two children"));
        }
        let c1 = children.pop().expect("two children");
        let c0 = children.pop().expect("two children");
        let (build_child, probe_child) = if self.cfg.build_side_child == 0 {
            (c0, c1)
        } else {
            (c1, c0)
        };

        let (build_finished_tx, build_finished_rx) = mpsc::channel::<Error>(1);
        let build_finished = Arc::new(tokio::sync::Mutex::new(build_finished_rx));
        let (join_result_tx, join_result_rx) =
            mpsc::channel::<HashjoinWorkerResult>(concurrency + 1);
        let base = self.ctx_base(&join_result_tx, &build_finished);

        let (fetcher, probe_chk_resource_ch, worker_bases) =
            self.initialize_for_probe(probe_child, &join_result_tx);
        let required_rows = Arc::clone(&fetcher.required_rows);

        let build_workers: Vec<BuildWorkerV2> = self
            .build_workers
            .iter_mut()
            .map(|w| {
                let mut bw = w.take().expect("checked above");
                bw.eval_state = ctx.eval_state.clone();
                bw
            })
            .collect();
        let need_scan = self.probe_workers[0]
            .as_ref()
            .expect("checked above")
            .join_probe
            .need_scan_row_table();
        let probe_workers: Vec<ProbeWorkerV2> = self
            .probe_workers
            .iter_mut()
            .map(|w| {
                let mut pw = w.take().expect("checked above");
                pw.eval_state = ctx.eval_state.clone();
                pw
            })
            .collect();

        let mut tasks = HashJoinV2Tasks::default();

        let can_skip = self.can_skip_probe_if_hash_table_is_empty();
        let should_limit =
            should_limit_probe_fetch_size(self.cfg.join_type, self.cfg.right_as_build_side);
        let max_chunk_size = self.cfg.max_chunk_size;
        let max_spill_round = self.max_spill_round;
        let build_key_types = self.cfg.build_key_types.clone();
        let eval_ctx = Arc::clone(&self.cfg.eval_ctx);
        let stats = self.stats.clone();
        let spill_helper = self.spill_helper.clone();
        if let Some(helper) = &spill_helper {
            helper.set_can_spill_flag(true);
        }
        self.is_memory_cleared_for_test
            .store(true, Ordering::SeqCst);
        let is_memory_cleared_for_test = Arc::clone(&self.is_memory_cleared_for_test);
        let worker_wg = Arc::clone(&self.worker_wg);
        let aborts = Arc::clone(&tasks.aborts);

        #[cfg(test)]
        let cancel_before_phase2 = self.cancel_before_phase2_for_test;
        #[cfg(test)]
        let inject_restore_build_error = self.inject_restore_build_error_for_test;
        let orchestrator_fut = OwnedTask::new(
            start_build_and_probe(
                ctx.clone(),
                base,
                core,
                eval_ctx,
                ht_ctx,
                build_child,
                build_workers,
                build_key_types,
                fetcher,
                probe_workers,
                worker_bases,
                build_finished_tx,
                join_result_tx,
                can_skip,
                need_scan,
                should_limit,
                max_chunk_size,
                max_spill_round,
                stats,
                spill_helper,
                is_memory_cleared_for_test,
                worker_wg,
                aborts,
                share.clone(),
                #[cfg(test)]
                cancel_before_phase2,
                #[cfg(test)]
                inject_restore_build_error,
            ),
            share,
        );
        let orchestrator = match &ctx.pool {
            Some(pool) => pool.spawn("hash join v2 orchestrator", orchestrator_fut),
            None => tokio::spawn(orchestrator_fut),
        };
        tasks.aborts.lock().push(orchestrator.abort_handle());
        tasks.orchestrator = Some(orchestrator);

        self.run = Some(RunStateV2 {
            join_result_ch: join_result_rx,
            probe_chk_resource_ch: Some(probe_chk_resource_ch),
            required_rows,
            tasks,
        });
        Ok(())
    }

    /// Awaits the orchestrator task on `Close` and puts children and workers back for re-`Open`.
    // glue: N3 §3.5 task join and resource recovery on Close
    async fn join_tasks(&mut self, tasks: &mut HashJoinV2Tasks) -> Option<Error> {
        let mut first_err = None;
        if let Some(h) = tasks.orchestrator.take() {
            match h.await.map(Owned::into_value) {
                Ok(out) => {
                    let mut children: [Option<Box<dyn Executor>>; 2] = [None, None];
                    children[self.cfg.build_side_child] = out.build_child;
                    children[1 - self.cfg.build_side_child] = out.probe_child;
                    self.base
                        .base
                        .meta
                        .set_all_children(children.into_iter().flatten().collect());
                    for (i, bw) in out.build_workers.into_iter().enumerate() {
                        if bw.is_some() && i < self.build_workers.len() {
                            self.build_workers[i] = bw;
                        }
                    }
                    for (i, pw) in out.probe_workers.into_iter().enumerate() {
                        if pw.is_some() && i < self.probe_workers.len() {
                            self.probe_workers[i] = pw;
                        }
                    }
                }
                Err(e) => {
                    first_err = Some(Error::plain(format!(
                        "a task of the hash join v2 did not complete: {e}"
                    )));
                }
            }
        }
        first_err
    }

    // glue: constructor of the executor's FinalDetach (M-DEFER, A1)
    fn new_final_detach(&self) -> Arc<FinalDetach> {
        let trackers = [&self.mem_tracker, &self.disk_tracker]
            .into_iter()
            .flatten()
            .map(Arc::clone)
            .collect();
        let final_detach = FinalDetach::new(trackers, None);
        #[cfg(test)]
        let final_detach = final_detach.notifying(self.last_owner_gone_tx.lock().take());
        Arc::new(final_detach)
    }
}

/// RAII guard owning the active restore round's build/probe `DataInDiskByChunks` containers so
/// both normal round completion (via [`Self::release_async`]) and early abort/panic/drop close
/// every file and detach every disk tracker without blocking Tokio workers (`N3 §3.5`).
struct RestoreDiskGuard {
    build_disks: Vec<Arc<DataInDiskByChunks>>,
    probe_disks: Vec<Arc<DataInDiskByChunks>>,
    final_detach: Option<Arc<FinalDetach>>,
}

impl RestoreDiskGuard {
    fn new(final_detach: Option<Arc<FinalDetach>>) -> Self {
        Self {
            build_disks: Vec::new(),
            probe_disks: Vec::new(),
            final_detach,
        }
    }

    fn install(&mut self, part: RestorePartition) {
        self.build_disks = part.build_side_chunks;
        self.probe_disks = part.probe_side_chunks;
    }

    fn is_empty(&self) -> bool {
        self.build_disks.is_empty() && self.probe_disks.is_empty()
    }

    async fn release_async(&mut self, ctx: &ExecCtx) {
        if self.is_empty() {
            return;
        }
        let b = std::mem::take(&mut self.build_disks);
        let p = std::mem::take(&mut self.probe_disks);
        let detach = self.final_detach.clone();
        if let Err(err) = spawn_spill_blocking(ctx, move || {
            let _detach = detach;
            close_restored_disk_containers(b, p);
        })
        .await
        {
            tidb_base::log_warn!(
                "failed to close restored hash join spill disk containers",
                "error" => &err
            );
        }
    }
}

impl Drop for RestoreDiskGuard {
    fn drop(&mut self) {
        if !self.is_empty() {
            let b = std::mem::take(&mut self.build_disks);
            let p = std::mem::take(&mut self.probe_disks);
            mark_closed_restored_disk_containers(b, p, self.final_detach.clone());
        }
    }
}

/// Top-level multi-round build-and-probe coordinator matching Go `HashJoinV2Exec.startBuildAndProbe`.
// go: HashJoinV2Exec.startBuildAndProbe L2 (multi-round spill/restore loop with RestoreDiskGuard RAII teardown; recovers panic into join_result_ch before closing on drop [M-CH, M-PANIC])
#[allow(clippy::too_many_arguments)]
async fn start_build_and_probe(
    ctx: ExecCtx,
    base: HashJoinCtxBase,
    core: Arc<HashJoinCtxV2Core>,
    eval_ctx: EvalContextRef,
    ht_ctx: HashTableContext,
    build_child: Box<dyn Executor>,
    build_workers: Vec<BuildWorkerV2>,
    build_key_types: Vec<FieldType>,
    fetcher: ProbeSideTupleFetcherBase,
    probe_workers: Vec<ProbeWorkerV2>,
    worker_bases: Vec<ProbeWorkerBase>,
    build_finished_tx: mpsc::Sender<Error>,
    join_result_tx: mpsc::Sender<HashjoinWorkerResult>,
    can_skip_probe: bool,
    need_scan_row_table: bool,
    should_limit_probe_fetch_size_flag: bool,
    max_chunk_size: usize,
    max_spill_round: usize,
    stats: Option<Arc<HashJoinRuntimeStatsV2>>,
    spill_helper: Option<Arc<HashJoinSpillHelper>>,
    is_memory_cleared_for_test: Arc<AtomicBool>,
    worker_wg: Arc<WaitGroup>,
    aborts: TaskAborts,
    share: Option<Arc<FinalDetach>>,
    #[cfg(test)] cancel_before_phase2: bool,
    #[cfg(test)] inject_restore_build_error: bool,
) -> OrchestratorOutput {
    let join_result_tx_for_panic = join_result_tx.clone();
    let ret = tidb_base::panic_guard::catch_unwind_future(async move {
        let mut active_restore = RestoreDiskGuard::new(share.clone());
        let mut ht_ctx_opt = Some(ht_ctx);
        let mut build_child_opt = Some(build_child);
        let mut build_workers_opt: Vec<Option<BuildWorkerV2>> =
            build_workers.into_iter().map(Some).collect();
        let mut fetcher_opt = Some(fetcher);
        let mut probe_child_saved: Option<Box<dyn Executor>> = None;
        let mut probe_pairs_opt: Vec<Option<(ProbeWorkerV2, ProbeWorkerBase)>> = probe_workers
            .into_iter()
            .zip(worker_bases)
            .map(Some)
            .collect();
        let mut round_build_finished_tx = Some(build_finished_tx);
        let mut round_base = base;
        let mut last_round: usize = 0;
        let mut in_restore = false;

        loop {
            if round_base.finished.load(Ordering::SeqCst) || round_base.close_ch.is_closed() {
                break;
            }

            let bf_tx = match round_build_finished_tx.take() {
                Some(tx) => tx,
                None => {
                    let (tx, rx) = mpsc::channel::<Error>(1);
                    round_base.build_finished = Arc::new(tokio::sync::Mutex::new(rx));
                    tx
                }
            };

            let published_build: PublishedBuildSlot = Arc::new(OnceLock::new());
            let Some(htc) = ht_ctx_opt.take() else {
                break;
            };
            let bws: Vec<BuildWorkerV2> = build_workers_opt
                .iter_mut()
                .filter_map(Option::take)
                .collect();
            if bws.len() != core.concurrency {
                build_workers_opt = bws.into_iter().map(Some).collect();
                ht_ctx_opt = Some(htc);
                break;
            }
            let mut pws = Vec::with_capacity(core.concurrency);
            let mut wbs = Vec::with_capacity(core.concurrency);
            for slot in &mut probe_pairs_opt {
                if let Some((pw, wb)) = slot.take() {
                    pws.push(pw);
                    wbs.push(wb);
                }
            }
            if pws.len() != core.concurrency {
                probe_pairs_opt = pws.into_iter().zip(wbs).map(Some).collect();
                build_workers_opt = bws.into_iter().map(Some).collect();
                ht_ctx_opt = Some(htc);
                break;
            }

            let build_source = if in_restore {
                BuildRoundSource::Restore(active_restore.build_disks.clone())
            } else {
                BuildRoundSource::Child(build_child_opt.take().expect("build_child present"))
            };

            #[cfg(test)]
            let cancel_p2 = cancel_before_phase2 && !in_restore;
            #[cfg(test)]
            let inject_restore_err = inject_restore_build_error && in_restore;
            let build_handle = fetch_and_build_hash_table(
                ctx.clone(),
                round_base.clone(),
                Arc::clone(&core),
                Arc::clone(&eval_ctx),
                htc,
                build_source,
                bws,
                build_key_types.clone(),
                need_scan_row_table,
                Arc::clone(&published_build),
                bf_tx,
                stats.clone(),
                spill_helper.clone(),
                Arc::clone(&worker_wg),
                Arc::clone(&aborts),
                share.clone(),
                #[cfg(test)]
                cancel_p2,
                #[cfg(test)]
                inject_restore_err,
            );

            let probe_source = if in_restore {
                ProbeRoundSource::Restore(active_restore.probe_disks.clone())
            } else {
                ProbeRoundSource::Fetcher(fetcher_opt.take().expect("probe fetcher present"))
            };

            let probe_handles = fetch_and_probe_hash_table(
                ctx.clone(),
                round_base.clone(),
                Arc::clone(&core),
                Arc::clone(&eval_ctx),
                probe_source,
                pws,
                wbs,
                Arc::clone(&published_build),
                can_skip_probe,
                need_scan_row_table,
                should_limit_probe_fetch_size_flag,
                max_chunk_size,
                stats.clone(),
                spill_helper.clone(),
                Arc::clone(&worker_wg),
                Arc::clone(&aborts),
                share.clone(),
            )
            .await;

            let (build_out, round_probe_child, round_probe_pairs, round_failed) =
                wait_join_workers(
                    ctx.clone(),
                    round_base.clone(),
                    Arc::clone(&core),
                    Arc::clone(&worker_wg),
                    build_handle,
                    probe_handles,
                    Arc::clone(&published_build),
                    need_scan_row_table,
                    stats.clone(),
                    Arc::clone(&aborts),
                    share.clone(),
                )
                .await;

            // Drop `published_build` BEFORE `reset_round` so all HashTableV2 segments/buckets and
            // worker TrackedAlloc accounts release their memory immediately (`bytes_consumed == 0`).
            drop(published_build);

            let (returned_build_child, returned_build_workers, returned_ht_ctx) = build_out;
            if let Some(child) = returned_build_child {
                build_child_opt = Some(child);
            }
            if let Some(child) = round_probe_child {
                probe_child_saved = Some(child);
            }
            build_workers_opt = returned_build_workers;
            ht_ctx_opt = returned_ht_ctx;
            probe_pairs_opt = round_probe_pairs;

            // Reset per-round probe status, release finished restore disk files, and clear
            // HashTableContext while keeping `ht_ctx.memory_tracker` attached.
            let mut probe_worker_opts: Vec<Option<ProbeWorkerV2>> = Vec::new();
            let mut worker_base_opts: Vec<Option<ProbeWorkerBase>> = Vec::new();
            for pair in probe_pairs_opt.drain(..) {
                match pair {
                    Some((pw, wb)) => {
                        probe_worker_opts.push(Some(pw));
                        worker_base_opts.push(Some(wb));
                    }
                    None => {
                        probe_worker_opts.push(None);
                        worker_base_opts.push(None);
                    }
                }
            }
            active_restore.release_async(&ctx).await;
            if let Some(ref mut htc) = ht_ctx_opt {
                HashJoinV2Exec::reset_round(
                    &mut probe_worker_opts,
                    htc,
                    spill_helper.as_deref(),
                    core.has_other_condition(),
                );
            } else {
                HashJoinV2Exec::reset_probe_status(
                    &mut probe_worker_opts,
                    core.has_other_condition(),
                );
            }
            probe_pairs_opt = probe_worker_opts
                .into_iter()
                .zip(worker_base_opts)
                .map(|(pw, wb)| match (pw, wb) {
                    (Some(p), Some(b)) => Some((p, b)),
                    _ => None,
                })
                .collect();

            if round_failed
                || round_base.finished.load(Ordering::SeqCst)
                || round_base.close_ch.is_closed()
            {
                break;
            }

            let Some(helper) = &spill_helper else {
                break;
            };
            if let Err(err) = helper
                .prepare_for_restoring_async(&ctx, last_round, max_spill_round, share.clone())
                .await
            {
                round_base.finished.store(true, Ordering::SeqCst);
                let _ = join_result_tx
                    .send(HashjoinWorkerResult {
                        chk: None,
                        err: Some(err),
                        src: None,
                    })
                    .await;
                break;
            }

            let Some(restored_partition) = helper.pop_restore_partition() else {
                // No more spilled partitions to restore.
                break;
            };

            if round_base.mem_tracker.bytes_consumed() != 0 {
                is_memory_cleared_for_test.store(false, Ordering::SeqCst);
            }

            last_round = restored_partition.round;
            active_restore.install(restored_partition);
            in_restore = true;
        }

        // Final cleanup once all rounds complete: detach `ht_ctx.memory_tracker` and close any
        // remaining active restore disk containers before closing `join_result_ch`.
        active_restore.release_async(&ctx).await;
        if let Some(mut htc) = ht_ctx_opt.take() {
            htc.reset();
        }
        drop(join_result_tx);

        let probe_child = probe_child_saved.or_else(|| fetcher_opt.map(|f| f.probe_side_exec));
        let probe_workers_out: Vec<Option<ProbeWorkerV2>> = probe_pairs_opt
            .into_iter()
            .map(|p| p.map(|(pw, _)| pw))
            .collect();
        OrchestratorOutput {
            build_child: build_child_opt,
            probe_child,
            build_workers: build_workers_opt,
            probe_workers: probe_workers_out,
        }
    })
    .await;

    match ret {
        Ok(out) => out,
        Err((r, _)) => {
            let _ = join_result_tx_for_panic
                .send(HashjoinWorkerResult {
                    chk: None,
                    err: Some(get_recover_error(r)),
                    src: None,
                })
                .await;
            drop(join_result_tx_for_panic);
            OrchestratorOutput {
                build_child: None,
                probe_child: None,
                build_workers: Vec::new(),
                probe_workers: Vec::new(),
            }
        }
    }
}

enum BuildRoundSource {
    Child(Box<dyn Executor>),
    Restore(Vec<Arc<DataInDiskByChunks>>),
}

enum ProbeRoundSource {
    Fetcher(ProbeSideTupleFetcherBase),
    Restore(Vec<Arc<DataInDiskByChunks>>),
}

enum ProbeRoundHandles {
    Round0(
        JoinHandle<Owned<(Box<dyn Executor>, bool)>>,
        Vec<JoinHandle<Owned<ProbeWorkerDone>>>,
    ),
    Restore(Vec<JoinHandle<Owned<ProbeWorkerDone>>>),
    /// Restore round skipped probe workers because build errored or executor finished.
    RestoreAborted(Vec<(ProbeWorkerV2, ProbeWorkerBase)>),
}

type BuildPhaseOutput = (
    Option<Box<dyn Executor>>,
    Vec<Option<BuildWorkerV2>>,
    Option<HashTableContext>,
);

/// Spawns the build coordinator task with panic recovery (Go `fetchAndBuildHashTable`).
// go: HashJoinV2Exec.fetchAndBuildHashTable L2 (spawns build task on ExecPool with catch_unwind_future [M-GO, M-PANIC])
#[allow(clippy::too_many_arguments)]
fn fetch_and_build_hash_table(
    ctx: ExecCtx,
    base: HashJoinCtxBase,
    core: Arc<HashJoinCtxV2Core>,
    eval_ctx: EvalContextRef,
    ht_ctx: HashTableContext,
    build_source: BuildRoundSource,
    build_workers: Vec<BuildWorkerV2>,
    build_key_types: Vec<FieldType>,
    need_scan_row_table: bool,
    published_build: PublishedBuildSlot,
    build_finished_tx: mpsc::Sender<Error>,
    stats: Option<Arc<HashJoinRuntimeStatsV2>>,
    spill_helper: Option<Arc<HashJoinSpillHelper>>,
    worker_wg: Arc<WaitGroup>,
    aborts: TaskAborts,
    share: Option<Arc<FinalDetach>>,
    #[cfg(test)] cancel_before_phase2: bool,
    #[cfg(test)] inject_restore_build_error: bool,
) -> JoinHandle<Owned<BuildPhaseOutput>> {
    let wg_for_task = Arc::clone(&worker_wg);
    let aborts_for_task = Arc::clone(&aborts);
    let share_for_task = share.clone();
    let spawn_ctx = ctx.clone();
    let h = run_in(
        &spawn_ctx,
        &worker_wg,
        "hash join v2 build",
        OwnedTask::new(
            async move {
                let (mut build_child_slot, restore_build_disks) = match build_source {
                    BuildRoundSource::Child(c) => (Some(c), None),
                    BuildRoundSource::Restore(disks) => (None, Some(disks)),
                };
                let mut build_workers_slot: Vec<Option<BuildWorkerV2>> =
                    build_workers.into_iter().map(Some).collect();
                let mut ht_ctx_slot: Option<HashTableContext> = Some(ht_ctx);
                let ret =
                    tidb_base::panic_guard::catch_unwind_future(fetch_and_build_hash_table_impl(
                        &ctx,
                        &base,
                        &core,
                        &eval_ctx,
                        &mut ht_ctx_slot,
                        &mut build_child_slot,
                        restore_build_disks,
                        &mut build_workers_slot,
                        &build_key_types,
                        need_scan_row_table,
                        &published_build,
                        &build_finished_tx,
                        stats.as_ref(),
                        spill_helper.as_ref(),
                        &wg_for_task,
                        &aborts_for_task,
                        &share_for_task,
                        #[cfg(test)]
                        cancel_before_phase2,
                        #[cfg(test)]
                        inject_restore_build_error,
                    ))
                    .await;
                handle_fetch_and_build_hash_table_panic(
                    build_finished_tx,
                    ret.err().map(|(r, _)| r),
                )
                .await;
                (build_child_slot, build_workers_slot, ht_ctx_slot)
            },
            share,
        ),
    );
    aborts.lock().push(h.abort_handle());
    h
}

/// Panic handler for the build coordinator task; sends recovered panic to `build_finished_tx`
/// and drops it to close the channel (Go `handleFetchAndBuildHashTablePanic`).
// go: HashJoinV2Exec.handleFetchAndBuildHashTablePanic L1 [M-PANIC]
async fn handle_fetch_and_build_hash_table_panic(
    build_finished_tx: mpsc::Sender<Error>,
    r: Option<Box<dyn std::any::Any + Send>>,
) {
    if let Some(r) = r {
        let _ = build_finished_tx.try_send(get_recover_error(r));
    }
    drop(build_finished_tx);
}

/// Returns the total number of restored build chunks across all worker disk containers
/// (Go `HashJoinV2Exec.getRestoredBuildChunkNum`).
// go: HashJoinV2Exec.getRestoredBuildChunkNum L1
fn get_restored_build_chunk_num(restored_build_in_disk: &[Arc<DataInDiskByChunks>]) -> usize {
    restored_build_in_disk
        .iter()
        .map(|in_disk| in_disk.num_chunks())
        .sum()
}

/// Paces restore build workers one chunk token at a time, running `check_and_spill_row_table_if_needed`
/// between tokens and `spill_remaining_rows` after all workers finish before closing
/// `wait_for_controller_tx` (Go `HashJoinV2Exec.controlWorkersForRestore`).
// go: HashJoinV2Exec.controlWorkersForRestore L2 (spawns on ExecPool with catch_unwind_future; always drops sync_tx and signals wait_for_controller_tx so workers never hang; triggerIntest not ported)
#[allow(clippy::too_many_arguments)]
fn spawn_control_workers_for_restore(
    ctx: &ExecCtx,
    base: &HashJoinCtxBase,
    chunk_num: usize,
    syncer: Option<Arc<WaitGroup>>,
    spill_helper: Option<Arc<HashJoinSpillHelper>>,
    worker_slots: Vec<WorkerRowTablesSlot>,
    sync_tx: mpsc::Sender<()>,
    wait_for_controller_tx: watch::Sender<bool>,
    err_tx: mpsc::Sender<Error>,
    done_rx: FinishCh,
    worker_wg: &Arc<WaitGroup>,
    aborts: &TaskAborts,
    share: Option<Arc<FinalDetach>>,
) -> JoinHandle<Owned<()>> {
    let ctx2 = ctx.clone();
    let base2 = base.clone();
    let share_for_spill = share.clone();
    let h = run_in(
        ctx,
        worker_wg,
        "hash join v2 restore controller",
        OwnedTask::new(
            async move {
                let mut done_check = done_rx.clone();
                let mut close_check = base2.close_ch.clone();
                let mut has_error = false;

                let ret = tidb_base::panic_guard::catch_unwind_future(async {
                    let mut done_loop = done_rx;
                    let mut close_loop = base2.close_ch.clone();
                    for _ in 0..chunk_num {
                        if base2.finished.load(Ordering::SeqCst) {
                            return;
                        }
                        if let Err(err) = check_and_spill_row_table_if_needed(
                            &ctx2,
                            syncer.as_deref(),
                            spill_helper.as_ref(),
                            Some(&worker_slots),
                            &mut done_loop,
                            &mut close_loop,
                            share_for_spill.clone(),
                        )
                        .await
                        {
                            has_error = true;
                            let _ = err_tx.try_send(err);
                            return;
                        }
                        if let Some(s) = &syncer {
                            s.add(1);
                        }
                        tokio::select! {
                            biased;
                            _ = done_loop.closed() => {
                                if let Some(s) = &syncer {
                                    s.done();
                                }
                                return;
                            }
                            _ = close_loop.closed() => {
                                if let Some(s) = &syncer {
                                    s.done();
                                }
                                return;
                            }
                            res = sync_tx.send(()) => {
                                if res.is_err() {
                                    if let Some(s) = &syncer {
                                        s.done();
                                    }
                                    return;
                                }
                            }
                        }
                    }
                })
                .await;

                // Close `sync_tx` first so all restore workers exit their chunk loop and finish
                // calling `syncer.done()`, then spill remaining rows before releasing workers.
                drop(sync_tx);

                if let Err((r, _)) = ret {
                    has_error = true;
                    let _ = err_tx.try_send(get_recover_error(r));
                }

                if let Some(s) = &syncer {
                    tokio::select! {
                        biased;
                        _ = done_check.closed() => {}
                        _ = close_check.closed() => {}
                        _ = s.wait() => {
                            if !has_error
                                && !base2.finished.load(Ordering::SeqCst)
                                && let Some(helper) = &spill_helper
                                && helper.is_spill_triggered()
                                && let Err(err) = helper
                                    .spill_remaining_rows(
                                        &ctx2,
                                        &worker_slots,
                                        &ctx2.killer,
                                        share_for_spill,
                                    )
                                    .await
                            {
                                let _ = err_tx.try_send(err);
                            }
                        }
                    }
                }

                // Signal workers that `spill_remaining_rows` is done so they may safely run
                // `append_remaining_row_locations_in`.
                wait_for_controller_tx.send_replace(true);
                drop(wait_for_controller_tx);
            },
            share,
        ),
    );
    aborts.lock().push(h.abort_handle());
    h
}

/// Spawns `concurrency` restore-round build workers reading from `restored_build_in_disk`.
// go-part: HashJoinV2Exec.splitAndAppendToRowTable L2 (restore-round branch spawning split_partition_and_append_to_row_table_for_restore)
#[allow(clippy::too_many_arguments)]
fn spawn_split_and_append_to_row_table_for_restore(
    ctx: &ExecCtx,
    core: &Arc<HashJoinCtxV2Core>,
    build_workers: &mut [Option<BuildWorkerV2>],
    restored_build_in_disk: &[Arc<DataInDiskByChunks>],
    worker_slots: &[WorkerRowTablesSlot],
    ht_ctx: &HashTableContext,
    syncer: Option<&Arc<WaitGroup>>,
    spill_helper: Option<&Arc<HashJoinSpillHelper>>,
    close_ch: &FinishCh,
    sync_rx: &Arc<tokio::sync::Mutex<mpsc::Receiver<()>>>,
    wait_for_controller: &FinishCh,
    err_tx: &mpsc::Sender<Error>,
    done_tx: &watch::Sender<bool>,
    stats: Option<&Arc<HashJoinRuntimeStatsV2>>,
    worker_wg: &Arc<WaitGroup>,
    aborts: &TaskAborts,
    share: &Option<Arc<FinalDetach>>,
) -> Vec<JoinHandle<Owned<Option<BuildWorkerV2>>>> {
    let concurrency = core.concurrency;
    let mut handles = Vec::with_capacity(concurrency);
    for i in 0..concurrency {
        let mut bw = build_workers[i].take().expect("build worker present");
        let in_disk_opt = restored_build_in_disk.get(i).cloned();
        let ctx2 = ctx.clone();
        let core2 = Arc::clone(core);
        let slot = Arc::clone(&worker_slots[i]);
        let worker_alloc = ht_ctx.worker_alloc();
        let syncer2 = syncer.cloned();
        let spill2 = spill_helper.cloned();
        let close2 = close_ch.clone();
        let rx = Arc::clone(sync_rx);
        let wait_ctrl = wait_for_controller.clone();
        let err_ch = err_tx.clone();
        let done = done_tx.clone();
        let st = stats.cloned();
        let share2 = share.clone();
        let h = run_in(
            ctx,
            worker_wg,
            "hash join v2 restore split worker",
            OwnedTask::new(
                async move {
                    if let Some(in_disk) = in_disk_opt {
                        let ret = tidb_base::panic_guard::catch_unwind_future(
                            bw.split_partition_and_append_to_row_table_for_restore(
                                in_disk,
                                &ctx2,
                                &core2,
                                &slot,
                                &worker_alloc,
                                syncer2.as_deref(),
                                spill2.as_ref(),
                                close2,
                                &rx,
                                wait_ctrl,
                                &err_ch,
                                &done,
                                st.as_deref(),
                                &share2,
                            ),
                        )
                        .await;
                        if let Err((r, _)) = ret {
                            handle_err(get_recover_error(r), &err_ch, &done).await;
                        }
                    }
                    Some(bw)
                },
                share.clone(),
            ),
        );
        aborts.lock().push(h.abort_handle());
        handles.push(h);
    }
    handles
}

/// Phase-1 build fetcher task (Go `HashJoinV2Exec.fetchBuildSideRows`, non-restore path).
// go: HashJoinV2Exec.fetchBuildSideRows L2 (S4 non-restore path reusing BuildWorkerBase::fetch_build_side_rows with build-side spill; S5 adds restore branch)
#[allow(clippy::too_many_arguments)]
fn spawn_fetch_build_side_rows(
    ctx: &ExecCtx,
    base: &HashJoinCtxBase,
    build_child: Box<dyn Executor>,
    syncer: Option<Arc<WaitGroup>>,
    spill_helper: Option<Arc<HashJoinSpillHelper>>,
    worker_slots: Vec<WorkerRowTablesSlot>,
    src_chk_tx: mpsc::Sender<Chunk>,
    err_tx: mpsc::Sender<Error>,
    done_rx: FinishCh,
    worker_wg: &Arc<WaitGroup>,
    aborts: &TaskAborts,
    share: Option<Arc<FinalDetach>>,
) -> JoinHandle<Owned<Box<dyn Executor>>> {
    let ctx2 = ctx.clone();
    let base2 = base.clone();
    let share_for_spill = share.clone();
    let h = run_in(
        ctx,
        worker_wg,
        "hash join v2 build fetcher",
        OwnedTask::new(
            async move {
                let mut fetcher = BuildWorkerBase {
                    build_side_exec: build_child,
                };
                fetcher
                    .fetch_build_side_rows(
                        &ctx2,
                        &base2,
                        syncer.as_deref(),
                        spill_helper.as_ref(),
                        Some(&worker_slots),
                        share_for_spill,
                        src_chk_tx,
                        &err_tx,
                        done_rx,
                    )
                    .await;
                fetcher.build_side_exec
            },
            share,
        ),
    );
    aborts.lock().push(h.abort_handle());
    h
}

/// Spawns `concurrency` Phase-1 split-and-append workers (Go `splitAndAppendToRowTable`).
// go: HashJoinV2Exec.splitAndAppendToRowTable L2 (S4 non-restore path; per-worker TrackedAlloc::new_account(), WorkerRowTablesSlot, and non-blocking spill backpressure)
#[allow(clippy::too_many_arguments)]
fn spawn_split_and_append_to_row_table(
    ctx: &ExecCtx,
    core: &Arc<HashJoinCtxV2Core>,
    eval_ctx: &EvalContextRef,
    build_workers: &mut [Option<BuildWorkerV2>],
    worker_slots: &[WorkerRowTablesSlot],
    ht_ctx: &HashTableContext,
    syncer: Option<&Arc<WaitGroup>>,
    spill_helper: Option<&Arc<HashJoinSpillHelper>>,
    close_ch: &FinishCh,
    src_chk_rx: &Arc<tokio::sync::Mutex<mpsc::Receiver<Chunk>>>,
    err_tx: &mpsc::Sender<Error>,
    done_tx: &watch::Sender<bool>,
    stats: Option<&Arc<HashJoinRuntimeStatsV2>>,
    worker_wg: &Arc<WaitGroup>,
    aborts: &TaskAborts,
    share: &Option<Arc<FinalDetach>>,
) -> Vec<JoinHandle<Owned<Option<BuildWorkerV2>>>> {
    let concurrency = core.concurrency;
    let mut handles = Vec::with_capacity(concurrency);
    for i in 0..concurrency {
        let mut bw = build_workers[i].take().expect("build worker present");
        let ctx2 = ctx.clone();
        let core2 = Arc::clone(core);
        let eval_ctx2 = Arc::clone(eval_ctx);
        let slot = Arc::clone(&worker_slots[i]);
        let worker_alloc = ht_ctx.worker_alloc();
        let syncer2 = syncer.cloned();
        let spill2 = spill_helper.cloned();
        let close2 = close_ch.clone();
        let rx = Arc::clone(src_chk_rx);
        let err_ch = err_tx.clone();
        let done = done_tx.clone();
        let st = stats.cloned();
        let h = run_in(
            ctx,
            worker_wg,
            "hash join v2 split worker",
            OwnedTask::new(
                async move {
                    let ret = tidb_base::panic_guard::catch_unwind_future(
                        bw.split_partition_and_append_to_row_table(
                            &ctx2,
                            &core2,
                            &eval_ctx2,
                            &slot,
                            &worker_alloc,
                            syncer2.as_deref(),
                            spill2.as_ref(),
                            close2,
                            &rx,
                            &err_ch,
                            &done,
                            st.as_deref(),
                        ),
                    )
                    .await;
                    if let Err((r, _)) = ret {
                        handle_err(get_recover_error(r), &err_ch, &done).await;
                    }
                    Some(bw)
                },
                share.clone(),
            ),
        );
        aborts.lock().push(h.abort_handle());
        handles.push(h);
    }
    handles
}

/// Feeds Phase-2 bucket-building tasks into `task_tx` (Go `HashJoinV2Exec.createTasks` +
/// `createBuildTasks`, delegating task-list computation to Core `create_build_task_list`).
// go: HashJoinV2Exec.createTasks L2 (delegates plan calculation to Core create_build_task_list and moves disjoint segment Vecs)
// go: HashJoinV2Exec.createBuildTasks L2 (spawns producer sending BuildTaskItems over bounded channel)
#[allow(clippy::too_many_arguments)]
fn spawn_create_build_tasks(
    ctx: &ExecCtx,
    concurrency: usize,
    partition_number: usize,
    total_segment_cnt: usize,
    ht: &mut HashTableV2,
    done_rx: FinishCh,
    close_ch: FinishCh,
    err_tx: mpsc::Sender<Error>,
    worker_wg: &Arc<WaitGroup>,
    aborts: &TaskAborts,
    share: Option<Arc<FinalDetach>>,
) -> (
    Arc<Vec<PartitionBuckets>>,
    BuildTaskRx,
    JoinHandle<Owned<()>>,
) {
    let plan: Vec<BuildTask> =
        create_build_task_list(concurrency, partition_number, total_segment_cnt, ht);

    let mut buckets_vec = Vec::with_capacity(partition_number);
    let mut part_segs: Vec<Vec<Option<RowTableSegment>>> = Vec::with_capacity(partition_number);
    for st_opt in &mut ht.tables {
        let st = st_opt
            .take()
            .expect("subTable must exist before build phase 2");
        let total_segments = st.row_data.segments.len();
        buckets_vec.push(PartitionBuckets {
            hash_table: st.hash_table,
            pos_mask: st.pos_mask,
            is_row_table_empty: st.is_row_table_empty,
            is_hash_table_empty: st.is_hash_table_empty,
            total_segments,
        });
        part_segs.push(st.row_data.segments.into_iter().map(Some).collect());
    }

    let mut items = Vec::with_capacity(plan.len());
    for task in plan {
        let total_segs = buckets_vec[task.partition_idx].total_segments;
        let is_single_task = task.seg_start_idx == 0 && task.seg_end_idx == total_segs;
        let mut segs = Vec::with_capacity(task.seg_end_idx.saturating_sub(task.seg_start_idx));
        for slot in &mut part_segs[task.partition_idx][task.seg_start_idx..task.seg_end_idx] {
            segs.push(slot.take().expect("disjoint build task segment"));
        }
        items.push(BuildTaskItem {
            partition_idx: task.partition_idx,
            seg_start_idx: task.seg_start_idx,
            is_single_task,
            segs,
        });
    }

    let buckets = Arc::new(buckets_vec);
    let (task_tx, task_rx) = mpsc::channel::<BuildTaskItem>(concurrency.max(1));
    let producer = run_in(
        ctx,
        worker_wg,
        "hash join v2 create build tasks",
        OwnedTask::new(
            async move {
                let mut done = done_rx;
                let mut close = close_ch;
                let ret = tidb_base::panic_guard::catch_unwind_future(async {
                    for item in items {
                        tokio::select! {
                            _ = done.closed() => return,
                            _ = close.closed() => return,
                            sent = task_tx.send(item) => {
                                if sent.is_err() {
                                    return;
                                }
                            }
                        }
                    }
                })
                .await;
                if let Err((r, _)) = ret {
                    let _ = err_tx.try_send(get_recover_error(r));
                }
                drop(task_tx);
            },
            share,
        ),
    );
    aborts.lock().push(producer.abort_handle());
    (
        buckets,
        Arc::new(tokio::sync::Mutex::new(task_rx)),
        producer,
    )
}

/// Spawns `concurrency` Phase-2 bucket-building workers (Go `HashJoinV2Exec.buildHashTable`).
// go: HashJoinV2Exec.buildHashTable L2 (workers build disjoint segment slices into shared AtomicU64 buckets without unsafe)
#[allow(clippy::too_many_arguments)]
fn spawn_build_hash_table_workers(
    ctx: &ExecCtx,
    concurrency: usize,
    task_rx: &Arc<tokio::sync::Mutex<mpsc::Receiver<BuildTaskItem>>>,
    buckets: &Arc<Vec<PartitionBuckets>>,
    finished: &Arc<AtomicBool>,
    tag_helper: TagPtrHelper,
    err_tx: &mpsc::Sender<Error>,
    done_tx: &watch::Sender<bool>,
    stats: Option<&Arc<HashJoinRuntimeStatsV2>>,
    worker_wg: &Arc<WaitGroup>,
    aborts: &TaskAborts,
    share: &Option<Arc<FinalDetach>>,
) -> Vec<JoinHandle<Owned<RebuiltSegments>>> {
    let mut handles = Vec::with_capacity(concurrency);
    for _ in 0..concurrency {
        let ctx2 = ctx.clone();
        let rx = Arc::clone(task_rx);
        let b = Arc::clone(buckets);
        let fin = Arc::clone(finished);
        let err_ch = err_tx.clone();
        let done = done_tx.clone();
        let st = stats.cloned();
        let h = run_in(
            ctx,
            worker_wg,
            "hash join v2 build buckets",
            OwnedTask::new(
                async move {
                    let ret = tidb_base::panic_guard::catch_unwind_future(
                        BuildWorkerV2::build_hash_table(
                            &ctx2,
                            &rx,
                            &b,
                            &fin,
                            tag_helper,
                            st.as_deref(),
                        ),
                    )
                    .await;
                    match ret {
                        Ok(Ok(done_segs)) => done_segs,
                        Ok(Err(err)) => {
                            handle_err(err, &err_ch, &done).await;
                            Vec::new()
                        }
                        Err((r, _)) => {
                            handle_err(get_recover_error(r), &err_ch, &done).await;
                            Vec::new()
                        }
                    }
                },
                share.clone(),
            ),
        );
        aborts.lock().push(h.abort_handle());
        handles.push(h);
    }
    handles
}

/// Records `fetch_and_build_hash_table` duration on every exit path (Go `defer` at
/// `hash_join_v2.go:1240-1242`, M-DEFER).
struct BuildTimeGuard<'a> {
    stats: Option<&'a Arc<HashJoinRuntimeStatsV2>>,
    start: Instant,
}

impl Drop for BuildTimeGuard<'_> {
    fn drop(&mut self) {
        if let Some(s) = self.stats {
            s.base
                .fetch_and_build_hash_table
                .store(self.start.elapsed().as_nanos() as i64, Ordering::SeqCst);
        }
    }
}

/// Coordinator body for Phase 1 (fetch/restore + split-partition + build-side spill) and Phase 2
/// (try-to-spill + merge + parallel bucket build), publishing `Arc<PublishedBuildV2>` on success
/// (Go `fetchAndBuildHashTableImpl`).
// go: HashJoinV2Exec.fetchAndBuildHashTableImpl L2 (supports both Round-0 fetch and S5 restore rounds; recreates RowTableBuilder per round; coordinates Phase-1 worker slots and safe Phase-2 segment reassembly)
#[allow(clippy::too_many_arguments)]
async fn fetch_and_build_hash_table_impl(
    ctx: &ExecCtx,
    base: &HashJoinCtxBase,
    core: &Arc<HashJoinCtxV2Core>,
    eval_ctx: &EvalContextRef,
    ht_ctx_slot: &mut Option<HashTableContext>,
    build_child_slot: &mut Option<Box<dyn Executor>>,
    restore_build_disks: Option<Vec<Arc<DataInDiskByChunks>>>,
    build_workers_slot: &mut [Option<BuildWorkerV2>],
    build_key_types: &[FieldType],
    need_scan_row_table: bool,
    published_build: &PublishedBuildSlot,
    build_finished_tx: &mpsc::Sender<Error>,
    stats: Option<&Arc<HashJoinRuntimeStatsV2>>,
    spill_helper: Option<&Arc<HashJoinSpillHelper>>,
    worker_wg: &Arc<WaitGroup>,
    aborts: &TaskAborts,
    share: &Option<Arc<FinalDetach>>,
    #[cfg(test)] cancel_before_phase2: bool,
    #[cfg(test)] inject_restore_build_error: bool,
) {
    let _build_time_guard = BuildTimeGuard {
        stats,
        start: Instant::now(),
    };
    #[cfg(test)]
    if inject_restore_build_error && restore_build_disks.is_some() {
        let _ = build_finished_tx.try_send(Error::plain("injected restore build error"));
        return;
    }
    let concurrency = core.concurrency;
    let partition_number = core.partition_number;
    let ht_ctx = ht_ctx_slot.as_mut().expect("ht_ctx present");

    // Re-create per-worker RowTableBuilder at the start of every round (Go hash_join_v2.go:1264)
    // so no stale per-segment row counters carry across restore rounds.
    for bw in build_workers_slot.iter_mut().flatten() {
        bw.builder = Some(create_row_table_builder(
            bw.build_key_col_idx.clone(),
            build_key_types.to_vec(),
            partition_number,
            bw.has_nullable_key,
            !core.build_filter.is_empty(),
            need_scan_row_table,
        ));
    }

    // Phase 1: fetch (or restore) build chunks -> N parallel split-and-append workers.
    let fetcher_and_worker_syncer = spill_helper.map(|_| Arc::new(WaitGroup::new()));
    let (err_tx, mut err_rx) = mpsc::channel::<Error>(1 + concurrency);
    let (done_tx, done_rx) = new_finish_ch();

    let worker_slots: Vec<WorkerRowTablesSlot> = (0..concurrency)
        .map(|_| {
            let mut parts = Vec::with_capacity(partition_number);
            parts.resize_with(partition_number, || None);
            Arc::new(parking_lot::Mutex::new(parts))
        })
        .collect();

    if let Some(restored_disks) = restore_build_disks {
        let chunk_num = get_restored_build_chunk_num(&restored_disks);
        let (sync_tx, sync_rx) = mpsc::channel::<()>(1);
        let sync_rx = Arc::new(tokio::sync::Mutex::new(sync_rx));
        let (wait_ctrl_tx, wait_ctrl_rx) = new_finish_ch();
        let ctrl_handle = spawn_control_workers_for_restore(
            ctx,
            base,
            chunk_num,
            fetcher_and_worker_syncer.clone(),
            spill_helper.cloned(),
            worker_slots.clone(),
            sync_tx,
            wait_ctrl_tx,
            err_tx.clone(),
            done_rx,
            worker_wg,
            aborts,
            share.clone(),
        );
        let split_handles = spawn_split_and_append_to_row_table_for_restore(
            ctx,
            core,
            build_workers_slot,
            &restored_disks,
            &worker_slots,
            ht_ctx,
            fetcher_and_worker_syncer.as_ref(),
            spill_helper,
            &base.close_ch,
            &sync_rx,
            &wait_ctrl_rx,
            &err_tx,
            &done_tx,
            stats,
            worker_wg,
            aborts,
            share,
        );
        drop(err_tx);

        let _ = ctrl_handle.await;
        for (i, h) in split_handles.into_iter().enumerate() {
            if let Ok(Some(bw)) = h.await.map(Owned::into_value) {
                build_workers_slot[i] = Some(bw);
            }
        }
    } else {
        let (src_chk_tx, src_chk_rx) = mpsc::channel::<Chunk>(1);
        let src_chk_rx = Arc::new(tokio::sync::Mutex::new(src_chk_rx));
        let build_child = build_child_slot.take().expect("build_child present");
        let fetcher_handle = spawn_fetch_build_side_rows(
            ctx,
            base,
            build_child,
            fetcher_and_worker_syncer.clone(),
            spill_helper.cloned(),
            worker_slots.clone(),
            src_chk_tx,
            err_tx.clone(),
            done_rx,
            worker_wg,
            aborts,
            share.clone(),
        );

        let split_handles = spawn_split_and_append_to_row_table(
            ctx,
            core,
            eval_ctx,
            build_workers_slot,
            &worker_slots,
            ht_ctx,
            fetcher_and_worker_syncer.as_ref(),
            spill_helper,
            &base.close_ch,
            &src_chk_rx,
            &err_tx,
            &done_tx,
            stats,
            worker_wg,
            aborts,
            share,
        );
        drop(err_tx);

        // Join fetcher + all split workers so children and workers always return cleanly.
        if let Ok(child) = fetcher_handle.await.map(Owned::into_value) {
            *build_child_slot = Some(child);
        }
        for (i, h) in split_handles.into_iter().enumerate() {
            if let Ok(Some(bw)) = h.await.map(Owned::into_value) {
                build_workers_slot[i] = Some(bw);
            }
        }
    }

    // Move worker-private row tables back into ht_ctx before checking errors (so cleanup on
    // error still drops/flushes them cleanly).
    for (i, slot) in worker_slots.into_iter().enumerate() {
        ht_ctx.row_tables[i] = std::mem::take(&mut *slot.lock());
    }

    if let Some(err) = err_rx.recv().await {
        let _ = build_finished_tx.send(err).await;
        return;
    }

    if base.finished.load(Ordering::SeqCst) {
        ht_ctx.clear_all_segments_in_row_table();
        return;
    }

    if let Some(helper) = spill_helper
        && helper.is_spill_triggered()
    {
        helper.mark_spill_triggered_in_building_stage_for_test();
    }

    // Phase 2: try_to_spill + merge worker row tables into SubTables and build buckets in parallel.
    let total_segment_cnt = match ht_ctx
        .merge_row_tables_to_hash_table_with_spill(
            ctx,
            partition_number,
            spill_helper,
            &ctx.killer,
            share.clone(),
        )
        .await
    {
        Ok(cnt) => cnt,
        Err(err) => {
            let _ = build_finished_tx.send(err).await;
            return;
        }
    };

    let (err_tx2, mut err_rx2) = mpsc::channel::<Error>(1 + concurrency);
    let (done_tx2, done_rx2) = new_finish_ch();
    let tag_helper = ht_ctx.tag_helper;
    let (buckets, task_rx, producer_handle) = spawn_create_build_tasks(
        ctx,
        concurrency,
        partition_number,
        total_segment_cnt,
        &mut ht_ctx.hash_table,
        done_rx2,
        base.close_ch.clone(),
        err_tx2.clone(),
        worker_wg,
        aborts,
        share.clone(),
    );

    #[cfg(test)]
    if cancel_before_phase2 {
        base.finished.store(true, Ordering::SeqCst);
    }

    let build_handles = spawn_build_hash_table_workers(
        ctx,
        concurrency,
        &task_rx,
        &buckets,
        &base.finished,
        tag_helper,
        &err_tx2,
        &done_tx2,
        stats,
        worker_wg,
        aborts,
        share,
    );
    drop(err_tx2);

    let _ = producer_handle.await;
    let mut part_rebuilt: Vec<Vec<Option<RowTableSegment>>> = buckets
        .iter()
        .map(|pb| {
            let mut v = Vec::with_capacity(pb.total_segments);
            v.resize_with(pb.total_segments, || None);
            v
        })
        .collect();

    for h in build_handles {
        if let Ok(chunks) = h.await.map(Owned::into_value) {
            for (part_idx, seg_start_idx, segs) in chunks {
                for (offset, seg) in segs.into_iter().enumerate() {
                    part_rebuilt[part_idx][seg_start_idx + offset] = Some(seg);
                }
            }
        }
    }

    if let Some(err) = err_rx2.recv().await {
        let _ = build_finished_tx.send(err).await;
        return;
    }

    // M1: if Close/LIMIT set `finished` during Phase 2, workers/producer may have stopped early
    // and dropped unconsumed BuildTaskItems; exit cleanly without panicking in reassembly.
    if base.finished.load(Ordering::SeqCst) {
        return;
    }

    // Reassemble finished SubTables and publish read-only `Arc<PublishedBuildV2>`.
    let buckets_owned = Arc::try_unwrap(buckets)
        .unwrap_or_else(|_| panic!("all Phase-2 build workers have joined"));
    let mut final_tables = Vec::with_capacity(partition_number);
    for (pb, seg_opts) in buckets_owned.into_iter().zip(part_rebuilt) {
        let segments: Vec<RowTableSegment> = seg_opts
            .into_iter()
            .map(|s| s.expect("every segment rebuilt"))
            .collect();
        final_tables.push(Some(SubTable {
            row_data: RowTable { segments },
            hash_table: pb.hash_table,
            pos_mask: pb.pos_mask,
            is_row_table_empty: pb.is_row_table_empty,
            is_hash_table_empty: pb.is_hash_table_empty,
        }));
    }
    let spilled_partitions = spill_helper
        .map(|h| h.spilled_partitions_snapshot())
        .unwrap_or_default();
    let published = Arc::new(PublishedBuildV2 {
        hash_table: HashTableV2 {
            tables: final_tables,
            partition_number,
        },
        tag_helper,
        spilled_partitions,
    });
    let _ = published_build.set(published);
}

/// Spawns the probe-side fetcher task (Go `HashJoinV2Exec.startProbeFetcher`).
// go: HashJoinV2Exec.startProbeFetcher L2 (S4 non-restore path reusing ProbeSideTupleFetcherBase::fetch_probe_side_chunks with spill check)
#[allow(clippy::too_many_arguments)]
fn start_probe_fetcher(
    ctx: &ExecCtx,
    base: &HashJoinCtxBase,
    mut fetcher: ProbeSideTupleFetcherBase,
    published_build: PublishedBuildSlot,
    can_skip_probe: bool,
    need_scan_row_table: bool,
    should_limit_probe_fetch_size_flag: bool,
    max_chunk_size: usize,
    spill_helper: Option<Arc<HashJoinSpillHelper>>,
    worker_wg: &Arc<WaitGroup>,
    aborts: &TaskAborts,
    share: Option<Arc<FinalDetach>>,
) -> JoinHandle<Owned<(Box<dyn Executor>, bool)>> {
    let ctx2 = ctx.clone();
    let base2 = base.clone();
    let h = run_in(
        ctx,
        worker_wg,
        "hash join v2 probe fetcher",
        OwnedTask::new(
            async move {
                let is_build_empty = move || {
                    published_build
                        .get()
                        .is_none_or(|b| b.hash_table.is_hash_table_empty())
                };
                let check_spill = move || {
                    spill_helper
                        .as_ref()
                        .is_some_and(|h| h.is_spill_triggered())
                };
                let ret =
                    tidb_base::panic_guard::catch_unwind_future(fetcher.fetch_probe_side_chunks(
                        &ctx2,
                        max_chunk_size,
                        &is_build_empty,
                        &check_spill,
                        can_skip_probe,
                        need_scan_row_table,
                        should_limit_probe_fetch_size_flag,
                        &base2,
                    ))
                    .await;
                let panicked = ret.is_err();
                fetcher
                    .handle_probe_side_fetcher_panic(ret.err().map(|(r, _)| r))
                    .await;
                drop(base2);
                (fetcher.probe_side_exec, fetcher.fetch_errored || panicked)
            },
            share,
        ),
    );
    aborts.lock().push(h.abort_handle());
    h
}

/// Spawns `concurrency` Round-0 probe workers (Go `HashJoinV2Exec.startProbeJoinWorkers`).
// go: HashJoinV2Exec.startProbeJoinWorkers L2 (supports both Round-0 run_join_worker and S5 restore_and_probe; forwards restore build errors to join_result_ch so errors are never dropped; workers return ProbeWorkerV2 + ProbeWorkerBase for scan and next restore round)
#[allow(clippy::too_many_arguments)]
fn start_probe_join_workers(
    ctx: &ExecCtx,
    base: &HashJoinCtxBase,
    core: &Arc<HashJoinCtxV2Core>,
    eval_ctx: &EvalContextRef,
    probe_workers: Vec<ProbeWorkerV2>,
    worker_bases: Vec<ProbeWorkerBase>,
    published_build: &PublishedBuildSlot,
    stats: Option<&Arc<HashJoinRuntimeStatsV2>>,
    spill_helper: Option<&Arc<HashJoinSpillHelper>>,
    worker_wg: &Arc<WaitGroup>,
    aborts: &TaskAborts,
    share: &Option<Arc<FinalDetach>>,
) -> Vec<JoinHandle<Owned<ProbeWorkerDone>>> {
    let mut handles = Vec::with_capacity(probe_workers.len());
    for (mut pw, mut wb) in probe_workers.into_iter().zip(worker_bases) {
        let ctx2 = ctx.clone();
        let base2 = base.clone();
        let core2 = Arc::clone(core);
        let eval_ctx2 = Arc::clone(eval_ctx);
        let pub_slot = Arc::clone(published_build);
        let st = stats.cloned();
        let spill2 = spill_helper.cloned();
        let share2 = share.clone();
        let h = run_in(
            ctx,
            worker_wg,
            "hash join v2 probe worker",
            OwnedTask::new(
                async move {
                    let ret = tidb_base::panic_guard::catch_unwind_future(pw.run_join_worker(
                        &mut wb,
                        &ctx2,
                        &core2,
                        &eval_ctx2,
                        &pub_slot,
                        &base2,
                        st.as_deref(),
                        spill2.as_ref(),
                        &share2,
                    ))
                    .await;
                    let has_err = match ret {
                        Ok(err_flag) => err_flag,
                        Err((r, _)) => {
                            ProbeWorkerV2::handle_probe_worker_panic(&base2, Some(r)).await;
                            true
                        }
                    };
                    drop(base2);
                    (pw, wb, has_err)
                },
                share.clone(),
            ),
        );
        aborts.lock().push(h.abort_handle());
        handles.push(h);
    }
    handles
}

/// Awaits the restore build, forwards any restore build error to `join_result_ch`, and spawns
/// `concurrency` restore probe workers reading `restored_probe_disks`.
// go-part: HashJoinV2Exec.startProbeJoinWorkers L2 (inRestore branch; forwards restore build_finished errors to join_result_ch instead of dropping them per Ruling R115 / #1566, fixing Go hash_join_v2.go:821-828)
#[allow(clippy::too_many_arguments)]
async fn start_restore_probe_join_workers(
    ctx: &ExecCtx,
    base: &HashJoinCtxBase,
    core: &Arc<HashJoinCtxV2Core>,
    eval_ctx: &EvalContextRef,
    restored_probe_disks: Vec<Arc<DataInDiskByChunks>>,
    probe_workers: Vec<ProbeWorkerV2>,
    worker_bases: Vec<ProbeWorkerBase>,
    published_build: &PublishedBuildSlot,
    stats: Option<&Arc<HashJoinRuntimeStatsV2>>,
    spill_helper: Option<&Arc<HashJoinSpillHelper>>,
    worker_wg: &Arc<WaitGroup>,
    aborts: &TaskAborts,
    share: &Option<Arc<FinalDetach>>,
) -> ProbeRoundHandles {
    let build_err = {
        let mut rx = base.build_finished.lock().await;
        let mut close_ch = base.close_ch.clone();
        tokio::select! {
            biased;
            _ = close_ch.closed() => None,
            err = rx.recv() => err,
        }
    };
    if let Some(err) = build_err {
        base.finished.store(true, Ordering::SeqCst);
        let _ = base
            .join_result_ch
            .send(HashjoinWorkerResult {
                chk: None,
                err: Some(err),
                src: None,
            })
            .await;
        return ProbeRoundHandles::RestoreAborted(
            probe_workers.into_iter().zip(worker_bases).collect(),
        );
    }
    if base.finished.load(Ordering::SeqCst) || base.close_ch.is_closed() {
        return ProbeRoundHandles::RestoreAborted(
            probe_workers.into_iter().zip(worker_bases).collect(),
        );
    }
    let Some(published_arc) = published_build.get().cloned() else {
        return ProbeRoundHandles::RestoreAborted(
            probe_workers.into_iter().zip(worker_bases).collect(),
        );
    };

    let mut handles = Vec::with_capacity(probe_workers.len());
    for (i, (mut pw, mut wb)) in probe_workers.into_iter().zip(worker_bases).enumerate() {
        let in_disk_opt = restored_probe_disks.get(i).cloned();
        let ctx2 = ctx.clone();
        let base2 = base.clone();
        let core2 = Arc::clone(core);
        let eval_ctx2 = Arc::clone(eval_ctx);
        let pub_arc = Arc::clone(&published_arc);
        let st = stats.cloned();
        let spill2 = spill_helper.cloned();
        let share2 = share.clone();
        let h = run_in(
            ctx,
            worker_wg,
            "hash join v2 restore probe worker",
            OwnedTask::new(
                async move {
                    let has_err = if let Some(in_disk) = in_disk_opt {
                        let ret =
                            tidb_base::panic_guard::catch_unwind_future(pw.restore_and_probe(
                                in_disk,
                                &mut wb,
                                &ctx2,
                                &core2,
                                &eval_ctx2,
                                &pub_arc,
                                &base2,
                                st.as_deref(),
                                spill2.as_ref(),
                                &share2,
                            ))
                            .await;
                        match ret {
                            Ok(err_flag) => err_flag,
                            Err((r, _)) => {
                                ProbeWorkerV2::handle_probe_worker_panic(&base2, Some(r)).await;
                                true
                            }
                        }
                    } else {
                        false
                    };
                    drop(base2);
                    (pw, wb, has_err)
                },
                share.clone(),
            ),
        );
        aborts.lock().push(h.abort_handle());
        handles.push(h);
    }
    ProbeRoundHandles::Restore(handles)
}

/// Starts the probe fetcher (Round 0) and probe workers (Go `HashJoinV2Exec.fetchAndProbeHashTable`).
// go: HashJoinV2Exec.fetchAndProbeHashTable L2 (returns ProbeRoundHandles awaited by wait_join_workers [M-GO, M-WG])
#[allow(clippy::too_many_arguments)]
async fn fetch_and_probe_hash_table(
    ctx: ExecCtx,
    base: HashJoinCtxBase,
    core: Arc<HashJoinCtxV2Core>,
    eval_ctx: EvalContextRef,
    probe_source: ProbeRoundSource,
    probe_workers: Vec<ProbeWorkerV2>,
    worker_bases: Vec<ProbeWorkerBase>,
    published_build: PublishedBuildSlot,
    can_skip_probe: bool,
    need_scan_row_table: bool,
    should_limit_probe_fetch_size_flag: bool,
    max_chunk_size: usize,
    stats: Option<Arc<HashJoinRuntimeStatsV2>>,
    spill_helper: Option<Arc<HashJoinSpillHelper>>,
    worker_wg: Arc<WaitGroup>,
    aborts: TaskAborts,
    share: Option<Arc<FinalDetach>>,
) -> ProbeRoundHandles {
    match probe_source {
        ProbeRoundSource::Fetcher(fetcher) => {
            let probe_fetcher = start_probe_fetcher(
                &ctx,
                &base,
                fetcher,
                Arc::clone(&published_build),
                can_skip_probe,
                need_scan_row_table,
                should_limit_probe_fetch_size_flag,
                max_chunk_size,
                spill_helper.clone(),
                &worker_wg,
                &aborts,
                share.clone(),
            );
            let probe_handles = start_probe_join_workers(
                &ctx,
                &base,
                &core,
                &eval_ctx,
                probe_workers,
                worker_bases,
                &published_build,
                stats.as_ref(),
                spill_helper.as_ref(),
                &worker_wg,
                &aborts,
                &share,
            );
            ProbeRoundHandles::Round0(probe_fetcher, probe_handles)
        }
        ProbeRoundSource::Restore(restored_probe_disks) => {
            start_restore_probe_join_workers(
                &ctx,
                &base,
                &core,
                &eval_ctx,
                restored_probe_disks,
                probe_workers,
                worker_bases,
                &published_build,
                stats.as_ref(),
                spill_helper.as_ref(),
                &worker_wg,
                &aborts,
                &share,
            )
            .await
        }
    }
}

/// Panic handler for outer-build row-table scan workers (Go `HashJoinV2Exec.handleJoinWorkerPanic`).
// go: HashJoinV2Exec.handleJoinWorkerPanic L1 [M-PANIC]
async fn handle_join_worker_panic(
    base: &HashJoinCtxBase,
    r: Option<Box<dyn std::any::Any + Send>>,
) {
    if let Some(r) = r {
        let _ = base
            .join_result_ch
            .send(HashjoinWorkerResult {
                err: Some(get_recover_error(r)),
                ..HashjoinWorkerResult::default()
            })
            .await;
    }
}

/// Awaits build, probe fetcher, and probe workers; aggregates `probe_collision` stats (and resets
/// per-worker counters so subsequent restore rounds do not double-count); and runs parallel
/// unmatched outer-build scans when `need_scan_row_table` is true
/// (Go `HashJoinV2Exec.waitJoinWorkers`).
// go: HashJoinV2Exec.waitJoinWorkers L2 (awaits JoinHandles and runs parallel scanRowTableAfterProbeDone only when build succeeded, no probe worker errored, and executor is not finished; returns ProbeWorkerBase pairs for multi-round restore; Go hash_join_v2.go:873 omits those guards)
#[allow(clippy::too_many_arguments)]
async fn wait_join_workers(
    ctx: ExecCtx,
    base: HashJoinCtxBase,
    core: Arc<HashJoinCtxV2Core>,
    worker_wg: Arc<WaitGroup>,
    build_handle: JoinHandle<Owned<BuildPhaseOutput>>,
    probe_handles: ProbeRoundHandles,
    published_build: PublishedBuildSlot,
    need_scan_row_table: bool,
    stats: Option<Arc<HashJoinRuntimeStatsV2>>,
    aborts: TaskAborts,
    share: Option<Arc<FinalDetach>>,
) -> (
    BuildPhaseOutput,
    Option<Box<dyn Executor>>,
    Vec<Option<(ProbeWorkerV2, ProbeWorkerBase)>>,
    bool,
) {
    let (build_out, build_join_err) = match build_handle.await.map(Owned::into_value) {
        Ok(out) => (out, false),
        Err(_) => ((None, Vec::new(), None), true),
    };
    let build_failed = build_join_err || published_build.get().is_none();

    let (probe_child, mut pairs, any_probe_err) = match probe_handles {
        ProbeRoundHandles::Round0(fetcher_h, worker_hs) => {
            let (probe_child, fetch_err) = match fetcher_h.await.map(Owned::into_value) {
                Ok((child, errored)) => (Some(child), errored),
                Err(_) => (None, true),
            };
            let mut pairs = Vec::with_capacity(worker_hs.len());
            let mut any_err = fetch_err;
            for h in worker_hs {
                match h.await.map(Owned::into_value) {
                    Ok((pw, wb, err_flag)) => {
                        any_err |= err_flag;
                        pairs.push((pw, wb));
                    }
                    Err(_) => {
                        any_err = true;
                    }
                }
            }
            (probe_child, pairs, any_err)
        }
        ProbeRoundHandles::Restore(worker_hs) => {
            let mut pairs = Vec::with_capacity(worker_hs.len());
            let mut any_err = false;
            for h in worker_hs {
                match h.await.map(Owned::into_value) {
                    Ok((pw, wb, err_flag)) => {
                        any_err |= err_flag;
                        pairs.push((pw, wb));
                    }
                    Err(_) => {
                        any_err = true;
                    }
                }
            }
            (None, pairs, any_err)
        }
        ProbeRoundHandles::RestoreAborted(pairs) => (None, pairs, true),
    };
    worker_wg.wait().await;

    if let Some(s) = &stats {
        let mut total_collisions = 0i64;
        for (pw, _) in &mut pairs {
            total_collisions += pw.join_probe.get_probe_collision() as i64;
            pw.join_probe.reset_probe_collision();
        }
        s.probe_collision
            .fetch_add(total_collisions, Ordering::SeqCst);
    } else {
        for (pw, _) in &mut pairs {
            pw.join_probe.reset_probe_collision();
        }
    }

    let mut any_scan_err = false;
    let probe_pairs_out: Vec<Option<(ProbeWorkerV2, ProbeWorkerBase)>> = if need_scan_row_table
        && !build_failed
        && !any_probe_err
        && !base.finished.load(Ordering::SeqCst)
        && let Some(published) = published_build.get()
    {
        let mut scan_handles = Vec::with_capacity(pairs.len());
        for (mut pw, mut wb) in pairs {
            let ctx2 = ctx.clone();
            let base2 = base.clone();
            let core2 = Arc::clone(&core);
            let pub_arc = Arc::clone(published);
            let h = run_in(
                &ctx,
                &worker_wg,
                "hash join v2 scan row table",
                OwnedTask::new(
                    async move {
                        let ret = tidb_base::panic_guard::catch_unwind_future(
                            pw.scan_row_table_after_probe_done(
                                &mut wb, &ctx2, &core2, &pub_arc, &base2,
                            ),
                        )
                        .await;
                        let scan_err = match ret {
                            Ok(err_flag) => err_flag,
                            Err((r, _)) => {
                                handle_join_worker_panic(&base2, Some(r)).await;
                                true
                            }
                        };
                        drop(base2);
                        (pw, wb, scan_err)
                    },
                    share.clone(),
                ),
            );
            aborts.lock().push(h.abort_handle());
            scan_handles.push(h);
        }
        let mut out = Vec::with_capacity(scan_handles.len());
        for h in scan_handles {
            match h.await.map(Owned::into_value) {
                Ok((pw, wb, err_flag)) => {
                    any_scan_err |= err_flag;
                    out.push(Some((pw, wb)));
                }
                Err(_) => {
                    any_scan_err = true;
                    out.push(None);
                }
            }
        }
        worker_wg.wait().await;
        out
    } else {
        pairs.into_iter().map(Some).collect()
    };

    let round_failed = build_failed || any_probe_err || any_scan_err;
    (build_out, probe_child, probe_pairs_out, round_failed)
}

#[async_trait]
impl Executor for HashJoinV2Exec {
    // glue: Go reflect.TypeOf(e).String() for Next tracing span name
    fn go_type_name(&self) -> &'static str {
        "*join.HashJoinV2Exec"
    }

    // glue: M-SELF (Go struct embedding)
    fn base(&self) -> &BaseExecutorV2 {
        &self.base.base
    }

    // glue: M-SELF (Go struct embedding)
    fn base_mut(&mut self) -> &mut BaseExecutorV2 {
        &mut self.base.base
    }

    /// Opens children, constructs `JoinTableMeta` + `HashJoinCtxV2Core` + `ProbeWorkerV2`s,
    /// attaches memory/disk trackers, registers `HashJoinSpillAction` if enabled by builder config,
    /// and prepares runtime stats (Go `HashJoinV2Exec.Open`).
    // go: HashJoinV2Exec.Open L2 (statement trackers from ExecCtx, N2; reads EnableTmpStorageOnOOM directly matching Go hash_join_v2.go:747)
    async fn open(&mut self, ctx: &ExecCtx) -> Result<(), Error> {
        if let Err(err) = self.base.base.open(ctx).await {
            self.close_ch = None;
            self.prepared = false;
            return Err(err);
        }
        self.prepared = false;
        self.in_restore = false;

        let concurrency = self.cfg.concurrency.max(1);
        let (partition_number, partition_mask_offset) = setup_partition_info(concurrency);
        let need_scan_row_table = match self.cfg.join_type {
            JoinType::LeftOuterJoin => !self.cfg.right_as_build_side,
            JoinType::RightOuterJoin => self.cfg.right_as_build_side,
            _ => false,
        };

        let (build_used_other, build_used) = if self.cfg.right_as_build_side {
            (
                self.cfg.r_used_in_other_condition.as_slice(),
                self.cfg.r_used.as_slice(),
            )
        } else {
            (
                self.cfg.l_used_in_other_condition.as_slice(),
                self.cfg.l_used.as_slice(),
            )
        };
        let meta = new_table_meta(
            &self.cfg.build_key_col_idx,
            &self.cfg.build_types,
            &self.cfg.build_key_types,
            &self.cfg.probe_key_types,
            build_used_other,
            Some(build_used),
            need_scan_row_table,
        );
        let core = Arc::new(HashJoinCtxV2Core {
            hash_table_meta: meta,
            join_type: self.cfg.join_type,
            right_as_build_side: self.cfg.right_as_build_side,
            concurrency,
            partition_number,
            partition_mask_offset,
            max_chunk_size: self.cfg.max_chunk_size,
            enable_vectorized_expression: self.cfg.enable_vectorized_expression,
            build_filter: self.cfg.build_filter.clone(),
            probe_filter: self.cfg.probe_filter.clone(),
            other_condition: self.cfg.other_condition.clone(),
            l_used: self.cfg.l_used.clone(),
            r_used: self.cfg.r_used.clone(),
            l_used_in_other_condition: self.cfg.l_used_in_other_condition.clone(),
            r_used_in_other_condition: self.cfg.r_used_in_other_condition.clone(),
        });

        self.probe_workers = (0..concurrency)
            .map(|wid| {
                let probe = new_join_probe(
                    &core,
                    wid,
                    self.cfg.join_type,
                    self.cfg.probe_key_col_idx.clone(),
                    &self.cfg.joined_types,
                    self.cfg.probe_key_types.clone(),
                    self.cfg.right_as_build_side,
                );
                Some(ProbeWorkerV2::new(wid, probe))
            })
            .collect();
        self.core = Some(core);

        let id = self.base.base.meta.id();
        let mem_tracker = match &self.mem_tracker {
            Some(t) => {
                t.reset()?;
                Arc::clone(t)
            }
            None => new_tracker(id, -1),
        };
        if let Some(stmt_tracker) = &ctx.stmt.mem_tracker {
            mem_tracker.attach_to(stmt_tracker)?;
        }
        self.mem_tracker = Some(mem_tracker);

        let disk_tracker = match &self.disk_tracker {
            Some(t) => {
                t.reset()?;
                Arc::clone(t)
            }
            None => new_tracker(id, -1),
        };
        if let Some(stmt_tracker) = &ctx.stmt.disk_tracker {
            disk_tracker.attach_to(stmt_tracker)?;
        }
        self.disk_tracker = Some(disk_tracker);

        if self.final_detach.is_none() {
            self.final_detach = Some(self.new_final_detach());
        }

        self.retire_spill_action();
        if let Some(old_helper) = self.spill_helper.take() {
            old_helper.close();
        }
        let probe_field_types: Vec<FieldType> = self
            .base
            .base
            .meta
            .child_ref(1 - self.cfg.build_side_child)
            .map(|c| {
                c.ret_field_types()
                    .iter()
                    .map(|ft| (**ft).clone())
                    .collect()
            })
            .unwrap_or_default();
        let mem_ref = Arc::clone(self.mem_tracker.as_ref().expect("Open made memTracker"));
        let disk_ref = Arc::clone(self.disk_tracker.as_ref().expect("Open made diskTracker"));
        #[cfg(test)]
        let spill_helper = if let Some(dir) = self.temp_dir_override.clone() {
            HashJoinSpillHelper::new_for_test_in_dir(
                concurrency,
                partition_number,
                &probe_field_types,
                mem_ref,
                disk_ref,
                String::new(),
                dir,
            )
        } else {
            new_hash_join_spill_helper(
                concurrency,
                partition_number,
                &probe_field_types,
                mem_ref,
                disk_ref,
                String::new(),
            )
        };
        #[cfg(not(test))]
        let spill_helper = new_hash_join_spill_helper(
            concurrency,
            partition_number,
            &probe_field_types,
            mem_ref,
            disk_ref,
            String::new(),
        );

        let probe_spill_types = spill_helper.probe_spill_field_types().to_vec();
        for pw in self.probe_workers.iter_mut().flatten() {
            pw.join_probe
                .set_probe_spill_field_types(probe_spill_types.clone());
        }

        self.max_spill_round = 1;
        if EnableTmpStorageOnOOM.load(Ordering::SeqCst) && partition_number > 1 {
            self.init_max_spill_round(partition_number);
            if let Some(sess_tracker) = ctx.session_mem_tracker() {
                let action = new_hash_join_spill_action(Arc::clone(&spill_helper));
                sess_tracker
                    .fallback_old_and_set_new_action(Some(Arc::clone(&action) as ActionRef));
                self.session_mem_tracker = Some(sess_tracker);
                self.spill_action = Some(action);
            }
        }
        self.spill_helper = Some(spill_helper);

        self.worker_wg = Arc::new(WaitGroup::new());
        let (close_ch, _) = new_finish_ch();
        self.close_ch = Some(close_ch);
        self.finished = Arc::new(AtomicBool::new(false));

        // S2 (Go v8.5.8 parity, hash_join_v2.go:758): create stats once and reuse across re-Opens.
        if self.base.base.stats.runtime_stats().is_some() && self.stats.is_none() {
            self.stats = Some(Arc::new(HashJoinRuntimeStatsV2::new(concurrency)));
        }
        self.stmt_runtime_stats_coll = ctx.stmt.runtime_stats_coll.clone();
        Ok(())
    }

    /// Produces the next batch of joined rows (Go `HashJoinV2Exec.Next`).
    // go: HashJoinV2Exec.Next L2 (pipeline startup factored into HashJoinV2Exec::start [M-CH])
    async fn next(&mut self, ctx: &ExecCtx, req: &mut Chunk) -> Result<(), Error> {
        if !self.prepared {
            self.start(ctx)?;
            self.prepared = true;
        }
        let run = self.run.as_mut().expect("start made run state");
        if should_limit_probe_fetch_size(self.cfg.join_type, self.cfg.right_as_build_side) {
            run.required_rows
                .store(req.required_rows() as i64, Ordering::SeqCst);
        }
        req.reset();

        let Some(result) = run.join_result_ch.recv().await else {
            return Ok(());
        };
        if let Some(err) = result.err {
            self.finished.store(true, Ordering::SeqCst);
            return Err(err);
        }
        let mut chk = result.chk.expect("result without error has a chunk");
        req.swap_columns(&mut chk);
        if let Some(src) = result.src {
            let _ = src.send(chk).await;
        }
        Ok(())
    }

    /// Cancels and joins all background tasks, restores children/workers, registers runtime
    /// statistics, and closes children (Go `HashJoinV2Exec.Close`).
    // go: HashJoinV2Exec.Close L2 (awaits orchestrator task and restores children before closing [M-CH, M-WG, M-DEFER])
    async fn close(&mut self) -> Result<(), Error> {
        if let Some(close_ch) = &self.close_ch {
            close_ch.send_replace(true);
        }
        self.finished.store(true, Ordering::SeqCst);
        let mut join_err = None;
        if self.prepared
            && let Some(mut run) = self.run.take()
        {
            tidb_runtime::channel::clear(&mut run.join_result_ch).await;
            run.probe_chk_resource_ch = None;
            let mut tasks = std::mem::take(&mut run.tasks);
            join_err = self.join_tasks(&mut tasks).await;
            drop(run);
        }

        // S2 (Go v8.5.8 parity, hash_join_v2.go:702): register a thin handle wrapping the shared
        // Arc<HashJoinRuntimeStatsV2> (matching Go's pointer registration) so re-Open updates the
        // same instance and a second Close self-merges it (`2*(c1+c2)`).
        let registered = self
            .stats
            .as_ref()
            .map(|s| SharedHashJoinRuntimeStatsV2(Arc::clone(s)));
        self.retire_spill_action();
        self.release_disk();
        if let Some(helper) = self.spill_helper.take() {
            helper.close();
        }
        let closed = self.base.base.close().await;
        if let Some(s) = registered
            && let Some(coll) = &self.stmt_runtime_stats_coll
        {
            coll.register_stats(self.base.base.meta.id() as i64, Box::new(s));
        }
        match join_err {
            Some(err) => Err(err),
            None => closed,
        }
    }
}

impl Drop for HashJoinV2Exec {
    // glue: N3 §3.1/§3.5 & A1 drop-safety guard (aborts live tasks; retires spill action and closes spill files non-blockingly; FinalDetach runs when last owner drops)
    fn drop(&mut self) {
        if let Some(close_ch) = &self.close_ch {
            close_ch.send_replace(true);
        }
        self.finished.store(true, Ordering::SeqCst);
        self.retire_spill_action();
        self.run = None;
        if self.final_detach.is_none() {
            self.final_detach = Some(self.new_final_detach());
        }
        if let Some(helper) = self.spill_helper.take() {
            helper.mark_closed(self.final_detach.clone());
        }
    }
}

#[cfg(test)]
impl HashJoinV2Exec {
    // glue: test accessor
    pub(crate) fn mem_tracker_for_test(&self) -> Option<&Arc<Tracker>> {
        self.mem_tracker.as_ref()
    }

    // glue: test accessor
    pub(crate) fn disk_tracker_for_test(&self) -> Option<&Arc<Tracker>> {
        self.disk_tracker.as_ref()
    }

    // glue: test accessor
    pub(crate) fn spill_helper_for_test(&self) -> Option<Arc<HashJoinSpillHelper>> {
        self.spill_helper.clone()
    }

    // glue: test accessor verifying EnableTmpStorageOnOOM spill_action registration in Open
    pub(crate) fn has_spill_action_for_test(&self) -> bool {
        self.spill_action.is_some()
    }

    // glue: test accessor matching Go HashJoinV2Exec.isAllMemoryClearedForTest
    pub(crate) fn is_all_memory_cleared_for_test(&self) -> bool {
        self.is_memory_cleared_for_test.load(Ordering::SeqCst)
    }
    // glue: test hook isolating spill temp files per test
    pub(crate) fn set_temp_dir_for_test(&mut self, dir: std::path::PathBuf) {
        self.temp_dir_override = Some(dir);
    }

    // glue: test hook for M1 Phase-2 cancellation regression test
    pub(crate) fn set_cancel_before_phase2_for_test(&mut self, cancel: bool) {
        self.cancel_before_phase2_for_test = cancel;
    }

    // glue: test hook for Ruling R115 (#1566) restore-round build error propagation test
    pub(crate) fn set_inject_restore_build_error_for_test(&mut self, inject: bool) {
        self.inject_restore_build_error_for_test = inject;
    }

    // glue: test hook of FinalDetach
    pub(crate) fn last_owner_gone(&self) -> tokio::sync::oneshot::Receiver<()> {
        let (tx, rx) = tokio::sync::oneshot::channel();
        *self.last_owner_gone_tx.lock() = Some(tx);
        rx
    }
}
