//! go-file: pkg/executor/join/hash_join_v1.go
//!
//! `HashJoinCore` of hash join v1 (CLAUDE.md rule 14; spec `specs/D12.6-hash-join/spec.md`
//! §4.2): the synchronous, single-threaded part of the build worker and the probe workers.
//! It holds no channel and spawns nothing; the worker shell (`hash_join_v1.rs`) keeps Go's
//! goroutines and channels and calls it.
//!
//! - Build: one chunk of `BuildHashTableForList`'s loop (the hash row container insert and,
//!   with `UseOuterToBuild`, the outer filter and the matched-status bitmap).
//! - Probe: `join2Chunk`, `join2ChunkForOuterHashJoin`, the two
//!   `joinMatchedProbeSideRow2Chunk*` and `handleUnmatchedRowsFromHashTable`'s scan, as
//!   resumable state machines. Where Go sends a full result chunk in the middle of a probe
//!   (`sendingResultAndCheckSignal`), the core returns [`ProbeStep::Full`] with its cursor
//!   saved; the shell sends the chunk, takes a new one, checks the kill signal and calls the
//!   same function again, which continues from the cursor. The matched rows of the current
//!   probe row are kept as `RowPtr`s and the `Iterator4Slice` is rebuilt over the rest when it
//!   resumes (L2).
//! - The build side (the hash row container and `outerMatchedStatus`) is owned by the build
//!   task and published, read-only, to the probe workers after the build (spec §4.4); each
//!   probe worker takes its shallow copy when it first needs it.

use std::sync::atomic::Ordering;
use std::sync::{Arc, OnceLock};

use parking_lot::Mutex;
use tidb_base::Error;
use tidb_base::bitmap::{ConcurrentBitmap, new_concurrent_bitmap};
use tidb_chunk::chunk::{self, Chunk};
use tidb_chunk::iterator::{Iterator, new_iterator4_slice};
use tidb_chunk::list::{List, RowPtr};
use tidb_chunk::row::{Row, RowHandle};
use tidb_chunk::row_container::SpillDiskAction;
use tidb_codec::codec;
use tidb_execdetails::execdetails::{
    RuntimeStats, RuntimeStatsWithConcurrencyInfo, TpJoinRuntimeStats,
};
use tidb_expression::ExprRef;
use tidb_expression::chunk_executor::vectorized_filter;
use tidb_expression::eval::RpnState;
use tidb_expression::expression::EvalState;
use tidb_memory::sqlkiller::SqlKiller;
use tidb_memory::tracker::Tracker;
use tidb_parser::types::FieldType;
use tidb_planner::logicalop::logical_join::JoinType;
use tidb_runtime::BlockingPool;
use tidb_sessionctx::variable::tidb_vars::EnableTmpStorageOnOOM;
use tidb_types::context::Context as TypeContext;

use super::hash_join_base::{HashStatistic, HashStatisticValues};
use super::hash_table_v1::{HashContext, HashRowContainer};
use super::joiner::{Joiner, JoinerCtx, NAAJType, OuterRowStatusFlag};
use crate::internal::exec::executor::Executor;

/// HashJoinCtxV1 is the context used in hash join
///
/// The part of Go's `HashJoinCtxV1` (and of the embedded `hashJoinCtxBase`) that does not
/// change during the execution, shared by the tasks (`Arc`). The channels, the trackers
/// and the flags are in the shell; `RowContainer` and `outerMatchedStatus` are the
/// published [`BuildSide`].
#[derive(Debug)]
pub struct HashJoinCtxV1 {
    /// What the joins read from the session (N2).
    pub sess_ctx: JoinerCtx,
    /// Concurrency is the number of partition, build and join workers.
    pub concurrency: usize,
    pub is_null_eq: Vec<bool>,
    pub join_type: JoinType,
    pub is_null_aware: bool,
    pub use_outer_to_build: bool,
    pub is_outer_join: bool,
    pub probe_types: Vec<FieldType>,
    pub build_types: Vec<FieldType>,
    pub outer_filter: Vec<ExprRef>,
}

/// The build side published by the build task (Go's `RowContainer` and
/// `outerMatchedStatus`, module doc).
#[derive(Debug)]
pub struct BuildSide {
    pub row_container: HashRowContainer,
    pub outer_matched_status: Vec<ConcurrentBitmap>,
}

/// Where the build task publishes the build side: set once, when the build ends.
pub type BuildSideSlot = Arc<OnceLock<BuildSide>>;

/// What a resumable probe function returns.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ProbeStep {
    /// The input is done (Go returns `ok`).
    Done,
    /// The result chunk is full: Go calls `sendingResultAndCheckSignal` here. Call again
    /// with a new result chunk to continue.
    Full,
}

/// BuildWorkerV1 is the build side worker in hash join
///
/// The core state of Go's `BuildWorkerV1`; `BuildSideExec` is in the shell's task.
#[derive(Debug, Default)]
pub struct BuildWorkerV1 {
    pub build_key_col_idx: Vec<usize>,
    pub build_na_key_col_idx: Vec<usize>,
    selected: Vec<bool>,
    pub(crate) eval_state: EvalState,
    rpn: RpnState,
}

impl BuildWorkerV1 {
    /// A build worker for the key columns (Go: the builder sets the fields).
    // glue: Go struct literal BuildWorkerV1{...}
    pub fn new(build_key_col_idx: Vec<usize>, build_na_key_col_idx: Vec<usize>) -> BuildWorkerV1 {
        BuildWorkerV1 {
            build_key_col_idx,
            build_na_key_col_idx,
            ..BuildWorkerV1::default()
        }
    }

    /// The trackers of the hash row container, before the loop. Registers `ActionSpill` on
    /// `session_mem_tracker` when `tidb_enable_tmp_storage_on_oom` is enabled (`D01.10` SP8).
    // go-part: BuildWorkerV1.BuildHashTableForList L1 (the tracker and spill action setup before the loop)
    pub fn prepare_row_container(
        &self,
        row_container: &HashRowContainer,
        mem_tracker: &Arc<Tracker>,
        disk_tracker: &Arc<Tracker>,
        session_mem_tracker: Option<&Arc<Tracker>>,
    ) -> Result<Option<Arc<SpillDiskAction>>, Error> {
        row_container.get_mem_tracker().attach_to(mem_tracker)?;
        row_container
            .get_mem_tracker()
            .set_label(tidb_memory::tracker::LabelForBuildSideResult)?;
        row_container.get_disk_tracker().attach_to(disk_tracker)?;
        row_container
            .get_disk_tracker()
            .set_label(tidb_memory::tracker::LabelForBuildSideResult)?;
        if EnableTmpStorageOnOOM.load(Ordering::SeqCst)
            && let Some(sess) = session_mem_tracker
        {
            let action = row_container.action_spill();
            let action_ref: Arc<dyn tidb_memory::action::ActionOnExceed> =
                Arc::clone(&action) as Arc<dyn tidb_memory::action::ActionOnExceed>;
            sess.fallback_old_and_set_new_action(Some(action_ref));
            return Ok(Some(action));
        }
        Ok(None)
    }

    /// Async variant of [`Self::build_hash_table_for_chunk`] offloading `RowContainer` disk
    /// writes and write-phase spill onto `BlockingPool` (`D01.10` SP8).
    // glue: D01.10 SP8 async build loop body offloading RowContainer spill to BlockingPool
    pub async fn build_hash_table_for_chunk_async(
        &mut self,
        ctx: &HashJoinCtxV1,
        row_container: &mut HashRowContainer,
        outer_matched_status: &mut Vec<ConcurrentBitmap>,
        mem_tracker: &Arc<Tracker>,
        mut chk: Chunk,
        pool: Option<&BlockingPool>,
    ) -> Result<(), Error> {
        if !ctx.use_outer_to_build {
            row_container
                .put_chunk_async(chk, &ctx.is_null_eq, pool)
                .await?;
        } else {
            let bit_map = new_concurrent_bitmap(chk.num_rows());
            let bytes = bit_map.bytes_consumed();
            outer_matched_status.push(bit_map);
            mem_tracker.consume(bytes)?;
            if ctx.outer_filter.is_empty() {
                row_container
                    .put_chunk_async(chk, &ctx.is_null_eq, pool)
                    .await?;
            } else {
                self.selected = vectorized_filter(
                    &*ctx.sess_ctx.eval_ctx,
                    &self.eval_state,
                    &mut self.rpn,
                    ctx.sess_ctx.enable_vectorized_expression,
                    &ctx.outer_filter,
                    &mut chk,
                    std::mem::take(&mut self.selected),
                )?;
                row_container
                    .put_chunk_selected_async(chk, Some(&self.selected), &ctx.is_null_eq, pool)
                    .await?;
            }
        }
        Ok(())
    }

    /// One chunk of the build loop: the chunk goes into the hash row container; with
    /// `UseOuterToBuild` a matched-status bitmap is made for it and the outer filter decides
    /// which rows go into the hash table.
    // go-part: BuildWorkerV1.BuildHashTableForList L1 (the loop body)
    pub fn build_hash_table_for_chunk(
        &mut self,
        ctx: &HashJoinCtxV1,
        row_container: &mut HashRowContainer,
        outer_matched_status: &mut Vec<ConcurrentBitmap>,
        mem_tracker: &Arc<Tracker>,
        mut chk: Chunk,
    ) -> Result<(), Error> {
        if !ctx.use_outer_to_build {
            row_container.put_chunk(chk, &ctx.is_null_eq)?;
        } else {
            let bit_map = new_concurrent_bitmap(chk.num_rows());
            let bytes = bit_map.bytes_consumed();
            outer_matched_status.push(bit_map);
            mem_tracker.consume(bytes)?;
            if ctx.outer_filter.is_empty() {
                row_container.put_chunk(chk, &ctx.is_null_eq)?;
            } else {
                self.selected = vectorized_filter(
                    &*ctx.sess_ctx.eval_ctx,
                    &self.eval_state,
                    &mut self.rpn,
                    ctx.sess_ctx.enable_vectorized_expression,
                    &ctx.outer_filter,
                    &mut chk,
                    std::mem::take(&mut self.selected),
                )?;
                row_container.put_chunk_selected(chk, Some(&self.selected), &ctx.is_null_eq)?;
            }
        }
        Ok(())
    }
}

/// The position of a resumable probe (module doc).
#[derive(Debug, Default)]
enum ProbePhase {
    /// The current probe row is not started.
    #[default]
    Start,
    /// The current probe row's matched rows are being joined: `ptrs[pos..]` are left.
    InMatch {
        ptrs: Vec<RowPtr>,
        pos: usize,
        has_match: bool,
        has_null: bool,
    },
    /// The current probe row is joined; Go's `IsFull` check after it is next.
    AfterRow,
}

#[derive(Debug, Default)]
struct ProbeCursor {
    /// The probe chunk has been filtered and hashed.
    prepared: bool,
    row: usize,
    phase: ProbePhase,
}

/// ProbeWorkerV1 is the probe side worker in hash join
///
/// The core state of Go's `ProbeWorkerV1`; its channels are in the shell's task.
pub struct ProbeWorkerV1 {
    pub worker_id: usize,
    pub probe_key_col_idx: Vec<usize>,
    pub probe_na_key_col_idx: Vec<usize>,
    /// We build individual joiner for each join worker when use chunk-based
    /// execution, to avoid the concurrency of joiner.chk and joiner.selected.
    pub joiner: Box<dyn Joiner>,
    /// We pre-alloc and reuse the Rows and RowPtrs for each probe goroutine, to avoid
    /// allocation frequently.
    build_side_rows: Vec<RowHandle>,
    build_side_row_ptrs: Vec<RowPtr>,
    /// Reusable scratch buffer for hash-bucket `RowPtr` traversal (avoids per-row allocation).
    inner_ptrs_buf: Vec<RowPtr>,
    outer_match_status: Vec<OuterRowStatusFlag>,
    /// Reusable scratch buffers for NAAJ null-bucket and all-matched-rows filtering.
    need_check_build_col_pos: Vec<usize>,
    need_check_probe_col_pos: Vec<usize>,
    need_check_build_types: Vec<FieldType>,
    need_check_probe_types: Vec<FieldType>,

    /// The published build side and this worker's shallow copy of its row container.
    build_side: Option<BuildSideSlot>,
    row_container_for_probe: Option<HashRowContainer>,
    /// The probe side's hash context (`runJoinWorker`'s `hCtx`).
    h_ctx: HashContext,
    selected: Vec<bool>,
    pub(crate) eval_state: EvalState,
    rpn: RpnState,
    cursor: ProbeCursor,
    /// `handleUnmatchedRowsFromHashTable`'s position: chunk and row.
    unmatched_cursor: Option<(usize, usize)>,
}

impl std::fmt::Debug for ProbeWorkerV1 {
    // glue: Debug
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ProbeWorkerV1")
            .field("worker_id", &self.worker_id)
            .field("probe_key_col_idx", &self.probe_key_col_idx)
            .finish()
    }
}

/// `chk.GetRow(i)` of a row container's chunk as an owned [`RowHandle`].
// glue: hashRowContainer.GetRow with the container's error
fn container_row(rc: &HashRowContainer, ptr: RowPtr) -> Result<RowHandle, Error> {
    rc.get_row(ptr)
}

impl ProbeWorkerV1 {
    /// A probe worker (Go: the builder sets the fields).
    // glue: Go struct literal ProbeWorkerV1{...}
    pub fn new(
        worker_id: usize,
        probe_key_col_idx: Vec<usize>,
        probe_na_key_col_idx: Vec<usize>,
        joiner: Box<dyn Joiner>,
    ) -> ProbeWorkerV1 {
        ProbeWorkerV1 {
            worker_id,
            probe_key_col_idx,
            probe_na_key_col_idx,
            joiner,
            build_side_rows: Vec::new(),
            build_side_row_ptrs: Vec::new(),
            inner_ptrs_buf: Vec::new(),
            outer_match_status: Vec::new(),
            need_check_build_col_pos: Vec::new(),
            need_check_probe_col_pos: Vec::new(),
            need_check_build_types: Vec::new(),
            need_check_probe_types: Vec::new(),
            build_side: None,
            row_container_for_probe: None,
            h_ctx: HashContext::default(),
            selected: Vec::with_capacity(chunk::InitialCapacity),
            eval_state: EvalState::new(),
            rpn: RpnState::default(),
            cursor: ProbeCursor::default(),
            unmatched_cursor: None,
        }
    }

    /// Updates the correlated-column evaluation state for this probe worker and its joiner (N4 §3.4).
    // glue: N4 §3.4 correlated evaluation state propagation into HashJoinV1 ProbeWorker
    pub fn set_eval_state(&mut self, st: EvalState) {
        self.joiner.set_eval_state(st.clone());
        self.eval_state = st;
    }

    /// The start of `runJoinWorker` and of a new execution: the build side slot this
    /// worker reads, the probe side's hash context, no probe in progress.
    // glue: the setup of runJoinWorker's locals (hCtx) and of rowContainerForProbe (Next)
    pub fn begin(&mut self, ctx: &HashJoinCtxV1, build_side: BuildSideSlot) {
        self.build_side = Some(build_side);
        self.row_container_for_probe = None;
        self.h_ctx = HashContext {
            all_types: ctx.probe_types.clone(),
            key_col_idx: self.probe_key_col_idx.clone(),
            na_key_col_idx: self.probe_na_key_col_idx.clone(),
            ..HashContext::default()
        };
        self.cursor = ProbeCursor::default();
        self.unmatched_cursor = None;
    }

    /// The buffers `Close` resets (`buildSideRows = nil` and so on).
    // go-part: HashJoinV1Exec.Close L1 (the reset of each probe worker's buffers)
    pub fn reset_buffers(&mut self) {
        self.build_side_rows = Vec::new();
        self.build_side_row_ptrs = Vec::new();
        self.inner_ptrs_buf = Vec::new();
        self.release_build_side();
    }

    /// Returns whether the build-side `RowContainer` has already spilled to disk (used by the
    /// shell to offload spilled probe / unmatched-row disk reads onto `BlockingPool`, `D01.10` SP8).
    // glue: D01.10 SP8 check whether build side is spilled for NoSteal BlockingPool offload
    pub fn is_build_spilled(&self) -> bool {
        if let Some(rc) = &self.row_container_for_probe {
            return rc.already_spilled_safe_for_test();
        }
        self.build_side
            .as_ref()
            .and_then(|s| s.get())
            .is_some_and(|b| b.row_container.already_spilled_safe_for_test())
    }

    /// Drops this worker's references to the published build side (its slot and its
    /// shallow copy), so that `Close` owns the row container it closes.
    // glue: Go's GC keeps the shared row container alive; Rust closes it only when the
    // workers' references are gone (spec §4.5)
    pub fn release_build_side(&mut self) {
        self.build_side = None;
        self.row_container_for_probe = None;
    }

    /// Takes this worker's shallow copy of the published row container (Go makes the copies
    /// in `Next` before the build; spec §4.4).
    // glue: rowContainerForProbe of Next, taken after the build (spec §4.4)
    fn ensure_row_container(&mut self) -> Result<(), Error> {
        if self.row_container_for_probe.is_none() {
            let side = self
                .build_side
                .as_ref()
                .and_then(|s| s.get())
                .ok_or_else(|| Error::plain("internal error: hash join probe before the build"))?;
            self.row_container_for_probe = Some(side.row_container.shallow_copy());
        }
        Ok(())
    }

    /// Drops the probe in progress (the shell stops after an error or a close).
    // glue: the core's cursor (module doc)
    pub fn abandon_probe(&mut self) {
        self.cursor = ProbeCursor::default();
    }

    /// The join of one probe chunk when the hash table is built on the inner side.
    ///
    /// Resumable (module doc): returns `Full` where Go sends the result, `Done` when the
    /// chunk is joined.
    // go: ProbeWorkerV1.join2Chunk L2 (resumable: returns Full where Go calls sendingResultAndCheckSignal, module doc; failpoint killedInJoin2Chunk not ported)
    pub fn join2_chunk(
        &mut self,
        ctx: &HashJoinCtxV1,
        type_ctx: &TypeContext,
        killer: &SqlKiller,
        probe_side_chk: &mut Chunk,
        chk: &mut Chunk,
    ) -> Result<ProbeStep, Error> {
        if !self.cursor.prepared {
            self.ensure_row_container()?;
            self.selected = vectorized_filter(
                &*ctx.sess_ctx.eval_ctx,
                &self.eval_state,
                &mut self.rpn,
                ctx.sess_ctx.enable_vectorized_expression,
                &ctx.outer_filter,
                probe_side_chk,
                std::mem::take(&mut self.selected),
            )?;

            let num_rows = probe_side_chk.num_rows();
            let h_ctx = &mut self.h_ctx;
            h_ctx.init_hash(num_rows);
            // By now, path 1 and 2 won't be conducted at the same time.
            // 1: write the row data of join key to hashVals. (normal EQ key should ignore the null values.) null-EQ for Except statement is an exception.
            for key_idx in 0..h_ctx.key_col_idx.len() {
                let i = h_ctx.key_col_idx[key_idx];
                let ignore_null = ctx.is_null_eq.len() > key_idx && ctx.is_null_eq[key_idx];
                codec::hash_chunk_selected(
                    type_ctx,
                    &mut h_ctx.hash_vals,
                    probe_side_chk,
                    &h_ctx.all_types[key_idx],
                    i,
                    &mut h_ctx.buf,
                    &mut h_ctx.has_null,
                    Some(&self.selected),
                    ignore_null,
                )?;
            }
            // 2: write the row data of NA join key to hashVals. (NA EQ key should collect all rows including null value, store null value in a special position)
            for key_idx in 0..h_ctx.na_key_col_idx.len() {
                let i = h_ctx.na_key_col_idx[key_idx];
                // NAAJ won't ignore any null values, but collect them up to probe.
                codec::hash_chunk_selected(
                    type_ctx,
                    &mut h_ctx.hash_vals,
                    probe_side_chk,
                    &h_ctx.all_types[key_idx],
                    i,
                    &mut h_ctx.buf,
                    &mut h_ctx.has_null,
                    Some(&self.selected),
                    false,
                )?;
                // after fetch one NA column, collect the null value to null bitmap for every row. (use hasNull flag to accelerate)
                // eg: if a NA Join cols is (a, b, c), for every probe row here we maintained a 3-bit map to mark which column is null for them.
                for (row_idx, has_null) in h_ctx.has_null.iter_mut().enumerate().take(num_rows) {
                    if *has_null {
                        h_ctx.na_col_null_bit_map[row_idx].unsafe_set(key_idx as isize);
                        // clean and try fetch next NA join col.
                        *has_null = false;
                        h_ctx.na_has_null[row_idx] = true;
                    }
                }
            }

            killer.handle_signal()?;
            self.cursor = ProbeCursor {
                prepared: true,
                row: 0,
                phase: ProbePhase::Start,
            };
        }

        let mem_snapshot = self
            .row_container_for_probe
            .as_ref()
            .expect("join2Chunk took the row container")
            .try_snapshot_in_memory()?;
        let mut in_mem_rows: Vec<Row<'_>> = Vec::new();

        let is_naaj = !self.h_ctx.na_key_col_idx.is_empty();
        while self.cursor.row < self.selected.len() {
            let i = self.cursor.row;
            if is_naaj {
                if matches!(self.cursor.phase, ProbePhase::Start) {
                    if !self.selected[i] {
                        // since this is the case of using inner to build, so for an outer row unselected, we should fill the result when it's outer join.
                        self.joiner
                            .on_miss_match(false, probe_side_chk.get_row(i), chk);
                    } else if self.h_ctx.na_has_null[i] {
                        // probe join connecting column has null value in it: probe null bucket and all hash buckets.
                        let probe_row = probe_side_chk.get_row(i);
                        let probe_null_bits = self.h_ctx.na_col_null_bit_map[i].clone_bitmap();
                        self.join_naaj_match_probe_side_row2_chunk(
                            ctx,
                            0,
                            Some(&probe_null_bits),
                            probe_row,
                            chk,
                            mem_snapshot.as_deref(),
                            &mut in_mem_rows,
                        )?;
                    } else {
                        // probe join connecting column has no null values: probe same-key bucket and null bucket in join-type priority order.
                        let probe_key = self.h_ctx.hash_vals[i].sum64();
                        let probe_row = probe_side_chk.get_row(i);
                        self.join_naaj_match_probe_side_row2_chunk(
                            ctx,
                            probe_key,
                            None,
                            probe_row,
                            chk,
                            mem_snapshot.as_deref(),
                            &mut in_mem_rows,
                        )?;
                    }
                    self.cursor.phase = ProbePhase::AfterRow;
                }
            } else {
                if matches!(self.cursor.phase, ProbePhase::Start) {
                    // since this is the case of using inner to build, so for an outer row unselected, we should fill the result when it's outer join.
                    if !self.selected[i] || self.h_ctx.has_null[i] {
                        // process unmatched probe side rows
                        self.joiner
                            .on_miss_match(false, probe_side_chk.get_row(i), chk);
                        self.cursor.phase = ProbePhase::AfterRow;
                    }
                }
                if !matches!(self.cursor.phase, ProbePhase::AfterRow) {
                    // process matched probe side rows
                    let probe_key = self.h_ctx.hash_vals[i].sum64();
                    let probe_row = probe_side_chk.get_row(i);
                    if self.join_matched_probe_side_row2_chunk(
                        probe_key,
                        probe_row,
                        chk,
                        mem_snapshot.as_deref(),
                        &mut in_mem_rows,
                    )? == ProbeStep::Full
                    {
                        return Ok(ProbeStep::Full);
                    }
                    self.cursor.phase = ProbePhase::AfterRow;
                }
            }
            self.cursor.row += 1;
            self.cursor.phase = ProbePhase::Start;
            if chk.is_full() {
                return Ok(ProbeStep::Full);
            }
        }
        self.cursor = ProbeCursor::default();
        Ok(ProbeStep::Done)
    }

    /// Matching priority dispatch for NA-AntiSemiJoin and NA-AntiLeftOuterSemiJoin.
    #[allow(clippy::too_many_arguments)]
    // go: ProbeWorkerV1.joinNAAJMatchProbeSideRow2Chunk L2 (emits at most 1 row per probe row; caller handles chunk-full sending)
    fn join_naaj_match_probe_side_row2_chunk<'a>(
        &mut self,
        ctx: &HashJoinCtxV1,
        probe_key: u64,
        probe_key_null_bits: Option<&ConcurrentBitmap>,
        probe_side_row: Row<'a>,
        chk: &mut Chunk,
        mem_snapshot: Option<&'a List>,
        in_mem_rows: &mut Vec<Row<'a>>,
    ) -> Result<(), Error> {
        let na_anti_semi_join = ctx.join_type == JoinType::AntiSemiJoin && ctx.is_null_aware;
        let na_anti_left_outer_semi_join =
            ctx.join_type == JoinType::AntiLeftOuterSemiJoin && ctx.is_null_aware;
        if na_anti_semi_join {
            return self.join_naasj_match_probe_side_row2_chunk(
                probe_key,
                probe_key_null_bits,
                probe_side_row,
                chk,
                mem_snapshot,
                in_mem_rows,
            );
        }
        if na_anti_left_outer_semi_join {
            return self.join_naalosj_match_probe_side_row2_chunk(
                probe_key,
                probe_key_null_bits,
                probe_side_row,
                chk,
                mem_snapshot,
                in_mem_rows,
            );
        }
        Err(Error::plain(
            "internal error: invalid join type for null-aware anti join",
        ))
    }

    /// Matching logic for NA-AntiSemiJoin (`x NOT IN (SELECT ...)` in `WHERE`).
    // go: ProbeWorkerV1.joinNAASJMatchProbeSideRow2Chunk L2 (NullAwareAntiSemiJoiner never emits on match and emits at most 1 row via OnMissMatch, so chk cannot fill mid-row)
    fn join_naasj_match_probe_side_row2_chunk<'a>(
        &mut self,
        probe_key: u64,
        probe_key_null_bits: Option<&ConcurrentBitmap>,
        probe_side_row: Row<'a>,
        chk: &mut Chunk,
        mem_snapshot: Option<&'a List>,
        in_mem_rows: &mut Vec<Row<'a>>,
    ) -> Result<(), Error> {
        let ProbeWorkerV1 {
            joiner,
            build_side_rows,
            inner_ptrs_buf,
            need_check_build_col_pos,
            need_check_probe_col_pos,
            need_check_build_types,
            need_check_probe_types,
            row_container_for_probe,
            h_ctx,
            ..
        } = self;
        let rc = row_container_for_probe
            .as_ref()
            .expect("join2Chunk took the row container");

        if let Some(list) = mem_snapshot {
            if probe_key_null_bits.is_none() {
                rc.get_null_bucket_rows_in_memory(
                    list,
                    h_ctx,
                    probe_side_row,
                    None,
                    in_mem_rows,
                    need_check_build_col_pos,
                    need_check_probe_col_pos,
                    need_check_build_types,
                    need_check_probe_types,
                )?;
                if !in_mem_rows.is_empty() {
                    let mut iter = new_iterator4_slice(std::mem::take(in_mem_rows));
                    iter.begin();
                    let mut hit = false;
                    while iter.current() != iter.end() {
                        let (matched, _) =
                            joiner.try_to_match_inners(probe_side_row, &mut iter, chk)?;
                        if matched {
                            hit = true;
                            break;
                        }
                    }
                    *in_mem_rows = iter.into_rows();
                    in_mem_rows.clear();
                    if hit {
                        return Ok(());
                    }
                }

                rc.get_matched_rows_in_memory(
                    list,
                    probe_key,
                    probe_side_row,
                    h_ctx,
                    in_mem_rows,
                    inner_ptrs_buf,
                )?;
                if in_mem_rows.is_empty() {
                    joiner.on_miss_match(false, probe_side_row, chk);
                    return Ok(());
                }
                let mut iter = new_iterator4_slice(std::mem::take(in_mem_rows));
                iter.begin();
                let mut hit = false;
                while iter.current() != iter.end() {
                    let (matched, _) =
                        joiner.try_to_match_inners(probe_side_row, &mut iter, chk)?;
                    if matched {
                        hit = true;
                        break;
                    }
                }
                *in_mem_rows = iter.into_rows();
                in_mem_rows.clear();
                if hit {
                    return Ok(());
                }
                joiner.on_miss_match(false, probe_side_row, chk);
                return Ok(());
            }

            rc.get_null_bucket_rows_in_memory(
                list,
                h_ctx,
                probe_side_row,
                probe_key_null_bits,
                in_mem_rows,
                need_check_build_col_pos,
                need_check_probe_col_pos,
                need_check_build_types,
                need_check_probe_types,
            )?;
            if !in_mem_rows.is_empty() {
                let mut iter = new_iterator4_slice(std::mem::take(in_mem_rows));
                iter.begin();
                let mut hit = false;
                while iter.current() != iter.end() {
                    let (matched, _) =
                        joiner.try_to_match_inners(probe_side_row, &mut iter, chk)?;
                    if matched {
                        hit = true;
                        break;
                    }
                }
                *in_mem_rows = iter.into_rows();
                in_mem_rows.clear();
                if hit {
                    return Ok(());
                }
            }

            rc.get_all_matched_rows_in_memory(
                list,
                h_ctx,
                probe_side_row,
                probe_key_null_bits,
                in_mem_rows,
                inner_ptrs_buf,
                need_check_build_col_pos,
                need_check_probe_col_pos,
                need_check_build_types,
                need_check_probe_types,
            )?;
            if in_mem_rows.is_empty() {
                joiner.on_miss_match(false, probe_side_row, chk);
                return Ok(());
            }
            let mut iter = new_iterator4_slice(std::mem::take(in_mem_rows));
            iter.begin();
            let mut hit = false;
            while iter.current() != iter.end() {
                let (matched, _) = joiner.try_to_match_inners(probe_side_row, &mut iter, chk)?;
                if matched {
                    hit = true;
                    break;
                }
            }
            *in_mem_rows = iter.into_rows();
            in_mem_rows.clear();
            if hit {
                return Ok(());
            }
            joiner.on_miss_match(false, probe_side_row, chk);
            return Ok(());
        }

        if probe_key_null_bits.is_none() {
            // step 1: match null bucket first (any valid rhs null rejects lhs row immediately).
            let mut rows = rc.get_null_bucket_rows(
                h_ctx,
                probe_side_row,
                None,
                std::mem::take(build_side_rows),
                need_check_build_col_pos,
                need_check_probe_col_pos,
                need_check_build_types,
                need_check_probe_types,
            )?;
            if !rows.is_empty() {
                let mut iter = new_iterator4_slice(rows.iter().map(RowHandle::row).collect());
                iter.begin();
                while iter.current() != iter.end() {
                    let (matched, _) =
                        joiner.try_to_match_inners(probe_side_row, &mut iter, chk)?;
                    if matched {
                        rows.clear();
                        *build_side_rows = rows;
                        return Ok(());
                    }
                }
            }
            rows.clear();
            *build_side_rows = rows;

            // step 2: match same-key bucket.
            let mut rows = rc.get_matched_rows(
                probe_key,
                probe_side_row,
                h_ctx,
                std::mem::take(build_side_rows),
            )?;
            if rows.is_empty() {
                *build_side_rows = rows;
                joiner.on_miss_match(false, probe_side_row, chk);
                return Ok(());
            }
            let mut iter = new_iterator4_slice(rows.iter().map(RowHandle::row).collect());
            iter.begin();
            while iter.current() != iter.end() {
                let (matched, _) = joiner.try_to_match_inners(probe_side_row, &mut iter, chk)?;
                if matched {
                    rows.clear();
                    *build_side_rows = rows;
                    return Ok(());
                }
            }
            rows.clear();
            *build_side_rows = rows;

            // step 3: no valid match in either null bucket or same-key bucket -> accept lhs row.
            joiner.on_miss_match(false, probe_side_row, chk);
            return Ok(());
        }

        // Left side has null: accept lhs row iff the right side has no valid matching rows at all.
        // step 1: match null bucket first.
        let mut rows = rc.get_null_bucket_rows(
            h_ctx,
            probe_side_row,
            probe_key_null_bits,
            std::mem::take(build_side_rows),
            need_check_build_col_pos,
            need_check_probe_col_pos,
            need_check_build_types,
            need_check_probe_types,
        )?;
        if !rows.is_empty() {
            let mut iter = new_iterator4_slice(rows.iter().map(RowHandle::row).collect());
            iter.begin();
            while iter.current() != iter.end() {
                let (matched, _) = joiner.try_to_match_inners(probe_side_row, &mut iter, chk)?;
                if matched {
                    rows.clear();
                    *build_side_rows = rows;
                    return Ok(());
                }
            }
        }
        rows.clear();
        *build_side_rows = rows;

        // step 2: match all hash table bucket rows (filtered by non-null probe positions).
        let mut rows = rc.get_all_matched_rows(
            h_ctx,
            probe_side_row,
            probe_key_null_bits,
            std::mem::take(build_side_rows),
            need_check_build_col_pos,
            need_check_probe_col_pos,
            need_check_build_types,
            need_check_probe_types,
        )?;
        if rows.is_empty() {
            *build_side_rows = rows;
            joiner.on_miss_match(false, probe_side_row, chk);
            return Ok(());
        }
        let mut iter = new_iterator4_slice(rows.iter().map(RowHandle::row).collect());
        iter.begin();
        while iter.current() != iter.end() {
            let (matched, _) = joiner.try_to_match_inners(probe_side_row, &mut iter, chk)?;
            if matched {
                rows.clear();
                *build_side_rows = rows;
                return Ok(());
            }
        }
        rows.clear();
        *build_side_rows = rows;

        // step 3: no valid inner row passed other conditions -> empty set -> accept lhs row.
        joiner.on_miss_match(false, probe_side_row, chk);
        Ok(())
    }

    /// Matching logic for NA-AntiLeftOuterSemiJoin (`x NOT IN (SELECT ...)` as scalar expression).
    // go: ProbeWorkerV1.joinNAALOSJMatchProbeSideRow2Chunk L2 (NullAwareAntiLeftOuterSemiJoiner emits at most 1 row per probe row, so chk cannot fill mid-row)
    fn join_naalosj_match_probe_side_row2_chunk<'a>(
        &mut self,
        probe_key: u64,
        probe_key_null_bits: Option<&ConcurrentBitmap>,
        probe_side_row: Row<'a>,
        chk: &mut Chunk,
        mem_snapshot: Option<&'a List>,
        in_mem_rows: &mut Vec<Row<'a>>,
    ) -> Result<(), Error> {
        let ProbeWorkerV1 {
            joiner,
            build_side_rows,
            inner_ptrs_buf,
            need_check_build_col_pos,
            need_check_probe_col_pos,
            need_check_build_types,
            need_check_probe_types,
            row_container_for_probe,
            h_ctx,
            ..
        } = self;
        let rc = row_container_for_probe
            .as_ref()
            .expect("join2Chunk took the row container");

        if let Some(list) = mem_snapshot {
            if probe_key_null_bits.is_none() {
                rc.get_matched_rows_in_memory(
                    list,
                    probe_key,
                    probe_side_row,
                    h_ctx,
                    in_mem_rows,
                    inner_ptrs_buf,
                )?;
                if !in_mem_rows.is_empty() {
                    let mut iter = new_iterator4_slice(std::mem::take(in_mem_rows));
                    iter.begin();
                    let mut hit = false;
                    while iter.current() != iter.end() {
                        let (matched, _) = joiner.try_to_match_inners_na(
                            probe_side_row,
                            &mut iter,
                            chk,
                            NAAJType::LeftNotNullRightNotNull,
                        )?;
                        if matched {
                            hit = true;
                            break;
                        }
                    }
                    *in_mem_rows = iter.into_rows();
                    in_mem_rows.clear();
                    if hit {
                        return Ok(());
                    }
                }

                rc.get_null_bucket_rows_in_memory(
                    list,
                    h_ctx,
                    probe_side_row,
                    None,
                    in_mem_rows,
                    need_check_build_col_pos,
                    need_check_probe_col_pos,
                    need_check_build_types,
                    need_check_probe_types,
                )?;
                if in_mem_rows.is_empty() {
                    joiner.on_miss_match(false, probe_side_row, chk);
                    return Ok(());
                }
                let mut iter = new_iterator4_slice(std::mem::take(in_mem_rows));
                iter.begin();
                let mut hit = false;
                while iter.current() != iter.end() {
                    let (matched, _) = joiner.try_to_match_inners_na(
                        probe_side_row,
                        &mut iter,
                        chk,
                        NAAJType::LeftNotNullRightHasNull,
                    )?;
                    if matched {
                        hit = true;
                        break;
                    }
                }
                *in_mem_rows = iter.into_rows();
                in_mem_rows.clear();
                if hit {
                    return Ok(());
                }
                joiner.on_miss_match(false, probe_side_row, chk);
                return Ok(());
            }

            rc.get_null_bucket_rows_in_memory(
                list,
                h_ctx,
                probe_side_row,
                probe_key_null_bits,
                in_mem_rows,
                need_check_build_col_pos,
                need_check_probe_col_pos,
                need_check_build_types,
                need_check_probe_types,
            )?;
            if !in_mem_rows.is_empty() {
                let mut iter = new_iterator4_slice(std::mem::take(in_mem_rows));
                iter.begin();
                let mut hit = false;
                while iter.current() != iter.end() {
                    let (matched, _) = joiner.try_to_match_inners_na(
                        probe_side_row,
                        &mut iter,
                        chk,
                        NAAJType::LeftHasNullRightHasNull,
                    )?;
                    if matched {
                        hit = true;
                        break;
                    }
                }
                *in_mem_rows = iter.into_rows();
                in_mem_rows.clear();
                if hit {
                    return Ok(());
                }
            }

            rc.get_all_matched_rows_in_memory(
                list,
                h_ctx,
                probe_side_row,
                probe_key_null_bits,
                in_mem_rows,
                inner_ptrs_buf,
                need_check_build_col_pos,
                need_check_probe_col_pos,
                need_check_build_types,
                need_check_probe_types,
            )?;
            if in_mem_rows.is_empty() {
                joiner.on_miss_match(false, probe_side_row, chk);
                return Ok(());
            }
            let mut iter = new_iterator4_slice(std::mem::take(in_mem_rows));
            iter.begin();
            let mut hit = false;
            while iter.current() != iter.end() {
                let (matched, _) = joiner.try_to_match_inners_na(
                    probe_side_row,
                    &mut iter,
                    chk,
                    NAAJType::LeftHasNullRightNotNull,
                )?;
                if matched {
                    hit = true;
                    break;
                }
            }
            *in_mem_rows = iter.into_rows();
            in_mem_rows.clear();
            if hit {
                return Ok(());
            }
            joiner.on_miss_match(false, probe_side_row, chk);
            return Ok(());
        }

        if probe_key_null_bits.is_none() {
            // step 1: match same-key bucket FIRST so `<lhs, 0>` takes priority over `<lhs, NULL>`.
            let mut rows = rc.get_matched_rows(
                probe_key,
                probe_side_row,
                h_ctx,
                std::mem::take(build_side_rows),
            )?;
            if !rows.is_empty() {
                let mut iter = new_iterator4_slice(rows.iter().map(RowHandle::row).collect());
                iter.begin();
                while iter.current() != iter.end() {
                    let (matched, _) = joiner.try_to_match_inners_na(
                        probe_side_row,
                        &mut iter,
                        chk,
                        NAAJType::LeftNotNullRightNotNull,
                    )?;
                    if matched {
                        rows.clear();
                        *build_side_rows = rows;
                        return Ok(());
                    }
                }
            }
            rows.clear();
            *build_side_rows = rows;

            // step 2: match null bucket -> valid row emits `<lhs, NULL>`.
            let mut rows = rc.get_null_bucket_rows(
                h_ctx,
                probe_side_row,
                None,
                std::mem::take(build_side_rows),
                need_check_build_col_pos,
                need_check_probe_col_pos,
                need_check_build_types,
                need_check_probe_types,
            )?;
            if rows.is_empty() {
                *build_side_rows = rows;
                joiner.on_miss_match(false, probe_side_row, chk);
                return Ok(());
            }
            let mut iter = new_iterator4_slice(rows.iter().map(RowHandle::row).collect());
            iter.begin();
            while iter.current() != iter.end() {
                let (matched, _) = joiner.try_to_match_inners_na(
                    probe_side_row,
                    &mut iter,
                    chk,
                    NAAJType::LeftNotNullRightHasNull,
                )?;
                if matched {
                    rows.clear();
                    *build_side_rows = rows;
                    return Ok(());
                }
            }
            rows.clear();
            *build_side_rows = rows;

            // step 3: no valid match in either bucket -> emit `<lhs, 1>`.
            joiner.on_miss_match(false, probe_side_row, chk);
            return Ok(());
        }

        // Left side has null: emit `<lhs, NULL>` if any valid inner row matches, else `<lhs, 1>`.
        // step 1: match null bucket first.
        let mut rows = rc.get_null_bucket_rows(
            h_ctx,
            probe_side_row,
            probe_key_null_bits,
            std::mem::take(build_side_rows),
            need_check_build_col_pos,
            need_check_probe_col_pos,
            need_check_build_types,
            need_check_probe_types,
        )?;
        if !rows.is_empty() {
            let mut iter = new_iterator4_slice(rows.iter().map(RowHandle::row).collect());
            iter.begin();
            while iter.current() != iter.end() {
                let (matched, _) = joiner.try_to_match_inners_na(
                    probe_side_row,
                    &mut iter,
                    chk,
                    NAAJType::LeftHasNullRightHasNull,
                )?;
                if matched {
                    rows.clear();
                    *build_side_rows = rows;
                    return Ok(());
                }
            }
        }
        rows.clear();
        *build_side_rows = rows;

        // step 2: match all hash table bucket rows (filtered by non-null probe positions).
        let mut rows = rc.get_all_matched_rows(
            h_ctx,
            probe_side_row,
            probe_key_null_bits,
            std::mem::take(build_side_rows),
            need_check_build_col_pos,
            need_check_probe_col_pos,
            need_check_build_types,
            need_check_probe_types,
        )?;
        if rows.is_empty() {
            *build_side_rows = rows;
            joiner.on_miss_match(false, probe_side_row, chk);
            return Ok(());
        }
        let mut iter = new_iterator4_slice(rows.iter().map(RowHandle::row).collect());
        iter.begin();
        while iter.current() != iter.end() {
            let (matched, _) = joiner.try_to_match_inners_na(
                probe_side_row,
                &mut iter,
                chk,
                NAAJType::LeftHasNullRightNotNull,
            )?;
            if matched {
                rows.clear();
                *build_side_rows = rows;
                return Ok(());
            }
        }
        rows.clear();
        *build_side_rows = rows;

        // step 3: no valid inner row passed other conditions -> empty set -> emit `<lhs, 1>`.
        joiner.on_miss_match(false, probe_side_row, chk);
        Ok(())
    }

    /// The join of one probe row with its matched build rows (inner side builds).
    ///
    /// Resumable (module doc). The matched rows are taken with their pointers (Go's
    /// `GetMatchedRows` drops them), so that the rest can be read again after a full chunk.
    // go: ProbeWorkerV1.joinMatchedProbeSideRow2Chunk L2 (resumable: returns Full where Go calls sendingResultAndCheckSignal; the matched rows are taken with their pointers, module doc)
    fn join_matched_probe_side_row2_chunk<'a>(
        &mut self,
        probe_key: u64,
        probe_side_row: Row<'a>,
        chk: &mut Chunk,
        mem_snapshot: Option<&'a List>,
        in_mem_rows: &mut Vec<Row<'a>>,
    ) -> Result<ProbeStep, Error> {
        let ProbeWorkerV1 {
            joiner,
            build_side_rows,
            build_side_row_ptrs,
            inner_ptrs_buf,
            row_container_for_probe,
            h_ctx,
            cursor,
            ..
        } = self;
        let rc = row_container_for_probe
            .as_ref()
            .expect("join2Chunk took the row container");

        if let Some(list) = mem_snapshot {
            let (mut ptrs, mut pos, mut has_match, mut has_null) =
                match std::mem::take(&mut cursor.phase) {
                    ProbePhase::InMatch {
                        ptrs,
                        pos,
                        has_match,
                        has_null,
                    } => {
                        in_mem_rows.clear();
                        for &p in ptrs.get(pos..).unwrap_or(&[]) {
                            in_mem_rows.push(list.get_row(p));
                        }
                        (ptrs, pos, has_match, has_null)
                    }
                    _ => {
                        in_mem_rows.clear();
                        let mut ptrs = std::mem::take(build_side_row_ptrs);
                        ptrs.clear();
                        if joiner.is_semi_join_without_condition() {
                            if let Some(row) = rc.get_one_matched_row_in_memory(
                                list,
                                probe_key,
                                probe_side_row,
                                h_ctx,
                            )? {
                                in_mem_rows.push(row);
                            }
                        } else {
                            rc.get_matched_rows_and_ptrs_in_memory(
                                list,
                                probe_key,
                                probe_side_row,
                                h_ctx,
                                in_mem_rows,
                                &mut ptrs,
                                true,
                                inner_ptrs_buf,
                            )?;
                        }
                        if in_mem_rows.is_empty() {
                            *build_side_row_ptrs = ptrs;
                            joiner.on_miss_match(false, probe_side_row, chk);
                            return Ok(ProbeStep::Done);
                        }
                        (ptrs, 0, false, false)
                    }
                };

            let mut iter = new_iterator4_slice(std::mem::take(in_mem_rows));
            let start = pos;
            iter.begin();
            while iter.current() != iter.end() {
                let (matched, is_null) =
                    joiner.try_to_match_inners(probe_side_row, &mut iter, chk)?;
                has_match = has_match || matched;
                has_null = has_null || is_null;

                if chk.is_full() {
                    pos = start + iter.position();
                    *in_mem_rows = iter.into_rows();
                    in_mem_rows.clear();
                    cursor.phase = ProbePhase::InMatch {
                        ptrs: std::mem::take(&mut ptrs),
                        pos,
                        has_match,
                        has_null,
                    };
                    return Ok(ProbeStep::Full);
                }
            }
            *in_mem_rows = iter.into_rows();
            in_mem_rows.clear();
            *build_side_row_ptrs = ptrs;
            if !has_match {
                joiner.on_miss_match(has_null, probe_side_row, chk);
            }
            return Ok(ProbeStep::Done);
        }

        let (mut ptrs, mut pos, mut has_match, mut has_null, mut rows) =
            match std::mem::take(&mut cursor.phase) {
                ProbePhase::InMatch {
                    ptrs,
                    pos,
                    has_match,
                    has_null,
                } => {
                    let mut rows = std::mem::take(build_side_rows);
                    rows.clear();
                    // `GetOneMatchedRow` gives no pointer: the semi joiner without condition
                    // reaches the end of the rows, nothing is left.
                    for &p in ptrs.get(pos..).unwrap_or(&[]) {
                        rows.push(container_row(rc, p)?);
                    }
                    (ptrs, pos, has_match, has_null, rows)
                }
                _ => {
                    let mut build_rows = Vec::new();
                    let mut ptrs = Vec::new();
                    if joiner.is_semi_join_without_condition() {
                        let row_ptr = rc.get_one_matched_row(probe_key, probe_side_row, h_ctx)?;
                        if let Some(row) = row_ptr {
                            build_rows.push(row);
                        }
                    } else {
                        let (rows, p) = rc.get_matched_rows_and_ptrs(
                            probe_key,
                            probe_side_row,
                            h_ctx,
                            std::mem::take(build_side_rows),
                            std::mem::take(build_side_row_ptrs),
                            true,
                        )?;
                        build_rows = rows;
                        ptrs = p;
                    }
                    if build_rows.is_empty() {
                        *build_side_rows = build_rows;
                        *build_side_row_ptrs = ptrs;
                        joiner.on_miss_match(false, probe_side_row, chk);
                        return Ok(ProbeStep::Done);
                    }
                    (ptrs, 0, false, false, build_rows)
                }
            };

        let mut iter = new_iterator4_slice(rows.iter().map(RowHandle::row).collect());
        let start = pos;
        iter.begin();
        while iter.current() != iter.end() {
            let (matched, is_null) = joiner.try_to_match_inners(probe_side_row, &mut iter, chk)?;
            has_match = has_match || matched;
            has_null = has_null || is_null;

            if chk.is_full() {
                pos = start + iter.position();
                drop(iter);
                rows.clear();
                *build_side_rows = rows;
                cursor.phase = ProbePhase::InMatch {
                    ptrs: std::mem::take(&mut ptrs),
                    pos,
                    has_match,
                    has_null,
                };
                return Ok(ProbeStep::Full);
            }
        }
        drop(iter);
        rows.clear();
        *build_side_rows = rows;
        *build_side_row_ptrs = ptrs;
        if !has_match {
            joiner.on_miss_match(has_null, probe_side_row, chk);
        }
        Ok(ProbeStep::Done)
    }

    /// join2ChunkForOuterHashJoin joins chunks when using the outer to build a hash table (refer to outer hash join)
    // go: ProbeWorkerV1.join2ChunkForOuterHashJoin L2 (resumable: returns Full where Go calls sendingResultAndCheckSignal, module doc; failpoint killedInJoin2ChunkForOuterHashJoin not ported)
    pub fn join2_chunk_for_outer_hash_join(
        &mut self,
        type_ctx: &TypeContext,
        killer: &SqlKiller,
        probe_side_chk: &Chunk,
        chk: &mut Chunk,
    ) -> Result<ProbeStep, Error> {
        if !self.cursor.prepared {
            self.ensure_row_container()?;
            let h_ctx = &mut self.h_ctx;
            h_ctx.init_hash(probe_side_chk.num_rows());
            for key_idx in 0..h_ctx.key_col_idx.len() {
                let i = h_ctx.key_col_idx[key_idx];
                codec::hash_chunk_columns(
                    type_ctx,
                    &mut h_ctx.hash_vals,
                    probe_side_chk,
                    &h_ctx.all_types[key_idx],
                    i,
                    &mut h_ctx.buf,
                    &mut h_ctx.has_null,
                )?;
            }

            killer.handle_signal()?;
            self.cursor = ProbeCursor {
                prepared: true,
                row: 0,
                phase: ProbePhase::Start,
            };
        }

        let mem_snapshot = self
            .row_container_for_probe
            .as_ref()
            .expect("join2ChunkForOuterHashJoin took the row container")
            .try_snapshot_in_memory()?;
        let mut in_mem_rows: Vec<Row<'_>> = Vec::new();

        while self.cursor.row < probe_side_chk.num_rows() {
            let i = self.cursor.row;
            if !matches!(self.cursor.phase, ProbePhase::AfterRow) {
                let probe_key = self.h_ctx.hash_vals[i].sum64();
                let probe_row = probe_side_chk.get_row(i);
                if self.join_matched_probe_side_row2_chunk_for_outer_hash_join(
                    probe_key,
                    probe_row,
                    chk,
                    mem_snapshot.as_deref(),
                    &mut in_mem_rows,
                )? == ProbeStep::Full
                {
                    return Ok(ProbeStep::Full);
                }
            }
            self.cursor.row += 1;
            self.cursor.phase = ProbePhase::Start;
            if chk.is_full() {
                return Ok(ProbeStep::Full);
            }
        }
        self.cursor = ProbeCursor::default();
        Ok(ProbeStep::Done)
    }

    /// The join of one probe row with its matched build rows when the outer side builds:
    /// the matched build rows are marked in `outerMatchedStatus`.
    // go: ProbeWorkerV1.joinMatchedProbeSideRow2ChunkForOuterHashJoin L2 (resumable: returns Full where Go calls sendingResultAndCheckSignal, module doc)
    fn join_matched_probe_side_row2_chunk_for_outer_hash_join<'a>(
        &mut self,
        probe_key: u64,
        probe_side_row: Row<'a>,
        chk: &mut Chunk,
        mem_snapshot: Option<&'a List>,
        in_mem_rows: &mut Vec<Row<'a>>,
    ) -> Result<ProbeStep, Error> {
        let ProbeWorkerV1 {
            joiner,
            build_side_rows,
            build_side_row_ptrs,
            inner_ptrs_buf,
            outer_match_status,
            build_side,
            row_container_for_probe,
            h_ctx,
            cursor,
            ..
        } = self;
        let rc = row_container_for_probe
            .as_ref()
            .expect("join2ChunkForOuterHashJoin took the row container");
        let side = build_side
            .as_ref()
            .and_then(|s| s.get())
            .expect("the build side is published before the probe");

        if let Some(list) = mem_snapshot {
            let (ptrs, pos) = match std::mem::take(&mut cursor.phase) {
                ProbePhase::InMatch { ptrs, pos, .. } => {
                    in_mem_rows.clear();
                    for &p in &ptrs[pos..] {
                        in_mem_rows.push(list.get_row(p));
                    }
                    (ptrs, pos)
                }
                _ => {
                    in_mem_rows.clear();
                    let mut ptrs = std::mem::take(build_side_row_ptrs);
                    ptrs.clear();
                    rc.get_matched_rows_and_ptrs_in_memory(
                        list,
                        probe_key,
                        probe_side_row,
                        h_ctx,
                        in_mem_rows,
                        &mut ptrs,
                        true,
                        inner_ptrs_buf,
                    )?;
                    if in_mem_rows.is_empty() {
                        *build_side_row_ptrs = ptrs;
                        return Ok(ProbeStep::Done);
                    }
                    (ptrs, 0)
                }
            };

            let mut iter = new_iterator4_slice(std::mem::take(in_mem_rows));
            let mut row_idx = pos;
            iter.begin();
            while iter.current() != iter.end() {
                *outer_match_status = joiner.try_to_match_outers(
                    &mut iter,
                    probe_side_row,
                    chk,
                    std::mem::take(outer_match_status),
                )?;
                for (i, status) in outer_match_status.iter().enumerate() {
                    if *status == OuterRowStatusFlag::OuterRowMatched {
                        let p = ptrs[row_idx + i];
                        side.outer_matched_status[p.chk_idx as usize].set(p.row_idx as isize);
                    }
                }
                row_idx += outer_match_status.len();
                if chk.is_full() {
                    *in_mem_rows = iter.into_rows();
                    in_mem_rows.clear();
                    cursor.phase = ProbePhase::InMatch {
                        ptrs,
                        pos: row_idx,
                        has_match: false,
                        has_null: false,
                    };
                    return Ok(ProbeStep::Full);
                }
            }
            *in_mem_rows = iter.into_rows();
            in_mem_rows.clear();
            *build_side_row_ptrs = ptrs;
            return Ok(ProbeStep::Done);
        }

        let (ptrs, pos, mut rows) = match std::mem::take(&mut cursor.phase) {
            ProbePhase::InMatch { ptrs, pos, .. } => {
                let mut rows = std::mem::take(build_side_rows);
                rows.clear();
                for &p in &ptrs[pos..] {
                    rows.push(container_row(rc, p)?);
                }
                (ptrs, pos, rows)
            }
            _ => {
                let (rows, ptrs) = rc.get_matched_rows_and_ptrs(
                    probe_key,
                    probe_side_row,
                    h_ctx,
                    std::mem::take(build_side_rows),
                    std::mem::take(build_side_row_ptrs),
                    true,
                )?;
                if rows.is_empty() {
                    *build_side_rows = rows;
                    *build_side_row_ptrs = ptrs;
                    return Ok(ProbeStep::Done);
                }
                (ptrs, 0, rows)
            }
        };

        let mut iter = new_iterator4_slice(rows.iter().map(RowHandle::row).collect());
        let mut row_idx = pos;
        iter.begin();
        while iter.current() != iter.end() {
            *outer_match_status = joiner.try_to_match_outers(
                &mut iter,
                probe_side_row,
                chk,
                std::mem::take(outer_match_status),
            )?;
            for (i, status) in outer_match_status.iter().enumerate() {
                if *status == OuterRowStatusFlag::OuterRowMatched {
                    let p = ptrs[row_idx + i];
                    side.outer_matched_status[p.chk_idx as usize].set(p.row_idx as isize);
                }
            }
            row_idx += outer_match_status.len();
            if chk.is_full() {
                drop(iter);
                rows.clear();
                *build_side_rows = rows;
                cursor.phase = ProbePhase::InMatch {
                    ptrs,
                    pos: row_idx,
                    has_match: false,
                    has_null: false,
                };
                return Ok(ProbeStep::Full);
            }
        }
        drop(iter);
        rows.clear();
        *build_side_rows = rows;
        *build_side_row_ptrs = ptrs;
        Ok(ProbeStep::Done)
    }

    /// The scan of `handleUnmatchedRowsFromHashTable`: the build rows of this worker's
    /// chunks (`WorkerID`, `WorkerID + Concurrency`, ...) never matched are output with
    /// `OnMissMatch`. Resumable (module doc).
    // go-part: ProbeWorkerV1.handleUnmatchedRowsFromHashTable L2 (the scan, resumable: returns Full where Go sends the result, module doc)
    pub fn handle_unmatched_rows_from_hash_table(
        &mut self,
        concurrency: usize,
        chk: &mut Chunk,
    ) -> Result<ProbeStep, Error> {
        self.ensure_row_container()?;
        let ProbeWorkerV1 {
            joiner,
            build_side,
            row_container_for_probe,
            unmatched_cursor,
            worker_id,
            ..
        } = self;
        let rc = row_container_for_probe
            .as_ref()
            .expect("ensure_row_container took it");
        let side = build_side
            .as_ref()
            .and_then(|s| s.get())
            .expect("the build side is published before the scan");
        let mem_snapshot = rc.try_snapshot_in_memory()?;
        let num_chks = mem_snapshot
            .as_ref()
            .map_or_else(|| rc.num_chunks(), |l| l.num_chunks());
        let (mut i, mut j) = unmatched_cursor.take().unwrap_or((*worker_id, 0));
        while i < num_chks {
            if let Some(list) = mem_snapshot.as_deref() {
                let chk_i = list.get_chunk(i);
                while j < chk_i.num_rows() {
                    if !side.outer_matched_status[i].unsafe_is_set(j as isize) {
                        // process unmatched Outer rows
                        joiner.on_miss_match(false, chk_i.get_row(j), chk);
                    }
                    j += 1;
                    if chk.is_full() {
                        *unmatched_cursor = Some((i, j));
                        return Ok(ProbeStep::Full);
                    }
                }
            } else {
                let chk_i = rc.get_chunk(i)?;
                while j < chk_i.num_rows() {
                    if !side.outer_matched_status[i].unsafe_is_set(j as isize) {
                        // process unmatched Outer rows
                        joiner.on_miss_match(false, chk_i.get_row(j), chk);
                    }
                    j += 1;
                    if chk.is_full() {
                        *unmatched_cursor = Some((i, j));
                        return Ok(ProbeStep::Full);
                    }
                }
            }
            i += concurrency;
            j = 0;
        }
        *unmatched_cursor = Some((i, 0));
        Ok(ProbeStep::Done)
    }
}

/// aggExecutorTreeInputEmpty checks whether the executor tree returns empty if without aggregate operators.
/// Note that, the prerequisite is that this executor tree has been executed already and it returns one row.
///
/// The type assertions are the `Executor` methods `agg_is_child_return_empty` and
/// `is_union_exec` (M-IFACE).
// go: aggExecutorTreeInputEmpty L2 (type assertions as Executor methods [M-IFACE])
pub fn agg_executor_tree_input_empty(e: &dyn Executor) -> bool {
    let children = e.all_children();
    if children.is_empty() {
        return false;
    }
    if children.len() > 1 {
        if !e.is_union_exec() {
            // It is a Join executor.
            return false;
        }
        for child in children {
            if !agg_executor_tree_input_empty(child.as_ref()) {
                return false;
            }
        }
        return true;
    }
    // Single child executors.
    if agg_executor_tree_input_empty(children[0].as_ref()) {
        return true;
    }
    if let Some(is_child_return_empty) = e.agg_is_child_return_empty() {
        return is_child_return_empty;
    }
    false
}

/// cacheInfo is used to save the concurrency information of the executor operator
#[derive(Clone, Copy, Debug, Default)]
pub struct CacheInfo {
    pub hit_ratio: f64,
    pub use_cache: bool,
}

/// `joinRuntimeStats`'s fields under its embedded lock.
#[derive(Clone, Copy, Debug, Default)]
struct JoinRuntimeStatsCache {
    apply_cache: bool,
    cache: CacheInfo,
}

/// The runtime stats of the joins other than hash join (Apply, index join).
#[derive(Debug, Default)]
pub struct JoinRuntimeStats {
    /// Go embeds `*RuntimeStatsWithConcurrencyInfo`; `Clone` shares it.
    pub base: Arc<RuntimeStatsWithConcurrencyInfo>,

    cache: Mutex<JoinRuntimeStatsCache>,
    pub has_hash_stat: bool,
    pub hash_stat: HashStatisticValues,
}

/// NewJoinRuntimeStats returns a new joinRuntimeStats
// go: NewJoinRuntimeStats L1
pub fn new_join_runtime_stats() -> JoinRuntimeStats {
    JoinRuntimeStats {
        base: Arc::new(RuntimeStatsWithConcurrencyInfo::default()),
        ..JoinRuntimeStats::default()
    }
}

impl JoinRuntimeStats {
    /// SetCacheInfo sets the cache information. Only used for apply executor.
    // go: joinRuntimeStats.SetCacheInfo L2 (the lock is the stats' own mutex [M-LOCK])
    pub fn set_cache_info(&self, use_cache: bool, hit_ratio: f64) {
        let mut c = self.cache.lock();
        c.apply_cache = true;
        c.cache.use_cache = use_cache;
        c.cache.hit_ratio = hit_ratio;
    }
}

impl RuntimeStats for JoinRuntimeStats {
    // go: joinRuntimeStats.String L1
    fn string(&self) -> String {
        let mut buf = String::with_capacity(16);
        buf.push_str(&self.base.string());
        let c = *self.cache.lock();
        if c.apply_cache {
            if c.cache.use_cache {
                buf.push_str(&format!(
                    ", cache:ON, cacheHitRatio:{:.3}%",
                    c.cache.hit_ratio * 100.0
                ));
            } else {
                buf.push_str(", cache:OFF");
            }
        }
        if self.has_hash_stat {
            buf.push_str(", ");
            buf.push_str(&HashStatistic::from_values(self.hash_stat).string());
        }
        buf
    }

    /// Go's `joinRuntimeStats` has no `Merge`: the embedded
    /// `RuntimeStatsWithConcurrencyInfo.Merge` does nothing.
    // glue: the promoted RuntimeStatsWithConcurrencyInfo.Merge (a no-op)
    fn merge(&mut self, _other: &dyn RuntimeStats) {}

    // go: joinRuntimeStats.Clone L1
    fn clone_stats(&self) -> Box<dyn RuntimeStats> {
        Box::new(JoinRuntimeStats {
            base: Arc::clone(&self.base),
            cache: Mutex::new(*self.cache.lock()),
            has_hash_stat: self.has_hash_stat,
            hash_stat: self.hash_stat,
        })
    }

    /// Tp implements the RuntimeStats interface.
    // go: joinRuntimeStats.Tp L1
    fn tp(&self) -> i64 {
        TpJoinRuntimeStats
    }

    // glue: type assertion support
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}
