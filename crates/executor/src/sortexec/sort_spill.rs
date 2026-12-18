//! go-file: pkg/executor/sortexec/sort_spill.go
//!
//! Spill actions for single-threaded (`SortPartitionSpillDiskAction`) and parallel
//! (`ParallelSortSpillAction`) sort execution (`D12.5` + `D01.10` SP5a).
//!
//! Neither action ever blocks a Tokio worker thread on a `Condvar::wait` or runs disk I/O while
//! holding a lock (`D01.10 §3.4` / `N3 §3.6`):
//! - `SortPartitionSpillDiskAction` uses the two-phase model: Write-phase sets `needSpill` for
//!   the owner's async safepoint; ReadOnly-phase snapshots `(generation, chunks, saved_rows,
//!   start_idx)` under a nanosecond `RwLock::read` and offloads via
//!   `BlockingPool::try_spawn_blocking` (bounded inline fallback only if all 256 slots are full
//!   or no pool exists).
//! - `ParallelSortSpillAction` sets `needSpill` under a nanosecond mutex and never overwrites
//!   `inSpilling` or falls back on stale pre-spill bytes; async tasks back off via `Notify`.

// Go identifier for package constant (mapping rule M-GONAME).
#![allow(non_upper_case_globals)]

use std::sync::Arc;
use std::sync::atomic::Ordering;

use tidb_base::Error;
use tidb_memory::action::{ActionOnExceed, ActionRef, BaseOOMAction, DefSpillPriority};
use tidb_memory::tracker::Tracker;
use tidb_runtime::blocking::BlockingKind;

use super::parallel_sort_spill_helper::ParallelSortSpillHelper;
use super::sort_partition::{PartitionPhase, SortPartitionCore};
use super::sort_util::{inSpilling, needSpill, notSpilled, spillTriggered};
use crate::final_detach::FinalDetach;

pub(crate) const spillInfo: &str = "memory exceeds quota, spill to disk now.";

/// RAII guard constructed **before** spawning a ReadOnly background spill job and moved into the
/// closure. Guarantees `inSpilling` / `active_spill_gen` reset and `spill_done` broadcast even if
/// the Tokio runtime is shutting down and drops the closure without ever executing it, or if the
/// closure unwinds on panic. Also holds `FinalDetach` so executor trackers stay attached (`N3 §3.5`).
struct JobResetGuard {
    core: Arc<SortPartitionCore>,
    snap_gen: u64,
    final_status: Option<i32>,
    _detach: Option<Arc<FinalDetach>>,
}

impl Drop for JobResetGuard {
    // glue: panic- and drop-safe state transition + Notify broadcast for ReadOnly spill job
    fn drop(&mut self) {
        {
            let mut st = self.core.state_mu.lock();
            if st.active_spill_gen == Some(self.snap_gen) {
                st.spill_status = self.final_status.unwrap_or(notSpilled);
                st.active_spill_gen = None;
            }
        }
        self.core.spill_done.notify_waiters();
    }
}

/// sortPartitionSpillDiskAction implements memory.ActionOnExceed for a `SortPartition`.
pub struct SortPartitionSpillDiskAction {
    base: BaseOOMAction,
    partition: Arc<SortPartitionCore>,
}

impl SortPartitionSpillDiskAction {
    // glue: constructor binding SortPartitionCore
    pub(crate) fn new(partition: Arc<SortPartitionCore>) -> Arc<Self> {
        Arc::new(Self {
            base: BaseOOMAction::default(),
            partition,
        })
    }

    // go: sortPartitionSpillDiskAction.executeAction L2 (two-phase Write flag + ReadOnly try_spawn_blocking offload; never blocks on Condvar or holds locks across I/O)
    fn execute_action(&self, t: &Arc<Tracker>) -> Option<ActionRef> {
        if self.is_finished() {
            return None;
        }

        let cur_status = {
            let st = self.partition.state_mu.lock();
            if SortPartitionCore::get_is_spilling_no_lock(&st) {
                return None;
            }
            st.spill_status
        };

        if cur_status == spillTriggered {
            return if t.check_exceed() {
                self.get_fallback()
            } else {
                None
            };
        }

        let phase = self.partition.storage.read().phase;
        match phase {
            PartitionPhase::Closed => {
                return if t.check_exceed() {
                    self.get_fallback()
                } else {
                    None
                };
            }
            PartitionPhase::Write => {
                if cur_status == needSpill {
                    return None;
                }
                if !self.partition.has_enough_data_to_spill() {
                    return if t.check_exceed() {
                        self.get_fallback()
                    } else {
                        None
                    };
                }
                let mut st = self.partition.state_mu.lock();
                if st.spill_status == notSpilled {
                    st.spill_status = needSpill;
                    return None;
                }
                if st.spill_status == needSpill || SortPartitionCore::get_is_spilling_no_lock(&st) {
                    return None;
                }
                drop(st);
                return if t.check_exceed() {
                    self.get_fallback()
                } else {
                    None
                };
            }
            PartitionPhase::ReadOnly => {}
        }

        // ReadOnly phase: check 10% threshold and capture immutable snapshot under nanosecond read lock.
        if !self.partition.has_enough_data_to_spill() {
            return if t.check_exceed() {
                self.get_fallback()
            } else {
                None
            };
        }

        let snapshot = {
            let st = self.partition.storage.read();
            if st.phase != PartitionPhase::ReadOnly
                || st.closed
                || st.in_disk.is_some()
                || !st.is_sorted
                || st.saved_rows.is_empty()
            {
                None
            } else {
                Some((
                    st.generation,
                    Arc::clone(&st.chunks),
                    Arc::clone(&st.saved_rows),
                    st.slice_iter.unwrap_or(0),
                    st.blocking_handle.clone(),
                    st.final_detach.as_ref().and_then(std::sync::Weak::upgrade),
                ))
            }
        };

        let Some((snap_gen, snap_chunks, snap_rows, start_idx, blocking_handle, final_detach)) =
            snapshot
        else {
            return if t.check_exceed() {
                self.get_fallback()
            } else {
                None
            };
        };

        // Transition NoSpill/NeedSpill -> InSpilling under nanosecond state_mu.
        {
            let mut st = self.partition.state_mu.lock();
            if SortPartitionCore::get_is_spilling_no_lock(&st) {
                return None;
            }
            if SortPartitionCore::is_spill_triggered_no_lock(&st) {
                drop(st);
                return if t.check_exceed() {
                    self.get_fallback()
                } else {
                    None
                };
            }
            st.spill_status = inSpilling;
            st.active_spill_gen = Some(snap_gen);
        }

        let core = Arc::clone(&self.partition);
        let consumed = t.bytes_consumed();
        let quota = t.get_bytes_limit();
        // Construct the RAII reset guard *before* spawning and move it into `job` so that if
        // runtime shutdown drops the closure without executing it, `inSpilling` / `active_spill_gen`
        // are still reset and `wait_for_background_spill()` never hangs.
        let mut reset_guard = JobResetGuard {
            core: Arc::clone(&core),
            snap_gen,
            final_status: None,
            _detach: final_detach,
        };
        let job = move || {
            tidb_base::log_info!(spillInfo, "consumed" => consumed, "quota" => quota);
            match core.write_rows_to_disk(snap_gen, &snap_chunks, &snap_rows, start_idx) {
                Ok(Some(in_disk)) => {
                    let (old_chunks, old_rows, discard_disk, committed) = {
                        let mut st = core.storage.write();
                        if st.generation == snap_gen
                            && st.phase == PartitionPhase::ReadOnly
                            && !st.closed
                            && st.in_disk.is_none()
                            && Arc::ptr_eq(&st.saved_rows, &snap_rows)
                        {
                            let cur_idx = st.slice_iter.unwrap_or(start_idx);
                            st.pending_disk_skip = cur_idx.saturating_sub(start_idx);
                            st.in_disk = Some(Arc::new(in_disk));
                            let oc = std::mem::replace(&mut st.chunks, Arc::new(Vec::new()));
                            let or = std::mem::replace(&mut st.saved_rows, Arc::new(Vec::new()));
                            st.slice_iter = None;
                            (Some(oc), Some(or), None, true)
                        } else {
                            (None, None, Some(in_disk), false)
                        }
                    };
                    if let Some(d) = discard_disk {
                        d.close();
                        let _ = d.get_disk_tracker().detach();
                    }
                    if committed {
                        let _ = core.mem_tracker.replace_bytes_used(0);
                        reset_guard.final_status = Some(spillTriggered);
                    }
                    drop(old_chunks);
                    drop(old_rows);
                }
                Ok(None) => {}
                Err(err) => {
                    {
                        let mut st = core.storage.write();
                        if st.generation == snap_gen {
                            st.spill_error = Some(err);
                        }
                    }
                    reset_guard.final_status = Some(spillTriggered);
                }
            }
            drop(reset_guard);
        };

        if let Some((pool, handle)) = blocking_handle {
            match pool.try_spawn_blocking(&handle, BlockingKind::Spill, job) {
                Ok(_join_handle) => return None,
                Err(queued_job) => {
                    // All 256 BlockingKind::Spill permits busy: queue an async waiter on `handle`
                    // rather than running disk I/O synchronously inside `Tracker::try_action`
                    // (which holds `action_mu_for_hard_limit`) or stalling a Tokio worker thread.
                    handle.spawn(async move {
                        let _ = pool.spawn_blocking(BlockingKind::Spill, queued_job).await;
                    });
                    return None;
                }
            }
        } else if let Ok(handle) = tokio::runtime::Handle::try_current() {
            // Async test without an explicit ExecPool: offload onto Tokio's blocking pool so
            // `Tracker::try_action` is never held across disk I/O.
            handle.spawn_blocking(job);
            return None;
        } else {
            // Pure synchronous test with no Tokio runtime: inline fallback with identical
            // generation validation.
            job();
        }

        if !t.check_exceed() {
            return None;
        }
        self.get_fallback()
    }
}

impl ActionOnExceed for SortPartitionSpillDiskAction {
    // go: sortPartitionSpillDiskAction.Action L1
    fn action(&self, t: &Arc<Tracker>) -> Result<(), Error> {
        if let Some(fallback) = self.execute_action(t) {
            return fallback.action(t);
        }
        Ok(())
    }

    // glue: Go embeds BaseOOMAction; forwarded to its SetFallback
    fn set_fallback(&self, a: Option<ActionRef>) {
        self.base.set_fallback(a)
    }

    // glue: Go embeds BaseOOMAction; forwarded to its GetFallback
    fn get_fallback(&self) -> Option<ActionRef> {
        self.base.get_fallback()
    }

    /// GetPriority get the priority of the Action.
    // go: sortPartitionSpillDiskAction.GetPriority L1
    fn get_priority(&self) -> i64 {
        DefSpillPriority
    }

    // glue: Go embeds BaseOOMAction; forwarded to its SetFinished
    fn set_finished(&self) {
        self.base.set_finished()
    }

    // glue: Go embeds BaseOOMAction; forwarded to its IsFinished
    fn is_finished(&self) -> bool {
        self.base.is_finished()
    }
}

/// `parallelSortSpillAction` implements `memory.ActionOnExceed` for parallel `SortExec`.
pub struct ParallelSortSpillAction {
    base: BaseOOMAction,
    spill_helper: Arc<ParallelSortSpillHelper>,
}

// go: newParallelSortSpillDiskAction L1
pub fn new_parallel_sort_spill_disk_action(
    spill_helper: Arc<ParallelSortSpillHelper>,
) -> Arc<ParallelSortSpillAction> {
    Arc::new(ParallelSortSpillAction {
        base: BaseOOMAction::default(),
        spill_helper,
    })
}

impl ParallelSortSpillAction {
    /// Return true if it successfully sets spill flag (or a spill is already pending/in progress,
    /// so callers must not fall back on stale pre-spill bytes).
    // go: parallelSortSpillAction.actionImpl L2 (no blocking Condvar::wait; never overwrites inSpilling or falls back while spill is pending/active)
    fn action_impl(&self, t: &Arc<Tracker>) -> bool {
        let mut st = self.spill_helper.lock_state();
        if ParallelSortSpillHelper::is_in_spilling_no_lock(&st) || st.spill_status == needSpill {
            return true;
        }
        if t.check_exceed()
            && ParallelSortSpillHelper::is_not_spilled_no_lock(&st)
            && has_enough_data_to_spill(self.spill_helper.mem_tracker(), t)
        {
            ParallelSortSpillHelper::set_need_spill_no_lock(&mut st);
            self.spill_helper
                .bytes_consumed
                .store(t.bytes_consumed(), Ordering::Relaxed);
            self.spill_helper
                .bytes_limit
                .store(t.get_bytes_limit(), Ordering::Relaxed);
            return true;
        }
        false
    }
}

impl ActionOnExceed for ParallelSortSpillAction {
    // go: parallelSortSpillAction.Action L1
    fn action(&self, t: &Arc<Tracker>) -> Result<(), Error> {
        if self.is_finished() {
            return Ok(());
        }
        if self.action_impl(t) {
            return Ok(());
        }
        if t.check_exceed() && !has_enough_data_to_spill(self.spill_helper.mem_tracker(), t) {
            return self.base.trigger_fall_back_action(t);
        }
        Ok(())
    }

    // glue: Go embeds BaseOOMAction; forwarded to its SetFallback
    fn set_fallback(&self, a: Option<ActionRef>) {
        self.base.set_fallback(a)
    }

    // glue: Go embeds BaseOOMAction; forwarded to its GetFallback
    fn get_fallback(&self) -> Option<ActionRef> {
        self.base.get_fallback()
    }

    /// GetPriority get the priority of the Action.
    // go: parallelSortSpillAction.GetPriority L1
    fn get_priority(&self) -> i64 {
        DefSpillPriority
    }

    // glue: Go embeds BaseOOMAction; forwarded to its SetFinished
    fn set_finished(&self) {
        self.base.set_finished()
    }

    // glue: Go embeds BaseOOMAction; forwarded to its IsFinished
    fn is_finished(&self) -> bool {
        self.base.is_finished()
    }
}

// go: hasEnoughDataToSpill L1
pub fn has_enough_data_to_spill(
    sort_tracker: &Arc<Tracker>,
    passed_in_tracker: &Arc<Tracker>,
) -> bool {
    sort_tracker.bytes_consumed() >= passed_in_tracker.get_bytes_limit() / 10
}
