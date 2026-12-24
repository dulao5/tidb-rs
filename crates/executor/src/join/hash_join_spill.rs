//! go-file: pkg/executor/join/hash_join_spill.go
//!
//! OOM spill action for Hash Join v2 (`HashJoinSpillAction`, block D12.6 Slice S4;
//! spec `specs/D12.6-hash-join/v2-spec.md` §4.8 & §6 S4).
//!
//! Replaces Go's blocking `sync.Cond.Wait()` in `hashJoinSpillAction.actionImpl` with a
//! non-blocking state check (`D01.10 §3.4(1)`):
//! - Only `InSpilling` suppresses fallback without blocking (async build workers park on
//!   `HashJoinSpillHelper::wait_for_spill_done` via `tokio::sync::Notify`, compatible with both
//!   `Topology::Steal` and `Topology::NoSteal`).
//! - `NotSpilled` and `NeedSpill` strictly preserve Go `hash_join_spill.go:48-85` fallback
//!   semantics: once `can_spill_flag == false` (post-merge) or `!has_enough_data_to_spill`,
//!   `Action` immediately escalates to `trigger_fall_back_action(t)` (e.g. 8175 `PanicOnExceed`).

// Go identifiers for package constants (mapping rule M-GONAME).
#![allow(non_upper_case_globals)]

use std::sync::Arc;
use std::sync::atomic::Ordering;

use tidb_base::Error;
use tidb_memory::action::{ActionOnExceed, ActionRef, BaseOOMAction, DefSpillPriority};
use tidb_memory::tracker::Tracker;

use super::hash_join_spill_helper::HashJoinSpillHelper;

/// Number of rows buffered in each build-side spill chunk before writing to `DataInDiskByChunks`.
pub const spillChunkSize: usize = 1024;

/// Log message emitted when Hash Join v2 triggers a spill.
pub const spillInfo: &str = "memory exceeds quota, spill to disk now.";

/// Spill state machine states matching Go `notSpilled` / `needSpill` / `inSpilling`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum SpillStatus {
    NotSpilled = 0,
    NeedSpill = 1,
    InSpilling = 2,
}

/// Outcome of `HashJoinSpillAction::action_impl`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ActionImplOutcome {
    /// Transitioned `NotSpilled -> NeedSpill` and recorded triggering `bytes_consumed` / `bytes_limit`.
    Triggered,
    /// A spill is currently executing (`InSpilling`); suppress fallback without blocking this thread.
    InSpillingSuppress,
    /// Did not set `NeedSpill` (caller checks fallback escalation condition).
    NotTriggered,
}

/// OOM hard-limit action registered on `session_mem_tracker` when Hash Join v2 can spill.
pub struct HashJoinSpillAction {
    base: BaseOOMAction,
    spill_helper: Arc<HashJoinSpillHelper>,
}

/// Creates a new [`HashJoinSpillAction`] bound to `spill_helper`.
// go: newHashJoinSpillAction L1
pub fn new_hash_join_spill_action(
    spill_helper: Arc<HashJoinSpillHelper>,
) -> Arc<HashJoinSpillAction> {
    Arc::new(HashJoinSpillAction {
        base: BaseOOMAction::default(),
        spill_helper,
    })
}

/// Returns true if `hash_join_tracker` holds at least 5% (`limit / 20`) of `passed_in_tracker`'s
/// memory limit (Go `hasEnoughDataToSpill`).
// go: hasEnoughDataToSpill L1
#[inline]
pub fn has_enough_data_to_spill(hash_join_tracker: &Tracker, passed_in_tracker: &Tracker) -> bool {
    hash_join_tracker.bytes_consumed() >= passed_in_tracker.get_bytes_limit() / 20
}

impl HashJoinSpillAction {
    /// Forwards OOM handling to the fallback action in the chain (Go `triggerFallBackAction`).
    // go: hashJoinSpillAction.triggerFallBackAction L1
    fn trigger_fall_back_action(&self, t: &Arc<Tracker>) -> Result<(), Error> {
        self.base.trigger_fall_back_action(t)
    }

    /// Non-blocking replacement for Go `hashJoinSpillAction.actionImpl`:
    /// - If `InSpilling`, returns `InSpillingSuppress` immediately instead of blocking on `sync.Cond.Wait()`.
    /// - If `NotSpilled` and `t.check_exceed() && has_enough_data_to_spill(hj, t) && can_spill()`,
    ///   transitions to `NeedSpill` and snapshots `t.bytes_consumed()` / `t.get_bytes_limit()`.
    /// - Otherwise returns `NotTriggered` so `action()` enforces Go's exact fallback condition.
    // go: hashJoinSpillAction.actionImpl L2 (non-blocking: replaces sync.Cond.Wait with InSpilling suppression; async workers wait on Notify [D01.10 §3.4(1)])
    fn action_impl(&self, t: &Arc<Tracker>) -> ActionImplOutcome {
        let mut guard = self.spill_helper.lock_state();
        if HashJoinSpillHelper::is_in_spilling_no_lock(&guard) {
            return ActionImplOutcome::InSpillingSuppress;
        }
        if t.check_exceed()
            && HashJoinSpillHelper::is_not_spilled_no_lock(&guard)
            && has_enough_data_to_spill(self.spill_helper.mem_tracker(), t)
            && self.spill_helper.can_spill()
        {
            HashJoinSpillHelper::set_need_spill_no_lock(&mut guard);
            self.spill_helper
                .bytes_consumed
                .store(t.bytes_consumed(), Ordering::SeqCst);
            self.spill_helper
                .bytes_limit
                .store(t.get_bytes_limit(), Ordering::SeqCst);
            return ActionImplOutcome::Triggered;
        }
        ActionImplOutcome::NotTriggered
    }
}

impl ActionOnExceed for HashJoinSpillAction {
    /// Returns `DefSpillPriority` (Go `hashJoinSpillAction.GetPriority`).
    // go: hashJoinSpillAction.GetPriority L1
    fn get_priority(&self) -> i64 {
        DefSpillPriority
    }

    /// Invoked on hard memory quota exceedance; sets `NeedSpill`, suppresses during `InSpilling`,
    /// or escalates to fallback when unable to spill (`!has_enough_data_to_spill || !can_spill`).
    // go: hashJoinSpillAction.Action L2 (forwards fallback immediately when retired/finished; only InSpilling suppresses fallback non-blockingly)
    fn action(&self, t: &Arc<Tracker>) -> Result<(), Error> {
        if self.is_finished() {
            return self.trigger_fall_back_action(t);
        }
        match self.action_impl(t) {
            ActionImplOutcome::Triggered | ActionImplOutcome::InSpillingSuppress => Ok(()),
            ActionImplOutcome::NotTriggered => {
                if t.check_exceed()
                    && (!has_enough_data_to_spill(self.spill_helper.mem_tracker(), t)
                        || !self.spill_helper.can_spill())
                {
                    return self.trigger_fall_back_action(t);
                }
                Ok(())
            }
        }
    }

    // glue: Go embeds BaseOOMAction; forwarded to its SetFallback
    fn set_fallback(&self, a: Option<ActionRef>) {
        self.base.set_fallback(a);
    }

    // glue: Go embeds BaseOOMAction; forwarded to its GetFallback
    fn get_fallback(&self) -> Option<ActionRef> {
        self.base.get_fallback()
    }

    // glue: Go embeds BaseOOMAction; forwarded to its SetFinished
    fn set_finished(&self) {
        self.base.set_finished();
    }

    // glue: Go embeds BaseOOMAction; forwarded to its IsFinished
    fn is_finished(&self) -> bool {
        self.base.is_finished()
    }
}
