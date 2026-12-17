//! go-file: pkg/planner/core/operator/logicalop/logical_lock.go
//!
//! `LogicalLock`: represents a `SELECT ... FOR UPDATE` / `FOR SHARE` / `LOCK IN SHARE MODE`
//! locking read operator (block D09.14). Built during `PlanBuilder::build_select` (including
//! `PREPARE` metadata generation); physicalization (`exhaustPhysicalPlans4LogicalLock`) is the
//! write path (block X) on the read-only node, so `EXECUTE` returns `1235` outside a read-only
//! transaction.

use std::collections::HashMap;
use std::sync::Arc;

use tidb_base::Error;
use tidb_base::blocked::blocked;
use tidb_expression::Column;
use tidb_parser::ast::SelectLockType;

use crate::arena::PlanId;
use crate::base::{LogicalPlan, prune_columns, push_down_top_n};
use crate::logicalop::base_logical_plan::{self, BaseLogicalPlan, new_base_logical_plan};
use crate::physicalop::PhysicalPlanRef;
use crate::planctx::PlanCtx;
use crate::property::PhysicalProperty;
use crate::util::HandleCols;
use crate::util::optimizetrace::LogicalOptimizeOp;

/// `plancodec.TypeLock`.
pub const TYPE_LOCK: &str = "SelectLock";

/// IsSupportedSelectLockType checks if the lockType is supported to acquire pessimistic locks
/// if necessary.
// go: IsSupportedSelectLockType L1
pub fn is_supported_select_lock_type(lock_type: SelectLockType) -> bool {
    is_select_for_update_lock_type(lock_type) || is_select_for_share_lock_type(lock_type)
}

// go: isSelectForUpdateLockType L1
pub fn is_select_for_update_lock_type(lock_type: SelectLockType) -> bool {
    lock_type == SelectLockType::ForUpdate
        || lock_type == SelectLockType::ForUpdateNoWait
        || lock_type == SelectLockType::ForUpdateWaitN
}

// go: isSelectForShareLockType L1
pub fn is_select_for_share_lock_type(lock_type: SelectLockType) -> bool {
    lock_type == SelectLockType::ForShare || lock_type == SelectLockType::ForShareNoWait
}

/// LogicalLock represents a select lock plan.
#[derive(Debug)]
pub struct LogicalLock {
    /// Embedded `BaseLogicalPlan`.
    pub base: BaseLogicalPlan,
    /// `Lock.LockType`.
    pub lock_type: SelectLockType,
    /// `Lock.WaitSec`.
    pub wait_sec: u64,
    /// `TblID2Handle`: handle columns per table ID collected from `PlanBuilder.handle_helper`.
    pub tbl_id2_handle: HashMap<i64, Vec<HandleCols>>,
    /// `TblID2PhysTblIDCol`: extra `_tidb_tid` column per partitioned table ID.
    pub tbl_id2_phys_tbl_id_col: HashMap<i64, Arc<Column>>,
}

impl LogicalLock {
    /// Init initializes LogicalLock.
    // go: LogicalLock.Init L1 [M-SELF, M-CTX]
    pub fn init(
        ctx: &PlanCtx<'_>,
        lock_type: SelectLockType,
        wait_sec: u64,
        tbl_id2_handle: HashMap<i64, Vec<HandleCols>>,
        tbl_id2_phys_tbl_id_col: HashMap<i64, Arc<Column>>,
    ) -> LogicalLock {
        LogicalLock {
            base: new_base_logical_plan(ctx, TYPE_LOCK, 0),
            lock_type,
            wait_sec,
            tbl_id2_handle,
            tbl_id2_phys_tbl_id_col,
        }
    }
}

impl LogicalPlan for LogicalLock {
    crate::logical_plan_boilerplate!(Lock);

    /// PruneColumns implements base.LogicalPlan.<2nd> interface.
    // go: LogicalLock.PruneColumns L1 [M-PLAN]
    fn prune_columns(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        this: PlanId,
        mut parent_used_cols: Vec<Arc<Column>>,
        opt: &LogicalOptimizeOp,
    ) -> Result<PlanId, Error> {
        if !is_supported_select_lock_type(self.lock_type) {
            let _ = base_logical_plan::prune_columns(self, ctx, this, parent_used_cols, opt)?;
            return Ok(this);
        }

        for (tbl_id, cols) in &self.tbl_id2_handle {
            for col in cols {
                for i in 0..col.num_cols() {
                    if let Some(c) = col.get_col(i) {
                        parent_used_cols.push(Arc::clone(c));
                    }
                }
            }
            if let Some(phys_tbl_id_col) = self.tbl_id2_phys_tbl_id_col.get(tbl_id) {
                parent_used_cols.push(Arc::clone(phys_tbl_id_col));
            }
        }
        let child = prune_columns(ctx, self.base.children[0], parent_used_cols, opt)?;
        self.base.children[0] = child;
        Ok(this)
    }

    /// PushDownTopN implements the base.LogicalPlan.<5th> interface.
    // go: LogicalLock.PushDownTopN L1 [M-PLAN]
    fn push_down_top_n(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        this: PlanId,
        top_n: Option<PlanId>,
        opt: &LogicalOptimizeOp,
    ) -> Result<PlanId, Error> {
        if let Some(top_n_id) = top_n {
            let child = push_down_top_n(ctx, self.base.children[0], Some(top_n_id), opt)?;
            self.base.children[0] = child;
        }
        Ok(this)
    }

    /// ExhaustPhysicalPlans implements base.LogicalPlan.<14th> interface.
    ///
    /// The write path: Go always builds the `PhysicalLock` (exhaust_physical_plans.go:3170-3184)
    /// and its `SelectLockExec` collects the row keys and locks them in the transaction
    /// (executor/select.go:243-290, `doLockKeys`), i.e. pessimistic locks / lock records written
    /// to TiKV; `FOR SHARE` in noop mode goes the same way (preprocess.go:1195-1230). The
    /// read-only node never runs a locking read: the router rejects the locking clause before
    /// the new stack, and inside a read-only transaction it is 1792
    /// (`validate_statement_in_txn`); only `EXECUTE` of a prepared locking read and a locking
    /// derived table or view reach this boundary.
    // glue: stub of LogicalLock.ExhaustPhysicalPlans, blocked-by:X (write path: the PhysicalLock / SelectLockExec of SELECT ... FOR UPDATE / FOR SHARE locks keys in the transaction)
    fn exhaust_physical_plans(
        &mut self,
        _ctx: &mut PlanCtx<'_>,
        _this: PlanId,
        _prop: &PhysicalProperty,
    ) -> Result<(Vec<PhysicalPlanRef>, bool), Error> {
        Err(blocked(
            "X",
            "exhaustPhysicalPlans4LogicalLock (SELECT ... FOR UPDATE / FOR SHARE, write path)",
        ))
    }
}
