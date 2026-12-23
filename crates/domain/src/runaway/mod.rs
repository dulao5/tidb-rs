//! Port of Go TiDB v8.5.8 `pkg/resourcegroup/runaway` (block D15.2, owner decisions D1-A & D2-A):
//! - [`record`]: `QuarantineRecord` / `Record` helpers (`GetActionString`, `GetExceedCause`,
//!   `getRecordKey` [R97 structured tuple key], `getSwitchGroupName`).
//! - [`syncer`]: read-only direct-KV incremental syncer over `mysql.tidb_runaway_watch`
//!   (`start_time`) and `mysql.tidb_runaway_watch_done` (`done_time`), following spec §5.4.1.
//! - [`manager`]: `Manager` (`NewRunawayManager`, `RunawayWatchSyncLoop`, `UpdateNewAndDoneWatch`,
//!   `doSync`, `AddWatch`, `removeWatch`, `GetWatchList`, `examineWatchList`, lock-free
//!   `activeGroup` atomic counters, node-local `markQuarantine` under D1-A).
//! - [`checker`]: `Checker` implementing [`tidb_kv::copr::RunawayChecker`] (`DeriveChecker`,
//!   `BeforeExecutor`, `BeforeCopRequest`, `CheckThresholds`, `CheckAction`, `CheckRuleKillAction`,
//!   `ResetTotalProcessedKeys`).

pub mod checker;
pub mod manager;
pub mod record;
pub mod syncer;

pub use checker::{Checker, new_checker};
pub use manager::{
    LOCAL_WATCH_ID_BASE, MAX_WAIT_DURATION, MAX_WATCH_LIST_CAP, Manager, is_local_watch_id,
    new_runaway_manager,
};
pub use record::{MANUAL_SOURCE, QuarantineRecord, Record, null_time};

#[cfg(test)]
mod tests;
