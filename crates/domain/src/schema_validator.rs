//! go-file: pkg/domain/schema_validator.go
//!
//! Schema lease validator and delta change history queue (D06.5 Part 2a, spec §2.1).
//!
//! Mapping:
//! - Go's `SchemaValidator` interface and `schemaValidator` struct are unified as
//!   [`SchemaValidator`], backed by a `std::sync::RwLock` (never held across `.await`).
//! - Go's `s.do.InfoSchema().SchemaMetaVersion()` in `Restart` is decoupled via an optional
//!   [`SchemaVerGetter`] callback; Go's `s.do.InfoSyncer().GetSessionManager().KillNonFlashbackClusterConn()`
//!   in `Update` is decoupled via an optional [`FlashbackKiller`] callback (invoked after
//!   releasing the `RwLock`).
//! - `ActionUnlockTable`'s `s.do.Store().GetMemCache().Delete(...)` is a documented no-op (`X`):
//!   the read-only node has no table-lock `mem_cache`.
//! - In addition to Go's TSO-based expiry (`latestSchemaExpire`), a conservative local monotonic
//!   clock bound (`requested_at + (lease - 1ms)`) is maintained for callers without a TSO (e.g.
//!   MaxTS point gets and admission checks).

use std::collections::HashMap;
use std::fmt;
use std::sync::atomic::Ordering;
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use tidb_base::structured_log::LogValue;
use tidb_sessionctx::variable::tidb_vars::{DefTiDBMaxDeltaSchemaCount, EnableMDL};
use tidb_sessionctx::variable::varsutil::get_max_delta_schema_count;

use crate::domain::RelatedSchemaChange;

/// Callback returning the domain's currently loaded schema metadata version for `Restart`.
pub type SchemaVerGetter = Arc<dyn Fn() -> i64 + Send + Sync>;

/// Callback invoked on `ActionFlashbackCluster` to kill non-flashback connections.
pub type FlashbackKiller = Arc<dyn Fn() + Send + Sync>;

/// Result of [`SchemaValidator::check`] (Go: `checkResult`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CheckResult {
    /// `ResultSucc` means `SchemaValidator`'s check passes.
    Succ,
    /// `ResultFail` means `SchemaValidator`'s check fails.
    Fail,
    /// `ResultUnknown` means `SchemaValidator` doesn't know whether the check succeeds or fails.
    Unknown,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct DeltaSchemaInfo {
    schema_version: i64,
    related_ids: Vec<i64>,
    related_actions: Vec<u64>,
}

/// Expiry bounds of the latest validated schema lease.
#[derive(Clone, Copy, Debug)]
struct Expire {
    /// Go's `latestSchemaExpire`: `oracle.GetTimeFromTS(leaseGrantTS) + (lease - 1ms)`.
    ts_time: SystemTime,
    /// Conservative local monotonic bound counted from when the reload requested its TSO.
    local: Instant,
}

#[derive(Clone)]
struct SchemaValidatorInner {
    is_started: bool,
    emit_metrics: bool,
    emit_logs: bool,
    latest_schema_ver: i64,
    restart_schema_ver: i64,
    /// TSO (`lease_grant_ts`) of the most recent successful schema reload.
    latest_synced_ts: u64,
    latest_schema_expire: Option<Expire>,
    /// Queue maintaining the history of schema delta changes.
    delta_schema_infos: Vec<DeltaSchemaInfo>,
    flashback_killer: Option<FlashbackKiller>,
}

/// Validates schema version freshness and table-level delta conflicts against the schema lease.
pub struct SchemaValidator {
    lease: Duration,
    schema_ver_getter: Option<SchemaVerGetter>,
    inner: RwLock<SchemaValidatorInner>,
}

impl fmt::Debug for SchemaValidator {
    // glue: Debug for SchemaValidator
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let inner = self.inner.read().unwrap_or_else(|e| e.into_inner());
        f.debug_struct("SchemaValidator")
            .field("lease", &self.lease)
            .field("is_started", &inner.is_started)
            .field("latest_schema_ver", &inner.latest_schema_ver)
            .field("restart_schema_ver", &inner.restart_schema_ver)
            .field("latest_schema_expire", &inner.latest_schema_expire)
            .field("delta_len", &inner.delta_schema_infos.len())
            .finish()
    }
}

/// Produces an independent read-only snapshot of the validator's current state; a clone
/// must not be driven (`update`/`stop`/`restart`).
impl Clone for SchemaValidator {
    // glue: value-cloning snapshot of SchemaValidator state (used by poc-domain Health)
    fn clone(&self) -> Self {
        let inner = self.inner.read().unwrap_or_else(|e| e.into_inner()).clone();
        Self {
            lease: self.lease,
            schema_ver_getter: self.schema_ver_getter.as_ref().map(Arc::clone),
            inner: RwLock::new(inner),
        }
    }
}

/// `NewSchemaValidator` returns a [`SchemaValidator`] structure.
// go: NewSchemaValidator L1
pub fn new_schema_validator(
    lease: Duration,
    schema_ver_getter: Option<SchemaVerGetter>,
) -> SchemaValidator {
    debug_assert!(!lease.is_zero(), "lease should be greater than 0");
    SchemaValidator {
        lease,
        schema_ver_getter,
        inner: RwLock::new(SchemaValidatorInner {
            is_started: true,
            emit_metrics: true,
            emit_logs: true,
            latest_schema_ver: 0,
            restart_schema_ver: 0,
            latest_synced_ts: 0,
            latest_schema_expire: None,
            delta_schema_infos: Vec::with_capacity(DefTiDBMaxDeltaSchemaCount.max(0) as usize),
            flashback_killer: None,
        }),
    }
}

impl SchemaValidator {
    /// Controls whether this validator updates global Prometheus metrics
    /// (`tidb_domain_load_schema_total`, `tidb_domain_lease_expire_time`). Defaults to `true`.
    // glue: allow secondary transition adapters (e.g. poc-domain) to avoid double-counting metrics
    pub fn set_emit_metrics(&self, enabled: bool) {
        let mut inner = self.inner.write().unwrap_or_else(|e| e.into_inner());
        inner.emit_metrics = enabled;
    }

    /// Controls whether this validator emits structured logs. Defaults to `true`.
    // glue: allow secondary transition adapters (e.g. poc-domain) to avoid duplicate logs
    pub fn set_emit_logs(&self, enabled: bool) {
        let mut inner = self.inner.write().unwrap_or_else(|e| e.into_inner());
        inner.emit_logs = enabled;
    }

    /// Registers the callback invoked when `Update` processes `ActionFlashbackCluster`.
    // glue: wire SessionManager::kill_non_flashback_cluster_conn without layering cycle
    pub fn set_flashback_killer(&self, killer: FlashbackKiller) {
        let mut inner = self.inner.write().unwrap_or_else(|e| e.into_inner());
        inner.flashback_killer = Some(killer);
    }

    /// `IsStarted` indicates whether `SchemaValidator` is started.
    // go: schemaValidator.IsStarted L1
    pub fn is_started(&self) -> bool {
        let inner = self.inner.read().unwrap_or_else(|e| e.into_inner());
        inner.is_started
    }

    /// `Stop` stops checking the validity of transactions.
    // go: schemaValidator.Stop L1
    pub fn stop(&self) {
        let mut inner = self.inner.write().unwrap_or_else(|e| e.into_inner());
        if inner.emit_logs {
            tidb_base::log_info!("the schema validator stops");
        }
        if inner.emit_metrics {
            tidb_metrics::load_schema_inc(tidb_metrics::SCHEMA_VALIDATOR_STOP);
        }
        inner.is_started = false;
        inner.latest_schema_ver = 0;
        inner.delta_schema_infos.clear();
    }

    /// `Restart` restarts the schema validator after it is stopped.
    // go: schemaValidator.Restart L1
    pub fn restart(&self) {
        let loaded_ver = self.schema_ver_getter.as_ref().map(|get| get());
        self.restart_inner(loaded_ver);
    }

    /// Restarts the validator using an explicit loaded schema version (for callers without
    /// a domain version callback).
    // glue: Restart helper with explicit loaded version
    pub fn restart_at(&self, loaded_ver: i64) {
        self.restart_inner(Some(loaded_ver));
    }

    // go-part: schemaValidator.Restart
    fn restart_inner(&self, loaded_ver: Option<i64>) {
        let mut inner = self.inner.write().unwrap_or_else(|e| e.into_inner());
        if inner.emit_metrics {
            tidb_metrics::load_schema_inc(tidb_metrics::SCHEMA_VALIDATOR_RESTART);
        }
        if inner.emit_logs {
            tidb_base::log_info!("the schema validator restarts");
        }
        inner.is_started = true;
        if let Some(ver) = loaded_ver {
            // When this instance reconnects PD, record the latest schema version after mustReload(),
            // to prevent write txns using a stale schema version by aborting them before commit.
            inner.restart_schema_ver = ver;
        }
    }

    /// `Reset` resets `SchemaValidator` to initial state.
    // go: schemaValidator.Reset L1
    pub fn reset(&self) {
        let mut inner = self.inner.write().unwrap_or_else(|e| e.into_inner());
        if inner.emit_metrics {
            tidb_metrics::load_schema_inc(tidb_metrics::SCHEMA_VALIDATOR_RESET);
        }
        inner.is_started = true;
        inner.latest_schema_ver = 0;
        inner.delta_schema_infos.clear();
        inner.restart_schema_ver = 0;
    }

    /// Clears the lease expiry so only a subsequent [`Self::update`] renews it.
    // glue: ADR 0005 joining guard after re-registration
    pub fn forget_lease(&self) {
        let mut inner = self.inner.write().unwrap_or_else(|e| e.into_inner());
        inner.latest_schema_expire = None;
    }

    /// Returns the TSO (`lease_grant_ts`) of the most recent successful schema reload, or `0`
    /// before the first reload completes.
    // glue: synced schema TSO watermark for external read-ts schema-lag classification
    pub fn synced_ts(&self) -> u64 {
        let inner = self.inner.read().unwrap_or_else(|e| e.into_inner());
        inner.latest_synced_ts
    }

    /// `Update` renews the schema lease and records delta schema changes when the version advances.
    // go: schemaValidator.Update L1
    pub fn update(
        &self,
        lease_grant_ts: u64,
        old_ver: i64,
        curr_ver: i64,
        change: Option<&RelatedSchemaChange>,
    ) {
        self.update_with_requested_at(lease_grant_ts, Instant::now(), old_ver, curr_ver, change);
    }

    /// `Update` with an explicit local monotonic `requested_at` timestamp (when the reload
    /// requested its TSO).
    // go-part: schemaValidator.Update
    pub fn update_with_requested_at(
        &self,
        lease_grant_ts: u64,
        requested_at: Instant,
        old_ver: i64,
        curr_ver: i64,
        change: Option<&RelatedSchemaChange>,
    ) {
        let (flashback_killer, flashback_count) = {
            let mut inner = self.inner.write().unwrap_or_else(|e| e.into_inner());
            if !inner.is_started {
                if inner.emit_logs {
                    tidb_base::log_info!("the schema validator stopped before updating");
                }
                return;
            }

            // Renew the lease.
            inner.latest_schema_ver = curr_ver;
            inner.latest_synced_ts = lease_grant_ts;
            let lease_grant_time = tidb_kv::txn::get_time_from_ts(lease_grant_ts);
            let effective_lease = self.lease.saturating_sub(Duration::from_millis(1));
            let lease_expire = lease_grant_time
                .checked_add(effective_lease)
                .unwrap_or(lease_grant_time);
            let expire_unix_secs = lease_expire
                .duration_since(UNIX_EPOCH)
                .map_or(0.0, |d| d.as_secs() as f64);
            inner.latest_schema_expire = Some(Expire {
                ts_time: lease_expire,
                local: requested_at + effective_lease,
            });
            if inner.emit_metrics {
                tidb_metrics::lease_expire_time_set(expire_unix_secs);
            }

            // Update the schema deltaItem information.
            let mut flashback_count = 0usize;
            if curr_ver != old_ver {
                inner.enqueue(curr_ver, change);
                let (tbl_ids, action_types): (&[i64], &[u64]) = match change {
                    Some(c) => (c.phy_tbl_ids.as_slice(), c.action_types.as_slice()),
                    None => (&[], &[]),
                };
                for &ac in action_types {
                    if ac == tidb_model::ActionUnlockTable.0 as u64 {
                        // Go calls `s.do.Store().GetMemCache().Delete(tblIDs[idx])`.
                        // Read-only tidb-rs has no table-lock mem_cache (X / no-op).
                    }
                    if ac == tidb_model::ActionFlashbackCluster.0 as u64 {
                        flashback_count += 1;
                    }
                }
                if inner.emit_logs {
                    tidb_base::log_debug!(
                        "update schema validator",
                        "oldVer" => old_ver,
                        "currVer" => curr_ver,
                        "changedTableIDs" => tbl_ids,
                        "changedActionTypes" => action_types,
                    );
                }
            }

            let killer = if flashback_count > 0 {
                inner.flashback_killer.as_ref().map(Arc::clone)
            } else {
                None
            };
            (killer, flashback_count)
        };

        if let Some(kill) = flashback_killer {
            for _ in 0..flashback_count {
                kill();
            }
        }
    }

    /// `IsLeaseExpired` checks whether the current lease has expired against wall clock time.
    // go: schemaValidator.IsLeaseExpired L1
    pub fn is_lease_expired(&self) -> bool {
        let inner = self.inner.read().unwrap_or_else(|e| e.into_inner());
        inner
            .latest_schema_expire
            .is_none_or(|e| SystemTime::now() > e.ts_time)
    }

    /// Monotonic local-clock lease expiry check at `now` (for callers without a TSO).
    // glue: monotonic local-clock expiry check
    pub fn is_lease_expired_at(&self, now: Instant) -> bool {
        let inner = self.inner.read().unwrap_or_else(|e| e.into_inner());
        inner.latest_schema_expire.is_none_or(|e| now > e.local)
    }
}

impl SchemaValidatorInner {
    /// `isRelatedTablesChanged` returns whether `table_ids` changed between `curr_ver` and the
    /// latest schema version. Must be called under `SchemaValidator`'s lock.
    // go: schemaValidator.isRelatedTablesChanged L1
    fn is_related_tables_changed(&self, curr_ver: i64, table_ids: &[i64]) -> bool {
        if self.delta_schema_infos.is_empty() {
            if self.emit_metrics {
                tidb_metrics::load_schema_inc(tidb_metrics::SCHEMA_VALIDATOR_CACHE_EMPTY);
            }
            if self.emit_logs {
                tidb_base::log_info!("schema change history is empty", "currVer" => curr_ver);
            }
            return true;
        }
        let newer_deltas = self.find_newer_deltas(curr_ver);
        if newer_deltas.len() == self.delta_schema_infos.len() {
            if self.emit_metrics {
                tidb_metrics::load_schema_inc(tidb_metrics::SCHEMA_VALIDATOR_CACHE_MISS);
            }
            if self.emit_logs {
                let deltas_json = encode_deltas_json(newer_deltas);
                tidb_base::log_info!(
                    "the schema version is much older than the latest version",
                    "currVer" => curr_ver,
                    "latestSchemaVer" => self.latest_schema_ver,
                    "deltas" => LogValue::JsonBytes(&deltas_json),
                );
            }
            return true;
        }

        let mut changed_tbl_map: HashMap<i64, u64> = HashMap::new();
        let mut changed_schema_vers: Vec<i64> = Vec::new();
        for item in newer_deltas {
            let mut affected = false;
            for (i, &tbl_id) in item.related_ids.iter().enumerate() {
                for &related_tbl_id in table_ids {
                    if tbl_id == related_tbl_id || related_tbl_id == -1 {
                        // If actionType >= 64, the left shift evaluates to 0 as in Go.
                        let act = item.related_actions.get(i).copied().unwrap_or(0);
                        let bit = if act < 64 { 1u64 << act } else { 0 };
                        *changed_tbl_map.entry(tbl_id).or_insert(0) |= bit;
                        affected = true;
                    }
                }
            }
            if affected {
                changed_schema_vers.push(item.schema_version);
            }
        }
        if !changed_tbl_map.is_empty() {
            if self.emit_logs {
                let mut tbl_ids: Vec<i64> = changed_tbl_map.keys().copied().collect();
                tbl_ids.sort_unstable();
                tidb_base::log_info!(
                    "schema of tables in the transaction are changed",
                    "conflicted table IDs" => tbl_ids.as_slice(),
                    "transaction schema" => curr_ver,
                    "schema versions that changed the tables" => changed_schema_vers.as_slice(),
                );
            }
            return true;
        }
        false
    }

    // go: schemaValidator.findNewerDeltas L1
    fn find_newer_deltas(&self, curr_ver: i64) -> &[DeltaSchemaInfo] {
        let q = &self.delta_schema_infos;
        let mut pos = q.len();
        for i in (0..q.len()).rev() {
            if q[i].schema_version <= curr_ver {
                break;
            }
            pos = i;
        }
        &q[pos..]
    }
}

impl SchemaValidator {
    /// `Check` checks schema validity for using `schema_ver` and `related_physical_table_ids`
    /// at timestamp `txn_ts`.
    // go: schemaValidator.Check L1
    pub fn check(
        &self,
        txn_ts: u64,
        schema_ver: i64,
        related_physical_table_ids: Option<&[i64]>,
        need_check_schema: bool,
    ) -> (Option<RelatedSchemaChange>, CheckResult) {
        let enable_mdl = EnableMDL.load(Ordering::SeqCst);
        let t = tidb_kv::txn::get_time_from_ts(txn_ts);
        self.check_inner(
            schema_ver,
            related_physical_table_ids,
            need_check_schema,
            enable_mdl,
            |e| t > e.ts_time,
        )
    }

    /// Local-clock variant of [`Self::check`] for reads without a TSO (e.g. MaxTS point gets).
    // glue: local-clock variant of Check
    pub fn check_now(
        &self,
        now: Instant,
        schema_ver: i64,
        related_physical_table_ids: Option<&[i64]>,
        need_check_schema: bool,
    ) -> (Option<RelatedSchemaChange>, CheckResult) {
        let enable_mdl = EnableMDL.load(Ordering::SeqCst);
        self.check_inner(
            schema_ver,
            related_physical_table_ids,
            need_check_schema,
            enable_mdl,
            |e| now > e.local,
        )
    }

    /// TSO-based check with an explicit `enable_mdl` flag (used by `poc-domain` under ADR 0005).
    // glue: Check variant with explicit MDL state for poc-domain wrapper
    pub fn check_with_mdl(
        &self,
        txn_ts: u64,
        schema_ver: i64,
        related_physical_table_ids: Option<&[i64]>,
        need_check_schema: bool,
        enable_mdl: bool,
    ) -> (Option<RelatedSchemaChange>, CheckResult) {
        let t = tidb_kv::txn::get_time_from_ts(txn_ts);
        self.check_inner(
            schema_ver,
            related_physical_table_ids,
            need_check_schema,
            enable_mdl,
            |e| t > e.ts_time,
        )
    }

    /// Local-clock check with an explicit `enable_mdl` flag (used by `poc-domain` under ADR 0005).
    // glue: check_now variant with explicit MDL state for poc-domain wrapper
    pub fn check_now_with_mdl(
        &self,
        now: Instant,
        schema_ver: i64,
        related_physical_table_ids: Option<&[i64]>,
        need_check_schema: bool,
        enable_mdl: bool,
    ) -> (Option<RelatedSchemaChange>, CheckResult) {
        self.check_inner(
            schema_ver,
            related_physical_table_ids,
            need_check_schema,
            enable_mdl,
            |e| now > e.local,
        )
    }

    // go-part: schemaValidator.Check
    fn check_inner(
        &self,
        schema_ver: i64,
        related_physical_table_ids: Option<&[i64]>,
        need_check_schema: bool,
        enable_mdl: bool,
        is_expired: impl FnOnce(&Expire) -> bool,
    ) -> (Option<RelatedSchemaChange>, CheckResult) {
        let inner = self.inner.read().unwrap_or_else(|e| e.into_inner());
        if !inner.is_started {
            if inner.emit_logs {
                tidb_base::log_info!("the schema validator stopped before checking");
            }
            return (None, CheckResult::Unknown);
        }

        if schema_ver < inner.restart_schema_ver {
            if inner.emit_logs {
                tidb_base::log_info!(
                    "the schema version is too old, TiDB and PD maybe unhealthy after the transaction started",
                    "schemaVer" => schema_ver,
                );
            }
            return (None, CheckResult::Fail);
        }

        // Schema changed, result decided by whether related tables change.
        if schema_ver < inner.latest_schema_ver {
            // When a transaction executes a DDL and got an error, it passes None for
            // related_physical_table_ids to check only the schema version.
            // When a transaction only contains DML on temporary tables, it passes Some(&[]).
            let Some(table_ids) = related_physical_table_ids else {
                if inner.emit_logs {
                    tidb_base::log_info!(
                        "the related physical table ID is empty",
                        "schemaVer" => schema_ver,
                        "latestSchemaVer" => inner.latest_schema_ver,
                    );
                }
                return (None, CheckResult::Fail);
            };

            // When disabling MDL -> enabling MDL, the old txn's needCheckSchema is true.
            // When enabling MDL -> disabling MDL, EnableMDL is false so we still check.
            if (need_check_schema || !enable_mdl)
                && inner.is_related_tables_changed(schema_ver, table_ids)
            {
                return (None, CheckResult::Fail);
            }
            return (None, CheckResult::Succ);
        }

        // Schema unchanged, maybe success or the schema validator is unavailable.
        match &inner.latest_schema_expire {
            Some(e) if !is_expired(e) => (None, CheckResult::Succ),
            _ => (None, CheckResult::Unknown),
        }
    }
}

impl SchemaValidatorInner {
    // go: schemaValidator.enqueue L1
    fn enqueue(&mut self, schema_version: i64, change: Option<&RelatedSchemaChange>) {
        let max_cnt = get_max_delta_schema_count();
        if max_cnt <= 0 {
            if self.emit_logs {
                tidb_base::log_info!("the schema validator enqueue", "delta max count" => max_cnt);
            }
            return;
        }
        let max_cnt_usize = max_cnt as usize;

        let mut delta = DeltaSchemaInfo {
            schema_version,
            related_ids: Vec::new(),
            related_actions: Vec::new(),
        };
        if let Some(c) = change {
            delta.related_ids = c.phy_tbl_ids.clone();
            delta.related_actions = c.action_types.clone();
        }
        if self.delta_schema_infos.is_empty() {
            self.delta_schema_infos.push(delta);
            return;
        }

        let last_offset = self.delta_schema_infos.len() - 1;
        // The first item is never merged so the queue covers more schema versions.
        if last_offset != 0 && contain_in(&self.delta_schema_infos[last_offset], &delta) {
            self.delta_schema_infos[last_offset] = delta;
        } else {
            self.delta_schema_infos.push(delta);
        }

        if self.delta_schema_infos.len() > max_cnt_usize {
            if self.emit_logs {
                tidb_base::log_info!(
                    "the schema validator enqueue, queue is too long",
                    "delta max count" => max_cnt,
                    "remove schema version" => self.delta_schema_infos[0].schema_version,
                );
            }
            self.delta_schema_infos.remove(0);
        }
    }
}

/// `containIn` checks whether `last_delta` is included in `cur_delta` considering table ID
/// and action type.
// go: containIn L1
fn contain_in(last_delta: &DeltaSchemaInfo, cur_delta: &DeltaSchemaInfo) -> bool {
    if last_delta.related_ids.len() > cur_delta.related_ids.len() {
        return false;
    }

    for (i, &last_tbl_id) in last_delta.related_ids.iter().enumerate() {
        let mut is_equal = false;
        let last_act = last_delta.related_actions.get(i).copied().unwrap_or(0);
        for (j, &cur_tbl_id) in cur_delta.related_ids.iter().enumerate() {
            let cur_act = cur_delta.related_actions.get(j).copied().unwrap_or(0);
            if last_tbl_id == cur_tbl_id && last_act == cur_act {
                is_equal = true;
                break;
            }
        }
        if !is_equal {
            return false;
        }
    }

    true
}

/// Serializes delta entries as compact JSON bytes matching Go `zap.Reflect("deltas", newerDeltas)`.
/// Because Go's `deltaSchemaInfo` has only unexported fields, `encoding/json` serializes each
/// element as `{}` (e.g. `[{},{}]`).
// glue: JSON encoding for DeltaSchemaInfo log field
fn encode_deltas_json(deltas: &[DeltaSchemaInfo]) -> Vec<u8> {
    let mut out = Vec::with_capacity(2 + deltas.len().saturating_mul(3));
    out.push(b'[');
    for idx in 0..deltas.len() {
        if idx > 0 {
            out.push(b',');
        }
        out.extend_from_slice(b"{}");
    }
    out.push(b']');
    out
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicUsize;

    use tidb_model::{
        ActionAddColumn, ActionCreateTable, ActionFlashbackCluster, ActionUnlockTable,
    };
    use tidb_sessionctx::variable::varsutil::set_max_delta_schema_count;

    use super::*;
    use crate::TEST_GLOBAL_LOCK;

    const LEASE: Duration = Duration::from_secs(45);

    fn ts(ms: u64) -> u64 {
        (ms << 18) | 7
    }

    fn change(ids: &[i64], actions: &[u64]) -> RelatedSchemaChange {
        RelatedSchemaChange {
            phy_tbl_ids: ids.to_vec(),
            action_types: actions.to_vec(),
        }
    }

    #[test]
    fn lease_expiry_and_renewal() {
        let _guard = TEST_GLOBAL_LOCK.blocking_lock();
        let t0 = Instant::now();
        let v = new_schema_validator(LEASE, None);
        assert!(v.is_started());
        // No lease yet.
        assert_eq!(
            v.check(ts(1_000), 0, Some(&[]), false).1,
            CheckResult::Unknown
        );
        assert!(v.is_lease_expired());
        assert!(v.is_lease_expired_at(t0));

        v.update_with_requested_at(ts(1_000), t0, 0, 10, None);
        assert_eq!(
            v.check(ts(1_000), 10, Some(&[]), false).1,
            CheckResult::Succ
        );
        assert_eq!(
            v.check(ts(1_000 + 44_999), 10, Some(&[]), false).1,
            CheckResult::Succ
        );
        // leaseExpire = grant + lease - 1ms
        assert_eq!(
            v.check(ts(1_000 + 45_000), 10, Some(&[]), false).1,
            CheckResult::Unknown
        );
        assert!(!v.is_lease_expired_at(t0 + LEASE - Duration::from_millis(2)));
        assert!(v.is_lease_expired_at(t0 + LEASE));
        assert_eq!(
            v.check_now(t0 + Duration::from_secs(44), 10, Some(&[]), false)
                .1,
            CheckResult::Succ
        );
        assert_eq!(
            v.check_now(t0 + LEASE, 10, Some(&[]), false).1,
            CheckResult::Unknown
        );

        // Renewing with same version extends lease without enqueueing a duplicate delta.
        v.update_with_requested_at(ts(30_000), t0 + Duration::from_secs(29), 10, 10, None);
        assert_eq!(
            v.check(ts(1_000 + 45_000), 10, Some(&[]), false).1,
            CheckResult::Succ
        );
        assert!(!v.is_lease_expired_at(t0 + LEASE));
    }

    #[test]
    fn stop_restart_reset_and_metrics() {
        let _guard = TEST_GLOBAL_LOCK.blocking_lock();
        let loaded = Arc::new(std::sync::atomic::AtomicI64::new(12));
        let loaded_getter = Arc::clone(&loaded);
        let v = new_schema_validator(
            LEASE,
            Some(Arc::new(move || loaded_getter.load(Ordering::SeqCst))),
        );

        let stop_before = tidb_metrics::load_schema_total(tidb_metrics::SCHEMA_VALIDATOR_STOP);
        let restart_before =
            tidb_metrics::load_schema_total(tidb_metrics::SCHEMA_VALIDATOR_RESTART);
        let reset_before = tidb_metrics::load_schema_total(tidb_metrics::SCHEMA_VALIDATOR_RESET);

        v.update(
            ts(1_000),
            0,
            10,
            Some(&change(&[1], &[ActionCreateTable.0 as u64])),
        );
        v.stop();
        assert!(!v.is_started());
        assert_eq!(
            tidb_metrics::load_schema_total(tidb_metrics::SCHEMA_VALIDATOR_STOP),
            stop_before + 1
        );
        assert_eq!(
            v.check(ts(1_000), 10, Some(&[]), false).1,
            CheckResult::Unknown
        );
        // Updates while stopped are ignored.
        v.update(ts(2_000), 10, 11, None);
        assert_eq!(
            v.check(ts(2_000), 11, Some(&[]), false).1,
            CheckResult::Unknown
        );

        // Restart records loaded version (12) as restart_schema_ver.
        v.restart();
        assert!(v.is_started());
        assert_eq!(
            tidb_metrics::load_schema_total(tidb_metrics::SCHEMA_VALIDATOR_RESTART),
            restart_before + 1
        );
        v.update(ts(3_000), 11, 12, None);
        assert_eq!(
            v.check(ts(3_000), 11, Some(&[1]), false).1,
            CheckResult::Fail
        );
        assert_eq!(
            v.check(ts(3_000), 12, Some(&[1]), false).1,
            CheckResult::Succ
        );

        // Reset clears restart_schema_ver and delta queue.
        v.reset();
        assert_eq!(
            tidb_metrics::load_schema_total(tidb_metrics::SCHEMA_VALIDATOR_RESET),
            reset_before + 1
        );
        assert_eq!(
            v.check(ts(3_000), 11, Some(&[1]), false).1,
            CheckResult::Succ
        );
    }

    #[test]
    fn delta_queue_merge_and_eviction_follow_go() {
        let _guard = TEST_GLOBAL_LOCK.blocking_lock();
        let prev_max = get_max_delta_schema_count();
        set_max_delta_schema_count(3);

        let v = new_schema_validator(LEASE, None);
        // Item 0 is never merged even when item 1 is a superset of item 0.
        let c1 = change(&[1], &[ActionAddColumn.0 as u64]);
        let c2 = change(
            &[1, 2],
            &[ActionAddColumn.0 as u64, ActionCreateTable.0 as u64],
        );
        let c3 = change(
            &[1, 2, 3],
            &[
                ActionAddColumn.0 as u64,
                ActionCreateTable.0 as u64,
                ActionAddColumn.0 as u64,
            ],
        );
        v.update(ts(1_000), 0, 1, Some(&c1));
        v.update(ts(2_000), 1, 2, Some(&c2));
        {
            let inner = v.inner.read().unwrap();
            assert_eq!(inner.delta_schema_infos.len(), 2, "index 0 is never merged");
            assert_eq!(inner.delta_schema_infos[0].schema_version, 1);
            assert_eq!(inner.delta_schema_infos[1].schema_version, 2);
        }
        // Item 2 is a superset of item 1 (index 1 != 0), so index 1 is merged in place.
        v.update(ts(3_000), 2, 3, Some(&c3));
        {
            let inner = v.inner.read().unwrap();
            assert_eq!(inner.delta_schema_infos.len(), 2);
            assert_eq!(inner.delta_schema_infos[1].schema_version, 3);
        }
        // Non-superset appends; exceeding max_cnt (3) evicts index 0.
        v.update(
            ts(4_000),
            3,
            4,
            Some(&change(&[10], &[ActionAddColumn.0 as u64])),
        );
        v.update(
            ts(5_000),
            4,
            5,
            Some(&change(&[20], &[ActionAddColumn.0 as u64])),
        );
        {
            let inner = v.inner.read().unwrap();
            assert_eq!(inner.delta_schema_infos.len(), 3);
            assert_eq!(inner.delta_schema_infos[0].schema_version, 3);
            assert_eq!(inner.delta_schema_infos[1].schema_version, 4);
            assert_eq!(inner.delta_schema_infos[2].schema_version, 5);
        }

        // max_cnt <= 0 skips enqueue completely.
        set_max_delta_schema_count(0);
        v.reset();
        v.update(ts(6_000), 5, 6, Some(&c1));
        assert!(v.inner.read().unwrap().delta_schema_infos.is_empty());

        set_max_delta_schema_count(prev_max);
    }

    #[test]
    fn related_tables_conflict_cache_empty_miss_and_sentinels() {
        let _guard = TEST_GLOBAL_LOCK.blocking_lock();
        let prev_mdl = EnableMDL.swap(false, Ordering::SeqCst);
        let prev_max = get_max_delta_schema_count();
        set_max_delta_schema_count(1024);

        let v = new_schema_validator(LEASE, None);

        // Cache empty: when delta queue is empty and schema_ver < latest_schema_ver, fails.
        set_max_delta_schema_count(0);
        let empty_before =
            tidb_metrics::load_schema_total(tidb_metrics::SCHEMA_VALIDATOR_CACHE_EMPTY);
        v.update(
            ts(1_000),
            0,
            5,
            Some(&change(&[10], &[ActionAddColumn.0 as u64])),
        );
        assert_eq!(
            v.check(ts(1_000), 4, Some(&[99]), true).1,
            CheckResult::Fail
        );
        assert_eq!(
            tidb_metrics::load_schema_total(tidb_metrics::SCHEMA_VALIDATOR_CACHE_EMPTY),
            empty_before + 1
        );

        // Populate delta queue with versions 10, 11, 12.
        set_max_delta_schema_count(1024);
        v.reset();
        v.update(
            ts(1_000),
            0,
            10,
            Some(&change(&[100], &[ActionCreateTable.0 as u64])),
        );
        v.update(
            ts(2_000),
            10,
            11,
            Some(&change(&[200], &[ActionAddColumn.0 as u64])),
        );
        v.update(ts(3_000), 11, 12, Some(&change(&[300], &[100]))); // action >= 64 must not panic

        // Cache miss: currVer=9 is older than all deltas [10, 11, 12].
        let miss_before =
            tidb_metrics::load_schema_total(tidb_metrics::SCHEMA_VALIDATOR_CACHE_MISS);
        assert_eq!(
            v.check(ts(3_000), 9, Some(&[999]), true).1,
            CheckResult::Fail
        );
        assert_eq!(
            tidb_metrics::load_schema_total(tidb_metrics::SCHEMA_VALIDATOR_CACHE_MISS),
            miss_before + 1
        );

        // None related_physical_table_ids -> Fail when schema changed.
        assert_eq!(v.check(ts(3_000), 10, None, false).1, CheckResult::Fail);

        // Unrelated table passes; related table fails; action >= 64 table fails safely.
        assert_eq!(
            v.check(ts(3_000), 10, Some(&[999]), true).1,
            CheckResult::Succ
        );
        assert_eq!(
            v.check(ts(3_000), 10, Some(&[200]), true).1,
            CheckResult::Fail
        );
        assert_eq!(
            v.check(ts(3_000), 10, Some(&[300]), true).1,
            CheckResult::Fail
        );

        // Empty slice (&[]) = temp-table-only DML -> passes even with newer deltas.
        assert_eq!(v.check(ts(3_000), 10, Some(&[]), true).1, CheckResult::Succ);

        // Transaction sentinel -1 conflicts with any changed table.
        assert_eq!(
            v.check(ts(3_000), 10, Some(&[-1]), true).1,
            CheckResult::Fail
        );

        // MDL enabled + need_check_schema=false skips delta check.
        EnableMDL.store(true, Ordering::SeqCst);
        assert_eq!(
            v.check(ts(3_000), 10, Some(&[200]), false).1,
            CheckResult::Succ
        );
        // But need_check_schema=true still checks deltas even when MDL is enabled.
        assert_eq!(
            v.check(ts(3_000), 10, Some(&[200]), true).1,
            CheckResult::Fail
        );

        // Go only matches `tblID == relatedTblID || relatedTblID == -1`: a flashback delta
        // carrying `phy_tbl_ids = [-1]` does NOT conflict with concrete table IDs (e.g. [999]),
        // whereas a transaction passing the untracked-tables sentinel `[-1]` does conflict.
        v.update(
            ts(4_000),
            12,
            13,
            Some(&change(&[-1], &[ActionFlashbackCluster.0 as u64])),
        );
        assert_eq!(
            v.check(ts(4_000), 12, Some(&[999]), true).1,
            CheckResult::Succ
        );
        assert_eq!(
            v.check(ts(4_000), 12, Some(&[-1]), true).1,
            CheckResult::Fail
        );
        assert_eq!(v.check(ts(4_000), 12, Some(&[]), true).1, CheckResult::Succ);

        set_max_delta_schema_count(prev_max);
        EnableMDL.store(prev_mdl, Ordering::SeqCst);
    }

    #[test]
    fn update_invokes_flashback_killer_outside_lock_and_ignores_unlock_table() {
        let _guard = TEST_GLOBAL_LOCK.blocking_lock();
        let v = Arc::new(new_schema_validator(LEASE, None));
        let kills = Arc::new(AtomicUsize::new(0));
        let kills_cb = Arc::clone(&kills);
        let v_cb = Arc::clone(&v);
        v.set_flashback_killer(Arc::new(move || {
            // Must not deadlock when inspecting the validator inside the callback.
            assert!(v_cb.is_started());
            kills_cb.fetch_add(1, Ordering::SeqCst);
        }));

        // ActionUnlockTable is a safe no-op; ActionFlashbackCluster invokes the callback.
        let ch = change(
            &[42, -1],
            &[ActionUnlockTable.0 as u64, ActionFlashbackCluster.0 as u64],
        );
        v.update(ts(1_000), 0, 1, Some(&ch));
        assert_eq!(kills.load(Ordering::SeqCst), 1);

        // Same version does not re-trigger the callback.
        v.update(ts(2_000), 1, 1, Some(&ch));
        assert_eq!(kills.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn contain_in_checks_table_and_action_pairs() {
        let a = DeltaSchemaInfo {
            schema_version: 1,
            related_ids: vec![1, 2],
            related_actions: vec![3, 4],
        };
        let b = DeltaSchemaInfo {
            schema_version: 2,
            related_ids: vec![2, 1, 5],
            related_actions: vec![4, 3, 6],
        };
        let c = DeltaSchemaInfo {
            schema_version: 2,
            related_ids: vec![2, 1, 5],
            related_actions: vec![9, 3, 6],
        };
        assert!(contain_in(&a, &b));
        assert!(!contain_in(&b, &a));
        assert!(!contain_in(&a, &c));
    }

    #[test]
    fn set_emit_metrics_false_suppresses_prometheus_updates() {
        let _guard = TEST_GLOBAL_LOCK.blocking_lock();
        let prev_max = get_max_delta_schema_count();
        set_max_delta_schema_count(1024);

        let v = new_schema_validator(LEASE, None);
        v.set_emit_metrics(false);

        tidb_metrics::lease_expire_time_set(12345.0);
        let stop_before = tidb_metrics::load_schema_total(tidb_metrics::SCHEMA_VALIDATOR_STOP);
        let restart_before =
            tidb_metrics::load_schema_total(tidb_metrics::SCHEMA_VALIDATOR_RESTART);
        let reset_before = tidb_metrics::load_schema_total(tidb_metrics::SCHEMA_VALIDATOR_RESET);
        let empty_before =
            tidb_metrics::load_schema_total(tidb_metrics::SCHEMA_VALIDATOR_CACHE_EMPTY);
        let miss_before =
            tidb_metrics::load_schema_total(tidb_metrics::SCHEMA_VALIDATOR_CACHE_MISS);

        v.update(
            ts(1_000),
            0,
            10,
            Some(&change(&[1], &[ActionAddColumn.0 as u64])),
        );
        assert_eq!(
            v.check(ts(1_000), 10, Some(&[1]), true).1,
            CheckResult::Succ
        );
        // Cache miss on older version 5.
        assert_eq!(v.check(ts(1_000), 5, Some(&[1]), true).1, CheckResult::Fail);

        // Cache empty when max_cnt = 0.
        set_max_delta_schema_count(0);
        v.reset();
        v.update(
            ts(2_000),
            0,
            11,
            Some(&change(&[1], &[ActionAddColumn.0 as u64])),
        );
        assert_eq!(
            v.check(ts(2_000), 10, Some(&[1]), true).1,
            CheckResult::Fail
        );

        // Stop & restart still transition state without incrementing metrics.
        v.stop();
        assert!(!v.is_started());
        v.restart_at(11);
        assert!(v.is_started());

        assert_eq!(tidb_metrics::lease_expire_time(), 12345.0);
        assert_eq!(
            tidb_metrics::load_schema_total(tidb_metrics::SCHEMA_VALIDATOR_STOP),
            stop_before
        );
        assert_eq!(
            tidb_metrics::load_schema_total(tidb_metrics::SCHEMA_VALIDATOR_RESTART),
            restart_before
        );
        assert_eq!(
            tidb_metrics::load_schema_total(tidb_metrics::SCHEMA_VALIDATOR_RESET),
            reset_before
        );
        assert_eq!(
            tidb_metrics::load_schema_total(tidb_metrics::SCHEMA_VALIDATOR_CACHE_EMPTY),
            empty_before
        );
        assert_eq!(
            tidb_metrics::load_schema_total(tidb_metrics::SCHEMA_VALIDATOR_CACHE_MISS),
            miss_before
        );

        set_max_delta_schema_count(prev_max);
    }
}
