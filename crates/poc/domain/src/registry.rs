//! The node's schema-sync state shared by the sync loop and the sessions: the newest loaded
//! schema, the health state machine that decides whether statements may use it ("synced
//! mode"), and the registry of in-flight synced statements the MDL protocol drains.
//!
//! Everything here is synchronous and takes the current [`Instant`] as an argument, so the
//! state machine and the drain logic are unit-tested without a cluster.

use parking_lot::Mutex;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::time::Duration;
use std::time::Instant;

use tidb_meta::InfoSchema;

use crate::min_start_ts::MinStartTsTracker;
use crate::schema_validator::CheckResult;
use crate::schema_validator::SchemaCheckError;
use crate::schema_validator::SchemaCheckRetry;
use crate::schema_validator::SchemaValidator;

/// Default schema lease for `tidb-rs` (matching Go TiDB v8.5.8 `DefSchemaLease = 45s`; owner
/// decision 2026-12-02 replacing D5's 15s default, reloaded every 15s).
pub const DEF_SCHEMA_LEASE: Duration = tidb_domain::DEFAULT_SCHEMA_LEASE;

/// Bounds of the health state machine.
#[derive(Clone, Copy, Debug)]
pub struct Limits {
    /// The schema lease (Go: `--lease`): statements may use the cached schema while the last
    /// successful reload is at most this long ago, measured in TSO ([`SchemaValidator`]).
    pub schema_lease: Duration,
    /// The node deregisters when it has completed no reload + MDL cycle for this long, or has
    /// lagged `global_schema_version` for this long. Must not be shorter than
    /// `schema_lease` (see [`Limits::check`]).
    pub max_staleness: Duration,
    /// Synced mode (and accepting a synced statement's result) needs the etcd lease to be
    /// proven alive for at least this much longer.
    pub lease_margin: Duration,
    /// How long a synced statement whose read TS is past the schema lease waits for a reload
    /// before it falls back to the ADR 0003 path (Go: `SchemaOutOfDateRetry*`).
    pub schema_check_retry: SchemaCheckRetry,
}

impl Default for Limits {
    fn default() -> Self {
        Limits {
            schema_lease: DEF_SCHEMA_LEASE,
            max_staleness: DEF_SCHEMA_LEASE,
            lease_margin: Duration::from_secs(3),
            schema_check_retry: SchemaCheckRetry::default(),
        }
    }
}

impl Limits {
    /// The node must stop admitting statements before it deregisters, and stay registered
    /// while it admits them: once it is deregistered the DDL owner no longer waits for it, so
    /// a statement on the cached schema could see data two schema versions ahead. Admission
    /// lasts at most one lease after the last reload, deregistration comes `max_staleness`
    /// after the last cycle, so `max_staleness` must be at least the lease.
    pub fn check(&self) -> Result<(), String> {
        if self.schema_lease.is_zero() {
            return Err("the schema lease must be greater than 0".to_owned());
        }
        if self.max_staleness < self.schema_lease {
            return Err(format!(
                "schema-sync max staleness ({:?}) must not be shorter than the schema lease ({:?})",
                self.max_staleness, self.schema_lease
            ));
        }
        Ok(())
    }
}

/// A pending DDL job step from `mysql.tidb_mdl_info` (Go: `jobsVerMap` / `jobsIDsMap`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MdlJob {
    pub job_id: i64,
    /// The schema version this step needs every node to reach.
    pub version: i64,
    /// Tables the job touches.
    pub table_ids: Vec<i64>,
}

impl MdlJob {
    /// `table_ids` as stored (comma-separated ids, Go: `util.Str2Int64Map`). Unparsable parts
    /// are skipped, as Go does.
    pub fn parse_table_ids(s: &str) -> Vec<i64> {
        s.split(',').filter_map(|p| p.trim().parse().ok()).collect()
    }
}

/// Health inputs. See [`Health::admissible`] and [`Health::should_deregister`].
#[derive(Clone, Debug)]
pub(crate) struct Health {
    /// When the current registration completed; `None` while not registered.
    registered_at: Option<Instant>,
    /// The lease is alive at least until then (keepalive send time + granted TTL).
    lease_deadline: Option<Instant>,
    /// Start of the newest full cycle (reload + MDL report) that *started* after the current
    /// registration. A reload at a TSO taken after registering is what makes the owner's
    /// later waits include this node (see the ADR), so earlier cycles do not count.
    cycle_ok_at: Option<Instant>,
    /// Whether this node has completed at least one full synced cycle since startup. Once
    /// synced, reads that Go serves on its cached `InfoSchema` (autocommit MaxTS point gets,
    /// new-stack reads) keep serving across schema-lease expiry while registered, and across
    /// PD/etcd outages (`deregistered_on_pd_loss`), until `SafePointCache::check_visibility`
    /// expires (~99s), matching Go v8.5.8 (owner decision 2026-12-02).
    ever_synced: bool,
    /// Whether the most recent deregistration happened because PD/etcd was unreachable rather
    /// than a local self-deregistration while PD/etcd was healthy. While `true`, no DDL can
    /// commit without PD/etcd, so cached reads keep serving until `SafePointCache` expires;
    /// when `false` after deregistration, the DDL owner is free to advance schemas past this
    /// node, so cached reads must fall back to ADR 0003 at a fresh TSO.
    deregistered_on_pd_loss: bool,
    /// Newest `global_schema_version` seen in etcd.
    global_seen: i64,
    /// Since when the loaded version has been below `global_seen`.
    behind_since: Option<Instant>,
    /// The schema lease (Go: `do.SchemaValidator`).
    validator: SchemaValidator,
}

impl Health {
    fn new(limits: &Limits) -> Health {
        Health {
            registered_at: None,
            lease_deadline: None,
            cycle_ok_at: None,
            ever_synced: false,
            deregistered_on_pd_loss: false,
            global_seen: 0,
            behind_since: None,
            validator: SchemaValidator::new(limits.schema_lease),
        }
    }

    /// Whether reads that do not check the schema lease in Go v8.5.8 (autocommit MaxTS point
    /// gets, new-stack reads) may safely use the cached `InfoSchema`: initial sync has
    /// completed, and either the node is still registered (DDL owner waits for it) or it
    /// deregistered because PD/etcd was unreachable (no DDL can commit without PD/etcd).
    ///
    /// Returns `false` after a local self-deregistration while PD/etcd is healthy (e.g.
    /// stalled sync loop or lagging `global_schema_version`), because the DDL owner no longer
    /// waits for this node and cluster DDL can commit ahead of the cached schema.
    pub(crate) fn can_serve_cached_read(&self) -> bool {
        self.ever_synced && (self.registered_at.is_some() || self.deregistered_on_pd_loss)
    }

    fn lease_ok(&self, now: Instant, limits: &Limits) -> bool {
        self.lease_deadline
            .is_some_and(|d| now + limits.lease_margin < d)
    }

    fn behind_too_long(&self, now: Instant, limits: &Limits) -> bool {
        self.behind_since
            .is_some_and(|t| now >= t + limits.max_staleness)
    }

    /// Whether a statement may start in synced mode now: the node is registered with its
    /// etcd lease proven alive, has completed a cycle since registering, and the schema lease
    /// has not expired (Go admits statements on the cached schema the same way, and checks
    /// the lease with `SchemaValidator`). A slow or failing reload therefore does not stop
    /// admission until the lease runs out (#136).
    ///
    /// Admission also requires that the node is not about to deregister, so the admission
    /// window always lies inside the registration window (see [`Limits::check`]).
    pub(crate) fn admissible(&self, now: Instant, limits: &Limits) -> bool {
        self.not_admissible(now, limits).is_none()
    }

    /// Why a statement may not start in synced mode now ([`Health::admissible`]), `None`
    /// when it may.
    fn not_admissible(&self, now: Instant, limits: &Limits) -> Option<&'static str> {
        if self.registered_at.is_none() {
            return Some("not registered");
        }
        if !self.lease_ok(now, limits) {
            return Some("etcd lease not proven alive");
        }
        if self.cycle_ok_at.is_none() {
            return Some("no full cycle since registering");
        }
        if !self.validator.is_started() {
            return Some("schema validator stopped");
        }
        if self.validator.is_lease_expired(now) {
            return Some("schema lease expired");
        }
        if self.should_deregister(now, limits) {
            return Some("about to deregister");
        }
        None
    }

    /// Whether the node must give up its registration so that DDL is not blocked by it: the
    /// etcd lease is (nearly) gone, or the sync loop has made no progress for `max_staleness`,
    /// or it has lagged the global version for that long. `max_staleness` is not shorter than
    /// the schema lease, so a reload that fails for less than a lease (a meta-region leader
    /// election, #136) neither deregisters the node nor stops admission.
    pub(crate) fn should_deregister(&self, now: Instant, limits: &Limits) -> bool {
        let Some(registered_at) = self.registered_at else {
            return false;
        };
        let progress = self
            .cycle_ok_at
            .map_or(registered_at, |t| t.max(registered_at));
        !self.lease_ok(now, limits)
            || now >= progress + limits.max_staleness
            || self.behind_too_long(now, limits)
    }
}

/// One in-flight synced statement.
#[derive(Clone, Debug)]
struct Entry {
    /// Version of the schema the statement uses.
    version: i64,
    /// Registration epoch it was admitted in.
    epoch: u64,
    /// Tables it reads; `None` (all tables) until planned.
    tables: Option<Vec<i64>>,
}

struct State {
    schema: Option<Arc<InfoSchema>>,
    health: Health,
    /// Incremented on every deregistration: statements admitted under an older epoch may no
    /// longer return results, and no longer hold back MDL reports.
    epoch: u64,
    entries: HashMap<u64, Entry>,
    /// Active explicit/autocommit-0 read-only transaction table locks (`txn_id -> {table_id -> oldest schema_ver}`), `#549` #1.
    txn_locks: HashMap<u64, HashMap<i64, i64>>,
    next_id: u64,
    /// The ported domain's (the new stack's) last reload failed, and none has succeeded
    /// since.
    ported_reload_failed: bool,
    /// Whether [`Registry::new_stack_schema_version`] last kept statements off the new
    /// stack, so that each switch between paused and running is logged once (a change of
    /// the reason while paused is not a switch).
    new_stack_paused: bool,
}

/// Counters for tests and logs.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SyncStats {
    /// Statements admitted to synced mode.
    pub admitted: u64,
    /// Synced statements whose result was discarded (deregistered or lease not proven alive
    /// when the read finished) and re-run on the fallback path.
    pub invalidated: u64,
    pub registrations: u64,
    pub deregistrations: u64,
    /// Full reloads (new schema versions installed).
    pub reloads: u64,
    /// `all_schema_by_job_versions` reports written.
    pub mdl_reports: u64,
    /// Switches of the new stack from running to paused
    /// ([`Registry::new_stack_schema_version`]; each one is logged).
    pub new_stack_pauses: u64,
}

/// Shared schema-sync state.
pub struct Registry {
    limits: Limits,
    state: Mutex<State>,
    min_start_ts: Arc<MinStartTsTracker>,
    invalidated: AtomicU64,
    admitted: AtomicU64,
    counters: Mutex<SyncStats>,
}

/// A statement admitted to synced mode: the schema to use and its registry entry.
pub struct Admission {
    pub schema: Arc<InfoSchema>,
    pub guard: StmtGuard,
}

/// Registry entry of an in-flight synced statement; removed on drop. Keep it until the
/// statement's response has been written (Go holds the MDL until the statement ends).
pub struct StmtGuard {
    registry: Arc<Registry>,
    id: u64,
    epoch: u64,
    /// Version of the schema the statement uses.
    version: i64,
}

/// Registry entry of an open explicit read-only transaction holding metadata locks across statements
/// (`BEGIN` / `START TRANSACTION` / lazy `autocommit = 0`, `#549` #1); removed automatically on drop.
pub struct TxnMdlGuard {
    registry: Arc<Registry>,
    id: u64,
}

impl TxnMdlGuard {
    /// Records `table_id` locked at `schema_ver` for the duration of this transaction, keeping
    /// the oldest observed version per table (matching Go `Preprocess` `RelatedTableForMDL`).
    pub fn lock_table(&self, table_id: i64, schema_ver: i64) {
        if schema_ver <= 0 {
            return;
        }
        let mut state = self.registry.lock();
        if let Some(tables) = state.txn_locks.get_mut(&self.id) {
            tables.entry(table_id).or_insert(schema_ver);
        }
    }
}

impl Drop for TxnMdlGuard {
    fn drop(&mut self) {
        self.registry.lock().txn_locks.remove(&self.id);
    }
}

/// Outcome of [`StmtGuard::check_results`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ResultCheck {
    /// The result may be returned.
    Valid,
    /// Discard the result and run the statement on the fallback (ADR 0003) path: the node
    /// left sync (deregistered, or its etcd lease is not proven alive), or the schema lease
    /// had expired at the read TS and no reload renewed it while waiting. Reads never return
    /// `ErrInfoSchemaExpired` (8027): Go's reads do not either.
    Fallback,
    /// The schema lease check failed with a definite result (Go: `ResultFail` →
    /// `ErrInfoSchemaChanged`, 8028).
    Err(SchemaCheckError),
}

impl StmtGuard {
    /// Narrow the entry to the tables the plan reads (from "all tables").
    pub fn set_tables(&self, tables: Vec<i64>) {
        let mut state = self.registry.lock();
        if let Some(e) = state.entries.get_mut(&self.id) {
            e.tables = Some(tables);
        }
    }

    /// Whether a result computed with the admitted schema may be returned: the node is
    /// still in the registration epoch it was admitted in, and the lease is proven alive now.
    /// Call it after the statement's reads have completed. If it fails, the owner may have
    /// stopped waiting for this node (or may do so before the lease margin), so the reads may
    /// have seen data two schema versions ahead; discard them.
    pub fn results_valid(&self) -> bool {
        self.results_valid_at(Instant::now())
    }

    fn results_valid_at(&self, now: Instant) -> bool {
        let state = self.registry.lock();
        let ok = state.epoch == self.epoch && state.health.lease_ok(now, &self.registry.limits);
        drop(state);
        if !ok {
            self.registry.invalidated.fetch_add(1, Ordering::Relaxed);
        }
        ok
    }

    /// Whether a MaxTS point get (`txn_ts == None`) computed with the admitted schema may be
    /// returned: the node is either still in the same registration epoch, or deregistered due
    /// to PD/etcd loss (no DDL can commit without PD/etcd). If the node self-deregistered
    /// while PD/etcd was healthy (or re-registered in a new epoch), discard the result and
    /// fall back to ADR 0003.
    fn max_ts_results_valid(&self) -> bool {
        let state = self.registry.lock();
        let ok = if state.health.registered_at.is_some() {
            state.epoch == self.epoch
        } else {
            state.health.deregistered_on_pd_loss
        };
        drop(state);
        if !ok {
            self.registry.invalidated.fetch_add(1, Ordering::Relaxed);
        }
        ok
    }

    /// The schema lease check of a TSO statement's reads at `txn_ts`. Call it after the reads
    /// have completed.
    ///
    /// `txn_ts` must be a TS fetched for this statement *after* its admission (i.e. "now");
    /// never a transaction's `start_ts` (D05.4, explicit transactions, must not pass one).
    fn schema_check_at(&self, txn_ts: u64) -> CheckResult {
        let state = self.registry.lock();
        state.health.validator.check(txn_ts, self.version)
    }

    /// Whether a result read at `txn_ts` with the admitted schema may be returned.
    ///
    /// - `txn_ts == None` (autocommit MaxTS point get): matches Go v8.5.8 (`optimistic.go:128-171`,
    ///   `common_plans.go:1450-1495`) by skipping the schema-lease check, while still fencing
    ///   against self-deregistration while PD/etcd is healthy ([`Self::max_ts_results_valid`]).
    /// - `txn_ts == Some(ts)`: checks fencing ([`StmtGuard::results_valid`]), then the schema
    ///   lease at `ts`. While the lease has expired at `ts`, waits for a reload to renew it as
    ///   Go does; if none does, returns [`ResultCheck::Fallback`] (not Go's
    ///   `ErrInfoSchemaExpired`: Go only returns it at commit, and its reads never fail with it;
    ///   the fallback path re-reads the schema at a fresh TSO and succeeds once the meta region
    ///   and TSO are available again).
    ///
    /// `txn_ts` only accepts a TS fetched for this statement after admission (i.e. "now");
    /// never a transaction's `start_ts`.
    pub async fn check_results(&self, txn_ts: Option<u64>) -> ResultCheck {
        let Some(ts) = txn_ts else {
            return if self.max_ts_results_valid() {
                ResultCheck::Valid
            } else {
                ResultCheck::Fallback
            };
        };
        let retry = self.registry.limits.schema_check_retry;
        for _ in 0..retry.times {
            if !self.results_valid() {
                return ResultCheck::Fallback;
            }
            match self.schema_check_at(ts) {
                CheckResult::Succ => return ResultCheck::Valid,
                CheckResult::Fail => return ResultCheck::Err(SchemaCheckError::Changed),
                CheckResult::Unknown => tokio::time::sleep(retry.interval).await,
            }
        }
        ResultCheck::Fallback
    }
}

impl Drop for StmtGuard {
    fn drop(&mut self) {
        self.registry.lock().entries.remove(&self.id);
    }
}

impl Registry {
    pub fn new(limits: Limits) -> Arc<Registry> {
        debug_assert!(limits.check().is_ok(), "{:?}", limits.check());
        Arc::new(Registry {
            limits,
            state: Mutex::new(State {
                schema: None,
                health: Health::new(&limits),
                epoch: 0,
                entries: HashMap::new(),
                txn_locks: HashMap::new(),
                next_id: 0,
                ported_reload_failed: false,
                new_stack_paused: false,
            }),
            min_start_ts: MinStartTsTracker::new(),
            invalidated: AtomicU64::new(0),
            admitted: AtomicU64::new(0),
            counters: Mutex::default(),
        })
    }

    /// Controls whether the registry's internal `SchemaValidator` emits structured logs.
    /// Disabled when `tidb_domain::Domain` is active so logs are not duplicated.
    pub(crate) fn set_validator_emit_logs(&self, enabled: bool) {
        self.lock().health.validator.set_emit_logs(enabled);
    }

    /// Active `start_ts` tracker reported to `/tidb/server/minstartts/<ddl_id>`.
    pub fn min_start_ts_tracker(&self) -> &Arc<MinStartTsTracker> {
        &self.min_start_ts
    }

    fn lock(&self) -> parking_lot::MutexGuard<'_, State> {
        self.state.lock()
    }

    pub fn limits(&self) -> Limits {
        self.limits
    }

    /// Admit a statement to synced mode if the node is healthy: returns the newest loaded
    /// schema and a registry entry (all tables, until [`StmtGuard::set_tables`]). Taking the
    /// schema and inserting the entry under one lock is what lets the MDL check rely on the
    /// registry: a statement either is in it, or started after the newer schema was installed.
    pub fn admit(self: &Arc<Self>, now: Instant) -> Option<Admission> {
        let mut state = self.lock();
        if !state.health.admissible(now, &self.limits) {
            return None;
        }
        let schema = state.schema.clone()?;
        let id = state.next_id;
        state.next_id += 1;
        let epoch = state.epoch;
        let version = schema.version();
        state.entries.insert(
            id,
            Entry {
                version,
                epoch,
                tables: None,
            },
        );
        drop(state);
        self.admitted.fetch_add(1, Ordering::Relaxed);
        Some(Admission {
            schema,
            guard: StmtGuard {
                registry: self.clone(),
                id,
                epoch,
                version,
            },
        })
    }

    /// Whether [`Registry::admit`] would admit now.
    pub fn admissible(&self, now: Instant) -> bool {
        self.lock().health.admissible(now, &self.limits)
    }

    /// The newest loaded schema if synced mode is available (for name resolution that
    /// needs no MDL entry, e.g. `USE` and `PREPARE`).
    pub fn schema_if_admissible(&self, now: Instant) -> Option<Arc<InfoSchema>> {
        let state = self.lock();
        if state.health.admissible(now, &self.limits) {
            state.schema.clone()
        } else {
            None
        }
    }

    /// Whether reads that do not check the schema lease in Go v8.5.8 may use the cached
    /// schema now (see [`Health::can_serve_cached_read`]).
    pub fn can_serve_cached_read(&self) -> bool {
        self.lock().health.can_serve_cached_read()
    }

    /// Admit a cached read (autocommit MaxTS point get) when [`Registry::admit`] declined
    /// (for example after the 45 s schema lease expired while still registered, or after a
    /// PD/etcd-loss deregistration).
    ///
    /// Registers an MDL [`Entry`] under the current epoch so that while this node is still
    /// registered, `jobs_ready` and `drained_below` continue to wait for the in-flight read
    /// until its [`StmtGuard`] is dropped. Does not increment `SyncStats::admitted` (which
    /// counts fully synced admissions).
    pub fn admit_cached(self: &Arc<Self>) -> Option<Admission> {
        let mut state = self.lock();
        if !state.health.can_serve_cached_read() {
            return None;
        }
        let schema = state.schema.clone()?;
        let id = state.next_id;
        state.next_id += 1;
        let epoch = state.epoch;
        let version = schema.version();
        state.entries.insert(
            id,
            Entry {
                version,
                epoch,
                tables: None,
            },
        );
        drop(state);
        Some(Admission {
            schema,
            guard: StmtGuard {
                registry: self.clone(),
                id,
                epoch,
                version,
            },
        })
    }

    /// The newest loaded schema when [`Health::can_serve_cached_read`] holds (initial sync
    /// completed, and either still registered or deregistered due to PD/etcd loss). Returns
    /// `None` after a local self-deregistration while PD/etcd is healthy so readers fall back
    /// to ADR 0003 at a fresh TSO.
    ///
    /// Matches Go v8.5.8's read path (`do.InfoSchema()`, owner decision 2026-12-02): autocommit
    /// MaxTS point gets and name resolution do not check the schema lease and keep serving on
    /// the cached schema until `SafePointCache::check_visibility` expires (~99s).
    pub fn cached_schema_for_read(&self) -> Option<Arc<InfoSchema>> {
        let state = self.lock();
        if state.health.can_serve_cached_read() {
            state.schema.clone()
        } else {
            None
        }
    }

    /// The version of the loaded schema that a statement on the new stack (the ported SQL
    /// layer) may plan with now, or why none may: the node has not completed initial sync yet,
    /// self-deregistered while PD/etcd was healthy, or the ported domain's last reload failed
    /// after the PoC reloaded. The router sends a statement to the new stack only when this
    /// version equals the new stack's InfoSchema version.
    ///
    /// Per owner decision (2026-12-02), once initial sync has completed, reads follow Go
    /// v8.5.8 (`do.InfoSchema()`, `optimistic.go:128-171`, `common_plans.go:1450-1495`): schema
    /// lease expiry (while registered) and PD/etcd outages do not fall back to the PoC/TSO
    /// path; autocommit MaxTS point gets keep serving on the cached schema until
    /// `SafePointCache::check_visibility` fails (~99s), and non-MaxTS reads fail on PD TSO
    /// timeout as in Go. Local self-deregistration while PD/etcd is healthy still pauses the
    /// new stack (`Reason::SchemaLease`) so statements fall back to ADR 0003 and see committed
    /// DDL. Each pause/resume transition is logged once.
    pub fn new_stack_schema_version(&self, _now: Instant) -> Result<i64, &'static str> {
        let mut state = self.lock();
        let r = if !state.health.ever_synced {
            Err("not registered")
        } else if !state.health.can_serve_cached_read() {
            Err("deregistered")
        } else if state.ported_reload_failed {
            Err("ported domain reload failed")
        } else {
            state
                .schema
                .as_ref()
                .map(|s| s.version())
                .ok_or("no schema loaded")
        };
        let paused = r.err();
        let switched = state.new_stack_paused != paused.is_some();
        state.new_stack_paused = paused.is_some();
        let loaded = state.schema.as_ref().map_or(0, |s| s.version());
        drop(state);
        if switched {
            match paused {
                Some(reason) => {
                    self.count(|s| s.new_stack_pauses += 1);
                    tidb_base::log_warn!(
                        "schema lease is not admissible, statements go to the PoC instead of the new stack",
                        "reason" => reason,
                        "loaded_version" => loaded,
                    );
                }
                None => tidb_base::log_info!(
                    "schema lease is admissible again, statements go to the new stack",
                    "loaded_version" => loaded,
                ),
            }
        }
        r
    }

    /// A reload of the ported domain at the timestamp of the PoC's reload succeeded (`ok`)
    /// or failed ([`Registry::new_stack_schema_version`]).
    pub(crate) fn ported_reloaded(&self, ok: bool) {
        self.lock().ported_reload_failed = !ok;
    }

    /// The newest loaded schema (healthy or not).
    pub fn schema(&self) -> Option<Arc<InfoSchema>> {
        self.lock().schema.clone()
    }

    pub fn loaded_version(&self) -> Option<i64> {
        self.lock().schema.as_ref().map(|s| s.version())
    }

    pub fn should_deregister(&self, now: Instant) -> bool {
        self.lock().health.should_deregister(now, &self.limits)
    }

    pub fn is_registered(&self) -> bool {
        self.lock().health.registered_at.is_some()
    }

    pub fn stats(&self) -> SyncStats {
        let mut s = *self.counters.lock();
        s.admitted = self.admitted.load(Ordering::Relaxed);
        s.invalidated = self.invalidated.load(Ordering::Relaxed);
        s
    }

    pub(crate) fn count(&self, f: impl FnOnce(&mut SyncStats)) {
        f(&mut self.counters.lock());
    }

    /// Install a newly loaded schema (newer versions only).
    pub(crate) fn install(&self, schema: Arc<InfoSchema>, now: Instant) {
        let mut state = self.lock();
        if state
            .schema
            .as_ref()
            .is_some_and(|s| s.version() >= schema.version())
        {
            return;
        }
        state.schema = Some(schema);
        Self::update_behind(&mut state, now);
    }

    /// A reload succeeded at the TSO `lease_grant_ts`, requested at `requested_at`; `old_ver`
    /// is the version loaded before it, and `full_load` whether it loaded a new schema (every
    /// load is a full one here). Renews the schema lease even if the version did not change.
    pub(crate) fn reloaded(
        &self,
        lease_grant_ts: u64,
        requested_at: Instant,
        old_ver: i64,
        full_load: bool,
    ) {
        let mut state = self.lock();
        let curr_ver = state.schema.as_ref().map_or(0, |s| s.version());
        let validator = &mut state.health.validator;
        if full_load {
            validator.reset();
        }
        validator.update(lease_grant_ts, requested_at, old_ver, curr_ver);
    }

    /// A `global_schema_version` value seen in etcd.
    pub(crate) fn note_global(&self, version: i64, now: Instant) {
        let mut state = self.lock();
        state.health.global_seen = state.health.global_seen.max(version);
        let loaded = state.schema.as_ref().map_or(0, |s| s.version());
        // Reaching etcd and observing a newer cluster schema version while unregistered proves
        // PD/etcd is reachable and a DDL committed ahead of this node; stop serving cached reads
        // immediately so queries fall back to ADR 0003 until re-registration completes.
        if state.health.registered_at.is_none() && version > loaded {
            state.health.deregistered_on_pd_loss = false;
        }
        Self::update_behind(&mut state, now);
    }

    fn update_behind(state: &mut State, now: Instant) {
        let loaded = state.schema.as_ref().map_or(0, |s| s.version());
        if loaded >= state.health.global_seen {
            state.health.behind_since = None;
        } else if state.health.behind_since.is_none() {
            state.health.behind_since = Some(now);
        }
    }

    /// The node's keys are in etcd now, with a lease alive until `lease_deadline`. Returns the
    /// registration epoch, to be passed to [`Registry::lease_renewed`].
    pub(crate) fn registered(&self, now: Instant, lease_deadline: Instant) -> u64 {
        let mut state = self.lock();
        state.epoch += 1;
        let epoch = state.epoch;
        state.health.registered_at = Some(now);
        state.health.lease_deadline = Some(lease_deadline);
        state.health.cycle_ok_at = None;
        state.health.deregistered_on_pd_loss = false;
        // Go: `do.SchemaValidator.Restart()` after the syncer restarted and reloaded.
        let loaded = state.schema.as_ref().map_or(0, |s| s.version());
        state.health.validator.restart(loaded);
        state.health.validator.forget_lease();
        drop(state);
        self.count(|s| s.registrations += 1);
        epoch
    }

    /// A keepalive of the registration of `epoch` proved the lease alive until `deadline`.
    pub(crate) fn lease_renewed(&self, epoch: u64, deadline: Instant) {
        let mut state = self.lock();
        if state.epoch == epoch && state.health.registered_at.is_some() {
            let d = state.health.lease_deadline.get_or_insert(deadline);
            *d = (*d).max(deadline);
        }
    }

    /// etcd reported the lease of `epoch` gone.
    pub(crate) fn lease_lost(&self, epoch: u64) {
        let mut state = self.lock();
        if state.epoch == epoch {
            state.health.lease_deadline = None;
        }
    }

    /// A full cycle that started at `started` completed.
    pub(crate) fn cycle_completed(&self, started: Instant) {
        let mut state = self.lock();
        if state.health.registered_at.is_some_and(|r| started >= r) {
            let t = state.health.cycle_ok_at.get_or_insert(started);
            *t = (*t).max(started);
            state.health.ever_synced = true;
        }
    }

    /// Stop synced mode at once and start a new epoch: statements admitted before may not
    /// return results and no longer hold back MDL reports. Returns whether the node was
    /// registered. Treats this as a non-PD-loss deregistration (cached reads stop and fall
    /// back to ADR 0003).
    pub(crate) fn deregister(&self) -> bool {
        self.deregister_with_pd_loss(false)
    }

    /// Like [`Registry::deregister`], recording whether deregistration occurred because
    /// PD/etcd was unreachable (`pd_loss = true`) vs a local self-deregistration while
    /// PD/etcd was healthy (`pd_loss = false`).
    pub(crate) fn deregister_with_pd_loss(&self, pd_loss: bool) -> bool {
        let mut state = self.lock();
        let was = state.health.registered_at.take().is_some();
        state.health.lease_deadline = None;
        state.health.cycle_ok_at = None;
        state.health.deregistered_on_pd_loss = pd_loss && state.health.ever_synced;
        // Go: `do.SchemaValidator.Stop()` when the schema syncer's session is gone.
        state.health.validator.stop();
        state.epoch += 1;
        drop(state);
        if was {
            self.count(|s| s.deregistrations += 1);
        }
        was
    }

    /// Record that the already-deregistered node is in a PD/etcd outage (for example when
    /// lease revocation and fallback key deletion both failed due to unreachable etcd).
    pub(crate) fn mark_deregistered_on_pd_loss(&self) {
        let mut state = self.lock();
        if state.health.registered_at.is_none() && state.health.ever_synced {
            state.health.deregistered_on_pd_loss = true;
        }
    }

    /// Clear `deregistered_on_pd_loss` once etcd is confirmed reachable (for example when
    /// lease revocation or fallback key deletion succeeded).
    pub(crate) fn clear_deregistered_on_pd_loss(&self) {
        self.lock().health.deregistered_on_pd_loss = false;
    }

    /// Registers an open read-only transaction so its accessed tables withhold MDL ACKs
    /// across statements until [`TxnMdlGuard`] is dropped (`#549` #1).
    pub fn register_txn_mdl(self: &Arc<Self>) -> TxnMdlGuard {
        let mut state = self.lock();
        let id = state.next_id;
        state.next_id += 1;
        state.txn_locks.insert(id, HashMap::new());
        TxnMdlGuard {
            registry: Arc::clone(self),
            id,
        }
    }

    /// For each job: whether this node may report it (Go: `RemoveLockDDLJobs`). A job is
    /// held back while a statement of the current epoch or an active explicit transaction uses
    /// a schema older than the job's version and reads one of its tables (or has not been
    /// planned yet).
    pub fn jobs_ready(&self, jobs: &[MdlJob]) -> Vec<bool> {
        let state = self.lock();
        jobs.iter()
            .map(|job| {
                let blocked_by_entry = state.entries.values().any(|e| {
                    e.epoch == state.epoch
                        && e.version < job.version
                        && e.tables
                            .as_ref()
                            .is_none_or(|t| t.iter().any(|id| job.table_ids.contains(id)))
                });
                let blocked_by_txn = state.txn_locks.values().any(|tables| {
                    tables.iter().any(|(table_id, &ver)| {
                        ver < job.version && job.table_ids.contains(table_id)
                    })
                });
                !blocked_by_entry && !blocked_by_txn
            })
            .collect()
    }

    /// Whether no statement of the current epoch uses a schema older than `version` (on any
    /// table). `all_schema_versions/<ddl_id>` is advanced only then: with
    /// `tidb_enable_metadata_lock=OFF` the owner waits on that key instead of the per-job
    /// reports, and this keeps the two-version bound for in-flight statements in that mode too.
    pub(crate) fn drained_below(&self, version: i64) -> bool {
        let state = self.lock();
        !state
            .entries
            .values()
            .any(|e| e.epoch == state.epoch && e.version < version)
    }

    /// Number of in-flight synced statements (all epochs).
    pub fn in_flight(&self) -> usize {
        self.lock().entries.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const S: Duration = Duration::from_secs(1);

    fn limits() -> Limits {
        Limits {
            schema_lease: 5 * S,
            max_staleness: 5 * S,
            lease_margin: 3 * S,
            schema_check_retry: SchemaCheckRetry {
                interval: Duration::from_millis(1),
                times: 3,
            },
        }
    }

    /// A TSO `secs` seconds after an arbitrary origin.
    fn tso(secs: f64) -> u64 {
        (1_700_000_000_000 + (secs * 1000.0) as u64) << 18
    }

    fn schema(v: i64) -> Arc<InfoSchema> {
        Arc::new(InfoSchema::new(v, vec![]))
    }

    /// A registry registered at `t0` with a 90 s lease, schema 10 loaded and one cycle done.
    fn healthy(t0: Instant) -> Arc<Registry> {
        let r = Registry::new(limits());
        r.install(schema(10), t0);
        r.registered(t0, t0 + 90 * S);
        r.reloaded(tso(0.0), t0, 10, false);
        r.cycle_completed(t0);
        assert!(r.admissible(t0));
        r
    }

    #[test]
    fn admission_needs_a_cycle_started_after_registration() {
        let t0 = Instant::now();
        let r = Registry::new(limits());
        r.install(schema(10), t0);
        assert!(!r.admissible(t0), "not registered");
        assert!(!r.should_deregister(t0));
        r.registered(t0 + S, t0 + 91 * S);
        assert!(!r.admissible(t0 + S), "no cycle after registering yet");
        // A cycle that started before the registration completed does not count.
        r.cycle_completed(t0);
        assert!(!r.admissible(t0 + S));
        // A reload before registering does not renew the schema lease either.
        r.cycle_completed(t0 + 2 * S);
        assert!(!r.admissible(t0 + 2 * S), "no reload after registering yet");
        r.reloaded(tso(2.0), t0 + 2 * S, 10, false);
        assert!(r.admissible(t0 + 2 * S));
        assert!(r.admit(t0 + 2 * S).is_some());
    }

    #[test]
    fn stale_sync_loop_stops_admission_and_deregisters() {
        let t0 = Instant::now();
        let r = healthy(t0);
        assert!(r.admissible(t0 + 4 * S));
        assert!(!r.should_deregister(t0 + 4 * S));
        // No cycle for max_staleness: unhealthy, and the node must give up its keys.
        assert!(!r.admissible(t0 + 5 * S));
        assert!(r.admit(t0 + 5 * S).is_none());
        assert!(r.should_deregister(t0 + 5 * S));
        // A registered node whose first cycle never completes is bounded the same way.
        let r = Registry::new(limits());
        r.install(schema(10), t0);
        r.registered(t0, t0 + 90 * S);
        assert!(!r.should_deregister(t0 + 4 * S));
        assert!(r.should_deregister(t0 + 5 * S));
    }

    #[test]
    fn lease_bounds_admission_and_results() {
        let t0 = Instant::now();
        let r = healthy(t0);
        let epoch = r.lock().epoch;
        let a = r.admit(t0).unwrap();
        // Keepalives keep extending the deadline; cycles keep the loop fresh.
        r.lease_renewed(epoch, t0 + 100 * S);
        r.reloaded(tso(96.0), t0 + 96 * S, 10, false);
        r.cycle_completed(t0 + 96 * S);
        assert!(r.admissible(t0 + 96 * S));
        assert!(a.guard.results_valid_at(t0 + 96 * S));
        // Within the margin of the deadline: no admission, results refused, deregister.
        assert!(!r.admissible(t0 + 97 * S));
        assert!(!a.guard.results_valid_at(t0 + 97 * S));
        assert!(r.should_deregister(t0 + 97 * S));
        // etcd says the lease is gone.
        let r = healthy(t0);
        let epoch = r.lock().epoch;
        r.lease_lost(epoch);
        assert!(!r.admissible(t0));
        assert!(r.should_deregister(t0));
    }

    /// Once initial sync has completed, the new stack and cached reads keep serving across
    /// schema-lease expiry while registered and across PD/etcd-loss deregistration (matching
    /// Go v8.5.8's read path, owner decision 2026-12-02). A local self-deregistration while
    /// PD/etcd is healthy (or observing a newer `global_schema_version` while unregistered)
    /// stops cached reads so queries fall back to ADR 0003 and see committed DDL.
    #[test]
    fn new_stack_schema_version_matches_go_read_path_across_lease_expiry() {
        let t0 = Instant::now();
        // Never synced.
        let r = Registry::new(limits());
        r.install(schema(10), t0);
        assert!(r.cached_schema_for_read().is_none());
        assert!(r.admit_cached().is_none());
        assert_eq!(r.new_stack_schema_version(t0), Err("not registered"));
        assert_eq!(r.stats().new_stack_pauses, 1);
        // Healthy after initial sync.
        let r = healthy(t0);
        assert_eq!(r.cached_schema_for_read().unwrap().version(), 10);
        assert_eq!(r.new_stack_schema_version(t0), Ok(10));
        // The schema lease runs out (no reload for a lease) while still registered: PoC
        // admission stops, but cached reads and new-stack reads continue without falling back.
        r.cycle_completed(t0 + 4 * S);
        assert!(!r.should_deregister(t0 + 5 * S));
        assert!(!r.admissible(t0 + 5 * S));
        assert_eq!(r.cached_schema_for_read().unwrap().version(), 10);
        assert_eq!(r.new_stack_schema_version(t0 + 5 * S), Ok(10));
        // The ported domain's reload fails relative to PoC: withheld until a later reload succeeds.
        r.ported_reloaded(false);
        assert_eq!(
            r.new_stack_schema_version(t0 + 5 * S),
            Err("ported domain reload failed")
        );
        r.ported_reloaded(true);
        assert_eq!(r.new_stack_schema_version(t0 + 5 * S), Ok(10));
        // Self-deregistered while PD/etcd is healthy: DDL owner no longer waits for this node,
        // so cached reads and the new stack MUST stop and fall back to ADR 0003.
        assert!(r.deregister());
        assert!(!r.admissible(t0 + 5 * S));
        assert!(!r.can_serve_cached_read());
        assert!(r.cached_schema_for_read().is_none());
        assert!(r.admit_cached().is_none());
        assert_eq!(r.new_stack_schema_version(t0 + 5 * S), Err("deregistered"));
        assert_eq!(r.stats().new_stack_pauses, 2);
        // Deregistered due to PD/etcd loss: no DDL can commit without PD/etcd, so cached reads
        // and the new stack keep serving until SafePointCache expires (~99s).
        let r = healthy(t0);
        assert!(r.deregister_with_pd_loss(true));
        assert!(!r.admissible(t0 + 5 * S));
        assert!(r.can_serve_cached_read());
        assert_eq!(r.cached_schema_for_read().unwrap().version(), 10);
        assert_eq!(r.new_stack_schema_version(t0 + 5 * S), Ok(10));
        assert_eq!(r.stats().new_stack_pauses, 0);
        // If etcd becomes reachable again and a newer global schema version is observed while
        // still unregistered, stop serving cached reads immediately.
        r.note_global(11, t0 + 6 * S);
        assert!(!r.can_serve_cached_read());
        assert!(r.cached_schema_for_read().is_none());
        assert_eq!(r.new_stack_schema_version(t0 + 6 * S), Err("deregistered"));
        // Etcd lease lost while still registered (before watchdog runs): cached reads continue.
        let r = healthy(t0);
        let epoch = r.lock().epoch;
        r.lease_lost(epoch);
        assert!(!r.admissible(t0));
        assert_eq!(r.cached_schema_for_read().unwrap().version(), 10);
        assert_eq!(r.new_stack_schema_version(t0), Ok(10));
    }

    #[tokio::test]
    async fn admit_cached_holds_mdl_while_registered_and_fences_self_deregistration() {
        let t0 = Instant::now();
        let r = healthy(t0);
        let job = |version, tables: &[i64]| MdlJob {
            job_id: 9,
            version,
            table_ids: tables.to_vec(),
        };
        // Expire the schema lease while still registered.
        r.cycle_completed(t0 + 4 * S);
        assert!(!r.admissible(t0 + 5 * S));
        assert!(r.can_serve_cached_read());

        let admitted_before = r.stats().admitted;
        let cached = r
            .admit_cached()
            .expect("cached read admitted while registered");
        assert_eq!(
            r.stats().admitted,
            admitted_before,
            "admit_cached does not inflate synced admission count"
        );
        // Holds back MDL for all tables until set_tables narrows it.
        assert_eq!(r.jobs_ready(&[job(11, &[100])]), vec![false]);
        assert!(!r.drained_below(11));
        cached.guard.set_tables(vec![200]);
        assert_eq!(
            r.jobs_ready(&[job(11, &[100]), job(11, &[200])]),
            vec![true, false]
        );
        // Past schema lease expiry, MaxTS check_results(None) still passes while registered.
        assert_eq!(cached.guard.check_results(None).await, ResultCheck::Valid);

        // Self-deregistration mid-query invalidates the MaxTS result and falls back.
        let inv_before = r.stats().invalidated;
        assert!(r.deregister_with_pd_loss(false));
        assert_eq!(
            cached.guard.check_results(None).await,
            ResultCheck::Fallback
        );
        assert_eq!(r.stats().invalidated, inv_before + 1);
        drop(cached);

        // PD-loss deregistration mid-query keeps the MaxTS result valid (no PD TSO stall).
        let r = healthy(t0);
        let in_flight = r.admit(t0).unwrap();
        assert!(r.deregister_with_pd_loss(true));
        assert_eq!(
            in_flight.guard.check_results(None).await,
            ResultCheck::Valid
        );
        // A cached read started during PD-loss stays valid while PD is down, and falls back
        // once the node re-registers in a new epoch (when PD is back).
        let during_outage = r.admit_cached().expect("cached read admitted in PD loss");
        assert_eq!(
            during_outage.guard.check_results(None).await,
            ResultCheck::Valid
        );
        r.registered(t0 + 10 * S, t0 + 100 * S);
        assert_eq!(
            during_outage.guard.check_results(None).await,
            ResultCheck::Fallback
        );
    }

    /// One pause transition is counted once per outage, however many statements ask.
    #[test]
    fn new_stack_pause_is_counted_once_per_outage() {
        let t0 = Instant::now();
        let r = healthy(t0);
        assert_eq!(r.new_stack_schema_version(t0), Ok(10));
        r.ported_reloaded(false);
        for _ in 0..3 {
            assert_eq!(
                r.new_stack_schema_version(t0 + 5 * S),
                Err("ported domain reload failed")
            );
        }
        assert_eq!(r.stats().new_stack_pauses, 1);
        // Recovery, then a second ported-reload failure.
        r.ported_reloaded(true);
        assert_eq!(r.new_stack_schema_version(t0 + 6 * S), Ok(10));
        assert_eq!(r.stats().new_stack_pauses, 1);
        r.ported_reloaded(false);
        assert!(r.new_stack_schema_version(t0 + 6 * S).is_err());
        assert_eq!(r.stats().new_stack_pauses, 2);
    }

    #[test]
    fn lagging_the_global_version_is_bounded() {
        let t0 = Instant::now();
        let r = healthy(t0);
        r.note_global(10, t0);
        assert!(!r.should_deregister(t0 + S));
        r.note_global(11, t0 + S);
        r.reloaded(tso(5.0), t0 + 5 * S, 10, false);
        r.cycle_completed(t0 + 5 * S);
        assert!(r.admissible(t0 + 5 * S), "behind for 4 s only");
        assert!(!r.admissible(t0 + 6 * S));
        assert!(r.should_deregister(t0 + 6 * S));
        r.install(schema(11), t0 + 6 * S);
        assert!(r.admissible(t0 + 6 * S));
        assert!(!r.should_deregister(t0 + 6 * S));
    }

    #[test]
    fn deregistration_starts_a_new_epoch() {
        let t0 = Instant::now();
        let r = healthy(t0);
        let old_epoch = r.lock().epoch;
        let a = r.admit(t0).unwrap();
        assert!(a.guard.results_valid_at(t0));
        assert!(r.deregister());
        assert!(!r.deregister(), "only once");
        assert!(!r.admissible(t0));
        assert!(!r.should_deregister(t0));
        // Results of statements admitted before are refused even after re-registering.
        assert!(!a.guard.results_valid_at(t0));
        r.registered(t0 + S, t0 + 91 * S);
        r.reloaded(tso(1.0), t0 + S, 10, false);
        r.cycle_completed(t0 + S);
        assert!(r.admissible(t0 + S));
        assert!(!a.guard.results_valid_at(t0 + S));
        // A keepalive of the old registration does not extend the new one.
        r.lease_renewed(old_epoch, t0 + 1000 * S);
        assert!(!r.admissible(t0 + 89 * S));
        // Nor does it hold back MDL reports.
        let job = MdlJob {
            job_id: 1,
            version: 11,
            table_ids: vec![],
        };
        assert_eq!(r.jobs_ready(&[job]), vec![true]);
        let stats = r.stats();
        assert_eq!((stats.registrations, stats.deregistrations), (2, 1));
        assert_eq!(stats.invalidated, 2);
    }

    #[test]
    fn drain_waits_for_older_statements_on_the_jobs_tables() {
        let t0 = Instant::now();
        let r = healthy(t0);
        let job = |version, tables: &[i64]| MdlJob {
            job_id: 7,
            version,
            table_ids: tables.to_vec(),
        };
        let a = r.admit(t0).unwrap();
        assert_eq!(a.schema.version(), 10);
        // Unplanned statements count as reading every table.
        assert_eq!(r.jobs_ready(&[job(11, &[100])]), vec![false]);
        a.guard.set_tables(vec![200]);
        assert_eq!(
            r.jobs_ready(&[job(11, &[100]), job(11, &[100, 200]), job(10, &[200])]),
            vec![true, false, true],
            "other tables do not block; a statement on version >= the job's does not either"
        );
        // A newer schema installed: new statements use it and do not block the job.
        r.install(schema(11), t0);
        let b = r.admit(t0).unwrap();
        assert_eq!(b.schema.version(), 11);
        assert_eq!(
            r.jobs_ready(&[job(11, &[200])]),
            vec![false],
            "a still runs"
        );
        assert!(!r.drained_below(11), "a is still on 10");
        drop(a);
        assert_eq!(r.jobs_ready(&[job(11, &[200])]), vec![true]);
        assert!(r.drained_below(11), "b is on 11");
        assert!(!r.drained_below(12));
        drop(b);
        assert_eq!(r.in_flight(), 0);
        // Installing an older version is ignored.
        r.install(schema(9), t0);
        assert_eq!(r.loaded_version(), Some(11));
    }

    /// #136: the meta region's leader is on a killed TiKV, so reloads fail for ~12 s. With
    /// the default 45 s schema lease (matching Go's `DefSchemaLease`) the node stays registered
    /// and keeps admitting synced statements until the lease runs out.
    #[test]
    fn failing_reloads_within_the_lease_keep_admitting() {
        let t0 = Instant::now();
        let r = Registry::new(Limits::default());
        r.install(schema(10), t0);
        r.registered(t0, t0 + 90 * S);
        r.reloaded(tso(0.0), t0, 10, false);
        r.cycle_completed(t0);
        let epoch = r.lock().epoch;
        for secs in [1, 5, 12, 30, 44] {
            let now = t0 + secs * S;
            // Keepalives go to etcd, not TiKV: they still succeed.
            r.lease_renewed(epoch, now + 90 * S);
            assert!(r.admissible(now), "{secs} s");
            assert!(!r.should_deregister(now), "{secs} s");
        }
        // The meta region is back after 12 s: a reload renews the lease from its TSO.
        r.reloaded(tso(12.0), t0 + 12 * S, 10, false);
        r.cycle_completed(t0 + 12 * S);
        assert!(r.admissible(t0 + 50 * S));
        // No reload for a whole lease (45 s): stop admitting, then deregister.
        let r = Registry::new(Limits::default());
        r.install(schema(10), t0);
        r.registered(t0, t0 + 1000 * S);
        r.reloaded(tso(0.0), t0, 10, false);
        r.cycle_completed(t0);
        assert!(r.admissible(t0 + 44 * S));
        assert!(!r.admissible(t0 + 45 * S));
        assert!(r.should_deregister(t0 + 45 * S));
    }

    /// Lucky's invariant on #136: admission window <= registration window. At every instant
    /// at which a statement may be admitted, the watchdog must not deregister; admission
    /// stops no later than deregistration.
    #[test]
    fn admission_stops_before_deregistration() {
        let t0 = Instant::now();
        let ms = Duration::from_millis(1);
        type Drive = Box<dyn Fn(&Registry)>;
        let scenarios: Vec<(&str, Limits, Drive)> = vec![
            (
                "stuck loop, max_staleness = lease",
                limits(),
                Box::new(|_| {}),
            ),
            (
                "stuck loop, max_staleness > lease",
                Limits {
                    max_staleness: 8 * S,
                    ..limits()
                },
                Box::new(|_| {}),
            ),
            (
                // Cycles (MDL reports) keep failing while reloads succeed.
                "reloads only",
                limits(),
                Box::new(move |r: &Registry| {
                    for i in 1..20 {
                        r.reloaded(
                            tso(f64::from(i)),
                            t0 + u32::try_from(i).unwrap() * S,
                            10,
                            false,
                        );
                    }
                }),
            ),
            (
                "lagging the global version",
                limits(),
                Box::new(move |r: &Registry| {
                    r.note_global(11, t0 + S);
                    for i in 1..20 {
                        r.reloaded(
                            tso(f64::from(i)),
                            t0 + u32::try_from(i).unwrap() * S,
                            10,
                            false,
                        );
                        r.cycle_completed(t0 + u32::try_from(i).unwrap() * S);
                    }
                }),
            ),
        ];
        for (name, limits, drive) in scenarios {
            let r = Registry::new(limits);
            r.install(schema(10), t0);
            r.registered(t0, t0 + 30 * S);
            r.reloaded(tso(0.0), t0, 10, false);
            r.cycle_completed(t0);
            drive(&r);
            let mut stopped_admitting = None;
            let mut deregister_at = None;
            for step in 0..40_000u32 {
                let now = t0 + step * ms;
                let admissible = r.admissible(now);
                let deregister = r.should_deregister(now);
                assert!(
                    !(admissible && deregister),
                    "{name}: admits and deregisters at {step} ms"
                );
                if !admissible && stopped_admitting.is_none() {
                    stopped_admitting = Some(step);
                }
                if deregister && deregister_at.is_none() {
                    deregister_at = Some(step);
                }
            }
            let (Some(stop), Some(dereg)) = (stopped_admitting, deregister_at) else {
                panic!("{name}: {stopped_admitting:?} {deregister_at:?}");
            };
            assert!(
                stop <= dereg,
                "{name}: stops admitting at {stop} ms, deregisters at {dereg} ms"
            );
        }
        // And deregistering stops admission at once, before the lease is revoked.
        let r = healthy(t0);
        assert!(r.deregister());
        assert!(!r.admissible(t0) && r.admit(t0).is_none());
    }

    #[test]
    fn max_staleness_must_cover_the_lease() {
        assert!(Limits::default().check().is_ok());
        assert_eq!(Limits::default().schema_lease, Duration::from_secs(45));
        assert_eq!(Limits::default().max_staleness, Duration::from_secs(45));
        let short = Limits {
            max_staleness: 5 * S,
            ..Limits::default()
        };
        assert!(short.check().unwrap_err().contains("must not be shorter"));
    }

    #[tokio::test]
    async fn results_are_checked_against_the_lease_at_the_read_ts() {
        let t0 = Instant::now();
        let r = healthy(t0);
        let a = r.admit(t0).unwrap();
        // Read TS within one lease of the reload's TS (Go: ResultSucc).
        assert_eq!(
            a.guard.check_results(Some(tso(4.9))).await,
            ResultCheck::Valid
        );
        // Past it (Go: ResultUnknown, retried): no reload renews it, so the statement falls
        // back to the ADR 0003 path instead of returning ErrInfoSchemaExpired (8027).
        let invalidated = r.stats().invalidated;
        let got = a.guard.check_results(Some(tso(5.0))).await;
        assert_eq!(got, ResultCheck::Fallback);
        assert_eq!(
            r.stats().invalidated,
            invalidated,
            "the node is still in sync"
        );
        // A MaxTS point get has no TS: it skips the schema lease check while registered.
        assert_eq!(a.guard.check_results(None).await, ResultCheck::Valid);
        // A newer schema installed meanwhile: with MDL, the older statement passes.
        r.install(schema(11), t0);
        r.reloaded(tso(1.0), t0 + S, 10, true);
        assert_eq!(
            a.guard.check_results(Some(tso(100.0))).await,
            ResultCheck::Valid
        );
        // Self-deregistered: both TSO and MaxTS results are discarded and fall back.
        assert!(r.deregister());
        assert_eq!(
            a.guard.check_results(Some(tso(1.0))).await,
            ResultCheck::Fallback
        );
        assert_eq!(a.guard.check_results(None).await, ResultCheck::Fallback);
    }

    #[tokio::test]
    async fn a_reload_during_the_retries_renews_the_lease() {
        let t0 = Instant::now();
        let r = Registry::new(Limits {
            schema_check_retry: SchemaCheckRetry {
                interval: Duration::from_millis(20),
                times: 50,
            },
            ..limits()
        });
        r.install(schema(10), t0);
        r.registered(t0, Instant::now() + 90 * S);
        r.reloaded(tso(0.0), t0, 10, false);
        r.cycle_completed(t0);
        let a = r.admit(Instant::now()).unwrap();
        let renew = {
            let r = r.clone();
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(50)).await;
                r.reloaded(tso(6.0), Instant::now(), 10, false);
            })
        };
        assert_eq!(
            a.guard.check_results(Some(tso(6.0))).await,
            ResultCheck::Valid
        );
        renew.await.unwrap();
    }

    #[test]
    fn table_ids_parse_like_go() {
        assert_eq!(MdlJob::parse_table_ids("112,114"), vec![112, 114]);
        assert_eq!(MdlJob::parse_table_ids("112"), vec![112]);
        assert_eq!(MdlJob::parse_table_ids(""), Vec::<i64>::new());
        assert_eq!(MdlJob::parse_table_ids("1,x,3"), vec![1, 3]);
    }

    #[test]
    fn txn_mdl_guard_withholds_overlapping_jobs_and_clears_on_drop() {
        let t0 = Instant::now();
        let r = healthy(t0);
        let job = |job_id, version, tables: &[i64]| MdlJob {
            job_id,
            version,
            table_ids: tables.to_vec(),
        };
        let txn_guard = r.register_txn_mdl();
        // Keep oldest observed schema version per table (10 stays 10 even if 11 locked later).
        txn_guard.lock_table(100, 10);
        txn_guard.lock_table(100, 11);
        assert_eq!(
            r.jobs_ready(&[job(1, 11, &[100]), job(2, 10, &[100]), job(3, 11, &[200]),]),
            vec![false, true, true],
            "active explicit txn must withhold only newer DDL jobs overlapping its locked tables"
        );
        // Dropping TxnMdlGuard releases the MDL lock immediately.
        drop(txn_guard);
        assert_eq!(
            r.jobs_ready(&[job(1, 11, &[100])]),
            vec![true],
            "dropping TxnMdlGuard must release all table locks"
        );
    }
}
