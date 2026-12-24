//! Thin in-memory adapter bridging [`tidb_domain::Domain`] to legacy PoC statement execution
//! (`--new-stack=off` and `--new-stack=fallback`).
//!
//! Owns zero etcd clients, zero background threads, and zero independent `SchemaValidator`:
//! - All registration, etcd sessions, reload cadence, schema validation, and MDL reporting are
//!   owned solely by [`tidb_domain::Domain`].
//! - Subscribes to [`Domain::set_on_schema_reload`] (O(1) version/TS watermark update) and lazily
//!   loads `tidb_meta::InfoSchema` via [`tidb_meta::SchemaCache`] only when a PoC statement
//!   actually executes (zero overhead in `--new-stack=strict` mode).
//! - Tracks in-flight PoC statements (`StmtGuard`) and explicit PoC read-only transaction table
//!   locks (`TxnMdlGuard`, `#549` #1) so `Domain`'s MDL-ON filter and MDL-OFF gate never release
//!   DDL jobs ahead of active PoC reads.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use parking_lot::Mutex;
use tidb_domain::{
    CheckResult, Domain, ErrInfoSchemaChanged, schema_out_of_date_retry_interval,
    schema_out_of_date_retry_times,
};
use tidb_meta::{InfoSchema, SchemaCache};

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

/// One in-flight synced PoC statement.
#[derive(Clone, Debug)]
struct Entry {
    /// Version of the schema the statement uses.
    version: i64,
    /// Registration epoch it was admitted in.
    epoch: u64,
    /// Tables it reads; `None` (all tables) until planned.
    tables: Option<Vec<i64>>,
}

#[derive(Default)]
struct State {
    cached_schema: Option<Arc<InfoSchema>>,
    latest_version: Option<i64>,
    latest_ts: u64,
    entries: HashMap<u64, Entry>,
    /// Active explicit/autocommit-0 PoC read-only transaction table locks (`#549` #1).
    txn_locks: HashMap<u64, HashMap<i64, i64>>,
    next_id: u64,
    new_stack_paused: bool,
}

/// Lightweight counters for tests and diagnostics.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PocRegistryStats {
    pub admitted: u64,
    pub invalidated: u64,
    pub new_stack_pauses: u64,
}

/// Pure in-memory PoC schema/MDL adapter attached to [`Domain`].
pub struct PocRegistry {
    domain: Option<Arc<Domain>>,
    state: Mutex<State>,
    admitted: AtomicU64,
    invalidated: AtomicU64,
    new_stack_pauses: AtomicU64,
}

/// A PoC statement admitted to synced mode: the schema to use and its MDL guard.
pub struct Admission {
    pub schema: Arc<InfoSchema>,
    pub guard: StmtGuard,
}

/// Registry entry of an in-flight synced PoC statement; removed on drop.
pub struct StmtGuard {
    registry: Arc<PocRegistry>,
    id: u64,
    epoch: u64,
    version: i64,
}

/// Registry entry of an open explicit PoC read-only transaction holding metadata locks across
/// statements (`#549` #1); removed automatically on drop.
pub struct TxnMdlGuard {
    registry: Arc<PocRegistry>,
    id: u64,
}

impl TxnMdlGuard {
    /// Records `table_id` locked at `schema_ver` for the duration of this transaction, keeping
    /// the oldest observed version per table (matching Go `Preprocess` `RelatedTableForMDL`).
    pub fn lock_table(&self, table_id: i64, schema_ver: i64) {
        if schema_ver <= 0 {
            return;
        }
        let mut state = self.registry.state.lock();
        if let Some(tables) = state.txn_locks.get_mut(&self.id) {
            tables.entry(table_id).or_insert(schema_ver);
        }
    }
}

impl Drop for TxnMdlGuard {
    fn drop(&mut self) {
        self.registry.state.lock().txn_locks.remove(&self.id);
        if let Some(domain) = &self.registry.domain {
            domain.notify_mdl_check();
        }
    }
}

/// Outcome of [`StmtGuard::check_results`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ResultCheck {
    /// The result may be returned.
    Valid,
    /// Discard the result and run the statement on the ADR 0003 fallback path.
    Fallback,
    /// The schema check failed with `ErrInfoSchemaChanged` (8028).
    SchemaChanged,
}

impl StmtGuard {
    /// Narrow the entry to the tables the plan reads (from "all tables").
    pub fn set_tables(&self, tables: Vec<i64>) {
        let mut state = self.registry.state.lock();
        if let Some(e) = state.entries.get_mut(&self.id) {
            e.tables = Some(tables);
        }
    }

    fn results_valid(&self) -> bool {
        let ok = self
            .registry
            .domain
            .as_ref()
            .is_some_and(|d| d.is_registered() && d.reg_epoch() == self.epoch);
        if !ok {
            self.registry.invalidated.fetch_add(1, Ordering::Relaxed);
        }
        ok
    }

    fn max_ts_results_valid(&self) -> bool {
        let ok = self.registry.domain.as_ref().is_some_and(|d| {
            if d.is_registered() {
                d.reg_epoch() == self.epoch
            } else {
                d.is_deregistered_on_pd_loss()
            }
        });
        if !ok {
            self.registry.invalidated.fetch_add(1, Ordering::Relaxed);
        }
        ok
    }

    /// Whether a result read at `txn_ts` with the admitted schema may be returned.
    pub async fn check_results(&self, txn_ts: Option<u64>) -> ResultCheck {
        let Some(ts) = txn_ts else {
            return if self.max_ts_results_valid() {
                ResultCheck::Valid
            } else {
                ResultCheck::Fallback
            };
        };
        let Some(domain) = &self.registry.domain else {
            return ResultCheck::Fallback;
        };
        let times = schema_out_of_date_retry_times().max(1);
        let interval = schema_out_of_date_retry_interval();
        for _ in 0..times {
            if !self.results_valid() {
                return ResultCheck::Fallback;
            }
            let (_, res) =
                domain
                    .schema_validator()
                    .check_with_mdl(ts, self.version, Some(&[]), false, true);
            match res {
                CheckResult::Succ => return ResultCheck::Valid,
                CheckResult::Fail => return ResultCheck::SchemaChanged,
                CheckResult::Unknown => tokio::time::sleep(interval).await,
            }
        }
        ResultCheck::Fallback
    }
}

impl Drop for StmtGuard {
    fn drop(&mut self) {
        self.registry.state.lock().entries.remove(&self.id);
        if let Some(domain) = &self.registry.domain {
            domain.notify_mdl_check();
        }
    }
}

impl PocRegistry {
    /// Creates a detached [`PocRegistry`] with no attached [`Domain`] (for unit tests).
    pub fn new_detached() -> Arc<Self> {
        Arc::new(Self {
            domain: None,
            state: Mutex::new(State::default()),
            admitted: AtomicU64::new(0),
            invalidated: AtomicU64::new(0),
            new_stack_pauses: AtomicU64::new(0),
        })
    }

    /// Attaches a [`PocRegistry`] to `domain`, subscribing to its reload callback, MDL-OFF
    /// self-version gate, and MDL-ON dual-stack filter.
    pub fn attach(domain: Arc<Domain>) -> Arc<Self> {
        let initial_ver = domain
            .info_schema_uncounted()
            .map(|is| is.schema_meta_version());
        let initial_ts = domain.schema_validator().synced_ts();
        let reg = Arc::new(Self {
            domain: Some(Arc::clone(&domain)),
            state: Mutex::new(State {
                latest_version: initial_ver,
                latest_ts: initial_ts,
                ..State::default()
            }),
            admitted: AtomicU64::new(0),
            invalidated: AtomicU64::new(0),
            new_stack_pauses: AtomicU64::new(0),
        });

        let reg_reload = Arc::downgrade(&reg);
        domain.set_on_schema_reload(Some(Arc::new(move |ts, ver| {
            if let Some(r) = reg_reload.upgrade() {
                r.on_domain_reload(ts, ver);
            }
        })));

        let reg_gate = Arc::downgrade(&reg);
        let dom_gate = Arc::downgrade(&domain);
        domain.set_self_version_gate(Some(Arc::new(move |ver| {
            let Some(dom) = dom_gate.upgrade() else {
                return true;
            };
            if dom.is_stalled() {
                return false;
            }
            reg_gate.upgrade().is_none_or(|r| r.drained_below(ver))
        })));

        let reg_mdl = Arc::downgrade(&reg);
        let dom_mdl = Arc::downgrade(&domain);
        domain.set_dual_stack_mdl_filter(Some(Arc::new(move |jobs_ver_map, jobs_ids_map| {
            if jobs_ver_map.is_empty() {
                return;
            }
            let Some(dom) = dom_mdl.upgrade() else {
                return;
            };
            if dom.is_stalled() {
                jobs_ver_map.clear();
                return;
            }
            let Some(r) = reg_mdl.upgrade() else {
                return;
            };
            let ordered: Vec<MdlJob> = jobs_ver_map
                .iter()
                .map(|(&job_id, &version)| MdlJob {
                    job_id,
                    version,
                    table_ids: jobs_ids_map
                        .get(&job_id)
                        .map_or_else(Vec::new, |s| MdlJob::parse_table_ids(s)),
                })
                .collect();
            let ready = r.jobs_ready(&ordered);
            for (job, is_ready) in ordered.into_iter().zip(ready) {
                if !is_ready {
                    jobs_ver_map.remove(&job.job_id);
                }
            }
        })));

        reg
    }

    /// Returns the attached [`Domain`], if any.
    pub fn domain(&self) -> Option<&Arc<Domain>> {
        self.domain.as_ref()
    }

    /// Records a live [`Domain`] reload `(reload_ts, schema_version)` in O(1), invalidating
    /// any older cached PoC `tidb_meta::InfoSchema` so the next PoC read reloads on demand.
    pub fn on_domain_reload(&self, ts: u64, version: i64) {
        let mut state = self.state.lock();
        if state.latest_version.is_none_or(|v| version >= v) {
            state.latest_version = Some(version);
            if ts > 0 {
                state.latest_ts = ts;
            }
            if state
                .cached_schema
                .as_ref()
                .is_some_and(|s| s.version() < version)
            {
                state.cached_schema = None;
            }
        }
    }

    /// Whether synced-mode admission is healthy right now.
    pub fn admissible(&self) -> bool {
        self.domain.as_ref().is_some_and(|d| d.is_admissible())
    }

    /// Whether reads that skip the schema-lease check in Go v8.5.8 may use the cached schema.
    pub fn can_serve_cached_read(&self) -> bool {
        self.domain
            .as_ref()
            .is_some_and(|d| d.can_serve_cached_read())
    }

    /// Whether the attached [`Domain`] is currently registered in etcd.
    pub fn is_registered(&self) -> bool {
        self.domain.as_ref().is_some_and(|d| d.is_registered())
    }

    /// Number of active in-flight synced PoC statements in the current registration epoch.
    pub fn in_flight(&self) -> usize {
        let cur_epoch = self.current_epoch();
        self.state
            .lock()
            .entries
            .values()
            .filter(|e| e.epoch == cur_epoch)
            .count()
    }

    /// Returns lightweight admission/invalidation counters.
    pub fn stats(&self) -> PocRegistryStats {
        PocRegistryStats {
            admitted: self.admitted.load(Ordering::Relaxed),
            invalidated: self.invalidated.load(Ordering::Relaxed),
            new_stack_pauses: self.new_stack_pauses.load(Ordering::Relaxed),
        }
    }

    fn current_epoch(&self) -> u64 {
        self.domain.as_ref().map_or(0, |d| d.reg_epoch())
    }

    /// Returns the schema version the router admits on the new stack, logging once per
    /// pause/resume transition (matching legacy `Registry::new_stack_schema_version`).
    pub fn new_stack_schema_version(&self) -> Result<i64, &'static str> {
        let r = match &self.domain {
            None => Err("not registered"),
            Some(dom) if !dom.ever_synced() => Err("not registered"),
            Some(dom) if !dom.can_serve_cached_read() => Err("deregistered"),
            Some(dom) => dom
                .info_schema_uncounted()
                .map(|is| is.schema_meta_version())
                .ok_or("no schema loaded"),
        };
        let paused = r.err();
        let mut state = self.state.lock();
        let switched = state.new_stack_paused != paused.is_some();
        state.new_stack_paused = paused.is_some();
        drop(state);
        if switched {
            let loaded = r.unwrap_or_else(|_| {
                self.domain
                    .as_ref()
                    .and_then(|d| d.info_schema_uncounted())
                    .map_or(0, |is| is.schema_meta_version())
            });
            match paused {
                Some(reason) => {
                    self.new_stack_pauses.fetch_add(1, Ordering::Relaxed);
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

    /// Lazily loads or returns the cached `tidb_meta::InfoSchema` matching `Domain`'s current
    /// schema version.
    async fn ensure_poc_schema(&self, schema_cache: &SchemaCache) -> Option<Arc<InfoSchema>> {
        let (target_ver, target_ts) = {
            let state = self.state.lock();
            if let (Some(ver), Some(cached)) = (state.latest_version, &state.cached_schema)
                && cached.version() >= ver
            {
                return Some(Arc::clone(cached));
            }
            let ver = state.latest_version.or_else(|| {
                self.domain
                    .as_ref()
                    .and_then(|d| d.info_schema_uncounted())
                    .map(|is| is.schema_meta_version())
            });
            let ts = if state.latest_ts > 0 {
                state.latest_ts
            } else {
                self.domain
                    .as_ref()
                    .map_or(0, |d| d.schema_validator().synced_ts())
            };
            (ver, ts)
        };
        if target_ts == 0 {
            return None;
        }
        let loaded = Box::pin(schema_cache.info_schema_at(target_ts))
            .await
            .ok()?;
        let mut state = self.state.lock();
        if target_ver.is_none_or(|v| loaded.version() >= v)
            && state
                .cached_schema
                .as_ref()
                .is_none_or(|c| loaded.version() > c.version())
        {
            state.cached_schema = Some(Arc::clone(&loaded));
        }
        Some(loaded)
    }

    /// Returns the cached PoC schema for name resolution (`USE`, `PREPARE`) when synced or cached
    /// reads are allowed.
    pub async fn schema_for_name_resolution(
        &self,
        schema_cache: &SchemaCache,
    ) -> Option<Arc<InfoSchema>> {
        if self.admissible() || self.can_serve_cached_read() {
            self.ensure_poc_schema(schema_cache).await
        } else {
            None
        }
    }

    /// Admits a PoC statement to synced mode if the attached [`Domain`] is admissible.
    pub async fn admit(self: &Arc<Self>, schema_cache: &SchemaCache) -> Option<Admission> {
        for _ in 0..3 {
            if !self.admissible() {
                return None;
            }
            let schema = self.ensure_poc_schema(schema_cache).await?;
            let mut state = self.state.lock();
            if !self.admissible() {
                return None;
            }
            let version = schema.version();
            let stale = state.latest_version.is_some_and(|v| version < v)
                || self
                    .domain
                    .as_ref()
                    .and_then(|d| d.info_schema_uncounted())
                    .is_some_and(|is| is.schema_meta_version() > version);
            if stale {
                drop(state);
                continue;
            }
            let id = state.next_id;
            state.next_id += 1;
            let epoch = self.current_epoch();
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
            return Some(Admission {
                schema,
                guard: StmtGuard {
                    registry: Arc::clone(self),
                    id,
                    epoch,
                    version,
                },
            });
        }
        None
    }

    /// Admits a cached autocommit MaxTS point get when [`Self::admit`] declined.
    pub async fn admit_cached(self: &Arc<Self>, schema_cache: &SchemaCache) -> Option<Admission> {
        for _ in 0..3 {
            if !self.can_serve_cached_read() {
                return None;
            }
            let schema = self.ensure_poc_schema(schema_cache).await?;
            let mut state = self.state.lock();
            if !self.can_serve_cached_read() {
                return None;
            }
            let version = schema.version();
            let stale = state.latest_version.is_some_and(|v| version < v)
                || self
                    .domain
                    .as_ref()
                    .and_then(|d| d.info_schema_uncounted())
                    .is_some_and(|is| is.schema_meta_version() > version);
            if stale {
                drop(state);
                continue;
            }
            let id = state.next_id;
            state.next_id += 1;
            let epoch = self.current_epoch();
            state.entries.insert(
                id,
                Entry {
                    version,
                    epoch,
                    tables: None,
                },
            );
            drop(state);
            return Some(Admission {
                schema,
                guard: StmtGuard {
                    registry: Arc::clone(self),
                    id,
                    epoch,
                    version,
                },
            });
        }
        None
    }

    /// Registers an open explicit/autocommit-0 PoC read-only transaction for MDL tracking.
    pub fn register_txn_mdl(self: &Arc<Self>) -> TxnMdlGuard {
        let mut state = self.state.lock();
        let id = state.next_id;
        state.next_id += 1;
        state.txn_locks.insert(id, HashMap::new());
        TxnMdlGuard {
            registry: Arc::clone(self),
            id,
        }
    }

    /// Whether every in-flight PoC statement in the current registration epoch is on schema
    /// version `>= version` (used by `Domain`'s MDL-OFF self-version gate).
    pub fn drained_below(&self, version: i64) -> bool {
        let cur_epoch = self.current_epoch();
        let state = self.state.lock();
        !state
            .entries
            .values()
            .any(|e| e.epoch == cur_epoch && e.version < version)
    }

    /// For each pending DDL job, whether no in-flight PoC statement (current epoch) or active
    /// explicit PoC read-only transaction holds an older schema version on any of its tables.
    pub fn jobs_ready(&self, jobs: &[MdlJob]) -> Vec<bool> {
        let cur_epoch = self.current_epoch();
        let state = self.state.lock();
        jobs.iter()
            .map(|job| {
                let blocked_by_stmt = state.entries.values().any(|e| {
                    e.epoch == cur_epoch
                        && e.version < job.version
                        && match &e.tables {
                            None => true,
                            Some(ts) => ts.iter().any(|t| job.table_ids.contains(t)),
                        }
                });
                if blocked_by_stmt {
                    return false;
                }
                let blocked_by_txn = state.txn_locks.values().any(|tables| {
                    job.table_ids
                        .iter()
                        .any(|tid| tables.get(tid).is_some_and(|&ver| ver < job.version))
                });
                !blocked_by_txn
            })
            .collect()
    }

    /// Converts `ResultCheck::SchemaChanged` to the canonical MySQL `8028` error.
    pub fn schema_changed_error() -> tidb_mysql_protocol::SqlError {
        let src = ErrInfoSchemaChanged.clone();
        let msg = src.to_string();
        let bare = msg.strip_prefix("[domain:8028]").unwrap_or(&msg).to_owned();
        tidb_mysql_protocol::SqlError::new(8028, bare).with_source_err(src)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::future::BoxFuture;
    use std::time::{Duration, SystemTime, UNIX_EPOCH};
    use tidb_domain::{
        DomainInitConfig, GlobalVersionEvent, InfoSyncer, RelatedSchemaChange, SchemaSyncer,
        ServerInfo,
    };
    use tidb_kv::kv::{Client, KvFuture, Snapshot, Storage, Transaction, TxnOption};
    use tidb_kv::version::Version;
    use tokio::sync::watch;

    struct DummySyncer {
        done_tx: watch::Sender<bool>,
    }

    impl DummySyncer {
        fn new() -> Arc<Self> {
            let (done_tx, _) = watch::channel(false);
            Arc::new(Self { done_tx })
        }
    }

    impl SchemaSyncer for DummySyncer {
        fn init(&self) -> BoxFuture<'_, Result<(), tidb_base::Error>> {
            Box::pin(async { Ok(()) })
        }
        fn recv_global_version(&self) -> BoxFuture<'_, GlobalVersionEvent> {
            Box::pin(std::future::pending())
        }
        fn watch_global_schema_ver(&self) {}
        fn update_self_version(
            &self,
            _job_id: i64,
            _version: i64,
        ) -> BoxFuture<'_, Result<(), tidb_base::Error>> {
            Box::pin(async { Ok(()) })
        }
        fn done(&self) -> watch::Receiver<bool> {
            self.done_tx.subscribe()
        }
        fn restart(&self) -> BoxFuture<'_, Result<(), tidb_base::Error>> {
            Box::pin(async { Ok(()) })
        }
        fn remove_self_version_path(&self) -> BoxFuture<'_, Result<(), tidb_base::Error>> {
            Box::pin(async { Ok(()) })
        }
        fn revoke_session(&self) -> BoxFuture<'_, ()> {
            Box::pin(async {})
        }
        fn close(&self) -> BoxFuture<'_, ()> {
            Box::pin(async {})
        }
    }

    struct DummyStorage;

    impl Storage for DummyStorage {
        fn begin<'a>(&'a self, _opts: &'a [TxnOption]) -> KvFuture<'a, Box<dyn Transaction>> {
            Box::pin(async { Err(tidb_base::errors::new("unused")) })
        }
        fn get_snapshot(&self, _ver: Version) -> Arc<dyn Snapshot> {
            unimplemented!("unused")
        }
        fn get_client(&self) -> Arc<dyn Client> {
            unimplemented!("unused")
        }
        fn close(&self) -> Result<(), tidb_base::Error> {
            Ok(())
        }
        fn uuid(&self) -> String {
            "dummy".to_owned()
        }
        fn current_version<'a>(&'a self, _scope: &'a str) -> KvFuture<'a, Version> {
            Box::pin(async { Err(tidb_base::errors::new("unused")) })
        }
        fn name(&self) -> String {
            "dummy".to_owned()
        }
        fn describe(&self) -> String {
            "dummy".to_owned()
        }
        fn get_min_safe_ts(&self, _scope: &str) -> u64 {
            0
        }
    }

    fn now_ts() -> u64 {
        let ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64;
        ms << 18
    }

    /// Regression test (#1453): a PoC synced read admitted on schema version `v10` that overlaps
    /// an unrelated table's DDL advancing the node to `v11` must return `ResultCheck::Valid`
    /// (not `SchemaChanged` / MySQL 8028), while a validator restart past `v10` still returns
    /// `ResultCheck::SchemaChanged`.
    #[tokio::test]
    async fn stmt_guard_check_results_survives_unrelated_ddl_without_8028() {
        let domain = Arc::new(tidb_domain::new_domain_with_lease(
            Arc::new(DummyStorage),
            Duration::from_secs(45),
        ));
        let _ = domain
            .init(DomainInitConfig {
                info_syncer: Some(InfoSyncer::new_unregistered(
                    ServerInfo::new("127.0.0.1".to_owned(), 4000, 10080),
                    None,
                    None,
                    None,
                )),
                schema_syncer: Some(DummySyncer::new()),
                skip_register_to_dashboard: true,
                ..Default::default()
            })
            .await;
        assert!(domain.is_registered());
        let ts1 = now_ts();
        domain.schema_validator().update(ts1, 0, 10, None);

        let registry = Arc::new(PocRegistry {
            domain: Some(Arc::clone(&domain)),
            state: Mutex::new(State::default()),
            admitted: AtomicU64::new(0),
            invalidated: AtomicU64::new(0),
            new_stack_pauses: AtomicU64::new(0),
        });
        let epoch = registry.current_epoch();
        let guard = StmtGuard {
            registry: Arc::clone(&registry),
            id: 1,
            epoch,
            version: 10,
        };
        registry.state.lock().entries.insert(
            1,
            Entry {
                version: 10,
                epoch,
                tables: Some(vec![101]),
            },
        );

        // An unrelated table (id = 202) undergoes DDL, advancing schema version 10 -> 11.
        let ts2 = ts1 + (1 << 18);
        let unrelated_change = RelatedSchemaChange {
            phy_tbl_ids: vec![202],
            action_types: vec![tidb_model::ActionAddColumn.0 as u64],
        };
        domain
            .schema_validator()
            .update(ts2, 10, 11, Some(&unrelated_change));

        // Read started at v10 / ts1 overlapping unrelated DDL v11 must succeed without spurious
        // 8028 (`check_with_mdl(ts, ver, Some(&[]), false, true)`).
        assert_eq!(
            guard.check_results(Some(ts1)).await,
            ResultCheck::Valid,
            "unrelated DDL overlapping a PoC read must not fail with 8028"
        );

        // After validator stop + restart at v12, v10 is older than restart_schema_ver -> 8028.
        domain.schema_validator().stop();
        domain.schema_validator().restart_at(12);
        domain
            .schema_validator()
            .update(ts2 + (1 << 18), 11, 12, None);
        assert_eq!(
            guard.check_results(Some(ts1)).await,
            ResultCheck::SchemaChanged,
            "schema version older than validator restart must still return SchemaChanged (8028)"
        );
    }
}
