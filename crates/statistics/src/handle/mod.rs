//! go-file: pkg/statistics/handle/handle.go
//!
//! Read-only statistics `Handle` managing the stats cache, bootstrap loader, async load
//! storage reader, lease, and system-schema filtering (block D11.2).

pub mod bootstrap;
pub mod cache;
pub mod logutil;
pub mod metrics;
pub mod storage_read;
pub mod syncload;
pub mod util;

use std::collections::HashSet;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, RwLock};
use std::time::Duration;

use tidb_base::Error;
use tidb_base::structured_log::LogLevel;
use tidb_infoschema::{InfoSchemaV2, autoid};
use tidb_model::{StatsLoadItem, TableInfo, TempTableNone};
use tidb_sessionctx::stmtctx::StatementContext;
use tokio::sync::watch;

use crate::table::{Table, pseudo_table};

use self::bootstrap::DEFAULT_INIT_STATS_MAX_CONCURRENCY;
use self::cache::{
    CacheUpdate, StatsCacheDeps, StatsCacheImpl, StatsTableRowCache, new_stats_cache_impl,
};
use self::storage_read::{StatsReader, StatsStorageReader};
use self::syncload::{NeededItemTask, SkipColumnTypesProvider, StatsSyncLoad, new_stats_sync_load};
use self::util::{LeaseGetter, TableInfoGetterImpl, new_lease_getter, new_table_info_getter};

/// StatsOwnerKey is the stats owner path that is saved to etcd.
pub const STATS_OWNER_KEY: &str = "/tidb/stats/owner";
/// StatsPrompt is the prompt for stats owner manager.
pub const STATS_PROMPT: &str = "stats";

/// Provider returning the latest [`InfoSchemaV2`] for `Handle::is_system_table`.
pub type InfoSchemaProvider = Arc<dyn Fn() -> Option<Arc<InfoSchemaV2>> + Send + Sync>;

/// Read-only statistics handle (D11.2, rank 10).
pub struct Handle {
    lease_getter: Arc<dyn LeaseGetter>,
    table_info_getter: Arc<TableInfoGetterImpl>,
    storage_reader: Arc<dyn StatsStorageReader>,
    stats_cache: Arc<StatsCacheImpl>,
    table_row_stats_cache: Arc<StatsTableRowCache>,
    stats_reader: StatsReader,
    stats_sync_load: Arc<StatsSyncLoad>,
    info_schema_provider: Option<InfoSchemaProvider>,
    system_db_id_cache: RwLock<HashSet<i64>>, // N13-allow: Go sync.Map caching system DB IDs, not shared stats metadata
    init_stats_done_tx: watch::Sender<bool>, // N13-allow: sticky InitStatsDone completion channel (Go chan struct{} closed once)
    init_stats_max_concurrency: AtomicUsize, // N13-allow: bounded concurrency limit for 2-thread ControlRuntime
}

// glue: system schema check matching pkg/util/filter/schema.go IsSystemSchema (avoiding duplicate // go: annotation with tidb-planner)
fn is_system_schema_name(schema: &str) -> bool {
    matches!(
        schema.to_ascii_uppercase().as_str(),
        "DM_HEARTBEAT"
            | "SYS"
            | "MYSQL"
            | "INFORMATION_SCHEMA"
            | "INSPECTION_SCHEMA"
            | "PERFORMANCE_SCHEMA"
            | "METRICS_SCHEMA"
    )
}

/// NewHandle creates a read-only statistics `Handle`.
// go: NewHandle L2 (read-only handle takes StatsStorageReader + InfoSchemaProvider instead of SysSessionPool and write-path sub-handlers)
pub fn new_handle(
    lease: Duration,
    storage_reader: Arc<dyn StatsStorageReader>,
    info_schema_provider: Option<InfoSchemaProvider>,
) -> Result<Arc<Handle>, Error> {
    let lease_getter: Arc<dyn LeaseGetter> = new_lease_getter(lease);
    let table_info_getter = Arc::new(new_table_info_getter());
    let deps = Arc::new(StatsCacheDeps {
        lease_getter: Arc::clone(&lease_getter),
        table_info_getter: Arc::clone(&table_info_getter),
        storage_reader: Arc::clone(&storage_reader),
    });
    let stats_cache = new_stats_cache_impl(Some(deps))?;
    let stats_reader = StatsReader::new(
        Arc::clone(&storage_reader),
        Arc::clone(&stats_cache),
        Arc::clone(&lease_getter),
        Arc::clone(&table_info_getter),
    );
    let stats_sync_load = new_stats_sync_load(
        Arc::clone(&stats_cache),
        Arc::clone(&storage_reader),
        Arc::clone(&lease_getter),
        Arc::clone(&table_info_getter),
        info_schema_provider.clone(),
    );
    let (init_stats_done_tx, _) = watch::channel(false);
    Ok(Arc::new(Handle {
        lease_getter,
        table_info_getter,
        storage_reader,
        stats_cache,
        table_row_stats_cache: Arc::new(StatsTableRowCache::new()),
        stats_reader,
        stats_sync_load,
        info_schema_provider,
        system_db_id_cache: RwLock::new(HashSet::new()), // N13-allow: systemDBIDCache constructor
        init_stats_done_tx,
        init_stats_max_concurrency: AtomicUsize::new(DEFAULT_INIT_STATS_MAX_CONCURRENCY), // N13-allow: concurrency bound constructor
    }))
}

impl Handle {
    // glue: returns cloned StatsCacheDeps for bootstrap temporary cache construction
    pub(crate) fn stats_cache_deps(&self) -> Option<Arc<StatsCacheDeps>> {
        Some(Arc::new(StatsCacheDeps {
            lease_getter: Arc::clone(&self.lease_getter),
            table_info_getter: Arc::clone(&self.table_info_getter),
            storage_reader: Arc::clone(&self.storage_reader),
        }))
    }

    /// Returns the underlying `StatsCacheImpl`.
    // glue: accessor for StatsCacheImpl
    pub fn stats_cache(&self) -> &Arc<StatsCacheImpl> {
        &self.stats_cache
    }

    /// Returns the process-wide [`StatsTableRowCache`] (`cache.TableRowStatsCache`).
    // glue: accessor for process-wide StatsTableRowCache
    pub fn table_row_stats_cache(&self) -> &Arc<StatsTableRowCache> {
        &self.table_row_stats_cache
    }

    /// Refreshes the process-wide [`StatsTableRowCache`] at a fresh TSO for `ids`
    /// (empty `ids` loads all tables).
    // glue: delegates to StatsTableRowCache::update_by_id using Handle.storage_reader
    pub async fn update_table_row_stats_cache(&self, ids: &[i64]) -> Result<(), Error> {
        self.table_row_stats_cache
            .update_by_id(self.storage_reader.as_ref(), ids)
            .await
    }

    /// Returns the read-only `StatsReader` facade.
    // glue: accessor for StatsReader
    pub fn stats_reader(&self) -> &StatsReader {
        &self.stats_reader
    }

    /// Returns the `TableInfoGetterImpl`.
    // glue: accessor for TableInfoGetterImpl
    pub fn table_info_getter(&self) -> &TableInfoGetterImpl {
        &self.table_info_getter
    }

    /// Returns the current stats lease.
    // glue: delegates to LeaseGetter.Lease
    pub fn lease(&self) -> Duration {
        self.lease_getter.lease()
    }

    /// Updates the stats lease (tests).
    // glue: delegates to LeaseGetter.SetLease
    pub fn set_lease(&self, lease: Duration) {
        self.lease_getter.set_lease(lease);
    }

    /// Returns the synchronous stats loader (`StatsSyncLoad`).
    // glue: accessor for StatsSyncLoad
    pub fn stats_sync_load(&self) -> &Arc<StatsSyncLoad> {
        &self.stats_sync_load
    }

    /// Installs an optional `tidb_analyze_skip_column_types` provider on `StatsSyncLoad`.
    // glue: forwards sysvar provider to StatsSyncLoad
    pub fn set_skip_column_types_provider(&self, provider: Option<SkipColumnTypesProvider>) {
        self.stats_sync_load
            .set_skip_column_types_provider(provider);
    }

    /// Sends sync-load requests for needed columns/indices.
    // glue: promoted method StatsSyncLoad.SendLoadRequests on Handle
    pub fn send_load_requests(
        &self,
        sc: &mut StatementContext,
        needed_hist_items: &[StatsLoadItem],
        timeout: Duration,
    ) -> Result<(), Error> {
        self.stats_sync_load
            .send_load_requests(sc, needed_hist_items, timeout)
    }

    /// Synchronously waits for pending sync-load requests until timeout.
    // glue: promoted method StatsSyncLoad.SyncWaitStatsLoad on Handle
    pub fn sync_wait_stats_load(&self, sc: &mut StatementContext) -> Result<(), Error> {
        self.stats_sync_load.sync_wait_stats_load(sc)
    }

    // glue: promoted async SyncWaitStatsLoad on Handle (#1270)
    pub async fn sync_wait_stats_load_async(&self, sc: &mut StatementContext) -> Result<(), Error> {
        self.stats_sync_load.sync_wait_stats_load_async(sc).await
    }

    /// Appends a single sync-load task to `NeededItemsCh` (for tests).
    // glue: promoted method StatsSyncLoad.AppendNeededItem on Handle
    pub fn append_needed_item(&self, task: NeededItemTask, timeout: Duration) -> Result<(), Error> {
        self.stats_sync_load.append_needed_item(task, timeout)
    }

    /// Runs a background sync-load worker loop until `exit_rx` signals shutdown.
    // glue: promoted method StatsSyncLoad.SubLoadWorker on Handle
    pub async fn sub_load_worker(&self, exit_rx: watch::Receiver<bool>) {
        self.stats_sync_load.sub_load_worker(exit_rx).await;
    }

    /// Processes a single sync-load task (primarily for tests).
    // glue: promoted method StatsSyncLoad.HandleOneTask on Handle
    pub async fn handle_one_task(
        &self,
        last_task: Option<NeededItemTask>,
        exit_rx: &mut watch::Receiver<bool>,
    ) -> (Option<NeededItemTask>, Option<Error>) {
        self.stats_sync_load
            .handle_one_task(last_task, exit_rx)
            .await
    }

    /// Incrementally updates cached table stats since the last check version.
    // glue: promoted method StatsCacheImpl.Update on Handle
    pub async fn update(&self, is: &InfoSchemaV2) -> Result<(), Error> {
        self.stats_cache.update(is, &[]).await
    }

    /// Returns the subset of `table_ids` currently recorded in `mysql.stats_table_locked`
    /// (`pkg/statistics/handle/lockstats/{lock_stats,query_lock}.go` `GetLockedTables`).
    // glue: promoted StatsLock.GetLockedTables over StatsStorageReader::open_snapshot -> read_stats_table_locked
    pub async fn get_locked_tables(&self, table_ids: &[i64]) -> Result<HashSet<i64>, Error> {
        let snap = self.storage_reader.open_snapshot(None).await?;
        let rows = snap.read_stats_table_locked().await?;
        if rows.is_empty() {
            return Ok(HashSet::new());
        }
        let all_locked: HashSet<i64> = rows.into_iter().collect();
        let mut out = HashSet::with_capacity(all_locked.len().min(table_ids.len()));
        for &tid in table_ids {
            if all_locked.contains(&tid) {
                out.insert(tid);
            }
        }
        Ok(out)
    }

    /// Loads asynchronously queued column/index histograms into the stats cache.
    // glue: promoted method StatsReader.LoadNeededHistograms on Handle
    pub async fn load_needed_histograms(&self, is: &InfoSchemaV2) -> Result<(), Error> {
        self.stats_reader.load_needed_histograms(is).await
    }

    /// Marks `InitStats` / `InitStatsLite` complete (Go `close(statsHandle.InitStatsDone)`).
    // glue: Go Handle.InitStatsDone channel close equivalent
    pub fn mark_init_stats_done(&self) {
        self.init_stats_done_tx.send_replace(true);
    }

    /// Returns whether `InitStats` / `InitStatsLite` has finished.
    // glue: non-blocking probe for Handle.InitStatsDone
    pub fn is_init_stats_done(&self) -> bool {
        *self.init_stats_done_tx.borrow()
    }

    /// Subscribes to `InitStatsDone` completion.
    // glue: receiver for Handle.InitStatsDone
    pub fn subscribe_init_stats_done(&self) -> watch::Receiver<bool> {
        self.init_stats_done_tx.subscribe()
    }

    /// Waits until `InitStats` / `InitStatsLite` has completed; returns immediately if already done.
    // glue: Go `<-statsHandle.InitStatsDone` equivalent
    pub async fn wait_init_stats_done(&self) {
        let mut rx = self.init_stats_done_tx.subscribe();
        if *rx.borrow() {
            return;
        }
        while rx.changed().await.is_ok() {
            if *rx.borrow() {
                return;
            }
        }
    }

    /// Returns the configured upper bound on concurrent `InitStats` paging tasks.
    // glue: ControlRuntime bounded concurrency getter
    pub fn init_stats_max_concurrency(&self) -> usize {
        self.init_stats_max_concurrency
            .load(Ordering::Relaxed)
            .max(1)
    }

    /// Overrides the maximum concurrent `InitStats` paging tasks (clamped to >= 1).
    // glue: ControlRuntime bounded concurrency setter
    pub fn set_init_stats_max_concurrency(&self, max_concurrency: usize) {
        self.init_stats_max_concurrency
            .store(max_concurrency.max(1), Ordering::Relaxed);
    }

    /// Clear clears the stats cache and system DB ID cache (only for test).
    // go: Handle.Clear L2 (read-only handle has no DDL event channel or session stats delta list)
    pub fn clear(&self) {
        self.stats_cache.clear();
        self.reset_system_db_id_cache();
    }

    // go: Handle.resetSystemDBIDCache L1
    fn reset_system_db_id_cache(&self) {
        let mut guard = self
            .system_db_id_cache
            .write()
            .expect("systemDBIDCache lock poisoned");
        guard.clear();
    }

    /// GetSystemDBIDCacheLenForTest gets the length of systemDBIDCache, only for test.
    // go: Handle.GetSystemDBIDCacheLenForTest L1
    pub fn get_system_db_id_cache_len_for_test(&self) -> usize {
        let guard = self
            .system_db_id_cache
            .read()
            .expect("systemDBIDCache lock poisoned");
        guard.len()
    }

    /// Removes expired/stale fake items from the stats cache and returns the count of
    /// histograms currently in flight (`SHOW HISTOGRAMS_IN_FLIGHT`).
    // glue: forwards to storage_read::clean_fake_items_for_show_hist_in_flights
    pub fn clean_fake_items_for_show_hist_in_flights(&self) -> usize {
        storage_read::clean_fake_items_for_show_hist_in_flights(&self.stats_cache)
    }

    /// GetPhysicalTableStats retrieves the statistics for a physical table from cache or
    /// creates a pseudo statistics table.
    // go: Handle.GetPhysicalTableStats L1
    pub fn get_physical_table_stats(
        &self,
        physical_table_id: i64,
        tbl_info: &TableInfo,
    ) -> Arc<Table> {
        let tbl_stats = self.get_stats_by_physical_id(physical_table_id, Some(tbl_info));
        tbl_stats.expect("stats should not be nil when tbl_info is provided")
    }

    /// GetNonPseudoPhysicalTableStats retrieves the statistics for a physical table from
    /// cache, returning `None` if absent.
    // go: Handle.GetNonPseudoPhysicalTableStats L1
    pub fn get_non_pseudo_physical_table_stats(
        &self,
        physical_table_id: i64,
    ) -> Option<Arc<Table>> {
        self.get_stats_by_physical_id(physical_table_id, None)
    }

    // go: Handle.getStatsByPhysicalID L1
    fn get_stats_by_physical_id(
        &self,
        physical_table_id: i64,
        tbl_info: Option<&TableInfo>,
    ) -> Option<Arc<Table>> {
        if let Some(tbl) = self.stats_cache.get(physical_table_id) {
            return Some(tbl);
        }
        let tbl_info = tbl_info?;

        let mut tbl = pseudo_table(tbl_info, false, true);
        tbl.physical_id = physical_table_id;
        let tbl = Arc::new(tbl);

        let should_cache_pseudo =
            tbl_info.get_partition_info().is_none() || self.stats_cache.len() < 64;
        if !should_cache_pseudo {
            return Some(tbl);
        }

        let is_temp_table = tbl_info.temp_table_type != TempTableNone;
        if is_temp_table {
            return Some(tbl);
        }

        if self.info_schema_provider.is_none() {
            // Mirror Go intest fallback when SPool() == nil: skip system table check and cache.
            self.stats_cache.update_stats_cache(CacheUpdate {
                updated: vec![Arc::clone(&tbl)],
                ..CacheUpdate::default()
            });
            return Some(tbl);
        }

        let is_system = match self.is_system_table(physical_table_id, tbl_info) {
            Ok(v) => v,
            Err(err) => {
                if logutil::stats_err_verbose_sample_logger()
                    .should_emit(LogLevel::Warn, "Check system table failed")
                {
                    tidb_base::log_err_verbose!(
                        LogLevel::Warn,
                        "Check system table failed",
                        "category" => "stats",
                        "tableID" => physical_table_id,
                        "dbID" => tbl_info.dbid,
                        "error" => &err
                    );
                }
                return Some(tbl);
            }
        };

        if is_system {
            return Some(tbl);
        }

        self.stats_cache.update_stats_cache(CacheUpdate {
            updated: vec![Arc::clone(&tbl)],
            ..CacheUpdate::default()
        });
        Some(tbl)
    }

    // go: Handle.isSystemTable L2 (reads InfoSchema directly via InfoSchemaProvider instead of borrowing a session from SPool)
    fn is_system_table(
        &self,
        _physical_table_id: i64,
        tbl_info: &TableInfo,
    ) -> Result<bool, Error> {
        let db_id = tbl_info.dbid;
        if autoid::is_mem_schema_id(db_id) {
            return Ok(true);
        }
        {
            let guard = self
                .system_db_id_cache
                .read()
                .expect("systemDBIDCache lock poisoned");
            if guard.contains(&db_id) {
                return Ok(true);
            }
        }
        let provider = self
            .info_schema_provider
            .as_ref()
            .ok_or_else(|| tidb_base::errors::new("InfoSchemaProvider is not configured"))?;
        let is =
            provider().ok_or_else(|| tidb_base::errors::new("InfoSchema is not initialized"))?;
        let mut is_system = false;
        if let Some(db) = is.schema_by_id(db_id)
            && is_system_schema_name(&db.name.l)
        {
            is_system = true;
        }
        if is_system {
            let mut guard = self
                .system_db_id_cache
                .write()
                .expect("systemDBIDCache lock poisoned");
            guard.insert(db_id);
        }
        Ok(is_system)
    }

    /// FlushStats flushes cached stats deltas into store (read-only node: no delta writes).
    // go: Handle.FlushStats L2 (read-only node does not write stats deltas to TiKV; delegated to Go TiDB)
    pub fn flush_stats(&self) {}

    /// StartWorker starts the background stats usage collector (read-only node: no-op).
    // go: Handle.StartWorker L2 (read-only node does not run write-path StatsUsage collector; delegated to Go TiDB)
    pub fn start_worker(&self) {}

    /// Close stops the stats cache and clears internal caches.
    // go: Handle.Close L2 (read-only handle closes StatsCache, StatsSyncLoad queues, and clears systemDBIDCache; no Pool/StatsUsage/StatsAnalyze)
    pub fn close(&self) {
        self.stats_sync_load.close();
        self.stats_cache.close();
        self.reset_system_db_id_cache();
    }
}
