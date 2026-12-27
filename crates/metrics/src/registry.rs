//! go-file: pkg/metrics/metrics.go
//! go-file: pkg/metrics/bindinfo.go
//! go-file: pkg/metrics/ddl.go
//! go-file: pkg/metrics/distsql.go
//! go-file: pkg/metrics/domain.go
//! go-file: pkg/metrics/executor.go
//! go-file: pkg/metrics/infoschema.go
//! go-file: pkg/metrics/meta.go
//! go-file: pkg/metrics/resource_group.go
//! go-file: pkg/metrics/server.go
//! go-file: pkg/metrics/session.go
//! go-file: pkg/metrics/stats.go
//! go-file: pkg/planner/core/metrics/metrics.go
//!
//! Go `pkg/metrics` initialization, registration, result-label helper, and simplified-metrics
//! toggle, mapped onto `tidb-metrics`'s Prometheus collectors.

use std::sync::{LazyLock, Mutex};

use prometheus::Gauge;

static SIMPLIFIED_MODE: Mutex<bool> = Mutex::new(false);

static SESSION_PLAN_CACHE_INSTANCE_PLAN_NUM: LazyLock<Gauge> = LazyLock::new(|| {
    crate::PLAN_CACHE_INSTANCE_PLAN_NUM.with_label_values(&[" session-plan-cache"])
});
static INSTANCE_PLAN_CACHE_INSTANCE_PLAN_NUM: LazyLock<Gauge> = LazyLock::new(|| {
    crate::PLAN_CACHE_INSTANCE_PLAN_NUM.with_label_values(&[" instance-plan-cache"])
});
static SESSION_PLAN_CACHE_INSTANCE_MEMORY_USAGE: LazyLock<Gauge> = LazyLock::new(|| {
    crate::PLAN_CACHE_INSTANCE_MEMORY_USAGE.with_label_values(&[" session-plan-cache"])
});
static INSTANCE_PLAN_CACHE_INSTANCE_MEMORY_USAGE: LazyLock<Gauge> = LazyLock::new(|| {
    crate::PLAN_CACHE_INSTANCE_MEMORY_USAGE.with_label_values(&[" instance-plan-cache"])
});
static INSTANCE_PLAN_CACHE_INSTANCE_NUM_EVICT: LazyLock<Gauge> = LazyLock::new(|| {
    crate::PLAN_CACHE_INSTANCE_PLAN_NUM.with_label_values(&[" instance-plan-cache-last-evict"])
});

/// Returns the session or instance plan cache plan count gauge (`pkg/planner/core/metrics/metrics.go:81`).
// go: pkg/planner/core/metrics/metrics.go GetPlanCacheInstanceNumCounter L2 (placed in tidb-metrics because tidb-domain rank 12 < tidb-planner rank 13)
pub fn get_plan_cache_instance_num_counter(instance_plan_cache: bool) -> &'static Gauge {
    if instance_plan_cache {
        &INSTANCE_PLAN_CACHE_INSTANCE_PLAN_NUM
    } else {
        &SESSION_PLAN_CACHE_INSTANCE_PLAN_NUM
    }
}

/// Returns the session or instance plan cache memory usage gauge (`pkg/planner/core/metrics/metrics.go:89`).
// go: pkg/planner/core/metrics/metrics.go GetPlanCacheInstanceMemoryUsage L2 (placed in tidb-metrics because tidb-domain rank 12 < tidb-planner rank 13)
pub fn get_plan_cache_instance_memory_usage(instance_plan_cache: bool) -> &'static Gauge {
    if instance_plan_cache {
        &INSTANCE_PLAN_CACHE_INSTANCE_MEMORY_USAGE
    } else {
        &SESSION_PLAN_CACHE_INSTANCE_MEMORY_USAGE
    }
}

/// Returns the instance plan cache eviction gauge (`pkg/planner/core/metrics/metrics.go:97`).
// go: pkg/planner/core/metrics/metrics.go GetPlanCacheInstanceEvict L2 (placed in tidb-metrics because tidb-domain rank 12 < tidb-planner rank 13)
pub fn get_plan_cache_instance_evict() -> &'static Gauge {
    &INSTANCE_PLAN_CACHE_INSTANCE_NUM_EVICT
}

/// Go `metrics.RetLabel(err)`: `"ok"` on success, `"err"` on failure.
// go: pkg/metrics/metrics.go RetLabel L1
pub fn ret_label(ok: bool) -> &'static str {
    if ok { "ok" } else { "err" }
}

/// Package `init()` entry point (`pkg/metrics/metrics.go:73`).
// go: pkg/metrics/metrics.go init L2 (Rust has no package init(); invoked by register_metrics at startup)
fn init() {
    init_metrics();
}

/// Initializes all read-side metric groups (`pkg/metrics/metrics.go:78`).
// go: pkg/metrics/metrics.go InitMetrics L2 (initializes all read-side groups; write/DDL/BR/GC/TTL/DXF/owner/telemetry groups are X)
pub fn init_metrics() {
    init_bindinfo_metrics();
    init_ddl_metrics();
    init_distsql_metrics();
    init_domain_metrics();
    init_executor_metrics();
    init_meta_metrics();
    init_server_metrics();
    init_session_metrics();
    init_stats_metrics();
    crate::topsql::init_topsql_metrics();
    init_resource_group_metrics();
    init_infoschema_v2_metrics();
    LazyLock::force(&crate::PANIC_TOTAL);
    LazyLock::force(&crate::MEMORY_USAGE);
}

/// Registers all read-side metrics in the default Prometheus registry (`pkg/metrics/metrics.go:124`).
// go: pkg/metrics/metrics.go RegisterMetrics L2 (eagerly forces LazyLock collectors which register into prometheus default registry)
pub fn register_metrics() {
    init();
    crate::register_all_eager_children();
}

/// Unregisters or re-registers the ported subset of Go's `unusedMetricsByGrafana` collectors
/// (`pkg/metrics/metrics.go:332`, driven by `SET GLOBAL tidb_simplified_metrics = ON|OFF`).
///
/// Ported TiDB collectors in Go's `unusedMetricsByGrafana`:
/// - `LoadTableCacheDurationHistogram` (`tidb_server_load_table_cache_seconds`)
/// - `InfoCacheCounters` (`tidb_domain_infocache_counters`)
/// - `ReadFromTableCacheCounter` (`tidb_server_read_from_tablecache_total`)
/// - `MemoryUsage` (`tidb_server_memory_usage`)
/// - `TokenGauge` (`tidb_server_tokens`)
///
/// Known gap (tracked in #1591): 3 TiKV client collectors in Go's `unusedMetricsByGrafana`
/// (`tidb_tikvclient_batch_wait_overload`, `tidb_sli_tikv_small_read_duration`, and
/// `tidb_sli_tikv_read_throughput`) are private statics in `client-rust` and remain visible in
/// simplified mode until `client-rust` exposes a toggle helper. The remaining 8 TiDB collectors
/// and 5 TiKV collectors in Go's list are not registered on this read-only node.
// go: pkg/metrics/metrics.go ToggleSimplifiedMode L2 (toggles the 5 ported TiDB collectors from Go's unusedMetricsByGrafana list)
pub fn toggle_simplified_mode(simplified: bool) {
    let mut is_simplified = SIMPLIFIED_MODE
        .lock()
        .expect("simplified_mode lock poisoned");
    if *is_simplified == simplified {
        return;
    }
    *is_simplified = simplified;
    let collectors: Vec<Box<dyn prometheus::core::Collector>> = vec![
        Box::new(crate::LOAD_TABLE_CACHE_DURATION_SECONDS.clone()),
        Box::new(crate::INFO_CACHE_COUNTERS.clone()),
        Box::new(crate::READ_FROM_TABLE_CACHE_COLLECTOR.clone()),
        Box::new(crate::MEMORY_USAGE.clone()),
        Box::new(crate::TOKENS.clone()),
    ];
    if simplified {
        for c in collectors {
            let _ = prometheus::unregister(c);
        }
    } else {
        for c in collectors {
            let _ = prometheus::register(c);
        }
    }
}

/// Returns whether simplified metrics mode is currently enabled (tests).
// glue: test accessor for SIMPLIFIED_MODE
pub fn is_simplified_mode() -> bool {
    *SIMPLIFIED_MODE
        .lock()
        .expect("simplified_mode lock poisoned")
}

/// Initializes SQL binding cache metrics (`pkg/metrics/bindinfo.go:21`).
// go: pkg/metrics/bindinfo.go InitBindInfoMetrics L1
pub fn init_bindinfo_metrics() {
    crate::init_bindinfo_metrics();
}

/// Initializes read-side schema-syncer DDL metrics (`pkg/metrics/ddl.go:118`).
// go: pkg/metrics/ddl.go InitDDLMetrics L2 (registers schema-syncer metrics used by tidb-domain; write-DDL backfill/worker metrics are X)
pub fn init_ddl_metrics() {
    LazyLock::force(&crate::DEPLOY_SYNCER_HISTOGRAM);
    LazyLock::force(&crate::UPDATE_SELF_VERSION_HISTOGRAM);
}

/// Initializes DistSQL metrics (`pkg/metrics/distsql.go:35`).
// go: pkg/metrics/distsql.go InitDistSQLMetrics L2 (registers all live read-side DistSQL metrics; Go DistSQLScanKeys*Histogram have 0 callers in v8.5.8)
pub fn init_distsql_metrics() {
    LazyLock::force(&crate::DISTSQL_QUERY);
    LazyLock::force(&crate::DISTSQL_COPR_CACHE);
    LazyLock::force(&crate::DISTSQL_PARTIAL_NUM);
    LazyLock::force(&crate::DISTSQL_COPR_CLOSEST_READ);
    LazyLock::force(&crate::DISTSQL_COPR_RESP_SIZE);
}

/// Initializes Domain metrics (`pkg/metrics/domain.go:33`).
// go: pkg/metrics/domain.go InitDomainMetrics L2 (registers all live read-side domain metrics; HandleSchemaValidate has 0 callers in Go v8.5.8)
pub fn init_domain_metrics() {
    LazyLock::force(&crate::LEASE_EXPIRE_TIME);
    LazyLock::force(&crate::LOAD_SCHEMA_COUNTER);
    LazyLock::force(&crate::LOAD_SCHEMA_DURATION);
    LazyLock::force(&crate::INFO_CACHE_COUNTERS);
    LazyLock::force(&crate::LOAD_PRIVILEGE_TOTAL);
    LazyLock::force(&crate::LOAD_SYSVAR_CACHE_TOTAL);
}

/// Initializes Executor metrics (`pkg/metrics/executor.go:81`).
// go: pkg/metrics/executor.go InitExecutorMetrics L2 (registers all read-side executor metrics incl. IndexLookUp, ExecPhaseDuration, DbStmtNodeCounter; write/MPP metrics are X/DEF.MPP)
pub fn init_executor_metrics() {
    LazyLock::force(&crate::EXPENSIVE_TOTAL);
    LazyLock::force(&crate::STATEMENT_TOTAL);
    LazyLock::force(&crate::DB_STMT_NODE_COUNTER);
    LazyLock::force(&crate::EXEC_PHASE_DURATION);
    LazyLock::force(&crate::ONGOING_TXN_DURATION);
    LazyLock::force(&crate::INDEX_LOOKUP_EXECUTOR_DURATION);
    LazyLock::force(&crate::INDEX_LOOKUP_ROWS);
    LazyLock::force(&crate::INDEX_LOOKUP_EXECUTOR_ROW_NUMBER);
    LazyLock::force(&crate::INDEX_LOOKUP_COP_TASK_COUNT);
}

/// Initializes InfoSchema v2 table cache metrics (`pkg/metrics/infoschema.go:37`).
// go: pkg/metrics/infoschema.go InitInfoSchemaV2Metrics L2 (registers infoschema v2 cache metrics; TableByNameDuration has 0 callers in Go v8.5.8)
pub fn init_infoschema_v2_metrics() {
    LazyLock::force(&crate::INFOSCHEMA_V2_CACHE);
    LazyLock::force(&crate::INFOSCHEMA_V2_CACHE_SIZE);
    LazyLock::force(&crate::INFOSCHEMA_V2_CACHE_LIMIT);
}

/// Initializes Meta metrics (`pkg/metrics/meta.go:33`).
// go: pkg/metrics/meta.go InitMetaMetrics L2 (registers read-side MetaHistogram; autoid write metrics are X)
pub fn init_meta_metrics() {
    LazyLock::force(&crate::META_HISTOGRAM);
}

/// Initializes Resource Group / runaway syncer metrics (`pkg/metrics/resource_group.go:63`).
// go: pkg/metrics/resource_group.go InitResourceGroupMetrics L2 (registers runaway checker + syncer metrics; write-side runaway flusher is X)
pub fn init_resource_group_metrics() {
    LazyLock::force(&crate::RUNAWAY_CHECKER_COUNTER);
    LazyLock::force(&crate::RUNAWAY_SYNCER_DURATION);
    LazyLock::force(&crate::RUNAWAY_SYNCER_INTERVAL);
    LazyLock::force(&crate::RUNAWAY_SYNCER_CHECKPOINT);
    LazyLock::force(&crate::RUNAWAY_SYNCER_COUNTER);
}

/// Initializes Server metrics (`pkg/metrics/server.go:80`).
// go: pkg/metrics/server.go InitServerMetrics L2 (registers all live read-side server metrics; write/MPP/Go-runtime-only metrics are X/DEF.MPP)
pub fn init_server_metrics() {
    LazyLock::force(&crate::PACKET_IO_BYTES);
    LazyLock::force(&crate::QUERY_DURATION);
    LazyLock::force(&crate::QUERY_TOTAL);
    LazyLock::force(&crate::CONNECTIONS);
    LazyLock::force(&crate::DISCONNECTION_TOTAL);
    LazyLock::force(&crate::PREPARED_STMTS);
    LazyLock::force(&crate::EXECUTE_ERROR_TOTAL);
    LazyLock::force(&crate::CRITICAL_ERROR_TOTAL);
    LazyLock::force(&crate::QUERY_RPC_COUNT);
    LazyLock::force(&crate::QUERY_PROCESSED_KEYS);
    LazyLock::force(&crate::SERVER_EVENT_TOTAL);
    LazyLock::force(&crate::CONFIG_STATUS);
    LazyLock::force(&crate::INTERNAL_SESSIONS);
    LazyLock::force(&crate::HANDSHAKE_ERROR_TOTAL);
    LazyLock::force(&crate::READ_FROM_TABLE_CACHE_COLLECTOR);
    LazyLock::force(&crate::LOAD_TABLE_CACHE_DURATION_SECONDS);
    LazyLock::force(&crate::PLAN_CACHE_TOTAL);
    LazyLock::force(&crate::PLAN_CACHE_MISS_TOTAL);
    LazyLock::force(&crate::PLAN_CACHE_INSTANCE_MEMORY_USAGE);
    LazyLock::force(&crate::PLAN_CACHE_INSTANCE_PLAN_NUM);
    LazyLock::force(&crate::GET_TOKEN_DURATION);
    LazyLock::force(&crate::MULTI_QUERY_NUM);
    LazyLock::force(&crate::SLOW_QUERY_PROCESS);
    LazyLock::force(&crate::SLOW_QUERY_COP);
    LazyLock::force(&crate::SLOW_QUERY_WAIT);
    LazyLock::force(&crate::SLOW_QUERY_COP_MVCC_RATIO);
    LazyLock::force(&crate::MAXPROCS);
    LazyLock::force(&crate::MEMORY_LIMIT);
    LazyLock::force(&crate::CPU_PROFILE_TOTAL);
    LazyLock::force(&crate::PD_API_EXECUTION_DURATION);
    LazyLock::force(&crate::PD_API_REQUEST_TOTAL);
    LazyLock::force(&crate::CONN_IDLE);
    LazyLock::force(&crate::SERVER_INFO);
    LazyLock::force(&crate::TOKENS);
    LazyLock::force(&crate::RC_CHECK_TS_CONFLICT_COUNTER);
}

/// Initializes Session metrics (`pkg/metrics/session.go:55`).
// go: pkg/metrics/session.go InitSessionMetrics L2 (registers all read-side session metrics incl. SessionRestrictedSQLCounter, TxnStatusEnteringCounter, TxnDurationHistogram; write/pessimistic txn metrics are X)
pub fn init_session_metrics() {
    LazyLock::force(&crate::PARSE_DURATION);
    LazyLock::force(&crate::COMPILE_DURATION);
    LazyLock::force(&crate::EXECUTE_DURATION);
    LazyLock::force(&crate::TRANSACTION_DURATION);
    LazyLock::force(&crate::STATEMENT_PER_TRANSACTION);
    LazyLock::force(&crate::SCHEMA_LEASE_ERROR_COUNTER);
    LazyLock::force(&crate::SESSION_RESTRICTED_SQL_TOTAL);
    LazyLock::force(&crate::RESOURCE_GROUP_QUERY_TOTAL);
    LazyLock::force(&crate::TXN_STATUS_ENTERING_COUNTER);
    LazyLock::force(&crate::TXN_DURATION_HISTOGRAM);
}

/// Initializes Statistics metrics (`pkg/metrics/stats.go:45`).
// go: pkg/metrics/stats.go InitStatsMetrics L2 (registers read-side stats cache/sync-load/healthy/delta-load metrics; auto-analyze/write stats metrics are X)
pub fn init_stats_metrics() {
    crate::init_stats_metrics();
}
