//! The domain crate (N0 rank 12): block D06.5, `pkg/domain`.
//!
//! Part 1 (specs/D06.5-domain, VS1-17): schema loading (`domain`).
//! Part 2a (VS1-17b): [`schema_validator`] and [`schema_checker`], driven by [`domain::Domain::reload_at`].
//! Part 2b (`T2b`): [`infosync`] (`InfoSyncer`, `ServerInfo`, topology, 4-way `minstartts`, cached `DDLOwner`).
//! Part 2c (`T2c`, VS1-17b 20/20): [`syncer`] (`EtcdSchemaSyncer`, `SchemaSyncer`) and
//! [`domain::Domain::load_schema_in_loop`].
//! Part 2e (`T2e`): [`mdl`] (`MinJobIDRefresher`, `MdlCheckTableInfo`,
//! [`domain::Domain::refresh_mdl_check_table_info`], [`domain::Domain::mdl_check_loop`]).
// N13 rule 5 (M-SHARE): a clone of an `Arc` is written `Arc::clone(&x)`.
#![warn(clippy::clone_on_ref_ptr)]

pub mod analyze_jobs;
pub mod bind_info;
pub mod bind_info_capture;
pub mod bind_info_write;
#[cfg(feature = "etcd")]
pub mod cluster;
pub mod column_stats_usage;
pub mod domain;
pub mod domain_runaway;
pub mod domain_sysvars;
pub mod domainctx;
pub mod infosync;
pub mod keys;
pub mod mdl;
pub mod meta_policy;
pub mod min_start_ts;
pub mod optimize_trace;
pub mod plan_cache;
pub mod privilege;
pub mod prometheus;
pub mod runaway;
pub mod runaway_watches;
pub mod schema_checker;
pub mod schema_validator;
pub mod server_id;
pub mod stats_history;
pub mod stats_kv;
pub mod status_vars;
pub mod syncer;
pub mod sysvar_sync;
pub mod topn_slow_query;
pub mod upgrade_guard;
pub mod user_attributes;

pub use analyze_jobs::{
    AnalyzeJobRow, MAX_ANALYZE_JOBS, decode_analyze_job_row, load_analyze_jobs,
    sort_and_limit_analyze_jobs,
};
pub use bind_info::{
    BIND_INFO_TIME_LAG_TOLERANCE_SECS, BUILTIN_PSEUDO_SQL_FOR_BIND_LOCK, BindInfoCache,
    BindInfoRow, BindInfoSnapshot, BindingCache, BindingValidationOutcome, DEFAULT_BIND_INFO_LEASE,
    ERR_BINDING_CACHE_MEM_EXCEEDED, FuzzyBindingCache, LAST_PLAN_BINDING_UPDATE_TIME,
    PrepareBindingHintsFn, calc_bind_cache_kv_mem, count_enabled_bindings_in_storage,
    is_binding_hint_preparer_registered, load_bind_info_entries_for_digest,
    load_bind_info_snapshot, load_bind_info_snapshot_with_loc, parse_bind_info_lease,
    set_prepare_binding_hints,
};
pub use bind_info_capture::{
    CaptureFilter, CaptureTableFilter, extract_capture_filter_from_rows, generate_binding_sql,
    load_capture_blacklist_rows, parse_capture_table_filter,
};
pub use bind_info_write::{
    BINDING_STATUS_DELETED, BINDING_STATUS_DISABLED, BINDING_STATUS_ENABLED, BINDING_STATUS_USING,
    BindInfoStore, BindInfoTxnError, BindInfoWriteSchema, BindInfoWriteTxn, GlobalBindingSpec,
    InvalidBindingCache, create_global_binding_in_storage, drop_global_binding_in_storage,
    encode_bind_info_record, encode_sql_index_kv, encode_time_index_kv,
    gc_global_binding_in_storage, lock_bind_info_table, new_invalid_binding_cache,
    resolve_bind_info_write_schema, run_pessimistic_bind_txn, set_global_binding_status_in_storage,
    sql_index_prefix_range, time_index_lt_range, utc_now_timestamp3,
    utc_timestamp3_from_system_time,
};
#[cfg(feature = "etcd")]
pub use cluster::ClusterDomainConfig;
pub use column_stats_usage::{
    ColumnStatsUsageRow, decode_column_stats_usage_row, load_column_stats_usage,
    load_column_stats_usage_for_table,
};
pub use domain::{
    AcquireServerIdFn, DEFAULT_SCHEMA_LEASE, DEFAULT_SCHEMA_RELOAD_INTERVAL, DEFAULT_STATS_LEASE,
    Domain, DomainInitConfig, ErrInfoSchemaChanged, ErrInfoSchemaExpired, OnSchemaReloadFn,
    RelatedSchemaChange, ReleaseServerIdFn, SelfVersionGate, SysProcesses, TrackProc, new_domain,
    new_domain_with_lease, new_domain_with_lease_and_guard, schema_reload_interval,
    validate_schema_lease_limits,
};
pub use domain_sysvars::change_pd_metadata_circuit_breaker_error_rate_threshold_ratio;
pub use domainctx::get_domain;
#[cfg(feature = "etcd")]
pub use infosync::EtcdClientBackend;
pub use infosync::{
    DdlOwnerCache, DynamicServerInfo, EtcdBackend, EtcdKv, EtcdSession, GetDDLOwnerFn,
    InfoSchemaMinTs, InfoSyncer, PdHttpResponse, READ_ONLY_LABEL_KEY, READ_ONLY_LABEL_VALUE,
    ServerInfo, ServerVersionInfo, TiCDCInfo, TiProxyServerInfo, TopologyInfo,
};
pub use mdl::{
    DEFAULT_MDL_CHECK_LOOK_DURATION, DEFAULT_MIN_JOB_ID_REFRESH_INTERVAL, DualStackMdlFilter,
    MdlCheckTableInfo, MinJobIDRefresher, get_min_job_id,
};
pub use meta_policy::{
    DEFAULT_META_FULL_LOAD_TIMEOUT, DEFAULT_META_JITTER_PERCENT, DEFAULT_META_PROBE_TIMEOUT,
    MetaReadPolicy, MetaReadTier,
};
pub use min_start_ts::{
    DEFAULT_GC_MAX_WAIT_SECS, DEFAULT_MIN_START_TS_INTERVAL, MinStartTsTracker, StartTsGuard,
    compute_min_start_ts, gc_max_wait_time_secs,
};
pub use plan_cache::{
    apply_instance_plan_cache_limits, instance_plan_cache_limits, set_new_instance_plan_cache,
};
pub use privilege::{
    PrivilegeEvent, PrivilegeSync, apply_privilege_reload_outcome, batch_read_more_data,
    decode_mysql_columns_priv, decode_mysql_db, decode_mysql_default_roles,
    decode_mysql_global_grants, decode_mysql_global_priv, decode_mysql_global_variables,
    decode_mysql_role_edges, decode_mysql_tables_priv, decode_mysql_user, decode_privilege_event,
    decode_set_to_privilege, load_default_password_lifetime_from_storage,
    load_privileges_from_storage, priv_reload_event,
};
pub use runaway_watches::{
    MAX_WATCH_LIST_CAP, RawRunawayWatch, RunawayWatchRow, decode_runaway_watch_row,
    filter_and_dedup_watches, format_action_string, format_utc_datetime, format_watch_type,
    load_runaway_watches,
};
pub use schema_checker::{
    IntSchemaVer, SCHEMA_OUT_OF_DATE_RETRY_INTERVAL_MS, SCHEMA_OUT_OF_DATE_RETRY_TIMES,
    SchemaChecker, SchemaVer, new_schema_checker, schema_out_of_date_retry_interval,
    schema_out_of_date_retry_times, set_schema_out_of_date_retry_interval,
    set_schema_out_of_date_retry_times,
};
pub use schema_validator::{
    CheckResult, FlashbackKiller, SchemaValidator, SchemaVerGetter, new_schema_validator,
};
pub use server_id::{
    KeeperAction, KillAllConnectionsFn, LOST_CONNECTION_TO_PD_TIMEOUT,
    SERVER_ID_CHECK_RESTORED_INTERVAL, SERVER_ID_KEEPALIVE_INTERVAL, SERVER_ID_TTL,
    ServerIdChangeFn, ServerIdTiming, init_by_ldflags_for_global_kill,
    propose_server_id_from_state, propose_server_id_from_used,
};
#[cfg(feature = "etcd")]
pub use server_id::{ServerIdLease, find_server_rpc_url};
pub use stats_history::table_historical_stats_to_json;
pub use stats_kv::{DomainStatsReadSnapshot, DomainStatsStorageReader};
pub use status_vars::{
    DdlStatusProvider, GcStatusProvider, STATUS_VAR_DDL_SCHEMA_VERSION, STATUS_VAR_SERVER_ID,
    STATUS_VAR_TIDB_GC_LAST_RUN_TIME, STATUS_VAR_TIDB_GC_LEADER_DESC,
    STATUS_VAR_TIDB_GC_LEADER_LEASE, STATUS_VAR_TIDB_GC_LEADER_UUID, STATUS_VAR_TIDB_GC_SAFE_POINT,
};
pub use syncer::{
    DDL_SESSION_TTL, DDLAllSchemaVersions, DDLAllSchemaVersionsByJob, DDLGlobalSchemaVersion,
    EtcdSchemaSyncer, GlobalVersionEvent, InitialVersion, KEY_OP_DEFAULT_RETRY_CNT,
    KEY_OP_DEFAULT_TIMEOUT, KEY_OP_RETRY_INTERVAL, OnGlobalVersionFn, SchemaSyncer,
    new_etcd_syncer,
};
pub use sysvar_sync::{OnRebuildCallback, SysVarSync};
pub use topn_slow_query::SlowQueryInfo;
pub use upgrade_guard::{
    BootstrapSource, OnNodeRefusalFn, RefusalBackoff, SystableSource, UpgradeGuard,
    classify_systable_error, classify_systable_error_msg, decode_and_validate_core_systable,
    extract_core_systable_from_error, validate_core_systable_schema,
};
pub use user_attributes::{
    ShowCreateUserRow, UserAttributeRow, decode_show_create_user_row, decode_user_attributes_row,
    load_show_create_user, load_user_attributes,
};

/// Serializes unit tests in this crate that mutate or assert on process-global state
/// (`EnableMDL`, `maxDeltaSchemaCount`, retry atomics, and Prometheus metrics).
#[cfg(test)]
pub(crate) static TEST_GLOBAL_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// Panic-safe RAII guard that restores process-global `EnableMDL` on drop.
/// Callers must hold [`TEST_GLOBAL_LOCK`] for the entire lifetime of this guard.
#[cfg(test)]
pub(crate) struct EnableMdlGuard(bool);

#[cfg(test)]
impl EnableMdlGuard {
    pub(crate) fn save() -> Self {
        use std::sync::atomic::Ordering;
        Self(tidb_sessionctx::variable::tidb_vars::EnableMDL.load(Ordering::SeqCst))
    }

    pub(crate) fn set(val: bool) -> Self {
        use std::sync::atomic::Ordering;
        let prev = tidb_sessionctx::variable::tidb_vars::EnableMDL.swap(val, Ordering::SeqCst);
        Self(prev)
    }
}

#[cfg(test)]
impl Drop for EnableMdlGuard {
    fn drop(&mut self) {
        use std::sync::atomic::Ordering;
        tidb_sessionctx::variable::tidb_vars::EnableMDL.store(self.0, Ordering::SeqCst);
    }
}
