//! Exhaustive anti-omission guard for all registered `SetGlobal` system variables (#1602).
//!
//! Whenever a system variable has a `SetGlobal` hook (`sv.set_global.is_some()` or
//! `sv.go_hooks & HOOK_SET_GLOBAL != 0`), `SysVarSync` on a read-only node only runs hooks
//! explicitly wired in `READONLY_MEMORY_GLOBAL_SYSVARS`, `sync_readonly_memory_globals`, or
//! `tidb_domain::sysvar_sync`. This test ensures every such variable has an explicit, reviewed
//! classification and non-empty rationale so new or ported `SetGlobal` hooks cannot silently go
//! unsynced.

use std::collections::{BTreeMap, BTreeSet};

use tidb_sessionctx::variable::session::READONLY_MEMORY_GLOBAL_SYSVARS;
use tidb_sessionctx::variable::variable::{
    HOOK_SET_GLOBAL, TIDB_RS_DEFAULT_OVERRIDES, get_sys_vars,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SyncDisposition {
    /// Synced by `sync_readonly_memory_globals` via `READONLY_MEMORY_GLOBAL_SYSVARS`.
    SyncedInWhitelist,
    /// Synced explicitly outside the whitelist loop (in `sync_readonly_memory_globals` or
    /// `tidb_domain::sysvar_sync`).
    SyncedSpecial,
    /// Listed in `TIDB_RS_DEFAULT_OVERRIDES` and intentionally skipped by
    /// `sync_readonly_memory_globals` so cluster Go defaults cannot overwrite tidb-rs defaults.
    OverriddenDefault,
    /// Affects read-path behavior but is tracked as a known follow-up gap (e.g. `tidb_store_limit`
    /// standalone PR or `client-rust` dynamic PD options).
    KnownGap,
    /// Write / DDL / DML / Analyze / TTL / GC / password-write / DXF variable that does not apply
    /// on a read-only node (including Go's `SkipSysvarCache` variables).
    IntentionallySkippedReadOnly,
    /// No runtime impact on `SysVarSync` (node-local `ScopeInstance` never synced in Go, Go GC
    /// tuner, session-inherited-only hook, deprecated no-op, unported TiFlash/MPP or LDAP plugin).
    NoImpact,
}

use SyncDisposition::*;

/// Exhaustive classification of every registered system variable with a `SetGlobal` hook.
const AUDIT: &[(&str, SyncDisposition, &str)] = &[
    // --- Synced via READONLY_MEMORY_GLOBAL_SYSVARS (39 active + 1 OverriddenDefault below) ---
    (
        "tidb_server_memory_limit",
        SyncedInWhitelist,
        "Synced to ServerMemoryLimit & origin text",
    ),
    (
        "tidb_server_memory_limit_sess_min_size",
        SyncedInWhitelist,
        "Synced to ServerMemoryLimitSessMinSize",
    ),
    (
        "tidb_mem_oom_action",
        SyncedInWhitelist,
        "Synced to OOMAction",
    ),
    (
        "tidb_enable_tmp_storage_on_oom",
        SyncedInWhitelist,
        "Synced to EnableTmpStorageOnOOM",
    ),
    (
        "tidb_query_log_max_len",
        SyncedInWhitelist,
        "Synced to QueryLogMaxLen",
    ),
    (
        "tidb_generate_binary_plan",
        SyncedInWhitelist,
        "Synced to GenerateBinaryPlan",
    ),
    (
        "tidb_slow_log_rules",
        SyncedInWhitelist,
        "Synced to GlobalSlowLogRules",
    ),
    (
        "tidb_slow_log_max_per_sec",
        SyncedInWhitelist,
        "Synced to GlobalSlowLogRateLimiter",
    ),
    (
        "max_prepared_stmt_count",
        SyncedInWhitelist,
        "Synced to MaxPreparedStmtCountValue",
    ),
    (
        "tidb_table_cache_lease",
        SyncedInWhitelist,
        "Synced to TableCacheLease",
    ),
    (
        "tidb_enable_stmt_summary",
        SyncedInWhitelist,
        "Synced to statements summary Enabled + V2Ops",
    ),
    (
        "tidb_stmt_summary_internal_query",
        SyncedInWhitelist,
        "Synced to statements summary EnableInternalQuery + V2Ops",
    ),
    (
        "tidb_stmt_summary_refresh_interval",
        SyncedInWhitelist,
        "Synced to statements summary RefreshInterval + V2Ops",
    ),
    (
        "tidb_stmt_summary_history_size",
        SyncedInWhitelist,
        "Synced to statements summary HistorySize + V2Ops",
    ),
    (
        "tidb_stmt_summary_max_stmt_count",
        SyncedInWhitelist,
        "Synced to statements summary MaxStmtCount + V2Ops",
    ),
    (
        "tidb_stmt_summary_max_sql_length",
        SyncedInWhitelist,
        "Synced to statements summary MaxSQLLength + V2Ops",
    ),
    (
        "tidb_top_sql_max_time_series_count",
        SyncedInWhitelist,
        "Synced to TopSQLMaxStatementCount",
    ),
    (
        "tidb_top_sql_max_meta_count",
        SyncedInWhitelist,
        "Synced to TopSQLMaxCollect",
    ),
    (
        "tidb_top_sql_sample_rate",
        SyncedInWhitelist,
        "Synced to topsql_state sample rate (Rust-registered global var)",
    ),
    (
        "tidb_enable_noop_variables",
        SyncedInWhitelist,
        "Synced to EnableNoopVariables",
    ),
    (
        "tidb_prepared_plan_cache_memory_guard_ratio",
        SyncedInWhitelist,
        "Synced to PreparedPlanCacheMemoryGuardRatio",
    ),
    (
        "tidb_instance_plan_cache_reserved_percentage",
        SyncedInWhitelist,
        "Synced to InstancePlanCacheReservedPercentage",
    ),
    (
        "tidb_instance_plan_cache_max_size",
        SyncedInWhitelist,
        "Synced to InstancePlanCacheMaxMemSize",
    ),
    (
        "tidb_ignore_inlist_plan_digest",
        SyncedInWhitelist,
        "Synced to IgnoreInlistPlanDigest",
    ),
    (
        "tidb_stats_load_pseudo_timeout",
        SyncedInWhitelist,
        "Synced to StatsLoadPseudoTimeout",
    ),
    (
        "tidb_stats_load_sync_wait",
        SyncedInWhitelist,
        "Synced to StatsLoadSyncWait",
    ),
    (
        "tidb_mem_quota_binding_cache",
        SyncedInWhitelist,
        "Synced to MemQuotaBindingCache",
    ),
    (
        "tidb_schema_version_cache_limit",
        SyncedInWhitelist,
        "Synced to SchemaVersionCacheLimit + Domain InfoCache::re_size",
    ),
    (
        "tidb_max_delta_schema_count",
        SyncedInWhitelist,
        "Synced to MaxDeltaSchemaCount",
    ),
    (
        "max_user_connections",
        SyncedInWhitelist,
        "Synced to MaxUserConnectionsValue",
    ),
    (
        "performance_schema_session_connect_attrs_size",
        SyncedInWhitelist,
        "Synced to ConnectAttrsSize",
    ),
    (
        "tidb_enable_local_txn",
        SyncedInWhitelist,
        "Synced to EnableLocalTxn",
    ),
    ("tidb_redact_log", SyncedInWhitelist, "Synced to RedactLog"),
    (
        "tidb_memory_usage_alarm_ratio",
        SyncedInWhitelist,
        "Synced to MemoryUsageAlarmRatio atomic (watchdog not yet wired)",
    ),
    (
        "tidb_memory_usage_alarm_keep_record_num",
        SyncedInWhitelist,
        "Synced to MemoryUsageAlarmKeepRecordNum atomic (watchdog not yet wired)",
    ),
    (
        "tidb_resource_control_strict_mode",
        SyncedInWhitelist,
        "Synced to EnableResourceControlStrictMode",
    ),
    (
        "tidb_simplified_metrics",
        SyncedInWhitelist,
        "Synced to metrics simplified-mode toggle",
    ),
    (
        "tidb_schema_cache_size",
        SyncedInWhitelist,
        "Synced to SchemaCacheSize + local InfoCache SIEVE capacity (no TiKV meta write)",
    ),
    // --- Intentional tidb-rs default override ---
    (
        "tidb_enable_instance_plan_cache",
        OverriddenDefault,
        "In TIDB_RS_DEFAULT_OVERRIDES (R14/A3); intentionally skipped so cluster Go defaults do not override tidb-rs",
    ),
    // --- Synced via dedicated paths in sync_readonly_memory_globals or sysvar_sync.rs ---
    (
        "tidb_enable_resource_control",
        SyncedSpecial,
        "Synced in sync_readonly_memory_globals with nil-safe SetGlobalResourceControl hook",
    ),
    (
        "tidb_stats_cache_mem_quota",
        SyncedSpecial,
        "Synced in sync_readonly_memory_globals with nil-safe SetStatsCacheCapacity hook + Domain reconcile",
    ),
    (
        "tidb_enable_metadata_lock",
        SyncedSpecial,
        "Synced in tidb_domain::sysvar_sync::sync_enable_mdl with DDL-job guard",
    ),
    (
        "require_secure_transport",
        SyncedSpecial,
        "Synced in tidb_domain::sysvar_sync to hook_state::RequireSecureTransport",
    ),
    (
        "tidb_super_read_only",
        SyncedSpecial,
        "Synced in tidb_domain::sysvar_sync to tidb_vars::VarTiDBSuperReadOnly",
    ),
    (
        "tidb_restricted_read_only",
        SyncedSpecial,
        "Synced in tidb_domain::sysvar_sync to tidb_vars::RestrictedReadOnly",
    ),
    (
        "tidb_low_resolution_tso_update_interval",
        SyncedSpecial,
        "Synced in tidb_domain::sysvar_sync to LowResolutionTSOUpdateInterval + store oracle hook",
    ),
    (
        "tidb_gc_max_wait_time",
        SyncedSpecial,
        "Synced in tidb_domain::sysvar_sync to tidb_vars::GCMaxWaitTime",
    ),
    // --- Known gaps tracked in #1602 ---
    (
        "tidb_store_limit",
        KnownGap,
        "Tracked in #1602 PR-2: standalone store-limit sync with zero hot-path overhead when 0",
    ),
    (
        "tidb_tso_client_batch_max_wait_time",
        KnownGap,
        "Blocked on client-rust mutable PD dynamic option support (#1602)",
    ),
    (
        "tidb_enable_tso_follower_proxy",
        KnownGap,
        "Blocked on client-rust mutable PD dynamic option support (#1602)",
    ),
    (
        "pd_enable_follower_handle_region",
        KnownGap,
        "Blocked on client-rust mutable PD dynamic option support (#1602)",
    ),
    (
        "tidb_enable_batch_query_region",
        KnownGap,
        "Blocked on client-rust mutable PD dynamic option support (#1602)",
    ),
    (
        "tidb_tso_client_rpc_mode",
        KnownGap,
        "Blocked on client-rust mutable PD dynamic option support (#1602)",
    ),
    (
        "tidb_cb_pd_metadata_error_rate_threshold_ratio",
        KnownGap,
        "Blocked on client-rust PD region-meta circuit breaker support (#1602)",
    ),
    // --- Intentionally skipped on read-only node (55) ---
    (
        "ddl_slow_threshold",
        IntentionallySkippedReadOnly,
        "ScopeInstance DDL write knob; tidb-rs never runs DDL",
    ),
    (
        "tidb_enable_ddl",
        IntentionallySkippedReadOnly,
        "ScopeInstance DDL owner toggle; tidb-rs never runs DDL",
    ),
    (
        "tidb_enable_stats_owner",
        IntentionallySkippedReadOnly,
        "ScopeInstance stats owner toggle; tidb-rs never runs stats owner",
    ),
    (
        "validate_password.length",
        IntentionallySkippedReadOnly,
        "Password write validation; CREATE/ALTER USER refused on read-only node",
    ),
    (
        "validate_password.mixed_case_count",
        IntentionallySkippedReadOnly,
        "Password write validation; CREATE/ALTER USER refused on read-only node",
    ),
    (
        "validate_password.number_count",
        IntentionallySkippedReadOnly,
        "Password write validation; CREATE/ALTER USER refused on read-only node",
    ),
    (
        "validate_password.special_char_count",
        IntentionallySkippedReadOnly,
        "Password write validation; CREATE/ALTER USER refused on read-only node",
    ),
    (
        "tidb_ddl_flashback_concurrency",
        IntentionallySkippedReadOnly,
        "DDL execution runs on Go TiDB only",
    ),
    (
        "tidb_ddl_reorg_worker_cnt",
        IntentionallySkippedReadOnly,
        "DDL reorg runs on Go TiDB only",
    ),
    (
        "tidb_ddl_reorg_batch_size",
        IntentionallySkippedReadOnly,
        "DDL reorg runs on Go TiDB only",
    ),
    (
        "tidb_ddl_reorg_max_write_speed",
        IntentionallySkippedReadOnly,
        "DDL reorg runs on Go TiDB only",
    ),
    (
        "tidb_ddl_error_count_limit",
        IntentionallySkippedReadOnly,
        "DDL execution runs on Go TiDB only",
    ),
    (
        "tidb_txn_commit_batch_size",
        IntentionallySkippedReadOnly,
        "2PC write-commit batch size; read-only node never commits write txns",
    ),
    (
        "tidb_gc_enable",
        IntentionallySkippedReadOnly,
        "SkipSysvarCache mysql.tidb write hook; GC worker runs on Go TiDB only",
    ),
    (
        "tidb_gc_run_interval",
        IntentionallySkippedReadOnly,
        "SkipSysvarCache mysql.tidb write hook; GC worker runs on Go TiDB only",
    ),
    (
        "tidb_gc_life_time",
        IntentionallySkippedReadOnly,
        "SkipSysvarCache mysql.tidb write hook; GC worker runs on Go TiDB only",
    ),
    (
        "tidb_gc_concurrency",
        IntentionallySkippedReadOnly,
        "SkipSysvarCache mysql.tidb write hook; GC worker runs on Go TiDB only",
    ),
    (
        "tidb_gc_scan_lock_mode",
        IntentionallySkippedReadOnly,
        "SkipSysvarCache mysql.tidb write hook; GC worker runs on Go TiDB only",
    ),
    (
        "tidb_auto_analyze_partition_batch_size",
        IntentionallySkippedReadOnly,
        "Auto-analyze runs on Go TiDB only",
    ),
    (
        "tidb_persist_analyze_options",
        IntentionallySkippedReadOnly,
        "ANALYZE runs on Go TiDB only",
    ),
    (
        "tidb_enable_auto_analyze",
        IntentionallySkippedReadOnly,
        "Auto-analyze runs on Go TiDB only",
    ),
    (
        "tidb_analyze_column_options",
        IntentionallySkippedReadOnly,
        "ANALYZE runs on Go TiDB only",
    ),
    (
        "tidb_enable_auto_analyze_priority_queue",
        IntentionallySkippedReadOnly,
        "Auto-analyze runs on Go TiDB only",
    ),
    (
        "tidb_enable_batch_dml",
        IntentionallySkippedReadOnly,
        "DML is refused on read-only node",
    ),
    (
        "tidb_committer_concurrency",
        IntentionallySkippedReadOnly,
        "2PC write committer concurrency; read-only node never commits write txns",
    ),
    (
        "tidb_mem_quota_analyze",
        IntentionallySkippedReadOnly,
        "ANALYZE runs on Go TiDB only",
    ),
    (
        "tidb_max_auto_analyze_time",
        IntentionallySkippedReadOnly,
        "Auto-analyze runs on Go TiDB only",
    ),
    (
        "tidb_auto_analyze_concurrency",
        IntentionallySkippedReadOnly,
        "Auto-analyze runs on Go TiDB only",
    ),
    (
        "tidb_enable_dist_task",
        IntentionallySkippedReadOnly,
        "DXF/DDL runs on Go TiDB only",
    ),
    (
        "tidb_enable_fast_create_table",
        IntentionallySkippedReadOnly,
        "DDL execution runs on Go TiDB only",
    ),
    (
        "password_history",
        IntentionallySkippedReadOnly,
        "Password writes are refused on read-only node",
    ),
    (
        "password_reuse_interval",
        IntentionallySkippedReadOnly,
        "Password writes are refused on read-only node",
    ),
    (
        "tidb_enable_historical_stats_for_capture",
        IntentionallySkippedReadOnly,
        "Historical stats capture/write runs on Go TiDB only",
    ),
    (
        "tidb_historical_stats_duration",
        IntentionallySkippedReadOnly,
        "Historical stats GC/capture runs on Go TiDB only",
    ),
    (
        "tidb_row_format_version",
        IntentionallySkippedReadOnly,
        "DML/DDL row write encoding runs on Go TiDB only",
    ),
    (
        "tidb_enable_row_level_checksum",
        IntentionallySkippedReadOnly,
        "Controls DML/DDL write checksum emission; read decoder handles checksums regardless",
    ),
    (
        "tidb_enable_foreign_key",
        IntentionallySkippedReadOnly,
        "Enforces FK checks on DML/DDL; read-only node refuses writes",
    ),
    (
        "tidb_txn_entry_size_limit",
        IntentionallySkippedReadOnly,
        "Write-buffer entry size cap; read-only node never buffers KV writes",
    ),
    (
        "tidb_ddl_enable_fast_reorg",
        IntentionallySkippedReadOnly,
        "DDL reorg runs on Go TiDB only",
    ),
    (
        "tidb_ddl_disk_quota",
        IntentionallySkippedReadOnly,
        "DDL execution runs on Go TiDB only",
    ),
    (
        "tidb_cloud_storage_uri",
        IntentionallySkippedReadOnly,
        "DXF/DDL cloud storage URI with external network validation; redacted on SHOW",
    ),
    (
        "tidb_external_ts",
        IntentionallySkippedReadOnly,
        "SkipSysvarCache PD write hook; reads query PD directly via GetExternalTimestamp",
    ),
    (
        "tidb_ttl_job_enable",
        IntentionallySkippedReadOnly,
        "TTL delete jobs run on Go TiDB only",
    ),
    (
        "tidb_ttl_scan_batch_size",
        IntentionallySkippedReadOnly,
        "TTL delete jobs run on Go TiDB only",
    ),
    (
        "tidb_ttl_delete_batch_size",
        IntentionallySkippedReadOnly,
        "TTL delete jobs run on Go TiDB only",
    ),
    (
        "tidb_ttl_delete_rate_limit",
        IntentionallySkippedReadOnly,
        "TTL delete jobs run on Go TiDB only",
    ),
    (
        "tidb_ttl_job_schedule_window_start_time",
        IntentionallySkippedReadOnly,
        "TTL delete jobs run on Go TiDB only",
    ),
    (
        "tidb_ttl_job_schedule_window_end_time",
        IntentionallySkippedReadOnly,
        "TTL delete jobs run on Go TiDB only",
    ),
    (
        "tidb_ttl_scan_worker_count",
        IntentionallySkippedReadOnly,
        "TTL delete jobs run on Go TiDB only",
    ),
    (
        "tidb_ttl_delete_worker_count",
        IntentionallySkippedReadOnly,
        "TTL delete jobs run on Go TiDB only",
    ),
    (
        "tidb_ttl_running_tasks",
        IntentionallySkippedReadOnly,
        "TTL delete jobs run on Go TiDB only",
    ),
    (
        "tidb_enable_check_constraint",
        IntentionallySkippedReadOnly,
        "Enforces CHECK constraints on DML/DDL; read-only node refuses writes",
    ),
    (
        "tidb_service_scope",
        IntentionallySkippedReadOnly,
        "ScopeInstance DXF meta write; tidb-rs does not participate in DXF",
    ),
    (
        "tidb_accelerate_user_creation_update",
        IntentionallySkippedReadOnly,
        "CREATE/ALTER USER writes are refused on read-only node",
    ),
    (
        "tidb_advancer_check_point_lag_limit",
        IntentionallySkippedReadOnly,
        "Log-backup advancer runs on Go TiDB only",
    ),
    // --- No impact on SysVarSync (47) ---
    (
        "tidb_enable_tiflash_pipeline_model",
        NoImpact,
        "TiFlash/MPP is not ported; tidb-rs reads TiKV only",
    ),
    (
        "tidb_log_file_max_days",
        NoImpact,
        "ScopeInstance node-local variable (never synced via SysVarCache in Go either)",
    ),
    (
        "tidb_general_log",
        NoImpact,
        "ScopeInstance node-local variable (supported via local SET GLOBAL; never synced via SysVarCache in Go)",
    ),
    (
        "tidb_slow_log_threshold",
        NoImpact,
        "ScopeInstance node-local variable (supported via local SET GLOBAL; never synced via SysVarCache in Go)",
    ),
    (
        "tidb_record_plan_in_slow_log",
        NoImpact,
        "ScopeInstance node-local variable (supported via local SET GLOBAL; never synced via SysVarCache in Go)",
    ),
    (
        "tidb_enable_slow_log",
        NoImpact,
        "ScopeInstance node-local variable (supported via local SET GLOBAL; never synced via SysVarCache in Go)",
    ),
    (
        "tidb_check_mb4_value_in_utf8",
        NoImpact,
        "ScopeInstance node-local variable (supported via local SET GLOBAL; never synced via SysVarCache in Go)",
    ),
    (
        "tidb_pprof_sql_cpu",
        NoImpact,
        "ScopeInstance Go pprof CPU labeler (never synced via SysVarCache in Go)",
    ),
    (
        "tidb_force_priority",
        NoImpact,
        "ScopeInstance node-local variable (supported via local SET GLOBAL; never synced via SysVarCache in Go)",
    ),
    (
        "tidb_expensive_query_time_threshold",
        NoImpact,
        "ScopeInstance node-local variable (supported via local SET GLOBAL; never synced via SysVarCache in Go)",
    ),
    (
        "tidb_expensive_txn_time_threshold",
        NoImpact,
        "ScopeInstance node-local variable (supported via local SET GLOBAL; never synced via SysVarCache in Go)",
    ),
    (
        "tidb_enable_collect_execution_info",
        NoImpact,
        "ScopeInstance node-local variable (supported via local SET GLOBAL; never synced via SysVarCache in Go)",
    ),
    (
        "max_connections",
        NoImpact,
        "ScopeInstance node-local variable (supported via local SET GLOBAL; never synced via SysVarCache in Go)",
    ),
    (
        "tidb_rc_read_check_ts",
        NoImpact,
        "ScopeInstance node-local variable (never synced via SysVarCache in Go)",
    ),
    (
        "tidb_enable_gogc_tuner",
        NoImpact,
        "Go runtime GC tuner does not apply to Rust",
    ),
    (
        "tidb_gogc_tuner_max_value",
        NoImpact,
        "Go runtime GC tuner does not apply to Rust",
    ),
    (
        "tidb_gogc_tuner_min_value",
        NoImpact,
        "Go runtime GC tuner does not apply to Rust",
    ),
    (
        "tidb_gogc_tuner_threshold",
        NoImpact,
        "Go runtime GC tuner does not apply to Rust",
    ),
    (
        "tidb_server_memory_limit_gc_trigger",
        NoImpact,
        "Go runtime GC trigger percentage does not apply to Rust",
    ),
    (
        "tidb_enable_column_tracking",
        NoImpact,
        "Deprecated no-op in Go (SetGlobal returns nil)",
    ),
    (
        "tidb_enable_gc_aware_memory_track",
        NoImpact,
        "Only gates Go GC-aware ANALYZE memory tracking",
    ),
    (
        "tidb_partition_prune_mode",
        NoImpact,
        "SetGlobal only appends a deprecation warning; new sessions inherit via SysVarCache",
    ),
    (
        "tidb_enable_paging",
        NoImpact,
        "SetGlobal mutates only the calling session; new sessions inherit via SysVarCache",
    ),
    (
        "tidb_load_binding_timeout",
        NoImpact,
        "Matches Go v8.5.8: SetGlobal mutates only the calling session and new sessions always start at 200ms (session.go:2389), so cluster global does not propagate",
    ),
    (
        "tiflash_compute_dispatch_policy",
        NoImpact,
        "TiFlash disaggregated compute is not ported; tidb-rs reads TiKV only",
    ),
    (
        "tidb_opt_fix_control",
        NoImpact,
        "SetGlobal only validates/warns; new sessions inherit via SysVarCache",
    ),
    (
        "authentication_ldap_sasl_auth_method_name",
        NoImpact,
        "LDAP auth plugin is not ported on tidb-rs",
    ),
    (
        "authentication_ldap_sasl_server_host",
        NoImpact,
        "LDAP auth plugin is not ported on tidb-rs",
    ),
    (
        "authentication_ldap_sasl_server_port",
        NoImpact,
        "LDAP auth plugin is not ported on tidb-rs",
    ),
    (
        "authentication_ldap_sasl_tls",
        NoImpact,
        "LDAP auth plugin is not ported on tidb-rs",
    ),
    (
        "authentication_ldap_sasl_ca_path",
        NoImpact,
        "LDAP auth plugin is not ported on tidb-rs",
    ),
    (
        "authentication_ldap_sasl_user_search_attr",
        NoImpact,
        "LDAP auth plugin is not ported on tidb-rs",
    ),
    (
        "authentication_ldap_sasl_bind_base_dn",
        NoImpact,
        "LDAP auth plugin is not ported on tidb-rs",
    ),
    (
        "authentication_ldap_sasl_bind_root_dn",
        NoImpact,
        "LDAP auth plugin is not ported on tidb-rs",
    ),
    (
        "authentication_ldap_sasl_bind_root_pwd",
        NoImpact,
        "LDAP auth plugin is not ported on tidb-rs (password redacted on SHOW)",
    ),
    (
        "authentication_ldap_sasl_init_pool_size",
        NoImpact,
        "LDAP auth plugin is not ported on tidb-rs",
    ),
    (
        "authentication_ldap_sasl_max_pool_size",
        NoImpact,
        "LDAP auth plugin is not ported on tidb-rs",
    ),
    (
        "authentication_ldap_simple_auth_method_name",
        NoImpact,
        "LDAP auth plugin is not ported on tidb-rs",
    ),
    (
        "authentication_ldap_simple_server_host",
        NoImpact,
        "LDAP auth plugin is not ported on tidb-rs",
    ),
    (
        "authentication_ldap_simple_server_port",
        NoImpact,
        "LDAP auth plugin is not ported on tidb-rs",
    ),
    (
        "authentication_ldap_simple_tls",
        NoImpact,
        "LDAP auth plugin is not ported on tidb-rs",
    ),
    (
        "authentication_ldap_simple_ca_path",
        NoImpact,
        "LDAP auth plugin is not ported on tidb-rs",
    ),
    (
        "authentication_ldap_simple_user_search_attr",
        NoImpact,
        "LDAP auth plugin is not ported on tidb-rs",
    ),
    (
        "authentication_ldap_simple_bind_base_dn",
        NoImpact,
        "LDAP auth plugin is not ported on tidb-rs",
    ),
    (
        "authentication_ldap_simple_bind_root_dn",
        NoImpact,
        "LDAP auth plugin is not ported on tidb-rs",
    ),
    (
        "authentication_ldap_simple_bind_root_pwd",
        NoImpact,
        "LDAP auth plugin is not ported on tidb-rs (password redacted on SHOW)",
    ),
    (
        "authentication_ldap_simple_init_pool_size",
        NoImpact,
        "LDAP auth plugin is not ported on tidb-rs",
    ),
    (
        "authentication_ldap_simple_max_pool_size",
        NoImpact,
        "LDAP auth plugin is not ported on tidb-rs",
    ),
];

#[test]
fn every_set_global_sysvar_is_explicitly_classified() {
    let mut audit_map: BTreeMap<&str, (SyncDisposition, &str)> = BTreeMap::new();
    for &(name, disp, reason) in AUDIT {
        assert!(
            !reason.trim().is_empty(),
            "sysvar `{name}` in AUDIT must have a non-empty reason"
        );
        assert!(
            audit_map.insert(name, (disp, reason)).is_none(),
            "duplicate sysvar `{name}` in AUDIT"
        );
    }

    let registered_set_global: BTreeSet<&str> = get_sys_vars()
        .filter(|sv| sv.set_global.is_some() || (sv.go_hooks & HOOK_SET_GLOBAL) != 0)
        .map(|sv| sv.name)
        .collect();

    let missing: Vec<&str> = registered_set_global
        .iter()
        .copied()
        .filter(|name| !audit_map.contains_key(name))
        .collect();
    assert!(
        missing.is_empty(),
        "unclassified SetGlobal sysvars (add to READONLY_MEMORY_GLOBAL_SYSVARS / sysvar_sync or classify in AUDIT): {missing:?}"
    );

    let stale: Vec<&str> = audit_map
        .keys()
        .copied()
        .filter(|name| !registered_set_global.contains(name))
        .collect();
    assert!(
        stale.is_empty(),
        "stale entries in AUDIT that no longer have a SetGlobal hook: {stale:?}"
    );

    let whitelist: BTreeSet<&str> = READONLY_MEMORY_GLOBAL_SYSVARS.iter().copied().collect();
    let overrides: BTreeSet<&str> = TIDB_RS_DEFAULT_OVERRIDES
        .iter()
        .map(|(name, _)| *name)
        .collect();

    // Every READONLY_MEMORY_GLOBAL_SYSVARS entry must match SyncedInWhitelist or OverriddenDefault.
    for &name in &whitelist {
        let Some(&(disp, _)) = audit_map.get(name) else {
            panic!("READONLY_MEMORY_GLOBAL_SYSVARS entry `{name}` missing from AUDIT");
        };
        if overrides.contains(name) {
            assert_eq!(
                disp, OverriddenDefault,
                "`{name}` is in TIDB_RS_DEFAULT_OVERRIDES so AUDIT must classify it as OverriddenDefault"
            );
        } else {
            assert_eq!(
                disp, SyncedInWhitelist,
                "`{name}` is in READONLY_MEMORY_GLOBAL_SYSVARS so AUDIT must classify it as SyncedInWhitelist"
            );
        }
    }

    // Conversely, every SyncedInWhitelist entry must actually be in READONLY_MEMORY_GLOBAL_SYSVARS
    // (and not overridden), and every OverriddenDefault entry must be in TIDB_RS_DEFAULT_OVERRIDES.
    for (&name, &(disp, _)) in &audit_map {
        match disp {
            SyncedInWhitelist => {
                assert!(
                    whitelist.contains(name),
                    "`{name}` is classified SyncedInWhitelist but missing from READONLY_MEMORY_GLOBAL_SYSVARS"
                );
                assert!(
                    !overrides.contains(name),
                    "`{name}` is in TIDB_RS_DEFAULT_OVERRIDES; classify as OverriddenDefault instead of SyncedInWhitelist"
                );
            }
            OverriddenDefault => {
                assert!(
                    overrides.contains(name),
                    "`{name}` is classified OverriddenDefault but missing from TIDB_RS_DEFAULT_OVERRIDES"
                );
            }
            SyncedSpecial | KnownGap | IntentionallySkippedReadOnly | NoImpact => {
                assert!(
                    !whitelist.contains(name),
                    "`{name}` is classified {disp:?} but appears in READONLY_MEMORY_GLOBAL_SYSVARS"
                );
            }
        }
    }
}
