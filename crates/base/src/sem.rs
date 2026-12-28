//! Security Enhanced Mode (SEM, `security.enable-sem`): port of `pkg/util/sem/sem.go`. With SEM
//! on, `SUPER` no longer stands in for the `RESTRICTED_*` privileges, and a fixed set of schemas,
//! tables, system variables and status variables is hidden from users without them.
//!
//! The switch and the lists are here, at the lowest layer, because the privilege manager reads
//! them. `Enable` also changes two system variables; that part is `tidb_sessionctx`'s
//! `variable::enable_security_enhanced_mode`.

use std::sync::atomic::{AtomicBool, Ordering};

static SEM_ENABLED: AtomicBool = AtomicBool::new(false);

/// Sets the process-wide switch. The server calls it once at startup, before it accepts a
/// connection (through `tidb_sessionctx::variable::enable_security_enhanced_mode`).
// go-part: Enable (the semEnabled flag)
pub fn set_enabled(on: bool) {
    SEM_ENABLED.store(on, Ordering::SeqCst);
}

/// IsEnabled checks if Security Enhanced Mode (SEM) is enabled.
// go: pkg/util/sem/sem.go IsEnabled L1
pub fn is_enabled() -> bool {
    SEM_ENABLED.load(Ordering::SeqCst)
}

/// IsInvisibleSchema returns true if the dbName needs to be hidden when sem is enabled.
// go: IsInvisibleSchema L1
pub fn is_invisible_schema(db_name: &str) -> bool {
    db_name.eq_ignore_ascii_case("metrics_schema")
}

/// IsInvisibleTable returns true if the table needs to be hidden when sem is enabled.
// go: IsInvisibleTable L1
pub fn is_invisible_table(db_lower_name: &str, tbl_lower_name: &str) -> bool {
    match db_lower_name {
        "mysql" => matches!(
            tbl_lower_name,
            "expr_pushdown_blacklist"
                | "gc_delete_range"
                | "gc_delete_range_done"
                | "opt_rule_blacklist"
                | "tidb"
                | "global_variables"
        ),
        "information_schema" => matches!(
            tbl_lower_name,
            "cluster_config"
                | "cluster_hardware"
                | "cluster_load"
                | "cluster_log"
                | "cluster_systeminfo"
                | "inspection_result"
                | "inspection_rules"
                | "inspection_summary"
                | "metrics_summary"
                | "metrics_summary_by_label"
                | "metrics_tables"
                | "tidb_hot_regions"
        ),
        "performance_schema" => matches!(
            tbl_lower_name,
            "pd_profile_allocs"
                | "pd_profile_block"
                | "pd_profile_cpu"
                | "pd_profile_goroutines"
                | "pd_profile_memory"
                | "pd_profile_mutex"
                | "tidb_profile_allocs"
                | "tidb_profile_block"
                | "tidb_profile_cpu"
                | "tidb_profile_goroutines"
                | "tidb_profile_memory"
                | "tidb_profile_mutex"
                | "tikv_profile_cpu"
        ),
        "metrics_schema" => true,
        _ => false,
    }
}

/// IsInvisibleStatusVar returns true if the status var needs to be hidden.
// go: IsInvisibleStatusVar L1
pub fn is_invisible_status_var(var_name: &str) -> bool {
    var_name == "tidb_gc_leader_desc"
}

/// The system variables of [`is_invisible_sys_var`].
pub const INVISIBLE_SYS_VARS: [&str; 24] = [
    "ddl_slow_threshold",
    "tidb_check_mb4_value_in_utf8",
    "tidb_config",
    "tidb_enable_slow_log",
    "tidb_enable_telemetry",
    "tidb_expensive_query_time_threshold",
    "tidb_force_priority",
    "tidb_general_log",
    "tidb_metric_query_range_duration",
    "tidb_metric_query_step",
    "tidb_opt_write_row_id",
    "tidb_pprof_sql_cpu",
    "tidb_record_plan_in_slow_log",
    "tidb_row_format_version",
    "tidb_slow_query_file",
    "tidb_slow_log_threshold",
    "tidb_slow_txn_log_threshold",
    "tidb_enable_collect_execution_info",
    "tidb_memory_usage_alarm_ratio",
    "tidb_redact_log",
    "tidb_restricted_read_only",
    "tidb_top_sql_max_time_series_count",
    "tidb_top_sql_max_meta_count",
    "tidb_audit_redact_log", // sysvar installed by a plugin
];

/// IsInvisibleSysVar returns true if the sysvar needs to be hidden.
// go: IsInvisibleSysVar L1
pub fn is_invisible_sys_var(var_name_in_lower: &str) -> bool {
    INVISIBLE_SYS_VARS.contains(&var_name_in_lower)
}

/// IsRestrictedPrivilege returns true if the privilege should not be satisfied by SUPER, as most
/// dynamic privileges are.
// go: IsRestrictedPrivilege L1
pub fn is_restricted_privilege(priv_name_in_upper: &str) -> bool {
    priv_name_in_upper.len() >= 12 && priv_name_in_upper.starts_with("RESTRICTED_")
}

#[cfg(test)]
mod tests {
    use super::*;

    // Go: TestInvisibleSchema, TestIsInvisibleTable, TestIsRestrictedPrivilege,
    // TestIsInvisibleStatusVar, TestIsInvisibleSysVar (pkg/util/sem/sem_test.go).
    #[test]
    fn hidden_objects_and_restricted_privileges() {
        assert!(is_invisible_schema("metrics_schema"));
        assert!(is_invisible_schema("METRICS_ScHEma"));
        for db in ["mysql", "information_schema", "Bogusname"] {
            assert!(!is_invisible_schema(db), "{db}");
        }

        for (db, table) in [
            ("mysql", "tidb"),
            ("mysql", "global_variables"),
            ("mysql", "gc_delete_range_done"),
            ("information_schema", "cluster_config"),
            ("information_schema", "tidb_hot_regions"),
            ("performance_schema", "pd_profile_allocs"),
            ("performance_schema", "tikv_profile_cpu"),
            ("metrics_schema", "acdc"),
        ] {
            assert!(is_invisible_table(db, table), "{db}.{table}");
        }
        for (db, table) in [
            ("test", "t1"),
            ("mysql", "user"),
            ("information_schema", "cluster_info"),
            ("test", "tidb"),
        ] {
            assert!(!is_invisible_table(db, table), "{db}.{table}");
        }

        assert!(is_restricted_privilege("RESTRICTED_TABLES_ADMIN"));
        assert!(is_restricted_privilege("RESTRICTED_STATUS_VARIABLES_ADMIN"));
        for p in ["CONNECTION_ADMIN", "BACKUP_ADMIN", "aa", "RESTRICTED_"] {
            assert!(!is_restricted_privilege(p), "{p}");
        }

        assert!(is_invisible_status_var("tidb_gc_leader_desc"));
        for v in ["server_id", "ddl_schema_version", "Ssl_version"] {
            assert!(!is_invisible_status_var(v), "{v}");
        }

        assert!(is_invisible_sys_var("tidb_force_priority"));
        assert!(is_invisible_sys_var("tidb_audit_redact_log"));
        // The host name gets its default value but stays visible, and so does the mode itself.
        for v in [
            "hostname",
            "tidb_enable_enhanced_security",
            "tidb_allow_remove_auto_inc",
        ] {
            assert!(!is_invisible_sys_var(v), "{v}");
        }
    }
}
