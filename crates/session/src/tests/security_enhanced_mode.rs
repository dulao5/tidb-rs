//! Security Enhanced Mode (`security.enable-sem`), end to end with the real privilege manager.
//! After Go's `TestSecurityEnhancedModeSysVars`, `TestSecurityEnhancedModeInfoschema` and
//! `TestSecurityEnhancedModeRestrictedTables` (`pkg/privilege/privileges/privileges_test.go`).

use std::collections::HashMap;

use tidb_base::mysql::{AllPrivMask, SuperPriv};
use tidb_parser::auth::UserIdentity;
use tidb_privilege::{DynamicPrivRecord, Handle, MySQLPrivilege, UserPrivileges, UserRecord};
use tidb_sessionctx::session_mgr::{ProcessInfo, SessionManager};
use tidb_sessionctx::variable::statusvar::{Statistics, StatusValue, register_statistics};

use super::sbtest_results::{ExternalTsHookGuard, run_text, sysbench_session};
use super::*;

struct Processes(HashMap<u64, Arc<ProcessInfo>>);

impl SessionManager for Processes {
    fn show_process_list(&self) -> HashMap<u64, Arc<ProcessInfo>> {
        self.0.clone()
    }
    fn get_process_info(&self, id: u64) -> Option<Arc<ProcessInfo>> {
        self.0.get(&id).cloned()
    }
    fn kill(&self, _: u64, _: bool, _: bool, _: bool) {}
    fn kill_all_connections(&self) {}
    fn server_id(&self) -> u64 {
        1
    }
}

struct GcLeader;

impl Statistics for GcLeader {
    fn get_scope(&self, _: &str) -> tidb_sessionctx::variable::ScopeFlag {
        tidb_sessionctx::variable::ScopeGlobal
    }
    fn stats(
        &self,
        _: Option<&tidb_sessionctx::variable::session::SessionVars>,
    ) -> Result<HashMap<String, StatusValue>, Error> {
        Ok(HashMap::from([(
            "tidb_gc_leader_desc".to_owned(),
            StatusValue::Str("host:h, pid:1".to_owned()),
        )]))
    }
}

/// `super`: every static privilege and `SUPER`, but no `RESTRICTED_*` one. `cloud`: the same and
/// the `RESTRICTED_*` ones. `guarded`: the owner of connection 7, with `RESTRICTED_USER_ADMIN`.
fn privileges() -> Arc<Handle> {
    let mut privs = MySQLPrivilege::new();
    for user in ["super", "cloud"] {
        privs.add_user(UserRecord::new("%", user, AllPrivMask));
    }
    privs.add_user(UserRecord::new("%", "guarded", SuperPriv));
    for p in ["TABLES", "STATUS", "VARIABLES", "CONNECTION"] {
        let name = format!("RESTRICTED_{p}_ADMIN");
        privs.add_dynamic_priv(DynamicPrivRecord::new("cloud", "%", name, false));
    }
    privs.add_dynamic_priv(DynamicPrivRecord::new(
        "guarded",
        "%",
        "RESTRICTED_USER_ADMIN",
        false,
    ));
    Arc::new(Handle::new(privs))
}

/// What a statement gives: its rows, `ok` when it has no result set, or its error.
fn outcome(s: &mut Session, sql: &str) -> String {
    let has_rows = ["SELECT", "SHOW"].iter().any(|k| sql.starts_with(k));
    let res = if has_rows {
        run_text(s, sql).map(|(_, rows)| format!("{rows:?}"))
    } else {
        block_on(s.execute_stmt(parse(sql), sql)).map(|_| "ok".to_owned())
    };
    res.unwrap_or_else(|e| e.to_string())
}

#[test]
fn security_enhanced_mode_restricts_super() {
    if runs_in_own_process("security_enhanced_mode::security_enhanced_mode_restricts_super") {
        return;
    }
    let rt = super::join_results::runtime();
    let _enter = rt.enter();
    // `SHOW VARIABLES` and `SHOW SESSION_STATES` read `tidb_external_ts`.
    let _ext_ts_guard = ExternalTsHookGuard::lock_and_install(Some(Arc::new(|| Ok(0))));
    register_statistics(Arc::new(GcLeader));
    let (_store, mut s) = sysbench_session();
    s.set_session_manager(Some(Arc::new(Processes(HashMap::from([(
        7,
        Arc::new(ProcessInfo {
            id: 7,
            user: "guarded".to_owned(),
            host: "h".to_owned(),
            ..Default::default()
        }),
    )])))));
    let handle = privileges();
    let login = |s: &mut Session, user: &str| {
        s.set_privilege_manager(Some(Arc::new(UserPrivileges::new(
            user,
            "%",
            Arc::clone(&handle),
        ))));
        s.vars_mut().user = Some(UserIdentity {
            username: user.to_owned(),
            hostname: "%".to_owned(),
            auth_username: user.to_owned(),
            auth_hostname: "%".to_owned(),
            ..Default::default()
        });
    };

    const NEEDS_VARIABLES: &str = "[planner:1227]Access denied; you need (at least one of) the RESTRICTED_VARIABLES_ADMIN privilege(s) for this operation";
    // (statement, what `super` gets under SEM); without SEM, and as `cloud`, it is not that.
    let cases = [
        ("SHOW VARIABLES LIKE 'tidb_force_priority'", "[]"),
        ("SHOW GLOBAL VARIABLES LIKE 'tidb_enable_telemetry'", "[]"),
        (
            "SELECT variable_name FROM information_schema.variables_info WHERE variable_name = 'tidb_force_priority'",
            "[]",
        ),
        (
            "SELECT variable_name FROM information_schema.session_variables WHERE variable_name = 'tidb_force_priority'",
            "[]",
        ),
        // The same in a subquery that is evaluated while the statement is planned.
        (
            "SELECT (SELECT variable_name FROM information_schema.variables_info WHERE variable_name = 'tidb_force_priority')",
            "[[\"NULL\"]]",
        ),
        ("SELECT @@tidb_force_priority", NEEDS_VARIABLES),
        ("SELECT @@global.tidb_enable_telemetry", NEEDS_VARIABLES),
        (
            "SELECT id FROM test.sbtest1 WHERE id = 1 AND @@tidb_general_log = 0",
            NEEDS_VARIABLES,
        ),
        ("SET @a = @@tidb_config", NEEDS_VARIABLES),
        ("SET tidb_opt_write_row_id = 0", NEEDS_VARIABLES),
        ("SHOW STATUS LIKE 'tidb_gc_leader_desc'", "[]"),
        (
            "USE metrics_schema",
            "[executor:1044]Access denied for user 'super'@'%' to database 'metrics_schema'",
        ),
        (
            "SELECT * FROM mysql.tidb",
            "[planner:1142]SELECT command denied to user 'super'@'%' for table 'tidb'",
        ),
        (
            "SELECT table_name FROM information_schema.metrics_tables WHERE table_name = 'uptime'",
            "[planner:1142]SELECT command denied to user 'super'@'%' for table 'metrics_tables'",
        ),
        // No column is named, so only the check of the table itself can refuse these.
        (
            "SELECT 1 FROM information_schema.metrics_tables LIMIT 1",
            "[planner:1142]SELECT command denied to user 'super'@'%' for table 'metrics_tables'",
        ),
        (
            "SELECT 1 FROM information_schema.inspection_rules LIMIT 1",
            "[planner:1142]SELECT command denied to user 'super'@'%' for table 'inspection_rules'",
        ),
        (
            "KILL 7",
            "[planner:1227]Access denied; you need (at least one of) the RESTRICTED_CONNECTION_ADMIN privilege(s) for this operation",
        ),
        // Nobody may write a file.
        (
            "SELECT 1 INTO OUTFILE '/tmp/f'",
            "[planner:8132]Feature 'SELECT INTO' is not supported when security enhanced mode is enabled",
        ),
    ];

    login(&mut s, "super");
    let without: Vec<String> = cases.iter().map(|(sql, _)| outcome(&mut s, sql)).collect();
    for ((sql, denied), got) in cases.iter().zip(&without) {
        assert_ne!(got, denied, "without SEM: {sql}");
        assert!(
            !got.contains(":1227]") && !got.contains(":1142]"),
            "{sql}: {got}"
        );
    }
    assert_eq!(
        outcome(&mut s, "SELECT @@tidb_enable_enhanced_security"),
        "[[\"0\"]]"
    );

    tidb_sessionctx::variable::set_sys_var("hostname", "secret-host");
    tidb_sessionctx::variable::enable_security_enhanced_mode();
    for (sql, denied) in &cases {
        assert_eq!(&outcome(&mut s, sql), denied, "super: {sql}");
    }
    // The mode itself is visible, the host name is not; other tables and variables are as before.
    for (sql, want) in [
        (
            "SELECT @@tidb_enable_enhanced_security, @@hostname",
            "[[\"1\", \"localhost\"]]",
        ),
        ("SELECT id FROM test.sbtest1 WHERE id = 1", "[[\"1\"]]"),
        (
            "SHOW VARIABLES LIKE 'autocommit'",
            "[[\"autocommit\", \"ON\"]]",
        ),
    ] {
        assert_eq!(outcome(&mut s, sql), want, "super: {sql}");
    }

    // `SHOW SESSION_STATES`: a session that set an invisible variable cannot migrate.
    let migrates = |s: &mut Session| {
        let mut states = tidb_sessionctx::sessionstates::SessionStates::default();
        tidb_executor::glue::SessionContext::encode_session_states(&mut s.core, &mut states)
            .map(|()| {
                states
                    .system_vars
                    .unwrap()
                    .contains_key("tidb_metric_query_step")
            })
            .map_err(|e| e.to_string())
    };
    assert_eq!(migrates(&mut s), Ok(false));
    s.vars_mut()
        .set_system_var("tidb_metric_query_step", "120")
        .unwrap();
    assert_eq!(
        migrates(&mut s).unwrap_err(),
        "[session:8146]cannot migrate the current session: session has set invisible variable 'tidb_metric_query_step'"
    );

    login(&mut s, "cloud");
    assert_eq!(migrates(&mut s), Ok(true));
    let (into_outfile, rest) = cases.split_last().unwrap();
    assert_eq!(&outcome(&mut s, into_outfile.0), into_outfile.1);
    for ((sql, _), want) in rest.iter().zip(&without) {
        assert_eq!(&outcome(&mut s, sql), want, "cloud: {sql}");
    }
}

/// Addresses and other details of the instances are hidden from a user without
/// `RESTRICTED_TABLES_ADMIN`.
#[test]
fn security_enhanced_mode_hides_instance_details() {
    if runs_in_own_process("security_enhanced_mode::security_enhanced_mode_hides_instance_details")
    {
        return;
    }
    let rt = super::join_results::runtime();
    let _enter = rt.enter();
    let (_store, mut s) = sysbench_session();
    let handle = privileges();
    let mut ip_is_null = |user: &str| {
        s.set_privilege_manager(Some(Arc::new(UserPrivileges::new(
            user,
            "%",
            Arc::clone(&handle),
        ))));
        [
            "SELECT ip IS NULL FROM information_schema.tidb_servers_info",
            "SELECT (SELECT ip IS NULL FROM information_schema.tidb_servers_info)",
        ]
        .map(|sql| outcome(&mut s, sql))
    };
    let (shown, hidden) = ("[[\"0\"]]", "[[\"1\"]]");
    assert_eq!(ip_is_null("super"), [shown, shown]);
    tidb_sessionctx::variable::enable_security_enhanced_mode();
    assert_eq!(ip_is_null("super"), [hidden, hidden]);
    assert_eq!(ip_is_null("cloud"), [shown, shown]);
}

/// Ruling R29 on a memory table, without SEM: a query that names no column still needs SELECT.
#[test]
fn memory_table_without_column_needs_select() {
    let rt = super::join_results::runtime();
    let _enter = rt.enter();
    let _ext_ts_guard = ExternalTsHookGuard::lock_and_install(Some(Arc::new(|| Ok(0))));
    let (_store, mut s) = sysbench_session();
    let mut privs = MySQLPrivilege::new();
    privs.add_user(UserRecord::new(
        "%",
        "nobody",
        tidb_base::mysql::PrivilegeType(0),
    ));
    s.set_privilege_manager(Some(Arc::new(UserPrivileges::new(
        "nobody",
        "%",
        Arc::new(Handle::new(privs)),
    ))));
    for sql in [
        "SELECT 1 FROM performance_schema.session_variables LIMIT 1",
        "SELECT SUM(1) FROM performance_schema.session_variables",
    ] {
        let got = outcome(&mut s, sql);
        assert!(
            got.starts_with("[planner:1142]SELECT command denied"),
            "{sql}: {got}"
        );
    }
    assert_eq!(
        outcome(&mut s, "SELECT 1 FROM information_schema.engines LIMIT 1"),
        "[[\"1\"]]"
    );
}
