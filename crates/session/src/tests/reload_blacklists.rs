//! `ADMIN RELOAD EXPR_PUSHDOWN_BLACKLIST` and `ADMIN RELOAD OPT_RULE_BLACKLIST`: the rows of the
//! two system tables change the next plans.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use parking_lot::Mutex;
use tidb_base::Error;
use tidb_parser::auth::UserIdentity;
use tidb_planner::core::optimizer::DEFAULT_DISABLED_LOGICAL_RULES_LIST;
use tidb_privilege::{Handle, MySQLPrivilege, UserPrivileges, UserRecord};
use tidb_sessionctx::expropt::{
    RestrictedSqlArg, RestrictedSqlOptions, RestrictedSqlResult, SQLExecutor, SQLExecutorRef,
};
use tidb_types::datum::new_string_datum;

use super::sbtest_results::run_text;
use super::*;

/// Answers the two queries of the reload statements from memory.
#[derive(Default)]
struct BlacklistTables {
    functions: Mutex<Vec<(&'static str, &'static str)>>,
    rules: Mutex<Vec<&'static str>>,
}

impl SQLExecutor for BlacklistTables {
    fn exec_restricted_sql_async<'a>(
        &'a self,
        sql: &'a str,
        _args: &'a [RestrictedSqlArg<'a>],
        _opts: RestrictedSqlOptions,
    ) -> Pin<Box<dyn Future<Output = Result<RestrictedSqlResult, Error>> + Send + 'a>> {
        Box::pin(async move {
            let s = |v: &str| new_string_datum(v.to_owned());
            let rows = match sql {
                "select HIGH_PRIORITY name, store_type from mysql.expr_pushdown_blacklist" => self
                    .functions
                    .lock()
                    .iter()
                    .map(|(name, stores)| vec![s(name), s(stores)])
                    .collect(),
                "select HIGH_PRIORITY name from mysql.opt_rule_blacklist" => {
                    self.rules.lock().iter().map(|name| vec![s(name)]).collect()
                }
                _ => return Err(Error::plain(format!("unexpected query: {sql}"))),
            };
            Ok(RestrictedSqlResult {
                columns: Vec::new(),
                rows,
                warnings: Vec::new(),
            })
        })
    }
}

fn run(s: &mut Session, sql: &str) {
    let rs = block_on(s.execute_stmt(parse(sql), sql)).unwrap_or_else(|e| panic!("{sql}: {e}"));
    assert!(rs.is_none(), "{sql} has no result set");
}

/// The task of the plan's `Selection`.
fn filter_task(s: &mut Session) -> String {
    let sql = "EXPLAIN FORMAT = 'brief' SELECT c FROM sbtest1 WHERE RADIANS(id) = 1";
    let (_, rows) = run_text(s, sql).unwrap();
    let row = rows.iter().find(|r| r[0].contains("Selection"));
    row.unwrap_or_else(|| panic!("no Selection: {rows:?}"))[2].clone()
}

/// The lists belong to the process, and the reload time of the function list is part of every plan
/// cache key: a reload in the shared process would turn cache hits of other tests into misses.
#[test]
fn admin_reload_applies_the_system_tables_to_the_next_plans() {
    if runs_in_own_process(
        "reload_blacklists::admin_reload_applies_the_system_tables_to_the_next_plans",
    ) {
        return;
    }
    let store = MockStore::new(10);
    let mut s = sbtest_session(&store);
    let tables = Arc::new(BlacklistTables::default());
    s.core.sctx.test_restricted_sql_executor_override = Some(Arc::clone(&tables) as SQLExecutorRef);
    // Go returns the two plans before it asks for SUPER (`planbuilder.go:1709-1712`).
    let mut users = MySQLPrivilege::new();
    users.add_user(UserRecord::new("%", "alice", tidb_base::mysql::SelectPriv));
    s.vars_mut().user = Some(UserIdentity {
        username: "alice".to_owned(),
        hostname: "%".to_owned(),
        ..Default::default()
    });
    s.set_privilege_manager(Some(Arc::new(UserPrivileges::new(
        "alice",
        "%",
        Arc::new(Handle::new(users)),
    ))));

    assert_eq!(filter_task(&mut s), "cop[tikv]");
    *tables.functions.lock() = vec![("Radians", "tikv,tiflash,tidb")];
    *tables.rules.lock() = vec!["no_such_rule"];
    assert_eq!(filter_task(&mut s), "cop[tikv]", "not reloaded yet");

    run(&mut s, "ADMIN RELOAD EXPR_PUSHDOWN_BLACKLIST");
    assert_eq!(filter_task(&mut s), "root");
    assert!(DEFAULT_DISABLED_LOGICAL_RULES_LIST.read().is_empty());
    run(&mut s, "ADMIN RELOAD OPT_RULE_BLACKLIST");
    assert!(
        DEFAULT_DISABLED_LOGICAL_RULES_LIST
            .read()
            .contains("no_such_rule")
    );

    // Neither statement counts as a write inside a transaction.
    tables.functions.lock().clear();
    tables.rules.lock().clear();
    run(&mut s, "BEGIN PESSIMISTIC");
    run(&mut s, "ADMIN RELOAD EXPR_PUSHDOWN_BLACKLIST");
    run(&mut s, "ADMIN RELOAD OPT_RULE_BLACKLIST");
    run(&mut s, "COMMIT");
    assert_eq!(filter_task(&mut s), "cop[tikv]");
    assert!(DEFAULT_DISABLED_LOGICAL_RULES_LIST.read().is_empty());
}
