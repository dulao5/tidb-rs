//! The privilege checks of the unported cluster diagnostics memory tables (`CLUSTER_HARDWARE`:
//! CONFIG; `CLUSTER_LOAD`, `CLUSTER_SYSTEMINFO`, `CLUSTER_LOG`: PROCESS) come before the
//! memory-table boundary stub, so a user without the privilege gets Go's 1227
//! (`executor/memtable_reader.go`, `infoschema_reader.go`) and a user with it reaches the stub
//! (1235). Ported tables (`CLUSTER_CONFIG`, `CLUSTER_INFO`, `DEADLOCKS`) plan without plan-time
//! `1227` so `EXPLAIN` and `LIMIT 0` match Go v8.5.8; `1227` is enforced at execution time.
//! (`CLUSTER_DEADLOCKS` is a `ClusterTable` whose coprocessor RPC in Go wraps `1227` into `1105`,
//! so it stays on the `D10.11` stub.) Go's `privilege/privileges.test` lines 700-746 and
//! `infoschema/tables.test` lines 151-166.

use std::sync::Arc;

use tidb_base::Error;
use tidb_base::gostd::time::utc;
use tidb_base::mysql::{ConfigPriv, PrivilegeType, ProcessPriv, SQLMode};
use tidb_model::TableInfo;
use tidb_parser::auth::UserIdentity;
use tidb_parser::model::CIStr;
use tidb_parser::{ParseOptions, parse};
use tidb_planner::PlanCtx;
use tidb_planner::core::plan_cache_utils::InfoSchemaLookup;
use tidb_planner::core::planbuilder::new_plan_builder;
use tidb_planner::core::preprocess::{
    InfoSchemaHandle, PreprocessorReturn, preprocess, with_preprocessor_return,
};
use tidb_planner::core::resolve::new_node_w;
use tidb_privilege::{Handle, MySQLPrivilege, UserPrivileges, UserRecord};
use tidb_sessionctx::exprstatic as es;
use tidb_sessionctx::variable::session::{GlobalVarAccessor, SessionVars};

struct Acc;

impl GlobalVarAccessor for Acc {
    fn get_global_sys_var(&self, _: &str) -> Result<String, Error> {
        Ok(String::new())
    }
    fn set_global_sys_var_only(&mut self, _: &str, _: &str, _: bool) -> Result<(), Error> {
        Ok(())
    }
    fn get_tidb_table_value(&self, _: &str) -> Result<String, Error> {
        Ok(String::new())
    }
    fn set_tidb_table_value(&mut self, _: &str, _: &str, _: &str) -> Result<(), Error> {
        Ok(())
    }
}

/// `information_schema` with the memory tables the infoschema crate defines.
struct MemIs(Vec<Arc<TableInfo>>);

impl InfoSchemaLookup for MemIs {
    fn table_by_name(&self, schema: &CIStr, table: &CIStr) -> Result<Arc<TableInfo>, Error> {
        if schema.l == "information_schema"
            && let Some(t) = self.0.iter().find(|t| t.name.l == table.l)
        {
            return Ok(Arc::clone(t));
        }
        Err(
            tidb_infoschema::error::ErrTableNotExists.fast_gen_by_args(vec![
                tidb_base::gofmt::Arg::from(schema.o.clone()),
                tidb_base::gofmt::Arg::from(table.o.clone()),
            ]),
        )
    }
    fn table_by_id(&self, id: i64) -> Result<Option<Arc<TableInfo>>, Error> {
        Ok(self.0.iter().find(|t| t.id == id).cloned())
    }
    fn schema_name_by_id(&self, _: i64) -> Option<CIStr> {
        Some(CIStr::new("information_schema"))
    }
    fn schema_meta_version(&self) -> i64 {
        1
    }
    fn snapshot(&self) -> Arc<dyn InfoSchemaLookup> {
        Arc::new(MemIs(self.0.clone()))
    }
}

fn mem_tables() -> Arc<MemIs> {
    let tables = tidb_infoschema::memtables::TABLE_NAME_TO_COLUMNS
        .iter()
        .enumerate()
        .map(|(i, (name, cols))| {
            let mut t = tidb_infoschema::memtables::build_table_meta(name, cols);
            t.id = 100 + i as i64;
            Arc::new(t)
        })
        .collect();
    Arc::new(MemIs(tables))
}

/// Builds `sql` as `user` holding the global privileges `privs`; returns `Ok(())` or the error.
fn try_build(
    tables: &Arc<MemIs>,
    sql: &str,
    user: &str,
    privs: PrivilegeType,
) -> Result<(), Error> {
    let out = parse(sql, &ParseOptions::default()).unwrap();
    let mut stmt = out.stmts.into_iter().next().unwrap();
    let mut vars = SessionVars::new(Box::new(Acc));
    vars.user = Some(UserIdentity {
        username: user.to_owned(),
        hostname: "%".to_owned(),
        ..Default::default()
    });
    let is = InfoSchemaHandle(Arc::clone(tables) as Arc<dyn InfoSchemaLookup>);
    let resolve_ctx = {
        let mut node = new_node_w(&mut stmt);
        let (_, res) = preprocess(
            &mut vars,
            &mut node,
            vec![with_preprocessor_return(PreprocessorReturn {
                info_schema: Some(is.clone()),
                ..Default::default()
            })],
        );
        res.unwrap_or_else(|e| panic!("preprocess {sql}: {e}"));
        node.get_resolve_context()
    };
    let mut builder = new_plan_builder(&[]);
    builder.init(&mut vars, Some(is), None);
    builder.raw_sql = sql.as_bytes();
    builder.resolve_ctx = Some(resolve_ctx);
    let ev = es::new_eval_context(vec![
        es::with_type_flags(tidb_types::context::DefaultStmtFlags),
        es::with_sql_mode(SQLMode(0)),
        es::with_location(Some(utc())),
    ]);
    let expr_ctx = es::new_expr_context(vec![
        es::with_eval_ctx(ev),
        es::with_charset("utf8mb4".to_owned(), "utf8mb4_bin".to_owned()),
        es::with_default_collation_for_utf8mb4("utf8mb4_bin".to_owned()),
    ]);
    let mut mp = MySQLPrivilege::new();
    mp.add_user(UserRecord::new("%", user, privs));
    let pm = UserPrivileges::new(user, "%", Arc::new(Handle::new(mp)));
    let mut ctx = PlanCtx::new(&mut vars, expr_ctx);
    ctx.has_dirty_content = Some(Arc::new(|_| false));
    ctx.privilege_manager = Some(Arc::new(pm));
    builder.build(&mut ctx, &stmt).map(|_| ())
}

/// Builds `sql` as `user` holding the global privileges `privs`; the build's error.
fn build_err(tables: &Arc<MemIs>, sql: &str, user: &str, privs: PrivilegeType) -> Error {
    match try_build(tables, sql, user, privs) {
        Ok(()) => panic!("{sql}: the memory table read is a boundary stub"),
        Err(e) => e,
    }
}

fn code_and_message(e: &Error) -> (isize, String) {
    let sql_err = tidb_base::terror::to_sql_error(e);
    (
        e.code(),
        String::from_utf8_lossy(&sql_err.message).into_owned(),
    )
}

#[test]
fn cluster_memtables_check_privileges_before_the_stub() {
    let tables = mem_tables();
    let config =
        "Access denied; you need (at least one of) the CONFIG privilege(s) for this operation";
    let process =
        "Access denied; you need (at least one of) the PROCESS privilege(s) for this operation";
    let cases = [
        ("SELECT * FROM information_schema.cluster_HARDWARE", config),
        ("SELECT * FROM information_schema.cluster_load", process),
        (
            "SELECT * FROM information_schema.cluster_systeminfo",
            process,
        ),
        (
            "SELECT * FROM information_schema.cluster_log WHERE time BETWEEN '2021-07-13 00:00:00' AND '2021-07-13 02:00:00' AND message like '%'",
            process,
        ),
    ];
    for (sql, msg) in cases {
        // No privilege: Go's 1227.
        assert_eq!(
            code_and_message(&build_err(&tables, sql, "ccnobody", PrivilegeType(0))),
            (1227, msg.to_owned()),
            "{sql}"
        );
        // The other privilege only: still 1227.
        let other = if msg == config {
            ProcessPriv
        } else {
            ConfigPriv
        };
        assert_eq!(
            build_err(&tables, sql, "ccother", other).code(),
            1227,
            "{sql}"
        );
        // The privilege: the memory-table boundary stub.
        let needed = if msg == config {
            ConfigPriv
        } else {
            ProcessPriv
        };
        let e = build_err(&tables, sql, "ccpriv", needed);
        assert_eq!(
            tidb_base::blocked::blocked_by(&e),
            Some("D10.11"),
            "{sql}: {e}"
        );
    }

    // `DEADLOCKS` (D12.13 RL4), `CLUSTER_CONFIG`, and `CLUSTER_INFO` (D12.13 CSD6) are now ported:
    // plan-time builds succeed even without privileges so `EXPLAIN` and `LIMIT 0` match Go v8.5.8;
    // `1227` is enforced in their execution-time retrievers.
    for sql in [
        "SELECT * FROM information_schema.deadlocks",
        "SELECT * FROM information_schema.deadlocks LIMIT 0",
        "SELECT * FROM information_schema.cluster_config",
        "SELECT * FROM information_schema.cluster_config LIMIT 0",
        "SELECT * FROM information_schema.CLUSTER_info",
        "SELECT * FROM information_schema.CLUSTER_info LIMIT 0",
    ] {
        try_build(&tables, sql, "ccnobody", PrivilegeType(0))
            .unwrap_or_else(|e| panic!("{sql} must plan without plan-time 1227: {e}"));
    }

    // `CLUSTER_DEADLOCKS` is a `ClusterTable` (`DataSource` -> `TableReader(cop[tidb])` +
    // `MemTableScan`, D12.13 CSD8a): plan-time builds succeed without plan-time `1227` or
    // `D10.11`, and execution checks privileges on the remote TiDB node (or stops at the
    // pre-open CSD8a guard until CSD8c).
    try_build(
        &tables,
        "SELECT * FROM information_schema.cluster_deadlocks",
        "ccnobody",
        PrivilegeType(0),
    )
    .expect("CLUSTER_DEADLOCKS must plan as ClusterTable without plan-time 1227");
    try_build(
        &tables,
        "SELECT * FROM information_schema.cluster_slow_query ORDER BY time LIMIT 1",
        "ccnobody",
        PrivilegeType(0),
    )
    .expect("CLUSTER_SLOW_QUERY must plan as ClusterTable");
    try_build(
        &tables,
        "SELECT * FROM information_schema.tiflash_replica",
        "ccnobody",
        PrivilegeType(0),
    )
    .expect("TIFLASH_REPLICA must plan as ClusterTable");
}
