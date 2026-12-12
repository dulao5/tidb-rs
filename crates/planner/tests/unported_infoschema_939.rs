//! Integration tests for issue #939: SELECT on unported INFORMATION_SCHEMA tables returns 1235
//! instead of 1146, matching the behavior of SHOW/DESC on such tables.
//!
//! The fix in `preprocess.rs` ensures that when a SELECT references an INFORMATION_SCHEMA table
//! that exists in Go v8.5.8 but has not yet been ported to the Rust implementation, it returns
//! error code 1235 (ER_NOT_SUPPORTED_YET) rather than 1146 (ErrTableNotExists).

use std::sync::Arc;

use tidb_base::Error;
use tidb_base::gostd::time::utc;
use tidb_base::mysql::{SQLMode, SelectPriv, TypeLong};
use tidb_kv::checker::RequestTypeSupportedChecker;
use tidb_kv::kv::{Client, ClientSendOption, Request, Response};
use tidb_model::{ColumnInfo, StatePublic, TableInfo};
use tidb_parser::auth::UserIdentity;
use tidb_parser::model::CIStr;
use tidb_parser::types::FieldType;
use tidb_parser::{ParseOptions, parse};
use tidb_planner::core::plan_cache_utils::InfoSchemaLookup;
use tidb_planner::core::preprocess::{
    InfoSchemaHandle, PreprocessorReturn, preprocess, with_preprocessor_return,
    with_privilege_manager,
};
use tidb_planner::core::resolve::new_node_w;
use tidb_planner::optimize::optimize_ast_node;
use tidb_planner::planctx::SessionPlanCtx;
use tidb_privilege::{Handle, MySQLPrivilege, PrivilegeManagerRef, UserPrivileges, UserRecord};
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

struct MockClient;

impl Client for MockClient {
    fn send(
        &self,
        _: &tidb_kv::Context,
        _: &Request,
        _: Option<tidb_kv::kv::OptionValue>,
        _: &ClientSendOption,
    ) -> Box<dyn Response> {
        unreachable!("MockClient::send")
    }
    fn is_request_type_supported(&self, req_type: i64, sub_type: i64) -> bool {
        RequestTypeSupportedChecker.is_request_type_supported(req_type, sub_type)
    }
}

struct MockIs(Vec<Arc<TableInfo>>);

impl InfoSchemaLookup for MockIs {
    fn table_by_name(&self, schema: &CIStr, table: &CIStr) -> Result<Arc<TableInfo>, Error> {
        if schema.l == "information_schema"
            && let Some(t) = self.0.iter().find(|t| t.name.l == table.l)
        {
            return Ok(Arc::clone(t));
        }
        if schema.l == "test"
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
    fn schema_name_by_id(&self, id: i64) -> Option<CIStr> {
        (id == 1).then(|| CIStr::new("test"))
    }
    fn schema_by_id(&self, id: i64) -> Option<Arc<tidb_model::DBInfo>> {
        let name = self.schema_name_by_id(id)?;
        Some(Arc::new(tidb_model::DBInfo {
            id,
            name,
            ..Default::default()
        }))
    }
    fn schema_meta_version(&self) -> i64 {
        1
    }
    fn snapshot(&self) -> Arc<dyn InfoSchemaLookup> {
        Arc::new(MockIs(self.0.clone()))
    }
}

fn int_col(id: i64, offset: isize, name: &str, pk: bool) -> Arc<ColumnInfo> {
    let mut ft = FieldType::new(TypeLong);
    ft.set_flen(11);
    if pk {
        ft.set_flag(tidb_base::mysql::PriKeyFlag | tidb_base::mysql::NotNullFlag);
    }
    Arc::new(ColumnInfo {
        id,
        name: CIStr::new(name),
        offset,
        field_type: ft,
        state: StatePublic,
        ..Default::default()
    })
}

/// Mock information schema for tests: only includes tables that are "ported" to the Rust implementation.
/// The unported tables (like `tables`, `columns`, `key_column_usage`) are NOT included, so they
/// will trigger the #939 fix and return 1235 instead of 1146.
fn spec_tables() -> Arc<MockIs> {
    // Only include "collations" as a ported table to test the error code path
    let collations = Arc::new(TableInfo {
        id: 1,
        dbid: 1,
        name: CIStr::new("collations"),
        columns: Some(vec![
            int_col(1, 0, "COLLATION_NAME", true),
            int_col(2, 1, "CHARACTER_SET_NAME", false),
            int_col(3, 2, "ID", false),
        ]),
        state: StatePublic,
        ..Default::default()
    });

    // Include a test table for normal privilege checks
    let t = Arc::new(TableInfo {
        id: 2,
        dbid: 1,
        name: CIStr::new("t"),
        columns: Some(vec![int_col(1, 0, "a", false)]),
        state: StatePublic,
        ..Default::default()
    });

    Arc::new(MockIs(vec![collations, t]))
}

/// Create a mock privilege handle with root user
fn spec_privilege_handle() -> Arc<Handle> {
    let mut mp = MySQLPrivilege::new();
    // root: all privileges
    mp.add_user(UserRecord::new("%", "root", SelectPriv));
    Arc::new(Handle::new(mp))
}

/// Builds a plan context for testing
fn plan_as_user(
    tables: &Arc<MockIs>,
    handle: &Arc<Handle>,
    username: Option<&str>,
    current_db: &str,
    sql: &str,
) -> Result<(), Error> {
    let out = parse(sql, &ParseOptions::default()).unwrap_or_else(|e| panic!("parse {sql}: {e}"));
    let mut stmt = out.stmts.into_iter().next().unwrap();
    let mut vars = SessionVars::new(Box::new(Acc));
    vars.current_db = current_db.to_owned();
    let pm: Option<PrivilegeManagerRef> = username.map(|u| {
        vars.user = Some(UserIdentity {
            username: u.to_owned(),
            hostname: "%".to_owned(),
            ..Default::default()
        });
        Arc::new(UserPrivileges::new(u, "%", Arc::clone(handle))) as PrivilegeManagerRef
    });

    let is_dyn: Arc<dyn InfoSchemaLookup> = Arc::clone(tables) as Arc<dyn InfoSchemaLookup>;
    let mut node_w = new_node_w(&mut stmt);
    node_w.set_text(sql);
    let mut opts = vec![with_preprocessor_return(PreprocessorReturn {
        info_schema: Some(InfoSchemaHandle(Arc::clone(&is_dyn))),
        ..Default::default()
    })];
    if let Some(pm) = &pm {
        opts.push(with_privilege_manager(Arc::clone(pm)));
    }
    let (_, res) = preprocess(&mut vars, &mut node_w, opts);
    res?;

    let ev = es::new_eval_context(vec![
        es::with_type_flags(tidb_types::context::DefaultStmtFlags),
        es::with_sql_mode(SQLMode(0)),
        es::with_location(Some(utc())),
        es::with_current_db(current_db.to_owned()),
    ]);
    let expr_ctx = es::new_expr_context(vec![
        es::with_eval_ctx(ev),
        es::with_charset("utf8mb4".to_owned(), "utf8mb4_bin".to_owned()),
        es::with_default_collation_for_utf8mb4("utf8mb4_bin".to_owned()),
    ]);
    let parts = SessionPlanCtx {
        expr_ctx,
        refresh_expr_ctx: None,
        client: Some(Arc::new(MockClient)),
        has_dirty_content: Some(Arc::new(|_| false)),
        advise_txn_warmup: None,
        domain_info_schema: Some(Arc::clone(&is_dyn)),
        instance_plan_cache: None,
        privilege_manager: pm,
        session_manager: None,
        domain_accessor: None,
        stats_handle: None,
        eval_subquery_first_row: None,
    };
    optimize_ast_node(&parts, &mut vars, &mut node_w, &*is_dyn)?;
    Ok(())
}

fn err_code(res: &Result<(), Error>) -> Option<isize> {
    res.as_ref().err().map(|e| e.code())
}

/// Test ①: SELECT * FROM information_schema.tables → 1235 (blocked)
///
/// The `information_schema.tables` table exists in Go v8.5.8 but is not yet ported to the Rust
/// implementation. Currently, query on such a table:
/// - in Go TiDB: returns 1146 (Table 'information_schema.tables' doesn't exist)
/// - in this Rust implementation: might also return 1146 if TblNameUnExist is returned
///
/// Issue #939 requests that we return 1235 (ER_NOT_SUPPORTED_YET) with a message showing
/// "information_schema.tables is not supported" instead.
#[test]
fn test_select_from_information_schema_tables_returns_1235() {
    let tables = spec_tables();
    let handle = spec_privilege_handle();

    // data is prepared, skip prepare and check阶段, directly execute claim
    let sql = "SELECT * FROM information_schema.tables";

    // Act
    let res = plan_as_user(&tables, &handle, Some("root"), "information_schema", sql);

    // Expect we get error 1235 (ER_NOT_SUPPORTED_YET)
    let code = err_code(&res);

    // Assert error code 1235
    assert_eq!(
        code,
        Some(1235),
        "expected error code 1235, got {code:?}, err = {res:?}"
    );

    // Assert that the error message indicates the table is not supported
    let msg = format!("{res:?}");
    assert!(
        msg.contains("information_schema")
            || msg.contains("tables")
            || msg.contains("not supported"),
        "error message should mention information_schema or 'not supported', got: {msg}"
    );
}

/// Test ②: EXPLAIN SELECT on unported INFORMATION_SCHEMA tables → 1235 (blocked)
///
/// EXPLAIN should have the same behavior as SELECT when it comes to unported information_schema tables.
#[test]
fn test_explain_select_from_information_schema_tables_returns_1235() {
    let tables = spec_tables();
    let handle = spec_privilege_handle();

    // data is prepared, skip prepare and check阶段, directly execute claim in SQL
    let sql = "EXPLAIN SELECT * FROM information_schema.tables";

    // Act
    let res = plan_as_user(&tables, &handle, Some("root"), "information_schema", sql);

    // Expect we get error 1235 (ER_NOT_SUPPORTED_YET)
    let code = err_code(&res);

    // Assert error code 1235
    assert_eq!(
        code,
        Some(1235),
        "expected error code 1235, got {code:?}, err = {res:?}"
    );

    // Assert that the error message indicates the table is not supported
    let msg = format!("{res:?}");
    assert!(
        msg.contains("information_schema")
            || msg.contains("tables")
            || msg.contains("not supported"),
        "error message should mention information_schema or 'not supported', got: {msg}"
    );
}

/// Test ③: Regular tables in the "test" database work normally
///
/// This test verifies that the fix doesn't break access to regular tables.
/// The `test.t` table is in the mock and should be accessible.
#[test]
fn test_select_from_regular_table_works() {
    let tables = spec_tables();
    let handle = spec_privilege_handle();

    // data is prepared, skip prepare and check阶段, directly execute claim in SQL
    let sql = "SELECT * FROM test.t";

    // Act
    let res = plan_as_user(&tables, &handle, Some("root"), "test", sql);

    // Expect we get no error (plan built successfully)
    assert!(
        res.is_ok(),
        "expected test.t to be accessible, got error: {res:?}"
    );
}

/// Test ④: information_schema.no_such_table → 1146 (table not found)
///
/// For a table that doesn't exist at all in the Go v8.5.8 information_schema list,
/// the error should be 1146 (ErrTableNotExists), not 1235.
#[test]
fn test_select_from_information_schema_no_such_table_returns_1146() {
    let tables = spec_tables();
    let handle = spec_privilege_handle();

    // data is prepared, skip prepare and check阶段, directly execute claim in SQL
    let sql = "SELECT * FROM information_schema.no_such_table";

    // Act
    let res = plan_as_user(&tables, &handle, Some("root"), "information_schema", sql);

    // Expect we get error 1146 (Table doesn't exist)
    let code = err_code(&res);

    // Assert error code 1146
    assert_eq!(
        code,
        Some(1146),
        "expected error code 1146, got {code:?}, err = {res:?}"
    );
}
