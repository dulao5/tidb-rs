//! Unit tests for the FD-based `ONLY_FULL_GROUP_BY` check (`PlanBuilder::build_projection` /
//! `build_projection_field`, `tidb_enable_new_only_full_group_by_check = ON`), including
//! Ruling R88 (`#1155`, Constitution Art. 9.3, Option A).

use std::sync::Arc;
use std::sync::atomic::Ordering;

use tidb_base::Error;
use tidb_base::contextutil::new_static_warn_handler;
use tidb_base::gostd::time::utc;
use tidb_base::mysql::{self, ModeOnlyFullGroupBy, NotNullFlag, PriKeyFlag};
use tidb_model::{ColumnInfo, IndexColumn, IndexInfo, StatePublic, TableInfo};
use tidb_parser::model::CIStr;
use tidb_parser::types::FieldType;
use tidb_parser::{ParseOptions, parse};
use tidb_sessionctx::exprstatic as es;
use tidb_sessionctx::variable::session::{GlobalVarAccessor, SessionVars};
use tidb_types::collate;

use crate::core::plan_cache_utils::InfoSchemaLookup;
use crate::core::planbuilder::new_plan_builder;
use crate::core::preprocess::{
    InfoSchemaHandle, PreprocessorReturn, preprocess, with_preprocessor_return,
};
use crate::core::resolve::new_node_w;
use crate::planctx::PlanCtx;

struct Acc;

impl GlobalVarAccessor for Acc {
    fn get_global_sys_var(&self, name: &str) -> Result<String, Error> {
        tidb_sessionctx::variable::get_sys_var(name)
            .map(|sv| sv.value.clone())
            .ok_or_else(|| tidb_base::errors::new(format!("unknown sysvar {name}")))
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

struct Tables(Vec<Arc<TableInfo>>);

impl InfoSchemaLookup for Tables {
    fn table_by_name(&self, schema: &CIStr, table: &CIStr) -> Result<Arc<TableInfo>, Error> {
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
    fn schema_meta_version(&self) -> i64 {
        0
    }
    fn snapshot(&self) -> Arc<dyn InfoSchemaLookup> {
        Arc::new(Tables(self.0.clone()))
    }
}

fn col_info(id: i64, name: &str, offset: isize, not_null: bool, pri_key: bool) -> Arc<ColumnInfo> {
    let mut ft = FieldType::new(mysql::TypeLong);
    if not_null {
        ft.add_flag(NotNullFlag);
    }
    if pri_key {
        ft.add_flag(PriKeyFlag);
    }
    Arc::new(ColumnInfo {
        id,
        name: CIStr::new(name),
        offset,
        field_type: ft,
        state: StatePublic,
        ..ColumnInfo::default()
    })
}

fn make_tables() -> Arc<Tables> {
    // t1(id INT PRIMARY KEY, a INT, b INT, u INT UNIQUE, un INT NOT NULL UNIQUE)
    let t1_cols = vec![
        col_info(1, "id", 0, true, true),
        col_info(2, "a", 1, false, false),
        col_info(3, "b", 2, false, false),
        col_info(4, "u", 3, false, false),
        col_info(5, "un", 4, true, false),
    ];
    let t1_indices = vec![
        Arc::new(IndexInfo {
            id: 1,
            name: CIStr::new("idx_u"),
            unique: true,
            state: StatePublic,
            columns: Some(vec![IndexColumn {
                name: CIStr::new("u"),
                offset: 3,
                length: -1,
                use_changing_type: false,
            }]),
            ..IndexInfo::default()
        }),
        Arc::new(IndexInfo {
            id: 2,
            name: CIStr::new("idx_un"),
            unique: true,
            state: StatePublic,
            columns: Some(vec![IndexColumn {
                name: CIStr::new("un"),
                offset: 4,
                length: -1,
                use_changing_type: false,
            }]),
            ..IndexInfo::default()
        }),
    ];
    let t1 = Arc::new(TableInfo {
        id: 100,
        name: CIStr::new("t1"),
        state: StatePublic,
        pk_is_handle: true,
        columns: Some(t1_cols),
        indices: Some(t1_indices),
        ..TableInfo::default()
    });

    // t2(id INT PRIMARY KEY, a INT, b INT, u INT UNIQUE)
    let t2_cols = vec![
        col_info(1, "id", 0, true, true),
        col_info(2, "a", 1, false, false),
        col_info(3, "b", 2, false, false),
        col_info(4, "u", 3, false, false),
    ];
    let t2_indices = vec![Arc::new(IndexInfo {
        id: 1,
        name: CIStr::new("idx_u"),
        unique: true,
        state: StatePublic,
        columns: Some(vec![IndexColumn {
            name: CIStr::new("u"),
            offset: 3,
            length: -1,
            use_changing_type: false,
        }]),
        ..IndexInfo::default()
    })];
    let t2 = Arc::new(TableInfo {
        id: 101,
        name: CIStr::new("t2"),
        state: StatePublic,
        pk_is_handle: true,
        columns: Some(t2_cols),
        indices: Some(t2_indices),
        ..TableInfo::default()
    });

    Arc::new(Tables(vec![t1, t2]))
}

fn build_sql(tables: &Arc<Tables>, sql: &str, new_ofgb: bool) -> Result<(), Error> {
    collate::set_new_collation_enabled_for_test(true);
    let out = parse(sql, &ParseOptions::default()).unwrap_or_else(|e| panic!("parse {sql}: {e}"));
    let mut stmt = out.stmts.into_iter().next().expect("stmt");

    let mut vars = SessionVars::new(Box::new(Acc));
    vars.current_db = "test".to_owned();
    vars.sql_mode = ModeOnlyFullGroupBy.0;
    vars.optimizer_enable_new_only_full_group_by_check = new_ofgb;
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
        res?;
        node.get_resolve_context()
    };

    vars.state.plan_id.0.store(0, Ordering::SeqCst);
    vars.state.plan_column_id.0.store(0, Ordering::SeqCst);
    vars.state.map_hash_code_to_unique_id_4_extended_col.clear();
    let mut builder = new_plan_builder(&[]);
    builder.init(&mut vars, Some(is), None);
    builder.raw_sql = sql.as_bytes();
    builder.resolve_ctx = Some(resolve_ctx);

    let wh = Arc::new(new_static_warn_handler(0));
    let static_sv = Arc::new(tidb_sessionctx::expropt::StaticExprSessionVars::new(
        Arc::clone(&vars.state.user_vars),
        "utf8mb4".to_owned(),
        "utf8mb4_bin".to_owned(),
    ));
    let ev = es::new_eval_context(vec![
        es::with_type_flags(tidb_types::context::DefaultStmtFlags),
        es::with_sql_mode(ModeOnlyFullGroupBy),
        es::with_location(Some(utc())),
        es::with_current_db("test".to_owned()),
        es::with_warn_handler(Some(Arc::clone(&wh) as _)),
        es::with_user_vars_reader(Arc::clone(&vars.state.user_vars) as _),
        es::with_optional_property(vec![Arc::new(
            tidb_sessionctx::expropt::new_session_vars_provider(static_sv),
        )]),
    ]);
    let expr_ctx = es::new_expr_context(vec![
        es::with_eval_ctx(ev),
        es::with_charset("utf8mb4".to_owned(), "utf8mb4_bin".to_owned()),
        es::with_default_collation_for_utf8mb4("utf8mb4_bin".to_owned()),
    ]);
    let mut ctx = PlanCtx::new(&mut vars, expr_ctx);
    ctx.has_dirty_content = Some(Arc::new(|_| false));

    let _ = builder.build(&mut ctx, &stmt)?;
    Ok(())
}

#[test]
fn r88_new_only_full_group_by_zero_col_nondet_no_panic() {
    let tables = make_tables();
    // 0-column non-deterministic scalar functions: Go v8.5.8 panics on baseCols[0];
    // R88 Option A skips the error (matching Go OFF and MySQL 8.0).
    for sql in [
        "SELECT a, RAND() FROM t1 GROUP BY a",
        "SELECT RAND(), COUNT(*) FROM t1",
        "SELECT a, UUID() FROM t1 GROUP BY a",
        "SELECT a, 1 + RAND() FROM t1 GROUP BY a",
        "SELECT a, SLEEP(0) FROM t1 GROUP BY a",
        "SELECT a, RAND() AS r FROM t1 GROUP BY a HAVING r >= 0",
    ] {
        build_sql(&tables, sql, true)
            .unwrap_or_else(|e| panic!("R88 Option A should allow {sql}, got {e}"));
    }

    // Column-bearing non-deterministic expressions still match Go ON (no panic in Go).
    let err_rand_a = build_sql(&tables, "SELECT a, RAND(a) FROM t1 GROUP BY a", true)
        .expect_err("RAND(a) must still return 1055 under Option A");
    assert!(
        err_rand_a.to_string().contains("1055") && err_rand_a.to_string().contains("test.t1.a"),
        "unexpected error: {err_rand_a}"
    );

    let err_rand_plus_a = build_sql(&tables, "SELECT a, RAND() + a FROM t1 GROUP BY a", true)
        .expect_err("RAND() + a must still return 1055 under Option A");
    assert!(
        err_rand_plus_a.to_string().contains("1055"),
        "unexpected error: {err_rand_plus_a}"
    );

    // Lydia #1157 nit #1: aggregate + RAND() references the aggregate column (OrigName = ""),
    // matching Go ON's 8123 / 1055 with column ''.
    let err_count_rand = build_sql(&tables, "SELECT COUNT(*) + RAND() FROM t1", true)
        .expect_err("COUNT(*) + RAND() must return 8123 matching Go ON");
    assert!(
        err_count_rand.to_string().contains("8123")
            && err_count_rand.to_string().contains("column ''"),
        "unexpected error: {err_count_rand}"
    );

    let err_sum_rand = build_sql(&tables, "SELECT SUM(a) + RAND() FROM t1 GROUP BY b", true)
        .expect_err("SUM(a) + RAND() GROUP BY b must return 1055 matching Go ON");
    assert!(
        err_sum_rand.to_string().contains("1055") && err_sum_rand.to_string().contains("column ''"),
        "unexpected error: {err_sum_rand}"
    );
}

#[test]
fn new_only_full_group_by_pass_and_error_cases() {
    let tables = make_tables();

    // Cases that MUST PASS under new ONLY_FULL_GROUP_BY check (ON).
    for sql in [
        "SELECT id, a, b FROM t1 GROUP BY id",
        "SELECT 1, a, a + 1, COUNT(*) FROM t1 WHERE a = 10",
        "SELECT u, a FROM t1 WHERE u IS NOT NULL GROUP BY u",
        "SELECT un, a FROM t1 GROUP BY un",
        "SELECT a, b FROM t1 WHERE a = b GROUP BY a",
        "SELECT a + 1, COUNT(*) FROM t1 GROUP BY a + 1",
        "SELECT ANY_VALUE(id), a FROM t1 GROUP BY a",
        "SELECT COUNT(*) FROM t1 ORDER BY a",
        "SELECT t1.id, t1.a FROM t1 LEFT JOIN t2 ON t1.a = t2.a GROUP BY t1.id",
        "SELECT t2.id, t2.a FROM t1 LEFT JOIN t2 ON t1.a = t2.a GROUP BY t2.id",
        "SELECT t2.u, t2.a FROM t1 LEFT JOIN t2 ON t1.a = t2.a WHERE t2.u IS NOT NULL GROUP BY t2.u",
        "SELECT t1.id, t2.a FROM t1 LEFT JOIN t2 ON FALSE GROUP BY t1.id",
        "SELECT a, b FROM t1 JOIN t2 USING (id, a, b) WHERE a = 10 GROUP BY id",
        "SELECT t1.id, t1.a FROM t1 WHERE EXISTS (SELECT 1 FROM t2 WHERE t2.a = t1.a) GROUP BY t1.id",
        "SELECT x.a, x.b FROM (SELECT a, b FROM t1 WHERE a = b UNION ALL SELECT a, b FROM t2 WHERE a = b) x GROUP BY x.a",
        "SELECT x.a, t2.b FROM (SELECT a, COUNT(*) c FROM t1 GROUP BY a) x JOIN t2 ON x.a = t2.a",
        "SELECT a FROM t1 GROUP BY a HAVING COUNT(b) > 0",
        // MaxOneRow on no-GROUP-BY scalar aggregate projection (logical_plan_builder.go:1933-1951).
        "SELECT z.y FROM (SELECT COUNT(*) x, SUM(a) y FROM t1) z GROUP BY z.x",
    ] {
        build_sql(&tables, sql, true)
            .unwrap_or_else(|e| panic!("expected ON to pass for `{sql}`, got: {e}"));
    }

    // Cases that specifically pass under ON while failing under OFF.
    assert!(
        build_sql(
            &tables,
            "SELECT u, a FROM t1 WHERE u IS NOT NULL GROUP BY u",
            false
        )
        .is_err(),
        "old check (OFF) should reject nullable unique + IS NOT NULL"
    );
    assert!(
        build_sql(
            &tables,
            "SELECT t1.id, t2.a FROM t1 LEFT JOIN t2 ON FALSE GROUP BY t1.id",
            false
        )
        .is_err(),
        "old check (OFF) should reject LEFT JOIN ON FALSE"
    );

    // Cases that MUST FAIL with exact 1055 / 8123 under ON.
    for (sql, code, col_substr) in [
        ("SELECT id, a FROM t1 GROUP BY a", "1055", "test.t1.id"),
        ("SELECT a, COUNT(*) FROM t1", "8123", "test.t1.a"),
        ("SELECT a + 1, COUNT(*) FROM t1", "8123", "test.t1.a"),
        ("SELECT u, a FROM t1 GROUP BY u", "1055", "test.t1.a"),
        (
            "SELECT a FROM t1 GROUP BY a ORDER BY b",
            "1055",
            "test.t1.b",
        ),
        (
            "SELECT t2.u, t2.a FROM t1 LEFT JOIN t2 ON t1.a = t2.a GROUP BY t2.u",
            "1055",
            "test.t2.a",
        ),
        // #1156 go-bug-kept: MakeOuterJoin Rule 5 drops inner-side equivs.
        (
            "SELECT t1.id, t2.a, t2.b FROM t1 LEFT JOIN t2 ON t2.a = t2.b GROUP BY t1.id, t2.a",
            "1055",
            "test.t2.b",
        ),
        (
            "SELECT a, b FROM t1 GROUP BY a HAVING b > 0",
            "1055",
            "test.t1.b",
        ),
        // Error column choice: must report the first column outside the closure, not baseCols[0]
        // (logical_plan_builder.go:1909-1916).
        (
            "SELECT a + b, COUNT(*) FROM t1 GROUP BY a",
            "1055",
            "'test.t1.b'",
        ),
        (
            "SELECT b + a, COUNT(*) FROM t1 GROUP BY a",
            "1055",
            "'test.t1.b'",
        ),
        // Alias lookup quirk: proj.OutputNames() overwrites column name (logical_plan_builder.go:1918-1924).
        (
            "SELECT b AS bb, COUNT(*) FROM t1 GROUP BY a",
            "1055",
            "'test.t1.bb'",
        ),
    ] {
        let err =
            build_sql(&tables, sql, true).expect_err(&format!("expected ON to fail for `{sql}`"));
        let msg = err.to_string();
        assert!(
            msg.contains(code) && msg.contains(col_substr),
            "`{sql}`: expected code {code} + {col_substr:?}, got: {msg}"
        );
    }
}
