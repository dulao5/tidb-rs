//! `#1627` R1-S1: prepared `SHOW` and `ADMIN SHOW` statements on the ported stack.
//!
//! Covers both text (`PREPARE`/`EXECUTE`) and binary (`COM_STMT_PREPARE`/`COM_STMT_EXECUTE`)
//! protocols, including:
//! - `WHERE` and `LIKE` clauses with `?` parameters, and subquery `LIMIT ?` parameters;
//! - Repeated execution with different parameter values;
//! - Transient `sql_select_limit` changes across repeated `EXECUTE`s (verifying
//!   `try_add_extra_limit` does not permanently mutate the prepared AST);
//! - Schema changes between `PREPARE` and `EXECUTE` (column added, table added, table dropped);
//! - `DESC`/`EXPLAIN <tbl>` (`Stmt::Explain(Stmt::Show)`) and `ADMIN SHOW DDL JOBS WHERE ... = ?`.

use std::sync::Arc;

use tidb_base::mysql::{TypeLong, TypeVarchar};
use tidb_model::{ColumnInfo, DBInfo, StatePublic, TableInfo};
use tidb_parser::model::CIStr;
use tidb_parser::types::FieldType;
use tidb_types::datum::{Datum, new_int_datum, new_string_datum};

use super::sbtest_results::{ExternalTsHookGuard, run_text, texts};
use super::*;

fn int_col(id: i64, name: &str, offset: isize) -> ColumnInfo {
    let mut ft = FieldType::new(TypeLong);
    ft.set_flen(11);
    ColumnInfo {
        id,
        name: CIStr::new(name),
        offset,
        field_type: ft,
        state: StatePublic,
        ..Default::default()
    }
}

fn varchar_col(id: i64, name: &str, offset: isize) -> ColumnInfo {
    let mut ft = FieldType::new(TypeVarchar);
    ft.set_flen(64);
    ft.set_charset("utf8mb4");
    ft.set_collate("utf8mb4_bin");
    ColumnInfo {
        id,
        name: CIStr::new(name),
        offset,
        field_type: ft,
        state: StatePublic,
        ..Default::default()
    }
}

fn make_table(id: i64, name: &str, cols: Vec<ColumnInfo>, revision: u64) -> TableInfo {
    TableInfo {
        id,
        dbid: 1,
        name: CIStr::new(name),
        charset: "utf8mb4".to_owned(),
        collate: "utf8mb4_bin".to_owned(),
        columns: Some(cols.into_iter().map(Arc::new).collect()),
        state: StatePublic,
        revision,
        ..Default::default()
    }
}

fn build_is(schema_ver: i64, tables: Vec<TableInfo>) -> Arc<tidb_infoschema::InfoSchemaV2> {
    let mut db = DBInfo {
        id: 1,
        name: CIStr::new("test"),
        charset: "utf8mb4".to_owned(),
        collate: "utf8mb4_bin".to_owned(),
        state: StatePublic,
        ..Default::default()
    };
    db.deprecated.tables = Some(tables.into_iter().map(Arc::new).collect());
    let mut builder =
        tidb_infoschema::new_builder(None, None, tidb_infoschema::infoschema_v2::new_data());
    block_on(builder.init_with_db_infos(vec![db], vec![], vec![], schema_ver)).unwrap();
    Arc::new(block_on(builder.build(u64::MAX)))
}

fn exec_no_rows(s: &mut Session, sql: &str) {
    let rs = block_on(s.execute_stmt(parse(sql), sql))
        .unwrap_or_else(|e| panic!("unexpected error for `{sql}`: {e}"));
    assert!(rs.is_none(), "expected no rows for `{sql}`");
    assert!(s.is_idle(), "{sql}: {}", s.state_snapshot());
}

fn run_prepared_rows(
    s: &mut Session,
    stmt_id: u32,
    params: Vec<Datum>,
) -> Result<Vec<Vec<String>>, Error> {
    let mut rs = block_on(s.execute_prepared_stmt(stmt_id, params))?.expect("a result set");
    let rows = super::sbtest_results::rows_of_public(s, &mut rs);
    block_on(rs.close(s)).unwrap();
    assert!(s.is_idle(), "{}", s.state_snapshot());
    Ok(rows)
}

#[test]
fn prepared_show_where_like_limit_and_repeated_params_text_and_binary() {
    let rt = super::join_results::runtime();
    let _enter = rt.enter();
    let _ext_ts_guard = ExternalTsHookGuard::lock_and_install(Some(Arc::new(|| Ok(0))));
    let store = MockStore::new(10);
    let t1 = make_table(
        100,
        "t1",
        vec![int_col(1, "a", 0), varchar_col(2, "b", 1)],
        1,
    );
    let t2 = make_table(101, "t2", vec![int_col(1, "x", 0)], 1);
    let mut s = session(&store);
    s.set_domain_info_schema(build_is(10, vec![t1, t2]));
    s.core.sctx.vars.current_db = "test".to_owned();

    // 1. Text protocol: SHOW VARIABLES WHERE Variable_name = ? with changing parameter values.
    exec_no_rows(
        &mut s,
        "PREPARE p_var_eq FROM 'SHOW VARIABLES WHERE Variable_name = ?'",
    );
    exec_no_rows(&mut s, "SET @v = 'autocommit'");
    let (_, r1) = run_text(&mut s, "EXECUTE p_var_eq USING @v").unwrap();
    assert_eq!(r1, texts(&[&["autocommit", "ON"]]));

    exec_no_rows(&mut s, "SET @v = 'tidb_max_chunk_size'");
    let (_, r2) = run_text(&mut s, "EXECUTE p_var_eq USING @v").unwrap();
    assert_eq!(r2, texts(&[&["tidb_max_chunk_size", "1024"]]));

    // 2. Text protocol: SHOW VARIABLES LIKE ? with changing patterns.
    exec_no_rows(&mut s, "PREPARE p_var_like FROM 'SHOW VARIABLES LIKE ?'");
    exec_no_rows(&mut s, "SET @p = 'autocommit'");
    let (_, r3) = run_text(&mut s, "EXECUTE p_var_like USING @p").unwrap();
    assert_eq!(r3, texts(&[&["autocommit", "ON"]]));

    exec_no_rows(&mut s, "SET @p = 'tidb_max_chunk_size'");
    let (_, r4) = run_text(&mut s, "EXECUTE p_var_like USING @p").unwrap();
    assert_eq!(r4, texts(&[&["tidb_max_chunk_size", "1024"]]));

    // 3. Text protocol: SHOW COLUMNS FROM t1 WHERE Field = ? and SHOW TABLES WHERE ... = ?.
    exec_no_rows(
        &mut s,
        "PREPARE p_cols FROM 'SHOW COLUMNS FROM t1 WHERE Field = ?'",
    );
    exec_no_rows(&mut s, "SET @c = 'a'");
    let (_, c1) = run_text(&mut s, "EXECUTE p_cols USING @c").unwrap();
    assert_eq!(c1.len(), 1);
    assert_eq!(c1[0][0], "a");

    exec_no_rows(&mut s, "SET @c = 'b'");
    let (_, c2) = run_text(&mut s, "EXECUTE p_cols USING @c").unwrap();
    assert_eq!(c2.len(), 1);
    assert_eq!(c2[0][0], "b");

    exec_no_rows(
        &mut s,
        "PREPARE p_tbls FROM 'SHOW TABLES WHERE Tables_in_test = ?'",
    );
    exec_no_rows(&mut s, "SET @t = 't2'");
    let (_, t_rows) = run_text(&mut s, "EXECUTE p_tbls USING @t").unwrap();
    assert_eq!(t_rows, texts(&[&["t2"]]));

    // 4. Text protocol: SHOW ... WHERE with subquery LIMIT ? parameter, repeated with different limits.
    exec_no_rows(
        &mut s,
        "PREPARE p_lim FROM 'SHOW TABLES WHERE Tables_in_test IN (SELECT ''t1'' UNION ALL SELECT ''t2'' ORDER BY 1 LIMIT ?)'",
    );
    exec_no_rows(&mut s, "SET @n = 1");
    let (_, lim1) = run_text(&mut s, "EXECUTE p_lim USING @n").unwrap();
    assert_eq!(lim1, texts(&[&["t1"]]));

    exec_no_rows(&mut s, "SET @n = 2");
    let (_, mut lim2) = run_text(&mut s, "EXECUTE p_lim USING @n").unwrap();
    lim2.sort();
    assert_eq!(lim2, texts(&[&["t1"], &["t2"]]));

    // 5. Binary protocol (COM_STMT_PREPARE + COM_STMT_EXECUTE): repeated executions with different params.
    let info_var = block_on(s.prepare_stmt("SHOW VARIABLES WHERE Variable_name = ?")).unwrap();
    assert_eq!(info_var.param_count, 1);
    assert_eq!(info_var.fields.len(), 2);
    assert_eq!(
        run_prepared_rows(
            &mut s,
            info_var.stmt_id,
            vec![new_string_datum("autocommit")]
        )
        .unwrap(),
        texts(&[&["autocommit", "ON"]])
    );
    assert_eq!(
        run_prepared_rows(
            &mut s,
            info_var.stmt_id,
            vec![new_string_datum("tidb_max_chunk_size")]
        )
        .unwrap(),
        texts(&[&["tidb_max_chunk_size", "1024"]])
    );

    let info_like = block_on(s.prepare_stmt("SHOW TABLES LIKE ?")).unwrap();
    assert_eq!(info_like.param_count, 1);
    assert_eq!(info_like.fields.len(), 1);
    assert_eq!(
        run_prepared_rows(&mut s, info_like.stmt_id, vec![new_string_datum("t1")]).unwrap(),
        texts(&[&["t1"]])
    );
    assert_eq!(
        run_prepared_rows(&mut s, info_like.stmt_id, vec![new_string_datum("t%")]).unwrap(),
        texts(&[&["t1"], &["t2"]])
    );

    let info_lim = block_on(s.prepare_stmt(
        "SHOW TABLES WHERE Tables_in_test IN (SELECT 't1' UNION ALL SELECT 't2' ORDER BY 1 LIMIT ?)",
    ))
    .unwrap();
    assert_eq!(info_lim.param_count, 1);
    assert_eq!(
        run_prepared_rows(&mut s, info_lim.stmt_id, vec![new_int_datum(1)]).unwrap(),
        texts(&[&["t1"]])
    );
    let mut bin_lim2 = run_prepared_rows(&mut s, info_lim.stmt_id, vec![new_int_datum(2)]).unwrap();
    bin_lim2.sort();
    assert_eq!(bin_lim2, texts(&[&["t1"], &["t2"]]));

    // 6. Transient sql_select_limit must NOT permanently mutate the prepared SHOW AST.
    let info_all_tbls = block_on(s.prepare_stmt("SHOW TABLES")).unwrap();
    exec_no_rows(&mut s, "SET sql_select_limit = 1");
    assert_eq!(
        run_prepared_rows(&mut s, info_all_tbls.stmt_id, vec![])
            .unwrap()
            .len(),
        1
    );
    exec_no_rows(&mut s, "SET sql_select_limit = DEFAULT");
    assert_eq!(
        run_prepared_rows(&mut s, info_all_tbls.stmt_id, vec![]).unwrap(),
        texts(&[&["t1"], &["t2"]])
    );

    // 7. Binary protocol: DESC <tbl> (`Stmt::Explain(Stmt::Show)`) and ADMIN SHOW DDL JOBS WHERE ... = ?.
    let info_desc = block_on(s.prepare_stmt("DESC t1")).unwrap();
    assert_eq!(info_desc.param_count, 0);
    assert_eq!(info_desc.fields.len(), 6);
    let desc_rows = run_prepared_rows(&mut s, info_desc.stmt_id, vec![]).unwrap();
    assert_eq!(
        desc_rows.iter().map(|r| r[0].as_str()).collect::<Vec<_>>(),
        vec!["a", "b"]
    );

    let info_admin = block_on(s.prepare_stmt("ADMIN SHOW DDL JOBS WHERE DB_NAME = ?")).unwrap();
    assert_eq!(info_admin.param_count, 1);
    assert!(!info_admin.fields.is_empty());
    // MockStore has no DDL jobs, so EXECUTE succeeds cleanly with 0 rows for both params.
    assert!(
        run_prepared_rows(&mut s, info_admin.stmt_id, vec![new_string_datum("test")])
            .unwrap()
            .is_empty()
    );
    assert!(
        run_prepared_rows(&mut s, info_admin.stmt_id, vec![new_string_datum("mysql")])
            .unwrap()
            .is_empty()
    );
}

#[test]
fn prepared_show_reflects_schema_changes_between_prepare_and_execute() {
    let store = MockStore::new(10);
    let t1_v1 = make_table(
        100,
        "t1",
        vec![int_col(1, "a", 0), varchar_col(2, "b", 1)],
        1,
    );
    let mut s = session(&store);
    s.set_domain_info_schema(build_is(10, vec![t1_v1]));
    s.core.sctx.vars.current_db = "test".to_owned();

    // Prepare both text and binary SHOW COLUMNS / DESC / SHOW TABLES / SHOW CREATE TABLE at v10.
    exec_no_rows(&mut s, "PREPARE p_cols FROM 'SHOW COLUMNS FROM t1'");
    exec_no_rows(&mut s, "PREPARE p_desc FROM 'DESC t1'");
    exec_no_rows(&mut s, "PREPARE p_tbls FROM 'SHOW TABLES'");
    let bin_cols = block_on(s.prepare_stmt("SHOW COLUMNS FROM t1")).unwrap();
    let bin_create = block_on(s.prepare_stmt("SHOW CREATE TABLE t1")).unwrap();

    let (_, before_cols) = run_text(&mut s, "EXECUTE p_cols").unwrap();
    assert_eq!(
        before_cols
            .iter()
            .map(|r| r[0].as_str())
            .collect::<Vec<_>>(),
        vec!["a", "b"]
    );
    let (_, before_tbls) = run_text(&mut s, "EXECUTE p_tbls").unwrap();
    assert_eq!(before_tbls, texts(&[&["t1"]]));

    // Advance InfoSchema to v11: add column `c` to `t1` and add a new table `t2`.
    let t1_v2 = make_table(
        100,
        "t1",
        vec![
            int_col(1, "a", 0),
            varchar_col(2, "b", 1),
            int_col(3, "c", 2),
        ],
        2,
    );
    let t2_v2 = make_table(101, "t2", vec![int_col(1, "id", 0)], 1);
    s.set_domain_info_schema(build_is(11, vec![t1_v2, t2_v2.clone()]));

    let (_, after_cols) = run_text(&mut s, "EXECUTE p_cols").unwrap();
    assert_eq!(
        after_cols.iter().map(|r| r[0].as_str()).collect::<Vec<_>>(),
        vec!["a", "b", "c"]
    );
    let (_, after_desc) = run_text(&mut s, "EXECUTE p_desc").unwrap();
    assert_eq!(
        after_desc.iter().map(|r| r[0].as_str()).collect::<Vec<_>>(),
        vec!["a", "b", "c"]
    );
    let (_, after_tbls) = run_text(&mut s, "EXECUTE p_tbls").unwrap();
    assert_eq!(after_tbls, texts(&[&["t1"], &["t2"]]));

    let bin_cols_rows = run_prepared_rows(&mut s, bin_cols.stmt_id, vec![]).unwrap();
    assert_eq!(
        bin_cols_rows
            .iter()
            .map(|r| r[0].as_str())
            .collect::<Vec<_>>(),
        vec!["a", "b", "c"]
    );
    let bin_create_rows = run_prepared_rows(&mut s, bin_create.stmt_id, vec![]).unwrap();
    assert_eq!(bin_create_rows.len(), 1);
    assert!(
        bin_create_rows[0][1].contains("`c` int(11)"),
        "SHOW CREATE TABLE must reflect added column `c`, got: {}",
        bin_create_rows[0][1]
    );

    // Advance InfoSchema to v12: drop `t1` (only `t2` remains).
    s.set_domain_info_schema(build_is(12, vec![t2_v2]));
    let drop_err = run_text(&mut s, "EXECUTE p_cols").unwrap_err();
    assert!(
        tidb_base::dbterror::plannererrors::ErrSchemaChanged.equal(&drop_err),
        "dropping table before EXECUTE of prepared SHOW COLUMNS must return ErrSchemaChanged, got: {drop_err:?}"
    );
    let (_, after_drop_tbls) = run_text(&mut s, "EXECUTE p_tbls").unwrap();
    assert_eq!(after_drop_tbls, texts(&[&["t2"]]));
}
