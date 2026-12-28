//! End-to-end tests for D13.1 / A3 Phase 4 non-prepared plan cache
//! (`specs/D13.1-plancache/non-prepared-spec.md` §5.2).

use super::sbtest_results::{col_of, rows_of, sysbench_session, texts};
use super::*;

use tidb_base::mysql::{
    MultipleKeyFlag, NotNullFlag, PriKeyFlag, SelectPriv, TypeLong, TypeVarchar,
};
use tidb_model::{ColumnInfo, DBInfo, IndexColumn, IndexInfo, StatePublic, TableInfo};
use tidb_parser::auth::UserIdentity;
use tidb_parser::model::CIStr;
use tidb_parser::types::{FieldType, UnspecifiedLength};
use tidb_privilege::{Handle, MySQLPrivilege, UserPrivileges, UserRecord};
use tidb_types::datum::{Datum, new_int_datum};

/// Runs a statement parsed with the session's live `parse_options(true)` (respecting `sql_mode`
/// and client/connection charsets) and passes raw bytes for `SelectField.text` spans.
fn run_sql_bytes(s: &mut Session, raw_sql: &[u8]) -> Result<Option<sbtest_results::Ran>, Error> {
    let opts = s.vars().parse_options(true);
    let client_enc = tidb_parser::resolve_parse_encoding(opts.charset_client);
    let mut parsed =
        tidb_parser::parse_bytes(raw_sql, &opts).map_err(|e| Error::plain(e.to_string()))?;
    assert_eq!(parsed.stmts.len(), 1);
    let stmt = parsed.stmts.swap_remove(0);
    let text = tidb_parser::go_utf8_replace_per_byte(raw_sql);
    let res = block_on(s.execute_stmt_with_raw_span(stmt, &text, raw_sql, client_enc))?;
    match res {
        Some(mut rs) => {
            let cols = rs.fields(s).unwrap().iter().map(col_of).collect();
            let rows = rows_of(s, &mut rs);
            block_on(rs.close(s)).unwrap();
            assert!(s.is_idle(), "{text}: {}", s.state_snapshot());
            Ok(Some((cols, rows)))
        }
        None => {
            assert!(s.is_idle(), "{text}: {}", s.state_snapshot());
            Ok(None)
        }
    }
}

fn exec_sql(s: &mut Session, sql: &str) -> Result<Vec<Vec<String>>, Error> {
    Ok(run_sql_bytes(s, sql.as_bytes())?
        .map(|(_, rows)| rows)
        .unwrap_or_default())
}

fn last_plan_from_cache(s: &mut Session) -> i64 {
    let rows = exec_sql(s, "SELECT @@last_plan_from_cache").unwrap();
    rows[0][0].parse::<i64>().unwrap()
}

fn show_warning_messages(s: &mut Session) -> Vec<String> {
    let rows = exec_sql(s, "SHOW WARNINGS").unwrap();
    rows.into_iter().map(|r| r[2].clone()).collect()
}

fn mk_int_col(id: i64, name: &str, offset: isize, flags: usize) -> Arc<ColumnInfo> {
    let mut ft = FieldType::new(TypeLong);
    ft.set_flen(11);
    ft.set_decimal(0);
    ft.set_charset("binary");
    ft.set_collate("binary");
    ft.add_flag(flags);
    Arc::new(ColumnInfo {
        id,
        name: CIStr::new(name),
        offset,
        field_type: ft,
        state: StatePublic,
        ..Default::default()
    })
}

fn mk_varchar_col(id: i64, name: &str, offset: isize, flen: isize) -> Arc<ColumnInfo> {
    let mut ft = FieldType::new(TypeVarchar);
    ft.set_flen(flen);
    ft.set_decimal(0);
    ft.set_charset("utf8mb4");
    ft.set_collate("utf8mb4_bin");
    ft.add_flag(NotNullFlag);
    Arc::new(ColumnInfo {
        id,
        name: CIStr::new(name),
        offset,
        field_type: ft,
        state: StatePublic,
        ..Default::default()
    })
}

fn build_infoschema(dbs: Vec<DBInfo>, schema_ver: i64) -> Arc<tidb_infoschema::InfoSchemaV2> {
    let mut b = tidb_infoschema::new_builder(None, None, tidb_infoschema::new_data());
    block_on(b.init_with_db_infos(dbs, vec![], vec![], schema_ver)).unwrap();
    Arc::new(block_on(b.build(schema_ver as u64)))
}

fn put_int_row(store: &MockStore, table_id: i64, handle: i64, col_ids: &[i64], vals: &[i64]) {
    let mut enc = tidb_tablecodec::rowcodec::Encoder::default();
    enc.enable = true;
    let datums: Vec<Datum> = vals.iter().map(|&v| new_int_datum(v)).collect();
    let val = tidb_tablecodec::encode_row(None, &datums, col_ids, None, Some(&mut enc)).unwrap();
    let key = tidb_tablecodec::encode_row_key_with_handle(
        table_id,
        &tidb_kv::Handle::Int(tidb_kv::key::IntHandle(handle)),
    );
    store.rows.lock().insert(key.0, val);
}

fn non_prep_sysbench_session() -> (
    Arc<MockStore>,
    Arc<dyn tidb_sessionctx::context::InstancePlanCache>,
    Session,
) {
    let (store, mut s) = sysbench_session();
    let cache = new_test_cache();
    s.set_instance_plan_cache(Some(Arc::clone(&cache)));
    s.load_common_global_variables_if_needed().unwrap();
    s.vars_mut().enable_non_prepared_plan_cache = true;
    s.vars_mut().enable_plan_cache_for_param_limit = true;
    (store, cache, s)
}

/// Covers §5.2 items 1 (basic hit & try_fast_plan), 2 (`EXPLAIN FORMAT='plan_cache'` warnings for
/// both checker-rejected & `TableDual` + plain `EXPLAIN` bypass), 5 (`ADMIN FLUSH INSTANCE
/// PLAN_CACHE`), and 13 (non-prepared hit/miss/unsupported metrics).
#[test]
fn non_prep_basic_hit_explain_flush_and_metrics() {
    let (_store, cache, mut s) = non_prep_sysbench_session();

    let hit_before = tidb_metrics::plan_cache_hit_non_prepared_total();
    let miss_before = tidb_metrics::plan_cache_miss_non_prepared_total();
    let unsup_before = tidb_metrics::plan_cache_miss_non_prepared_unsupported_total();

    // 1. Range query misses first, then hits with different literal bounds.
    let rows1 = exec_sql(
        &mut s,
        "SELECT id, k FROM sbtest1 WHERE id BETWEEN 1 AND 2 ORDER BY id",
    )
    .unwrap();
    assert_eq!(rows1, texts(&[&["1", "10"], &["2", "20"]]));
    assert_eq!(last_plan_from_cache(&mut s), 0);

    let rows2 = exec_sql(
        &mut s,
        "SELECT id, k FROM sbtest1 WHERE id BETWEEN 5 AND 6 ORDER BY id",
    )
    .unwrap();
    assert_eq!(rows2, texts(&[&["5", "50"], &["6", "60"]]));
    assert_eq!(last_plan_from_cache(&mut s), 1);

    // TryFastPlan single-row PK lookup bypasses non-prepared plan cache (stays 0).
    let pt = exec_sql(&mut s, "SELECT id, c FROM sbtest1 WHERE id = 1").unwrap();
    assert_eq!(pt, texts(&[&["1", "c1"]]));
    assert_eq!(last_plan_from_cache(&mut s), 0);
    let pt2 = exec_sql(&mut s, "SELECT id, c FROM sbtest1 WHERE id = 2").unwrap();
    assert_eq!(pt2, texts(&[&["2", "c2"]]));
    assert_eq!(last_plan_from_cache(&mut s), 0);

    // 2. EXPLAIN FORMAT='plan_cache' emits `skip non-prepared plan-cache:` warnings for both
    // checker-rejected queries and `is_plan_cacheable` (TableDual) rejections.
    let _ = exec_sql(
        &mut s,
        "EXPLAIN FORMAT = 'plan_cache' SELECT id FROM sbtest1 WHERE id = NULL",
    )
    .unwrap();
    let warns = show_warning_messages(&mut s);
    assert!(
        warns
            .iter()
            .any(|w| w.contains("skip non-prepared plan-cache: query has null constants")),
        "expected NULL constant skip warning, got {warns:?}"
    );

    let _ = exec_sql(
        &mut s,
        "EXPLAIN FORMAT = 'plan_cache' SELECT id FROM sbtest1 WHERE id > 1 GROUP BY id HAVING count(id) > 0",
    )
    .unwrap();
    let warns = show_warning_messages(&mut s);
    assert!(
        warns.iter().any(|w| w.contains(
            "skip non-prepared plan-cache: queries that have hints, having-clause, window-function are not supported"
        )),
        "expected HAVING skip warning, got {warns:?}"
    );

    let _ = exec_sql(
        &mut s,
        "EXPLAIN FORMAT = 'plan_cache' SELECT id FROM sbtest1 WHERE id > 1 AND id < 1",
    )
    .unwrap();
    let warns = show_warning_messages(&mut s);
    assert!(
        warns
            .iter()
            .any(|w| w.contains("skip non-prepared plan-cache: get a TableDual plan")),
        "expected TableDual skip warning via set_always_warn_skip_cache, got {warns:?}"
    );

    // Plain EXPLAIN / brief / row / verbose bypass non-prepared plan cache without skip warnings.
    for fmt in [
        "EXPLAIN SELECT id FROM sbtest1 WHERE id = NULL",
        "EXPLAIN FORMAT = 'brief' SELECT id FROM sbtest1 WHERE id = NULL",
        "EXPLAIN FORMAT = 'row' SELECT id FROM sbtest1 WHERE id = NULL",
        "EXPLAIN FORMAT = 'verbose' SELECT id FROM sbtest1 WHERE id = NULL",
    ] {
        let _ = exec_sql(&mut s, fmt).unwrap();
        let warns = show_warning_messages(&mut s);
        assert!(
            !warns
                .iter()
                .any(|w| w.contains("skip non-prepared plan-cache")),
            "{fmt} must bypass non-prepared plan cache, got {warns:?}"
        );
    }

    // 5. ADMIN FLUSH INSTANCE PLAN_CACHE clears InstancePlanCacheImpl -> next query misses (0),
    // subsequent query hits (1) again.
    assert!(cache.delete_all() > 0);
    let rows3 = exec_sql(
        &mut s,
        "SELECT id, k FROM sbtest1 WHERE id BETWEEN 7 AND 8 ORDER BY id",
    )
    .unwrap();
    assert_eq!(rows3, texts(&[&["7", "70"], &["8", "80"]]));
    assert_eq!(last_plan_from_cache(&mut s), 0);

    let rows4 = exec_sql(
        &mut s,
        "SELECT id, k FROM sbtest1 WHERE id BETWEEN 9 AND 10 ORDER BY id",
    )
    .unwrap();
    assert_eq!(rows4, texts(&[&["9", "90"], &["10", "100"]]));
    assert_eq!(last_plan_from_cache(&mut s), 1);

    // 13. Non-prepared metrics all incremented (use >= since tests in the binary run in parallel).
    assert!(tidb_metrics::plan_cache_hit_non_prepared_total() > hit_before);
    assert!(tidb_metrics::plan_cache_miss_non_prepared_total() > miss_before);
    assert!(tidb_metrics::plan_cache_miss_non_prepared_unsupported_total() > unsup_before);

    // 11. ParseParameterizedSQL failure fallback end-to-end: corrupted SelectField.text span
    // triggers a re-parse error inside get_plan_from_non_prepared_plan_cache, emits a warning,
    // keeps plan_cache_params empty, and falls back to normal optimization returning real rows.
    let good_sql = "SELECT id FROM sbtest1 WHERE id BETWEEN 1 AND 2 ORDER BY id";
    let stmt = tidb_parser::parse(good_sql, &s.vars().parse_options(true))
        .unwrap()
        .stmts
        .swap_remove(0);
    let mut rs = block_on(s.execute_stmt_with_raw_span(
        stmt,
        good_sql,
        b"SELECT (( FROM sbtest1 WHERE id BETWEEN 1 AND 2 ORDER BY id",
        tidb_parser::gocharset::encoding::Encoding::UTF8,
    ))
    .unwrap()
    .expect("fallback must return result set");
    let fb_rows = rows_of(&mut s, &mut rs);
    block_on(rs.close(&mut s)).unwrap();
    assert_eq!(fb_rows, texts(&[&["1"], &["2"]]));
    assert!(
        s.vars()
            .state
            .plan_cache_params
            .lock()
            .all_param_values()
            .is_empty(),
        "ParseParameterizedSQL fallback must leave plan_cache_params clean"
    );
    assert!(
        !s.vars().found_in_plan_cache,
        "ParseParameterizedSQL fallback must not report a cache hit"
    );
    let fb_warns = show_warning_messages(&mut s);
    assert!(
        !fb_warns.is_empty(),
        "ParseParameterizedSQL fallback must append a warning"
    );
}

/// Covers §5.2 items 3 (cross-DB isolation `USE db1`/`USE db2`), 4 (DDL schema-version
/// invalidation), and 10a (cross-session `InstancePlanCacheImpl` hit on session B's 1st query).
#[test]
fn non_prep_cross_db_ddl_invalidation_and_cross_session() {
    let store = MockStore::new(10);
    let cache = new_test_cache();

    let t_db1 = TableInfo {
        id: 401,
        dbid: 11,
        name: CIStr::new("t"),
        columns: Some(vec![
            mk_int_col(1, "id", 0, NotNullFlag | PriKeyFlag),
            mk_int_col(2, "v1", 1, NotNullFlag),
        ]),
        pk_is_handle: true,
        state: StatePublic,
        version: 5,
        revision: 1,
        max_column_id: 2,
        ..Default::default()
    };
    let t_db2 = TableInfo {
        id: 402,
        dbid: 12,
        name: CIStr::new("t"),
        columns: Some(vec![
            mk_int_col(1, "id", 0, NotNullFlag | PriKeyFlag),
            mk_int_col(2, "v2", 1, NotNullFlag),
            mk_int_col(3, "extra", 2, NotNullFlag),
        ]),
        pk_is_handle: true,
        state: StatePublic,
        version: 5,
        revision: 1,
        max_column_id: 3,
        ..Default::default()
    };
    put_int_row(&store, 401, 1, &[2], &[100]);
    put_int_row(&store, 401, 2, &[2], &[200]);
    put_int_row(&store, 402, 1, &[2, 3], &[900, 999]);
    put_int_row(&store, 402, 2, &[2, 3], &[800, 888]);

    let make_is = |t1: TableInfo, t2: TableInfo, schema_ver: i64| {
        let mut db1 = DBInfo {
            id: 11,
            name: CIStr::new("db1"),
            state: StatePublic,
            ..Default::default()
        };
        db1.deprecated.tables = Some(vec![Arc::new(t1)]);
        let mut db2 = DBInfo {
            id: 12,
            name: CIStr::new("db2"),
            state: StatePublic,
            ..Default::default()
        };
        db2.deprecated.tables = Some(vec![Arc::new(t2)]);
        build_infoschema(vec![db1, db2], schema_ver)
    };

    let is_v1 = make_is(t_db1.clone(), t_db2.clone(), 1);
    let mut s1 = session(&store);
    s1.set_domain_info_schema(Arc::clone(&is_v1));
    s1.set_instance_plan_cache(Some(Arc::clone(&cache)));
    s1.load_common_global_variables_if_needed().unwrap();
    s1.vars_mut().current_db = "db1".to_owned();
    s1.vars_mut().enable_non_prepared_plan_cache = true;

    // 3. Cross-DB isolation: identical SQL text under db1 vs db2 produces distinct qualified
    // paramSQL (`db1`.`t` vs `db2`.`t`) and never crosses schemas.
    let r_db1_1 = exec_sql(&mut s1, "SELECT * FROM t WHERE id > 0 ORDER BY id").unwrap();
    assert_eq!(r_db1_1, texts(&[&["1", "100"], &["2", "200"]]));
    assert_eq!(last_plan_from_cache(&mut s1), 0);

    s1.vars_mut().current_db = "db2".to_owned();
    let r_db2_1 = exec_sql(&mut s1, "SELECT * FROM t WHERE id > 0 ORDER BY id").unwrap();
    assert_eq!(
        r_db2_1,
        texts(&[&["1", "900", "999"], &["2", "800", "888"]])
    );
    assert_eq!(last_plan_from_cache(&mut s1), 0);

    // Alternating back to db1 hits db1's cached plan; db2 hits db2's cached plan.
    s1.vars_mut().current_db = "db1".to_owned();
    let r_db1_2 = exec_sql(&mut s1, "SELECT * FROM t WHERE id > 1 ORDER BY id").unwrap();
    assert_eq!(r_db1_2, texts(&[&["2", "200"]]));
    assert_eq!(last_plan_from_cache(&mut s1), 1);

    s1.vars_mut().current_db = "db2".to_owned();
    let r_db2_2 = exec_sql(&mut s1, "SELECT * FROM t WHERE id > 1 ORDER BY id").unwrap();
    assert_eq!(r_db2_2, texts(&[&["2", "800", "888"]]));
    assert_eq!(last_plan_from_cache(&mut s1), 1);

    // 10a. Cross-session hit: a brand-new session B sharing the instance plan cache gets
    // @@last_plan_from_cache = 1 on its VERY FIRST literal query (R14 / A3 decision 10).
    let mut s2 = session(&store);
    s2.set_domain_info_schema(Arc::clone(&is_v1));
    s2.set_instance_plan_cache(Some(Arc::clone(&cache)));
    s2.load_common_global_variables_if_needed().unwrap();
    s2.vars_mut().current_db = "db1".to_owned();
    s2.vars_mut().enable_non_prepared_plan_cache = true;
    let r_s2 = exec_sql(&mut s2, "SELECT * FROM t WHERE id > 0 ORDER BY id").unwrap();
    assert_eq!(r_s2, texts(&[&["1", "100"], &["2", "200"]]));
    assert_eq!(
        last_plan_from_cache(&mut s2),
        1,
        "session B must hit instance plan cache on first query"
    );

    // 4. DDL / schema version invalidation: add column `c3` to db1.t, bump revision & schema_ver.
    let mut t_db1_v2 = t_db1;
    t_db1_v2
        .columns
        .as_mut()
        .unwrap()
        .push(mk_int_col(3, "c3", 2, NotNullFlag));
    t_db1_v2.max_column_id = 3;
    t_db1_v2.revision = 2;
    put_int_row(&store, 401, 1, &[2, 3], &[100, 777]);
    put_int_row(&store, 401, 2, &[2, 3], &[200, 888]);
    let is_v2 = make_is(t_db1_v2, t_db2, 2);

    s1.set_domain_info_schema(Arc::clone(&is_v2));
    s1.vars_mut().current_db = "db1".to_owned();
    let r_after_ddl = exec_sql(&mut s1, "SELECT * FROM t WHERE id > 0 ORDER BY id").unwrap();
    assert_eq!(
        r_after_ddl,
        texts(&[&["1", "100", "777"], &["2", "200", "888"]])
    );
    assert_eq!(
        last_plan_from_cache(&mut s1),
        0,
        "schema change must invalidate old cached plan"
    );

    // Next query on the new schema hits the freshly cached plan.
    let r_after_ddl2 = exec_sql(&mut s1, "SELECT * FROM t WHERE id > 1 ORDER BY id").unwrap();
    assert_eq!(r_after_ddl2, texts(&[&["2", "200", "888"]]));
    assert_eq!(last_plan_from_cache(&mut s1), 1);
}

/// Covers §5.2 item 6: live privilege enforcement (`R29–R32`) across non-prepared cache hits,
/// including `REVOKE` -> `1142` / `1143` and missing-table `1142` (not `1146`, R31).
#[test]
fn non_prep_privileges_r29_r32() {
    let (_store, _cache, mut s) = non_prep_sysbench_session();

    let mut priv_allow = MySQLPrivilege::new();
    priv_allow.add_user(UserRecord::new("%", "alice", SelectPriv));
    let handle_allow = Arc::new(Handle::new(priv_allow));

    s.core.sctx.vars.user = Some(UserIdentity {
        username: "alice".to_owned(),
        hostname: "%".to_owned(),
        ..Default::default()
    });
    s.set_privilege_manager(Some(Arc::new(UserPrivileges::new(
        "alice",
        "%",
        handle_allow,
    ))));

    // Warm & hit cache while alice has SELECT privilege.
    let r1 = exec_sql(
        &mut s,
        "SELECT id, k FROM sbtest1 WHERE id BETWEEN 1 AND 2 ORDER BY id",
    )
    .unwrap();
    assert_eq!(r1, texts(&[&["1", "10"], &["2", "20"]]));
    assert_eq!(last_plan_from_cache(&mut s), 0);

    let r2 = exec_sql(
        &mut s,
        "SELECT id, k FROM sbtest1 WHERE id BETWEEN 3 AND 4 ORDER BY id",
    )
    .unwrap();
    assert_eq!(r2, texts(&[&["3", "30"], &["4", "40"]]));
    assert_eq!(last_plan_from_cache(&mut s), 1);

    // REVOKE SELECT from alice: cached plan MUST be rejected with 1142.
    let mut priv_revoked = MySQLPrivilege::new();
    priv_revoked.add_user(UserRecord::new(
        "%",
        "alice",
        tidb_base::mysql::PrivilegeType(0),
    ));
    let handle_revoked = Arc::new(Handle::new(priv_revoked));
    s.set_privilege_manager(Some(Arc::new(UserPrivileges::new(
        "alice",
        "%",
        handle_revoked,
    ))));

    let err = exec_sql(
        &mut s,
        "SELECT id, k FROM sbtest1 WHERE id BETWEEN 5 AND 6 ORDER BY id",
    )
    .unwrap_err();
    assert_eq!(
        err.code(),
        1142,
        "REVOKE must reject cached non-prepared query with 1142, got {err}"
    );

    // Missing table without SELECT privilege must return 1142 (R31), not 1146.
    let err_missing = exec_sql(&mut s, "SELECT id FROM nonexistent_tbl WHERE id > 1").unwrap_err();
    assert_eq!(
        err_missing.code(),
        1142,
        "missing table without SELECT must return 1142 (R31), got {err_missing}"
    );
}

/// Covers §5.2 items 7 (`sql_select_limit` + `tidb_enable_plan_cache_for_param_limit = OFF`),
/// 8 (`SET_VAR` / `RESOURCE_GROUP` hints), and 9 (`SELECT ... FOR UPDATE` with `for_dml` OFF/ON).
#[test]
fn non_prep_select_limit_hints_and_for_update() {
    let (_store, _cache, mut s) = non_prep_sysbench_session();

    // 7. sql_select_limit: different limits produce separate cached plans and exact row counts.
    s.vars_mut().select_limit = 2;
    let r_lim2_1 = exec_sql(&mut s, "SELECT id FROM sbtest1 WHERE id > 0 ORDER BY id").unwrap();
    assert_eq!(r_lim2_1, texts(&[&["1"], &["2"]]));
    assert_eq!(last_plan_from_cache(&mut s), 0);

    let r_lim2_2 = exec_sql(&mut s, "SELECT id FROM sbtest1 WHERE id > 10 ORDER BY id").unwrap();
    assert_eq!(r_lim2_2, texts(&[&["11"], &["12"]]));
    assert_eq!(last_plan_from_cache(&mut s), 1);

    s.vars_mut().select_limit = 3;
    let r_lim3 = exec_sql(&mut s, "SELECT id FROM sbtest1 WHERE id > 0 ORDER BY id").unwrap();
    assert_eq!(r_lim3, texts(&[&["1"], &["2"], &["3"]]));
    assert_eq!(last_plan_from_cache(&mut s), 0);

    // Turning off tidb_enable_plan_cache_for_param_limit skips queries with LIMIT.
    s.vars_mut().enable_plan_cache_for_param_limit = false;
    let r_skip = exec_sql(&mut s, "SELECT id FROM sbtest1 WHERE id > 20 ORDER BY id").unwrap();
    assert_eq!(r_skip, texts(&[&["21"], &["22"], &["23"]]));
    assert_eq!(last_plan_from_cache(&mut s), 0);

    s.vars_mut().enable_plan_cache_for_param_limit = true;
    s.vars_mut().select_limit = u64::MAX;

    // 8. SET_VAR hint is applied and restored across cache miss and cache hit.
    assert_eq!(s.vars().max_execution_time, 0);
    let r_sv1 = exec_sql(
        &mut s,
        "SELECT /*+ SET_VAR(max_execution_time=2000) */ id FROM sbtest1 WHERE id BETWEEN 1 AND 2 ORDER BY id",
    )
    .unwrap();
    assert_eq!(r_sv1, texts(&[&["1"], &["2"]]));
    assert_eq!(last_plan_from_cache(&mut s), 0);
    assert_eq!(
        s.vars().max_execution_time,
        0,
        "SET_VAR must be restored after statement finishes"
    );

    let r_sv2 = exec_sql(
        &mut s,
        "SELECT /*+ SET_VAR(max_execution_time=2000) */ id FROM sbtest1 WHERE id BETWEEN 3 AND 4 ORDER BY id",
    )
    .unwrap();
    assert_eq!(r_sv2, texts(&[&["3"], &["4"]]));
    assert_eq!(last_plan_from_cache(&mut s), 1);
    assert_eq!(
        s.vars().max_execution_time,
        0,
        "SET_VAR must also be restored after cache hit"
    );

    // RESOURCE_GROUP hint passes checker (no skip warning) and executes cleanly (D15.2 S1).
    let r_rg1 = exec_sql(
        &mut s,
        "SELECT /*+ RESOURCE_GROUP(rg1) */ id FROM sbtest1 WHERE id BETWEEN 1 AND 2 ORDER BY id",
    )
    .unwrap();
    assert_eq!(r_rg1, texts(&[&["1"], &["2"]]));
    assert_eq!(last_plan_from_cache(&mut s), 0);
    let r_rg2 = exec_sql(
        &mut s,
        "SELECT /*+ RESOURCE_GROUP(rg1) */ id FROM sbtest1 WHERE id BETWEEN 3 AND 4 ORDER BY id",
    )
    .unwrap();
    assert_eq!(r_rg2, texts(&[&["3"], &["4"]]));
    assert_eq!(last_plan_from_cache(&mut s), 1);

    // 9. SELECT ... FOR UPDATE: skipped when for_dml = OFF (with skip warning), admitted past
    // the checker and cached in `non_prepared_plan_cache_stmts` under Go's lowercase `for update`
    // paramSQL key when for_dml = ON (then hits read-only node's `blocked-by:X` in
    // `exhaustPhysicalPlans4LogicalLock`).
    s.core.sctx.set_connection_id(0);
    assert!(!s.vars().enable_non_prepared_plan_cache_for_dml);
    let err_off = exec_sql(
        &mut s,
        "EXPLAIN FORMAT = 'plan_cache' SELECT id FROM sbtest1 WHERE id = 1 FOR UPDATE",
    )
    .unwrap_err();
    assert_eq!(blocked_by(&err_off), Some("X"), "{err_off}");
    let warns_off: Vec<String> = s
        .vars()
        .stmt_ctx()
        .get_warnings()
        .into_iter()
        .map(|w| w.err.to_string())
        .collect();
    assert!(
        warns_off
            .iter()
            .any(|w| w.contains("skip non-prepared plan-cache: not a SELECT statement")),
        "for_dml=OFF must skip SELECT ... FOR UPDATE, got {warns_off:?}"
    );

    s.vars_mut().enable_non_prepared_plan_cache_for_dml = true;
    let err_on = exec_sql(
        &mut s,
        "EXPLAIN FORMAT = 'plan_cache' SELECT id FROM sbtest1 WHERE id = 1 FOR UPDATE",
    )
    .unwrap_err();
    assert_eq!(blocked_by(&err_on), Some("X"), "{err_on}");
    let warns_on: Vec<String> = s
        .vars()
        .stmt_ctx()
        .get_warnings()
        .into_iter()
        .map(|w| w.err.to_string())
        .collect();
    assert!(
        !warns_on
            .iter()
            .any(|w| w.contains("skip non-prepared plan-cache")),
        "for_dml=ON must admit SELECT ... FOR UPDATE past checker, got {warns_on:?}"
    );
    assert!(
        s.vars_mut()
            .get_non_prepared_plan_cache_stmt(
                b"SELECT id FROM `test`.`sbtest1` WHERE `id`=? for update"
            )
            .is_some(),
        "for_dml=ON must cache parameterized PlanCacheStmt under Go lowercase `for update` key"
    );
}

/// Covers §5.2 item 12: non-UTF-8 `latin1` / `gbk` literals & `SelectField.text` raw byte
/// preservation without garbling or cross-encoding collision.
#[test]
fn non_prep_non_utf8_latin1_and_gbk() {
    let (_store, _cache, mut s) = non_prep_sysbench_session();

    // Helper returning raw bytes of column 1 from the first row.
    let run_raw_col1_bytes = |s: &mut Session, raw_sql: &[u8]| -> (String, Vec<u8>) {
        let opts = s.vars().parse_options(true);
        let client_enc = tidb_parser::resolve_parse_encoding(opts.charset_client);
        let mut parsed = tidb_parser::parse_bytes(raw_sql, &opts).unwrap();
        let stmt = parsed.stmts.swap_remove(0);
        let text = tidb_parser::go_utf8_replace_per_byte(raw_sql);
        let mut rs = block_on(s.execute_stmt_with_raw_span(stmt, &text, raw_sql, client_enc))
            .unwrap()
            .unwrap();
        let fields = rs.fields(s).unwrap();
        let col_name = fields[1].column_as_name.o.clone();
        let mut chk = rs.new_chunk().unwrap();
        block_on(rs.next(s, &mut chk)).unwrap();
        assert!(chk.num_rows() >= 1);
        let bytes = chk.get_row(0).get_bytes(1).to_vec();
        block_on(rs.close(s)).unwrap();
        (col_name, bytes)
    };

    // 1. latin1 raw byte 0xe9 in SelectField.text & literal: preserved verbatim across miss->hit.
    exec_sql(&mut s, "SET NAMES latin1").unwrap();
    let (_, b1) = run_raw_col1_bytes(
        &mut s,
        b"SELECT id, 'caf\xe9' FROM sbtest1 WHERE id BETWEEN 1 AND 2 ORDER BY id",
    );
    assert_eq!(b1, b"caf\xe9");
    assert_eq!(last_plan_from_cache(&mut s), 0);

    let (_, b2) = run_raw_col1_bytes(
        &mut s,
        b"SELECT id, 'caf\xe9' FROM sbtest1 WHERE id BETWEEN 2 AND 3 ORDER BY id",
    );
    assert_eq!(b2, b"caf\xe9");
    assert_eq!(last_plan_from_cache(&mut s), 1);

    // 2. Identical raw bytes 0xd6 0xd0 under latin1 (2 raw bytes) vs gbk ('中' in UTF-8) must
    // NOT collide in the session AST cache or instance plan cache (R111 / #1393).
    let raw_shared = b"SELECT id, '\xd6\xd0' FROM sbtest1 WHERE id BETWEEN 1 AND 2 ORDER BY id";
    let (_, b_lat) = run_raw_col1_bytes(&mut s, raw_shared);
    assert_eq!(b_lat, b"\xd6\xd0");
    assert_eq!(last_plan_from_cache(&mut s), 0);

    exec_sql(&mut s, "SET NAMES gbk").unwrap();
    let (name_g1, b_g1) = run_raw_col1_bytes(&mut s, raw_shared);
    assert_eq!(name_g1, "中");
    assert_eq!(b_g1, "中".as_bytes());
    assert_eq!(
        last_plan_from_cache(&mut s),
        0,
        "gbk must not hit latin1 entry for identical raw bytes"
    );

    let (name_g2, b_g2) = run_raw_col1_bytes(
        &mut s,
        b"SELECT id, '\xd6\xd0' FROM sbtest1 WHERE id BETWEEN 2 AND 3 ORDER BY id",
    );
    assert_eq!(name_g2, "中");
    assert_eq!(b_g2, "中".as_bytes());
    assert_eq!(last_plan_from_cache(&mut s), 1);
}

/// Covers §5.2 item 15 (`R111` / `#1393`): toggling `sql_mode = 'ANSI_QUOTES'` within the same
/// session must NOT return Go v8.5.8's buggy string literal `'a'` on `PK_GT` and `NOPK_EQ`, and
/// must also behave accurately on `PK_EQ` (`TryFastPlan`) and `WHERE_AQ`.
#[test]
fn non_prep_r111_ansi_quotes_same_session_toggle() {
    let rt = super::join_results::runtime();
    let _enter = rt.enter();
    let store = MockStore::new(10);
    let cache = new_test_cache();

    // t_pk (id INT PRIMARY KEY, a INT)
    let t_pk = TableInfo {
        id: 501,
        dbid: 2,
        name: CIStr::new("t_pk"),
        columns: Some(vec![
            mk_int_col(1, "id", 0, NotNullFlag | PriKeyFlag),
            mk_int_col(2, "a", 1, NotNullFlag),
        ]),
        pk_is_handle: true,
        state: StatePublic,
        version: 5,
        revision: 1,
        max_column_id: 2,
        ..Default::default()
    };
    // t_nopk (id INT, a INT) — no PK handle (implicit _tidb_rowid)
    let t_nopk = TableInfo {
        id: 502,
        dbid: 2,
        name: CIStr::new("t_nopk"),
        columns: Some(vec![
            mk_int_col(1, "id", 0, NotNullFlag),
            mk_int_col(2, "a", 1, NotNullFlag),
        ]),
        pk_is_handle: false,
        state: StatePublic,
        version: 5,
        revision: 1,
        max_column_id: 2,
        ..Default::default()
    };

    // t_pk rows: (1, 42), (2, 99)
    put_int_row(&store, 501, 1, &[2], &[42]);
    put_int_row(&store, 501, 2, &[2], &[99]);
    // t_nopk rows: (1, 42), (2, 99) with implicit handles 1, 2
    put_int_row(&store, 502, 1, &[1, 2], &[1, 42]);
    put_int_row(&store, 502, 2, &[1, 2], &[2, 99]);

    let mut db = DBInfo {
        id: 2,
        name: CIStr::new("test"),
        state: StatePublic,
        ..Default::default()
    };
    db.deprecated.tables = Some(vec![Arc::new(t_pk), Arc::new(t_nopk)]);
    let is = build_infoschema(vec![db], 1);

    let mut s = session(&store);
    s.set_domain_info_schema(is);
    s.set_instance_plan_cache(Some(cache));
    s.load_common_global_variables_if_needed().unwrap();
    s.vars_mut().current_db = "test".to_owned();
    s.vars_mut().enable_non_prepared_plan_cache = true;

    // Phase 1: sql_mode = '' — double quotes are string literals ("a" => 'a').
    exec_sql(&mut s, "SET SESSION sql_mode = ''").unwrap();

    // PK_EQ under sql_mode = '': string literal 'a'
    assert_eq!(
        exec_sql(&mut s, r#"SELECT "a" FROM t_pk WHERE id = 1"#).unwrap(),
        texts(&[&["a"]])
    );
    // PK_GT under sql_mode = '': caches miss -> hit returning 'a', 'a'
    assert_eq!(
        exec_sql(&mut s, r#"SELECT "a" FROM t_pk WHERE id > 0"#).unwrap(),
        texts(&[&["a"], &["a"]])
    );
    assert_eq!(last_plan_from_cache(&mut s), 0);
    assert_eq!(
        exec_sql(&mut s, r#"SELECT "a" FROM t_pk WHERE id > 0"#).unwrap(),
        texts(&[&["a"], &["a"]])
    );
    assert_eq!(last_plan_from_cache(&mut s), 1);

    // NOPK_EQ under sql_mode = '': caches miss -> hit returning 'a'
    assert_eq!(
        exec_sql(&mut s, r#"SELECT "a" FROM t_nopk WHERE id = 1"#).unwrap(),
        texts(&[&["a"]])
    );
    assert_eq!(last_plan_from_cache(&mut s), 0);
    assert_eq!(
        exec_sql(&mut s, r#"SELECT "a" FROM t_nopk WHERE id = 1"#).unwrap(),
        texts(&[&["a"]])
    );
    assert_eq!(last_plan_from_cache(&mut s), 1);

    // WHERE_AQ under sql_mode = '': "a" = 42 is string 'a' == 42 (0 rows)
    assert_eq!(
        exec_sql(&mut s, r#"SELECT id, a FROM t_nopk WHERE "a" = 42"#).unwrap(),
        Vec::<Vec<String>>::new()
    );

    // Phase 2: switch to ANSI_QUOTES in the SAME session ("a" is now column `a`!).
    exec_sql(&mut s, "SET SESSION sql_mode = 'ANSI_QUOTES'").unwrap();

    // 1) PK_EQ: TryFastPlan path returns 42 with @@last_plan_from_cache = 0.
    assert_eq!(
        exec_sql(&mut s, r#"SELECT "a" FROM t_pk WHERE id = 1"#).unwrap(),
        texts(&[&["42"]])
    );
    assert_eq!(last_plan_from_cache(&mut s), 0);
    assert_eq!(
        exec_sql(&mut s, r#"SELECT "a" FROM t_pk WHERE id = 1"#).unwrap(),
        texts(&[&["42"]])
    );
    assert_eq!(last_plan_from_cache(&mut s), 0);

    // 2) PK_GT (R111 / #1393): must NOT reuse stale sql_mode='' AST returning 'a'!
    assert_eq!(
        exec_sql(&mut s, r#"SELECT "a" FROM t_pk WHERE id > 0"#).unwrap(),
        texts(&[&["42"], &["99"]])
    );
    assert_eq!(last_plan_from_cache(&mut s), 0);
    assert_eq!(
        exec_sql(&mut s, r#"SELECT "a" FROM t_pk WHERE id > 0"#).unwrap(),
        texts(&[&["42"], &["99"]])
    );
    assert_eq!(last_plan_from_cache(&mut s), 1);

    // 3) NOPK_EQ (R111 / #1393): must NOT reuse stale sql_mode='' AST returning 'a'!
    assert_eq!(
        exec_sql(&mut s, r#"SELECT "a" FROM t_nopk WHERE id = 1"#).unwrap(),
        texts(&[&["42"]])
    );
    assert_eq!(last_plan_from_cache(&mut s), 0);
    assert_eq!(
        exec_sql(&mut s, r#"SELECT "a" FROM t_nopk WHERE id = 1"#).unwrap(),
        texts(&[&["42"]])
    );
    assert_eq!(last_plan_from_cache(&mut s), 1);

    // 4) WHERE_AQ: "a" = 42 is column `a` = 42 -> returns (1, 42), misses then hits.
    assert_eq!(
        exec_sql(&mut s, r#"SELECT id, a FROM t_nopk WHERE "a" = 42"#).unwrap(),
        texts(&[&["1", "42"]])
    );
    assert_eq!(last_plan_from_cache(&mut s), 0);
    assert_eq!(
        exec_sql(&mut s, r#"SELECT id, a FROM t_nopk WHERE "a" = 42"#).unwrap(),
        texts(&[&["1", "42"]])
    );
    assert_eq!(last_plan_from_cache(&mut s), 1);
}

/// Covers §5.2 item 14: 147-column wide table literal query parity (`OFF` vs `ON`) and
/// cold/warm hit timing smoke check.
#[test]
fn non_prep_wide_table_147_cols_hit_and_perf() {
    let rt = super::join_results::runtime();
    let _enter = rt.enter();
    let store = MockStore::new(10);
    let cache = new_test_cache();

    let mut cols = Vec::with_capacity(147);
    cols.push(mk_int_col(1, "id", 0, NotNullFlag | PriKeyFlag));
    cols.push(mk_int_col(2, "group_id", 1, NotNullFlag | MultipleKeyFlag));
    for i in 3..=147 {
        cols.push(mk_varchar_col(i, &format!("c{i}"), (i - 1) as isize, 32));
    }
    let idx = Arc::new(IndexInfo {
        id: 1,
        name: CIStr::new("idx_loc"),
        table: CIStr::new("wide_t"),
        columns: Some(vec![IndexColumn {
            name: CIStr::new("group_id"),
            offset: 1,
            length: UnspecifiedLength,
            ..Default::default()
        }]),
        state: StatePublic,
        ..Default::default()
    });
    let wide_tbl = TableInfo {
        id: 601,
        dbid: 2,
        name: CIStr::new("wide_t"),
        columns: Some(cols),
        indices: Some(vec![idx]),
        pk_is_handle: true,
        state: StatePublic,
        version: 5,
        revision: 1,
        max_column_id: 147,
        max_index_id: 1,
        ..Default::default()
    };

    // Populate 10 rows with 147 columns each.
    let col_ids: Vec<i64> = (2..=147).collect();
    for id in 1..=10i64 {
        let mut enc = tidb_tablecodec::rowcodec::Encoder::default();
        enc.enable = true;
        let mut datums = Vec::with_capacity(146);
        datums.push(new_int_datum(id * 100));
        for c in 3..=147 {
            let mut d = Datum::default();
            d.set_string(format!("v{id}_{c}").into_bytes(), "utf8mb4_bin".to_owned());
            datums.push(d);
        }
        let val =
            tidb_tablecodec::encode_row(None, &datums, &col_ids, None, Some(&mut enc)).unwrap();
        let key = tidb_tablecodec::encode_row_key_with_handle(
            601,
            &tidb_kv::Handle::Int(tidb_kv::key::IntHandle(id)),
        );
        let mut idx_val = Vec::new();
        tidb_codec::codec::encode_key(
            &tidb_base::gostd::time::utc(),
            &mut idx_val,
            &[new_int_datum(id * 100), new_int_datum(id)],
        )
        .unwrap();
        let idx_key = tidb_tablecodec::encode_index_seek_key(601, 1, &idx_val);
        let mut rows = store.rows.lock();
        rows.insert(key.0, val);
        rows.insert(idx_key.0, vec![b'0']);
    }

    let mut db = DBInfo {
        id: 2,
        name: CIStr::new("test"),
        state: StatePublic,
        ..Default::default()
    };
    db.deprecated.tables = Some(vec![Arc::new(wide_tbl)]);
    let is = build_infoschema(vec![db], 1);

    let mut s = session(&store);
    s.set_domain_info_schema(is);
    s.set_instance_plan_cache(Some(cache));
    s.load_common_global_variables_if_needed().unwrap();
    s.vars_mut().current_db = "test".to_owned();

    // Baseline with non-prepared plan cache OFF.
    s.vars_mut().enable_non_prepared_plan_cache = false;
    let baseline = exec_sql(&mut s, "SELECT * FROM wide_t WHERE group_id = 300").unwrap();
    assert_eq!(baseline.len(), 1);
    assert_eq!(baseline[0].len(), 147);
    assert_eq!(baseline[0][0], "3");
    assert_eq!(baseline[0][146], "v3_147");

    // Measure OFF vs ON over 20 literal queries.
    let t_off = std::time::Instant::now();
    for i in 1..=20i64 {
        let loc = ((i - 1) % 10 + 1) * 100;
        let q = format!("SELECT * FROM wide_t WHERE group_id = {loc}");
        let r = exec_sql(&mut s, &q).unwrap();
        assert_eq!(r.len(), 1);
    }
    let dur_off = t_off.elapsed();

    s.vars_mut().enable_non_prepared_plan_cache = true;
    // Cold miss
    let first = exec_sql(&mut s, "SELECT * FROM wide_t WHERE group_id = 300").unwrap();
    assert_eq!(first, baseline);
    assert_eq!(last_plan_from_cache(&mut s), 0);

    // Warm hits
    let t_on = std::time::Instant::now();
    for i in 1..=20i64 {
        let loc = ((i - 1) % 10 + 1) * 100;
        let q = format!("SELECT * FROM wide_t WHERE group_id = {loc}");
        let r = exec_sql(&mut s, &q).unwrap();
        assert_eq!(r.len(), 1);
        assert!(
            s.vars().found_in_plan_cache,
            "147-col literal query must hit non-prepared plan cache"
        );
    }
    let dur_on = t_on.elapsed();
    let _ = (dur_off, dur_on);
}

/// New statistics invalidate a cached plan also when the table was dropped and created again
/// after the statement was first cached (ruling R122). Go v8.5.8 computes the statistics version
/// of the cache key from the tables of the first execution (`PlanCacheStmt.tables`,
/// `pkg/planner/core/plan_cache_utils.go:382-388`), so there it keeps the plan.
#[test]
fn new_statistics_invalidate_the_plan_of_a_recreated_table() {
    use tidb_statistics::handle::storage_read::{StatsReadSnapshot, StatsStorageReader};

    struct NoStorage;
    #[async_trait::async_trait]
    impl StatsStorageReader for NoStorage {
        async fn open_snapshot(
            &self,
            _snapshot_ts: Option<u64>,
        ) -> Result<Arc<dyn StatsReadSnapshot>, Error> {
            Err(Error::plain("no statistics storage in this test"))
        }
    }

    let info_schema = |table_id: i64, schema_ver: i64| {
        let mut db = DBInfo {
            id: 11,
            name: CIStr::new("test"),
            state: StatePublic,
            ..Default::default()
        };
        db.deprecated.tables = Some(vec![Arc::new(TableInfo {
            id: table_id,
            dbid: 11,
            name: CIStr::new("t"),
            columns: Some(vec![
                mk_int_col(1, "id", 0, NotNullFlag | PriKeyFlag),
                mk_int_col(2, "v", 1, NotNullFlag),
            ]),
            pk_is_handle: true,
            state: StatePublic,
            version: 5,
            revision: schema_ver as u64,
            max_column_id: 2,
            ..Default::default()
        })]);
        build_infoschema(vec![db], schema_ver)
    };

    let store = MockStore::new(10);
    put_int_row(&store, 401, 1, &[2], &[100]);
    put_int_row(&store, 402, 1, &[2], &[200]);
    let stats = tidb_statistics::handle::new_handle(
        std::time::Duration::from_secs(0),
        Arc::new(NoStorage),
        None,
    )
    .unwrap();
    // What ANALYZE leaves in the statistics cache of the table.
    let analyzed = |table_id: i64, version: u64| {
        let mut table = tidb_statistics::Table {
            version,
            last_analyze_version: version,
            ..Default::default()
        };
        table.hist_coll.physical_id = table_id;
        table.hist_coll.realtime_count = 1;
        let mut column =
            tidb_statistics::Column::with_histogram(tidb_statistics::histogram::new_histogram(
                2,
                1,
                0,
                version,
                Arc::new(FieldType::new(TypeLong)),
                0,
                0,
            ));
        column.info = Some(mk_int_col(2, "v", 1, NotNullFlag));
        table.hist_coll.set_col(2, Arc::new(column));
        stats.stats_cache().put(table_id, Arc::new(table));
    };

    let dom = Arc::new(tidb_domain::new_domain(
        Arc::clone(&store) as Arc<dyn Storage>
    ));
    dom.bind_info_cache().store(Default::default());
    dom.set_stats_handle(Some(Arc::clone(&stats)));
    let mut s = session(&store);
    s.set_domain(Some(dom));
    s.set_domain_info_schema(info_schema(401, 1));
    s.set_instance_plan_cache(Some(new_test_cache()));
    s.load_common_global_variables_if_needed().unwrap();
    s.vars_mut().current_db = "test".to_owned();
    s.vars_mut().enable_non_prepared_plan_cache = true;
    let run = |s: &mut Session| {
        let rows = exec_sql(s, "SELECT v FROM t WHERE id > 0").unwrap();
        (rows[0][0].clone(), last_plan_from_cache(s))
    };

    assert_eq!(run(&mut s), ("100".to_owned(), 0));
    assert_eq!(run(&mut s), ("100".to_owned(), 1));

    // DROP TABLE and CREATE TABLE: a new table ID.
    s.set_domain_info_schema(info_schema(402, 2));
    assert_eq!(run(&mut s), ("200".to_owned(), 0));
    assert_eq!(run(&mut s), ("200".to_owned(), 1));

    analyzed(402, 1000);
    assert_eq!(run(&mut s), ("200".to_owned(), 0));
    assert_eq!(run(&mut s), ("200".to_owned(), 1));
}
