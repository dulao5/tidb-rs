//! Direct-KV loader and reconciliation tests for `mysql.bind_info` (`tidb-domain`).

#[allow(dead_code)]
mod common;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use tidb_base::gostd::time::utc;
use tidb_base::mysql::{TypeBlob, TypeTimestamp, TypeVarchar};
use tidb_domain::{
    BUILTIN_PSEUDO_SQL_FOR_BIND_LOCK, BindInfoRow, BindInfoSnapshot, DomainInitConfig,
    new_domain_with_lease, parse_bind_info_lease,
};
use tidb_infoschema::meta;
use tidb_infoschema::structure::new_structure;
use tidb_kv::key::IntHandle;
use tidb_model::{ColumnInfo, DBInfo, StatePublic, TableInfo};
use tidb_parser::model::CIStr;
use tidb_parser::types::FieldType;
use tidb_parser::{ParseOptions, collect_table_names, normalize_stmt_for_binding, parse};
use tidb_sessionctx::context::{DomainAccessor, SqlBindingLookup};
use tidb_tablecodec::rowcodec::Encoder;
use tidb_tablecodec::tablecodec as tc;
use tidb_types::datum::{Datum, new_string_datum, new_time_datum};
use tidb_types::time::{Time, from_date_checked, new_time};

const MYSQL_DB_ID: i64 = 1;
const BIND_INFO_TID: i64 = 42;

fn make_time(year: isize, month: isize, day: isize, hour: isize, min: isize, sec: isize) -> Time {
    let (ct, _) = from_date_checked(year, month, day, hour, min, sec, 0);
    new_time(ct, TypeTimestamp, 3)
}

fn bind_info_table() -> TableInfo {
    let col = |id: i64, name: &str, tp: u8| {
        Arc::new(ColumnInfo {
            id,
            name: CIStr::new(name),
            offset: (id - 1) as isize,
            field_type: FieldType::new(tp),
            state: StatePublic,
            ..Default::default()
        })
    };
    TableInfo {
        id: BIND_INFO_TID,
        name: CIStr::new("bind_info"),
        columns: Some(vec![
            col(1, "original_sql", TypeBlob),
            col(2, "bind_sql", TypeBlob),
            col(3, "default_db", TypeBlob),
            col(4, "status", TypeBlob),
            col(5, "create_time", TypeTimestamp),
            col(6, "update_time", TypeTimestamp),
            col(7, "charset", TypeBlob),
            col(8, "collation", TypeBlob),
            col(9, "source", TypeVarchar),
            col(10, "sql_digest", TypeVarchar),
            col(11, "plan_digest", TypeVarchar),
        ]),
        state: StatePublic,
        version: 5,
        max_column_id: 11,
        ..Default::default()
    }
}

fn encode_bind_info_kv(rowid: i64, row: &BindInfoRow) -> (Vec<u8>, Vec<u8>) {
    let col_ids = [1i64, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11];
    let vals: Vec<Datum> = vec![
        new_string_datum(row.original_sql.clone()),
        new_string_datum(row.bind_sql.clone()),
        new_string_datum(row.default_db.clone()),
        new_string_datum(row.status.clone()),
        new_time_datum(row.create_time),
        new_time_datum(row.update_time),
        new_string_datum(row.charset.clone()),
        new_string_datum(row.collation.clone()),
        new_string_datum(row.source.clone()),
        new_string_datum(row.sql_digest.clone()),
        new_string_datum(row.plan_digest.clone()),
    ];
    let mut enc = Encoder::default();
    let val = enc
        .encode(Some(&utc()), &col_ids, &vals, None, Vec::new())
        .expect("encode mysql.bind_info row");
    let key = tc::encode_row_key_with_handle(BIND_INFO_TID, &IntHandle(rowid).into());
    (key.0, val)
}

#[allow(clippy::too_many_arguments)]
fn make_row(
    original_sql: impl Into<String>,
    bind_sql: impl Into<String>,
    default_db: impl Into<String>,
    status: impl Into<String>,
    create_time: Time,
    update_time: Time,
    source: impl Into<String>,
    sql_digest: impl Into<String>,
) -> BindInfoRow {
    BindInfoRow {
        original_sql: original_sql.into(),
        bind_sql: bind_sql.into(),
        default_db: default_db.into(),
        status: status.into(),
        create_time,
        update_time,
        charset: "utf8mb4".to_owned(),
        collation: "utf8mb4_bin".to_owned(),
        source: source.into(),
        sql_digest: sql_digest.into(),
        plan_digest: String::new(),
    }
}

fn snapshot_with_bind_info_rows(rows: &[(i64, BindInfoRow)]) -> common::MemSnap {
    let empty_pairs = BTreeMap::new();
    let s = new_structure(Arc::new(common::MemSnap(empty_pairs)), b"m");
    let mysql_db = DBInfo {
        id: MYSQL_DB_ID,
        name: CIStr::new("mysql"),
        charset: "utf8mb4".into(),
        collate: "utf8mb4_bin".into(),
        state: StatePublic,
        ..Default::default()
    };
    let bind_tbl = bind_info_table();
    let mut pairs = BTreeMap::new();
    pairs.insert(
        s.encode_hash_data_key(b"DBs", &meta::db_key_of(MYSQL_DB_ID)),
        mysql_db.marshal_json().unwrap().into_bytes(),
    );
    pairs.insert(
        s.encode_hash_data_key(
            &meta::db_key_of(MYSQL_DB_ID),
            &meta::table_key_of(bind_tbl.id),
        ),
        bind_tbl.marshal_json().unwrap().into_bytes(),
    );
    pairs.insert(s.encode_string_data_key(b"SchemaVersionKey"), b"1".to_vec());
    for (rowid, row) in rows {
        let (k, v) = encode_bind_info_kv(*rowid, row);
        pairs.insert(k, v);
    }
    common::MemSnap(pairs)
}

fn match_sql(snap: &BindInfoSnapshot, sql: &str, current_db: &str, enable_fuzzy: bool) -> bool {
    let stmt = parse(sql, &ParseOptions::default())
        .unwrap()
        .stmts
        .pop()
        .unwrap();
    let exact = normalize_stmt_for_binding(&stmt, current_db, false).map(|(_, d)| d);
    let fuzzy = normalize_stmt_for_binding(&stmt, current_db, true).map(|(_, d)| d);
    let tables = collect_table_names(&stmt);
    snap.matches(
        exact.as_deref(),
        fuzzy.as_deref(),
        current_db,
        &tables,
        enable_fuzzy,
    )
}

#[test]
fn reconcile_statuses_timestamps_builtin_and_universal() {
    let (orig, digest) =
        tidb_parser::normalize_digest_for_binding("SELECT * FROM `test`.`t` WHERE `a` = 1");
    let t1 = make_time(2026, 1, 1, 10, 0, 0);
    let t2 = make_time(2026, 1, 1, 10, 5, 0);
    let t3 = make_time(2026, 1, 1, 10, 10, 0);

    // 1. Builtin lock row + disabled + deleted supersede enabled.
    let snap = BindInfoSnapshot::from_rows(vec![
        make_row(
            BUILTIN_PSEUDO_SQL_FOR_BIND_LOCK,
            BUILTIN_PSEUDO_SQL_FOR_BIND_LOCK,
            "",
            "builtin",
            t1,
            t1,
            "builtin",
            "",
        ),
        make_row(
            orig.clone(),
            "SELECT /*+ USE_INDEX(t, idx_a) */ * FROM `test`.`t` WHERE `a` = 1",
            "test",
            "enabled",
            t1,
            t1,
            "manual",
            digest.string(),
        ),
        // Newer deleted row for the same binding must win over the older enabled row.
        make_row(
            orig.clone(),
            "SELECT /*+ USE_INDEX(t, idx_a) */ * FROM `test`.`t` WHERE `a` = 1",
            "test",
            "deleted",
            t1,
            t2,
            "manual",
            digest.string(),
        ),
    ]);
    assert_eq!(snap.enabled_count(), 0);
    assert!(!match_sql(
        &snap,
        "SELECT * FROM t WHERE a = 9",
        "test",
        false
    ));

    // 2. Legacy `using` status with empty `sql_digest` + universal `*`.`u` binding.
    let (u_orig, u_digest) =
        tidb_parser::normalize_digest_for_binding("SELECT * FROM `*`.`u` WHERE `k` = 1");
    let snap2 = BindInfoSnapshot::from_rows(vec![
        make_row(
            orig.clone(),
            "SELECT /*+ USE_INDEX(t, idx_a) */ * FROM `test`.`t` WHERE `a` = 1",
            "Test",
            "using",
            t1,
            t3,
            "manual",
            // Empty sql_digest must be derived from DigestNormalized(original_sql).
            "",
        ),
        make_row(
            u_orig,
            "SELECT /*+ USE_INDEX(u, idx_k) */ * FROM `*`.`u` WHERE `k` = 1",
            "*",
            "enabled",
            t1,
            t2,
            "manual",
            u_digest.string(),
        ),
    ]);
    assert_eq!(snap2.enabled_count(), 2);
    // Verify legacy `"using"` normalized to `"enabled"` and `default_db` lowercased.
    match snap2.candidates(Some(digest.string()), None) {
        SqlBindingLookup::Candidates { exact_fallback, .. } => {
            let entry = exact_fallback.expect("exact fallback present");
            assert_eq!(entry.status, "enabled");
            assert_eq!(entry.default_db, "test");
        }
        other => panic!("expected Candidates, got {other:?}"),
    }
    // Exact / unqualified match in `test`, no match in `other`.
    assert!(match_sql(
        &snap2,
        "SELECT * FROM t WHERE a = 99",
        "test",
        false
    ));
    assert!(match_sql(
        &snap2,
        "SELECT * FROM test.t WHERE a = 99",
        "",
        false
    ));
    assert!(!match_sql(
        &snap2,
        "SELECT * FROM t WHERE a = 99",
        "other",
        false
    ));
    // Universal `*`.`u` matches ONLY when `enable_fuzzy = true`.
    assert!(!match_sql(
        &snap2,
        "SELECT * FROM u WHERE k = 5",
        "anydb",
        false
    ));
    assert!(match_sql(
        &snap2,
        "SELECT * FROM u WHERE k = 5",
        "anydb",
        true
    ));
    assert!(match_sql(
        &snap2,
        "SELECT * FROM anydb.u WHERE k = 5",
        "",
        true
    ));

    // 3. Unparseable `bind_sql` still matches via `exact_digests` fallback.
    let snap3 = BindInfoSnapshot::from_rows(vec![make_row(
        orig,
        "NOT VALID SQL {{{",
        "test",
        "enabled",
        t1,
        t1,
        "manual",
        digest.string(),
    )]);
    assert!(match_sql(
        &snap3,
        "SELECT * FROM t WHERE a = 7",
        "test",
        false
    ));
    assert!(!match_sql(
        &snap3,
        "SELECT * FROM t WHERE a = 7",
        "other",
        false
    ));
}

#[test]
fn parse_bind_info_lease_handles_valid_zero_and_invalid() {
    assert_eq!(parse_bind_info_lease("3s"), Some(Duration::from_secs(3)));
    assert_eq!(
        parse_bind_info_lease("250ms"),
        Some(Duration::from_millis(250))
    );
    assert_eq!(parse_bind_info_lease("0s"), None);
    assert_eq!(parse_bind_info_lease("-1s"), None);
    assert_eq!(parse_bind_info_lease("bad"), Some(Duration::from_secs(3)));
}

#[tokio::test]
async fn domain_direct_kv_reload_tracks_create_disable_and_drop() {
    let _g = BIND_TEST_GLOBAL_LOCK.lock().await;
    let store = Arc::new(common::MvccStore::default());
    let (orig, digest) =
        tidb_parser::normalize_digest_for_binding("SELECT * FROM `test`.`t` WHERE `a` IN (1, 2)");
    let t1 = make_time(2026, 1, 1, 10, 0, 0);
    let t2 = make_time(2026, 1, 1, 10, 1, 0);

    let mut enabled_row = make_row(
        orig.clone(),
        "SELECT /*+ USE_INDEX(t, idx_a) */ * FROM `test`.`t` WHERE `a` IN (1, 2)",
        "test",
        "enabled",
        t1,
        t1,
        "manual",
        digest.string(),
    );
    enabled_row.charset = "latin1".to_owned();
    enabled_row.collation = "latin1_bin".to_owned();
    enabled_row.plan_digest = "deadbeef".to_owned();
    store.states.write().push((
        10,
        Arc::new(snapshot_with_bind_info_rows(&[(1, enabled_row.clone())])),
    ));

    let domain = Arc::new(new_domain_with_lease(
        Arc::clone(&store) as Arc<dyn tidb_kv::kv::Storage>,
        Duration::from_secs(45),
    ));
    domain.init(DomainInitConfig::default()).await.unwrap();

    // Domain::init ran the initial mysql.bind_info load.
    assert!(domain.has_any_enabled_sql_binding());
    let snap_before = domain.bind_info_cache().load();
    let query_stmt = parse("SELECT * FROM t WHERE a IN (42)", &ParseOptions::default())
        .unwrap()
        .stmts
        .pop()
        .unwrap();
    let exact = normalize_stmt_for_binding(&query_stmt, "test", false).map(|(_, d)| d);
    let fuzzy = normalize_stmt_for_binding(&query_stmt, "test", true).map(|(_, d)| d);
    match domain.sql_binding_candidates(exact.as_deref(), fuzzy.as_deref()) {
        SqlBindingLookup::Candidates { by_fuzzy, .. } => {
            assert_eq!(by_fuzzy.len(), 1);
            assert_eq!(by_fuzzy[0].charset, "latin1");
            assert_eq!(by_fuzzy[0].collation, "latin1_bin");
            assert_eq!(by_fuzzy[0].plan_digest, "deadbeef");
        }
        other => panic!("expected Candidates, got {other:?}"),
    }

    // Unchanged reload retains the exact same Arc<BindInfoSnapshot> so lazily compiled hints survive.
    domain.reload_bind_info().await.unwrap();
    let snap_after_noop = domain.bind_info_cache().load();
    assert!(
        Arc::ptr_eq(&snap_before, &snap_after_noop),
        "unchanged reload must retain previous BindInfoSnapshot Arc"
    );

    // Update row to disabled at newer TSO and reload: binding must disappear immediately.
    let mut disabled_row = enabled_row;
    disabled_row.status = "disabled".to_owned();
    disabled_row.update_time = t2;
    store.states.write().push((
        20,
        Arc::new(snapshot_with_bind_info_rows(&[(1, disabled_row)])),
    ));
    domain.reload_bind_info().await.unwrap();
    assert!(!domain.has_any_enabled_sql_binding());
    assert!(matches!(
        domain.sql_binding_candidates(exact.as_deref(), fuzzy.as_deref()),
        SqlBindingLookup::None
    ));
}

#[test]
fn cte_binding_matches_from_second_database() {
    let t1 = make_time(2026, 1, 1, 10, 0, 0);
    // Binding created in `test`: real table is qualified (`test`.`t`), CTE reference `c`
    // has empty schema "" in Go's RestoreWithDefaultDB / CollectTableNames.
    let bind_sql =
        "WITH `c` AS (SELECT `a` FROM `test`.`t`) SELECT /*+ USE_INDEX(t, idx_a) */ * FROM `c`";
    let (orig, digest) = tidb_parser::normalize_digest_for_binding(
        "WITH `c` AS (SELECT `a` FROM `test`.`t`) SELECT * FROM `c`",
    );
    let snap = BindInfoSnapshot::from_rows(vec![make_row(
        orig,
        bind_sql,
        "test",
        "enabled",
        t1,
        t1,
        "manual",
        digest.string(),
    )]);

    // Same DB (`test`) matches.
    assert!(match_sql(
        &snap,
        "WITH c AS (SELECT a FROM t) SELECT * FROM c",
        "test",
        false,
    ));
    // Executed from a SECOND database (`other`) with explicitly qualified `test.t`:
    // CTE `c` still has schema "" on both sides, so it MUST match (matching Go).
    assert!(match_sql(
        &snap,
        "WITH c AS (SELECT a FROM test.t) SELECT * FROM c",
        "other",
        false,
    ));
    // Unqualified `t` in `other` refers to `other.t`, so it must NOT match `test.t`.
    assert!(!match_sql(
        &snap,
        "WITH c AS (SELECT a FROM t) SELECT * FROM c",
        "other",
        false,
    ));
}

#[test]
fn unparsable_bind_sql_falls_back_to_original_sql_for_wildcard() {
    let t1 = make_time(2026, 1, 1, 10, 0, 0);
    // Universal binding where `bind_sql` fails to parse and `default_db` is "" (as Go writes
    // for `CREATE GLOBAL BINDING USING SELECT ... FROM *.u`), while `original_sql` parses.
    let (u_orig, u_digest) =
        tidb_parser::normalize_digest_for_binding("SELECT * FROM `*`.`u` WHERE `k` = 1");
    let snap = BindInfoSnapshot::from_rows(vec![make_row(
        u_orig,
        "NOT VALID SQL {{{",
        "",
        "enabled",
        t1,
        t1,
        "manual",
        u_digest.string(),
    )]);

    assert!(!match_sql(
        &snap,
        "SELECT * FROM u WHERE k = 5",
        "anydb",
        false
    ));
    assert!(match_sql(
        &snap,
        "SELECT * FROM u WHERE k = 5",
        "anydb",
        true
    ));
}

#[tokio::test]
async fn domain_fails_closed_until_first_bind_info_load_succeeds() {
    let _g = BIND_TEST_GLOBAL_LOCK.lock().await;
    // 1. Store WITH `mysql.bind_info` in InfoSchema, before `reload_bind_info` has ever run:
    //    must fail closed (`has_any_enabled_sql_binding == true` & `CacheNotLoaded`).
    let store = Arc::new(common::MvccStore::default());
    store
        .states
        .write()
        .push((10, Arc::new(snapshot_with_bind_info_rows(&[]))));

    let domain = Arc::new(new_domain_with_lease(
        Arc::clone(&store) as Arc<dyn tidb_kv::kv::Storage>,
        Duration::from_secs(45),
    ));
    // Load InfoSchema only (simulating initial `reload_bind_info` not yet run or failed).
    domain.reload_at(10).await.unwrap();
    assert!(
        !domain.bind_info_cache().is_loaded(),
        "cache must start unloaded"
    );
    assert!(
        domain.has_any_enabled_sql_binding(),
        "must fail closed while mysql.bind_info exists and cache is unloaded"
    );
    assert!(
        matches!(
            domain.sql_binding_candidates(None, None),
            SqlBindingLookup::CacheNotLoaded
        ),
        "must fail closed with CacheNotLoaded while cache is unloaded"
    );

    // 2. Once the first `reload_bind_info` succeeds (even with 0 enabled rows), cache is loaded
    //    and normal fast-path lookup returns None.
    domain.reload_bind_info().await.unwrap();
    assert!(domain.bind_info_cache().is_loaded());
    assert!(!domain.has_any_enabled_sql_binding());
    assert!(matches!(
        domain.sql_binding_candidates(None, None),
        SqlBindingLookup::None
    ));

    // 3. Store WITHOUT `mysql.bind_info` in InfoSchema (stripped mock test schema):
    //    does NOT fail closed.
    let stripped_store = Arc::new(common::MvccStore::default());
    let tbl = common::table(10, "t");
    stripped_store
        .states
        .write()
        .push((10, Arc::new(common::state(1, &[&tbl], &[]))));
    let stripped_domain = Arc::new(new_domain_with_lease(
        Arc::clone(&stripped_store) as Arc<dyn tidb_kv::kv::Storage>,
        Duration::from_secs(45),
    ));
    stripped_domain.reload_at(10).await.unwrap();
    assert!(!stripped_domain.has_any_enabled_sql_binding());
    assert!(matches!(
        stripped_domain.sql_binding_candidates(None, None),
        SqlBindingLookup::None
    ));
}

#[tokio::test]
async fn all_bindings_retains_disabled_sorts_descending_and_decodes_timezone() {
    let _g = BIND_TEST_GLOBAL_LOCK.lock().await;
    let t1 = make_time(2026, 2, 1, 1, 0, 0);
    let t2 = make_time(2026, 2, 1, 1, 5, 0);
    let t3 = make_time(2026, 2, 1, 1, 10, 0);

    let (orig_a, dig_a) =
        tidb_parser::normalize_digest_for_binding("SELECT * FROM `test`.`t` WHERE `a` = 1");
    let (orig_b, dig_b) =
        tidb_parser::normalize_digest_for_binding("SELECT * FROM `test`.`t` WHERE `b` = 1");
    let (orig_c, _) =
        tidb_parser::normalize_digest_for_binding("SELECT * FROM `test`.`t` WHERE `c` = 1");

    let row_a = make_row(
        orig_a,
        "SELECT * FROM `test`.`t` USE INDEX (`idx_a`) WHERE `a` = 1",
        "test",
        "disabled",
        t1,
        t2,
        "manual",
        dig_a.string(),
    );
    let row_b = make_row(
        orig_b,
        "SELECT * FROM `test`.`t` USE INDEX (`idx_b`) WHERE `b` = 1",
        "test",
        "using",
        t2,
        t2,
        "manual",
        dig_b.string(),
    );
    // Empty raw sql_digest in storage: `raw_sql_digest` stays "" while `sql_digest` is derived.
    let row_c = make_row(
        orig_c,
        "SELECT * FROM `test`.`t` WHERE `c` = 1",
        "test",
        "enabled",
        t1,
        t3,
        "capture",
        "",
    );
    let row_del = make_row(
        "select * from `test` . `t` where `d` = ?",
        "SELECT * FROM `test`.`t` WHERE `d` = 1",
        "test",
        "deleted",
        t1,
        t3,
        "manual",
        "dead0000",
    );

    let snap = BindInfoSnapshot::from_rows(vec![row_a.clone(), row_b, row_c, row_del]);
    assert_eq!(
        snap.enabled_count(),
        2,
        "disabled and deleted rows must not count as enabled"
    );
    assert!(
        !match_sql(&snap, "SELECT * FROM t WHERE a = 9", "test", false),
        "disabled binding must not match queries"
    );
    let all = snap.all_bindings();
    assert_eq!(all.len(), 3, "deleted must be excluded, disabled kept");
    // Descending by (update_time, create_time): row_c (u=t3) -> row_b (u=t2, c=t2) -> row_a (u=t2, c=t1).
    assert_eq!(all[0].source, "capture");
    assert_eq!(all[0].raw_sql_digest, "");
    assert!(!all[0].sql_digest.is_empty());
    assert_eq!(all[1].status, "enabled");
    assert_eq!(all[1].raw_sql_digest, dig_b.string());
    assert_eq!(all[2].status, "disabled");
    assert_eq!(all[2].raw_sql_digest, dig_a.string());

    // Verify `load_bind_info_snapshot_with_loc` decodes UTC-encoded TIMESTAMP in +08:00 (+8 hours).
    let store = Arc::new(common::MvccStore::default());
    store
        .states
        .write()
        .push((10, Arc::new(snapshot_with_bind_info_rows(&[(1, row_a)]))));
    let domain = Arc::new(new_domain_with_lease(
        Arc::clone(&store) as Arc<dyn tidb_kv::kv::Storage>,
        Duration::from_secs(45),
    ));
    domain.reload_at(10).await.unwrap();
    let plus8 = tidb_base::gostd::time::fixed_zone("+08:00", 8 * 3600);
    let snap_tz = tidb_domain::load_bind_info_snapshot_with_loc(
        &(Arc::clone(&store) as Arc<dyn tidb_kv::kv::Storage>),
        domain.info_cache(),
        &domain.meta_read_policy(),
        &plus8,
    )
    .await
    .unwrap()
    .unwrap();
    let entries = snap_tz.all_bindings();
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].create_time.string(), b"2026-02-01 09:00:00");
    assert_eq!(entries[0].update_time.string(), b"2026-02-01 09:05:00");
}

#[tokio::test]
async fn domain_latches_bind_info_time_zone_across_global_time_zone_changes() {
    let _g = BIND_TEST_GLOBAL_LOCK.lock().await;
    use std::collections::HashMap;
    use tidb_systable::sysvar_cache::SysVarCache;

    let t1 = make_time(2026, 2, 1, 1, 0, 0);
    let t2 = make_time(2026, 2, 1, 1, 5, 0);
    let t3 = make_time(2026, 2, 1, 1, 10, 0);

    let (orig_a, dig_a) =
        tidb_parser::normalize_digest_for_binding("SELECT * FROM `test`.`t` WHERE `a` = 1");
    let (orig_b, dig_b) =
        tidb_parser::normalize_digest_for_binding("SELECT * FROM `test`.`t` WHERE `b` = 1");

    let row_a = make_row(
        orig_a,
        "SELECT * FROM `test`.`t` USE INDEX (`idx_a`) WHERE `a` = 1",
        "test",
        "enabled",
        t1,
        t2,
        "manual",
        dig_a.string(),
    );
    let row_b = make_row(
        orig_b,
        "SELECT * FROM `test`.`t` USE INDEX (`idx_b`) WHERE `b` = 1",
        "test",
        "enabled",
        t2,
        t3,
        "manual",
        dig_b.string(),
    );

    let store = Arc::new(common::MvccStore::default());
    store.states.write().push((
        10,
        Arc::new(snapshot_with_bind_info_rows(&[(1, row_a.clone())])),
    ));
    let domain = Arc::new(new_domain_with_lease(
        Arc::clone(&store) as Arc<dyn tidb_kv::kv::Storage>,
        Duration::from_secs(45),
    ));
    domain.reload_at(10).await.unwrap();

    // 1. Server starts with `@@global.time_zone = '+02:00'`. First `reload_bind_info` latches
    //    `+02:00`, matching Go's pooled internal `sysSessionPool` session (`CommonGlobalLoaded`).
    let initial_cache = Arc::new(SysVarCache::new());
    let mut rows = HashMap::new();
    rows.insert("time_zone".to_owned(), "+02:00".to_owned());
    initial_cache
        .rebuild(None, &mut || Ok(rows.clone()))
        .unwrap();
    domain.set_sys_var_cache(initial_cache);

    domain.reload_bind_info().await.unwrap();
    let first = domain.bind_info_cache().all_bindings();
    assert_eq!(first.len(), 1);
    assert_eq!(first[0].create_time.string(), b"2026-02-01 03:00:00");
    assert_eq!(first[0].update_time.string(), b"2026-02-01 03:05:00");

    // 2. Client runs `SET GLOBAL time_zone = '+08:00'` and creates a new global binding (`row_b`).
    //    `reload_bind_info` + `list_global_bindings` must continue decoding BOTH existing and newly
    //    created bindings in the latched initial `+02:00` timezone (NOT `+08:00`).
    let updated_cache = Arc::new(SysVarCache::new());
    rows.insert("time_zone".to_owned(), "+08:00".to_owned());
    updated_cache
        .rebuild(None, &mut || Ok(rows.clone()))
        .unwrap();
    domain.set_sys_var_cache(updated_cache);

    store.states.write().push((
        20,
        Arc::new(snapshot_with_bind_info_rows(&[(1, row_a), (2, row_b)])),
    ));

    domain.reload_bind_info().await.unwrap();
    let after = domain.list_global_bindings();
    assert_eq!(after.len(), 2);
    // Descending order: row_b (update_time = t3 = 01:10 UTC -> 03:10 in +02:00), then row_a.
    assert_eq!(after[0].create_time.string(), b"2026-02-01 03:05:00");
    assert_eq!(after[0].update_time.string(), b"2026-02-01 03:10:00");
    assert_eq!(after[1].create_time.string(), b"2026-02-01 03:00:00");
    assert_eq!(after[1].update_time.string(), b"2026-02-01 03:05:00");
}

/// Counting + optionally delaying `Storage` wrapper for testing zero-KV-scan `SHOW GLOBAL BINDINGS`,
/// singleflight dedup, and `tidb_load_binding_timeout` timeout handling.
struct CountingDelayStore {
    inner: Arc<common::MvccStore>,
    snapshot_calls: std::sync::atomic::AtomicUsize,
    delay: parking_lot::Mutex<Duration>,
}

impl CountingDelayStore {
    fn new(inner: Arc<common::MvccStore>) -> Self {
        Self {
            inner,
            snapshot_calls: std::sync::atomic::AtomicUsize::new(0),
            delay: parking_lot::Mutex::new(Duration::ZERO),
        }
    }

    fn calls(&self) -> usize {
        self.snapshot_calls
            .load(std::sync::atomic::Ordering::SeqCst)
    }

    fn set_delay(&self, d: Duration) {
        *self.delay.lock() = d;
    }
}

impl tidb_kv::kv::Storage for CountingDelayStore {
    fn begin<'a>(
        &'a self,
        opts: &'a [tidb_kv::kv::TxnOption],
    ) -> tidb_kv::kv::KvFuture<'a, Box<dyn tidb_kv::kv::Transaction>> {
        self.inner.begin(opts)
    }
    fn get_snapshot(&self, ver: tidb_kv::version::Version) -> Arc<dyn tidb_kv::kv::Snapshot> {
        self.snapshot_calls
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.inner.get_snapshot(ver)
    }
    fn get_client(&self) -> Arc<dyn tidb_kv::kv::Client> {
        self.inner.get_client()
    }
    fn close(&self) -> Result<(), tidb_base::Error> {
        self.inner.close()
    }
    fn uuid(&self) -> String {
        self.inner.uuid()
    }
    fn current_version<'a>(
        &'a self,
        txn_scope: &'a str,
    ) -> tidb_kv::kv::KvFuture<'a, tidb_kv::version::Version> {
        let d = *self.delay.lock();
        let inner = Arc::clone(&self.inner);
        let scope = txn_scope.to_owned();
        Box::pin(async move {
            if !d.is_zero() {
                tokio::time::sleep(d).await;
            }
            inner.current_version(&scope).await
        })
    }
    fn name(&self) -> String {
        self.inner.name()
    }
    fn describe(&self) -> String {
        self.inner.describe()
    }
    fn get_min_safe_ts(&self, txn_scope: &str) -> u64 {
        self.inner.get_min_safe_ts(txn_scope)
    }
}

/// Serializes tests that mutate process-global `MemQuotaBindingCache` or `statusvar` providers.
static BIND_TEST_GLOBAL_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

struct RestoreMemQuota(i64);
impl Drop for RestoreMemQuota {
    fn drop(&mut self) {
        tidb_sessionctx::variable::tidb_vars::MemQuotaBindingCache
            .store(self.0, std::sync::atomic::Ordering::SeqCst);
        tidb_sessionctx::variable::tidb_vars::notify_binding_cache_capacity_changed(self.0);
    }
}

#[tokio::test]
async fn d132_s1_lru_eviction_copy_cache_and_mem_quota_hook() {
    let _g = BIND_TEST_GLOBAL_LOCK.lock().await;
    let prev_quota = tidb_sessionctx::variable::tidb_vars::MemQuotaBindingCache
        .load(std::sync::atomic::Ordering::SeqCst);
    let _restore = RestoreMemQuota(prev_quota);

    let t1 = make_time(2026, 3, 1, 10, 0, 1);
    let t2 = make_time(2026, 3, 1, 10, 0, 2);
    let t3 = make_time(2026, 3, 1, 10, 0, 3);
    let (orig_a, dig_a) =
        tidb_parser::normalize_digest_for_binding("SELECT * FROM `test`.`t` WHERE `a` = 1");
    let (orig_b, dig_b) =
        tidb_parser::normalize_digest_for_binding("SELECT * FROM `test`.`t` WHERE `b` = 1");
    let (orig_c, dig_c) =
        tidb_parser::normalize_digest_for_binding("SELECT * FROM `test`.`t` WHERE `c` = 1");

    let row_a = make_row(
        orig_a,
        "SELECT /*+ USE_INDEX(t, idx_a) */ * FROM `test`.`t` WHERE `a` = 1",
        "test",
        "enabled",
        t1,
        t1,
        "manual",
        dig_a.string(),
    );
    let row_b = make_row(
        orig_b,
        "SELECT /*+ USE_INDEX(t, idx_b) */ * FROM `test`.`t` WHERE `b` = 1",
        "test",
        "enabled",
        t2,
        t2,
        "manual",
        dig_b.string(),
    );
    let row_c = make_row(
        orig_c,
        "SELECT /*+ USE_INDEX(t, idx_c) */ * FROM `test`.`t` WHERE `c` = 1",
        "test",
        "enabled",
        t3,
        t3,
        "manual",
        dig_c.string(),
    );

    let snap_all = BindInfoSnapshot::from_rows(vec![row_a.clone(), row_b.clone(), row_c.clone()]);
    let one_entry_mem = tidb_domain::calc_bind_cache_kv_mem(
        dig_a.string(),
        &[Arc::clone(&snap_all.all_bindings()[0])],
    );
    assert!(one_entry_mem > 0);

    // Capacity fits 2 bindings, not 3 -> oldest (`dig_a`) must be evicted.
    let tight_cap = one_entry_mem * 2 + 32;
    let fbc = tidb_domain::FuzzyBindingCache::with_capacity(false, tight_cap);
    assert!(!fbc.should_metric());
    for entry in snap_all.all_bindings().into_iter().rev() {
        let _ = fbc.set_binding(&entry.sql_digest, vec![Arc::clone(&entry)]);
    }
    assert!(fbc.has_evicted(), "3rd binding must trigger LRU eviction");
    assert_eq!(fbc.key_count(), 2);
    assert!(fbc.get_mem_usage() <= tight_cap);
    assert!(
        fbc.get_binding(dig_a.string()).is_none(),
        "oldest entry evicted"
    );
    assert!(fbc.get_binding(dig_b.string()).is_some());
    assert!(fbc.get_binding(dig_c.string()).is_some());

    // CopyBindingCache / FuzzyBindingCache::copy_cache succeeds under large quota and preserves entries.
    let copied = fbc.copy_cache().expect("copy under default 64MB quota");
    assert_eq!(copied.key_count(), 2);
    copied.remove_binding(dig_b.string());
    assert_eq!(copied.key_count(), 1);
    assert_eq!(fbc.key_count(), 2, "copy must not alias original");

    // CopyBindingCache fails when current mem_usage exceeds MemQuotaBindingCache.
    tidb_sessionctx::variable::tidb_vars::MemQuotaBindingCache
        .store(8, std::sync::atomic::Ordering::SeqCst);
    assert!(
        fbc.copy_cache().is_err(),
        "copy_cache must error when mem_usage exceeds MemQuotaBindingCache"
    );
    tidb_sessionctx::variable::tidb_vars::MemQuotaBindingCache
        .store(prev_quota, std::sync::atomic::Ordering::SeqCst);

    // Lazy `compiled_id` population AFTER insert must NOT drift `mem_usage` negative on remove.
    let bc = tidb_domain::BindingCache::with_capacity(4096);
    let lazy_entry = Arc::clone(&snap_all.all_bindings()[0]);
    bc.set_binding(dig_a.string(), vec![Arc::clone(&lazy_entry)])
        .unwrap();
    let mem_before = bc.get_mem_usage();
    assert!(mem_before > 0);
    let _ = lazy_entry
        .compiled_id
        .set("use_index(`t` `idx_a`)".to_owned());
    bc.remove_binding(dig_a.string());
    assert_eq!(
        bc.get_mem_usage(),
        0,
        "mem_usage must return to exact 0 even when compiled_id was populated after insert"
    );

    // Global `SET GLOBAL tidb_mem_quota_binding_cache` sysvar hook updates MemQuotaBindingCache,
    // Domain's BindInfoCache capacity, and the binding_cache_mem_limit metric.
    let mvcc = Arc::new(common::MvccStore::default());
    let domain = Arc::new(new_domain_with_lease(
        Arc::clone(&mvcc) as Arc<dyn tidb_kv::kv::Storage>,
        Duration::from_secs(45),
    ));
    let new_cap = 128 * 1024;
    let sv = tidb_sessionctx::variable::get_sys_var("tidb_mem_quota_binding_cache")
        .expect("tidb_mem_quota_binding_cache sysvar");
    let set_global = sv.set_global.expect("set_global hook");
    struct NoopGlobals;
    impl tidb_sessionctx::variable::session::GlobalVarAccessor for NoopGlobals {
        fn get_global_sys_var(&self, _: &str) -> Result<String, tidb_base::Error> {
            Ok(String::new())
        }
        fn set_global_sys_var_only(
            &mut self,
            _: &str,
            _: &str,
            _: bool,
        ) -> Result<(), tidb_base::Error> {
            Ok(())
        }
        fn get_tidb_table_value(&self, _: &str) -> Result<String, tidb_base::Error> {
            Ok(String::new())
        }
        fn set_tidb_table_value(
            &mut self,
            _: &str,
            _: &str,
            _: &str,
        ) -> Result<(), tidb_base::Error> {
            Ok(())
        }
    }
    let mut vars = tidb_sessionctx::variable::session::SessionVars::new(Box::new(NoopGlobals));
    set_global(&mut vars, &new_cap.to_string()).unwrap();
    assert_eq!(
        tidb_sessionctx::variable::tidb_vars::MemQuotaBindingCache
            .load(std::sync::atomic::Ordering::SeqCst),
        new_cap
    );
    assert_eq!(domain.bind_info_cache().get_mem_capacity(), new_cap);
    assert_eq!(tidb_metrics::binding_cache_mem_limit(), new_cap as f64);
    domain.close().await;
}

#[tokio::test]
async fn d132_s1_statusvar_last_plan_binding_update_time_and_unregister() {
    let _g = BIND_TEST_GLOBAL_LOCK.lock().await;
    let t1 = make_time(2026, 3, 2, 12, 34, 56);
    let (orig, dig) =
        tidb_parser::normalize_digest_for_binding("SELECT * FROM `test`.`t` WHERE `a` = 1");
    let row = make_row(
        orig,
        "SELECT /*+ USE_INDEX(t, idx_a) */ * FROM `test`.`t` WHERE `a` = 1",
        "test",
        "enabled",
        t1,
        t1,
        "manual",
        dig.string(),
    );

    let store = Arc::new(common::MvccStore::default());
    store
        .states
        .write()
        .push((10, Arc::new(snapshot_with_bind_info_rows(&[(1, row)]))));
    let domain = Arc::new(new_domain_with_lease(
        Arc::clone(&store) as Arc<dyn tidb_kv::kv::Storage>,
        Duration::from_secs(45),
    ));
    domain.reload_at(10).await.unwrap();

    // Before first load: registered with ScopeSession and zero timestamp.
    let before = tidb_sessionctx::variable::statusvar::get_status_vars(None).unwrap();
    let v0 = before
        .get(tidb_domain::LAST_PLAN_BINDING_UPDATE_TIME)
        .expect("last_plan_binding_update_time must be registered");
    assert_eq!(v0.scope, tidb_sessionctx::variable::variable::ScopeSession);
    assert_eq!(v0.value.to_string(), "0000-00-00 00:00:00");

    // Force UTC timezone latch so assertion is host-TZ independent.
    let mut rows = std::collections::HashMap::new();
    rows.insert("time_zone".to_owned(), "UTC".to_owned());
    let sv = Arc::new(tidb_systable::sysvar_cache::SysVarCache::new());
    sv.rebuild(None, &mut || Ok(rows.clone())).unwrap();
    domain.set_sys_var_cache(sv);

    domain.reload_bind_info().await.unwrap();
    let after = tidb_sessionctx::variable::statusvar::get_status_vars(None).unwrap();
    let v1 = after
        .get(tidb_domain::LAST_PLAN_BINDING_UPDATE_TIME)
        .expect("last_plan_binding_update_time present after reload");
    assert_eq!(v1.value.to_string(), "2026-03-02 12:34:56");

    // Closing/dropping Domain unregisters the statusvar provider cleanly.
    domain.close().await;
    drop(domain);
    let gone = tidb_sessionctx::variable::statusvar::get_status_vars(None).unwrap();
    assert!(
        !gone.contains_key(tidb_domain::LAST_PLAN_BINDING_UPDATE_TIME),
        "Domain::close must unregister BindInfoCache from statusvar"
    );

    // Dropping a Domain WITHOUT calling close() must also unregister from statusvar.
    {
        let dom2 = Arc::new(new_domain_with_lease(
            Arc::clone(&store) as Arc<dyn tidb_kv::kv::Storage>,
            Duration::from_secs(45),
        ));
        let present = tidb_sessionctx::variable::statusvar::get_status_vars(None).unwrap();
        assert!(present.contains_key(tidb_domain::LAST_PLAN_BINDING_UPDATE_TIME));
        drop(dom2);
    }
    let gone2 = tidb_sessionctx::variable::statusvar::get_status_vars(None).unwrap();
    assert!(
        !gone2.contains_key(tidb_domain::LAST_PLAN_BINDING_UPDATE_TIME),
        "Drop for Domain must unregister BindInfoCache from statusvar"
    );
}

#[tokio::test]
async fn d132_s1_zero_kv_scan_show_and_cache_status_under_eviction() {
    let _g = BIND_TEST_GLOBAL_LOCK.lock().await;
    let t1 = make_time(2026, 3, 3, 1, 0, 1);
    let t2 = make_time(2026, 3, 3, 1, 0, 2);
    let t3 = make_time(2026, 3, 3, 1, 0, 3);
    let (orig_a, dig_a) =
        tidb_parser::normalize_digest_for_binding("SELECT * FROM `test`.`t` WHERE `a` = 1");
    let (orig_b, dig_b) =
        tidb_parser::normalize_digest_for_binding("SELECT * FROM `test`.`t` WHERE `b` = 1");
    let (orig_c, dig_c) =
        tidb_parser::normalize_digest_for_binding("SELECT * FROM `test`.`t` WHERE `c` = 1");

    let rows = vec![
        (
            1,
            make_row(
                orig_a,
                "SELECT /*+ USE_INDEX(t, idx_a) */ * FROM `test`.`t` WHERE `a` = 1",
                "test",
                "enabled",
                t1,
                t1,
                "manual",
                dig_a.string(),
            ),
        ),
        (
            2,
            make_row(
                orig_b,
                "SELECT /*+ USE_INDEX(t, idx_b) */ * FROM `test`.`t` WHERE `b` = 1",
                "test",
                "enabled",
                t2,
                t2,
                "manual",
                dig_b.string(),
            ),
        ),
        (
            3,
            make_row(
                orig_c,
                "SELECT /*+ USE_INDEX(t, idx_c) */ * FROM `test`.`t` WHERE `c` = 1",
                "test",
                "enabled",
                t3,
                t3,
                "manual",
                dig_c.string(),
            ),
        ),
    ];
    let mvcc = Arc::new(common::MvccStore::default());
    mvcc.states
        .write()
        .push((10, Arc::new(snapshot_with_bind_info_rows(&rows))));
    let counting = Arc::new(CountingDelayStore::new(Arc::clone(&mvcc)));

    let domain = Arc::new(new_domain_with_lease(
        Arc::clone(&counting) as Arc<dyn tidb_kv::kv::Storage>,
        Duration::from_secs(45),
    ));
    domain.reload_at(10).await.unwrap();

    // Size capacity to hold only 1 binding out of 3.
    let sample_snap = BindInfoSnapshot::from_rows(vec![rows[0].1.clone()]);
    let one_mem = tidb_domain::calc_bind_cache_kv_mem(
        dig_a.string(),
        &[Arc::clone(&sample_snap.all_bindings()[0])],
    );
    let tight_cap = one_mem + 16;
    domain
        .bind_info_cache()
        .set_binding_cache_capacity(tight_cap);
    domain.reload_bind_info().await.unwrap();

    assert!(domain.bind_info_cache().has_evicted());
    assert_eq!(domain.bind_info_cache().enabled_count(), 1);
    assert_eq!(tidb_metrics::binding_cache_num_bindings(), 1.0);
    assert_eq!(tidb_metrics::binding_cache_mem_limit(), tight_cap as f64);
    assert!(tidb_metrics::binding_cache_mem_usage() > 0.0);
    assert!(tidb_metrics::binding_cache_mem_usage() <= tight_cap as f64);

    // `list_global_bindings()` (SHOW GLOBAL BINDINGS) must perform ZERO KV scans.
    let calls_before = counting.calls();
    let listed = domain.list_global_bindings();
    assert_eq!(listed.len(), 1);
    assert_eq!(
        counting.calls(),
        calls_before,
        "SHOW GLOBAL BINDINGS must read cache without scanning KV"
    );

    // `fetch_binding_cache_status()` reports in_cache (1) < in_table (3) without mutating cache.
    let (in_cache, in_table, mem_usage, mem_cap) =
        domain.fetch_binding_cache_status().await.unwrap();
    assert_eq!(in_cache, 1);
    assert_eq!(in_table, 3);
    assert!(mem_usage > 0 && mem_usage <= mem_cap);
    assert_eq!(mem_cap, tight_cap);
    assert_eq!(domain.bind_info_cache().enabled_count(), 1);
    domain.close().await;
}

#[tokio::test]
async fn d132_s1_async_preload_evicted_singleflight_and_timeout_warning() {
    let _g = BIND_TEST_GLOBAL_LOCK.lock().await;
    let t1 = make_time(2026, 3, 4, 1, 0, 1);
    let t2 = make_time(2026, 3, 4, 1, 0, 2);
    let (orig_a, dig_a) =
        tidb_parser::normalize_digest_for_binding("SELECT * FROM `test`.`t` WHERE `a` = 1");
    let (orig_b, dig_b) =
        tidb_parser::normalize_digest_for_binding("SELECT * FROM `test`.`t` WHERE `b` = 1");
    let row_a = make_row(
        orig_a,
        "SELECT /*+ USE_INDEX(t, idx_a) */ * FROM `test`.`t` WHERE `a` = 1",
        "test",
        "enabled",
        t1,
        t1,
        "manual",
        dig_a.string(),
    );
    let row_b = make_row(
        orig_b,
        "SELECT /*+ USE_INDEX(t, idx_b) */ * FROM `test`.`t` WHERE `b` = 1",
        "test",
        "enabled",
        t2,
        t2,
        "manual",
        dig_b.string(),
    );

    let mvcc = Arc::new(common::MvccStore::default());
    mvcc.states.write().push((
        10,
        Arc::new(snapshot_with_bind_info_rows(&[
            (1, row_a.clone()),
            (2, row_b.clone()),
        ])),
    ));
    let counting = Arc::new(CountingDelayStore::new(Arc::clone(&mvcc)));

    let domain = Arc::new(new_domain_with_lease(
        Arc::clone(&counting) as Arc<dyn tidb_kv::kv::Storage>,
        Duration::from_secs(45),
    ));
    domain.reload_at(10).await.unwrap();

    // Fit only 1 binding -> `row_a` (older) is evicted while `row_b` stays cached.
    let sample_snap = BindInfoSnapshot::from_rows(vec![row_a.clone()]);
    let one_mem = tidb_domain::calc_bind_cache_kv_mem(
        dig_a.string(),
        &[Arc::clone(&sample_snap.all_bindings()[0])],
    );
    domain
        .bind_info_cache()
        .set_binding_cache_capacity(one_mem + 16);
    domain.reload_bind_info().await.unwrap();
    assert!(domain.bind_info_cache().has_evicted());

    let stmt_a = parse("SELECT * FROM t WHERE a = 99", &ParseOptions::default())
        .unwrap()
        .stmts
        .pop()
        .unwrap();
    let (_, fuzzy_a) = normalize_stmt_for_binding(&stmt_a, "", true).unwrap();

    // Before preload: `row_a` is missing from cache.
    assert!(matches!(
        domain.sql_binding_candidates(Some(dig_a.string()), Some(&fuzzy_a)),
        SqlBindingLookup::None
    ));

    // Preload `fuzzy_a`: reloads `row_a`, increments miss counter, returns Go-style warning.
    let miss_before = tidb_metrics::binding_cache_miss_total();
    let warn = domain
        .preload_evicted_bindings(&fuzzy_a, 2_000)
        .await
        .expect("preload must return timing warning on evicted digest");
    assert!(
        warn.starts_with("loading binding from storage takes "),
        "unexpected warning: {warn}"
    );
    assert_eq!(tidb_metrics::binding_cache_miss_total(), miss_before + 1);
    match domain.sql_binding_candidates(Some(dig_a.string()), Some(&fuzzy_a)) {
        SqlBindingLookup::Candidates { by_fuzzy, .. } => {
            assert_eq!(by_fuzzy.len(), 1);
            assert_eq!(by_fuzzy[0].sql_digest, dig_a.string());
        }
        other => panic!("expected reloaded candidate for row_a, got {other:?}"),
    }

    // Unchanged periodic reload after eviction must NOT thrash/evict the hot preloaded `row_a`.
    domain.reload_bind_info().await.unwrap();
    assert!(
        matches!(
            domain.sql_binding_candidates(Some(dig_a.string()), Some(&fuzzy_a)),
            SqlBindingLookup::Candidates { .. }
        ),
        "steady-state unchanged reload must preserve hot preloaded LRU entry"
    );

    // timeout_ms == 0 falls back to DefTiDBLoadBindingTimeout (200ms) instead of immediate timeout.
    let zero_timeout_loaded = domain
        .load_bindings_from_storage(dig_b.string(), 0)
        .await
        .expect("timeout_ms=0 must fall back to DefTiDBLoadBindingTimeout");
    assert_eq!(zero_timeout_loaded.len(), 1);

    // Singleflight deduplication: 2 concurrent loads for the same digest share 1 KV snapshot scan.
    counting.set_delay(Duration::from_millis(60));
    let calls_before_sf = counting.calls();
    let (r1, r2) = tokio::join!(
        domain.load_bindings_from_storage(dig_b.string(), 2_000),
        domain.load_bindings_from_storage(dig_b.string(), 2_000),
    );
    assert_eq!(r1.unwrap().len(), 1);
    assert_eq!(r2.unwrap().len(), 1);
    assert_eq!(
        counting.calls() - calls_before_sf,
        1,
        "concurrent LoadBindingsFromStorage for same digest must coalesce via singleflight"
    );

    // Timeout behavior: slow storage returns Go-identical timeout error; preload_evicted_bindings
    // still returns timing warning without failing the query.
    counting.set_delay(Duration::from_millis(250));
    let err = domain
        .load_bindings_from_storage(dig_b.string(), 25)
        .await
        .unwrap_err();
    assert!(
        err.to_string()
            .contains("load bindings from storage timeout"),
        "unexpected timeout error: {err}"
    );

    // Wait briefly for spawned singleflight task to finish so next preload starts cleanly.
    tokio::time::sleep(Duration::from_millis(260)).await;
    let stmt_b = parse("SELECT * FROM t WHERE b = 99", &ParseOptions::default())
        .unwrap()
        .stmts
        .pop()
        .unwrap();
    let (_, fuzzy_b) = normalize_stmt_for_binding(&stmt_b, "", true).unwrap();
    let warn_timeout = domain
        .preload_evicted_bindings(&fuzzy_b, 25)
        .await
        .expect("preload must emit warning even on timeout");
    assert!(warn_timeout.starts_with("loading binding from storage takes "));

    // Match Go `binding_cache.go:115`: when quota is smaller than every single binding
    // (`binding_cache.size() == 0`), `missing_sql_digests` / `preload_evicted_bindings` stay
    // silent instead of re-scanning storage on every query.
    counting.set_delay(Duration::ZERO);
    domain.bind_info_cache().set_binding_cache_capacity(8);
    domain
        .bind_info_cache()
        .store_full(BindInfoSnapshot::from_rows(vec![row_a, row_b]));
    assert_eq!(domain.bind_info_cache().size(), 0);
    let calls_empty = counting.calls();
    assert!(
        domain
            .preload_evicted_bindings(&fuzzy_a, 2_000)
            .await
            .is_none(),
        "empty cache (size == 0) must skip storage preload matching Go binding_cache.go:115"
    );
    assert_eq!(counting.calls(), calls_empty);
    domain.close().await;
}

/// B2 regression: a slow `preload_evicted_bindings` that read an evicted binding at `t1` MUST NOT
/// merge it into a newer `FuzzyBindingCache` swapped in by a reload at `t3` after the binding was
/// dropped at `t2` (matching Go `loadFromStore` writing only to the cache instance it was called on).
#[tokio::test]
async fn d132_s3_stale_preload_does_not_resurrect_dropped_binding_after_reload() {
    let _g = BIND_TEST_GLOBAL_LOCK.lock().await;

    struct GatedVersionStore {
        inner: Arc<common::MvccStore>,
        gate: parking_lot::Mutex<Option<(Arc<tokio::sync::Notify>, Arc<tokio::sync::Notify>)>>,
    }

    impl tidb_kv::kv::Storage for GatedVersionStore {
        fn begin<'a>(
            &'a self,
            opts: &'a [tidb_kv::kv::TxnOption],
        ) -> tidb_kv::kv::KvFuture<'a, Box<dyn tidb_kv::kv::Transaction>> {
            self.inner.begin(opts)
        }
        fn get_snapshot(&self, ver: tidb_kv::version::Version) -> Arc<dyn tidb_kv::kv::Snapshot> {
            self.inner.get_snapshot(ver)
        }
        fn get_client(&self) -> Arc<dyn tidb_kv::kv::Client> {
            self.inner.get_client()
        }
        fn close(&self) -> Result<(), tidb_base::Error> {
            self.inner.close()
        }
        fn uuid(&self) -> String {
            self.inner.uuid()
        }
        fn current_version<'a>(
            &'a self,
            txn_scope: &'a str,
        ) -> tidb_kv::kv::KvFuture<'a, tidb_kv::version::Version> {
            let gate = self.gate.lock().take();
            let inner = Arc::clone(&self.inner);
            let scope = txn_scope.to_owned();
            Box::pin(async move {
                let ver = inner.current_version(&scope).await?;
                if let Some((entered, release)) = gate {
                    entered.notify_one();
                    release.notified().await;
                }
                Ok(ver)
            })
        }
        fn name(&self) -> String {
            self.inner.name()
        }
        fn describe(&self) -> String {
            self.inner.describe()
        }
        fn get_min_safe_ts(&self, txn_scope: &str) -> u64 {
            self.inner.get_min_safe_ts(txn_scope)
        }
    }

    let t1 = make_time(2026, 3, 5, 1, 0, 1);
    let t2 = make_time(2026, 3, 5, 1, 0, 2);
    let t3 = make_time(2026, 3, 5, 1, 0, 3);
    let (orig_a, dig_a) =
        tidb_parser::normalize_digest_for_binding("SELECT * FROM `test`.`t` WHERE `a` = 1");
    let (orig_b, dig_b) =
        tidb_parser::normalize_digest_for_binding("SELECT * FROM `test`.`t` WHERE `b` = 1");
    let row_a = make_row(
        orig_a.clone(),
        "SELECT /*+ USE_INDEX(t, idx_a) */ * FROM `test`.`t` WHERE `a` = 1",
        "test",
        "enabled",
        t1,
        t1,
        "manual",
        dig_a.string(),
    );
    let row_b = make_row(
        orig_b,
        "SELECT /*+ USE_INDEX(t, idx_b) */ * FROM `test`.`t` WHERE `b` = 1",
        "test",
        "enabled",
        t2,
        t2,
        "manual",
        dig_b.string(),
    );

    let mvcc = Arc::new(common::MvccStore::default());
    mvcc.states.write().push((
        10,
        Arc::new(snapshot_with_bind_info_rows(&[
            (1, row_a.clone()),
            (2, row_b.clone()),
        ])),
    ));
    let gated = Arc::new(GatedVersionStore {
        inner: Arc::clone(&mvcc),
        gate: parking_lot::Mutex::new(None),
    });

    let domain = Arc::new(new_domain_with_lease(
        Arc::clone(&gated) as Arc<dyn tidb_kv::kv::Storage>,
        Duration::from_secs(45),
    ));
    domain.reload_at(10).await.unwrap();

    // Fit only 1 binding -> one of `row_a` / `row_b` is evicted.
    let sample_snap = BindInfoSnapshot::from_rows(vec![row_a.clone()]);
    let one_mem = tidb_domain::calc_bind_cache_kv_mem(
        dig_a.string(),
        &[Arc::clone(&sample_snap.all_bindings()[0])],
    );
    domain
        .bind_info_cache()
        .set_binding_cache_capacity(one_mem + 16);
    domain.reload_bind_info().await.unwrap();
    assert!(domain.bind_info_cache().has_evicted());

    let stmt_a = parse("SELECT * FROM t WHERE a = 99", &ParseOptions::default())
        .unwrap()
        .stmts
        .pop()
        .unwrap();
    let (_, fuzzy_a) = normalize_stmt_for_binding(&stmt_a, "", true).unwrap();
    let stmt_b = parse("SELECT * FROM t WHERE b = 99", &ParseOptions::default())
        .unwrap()
        .stmts
        .pop()
        .unwrap();
    let (_, fuzzy_b) = normalize_stmt_for_binding(&stmt_b, "", true).unwrap();

    let (evicted_digest, evicted_fuzzy, evicted_is_a) = if !domain
        .bind_info_cache()
        .missing_sql_digests(&fuzzy_a)
        .is_empty()
    {
        (dig_a.string().to_owned(), fuzzy_a, true)
    } else {
        (dig_b.string().to_owned(), fuzzy_b, false)
    };

    // Step 1: arm the gate so `preload_evicted_bindings` grabs `ts = 10` (evicted binding still
    // enabled), then pauses before returning.
    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    *gated.gate.lock() = Some((Arc::clone(&entered), Arc::clone(&release)));

    let dom_for_preload = Arc::clone(&domain);
    let fuzzy_for_preload = evicted_fuzzy.clone();
    let preload_task = tokio::spawn(async move {
        dom_for_preload
            .preload_evicted_bindings(&fuzzy_for_preload, 5_000)
            .await
    });
    entered.notified().await;

    // Step 2 & 3: drop the evicted binding at `ts = 20` and complete a reload that swaps in a new
    // `FuzzyBindingCache` without it.
    let dropped_rows = if evicted_is_a {
        let mut row_a_del = row_a.clone();
        row_a_del.status = "deleted".to_owned();
        row_a_del.update_time = t3;
        vec![(1, row_a_del), (2, row_b.clone())]
    } else {
        let mut row_b_del = row_b.clone();
        row_b_del.status = "deleted".to_owned();
        row_b_del.update_time = t3;
        vec![(1, row_a.clone()), (2, row_b_del)]
    };
    mvcc.states
        .write()
        .push((20, Arc::new(snapshot_with_bind_info_rows(&dropped_rows))));
    domain.reload_bind_info().await.unwrap();
    assert!(
        domain
            .list_global_bindings()
            .iter()
            .all(|b| b.sql_digest != evicted_digest),
        "dropped binding must be absent right after reload"
    );

    // Step 4: release the stale `ts = 10` preload; it MUST NOT resurrect the dropped binding!
    release.notify_one();
    let _ = preload_task.await.unwrap();

    assert!(
        domain
            .list_global_bindings()
            .iter()
            .all(|b| b.sql_digest != evicted_digest),
        "stale preload completing after reload must NOT resurrect dropped binding {evicted_digest}"
    );
    assert!(
        matches!(
            domain.sql_binding_candidates(Some(&evicted_digest), Some(&evicted_fuzzy)),
            SqlBindingLookup::None
        ),
        "dropped binding must remain absent from candidates after stale preload finishes"
    );
    domain.close().await;
}

#[tokio::test]
async fn d1329_strict_validator_registration_fails_fast_when_unregistered() {
    let _g = BIND_TEST_GLOBAL_LOCK.lock().await;
    let store = Arc::new(common::MvccStore::default());
    store
        .states
        .write()
        .push((10, Arc::new(snapshot_with_bind_info_rows(&[]))));

    let domain = Arc::new(new_domain_with_lease(
        Arc::clone(&store) as Arc<dyn tidb_kv::kv::Storage>,
        Duration::from_secs(45),
    ));
    domain.reload_at(10).await.unwrap();
    domain.set_require_binding_validator(true);
    domain.set_binding_validator_override(Some(None));

    let err = domain
        .reload_bind_info()
        .await
        .expect_err("strict domain must fail fast when binding validator hook is unregistered");
    assert!(
        err.to_string()
            .contains("binding validator hook is not registered"),
        "unexpected error: {err}"
    );
    let err_full = domain
        .reload_bind_info_full()
        .await
        .expect_err("reload_bind_info_full must also fail fast when hook is unregistered");
    assert!(
        err_full
            .to_string()
            .contains("binding validator hook is not registered"),
        "unexpected error: {err_full}"
    );
    assert!(!domain.bind_info_cache().is_loaded());
    domain.close().await;
}

#[tokio::test]
async fn d1329_invalid_row_advances_last_update_time_keeps_prior_cached_and_skips_preload() {
    use std::collections::HashMap;
    use std::sync::atomic::{AtomicBool, Ordering};
    use tidb_domain::BindingValidationOutcome;
    use tidb_infoschema::InfoSchemaV2;
    use tidb_infoschema::table::TableRef;
    use tidb_sessionctx::context::SqlBindingEntry;

    static REJECT_T_KEEP: AtomicBool = AtomicBool::new(false);
    fn test_validator(
        entry: &SqlBindingEntry,
        _is: Option<&InfoSchemaV2>,
        _by_name: &HashMap<(String, String), TableRef>,
        _by_id: &HashMap<i64, TableRef>,
    ) -> BindingValidationOutcome {
        if entry.bind_sql.contains("t_drop") || entry.bind_sql.contains("bad_hint") {
            return BindingValidationOutcome::Invalid(tidb_base::errors::new(
                "Table 'test.t_drop' doesn't exist",
            ));
        }
        if REJECT_T_KEEP.load(Ordering::SeqCst) && entry.bind_sql.contains("t_keep") {
            return BindingValidationOutcome::Invalid(tidb_base::errors::new(
                "Table 'test.t_keep' doesn't exist",
            ));
        }
        BindingValidationOutcome::Valid
    }

    let _g = BIND_TEST_GLOBAL_LOCK.lock().await;
    REJECT_T_KEEP.store(false, Ordering::SeqCst);

    let store = Arc::new(common::MvccStore::default());
    let t1 = make_time(2026, 3, 1, 10, 0, 0);
    let t2 = make_time(2026, 3, 1, 10, 0, 5);
    let t3 = make_time(2026, 3, 1, 10, 0, 10);

    let (orig_keep, dig_keep) =
        tidb_parser::normalize_digest_for_binding("SELECT * FROM `test`.`t_keep` WHERE `a` = 1");
    let (orig_drop, dig_drop) =
        tidb_parser::normalize_digest_for_binding("SELECT * FROM `test`.`t_drop` WHERE `a` = 1");

    let row_keep_v1 = make_row(
        orig_keep.clone(),
        "SELECT /*+ USE_INDEX(t_keep, idx_a) */ * FROM `test`.`t_keep` WHERE `a` = 1",
        "test",
        "enabled",
        t1,
        t1,
        "manual",
        dig_keep.string(),
    );
    let row_drop = make_row(
        orig_drop.clone(),
        "SELECT /*+ USE_INDEX(t_drop, idx_a) */ * FROM `test`.`t_drop` WHERE `a` = 1",
        "test",
        "enabled",
        t2,
        t2,
        "manual",
        dig_drop.string(),
    );

    store.states.write().push((
        10,
        Arc::new(snapshot_with_bind_info_rows(&[
            (1, row_keep_v1.clone()),
            (2, row_drop.clone()),
        ])),
    ));

    let domain = Arc::new(new_domain_with_lease(
        Arc::clone(&store) as Arc<dyn tidb_kv::kv::Storage>,
        Duration::from_secs(45),
    ));
    domain.set_require_binding_validator(true);
    domain.set_binding_validator_override(Some(Some(test_validator)));
    domain.reload_at(10).await.unwrap();

    // 1. Initial load: `t_drop` is skipped, `t_keep` is cached, and `last_update_time` still
    //    advances to `t2` (the skipped invalid row's update_time, Go global_handle.go:243-247).
    domain.reload_bind_info().await.unwrap();
    let cached = domain.list_global_bindings();
    assert_eq!(cached.len(), 1, "only valid t_keep binding must be cached");
    assert_eq!(cached[0].sql_digest, dig_keep.string());
    assert_eq!(
        domain.bind_info_cache().get_last_update_time().compare(&t2),
        0,
        "skipped invalid row must still advance last_update_time"
    );
    assert_eq!(domain.bind_info_cache().load().raw_enabled_table_count(), 2);
    assert_eq!(domain.bind_info_cache().enabled_count(), 1);
    // Skipped row must NOT enter fuzzy2sql_digests -> never triggers on-demand storage reload.
    let drop_stmt = parse(
        "SELECT * FROM `test`.`t_drop` WHERE `a` = 99",
        &ParseOptions::default(),
    )
    .unwrap()
    .stmts
    .pop()
    .unwrap();
    let (_, drop_fuzzy) = normalize_stmt_for_binding(&drop_stmt, "", true).unwrap();
    assert!(
        domain
            .bind_info_cache()
            .missing_sql_digests(&drop_fuzzy)
            .is_empty(),
        "skipped invalid binding must never register in fuzzy2sql_digests"
    );

    // 2. Incremental reload where a newer row for the SAME `sql_digest` fails validation:
    //    must advance `last_update_time` to `t3` while KEEPING the old cached `v1` binding
    //    (Go global_handle.go:251 `continue` without `RemoveBinding`).
    let row_keep_bad_v2 = make_row(
        orig_keep,
        "SELECT /*+ bad_hint() */ * FROM `test`.`t_keep` WHERE `a` = 1",
        "test",
        "enabled",
        t3,
        t3,
        "manual",
        dig_keep.string(),
    );
    store.states.write().push((
        20,
        Arc::new(snapshot_with_bind_info_rows(&[
            (1, row_keep_v1.clone()),
            (2, row_drop.clone()),
            (3, row_keep_bad_v2),
        ])),
    ));
    domain.reload_bind_info().await.unwrap();
    let cached_after_inc = domain.list_global_bindings();
    assert_eq!(
        cached_after_inc.len(),
        1,
        "incremental invalid update must keep previously cached binding"
    );
    assert_eq!(cached_after_inc[0].bind_sql, row_keep_v1.bind_sql);
    assert_eq!(
        domain.bind_info_cache().get_last_update_time().compare(&t3),
        0,
        "incremental skipped row must still advance last_update_time"
    );

    // 3. Simulate `DROP TABLE t_keep`: periodic incremental reload keeps cached `t_keep`,
    //    whereas `ADMIN RELOAD BINDINGS` (`reload_bind_info_full`) drops it.
    REJECT_T_KEEP.store(true, Ordering::SeqCst);
    domain.reload_bind_info().await.unwrap();
    assert_eq!(
        domain.list_global_bindings().len(),
        1,
        "periodic incremental reload must preserve already-cached binding after DROP TABLE"
    );
    domain.reload_bind_info_full().await.unwrap();
    assert!(
        domain.list_global_bindings().is_empty(),
        "ADMIN RELOAD BINDINGS (full reload) must drop bindings whose tables no longer exist"
    );

    REJECT_T_KEEP.store(false, Ordering::SeqCst);
    domain.close().await;
}

#[tokio::test]
async fn d1329_transient_error_preserves_cache_and_last_update_time_then_recovers() {
    use std::collections::HashMap;
    use std::sync::atomic::{AtomicBool, Ordering};
    use tidb_domain::BindingValidationOutcome;
    use tidb_infoschema::InfoSchemaV2;
    use tidb_infoschema::table::TableRef;
    use tidb_sessionctx::context::SqlBindingEntry;

    struct FlakyStore {
        inner: Arc<common::MvccStore>,
        fail_transient: AtomicBool,
    }
    impl tidb_kv::kv::Storage for FlakyStore {
        fn begin<'a>(
            &'a self,
            opts: &'a [tidb_kv::kv::TxnOption],
        ) -> tidb_kv::kv::KvFuture<'a, Box<dyn tidb_kv::kv::Transaction>> {
            self.inner.begin(opts)
        }
        fn get_snapshot(&self, ver: tidb_kv::version::Version) -> Arc<dyn tidb_kv::kv::Snapshot> {
            self.inner.get_snapshot(ver)
        }
        fn get_client(&self) -> Arc<dyn tidb_kv::kv::Client> {
            self.inner.get_client()
        }
        fn close(&self) -> Result<(), tidb_base::Error> {
            self.inner.close()
        }
        fn uuid(&self) -> String {
            self.inner.uuid()
        }
        fn current_version<'a>(
            &'a self,
            txn_scope: &'a str,
        ) -> tidb_kv::kv::KvFuture<'a, tidb_kv::version::Version> {
            if self.fail_transient.load(Ordering::SeqCst) {
                return Box::pin(async {
                    Err(tidb_base::errors::new("injected PD/TiKV transient timeout"))
                });
            }
            self.inner.current_version(txn_scope)
        }
        fn name(&self) -> String {
            self.inner.name()
        }
        fn describe(&self) -> String {
            self.inner.describe()
        }
        fn get_min_safe_ts(&self, txn_scope: &str) -> u64 {
            self.inner.get_min_safe_ts(txn_scope)
        }
    }

    fn accept_all(
        _entry: &SqlBindingEntry,
        _is: Option<&InfoSchemaV2>,
        _by_name: &HashMap<(String, String), TableRef>,
        _by_id: &HashMap<i64, TableRef>,
    ) -> BindingValidationOutcome {
        BindingValidationOutcome::Valid
    }

    let _g = BIND_TEST_GLOBAL_LOCK.lock().await;
    let mvcc = Arc::new(common::MvccStore::default());
    let t1 = make_time(2026, 3, 2, 10, 0, 0);
    let t2 = make_time(2026, 3, 2, 10, 0, 5);
    let (orig_a, dig_a) =
        tidb_parser::normalize_digest_for_binding("SELECT * FROM `test`.`ta` WHERE `a` = 1");
    let (orig_b, dig_b) =
        tidb_parser::normalize_digest_for_binding("SELECT * FROM `test`.`tb` WHERE `b` = 1");
    let row_a = make_row(
        orig_a,
        "SELECT /*+ USE_INDEX(ta, idx_a) */ * FROM `test`.`ta` WHERE `a` = 1",
        "test",
        "enabled",
        t1,
        t1,
        "manual",
        dig_a.string(),
    );
    let row_b = make_row(
        orig_b,
        "SELECT /*+ USE_INDEX(tb, idx_b) */ * FROM `test`.`tb` WHERE `b` = 1",
        "test",
        "enabled",
        t2,
        t2,
        "manual",
        dig_b.string(),
    );

    mvcc.states.write().push((
        10,
        Arc::new(snapshot_with_bind_info_rows(&[(1, row_a.clone())])),
    ));
    let flaky = Arc::new(FlakyStore {
        inner: Arc::clone(&mvcc),
        fail_transient: AtomicBool::new(false),
    });

    let domain = Arc::new(new_domain_with_lease(
        Arc::clone(&flaky) as Arc<dyn tidb_kv::kv::Storage>,
        Duration::from_secs(45),
    ));
    domain.set_require_binding_validator(true);
    domain.set_binding_validator_override(Some(Some(accept_all)));
    domain.reload_at(10).await.unwrap();
    domain.reload_bind_info().await.unwrap();
    assert_eq!(domain.list_global_bindings().len(), 1);
    assert_eq!(
        domain.bind_info_cache().get_last_update_time().compare(&t1),
        0
    );

    // Inject transient TiKV/PD error while a newer binding (`row_b` at `t2`) exists in storage:
    // reload must fail, preserve `row_a`, and NOT advance `last_update_time`.
    mvcc.states.write().push((
        20,
        Arc::new(snapshot_with_bind_info_rows(&[(1, row_a), (2, row_b)])),
    ));
    flaky.fail_transient.store(true, Ordering::SeqCst);
    assert!(
        domain.reload_bind_info().await.is_err(),
        "transient error must abort reload round"
    );
    assert_eq!(
        domain.list_global_bindings().len(),
        1,
        "old cache must remain intact on transient error"
    );
    assert_eq!(
        domain.bind_info_cache().get_last_update_time().compare(&t1),
        0,
        "last_update_time must NOT advance on transient error"
    );

    // Clear transient error: next reload recovers cleanly and loads `row_b`.
    flaky.fail_transient.store(false, Ordering::SeqCst);
    domain.reload_bind_info().await.unwrap();
    assert_eq!(domain.list_global_bindings().len(), 2);
    assert_eq!(
        domain.bind_info_cache().get_last_update_time().compare(&t2),
        0
    );
    domain.close().await;
}

#[tokio::test]
async fn d1329_evicted_binding_invalid_on_storage_reload_clears_fuzzy_index() {
    use std::collections::HashMap;
    use std::sync::atomic::{AtomicBool, Ordering};
    use tidb_domain::BindingValidationOutcome;
    use tidb_infoschema::InfoSchemaV2;
    use tidb_infoschema::table::TableRef;
    use tidb_sessionctx::context::SqlBindingEntry;

    static REJECT_EVICTED: AtomicBool = AtomicBool::new(false);
    static EVICTED_DIGEST_CELL: parking_lot::Mutex<String> = parking_lot::Mutex::new(String::new());
    fn validator(
        entry: &SqlBindingEntry,
        _is: Option<&InfoSchemaV2>,
        _by_name: &HashMap<(String, String), TableRef>,
        _by_id: &HashMap<i64, TableRef>,
    ) -> BindingValidationOutcome {
        if REJECT_EVICTED.load(Ordering::SeqCst) && entry.sql_digest == *EVICTED_DIGEST_CELL.lock()
        {
            return BindingValidationOutcome::Invalid(tidb_base::errors::new(
                "Table 'test.evicted_t' doesn't exist",
            ));
        }
        BindingValidationOutcome::Valid
    }

    let _g = BIND_TEST_GLOBAL_LOCK.lock().await;
    REJECT_EVICTED.store(false, Ordering::SeqCst);

    let mvcc = Arc::new(common::MvccStore::default());
    let t1 = make_time(2026, 3, 3, 10, 0, 0);
    let t2 = make_time(2026, 3, 3, 10, 0, 1);
    let (orig_a, dig_a) =
        tidb_parser::normalize_digest_for_binding("SELECT * FROM `db_a`.`t_ev` WHERE `k` = 1");
    let (orig_b, dig_b) =
        tidb_parser::normalize_digest_for_binding("SELECT * FROM `db_b`.`t_ev` WHERE `k` = 1");
    let row_a = make_row(
        orig_a,
        "SELECT /*+ USE_INDEX(t_ev, idx_k) */ * FROM `db_a`.`t_ev` WHERE `k` = 1",
        "db_a",
        "enabled",
        t1,
        t1,
        "manual",
        dig_a.string(),
    );
    let row_b = make_row(
        orig_b,
        "SELECT /*+ USE_INDEX(t_ev, idx_k) */ * FROM `db_b`.`t_ev` WHERE `k` = 1",
        "db_b",
        "enabled",
        t2,
        t2,
        "manual",
        dig_b.string(),
    );
    mvcc.states.write().push((
        10,
        Arc::new(snapshot_with_bind_info_rows(&[(1, row_a), (2, row_b)])),
    ));

    let domain = Arc::new(new_domain_with_lease(
        Arc::clone(&mvcc) as Arc<dyn tidb_kv::kv::Storage>,
        Duration::from_secs(45),
    ));
    domain.set_require_binding_validator(true);
    domain.set_binding_validator_override(Some(Some(validator)));
    domain.reload_at(10).await.unwrap();

    // Size cache to hold only 1 binding so `row_a` (older) gets evicted while `row_b` stays.
    let single_mem = {
        domain.reload_bind_info().await.unwrap();
        let all = domain.list_global_bindings();
        assert_eq!(all.len(), 2);
        tidb_domain::calc_bind_cache_kv_mem(dig_b.string(), &[Arc::clone(&all[0])])
    };
    domain
        .bind_info_cache()
        .set_binding_cache_capacity(single_mem + 16);
    domain.reload_bind_info_full().await.unwrap();
    assert!(domain.bind_info_cache().has_evicted());

    let stmt = parse(
        "SELECT * FROM `db_b`.`t_ev` WHERE `k` = 7",
        &ParseOptions::default(),
    )
    .unwrap()
    .stmts
    .pop()
    .unwrap();
    let (_, fuzzy) = normalize_stmt_for_binding(&stmt, "", true).unwrap();
    let missing_before = domain.bind_info_cache().missing_sql_digests(&fuzzy);
    assert_eq!(missing_before, vec![dig_a.string().to_owned()]);

    // Simulate `db_a.t_ev` dropped after eviction: on-demand preload skips invalid `dig_a`
    // and removes `dig_a` from `fuzzy2sql_digests` so subsequent queries do NOT re-read storage.
    *EVICTED_DIGEST_CELL.lock() = dig_a.string().to_owned();
    REJECT_EVICTED.store(true, Ordering::SeqCst);
    let _ = domain.preload_evicted_bindings(&fuzzy, 5_000).await;
    assert!(
        domain
            .bind_info_cache()
            .missing_sql_digests(&fuzzy)
            .is_empty(),
        "invalid evicted binding must be cleared from fuzzy2sql_digests to prevent per-query storage scans"
    );

    REJECT_EVICTED.store(false, Ordering::SeqCst);
    domain.close().await;
}
