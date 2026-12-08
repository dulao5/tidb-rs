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
    //    `reload_and_list_global_bindings` must continue decoding BOTH existing and newly created
    //    bindings in the latched initial `+02:00` timezone (NOT `+08:00`).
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

    let after = domain.reload_and_list_global_bindings().await.unwrap();
    assert_eq!(after.len(), 2);
    // Descending order: row_b (update_time = t3 = 01:10 UTC -> 03:10 in +02:00), then row_a.
    assert_eq!(after[0].create_time.string(), b"2026-02-01 03:05:00");
    assert_eq!(after[0].update_time.string(), b"2026-02-01 03:10:00");
    assert_eq!(after[1].create_time.string(), b"2026-02-01 03:00:00");
    assert_eq!(after[1].update_time.string(), b"2026-02-01 03:05:00");
}
