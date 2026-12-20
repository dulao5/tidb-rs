//! `SELECT ... FROM t TABLESAMPLE REGIONS()` through the session (`TableSampleExecutor`,
//! `pkg/executor/sample.go`): the rows and result columns are what Go v8.5.8 returns for the
//! same tables, rows and region layout, and the cases of Go's `pkg/executor/sample_test.go`
//! that do not need DDL.
//!
//! The tables are as Go v8.5.8 stores them (`table_sample/*.json`: the `TableInfo` a v8.5.8
//! server returned on its status port, `/schema/test/<table>`, with the update timestamp
//! cleared), after
//!
//! ```text
//! CREATE TABLE t (a INT); INSERT INTO t VALUES (0), (1000), (2000);
//! ALTER TABLE t ADD COLUMN b VARCHAR(255) NOT NULL DEFAULT 'abc';
//! ALTER TABLE t ADD COLUMN c INT AS (a + 1);
//! CREATE TABLE t4 (id INT PRIMARY KEY, a INT, b VARCHAR(20));   -- rows (id, 10 × id, 'b<id>'), id 1..=100
//! SPLIT TABLE t4 BY (25), (50), (75);
//! CREATE TABLE tp (id INT PRIMARY KEY, a INT) PARTITION BY RANGE (id)
//!     (PARTITION p0 VALUES LESS THAN (50), PARTITION p1 VALUES LESS THAN (MAXVALUE));
//! INSERT INTO tp SELECT id, a FROM t4; SPLIT PARTITION TABLE tp BY (25), (75);
//! CREATE TABLE te (a INT);
//! ```
//!
//! The mock store has the same region boundaries (`MockStore::region_splits`); the rows of
//! `t` are encoded with column `a` only, as Go wrote them before the two `ADD COLUMN`s. The
//! expected rows and column types are those the v8.5.8 server returned (`mysql
//! --column-type-info`).

use super::sbtest_results::{Col, run_text, texts};
use super::*;

use tidb_base::mysql::{
    NoDefaultValueFlag, NotNullFlag, PriKeyFlag, TypeLong, TypeLonglong, TypeVarchar,
};
use tidb_types::datum::{Datum, new_int_datum};

const T_INFO: &str = include_str!("table_sample/t.json");
const T4_INFO: &str = include_str!("table_sample/t4.json");
const TP_INFO: &str = include_str!("table_sample/tp.json");
const TE_INFO: &str = include_str!("table_sample/te.json");

/// The id of the database `test` (the InfoSchema loader sets it on the tables).
const TEST_DB_ID: i64 = 2;
const T_ID: i64 = 112;
const T4_ID: i64 = 116;
const TP_P0_ID: i64 = 119;
const TP_P1_ID: i64 = 120;

fn table_info(json: &str) -> tidb_model::TableInfo {
    let mut t = tidb_model::TableInfo::default();
    t.unmarshal_json(json.as_bytes()).unwrap();
    t.dbid = TEST_DB_ID;
    t
}

/// An InfoSchema with the database `test` holding `tables`.
fn info_schema(tables: Vec<tidb_model::TableInfo>) -> Arc<tidb_infoschema::InfoSchemaV2> {
    use tidb_model::{DBInfo, StatePublic};
    let mut db = DBInfo {
        id: TEST_DB_ID,
        name: tidb_parser::model::CIStr::new("test"),
        state: StatePublic,
        ..Default::default()
    };
    db.deprecated.tables = Some(tables.into_iter().map(Arc::new).collect());
    let mut b = tidb_infoschema::new_builder(None, None, tidb_infoschema::new_data());
    block_on(b.init_with_db_infos(vec![db], vec![], vec![], 1)).unwrap();
    Arc::new(block_on(b.build(1)))
}

fn put_row(store: &MockStore, table_id: i64, handle: i64, row: &[Datum], col_ids: &[i64]) {
    let mut enc = tidb_tablecodec::rowcodec::Encoder::default();
    enc.enable = true;
    let val = tidb_tablecodec::encode_row(None, row, col_ids, None, Some(&mut enc)).unwrap();
    let key = tidb_tablecodec::encode_row_key_with_handle(
        table_id,
        &tidb_kv::Handle::Int(tidb_kv::key::IntHandle(handle)),
    );
    store.rows.lock().insert(key.0, val);
}

fn str_datum(s: &str) -> Datum {
    let mut d = Datum::default();
    d.set_string(s.as_bytes().to_vec(), "utf8mb4_bin".to_owned());
    d
}

fn record_key(table_id: i64, handle: i64) -> Vec<u8> {
    tidb_tablecodec::encode_row_key_with_handle(
        table_id,
        &tidb_kv::Handle::Int(tidb_kv::key::IntHandle(handle)),
    )
    .0
}

/// The store with the rows of the four tables; `regions`: the region layout of the v8.5.8
/// cluster (else a store without a region cache: one range per table).
fn sample_store(regions: bool) -> Arc<MockStore> {
    let store = MockStore::new(10);
    // `t`: the rows (0), (1000), (2000) with `_tidb_rowid` 1, 2, 3, written with column `a` only.
    for (handle, a) in [(1, 0), (2, 1000), (3, 2000)] {
        put_row(&store, T_ID, handle, &[new_int_datum(a)], &[1]);
    }
    for id in 1..=100 {
        put_row(
            &store,
            T4_ID,
            id,
            &[new_int_datum(10 * id), str_datum(&format!("b{id}"))],
            &[2, 3],
        );
        let pid = if id < 50 { TP_P0_ID } else { TP_P1_ID };
        put_row(&store, pid, id, &[new_int_datum(10 * id)], &[2]);
    }
    if regions {
        // SHOW TABLE t4 REGIONS / SHOW TABLE tp REGIONS on the v8.5.8 cluster.
        *store.region_splits.lock() = Some(vec![
            record_key(T4_ID, 25),
            record_key(T4_ID, 50),
            record_key(T4_ID, 75),
            tidb_tablecodec::tablecodec::gen_table_record_prefix(TP_P0_ID).0,
            record_key(TP_P0_ID, 25),
            record_key(TP_P0_ID, 75),
            tidb_tablecodec::tablecodec::gen_table_record_prefix(TP_P1_ID).0,
            record_key(TP_P1_ID, 25),
            record_key(TP_P1_ID, 75),
        ]);
    }
    store
}

fn sample_session(store: &Arc<MockStore>, tables: Vec<tidb_model::TableInfo>) -> Session {
    tidb_sessionctx::variable::tidb_vars::EnableMDL.store(true, SeqCst);
    let mut s = session(store);
    s.set_domain_info_schema(info_schema(tables));
    s.vars_mut().current_db = "test".to_owned();
    s
}

fn all_tables() -> Vec<tidb_model::TableInfo> {
    vec![
        table_info(T_INFO),
        table_info(T4_INFO),
        table_info(TP_INFO),
        table_info(TE_INFO),
    ]
}

/// The executor's fetchers run on the runtime.
fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap()
}

/// A column of `table` in the result: `(type, flen, flag, charset)` as Go's field type.
fn col(name: &str, table: &str, ft: (u8, isize, u32, &str)) -> Col {
    Col {
        name: name.to_owned(),
        org_name: name.to_owned(),
        table: table.to_owned(),
        org_table: table.to_owned(),
        schema: "test".to_owned(),
        tp: ft.0,
        flen: ft.1,
        decimal: 0,
        flag: ft.2,
        charset: ft.3.to_owned(),
    }
}

/// `INT` (Go: type 3, length 11, flags 32768 NUM on the wire).
const INT: (u8, isize, u32, &str) = (TypeLong, 11, 0, "binary");
/// `INT PRIMARY KEY` (Go: flags NOT_NULL PRI_KEY NO_DEFAULT_VALUE NUM).
const INT_PK: (u8, isize, u32, &str) = (
    TypeLong,
    11,
    (NotNullFlag | PriKeyFlag | NoDefaultValueFlag) as u32,
    "binary",
);
/// `t.b VARCHAR(255) NOT NULL` (Go: length 1020, utf8mb4_bin).
const VARCHAR255_NN: (u8, isize, u32, &str) = (TypeVarchar, 255, NotNullFlag as u32, "utf8mb4");
/// `t4.b VARCHAR(20)` (Go: length 80, utf8mb4_bin).
const VARCHAR20: (u8, isize, u32, &str) = (TypeVarchar, 20, 0, "utf8mb4");

/// One statement with its expected columns and rows.
type Case<'a> = (&'a str, Vec<Col>, Vec<Vec<String>>);

fn check(s: &mut Session, cases: Vec<Case<'_>>) {
    for (sql, cols, rows) in cases {
        let (got_cols, got_rows) = run_text(s, sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
        assert_eq!(got_cols, cols, "{sql}");
        assert_eq!(got_rows, rows, "{sql}");
    }
}

/// Go's `TestTableSampleBasic` (the parts without DDL in the middle): an empty table has no
/// sample; a column added after the rows were written has its original default; a virtual
/// generated column is computed; `_tidb_rowid` is decoded from the handle.
#[test]
fn table_sample_basic() {
    let rt = runtime();
    let _enter = rt.enter();
    let store = sample_store(true);
    let mut s = sample_session(&store, all_tables());
    // Go's `_tidb_rowid`: BIGINT NOT NULL PRIMARY KEY, no original table on the wire.
    let rowid = Col {
        name: "_tidb_rowid".to_owned(),
        org_name: "_tidb_rowid".to_owned(),
        table: "t".to_owned(),
        org_table: String::new(),
        schema: "test".to_owned(),
        tp: TypeLonglong,
        flen: 20,
        decimal: 0,
        flag: (NotNullFlag | PriKeyFlag) as u32,
        charset: "binary".to_owned(),
    };
    check(
        &mut s,
        vec![
            (
                "select * from te tablesample regions()",
                vec![col("a", "te", INT)],
                vec![],
            ),
            (
                "select * from t tablesample regions()",
                vec![
                    col("a", "t", INT),
                    col("b", "t", VARCHAR255_NN),
                    col("c", "t", INT),
                ],
                texts(&[&["0", "abc", "1"]]),
            ),
            (
                "select b from t tablesample regions()",
                vec![col("b", "t", VARCHAR255_NN)],
                texts(&[&["abc"]]),
            ),
            (
                "select c from t tablesample regions()",
                vec![col("c", "t", INT)],
                texts(&[&["1"]]),
            ),
            (
                "select c, _tidb_rowid from t tablesample regions()",
                vec![col("c", "t", INT), rowid],
                texts(&[&["1", "1"]]),
            ),
        ],
    );
}

/// Go's `TestTableSampleMultiRegions`: one row per region, with WHERE, ORDER BY / LIMIT, a
/// join of two samples and an aggregate; and `REPEATABLE`, which the REGIONS method ignores.
#[test]
fn table_sample_multi_regions() {
    let rt = runtime();
    let _enter = rt.enter();
    let store = sample_store(true);
    let mut s = sample_session(&store, all_tables());
    let count = Col {
        name: "count(*)".to_owned(),
        org_name: String::new(),
        table: String::new(),
        org_table: String::new(),
        schema: String::new(),
        tp: TypeLonglong,
        flen: 21,
        decimal: 0,
        flag: (NotNullFlag | tidb_base::mysql::BinaryFlag) as u32,
        charset: "binary".to_owned(),
    };
    check(
        &mut s,
        vec![
            (
                "select * from t4 tablesample regions()",
                vec![
                    col("id", "t4", INT_PK),
                    col("a", "t4", INT),
                    col("b", "t4", VARCHAR20),
                ],
                texts(&[
                    &["1", "10", "b1"],
                    &["25", "250", "b25"],
                    &["50", "500", "b50"],
                    &["75", "750", "b75"],
                ]),
            ),
            (
                "select a from t4 tablesample regions() where a > 300",
                vec![col("a", "t4", INT)],
                texts(&[&["500"], &["750"]]),
            ),
            (
                "select id from t4 tablesample regions() order by id desc limit 2",
                vec![col("id", "t4", INT_PK)],
                texts(&[&["75"], &["50"]]),
            ),
            (
                "select a from t4 tablesample regions() order by a limit 1",
                vec![col("a", "t4", INT)],
                texts(&[&["10"]]),
            ),
            (
                "select a from t4 tablesample regions() where id = 1",
                vec![col("a", "t4", INT)],
                texts(&[&["10"]]),
            ),
            (
                "select count(*) from t4 tablesample regions()",
                vec![count.clone()],
                texts(&[&["4"]]),
            ),
            (
                // An uncorrelated subquery runs while the statement is planned.
                "select (select count(*) from t4 tablesample regions()) as c",
                vec![Col {
                    name: "c".to_owned(),
                    flag: tidb_base::mysql::BinaryFlag as u32,
                    ..count.clone()
                }],
                texts(&[&["4"]]),
            ),
            (
                "select b from t4 tablesample regions() repeatable(5) limit 3",
                vec![col("b", "t4", VARCHAR20)],
                texts(&[&["b1"], &["b25"], &["b50"]]),
            ),
        ],
    );
    let (_, rows) = run_text(
        &mut s,
        "select * from t4 tablesample regions(), t4 x tablesample regions()",
    )
    .unwrap();
    assert_eq!(rows.len(), 16);
}

/// A partitioned table: the regions of every partition (`tp`), or of the named partition.
#[test]
fn table_sample_partitioned_table() {
    let rt = runtime();
    let _enter = rt.enter();
    let store = sample_store(true);
    let mut s = sample_session(&store, all_tables());
    let cols = vec![col("id", "tp", INT_PK), col("a", "tp", INT)];
    check(
        &mut s,
        vec![
            (
                "select * from tp tablesample regions()",
                cols.clone(),
                texts(&[&["1", "10"], &["25", "250"], &["50", "500"], &["75", "750"]]),
            ),
            (
                "select * from tp partition (p1) tablesample regions()",
                cols,
                texts(&[&["50", "500"], &["75", "750"]]),
            ),
        ],
    );
}

/// Go's `TestMaxChunkSize`: with `max_chunk_size` 1 every region still gives its row.
#[test]
fn table_sample_max_chunk_size_one() {
    let rt = runtime();
    let _enter = rt.enter();
    let store = sample_store(true);
    let mut s = sample_session(&store, all_tables());
    s.vars_mut().max_chunk_size = 1;
    let (_, rows) = run_text(&mut s, "select * from t4 tablesample regions()").unwrap();
    assert_eq!(rows.len(), 4);
}

/// Go's `TestTableSampleNoSplitTable` and the `store.(tikv.Storage)` assertion failing: a
/// store without a region cache samples the whole table as one range.
#[test]
fn table_sample_without_region_cache() {
    let rt = runtime();
    let _enter = rt.enter();
    let store = sample_store(false);
    let mut s = sample_session(&store, all_tables());
    check(
        &mut s,
        vec![
            (
                "select id from t4 tablesample regions()",
                vec![col("id", "t4", INT_PK)],
                texts(&[&["1"]]),
            ),
            (
                "select id from tp tablesample regions()",
                vec![col("id", "tp", INT_PK)],
                texts(&[&["1"], &["50"]]),
            ),
            (
                "select * from te tablesample regions()",
                vec![col("a", "te", INT)],
                vec![],
            ),
        ],
    );
}

/// `buildTableSample` on a temporary table: a global one has no rows on disk (the empty
/// sampler). A local one stops earlier, in the plan builder's union scan (D06.4 part 2: a
/// local temporary table exists only in the session that created it, which the read-only
/// node never does); Go builds the union scan's child first and returns
/// `TABLESAMPLE clause can not be applied to local temporary tables` from `buildTableSample`.
#[test]
fn table_sample_temporary_tables() {
    let rt = runtime();
    let _enter = rt.enter();
    let store = sample_store(true);
    let mut global = table_info(TE_INFO);
    global.id = 130;
    global.name = tidb_parser::model::CIStr::new("tg");
    global.temp_table_type = tidb_model::TempTableGlobal;
    let mut local = table_info(TE_INFO);
    local.id = 131;
    local.name = tidb_parser::model::CIStr::new("tl");
    local.temp_table_type = tidb_model::TempTableLocal;
    // A row under the global temporary table's ID is never read.
    put_row(&store, 130, 1, &[new_int_datum(7)], &[1]);
    let mut s = sample_session(&store, vec![global, local]);
    let (cols, rows) = run_text(&mut s, "select * from tg tablesample regions()").unwrap();
    assert_eq!(cols, vec![col("a", "tg", INT)]);
    assert!(rows.is_empty());
    let err = run_text(&mut s, "select * from tl tablesample regions()").unwrap_err();
    assert_eq!(err.code(), 1235, "{err}");
    assert!(err.to_string().starts_with("[blocked-by:X]"), "{err}");
}

/// Regression test for #1337: binary `COM_STMT_PREPARE` + `COM_STMT_EXECUTE` on a global
/// temporary table (`TempTableGlobal`) with MDL and prepared plan cache enabled must succeed
/// on the new stack (never returning `blocked-by:D06.3`), emit Go's plan-cache warning
/// `skip prepared plan-cache: query accesses temporary tables is un-cacheable` on both
/// PREPARE and EXECUTE, and skip MDL locking.
#[test]
fn global_temporary_table_binary_prepare_and_execute_warnings() {
    use std::sync::atomic::Ordering::SeqCst;

    let rt = runtime();
    let _enter = rt.enter();
    let store = sample_store(true);
    let mut global = table_info(TE_INFO);
    global.id = 130;
    global.name = tidb_parser::model::CIStr::new("tg");
    global.temp_table_type = tidb_model::TempTableGlobal;
    // A row under the global temporary table's ID is never read.
    put_row(&store, 130, 1, &[new_int_datum(7)], &[1]);

    tidb_sessionctx::variable::tidb_vars::EnableMDL.store(true, SeqCst);
    let mut s = sample_session(&store, vec![global]);
    s.vars_mut().enable_prepared_plan_cache = true;
    s.set_instance_plan_cache(Some(new_test_cache()));

    let expected_warn = "skip prepared plan-cache: query accesses temporary tables is un-cacheable";
    let warn_texts = |s: &Session| -> Vec<String> {
        s.vars()
            .stmt_ctx()
            .get_warnings()
            .into_iter()
            .map(|w| w.err.to_string())
            .collect()
    };

    for sql in [
        "SELECT * FROM tg",
        "SELECT * FROM tg WHERE a > 1",
        "SELECT * FROM tg TABLESAMPLE REGIONS()",
    ] {
        let info =
            block_on(s.prepare_stmt(sql)).unwrap_or_else(|e| panic!("prepare `{sql}` failed: {e}"));
        assert_eq!(info.fields.len(), 1, "{sql}");
        assert_eq!(info.fields[0].column_as_name.o, "a", "{sql}");
        assert_eq!(
            warn_texts(&s),
            vec![expected_warn.to_owned()],
            "PREPARE `{sql}` must emit plan-cache skip warning"
        );
        assert!(
            s.vars_mut().get_related_table_for_mdl().0.lock().is_empty(),
            "PREPARE `{sql}` must not lock MDL for global temporary table"
        );

        let mut rs = block_on(s.execute_prepared_stmt(info.stmt_id, vec![]))
            .unwrap_or_else(|e| panic!("execute `{sql}` failed: {e}"))
            .expect("result set");
        let mut chk = rs.new_chunk().unwrap();
        block_on(rs.next(&mut s, &mut chk)).unwrap();
        assert_eq!(chk.num_rows(), 0, "{sql}");
        block_on(rs.close(&mut s)).unwrap();
        assert!(s.is_idle(), "{sql}: {}", s.state_snapshot());
        assert_eq!(
            warn_texts(&s),
            vec![expected_warn.to_owned()],
            "EXECUTE `{sql}` must emit plan-cache skip warning"
        );
        assert!(
            s.vars_mut().get_related_table_for_mdl().0.lock().is_empty(),
            "EXECUTE `{sql}` must not lock MDL for global temporary table"
        );
    }

    // Explicit transaction reading a global temporary table also skips MDL locking.
    block_on(s.execute_stmt(parse("BEGIN"), "BEGIN")).unwrap();
    let mut rs = block_on(s.execute_stmt(parse("SELECT * FROM tg"), "SELECT * FROM tg"))
        .unwrap()
        .expect("result set");
    let mut chk = rs.new_chunk().unwrap();
    block_on(rs.next(&mut s, &mut chk)).unwrap();
    assert_eq!(chk.num_rows(), 0);
    block_on(rs.close(&mut s)).unwrap();
    assert!(s.vars().in_txn());
    assert!(s.vars_mut().get_related_table_for_mdl().0.lock().is_empty());
    block_on(s.execute_stmt(parse("COMMIT"), "COMMIT")).unwrap();
    assert!(s.is_idle(), "{}", s.state_snapshot());
}
