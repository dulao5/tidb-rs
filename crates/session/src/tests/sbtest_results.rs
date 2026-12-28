//! Statements over the sysbench table run through the session (spec
//! `specs/D12.2-basic-executors/spec.md` §6, the regressions of the first port, issue #328):
//! the rows and the result columns of each statement that runs on tidb-rs are what Go
//! v8.5.8 returns, and a statement that cannot run yet falls back before any executor opened.
//!
//! The table is `test.sbtest1` as Go v8.5.8 stores it after
//! `CREATE TABLE sbtest1 (id INT NOT NULL AUTO_INCREMENT, k INT NOT NULL DEFAULT '0',
//! c CHAR(120) NOT NULL DEFAULT '', pad CHAR(60) NOT NULL DEFAULT '', PRIMARY KEY (id),
//! KEY k_1 (k))` (`sbtest1_table_info.json`: the `TableInfo` a v8.5.8 server returned on its
//! status port, `/schema/test/sbtest1`, with the update timestamp cleared), holding the rows
//! `id` 1..=100, `k` = 10 × `id`, `c` = "c<id>", `pad` = "p<id>".
//!
//! The expected columns are the column definitions the same v8.5.8 server (on unistore, the
//! same table and rows) sent for each statement, text and prepared (`COM_STMT_PREPARE` and
//! `COM_STMT_EXECUTE`). The session's result fields are checked here; the wire definition is
//! `ConvertColumnInfo` of them (`crates/server`): the length of a string column is its
//! `flen` times 4 (utf8mb4), of a decimal `flen` + 1 (+ 1 more with decimals), of another
//! type `flen`; an unspecified `flen` is the type's default length, and an unspecified
//! decimal is 31 (`NotFixedDec`).

use super::*;

use tidb_types::datum::{Datum, new_int_datum, new_string_datum};

/// `TableInfo` of `test.sbtest1` (see the module doc).
const SBTEST1_TABLE_INFO: &str = include_str!("sbtest1_table_info.json");

/// Serializes unit tests in this binary that mutate or read the process-global
/// `hook_state::GetExternalTimestamp` slot (including `tidb_domain::new_domain`, which installs
/// a weak-ref closure tied to the test's temporary store, and `SHOW VARIABLES`, which invokes it).
static EXTERNAL_TS_HOOK_LOCK: parking_lot::Mutex<()> = parking_lot::Mutex::new(());

pub(super) struct ExternalTsHookGuard {
    prev: Option<Arc<dyn Fn() -> Result<u64, tidb_base::Error> + Send + Sync>>,
    _lock: parking_lot::MutexGuard<'static, ()>,
}

impl ExternalTsHookGuard {
    pub(super) fn lock_and_install(
        override_fn: Option<Arc<dyn Fn() -> Result<u64, tidb_base::Error> + Send + Sync>>,
    ) -> Self {
        let lock = EXTERNAL_TS_HOOK_LOCK.lock();
        let mut slot = tidb_sessionctx::variable::hook_state::GetExternalTimestamp.write();
        let prev = slot.clone();
        if let Some(f) = override_fn {
            *slot = Some(f);
        }
        Self { prev, _lock: lock }
    }
}

impl Drop for ExternalTsHookGuard {
    fn drop(&mut self) {
        *tidb_sessionctx::variable::hook_state::GetExternalTimestamp.write() = self.prev.take();
    }
}

/// The id of the database `test` (the InfoSchema loader sets it on the table).
const TEST_DB_ID: i64 = 2;

/// The sysbench table's `TableInfo`.
fn sbtest1_table_info() -> tidb_model::TableInfo {
    let mut t = tidb_model::TableInfo::default();
    t.unmarshal_json(SBTEST1_TABLE_INFO.as_bytes()).unwrap();
    t.dbid = TEST_DB_ID;
    t
}

/// An InfoSchema with `test.sbtest1` of [`SBTEST1_TABLE_INFO`].
fn sysbench_info_schema() -> Arc<tidb_infoschema::InfoSchemaV2> {
    info_schema_with_sbtest1(sbtest1_table_info())
}

/// An InfoSchema with the database `test` holding `table` (a variant of `sbtest1`).
fn info_schema_with_sbtest1(table: tidb_model::TableInfo) -> Arc<tidb_infoschema::InfoSchemaV2> {
    use tidb_model::{DBInfo, StatePublic};
    let mut db = DBInfo {
        id: TEST_DB_ID,
        name: tidb_parser::model::CIStr::new("test"),
        state: StatePublic,
        ..Default::default()
    };
    db.deprecated.tables = Some(vec![Arc::new(table)]);
    let mut b = tidb_infoschema::new_builder(None, None, tidb_infoschema::new_data());
    block_on(b.init_with_db_infos(vec![db], vec![], vec![], 1)).unwrap();
    Arc::new(block_on(b.build(1)))
}

/// Puts the row `(id, 10 × id, "c<id>", "p<id>")` and its secondary index `k_1` (index id 1)
/// entry `(k, id)` into the mock store.
fn put_sbtest1_row(store: &MockStore, table_id: i64, id: i64) {
    let mut enc = tidb_tablecodec::rowcodec::Encoder::default();
    enc.enable = true;
    let mut c = Datum::default();
    c.set_string(format!("c{id}").into_bytes(), "utf8mb4_bin".to_owned());
    let mut pad = Datum::default();
    pad.set_string(format!("p{id}").into_bytes(), "utf8mb4_bin".to_owned());
    let k_val = id.wrapping_mul(10);
    let row = [new_int_datum(k_val), c, pad];
    let val = tidb_tablecodec::encode_row(None, &row, &[2, 3, 4], None, Some(&mut enc)).unwrap();
    let key = tidb_tablecodec::encode_row_key_with_handle(
        table_id,
        &tidb_kv::Handle::Int(tidb_kv::key::IntHandle(id)),
    );
    let mut idx_val = Vec::new();
    tidb_codec::codec::encode_key(
        &tidb_base::gostd::time::utc(),
        &mut idx_val,
        &[new_int_datum(k_val), new_int_datum(id)],
    )
    .unwrap();
    let idx_key = tidb_tablecodec::encode_index_seek_key(table_id, 1, &idx_val);
    let mut rows = store.rows.lock();
    rows.insert(key.0, val);
    rows.insert(idx_key.0, vec![b'0']);
}

/// A session over a mock store with the sysbench table and its 100 rows; the prepared plan
/// cache is off.
pub(super) fn sysbench_session() -> (Arc<MockStore>, Session) {
    let store = MockStore::new(10);
    let table_id = sbtest1_table_info().id;
    for id in 1..=100 {
        put_sbtest1_row(&store, table_id, id);
    }
    tidb_sessionctx::variable::tidb_vars::EnableMDL.store(true, SeqCst);
    let mut s = session(&store);
    s.set_domain_info_schema(sysbench_info_schema());
    s.vars_mut().current_db = "test".to_owned();
    s.vars_mut().session_plan_cache_size = 100;
    (store, s)
}

/// [`sysbench_session`] with the prepared plan cache on (Go's default) over a fresh instance
/// cache, so that the second EXECUTE of a statement reuses the plan of the first.
fn sysbench_cached_session() -> (Arc<MockStore>, Session) {
    let (store, mut s) = sysbench_session();
    s.vars_mut().enable_prepared_plan_cache = true;
    s.set_instance_plan_cache(Some(new_test_cache()));
    (store, s)
}

/// A result column as the session describes it: name, original name (empty for an
/// expression), table alias, table, database; type, flen, decimal, flag and charset of its
/// field type.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Col {
    pub(super) name: String,
    pub(super) org_name: String,
    pub(super) table: String,
    pub(super) org_table: String,
    pub(super) schema: String,
    pub(super) tp: u8,
    pub(super) flen: isize,
    pub(super) decimal: isize,
    pub(super) flag: u32,
    pub(super) charset: String,
}

pub(super) fn col_of(f: &tidb_executor::glue::ResultField) -> Col {
    let t = &f.column_type;
    Col {
        name: f.column_as_name.o.clone(),
        org_name: if f.empty_org_name {
            String::new()
        } else {
            f.column_name.o.clone()
        },
        table: f.table_as_name.o.clone(),
        org_table: f.table_name.o.clone(),
        schema: f.db_name.o.clone(),
        tp: t.get_type(),
        flen: t.get_flen(),
        decimal: t.get_decimal(),
        flag: t.get_flag() as u32,
        charset: t.get_charset().to_owned(),
    }
}

/// The rows of a record set as text (NULL as "NULL"), every row of every chunk.
pub(super) fn rows_of(s: &mut Session, rs: &mut crate::ExecStmtResult) -> Vec<Vec<String>> {
    let fields = rs.fields(s).unwrap();
    let mut out = Vec::new();
    let mut chk = rs.new_chunk().unwrap();
    loop {
        block_on(rs.next(s, &mut chk)).unwrap();
        if chk.num_rows() == 0 {
            return out;
        }
        for i in 0..chk.num_rows() {
            let row = chk.get_row(i);
            let mut r = Vec::new();
            for (j, f) in fields.iter().enumerate() {
                let d = row.get_datum(j, &f.column_type);
                r.push(datum_text(&d));
            }
            out.push(r);
        }
    }
}

/// The column `c` as Go v8.5.8 describes it: `CHAR(120) NOT NULL`, utf8mb4 (wire: charset
/// 46, length 480, type 254, flags 1, decimals 0).
fn col_c() -> Col {
    Col {
        name: "c".to_owned(),
        org_name: "c".to_owned(),
        table: "sbtest1".to_owned(),
        org_table: "sbtest1".to_owned(),
        schema: "test".to_owned(),
        tp: tidb_base::mysql::TypeString,
        flen: 120,
        decimal: 0,
        flag: tidb_base::mysql::NotNullFlag as u32,
        charset: "utf8mb4".to_owned(),
    }
}

/// An expression column named `name` (no original name, table or database).
fn expr_col(name: &str, tp: u8, flen: isize, decimal: isize, flag: u32, charset: &str) -> Col {
    Col {
        name: name.to_owned(),
        org_name: String::new(),
        table: String::new(),
        org_table: String::new(),
        schema: String::new(),
        tp,
        flen,
        decimal,
        flag,
        charset: charset.to_owned(),
    }
}

/// An integer literal or integer arithmetic of `flen` digits: `BIGINT NOT NULL BINARY`
/// (wire: charset 63, length `flen`, type 8, flags 129, decimals 0).
fn int_col(name: &str, flen: isize) -> Col {
    use tidb_base::mysql::{BinaryFlag, NotNullFlag, TypeLonglong};
    expr_col(
        name,
        TypeLonglong,
        flen,
        0,
        (NotNullFlag | BinaryFlag) as u32,
        "binary",
    )
}

/// The result of a statement that ran: its columns and its rows.
pub(super) type Ran = (Vec<Col>, Vec<Vec<String>>);

/// Runs a text query to the end.
pub(super) fn run_text(s: &mut Session, sql: &str) -> Result<Ran, Error> {
    let mut rs = block_on(s.execute_stmt(parse(sql), sql))?.expect("a result set");
    let cols = rs.fields(s).unwrap().iter().map(col_of).collect();
    let rows = rows_of(s, &mut rs);
    block_on(rs.close(s)).unwrap();
    assert!(s.is_idle(), "{sql}: {}", s.state_snapshot());
    Ok((cols, rows))
}

/// Reads every row of `rs` as strings (`NULL` as `"NULL"`).
pub(super) fn rows_of_public(s: &mut Session, rs: &mut crate::ExecStmtResult) -> Vec<Vec<String>> {
    rows_of(s, rs)
}

/// Runs an EXECUTE of a prepared statement to the end.
fn run_prepared(s: &mut Session, stmt_id: u32, params: Vec<Datum>) -> Result<Ran, Error> {
    let mut rs = block_on(s.execute_prepared_stmt(stmt_id, params))?.expect("a result set");
    let cols = rs.fields(s).unwrap().iter().map(col_of).collect();
    let rows = rows_of(s, &mut rs);
    block_on(rs.close(s)).unwrap();
    assert!(s.is_idle(), "{}", s.state_snapshot());
    Ok((cols, rows))
}

pub(super) fn texts(rows: &[&[&str]]) -> Vec<Vec<String>> {
    rows.iter()
        .map(|r| r.iter().map(|v| (*v).to_owned()).collect())
        .collect()
}

/// A projection over a point get reads the columns it projects (the panic of the first
/// port: `index out of range [0] with length 0` in `GoSlice::i64_at`, a dropped connection
/// on the text protocol and error 1105 on the binary one).
///
/// Go plans each of these as a projection over `Point_Get`, whose schema also holds `id`
/// (the column of the access condition) before `c`. The first port ran before the
/// projection's own `ResolveIndices` (D10.9, the column index resolution) was ported: the
/// projection's column references kept index 0 and read the integer column `id` as the
/// string `c`, whose offsets a fixed-length column does not have. Resolving the indices (now
/// on main) makes each reference point at its column; these statements pin it, also for
/// literals of every kind beside a column and for a range that is one point (`BETWEEN 5 AND
/// 5`, planned as a point get).
#[test]
fn projection_over_point_get_reads_its_columns() {
    use tidb_base::mysql::{BinaryFlag, NotNullFlag, TypeVarString, UnsignedFlag};
    let (_store, mut s) = sysbench_session();
    let u64_col = expr_col(
        "18446744073709551615",
        tidb_base::mysql::TypeLonglong,
        20,
        0,
        (NotNullFlag | BinaryFlag | UnsignedFlag) as u32,
        "binary",
    );
    // Go: charset 46, length 4 (1 × 4), type 253, flags 1, decimals 31.
    let x_col = expr_col("x", TypeVarString, 1, -1, NotNullFlag as u32, "utf8mb4");
    let cases: Vec<(&str, Ran)> = vec![
        (
            "SELECT c FROM sbtest1 WHERE id = 1",
            (vec![col_c()], texts(&[&["c1"]])),
        ),
        (
            "SELECT 1, c FROM sbtest1 WHERE id = 1",
            (vec![int_col("1", 1), col_c()], texts(&[&["1", "c1"]])),
        ),
        (
            "SELECT 18446744073709551615, c FROM sbtest1 WHERE id=1",
            (
                vec![u64_col, col_c()],
                texts(&[&["18446744073709551615", "c1"]]),
            ),
        ),
        (
            "SELECT 'x', c FROM sbtest1 WHERE id=1",
            (vec![x_col, col_c()], texts(&[&["x", "c1"]])),
        ),
        // Go: `1 + 1` style integer arithmetic, length 20.
        (
            "SELECT id + 1 FROM sbtest1 WHERE id = 1",
            (vec![int_col("id + 1", 20)], texts(&[&["2"]])),
        ),
        (
            "SELECT c FROM sbtest1 WHERE id BETWEEN 5 AND 5",
            (vec![col_c()], texts(&[&["c5"]])),
        ),
        (
            "SELECT c FROM sbtest1 WHERE id BETWEEN 0 AND 0",
            (vec![col_c()], vec![]),
        ),
        (
            "SELECT c FROM sbtest1 WHERE id='33'",
            (vec![col_c()], texts(&[&["c33"]])),
        ),
    ];
    for (sql, (cols, rows)) in cases {
        let (got_cols, got_rows) = run_text(&mut s, sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
        assert_eq!(got_cols, cols, "{sql}");
        assert_eq!(got_rows, rows, "{sql}");
    }
}

/// The prepared form of the projection over a point get, `SELECT ?, c FROM sbtest1 WHERE
/// id=?` (sysbench's shape), with the plan cache on: the first EXECUTE optimizes, the
/// second reuses the plan with other parameters, and both read their columns. The column of
/// `?` follows the parameter, as in Go: at PREPARE `VARCHAR` (charset 46, length 5, type 253,
/// flags 0, decimals 31), at EXECUTE an integer gives `BIGINT NOT NULL BINARY` (charset 63,
/// length 20, type 8, flags 129, decimals 0) and a string `VARCHAR NOT NULL` (charset 46,
/// length 5, type 253, flags 1, decimals 31).
#[test]
fn prepared_projection_over_point_get_reads_its_columns() {
    use tidb_base::mysql::{BinaryFlag, NotNullFlag, TypeLonglong, TypeVarString};
    let (_store, mut s) = sysbench_cached_session();
    let sql = "SELECT ?, c FROM sbtest1 WHERE id=?";
    let info = block_on(s.prepare_stmt(sql)).unwrap();
    let prepared: Vec<Col> = info.fields.iter().map(col_of).collect();
    let param_col =
        |tp, flen, decimal, flag, charset| expr_col("?", tp, flen, decimal, flag, charset);
    assert_eq!(
        prepared,
        vec![param_col(TypeVarString, -1, -1, 0, "utf8mb4"), col_c()]
    );

    let int_param = param_col(
        TypeLonglong,
        -1,
        0,
        (NotNullFlag | BinaryFlag) as u32,
        "binary",
    );
    let str_param = param_col(TypeVarString, -1, -1, NotNullFlag as u32, "utf8mb4");
    let int = new_int_datum;
    let cases: Vec<(Vec<Datum>, Col, Vec<Vec<String>>)> = vec![
        (
            vec![int(7), int(1)],
            int_param.clone(),
            texts(&[&["7", "c1"]]),
        ),
        (vec![int(8), int(42)], int_param, texts(&[&["8", "c42"]])),
        (
            vec![new_string_datum("x"), int(3)],
            str_param,
            texts(&[&["x", "c3"]]),
        ),
        (vec![int(9), int(101)], int_col("?", -1), vec![]),
    ];
    for (params, col, rows) in cases {
        let what = format!("{sql} {params:?}");
        let (cols, got) =
            run_prepared(&mut s, info.stmt_id, params).unwrap_or_else(|e| panic!("{what}: {e}"));
        assert_eq!(cols, vec![col, col_c()], "{what}");
        assert_eq!(got, rows, "{what}");
    }
    s.drop_prepared_stmt(info.stmt_id).unwrap();
    s.clean_closed_prepared_stmts();
}

/// A projection whose input is estimated at a chunk or more runs in parallel (a fetcher and
/// workers on the runtime, `ProjectionExec.prepare`): the sysbench point select of
/// `id = -9223372036854775808` is estimated at a third of the pseudo table's rows, so its
/// projection over the point get is parallel here, and reads its column like the
/// unparallel one. The point get finds the one row stored at that id.
#[test]
fn parallel_projection_over_point_get_reads_its_columns() {
    let (store, mut s) = sysbench_session();
    put_sbtest1_row(&store, sbtest1_table_info().id, i64::MIN);
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let sql = "SELECT c FROM sbtest1 WHERE id=-9223372036854775808";
    let (cols, rows) = rt.block_on(async {
        let mut rs = s
            .execute_stmt(parse(sql), sql)
            .await
            .unwrap()
            .expect("a result set");
        let fields = rs.fields(&s).unwrap();
        let mut rows = Vec::new();
        let mut chk = rs.new_chunk().unwrap();
        loop {
            rs.next(&mut s, &mut chk).await.unwrap();
            if chk.num_rows() == 0 {
                break;
            }
            for i in 0..chk.num_rows() {
                rows.push(vec![datum_text(
                    &chk.get_row(i).get_datum(0, &fields[0].column_type),
                )]);
            }
        }
        rs.close(&mut s).await.unwrap();
        (fields.iter().map(col_of).collect::<Vec<_>>(), rows)
    });
    assert_eq!(cols, vec![col_c()]);
    assert_eq!(rows, texts(&[&["c-9223372036854775808"]]));
    assert!(s.is_idle(), "{}", s.state_snapshot());
}

/// Statements without a table, and empty results over the table dual, with Go's rows and
/// column types: `SELECT 1` and `SELECT 1 LIMIT 1` (a projection over the dual, and a limit),
/// `LIMIT 0` and `WHERE 1 = 0` (no row), `BETWEEN 60 AND 50` (Go: a projection over
/// `TableDual`, no row). Go's wire lengths: `-42` 3, `1 + 1` 20, `1.5` 6 (`flen` 4, + 1 for
/// the sign and + 1 for the point).
#[test]
fn constant_and_empty_results() {
    use tidb_base::mysql::{BinaryFlag, NotNullFlag, TypeNewDecimal};
    let (_store, mut s) = sysbench_session();
    let one = || int_col("1", 1);
    let decimal = expr_col(
        "1.5",
        TypeNewDecimal,
        4,
        1,
        (NotNullFlag | BinaryFlag) as u32,
        "binary",
    );
    let cases: Vec<(&str, Ran)> = vec![
        ("SELECT 1", (vec![one()], texts(&[&["1"]]))),
        ("SELECT -42", (vec![int_col("-42", 3)], texts(&[&["-42"]]))),
        (
            "SELECT 1, 2, 3",
            (
                vec![one(), int_col("2", 1), int_col("3", 1)],
                texts(&[&["1", "2", "3"]]),
            ),
        ),
        (
            "SELECT 1 + 1",
            (vec![int_col("1 + 1", 20)], texts(&[&["2"]])),
        ),
        ("SELECT 1.5", (vec![decimal], texts(&[&["1.5"]]))),
        ("SELECT 1 LIMIT 1", (vec![one()], texts(&[&["1"]]))),
        ("SELECT 1 LIMIT 0", (vec![one()], vec![])),
        ("SELECT 1 FROM DUAL WHERE 1 = 0", (vec![one()], vec![])),
        (
            "SELECT c FROM sbtest1 WHERE id BETWEEN 60 AND 50",
            (vec![col_c()], vec![]),
        ),
    ];
    for (sql, (cols, rows)) in cases {
        let (got_cols, got_rows) = run_text(&mut s, sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
        assert_eq!(got_cols, cols, "{sql}");
        assert_eq!(got_rows, rows, "{sql}");
    }
}

/// #1640: `NULLIF(a, b)` compared as REAL has the wider decimal that Go's comparison gives `a`;
/// another comparison type and a column keep the type of `a`.
#[test]
fn nullif_result_type_follows_a_real_comparison() {
    use tidb_base::mysql::{TypeLonglong, TypeNewDecimal};
    let rt = multi_thread_runtime();
    let _enter = rt.enter();
    let (_store, mut s) = sysbench_session();
    let d = TypeNewDecimal;
    for (expr, tp, decimal, want) in [
        (
            "NULLIF(77.15, PI())",
            d,
            30,
            "77.150000000000000000000000000000",
        ),
        (
            "NULLIF(77.15, 'a')",
            d,
            30,
            "77.150000000000000000000000000000",
        ),
        (
            "NULLIF(-77.15, 1e0)",
            d,
            30,
            "-77.150000000000000000000000000000",
        ),
        (
            "NULLIF(77.15, 1e0) + 1",
            d,
            30,
            "78.150000000000000000000000000000",
        ),
        (
            "NULLIF(12345678901234567890123456789012345678901.5, 1e0)",
            d,
            22,
            "12345678901234567890123456789012345678901.5000000000000000000000",
        ),
        (
            "AVG(NULLIF(77.15, PI()))",
            d,
            34,
            "77.1500000000000000000000000000000000",
        ),
        ("NULLIF(77.15, 1)", d, 2, "77.15"),
        ("NULLIF(77.15, NULL)", d, 2, "77.15"),
        (
            "NULLIF(77.15, CAST(NULL AS DOUBLE))",
            d,
            30,
            "77.150000000000000000000000000000",
        ),
        ("NULLIF(5, 1e0)", TypeLonglong, 0, "5"),
    ] {
        let sql = format!("SELECT {expr}");
        let (cols, rows) = run_text(&mut s, &sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
        assert_eq!(rows, texts(&[&[want]]), "{sql}");
        let col = &cols[0];
        assert_eq!(
            (cols.len(), col.name.as_str(), col.tp, col.decimal),
            (1, expr, tp, decimal),
            "{sql}"
        );
    }
}

/// #1640: under the plan cache the first argument is a constant over the parameter. Go's
/// vectorised evaluation reads its expression, so the value keeps its own scale although the
/// column is described with the wider one.
#[test]
fn prepared_nullif_over_a_parameter_keeps_the_scale_of_the_value() {
    let rt = multi_thread_runtime();
    let _enter = rt.enter();
    let (_store, mut s) = sysbench_cached_session();
    let info = block_on(s.prepare_stmt("SELECT NULLIF(CAST(? AS DECIMAL(10,2)), 1e0) a")).unwrap();
    for _ in 0..2 {
        let param = tidb_types::datum::new_string_datum("77.15");
        let (cols, rows) = run_prepared(&mut s, info.stmt_id, vec![param]).unwrap();
        assert_eq!(rows, texts(&[&["77.15"]]));
        assert_eq!((cols[0].flen, cols[0].decimal), (48, 30));
    }
}

/// #1640: a sign that uses up the last field of a date string without separators ends the
/// input, so the value is an incorrect datetime (NULL and a warning), not an error.
#[test]
fn date_string_ending_in_a_sign_is_null_with_a_warning() {
    let (_store, mut s) = sysbench_session();
    for (value, tp) in [
        ("1111111111-", "DATE"),
        ("1111111111-", "DATETIME"),
        ("1111111111+", "DATETIME"),
        ("111111-", "DATETIME"),
    ] {
        let sql = format!("SELECT CAST('{value}' AS {tp})");
        let (_, rows) = run_text(&mut s, &sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
        assert_eq!(rows, texts(&[&["NULL"]]), "{sql}");
        let warns: Vec<String> = s
            .vars()
            .stmt_ctx()
            .get_warnings()
            .iter()
            .map(|w| w.err.to_string())
            .collect();
        assert_eq!(
            warns,
            [format!("[types:1292]Incorrect datetime value: '{value}'")],
            "{sql}"
        );
    }
}

/// The explain rows of the process info are rendered when `EXPLAIN FOR CONNECTION` reads them.
/// They must be the rows of the moment the statement started: later statements change the
/// parameters and the redaction setting of the session.
#[test]
fn process_info_explain_rows_are_those_of_the_statement_start() {
    let rt = multi_thread_runtime();
    let _enter = rt.enter();
    let (_store, mut s) = sysbench_cached_session();
    s.set_command_value(tidb_base::mysql::ComQuery);
    let rows_now = |s: &Session| {
        let pi = s.core.sctx.process_info.load_full().unwrap();
        Arc::clone(
            pi.plan_explain_rows
                .as_ref()
                .expect("the last plan is kept"),
        )
    };
    let run = |s: &mut Session, sql: &str| {
        block_on(async {
            if let Some(mut rs) = s.execute_stmt(parse(sql), sql).await? {
                let mut chk = rs.new_chunk()?;
                rs.next(s, &mut chk).await?;
                rs.close(s).await?;
            }
            Ok::<_, tidb_base::Error>(())
        })
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    };
    run(
        &mut s,
        "PREPARE st FROM 'SELECT id + ? FROM sbtest1 WHERE id BETWEEN ? AND ?'",
    );
    run(&mut s, "SET @a = 7, @b = 1, @c = 2");
    run(&mut s, "EXECUTE st USING @a, @b, @c");
    let first = rows_now(&s);
    run(&mut s, "SET @a = 9, @b = 3, @c = 4");
    run(&mut s, "EXECUTE st USING @a, @b, @c");
    let second = rows_now(&s);
    s.vars_mut().enable_redact_log = "ON".to_owned();
    run(&mut s, "SELECT id FROM sbtest1 WHERE id > 95");
    let third = rows_now(&s);
    s.vars_mut().enable_redact_log = "OFF".to_owned();

    // Read only now, after the session moved on.
    let text = |rows: &tidb_sessionctx::session_mgr::PlanExplainRows| {
        assert!(!rows.is_empty());
        let lines = rows.rows().iter().map(|r| r.join(" | "));
        lines.collect::<Vec<String>>()
    };
    let (first, second, third) = (text(&first), text(&second), text(&third));
    assert_eq!(
        first,
        [
            "Projection_4 | 1.00 | root |  | plus(test.sbtest1.id, 7)->Column#5",
            "└─TableReader_6 | 1.00 | root |  | data:TableRangeScan_5",
            "  └─TableRangeScan_5 | 1.00 | cop[tikv] | table:sbtest1 | range:[1,2], keep order:false, stats:pseudo",
        ]
    );
    assert_eq!(
        second,
        [
            "Projection_4 | 1.00 | root |  | plus(test.sbtest1.id, 9)->Column#5",
            "└─TableReader_6 | 1.00 | root |  | data:TableRangeScan_5",
            "  └─TableRangeScan_5 | 1.00 | cop[tikv] | table:sbtest1 | range:[3,4], keep order:false, stats:pseudo",
        ]
    );
    assert_eq!(
        third,
        [
            "TableReader_6 | 3333.33 | root |  | data:TableRangeScan_5",
            "└─TableRangeScan_5 | 3333.33 | cop[tikv] | table:sbtest1 | range:(?,+inf], keep order:false, stats:pseudo",
        ]
    );
}

/// Ranges over the primary key now run end-to-end on tidb-rs (`TableReaderExecutor` +
/// `distsql` + `SortExec` / `TopNExec` / `LimitExec` / `SelectionExec` / `ProjectionExec`),
/// as text queries and as prepared statements (both plan cache miss and plan cache hit with
/// rebuilt ranges), verifying exact rows AND exact column metadata (names, types, flen,
/// decimal, flags, charset) matching Go v8.5.8.
#[test]
fn ranges_run_with_exact_rows_and_column_metadata() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let _enter = rt.enter();
    let (_store, mut s) = sysbench_cached_session();
    let expected_c_rows = |lo: i64, hi: i64| -> Vec<Vec<String>> {
        let start = lo.max(1);
        let end = hi.min(100);
        if start > end {
            return Vec::new();
        }
        (start..=end).map(|id| vec![format!("c{id}")]).collect()
    };
    // Include an empty range (20, 10) followed by a valid range (1, 10): under immutable Arc
    // plans (A3 / R14 / R48, #665), the empty range never mutates the cached PhysicalTableScan
    // ranges, so the next valid EXECUTE still hits the cache with 0 warnings.
    let ranges = [
        (1, 10),
        (-100, 50),
        (20, 10),
        (1, 10),
        (i64::MIN, i64::MAX),
        (5, 104),
        (1, 10),
    ];
    for (lo, hi) in ranges {
        let sql = format!("SELECT c FROM sbtest1 WHERE id BETWEEN {lo} AND {hi}");
        let (cols, rows) = run_text(&mut s, &sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
        assert_eq!(cols, vec![col_c()], "{sql}");
        assert_eq!(rows, expected_c_rows(lo, hi), "{sql}");
    }
    let sql = "SELECT c FROM sbtest1 WHERE id BETWEEN ? AND ?";
    let info = block_on(s.prepare_stmt(sql)).unwrap();
    let prepared_cols: Vec<Col> = info.fields.iter().map(col_of).collect();
    assert_eq!(prepared_cols, vec![col_c()]);
    for (idx, (lo, hi)) in ranges.into_iter().enumerate() {
        let what = format!("{sql} ({lo}, {hi})");
        let (cols, rows) = run_prepared(
            &mut s,
            info.stmt_id,
            vec![new_int_datum(lo), new_int_datum(hi)],
        )
        .unwrap_or_else(|e| panic!("{what}: {e}"));
        assert_eq!(
            s.vars().found_in_plan_cache,
            idx > 0,
            "{what}: FoundInPlanCache"
        );
        assert_eq!(
            s.vars().stmt_ctx().warning_count(),
            0,
            "{what}: warning_count"
        );
        assert_eq!(cols, prepared_cols, "{what}");
        assert_eq!(rows, expected_c_rows(lo, hi), "{what}");
    }
    s.drop_prepared_stmt(info.stmt_id).unwrap();

    // ORDER BY c (Sort > TableReader > TableRangeScan)
    let order_sql = "SELECT c FROM sbtest1 WHERE id BETWEEN 1 AND 12 ORDER BY c";
    let (cols, rows) = run_text(&mut s, order_sql).unwrap();
    assert_eq!(cols, vec![col_c()]);
    let mut want_ordered: Vec<Vec<String>> = (1..=12).map(|id| vec![format!("c{id}")]).collect();
    want_ordered.sort();
    assert_eq!(rows, want_ordered);

    // ORDER BY id DESC LIMIT 5 (Limit > TableReader > Limit > TableFullScan desc)
    let desc_sql = "SELECT id, c FROM sbtest1 ORDER BY id DESC LIMIT 5";
    let (cols, rows) = run_text(&mut s, desc_sql).unwrap();
    assert_eq!(cols, vec![col_id(), col_c()]);
    let want_desc: Vec<Vec<String>> = (96..=100)
        .rev()
        .map(|id| vec![id.to_string(), format!("c{id}")])
        .collect();
    assert_eq!(rows, want_desc);

    // Full table scan
    let full_sql = "SELECT id, c FROM sbtest1";
    let (cols, rows) = run_text(&mut s, full_sql).unwrap();
    assert_eq!(cols, vec![col_id(), col_c()]);
    assert_eq!(rows.len(), 100);
    assert_eq!(rows[0], vec!["1".to_owned(), "c1".to_owned()]);
    assert_eq!(rows[99], vec!["100".to_owned(), "c100".to_owned()]);
}

/// Single-read covering `IndexReader` queries over `sbtest1` (`KEY k_1 (k)`) and multi-point
/// `OR` grouped-range `IndexReader` queries with `ORDER BY` (`needMergeSort`) execute
/// end-to-end on the Rust stack against the in-memory coprocessor store, checking BOTH exact
/// rows AND exact column metadata across text protocol and `PREPARE`/`EXECUTE` (plan cache
/// miss and hit with varying bounds).
#[test]
fn index_reader_runs_with_exact_rows_and_column_metadata() {
    use tidb_base::mysql::{MultipleKeyFlag, NotNullFlag, PriKeyFlag, TypeLong};
    use tidb_model::{ColumnInfo, DBInfo, IndexColumn, IndexInfo, StatePublic, TableInfo};
    use tidb_parser::model::CIStr;
    use tidb_parser::types::{FieldType, UnspecifiedLength};

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let _enter = rt.enter();
    let (_store, mut s) = sysbench_cached_session();

    let col_k = Col {
        name: "k".to_owned(),
        org_name: "k".to_owned(),
        table: "sbtest1".to_owned(),
        org_table: "sbtest1".to_owned(),
        schema: "test".to_owned(),
        tp: TypeLong,
        flen: 11,
        decimal: 0,
        flag: (NotNullFlag | MultipleKeyFlag) as u32,
        charset: "binary".to_owned(),
    };

    // 1. SELECT k FROM sbtest1 WHERE k BETWEEN ... (text + prepared with plan cache hit/miss).
    let expected_k = |lo: i64, hi: i64| -> Vec<Vec<String>> {
        (1..=100_i64)
            .map(|id| id * 10)
            .filter(|&k| k >= lo && k <= hi)
            .map(|k| vec![k.to_string()])
            .collect()
    };
    let bounds = [(10, 50), (25, 85), (1000, 1000), (2000, 3000), (10, 50)];
    for (lo, hi) in bounds {
        let sql = format!("SELECT k FROM sbtest1 WHERE k BETWEEN {lo} AND {hi}");
        let (cols, rows) = run_text(&mut s, &sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
        assert_eq!(cols, vec![col_k.clone()], "{sql}");
        assert_eq!(rows, expected_k(lo, hi), "{sql}");
    }
    let sql_k = "SELECT k FROM sbtest1 WHERE k BETWEEN ? AND ?";
    let info_k = block_on(s.prepare_stmt(sql_k)).unwrap();
    let prepared_k: Vec<Col> = info_k.fields.iter().map(col_of).collect();
    assert_eq!(prepared_k, vec![col_k.clone()]);
    for (idx, (lo, hi)) in bounds.into_iter().enumerate() {
        let what = format!("{sql_k} ({lo}, {hi})");
        let (cols, rows) = run_prepared(
            &mut s,
            info_k.stmt_id,
            vec![new_int_datum(lo), new_int_datum(hi)],
        )
        .unwrap_or_else(|e| panic!("{what}: {e}"));
        // Equal bounds (1000, 1000) collapse a range predicate into a point range, which causes
        // TiDB's range builder to skip plan-cache reuse for safety; non-point bounds hit cache.
        assert_eq!(
            s.vars().found_in_plan_cache,
            idx > 0 && lo != hi,
            "{what}: FoundInPlanCache"
        );
        assert_eq!(cols, prepared_k, "{what}");
        assert_eq!(rows, expected_k(lo, hi), "{what}");
    }
    s.drop_prepared_stmt(info_k.stmt_id).unwrap();

    // 2. SELECT id, k FROM sbtest1 WHERE k BETWEEN ... (exercises OutputOffsets [1, 0] since
    // index scan schema is [k, id] while output schema is [id, k]).
    let expected_id_k = |lo: i64, hi: i64| -> Vec<Vec<String>> {
        (1..=100_i64)
            .filter(|&id| {
                let k = id * 10;
                k >= lo && k <= hi
            })
            .map(|id| vec![id.to_string(), (id * 10).to_string()])
            .collect()
    };
    let sql_idk = "SELECT id, k FROM sbtest1 WHERE k BETWEEN ? AND ?";
    let info_idk = block_on(s.prepare_stmt(sql_idk)).unwrap();
    let prepared_idk: Vec<Col> = info_idk.fields.iter().map(col_of).collect();
    assert_eq!(prepared_idk, vec![col_id(), col_k.clone()]);
    for (idx, (lo, hi)) in [(10, 30), (950, 1000), (15, 25)].into_iter().enumerate() {
        let what = format!("{sql_idk} ({lo}, {hi})");
        let (cols, rows) = run_prepared(
            &mut s,
            info_idk.stmt_id,
            vec![new_int_datum(lo), new_int_datum(hi)],
        )
        .unwrap_or_else(|e| panic!("{what}: {e}"));
        // Equal bounds (1000, 1000) collapse a range predicate into a point range, which causes
        // TiDB's range builder to skip plan-cache reuse for safety; non-point bounds hit cache.
        assert_eq!(
            s.vars().found_in_plan_cache,
            idx > 0 && lo != hi,
            "{what}: FoundInPlanCache"
        );
        assert_eq!(cols, prepared_idk, "{what}");
        assert_eq!(rows, expected_id_k(lo, hi), "{what}");
    }
    s.drop_prepared_stmt(info_idk.stmt_id).unwrap();

    // 3. SELECT k FROM sbtest1 ORDER BY k LIMIT 3 (and DESC LIMIT 3).
    let (cols, rows) = run_text(&mut s, "SELECT k FROM sbtest1 ORDER BY k LIMIT 3").unwrap();
    assert_eq!(cols, vec![col_k.clone()]);
    assert_eq!(rows, texts(&[&["10"], &["20"], &["30"]]));

    let (cols, rows) = run_text(&mut s, "SELECT k FROM sbtest1 ORDER BY k DESC LIMIT 3").unwrap();
    assert_eq!(cols, vec![col_k]);
    assert_eq!(rows, texts(&[&["1000"], &["990"], &["980"]]));

    // 4. Multi-point OR grouped-range IndexReader with ORDER BY (exercises needMergeSort +
    // NewSortedSelectResults end-to-end on composite secondary index idx_ab (a, b)).
    let mk_int = |id: i64, name: &str, offset: isize, flags: usize| {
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
    };
    let t_idx = TableInfo {
        id: 210,
        dbid: TEST_DB_ID,
        name: CIStr::new("t_idx"),
        columns: Some(vec![
            mk_int(1, "id", 0, NotNullFlag | PriKeyFlag),
            mk_int(2, "a", 1, NotNullFlag | MultipleKeyFlag),
            mk_int(3, "b", 2, NotNullFlag),
        ]),
        indices: Some(vec![Arc::new(IndexInfo {
            id: 1,
            name: CIStr::new("idx_ab"),
            table: CIStr::new("t_idx"),
            columns: Some(vec![
                IndexColumn {
                    name: CIStr::new("a"),
                    offset: 1,
                    length: UnspecifiedLength,
                    ..Default::default()
                },
                IndexColumn {
                    name: CIStr::new("b"),
                    offset: 2,
                    length: UnspecifiedLength,
                    ..Default::default()
                },
            ]),
            state: StatePublic,
            ..Default::default()
        })]),
        pk_is_handle: true,
        state: StatePublic,
        version: 5,
        max_column_id: 3,
        max_index_id: 1,
        ..Default::default()
    };
    let mut db = DBInfo {
        id: TEST_DB_ID,
        name: CIStr::new("test"),
        state: StatePublic,
        ..Default::default()
    };
    db.deprecated.tables = Some(vec![Arc::new(t_idx)]);
    let mut isb = tidb_infoschema::new_builder(None, None, tidb_infoschema::new_data());
    block_on(isb.init_with_db_infos(vec![db], vec![], vec![], 1)).unwrap();
    let is_idx = Arc::new(block_on(isb.build(1)));

    let store_idx = MockStore::new(10);
    // Insert interleaved b values across a = 1 and a = 3 so merge sort across groups is required:
    // a=1: b in {10, 40, 70}; a=3: b in {20, 30, 50}.
    for (id, a, b) in [
        (1_i64, 1_i64, 10_i64),
        (2, 1, 40),
        (3, 1, 70),
        (4, 3, 20),
        (5, 3, 30),
        (6, 3, 50),
    ] {
        let mut encoded = Vec::new();
        tidb_codec::codec::encode_key(
            &tidb_base::gostd::time::utc(),
            &mut encoded,
            &[new_int_datum(a), new_int_datum(b), new_int_datum(id)],
        )
        .unwrap();
        let idx_key = tidb_tablecodec::encode_index_seek_key(210, 1, &encoded);
        store_idx.rows.lock().insert(idx_key.0, vec![b'0']);
    }
    let cache_idx = new_test_cache();
    let mut s_idx = cached_session(&store_idx, is_idx, &cache_idx);
    // Disable index merge (D10.7) via the real system variable so the OR predicate stays on a
    // single composite index scan and exercises grouped-range IndexReader + needMergeSort.
    s_idx
        .vars_mut()
        .set_system_var("tidb_enable_index_merge", "OFF")
        .unwrap();

    // 4a. Multi-point OR grouped-range IndexReader with ORDER BY ASC: verify the compiled plan
    // is Limit > IndexReader > Limit > IndexScan with 2 grouped ranges and non-empty by_items.
    let merge_asc_sql = "SELECT a, b FROM t_idx WHERE (a = 1 OR a = 3) ORDER BY b LIMIT 4";
    {
        use tidb_planner::base::PhysicalPlan;
        use tidb_planner::core::physical_plans::{PhysicalIndexReader, PhysicalIndexScan};
        block_on(s_idx.finish_unfinished_stmt());
        block_on(s_idx.core.prepare_txn_ctx()).unwrap();
        let node = parse(merge_asc_sql);
        reset_context_of_stmt(&mut s_idx.core, &node, merge_asc_sql).unwrap();
        s_idx
            .core
            .txn_manager
            .on_stmt_start(&mut s_idx.core.sctx, Some(&node))
            .unwrap();
        let stmt = tidb_executor::compiler::Compiler
            .compile(&mut s_idx.core, node, merge_asc_sql)
            .unwrap();
        let plan = stmt.plan.as_ref().expect("compiled plan");
        fn find_index_reader(p: &dyn PhysicalPlan) -> Option<&PhysicalIndexReader> {
            if let Some(ir) = p.as_any().downcast_ref::<PhysicalIndexReader>() {
                return Some(ir);
            }
            p.children().iter().find_map(|c| find_index_reader(&**c))
        }
        let ir = find_index_reader(&**plan).expect("expected IndexReader in plan");
        let is = ir.index_plans[0]
            .as_any()
            .downcast_ref::<PhysicalIndexScan>()
            .expect("expected IndexScan inside IndexReader");
        assert_eq!(is.grouped_ranges.len(), 2);
        assert!(!is.by_items.is_empty());
        s_idx.core.rollback_on_error();
        s_idx.core.txn_manager.on_stmt_end();
    }
    let (cols, rows) = run_text(&mut s_idx, merge_asc_sql).unwrap();
    assert_eq!(cols.len(), 2);
    assert_eq!(cols[0].name, "a");
    assert_eq!(cols[1].name, "b");
    assert_eq!(
        rows,
        texts(&[&["1", "10"], &["3", "20"], &["3", "30"], &["1", "40"]])
    );

    // 4b. Multi-point OR grouped-range IndexReader with ORDER BY DESC.
    let merge_desc_sql = "SELECT a, b FROM t_idx WHERE (a = 1 OR a = 3) ORDER BY b DESC LIMIT 3";
    let (cols, rows) = run_text(&mut s_idx, merge_desc_sql).unwrap();
    assert_eq!(cols.len(), 2);
    assert_eq!(rows, texts(&[&["1", "70"], &["3", "50"], &["1", "40"]]));
}

/// `SUM(k)` over a range (sysbench's sum range) now executes end-to-end on tidb-rs
/// (StreamAgg partial+final pushed down to TiKV, single-point `StreamAgg > Projection > Point_Get`,
/// and instance-level plan cache hit with range rebuild) with rows and column metadata matching
/// Go TiDB v8.5.8.
#[test]
fn sum_range_runs() {
    let (_store, mut s) = sysbench_cached_session();
    let expected_sum_col = vec![Col {
        name: "SUM(k)".to_owned(),
        org_name: String::new(),
        table: String::new(),
        org_table: String::new(),
        schema: String::new(),
        tp: tidb_base::mysql::TypeNewDecimal,
        flen: 32,
        decimal: 0,
        flag: tidb_base::mysql::BinaryFlag as u32,
        charset: "binary".to_owned(),
    }];
    // Text queries: multi-row range, single-point range (Point_Get), empty range (NULL).
    for (sql, want_rows) in [
        (
            "SELECT SUM(k) FROM sbtest1 WHERE id BETWEEN 1 AND 10",
            texts(&[&["550"]]),
        ),
        (
            "SELECT SUM(k) FROM sbtest1 WHERE id BETWEEN 5 AND 5",
            texts(&[&["50"]]),
        ),
        (
            "SELECT SUM(k) FROM sbtest1 WHERE id BETWEEN 200 AND 300",
            texts(&[&["NULL"]]),
        ),
    ] {
        let (cols, rows) = run_text(&mut s, sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
        assert_eq!(cols, expected_sum_col, "text cols for {sql}");
        assert_eq!(rows, want_rows, "text rows for {sql}");
    }

    // Prepared statement with instance plan cache ON: miss -> hit (different range) -> hit (same
    // range) -> hit (single point) -> hit (empty range).
    let sql = "SELECT SUM(k) FROM sbtest1 WHERE id BETWEEN ? AND ?";
    let before = s.executed_stmts();
    let info = block_on(s.prepare_stmt(sql)).expect("PREPARE of aggregate succeeds on Rust stack");
    assert_eq!(s.executed_stmts(), before);
    let prepared: Vec<Col> = info.fields.iter().map(col_of).collect();
    assert_eq!(
        prepared, expected_sum_col,
        "PREPARE column metadata for {sql}"
    );
    for (lo, hi, expect_hit, want) in [
        (1, 10, false, "550"),
        (2, 5, true, "140"),
        (1, 10, true, "550"),
        (5, 5, true, "50"),
        (200, 300, true, "NULL"),
    ] {
        let (cols, rows) = run_prepared(
            &mut s,
            info.stmt_id,
            vec![new_int_datum(lo), new_int_datum(hi)],
        )
        .unwrap_or_else(|e| panic!("{sql} ({lo}, {hi}): {e}"));
        assert_eq!(
            s.vars().found_in_plan_cache,
            expect_hit,
            "plan cache hit for {sql} ({lo}, {hi})"
        );
        assert_eq!(
            cols, expected_sum_col,
            "EXECUTE cols for {sql} ({lo}, {hi})"
        );
        assert_eq!(
            rows,
            texts(&[&[want]]),
            "EXECUTE rows for {sql} ({lo}, {hi})"
        );
    }
    s.drop_prepared_stmt(info.stmt_id).unwrap();
    s.clean_closed_prepared_stmts();

    // Also pin PREPARE & EXECUTE metadata + rows for COUNT(*) + MAX(k) against Go TiDB v8.5.8.
    let sql2 = "SELECT COUNT(*), MAX(k) FROM sbtest1 WHERE id BETWEEN ? AND ?";
    let info2 = block_on(s.prepare_stmt(sql2)).expect("PREPARE COUNT(*), MAX(k)");
    let prepared2: Vec<Col> = info2.fields.iter().map(col_of).collect();
    let expected2 = vec![
        Col {
            name: "COUNT(*)".to_owned(),
            org_name: String::new(),
            table: String::new(),
            org_table: String::new(),
            schema: String::new(),
            tp: tidb_base::mysql::TypeLonglong,
            flen: 21,
            decimal: 0,
            flag: (tidb_base::mysql::NotNullFlag | tidb_base::mysql::BinaryFlag) as u32,
            charset: "binary".to_owned(),
        },
        Col {
            name: "MAX(k)".to_owned(),
            org_name: String::new(),
            table: String::new(),
            org_table: String::new(),
            schema: String::new(),
            tp: tidb_base::mysql::TypeLong,
            flen: 11,
            decimal: 0,
            flag: tidb_base::mysql::MultipleKeyFlag as u32,
            charset: "binary".to_owned(),
        },
    ];
    assert_eq!(prepared2, expected2, "PREPARE column metadata for {sql2}");
    let (cols2, rows2) = run_prepared(
        &mut s,
        info2.stmt_id,
        vec![new_int_datum(1), new_int_datum(10)],
    )
    .expect("EXECUTE COUNT(*), MAX(k)");
    assert_eq!(cols2, expected2, "EXECUTE column metadata for {sql2}");
    assert_eq!(rows2, texts(&[&["10", "100"]]));
    s.drop_prepared_stmt(info2.stmt_id).unwrap();
    s.clean_closed_prepared_stmts();
}

/// R27 (#437): Drive real session PREPARE + two EXECUTEs (with plan cache disabled) for
/// statements whose SELECT alias is rewritten inside HAVING/GROUP BY. On Go v8.5.8,
/// `SELECT k+1 AS x FROM sbtest1 GROUP BY k+1 HAVING SUM(x) > 0` fails with ERROR 1055
/// starting on the second EXECUTE due to in-place AST mutation. In tidb-rs, both EXECUTEs
/// now run end-to-end cleanly and return all 100 groups (`11..=1001`).
#[test]
fn prepared_repeated_execute_having_and_group_by_alias_through_session() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let _enter = rt.enter();
    let (_store, mut s) = sysbench_session(); // plan cache OFF
    let mut expected_vals: Vec<i64> = (1..=100).map(|id| id * 10 + 1).collect();
    expected_vals.sort_unstable();
    for sql in [
        "SELECT k+1 AS x FROM sbtest1 GROUP BY k+1 HAVING SUM(x) > 0",
        "SELECT k+1 AS x FROM sbtest1 GROUP BY x HAVING SUM(x) > 0",
    ] {
        let info = block_on(s.prepare_stmt(sql)).unwrap_or_else(|e| panic!("PREPARE {sql}: {e}"));
        let prepared: Vec<Col> = info.fields.iter().map(col_of).collect();
        assert_eq!(prepared.len(), 1);
        assert_eq!(prepared[0].name, "x");
        for run in 1..=2 {
            let (cols, rows) = run_prepared(&mut s, info.stmt_id, vec![])
                .unwrap_or_else(|e| panic!("{sql} (EXECUTE #{run}): {e}"));
            assert_eq!(cols, prepared, "EXECUTE #{run} cols for {sql}");
            let mut got: Vec<i64> = rows.iter().map(|r| r[0].parse::<i64>().unwrap()).collect();
            got.sort_unstable();
            assert_eq!(
                got, expected_vals,
                "EXECUTE #{run} must return all 100 groups without ERROR 1055 for {sql}"
            );
        }
        s.drop_prepared_stmt(info.stmt_id).unwrap();
        s.clean_closed_prepared_stmts();
    }
}

/// Pin PREPARE column metadata for window statements against live Go TiDB v8.5.8 (unistore),
/// including the cross-group #402 case (`LEAD` built before `FIRST_VALUE`, where `LEAD` must
/// be nullable without `NotNullFlag`), and drive real session PREPARE + two EXECUTEs (plan
/// cache OFF) for named windows to verify repeated-EXECUTE idempotence.
#[test]
fn window_prepare_metadata_and_repeated_execute_through_session() {
    let (_store, mut s) = sysbench_session(); // plan cache OFF

    // 1. Plain window query: ROW_NUMBER() + SUM(k) OVER (...).
    let sql_plain =
        "SELECT ROW_NUMBER() OVER (ORDER BY id), SUM(k) OVER (PARTITION BY k) FROM sbtest1";
    let before = s.executed_stmts();
    let info_plain = block_on(s.prepare_stmt(sql_plain)).expect("PREPARE plain window query");
    assert_eq!(s.executed_stmts(), before);
    let cols_plain: Vec<Col> = info_plain.fields.iter().map(col_of).collect();
    assert_eq!(
        cols_plain,
        vec![
            Col {
                name: "ROW_NUMBER() OVER (ORDER BY id)".to_owned(),
                org_name: String::new(),
                table: String::new(),
                org_table: String::new(),
                schema: String::new(),
                tp: tidb_base::mysql::TypeLonglong,
                flen: 21,
                decimal: 0,
                flag: tidb_base::mysql::BinaryFlag as u32,
                charset: "binary".to_owned(),
            },
            Col {
                name: "SUM(k) OVER (PARTITION BY k)".to_owned(),
                org_name: String::new(),
                table: String::new(),
                org_table: String::new(),
                schema: String::new(),
                tp: tidb_base::mysql::TypeNewDecimal,
                flen: 32,
                decimal: 0,
                flag: tidb_base::mysql::BinaryFlag as u32,
                charset: "binary".to_owned(),
            },
        ],
        "PREPARE column metadata for {sql_plain}"
    );
    s.drop_prepared_stmt(info_plain.stmt_id).unwrap();
    s.clean_closed_prepared_stmts();

    // 2. Cross-group #402 case: LEAD's group is built before FIRST_VALUE's group; Go strips
    // NotNullFlag in checkWindowFuncArgs, so LEAD(k, 1, 0) is nullable (flag = BinaryFlag,
    // without NotNullFlag) and FIRST_VALUE(k) has MultipleKeyFlag (without NotNullFlag).
    let sql_cross =
        "SELECT LEAD(k, 1, 0) OVER (ORDER BY k), FIRST_VALUE(k) OVER (ORDER BY id) FROM sbtest1";
    let info_cross = block_on(s.prepare_stmt(sql_cross)).expect("PREPARE cross-group window query");
    let cols_cross: Vec<Col> = info_cross.fields.iter().map(col_of).collect();
    assert_eq!(
        cols_cross,
        vec![
            Col {
                name: "LEAD(k, 1, 0) OVER (ORDER BY k)".to_owned(),
                org_name: String::new(),
                table: String::new(),
                org_table: String::new(),
                schema: String::new(),
                tp: tidb_base::mysql::TypeLonglong,
                flen: 11,
                decimal: 0,
                flag: tidb_base::mysql::BinaryFlag as u32,
                charset: "binary".to_owned(),
            },
            Col {
                name: "FIRST_VALUE(k) OVER (ORDER BY id)".to_owned(),
                org_name: String::new(),
                table: String::new(),
                org_table: String::new(),
                schema: String::new(),
                tp: tidb_base::mysql::TypeLong,
                flen: 11,
                decimal: 0,
                flag: tidb_base::mysql::MultipleKeyFlag as u32,
                charset: "binary".to_owned(),
            },
        ],
        "PREPARE column metadata for {sql_cross}"
    );
    s.drop_prepared_stmt(info_cross.stmt_id).unwrap();
    s.clean_closed_prepared_stmts();

    // 3. Named WINDOW spec: pin PREPARE metadata and drive two real session EXECUTEs (plan cache
    // OFF) to confirm repeated EXECUTE runs end-to-end through WindowExec + ShuffleExec.
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let _enter = rt.enter();
    let sql_named = "SELECT SUM(k) OVER (w ORDER BY id) FROM sbtest1 WINDOW w AS (PARTITION BY k)";
    let info_named = block_on(s.prepare_stmt(sql_named)).expect("PREPARE named window query");
    let cols_named: Vec<Col> = info_named.fields.iter().map(col_of).collect();
    assert_eq!(
        cols_named,
        vec![Col {
            name: "SUM(k) OVER (w ORDER BY id)".to_owned(),
            org_name: String::new(),
            table: String::new(),
            org_table: String::new(),
            schema: String::new(),
            tp: tidb_base::mysql::TypeNewDecimal,
            flen: 32,
            decimal: 0,
            flag: tidb_base::mysql::BinaryFlag as u32,
            charset: "binary".to_owned(),
        }],
        "PREPARE column metadata for {sql_named}"
    );
    let expected_sums: Vec<i64> = (1..=100).map(|id| id * 10).collect();
    for run in 1..=2 {
        let (cols, rows) = run_prepared(&mut s, info_named.stmt_id, vec![])
            .unwrap_or_else(|e| panic!("{sql_named} (EXECUTE #{run}): {e}"));
        assert_eq!(cols, cols_named, "EXECUTE #{run} cols for {sql_named}");
        let mut got: Vec<i64> = rows.iter().map(|r| r[0].parse::<i64>().unwrap()).collect();
        got.sort_unstable();
        assert_eq!(
            got, expected_sums,
            "EXECUTE #{run} must return all 100 window partition sums for {sql_named}"
        );
    }
    s.drop_prepared_stmt(info_named.stmt_id).unwrap();
    s.clean_closed_prepared_stmts();
}

/// End-to-end aggregation (`COUNT`, `MIN`, `MAX`, `AVG`, `GROUP BY`, `HAVING`) and
/// `DISTINCT c ... ORDER BY c` execution on tidb-rs, verifying rows, column metadata,
/// and prepared plan cache hits/rebuilds against Go TiDB v8.5.8 (including `GROUP BY id`
/// with `COUNT(*)`, eliminated via `rewriteCount -> ast.If`).
#[test]
fn aggregates_and_distinct_run() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let _enter = rt.enter();
    let (_store, mut s) = sysbench_cached_session();

    // 1. COUNT(*) over single-row Point_Get.
    let (cols, rows) = run_text(&mut s, "SELECT COUNT(*) FROM sbtest1 WHERE id = 1").unwrap();
    assert_eq!(
        cols,
        vec![Col {
            name: "COUNT(*)".to_owned(),
            org_name: String::new(),
            table: String::new(),
            org_table: String::new(),
            schema: String::new(),
            tp: tidb_base::mysql::TypeLonglong,
            flen: 21,
            decimal: 0,
            flag: (tidb_base::mysql::NotNullFlag | tidb_base::mysql::BinaryFlag) as u32,
            charset: "binary".to_owned(),
        }]
    );
    assert_eq!(rows, texts(&[&["1"]]));

    // 2. MAX(k), MIN(k) over range.
    let (cols, rows) = run_text(
        &mut s,
        "SELECT MAX(k), MIN(k) FROM sbtest1 WHERE id BETWEEN 1 AND 10",
    )
    .unwrap();
    assert_eq!(
        cols,
        vec![
            Col {
                name: "MAX(k)".to_owned(),
                org_name: String::new(),
                table: String::new(),
                org_table: String::new(),
                schema: String::new(),
                tp: tidb_base::mysql::TypeLong,
                flen: 11,
                decimal: 0,
                flag: tidb_base::mysql::MultipleKeyFlag as u32,
                charset: "binary".to_owned(),
            },
            Col {
                name: "MIN(k)".to_owned(),
                org_name: String::new(),
                table: String::new(),
                org_table: String::new(),
                schema: String::new(),
                tp: tidb_base::mysql::TypeLong,
                flen: 11,
                decimal: 0,
                flag: tidb_base::mysql::MultipleKeyFlag as u32,
                charset: "binary".to_owned(),
            },
        ]
    );
    assert_eq!(rows, texts(&[&["100", "10"]]));

    // 3. COUNT(k) and AVG(k) over range.
    let (cols, rows) = run_text(
        &mut s,
        "SELECT COUNT(k), AVG(k) FROM sbtest1 WHERE id BETWEEN 1 AND 10",
    )
    .unwrap();
    assert_eq!(
        cols,
        vec![
            Col {
                name: "COUNT(k)".to_owned(),
                org_name: String::new(),
                table: String::new(),
                org_table: String::new(),
                schema: String::new(),
                tp: tidb_base::mysql::TypeLonglong,
                flen: 21,
                decimal: 0,
                flag: (tidb_base::mysql::NotNullFlag | tidb_base::mysql::BinaryFlag) as u32,
                charset: "binary".to_owned(),
            },
            Col {
                name: "AVG(k)".to_owned(),
                org_name: String::new(),
                table: String::new(),
                org_table: String::new(),
                schema: String::new(),
                tp: tidb_base::mysql::TypeNewDecimal,
                flen: 15,
                decimal: 4,
                flag: tidb_base::mysql::BinaryFlag as u32,
                charset: "binary".to_owned(),
            },
        ]
    );
    assert_eq!(rows, texts(&[&["10", "55.0000"]]));

    // 4. GROUP BY + HAVING + ORDER BY.
    let (cols, rows) = run_text(
        &mut s,
        "SELECT k, COUNT(*), SUM(id) FROM sbtest1 WHERE id BETWEEN 1 AND 5 GROUP BY k HAVING SUM(id) >= 3 ORDER BY k",
    )
    .unwrap();
    assert_eq!(cols.len(), 3);
    assert_eq!(cols[0].name, "k");
    assert_eq!(cols[1].name, "COUNT(*)");
    assert_eq!(cols[2].name, "SUM(id)");
    assert_eq!(
        rows,
        texts(&[&["30", "1", "3"], &["40", "1", "4"], &["50", "1", "5"]])
    );

    // 5. DISTINCT c ... ORDER BY c (sysbench distinct_range): text + prepared (plan cache hit &
    // range rebuild).
    let distinct_sql = "SELECT DISTINCT c FROM sbtest1 WHERE id BETWEEN 1 AND 10 ORDER BY c";
    let (cols, rows) = run_text(&mut s, distinct_sql).unwrap();
    assert_eq!(cols, vec![col_c()], "text cols for {distinct_sql}");
    assert_eq!(
        rows,
        texts(&[
            &["c1"],
            &["c10"],
            &["c2"],
            &["c3"],
            &["c4"],
            &["c5"],
            &["c6"],
            &["c7"],
            &["c8"],
            &["c9"],
        ]),
        "text rows for {distinct_sql}"
    );
    let distinct_ps = "SELECT DISTINCT c FROM sbtest1 WHERE id BETWEEN ? AND ? ORDER BY c";
    let info = block_on(s.prepare_stmt(distinct_ps)).expect("PREPARE DISTINCT");
    let prepared: Vec<Col> = info.fields.iter().map(col_of).collect();
    assert_eq!(prepared, vec![col_c()], "PREPARE cols for {distinct_ps}");
    for (lo, hi, expect_hit, want) in [
        (1, 3, false, texts(&[&["c1"], &["c2"], &["c3"]])),
        (8, 10, true, texts(&[&["c10"], &["c8"], &["c9"]])),
        (200, 300, true, vec![]),
    ] {
        let (cols, rows) = run_prepared(
            &mut s,
            info.stmt_id,
            vec![new_int_datum(lo), new_int_datum(hi)],
        )
        .unwrap_or_else(|e| panic!("{distinct_ps} ({lo}, {hi}): {e}"));
        assert_eq!(
            s.vars().found_in_plan_cache,
            expect_hit,
            "plan cache hit for {distinct_ps} ({lo}, {hi})"
        );
        assert_eq!(
            cols,
            vec![col_c()],
            "EXECUTE cols for {distinct_ps} ({lo}, {hi})"
        );
        assert_eq!(rows, want, "EXECUTE rows for {distinct_ps} ({lo}, {hi})");
    }
    s.drop_prepared_stmt(info.stmt_id).unwrap();
    s.clean_closed_prepared_stmts();

    // 6. GROUP BY PK eliminates the agg via rewriteCount -> ast.If (D08.9) and runs on tidb-rs.
    let pk_cnt_sql =
        "SELECT id, COUNT(*) FROM sbtest1 WHERE id BETWEEN 1 AND 10 GROUP BY id ORDER BY id";
    let (cols, rows) = run_text(&mut s, pk_cnt_sql).unwrap();
    assert_eq!(cols.len(), 2);
    assert_eq!(cols[0].name, "id");
    assert_eq!(cols[1].name, "COUNT(*)");
    let expected: Vec<Vec<String>> = (1..=10)
        .map(|id| vec![id.to_string(), "1".to_owned()])
        .collect();
    assert_eq!(rows, expected);
}

/// The name of an expression column is the text of its select field, as Go v8.5.8 sends it
/// (`buildProjectionFieldNameFromExpressions` takes `SelectField.Text()`), read here from
/// the result fields of the record sets these statements now produce: on the text protocol,
/// at PREPARE, and at EXECUTE when the plan cache misses and when it hits (asserted, as the
/// v8.5.8 server does: `@@last_plan_from_cache` 0, then 1). Before the statement text reached
/// the planner on every path (#361), the text protocol and EXECUTE gave empty names.
/// Leading whitespace and a comment are not part of the field's text
/// (`  /* x */ SELECT 1 + 1` is named `1 + 1` by the same server, on every path). The rows
/// are Go's too.
#[test]
fn record_sets_name_expression_columns_by_their_text() {
    let (_store, mut s) = sysbench_cached_session();
    let names_of = |cols: &[Col]| cols.iter().map(|c| c.name.clone()).collect::<Vec<_>>();
    for (sql, names, rows) in [
        ("SELECT 1", vec!["1"], texts(&[&["1"]])),
        ("SELECT -42", vec!["-42"], texts(&[&["-42"]])),
        (
            "SELECT 1, 2, 3",
            vec!["1", "2", "3"],
            texts(&[&["1", "2", "3"]]),
        ),
        ("SELECT 1 + 1", vec!["1 + 1"], texts(&[&["2"]])),
        ("  /* x */ SELECT 1 + 1", vec!["1 + 1"], texts(&[&["2"]])),
        ("SELECT 1.5", vec!["1.5"], texts(&[&["1.5"]])),
        ("SELECT 1 LIMIT 1", vec!["1"], texts(&[&["1"]])),
        (
            "SELECT id + 1 FROM sbtest1 WHERE id = 1",
            vec!["id + 1"],
            texts(&[&["2"]]),
        ),
        (
            "SELECT 'x', c FROM sbtest1 WHERE id=1",
            vec!["x", "c"],
            texts(&[&["x", "c1"]]),
        ),
    ] {
        let (cols, got) = run_text(&mut s, sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
        assert_eq!(names_of(&cols), names, "text: {sql}");
        assert_eq!(got, rows, "text: {sql}");

        let info = block_on(s.prepare_stmt(sql)).unwrap();
        let prepared: Vec<Col> = info.fields.iter().map(col_of).collect();
        assert_eq!(names_of(&prepared), names, "PREPARE: {sql}");

        for (what, hit) in [("EXECUTE (miss)", false), ("EXECUTE (hit)", true)] {
            let (cols, got) = run_prepared(&mut s, info.stmt_id, vec![])
                .unwrap_or_else(|e| panic!("{what}: {sql}: {e}"));
            assert_eq!(s.vars().found_in_plan_cache, hit, "{what}: {sql}");
            assert_eq!(names_of(&cols), names, "{what}: {sql}");
            assert_eq!(
                cols, prepared,
                "{what}: the columns PREPARE described: {sql}"
            );
            assert_eq!(got, rows, "{what}: {sql}");
        }
        s.drop_prepared_stmt(info.stmt_id).unwrap();
        s.clean_closed_prepared_stmts();
    }
}

/// The column `id` as Go v8.5.8 describes it: `INT NOT NULL AUTO_INCREMENT PRIMARY KEY`
/// (wire: charset 63, length 11, type 3, flags 515, decimals 0).
fn col_id() -> Col {
    use tidb_base::mysql::{AutoIncrementFlag, NotNullFlag, PriKeyFlag, TypeLong};
    Col {
        name: "id".to_owned(),
        org_name: "id".to_owned(),
        table: "sbtest1".to_owned(),
        org_table: "sbtest1".to_owned(),
        schema: "test".to_owned(),
        tp: TypeLong,
        flen: 11,
        decimal: 0,
        flag: (NotNullFlag | PriKeyFlag | AutoIncrementFlag) as u32,
        charset: "binary".to_owned(),
    }
}

/// A multi-threaded runtime for the statements whose plans hold a sort: the sort executors
/// (D12.5) take the parallel path, whose workers are tasks spawned on the runtime the
/// statement runs on.
fn multi_thread_runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap()
}

/// `ORDER BY` over the table dual and over a point get, and `ORDER BY ... LIMIT` (a top-n),
/// on the text protocol: with the parallel sort (#362) and the basic executors both on
/// main, these plans run to the end on tidb-rs. The rows and the columns are what a
/// Go v8.5.8 server (unistore, the same table and rows) returned for each statement; its
/// plans (`EXPLAIN`) are in the comments. Each input holds at most one row, so the order of
/// the rows is fixed and `ORDER BY RAND()` is checked by its rows and columns alone.
#[test]
fn sort_and_top_n_over_dual_and_point_get() {
    let rt = multi_thread_runtime();
    let _rt = rt.enter();
    let (_store, mut s) = sysbench_session();
    let cases: Vec<(&str, Ran)> = vec![
        // Sort > Projection > Point_Get.
        (
            "SELECT c FROM sbtest1 WHERE id = 1 ORDER BY c",
            (vec![col_c()], texts(&[&["c1"]])),
        ),
        // Projection > Sort > Projection > Projection > TableDual.
        (
            "SELECT 1 FROM DUAL ORDER BY RAND()",
            (vec![int_col("1", 1)], texts(&[&["1"]])),
        ),
        // The same plan, no row.
        (
            "SELECT 1 FROM DUAL WHERE 1 = 0 ORDER BY RAND()",
            (vec![int_col("1", 1)], vec![]),
        ),
        // Projection > Sort > Projection > Projection > Point_Get.
        (
            "SELECT c FROM sbtest1 WHERE id = 1 ORDER BY RAND()",
            (vec![col_c()], texts(&[&["c1"]])),
        ),
        // Projection > Projection > Sort > Projection > Projection > Point_Get.
        (
            "SELECT c, k + 1 FROM sbtest1 WHERE id = 7 ORDER BY k + 1",
            (vec![col_c(), int_col("k + 1", 20)], texts(&[&["c7", "71"]])),
        ),
        // Projection > TopN > Point_Get.
        (
            "SELECT c FROM sbtest1 WHERE id = 1 ORDER BY c LIMIT 1",
            (vec![col_c()], texts(&[&["c1"]])),
        ),
        // Projection > TopN > Projection > Projection > TableDual.
        (
            "SELECT 1 AS a FROM DUAL ORDER BY RAND() LIMIT 1",
            (vec![int_col("a", 1)], texts(&[&["1"]])),
        ),
        // Limit > Point_Get (the order is the handle's).
        (
            "SELECT id, c FROM sbtest1 WHERE id = 5 ORDER BY id DESC LIMIT 1",
            (vec![col_id(), col_c()], texts(&[&["5", "c5"]])),
        ),
        // TableDual.
        (
            "SELECT c FROM sbtest1 WHERE id = 1 ORDER BY c LIMIT 0",
            (vec![col_c()], vec![]),
        ),
    ];
    for (sql, (cols, rows)) in cases {
        let (got_cols, got_rows) = run_text(&mut s, sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
        assert_eq!(got_cols, cols, "{sql}");
        assert_eq!(got_rows, rows, "{sql}");
    }
}

/// The prepared forms, with the plan cache on: each EXECUTE's columns, rows and
/// `@@last_plan_from_cache` are the v8.5.8 server's. The point get under a sort or a top-n
/// is cached and reused with other ids (an id with no row reads none); `ORDER BY RAND()` is
/// never cached, and its column follows each EXECUTE's parameter. `LIMIT ?` keys the cached
/// plan by the count, and `LIMIT 0` plans as `TableDual` (not cached, with Go's warning).
#[test]
fn prepared_sort_and_top_n_over_dual_and_point_get() {
    use tidb_base::mysql::{BinaryFlag, NotNullFlag, TypeLonglong, TypeVarString};
    let rt = multi_thread_runtime();
    let _rt = rt.enter();
    let (_store, mut s) = sysbench_cached_session();
    let int = new_int_datum;
    let param = |tp, decimal, flag, charset| expr_col("?", tp, -1, decimal, flag, charset);
    let at_prepare = param(TypeVarString, -1, 0, "utf8mb4");
    let int_param = param(TypeLonglong, 0, (NotNullFlag | BinaryFlag) as u32, "binary");
    let str_param = param(TypeVarString, -1, NotNullFlag as u32, "utf8mb4");
    type Exec = (Vec<Datum>, Vec<Col>, Vec<Vec<String>>, bool);
    let cases: Vec<(&str, Vec<Col>, Vec<Exec>)> = vec![
        (
            "SELECT c FROM sbtest1 WHERE id = ? ORDER BY c",
            vec![col_c()],
            vec![
                (vec![int(1)], vec![col_c()], texts(&[&["c1"]]), false),
                (vec![int(42)], vec![col_c()], texts(&[&["c42"]]), true),
                (vec![int(101)], vec![col_c()], vec![], true),
            ],
        ),
        (
            "SELECT c FROM sbtest1 WHERE id = ? ORDER BY c LIMIT 1",
            vec![col_c()],
            vec![
                (vec![int(1)], vec![col_c()], texts(&[&["c1"]]), false),
                (vec![int(42)], vec![col_c()], texts(&[&["c42"]]), true),
                (vec![int(101)], vec![col_c()], vec![], true),
            ],
        ),
        (
            "SELECT ?, c FROM sbtest1 WHERE id = ? ORDER BY c LIMIT 1",
            vec![at_prepare.clone(), col_c()],
            vec![
                (
                    vec![int(7), int(1)],
                    vec![int_param.clone(), col_c()],
                    texts(&[&["7", "c1"]]),
                    false,
                ),
                (
                    vec![int(8), int(42)],
                    vec![int_param.clone(), col_c()],
                    texts(&[&["8", "c42"]]),
                    true,
                ),
            ],
        ),
        (
            "SELECT ? FROM DUAL ORDER BY RAND()",
            vec![at_prepare.clone()],
            vec![
                (
                    vec![int(7)],
                    vec![int_param.clone()],
                    texts(&[&["7"]]),
                    false,
                ),
                (vec![int(8)], vec![int_param], texts(&[&["8"]]), false),
            ],
        ),
        // A new statement for a string parameter: Go's columns are `VARCHAR NOT NULL`
        // (charset 46, length 5, type 253, flags 1, decimals 31).
        (
            "SELECT ? FROM DUAL ORDER BY RAND()",
            vec![at_prepare],
            vec![
                (
                    vec![new_string_datum("x")],
                    vec![str_param.clone()],
                    texts(&[&["x"]]),
                    false,
                ),
                (
                    vec![new_string_datum("y")],
                    vec![str_param],
                    texts(&[&["y"]]),
                    false,
                ),
            ],
        ),
    ];
    for (sql, prepared, execs) in cases {
        let info = block_on(s.prepare_stmt(sql)).unwrap();
        let got: Vec<Col> = info.fields.iter().map(col_of).collect();
        assert_eq!(got, prepared, "PREPARE {sql}");
        for (params, cols, rows, hit) in execs {
            let what = format!("EXECUTE {sql} {params:?}");
            let (got_cols, got_rows) = run_prepared(&mut s, info.stmt_id, params)
                .unwrap_or_else(|e| panic!("{what}: {e}"));
            assert_eq!(
                s.vars().found_in_plan_cache,
                hit,
                "{what}: FoundInPlanCache"
            );
            assert_eq!(got_cols, cols, "{what}");
            assert_eq!(got_rows, rows, "{what}");
        }
        s.drop_prepared_stmt(info.stmt_id).unwrap();
        s.clean_closed_prepared_stmts();
    }
    // `LIMIT ?` keys the cached plan by the count: ids 1, 42, 3, 4 with counts 1, 2, 0, 1
    // miss, miss, miss (TableDual, not cached, with warning), hit.
    let sql = "SELECT c FROM sbtest1 WHERE id = ? ORDER BY c LIMIT ?";
    let info = block_on(s.prepare_stmt(sql)).unwrap();
    let prepared: Vec<Col> = info.fields.iter().map(col_of).collect();
    assert_eq!(prepared, vec![col_c()], "PREPARE {sql}");
    type LimitExec = (Vec<Datum>, Vec<Vec<String>>, bool, Vec<&'static str>);
    let limit_execs: Vec<LimitExec> = vec![
        (vec![int(1), int(1)], texts(&[&["c1"]]), false, vec![]),
        (vec![int(42), int(2)], texts(&[&["c42"]]), false, vec![]),
        (
            vec![int(3), int(0)],
            vec![],
            false,
            vec!["skip prepared plan-cache: get a TableDual plan"],
        ),
        (vec![int(4), int(1)], texts(&[&["c4"]]), true, vec![]),
    ];
    for (params, rows, hit, expected_warns) in limit_execs {
        let what = format!("EXECUTE {sql} {params:?}");
        let (got_cols, got_rows) =
            run_prepared(&mut s, info.stmt_id, params).unwrap_or_else(|e| panic!("{what}: {e}"));
        assert_eq!(
            s.vars().found_in_plan_cache,
            hit,
            "{what}: FoundInPlanCache"
        );
        assert_eq!(got_cols, vec![col_c()], "{what}");
        assert_eq!(got_rows, rows, "{what}");
        let warns: Vec<String> = s
            .vars()
            .stmt_ctx()
            .get_warnings()
            .iter()
            .map(|w| String::from_utf8_lossy(&w.err.error()).into_owned())
            .collect();
        assert_eq!(warns, expected_warns, "{what}: warnings");
    }
    s.drop_prepared_stmt(info.stmt_id).unwrap();
    s.clean_closed_prepared_stmts();
}

/// `sql_select_limit` adds its LIMIT to a copy of the statement in Go (`TryAddExtraLimit`,
/// `pkg/planner/core/preprocess.go:85`): a prepared statement run under one limit must follow the
/// session's limit at the next EXECUTE, and a LIMIT of its own always stays.
#[test]
fn prepared_statement_follows_later_sql_select_limit() {
    // The UNION executor spawns its children.
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let _enter = rt.enter();
    let (_store, mut s) = sysbench_cached_session();
    let ids = |n: i64| -> Vec<Vec<String>> { (1..=n).map(|i| vec![i.to_string()]).collect() };

    for (sql, all) in [
        ("SELECT id FROM sbtest1 WHERE id <= 5 ORDER BY id", 5),
        (
            "SELECT id FROM sbtest1 WHERE id <= 2 UNION ALL SELECT id FROM sbtest1 WHERE id = 3 ORDER BY id",
            3,
        ),
        (
            "SELECT id FROM sbtest1 WHERE id <= 9 ORDER BY id LIMIT 4",
            4,
        ),
    ] {
        let own_limit = sql.contains("LIMIT");
        let id = block_on(s.prepare_stmt(sql)).unwrap().stmt_id;
        for limit in [1, u64::MAX, 2, 1, u64::MAX, 2] {
            s.vars_mut().select_limit = limit;
            let (_, rows) = run_prepared(&mut s, id, vec![]).unwrap();
            let want = if own_limit {
                all
            } else {
                all.min(i64::try_from(limit).unwrap_or(i64::MAX))
            };
            assert_eq!(rows, ids(want), "{sql} with sql_select_limit = {limit}");
        }
        s.vars_mut().select_limit = u64::MAX;
    }

    // Go stores the limited copy in the EXPLAIN (`preprocess.go:90`), so a prepared EXPLAIN keeps
    // the limit of its first EXECUTE. PREPARE plans the statement too, but changes nothing.
    s.vars_mut().select_limit = 2;
    let id = block_on(s.prepare_stmt("EXPLAIN FORMAT = 'brief' SELECT id FROM sbtest1"))
        .unwrap()
        .stmt_id;
    for limit in [1, u64::MAX, 2] {
        s.vars_mut().select_limit = limit;
        let (_, rows) = run_prepared(&mut s, id, vec![]).unwrap();
        assert_eq!(rows[0][0], "Limit", "sql_select_limit = {limit}: {rows:?}");
        assert_eq!(
            rows[0][4], "offset:0, count:1",
            "sql_select_limit = {limit}: {rows:?}"
        );
    }
}

/// An aggregate with DISTINCT runs in the unparallel HashAgg, and a scalar subquery over an outer
/// aggregate is an Apply on top of it. Go sets `IsChildReturnEmpty` only in `initForParallelExec`
/// (`pkg/executor/aggregate/agg_hash_executor.go:381`), so the Apply always runs its inner side
/// over an unparallel HashAgg, also when the aggregate's input is empty.
#[test]
fn scalar_subquery_over_outer_distinct_hash_agg() {
    let (_store, mut s) = sysbench_session();
    for (sql, want) in [
        (
            "SELECT /*+ HASH_AGG() */ COUNT(DISTINCT k), (SELECT COUNT(DISTINCT k)) FROM sbtest1",
            ["100", "100"],
        ),
        (
            "SELECT /*+ HASH_AGG() */ COUNT(DISTINCT k), (SELECT COUNT(DISTINCT k)) FROM sbtest1 WHERE id < 0",
            ["0", "0"],
        ),
        // The parallel HashAgg does report its empty input: the inner side does not run.
        (
            "SELECT /*+ HASH_AGG() */ COUNT(id), (SELECT COUNT(id)) FROM sbtest1",
            ["100", "100"],
        ),
        (
            "SELECT /*+ HASH_AGG() */ COUNT(id), (SELECT COUNT(id)) FROM sbtest1 WHERE id < 0",
            ["0", "NULL"],
        ),
    ] {
        let (_, rows) = run_text(&mut s, sql).unwrap();
        assert_eq!(rows, texts(&[&want]), "{sql}");
    }
}

/// Regression for #370 (`tools/ab/workloads/prepared.sql:92`): `SELECT c FROM sbtest1 WHERE
/// id = ? LIMIT ?` with `LIMIT 0` misses the `LIMIT 1` cache entry, builds `TableDual`, emits
/// Go's `Warning 1105 skip prepared plan-cache: get a TableDual plan`, and does not cache the
/// plan (`@@last_plan_from_cache = 0`). Also covers `LIMIT ?, ?` (offset + count) and a
/// negative limit argument (warning + error 1210), and checks that a later `PREPARE ... LIMIT ?`
/// in the same session does not read stale parameters left by an earlier `EXECUTE`.
#[test]
fn prepared_limit_param_zero_warns_and_skips_plan_cache() {
    use tidb_base::contextutil::WarnLevelWarning;
    let (_store, mut s) = sysbench_cached_session();
    let int = new_int_datum;
    let warnings_of = |s: &Session| -> Vec<(String, String)> {
        s.vars()
            .stmt_ctx()
            .get_warnings()
            .iter()
            .map(|w| {
                (
                    w.level.as_ref().to_owned(),
                    String::from_utf8_lossy(&w.err.error()).into_owned(),
                )
            })
            .collect()
    };

    // Exact sequence of prepared.sql:90-94 plus cache-hit and repeat-zero checks.
    let sql = "SELECT c FROM sbtest1 WHERE id = ? LIMIT ?";
    let info = block_on(s.prepare_stmt(sql)).unwrap();
    assert_eq!(
        info.fields.iter().map(col_of).collect::<Vec<_>>(),
        vec![col_c()],
        "PREPARE {sql}"
    );
    assert!(warnings_of(&s).is_empty(), "PREPARE warnings");

    type WarnExec = (
        Vec<Datum>,
        Vec<Vec<String>>,
        bool,
        Vec<(&'static str, &'static str)>,
    );
    let execs: Vec<WarnExec> = vec![
        (vec![int(5), int(1)], texts(&[&["c5"]]), false, vec![]),
        (
            vec![int(6), int(0)],
            vec![],
            false,
            vec![(
                WarnLevelWarning,
                "skip prepared plan-cache: get a TableDual plan",
            )],
        ),
        (vec![int(7), int(10)], texts(&[&["c7"]]), false, vec![]),
        // Same LIMIT 1 key as EXECUTE 1: cache hit, no warning.
        (vec![int(8), int(1)], texts(&[&["c8"]]), true, vec![]),
        // Repeat LIMIT 0: TableDual was not cached, so miss + same warning again.
        (
            vec![int(9), int(0)],
            vec![],
            false,
            vec![(
                WarnLevelWarning,
                "skip prepared plan-cache: get a TableDual plan",
            )],
        ),
    ];
    for (params, rows, hit, expected_warns) in execs {
        let what = format!("EXECUTE {sql} {params:?}");
        let (got_cols, got_rows) =
            run_prepared(&mut s, info.stmt_id, params).unwrap_or_else(|e| panic!("{what}: {e}"));
        assert_eq!(got_cols, vec![col_c()], "{what}");
        assert_eq!(got_rows, rows, "{what}");
        assert_eq!(
            s.vars().found_in_plan_cache,
            hit,
            "{what}: last_plan_from_cache"
        );
        let expected: Vec<(String, String)> = expected_warns
            .into_iter()
            .map(|(lvl, m)| (lvl.to_owned(), m.to_owned()))
            .collect();
        assert_eq!(warnings_of(&s), expected, "{what}: warnings");
    }

    // Negative LIMIT argument: NewPlanCacheKey skips cache with warning, build_limit rejects
    // with 1210 (ErrWrongArguments: Incorrect arguments to LIMIT).
    let err = run_prepared(&mut s, info.stmt_id, vec![int(5), int(-1)]).unwrap_err();
    assert_eq!(err.code(), 1210, "negative LIMIT: {err}");
    assert_eq!(
        warnings_of(&s),
        vec![(
            WarnLevelWarning.to_owned(),
            "skip prepared plan-cache: unexpected value after LIMIT".to_owned()
        )]
    );

    // A fresh PREPARE after an EXECUTE with an invalid (-1) parameter still succeeds because
    // get_uint_from_node checks in_execute (false during PREPARE).
    let sql2 = "SELECT c FROM sbtest1 WHERE id = ? LIMIT ?, ?";
    let info2 = block_on(s.prepare_stmt(sql2)).unwrap();
    assert_eq!(
        info2.fields.iter().map(col_of).collect::<Vec<_>>(),
        vec![col_c()],
        "PREPARE {sql2}"
    );
    // offset = 0, count = 0 -> TableDual (warning, not cached).
    let (cols, rows) = run_prepared(&mut s, info2.stmt_id, vec![int(5), int(0), int(0)]).unwrap();
    assert_eq!(cols, vec![col_c()]);
    assert!(rows.is_empty());
    assert!(!s.vars().found_in_plan_cache);
    assert_eq!(
        warnings_of(&s),
        vec![(
            WarnLevelWarning.to_owned(),
            "skip prepared plan-cache: get a TableDual plan".to_owned()
        )]
    );
    // offset = 1, count = 1 -> PhysicalLimit over PointGet (0 rows, cached on second EXECUTE).
    let (cols, rows) = run_prepared(&mut s, info2.stmt_id, vec![int(5), int(1), int(1)]).unwrap();
    assert_eq!(cols, vec![col_c()]);
    assert!(rows.is_empty());
    assert!(!s.vars().found_in_plan_cache);
    assert!(warnings_of(&s).is_empty());
    let (cols, rows) = run_prepared(&mut s, info2.stmt_id, vec![int(6), int(1), int(1)]).unwrap();
    assert_eq!(cols, vec![col_c()]);
    assert!(rows.is_empty());
    assert!(s.vars().found_in_plan_cache);
    assert!(warnings_of(&s).is_empty());

    s.drop_prepared_stmt(info2.stmt_id).unwrap();
    s.drop_prepared_stmt(info.stmt_id).unwrap();
    s.clean_closed_prepared_stmts();
}

/// An unsigned 64-bit parameter selected as a column (the binary protocol's
/// `MYSQL_TYPE_LONGLONG` with the unsigned flag, decoded to a `uint64` datum): each EXECUTE's
/// column follows its own parameter, `BIGINT UNSIGNED NOT NULL BINARY` (wire flags 0x00a1)
/// for `18446744073709551615` and `BIGINT NOT NULL BINARY` (0x0081) for a signed value.
///
/// A v8.5.8 server sends the same for the first EXECUTE of a statement, but its connection
/// keeps the column definitions of that first EXECUTE in the prepared statement
/// (`tidbResultSet.Columns`, `pkg/server/internal/resultset/resultset.go:108-131`, until a
/// schema change, `pkg/planner/core/plan_cache.go:151`) and reuses them when a later EXECUTE
/// binds a parameter of another type: after a signed first EXECUTE it describes
/// `18446744073709551615` as signed, and a client reads -1. tidb-rs keeps no such cache (its
/// server's `ResultSet::columns`, an L2 difference), so the flags below are the current
/// behaviour, kept until the owner rules on it (issue #367; the basic executors spec, D12.2,
/// §4 known differences).
#[test]
fn prepared_unsigned_parameter_selected_as_a_column() {
    use tidb_base::mysql::{BinaryFlag, NotNullFlag, TypeLonglong, UnsignedFlag};
    use tidb_types::datum::new_uint_datum;
    let rt = multi_thread_runtime();
    let _rt = rt.enter();
    let (_store, mut s) = sysbench_cached_session();
    let signed = expr_col(
        "?",
        TypeLonglong,
        -1,
        0,
        (NotNullFlag | BinaryFlag) as u32,
        "binary",
    );
    let unsigned = expr_col(
        "?",
        TypeLonglong,
        -1,
        0,
        (NotNullFlag | BinaryFlag | UnsignedFlag) as u32,
        "binary",
    );
    let max = || new_uint_datum(u64::MAX);
    let five = || new_int_datum(5);
    let id = || new_int_datum(1);
    let with_c = |p: Col| vec![p, col_c()];
    type Exec = (Vec<Datum>, Vec<Col>, Vec<Vec<String>>);
    let cases: Vec<(&str, Vec<Exec>)> = vec![
        // Unsigned first, then signed (Go: both described as unsigned).
        (
            "SELECT ?, c FROM sbtest1 WHERE id=?",
            vec![
                (
                    vec![max(), id()],
                    with_c(unsigned.clone()),
                    texts(&[&["18446744073709551615", "c1"]]),
                ),
                (
                    vec![five(), id()],
                    with_c(signed.clone()),
                    texts(&[&["5", "c1"]]),
                ),
            ],
        ),
        // Signed first, then unsigned (Go: both described as signed, the second read as -1).
        (
            "SELECT ?, c FROM sbtest1 WHERE id=?",
            vec![
                (
                    vec![five(), id()],
                    with_c(signed.clone()),
                    texts(&[&["5", "c1"]]),
                ),
                (
                    vec![max(), id()],
                    with_c(unsigned.clone()),
                    texts(&[&["18446744073709551615", "c1"]]),
                ),
            ],
        ),
        (
            "SELECT ?, c FROM sbtest1 WHERE id=? ORDER BY c LIMIT 1",
            vec![
                (
                    vec![five(), id()],
                    with_c(signed.clone()),
                    texts(&[&["5", "c1"]]),
                ),
                (
                    vec![max(), id()],
                    with_c(unsigned.clone()),
                    texts(&[&["18446744073709551615", "c1"]]),
                ),
            ],
        ),
        (
            "SELECT ? FROM DUAL ORDER BY RAND()",
            vec![
                (vec![five()], vec![signed.clone()], texts(&[&["5"]])),
                (
                    vec![max()],
                    vec![unsigned],
                    texts(&[&["18446744073709551615"]]),
                ),
            ],
        ),
        // String then signed int (#666 / R49: Go v8.5.8 panics in DumpBinaryRow with 1105).
        (
            "SELECT ? FROM DUAL ORDER BY RAND()",
            vec![
                (
                    vec![new_string_datum("x")],
                    vec![expr_col(
                        "?",
                        tidb_base::mysql::TypeVarString,
                        -1,
                        -1,
                        NotNullFlag as u32,
                        "utf8mb4",
                    )],
                    texts(&[&["x"]]),
                ),
                (vec![new_int_datum(7)], vec![signed], texts(&[&["7"]])),
            ],
        ),
    ];
    for (sql, execs) in cases {
        let info = block_on(s.prepare_stmt(sql)).unwrap();
        for (params, cols, rows) in execs {
            let what = format!("EXECUTE {sql} {params:?}");
            let (got_cols, got_rows) = run_prepared(&mut s, info.stmt_id, params)
                .unwrap_or_else(|e| panic!("{what}: {e}"));
            assert_eq!(got_cols, cols, "{what}");
            assert_eq!(got_rows, rows, "{what}");
        }
        s.drop_prepared_stmt(info.stmt_id).unwrap();
        s.clean_closed_prepared_stmts();
    }
}

/// The error a statement returns while it starts or while its rows are read (an expression
/// error in a projection comes from `next`); the result set is closed after it, as the
/// connection does.
fn exec_error(s: &mut Session, started: Result<Option<crate::ExecStmtResult>, Error>) -> Error {
    let mut rs = match started {
        Err(e) => return e,
        Ok(rs) => rs.expect("a result set"),
    };
    let mut chk = rs.new_chunk().unwrap();
    let err = loop {
        match block_on(rs.next(s, &mut chk)) {
            Err(e) => break e,
            Ok(()) if chk.num_rows() == 0 => panic!("the statement returned no error"),
            Ok(()) => {}
        }
    };
    block_on(rs.close(s)).unwrap();
    assert!(s.is_idle(), "{}", s.state_snapshot());
    err
}

/// Ruling R37 (#499, owner decision 2026-11-28): signed BIGINT `0 - (-9223372036854775808)`
/// is `ERROR 1690 (22003) BIGINT value is out of range in '(0 - -9223372036854775808)'`, as in
/// MySQL and TiKV, where Go v8.5.8 wraps it to `-9223372036854775808` (its overflow check
/// tests `a > 0`, not `a >= 0`, `builtinArithmeticMinusIntSig.overflowCheck`). Pinned for an
/// operand computed from a column (the projection's row and vector drivers), for constants
/// (constant folding fails, so the expression stays and fails when it runs, as Go's
/// `foldConstant` keeps an expression whose evaluation fails) and for prepared parameters
/// (with the plan cache on: a cached plan fails the same way). The neighbouring values, one
/// away from the limit, still give Go's result.
#[test]
fn signed_zero_minus_min_bigint_is_out_of_range() {
    let (_store, mut s) = sysbench_cached_session();
    let out_of_range = |what: &str, e: &Error, expr: &str| {
        assert_eq!(e.code(), 1690, "{what}: {e}");
        assert_eq!(
            String::from_utf8_lossy(&e.error()),
            format!("[types:1690]BIGINT value is out of range in '{expr}'"),
            "{what}"
        );
    };
    let max = "9223372036854775807";

    // An operand computed from a column; both drivers of the projection.
    for vectorized in [true, false] {
        s.vars_mut().enable_vectorized_expression = vectorized;
        for (sql, expr) in [
            (
                "SELECT 0 - (-9223372036854775807 - id) FROM sbtest1 WHERE id = 1",
                "(0 - minus(-9223372036854775807, test.sbtest1.id))",
            ),
            (
                "SELECT (id - 1) - (-9223372036854775808) FROM sbtest1 WHERE id = 1",
                "(minus(test.sbtest1.id, 1) - -9223372036854775808)",
            ),
        ] {
            let what = format!("{sql} (vectorized {vectorized})");
            let started = block_on(s.execute_stmt(parse(sql), sql));
            let e = exec_error(&mut s, started);
            out_of_range(&what, &e, expr);
        }
        for sql in [
            "SELECT 0 - (-9223372036854775806 - id) FROM sbtest1 WHERE id = 1",
            "SELECT (id - 1) - (-9223372036854775807) FROM sbtest1 WHERE id = 1",
        ] {
            let (_, rows) = run_text(&mut s, sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
            assert_eq!(rows, texts(&[&[max]]), "{sql} (vectorized {vectorized})");
        }
    }
    s.vars_mut().enable_vectorized_expression = true;

    // Constants.
    for sql in [
        "SELECT 0 - (-9223372036854775808)",
        "SELECT 0 - CAST(-9223372036854775808 AS SIGNED)",
    ] {
        let started = block_on(s.execute_stmt(parse(sql), sql));
        let e = exec_error(&mut s, started);
        out_of_range(sql, &e, "(0 - -9223372036854775808)");
    }
    let sql = "SELECT 0 - (-9223372036854775807)";
    let (_, rows) = run_text(&mut s, sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    assert_eq!(rows, texts(&[&[max]]), "{sql}");

    // Prepared parameters; the plan cache is on, so the later EXECUTEs reuse the plan.
    let int = new_int_datum;
    for (sql, err_params, ok_params) in [
        (
            "SELECT 0 - ? FROM sbtest1 WHERE id = ?",
            vec![int(i64::MIN), int(1)],
            vec![int(-i64::MAX), int(1)],
        ),
        (
            "SELECT ? - ?",
            vec![int(0), int(i64::MIN)],
            vec![int(0), int(-i64::MAX)],
        ),
    ] {
        let info = block_on(s.prepare_stmt(sql)).unwrap();
        for params in [err_params.clone(), ok_params, err_params] {
            let what = format!("EXECUTE {sql} {params:?}");
            let fails = params.iter().any(|d| d.get_int64() == i64::MIN);
            if fails {
                let started = block_on(s.execute_prepared_stmt(info.stmt_id, params));
                let e = exec_error(&mut s, started);
                out_of_range(&what, &e, "(0 - -9223372036854775808)");
            } else {
                let (_, rows) = run_prepared(&mut s, info.stmt_id, params)
                    .unwrap_or_else(|e| panic!("{what}: {e}"));
                assert_eq!(rows, texts(&[&[max]]), "{what}");
            }
        }
        s.drop_prepared_stmt(info.stmt_id).unwrap();
        s.clean_closed_prepared_stmts();
    }
}

/// VS2-04a / issue #605: `SET @@tidb_mem_quota_query = 1; SELECT sum(b) FROM t GROUP BY a`
/// returns Go's `8175` (`ErrMemoryExceedForQuery`) cleanly on tidb-rs without panicking
/// or returning a boundary stub, and subsequent queries succeed once the quota is restored.
#[test]
fn issue_605_group_by_mem_quota_query_returns_8175() {
    use tidb_model::{ColumnInfo, DBInfo, StatePublic, TableInfo};
    use tidb_parser::model::CIStr;
    use tidb_parser::types::FieldType;

    let _oom_guard = GLOBAL_OOM_TEST_LOCK.lock();

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let _enter = rt.enter();

    let store = MockStore::new(10);
    let table_id = 905;
    let col = |id: i64, name: &str| {
        Arc::new(ColumnInfo {
            id,
            name: CIStr::new(name),
            offset: (id - 1) as isize,
            field_type: FieldType::new(tidb_base::mysql::TypeLong),
            state: StatePublic,
            ..Default::default()
        })
    };
    let t = TableInfo {
        id: table_id,
        dbid: TEST_DB_ID,
        name: CIStr::new("t"),
        columns: Some(vec![col(1, "a"), col(2, "b")]),
        state: StatePublic,
        version: 5,
        max_column_id: 2,
        ..Default::default()
    };
    let mut db = DBInfo {
        id: TEST_DB_ID,
        name: CIStr::new("test"),
        state: StatePublic,
        ..Default::default()
    };
    db.deprecated.tables = Some(vec![Arc::new(t), Arc::new(sbtest1_table_info())]);
    let mut b = tidb_infoschema::new_builder(None, None, tidb_infoschema::new_data());
    block_on(b.init_with_db_infos(vec![db], vec![], vec![], 1)).unwrap();
    let is = Arc::new(block_on(b.build(1)));

    // Populate `test.t (a INT, b INT)` with 100 rows and `test.sbtest1` with 100 rows.
    let mut enc = tidb_tablecodec::rowcodec::Encoder::default();
    enc.enable = true;
    for row_id in 1..=100i64 {
        let a = row_id % 17;
        let b_val = row_id * 10;
        let val = tidb_tablecodec::encode_row(
            None,
            &[new_int_datum(a), new_int_datum(b_val)],
            &[1, 2],
            None,
            Some(&mut enc),
        )
        .unwrap();
        let key = tidb_tablecodec::encode_row_key_with_handle(
            table_id,
            &tidb_kv::Handle::Int(tidb_kv::key::IntHandle(row_id)),
        );
        store.rows.lock().insert(key.0, val);
    }
    let sbtest_id = sbtest1_table_info().id;
    for id in 1..=100 {
        put_sbtest1_row(&store, sbtest_id, id);
    }

    tidb_sessionctx::variable::tidb_vars::EnableMDL.store(true, SeqCst);
    let mut s = session(&store);
    s.set_domain_info_schema(is);
    s.vars_mut().current_db = "test".to_owned();

    // Match Go's `SET @@tidb_mem_quota_query = 1` + default `tidb_mem_oom_action = 'CANCEL'`.
    s.vars_mut()
        .set_system_var("tidb_mem_quota_query", "1")
        .unwrap();
    for sql in [
        "SELECT sum(b) FROM t GROUP BY a",
        "SELECT SUM(k) FROM sbtest1 GROUP BY id",
    ] {
        let started = block_on(s.execute_stmt(parse(sql), sql));
        let err = exec_error(&mut s, started);
        assert_eq!(
            err.code(),
            8175,
            "{sql}: expected Go 8175 OOM error, got: {err}"
        );
        assert!(
            tidb_base::blocked::blocked_by(&err).is_none(),
            "{sql}: OOM error must never carry blocked-by tag: {err}"
        );
    }

    // Restoring the quota lets the exact same query run cleanly and return the right sum.
    s.vars_mut()
        .set_system_var("tidb_mem_quota_query", "1073741824")
        .unwrap();
    let (_, rows) =
        run_text(&mut s, "SELECT sum(b) FROM t GROUP BY a").expect("succeeds after quota restore");
    assert_eq!(rows.len(), 17);
    let total: i64 = rows.iter().map(|r| r[0].parse::<i64>().unwrap()).sum();
    assert_eq!(total, (1..=100i64).map(|i| i * 10).sum::<i64>());
}

/// D01.10 SP2 end-to-end SQL test for unparallel `HashAggExec` spill (`concurrency=1` and
/// `DISTINCT`):
/// 1. Normal low-quota spill returns exact baseline results, `EXPLAIN ANALYZE` reports non-zero
///    `disk` on `HashAgg`, and leaves 0 leaked temp files with `disk_root == 0`.
/// 2. `EnableTmpStorageOnOOM = OFF` (`CANCEL`) fails with Go `8175` (no `blocked-by`), 0 leaked
///    files, and normal queries succeed after restoring quota.
/// 3. `EnableTmpStorageOnOOM = OFF` + `OOMAction = LOG` completes with exact baseline results.
/// 4. `aes128-ctr` encryption mode spills and restores exact baseline results with 0 leaked files.
/// 5. Tight `GLOBAL_DISK_USAGE_TRACKER` limit fails with `"Out Of Quota For Local Temporary Space!"`
///    and leaves 0 leaked temp files / 0 global disk usage.
#[test]
fn d0110_sp2_unparallel_hash_agg_spill_e2e() {
    use std::path::PathBuf;
    use std::time::{SystemTime, UNIX_EPOCH};

    use tidb_executor::select::GLOBAL_DISK_USAGE_TRACKER;
    use tidb_model::{ColumnInfo, DBInfo, StatePublic, TableInfo};
    use tidb_parser::model::CIStr;
    use tidb_parser::types::FieldType;
    use tidb_runtime::pool::{Runtime, RuntimeConfig, Topology};
    use tidb_sessionctx::variable::tidb_vars::{EnableTmpStorageOnOOM, OOMAction};

    let _oom_guard = GLOBAL_OOM_TEST_LOCK.lock();

    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let temp_dir: PathBuf =
        std::env::temp_dir().join(format!("tidb_rs_sp2_e2e_{}_{}", std::process::id(), nanos));
    let _ = std::fs::remove_dir_all(&temp_dir);

    struct GlobalRestoreGuard {
        prev_cfg: Arc<tidb_base::config::Config>,
        prev_tmp_on_oom: bool,
        prev_oom_action: String,
        prev_disk_limit: i64,
        temp_dir: PathBuf,
    }
    impl Drop for GlobalRestoreGuard {
        fn drop(&mut self) {
            tidb_memory::disk::cleanup();
            tidb_base::config::store_global_config(Arc::clone(&self.prev_cfg));
            EnableTmpStorageOnOOM.store(self.prev_tmp_on_oom, SeqCst);
            OOMAction.store(self.prev_oom_action.clone());
            GLOBAL_DISK_USAGE_TRACKER.set_bytes_limit(self.prev_disk_limit);
            let _ = std::fs::remove_dir_all(&self.temp_dir);
        }
    }
    let _restore = GlobalRestoreGuard {
        prev_cfg: tidb_base::config::get_global_config_arc(),
        prev_tmp_on_oom: EnableTmpStorageOnOOM.load(SeqCst),
        prev_oom_action: OOMAction.load(),
        prev_disk_limit: GLOBAL_DISK_USAGE_TRACKER.get_bytes_limit(),
        temp_dir: temp_dir.clone(),
    };

    tidb_base::config::update_global_config(|cfg| {
        cfg.temp_storage_path = temp_dir.to_string_lossy().into_owned();
        cfg.security.spilled_file_encryption_method =
            tidb_base::config::SpilledFileEncryptionMethodPlaintext.to_owned();
    });
    tidb_memory::disk::initialize_temp_dir().expect("init isolated temp storage dir");
    EnableTmpStorageOnOOM.store(true, SeqCst);
    OOMAction.store("CANCEL".to_owned());
    GLOBAL_DISK_USAGE_TRACKER.set_bytes_limit(-1);

    let count_spill_files = |dir: &std::path::Path| -> usize {
        std::fs::read_dir(dir)
            .unwrap()
            .filter_map(Result::ok)
            .filter(|e| {
                let name = e.file_name();
                name != "_dir.lock" && name != "record"
            })
            .count()
    };

    let store = MockStore::new(10);
    let table_id = 910;
    let col = |id: i64, name: &str| {
        Arc::new(ColumnInfo {
            id,
            name: CIStr::new(name),
            offset: (id - 1) as isize,
            field_type: FieldType::new(tidb_base::mysql::TypeLong),
            state: StatePublic,
            ..Default::default()
        })
    };
    let t = TableInfo {
        id: table_id,
        dbid: TEST_DB_ID,
        name: CIStr::new("t_spill"),
        columns: Some(vec![col(1, "a"), col(2, "b")]),
        state: StatePublic,
        version: 5,
        max_column_id: 2,
        ..Default::default()
    };
    let mut db = DBInfo {
        id: TEST_DB_ID,
        name: CIStr::new("test"),
        state: StatePublic,
        ..Default::default()
    };
    db.deprecated.tables = Some(vec![Arc::new(t)]);
    let mut b = tidb_infoschema::new_builder(None, None, tidb_infoschema::new_data());
    block_on(b.init_with_db_infos(vec![db], vec![], vec![], 1)).unwrap();
    let is = Arc::new(block_on(b.build(1)));

    // Populate 3000 rows across 1500 groups (2 rows per group with distinct b values) so
    // HashAgg's in-memory state (~300+ KiB) comfortably exceeds a 128 KiB query quota while
    // TableReader's scan buffer stays well below 20% of the quota.
    let mut enc = tidb_tablecodec::rowcodec::Encoder::default();
    enc.enable = true;
    for row_id in 1..=3000i64 {
        let a = row_id % 1500;
        let b_val = row_id * 3;
        let val = tidb_tablecodec::encode_row(
            None,
            &[new_int_datum(a), new_int_datum(b_val)],
            &[1, 2],
            None,
            Some(&mut enc),
        )
        .unwrap();
        let key = tidb_tablecodec::encode_row_key_with_handle(
            table_id,
            &tidb_kv::Handle::Int(tidb_kv::key::IntHandle(row_id)),
        );
        store.rows.lock().insert(key.0, val);
    }

    tidb_sessionctx::variable::tidb_vars::EnableMDL.store(true, SeqCst);

    let sum_sql = "SELECT a, SUM(b), COUNT(*) FROM t_spill GROUP BY a";
    let distinct_sql = "SELECT a, COUNT(DISTINCT b) FROM t_spill GROUP BY a";
    let explain_sql = "EXPLAIN ANALYZE SELECT a, SUM(b), COUNT(*) FROM t_spill GROUP BY a";

    async fn run_text_async(s: &mut Session, sql: &str) -> Result<Ran, Error> {
        let mut rs = s
            .execute_stmt(parse(sql), sql)
            .await?
            .expect("a result set");
        let fields = rs.fields(s)?;
        let cols = fields.iter().map(col_of).collect();
        let mut out = Vec::new();
        let mut chk = rs.new_chunk()?;
        loop {
            if let Err(err) = rs.next(s, &mut chk).await {
                let _ = rs.close(s).await;
                return Err(err);
            }
            if chk.num_rows() == 0 {
                break;
            }
            for i in 0..chk.num_rows() {
                let row = chk.get_row(i);
                let mut r = Vec::new();
                for (j, f) in fields.iter().enumerate() {
                    let d = row.get_datum(j, &f.column_type);
                    r.push(datum_text(&d));
                }
                out.push(r);
            }
        }
        rs.close(s).await?;
        assert!(s.is_idle(), "{sql}: {}", s.state_snapshot());
        Ok((cols, out))
    }

    async fn exec_error_async(
        s: &mut Session,
        started: Result<Option<crate::ExecStmtResult>, Error>,
    ) -> Error {
        let mut rs = match started {
            Err(e) => return e,
            Ok(rs) => rs.expect("a result set"),
        };
        let mut chk = rs.new_chunk().unwrap();
        let err = loop {
            match rs.next(s, &mut chk).await {
                Err(e) => break e,
                Ok(()) if chk.num_rows() == 0 => panic!("the statement returned no error"),
                Ok(()) => {}
            }
        };
        rs.close(s).await.unwrap();
        assert!(s.is_idle(), "{}", s.state_snapshot());
        err
    }

    for topology in [Topology::Steal, Topology::NoSteal] {
        let rt = Runtime::new(RuntimeConfig {
            topology,
            worker_threads: 2,
            slice: tidb_runtime::slice::SliceConfig {
                stall_threshold: std::time::Duration::from_secs(60),
                ..Default::default()
            },
            ..Default::default()
        })
        .unwrap();
        let pool = rt.pool().clone();

        let store = Arc::clone(&store);
        let is = Arc::clone(&is);
        let temp_dir = temp_dir.clone();
        rt.block_on(async move {
            let mut s = session(&store);
            s.set_exec_pool(Some(pool));
            s.set_domain_info_schema(is);
            s.vars_mut().current_db = "test".to_owned();
            s.vars_mut().init_chunk_size = 32;
            s.vars_mut().max_chunk_size = 64;

            // Unrestricted baseline.
            s.vars_mut()
                .set_system_var("tidb_mem_quota_query", "1073741824")
                .unwrap();
            s.vars_mut()
                .set_system_var("tidb_executor_concurrency", "1")
                .unwrap();
            s.vars_mut()
                .set_system_var("tidb_hashagg_partial_concurrency", "1")
                .unwrap();
            s.vars_mut()
                .set_system_var("tidb_hashagg_final_concurrency", "1")
                .unwrap();
            let (_, mut base_sum) = run_text_async(&mut s, sum_sql).await.expect("baseline sum");
            base_sum.sort();
            assert_eq!(base_sum.len(), 1500);
            let (_, mut base_distinct) = run_text_async(&mut s, distinct_sql)
                .await
                .expect("baseline distinct");
            base_distinct.sort();
            assert_eq!(base_distinct.len(), 1500);

            // 1. Low quota normal spill (concurrency=1 + DISTINCT) + EXPLAIN ANALYZE disk > 0.
            //    Baseline Projection(1) + TableReader uses ~100 KiB while full in-memory HashAgg
            //    uses ~230 KiB (~330 KiB total), so 256 KiB (soft limit ~205 KiB, ~51 KiB
            //    headroom above soft limit) triggers multi-round spill cleanly and triggers 8175
            //    when spill is disabled.
            s.vars_mut()
                .set_system_var("tidb_mem_quota_query", "262144")
                .unwrap();
            let (_, mut spilled_sum) = run_text_async(&mut s, sum_sql)
                .await
                .expect("unparallel spill sum must succeed");
            spilled_sum.sort();
            assert_eq!(spilled_sum, base_sum, "topology={topology:?} sum parity");
            assert_eq!(count_spill_files(&temp_dir), 0);
            assert_eq!(s.vars().disk_root.bytes_consumed(), 0);
            assert_eq!(GLOBAL_DISK_USAGE_TRACKER.bytes_consumed(), 0);

            // DISTINCT runs unparallel even with parallel concurrency > 1.
            s.vars_mut()
                .set_system_var("tidb_hashagg_partial_concurrency", "4")
                .unwrap();
            s.vars_mut()
                .set_system_var("tidb_hashagg_final_concurrency", "4")
                .unwrap();
            let (_, mut spilled_distinct) = run_text_async(&mut s, distinct_sql)
                .await
                .expect("DISTINCT spill must succeed");
            spilled_distinct.sort();
            assert_eq!(
                spilled_distinct, base_distinct,
                "topology={topology:?} distinct parity"
            );
            assert_eq!(count_spill_files(&temp_dir), 0);

            // EXPLAIN ANALYZE reports non-zero disk on HashAgg.
            s.vars_mut()
                .set_system_var("tidb_hashagg_partial_concurrency", "1")
                .unwrap();
            s.vars_mut()
                .set_system_var("tidb_hashagg_final_concurrency", "1")
                .unwrap();
            let (cols, explain_rows) = run_text_async(&mut s, explain_sql)
                .await
                .expect("explain analyze");
            let disk_col = cols
                .iter()
                .position(|c| c.name.eq_ignore_ascii_case("disk"))
                .expect("EXPLAIN ANALYZE must have disk column");
            let hash_agg_row = explain_rows
                .iter()
                .find(|r| r[0].contains("HashAgg"))
                .expect("plan must contain HashAgg");
            let disk_str = &hash_agg_row[disk_col];
            assert!(
                disk_str != "N/A" && disk_str != "0 Bytes",
                "topology={topology:?}: expected non-zero HashAgg disk in EXPLAIN ANALYZE, got {disk_str:?} (row={hash_agg_row:?})"
            );
            assert_eq!(count_spill_files(&temp_dir), 0);

            // Run global-switch scenarios (2-5) once under Steal to keep test runtime fast.
            if topology == Topology::Steal {
                // 2. EnableTmpStorageOnOOM = OFF (CANCEL) -> 8175.
                EnableTmpStorageOnOOM.store(false, SeqCst);
                OOMAction.store("CANCEL".to_owned());
                let started = s.execute_stmt(parse(sum_sql), sum_sql).await;
                let err = exec_error_async(&mut s, started).await;
                assert_eq!(
                    err.code(),
                    8175,
                    "expected 8175 when tmp storage disabled: {err}"
                );
                assert!(tidb_base::blocked::blocked_by(&err).is_none());
                assert_eq!(count_spill_files(&temp_dir), 0);

                // 3. EnableTmpStorageOnOOM = OFF + OOMAction = LOG -> succeeds with exact rows.
                OOMAction.store("LOG".to_owned());
                let (_, mut log_rows) = run_text_async(&mut s, sum_sql)
                    .await
                    .expect("LOG mode must succeed without 8175");
                log_rows.sort();
                assert_eq!(log_rows, base_sum);
                assert_eq!(count_spill_files(&temp_dir), 0);

                // 4. aes128-ctr encryption spill -> exact parity, 0 leaked files.
                OOMAction.store("CANCEL".to_owned());
                EnableTmpStorageOnOOM.store(true, SeqCst);
                tidb_base::config::update_global_config(|cfg| {
                    cfg.security.spilled_file_encryption_method =
                        tidb_base::config::SpilledFileEncryptionMethodAES128CTR.to_owned();
                });
                let (_, mut enc_rows) = run_text_async(&mut s, sum_sql)
                    .await
                    .expect("aes128-ctr spill must succeed");
                enc_rows.sort();
                assert_eq!(enc_rows, base_sum);
                assert_eq!(count_spill_files(&temp_dir), 0);
                assert_eq!(GLOBAL_DISK_USAGE_TRACKER.bytes_consumed(), 0);

                // 5. Tight GLOBAL_DISK_USAGE_TRACKER quota -> Out Of Quota error + 0 leaked files.
                GLOBAL_DISK_USAGE_TRACKER.set_bytes_limit(256);
                let started = s.execute_stmt(parse(sum_sql), sum_sql).await;
                let err = exec_error_async(&mut s, started).await;
                assert!(
                    err.to_string()
                        .contains("Out Of Quota For Local Temporary Space!"),
                    "expected global disk quota error, got: {err}"
                );
                assert_eq!(count_spill_files(&temp_dir), 0);
                assert_eq!(GLOBAL_DISK_USAGE_TRACKER.bytes_consumed(), 0);

                // Restore defaults for second topology iteration.
                GLOBAL_DISK_USAGE_TRACKER.set_bytes_limit(-1);
                tidb_base::config::update_global_config(|cfg| {
                    cfg.security.spilled_file_encryption_method =
                        tidb_base::config::SpilledFileEncryptionMethodPlaintext.to_owned();
                });
            }
        });
    }
}

/// D01.10 SP5a end-to-end SQL test for parallel `SortExec` spill (`SELECT ... ORDER BY ...`):
/// 1. Low-quota spill under both `Topology::Steal` and `Topology::NoSteal` returns exact baseline
///    sorted rows, `EXPLAIN ANALYZE` reports non-zero `disk` on `Sort`, and leaves 0 leaked temp
///    files with `GLOBAL_DISK_USAGE_TRACKER == 0`.
/// 2. `EnableTmpStorageOnOOM = OFF` (`CANCEL`) fails with Go `8175` (no `blocked-by`), 0 leaked
///    files.
/// 3. `EnableTmpStorageOnOOM = OFF` + `OOMAction = LOG` completes with exact baseline sorted rows.
/// 4. `aes128-ctr` encryption spill restores exact baseline sorted rows with 0 leaked files.
/// 5. Tight `GLOBAL_DISK_USAGE_TRACKER` limit fails with `"Out Of Quota For Local Temporary Space!"`
///    and leaves 0 leaked temp files / 0 global disk usage.
#[test]
fn d0110_sp5a_sort_spill_e2e() {
    use std::path::PathBuf;
    use std::time::{SystemTime, UNIX_EPOCH};

    use tidb_executor::select::GLOBAL_DISK_USAGE_TRACKER;
    use tidb_model::{ColumnInfo, DBInfo, StatePublic, TableInfo};
    use tidb_parser::model::CIStr;
    use tidb_parser::types::FieldType;
    use tidb_runtime::pool::{Runtime, RuntimeConfig, Topology};
    use tidb_sessionctx::variable::tidb_vars::{EnableTmpStorageOnOOM, OOMAction};

    let _oom_guard = GLOBAL_OOM_TEST_LOCK.lock();

    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let temp_dir: PathBuf =
        std::env::temp_dir().join(format!("tidb_rs_sp5a_e2e_{}_{}", std::process::id(), nanos));
    let _ = std::fs::remove_dir_all(&temp_dir);

    struct GlobalRestoreGuard {
        prev_cfg: Arc<tidb_base::config::Config>,
        prev_tmp_on_oom: bool,
        prev_oom_action: String,
        prev_disk_limit: i64,
        temp_dir: PathBuf,
    }
    impl Drop for GlobalRestoreGuard {
        fn drop(&mut self) {
            tidb_memory::disk::cleanup();
            tidb_base::config::store_global_config(Arc::clone(&self.prev_cfg));
            EnableTmpStorageOnOOM.store(self.prev_tmp_on_oom, SeqCst);
            OOMAction.store(self.prev_oom_action.clone());
            GLOBAL_DISK_USAGE_TRACKER.set_bytes_limit(self.prev_disk_limit);
            let _ = std::fs::remove_dir_all(&self.temp_dir);
        }
    }
    let _restore = GlobalRestoreGuard {
        prev_cfg: tidb_base::config::get_global_config_arc(),
        prev_tmp_on_oom: EnableTmpStorageOnOOM.load(SeqCst),
        prev_oom_action: OOMAction.load(),
        prev_disk_limit: GLOBAL_DISK_USAGE_TRACKER.get_bytes_limit(),
        temp_dir: temp_dir.clone(),
    };

    tidb_base::config::update_global_config(|cfg| {
        cfg.temp_storage_path = temp_dir.to_string_lossy().into_owned();
        cfg.security.spilled_file_encryption_method =
            tidb_base::config::SpilledFileEncryptionMethodPlaintext.to_owned();
    });
    tidb_memory::disk::initialize_temp_dir().expect("init isolated temp storage dir");
    EnableTmpStorageOnOOM.store(true, SeqCst);
    OOMAction.store("CANCEL".to_owned());
    GLOBAL_DISK_USAGE_TRACKER.set_bytes_limit(-1);

    let count_spill_files = |dir: &std::path::Path| -> usize {
        std::fs::read_dir(dir)
            .unwrap()
            .filter_map(Result::ok)
            .filter(|e| {
                let name = e.file_name();
                name != "_dir.lock" && name != "record"
            })
            .count()
    };

    let store = MockStore::new(10);
    let table_id = 911;
    let col = |id: i64, name: &str, ft: FieldType| {
        Arc::new(ColumnInfo {
            id,
            name: CIStr::new(name),
            offset: (id - 1) as isize,
            field_type: ft,
            state: StatePublic,
            ..Default::default()
        })
    };
    let mut pad_ft = FieldType::new(tidb_base::mysql::TypeVarchar);
    pad_ft.set_flen(256);
    pad_ft.set_charset("utf8mb4");
    pad_ft.set_collate("utf8mb4_bin");
    let t = TableInfo {
        id: table_id,
        dbid: TEST_DB_ID,
        name: CIStr::new("t_sort"),
        columns: Some(vec![
            col(1, "id", FieldType::new(tidb_base::mysql::TypeLonglong)),
            col(2, "k", FieldType::new(tidb_base::mysql::TypeLonglong)),
            col(3, "pad", pad_ft),
        ]),
        state: StatePublic,
        version: 5,
        max_column_id: 3,
        ..Default::default()
    };
    let mut db = DBInfo {
        id: TEST_DB_ID,
        name: CIStr::new("test"),
        state: StatePublic,
        ..Default::default()
    };
    db.deprecated.tables = Some(vec![Arc::new(t)]);
    let mut b = tidb_infoschema::new_builder(None, None, tidb_infoschema::new_data());
    block_on(b.init_with_db_infos(vec![db], vec![], vec![], 1)).unwrap();
    let is = Arc::new(block_on(b.build(1)));

    // Populate 2500 rows with 180-byte VARCHAR payloads (~500+ KiB total) so SortExec exceeds
    // a 256 KiB query quota and triggers multi-round spill cleanly.
    let mut enc = tidb_tablecodec::rowcodec::Encoder::default();
    enc.enable = true;
    let pad_suffix = "p".repeat(180);
    for row_id in 1..=2500i64 {
        let k = (row_id * 997) % 503;
        let pad = format!("s{row_id:05}-{pad_suffix}");
        let val = tidb_tablecodec::encode_row(
            None,
            &[
                new_int_datum(row_id),
                new_int_datum(k),
                new_string_datum(pad),
            ],
            &[1, 2, 3],
            None,
            Some(&mut enc),
        )
        .unwrap();
        let key = tidb_tablecodec::encode_row_key_with_handle(
            table_id,
            &tidb_kv::Handle::Int(tidb_kv::key::IntHandle(row_id)),
        );
        store.rows.lock().insert(key.0, val);
    }

    tidb_sessionctx::variable::tidb_vars::EnableMDL.store(true, SeqCst);

    let sort_sql = "SELECT id, k, pad FROM t_sort ORDER BY k ASC, id DESC";
    let explain_sql = "EXPLAIN ANALYZE SELECT id, k, pad FROM t_sort ORDER BY k ASC, id DESC";

    async fn run_text_async(s: &mut Session, sql: &str) -> Result<Ran, Error> {
        let mut rs = s
            .execute_stmt(parse(sql), sql)
            .await?
            .expect("a result set");
        let fields = rs.fields(s)?;
        let cols = fields.iter().map(col_of).collect();
        let mut out = Vec::new();
        let mut chk = rs.new_chunk()?;
        loop {
            if let Err(err) = rs.next(s, &mut chk).await {
                let _ = rs.close(s).await;
                return Err(err);
            }
            if chk.num_rows() == 0 {
                break;
            }
            for i in 0..chk.num_rows() {
                let row = chk.get_row(i);
                let mut r = Vec::new();
                for (j, f) in fields.iter().enumerate() {
                    let d = row.get_datum(j, &f.column_type);
                    r.push(datum_text(&d));
                }
                out.push(r);
            }
        }
        rs.close(s).await?;
        assert!(s.is_idle(), "{sql}: {}", s.state_snapshot());
        Ok((cols, out))
    }

    async fn exec_error_async(
        s: &mut Session,
        started: Result<Option<crate::ExecStmtResult>, Error>,
    ) -> Error {
        let mut rs = match started {
            Err(e) => return e,
            Ok(rs) => rs.expect("a result set"),
        };
        let mut chk = rs.new_chunk().unwrap();
        let err = loop {
            match rs.next(s, &mut chk).await {
                Err(e) => break e,
                Ok(()) if chk.num_rows() == 0 => panic!("the statement returned no error"),
                Ok(()) => {}
            }
        };
        rs.close(s).await.unwrap();
        assert!(s.is_idle(), "{}", s.state_snapshot());
        err
    }

    for topology in [Topology::Steal, Topology::NoSteal] {
        let rt = Runtime::new(RuntimeConfig {
            topology,
            worker_threads: 2,
            slice: tidb_runtime::slice::SliceConfig {
                stall_threshold: std::time::Duration::from_secs(60),
                ..Default::default()
            },
            ..Default::default()
        })
        .unwrap();
        let pool = rt.pool().clone();

        let store = Arc::clone(&store);
        let is = Arc::clone(&is);
        let temp_dir = temp_dir.clone();
        rt.block_on(async move {
            let mut s = session(&store);
            s.set_exec_pool(Some(pool));
            s.set_domain_info_schema(is);
            s.vars_mut().current_db = "test".to_owned();
            s.vars_mut().init_chunk_size = 32;
            s.vars_mut().max_chunk_size = 64;
            s.vars_mut()
                .set_system_var("tidb_executor_concurrency", "4")
                .unwrap();

            // Baseline with generous quota (no spill).
            s.vars_mut()
                .set_system_var("tidb_mem_quota_query", "1073741824")
                .unwrap();
            let (_, base_rows) = run_text_async(&mut s, sort_sql)
                .await
                .expect("baseline sort");
            assert_eq!(base_rows.len(), 2500);

            // 1. Small quota (768 KiB: above TableReader's single MockStore response buffer of
            //    ~500 KiB, below TableReader + full in-memory SortExec ~1.1+ MiB) triggers
            //    parallel Sort spill cleanly and triggers 8175 when spill is disabled.
            s.vars_mut()
                .set_system_var("tidb_mem_quota_query", "786432")
                .unwrap();
            let (_, spilled_rows) = run_text_async(&mut s, sort_sql)
                .await
                .unwrap_or_else(|e| panic!("topology={topology:?}: sort spill failed: {e}"));
            assert_eq!(spilled_rows, base_rows, "topology={topology:?} sort parity");
            assert_eq!(count_spill_files(&temp_dir), 0);
            assert_eq!(GLOBAL_DISK_USAGE_TRACKER.bytes_consumed(), 0);

            // EXPLAIN ANALYZE reports non-zero disk on Sort.
            let (cols, explain_rows) = run_text_async(&mut s, explain_sql)
                .await
                .expect("explain analyze sort");
            let disk_col = cols
                .iter()
                .position(|c| c.name.eq_ignore_ascii_case("disk"))
                .expect("EXPLAIN ANALYZE must have disk column");
            let sort_row = explain_rows
                .iter()
                .find(|r| r[0].contains("Sort"))
                .expect("plan must contain Sort");
            let disk_str = &sort_row[disk_col];
            assert!(
                disk_str != "N/A" && disk_str != "0 Bytes",
                "topology={topology:?}: expected non-zero Sort disk in EXPLAIN ANALYZE, got {disk_str:?} (row={sort_row:?})"
            );
            assert_eq!(count_spill_files(&temp_dir), 0);

            if topology == Topology::Steal {
                // 2. EnableTmpStorageOnOOM = OFF (CANCEL) -> 8175.
                EnableTmpStorageOnOOM.store(false, SeqCst);
                OOMAction.store("CANCEL".to_owned());
                let started = s.execute_stmt(parse(sort_sql), sort_sql).await;
                let err = exec_error_async(&mut s, started).await;
                assert_eq!(
                    err.code(),
                    8175,
                    "expected 8175 when tmp storage disabled: {err}"
                );
                assert!(tidb_base::blocked::blocked_by(&err).is_none());
                assert_eq!(count_spill_files(&temp_dir), 0);

                // 3. EnableTmpStorageOnOOM = OFF + OOMAction = LOG -> exact rows.
                OOMAction.store("LOG".to_owned());
                let (_, log_rows) = run_text_async(&mut s, sort_sql)
                    .await
                    .expect("LOG mode must succeed without 8175");
                assert_eq!(log_rows, base_rows);
                assert_eq!(count_spill_files(&temp_dir), 0);

                // 4. aes128-ctr encryption spill -> exact parity, 0 leaked files.
                OOMAction.store("CANCEL".to_owned());
                EnableTmpStorageOnOOM.store(true, SeqCst);
                tidb_base::config::update_global_config(|cfg| {
                    cfg.security.spilled_file_encryption_method =
                        tidb_base::config::SpilledFileEncryptionMethodAES128CTR.to_owned();
                });
                let (_, enc_rows) = run_text_async(&mut s, sort_sql)
                    .await
                    .expect("aes128-ctr sort spill must succeed");
                assert_eq!(enc_rows, base_rows);
                assert_eq!(count_spill_files(&temp_dir), 0);
                assert_eq!(GLOBAL_DISK_USAGE_TRACKER.bytes_consumed(), 0);

                // 5. Tight GLOBAL_DISK_USAGE_TRACKER quota -> Out Of Quota error + 0 leaked files.
                GLOBAL_DISK_USAGE_TRACKER.set_bytes_limit(256);
                let started = s.execute_stmt(parse(sort_sql), sort_sql).await;
                let err = exec_error_async(&mut s, started).await;
                assert!(
                    err.to_string()
                        .contains("Out Of Quota For Local Temporary Space!"),
                    "expected global disk quota error, got: {err}"
                );
                assert_eq!(count_spill_files(&temp_dir), 0);
                assert_eq!(GLOBAL_DISK_USAGE_TRACKER.bytes_consumed(), 0);

                GLOBAL_DISK_USAGE_TRACKER.set_bytes_limit(-1);
                tidb_base::config::update_global_config(|cfg| {
                    cfg.security.spilled_file_encryption_method =
                        tidb_base::config::SpilledFileEncryptionMethodPlaintext.to_owned();
                });
            }
        });
    }
}

/// VS2-04a: verify `Expr::Aggregate` with `DISTINCT` inside the aggregate (`COUNT(DISTINCT k)`,
/// `SUM(DISTINCT k)`, `AVG(DISTINCT k)`) executes cleanly on tidb-rs (text and prepared).
#[test]
fn aggregate_with_distinct_runs() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let _enter = rt.enter();
    let (_store, mut s) = sysbench_cached_session();

    let (cols, rows) = run_text(
        &mut s,
        "SELECT COUNT(DISTINCT k), SUM(DISTINCT k), AVG(DISTINCT k) FROM sbtest1 WHERE id BETWEEN 1 AND 10",
    )
    .expect("COUNT/SUM/AVG(DISTINCT k) text execution");
    assert_eq!(cols.len(), 3);
    assert_eq!(rows, texts(&[&["10", "550", "55.0000"]]));

    let sql = "SELECT COUNT(DISTINCT k), SUM(DISTINCT k) FROM sbtest1 WHERE id BETWEEN ? AND ?";
    let info = block_on(s.prepare_stmt(sql)).expect("PREPARE COUNT/SUM(DISTINCT k)");
    for (lo, hi, want_cnt, want_sum) in [(1, 10, "10", "550"), (2, 5, "4", "140")] {
        let (_, rows) = run_prepared(
            &mut s,
            info.stmt_id,
            vec![new_int_datum(lo), new_int_datum(hi)],
        )
        .unwrap_or_else(|e| panic!("{sql} ({lo}, {hi}): {e}"));
        assert_eq!(rows, texts(&[&[want_cnt, want_sum]]));
    }
    s.drop_prepared_stmt(info.stmt_id).unwrap();
    s.clean_closed_prepared_stmts();
}

/// VS2-04b: verify `SELECT DISTINCT` edge cases on real rows with duplicates:
/// - `SELECT DISTINCT c FROM sbtest1 WHERE id BETWEEN ... ORDER BY c` (with duplicates)
/// - `SELECT DISTINCT k FROM sbtest1`
/// - `SELECT DISTINCT c ... ORDER BY c LIMIT / OFFSET`
/// - `SELECT DISTINCT k, SUM(id) FROM sbtest1 GROUP BY k HAVING ... ORDER BY k`
/// - `SELECT DISTINCT c FROM sbtest1 WHERE id = 2` (Point_Get)
/// - `SELECT DISTINCT 1` (tableless)
/// - prepared `SELECT DISTINCT c FROM sbtest1 WHERE id BETWEEN ? AND ? ORDER BY c` with plan
///   cache hit & range rebuild over duplicate values
/// - `SELECT DISTINCT c FROM sbtest1 ORDER BY k` returning Go's 3065 error under default
///   `ONLY_FULL_GROUP_BY`.
#[test]
fn select_distinct_edge_cases_run() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let _enter = rt.enter();

    // Populate `test.sbtest1` with 12 rows containing intentional duplicates in both `k` and `c`:
    //   id=1..=12, k = ((id - 1) % 3 + 1) * 10  -> {10, 20, 30} repeated 4x
    //   c = format!("dup_{}", (id - 1) % 4)     -> {"dup_0", "dup_1", "dup_2", "dup_3"} repeated 3x
    let store = MockStore::new(10);
    let table_id = sbtest1_table_info().id;
    let mut enc = tidb_tablecodec::rowcodec::Encoder::default();
    enc.enable = true;
    for id in 1..=12i64 {
        let k_val = ((id - 1) % 3 + 1) * 10;
        let mut c = Datum::default();
        c.set_string(
            format!("dup_{}", (id - 1) % 4).into_bytes(),
            "utf8mb4_bin".to_owned(),
        );
        let mut pad = Datum::default();
        pad.set_string(format!("p{id}").into_bytes(), "utf8mb4_bin".to_owned());
        let val = tidb_tablecodec::encode_row(
            None,
            &[new_int_datum(k_val), c, pad],
            &[2, 3, 4],
            None,
            Some(&mut enc),
        )
        .unwrap();
        let key = tidb_tablecodec::encode_row_key_with_handle(
            table_id,
            &tidb_kv::Handle::Int(tidb_kv::key::IntHandle(id)),
        );
        let mut idx_val = Vec::new();
        tidb_codec::codec::encode_key(
            &tidb_base::gostd::time::utc(),
            &mut idx_val,
            &[new_int_datum(k_val), new_int_datum(id)],
        )
        .unwrap();
        let idx_key = tidb_tablecodec::encode_index_seek_key(table_id, 1, &idx_val);
        let mut rows = store.rows.lock();
        rows.insert(key.0, val);
        rows.insert(idx_key.0, vec![b'0']);
    }

    tidb_sessionctx::variable::tidb_vars::EnableMDL.store(true, SeqCst);
    let mut s = session(&store);
    s.set_domain_info_schema(sysbench_info_schema());
    s.vars_mut().current_db = "test".to_owned();
    s.vars_mut().enable_prepared_plan_cache = true;
    s.set_instance_plan_cache(Some(new_test_cache()));

    // 1. Sysbench distinct_ranges with duplicates: 12 rows collapse to 4 sorted distinct values.
    let (cols, rows) = run_text(
        &mut s,
        "SELECT DISTINCT c FROM sbtest1 WHERE id BETWEEN 1 AND 12 ORDER BY c",
    )
    .unwrap();
    assert_eq!(cols, vec![col_c()]);
    assert_eq!(
        rows,
        texts(&[&["dup_0"], &["dup_1"], &["dup_2"], &["dup_3"]])
    );

    // 2. `SELECT DISTINCT k FROM sbtest1`: 12 rows collapse to 3 values {10, 20, 30}.
    let (_, rows) = run_text(&mut s, "SELECT DISTINCT k FROM sbtest1").unwrap();
    let mut ks: Vec<i64> = rows.iter().map(|r| r[0].parse::<i64>().unwrap()).collect();
    ks.sort_unstable();
    assert_eq!(ks, vec![10, 20, 30]);

    // 3. `SELECT DISTINCT` + `ORDER BY` + `LIMIT` / `OFFSET`.
    let (_, rows) = run_text(
        &mut s,
        "SELECT DISTINCT c FROM sbtest1 WHERE id BETWEEN 1 AND 12 ORDER BY c DESC LIMIT 2 OFFSET 1",
    )
    .unwrap();
    assert_eq!(rows, texts(&[&["dup_2"], &["dup_1"]]));

    // 4. `SELECT DISTINCT` + `GROUP BY` + `HAVING` + `ORDER BY`.
    // k=10: ids 1,4,7,10 -> sum=22; k=20: ids 2,5,8,11 -> sum=26; k=30: ids 3,6,9,12 -> sum=30.
    let (_, rows) = run_text(
        &mut s,
        "SELECT DISTINCT k, SUM(id) FROM sbtest1 GROUP BY k HAVING SUM(id) >= 26 ORDER BY k",
    )
    .unwrap();
    assert_eq!(rows, texts(&[&["20", "26"], &["30", "30"]]));

    // 5. Single-point Point_Get and tableless `SELECT DISTINCT`.
    let (_, rows) = run_text(&mut s, "SELECT DISTINCT c FROM sbtest1 WHERE id = 2").unwrap();
    assert_eq!(rows, texts(&[&["dup_1"]]));
    let (_, rows) = run_text(&mut s, "SELECT DISTINCT 1").unwrap();
    assert_eq!(rows, texts(&[&["1"]]));

    // 6. Prepared `SELECT DISTINCT c FROM sbtest1 WHERE id BETWEEN ? AND ? ORDER BY c` with plan
    //    cache miss -> hit over duplicate ranges, single-point range, and empty range.
    let ps = "SELECT DISTINCT c FROM sbtest1 WHERE id BETWEEN ? AND ? ORDER BY c";
    let info = block_on(s.prepare_stmt(ps)).expect("PREPARE distinct_ranges");
    for (lo, hi, expect_hit, want) in [
        (
            1,
            6,
            false,
            texts(&[&["dup_0"], &["dup_1"], &["dup_2"], &["dup_3"]]),
        ),
        (1, 2, true, texts(&[&["dup_0"], &["dup_1"]])),
        (5, 5, true, texts(&[&["dup_0"]])),
        (99, 120, true, vec![]),
    ] {
        let (_, rows) = run_prepared(
            &mut s,
            info.stmt_id,
            vec![new_int_datum(lo), new_int_datum(hi)],
        )
        .unwrap_or_else(|e| panic!("{ps} ({lo}, {hi}): {e}"));
        assert_eq!(s.vars().found_in_plan_cache, expect_hit);
        assert_eq!(rows, want, "{ps} ({lo}, {hi})");
    }
    s.drop_prepared_stmt(info.stmt_id).unwrap();
    s.clean_closed_prepared_stmts();

    // 7. ONLY_FULL_GROUP_BY rejects ORDER BY non-selected column on SELECT DISTINCT with Go 3065.
    let sql = "SELECT DISTINCT c FROM sbtest1 ORDER BY k";
    let err = run_text(&mut s, sql).expect_err("expected Go 3065");
    assert_eq!(err.code(), 3065, "{sql}: expected 3065, got {err}");
    assert!(
        tidb_base::blocked::blocked_by(&err).is_none(),
        "{sql}: 3065 must not be a boundary stub: {err}"
    );
}

/// VS2-07: end-to-end execution of non-ANALYZE `EXPLAIN` through `Session::execute_stmt`,
/// `PlanBuilder::build_explain`, `executorBuilder::build_explain`, and `ExplainExec`.
#[test]
fn explain_non_analyze_end_to_end() {
    use tidb_base::mysql::{MaxBlobWidth, TypeString, UnsignedFlag};

    let (_store, mut s) = sysbench_session();
    let explain_col = |name: &str| Col {
        name: name.to_owned(),
        org_name: String::new(),
        table: String::new(),
        org_table: String::new(),
        schema: "INFORMATION_SCHEMA".to_owned(),
        tp: TypeString,
        flen: MaxBlobWidth,
        decimal: 0,
        flag: UnsignedFlag as u32,
        charset: "utf8mb4".to_owned(),
    };
    let row_cols = vec![
        explain_col("id"),
        explain_col("estRows"),
        explain_col("task"),
        explain_col("access object"),
        explain_col("operator info"),
    ];
    let verbose_cols = vec![
        explain_col("id"),
        explain_col("estRows"),
        explain_col("estCost"),
        explain_col("task"),
        explain_col("access object"),
        explain_col("operator info"),
    ];

    // 1. Default row format on PointGet.
    let (cols, rows) = run_text(&mut s, "EXPLAIN SELECT c FROM sbtest1 WHERE id = 1").unwrap();
    assert_eq!(cols, row_cols);
    assert_eq!(
        rows,
        texts(&[&["Point_Get_1", "1.00", "root", "table:sbtest1", "handle:1"]])
    );

    // 2. Brief format strips numeric ID suffixes.
    let (cols, rows) = run_text(
        &mut s,
        "EXPLAIN FORMAT = 'brief' SELECT c FROM sbtest1 WHERE id BETWEEN 1 AND 100",
    )
    .unwrap();
    assert_eq!(cols, row_cols);
    assert_eq!(rows.len(), 3, "{rows:?}");
    assert_eq!(rows[0][0], "TableReader", "{rows:?}");
    assert_eq!(rows[0][2], "root");
    assert_eq!(rows[1][0], "└─Projection", "{rows:?}");
    assert_eq!(rows[2][0], "  └─TableRangeScan", "{rows:?}");
    assert_eq!(rows[2][2], "cop[tikv]");
    assert_eq!(rows[2][3], "table:sbtest1");
    assert!(rows[2][4].contains("range:[1,100]"), "{:?}", rows[2]);

    // 3. Verbose format includes estCost on aggregation pushdown.
    let (cols, rows) = run_text(
        &mut s,
        "EXPLAIN FORMAT = 'verbose' SELECT SUM(k) FROM sbtest1 WHERE id BETWEEN 1 AND 100",
    )
    .unwrap();
    assert_eq!(cols, verbose_cols);
    assert!(rows.len() >= 3, "{rows:?}");
    assert!(rows[0][0].starts_with("StreamAgg_"), "{:?}", rows[0]);
    assert!(
        rows[0][5].contains("funcs:sum("),
        "expected sum agg info: {:?}",
        rows[0]
    );

    // 4. DOT format renders a digraph.
    let (cols, rows) = run_text(
        &mut s,
        "EXPLAIN FORMAT = 'dot' SELECT c FROM sbtest1 WHERE id BETWEEN 1 AND 100 ORDER BY c",
    )
    .unwrap();
    assert_eq!(cols, vec![explain_col("dot contents")]);
    assert_eq!(rows.len(), 1);
    assert!(rows[0][0].contains("digraph"), "{:?}", rows[0][0]);

    // 5. TiDB_JSON format renders a valid JSON array.
    let (cols, rows) = run_text(
        &mut s,
        "EXPLAIN FORMAT = 'tidb_json' SELECT DISTINCT c FROM sbtest1 WHERE id BETWEEN 1 AND 100 ORDER BY c",
    )
    .unwrap();
    assert_eq!(cols, vec![explain_col("TiDB_JSON")]);
    assert_eq!(rows.len(), 1);
    assert!(rows[0][0].starts_with("[\n"), "{:?}", rows[0][0]);
    assert!(rows[0][0].contains("\"id\""), "{:?}", rows[0][0]);

    // 6. Unknown explain format returns error 1791.
    let err = run_text(
        &mut s,
        "EXPLAIN FORMAT = 'bogus' SELECT c FROM sbtest1 WHERE id = 1",
    )
    .unwrap_err();
    assert_eq!(err.code(), 1791, "{err}");

    // 8. When tidb_enable_non_prepared_plan_cache = ON, EXPLAIN in row/brief/verbose bypasses
    // the non-prepared plan cache while EXPLAIN FORMAT = 'plan_cache' exercises it.
    s.vars_mut().enable_non_prepared_plan_cache = true;
    let (_, rows) = run_text(&mut s, "EXPLAIN SELECT c FROM sbtest1 WHERE id = 1").unwrap();
    assert_eq!(
        rows,
        texts(&[&["Point_Get_1", "1.00", "root", "table:sbtest1", "handle:1"]])
    );
    let (_, rows) = run_text(
        &mut s,
        "EXPLAIN FORMAT = 'brief' SELECT c FROM sbtest1 WHERE id BETWEEN 1 AND 100",
    )
    .unwrap();
    assert_eq!(rows[0][0], "TableReader", "{rows:?}");
    let (_, rows) = run_text(
        &mut s,
        "EXPLAIN FORMAT = 'plan_cache' SELECT c FROM sbtest1 WHERE id BETWEEN 1 AND 100",
    )
    .unwrap();
    assert!(rows[0][0].starts_with("TableReader"), "{rows:?}");
    s.vars_mut().enable_non_prepared_plan_cache = false;
}

/// Regression test: when `tidb_enable_non_prepared_plan_cache = ON`, literal SELECT statements
/// succeed with identical rows and reuse the shared instance plan cache on repeated queries.
#[test]
fn non_prepared_plan_cache_on_literal_select_succeeds() {
    let (_store, mut s) = sysbench_session();
    s.set_instance_plan_cache(Some(new_test_cache()));
    let (_, baseline_point) = run_text(&mut s, "SELECT id, c FROM sbtest1 WHERE id = 1").unwrap();
    let (_, baseline_range) = run_text(
        &mut s,
        "SELECT id, k FROM sbtest1 WHERE id BETWEEN 1 AND 2 ORDER BY id",
    )
    .unwrap();

    let set_sql = "SET SESSION tidb_enable_non_prepared_plan_cache = ON";
    assert!(
        block_on(s.execute_stmt(parse(set_sql), set_sql))
            .unwrap()
            .is_none()
    );
    assert!(s.vars().enable_non_prepared_plan_cache);

    // Literal expression, PointGet (fast plan), and TableReader literal queries all succeed.
    let (_, rows) = run_text(&mut s, "SELECT 1 + 2").unwrap();
    assert_eq!(rows, texts(&[&["3"]]));

    let (_, rows) = run_text(&mut s, "SELECT id, c FROM sbtest1 WHERE id = 1").unwrap();
    assert_eq!(rows, baseline_point);
    assert!(!s.vars().found_in_plan_cache);

    let (_, rows) = run_text(
        &mut s,
        "SELECT id, k FROM sbtest1 WHERE id BETWEEN 1 AND 2 ORDER BY id",
    )
    .unwrap();
    assert_eq!(rows, baseline_range);
    assert!(!s.vars().found_in_plan_cache);

    // Second literal range query with different constants hits the non-prepared plan cache.
    let (_, rows) = run_text(
        &mut s,
        "SELECT id, k FROM sbtest1 WHERE id BETWEEN 3 AND 4 ORDER BY id",
    )
    .unwrap();
    assert_eq!(rows, texts(&[&["3", "30"], &["4", "40"]]));
    assert!(s.vars().found_in_plan_cache);
}

/// Whether `s` is a duration as Go's `execdetails.FormatDuration` prints one (`1.5ms`, `0s`).
fn is_formatted_duration(s: &str) -> bool {
    ["ns", "µs", "ms", "s"].iter().any(|unit| {
        s.strip_suffix(unit)
            .is_some_and(|n| !n.is_empty() && n.parse::<f64>().is_ok())
    })
}

/// Checks a root operator's `execution info` of the form `time:<d>, loops:<n>[, rest]`:
/// the time is a formatted duration (its value changes per run), the rest is compared.
fn assert_basic_exec_info(info: &str, loops: u32, rest: &str) {
    let (time, tail) = info
        .strip_prefix("time:")
        .and_then(|t| t.split_once(", "))
        .unwrap_or_else(|| panic!("no time: {info}"));
    assert!(is_formatted_duration(time), "{info}");
    let want = if rest.is_empty() {
        format!("loops:{loops}")
    } else {
        format!("loops:{loops}, {rest}")
    };
    assert_eq!(tail, want, "{info}");
}

/// EXPLAIN ANALYZE (D12.12, the statement and its output) through the session: the result
/// columns, the static columns, and the runtime columns read after the target plan ran. The
/// root operator's row ends with `RU:0.00` (resource control is not ported; temporary ruling
/// in docs/testing/rulings.toml). The mock store returns no execution details, so the cop
/// operators have no runtime stats here (`actRows` 0, empty `execution info`, as Go prints an
/// operator without stats); the cop stats are compared with Go on a cluster.
///
/// The hash aggregation gets its disk tracker (the `0 Bytes` of step 3) only while the global
/// `tidb_enable_tmp_storage_on_oom` is ON (`HashAggExec.initForParallelExec`), and the spill
/// tests of this binary switch it OFF for a while: the test holds `GLOBAL_OOM_TEST_LOCK`, which
/// those tests hold while they change it and restore it before they release it.
#[test]
fn explain_analyze_end_to_end() {
    use tidb_base::blocked::blocked_by;
    use tidb_base::mysql::{MaxBlobWidth, TypeString, UnsignedFlag};
    use tidb_sessionctx::variable::tidb_vars::EnableTmpStorageOnOOM;

    let _oom_guard = GLOBAL_OOM_TEST_LOCK.lock();
    assert!(
        EnableTmpStorageOnOOM.load(std::sync::atomic::Ordering::SeqCst),
        "tidb_enable_tmp_storage_on_oom is ON by default"
    );

    let rt = super::join_results::runtime();
    let _enter = rt.enter();
    let (_store, mut s) = sysbench_session();
    let explain_col = |name: &str| Col {
        name: name.to_owned(),
        org_name: String::new(),
        table: String::new(),
        org_table: String::new(),
        schema: "INFORMATION_SCHEMA".to_owned(),
        tp: TypeString,
        flen: MaxBlobWidth,
        decimal: 0,
        flag: UnsignedFlag as u32,
        charset: "utf8mb4".to_owned(),
    };
    let cols_of = |names: &[&str]| names.iter().map(|n| explain_col(n)).collect::<Vec<_>>();
    let analyze_cols = cols_of(&[
        "id",
        "estRows",
        "actRows",
        "task",
        "access object",
        "execution info",
        "operator info",
        "memory",
        "disk",
    ]);

    // 1. Point get, default and brief formats.
    for (sql, id) in [
        (
            "EXPLAIN ANALYZE SELECT c FROM sbtest1 WHERE id = 1",
            "Point_Get_1",
        ),
        (
            "EXPLAIN ANALYZE FORMAT = 'brief' SELECT c FROM sbtest1 WHERE id = 1",
            "Point_Get",
        ),
    ] {
        let (cols, rows) = run_text(&mut s, sql).unwrap();
        assert_eq!(cols, analyze_cols, "{sql}");
        assert_eq!(rows.len(), 1, "{sql}");
        let r = &rows[0];
        assert_eq!(
            [&r[..5], &r[6..]].concat(),
            [
                id,
                "1.00",
                "1",
                "root",
                "table:sbtest1",
                "handle:1",
                "N/A",
                "N/A"
            ],
            "{sql}"
        );
        assert_basic_exec_info(&r[5], 2, "RU:0.00");
    }

    // 2. Verbose: estCost, a reader over a cop selection.
    let sql = "EXPLAIN ANALYZE FORMAT = 'verbose' SELECT * FROM sbtest1 WHERE id BETWEEN 1 AND 5";
    let (cols, rows) = run_text(&mut s, sql).unwrap();
    assert_eq!(
        cols,
        cols_of(&[
            "id",
            "estRows",
            "estCost",
            "actRows",
            "task",
            "access object",
            "execution info",
            "operator info",
            "memory",
            "disk",
        ])
    );
    let (_, plain) = run_text(
        &mut s,
        "EXPLAIN FORMAT = 'verbose' SELECT * FROM sbtest1 WHERE id BETWEEN 1 AND 5",
    )
    .unwrap();
    assert_eq!(rows.len(), plain.len());
    for (r, p) in rows.iter().zip(&plain) {
        // The static columns are those of EXPLAIN.
        assert_eq!([&r[..3], &r[4..6], &r[7..8]].concat(), p[..], "{rows:?}");
    }
    assert_eq!(rows[0][3], "5");
    assert_basic_exec_info(&rows[0][6], 2, "RU:0.00");
    assert_ne!(
        rows[0][8], "N/A",
        "the reader's memory tracker: {:?}",
        rows[0]
    );
    assert_eq!(rows[0][9], "N/A");
    for r in &rows[1..] {
        assert_eq!(
            [&r[3][..], &r[6], &r[8], &r[9]],
            ["0", "", "N/A", "N/A"],
            "{r:?}"
        );
    }

    // 3. A root aggregation registering its own stats, and a projection's concurrency.
    let sql =
        "EXPLAIN ANALYZE SELECT k, COUNT(*) FROM sbtest1 WHERE id BETWEEN 1 AND 10 GROUP BY k";
    let (_, rows) = run_text(&mut s, sql).unwrap();
    let ids: Vec<&str> = rows.iter().map(|r| r[0].as_str()).collect();
    assert_eq!(
        ids,
        [
            "Projection_5",
            "└─HashAgg_8",
            "  └─TableReader_15",
            "    └─TableRangeScan_14"
        ]
    );
    let act_rows: Vec<&str> = rows.iter().map(|r| r[2].as_str()).collect();
    assert_eq!(act_rows, ["10", "10", "10", "0"]);
    let proj = &rows[0][5];
    assert!(
        proj.starts_with("time:") && proj.ends_with(", RU:0.00, Concurrency:OFF"),
        "{proj}"
    );
    assert!(
        rows[1][5].contains(", partial_worker:{wall_time:"),
        "{:?}",
        rows[1]
    );
    assert!(
        rows[1][5].contains("}, final_worker:{wall_time:"),
        "{:?}",
        rows[1]
    );
    assert_eq!(rows[1][8], "0 Bytes", "the aggregation's disk tracker");

    // 4. tidb_json: the runtime fields of each node.
    let sql = "EXPLAIN ANALYZE FORMAT = 'tidb_json' SELECT c FROM sbtest1 WHERE id IN (1, 2)";
    let (cols, rows) = run_text(&mut s, sql).unwrap();
    assert_eq!(cols, cols_of(&["TiDB_JSON"]));
    let json = &rows[0][0];
    let info_at = json.find("\"executeInfo\": \"").expect(json) + 16;
    let info_end = info_at + json[info_at..].find('"').unwrap();
    assert_basic_exec_info(&json[info_at..info_end], 2, "RU:0.00");
    let want = format!(
        "[\n    {{\n        \"id\": \"Batch_Point_Get_1\",\n        \"estRows\": \"2.00\",\n        \"actRows\": \"2\",\n        \"taskType\": \"root\",\n        \"accessObject\": \"table:sbtest1\",\n        \"executeInfo\": \"{}\",\n        \"operatorInfo\": \"handle:[1 2], keep order:false, desc:false\",\n        \"memoryInfo\": \"N/A\",\n        \"diskInfo\": \"N/A\"\n    }}\n]\n",
        &json[info_at..info_end]
    );
    assert_eq!(json, &want);

    // 5. Boundary stub: memory debug mode (`X`). The session runs the next statement normally.
    s.vars_mut().memory_debug_mode_min_heap_in_use = 1 << 30;
    s.vars_mut().memory_debug_mode_alarm_ratio = 1;
    let err = run_text(&mut s, "EXPLAIN ANALYZE SELECT c FROM sbtest1 WHERE id = 1").unwrap_err();
    assert_eq!(blocked_by(&err), Some("X"), "{err}");
    s.vars_mut().memory_debug_mode_min_heap_in_use = 0;
    s.vars_mut().memory_debug_mode_alarm_ratio = 0;

    // 6. FORMAT = 'true_card_cost': recalculates cost with true cardinality after execution and
    // emits the three calibration warnings (`cost formula`, `factor costs`, `factor weights`).
    let (cols, rows) = run_text(
        &mut s,
        "EXPLAIN ANALYZE FORMAT = 'true_card_cost' SELECT c FROM sbtest1 WHERE id BETWEEN 1 AND 5",
    )
    .unwrap();
    assert_eq!(
        cols,
        cols_of(&[
            "id",
            "estRows",
            "estCost",
            "costFormula",
            "actRows",
            "task",
            "access object",
            "execution info",
            "operator info",
            "memory",
            "disk",
        ])
    );
    assert_eq!(rows.len(), 3, "{rows:?}");
    assert_eq!(rows[0][4], "5", "TableReader actRows");
    assert!(
        rows[0][3].contains("tikv_scan_factor(") && rows[0][3].contains("tidb_kv_net_factor("),
        "TableReader costFormula should contain calibrated cost formula: {}",
        rows[0][3]
    );
    let warns: Vec<String> = s
        .vars()
        .stmt_ctx()
        .get_warnings()
        .into_iter()
        .map(|w| w.err.to_string())
        .collect();
    assert_eq!(warns.len(), 3, "expected 3 calibration warnings: {warns:?}");
    assert_eq!(warns[0], format!("cost formula: {}", rows[0][3]));
    assert!(warns[1].starts_with("factor costs: {"), "{warns:?}");
    assert!(warns[2].starts_with("factor weights: {"), "{warns:?}");

    // Root Sort over TableReader uses TableReader's true actRows (5) in its recalculated costFormula.
    let (_, sort_rows) = run_text(
        &mut s,
        "EXPLAIN ANALYZE FORMAT = 'true_card_cost' SELECT c FROM sbtest1 WHERE id BETWEEN 1 AND 5 ORDER BY c",
    )
    .unwrap();
    assert!(sort_rows[0][0].starts_with("Sort_"), "{sort_rows:?}");
    assert_eq!(sort_rows[0][4], "5", "Sort actRows");
    assert!(
        sort_rows[0][3].contains("orderCPU(5*log(5)*tidb_cpu_factor(49.9))"),
        "Sort costFormula should use true cardinality 5: {}",
        sort_rows[0][3]
    );
    let sort_warns: Vec<String> = s
        .vars()
        .stmt_ctx()
        .get_warnings()
        .into_iter()
        .map(|w| w.err.to_string())
        .collect();
    assert_eq!(sort_warns.len(), 3, "{sort_warns:?}");
    assert_eq!(sort_warns[0], format!("cost formula: {}", sort_rows[0][3]));
    assert!(
        sort_warns[1].contains("\"tidb_cpu_factor\":"),
        "{sort_warns:?}"
    );
    assert!(
        sort_warns[2].contains("\"tidb_cpu_factor\":"),
        "{sort_warns:?}"
    );

    // Fast-plan PointGet under true_card_cost produces 0.00 cost and N/A costFormula with no warnings.
    let (_, pg_rows) = run_text(
        &mut s,
        "EXPLAIN ANALYZE FORMAT = 'true_card_cost' SELECT c FROM sbtest1 WHERE id = 1",
    )
    .unwrap();
    assert_eq!(pg_rows.len(), 1);
    assert_eq!(pg_rows[0][2], "0.00");
    assert_eq!(pg_rows[0][3], "N/A");
    assert_eq!(pg_rows[0][4], "1");
    assert!(s.vars().stmt_ctx().get_warnings().is_empty());

    let (_, rows) = run_text(&mut s, "SELECT c FROM sbtest1 WHERE id = 3").unwrap();
    assert_eq!(rows, texts(&[&["c3"]]));
}

/// The plan id at the end of an EXPLAIN row's `id` (`└─TableReader_7` → 7).
fn explain_row_plan_id(row: &[String]) -> i64 {
    row[0]
        .rsplit('_')
        .next()
        .and_then(|n| n.parse().ok())
        .unwrap_or_else(|| panic!("no plan id in {row:?}"))
}

/// EXPLAIN ANALYZE (D12.12, the statement and its output) spec §8 item 1: the runtime stats
/// collection the executors record into is the one in the session's statement context, which
/// EXPLAIN ANALYZE renders from. Two record paths are checked: the basic stats an executor
/// takes when it is built (`newExecutorStats`, the reader's and the aggregation's rows), and
/// the stats an executor registers through the statement context it runs with (`ExecCtx.stmt`:
/// the hash aggregation's `HashAggRuntimeStats`, registered in `Close`). (The mock store returns
/// no execution details, so the coprocessor client's cop stats are checked against a cluster.) The statement runs twice, so the
/// second run uses the collection `ResetContextOfStmt` recycles (#685): its numbers are the
/// second run's only.
#[test]
fn executors_record_into_the_statement_contexts_runtime_stats_coll() {
    let rt = super::join_results::runtime();
    let _enter = rt.enter();
    let (_store, mut s) = sysbench_session();
    let sql = "SELECT k, COUNT(*) FROM sbtest1 WHERE id BETWEEN 1 AND 10 GROUP BY k";
    let (_, plan) = run_text(&mut s, &format!("EXPLAIN {sql}")).unwrap();
    let ids: Vec<(String, i64)> = plan
        .iter()
        .map(|r| (r[0].clone(), explain_row_plan_id(r)))
        .collect();
    let id_of = |name: &str| {
        ids.iter()
            .find(|(n, _)| {
                n.trim_start_matches(['└', '─', ' ', '│', '├'])
                    .starts_with(name)
            })
            .unwrap_or_else(|| panic!("no {name} in {ids:?}"))
            .1
    };
    let agg = id_of("HashAgg");
    let reader = id_of("TableReader");
    for run in 0..2 {
        let (_, rows) = run_text(&mut s, sql).unwrap();
        assert_eq!(rows.len(), 10, "run {run}");
        let coll =
            s.vars().stmt_ctx().runtime_stats_coll.clone().expect(
                "tidb_enable_collect_execution_info is ON: every statement has a collection",
            );
        // newExecutorStats: the reader's basic stats, taken at build time.
        assert!(coll.exists_root_stats(reader), "run {run}: {ids:?}");
        assert_eq!(coll.get_plan_act_rows(agg), 10, "run {run}");
        assert_eq!(coll.get_plan_act_rows(reader), 10, "run {run}");
        // HashAggExec.Close registers through ExecCtx.stmt.
        let agg_info = coll.get_root_stats(agg).string();
        assert!(
            agg_info.starts_with("time:") && agg_info.contains("partial_worker:"),
            "run {run}: {agg_info}"
        );
    }
}

/// `LIKE` and `IN` (the LIKE function class, D08.6, and the IN function class, D08.9) run on
/// tidb-rs, in the select list and in the filter, over the text protocol and over
/// `PREPARE` / `EXECUTE` of `k IN (?, ?)`.
///
/// The column of a LIKE or IN expression is the type Go v8.5.8 gives the function:
/// `newBaseBuiltinFuncWithTp` returns `BIGINT BINARY`, `getFunction` sets the length to 1,
/// the rewriter marks a boolean function `IsBooleanFlag`, and neither function is in a set of
/// `adjustNullFlagForReturnType`, so it stays nullable even over NOT NULL columns. The same
/// type is in Go's govec `rewrite` records of `in` and `like` (`[8, 524416, 1, 0, ...]`).
#[test]
fn like_and_in_run_with_exact_rows_and_column_metadata() {
    use tidb_base::mysql::{BinaryFlag, IsBooleanFlag, TypeLonglong};
    let rt = multi_thread_runtime();
    let _enter = rt.enter();
    let (_store, mut s) = sysbench_cached_session();
    let bool_col = |name: &str| {
        expr_col(
            name,
            TypeLonglong,
            1,
            0,
            (BinaryFlag | IsBooleanFlag) as u32,
            "binary",
        )
    };
    let cases: Vec<(&str, Ran)> = vec![
        (
            "SELECT id, c LIKE 'c1%' FROM sbtest1 WHERE id BETWEEN 9 AND 11",
            (
                vec![col_id(), bool_col("c LIKE 'c1%'")],
                texts(&[&["9", "0"], &["10", "1"], &["11", "1"]]),
            ),
        ),
        (
            "SELECT id, k IN (30, 50, NULL), c IN ('c2', 'c3') FROM sbtest1 WHERE id BETWEEN 2 AND 5",
            (
                vec![
                    col_id(),
                    bool_col("k IN (30, 50, NULL)"),
                    bool_col("c IN ('c2', 'c3')"),
                ],
                texts(&[
                    &["2", "NULL", "1"],
                    &["3", "1", "1"],
                    &["4", "NULL", "0"],
                    &["5", "1", "0"],
                ]),
            ),
        ),
        (
            "SELECT c FROM sbtest1 WHERE id BETWEEN 1 AND 30 AND c LIKE 'c1_'",
            (
                vec![col_c()],
                (10..=19).map(|id| vec![format!("c{id}")]).collect(),
            ),
        ),
        (
            "SELECT c FROM sbtest1 WHERE id BETWEEN 1 AND 30 AND pad IN ('p7', 'p21', 'p99', 'x')",
            (vec![col_c()], texts(&[&["c7"], &["c21"]])),
        ),
        (
            "SELECT c FROM sbtest1 WHERE id BETWEEN 1 AND 30 AND c NOT LIKE '%1%' AND k NOT IN (20, 30)",
            (
                vec![col_c()],
                [4, 5, 6, 7, 8, 9, 20, 22, 23, 24, 25, 26, 27, 28, 29, 30]
                    .iter()
                    .map(|id| vec![format!("c{id}")])
                    .collect(),
            ),
        ),
    ];
    for (sql, want) in cases {
        let got = run_text(&mut s, sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
        assert_eq!(got, want, "{sql}");
    }

    let sql = "SELECT c FROM sbtest1 WHERE id BETWEEN 1 AND 30 AND k IN (?, ?)";
    let info = block_on(s.prepare_stmt(sql)).unwrap();
    let prepared_cols: Vec<Col> = info.fields.iter().map(col_of).collect();
    assert_eq!(prepared_cols, vec![col_c()]);
    // The parameters are constants only in the context (`ConstOnlyInContext`), so they stay
    // out of the hash set of constants and the plan is cached (Go does not skip the cache).
    for (idx, (a, b, want)) in [
        (30, 70, texts(&[&["c3"], &["c7"]])),
        (300, 110, texts(&[&["c11"], &["c30"]])),
        (5, 6, Vec::new()),
    ]
    .into_iter()
    .enumerate()
    {
        let what = format!("{sql} ({a}, {b})");
        let (cols, rows) = run_prepared(
            &mut s,
            info.stmt_id,
            vec![new_int_datum(a), new_int_datum(b)],
        )
        .unwrap_or_else(|e| panic!("{what}: {e}"));
        assert_eq!(cols, prepared_cols, "{what}");
        assert_eq!(rows, want, "{what}");
        assert_eq!(
            s.vars().found_in_plan_cache,
            idx > 0,
            "{what}: FoundInPlanCache"
        );
        assert_eq!(
            s.vars().stmt_ctx().warning_count(),
            0,
            "{what}: warning_count"
        );
    }
    s.drop_prepared_stmt(info.stmt_id).unwrap();
}

/// A prepared batch point get (`id IN (?, ...)` over the int primary key, the fast plan) keeps
/// its cached plan after an EXECUTE whose handles hold a duplicate, so the next EXECUTE with
/// as many distinct handles as parameters still hits the cache with no warning (#789, #756).
/// That is Go v8.5.8 with the instance plan cache on: it clones the plan before `Put`
/// (`plan_cache.go:320-328`) and on every hit (`plan_cache.go:253-256`;
/// `BatchPointGetPlan.CloneForPlanCache` deep-copies `Handles`,
/// `plan_clone_generated.go:301-304`), so `PrunePartitionsAndValues` deduplicates a copy.
/// Go's default session-level cache instead keeps the deduplicated handles in the cached plan
/// and warns `skip plan-cache: plan rebuild failed, rebuild to get an unsafe range, Handles
/// length diff` on the next EXECUTE (the rebuild, `plan_cache_rebuild.go:240-260`, which is
/// not ported); tidb-rs ports only the instance-level cache (A3, the
/// plan cache's architecture exception; ledger R14, the instance cache on by default, and
/// R56, this warning in `tools/ab`). The sequences are `IN (1, 1)` then `IN (1, 2)` (#756),
/// the TPC-C `no_item_batch` edge cases of `tools/ab` (scaled to the 100 rows here: a
/// duplicate, then ids that are all missing, 0 and -1 among them) and
/// `tools/ab/workloads/prepared.sql:33`.
/// The rows are Go's: the handles in the IN list's order, a duplicate read once, a missing id
/// skipped.
#[test]
fn prepared_batch_point_get_after_duplicate_handles_still_hits_the_cache() {
    use tidb_planner::base::PhysicalKind;
    let rt = multi_thread_runtime();
    let _enter = rt.enter();
    let (_store, mut s) = sysbench_cached_session();
    let id_c = |ids: &[i64]| -> Vec<Vec<String>> {
        ids.iter()
            .map(|id| vec![id.to_string(), format!("c{id}")])
            .collect()
    };
    let id_k = |ids: &[i64]| -> Vec<Vec<String>> {
        ids.iter()
            .map(|id| vec![id.to_string(), (id * 10).to_string()])
            .collect()
    };
    // One EXECUTE: its parameters and the rows it must return.
    type Execution = (Vec<i64>, Vec<Vec<String>>);
    let cases: [(&str, Vec<Execution>); 3] = [
        // #756: the shortest sequence, a duplicate handle then two distinct ones.
        (
            "SELECT id, c FROM sbtest1 WHERE id IN (?, ?)",
            vec![(vec![1, 1], id_c(&[1])), (vec![1, 2], id_c(&[1, 2]))],
        ),
        (
            "SELECT id, c FROM sbtest1 WHERE id IN (?, ?, ?, ?, ?)",
            vec![
                (vec![2, 3, 4, 5, 6], id_c(&[2, 3, 4, 5, 6])),
                (vec![50, 1, 50, 100, 42], id_c(&[50, 1, 100, 42])),
                (vec![0, -1, 101, 102, 103], Vec::new()),
                (vec![7, 8, 9, 10, 11], id_c(&[7, 8, 9, 10, 11])),
            ],
        ),
        (
            "SELECT id, k FROM sbtest1 WHERE id IN (?, ?, ?)",
            vec![
                (vec![1, 2, 3], id_k(&[1, 2, 3])),
                (vec![42, 7, 100001], id_k(&[42, 7])),
                (vec![5, 5, 5], id_k(&[5])),
                (vec![3, 2, 1], id_k(&[3, 2, 1])),
            ],
        ),
    ];
    for (sql, executions) in cases {
        let info = block_on(s.prepare_stmt(sql)).unwrap();
        let prepared_cols: Vec<Col> = info.fields.iter().map(col_of).collect();
        for (idx, (params, want)) in executions.into_iter().enumerate() {
            let what = format!("{sql} {params:?}");
            let (cols, rows) = run_prepared(
                &mut s,
                info.stmt_id,
                params.iter().map(|&v| new_int_datum(v)).collect(),
            )
            .unwrap_or_else(|e| panic!("{what}: {e}"));
            assert!(
                s.vars().stmt_ctx().get_plan().is_some_and(|p| p
                    .downcast_ref::<tidb_planner::PhysicalPlanRef>()
                    .is_some_and(|p| p.kind() == PhysicalKind::BatchPointGet)),
                "{what}: the fast plan's batch point get"
            );
            assert_eq!(cols, prepared_cols, "{what}");
            assert_eq!(rows, want, "{what}");
            assert_eq!(
                s.vars().found_in_plan_cache,
                idx > 0,
                "{what}: FoundInPlanCache"
            );
            assert_eq!(
                s.vars().stmt_ctx().warning_count(),
                0,
                "{what}: warning_count"
            );
        }
        s.drop_prepared_stmt(info.stmt_id).unwrap();
    }
}

/// `IN` over INT drops a constant whose int64 bits equal an earlier constant of the other
/// signedness, as Go v8.5.8 does: this pins a known Go bug (#765, go-bug-kept: the owner kept
/// Go's behaviour). Go's `buildHashMapForConstArgs` keys the constants by their bits, so in
/// `IN (18446744073709551615, -1)` the -1 is pruned and the lookup then rejects the signed -1
/// on its signedness: `-1 IN (18446744073709551615, -1)` is 0 (MySQL: 1), while the list in
/// the other order gives 1. TiKV keys its set the same way (impl_compare_in.rs), and the
/// pushed expression carries only the first constant. `k + -11` is the signed -1 on row 1 (9
/// on row 2). Both drivers. When Go fixes #765, this test changes.
#[test]
fn in_drops_a_constant_whose_bits_collide_across_signedness_as_go_does() {
    let (_store, mut s) = sysbench_cached_session();
    let cases: [(&str, Vec<Vec<String>>); 8] = [
        ("SELECT -1 IN (18446744073709551615, -1)", texts(&[&["0"]])),
        ("SELECT -1 IN (-1, 18446744073709551615)", texts(&[&["1"]])),
        (
            "SELECT CAST(18446744073709551615 AS UNSIGNED) IN (-1, 18446744073709551615)",
            texts(&[&["0"]]),
        ),
        (
            "SELECT id, (k + -11) IN (18446744073709551615, -1) FROM sbtest1 WHERE id BETWEEN 1 AND 2",
            texts(&[&["1", "0"], &["2", "0"]]),
        ),
        (
            "SELECT id, (k + -11) IN (-1, 18446744073709551615) FROM sbtest1 WHERE id BETWEEN 1 AND 2",
            texts(&[&["1", "1"], &["2", "0"]]),
        ),
        (
            "SELECT id, CAST(k + -11 AS UNSIGNED) IN (-1, 18446744073709551615) FROM sbtest1 WHERE id BETWEEN 1 AND 2",
            texts(&[&["1", "0"], &["2", "0"]]),
        ),
        // Pushed to the mock store, whose in_int evaluates as TiKV does.
        (
            "SELECT COUNT(*) FROM sbtest1 WHERE id BETWEEN 1 AND 3 AND (k + -11) IN (18446744073709551615, -1)",
            texts(&[&["0"]]),
        ),
        (
            "SELECT COUNT(*) FROM sbtest1 WHERE id BETWEEN 1 AND 3 AND (k + -11) IN (-1, 18446744073709551615)",
            texts(&[&["1"]]),
        ),
    ];
    for vectorized in [true, false] {
        s.vars_mut().enable_vectorized_expression = vectorized;
        for (sql, want) in &cases {
            let (_, rows) = run_text(&mut s, sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
            assert_eq!(&rows, want, "{sql} (vectorized {vectorized})");
        }
    }
    s.vars_mut().enable_vectorized_expression = true;

    // The filter is pushed to TiKV with the first constant only, in either order.
    for (list, kept) in [
        ("18446744073709551615, -1", "18446744073709551615)"),
        ("-1, 18446744073709551615", "-1)"),
    ] {
        let sql = format!(
            "EXPLAIN SELECT COUNT(*) FROM sbtest1 WHERE id BETWEEN 1 AND 3 AND (k + -11) IN ({list})"
        );
        let (_, rows) = run_text(&mut s, &sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
        let plan = rows
            .iter()
            .map(|r| r.join("\t"))
            .collect::<Vec<_>>()
            .join("\n");
        let in_rows: Vec<&str> = plan.lines().filter(|l| l.contains("in(plus(")).collect();
        assert_eq!(in_rows.len(), 1, "{sql}:\n{plan}");
        let fields: Vec<&str> = in_rows[0].split('\t').collect();
        assert_eq!(fields[2], "cop[tikv]", "{sql}:\n{plan}");
        assert!(
            fields[4].ends_with(&format!("in(plus(test.sbtest1.k, -11), {kept}")),
            "{sql}:\n{plan}"
        );
        assert_eq!(s.vars().stmt_ctx().warning_count(), 0, "{sql}");
    }
}

/// The access path of the last executed plan, one entry per operator that reads or filters:
/// `PointGet(<handle>)`, `BatchPointGet[<handles>]`, `IndexRangeScan(<index>)[<ranges>]`,
/// `TableScan[<ranges>]`, `TableDual`, `Selection`.
fn access_path(s: &Session) -> Vec<String> {
    use tidb_planner::core::flat_plan::flatten_physical_plan;
    use tidb_planner::core::physical_plans::{
        PhysicalIndexScan, PhysicalSelection, PhysicalTableDual, PhysicalTableScan,
    };
    use tidb_planner::core::point_get_plan::{BatchPointGetPlan, PointGetPlan};
    let ranges = |rs: &[tidb_sessionctx::ranger::types::Range]| {
        rs.iter()
            .map(|r| String::from_utf8_lossy(&r.string()).into_owned())
            .collect::<Vec<_>>()
            .join(" ")
    };
    let plan = s.last_executed_plan().expect("a compiled plan");
    let flat = flatten_physical_plan(Some(plan), false).expect("a flat plan");
    flat.main
        .0
        .iter()
        .filter_map(|op| {
            let o = op.origin.as_any();
            if let Some(p) = o.downcast_ref::<PointGetPlan>() {
                let h = p.handle.as_ref().map(|h| h.to_string()).unwrap_or_default();
                Some(format!("PointGet({h})"))
            } else if let Some(p) = o.downcast_ref::<BatchPointGetPlan>() {
                let hs: Vec<String> = p.handles.iter().map(|h| h.to_string()).collect();
                Some(format!("BatchPointGet[{}]", hs.join(" ")))
            } else if let Some(p) = o.downcast_ref::<PhysicalIndexScan>() {
                Some(format!(
                    "IndexRangeScan({})[{}]",
                    p.index.name.o,
                    ranges(&p.ranges)
                ))
            } else if let Some(p) = o.downcast_ref::<PhysicalTableScan>() {
                Some(format!("TableScan[{}]", ranges(&p.ranges)))
            } else if o.downcast_ref::<PhysicalTableDual>().is_some() {
                Some("TableDual".to_owned())
            } else if o.downcast_ref::<PhysicalSelection>().is_some() {
                Some("Selection".to_owned())
            } else {
                None
            }
        })
        .collect()
}

/// The access path of an `IN` list with -1 and 18446744073709551615 on a BIGINT primary key
/// and on an indexed BIGINT column is Go v8.5.8's, including Go's known fault (#765,
/// go-bug-kept: the owner kept Go's behaviour). Go keys the IN constants by their int64 bits,
/// so the later of the two is pruned as a duplicate, and the pruned list also gives the
/// ranges: with 18446744073709551615 first, the -1 is gone, the range of the overflowing
/// constant is dropped by the range builder, and the plan is a TableDual (or only the other
/// points) that misses the row of -1; with -1 first, the plan is a point on -1. The IN is
/// wholly an access condition, so no Selection is left. Table `tb (id BIGINT PRIMARY KEY,
/// b BIGINT NOT NULL, c INT, KEY ib (b))` with the rows (-1, -1, 100), (1, 10, 101),
/// (2, 20, 102). Go's plans, measured on v8.5.8 with the tracker's findbest harness over the
/// same table, are in the comments (the fast plan declines every statement, because
/// 18446744073709551615 overflows the signed handle in `getPointGetValue`, so `DoOptimize`
/// plans them). When Go fixes #765, this test changes.
#[test]
fn in_with_colliding_constants_plans_the_access_path_as_go_does() {
    use tidb_base::mysql::{MultipleKeyFlag, NotNullFlag, PriKeyFlag, TypeLong, TypeLonglong};
    use tidb_model::{ColumnInfo, DBInfo, IndexColumn, IndexInfo, StatePublic, TableInfo};
    use tidb_parser::model::CIStr;
    use tidb_parser::types::{FieldType, UnspecifiedLength};
    let col = |id: i64, name: &str, offset: isize, tp: u8, flen: isize, flags: usize| {
        let mut ft = FieldType::new(tp);
        ft.set_flen(flen);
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
    };
    let table_id = 220;
    let tb = TableInfo {
        id: table_id,
        dbid: TEST_DB_ID,
        name: CIStr::new("tb"),
        columns: Some(vec![
            col(1, "id", 0, TypeLonglong, 20, NotNullFlag | PriKeyFlag),
            col(2, "b", 1, TypeLonglong, 20, NotNullFlag | MultipleKeyFlag),
            col(3, "c", 2, TypeLong, 11, 0),
        ]),
        indices: Some(vec![Arc::new(IndexInfo {
            id: 1,
            name: CIStr::new("ib"),
            table: CIStr::new("tb"),
            columns: Some(vec![IndexColumn {
                name: CIStr::new("b"),
                offset: 1,
                length: UnspecifiedLength,
                ..Default::default()
            }]),
            state: StatePublic,
            ..Default::default()
        })]),
        pk_is_handle: true,
        state: StatePublic,
        version: 5,
        max_column_id: 3,
        max_index_id: 1,
        ..Default::default()
    };
    let mut db = DBInfo {
        id: TEST_DB_ID,
        name: CIStr::new("test"),
        state: StatePublic,
        ..Default::default()
    };
    db.deprecated.tables = Some(vec![Arc::new(tb)]);
    let mut isb = tidb_infoschema::new_builder(None, None, tidb_infoschema::new_data());
    block_on(isb.init_with_db_infos(vec![db], vec![], vec![], 1)).unwrap();
    let is = Arc::new(block_on(isb.build(1)));

    let store = MockStore::new(10);
    for (id, b, c) in [(-1_i64, -1_i64, 100_i64), (1, 10, 101), (2, 20, 102)] {
        let mut enc = tidb_tablecodec::rowcodec::Encoder::default();
        enc.enable = true;
        let row = [new_int_datum(b), new_int_datum(c)];
        let val = tidb_tablecodec::encode_row(None, &row, &[2, 3], None, Some(&mut enc)).unwrap();
        let key = tidb_tablecodec::encode_row_key_with_handle(
            table_id,
            &tidb_kv::Handle::Int(tidb_kv::key::IntHandle(id)),
        );
        let mut idx_val = Vec::new();
        tidb_codec::codec::encode_key(
            &tidb_base::gostd::time::utc(),
            &mut idx_val,
            &[new_int_datum(b), new_int_datum(id)],
        )
        .unwrap();
        let idx_key = tidb_tablecodec::encode_index_seek_key(table_id, 1, &idx_val);
        let mut rows = store.rows.lock();
        rows.insert(key.0, val);
        rows.insert(idx_key.0, vec![b'0']);
    }
    let cache = new_test_cache();
    let mut s = cached_session(&store, is, &cache);

    // (statement, rows, access path); Go's plan in the comment.
    type Case<'a> = (&'a str, Vec<Vec<String>>, &'a [&'a str]);
    let cases: [Case<'_>; 12] = [
        // Go: Dual (the -1 is pruned; MySQL returns the row 100).
        (
            "SELECT c FROM tb WHERE id IN (18446744073709551615, -1)",
            Vec::new(),
            &["TableDual"],
        ),
        // Go: PointGet(Handle(tb.id)-1).
        (
            "SELECT c FROM tb WHERE id IN (-1, 18446744073709551615)",
            texts(&[&["100"]]),
            &["PointGet(-1)"],
        ),
        // Go: PointGet(Handle(tb.id)1) (the -1 is pruned).
        (
            "SELECT c FROM tb WHERE id IN (18446744073709551615, -1, 1)",
            texts(&[&["101"]]),
            &["PointGet(1)"],
        ),
        // Go: BatchPointGet(Handle(tb.id)[-1 1]).
        (
            "SELECT c FROM tb WHERE id IN (-1, 18446744073709551615, 1)",
            texts(&[&["100"], &["101"]]),
            &["BatchPointGet[-1 1]"],
        ),
        // Go: PointGet(Handle(tb.id)-2) (no collision).
        (
            "SELECT c FROM tb WHERE id IN (18446744073709551615, -2)",
            Vec::new(),
            &["PointGet(-2)"],
        ),
        // Go: BatchPointGet(Handle(tb.id)[-2 1]) (no collision).
        (
            "SELECT c FROM tb WHERE id IN (18446744073709551615, -2, 1)",
            texts(&[&["101"]]),
            &["BatchPointGet[-2 1]"],
        ),
        // Go: Dual (the -1 is pruned; MySQL returns the row -1).
        (
            "SELECT id FROM tb WHERE b IN (18446744073709551615, -1)",
            Vec::new(),
            &["TableDual"],
        ),
        // Go: IndexReader(Index(tb.ib)[[-1,-1]]).
        (
            "SELECT id FROM tb WHERE b IN (-1, 18446744073709551615)",
            texts(&[&["-1"]]),
            &["IndexRangeScan(ib)[[-1,-1]]"],
        ),
        // Go: IndexReader(Index(tb.ib)[[10,10]]) (the -1 is pruned).
        (
            "SELECT id FROM tb WHERE b IN (18446744073709551615, -1, 10)",
            texts(&[&["1"]]),
            &["IndexRangeScan(ib)[[10,10]]"],
        ),
        // Go: IndexReader(Index(tb.ib)[[-1,-1] [10,10]]).
        (
            "SELECT id FROM tb WHERE b IN (-1, 18446744073709551615, 10)",
            texts(&[&["-1"], &["1"]]),
            &["IndexRangeScan(ib)[[-1,-1] [10,10]]"],
        ),
        // Go: IndexReader(Index(tb.ib)[[-2,-2]]) (no collision).
        (
            "SELECT id FROM tb WHERE b IN (18446744073709551615, -2)",
            Vec::new(),
            &["IndexRangeScan(ib)[[-2,-2]]"],
        ),
        // Go: IndexReader(Index(tb.ib)[[-2,-2] [10,10]]) (no collision).
        (
            "SELECT id FROM tb WHERE b IN (18446744073709551615, -2, 10)",
            texts(&[&["1"]]),
            &["IndexRangeScan(ib)[[-2,-2] [10,10]]"],
        ),
    ];
    for vectorized in [true, false] {
        s.vars_mut().enable_vectorized_expression = vectorized;
        for (sql, want_rows, want_path) in &cases {
            let what = format!("{sql} (vectorized {vectorized})");
            let (_, mut rows) = run_text(&mut s, sql).unwrap_or_else(|e| panic!("{what}: {e}"));
            rows.sort();
            let mut want_rows = want_rows.clone();
            want_rows.sort();
            assert_eq!(rows, want_rows, "{what}: rows");
            assert_eq!(access_path(&s), *want_path, "{what}: access path");
        }
    }
}

/// `CASE WHEN` (the CASE WHEN function class, D08.9) runs on tidb-rs, in the select list
/// and in the filter (pushed to the coprocessor as `CaseWhenString` / `CaseWhenInt`), with the
/// column type Go v8.5.8 gives it: `InferType4ControlFuncs` over the THENs and the ELSE, then
/// `caseWhenFunctionClass.getFunction` clears `NotNullFlag` (no WHEN may be true).
///
/// - three string constants (VAR_STRING): `AggFieldType` merges VAR_STRING with VAR_STRING into
///   VARCHAR (`fieldTypeMergeRules`), the length is the longest THEN / ELSE
///   (`setFlenFromArgs`, 5), the collation is derived from the arguments and no argument is
///   binary, so the flag is 0 (not NOT NULL although every argument is);
/// - two INT columns (the simple CASE form, `CASE k WHEN ..`): INT of length 10 + 1 (signed),
///   decimal 0, charset `binary` and `BinaryFlag` (`AggregateEvalType` of a non-string type).
#[test]
fn case_when_runs_with_exact_rows_and_column_metadata() {
    use tidb_base::mysql::{BinaryFlag, TypeLong, TypeVarchar};
    let rt = multi_thread_runtime();
    let _enter = rt.enter();
    let (_store, mut s) = sysbench_cached_session();
    let str_case = "CASE WHEN k > 30 THEN 'big' WHEN k = 30 THEN 'eq' ELSE 'small' END";
    let int_case = "CASE k WHEN 20 THEN k WHEN 40 THEN id END";
    let cases: Vec<(String, Ran)> = vec![
        (
            format!("SELECT id, {str_case} FROM sbtest1 WHERE id BETWEEN 2 AND 5"),
            (
                vec![
                    col_id(),
                    expr_col(str_case, TypeVarchar, 5, -1, 0, "utf8mb4"),
                ],
                texts(&[&["2", "small"], &["3", "eq"], &["4", "big"], &["5", "big"]]),
            ),
        ),
        (
            format!("SELECT id, {int_case} FROM sbtest1 WHERE id BETWEEN 2 AND 4"),
            (
                vec![
                    col_id(),
                    expr_col(int_case, TypeLong, 11, 0, BinaryFlag as u32, "binary"),
                ],
                texts(&[&["2", "20"], &["3", "NULL"], &["4", "4"]]),
            ),
        ),
        (
            "SELECT c FROM sbtest1 WHERE id BETWEEN 1 AND 30 AND CASE WHEN k > 200 THEN pad ELSE c END = 'c15'"
                .to_owned(),
            (vec![col_c()], texts(&[&["c15"]])),
        ),
        (
            "SELECT c FROM sbtest1 WHERE id BETWEEN 1 AND 30 AND CASE WHEN k < 50 THEN 1 WHEN k > 280 THEN 1 ELSE 0 END = 1"
                .to_owned(),
            (
                vec![col_c()],
                texts(&[&["c1"], &["c2"], &["c3"], &["c4"], &["c29"], &["c30"]]),
            ),
        ),
    ];
    for (sql, want) in cases {
        let got = run_text(&mut s, &sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
        assert_eq!(got, want, "{sql}");
    }
}

/// `EXTRACT` (the EXTRACT function class, D08.7) runs on tidb-rs, in the select list and
/// in the filter (EXTRACT is not pushed to TiKV, so the filter stays in TiDB), with the column
/// type Go v8.5.8 gives it: `newBaseBuiltinFuncWithTp(.., ETInt, ..)`, BIGINT of length 20
/// (`MaxIntWidth`), decimal 0, `BinaryFlag`, charset `binary`, nullable. One statement reaches
/// each of the three signatures (k is 10 * id):
///
/// - `DAY` / `YEAR_MONTH` are date units: the integer argument is cast to DATETIME
///   (`20200100 + id` is 2020-01-0<id>), `builtinExtractDatetimeSig`;
/// - `MINUTE` is a clock unit: the integer argument is cast to TIME (`k * 100` is
///   00:<k>:00), `builtinExtractDurationSig`;
/// - `DAY_MINUTE` / `DAY_SECOND` are both: an integer argument is cast to a string and read
///   by `builtinExtractDatetimeFromStringSig` (not vectorized). The 14 digits of
///   `20200100000000 + id * 1000000 + k * 100` are not a TIME (the hours overflow), so
///   `ParseDuration` falls back to the DATETIME 2020-01-0<id> 00:<k>:00 and keeps its clock;
///   the DATETIME reading has the same clock and a year, so it wins (day * 10000 +
///   hour * 100 + minute). `k * 100 + 5` is the TIME 00:<k>:05 (four digits are no DATETIME
///   with that clock): hour * 10000 + minute * 100 + second.
///
/// `k * 100` is a valid TIME only while k < 60 (id 1 to 5 in the filters): from id 6 the
/// minutes overflow, the CAST to TIME warns and `ParseDuration` in
/// `builtinExtractDatetimeFromStringSig` returns its error, as in Go.
#[test]
fn extract_runs_with_exact_rows_and_column_metadata() {
    use tidb_base::mysql::{BinaryFlag, TypeLonglong};
    let rt = multi_thread_runtime();
    let _enter = rt.enter();
    let (_store, mut s) = sysbench_cached_session();
    let int_col = |name: &str| expr_col(name, TypeLonglong, 20, 0, BinaryFlag as u32, "binary");
    let day = "EXTRACT(DAY FROM 20200100 + id)";
    let year_month = "EXTRACT(YEAR_MONTH FROM 20200100 + id)";
    let minute = "EXTRACT(MINUTE FROM k * 100)";
    let day_minute = "EXTRACT(DAY_MINUTE FROM 20200100000000 + id * 1000000 + k * 100)";
    let day_second = "EXTRACT(DAY_SECOND FROM k * 100 + 5)";
    let cases: Vec<(String, Ran)> = vec![
        (
            format!("SELECT id, {day}, {year_month}, {minute} FROM sbtest1 WHERE id BETWEEN 2 AND 4"),
            (
                vec![col_id(), int_col(day), int_col(year_month), int_col(minute)],
                texts(&[
                    &["2", "2", "202001", "20"],
                    &["3", "3", "202001", "30"],
                    &["4", "4", "202001", "40"],
                ]),
            ),
        ),
        (
            format!("SELECT id, {day_minute}, {day_second} FROM sbtest1 WHERE id BETWEEN 2 AND 4"),
            (
                vec![col_id(), int_col(day_minute), int_col(day_second)],
                texts(&[
                    &["2", "20020", "2005"],
                    &["3", "30030", "3005"],
                    &["4", "40040", "4005"],
                ]),
            ),
        ),
        (
            "SELECT c FROM sbtest1 WHERE id BETWEEN 1 AND 30 AND EXTRACT(DAY FROM 20200100 + id) IN (7, 12)"
                .to_owned(),
            (vec![col_c()], texts(&[&["c7"], &["c12"]])),
        ),
        (
            "SELECT c FROM sbtest1 WHERE id BETWEEN 1 AND 5 AND EXTRACT(MINUTE FROM k * 100) = 50"
                .to_owned(),
            (vec![col_c()], texts(&[&["c5"]])),
        ),
        (
            "SELECT c FROM sbtest1 WHERE id BETWEEN 1 AND 5 AND EXTRACT(DAY_SECOND FROM k * 100 + 5) > 3000"
                .to_owned(),
            (vec![col_c()], texts(&[&["c3"], &["c4"], &["c5"]])),
        ),
    ];
    for (sql, want) in cases {
        let got = run_text(&mut s, &sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
        assert_eq!(got, want, "{sql}");
        assert_eq!(
            s.vars().stmt_ctx().warning_count(),
            0,
            "{sql}: warning_count"
        );
    }
}

/// `DATE_ADD` / `DATE_SUB` / `ADDDATE` / `SUBDATE` (the DATE_ADD / DATE_SUB function class,
/// D08.7) run on tidb-rs with the rows and column types Go v8.5.8 gives them
/// (`addSubDateFunctionClass.getFunction`), one statement per signature (k is 10 * id):
///
/// - a string or an integer date is `builtinAddSubDateAsStringSig`: `VARCHAR` of length 29
///   (`MaxDatetimeFullWidth`), decimal 0, the connection charset, nullable; a pure date string
///   with a date unit stays a date (`'2020-01-0<id+1>'`), a datetime string keeps its clock, and
///   the integer `20200100 + id` with a clock unit becomes a datetime;
/// - a DATETIME date is `builtinAddSubDateDatetimeAnySig`: `DATETIME` of fsp
///   `max(date fsp, interval fsp)`, so `INTERVAL id + 0.5 SECOND` (a decimal of scale 1) gives
///   `DATETIME(1)` of length 21; a DATE date with a date unit gives `DATE` of length 10;
/// - a TIME date with a clock unit is `builtinAddSubDateDurationAnySig`: `TIME` of length 10
///   (a TIME date with a date unit reads the wall clock, so it is left to the vectors).
///
/// The time results are `BinaryFlag` with charset `binary`. A NULL date gives NULL; an invalid
/// date string gives NULL and one `Incorrect datetime value` warning per row, with the date
/// written as `checkMonthDay` writes it (`%d-%d-%d`, so `'2020-13-1'`).
#[test]
fn date_add_runs_with_exact_rows_and_column_metadata() {
    use tidb_base::mysql::{BinaryFlag, TypeDate, TypeDatetime, TypeDuration, TypeVarString};
    let rt = multi_thread_runtime();
    let _enter = rt.enter();
    let (_store, mut s) = sysbench_cached_session();
    let str_col = |name: &str| expr_col(name, TypeVarString, 29, 0, 0, "utf8mb4");
    let time_col = |name: &str, tp: u8, flen: isize, decimal: isize| {
        expr_col(name, tp, flen, decimal, BinaryFlag as u32, "binary")
    };
    let str_day = "DATE_ADD('2020-01-01', INTERVAL id DAY)";
    let str_sub = "SUBDATE('2020-01-10 10:00:00', id)";
    let int_minute = "DATE_ADD(20200100 + id, INTERVAL k MINUTE)";
    let null_date = "DATE_ADD(CASE WHEN id = 3 THEN NULL ELSE '2020-01-01' END, INTERVAL 1 DAY)";
    let dt_hour = "DATE_SUB(CAST('2020-01-01 00:00:00' AS DATETIME), INTERVAL id HOUR)";
    let dt_second = "DATE_ADD(CAST('2020-01-01' AS DATETIME), INTERVAL id + 0.5 SECOND)";
    let date_month = "ADDDATE(CAST('2020-01-31' AS DATE), INTERVAL id MONTH)";
    let time_minute = "DATE_SUB(CAST('10:00:00' AS TIME), INTERVAL k MINUTE)";
    let cases: Vec<(String, Ran)> = vec![
        (
            format!(
                "SELECT id, {str_day}, {str_sub}, {int_minute}, {null_date} FROM sbtest1 WHERE id BETWEEN 2 AND 4"
            ),
            (
                vec![
                    col_id(),
                    str_col(str_day),
                    str_col(str_sub),
                    str_col(int_minute),
                    str_col(null_date),
                ],
                texts(&[
                    &[
                        "2",
                        "2020-01-03",
                        "2020-01-08 10:00:00",
                        "2020-01-02 00:20:00",
                        "2020-01-02",
                    ],
                    &[
                        "3",
                        "2020-01-04",
                        "2020-01-07 10:00:00",
                        "2020-01-03 00:30:00",
                        "NULL",
                    ],
                    &[
                        "4",
                        "2020-01-05",
                        "2020-01-06 10:00:00",
                        "2020-01-04 00:40:00",
                        "2020-01-02",
                    ],
                ]),
            ),
        ),
        (
            format!(
                "SELECT id, {dt_hour}, {dt_second}, {date_month}, {time_minute} FROM sbtest1 WHERE id BETWEEN 2 AND 4"
            ),
            (
                vec![
                    col_id(),
                    time_col(dt_hour, TypeDatetime, 19, 0),
                    time_col(dt_second, TypeDatetime, 21, 1),
                    time_col(date_month, TypeDate, 10, 0),
                    time_col(time_minute, TypeDuration, 10, 0),
                ],
                texts(&[
                    &[
                        "2",
                        "2019-12-31 22:00:00",
                        "2020-01-01 00:00:02.5",
                        "2020-03-31",
                        "09:40:00",
                    ],
                    &[
                        "3",
                        "2019-12-31 21:00:00",
                        "2020-01-01 00:00:03.5",
                        "2020-04-30",
                        "09:30:00",
                    ],
                    &[
                        "4",
                        "2019-12-31 20:00:00",
                        "2020-01-01 00:00:04.5",
                        "2020-05-31",
                        "09:20:00",
                    ],
                ]),
            ),
        ),
    ];
    for (sql, want) in cases {
        let got = run_text(&mut s, &sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
        assert_eq!(got, want, "{sql}");
        assert_eq!(
            s.vars().stmt_ctx().warning_count(),
            0,
            "{sql}: warning_count"
        );
    }

    let bad = "DATE_ADD('2020-13-01', INTERVAL id DAY)";
    let sql = format!("SELECT id, {bad} FROM sbtest1 WHERE id BETWEEN 2 AND 4");
    let got = run_text(&mut s, &sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    assert_eq!(
        got,
        (
            vec![col_id(), str_col(bad)],
            texts(&[&["2", "NULL"], &["3", "NULL"], &["4", "NULL"]])
        ),
        "{sql}"
    );
    let warns: Vec<String> = s
        .vars()
        .stmt_ctx()
        .get_warnings()
        .iter()
        .map(|w| String::from_utf8_lossy(&w.err.error()).into_owned())
        .collect();
    assert_eq!(
        warns,
        vec!["[types:1292]Incorrect datetime value: '2020-13-1'".to_owned(); 3],
        "{sql}: warnings"
    );
}

/// `sbtest1` after `ALTER TABLE sbtest1 SET TIFLASH REPLICA 1` once TiFlash has synced the
/// replica (`TiFlashReplicaInfo` as Go stores it: no JSON tags, so the field names).
fn sbtest1_with_tiflash_replica() -> tidb_model::TableInfo {
    let json = SBTEST1_TABLE_INFO.replacen(
        r#""tiflash_replica": null"#,
        r#""tiflash_replica": {"Count": 1, "LocationLabels": [], "Available": true, "AvailablePartitionIDs": null}"#,
        1,
    );
    assert_ne!(
        json, SBTEST1_TABLE_INFO,
        "the table info names its TiFlash replica"
    );
    let mut t = tidb_model::TableInfo::default();
    t.unmarshal_json(json.as_bytes()).unwrap();
    t.dbid = TEST_DB_ID;
    assert!(t.tiflash_replica.as_ref().is_some_and(|r| r.available));
    t
}

/// [`sysbench_cached_session`] whose `sbtest1` has an available TiFlash replica.
fn sysbench_tiflash_session() -> (Arc<MockStore>, Session) {
    let (store, mut s) = sysbench_cached_session();
    s.set_domain_info_schema(info_schema_with_sbtest1(sbtest1_with_tiflash_replica()));
    (store, s)
}

/// Compiles `sql` the way the session does before running it (without the re-plan) and
/// returns the error of `Compile`.
fn compile_error(s: &mut Session, sql: &str) -> Error {
    let node = parse(sql);
    block_on(s.finish_unfinished_stmt());
    block_on(s.core.prepare_txn_ctx()).unwrap();
    reset_context_of_stmt(&mut s.core, &node, sql).unwrap();
    s.core
        .txn_manager
        .on_stmt_start(&mut s.core.sctx, Some(&node))
        .unwrap();
    let res = tidb_executor::compiler::Compiler.compile(&mut s.core, node, sql);
    s.core.rollback_on_error();
    s.core.txn_manager.on_stmt_end();
    match res {
        Ok(_) => panic!("{sql}: compiled"),
        Err(e) => e,
    }
}

/// The effective isolation read engines of the session, by name.
fn engines(s: &Session) -> Vec<&'static str> {
    s.vars()
        .get_isolation_read_engines()
        .iter()
        .map(|e| e.name())
        .collect()
}

/// A statement over a table with a TiFlash replica stops at the TiFlash / MPP boundary when
/// planned as Go plans it, and the session plans it again with TiKV-only access paths and
/// runs that plan (D05.3 spec §12, ruling R62): the rows and columns are those of the same
/// statement without a replica; EXPLAIN shows the TiKV plan; the session's isolation read
/// engines and `tidb_isolation_read_engines` are unchanged afterwards.
#[test]
fn tiflash_boundary_is_planned_again_with_tikv_paths() {
    use tidb_sessionctx::variable::names::TiDBIsolationReadEngines;
    let (_store, mut s) = sysbench_tiflash_session();
    let engines_before = engines(&s);
    assert!(engines_before.contains(&"tiflash") && engines_before.contains(&"tikv"));
    let sql = "SELECT id, c FROM sbtest1";

    // Without the re-plan, planning stops where the TiFlash path is converted.
    let err = compile_error(&mut s, sql);
    let block = tidb_base::blocked::blocked_by(&err).map(str::to_owned);
    assert!(
        matches!(block.as_deref(), Some("DEF.MPP" | "D10.7")),
        "{sql}: {err}"
    );
    assert!(crate::session::should_replan_without_tiflash(
        s.vars(),
        &err,
        false
    ));

    // Through the session: planned again and run on TiKV.
    let (cols, rows) = run_text(&mut s, sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    assert_eq!(cols, vec![col_id(), col_c()]);
    let want: Vec<Vec<String>> = (1..=100)
        .map(|id| vec![id.to_string(), format!("c{id}")])
        .collect();
    assert_eq!(rows, want);
    assert!(
        s.vars().stmt_ctx().tiflash_access_path_kept.load(SeqCst),
        "the first planning kept the TiFlash path"
    );
    assert_eq!(engines(&s), engines_before);
    // The system variable keeps the user's (here the default) value.
    assert_eq!(
        s.vars().get_system_var(TiDBIsolationReadEngines).0,
        "tikv,tiflash,tidb"
    );
    assert!(s.core.sctx.tiflash_replan_saved_engines.is_none());

    // EXPLAIN is planned the same way: the plan reads TiKV.
    let (_, rows) = run_text(&mut s, &format!("EXPLAIN FORMAT = 'brief' {sql}")).unwrap();
    let tasks: Vec<&str> = rows.iter().map(|r| r[2].as_str()).collect();
    assert_eq!(tasks, vec!["root", "cop[tikv]"], "{rows:?}");
    assert_eq!(engines(&s), engines_before);

    // A prepared statement (EXECUTE goes through Compile too). Go's plan is a TiFlash plan,
    // which the plan cache does not keep: every EXECUTE misses with Go's warning.
    let info = block_on(s.prepare_stmt("SELECT id, c FROM sbtest1 WHERE id > ?")).unwrap();
    // Cache the TiKV plan under a real `tikv,tidb` setting first: the re-plan's cache key is
    // the same, but Go (TiFlash plan) still misses, so the re-plan must not hit it.
    s.vars_mut()
        .set_system_var(TiDBIsolationReadEngines, "tikv,tidb")
        .unwrap();
    for _ in 0..2 {
        run_prepared(&mut s, info.stmt_id, vec![new_int_datum(95)]).unwrap();
    }
    assert!(s.vars().found_in_plan_cache, "cached under tikv,tidb");
    s.vars_mut()
        .set_system_var(TiDBIsolationReadEngines, "tikv,tiflash,tidb")
        .unwrap();
    assert_eq!(engines(&s), engines_before);
    for _ in 0..2 {
        let (cols, rows) = run_prepared(&mut s, info.stmt_id, vec![new_int_datum(95)]).unwrap();
        assert_eq!(cols, vec![col_id(), col_c()]);
        let want: Vec<Vec<String>> = (96..=100)
            .map(|id| vec![id.to_string(), format!("c{id}")])
            .collect();
        assert_eq!(rows, want);
        assert!(!s.vars().found_in_plan_cache, "FoundInPlanCache");
        let warns: Vec<String> = s
            .vars()
            .stmt_ctx()
            .get_warnings()
            .iter()
            .map(|w| String::from_utf8_lossy(&w.err.error()).into_owned())
            .collect();
        assert_eq!(
            warns,
            vec!["skip prepared plan-cache: TiFlash plan is un-cacheable".to_owned()]
        );
        assert_eq!(engines(&s), engines_before);
    }
    s.drop_prepared_stmt(info.stmt_id).unwrap();
}

/// PREPARE plans the statement, and planning a statement with an uncorrelated scalar subquery
/// optimizes and runs the subquery: over a table with a TiFlash replica that stops at the TiFlash
/// / MPP boundary as `Compile` does, and PREPARE plans it again with TiKV-only access paths too
/// (D05.3 spec §12, ruling R62; TPC-H Q11, Q15 and Q22 in the binary protocol). The same for the
/// text `PREPARE ... FROM` and `TRACE PLAN`, which plan inside their executor.
#[test]
fn tiflash_boundary_in_prepare_is_planned_again_with_tikv_paths() {
    use tidb_sessionctx::variable::names::TiDBIsolationReadEngines;
    let (_store, mut s) = sysbench_tiflash_session();
    let engines_before = engines(&s);
    assert!(engines_before.contains(&"tiflash") && engines_before.contains(&"tikv"));
    let sql = "SELECT id FROM sbtest1 WHERE id = (SELECT max(id) FROM sbtest1)";
    let want = vec![vec!["100".to_owned()]];

    // COM_STMT_PREPARE, then EXECUTE.
    let info = block_on(s.prepare_stmt(sql)).unwrap_or_else(|e| panic!("prepare {sql}: {e}"));
    assert_eq!(info.fields.len(), 1);
    assert_eq!(engines(&s), engines_before);
    assert!(s.core.sctx.tiflash_replan_saved_engines.is_none());
    let (cols, rows) = run_prepared(&mut s, info.stmt_id, vec![]).unwrap();
    assert_eq!(cols, vec![col_id()]);
    assert_eq!(rows, want);
    assert_eq!(engines(&s), engines_before);
    s.drop_prepared_stmt(info.stmt_id).unwrap();

    // PREPARE ... FROM, then EXECUTE.
    let prepare = format!("PREPARE st FROM '{sql}'");
    assert!(
        block_on(s.execute_stmt(parse(&prepare), &prepare))
            .unwrap_or_else(|e| panic!("{prepare}: {e}"))
            .is_none()
    );
    assert_eq!(engines(&s), engines_before);
    assert!(s.core.sctx.tiflash_replan_saved_engines.is_none());
    let (_, rows) = run_text(&mut s, "EXECUTE st").unwrap();
    assert_eq!(rows, want);

    // TRACE PLAN.
    let trace = format!("TRACE PLAN TARGET = 'estimation' {sql}");
    let (_, rows) = run_text(&mut s, &trace).unwrap_or_else(|e| panic!("{trace}: {e}"));
    assert_eq!(rows.len(), 1);
    assert_eq!(engines(&s), engines_before);
    assert!(s.core.sctx.tiflash_replan_saved_engines.is_none());

    // TiFlash-only engines: PREPARE is not planned again and stops at the boundary.
    s.vars_mut()
        .set_system_var(TiDBIsolationReadEngines, "tiflash")
        .unwrap();
    let err = block_on(s.prepare_stmt(sql))
        .err()
        .unwrap_or_else(|| panic!("{sql}: prepared"));
    assert!(
        matches!(
            tidb_base::blocked::blocked_by(&err),
            Some("DEF.MPP" | "D10.7")
        ),
        "{sql}: {err}"
    );
    assert_eq!(engines(&s), vec!["tiflash"]);
}

/// With `tidb_isolation_read_engines = 'tiflash'` Go would not read TiKV: the statement is not
/// planned again and stops at the boundary as before (D05.3 spec §12).
#[test]
fn tiflash_only_engines_are_not_planned_again() {
    use tidb_sessionctx::variable::names::TiDBIsolationReadEngines;
    let (_store, mut s) = sysbench_tiflash_session();
    s.vars_mut()
        .set_system_var(TiDBIsolationReadEngines, "tiflash")
        .unwrap();
    assert_eq!(engines(&s), vec!["tiflash"]);
    let sql = "SELECT id, c FROM sbtest1";
    let err = block_on(s.execute_stmt(parse(sql), sql))
        .err()
        .unwrap_or_else(|| panic!("{sql}: ran"));
    assert!(
        matches!(
            tidb_base::blocked::blocked_by(&err),
            Some("DEF.MPP" | "D10.7")
        ),
        "{sql}: {err}"
    );
    assert_eq!(engines(&s), vec!["tiflash"]);
    assert!(s.core.sctx.tiflash_replan_saved_engines.is_none());
}

/// The re-plan guard takes only the TiFlash / MPP boundaries of a statement that kept a TiFlash
/// path, once, with TiKV among the engines and MPP not enforced (D05.3 spec §12).
#[test]
fn tiflash_replan_guard_takes_only_tiflash_boundaries() {
    use crate::session::should_replan_without_tiflash as guard;
    use tidb_base::blocked::blocked;
    let (_store, mut s) = sysbench_session();
    let mpp = blocked("DEF.MPP", "MPP join");
    let scan = blocked("DEF.MPP", "a TiFlash table scan");
    let merge = blocked("D10.7", "index merge paths");
    let other = blocked("D12.2", "an executor");
    let not_blocked = tidb_base::errors::new("some error");

    // No TiFlash path kept: never.
    assert!(!guard(s.vars(), &mpp, false));

    s.vars()
        .stmt_ctx()
        .tiflash_access_path_kept
        .store(true, SeqCst);
    assert!(guard(s.vars(), &mpp, false));
    assert!(guard(s.vars(), &scan, false));
    assert!(guard(s.vars(), &merge, false));
    // Other boundaries and other errors are not re-planned.
    assert!(!guard(s.vars(), &other, false));
    assert!(!guard(s.vars(), &not_blocked, false));
    // Only once.
    assert!(!guard(s.vars(), &mpp, true));
    // MPP enforced.
    s.vars_mut().allow_mpp_execution = true;
    s.vars_mut().enforce_mpp_execution = true;
    assert!(!guard(s.vars(), &mpp, false));
    s.vars_mut().enforce_mpp_execution = false;
    assert!(guard(s.vars(), &mpp, false));
    // Engines without TiKV, or already without TiFlash.
    s.vars_mut()
        .state
        .isolation_read_engines
        .remove(&tidb_base::kv::TiKV);
    assert!(!guard(s.vars(), &mpp, false));
    s.vars_mut()
        .state
        .isolation_read_engines
        .insert(tidb_base::kv::TiKV);
    s.vars_mut()
        .state
        .isolation_read_engines
        .remove(&tidb_base::kv::TiFlash);
    assert!(!guard(s.vars(), &mpp, false));
}

/// Issue #882: porting Go's `rowFunctionClass` / `builtinRowSig` (block D08.9) unblocks
/// multi-column row `IN` lists on tidb-rs. Verifies both TPC-C statements from
/// `tools/weekly/plan-digest-expected.json` (`stock` edge batch and `del_order_line_sum_batch`)
/// plan on tidb-rs with whole-line `EXPLAIN` and `EXPLAIN FORMAT = 'brief'` output
/// identical to Go TiDB v8.5.8, and that mismatched row arity raises error 1241
/// (`ErrOperandColumns`).
#[test]
fn tpcc_row_in_statements_explain_matches_go() {
    use tidb_base::mysql::{
        NotNullFlag, PriKeyFlag, TypeLong, TypeNewDecimal, TypeString, TypeTimestamp, TypeVarchar,
    };
    use tidb_model::{ColumnInfo, DBInfo, IndexColumn, IndexInfo, StatePublic, TableInfo};
    use tidb_parser::model::CIStr;
    use tidb_parser::types::{FieldType, UnspecifiedLength};

    let int_col = |id: i64, name: &str, offset: isize, flags: usize| {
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
    };
    let str_col = |id: i64, name: &str, offset: isize, tp: u8, flen: isize| {
        let mut ft = FieldType::new(tp);
        ft.set_flen(flen);
        ft.set_decimal(0);
        ft.set_charset("utf8mb4");
        ft.set_collate("utf8mb4_bin");
        Arc::new(ColumnInfo {
            id,
            name: CIStr::new(name),
            offset,
            field_type: ft,
            state: StatePublic,
            ..Default::default()
        })
    };
    let dec_col = |id: i64, name: &str, offset: isize, flen: isize, decimal: isize| {
        let mut ft = FieldType::new(TypeNewDecimal);
        ft.set_flen(flen);
        ft.set_decimal(decimal);
        ft.set_charset("binary");
        ft.set_collate("binary");
        Arc::new(ColumnInfo {
            id,
            name: CIStr::new(name),
            offset,
            field_type: ft,
            state: StatePublic,
            ..Default::default()
        })
    };
    let ts_col = |id: i64, name: &str, offset: isize| {
        let mut ft = FieldType::new(TypeTimestamp);
        ft.set_flen(19);
        ft.set_decimal(0);
        ft.set_charset("binary");
        ft.set_collate("binary");
        Arc::new(ColumnInfo {
            id,
            name: CIStr::new(name),
            offset,
            field_type: ft,
            state: StatePublic,
            ..Default::default()
        })
    };

    // Exact go-tpc `stock` table with clustered composite PRIMARY KEY(s_w_id, s_i_id).
    let stock = TableInfo {
        id: 230,
        dbid: TEST_DB_ID,
        name: CIStr::new("stock"),
        columns: Some(vec![
            int_col(1, "s_i_id", 0, NotNullFlag | PriKeyFlag),
            int_col(2, "s_w_id", 1, NotNullFlag | PriKeyFlag),
            int_col(3, "s_quantity", 2, 0),
            str_col(4, "s_dist_01", 3, TypeString, 24),
            str_col(5, "s_dist_02", 4, TypeString, 24),
            str_col(6, "s_dist_03", 5, TypeString, 24),
            str_col(7, "s_dist_04", 6, TypeString, 24),
            str_col(8, "s_dist_05", 7, TypeString, 24),
            str_col(9, "s_dist_06", 8, TypeString, 24),
            str_col(10, "s_dist_07", 9, TypeString, 24),
            str_col(11, "s_dist_08", 10, TypeString, 24),
            str_col(12, "s_dist_09", 11, TypeString, 24),
            str_col(13, "s_dist_10", 12, TypeString, 24),
            int_col(14, "s_ytd", 13, 0),
            int_col(15, "s_order_cnt", 14, 0),
            int_col(16, "s_remote_cnt", 15, 0),
            str_col(17, "s_data", 16, TypeVarchar, 50),
        ]),
        indices: Some(vec![Arc::new(IndexInfo {
            id: 1,
            name: CIStr::new("PRIMARY"),
            table: CIStr::new("stock"),
            columns: Some(vec![
                IndexColumn {
                    name: CIStr::new("s_w_id"),
                    offset: 1,
                    length: UnspecifiedLength,
                    ..Default::default()
                },
                IndexColumn {
                    name: CIStr::new("s_i_id"),
                    offset: 0,
                    length: UnspecifiedLength,
                    ..Default::default()
                },
            ]),
            primary: true,
            unique: true,
            state: StatePublic,
            ..Default::default()
        })]),
        pk_is_handle: false,
        is_common_handle: true,
        common_handle_version: 1,
        state: StatePublic,
        version: 5,
        max_column_id: 17,
        max_index_id: 1,
        ..Default::default()
    };

    // Exact go-tpc `order_line` table with clustered composite PRIMARY KEY(ol_w_id, ol_d_id, ol_o_id, ol_number).
    let order_line = TableInfo {
        id: 231,
        dbid: TEST_DB_ID,
        name: CIStr::new("order_line"),
        columns: Some(vec![
            int_col(1, "ol_o_id", 0, NotNullFlag | PriKeyFlag),
            int_col(2, "ol_d_id", 1, NotNullFlag | PriKeyFlag),
            int_col(3, "ol_w_id", 2, NotNullFlag | PriKeyFlag),
            int_col(4, "ol_number", 3, NotNullFlag | PriKeyFlag),
            int_col(5, "ol_i_id", 4, NotNullFlag),
            int_col(6, "ol_supply_w_id", 5, 0),
            ts_col(7, "ol_delivery_d", 6),
            int_col(8, "ol_quantity", 7, 0),
            dec_col(9, "ol_amount", 8, 6, 2),
            str_col(10, "ol_dist_info", 9, TypeString, 24),
        ]),
        indices: Some(vec![Arc::new(IndexInfo {
            id: 1,
            name: CIStr::new("PRIMARY"),
            table: CIStr::new("order_line"),
            columns: Some(vec![
                IndexColumn {
                    name: CIStr::new("ol_w_id"),
                    offset: 2,
                    length: UnspecifiedLength,
                    ..Default::default()
                },
                IndexColumn {
                    name: CIStr::new("ol_d_id"),
                    offset: 1,
                    length: UnspecifiedLength,
                    ..Default::default()
                },
                IndexColumn {
                    name: CIStr::new("ol_o_id"),
                    offset: 0,
                    length: UnspecifiedLength,
                    ..Default::default()
                },
                IndexColumn {
                    name: CIStr::new("ol_number"),
                    offset: 3,
                    length: UnspecifiedLength,
                    ..Default::default()
                },
            ]),
            primary: true,
            unique: true,
            state: StatePublic,
            ..Default::default()
        })]),
        pk_is_handle: false,
        is_common_handle: true,
        common_handle_version: 1,
        state: StatePublic,
        version: 5,
        max_column_id: 10,
        max_index_id: 1,
        ..Default::default()
    };

    let mut db = DBInfo {
        id: TEST_DB_ID,
        name: CIStr::new("test"),
        state: StatePublic,
        ..Default::default()
    };
    db.deprecated.tables = Some(vec![Arc::new(stock), Arc::new(order_line)]);
    let mut isb = tidb_infoschema::new_builder(None, None, tidb_infoschema::new_data());
    block_on(isb.init_with_db_infos(vec![db], vec![], vec![], 1)).unwrap();
    let is = Arc::new(block_on(isb.build(1)));

    let store = MockStore::new(10);
    let cache = new_test_cache();
    let mut s = cached_session(&store, is, &cache);

    // 1. TPC-C stock edge batch (whole-line EXPLAIN and EXPLAIN FORMAT = 'brief' from Go v8.5.8).
    let stock_sql = "SELECT s_i_id, s_quantity, s_data, s_dist_01, s_dist_02, s_dist_03, s_dist_04, s_dist_05, s_dist_06, s_dist_07, s_dist_08, s_dist_09, s_dist_10 FROM stock WHERE (s_w_id, s_i_id) IN ((1,0),(1,-1),(1,100001),(2,1),(1,100002))";
    let (cols, rows) = run_text(&mut s, &format!("EXPLAIN {stock_sql}")).unwrap();
    assert_eq!(
        cols.iter().map(|c| c.name.as_str()).collect::<Vec<_>>(),
        vec!["id", "estRows", "task", "access object", "operator info"]
    );
    assert!(
        cols.iter().all(|c| c.tp == tidb_base::mysql::TypeString),
        "EXPLAIN columns must have TypeString metadata: {cols:?}"
    );
    assert_eq!(
        rows,
        vec![
            vec!["TableReader_9", "5.00", "root", "", "data:Projection_5",],
            vec![
                "└─Projection_5",
                "5.00",
                "cop[tikv]",
                "",
                "test.stock.s_i_id, test.stock.s_quantity, test.stock.s_data, test.stock.s_dist_01, test.stock.s_dist_02, test.stock.s_dist_03, test.stock.s_dist_04, test.stock.s_dist_05, test.stock.s_dist_06, test.stock.s_dist_07, test.stock.s_dist_08, test.stock.s_dist_09, test.stock.s_dist_10",
            ],
            vec![
                "  └─TableRangeScan_8",
                "6.00",
                "cop[tikv]",
                "table:stock",
                "range:[1 -1,1 0], [1 100001,1 100002], [2 1,2 1], keep order:false, stats:pseudo",
            ],
        ]
    );
    let (_, brief_rows) =
        run_text(&mut s, &format!("EXPLAIN FORMAT = 'brief' {stock_sql}")).unwrap();
    assert_eq!(
        brief_rows,
        vec![
            vec!["TableReader", "5.00", "root", "", "data:Projection"],
            vec![
                "└─Projection",
                "5.00",
                "cop[tikv]",
                "",
                "test.stock.s_i_id, test.stock.s_quantity, test.stock.s_data, test.stock.s_dist_01, test.stock.s_dist_02, test.stock.s_dist_03, test.stock.s_dist_04, test.stock.s_dist_05, test.stock.s_dist_06, test.stock.s_dist_07, test.stock.s_dist_08, test.stock.s_dist_09, test.stock.s_dist_10",
            ],
            vec![
                "  └─TableRangeScan",
                "6.00",
                "cop[tikv]",
                "table:stock",
                "range:[1 -1,1 0], [1 100001,1 100002], [2 1,2 1], keep order:false, stats:pseudo",
            ],
        ]
    );

    // 2. TPC-C del_order_line_sum_batch (whole-line EXPLAIN and EXPLAIN FORMAT = 'brief' from Go v8.5.8).
    let ol_sql = "SELECT ol_d_id, SUM(ol_amount) FROM order_line WHERE (ol_w_id, ol_d_id, ol_o_id) IN ((1,1,1),(1,2,1),(1,3,1)) GROUP BY ol_d_id";
    let (_, rows) = run_text(&mut s, &format!("EXPLAIN {ol_sql}")).unwrap();
    assert_eq!(
        rows,
        vec![
            vec![
                "Projection_5",
                "1.00",
                "root",
                "",
                "test.order_line.ol_d_id, Column#11",
            ],
            vec![
                "└─HashAgg_8",
                "1.00",
                "root",
                "",
                "group by:test.order_line.ol_d_id, funcs:sum(test.order_line.ol_amount)->Column#11, funcs:firstrow(test.order_line.ol_d_id)->test.order_line.ol_d_id",
            ],
            vec![
                "  └─TableReader_13",
                "0.00",
                "root",
                "",
                "data:TableRangeScan_12",
            ],
            vec![
                "    └─TableRangeScan_12",
                "0.00",
                "cop[tikv]",
                "table:order_line",
                "range:[1 1 1,1 1 1], [1 2 1,1 2 1], [1 3 1,1 3 1], keep order:false, stats:pseudo",
            ],
        ]
    );
    let (_, brief_rows) = run_text(&mut s, &format!("EXPLAIN FORMAT = 'brief' {ol_sql}")).unwrap();
    assert_eq!(
        brief_rows,
        vec![
            vec![
                "Projection",
                "1.00",
                "root",
                "",
                "test.order_line.ol_d_id, Column#11",
            ],
            vec![
                "└─HashAgg",
                "1.00",
                "root",
                "",
                "group by:test.order_line.ol_d_id, funcs:sum(test.order_line.ol_amount)->Column#11, funcs:firstrow(test.order_line.ol_d_id)->test.order_line.ol_d_id",
            ],
            vec!["  └─TableReader", "0.00", "root", "", "data:TableRangeScan",],
            vec![
                "    └─TableRangeScan",
                "0.00",
                "cop[tikv]",
                "table:order_line",
                "range:[1 1 1,1 1 1], [1 2 1,1 2 1], [1 3 1,1 3 1], keep order:false, stats:pseudo",
            ],
        ]
    );

    // 3. Row comparison / row IN evaluation (rows + column metadata) on tidb-rs.
    for (sql, want_name, want_val) in [
        (
            "SELECT (1, 2) IN ((1, 2), (3, 4))",
            "(1, 2) IN ((1, 2), (3, 4))",
            "1",
        ),
        (
            "SELECT (1, 2) IN ((1, 3), (3, 4))",
            "(1, 2) IN ((1, 3), (3, 4))",
            "0",
        ),
        (
            "SELECT ('abc', 1) = (NULL, 0)",
            "('abc', 1) = (NULL, 0)",
            "0",
        ),
        (
            "SELECT ('abc', 1) = (NULL, 1)",
            "('abc', 1) = (NULL, 1)",
            "NULL",
        ),
        ("SELECT (1, 2) < (1, 3)", "(1, 2) < (1, 3)", "1"),
    ] {
        let (cols, rows) = run_text(&mut s, sql).unwrap();
        assert_eq!(cols.len(), 1, "{sql}");
        assert_eq!(cols[0].name, want_name, "{sql}");
        assert_eq!(cols[0].tp, tidb_base::mysql::TypeLonglong, "{sql}");
        assert_eq!(rows, vec![vec![want_val]], "{sql}");
    }

    // 4. Mismatched row arity returns MySQL error 1241 (ErrOperandColumns), not blocked-by:D08.9.
    let bad_sql = "SELECT s_i_id FROM stock WHERE (s_w_id, s_i_id) IN (1, 2)";
    let err = run_text(&mut s, bad_sql).unwrap_err();
    assert_eq!(err.code(), 1241);
    assert_eq!(
        String::from_utf8_lossy(&err.error()),
        "[expression:1241]Operand should contain 2 column(s)"
    );
}

#[test]
fn substring_runs_with_exact_rows_and_column_metadata() {
    use tidb_base::mysql::{BinaryFlag, NotNullFlag, TypeVarString};
    let rt = multi_thread_runtime();
    let _enter = rt.enter();
    let (_store, mut s) = sysbench_cached_session();

    // Exercise SUBSTRING(col FROM pos FOR len) (TPC-H Q22 shape), SUBSTR, MID, negative
    // positions, multibyte UTF-8, binary strings, and NULL propagation on tidb-rs.
    for (sql, want_name, want_flen, want_flags, want_cs, want_val) in [
        (
            "SELECT SUBSTRING('13-727-687-7367' FROM 1 FOR 2)",
            "SUBSTRING('13-727-687-7367' FROM 1 FOR 2)",
            15isize,
            NotNullFlag as u32,
            "utf8mb4",
            "13",
        ),
        (
            "SELECT SUBSTRING('中文测试字符串', 2, 3)",
            "SUBSTRING('中文测试字符串', 2, 3)",
            21,
            NotNullFlag as u32,
            "utf8mb4",
            "文测试",
        ),
        (
            "SELECT SUBSTR('a😀b🚀c', -3, 2)",
            "SUBSTR('a😀b🚀c', -3, 2)",
            11,
            NotNullFlag as u32,
            "utf8mb4",
            "b🚀",
        ),
        (
            "SELECT MID('abcdef', -2)",
            "MID('abcdef', -2)",
            6,
            NotNullFlag as u32,
            "utf8mb4",
            "ef",
        ),
        (
            "SELECT SUBSTRING('abcdef', 0, 3)",
            "SUBSTRING('abcdef', 0, 3)",
            6,
            NotNullFlag as u32,
            "utf8mb4",
            "",
        ),
        (
            "SELECT SUBSTRING(NULL, 1, 2)",
            "SUBSTRING(NULL, 1, 2)",
            20,
            0,
            "binary",
            "NULL",
        ),
        (
            "SELECT SUBSTRING('abc', NULL, 2)",
            "SUBSTRING('abc', NULL, 2)",
            3,
            0,
            "utf8mb4",
            "NULL",
        ),
        (
            "SELECT SUBSTRING('abc', 1, NULL)",
            "SUBSTRING('abc', 1, NULL)",
            3,
            0,
            "utf8mb4",
            "NULL",
        ),
        (
            "SELECT SUBSTRING(_binary 'abcdef', 2, 3)",
            "SUBSTRING(_binary 'abcdef', 2, 3)",
            6,
            (NotNullFlag | BinaryFlag) as u32,
            "binary",
            "bcd",
        ),
    ] {
        let (cols, rows) = run_text(&mut s, sql).unwrap();
        assert_eq!(cols.len(), 1, "{sql}");
        assert_eq!(cols[0].name, want_name, "{sql}");
        assert_eq!(cols[0].tp, TypeVarString, "{sql}");
        assert_eq!(cols[0].flen, want_flen, "{sql}");
        assert_eq!(cols[0].flag, want_flags, "{sql}");
        assert_eq!(cols[0].charset, want_cs, "{sql}");
        assert_eq!(rows, vec![vec![want_val]], "{sql}");
    }

    // Table scan running SUBSTRING(c FROM 1 FOR 3) in root Projection on sbtest1 rows,
    // plus EXPLAIN verifying WHERE SUBSTRING(c FROM 1 FOR 1) IN (...) pushes down to cop[tikv].
    let (cols, rows) = run_text(
        &mut s,
        "SELECT id, SUBSTRING(c FROM 1 FOR 3) AS pfx, SUBSTR(c, -2) AS sfx FROM sbtest1 WHERE id BETWEEN 1 AND 3 ORDER BY id",
    )
    .unwrap();
    assert_eq!(cols.len(), 3);
    assert_eq!(cols[1].name, "pfx");
    assert_eq!(cols[1].tp, TypeVarString);
    assert_eq!(cols[2].name, "sfx");
    assert_eq!(cols[2].tp, TypeVarString);
    assert_eq!(rows.len(), 3);

    let (_ecols, erows) = run_text(
        &mut s,
        "EXPLAIN SELECT id FROM sbtest1 WHERE SUBSTRING(c FROM 1 FOR 1) IN ('1', '2')",
    )
    .unwrap();
    assert!(
        erows
            .iter()
            .any(|r| r.get(2).map(String::as_str) == Some("cop[tikv]")
                && r.get(4).is_some_and(|op| op.contains("substring("))),
        "expected substring predicate pushed down to cop[tikv], got {erows:?}"
    );
}

#[test]
fn view_expansion_runs_end_to_end() {
    use tidb_model::{ColumnInfo, DBInfo, StatePublic, TableInfo, ViewInfo};
    use tidb_parser::auth::UserIdentity;
    use tidb_parser::model::{AlgorithmUndefined, CIStr, SecurityDefiner};

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let _guard = rt.enter();

    let sb = sbtest1_table_info();
    let table_id = sb.id;

    let make_view_col = |id: i64, offset: isize, name: &str| {
        Arc::new(ColumnInfo {
            id,
            name: CIStr::new(name),
            offset,
            state: StatePublic,
            ..Default::default()
        })
    };
    let make_view = |id: i64, name: &str, cols: &[&str], select_stmt: &str| {
        Arc::new(TableInfo {
            id,
            dbid: TEST_DB_ID,
            name: CIStr::new(name),
            columns: Some(
                cols.iter()
                    .enumerate()
                    .map(|(i, n)| make_view_col((i + 1) as i64, i as isize, n))
                    .collect(),
            ),
            state: StatePublic,
            view: Some(Box::new(ViewInfo {
                algorithm: AlgorithmUndefined,
                definer: Some(Box::new(UserIdentity {
                    username: "root".to_owned(),
                    hostname: "%".to_owned(),
                    ..Default::default()
                })),
                security: SecurityDefiner,
                select_stmt: select_stmt.to_owned(),
                ..Default::default()
            })),
            ..Default::default()
        })
    };

    let v_sb = make_view(
        9001,
        "v_sb",
        &["vid", "vk"],
        "SELECT `test`.`sbtest1`.`id` AS `id`, `test`.`sbtest1`.`k` AS `k` FROM `test`.`sbtest1` WHERE `test`.`sbtest1`.`id` <= 3",
    );
    let v_agg = make_view(
        9002,
        "v_agg",
        &["cnt", "sum_k"],
        "SELECT COUNT(*) AS `cnt`, SUM(`test`.`v_sb`.`vk`) AS `sum_k` FROM `test`.`v_sb`",
    );

    let mut db = DBInfo {
        id: TEST_DB_ID,
        name: CIStr::new("test"),
        state: StatePublic,
        ..Default::default()
    };
    db.deprecated.tables = Some(vec![Arc::new(sb), v_sb, v_agg]);
    let mut b = tidb_infoschema::new_builder(None, None, tidb_infoschema::new_data());
    block_on(b.init_with_db_infos(vec![db], vec![], vec![], 1)).unwrap();
    let is = Arc::new(block_on(b.build(1)));

    let store = MockStore::new(10);
    for id in 1..=5 {
        put_sbtest1_row(&store, table_id, id);
    }
    tidb_sessionctx::variable::tidb_vars::EnableMDL.store(true, SeqCst);
    let mut s = session(&store);
    s.set_domain_info_schema(is);
    s.vars_mut().current_db = "test".to_owned();

    // 1. Plain view with column rename & filter pushdown.
    let (cols, rows) = run_text(&mut s, "SELECT * FROM v_sb ORDER BY vid").unwrap();
    assert_eq!(cols.len(), 2);
    assert_eq!(cols[0].name, "vid");
    assert_eq!(cols[1].name, "vk");
    assert_eq!(
        rows,
        vec![vec!["1", "10"], vec!["2", "20"], vec!["3", "30"]]
    );

    // 2. Nested aggregation view v_agg -> v_sb -> sbtest1.
    let (cols, rows) = run_text(&mut s, "SELECT cnt, sum_k FROM v_agg").unwrap();
    assert_eq!(cols[0].name, "cnt");
    assert_eq!(cols[1].name, "sum_k");
    assert_eq!(rows, vec![vec!["3", "60"]]);

    // 3. Join view with base table.
    let (cols, rows) = run_text(
        &mut s,
        "SELECT v_sb.vid, sbtest1.c FROM v_sb JOIN sbtest1 ON v_sb.vid = sbtest1.id WHERE v_sb.vid = 2",
    )
    .unwrap();
    assert_eq!(cols[0].name, "vid");
    assert_eq!(cols[1].name, "c");
    assert_eq!(rows, vec![vec!["2", "c2"]]);

    // 4. EXPLAIN on view produces a real physical plan over sbtest1.
    let (_ecols, erows) =
        run_text(&mut s, "EXPLAIN SELECT vid, vk FROM v_sb WHERE vid = 2").unwrap();
    assert!(
        erows
            .iter()
            .any(|r| r.iter().any(|c| c.contains("table:sbtest1"))),
        "expected EXPLAIN to scan underlying table sbtest1, got {erows:?}"
    );
}

/// #1639: the planner gets its subquery callback only when the statement may hold a subquery, and
/// that check must look into window functions, the WINDOW clause and the clauses of a UNION.
#[test]
fn subqueries_in_window_and_union_clauses() {
    let rt = multi_thread_runtime();
    let _enter = rt.enter();
    let (_store, mut s) = sysbench_cached_session();
    for (sql, want) in [
        (
            "SELECT COUNT(id) OVER (ORDER BY (SELECT 1)) FROM sbtest1 WHERE id <= 2",
            ["2", "2"],
        ),
        (
            "SELECT COUNT(id) OVER (PARTITION BY (SELECT 1)) FROM sbtest1 WHERE id <= 2",
            ["2", "2"],
        ),
        (
            "SELECT COUNT(id) OVER w FROM sbtest1 WHERE id <= 2 WINDOW w AS (ORDER BY (SELECT 1))",
            ["2", "2"],
        ),
        (
            "SELECT SUM((SELECT 3)) OVER () FROM sbtest1 WHERE id <= 2",
            ["6", "6"],
        ),
        (
            "SELECT id FROM sbtest1 WHERE id = 1 UNION ALL SELECT id FROM sbtest1 WHERE id = 2 ORDER BY id * (SELECT -1)",
            ["2", "1"],
        ),
        (
            "SELECT * FROM (SELECT id FROM sbtest1 WHERE id = 1 UNION ALL SELECT id FROM sbtest1 WHERE id = 2 ORDER BY id * (SELECT -1) LIMIT 2) t",
            ["2", "1"],
        ),
    ] {
        let (_, rows) = run_text(&mut s, sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
        assert_eq!(rows, texts(&[&want[..1], &want[1..]]), "{sql}");
    }
}

#[test]
fn eval_subquery_first_row_runs_end_to_end() {
    let rt = multi_thread_runtime();
    let _enter = rt.enter();
    let (_store, mut s) = sysbench_cached_session();

    // 1. TableDual uncorrelated EXISTS / NOT EXISTS (no KV read TS needed).
    for (sql, want) in [
        ("SELECT EXISTS (SELECT 1)", "1"),
        ("SELECT NOT EXISTS (SELECT 1)", "0"),
        ("SELECT EXISTS (SELECT 1 WHERE 1 = 0)", "0"),
        ("SELECT NOT EXISTS (SELECT 1 WHERE 1 = 0)", "1"),
    ] {
        let (_cols, rows) = run_text(&mut s, sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
        assert_eq!(rows, vec![vec![want]], "{sql}");
        assert_eq!(s.core.sctx.vars.preprocess_sub_queries, 1, "{sql}");
        assert!(
            !s.core.sctx.vars.stmt_ctx().plan_cache_tracker.use_cache(),
            "{sql} must mark skip_plan_cache"
        );
    }

    // 2. KV-backed uncorrelated EXISTS (exercises lazy statement read-TS resolution + snapshot sharing).
    for (sql, want) in [
        ("SELECT EXISTS (SELECT id FROM sbtest1 WHERE id = 1)", "1"),
        (
            "SELECT EXISTS (SELECT id FROM sbtest1 WHERE id = 999999)",
            "0",
        ),
        (
            "SELECT id FROM sbtest1 WHERE EXISTS (SELECT 1 FROM sbtest1 WHERE id = 1) AND id = 2",
            "2",
        ),
        (
            "SELECT EXISTS (SELECT 1 FROM sbtest1 WHERE EXISTS (SELECT 1 FROM sbtest1 WHERE id = 1) AND id = 2)",
            "1",
        ),
    ] {
        let (_cols, rows) = run_text(&mut s, sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
        assert_eq!(rows, vec![vec![want]], "{sql}");
        assert!(
            s.core.sctx.subquery_read_ts.is_none(),
            "cleared after compile"
        );
    }

    // 2b. Dual subquery followed by KV subquery triggers lazy read-TS retry once and must NOT
    // double-count `preprocess_sub_queries` from the discarded first attempt (expected 2, not 3).
    {
        let (_cols, rows) = run_text(
            &mut s,
            "SELECT EXISTS (SELECT 1), EXISTS (SELECT 1 FROM sbtest1 WHERE id = 1)",
        )
        .unwrap();
        assert_eq!(rows, vec![vec!["1", "1"]]);
        assert_eq!(
            s.core.sctx.vars.preprocess_sub_queries, 2,
            "retry must restore preprocess_sub_queries so dual subqueries are not double-counted"
        );
    }

    // 3. EXPLAIN evaluates uncorrelated EXISTS during optimization (tidb_opt_enable_non_eval_scalar_subquery=OFF).
    let (_ecols, erows) = run_text(
        &mut s,
        "EXPLAIN SELECT id FROM sbtest1 WHERE EXISTS (SELECT 1 FROM sbtest1 WHERE id = 1) AND id = 2",
    )
    .unwrap();
    assert!(
        erows.iter().any(|r| r
            .iter()
            .any(|c| c.contains("Point_Get") || c.contains("TableRangeScan"))),
        "expected folded EXISTS plan, got {erows:?}"
    );
    assert_eq!(s.core.sctx.vars.preprocess_sub_queries, 1);

    // 4. Prepared statement: PREPARE and EXECUTE both resolve read TS on demand and skip plan
    // cache (matches Go's GeneratePlanCacheStmtWithAST calling NewPlanBuilder() without NoExecution).
    {
        let info = block_on(s.prepare_stmt(
            "SELECT id FROM sbtest1 WHERE EXISTS (SELECT 1 FROM sbtest1 WHERE id = 1) AND id = ?",
        ))
        .unwrap();
        let (_cols, rows) = run_prepared(
            &mut s,
            info.stmt_id,
            vec![tidb_types::datum::new_int_datum(2)],
        )
        .unwrap();
        assert_eq!(rows, vec![vec!["2"]]);
        assert!(!s.core.sctx.vars.found_in_plan_cache);
        s.drop_prepared_stmt(info.stmt_id).unwrap();
        s.clean_closed_prepared_stmts();
    }

    // 5. Explicit transaction shares its snapshot start_ts with EvalSubqueryFirstRow.
    assert!(
        block_on(s.execute_stmt(parse("BEGIN"), "BEGIN"))
            .unwrap()
            .is_none()
    );
    let txn_sql =
        "SELECT id FROM sbtest1 WHERE EXISTS (SELECT 1 FROM sbtest1 WHERE id = 1) AND id = 3";
    let mut rs = block_on(s.execute_stmt(parse(txn_sql), txn_sql))
        .unwrap()
        .expect("a result set");
    let rows = rows_of(&mut s, &mut rs);
    block_on(rs.close(&mut s)).unwrap();
    assert_eq!(rows, vec![vec!["3"]]);
    assert!(s.core.sctx.subquery_read_ts.is_none());
    assert!(
        block_on(s.execute_stmt(parse("COMMIT"), "COMMIT"))
            .unwrap()
            .is_none()
    );
    assert!(s.is_idle());

    // 6. Fix43817 blocks uncorrelated subquery evaluation during optimization.
    s.core
        .sctx
        .vars
        .state
        .optimizer_fix_control
        .insert(tidb_planner::util::fixcontrol::Fix43817, "ON".to_owned());
    let err = run_text(&mut s, "SELECT EXISTS (SELECT 1)").unwrap_err();
    assert!(
        err.to_string().contains("fix-control 43817"),
        "expected fix-control 43817 error, got {err}"
    );
    s.core
        .sctx
        .vars
        .state
        .optimizer_fix_control
        .remove(&tidb_planner::util::fixcontrol::Fix43817);

    // 7. Scalar uncorrelated subquery wraps in PhysicalMaxOneRow and runs end-to-end via
    // EvalSubqueryFirstRow + D12.10 MaxOneRowExec (and errors with 1242 on >1 row).
    let (_cols, rows) = run_text(&mut s, "SELECT (SELECT k FROM sbtest1 WHERE id = 1)").unwrap();
    assert_eq!(rows, vec![vec!["10"]]);
    let (_cols, rows) =
        run_text(&mut s, "SELECT (SELECT k FROM sbtest1 WHERE id = 999999)").unwrap();
    assert_eq!(rows, vec![vec!["NULL"]]);
    let err = run_text(&mut s, "SELECT (SELECT k FROM sbtest1 WHERE id IN (1, 2))").unwrap_err();
    assert_eq!(
        err.code(),
        1242,
        "expected 1242 Subquery returns more than 1 row, got {err}"
    );

    // 8. Non-decorrelated correlated subquery (`NO_DECORRELATE()`) runs end-to-end via ApplyExec
    // (both serial and parallel modes).
    for parallel in [false, true] {
        s.core.sctx.vars.enable_parallel_apply = parallel;
        let (_cols, rows) = run_text(
            &mut s,
            "SELECT id FROM sbtest1 s1 WHERE id <= 3 AND EXISTS (SELECT /*+ NO_DECORRELATE() */ 1 FROM sbtest1 s2 WHERE s2.id = s1.id AND s2.k >= 20) ORDER BY id",
        )
        .unwrap_or_else(|e| panic!("parallel={parallel}: {e}"));
        assert_eq!(rows, vec![vec!["2"], vec!["3"]], "parallel={parallel}");
    }
    s.core.sctx.vars.enable_parallel_apply = false;
}

/// Regression test for #1270 (part 1): under `--runtime-topology no-steal` (1-worker
/// current-thread runtime), uncorrelated subqueries — both async-I/O `PhysicalMemTable`
/// (same reactor-deadlock path as `INFORMATION_SCHEMA.CLUSTER_INFO` / `TIKV_STORE_STATUS`)
/// and KV-backed `TableReader` subqueries — must execute asynchronously without hanging or
/// blocking peer tasks on the same worker thread.
#[test]
fn no_steal_subquery_bridge_runs_async_memtable_and_kv_without_blocking_worker() {
    use std::net::SocketAddr;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Duration;
    use tidb_kv::kv::{
        Client, KvFuture, Oracle, Snapshot, Storage, Transaction, TsFuture, TxnOption,
    };
    use tidb_kv::version::Version;
    use tidb_runtime::{Runtime, RuntimeConfig, Topology};
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

    struct AsyncMemtableStore {
        inner: Arc<MockStore>,
        peer_addr: SocketAddr,
        /// Signaled once the async memtable subquery has started TCP I/O and suspended.
        started_tx: tokio::sync::watch::Sender<bool>,
        /// Opened only after the peer task on the same 1-worker no-steal runtime finishes.
        release_rx: tokio::sync::watch::Receiver<bool>,
    }

    impl Oracle for AsyncMemtableStore {
        fn get_timestamp_async(&self, txn_scope: &str) -> TsFuture {
            self.inner.get_timestamp_async(txn_scope)
        }
        fn get_low_resolution_timestamp_async(&self, txn_scope: &str) -> TsFuture {
            self.inner.get_low_resolution_timestamp_async(txn_scope)
        }
    }

    struct EmptyIter(tidb_kv::key::Key);
    impl tidb_kv::kv::Iterator for EmptyIter {
        fn valid(&self) -> bool {
            false
        }
        fn key(&self) -> &tidb_kv::key::Key {
            &self.0
        }
        fn value(&self) -> &[u8] {
            &[]
        }
        fn next(&mut self) -> KvFuture<'_, ()> {
            Box::pin(async { Ok(()) })
        }
        fn close(&mut self) {}
    }

    struct EmptySnapshot;
    impl tidb_kv::kv::Getter for EmptySnapshot {
        fn get<'a>(
            &'a self,
            _: &'a tidb_kv::Context,
            _: &'a tidb_kv::key::Key,
            _: &'a [tidb_kv::kv::GetOption],
        ) -> KvFuture<'a, tidb_kv::kv::ValueEntry> {
            Box::pin(async { Err(tidb_kv::error::ErrNotExist.clone()) })
        }
    }
    impl tidb_kv::kv::Retriever for EmptySnapshot {
        fn iter<'a: 'f, 'f>(
            &'a self,
            _: &'f tidb_kv::key::Key,
            _: &'f tidb_kv::key::Key,
        ) -> KvFuture<'f, Box<dyn tidb_kv::kv::Iterator + 'a>> {
            Box::pin(async {
                Ok(Box::new(EmptyIter(tidb_kv::key::Key(Vec::new())))
                    as Box<dyn tidb_kv::kv::Iterator>)
            })
        }
        fn iter_reverse<'a: 'f, 'f>(
            &'a self,
            _: &'f tidb_kv::key::Key,
            _: &'f tidb_kv::key::Key,
        ) -> KvFuture<'f, Box<dyn tidb_kv::kv::Iterator + 'a>> {
            Box::pin(async {
                Ok(Box::new(EmptyIter(tidb_kv::key::Key(Vec::new())))
                    as Box<dyn tidb_kv::kv::Iterator>)
            })
        }
    }
    impl tidb_kv::kv::BatchGetter for EmptySnapshot {
        fn batch_get<'a>(
            &'a self,
            _: &'a tidb_kv::Context,
            _: &'a [tidb_kv::key::Key],
            _: &'a [tidb_kv::kv::BatchGetOption],
        ) -> KvFuture<'a, std::collections::HashMap<Vec<u8>, tidb_kv::kv::ValueEntry>> {
            Box::pin(async { Ok(std::collections::HashMap::new()) })
        }
    }
    impl Snapshot for EmptySnapshot {
        fn set_option(&self, _: isize, _: Box<dyn std::any::Any + Send + Sync>) {}
    }

    impl Storage for AsyncMemtableStore {
        fn begin<'a>(&'a self, opts: &'a [TxnOption]) -> KvFuture<'a, Box<dyn Transaction>> {
            self.inner.begin(opts)
        }
        fn get_snapshot(&self, _ver: Version) -> Arc<dyn Snapshot> {
            Arc::new(EmptySnapshot)
        }
        fn get_client(&self) -> Arc<dyn Client> {
            self.inner.get_client()
        }
        fn close(&self) -> Result<(), Error> {
            self.inner.close()
        }
        fn uuid(&self) -> String {
            self.inner.uuid()
        }
        fn current_version<'a>(&'a self, _txn_scope: &'a str) -> KvFuture<'a, Version> {
            let addr = self.peer_addr;
            let started_tx = self.started_tx.clone();
            let mut release_rx = self.release_rx.clone();
            Box::pin(async move {
                // Drives tokio TCP I/O + deterministic gate on the same current-thread worker,
                // mirroring HTTP/gRPC memtables (`CLUSTER_INFO`, `TIKV_STORE_STATUS`,
                // `TIKV_REGION_STATUS`).
                let mut stream = tokio::net::TcpStream::connect(addr)
                    .await
                    .map_err(|e| tidb_base::errors::new(format!("tcp connect: {e}")))?;
                let mut buf = [0u8; 2];
                stream
                    .read_exact(&mut buf)
                    .await
                    .map_err(|e| tidb_base::errors::new(format!("tcp read: {e}")))?;
                assert_eq!(&buf, b"ok");
                started_tx.send_replace(true);
                tokio::time::timeout(Duration::from_secs(5), release_rx.wait_for(|&v| v))
                    .await
                    .map_err(|_| {
                        tidb_base::errors::new(
                            "1-worker no-steal worker blocked: peer task could not open subquery gate within 5s",
                        )
                    })?
                    .map_err(|e| tidb_base::errors::new(format!("gate closed: {e}")))?;
                Ok(Version { ver: 10 })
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
        fn get_oracle(&self) -> Option<Arc<dyn Oracle>> {
            Some(Arc::clone(&self.inner) as Arc<dyn Oracle>)
        }
    }

    async fn run_text_on_rt(s: &mut Session, sql: &str) -> Result<Vec<Vec<String>>, Error> {
        let mut rs = s
            .execute_stmt(parse(sql), sql)
            .await?
            .expect("a result set");
        let mut rows = Vec::new();
        loop {
            let mut chk = rs.new_chunk()?;
            rs.next(s, &mut chk).await?;
            if chk.num_rows() == 0 {
                break;
            }
            for r in 0..chk.num_rows() {
                let row = chk.get_row(r);
                let mut vals = Vec::with_capacity(chk.num_cols());
                for c in 0..chk.num_cols() {
                    if row.is_null(c) {
                        vals.push("NULL".to_owned());
                    } else {
                        let d = row.get_datum(c, &rs.fields(s).unwrap()[c].column_type);
                        vals.push(String::from_utf8_lossy(&d.to_string()?).into_owned());
                    }
                }
                rows.push(vals);
            }
        }
        rs.close(s).await?;
        Ok(rows)
    }

    let rt = Runtime::new(RuntimeConfig {
        topology: Topology::NoSteal,
        worker_threads: 1,
        thread_name: "test-nosteal-subq".to_owned(),
        slice: tidb_runtime::slice::SliceConfig {
            stall_threshold: Duration::from_secs(60),
            ..tidb_runtime::slice::SliceConfig::default()
        },
        ..RuntimeConfig::default()
    })
    .expect("build 1-worker no-steal runtime");
    let (inner_store, _) = sysbench_cached_session();
    let (_kv_store, mut s_kv) = sysbench_cached_session();
    let mem_is = sysbench_info_schema();

    let (done_tx, done_rx) = std::sync::mpsc::channel();
    let pool = rt.pool().clone();
    let test_handle = pool.clone().spawn_connection("nosteal_subq_test", async move {
        // Part 1: Async-I/O PhysicalMemTable (`INFORMATION_SCHEMA.DDL_JOBS`) inside an
        // uncorrelated scalar subquery on a 1-worker no-steal runtime.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let peer_addr = listener.local_addr().unwrap();
        let server_task = pool.spawn("mock_http_peer", async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            sock.write_all(b"ok").await.unwrap();
        });

        let (started_tx, mut started_rx) = tokio::sync::watch::channel(false);
        let (release_tx, release_rx) = tokio::sync::watch::channel(false);
        let peer_ran_while_subquery_suspended = Arc::new(AtomicBool::new(false));
        let async_store = Arc::new(AsyncMemtableStore {
            inner: inner_store,
            peer_addr,
            started_tx,
            release_rx,
        });
        let mut s_mem = Session::with_store(
            Dialect::MySQL,
            Box::new(Defaults),
            Arc::clone(&async_store) as Arc<dyn Storage>,
            Arc::clone(&async_store) as Arc<dyn Oracle>,
        );
        s_mem.set_domain_info_schema(mem_is);
        s_mem.set_exec_pool(Some(pool.clone()));
        s_mem.vars_mut().current_db = "test".to_owned();

        // Spawn a concurrent peer task on the SAME 1-worker no-steal runtime.
        // The subquery suspends on `release_rx` only after signaling `started_tx`; `peer_task`
        // can receive `started_rx`, complete its work, and open `release_tx` ONLY if the
        // subquery bridge yields the single worker thread (any synchronous block deadlocks and
        // fails the 5s timeout deterministically, with zero wall-clock threshold flakiness).
        let peer_ran = Arc::clone(&peer_ran_while_subquery_suspended);
        let peer_task = pool.spawn("peer_conn", async move {
            tokio::time::timeout(Duration::from_secs(5), started_rx.wait_for(|&v| v))
                .await
                .expect("subquery never reached async memtable I/O within 5s")
                .expect("started channel closed");
            tokio::task::yield_now().await;
            peer_ran.store(true, Ordering::SeqCst);
            release_tx.send_replace(true);
        });

        let rows = run_text_on_rt(
            &mut s_mem,
            "SELECT (SELECT COUNT(*) FROM INFORMATION_SCHEMA.DDL_JOBS)",
        )
        .await
        .expect("async memtable subquery failed");
        assert_eq!(rows, vec![vec!["0"]]);

        peer_task.await.unwrap();
        assert!(
            peer_ran_while_subquery_suspended.load(Ordering::SeqCst),
            "peer task on same 1-worker no-steal runtime did not execute while subquery was suspended"
        );
        server_task.await.unwrap();

        // Part 2: KV-backed uncorrelated subqueries (single, dual+KV, nested, and PREPARE)
        // also run cleanly on 1-worker no-steal without failing with current-thread errors.
        s_kv.set_exec_pool(Some(pool.clone()));

        let rows = run_text_on_rt(
            &mut s_kv,
            "SELECT EXISTS (SELECT id FROM sbtest1 WHERE id = 1)",
        )
        .await
        .expect("KV EXISTS subquery failed on no-steal");
        assert_eq!(rows, vec![vec!["1"]]);

        let rows = run_text_on_rt(
            &mut s_kv,
            "SELECT EXISTS (SELECT 1), EXISTS (SELECT 1 FROM sbtest1 WHERE id = 1)",
        )
        .await
        .expect("dual + KV subquery failed on no-steal");
        assert_eq!(rows, vec![vec!["1", "1"]]);
        assert_eq!(s_kv.core.sctx.vars.preprocess_sub_queries, 2);

        let rows = run_text_on_rt(
            &mut s_kv,
            "SELECT EXISTS (SELECT 1 FROM sbtest1 WHERE EXISTS (SELECT 1 FROM sbtest1 WHERE id = 1) AND id = 2)",
        )
        .await
        .expect("nested KV subquery failed on no-steal");
        assert_eq!(rows, vec![vec!["1"]]);

        let _ = done_tx.send(());
        s_kv
    });

    if let Err(e) = done_rx.recv_timeout(Duration::from_secs(10)) {
        test_handle.abort();
        // Leak `rt` on timeout so `Runtime::drop` does not block waiting on the deadlocked worker.
        std::mem::forget(rt);
        panic!("1-worker no-steal runtime deadlocked/timed out on subquery bridge: {e}");
    }
    let mut s_kv = rt.block_on(async move { test_handle.await.unwrap() });

    // Part 3: PREPARE + EXECUTE with uncorrelated KV subquery on the 1-worker no-steal runtime.
    // The prepared statement is deallocated at the end of the step.
    {
        let (prep_tx, prep_rx) = std::sync::mpsc::channel();
        let prep_handle = rt
            .pool()
            .clone()
            .spawn_connection("nosteal_subq_prep", async move {
            let info = s_kv
                .prepare_stmt(
                    "SELECT id FROM sbtest1 WHERE EXISTS (SELECT 1 FROM sbtest1 WHERE id = 1) AND id = ?",
                )
                .await
                .expect("PREPARE with KV subquery failed on no-steal");
            let mut rs = s_kv
                .execute_prepared_stmt(info.stmt_id, vec![tidb_types::datum::new_int_datum(2)])
                .await
                .expect("EXECUTE with KV subquery failed on no-steal")
                .expect("a result set");
            let mut chk = rs.new_chunk().unwrap();
            rs.next(&mut s_kv, &mut chk).await.unwrap();
            assert_eq!(chk.num_rows(), 1);
            assert_eq!(chk.get_row(0).get_int64(0), 2);
            rs.close(&mut s_kv).await.unwrap();
            s_kv.drop_prepared_stmt(info.stmt_id).unwrap();
            let _ = prep_tx.send(());
        });
        prep_rx
            .recv_timeout(Duration::from_secs(3))
            .expect("PREPARE/EXECUTE with KV subquery timed out on no-steal");
        rt.block_on(async move { prep_handle.await.unwrap() });
    }
}

/// Regression tests for `#1277` review findings:
/// 1. More than 64 uncorrelated subqueries succeed on both `steal` and `no-steal` (no artificial cap).
/// 2. A replayed cache entry whose plan fingerprint disagrees with the subquery being evaluated
///    returns an internal mismatch error rather than silently returning another subquery's row.
#[test]
fn no_steal_subquery_bridge_over_64_subqueries_and_fingerprint_mismatch() {
    use std::time::Duration;
    use tidb_runtime::pool::{Runtime, RuntimeConfig, Topology};

    let sql_70 = format!(
        "SELECT {}",
        (0..70)
            .map(|_| "(SELECT 1)")
            .collect::<Vec<_>>()
            .join(" + ")
    );

    // 1a. > 64 uncorrelated subqueries on `no-steal` (trampoline path).
    let rt = Runtime::new(RuntimeConfig {
        topology: Topology::NoSteal,
        worker_threads: 1,
        thread_name: "nosteal-subq-70".to_owned(),
        slice: tidb_runtime::slice::SliceConfig {
            stall_threshold: Duration::from_secs(60),
            ..tidb_runtime::slice::SliceConfig::default()
        },
        ..RuntimeConfig::default()
    })
    .expect("build 1-worker no-steal runtime");
    let pool = rt.pool();
    let (_store, mut s) = sysbench_cached_session();
    let sql_clone = sql_70.clone();
    let (tx, rx) = std::sync::mpsc::channel::<Result<i64, String>>();
    pool.spawn_connection("subq_70_nosteal", async move {
        let out = async {
            let mut rs = s
                .execute_stmt(parse(&sql_clone), &sql_clone)
                .await
                .map_err(|e| e.to_string())?
                .ok_or_else(|| "missing result set".to_owned())?;
            let mut chk = rs.new_chunk().map_err(|e| e.to_string())?;
            rs.next(&mut s, &mut chk).await.map_err(|e| e.to_string())?;
            let val = chk.get_row(0).get_int64(0);
            rs.close(&mut s).await.map_err(|e| e.to_string())?;
            Ok::<_, String>(val)
        }
        .await;
        let _ = tx.send(out);
    });
    let got_nosteal = rx
        .recv_timeout(Duration::from_secs(10))
        .expect("timed out on 70 subqueries (no-steal)")
        .expect("70 subqueries failed on no-steal");
    assert_eq!(got_nosteal, 70);
    drop(rt);

    // 1b. > 64 uncorrelated subqueries on `steal` (single-pass inline path).
    let rt_steal = multi_thread_runtime();
    let _enter = rt_steal.enter();
    let (_store_steal, mut s_steal) = sysbench_cached_session();
    let (_cols, rows) = run_text(&mut s_steal, &sql_70).expect("70 subqueries failed on steal");
    assert_eq!(rows, vec![vec!["70"]]);
    drop(_enter);
    drop(rt_steal);

    // 2. A kept result that does not match the pass is not replayed: the subquery is evaluated
    //    again (here: handed to the trampoline) and the stale result is dropped (#1633).
    let ct_rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    ct_rt.block_on(async {
        let (_store_fp, mut s_fp) = sysbench_cached_session();
        let state = Arc::new(parking_lot::Mutex::new(
            crate::session::SubqueryEvalState::default(),
        ));
        state
            .lock()
            .push_cache_entry_for_test(0xdead_beef_cafe_babe, 0, None, None);
        s_fp.core.sctx.subquery_eval_state = Some(Arc::clone(&state));
        let compiler = tidb_executor::compiler::Compiler;
        let sql_fp = "SELECT (SELECT 1)";
        let err = match compiler.compile(&mut s_fp.core, parse(sql_fp), sql_fp) {
            Ok(_) => panic!("a mismatched kept result must not be replayed"),
            Err(e) => e,
        };
        assert!(
            tidb_executor::select::is_subquery_needs_async_eval(&err),
            "expected a fresh evaluation: {err}"
        );
        assert_eq!(state.lock().cache_len_for_test(), 0);

        // A mismatched result whose evaluation ran a side effect refuses the statement with
        // 1235 instead of running it again.
        let state = Arc::new(parking_lot::Mutex::new(
            crate::session::SubqueryEvalState::default(),
        ));
        state.lock().push_cache_entry_for_test(
            0xdead_beef_cafe_babe,
            0,
            Some("SLEEP() inside a subquery"),
            None,
        );
        s_fp.core.sctx.subquery_eval_state = Some(Arc::clone(&state));
        let err = match compiler.compile(&mut s_fp.core, parse(sql_fp), sql_fp) {
            Ok(_) => panic!("a mismatched kept side effect must refuse the statement"),
            Err(e) => e,
        };
        assert_eq!(err.code(), 1235, "{err}");
        assert!(
            String::from_utf8_lossy(&err.get_msg())
                .contains("SLEEP() inside a subquery on tidb-rs"),
            "{err}"
        );
        s_fp.core.sctx.subquery_eval_state = None;
    });
}

/// The replay rule of the compile-retry subquery memo (#1633): a kept result is replayed only
/// for the same plan fingerprint and schema version; a mismatch drops it and every result after
/// it (an index shift), and refuses with 1235 if a dropped evaluation ran a side effect.
#[test]
fn compile_retry_subquery_memo_replay_rule() {
    use tidb_types::datum::Datum;
    let (_store, mut s) = sysbench_cached_session();
    let vars = &mut s.core.sctx.vars;
    let row = |v: i64| Some(vec![tidb_types::datum::new_int_datum(v)]);
    let new_state = |entries: &[(u64, i64, Option<&str>, i64)]| {
        let mut st = crate::session::SubqueryEvalState::default();
        for &(fp, ver, se, v) in entries {
            st.push_cache_entry_for_test(fp, ver, se, row(v));
        }
        st
    };
    let as_int = |r: Option<Option<Vec<Datum>>>| r.map(|r| r.unwrap()[0].get_int64());

    // Same fingerprint and schema version: replayed, the memo is kept.
    let mut st = new_state(&[(1, 7, None, 10), (2, 7, None, 20)]);
    assert_eq!(as_int(st.replay_for_test(0, 1, 7, vars).unwrap()), Some(10));
    assert_eq!(as_int(st.replay_for_test(1, 2, 7, vars).unwrap()), Some(20));
    assert_eq!(st.cache_len_for_test(), 2);
    // Past the memo: evaluate.
    assert_eq!(as_int(st.replay_for_test(2, 3, 7, vars).unwrap()), None);

    // Index shift: the re-plan evaluates one subquery fewer before the second, so index 1 now
    // carries another plan. Its fingerprint differs, so the kept result is not taken and
    // nothing after it survives.
    let mut st = new_state(&[(1, 7, None, 10), (2, 7, None, 20), (3, 7, None, 30)]);
    assert_eq!(as_int(st.replay_for_test(0, 1, 7, vars).unwrap()), Some(10));
    assert_eq!(as_int(st.replay_for_test(1, 3, 7, vars).unwrap()), None);
    assert_eq!(st.cache_len_for_test(), 1);

    // Another schema version: evaluate again.
    let mut st = new_state(&[(1, 7, None, 10)]);
    assert_eq!(as_int(st.replay_for_test(0, 1, 8, vars).unwrap()), None);
    assert_eq!(st.cache_len_for_test(), 0);

    // A dropped result after the mismatch ran a side effect: 1235.
    let mut st = new_state(&[
        (1, 7, None, 10),
        (
            2,
            7,
            Some("a user variable assignment inside a subquery"),
            20,
        ),
    ]);
    let err = st.replay_for_test(0, 9, 7, vars).unwrap_err();
    assert_eq!(err.code(), 1235, "{err}");
    assert!(
        String::from_utf8_lossy(&err.get_msg())
            .contains("a user variable assignment inside a subquery on tidb-rs"),
        "{err}"
    );
}

/// The replay fingerprint of a real subquery plan covers its conditions (#1633): plans that
/// differ only in a constant (`id = 1` / `id = 2`) differ, the same plan does not, and a kept
/// result of the one is not replayed for the other (an index shift with real plans).
#[test]
fn compile_retry_subquery_fingerprint_covers_constants() {
    use std::sync::atomic::Ordering;
    type State = Arc<parking_lot::Mutex<crate::session::SubqueryEvalState>>;
    let ct_rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    ct_rt.block_on(async {
        let (_store, mut s) = sysbench_cached_session();
        let plan_id = s.core.sctx.vars.state.plan_id.0.load(Ordering::SeqCst);
        let col_id = s
            .core
            .sctx
            .vars
            .state
            .plan_column_id
            .0
            .load(Ordering::SeqCst);
        let compiler = tidb_executor::compiler::Compiler;
        // Plans one pass of `sql` over `state` (IDs counted from the same start, as a retry
        // does) and returns the planning error (the trampoline's hand-off, or a refusal).
        let pass = |s: &mut Session, state: &State, sql: &str| -> tidb_base::Error {
            s.core
                .sctx
                .vars
                .state
                .plan_id
                .0
                .store(plan_id, Ordering::SeqCst);
            s.core
                .sctx
                .vars
                .state
                .plan_column_id
                .0
                .store(col_id, Ordering::SeqCst);
            s.core.sctx.subquery_eval_state = Some(Arc::clone(state));
            let res = compiler.compile(&mut s.core, parse(sql), sql);
            s.core.sctx.subquery_eval_state = None;
            match res {
                Ok(_) => panic!("{sql}: the subquery must be handed to the trampoline"),
                Err(e) => e,
            }
        };
        let fingerprint = |s: &mut Session, sql: &str| {
            let state = Arc::new(parking_lot::Mutex::new(
                crate::session::SubqueryEvalState::default(),
            ));
            let err = pass(s, &state, sql);
            assert!(
                tidb_executor::select::is_subquery_needs_async_eval(&err),
                "{sql}: {err}"
            );
            let fp = state.lock().pending_fingerprint_for_test();
            fp.expect("a pending subquery")
        };
        let q1 = "SELECT EXISTS (SELECT c FROM sbtest1 WHERE id = 1)";
        let q2 = "SELECT EXISTS (SELECT c FROM sbtest1 WHERE id = 2)";
        let r1 = "SELECT EXISTS (SELECT c FROM sbtest1 WHERE id > 1 AND k = 3)";
        let r2 = "SELECT EXISTS (SELECT c FROM sbtest1 WHERE id > 1 AND k = 4)";
        let f1 = fingerprint(&mut s, q1);
        assert_eq!(fingerprint(&mut s, q1), f1, "{q1}: not deterministic");
        assert_ne!(fingerprint(&mut s, q2), f1, "{q1} vs {q2}");
        let g1 = fingerprint(&mut s, r1);
        assert_ne!(fingerprint(&mut s, r2), g1, "{r1} vs {r2}");

        // Index shift with real plans: the kept result of `q1` at index 0 is not replayed for
        // `q2`; the subquery is evaluated again and the stale result is dropped.
        let state = Arc::new(parking_lot::Mutex::new(
            crate::session::SubqueryEvalState::default(),
        ));
        let schema_version = s.core.sctx.get_info_schema().schema_meta_version();
        state
            .lock()
            .push_cache_entry_for_test(f1, schema_version, None, None);
        let err = pass(&mut s, &state, q2);
        assert!(
            tidb_executor::select::is_subquery_needs_async_eval(&err),
            "{err}"
        );
        assert_eq!(state.lock().cache_len_for_test(), 0);
        // The same kept result is replayed for `q1` (nothing pending: planning goes on).
        let state = Arc::new(parking_lot::Mutex::new(
            crate::session::SubqueryEvalState::default(),
        ));
        state
            .lock()
            .push_cache_entry_for_test(f1, schema_version, None, None);
        s.core
            .sctx
            .vars
            .state
            .plan_id
            .0
            .store(plan_id, Ordering::SeqCst);
        s.core
            .sctx
            .vars
            .state
            .plan_column_id
            .0
            .store(col_id, Ordering::SeqCst);
        s.core.sctx.subquery_eval_state = Some(Arc::clone(&state));
        let res = compiler.compile(&mut s.core, parse(q1), q1);
        s.core.sctx.subquery_eval_state = None;
        assert!(res.is_ok(), "{q1}: the kept result must be replayed");
        assert_eq!(state.lock().cache_len_for_test(), 1);
        assert_eq!(state.lock().pending_fingerprint_for_test(), None);
    });
}

/// Every compile pass after the read-TS retry hides the start TS again until it reaches the
/// activating subquery (#1633): a third pass (a SIEVE, stats or TiFlash retry after the
/// activation) starts with the TS hidden, and the end of the compile loop puts it back.
#[test]
fn every_compile_pass_hides_the_start_ts_until_the_activating_subquery() {
    let (_store, mut s) = sysbench_cached_session();
    let state = parking_lot::Mutex::new(crate::session::SubqueryEvalState::default());
    state.lock().set_masked_start_ts_for_test(0, 4242, 0);
    for _ in 0..3 {
        // The previous pass reached subquery 0 and showed the TS.
        s.core.sctx.vars.state.txn_ctx.start_ts = 4242;
        crate::session::begin_compile_pass(&mut s.core, &state);
        assert_eq!(s.core.sctx.vars.state.txn_ctx.start_ts, 0);
    }
    crate::session::unmask_start_ts(&mut s.core, &state);
    assert_eq!(s.core.sctx.vars.state.txn_ctx.start_ts, 4242);
    crate::session::begin_compile_pass(&mut s.core, &state);
    assert_eq!(s.core.sctx.vars.state.txn_ctx.start_ts, 4242);
}

/// Microbenchmark comparing multi-subquery planning latency on `steal` (single-pass inline) vs
/// `no-steal` (async compile trampoline) for `#1277`.
///
/// Run with:
/// `cargo test -p tidb-session --lib bench_multi_uncorrelated_subqueries_steal_vs_no_steal -- --ignored --nocapture`
#[test]
#[ignore = "microbenchmark: run explicitly with --ignored --nocapture"]
fn bench_multi_uncorrelated_subqueries_steal_vs_no_steal() {
    use std::io::Write as _;
    use std::time::{Duration, Instant};
    use tidb_runtime::pool::{Runtime, RuntimeConfig, Topology};

    async fn run_once(s: &mut Session, q: &str) {
        let mut rs = s.execute_stmt(parse(q), q).await.unwrap().unwrap();
        let mut chk = rs.new_chunk().unwrap();
        loop {
            rs.next(s, &mut chk).await.unwrap();
            if chk.num_rows() == 0 {
                break;
            }
        }
        rs.close(s).await.unwrap();
    }

    let cases: &[(&str, &str)] = &[
        ("0_subq", "SELECT id FROM sbtest1 WHERE id = 2"),
        (
            "1_kv_subq",
            "SELECT id FROM sbtest1 WHERE id = (SELECT MAX(id) FROM sbtest1 WHERE id < 3)",
        ),
        (
            "3_kv_subq",
            "SELECT id FROM sbtest1 WHERE id = (SELECT MAX(id) FROM sbtest1 WHERE id < 3) \
             AND k >= (SELECT MIN(k) FROM sbtest1 WHERE id < 5) \
             AND id <= (SELECT MAX(id) FROM sbtest1 WHERE id < 10)",
        ),
    ];
    let iters = 300usize;

    // Steal (multi-thread runtime).
    let rt_steal = multi_thread_runtime();
    let _enter = rt_steal.enter();
    let (_store_s, mut s_steal) = sysbench_cached_session();
    for (name, sql) in cases {
        let _ = run_text(&mut s_steal, sql).unwrap();
        let t0 = Instant::now();
        for _ in 0..iters {
            let _ = run_text(&mut s_steal, sql).unwrap();
        }
        let per_iter = t0.elapsed() / (iters as u32);
        let _ = writeln!(
            std::io::stderr(),
            "bench steal   {name:10}: {per_iter:?}/iter ({iters} iters)"
        );
    }
    drop(_enter);
    drop(rt_steal);

    // No-steal (1-worker current-thread runtime).
    let rt_ns = Runtime::new(RuntimeConfig {
        topology: Topology::NoSteal,
        worker_threads: 1,
        thread_name: "bench-nosteal-subq".to_owned(),
        ..RuntimeConfig::default()
    })
    .unwrap();
    let pool = rt_ns.pool();
    let (_store_n, mut s_ns) = sysbench_cached_session();
    let (tx, rx) = std::sync::mpsc::channel::<()>();
    let cases_owned: Vec<(&'static str, &'static str)> = cases.to_vec();
    pool.spawn_connection("bench_nosteal", async move {
        for (name, sql) in cases_owned {
            run_once(&mut s_ns, sql).await;
            let t0 = Instant::now();
            for _ in 0..iters {
                run_once(&mut s_ns, sql).await;
            }
            let per_iter = t0.elapsed() / (iters as u32);
            let _ = writeln!(
                std::io::stderr(),
                "bench nosteal {name:10}: {per_iter:?}/iter ({iters} iters)"
            );
        }
        let _ = tx.send(());
    });
    rx.recv_timeout(Duration::from_secs(60)).unwrap();
    drop(rt_ns);
}

#[test]
fn view_with_uncorrelated_exists_and_definer_runs_end_to_end() {
    use tidb_base::mysql::{PrivilegeType, SelectPriv};
    use tidb_model::{ColumnInfo, DBInfo, StatePublic, TableInfo, ViewInfo};
    use tidb_parser::auth::UserIdentity;
    use tidb_parser::model::{AlgorithmUndefined, CIStr, SecurityDefiner};
    use tidb_privilege::{Handle, MySQLPrivilege, TablesPrivRecord, UserPrivileges, UserRecord};

    let rt = multi_thread_runtime();
    let _enter = rt.enter();

    let sb = sbtest1_table_info();
    let table_id = sb.id;

    let make_view_col = |id: i64, offset: isize, name: &str| {
        Arc::new(ColumnInfo {
            id,
            name: CIStr::new(name),
            offset,
            state: StatePublic,
            ..Default::default()
        })
    };
    let make_view = |id: i64, name: &str, definer: &str, cols: &[&str], select_stmt: &str| {
        Arc::new(TableInfo {
            id,
            dbid: TEST_DB_ID,
            name: CIStr::new(name),
            columns: Some(
                cols.iter()
                    .enumerate()
                    .map(|(i, n)| make_view_col((i + 1) as i64, i as isize, n))
                    .collect(),
            ),
            state: StatePublic,
            view: Some(Box::new(ViewInfo {
                algorithm: AlgorithmUndefined,
                definer: Some(Box::new(UserIdentity {
                    username: definer.to_owned(),
                    hostname: "%".to_owned(),
                    ..Default::default()
                })),
                security: SecurityDefiner,
                select_stmt: select_stmt.to_owned(),
                ..Default::default()
            })),
            ..Default::default()
        })
    };

    let v_exists = make_view(
        9101,
        "v_exists",
        "u_definer",
        &["vid"],
        "SELECT `test`.`sbtest1`.`id` AS `id` FROM `test`.`sbtest1` WHERE `test`.`sbtest1`.`id` <= 3 AND EXISTS (SELECT 1 FROM `test`.`sbtest1` WHERE `test`.`sbtest1`.`id` = 1)",
    );
    let v_not_exists_empty = make_view(
        9102,
        "v_not_exists_empty",
        "u_definer",
        &["vid"],
        "SELECT `test`.`sbtest1`.`id` AS `id` FROM `test`.`sbtest1` WHERE `test`.`sbtest1`.`id` <= 3 AND NOT EXISTS (SELECT 1 FROM `test`.`sbtest1` WHERE `test`.`sbtest1`.`id` = 999999)",
    );
    let v_not_exists_hit = make_view(
        9103,
        "v_not_exists_hit",
        "u_definer",
        &["vid"],
        "SELECT `test`.`sbtest1`.`id` AS `id` FROM `test`.`sbtest1` WHERE `test`.`sbtest1`.`id` <= 3 AND NOT EXISTS (SELECT 1 FROM `test`.`sbtest1` WHERE `test`.`sbtest1`.`id` = 1)",
    );
    let v_exists_revoked = make_view(
        9104,
        "v_exists_revoked",
        "u_revoked",
        &["vid"],
        "SELECT `test`.`sbtest1`.`id` AS `id` FROM `test`.`sbtest1` WHERE `test`.`sbtest1`.`id` <= 3 AND EXISTS (SELECT 1 FROM `test`.`sbtest1` WHERE `test`.`sbtest1`.`id` = 1)",
    );

    let mut db = DBInfo {
        id: TEST_DB_ID,
        name: CIStr::new("test"),
        state: StatePublic,
        ..Default::default()
    };
    db.deprecated.tables = Some(vec![
        Arc::new(sb),
        v_exists,
        v_not_exists_empty,
        v_not_exists_hit,
        v_exists_revoked,
    ]);
    let mut b = tidb_infoschema::new_builder(None, None, tidb_infoschema::new_data());
    block_on(b.init_with_db_infos(vec![db], vec![], vec![], 1)).unwrap();
    let is = Arc::new(block_on(b.build(1)));

    let store = MockStore::new(10);
    for id in 1..=5 {
        put_sbtest1_row(&store, table_id, id);
    }
    tidb_sessionctx::variable::tidb_vars::EnableMDL.store(true, SeqCst);

    // 1. Top-level views with KV-backed uncorrelated EXISTS / NOT EXISTS, and views inside subqueries.
    let mut s = session(&store);
    s.set_domain_info_schema(Arc::clone(&is));
    s.vars_mut().current_db = "test".to_owned();

    let (_cols, rows) = run_text(&mut s, "SELECT vid FROM v_exists ORDER BY vid").unwrap();
    assert_eq!(rows, vec![vec!["1"], vec!["2"], vec!["3"]]);

    let (_cols, rows) =
        run_text(&mut s, "SELECT vid FROM v_not_exists_empty ORDER BY vid").unwrap();
    assert_eq!(rows, vec![vec!["1"], vec!["2"], vec!["3"]]);

    let (_cols, rows) = run_text(&mut s, "SELECT vid FROM v_not_exists_hit ORDER BY vid").unwrap();
    assert!(rows.is_empty(), "expected empty rows, got {rows:?}");

    // View with EXISTS used inside an IN subquery and inside an uncorrelated EXISTS subquery.
    let (_cols, rows) = run_text(
        &mut s,
        "SELECT id FROM sbtest1 WHERE id IN (SELECT vid FROM v_exists) ORDER BY id",
    )
    .unwrap();
    assert_eq!(rows, vec![vec!["1"], vec!["2"], vec!["3"]]);

    let (_cols, rows) = run_text(&mut s, "SELECT EXISTS (SELECT 1 FROM v_exists)").unwrap();
    assert_eq!(rows, vec![vec!["1"]]);

    let (_cols, rows) = run_text(&mut s, "SELECT EXISTS (SELECT 1 FROM v_not_exists_hit)").unwrap();
    assert_eq!(rows, vec![vec!["0"]]);

    // 2. DEFINER view with KV-backed uncorrelated EXISTS under an active PrivilegeManager:
    // caller `u_caller` has SELECT only on the views; `u_definer` has SELECT on `sbtest1`;
    // `u_revoked` has no privileges on `sbtest1`.
    let mut privs = MySQLPrivilege::new();
    privs.add_user(UserRecord::new("%", "u_caller", PrivilegeType(0)));
    privs.add_user(UserRecord::new("%", "u_definer", PrivilegeType(0)));
    privs.add_user(UserRecord::new("%", "u_revoked", PrivilegeType(0)));
    privs.add_table_priv(TablesPrivRecord::new(
        "u_caller", "%", "test", "v_exists", SelectPriv,
    ));
    privs.add_table_priv(TablesPrivRecord::new(
        "u_caller",
        "%",
        "test",
        "v_exists_revoked",
        SelectPriv,
    ));
    privs.add_table_priv(TablesPrivRecord::new(
        "u_definer",
        "%",
        "test",
        "sbtest1",
        SelectPriv,
    ));
    let handle = Arc::new(Handle::new(privs));

    let mut ps = session(&store);
    ps.set_domain_info_schema(Arc::clone(&is));
    ps.vars_mut().current_db = "test".to_owned();
    ps.core.sctx.vars.user = Some(UserIdentity {
        username: "u_caller".to_owned(),
        hostname: "%".to_owned(),
        ..Default::default()
    });
    ps.set_privilege_manager(Some(Arc::new(UserPrivileges::new(
        "u_caller",
        "%",
        Arc::clone(&handle),
    ))));

    // Authorized DEFINER view succeeds (retry sentinel propagates out of BuildDataSourceFromView).
    let (_cols, rows) = run_text(&mut ps, "SELECT vid FROM v_exists ORDER BY vid").unwrap();
    assert_eq!(rows, vec![vec!["1"], vec!["2"], vec!["3"]]);

    // Authorized DEFINER view used inside an uncorrelated EXISTS subquery succeeds too.
    let (_cols, rows) = run_text(&mut ps, "SELECT EXISTS (SELECT 1 FROM v_exists)").unwrap();
    assert_eq!(rows, vec![vec!["1"]]);

    // Revoked DEFINER view still returns 1356 ErrViewInvalid.
    let err = run_text(&mut ps, "SELECT vid FROM v_exists_revoked").unwrap_err();
    assert_eq!(err.code(), 1356, "expected 1356 ErrViewInvalid, got {err}");
}

/// `DATE '...'`, `TIME '...'`, `TIMESTAMP '...'` and ODBC `{d/t/ts '...'}` literals (D08.7 TIME1)
/// run on tidb-rs with Go v8.5.8 exact values, `FieldType` metadata, and `NO_ZERO_DATE` errors.
#[test]
fn temporal_literals_run_with_exact_rows_and_column_metadata() {
    use tidb_base::mysql::{
        BinaryFlag, ModeNoZeroDate, NotNullFlag, TypeDate, TypeDatetime, TypeDuration,
    };
    let rt = multi_thread_runtime();
    let _enter = rt.enter();
    let (_store, mut s) = sysbench_cached_session();

    let (cols, rows) = run_text(
        &mut s,
        "SELECT DATE '2020-01-02', TIME '12:34:56.78', TIMESTAMP '2020-01-02 03:04:05.123456'",
    )
    .unwrap();
    assert_eq!(
        rows,
        vec![vec![
            "2020-01-02",
            "12:34:56.78",
            "2020-01-02 03:04:05.123456"
        ]]
    );
    assert_eq!(cols.len(), 3);
    assert_eq!(cols[0].tp, TypeDate);
    assert_eq!(cols[0].decimal, 0);
    assert_eq!(cols[1].tp, TypeDuration);
    assert_eq!(cols[1].decimal, 2);
    assert_eq!(cols[2].tp, TypeDatetime);
    assert_eq!(cols[2].decimal, 6);
    for c in &cols {
        assert_ne!(c.flag & (BinaryFlag as u32), 0);
        assert_ne!(c.flag & (NotNullFlag as u32), 0);
    }

    // ODBC escape syntax lowers to the same DateLiteral / TimeLiteral / TimestampLiteral builtins.
    let (_cols2, rows2) = run_text(
        &mut s,
        "SELECT {d '2020-01-02'}, {t '12:34:56.78'}, {ts '2020-01-02 03:04:05.123456'}",
    )
    .unwrap();
    assert_eq!(rows2, rows);

    // Pattern-matching invalid calendar date and non-matching string both fail with 1292 ErrWrongValue.
    let err = run_text(&mut s, "SELECT DATE '2023-02-29'").unwrap_err();
    assert_eq!(err.code(), 1292, "expected 1292 ErrWrongValue, got {err}");
    let err2 = run_text(&mut s, "SELECT DATE 'abc'").unwrap_err();
    assert_eq!(err2.code(), 1292, "expected 1292 ErrWrongValue, got {err2}");

    // Zero date succeeds when NO_ZERO_DATE is off, and fails with 1292 when NO_ZERO_DATE is set.
    s.vars_mut().sql_mode = 0;
    let (_zcols, zrows) = run_text(&mut s, "SELECT DATE '0000-00-00'").unwrap();
    assert_eq!(zrows, vec![vec!["0000-00-00"]]);

    s.vars_mut().sql_mode = ModeNoZeroDate.0;
    let mut rs = block_on(s.execute_stmt(
        parse("SELECT DATE '0000-00-00'"),
        "SELECT DATE '0000-00-00'",
    ))
    .unwrap()
    .expect("a result set");
    let mut chk = rs.new_chunk().unwrap();
    let zerr = block_on(rs.next(&mut s, &mut chk)).unwrap_err();
    block_on(rs.close(&mut s)).unwrap();
    assert_eq!(zerr.code(), 1292, "expected 1292 ErrWrongValue, got {zerr}");
}

/// `STR_TO_DATE`, `DATE_FORMAT`, `TIME_FORMAT`, and `GET_FORMAT` (D08.7 TIME2) run on tidb-rs
/// with Go v8.5.8 exact rows and column metadata (`flen`, `charset`, `tp`, `decimal`).
#[test]
fn time_format_and_str_to_date_run_with_exact_metadata() {
    use tidb_base::mysql::{TypeDate, TypeDatetime, TypeDuration, TypeVarString};
    let rt = multi_thread_runtime();
    let _enter = rt.enter();
    let (_store, mut s) = sysbench_cached_session();

    let (cols, rows) = run_text(
        &mut s,
        "SELECT STR_TO_DATE('01,5,2013', '%d,%m,%Y'), \
                STR_TO_DATE('2020-01-02 03:04:05.123456', '%Y-%m-%d %H:%i:%s.%f'), \
                STR_TO_DATE('12:34:56', '%H:%i:%s'), \
                DATE_FORMAT('2020-01-02 03:04:05', '%Y/%m/%d %H:%i'), \
                TIME_FORMAT('100:00:00', '%H %k %h %I %l'), \
                GET_FORMAT(DATE, 'USA')",
    )
    .unwrap();
    assert_eq!(
        rows,
        vec![vec![
            "2013-05-01",
            "2020-01-02 03:04:05.123456",
            "12:34:56",
            "2020/01/02 03:04",
            "100 100 04 04 4",
            "%m.%d.%Y",
        ]]
    );
    assert_eq!(cols.len(), 6);
    assert_eq!(cols[0].tp, TypeDate);
    assert_eq!(cols[0].decimal, 0);
    assert_eq!(cols[1].tp, TypeDatetime);
    assert_eq!(cols[1].decimal, 6);
    assert_eq!(cols[2].tp, TypeDuration);
    assert_eq!(cols[2].decimal, 0);
    assert_eq!(cols[3].tp, TypeVarString);
    assert_eq!(cols[3].charset, "utf8mb4");
    assert_eq!(cols[4].tp, TypeVarString);
    assert_eq!(cols[4].charset, "utf8mb4");
    assert_eq!(cols[5].tp, TypeVarString);
    assert_eq!(cols[5].flen, 17);
    assert_eq!(cols[5].charset, "utf8mb4");

    // Non-constant column expression through table scan + filter.
    let (_cols2, rows2) = run_text(
        &mut s,
        "SELECT id, DATE_FORMAT(STR_TO_DATE(CAST(20200100 + id AS CHAR), '%Y%m%d'), '%Y/%m/%d') \
         FROM sbtest1 WHERE id BETWEEN 2 AND 4 ORDER BY id",
    )
    .unwrap();
    assert_eq!(
        rows2,
        vec![
            vec!["2", "2020/01/02"],
            vec!["3", "2020/01/03"],
            vec!["4", "2020/01/04"],
        ]
    );

    // TIME_FORMAT Go (dur, isNull, err) triple parity across cast wrappers:
    let run_err = |s: &mut Session, sql: &str| -> Error {
        match block_on(s.execute_stmt(parse(sql), sql)) {
            Err(e) => e,
            Ok(Some(mut rs)) => {
                let mut chk = rs.new_chunk().unwrap();
                let err =
                    block_on(rs.next(s, &mut chk)).expect_err(&format!("expected error for {sql}"));
                let _ = block_on(rs.close(s));
                err
            }
            Ok(None) => panic!("expected result set or error for {sql}"),
        }
    };
    // 1. CastTimeAsDuration over DATE '0000-00-00' (isNull=true) propagates error 1292.
    let err = run_err(&mut s, "SELECT TIME_FORMAT(DATE '0000-00-00', '%H:%i:%s')");
    assert!(
        err.to_string().contains("1292"),
        "expected error 1292 for TIME_FORMAT(DATE '0000-00-00', ...), got {err}"
    );
    // 2. Nested CastDurationAsDuration preserves overflow truncation ('838:59:59') and returns NULL
    //    (with 1292 warning in SELECT; 1292 error under strictLevels in govec_timefuncs) on bad time;
    //    CastJSONAsDuration formats string JSON ('838:59:59', '00:00:00') and returns NULL on non-string JSON.
    let (_, rows3) = run_text(
        &mut s,
        "SELECT TIME_FORMAT(CAST(CAST('999:00:00' AS TIME(6)) AS TIME(0)), '%H:%i:%s'), \
                TIME_FORMAT(CAST(CAST('not-a-time' AS TIME(6)) AS TIME(0)), '%H:%i:%s'), \
                TIME_FORMAT(CAST('\"999:00:00\"' AS JSON), '%H:%i:%s'), \
                TIME_FORMAT(CAST('\"not-a-time\"' AS JSON), '%H:%i:%s'), \
                TIME_FORMAT(CAST('123' AS JSON), '%H:%i:%s')",
    )
    .unwrap();
    assert_eq!(
        rows3,
        vec![vec!["838:59:59", "NULL", "838:59:59", "00:00:00", "NULL"]]
    );
}

/// Regression test for `#1270` (item 3): under `--runtime-topology no-steal` (1-worker
/// `current_thread` `Runtime`), `StatsLoadWaiter` during `SyncWaitStatsLoadPoint` must never block
/// the worker thread or starve peer queries / data-plane I/O needed by the stats load itself.
#[test]
fn no_steal_stats_syncload_does_not_block_worker() {
    let _ext_ts_guard = ExternalTsHookGuard::lock_and_install(None);
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use async_trait::async_trait;
    use tidb_runtime::pool::{ExecPool, Runtime, RuntimeConfig, Topology};
    use tidb_runtime::slice::SliceConfig;
    use tidb_statistics::handle::new_handle;
    use tidb_statistics::handle::storage_read::{
        StatsBucketRow, StatsExtendedRow, StatsFMSketchRow, StatsHistogramRow, StatsMetaRow,
        StatsReadSnapshot, StatsStorageReader, StatsTopNRow,
    };

    struct SlowSyncLoadReader {
        table_id: i64,
        hist_reads: Arc<AtomicUsize>,
        started_tx: tokio::sync::watch::Sender<bool>,
        release_rx: tokio::sync::watch::Receiver<bool>,
        /// Optional data-plane pool where the reader runs an async task, modelling a stats KV
        /// read whose I/O depends on the same data-plane worker as the planning session.
        io_pool: Option<ExecPool>,
    }

    struct SlowSyncLoadSnap {
        table_id: i64,
        hist_reads: Arc<AtomicUsize>,
        started_tx: tokio::sync::watch::Sender<bool>,
        release_rx: tokio::sync::watch::Receiver<bool>,
        io_pool: Option<ExecPool>,
    }

    #[async_trait]
    impl StatsStorageReader for SlowSyncLoadReader {
        async fn open_snapshot(
            &self,
            _snapshot_ts: Option<u64>,
        ) -> Result<Arc<dyn StatsReadSnapshot>, Error> {
            Ok(Arc::new(SlowSyncLoadSnap {
                table_id: self.table_id,
                hist_reads: Arc::clone(&self.hist_reads),
                started_tx: self.started_tx.clone(),
                release_rx: self.release_rx.clone(),
                io_pool: self.io_pool.clone(),
            }))
        }
    }

    #[async_trait]
    impl StatsReadSnapshot for SlowSyncLoadSnap {
        fn snapshot_ts(&self) -> u64 {
            100
        }
        async fn read_stats_meta_all(&self) -> Result<Vec<StatsMetaRow>, Error> {
            Ok(vec![StatsMetaRow {
                version: 100,
                table_id: self.table_id,
                modify_count: 0,
                count: 10_000,
                snapshot: 100,
                last_stats_histograms_version: Some(100),
            }])
        }
        async fn read_stats_meta_since(
            &self,
            _last_version: u64,
            _table_ids: Option<&[i64]>,
        ) -> Result<Vec<StatsMetaRow>, Error> {
            Ok(Vec::new())
        }
        async fn read_stats_meta_by_table_id(
            &self,
            _table_id: i64,
        ) -> Result<Option<StatsMetaRow>, Error> {
            Ok(None)
        }
        async fn read_stats_histograms(
            &self,
            _tid_range: Option<(i64, i64)>,
        ) -> Result<Vec<StatsHistogramRow>, Error> {
            Ok(vec![StatsHistogramRow {
                table_id: self.table_id,
                is_index: 0,
                hist_id: 2, // column `k` on `sbtest1`
                distinct_count: 100,
                version: 100,
                null_count: 0,
                cm_sketch: Vec::new(),
                tot_col_size: 80_000,
                stats_ver: 2,
                correlation: 0.5,
                flag: 1,
                last_analyze_pos: None,
            }])
        }
        async fn read_stats_histograms_by_table_id(
            &self,
            _table_id: i64,
        ) -> Result<Vec<StatsHistogramRow>, Error> {
            Ok(Vec::new())
        }
        async fn read_stats_histogram_meta(
            &self,
            table_id: i64,
            is_index: i64,
            hist_id: i64,
        ) -> Result<Option<StatsHistogramRow>, Error> {
            self.hist_reads.fetch_add(1, Ordering::SeqCst);
            self.started_tx.send_replace(true);
            let mut rx = self.release_rx.clone();
            tokio::time::timeout(Duration::from_secs(5), rx.wait_for(|&v| v))
                .await
                .map_err(|_| {
                    tidb_base::errors::new(
                        "worker blocked: stats sync-load gate was not opened within 5s",
                    )
                })?
                .map_err(|e| tidb_base::errors::new(format!("stats gate closed: {e}")))?;
            if let Some(pool) = &self.io_pool {
                tokio::time::timeout(
                    Duration::from_secs(5),
                    pool.spawn("stats_io_probe", async {}),
                )
                .await
                .map_err(|_| {
                    tidb_base::errors::new(
                        "worker blocked: stats_io_probe on data-plane pool timed out after 5s",
                    )
                })?
                .expect("stats_io_probe panicked");
            }
            if table_id == self.table_id && is_index == 0 && hist_id == 2 {
                return Ok(Some(StatsHistogramRow {
                    table_id: self.table_id,
                    is_index: 0,
                    hist_id: 2,
                    distinct_count: 100,
                    version: 100,
                    null_count: 0,
                    cm_sketch: Vec::new(),
                    tot_col_size: 80_000,
                    stats_ver: 2,
                    correlation: 0.5,
                    flag: 1,
                    last_analyze_pos: None,
                }));
            }
            Ok(None)
        }
        async fn read_stats_histogram_exists(
            &self,
            _table_id: i64,
            _is_index: i64,
            _hist_id: Option<i64>,
        ) -> Result<bool, Error> {
            Ok(true)
        }
        async fn read_stats_buckets_for_indexes(
            &self,
            _tid_range: Option<(i64, i64)>,
        ) -> Result<Vec<StatsBucketRow>, Error> {
            Ok(Vec::new())
        }
        async fn read_stats_buckets(
            &self,
            _table_id: i64,
            _is_index: i64,
            _hist_id: i64,
            _priority: isize,
        ) -> Result<Vec<StatsBucketRow>, Error> {
            Ok(Vec::new())
        }
        async fn read_stats_top_n_for_indexes(
            &self,
            _tid_range: Option<(i64, i64)>,
        ) -> Result<Vec<StatsTopNRow>, Error> {
            Ok(Vec::new())
        }
        async fn read_stats_top_n(
            &self,
            _table_id: i64,
            _is_index: i64,
            _hist_id: i64,
        ) -> Result<Vec<StatsTopNRow>, Error> {
            Ok(Vec::new())
        }
        async fn read_stats_fm_sketch_all(&self) -> Result<Vec<StatsFMSketchRow>, Error> {
            Ok(Vec::new())
        }
        async fn read_stats_fm_sketch(
            &self,
            _table_id: i64,
            _is_index: i64,
            _hist_id: i64,
        ) -> Result<Option<Vec<u8>>, Error> {
            Ok(None)
        }
        async fn read_stats_extended(
            &self,
            _table_id: i64,
            _last_version: u64,
        ) -> Result<Vec<StatsExtendedRow>, Error> {
            Ok(Vec::new())
        }
    }

    async fn exec_text_async(s: &mut Session, sql: &str) -> Result<Vec<Vec<String>>, Error> {
        let Some(mut rs) = s.execute_stmt(parse(sql), sql).await? else {
            return Ok(Vec::new());
        };
        let mut out = Vec::new();
        let mut chk = rs.new_chunk()?;
        loop {
            rs.next(s, &mut chk).await?;
            if chk.num_rows() == 0 {
                break;
            }
            let fields = rs.fields(s)?;
            for r in 0..chk.num_rows() {
                let row = chk.get_row(r);
                let mut vals = Vec::with_capacity(chk.num_cols());
                for (c, f) in fields.iter().enumerate() {
                    if row.is_null(c) {
                        vals.push("NULL".to_owned());
                    } else {
                        let d = row.get_datum(c, &f.column_type);
                        let bytes = d
                            .to_string()
                            .unwrap_or_else(|_| format!("{d:?}").into_bytes());
                        vals.push(String::from_utf8_lossy(&bytes).into_owned());
                    }
                }
                out.push(vals);
            }
        }
        rs.close(s).await?;
        Ok(out)
    }

    let table_id = sbtest1_table_info().id;

    for topology in [Topology::NoSteal, Topology::Steal] {
        let control_rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap();
        let data_rt = Runtime::new(RuntimeConfig {
            topology,
            worker_threads: 1,
            thread_name: "nosteal-syncload-test".to_owned(),
            slice: SliceConfig {
                stall_threshold: Duration::from_secs(60),
                ..SliceConfig::default()
            },
            ..RuntimeConfig::default()
        })
        .expect("build 1-worker Runtime");
        let pool = data_rt.pool().clone();

        // Part 1: Stats load suspends on `release_rx` and needs a task on the 1-worker data-plane
        // pool (`io_pool = Some(pool)`). Peer `SELECT 1` on the SAME 1-worker runtime waits for
        // `started_rx`, runs to completion while the stats load is suspended, and only then opens
        // `release_tx`. Any synchronous worker block deadlocks and fails the 5s gate timeout.
        let hist_reads = Arc::new(AtomicUsize::new(0));
        let is = sysbench_info_schema();
        let is_provider = {
            let is_c = Arc::clone(&is);
            Arc::new(move || Some(Arc::clone(&is_c)))
        };
        let (started_tx, mut started_rx) = tokio::sync::watch::channel(false);
        let (release_tx, release_rx) = tokio::sync::watch::channel(false);
        let reader = Arc::new(SlowSyncLoadReader {
            table_id,
            hist_reads: Arc::clone(&hist_reads),
            started_tx,
            release_rx,
            io_pool: Some(pool.clone()),
        });
        let handle = new_handle(Duration::from_millis(50), reader, Some(is_provider)).unwrap();
        control_rt.block_on(async {
            handle.init_stats_lite().await.unwrap();
        });
        let (exit_tx, exit_rx) = tokio::sync::watch::channel(false);
        let worker_h = {
            let h = Arc::clone(&handle);
            control_rt.spawn(async move {
                h.sub_load_worker(exit_rx).await;
            })
        };

        let (store1, mut s_query) = sysbench_session();
        let dom = Arc::new(tidb_domain::new_domain(store1));
        dom.bind_info_cache().store(Default::default());
        dom.set_stats_handle(Some(Arc::clone(&handle)));
        s_query.set_domain(Some(dom));
        s_query
            .vars_mut()
            .set_system_var("tidb_stats_load_sync_wait", "5000")
            .unwrap();
        let (_store2, mut s_peer) = sysbench_session();

        let (done_tx, done_rx) = std::sync::mpsc::channel::<Result<(), String>>();
        let handle_check = Arc::clone(&handle);
        pool.clone()
            .spawn_connection("syncload_worker_test", async move {
                let res: Result<(), String> = async {
                    let query_fut =
                        exec_text_async(&mut s_query, "SELECT id FROM sbtest1 WHERE k = 20");
                    let peer_fut = async {
                        tokio::time::timeout(Duration::from_secs(5), started_rx.wait_for(|&v| v))
                            .await
                            .map_err(|_| {
                                "worker blocked: stats load did not start within 5s".to_owned()
                            })?
                            .map_err(|e| format!("started channel closed: {e}"))?;
                        let rows = exec_text_async(&mut s_peer, "SELECT 1")
                            .await
                            .map_err(|e| format!("peer SELECT 1 failed: {e}"))?;
                        release_tx.send_replace(true);
                        Ok::<_, String>(rows)
                    };
                    let (query_res, peer_res) = tokio::join!(query_fut, peer_fut);
                    let rows = query_res.map_err(|e| format!("syncload query failed: {e}"))?;
                    let peer_rows = peer_res?;
                    if rows != vec![vec!["2".to_owned()]] {
                        return Err(format!("expected [[2]], got {rows:?}"));
                    }
                    if peer_rows != vec![vec!["1".to_owned()]] {
                        return Err(format!("unexpected peer rows: {peer_rows:?}"));
                    }
                    let warn_cnt = s_query.core.sctx.vars.stmt_ctx().warning_count();
                    if warn_cnt != 0 {
                        return Err(format!(
                            "expected 0 warnings after stats sync load, got {warn_cnt}"
                        ));
                    }
                    let col_loaded = handle_check
                        .get_non_pseudo_physical_table_stats(table_id)
                        .and_then(|t| t.get_col(2).cloned())
                        .is_some();
                    if !col_loaded {
                        return Err("column k histogram was not loaded into stats cache".to_owned());
                    }
                    Ok(())
                }
                .await;
                let _ = done_tx.send(res);
            });

        let outcome = done_rx
            .recv_timeout(Duration::from_secs(10))
            .unwrap_or_else(|e| panic!("topology={topology:?}: worker blocked / timed out: {e}"));
        let _ = exit_tx.send(true);
        handle.close();
        let _ = control_rt.block_on(worker_h);

        if let Err(msg) = outcome {
            drop(data_rt);
            drop(control_rt);
            panic!("topology={topology:?}: {msg}");
        }
        assert!(
            hist_reads.load(Ordering::SeqCst) >= 1,
            "topology={topology:?}: expected at least 1 sync-load histogram read"
        );

        // Part 2: Timeout fallback on the 1-worker runtime via deterministic gating:
        // - `s_long` (sync_wait=5000ms) opens a singleflight load suspended on `release2_rx`.
        // - Once `started2_rx` fires, peer `SELECT 1` runs unblocked AND `s_short` (sync_wait=100ms)
        //   joins the SAME suspended singleflight group, times out strictly before `release2_tx`
        //   is opened, emits `sync load stats timeout`, and falls back to `[[2]]`.
        // - Only after both `s_peer2` and `s_short` complete does the test open `release2_tx` so
        //   `s_long` finishes loading the histogram with 0 warnings.
        let hist_reads2 = Arc::new(AtomicUsize::new(0));
        let is_provider2 = {
            let is_c = Arc::clone(&is);
            Arc::new(move || Some(Arc::clone(&is_c)))
        };
        let (started2_tx, mut started2_rx) = tokio::sync::watch::channel(false);
        let (release2_tx, release2_rx) = tokio::sync::watch::channel(false);
        let reader2 = Arc::new(SlowSyncLoadReader {
            table_id,
            hist_reads: Arc::clone(&hist_reads2),
            started_tx: started2_tx,
            release_rx: release2_rx,
            io_pool: None,
        });
        let handle2 = new_handle(Duration::from_millis(50), reader2, Some(is_provider2)).unwrap();
        control_rt.block_on(async {
            handle2.init_stats_lite().await.unwrap();
        });
        let (exit_tx2, exit_rx2) = tokio::sync::watch::channel(false);
        let worker_h2 = {
            let h = Arc::clone(&handle2);
            control_rt.spawn(async move {
                h.sub_load_worker(exit_rx2).await;
            })
        };

        let (store3, mut s_long) = sysbench_session();
        let dom2 = Arc::new(tidb_domain::new_domain(store3));
        dom2.bind_info_cache().store(Default::default());
        dom2.set_stats_handle(Some(Arc::clone(&handle2)));
        s_long.set_domain(Some(Arc::clone(&dom2)));
        s_long
            .vars_mut()
            .set_system_var("tidb_stats_load_sync_wait", "5000")
            .unwrap();

        let (_store4, mut s_short) = sysbench_session();
        s_short.set_domain(Some(dom2));
        s_short
            .vars_mut()
            .set_system_var("tidb_stats_load_sync_wait", "100")
            .unwrap();
        let (_store5, mut s_peer2) = sysbench_session();

        let (tx2, rx2) = std::sync::mpsc::channel::<Result<(), String>>();
        pool.spawn_connection("syncload_timeout_test", async move {
            let res: Result<(), String> = async {
                let long_fut = exec_text_async(&mut s_long, "SELECT id FROM sbtest1 WHERE k = 20");
                let peer_and_short_fut = async {
                    tokio::time::timeout(Duration::from_secs(5), started2_rx.wait_for(|&v| v))
                        .await
                        .map_err(|_| {
                            "worker blocked: long stats load did not start within 5s".to_owned()
                        })?
                        .map_err(|e| format!("started2 channel closed: {e}"))?;
                    // Peer query runs while `s_long`'s load gate is still closed.
                    let peer_rows = exec_text_async(&mut s_peer2, "SELECT 1")
                        .await
                        .map_err(|e| format!("timeout peer SELECT 1 failed: {e}"))?;
                    if peer_rows != vec![vec!["1".to_owned()]] {
                        return Err(format!("unexpected timeout peer rows: {peer_rows:?}"));
                    }
                    // `s_short` joins the same suspended singleflight group and must time out
                    // and fall back strictly before `release2_tx` opens (even under heavy CI load
                    // or debug backtrace symbolization inside `log_err_verbose!`).
                    let short_rows = tokio::time::timeout(
                        Duration::from_secs(5),
                        exec_text_async(&mut s_short, "SELECT id FROM sbtest1 WHERE k = 20"),
                    )
                    .await
                    .map_err(|_| {
                        "worker blocked: short sync_wait=100ms did not time out within 5s"
                            .to_owned()
                    })?
                    .map_err(|e| format!("short timeout fallback query failed: {e}"))?;
                    // Release `s_long`'s load ONLY after both `s_peer2` and `s_short` completed.
                    release2_tx.send_replace(true);
                    Ok::<_, String>(short_rows)
                };
                let (long_res, short_res) = tokio::join!(long_fut, peer_and_short_fut);
                let long_rows = long_res.map_err(|e| format!("long syncload query failed: {e}"))?;
                let short_rows = short_res?;
                if long_rows != vec![vec!["2".to_owned()]] {
                    return Err(format!("long expected [[2]], got {long_rows:?}"));
                }
                if short_rows != vec![vec!["2".to_owned()]] {
                    return Err(format!("short expected [[2]], got {short_rows:?}"));
                }
                let warns = s_short.core.sctx.vars.stmt_ctx().get_warnings();
                if !warns
                    .iter()
                    .any(|w| w.err.to_string().contains("sync load stats timeout"))
                {
                    return Err(format!(
                        "expected `sync load stats timeout` warning on short query, got {warns:?}"
                    ));
                }
                if s_long.core.sctx.vars.stmt_ctx().warning_count() != 0 {
                    return Err(format!(
                        "expected 0 warnings on long query after gate opened, got {}",
                        s_long.core.sctx.vars.stmt_ctx().warning_count()
                    ));
                }
                Ok(())
            }
            .await;
            let _ = tx2.send(res);
        });
        let outcome2 = rx2
            .recv_timeout(Duration::from_secs(10))
            .unwrap_or_else(|e| {
                panic!("topology={topology:?} timeout part: worker blocked / timed out: {e}")
            });
        let _ = exit_tx2.send(true);
        handle2.close();
        let _ = control_rt.block_on(worker_h2);
        drop(data_rt);
        drop(control_rt);
        if let Err(msg) = outcome2 {
            panic!("topology={topology:?} timeout part: {msg}");
        }
    }
}

/// Regression test for `#1270` (item 1): under `--runtime-topology no-steal` (1-worker
/// `current_thread` `ExecPool`), `SLEEP()` must never block the worker thread or stall peer
/// connections — across top-level `ProjectionExec` (`SELECT SLEEP(...)`), `KILL QUERY`
/// interruption, nested expressions (`SELECT 1 + SLEEP(...)`), `SelectionExec` (`WHERE
/// SLEEP(...) = 0`), and `SET @v = SLEEP(...)` — and must also work cleanly under `steal`.
#[test]
fn no_steal_sleep_does_not_block_worker_and_honors_kill() {
    use std::time::Duration;
    use tidb_memory::sqlkiller::QueryInterrupted;
    use tidb_runtime::pool::{Runtime, RuntimeConfig, Topology};
    use tidb_runtime::slice::SliceConfig;

    async fn exec_text_async(s: &mut Session, sql: &str) -> Result<Vec<Vec<String>>, Error> {
        let Some(mut rs) = s.execute_stmt(parse(sql), sql).await? else {
            return Ok(Vec::new());
        };
        let mut out = Vec::new();
        let mut chk = rs.new_chunk()?;
        loop {
            rs.next(s, &mut chk).await?;
            if chk.num_rows() == 0 {
                break;
            }
            let fields = rs.fields(s)?;
            for r in 0..chk.num_rows() {
                let row = chk.get_row(r);
                let mut vals = Vec::with_capacity(chk.num_cols());
                for (c, f) in fields.iter().enumerate() {
                    if row.is_null(c) {
                        vals.push("NULL".to_owned());
                    } else {
                        let d = row.get_datum(c, &f.column_type);
                        let bytes = d
                            .to_string()
                            .unwrap_or_else(|_| format!("{d:?}").into_bytes());
                        vals.push(String::from_utf8_lossy(&bytes).into_owned());
                    }
                }
                out.push(vals);
            }
        }
        rs.close(s).await?;
        Ok(out)
    }

    for topology in [Topology::NoSteal, Topology::Steal] {
        let rt = Runtime::new(RuntimeConfig {
            topology,
            worker_threads: 1,
            thread_name: "nosteal-sleep-test".to_owned(),
            // Avoid polluting the process-global poll-stall counter from debug-build planning
            // polls when `executor_tasks_run_on_the_session_exec_pool` runs concurrently.
            slice: SliceConfig {
                stall_threshold: Duration::from_secs(60),
                ..SliceConfig::default()
            },
            ..RuntimeConfig::default()
        })
        .expect("build 1-worker Runtime");
        let pool = rt.pool();

        let (_store1, mut s_sleep) = sysbench_session();
        let (_store2, mut s_peer) = sysbench_session();
        let killer = Arc::clone(s_sleep.sql_killer());

        let (done_tx, done_rx) = std::sync::mpsc::channel::<Result<(), String>>();
        pool.spawn_connection("sleep_worker_test", async move {
            let res: Result<(), String> = async {
                // Helper: verify both (a) normal completion with `normal_sql` (`SLEEP(0.02)`)
                // returns `expected_rows`, and (b) non-blocking concurrency on the 1-worker
                // runtime with `long_sleep_sql` (`SLEEP(30)`): `s_peer` executes `SELECT 1` while
                // `SLEEP(30)` is active, asserts `!sleep_done` (impossible if `SLEEP(30)` blocked
                // the 1-worker thread), then immediately cancels `SLEEP(30)` via `killer` so the
                // check finishes in milliseconds; because 30 s >> 5 s timeout, a broken kill path
                // cannot race the 5 s timeout and pass by finishing normally.
                async fn check_non_blocking(
                    s_sleep: &mut Session,
                    s_peer: &mut Session,
                    killer: &tidb_memory::sqlkiller::SqlKiller,
                    label: &str,
                    normal_sql: &str,
                    long_sleep_sql: &str,
                    expected_rows: Vec<Vec<&str>>,
                ) -> Result<(), String> {
                    // (a) Normal completion & exact rows.
                    let normal_rows = exec_text_async(s_sleep, normal_sql)
                        .await
                        .map_err(|e| format!("{label} ({normal_sql}) failed: {e}"))?;
                    let expected: Vec<Vec<String>> = expected_rows
                        .into_iter()
                        .map(|r| r.into_iter().map(str::to_owned).collect())
                        .collect();
                    if normal_rows != expected {
                        return Err(format!(
                            "{label}: expected rows {expected:?}, got {normal_rows:?}"
                        ));
                    }

                    // (b) Non-blocking 5 s gate: `peer_fut` must complete `SELECT 1` strictly
                    // before `SLEEP(5)` finishes, then send KILL QUERY to wake it immediately.
                    let sleep_done = Arc::new(std::sync::atomic::AtomicBool::new(false));
                    let sleep_done_writer = Arc::clone(&sleep_done);
                    let sleep_fut = async move {
                        let res = exec_text_async(s_sleep, long_sleep_sql).await;
                        sleep_done_writer.store(true, std::sync::atomic::Ordering::SeqCst);
                        res
                    };
                    let peer_fut = async {
                        tokio::time::sleep(Duration::from_millis(20)).await;
                        let rows = exec_text_async(s_peer, "SELECT 1")
                            .await
                            .map_err(|e| format!("{label} peer SELECT 1 failed: {e}"))?;
                        let finished_while_sleeping =
                            !sleep_done.load(std::sync::atomic::Ordering::SeqCst);
                        killer.send_kill_signal(QueryInterrupted);
                        Ok::<_, String>((finished_while_sleeping, rows))
                    };
                    let (sleep_res, peer_res) =
                        tokio::time::timeout(Duration::from_secs(5), async {
                            tokio::join!(sleep_fut, peer_fut)
                        })
                        .await
                        .map_err(|_| {
                            format!(
                                "{label}: 1-worker runtime stalled > 5s during `{long_sleep_sql}`"
                            )
                        })?;
                    killer.reset();
                    // Killed SLEEP either returns an interrupted row (e.g. SLEEP -> 1) or
                    // QueryInterrupted (1317) from executor Next(); both are valid on KILL.
                    if let Err(err) = sleep_res
                        && !err.to_string().contains("Query execution was interrupted")
                    {
                        return Err(format!(
                            "{label} ({long_sleep_sql}) unexpected error on KILL: {err}"
                        ));
                    }
                    let (finished_while_sleeping, peer_rows) = peer_res?;
                    if peer_rows != vec![vec!["1".to_owned()]] {
                        return Err(format!("{label}: unexpected peer rows {peer_rows:?}"));
                    }
                    if !finished_while_sleeping {
                        return Err(format!(
                            "{label}: peer SELECT 1 did not finish while `{long_sleep_sql}` was active on 1-worker runtime"
                        ));
                    }
                    Ok(())
                }

                // 1. Top-level SELECT SLEEP (pure-async timer fast path).
                check_non_blocking(
                    &mut s_sleep,
                    &mut s_peer,
                    &killer,
                    "top-level SELECT SLEEP",
                    "SELECT SLEEP(0.02)",
                    "SELECT SLEEP(30)",
                    vec![vec!["0"]],
                )
                .await?;

                // 2. KILL QUERY on SELECT SLEEP(30) wakes promptly via KillCancel and returns 1.
                let kill_sleep_done = Arc::new(std::sync::atomic::AtomicBool::new(false));
                let kill_sleep_done_w = Arc::clone(&kill_sleep_done);
                let kill_fut = async {
                    let res = exec_text_async(&mut s_sleep, "SELECT SLEEP(30)").await;
                    kill_sleep_done_w.store(true, std::sync::atomic::Ordering::SeqCst);
                    res
                };
                let trigger_fut = async {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                    let peer_rows = exec_text_async(&mut s_peer, "SELECT 1")
                        .await
                        .map_err(|e| format!("kill peer SELECT 1 failed: {e}"))?;
                    let peer_ran_while_sleeping =
                        !kill_sleep_done.load(std::sync::atomic::Ordering::SeqCst);
                    killer.send_kill_signal(QueryInterrupted);
                    Ok::<_, String>((peer_ran_while_sleeping, peer_rows))
                };
                let (kill_res, trig_res) =
                    tokio::time::timeout(Duration::from_secs(5), async {
                        tokio::join!(kill_fut, trigger_fut)
                    })
                    .await
                    .map_err(|_| "killed SELECT SLEEP(30) did not wake within 5s".to_owned())?;
                killer.reset();
                let kill_rows =
                    kill_res.map_err(|e| format!("killed SELECT SLEEP(30) failed: {e}"))?;
                let (peer_ran_while_sleeping, peer_rows) = trig_res?;
                if peer_rows != vec![vec!["1".to_owned()]] {
                    return Err(format!("kill peer rows mismatch: {peer_rows:?}"));
                }
                if !peer_ran_while_sleeping {
                    return Err(
                        "kill peer SELECT 1 did not finish while SELECT SLEEP(30) was active"
                            .to_owned(),
                    );
                }
                if kill_rows != vec![vec!["1".to_owned()]] {
                    return Err(format!(
                        "killed SELECT SLEEP(30) expected [[1]], got {kill_rows:?}"
                    ));
                }

                // 3. Nested SLEEP in ProjectionExec (`SELECT 1 + SLEEP(...)`).
                check_non_blocking(
                    &mut s_sleep,
                    &mut s_peer,
                    &killer,
                    "nested SELECT 1 + SLEEP",
                    "SELECT 1 + SLEEP(0.02)",
                    "SELECT 1 + SLEEP(30)",
                    vec![vec!["1"]],
                )
                .await?;

                // 4. SLEEP inside SelectionExec (`WHERE id = 1 AND SLEEP(...) = 0`).
                check_non_blocking(
                    &mut s_sleep,
                    &mut s_peer,
                    &killer,
                    "SelectionExec WHERE SLEEP",
                    "SELECT id FROM sbtest1 WHERE id = 1 AND SLEEP(0.02) = 0",
                    "SELECT id FROM sbtest1 WHERE id = 1 AND SLEEP(30) = 0",
                    vec![vec!["1"]],
                )
                .await?;

                // 5. SET @a = SLEEP(...) in SetExecutor.
                check_non_blocking(
                    &mut s_sleep,
                    &mut s_peer,
                    &killer,
                    "SetExecutor SET @a = SLEEP",
                    "SET @a = SLEEP(0.02)",
                    "SET @a = SLEEP(30)",
                    vec![],
                )
                .await?;
                exec_text_async(&mut s_sleep, "SET @a = SLEEP(0.02)")
                    .await
                    .map_err(|e| format!("SET @a = SLEEP(0.02) failed: {e}"))?;
                let var_rows = exec_text_async(&mut s_sleep, "SELECT @a")
                    .await
                    .map_err(|e| format!("SELECT @a failed: {e}"))?;
                if var_rows != vec![vec!["0".to_owned()]] {
                    return Err(format!("expected @a = 0, got {var_rows:?}"));
                }

                // 6. Edge cases: SLEEP(0), multi-row table, non-vectorizable projection
                //    (`SELECT (@v := 1), SLEEP(0.05)`), and invalid args (`-1`, `NULL`, `1e308`).
                for (sql, expected) in [
                    ("SELECT SLEEP(0)", vec![vec!["0"]]),
                    (
                        "SELECT SLEEP(0.05) FROM sbtest1 WHERE id <= 2",
                        vec![vec!["0"], vec!["0"]],
                    ),
                    ("SELECT (@v := 1), SLEEP(0.05)", vec![vec!["1", "0"]]),
                ] {
                    let rows = exec_text_async(&mut s_sleep, sql)
                        .await
                        .map_err(|e| format!("edge case `{sql}` failed: {e}"))?;
                    let exp: Vec<Vec<String>> = expected
                        .into_iter()
                        .map(|r| r.into_iter().map(str::to_owned).collect())
                        .collect();
                    if rows != exp {
                        return Err(format!("edge case `{sql}` expected {exp:?}, got {rows:?}"));
                    }
                }
                for bad_sql in ["SELECT SLEEP(-1)", "SELECT SLEEP(NULL)", "SELECT SLEEP(1e308)"] {
                    let err = exec_text_async(&mut s_sleep, bad_sql)
                        .await
                        .expect_err(&format!("{bad_sql} must return Incorrect arguments"));
                    if !err.to_string().contains("Incorrect arguments to sleep") {
                        return Err(format!("unexpected {bad_sql} error: {err}"));
                    }
                }

                // 7. Client disconnect probe (`SqlKiller.is_connection_alive` returning false)
                //    must terminate top-level `SELECT SLEEP(10)` via the 10ms liveness poll on
                //    both `no-steal` and `steal` without blocking peer queries (#1279 review).
                let alive = Arc::new(std::sync::atomic::AtomicBool::new(true));
                let alive_probe = Arc::clone(&alive);
                killer.set_connection_alive_probe(Some(Arc::new(Box::new(
                    move || alive_probe.load(std::sync::atomic::Ordering::SeqCst),
                )
                    as tidb_memory::sqlkiller::AliveFn)));
                let disc_sleep_done = Arc::new(std::sync::atomic::AtomicBool::new(false));
                let disc_sleep_done_w = Arc::clone(&disc_sleep_done);
                let disc_sleep_fut = async {
                    let res = exec_text_async(&mut s_sleep, "SELECT SLEEP(10)").await;
                    disc_sleep_done_w.store(true, std::sync::atomic::Ordering::SeqCst);
                    res
                };
                let disc_trigger_fut = async {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                    let peer_rows = exec_text_async(&mut s_peer, "SELECT 1")
                        .await
                        .map_err(|e| format!("disconnect peer SELECT 1 failed: {e}"))?;
                    let peer_ran_while_sleeping =
                        !disc_sleep_done.load(std::sync::atomic::Ordering::SeqCst);
                    alive.store(false, std::sync::atomic::Ordering::SeqCst);
                    Ok::<_, String>((peer_ran_while_sleeping, peer_rows))
                };
                let (disc_res, disc_trig_res) =
                    tokio::time::timeout(Duration::from_secs(5), async {
                        tokio::join!(disc_sleep_fut, disc_trigger_fut)
                    })
                    .await
                    .map_err(|_| {
                        "disconnected SELECT SLEEP(10) did not terminate within 5s".to_owned()
                    })?;
                killer.set_connection_alive_probe(None);
                let disc_rows =
                    disc_res.map_err(|e| format!("disconnected SELECT SLEEP(10) failed: {e}"))?;
                let (disc_peer_ran_while_sleeping, _) = disc_trig_res?;
                if !disc_peer_ran_while_sleeping {
                    return Err(
                        "disconnect peer SELECT 1 did not finish while SELECT SLEEP(10) was active"
                            .to_owned(),
                    );
                }
                if disc_rows != vec![vec!["1".to_owned()]] {
                    return Err(format!(
                        "disconnected SELECT SLEEP(10) expected [[1]], got {disc_rows:?}"
                    ));
                }

                Ok(())
            }
            .await;
            let _ = done_tx.send(res);
        });

        let outcome = done_rx
            .recv_timeout(Duration::from_secs(10))
            .unwrap_or_else(|e| panic!("topology={topology:?}: timed out waiting on test: {e}"));
        drop(rt);
        if let Err(msg) = outcome {
            panic!("topology={topology:?}: {msg}");
        }
    }
}

#[test]
fn csd6_cluster_and_tidb_servers_info_uncorrelated_subqueries() {
    use std::time::Duration;
    use tidb_kv::diag::{
        DiagHttpResponse, DiagLockWaitEntry, DiagLogStream, DiagPdMembers, DiagRegionInfo,
        DiagResourceGroup, DiagSearchLogRequest, DiagServerInfoItem, DiagStorage, DiagStoreMeta,
    };
    use tidb_kv::kv::{Client, KvFuture, Snapshot, Storage, Transaction, TxnOption};
    use tidb_kv::version::Version;

    struct MockDiagStore {
        inner: Arc<MockStore>,
    }
    impl DiagStorage for MockDiagStore {
        fn get_all_stores<'a>(&'a self, _: bool) -> KvFuture<'a, Vec<DiagStoreMeta>> {
            Box::pin(async {
                Ok(vec![DiagStoreMeta {
                    id: 1,
                    address: "10.0.0.3:20160".into(),
                    status_address: "10.0.0.3:20180".into(),
                    version: "v8.5.8".into(),
                    git_hash: "tikv-hash".into(),
                    start_timestamp: 1_700_000_000,
                    state: 0,
                    ..DiagStoreMeta::default()
                }])
            })
        }
        fn get_cached_tikv_stores<'a>(&'a self) -> KvFuture<'a, Vec<DiagStoreMeta>> {
            Box::pin(async { Ok(Vec::new()) })
        }
        fn get_store<'a>(&'a self, _: u64) -> KvFuture<'a, DiagStoreMeta> {
            Box::pin(async { Err(tidb_base::errors::new("unused")) })
        }
        fn get_region_by_id<'a>(&'a self, _: u64) -> KvFuture<'a, Option<DiagRegionInfo>> {
            Box::pin(async { Ok(None) })
        }
        fn get_members<'a>(&'a self) -> KvFuture<'a, DiagPdMembers> {
            Box::pin(async { Ok(DiagPdMembers::default()) })
        }
        fn pd_http_urls<'a>(&'a self) -> KvFuture<'a, Vec<String>> {
            Box::pin(async { Ok(vec!["http://10.0.0.2:2379".into()]) })
        }
        fn pd_http_get<'a>(
            &'a self,
            _: &'a str,
            _: &'a [(&'a str, &'a str)],
            _: Option<&'a [u8]>,
            _: Duration,
        ) -> KvFuture<'a, DiagHttpResponse> {
            Box::pin(async {
                Ok(DiagHttpResponse {
                    status: 404,
                    body: b"not found".to_vec(),
                })
            })
        }
        fn http_get_node<'a>(
            &'a self,
            _addr: &'a str,
            path: &'a str,
            _: &'a [(&'a str, &'a str)],
            _: Option<&'a [u8]>,
            _: Duration,
        ) -> KvFuture<'a, DiagHttpResponse> {
            let resp = match path {
                "/pd/api/v1/status" => DiagHttpResponse {
                    status: 200,
                    body:
                        br#"{"version":"v8.5.8","git_hash":"pd-hash","start_timestamp":1700000000}"#
                            .to_vec(),
                },
                "/pd/api/v1/config" => DiagHttpResponse {
                    status: 200,
                    body: br#"{"log":{"level":"info"},"name":"pd1"}"#.to_vec(),
                },
                _ => DiagHttpResponse {
                    status: 404,
                    body: b"not found".to_vec(),
                },
            };
            Box::pin(async move { Ok(resp) })
        }
        fn list_resource_groups<'a>(&'a self) -> KvFuture<'a, Vec<DiagResourceGroup>> {
            Box::pin(async { Ok(Vec::new()) })
        }
        fn get_lock_wait_info<'a>(
            &'a self,
            _: &'a str,
            _: Duration,
        ) -> KvFuture<'a, Vec<DiagLockWaitEntry>> {
            Box::pin(async { Ok(Vec::new()) })
        }
        fn get_ti_flash_system_table<'a>(
            &'a self,
            _: &'a str,
            _: &'a str,
            _: Duration,
        ) -> KvFuture<'a, Vec<u8>> {
            Box::pin(async { Ok(Vec::new()) })
        }
        fn fetch_server_info<'a>(
            &'a self,
            _: &'a str,
            _: i32,
            _: Duration,
        ) -> KvFuture<'a, Vec<DiagServerInfoItem>> {
            Box::pin(async { Ok(Vec::new()) })
        }
        fn search_log<'a>(
            &'a self,
            _: &'a str,
            _: DiagSearchLogRequest,
        ) -> KvFuture<'a, DiagLogStream> {
            Box::pin(async { Err(tidb_base::errors::new("unused")) })
        }
    }
    impl Storage for MockDiagStore {
        fn begin<'a>(&'a self, opts: &'a [TxnOption]) -> KvFuture<'a, Box<dyn Transaction>> {
            self.inner.begin(opts)
        }
        fn get_snapshot(&self, ver: Version) -> Arc<dyn Snapshot> {
            self.inner.get_snapshot(ver)
        }
        fn get_client(&self) -> Arc<dyn Client> {
            self.inner.get_client()
        }
        fn uuid(&self) -> String {
            self.inner.uuid()
        }
        fn name(&self) -> String {
            self.inner.name()
        }
        fn describe(&self) -> String {
            self.inner.describe()
        }
        fn current_version<'a>(&'a self, txn_scope: &'a str) -> KvFuture<'a, Version> {
            self.inner.current_version(txn_scope)
        }
        fn get_min_safe_ts(&self, txn_scope: &str) -> u64 {
            self.inner.get_min_safe_ts(txn_scope)
        }
        fn close(&self) -> Result<(), Error> {
            self.inner.close()
        }
        fn diag_storage(&self) -> Option<&dyn DiagStorage> {
            Some(self)
        }
    }

    let rt = multi_thread_runtime();
    let _enter = rt.enter();
    let inner = MockStore::new(10);
    let diag_store: Arc<dyn Storage> = Arc::new(MockDiagStore {
        inner: Arc::clone(&inner),
    });
    let mut s = Session::with_store(
        Dialect::MySQL,
        Box::new(Defaults),
        diag_store,
        inner as Arc<dyn Oracle>,
    );
    s.core.sctx.set_connection_id(1);
    s.set_domain_info_schema(sysbench_info_schema());
    s.vars_mut().current_db = "test".to_owned();

    // 1. CLUSTER_INFO in scalar subquery & EXISTS (previously failed with 1105 "storage is not an etcd backend").
    let (_, rows) = run_text(
        &mut s,
        "SELECT (SELECT COUNT(*) FROM INFORMATION_SCHEMA.CLUSTER_INFO)",
    )
    .unwrap();
    assert_eq!(rows, vec![vec!["3"]]);

    let (_, rows) = run_text(
        &mut s,
        "SELECT 1 FROM DUAL WHERE EXISTS (SELECT 1 FROM INFORMATION_SCHEMA.CLUSTER_INFO)",
    )
    .unwrap();
    assert_eq!(rows, vec![vec!["1"]]);

    // 2. CLUSTER_CONFIG in scalar subquery.
    let (_, rows) = run_text(
        &mut s,
        "SELECT (SELECT COUNT(*) FROM INFORMATION_SCHEMA.CLUSTER_CONFIG WHERE TYPE='pd')",
    )
    .unwrap();
    assert_eq!(rows, vec![vec!["2"]]);

    // 3. TIDB_SERVERS_INFO in scalar subquery (previously returned 0 because SubquerySessionCtx didn't forward fetch_all_server_info).
    let (_, rows) = run_text(
        &mut s,
        "SELECT (SELECT COUNT(*) FROM INFORMATION_SCHEMA.TIDB_SERVERS_INFO)",
    )
    .unwrap();
    assert_eq!(rows, vec![vec!["1"]]);
}

/// D12.12 Slice 5a (`TryDetach` + `staticrecordset` + `cursor::Tracker`):
/// - Detachable `TableReader` query in autocommit mode detaches into a session-independent
///   `CursorRecordSet`, registers its `StartTS` on `Session::get_cursor_tracker()` and
///   `ProcessInfo.cursor_tracker`, allows an interleaved query on the same session, streams
///   exact rows lazily, and deregisters on `close()`.
/// - Non-autocommit (`BEGIN`) and non-detachable (`SELECT 1`) queries return `NotDetached`
///   and leave the original `ExecStmtResult` usable.
#[test]
fn try_detach_lazy_cursor_and_process_info_start_ts() {
    use tidb_base::mysql::ServerStatusCursorExists;

    let rt = multi_thread_runtime();
    let _enter = rt.enter();
    let (_store, mut s) = sysbench_cached_session();
    s.core.sctx.set_connection_id(77);

    let parse_one = |sql: &str| {
        tidb_parser::parse(sql, &tidb_parser::ParseOptions::default())
            .unwrap()
            .stmts
            .remove(0)
    };

    // 1. Detachable TableReader query in autocommit mode.
    s.vars_mut().set_status_flag(ServerStatusCursorExists, true);
    let stmt = parse_one("SELECT id, k FROM sbtest1");
    let mut rs = block_on(s.execute_stmt(stmt, "SELECT id, k FROM sbtest1"))
        .unwrap()
        .expect("SELECT must return a record set");
    let expected_start_ts = s.vars().state.txn_ctx.start_ts;
    assert_ne!(expected_start_ts, 0);

    let mut crs = match block_on(rs.try_detach(&mut s)).unwrap() {
        crate::TryDetachOutcome::Detached(crs) => crs,
        other => panic!(
            "expected Detached for TableReader autocommit query, got {}",
            match other {
                crate::TryDetachOutcome::NotDetached => "NotDetached",
                crate::TryDetachOutcome::DetachedFinishFailed(_) => "DetachedFinishFailed",
                crate::TryDetachOutcome::Detached(_) => unreachable!(),
            }
        ),
    };
    assert_eq!(crs.fields().len(), 2);

    // Tracker & ProcessInfo both expose the detached cursor's StartTS.
    let mut tracked_ts = Vec::new();
    s.get_cursor_tracker().range_cursor(&mut |h| {
        tracked_ts.push(h.get_state().start_ts);
        true
    });
    assert_eq!(tracked_ts, vec![expected_start_ts]);

    s.core.set_process_info(
        "SELECT id, k FROM sbtest1",
        std::time::SystemTime::now(),
        tidb_base::mysql::ComStmtExecute,
        0,
    );
    let pi = s.show_process().expect("ProcessInfo must exist");
    let mut pi_ts = Vec::new();
    pi.cursor_tracker
        .as_ref()
        .expect("ProcessInfo.cursor_tracker must be populated")
        .range_cursor(&mut |h| {
            pi_ts.push(h.get_state().start_ts);
            true
        });
    assert_eq!(pi_ts, vec![expected_start_ts]);

    // Interleaved query on the SAME session succeeds while detached cursor is open.
    s.vars_mut()
        .set_status_flag(ServerStatusCursorExists, false);
    let (_, cnt_rows) = run_text(&mut s, "SELECT COUNT(*) FROM sbtest1").unwrap();
    assert_eq!(cnt_rows, vec![vec!["100"]]);

    // Read all rows from the detached cursor lazily.
    let mut chk = crs.new_chunk(None).unwrap();
    let mut got = Vec::new();
    loop {
        block_on(crs.next(&mut chk)).unwrap();
        if chk.num_rows() == 0 {
            break;
        }
        for i in 0..chk.num_rows() {
            let row = chk.get_row(i);
            got.push((row.get_int64(0), row.get_int64(1)));
        }
    }
    got.sort_unstable();
    assert_eq!(got.len(), 100);
    assert_eq!(got[0].0, 1);
    assert_eq!(got[99].0, 100);

    // Closing detached cursor removes it from CursorTracker.
    block_on(crs.close()).unwrap();
    let mut remaining = Vec::new();
    s.get_cursor_tracker().range_cursor(&mut |h| {
        remaining.push(h.id());
        true
    });
    assert!(remaining.is_empty());

    // 2. Non-autocommit (inside BEGIN) returns NotDetached and keeps original ExecStmtResult usable.
    assert!(
        block_on(s.execute_stmt(parse_one("BEGIN"), "BEGIN"))
            .unwrap()
            .is_none()
    );
    s.vars_mut().set_status_flag(ServerStatusCursorExists, true);
    let stmt2 = parse_one("SELECT id FROM sbtest1");
    let mut rs2 = block_on(s.execute_stmt(stmt2, "SELECT id FROM sbtest1"))
        .unwrap()
        .unwrap();
    assert!(matches!(
        block_on(rs2.try_detach(&mut s)).unwrap(),
        crate::TryDetachOutcome::NotDetached
    ));
    let mut chk2 = rs2.new_chunk().unwrap();
    let mut total2 = 0usize;
    loop {
        block_on(rs2.next(&mut s, &mut chk2)).unwrap();
        if chk2.num_rows() == 0 {
            break;
        }
        total2 += chk2.num_rows();
    }
    assert_eq!(total2, 100);
    block_on(rs2.close(&mut s)).unwrap();
    s.vars_mut()
        .set_status_flag(ServerStatusCursorExists, false);
    assert!(
        block_on(s.execute_stmt(parse_one("COMMIT"), "COMMIT"))
            .unwrap()
            .is_none()
    );

    // 3. Non-detachable executor (SELECT 1 -> ProjectionExec(TableDualExec)) returns NotDetached
    //    because TableDualExec is not detachable, and stays usable.
    s.vars_mut().set_status_flag(ServerStatusCursorExists, true);
    let stmt3 = parse_one("SELECT 1");
    let mut rs3 = block_on(s.execute_stmt(stmt3, "SELECT 1"))
        .unwrap()
        .unwrap();
    assert!(matches!(
        block_on(rs3.try_detach(&mut s)).unwrap(),
        crate::TryDetachOutcome::NotDetached
    ));
    let mut chk3 = rs3.new_chunk().unwrap();
    block_on(rs3.next(&mut s, &mut chk3)).unwrap();
    assert_eq!(chk3.num_rows(), 1);
    assert_eq!(chk3.get_row(0).get_int64(0), 1);
    block_on(rs3.close(&mut s)).unwrap();

    // 4. D12.2: ProjectionExec + SelectionExec over TableReaderExecutor detaches cleanly and
    //    stays isolated across subsequent statements on the same session.
    s.vars_mut().set_status_flag(ServerStatusCursorExists, true);
    let stmt4 = parse_one("SELECT id + 1 FROM sbtest1 WHERE id > 50");
    let mut rs4 = block_on(s.execute_stmt(stmt4, "SELECT id + 1 FROM sbtest1 WHERE id > 50"))
        .unwrap()
        .unwrap();
    let mut crs4 = match block_on(rs4.try_detach(&mut s)).unwrap() {
        crate::TryDetachOutcome::Detached(crs) => crs,
        crate::TryDetachOutcome::NotDetached => {
            panic!("expected Detached for Projection/Selection over TableReader, got NotDetached")
        }
        crate::TryDetachOutcome::DetachedFinishFailed(err) => {
            panic!("expected Detached, got DetachedFinishFailed({err:?})")
        }
    };
    s.vars_mut()
        .set_status_flag(ServerStatusCursorExists, false);
    // Run an unrelated query on the same session before reading the detached cursor.
    let mut rs_mid = block_on(s.execute_stmt(parse_one("SELECT 42"), "SELECT 42"))
        .unwrap()
        .unwrap();
    let mut chk_mid = rs_mid.new_chunk().unwrap();
    block_on(rs_mid.next(&mut s, &mut chk_mid)).unwrap();
    assert_eq!(chk_mid.get_row(0).get_int64(0), 42);
    block_on(rs_mid.close(&mut s)).unwrap();

    let mut got4 = Vec::new();
    let mut chk4 = crs4.new_chunk(None).unwrap();
    loop {
        block_on(crs4.next(&mut chk4)).unwrap();
        if chk4.num_rows() == 0 {
            break;
        }
        for i in 0..chk4.num_rows() {
            got4.push(chk4.get_row(i).get_int64(0));
        }
    }
    got4.sort_unstable();
    assert_eq!(got4, (52..=101).collect::<Vec<i64>>());
    block_on(crs4.close()).unwrap();

    // 5. D12.2: ProjectionExec / SelectionExec requiring optional eval props (user-var assignment
    //    referencing a column, so not constant-folded) must refuse TryDetach and leave the
    //    original ExecStmtResult usable.
    for sql in [
        "SELECT id, (@d122 := id) FROM sbtest1",
        "SELECT id FROM sbtest1 WHERE (@d122 := id) > 0",
    ] {
        s.vars_mut().set_status_flag(ServerStatusCursorExists, true);
        let mut rs_opt = block_on(s.execute_stmt(parse_one(sql), sql))
            .unwrap()
            .unwrap();
        assert!(
            matches!(
                block_on(rs_opt.try_detach(&mut s)).unwrap(),
                crate::TryDetachOutcome::NotDetached
            ),
            "`{sql}` with runtime optional eval prop must not detach"
        );
        let mut chk_opt = rs_opt.new_chunk().unwrap();
        let mut total_opt = 0usize;
        loop {
            block_on(rs_opt.next(&mut s, &mut chk_opt)).unwrap();
            if chk_opt.num_rows() == 0 {
                break;
            }
            total_opt += chk_opt.num_rows();
        }
        assert_eq!(total_opt, 100, "`{sql}` must still return all 100 rows");
        block_on(rs_opt.close(&mut s)).unwrap();
        s.vars_mut()
            .set_status_flag(ServerStatusCursorExists, false);
    }
}

/// D12.12 Slice 4 (`ADMIN-SHOW`): end-to-end verification of `ADMIN SHOW DDL`,
/// `ADMIN SHOW DDL JOBS [N] [WHERE ...]`, `ADMIN SHOW DDL JOB QUERIES <ids|LIMIT ...>`,
/// `ADMIN SHOW BDR ROLE`, Go `TestIssue42298` huge-LIMIT safety, and `SuperPriv` enforcement.
#[test]
fn admin_show_ddl_jobs_queries_bdr_end_to_end() {
    use tidb_base::mysql::{SuperPriv, TypeBlob, TypeTiny};
    use tidb_model::{ColumnInfo, DBInfo, StatePublic, TableInfo};
    use tidb_parser::auth::UserIdentity;
    use tidb_parser::model::CIStr;
    use tidb_privilege::{Handle, MySQLPrivilege, UserPrivileges, UserRecord};
    use tidb_tablecodec as tc;
    use tidb_types::datum::{new_bytes_datum, new_int_datum};
    use tidb_types::field_type::new_field_type;

    let rt = multi_thread_runtime();
    let _enter = rt.enter();

    let ddl_tbl_id = 55i64;
    let job_meta_col = Arc::new(ColumnInfo {
        id: 3,
        name: CIStr::new("job_meta"),
        offset: 0,
        field_type: new_field_type(TypeBlob),
        state: StatePublic,
        ..ColumnInfo::default()
    });
    let reorg_col = Arc::new(ColumnInfo {
        id: 2,
        name: CIStr::new("reorg"),
        offset: 1,
        field_type: new_field_type(TypeTiny),
        state: StatePublic,
        ..ColumnInfo::default()
    });
    let ddl_tbl = Arc::new(TableInfo {
        id: ddl_tbl_id,
        dbid: 1,
        name: CIStr::new("tidb_ddl_job"),
        columns: Some(vec![job_meta_col, reorg_col]),
        state: StatePublic,
        ..TableInfo::default()
    });
    let mut mysql_db = DBInfo {
        id: 1,
        name: CIStr::new("mysql"),
        state: StatePublic,
        ..DBInfo::default()
    };
    mysql_db.deprecated.tables = Some(vec![ddl_tbl]);

    let is = rt.block_on(async {
        let mut b = tidb_infoschema::builder::new_builder(
            None,
            None,
            tidb_infoschema::infoschema_v2::new_data(),
        );
        b.init_with_db_infos(vec![mysql_db], Vec::new(), Vec::new(), 42)
            .await
            .unwrap();
        Arc::new(b.build(42).await)
    });

    let store = MockStore::new(100);
    let put_running = |id: i64, reorg: i64, tbl: &str, query: &str| {
        let payload = format!(
            r#"{{"id":{id},"type":3,"schema_name":"test","table_name":"{tbl}","state":2,"schema_state":1,"start_ts":{},"query":"{query}"}}"#,
            (1_700_000_100_000u64 + id as u64 * 1000) << 18
        );
        let rk = tc::encode_row_key_with_handle(
            ddl_tbl_id,
            &tidb_kv::key::Handle::Int(tidb_kv::key::IntHandle(id)),
        );
        let val = tc::encode_row(
            None,
            &[new_bytes_datum(payload.into_bytes()), new_int_datum(reorg)],
            &[3, 2],
            None,
            None,
        )
        .unwrap();
        store.rows.lock().insert(rk.0, val);
    };
    // Two non-reorg running jobs (301, 302) and one reorg running job (303).
    // ADMIN SHOW DDL must pick min job_id per queue: 301 (general) + 303 (reorg).
    put_running(302, 0, "t_gen_2", "CREATE TABLE t_gen_2 (a INT)");
    put_running(301, 0, "t_gen_1", "CREATE TABLE t_gen_1 (a INT)");
    put_running(303, 1, "t_reorg", "ALTER TABLE t_reorg ADD INDEX idx(a)");

    let encoder = tidb_infoschema::structure::new_structure(
        store.get_snapshot(tidb_kv::version::Version { ver: 100 }),
        b"m",
    );
    store.rows.lock().insert(
        encoder.encode_string_data_key(b"SchemaVersionKey"),
        b"42".to_vec(),
    );
    let diff_key = tidb_infoschema::meta::new_reader(
        store.get_snapshot(tidb_kv::version::Version { ver: 100 }),
    )
    .encode_schema_diff_key(42);
    store
        .rows
        .lock()
        .insert(diff_key, b"{\"version\":42,\"type\":3}".to_vec());
    for (id, tbl, query) in [
        (101i64, "t_hist_1", "CREATE TABLE t_hist_1 (a INT)"),
        (102, "t_hist_2", "CREATE TABLE t_hist_2 (a INT)"),
        (103, "t_hist_3", "CREATE TABLE t_hist_3 (a INT)"),
    ] {
        let payload = format!(
            r#"{{"id":{id},"type":3,"schema_name":"test","table_name":"{tbl}","state":5,"schema_state":5,"start_ts":{},"query":"{query}"}}"#,
            (1_700_000_000_000u64 + id as u64 * 1000) << 18
        );
        let k = encoder.encode_hash_data_key(b"DDLJobHistory", &(id as u64).to_be_bytes());
        store.rows.lock().insert(k, payload.into_bytes());
    }

    let mut s = session(&store);
    s.set_domain_info_schema(Arc::clone(&is));
    s.vars_mut().current_db = "test".to_owned();

    // 1. ADMIN SHOW DDL (6 cols, picks min non-reorg 301 + min reorg 303).
    let (cols, rows) = run_text(&mut s, "ADMIN SHOW DDL").unwrap();
    let col_names: Vec<&str> = cols.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(
        col_names,
        vec![
            "SCHEMA_VER",
            "OWNER_ID",
            "OWNER_ADDRESS",
            "RUNNING_JOBS",
            "SELF_ID",
            "QUERY"
        ]
    );
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0][0], "42");
    assert!(
        rows[0][3].contains("ID:301,") && rows[0][3].contains("ID:303,"),
        "expected running jobs 301 and 303, got {:?}",
        rows[0][3]
    );
    assert!(
        !rows[0][3].contains("ID:302,"),
        "general queue should pick min job_id 301 only, got {:?}",
        rows[0][3]
    );
    assert_eq!(
        rows[0][5],
        "CREATE TABLE t_gen_1 (a INT)\nALTER TABLE t_reorg ADD INDEX idx(a)"
    );

    // 2. ADMIN SHOW DDL JOBS [N] [WHERE ...] (13 cols).
    let (cols, rows) = run_text(&mut s, "ADMIN SHOW DDL JOBS").unwrap();
    assert_eq!(cols.len(), 13);
    let ids: Vec<&str> = rows.iter().map(|r| r[0].as_str()).collect();
    // 3 running jobs (301, 302, 303 asc) followed by 3 history jobs (103, 102, 101 desc).
    assert_eq!(ids, vec!["301", "302", "303", "103", "102", "101"]);

    let (_, rows) = run_text(&mut s, "ADMIN SHOW DDL JOBS 1").unwrap();
    let ids: Vec<&str> = rows.iter().map(|r| r[0].as_str()).collect();
    // All 3 running jobs + top 1 history job.
    assert_eq!(ids, vec!["301", "302", "303", "103"]);

    let (_, rows) = run_text(
        &mut s,
        "ADMIN SHOW DDL JOBS WHERE JOB_ID = 301 OR JOB_ID = 102",
    )
    .unwrap();
    let ids: Vec<&str> = rows.iter().map(|r| r[0].as_str()).collect();
    assert_eq!(ids, vec!["301", "102"]);

    // 3. ADMIN SHOW DDL JOB QUERIES <ids> (including Go v8.5.8 len(jobIDs) >= len(jobs) early-return parity, #1331).
    let (cols, rows) = run_text(&mut s, "ADMIN SHOW DDL JOB QUERIES 102, 301").unwrap();
    assert_eq!(cols.len(), 1);
    assert_eq!(cols[0].name, "QUERY");
    assert_eq!(
        rows,
        vec![
            vec!["CREATE TABLE t_hist_2 (a INT)"],
            vec!["CREATE TABLE t_gen_1 (a INT)"],
        ]
    );
    let (_, all_rows) = run_text(
        &mut s,
        "ADMIN SHOW DDL JOB QUERIES 301, 302, 303, 103, 102, 101",
    )
    .unwrap();
    assert!(
        all_rows.is_empty(),
        "Go v8.5.8 returns 0 rows when len(jobIDs) >= len(jobs) (#1331)"
    );

    // 4. ADMIN SHOW DDL JOB QUERIES LIMIT ... (including Go TestIssue42298 huge LIMIT/OFFSET).
    let (cols, rows) = run_text(&mut s, "ADMIN SHOW DDL JOB QUERIES LIMIT 2").unwrap();
    assert_eq!(cols.len(), 2);
    assert_eq!(cols[0].name, "JOB_ID");
    assert_eq!(cols[1].name, "QUERY");
    assert_eq!(
        rows,
        vec![
            vec!["301", "CREATE TABLE t_gen_1 (a INT)"],
            vec!["302", "CREATE TABLE t_gen_2 (a INT)"],
        ]
    );
    let (_, rows) = run_text(&mut s, "ADMIN SHOW DDL JOB QUERIES LIMIT 3, 2").unwrap();
    assert_eq!(
        rows,
        vec![
            vec!["103", "CREATE TABLE t_hist_3 (a INT)"],
            vec!["102", "CREATE TABLE t_hist_2 (a INT)"],
        ]
    );
    let (_, rows) = run_text(&mut s, "ADMIN SHOW DDL JOB QUERIES LIMIT 2 OFFSET 4").unwrap();
    assert_eq!(
        rows,
        vec![
            vec!["102", "CREATE TABLE t_hist_2 (a INT)"],
            vec!["101", "CREATE TABLE t_hist_1 (a INT)"],
        ]
    );
    let (_, rows) = run_text(&mut s, "ADMIN SHOW DDL JOB QUERIES LIMIT 268430000").unwrap();
    assert_eq!(rows.len(), 6);
    let (_, rows) = run_text(
        &mut s,
        "ADMIN SHOW DDL JOB QUERIES LIMIT 999 OFFSET 268430000",
    )
    .unwrap();
    assert!(rows.is_empty());

    // 5. ADMIN SHOW BDR ROLE (empty, then "primary").
    let (cols, rows) = run_text(&mut s, "ADMIN SHOW BDR ROLE").unwrap();
    assert_eq!(cols.len(), 1);
    assert_eq!(cols[0].name, "BDR_ROLE");
    assert_eq!(rows, vec![vec![""]]);

    let bdr_key = encoder.encode_string_data_key(b"BDRRole");
    store.rows.lock().insert(bdr_key, b"primary".to_vec());
    let (_, rows) = run_text(&mut s, "ADMIN SHOW BDR ROLE").unwrap();
    assert_eq!(rows, vec![vec!["primary"]]);

    // 6. SuperPriv enforcement: non-super user gets 8121 (`privilege check for 'Super' fail`), super user succeeds.
    let mut privs = MySQLPrivilege::new();
    privs.add_user(UserRecord::new(
        "%",
        "u_plain",
        tidb_base::mysql::PrivilegeType(0),
    ));
    privs.add_user(UserRecord::new("%", "u_super", SuperPriv));
    let handle = Arc::new(Handle::new(privs));

    s.core.sctx.vars.user = Some(UserIdentity {
        username: "u_plain".to_owned(),
        hostname: "%".to_owned(),
        ..Default::default()
    });
    s.set_privilege_manager(Some(Arc::new(UserPrivileges::new(
        "u_plain",
        "%",
        Arc::clone(&handle),
    ))));
    for sql in [
        "ADMIN SHOW DDL",
        "ADMIN SHOW DDL JOBS",
        "ADMIN SHOW DDL JOB QUERIES 301",
        "ADMIN SHOW DDL JOB QUERIES LIMIT 1",
        "ADMIN SHOW BDR ROLE",
    ] {
        let err = run_text(&mut s, sql).unwrap_err();
        assert_eq!(
            err.code(),
            8121,
            "expected 8121 privilege check for 'Super' fail for non-super `{sql}`, got {err}"
        );
    }

    s.core.sctx.vars.user = Some(UserIdentity {
        username: "u_super".to_owned(),
        hostname: "%".to_owned(),
        ..Default::default()
    });
    s.set_privilege_manager(Some(Arc::new(UserPrivileges::new(
        "u_super",
        "%",
        Arc::clone(&handle),
    ))));
    let (_, rows) = run_text(&mut s, "ADMIN SHOW BDR ROLE").unwrap();
    assert_eq!(rows, vec![vec!["primary"]]);
}

/// D12.12 Slice 3a (`SHOW6a`): end-to-end tests for session/status/diagnostic SHOW statements
/// (`SHOW [GLOBAL|SESSION] VARIABLES`, `STATUS`, `COUNT(*) WARNINGS|ERRORS`, `WARNINGS|ERRORS`,
/// `[FULL] PROCESSLIST`, `SESSION_STATES`, `TRIGGERS`, `PROCEDURE|FUNCTION STATUS`, `EVENTS`,
/// `PROFILES`, `PLUGINS`).
#[test]
fn show6a_session_status_diagnostic_end_to_end() {
    use std::collections::HashMap;
    use std::time::SystemTime;

    use tidb_parser::auth::UserIdentity;
    use tidb_sessionctx::session_mgr::{ProcessInfo, SessionManager};
    use tidb_sessionctx::sessionstates::SessionStates;

    struct TestSessionMgr {
        list: HashMap<u64, Arc<ProcessInfo>>,
    }
    impl SessionManager for TestSessionMgr {
        fn show_process_list(&self) -> HashMap<u64, Arc<ProcessInfo>> {
            self.list.clone()
        }
        fn get_process_info(&self, id: u64) -> Option<Arc<ProcessInfo>> {
            self.list.get(&id).cloned()
        }
        fn kill(
            &self,
            _connection_id: u64,
            _query: bool,
            _max_execution_time: bool,
            _runaway: bool,
        ) {
        }
        fn kill_all_connections(&self) {}
        fn server_id(&self) -> u64 {
            1
        }
    }

    fn col_names(cols: &[Col]) -> Vec<&str> {
        cols.iter().map(|c| c.name.as_str()).collect()
    }

    let rt = super::join_results::runtime();
    let _enter = rt.enter();
    // Production servers & Domain register `GetExternalTimestamp` at startup; unconditionally
    // install a stub under `EXTERNAL_TS_HOOK_LOCK` (and restore on drop) so `SHOW VARIABLES`
    // reads `tidb_external_ts` cleanly without racing `tidb_domain::new_domain` in sibling tests.
    let _ext_ts_guard = ExternalTsHookGuard::lock_and_install(Some(Arc::new(|| Ok(0))));
    let (_store, mut s) = sysbench_session();

    // 1. SHOW [GLOBAL|SESSION] VARIABLES (+ LIKE / WHERE) — every sysvar must succeed.
    let (cols, all_sess) = run_text(&mut s, "SHOW VARIABLES").unwrap();
    assert_eq!(col_names(&cols), ["Variable_name", "Value"]);
    assert!(all_sess.len() > 200, "got {}", all_sess.len());
    // Must be sorted ascending by Variable_name (PlanBuilder wraps in LogicalSort).
    assert!(all_sess.windows(2).all(|w| w[0][0] <= w[1][0]));

    let (_, all_glob) = run_text(&mut s, "SHOW GLOBAL VARIABLES").unwrap();
    assert!(all_glob.len() > 150, "got {}", all_glob.len());
    assert!(all_glob.len() <= all_sess.len());

    let (_, like_auto) = run_text(&mut s, "SHOW VARIABLES LIKE 'autocommit'").unwrap();
    assert_eq!(like_auto, texts(&[&["autocommit", "ON"]]));

    let (_, where_mode) = run_text(
        &mut s,
        "SHOW SESSION VARIABLES WHERE Variable_name = 'autocommit'",
    )
    .unwrap();
    assert_eq!(where_mode, texts(&[&["autocommit", "ON"]]));

    // 2. SHOW [GLOBAL|SESSION] STATUS.
    let (cols, st_rows) = run_text(&mut s, "SHOW STATUS").unwrap();
    assert_eq!(col_names(&cols), ["Variable_name", "Value"]);
    assert!(
        st_rows.iter().any(|r| r[0] == "Ssl_cipher"),
        "expected default SSL status vars: {st_rows:?}"
    );
    let (_, glob_st) = run_text(&mut s, "SHOW GLOBAL STATUS LIKE 'Ssl_%'").unwrap();
    assert!(glob_st.iter().any(|r| r[0] == "Ssl_version"), "{glob_st:?}");

    // 3. SHOW WARNINGS / ERRORS & SHOW COUNT(*) WARNINGS / ERRORS.
    let (_, _) = run_text(&mut s, "SELECT 1 / 0").unwrap();
    let (cols, cnt_w) = run_text(&mut s, "SHOW COUNT(*) WARNINGS").unwrap();
    assert_eq!(col_names(&cols), ["Count"]);
    assert_eq!(cnt_w, texts(&[&["1"]]));
    let (cols, cnt_e) = run_text(&mut s, "SHOW COUNT(*) ERRORS").unwrap();
    assert_eq!(col_names(&cols), ["Count"]);
    assert_eq!(cnt_e, texts(&[&["0"]]));
    let (cols, w_rows) = run_text(&mut s, "SHOW WARNINGS").unwrap();
    assert_eq!(col_names(&cols), ["Level", "Code", "Message"]);
    assert_eq!(w_rows.len(), 1);
    assert_eq!(w_rows[0][0], "Warning");
    assert_eq!(w_rows[0][1], "1365"); // Division by 0
    let (_, e_rows) = run_text(&mut s, "SHOW ERRORS").unwrap();
    assert!(e_rows.is_empty());

    // 4. SHOW [FULL] PROCESSLIST with filtering & 100-char Info truncation.
    let long_sql = format!("SELECT '{}'", "a".repeat(120));
    let mut pl = HashMap::new();
    pl.insert(
        10,
        Arc::new(ProcessInfo {
            id: 10,
            user: "alice".to_owned(),
            host: "127.0.0.1:40000".to_owned(),
            db: "test".to_owned(),
            command: tidb_base::mysql::ComQuery,
            time: SystemTime::now(),
            state: 0,
            info: long_sql.clone(),
            ..Default::default()
        }),
    );
    pl.insert(
        20,
        Arc::new(ProcessInfo {
            id: 20,
            user: "bob".to_owned(),
            host: "127.0.0.1:40001".to_owned(),
            db: String::new(),
            command: tidb_base::mysql::ComSleep,
            time: SystemTime::now(),
            state: 0,
            info: String::new(),
            ..Default::default()
        }),
    );
    s.set_session_manager(Some(Arc::new(TestSessionMgr { list: pl })));
    s.vars_mut().user = Some(UserIdentity {
        username: "alice".to_owned(),
        hostname: "%".to_owned(),
        ..Default::default()
    });
    let (cols, pl_rows) = run_text(&mut s, "SHOW PROCESSLIST").unwrap();
    assert_eq!(
        col_names(&cols),
        [
            "Id", "User", "Host", "db", "Command", "Time", "State", "Info"
        ]
    );
    // Without ProcessPriv, alice only sees her own thread (id=10), truncated to 100 chars.
    assert_eq!(pl_rows.len(), 1);
    assert_eq!(pl_rows[0][0], "10");
    assert_eq!(pl_rows[0][1], "alice");
    assert_eq!(pl_rows[0][3], "test");
    assert_eq!(pl_rows[0][7].chars().count(), 100);

    let (_, full_pl_rows) = run_text(&mut s, "SHOW FULL PROCESSLIST").unwrap();
    assert_eq!(full_pl_rows.len(), 1);
    assert_eq!(full_pl_rows[0][7], long_sql);

    // 5. SHOW SESSION_STATES (idle -> valid JSON + null token when user == None; in txn -> 8146).
    s.vars_mut().user = None;
    let exec_no_rows = |s: &mut Session, sql: &str| {
        assert!(block_on(s.execute_stmt(parse(sql), sql)).unwrap().is_none());
    };
    exec_no_rows(&mut s, "SET @show6a_v = 42");
    exec_no_rows(&mut s, "PREPARE show6a_ps FROM 'SELECT 1'");
    let (cols, ss_rows) = run_text(&mut s, "SHOW SESSION_STATES").unwrap();
    assert_eq!(col_names(&cols), ["Session_states", "Session_token"]);
    assert_eq!(ss_rows.len(), 1);
    assert_eq!(ss_rows[0][1], "null");
    let mut decoded = SessionStates::default();
    decoded.unmarshal_json(ss_rows[0][0].as_bytes()).unwrap();
    assert_eq!(decoded.current_db, "test");
    assert_eq!(
        decoded.user_vars.as_ref().unwrap()["show6a_v"].get_int64(),
        42
    );
    // Bare `Session` without a server-layer `TiDBContext` has no `StatePreparedStmts` handler
    // registered (matching Go `pkg/server/driver_tidb.go:325`), so `prepared_stmts` is `None`;
    // `TiDBContext`'s prepared-statement migration is covered in `tidb-server`.
    assert!(
        decoded.prepared_stmts.is_none(),
        "bare Session without TiDBContext must leave prepared_stmts None: {:?}",
        decoded.prepared_stmts
    );

    // Inside an explicit active transaction, SHOW SESSION_STATES returns ErrCannotMigrateSession (8146) from Next().
    exec_no_rows(&mut s, "BEGIN");
    let mut rs = block_on(s.execute_stmt(parse("SHOW SESSION_STATES"), "SHOW SESSION_STATES"))
        .unwrap()
        .expect("result set");
    let mut chk = rs.new_chunk().unwrap();
    let err = block_on(rs.next(&mut s, &mut chk)).unwrap_err();
    assert_eq!(
        err.code(),
        tidb_base::errno::ErrCannotMigrateSession as isize
    );
    block_on(rs.close(&mut s)).unwrap();
    exec_no_rows(&mut s, "ROLLBACK");

    // 6. Empty diagnostic SHOW statements (exact schemas, 0 rows).
    for (sql, expected_cols) in [
        (
            "SHOW TRIGGERS",
            &[
                "Trigger",
                "Event",
                "Table",
                "Statement",
                "Timing",
                "Created",
                "sql_mode",
                "Definer",
                "character_set_client",
                "collation_connection",
                "Database Collation",
            ][..],
        ),
        (
            "SHOW PROCEDURE STATUS",
            &[
                "Db",
                "Name",
                "Type",
                "Definer",
                "Modified",
                "Created",
                "Security_type",
                "Comment",
                "character_set_client",
                "collation_connection",
                "Database Collation",
            ][..],
        ),
        (
            "SHOW FUNCTION STATUS",
            &[
                "Db",
                "Name",
                "Type",
                "Definer",
                "Modified",
                "Created",
                "Security_type",
                "Comment",
                "character_set_client",
                "collation_connection",
                "Database Collation",
            ][..],
        ),
        (
            "SHOW EVENTS",
            &[
                "Db",
                "Name",
                "Time zone",
                "Definer",
                "Type",
                "Execute At",
                "Interval Value",
                "Interval Field",
                "Starts",
                "Ends",
                "Status",
                "Originator",
                "character_set_client",
                "collation_connection",
                "Database Collation",
            ][..],
        ),
        ("SHOW PROFILES", &["Query_ID", "Duration", "Query"][..]),
        (
            "SHOW PLUGINS",
            &["Name", "Status", "Type", "Library", "License", "Version"][..],
        ),
    ] {
        let (cols, rows) = run_text(&mut s, sql).unwrap();
        assert_eq!(col_names(&cols), expected_cols, "`{sql}`");
        assert!(rows.is_empty(), "`{sql}` expected 0 rows, got {rows:?}");
    }
}

#[test]
fn show_profile_and_pessimistic_txn_show_behavior() {
    fn col_names(cols: &[Col]) -> Vec<&str> {
        cols.iter().map(|c| c.name.as_str()).collect()
    }
    fn run_in_txn(s: &mut Session, sql: &str) -> Ran {
        let mut rs = block_on(s.execute_stmt(parse(sql), sql))
            .unwrap_or_else(|e| panic!("`{sql}` failed: {e}"))
            .expect("a result set");
        let cols = rs.fields(s).unwrap().iter().map(col_of).collect();
        let rows = rows_of(s, &mut rs);
        block_on(rs.close(s)).unwrap();
        (cols, rows)
    }

    let rt = super::join_results::runtime();
    let _enter = rt.enter();
    let _ext_ts_guard = ExternalTsHookGuard::lock_and_install(Some(Arc::new(|| Ok(0))));
    let (_store, mut s) = sysbench_session();

    // Go TiDB v8.5.8 parses SHOW PROFILE and returns OK (no result set: 0 columns, 0 rows).
    for sql in [
        "SHOW PROFILE",
        "SHOW PROFILE FOR QUERY 1",
        "SHOW PROFILE CPU FOR QUERY 2",
        "SHOW PROFILE CPU FOR QUERY 2 LIMIT 1, 1",
        "SHOW PROFILE CPU, MEMORY, BLOCK IO, CONTEXT SWITCHES, PAGE FAULTS, IPC, SWAPS, SOURCE, ALL FOR QUERY 1 LIMIT 100",
    ] {
        let rs = block_on(s.execute_stmt(parse(sql), sql))
            .unwrap_or_else(|e| panic!("`{sql}` failed: {e}"));
        assert!(
            rs.is_none(),
            "`{sql}` expected OK (None record set), got Some"
        );
        assert!(s.is_idle(), "`{sql}` left session non-idle");
    }

    // Inside a pessimistic transaction, SHOW PROFILE (0-column ShowExec) must execute as non-DML
    // returning OK (no result set), and other SHOW statements must retain unchanged behavior.
    assert!(
        block_on(s.execute_stmt(parse("BEGIN PESSIMISTIC"), "BEGIN PESSIMISTIC"))
            .unwrap()
            .is_none()
    );
    let rs = block_on(s.execute_stmt(
        parse("SHOW PROFILE CPU FOR QUERY 1 LIMIT 5"),
        "SHOW PROFILE CPU FOR QUERY 1 LIMIT 5",
    ))
    .expect("pessimistic SHOW PROFILE must succeed");
    assert!(rs.is_none(), "pessimistic SHOW PROFILE expected OK (None)");

    let (profiles_cols, profiles_rows) = run_in_txn(&mut s, "SHOW PROFILES");
    assert_eq!(
        col_names(&profiles_cols),
        &["Query_ID", "Duration", "Query"]
    );
    assert!(profiles_rows.is_empty());

    let (db_cols, db_rows) = run_in_txn(&mut s, "SHOW DATABASES");
    assert_eq!(col_names(&db_cols), &["Database"]);
    assert!(
        db_rows
            .iter()
            .any(|r| r.first().map(String::as_str) == Some("test")),
        "pessimistic SHOW DATABASES missing test: {db_rows:?}"
    );

    let (tbl_cols, tbl_rows) = run_in_txn(&mut s, "SHOW TABLES");
    assert_eq!(col_names(&tbl_cols), &["Tables_in_test"]);
    assert!(
        tbl_rows
            .iter()
            .any(|r| r.first().map(String::as_str) == Some("sbtest1")),
        "pessimistic SHOW TABLES missing sbtest1: {tbl_rows:?}"
    );

    let (var_cols, var_rows) = run_in_txn(&mut s, "SHOW VARIABLES LIKE 'autocommit'");
    assert_eq!(col_names(&var_cols), &["Variable_name", "Value"]);
    assert_eq!(var_rows.len(), 1);
    assert_eq!(var_rows[0][0], "autocommit");

    assert!(
        block_on(s.execute_stmt(parse("ROLLBACK"), "ROLLBACK"))
            .unwrap()
            .is_none()
    );
    assert!(s.is_idle(), "session must be idle after ROLLBACK");
}

#[test]
fn show6b_catalog_priv_binding_stats_end_to_end() {
    use tidb_base::mysql::{AllPrivMask, ConfigPriv, SelectPriv, TypeLonglong, TypeVarchar};
    use tidb_infoschema::infoschema_v2::TableItem;
    use tidb_infoschema::tables::table_from_meta;
    use tidb_model::{
        ColumnInfo, DBInfo, PlacementSettings, PolicyInfo, ResourceGroupInfo,
        ResourceGroupSettings, StatePublic, TableCacheStatusDisable, TableInfo, TableInfoVersion5,
        ViewInfo,
    };
    use tidb_parser::auth::UserIdentity;
    use tidb_parser::model::{AlgorithmUndefined, CIStr, SecurityDefiner};
    use tidb_privilege::{
        DbRecord, Handle as PrivHandle, MySQLPrivilege, TablesPrivRecord, UserPrivileges,
        UserRecord,
    };
    use tidb_statistics::handle::new_handle as new_stats_handle;
    use tidb_statistics::table::{ExtendedStatsColl, ExtendedStatsItem, Table as StatsTable};
    use tidb_types::field_type::new_field_type;

    let rt = multi_thread_runtime();
    let _enter = rt.enter();

    // Build InfoSchema with 2 base tables (`zeta`, `alpha`), 1 view (`v_beta`),
    // 1 placement policy (`p1`), and 1 resource group (`rg1`).
    let data = tidb_infoschema::new_data();
    let mut db_test = DBInfo {
        id: 1,
        name: CIStr::new("test"),
        charset: "utf8mb4".into(),
        collate: "utf8mb4_bin".into(),
        state: StatePublic,
        ..Default::default()
    };
    let mut id_ft = new_field_type(TypeLonglong);
    id_ft.set_flen(20);
    let mut name_ft = new_field_type(TypeVarchar);
    name_ft.set_flen(64);
    name_ft.set_charset("utf8mb4");
    name_ft.set_collate("utf8mb4_bin");

    let mk_tbl = |id: i64, name: &str, comment: &str| TableInfo {
        id,
        name: CIStr::new(name),
        charset: "utf8mb4".into(),
        collate: "utf8mb4_bin".into(),
        comment: comment.into(),
        columns: Some(vec![
            Arc::new(ColumnInfo {
                id: 1,
                name: CIStr::new("id"),
                offset: 0,
                field_type: id_ft.clone(),
                state: StatePublic,
                ..Default::default()
            }),
            Arc::new(ColumnInfo {
                id: 2,
                name: CIStr::new("name"),
                offset: 1,
                field_type: name_ft.clone(),
                state: StatePublic,
                ..Default::default()
            }),
        ]),
        state: StatePublic,
        version: TableInfoVersion5,
        table_cache_status_type: TableCacheStatusDisable,
        ..Default::default()
    };
    // Give `alpha` the smaller table ID (101) and `zeta` the larger ID (102) so
    // ascending-by-ID order (`["alpha", "zeta"]`) is opposite to InfoSchemaV2's
    // descending-by-name order (`["zeta", "alpha"]`, matching Go `SHOW STATS_META`/`HEALTHY`).
    let tbl_alpha = Arc::new(mk_tbl(101, "alpha", "a-comment"));
    let tbl_zeta = Arc::new(mk_tbl(102, "zeta", "z-comment"));
    let tbl_view = Arc::new(TableInfo {
        id: 103,
        name: CIStr::new("v_beta"),
        charset: "utf8mb4".into(),
        collate: "utf8mb4_bin".into(),
        columns: Some(vec![Arc::new(ColumnInfo {
            id: 1,
            name: CIStr::new("id"),
            offset: 0,
            field_type: id_ft.clone(),
            state: StatePublic,
            ..Default::default()
        })]),
        view: Some(Box::new(ViewInfo {
            algorithm: AlgorithmUndefined,
            security: SecurityDefiner,
            select_stmt: "SELECT 1 AS id".into(),
            ..Default::default()
        })),
        state: StatePublic,
        version: TableInfoVersion5,
        ..Default::default()
    });

    let tbl_stats_meta = Arc::new(mk_tbl(201, "stats_meta", ""));
    let mut db_mysql = DBInfo {
        id: 2,
        name: CIStr::new("mysql"),
        charset: "utf8mb4".into(),
        collate: "utf8mb4_bin".into(),
        state: StatePublic,
        ..Default::default()
    };
    db_mysql.deprecated.tables = Some(vec![Arc::clone(&tbl_stats_meta)]);

    db_test.deprecated.tables = Some(vec![
        Arc::clone(&tbl_zeta),
        Arc::clone(&tbl_alpha),
        Arc::clone(&tbl_view),
    ]);
    let store = MockStore::new(10);
    // Seed KV meta (`DBs` + `DB:1`/`DB:2` table hashes) and attach `StoreReq` so `InfoSchemaV2`
    // runs its real KV-backed `schema_table_infos` path (which scans `Table:<id>` ascending:
    // `alpha`(101) -> `zeta`(102)), distinguishing it from `schema_simple_table_infos`
    // (descending table-name order: `zeta` -> `alpha`, matching Go `SHOW STATS_META`/`HEALTHY`).
    struct StoreReq(Arc<MockStore>);
    impl tidb_infoschema::autoid::Requirement for StoreReq {
        fn store(&self) -> Arc<dyn Storage> {
            Arc::clone(&self.0) as Arc<dyn Storage>
        }
    }
    {
        let enc = tidb_infoschema::structure::new_structure(
            store.get_snapshot(tidb_kv::version::Version { ver: 1 }),
            b"m",
        );
        let mut rows = store.rows.lock();
        for db in [&db_test, &db_mysql] {
            rows.insert(
                enc.encode_hash_data_key(b"DBs", &tidb_infoschema::meta::db_key_of(db.id)),
                db.marshal_json().unwrap().into_bytes(),
            );
        }
        for tbl in [&tbl_alpha, &tbl_zeta, &tbl_view] {
            rows.insert(
                enc.encode_hash_data_key(
                    &tidb_infoschema::meta::db_key_of(db_test.id),
                    &tidb_infoschema::meta::table_key_of(tbl.id),
                ),
                tbl.marshal_json().unwrap().into_bytes(),
            );
        }
        rows.insert(
            enc.encode_hash_data_key(
                &tidb_infoschema::meta::db_key_of(db_mysql.id),
                &tidb_infoschema::meta::table_key_of(tbl_stats_meta.id),
            ),
            tbl_stats_meta.marshal_json().unwrap().into_bytes(),
        );
    }
    let req: Arc<dyn tidb_infoschema::autoid::Requirement> = Arc::new(StoreReq(Arc::clone(&store)));
    let mut b = tidb_infoschema::new_builder(Some(Arc::clone(&req)), None, Arc::clone(&data));
    rt.block_on(b.init_with_db_infos(
        vec![db_test, db_mysql],
        vec![PolicyInfo {
            id: 1,
            name: CIStr::new("p1"),
            placement_settings: Some(Box::new(PlacementSettings {
                followers: 2,
                ..Default::default()
            })),
            state: StatePublic,
        }],
        vec![ResourceGroupInfo {
            id: 1,
            name: CIStr::new("rg1"),
            resource_group_settings: Some(Box::new(ResourceGroupSettings {
                ru_rate: 500,
                priority: tidb_parser::model::MediumPriorityValue,
                ..Default::default()
            })),
            state: StatePublic,
        }],
        2,
    ))
    .unwrap();
    for tbl in [&tbl_zeta, &tbl_alpha, &tbl_view] {
        let t = table_from_meta(
            tidb_infoschema::autoid::new_allocators_from_tbl_info(None, 1, tbl),
            Arc::clone(tbl),
        )
        .unwrap();
        data.add(
            TableItem {
                db_name: CIStr::new("test"),
                db_id: 1,
                table_name: tbl.name.clone(),
                table_id: tbl.id,
                schema_version: 2,
                tomb: false,
            },
            t,
        );
    }
    let t_sm = table_from_meta(
        tidb_infoschema::autoid::new_allocators_from_tbl_info(None, 2, &tbl_stats_meta),
        Arc::clone(&tbl_stats_meta),
    )
    .unwrap();
    data.add(
        TableItem {
            db_name: CIStr::new("mysql"),
            db_id: 2,
            table_name: tbl_stats_meta.name.clone(),
            table_id: tbl_stats_meta.id,
            schema_version: 2,
            tomb: false,
        },
        t_sm,
    );
    let is = Arc::new(rt.block_on(b.build(2)));
    let col_names = |cs: &[Col]| -> Vec<String> { cs.iter().map(|c| c.name.clone()).collect() };

    let mut s = Session::with_store(
        Dialect::MySQL,
        Box::new(Defaults),
        Arc::clone(&store) as Arc<dyn Storage>,
        Arc::clone(&store) as Arc<dyn Oracle>,
    );
    s.set_domain_info_schema(Arc::clone(&is));
    s.vars_mut().current_db = "test".to_owned();

    // 1. SHOW ENGINES
    let (cols, rows) = run_text(&mut s, "SHOW ENGINES").unwrap();
    assert_eq!(
        col_names(&cols),
        vec![
            "Engine",
            "Support",
            "Comment",
            "Transactions",
            "XA",
            "Savepoints"
        ]
    );
    assert_eq!(
        rows,
        vec![vec![
            "InnoDB",
            "DEFAULT",
            "Supports transactions, row-level locking, and foreign keys",
            "YES",
            "YES",
            "YES",
        ]]
    );

    // 2. SHOW TABLE STATUS (ORDER BY table_name utf8mb4_bin, IFNULL(checksum,'') == "", VIEW NULL cols, LIKE, ErrBadDB)
    let (cols, rows) = run_text(&mut s, "SHOW TABLE STATUS").unwrap();
    assert_eq!(cols.len(), 18);
    assert_eq!(cols[0].name, "Name");
    assert_eq!(cols[15].name, "Checksum");
    let names: Vec<&str> = rows.iter().map(|r| r[0].as_str()).collect();
    assert_eq!(names, vec!["alpha", "v_beta", "zeta"]);
    // IFNULL(checksum, '') must be empty string "", NOT "NULL"
    assert_eq!(rows[0][15], "");
    assert_eq!(rows[0][17], "a-comment");
    assert_eq!(rows[1][1], "NULL"); // VIEW Engine is NULL
    assert_eq!(rows[1][15], ""); // IFNULL(checksum, '') on VIEW is ""
    assert_eq!(rows[1][17], "VIEW");
    assert_eq!(rows[2][17], "z-comment");

    let (_, rows_like) = run_text(&mut s, "SHOW TABLE STATUS LIKE 'a%'").unwrap();
    assert_eq!(rows_like.len(), 1);
    assert_eq!(rows_like[0][0], "alpha");

    let run_err = |s: &mut Session, sql: &str| {
        let started = block_on(s.execute_stmt(parse(sql), sql));
        exec_error(s, started)
    };

    let err_bad_db = run_err(&mut s, "SHOW TABLE STATUS FROM no_such_db");
    assert!(
        err_bad_db.to_string().contains("Unknown database"),
        "expected ErrBadDB, got: {err_bad_db}"
    );

    // 2b. SHOW TABLE STATUS per-table privilege filtering (current user only sees granted table)
    let mut mp = MySQLPrivilege::new();
    mp.add_user(UserRecord::new(
        "%",
        "limited",
        tidb_base::mysql::PrivilegeType(0),
    ));
    mp.add_table_priv(TablesPrivRecord::new(
        "limited", "%", "test", "alpha", SelectPriv,
    ));
    mp.add_db(DbRecord::new(
        "limited",
        "%",
        "test",
        tidb_base::mysql::PrivilegeType(0),
    ));
    let priv_handle = Arc::new(PrivHandle::new(mp));
    let limited_priv = Arc::new(UserPrivileges::new(
        "limited",
        "%",
        Arc::clone(&priv_handle),
    ));
    s.set_privilege_manager(Some(limited_priv));
    s.vars_mut().user = Some(UserIdentity {
        username: "limited".into(),
        hostname: "%".into(),
        auth_username: "limited".into(),
        auth_hostname: "%".into(),
        ..Default::default()
    });
    let (_, rows_priv) = run_text(&mut s, "SHOW TABLE STATUS").unwrap();
    let priv_names: Vec<&str> = rows_priv.iter().map(|r| r[0].as_str()).collect();
    assert_eq!(priv_names, vec!["alpha"]);

    // 2c. SHOW CONFIG without CONFIG priv -> 1227 Access denied
    let err_cfg = run_err(&mut s, "SHOW CONFIG");
    assert!(
        err_cfg.to_string().contains("CONFIG"),
        "expected CONFIG access denied, got: {err_cfg}"
    );

    // 2d. SHOW CREATE USER without SELECT on mysql.user -> 1142 table access denied
    let err_cu_priv = run_err(&mut s, "SHOW CREATE USER 'root'@'%'");
    assert!(
        err_cu_priv.to_string().contains("SELECT command denied"),
        "expected SELECT command denied, got: {err_cu_priv}"
    );

    // Restore root privs for remaining checks.
    let mut mp_root = MySQLPrivilege::new();
    mp_root.add_user(UserRecord::new("%", "root", AllPrivMask | ConfigPriv));
    let root_handle = Arc::new(PrivHandle::new(mp_root));
    let root_priv = Arc::new(UserPrivileges::new("root", "%", Arc::clone(&root_handle)));
    s.set_privilege_manager(Some(root_priv));
    s.vars_mut().user = Some(UserIdentity {
        username: "root".into(),
        hostname: "%".into(),
        auth_username: "root".into(),
        auth_hostname: "%".into(),
        ..Default::default()
    });

    // Missing user in SHOW CREATE USER -> 1396 ErrCannotUser
    let err_no_user = run_err(&mut s, "SHOW CREATE USER 'ghost'@'%'");
    assert!(
        err_no_user
            .to_string()
            .contains("Operation SHOW CREATE USER failed"),
        "expected ErrCannotUser, got: {err_no_user}"
    );

    // 3. SHOW CREATE PLACEMENT POLICY & SHOW CREATE RESOURCE GROUP
    let (cols, rows) = run_text(&mut s, "SHOW CREATE PLACEMENT POLICY p1").unwrap();
    assert_eq!(col_names(&cols), vec!["Policy", "Create Policy"]);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0][0], "p1");
    assert_eq!(rows[0][1], "CREATE PLACEMENT POLICY `p1` FOLLOWERS=2");

    let err_pol = run_err(&mut s, "SHOW CREATE PLACEMENT POLICY no_pol");
    assert!(
        err_pol.to_string().contains("no_pol"),
        "expected ErrPlacementPolicyNotExists, got: {err_pol}"
    );

    let (cols, rows) = run_text(&mut s, "SHOW CREATE RESOURCE GROUP rg1").unwrap();
    assert_eq!(
        col_names(&cols),
        vec!["Resource_Group", "Create Resource Group"]
    );
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0][0], "rg1");
    assert!(
        rows[0][1].starts_with("CREATE RESOURCE GROUP `rg1` RU_PER_SEC=500"),
        "unexpected resource group DDL: {}",
        rows[0][1]
    );

    let err_rg = run_err(&mut s, "SHOW CREATE RESOURCE GROUP no_rg");
    assert!(
        err_rg.to_string().contains("no_rg"),
        "expected ErrResourceGroupNotExists, got: {err_rg}"
    );

    // 4. SHOW BINDING_CACHE STATUS
    let (cols, rows) = run_text(&mut s, "SHOW BINDING_CACHE STATUS").unwrap();
    assert_eq!(
        col_names(&cols),
        vec![
            "bindings_in_cache",
            "bindings_in_table",
            "memory_usage",
            "memory_quota"
        ]
    );
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0][0], "0");
    assert_eq!(rows[0][1], "0");
    assert_eq!(rows[0][2], "0 Bytes");
    assert_eq!(rows[0][3], "64 MB");

    // 5. Stats SHOW statements: STATS_META, STATS_HEALTHY, STATS_EXTENDED, HISTOGRAMS_IN_FLIGHT, ANALYZE STATUS, COLUMN_STATS_USAGE
    //    plus SHOW TABLE STATUS SnapshotTS > txn.StartTS precedence via Domain.
    //    Serialize and restore `GetExternalTimestamp` because `tidb_domain::new_domain` installs a
    //    weak-ref closure tied to `store`.
    let _ext_ts_guard = ExternalTsHookGuard::lock_and_install(None);
    let dom = Arc::new(tidb_domain::new_domain(
        Arc::clone(&store) as Arc<dyn Storage>
    ));
    dom.info_cache().insert(Arc::clone(&is), 100);
    dom.bind_info_cache().store(Default::default());
    let stats_ic = Arc::new(tidb_infoschema::new_cache(None, 16));
    stats_ic.insert(Arc::clone(&is), 0);
    // Wrap DomainStatsStorageReader so a completely cold table_row_stats_cache refreshes
    // row/data lengths on the first `SHOW TABLE STATUS` without any prior INFORMATION_SCHEMA.TABLES scan.
    struct ColdStatsSnap {
        inner: Arc<dyn tidb_statistics::handle::storage_read::StatsReadSnapshot>,
    }
    #[async_trait::async_trait]
    impl tidb_statistics::handle::storage_read::StatsReadSnapshot for ColdStatsSnap {
        fn snapshot_ts(&self) -> u64 {
            self.inner.snapshot_ts()
        }
        async fn read_stats_meta_all(
            &self,
        ) -> Result<Vec<tidb_statistics::handle::storage_read::StatsMetaRow>, Error> {
            self.inner.read_stats_meta_all().await
        }
        async fn read_stats_meta_since(
            &self,
            last_version: u64,
            table_ids: Option<&[i64]>,
        ) -> Result<Vec<tidb_statistics::handle::storage_read::StatsMetaRow>, Error> {
            self.inner
                .read_stats_meta_since(last_version, table_ids)
                .await
        }
        async fn read_stats_meta_by_table_id(
            &self,
            table_id: i64,
        ) -> Result<Option<tidb_statistics::handle::storage_read::StatsMetaRow>, Error> {
            if table_id == 101 {
                return Ok(Some(tidb_statistics::handle::storage_read::StatsMetaRow {
                    version: 100,
                    table_id: 101,
                    modify_count: 0,
                    count: 3,
                    snapshot: 100,
                    last_stats_histograms_version: Some(100),
                }));
            }
            self.inner.read_stats_meta_by_table_id(table_id).await
        }
        async fn read_stats_histograms(
            &self,
            tid_range: Option<(i64, i64)>,
        ) -> Result<Vec<tidb_statistics::handle::storage_read::StatsHistogramRow>, Error> {
            self.inner.read_stats_histograms(tid_range).await
        }
        async fn read_stats_histograms_by_table_id(
            &self,
            table_id: i64,
        ) -> Result<Vec<tidb_statistics::handle::storage_read::StatsHistogramRow>, Error> {
            if table_id == 101 {
                return Ok(vec![
                    tidb_statistics::handle::storage_read::StatsHistogramRow {
                        table_id: 101,
                        is_index: 0,
                        hist_id: 1,
                        tot_col_size: 24,
                        ..Default::default()
                    },
                    tidb_statistics::handle::storage_read::StatsHistogramRow {
                        table_id: 101,
                        is_index: 0,
                        hist_id: 2,
                        tot_col_size: 28,
                        ..Default::default()
                    },
                ]);
            }
            self.inner.read_stats_histograms_by_table_id(table_id).await
        }
        async fn read_stats_histogram_meta(
            &self,
            table_id: i64,
            is_index: i64,
            hist_id: i64,
        ) -> Result<Option<tidb_statistics::handle::storage_read::StatsHistogramRow>, Error>
        {
            self.inner
                .read_stats_histogram_meta(table_id, is_index, hist_id)
                .await
        }
        async fn read_stats_histogram_exists(
            &self,
            table_id: i64,
            is_index: i64,
            hist_id: Option<i64>,
        ) -> Result<bool, Error> {
            self.inner
                .read_stats_histogram_exists(table_id, is_index, hist_id)
                .await
        }
        async fn read_stats_buckets_for_indexes(
            &self,
            tid_range: Option<(i64, i64)>,
        ) -> Result<Vec<tidb_statistics::handle::storage_read::StatsBucketRow>, Error> {
            self.inner.read_stats_buckets_for_indexes(tid_range).await
        }
        async fn read_stats_buckets(
            &self,
            table_id: i64,
            is_index: i64,
            hist_id: i64,
            priority: isize,
        ) -> Result<Vec<tidb_statistics::handle::storage_read::StatsBucketRow>, Error> {
            self.inner
                .read_stats_buckets(table_id, is_index, hist_id, priority)
                .await
        }
        async fn read_stats_top_n_for_indexes(
            &self,
            tid_range: Option<(i64, i64)>,
        ) -> Result<Vec<tidb_statistics::handle::storage_read::StatsTopNRow>, Error> {
            self.inner.read_stats_top_n_for_indexes(tid_range).await
        }
        async fn read_stats_top_n(
            &self,
            table_id: i64,
            is_index: i64,
            hist_id: i64,
        ) -> Result<Vec<tidb_statistics::handle::storage_read::StatsTopNRow>, Error> {
            self.inner
                .read_stats_top_n(table_id, is_index, hist_id)
                .await
        }
        async fn read_stats_fm_sketch_all(
            &self,
        ) -> Result<Vec<tidb_statistics::handle::storage_read::StatsFMSketchRow>, Error> {
            self.inner.read_stats_fm_sketch_all().await
        }
        async fn read_stats_fm_sketch(
            &self,
            table_id: i64,
            is_index: i64,
            hist_id: i64,
        ) -> Result<Option<Vec<u8>>, Error> {
            self.inner
                .read_stats_fm_sketch(table_id, is_index, hist_id)
                .await
        }
        async fn read_stats_extended(
            &self,
            table_id: i64,
            last_version: u64,
        ) -> Result<Vec<tidb_statistics::handle::storage_read::StatsExtendedRow>, Error> {
            self.inner.read_stats_extended(table_id, last_version).await
        }
    }
    struct ColdStatsReader {
        inner: Arc<dyn tidb_statistics::handle::storage_read::StatsStorageReader>,
    }
    #[async_trait::async_trait]
    impl tidb_statistics::handle::storage_read::StatsStorageReader for ColdStatsReader {
        async fn open_snapshot(
            &self,
            snapshot_ts: Option<u64>,
        ) -> Result<Arc<dyn tidb_statistics::handle::storage_read::StatsReadSnapshot>, Error>
        {
            Ok(Arc::new(ColdStatsSnap {
                inner: self.inner.open_snapshot(snapshot_ts).await?,
            }))
        }
    }

    let base_reader: Arc<dyn tidb_statistics::handle::storage_read::StatsStorageReader> =
        Arc::new(tidb_domain::DomainStatsStorageReader::new(
            Arc::clone(&store) as Arc<dyn Storage>,
            stats_ic,
            dom.meta_read_policy(),
        ));
    let reader: Arc<dyn tidb_statistics::handle::storage_read::StatsStorageReader> =
        Arc::new(ColdStatsReader { inner: base_reader });
    let stats_handle = new_stats_handle(std::time::Duration::from_secs(0), reader, None).unwrap();
    let mut ext = ExtendedStatsColl {
        last_update_version: 450000000000000000,
        ..Default::default()
    };
    ext.stats.insert(
        "s_corr".into(),
        Arc::new(ExtendedStatsItem {
            col_ids: vec![1, 2],
            tp: 2, // correlation
            scalar_vals: 0.75,
            string_vals: String::new(),
        }),
    );
    ext.stats.insert(
        "s_dropped".into(),
        Arc::new(ExtendedStatsItem {
            col_ids: vec![1, 999], // dropped column -> skipped
            tp: 2,
            scalar_vals: 0.5,
            string_vals: String::new(),
        }),
    );
    let mut st_alpha = StatsTable {
        version: 450000000000000000,
        last_analyze_version: 450000000000000000,
        extended_stats: Some(Arc::new(ext)),
        ..Default::default()
    };
    st_alpha.hist_coll.physical_id = 101;
    st_alpha.hist_coll.pseudo = false;
    st_alpha.hist_coll.realtime_count = 1000;
    st_alpha.hist_coll.modify_count = 200;
    stats_handle.stats_cache().put(101, Arc::new(st_alpha));

    // Unanalyzed non-pseudo table (`last_analyze_version == 0` -> Last_analyze_time is NULL,
    // Healthy is 0 per Go `Table.GetStatsHealthy`)
    let mut st_zeta = StatsTable {
        version: 450000000000000000,
        ..Default::default()
    };
    st_zeta.hist_coll.physical_id = 102;
    st_zeta.hist_coll.pseudo = false;
    st_zeta.hist_coll.realtime_count = 50;
    st_zeta.hist_coll.modify_count = 10;
    stats_handle.stats_cache().put(102, Arc::new(st_zeta));
    dom.set_stats_handle(Some(Arc::clone(&stats_handle)));

    // Register a historical snapshot InfoSchema at snapshot_ts=50 containing ONLY `alpha`,
    // and verify `SnapshotTS > txn.StartTS` precedence in `SHOW TABLE STATUS`.
    let snap_data = tidb_infoschema::new_data();
    let mut snap_db = DBInfo {
        id: 1,
        name: CIStr::new("test"),
        charset: "utf8mb4".into(),
        collate: "utf8mb4_bin".into(),
        state: StatePublic,
        ..Default::default()
    };
    snap_db.deprecated.tables = Some(vec![Arc::clone(&tbl_alpha)]);
    let mut snap_b = tidb_infoschema::new_builder(None, None, Arc::clone(&snap_data));
    rt.block_on(snap_b.init_with_db_infos(vec![snap_db], vec![], vec![], 1))
        .unwrap();
    let snap_t = table_from_meta(
        tidb_infoschema::autoid::new_allocators_from_tbl_info(None, 1, &tbl_alpha),
        Arc::clone(&tbl_alpha),
    )
    .unwrap();
    snap_data.add(
        TableItem {
            db_name: CIStr::new("test"),
            db_id: 1,
            table_name: tbl_alpha.name.clone(),
            table_id: tbl_alpha.id,
            schema_version: 1,
            tomb: false,
        },
        snap_t,
    );
    let snap_is = Arc::new(rt.block_on(snap_b.build(1)));
    dom.info_cache().insert(snap_is, 50);
    s.set_domain(Some(dom));

    s.vars_mut().snapshot_ts = 50;
    let (_, snap_rows) = run_text(&mut s, "SHOW TABLE STATUS").unwrap();
    let snap_names: Vec<&str> = snap_rows.iter().map(|r| r[0].as_str()).collect();
    assert_eq!(
        snap_names,
        vec!["alpha"],
        "SHOW TABLE STATUS must honor SnapshotTS=50 historical InfoSchema"
    );
    // Cold table_row_stats_cache must have been populated by `SHOW TABLE STATUS` itself:
    // alpha (id=101) has count=3, col1=24 + col2=28 => Data_length=52, Avg_row_length=17.
    assert_eq!(snap_rows[0][4], "3", "cold-cache SHOW TABLE STATUS Rows");
    assert_eq!(
        snap_rows[0][5], "17",
        "cold-cache SHOW TABLE STATUS Avg_row_length"
    );
    assert_eq!(
        snap_rows[0][6], "52",
        "cold-cache SHOW TABLE STATUS Data_length"
    );
    s.vars_mut().snapshot_ts = 0;

    let (cols, rows) = run_text(&mut s, "SHOW STATS_META").unwrap();
    assert_eq!(
        col_names(&cols),
        vec![
            "Db_name",
            "Table_name",
            "Partition_name",
            "Update_time",
            "Modify_count",
            "Row_count",
            "Last_analyze_time"
        ]
    );
    // InfoSchemaV2::schema_simple_table_infos returns descending table-name order, matching Go.
    let meta_names: Vec<&str> = rows.iter().map(|r| r[1].as_str()).collect();
    assert_eq!(meta_names, vec!["zeta", "alpha"]);
    assert_eq!(rows[0][6], "NULL");
    assert_eq!(rows[1][4], "200");
    assert_eq!(rows[1][5], "1000");
    assert_ne!(rows[1][6], "NULL");

    let (cols, rows) = run_text(&mut s, "SHOW STATS_HEALTHY").unwrap();
    assert_eq!(
        col_names(&cols),
        vec!["Db_name", "Table_name", "Partition_name", "Healthy"]
    );
    assert_eq!(
        rows,
        vec![
            vec!["test", "zeta", "", "0"],
            vec!["test", "alpha", "", "80"],
        ]
    );

    let (cols, rows) = run_text(&mut s, "SHOW STATS_EXTENDED").unwrap();
    assert_eq!(
        col_names(&cols),
        vec![
            "Db_name",
            "Table_name",
            "Stats_name",
            "Column_names",
            "Stats_type",
            "Stats_val",
            "Last_update_version"
        ]
    );
    assert_eq!(
        rows,
        vec![vec![
            "test",
            "alpha",
            "s_corr",
            "[id,name]",
            "correlation",
            "0.750000",
            "450000000000000000",
        ]]
    );

    let (cols, rows) = run_text(&mut s, "SHOW HISTOGRAMS_IN_FLIGHT").unwrap();
    assert_eq!(col_names(&cols), vec!["HistogramsInFlight"]);
    assert_eq!(rows, vec![vec!["0"]]);

    let (cols, rows) = run_text(&mut s, "SHOW ANALYZE STATUS").unwrap();
    assert_eq!(cols.len(), 14);
    assert_eq!(cols[0].name, "Table_schema");
    assert!(rows.is_empty());

    let (cols, rows) = run_text(&mut s, "SHOW COLUMN_STATS_USAGE").unwrap();
    assert_eq!(
        col_names(&cols),
        vec![
            "Db_name",
            "Table_name",
            "Partition_name",
            "Column_name",
            "Last_used_at",
            "Last_analyzed_at"
        ]
    );
    assert!(rows.is_empty());
}

/// D12.12 Slice 5b (Close-out): `SHOW [FULL] COLUMNS FROM <view>` and `DESC <view>` expand view
/// column types via `try_fill_view_column_type` without mutating shared `InfoSchema` `TableInfo`,
/// normalize `TypeVarString` -> `TypeVarchar`, and surface `1356` (`ErrViewInvalid`) for broken views.
#[test]
fn show_columns_and_desc_view_end_to_end() {
    use tidb_base::mysql::{TypeLonglong, TypeUnspecified, TypeVarchar};
    use tidb_infoschema::infoschema_v2::TableItem;
    use tidb_infoschema::tables::table_from_meta;
    use tidb_model::{
        ColumnInfo, DBInfo, StatePublic, TableCacheStatusDisable, TableInfo, TableInfoVersion5,
        ViewInfo,
    };
    use tidb_parser::auth::UserIdentity;
    use tidb_parser::model::{AlgorithmUndefined, CIStr, SecurityDefiner};
    use tidb_types::field_type::new_field_type;

    let rt = multi_thread_runtime();
    let _enter = rt.enter();

    let data = tidb_infoschema::new_data();
    let mut db_test = DBInfo {
        id: 1,
        name: CIStr::new("test"),
        charset: "utf8mb4".into(),
        collate: "utf8mb4_bin".into(),
        state: StatePublic,
        ..DBInfo::default()
    };
    let mut base_cols = vec![
        Arc::new(ColumnInfo {
            id: 1,
            name: CIStr::new("id"),
            offset: 0,
            field_type: new_field_type(TypeLonglong),
            state: StatePublic,
            ..ColumnInfo::default()
        }),
        Arc::new(ColumnInfo {
            id: 2,
            name: CIStr::new("name"),
            offset: 1,
            field_type: {
                let mut ft = new_field_type(TypeVarchar);
                ft.set_flen(32);
                ft.set_charset("utf8mb4");
                ft.set_collate("utf8mb4_bin");
                ft
            },
            state: StatePublic,
            ..ColumnInfo::default()
        }),
    ];
    Arc::make_mut(&mut base_cols[0]).field_type.set_flen(20);
    let t_base = Arc::new(TableInfo {
        id: 101,
        name: CIStr::new("t_base"),
        charset: "utf8mb4".into(),
        collate: "utf8mb4_bin".into(),
        state: StatePublic,
        version: TableInfoVersion5,
        table_cache_status_type: TableCacheStatusDisable,
        columns: Some(base_cols),
        ..TableInfo::default()
    });
    // View columns have TypeUnspecified in metadata (just like TiDB stores views) until expanded.
    let v_ok = Arc::new(TableInfo {
        id: 102,
        name: CIStr::new("v_ok"),
        charset: "utf8mb4".into(),
        collate: "utf8mb4_bin".into(),
        state: StatePublic,
        version: TableInfoVersion5,
        table_cache_status_type: TableCacheStatusDisable,
        columns: Some(vec![
            Arc::new(ColumnInfo {
                id: 1,
                name: CIStr::new("id"),
                offset: 0,
                field_type: new_field_type(TypeUnspecified),
                state: StatePublic,
                ..ColumnInfo::default()
            }),
            Arc::new(ColumnInfo {
                id: 2,
                name: CIStr::new("label"),
                offset: 1,
                field_type: new_field_type(TypeUnspecified),
                state: StatePublic,
                ..ColumnInfo::default()
            }),
        ]),
        view: Some(Box::new(ViewInfo {
            algorithm: AlgorithmUndefined,
            definer: Some(Box::new(UserIdentity {
                username: "root".into(),
                hostname: "%".into(),
                ..UserIdentity::default()
            })),
            security: SecurityDefiner,
            select_stmt: "SELECT `id`, CONCAT(`name`, '!') AS `label` FROM `test`.`t_base`".into(),
            check_option: tidb_parser::model::CheckOptionLocal,
            cols: Some(vec![CIStr::new("id"), CIStr::new("label")]),
        })),
        ..TableInfo::default()
    });
    let v_broken = Arc::new(TableInfo {
        id: 103,
        name: CIStr::new("v_broken"),
        charset: "utf8mb4".into(),
        collate: "utf8mb4_bin".into(),
        state: StatePublic,
        version: TableInfoVersion5,
        table_cache_status_type: TableCacheStatusDisable,
        columns: Some(vec![Arc::new(ColumnInfo {
            id: 1,
            name: CIStr::new("x"),
            offset: 0,
            field_type: new_field_type(TypeUnspecified),
            state: StatePublic,
            ..ColumnInfo::default()
        })]),
        view: Some(Box::new(ViewInfo {
            algorithm: AlgorithmUndefined,
            definer: Some(Box::new(UserIdentity {
                username: "root".into(),
                hostname: "%".into(),
                ..UserIdentity::default()
            })),
            security: SecurityDefiner,
            select_stmt: "SELECT `x` FROM `test`.`does_not_exist`".into(),
            check_option: tidb_parser::model::CheckOptionLocal,
            cols: Some(vec![CIStr::new("x")]),
        })),
        ..TableInfo::default()
    });

    let view_of = |id: i64, name: &str, col_names: &[&str], select: &str| {
        Arc::new(TableInfo {
            id,
            name: CIStr::new(name),
            charset: "utf8mb4".into(),
            collate: "utf8mb4_bin".into(),
            state: StatePublic,
            version: TableInfoVersion5,
            table_cache_status_type: TableCacheStatusDisable,
            columns: Some(
                col_names
                    .iter()
                    .enumerate()
                    .map(|(idx, col_name)| {
                        Arc::new(ColumnInfo {
                            id: (idx + 1) as i64,
                            name: CIStr::new(col_name),
                            offset: idx as isize,
                            field_type: new_field_type(TypeUnspecified),
                            state: StatePublic,
                            ..ColumnInfo::default()
                        })
                    })
                    .collect(),
            ),
            view: Some(Box::new(ViewInfo {
                algorithm: AlgorithmUndefined,
                definer: Some(Box::new(UserIdentity {
                    username: "root".into(),
                    hostname: "%".into(),
                    ..UserIdentity::default()
                })),
                security: SecurityDefiner,
                select_stmt: select.into(),
                check_option: tidb_parser::model::CheckOptionLocal,
                cols: Some(col_names.iter().map(|n| CIStr::new(n)).collect()),
            })),
            ..TableInfo::default()
        })
    };
    let v_time = view_of(
        104,
        "v_time",
        &["a", "b", "ct", "c", "o", "u", "g", "e", "cid"],
        "SELECT NOW() AS `a`, NOW(3) AS `b`, CURRENT_TIMESTAMP() AS `ct`, CURDATE() AS `c`, CURTIME() AS `o`, UTC_TIMESTAMP() AS `u`, UNIX_TIMESTAMP() AS `g`, SYSDATE() AS `e`, CONNECTION_ID() AS `cid` FROM `test`.`t_base`",
    );
    // Functions that need more of the session than its variables: a privilege checker, the DDL
    // owner, the advisory locks and the schema.
    let v_node = view_of(
        105,
        "v_node",
        &["d", "o", "l", "k"],
        "SELECT TIDB_DECODE_SQL_DIGESTS(`name`, 4096) AS `d`, TIDB_IS_DDL_OWNER() AS `o`, RELEASE_LOCK('a') AS `l`, TIDB_DECODE_KEY('74') AS `k` FROM `test`.`t_base`",
    );
    let v_aes = view_of(
        106,
        "v_aes",
        &["e", "d"],
        "SELECT AES_ENCRYPT(`name`, 'k') AS `e`, AES_DECRYPT(`name`, 'k') AS `d` FROM `test`.`t_base`",
    );

    db_test.deprecated.tables = Some(vec![
        Arc::clone(&t_base),
        Arc::clone(&v_ok),
        Arc::clone(&v_broken),
        Arc::clone(&v_time),
        Arc::clone(&v_node),
        Arc::clone(&v_aes),
    ]);
    let mut b = tidb_infoschema::new_builder(None, None, Arc::clone(&data));
    rt.block_on(b.init_with_db_infos(vec![db_test], vec![], vec![], 1))
        .unwrap();
    for ti in [&t_base, &v_ok, &v_broken, &v_time, &v_node, &v_aes] {
        let tbl = table_from_meta(
            tidb_infoschema::autoid::new_allocators_from_tbl_info(None, 1, ti),
            Arc::clone(ti),
        )
        .unwrap();
        data.add(
            TableItem {
                db_name: CIStr::new("test"),
                db_id: 1,
                table_name: ti.name.clone(),
                table_id: ti.id,
                schema_version: 1,
                tomb: false,
            },
            tbl,
        );
    }
    let is = Arc::new(rt.block_on(b.build(1)));
    let col_names = |cs: &[Col]| -> Vec<String> { cs.iter().map(|c| c.name.clone()).collect() };

    let store = MockStore::new(100);
    let mut s = Session::with_store(
        Dialect::MySQL,
        Box::new(Defaults),
        Arc::clone(&store) as Arc<dyn Storage>,
        Arc::clone(&store) as Arc<dyn Oracle>,
    );
    s.set_domain_info_schema(Arc::clone(&is));
    s.vars_mut().current_db = "test".to_owned();

    let (cols, rows) = run_text(&mut s, "SHOW COLUMNS FROM v_ok").unwrap();
    assert_eq!(
        col_names(&cols),
        vec!["Field", "Type", "Null", "Key", "Default", "Extra"]
    );
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0][0], "id");
    assert_eq!(rows[0][1], "bigint(20)");
    assert_eq!(rows[1][0], "label");
    assert!(
        rows[1][1].starts_with("varchar("),
        "expected TypeVarString normalized to varchar(...), got {}",
        rows[1][1]
    );

    let (_, desc_rows) = run_text(&mut s, "DESC v_ok").unwrap();
    assert_eq!(desc_rows, rows);

    let (full_cols, full_rows) = run_text(&mut s, "SHOW FULL COLUMNS FROM v_ok").unwrap();
    assert_eq!(full_cols.len(), 9);
    assert_eq!(full_rows.len(), 2);
    assert_eq!(full_rows[0][0], "id");
    assert_eq!(full_rows[1][0], "label");

    // Shared InfoSchema TableInfo must remain untouched (TypeUnspecified, no shared mutation).
    assert_eq!(
        v_ok.columns.as_ref().unwrap()[0].field_type.get_type(),
        TypeUnspecified
    );

    // Deferred time functions and foldable session-info functions (e.g. CONNECTION_ID()) in view
    // columns must keep NOT NULL (matching Go v8.5.8).
    let (_, time_rows) = run_text(&mut s, "DESC v_time").unwrap();
    assert_eq!(time_rows.len(), 9);
    for row in &time_rows {
        assert_eq!(
            row[2], "NO",
            "expected Null=NO for view time/info column `{}` ({}), got `{}`",
            row[0], row[1], row[2]
        );
    }
    let (_, show_time_rows) = run_text(&mut s, "SHOW COLUMNS FROM v_time").unwrap();
    assert_eq!(show_time_rows, time_rows);
    // INFORMATION_SCHEMA.COLUMNS.IS_NULLABLE reads the view metadata ColumnInfo (not expanded ft),
    // so it stays YES on both Go v8.5.8 and tidb-rs.
    let (_, is_rows) = run_text(
        &mut s,
        "SELECT COLUMN_NAME, IS_NULLABLE FROM information_schema.columns WHERE TABLE_SCHEMA = 'test' AND TABLE_NAME = 'v_time' ORDER BY ORDINAL_POSITION",
    )
    .unwrap();
    assert_eq!(is_rows.len(), 9);
    for row in &is_rows {
        assert_eq!(row[1], "YES", "I_S.COLUMNS.IS_NULLABLE for `{}`", row[0]);
    }

    // TIDB_DECODE_SQL_DIGESTS checks a privilege when it is built, like the system view
    // `mysql.tidb_mdl_view`: the view must still expand, and the constants must fold.
    let (_, node_rows) = run_text(&mut s, "DESC v_node").unwrap();
    let node_cols: Vec<[&str; 3]> = node_rows
        .iter()
        .map(|r| [r[0].as_str(), r[1].as_str(), r[2].as_str()])
        .collect();
    assert_eq!(
        node_cols,
        [
            ["d", "varchar(5)", "YES"],
            ["o", "bigint(20)", "NO"],
            ["l", "bigint(1)", "NO"],
            ["k", "varchar(5)", "NO"],
        ]
    );
    let (_, node_is_rows) = run_text(
        &mut s,
        "SELECT COLUMN_NAME FROM information_schema.columns WHERE TABLE_SCHEMA = 'test' AND TABLE_NAME = 'v_node' ORDER BY ORDINAL_POSITION",
    )
    .unwrap();
    assert_eq!(node_is_rows, [["d"], ["o"], ["l"], ["k"]]);

    // Go fails here with 1356 (ErrViewInvalid), because `block_encryption_mode` is empty in the
    // internal session that expands the view; tidb-rs uses its default (ruling R123).
    let (_, aes_rows) = run_text(&mut s, "DESC v_aes").unwrap();
    let aes_cols: Vec<[&str; 3]> = aes_rows
        .iter()
        .map(|r| [r[0].as_str(), r[1].as_str(), r[2].as_str()])
        .collect();
    assert_eq!(
        aes_cols,
        [["e", "varbinary(48)", "YES"], ["d", "varbinary(32)", "YES"]]
    );
    let (_, aes_is_rows) = run_text(
        &mut s,
        "SELECT COLUMN_NAME, COLUMN_TYPE FROM information_schema.columns WHERE TABLE_SCHEMA = 'test' AND TABLE_NAME = 'v_aes' ORDER BY ORDINAL_POSITION",
    )
    .unwrap();
    // COLUMN_TYPE is not normalized to `varbinary`, as in Go for every view.
    assert_eq!(
        aes_is_rows,
        [["e", "var_string(48)"], ["d", "var_string(32)"]]
    );

    // Broken view surfaces MySQL error 1356 (ErrViewInvalid) on first chunk fetch, matching Go
    // `ShowExec.Next` -> `fetchShowColumns` -> `tryFillViewColumnType`.
    let mut rs = block_on(s.execute_stmt(
        parse("SHOW COLUMNS FROM v_broken"),
        "SHOW COLUMNS FROM v_broken",
    ))
    .unwrap()
    .expect("a result set");
    let mut chk = rs.new_chunk().unwrap();
    let err = block_on(rs.next(&mut s, &mut chk)).unwrap_err();
    block_on(rs.close(&mut s)).unwrap();
    assert_eq!(
        err.code(),
        1356,
        "expected ErrViewInvalid (1356), got {err}"
    );
}

/// D02.2 Slice 3 (`specs/D02.2-parser-ast/spec.md` §4): end-to-end verification of
/// `EXPLAIN FORMAT = 'cost_trace'` and `EXPLAIN ANALYZE FORMAT = 'cost_trace'` across fast-plan
/// (`Point_Get`, `Batch_Point_Get`), full logical+physical optimization (`HashAgg` / `IndexJoin`),
/// `OptimizeTracer` population, and per-statement reset.
#[test]
fn d022_slice3_explain_format_cost_trace_end_to_end() {
    let rt = super::join_results::runtime();
    let _enter = rt.enter();
    let (_store, mut s) = sysbench_session();
    let col_names = |cs: &[Col]| -> Vec<String> { cs.iter().map(|c| c.name.clone()).collect() };

    let cost_trace_cols = vec![
        "id",
        "estRows",
        "estCost",
        "costFormula",
        "task",
        "access object",
        "operator info",
    ];
    let analyze_cost_trace_cols = vec![
        "id",
        "estRows",
        "estCost",
        "costFormula",
        "actRows",
        "task",
        "access object",
        "execution info",
        "operator info",
        "memory",
        "disk",
    ];

    // 1. Fast plan Point_Get + OptimizeTracer.is_fast_plan.
    let (cols, rows) = run_text(
        &mut s,
        "EXPLAIN FORMAT = 'cost_trace' SELECT c FROM sbtest1 WHERE id = 1",
    )
    .unwrap();
    assert_eq!(col_names(&cols), cost_trace_cols);
    assert_eq!(rows.len(), 1);
    assert!(rows[0][0].starts_with("Point_Get"), "got {:?}", rows[0]);
    assert!(!rows[0][2].is_empty(), "estCost missing: {:?}", rows[0]);
    assert!(!rows[0][3].is_empty(), "costFormula missing: {:?}", rows[0]);
    {
        let tracer = s
            .vars()
            .stmt_ctx()
            .optimize_tracer
            .as_ref()
            .expect("optimize_tracer set for Point_Get cost_trace");
        let guard = tracer.lock();
        assert!(guard.is_fast_plan);
        assert!(guard.final_plan.as_ref().is_some_and(|f| !f.is_empty()));
    }

    // 2. Fast plan Batch_Point_Get.
    let (cols, rows) = run_text(
        &mut s,
        "EXPLAIN FORMAT = 'cost_trace' SELECT c FROM sbtest1 WHERE id IN (1, 2)",
    )
    .unwrap();
    assert_eq!(col_names(&cols), cost_trace_cols);
    assert_eq!(rows.len(), 1);
    assert!(
        rows[0][0].starts_with("Batch_Point_Get"),
        "got {:?}",
        rows[0]
    );
    assert!(!rows[0][3].is_empty(), "costFormula missing: {:?}", rows[0]);

    // 3. Full logical + physical optimization with aggregation (costFormula + OptimizeTracer).
    let (cols, rows) = run_text(
        &mut s,
        "EXPLAIN FORMAT = 'cost_trace' SELECT k, COUNT(*) FROM sbtest1 WHERE k > 10 GROUP BY k",
    )
    .unwrap();
    assert_eq!(col_names(&cols), cost_trace_cols);
    assert!(rows.len() >= 2, "got {rows:?}");
    for r in &rows {
        assert!(!r[2].is_empty(), "estCost missing on row {r:?}");
        assert!(!r[3].is_empty(), "costFormula missing on row {r:?}");
    }
    {
        let tracer = s
            .vars()
            .stmt_ctx()
            .optimize_tracer
            .as_ref()
            .expect("optimize_tracer set for full optimizer cost_trace");
        let guard = tracer.lock();
        assert!(!guard.is_fast_plan);
        assert!(guard.logical.is_some(), "logical tracer missing");
        let phys = guard.physical.as_ref().expect("physical tracer missing");
        let candidates = phys.candidates.as_ref().expect("candidates map missing");
        assert!(!candidates.is_empty());
        assert!(
            candidates
                .values()
                .any(|c| c.plan_trace.as_ref().is_some_and(|p| p.selected)),
            "at least one candidate must be marked selected"
        );
        assert!(guard.final_plan.as_ref().is_some_and(|f| !f.is_empty()));
    }

    // 4. IndexJoin exercises inner_plan candidate mapping in append_candidate4_physical_optimize_op.
    let (cols, rows) = run_text(
        &mut s,
        "EXPLAIN FORMAT = 'cost_trace' SELECT /*+ INL_JOIN(b) */ a.id FROM sbtest1 a JOIN sbtest1 b ON a.id = b.id WHERE a.k = 1",
    )
    .unwrap();
    assert_eq!(col_names(&cols), cost_trace_cols);
    assert!(
        rows.iter().any(|r| r[0].contains("IndexJoin")),
        "expected IndexJoin in plan, got {rows:?}"
    );
    for r in &rows {
        assert!(!r[3].is_empty(), "costFormula missing on row {r:?}");
    }

    // 5. EXPLAIN ANALYZE FORMAT = 'cost_trace'.
    let (cols, rows) = run_text(
        &mut s,
        "EXPLAIN ANALYZE FORMAT = 'cost_trace' SELECT c FROM sbtest1 WHERE id = 1",
    )
    .unwrap();
    assert_eq!(col_names(&cols), analyze_cost_trace_cols);
    assert_eq!(rows.len(), 1);
    assert!(rows[0][0].starts_with("Point_Get"), "got {:?}", rows[0]);
    assert!(
        !rows[0][3].is_empty(),
        "costFormula missing in EXPLAIN ANALYZE: {:?}",
        rows[0]
    );

    // 6. Ordinary statement resets optimize_tracer and enable_optimize_trace.
    let _ = run_text(&mut s, "SELECT 1").unwrap();
    assert!(!s.vars().stmt_ctx().enable_optimize_trace);
    assert!(s.vars().stmt_ctx().optimize_tracer.is_none());
}

/// D02.2 Slice 4 (`specs/D02.2-parser-ast/spec.md` §5): end-to-end `PREPARE` + `EXECUTE` for
/// newly admitted non-SELECT statements (`ADMIN SHOW DDL`, `ADMIN SHOW BDR ROLE`, `KILL ABS(?)`,
/// hypothetical `CREATE INDEX` / `DROP HYPO INDEX`).
#[test]
fn d022_slice4_prepare_execute_non_select_end_to_end() {
    let rt = super::join_results::runtime();
    let _enter = rt.enter();
    let (_store, mut s) = sysbench_session();
    let exec_ok = |s: &mut Session, sql: &str| {
        let rs = block_on(s.execute_stmt(parse(sql), sql)).unwrap_or_else(|e| panic!("{sql}: {e}"));
        assert!(rs.is_none(), "expected no result set for `{sql}`");
    };

    // 1. PREPARE + EXECUTE ADMIN SHOW DDL & ADMIN SHOW BDR ROLE.
    exec_ok(&mut s, "PREPARE s_ddl FROM 'ADMIN SHOW DDL'");
    let (cols, rows) = run_text(&mut s, "EXECUTE s_ddl").unwrap();
    assert!(!cols.is_empty());
    assert_eq!(rows.len(), 1);
    exec_ok(&mut s, "DEALLOCATE PREPARE s_ddl");

    exec_ok(&mut s, "PREPARE s_bdr FROM 'ADMIN SHOW BDR ROLE'");
    let (cols, rows) = run_text(&mut s, "EXECUTE s_bdr").unwrap();
    assert_eq!(cols.len(), 1);
    assert_eq!(rows.len(), 1);
    exec_ok(&mut s, "DEALLOCATE PREPARE s_bdr");

    // 2. PREPARE KILL ABS(?) succeeds with 0 parameters (Go KillStmt.Accept).
    exec_ok(&mut s, "PREPARE s_kill FROM 'KILL ABS(?)'");
    exec_ok(&mut s, "DEALLOCATE PREPARE s_kill");

    // 3. PREPARE + EXECUTE hypothetical CREATE INDEX and DROP HYPO INDEX.
    exec_ok(
        &mut s,
        "PREPARE s_ch FROM 'CREATE INDEX idx_hypo_k ON sbtest1(k) TYPE HYPO'",
    );
    exec_ok(&mut s, "EXECUTE s_ch");
    exec_ok(&mut s, "DEALLOCATE PREPARE s_ch");

    exec_ok(
        &mut s,
        "PREPARE s_dh FROM 'DROP HYPO INDEX idx_hypo_k ON sbtest1'",
    );
    exec_ok(&mut s, "EXECUTE s_dh");
    exec_ok(&mut s, "DEALLOCATE PREPARE s_dh");
}

/// D13.2 Slice 1 (`specs/D13.2-sql-binding/spec.md` §5.3): end-to-end verification through
/// `Session` of:
/// 1. `SHOW STATUS LIKE 'last_plan_binding_update_time'` reporting `BindInfoCache`'s update time;
/// 2. `SHOW BINDING_CACHE STATUS` reporting `bindings_in_cache < bindings_in_table` under LRU
///    eviction and reflecting binding cache capacity updates;
/// 3. `SHOW GLOBAL BINDINGS` reading cache without KV scan, with DML bindings, and only the
///    bindings whose tables the user may read;
/// 4. First `SELECT` after LRU eviction preloading asynchronously, hitting the reloaded binding
///    (`@@last_plan_from_binding = 1`), and emitting `"loading binding from storage takes ..."` in
///    `SHOW WARNINGS`.
#[test]
fn d132_s1_session_lru_preload_statusvar_cache_status_and_dml_show() {
    use tidb_base::mysql::{TypeBlob, TypeTimestamp, TypeVarchar};
    use tidb_model::{ColumnInfo, DBInfo, StatePublic, TableInfo};
    use tidb_parser::model::CIStr;
    use tidb_parser::types::FieldType;
    use tidb_tablecodec::rowcodec::Encoder;
    use tidb_tablecodec::tablecodec as tc;
    use tidb_types::datum::{Datum, new_string_datum, new_time_datum};
    use tidb_types::time::{from_date_checked, new_time};

    let rt = super::join_results::runtime();
    let _enter = rt.enter();
    let _ext_ts_guard = ExternalTsHookGuard::lock_and_install(None);

    let (store, mut s) = sysbench_session();
    let bind_tbl_id = 9042i64;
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
    let bind_tbl = TableInfo {
        id: bind_tbl_id,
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
    };

    // Build an InfoSchema containing both `test.sbtest1` and `mysql.bind_info`.
    let base_is = s.core.sctx.get_info_schema();
    let test_db = (*base_is
        .schema_by_name(&CIStr::new("test"))
        .expect("test db"))
    .clone();
    let sbtest1 = base_is
        .table_by_name_resident(&CIStr::new("test"), &CIStr::new("sbtest1"))
        .unwrap()
        .expect("sbtest1");
    let bind_tbl_arc = Arc::new(bind_tbl);
    let mysql_db_id = test_db.id + 1;
    let mut mysql_db = DBInfo {
        id: mysql_db_id,
        name: CIStr::new("mysql"),
        charset: "utf8mb4".into(),
        collate: "utf8mb4_bin".into(),
        state: StatePublic,
        ..Default::default()
    };
    mysql_db.deprecated.tables = Some(vec![Arc::clone(&bind_tbl_arc)]);
    let is_data = tidb_infoschema::new_data();
    let mut is_b = tidb_infoschema::new_builder(None, None, Arc::clone(&is_data));
    rt.block_on(is_b.init_with_db_infos(vec![test_db.clone(), mysql_db], vec![], vec![], 10))
        .unwrap();
    is_data.add(
        tidb_infoschema::infoschema_v2::TableItem {
            db_name: CIStr::new("test"),
            db_id: test_db.id,
            table_name: sbtest1.meta().name.clone(),
            table_id: sbtest1.meta().id,
            schema_version: 10,
            tomb: false,
        },
        Arc::clone(&sbtest1),
    );
    let bind_tbl_obj = tidb_infoschema::table::table_from_meta(
        tidb_infoschema::autoid::new_allocators_from_tbl_info(None, mysql_db_id, &bind_tbl_arc),
        Arc::clone(&bind_tbl_arc),
    )
    .expect("bind_info table");
    is_data.add(
        tidb_infoschema::infoschema_v2::TableItem {
            db_name: CIStr::new("mysql"),
            db_id: mysql_db_id,
            table_name: bind_tbl_arc.name.clone(),
            table_id: bind_tbl_arc.id,
            schema_version: 10,
            tomb: false,
        },
        bind_tbl_obj,
    );
    let combined_is = Arc::new(rt.block_on(is_b.build(10)));

    // Populate 2 enabled global bindings in `mysql.bind_info` inside `store`.
    let mk_time = |sec: isize| {
        let (ct, _) = from_date_checked(2026, 3, 5, 10, 0, sec, 0);
        new_time(ct, TypeTimestamp, 3)
    };
    let (orig_a, dig_a) = tidb_parser::normalize_digest_for_binding(
        "SELECT `id` FROM `test`.`sbtest1` WHERE `k` = 1",
    );
    let (orig_b, dig_b) = tidb_parser::normalize_digest_for_binding(
        "SELECT `c` FROM `test`.`sbtest1` WHERE `id` = 1",
    );
    let row_a = tidb_domain::BindInfoRow {
        original_sql: orig_a,
        bind_sql: "SELECT /*+ USE_INDEX(sbtest1, k_1) */ `id` FROM `test`.`sbtest1` WHERE `k` = 1"
            .to_owned(),
        default_db: "test".to_owned(),
        status: "enabled".to_owned(),
        create_time: mk_time(1),
        update_time: mk_time(1),
        charset: "utf8mb4".to_owned(),
        collation: "utf8mb4_bin".to_owned(),
        source: "manual".to_owned(),
        sql_digest: dig_a.string().to_owned(),
        plan_digest: String::new(),
    };
    let row_b = tidb_domain::BindInfoRow {
        original_sql: orig_b,
        bind_sql:
            "SELECT /*+ USE_INDEX(sbtest1, PRIMARY) */ `c` FROM `test`.`sbtest1` WHERE `id` = 1"
                .to_owned(),
        default_db: "test".to_owned(),
        status: "enabled".to_owned(),
        create_time: mk_time(2),
        update_time: mk_time(2),
        charset: "utf8mb4".to_owned(),
        collation: "utf8mb4_bin".to_owned(),
        source: "manual".to_owned(),
        sql_digest: dig_b.string().to_owned(),
        plan_digest: String::new(),
    };
    let encode_row = |rowid: i64, r: &tidb_domain::BindInfoRow| {
        let col_ids = [1i64, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11];
        let vals: Vec<Datum> = vec![
            new_string_datum(r.original_sql.clone()),
            new_string_datum(r.bind_sql.clone()),
            new_string_datum(r.default_db.clone()),
            new_string_datum(r.status.clone()),
            new_time_datum(r.create_time),
            new_time_datum(r.update_time),
            new_string_datum(r.charset.clone()),
            new_string_datum(r.collation.clone()),
            new_string_datum(r.source.clone()),
            new_string_datum(r.sql_digest.clone()),
            new_string_datum(r.plan_digest.clone()),
        ];
        let mut enc = Encoder::default();
        let val = enc
            .encode(
                Some(&tidb_base::gostd::time::utc()),
                &col_ids,
                &vals,
                None,
                Vec::new(),
            )
            .unwrap();
        let key =
            tc::encode_row_key_with_handle(bind_tbl_id, &tidb_kv::key::IntHandle(rowid).into());
        (key.0, val)
    };
    {
        let (k1, v1) = encode_row(1, &row_a);
        let (k2, v2) = encode_row(2, &row_b);
        let mut rows = store.rows.lock();
        rows.insert(k1, v1);
        rows.insert(k2, v2);
    }

    let dom = Arc::new(tidb_domain::new_domain(
        Arc::clone(&store) as Arc<dyn Storage>
    ));
    dom.info_cache().insert(Arc::clone(&combined_is), 10);

    // Register planner hint preparer before loading so compiled_id populates on load.
    tidb_planner::bindinfo::register_binding_hint_preparer();

    // Size capacity to hold only 1 of the 2 bindings -> `row_a` (older) is evicted.
    let snap_one = tidb_domain::BindInfoSnapshot::from_rows(vec![row_a.clone()]);
    let one_mem = tidb_domain::calc_bind_cache_kv_mem(
        dig_a.string(),
        &[Arc::clone(&snap_one.all_bindings()[0])],
    );
    let tight_cap = one_mem + 16;
    dom.bind_info_cache().set_binding_cache_capacity(tight_cap);
    block_on(dom.reload_bind_info()).unwrap();

    s.set_domain(Some(Arc::clone(&dom)));
    s.core.sctx.vars.current_db = "test".to_owned();
    s.core.sctx.vars.use_plan_baselines = true;

    // 1. BindInfoCache updates `last_update_time` on reload.
    //    (Avoid querying process-global `SHOW STATUS LIKE 'last_plan_binding_update_time'` inside
    //    `tidb-session --lib` where parallel tests construct `Domain` instances; the end-to-end
    //    `SHOW STATUS` assertion runs isolated in `crates/session/tests/show_status_providers.rs`.)
    let expected_ts =
        String::from_utf8_lossy(&dom.bind_info_cache().get_last_update_time().string())
            .into_owned();
    assert_ne!(expected_ts, "0000-00-00 00:00:00");

    // 2. SHOW BINDING_CACHE STATUS: in_cache (1) < in_table (2)
    let (_, cache_rows) = run_text(&mut s, "SHOW BINDING_CACHE STATUS").unwrap();
    assert_eq!(cache_rows.len(), 1);
    assert_eq!(cache_rows[0][0], "1");
    assert_eq!(cache_rows[0][1], "2");
    assert_ne!(cache_rows[0][2], "0 Bytes");

    // 3. First SELECT matching evicted `row_a` triggers async preload -> hits binding on first run,
    //    records `"loading binding from storage takes ..."` in SHOW WARNINGS, and increments ONLY
    //    `binding_cache_miss_total` (NOT `binding_cache_hit_total`, matching Go).
    let hits_before_miss = tidb_metrics::binding_cache_hit_total();
    let misses_before = tidb_metrics::binding_cache_miss_total();
    let _ = run_text(&mut s, "SELECT id FROM sbtest1 WHERE k = 1").unwrap();
    assert!(
        s.vars().found_in_binding,
        "first statement after LRU eviction must hit preloaded binding"
    );
    assert_eq!(
        tidb_metrics::binding_cache_miss_total(),
        misses_before + 1,
        "evicted preload must increment miss counter"
    );
    assert_eq!(
        tidb_metrics::binding_cache_hit_total(),
        hits_before_miss,
        "evicted preload must NOT double-count hit counter"
    );
    let (_, warn_rows) = run_text(&mut s, "SHOW WARNINGS").unwrap();
    assert!(
        warn_rows
            .iter()
            .any(|r| r[2].starts_with("loading binding from storage takes ")),
        "expected binding storage preload warning in SHOW WARNINGS, got: {warn_rows:?}"
    );

    // Subsequent SELECT hits cached `row_a` directly -> increments hit counter, NOT miss counter.
    let hits_before_hit = tidb_metrics::binding_cache_hit_total();
    let misses_before_hit = tidb_metrics::binding_cache_miss_total();
    let _ = run_text(&mut s, "SELECT id FROM sbtest1 WHERE k = 1").unwrap();
    assert!(s.vars().found_in_binding);
    assert_eq!(tidb_metrics::binding_cache_hit_total(), hits_before_hit + 1);
    assert_eq!(tidb_metrics::binding_cache_miss_total(), misses_before_hit);

    // 4. Updating the domain's binding cache capacity reflects in SHOW BINDING_CACHE STATUS memory_quota.
    //    (Avoid mutating process-global `MemQuotaBindingCache` inside `tidb-session --lib` where
    //    parallel tests construct `Session` instances; the `SetGlobal` sysvar hook -> Domain
    //    notification wiring is tested under `BIND_TEST_GLOBAL_LOCK` in `crates/domain/tests/bind_info.rs`.)
    dom.bind_info_cache().set_binding_cache_capacity(131072);
    let (_, cache_rows_after) = run_text(&mut s, "SHOW BINDING_CACHE STATUS").unwrap();
    assert_eq!(cache_rows_after[0][3], "128 KB");

    // 5. SHOW GLOBAL BINDINGS lists DML bindings like the others, and hides a binding when the
    //    user has no SELECT on one of its tables, wherever the statement names the table.
    let bindings = [
        "/* dml hint */ INSERT INTO `test`.`sbtest1` VALUES (1, 1, 'a', 'b')",
        "SELECT `id` FROM `test`.`sbtest1`",
        "UPDATE `sbtest1` SET `k` = 1 WHERE `id` = 1 LIMIT 1",
        // A table that does not exist is not checked.
        "DELETE `x` FROM `sbtest1` AS `x` JOIN `no_such_table`",
        "DELETE FROM `mysql`.`bind_info` WHERE `source` = 'a'",
        "UPDATE `sbtest1` SET `c` = (SELECT max(`source`) FROM `mysql`.`bind_info`)",
        "INSERT INTO `sbtest1` VALUES (1, 1, 'a', 'b'), (2, (SELECT 1 FROM `mysql`.`bind_info`), '', '')",
        "REPLACE INTO `sbtest1` SELECT * FROM `mysql`.`bind_info`",
        "DELETE `sbtest1`, `mysql`.`bind_info` FROM `sbtest1`",
    ];
    let visible_to_limited = &bindings[..4];
    let rows = bindings
        .iter()
        .zip((0..bindings.len() as isize).rev())
        .map(|(sql, sec)| tidb_domain::BindInfoRow {
            original_sql: format!("original {sql}"),
            bind_sql: (*sql).to_owned(),
            default_db: "test".to_owned(),
            status: "enabled".to_owned(),
            create_time: mk_time(sec),
            update_time: mk_time(sec),
            charset: "utf8mb4".to_owned(),
            collation: "utf8mb4_bin".to_owned(),
            source: "manual".to_owned(),
            sql_digest: format!("digest {sql}"),
            plan_digest: String::new(),
        })
        .collect();
    dom.bind_info_cache()
        .store(tidb_domain::BindInfoSnapshot::from_rows(rows));
    let mut privs = tidb_privilege::MySQLPrivilege::new();
    privs.add_user(tidb_privilege::UserRecord::new(
        "%",
        "root",
        tidb_base::mysql::AllPrivMask,
    ));
    privs.add_user(tidb_privilege::UserRecord::new(
        "%",
        "limited",
        tidb_base::mysql::PrivilegeType(0),
    ));
    privs.add_table_priv(tidb_privilege::TablesPrivRecord::new(
        "limited",
        "%",
        "test",
        "sbtest1",
        tidb_base::mysql::SelectPriv,
    ));
    let handle = Arc::new(tidb_privilege::Handle::new(privs));
    // The schema with `mysql.bind_info`: the checker passes over a table that does not exist.
    s.set_domain_info_schema(Arc::clone(&combined_is));
    for (user, want) in [("root", &bindings[..]), ("limited", visible_to_limited)] {
        s.set_privilege_manager(Some(Arc::new(tidb_privilege::UserPrivileges::new(
            user,
            "%",
            Arc::clone(&handle),
        ))));
        let (cols, rows) = run_text(&mut s, "SHOW GLOBAL BINDINGS").unwrap();
        assert_eq!(cols.len(), 11);
        let got: Vec<&str> = rows.iter().map(|r| r[1].as_str()).collect();
        assert_eq!(got, want, "{user}");
        assert_eq!(rows[0][0], format!("original {}", bindings[0]));
    }

    block_on(dom.close());
}

/// The warnings and notes that ordinary statements leave behind carry no stack: Go creates them
/// with `errors.NewNoStackError`. Capturing one takes a process-wide lock on every statement, so
/// concurrent sessions wait for each other.
#[test]
fn warnings_of_ordinary_statements_capture_no_stack() {
    let (_store, mut s) = sysbench_cached_session();
    let notes = |s: &Session| -> Vec<(String, bool)> {
        let sc = s.vars().stmt_ctx();
        let (warnings, extra) = (sc.get_warnings(), sc.get_extra_warnings());
        warnings
            .iter()
            .chain(extra.iter())
            .map(|w| (w.err.to_string(), w.err.has_stack()))
            .collect()
    };

    // The note of a plan search that dropped an access path (here the index `k_1`).
    run_text(&mut s, "SELECT c FROM sbtest1 WHERE id BETWEEN 1 AND 5").unwrap();
    let got = notes(&s);
    assert!(
        got.iter().any(|(m, _)| m.contains("remain after pruning")),
        "{got:?}"
    );
    assert!(got.iter().all(|(_, stack)| !stack), "{got:?}");

    // The reason why a prepared statement does not use the plan cache.
    let info = block_on(s.prepare_stmt("SELECT c FROM sbtest1 WHERE id = ? LIMIT ?")).unwrap();
    run_prepared(
        &mut s,
        info.stmt_id,
        vec![new_int_datum(6), new_int_datum(0)],
    )
    .unwrap();
    assert_eq!(
        notes(&s),
        vec![(
            "skip prepared plan-cache: get a TableDual plan".to_owned(),
            false
        )]
    );
}
