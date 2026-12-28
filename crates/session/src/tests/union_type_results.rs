//! `UNION` whose SELECTs have different column types: every SELECT returns its full values, in
//! any order of the SELECTs.
//!
//! Go v8.5.8 does not: `buildProjection4Union` (`pkg/planner/core/logical_plan_builder.go:2078`)
//! hands the same type object to the cast of every SELECT, and the cast changes its length in
//! place (a BIT column: the bytes of the BIT), so the values of the other SELECTs are cut
//! (`Straße` becomes `St`). The ruling is R120 (`docs/testing/rulings.toml`).

use super::sbtest_results::run_text;
use super::*;

use tidb_base::mysql::{NotNullFlag, TypeBit, TypeDouble, TypeVarchar};
use tidb_parser::types::FieldType;
use tidb_types::datum::{Datum, new_mysql_bit_datum};
use tidb_types::field_type::new_field_type;

const TABLE_ID: i64 = 130;

/// `CREATE TABLE t (vc VARCHAR(40), bt BIT(10), d DOUBLE)`.
fn info_schema() -> Arc<tidb_infoschema::InfoSchemaV2> {
    use tidb_model::{ColumnInfo, DBInfo, StatePublic, TableInfo, TableInfoVersion5};
    use tidb_parser::model::CIStr;
    let column = |id: i64, name: &str, field_type: FieldType| {
        Arc::new(ColumnInfo {
            id,
            name: CIStr::new(name),
            offset: id as isize - 1,
            field_type,
            state: StatePublic,
            ..Default::default()
        })
    };
    let mut vc = new_field_type(TypeVarchar);
    vc.set_flen(40);
    vc.set_charset("utf8mb4");
    vc.set_collate("utf8mb4_bin");
    let mut bt = new_field_type(TypeBit);
    bt.set_flen(10);
    let table = TableInfo {
        id: TABLE_ID,
        name: CIStr::new("t"),
        charset: "utf8mb4".into(),
        collate: "utf8mb4_bin".into(),
        columns: Some(vec![
            column(1, "vc", vc),
            column(2, "bt", bt),
            column(3, "d", new_field_type(TypeDouble)),
        ]),
        state: StatePublic,
        version: TableInfoVersion5,
        ..Default::default()
    };
    let mut db = DBInfo {
        id: 2,
        name: CIStr::new("test"),
        state: StatePublic,
        ..Default::default()
    };
    db.deprecated.tables = Some(vec![Arc::new(table)]);
    let mut b = tidb_infoschema::new_builder(None, None, tidb_infoschema::new_data());
    block_on(b.init_with_db_infos(vec![db], vec![], vec![], 1)).unwrap();
    Arc::new(block_on(b.build(1)))
}

#[test]
fn union_returns_full_values_in_every_order() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let _enter = rt.enter();
    let store = MockStore::new(10);
    let mut enc = tidb_tablecodec::rowcodec::Encoder::default();
    enc.enable = true;
    for (handle, vc, bt, d) in [(1, "Straße", 1u8, -1.5f64), (2, "a_b", 2, 12.25)] {
        let mut s = Datum::default();
        s.set_string(vc.as_bytes().to_vec(), "utf8mb4_bin".to_owned());
        let mut f = Datum::default();
        f.set_float64(d);
        let row = [
            s,
            new_mysql_bit_datum(tidb_types::binary_literal::BinaryLiteral(vec![0, bt])),
            f,
        ];
        let val = tidb_tablecodec::encode_row(None, &row, &[1, 2, 3], None, Some(&mut enc));
        let key = tidb_tablecodec::encode_row_key_with_handle(
            TABLE_ID,
            &tidb_kv::Handle::Int(tidb_kv::key::IntHandle(handle)),
        );
        store.rows.lock().insert(key.0, val.unwrap());
    }
    tidb_sessionctx::variable::tidb_vars::EnableMDL.store(true, SeqCst);
    let mut s = session(&store);
    s.set_domain_info_schema(info_schema());
    s.vars_mut().current_db = "test".to_owned();

    // (one SELECT, the other SELECT, all rows in order). BIT(10) as a string is two bytes.
    for (a, b, want) in [
        (
            "SELECT vc AS x FROM t",
            "SELECT bt AS x FROM t",
            ["\0\u{1}", "\0\u{2}", "Straße", "a_b"].as_slice(),
        ),
        (
            "SELECT 'a' AS x",
            "SELECT BINARY d AS x FROM t",
            ["-1.5", "12.25", "a"].as_slice(),
        ),
        (
            "SELECT 'a' AS x",
            "SELECT BINARY vc AS x FROM t",
            ["Straße", "a", "a_b"].as_slice(),
        ),
    ] {
        for sql in [
            format!("{a} UNION ALL {b}"),
            format!("{b} UNION ALL {a}"),
            // The values are full inside the statement too, not only in its result.
            format!("SELECT CONCAT(x, '') FROM ({b} UNION ALL {a}) u"),
        ] {
            let (_, rows) = run_text(&mut s, &sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
            let mut got: Vec<String> = rows.into_iter().map(|mut r| r.remove(0)).collect();
            got.sort();
            assert_eq!(got, want, "{sql}");
        }
    }
    // As in Go, a SELECT that can be NULL makes the result column nullable, wherever it is.
    for (sql, not_null) in [
        ("SELECT 1 AS x UNION ALL SELECT NULL", false),
        ("SELECT NULL AS x UNION ALL SELECT 1", false),
        ("SELECT 1 AS x UNION ALL SELECT 2", true),
    ] {
        let (cols, _) = run_text(&mut s, sql).unwrap();
        assert_eq!(cols[0].flag & NotNullFlag as u32 != 0, not_null, "{sql}");
    }
}
