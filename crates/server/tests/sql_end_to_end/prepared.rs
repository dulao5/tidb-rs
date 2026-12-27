//! Prepared statements, by `PREPARE ... FROM` and by `COM_STMT_PREPARE`.

use std::sync::Arc;

use tidb_base::mysql;
use tidb_model::{TableInfo, TempTableGlobal};

use crate::client::{Client, Param, Setup, e2e_table, info_schema};

const AUTOCOMMIT: [&str; 2] = ["autocommit", "ON"];
const CHUNK_SIZE: [&str; 2] = ["tidb_max_chunk_size", "1024"];

/// SHOW and DESC take parameters, and use the values of each EXECUTE.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn show_statements() {
    let mut c = Client::new().await;
    c.run("PREPARE v FROM 'SHOW VARIABLES WHERE Variable_name = ?'")
        .await;
    let p = c.prepare("SHOW VARIABLES LIKE ?").await.unwrap();
    assert_eq!((p.params, p.columns.len()), (1, 2));
    for want in [AUTOCOMMIT, CHUNK_SIZE] {
        c.run(&format!("SET @v = '{}'", want[0])).await;
        assert_eq!(c.rows("EXECUTE v USING @v").await, [want]);
        let r = c.execute(p.id, &[Param::Str(want[0])]).await.unwrap();
        assert_eq!(r.text(), [want]);
    }

    let id = ["id", "bigint", "NO", "PRI", "NULL", ""];
    let c_column = ["c", "char(120)", "YES", "", "NULL", ""];
    c.run("PREPARE c FROM 'SHOW COLUMNS FROM e2e WHERE Field = ?'")
        .await;
    c.run("SET @c = 'id'").await;
    assert_eq!(c.rows("EXECUTE c USING @c").await, [id]);
    let desc = c.prepare("DESC e2e").await.unwrap();
    let r = c.execute(desc.id, &[]).await.unwrap();
    assert_eq!(
        r.names(),
        ["Field", "Type", "Null", "Key", "Default", "Extra"]
    );
    assert_eq!(r.text(), [id, c_column]);

    let jobs = c
        .prepare("ADMIN SHOW DDL JOBS WHERE DB_NAME = ?")
        .await
        .unwrap();
    assert_eq!((jobs.params, jobs.columns[0].name.as_str()), (1, "JOB_ID"));
    let r = c.execute(jobs.id, &[Param::Str("nosuch")]).await.unwrap();
    assert!(r.rows.is_empty());
}

/// CREATE, SET and DROP BINDING can be prepared.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn binding_statements() {
    const FOR: &str = "FOR SELECT * FROM e2e WHERE id = 1";
    const SHOW: &str = "SHOW SESSION BINDINGS";
    let create = format!(
        "CREATE SESSION BINDING {FOR} USING SELECT /*+ use_index(e2e) */ * FROM e2e WHERE id = 1"
    );
    let drop = format!("DROP SESSION BINDING {FOR}");
    let mut c = Client::new().await;
    for (sql, bindings) in [(&create, 1), (&drop, 0)] {
        let p = c.prepare(sql).await.unwrap();
        assert_eq!((p.params, p.columns.len()), (0, 0));
        c.execute(p.id, &[]).await.unwrap();
        assert_eq!(c.rows(SHOW).await.len(), bindings, "{sql}");
    }
    for (sql, bindings) in [(&create, 1), (&drop, 0)] {
        c.run(&format!("PREPARE b FROM '{sql}'")).await;
        c.run("EXECUTE b").await;
        assert_eq!(c.rows(SHOW).await.len(), bindings, "{sql}");
    }
}

/// Locking reads and writes are prepared with the metadata of Go; what tidb-rs refuses is their
/// execution, and the connection and its transaction go on.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn locking_reads_and_writes() {
    let mut c = Client::connect(Setup::default()).await;
    let point = "SELECT id, c FROM e2e WHERE id = ?";
    let scan = "SELECT id, c FROM e2e WHERE id > ? ORDER BY id LIMIT 1";
    let point_id = c.prepare(point).await.unwrap().id;
    for (sql, lock) in [
        (point, "FOR UPDATE"),
        (point, "FOR UPDATE NOWAIT"),
        (point, "FOR UPDATE WAIT 5"),
        (point, "FOR UPDATE OF e2e"),
        (scan, "FOR UPDATE"),
    ] {
        let plain = c.prepare(sql).await.unwrap();
        let locking = c.prepare(&format!("{sql} {lock}")).await.unwrap();
        assert_eq!(
            (locking.params, &locking.columns),
            (1, &plain.columns),
            "{sql} {lock}"
        );
        let e = c.execute(locking.id, &[Param::Int(1)]).await.unwrap_err();
        assert_eq!(e.code, 1235, "{sql} {lock}");
    }
    for (sql, code) in [
        ("SELECT id FROM nosuch WHERE id = ? FOR UPDATE", 1146),
        ("SELECT id FROM e2e WHERE id = ? LOCK IN SHARE MODE", 1235),
        ("UPDATE e2e SET", 1064),
    ] {
        assert_eq!(c.prepare(sql).await.unwrap_err().code, code, "{sql}");
    }

    for (sql, params) in [
        ("UPDATE e2e SET c = ? WHERE id = ?", 2),
        ("INSERT INTO e2e (id, c) VALUES (?, ?), (?, ?)", 4),
        ("REPLACE INTO e2e (id, c) VALUES (?, ?)", 2),
        ("DELETE FROM e2e WHERE (id, c) IN ((?, ?), (?, ?))", 4),
        // Go checks the names at PREPARE.
        ("UPDATE nosuch SET nosuch = ? WHERE id = ?", 2),
    ] {
        let p = c.prepare(sql).await.unwrap();
        assert_eq!(
            (usize::from(p.params), p.columns.len()),
            (params, 0),
            "{sql}"
        );
        let e = c
            .execute(p.id, &vec![Param::Int(1); params])
            .await
            .unwrap_err();
        assert_eq!(e.code, 1235, "{sql}");
    }
    c.execute(point_id, &[Param::Int(1)]).await.unwrap();

    c.run("SET @a = 1, @b = 2").await;
    c.run(&format!("PREPARE l FROM '{point} FOR UPDATE'")).await;
    c.run("PREPARE u FROM 'UPDATE e2e SET c = ? WHERE id = ?'")
        .await;
    let e = c.fail("EXECUTE u USING @a").await;
    assert_eq!(e.code, 8112, "{e:?}");
    for (begin, code, state) in [("DO 1", 1235, "42000"), ("BEGIN", 1792, "25006")] {
        let in_txn = c.run(begin).await.in_txn();
        for sql in ["EXECUTE l USING @a", "EXECUTE u USING @a, @b"] {
            let e = c.fail(sql).await;
            assert_eq!((e.code, &*e.state), (code, state), "{begin}: {sql}: {e:?}");
            assert_eq!(c.run("DO 1").await.in_txn(), in_txn, "{begin}: {sql}");
        }
    }
}

/// The plan of a query of a global temporary table is not cached.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_global_temporary_table() {
    let mut c = Client::connect(Setup {
        tables: vec![TableInfo {
            temp_table_type: TempTableGlobal,
            ..e2e_table()
        }],
        ..Default::default()
    })
    .await;
    let warning = [
        "Warning",
        "1105",
        "skip prepared plan-cache: query accesses temporary tables is un-cacheable",
    ];
    for sql in [
        "SELECT * FROM e2e",
        "SELECT * FROM e2e WHERE c > 'a'",
        "SELECT * FROM e2e TABLESAMPLE REGIONS()",
    ] {
        let p = c.prepare(sql).await.unwrap();
        assert_eq!(p.columns.len(), 2, "{sql}");
        assert_eq!(c.warnings().await, [warning], "{sql}");
        let r = c.execute(p.id, &[]).await.unwrap();
        assert_eq!((r.rows.len(), r.warnings), (0, 1), "{sql}");
        assert_eq!(c.warnings().await, [warning], "{sql}");
    }
}

/// The types of the columns are known before the first execution.
#[tokio::test]
async fn the_columns_of_a_prepared_query() {
    let mut c = Client::new().await;
    let p = c
        .prepare("SELECT id, c, ? AS p, id + 1.5 AS d FROM e2e")
        .await
        .unwrap();
    let columns: Vec<_> = p.columns.iter().map(|c| (&*c.name, c.tp)).collect();
    assert_eq!(p.params, 1);
    assert_eq!(
        columns,
        [
            ("id", mysql::TypeLonglong),
            ("c", mysql::TypeString),
            ("p", mysql::TypeVarString),
            ("d", mysql::TypeNewDecimal),
        ]
    );
}

/// A session reads its own copy of the schema that the domain holds (statements do not write the
/// reference count that every session shares), and gets a new version at its next statement.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_new_version_of_the_schema() {
    let (mut c, domain) = Client::connect_with_domain(Setup::default()).await;
    let shared = domain.info_schema().unwrap();
    let idle = Arc::strong_count(&shared);
    let p = c.prepare("SELECT * FROM e2e").await.unwrap();
    c.execute(p.id, &[]).await.unwrap();
    assert_eq!(Arc::strong_count(&shared), idle);
    assert_eq!(c.fail("SELECT * FROM later").await.code, 1146);

    let later = TableInfo {
        id: 111,
        name: tidb_parser::model::CIStr::new("later"),
        ..e2e_table()
    };
    let new = info_schema(vec![e2e_table(), later], 2).await;
    domain.info_cache().insert(new, u64::MAX >> 1);
    assert_eq!(c.run("SELECT * FROM later").await.columns.len(), 2);
    c.execute(p.id, &[]).await.unwrap();
}

/// `ADMIN FLUSH INSTANCE PLAN_CACHE` empties the one plan cache that tidb-rs has; SESSION (the
/// default) is for the session's cache of Go and leaves it alone. This runs on tidb-rs only: by
/// default Go has the session's cache and not the instance's.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn flush_plan_cache() {
    let mut c = Client::connect(Setup::default()).await;
    c.run("PREPARE s FROM 'SELECT * FROM e2e WHERE id > ?'")
        .await;
    c.run("SET @a = 1").await;
    c.run("EXECUTE s USING @a").await;
    for (flush, cached) in [
        ("DO 1", "1"),
        ("ADMIN FLUSH SESSION PLAN_CACHE", "1"),
        ("ADMIN FLUSH PLAN_CACHE", "1"),
        ("ADMIN FLUSH INSTANCE PLAN_CACHE", "0"),
        ("DO 1", "1"),
    ] {
        assert_eq!(c.run(flush).await.warnings, 0, "{flush}");
        c.run("EXECUTE s USING @a").await;
        let from_cache = c.rows("SELECT @@last_plan_from_cache").await;
        assert_eq!(from_cache, [[cached]], "after {flush}");
    }
    c.run("SET tidb_enable_prepared_plan_cache = OFF").await;
    assert_eq!(c.run("ADMIN FLUSH INSTANCE PLAN_CACHE").await.warnings, 1);
    assert_eq!(
        c.warnings().await,
        [[
            "Warning",
            "1105",
            "The plan cache is disable. So there no need to flush the plan cache"
        ]]
    );
}

/// The process list shows the text of a text-protocol EXECUTE itself, and for the binary
/// protocol, which has no such text, the prepared statement. The scalar subquery reads the
/// list while the statement is planned, the plain SELECT while it runs.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn process_list_text_of_execute() {
    const LIST: &str = "SELECT info FROM information_schema.processlist WHERE id = CONNECTION_ID()";
    let mut c = Client::new().await;
    for sql in [LIST.to_owned(), format!("SELECT ({LIST}) AS info")] {
        c.run(&format!("PREPARE s FROM '{sql}'")).await;
        for _ in 0..2 {
            assert_eq!(c.rows("EXECUTE s").await, [["EXECUTE s"]], "{sql}");
        }
        let p = c.prepare(&sql).await.unwrap();
        for _ in 0..2 {
            let r = c.execute(p.id, &[]).await.unwrap();
            assert_eq!(r.text(), [[sql.as_str()]]);
        }
    }
}
