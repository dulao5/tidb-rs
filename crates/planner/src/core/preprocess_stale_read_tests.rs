//! The stale read processor calls of a `Preprocess` run (D05.4 stale read spec §2.7):
//! [`stale_read_call_sites`] lists the `OnSelectTable` calls `handleTableName` makes, on the
//! table name nodes of the statement the walk visits, in the walk's order. Each case walks
//! the statement with the preprocessor and compares the table name nodes (by address) the
//! walk handed to the processor with the list.

use std::sync::Arc;

use tidb_base::Error;
use tidb_parser::model::CIStr;
use tidb_parser::{ParseOptions, parse};
use tidb_sessionctx::variable::session::{GlobalVarAccessor, SessionVars};

use crate::core::plan_cache_utils::InfoSchemaLookup;
use crate::core::preprocess::{
    InfoSchemaHandle, PreprocessOpt, PreprocessorReturn, StaleReadCallSites, in_prepare,
    prepared_stale_read_as_of, preprocess, stale_read_call_sites, with_preprocessor_return,
};
use crate::core::resolve::new_node_w;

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

/// Every table of a database exists and is public, a sequence when its name starts with
/// `s` (the preprocessor reads no columns; the version is 0, so no metadata lock is taken).
struct AnyTable;

impl InfoSchemaLookup for AnyTable {
    fn table_by_name(&self, _: &CIStr, table: &CIStr) -> Result<Arc<tidb_model::TableInfo>, Error> {
        Ok(Arc::new(tidb_model::TableInfo {
            name: table.clone(),
            state: tidb_model::StatePublic,
            sequence: table.l.starts_with('s').then(Default::default),
            ..Default::default()
        }))
    }
    fn table_by_id(&self, _: i64) -> Result<Option<Arc<tidb_model::TableInfo>>, Error> {
        Ok(None)
    }
    fn schema_name_by_id(&self, _: i64) -> Option<CIStr> {
        None
    }
    fn schema_meta_version(&self) -> i64 {
        0
    }
    fn snapshot(&self) -> Arc<dyn InfoSchemaLookup> {
        Arc::new(AnyTable)
    }
}

/// The call sites the list gives and the ones the walk made, over the same nodes; whether
/// the statement has an `AS OF` at a listed site.
fn sites(sql: &str, current_db: &str, prepare: bool) -> (Vec<usize>, Vec<usize>, Option<usize>) {
    let mut stmt = parse(sql, &ParseOptions::default())
        .unwrap_or_else(|e| panic!("parse {sql}: {e}"))
        .stmts
        .remove(0);
    let mut vars = SessionVars::new(Box::new(Acc));
    vars.current_db = current_db.to_owned();
    let (listed, first_as_of) = match stale_read_call_sites(&vars, &stmt) {
        StaleReadCallSites::SelectTables(tables) => (
            tables
                .iter()
                .map(|tn| std::ptr::from_ref(*tn) as usize)
                .collect::<Vec<_>>(),
            tables.iter().position(|tn| tn.as_of.is_some()),
        ),
        StaleReadCallSites::ExecutePrepared(_) => panic!("{sql}: not an EXECUTE"),
    };
    let mut node = new_node_w(&mut stmt);
    let mut opts: Vec<PreprocessOpt> = Vec::new();
    if prepare {
        opts.push(Box::new(in_prepare));
    }
    opts.push(with_preprocessor_return(PreprocessorReturn {
        info_schema: Some(InfoSchemaHandle(Arc::new(AnyTable))),
        ..Default::default()
    }));
    let (ret, _) = preprocess(&mut vars, &mut node, opts);
    (listed, ret.select_table_sites, first_as_of)
}

/// The walk hands the processor the listed nodes in the listed order. With an `AS OF` and no
/// prefetched inputs the processor stops the walk at the first `AS OF` table (a missing
/// input): the walk's sites are then the list up to that table.
#[test]
fn call_sites_are_the_walks_on_select_table_calls() {
    let cases = [
        "select * from t",
        "select * from t1 join t2 on t1.a = t2.a, test.t3",
        "select * from (select a from t1) x, t2 where t2.a in (select a from t3)",
        "select (select max(a) from t2), a from t1 where exists (select 1 from t3)",
        "select * from t1 union select * from t2 union all (select * from t3 limit 1)",
        "with c as (select * from t1) select * from c, t2",
        "with recursive c(n) as (select 1 union all select n + 1 from c where n < 3) select * from c, t",
        "with c as (select * from t1), d as (select * from c, t2) select * from d join c",
        "select * from t1 where a = 1 order by (select a from t2 limit 1) limit 1",
        "select a, sum(b) over (partition by c order by (select 1 from t3)) from t1",
        "select * from t1 for update",
        "explain select * from t1, t2",
        "explain format = 'brief' select * from t1 where a > (select max(a) from t2)",
        "show columns from t1",
        "show create table t1",
        "show index from t1 from test",
        "show tables where tables_in_test in (select a from t2)",
        "select nextval(s1), lastval(s2) from t1",
        "select * from t1 as of timestamp now(), t2 as of timestamp now()",
        "select * from t1 as of timestamp (select max(a) from t2)",
        "select * from t1, t2 as of timestamp now()",
        "select * from t1 where a in (select a from t2 as of timestamp now())",
        "set @a = (select max(a) from t1)",
    ];
    for sql in cases {
        let (listed, walked, first_as_of) = sites(sql, "test", false);
        match first_as_of {
            None => assert_eq!(walked, listed, "{sql}"),
            Some(i) => assert_eq!(walked, listed[..=i], "{sql}"),
        }
    }
    // PREPARE walks the statement with InPrepare (GeneratePlanCacheStmtWithAST).
    for sql in cases {
        let (listed, walked, first_as_of) = sites(sql, "test", true);
        match first_as_of {
            None => assert_eq!(walked, listed, "prepare {sql}"),
            Some(i) => assert_eq!(walked, listed[..=i], "prepare {sql}"),
        }
    }
}

/// Without a current database the walk stops at the first table name without one
/// (`ErrNoDB`), and so does the list; a CTE name is not a table.
#[test]
fn call_sites_stop_where_the_walk_stops() {
    let cases = [
        ("select * from test.t1, t2, test.t3", 1),
        ("select * from t1", 0),
        (
            "with c as (select * from test.t1) select * from c, test.t2",
            2,
        ),
        ("select * from test.t1 where a in (select a from t2)", 1),
    ];
    for (sql, n) in cases {
        let (listed, walked, _) = sites(sql, "", false);
        assert_eq!(listed.len(), n, "{sql}");
        assert_eq!(walked, listed, "{sql}");
    }
}

/// A prepared evaluator's `AS OF` is found by its ordinal in the prepared AST, whatever the
/// current database is now.
#[test]
fn prepared_as_of_by_ordinal() {
    let stmt = parse(
        "select * from t1 as of timestamp now(), t2 as of timestamp '2021-01-01 00:00:00'",
        &ParseOptions::default(),
    )
    .unwrap()
    .stmts
    .remove(0);
    let mut vars = SessionVars::new(Box::new(Acc));
    let StaleReadCallSites::SelectTables(tables) = stale_read_call_sites(&vars, &stmt) else {
        panic!("not an EXECUTE");
    };
    assert!(tables.is_empty(), "no current database: the walk stops");
    let second = prepared_stale_read_as_of(&vars, &stmt, 1).expect("the second AS OF");
    vars.current_db = "test".to_owned();
    let StaleReadCallSites::SelectTables(tables) = stale_read_call_sites(&vars, &stmt) else {
        panic!("not an EXECUTE");
    };
    assert!(std::ptr::eq(tables[1].as_of.as_deref().unwrap(), second));
    assert!(prepared_stale_read_as_of(&vars, &stmt, 2).is_none());
}
