//! `#1627` R1-S2: standalone integration tests for `SHOW WARNINGS` and `SHOW ERRORS`
//! (non-`COUNT(*)` and `COUNT(*)` forms) on the ported `tidb-session` stack.
//!
//! Covers:
//! - Warnings from a preceding statement (`SELECT 1/0, 2/0, 3/0`), two consecutive `SHOW WARNINGS`
//!   returning identical rows, wire `StmtCtx::warning_count() == 0`, `SHOW ERRORS`, and
//!   `SHOW COUNT(*) WARNINGS` / `ERRORS`;
//! - `SHOW WARNINGS` / `SHOW ERRORS` after an error statement (compile error `1146` and
//!   parse error `1064` appended on top of prior warnings), with two consecutive `SHOW WARNINGS`
//!   returning identical rows;
//! - `sql_select_limit` applying to `SHOW WARNINGS` while `SHOW ERRORS` ignores it
//!   (`ShowStmt::need_limit_rs_row`).
#![expect(
    clippy::disallowed_methods,
    reason = "test code: blocking waits on the test thread are fine"
)]

use std::collections::HashMap;
use std::sync::Arc;

use futures::executor::block_on;
use tidb_base::Error;
use tidb_kv::Context;
use tidb_kv::key::Key;
use tidb_kv::kv::{
    BatchGetOption, BatchGetter, Client, ClientSendOption, GetOption, Getter,
    Iterator as KvIterator, KvFuture, OptionValue, Request, Response, ResultSubset, Retriever,
    Snapshot, Storage, Transaction, TxnOption, ValueEntry,
};
use tidb_kv::version::Version;
use tidb_session::{Dialect, Session};
use tidb_sessionctx::variable::session::GlobalVarAccessor;
use tidb_sessiontxn::sctx::{Oracle, TsFuture};

struct DefaultGlobals;

impl GlobalVarAccessor for DefaultGlobals {
    fn get_global_sys_var(&self, name: &str) -> Result<String, Error> {
        Ok(tidb_sessionctx::variable::get_sys_var(name)
            .map(|sv| sv.value.clone())
            .unwrap_or_default())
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

struct EmptyIter;
impl KvIterator for EmptyIter {
    fn valid(&self) -> bool {
        false
    }
    fn key(&self) -> &Key {
        unreachable!("empty iterator")
    }
    fn value(&self) -> &[u8] {
        unreachable!("empty iterator")
    }
    fn next(&mut self) -> KvFuture<'_, ()> {
        Box::pin(async { Ok(()) })
    }
    fn close(&mut self) {}
}

struct EmptyResp;
impl Response for EmptyResp {
    fn next<'a>(&'a mut self, _: &'a Context) -> KvFuture<'a, Option<Box<dyn ResultSubset>>> {
        Box::pin(async { Ok(None) })
    }
    fn close(&mut self) -> Result<(), Error> {
        Ok(())
    }
}

struct NoopClient;
impl Client for NoopClient {
    fn send(
        &self,
        _: &Context,
        _: &Request,
        _: Option<OptionValue>,
        _: &ClientSendOption,
    ) -> Box<dyn Response> {
        Box::new(EmptyResp)
    }
    fn is_request_type_supported(&self, _: i64, _: i64) -> bool {
        false
    }
}

struct EmptySnap;
impl Getter for EmptySnap {
    fn get<'a>(
        &'a self,
        _: &'a Context,
        _: &'a Key,
        _: &'a [GetOption],
    ) -> KvFuture<'a, ValueEntry> {
        Box::pin(async { Err(tidb_kv::error::ErrNotExist.clone()) })
    }
}
impl BatchGetter for EmptySnap {
    fn batch_get<'a>(
        &'a self,
        _: &'a Context,
        _: &'a [Key],
        _: &'a [BatchGetOption],
    ) -> KvFuture<'a, HashMap<Vec<u8>, ValueEntry>> {
        Box::pin(async { Ok(HashMap::new()) })
    }
}
impl Retriever for EmptySnap {
    fn iter<'a: 'f, 'f>(
        &'a self,
        _: &'f Key,
        _: &'f Key,
    ) -> KvFuture<'f, Box<dyn KvIterator + 'a>> {
        Box::pin(async { Ok(Box::new(EmptyIter) as Box<dyn KvIterator + 'a>) })
    }
    fn iter_reverse<'a: 'f, 'f>(
        &'a self,
        _: &'f Key,
        _: &'f Key,
    ) -> KvFuture<'f, Box<dyn KvIterator + 'a>> {
        Box::pin(async { Ok(Box::new(EmptyIter) as Box<dyn KvIterator + 'a>) })
    }
}
impl Snapshot for EmptySnap {
    fn set_option(&self, _: isize, _: OptionValue) {}
}

struct EmptyTxn(Arc<EmptySnap>);
impl Getter for EmptyTxn {
    fn get<'a>(
        &'a self,
        c: &'a Context,
        k: &'a Key,
        o: &'a [GetOption],
    ) -> KvFuture<'a, ValueEntry> {
        self.0.get(c, k, o)
    }
}
impl BatchGetter for EmptyTxn {
    fn batch_get<'a>(
        &'a self,
        c: &'a Context,
        ks: &'a [Key],
        o: &'a [BatchGetOption],
    ) -> KvFuture<'a, HashMap<Vec<u8>, ValueEntry>> {
        self.0.batch_get(c, ks, o)
    }
}
impl Retriever for EmptyTxn {
    fn iter<'a: 'f, 'f>(
        &'a self,
        k: &'f Key,
        u: &'f Key,
    ) -> KvFuture<'f, Box<dyn KvIterator + 'a>> {
        self.0.iter(k, u)
    }
    fn iter_reverse<'a: 'f, 'f>(
        &'a self,
        k: &'f Key,
        l: &'f Key,
    ) -> KvFuture<'f, Box<dyn KvIterator + 'a>> {
        self.0.iter_reverse(k, l)
    }
}
impl Transaction for EmptyTxn {
    fn size(&self) -> isize {
        0
    }
    fn len(&self) -> isize {
        0
    }
    fn commit<'a>(&'a mut self, _: &'a Context) -> KvFuture<'a, ()> {
        Box::pin(async { Ok(()) })
    }
    fn rollback(&mut self) -> Result<(), Error> {
        Ok(())
    }
    fn string(&self) -> String {
        "txn 10".into()
    }
    fn set_option(&mut self, _: isize, _: OptionValue) {}
    fn get_option(&self, _: isize) -> Option<&(dyn std::any::Any + Send + Sync)> {
        None
    }
    fn is_read_only(&self) -> bool {
        true
    }
    fn start_ts(&self) -> u64 {
        10
    }
    fn valid(&self) -> bool {
        true
    }
    fn get_snapshot(&self) -> Arc<dyn Snapshot> {
        Arc::clone(&self.0) as Arc<dyn Snapshot>
    }
    fn is_pessimistic(&self) -> bool {
        false
    }
}

struct MockStore;
impl Storage for MockStore {
    fn begin<'a>(&'a self, _: &'a [TxnOption]) -> KvFuture<'a, Box<dyn Transaction>> {
        Box::pin(async { Ok(Box::new(EmptyTxn(Arc::new(EmptySnap))) as Box<dyn Transaction>) })
    }
    fn get_snapshot(&self, _: Version) -> Arc<dyn Snapshot> {
        Arc::new(EmptySnap)
    }
    fn get_client(&self) -> Arc<dyn Client> {
        Arc::new(NoopClient)
    }
    fn close(&self) -> Result<(), Error> {
        Ok(())
    }
    fn uuid(&self) -> String {
        "mock-show-warnings".into()
    }
    fn current_version<'a>(&'a self, _: &'a str) -> KvFuture<'a, Version> {
        Box::pin(async { Ok(Version { ver: 10 }) })
    }
    fn name(&self) -> String {
        "mock".into()
    }
    fn describe(&self) -> String {
        "mock".into()
    }
    fn get_min_safe_ts(&self, _: &str) -> u64 {
        0
    }
}
impl Oracle for MockStore {
    fn get_timestamp_async(&self, _: &str) -> TsFuture {
        Box::pin(async { Ok(10) })
    }
    fn get_low_resolution_timestamp_async(&self, _: &str) -> TsFuture {
        Box::pin(async { Ok(10) })
    }
}

fn new_session(store: &Arc<MockStore>) -> Session {
    let mut s = Session::with_store(
        Dialect::MySQL,
        Box::new(DefaultGlobals),
        Arc::clone(store) as Arc<dyn Storage>,
        Arc::clone(store) as Arc<dyn Oracle>,
    );
    let mut b = tidb_infoschema::new_builder(None, None, tidb_infoschema::new_data());
    block_on(b.init_with_db_infos(vec![], vec![], vec![], 1)).unwrap();
    s.set_domain_info_schema(Arc::new(block_on(b.build(1))));
    s.load_common_global_variables_if_needed().unwrap();
    s.vars_mut().current_db = "test".to_owned();
    s
}

/// Runs `sql` matching Go `TiDBContext.ExecuteStmt` (recording any returned execution error on
/// `StmtCtx` via `append_error`), returning `(column_names, rows)`.
fn exec_driver(s: &mut Session, sql: &str) -> Result<(Vec<String>, Vec<Vec<String>>), Error> {
    let parsed = s.parse_bytes(sql.as_bytes())?;
    let stmt = parsed.output.stmts.into_iter().next().expect("one stmt");
    let rs = match block_on(s.execute_stmt(stmt, sql)) {
        Ok(rs) => rs,
        Err(err) => {
            s.vars().stmt_ctx().append_error(err.clone());
            return Err(err);
        }
    };
    let Some(mut rs) = rs else {
        return Ok((Vec::new(), Vec::new()));
    };
    let fields = rs.fields(s)?;
    let col_names: Vec<String> = fields.iter().map(|f| f.column_as_name.o.clone()).collect();
    let fts: Vec<tidb_parser::types::FieldType> =
        fields.iter().map(|f| f.column_type.clone()).collect();
    let mut out = Vec::new();
    let mut chk = rs.new_chunk().unwrap();
    loop {
        block_on(rs.next(s, &mut chk)).unwrap();
        if chk.num_rows() == 0 {
            break;
        }
        for r in 0..chk.num_rows() {
            let row = chk.get_row(r);
            let mut vals = Vec::with_capacity(fts.len());
            for (c, ft) in fts.iter().enumerate() {
                if row.is_null(c) {
                    vals.push("NULL".to_owned());
                } else {
                    let d = row.get_datum(c, ft);
                    let s_val = match d.to_string() {
                        Ok(b) => String::from_utf8_lossy(&b).into_owned(),
                        Err(_) => format!("{d:?}"),
                    };
                    vals.push(s_val);
                }
            }
            out.push(vals);
        }
    }
    block_on(rs.close(s)).unwrap();
    Ok((col_names, out))
}

#[test]
fn show_warnings_and_errors_consecutive_and_after_error_stmt() {
    let store = Arc::new(MockStore);
    let mut s = new_session(&store);

    // 1. Warning-producing statement -> two consecutive SHOW WARNINGS return identical rows,
    //    wire warning count is 0, SHOW ERRORS is empty, COUNT(*) and LIMIT work.
    exec_driver(&mut s, "SELECT 1/0, 2/0, 3/0").unwrap();
    assert_eq!(s.vars().stmt_ctx().warning_count(), 3);

    let (cols1, w1) = exec_driver(&mut s, "SHOW WARNINGS").unwrap();
    assert_eq!(cols1, ["Level", "Code", "Message"]);
    assert_eq!(s.vars().stmt_ctx().warning_count(), 0);
    assert_eq!(
        w1,
        vec![
            vec!["Warning", "1365", "Division by 0"],
            vec!["Warning", "1365", "Division by 0"],
            vec!["Warning", "1365", "Division by 0"],
        ]
    );

    let (_, w2) = exec_driver(&mut s, "SHOW WARNINGS").unwrap();
    assert_eq!(s.vars().stmt_ctx().warning_count(), 0);
    assert_eq!(w2, w1, "two consecutive SHOW WARNINGS must be identical");

    let (err_cols, errs) = exec_driver(&mut s, "SHOW ERRORS").unwrap();
    assert_eq!(err_cols, ["Level", "Code", "Message"]);
    assert!(errs.is_empty());

    let (_, cnt_w) = exec_driver(&mut s, "SHOW COUNT(*) WARNINGS").unwrap();
    assert_eq!(cnt_w, vec![vec!["3"]]);
    let (_, cnt_e) = exec_driver(&mut s, "SHOW COUNT(*) ERRORS").unwrap();
    assert_eq!(cnt_e, vec![vec!["0"]]);

    // Still intact after COUNT(*).
    let (_, w3) = exec_driver(&mut s, "SHOW WARNINGS").unwrap();
    assert_eq!(w3, w1);

    let (_, sys_counts) = exec_driver(&mut s, "SELECT @@warning_count, @@error_count").unwrap();
    assert_eq!(sys_counts, vec![vec!["3", "0"]]);

    // 2. Compile error statement (1146) -> SHOW WARNINGS, consecutive SHOW WARNINGS, SHOW ERRORS.
    let err = exec_driver(&mut s, "SELECT * FROM test.no_such_table_r1s2").unwrap_err();
    assert_eq!(err.code(), 1146);

    let (_, ew1) = exec_driver(&mut s, "SHOW WARNINGS").unwrap();
    assert_eq!(s.vars().stmt_ctx().warning_count(), 0);
    assert_eq!(
        ew1,
        vec![vec![
            "Error",
            "1146",
            "Table 'test.no_such_table_r1s2' doesn't exist"
        ]]
    );

    let (_, ew2) = exec_driver(&mut s, "SHOW WARNINGS").unwrap();
    assert_eq!(ew2, ew1, "consecutive SHOW WARNINGS after error must match");

    let (_, ee1) = exec_driver(&mut s, "SHOW ERRORS").unwrap();
    assert_eq!(ee1, ew1);

    let (_, sys_counts_err) = exec_driver(&mut s, "SELECT @@warning_count, @@error_count").unwrap();
    assert_eq!(sys_counts_err, vec![vec!["1", "1"]]);

    // 3. Warning followed by parse error (1064): parse error appends without clearing warning.
    exec_driver(&mut s, "SELECT 1/0").unwrap();
    let parse_err = exec_driver(&mut s, "SELECT FROM").unwrap_err();
    assert_eq!(parse_err.code(), 1064);

    let (_, pw1) = exec_driver(&mut s, "SHOW WARNINGS").unwrap();
    assert_eq!(pw1.len(), 2);
    assert_eq!(pw1[0], vec!["Warning", "1365", "Division by 0"]);
    assert_eq!(pw1[1][0], "Error");
    assert_eq!(pw1[1][1], "1064");

    let (_, pw2) = exec_driver(&mut s, "SHOW WARNINGS").unwrap();
    assert_eq!(pw2, pw1);

    let (_, pe1) = exec_driver(&mut s, "SHOW ERRORS").unwrap();
    assert_eq!(pe1.len(), 1);
    assert_eq!(pe1[0], pw1[1]);

    // 4. sql_select_limit applies to SHOW WARNINGS, NOT to SHOW ERRORS.
    exec_driver(&mut s, "SET sql_select_limit = 0").unwrap();
    let _ = exec_driver(&mut s, "SELECT * FROM test.no_such_table_r1s2").unwrap_err();
    let (_, w_zero) = exec_driver(&mut s, "SHOW WARNINGS").unwrap();
    assert!(
        w_zero.is_empty(),
        "SHOW WARNINGS must obey sql_select_limit=0"
    );
    let (_, e_all) = exec_driver(&mut s, "SHOW ERRORS").unwrap();
    assert_eq!(e_all, ew1, "SHOW ERRORS must ignore sql_select_limit=0");
    exec_driver(&mut s, "SET sql_select_limit = DEFAULT").unwrap();

    // 5. Clean statement clears warnings.
    exec_driver(&mut s, "SELECT 1").unwrap();
    let (_, clean_w) = exec_driver(&mut s, "SHOW WARNINGS").unwrap();
    assert!(clean_w.is_empty());
    let (_, clean_e) = exec_driver(&mut s, "SHOW ERRORS").unwrap();
    assert!(clean_e.is_empty());
}
