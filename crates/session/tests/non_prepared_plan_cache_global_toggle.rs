//! Isolated integration test for `tidb_enable_instance_plan_cache = OFF` with the non-prepared
//! plan cache (`specs/D13.1-plancache/non-prepared-spec.md` §5.2 item 10).
//!
//! Runs in its own integration test binary so toggling the process-global
//! `EnableInstancePlanCache` atomic never races with parallel tests in `tidb-session --lib`.
#![expect(
    clippy::disallowed_methods,
    reason = "test code: blocking waits on the test thread are fine"
)]

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::sync::atomic::Ordering::SeqCst;

use futures::executor::block_on;
use tidb_base::Error;
use tidb_base::mysql::{NotNullFlag, PriKeyFlag, TypeLong};
use tidb_kv::Context;
use tidb_kv::key::Key;
use tidb_kv::kv::{
    BatchGetOption, BatchGetter, Client, ClientSendOption, GetOption, Getter,
    Iterator as KvIterator, KvFuture, OptionValue, Request, Response, ResultSubset, Retriever,
    Snapshot, Storage, Transaction, TxnOption, ValueEntry, new_value_entry,
};
use tidb_kv::version::Version;
use tidb_model::{ColumnInfo, DBInfo, StatePublic, TableInfo};
use tidb_parser::model::CIStr;
use tidb_parser::types::FieldType;
use tidb_session::{Dialect, Session};
use tidb_sessionctx::variable::session::GlobalVarAccessor;
use tidb_sessiontxn::sctx::{Oracle, TsFuture};
use tidb_types::datum::new_int_datum;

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

struct MockIter {
    items: Vec<(Key, Vec<u8>)>,
    idx: usize,
}

impl KvIterator for MockIter {
    fn valid(&self) -> bool {
        self.idx < self.items.len()
    }
    fn key(&self) -> &Key {
        &self.items[self.idx].0
    }
    fn value(&self) -> &[u8] {
        &self.items[self.idx].1
    }
    fn next(&mut self) -> KvFuture<'_, ()> {
        self.idx += 1;
        Box::pin(async { Ok(()) })
    }
    fn close(&mut self) {}
}

struct EmptyCoprResponse;
impl Response for EmptyCoprResponse {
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
        Box::new(EmptyCoprResponse)
    }
    fn is_request_type_supported(&self, _: i64, _: i64) -> bool {
        false
    }
}

struct MockSnap(BTreeMap<Vec<u8>, Vec<u8>>);

impl Getter for MockSnap {
    fn get<'a>(
        &'a self,
        _: &'a Context,
        k: &'a Key,
        _: &'a [GetOption],
    ) -> KvFuture<'a, ValueEntry> {
        let res = match self.0.get(&k.0) {
            Some(v) => Ok(new_value_entry(v.clone(), 0)),
            None => Err(tidb_kv::error::ErrNotExist.clone()),
        };
        Box::pin(async move { res })
    }
}

impl BatchGetter for MockSnap {
    fn batch_get<'a>(
        &'a self,
        _: &'a Context,
        keys: &'a [Key],
        _: &'a [BatchGetOption],
    ) -> KvFuture<'a, HashMap<Vec<u8>, ValueEntry>> {
        let mut out = HashMap::new();
        for k in keys {
            if let Some(v) = self.0.get(&k.0) {
                out.insert(k.0.clone(), new_value_entry(v.clone(), 0));
            }
        }
        Box::pin(async move { Ok(out) })
    }
}

impl Retriever for MockSnap {
    fn iter<'a: 'f, 'f>(
        &'a self,
        k: &'f Key,
        upper: &'f Key,
    ) -> KvFuture<'f, Box<dyn KvIterator + 'a>> {
        let items: Vec<(Key, Vec<u8>)> = self
            .0
            .iter()
            .filter(|(rk, _)| {
                rk.as_slice() >= k.0.as_slice()
                    && (upper.0.is_empty() || rk.as_slice() < upper.0.as_slice())
            })
            .map(|(rk, rv)| (Key(rk.clone()), rv.clone()))
            .collect();
        Box::pin(
            async move { Ok(Box::new(MockIter { items, idx: 0 }) as Box<dyn KvIterator + 'a>) },
        )
    }
    fn iter_reverse<'a: 'f, 'f>(
        &'a self,
        k: &'f Key,
        lower: &'f Key,
    ) -> KvFuture<'f, Box<dyn KvIterator + 'a>> {
        let mut items: Vec<(Key, Vec<u8>)> = self
            .0
            .iter()
            .filter(|(rk, _)| {
                (k.0.is_empty() || rk.as_slice() < k.0.as_slice())
                    && rk.as_slice() >= lower.0.as_slice()
            })
            .map(|(rk, rv)| (Key(rk.clone()), rv.clone()))
            .collect();
        items.reverse();
        Box::pin(
            async move { Ok(Box::new(MockIter { items, idx: 0 }) as Box<dyn KvIterator + 'a>) },
        )
    }
}

impl Snapshot for MockSnap {
    fn set_option(&self, _: isize, _: OptionValue) {}
}

struct MemTxn {
    snap: Arc<MockSnap>,
}

impl Getter for MemTxn {
    fn get<'a>(
        &'a self,
        ctx: &'a Context,
        k: &'a Key,
        opts: &'a [GetOption],
    ) -> KvFuture<'a, ValueEntry> {
        self.snap.get(ctx, k, opts)
    }
}

impl Retriever for MemTxn {
    fn iter<'a: 'f, 'f>(
        &'a self,
        k: &'f Key,
        upper: &'f Key,
    ) -> KvFuture<'f, Box<dyn KvIterator + 'a>> {
        self.snap.iter(k, upper)
    }
    fn iter_reverse<'a: 'f, 'f>(
        &'a self,
        k: &'f Key,
        lower: &'f Key,
    ) -> KvFuture<'f, Box<dyn KvIterator + 'a>> {
        self.snap.iter_reverse(k, lower)
    }
}

impl BatchGetter for MemTxn {
    fn batch_get<'a>(
        &'a self,
        ctx: &'a Context,
        keys: &'a [Key],
        opts: &'a [BatchGetOption],
    ) -> KvFuture<'a, HashMap<Vec<u8>, ValueEntry>> {
        self.snap.batch_get(ctx, keys, opts)
    }
}

impl Transaction for MemTxn {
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
        "txn 100".into()
    }
    fn set_option(&mut self, _: isize, _: OptionValue) {}
    fn get_option(&self, _: isize) -> Option<&(dyn std::any::Any + Send + Sync)> {
        None
    }
    fn is_read_only(&self) -> bool {
        true
    }
    fn start_ts(&self) -> u64 {
        100
    }
    fn valid(&self) -> bool {
        true
    }
    fn get_snapshot(&self) -> Arc<dyn Snapshot> {
        Arc::clone(&self.snap) as Arc<dyn Snapshot>
    }
    fn is_pessimistic(&self) -> bool {
        false
    }
}

struct MockStore(BTreeMap<Vec<u8>, Vec<u8>>);

impl Storage for MockStore {
    fn begin<'a>(&'a self, _: &'a [TxnOption]) -> KvFuture<'a, Box<dyn Transaction>> {
        let snap = Arc::new(MockSnap(self.0.clone()));
        Box::pin(async move { Ok(Box::new(MemTxn { snap }) as Box<dyn Transaction>) })
    }
    fn get_snapshot(&self, _: Version) -> Arc<dyn Snapshot> {
        Arc::new(MockSnap(self.0.clone()))
    }
    fn get_client(&self) -> Arc<dyn Client> {
        Arc::new(NoopClient)
    }
    fn close(&self) -> Result<(), Error> {
        Ok(())
    }
    fn uuid(&self) -> String {
        "mock-non-prep-toggle".into()
    }
    fn current_version<'a>(&'a self, _: &'a str) -> KvFuture<'a, Version> {
        Box::pin(async { Ok(Version { ver: 100 }) })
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
        Box::pin(async { Ok(100) })
    }
    fn get_low_resolution_timestamp_async(&self, _: &str) -> TsFuture {
        Box::pin(async { Ok(100) })
    }
}

struct RestoreInstancePlanCache(bool);

impl Drop for RestoreInstancePlanCache {
    fn drop(&mut self) {
        tidb_sessionctx::variable::tidb_vars::EnableInstancePlanCache.store(self.0, SeqCst);
    }
}

#[test]
fn non_prep_instance_plan_cache_off_never_hits() {
    let prev = tidb_sessionctx::variable::tidb_vars::EnableInstancePlanCache.swap(false, SeqCst);
    let _guard = RestoreInstancePlanCache(prev);

    let mut rows_map = BTreeMap::new();
    let mut enc = tidb_tablecodec::rowcodec::Encoder::default();
    enc.enable = true;
    for id in 1..=3i64 {
        let val = tidb_tablecodec::encode_row(
            None,
            &[new_int_datum(id * 10)],
            &[2],
            None,
            Some(&mut enc),
        )
        .unwrap();
        let key = tidb_tablecodec::encode_row_key_with_handle(
            701,
            &tidb_kv::Handle::Int(tidb_kv::key::IntHandle(id)),
        );
        rows_map.insert(key.0, val);
    }

    let store = Arc::new(MockStore(rows_map));
    let mut ft = FieldType::new(TypeLong);
    ft.set_flen(11);
    ft.set_charset("binary");
    ft.set_collate("binary");
    let mut ft_pk = ft.clone();
    ft_pk.add_flag(NotNullFlag | PriKeyFlag);
    ft.add_flag(NotNullFlag);

    let tbl = TableInfo {
        id: 701,
        dbid: 2,
        name: CIStr::new("t"),
        columns: Some(vec![
            Arc::new(ColumnInfo {
                id: 1,
                name: CIStr::new("id"),
                offset: 0,
                field_type: ft_pk,
                state: StatePublic,
                ..Default::default()
            }),
            Arc::new(ColumnInfo {
                id: 2,
                name: CIStr::new("v"),
                offset: 1,
                field_type: ft,
                state: StatePublic,
                ..Default::default()
            }),
        ]),
        pk_is_handle: true,
        state: StatePublic,
        version: 5,
        revision: 1,
        max_column_id: 2,
        ..Default::default()
    };
    let mut db = DBInfo {
        id: 2,
        name: CIStr::new("test"),
        state: StatePublic,
        ..Default::default()
    };
    db.deprecated.tables = Some(vec![Arc::new(tbl)]);
    let mut b = tidb_infoschema::new_builder(None, None, tidb_infoschema::new_data());
    block_on(b.init_with_db_infos(vec![db], vec![], vec![], 1)).unwrap();
    let is = Arc::new(block_on(b.build(1)));

    let mut s = Session::with_store(
        Dialect::MySQL,
        Box::new(DefaultGlobals),
        Arc::clone(&store) as Arc<dyn Storage>,
        Arc::clone(&store) as Arc<dyn Oracle>,
    );
    s.set_domain_info_schema(is);
    let cache = Arc::new(
        tidb_planner::core::plan_cache_instance::new_instance_plan_cache(64 << 20, 64 << 20),
    );
    s.set_instance_plan_cache(Some(cache));
    s.load_common_global_variables_if_needed().unwrap();
    s.vars_mut().current_db = "test".to_owned();
    s.vars_mut().enable_non_prepared_plan_cache = true;

    let run = |s: &mut Session, sql: &str| {
        let opts = s.vars().parse_options(true);
        let stmt = tidb_parser::parse_bytes(sql.as_bytes(), &opts)
            .unwrap()
            .stmts
            .swap_remove(0);
        let mut rs = block_on(s.execute_stmt(stmt, sql)).unwrap().unwrap();
        let mut chk = rs.new_chunk().unwrap();
        block_on(rs.next(s, &mut chk)).unwrap();
        block_on(rs.close(s)).unwrap();
    };

    // With tidb_enable_instance_plan_cache = OFF, repeated literal queries never hit.
    for sql in [
        "SELECT id, v FROM t WHERE id BETWEEN 1 AND 2 ORDER BY id",
        "SELECT id, v FROM t WHERE id BETWEEN 2 AND 3 ORDER BY id",
    ] {
        run(&mut s, sql);
        assert!(
            !s.vars().found_in_plan_cache,
            "tidb_enable_instance_plan_cache=OFF must keep @@last_plan_from_cache == 0"
        );
    }

    // Re-enabling tidb_enable_instance_plan_cache = ON restores miss -> hit behavior.
    tidb_sessionctx::variable::tidb_vars::EnableInstancePlanCache.store(true, SeqCst);
    run(
        &mut s,
        "SELECT id, v FROM t WHERE id BETWEEN 1 AND 2 ORDER BY id",
    );
    assert!(!s.vars().found_in_plan_cache);
    run(
        &mut s,
        "SELECT id, v FROM t WHERE id BETWEEN 2 AND 3 ORDER BY id",
    );
    assert!(
        s.vars().found_in_plan_cache,
        "tidb_enable_instance_plan_cache=ON must hit on second query"
    );
}
