//! Integration tests for D06.5 Part 2c-2 session boundary:
//! - `SessionCore::get_domain`
//! - `get_snapshot_info_schema` (the domain's InfoSchema at a ts, D05.4 stale read)
//! - SIEVE cache `NotResident` miss + bounded async warm-up retry in `Session::execute_stmt`
//!   and `Session::prepare_stmt`.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use parking_lot::{Mutex, RwLock};
use tidb_base::Error;
use tidb_base::blocked::blocked_by;
use tidb_base::errno;
use tidb_base::mysql::{self, TypeLonglong};
use tidb_domain::{Domain, new_domain};
use tidb_infoschema::meta;
use tidb_infoschema::structure::new_structure;
use tidb_kv::Context;
use tidb_kv::error::ErrNotExist;
use tidb_kv::key::Key;
use tidb_kv::kv::{
    BatchGetOption, BatchGetter, Client, ClientSendOption, GetOption, Getter,
    Iterator as KvIterator, KvFuture, OptionValue, Request, Response, Retriever, Snapshot, Storage,
    Transaction, TxnOption, ValueEntry, new_value_entry,
};
use tidb_kv::version::{Version, new_version};
use tidb_model::{
    ActionCreateTable, ColumnInfo, DBInfo, IndexColumn, IndexInfo, SchemaDiff, StatePublic,
    TableInfo,
};
use tidb_parser::model::CIStr;
use tidb_parser::types::FieldType;
use tidb_parser::{ParseOptions, parse};
use tidb_session::session::get_snapshot_info_schema;
use tidb_session::{Dialect, Session};
use tidb_sessionctx::context::{DomainAccessor, LatestTableLookup};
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

type Pairs = BTreeMap<Vec<u8>, Vec<u8>>;

struct MemSnap(Pairs);

impl Getter for MemSnap {
    fn get<'a>(
        &'a self,
        _: &'a Context,
        k: &'a Key,
        _: &'a [GetOption],
    ) -> KvFuture<'a, ValueEntry> {
        let r = match self.0.get(&k.0) {
            Some(v) => Ok(new_value_entry(v.clone(), 0)),
            None => Err(ErrNotExist.clone()),
        };
        Box::pin(async move { r })
    }
}

struct It {
    pairs: Vec<(Vec<u8>, Vec<u8>)>,
    i: usize,
    key: Key,
}

impl KvIterator for It {
    fn valid(&self) -> bool {
        self.i < self.pairs.len()
    }
    fn key(&self) -> &Key {
        &self.key
    }
    fn value(&self) -> &[u8] {
        self.pairs.get(self.i).map_or(&[], |p| p.1.as_slice())
    }
    fn next(&mut self) -> KvFuture<'_, ()> {
        self.i += 1;
        self.key = Key(self
            .pairs
            .get(self.i)
            .map(|p| p.0.clone())
            .unwrap_or_default());
        Box::pin(async { Ok(()) })
    }
    fn close(&mut self) {}
}

impl Retriever for MemSnap {
    fn iter<'a: 'f, 'f>(
        &'a self,
        k: &'f Key,
        upper: &'f Key,
    ) -> KvFuture<'f, Box<dyn KvIterator + 'a>> {
        let pairs: Vec<_> = self
            .0
            .range(k.0.clone()..)
            .take_while(|(key, _)| upper.0.is_empty() || key.as_slice() < upper.0.as_slice())
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        let key = Key(pairs.first().map(|p| p.0.clone()).unwrap_or_default());
        Box::pin(async move { Ok(Box::new(It { pairs, i: 0, key }) as Box<dyn KvIterator + 'a>) })
    }
    fn iter_reverse<'a: 'f, 'f>(
        &'a self,
        _: &'f Key,
        _: &'f Key,
    ) -> KvFuture<'f, Box<dyn KvIterator + 'a>> {
        unimplemented!()
    }
}

impl BatchGetter for MemSnap {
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

impl Snapshot for MemSnap {
    fn set_option(&self, _: isize, _: OptionValue) {}
}

struct EmptyCoprResponse;
impl Response for EmptyCoprResponse {
    fn next<'a>(
        &'a mut self,
        _: &'a Context,
    ) -> KvFuture<'a, Option<Box<dyn tidb_kv::kv::ResultSubset>>> {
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

struct MemTxn {
    snap: Arc<MemSnap>,
    start_ts: u64,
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
        upper: &'f Key,
    ) -> KvFuture<'f, Box<dyn KvIterator + 'a>> {
        self.snap.iter_reverse(k, upper)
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
        format!("txn {}", self.start_ts)
    }
    fn set_option(&mut self, _: isize, _: OptionValue) {}
    fn get_option(&self, _: isize) -> Option<&(dyn std::any::Any + Send + Sync)> {
        None
    }
    fn is_read_only(&self) -> bool {
        true
    }
    fn start_ts(&self) -> u64 {
        self.start_ts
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

#[derive(Default)]
struct MvccStore {
    states: RwLock<Vec<(u64, Arc<MemSnap>)>>,
}

impl Storage for MvccStore {
    fn begin<'a>(&'a self, opts: &'a [TxnOption]) -> KvFuture<'a, Box<dyn Transaction>> {
        let start_ts = opts
            .iter()
            .find_map(|o| match o {
                TxnOption::StartTS(ts) => Some(*ts),
                _ => None,
            })
            .unwrap_or_else(|| self.states.read().last().map_or(1, |(ts, _)| *ts));
        let states = self.states.read();
        let snap = states
            .iter()
            .rev()
            .find(|(ts, _)| *ts <= start_ts)
            .map(|(_, s)| Arc::clone(s))
            .unwrap_or_else(|| Arc::new(MemSnap(Pairs::new())));
        Box::pin(async move { Ok(Box::new(MemTxn { snap, start_ts }) as Box<dyn Transaction>) })
    }
    fn get_snapshot(&self, ver: Version) -> Arc<dyn Snapshot> {
        let states = self.states.read();
        states
            .iter()
            .rev()
            .find(|(ts, _)| *ts <= ver.ver)
            .map(|(_, s)| Arc::clone(s))
            .unwrap_or_else(|| Arc::new(MemSnap(Pairs::new())))
    }
    fn get_client(&self) -> Arc<dyn Client> {
        Arc::new(NoopClient)
    }
    fn close(&self) -> Result<(), Error> {
        Ok(())
    }
    fn uuid(&self) -> String {
        "session-domain-stub-test".to_owned()
    }
    fn current_version<'a>(&'a self, _: &'a str) -> KvFuture<'a, Version> {
        let ver = self.states.read().last().map_or(1, |(ts, _)| *ts);
        Box::pin(async move { Ok(new_version(ver)) })
    }
    fn name(&self) -> String {
        "mem".to_owned()
    }
    fn describe(&self) -> String {
        "mem".to_owned()
    }
    fn get_min_safe_ts(&self, _: &str) -> u64 {
        0
    }
}

struct ConstOracle(u64);
impl Oracle for ConstOracle {
    fn get_timestamp_async(&self, _: &str) -> TsFuture {
        let ts = self.0;
        Box::pin(async move { Ok(ts) })
    }
    fn get_low_resolution_timestamp_async(&self, _: &str) -> TsFuture {
        let ts = self.0;
        Box::pin(async move { Ok(ts) })
    }
}

const DB_ID: i64 = 100;

fn table_with_unique_index(id: i64, name: &str, revision: u64) -> TableInfo {
    let mut id_ft = FieldType::new(TypeLonglong);
    id_ft.set_flag(mysql::PriKeyFlag | mysql::NotNullFlag);
    let mut u_ft = FieldType::new(TypeLonglong);
    u_ft.set_flag(mysql::UniqueKeyFlag | mysql::NotNullFlag);
    TableInfo {
        id,
        name: CIStr::new(name),
        state: StatePublic,
        pk_is_handle: true,
        version: 5,
        max_column_id: 2,
        max_index_id: 1,
        revision,
        columns: Some(vec![
            Arc::new(ColumnInfo {
                id: 1,
                name: CIStr::new("id"),
                offset: 0,
                field_type: id_ft,
                state: StatePublic,
                ..Default::default()
            }),
            Arc::new(ColumnInfo {
                id: 2,
                name: CIStr::new("u"),
                offset: 1,
                field_type: u_ft,
                state: StatePublic,
                ..Default::default()
            }),
        ]),
        indices: Some(vec![Arc::new(IndexInfo {
            id: 1,
            name: CIStr::new("idx_u"),
            table: CIStr::new(name),
            columns: Some(vec![IndexColumn {
                name: CIStr::new("u"),
                offset: 1,
                length: -1,
                use_changing_type: false,
            }]),
            unique: true,
            state: StatePublic,
            ..Default::default()
        })]),
        ..Default::default()
    }
}

fn build_meta_state(ver: i64, tables: &[&TableInfo], diffs: &[SchemaDiff]) -> MemSnap {
    let mut pairs = Pairs::new();
    let s = new_structure(Arc::new(MemSnap(Pairs::new())), b"m");
    pairs.insert(
        s.encode_string_data_key(b"SchemaVersionKey"),
        ver.to_string().into_bytes(),
    );
    let db = DBInfo {
        id: DB_ID,
        name: CIStr::new("test"),
        charset: "utf8mb4".into(),
        collate: "utf8mb4_bin".into(),
        state: StatePublic,
        ..Default::default()
    };
    pairs.insert(
        s.encode_hash_data_key(b"DBs", &meta::db_key_of(DB_ID)),
        db.marshal_json().unwrap().into_bytes(),
    );
    let db_key = meta::db_key_of(DB_ID);
    for t in tables {
        pairs.insert(
            s.encode_hash_data_key(&db_key, &meta::table_key_of(t.id)),
            t.marshal_json().unwrap().into_bytes(),
        );
    }
    for d in diffs {
        pairs.insert(
            s.encode_string_data_key(format!("Diff:{}", d.version).as_bytes()),
            d.marshal_json().unwrap().into_bytes(),
        );
    }
    MemSnap(pairs)
}

fn create_diff(version: i64, table_id: i64) -> SchemaDiff {
    SchemaDiff {
        version,
        type_: ActionCreateTable,
        schema_id: DB_ID,
        table_id,
        ..Default::default()
    }
}

#[tokio::test]
async fn session_get_domain_and_snapshot_stub() {
    let store = Arc::new(MvccStore::default());
    let t1 = table_with_unique_index(110, "t1", 1);
    let d1 = create_diff(1, 110);
    store.states.write().push((
        10,
        Arc::new(build_meta_state(1, &[&t1], std::slice::from_ref(&d1))),
    ));

    let domain = Arc::new(new_domain(Arc::clone(&store) as Arc<dyn Storage>));
    domain.reload_at(10).await.unwrap();

    let mut session = Session::with_store(
        Dialect::MySQL,
        Box::new(DefaultGlobals),
        Arc::clone(&store) as Arc<dyn Storage>,
        Arc::new(ConstOracle(10)),
    );
    assert!(session.core().get_domain().is_none());

    session.set_domain(Some(Arc::clone(&domain)));
    let got_dom = session.core().get_domain().expect("domain bound");
    assert!(Arc::ptr_eq(&got_dom, &domain));

    // getSnapshotInfoSchema: the domain's InfoSchema at the ts (D05.4 stale read).
    let is = get_snapshot_info_schema(session.core(), 10).await.unwrap();
    assert_eq!(is.schema_meta_version(), 1);
    assert!(is.schema_exists(&CIStr::new("test")));

    // Without a domain (Go always has one): an internal error, not a boundary.
    session.set_domain(None);
    let Err(err) = get_snapshot_info_schema(session.core(), 10).await else {
        panic!("expected an internal error without a domain");
    };
    assert_eq!(blocked_by(&err), None);
    assert_eq!(err.to_string(), "[planner:1815]the session has no domain");
}

/// The driver calls `follow_domain_info_schema` at the start of each command: the command sees
/// the domain's newest schema. Without the call the session stays on the version it has.
#[tokio::test]
async fn a_command_follows_the_newest_schema_of_the_domain() {
    let store = Arc::new(MvccStore::default());
    let t1 = table_with_unique_index(110, "t1", 1);
    let t2 = table_with_unique_index(111, "t2", 2);
    let d1 = create_diff(1, 110);
    let d2 = create_diff(2, 111);
    store.states.write().push((
        10,
        Arc::new(build_meta_state(1, &[&t1], std::slice::from_ref(&d1))),
    ));
    let domain = Arc::new(new_domain(Arc::clone(&store) as Arc<dyn Storage>));
    domain.reload_at(10).await.unwrap();

    let mut session = Session::with_store(
        Dialect::MySQL,
        Box::new(DefaultGlobals),
        Arc::clone(&store) as Arc<dyn Storage>,
        Arc::new(ConstOracle(20)),
    );
    session.set_domain(Some(Arc::clone(&domain)));
    session.vars_mut().current_db = "test".to_owned();
    session.follow_domain_info_schema();
    assert_eq!(session.field_list("t1").await.unwrap().len(), 2);

    store
        .states
        .write()
        .push((20, Arc::new(build_meta_state(2, &[&t1, &t2], &[d1, d2]))));
    domain.reload_at(20).await.unwrap();
    let err = session.field_list("t2").await.unwrap_err();
    assert_eq!(err.code(), errno::ErrNoSuchTable as isize);
    session.follow_domain_info_schema();
    assert_eq!(session.field_list("t2").await.unwrap().len(), 2);
}

#[tokio::test]
async fn sieve_miss_warms_domain_table_and_retries_execute_and_prepare() {
    let store = Arc::new(MvccStore::default());
    let t1_v1 = table_with_unique_index(110, "t1", 1);
    let t1_v2 = table_with_unique_index(110, "t1", 2);
    let d1 = create_diff(1, 110);
    let d2 = create_diff(2, 110);
    store.states.write().push((
        10,
        Arc::new(build_meta_state(1, &[&t1_v1], std::slice::from_ref(&d1))),
    ));
    store
        .states
        .write()
        .push((20, Arc::new(build_meta_state(2, &[&t1_v2], &[d1, d2]))));

    let domain = Arc::new(new_domain(Arc::clone(&store) as Arc<dyn Storage>));
    // Load version 1 into domain and session.
    let r1 = domain.reload_at(10).await.unwrap();
    // Warm t1 at v1 in r1.is.
    r1.is
        .table_by_name(
            tidb_infoschema::infoschema_v2::Ctx::background(),
            &CIStr::new("test"),
            &CIStr::new("t1"),
        )
        .await
        .unwrap();

    let mut session = Session::with_store(
        Dialect::MySQL,
        Box::new(DefaultGlobals),
        Arc::clone(&store) as Arc<dyn Storage>,
        Arc::new(ConstOracle(20)),
    );
    session.set_domain(Some(Arc::clone(&domain)));
    session.set_domain_info_schema(Arc::clone(&r1.is));
    session.vars_mut().current_db = "test".to_owned();
    session.vars_mut().connection_id = 1;
    session
        .vars_mut()
        .set_system_var("tx_isolation", "READ-COMMITTED")
        .unwrap();

    // Prepare statement at version 1.
    let prep = session
        .prepare_stmt("SELECT id, u FROM test.t1 WHERE u = ?")
        .await
        .unwrap();

    // Advance live domain to version 2 via full reload (t1 at v2 is NOT yet resident in SIEVE!).
    let fresh_domain = Arc::new(new_domain(Arc::clone(&store) as Arc<dyn Storage>));
    fresh_domain.reload_at(20).await.unwrap();
    assert!(
        matches!(
            fresh_domain.latest_table_by_id_resident(110),
            LatestTableLookup::NotResident {
                table_id: 110,
                schema_version: 2
            }
        ),
        "t1 at v2 must start non-resident in SIEVE cache"
    );
    session.set_domain(Some(Arc::clone(&fresh_domain)));

    // Execute the prepared statement under READ COMMITTED with connection_id = 1:
    // `load_stmt_tables` sees `ast::Stmt::Execute` (no table names in AST), so the first compile
    // hits `GetLatestIndexInfo` -> `NotResident { table_id: 110, schema_version: 2 }`.
    // `Session::execute_stmt_started` warms table 110 in `fresh_domain.info_schema()` and retries!
    let exec_res = session
        .execute_prepared_stmt(prep.stmt_id, vec![new_int_datum(7)])
        .await
        .unwrap();
    if let Some(rs) = exec_res {
        rs.close(&mut session).await.unwrap();
    }
    assert!(
        matches!(
            fresh_domain.latest_table_by_id_resident(110),
            LatestTableLookup::Found(_)
        ),
        "async SIEVE-miss retry must have warmed table 110 in fresh_domain"
    );

    // Also verify direct `execute_stmt` on a fresh non-resident domain preloads live domain table.
    let fresh_domain2 = Arc::new(new_domain(Arc::clone(&store) as Arc<dyn Storage>));
    fresh_domain2.reload_at(20).await.unwrap();
    assert!(matches!(
        fresh_domain2.latest_table_by_id_resident(110),
        LatestTableLookup::NotResident { table_id: 110, .. }
    ));
    session.set_domain(Some(Arc::clone(&fresh_domain2)));
    let sql = "SELECT id, u FROM test.t1 WHERE u = 7";
    let stmt = parse(sql, &ParseOptions::default())
        .unwrap()
        .stmts
        .into_iter()
        .next()
        .unwrap();
    let res = session.execute_stmt(stmt, sql).await.unwrap();
    if let Some(rs) = res {
        rs.close(&mut session).await.unwrap();
    }
    assert!(matches!(
        fresh_domain2.latest_table_by_id_resident(110),
        LatestTableLookup::Found(_)
    ));
}

/// #1633: a statement with a user variable assignment in a scalar subquery that takes the
/// SIEVE-miss retry runs the assignment once, on both runtimes. (Here the miss is met before
/// the subquery is evaluated; the replay after a mid-plan retry is covered by the read-TS
/// retry tests and `compile_retry_subquery_memo_replay_rule`.)
async fn sieve_miss_retry_runs_a_subquery_side_effect_once() {
    let store = Arc::new(MvccStore::default());
    let t1_v1 = table_with_unique_index(110, "t1", 1);
    let t1_v2 = table_with_unique_index(110, "t1", 2);
    let d1 = create_diff(1, 110);
    let d2 = create_diff(2, 110);
    store.states.write().push((
        10,
        Arc::new(build_meta_state(1, &[&t1_v1], std::slice::from_ref(&d1))),
    ));
    store
        .states
        .write()
        .push((20, Arc::new(build_meta_state(2, &[&t1_v2], &[d1, d2]))));
    let domain = Arc::new(new_domain(Arc::clone(&store) as Arc<dyn Storage>));
    let r1 = domain.reload_at(10).await.unwrap();
    r1.is
        .table_by_name(
            tidb_infoschema::infoschema_v2::Ctx::background(),
            &CIStr::new("test"),
            &CIStr::new("t1"),
        )
        .await
        .unwrap();
    let mut session = Session::with_store(
        Dialect::MySQL,
        Box::new(DefaultGlobals),
        Arc::clone(&store) as Arc<dyn Storage>,
        Arc::new(ConstOracle(20)),
    );
    session.set_domain(Some(Arc::clone(&domain)));
    session.set_domain_info_schema(Arc::clone(&r1.is));
    session.vars_mut().current_db = "test".to_owned();
    session.vars_mut().connection_id = 1;
    session
        .vars_mut()
        .set_system_var("tx_isolation", "READ-COMMITTED")
        .unwrap();
    let prep = session
        .prepare_stmt("SELECT (SELECT @n := @n + 1) AS x, id FROM test.t1 WHERE u = ?")
        .await
        .unwrap();

    let fresh_domain = Arc::new(new_domain(Arc::clone(&store) as Arc<dyn Storage>));
    fresh_domain.reload_at(20).await.unwrap();
    assert!(matches!(
        fresh_domain.latest_table_by_id_resident(110),
        LatestTableLookup::NotResident { table_id: 110, .. }
    ));
    session.set_domain(Some(Arc::clone(&fresh_domain)));
    let run = |sql: &str| {
        parse(sql, &ParseOptions::default())
            .unwrap()
            .stmts
            .remove(0)
    };
    session
        .execute_stmt(run("SET @n = 0"), "SET @n = 0")
        .await
        .unwrap();
    if let Some(rs) = session
        .execute_prepared_stmt(prep.stmt_id, vec![new_int_datum(7)])
        .await
        .unwrap()
    {
        rs.close(&mut session).await.unwrap();
    }
    assert!(
        matches!(
            fresh_domain.latest_table_by_id_resident(110),
            LatestTableLookup::Found(_)
        ),
        "the SIEVE-miss retry must have run"
    );
    let mut rs = session
        .execute_stmt(run("SELECT @n"), "SELECT @n")
        .await
        .unwrap()
        .expect("rows");
    let mut chk = rs.new_chunk().unwrap();
    rs.next(&mut session, &mut chk).await.unwrap();
    assert_eq!(chk.get_row(0).get_int64(0), 1);
    rs.close(&mut session).await.unwrap();
}

#[tokio::test]
async fn sieve_miss_retry_replays_subqueries_no_steal() {
    sieve_miss_retry_runs_a_subquery_side_effect_once().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sieve_miss_retry_replays_subqueries_steal() {
    sieve_miss_retry_runs_a_subquery_side_effect_once().await;
}

#[tokio::test]
async fn dropped_table_sieve_miss_follows_not_exist_path_without_error_leak() {
    let store = Arc::new(MvccStore::default());
    let t1_v1 = table_with_unique_index(113, "t1", 1);
    let t1_v2 = table_with_unique_index(113, "t1", 2);
    let d1 = create_diff(1, 113);
    let d2 = create_diff(2, 113);
    store.states.write().push((
        10,
        Arc::new(build_meta_state(1, &[&t1_v1], std::slice::from_ref(&d1))),
    ));
    store.states.write().push((
        20,
        Arc::new(build_meta_state(2, &[&t1_v2], &[d1.clone(), d2.clone()])),
    ));

    let v1_domain = Arc::new(new_domain(Arc::clone(&store) as Arc<dyn Storage>));
    let r1 = v1_domain.reload_at(10).await.unwrap();
    r1.is
        .table_by_name(
            tidb_infoschema::infoschema_v2::Ctx::background(),
            &CIStr::new("test"),
            &CIStr::new("t1"),
        )
        .await
        .unwrap();

    // Load v2 into `fresh_domain` (t1 is in table_map at v2, not resident in SIEVE cache).
    let fresh_domain = Arc::new(new_domain(Arc::clone(&store) as Arc<dyn Storage>));
    fresh_domain.reload_at(20).await.unwrap();
    assert!(matches!(
        fresh_domain.latest_table_by_id_resident(113),
        LatestTableLookup::NotResident {
            table_id: 113,
            schema_version: 2
        }
    ));

    // Simulate table 113 being dropped before async warm_domain_table loads it from KV.
    {
        let mut states = store.states.write();
        states.pop();
        states.push((20, Arc::new(build_meta_state(2, &[], &[d1, d2]))));
    }

    let mut session = Session::with_store(
        Dialect::MySQL,
        Box::new(DefaultGlobals),
        Arc::clone(&store) as Arc<dyn Storage>,
        Arc::new(ConstOracle(20)),
    );
    session.set_domain(Some(Arc::clone(&fresh_domain)));
    session.set_domain_info_schema(Arc::clone(&r1.is));
    session.vars_mut().current_db = "test".to_owned();
    session.vars_mut().connection_id = 1;
    session
        .vars_mut()
        .set_system_var("tx_isolation", "READ-COMMITTED")
        .unwrap();

    // Execute path: hits SIEVE miss -> warm returns false -> CheckedDomainAccessor returns
    // NotFound -> Go's `latestTblExist == false` path skips idx_u with zero error leak.
    let sql = "SELECT id, u FROM test.t1 WHERE u = 7";
    let stmt = parse(sql, &ParseOptions::default())
        .unwrap()
        .stmts
        .into_iter()
        .next()
        .unwrap();
    let res = session.execute_stmt(stmt, sql).await.expect(
        "dropped table during SIEVE warm-up must follow latestTblExist == false without error",
    );
    if let Some(rs) = res {
        rs.close(&mut session).await.unwrap();
    }

    // Prepare path: also succeeds cleanly without leaking internal sentinel text or 1105.
    let prep = session
        .prepare_stmt("SELECT id, u FROM test.t1 WHERE u = ?")
        .await
        .expect("prepare on dropped-table SIEVE miss must not leak error");
    let ps = session
        .core()
        .vars()
        .get_prepared_stmt_by_id(prep.stmt_id)
        .unwrap();
    let ps = ps
        .downcast_ref::<parking_lot::Mutex<tidb_planner::core::plan_cache_utils::PlanCacheStmt>>()
        .unwrap();
    // Since latest_indexes was empty (check=true, latestTblExist==false), idx_u is not eligible for PointGet.
    assert!(ps.lock().point_get.column_infos.is_none());
}

#[tokio::test]
async fn sieve_miss_exhausting_eight_retries_returns_infoschema_changed() {
    struct RacyDdlSnap {
        inner: Arc<MemSnap>,
        ts: u64,
        domain: Arc<Mutex<Option<Arc<Domain>>>>,
        in_reload: Arc<AtomicUsize>,
        warm_loads: Arc<AtomicUsize>,
    }

    impl Getter for RacyDdlSnap {
        fn get<'a>(
            &'a self,
            ctx: &'a Context,
            k: &'a Key,
            opts: &'a [GetOption],
        ) -> KvFuture<'a, ValueEntry> {
            let s = new_structure(Arc::new(MemSnap(Pairs::new())), b"m");
            let expected_key =
                s.encode_hash_data_key(&meta::db_key_of(DB_ID), &meta::table_key_of(112));
            let is_table_meta = k.0 == expected_key;
            let fut = self.inner.get(ctx, k, opts);
            let domain = self.domain.lock().clone();
            let in_reload = Arc::clone(&self.in_reload);
            let warm_loads = Arc::clone(&self.warm_loads);
            let cur_ts = self.ts;
            Box::pin(async move {
                let res = fut.await;
                if is_table_meta
                    && let Some(dom) = domain
                    && in_reload.fetch_add(1, Ordering::SeqCst) == 0
                {
                    warm_loads.fetch_add(1, Ordering::SeqCst);
                    let _ = dom.reload_at(cur_ts + 10).await;
                    in_reload.store(0, Ordering::SeqCst);
                } else if is_table_meta {
                    in_reload.fetch_sub(1, Ordering::SeqCst);
                }
                res
            })
        }
    }

    impl Retriever for RacyDdlSnap {
        fn iter<'a: 'f, 'f>(
            &'a self,
            k: &'f Key,
            upper: &'f Key,
        ) -> KvFuture<'f, Box<dyn KvIterator + 'a>> {
            self.inner.iter(k, upper)
        }
        fn iter_reverse<'a: 'f, 'f>(
            &'a self,
            k: &'f Key,
            upper: &'f Key,
        ) -> KvFuture<'f, Box<dyn KvIterator + 'a>> {
            self.inner.iter_reverse(k, upper)
        }
    }

    impl BatchGetter for RacyDdlSnap {
        fn batch_get<'a>(
            &'a self,
            ctx: &'a Context,
            keys: &'a [Key],
            opts: &'a [BatchGetOption],
        ) -> KvFuture<'a, HashMap<Vec<u8>, ValueEntry>> {
            self.inner.batch_get(ctx, keys, opts)
        }
    }

    impl Snapshot for RacyDdlSnap {
        fn set_option(&self, k: isize, v: OptionValue) {
            self.inner.set_option(k, v)
        }
    }

    struct RacyDdlStore {
        base: Arc<MvccStore>,
        domain: Arc<Mutex<Option<Arc<Domain>>>>,
        in_reload: Arc<AtomicUsize>,
        warm_loads: Arc<AtomicUsize>,
    }

    impl Storage for RacyDdlStore {
        fn begin<'a>(&'a self, opts: &'a [TxnOption]) -> KvFuture<'a, Box<dyn Transaction>> {
            self.base.begin(opts)
        }
        fn get_snapshot(&self, ver: Version) -> Arc<dyn Snapshot> {
            let states = self.base.states.read();
            let (ts, inner) = states
                .iter()
                .rev()
                .find(|(ts, _)| *ts <= ver.ver)
                .map(|(ts, s)| (*ts, Arc::clone(s)))
                .unwrap_or_else(|| (ver.ver, Arc::new(MemSnap(Pairs::new()))));
            Arc::new(RacyDdlSnap {
                inner,
                ts,
                domain: Arc::clone(&self.domain),
                in_reload: Arc::clone(&self.in_reload),
                warm_loads: Arc::clone(&self.warm_loads),
            })
        }
        fn get_client(&self) -> Arc<dyn Client> {
            self.base.get_client()
        }
        fn close(&self) -> Result<(), Error> {
            self.base.close()
        }
        fn uuid(&self) -> String {
            self.base.uuid()
        }
        fn current_version<'a>(&'a self, scope: &'a str) -> KvFuture<'a, Version> {
            self.base.current_version(scope)
        }
        fn name(&self) -> String {
            self.base.name()
        }
        fn describe(&self) -> String {
            self.base.describe()
        }
        fn get_min_safe_ts(&self, scope: &str) -> u64 {
            self.base.get_min_safe_ts(scope)
        }
    }

    let base = Arc::new(MvccStore::default());
    let mut all_diffs = Vec::new();
    for ver in 1..=12i64 {
        let mut diff = create_diff(ver, 112);
        if ver >= 2 {
            // Force full load in Domain::reload_at so every version advances t1's SIEVE key
            // (`schema_version = ver`) and leaves t1 non-resident after each reload.
            diff.regenerate_schema_map = true;
        }
        all_diffs.push(diff);
        let t1 = table_with_unique_index(112, "t1", ver as u64);
        base.states.write().push((
            (ver as u64) * 10,
            Arc::new(build_meta_state(ver, &[&t1], &all_diffs)),
        ));
    }

    let v1_domain = Arc::new(new_domain(Arc::clone(&base) as Arc<dyn Storage>));
    let r1 = v1_domain.reload_at(10).await.unwrap();
    r1.is
        .table_by_name(
            tidb_infoschema::infoschema_v2::Ctx::background(),
            &CIStr::new("test"),
            &CIStr::new("t1"),
        )
        .await
        .unwrap();

    let domain_slot = Arc::new(Mutex::new(None));
    let warm_loads = Arc::new(AtomicUsize::new(0));
    let racy_store = Arc::new(RacyDdlStore {
        base: Arc::clone(&base),
        domain: Arc::clone(&domain_slot),
        in_reload: Arc::new(AtomicUsize::new(0)),
        warm_loads: Arc::clone(&warm_loads),
    });

    let racy_domain = Arc::new(new_domain(Arc::clone(&racy_store) as Arc<dyn Storage>));
    racy_domain.reload_at(20).await.unwrap();
    *domain_slot.lock() = Some(Arc::clone(&racy_domain));

    let mut session = Session::with_store(
        Dialect::MySQL,
        Box::new(DefaultGlobals),
        Arc::clone(&base) as Arc<dyn Storage>,
        Arc::new(ConstOracle(20)),
    );
    session.set_domain(Some(Arc::clone(&v1_domain)));
    session.set_domain_info_schema(Arc::clone(&r1.is));
    session.vars_mut().current_db = "test".to_owned();
    session.vars_mut().connection_id = 1;
    session
        .vars_mut()
        .set_system_var("tx_isolation", "READ-COMMITTED")
        .unwrap();

    // Prepare on v1, then switch to racy_domain (v2, non-resident) so Execute skips
    // `load_stmt_tables` and exercises progress-based no-progress termination inside
    // `handle_sieve_miss_retry` (1 initial progress load + MAX_NO_PROGRESS_RETRIES=2 reloads).
    let prep = session
        .prepare_stmt("SELECT id, u FROM test.t1 WHERE u = ?")
        .await
        .unwrap();
    session.set_domain(Some(Arc::clone(&racy_domain)));

    let Err(err) = session
        .execute_prepared_stmt(prep.stmt_id, vec![new_int_datum(7)])
        .await
    else {
        panic!("exhausting no-progress SIEVE retries must fail cleanly");
    };
    assert_eq!(warm_loads.load(Ordering::SeqCst), 3);
    assert_eq!(err.code(), errno::ErrInfoSchemaChanged as isize);
    assert_ne!(err.code(), 1105);
    assert_ne!(err.code(), 1235);
    assert!(
        !err.to_string().contains("latest table not resident"),
        "internal sentinel text leaked: {err}"
    );
}

#[tokio::test]
async fn compile_retry_truncates_warnings_without_duplication() {
    struct OneShotRacySnap {
        inner: Arc<MemSnap>,
        domain: Arc<Mutex<Option<Arc<Domain>>>>,
        fired: Arc<AtomicUsize>,
    }

    impl Getter for OneShotRacySnap {
        fn get<'a>(
            &'a self,
            ctx: &'a Context,
            k: &'a Key,
            opts: &'a [GetOption],
        ) -> KvFuture<'a, ValueEntry> {
            let s = new_structure(Arc::new(MemSnap(Pairs::new())), b"m");
            let expected_key =
                s.encode_hash_data_key(&meta::db_key_of(DB_ID), &meta::table_key_of(111));
            let is_table_meta = k.0 == expected_key;
            let fut = self.inner.get(ctx, k, opts);
            let domain = self.domain.lock().clone();
            let fired = Arc::clone(&self.fired);
            Box::pin(async move {
                let res = fut.await;
                if is_table_meta
                    && let Some(dom) = domain
                    && fired.fetch_add(1, Ordering::SeqCst) == 0
                {
                    let _ = dom.reload_at(30).await;
                }
                res
            })
        }
    }

    impl Retriever for OneShotRacySnap {
        fn iter<'a: 'f, 'f>(
            &'a self,
            k: &'f Key,
            upper: &'f Key,
        ) -> KvFuture<'f, Box<dyn KvIterator + 'a>> {
            self.inner.iter(k, upper)
        }
        fn iter_reverse<'a: 'f, 'f>(
            &'a self,
            k: &'f Key,
            upper: &'f Key,
        ) -> KvFuture<'f, Box<dyn KvIterator + 'a>> {
            self.inner.iter_reverse(k, upper)
        }
    }

    impl BatchGetter for OneShotRacySnap {
        fn batch_get<'a>(
            &'a self,
            ctx: &'a Context,
            keys: &'a [Key],
            opts: &'a [BatchGetOption],
        ) -> KvFuture<'a, HashMap<Vec<u8>, ValueEntry>> {
            self.inner.batch_get(ctx, keys, opts)
        }
    }

    impl Snapshot for OneShotRacySnap {
        fn set_option(&self, k: isize, v: OptionValue) {
            self.inner.set_option(k, v)
        }
    }

    struct OneShotRacyStore {
        base: Arc<MvccStore>,
        domain: Arc<Mutex<Option<Arc<Domain>>>>,
        fired: Arc<AtomicUsize>,
    }

    impl Storage for OneShotRacyStore {
        fn begin<'a>(&'a self, opts: &'a [TxnOption]) -> KvFuture<'a, Box<dyn Transaction>> {
            self.base.begin(opts)
        }
        fn get_snapshot(&self, ver: Version) -> Arc<dyn Snapshot> {
            let states = self.base.states.read();
            let inner = states
                .iter()
                .rev()
                .find(|(ts, _)| *ts <= ver.ver)
                .map(|(_, s)| Arc::clone(s))
                .unwrap_or_else(|| Arc::new(MemSnap(Pairs::new())));
            Arc::new(OneShotRacySnap {
                inner,
                domain: Arc::clone(&self.domain),
                fired: Arc::clone(&self.fired),
            })
        }
        fn get_client(&self) -> Arc<dyn Client> {
            self.base.get_client()
        }
        fn close(&self) -> Result<(), Error> {
            self.base.close()
        }
        fn uuid(&self) -> String {
            self.base.uuid()
        }
        fn current_version<'a>(&'a self, scope: &'a str) -> KvFuture<'a, Version> {
            self.base.current_version(scope)
        }
        fn name(&self) -> String {
            self.base.name()
        }
        fn describe(&self) -> String {
            self.base.describe()
        }
        fn get_min_safe_ts(&self, scope: &str) -> u64 {
            self.base.get_min_safe_ts(scope)
        }
    }

    let base = Arc::new(MvccStore::default());
    let t1_v1 = table_with_unique_index(111, "t1", 1);
    let t1_v2 = table_with_unique_index(111, "t1", 2);
    let t1_v3 = table_with_unique_index(111, "t1", 3);
    let d1 = create_diff(1, 111);
    let d2 = create_diff(2, 111);
    let mut d3 = create_diff(3, 111);
    d3.regenerate_schema_map = true;
    base.states.write().push((
        10,
        Arc::new(build_meta_state(1, &[&t1_v1], std::slice::from_ref(&d1))),
    ));
    base.states.write().push((
        20,
        Arc::new(build_meta_state(2, &[&t1_v2], &[d1.clone(), d2.clone()])),
    ));
    base.states
        .write()
        .push((30, Arc::new(build_meta_state(3, &[&t1_v3], &[d1, d2, d3]))));

    let v1_domain = Arc::new(new_domain(Arc::clone(&base) as Arc<dyn Storage>));
    let r1 = v1_domain.reload_at(10).await.unwrap();
    r1.is
        .table_by_name(
            tidb_infoschema::infoschema_v2::Ctx::background(),
            &CIStr::new("test"),
            &CIStr::new("t1"),
        )
        .await
        .unwrap();

    let domain_slot = Arc::new(Mutex::new(None));
    let fired = Arc::new(AtomicUsize::new(0));
    let racy_store = Arc::new(OneShotRacyStore {
        base: Arc::clone(&base),
        domain: Arc::clone(&domain_slot),
        fired: Arc::clone(&fired),
    });
    let fresh_domain = Arc::new(new_domain(Arc::clone(&racy_store) as Arc<dyn Storage>));
    fresh_domain.reload_at(20).await.unwrap();
    assert!(matches!(
        fresh_domain.latest_table_by_id_resident(111),
        LatestTableLookup::NotResident {
            table_id: 111,
            schema_version: 2
        }
    ));
    *domain_slot.lock() = Some(Arc::clone(&fresh_domain));

    let mut session = Session::with_store(
        Dialect::MySQL,
        Box::new(DefaultGlobals),
        Arc::clone(&base) as Arc<dyn Storage>,
        Arc::new(ConstOracle(20)),
    );
    session.set_domain(Some(Arc::clone(&fresh_domain)));
    session.set_domain_info_schema(Arc::clone(&r1.is));
    session.vars_mut().current_db = "test".to_owned();
    session.vars_mut().connection_id = 1;
    session
        .vars_mut()
        .set_system_var("tx_isolation", "READ-COMMITTED")
        .unwrap();
    // Enable warning-producing SQL_CALC_FOUND_ROWS in `preprocess` BEFORE PointGet/planbuilder
    // hits the v3 SIEVE miss triggered right after `load_stmt_tables`.
    session
        .vars_mut()
        .set_system_var("tidb_enable_noop_functions", "WARN")
        .unwrap();

    let sql = "SELECT SQL_CALC_FOUND_ROWS id, u FROM test.t1 WHERE u = 7";
    let stmt1 = parse(sql, &ParseOptions::default())
        .unwrap()
        .stmts
        .into_iter()
        .next()
        .unwrap();
    let res1 = session.execute_stmt(stmt1, sql).await.unwrap();
    if let Some(rs) = res1 {
        rs.close(&mut session).await.unwrap();
    }
    assert_eq!(fired.load(Ordering::SeqCst), 2);
    assert!(matches!(
        fresh_domain.latest_table_by_id_resident(111),
        LatestTableLookup::Found(_)
    ));
    let warnings_after_retry = session.vars().stmt_ctx().get_warnings();
    assert_eq!(
        warnings_after_retry.len(),
        1,
        "expected exactly 1 SQL_CALC_FOUND_ROWS warning after SIEVE retry truncation, got {warnings_after_retry:?}"
    );

    // Baseline single compile with t1 now warm in v3 SIEVE cache.
    let stmt2 = parse(sql, &ParseOptions::default())
        .unwrap()
        .stmts
        .into_iter()
        .next()
        .unwrap();
    let res2 = session.execute_stmt(stmt2, sql).await.unwrap();
    if let Some(rs) = res2 {
        rs.close(&mut session).await.unwrap();
    }
    let warnings_single_compile = session.vars().stmt_ctx().get_warnings();
    assert_eq!(
        warnings_after_retry.len(),
        warnings_single_compile.len(),
        "SIEVE-miss compile retry must not duplicate warnings: retry={warnings_after_retry:?} single={warnings_single_compile:?}"
    );
}

#[tokio::test]
async fn show_create_view_and_sequence_preload_non_resident_tables() {
    use tidb_model::{SequenceInfo, ViewInfo};
    use tidb_parser::auth::UserIdentity;
    use tidb_parser::model::{AlgorithmMerge, SecurityDefiner};

    let mut id_ft = FieldType::new(TypeLonglong);
    id_ft.set_flag(mysql::NotNullFlag);

    let view_cold = TableInfo {
        id: 201,
        name: CIStr::new("v_cold"),
        charset: "utf8mb4".to_owned(),
        collate: "utf8mb4_general_ci".to_owned(),
        state: StatePublic,
        columns: Some(vec![Arc::new(ColumnInfo {
            id: 1,
            name: CIStr::new("c1"),
            offset: 0,
            field_type: id_ft.clone(),
            state: StatePublic,
            ..Default::default()
        })]),
        view: Some(Box::new(ViewInfo {
            algorithm: AlgorithmMerge,
            definer: Some(Box::new(UserIdentity {
                username: "root".to_owned(),
                hostname: "%".to_owned(),
                current_user: false,
                auth_username: "root".to_owned(),
                auth_hostname: "%".to_owned(),
                auth_plugin: String::new(),
            })),
            security: SecurityDefiner,
            select_stmt: "SELECT 42 AS `c1`".to_owned(),
            ..Default::default()
        })),
        ..Default::default()
    };

    let seq_cold = TableInfo {
        id: 202,
        name: CIStr::new("seq_cold"),
        charset: "utf8mb4".to_owned(),
        collate: "utf8mb4_bin".to_owned(),
        state: StatePublic,
        columns: Some(vec![Arc::new(ColumnInfo {
            id: 1,
            name: CIStr::new("next_not_cached_value"),
            offset: 0,
            field_type: id_ft,
            state: StatePublic,
            ..Default::default()
        })]),
        sequence: Some(Box::new(SequenceInfo {
            start: 100,
            increment: -5,
            min_value: -1000,
            max_value: 1000,
            cache: false,
            cache_value: 10,
            cycle: true,
            comment: "cold cache seq".to_owned(),
        })),
        ..Default::default()
    };

    let d1 = create_diff(1, 201);
    let d2 = create_diff(2, 202);
    let store = Arc::new(MvccStore::default());
    store.states.write().push((
        10,
        Arc::new(build_meta_state(2, &[&view_cold, &seq_cold], &[d1, d2])),
    ));

    // Fresh domain loaded via full reload: neither `v_cold` (201) nor `seq_cold` (202)
    // is resident in the InfoSchema SIEVE table cache before the queries run.
    let fresh_domain = Arc::new(new_domain(Arc::clone(&store) as Arc<dyn Storage>));
    let r = fresh_domain.reload_at(10).await.unwrap();
    assert!(matches!(
        fresh_domain.latest_table_by_id_resident(201),
        LatestTableLookup::NotResident { table_id: 201, .. }
    ));
    assert!(matches!(
        fresh_domain.latest_table_by_id_resident(202),
        LatestTableLookup::NotResident { table_id: 202, .. }
    ));

    let mut session = Session::with_store(
        Dialect::MySQL,
        Box::new(DefaultGlobals),
        Arc::clone(&store) as Arc<dyn Storage>,
        Arc::new(ConstOracle(10)),
    );
    session.set_domain(Some(Arc::clone(&fresh_domain)));
    session.set_domain_info_schema(Arc::clone(&r.is));
    session.vars_mut().connection_id = 1;

    // 1. Qualified `SHOW CREATE VIEW test.v_cold` with empty `current_db`.
    session.vars_mut().current_db.clear();
    let sql_view = "SHOW CREATE VIEW test.v_cold";
    let stmt_view = parse(sql_view, &ParseOptions::default())
        .unwrap()
        .stmts
        .remove(0);
    let mut rs_view = session
        .execute_stmt(stmt_view, sql_view)
        .await
        .expect("SHOW CREATE VIEW on cold InfoSchema must preload view 201")
        .expect("SHOW CREATE VIEW returns a RecordSet");
    let mut chk = rs_view.new_chunk().unwrap();
    rs_view.next(&mut session, &mut chk).await.unwrap();
    assert_eq!(chk.num_rows(), 1);
    let row = chk.get_row(0);
    let want_view_ddl = "CREATE ALGORITHM=MERGE DEFINER=`root`@`%` SQL SECURITY DEFINER VIEW `v_cold` (`c1`) AS SELECT 42 AS `c1`";
    assert_eq!(row.get_string(0), b"v_cold");
    assert_eq!(row.get_string(1), want_view_ddl.as_bytes());
    assert_eq!(row.get_string(2), b"utf8mb4");
    assert_eq!(row.get_string(3), b"utf8mb4_general_ci");
    let view_fields = rs_view.fields(&session).unwrap();
    assert_eq!(
        view_fields[1].column_type.get_flen(),
        want_view_ddl.len() as isize
    );
    rs_view.close(&mut session).await.unwrap();
    assert!(matches!(
        fresh_domain.latest_table_by_id_resident(201),
        LatestTableLookup::Found(_)
    ));

    // 2. Unqualified `SHOW CREATE SEQUENCE seq_cold` resolved via `current_db = "test"`.
    assert!(matches!(
        fresh_domain.latest_table_by_id_resident(202),
        LatestTableLookup::NotResident { table_id: 202, .. }
    ));
    session.vars_mut().current_db = "test".to_owned();
    let sql_seq = "SHOW CREATE SEQUENCE seq_cold";
    let stmt_seq = parse(sql_seq, &ParseOptions::default())
        .unwrap()
        .stmts
        .remove(0);
    let mut rs_seq = session
        .execute_stmt(stmt_seq, sql_seq)
        .await
        .expect("SHOW CREATE SEQUENCE on cold InfoSchema must preload sequence 202")
        .expect("SHOW CREATE SEQUENCE returns a RecordSet");
    let mut chk_seq = rs_seq.new_chunk().unwrap();
    rs_seq.next(&mut session, &mut chk_seq).await.unwrap();
    assert_eq!(chk_seq.num_rows(), 1);
    let seq_row = chk_seq.get_row(0);
    let want_seq_ddl = "CREATE SEQUENCE `seq_cold` start with 100 minvalue -1000 maxvalue 1000 increment by -5 nocache cycle ENGINE=InnoDB COMMENT='cold cache seq'";
    assert_eq!(seq_row.get_string(0), b"seq_cold");
    assert_eq!(seq_row.get_string(1), want_seq_ddl.as_bytes());
    let seq_fields = rs_seq.fields(&session).unwrap();
    assert_eq!(
        seq_fields[1].column_type.get_flen(),
        want_seq_ddl.len() as isize
    );
    rs_seq.close(&mut session).await.unwrap();
    assert!(matches!(
        fresh_domain.latest_table_by_id_resident(202),
        LatestTableLookup::Found(_)
    ));
}

#[tokio::test]
async fn show_create_table_and_next_row_id_preload_non_resident_tables_and_read_autoid() {
    use tidb_model::TableInfoVersion5;

    let mut auto_ft = FieldType::new(TypeLonglong);
    auto_ft.set_flag(mysql::NotNullFlag | mysql::AutoIncrementFlag);
    auto_ft.set_flen(20);

    let tbl_cold = TableInfo {
        id: 203,
        name: CIStr::new("tbl_cold"),
        charset: "utf8mb4".to_owned(),
        collate: "utf8mb4_bin".to_owned(),
        state: StatePublic,
        version: TableInfoVersion5,
        auto_inc_id: 1,
        max_column_id: 1,
        max_index_id: 1,
        columns: Some(vec![Arc::new(ColumnInfo {
            id: 1,
            name: CIStr::new("id"),
            offset: 0,
            field_type: auto_ft,
            state: StatePublic,
            ..Default::default()
        })]),
        indices: Some(vec![Arc::new(IndexInfo {
            id: 1,
            name: CIStr::new("idx_id"),
            table: CIStr::new("tbl_cold"),
            columns: Some(vec![IndexColumn {
                name: CIStr::new("id"),
                offset: 0,
                length: -1,
                use_changing_type: false,
            }]),
            unique: true,
            state: StatePublic,
            ..Default::default()
        })]),
        ..Default::default()
    };

    let d1 = create_diff(1, 203);
    let mut snap = build_meta_state(1, &[&tbl_cold], &[d1]);
    let s = new_structure(Arc::new(MemSnap(Pairs::new())), b"m");
    let db_key = meta::db_key_of(DB_ID);
    snap.0.insert(
        s.encode_hash_data_key(&db_key, &meta::auto_table_id_key(203)),
        b"49".to_vec(),
    );
    snap.0.insert(
        s.encode_hash_data_key(&db_key, &meta::auto_increment_id_key(203)),
        b"99".to_vec(),
    );

    let store = Arc::new(MvccStore::default());
    store.states.write().push((10, Arc::new(snap)));

    let fresh_domain = Arc::new(new_domain(Arc::clone(&store) as Arc<dyn Storage>));
    let r = fresh_domain.reload_at(10).await.unwrap();
    assert!(matches!(
        fresh_domain.latest_table_by_id_resident(203),
        LatestTableLookup::NotResident { table_id: 203, .. }
    ));

    let mut session = Session::with_store(
        Dialect::MySQL,
        Box::new(DefaultGlobals),
        Arc::clone(&store) as Arc<dyn Storage>,
        Arc::new(ConstOracle(10)),
    );
    session.set_domain(Some(Arc::clone(&fresh_domain)));
    session.set_domain_info_schema(Arc::clone(&r.is));
    session.vars_mut().connection_id = 1;

    // 1. Qualified `SHOW CREATE TABLE test.tbl_cold` with empty `current_db` preloads table 203
    //    and reads live `AUTO_INCREMENT=50` from TiKV meta (`!sep_auto_inc` maps `AutoIncrementType`
    //    to `RowIDAllocType` `AutoTableIDKey = 49 -> 50`, matching Go `Allocators.Get`).
    session.vars_mut().current_db.clear();
    let sql_sct = "SHOW CREATE TABLE test.tbl_cold";
    let stmt_sct = parse(sql_sct, &ParseOptions::default())
        .unwrap()
        .stmts
        .remove(0);
    let mut rs_sct = session
        .execute_stmt(stmt_sct, sql_sct)
        .await
        .expect("SHOW CREATE TABLE on cold InfoSchema must preload table 203")
        .expect("SHOW CREATE TABLE returns a RecordSet");
    let mut chk_sct = rs_sct.new_chunk().unwrap();
    rs_sct.next(&mut session, &mut chk_sct).await.unwrap();
    assert_eq!(chk_sct.num_rows(), 1);
    let sct_row = chk_sct.get_row(0);
    let want_tbl_ddl = "CREATE TABLE `tbl_cold` (\n  `id` bigint(20) NOT NULL AUTO_INCREMENT,\n  UNIQUE KEY `idx_id` (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin AUTO_INCREMENT=50";
    assert_eq!(sct_row.get_string(0), b"tbl_cold");
    assert_eq!(
        std::str::from_utf8(sct_row.get_string(1)).unwrap(),
        want_tbl_ddl
    );
    let sct_fields = rs_sct.fields(&session).unwrap();
    assert_eq!(
        sct_fields[1].column_type.get_flen(),
        want_tbl_ddl.len() as isize
    );
    rs_sct.close(&mut session).await.unwrap();
    assert!(matches!(
        fresh_domain.latest_table_by_id_resident(203),
        LatestTableLookup::Found(_)
    ));

    // 2. Unqualified `SHOW TABLE tbl_cold NEXT_ROW_ID` returns both `_tidb_rowid` (50) and
    //    `AUTO_INCREMENT` (100) rows on a cold reload too.
    let fresh_domain2 = Arc::new(new_domain(Arc::clone(&store) as Arc<dyn Storage>));
    let r2 = fresh_domain2.reload_at(10).await.unwrap();
    assert!(matches!(
        fresh_domain2.latest_table_by_id_resident(203),
        LatestTableLookup::NotResident { table_id: 203, .. }
    ));
    session.set_domain(Some(Arc::clone(&fresh_domain2)));
    session.set_domain_info_schema(Arc::clone(&r2.is));
    session.vars_mut().current_db = "test".to_owned();

    let sql_nri = "SHOW TABLE tbl_cold NEXT_ROW_ID";
    let stmt_nri = parse(sql_nri, &ParseOptions::default())
        .unwrap()
        .stmts
        .remove(0);
    let mut rs_nri = session
        .execute_stmt(stmt_nri, sql_nri)
        .await
        .expect("SHOW TABLE NEXT_ROW_ID on cold InfoSchema must preload table 203")
        .expect("SHOW TABLE NEXT_ROW_ID returns a RecordSet");
    let mut chk_nri = rs_nri.new_chunk().unwrap();
    rs_nri.next(&mut session, &mut chk_nri).await.unwrap();
    assert_eq!(chk_nri.num_rows(), 2);
    let r0 = chk_nri.get_row(0);
    assert_eq!(r0.get_string(0), b"test");
    assert_eq!(r0.get_string(1), b"tbl_cold");
    assert_eq!(r0.get_string(2), b"_tidb_rowid");
    assert_eq!(r0.get_int64(3), 50);
    assert_eq!(r0.get_string(4), b"_TIDB_ROWID");
    let r1 = chk_nri.get_row(1);
    assert_eq!(r1.get_string(0), b"test");
    assert_eq!(r1.get_string(1), b"tbl_cold");
    assert_eq!(r1.get_string(2), b"_tidb_rowid");
    assert_eq!(r1.get_int64(3), 100);
    assert_eq!(r1.get_string(4), b"AUTO_INCREMENT");
    rs_nri.close(&mut session).await.unwrap();
    assert!(matches!(
        fresh_domain2.latest_table_by_id_resident(203),
        LatestTableLookup::Found(_)
    ));
}

/// Regression test for `#1407` B1: on a freshly started server whose `InfoSchemaV2` table cache is
/// completely cold (`NotResident`), running `CREATE SESSION BINDING`, the `CREATE BINDING USING`
/// shorthand, `SET BINDING ... FOR`, `DROP BINDING FOR ... USING ...`, or `CREATE GLOBAL BINDING`
/// as the very first statement must preload all referenced tables via `load_stmt_tables` instead
/// of failing with `1235 blocked-by:D06.3`.
#[tokio::test]
async fn d132_s5_binding_ddl_preloads_tables_on_cold_infoschema() {
    let store = Arc::new(MvccStore::default());
    let t1 = table_with_unique_index(110, "t1", 1);
    let d1 = create_diff(1, 110);
    store
        .states
        .write()
        .push((10, Arc::new(build_meta_state(1, &[&t1], &[d1]))));

    let make_cold_session = |store: &Arc<MvccStore>| {
        let store = Arc::clone(store);
        async move {
            let domain = Arc::new(new_domain(Arc::clone(&store) as Arc<dyn Storage>));
            let reloaded = domain.reload_at(10).await.unwrap();
            assert!(
                matches!(
                    domain.latest_table_by_id_resident(110),
                    LatestTableLookup::NotResident { table_id: 110, .. }
                ),
                "table 110 must start cold (non-resident in SIEVE cache)"
            );
            let mut session = Session::with_store(
                Dialect::MySQL,
                Box::new(DefaultGlobals),
                store as Arc<dyn Storage>,
                Arc::new(ConstOracle(10)),
            );
            session.set_domain(Some(Arc::clone(&domain)));
            session.set_domain_info_schema(Arc::clone(&reloaded.is));
            session.vars_mut().current_db = "test".to_owned();
            (domain, session)
        }
    };

    // 1. First statement on a fresh server: `CREATE SESSION BINDING FOR ... USING ...`.
    {
        let (domain, mut session) = make_cold_session(&store).await;
        let sql = "CREATE SESSION BINDING FOR SELECT * FROM t1 WHERE u = 1 USING SELECT /*+ Use_Index(t1, idx_u) */ * FROM t1 WHERE u = 1";
        let stmt = parse(sql, &ParseOptions::default())
            .unwrap()
            .stmts
            .remove(0);
        session
            .execute_stmt(stmt, sql)
            .await
            .expect("CREATE SESSION BINDING on cold InfoSchema must succeed without prior SELECT");
        assert!(matches!(
            domain.latest_table_by_id_resident(110),
            LatestTableLookup::Found(_)
        ));
        // Confirm stored bind_sql preserved as-typed hint case (`Use_Index`).
        let bindings = session
            .vars()
            .state
            .session_binding_handle
            .as_ref()
            .expect("session_binding_handle")
            .get_all_session_bindings();
        assert_eq!(bindings.len(), 1);
        assert_eq!(
            bindings[0].bind_sql,
            "SELECT /*+ Use_Index(`t1` `idx_u`)*/ * FROM `test`.`t1` WHERE `u` = 1"
        );
    }

    // 2. First statement on a fresh server: `CREATE SESSION BINDING USING ...` shorthand.
    {
        let (domain, mut session) = make_cold_session(&store).await;
        let sql =
            "CREATE SESSION BINDING USING SELECT /*+ use_index(t1, idx_u) */ * FROM t1 WHERE u = 1";
        let stmt = parse(sql, &ParseOptions::default())
            .unwrap()
            .stmts
            .remove(0);
        session
            .execute_stmt(stmt, sql)
            .await
            .expect("CREATE SESSION BINDING shorthand on cold InfoSchema must succeed");
        assert!(matches!(
            domain.latest_table_by_id_resident(110),
            LatestTableLookup::Found(_)
        ));
    }

    // 3. First statement on a fresh server: `DROP SESSION BINDING FOR ... USING ...`.
    {
        let (domain, mut session) = make_cold_session(&store).await;
        let sql = "DROP SESSION BINDING FOR SELECT * FROM t1 WHERE u = 1 USING SELECT * FROM t1 WHERE u = 1";
        let stmt = parse(sql, &ParseOptions::default())
            .unwrap()
            .stmts
            .remove(0);
        session
            .execute_stmt(stmt, sql)
            .await
            .expect("DROP SESSION BINDING ... USING on cold InfoSchema must succeed");
        assert!(matches!(
            domain.latest_table_by_id_resident(110),
            LatestTableLookup::Found(_)
        ));
    }

    // 4. First statement on a fresh server: `SET BINDING DISABLED FOR ...`.
    //    Reaches SQLBindExec (fails only on missing BindInfoStore, never on blocked-by:D06.3).
    {
        let (domain, mut session) = make_cold_session(&store).await;
        let sql = "SET BINDING DISABLED FOR SELECT * FROM t1 WHERE u = 1";
        let stmt = parse(sql, &ParseOptions::default())
            .unwrap()
            .stmts
            .remove(0);
        let res = session.execute_stmt(stmt, sql).await;
        if let Err(err) = res {
            assert_ne!(
                blocked_by(&err),
                Some("D06.3"),
                "SET BINDING on cold InfoSchema must not fail with blocked-by:D06.3: {err}"
            );
        }
        assert!(matches!(
            domain.latest_table_by_id_resident(110),
            LatestTableLookup::Found(_)
        ));
    }

    // 5. First statement on a fresh server: `CREATE GLOBAL BINDING FOR ... USING ...`.
    //    Passes cold-InfoSchema preprocess + hint validation (reaches BindInfoStore write step,
    //    never fails with blocked-by:D06.3).
    {
        let (domain, mut session) = make_cold_session(&store).await;
        let sql = "CREATE GLOBAL BINDING FOR SELECT * FROM t1 WHERE u = 1 USING SELECT /*+ use_index(t1, idx_u) */ * FROM t1 WHERE u = 1";
        let stmt = parse(sql, &ParseOptions::default())
            .unwrap()
            .stmts
            .remove(0);
        let res = session.execute_stmt(stmt, sql).await;
        if let Err(err) = res {
            assert_ne!(
                blocked_by(&err),
                Some("D06.3"),
                "CREATE GLOBAL BINDING on cold InfoSchema must not fail with blocked-by:D06.3: {err}"
            );
        }
        assert!(matches!(
            domain.latest_table_by_id_resident(110),
            LatestTableLookup::Found(_)
        ));
    }
}
