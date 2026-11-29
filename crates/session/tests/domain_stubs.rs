//! Integration tests for D06.5 Part 2c-2 session boundary unstubbing:
//! - `SessionCore::get_domain`
//! - `get_snapshot_info_schema` via `SnapshotSchemaProvider`
//! - SIEVE cache `NotResident` miss + bounded async warm-up retry in `Session::execute_stmt`
//!   and `Session::prepare_stmt`.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use parking_lot::RwLock;
use tidb_base::Error;
use tidb_base::mysql::{self, TypeLonglong};
use tidb_domain::new_domain;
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

struct NoopClient;
impl Client for NoopClient {
    fn send(
        &self,
        _: &Context,
        _: &Request,
        _: Option<OptionValue>,
        _: &ClientSendOption,
    ) -> Box<dyn Response> {
        unimplemented!("point-get tests do not send coprocessor requests")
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
async fn session_get_domain_and_get_snapshot_info_schema() {
    let store = Arc::new(MvccStore::default());
    let t1 = table_with_unique_index(110, "t1", 1);
    let t2 = table_with_unique_index(111, "t2", 1);
    let d1 = create_diff(1, 110);
    let d2 = create_diff(2, 111);
    store.states.write().push((
        10,
        Arc::new(build_meta_state(1, &[&t1], std::slice::from_ref(&d1))),
    ));
    store
        .states
        .write()
        .push((20, Arc::new(build_meta_state(2, &[&t1, &t2], &[d1, d2]))));

    let domain = Arc::new(new_domain(Arc::clone(&store) as Arc<dyn Storage>));
    domain.reload_at(20).await.unwrap();

    let mut session = Session::with_store(
        Dialect::MySQL,
        Box::new(DefaultGlobals),
        Arc::clone(&store) as Arc<dyn Storage>,
        Arc::new(ConstOracle(20)),
    );
    assert!(session.core().get_domain().is_none());
    assert!(get_snapshot_info_schema(session.sctx(), 10).await.is_err());

    session.set_domain(Some(Arc::clone(&domain)));
    let got_dom = session.core().get_domain().expect("domain bound");
    assert!(Arc::ptr_eq(&got_dom, &domain));

    let snap_v1 = get_snapshot_info_schema(session.sctx(), 10).await.unwrap();
    assert_eq!(snap_v1.schema_meta_version(), 1);
    assert!(
        snap_v1
            .table_by_name(
                tidb_infoschema::infoschema_v2::Ctx::background(),
                &CIStr::new("test"),
                &CIStr::new("t1"),
            )
            .await
            .is_ok()
    );
    assert!(
        snap_v1
            .table_by_name(
                tidb_infoschema::infoschema_v2::Ctx::background(),
                &CIStr::new("test"),
                &CIStr::new("t2"),
            )
            .await
            .is_err()
    );

    let snap_v2 = get_snapshot_info_schema(session.sctx(), 20).await.unwrap();
    assert_eq!(snap_v2.schema_meta_version(), 2);
    assert!(
        snap_v2
            .table_by_name(
                tidb_infoschema::infoschema_v2::Ctx::background(),
                &CIStr::new("test"),
                &CIStr::new("t2"),
            )
            .await
            .is_ok()
    );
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
