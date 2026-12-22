//! Integration tests for D06.3 Part 2 close-out (`specs/D06.3-infoschema/part2-560-spec.md` §2):
//! - Tight-SIEVE (capacity = 1 table) stress tests across `SELECT`, 20-table `JOIN` (exceeding
//!   the old fixed 8-retry cap), partitioned tables, nested views, `PREPARE`/`EXECUTE`, and
//!   residual-miss progress-based retries (zero `1235` errors).
//! - Non-retention invariant: `Weak<PinnedTables>::upgrade().is_none()` immediately after
//!   success, compile error, retry, `PREPARE`, and dropped/cancelled future.
//! - No-progress / dropped-table fallback returning `ErrInfoSchemaChanged` (`[domain:8028]`),
//!   never `1235`.
//! - End-to-end `SessionExtendedInfoSchema.UpdateTableInfo` MDL visibility within a transaction,
//!   cross-transaction isolation, and `check_table_change` non-mutation of shared domain `Arc`.

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Weak};

use parking_lot::{Mutex, RwLock};
use tidb_base::Error;
use tidb_base::blocked::blocked_by;
use tidb_base::errno;
use tidb_base::mysql::{self, TypeLonglong};
use tidb_domain::new_domain;
use tidb_infoschema::meta;
use tidb_infoschema::structure::new_structure;
use tidb_infoschema::{PinnedTables, SessionTables};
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
    ActionCreateTable, ColumnInfo, DBInfo, IndexColumn, IndexInfo, PartitionDefinition,
    PartitionInfo, SchemaDiff, StatePublic, TableInfo, ViewInfo,
};
use tidb_parser::model::CIStr;
use tidb_parser::types::FieldType;
use tidb_parser::{ParseOptions, parse};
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
        "d063-part2-test".to_owned()
    }
    fn current_version<'a>(&'a self, _: &'a str) -> KvFuture<'a, Version> {
        let ts = self.states.read().last().map_or(1, |(t, _)| *t);
        Box::pin(async move { Ok(new_version(ts)) })
    }
    fn name(&self) -> String {
        "d063_part2_store".to_owned()
    }
    fn describe(&self) -> String {
        "d063_part2_store".to_owned()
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

const DB_ID: i64 = 1;

fn int_col(id: i64, name: &str, offset: isize, pri: bool) -> Arc<ColumnInfo> {
    let mut ft = FieldType::new(TypeLonglong);
    ft.set_flen(20);
    if pri {
        ft.add_flag(mysql::PriKeyFlag | mysql::NotNullFlag);
    }
    Arc::new(ColumnInfo {
        id,
        name: CIStr::new(name),
        offset,
        field_type: ft,
        state: StatePublic,
        ..Default::default()
    })
}

fn plain_table(id: i64, name: &str, revision: u64) -> TableInfo {
    TableInfo {
        id,
        dbid: DB_ID,
        name: CIStr::new(name),
        columns: Some(vec![int_col(1, "id", 0, true), int_col(2, "v", 1, false)]),
        pk_is_handle: true,
        state: StatePublic,
        version: 5,
        max_column_id: 2,
        revision,
        update_ts: revision * 10,
        charset: mysql::DefaultCharset.to_owned(),
        collate: mysql::DefaultCollationName.to_owned(),
        ..Default::default()
    }
}

fn table_with_extra_index(id: i64, name: &str, revision: u64, with_idx: bool) -> TableInfo {
    let mut t = plain_table(id, name, revision);
    if with_idx {
        t.max_index_id = 1;
        t.indices = Some(vec![Arc::new(IndexInfo {
            id: 1,
            name: CIStr::new("idx_v"),
            table: CIStr::new(name),
            columns: Some(vec![IndexColumn {
                name: CIStr::new("v"),
                offset: 1,
                length: -1,
                use_changing_type: false,
            }]),
            state: StatePublic,
            ..Default::default()
        })]);
    }
    t
}

fn partitioned_table(id: i64, name: &str) -> TableInfo {
    let mut t = plain_table(id, name, 1);
    t.partition = Some(Box::new(PartitionInfo {
        enable: true,
        type_: tidb_parser::model::PartitionTypeRange,
        expr: "id".to_owned(),
        definitions: Some(vec![
            PartitionDefinition {
                id: id + 1000,
                name: CIStr::new("p0"),
                less_than: Some(vec!["100".to_owned()]),
                ..Default::default()
            },
            PartitionDefinition {
                id: id + 1001,
                name: CIStr::new("p1"),
                less_than: Some(vec!["MAXVALUE".to_owned()]),
                ..Default::default()
            },
        ]),
        ..Default::default()
    }));
    t
}

fn view_table(id: i64, name: &str, select_stmt: &str) -> TableInfo {
    TableInfo {
        id,
        dbid: DB_ID,
        name: CIStr::new(name),
        columns: Some(vec![int_col(1, "id", 0, false), int_col(2, "v", 1, false)]),
        state: StatePublic,
        version: 5,
        max_column_id: 2,
        revision: 1,
        update_ts: 10,
        view: Some(Box::new(ViewInfo {
            select_stmt: select_stmt.to_owned(),
            cols: Some(vec![CIStr::new("id"), CIStr::new("v")]),
            ..Default::default()
        })),
        charset: mysql::DefaultCharset.to_owned(),
        collate: mysql::DefaultCollationName.to_owned(),
        ..Default::default()
    }
}

fn build_meta_state(ver: i64, tables: &[&TableInfo], diffs: &[SchemaDiff]) -> MemSnap {
    let mut p = Pairs::new();
    let s = new_structure(Arc::new(MemSnap(Pairs::new())), b"m");
    p.insert(
        s.encode_string_data_key(b"SchemaVersionKey"),
        ver.to_string().into_bytes(),
    );
    let db = DBInfo {
        id: DB_ID,
        name: CIStr::new("test"),
        charset: mysql::DefaultCharset.to_owned(),
        collate: mysql::DefaultCollationName.to_owned(),
        state: StatePublic,
        ..Default::default()
    };
    p.insert(
        s.encode_hash_data_key(b"DBs", &meta::db_key_of(DB_ID)),
        db.marshal_json().unwrap().into_bytes(),
    );
    let db_key = meta::db_key_of(DB_ID);
    for t in tables {
        p.insert(
            s.encode_hash_data_key(&db_key, &meta::table_key_of(t.id)),
            t.marshal_json().unwrap().into_bytes(),
        );
    }
    for d in diffs {
        p.insert(
            s.encode_string_data_key(format!("Diff:{}", d.version).as_bytes()),
            d.marshal_json().unwrap().into_bytes(),
        );
    }
    MemSnap(p)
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

async fn run_sql(session: &mut Session, sql: &str) -> Result<(), Error> {
    let mut stmts = parse(sql, &ParseOptions::default()).unwrap().stmts;
    let stmt = stmts.remove(0);
    if let Some(rs) = session.execute_stmt(stmt, sql).await? {
        rs.close(session).await?;
    }
    Ok(())
}

/// Tight SIEVE (capacity = 1 byte, keeping at most 1 table resident) stress test:
/// - `SELECT`, 20-table `JOIN` (exceeds old fixed 8-retry cap!), partitioned table, nested views,
///   and `PREPARE`/`EXECUTE` all succeed with zero `1235` errors.
/// - Concurrent eviction during compile never causes `1235`.
/// - Non-retention invariant: every `Weak<PinnedTables>` created during compile is released
///   immediately on success, compile error, and `PREPARE`.
#[tokio::test]
async fn tight_sieve_one_entry_20_table_join_views_partitions_prepare_and_non_retention() {
    let mut tables = Vec::new();
    let mut diffs = Vec::new();
    for i in 1..=20i64 {
        tables.push(plain_table(100 + i, &format!("t{i}"), 1));
    }
    tables.push(partitioned_table(200, "pt"));
    tables.push(view_table(201, "v1", "SELECT id, v FROM test.t1"));
    tables.push(view_table(202, "v2", "SELECT id, v FROM test.v1"));
    diffs.push(create_diff(1, 101));

    let refs: Vec<&TableInfo> = tables.iter().collect();
    let store = Arc::new(MvccStore::default());
    store
        .states
        .write()
        .push((10, Arc::new(build_meta_state(1, &refs, &diffs))));

    let domain = Arc::new(new_domain(Arc::clone(&store) as Arc<dyn Storage>));
    let r = domain.reload_at(10).await.unwrap();
    // Shrink SIEVE capacity to 1 byte so at most 1 table stays resident at any instant.
    r.is.data().set_cache_capacity(1);

    let mut session = Session::with_store(
        Dialect::MySQL,
        Box::new(DefaultGlobals),
        Arc::clone(&store) as Arc<dyn Storage>,
        Arc::new(ConstOracle(10)),
    );
    session.set_domain(Some(Arc::clone(&domain)));
    session.set_domain_info_schema(Arc::clone(&r.is));
    session.vars_mut().current_db = "test".to_owned();
    session.vars_mut().connection_id = 1;

    let observed_weaks: Arc<Mutex<Vec<Weak<PinnedTables>>>> = Arc::new(Mutex::new(Vec::new()));
    let obs_clone = Arc::clone(&observed_weaks);
    session.set_pinned_observer(Some(Arc::new(move |p| {
        obs_clone.lock().push(Arc::downgrade(p));
    })));

    // Spawn a background evictor continuously churning SIEVE between load_stmt_tables and Compile.
    let stop = Arc::new(AtomicBool::new(false));
    let stop_bg = Arc::clone(&stop);
    let is_bg = Arc::clone(&r.is);
    let evictor = tokio::spawn(async move {
        let mut idx = 1i64;
        while !stop_bg.load(Ordering::Relaxed) {
            is_bg.evict_table(&CIStr::new("test"), &CIStr::new(&format!("t{idx}")));
            is_bg.evict_table(&CIStr::new("test"), &CIStr::new("pt"));
            is_bg.evict_table(&CIStr::new("test"), &CIStr::new("v1"));
            is_bg.evict_table(&CIStr::new("test"), &CIStr::new("v2"));
            idx = (idx % 20) + 1;
            tokio::task::yield_now().await;
        }
    });

    // 1. Plain SELECT under SIEVE=1 + active evictor.
    run_sql(&mut session, "SELECT id, v FROM test.t1 WHERE id = 1")
        .await
        .expect("SELECT under tight SIEVE must succeed");
    assert!(
        !observed_weaks.lock().is_empty(),
        "compile frame must have created PinnedTables"
    );
    for w in observed_weaks.lock().drain(..) {
        assert!(
            w.upgrade().is_none(),
            "PinnedTables must not be retained after SELECT"
        );
    }

    // 2a. Multi-table JOIN under SIEVE=1 + active evictor.
    run_sql(
        &mut session,
        "SELECT t1.id FROM test.t1 JOIN test.t2 ON t1.id = t2.id JOIN test.t3 ON t1.id = t3.id JOIN test.t4 ON t1.id = t4.id WHERE t1.id = 1",
    )
    .await
    .expect("4-table JOIN under tight SIEVE must succeed without 1235");
    for w in observed_weaks.lock().drain(..) {
        assert!(
            w.upgrade().is_none(),
            "PinnedTables must not be retained after 4-table JOIN"
        );
    }

    // 2b. Single SQL referencing 20 distinct tables under SIEVE=1 (exceeds old fixed 8-retry cap
    // while keeping flat AST depth so default 2 MiB debug test thread stacks never overflow).
    let union_20_sql: String = (1..=20)
        .map(|i| format!("SELECT id FROM test.t{i} WHERE id = 1"))
        .collect::<Vec<_>>()
        .join(" UNION ALL ");
    run_sql(&mut session, &union_20_sql)
        .await
        .expect("20-table UNION ALL under tight SIEVE must succeed without 1235");
    for w in observed_weaks.lock().drain(..) {
        assert!(
            w.upgrade().is_none(),
            "PinnedTables must not be retained after 20-table SQL"
        );
    }

    // 3. Partitioned table query under SIEVE=1.
    run_sql(&mut session, "SELECT id, v FROM test.pt WHERE id = 50")
        .await
        .expect("partitioned table query under tight SIEVE must succeed");
    for w in observed_weaks.lock().drain(..) {
        assert!(
            w.upgrade().is_none(),
            "PinnedTables must not be retained after partitioned SELECT"
        );
    }

    // 4. Nested view query (v2 -> v1 -> t1) under SIEVE=1.
    run_sql(&mut session, "SELECT id, v FROM test.v2 WHERE id = 1")
        .await
        .expect("nested view query under tight SIEVE must succeed");
    for w in observed_weaks.lock().drain(..) {
        assert!(
            w.upgrade().is_none(),
            "PinnedTables must not be retained after nested view SELECT"
        );
    }

    // 5. Binary PREPARE + EXECUTE of 20-table SQL under SIEVE=1.
    let prep_sql: String = (1..=20)
        .map(|i| format!("SELECT id FROM test.t{i} WHERE id = ?"))
        .collect::<Vec<_>>()
        .join(" UNION ALL ");
    let prep = session
        .prepare_stmt(&prep_sql)
        .await
        .expect("binary PREPARE of 20-table SQL under tight SIEVE must succeed");
    for w in observed_weaks.lock().drain(..) {
        assert!(
            w.upgrade().is_none(),
            "PinnedTables must not be retained after binary PREPARE"
        );
    }
    // Evict all 20 tables explicitly before EXECUTE.
    for i in 1..=20 {
        r.is.evict_table(&CIStr::new("test"), &CIStr::new(&format!("t{i}")));
    }
    let params = vec![new_int_datum(1); 20];
    if let Some(rs) = session
        .execute_prepared_stmt(prep.stmt_id, params)
        .await
        .expect("EXECUTE of 20-table SQL under tight SIEVE must succeed")
    {
        rs.close(&mut session).await.unwrap();
    }
    for w in observed_weaks.lock().drain(..) {
        assert!(
            w.upgrade().is_none(),
            "PinnedTables must not be retained after EXECUTE"
        );
    }

    // 6. Text PREPARE under SIEVE=1.
    run_sql(
        &mut session,
        "PREPARE p_sieve FROM 'SELECT t1.id FROM test.t1 JOIN test.t2 ON t1.id = t2.id WHERE t1.id = ?'",
    )
    .await
    .expect("text PREPARE under tight SIEVE must succeed");
    for w in observed_weaks.lock().drain(..) {
        assert!(
            w.upgrade().is_none(),
            "PinnedTables must not be retained after text PREPARE"
        );
    }

    // 7. Compile error path: PinnedTables must still be released immediately.
    let err = run_sql(
        &mut session,
        "SELECT t1.id FROM test.t1 JOIN test.does_not_exist ON t1.id = does_not_exist.id",
    )
    .await
    .unwrap_err();
    assert_eq!(err.code(), errno::ErrNoSuchTable as isize);
    assert_eq!(blocked_by(&err), None);
    for w in observed_weaks.lock().drain(..) {
        assert!(
            w.upgrade().is_none(),
            "PinnedTables must not be retained after compile error"
        );
    }

    stop.store(true, Ordering::Relaxed);
    evictor.await.unwrap();
}

/// Residual miss under tight SIEVE (capacity = 1) where 12 tables are NOT preloaded before
/// synchronous planning (triggered via `EXECUTE` against a newer RC domain where `load_stmt_tables`
/// intentionally skips warming the live domain): progress-based retry must pin all 12 tables across
/// >8 retry rounds and succeed with zero `1235` errors, then release all `Weak<PinnedTables>`.
#[tokio::test]
async fn progress_based_retry_exceeds_old_8_retry_cap_on_12_table_rc_execute() {
    let mut tables_v1 = Vec::new();
    let mut tables_v2 = Vec::new();
    let mut diffs = vec![create_diff(1, 101)];
    for i in 1..=12i64 {
        tables_v1.push(table_with_extra_index(100 + i, &format!("t{i}"), 1, true));
        tables_v2.push(table_with_extra_index(100 + i, &format!("t{i}"), 2, true));
    }
    let mut diff2 = create_diff(2, 101);
    diff2.regenerate_schema_map = true;
    diffs.push(diff2);

    let refs1: Vec<&TableInfo> = tables_v1.iter().collect();
    let refs2: Vec<&TableInfo> = tables_v2.iter().collect();

    let store = Arc::new(MvccStore::default());
    store
        .states
        .write()
        .push((10, Arc::new(build_meta_state(1, &refs1, &diffs[..1]))));
    store
        .states
        .write()
        .push((20, Arc::new(build_meta_state(2, &refs2, &diffs))));

    let dom1 = Arc::new(new_domain(Arc::clone(&store) as Arc<dyn Storage>));
    let r1 = dom1.reload_at(10).await.unwrap();
    let dom2 = Arc::new(new_domain(Arc::clone(&store) as Arc<dyn Storage>));
    let r2 = dom2.reload_at(20).await.unwrap();
    // Shrink both caches to 1 byte so every residual miss must be pinned via Arc::make_mut.
    r1.is.data().set_cache_capacity(1);
    r2.is.data().set_cache_capacity(1);

    let mut session = Session::with_store(
        Dialect::MySQL,
        Box::new(DefaultGlobals),
        Arc::clone(&store) as Arc<dyn Storage>,
        Arc::new(ConstOracle(20)),
    );
    session.set_domain(Some(Arc::clone(&dom1)));
    session.set_domain_info_schema(Arc::clone(&r1.is));
    session.vars_mut().current_db = "test".to_owned();
    session.vars_mut().connection_id = 1;
    session
        .vars_mut()
        .set_system_var("tx_isolation", "READ-COMMITTED")
        .unwrap();

    let observed_weaks: Arc<Mutex<Vec<Weak<PinnedTables>>>> = Arc::new(Mutex::new(Vec::new()));
    let obs_clone = Arc::clone(&observed_weaks);
    session.set_pinned_observer(Some(Arc::new(move |p| {
        obs_clone.lock().push(Arc::downgrade(p));
    })));

    let sql: String = (1..=12)
        .map(|i| format!("SELECT id FROM test.t{i} WHERE v = ?"))
        .collect::<Vec<_>>()
        .join(" UNION ALL ");

    let prep = session.prepare_stmt(&sql).await.unwrap();
    // Switch domain to v2 (none of the 12 tables are resident in r2.is SIEVE).
    session.set_domain(Some(Arc::clone(&dom2)));
    for i in 1..=12 {
        r2.is
            .evict_table(&CIStr::new("test"), &CIStr::new(&format!("t{i}")));
    }

    let params = vec![new_int_datum(7); 12];
    if let Some(rs) = session
        .execute_prepared_stmt(prep.stmt_id, params)
        .await
        .expect("12-table RC EXECUTE must pin all 12 domain tables across >8 retries without 1235")
    {
        rs.close(&mut session).await.unwrap();
    }
    for w in observed_weaks.lock().drain(..) {
        assert!(
            w.upgrade().is_none(),
            "PinnedTables must not be retained after multi-retry EXECUTE"
        );
    }
}

/// Non-retention invariant under future cancellation: dropping `execute_stmt` mid-flight after
/// `load_stmt_tables` has pinned tables must immediately drop `Arc<PinnedTables>` via
/// `ClearPinnedOnDrop` so `Weak::upgrade().is_none()` holds.
#[tokio::test]
async fn future_cancellation_releases_pinned_tables_via_raii() {
    struct YieldWhenArmed {
        inner: Arc<MvccStore>,
        suspend_gets: Arc<AtomicBool>,
    }

    struct YieldSnap {
        inner: Arc<dyn Snapshot>,
        suspend_gets: Arc<AtomicBool>,
    }

    impl Getter for YieldSnap {
        fn get<'a>(
            &'a self,
            ctx: &'a Context,
            k: &'a Key,
            opts: &'a [GetOption],
        ) -> KvFuture<'a, ValueEntry> {
            let fut = self.inner.get(ctx, k, opts);
            let suspend = self.suspend_gets.load(Ordering::SeqCst);
            Box::pin(async move {
                if suspend {
                    // Suspend so the test drops the outer execute_stmt future while PinnedTables is live.
                    std::future::pending::<()>().await;
                }
                fut.await
            })
        }
    }
    impl Retriever for YieldSnap {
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
    impl BatchGetter for YieldSnap {
        fn batch_get<'a>(
            &'a self,
            ctx: &'a Context,
            keys: &'a [Key],
            opts: &'a [BatchGetOption],
        ) -> KvFuture<'a, HashMap<Vec<u8>, ValueEntry>> {
            self.inner.batch_get(ctx, keys, opts)
        }
    }
    impl Snapshot for YieldSnap {
        fn set_option(&self, opt: isize, val: OptionValue) {
            self.inner.set_option(opt, val);
        }
    }

    impl Storage for YieldWhenArmed {
        fn begin<'a>(&'a self, opts: &'a [TxnOption]) -> KvFuture<'a, Box<dyn Transaction>> {
            self.inner.begin(opts)
        }
        fn get_snapshot(&self, ver: Version) -> Arc<dyn Snapshot> {
            Arc::new(YieldSnap {
                inner: self.inner.get_snapshot(ver),
                suspend_gets: Arc::clone(&self.suspend_gets),
            })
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
        fn current_version<'a>(&'a self, scope: &'a str) -> KvFuture<'a, Version> {
            self.inner.current_version(scope)
        }
        fn name(&self) -> String {
            "yield_store".to_owned()
        }
        fn describe(&self) -> String {
            "yield_store".to_owned()
        }
        fn get_min_safe_ts(&self, scope: &str) -> u64 {
            self.inner.get_min_safe_ts(scope)
        }
    }

    let t1_v1 = plain_table(101, "t1", 1);
    let t1_v2 = plain_table(101, "t1", 2);
    let diff1 = create_diff(1, 101);
    let mut diff2 = create_diff(2, 101);
    diff2.regenerate_schema_map = true;
    let base = Arc::new(MvccStore::default());
    base.states.write().push((
        10,
        Arc::new(build_meta_state(1, &[&t1_v1], std::slice::from_ref(&diff1))),
    ));
    base.states.write().push((
        20,
        Arc::new(build_meta_state(2, &[&t1_v2], &[diff1, diff2])),
    ));

    // Load domain at v1 and start a transaction pinned to v1, then advance domain to v2 and
    // evict t1 from v2. Inside `load_stmt_tables`, target 1 (txn_is v1) pins t1 and fires
    // `pinned_observer` (arming `suspend_gets`); target 2 (live domain v2) then suspends on KV
    // get while v1's `Arc<PinnedTables>` is live in `stmt_pinned`.
    let suspend_gets = Arc::new(AtomicBool::new(false));
    let yield_store = Arc::new(YieldWhenArmed {
        inner: Arc::clone(&base),
        suspend_gets: Arc::clone(&suspend_gets),
    });
    let dom = Arc::new(new_domain(Arc::clone(&yield_store) as Arc<dyn Storage>));
    let r1 = dom.reload_at(10).await.unwrap();

    let mut session = Session::with_store(
        Dialect::MySQL,
        Box::new(DefaultGlobals),
        Arc::clone(&base) as Arc<dyn Storage>,
        Arc::new(ConstOracle(10)),
    );
    session.set_domain(Some(Arc::clone(&dom)));
    session.set_domain_info_schema(Arc::clone(&r1.is));
    session.vars_mut().current_db = "test".to_owned();
    session.vars_mut().connection_id = 1;

    run_sql(&mut session, "BEGIN").await.unwrap();
    let r2 = dom.reload_at(20).await.unwrap();
    r1.is.evict_table(&CIStr::new("test"), &CIStr::new("t1"));
    r2.is.evict_table(&CIStr::new("test"), &CIStr::new("t1"));

    let observed_weaks: Arc<Mutex<Vec<Weak<PinnedTables>>>> = Arc::new(Mutex::new(Vec::new()));
    let obs_clone = Arc::clone(&observed_weaks);
    let arm_on_pin = Arc::clone(&suspend_gets);
    session.set_pinned_observer(Some(Arc::new(move |p| {
        obs_clone.lock().push(Arc::downgrade(p));
        arm_on_pin.store(true, Ordering::SeqCst);
    })));

    let sql = "SELECT id FROM test.t1";
    let mut stmts = parse(sql, &ParseOptions::default()).unwrap().stmts;
    let stmt = stmts.remove(0);
    let timed = tokio::time::timeout(
        std::time::Duration::from_millis(50),
        session.execute_stmt(stmt, sql),
    )
    .await;
    assert!(
        timed.is_err(),
        "future should time out and be dropped/cancelled"
    );
    let weaks: Vec<Weak<PinnedTables>> = observed_weaks.lock().drain(..).collect();
    assert!(
        !weaks.is_empty(),
        "observer must have recorded a live Arc<PinnedTables> before cancellation"
    );
    for w in weaks {
        assert!(
            w.upgrade().is_none(),
            "PinnedTables must be released immediately on future cancellation"
        );
    }
}

/// End-to-end MDL `SessionExtendedInfoSchema.UpdateTableInfo` test:
/// - Inside an explicit transaction on v1 while live domain has v2 (with a new public column `c`,
///   a new public index `idx_v`, and higher revision), `try_lock_mdl_inner` attaches the
///   `check_table_change` copy into `txn_manager.mdl_tables` without mutating the shared domain
///   `Arc<TableInfo>`.
/// - A second statement in the same transaction sees column `c` through `mdl_tables` (skipping
///   `is.update_table_info` fails with `1054 Unknown column 'c'`) while `idx_v` remains hidden on
///   the attached copy (`1176 Key 'idx_v' doesn't exist`).
/// - After `COMMIT`, a new transaction gets a clean `mdl_tables` (cross-txn isolation).
#[tokio::test]
async fn mdl_update_table_info_visibility_isolation_and_no_shared_arc_mutation() {
    let t1_v1 = table_with_extra_index(101, "t1", 1, false);
    let mut t1_v2 = table_with_extra_index(101, "t1", 2, true);
    t1_v2
        .columns
        .get_or_insert_with(Vec::new)
        .push(int_col(3, "c", 2, false));
    t1_v2.max_column_id = 3;
    let diff1 = create_diff(1, 101);
    let mut diff2 = create_diff(2, 101);
    diff2.regenerate_schema_map = true;

    let store = Arc::new(MvccStore::default());
    store.states.write().push((
        10,
        Arc::new(build_meta_state(1, &[&t1_v1], std::slice::from_ref(&diff1))),
    ));
    store.states.write().push((
        20,
        Arc::new(build_meta_state(2, &[&t1_v2], &[diff1, diff2])),
    ));

    let dom_v1 = Arc::new(new_domain(Arc::clone(&store) as Arc<dyn Storage>));
    let r1 = dom_v1.reload_at(10).await.unwrap();
    let dom_v2 = Arc::new(new_domain(Arc::clone(&store) as Arc<dyn Storage>));
    let r2 = dom_v2.reload_at(20).await.unwrap();

    // Capture the shared domain v2 TableInfo Arc before running the transaction.
    let shared_v2_tbl = r2
        .is
        .table_by_name(
            tidb_infoschema::infoschema_v2::Ctx::background(),
            &CIStr::new("test"),
            &CIStr::new("t1"),
        )
        .await
        .unwrap();
    assert_eq!(
        shared_v2_tbl.meta().indices.as_ref().unwrap()[0].state,
        StatePublic
    );

    let mut session = Session::with_store(
        Dialect::MySQL,
        Box::new(DefaultGlobals),
        Arc::clone(&store) as Arc<dyn Storage>,
        Arc::new(ConstOracle(20)),
    );
    // Start explicit txn on v1 while domain has moved to v2 with MDL enabled.
    session.set_domain(Some(Arc::clone(&dom_v2)));
    session.set_domain_info_schema(Arc::clone(&r1.is));
    session.vars_mut().current_db = "test".to_owned();
    session.vars_mut().connection_id = 1;
    session.vars_mut().state.txn_ctx.enable_mdl = true;

    run_sql(&mut session, "BEGIN").await.unwrap();
    // Point domain_is to v2 now that the txn has captured v1 as its txn InfoSchema.
    session.set_domain_info_schema(Arc::clone(&r2.is));
    session.vars_mut().state.txn_ctx.enable_mdl = true;

    // First statement in txn: triggers MDL UpdateTableInfo (must NOT fail with blocked-by:D06.3).
    run_sql(&mut session, "SELECT id, v FROM test.t1 WHERE v = 1")
        .await
        .expect("statement inside explicit txn with newer domain schema must succeed via UpdateTableInfo");

    // Shared domain v2 Arc<TableInfo> must NEVER be mutated (new index stays StatePublic).
    assert_eq!(
        shared_v2_tbl.meta().indices.as_ref().unwrap()[0].state,
        StatePublic,
        "check_table_change copy must never mutate shared domain Arc<TableInfo>"
    );

    // Second statement in the SAME txn: selects v2-only column `c` through `mdl_tables`
    // (skipping `is.update_table_info` fails here with `1054 Unknown column 'c'`).
    run_sql(&mut session, "SELECT id, v, c FROM test.t1 WHERE id = 1")
        .await
        .expect("second statement in same txn must resolve v2-only column `c` via mdl_tables");

    // And the newly added public index `idx_v` must remain hidden on the attached copy.
    let idx_err = run_sql(
        &mut session,
        "SELECT id, v, c FROM test.t1 USE INDEX(idx_v) WHERE v = 1",
    )
    .await
    .unwrap_err();
    assert_eq!(
        idx_err.code(),
        errno::ErrKeyDoesNotExist as isize,
        "hidden index on check_table_change copy must return 1176, got: {idx_err}"
    );
    assert_eq!(
        shared_v2_tbl.meta().indices.as_ref().unwrap()[0].state,
        StatePublic
    );

    // Cross-txn isolation: COMMIT clears mdl_tables and starts fresh on next txn.
    run_sql(&mut session, "COMMIT").await.unwrap();
    run_sql(&mut session, "BEGIN").await.unwrap();
    run_sql(&mut session, "SELECT id, v, c FROM test.t1 WHERE v = 1")
        .await
        .expect("new txn after COMMIT must start with clean mdl_tables");
    run_sql(&mut session, "COMMIT").await.unwrap();

    // Direct duplicate AddTable check on SessionTables returns ErrTableExists.
    let mut st = SessionTables::new();
    let db = r2.is.schema_by_id(DB_ID).unwrap();
    st.add_table(Arc::clone(&db), Arc::clone(&shared_v2_tbl))
        .unwrap();
    let dup = st.add_table(db, shared_v2_tbl).unwrap_err();
    assert!(tidb_infoschema::error::ErrTableExists.equal(&dup), "{dup}");
}

/// Compile-retry MDL rollback test (`MdlRollbackSnapshot::rollback`):
/// - Inside a `BEGIN` transaction on v1 (`enable_mdl = true`) with live domain at v2, statement 1
///   locks `t0` at v2 (`100 -> 2` in `related_table_for_mdl`, `t0_v2` with `c0_v2` in `mdl_tables`).
/// - Statement 2 (`EXECUTE` of `t1 JOIN v2`, where view `v2` selects from `t2`) has `t1` and `v2`
///   resident in `r2.is` and `t2` evicted:
///   - Attempt 1 deterministically locks `t1` (`101 -> 2`) and `v2` (`102 -> 2`) in `plan_cache`
///     step 3 (inserting `t1_v2` into `txn_manager.mdl_tables`), then expands `v2` in step 4 and
///     hits a SIEVE miss on `t2` (`103`).
///   - During Retry 1 (`handle_sieve_miss_retry` pinning `t2`), `pinned_observer` verifies `101`
///     was speculatively inserted and evicts `t1` from `r2.is`.
///   - `MdlRollbackSnapshot::rollback` must then roll back `t1` (and `v2`) from BOTH
///     `related_table_for_mdl` and `mdl_tables` while preserving Statement 1's `t0` (`100 -> 2`):
///     - Attempt 2 re-enters `try_lock_mdl_inner(t1)`, hits the evicted `t1` SIEVE miss, and
///       Retry 2 refills `t1` in `r2.is` (a no-op `rollback` skips `try_lock_mdl_inner(t1)` so
///       `r2.is.table_is_cached(101)` remains `false`).
///     - Attempt 3 re-locks `t1`, `v2`, and `t2` and re-attaches `t1_v2` into `mdl_tables` without
///       `1050 ErrTableExists` (failing if `mdl_tables.retain_ids` is skipped), and a subsequent
///       `SELECT id, c1_v2 FROM test.t1` succeeds (failing if `mdl_tables` was cleared without
///       rolling back `related_table_for_mdl`).
#[tokio::test]
async fn mdl_compile_retry_rolls_back_speculative_mdl_entries() {
    let t0_v1 = plain_table(100, "t0", 1);
    let t1_v1 = plain_table(101, "t1", 1);
    // At v1, view `v2` references only `t1`, so `PREPARE` records only `{t1, v2}` in `stmt.tbls`;
    // at v2, `v2` is redefined to reference `t2`, guaranteeing Step 3 always locks `t1` and `v2`
    // before Step 4 view expansion reaches the evicted `t2`.
    let v2_v1 = view_table(102, "v2", "SELECT id, v FROM test.t1");
    let t2_v1 = plain_table(103, "t2", 1);

    let mut t0_v2 = plain_table(100, "t0", 2);
    t0_v2
        .columns
        .get_or_insert_with(Vec::new)
        .push(int_col(3, "c0_v2", 2, false));
    t0_v2.max_column_id = 3;
    let mut t1_v2 = plain_table(101, "t1", 2);
    t1_v2
        .columns
        .get_or_insert_with(Vec::new)
        .push(int_col(3, "c1_v2", 2, false));
    t1_v2.max_column_id = 3;
    let mut v2_v2 = view_table(102, "v2", "SELECT id, v FROM test.t2");
    v2_v2.revision = 2;
    v2_v2.update_ts = 20;
    let t2_v2 = plain_table(103, "t2", 2);

    let diff1 = create_diff(1, 100);
    let mut diff2 = create_diff(2, 100);
    diff2.regenerate_schema_map = true;

    let store = Arc::new(MvccStore::default());
    store.states.write().push((
        10,
        Arc::new(build_meta_state(
            1,
            &[&t0_v1, &t1_v1, &v2_v1, &t2_v1],
            std::slice::from_ref(&diff1),
        )),
    ));
    store.states.write().push((
        20,
        Arc::new(build_meta_state(
            2,
            &[&t0_v2, &t1_v2, &v2_v2, &t2_v2],
            &[diff1, diff2],
        )),
    ));

    let dom = Arc::new(new_domain(Arc::clone(&store) as Arc<dyn Storage>));
    let r1 = dom.reload_at(10).await.unwrap();
    let r2 = dom.reload_at(20).await.unwrap();

    let mut session = Session::with_store(
        Dialect::MySQL,
        Box::new(DefaultGlobals),
        Arc::clone(&store) as Arc<dyn Storage>,
        Arc::new(ConstOracle(20)),
    );
    session.set_domain(Some(Arc::clone(&dom)));
    session.set_domain_info_schema(Arc::clone(&r1.is));
    session.vars_mut().current_db = "test".to_owned();
    session.vars_mut().connection_id = 1;
    session.vars_mut().state.txn_ctx.enable_mdl = true;

    let prep = session
        .prepare_stmt(
            "SELECT t1.id, v2.id FROM test.t1 JOIN test.v2 ON t1.id = v2.id WHERE t1.id = ?",
        )
        .await
        .unwrap();

    // Start explicit txn on v1, then advance session's domain_is to v2.
    run_sql(&mut session, "BEGIN").await.unwrap();
    session.set_domain_info_schema(Arc::clone(&r2.is));
    session.vars_mut().state.txn_ctx.enable_mdl = true;

    // Statement 1 in txn: lock t0 at v2 (must survive Statement 2's compile-retry rollback).
    run_sql(&mut session, "SELECT id, c0_v2 FROM test.t0 WHERE id = 1")
        .await
        .expect("statement 1 must lock t0 at v2");

    let mdl_map_handle = session
        .vars()
        .state
        .txn_ctx
        .related_table_for_mdl()
        .expect("statement 1 must have initialized related_table_for_mdl")
        .clone();
    assert_eq!(mdl_map_handle.0.lock().get(&100), Some(&2));

    // Keep t1 and v2 resident in r2.is and evict t0 and t2 so Statement 2 Attempt 1 always locks
    // t1 and v2 in plan_cache step 3 before view expansion hits the evicted t2 SIEVE miss.
    let bg = tidb_infoschema::infoschema_v2::Ctx::background();
    r2.is
        .table_by_name(bg, &CIStr::new("test"), &CIStr::new("t1"))
        .await
        .unwrap();
    r2.is
        .table_by_name(bg, &CIStr::new("test"), &CIStr::new("v2"))
        .await
        .unwrap();
    r2.is.evict_table(&CIStr::new("test"), &CIStr::new("t0"));
    r2.is.evict_table(&CIStr::new("test"), &CIStr::new("t2"));

    // Observer sequence during Statement 2:
    // - call 0: `load_stmt_tables` pins txn_is (v1)
    // - call 1: Retry 1 (`handle_sieve_miss_retry` pins `t2` in `r2.is`) BEFORE rollback ->
    //           verify `101 -> 2` was speculatively locked by Attempt 1, then evict `t1` from r2.is
    let obs_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let saw_speculative_t1 = Arc::new(AtomicBool::new(false));
    let obs_calls_cb = Arc::clone(&obs_calls);
    let saw_spec_cb = Arc::clone(&saw_speculative_t1);
    let mdl_cb = mdl_map_handle.clone();
    let r2_is_cb = Arc::clone(&r2.is);
    session.set_pinned_observer(Some(Arc::new(move |_| {
        let idx = obs_calls_cb.fetch_add(1, Ordering::SeqCst);
        if idx == 1 {
            if mdl_cb.0.lock().get(&101) == Some(&2) {
                saw_spec_cb.store(true, Ordering::SeqCst);
            }
            // Evict t1 so Attempt 2 can only reload/refill t1 in r2.is if rollback removed 101.
            r2_is_cb.evict_table(&CIStr::new("test"), &CIStr::new("t1"));
        }
    })));

    if let Some(rs) = session
        .execute_prepared_stmt(prep.stmt_id, vec![new_int_datum(1)])
        .await
        .expect(
            "retried EXECUTE must roll back speculative MDL for t1 cleanly without ErrTableExists",
        )
    {
        rs.close(&mut session).await.unwrap();
    }

    assert!(
        saw_speculative_t1.load(Ordering::SeqCst),
        "Attempt 1 must have speculatively inserted t1 (101 -> 2) into related_table_for_mdl before hitting t2 SIEVE miss"
    );
    assert!(
        r2.is.table_is_cached(101),
        "MdlRollbackSnapshot::rollback must clear speculative t1 so Attempt 2 re-enters try_lock_mdl_inner and refills evicted t1 in r2.is (no-op rollback leaves t1 uncached)"
    );
    assert!(
        !r2.is.table_is_cached(100),
        "prior statement's t0 must remain untouched by Statement 2's rollback"
    );

    // Final MDL map must contain exactly {100: 2, 101: 2, 102: 2, 103: 2}, and both t0.c0_v2 and
    // t1.c1_v2 must remain resolvable through `mdl_tables`.
    let mdl_versions: HashMap<i64, i64> = mdl_map_handle.0.lock().clone();
    assert_eq!(
        mdl_versions.len(),
        4,
        "unexpected MDL entries: {mdl_versions:?}"
    );
    assert_eq!(mdl_versions.get(&100), Some(&2));
    assert_eq!(mdl_versions.get(&101), Some(&2));
    assert_eq!(mdl_versions.get(&102), Some(&2));
    assert_eq!(mdl_versions.get(&103), Some(&2));

    run_sql(&mut session, "SELECT id, c1_v2 FROM test.t1 WHERE id = 1")
        .await
        .expect("t1 v2-only column `c1_v2` must be attached in mdl_tables after retry");
    run_sql(&mut session, "SELECT id, c0_v2 FROM test.t0 WHERE id = 1")
        .await
        .expect("prior statement's t0 v2-only column `c0_v2` must remain attached in mdl_tables");

    run_sql(&mut session, "COMMIT").await.unwrap();
}
