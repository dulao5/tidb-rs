//! End-to-end session integration tests for external read-timestamp execution (N11 §4.4):
//! - Pinned `External(ts)` (`0 < ts < i64::MAX`): exact MVCC snapshot read, zero PD TSO RPCs,
//!   `MaxTS` and `tidb_low_resolution_tso` disabled, explicit RC advancing per-statement TS.
//! - `UnpinnedFresh` (`u64::MAX`, `ts_pinned = false`): normal fresh `MaxTs` / `Tso`.
//! - `ZeroNonKv` (`0`): non-KV plans execute with 0 KV/TSO calls; KV plans never send `ts = 0`
//!   to TiKV and record `MismatchPlanKvUnderZeroTs`.
//! - Bidirectional schema drift (`InfoCache` hit vs evicted `SkippedSchemaDrift`) and schema
//!   lag (`ts > synced_ts` zero-wait `SkippedSchemaLag`, bounded reload retry success, and
//!   real error when `ts <= synced_ts`).
//! - `9006` (`ErrGCTooEarly`) classification (`SkippedGc`) on both PointGet and streaming `next()`.
//!
//! The same store also runs the autocommit stale reads of the stale read processor (D05.4
//! stale read spec §2.7, part SR3a): `SELECT ... AS OF`, `tidb_read_staleness`, a prepared
//! statement's evaluator and the plan cache's `Preprocess` after a schema change.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

use parking_lot::{Mutex, RwLock};
use tidb_base::Error;
use tidb_base::errno::ErrGCTooEarly;
use tidb_base::mysql::{self, TypeLonglong};
use tidb_domain::{Domain, new_domain};
use tidb_infoschema::meta;
use tidb_infoschema::structure::new_structure;
use tidb_kv::Context;
use tidb_kv::error::ErrNotExist;
use tidb_kv::key::{Handle, IntHandle, Key};
use tidb_kv::kv::{
    BatchGetOption, BatchGetter, Client, ClientSendOption, GetOption, Getter,
    Iterator as KvIterator, KvFuture, MvccInfo, MvccStorage, MvccWrite, MvccWriteType, OptionValue,
    Request, Response, Retriever, Snapshot, Storage, Transaction, TxnOption, ValueEntry,
    new_value_entry,
};
use tidb_kv::version::{Version, new_version};
use tidb_model::{
    ActionAddColumn, ActionCreateTable, ColumnInfo, DBInfo, SchemaDiff, StatePublic, TableInfo,
};
use tidb_parser::model::CIStr;
use tidb_parser::types::FieldType;
use tidb_parser::{ParseOptions, parse};
use tidb_session::{
    Dialect, ExternalReadClassification, ExternalReadConfig, Session, classify_external_read_error,
    is_gc_too_early_error,
};
use tidb_sessionctx::variable::session::GlobalVarAccessor;
use tidb_sessiontxn::sctx::{ExternalReadTs, Oracle, ReadTsSource, TsFuture};
use tidb_types::datum::new_int_datum;

const DB_ID: i64 = 100;

/// Serializes tests that read or mutate the process-global `EnableRCReadCheckTS` or
/// `EnableMDL` atomics (the stale read tests pin `EnableMDL` through [`pin_mdl`]).
static RC_GLOBAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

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

fn gc_too_early_error() -> Error {
    let m = tidb_base::mysql::new_err(ErrGCTooEarly, vec![]);
    tidb_base::errors::normalize(
        m.message,
        [
            tidb_base::errors::mysql_error_code(ErrGCTooEarly as isize),
            tidb_base::errors::rfc_code_text(format!("mysql:{ErrGCTooEarly}")),
        ],
    )
}

struct MemSnap {
    pairs: Pairs,
    ts: u64,
    gc_safe_point: Arc<AtomicU64>,
    data_reads: Arc<Mutex<Vec<u64>>>,
}

impl MemSnap {
    fn check_gc(&self, key: &[u8]) -> Result<(), Error> {
        // Only apply GC safepoint and data-read tracking to table data keys (`t...`), not meta (`m...`).
        if key.starts_with(b"t") {
            self.data_reads.lock().push(self.ts);
            let sp = self.gc_safe_point.load(Ordering::SeqCst);
            if sp > 0 && self.ts < sp {
                return Err(gc_too_early_error());
            }
        }
        Ok(())
    }
}

impl Getter for MemSnap {
    fn get<'a>(
        &'a self,
        _: &'a Context,
        k: &'a Key,
        _: &'a [GetOption],
    ) -> KvFuture<'a, ValueEntry> {
        let r = match self.check_gc(&k.0) {
            Err(e) => Err(e),
            Ok(()) => match self.pairs.get(&k.0) {
                Some(v) => Ok(new_value_entry(v.clone(), 0)),
                None => Err(ErrNotExist.clone()),
            },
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
        if let Err(e) = self.check_gc(&k.0) {
            return Box::pin(async move { Err(e) });
        }
        let pairs: Vec<_> = self
            .pairs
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
            if let Err(e) = self.check_gc(&k.0) {
                return Box::pin(async move { Err(e) });
            }
            if let Some(v) = self.pairs.get(&k.0) {
                out.insert(k.0.clone(), new_value_entry(v.clone(), 0));
            }
        }
        Box::pin(async move { Ok(out) })
    }
}

impl Snapshot for MemSnap {
    fn set_option(&self, _: isize, _: OptionValue) {}
}

struct CoprResponse {
    err: Option<Error>,
}

impl Response for CoprResponse {
    fn next<'a>(
        &'a mut self,
        _: &'a Context,
    ) -> KvFuture<'a, Option<Box<dyn tidb_kv::kv::ResultSubset>>> {
        let res = match self.err.take() {
            Some(e) => Err(e),
            None => Ok(None),
        };
        Box::pin(async move { res })
    }
    fn close(&mut self) -> Result<(), Error> {
        Ok(())
    }
}

struct RecordingClient {
    gc_safe_point: Arc<AtomicU64>,
    copr_start_ts: Arc<Mutex<Vec<u64>>>,
}

impl Client for RecordingClient {
    fn send(
        &self,
        _: &Context,
        req: &Request,
        _: Option<OptionValue>,
        _: &ClientSendOption,
    ) -> Box<dyn Response> {
        self.copr_start_ts.lock().push(req.start_ts);
        let sp = self.gc_safe_point.load(Ordering::SeqCst);
        let err = (sp > 0 && req.start_ts < sp).then(gc_too_early_error);
        Box::new(CoprResponse { err })
    }
    fn is_request_type_supported(&self, _: i64, _: i64) -> bool {
        true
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
    states: RwLock<Vec<(u64, Pairs)>>,
    gc_safe_point: Arc<AtomicU64>,
    min_safe_ts: Arc<AtomicU64>,
    data_reads: Arc<Mutex<Vec<u64>>>,
    begun_ts: Arc<Mutex<Vec<u64>>>,
    snapshot_ts: Arc<Mutex<Vec<u64>>>,
    copr_start_ts: Arc<Mutex<Vec<u64>>>,
    /// `GetOracle()` (the stale reads validate their ts with it).
    oracle: Mutex<Option<Arc<dyn tidb_kv::kv::Oracle>>>,
}

impl MvccStore {
    fn snap_at(&self, ts: u64) -> Arc<MemSnap> {
        let states = self.states.read();
        let pairs = states
            .iter()
            .rev()
            .find(|(s_ts, _)| *s_ts <= ts)
            .map(|(_, p)| p.clone())
            .unwrap_or_default();
        Arc::new(MemSnap {
            pairs,
            ts,
            gc_safe_point: Arc::clone(&self.gc_safe_point),
            data_reads: Arc::clone(&self.data_reads),
        })
    }

    fn clear_recordings(&self) {
        self.data_reads.lock().clear();
        self.begun_ts.lock().clear();
        self.snapshot_ts.lock().clear();
        self.copr_start_ts.lock().clear();
    }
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
        self.begun_ts.lock().push(start_ts);
        let snap = self.snap_at(start_ts);
        Box::pin(async move { Ok(Box::new(MemTxn { snap, start_ts }) as Box<dyn Transaction>) })
    }
    fn get_snapshot(&self, ver: Version) -> Arc<dyn Snapshot> {
        self.snapshot_ts.lock().push(ver.ver);
        self.snap_at(ver.ver)
    }
    fn get_client(&self) -> Arc<dyn Client> {
        Arc::new(RecordingClient {
            gc_safe_point: Arc::clone(&self.gc_safe_point),
            copr_start_ts: Arc::clone(&self.copr_start_ts),
        })
    }
    fn close(&self) -> Result<(), Error> {
        Ok(())
    }
    fn uuid(&self) -> String {
        "external-read-ts-test".to_owned()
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
        self.min_safe_ts.load(Ordering::SeqCst)
    }
    fn mvcc_storage(&self) -> Option<&dyn MvccStorage> {
        Some(self)
    }
    fn get_oracle(&self) -> Option<Arc<dyn tidb_kv::kv::Oracle>> {
        self.oracle.lock().clone()
    }
}

impl MvccStorage for MvccStore {
    fn get_mvcc_by_encoded_key_with_ts<'a>(
        &'a self,
        encoded_key: &'a [u8],
        start_ts: u64,
    ) -> KvFuture<'a, MvccInfo> {
        let states = self.states.read();
        // Find the earliest snapshot (<= start_ts) that first introduced `encoded_key`.
        let commit_ts = states
            .iter()
            .filter(|(ts, _)| start_ts == 0 || *ts <= start_ts)
            .find(|(_, pairs)| pairs.contains_key(encoded_key))
            .map(|(ts, _)| *ts);
        let writes = match commit_ts {
            Some(ts) => vec![MvccWrite {
                write_type: MvccWriteType::Put,
                start_ts: ts.saturating_sub(1),
                commit_ts: ts,
                short_value: Vec::new(),
            }],
            None => Vec::new(),
        };
        Box::pin(async move {
            Ok(MvccInfo {
                has_lock: false,
                writes,
            })
        })
    }

    fn get_mvcc_by_encoded_key<'a>(
        &'a self,
        encoded_key: &'a [u8],
    ) -> KvFuture<'a, tidb_kv::kv::MvccGetByKeyResponse> {
        Box::pin(async move {
            let info = self.get_mvcc_by_encoded_key_with_ts(encoded_key, 0).await?;
            Ok(tidb_kv::kv::MvccGetByKeyResponse {
                error: String::new(),
                info: Some(tidb_kv::kv::MvccInfoDetail {
                    lock: None,
                    writes: info
                        .writes
                        .into_iter()
                        .map(|w| tidb_kv::kv::MvccWriteDetail {
                            op: match w.write_type {
                                MvccWriteType::Put => 0,
                                MvccWriteType::Delete => 1,
                                MvccWriteType::Lock => 2,
                                MvccWriteType::Rollback => 3,
                                MvccWriteType::Unknown(v) => v,
                            },
                            start_ts: w.start_ts,
                            commit_ts: w.commit_ts,
                            short_value: w.short_value,
                            ..Default::default()
                        })
                        .collect(),
                    values: Vec::new(),
                }),
            })
        })
    }
}

struct CountingOracle {
    next_ts: AtomicU64,
    requests: AtomicUsize,
    low_res: AtomicUsize,
    /// The ts `GetStaleTimestamp` answers (0: none).
    stale_ts: AtomicU64,
    /// Requests of `GetTimestampAsync` that were sent, that is, whose future was polled.
    sent: Arc<AtomicUsize>,
}

impl CountingOracle {
    fn new(start: u64) -> Self {
        Self {
            next_ts: AtomicU64::new(start),
            requests: AtomicUsize::new(0),
            low_res: AtomicUsize::new(0),
            stale_ts: AtomicU64::new(0),
            sent: Arc::default(),
        }
    }
    fn reset_counts(&self) {
        self.requests.store(0, Ordering::SeqCst);
        self.low_res.store(0, Ordering::SeqCst);
    }
}

impl Oracle for CountingOracle {
    fn get_timestamp_async(&self, _: &str) -> TsFuture {
        self.requests.fetch_add(1, Ordering::SeqCst);
        let ts = self.next_ts.fetch_add(10, Ordering::SeqCst);
        let sent = Arc::clone(&self.sent);
        Box::pin(async move {
            sent.fetch_add(1, Ordering::SeqCst);
            // PD's answer is never there at once.
            tokio::task::yield_now().await;
            Ok(ts)
        })
    }
    fn get_low_resolution_timestamp_async(&self, _: &str) -> TsFuture {
        self.low_res.fetch_add(1, Ordering::SeqCst);
        let ts = self.next_ts.fetch_add(10, Ordering::SeqCst);
        Box::pin(async move { Ok(ts) })
    }
    fn get_stale_timestamp(&self, _: &str, _: u64) -> Result<u64, Error> {
        match self.stale_ts.load(Ordering::SeqCst) {
            0 => Err(tidb_base::errors::new("no stale ts")),
            ts => Ok(ts),
        }
    }
    fn validate_read_ts<'a>(
        &'a self,
        ctx: &'a Context,
        read_ts: u64,
        is_stale_read: bool,
        _txn_scope: &'a str,
    ) -> KvFuture<'a, ()> {
        if read_ts >= i64::MAX as u64 && read_ts < u64::MAX {
            return Box::pin(async move {
                Err(Error::plain(format!(
                    "MaxInt64 <= readTS < MaxUint64, readTS={read_ts}"
                )))
            });
        }
        if !ctx.validate_read_ts_for_tidb_snapshot() && !is_stale_read {
            return Box::pin(async { Ok(()) });
        }
        let current = self.next_ts.load(Ordering::SeqCst);
        Box::pin(async move {
            if read_ts > current {
                Err(Error::plain(format!(
                    "cannot set read timestamp to a future time, readTS: {read_ts}, currentTS: {current}"
                )))
            } else {
                Ok(())
            }
        })
    }
}

fn make_table(id: i64, name: &str, col_names: &[&str], revision: u64) -> TableInfo {
    let mut id_ft = FieldType::new(TypeLonglong);
    id_ft.set_flag(mysql::PriKeyFlag | mysql::NotNullFlag);
    let mut cols = vec![Arc::new(ColumnInfo {
        id: 1,
        name: CIStr::new("id"),
        offset: 0,
        field_type: id_ft,
        state: StatePublic,
        ..Default::default()
    })];
    for (idx, cname) in col_names.iter().enumerate() {
        let mut ft = FieldType::new(TypeLonglong);
        ft.set_flag(mysql::NotNullFlag);
        cols.push(Arc::new(ColumnInfo {
            id: (idx + 2) as i64,
            name: CIStr::new(cname),
            offset: (idx + 1) as isize,
            field_type: ft,
            state: StatePublic,
            ..Default::default()
        }));
    }
    TableInfo {
        id,
        name: CIStr::new(name),
        state: StatePublic,
        pk_is_handle: true,
        version: 5,
        max_column_id: cols.len() as i64,
        max_index_id: 0,
        revision,
        columns: Some(cols),
        ..Default::default()
    }
}

type RowSpec = (i64, i64, Vec<(i64, i64)>);

fn build_state(ver: i64, tables: &[&TableInfo], diffs: &[SchemaDiff], rows: &[RowSpec]) -> Pairs {
    let mut pairs = Pairs::new();
    let empty_snap = Arc::new(MemSnap {
        pairs: Pairs::new(),
        ts: 0,
        gc_safe_point: Arc::new(AtomicU64::new(0)),
        data_reads: Arc::new(Mutex::new(Vec::new())),
    });
    let s = new_structure(empty_snap, b"m");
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
    let mut enc = tidb_tablecodec::rowcodec::Encoder::with_enable(true);
    for (table_id, handle, col_vals) in rows {
        let datums: Vec<_> = col_vals.iter().map(|(_, v)| new_int_datum(*v)).collect();
        let col_ids: Vec<_> = col_vals.iter().map(|(cid, _)| *cid).collect();
        let val = tidb_tablecodec::encode_row(None, &datums, &col_ids, None, Some(&mut enc))
            .expect("encode row");
        let key = tidb_tablecodec::encode_row_key_with_handle(
            *table_id,
            &Handle::Int(IntHandle(*handle)),
        );
        pairs.insert(key.0, val);
    }
    pairs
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

fn add_col_diff(version: i64, table_id: i64) -> SchemaDiff {
    SchemaDiff {
        version,
        type_: ActionAddColumn,
        schema_id: DB_ID,
        table_id,
        ..Default::default()
    }
}

async fn run_single_i64(session: &mut Session, sql: &str) -> Result<i64, Error> {
    let stmt = parse(sql, &ParseOptions::default())
        .unwrap()
        .stmts
        .into_iter()
        .next()
        .unwrap();
    let Some(mut rs) = session.execute_stmt(stmt, sql).await? else {
        panic!("expected result set for `{sql}`");
    };
    let mut chk = rs.new_chunk()?;
    rs.next(session, &mut chk).await?;
    assert_eq!(chk.num_rows(), 1, "expected 1 row for `{sql}`");
    let v = chk.get_row(0).get_int64(0);
    rs.close(session).await?;
    Ok(v)
}

async fn run_drain(session: &mut Session, sql: &str) -> Result<usize, Error> {
    let stmt = parse(sql, &ParseOptions::default())
        .unwrap()
        .stmts
        .into_iter()
        .next()
        .unwrap();
    let Some(mut rs) = session.execute_stmt(stmt, sql).await? else {
        return Ok(0);
    };
    let mut chk = rs.new_chunk()?;
    let mut total = 0usize;
    loop {
        chk.reset();
        rs.next(session, &mut chk).await?;
        if chk.num_rows() == 0 {
            break;
        }
        total += chk.num_rows();
    }
    rs.close(session).await?;
    Ok(total)
}

fn new_test_session(
    store: &Arc<MvccStore>,
    oracle: &Arc<CountingOracle>,
    domain: &Arc<Domain>,
) -> Session {
    let mut session = Session::with_store(
        Dialect::MySQL,
        Box::new(DefaultGlobals),
        Arc::clone(store) as Arc<dyn Storage>,
        Arc::clone(oracle) as Arc<dyn Oracle>,
    );
    session.set_domain(Some(Arc::clone(domain)));
    if let Some(is) = domain.info_schema() {
        session.set_domain_info_schema(is);
    }
    session.vars_mut().current_db = "test".to_owned();
    session.vars_mut().connection_id = 1;
    session
}

#[tokio::test]
async fn external_pinned_point_get_reads_exact_mvcc_ts_with_zero_tso_rpcs() {
    let store = Arc::new(MvccStore::default());
    let oracle = Arc::new(CountingOracle::new(500));
    let t1 = make_table(110, "t1", &["v"], 1);
    let d1 = create_diff(1, 110);
    store.states.write().push((
        100,
        build_state(
            1,
            &[&t1],
            std::slice::from_ref(&d1),
            &[(110, 1, vec![(2, 1000)])],
        ),
    ));
    store.states.write().push((
        200,
        build_state(1, &[&t1], &[d1], &[(110, 1, vec![(2, 2000)])]),
    ));

    let domain = Arc::new(new_domain(Arc::clone(&store) as Arc<dyn Storage>));
    domain.reload_at(100).await.unwrap();

    let mut session = new_test_session(&store, &oracle, &domain);
    // Low-resolution TSO must be ignored when external read_ts is pinned.
    session.vars_mut().low_resolution_tso = true;

    // Pinned at ts=100: must disable MaxTS, read historical row v=1000, issue 0 TSO RPCs.
    session.set_external_read_config(
        ExternalReadConfig::from_wire(100, true, Duration::ZERO).unwrap(),
    );
    let val = run_single_i64(&mut session, "SELECT v FROM test.t1 WHERE id = 1")
        .await
        .unwrap();
    assert_eq!(val, 1000);
    assert_eq!(oracle.requests.load(Ordering::SeqCst), 0);
    assert_eq!(oracle.low_res.load(Ordering::SeqCst), 0);
    let report = session
        .last_external_read_report()
        .expect("report recorded");
    assert_eq!(report.mode, ExternalReadTs::Pinned(100));
    assert_eq!(report.read_ts_source, Some(ReadTsSource::External(100)));
    assert_eq!(report.tso_requests, 0);
    assert_eq!(report.classification, ExternalReadClassification::Normal);
    assert!(!report.used_cached_snapshot_schema);

    // Pinned at ts=200: reads v=2000, still 0 TSO RPCs.
    session.set_external_read_config(
        ExternalReadConfig::from_wire(200, true, Duration::ZERO).unwrap(),
    );
    let val = run_single_i64(&mut session, "SELECT v FROM test.t1 WHERE id = 1")
        .await
        .unwrap();
    assert_eq!(val, 2000);
    assert_eq!(oracle.requests.load(Ordering::SeqCst), 0);
    assert_eq!(oracle.low_res.load(Ordering::SeqCst), 0);
    let report = session
        .last_external_read_report()
        .expect("report recorded");
    assert_eq!(report.read_ts_source, Some(ReadTsSource::External(200)));
    assert_eq!(report.tso_requests, 0);
}

#[tokio::test]
async fn external_unpinned_fresh_uses_max_ts_and_fresh_tso() {
    let store = Arc::new(MvccStore::default());
    let oracle = Arc::new(CountingOracle::new(500));
    let t1 = make_table(110, "t1", &["v"], 1);
    let d1 = create_diff(1, 110);
    store.states.write().push((
        100,
        build_state(
            1,
            &[&t1],
            std::slice::from_ref(&d1),
            &[(110, 1, vec![(2, 1000)])],
        ),
    ));
    store.states.write().push((
        200,
        build_state(1, &[&t1], &[d1], &[(110, 1, vec![(2, 2000)])]),
    ));

    let domain = Arc::new(new_domain(Arc::clone(&store) as Arc<dyn Storage>));
    domain.reload_at(200).await.unwrap();

    let mut session = new_test_session(&store, &oracle, &domain);
    session.set_external_read_config(
        ExternalReadConfig::from_wire(u64::MAX, false, Duration::ZERO).unwrap(),
    );

    // Autocommit PointGet uses MaxTs and reads latest row v=2000 with 0 TSO RPCs.
    let val = run_single_i64(&mut session, "SELECT v FROM test.t1 WHERE id = 1")
        .await
        .unwrap();
    assert_eq!(val, 2000);
    assert_eq!(oracle.requests.load(Ordering::SeqCst), 0);
    let report = session
        .last_external_read_report()
        .expect("report recorded");
    assert_eq!(report.mode, ExternalReadTs::UnpinnedFresh);
    assert_eq!(report.read_ts_source, Some(ReadTsSource::MaxTs));
    assert_eq!(report.classification, ExternalReadClassification::Normal);

    // Non-PointGet TableReader uses fresh local TSO (not u64::MAX).
    oracle.reset_counts();
    store.clear_recordings();
    let _ = run_drain(&mut session, "SELECT v FROM test.t1 WHERE v > 0")
        .await
        .unwrap();
    assert_eq!(oracle.requests.load(Ordering::SeqCst), 1);
    assert_eq!(*store.copr_start_ts.lock(), vec![500]);
    let report = session
        .last_external_read_report()
        .expect("report recorded");
    assert_eq!(report.read_ts_source, Some(ReadTsSource::Tso));
    assert_eq!(report.tso_requests, 1);
    assert_eq!(report.classification, ExternalReadClassification::Normal);
}

#[tokio::test]
async fn external_zero_non_kv_runs_non_kv_and_flags_kv_without_sending_zero_ts() {
    let store = Arc::new(MvccStore::default());
    let oracle = Arc::new(CountingOracle::new(500));
    let t1 = make_table(110, "t1", &["v"], 1);
    let d1 = create_diff(1, 110);
    store.states.write().push((
        100,
        build_state(1, &[&t1], &[d1], &[(110, 1, vec![(2, 42)])]),
    ));

    let domain = Arc::new(new_domain(Arc::clone(&store) as Arc<dyn Storage>));
    domain.reload_at(100).await.unwrap();

    let mut session = new_test_session(&store, &oracle, &domain);
    session
        .set_external_read_config(ExternalReadConfig::from_wire(0, false, Duration::ZERO).unwrap());

    // Pure non-KV TableDual: 0 TSO RPCs, 0 KV reads, Normal classification.
    store.clear_recordings();
    oracle.reset_counts();
    assert_eq!(run_single_i64(&mut session, "SELECT 1").await.unwrap(), 1);
    assert_eq!(oracle.requests.load(Ordering::SeqCst), 0);
    assert!(store.data_reads.lock().is_empty());
    assert!(store.copr_start_ts.lock().is_empty());
    let report = session
        .last_external_read_report()
        .expect("report recorded");
    assert_eq!(report.mode, ExternalReadTs::ZeroNonKv);
    assert_eq!(report.read_ts_source, Some(ReadTsSource::External(0)));
    assert_eq!(report.tso_requests, 0);
    assert_eq!(report.classification, ExternalReadClassification::Normal);

    // Non-analyze EXPLAIN over a table: still non-KV, 0 TSO RPCs, 0 KV reads.
    store.clear_recordings();
    oracle.reset_counts();
    let rows = run_drain(&mut session, "EXPLAIN SELECT v FROM test.t1 WHERE id = 1")
        .await
        .unwrap();
    assert!(rows > 0);
    assert_eq!(oracle.requests.load(Ordering::SeqCst), 0);
    assert!(store.data_reads.lock().is_empty());
    let report = session
        .last_external_read_report()
        .expect("report recorded");
    assert_eq!(report.read_ts_source, Some(ReadTsSource::External(0)));
    assert_eq!(report.classification, ExternalReadClassification::Normal);

    // PointGet under ZeroNonKv: flags MismatchPlanKvUnderZeroTs and NEVER sends ts=0 to KV.
    store.clear_recordings();
    oracle.reset_counts();
    let val = run_single_i64(&mut session, "SELECT v FROM test.t1 WHERE id = 1")
        .await
        .unwrap();
    assert_eq!(val, 42);
    assert!(
        store.data_reads.lock().iter().all(|&ts| ts != 0),
        "must never read KV at ts=0: {:?}",
        *store.data_reads.lock()
    );
    assert!(
        store.snapshot_ts.lock().iter().all(|&ts| ts != 0),
        "must never open snapshot at ts=0"
    );
    let report = session
        .last_external_read_report()
        .expect("report recorded");
    assert_eq!(
        report.classification,
        ExternalReadClassification::MismatchPlanKvUnderZeroTs
    );
    assert_eq!(report.read_ts_source, Some(ReadTsSource::MaxTs));

    // TableReader under ZeroNonKv: flags MismatchPlanKvUnderZeroTs and uses fresh local TSO > 0.
    store.clear_recordings();
    oracle.reset_counts();
    let _ = run_drain(&mut session, "SELECT v FROM test.t1 WHERE v > 0")
        .await
        .unwrap();
    assert_eq!(*store.copr_start_ts.lock(), vec![500]);
    let report = session
        .last_external_read_report()
        .expect("report recorded");
    assert_eq!(
        report.classification,
        ExternalReadClassification::MismatchPlanKvUnderZeroTs
    );
    assert_eq!(report.read_ts_source, Some(ReadTsSource::Tso));

    // ZeroNonKv KV fallback hitting 9006 must keep MismatchPlanKvUnderZeroTs (never overwritten by SkippedGc).
    store.gc_safe_point.store(u64::MAX, Ordering::SeqCst);
    let err = run_drain(&mut session, "SELECT v FROM test.t1 WHERE v > 0")
        .await
        .unwrap_err();
    assert!(is_gc_too_early_error(&err));
    let report = session
        .last_external_read_report()
        .expect("report recorded");
    assert_eq!(
        report.classification,
        ExternalReadClassification::MismatchPlanKvUnderZeroTs
    );
}

#[tokio::test]
async fn external_pinned_schema_drift_uses_cached_snapshot_or_skips_when_evicted() {
    let store = Arc::new(MvccStore::default());
    let oracle = Arc::new(CountingOracle::new(500));
    let t1_v1 = make_table(110, "t1", &["v"], 1);
    let t1_v2 = make_table(110, "t1", &["v", "extra"], 2);
    let d1 = create_diff(1, 110);
    let d2 = add_col_diff(2, 110);

    store.states.write().push((
        100,
        build_state(
            1,
            &[&t1_v1],
            std::slice::from_ref(&d1),
            &[(110, 1, vec![(2, 111)])],
        ),
    ));
    store.states.write().push((
        200,
        build_state(
            2,
            &[&t1_v2],
            &[d1.clone(), d2.clone()],
            &[(110, 1, vec![(2, 222), (3, 999)])],
        ),
    ));

    let domain = Arc::new(new_domain(Arc::clone(&store) as Arc<dyn Storage>));
    domain.reload_at(100).await.unwrap();
    domain.reload_at(200).await.unwrap();

    let mut session = new_test_session(&store, &oracle, &domain);

    // ts=150 falls between v1@100 and v2@200: InfoCache hits v1@100 in memory.
    session.set_external_read_config(
        ExternalReadConfig::from_wire(150, true, Duration::ZERO).unwrap(),
    );
    let val = run_single_i64(&mut session, "SELECT v FROM test.t1 WHERE id = 1")
        .await
        .unwrap();
    assert_eq!(val, 111);
    let report = session
        .last_external_read_report()
        .expect("report recorded");
    assert!(report.used_cached_snapshot_schema);
    assert_eq!(report.classification, ExternalReadClassification::Normal);
    assert_eq!(report.read_ts_source, Some(ReadTsSource::External(150)));
    assert_eq!(oracle.requests.load(Ordering::SeqCst), 0);

    // Selecting column `extra` (added at v2@200) against ts=150 must fail with 1054 because
    // the cached historical v1 schema is bound!
    let err = run_single_i64(&mut session, "SELECT extra FROM test.t1 WHERE id = 1")
        .await
        .unwrap_err();
    assert_eq!(tidb_base::terror::to_sql_error(&err).code, 1054);

    // Now push 16 more schema versions so v1@100 is evicted from InfoCache (capacity 16).
    let mut all_diffs = vec![d1, d2];
    for ver in 3..=18i64 {
        let ts = 200 + (ver as u64) * 10;
        let t_next = make_table(110, "t1", &["v", "extra"], ver as u64);
        all_diffs.push(add_col_diff(ver, 110));
        store.states.write().push((
            ts,
            build_state(
                ver,
                &[&t_next],
                &all_diffs,
                &[(110, 1, vec![(2, 222), (3, 999)])],
            ),
        ));
        domain.reload_at(ts).await.unwrap();
    }

    // ts=150 is now evicted: must return ErrInfoSchemaChanged with SkippedSchemaDrift and 0 data reads.
    store.clear_recordings();
    session.set_external_read_config(
        ExternalReadConfig::from_wire(150, true, Duration::ZERO).unwrap(),
    );
    let err = run_single_i64(&mut session, "SELECT v FROM test.t1 WHERE id = 1")
        .await
        .unwrap_err();
    assert!(tidb_domain::ErrInfoSchemaChanged.equal(&err));
    assert!(store.data_reads.lock().is_empty());
    let report = session
        .last_external_read_report()
        .expect("report recorded");
    assert!(matches!(
        report.classification,
        ExternalReadClassification::SkippedSchemaDrift {
            external_ts: 150,
            latest_version: 18,
            ..
        }
    ));
}

#[tokio::test]
async fn external_pinned_schema_lag_zero_wait_reload_success_and_synced_real_error() {
    let store = Arc::new(MvccStore::default());
    let oracle = Arc::new(CountingOracle::new(500));
    let t1_v1 = make_table(110, "t1", &["v"], 1);
    let t1_v2 = make_table(110, "t1", &["v", "extra"], 2);
    let t2_v2 = make_table(111, "t2", &["w"], 2);
    let d1 = create_diff(1, 110);
    let d2 = create_diff(2, 111);

    // Sync domain only up to ts=100 (only t1(id, v) exists).
    store.states.write().push((
        100,
        build_state(
            1,
            &[&t1_v1],
            std::slice::from_ref(&d1),
            &[(110, 1, vec![(2, 10)])],
        ),
    ));
    let domain = Arc::new(new_domain(Arc::clone(&store) as Arc<dyn Storage>));
    domain.reload_at(100).await.unwrap();

    // Advance store to ts=250 with t2(id, w) and t1.extra, without reloading domain yet.
    store.states.write().push((
        250,
        build_state(
            2,
            &[&t1_v2, &t2_v2],
            &[d1, d2],
            &[(110, 1, vec![(2, 10), (3, 77)]), (111, 1, vec![(2, 88)])],
        ),
    ));

    let mut session = new_test_session(&store, &oracle, &domain);

    // 1) Zero wait timeout: external_ts=250 > synced_ts=100 + 1146 -> immediate SkippedSchemaLag.
    session.set_external_read_config(
        ExternalReadConfig::from_wire(250, true, Duration::ZERO).unwrap(),
    );
    let err = run_single_i64(&mut session, "SELECT w FROM test.t2 WHERE id = 1")
        .await
        .unwrap_err();
    assert_eq!(tidb_base::terror::to_sql_error(&err).code, 1146);
    let report = session
        .last_external_read_report()
        .expect("report recorded");
    assert!(!report.schema_reload_attempted);
    assert_eq!(
        report.classification,
        ExternalReadClassification::SkippedSchemaLag {
            external_ts: 250,
            synced_ts: 100,
            err_code: 1146,
        }
    );

    // 1b) Zero wait timeout on missing column 1054 -> immediate SkippedSchemaLag.
    let err = run_single_i64(&mut session, "SELECT extra FROM test.t1 WHERE id = 1")
        .await
        .unwrap_err();
    assert_eq!(tidb_base::terror::to_sql_error(&err).code, 1054);
    let report = session
        .last_external_read_report()
        .expect("report recorded");
    assert_eq!(
        report.classification,
        ExternalReadClassification::SkippedSchemaLag {
            external_ts: 250,
            synced_ts: 100,
            err_code: 1054,
        }
    );

    // 2) Bounded wait timeout: triggers singleflight reload, catches up to ts=250, and succeeds!
    session.set_external_read_config(
        ExternalReadConfig::from_wire(250, true, Duration::from_secs(2)).unwrap(),
    );
    let val = run_single_i64(&mut session, "SELECT w FROM test.t2 WHERE id = 1")
        .await
        .unwrap();
    assert_eq!(val, 88);
    let report = session
        .last_external_read_report()
        .expect("report recorded");
    assert!(report.schema_reload_attempted);
    assert_eq!(report.classification, ExternalReadClassification::Normal);
    assert_eq!(report.read_ts_source, Some(ReadTsSource::External(250)));
    assert_eq!(oracle.requests.load(Ordering::SeqCst), 0);

    // 3) Now synced_ts >= 250: a genuinely nonexistent column must NOT be classified as lag!
    let err = run_single_i64(&mut session, "SELECT no_such_col FROM test.t1 WHERE id = 1")
        .await
        .unwrap_err();
    assert_eq!(tidb_base::terror::to_sql_error(&err).code, 1054);
    let report = session
        .last_external_read_report()
        .expect("report recorded");
    assert!(!report.schema_reload_attempted);
    assert_eq!(report.classification, ExternalReadClassification::Normal);
}

#[tokio::test]
async fn external_pinned_gc_too_early_9006_classified_as_skipped_gc() {
    let store = Arc::new(MvccStore::default());
    let oracle = Arc::new(CountingOracle::new(500));
    let t1 = make_table(110, "t1", &["v"], 1);
    let d1 = create_diff(1, 110);
    store.states.write().push((
        100,
        build_state(1, &[&t1], &[d1], &[(110, 1, vec![(2, 42)])]),
    ));

    let domain = Arc::new(new_domain(Arc::clone(&store) as Arc<dyn Storage>));
    domain.reload_at(100).await.unwrap();

    // Advance GC safe point past external_ts=100.
    store.gc_safe_point.store(150, Ordering::SeqCst);

    let mut session = new_test_session(&store, &oracle, &domain);
    session.set_external_read_config(
        ExternalReadConfig::from_wire(100, true, Duration::ZERO).unwrap(),
    );

    // 1) PointGet path hits 9006 during snapshot get / next.
    let err = run_single_i64(&mut session, "SELECT v FROM test.t1 WHERE id = 1")
        .await
        .unwrap_err();
    assert!(is_gc_too_early_error(&err), "expected 9006, got {err}");
    let report = session
        .last_external_read_report()
        .expect("report recorded");
    assert_eq!(
        report.classification,
        ExternalReadClassification::SkippedGc {
            external_ts: Some(100),
        }
    );

    // 2) TableReader streaming path hits 9006 during ExecStmtResult::next().
    let err = run_drain(&mut session, "SELECT v FROM test.t1 WHERE v > 0")
        .await
        .unwrap_err();
    assert!(is_gc_too_early_error(&err), "expected 9006, got {err}");
    let report = session
        .last_external_read_report()
        .expect("report recorded");
    assert_eq!(
        report.classification,
        ExternalReadClassification::SkippedGc {
            external_ts: Some(100),
        }
    );
}

#[tokio::test]
async fn external_pinned_explicit_rc_advances_per_statement_ts_with_zero_tso() {
    let _rc_guard = RC_GLOBAL.lock().await;
    let store = Arc::new(MvccStore::default());
    let oracle = Arc::new(CountingOracle::new(500));
    let t1 = make_table(110, "t1", &["v"], 1);
    let d1 = create_diff(1, 110);
    store.states.write().push((
        100,
        build_state(
            1,
            &[&t1],
            std::slice::from_ref(&d1),
            &[(110, 1, vec![(2, 1000)])],
        ),
    ));
    store.states.write().push((
        200,
        build_state(1, &[&t1], &[d1], &[(110, 1, vec![(2, 2000)])]),
    ));

    let domain = Arc::new(new_domain(Arc::clone(&store) as Arc<dyn Storage>));
    domain.reload_at(200).await.unwrap();

    let mut session = new_test_session(&store, &oracle, &domain);
    // Enter an explicit pessimistic READ-COMMITTED transaction pinned at ts=100.
    session.vars_mut().txn_mode = "PESSIMISTIC".to_owned();
    session
        .vars_mut()
        .set_system_var("transaction_isolation", "READ-COMMITTED")
        .unwrap();
    session.set_external_read_config(
        ExternalReadConfig::from_wire(100, true, Duration::ZERO).unwrap(),
    );
    tidb_sessiontxn::TxnManager::enter_new_txn(
        session.core_mut(),
        tidb_sessiontxn::EnterNewTxnRequest {
            tp: tidb_sessiontxn::EnterNewTxnType::EnterNewTxnWithBeginStmt,
            provider: None,
            txn_mode: "PESSIMISTIC".to_owned(),
            causal_consistency_only: false,
            stale_read_ts: 0,
        },
    )
    .await
    .unwrap();

    // Statement 1 in RC pinned at ts=100 reads v=1000.
    let v1 = run_single_i64(&mut session, "SELECT v FROM test.t1 WHERE id = 1")
        .await
        .unwrap();
    assert_eq!(v1, 1000);
    assert_eq!(
        session.last_external_read_report().unwrap().read_ts_source,
        Some(ReadTsSource::External(100))
    );

    // Statement 2 in the SAME RC transaction pinned at ts=200 reads v=2000 with 0 TSO RPCs.
    session.set_external_read_config(
        ExternalReadConfig::from_wire(200, true, Duration::ZERO).unwrap(),
    );
    let v2 = run_single_i64(&mut session, "SELECT v FROM test.t1 WHERE id = 1")
        .await
        .unwrap();
    assert_eq!(v2, 2000);
    assert_eq!(oracle.requests.load(Ordering::SeqCst), 0);
    assert_eq!(
        session.last_external_read_report().unwrap().read_ts_source,
        Some(ReadTsSource::External(200))
    );
}

#[tokio::test]
async fn external_pinned_schema_lag_reload_still_behind_and_unknown_db_1049() {
    let store = Arc::new(MvccStore::default());
    let oracle = Arc::new(CountingOracle::new(500));
    let t1 = make_table(110, "t1", &["v"], 1);
    let d1 = create_diff(1, 110);
    store.states.write().push((
        100,
        build_state(1, &[&t1], &[d1], &[(110, 1, vec![(2, 10)])]),
    ));

    let domain = Arc::new(new_domain(Arc::clone(&store) as Arc<dyn Storage>));
    domain.reload_at(100).await.unwrap();

    let mut session = new_test_session(&store, &oracle, &domain);

    // Bounded reload runs once, store is still at ts=100 < external_ts=500 -> SkippedSchemaLag (1146).
    session.set_external_read_config(
        ExternalReadConfig::from_wire(500, true, Duration::from_millis(200)).unwrap(),
    );
    let err = run_single_i64(&mut session, "SELECT v FROM test.missing_tbl WHERE id = 1")
        .await
        .unwrap_err();
    assert_eq!(tidb_base::terror::to_sql_error(&err).code, 1146);
    let report = session
        .last_external_read_report()
        .expect("report recorded");
    assert!(report.schema_reload_attempted);
    assert_eq!(
        report.classification,
        ExternalReadClassification::SkippedSchemaLag {
            external_ts: 500,
            synced_ts: 100,
            err_code: 1146,
        }
    );

    // Unknown database (1049) via classify_external_read_error: lag when ts > synced_ts,
    // None (real error) when ts <= synced_ts.
    let err_1049 = tidb_infoschema::error::ErrDatabaseNotExists
        .gen_with_stack_by_args(vec![tidb_base::gofmt::Arg::from("unknown_db")]);
    assert_eq!(tidb_base::terror::to_sql_error(&err_1049).code, 1049);
    assert_eq!(
        classify_external_read_error(ExternalReadTs::Pinned(500), Some(100), &err_1049),
        Some(ExternalReadClassification::SkippedSchemaLag {
            external_ts: 500,
            synced_ts: 100,
            err_code: 1049,
        })
    );
    assert_eq!(
        classify_external_read_error(ExternalReadTs::Pinned(100), Some(100), &err_1049),
        None
    );
}

#[tokio::test]
async fn external_pinned_rc_read_check_ts_still_returns_1235() {
    let _rc_guard = RC_GLOBAL.lock().await;

    let store = Arc::new(MvccStore::default());
    let oracle = Arc::new(CountingOracle::new(500));
    let t1 = make_table(110, "t1", &["v"], 1);
    let d1 = create_diff(1, 110);
    store.states.write().push((
        100,
        build_state(1, &[&t1], &[d1], &[(110, 1, vec![(2, 1000)])]),
    ));
    let domain = Arc::new(new_domain(Arc::clone(&store) as Arc<dyn Storage>));
    domain.reload_at(100).await.unwrap();

    let mut session = new_test_session(&store, &oracle, &domain);
    assert!(session.vars().connection_id > 0);
    session.vars_mut().txn_mode = "PESSIMISTIC".to_owned();
    session
        .vars_mut()
        .set_system_var("transaction_isolation", "READ-COMMITTED")
        .unwrap();
    tidb_sessiontxn::TxnManager::enter_new_txn(
        session.core_mut(),
        tidb_sessiontxn::EnterNewTxnRequest {
            tp: tidb_sessiontxn::EnterNewTxnType::EnterNewTxnWithBeginStmt,
            provider: None,
            txn_mode: "PESSIMISTIC".to_owned(),
            causal_consistency_only: false,
            stale_read_ts: 0,
        },
    )
    .await
    .unwrap();

    session.set_external_read_config(
        ExternalReadConfig::from_wire(100, true, Duration::ZERO).unwrap(),
    );
    tidb_sessionctx::variable::tidb_vars::EnableRCReadCheckTS.store(true, Ordering::SeqCst);
    let err = run_single_i64(&mut session, "SELECT v FROM test.t1 WHERE id = 1")
        .await
        .unwrap_err();
    tidb_sessionctx::variable::tidb_vars::EnableRCReadCheckTS.store(false, Ordering::SeqCst);
    assert_eq!(err.code(), 1235);
    assert!(String::from_utf8_lossy(&err.get_msg()).contains("tidb_rc_read_check_ts"));
}

#[tokio::test]
async fn external_pinned_explicit_txn_after_plain_begin_cached_snapshot_and_minstartts() {
    let _rc_guard = RC_GLOBAL.lock().await;
    struct RestoreMdl(bool);
    impl Drop for RestoreMdl {
        fn drop(&mut self) {
            tidb_sessionctx::variable::tidb_vars::EnableMDL.store(self.0, Ordering::SeqCst);
        }
    }
    let _mdl_guard =
        RestoreMdl(tidb_sessionctx::variable::tidb_vars::EnableMDL.swap(true, Ordering::SeqCst));
    let store = Arc::new(MvccStore::default());
    let oracle = Arc::new(CountingOracle::new(500));
    let t1_v1 = make_table(110, "t1", &["v"], 1);
    let t_drop_v1 = make_table(112, "t_drop", &["v"], 1);
    let t1_v2 = make_table(110, "t1", &["v", "extra"], 2);
    let d1 = create_diff(1, 110);
    let d2 = add_col_diff(2, 110);

    // v1@100 has t1(id, v) and t_drop(id, v); v2@200 modifies t1's revision and drops t_drop.
    store.states.write().push((
        100,
        build_state(
            1,
            &[&t1_v1, &t_drop_v1],
            std::slice::from_ref(&d1),
            &[(110, 1, vec![(2, 111)]), (112, 1, vec![(2, 333)])],
        ),
    ));
    store.states.write().push((
        200,
        build_state(
            2,
            &[&t1_v2],
            &[d1, d2],
            &[(110, 1, vec![(2, 222), (3, 999)])],
        ),
    ));

    let domain = Arc::new(new_domain(Arc::clone(&store) as Arc<dyn Storage>));
    domain.reload_at(100).await.unwrap();
    domain.reload_at(200).await.unwrap();

    // Test both RR and RC opened by plain BEGIN (ExternalReadConfig == None, connection_id > 0).
    for isolation in ["REPEATABLE-READ", "READ-COMMITTED"] {
        let mut session = new_test_session(&store, &oracle, &domain);
        session.vars_mut().txn_mode = "PESSIMISTIC".to_owned();
        session
            .vars_mut()
            .set_system_var("transaction_isolation", isolation)
            .unwrap();
        // Plain BEGIN without external_read_config activates txn at local_begin_ts >= 500.
        tidb_sessiontxn::TxnManager::enter_new_txn(
            session.core_mut(),
            tidb_sessiontxn::EnterNewTxnRequest {
                tp: tidb_sessiontxn::EnterNewTxnType::EnterNewTxnWithBeginStmt,
                provider: None,
                txn_mode: "PESSIMISTIC".to_owned(),
                causal_consistency_only: false,
                stale_read_ts: 0,
            },
        )
        .await
        .unwrap();
        assert!(session.vars().state.txn_ctx.start_ts >= 500);
        session.vars_mut().set_in_txn(true);
        session.vars_mut().state.txn_ctx.enable_mdl = true;

        // Pinned ts=150 resolves CachedSnapshot(v1@100): must NOT fail MDL on t1 revision change
        // or dropped t_drop, and must restore vars.state.snapshot_infoschema == false afterwards.
        store.clear_recordings();
        session.set_external_read_config(
            ExternalReadConfig::from_wire(150, true, Duration::ZERO).unwrap(),
        );
        let v1 = run_single_i64(&mut session, "SELECT v FROM test.t1 WHERE id = 1")
            .await
            .unwrap();
        assert_eq!(v1, 111, "isolation={isolation}");
        assert!(session.vars().state.snapshot_infoschema.is_none());
        let report = session.last_external_read_report().unwrap();
        assert!(report.used_cached_snapshot_schema);
        assert_eq!(report.compiled_schema_version, Some(1));
        assert_eq!(
            session.core().show_process_info().unwrap().cur_txn_start_ts,
            150,
            "ProcessInfo.cur_txn_start_ts must report min(local_begin_ts, ext_ts) for minstartts"
        );

        let v_drop = run_single_i64(&mut session, "SELECT v FROM test.t_drop WHERE id = 1")
            .await
            .unwrap();
        assert_eq!(
            v_drop, 333,
            "dropped table still visible in CachedSnapshot v1"
        );
        if isolation == "REPEATABLE-READ" {
            // Two RR statements at ext_ts=150 share 1 snapshot allocation at 150.
            let snaps: Vec<u64> = store
                .snapshot_ts
                .lock()
                .iter()
                .copied()
                .filter(|&ts| ts == 150)
                .collect();
            assert_eq!(snaps.len(), 1, "RR should share 1 snapshot at ext_ts=150");
        }
    }
}

#[tokio::test]
async fn external_pinned_explicit_rr_after_plain_begin_schema_lag_and_stmt2() {
    let store = Arc::new(MvccStore::default());
    let oracle = Arc::new(CountingOracle::new(500));
    let t1_v1 = make_table(110, "t1", &["v"], 1);
    let t1_v2 = make_table(110, "t1", &["v", "extra"], 2);
    let t2_v2 = make_table(111, "t2", &["w"], 2);
    let d1 = create_diff(1, 110);
    let d2 = create_diff(2, 111);

    // Sync domain at v1@100 and open plain BEGIN in RR at v1.
    store.states.write().push((
        100,
        build_state(
            1,
            &[&t1_v1],
            std::slice::from_ref(&d1),
            &[(110, 1, vec![(2, 10)])],
        ),
    ));
    let domain = Arc::new(new_domain(Arc::clone(&store) as Arc<dyn Storage>));
    domain.reload_at(100).await.unwrap();

    let mut session = new_test_session(&store, &oracle, &domain);
    session.vars_mut().txn_mode = "PESSIMISTIC".to_owned();
    tidb_sessiontxn::TxnManager::enter_new_txn(
        session.core_mut(),
        tidb_sessiontxn::EnterNewTxnRequest {
            tp: tidb_sessiontxn::EnterNewTxnType::EnterNewTxnWithBeginStmt,
            provider: None,
            txn_mode: "PESSIMISTIC".to_owned(),
            causal_consistency_only: false,
            stale_read_ts: 0,
        },
    )
    .await
    .unwrap();

    // Advance store to v2@250 with t2(id, w) and t1.extra.
    store.states.write().push((
        250,
        build_state(
            2,
            &[&t1_v2, &t2_v2],
            &[d1, d2],
            &[(110, 1, vec![(2, 10), (3, 77)]), (111, 1, vec![(2, 88)])],
        ),
    ));

    // Statement 1 in RR triggers bounded lag reload to v2 and succeeds.
    session.set_external_read_config(
        ExternalReadConfig::from_wire(250, true, Duration::from_secs(2)).unwrap(),
    );
    let w = run_single_i64(&mut session, "SELECT w FROM test.t2 WHERE id = 1")
        .await
        .unwrap();
    assert_eq!(w, 88);
    let r1 = session.last_external_read_report().unwrap();
    assert!(r1.schema_reload_attempted);
    assert_eq!(r1.compiled_schema_version, Some(2));

    // Statement 2 in the SAME RR transaction must NOT revert to BEGIN-time v1!
    let extra = run_single_i64(&mut session, "SELECT extra FROM test.t1 WHERE id = 1")
        .await
        .unwrap();
    assert_eq!(extra, 77);
    let r2 = session.last_external_read_report().unwrap();
    assert_eq!(r2.compiled_schema_version, Some(2));
    assert_eq!(r2.classification, ExternalReadClassification::Normal);
}

#[tokio::test]
async fn external_pinned_prepared_execute_warms_cached_snapshot_and_early_errors_update_report() {
    let store = Arc::new(MvccStore::default());
    let oracle = Arc::new(CountingOracle::new(500));
    let t1_v1 = make_table(110, "t1", &["v"], 1);
    let t1_v2 = make_table(110, "t1", &["v", "extra"], 2);
    let d1 = create_diff(1, 110);
    let d2 = add_col_diff(2, 110);

    store.states.write().push((
        100,
        build_state(
            1,
            &[&t1_v1],
            std::slice::from_ref(&d1),
            &[(110, 1, vec![(2, 111)])],
        ),
    ));
    store.states.write().push((
        200,
        build_state(
            2,
            &[&t1_v2],
            &[d1, d2],
            &[(110, 1, vec![(2, 222), (3, 999)])],
        ),
    ));

    let domain = Arc::new(new_domain(Arc::clone(&store) as Arc<dyn Storage>));
    domain.reload_at(100).await.unwrap();
    domain.reload_at(200).await.unwrap();

    let mut session = new_test_session(&store, &oracle, &domain);
    // Prepare on v2 so v1's SIEVE cache has NOT warmed t1 yet.
    let prep = session
        .prepare_stmt("SELECT v FROM test.t1 WHERE id = ?")
        .await
        .unwrap();

    // Execute binary prepared statement pinned to ts=150 (CachedSnapshot v1):
    // load_stmt_tables must unwrap ast::Stmt::Execute and warm t1 in CachedSnapshot v1!
    session.set_external_read_config(
        ExternalReadConfig::from_wire(150, true, Duration::ZERO).unwrap(),
    );
    let param = tidb_expression::param::BinaryParam {
        tp: TypeLonglong,
        is_unsigned: false,
        is_null: false,
        val: 1i64.to_le_bytes().to_vec(),
    };
    let mut rs = session
        .execute_prepared_stmt_binary(prep.stmt_id, vec![param])
        .await
        .unwrap()
        .expect("result set");
    let mut chk = rs.new_chunk().unwrap();
    rs.next(&mut session, &mut chk).await.unwrap();
    assert_eq!(chk.num_rows(), 1);
    assert_eq!(chk.get_row(0).get_int64(0), 111);
    rs.close(&mut session).await.unwrap();
    let r = session.last_external_read_report().unwrap();
    assert!(r.used_cached_snapshot_schema);
    assert_eq!(r.compiled_schema_version, Some(1));
    assert_eq!(r.read_ts_source, Some(ReadTsSource::External(150)));

    // Early error: unknown prepared stmt_id (8111) must reset & finalize last_external_read_report
    // (NOT return the previous statement's stale used_cached_snapshot_schema == true report!).
    let err = match session.execute_prepared_stmt_binary(999_999, vec![]).await {
        Err(e) => e,
        Ok(_) => panic!("expected 8111 ErrStmtNotFound"),
    };
    assert_eq!(tidb_base::terror::to_sql_error(&err).code, 8111);
    let r_early = session
        .last_external_read_report()
        .expect("early 8111 error must still produce a fresh report");
    assert!(!r_early.used_cached_snapshot_schema);
    assert_eq!(r_early.compiled_schema_version, None);
    assert_eq!(r_early.classification, ExternalReadClassification::Normal);
}

// ------------------------------------------------------------------ stale reads (SR3a)

/// A TSO at `ms` milliseconds of physical time (logical 0).
const fn tso_at_ms(ms: u64) -> u64 {
    ms << 18
}

/// 2023-11-14 22:13:20 UTC and two later seconds.
const STALE_TS1: u64 = tso_at_ms(1_700_000_000_000);
const STALE_TS2: u64 = tso_at_ms(1_700_000_001_000);
const STALE_NOW: u64 = tso_at_ms(1_700_000_002_000);

/// `test.t1` (`id`, `v`) with `v = 1000` at `STALE_TS1` (schema version 1) and, from
/// `STALE_TS2` (schema version 2), a new column and `v = 2000`.
async fn stale_read_store() -> (Arc<MvccStore>, Arc<CountingOracle>, Arc<Domain>) {
    stale_read_store_at(STALE_TS1, STALE_TS2, STALE_NOW).await
}

/// [`stale_read_store`] with the two states at `ts1` and `ts2` and the oracle at `now`.
async fn stale_read_store_at(
    ts1: u64,
    ts2: u64,
    now: u64,
) -> (Arc<MvccStore>, Arc<CountingOracle>, Arc<Domain>) {
    let store = Arc::new(MvccStore::default());
    let oracle = Arc::new(CountingOracle::new(now));
    *store.oracle.lock() = Some(Arc::clone(&oracle) as Arc<dyn tidb_kv::kv::Oracle>);
    let t1_v1 = make_table(110, "t1", &["v"], 1);
    let t1_v2 = make_table(110, "t1", &["v", "extra"], 2);
    let d1 = create_diff(1, 110);
    let d2 = add_col_diff(2, 110);
    store.states.write().push((
        ts1,
        build_state(
            1,
            &[&t1_v1],
            std::slice::from_ref(&d1),
            &[(110, 1, vec![(2, 1000)])],
        ),
    ));
    store.states.write().push((
        ts2,
        build_state(
            2,
            &[&t1_v2],
            &[d1, d2],
            &[(110, 1, vec![(2, 2000), (3, 7)])],
        ),
    ));
    let domain = Arc::new(new_domain(Arc::clone(&store) as Arc<dyn Storage>));
    domain.reload_at(ts2).await.unwrap();
    (store, oracle, domain)
}

fn stale_session(
    store: &Arc<MvccStore>,
    oracle: &Arc<CountingOracle>,
    domain: &Arc<Domain>,
) -> Session {
    let mut session = new_test_session(store, oracle, domain);
    session
        .vars_mut()
        .set_system_var("time_zone", "+00:00")
        .unwrap();
    session
}

/// The rows (first column) and the result columns (name, table, type) of `sql`.
async fn stale_query(
    session: &mut Session,
    sql: &str,
) -> Result<(Vec<i64>, Vec<(String, String, u8)>), Error> {
    let stmt = parse(sql, &ParseOptions::default())
        .unwrap()
        .stmts
        .into_iter()
        .next()
        .unwrap();
    let Some(mut rs) = session.execute_stmt(stmt, sql).await? else {
        panic!("expected result set for `{sql}`");
    };
    let fields = rs
        .fields(session)?
        .into_iter()
        .map(|f| {
            (
                f.column_as_name.o.clone(),
                f.table_name.o.clone(),
                f.column_type.get_type(),
            )
        })
        .collect();
    let mut rows = Vec::new();
    let mut chk = rs.new_chunk()?;
    loop {
        chk.reset();
        rs.next(session, &mut chk).await?;
        if chk.num_rows() == 0 {
            break;
        }
        for i in 0..chk.num_rows() {
            rows.push(chk.get_row(i).get_int64(0));
        }
    }
    rs.close(session).await?;
    Ok((rows, fields))
}

/// Go requests the start ts before it optimizes the statement (`AdviseTxnWarmup`,
/// optimize.go:256), so that PD answers during planning.
#[tokio::test]
async fn start_ts_is_requested_while_planning() {
    let _rc_guard = RC_GLOBAL.lock().await;
    let (store, oracle, domain) = stale_read_store().await;
    let mut session = stale_session(&store, &oracle, &domain);
    // The requests sent, and the read ts of the coprocessor requests, since the last call.
    let mut seen = 0;
    let mut since_last = || {
        let sent = oracle.sent.load(Ordering::SeqCst);
        let new = sent - std::mem::replace(&mut seen, sent);
        (new, std::mem::take(&mut *store.copr_start_ts.lock()))
    };
    let next_ts = || oracle.next_ts.load(Ordering::SeqCst);
    since_last();

    // Planning fails after the request went out, so nothing ever waits for this ts.
    let unused_ts = next_ts();
    let err = stale_query(&mut session, "SELECT no_such FROM t1 WHERE v > 0")
        .await
        .unwrap_err();
    assert_eq!(err.code(), 1054, "{err}");
    assert_eq!(since_last(), (1, vec![]));
    assert!(!session.sctx().lazy_txn().valid_or_pending());

    // The next statement requests its own ts and does not read at the older, unused one.
    let ts = next_ts();
    assert!(ts > unused_ts);
    let scan = "SELECT v FROM t1 WHERE v > 0";
    stale_query(&mut session, scan).await.unwrap();
    assert_eq!(since_last(), (1, vec![ts]));

    // A subquery evaluated while planning reads at the statement's ts: one request for both.
    let ts = next_ts();
    let sql = "SELECT v FROM t1 WHERE v >= (SELECT v FROM t1 WHERE v > 0 LIMIT 1) OR v > 0";
    stale_query(&mut session, sql).await.unwrap();
    assert_eq!(since_last(), (1, vec![ts, ts]));

    // No request: nothing is read without a table, an autocommit point get reads at MaxTS, and
    // a low resolution ts is cached.
    stale_query(&mut session, "SELECT 1").await.unwrap();
    stale_query(&mut session, "SELECT v FROM t1 WHERE id = 1")
        .await
        .unwrap();
    assert_eq!(since_last(), (0, vec![]));
    let low_resolution = |session: &mut Session, on: &str| {
        session
            .vars_mut()
            .set_system_var("tidb_low_resolution_tso", on)
            .unwrap();
    };
    low_resolution(&mut session, "ON");
    stale_query(&mut session, scan).await.unwrap();
    low_resolution(&mut session, "OFF");
    assert_eq!(since_last().0, 0);

    // The statements of a transaction share its ts.
    let begin = parse("BEGIN", &ParseOptions::default())
        .unwrap()
        .stmts
        .remove(0);
    session.execute_stmt(begin, "BEGIN").await.unwrap();
    let ts = next_ts();
    for _ in 0..2 {
        stale_query(&mut session, scan).await.unwrap();
    }
    let (sent, read_ts) = since_last();
    assert_eq!(sent, 1);
    assert_eq!(read_ts[0], read_ts[1]);
    assert!(read_ts[0] <= ts);

    // READ COMMITTED: each statement of a transaction requests its own ts, also while planning.
    exec_cmd(&mut session, "ROLLBACK").await.unwrap();
    session
        .vars_mut()
        .set_system_var("transaction_isolation", "READ-COMMITTED")
        .unwrap();
    let begin = parse("BEGIN PESSIMISTIC", &ParseOptions::default())
        .unwrap()
        .stmts
        .remove(0);
    session
        .execute_stmt(begin, "BEGIN PESSIMISTIC")
        .await
        .unwrap();
    stale_query(&mut session, scan).await.unwrap();
    since_last();
    stale_query(&mut session, "SELECT no_such FROM t1 WHERE v > 0")
        .await
        .unwrap_err();
    assert_eq!(since_last(), (1, vec![]));
    for _ in 0..2 {
        let ts = next_ts();
        stale_query(&mut session, scan).await.unwrap();
        assert_eq!(since_last(), (1, vec![ts]));
    }
    let ts = next_ts();
    stale_query(&mut session, sql).await.unwrap();
    assert_eq!(since_last(), (1, vec![ts, ts]));
}

fn v_column() -> Vec<(String, String, u8)> {
    vec![("v".to_owned(), "t1".to_owned(), TypeLonglong)]
}

/// Holds [`RC_GLOBAL`] and sets the process-global `EnableMDL` (`tidb_enable_metadata_lock`,
/// ON by default in production) to a fixed value until dropped, so a test that turns it on
/// does not change another test's statements.
struct PinnedMdl {
    prev: bool,
    _rc_guard: tokio::sync::MutexGuard<'static, ()>,
}

impl Drop for PinnedMdl {
    fn drop(&mut self) {
        tidb_sessionctx::variable::tidb_vars::EnableMDL.store(self.prev, Ordering::SeqCst);
    }
}

async fn pin_mdl(enable: bool) -> PinnedMdl {
    let rc_guard = RC_GLOBAL.lock().await;
    PinnedMdl {
        prev: tidb_sessionctx::variable::tidb_vars::EnableMDL.swap(enable, Ordering::SeqCst),
        _rc_guard: rc_guard,
    }
}

/// The ts a prepared statement's `AS OF` uses at `PREPARE` and then at `EXECUTE`, with the
/// value each reads, so that `EXECUTE` selects an InfoSchema of another schema version (the
/// plan cache's step 4 runs). With the metadata lock off, `PREPARE` reads the older version.
/// With it on, `PREPARE` (not read-only, so it takes the metadata lock) at the older version
/// stops at the `UpdateTableInfo` boundary (see
/// [`stale_read_prepare_as_of_an_older_schema_with_mdl_is_blocked`]), so `PREPARE` reads the
/// version the domain has and `EXECUTE` the older one.
fn prepare_then_execute_ts(mdl: bool) -> ((u64, i64), (u64, i64)) {
    if mdl {
        ((STALE_TS2, 2000), (STALE_TS1, 1000))
    } else {
        ((STALE_TS1, 1000), (STALE_TS2, 2000))
    }
}

fn set_ts_var(session: &Session, ts: u64) {
    session
        .vars()
        .state
        .user_vars
        .set_user_var_val("ts", tidb_types::datum::new_uint_datum(ts));
}

async fn run_prepare(session: &mut Session, prepare: &str) -> Result<(), Error> {
    let stmt = parse(prepare, &ParseOptions::default())
        .unwrap()
        .stmts
        .remove(0);
    assert!(session.execute_stmt(stmt, prepare).await?.is_none());
    Ok(())
}

/// Compile's `Preprocess`: an autocommit `SELECT ... AS OF TIMESTAMP` reads at its ts with
/// the InfoSchema at that ts (the point get, and the coprocessor request's ts), without a TSO
/// request; the next statement reads the latest data again (the staleness provider replaced
/// the statement's own one).
#[tokio::test]
async fn stale_read_as_of_autocommit_select_reads_at_its_ts() {
    for mdl in [false, true] {
        let _mdl = pin_mdl(mdl).await;
        as_of_autocommit_select_reads_at_its_ts().await;
    }
}

async fn as_of_autocommit_select_reads_at_its_ts() {
    let (store, oracle, domain) = stale_read_store().await;
    let mut session = stale_session(&store, &oracle, &domain);
    oracle.reset_counts();
    let as_of = format!("as of timestamp tidb_parse_tso({STALE_TS1})");

    let (rows, fields) = stale_query(
        &mut session,
        &format!("select v from test.t1 {as_of} where id = 1"),
    )
    .await
    .unwrap();
    assert_eq!(rows, vec![1000]);
    assert_eq!(fields, v_column());
    assert_eq!(oracle.requests.load(Ordering::SeqCst), 0);
    // The autocommit statement ended its transaction (`CommitTxn` → `TxnCtx.Cleanup`): no
    // stale-read state is left for the router's refusal of PoC table reads, and the session
    // is not in a transaction.
    assert!(!session.vars().state.txn_ctx.is_staleness);
    assert!(!session.vars().in_txn());

    store.clear_recordings();
    let (rows, fields) = stale_query(
        &mut session,
        &format!("select v from test.t1 {as_of} where v > 0"),
    )
    .await
    .unwrap();
    // The recording client answers no rows: the request's ts is what is checked.
    assert!(rows.is_empty());
    assert_eq!(fields, v_column());
    assert_eq!(*store.copr_start_ts.lock(), vec![STALE_TS1]);
    assert_eq!(oracle.requests.load(Ordering::SeqCst), 0);

    let (rows, _) = stale_query(&mut session, "select v from test.t1 where id = 1")
        .await
        .unwrap();
    assert_eq!(rows, vec![2000]);
    assert!(!session.vars().state.txn_ctx.is_staleness);
}

/// `tidb_read_staleness`: the ts is the statement's time (`GetStmtTimestamp`, from the
/// oracle's stale ts, no TSO request) minus the staleness, evaluated at the first table. The
/// newer state is an hour after the wall clock, so 5 seconds ago reads the older one.
#[tokio::test]
async fn stale_read_read_staleness_reads_at_the_stale_ts() {
    for mdl in [false, true] {
        let _mdl = pin_mdl(mdl).await;
        read_staleness_reads_at_the_stale_ts().await;
    }
}

async fn read_staleness_reads_at_the_stale_ts() {
    let now_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64;
    let (store, oracle, domain) = stale_read_store_at(
        tso_at_ms(now_ms - 3_600_000),
        tso_at_ms(now_ms + 3_600_000),
        tso_at_ms(now_ms + 7_200_000),
    )
    .await;
    let mut session = stale_session(&store, &oracle, &domain);
    oracle.stale_ts.store(STALE_TS1, Ordering::SeqCst);
    session
        .vars_mut()
        .set_system_var("tidb_read_staleness", "-5")
        .unwrap();
    oracle.reset_counts();
    let (rows, fields) = stale_query(&mut session, "select v from test.t1 where id = 1")
        .await
        .unwrap();
    assert_eq!(rows, vec![1000]);
    assert_eq!(fields, v_column());
    assert_eq!(oracle.requests.load(Ordering::SeqCst), 0);
}

/// PREPARE's `Preprocess` (GeneratePlanCacheStmtWithAST) evaluates the `AS OF` and keeps the
/// evaluator; EXECUTE's `Preprocess` evaluates it again (`OnExecutePreparedStmt`). Text and
/// binary protocol; with the metadata lock off and on (at the domain's schema version when it
/// is on, [`prepare_then_execute_ts`]).
#[tokio::test]
async fn stale_read_prepared_as_of_text_and_binary() {
    for mdl in [false, true] {
        let _mdl = pin_mdl(mdl).await;
        let ((ts, want), _) = prepare_then_execute_ts(mdl);
        prepared_as_of_text_and_binary(ts, want).await;
    }
}

async fn prepared_as_of_text_and_binary(ts: u64, want: i64) {
    let (store, oracle, domain) = stale_read_store().await;
    let mut session = stale_session(&store, &oracle, &domain);
    let sql = format!("select v from test.t1 as of timestamp tidb_parse_tso({ts}) where id = 1");

    let prepare = format!("prepare s from '{sql}'");
    let stmt = parse(&prepare, &ParseOptions::default())
        .unwrap()
        .stmts
        .remove(0);
    assert!(
        session
            .execute_stmt(stmt, &prepare)
            .await
            .unwrap()
            .is_none()
    );
    let (rows, fields) = stale_query(&mut session, "execute s").await.unwrap();
    assert_eq!(rows, vec![want]);
    assert_eq!(fields, v_column());

    let prep = session.prepare_stmt(&sql).await.unwrap();
    let mut rs = session
        .execute_prepared_stmt_binary(prep.stmt_id, vec![])
        .await
        .unwrap()
        .expect("result set");
    let mut chk = rs.new_chunk().unwrap();
    rs.next(&mut session, &mut chk).await.unwrap();
    assert_eq!(chk.num_rows(), 1);
    assert_eq!(chk.get_row(0).get_int64(0), want);
    rs.close(&mut session).await.unwrap();
}

/// With the metadata lock on, `PREPARE` is not read-only (`IsReadOnly` is false for a
/// `PrepareStmt`, `planner/optimize.go:59`, `parser/ast/util.go:24`) and its `Preprocess` does
/// not replace the transaction's provider (no `InitTxnContextProvider`), so
/// `tryLockMDLAndUpdateSchemaIfNecessary` (`planner/core/preprocess.go:2057`) does not return
/// early and finds the domain's newer `t1`: `SessionExtendedLookup` wraps the stale InfoSchema
/// and `UpdateTableInfo` (`preprocess.go:2184`) attaches the newer definition so BOTH text
/// `PREPARE` and binary `prepare_stmt` succeed (D06.3 Part 2 §2.1).
#[tokio::test]
async fn stale_read_prepare_as_of_an_older_schema_with_mdl_succeeds() {
    let _mdl = pin_mdl(true).await;
    let (store, oracle, domain) = stale_read_store().await;
    let mut session = stale_session(&store, &oracle, &domain);
    let sql =
        format!("select v from test.t1 as of timestamp tidb_parse_tso({STALE_TS1}) where id = 1");
    run_prepare(&mut session, &format!("prepare s from '{sql}'"))
        .await
        .expect("text PREPARE ... AS OF with MDL must succeed via UpdateTableInfo");
    let (rows, _) = stale_query(&mut session, "execute s").await.unwrap();
    assert_eq!(rows, vec![1000]);
    let prep = session
        .prepare_stmt(&sql)
        .await
        .expect("binary PREPARE ... AS OF with MDL must succeed via UpdateTableInfo");
    assert_eq!(prep.param_count, 0);
}

/// The plan cache's `Preprocess` (step 4): the `AS OF` of the prepared statement now selects an
/// InfoSchema of another version, so the prepared AST is preprocessed again; its stale read
/// inputs are evaluated over the prepared AST and the statement is compiled again.
#[tokio::test]
async fn stale_read_execute_after_schema_change_preprocesses_the_prepared_ast() {
    for mdl in [false, true] {
        let _mdl = pin_mdl(mdl).await;
        let ((prep_ts, prep_want), (exec_ts, exec_want)) = prepare_then_execute_ts(mdl);
        let (store, oracle, domain) = stale_read_store().await;
        let mut session = stale_session(&store, &oracle, &domain);
        set_ts_var(&session, prep_ts);
        run_prepare(
            &mut session,
            "prepare s from 'select v from test.t1 as of timestamp tidb_parse_tso(@ts) where id = 1'",
        )
        .await
        .unwrap();
        let (rows, _) = stale_query(&mut session, "execute s").await.unwrap();
        assert_eq!(rows, vec![prep_want]);

        set_ts_var(&session, exec_ts);
        let (rows, fields) = stale_query(&mut session, "execute s").await.unwrap();
        assert_eq!(rows, vec![exec_want]);
        assert_eq!(fields, v_column());
    }
}

/// The plan cache's `Preprocess` (step 4) with an uncorrelated KV subquery: the compile after
/// the step 4 prefetch stops for the subquery's read ts and the session compiles once more; that
/// compile still runs step 4 and gets the same prefetched inputs (Go preprocesses once and
/// returns the rows).
#[tokio::test(flavor = "multi_thread")]
async fn stale_read_execute_step4_inputs_survive_a_later_compile_retry() {
    for mdl in [false, true] {
        let _mdl = pin_mdl(mdl).await;
        let ((prep_ts, _), (exec_ts, exec_want)) = prepare_then_execute_ts(mdl);
        let (store, oracle, domain) = stale_read_store().await;
        let mut session = stale_session(&store, &oracle, &domain);
        set_ts_var(&session, prep_ts);
        let prepare = "prepare s from 'select v from test.t1 as of timestamp tidb_parse_tso(@ts) \
                       where id = (select id from test.t1 as of timestamp tidb_parse_tso(@ts) where id = 1)'";
        run_prepare(&mut session, prepare).await.unwrap();

        set_ts_var(&session, exec_ts);
        let (rows, fields) = stale_query(&mut session, "execute s").await.unwrap();
        assert_eq!(rows, vec![exec_want]);
        assert_eq!(fields, v_column());
    }
}

/// An `AS OF` with an assignment in a prepared statement whose `EXECUTE` preprocesses the
/// prepared AST again (step 4) and then compiles again for the subquery's read ts. Go evaluates
/// the `AS OF` twice: in `Compile`'s `Preprocess` (`OnExecutePreparedStmt`) and in step 4's;
/// `@a` counts both. The compile retry after the step 4 prefetch restores the user variables of
/// after that prefetch, so its assignment is kept (and not made again).
#[tokio::test(flavor = "multi_thread")]
async fn stale_read_execute_step4_assignment_survives_a_later_compile_retry() {
    use tidb_sessionctx::exprctx::UserVarsReader as _;
    for mdl in [false, true] {
        let _mdl = pin_mdl(mdl).await;
        let ((prep_ts, _), (exec_ts, exec_want)) = prepare_then_execute_ts(mdl);
        let (store, oracle, domain) = stale_read_store().await;
        let mut session = stale_session(&store, &oracle, &domain);
        set_ts_var(&session, prep_ts);
        let prepare = "prepare s from 'select v from test.t1 \
                       as of timestamp tidb_parse_tso(if((@a := @a + 1) > 0, @ts, @ts)) \
                       where id = (select id from test.t1 as of timestamp tidb_parse_tso(@ts) where id = 1)'";
        run_prepare(&mut session, prepare).await.unwrap();

        set_ts_var(&session, exec_ts);
        session
            .vars()
            .state
            .user_vars
            .set_user_var_val("a", tidb_types::datum::new_int_datum(0));
        let (rows, _) = stale_query(&mut session, "execute s").await.unwrap();
        assert_eq!(rows, vec![exec_want]);
        let a = session
            .vars()
            .state
            .user_vars
            .get_user_var_val("a")
            .expect("@a is assigned");
        assert_eq!(a.get_float64(), 2.0);
    }
}

/// In an explicit transaction the processor refuses an `AS OF` (8135) without evaluating it.
#[tokio::test]
async fn stale_read_as_of_in_txn_is_refused() {
    for mdl in [false, true] {
        let _mdl = pin_mdl(mdl).await;
        as_of_in_txn_is_refused().await;
    }
}

async fn as_of_in_txn_is_refused() {
    let (store, oracle, domain) = stale_read_store().await;
    let mut session = stale_session(&store, &oracle, &domain);
    let begin = "begin";
    let stmt = parse(begin, &ParseOptions::default())
        .unwrap()
        .stmts
        .remove(0);
    session.execute_stmt(stmt, begin).await.unwrap();
    let err = stale_query(
        &mut session,
        &format!("select v from test.t1 as of timestamp tidb_parse_tso({STALE_TS1}) where id = 1"),
    )
    .await
    .unwrap_err();
    let sql_err = tidb_base::terror::to_sql_error(&err);
    assert_eq!(sql_err.code, 8135);
    assert_eq!(
        String::from_utf8_lossy(&sql_err.message),
        "invalid as of timestamp: as of timestamp can't be set in transaction."
    );
}

fn user_var_is_set(session: &Session, name: &str) -> bool {
    use tidb_sessionctx::exprctx::UserVarsReader as _;
    session
        .vars()
        .state
        .user_vars
        .get_user_var_val(name)
        .is_some()
}

/// The prefetch stops where the processor stops: two tables `AS OF` different ts fail with
/// Go's error, and the `AS OF` of the table after them (an assignment) is not evaluated.
#[tokio::test]
async fn stale_read_different_as_of_stops_before_the_next_table() {
    for mdl in [false, true] {
        let _mdl = pin_mdl(mdl).await;
        different_as_of_stops_before_the_next_table().await;
    }
}

async fn different_as_of_stops_before_the_next_table() {
    let (store, oracle, domain) = stale_read_store().await;
    let mut session = stale_session(&store, &oracle, &domain);
    let sql = format!(
        "select x.v from test.t1 x as of timestamp tidb_parse_tso({STALE_TS1}), \
         test.t1 y as of timestamp tidb_parse_tso({STALE_TS2}), \
         test.t1 z as of timestamp tidb_parse_tso(@b := {STALE_TS1})"
    );
    let err = stale_query(&mut session, &sql).await.unwrap_err();
    let sql_err = tidb_base::terror::to_sql_error(&err);
    assert_eq!(sql_err.code, 8135);
    assert_eq!(
        String::from_utf8_lossy(&sql_err.message),
        "can not set different time in the as of"
    );
    assert!(!user_var_is_set(&session, "b"));
}

/// D05.4 stale read spec §6 item 1 (known difference): the walk stops at an error on a node
/// before the `AS OF` table (here a CTE's missing table): Go never evaluates that `AS OF`, the
/// prefetch already did, so its assignment happened. The error is Go's.
#[tokio::test]
async fn stale_read_prefetch_evaluates_an_as_of_after_an_unrelated_error() {
    for mdl in [false, true] {
        let _mdl = pin_mdl(mdl).await;
        prefetch_evaluates_an_as_of_after_an_unrelated_error().await;
    }
}

async fn prefetch_evaluates_an_as_of_after_an_unrelated_error() {
    let (store, oracle, domain) = stale_read_store().await;
    let mut session = stale_session(&store, &oracle, &domain);
    let sql = format!(
        "with c as (select * from test.nosuch) \
         select v from c, test.t1 as of timestamp tidb_parse_tso(@a := {STALE_TS1})"
    );
    let err = stale_query(&mut session, &sql).await.unwrap_err();
    let sql_err = tidb_base::terror::to_sql_error(&err);
    assert_eq!(sql_err.code, 1146);
    assert_eq!(
        String::from_utf8_lossy(&sql_err.message),
        "Table 'test.nosuch' doesn't exist"
    );
    // Go: @a is not set.
    assert!(user_var_is_set(&session, "a"));
}

/// Helper: execute a non-row SQL statement (`SET`, `BEGIN`, `START TRANSACTION`, `COMMIT`).
async fn exec_cmd(session: &mut Session, sql: &str) -> Result<(), Error> {
    let stmt = parse(sql, &ParseOptions::default())
        .unwrap()
        .stmts
        .into_iter()
        .next()
        .unwrap();
    let rs = session.execute_stmt(stmt, sql).await?;
    if let Some(rs) = rs {
        rs.close(session).await?;
    }
    Ok(())
}

/// D05.4 SR4/SR5: `START TRANSACTION READ ONLY AS OF`, `SET TRANSACTION READ ONLY AS OF`
/// (`tx_read_ts`), `tidb_read_staleness`, and `tidb_enable_external_ts_read` read the historical
/// v1 schema (`id`, `v`) and v1 row (`v = 1000`) with 0 PD TSO RPCs, and return Go's verbatim
/// errors for future ts, forbidden combinations, and write/locking statements in stale mode.
#[tokio::test]
async fn d054_stale_txn_tx_read_ts_read_staleness_and_external_ts_read_old_schema() {
    let _mdl = pin_mdl(true).await;
    let (store, oracle, domain) = stale_read_store().await;
    let mut session = stale_session(&store, &oracle, &domain);

    // 1. START TRANSACTION READ ONLY AS OF TIMESTAMP reads v1 schema (2 cols) & v1 row (1000), 0 TSO.
    oracle.reset_counts();
    exec_cmd(
        &mut session,
        &format!("START TRANSACTION READ ONLY AS OF TIMESTAMP TIDB_PARSE_TSO({STALE_TS1})"),
    )
    .await
    .unwrap();
    assert!(session.vars().in_txn());
    assert!(session.vars().state.txn_ctx.is_staleness);
    assert_eq!(session.vars().state.txn_ctx.start_ts, STALE_TS1);
    let (rows, fields) = stale_query(&mut session, "SELECT * FROM test.t1 WHERE id = 1")
        .await
        .unwrap();
    let col_names: Vec<&str> = fields.iter().map(|f| f.0.as_str()).collect();
    assert_eq!(col_names, vec!["id", "v"]);
    assert_eq!(rows, vec![1]);
    let (v_rows, _) = stale_query(&mut session, "SELECT v FROM test.t1 WHERE id = 1")
        .await
        .unwrap();
    assert_eq!(v_rows, vec![1000]);
    assert_eq!(oracle.requests.load(Ordering::SeqCst), 0);

    // Locking read inside stale txn returns Go's exact 1105 error.
    let lock_err = stale_query(
        &mut session,
        "SELECT v FROM test.t1 WHERE id = 1 FOR UPDATE",
    )
    .await
    .unwrap_err();
    assert_eq!(
        tidb_base::terror::to_sql_error(&lock_err).code,
        1105,
        "{lock_err}"
    );
    assert!(
        lock_err
            .to_string()
            .contains("select lock hasn't been supported in stale read yet"),
        "{lock_err}"
    );

    // SET tidb_snapshot inside stale txn returns 1568.
    let set_snap_err = exec_cmd(
        &mut session,
        &format!("SET @@tidb_snapshot = '{STALE_TS1}'"),
    )
    .await
    .unwrap_err();
    assert_eq!(
        tidb_base::terror::to_sql_error(&set_snap_err).code,
        1568,
        "{set_snap_err}"
    );

    // COMMIT ends stale txn; next SELECT sees v2 schema (id, v, extra) & v2 row (2000).
    exec_cmd(&mut session, "COMMIT").await.unwrap();
    assert!(!session.vars().in_txn());
    let (_, fields_v2) = stale_query(&mut session, "SELECT * FROM test.t1 WHERE id = 1")
        .await
        .unwrap();
    let col_names_v2: Vec<&str> = fields_v2.iter().map(|f| f.0.as_str()).collect();
    assert_eq!(col_names_v2, vec!["id", "v", "extra"]);

    // 2. Future timestamp on START TRANSACTION READ ONLY AS OF fails ValidateSnapshotReadTS.
    let future_ts = STALE_NOW + (10_000 << 18);
    let err = exec_cmd(
        &mut session,
        &format!("START TRANSACTION READ ONLY AS OF TIMESTAMP TIDB_PARSE_TSO({future_ts})"),
    )
    .await
    .unwrap_err();
    assert!(
        err.to_string()
            .contains("cannot set read timestamp to a future time"),
        "{err}"
    );

    // 3. SET TRANSACTION READ ONLY AS OF TIMESTAMP + BEGIN + SELECT reads v1 schema & row.
    exec_cmd(
        &mut session,
        &format!("SET TRANSACTION READ ONLY AS OF TIMESTAMP TIDB_PARSE_TSO({STALE_TS1})"),
    )
    .await
    .unwrap();
    // Mixing SET TRANSACTION READ ONLY AS OF with START TRANSACTION READ ONLY AS OF returns Go's exact error.
    let mix_err = exec_cmd(
        &mut session,
        &format!("START TRANSACTION READ ONLY AS OF TIMESTAMP TIDB_PARSE_TSO({STALE_TS1})"),
    )
    .await
    .unwrap_err();
    assert!(
        mix_err.to_string().contains(
            "start transaction read only as of is forbidden after set transaction read only as of"
        ),
        "{mix_err}"
    );
    // Plain BEGIN consumes tx_read_ts and enters stale txn at STALE_TS1 with 0 TSO RPCs.
    oracle.reset_counts();
    exec_cmd(&mut session, "BEGIN").await.unwrap();
    assert!(session.vars().state.txn_ctx.is_staleness);
    assert_eq!(session.vars().state.txn_ctx.start_ts, STALE_TS1);
    let (v_rows, _) = stale_query(&mut session, "SELECT v FROM test.t1 WHERE id = 1")
        .await
        .unwrap();
    assert_eq!(v_rows, vec![1000]);
    assert_eq!(oracle.requests.load(Ordering::SeqCst), 0);
    exec_cmd(&mut session, "COMMIT").await.unwrap();

    // 4. One-shot autocommit SELECT after SET TRANSACTION READ ONLY AS OF reads v1 once, then resets to v2.
    exec_cmd(
        &mut session,
        &format!("SET TRANSACTION READ ONLY AS OF TIMESTAMP TIDB_PARSE_TSO({STALE_TS1})"),
    )
    .await
    .unwrap();
    let (v1_once, fields_once) = stale_query(&mut session, "SELECT * FROM test.t1 WHERE id = 1")
        .await
        .unwrap();
    assert_eq!(v1_once, vec![1]);
    let names_once: Vec<&str> = fields_once.iter().map(|f| f.0.as_str()).collect();
    assert_eq!(names_once, vec!["id", "v"]);
    assert!(session.vars().state.snapshot_infoschema.is_none());
    let (v2_after, _) = stale_query(&mut session, "SELECT v FROM test.t1 WHERE id = 1")
        .await
        .unwrap();
    assert_eq!(v2_after, vec![2000]);

    // 5. SET tidb_read_staleness = -5 reads v1 (using current wall-clock window), then clearing back to 0 reads v2.
    {
        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64;
        let ts1_now = tso_at_ms(now_ms - 3_600_000);
        let (store_now, oracle_now, domain_now) = stale_read_store_at(
            ts1_now,
            tso_at_ms(now_ms + 3_600_000),
            tso_at_ms(now_ms + 7_200_000),
        )
        .await;
        oracle_now.stale_ts.store(ts1_now, Ordering::SeqCst);
        let mut session_now = stale_session(&store_now, &oracle_now, &domain_now);
        exec_cmd(&mut session_now, "SET @@tidb_read_staleness = -5")
            .await
            .unwrap();
        let (v_stale, fields_stale) =
            stale_query(&mut session_now, "SELECT * FROM test.t1 WHERE id = 1")
                .await
                .unwrap();
        assert_eq!(v_stale, vec![1]);
        let names_stale: Vec<&str> = fields_stale.iter().map(|f| f.0.as_str()).collect();
        assert_eq!(names_stale, vec!["id", "v"]);
        exec_cmd(&mut session_now, "SET @@tidb_read_staleness = 0")
            .await
            .unwrap();
        let (_, fields_v2_now) =
            stale_query(&mut session_now, "SELECT * FROM test.t1 WHERE id = 1")
                .await
                .unwrap();
        let names_v2_now: Vec<&str> = fields_v2_now.iter().map(|f| f.0.as_str()).collect();
        assert_eq!(names_v2_now, vec!["id", "v", "extra"]);
    }

    // 6. SET tidb_enable_external_ts_read = ON + BEGIN reads external timestamp STALE_TS1.
    let prev_ext = tidb_sessionctx::variable::hook_state::GetExternalTimestamp
        .read()
        .clone();
    *tidb_sessionctx::variable::hook_state::GetExternalTimestamp.write() =
        Some(Arc::new(|| Ok(STALE_TS1)));
    let ext_res = async {
        exec_cmd(&mut session, "SET @@tidb_enable_external_ts_read = ON").await?;
        exec_cmd(&mut session, "BEGIN").await?;
        assert!(session.vars().state.txn_ctx.is_staleness);
        assert_eq!(session.vars().state.txn_ctx.start_ts, STALE_TS1);
        let (v_ext, _) = stale_query(&mut session, "SELECT v FROM test.t1 WHERE id = 1").await?;
        assert_eq!(v_ext, vec![1000]);
        exec_cmd(&mut session, "COMMIT").await?;
        exec_cmd(&mut session, "SET @@tidb_enable_external_ts_read = OFF").await?;
        Ok::<(), Error>(())
    }
    .await;
    *tidb_sessionctx::variable::hook_state::GetExternalTimestamp.write() = prev_ext;
    ext_res.unwrap();
}

#[tokio::test]
async fn d054_prepared_begin_as_of_prefetch() {
    let (store, oracle, domain) = stale_read_store().await;
    let mut session = stale_session(&store, &oracle, &domain);

    // 1. PREPARE with bare `?` evaluates `?` as NULL during PREPARE and returns 8135 (matching Go).
    let err = exec_cmd(
        &mut session,
        "PREPARE p_null FROM 'START TRANSACTION READ ONLY AS OF TIMESTAMP ?'",
    )
    .await
    .unwrap_err();
    assert_eq!(tidb_base::terror::to_sql_error(&err).code, 8135, "{err}");

    // 2. Text-protocol PREPARE + EXECUTE with parameterized COALESCE(?, TIDB_PARSE_TSO(...))
    // prefetches the bound parameter timestamp during EXECUTE and reads v1 schema & row.
    exec_cmd(
        &mut session,
        &format!(
            "PREPARE p_coalesce FROM 'START TRANSACTION READ ONLY AS OF TIMESTAMP COALESCE(?, TIDB_PARSE_TSO({STALE_TS2}))'"
        ),
    )
    .await
    .unwrap();
    // STALE_TS1 = 1_700_000_000_000 ms = 2023-11-14 22:13:20 UTC.
    let ts1_str = "2023-11-14 22:13:20.000000".to_owned();
    exec_cmd(&mut session, &format!("SET @ts1 = '{ts1_str}'"))
        .await
        .unwrap();
    exec_cmd(&mut session, "EXECUTE p_coalesce USING @ts1")
        .await
        .unwrap();
    assert!(session.vars().state.txn_ctx.is_staleness);
    assert_eq!(session.vars().state.txn_ctx.start_ts, STALE_TS1);
    let (v_rows, fields_v1) = stale_query(&mut session, "SELECT * FROM test.t1 WHERE id = 1")
        .await
        .unwrap();
    let col_names_v1: Vec<&str> = fields_v1.iter().map(|f| f.0.as_str()).collect();
    assert_eq!(col_names_v1, vec!["id", "v"]);
    assert_eq!(v_rows, vec![1]);
    exec_cmd(&mut session, "COMMIT").await.unwrap();

    // 3. Text-protocol EXECUTE with a future bound timestamp rejects with 1105.
    // STALE_NOW = 1_700_000_002_000 ms (22:13:22 UTC); +10s is 22:13:32 UTC.
    exec_cmd(
        &mut session,
        "SET @ts_future = '2023-11-14 22:13:32.000000'",
    )
    .await
    .unwrap();
    let err = exec_cmd(&mut session, "EXECUTE p_coalesce USING @ts_future")
        .await
        .unwrap_err();
    assert!(
        err.to_string()
            .contains("cannot set read timestamp to a future time"),
        "{err}"
    );

    // 4. Text-protocol PREPARE + EXECUTE with literal AS OF timestamp (0 params).
    exec_cmd(
        &mut session,
        &format!(
            "PREPARE p_lit FROM 'START TRANSACTION READ ONLY AS OF TIMESTAMP TIDB_PARSE_TSO({STALE_TS1})'"
        ),
    )
    .await
    .unwrap();
    exec_cmd(&mut session, "EXECUTE p_lit").await.unwrap();
    assert!(session.vars().state.txn_ctx.is_staleness);
    assert_eq!(session.vars().state.txn_ctx.start_ts, STALE_TS1);
    exec_cmd(&mut session, "COMMIT").await.unwrap();

    // 5. Binary-protocol COM_STMT_PREPARE + COM_STMT_EXECUTE with bound parameter.
    let prep = session
        .prepare_stmt(&format!(
            "START TRANSACTION READ ONLY AS OF TIMESTAMP COALESCE(?, TIDB_PARSE_TSO({STALE_TS2}))"
        ))
        .await
        .unwrap();
    assert_eq!(prep.param_count, 1);
    let rs = session
        .execute_prepared_stmt(
            prep.stmt_id,
            vec![tidb_types::datum::new_string_datum(ts1_str)],
        )
        .await
        .unwrap();
    assert!(rs.is_none());
    assert!(session.vars().state.txn_ctx.is_staleness);
    assert_eq!(session.vars().state.txn_ctx.start_ts, STALE_TS1);
    let (v_bin, _) = stale_query(&mut session, "SELECT v FROM test.t1 WHERE id = 1")
        .await
        .unwrap();
    assert_eq!(v_bin, vec![1000]);
    exec_cmd(&mut session, "COMMIT").await.unwrap();
}
