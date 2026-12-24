//! An immutable snapshot of all schemas, and a per-statement versioned cache of them.

use parking_lot::Mutex;
use std::collections::BTreeMap;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::time::Duration;
use std::time::Instant;

use futures::FutureExt;
use futures::future::BoxFuture;
use futures::future::Shared;

use poc_kv::KvClient;
use poc_kv::KvSnapshot;
use poc_kv::ReadOptions;

use crate::Result;
use crate::model::DbInfo;
use crate::model::SchemaState;
use crate::model::TableInfo;
use crate::reader::MetaReader;

/// Database and table names are compared case-insensitively, by their lower-case form (TiDB
/// supports only `lower_case_table_names = 2` semantics: names are stored as given and
/// looked up through `CIStr.L`).
fn lower(name: &str) -> String {
    name.to_lowercase()
}

/// One database and its public tables.
#[derive(Debug)]
struct SchemaEntry {
    info: DbInfo,
    tables: BTreeMap<String, Arc<TableInfo>>,
}

/// All public databases and tables as of one schema version (Go: `infoschema.InfoSchema`).
// go-dup: legacy prototype tidb-meta InfoSchema struct; canonical D06.3 InfoSchema trait lives in tidb-infoschema/src/infoschema.rs
#[derive(Debug)]
pub struct InfoSchema {
    version: i64,
    schemas: BTreeMap<String, SchemaEntry>,
    tables_by_id: HashMap<i64, Arc<TableInfo>>,
}

impl InfoSchema {
    /// Build from loaded meta. Non-public databases and tables (being created or dropped)
    /// are left out, as they are invisible to reads in TiDB.
    pub fn new(version: i64, dbs: Vec<(DbInfo, Vec<TableInfo>)>) -> InfoSchema {
        let mut schemas = BTreeMap::new();
        let mut tables_by_id = HashMap::new();
        for (db, tables) in dbs {
            if db.state != SchemaState::Public {
                continue;
            }
            let mut by_name = BTreeMap::new();
            for table in tables {
                if table.state != SchemaState::Public {
                    continue;
                }
                let table = Arc::new(table);
                tables_by_id.insert(table.id, table.clone());
                by_name.insert(table.name.l.clone(), table);
            }
            schemas.insert(
                db.name.l.clone(),
                SchemaEntry {
                    info: db,
                    tables: by_name,
                },
            );
        }
        InfoSchema {
            version,
            schemas,
            tables_by_id,
        }
    }

    /// Load every database and table at the snapshot's timestamp. The version is the one
    /// whose changes are completely visible at that timestamp.
    pub async fn load(snapshot: &mut KvSnapshot) -> Result<InfoSchema> {
        let start = Instant::now();
        let mut reader = MetaReader::new(snapshot);
        let version = reader.schema_version_with_non_empty_diff().await?;
        let mut dbs = Vec::new();
        for db in reader.list_databases().await? {
            if db.state != SchemaState::Public {
                continue;
            }
            let tables = reader.list_tables(db.id).await?;
            dbs.push((db, tables));
        }
        let is = InfoSchema::new(version, dbs);
        tidb_metrics::inc_poc_schema_full_load();
        tidb_base::log_warn!(
            "legacy PoC InfoSchema::load performed a full catalog scan",
            "schema_version" => is.version,
            "dbs" => is.schemas.len(),
            "tables" => is.tables_by_id.len(),
            "elapsed_ms" => start.elapsed().as_millis() as u64,
        );
        Ok(is)
    }

    /// Load only a single public database (matched case-insensitively by `db_name`) and its
    /// tables at the snapshot's timestamp (#1611). Never scans tables of any other database,
    /// avoiding multi-GiB full-catalog scans when startup only needs `mysql.tidb`.
    pub async fn load_single_db(snapshot: &mut KvSnapshot, db_name: &str) -> Result<InfoSchema> {
        let mut reader = MetaReader::new(snapshot);
        Self::load_single_db_with(&mut reader, db_name).await
    }

    async fn load_single_db_with<R: SingleDbMetaReader>(
        reader: &mut R,
        db_name: &str,
    ) -> Result<InfoSchema> {
        let version = reader.schema_version_with_non_empty_diff().await?;
        let target = lower(db_name);
        let mut dbs = Vec::new();
        for db in reader.list_databases().await? {
            if db.state != SchemaState::Public || db.name.l != target {
                continue;
            }
            let tables = reader.list_tables(db.id).await?;
            dbs.push((db, tables));
            break;
        }
        Ok(InfoSchema::new(version, dbs))
    }

    /// The schema version this snapshot corresponds to.
    pub fn version(&self) -> i64 {
        self.version
    }

    /// Database by name (case-insensitive).
    pub fn schema_by_name(&self, db: &str) -> Option<&DbInfo> {
        self.schemas.get(&lower(db)).map(|s| &s.info)
    }

    /// Table by database and table name (case-insensitive).
    pub fn table_by_name(&self, db: &str, table: &str) -> Option<Arc<TableInfo>> {
        self.schemas
            .get(&lower(db))?
            .tables
            .get(&lower(table))
            .cloned()
    }

    pub fn table_by_id(&self, id: i64) -> Option<Arc<TableInfo>> {
        self.tables_by_id.get(&id).cloned()
    }

    /// All databases, ordered by lower-case name.
    pub fn schemas(&self) -> impl Iterator<Item = &DbInfo> {
        self.schemas.values().map(|s| &s.info)
    }

    /// Tables of a database ordered by lower-case name; empty if it does not exist.
    pub fn tables(&self, db: &str) -> Vec<Arc<TableInfo>> {
        self.schemas
            .get(&lower(db))
            .map(|s| s.tables.values().cloned().collect())
            .unwrap_or_default()
    }
}

/// Narrow meta-reader seam for [`InfoSchema::load_single_db_with`] so unit tests can assert
/// zero user-database `list_tables` calls without a live TiKV cluster.
trait SingleDbMetaReader {
    fn schema_version_with_non_empty_diff(
        &mut self,
    ) -> impl std::future::Future<Output = Result<i64>>;
    fn list_databases(&mut self) -> impl std::future::Future<Output = Result<Vec<DbInfo>>>;
    fn list_tables(
        &mut self,
        db_id: i64,
    ) -> impl std::future::Future<Output = Result<Vec<TableInfo>>>;
}

impl SingleDbMetaReader for MetaReader<'_> {
    fn schema_version_with_non_empty_diff(
        &mut self,
    ) -> impl std::future::Future<Output = Result<i64>> {
        MetaReader::schema_version_with_non_empty_diff(self)
    }

    fn list_databases(&mut self) -> impl std::future::Future<Output = Result<Vec<DbInfo>>> {
        MetaReader::list_databases(self)
    }

    fn list_tables(
        &mut self,
        db_id: i64,
    ) -> impl std::future::Future<Output = Result<Vec<TableInfo>>> {
        MetaReader::list_tables(self, db_id)
    }
}

/// Number of schema versions kept by [`SchemaCache`] (Go keeps 16 by default).
const CACHE_CAPACITY: usize = 8;

#[derive(Clone)]
struct CacheEntry {
    schema: Arc<InfoSchema>,
    /// Smallest timestamp at which the diff of `schema.version` was seen to exist. From then
    /// on, a version key equal to `schema.version` means exactly this schema.
    diff_seen_at: Option<u64>,
}

/// Statistics of [`SchemaCache`] lookups (for tests and metrics).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CacheStats {
    pub hits: u64,
    pub full_loads: u64,
    /// [`SchemaCache::check_at`] calls that confirmed the candidate schema.
    pub checks_passed: u64,
    /// [`SchemaCache::check_at`] calls that rejected it (the statement must re-plan).
    pub checks_failed: u64,
    /// Version-key reads issued by [`SchemaCache::check_at`] (several checks share one).
    pub version_reads: u64,
}

/// Result of [`SchemaCache::check_at`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SchemaCheck {
    /// The candidate is exactly the schema visible at `start_ts`.
    Valid,
    /// It may not be. `raw` is the version key at `start_ts` if it was read at exactly
    /// `start_ts` (to be passed to [`SchemaCache::info_schema_with_raw`]).
    Stale { raw: Option<i64> },
}

/// The acceptance rule of [`SchemaCache::check_at`]: a candidate of version `candidate` is the
/// schema visible at `start_ts` if the version key read at some `read_ts >= start_ts` is
/// `raw == candidate` and the cache entry of `raw` proves that the key already was `raw`, with
/// its diff visible, at `diff_seen_at <= start_ts`. The version key only ever increases with
/// commit order (each DDL increments it in a transaction), so it is `raw` at every timestamp
/// in `[diff_seen_at, read_ts]`, in particular at `start_ts`, and the effective version there
/// is `raw`, not `raw - 1`. With `read_ts == start_ts` this is exactly the condition under
/// which [`SchemaCache::info_schema_at`] returns the cached entry after a single get.
fn check_accepts(entry: Option<&CacheEntry>, candidate: i64, raw: i64, start_ts: u64) -> bool {
    raw == candidate
        && entry.is_some_and(|e| {
            e.schema.version() == raw && e.diff_seen_at.is_some_and(|t| t <= start_ts)
        })
}

/// Versioned cache of [`InfoSchema`]s, consulted once per statement with its `start_ts`.
///
/// See `docs/adr/0003-schema-loading.md` for why this keeps the read-only node consistent.
pub struct SchemaCache {
    kv: KvClient,
    state: Mutex<CacheState>,
    /// Newest `start_ts` passed to [`SchemaCache::check_at`] (a TSO PD has issued).
    max_ts: AtomicU64,
    probes: Mutex<Probes>,
}

/// A version-key read shared by concurrent checks.
type Probe = Shared<BoxFuture<'static, std::result::Result<i64, Arc<crate::Error>>>>;

/// Version-key reads of [`SchemaCache::check_at`]: the one in flight with the newest read
/// timestamp, and the newest completed one.
#[derive(Default)]
struct Probes {
    inflight: Option<(u64, Probe)>,
    done: Option<(u64, i64)>,
}

#[derive(Default)]
struct CacheState {
    entries: BTreeMap<i64, CacheEntry>,
    stats: CacheStats,
}

impl SchemaCache {
    pub fn new(kv: KvClient) -> SchemaCache {
        SchemaCache {
            kv,
            state: Mutex::default(),
            max_ts: AtomicU64::new(0),
            probes: Mutex::default(),
        }
    }

    /// The schema to use for a statement reading at `start_ts`: the one whose version is
    /// fully visible at `start_ts`. Costs one point get when the cache is warm, two when the
    /// version key alone is not conclusive, and a full reload when the version is unknown.
    pub async fn info_schema_at(&self, start_ts: u64) -> Result<Arc<InfoSchema>> {
        let raw = self.raw_version_at(start_ts).await?;
        self.info_schema_with_raw(start_ts, raw).await
    }

    /// The version key `m SchemaVersionKey` at `start_ts` (one point get).
    async fn raw_version_at(&self, start_ts: u64) -> Result<i64> {
        let mut snapshot = self.kv.snapshot_with_options(
            start_ts,
            ReadOptions::internal_meta(Some(Duration::from_secs(1))),
        );
        MetaReader::new(&mut snapshot).schema_version().await
    }

    /// A schema to plan a statement with before the schema visible at its `start_ts` is
    /// known: the newest cached one. The statement may only use results obtained with it after
    /// [`SchemaCache::check_at`] returned [`SchemaCheck::Valid`] for its `start_ts` (see
    /// ADR 0003, "Optimistic schema check").
    pub fn candidate(&self) -> Option<Arc<InfoSchema>> {
        self.latest()
    }

    /// Check that `candidate` is the schema visible at `start_ts`, by reading the version key
    /// at some timestamp `>= start_ts` and applying [`check_accepts`]. Meant to run
    /// concurrently with the statement's data read at `start_ts`.
    ///
    /// Concurrent checks share reads: a check uses the newest completed read if its timestamp
    /// is `>= start_ts`, else joins the in-flight read if that one's is, else starts a read at
    /// the newest `start_ts` seen so far (a timestamp PD has issued, so the read is a normal
    /// snapshot read), which later checks with smaller `start_ts` can join.
    pub async fn check_at(&self, candidate: &InfoSchema, start_ts: u64) -> Result<SchemaCheck> {
        self.max_ts.fetch_max(start_ts, Ordering::Relaxed);
        let (read_ts, probe) = {
            let mut probes = self.probes.lock();
            match (&probes.done, &probes.inflight) {
                (Some((t, raw)), _) if *t >= start_ts => {
                    let (t, raw) = (*t, *raw);
                    drop(probes);
                    return Ok(self.decide(candidate, start_ts, t, raw));
                }
                (_, Some((t, probe))) if *t >= start_ts => (*t, probe.clone()),
                _ => {
                    let read_ts = self.max_ts.load(Ordering::Relaxed).max(start_ts);
                    let kv = self.kv.clone();
                    let probe = async move {
                        let mut snapshot = kv.snapshot_with_options(
                            read_ts,
                            ReadOptions::internal_meta(Some(Duration::from_secs(1))),
                        );
                        MetaReader::new(&mut snapshot)
                            .schema_version()
                            .await
                            .map_err(Arc::new)
                    }
                    .boxed()
                    .shared();
                    probes.inflight = Some((read_ts, probe.clone()));
                    self.state.lock().stats.version_reads += 1;
                    (read_ts, probe)
                }
            }
        };
        let result = probe.await;
        {
            let mut probes = self.probes.lock();
            // Clear the in-flight read on failure too, so later checks retry instead of
            // joining a failed read.
            if probes.inflight.as_ref().is_some_and(|(t, _)| *t == read_ts) {
                probes.inflight = None;
            }
            if let Ok(raw) = result
                && probes.done.is_none_or(|(t, _)| t < read_ts)
            {
                probes.done = Some((read_ts, raw));
            }
        }
        let raw = result.map_err(crate::Error::Shared)?;
        Ok(self.decide(candidate, start_ts, read_ts, raw))
    }

    /// Apply [`check_accepts`] to a version key `raw` read at `read_ts >= start_ts`.
    fn decide(&self, candidate: &InfoSchema, start_ts: u64, read_ts: u64, raw: i64) -> SchemaCheck {
        debug_assert!(read_ts >= start_ts);
        let mut state = self.state.lock();
        if check_accepts(state.entries.get(&raw), candidate.version(), raw, start_ts) {
            state.stats.checks_passed += 1;
            SchemaCheck::Valid
        } else {
            state.stats.checks_failed += 1;
            SchemaCheck::Stale {
                raw: (read_ts == start_ts).then_some(raw),
            }
        }
    }

    /// [`SchemaCache::info_schema_at`] when the version key at `start_ts` is already known to
    /// be `raw` (saves its get).
    pub async fn info_schema_with_raw(&self, start_ts: u64, raw: i64) -> Result<Arc<InfoSchema>> {
        if let Some(hit) = self.lookup(raw, |e| e.diff_seen_at.is_some_and(|t| t <= start_ts)) {
            return Ok(hit);
        }
        let mut probe_snapshot = self.kv.snapshot_with_options(
            start_ts,
            ReadOptions::internal_meta(Some(Duration::from_secs(1))),
        );
        let effective = MetaReader::new(&mut probe_snapshot)
            .effective_version(raw)
            .await?;
        let diff_seen = (effective == raw).then_some(start_ts);
        if let Some(hit) = self.lookup(effective, |_| true) {
            self.note_diff_seen(effective, diff_seen);
            return Ok(hit);
        }
        let mut full_snapshot = self.kv.snapshot_with_options(
            start_ts,
            ReadOptions::internal_meta(Some(Duration::from_secs(5))),
        );
        let schema = Arc::new(InfoSchema::load(&mut full_snapshot).await?);
        // The load read the same snapshot, so it sees the same version.
        debug_assert_eq!(schema.version(), effective);
        self.insert(schema.clone(), diff_seen);
        Ok(schema)
    }

    /// The newest cached schema, if any.
    pub fn latest(&self) -> Option<Arc<InfoSchema>> {
        let state = self.state.lock();
        state.entries.values().next_back().map(|e| e.schema.clone())
    }

    pub fn stats(&self) -> CacheStats {
        self.state.lock().stats
    }

    fn lookup(&self, version: i64, ok: impl Fn(&CacheEntry) -> bool) -> Option<Arc<InfoSchema>> {
        let mut state = self.state.lock();
        let entry = state.entries.get(&version).filter(|e| ok(e))?;
        let schema = entry.schema.clone();
        state.stats.hits += 1;
        Some(schema)
    }

    fn note_diff_seen(&self, version: i64, seen_at: Option<u64>) {
        let Some(ts) = seen_at else { return };
        let mut state = self.state.lock();
        if let Some(e) = state.entries.get_mut(&version) {
            e.diff_seen_at = Some(e.diff_seen_at.map_or(ts, |t| t.min(ts)));
        }
    }

    fn insert(&self, schema: Arc<InfoSchema>, diff_seen_at: Option<u64>) {
        let mut state = self.state.lock();
        state.stats.full_loads += 1;
        let version = schema.version();
        state.entries.entry(version).or_insert(CacheEntry {
            schema,
            diff_seen_at,
        });
        while state.entries.len() > CACHE_CAPACITY {
            state.entries.pop_first();
        }
        drop(state);
        self.note_diff_seen(version, diff_seen_at);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::CIStr;

    fn name(s: &str) -> CIStr {
        CIStr {
            o: s.to_owned(),
            l: s.to_lowercase(),
        }
    }

    fn db(id: i64, n: &str, state: SchemaState) -> DbInfo {
        DbInfo {
            id,
            name: name(n),
            state,
            ..DbInfo::default()
        }
    }

    fn table(id: i64, n: &str, state: SchemaState) -> TableInfo {
        TableInfo {
            id,
            name: name(n),
            state,
            ..TableInfo::default()
        }
    }

    fn entry(version: i64, diff_seen_at: Option<u64>) -> CacheEntry {
        CacheEntry {
            schema: Arc::new(InfoSchema::new(version, vec![])),
            diff_seen_at,
        }
    }

    /// The cache is shared by every connection, and a connection's panic is recovered (the
    /// client gets an error, the server keeps serving). A panic while the cache lock is held
    /// must therefore leave the lock usable for the other connections: no lock poisoning.
    #[test]
    fn schema_cache_lock_survives_a_panic_while_held() {
        let state: Arc<Mutex<CacheState>> = Arc::default();
        let held = Arc::clone(&state);
        let panicked = std::thread::spawn(move || {
            let mut s = held.lock();
            s.entries.insert(1, entry(1, None));
            panic!("connection panics while holding the schema cache lock");
        })
        .join();
        assert!(panicked.is_err());

        let other = Arc::clone(&state);
        std::thread::spawn(move || {
            let mut s = other.lock();
            assert!(s.entries.contains_key(&1));
            s.entries.insert(2, entry(2, None));
            s.stats.hits += 1;
        })
        .join()
        .expect("another connection can still use the schema cache");
        assert_eq!(state.lock().entries.len(), 2);
    }

    #[test]
    fn check_accepts_only_a_proven_cache_hit() {
        let seen = entry(10, Some(100));
        // Same version, diff seen before (or at) start_ts: the cached schema is the visible one
        // (whether `raw` was read at start_ts or later: the key is `raw` throughout).
        assert!(check_accepts(Some(&seen), 10, 10, 100));
        assert!(check_accepts(Some(&seen), 10, 10, 150));
        // The diff was only seen later than start_ts: at start_ts the effective version may
        // still be 9.
        assert!(!check_accepts(Some(&seen), 10, 10, 99));
        // Diff never seen (entry loaded as `raw - 1` effective): not provable from the cache.
        assert!(!check_accepts(Some(&entry(10, None)), 10, 10, 150));
        // A DDL committed between the candidate's load and start_ts.
        assert!(!check_accepts(Some(&entry(11, Some(100))), 10, 11, 150));
        // start_ts older than the candidate (a concurrent statement loaded a newer version).
        assert!(!check_accepts(Some(&seen), 11, 10, 150));
        // Version key not in the cache at all.
        assert!(!check_accepts(None, 10, 10, 150));
    }

    #[test]
    fn lookups_are_case_insensitive_and_public_only() {
        let is = InfoSchema::new(
            7,
            vec![
                (
                    db(1, "SbTest", SchemaState::Public),
                    vec![
                        table(10, "SBTest1", SchemaState::Public),
                        table(11, "creating", SchemaState::WriteOnly),
                    ],
                ),
                (db(2, "dropping", SchemaState::DeleteOnly), vec![]),
            ],
        );
        assert_eq!(is.version(), 7);
        assert_eq!(is.schema_by_name("SBTEST").unwrap().id, 1);
        assert_eq!(is.table_by_name("sbtest", "sbtest1").unwrap().id, 10);
        assert_eq!(
            is.table_by_name("SBTEST", "SbTeSt1").unwrap().name.o,
            "SBTest1"
        );
        assert!(is.table_by_name("sbtest", "creating").is_none());
        assert!(is.table_by_id(11).is_none());
        assert_eq!(is.table_by_id(10).unwrap().name.l, "sbtest1");
        assert!(is.schema_by_name("dropping").is_none());
        assert_eq!(is.tables("sbtest").len(), 1);
        assert!(is.tables("nope").is_empty());
        assert_eq!(is.schemas().count(), 1);
    }

    #[tokio::test]
    async fn load_single_db_only_reads_target_db_and_skips_user_tables() {
        struct RecordingReader {
            version: i64,
            dbs: Vec<DbInfo>,
            tables: HashMap<i64, Vec<TableInfo>>,
            listed_db_ids: Vec<i64>,
        }

        impl SingleDbMetaReader for RecordingReader {
            async fn schema_version_with_non_empty_diff(&mut self) -> Result<i64> {
                Ok(self.version)
            }
            async fn list_databases(&mut self) -> Result<Vec<DbInfo>> {
                Ok(self.dbs.clone())
            }
            async fn list_tables(&mut self, db_id: i64) -> Result<Vec<TableInfo>> {
                self.listed_db_ids.push(db_id);
                Ok(self.tables.get(&db_id).cloned().unwrap_or_default())
            }
        }

        let mut dbs = vec![
            db(1, "mysql", SchemaState::Public),
            db(2, "dropping_mysql", SchemaState::DeleteOnly),
        ];
        let mut tables = HashMap::new();
        tables.insert(
            1,
            vec![
                table(10, "tidb", SchemaState::Public),
                table(11, "global_variables", SchemaState::Public),
            ],
        );
        // Simulate 100 user databases (e.g. a 700k-table catalog).
        for i in 0..100i64 {
            let db_id = 100 + i;
            dbs.push(db(db_id, &format!("e2e_db_{i:04}"), SchemaState::Public));
            tables.insert(
                db_id,
                vec![table(10_000 + i, &format!("t_{i}"), SchemaState::Public)],
            );
        }

        // Case-insensitive load of "MYSQL" must call list_tables ONLY for db_id=1.
        let mut reader = RecordingReader {
            version: 42,
            dbs: dbs.clone(),
            tables: tables.clone(),
            listed_db_ids: Vec::new(),
        };
        let is = InfoSchema::load_single_db_with(&mut reader, "MYSQL")
            .await
            .unwrap();
        assert_eq!(
            reader.listed_db_ids,
            vec![1],
            "load_single_db must never call list_tables for any user database"
        );
        assert_eq!(is.version(), 42);
        assert_eq!(is.schemas().count(), 1);
        assert_eq!(is.table_by_name("mysql", "tidb").unwrap().id, 10);
        assert!(is.schema_by_name("e2e_db_0000").is_none());
        assert!(is.table_by_name("e2e_db_0000", "t_0").is_none());

        // Non-public or absent database must perform ZERO list_tables calls.
        let mut reader_missing = RecordingReader {
            version: 42,
            dbs,
            tables,
            listed_db_ids: Vec::new(),
        };
        let empty = InfoSchema::load_single_db_with(&mut reader_missing, "dropping_mysql")
            .await
            .unwrap();
        assert!(reader_missing.listed_db_ids.is_empty());
        assert_eq!(empty.schemas().count(), 0);
    }
}
