//! Control-plane metadata & system-table isolation tests:
//! - `PriorityHigh`, internal `RequestSource`, and tiered `TiKVClientReadTimeout` (`1s` Probe vs
//!   `5s` FullLoad) across `Domain` schema reload, `get_snapshot_meta`, `init_mdl_variable_at`,
//!   `probe_mdl_schema_only`, `refresh_mdl_check_table_info`, and `MinJobIDRefresher`, leaving
//!   normal data-plane snapshots untouched;
//! - Bounded fast jittered retries (`retry_budgeted`) recovering from transient KV timeouts on
//!   version probes, incremental diffs, and MDL checks inside `schema_lease` while skipping retries
//!   on incompatible metadata (`L2–L4`).
#![expect(
    clippy::disallowed_methods,
    reason = "test code: blocking waits on the test thread are fine"
)]

#[allow(dead_code)]
mod common;

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use common::{create_diff, has_table, state, table};
use parking_lot::{Mutex, RwLock};
use tidb_base::Error;
use tidb_base::incompatible_metadata::unknown_schema_diff_err;
use tidb_base::mysql::{PriKeyFlag, TypeLonglong, TypeString};
use tidb_domain::{
    DomainInitConfig, MetaReadPolicy, UpgradeGuard, get_min_job_id, new_domain_with_lease_and_guard,
};
use tidb_infoschema::meta;
use tidb_infoschema::structure::new_structure;
use tidb_kv::Context;
use tidb_kv::error::ErrNotExist;
use tidb_kv::key::{Handle, IntHandle, Key};
use tidb_kv::kv::{
    BatchGetOption, BatchGetter, Client, GetOption, Getter, Iterator as KvIterator, KvFuture,
    OptionValue, PriorityHigh, Retriever, Snapshot, Storage, Transaction, TxnOption, ValueEntry,
    new_value_entry,
};
use tidb_kv::option::{Priority, RequestSourceInternal, RequestSourceType, TiKVClientReadTimeout};
use tidb_kv::version::{Version, new_version};
use tidb_model::{ColumnInfo, DBInfo, SchemaDiff, StatePublic, TableInfo};
use tidb_parser::model::CIStr;
use tidb_parser::types::FieldType;
use tidb_tablecodec::rowcodec::Encoder;
use tidb_tablecodec::tablecodec as tc;
use tidb_types::datum::Datum;

type Pairs = BTreeMap<Vec<u8>, Vec<u8>>;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct CapturedOptions {
    priority: Option<isize>,
    request_source_internal: Option<bool>,
    request_source_type: Option<String>,
    timeout_ms: Option<u64>,
}

#[derive(Clone, Debug)]
struct RecordedSnapCall {
    op: &'static str,
    opts: CapturedOptions,
}

#[derive(Clone, Debug)]
struct TransientFailureRule {
    remaining_gets: usize,
    remaining_iters: usize,
    key_substring: &'static str,
}

#[derive(Default)]
struct RecordingState {
    states: RwLock<Vec<(u64, Pairs)>>,
    calls: Mutex<Vec<RecordedSnapCall>>,
    fail_on: Mutex<Option<TransientFailureRule>>,
}

struct RecordingStore {
    state: Arc<RecordingState>,
}

impl RecordingStore {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            state: Arc::new(RecordingState::default()),
        })
    }

    fn push_pairs(&self, ts: u64, pairs: Pairs) {
        self.state.states.write().push((ts, pairs));
    }

    fn take_calls(&self) -> Vec<RecordedSnapCall> {
        std::mem::take(&mut *self.state.calls.lock())
    }
}

struct RecordingSnap {
    pairs: Pairs,
    state: Arc<RecordingState>,
    opts: Mutex<CapturedOptions>,
}

struct BufIt {
    pairs: Vec<(Vec<u8>, Vec<u8>)>,
    idx: usize,
    key: Key,
}

impl KvIterator for BufIt {
    fn valid(&self) -> bool {
        self.idx < self.pairs.len()
    }
    fn key(&self) -> &Key {
        &self.key
    }
    fn value(&self) -> &[u8] {
        self.pairs.get(self.idx).map_or(&[], |p| p.1.as_slice())
    }
    fn next(&mut self) -> KvFuture<'_, ()> {
        self.idx += 1;
        self.key = Key(self
            .pairs
            .get(self.idx)
            .map(|p| p.0.clone())
            .unwrap_or_default());
        Box::pin(async { Ok(()) })
    }
    fn close(&mut self) {}
}

impl Getter for RecordingSnap {
    fn get<'a>(
        &'a self,
        _: &'a Context,
        k: &'a Key,
        _: &'a [GetOption],
    ) -> KvFuture<'a, ValueEntry> {
        let opts = self.opts.lock().clone();
        self.state
            .calls
            .lock()
            .push(RecordedSnapCall { op: "get", opts });
        {
            let mut guard = self.state.fail_on.lock();
            if let Some(rule) = guard.as_mut()
                && rule.remaining_gets > 0
                && (rule.key_substring.is_empty()
                    || k.0
                        .windows(rule.key_substring.len())
                        .any(|w| w == rule.key_substring.as_bytes()))
            {
                rule.remaining_gets -= 1;
                return Box::pin(async {
                    Err(tidb_base::errors::new("KV read timed out after 1000ms"))
                });
            }
        }
        let res = match self.pairs.get(&k.0) {
            Some(v) => Ok(new_value_entry(v.clone(), 0)),
            None => Err(ErrNotExist.clone()),
        };
        Box::pin(async move { res })
    }
}

impl BatchGetter for RecordingSnap {
    fn batch_get<'a>(
        &'a self,
        _: &'a Context,
        keys: &'a [Key],
        _: &'a [BatchGetOption],
    ) -> KvFuture<'a, HashMap<Vec<u8>, ValueEntry>> {
        let opts = self.opts.lock().clone();
        self.state.calls.lock().push(RecordedSnapCall {
            op: "batch_get",
            opts,
        });
        let mut out = HashMap::new();
        for k in keys {
            if let Some(v) = self.pairs.get(&k.0) {
                out.insert(k.0.clone(), new_value_entry(v.clone(), 0));
            }
        }
        Box::pin(async move { Ok(out) })
    }
}

impl Retriever for RecordingSnap {
    fn iter<'a: 'f, 'f>(
        &'a self,
        k: &'f Key,
        upper: &'f Key,
    ) -> KvFuture<'f, Box<dyn KvIterator + 'a>> {
        let opts = self.opts.lock().clone();
        self.state
            .calls
            .lock()
            .push(RecordedSnapCall { op: "iter", opts });
        {
            let mut guard = self.state.fail_on.lock();
            if let Some(rule) = guard.as_mut()
                && rule.remaining_iters > 0
                && (rule.key_substring.is_empty()
                    || k.0
                        .windows(rule.key_substring.len())
                        .any(|w| w == rule.key_substring.as_bytes()))
            {
                rule.remaining_iters -= 1;
                return Box::pin(async {
                    Err(tidb_base::errors::new("KV read timed out after 1000ms"))
                });
            }
        }
        let pairs: Vec<_> = self
            .pairs
            .range(k.0.clone()..)
            .take_while(|(key, _)| upper.0.is_empty() || key.as_slice() < upper.0.as_slice())
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        let key = Key(pairs.first().map(|p| p.0.clone()).unwrap_or_default());
        Box::pin(
            async move { Ok(Box::new(BufIt { pairs, idx: 0, key }) as Box<dyn KvIterator + 'a>) },
        )
    }

    fn iter_reverse<'a: 'f, 'f>(
        &'a self,
        _: &'f Key,
        _: &'f Key,
    ) -> KvFuture<'f, Box<dyn KvIterator + 'a>> {
        unimplemented!()
    }
}

impl Snapshot for RecordingSnap {
    fn set_option(&self, opt: isize, val: OptionValue) {
        let mut g = self.opts.lock();
        if opt == Priority {
            if let Some(&p) = val.downcast_ref::<isize>() {
                g.priority = Some(p);
            }
        } else if opt == RequestSourceInternal {
            if let Some(&v) = val.downcast_ref::<bool>() {
                g.request_source_internal = Some(v);
            }
        } else if opt == RequestSourceType {
            if let Some(s) = val.downcast_ref::<String>() {
                g.request_source_type = Some(s.clone());
            } else if let Some(&s) = val.downcast_ref::<&'static str>() {
                g.request_source_type = Some(s.to_owned());
            }
        } else if opt == TiKVClientReadTimeout
            && let Some(&ms) = val.downcast_ref::<u64>()
        {
            g.timeout_ms = Some(ms);
        }
    }
}

impl Storage for RecordingStore {
    fn begin<'a>(&'a self, _: &'a [TxnOption]) -> KvFuture<'a, Box<dyn Transaction>> {
        unimplemented!()
    }
    fn get_snapshot(&self, ver: Version) -> Arc<dyn Snapshot> {
        let mut pairs = Pairs::new();
        for (ts, p) in self.state.states.read().iter() {
            if *ts <= ver.ver {
                pairs = p.clone();
            }
        }
        Arc::new(RecordingSnap {
            pairs,
            state: Arc::clone(&self.state),
            opts: Mutex::new(CapturedOptions::default()),
        })
    }
    fn get_client(&self) -> Arc<dyn Client> {
        unimplemented!()
    }
    fn close(&self) -> Result<(), Error> {
        Ok(())
    }
    fn uuid(&self) -> String {
        String::new()
    }
    fn current_version<'a>(&'a self, _: &'a str) -> KvFuture<'a, Version> {
        let ts = self.state.states.read().last().map_or(0, |s| s.0);
        Box::pin(async move { Ok(new_version(ts)) })
    }
    fn name(&self) -> String {
        String::new()
    }
    fn describe(&self) -> String {
        String::new()
    }
    fn get_min_safe_ts(&self, _: &str) -> u64 {
        0
    }
}

fn snap_to_pairs(snap: &common::MemSnap) -> Pairs {
    futures::executor::block_on(async {
        let mut pairs = Pairs::new();
        let mut it = snap.iter(&Key(vec![]), &Key(vec![])).await.unwrap();
        while it.valid() {
            pairs.insert(it.key().0.clone(), it.value().to_vec());
            it.next().await.unwrap();
        }
        pairs
    })
}

fn fast_policy() -> MetaReadPolicy {
    MetaReadPolicy {
        probe_timeout: Duration::from_secs(1),
        full_load_timeout: Duration::from_secs(5),
        retry_backoffs: vec![
            Duration::from_millis(2),
            Duration::from_millis(5),
            Duration::from_millis(10),
        ],
        jitter_percent: 20,
        max_retry_budget: None,
    }
}

fn int_pk_col(id: i64, offset: isize, name: &str) -> Arc<ColumnInfo> {
    let mut ft = FieldType::new(TypeLonglong);
    ft.add_flag(PriKeyFlag);
    Arc::new(ColumnInfo {
        id,
        name: CIStr::new(name),
        offset,
        field_type: ft,
        state: StatePublic,
        ..Default::default()
    })
}

fn str_col(id: i64, offset: isize, name: &str) -> Arc<ColumnInfo> {
    Arc::new(ColumnInfo {
        id,
        name: CIStr::new(name),
        offset,
        field_type: FieldType::new(TypeString),
        state: StatePublic,
        ..Default::default()
    })
}

fn build_mysql_mdl_pairs(version: i64, mdl_enabled: bool) -> Pairs {
    let dummy = RecordingStore::new();
    let s = new_structure(dummy.get_snapshot(new_version(1)), b"m");
    let mut pairs = Pairs::new();
    let mysql_db = DBInfo {
        id: 1,
        name: CIStr::new("mysql"),
        charset: "utf8mb4".into(),
        collate: "utf8mb4_bin".into(),
        state: StatePublic,
        ..Default::default()
    };
    pairs.insert(
        s.encode_hash_data_key(b"DBs", &meta::db_key_of(1)),
        mysql_db.marshal_json().unwrap().into_bytes(),
    );
    let mdl_tbl = TableInfo {
        id: 52,
        name: CIStr::new("tidb_mdl_info"),
        columns: Some(vec![
            int_pk_col(1, 0, "job_id"),
            int_pk_col(2, 1, "version"),
            str_col(3, 2, "table_ids"),
        ]),
        pk_is_handle: true,
        state: StatePublic,
        version: 5,
        max_column_id: 3,
        ..Default::default()
    };
    let ddl_tbl = TableInfo {
        id: 51,
        name: CIStr::new("tidb_ddl_job"),
        columns: Some(vec![int_pk_col(1, 0, "job_id")]),
        pk_is_handle: true,
        state: StatePublic,
        version: 5,
        max_column_id: 1,
        ..Default::default()
    };
    pairs.insert(
        s.encode_hash_data_key(&meta::db_key_of(1), &meta::table_key_of(51)),
        ddl_tbl.marshal_json().unwrap().into_bytes(),
    );
    pairs.insert(
        s.encode_hash_data_key(&meta::db_key_of(1), &meta::table_key_of(52)),
        mdl_tbl.marshal_json().unwrap().into_bytes(),
    );
    pairs.insert(
        s.encode_string_data_key(b"SchemaVersionKey"),
        version.to_string().into_bytes(),
    );
    let diff = create_diff(version, 52);
    pairs.insert(
        s.encode_string_data_key(format!("Diff:{version}").as_bytes()),
        diff.marshal_json().unwrap().into_bytes(),
    );
    pairs.insert(
        s.encode_string_data_key(b"metadataLock"),
        if mdl_enabled {
            b"1".to_vec()
        } else {
            b"0".to_vec()
        },
    );

    let mut d_ver = Datum::default();
    d_ver.set_int64(version);
    let mut d_tbls = Datum::default();
    d_tbls.set_string(b"52".to_vec(), "utf8mb4_bin".to_owned());
    let mut enc = Encoder::default();
    enc.enable = true;
    let row_val = tc::encode_row(None, &[d_ver, d_tbls], &[2, 3], None, Some(&mut enc)).unwrap();
    pairs.insert(
        tc::encode_row_key_with_handle(52, &Handle::Int(IntHandle(77))).0,
        row_val,
    );
    pairs
}

#[tokio::test]
async fn domain_tags_priority_internal_source_and_tiered_timeouts_only_on_control_reads() {
    let store = RecordingStore::new();
    let t1 = table(110, "sbtest1");
    let d1 = create_diff(1, 110);
    store.push_pairs(
        10,
        snap_to_pairs(&state(1, &[&t1], std::slice::from_ref(&d1))),
    );

    let domain = new_domain_with_lease_and_guard(
        Arc::clone(&store) as Arc<dyn Storage>,
        Duration::from_secs(15),
        Arc::new(UpgradeGuard::new()),
    );

    // Full initial load: probe reads use 1000ms, full-load schema/table scans use 5000ms.
    let res = domain.reload_at(10).await.unwrap();
    assert_eq!(res.is.schema_meta_version(), 1);
    assert!(has_table(&res.is, "sbtest1").await);

    let calls = store.take_calls();
    assert!(!calls.is_empty());
    assert!(calls.iter().all(|c| {
        c.opts.priority == Some(PriorityHigh)
            && c.opts.request_source_internal == Some(true)
            && c.opts.request_source_type.as_deref() == Some(tidb_kv::option::InternalTxnMeta)
    }));
    assert!(calls.iter().any(|c| c.opts.timeout_ms == Some(1000)));
    assert!(calls.iter().any(|c| c.opts.timeout_ms == Some(5000)));

    // Incremental diff load: only 1000ms probe/diff timeout, never 5000ms full load timeout.
    let t2 = table(111, "sbtest2");
    let d2 = create_diff(2, 111);
    store.push_pairs(20, snap_to_pairs(&state(2, &[&t1, &t2], &[d1, d2])));
    let res2 = domain.reload_at(20).await.unwrap();
    assert!(res2.changes.is_some());
    let diff_calls = store.take_calls();
    assert!(!diff_calls.is_empty());
    assert!(diff_calls.iter().all(|c| {
        c.opts.priority == Some(PriorityHigh)
            && c.opts.request_source_internal == Some(true)
            && c.opts.request_source_type.as_deref() == Some(tidb_kv::option::InternalTxnMeta)
            && c.opts.timeout_ms == Some(1000)
    }));

    // User-facing `get_snapshot_meta` matches Go (`domain.go:301` + `meta.NewReader`):
    // single-attempt 3000ms timeout with default (Normal / None) priority (no PriorityHigh).
    let m = domain.get_snapshot_meta(20);
    let _ = m.get_schema_version().await;
    let meta_calls = store.take_calls();
    assert_eq!(meta_calls.len(), 1);
    assert_eq!(meta_calls[0].opts.priority, None);
    assert_eq!(meta_calls[0].opts.request_source_internal, Some(true));
    assert_eq!(
        meta_calls[0].opts.request_source_type.as_deref(),
        Some(tidb_kv::option::InternalTxnMeta)
    );
    assert_eq!(meta_calls[0].opts.timeout_ms, Some(3000));

    // User-facing snapshot schema load (`is_snapshot = true`) also uses Go's single-attempt
    // 3000ms timeout without PriorityHigh or control-plane retry loops.
    let _ = domain.load_info_schema(20, true).await.unwrap();
    let snap_load_calls = store.take_calls();
    assert!(!snap_load_calls.is_empty());
    assert!(snap_load_calls.iter().all(|c| {
        c.opts.priority.is_none()
            && c.opts.request_source_internal == Some(true)
            && c.opts.timeout_ms == Some(3000)
    }));

    // Normal user data-plane snapshot gets none of the control-plane isolation options.
    let user_snap = store.get_snapshot(new_version(20));
    let _ = user_snap
        .get(&Context::background(), &Key(b"user_row".to_vec()), &[])
        .await;
    let user_calls = store.take_calls();
    assert_eq!(user_calls.len(), 1);
    assert_eq!(user_calls[0].opts, CapturedOptions::default());
}

#[tokio::test]
async fn domain_retries_transient_probe_and_diff_reads_and_skips_incompatible() {
    let store = RecordingStore::new();
    let t1 = table(110, "sbtest1");
    let d1 = create_diff(1, 110);
    store.push_pairs(
        10,
        snap_to_pairs(&state(1, &[&t1], std::slice::from_ref(&d1))),
    );

    let domain = new_domain_with_lease_and_guard(
        Arc::clone(&store) as Arc<dyn Storage>,
        Duration::from_secs(15),
        Arc::new(UpgradeGuard::new()),
    );
    domain.set_meta_read_policy(fast_policy());

    // Transient timeouts on initial SchemaVersion probe retry and succeed.
    *store.state.fail_on.lock() = Some(TransientFailureRule {
        remaining_gets: 2,
        remaining_iters: 0,
        key_substring: "SchemaVe",
    });
    let r1 = domain.reload_at(10).await.unwrap();
    assert_eq!(r1.is.schema_meta_version(), 1);
    assert_eq!(
        store.state.fail_on.lock().as_ref().unwrap().remaining_gets,
        0
    );

    // Transient timeouts on incremental Diff:2 retry with Probe timeout and still finish via diff path.
    let t2 = table(111, "sbtest2");
    let d2 = create_diff(2, 111);
    store.push_pairs(20, snap_to_pairs(&state(2, &[&t1, &t2], &[d1.clone(), d2])));
    *store.state.fail_on.lock() = Some(TransientFailureRule {
        remaining_gets: 2,
        remaining_iters: 0,
        key_substring: "Diff:",
    });
    let r2 = domain.reload_at(20).await.unwrap();
    assert_eq!(r2.is.schema_meta_version(), 2);
    assert!(r2.changes.is_some());
    assert_eq!(
        store.state.fail_on.lock().as_ref().unwrap().remaining_gets,
        0
    );

    // Unknown DDL diff must NOT burn diff retries: falls straight through to Strict Full Reload
    // (self-healing when all persisted tables are v5-compatible).
    let t3 = table(112, "sbtest3");
    let d3 = SchemaDiff {
        version: 3,
        type_: tidb_model::ActionType(250),
        schema_id: 2,
        table_id: 112,
        ..Default::default()
    };
    store.push_pairs(
        30,
        snap_to_pairs(&state(
            3,
            &[&t1, &t2, &t3],
            &[d1.clone(), create_diff(2, 111), d3.clone()],
        )),
    );
    let _ = store.take_calls();
    let r3 = domain.reload_at(30).await.unwrap();
    assert_eq!(r3.is.schema_meta_version(), 3);
    assert!(
        r3.changes.is_none(),
        "unknown diff falls back to strict full reload"
    );
    let heal_calls = store.take_calls();
    let heal_probe_gets = heal_calls
        .iter()
        .filter(|c| c.op == "get" && c.opts.timeout_ms == Some(1000))
        .count();
    assert!(
        heal_probe_gets <= 3,
        "unknown diff must not repeat diff retries, saw {heal_probe_gets} probe gets"
    );

    // When Strict Full Reload also encounters incompatible table metadata (v6), it refuses on L2
    // without repeating either diff retries or full-load retries.
    let mut t4 = table(113, "sbtest4");
    t4.version = 6;
    let d4 = SchemaDiff {
        version: 4,
        type_: tidb_model::ActionType(250),
        schema_id: 2,
        table_id: 113,
        ..Default::default()
    };
    store.push_pairs(
        40,
        snap_to_pairs(&state(
            4,
            &[&t1, &t2, &t3, &t4],
            &[d1, create_diff(2, 111), d3, d4],
        )),
    );
    let _ = store.take_calls();
    let err = match domain.reload_at(40).await {
        Ok(_) => panic!("expected L2 refusal error"),
        Err(e) => e,
    };
    assert!(tidb_base::incompatible_metadata::is_incompatible_metadata(
        &err
    ));
    let l2_calls = store.take_calls();
    let full_scan_iters = l2_calls
        .iter()
        .filter(|c| c.op == "iter" && c.opts.timeout_ms == Some(5000))
        .count();
    assert!(
        full_scan_iters <= 2,
        "L2 refusal must not retry full scans, saw {full_scan_iters} full iters"
    );

    // When backoff exceeds half the schema_lease budget, retries stop cleanly without exceeding budget.
    let tiny_lease_domain = new_domain_with_lease_and_guard(
        Arc::clone(&store) as Arc<dyn Storage>,
        Duration::from_millis(20),
        Arc::new(UpgradeGuard::new()),
    );
    tiny_lease_domain.set_meta_read_policy(MetaReadPolicy {
        probe_timeout: Duration::from_secs(1),
        full_load_timeout: Duration::from_secs(5),
        retry_backoffs: vec![Duration::from_millis(50), Duration::from_millis(100)],
        jitter_percent: 0,
        max_retry_budget: None,
    });
    *store.state.fail_on.lock() = Some(TransientFailureRule {
        remaining_gets: 5,
        remaining_iters: 0,
        key_substring: "SchemaVe",
    });
    let _ = store.take_calls();
    let err = match tiny_lease_domain.reload_at(10).await {
        Ok(_) => panic!("expected transient timeout error"),
        Err(e) => e,
    };
    assert!(err.to_string().contains("timed out"));
    assert_eq!(
        store.state.fail_on.lock().as_ref().unwrap().remaining_gets,
        4,
        "must stop after 1 probe attempt when delay exceeds schema_lease/2"
    );

    // Suppress unused helper warning cleanly by exercising unknown_schema_diff_err error classifier.
    assert!(!MetaReadPolicy::is_retryable_meta_error(
        &unknown_schema_diff_err(250)
    ));
}

#[tokio::test]
async fn mdl_reads_and_init_mdl_variable_apply_priority_internal_source_and_retry() {
    let _guard = tidb_sessionctx::variable::tidb_vars::EnableMDL.load(Ordering::SeqCst);
    let store = RecordingStore::new();
    store.push_pairs(10, build_mysql_mdl_pairs(1, true));

    let domain = Arc::new(new_domain_with_lease_and_guard(
        Arc::clone(&store) as Arc<dyn Storage>,
        Duration::from_secs(15),
        Arc::new(UpgradeGuard::new()),
    ));
    domain.set_meta_read_policy(fast_policy());

    // Simulate transient KV failures during init's metadataLock read + schema load.
    *store.state.fail_on.lock() = Some(TransientFailureRule {
        remaining_gets: 1,
        remaining_iters: 0,
        key_substring: "metadata",
    });
    domain.init(DomainInitConfig::default()).await.unwrap();
    assert_eq!(
        store.state.fail_on.lock().as_ref().unwrap().remaining_gets,
        0
    );
    let init_calls = store.take_calls();
    assert!(init_calls.iter().all(|c| {
        c.opts.priority == Some(PriorityHigh)
            && c.opts.request_source_internal == Some(true)
            && c.opts.request_source_type.as_deref() == Some(tidb_kv::option::InternalTxnMeta)
    }));

    // Refreshing `mysql.tidb_mdl_info` uses Probe tier (1000ms) + PriorityHigh + InternalTxnMeta
    // as a single attempt (matching Go `domain.go:1039-1042` so a failing MDL read never stalls
    // `load_schema_in_loop`; the next loop tick performs the retry).
    *store.state.fail_on.lock() = Some(TransientFailureRule {
        remaining_gets: 0,
        remaining_iters: 1,
        key_substring: "",
    });
    domain.refresh_mdl_check_table_info().await;
    assert_eq!(
        store.state.fail_on.lock().as_ref().unwrap().remaining_iters,
        0
    );
    assert!(
        domain.mdl_check_table_info().jobs_ver_map.is_empty(),
        "single-attempt MDL refresh logs and returns without inline retry stall"
    );
    // Next loop tick succeeds cleanly with Probe tier + PriorityHigh + InternalTxnMeta.
    domain.refresh_mdl_check_table_info().await;
    let info = domain.mdl_check_table_info();
    assert_eq!(info.jobs_ver_map.get(&77).copied(), Some(1));
    let mdl_calls = store.take_calls();
    assert!(!mdl_calls.is_empty());
    assert!(mdl_calls.iter().all(|c| {
        c.opts.priority == Some(PriorityHigh)
            && c.opts.request_source_internal == Some(true)
            && c.opts.request_source_type.as_deref() == Some(tidb_kv::option::InternalTxnMeta)
            && c.opts.timeout_ms == Some(1000)
    }));

    // `get_min_job_id` also uses Probe timeout (1000ms) + PriorityHigh + InternalTxnMeta.
    let min_job = get_min_job_id(store.as_ref(), domain.info_cache(), 0)
        .await
        .unwrap();
    assert_eq!(min_job, 0);
    let min_calls = store.take_calls();
    assert!(!min_calls.is_empty());
    assert!(min_calls.iter().all(|c| {
        c.opts.priority == Some(PriorityHigh)
            && c.opts.request_source_internal == Some(true)
            && c.opts.request_source_type.as_deref() == Some(tidb_kv::option::InternalTxnMeta)
            && c.opts.timeout_ms == Some(1000)
    }));
    tidb_sessionctx::variable::tidb_vars::EnableMDL.store(_guard, Ordering::SeqCst);
}
