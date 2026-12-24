//! Tests for `Domain::get_timestamp_for_schema_version_with_non_empty_diff` (`D07.1 Part 2b`):
//!
//! 1. A pure in-memory store with no `MvccStorage` returns Go's exact `"cannot get store from
//!    domain"` error, logs `"failed to get schema version"`, and falls back to `schema_ts = 0`.
//! 2. A store implementing `MvccStorage` retrieves the real `CommitTs > 0` with zero WARN logs
//!    and caches `(InfoSchema, schema_ts)` in `InfoCache` for snapshot lookups.
//! 3. An `MvccStorage` response with empty `writes` logs Go's exact `"There is no Write MVCC info
//!    for the schema version"` warning and falls back to `schema_ts = 0`.
//!
//! Dedicated integration test binary: installs the global `tidb-log` `MemorySink` at `WARN` level.

mod common;

use std::collections::HashMap;
use std::sync::Arc;

use common::{MvccStore, create_diff, has_table, state, table};
use parking_lot::RwLock;
use tidb_base::Error;
use tidb_base::config::LogConfig;
use tidb_domain::new_domain;
use tidb_kv::kv::{
    Client, KvFuture, MvccInfo, MvccStorage, MvccWrite, MvccWriteType, Snapshot, Storage,
    Transaction, TxnOption,
};
use tidb_kv::version::Version;
use tidb_log::sink::MemorySink;

/// Wrapper around [`MvccStore`] that implements [`MvccStorage`] with configurable per-key
/// [`MvccInfo`] responses.
struct StoreWithMvcc {
    inner: MvccStore,
    mvcc: RwLock<HashMap<Vec<u8>, MvccInfo>>,
    seen_calls: RwLock<Vec<(Vec<u8>, u64)>>,
}

impl StoreWithMvcc {
    fn new() -> Self {
        Self {
            inner: MvccStore::default(),
            mvcc: RwLock::new(HashMap::new()),
            seen_calls: RwLock::new(Vec::new()),
        }
    }

    fn set_diff_mvcc(&self, version: i64, info: MvccInfo) {
        let s = tidb_infoschema::structure::new_structure(
            self.inner.get_snapshot(tidb_kv::version::new_version(0)),
            b"m",
        );
        let key = s.encode_string_data_key(format!("Diff:{version}").as_bytes());
        self.mvcc.write().insert(key, info);
    }
}

impl MvccStorage for StoreWithMvcc {
    fn get_mvcc_by_encoded_key_with_ts<'a>(
        &'a self,
        encoded_key: &'a [u8],
        start_ts: u64,
    ) -> KvFuture<'a, MvccInfo> {
        self.seen_calls
            .write()
            .push((encoded_key.to_vec(), start_ts));
        let info = self
            .mvcc
            .read()
            .get(encoded_key)
            .cloned()
            .unwrap_or_default();
        Box::pin(async move { Ok(info) })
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

impl Storage for StoreWithMvcc {
    fn begin<'a>(&'a self, opts: &'a [TxnOption]) -> KvFuture<'a, Box<dyn Transaction>> {
        self.inner.begin(opts)
    }
    fn get_snapshot(&self, ver: Version) -> Arc<dyn Snapshot> {
        self.inner.get_snapshot(ver)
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
    fn current_version<'a>(&'a self, txn_scope: &'a str) -> KvFuture<'a, Version> {
        self.inner.current_version(txn_scope)
    }
    fn name(&self) -> String {
        self.inner.name()
    }
    fn describe(&self) -> String {
        self.inner.describe()
    }
    fn get_min_safe_ts(&self, txn_scope: &str) -> u64 {
        self.inner.get_min_safe_ts(txn_scope)
    }
    fn mvcc_storage(&self) -> Option<&dyn MvccStorage> {
        Some(self)
    }
}

fn normalize_domain_lines(raw: &[u8]) -> Vec<String> {
    String::from_utf8(raw.to_vec())
        .unwrap()
        .lines()
        .map(|l| {
            if let Some((head, tail)) = l.split_once("[domain.rs:")
                && let Some((digits, rest)) = tail.split_once(']')
                && !digits.is_empty()
                && digits.bytes().all(|b| b.is_ascii_digit())
            {
                format!("{head}[domain.rs:<LINE>]{rest}")
            } else {
                l.to_owned()
            }
        })
        .collect()
}

#[tokio::test]
async fn schema_ts_lookup_with_and_without_mvcc_storage() {
    let sink = MemorySink::new();
    let cfg = LogConfig {
        level: "warn".to_owned(),
        format: "text".to_owned(),
        disable_timestamp: true,
        disable_error_verbose: true,
        ..LogConfig::default()
    };
    let log_sink = Arc::clone(&sink);
    tidb_log::init_logger_with_sinks(&cfg, "", log_sink, None).unwrap();

    // 1. Pure in-memory MvccStore (mvcc_storage() == None) returns Go's exact
    //    "cannot get store from domain" error and falls back to schema_ts = 0.
    {
        let store = Arc::new(MvccStore::default());
        let t1 = table(110, "sbtest1");
        let d1 = create_diff(1, 110);
        store
            .states
            .write()
            .push((10, Arc::new(state(1, &[&t1], std::slice::from_ref(&d1)))));
        let domain = new_domain(Arc::clone(&store) as Arc<dyn Storage>);

        let r = domain.reload_at(10).await.unwrap();
        assert!(!r.hit_cache);
        assert!(
            domain.info_cache().get_by_snapshot_ts(10).is_none(),
            "schema_ts = 0 fallback must not populate snapshot-ts index"
        );

        let lines = normalize_domain_lines(&sink.take());
        assert_eq!(
            lines,
            vec![
                "[WARN] [domain.rs:<LINE>] [\"failed to get schema version\"] [error=\"cannot get store from domain\"] [version=1]"
            ],
        );
    }

    // 2. Store with MvccStorage retrieves real CommitTs > 0 with zero WARN logs and populates
    //    InfoCache so snapshot reads hit the cache.
    {
        let store = Arc::new(StoreWithMvcc::new());
        let t1 = table(110, "sbtest1");
        let d1 = create_diff(1, 110);
        store
            .inner
            .states
            .write()
            .push((10, Arc::new(state(1, &[&t1], std::slice::from_ref(&d1)))));
        store.set_diff_mvcc(
            1,
            MvccInfo {
                has_lock: false,
                writes: vec![MvccWrite {
                    write_type: MvccWriteType::Put,
                    start_ts: 9,
                    commit_ts: 10,
                    short_value: Vec::new(),
                }],
            },
        );
        let domain = new_domain(Arc::clone(&store) as Arc<dyn Storage>);

        let r = domain.reload_at(10).await.unwrap();
        assert!(!r.hit_cache);
        assert_eq!(
            domain
                .info_cache()
                .get_by_snapshot_ts(10)
                .expect("version 1 cached at commit_ts=10")
                .schema_meta_version(),
            1
        );

        // Diff load for version 2 committed at ts = 20.
        let t2 = table(111, "sbtest2");
        let d2 = create_diff(2, 111);
        store
            .inner
            .states
            .write()
            .push((20, Arc::new(state(2, &[&t1, &t2], &[d1, d2]))));
        store.set_diff_mvcc(
            2,
            MvccInfo {
                has_lock: false,
                writes: vec![MvccWrite {
                    write_type: MvccWriteType::Put,
                    start_ts: 19,
                    commit_ts: 20,
                    short_value: Vec::new(),
                }],
            },
        );

        let r = domain.reload_at(20).await.unwrap();
        assert!(r.changes.is_some(), "expected diff load");
        assert!(has_table(&r.is, "sbtest2").await);
        assert_eq!(
            domain
                .info_cache()
                .get_by_snapshot_ts(15)
                .expect("ts=15 resolves to version 1")
                .schema_meta_version(),
            1
        );
        assert_eq!(
            domain
                .info_cache()
                .get_by_snapshot_ts(20)
                .expect("ts=20 resolves to version 2")
                .schema_meta_version(),
            2
        );

        let snap_is = domain.get_snapshot_info_schema(10).await.unwrap();
        assert_eq!(snap_is.schema_meta_version(), 1);
        assert!(
            normalize_domain_lines(&sink.take()).is_empty(),
            "MVCC-backed schema reloads must emit zero WARN logs"
        );
        assert_eq!(store.seen_calls.read().len(), 2);
    }

    // 3. MvccStorage with empty `writes` returns Go's exact "There is no Write MVCC info for the
    //    schema version" error and falls back to schema_ts = 0.
    {
        let store = Arc::new(StoreWithMvcc::new());
        let t1 = table(110, "sbtest1");
        let d1 = create_diff(1, 110);
        store
            .inner
            .states
            .write()
            .push((10, Arc::new(state(1, &[&t1], std::slice::from_ref(&d1)))));
        store.set_diff_mvcc(1, MvccInfo::default());
        let domain = new_domain(Arc::clone(&store) as Arc<dyn Storage>);

        let r = domain.reload_at(10).await.unwrap();
        assert!(!r.hit_cache);
        assert!(domain.info_cache().get_by_snapshot_ts(10).is_none());

        let lines = normalize_domain_lines(&sink.take());
        assert_eq!(
            lines,
            vec![
                "[WARN] [domain.rs:<LINE>] [\"failed to get schema version\"] [error=\"There is no Write MVCC info for the schema version\"] [version=1]"
            ],
        );
    }

    // 4. Domain wires InfoCache::gc_old_version onto ControlRuntime: crossing the >128 version
    //    delta & >60s threshold queries `mSchemaVersionKey` via `MvccStorage` (`start_ts =
    //    u64::MAX`), compacts versions older than `oldest_version` while keeping readers pinned at
    //    `oldest_version` intact, and shuts down cleanly in `Domain::close()`.
    {
        let store = Arc::new(StoreWithMvcc::new());
        let mut schema_ver_key = Vec::new();
        schema_ver_key.extend_from_slice(b"m");
        tidb_codec::encode_bytes(&mut schema_ver_key, b"SchemaVersionKey");
        tidb_codec::encode_uint(&mut schema_ver_key, u64::from(b's'));
        store.mvcc.write().insert(
            schema_ver_key.clone(),
            MvccInfo {
                has_lock: false,
                writes: vec![
                    MvccWrite {
                        write_type: MvccWriteType::Put,
                        start_ts: 200,
                        commit_ts: 201,
                        short_value: b"150".to_vec(),
                    },
                    MvccWrite {
                        write_type: MvccWriteType::Put,
                        start_ts: 50,
                        commit_ts: 51,
                        short_value: b"5".to_vec(),
                    },
                ],
            },
        );
        let t1 = table(110, "sbtest1");
        let d1 = create_diff(1, 110);
        store
            .inner
            .states
            .write()
            .push((10, Arc::new(state(1, &[&t1], std::slice::from_ref(&d1)))));
        store.set_diff_mvcc(
            1,
            MvccInfo {
                has_lock: false,
                writes: vec![MvccWrite {
                    write_type: MvccWriteType::Put,
                    start_ts: 9,
                    commit_ts: 10,
                    short_value: Vec::new(),
                }],
            },
        );

        let ctrl_rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .expect("control runtime");
        let domain = Arc::new(new_domain(Arc::clone(&store) as Arc<dyn Storage>));
        domain.set_ctrl_handle(ctrl_rt.handle().clone());

        let r1 = domain.reload_at(10).await.unwrap();
        assert_eq!(r1.is.schema_meta_version(), 1);
        assert!(r1.is.table_item_by_id(110).is_some());

        // Add v2 (create table 111 in delta), v3 (alter table 111 in delta), and v150 (full load)
        // to jump past the >128 / >60s threshold so `insert` triggers `gc_old_version` on `ctrl_rt`.
        let t2_v2 = table(111, "sbtest2");
        let d2 = create_diff(2, 111);
        store.inner.states.write().push((
            20,
            Arc::new(state(2, &[&t1, &t2_v2], &[d1.clone(), d2.clone()])),
        ));
        store.set_diff_mvcc(
            2,
            MvccInfo {
                has_lock: false,
                writes: vec![MvccWrite {
                    write_type: MvccWriteType::Put,
                    start_ts: 19,
                    commit_ts: 20,
                    short_value: Vec::new(),
                }],
            },
        );
        let r2 = domain.reload_at(20).await.unwrap();
        assert_eq!(r2.is.schema_meta_version(), 2);
        assert!(r2.is.table_item_by_id(111).is_some());

        let t2_v3 = table(111, "sbtest2");
        let d3 = create_diff(3, 111);
        store.inner.states.write().push((
            30,
            Arc::new(state(
                3,
                &[&t1, &t2_v3],
                &[d1.clone(), d2.clone(), d3.clone()],
            )),
        ));
        store.set_diff_mvcc(
            3,
            MvccInfo {
                has_lock: false,
                writes: vec![MvccWrite {
                    write_type: MvccWriteType::Put,
                    start_ts: 29,
                    commit_ts: 30,
                    short_value: Vec::new(),
                }],
            },
        );
        let r3 = domain.reload_at(30).await.unwrap();
        assert_eq!(r3.is.schema_meta_version(), 3);
        assert!(r3.is.table_item_by_id(111).is_some());

        let t2_v150 = table(111, "sbtest2");
        let d150 = create_diff(150, 111);
        store.inner.states.write().push((
            150,
            Arc::new(state(150, &[&t1, &t2_v150], &[d1, d2, d3, d150])),
        ));
        store.set_diff_mvcc(
            150,
            MvccInfo {
                has_lock: false,
                writes: vec![MvccWrite {
                    write_type: MvccWriteType::Put,
                    start_ts: 149,
                    commit_ts: 150,
                    short_value: Vec::new(),
                }],
            },
        );
        domain
            .info_cache()
            .backdate_gc_check_time_for_test(std::time::Duration::from_secs(61));
        let r150 = domain.reload_at(150).await.unwrap();
        assert_eq!(r150.is.schema_meta_version(), 150);

        // Wait up to 2s for ControlRuntime to run `gc_old_version(5)` and prune obsolete delta v2
        // (< oldest=5) while keeping cut-boundary #195 anchor v3 intact.
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(2);
        while r2.is.table_item_by_id(111).is_some() && tokio::time::Instant::now() < deadline {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        assert!(
            r2.is.table_item_by_id(111).is_none(),
            "ControlRuntime gc_old_version must prune obsolete delta v2 once oldest=5"
        );
        assert!(
            r3.is.table_item_by_id(111).is_some(),
            "cut-boundary delta anchor v3 must stay visible for readers at oldest=5"
        );
        assert!(r150.is.table_item_by_id(111).is_some());
        assert!(
            store
                .seen_calls
                .read()
                .iter()
                .any(|(k, ts)| k == &schema_ver_key && *ts == u64::MAX),
            "expected GetOldestSchemaVersion call with mSchemaVersionKey and u64::MAX"
        );

        // Wait for Wave 1's ControlRuntime task (including post-GC delta compaction check and
        // `GcGuard::drop`) to finish before triggering Wave 2.
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        // Second GC wave (verifies `GcGuard::drop` resets `gc_running` to `false`): advance
        // MVCC oldest schema version to 160 (above v150 so v150 becomes the cut-boundary item and
        // v3 is obsolete), backdate `last_check_time > 60s`, and reload v300 (> 150 + 128).
        store.mvcc.write().insert(
            schema_ver_key.clone(),
            MvccInfo {
                has_lock: false,
                writes: vec![
                    MvccWrite {
                        write_type: MvccWriteType::Put,
                        start_ts: 300,
                        commit_ts: 301,
                        short_value: b"300".to_vec(),
                    },
                    MvccWrite {
                        write_type: MvccWriteType::Put,
                        start_ts: 160,
                        commit_ts: 161,
                        short_value: b"160".to_vec(),
                    },
                ],
            },
        );
        let t2_v300 = table(111, "sbtest2");
        let d300 = create_diff(300, 111);
        store.inner.states.write().push((
            300,
            Arc::new(state(
                300,
                &[&t1, &t2_v300],
                &[
                    create_diff(1, 110),
                    create_diff(2, 111),
                    create_diff(3, 111),
                    create_diff(150, 111),
                    d300,
                ],
            )),
        ));
        store.set_diff_mvcc(
            300,
            MvccInfo {
                has_lock: false,
                writes: vec![MvccWrite {
                    write_type: MvccWriteType::Put,
                    start_ts: 299,
                    commit_ts: 300,
                    short_value: Vec::new(),
                }],
            },
        );
        domain
            .info_cache()
            .backdate_gc_check_time_for_test(std::time::Duration::from_secs(61));
        let r300 = domain.reload_at(300).await.unwrap();
        assert_eq!(r300.is.schema_meta_version(), 300);
        let deadline2 = tokio::time::Instant::now() + std::time::Duration::from_secs(2);
        while r3.is.table_item_by_id(111).is_some() && tokio::time::Instant::now() < deadline2 {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        assert!(
            r3.is.table_item_by_id(111).is_none(),
            "second ControlRuntime gc_old_version wave must prune delta v3 once oldest=160"
        );
        assert!(r150.is.table_item_by_id(111).is_some());
        assert!(r300.is.table_item_by_id(111).is_some());

        domain.close().await;
        ctrl_rt.shutdown_background();
    }
}
