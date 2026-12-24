//! S6b (`rs-native-opt`) integration test (`specs/D06.3-infoschema/part2-560-spec.md` §10.4):
//! - Exercises real `Domain::get_snapshot_info_schema` cache-hit reads on the shared `Data` across
//!   compacted generations (`BaseIndex` v1 + compacted `BaseIndex` v5 + forward delta v6).
//! - Exercises real `Domain::get_snapshot_info_schema` cache-miss MVCC snapshot load (which, per
//!   Go `domain.go`, loads into an isolated `new_data()` rather than inserting into shared `Data`),
//!   plus post-compaction historical `Builder::apply_diff` replay directly against shared `Data`
//!   verifying `V >= compact_ver` reads stay unchanged.

mod common;

use std::collections::HashMap;
use std::sync::Arc;

use common::{MvccStore, create_diff, has_table, state, table};
use parking_lot::RwLock;
use tidb_base::Error;
use tidb_domain::new_domain;
use tidb_kv::kv::{
    Client, KvFuture, MvccInfo, MvccStorage, MvccWrite, MvccWriteType, Snapshot, Storage,
    Transaction, TxnOption,
};
use tidb_kv::version::Version;
use tidb_model::{ActionDropTable, SchemaDiff, TableInfo};

struct StoreWithMvcc {
    inner: MvccStore,
    mvcc: RwLock<HashMap<Vec<u8>, MvccInfo>>,
}

impl StoreWithMvcc {
    fn new() -> Self {
        Self {
            inner: MvccStore::default(),
            mvcc: RwLock::new(HashMap::new()),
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
        _start_ts: u64,
    ) -> KvFuture<'a, MvccInfo> {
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

struct StoreReq(Arc<dyn Storage>);

impl tidb_infoschema::autoid::Requirement for StoreReq {
    fn store(&self) -> Arc<dyn Storage> {
        Arc::clone(&self.0)
    }
}

#[tokio::test]
async fn s6b_as_of_snapshot_load_and_post_compaction_historical_replay() {
    let store = Arc::new(StoreWithMvcc::new());
    let put_mvcc = |store: &StoreWithMvcc, ver: i64, ts: u64| {
        store.set_diff_mvcc(
            ver,
            MvccInfo {
                has_lock: false,
                writes: vec![MvccWrite {
                    write_type: MvccWriteType::Put,
                    start_ts: ts - 1,
                    commit_ts: ts,
                    short_value: Vec::new(),
                }],
            },
        );
    };

    let t1 = table(110, "sbtest1");
    let t2 = table(111, "sbtest2");
    let t3 = table(112, "sbtest3");
    let t5 = table(114, "sbtest5");
    let t6 = table(115, "sbtest6");

    let d1 = create_diff(1, 110);
    let d2 = create_diff(2, 111);
    let d3 = create_diff(3, 112);
    let d4 = SchemaDiff {
        version: 4,
        type_: ActionDropTable,
        schema_id: d1.schema_id,
        table_id: 111,
        ..Default::default()
    };
    let d5 = create_diff(5, 114);
    let d6 = create_diff(6, 115);

    // Populate real MVCC snapshot timeline: v1@10 -> v2@20 -> v3@30 -> v4@40 (drop t2) -> v5@50.
    let push_state = |ts: u64, ver: i64, tbls: &[&TableInfo], diffs: &[SchemaDiff]| {
        store
            .inner
            .states
            .write()
            .push((ts, Arc::new(state(ver, tbls, diffs))));
        put_mvcc(&store, ver, ts);
    };
    push_state(10, 1, &[&t1], std::slice::from_ref(&d1));
    push_state(20, 2, &[&t1, &t2], &[d1.clone(), d2.clone()]);
    push_state(
        30,
        3,
        &[&t1, &t2, &t3],
        &[d1.clone(), d2.clone(), d3.clone()],
    );
    push_state(
        40,
        4,
        &[&t1, &t3],
        &[d1.clone(), d2.clone(), d3.clone(), d4.clone()],
    );
    push_state(
        50,
        5,
        &[&t1, &t3, &t5],
        &[d1.clone(), d2.clone(), d3.clone(), d4.clone(), d5.clone()],
    );

    let domain = new_domain(Arc::clone(&store) as Arc<dyn Storage>);
    let r1 = domain.reload_at(10).await.unwrap();
    assert_eq!(r1.is.schema_meta_version(), 1);
    for ts in [20u64, 30, 40, 50] {
        let r = domain.reload_at(ts).await.unwrap();
        assert!(r.changes.is_some(), "ts={ts} must take real diff load path");
    }
    let is_v5 = domain.info_schema().expect("v5 loaded");
    assert_eq!(is_v5.schema_meta_version(), 5);
    assert!(has_table(&is_v5, "sbtest1").await);
    assert!(!has_table(&is_v5, "sbtest2").await);
    assert!(has_table(&is_v5, "sbtest3").await);
    assert!(has_table(&is_v5, "sbtest5").await);

    // 1. Trigger S6b off-lock delta compaction to BaseIndex(5) (`gens = [G_5, G_1]`).
    let data = Arc::clone(&domain.info_cache().data);
    data.set_delta_compact_config(1, std::time::Duration::ZERO);
    assert_eq!(
        data.try_compact_delta(),
        tidb_infoschema::infoschema_v2::CompactOutcome::Compacted { new_base_ver: 5 }
    );
    assert_eq!(data.generation_count(), 2);

    // 2. Real `AS OF` snapshot load (cache-hit path on shared `Data` spanning `G_1` + `delta`
    //    while `G_5` is live).
    let snap_hit_20 = domain.get_snapshot_info_schema(20).await.unwrap();
    assert_eq!(snap_hit_20.schema_meta_version(), 2);
    assert!(has_table(&snap_hit_20, "sbtest1").await);
    assert!(has_table(&snap_hit_20, "sbtest2").await);
    assert!(!has_table(&snap_hit_20, "sbtest3").await);

    let snap_hit_30 = domain.get_snapshot_info_schema(30).await.unwrap();
    assert_eq!(snap_hit_30.schema_meta_version(), 3);
    assert!(has_table(&snap_hit_30, "sbtest2").await);
    assert!(has_table(&snap_hit_30, "sbtest3").await);
    assert!(!has_table(&snap_hit_30, "sbtest5").await);

    // 3. Real `AS OF` snapshot load (cache-miss path: shrink InfoCache to 1 so only v5 stays
    //    cached, forcing `Domain::get_snapshot_info_schema` -> `load_info_schema(ts, true)` ->
    //    real MVCC snapshot scan + `Builder::init_with_db_infos`).
    domain.info_cache().re_size(1);
    assert!(domain.info_cache().get_by_snapshot_ts(20).is_none());
    let snap_miss_20 = domain.get_snapshot_info_schema(20).await.unwrap();
    assert_eq!(snap_miss_20.schema_meta_version(), 2);
    assert!(has_table(&snap_miss_20, "sbtest1").await);
    assert!(has_table(&snap_miss_20, "sbtest2").await);
    assert!(!has_table(&snap_miss_20, "sbtest3").await);

    let snap_miss_30 = domain.get_snapshot_info_schema(30).await.unwrap();
    assert_eq!(snap_miss_30.schema_meta_version(), 3);
    assert!(has_table(&snap_miss_30, "sbtest2").await);
    assert!(has_table(&snap_miss_30, "sbtest3").await);
    assert!(!has_table(&snap_miss_30, "sbtest5").await);

    // 4. Post-compaction historical diff replay (`<= compact_ver = 5`) on shared `Data` via real
    //    `Builder::apply_diff` against MVCC snapshot at ts=30: MUST NOT disturb `V >= 5` reads (S3)!
    let req: Arc<dyn tidb_infoschema::autoid::Requirement> =
        Arc::new(StoreReq(Arc::clone(&store) as Arc<dyn Storage>));
    let mut hist_builder =
        tidb_infoschema::builder::new_builder(Some(req), None, Arc::clone(&data));
    hist_builder.init_with_old_info_schema(&r1.is).unwrap();
    let m30 = domain.get_snapshot_meta(30);
    hist_builder.apply_diff(&m30, &d2).await.unwrap();
    hist_builder.apply_diff(&m30, &d3).await.unwrap();
    let replayed_v3 = hist_builder.build(30).await;
    assert_eq!(replayed_v3.schema_meta_version(), 3);
    assert!(has_table(&replayed_v3, "sbtest2").await);
    assert!(has_table(&replayed_v3, "sbtest3").await);

    // Latest `V = 5` MUST remain completely unchanged after post-swap historical diff replay!
    let latest_after_replay = domain.info_schema().expect("v5 still latest");
    assert_eq!(latest_after_replay.schema_meta_version(), 5);
    assert!(has_table(&latest_after_replay, "sbtest1").await);
    assert!(
        !has_table(&latest_after_replay, "sbtest2").await,
        "dropped sbtest2 must stay absent at V=5 after replaying historical d2/d3 <= compact_ver"
    );
    assert!(has_table(&latest_after_replay, "sbtest3").await);
    assert!(has_table(&latest_after_replay, "sbtest5").await);

    // 5. GC up to v5 reclaims G_1 & old delta -> forward v6 diff load + post-GC `AS OF` snapshot
    //    load both continue to work seamlessly.
    let _ = data.gc_old_version(5);
    assert_eq!(data.generation_count(), 1);
    assert_eq!(data.delta_entry_count(), 0);

    push_state(60, 6, &[&t1, &t3, &t5, &t6], &[d1, d2, d3, d4, d5, d6]);
    let r6 = domain.reload_at(60).await.unwrap();
    assert!(r6.changes.is_some());
    assert!(has_table(&r6.is, "sbtest6").await);
    assert!(!has_table(&r6.is, "sbtest2").await);

    let post_gc_snap_20 = domain.get_snapshot_info_schema(20).await.unwrap();
    assert_eq!(post_gc_snap_20.schema_meta_version(), 2);
    assert!(has_table(&post_gc_snap_20, "sbtest2").await);
    assert!(!has_table(&post_gc_snap_20, "sbtest6").await);

    domain.close().await;
}
