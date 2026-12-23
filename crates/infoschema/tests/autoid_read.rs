mod common;

use std::collections::BTreeMap;
use std::sync::Arc;

use common::{MemSnap, MvccStore, Req, column, table_info};
use tidb_base::mysql;
use tidb_infoschema::autoid::{
    AllocOption, AllocOptionTableInfoVersion, AutoIncrementType, AutoRandomType, Requirement,
    RowIDAllocType, SequenceType, new_allocator, new_allocators_from_tbl_info,
    table_allocators_for_read,
};
use tidb_infoschema::meta;
use tidb_infoschema::structure;
use tidb_infoschema::tables;
use tidb_model::{SequenceInfo, TableInfoVersion5, TempTableGlobal};
use tidb_parser::types::FieldType;

fn build_store(pairs: impl IntoIterator<Item = (Vec<u8>, Vec<u8>)>) -> Arc<dyn Requirement> {
    let mut sorted = BTreeMap::new();
    for (k, v) in pairs {
        sorted.insert(k, v);
    }
    let store = Arc::new(MvccStore::default());
    store
        .states
        .write()
        .push((100, Arc::new(MemSnap::from_pairs(sorted))));
    Arc::new(Req(store))
}

#[tokio::test]
async fn store_allocator_next_global_auto_id_and_transfer() {
    let enc = structure::new_structure(Arc::new(MemSnap::from_pairs([])), b"m");
    let db1 = 10_i64;
    let db2 = 20_i64;
    let tb = 55_i64;

    let req = build_store([
        (
            enc.encode_hash_data_key(&meta::db_key_of(db1), &meta::auto_table_id_key(tb)),
            b"30000".to_vec(),
        ),
        (
            enc.encode_hash_data_key(&meta::db_key_of(db1), &meta::auto_increment_id_key(tb)),
            b"42".to_vec(),
        ),
        (
            enc.encode_hash_data_key(&meta::db_key_of(db1), &meta::auto_random_table_id_key(tb)),
            // u64::MAX - 1 stored as signed i64 (-2) in Go's strconv.FormatInt(int64(val), 10)
            b"-2".to_vec(),
        ),
        (
            enc.encode_hash_data_key(&meta::db_key_of(db1), &meta::sequence_key_of(tb)),
            b"999".to_vec(),
        ),
        (
            enc.encode_hash_data_key(&meta::db_key_of(db2), &meta::auto_table_id_key(tb)),
            b"60000".to_vec(),
        ),
    ]);

    // 1. RowIDAllocType + transfer across schemas
    let row_alloc = new_allocator(Some(&req), db1, tb, false, RowIDAllocType, &[]).unwrap();
    assert_eq!(row_alloc.next_global_auto_id().await.unwrap(), 30001);
    row_alloc.transfer(db2, tb).unwrap();
    assert_eq!(row_alloc.next_global_auto_id().await.unwrap(), 60001);

    // 2. AutoIncrementType: v5 reads auto_increment_id_key (42 -> 43); pre-v5 reads auto_table_id_key (30000 -> 30001)
    let inc_v5 = new_allocator(
        Some(&req),
        db1,
        tb,
        false,
        AutoIncrementType,
        &[AllocOption::TableInfoVersion(AllocOptionTableInfoVersion(
            TableInfoVersion5,
        ))],
    )
    .unwrap();
    assert_eq!(inc_v5.next_global_auto_id().await.unwrap(), 43);

    let inc_v3 = new_allocator(
        Some(&req),
        db1,
        tb,
        false,
        AutoIncrementType,
        &[AllocOption::TableInfoVersion(AllocOptionTableInfoVersion(
            3,
        ))],
    )
    .unwrap();
    assert_eq!(inc_v3.next_global_auto_id().await.unwrap(), 30001);

    // 3. Unsigned AutoRandomType near u64::MAX: (-2 as u64) + 1 = u64::MAX (-1 as i64)
    let rand_unsigned = new_allocator(Some(&req), db1, tb, true, AutoRandomType, &[]).unwrap();
    assert_eq!(
        rand_unsigned.next_global_auto_id().await.unwrap() as u64,
        u64::MAX
    );

    // 4. Missing key defaults to 0 + 1 = 1
    let missing = new_allocator(Some(&req), db1, 9999, false, RowIDAllocType, &[]).unwrap();
    assert_eq!(missing.next_global_auto_id().await.unwrap(), 1);

    // 5. Sequence allocator
    let seq_alloc = tidb_infoschema::autoid::new_sequence_allocator(
        Some(req.store()),
        db1,
        tb,
        Some(Box::new(SequenceInfo::default())),
    );
    assert_eq!(seq_alloc.get_type(), SequenceType);
    assert_eq!(seq_alloc.next_global_auto_id().await.unwrap(), 1000);
}

#[tokio::test]
async fn temp_table_global_and_single_point_alloc_semantics() {
    let req = build_store([]);
    let mut tbl = table_info(77, 1, 0);
    let mut col = (*column(1, 0, mysql::TypeLong)).clone();
    let mut ft = FieldType::new(mysql::TypeLong);
    ft.add_flag(mysql::AutoIncrementFlag | mysql::PriKeyFlag);
    col.field_type = ft;
    tbl.columns = Some(vec![Arc::new(col)]);
    tbl.pk_is_handle = true;
    tbl.auto_inc_id = 100;
    tbl.temp_table_type = TempTableGlobal;

    let table = tables::table_from_meta(
        new_allocators_from_tbl_info(Some(&req), 1, &tbl),
        Arc::new(tbl.clone()),
    )
    .unwrap();
    // Persistent Table.allocators() has both RowID and AutoIncrement allocators on empty KV (1),
    // whereas table_allocators_for_read() mirrors Go MutateContext.AlternativeAllocators for
    // TempTableGlobal: single InMemoryAllocator(RowIDAllocType) rebased to auto_inc_id - 1 (99 -> 100).
    let read_allocs = table_allocators_for_read(table.as_ref());
    assert!(!read_allocs.sep_auto_inc);
    assert_eq!(read_allocs.allocs.len(), 1);
    assert_eq!(read_allocs.allocs[0].get_type(), RowIDAllocType);
    assert_eq!(
        read_allocs
            .get(AutoIncrementType)
            .unwrap()
            .next_global_auto_id()
            .await
            .unwrap(),
        100
    );

    // AUTO_ID_CACHE = 1 on v5 table uses SinglePointAlloc for AutoIncrementType while keeping
    // StoreAllocator on RowIDAllocType. Without an attached ClientDiscover, NextGlobalAutoID
    // fails cleanly (no blocked-by:D06.2 stub); with a ClientDiscover, it peeks N = 0 and returns
    // max + 1.
    let mut cache1_tbl = tbl;
    cache1_tbl.temp_table_type = tidb_model::TempTableNone;
    cache1_tbl.pk_is_handle = false;
    cache1_tbl.auto_id_cache = 1;
    cache1_tbl.version = TableInfoVersion5;
    let allocs = new_allocators_from_tbl_info(Some(&req), 1, &cache1_tbl);
    assert!(allocs.sep_auto_inc);
    assert_eq!(
        allocs
            .get(RowIDAllocType)
            .unwrap()
            .next_global_auto_id()
            .await
            .unwrap(),
        1
    );
    let err = allocs
        .get(AutoIncrementType)
        .unwrap()
        .next_global_auto_id()
        .await
        .unwrap_err();
    assert!(
        err.to_string()
            .contains("autoid service client is not configured"),
        "unexpected error: {err}"
    );
    assert!(
        !err.to_string().contains("blocked-by:"),
        "D06.2 stub must be gone: {err}"
    );

    // With a ClientDiscover attached via Requirement::auto_id_client(), SinglePointAlloc peeks
    // N = 0 from the leader and returns max + 1.
    struct StaticDiscover(&'static str);
    impl tidb_infoschema::autoid::AutoIDLeaderDiscover for StaticDiscover {
        fn get_first_create<'a>(
            &'a self,
            _key: &'a str,
            _timeout: std::time::Duration,
        ) -> futures::future::BoxFuture<'a, Result<Option<String>, tidb_base::Error>> {
            let addr = self.0.to_owned();
            Box::pin(async move { Ok(Some(addr)) })
        }
    }
    struct StaticClient(i64);
    impl tidb_infoschema::autoid::AutoIDRpcClient for StaticClient {
        fn alloc_auto_id<'a>(
            &'a self,
            req: tidb_infoschema::autoid::AutoIDRequest,
            _timeout: std::time::Duration,
        ) -> futures::future::BoxFuture<
            'a,
            Result<
                tidb_infoschema::autoid::AutoIDResponse,
                tidb_infoschema::autoid::AutoIDRpcError,
            >,
        > {
            assert_eq!(req.n, 0);
            assert_eq!(req.db_id, 1);
            assert_eq!(req.tbl_id, 77);
            let max = self.0;
            Box::pin(async move {
                Ok(tidb_infoschema::autoid::AutoIDResponse {
                    min: max,
                    max,
                    errmsg: Vec::new(),
                })
            })
        }
    }
    struct StaticDialer(i64);
    impl tidb_infoschema::autoid::AutoIDRpcDialer for StaticDialer {
        fn dial(
            &self,
            _addr: &str,
        ) -> Result<Arc<dyn tidb_infoschema::autoid::AutoIDRpcClient>, tidb_base::Error> {
            Ok(Arc::new(StaticClient(self.0)))
        }
    }
    struct AutoIDReq {
        inner: Arc<dyn Requirement>,
        cd: Arc<tidb_infoschema::autoid::ClientDiscover>,
    }
    impl Requirement for AutoIDReq {
        fn store(&self) -> Arc<dyn tidb_kv::kv::Storage> {
            self.inner.store()
        }
        fn auto_id_client(&self) -> Option<Arc<tidb_infoschema::autoid::ClientDiscover>> {
            Some(Arc::clone(&self.cd))
        }
    }
    let cd = Arc::new(tidb_infoschema::autoid::new_client_discover(
        Arc::new(StaticDiscover("127.0.0.1:10080")),
        Arc::new(StaticDialer(123)),
    ));
    let req_with_cd: Arc<dyn Requirement> = Arc::new(AutoIDReq {
        inner: Arc::clone(&req),
        cd,
    });
    let allocs_live = new_allocators_from_tbl_info(Some(&req_with_cd), 1, &cache1_tbl);
    assert_eq!(
        allocs_live
            .get(AutoIncrementType)
            .unwrap()
            .next_global_auto_id()
            .await
            .unwrap(),
        124
    );
}

#[tokio::test]
async fn apply_recover_schema_read_table_from_meta() {
    use tidb_infoschema::builder::new_builder;
    use tidb_infoschema::infoschema_v2::{Ctx, new_data, new_info_schema_v2};
    use tidb_model::{ActionRecoverSchema, SchemaDiff};
    use tidb_parser::model::CIStr;

    let enc = structure::new_structure(Arc::new(MemSnap::from_pairs([])), b"m");
    let db_id = 50_i64;
    let db_json = br#"{"id":50,"db_name":{"O":"recovered_db","L":"recovered_db"},"state":5}"#;
    let t1_json = br#"{"id":501,"name":{"O":"T1","L":"t1"},"state":5,"cols":[]}"#;
    let t2_json = br#"{"id":502,"name":{"O":"T2","L":"t2"},"state":5,"cols":[]}"#;

    let mut pairs = BTreeMap::new();
    pairs.insert(
        enc.encode_hash_data_key(b"DBs", &meta::db_key_of(db_id)),
        db_json.to_vec(),
    );
    pairs.insert(
        enc.encode_hash_data_key(&meta::db_key_of(db_id), b"Table:501"),
        t1_json.to_vec(),
    );
    pairs.insert(
        enc.encode_hash_data_key(&meta::db_key_of(db_id), b"Table:502"),
        t2_json.to_vec(),
    );
    let mem_snap = Arc::new(MemSnap::from_pairs(pairs));
    let store = Arc::new(MvccStore::default());
    store.states.write().push((100, Arc::clone(&mem_snap)));
    let req: Arc<dyn Requirement> = Arc::new(Req(store));

    let data = new_data();
    let base_is = new_info_schema_v2(Some(Arc::clone(&req)), None, Arc::clone(&data));
    let mut b = new_builder(Some(Arc::clone(&req)), None, data);
    b.init_with_old_info_schema(&base_is).unwrap();

    let snap: Arc<dyn tidb_kv::kv::Snapshot> = mem_snap;
    let m = meta::new_reader(snap);
    let diff = SchemaDiff {
        version: 2,
        type_: ActionRecoverSchema,
        schema_id: db_id,
        read_table_from_meta: true,
        ..Default::default()
    };
    let mut affected = b.apply_diff(&m, &diff).await.unwrap();
    affected.sort();
    assert_eq!(affected, vec![501, 502]);

    let is = b.build(u64::MAX).await;
    assert!(is.schema_by_id(db_id).is_some());
    assert!(
        is.table_by_name(
            Ctx::background(),
            &CIStr::new("recovered_db"),
            &CIStr::new("t1")
        )
        .await
        .is_ok()
    );
    assert!(
        is.table_by_name(
            Ctx::background(),
            &CIStr::new("recovered_db"),
            &CIStr::new("t2")
        )
        .await
        .is_ok()
    );
}
