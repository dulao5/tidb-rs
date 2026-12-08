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

    // AUTO_ID_CACHE = 1 on v5 table uses SinglePointAlloc for AutoIncrementType (blocked-by:D06.2)
    // while keeping StoreAllocator on RowIDAllocType.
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
        err.to_string().contains("blocked-by:D06.2"),
        "unexpected error: {err}"
    );
}
