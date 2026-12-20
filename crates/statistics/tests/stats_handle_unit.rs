//! Unit tests for the statistics cache (`MapCache`, `Lfu`, `StatsCacheImpl`),
//! async load queue, bound conversion, healthy metrics, and read-only `Handle`.

#![expect(
    clippy::disallowed_methods,
    reason = "test code: drives runtimes from plain test threads"
)]

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use tidb_base::Error;
use tidb_base::blocked::blocked_by;
use tidb_base::mysql::{PriKeyFlag, TypeBit, TypeBlob, TypeLonglong, TypeVarchar};
use tidb_infoschema::infoschema_v2::{TableItem, new_data, new_info_schema_v2};
use tidb_infoschema::tables::table_from_meta;
use tidb_model::{
    ColumnInfo, DBInfo, IndexColumn, IndexInfo, StatePublic, TableInfo, TableItemID,
    TempTableLocal, TempTableNone,
};
use tidb_parser::model::CIStr;
use tidb_parser::types::FieldType;
use tidb_statistics::asyncload::AsyncLoadHistogramNeededItems;
use tidb_statistics::cmsketch::{new_cm_sketch, new_top_n};
use tidb_statistics::column::Column;
use tidb_statistics::handle::bootstrap::{
    gen_init_stats_buckets_sql_for_indexes, gen_init_stats_histograms_sql,
    gen_init_stats_top_n_sql_for_indexes,
};
use tidb_statistics::handle::cache::{
    CacheUpdate, new_lfu_stats_cache, new_map_stats_cache, new_stats_cache_impl_with_inner,
    stats_healthy_bucket_index,
};
use tidb_statistics::handle::logutil as handle_logutil;
use tidb_statistics::handle::metrics as handle_metrics;
use tidb_statistics::handle::new_handle;
use tidb_statistics::handle::storage_read::{
    StatsBucketRow, StatsExtendedRow, StatsFMSketchRow, StatsHistogramRow, StatsMetaRow,
    StatsReadSnapshot, StatsStorageReader, StatsTopNRow, clean_fake_items_for_show_hist_in_flights,
    convert_bound_from_blob, stats_meta_count_and_modify_count_for_update,
};
use tidb_statistics::histogram::{
    new_histogram, new_stats_all_evicted_status, new_stats_full_load_status,
};
use tidb_statistics::index::Index;
use tidb_statistics::scalar::UTCWithAllowInvalidDateCtx;
use tidb_statistics::table::{
    Table, new_col_and_index_existence_map_without_size, new_hist_coll, pseudo_table,
};
use tidb_types::datum::{new_bytes_datum, new_int_datum};

struct EmptySnapshot;

#[async_trait]
impl StatsReadSnapshot for EmptySnapshot {
    fn snapshot_ts(&self) -> u64 {
        1
    }
    async fn read_stats_meta_all(&self) -> Result<Vec<StatsMetaRow>, Error> {
        Ok(Vec::new())
    }
    async fn read_stats_meta_since(
        &self,
        _last_version: u64,
        _table_ids: Option<&[i64]>,
    ) -> Result<Vec<StatsMetaRow>, Error> {
        Ok(Vec::new())
    }
    async fn read_stats_meta_by_table_id(
        &self,
        _table_id: i64,
    ) -> Result<Option<StatsMetaRow>, Error> {
        Ok(None)
    }
    async fn read_stats_histograms(
        &self,
        _tid_range: Option<(i64, i64)>,
    ) -> Result<Vec<StatsHistogramRow>, Error> {
        Ok(Vec::new())
    }
    async fn read_stats_histograms_by_table_id(
        &self,
        _table_id: i64,
    ) -> Result<Vec<StatsHistogramRow>, Error> {
        Ok(Vec::new())
    }
    async fn read_stats_histogram_meta(
        &self,
        _table_id: i64,
        _is_index: i64,
        _hist_id: i64,
    ) -> Result<Option<StatsHistogramRow>, Error> {
        Ok(None)
    }
    async fn read_stats_histogram_exists(
        &self,
        _table_id: i64,
        _is_index: i64,
        _hist_id: Option<i64>,
    ) -> Result<bool, Error> {
        Ok(false)
    }
    async fn read_stats_buckets_for_indexes(
        &self,
        _tid_range: Option<(i64, i64)>,
    ) -> Result<Vec<StatsBucketRow>, Error> {
        Ok(Vec::new())
    }
    async fn read_stats_buckets(
        &self,
        _table_id: i64,
        _is_index: i64,
        _hist_id: i64,
        _priority: isize,
    ) -> Result<Vec<StatsBucketRow>, Error> {
        Ok(Vec::new())
    }
    async fn read_stats_top_n_for_indexes(
        &self,
        _tid_range: Option<(i64, i64)>,
    ) -> Result<Vec<StatsTopNRow>, Error> {
        Ok(Vec::new())
    }
    async fn read_stats_top_n(
        &self,
        _table_id: i64,
        _is_index: i64,
        _hist_id: i64,
    ) -> Result<Vec<StatsTopNRow>, Error> {
        Ok(Vec::new())
    }
    async fn read_stats_fm_sketch_all(&self) -> Result<Vec<StatsFMSketchRow>, Error> {
        Ok(Vec::new())
    }
    async fn read_stats_fm_sketch(
        &self,
        _table_id: i64,
        _is_index: i64,
        _hist_id: i64,
    ) -> Result<Option<Vec<u8>>, Error> {
        Ok(None)
    }
    async fn read_stats_extended(
        &self,
        _table_id: i64,
        _last_version: u64,
    ) -> Result<Vec<StatsExtendedRow>, Error> {
        Ok(Vec::new())
    }
}

struct EmptyStorageReader;

#[async_trait]
impl StatsStorageReader for EmptyStorageReader {
    async fn open_snapshot(
        &self,
        _snapshot_ts: Option<u64>,
    ) -> Result<Arc<dyn StatsReadSnapshot>, Error> {
        Ok(Arc::new(EmptySnapshot))
    }
}

fn make_loaded_table(table_id: i64, version: u64, num_buckets: usize) -> Arc<Table> {
    let mut tbl = Table {
        hist_coll: new_hist_coll(table_id, false, 10_000, 100, 2, 1),
        version,
        last_analyze_version: version,
        col_and_idx_existence_map: Some(Arc::new(new_col_and_index_existence_map_without_size())),
        ..Table::default()
    };

    let int_tp = Arc::new(FieldType::new(TypeLonglong));
    let mut col_hg = new_histogram(1, 500, 0, version, Arc::clone(&int_tp), num_buckets, 80_000);
    for i in 0..num_buckets {
        let lo = new_int_datum((i as i64) * 10);
        let hi = new_int_datum((i as i64) * 10 + 9);
        col_hg.append_bucket_with_ndv(&lo, &hi, ((i + 1) * 100) as i64, 5, 10);
    }
    col_hg.pre_calculate_scalar();
    let mut top_n = new_top_n(4);
    for i in 0..4u8 {
        top_n.append_top_n(vec![i; 16], 100 + u64::from(i));
    }
    top_n.sort();

    let mut col = Column::with_histogram(col_hg);
    col.physical_id = table_id;
    col.info = Some(Arc::new(ColumnInfo {
        id: 1,
        name: CIStr::new("c1"),
        field_type: (*int_tp).clone(),
        state: StatePublic,
        ..ColumnInfo::default()
    }));
    col.stats_ver = 2;
    col.top_n = Some(Arc::new(top_n));
    col.stats_loaded_status = new_stats_full_load_status();
    tbl.set_col(1, Arc::new(col));

    let blob_tp = Arc::new(FieldType::new(TypeBlob));
    let mut idx_hg = new_histogram(1, 500, 0, version, blob_tp, num_buckets, 0);
    for i in 0..num_buckets {
        let lo = new_bytes_datum(vec![i as u8; 8]);
        let hi = new_bytes_datum(vec![(i as u8).saturating_add(1); 8]);
        idx_hg.append_bucket_with_ndv(&lo, &hi, ((i + 1) * 100) as i64, 3, 10);
    }
    idx_hg.pre_calculate_scalar();
    let mut idx = Index::with_histogram(idx_hg);
    idx.physical_id = table_id;
    idx.info = Some(Arc::new(IndexInfo {
        id: 1,
        name: CIStr::new("idx1"),
        state: StatePublic,
        ..IndexInfo::default()
    }));
    idx.stats_ver = 2;
    idx.stats_loaded_status = new_stats_full_load_status();
    tbl.set_idx(1, Arc::new(idx));

    Arc::new(tbl)
}

#[test]
fn lfu_eviction_copies_table_and_preserves_existing_snapshot() {
    let tbl_a = make_loaded_table(101, 10, 16);
    let tbl_b = make_loaded_table(102, 20, 16);
    let full_cost = tbl_a.memory_usage().total_tracking_mem_usage();
    assert!(full_cost > 0);

    // Capacity fits only one full table: inserting tbl_b must evict tbl_a.
    let cache = new_lfu_stats_cache(full_cost + full_cost / 2).expect("new_lfu_stats_cache");
    cache.put(101, Arc::clone(&tbl_a));
    let snap_a_before = cache.get(101).expect("tbl_a in cache");
    assert_eq!(snap_a_before.get_col(1).unwrap().histogram.len(), 16);
    assert!(snap_a_before.get_col(1).unwrap().top_n.is_some());
    assert!(snap_a_before.get_col(1).unwrap().is_full_load());

    // Touch tbl_b after insertion, pushing total cost above capacity so tbl_a is evicted.
    cache.put(102, Arc::clone(&tbl_b));
    let snap_a_after = cache
        .get(101)
        .expect("tbl_a skeleton remains in resultKeySet");

    // Existing snapshot held by concurrent readers MUST remain completely unmodified.
    assert!(!Arc::ptr_eq(&snap_a_before, &snap_a_after));
    assert_eq!(snap_a_before.get_col(1).unwrap().histogram.len(), 16);
    assert!(snap_a_before.get_col(1).unwrap().top_n.is_some());
    assert!(snap_a_before.get_col(1).unwrap().is_full_load());
    assert_eq!(snap_a_before.get_idx(1).unwrap().histogram.len(), 16);

    // Evicted entry in resultKeySet had DropEvicted called on its copy.
    let evicted_col = snap_a_after.get_col(1).unwrap();
    assert_eq!(evicted_col.histogram.len(), 0);
    assert!(evicted_col.top_n.is_none());
    assert!(evicted_col.stats_loaded_status.is_all_evicted());
    let evicted_idx = snap_a_after.get_idx(1).unwrap();
    assert_eq!(evicted_idx.histogram.len(), 0);
    assert!(evicted_idx.stats_loaded_status.is_all_evicted());

    // Shrinking capacity to 1 byte evicts tbl_b as well.
    let cost_before_shrink = cache.cost();
    cache.set_capacity(1);
    let snap_b_after = cache
        .get(102)
        .expect("tbl_b skeleton remains in resultKeySet");
    assert!(
        snap_b_after
            .get_col(1)
            .unwrap()
            .stats_loaded_status
            .is_all_evicted()
    );
    assert!(cache.cost() < cost_before_shrink);
    cache.close();
}

#[test]
fn map_cache_cow_update_preserves_old_cache_snapshot() {
    let map_cache = new_map_stats_cache();
    let t1 = make_loaded_table(1, 100, 4);
    let t2 = make_loaded_table(2, 200, 4);
    map_cache.put(1, Arc::clone(&t1));
    assert_eq!(map_cache.len(), 1);
    assert_eq!(map_cache.version(), 100);

    let next = map_cache.copy_and_update(&[Arc::clone(&t2)], &[1]);
    // Old cache snapshot is untouched.
    assert_eq!(map_cache.len(), 1);
    assert!(map_cache.get(1).is_some());
    assert!(map_cache.get(2).is_none());
    assert_eq!(map_cache.version(), 100);

    // New cache snapshot reflects update + delete + version watermark.
    assert_eq!(next.len(), 1);
    assert!(next.get(1).is_none());
    assert!(next.get(2).is_some());
    assert_eq!(next.version(), 200);
}

#[test]
fn stats_healthy_metrics_buckets_match_go() {
    handle_metrics::init();
    assert_eq!(
        stats_healthy_bucket_index(0),
        handle_metrics::StatsHealthyBucket0To50
    );
    assert_eq!(
        stats_healthy_bucket_index(49),
        handle_metrics::StatsHealthyBucket0To50
    );
    assert_eq!(
        stats_healthy_bucket_index(50),
        handle_metrics::StatsHealthyBucket50To55
    );
    assert_eq!(
        stats_healthy_bucket_index(55),
        handle_metrics::StatsHealthyBucket55To60
    );
    assert_eq!(
        stats_healthy_bucket_index(65),
        handle_metrics::StatsHealthyBucket60To70
    );
    assert_eq!(
        stats_healthy_bucket_index(75),
        handle_metrics::StatsHealthyBucket70To80
    );
    assert_eq!(
        stats_healthy_bucket_index(99),
        handle_metrics::StatsHealthyBucket80To100
    );
    assert_eq!(
        stats_healthy_bucket_index(100),
        handle_metrics::StatsHealthyBucket100To100
    );

    let cache_impl = new_stats_cache_impl_with_inner(new_map_stats_cache(), None);
    let mut pseudo_hc = new_hist_coll(1, true, 0, 0, 0, 0);
    pseudo_hc.pseudo = true;
    let pseudo_tbl = Table {
        hist_coll: pseudo_hc,
        ..Table::default()
    };
    let small_unanalyzed = Table {
        // below AutoAnalyzeMinCnt (1000) and not analyzed
        hist_coll: new_hist_coll(2, true, 10, 0, 0, 0),
        ..Table::default()
    };
    let healthy_100 = Table {
        hist_coll: new_hist_coll(3, true, 5000, 0, 0, 0),
        last_analyze_version: 10,
        ..Table::default()
    };

    cache_impl.update_stats_cache(CacheUpdate {
        updated: vec![
            Arc::new(pseudo_tbl),
            Arc::new(small_unanalyzed),
            Arc::new(healthy_100),
        ],
        ..CacheUpdate::default()
    });
    cache_impl.update_stats_healthy_metrics();

    assert_eq!(tidb_metrics::stats_healthy("[0,100]"), 3.0);
    assert_eq!(tidb_metrics::stats_healthy("pseudo"), 1.0);
    assert_eq!(tidb_metrics::stats_healthy("unneeded analyze"), 1.0);
    assert_eq!(tidb_metrics::stats_healthy("[100,100]"), 1.0);
}

#[test]
fn convert_bound_from_blob_handles_int_bit_and_string() {
    let int_tp = FieldType::new(TypeLonglong);
    let d = convert_bound_from_blob(
        &UTCWithAllowInvalidDateCtx,
        new_bytes_datum(b"42".to_vec()),
        &int_tp,
    )
    .expect("convert int");
    assert_eq!(d.get_int64(), 42);

    let mut bit_tp = FieldType::new(TypeBit);
    bit_tp.set_flen(4);
    let b = convert_bound_from_blob(
        &UTCWithAllowInvalidDateCtx,
        new_bytes_datum(b"9".to_vec()),
        &bit_tp,
    )
    .expect("convert bit");
    let (bit_val, bit_res) = b.get_mysql_bit().to_int(&UTCWithAllowInvalidDateCtx);
    bit_res.expect("to_int");
    assert_eq!(bit_val, 9);

    // Overflowing BIT(4) returns ErrDataTooLong.
    let overflow = convert_bound_from_blob(
        &UTCWithAllowInvalidDateCtx,
        new_bytes_datum(b"31".to_vec()),
        &bit_tp,
    );
    assert!(overflow.is_err());

    let vc_tp = FieldType::new(TypeVarchar);
    let s = convert_bound_from_blob(
        &UTCWithAllowInvalidDateCtx,
        new_bytes_datum(b"hello".to_vec()),
        &vc_tp,
    )
    .expect("convert varchar");
    assert_eq!(s.get_bytes(), b"hello");
}

#[tokio::test]
async fn stats_meta_for_update_is_blocked_on_read_only_node() {
    let snap = EmptySnapshot;
    let err = stats_meta_count_and_modify_count_for_update(&snap, 10)
        .await
        .expect_err("FOR UPDATE must be blocked");
    assert_eq!(blocked_by(&err), Some("X"));
}

#[test]
fn gen_init_stats_sql_helpers_match_go() {
    assert!(gen_init_stats_histograms_sql(false).ends_with(" order by table_id"));
    assert!(
        gen_init_stats_histograms_sql(true)
            .contains(" where table_id >= %? and table_id < %? order by table_id")
    );
    assert!(
        gen_init_stats_top_n_sql_for_indexes(true)
            .contains("where is_index = 1 and table_id >= %? and table_id < %? order by table_id")
    );
    assert!(
        gen_init_stats_buckets_sql_for_indexes(true)
            .contains("where is_index=1 and table_id >= %? and table_id < %? order by table_id")
    );
}

#[test]
fn handle_system_table_and_temp_table_pseudo_caching_and_clean_fake_items() {
    let data = new_data();
    let mysql_db = Arc::new(DBInfo {
        id: 1,
        name: CIStr::new("mysql"),
        state: StatePublic,
        ..DBInfo::default()
    });
    let user_db = Arc::new(DBInfo {
        id: 2,
        name: CIStr::new("sbtest"),
        state: StatePublic,
        ..DBInfo::default()
    });
    data.add_db_arc(0, Arc::clone(&mysql_db));
    data.add_db_arc(0, Arc::clone(&user_db));

    let mut pk_ft = FieldType::new(TypeLonglong);
    pk_ft.add_flag(PriKeyFlag);
    let col_id = Arc::new(ColumnInfo {
        id: 1,
        name: CIStr::new("id"),
        offset: 0,
        field_type: pk_ft,
        state: StatePublic,
        ..ColumnInfo::default()
    });

    let sys_tbl_info = Arc::new(TableInfo {
        id: 10,
        dbid: 1,
        name: CIStr::new("stats_meta"),
        columns: Some(vec![Arc::clone(&col_id)]),
        pk_is_handle: true,
        state: StatePublic,
        temp_table_type: TempTableNone,
        ..TableInfo::default()
    });
    let user_tbl_info = Arc::new(TableInfo {
        id: 20,
        dbid: 2,
        name: CIStr::new("sbtest1"),
        columns: Some(vec![Arc::clone(&col_id)]),
        indices: Some(vec![Arc::new(IndexInfo {
            id: 1,
            name: CIStr::new("k_1"),
            columns: Some(vec![IndexColumn {
                name: CIStr::new("id"),
                offset: 0,
                length: -1,
                ..IndexColumn::default()
            }]),
            state: StatePublic,
            ..IndexInfo::default()
        })]),
        pk_is_handle: true,
        state: StatePublic,
        temp_table_type: TempTableNone,
        ..TableInfo::default()
    });
    let temp_tbl_info = Arc::new(TableInfo {
        id: 30,
        dbid: 2,
        name: CIStr::new("tmp_t"),
        columns: Some(vec![Arc::clone(&col_id)]),
        pk_is_handle: true,
        state: StatePublic,
        temp_table_type: TempTableLocal,
        ..TableInfo::default()
    });

    data.add(
        TableItem {
            db_name: CIStr::new("mysql"),
            db_id: 1,
            table_name: CIStr::new("stats_meta"),
            table_id: 10,
            schema_version: 0,
            tomb: false,
        },
        table_from_meta(Default::default(), Arc::clone(&sys_tbl_info)).unwrap(),
    );
    data.add(
        TableItem {
            db_name: CIStr::new("sbtest"),
            db_id: 2,
            table_name: CIStr::new("sbtest1"),
            table_id: 20,
            schema_version: 0,
            tomb: false,
        },
        table_from_meta(Default::default(), Arc::clone(&user_tbl_info)).unwrap(),
    );

    let is = Arc::new(new_info_schema_v2(None, None, data));
    let is_provider = {
        let is = Arc::clone(&is);
        Arc::new(move || Some(Arc::clone(&is)))
    };

    let handle = new_handle(
        Duration::from_secs(3),
        Arc::new(EmptyStorageReader),
        Some(is_provider),
    )
    .expect("new_handle");

    // System table returns pseudo but is NOT cached; dbID 1 is recorded in systemDBIDCache.
    let sys_stats = handle.get_physical_table_stats(10, &sys_tbl_info);
    assert!(sys_stats.pseudo);
    assert!(handle.get_non_pseudo_physical_table_stats(10).is_none());
    assert_eq!(handle.get_system_db_id_cache_len_for_test(), 1);

    // Temp table returns pseudo and is NOT cached.
    let tmp_stats = handle.get_physical_table_stats(30, &temp_tbl_info);
    assert!(tmp_stats.pseudo);
    assert!(handle.get_non_pseudo_physical_table_stats(30).is_none());

    // User table returns pseudo AND caches it.
    let user_stats = handle.get_physical_table_stats(20, &user_tbl_info);
    assert!(user_stats.pseudo);
    assert!(handle.get_non_pseudo_physical_table_stats(20).is_some());

    // CleanFakeItemsForShowHistInFlights drops items for non-existent tables.
    AsyncLoadHistogramNeededItems.clear();
    let missing_item = TableItemID {
        table_id: 99999,
        id: 1,
        is_index: false,
        is_sync_load_failed: false,
    };
    AsyncLoadHistogramNeededItems.insert(missing_item.clone(), true);
    let kept = clean_fake_items_for_show_hist_in_flights(handle.stats_cache());
    assert_eq!(kept, 0);
    assert_eq!(AsyncLoadHistogramNeededItems.length(), 0);

    // Pseudo table helper smoke check and handle.clear() resets systemDBIDCache.
    let _ = pseudo_table(&user_tbl_info, false, false);
    handle.clear();
    assert_eq!(handle.get_system_db_id_cache_len_for_test(), 0);
    handle.close();
}

fn make_v2_table_with_retained_skeleton_cost(
    table_id: i64,
    version: u64,
    num_buckets: usize,
) -> Arc<Table> {
    let base = make_loaded_table(table_id, version, num_buckets);
    let mut tbl = base.copy();
    // Version2 column with CMSketch: Column::drop_unnecessary_data retains CMSketch for stats_ver >= 2.
    if let Some(col_arc) = tbl.get_col(1) {
        let mut col = (**col_arc).clone();
        col.cm_sketch = Some(Arc::new(new_cm_sketch(5, 256)));
        tbl.set_col(1, Arc::new(col));
    }
    // InitStats-style pre-allocated AllEvicted index histogram: HistColl::drop_evicted skips it.
    let blob_tp = Arc::new(FieldType::new(TypeBlob));
    let mut idx2_hg = new_histogram(2, 100, 0, version, blob_tp, 16, 0);
    let lo = new_bytes_datum(vec![0x01; 8]);
    let hi = new_bytes_datum(vec![0x02; 8]);
    idx2_hg.append_bucket_with_ndv(&lo, &hi, 100, 2, 10);
    let mut idx2 = Index::with_histogram(idx2_hg);
    idx2.physical_id = table_id;
    idx2.info = Some(Arc::new(IndexInfo {
        id: 2,
        name: CIStr::new("idx2_evicted"),
        state: StatePublic,
        ..IndexInfo::default()
    }));
    idx2.stats_ver = 2;
    idx2.stats_loaded_status = new_stats_all_evicted_status();
    tbl.set_idx(2, Arc::new(idx2));
    Arc::new(tbl)
}

fn tracked_sum(cache: &tidb_statistics::handle::cache::StatsCache) -> i64 {
    cache
        .values()
        .iter()
        .map(|t| t.memory_usage().total_tracking_mem_usage())
        .sum()
}

#[test]
fn lfu_reinsert_evicted_and_rejected_skeleton_cost_stays_exact() {
    let t1 = make_v2_table_with_retained_skeleton_cost(1, 10, 16);
    let t2 = make_v2_table_with_retained_skeleton_cost(2, 20, 16);
    let oversized = make_v2_table_with_retained_skeleton_cost(3, 30, 128);

    // Confirm post-eviction skeleton retains strictly positive tracked memory.
    let mut probe = t1.copy();
    probe.drop_evicted();
    let skeleton_cost = probe.memory_usage().total_tracking_mem_usage();
    let full_cost = t1.memory_usage().total_tracking_mem_usage();
    assert!(
        skeleton_cost > 0 && skeleton_cost < full_cost,
        "expected 0 < skeleton_cost ({skeleton_cost}) < full_cost ({full_cost})"
    );
    let oversized_cost = oversized.memory_usage().total_tracking_mem_usage();
    assert!(oversized_cost > full_cost + full_cost / 2);

    // Quota fits one full table, forcing eviction on second table and rejection on `oversized`.
    let cap = full_cost + full_cost / 2;
    let cache = new_lfu_stats_cache(cap).expect("new_lfu_stats_cache");

    // Repeated evict -> re-put -> evict cycles must never leak skeleton cost.
    cache.put(1, Arc::clone(&t1));
    assert_eq!(cache.cost(), tracked_sum(&cache));
    for round in 0..8u64 {
        cache.put(
            2,
            make_v2_table_with_retained_skeleton_cost(2, 20 + round, 16),
        );
        assert_eq!(cache.cost(), tracked_sum(&cache));
        assert!(!cache.get(1).unwrap().get_col(1).unwrap().is_full_load());

        cache.put(
            1,
            make_v2_table_with_retained_skeleton_cost(1, 30 + round, 16),
        );
        assert_eq!(cache.cost(), tracked_sum(&cache));
        assert!(!cache.get(2).unwrap().get_col(1).unwrap().is_full_load());
    }

    // Repeated rejection -> re-put (still oversized) -> re-put (now fits) cycles.
    for round in 0..4u64 {
        cache.put(
            3,
            make_v2_table_with_retained_skeleton_cost(3, 100 + round, 128),
        );
        assert_eq!(cache.cost(), tracked_sum(&cache));
        assert!(!cache.get(3).unwrap().get_col(1).unwrap().is_full_load());
    }
    cache.put(3, make_v2_table_with_retained_skeleton_cost(3, 200, 16));
    assert_eq!(cache.cost(), tracked_sum(&cache));
    assert!(cache.get(3).unwrap().get_col(1).unwrap().is_full_load());

    // Delete both evicted skeletons and resident entries; final cost must return to 0.
    cache.update(&[], &[1], false);
    assert_eq!(cache.cost(), tracked_sum(&cache));
    cache.update(&[], &[2], false);
    assert_eq!(cache.cost(), tracked_sum(&cache));
    cache.update(&[], &[3], false);
    assert_eq!(cache.cost(), 0);
    assert_eq!(tracked_sum(&cache), 0);
    let _ = t2;
    cache.close();
}

#[tokio::test]
async fn handle_init_stats_done_is_sticky_latch() {
    let handle =
        new_handle(Duration::from_secs(3), Arc::new(EmptyStorageReader), None).expect("new_handle");
    assert!(!handle.is_init_stats_done());

    let h_waiter = Arc::clone(&handle);
    let waiter = tokio::spawn(async move {
        h_waiter.wait_init_stats_done().await;
    });
    tokio::task::yield_now().await;
    handle.mark_init_stats_done();
    assert!(handle.is_init_stats_done());
    tokio::time::timeout(Duration::from_secs(1), waiter)
        .await
        .expect("pre-registered waiter timed out")
        .expect("waiter task panicked");

    // Subsequent callers after completion must return immediately without blocking.
    for _ in 0..3 {
        tokio::time::timeout(Duration::from_secs(1), handle.wait_init_stats_done())
            .await
            .expect("post-completion wait_init_stats_done hung");
    }
    handle.close();
}

#[test]
fn stats_sample_logger_isolates_level_and_message() {
    use tidb_base::structured_log::LogLevel;
    let sampler = handle_logutil::stats_sample_logger();
    let msg_a = "vs2_06a_sampler_test_msg_a";
    let msg_b = "vs2_06a_sampler_test_msg_b";

    // First emit succeeds, immediate repeat for same (level, msg) is suppressed.
    assert!(sampler.should_emit(LogLevel::Info, msg_a));
    assert!(!sampler.should_emit(LogLevel::Info, msg_a));
    // Distinct message and distinct level are NOT suppressed by (Info, msg_a).
    assert!(sampler.should_emit(LogLevel::Error, msg_b));
    assert!(sampler.should_emit(LogLevel::Error, msg_a));
}
// ---------------------------------------------------------------------------------------------
// VS2-06b syncload unit tests (singleflight dedup, retry, timeout, drop guard, TimeoutItemsCh)

struct CountingSyncLoadReader {
    hist_reads: Arc<std::sync::atomic::AtomicUsize>,
    delay: Duration,
    fail_always: bool,
    /// When set, every histogram read waits for a task spawned on this runtime, modelling a KV
    /// read whose I/O is driven by the data-plane runtime that also runs the planning sessions.
    io_runtime: Option<tokio::runtime::Handle>,
}

struct CountingSyncLoadSnap {
    hist_reads: Arc<std::sync::atomic::AtomicUsize>,
    delay: Duration,
    fail_always: bool,
    io_runtime: Option<tokio::runtime::Handle>,
}

#[async_trait]
impl StatsStorageReader for CountingSyncLoadReader {
    async fn open_snapshot(
        &self,
        _snapshot_ts: Option<u64>,
    ) -> Result<Arc<dyn StatsReadSnapshot>, Error> {
        Ok(Arc::new(CountingSyncLoadSnap {
            hist_reads: Arc::clone(&self.hist_reads),
            delay: self.delay,
            fail_always: self.fail_always,
            io_runtime: self.io_runtime.clone(),
        }))
    }
}

#[async_trait]
impl StatsReadSnapshot for CountingSyncLoadSnap {
    fn snapshot_ts(&self) -> u64 {
        100
    }
    async fn read_stats_meta_all(&self) -> Result<Vec<StatsMetaRow>, Error> {
        Ok(vec![StatsMetaRow {
            version: 100,
            table_id: 500,
            modify_count: 0,
            count: 10_000,
            snapshot: 100,
            last_stats_histograms_version: Some(100),
        }])
    }
    async fn read_stats_meta_since(
        &self,
        _last_version: u64,
        _table_ids: Option<&[i64]>,
    ) -> Result<Vec<StatsMetaRow>, Error> {
        Ok(Vec::new())
    }
    async fn read_stats_meta_by_table_id(
        &self,
        _table_id: i64,
    ) -> Result<Option<StatsMetaRow>, Error> {
        Ok(None)
    }
    async fn read_stats_histograms(
        &self,
        _tid_range: Option<(i64, i64)>,
    ) -> Result<Vec<StatsHistogramRow>, Error> {
        Ok(vec![StatsHistogramRow {
            table_id: 500,
            is_index: 0,
            hist_id: 1,
            distinct_count: 500,
            version: 100,
            null_count: 0,
            cm_sketch: Vec::new(),
            tot_col_size: 80_000,
            stats_ver: 2,
            correlation: 0.5,
            flag: 1,
            last_analyze_pos: None,
        }])
    }
    async fn read_stats_histograms_by_table_id(
        &self,
        _table_id: i64,
    ) -> Result<Vec<StatsHistogramRow>, Error> {
        Ok(Vec::new())
    }
    async fn read_stats_histogram_meta(
        &self,
        table_id: i64,
        is_index: i64,
        hist_id: i64,
    ) -> Result<Option<StatsHistogramRow>, Error> {
        self.hist_reads
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        if !self.delay.is_zero() {
            tokio::time::sleep(self.delay).await;
        }
        if let Some(io) = &self.io_runtime {
            io.spawn(async {}).await.expect("io task panicked");
        }
        if self.fail_always {
            return Err(tidb_base::errors::new("injected storage error"));
        }
        if table_id == 500 && is_index == 0 && hist_id == 1 {
            return Ok(Some(StatsHistogramRow {
                table_id: 500,
                is_index: 0,
                hist_id: 1,
                distinct_count: 500,
                version: 100,
                null_count: 0,
                cm_sketch: Vec::new(),
                tot_col_size: 80_000,
                stats_ver: 2,
                correlation: 0.5,
                flag: 1,
                last_analyze_pos: None,
            }));
        }
        Ok(None)
    }
    async fn read_stats_histogram_exists(
        &self,
        _table_id: i64,
        _is_index: i64,
        _hist_id: Option<i64>,
    ) -> Result<bool, Error> {
        Ok(true)
    }
    async fn read_stats_buckets_for_indexes(
        &self,
        _tid_range: Option<(i64, i64)>,
    ) -> Result<Vec<StatsBucketRow>, Error> {
        Ok(Vec::new())
    }
    async fn read_stats_buckets(
        &self,
        table_id: i64,
        is_index: i64,
        hist_id: i64,
        _priority: isize,
    ) -> Result<Vec<StatsBucketRow>, Error> {
        if table_id == 500 && is_index == 0 && hist_id == 1 {
            return Ok(vec![StatsBucketRow {
                table_id: 500,
                is_index: 0,
                hist_id: 1,
                bucket_id: 0,
                count: 5000,
                repeats: 10,
                lower_bound: Some(b"1".to_vec()),
                upper_bound: b"100".to_vec(),
                ndv: 100,
            }]);
        }
        Ok(Vec::new())
    }
    async fn read_stats_top_n_for_indexes(
        &self,
        _tid_range: Option<(i64, i64)>,
    ) -> Result<Vec<StatsTopNRow>, Error> {
        Ok(Vec::new())
    }
    async fn read_stats_top_n(
        &self,
        table_id: i64,
        is_index: i64,
        hist_id: i64,
    ) -> Result<Vec<StatsTopNRow>, Error> {
        if table_id == 500 && is_index == 0 && hist_id == 1 {
            let mut val = Vec::new();
            tidb_codec::number::encode_int(&mut val, 42);
            return Ok(vec![StatsTopNRow {
                table_id: 500,
                is_index: 0,
                hist_id: 1,
                value: val,
                count: 2500,
            }]);
        }
        Ok(Vec::new())
    }
    async fn read_stats_fm_sketch_all(&self) -> Result<Vec<StatsFMSketchRow>, Error> {
        Ok(Vec::new())
    }
    async fn read_stats_fm_sketch(
        &self,
        _table_id: i64,
        _is_index: i64,
        _hist_id: i64,
    ) -> Result<Option<Vec<u8>>, Error> {
        Ok(None)
    }
    async fn read_stats_extended(
        &self,
        _table_id: i64,
        _last_version: u64,
    ) -> Result<Vec<StatsExtendedRow>, Error> {
        Ok(Vec::new())
    }
}

fn syncload_test_info_schema() -> Arc<tidb_infoschema::InfoSchemaV2> {
    let data = new_data();
    let db = DBInfo {
        id: 2,
        name: CIStr::new("test"),
        state: StatePublic,
        ..Default::default()
    };
    let col_info = Arc::new(ColumnInfo {
        id: 1,
        name: CIStr::new("k"),
        offset: 0,
        field_type: FieldType::new(TypeLonglong),
        state: StatePublic,
        ..Default::default()
    });
    let tbl_info = Arc::new(TableInfo {
        id: 500,
        dbid: 2,
        name: CIStr::new("t"),
        columns: Some(vec![col_info]),
        state: StatePublic,
        ..Default::default()
    });
    data.add(
        TableItem {
            db_name: CIStr::new("test"),
            db_id: 2,
            table_name: CIStr::new("t"),
            table_id: 500,
            schema_version: 0,
            tomb: false,
        },
        table_from_meta(Default::default(), tbl_info).unwrap(),
    );
    data.add_db(0, db);
    Arc::new(new_info_schema_v2(None, None, data))
}

#[test]
fn syncload_concurrency_by_cpu_and_singleflight_dedup() {
    use tidb_model::StatsLoadItem;
    use tidb_sessionctx::stmtctx::new_stmt_ctx;
    use tidb_statistics::handle::syncload::get_sync_load_concurrency_by_cpu;

    let conc = get_sync_load_concurrency_by_cpu();
    assert!(matches!(conc, 5 | 6 | 8 | 10), "unexpected conc={conc}");

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();

    let reads = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let reader = Arc::new(CountingSyncLoadReader {
        hist_reads: Arc::clone(&reads),
        delay: Duration::from_millis(40),
        fail_always: false,
        io_runtime: None,
    });
    let is = syncload_test_info_schema();
    let is_provider = {
        let is = Arc::clone(&is);
        Arc::new(move || Some(Arc::clone(&is)))
    };
    let handle = new_handle(Duration::from_millis(50), reader, Some(is_provider)).unwrap();

    rt.block_on(async {
        handle.init_stats_lite().await.unwrap();
    });
    let old_snap = handle.get_non_pseudo_physical_table_stats(500).unwrap();
    assert!(old_snap.get_col(1).is_none());

    let (exit_tx, exit_rx) = tokio::sync::watch::channel(false);
    let worker_handle = {
        let h = Arc::clone(&handle);
        rt.spawn(async move {
            h.sub_load_worker(exit_rx).await;
        })
    };

    let item = StatsLoadItem {
        table_item_id: TableItemID {
            table_id: 500,
            id: 1,
            is_index: false,
            is_sync_load_failed: false,
        },
        full_load: true,
    };

    // Fire two concurrent SendLoadRequests for the exact same item: singleflight must dedup!
    let mut sc1 = new_stmt_ctx();
    let mut sc2 = new_stmt_ctx();
    handle
        .send_load_requests(
            &mut sc1,
            std::slice::from_ref(&item),
            Duration::from_secs(2),
        )
        .unwrap();
    handle
        .send_load_requests(
            &mut sc2,
            std::slice::from_ref(&item),
            Duration::from_secs(2),
        )
        .unwrap();

    handle.sync_wait_stats_load(&mut sc1).unwrap();
    handle.sync_wait_stats_load(&mut sc2).unwrap();

    // Only ONE backend storage read happened despite two callers!
    assert_eq!(reads.load(std::sync::atomic::Ordering::SeqCst), 1);
    assert!(sc1.stats_load_needed_items.is_empty());
    assert!(sc2.stats_load_needed_items.is_empty());

    // N13 immutability: old Arc<Table> snapshot untouched; new cache entry has full histogram + TopN!
    assert!(old_snap.get_col(1).is_none());
    let new_snap = handle.get_non_pseudo_physical_table_stats(500).unwrap();
    let col1 = new_snap.get_col(1).expect("col 1 loaded");
    assert!(col1.is_full_load());
    assert_eq!(col1.histogram.len(), 1);
    assert_eq!(col1.top_n.as_ref().unwrap().top_n().len(), 1);
    assert_eq!(col1.top_n.as_ref().unwrap().top_n()[0].count, 2500);

    exit_tx.send_replace(true);
    handle.close();
    rt.block_on(worker_handle).unwrap();
}

#[test]
fn syncload_retry_timeout_and_drop_guard_cleanup() {
    use tidb_model::StatsLoadItem;
    use tidb_sessionctx::stmtctx::new_stmt_ctx;
    use tidb_statistics::handle::syncload::{NeededItemTask, RETRY_COUNT};

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();

    let reads = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let reader = Arc::new(CountingSyncLoadReader {
        hist_reads: Arc::clone(&reads),
        delay: Duration::ZERO,
        fail_always: true,
        io_runtime: None,
    });
    let is = syncload_test_info_schema();
    let is_provider = {
        let is = Arc::clone(&is);
        Arc::new(move || Some(Arc::clone(&is)))
    };
    let handle = new_handle(Duration::from_millis(10), reader, Some(is_provider)).unwrap();
    rt.block_on(async {
        handle.init_stats_lite().await.unwrap();
    });

    let item = StatsLoadItem {
        table_item_id: TableItemID {
            table_id: 500,
            id: 1,
            is_index: false,
            is_sync_load_failed: false,
        },
        full_load: true,
    };

    // 1a. Slow/unserved leader group: per-group deadline fires at or before statement timeout,
    //     resolving to "sync load took too long to return", which SyncWaitStatsLoad logs and
    //     returns Ok(()) (matching Go statsSyncLoad.SendLoadRequests DoChan timer semantics).
    let captured = install_capturing_logger();
    let log_start = captured.len();
    let mut sc_group_timeout = new_stmt_ctx();
    let before_timeouts = tidb_metrics::sync_load_timeout_total();
    handle
        .send_load_requests(
            &mut sc_group_timeout,
            std::slice::from_ref(&item),
            Duration::from_millis(20),
        )
        .unwrap();
    handle
        .sync_wait_stats_load(&mut sc_group_timeout)
        .expect("per-group timeout logs and returns Ok(()), matching Go DoChan");
    assert_eq!(
        tidb_metrics::sync_load_timeout_total(),
        before_timeouts,
        "per-group timeout must not increment SyncLoadTimeoutCounter"
    );
    assert!(
        sc_group_timeout.stats_load_needed_items.is_empty(),
        "drop guard must clear needed items"
    );
    assert!(
        sc_group_timeout.stats_load_result_ch.is_empty(),
        "drop guard must clear result waiters"
    );
    let logs = captured.since(log_start);
    assert!(
        logs.iter().any(|(msg, fields)| {
            msg == "SyncWaitStatsLoad meets error"
                && fields.contains("sync load took too long to return")
        }),
        "expected SyncWaitStatsLoad group-timeout warning, got: {logs:?}"
    );

    // 1b. Follower joining an active longer-timeout group with a strictly shorter statement
    //     timeout: SyncWaitStatsLoad's own timer fires first, returning "sync load stats timeout",
    //     incrementing SyncLoadTimeoutCounter, and clearing sc via drop guard.
    let mut sc_leader_long = new_stmt_ctx();
    handle
        .send_load_requests(
            &mut sc_leader_long,
            std::slice::from_ref(&item),
            Duration::from_secs(5),
        )
        .unwrap();
    let mut sc_follower_short = new_stmt_ctx();
    handle
        .send_load_requests(
            &mut sc_follower_short,
            std::slice::from_ref(&item),
            Duration::from_millis(15),
        )
        .unwrap();
    let err = handle
        .sync_wait_stats_load(&mut sc_follower_short)
        .unwrap_err();
    assert!(
        err.to_string().contains("sync load stats timeout"),
        "unexpected err: {err}"
    );
    assert!(tidb_metrics::sync_load_timeout_total() > before_timeouts);
    assert!(
        sc_follower_short.stats_load_needed_items.is_empty(),
        "drop guard must clear needed items on timeout"
    );
    assert!(
        sc_follower_short.stats_load_result_ch.is_empty(),
        "drop guard must clear result waiters on timeout"
    );

    // 2. AppendNeededItem + HandleOneTask retries up to RETRY_COUNT times (3 total attempts)
    //    and delivers StatsLoadResult with error on final exhaustion.
    let (_exit_tx, mut exit_rx) = tokio::sync::watch::channel(false);
    let (task, waiter) =
        NeededItemTask::new(item, std::time::Instant::now() + Duration::from_secs(5));
    handle
        .append_needed_item(task, Duration::from_secs(1))
        .unwrap();

    rt.block_on(async {
        // First drain skips/demotes the earlier tasks from steps 1a/1b and processes our fresh
        // task from step 2 until retry exhaustion.
        let mut cur: Option<NeededItemTask> = None;
        let mut attempts = 0usize;
        loop {
            let (next_task, err) = handle.handle_one_task(cur, &mut exit_rx).await;
            let cur_is_step2 = waiter.is_completed()
                || next_task
                    .as_ref()
                    .is_some_and(|t| Arc::ptr_eq(&t.result_waiter, &waiter));
            if cur_is_step2 {
                attempts += 1;
            }
            if next_task.is_none() {
                assert!(
                    err.is_none(),
                    "final exhausted attempt returns (None, None)"
                );
                if waiter.is_completed() {
                    break;
                }
                cur = None;
                continue;
            }
            cur = next_task;
            assert!(attempts <= RETRY_COUNT + 1);
        }
        assert_eq!(attempts, RETRY_COUNT + 1);
    });
    let res = waiter
        .wait_timeout(Duration::from_secs(1))
        .expect("waiter completed")
        .expect("Ok(StatsLoadResult)");
    assert!(res.has_error());
    assert!(String::from_utf8_lossy(&res.error_msg()).contains("injected storage error"));
    handle.close();
}

/// Planning sessions run on a multi-thread data-plane runtime with `N` workers. When more than
/// `N` of them wait for the same sync load at once, the wait must not block the workers in a way
/// that stops the load itself (whose I/O needs that runtime) from making progress: every waiter
/// must see the loaded stats well before `tidb_stats_load_sync_wait` expires, as in Go where a
/// waiting goroutine does not hold an OS thread.
#[test]
fn syncload_concurrent_waits_do_not_starve_the_data_plane_runtime() {
    use tidb_model::StatsLoadItem;
    use tidb_sessionctx::stmtctx::new_stmt_ctx;

    const WORKERS: usize = 2;
    const WAITERS: usize = 6;
    let sync_wait = Duration::from_millis(1500);

    let control_rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let data_rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(WORKERS)
        .enable_all()
        .build()
        .unwrap();

    let reads = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let reader = Arc::new(CountingSyncLoadReader {
        hist_reads: Arc::clone(&reads),
        delay: Duration::ZERO,
        fail_always: false,
        io_runtime: Some(data_rt.handle().clone()),
    });
    let is = syncload_test_info_schema();
    let is_provider = {
        let is = Arc::clone(&is);
        Arc::new(move || Some(Arc::clone(&is)))
    };
    let handle = new_handle(Duration::from_millis(50), reader, Some(is_provider)).unwrap();
    control_rt.block_on(async {
        handle.init_stats_lite().await.unwrap();
    });
    assert!(
        handle
            .get_non_pseudo_physical_table_stats(500)
            .unwrap()
            .get_col(1)
            .is_none()
    );

    let (exit_tx, exit_rx) = tokio::sync::watch::channel(false);
    let worker_handle = {
        let h = Arc::clone(&handle);
        control_rt.spawn(async move {
            h.sub_load_worker(exit_rx).await;
        })
    };

    let item = StatsLoadItem {
        table_item_id: TableItemID {
            table_id: 500,
            id: 1,
            is_index: false,
            is_sync_load_failed: false,
        },
        full_load: true,
    };
    // All waiters start together, as concurrent statements do at cold start.
    let start_gate = Arc::new(std::sync::Barrier::new(WAITERS + 1));
    let mut planners = Vec::with_capacity(WAITERS);
    for _ in 0..WAITERS {
        let h = Arc::clone(&handle);
        let item = item.clone();
        let gate = Arc::clone(&start_gate);
        planners.push(std::thread::spawn({
            let data = data_rt.handle().clone();
            move || {
                gate.wait();
                data.block_on(data.spawn(async move {
                    let started = std::time::Instant::now();
                    let mut sc = new_stmt_ctx();
                    h.send_load_requests(&mut sc, std::slice::from_ref(&item), sync_wait)
                        .unwrap();
                    h.sync_wait_stats_load(&mut sc).unwrap();
                    let loaded = h
                        .get_non_pseudo_physical_table_stats(500)
                        .and_then(|t| t.get_col(1).map(|c| c.is_full_load()))
                        .unwrap_or(false);
                    (loaded, started.elapsed())
                }))
                .unwrap()
            }
        }));
    }
    start_gate.wait();
    let results: Vec<(bool, Duration)> = planners.into_iter().map(|t| t.join().unwrap()).collect();
    for (i, (loaded, elapsed)) in results.iter().enumerate() {
        println!("waiter {i}: stats loaded = {loaded}, waited {elapsed:?}");
    }
    let starved = results
        .iter()
        .filter(|(loaded, elapsed)| !loaded || *elapsed >= sync_wait / 2)
        .count();
    assert_eq!(
        starved, 0,
        "{starved} of {WAITERS} waiters on a {WORKERS}-worker runtime did not get the stats \
         promptly (sync wait {sync_wait:?}): {results:?}"
    );
    assert_eq!(reads.load(std::sync::atomic::Ordering::SeqCst), 1);

    exit_tx.send_replace(true);
    handle.close();
    control_rt.block_on(worker_handle).unwrap();
}

/// Under `--runtime-topology no-steal` each session runs on a current-thread runtime, where
/// `tokio::task::block_in_place` is not allowed: the sync-load wait must still work there
/// (bounded blocking wait, no panic).
#[test]
fn syncload_wait_on_current_thread_runtime_does_not_panic() {
    use tidb_model::StatsLoadItem;
    use tidb_sessionctx::stmtctx::new_stmt_ctx;

    let control_rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let reads = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let reader = Arc::new(CountingSyncLoadReader {
        hist_reads: Arc::clone(&reads),
        delay: Duration::ZERO,
        fail_always: false,
        io_runtime: None,
    });
    let is = syncload_test_info_schema();
    let is_provider = {
        let is = Arc::clone(&is);
        Arc::new(move || Some(Arc::clone(&is)))
    };
    let handle = new_handle(Duration::from_millis(50), reader, Some(is_provider)).unwrap();
    control_rt.block_on(async {
        handle.init_stats_lite().await.unwrap();
    });
    let (exit_tx, exit_rx) = tokio::sync::watch::channel(false);
    let worker_handle = {
        let h = Arc::clone(&handle);
        control_rt.spawn(async move {
            h.sub_load_worker(exit_rx).await;
        })
    };

    let item = StatsLoadItem {
        table_item_id: TableItemID {
            table_id: 500,
            id: 1,
            is_index: false,
            is_sync_load_failed: false,
        },
        full_load: true,
    };
    let session_rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let loaded = session_rt.block_on(async {
        let mut sc = new_stmt_ctx();
        handle
            .send_load_requests(&mut sc, std::slice::from_ref(&item), Duration::from_secs(2))
            .unwrap();
        handle.sync_wait_stats_load(&mut sc).unwrap();
        handle
            .get_non_pseudo_physical_table_stats(500)
            .and_then(|t| t.get_col(1).map(|c| c.is_full_load()))
            .unwrap_or(false)
    });
    assert!(loaded);

    exit_tx.send_replace(true);
    handle.close();
    control_rt.block_on(worker_handle).unwrap();
}

struct CapturingLogger {
    records: std::sync::Mutex<Vec<(String, String)>>,
}

impl CapturingLogger {
    fn len(&self) -> usize {
        self.records.lock().unwrap().len()
    }
    fn since(&self, start: usize) -> Vec<(String, String)> {
        let guard = self.records.lock().unwrap();
        guard[start.min(guard.len())..].to_vec()
    }
}

impl tidb_base::structured_log::StructuredLogger for CapturingLogger {
    fn enabled(
        &self,
        _target: tidb_base::structured_log::LogTarget,
        _level: tidb_base::structured_log::LogLevel,
    ) -> bool {
        true
    }
    fn level(&self) -> tidb_base::structured_log::LogLevel {
        tidb_base::structured_log::LogLevel::Debug
    }
    fn log(&self, record: &tidb_base::structured_log::LogRecord<'_>) {
        let fields = record
            .fields
            .iter()
            .map(|f| format!("{}={:?}", f.key, f.value))
            .collect::<Vec<_>>()
            .join(", ");
        self.records
            .lock()
            .unwrap()
            .push((record.msg.to_owned(), fields));
    }
    fn sync(&self) -> std::io::Result<()> {
        Ok(())
    }
}

fn install_capturing_logger() -> &'static CapturingLogger {
    static LOGGER: std::sync::OnceLock<CapturingLogger> = std::sync::OnceLock::new();
    let logger = LOGGER.get_or_init(|| CapturingLogger {
        records: std::sync::Mutex::new(Vec::new()),
    });
    let _ = tidb_base::structured_log::register_logger(logger);
    logger
}

struct PartialFailInitSnapshot;

#[async_trait]
impl StatsReadSnapshot for PartialFailInitSnapshot {
    fn snapshot_ts(&self) -> u64 {
        42
    }
    async fn read_stats_meta_all(&self) -> Result<Vec<StatsMetaRow>, Error> {
        Ok(vec![
            StatsMetaRow {
                version: 100,
                table_id: 10,
                modify_count: 0,
                count: 500,
                snapshot: 0,
                last_stats_histograms_version: Some(100),
            },
            StatsMetaRow {
                version: 100,
                table_id: 1100,
                modify_count: 0,
                count: 500,
                snapshot: 0,
                last_stats_histograms_version: Some(100),
            },
        ])
    }
    async fn read_stats_meta_since(
        &self,
        _last_version: u64,
        _table_ids: Option<&[i64]>,
    ) -> Result<Vec<StatsMetaRow>, Error> {
        Ok(Vec::new())
    }
    async fn read_stats_meta_by_table_id(
        &self,
        _table_id: i64,
    ) -> Result<Option<StatsMetaRow>, Error> {
        Ok(None)
    }
    async fn read_stats_histograms(
        &self,
        tid_range: Option<(i64, i64)>,
    ) -> Result<Vec<StatsHistogramRow>, Error> {
        if let Some((start, _end)) = tid_range
            && start >= 500
        {
            return Err(tidb_base::errors::new("injected histogram page failure"));
        }
        Ok(vec![StatsHistogramRow {
            table_id: 10,
            is_index: 1,
            hist_id: 1,
            distinct_count: 100,
            version: 100,
            null_count: 0,
            cm_sketch: Vec::new(),
            tot_col_size: 0,
            stats_ver: 2,
            correlation: 0.0,
            flag: 1,
            last_analyze_pos: None,
        }])
    }
    async fn read_stats_histograms_by_table_id(
        &self,
        _table_id: i64,
    ) -> Result<Vec<StatsHistogramRow>, Error> {
        Ok(Vec::new())
    }
    async fn read_stats_histogram_meta(
        &self,
        _table_id: i64,
        _is_index: i64,
        _hist_id: i64,
    ) -> Result<Option<StatsHistogramRow>, Error> {
        Ok(None)
    }
    async fn read_stats_histogram_exists(
        &self,
        _table_id: i64,
        _is_index: i64,
        _hist_id: Option<i64>,
    ) -> Result<bool, Error> {
        Ok(false)
    }
    async fn read_stats_buckets_for_indexes(
        &self,
        tid_range: Option<(i64, i64)>,
    ) -> Result<Vec<StatsBucketRow>, Error> {
        if let Some((start, _end)) = tid_range
            && start >= 500
        {
            return Err(tidb_base::errors::new("injected bucket page failure"));
        }
        Ok(vec![StatsBucketRow {
            table_id: 10,
            is_index: 1,
            hist_id: 1,
            bucket_id: 0,
            count: 500,
            repeats: 5,
            lower_bound: Some(vec![0x01, 0x01]),
            upper_bound: vec![0x01, 0x10],
            ndv: 100,
        }])
    }
    async fn read_stats_buckets(
        &self,
        _table_id: i64,
        _is_index: i64,
        _hist_id: i64,
        _priority: isize,
    ) -> Result<Vec<StatsBucketRow>, Error> {
        Ok(Vec::new())
    }
    async fn read_stats_top_n_for_indexes(
        &self,
        tid_range: Option<(i64, i64)>,
    ) -> Result<Vec<StatsTopNRow>, Error> {
        if let Some((start, _end)) = tid_range
            && start >= 500
        {
            return Err(tidb_base::errors::new("injected topn page failure"));
        }
        Ok(vec![StatsTopNRow {
            table_id: 10,
            is_index: 1,
            hist_id: 1,
            value: vec![0x01, 0x05],
            count: 50,
        }])
    }
    async fn read_stats_top_n(
        &self,
        _table_id: i64,
        _is_index: i64,
        _hist_id: i64,
    ) -> Result<Vec<StatsTopNRow>, Error> {
        Ok(Vec::new())
    }
    async fn read_stats_fm_sketch_all(&self) -> Result<Vec<StatsFMSketchRow>, Error> {
        Ok(Vec::new())
    }
    async fn read_stats_fm_sketch(
        &self,
        _table_id: i64,
        _is_index: i64,
        _hist_id: i64,
    ) -> Result<Option<Vec<u8>>, Error> {
        Ok(None)
    }
    async fn read_stats_extended(
        &self,
        _table_id: i64,
        _last_version: u64,
    ) -> Result<Vec<StatsExtendedRow>, Error> {
        Ok(Vec::new())
    }
}

struct PartialFailInitReader;

#[async_trait]
impl StatsStorageReader for PartialFailInitReader {
    async fn open_snapshot(
        &self,
        _snapshot_ts: Option<u64>,
    ) -> Result<Arc<dyn StatsReadSnapshot>, Error> {
        Ok(Arc::new(PartialFailInitSnapshot))
    }
}

#[test]
fn init_stats_concurrent_failed_page_logs_and_continues() {
    let captured = install_capturing_logger();
    let log_start = captured.len();

    let data = new_data();
    let db = DBInfo {
        id: 1,
        name: CIStr::new("test"),
        state: StatePublic,
        ..Default::default()
    };
    for tid in [10i64, 1100i64] {
        let mut tbl = TableInfo {
            id: tid,
            dbid: db.id,
            name: CIStr::new(&format!("t{tid}")),
            state: StatePublic,
            ..Default::default()
        };
        let mut ft = FieldType::new(TypeLonglong);
        ft.add_flag(PriKeyFlag);
        let col = Arc::new(ColumnInfo {
            id: 1,
            name: CIStr::new("id"),
            offset: 0,
            field_type: ft,
            state: StatePublic,
            ..Default::default()
        });
        let idx = Arc::new(IndexInfo {
            id: 1,
            name: CIStr::new("idx_id"),
            columns: Some(vec![IndexColumn {
                name: CIStr::new("id"),
                offset: 0,
                length: -1,
                use_changing_type: false,
            }]),
            state: StatePublic,
            ..Default::default()
        });
        tbl.columns = Some(vec![col]);
        tbl.indices = Some(vec![idx]);
        let tbl_ref = table_from_meta(Default::default(), Arc::new(tbl)).unwrap();
        data.add(
            TableItem {
                db_name: db.name.clone(),
                db_id: db.id,
                table_name: tbl_ref.meta().name.clone(),
                table_id: tid,
                schema_version: 0,
                tomb: false,
            },
            tbl_ref,
        );
    }
    data.add_db(0, db);
    let is = Arc::new(new_info_schema_v2(None, None, data));

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let handle = new_handle(
        Duration::from_secs(3),
        Arc::new(PartialFailInitReader),
        None,
    )
    .unwrap();
    let prev_conc = tidb_base::config::get_global_config()
        .performance
        .concurrently_init_stats;
    tidb_base::config::update_global(|c| c.performance.concurrently_init_stats = true);
    tidb_statistics::handle::bootstrap::reset_max_tid_record_for_test();
    let res = rt.block_on(handle.init_stats(&is));
    tidb_base::config::update_global(|c| c.performance.concurrently_init_stats = prev_conc);

    res.expect(
        "InitStats concurrent page failure must log and continue like Go RangeWorker.loadStats",
    );
    let tbl10 = handle
        .get_non_pseudo_physical_table_stats(10)
        .expect("healthy page table 10 must be loaded");
    let idx1 = tbl10.get_idx(1).expect("table 10 idx 1 histogram loaded");
    assert_eq!(idx1.histogram.len(), 1);
    assert_eq!(idx1.top_n.as_ref().unwrap().top_n().len(), 1);

    let logs = captured.since(log_start);
    assert!(
        logs.iter().any(|(msg, fields)| {
            msg == "load stats failed" && fields.contains("injected histogram page failure")
        }),
        "expected histogram page failure log, got: {logs:?}"
    );
    assert!(
        logs.iter().any(|(msg, fields)| {
            msg == "load stats failed" && fields.contains("injected topn page failure")
        }),
        "expected topn page failure log, got: {logs:?}"
    );
    assert!(
        logs.iter().any(|(msg, fields)| {
            msg == "load stats failed" && fields.contains("injected bucket page failure")
        }),
        "expected bucket page failure log, got: {logs:?}"
    );
    handle.close();
}

/// D16.1 PR-1: concurrent stress test for `StatsCacheImpl` + `Lfu` (`get` / `put` / `del` /
/// `replace_inner` / `clear` / `metrics`) ensuring no deadlock, no panic, and consistent cost.
#[test]
fn d161_stats_lfu_and_cache_impl_concurrent_stress() {
    use std::sync::Barrier;
    use tidb_statistics::handle::cache::new_stats_cache_impl_with_inner;

    let cache = new_stats_cache_impl_with_inner(
        new_lfu_stats_cache(5_000_000).expect("new_lfu_stats_cache"),
        None,
    );
    for tid in 1..=64i64 {
        cache.put(tid, make_v2_table_with_retained_skeleton_cost(tid, 1, 8));
    }

    let threads = 8usize;
    let barrier = Arc::new(Barrier::new(threads));
    let mut handles = Vec::with_capacity(threads);
    for t in 0..threads {
        let c = Arc::clone(&cache);
        let b = Arc::clone(&barrier);
        handles.push(std::thread::spawn(move || {
            b.wait();
            if t < 6 {
                for i in 0..4_000usize {
                    let tid = ((i + t * 7) % 64 + 1) as i64;
                    let _ = c.get(tid);
                    if i % 256 == 0 {
                        let _ = c.len();
                        let _ = c.mem_consumed();
                    }
                }
            } else if t == 6 {
                for i in 0..200usize {
                    let tid = ((i % 64) + 1) as i64;
                    c.put(
                        tid,
                        make_v2_table_with_retained_skeleton_cost(tid, (i + 2) as u64, 8),
                    );
                    if i % 25 == 0 {
                        c.load().update(&[], &[tid], false);
                    }
                }
            } else {
                for i in 0..16usize {
                    let fresh = new_lfu_stats_cache(5_000_000).expect("new_lfu_stats_cache");
                    for tid in 1..=64i64 {
                        fresh.put(
                            tid,
                            make_v2_table_with_retained_skeleton_cost(tid, (i + 10) as u64, 4),
                        );
                    }
                    c.replace_inner(fresh);
                    if i % 7 == 0 {
                        c.clear();
                    }
                    std::thread::yield_now();
                }
            }
        }));
    }
    for h in handles {
        h.join().expect("stress worker panicked");
    }

    let final_cache = new_lfu_stats_cache(5_000_000).expect("final LFU");
    for tid in 1..=16i64 {
        final_cache.put(tid, make_v2_table_with_retained_skeleton_cost(tid, 99, 8));
    }
    cache.replace_inner(final_cache);
    assert_eq!(cache.len(), 16);
    assert!(cache.mem_consumed() > 0);
    for tid in 1..=16i64 {
        assert!(cache.get(tid).is_some(), "table {tid} missing after stress");
    }
    cache.close();
}

#[test]
fn d161_stats_lfu_read_snap_invalidation_and_exact_metrics() {
    use std::sync::Barrier;
    use tidb_statistics::handle::cache::StatsCacheInner;
    use tidb_statistics::handle::cache::lfu::new_lfu;

    let lfu = new_lfu(5_000_000).expect("new_lfu");
    lfu.put(1, make_v2_table_with_retained_skeleton_cost(1, 10, 4));
    lfu.put(2, make_v2_table_with_retained_skeleton_cost(2, 20, 4));

    // Warm up wait-free read_snap and verify concurrent striped hit/miss counts are exact.
    let threads = 8usize;
    let barrier = Arc::new(Barrier::new(threads));
    let mut handles = Vec::with_capacity(threads);
    for _ in 0..threads {
        let c = Arc::clone(&lfu);
        let b = Arc::clone(&barrier);
        handles.push(std::thread::spawn(move || {
            b.wait();
            for _ in 0..1000 {
                let tbl = c.get(1).expect("table 1 hit");
                assert_eq!(tbl.version, 10);
            }
            for _ in 0..100 {
                assert!(c.get(999).is_none());
            }
        }));
    }
    for h in handles {
        h.join().expect("worker panicked");
    }
    let m = lfu.metrics();
    assert_eq!(m.hits, 8_000);
    assert_eq!(m.misses, 800);

    // Overwrite must invalidate read_snap immediately.
    lfu.put(1, make_v2_table_with_retained_skeleton_cost(1, 11, 4));
    assert_eq!(lfu.get(1).expect("updated table 1").version, 11);

    // Warm up read_snap again, then del must invalidate immediately.
    for _ in 0..4 {
        assert_eq!(lfu.get(1).expect("table 1").version, 11);
    }
    lfu.del(1);
    assert!(lfu.get(1).is_none());

    // Warm up read_snap again, then clear must invalidate immediately.
    for _ in 0..4 {
        assert_eq!(lfu.get(2).expect("table 2").version, 20);
    }
    lfu.clear();
    assert!(lfu.get(2).is_none());
    lfu.close();
}

/// D16.1 PR-1 microbenchmark (`cargo test --release -p tidb-statistics --test stats_handle_unit d161_bench_stats_cache_get -- --ignored --nocapture`).
#[test]
#[ignore]
fn d161_bench_stats_cache_get() {
    use std::hint::black_box;
    use std::sync::Barrier;
    use std::time::Instant;
    use tidb_statistics::handle::cache::new_stats_cache_impl_with_inner;

    let cache = new_stats_cache_impl_with_inner(
        new_lfu_stats_cache(5_000_000).expect("new_lfu_stats_cache"),
        None,
    );
    for tid in 1..=64i64 {
        cache.put(tid, make_v2_table_with_retained_skeleton_cost(tid, 1, 8));
    }

    let ops_per_thread = 1_000_000usize;
    for &(label, key_mask) in &[("1-hot-key", 1i64), ("64-keys", 64i64)] {
        for &n_threads in &[1usize, 4, 8] {
            let barrier = Arc::new(Barrier::new(n_threads + 1));
            let mut handles = Vec::with_capacity(n_threads);
            for t in 0..n_threads {
                let c = Arc::clone(&cache);
                let b = Arc::clone(&barrier);
                handles.push(std::thread::spawn(move || {
                    b.wait();
                    let mut sum = 0i64;
                    for i in 0..ops_per_thread {
                        let tid = ((i + t * 13) as i64 % key_mask) + 1;
                        if let Some(tbl) = c.get(tid) {
                            sum = sum.wrapping_add(tbl.physical_id);
                        }
                    }
                    black_box(sum)
                }));
            }
            barrier.wait();
            let start = Instant::now();
            for h in handles {
                black_box(h.join().unwrap());
            }
            let elapsed = start.elapsed();
            let total_ops = (n_threads * ops_per_thread) as f64;
            let mops = total_ops / elapsed.as_secs_f64() / 1e6;
            let ns_per_op = elapsed.as_nanos() as f64 / total_ops;
            println!(
                "BENCH StatsCacheImpl::get [{label}] t={n_threads}: {mops:.2} Mops/s ({ns_per_op:.1} ns/op aggregate, {:.1} ns/op/thread)",
                ns_per_op * n_threads as f64
            );
        }
    }
    cache.close();
}

/// D16.1 PR-1 churn microbenchmark (interleaved put+3*get at N=1k/10k/50k,
/// `cargo test --profile release-checked -p tidb-statistics --test stats_handle_unit d161_bench_lfu_churn -- --ignored --nocapture`).
#[test]
#[ignore]
fn d161_bench_lfu_churn() {
    use std::hint::black_box;
    use std::time::Instant;
    use tidb_statistics::handle::cache::new_stats_cache_impl_with_inner;

    for &n in &[1_000i64, 10_000, 50_000] {
        let cache = new_stats_cache_impl_with_inner(
            new_lfu_stats_cache(1 << 50).expect("new_lfu_stats_cache"),
            None,
        );
        for tid in 1..=n {
            cache.put(tid, make_v2_table_with_retained_skeleton_cost(tid, 1, 8));
        }
        let tbls: Vec<_> = (0..2_000i64)
            .map(|i| make_v2_table_with_retained_skeleton_cost(n + 1 + i, 1, 8))
            .collect();
        let t = Instant::now();
        let mut sum = 0i64;
        for (i, tb) in tbls.into_iter().enumerate() {
            let i = i as i64;
            cache.put(n + 1 + i, tb);
            for j in 0..3 {
                if let Some(v) = cache.get(((i * 7 + j) % n) + 1) {
                    sum = sum.wrapping_add(v.physical_id);
                }
            }
        }
        black_box(sum);
        println!(
            "BENCH StatsCacheImpl churn n={n}: {:.2} us/iter",
            t.elapsed().as_secs_f64() * 1e6 / 2_000.0
        );
        cache.close();
    }
}
