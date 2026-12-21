//! Property tests (proptest) comparing the stats cache implementations with simple models.
//! Experimental: MapCache is checked against an exact HashMap model; Lfu against the
//! invariants that must hold whatever it evicts.

use std::collections::HashMap;
use std::sync::Arc;

use proptest::prelude::*;
use tidb_base::mysql::{TypeBlob, TypeLonglong};
use tidb_model::{ColumnInfo, IndexInfo, StatePublic};
use tidb_parser::model::CIStr;
use tidb_parser::types::FieldType;
use tidb_statistics::cmsketch::new_top_n;
use tidb_statistics::column::Column;
use tidb_statistics::handle::cache::StatsCacheInner;
use tidb_statistics::handle::cache::lfu::new_lfu;
use tidb_statistics::handle::cache::mapcache::new_map_cache;
use tidb_statistics::histogram::{new_histogram, new_stats_full_load_status};
use tidb_statistics::index::Index;
use tidb_statistics::table::{Table, new_col_and_index_existence_map_without_size, new_hist_coll};
use tidb_types::datum::{new_bytes_datum, new_int_datum};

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

#[derive(Clone, Debug)]
enum Op {
    Put { id: i64, buckets: usize },
    Del { id: i64 },
    Get { id: i64 },
    CopyThenMutate { id: i64, buckets: usize },
}

fn op_strategy() -> impl Strategy<Value = Op> {
    prop_oneof![
        4 => (0i64..6, 1usize..24).prop_map(|(id, buckets)| Op::Put { id, buckets }),
        2 => (0i64..6).prop_map(|id| Op::Del { id }),
        3 => (0i64..6).prop_map(|id| Op::Get { id }),
        1 => (0i64..6, 1usize..24).prop_map(|(id, buckets)| Op::CopyThenMutate { id, buckets }),
    ]
}

fn check_map_matches(cache: &dyn StatsCacheInner, model: &HashMap<i64, Arc<Table>>) {
    assert_eq!(cache.len(), model.len());
    let mut keys = cache.keys();
    keys.sort_unstable();
    let mut mk: Vec<i64> = model.keys().copied().collect();
    mk.sort_unstable();
    assert_eq!(keys, mk);
    for (k, v) in model {
        let got = cache.get(*k).expect("model key must be cached");
        assert!(Arc::ptr_eq(&got, v), "get must return the latest put value");
    }
    let expect_cost: i64 = model
        .values()
        .map(|t| t.memory_usage().total_mem_usage)
        .sum();
    assert_eq!(
        cache.cost(),
        expect_cost,
        "mem_usage must equal sum of live costs"
    );
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 48, ..ProptestConfig::default() })]

    /// MapCache must behave exactly like a HashMap, with cost = sum of costs of live entries,
    /// and copy_inner must be an independent snapshot (copy-on-write).
    #[test]
    fn map_cache_equals_hashmap_model(ops in proptest::collection::vec(op_strategy(), 1..40)) {
        let cache: Arc<dyn StatsCacheInner> = Arc::new(new_map_cache());
        let mut model: HashMap<i64, Arc<Table>> = HashMap::new();
        for (step, op) in ops.into_iter().enumerate() {
            match op {
                Op::Put { id, buckets } => {
                    let t = make_loaded_table(id, step as u64 + 1, buckets);
                    prop_assert!(cache.put(id, Arc::clone(&t)));
                    model.insert(id, t);
                }
                Op::Del { id } => { cache.del(id); model.remove(&id); }
                Op::Get { id } => {
                    prop_assert_eq!(cache.get(id).map(|t| Arc::as_ptr(&t)), model.get(&id).map(Arc::as_ptr));
                }
                Op::CopyThenMutate { id, buckets } => {
                    let snap = cache.copy_inner();
                    let frozen = model.clone();
                    let t = make_loaded_table(id, step as u64 + 1, buckets);
                    cache.put(id, Arc::clone(&t));
                    model.insert(id, t);
                    // the snapshot must still equal the pre-mutation state
                    check_map_matches(snap.as_ref(), &frozen);
                }
            }
            check_map_matches(cache.as_ref(), &model);
        }
    }

    /// Lfu may evict, but: it never returns a value that was not the latest put for that id;
    /// Del removes the key entirely; a key never put is never present; cost never goes negative;
    /// after everything is deleted cost returns to 0 (no leaked accounting).
    #[test]
    fn lfu_invariants_hold(cap_tables in 1usize..4, ops in proptest::collection::vec(op_strategy(), 1..60)) {
        let unit = make_loaded_table(0, 1, 12).memory_usage().total_tracking_mem_usage();
        let lfu = new_lfu(unit * cap_tables as i64).expect("new_lfu");
        let mut latest: HashMap<i64, u64> = HashMap::new(); // id -> latest put version
        let mut deleted_since_put: std::collections::HashSet<i64> = Default::default();
        for (step, op) in ops.into_iter().enumerate() {
            let ver = step as u64 + 1;
            match op {
                Op::Put { id, buckets } | Op::CopyThenMutate { id, buckets } => {
                    prop_assert!(lfu.put(id, make_loaded_table(id, ver, buckets)));
                    latest.insert(id, ver);
                    deleted_since_put.remove(&id);
                }
                Op::Del { id } => {
                    lfu.del(id);
                    latest.remove(&id);
                    deleted_since_put.insert(id);
                    prop_assert!(lfu.get(id).is_none());
                    prop_assert!(!lfu.keys().contains(&id));
                }
                Op::Get { id } => {
                    if let Some(t) = lfu.get(id) {
                        prop_assert_eq!(Some(&t.version), latest.get(&id),
                            "stale or deleted value returned for id {}", id);
                    }
                }
            }
            prop_assert!(lfu.cost() >= 0, "negative cost");
            for k in lfu.keys() {
                prop_assert!(latest.contains_key(&k), "key {} present but deleted/never put", k);
            }
            prop_assert!(lfu.len() <= latest.len());
        }
        let ids: Vec<i64> = latest.keys().copied().collect();
        for id in ids { lfu.del(id); }
        prop_assert_eq!(lfu.len(), 0);
        prop_assert_eq!(lfu.cost(), 0, "cost accounting leaked");
    }
}

/// Directed: force eviction, then delete an evicted (skeleton-only) key; accounting must return to 0.
#[test]
fn lfu_evict_then_del_accounting() {
    let unit = make_loaded_table(0, 1, 12)
        .memory_usage()
        .total_tracking_mem_usage();
    let lfu = new_lfu(unit * 2).expect("new_lfu");
    for id in 0..6i64 {
        assert!(lfu.put(id, make_loaded_table(id, id as u64 + 1, 12)));
    }
    let m = lfu.metrics();
    eprintln!(
        "evicted={} rejected={} cost={} keys={}",
        m.keys_evicted,
        m.sets_rejected,
        lfu.cost(),
        lfu.keys().len()
    );
    assert!(m.keys_evicted > 0, "test must trigger eviction");
    for id in 0..6i64 {
        let t = lfu.get(id).expect("present");
        eprintln!(
            "id={id} tracking={} loaded_cols={}",
            t.memory_usage().total_tracking_mem_usage(),
            t.memory_usage().total_mem_usage
        );
    }
    for id in 0..6i64 {
        lfu.del(id);
    }
    assert_eq!(lfu.len(), 0);
    assert_eq!(
        lfu.cost(),
        0,
        "cost leaked after deleting evicted skeletons"
    );
}

/// Multi-threaded stress: concurrent put/get/del on a small capacity (constant eviction).
/// Invariants: a get(id) never returns another id's table; after quiescing and deleting
/// every id, len()==0 and cost()==0 (no leaked or double-subtracted accounting).
#[test]
fn lfu_concurrent_stress_accounting() {
    use std::sync::atomic::{AtomicU64, Ordering};
    const IDS: i64 = 24;
    let nt: u64 = std::env::var("NT")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(8);
    let unit = make_loaded_table(0, 1, 12)
        .memory_usage()
        .total_tracking_mem_usage();
    for round in 0..20u64 {
        let cap_units: i64 = std::env::var("CAP")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(5);
        let lfu = new_lfu(unit * cap_units).expect("new_lfu");
        let ver = Arc::new(AtomicU64::new(1));
        let mut hs = vec![];
        for t in 0..nt {
            let lfu = Arc::clone(&lfu);
            let ver = Arc::clone(&ver);
            hs.push(std::thread::spawn(move || {
                let mut x = 0x9e3779b97f4a7c15u64 ^ (round << 8) ^ t;
                for _ in 0..3000 {
                    x ^= x << 13;
                    x ^= x >> 7;
                    x ^= x << 17;
                    let mut id = (x % IDS as u64) as i64;
                    if std::env::var("DISJOINT").is_ok() {
                        id = id - id % nt as i64 + t as i64;
                    }
                    match (x >> 8) % 10 {
                        0..=3 => {
                            let v = ver.fetch_add(1, Ordering::Relaxed);
                            let b = 1 + ((x >> 20) % 20) as usize;
                            assert!(lfu.put(id, make_loaded_table(id, v, b)));
                        }
                        4..=5 => {
                            if std::env::var("NODEL").is_ok() {
                                let v = ver.fetch_add(1, Ordering::Relaxed);
                                assert!(lfu.put(id, make_loaded_table(id, v, 6)));
                            } else {
                                lfu.del(id)
                            }
                        }
                        _ => {
                            if let Some(tb) = lfu.get(id) {
                                assert_eq!(
                                    tb.hist_coll.physical_id, id,
                                    "get returned wrong table"
                                );
                            }
                        }
                    }
                }
            }));
        }
        for h in hs {
            h.join().expect("worker panicked");
        }
        assert_eq!(
            lfu.primary_key_set_mismatches_for_test(),
            Vec::<i64>::new(),
            "round {round}: primary and key set diverged for some id"
        );
        let before = lfu.cost();
        for id in 0..IDS {
            lfu.del(id);
        }
        {
            let m = lfu.metrics();
            eprintln!(
                "  metrics evicted={} rejected={} added={} updated={}",
                m.keys_evicted, m.sets_rejected, m.keys_added, m.keys_updated
            );
        }
        eprintln!(
            "round {round}: unit={unit} cost_after_quiesce={before} cost_after_del_all={} len={}",
            lfu.cost(),
            lfu.len()
        );
        assert_eq!(lfu.len(), 0, "round {round}");
        assert_eq!(
            lfu.cost(),
            0,
            "round {round}: cost accounting drifted under concurrency"
        );
    }
}

#[test]
fn table_memory_usage_deterministic_across_threads() {
    let base: Vec<i64> = (1..=20)
        .map(|b| {
            make_loaded_table(1, 1, b)
                .memory_usage()
                .total_tracking_mem_usage()
        })
        .collect();
    let base = Arc::new(base);
    let hs: Vec<_> = (0..8)
        .map(|_| {
            let base = Arc::clone(&base);
            std::thread::spawn(move || {
                for _ in 0..500 {
                    for b in 1..=20usize {
                        let t = make_loaded_table(1, 1, b);
                        let c1 = t.memory_usage().total_tracking_mem_usage();
                        let c2 = t.memory_usage().total_tracking_mem_usage();
                        assert_eq!(c1, c2, "same table, two reads");
                        assert_eq!(c1, base[b - 1], "b={b} differs from single-thread baseline");
                    }
                }
            })
        })
        .collect();
    for h in hs {
        h.join().unwrap();
    }
}

/// Deterministic regression for the evict/del interleaving: the victim is taken out of primary,
/// another thread deletes (or re-puts) the same id, and only then does `drop_memory` run.
#[test]
fn lfu_evict_interleaved_with_del_and_put() {
    let unit = make_loaded_table(0, 1, 12)
        .memory_usage()
        .total_tracking_mem_usage();
    // del between "evict takes entry" and "drop_memory writes skeleton back".
    let lfu = new_lfu(unit * 100).expect("new_lfu");
    assert!(lfu.put(1, make_loaded_table(1, 1, 12)));
    let ticket = lfu.begin_evict_for_test(1).expect("id 1 in primary");
    lfu.del(1);
    lfu.finish_evict_for_test(ticket);
    assert_eq!(
        lfu.len(),
        0,
        "deleted id must not be resurrected as a skeleton"
    );
    assert_eq!(lfu.cost(), 0, "cost must not be subtracted twice");

    // put of a newer table between "evict takes entry" and "drop_memory".
    let lfu = new_lfu(unit * 100).expect("new_lfu");
    assert!(lfu.put(1, make_loaded_table(1, 1, 12)));
    let ticket = lfu.begin_evict_for_test(1).expect("id 1 in primary");
    assert!(lfu.put(1, make_loaded_table(1, 9, 12)));
    lfu.finish_evict_for_test(ticket);
    let got = lfu.get(1).expect("id 1 present");
    assert_eq!(
        got.version, 9,
        "newer put must not be overwritten by a stale skeleton"
    );
    lfu.del(1);
    assert_eq!(lfu.len(), 0);
    assert_eq!(lfu.cost(), 0);
}
