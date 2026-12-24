//! Tests of the instance plan cache (the plan-cache exception A3): the port of Go's
//! `plan_cache_instance_test.go` (assertions kept; the memory is set by the test as in Go),
//! the eviction threshold, the flush generation, the path copying of a hit, the sealed cost
//! memo and the key's length prefixes.
#![expect(
    clippy::disallowed_methods,
    reason = "test code: blocking waits on the test thread are fine"
)]

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use tidb_parser::types::FieldType;
use tidb_sessionctx::context::InstancePlanCache;

use crate::core::physical_plans::{PhysicalSelection, PhysicalTableReader, PhysicalTableScan};
use crate::core::plan_cache_heap_size::{plan_structure_hash, seal_plan};
use crate::core::plan_cache_instance::{
    InstancePlanCacheImpl, calc_eviction_threshold, new_instance_plan_cache,
    new_instance_plan_cache_with_shards,
};
use crate::core::plan_cache_utils::{PlanCacheKey, PlanCacheValue, check_types_compatibility4_pc};
use crate::physicalop::clone_node_calls;
use crate::{PhysicalPlan, PhysicalPlanRef, map_children};

/// No global variables (the cost tests read none).
struct NoGlobals;

impl tidb_sessionctx::variable::session::GlobalVarAccessor for NoGlobals {
    fn get_global_sys_var(&self, _: &str) -> Result<String, tidb_base::Error> {
        Ok(String::new())
    }
    fn set_global_sys_var_only(
        &mut self,
        _: &str,
        _: &str,
        _: bool,
    ) -> Result<(), tidb_base::Error> {
        Ok(())
    }
    fn get_tidb_table_value(&self, _: &str) -> Result<String, tidb_base::Error> {
        Ok(String::new())
    }
    fn set_tidb_table_value(&mut self, _: &str, _: &str, _: &str) -> Result<(), tidb_base::Error> {
        Ok(())
    }
}

/// A plan to put (its content does not matter to the cache).
fn plan() -> PhysicalPlanRef {
    Arc::new(PhysicalSelection::default())
}

fn key(test_key: i64, stats_hash: i64) -> PlanCacheKey {
    PlanCacheKey::for_test(&format!("{test_key}-{stats_hash}"))
}

/// Go `_put`; the value remembers its test key in its plan id.
fn put(pc: &InstancePlanCacheImpl, test_key: i64, mem: i64, stats_hash: i64) -> bool {
    let mut p = PhysicalSelection::default();
    p.set_id(test_key as i32);
    let v = PlanCacheValue::for_test(Arc::new(p), mem, Vec::new());
    pc.put(
        &key(test_key, stats_hash),
        Arc::new(v),
        &[],
        pc.flush_generation(),
    )
}

/// Go `_hit`.
fn hit(pc: &InstancePlanCacheImpl, test_key: i64, stats_hash: i64) {
    let v = pc.get(&key(test_key, stats_hash), &[]).expect("a hit");
    assert_eq!(i64::from(v.plan.id()), test_key);
}

/// Go `_miss`.
fn miss(pc: &InstancePlanCacheImpl, test_key: i64, stats_hash: i64) {
    assert!(pc.get(&key(test_key, stats_hash), &[]).is_none());
}

/// The `last_used` of a hit is written at most once a millisecond (A3 decision 7): the
/// tests that refresh entries by hitting them wait that long first.
fn after_last_used_granularity() {
    std::thread::sleep(Duration::from_millis(3));
}

// Go: TestInstancePlanCacheBasic
#[test]
fn instance_plan_cache_basic() {
    let pc = new_instance_plan_cache(1000, 1000);
    put(&pc, 1, 100, 0);
    put(&pc, 2, 100, 0);
    put(&pc, 3, 100, 0);
    assert_eq!(pc.mem_usage(), 300);
    hit(&pc, 1, 0);
    hit(&pc, 2, 0);
    hit(&pc, 3, 0);

    // exceed the hard limit during Put
    let pc = new_instance_plan_cache(250, 250);
    put(&pc, 1, 100, 0);
    put(&pc, 2, 100, 0);
    put(&pc, 3, 100, 0);
    assert_eq!(pc.mem_usage(), 200);
    hit(&pc, 1, 0);
    hit(&pc, 2, 0);
    miss(&pc, 3, 0);

    // can't Put 2 same values
    let pc = new_instance_plan_cache(250, 250);
    put(&pc, 1, 100, 0);
    put(&pc, 1, 101, 0);
    assert_eq!(pc.mem_usage(), 100); // the second one will be ignored

    // eviction
    let pc = new_instance_plan_cache(320, 500);
    put(&pc, 1, 100, 0);
    put(&pc, 2, 100, 0);
    put(&pc, 3, 100, 0);
    put(&pc, 4, 100, 0);
    put(&pc, 5, 100, 0);
    after_last_used_granularity();
    hit(&pc, 1, 0); // access 1-3 to refresh their last_used
    hit(&pc, 2, 0);
    hit(&pc, 3, 0);
    let (_, num_evicted) = pc.evict();
    assert!(num_evicted > 0);
    assert_eq!(pc.mem_usage(), 300);
    hit(&pc, 1, 0);
    hit(&pc, 2, 0);
    hit(&pc, 3, 0);
    miss(&pc, 4, 0); // 4-5 have been evicted
    miss(&pc, 5, 0);

    // no need to eviction if mem < softLimit
    let pc = new_instance_plan_cache(320, 500);
    put(&pc, 1, 100, 0);
    put(&pc, 2, 100, 0);
    put(&pc, 3, 100, 0);
    let (detail, num_evicted) = pc.evict();
    assert_eq!(num_evicted, 0);
    assert_eq!(
        detail,
        "memory usage is below the soft limit, currentTot: 300, softLimit: 320"
    );
    assert_eq!(pc.mem_usage(), 300);
    hit(&pc, 1, 0);
    hit(&pc, 2, 0);
    hit(&pc, 3, 0);

    // empty head should be dropped after eviction
    let pc = new_instance_plan_cache(1, 500);
    put(&pc, 1, 100, 0);
    put(&pc, 2, 100, 0);
    put(&pc, 3, 100, 0);
    assert_eq!(pc.mem_usage(), 300);
    assert_eq!(pc.size(), 3);
    let (_, num_evicted) = pc.evict();
    assert!(num_evicted > 0);
    assert_eq!(pc.mem_usage(), 0);
    assert_eq!(pc.size(), 0);
    assert!(pc.values().is_empty());
}

// Go: TestInstancePlanCacheWithMatchOpts
#[test]
fn instance_plan_cache_with_match_opts() {
    // same key with different statsHash
    let pc = new_instance_plan_cache(1000, 1000);
    put(&pc, 1, 100, 1);
    put(&pc, 1, 100, 2);
    put(&pc, 1, 100, 3);
    hit(&pc, 1, 1);
    hit(&pc, 1, 2);
    hit(&pc, 1, 3);
    miss(&pc, 1, 4);
    miss(&pc, 2, 1);

    // multiple keys with same statsHash
    let pc = new_instance_plan_cache(1000, 1000);
    put(&pc, 1, 100, 1);
    put(&pc, 1, 100, 2);
    put(&pc, 2, 100, 1);
    put(&pc, 2, 100, 2);
    hit(&pc, 1, 1);
    hit(&pc, 1, 2);
    miss(&pc, 1, 3);
    hit(&pc, 2, 1);
    hit(&pc, 2, 2);
    miss(&pc, 2, 3);
    miss(&pc, 3, 1);
    miss(&pc, 3, 2);
    miss(&pc, 3, 3);

    // hard limit can take effect in this case
    let pc = new_instance_plan_cache(200, 200);
    put(&pc, 1, 100, 1);
    put(&pc, 1, 100, 2);
    put(&pc, 1, 100, 3); // the third one will be ignored
    assert_eq!(pc.mem_usage(), 200);
    hit(&pc, 1, 1);
    hit(&pc, 1, 2);
    miss(&pc, 1, 3);

    // eviction this case
    let pc = new_instance_plan_cache(300, 500);
    put(&pc, 1, 100, 1);
    put(&pc, 1, 100, 2);
    put(&pc, 1, 100, 3);
    put(&pc, 1, 100, 4);
    put(&pc, 1, 100, 5);
    after_last_used_granularity();
    hit(&pc, 1, 1); // refresh 1-3's last_used
    hit(&pc, 1, 2);
    hit(&pc, 1, 3);
    let (_, num_evicted) = pc.evict();
    assert!(num_evicted > 0);
    assert_eq!(pc.mem_usage(), 300);
    hit(&pc, 1, 1);
    hit(&pc, 1, 2);
    hit(&pc, 1, 3);
    miss(&pc, 1, 4);
    miss(&pc, 1, 5);
}

/// A small deterministic generator for the concurrency tests (Go uses `math/rand`).
struct Lcg(u64);

impl Lcg {
    fn next(&mut self, n: u64) -> i64 {
        self.0 = self
            .0
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        ((self.0 >> 33) % n) as i64
    }
}

// Go: TestInstancePlanCacheConcurrentRead
#[test]
fn instance_plan_cache_concurrent_read() {
    let pc = Arc::new(new_instance_plan_cache_with_shards(300, 100000, 8));
    let mut flag = vec![[false; 100]; 100];
    let mut r = Lcg(1);
    for (k, row) in flag.iter_mut().enumerate() {
        for (stats_hash, f) in row.iter_mut().enumerate() {
            if r.next(10) < 7 {
                put(&pc, k as i64, 1, stats_hash as i64);
                *f = true;
            }
        }
    }
    let flag = Arc::new(flag);
    let threads: Vec<_> = (0..10)
        .map(|t| {
            let (pc, flag) = (Arc::clone(&pc), Arc::clone(&flag));
            std::thread::spawn(move || {
                let mut r = Lcg(100 + t);
                for _ in 0..10000 {
                    let (k, stats_hash) = (r.next(100), r.next(100));
                    if flag[k as usize][stats_hash as usize] {
                        hit(&pc, k, stats_hash);
                    } else {
                        miss(&pc, k, stats_hash);
                    }
                }
            })
        })
        .collect();
    for t in threads {
        t.join().unwrap();
    }
}

// Go: TestInstancePlanCacheConcurrentWriteRead
#[test]
fn instance_plan_cache_concurrent_write_read() {
    let pc = Arc::new(new_instance_plan_cache_with_shards(300, 100000, 8));
    let flag: Arc<Vec<Vec<AtomicBool>>> = Arc::new(
        (0..100)
            .map(|_| (0..100).map(|_| AtomicBool::new(false)).collect())
            .collect(),
    );
    let mut threads = Vec::new();
    for t in 0..5 {
        // writers
        let (pc, flag) = (Arc::clone(&pc), Arc::clone(&flag));
        threads.push(std::thread::spawn(move || {
            let mut r = Lcg(t);
            for _ in 0..1000 {
                let (k, stats_hash) = (r.next(100), r.next(100));
                if put(&pc, k, 1, stats_hash) {
                    flag[k as usize][stats_hash as usize].store(true, Ordering::SeqCst);
                }
            }
        }));
    }
    for t in 0..5 {
        // readers
        let (pc, flag) = (Arc::clone(&pc), Arc::clone(&flag));
        threads.push(std::thread::spawn(move || {
            let mut r = Lcg(50 + t);
            for _ in 0..2000 {
                let (k, stats_hash) = (r.next(100), r.next(100));
                if flag[k as usize][stats_hash as usize].load(Ordering::SeqCst) {
                    hit(&pc, k, stats_hash);
                }
            }
        }));
    }
    for t in threads {
        t.join().unwrap();
    }
    // tot_cost and tot_plan agree with the entries.
    assert_eq!(pc.size() as usize, pc.values().len());
    assert_eq!(pc.mem_usage(), pc.size());
}

/// Evictions and flushes running while other threads hit and put: every hit returns a
/// plan that was put under its key, and the totals agree with the entries at the end.
#[test]
fn instance_plan_cache_evict_and_flush_during_hits() {
    let pc = Arc::new(new_instance_plan_cache_with_shards(50, 100000, 8));
    let stop = Arc::new(AtomicBool::new(false));
    let mut threads = Vec::new();
    for t in 0..4 {
        let (pc, stop) = (Arc::clone(&pc), Arc::clone(&stop));
        threads.push(std::thread::spawn(move || {
            let mut r = Lcg(7 + t);
            while !stop.load(Ordering::SeqCst) {
                let k = r.next(200);
                put(&pc, k, 1, 0);
                if let Some(v) = pc.get(&key(k, 0), &[]) {
                    assert_eq!(i64::from(v.plan.id()), k);
                }
            }
        }));
    }
    for i in 0..50 {
        if i % 10 == 9 {
            pc.delete_all();
        } else {
            pc.evict();
        }
        std::thread::sleep(Duration::from_millis(1));
    }
    stop.store(true, Ordering::SeqCst);
    for t in threads {
        t.join().unwrap();
    }
    assert_eq!(pc.size() as usize, pc.values().len());
    assert_eq!(pc.mem_usage(), pc.size());
}

/// `calcEvictionThreshold` with Go's inputs and outputs (the times are monotonic ticks;
/// 0 is Go's zero time, which evicts nothing).
#[test]
fn calc_eviction_threshold_matches_go() {
    // no plans, or no memory per plan: zero time
    assert_eq!(calc_eviction_threshold(&mut [], 500, 300), 0);
    assert_eq!(calc_eviction_threshold(&mut [5, 6], 1, 0), 0);
    // below the soft limit: nothing to evict
    assert_eq!(calc_eviction_threshold(&mut [5, 6, 7], 300, 320), 0);
    // 5 plans of 100, soft 320: release 180 -> ceil(180/100) = 2 plans, the 2nd oldest
    assert_eq!(
        calc_eviction_threshold(&mut [50, 10, 40, 20, 30], 500, 320),
        20
    );
    // soft 300: release 200 -> 2 plans
    assert_eq!(
        calc_eviction_threshold(&mut [50, 10, 40, 20, 30], 500, 300),
        20
    );
    // soft 1: release 499 -> 5 plans, the newest
    assert_eq!(
        calc_eviction_threshold(&mut [50, 10, 40, 20, 30], 500, 1),
        50
    );
    // more to evict than there are plans (avg rounds down): Go's safety return
    assert_eq!(calc_eviction_threshold(&mut [3, 1, 2], 10, -100), 0);
}

/// A3 spec §3.4, §5.2: a statement that started optimizing before `ADMIN FLUSH INSTANCE
/// PLAN_CACHE` does not put its plan afterwards; without the flush the same steps put it.
#[test]
fn put_after_flush_is_dropped() {
    let pc = new_instance_plan_cache(1000, 1000);
    let v = || Arc::new(PlanCacheValue::for_test(plan(), 10, Vec::new()));
    // A records the generation, B flushes, A puts.
    let gen_a = pc.flush_generation();
    put(&pc, 9, 10, 0);
    assert_eq!(pc.delete_all(), 1);
    assert!(!pc.put(&key(1, 0), v(), &[], gen_a));
    assert_eq!(pc.size(), 0);
    miss(&pc, 1, 0);
    // No flush in between: the put succeeds.
    let gen_a = pc.flush_generation();
    assert!(pc.put(&key(1, 0), v(), &[], gen_a));
    assert_eq!((pc.size(), pc.mem_usage()), (1, 10));
}

/// The plans of one key are tried newest first, by parameter type compatibility (Go's list
/// order), and a put with a compatible plan already there fails.
#[test]
fn plans_of_one_key_are_matched_by_parameter_types() {
    use tidb_base::mysql::{TypeLonglong, TypeNewDecimal, TypeVarString, TypeVarchar};
    let pc = new_instance_plan_cache(1000, 1000);
    let k = key(1, 0);
    let ft = |tp: u8| FieldType::new(tp);
    let with_id = |id: i32, tps: Vec<FieldType>| {
        let mut p = PhysicalSelection::default();
        p.set_id(id);
        Arc::new(PlanCacheValue::for_test(Arc::new(p), 10, tps))
    };
    let g = pc.flush_generation();
    assert!(pc.put(
        &k,
        with_id(1, vec![ft(TypeLonglong)]),
        &[ft(TypeLonglong)],
        g
    ));
    assert!(pc.put(
        &k,
        with_id(2, vec![ft(TypeVarString)]),
        &[ft(TypeVarString)],
        g
    ));
    // VARCHAR and VAR_STRING are compatible: the existing plan blocks the put.
    assert!(!pc.put(&k, with_id(3, vec![ft(TypeVarchar)]), &[ft(TypeVarchar)], g));
    assert_eq!(pc.get(&k, &[ft(TypeLonglong)]).unwrap().plan.id(), 1);
    assert_eq!(pc.get(&k, &[ft(TypeVarchar)]).unwrap().plan.id(), 2);
    assert!(pc.get(&k, &[ft(TypeNewDecimal)]).is_none());
    assert!(pc.get(&k, &[]).is_none(), "another parameter count");

    // checkTypesCompatibility4PC: DECIMAL flen / decimal no larger than the cached ones.
    let dec = |flen: isize, d: isize| {
        let mut f = ft(TypeNewDecimal);
        f.set_flen(flen);
        f.set_decimal(d);
        f
    };
    assert!(check_types_compatibility4_pc(&[dec(10, 2)], &[dec(8, 2)]));
    assert!(!check_types_compatibility4_pc(&[dec(10, 2)], &[dec(10, 3)]));
    // the unsigned flag of an integer
    let mut u = ft(TypeLonglong);
    u.add_flag(tidb_base::mysql::UnsignedFlag);
    assert!(!check_types_compatibility4_pc(&[ft(TypeLonglong)], &[u]));
}

/// A3 decision 9: the string fields of the key have a length prefix, so a user `a127.0.0.`
/// at `%` and a user `a` at `127.0.0.%` (the same concatenation) get different keys.
#[test]
fn key_strings_have_length_prefixes() {
    let k = |user: &str, host: &str| {
        let mut k = PlanCacheKey::default();
        k.reset("select 1");
        k.push_str(user);
        k.push_str(host);
        k.finish();
        k
    };
    assert_ne!(k("a127.0.0.", "%"), k("a", "127.0.0.%"));
    assert_eq!(k("a", "127.0.0.%"), k("a", "127.0.0.%"));
}

/// A table reader over a selection over a table scan, sealed (as in the cache).
fn cached_reader() -> PhysicalPlanRef {
    let scan: PhysicalPlanRef = Arc::new(PhysicalTableScan::default());
    let mut sel = PhysicalSelection::default();
    sel.set_children(vec![scan]);
    let sel: PhysicalPlanRef = Arc::new(sel);
    let mut reader = PhysicalTableReader::default();
    reader.set_children(vec![sel]);
    let reader: PhysicalPlanRef = Arc::new(reader);
    seal_plan(reader.as_ref());
    reader
}

/// A3 spec §3.6: the cost memo of a sealed node is computed but not written, so another
/// session's cost factors never leak through the cached plan; a copy made by path copying
/// is not sealed and keeps Go's memo.
#[test]
fn sealed_nodes_do_not_write_the_cost_memo() {
    use crate::property::task_type::CopSingleReadTaskType;
    use crate::util::optimizetrace::PlanCostOption;
    let p = cached_reader();
    let before = plan_structure_hash(p.as_ref());
    let scan = {
        let r = p.as_any().downcast_ref::<PhysicalTableReader>().unwrap();
        Arc::clone(&r.table_plans[0])
    };
    let mut v = tidb_sessionctx::variable::session::SessionVars::new(Box::new(NoGlobals));
    let ctx = crate::planctx::PlanCtx::new(
        &mut v,
        tidb_sessionctx::exprstatic::new_expr_context(Vec::new()),
    );
    let opt = PlanCostOption::default();
    let c = scan
        .base_physical()
        .get_plan_cost_ver1(&ctx, CopSingleReadTaskType, &opt)
        .unwrap();
    assert_eq!(c, 0.0);
    assert!(!scan.base_physical().cost.lock().plan_cost_init);
    assert_eq!(plan_structure_hash(p.as_ref()), before);
    // A copy is not sealed: it writes the memo.
    let copy = scan.clone_node();
    assert!(!copy.base_physical().is_sealed());
    copy.base_physical()
        .get_plan_cost_ver1(&ctx, CopSingleReadTaskType, &opt)
        .unwrap();
    assert!(copy.base_physical().cost.lock().plan_cost_init);
}

/// A3 spec §3.2: changing the scan at the bottom of a cached reader copies the path to it
/// (the scan, the selection above it in the chain, and the reader), leaves the cached tree
/// unchanged, and shares the rest.
#[test]
fn path_copying_copies_only_the_rewritten_path() {
    let cached = cached_reader();
    let before = plan_structure_hash(cached.as_ref());
    let mut p = Arc::clone(&cached);
    let calls = clone_node_calls();
    // rebuildRange's TableReader arm, with a range rewrite of the scan.
    {
        let r = p.as_any().downcast_ref::<PhysicalTableReader>().unwrap();
        let mut chain = Arc::clone(r.table_plan.as_ref().unwrap());
        map_children(&mut chain, |mut scan| {
            crate::make_mut_plan(&mut scan)
                .as_any_mut()
                .downcast_mut::<PhysicalTableScan>()
                .unwrap()
                .range_info = "new".to_owned();
            scan
        });
        let r = crate::make_mut_plan(&mut p)
            .as_any_mut()
            .downcast_mut::<PhysicalTableReader>()
            .unwrap();
        r.table_plans = crate::core::initialize::flatten_list_push_down_plan(&chain);
        r.table_plan = Some(chain);
    }
    assert_eq!(clone_node_calls() - calls, 3, "scan, selection, reader");
    assert!(!Arc::ptr_eq(&p, &cached));
    assert_eq!(plan_structure_hash(cached.as_ref()), before);
    assert!(!p.base_physical().is_sealed());
}

#[test]
fn index_reader_seal_hash_heap_size_rebuild_and_cacheable() {
    use crate::core::physical_plans::{PhysicalIndexReader, PhysicalIndexScan};
    use crate::core::plan_cache_heap_size::plan_cache_value_heap_size;
    use crate::core::plan_cache_rebuild::rebuild_range;
    use crate::property::task_type::CopSingleReadTaskType;
    use crate::util::optimizetrace::PlanCostOption;
    use tidb_base::mysql::TypeLonglong;
    use tidb_expression::constant::{Constant, ParamMarker};
    use tidb_expression::scalar_function::{ast_func, new_function};
    use tidb_expression::{Column, Expr, ExprRef, Schema, new_schema};
    use tidb_model::{ColumnInfo, IndexColumn, IndexInfo, TableInfo};
    use tidb_parser::model::CIStr;
    use tidb_parser::types::UnspecifiedLength;
    use tidb_sessionctx::exprstatic as es;
    use tidb_sessionctx::ranger::Range;
    use tidb_types::datum::{Datum, new_int_datum};
    use tidb_types::field_type::new_field_type;

    fn make_ctx<'a>(
        vars: &'a mut tidb_sessionctx::variable::session::SessionVars,
        params: &[Datum],
    ) -> crate::planctx::PlanCtx<'a> {
        let ev = es::new_eval_context(vec![es::with_param_list(params)]);
        let ectx = es::new_expr_context(vec![es::with_eval_ctx(ev)]);
        crate::planctx::PlanCtx::new(vars, ectx)
    }

    let mut vars = tidb_sessionctx::variable::session::SessionVars::new(Box::new(NoGlobals));
    vars.current_db = "test".to_owned();
    let ctx = make_ctx(&mut vars, &[new_int_datum(1), new_int_datum(10)]);

    let k_col = Arc::new(Column {
        unique_id: 2,
        id: 2,
        ret_type: Arc::new(new_field_type(TypeLonglong)),
        ..Column::default()
    });
    let id_col = Arc::new(Column {
        unique_id: 1,
        id: 1,
        ret_type: Arc::new(new_field_type(TypeLonglong)),
        ..Column::default()
    });
    let mut pk_ft = new_field_type(TypeLonglong);
    pk_ft.add_flag(tidb_base::mysql::PriKeyFlag | tidb_base::mysql::NotNullFlag);
    let tbl = Arc::new(TableInfo {
        id: 10,
        name: CIStr::new("sbtest1"),
        pk_is_handle: true,
        columns: Some(vec![
            Arc::new(ColumnInfo {
                id: 1,
                name: CIStr::new("id"),
                offset: 0,
                field_type: pk_ft,
                ..Default::default()
            }),
            Arc::new(ColumnInfo {
                id: 2,
                name: CIStr::new("k"),
                offset: 1,
                field_type: new_field_type(TypeLonglong),
                ..Default::default()
            }),
        ]),
        ..Default::default()
    });
    let idx = Arc::new(IndexInfo {
        id: 1,
        name: CIStr::new("k_1"),
        columns: Some(vec![IndexColumn {
            name: CIStr::new("k"),
            offset: 1,
            length: UnspecifiedLength,
            ..Default::default()
        }]),
        ..Default::default()
    });

    // PhysicalIndexScan::instance_cacheable is false when gen_exprs is non-empty.
    let mut scan_gen = PhysicalIndexScan::default();
    assert!(scan_gen.instance_cacheable());
    scan_gen.gen_exprs.insert(
        tidb_model::TableItemID {
            table_id: 10,
            id: 2,
            is_index: false,
            is_sync_load_failed: false,
        },
        Arc::new(Expr::Column((*k_col).clone())),
    );
    assert!(!scan_gen.instance_cacheable());

    let param_expr = |order: i64, val: i64| -> ExprRef {
        let mut c = Constant::new(new_int_datum(val), new_field_type(TypeLonglong));
        c.param_marker = Some(ParamMarker { order });
        Arc::new(Expr::Constant(c))
    };
    let ge = new_function(
        &*ctx.expr_ctx,
        ast_func::GE,
        new_field_type(TypeLonglong),
        vec![Arc::new(Expr::Column((*k_col).clone())), param_expr(0, 1)],
    )
    .unwrap();
    let le = new_function(
        &*ctx.expr_ctx,
        ast_func::LE,
        new_field_type(TypeLonglong),
        vec![Arc::new(Expr::Column((*k_col).clone())), param_expr(1, 10)],
    )
    .unwrap();

    // Build a sealed IndexReader over IndexScan with ranges [1, 10].
    let r1 = Range {
        low_val: vec![new_int_datum(1)],
        high_val: vec![new_int_datum(10)],
        collators: vec![tidb_types::collate::get_binary_collator()],
        ..Default::default()
    };
    let mut is = PhysicalIndexScan {
        table: Arc::clone(&tbl),
        index: Arc::clone(&idx),
        idx_cols: vec![Arc::clone(&k_col)].into(),
        idx_col_lens: vec![UnspecifiedLength].into(),
        access_condition: vec![ge, le].into(),
        columns: tbl.columns.clone().unwrap().into(),
        ranges: vec![r1.clone()],
        range_info: "[1,10]".to_owned(),
        ..Default::default()
    }
    .init(&ctx, 0);
    is.set_schema(new_schema(vec![Arc::clone(&k_col)]));
    let mut ir = PhysicalIndexReader {
        index_plan: Some(Arc::new(is)),
        output_columns: vec![Arc::clone(&k_col)].into(),
        ..Default::default()
    }
    .init(&ctx, 0);
    ir.set_schema(new_schema(vec![Arc::clone(&k_col)]));
    let cached: PhysicalPlanRef = Arc::new(ir);
    seal_plan(cached.as_ref());

    // HeapSizer accounts for IndexReader and its inner IndexScan.
    let val = PlanCacheValue::for_test(Arc::clone(&cached), 0, Vec::new());
    assert!(plan_cache_value_heap_size(&val) > 0);
    let before_hash = plan_structure_hash(cached.as_ref());

    // Sealed IndexScan does not mutate cost memo during cost calculation.
    let inner_scan = {
        let r = cached
            .as_any()
            .downcast_ref::<PhysicalIndexReader>()
            .unwrap();
        Arc::clone(&r.index_plans[0])
    };
    inner_scan
        .base_physical()
        .get_plan_cost_ver1(&ctx, CopSingleReadTaskType, &PlanCostOption::default())
        .unwrap();
    assert!(!inner_scan.base_physical().cost.lock().plan_cost_init);
    assert_eq!(plan_structure_hash(cached.as_ref()), before_hash);

    // rebuild_range with identical params [1, 10] takes the zero-copy shortcut (0 node clones).
    let mut vars_same = tidb_sessionctx::variable::session::SessionVars::new(Box::new(NoGlobals));
    let mut ctx_same = make_ctx(&mut vars_same, &[new_int_datum(1), new_int_datum(10)]);
    let mut p_same = Arc::clone(&cached);
    let before_clones = clone_node_calls();
    rebuild_range(&mut ctx_same, &mut p_same).unwrap();
    assert_eq!(
        clone_node_calls() - before_clones,
        0,
        "identical ranges must take the zero-copy shortcut"
    );
    assert!(Arc::ptr_eq(&p_same, &cached));

    // rebuild_range with different params [20, 30] path-copies IndexReader + IndexScan and
    // leaves the cached tree untouched.
    let mut vars_diff = tidb_sessionctx::variable::session::SessionVars::new(Box::new(NoGlobals));
    let mut ctx_diff = make_ctx(&mut vars_diff, &[new_int_datum(20), new_int_datum(30)]);
    let mut p_diff = Arc::clone(&cached);
    rebuild_range(&mut ctx_diff, &mut p_diff).unwrap();
    assert!(!Arc::ptr_eq(&p_diff, &cached));
    assert_eq!(plan_structure_hash(cached.as_ref()), before_hash);
    let rebuilt_ir = p_diff
        .as_any()
        .downcast_ref::<PhysicalIndexReader>()
        .unwrap();
    let rebuilt_is = rebuilt_ir.index_plans[0]
        .as_any()
        .downcast_ref::<PhysicalIndexScan>()
        .unwrap();
    assert_eq!(rebuilt_is.ranges.len(), 1);
    assert_eq!(rebuilt_is.ranges[0].low_val[0].get_int64(), 20);
    assert_eq!(rebuilt_is.ranges[0].high_val[0].get_int64(), 30);

    // GroupRangesByCols rebuild on both IndexScan and TableScan when group_by_col_idxs is set.
    let eq0 = new_function(
        &*ctx.expr_ctx,
        ast_func::EQ,
        new_field_type(TypeLonglong),
        vec![Arc::new(Expr::Column((*k_col).clone())), param_expr(0, 1)],
    )
    .unwrap();
    let eq1 = new_function(
        &*ctx.expr_ctx,
        ast_func::EQ,
        new_field_type(TypeLonglong),
        vec![Arc::new(Expr::Column((*k_col).clone())), param_expr(1, 2)],
    )
    .unwrap();
    let or_cond = new_function(
        &*ctx.expr_ctx,
        ast_func::LogicOr,
        new_field_type(TypeLonglong),
        vec![eq0, eq1],
    )
    .unwrap();

    let mut is_grp = PhysicalIndexScan {
        table: Arc::clone(&tbl),
        index: Arc::clone(&idx),
        idx_cols: vec![Arc::clone(&k_col)].into(),
        idx_col_lens: vec![UnspecifiedLength].into(),
        access_condition: vec![Arc::clone(&or_cond)].into(),
        columns: tbl.columns.clone().unwrap().into(),
        ranges: vec![r1.clone()],
        group_by_col_idxs: vec![0],
        ..Default::default()
    }
    .init(&ctx, 0);
    is_grp.set_schema(Schema::default());
    let mut ir_grp: PhysicalPlanRef = Arc::new(
        PhysicalIndexReader {
            index_plan: Some(Arc::new(is_grp)),
            ..Default::default()
        }
        .init(&ctx, 0),
    );
    rebuild_range(&mut ctx_diff, &mut ir_grp).unwrap();
    let ir_grp = ir_grp
        .as_any()
        .downcast_ref::<PhysicalIndexReader>()
        .unwrap();
    let is_grp = ir_grp.index_plans[0]
        .as_any()
        .downcast_ref::<PhysicalIndexScan>()
        .unwrap();
    assert_eq!(is_grp.grouped_ranges.len(), 2);
    assert_eq!(is_grp.grouped_ranges[0][0].low_val[0].get_int64(), 20);
    assert_eq!(is_grp.grouped_ranges[1][0].low_val[0].get_int64(), 30);

    // TableScan with pk_is_handle and group_by_col_idxs = [0]: rebuilds grouped_ranges via
    // GroupRangesByCols.
    let pk_eq0 = new_function(
        &*ctx.expr_ctx,
        ast_func::EQ,
        new_field_type(TypeLonglong),
        vec![Arc::new(Expr::Column((*id_col).clone())), param_expr(0, 1)],
    )
    .unwrap();
    let pk_eq1 = new_function(
        &*ctx.expr_ctx,
        ast_func::EQ,
        new_field_type(TypeLonglong),
        vec![Arc::new(Expr::Column((*id_col).clone())), param_expr(1, 2)],
    )
    .unwrap();
    let pk_or = new_function(
        &*ctx.expr_ctx,
        ast_func::LogicOr,
        new_field_type(TypeLonglong),
        vec![pk_eq0, pk_eq1],
    )
    .unwrap();
    let mut ts_grp = PhysicalTableScan {
        table: Arc::clone(&tbl),
        columns: tbl.columns.clone().unwrap().into(),
        access_condition: vec![pk_or].into(),
        ranges: vec![r1],
        group_by_col_idxs: vec![0],
        ..Default::default()
    }
    .init(&ctx, 0);
    ts_grp.set_schema(new_schema(vec![Arc::clone(&id_col)]));
    let mut tr_grp: PhysicalPlanRef = Arc::new(
        PhysicalTableReader {
            table_plan: Some(Arc::new(ts_grp)),
            ..Default::default()
        }
        .init(&ctx, 0),
    );
    rebuild_range(&mut ctx_diff, &mut tr_grp).unwrap();
    let tr_grp = tr_grp
        .as_any()
        .downcast_ref::<PhysicalTableReader>()
        .unwrap();
    let ts_grp = tr_grp.table_plans[0]
        .as_any()
        .downcast_ref::<PhysicalTableScan>()
        .unwrap();
    assert_eq!(ts_grp.grouped_ranges.len(), 2);
    assert_eq!(ts_grp.grouped_ranges[0][0].low_val[0].get_int64(), 20);
    assert_eq!(ts_grp.grouped_ranges[1][0].low_val[0].get_int64(), 30);
}

#[test]
fn index_lookup_reader_seal_paging_hash_heap_size_and_rebuild() {
    use crate::base::PhysicalPlan;
    use crate::core::physical_plans::{
        PhysicalIndexLookUpReader, PhysicalIndexScan, PhysicalLocalIndexLookUp, PhysicalTableScan,
    };
    use crate::core::plan_cache_heap_size::{
        plan_cache_value_heap_size, plan_structure_hash, seal_plan,
    };
    use crate::core::plan_cache_rebuild::rebuild_range;
    use crate::core::plan_cacheable_checker::is_physical_plan_cacheable;
    use crate::property::StatsInfo;
    use crate::util::optimizetrace::new_default_plan_cost_option;
    use crate::util::path::{INDEX_LOOK_UP_PUSH_DOWN_BY_SYS_VAR, INDEX_LOOK_UP_PUSH_DOWN_NONE};
    use std::sync::atomic::Ordering;
    use tidb_base::mysql::{PriKeyFlag, TypeLonglong};
    use tidb_expression::constant::{Constant, ParamMarker};
    use tidb_expression::scalar_function::{ast_func, new_function};
    use tidb_expression::{Column, Expr, ExprRef, new_schema};
    use tidb_model::{ColumnInfo, IndexColumn, IndexInfo, TableInfo};
    use tidb_parser::model::CIStr;
    use tidb_parser::types::UnspecifiedLength;
    use tidb_sessionctx::exprstatic as es;
    use tidb_sessionctx::ranger::Range;
    use tidb_types::datum::{Datum, new_int_datum};
    use tidb_types::field_type::new_field_type;

    fn make_ctx<'a>(
        vars: &'a mut tidb_sessionctx::variable::session::SessionVars,
        params: &[Datum],
    ) -> crate::planctx::PlanCtx<'a> {
        let ev = es::new_eval_context(vec![es::with_param_list(params)]);
        let ectx = es::new_expr_context(vec![es::with_eval_ctx(ev)]);
        crate::planctx::PlanCtx::new(vars, ectx)
    }

    let mut vars = tidb_sessionctx::variable::session::SessionVars::new(Box::new(NoGlobals));
    vars.current_db = "test".to_owned();
    vars.enable_paging = true;
    let ctx = make_ctx(&mut vars, &[new_int_datum(1), new_int_datum(10)]);

    let mut id_ft = new_field_type(TypeLonglong);
    id_ft.add_flag(PriKeyFlag);
    let id_col = Arc::new(Column {
        unique_id: 1,
        id: 1,
        index: 0,
        ret_type: Arc::new(id_ft.clone()),
        ..Default::default()
    });
    let k_col = Arc::new(Column {
        unique_id: 2,
        id: 2,
        index: 0,
        ret_type: Arc::new(new_field_type(TypeLonglong)),
        ..Default::default()
    });
    let c_col = Arc::new(Column {
        unique_id: 3,
        id: 3,
        index: 1,
        ret_type: Arc::new(new_field_type(TypeLonglong)),
        ..Default::default()
    });
    let tbl = Arc::new(TableInfo {
        id: 10,
        name: CIStr::new("t_lookup"),
        pk_is_handle: true,
        columns: Some(vec![
            Arc::new(ColumnInfo {
                id: 1,
                name: CIStr::new("id"),
                offset: 0,
                field_type: id_ft,
                ..Default::default()
            }),
            Arc::new(ColumnInfo {
                id: 2,
                name: CIStr::new("k"),
                offset: 1,
                field_type: new_field_type(TypeLonglong),
                ..Default::default()
            }),
            Arc::new(ColumnInfo {
                id: 3,
                name: CIStr::new("c"),
                offset: 2,
                field_type: new_field_type(TypeLonglong),
                ..Default::default()
            }),
        ]),
        ..Default::default()
    });
    let idx = Arc::new(IndexInfo {
        id: 1,
        name: CIStr::new("idx_k"),
        columns: Some(vec![IndexColumn {
            name: CIStr::new("k"),
            offset: 1,
            length: UnspecifiedLength,
            ..Default::default()
        }]),
        ..Default::default()
    });

    let param_expr = |pos: i64, val: i64| -> ExprRef {
        let mut c = Constant::new(new_int_datum(val), new_field_type(TypeLonglong));
        c.param_marker = Some(ParamMarker { order: pos });
        Arc::new(Expr::Constant(c))
    };

    let ge = new_function(
        &*ctx.expr_ctx,
        ast_func::GE,
        new_field_type(TypeLonglong),
        vec![Arc::new(Expr::Column((*k_col).clone())), param_expr(0, 1)],
    )
    .unwrap();
    let le = new_function(
        &*ctx.expr_ctx,
        ast_func::LE,
        new_field_type(TypeLonglong),
        vec![Arc::new(Expr::Column((*k_col).clone())), param_expr(1, 10)],
    )
    .unwrap();

    let r1 = Range {
        low_val: vec![new_int_datum(1)],
        high_val: vec![new_int_datum(10)],
        collators: vec![tidb_types::collate::get_binary_collator()],
        ..Default::default()
    };

    let build_lookup = |push_by| -> PhysicalPlanRef {
        let mut is = PhysicalIndexScan {
            table: Arc::clone(&tbl),
            index: Arc::clone(&idx),
            idx_cols: vec![Arc::clone(&k_col)].into(),
            idx_col_lens: vec![UnspecifiedLength].into(),
            access_condition: vec![Arc::clone(&ge), Arc::clone(&le)].into(),
            columns: tbl.columns.clone().unwrap().into(),
            ranges: vec![r1.clone()],
            data_source_schema: Some(new_schema(vec![Arc::clone(&k_col), Arc::clone(&id_col)])),
            ..Default::default()
        }
        .init(&ctx, 0);
        is.set_schema(new_schema(vec![Arc::clone(&k_col), Arc::clone(&id_col)]));
        is.set_stats(Some(Arc::new(StatsInfo {
            row_count: 10.0,
            ..Default::default()
        })));
        let mut ts = PhysicalTableScan {
            table: Arc::clone(&tbl),
            columns: tbl.columns.clone().unwrap().into(),
            tbl_cols: vec![Arc::clone(&id_col), Arc::clone(&k_col), Arc::clone(&c_col)].into(),
            ..Default::default()
        }
        .init(&ctx, 0);
        ts.set_schema(new_schema(vec![Arc::clone(&c_col)]));
        ts.set_stats(Some(Arc::new(StatsInfo {
            row_count: 10.0,
            ..Default::default()
        })));
        let reader = PhysicalIndexLookUpReader {
            index_plan: Some(Arc::new(is)),
            table_plan: Some(Arc::new(ts)),
            expected_cnt: 100, // <= paging::Threshold (960)
            ..Default::default()
        }
        .init(&ctx, 0, push_by);
        Arc::new(reader)
    };

    for (label, push_by) in [
        ("normal", INDEX_LOOK_UP_PUSH_DOWN_NONE),
        ("pushdown", INDEX_LOOK_UP_PUSH_DOWN_BY_SYS_VAR),
    ] {
        let plan = build_lookup(push_by);
        assert!(plan.instance_cacheable(), "{label}");
        let (ok, reason) = is_physical_plan_cacheable(ctx.vars, &plan, 2, 0, false).unwrap();
        assert!(ok, "{label}: {reason}");

        // Seal both subtrees; costing a sealed IndexLookUpReader must NOT mutate `paging` (A3 §3.6).
        seal_plan(&*plan);
        let ilr = plan
            .as_any()
            .downcast_ref::<PhysicalIndexLookUpReader>()
            .unwrap();
        assert!(ilr.index_plan.as_ref().unwrap().base_physical().is_sealed());
        assert!(ilr.table_plan.as_ref().unwrap().base_physical().is_sealed());
        let hash_before = plan_structure_hash(&*plan);
        let opt = new_default_plan_cost_option();
        let _ = ilr
            .get_plan_cost_ver2(&ctx, crate::property::RootTaskType, &opt)
            .unwrap();
        assert!(
            !ilr.paging.load(Ordering::Relaxed),
            "{label}: sealed plan must not mutate paging"
        );
        assert_eq!(plan_structure_hash(&*plan), hash_before, "{label}");

        // HeapSizer accounts for IndexLookUpReader and both subtrees.
        let val = PlanCacheValue::for_test(Arc::clone(&plan), 0, Vec::new());
        assert!(plan_cache_value_heap_size(&val) > 512, "{label}");

        // Same params -> zero copy (Arc::ptr_eq and 0 clone_node calls).
        let mut vars_same =
            tidb_sessionctx::variable::session::SessionVars::new(Box::new(NoGlobals));
        vars_same.current_db = "test".to_owned();
        let mut ctx_same = make_ctx(&mut vars_same, &[new_int_datum(1), new_int_datum(10)]);
        let mut rebuilt_same = Arc::clone(&plan);
        let copies_before = crate::physicalop::clone_node_calls();
        rebuild_range(&mut ctx_same, &mut rebuilt_same).unwrap();
        assert_eq!(
            crate::physicalop::clone_node_calls(),
            copies_before,
            "{label}"
        );
        assert!(Arc::ptr_eq(&rebuilt_same, &plan), "{label}");

        // Different params -> path-copies IndexLookUpReader + IndexScan; in pushdown mode,
        // preserves LocalIndexLookUp's children[1] TableRowIDScan Arc and index_plans_un_nature_orders!
        let mut vars_diff =
            tidb_sessionctx::variable::session::SessionVars::new(Box::new(NoGlobals));
        vars_diff.current_db = "test".to_owned();
        let mut ctx_diff = make_ctx(&mut vars_diff, &[new_int_datum(20), new_int_datum(30)]);
        let mut rebuilt_diff = Arc::clone(&plan);
        rebuild_range(&mut ctx_diff, &mut rebuilt_diff).unwrap();
        assert!(!Arc::ptr_eq(&rebuilt_diff, &plan), "{label}");
        assert_eq!(plan_structure_hash(&*plan), hash_before, "{label}");

        let new_ilr = rebuilt_diff
            .as_any()
            .downcast_ref::<PhysicalIndexLookUpReader>()
            .unwrap();
        let new_is = new_ilr.index_plans[0]
            .as_any()
            .downcast_ref::<PhysicalIndexScan>()
            .unwrap();
        assert_eq!(new_is.ranges.len(), 1, "{label}");
        assert_eq!(new_is.ranges[0].low_val[0].get_int64(), 20, "{label}");
        assert_eq!(new_is.ranges[0].high_val[0].get_int64(), 30, "{label}");

        if push_by == INDEX_LOOK_UP_PUSH_DOWN_BY_SYS_VAR {
            assert_eq!(new_ilr.index_plans.len(), 3);
            assert_eq!(new_ilr.index_plans_un_nature_orders.get(&0), Some(&2));
            let old_local = ilr
                .index_plan
                .as_ref()
                .unwrap()
                .as_any()
                .downcast_ref::<PhysicalLocalIndexLookUp>()
                .unwrap();
            let new_local = new_ilr
                .index_plan
                .as_ref()
                .unwrap()
                .as_any()
                .downcast_ref::<PhysicalLocalIndexLookUp>()
                .unwrap();
            // Right child (TableRowIDScan) was untouched and shares the cached Arc.
            assert!(Arc::ptr_eq(
                &old_local.children()[1],
                &new_local.children()[1]
            ));
        }
    }
}

/// Regression test for H1-H3 + `BasePhysicalPlan::sealed_cost`:
/// 1. Cloning / reading a sealed `BasePhysicalPlan`'s cost memo is lock-free (does not acquire
///    `self.cost` mutex, verified deterministically by holding `self.cost.lock()` on the same
///    thread while cloning and calling `with_cost`).
/// 2. Path-copying sealed `PointGetPlan`, `PhysicalProjection`, and `PhysicalIndexLookUpReader`
///    preserves per-element `Arc::strong_count` across `Schema.columns`, `NameSlice`, `ColInfos`,
///    `PointGetPlan.{cols_field_type,access_cols}`, and `PhysicalProjection.exprs`.
#[test]
fn wide_table_sealed_plan_clone_is_cow_and_lock_free() {
    use tidb_base::mysql::TypeLonglong;
    use tidb_expression::{Column, Expr, ExprRef, new_schema};
    use tidb_model::{ColInfos, TableInfo};
    use tidb_types::CowVec;
    use tidb_types::field_name::{FieldName, NameSlice};
    use tidb_types::field_type::new_field_type;

    use crate::core::physical_plans::PhysicalProjection;
    use crate::core::point_get_plan::PointGetPlan;

    // 1. Sealed BasePhysicalPlan::clone() and with_cost() must never touch `self.cost` mutex.
    let base = crate::physicalop::BasePhysicalPlan::default();
    {
        let mut c = base.cost.lock();
        c.plan_cost_init = true;
        c.plan_cost = 42.5;
    }
    base.seal();
    let _held_lock = base.cost.lock();
    let cloned_base = base.clone();
    assert!(base.with_cost(|c| c.plan_cost_init && c.plan_cost == 42.5));
    assert!(cloned_base.with_cost(|c| c.plan_cost_init && c.plan_cost == 42.5));
    assert!(!cloned_base.is_sealed());
    drop(_held_lock);

    // 2. Wide-table PointGetPlan (H1 + H2) and PhysicalProjection (H1 + H3) keep element Arc
    //    refcounts completely unchanged across structural clones.
    const W: usize = 64;
    let col_infos: Vec<Arc<tidb_model::ColumnInfo>> = (0..W)
        .map(|i| {
            Arc::new(tidb_model::ColumnInfo {
                id: (i + 1) as i64,
                name: tidb_parser::model::CIStr::new(&format!("c{i}")),
                offset: i as isize,
                field_type: new_field_type(TypeLonglong),
                state: tidb_model::StatePublic,
                ..Default::default()
            })
        })
        .collect();
    let tbl = Arc::new(TableInfo {
        id: 77,
        name: tidb_parser::model::CIStr::new("wide_cow"),
        columns: Some(col_infos),
        pk_is_handle: true,
        state: tidb_model::StatePublic,
        ..Default::default()
    });
    let schema_cols: Vec<Arc<Column>> = (0..W)
        .map(|i| {
            Arc::new(Column {
                id: (i + 1) as i64,
                unique_id: (i + 1) as i64,
                index: i as isize,
                ret_type: Arc::new(new_field_type(TypeLonglong)),
                ..Default::default()
            })
        })
        .collect();
    let output_names: NameSlice = (0..W)
        .map(|i| {
            Arc::new(FieldName {
                col_name: tidb_parser::model::CIStr::new(&format!("c{i}")),
                ..Default::default()
            })
        })
        .collect();
    let field_types: CowVec<Arc<tidb_parser::types::FieldType>> = (0..W)
        .map(|_| Arc::new(new_field_type(TypeLonglong)))
        .collect();
    let exprs: CowVec<ExprRef> = schema_cols
        .iter()
        .map(|c| Arc::new(Expr::Column((**c).clone())))
        .collect();

    let pg = PointGetPlan {
        schema: new_schema(schema_cols.clone()),
        tbl_info: Arc::clone(&tbl),
        columns: ColInfos::from_table(Arc::clone(&tbl)),
        output_names: output_names.clone(),
        cols_field_type: field_types.clone(),
        access_cols: CowVec::from(schema_cols.clone()),
        unfold_from_wild_card: CowVec::from(vec![true; W]),
        ..Default::default()
    };
    pg.base.seal();

    let mut proj = PhysicalProjection {
        exprs: exprs.clone(),
        ..Default::default()
    };
    proj.sp.set_schema(Some(new_schema(schema_cols)));
    proj.sp.base.seal();

    let col_info_sc = Arc::strong_count(&tbl.columns.as_ref().unwrap()[0]);
    let schema_col_sc = Arc::strong_count(&pg.schema.columns[0]);
    let name_sc = Arc::strong_count(&pg.output_names[0]);
    let ft_sc = Arc::strong_count(&pg.cols_field_type[0]);
    let expr_sc = Arc::strong_count(&proj.exprs[0]);

    let pg_copy = pg.clone();
    let proj_copy = proj.clone();
    assert_eq!(
        Arc::strong_count(&tbl.columns.as_ref().unwrap()[0]),
        col_info_sc
    );
    assert_eq!(Arc::strong_count(&pg.schema.columns[0]), schema_col_sc);
    assert_eq!(Arc::strong_count(&pg.output_names[0]), name_sc);
    assert_eq!(Arc::strong_count(&pg.cols_field_type[0]), ft_sc);
    assert_eq!(Arc::strong_count(&proj.exprs[0]), expr_sc);
    assert!(pg.schema.columns.ptr_eq(&pg_copy.schema.columns));
    assert!(pg.output_names.ptr_eq(&pg_copy.output_names));
    assert!(proj.exprs.ptr_eq(&proj_copy.exprs));
}

/// Multi-threaded concurrent rebuild test (S1) covering all three H1–H3 plan shapes
/// (`point_get`, `index_lookup`, `proj_range`):
/// - Runs 8 threads in parallel (synchronized at a barrier) rebuilding the SAME sealed
///   cached plan with distinct per-thread/per-iteration parameters.
/// - Asserts every rebuilt plan reflects only that thread/iteration's parameters.
/// - Asserts the cached plan's full recursive snapshot (ranges, access conditions,
///   children/subplans, cost, sealed flag, and structure hash) is unchanged after all
///   concurrent rebuilds complete.
#[test]
fn concurrent_sealed_plan_rebuild_isolates_params_and_preserves_cached_plan() {
    use std::sync::Barrier;
    use tidb_base::mysql::{NotNullFlag, PriKeyFlag, TypeLong, TypeLonglong, TypeVarchar};
    use tidb_expression::constant::{Constant, ParamMarker};
    use tidb_expression::scalar_function::{ast_func, new_function};
    use tidb_expression::{Column, Expr, ExprRef, new_schema};
    use tidb_kv::key::{Handle, IntHandle};
    use tidb_model::{ColInfos, ColumnInfo, IndexColumn, IndexInfo, StatePublic, TableInfo};
    use tidb_parser::model::CIStr;
    use tidb_parser::types::UnspecifiedLength;
    use tidb_sessionctx::exprstatic as es;
    use tidb_sessionctx::ranger::Range;
    use tidb_types::datum::{Datum, new_int_datum};
    use tidb_types::field_name::{FieldName, NameSlice};
    use tidb_types::field_type::new_field_type;

    use crate::base::{PhysicalKind, PhysicalPlan};
    use crate::core::physical_plans::{
        PhysicalIndexLookUpReader, PhysicalIndexScan, PhysicalProjection, PhysicalTableReader,
        PhysicalTableScan,
    };
    use crate::core::plan_cache_heap_size::{plan_structure_hash, seal_plan};
    use crate::core::plan_cache_rebuild::rebuild_plan4_cached_plan;
    use crate::core::point_get_plan::PointGetPlan;
    use crate::physicalop::PhysicalPlanRef;
    use crate::planctx::PlanCtx;
    use crate::util::path::INDEX_LOOK_UP_PUSH_DOWN_NONE;

    #[derive(Debug, PartialEq, Eq)]
    struct NodeSnapshot {
        kind: PhysicalKind,
        id: i32,
        sealed: bool,
        cost: (bool, u64, u64),
        children_ids: Vec<i32>,
        ranges: String,
        conditions: String,
    }

    fn snapshot_plan(p: &PhysicalPlanRef, out: &mut Vec<NodeSnapshot>) {
        let b = p.base_physical();
        let sealed = b.is_sealed();
        let cost = b.with_cost(|c| {
            (
                c.plan_cost_init,
                c.plan_cost.to_bits(),
                c.plan_cost_ver2.get_cost().to_bits(),
            )
        });
        let mut ranges = String::new();
        let mut conditions = String::new();
        match p.kind() {
            PhysicalKind::PointGet => {
                let pg = p.as_any().downcast_ref::<PointGetPlan>().unwrap();
                ranges = format!("handle={:?},idx_vals={:?}", pg.handle, pg.index_values);
                conditions = format!(
                    "cols={},handle_const={:?}",
                    pg.columns.len(),
                    pg.handle_constant.is_some()
                );
            }
            PhysicalKind::IndexScan => {
                let is = p.as_any().downcast_ref::<PhysicalIndexScan>().unwrap();
                ranges = format!("{:?}", is.ranges);
                conditions = format!("{:?}", is.access_condition.as_slice());
            }
            PhysicalKind::TableScan => {
                let ts = p.as_any().downcast_ref::<PhysicalTableScan>().unwrap();
                ranges = format!("{:?}", ts.ranges);
                conditions = format!("{:?}", ts.access_condition.as_slice());
            }
            PhysicalKind::Projection => {
                let pr = p.as_any().downcast_ref::<PhysicalProjection>().unwrap();
                conditions = format!("exprs_len={}", pr.exprs.len());
            }
            _ => {}
        }
        out.push(NodeSnapshot {
            kind: p.kind(),
            id: p.id(),
            sealed,
            cost,
            children_ids: p.children().iter().map(|c| c.id()).collect(),
            ranges,
            conditions,
        });
        for c in p.children() {
            snapshot_plan(c, out);
        }
        match p.kind() {
            PhysicalKind::TableReader => {
                let tr = p.as_any().downcast_ref::<PhysicalTableReader>().unwrap();
                if let Some(tp) = &tr.table_plan {
                    snapshot_plan(tp, out);
                }
                for tp in &tr.table_plans {
                    snapshot_plan(tp, out);
                }
            }
            PhysicalKind::IndexLookUpReader => {
                let il = p
                    .as_any()
                    .downcast_ref::<PhysicalIndexLookUpReader>()
                    .unwrap();
                if let Some(ip) = &il.index_plan {
                    snapshot_plan(ip, out);
                }
                if let Some(tp) = &il.table_plan {
                    snapshot_plan(tp, out);
                }
                for ip in &il.index_plans {
                    snapshot_plan(ip, out);
                }
                for tp in il.table_plans.as_slice() {
                    snapshot_plan(tp, out);
                }
            }
            _ => {}
        }
    }

    fn make_ctx<'a>(
        vars: &'a mut tidb_sessionctx::variable::session::SessionVars,
        params: &[Datum],
    ) -> PlanCtx<'a> {
        let ev = es::new_eval_context(vec![es::with_param_list(params)]);
        let ectx = es::new_expr_context(vec![es::with_eval_ctx(ev)]);
        PlanCtx::new(vars, ectx)
    }

    fn param_const(order: i64, val: i64) -> ExprRef {
        let mut c = Constant::new(new_int_datum(val), new_field_type(TypeLonglong));
        c.param_marker = Some(ParamMarker { order });
        Arc::new(Expr::Constant(c))
    }

    // Build a 147-column wide table (`id` PK, `group_id` indexed, `c2..c146`).
    const NUM_COLS: usize = 147;
    let mut col_infos = Vec::with_capacity(NUM_COLS);
    let mut schema_cols = Vec::with_capacity(NUM_COLS);
    let mut output_names_vec = Vec::with_capacity(NUM_COLS);
    for i in 0..NUM_COLS {
        let (name, ft) = if i == 0 {
            let mut ft = new_field_type(TypeLonglong);
            ft.add_flag(PriKeyFlag | NotNullFlag);
            ("id".to_owned(), ft)
        } else if i == 1 {
            let mut ft = new_field_type(TypeLonglong);
            ft.add_flag(NotNullFlag);
            ("group_id".to_owned(), ft)
        } else if i % 3 == 0 {
            let mut ft = new_field_type(TypeVarchar);
            ft.set_flen(64);
            (format!("c{i}"), ft)
        } else {
            (format!("c{i}"), new_field_type(TypeLong))
        };
        col_infos.push(Arc::new(ColumnInfo {
            id: (i + 1) as i64,
            name: CIStr::new(&name),
            offset: i as isize,
            field_type: ft.clone(),
            state: StatePublic,
            ..Default::default()
        }));
        schema_cols.push(Arc::new(Column {
            id: (i + 1) as i64,
            unique_id: (i + 1) as i64,
            index: i as isize,
            ret_type: Arc::new(ft),
            ..Default::default()
        }));
        output_names_vec.push(Arc::new(FieldName {
            db_name: CIStr::new("test"),
            tbl_name: CIStr::new("wide_t"),
            col_name: CIStr::new(&name),
            ..Default::default()
        }));
    }
    let idx_group = Arc::new(IndexInfo {
        id: 1,
        name: CIStr::new("idx_group"),
        table: CIStr::new("wide_t"),
        columns: Some(vec![IndexColumn {
            name: CIStr::new("group_id"),
            offset: 1,
            length: -1,
            use_changing_type: false,
        }]),
        state: StatePublic,
        ..Default::default()
    });
    let tbl = Arc::new(TableInfo {
        id: 100,
        name: CIStr::new("wide_t"),
        columns: Some(col_infos),
        indices: Some(vec![Arc::clone(&idx_group)]),
        pk_is_handle: true,
        state: StatePublic,
        ..Default::default()
    });
    let output_names: NameSlice = output_names_vec.into();
    let id_col = Arc::clone(&schema_cols[0]);
    let group_col = Arc::clone(&schema_cols[1]);

    let mut init_vars = tidb_sessionctx::variable::session::SessionVars::new(Box::new(NoGlobals));
    init_vars.current_db = "test".to_owned();
    let init_ctx = make_ctx(&mut init_vars, &[new_int_datum(1), new_int_datum(101)]);

    // -----------------------------------------------------------------------
    // Scenario 1: point_get (`PointGetPlan`)
    // -----------------------------------------------------------------------
    let mut handle_c = Constant::new(new_int_datum(1), new_field_type(TypeLonglong));
    handle_c.param_marker = Some(ParamMarker { order: 0 });
    let pg = PointGetPlan {
        db_name: "test".to_owned(),
        schema: new_schema(schema_cols.clone()),
        tbl_info: Arc::clone(&tbl),
        columns: ColInfos::from_table(Arc::clone(&tbl)),
        output_names: output_names.clone(),
        handle: Some(Handle::Int(IntHandle(1))),
        handle_constant: Some(Arc::new(handle_c)),
        handle_field_type: Some(Arc::new(new_field_type(TypeLonglong))),
        ..Default::default()
    };
    pg.base.cost.lock().plan_cost_init = true;
    pg.base.cost.lock().plan_cost = 12.25;
    let cached_pg: PhysicalPlanRef = Arc::new(pg);
    seal_plan(cached_pg.as_ref());

    // -----------------------------------------------------------------------
    // Scenario 2: index_lookup (`PhysicalIndexLookUpReader -> IndexScan + TableScan`)
    // -----------------------------------------------------------------------
    let eq_group = new_function(
        &*init_ctx.expr_ctx,
        ast_func::EQ,
        new_field_type(TypeLonglong),
        vec![
            Arc::new(Expr::Column((*group_col).clone())),
            param_const(0, 1),
        ],
    )
    .unwrap();
    let init_idx_range = Range {
        low_val: vec![new_int_datum(1)],
        high_val: vec![new_int_datum(1)],
        collators: vec![tidb_types::collate::get_collator("binary")],
        ..Default::default()
    };
    let mut is_node = PhysicalIndexScan {
        table: Arc::clone(&tbl),
        index: Arc::clone(&idx_group),
        idx_cols: vec![Arc::clone(&group_col)].into(),
        idx_col_lens: vec![UnspecifiedLength].into(),
        access_condition: vec![eq_group].into(),
        columns: ColInfos::from_table(Arc::clone(&tbl)),
        ranges: vec![init_idx_range],
        ..Default::default()
    }
    .init(&init_ctx, 0);
    is_node.set_schema(new_schema(vec![
        Arc::clone(&group_col),
        Arc::clone(&id_col),
    ]));
    is_node.sp.base.cost.lock().plan_cost_init = true;
    is_node.sp.base.cost.lock().plan_cost = 25.5;
    let is_ref: PhysicalPlanRef = Arc::new(is_node);

    let mut ts_lookup = PhysicalTableScan {
        table: Arc::clone(&tbl),
        columns: ColInfos::from_table(Arc::clone(&tbl)),
        ..Default::default()
    }
    .init(&init_ctx, 0);
    ts_lookup.set_schema(new_schema(schema_cols.clone()));
    ts_lookup.sp.base.cost.lock().plan_cost_init = true;
    ts_lookup.sp.base.cost.lock().plan_cost = 33.75;
    let ts_lookup_ref: PhysicalPlanRef = Arc::new(ts_lookup);

    let mut il_node = PhysicalIndexLookUpReader {
        index_plan: Some(Arc::clone(&is_ref)),
        table_plan: Some(Arc::clone(&ts_lookup_ref)),
        index_plans: vec![is_ref],
        table_plans: vec![ts_lookup_ref].into(),
        ..Default::default()
    }
    .init(&init_ctx, 0, INDEX_LOOK_UP_PUSH_DOWN_NONE);
    il_node.sp.set_schema(Some(new_schema(schema_cols.clone())));
    il_node.sp.base.cost.lock().plan_cost_init = true;
    il_node.sp.base.cost.lock().plan_cost = 59.25;
    let cached_il: PhysicalPlanRef = Arc::new(il_node);
    seal_plan(cached_il.as_ref());

    // -----------------------------------------------------------------------
    // Scenario 3: proj_range (`PhysicalProjection -> PhysicalTableReader -> PhysicalTableScan`)
    // -----------------------------------------------------------------------
    let ge_id = new_function(
        &*init_ctx.expr_ctx,
        ast_func::GE,
        new_field_type(TypeLonglong),
        vec![Arc::new(Expr::Column((*id_col).clone())), param_const(0, 1)],
    )
    .unwrap();
    let le_id = new_function(
        &*init_ctx.expr_ctx,
        ast_func::LE,
        new_field_type(TypeLonglong),
        vec![
            Arc::new(Expr::Column((*id_col).clone())),
            param_const(1, 101),
        ],
    )
    .unwrap();
    let init_pk_range = Range {
        low_val: vec![new_int_datum(1)],
        high_val: vec![new_int_datum(101)],
        collators: vec![tidb_types::collate::get_collator("binary")],
        ..Default::default()
    };
    let mut ts_range = PhysicalTableScan {
        table: Arc::clone(&tbl),
        columns: ColInfos::from_table(Arc::clone(&tbl)),
        access_condition: vec![ge_id, le_id].into(),
        ranges: vec![init_pk_range],
        ..Default::default()
    }
    .init(&init_ctx, 0);
    ts_range.set_schema(new_schema(schema_cols.clone()));
    ts_range.sp.base.cost.lock().plan_cost_init = true;
    ts_range.sp.base.cost.lock().plan_cost = 41.0;
    let ts_range_ref: PhysicalPlanRef = Arc::new(ts_range);

    let mut tr_node = PhysicalTableReader {
        table_plan: Some(Arc::clone(&ts_range_ref)),
        table_plans: vec![ts_range_ref],
        ..Default::default()
    }
    .init(&init_ctx, 0);
    tr_node.sp.set_schema(Some(new_schema(schema_cols.clone())));
    tr_node.sp.base.cost.lock().plan_cost_init = true;
    tr_node.sp.base.cost.lock().plan_cost = 51.0;
    let tr_ref: PhysicalPlanRef = Arc::new(tr_node);

    let proj_exprs: Vec<ExprRef> = schema_cols
        .iter()
        .map(|c| Arc::new(Expr::Column((**c).clone())))
        .collect();
    let mut proj_node = PhysicalProjection {
        exprs: proj_exprs.into(),
        ..Default::default()
    }
    .init(&init_ctx, None, 0, vec![None]);
    proj_node.set_children(vec![tr_ref]);
    proj_node.sp.set_schema(Some(new_schema(schema_cols)));
    proj_node.sp.base.cost.lock().plan_cost_init = true;
    proj_node.sp.base.cost.lock().plan_cost = 61.5;
    let cached_proj: PhysicalPlanRef = Arc::new(proj_node);
    seal_plan(cached_proj.as_ref());

    // Run 8 concurrent threads x 200 iterations on each sealed cached plan.
    const THREADS: usize = 8;
    const ITERS: usize = 200;

    fn run_concurrent_check<F>(name: &str, cached: &PhysicalPlanRef, verify_rebuilt: F)
    where
        F: Fn(&PhysicalPlanRef, i64) + Sync,
    {
        let mut before_snap = Vec::new();
        snapshot_plan(cached, &mut before_snap);
        let before_hash = plan_structure_hash(cached.as_ref());
        assert!(
            before_snap.iter().all(|n| n.sealed),
            "{name}: every node in cached plan must be sealed before rebuild"
        );

        let barrier = Barrier::new(THREADS);
        std::thread::scope(|s| {
            for tid in 0..THREADS {
                let barrier = &barrier;
                let verify = &verify_rebuilt;
                s.spawn(move || {
                    let mut vars =
                        tidb_sessionctx::variable::session::SessionVars::new(Box::new(NoGlobals));
                    vars.current_db = "test".to_owned();
                    vars.stmt_ctx().plan_cache_tracker.restore(
                        tidb_base::contextutil::PlanCacheState {
                            use_cache: true,
                            ..Default::default()
                        },
                    );
                    barrier.wait();
                    for iter in 0..ITERS {
                        let p = ((tid + 1) * 10_000 + iter + 1) as i64;
                        let params = [new_int_datum(p), new_int_datum(p + 100)];
                        let mut ctx = make_ctx(&mut vars, &params);
                        let plan = Arc::clone(cached);
                        let rebuilt = rebuild_plan4_cached_plan(&mut ctx, &plan)
                            .expect("rebuild_plan4_cached_plan must succeed")
                            .unwrap_or_else(|| panic!("{name}: rebuild returned None for p={p}"));
                        verify(&rebuilt, p);
                    }
                });
            }
        });

        let mut after_snap = Vec::new();
        snapshot_plan(cached, &mut after_snap);
        let after_hash = plan_structure_hash(cached.as_ref());
        assert_eq!(
            after_snap, before_snap,
            "{name}: cached plan mutated during concurrent rebuilds"
        );
        assert_eq!(
            after_hash, before_hash,
            "{name}: cached plan structure hash changed during concurrent rebuilds"
        );
    }

    run_concurrent_check("point_get", &cached_pg, |rebuilt, p| {
        let pg = rebuilt
            .as_any()
            .downcast_ref::<PointGetPlan>()
            .expect("expected PointGetPlan");
        assert_eq!(pg.handle.as_ref().map(|h| h.int_value()), Some(p));
    });

    run_concurrent_check("index_lookup", &cached_il, |rebuilt, p| {
        let il = rebuilt
            .as_any()
            .downcast_ref::<PhysicalIndexLookUpReader>()
            .expect("expected PhysicalIndexLookUpReader");
        let is = il
            .index_plan
            .as_ref()
            .unwrap()
            .as_any()
            .downcast_ref::<PhysicalIndexScan>()
            .expect("expected PhysicalIndexScan");
        assert_eq!(is.ranges.len(), 1);
        assert_eq!(is.ranges[0].low_val[0].get_int64(), p);
        assert_eq!(is.ranges[0].high_val[0].get_int64(), p);
        assert!(!is.ranges[0].low_exclude && !is.ranges[0].high_exclude);
        let is_in_vec = il.index_plans[0]
            .as_any()
            .downcast_ref::<PhysicalIndexScan>()
            .unwrap();
        assert_eq!(is_in_vec.ranges[0].low_val[0].get_int64(), p);
        assert_eq!(is_in_vec.ranges[0].high_val[0].get_int64(), p);
    });

    run_concurrent_check("proj_range", &cached_proj, |rebuilt, p| {
        let proj = rebuilt
            .as_any()
            .downcast_ref::<PhysicalProjection>()
            .expect("expected PhysicalProjection");
        let tr = proj.children()[0]
            .as_any()
            .downcast_ref::<PhysicalTableReader>()
            .expect("expected PhysicalTableReader");
        let ts = tr
            .table_plan
            .as_ref()
            .unwrap()
            .as_any()
            .downcast_ref::<PhysicalTableScan>()
            .expect("expected PhysicalTableScan");
        assert_eq!(ts.ranges.len(), 1);
        assert_eq!(ts.ranges[0].low_val[0].get_int64(), p);
        assert_eq!(ts.ranges[0].high_val[0].get_int64(), p + 100);
        assert!(!ts.ranges[0].low_exclude && !ts.ranges[0].high_exclude);
        let ts_in_vec = tr.table_plans[0]
            .as_any()
            .downcast_ref::<PhysicalTableScan>()
            .unwrap();
        assert_eq!(ts_in_vec.ranges[0].low_val[0].get_int64(), p);
        assert_eq!(ts_in_vec.ranges[0].high_val[0].get_int64(), p + 100);
    });
}

/// Concurrency stress test for lock-free `ArcSwap` shards in `InstancePlanCacheImpl`
/// (`#1571` PR-B): interleaves `get`, `with_cached_value`, `put` under a tight memory limit,
/// LRU `evict`, and `delete_all`, verifying:
/// 1. LRU `last_used` refresh via `with_cached_value` keeps hot entries and evicts cold ones, and
///    no evicted entry is returned by `get` or `with_cached_value` once `evict` returns.
/// 2. Memory usage never exceeds `hard_mem_limit` and never drifts from the exact sum of live
///    entries (`mem_usage() == sum(values)` and `size() == values.len()`).
#[test]
fn concurrent_get_put_evict_memory_limit_no_evicted_read_no_drift() {
    // Part 1: Deterministic LRU + post-eviction visibility check for both get and with_cached_value.
    let pc = new_instance_plan_cache_with_shards(320, 500, 4);
    for k in 1..=5 {
        assert!(put(&pc, k, 100, 0));
    }
    assert_eq!(pc.mem_usage(), 500);
    assert_eq!(pc.size(), 5);
    // Sixth insert must be rejected by hard_mem_limit.
    assert!(!put(&pc, 6, 100, 0));
    assert_eq!(pc.mem_usage(), 500);

    after_last_used_granularity();
    // Refresh keys 1..=3 exclusively via zero-Arc-bump with_cached_value.
    for k in 1..=3 {
        let id = pc
            .with_cached_value(&key(k, 0), &[], |v| v.plan.id())
            .expect("hot key must hit");
        assert_eq!(i64::from(id), k);
    }
    let (_, num_evicted) = pc.evict();
    assert_eq!(num_evicted, 2);
    assert_eq!(pc.mem_usage(), 300);
    assert_eq!(pc.size(), 3);
    // Evicted keys must NEVER be returned by either get() or with_cached_value().
    for k in 4..=5 {
        assert!(pc.get(&key(k, 0), &[]).is_none());
        assert!(
            pc.with_cached_value(&key(k, 0), &[], |v| v.plan.id())
                .is_none()
        );
    }
    for k in 1..=3 {
        assert_eq!(
            pc.with_cached_value(&key(k, 0), &[], |v| v.plan.id()),
            Some(k as i32)
        );
    }

    // Part 2: Concurrent stress across 8 threads (readers, writers, evictor, flusher).
    const SOFT_LIMIT: i64 = 1_500;
    const HARD_LIMIT: i64 = 2_500;
    let pc = Arc::new(new_instance_plan_cache_with_shards(
        SOFT_LIMIT, HARD_LIMIT, 4,
    ));
    let stop = Arc::new(AtomicBool::new(false));
    let mut handles = Vec::new();

    // 4 reader threads hammering get + with_cached_value on overlapping keys.
    for tid in 0..4u64 {
        let pc = Arc::clone(&pc);
        let stop = Arc::clone(&stop);
        handles.push(std::thread::spawn(move || {
            let mut rng = Lcg(100 + tid);
            while !stop.load(Ordering::Relaxed) {
                let k = rng.next(64);
                let kk = key(k, 0);
                if let Some(id) = pc.with_cached_value(&kk, &[], |v| v.plan.id()) {
                    assert_eq!(i64::from(id), k);
                }
                if let Some(v) = pc.get(&kk, &[]) {
                    assert_eq!(i64::from(v.plan.id()), k);
                }
                let mem = pc.mem_usage();
                assert!(
                    (0..=HARD_LIMIT).contains(&mem),
                    "mem_usage out of bounds: {mem}"
                );
            }
        }));
    }

    // 2 writer threads inserting varied-size entries racing against hard_mem_limit & eviction.
    for tid in 0..2u64 {
        let pc = Arc::clone(&pc);
        let stop = Arc::clone(&stop);
        handles.push(std::thread::spawn(move || {
            let mut rng = Lcg(200 + tid);
            while !stop.load(Ordering::Relaxed) {
                let k = rng.next(64);
                let mem = 50 + (rng.next(4) * 50);
                let _ = put(&pc, k, mem, 0);
                let cur_mem = pc.mem_usage();
                assert!(
                    (0..=HARD_LIMIT).contains(&cur_mem),
                    "mem_usage exceeded hard limit during put: {cur_mem} > {HARD_LIMIT}"
                );
            }
        }));
    }

    // 1 evictor thread + 1 occasional flusher thread.
    {
        let pc = Arc::clone(&pc);
        let stop = Arc::clone(&stop);
        handles.push(std::thread::spawn(move || {
            while !stop.load(Ordering::Relaxed) {
                let _ = pc.evict();
                std::thread::sleep(Duration::from_millis(2));
            }
        }));
    }
    {
        let pc = Arc::clone(&pc);
        let stop = Arc::clone(&stop);
        handles.push(std::thread::spawn(move || {
            for _ in 0..5 {
                if stop.load(Ordering::Relaxed) {
                    break;
                }
                std::thread::sleep(Duration::from_millis(35));
                let _ = pc.delete_all();
            }
        }));
    }

    std::thread::sleep(Duration::from_millis(250));
    stop.store(true, Ordering::Relaxed);
    for h in handles {
        h.join().unwrap();
    }

    // Exact zero-drift accounting check after quiescence.
    let live = pc.values();
    let expected_mem: i64 = live.iter().map(|v| v.memory_usage()).sum();
    assert_eq!(pc.size(), live.len() as i64, "plan count drifted");
    assert_eq!(pc.mem_usage(), expected_mem, "memory accounting drifted");
    assert!(pc.mem_usage() <= HARD_LIMIT);

    // Final delete_all must return both counters to exactly 0 and leave no readable keys.
    let cleared = pc.delete_all();
    assert_eq!(cleared, live.len());
    assert_eq!(pc.size(), 0);
    assert_eq!(pc.mem_usage(), 0);
    assert!(pc.values().is_empty());
    for k in 0..64 {
        assert!(pc.get(&key(k, 0), &[]).is_none());
        assert!(
            pc.with_cached_value(&key(k, 0), &[], |v| v.plan.id())
                .is_none()
        );
    }
}
