//! Tests of the hash aggregation kernels (N6 spec `specs/exceptions/N6-hashagg/spec.md` §6.1,
//! §6.2): the flat table itself (collisions, key pages, merges, emission, accounting), the
//! key batch against `GetGroupKey` (C3), randomized double execution of the L1 and flat
//! kernels (C2), the edge cases (C5) and the memory quota (B1) under every kernel. The
//! existing HashAgg tests and the govec vectors run under every kernel too (C1, see
//! `core/test_util.rs` `each_kernel` and `govec_aggexec_test.rs`).

use std::sync::Arc;

use async_trait::async_trait;
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use tidb_base::Error;
use tidb_base::blocked::blocked_by;
use tidb_base::gostd::time::fixed_zone;
use tidb_base::mysql;
use tidb_chunk::ColAlloc;
use tidb_chunk::chunk::{Chunk, new_chunk_with_capacity};
use tidb_expression::aggregation::{AggFuncDesc, new_agg_func_desc};
use tidb_expression::ast_funcs as ast;
use tidb_expression::eval::RpnState;
use tidb_expression::expression::EvalState;
use tidb_expression::schema::new_schema;
use tidb_expression::{Column, Expr, ExprRef, Schema};
use tidb_memory::TrackedAlloc;
use tidb_memory::action::PanicOnExceed;
use tidb_memory::tracker::new_tracker;
use tidb_parser::types::FieldType;
use tidb_types::MyDecimal;
use tidb_types::enum_type::Enum;
use tidb_types::json::parse_binary_json_from_string;
use tidb_types::set_type::Set;
use tidb_types::time::{Duration, from_date, new_time};

use super::super::get_group_key;
use super::flat::{FlatGroupTable, FlatGroups, PAGE_SIZE};
use super::test_util::{KERNELS, KernelGuard, each_kernel, key_batch_of};
use super::{GroupTable, HashAggKernel, KernelCtx, KernelTable};
use crate::adapter::TelemetryInfo;
use crate::adapter::tests::MockSession;
use crate::builder::new_executor_builder;
use crate::exec::ExecCtx;
use crate::glue::SessionContext;
use crate::internal::exec::executor::{
    self as exec, BaseExecutorV2, Executor, new_base_executor_v2,
};

// ---------------------------------------------------------------- the flat table

/// Keys whose hashes collide on purpose (only 4 bits): grouping follows the bytes only
/// (spec §8, "equality decided by the hash").
#[test]
fn flat_table_groups_by_bytes_under_hash_collisions() {
    let mut t = FlatGroupTable::new(ColAlloc::Global);
    let keys: Vec<Vec<u8>> = (0..2000u32).map(|i| i.to_le_bytes().to_vec()).collect();
    for round in 0..3 {
        for (i, k) in keys.iter().enumerate() {
            let hash = (i as u64 * 7) & 0xF;
            let (g, new) = t.find_or_insert_new(k, hash, &[], 0).unwrap();
            assert_eq!(g as usize, i);
            assert_eq!(new, round == 0);
            assert_eq!(t.key(g), k.as_slice());
            assert_eq!(t.find(k, hash), Some(g));
        }
    }
    assert_eq!(t.group_count(), keys.len());
    // The same bytes under another hash are not found (the hash is a filter only).
    assert_eq!(t.find(&keys[3], 0xFF), None);
}

/// A key longer than a page gets a page of its own; small keys around it stay readable.
#[test]
fn flat_table_key_pages() {
    let mut t = FlatGroupTable::new(ColAlloc::Global);
    let big = vec![7u8; PAGE_SIZE + 10];
    let mut keys = vec![b"a".to_vec(), big.clone(), b"b".to_vec()];
    for i in 0..20_000u32 {
        keys.push(format!("key-{i}").into_bytes());
    }
    keys.push(big[..PAGE_SIZE].to_vec());
    keys.push(Vec::new());
    for k in &keys {
        let h = super::flat::FlatHasher::new(1).hash(k);
        t.find_or_insert_new(k, h, &[], 0).unwrap();
    }
    for (g, k) in keys.iter().enumerate() {
        assert_eq!(t.key(g as u32), k.as_slice());
    }
    assert!(t.num_pages() >= 4, "pages: {}", t.num_pages());
}

/// Every byte of the table is in its `TrackedAlloc` account, and dropping it returns them.
#[test]
fn flat_table_is_accounted_in_its_allocator() {
    let tracker = new_tracker(1, -1);
    let alloc = TrackedAlloc::new(Arc::clone(&tracker));
    let mut t = FlatGroupTable::new(ColAlloc::Tracked(alloc.clone()));
    let h = super::flat::FlatHasher::new(9);
    for i in 0..50_000u64 {
        let k = i.to_be_bytes();
        t.find_or_insert_new(&k, h.hash(&k), &[], 0).unwrap();
    }
    alloc.flush();
    assert!(
        tracker.bytes_consumed() >= t.allocated_bytes() as i64,
        "{} < {}",
        tracker.bytes_consumed(),
        t.allocated_bytes()
    );
    drop(t);
    alloc.flush();
    assert_eq!(tracker.bytes_consumed(), 0);
}

/// Merging moves the new groups and merges the shared ones, reusing the stored hashes; the
/// emission is in group order and resumes after an early stop.
#[test]
fn flat_table_merge_and_emit() {
    let h = super::flat::FlatHasher::new(3);
    let mut a = FlatGroupTable::new(ColAlloc::Global);
    let mut b = FlatGroupTable::new(ColAlloc::Global);
    for i in 0..100u32 {
        let k = i.to_le_bytes();
        a.find_or_insert_new(&k, h.hash(&k), &[], 0).unwrap();
    }
    for i in 50..300u32 {
        let k = i.to_le_bytes();
        b.find_or_insert_new(&k, h.hash(&k), &[], 0).unwrap();
    }
    let mut src = b.into_merge_src();
    let mut merged = 0;
    let mut shared = 0;
    while FlatGroupTable::merge_src_len(&src) > 0 {
        merged += a
            .merge_step(&mut src, 7, |_, _| {
                shared += 1;
                Ok(())
            })
            .unwrap();
    }
    assert_eq!((merged, shared), (250, 50));
    assert_eq!(a.group_count(), 300);
    for i in 0..300u32 {
        let k = i.to_le_bytes();
        assert_eq!(a.find(&k, h.hash(&k)), Some(i));
    }
    let mut out: FlatGroups = a.into_emit_src();
    let mut emitted = 0;
    let mut stops = 0;
    loop {
        let (n, full) = FlatGroupTable::emit_step(&mut out, 1000, |_| {
            emitted += 1;
            Ok(emitted % 64 == 0)
        })
        .unwrap();
        stops += usize::from(full);
        if n == 0 {
            break;
        }
    }
    assert_eq!(emitted, 300);
    assert_eq!(stops, 4);
}

/// A merge source frees its blocks behind the merge cursor: nothing while the cursor is in
/// the first block of 4096 groups, then the first block of the hash and key-location columns
/// (2 × 4096 × 8 bytes) once the cursor passes it, and by the end every key page and every
/// block but the last; checked on the source's own memory tracker.
#[test]
fn flat_merge_releases_the_source_behind_the_cursor() {
    let h = super::flat::FlatHasher::new(13);
    let tracker = new_tracker(1, -1);
    let alloc = TrackedAlloc::new(Arc::clone(&tracker));
    let bytes = || {
        alloc.flush();
        tracker.bytes_consumed()
    };
    let mut src = FlatGroupTable::new(ColAlloc::Tracked(alloc.clone()));
    // 8-byte keys: the first key page holds 8192 of them, so no page is freed before group
    // 8192.
    let n = 3 * 4096 + 100;
    for i in 0..n as u64 {
        let k = i.to_be_bytes();
        src.find_or_insert_new(&k, h.hash(&k), &[], 0).unwrap();
    }
    let full = bytes();
    let mut dst = FlatGroupTable::new(ColAlloc::Global);
    let mut src = src.into_merge_src();
    let merged = bytes();
    assert!(merged < full, "the index is freed: {merged} >= {full}");
    let step = |dst: &mut FlatGroupTable, src: &mut FlatGroups, budget| {
        assert_eq!(dst.merge_step(src, budget, |_, _| Ok(())).unwrap(), budget);
    };
    step(&mut dst, &mut src, 4095);
    assert_eq!(bytes(), merged, "the cursor is still in the first block");
    step(&mut dst, &mut src, 1);
    let after_block = bytes();
    assert_eq!(
        merged - after_block,
        2 * 4096 * 8,
        "the first block of the hashes and key locations is freed"
    );
    step(&mut dst, &mut src, 4096);
    // The second block, and the first key page (group 8192 is on the second one).
    assert!(
        bytes() <= after_block - 2 * 4096 * 8 - PAGE_SIZE as i64,
        "the second block and the first key page are freed"
    );
    step(&mut dst, &mut src, 4096);
    step(&mut dst, &mut src, n - 3 * 4096);
    assert_eq!(FlatGroupTable::merge_src_len(&src), 0);
    let end = bytes();
    // What is left until the source is dropped: the last, partly used block of the two
    // columns (it also holds groups past the cursor until the end) and the vectors of blocks
    // and pages; no key page.
    assert!(
        (2 * 4096 * 8..2 * 4096 * 8 + 1024).contains(&end),
        "{end} bytes left after the merge"
    );
    assert_eq!(dst.group_count(), n);
    drop(src);
    assert_eq!(bytes(), 0);
}

/// The first non-empty input of a final worker becomes its table (no merge loop).
#[test]
fn first_input_becomes_the_target() {
    let kernel = KernelCtx::Flat(super::flat::FlatHasher::new(5));
    let mut core = super::HashAggFinalCore::new_in(ColAlloc::Global, &kernel);
    let mut t = KernelTable::new_in(ColAlloc::Global, &kernel);
    let KernelTable::Flat(f) = &mut t else {
        unreachable!()
    };
    f.find_or_insert_new(b"x", 1, &[], 0).unwrap();
    assert!(core.begin_merge(t).is_none());
    let KernelTable::Flat(f) = &core.partial_result_map else {
        unreachable!()
    };
    assert_eq!(f.group_count(), 1);
    // An empty input is skipped; a second non-empty one is merged.
    assert!(
        core.begin_merge(KernelTable::new_in(ColAlloc::Global, &kernel))
            .is_none()
    );
    let mut t2 = KernelTable::new_in(ColAlloc::Global, &kernel);
    let KernelTable::Flat(f2) = &mut t2 else {
        unreachable!()
    };
    f2.find_or_insert_new(b"y", 2, &[], 0).unwrap();
    assert_eq!(core.begin_merge(t2).map(|s| s.len()), Some(1));
}

/// The multiply-shift partition spreads hashes over the final workers and stays in range.
#[test]
fn flat_partition_in_range() {
    let h = super::flat::FlatHasher::new(11);
    for n in 1..=16 {
        let mut seen = vec![0usize; n];
        for i in 0..10_000u32 {
            let k = i.to_le_bytes();
            let p = FlatGroupTable::partition(&k, h.hash(&k), n);
            seen[p] += 1;
        }
        assert!(seen.iter().all(|&c| c > 10_000 / n / 2), "{n}: {seen:?}");
    }
}

#[test]
fn kernel_names() {
    for (s, k) in [
        ("faithful", HashAggKernel::Faithful),
        ("flat", HashAggKernel::Flat),
        ("compare", HashAggKernel::Compare),
        ("compare-strict", HashAggKernel::CompareStrict),
    ] {
        assert_eq!(s.parse::<HashAggKernel>(), Ok(k));
        assert_eq!(super::kernel::parse_kernel_env(Some(s)), Ok(k));
    }
    // Unset or empty: the default; anything else is an error, never a silent fallback.
    assert_eq!(
        super::kernel::parse_kernel_env(None),
        Ok(HashAggKernel::Flat)
    );
    assert_eq!(
        super::kernel::parse_kernel_env(Some("")),
        Ok(HashAggKernel::Flat)
    );
    for bad in ["l1", "n6", "Flat", " flat", "compare_strict"] {
        let err = super::kernel::parse_kernel_env(Some(bad)).unwrap_err();
        assert!(
            err.starts_with("invalid TIDB_RS_HASHAGG_KERNEL: "),
            "{bad}: {err}"
        );
    }
}

// ---------------------------------------------------------------- random schemas

/// A column type of the random schema.
#[derive(Clone, Copy, Debug)]
enum Kind {
    Int,
    Uint,
    Real,
    Dec,
    Datetime,
    Timestamp,
    Dur,
    Json,
    Enum,
    Set,
    Str(&'static str),
}

const KINDS: [Kind; 14] = [
    Kind::Int,
    Kind::Uint,
    Kind::Real,
    Kind::Dec,
    Kind::Datetime,
    Kind::Timestamp,
    Kind::Dur,
    Kind::Json,
    Kind::Enum,
    Kind::Set,
    Kind::Str("utf8mb4_bin"),
    Kind::Str("utf8mb4_general_ci"),
    Kind::Str("utf8mb4_unicode_ci"),
    Kind::Str("utf8mb4_0900_ai_ci"),
];

const ELEMS: [&str; 5] = ["a", "b", "c", "d", "e"];

fn field_type(k: Kind) -> FieldType {
    let mut ft = match k {
        Kind::Int => FieldType::new(mysql::TypeLonglong),
        Kind::Uint => {
            let mut ft = FieldType::new(mysql::TypeLonglong);
            ft.add_flag(mysql::UnsignedFlag);
            ft
        }
        Kind::Real => FieldType::new(mysql::TypeDouble),
        Kind::Dec => {
            let mut ft = FieldType::new(mysql::TypeNewDecimal);
            ft.set_flen(20);
            ft.set_decimal(2);
            ft
        }
        Kind::Datetime => FieldType::new(mysql::TypeDatetime),
        Kind::Timestamp => FieldType::new(mysql::TypeTimestamp),
        Kind::Dur => FieldType::new(mysql::TypeDuration),
        Kind::Json => FieldType::new(mysql::TypeJSON),
        Kind::Enum | Kind::Set => {
            let mut ft = FieldType::new(if matches!(k, Kind::Enum) {
                mysql::TypeEnum
            } else {
                mysql::TypeSet
            });
            ft.set_elems(Some(ELEMS.iter().map(|e| e.as_bytes().to_vec()).collect()));
            ft
        }
        Kind::Str(coll) => {
            let mut ft = FieldType::new(mysql::TypeVarchar);
            ft.set_flen(80_000);
            ft.set_charset("utf8mb4");
            ft.set_collate(coll);
            return ft;
        }
    };
    if matches!(k, Kind::Enum | Kind::Set) {
        ft.set_charset("utf8mb4");
        ft.set_collate("utf8mb4_bin");
    } else {
        ft.set_charset("binary");
        ft.set_collate("binary");
    }
    ft
}

/// Appends value `v` (of a domain; nearby values include the case / trailing-space / sign
/// variants that group together) of kind `k`.
fn append_value(c: &mut Chunk, col: usize, k: Kind, v: u64) {
    match k {
        Kind::Int => c.append_int64(col, v as i64 - 50),
        Kind::Uint => c.append_uint64(
            col,
            if v.is_multiple_of(7) {
                v | (1 << 63)
            } else {
                v
            },
        ),
        Kind::Real => c.append_float64(
            col,
            match v % 6 {
                0 => 0.0,
                1 => -0.0,
                2 => f64::NAN,
                _ => v as f64 / 4.0,
            },
        ),
        Kind::Dec => {
            let mut d = MyDecimal::default();
            let s = match v % 3 {
                0 => format!("{}.1", v / 3),
                1 => format!("{}.10", v / 3),
                _ => format!("-{}.05", v / 3),
            };
            d.from_string(s.as_bytes()).unwrap();
            c.append_my_decimal(col, &d)
        }
        Kind::Datetime | Kind::Timestamp => {
            let tp = if matches!(k, Kind::Datetime) {
                mysql::TypeDatetime
            } else {
                mysql::TypeTimestamp
            };
            let ct = from_date(
                2000 + (v % 30) as isize,
                1 + (v % 12) as isize,
                1 + (v / 12 % 28) as isize,
                (v % 24) as isize,
                (v % 60) as isize,
                0,
                0,
            );
            c.append_time(col, new_time(ct, tp, 0))
        }
        Kind::Dur => c.append_duration(
            col,
            Duration {
                duration: (v as i64 - 30) * 1_000_000_000,
                fsp: 0,
            },
        ),
        Kind::Json => {
            let s = match v % 5 {
                0 => format!("{{\"a\":{}}}", v / 5),
                1 => format!("[{}, \"x\"]", v / 5),
                2 => format!("\"s{}\"", v / 5),
                3 => format!("{}", v / 5),
                _ => format!("{}.0", v / 5),
            };
            c.append_json(col, &parse_binary_json_from_string(s.as_bytes()).unwrap())
        }
        Kind::Enum => {
            let i = (v % ELEMS.len() as u64) as usize;
            c.append_enum(
                col,
                &Enum {
                    name: ELEMS[i].as_bytes().to_vec(),
                    value: i as u64 + 1,
                },
            )
        }
        Kind::Set => {
            let bits = v % 32;
            let name: Vec<&str> = (0..5)
                .filter(|b| bits & (1 << b) != 0)
                .map(|b| ELEMS[b])
                .collect();
            c.append_set(
                col,
                &Set {
                    name: name.join(",").into_bytes(),
                    value: bits,
                },
            )
        }
        Kind::Str(_) => {
            const VARIANTS: [&str; 7] = ["a", "A", "a ", "A  ", "\u{e1}", "\u{c1}", ""];
            let s = match v {
                // The empty string.
                6 => String::new(),
                // Keys over 64 KiB.
                1_000_000.. => format!("{}", v - 1_000_000).repeat(70_000),
                _ => format!("{}{}", v / 7, VARIANTS[(v % 7) as usize]),
            };
            c.append_string(col, s.as_bytes())
        }
    }
}

fn column(ft: &FieldType, index: usize) -> ExprRef {
    Expr::Column(Column {
        index: index as isize,
        ret_type: Arc::new(ft.clone()),
        ..Column::default()
    })
    .into_ref()
}

fn schema_of(fts: &[FieldType]) -> Schema {
    new_schema(
        fts.iter()
            .enumerate()
            .map(|(i, tp)| {
                Arc::new(Column {
                    unique_id: i as i64 + 1,
                    index: i as isize,
                    ret_type: Arc::new(tp.clone()),
                    ..Column::default()
                })
            })
            .collect(),
    )
}

/// One random case: the group-by columns, the input and how it runs.
#[derive(Clone, Debug)]
struct Case {
    kinds: Vec<Kind>,
    /// Rows of (group-by values or NULL, value).
    rows: Vec<(Vec<Option<u64>>, i64)>,
    chunk: usize,
    partial: i64,
    final_: i64,
    group_by: bool,
}

impl Case {
    fn random(rng: &mut StdRng, parallel: bool) -> Case {
        let ncols = rng.gen_range(1..=3);
        let kinds: Vec<Kind> = (0..ncols)
            .map(|_| KINDS[rng.gen_range(0..KINDS.len())])
            .collect();
        // Mostly small group counts.
        let domain: u64 = match rng.gen_range(0..10) {
            0..=4 => rng.gen_range(1..=8),
            5..=7 => rng.gen_range(1..=100),
            _ => rng.gen_range(1..=2000),
        };
        let nrows = match rng.gen_range(0..10) {
            0 => 0,
            1..=6 => rng.gen_range(1..=40),
            _ => rng.gen_range(1..=400),
        };
        let null_ratio = [0.0, 0.0, 0.1, 0.5, 1.0][rng.gen_range(0..5)];
        let rows = (0..nrows)
            .map(|_| {
                let g = (0..ncols)
                    .map(|_| (!rng.gen_bool(null_ratio)).then(|| rng.gen_range(0..domain)))
                    .collect();
                (g, rng.gen_range(-1000..1000))
            })
            .collect();
        let (partial, final_) = if parallel {
            (rng.gen_range(1..=8), rng.gen_range(1..=8))
        } else {
            (1, 1)
        };
        Case {
            kinds,
            rows,
            chunk: [1, 3, 32, 1024][rng.gen_range(0..4)],
            partial,
            final_,
            group_by: rng.gen_range(0..20) != 0,
        }
    }

    fn types(&self) -> Vec<FieldType> {
        let mut fts: Vec<FieldType> = self.kinds.iter().map(|&k| field_type(k)).collect();
        fts.push(FieldType::new(mysql::TypeLonglong));
        fts
    }

    fn chunks(&self) -> Vec<Chunk> {
        let fts = self.types();
        let v = self.kinds.len();
        self.rows
            .chunks(self.chunk.max(1))
            .map(|rows| {
                let mut c = new_chunk_with_capacity(&fts, rows.len());
                for (g, val) in rows {
                    for (i, &k) in self.kinds.iter().enumerate() {
                        match g[i] {
                            None => c.append_null(i),
                            Some(x) => append_value(&mut c, i, k, x),
                        }
                    }
                    c.append_int64(v, *val);
                }
                c
            })
            .collect()
    }
}

/// A child returning its chunks in order.
struct Src {
    base: BaseExecutorV2,
    batches: Vec<Chunk>,
    ptr: usize,
}

#[async_trait]
impl Executor for Src {
    // glue: Go reflect.TypeOf(e).String() for Next tracing span name
    fn go_type_name(&self) -> &'static str {
        "*test.Src"
    }

    fn base(&self) -> &BaseExecutorV2 {
        &self.base
    }
    fn base_mut(&mut self) -> &mut BaseExecutorV2 {
        &mut self.base
    }
    async fn open(&mut self, _ctx: &ExecCtx) -> Result<(), Error> {
        self.ptr = 0;
        Ok(())
    }
    async fn next(&mut self, _ctx: &ExecCtx, req: &mut Chunk) -> Result<(), Error> {
        req.reset();
        if let Some(b) = self.batches.get(self.ptr) {
            req.append(b, 0, b.num_rows());
            self.ptr += 1;
        }
        Ok(())
    }
    async fn close(&mut self) -> Result<(), Error> {
        Ok(())
    }
}

fn session(partial: i64, final_: i64, max_chunk: i64) -> MockSession {
    let mut sctx = MockSession::new(1);
    let vars = &mut sctx.vars;
    vars.init_chunk_size = max_chunk.min(32);
    vars.max_chunk_size = max_chunk;
    vars.stmt_ctx_mut().mem_tracker = Some(new_tracker(-1, -1));
    vars.track_aggregate_memory_usage = true;
    vars.set_hash_agg_partial_concurrency(partial);
    vars.set_hash_agg_final_concurrency(final_);
    vars.enable_parallel_hashagg_spill = false;
    let loc = fixed_zone("UTC", 8 * 3600);
    vars.time_zone = Some(Arc::clone(&loc));
    vars.stmt_ctx_mut().set_time_zone(loc);
    sctx
}

fn agg(sctx: &MockSession, name: &str, arg: ExprRef) -> AggFuncDesc {
    let ectx = sctx.get_expr_ctx();
    let mut d = new_agg_func_desc(&*ectx, name, vec![arg], false).unwrap();
    if name == ast::AggFuncSum {
        d.wrap_cast_for_agg_args(&*ectx).unwrap();
    }
    d
}

/// The result of one execution: rows, the error, the warnings, compare-mode disagreements.
#[derive(Clone, Debug, PartialEq)]
struct Outcome {
    rows: Vec<String>,
    err: Option<String>,
    warnings: Vec<String>,
}

/// Runs `case` under `kernel` (with FIRST_ROW of the keys when single-threaded: its value
/// is then deterministic).
async fn run_case(case: &Case, kernel: HashAggKernel, seed: u64) -> Outcome {
    run_case_counted(case, kernel, seed).await.0
}

/// [`run_case`], also returning how many non-empty chunks `Next` returned (the `loops` of
/// EXPLAIN ANALYZE, less the final empty call).
async fn run_case_counted(case: &Case, kernel: HashAggKernel, seed: u64) -> (Outcome, usize) {
    let _g = KernelGuard::set(kernel);
    super::kernel::set_test_seed(Some(seed));
    let sctx = session(case.partial, case.final_, case.chunk as i64);
    let fts = case.types();
    let v = case.kinds.len();
    let single = case.partial == 1 && case.final_ == 1;
    let mut aggs = Vec::new();
    if single {
        for (i, ft) in fts[..v].iter().enumerate() {
            aggs.push(agg(&sctx, ast::AggFuncFirstRow, column(ft, i)));
        }
        aggs.push(agg(&sctx, ast::AggFuncMax, column(&fts[v], v)));
    }
    aggs.push(agg(&sctx, ast::AggFuncCount, column(&fts[v], v)));
    aggs.push(agg(&sctx, ast::AggFuncSum, column(&fts[v], v)));
    let group_by: Vec<ExprRef> = if case.group_by {
        fts[..v]
            .iter()
            .enumerate()
            .map(|(i, ft)| column(ft, i))
            .collect()
    } else {
        Vec::new()
    };
    let src = Src {
        base: new_base_executor_v2(
            sctx.get_session_vars(),
            &sctx.sql_killer(),
            Some(schema_of(&fts)),
            1,
            Vec::new(),
        ),
        batches: case.chunks(),
        ptr: 0,
    };
    let out: Vec<FieldType> = aggs.iter().map(|d| (*d.base.ret_tp).clone()).collect();
    let mut b = new_executor_builder(&sctx, None, Arc::new(TelemetryInfo::default()));
    let mut e = b
        .build_hash_agg_from_child_exec(
            &sctx,
            Some(Box::new(src)),
            &schema_of(&out),
            2,
            &group_by,
            &aggs,
        )
        .expect("built hash agg");
    assert_eq!(e.is_unparallel_exec, single);
    let ectx = ExecCtx::new(sctx.vars.stmt_ctx_arc());
    let mut rows = Vec::new();
    let mut err = None;
    let mut chunks = 0;
    e.open(&ectx).await.unwrap();
    assert_eq!(e.kernel.kind(), kernel);
    let mut chk = exec::new_first_chunk(&e);
    loop {
        if let Err(e) = e.next(&ectx, &mut chk).await {
            err = Some(e.to_string());
            break;
        }
        if chk.num_rows() == 0 {
            break;
        }
        chunks += 1;
        for i in 0..chk.num_rows() {
            let row = chk.get_row(i);
            let cells: Vec<String> = out
                .iter()
                .enumerate()
                .map(|(c, tp)| {
                    let d = row.get_datum(c, tp);
                    if d.is_null() {
                        "NULL".to_string()
                    } else {
                        String::from_utf8_lossy(&d.to_string().unwrap()).into_owned()
                    }
                })
                .collect();
            rows.push(cells.join(","));
        }
    }
    e.close().await.unwrap();
    assert_eq!(e.mem_tracker.bytes_consumed(), 0, "{kernel:?} {case:?}");
    if let Some(c) = e.kernel.compare_ctx() {
        assert_eq!(
            c.mismatches.load(std::sync::atomic::Ordering::SeqCst),
            0,
            "{case:?}"
        );
    }
    if !single {
        rows.sort();
    }
    let warnings = sctx
        .vars
        .stmt_ctx()
        .get_warnings()
        .iter()
        .map(|w| format!("{} {}", w.level, w.err))
        .collect();
    (
        Outcome {
            rows,
            err,
            warnings,
        },
        chunks,
    )
}

/// C2: random cases run with L1 and the flat kernel give the same rows (single-threaded: in
/// order; parallel: as multisets), errors and warnings; every 8th case also runs in
/// `compare-strict`.
async fn double_execution(seed: u64, cases: usize, parallel: bool) {
    tidb_types::collate::set_new_collation_enabled_for_test(true);
    let mut rng = StdRng::seed_from_u64(seed);
    for n in 0..cases {
        let case = Case::random(&mut rng, parallel);
        let hash_seed = rng.r#gen::<u64>();
        let faithful = run_case(&case, HashAggKernel::Faithful, hash_seed).await;
        let flat = run_case(&case, HashAggKernel::Flat, hash_seed).await;
        assert_eq!(
            faithful, flat,
            "case {n} (seed {seed}, hash seed {hash_seed}): {case:?}"
        );
        if n % 8 == 0 {
            let cmp = run_case(&case, HashAggKernel::CompareStrict, hash_seed).await;
            assert_eq!(faithful, cmp, "case {n} (seed {seed}): {case:?}");
        }
    }
}

#[tokio::test]
async fn double_execution_single_threaded_a() {
    double_execution(0xA66_0001, 3000, false).await;
}

#[tokio::test]
async fn double_execution_single_threaded_b() {
    double_execution(0xA66_0002, 3000, false).await;
}

#[tokio::test]
async fn double_execution_parallel_a() {
    double_execution(0xA66_0003, 2000, true).await;
}

#[tokio::test]
async fn double_execution_parallel_b() {
    double_execution(0xA66_0004, 2000, true).await;
}

/// C2 with large group counts (10⁵–10⁶ groups), INT and string keys.
#[tokio::test]
async fn double_execution_large_group_counts() {
    tidb_types::collate::set_new_collation_enabled_for_test(true);
    for (kind, ngroups, partial, final_) in [
        (Kind::Int, 1_000_000u64, 1, 1),
        (Kind::Int, 200_000, 5, 5),
        (Kind::Str("utf8mb4_general_ci"), 100_000, 1, 1),
        (Kind::Str("utf8mb4_bin"), 100_000, 8, 3),
    ] {
        let rows = (0..ngroups + ngroups / 4)
            .map(|i| (vec![Some(i % ngroups)], (i % 1000) as i64))
            .collect();
        let case = Case {
            kinds: vec![kind],
            rows,
            chunk: 1024,
            partial,
            final_,
            group_by: true,
        };
        let faithful = run_case(&case, HashAggKernel::Faithful, 77).await;
        let flat = run_case(&case, HashAggKernel::Flat, 77).await;
        assert!(!faithful.rows.is_empty());
        assert!(faithful == flat, "{kind:?} {ngroups} {partial}/{final_}");
    }
}

// ---------------------------------------------------------------- C3: key batch

/// C3: the key batch's row i equals `GetGroupKey`'s key i, for random schemas, NULLs,
/// vectorized or not.
#[test]
fn key_batch_matches_get_group_key() {
    tidb_types::collate::set_new_collation_enabled_for_test(true);
    let mut rng = StdRng::seed_from_u64(0xC3);
    let sctx = session(1, 1, 1024);
    let loc = sctx.vars.stmt_ctx().time_zone();
    let expr_ctx = sctx.get_expr_ctx();
    let eval_ctx = expr_ctx.get_eval_ctx();
    let err_ctx = sctx.vars.stmt_ctx().err_ctx();
    let st = EvalState::default();
    for n in 0..3000 {
        let case = Case::random(&mut rng, false);
        let fts = case.types();
        let v = case.kinds.len();
        let items: Vec<ExprRef> = fts[..v]
            .iter()
            .enumerate()
            .map(|(i, ft)| column(ft, i))
            .collect();
        let vec_enabled = rng.gen_bool(0.5);
        for c in case.chunks() {
            let mut rpn = RpnState::default();
            let want = get_group_key(
                &*eval_ctx,
                &err_ctx,
                &loc,
                vec_enabled,
                &st,
                &mut rpn,
                &c,
                Vec::new(),
                &items,
            )
            .map_err(|e| e.to_string());
            let got = key_batch_of(
                &*eval_ctx,
                &err_ctx,
                &loc,
                vec_enabled,
                &st,
                &mut rpn,
                &c,
                &items,
            )
            .map_err(|e| e.to_string());
            assert_eq!(got, want, "case {n}: {case:?}");
        }
    }
}

/// C3 for a key over 64 KiB and for a chunk without group-by items.
#[test]
fn key_batch_long_key_and_no_items() {
    tidb_types::collate::set_new_collation_enabled_for_test(true);
    let sctx = session(1, 1, 1024);
    let loc = sctx.vars.stmt_ctx().time_zone();
    let expr_ctx = sctx.get_expr_ctx();
    let eval_ctx = expr_ctx.get_eval_ctx();
    let err_ctx = sctx.vars.stmt_ctx().err_ctx();
    let st = EvalState::default();
    let ft = field_type(Kind::Str("utf8mb4_general_ci"));
    let mut c = new_chunk_with_capacity(std::slice::from_ref(&ft), 3);
    c.append_string(0, "x".repeat(70_000).as_bytes());
    c.append_null(0);
    c.append_string(0, b"");
    for items in [vec![column(&ft, 0)], Vec::new()] {
        let mut rpn = RpnState::default();
        let want = get_group_key(
            &*eval_ctx,
            &err_ctx,
            &loc,
            false,
            &st,
            &mut rpn,
            &c,
            Vec::new(),
            &items,
        )
        .unwrap();
        let got =
            key_batch_of(&*eval_ctx, &err_ctx, &loc, false, &st, &mut rpn, &c, &items).unwrap();
        assert_eq!(got, want);
        assert_eq!(got.len(), 3);
    }
}

// ---------------------------------------------------------------- C5: edge cases

fn rows_case(kind: Kind, rows: &[Option<u64>], partial: i64, final_: i64, chunk: usize) -> Case {
    Case {
        kinds: vec![kind],
        rows: rows.iter().map(|g| (vec![*g], 1)).collect(),
        chunk,
        partial,
        final_,
        group_by: true,
    }
}

/// Runs `case` under every kernel and checks the rows against `want` (sorted when parallel).
async fn expect_rows(case: &Case, want: &[&str]) {
    for k in KERNELS {
        let o = run_case(case, k, 42).await;
        assert_eq!(o.err, None, "{k:?}");
        let mut want: Vec<String> = want.iter().map(|s| s.to_string()).collect();
        if case.partial != 1 || case.final_ != 1 {
            want.sort();
        }
        assert_eq!(o.rows, want, "{k:?} {case:?}");
    }
}

#[tokio::test]
async fn edge_no_group_by_no_input() {
    for (p, f) in [(1, 1), (4, 4)] {
        let mut case = rows_case(Kind::Int, &[], p, f, 32);
        case.group_by = false;
        if p == 1 {
            expect_rows(&case, &["NULL,NULL,0,NULL"]).await;
        } else {
            expect_rows(&case, &["0,NULL"]).await;
        }
    }
}

#[tokio::test]
async fn edge_one_group_all_null_and_empty_string() {
    // One group.
    expect_rows(
        &rows_case(Kind::Int, &[Some(3), Some(3), Some(3)], 1, 1, 2),
        &["-47,1,3,3"],
    )
    .await;
    // All keys NULL: one group.
    expect_rows(
        &rows_case(Kind::Int, &[None, None, None], 3, 2, 2),
        &["3,3"],
    )
    .await;
    // The empty string (value 6 is "0" + "") and NULL are different groups; '0' and '0 '
    // are the same under PAD SPACE.
    expect_rows(
        &rows_case(
            Kind::Str("utf8mb4_bin"),
            &[Some(6), None, Some(6), Some(0), Some(2), None],
            1,
            1,
            1024,
        ),
        &[",1,2,2", "NULL,1,2,2", "0a,1,2,2"],
    )
    .await;
}

#[tokio::test]
async fn edge_long_key_and_final_concurrency_one() {
    tidb_types::collate::set_new_collation_enabled_for_test(true);
    // Keys over 64 KiB, through the single-threaded and parallel paths.
    for (p, f) in [(1, 1), (3, 1), (4, 4)] {
        let rows = [0, 1, 0, 2, 1, 0].map(|i| Some(1_000_000 + i));
        let case = rows_case(Kind::Str("utf8mb4_bin"), &rows, p, f, 2);
        for k in KERNELS {
            let o = run_case(&case, k, 1).await;
            assert_eq!(o.err, None);
            let mut counts: Vec<&str> = o
                .rows
                .iter()
                .map(|r| r.rsplit(',').nth(1).unwrap())
                .collect();
            counts.sort();
            assert_eq!(counts, ["1", "2", "3"], "{k:?} {p}/{f}");
        }
    }
    // final_concurrency = 1 with many partial workers.
    let rows: Vec<Option<u64>> = (0..500).map(|i| Some(i % 37)).collect();
    let case = rows_case(Kind::Int, &rows, 6, 1, 16);
    let faithful = run_case(&case, HashAggKernel::Faithful, 2).await;
    assert_eq!(faithful.rows.len(), 37);
    for k in KERNELS {
        assert_eq!(run_case(&case, k, 2).await, faithful, "{k:?}");
    }
}

/// The output resumes after a full chunk (max chunk size 2), single-threaded in
/// first-appearance order.
#[tokio::test]
async fn edge_output_resumes_after_full_chunk() {
    let rows: Vec<Option<u64>> = [5, 1, 5, 9, 2, 1, 7, 7, 3].map(Some).to_vec();
    expect_rows(
        &rows_case(Kind::Int, &rows, 1, 1, 2),
        &[
            "-45,1,2,2",
            "-49,1,2,2",
            "-41,1,1,1",
            "-48,1,1,1",
            "-43,1,2,2",
            "-47,1,1,1",
        ],
    )
    .await;
    expect_rows(
        &rows_case(Kind::Int, &rows, 2, 3, 2),
        &["2,2", "2,2", "1,1", "1,1", "2,2", "1,1"],
    )
    .await;
}

// ---------------------------------------------------------------- B1 / B2

/// B1 / B2: a 1 MiB statement quota fails every kernel with the same error, spill off,
/// single-threaded and parallel (the spill-on and 5/5 cases are the parameterized tests of
/// `aggregate/tests.rs`); the trackers return to zero.
#[tokio::test]
async fn memory_quota_same_error_every_kernel() {
    let rows: Vec<(Vec<Option<u64>>, i64)> =
        (0..60_000u64).map(|i| (vec![Some(i)], i as i64)).collect();
    for (p, f) in [(1, 1), (2, 2), (5, 5)] {
        let mut errs = Vec::new();
        for k in KERNELS {
            let _g = KernelGuard::set(k);
            let sctx = session(p, f, 256);
            let stmt_tracker = sctx.vars.stmt_ctx().mem_tracker.clone().unwrap();
            stmt_tracker.set_bytes_limit(1 << 20);
            stmt_tracker.set_action_on_exceed(Some(PanicOnExceed::new(Some(sctx.sql_killer()), 0)));
            let fts = vec![FieldType::new(mysql::TypeLonglong); 2];
            let aggs = [agg(&sctx, ast::AggFuncSum, column(&fts[1], 1))];
            let case = Case {
                kinds: vec![Kind::Int],
                rows: rows.clone(),
                chunk: 256,
                partial: p,
                final_: f,
                group_by: true,
            };
            let src = Src {
                base: new_base_executor_v2(
                    sctx.get_session_vars(),
                    &sctx.sql_killer(),
                    Some(schema_of(&fts)),
                    1,
                    Vec::new(),
                ),
                batches: case.chunks(),
                ptr: 0,
            };
            let out: Vec<FieldType> = aggs.iter().map(|d| (*d.base.ret_tp).clone()).collect();
            let mut b = new_executor_builder(&sctx, None, Arc::new(TelemetryInfo::default()));
            let mut e = b
                .build_hash_agg_from_child_exec(
                    &sctx,
                    Some(Box::new(src)),
                    &schema_of(&out),
                    2,
                    &[column(&fts[0], 0)],
                    &aggs,
                )
                .unwrap();
            let ectx = ExecCtx::new(sctx.vars.stmt_ctx_arc());
            e.open(&ectx).await.unwrap();
            let mut chk = exec::new_first_chunk(&e);
            let err = loop {
                match e.next(&ectx, &mut chk).await {
                    Err(err) => break err,
                    Ok(()) if chk.num_rows() == 0 => panic!("{k:?} {p}/{f}: no quota error"),
                    Ok(()) => {}
                }
            };
            assert!(blocked_by(&err).is_none());
            let msg = err.to_string();
            assert!(msg.starts_with("[executor:8175]"), "{k:?} {p}/{f}: {msg}");
            e.close().await.unwrap();
            assert_eq!(e.mem_tracker.bytes_consumed(), 0, "{k:?} {p}/{f}");
            assert_eq!(stmt_tracker.bytes_consumed(), 0, "{k:?} {p}/{f}");
            errs.push(msg);
        }
        assert!(errs.windows(2).all(|w| w[0] == w[1]), "{p}/{f}: {errs:?}");
    }
}

/// The edge cases and the quota test also run through `each_kernel` (a smoke check that the
/// helper switches kernels: the flat kernel's executor holds a flat kernel).
#[tokio::test]
async fn each_kernel_switches_the_kernel() {
    let seen = std::sync::Mutex::new(Vec::new());
    each_kernel(|| async {
        seen.lock()
            .unwrap()
            .push(KernelCtx::current().unwrap().kind());
    })
    .await;
    assert_eq!(*seen.lock().unwrap(), KERNELS.to_vec());
}

/// Ruling R61 (EXPLAIN ANALYZE `loops` of a parallel hash aggregation, spec D12.12 §6 item 8):
/// each final worker hands its groups to the parent in its own chunk, so the number of
/// non-empty chunks (and `loops`) is the number of final workers that got a group. Go and
/// the faithful kernel route a key with `murmur3 % n`: the same count on every run. The flat
/// kernel (N6) routes with the statement's random hash seed: 2 groups over 5 final workers
/// land on 1 or 2 workers depending on the seed. The rows are the same either way.
#[tokio::test]
async fn parallel_chunk_count_follows_the_seeded_partition() {
    tidb_types::collate::set_new_collation_enabled_for_test(true);
    let rows: Vec<Option<u64>> = (0..40).map(|i| Some(i % 2)).collect();
    let case = rows_case(Kind::Int, &rows, 2, 5, 32);
    let (faithful, go_chunks) = run_case_counted(&case, HashAggKernel::Faithful, 1).await;
    assert_eq!(faithful.rows.len(), 2);
    for seed in [2, 3, 99] {
        let (o, n) = run_case_counted(&case, HashAggKernel::Faithful, seed).await;
        assert_eq!(
            (o, n),
            (faithful.clone(), go_chunks),
            "faithful, seed {seed}"
        );
    }
    let mut counts = std::collections::BTreeSet::new();
    for seed in 0..64u64 {
        let (o, n) = run_case_counted(&case, HashAggKernel::Flat, seed).await;
        assert_eq!(o, faithful, "flat, seed {seed}");
        counts.insert(n);
    }
    assert_eq!(counts, [1, 2].into(), "flat chunk counts over 64 seeds");
}
