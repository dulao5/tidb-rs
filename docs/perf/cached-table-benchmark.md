# Cached Tables (`D06.4` Part 2 / `#559`) Benchmark Report: `tidb-rs` vs Go TiDB `v8.5.8`

Date: 2026-12-19. Measured on `tidb-rs` C1+C2+C3+C4 (`main` @ `c40da3f6` + C4 decode/contention optimizations in this PR, release profile with Thin LTO) vs Go TiDB `v8.5.8` (`tiup playground v8.5.8`).

> **Environment caveat**: All numbers below were collected on a single Linux `aarch64` VM (`diana-on-leon-vm`, 10 vCPU, 15 GiB RAM) running a local single-host `tiup playground` (1 PD + 1 TiKV + 1 Go TiDB + 1 `tidb-rs`). Per project policy, VM single-host playground measurements are directional / engineering-validation data and **do not** serve as final bare-metal performance conclusions; final bare-metal confirmation awaits a dedicated re-run on an idle `.251` host.

## Executive Summary & `#559` Decision

1. **Throughput (`QPS`)**: At steady-state `100.0%` cache hit, `tidb-rs` exceeds Go TiDB `v8.5.8` on **all 9 query shapes** across **both** `10k`-row and `100k`-row cached tables and **both** concurrency levels (`36 / 36` cells faster):
   - **`tc_100k` `t=8`**: **`1.10x–1.13x`** on point & batch point lookups, **`1.17x–1.23x`** on range scans / covering index scans / index lookups / cached `IndexJoin`, and **`1.37x` (index full scan) – `1.75x` (table full scan)** on full-table aggregations.
   - **`tc_100k` `t=1`**: **`1.02x–1.04x`** on point & batch point lookups, **`1.08x–1.20x`** on range / index / join workloads, and **`1.47x–1.88x`** on full scans while consuming **`31%–41%` less CPU** (`0.59x–0.69x` µs/query).
2. **Latency (`p50` / `p99`)**: `tidb-rs` delivers strictly lower or equal `p50` and `p99` latency across all 36 cells (e.g., `tc_100k` `t=8` `idx_lookup`: **`0.38 / 0.69 ms`** vs Go `0.46 / 0.86 ms`; `full_scan_tbl`: **`26.90 / 36.89 ms`** vs Go `47.10 / 58.92 ms`).
3. **Cold load speed**: Loading `tc_100k` (100,000 rows + 2 secondary indexes = 300,000 KV entries) completes in **`1.08 s`** on `tidb-rs` vs **`3.50 s`** on Go TiDB (**`3.24x` faster**).
4. **Memory footprint (`RSS`)**: `ImmutableKvCache` (three contiguous boxed slices `key_bytes: Box<[u8]>`, `val_bytes: Box<[u8]>`, `ends: Box<[(u32, u32)]>`, zero per-key heap allocations) adds **`+4.1 MiB`** for `tc_10k` vs Go's **`+25.1 MiB`** (**`6.1x` smaller**), and keeps total server RSS after loading both `tc_10k` and `tc_100k` at **`158.6 MiB`** vs Go's **`585.2 MiB`** (**`3.7x` smaller**).
5. **Hot-path bottlenecks found & fixed in C4**: Initial C4 profiling on `main@c40da3f6` caught a `5.8x` multi-core scaling collapse on wide cached scans (`tc_100k` `t=8` `full_scan`: `35.3 qps` / `0.23x` Go). `perf` traced **>85% of the regression** to cross-core atomic refcount bouncing (`__aarch64_ldadd8_{relax,rel}`) on the process-wide `UTC` `Arc<Location>` singleton in `eval_bool`, `produce_dec`, and `re_encode_handle_to`, plus per-row `Vec<Datum>`/`MutRow` round-trips and redundant `Constant::eval_int` parameter-type inference (`intern_name` SipHash). Fixing these lifted `tc_100k` `t=8` `full_scan` by **`5.78x`** (`35.3 -> 204.0 qps`, **`1.37x` Go**) and cut `range_scan`/`idx_covering`/`idx_lookup` CPU by **`23%–34%`**.
6. **Spec §4.2 / §6 decision (columnar cache)**: Option A's zero-copy sorted `ImmutableKvCache` + direct-to-`Chunk` batch decode meets and exceeds the `#559` target across every query class (point, batch point, range scan, covering index scan, index lookup, cached `IndexJoin`, and full index/table scan). **No separate columnar-cache spec is needed.**

## Setup & Reproducibility

- **Host**: `diana-on-leon-vm` (Linux `aarch64`, 10 vCPU, 15 GiB RAM, idle during runs).
- **Binaries**:
  - Go TiDB `v8.5.8` via `scripts/playground.sh start -t diana-cache -o 24000` (PD `:26379`, Go TiDB `:28000`, status `:34080`, 1 patched TiKV `v8.5.8`).
  - `tidb-rs` built with `cargo build --release --locked -p poc-server` (`[profile.release]`, `lto = "thin"`, `codegen-units = 1`), started with:
    ```bash
    tidb-server --pd 127.0.0.1:26379 -P 28001 --status-port 34081 \
      --new-stack fallback --auto-tls true --socket ""
    ```
- **Schema & Data** (`cachebench.tc_10k` = 10,000 rows, `cachebench.tc_100k` = 100,000 rows, `cachebench.tc_join_outer` = 10 cached outer rows `oid=1..10, ref_id=oid*997`; `ANALYZE TABLE` + `ALTER TABLE ... CACHE`; default `tidb_table_cache_lease = 3s`):
  ```sql
  CREATE TABLE tc_100k (
      id  BIGINT PRIMARY KEY,
      uk  BIGINT NOT NULL,
      k   BIGINT NOT NULL,
      pad VARCHAR(64) NOT NULL,
      UNIQUE KEY uk_uk (uk),
      KEY idx_k (k)
  );
  -- Deterministic permutation for k: ((i * 7919) % N) + 1 so idx_k order != PK order.
  -- uk = i * 2; pad = repeat('x', 40) || '_' || lpad(i, 8, '0').
  ```
- **Client & Metrics**:
  - `sysbench 1.0.20` (`--db-ps-mode=auto`, prepared statements, 10 s per run, `t=1` and `t=8`) with a LuaJIT FFI `CLOCK_MONOTONIC` per-event latency histogram (2% log buckets, matching `scripts/oltp_read_only_lat.lua`) for `p50` / `p99`.
  - Server CPU (`µs/query`): delta of `/proc/<pid>/stat` (`utime + stime`) divided by total executed queries.
  - Cache hit rate: delta of Prometheus `tidb_server_read_from_tablecache_total` divided by total executed queries.
  - Prior to each measured 10 s window, the target server was warmed to a confirmed cache hit so both servers ran at **`100.0%` cache hit** on every cell (with live background `renew_lease` active every `1.5 s`).

### Query Shapes

| Mode | Plan on both Go & `tidb-rs` (identical `EXPLAIN` trees) | SQL |
|---|---|---|
| `pk_point` | `Point_Get` | `SELECT id, uk, k, pad FROM <tbl> WHERE id = ?` |
| `uk_point` | `Point_Get` (Unique Index) | `SELECT id, uk, k, pad FROM <tbl> WHERE uk = ?` |
| `batch_point` | `Batch_Point_Get` (10 PKs) | `SELECT id, uk, k, pad FROM <tbl> WHERE id IN (?,?,?,?,?,?,?,?,?,?)` |
| `range_scan` | `UnionScan -> TableReader -> Selection -> TableRangeScan` (50 rows) | `SELECT id, k, pad FROM <tbl> WHERE id BETWEEN ? AND ? AND k >= ? ORDER BY id DESC` |
| `idx_covering` | `UnionScan -> IndexReader -> IndexRangeScan` (50 rows) | `SELECT k, id FROM <tbl> USE INDEX (idx_k) WHERE k BETWEEN ? AND ? ORDER BY k` |
| `idx_lookup` | `UnionScan -> IndexLookUp` (50 rows) | `SELECT id, k, pad FROM <tbl> USE INDEX (idx_k) WHERE k BETWEEN ? AND ? ORDER BY k` |
| `index_join` | `IndexJoin(Build: UnionScan->TableReader, Probe: UnionScan->TableReader)` | `SELECT /*+ INL_JOIN(t) */ o.oid, t.id, t.k, t.pad FROM tc_join_outer o JOIN <tbl> t ON o.ref_id = t.id WHERE o.oid >= ? ORDER BY o.oid` |
| `full_scan` | `HashAgg -> Projection -> UnionScan -> IndexReader -> IndexRangeScan` (all N rows) | `SELECT COUNT(*), SUM(k) FROM <tbl> WHERE k >= ?` |
| `full_scan_tbl` | `HashAgg -> Projection -> UnionScan -> TableReader -> Selection -> TableFullScan` (all N rows) | `SELECT COUNT(*), SUM(k) FROM <tbl> IGNORE INDEX (idx_k) WHERE k >= ?` |

## Live E2E Correctness Gate (Same Cluster)

Before each benchmark run, an automated parity check ran against the same PD/TiKV/Go TiDB cluster:
- **`EXPLAIN` parity**: identical operator trees for `pk_point`, `range_scan`, `full_scan`, `full_scan_tbl`, and `index_join` on Go TiDB `v8.5.8` and `tidb-rs`.
- **Row parity**: exact byte-for-byte row parity across all 8 E2E queries (`pk_point`, `uk_point`, `batch_point`, `range_scan`, `idx_covering`, `idx_lookup`, `index_join`, `full_scan`), with `tidb_server_read_from_tablecache_total` incremented on every query.
- **Write invalidation**: Go TiDB `UPDATE` waited for `tidb-rs`'s 3 s read lease, acquired the `WRITE` lock on `mysql.table_cache_meta`, and committed; `tidb-rs` immediately read the updated row (zero stale reads) and automatically resumed cache hits after the 3 s write lease expired.
- **`ALTER TABLE ... NOCACHE`**: synced via `InfoSchema` diff load and removed `UnionScan` from subsequent plans.

## Cold Load & Memory Footprint

| Metric | Go TiDB `v8.5.8` | `tidb-rs` (`ImmutableKvCache`) | Ratio (`RS / Go`) |
|---|---:|---:|---:|
| Baseline server RSS (before caching) | 570.2 MiB | **75.0 MiB** | **0.13x** |
| RSS after loading `tc_10k` (30k KV pairs) | 595.3 MiB (`+25.1 MiB`) | **79.1 MiB** (`+4.1 MiB`) | **0.16x** delta (`6.1x` smaller) |
| RSS after loading `tc_100k` (300k KV pairs) | 585.2 MiB (post-GC) | **158.6 MiB** (`+79.5 MiB`) | **0.27x** total (`3.7x` smaller) |
| Cold load time `tc_10k` | 0.20 s | **0.17 s** | **0.84x** (`1.18x` faster) |
| Cold load time `tc_100k` | 3.50 s | **1.08 s** | **0.31x** (`3.24x` faster) |

## Benchmark Results (`100.0%` Steady-State Cache Hit on Both Servers)

### 1. `tc_100k` (100,000 rows)

| Threads | Workload | Go QPS | RS QPS | QPS B/A | Go CPU (`µs/q`) | RS CPU (`µs/q`) | CPU B/A | Go `p50 / p99` (ms) | RS `p50 / p99` (ms) |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| `t=1` | `pk_point` | 6,169.9 | **6,424.0** | **1.04x** | 170.2 | **103.8** | **0.61x** | 0.16 / 0.25 | **0.15 / 0.18** |
| `t=1` | `uk_point` | 6,217.5 | **6,336.6** | **1.02x** | 169.3 | **105.6** | **0.62x** | 0.16 / 0.21 | **0.16 / 0.19** |
| `t=1` | `batch_point` | 5,978.9 | **6,125.9** | **1.02x** | 178.4 | **109.4** | **0.61x** | 0.17 / 0.21 | **0.16 / 0.19** |
| `t=1` | `range_scan` | 4,850.4 | **5,392.7** | **1.11x** | 209.2 | **131.3** | **0.63x** | 0.20 / 0.24 | **0.18 / 0.21** |
| `t=1` | `idx_covering` | 4,922.9 | **5,337.1** | **1.08x** | 203.7 | **132.3** | **0.65x** | 0.20 / 0.25 | **0.19 / 0.22** |
| `t=1` | `idx_lookup` | 3,877.1 | **4,657.4** | **1.20x** | 263.6 | **158.9** | **0.60x** | 0.26 / 0.30 | **0.21 / 0.26** |
| `t=1` | `index_join` | 4,275.8 | **4,672.9** | **1.09x** | 263.5 | **174.4** | **0.66x** | 0.24 / 0.28 | **0.21 / 0.25** |
| `t=1` | `full_scan` | 32.5 | **47.8** | **1.47x** | 41,323.1 | **28,472.8** | **0.69x** | 30.95 / 33.72 | **21.16 / 21.50** |
| `t=1` | `full_scan_tbl` | 39.3 | **73.7** | **1.88x** | 36,234.1 | **21,206.0** | **0.59x** | 25.34 / 29.19 | **13.63 / 14.21** |
| `t=8` | `pk_point` | 26,642.8 | **29,174.8** | **1.10x** | 96.5 | 97.2 | 1.01x | 0.29 / 0.47 | **0.28 / 0.46** |
| `t=8` | `uk_point` | 26,362.3 | **29,096.8** | **1.10x** | 98.7 | **97.7** | **0.99x** | 0.30 / 0.48 | **0.28 / 0.46** |
| `t=8` | `batch_point` | 24,339.9 | **27,512.1** | **1.13x** | 112.3 | **105.6** | **0.94x** | 0.32 / 0.53 | **0.29 / 0.49** |
| `t=8` | `range_scan` | 20,070.8 | **24,046.2** | **1.20x** | 171.6 | **140.0** | **0.82x** | 0.39 / 0.68 | **0.33 / 0.57** |
| `t=8` | `idx_covering` | 20,210.5 | **23,564.6** | **1.17x** | 165.0 | **143.3** | **0.87x** | 0.39 / 0.68 | **0.34 / 0.59** |
| `t=8` | `idx_lookup` | 16,549.1 | **20,433.8** | **1.23x** | 247.5 | **189.9** | **0.77x** | 0.46 / 0.86 | **0.38 / 0.69** |
| `t=8` | `index_join` | 18,266.7 | **21,296.3** | **1.17x** | 208.2 | **182.5** | **0.88x** | 0.43 / 0.73 | **0.37 / 0.64** |
| `t=8` | `full_scan` | 149.4 | **204.0** | **1.37x** | 63,080.0 | **45,992.2** | **0.73x** | 53.10 / 68.05 | **39.34 / 51.94** |
| `t=8` | `full_scan_tbl` | 170.5 | **298.1** | **1.75x** | 55,543.9 | **32,176.1** | **0.58x** | 47.10 / 58.92 | **26.90 / 36.89** |

### 2. `tc_10k` (10,000 rows)

| Threads | Workload | Go QPS | RS QPS | QPS B/A | Go CPU (`µs/q`) | RS CPU (`µs/q`) | CPU B/A | Go `p50 / p99` (ms) | RS `p50 / p99` (ms) |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| `t=1` | `pk_point` | 6,330.6 | **6,513.4** | **1.03x** | 167.3 | **100.9** | **0.60x** | 0.16 / 0.20 | **0.15 / 0.18** |
| `t=1` | `uk_point` | 6,302.3 | **6,516.7** | **1.03x** | 167.1 | **101.1** | **0.61x** | 0.16 / 0.20 | **0.15 / 0.18** |
| `t=1` | `batch_point` | 5,999.2 | **6,129.9** | **1.02x** | 177.7 | **108.6** | **0.61x** | 0.16 / 0.21 | **0.16 / 0.20** |
| `t=1` | `range_scan` | 4,880.5 | **5,450.1** | **1.12x** | 209.6 | **129.0** | **0.62x** | 0.20 / 0.24 | **0.18 / 0.21** |
| `t=1` | `idx_covering` | 4,956.8 | **5,388.7** | **1.09x** | 203.5 | **130.4** | **0.64x** | 0.20 / 0.24 | **0.18 / 0.21** |
| `t=1` | `idx_lookup` | 4,137.6 | **4,985.9** | **1.21x** | 248.4 | **143.8** | **0.58x** | 0.24 / 0.28 | **0.20 / 0.23** |
| `t=1` | `index_join` | 4,272.3 | **4,757.8** | **1.11x** | 265.4 | **169.8** | **0.64x** | 0.24 / 0.28 | **0.21 / 0.25** |
| `t=1` | `full_scan` | 284.3 | **387.2** | **1.36x** | 4,947.3 | **3,625.1** | **0.73x** | 3.50 / 5.57 | **2.59 / 2.71** |
| `t=1` | `full_scan_tbl` | 344.4 | **548.4** | **1.59x** | 4,307.7 | **2,784.0** | **0.65x** | 2.86 / 4.82 | **1.84 / 1.93** |
| `t=8` | `pk_point` | 26,750.5 | **29,424.3** | **1.10x** | 95.9 | **95.7** | **1.00x** | 0.29 / 0.48 | **0.27 / 0.46** |
| `t=8` | `uk_point` | 26,602.7 | **29,496.0** | **1.11x** | 97.2 | **95.5** | **0.98x** | 0.29 / 0.48 | **0.27 / 0.46** |
| `t=8` | `batch_point` | 24,688.8 | **27,572.0** | **1.12x** | 110.7 | **105.0** | **0.95x** | 0.32 / 0.52 | **0.29 / 0.48** |
| `t=8` | `range_scan` | 20,115.5 | **24,057.2** | **1.20x** | 171.5 | **139.7** | **0.81x** | 0.39 / 0.70 | **0.33 / 0.57** |
| `t=8` | `idx_covering` | 20,348.0 | **23,806.5** | **1.17x** | 164.8 | **142.2** | **0.86x** | 0.38 / 0.67 | **0.33 / 0.57** |
| `t=8` | `idx_lookup` | 17,425.5 | **21,666.8** | **1.24x** | 224.7 | **170.5** | **0.76x** | 0.44 / 0.86 | **0.37 / 0.63** |
| `t=8` | `index_join` | 18,435.5 | **21,492.9** | **1.17x** | 206.0 | **182.1** | **0.88x** | 0.42 / 0.74 | **0.37 / 0.63** |
| `t=8` | `full_scan` | 1,276.0 | **1,692.7** | **1.33x** | 7,069.0 | **5,292.6** | **0.75x** | 5.88 / 11.87 | **4.63 / 7.56** |
| `t=8` | `full_scan_tbl` | 1,418.9 | **2,317.1** | **1.63x** | 6,327.6 | **3,907.9** | **0.62x** | 5.22 / 11.24 | **3.29 / 5.99** |

## Profiling Diagnosis & Before/After Impact (`main@c40da3f6` -> C4)

Running `perf record -e cpu-clock -F 999` on `t=8` full scans of `main@c40da3f6` uncovered four concrete hot-path bottlenecks — all invisible at `t=1` point lookups but catastrophic under 8-thread wide scans:

1. **Per-row `Arc<Location>` refcount bouncing in `eval_bool` (`60.8%` of `full_scan` `t=8` CPU)**: `eval_bool` unconditionally called `ctx.type_ctx()` (cloning and immediately dropping the process-wide `UTC` `Arc<Location>` singleton) even when `expr_list` was empty. `UnionScanExec` + `MemRowsIter` called `eval_bool` twice per row across all 8 cores, saturating the single cache line in `__aarch64_ldadd8_{relax,rel}`.
   - **Fix**: Early-return on empty `expr_list` in `eval_bool`, add `EvalContext::type_ctx_ref() -> Cow<'_, TypeContext>` (borrowing `&self.sctx.type_ctx` with zero atomic RMWs), and hoist predicate evaluation in `MemRowsIter::next_batch` / `UnionScanExec::next_impl`.
2. **Direct-to-`Chunk` batch decode (`MemRowsIter::next_batch`)**: Avoids per-row `Vec<Datum>` allocation and double `MutRow` copy on cached-table scans without virtual columns: `MemRowsIterForTable::next_batch` decodes directly into `req` via `ChunkDecoder::decode_to_chunk`, and `MemRowsIterForIndex::next_batch` decodes straight into its reusable `MutRow` and appends to `req`.
3. **Cross-core `Arc<Location>` contention in `produce_dec` (`33.5%` CPU) & `re_encode_handle_to` (`30.6%` CPU)**: `SUM(k)` casts `BIGINT -> DECIMAL` via `produce_dec` (calling `&type_ctx(ctx)` per row), and `MemIndexReader` decodes index handles via `re_encode_handle_to` (calling `&utc()` per row).
   - **Fix**: Use `&ctx.type_ctx_ref()` in `produce_dec`, and add `tidb_base::gostd::time::utc_ref() -> &'static Arc<Location>` (plus `is_utc`) in `tidb-tablecodec`.
4. **Redundant prepared-parameter type inference in `Constant::eval_int` & `intern_name` (`~22%` CPU)**: Evaluating `WHERE k >= ?` row-by-row called `self.ty(ctx)` twice per row (each running `get_param_value` -> `default_type_for_value` -> `intern_name` `HashSet`/SipHash).
   - **Fix**: Fast-path integer `ParamMarker` datums in `Constant::eval_int` (skipping redundant `self.ty(ctx)` when `dt` is `KindInt64`/`KindUint64`) and fast-path the 12 common charset/collation literals in `tidb_parser::types::field_type::intern_name`.

### Before (`main@c40da3f6`) vs After (C4) on `tc_100k` `t=8`

| Workload (`tc_100k`, `t=8`) | Before RS QPS (`vs Go`) | After RS QPS (`vs Go`) | QPS Gain | Before RS CPU (`vs Go`) | After RS CPU (`vs Go`) | CPU Reduction |
|---|---:|---:|---:|---:|---:|---:|
| `pk_point` | 29,276.2 (1.10x) | 29,174.8 (**1.10x**) | 1.00x | 97.2 µs (1.01x) | 97.2 µs (1.01x) | 1.00x |
| `uk_point` | 29,232.0 (1.10x) | 29,096.8 (**1.10x**) | 1.00x | 96.8 µs (0.99x) | 97.7 µs (**0.99x**) | 0.99x |
| `batch_point` | 27,381.0 (1.11x) | 27,512.1 (**1.13x**) | 1.00x | 106.2 µs (0.95x) | 105.6 µs (**0.94x**) | 1.01x |
| `range_scan` | 20,914.7 (1.04x) | **24,046.2 (1.20x)** | **1.15x** | 187.2 µs (1.10x) | **140.0 µs (0.82x)** | **1.34x** |
| `idx_covering` | 21,122.1 (1.04x) | **23,564.6 (1.17x)** | **1.12x** | 182.1 µs (1.11x) | **143.3 µs (0.87x)** | **1.27x** |
| `idx_lookup` | 18,361.7 (1.11x) | **20,433.8 (1.23x)** | **1.11x** | 233.2 µs (0.95x) | **189.9 µs (0.77x)** | **1.23x** |
| `index_join` | 20,380.2 (1.11x) | **21,296.3 (1.17x)** | **1.04x** | 198.7 µs (0.96x) | **182.5 µs (0.88x)** | **1.09x** |
| `full_scan` | 35.3 (0.23x) | **204.0 (1.37x)** | **5.78x** | 227,737.4 µs (3.63x) | **45,992.2 µs (0.73x)** | **4.95x** |

## Cold-Reload Resilience Note

Because `tidb-rs` reloads `tc_100k` (300k KV entries) in `1.08 s` vs Go's `3.50 s` (which exceeds the default `3 s` `tidb_table_cache_lease`), cold-start transitions recover much faster on `tidb-rs`: in un-warmed alternating runs, Go dropped to `74%–82%` cache hit rate while `tidb-rs` stayed at `94%–96%`. Pre-warming before each measurement window isolated the steady-state `100.0%` cache-hit comparison reported above.
