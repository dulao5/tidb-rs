# Fallback Single-Thread (`t1`) CPU Profile Baseline: tidb-rs vs Go TiDB v8.5.8

Date: 2026-12-16. Measured on the post-regression-fix baseline combining PRs `#1160`, `#1161`,
and `#1162` (top of `main` @ `b17820d3` + `#1162` @ `10c636f0`), before Thin LTO.

## Setup

- Host: Linux ARM64 VM (`diana-on-leon-vm`), `tiup playground v8.5.8`: 1 PD (`:26379`),
  1 TiKV, 1 Go TiDB (`:28000`, status `:34080`), 1 `tidb-rs --new-stack=fallback` (`:28001`,
  status `:34081`), TLS enabled on both (`--auto-tls true`).
- Data: `sbtest.sbtest1` (`1` table × `100,000` rows, `ANALYZE TABLE sbtest1` completed).
- Workloads (`scripts/sysbench-run.sh compare --skip_trx=on`, 20 s per run):
  - `oltp_point_select` (`t1`): prepared `SELECT c FROM sbtest1 WHERE id=?`.
  - `oltp_read_only` (`t1`): 10 point selects + 4 range queries per transaction (`--skip_trx=on`).
- Profilers:
  - `tidb-rs`: Linux `perf record -F 999 --call-graph fp` against a release build compiled with
    `RUSTFLAGS="-C force-frame-pointers=yes"` (`100.00%` of samples attributed; `8,621` samples
    for `point_select`, `10,981` samples for `read_only`).
  - Go TiDB v8.5.8: `/debug/pprof/profile?seconds=15` (`10.09 s` CPU for `point_select`,
    `11.82 s` CPU for `read_only`; `99.4%–100.0%` attributed).
- Interactive flamegraphs:
  - [`tidb-rs-fallback-point-select-t1.svg`](flamegraphs/tidb-rs-fallback-point-select-t1.svg)
  - [`go-tidb-v8.5.8-point-select-t1.svg`](flamegraphs/go-tidb-v8.5.8-point-select-t1.svg)
  - [`tidb-rs-fallback-read-only-t1.svg`](flamegraphs/tidb-rs-fallback-read-only-t1.svg)
  - [`go-tidb-v8.5.8-read-only-t1.svg`](flamegraphs/go-tidb-v8.5.8-read-only-t1.svg)

## Recovery From the Fallback `t1` Regression (`#1160`, `#1161`, `#1162`)

Three root causes introduced between 2026-12-08 and 2026-12-16 pushed single-thread fallback
sysbench B/A down to `0.87–0.90x`:

1. **`#1160` (future size > jemalloc 32 KiB tcache cap)**: `ExecDetailsScope` + by-value
   `pin!(fut)` inside `async fn` inflated `KVSnapshot::get` to `39,448 B` (`10,334` large
   jemalloc allocations per 10k point selects). Pinning in-place at call sites reduced
   `KVSnapshot::get` to `10,376 B` and `large_nmalloc` from `10,334` to `232` (`-97.8%`).
2. **`#1161` (`VisitInfo` cloning & temp-table scan)**: Cloning `Vec<VisitInfo>` per plan-cache
   hit and scanning `InfoSchema` for temporary tables added `~148 allocs/stmt`. Sharing
   `Arc<[VisitInfo]>` and adding an O(1) `has_temporary_table()` fast path cut 10k prepared
   `point_select` allocations from `649.7` to `501.7/stmt` (`-22.8%`).
3. **`#1162` (`SessionView` & `ExprCtx` churn)**: Per-statement `String` clones in `SessionView`,
   per-stmt `AllowAllPrivilegeChecker` / `KVStorePropProvider` `Arc` boxing, and uncached
   `SessCtx::expr_ctx()` added `~39 allocs/stmt`. Interning/caching them brought the combined
   build down to **`462.7 allocs/stmt`** (`-28.8%` vs `649.7`, and `-85.6/stmt` below the
   2026-12-08 baseline of `548.3`).

Combined post-PR1+2+3 single-thread comparison (default `[profile.release]`, `lto = false`):

| Workload (`t1`, 20 s) | Go v8.5.8 QPS | tidb-rs QPS | QPS B/A | Go `cpu_us/q` | tidb-rs `cpu_us/q` | CPU B/A | p95 B/A |
|---|---:|---:|---:|---:|---:|---:|---:|
| `oltp_point_select` | 5,068.01 | **5,131.02** | **1.01x** | 132.7 | **93.1** | **0.70x** | n/a |
| `oltp_read_only` | 3,599.50 | **3,577.37** | **0.99x** | 218.6 | **169.4** | **0.77x** | **0.98x** (`4.11` vs `4.19 ms`) |

## Layer-by-Layer CPU Attribution

Each sample is assigned to one mutually exclusive layer based on its innermost domain frame
(with allocator/GC leaf frames attributed to Memory Allocation / GC). Absolute `µs/q` is
`layer_pct × total_cpu_us_per_query`.

### `oltp_point_select` (`t1`)

Total SQL-node CPU: **`tidb-rs` 93.1 µs/q** (`8,621` FP samples) vs **Go v8.5.8 132.7 µs/q**
(`10.09 s` CPU pprof).

| Layer | tidb-rs % | tidb-rs µs/q | Go v8.5.8 % | Go µs/q | Delta (rs − Go) |
|---|---:|---:|---:|---:|---:|
| Client RPC (`tonic`/`h2`/`hyper`/`prost` vs `client-go`/gRPC) | 27.90% | 26.0 | 32.71% | 43.4 | −17.4 µs |
| Store / Copr Client (`tidb_store`) | 1.91% | 1.8 | *(in Client RPC)* | — | — |
| `tipb` / `protobuf 2.8` (`grpcio`: **0.00%**) | 0.28% | 0.3 | *(in Client RPC)* | — | — |
| MySQL Protocol & TLS (`rustls`/`ring` vs `server`/`crypto/tls`) | 21.61% | 20.1 | 15.16% | 20.1 | 0.0 µs |
| PoC Router Shell (`poc_session` direct; `checkpoint` 1.42%) | 1.39% | 1.3 | — | — | +1.3 µs |
| Planner / Plan Cache / Priv / InfoSchema | 4.00% | 3.7 | 7.73% | 10.3 | −6.6 µs |
| Executor / Expr / Chunk / Codec | 6.44% | 6.0 | 6.54% | 8.7 | −2.7 µs |
| Session / Txn / Runtime Glue | 12.92% | 12.0 | 5.45% | 7.2 | +4.8 µs |
| Memory Allocation / GC (`jemalloc` vs Go GC) | 7.08% | 6.6 | 10.11% | 13.4 | −6.8 µs |
| Tokio / Go Runtime / OS Syscalls / Kernel | 16.47% | 15.3 | 22.30% | 29.6 | −14.3 µs |
| **Total** | **100.00%** | **93.1** | **100.00%** | **132.7** | **−39.6 µs (−30%)** |

Notes on `oltp_point_select`:
- Combining `Client RPC + Store + tipb/protobuf` gives `28.1 µs/q` in `tidb-rs` vs `43.4 µs/q`
  in Go (`-35%`).
- Including frames called directly by `poc_session` (`checkpoint()` `1.42%` + router dispatch/boxing
  `2.28%`), total PoC router shell overhead is **`3.70%` (`3.4 µs/q`)**.

### `oltp_read_only` (`t1`)

Total SQL-node CPU: **`tidb-rs` 169.4 µs/q** (`10,981` FP samples) vs **Go v8.5.8 218.6 µs/q**
(`11.82 s` CPU pprof).

| Layer | tidb-rs % | tidb-rs µs/q | Go v8.5.8 % | Go µs/q | Delta (rs − Go) |
|---|---:|---:|---:|---:|---:|
| Client RPC (`tonic`/`h2`/`hyper`/`prost` vs `client-go`/gRPC) | 24.67% | 41.8 | 29.95% | 65.5 | −23.7 µs |
| Store / Copr Client (`tidb_store`) | 4.57% | 7.7 | *(in Client RPC)* | — | — |
| `tipb` / `protobuf 2.8` (`grpcio`: **0.00%**) | 0.95% | 1.6 | *(in Client RPC)* | — | — |
| MySQL Protocol & TLS (`rustls`/`ring` vs `server`/`crypto/tls`) | 14.18% | 24.0 | 9.98% | 21.8 | +2.2 µs |
| PoC Router Shell (`poc_session` direct; `checkpoint` 1.23%) | 1.23% | 2.1 | — | — | +2.1 µs |
| Planner / Plan Cache / Priv / InfoSchema | 3.07% | 5.2 | 6.01% | 13.1 | −7.9 µs |
| Executor / Expr / Chunk / Codec | 17.15% | **29.1** | 12.52% | **27.4** | **+1.7 µs** |
| Session / Txn / Runtime Glue | 9.92% | 16.8 | 5.75% | 12.6 | +4.2 µs |
| Memory Allocation / GC (`jemalloc` vs Go GC) | 7.49% | 12.7 | 12.77% | 27.9 | −15.2 µs |
| Tokio / Go Runtime / OS Syscalls / Kernel | 16.78% | 28.4 | 22.42% | 49.0 | −20.6 µs |
| Other / Unattributed | 0.00% | 0.0 | 0.59% | 1.3 | −1.3 µs |
| **Total** | **100.00%** | **169.4** | **100.00%** | **218.6** | **−49.2 µs (−23%)** |

Notes on `oltp_read_only`:
- Combining `Client RPC + Store + tipb/protobuf` gives `51.1 µs/q` in `tidb-rs` vs `65.5 µs/q`
  in Go (`-22%`).
- Total PoC router shell + `checkpoint()` overhead is **`2.64%` (`4.5 µs/q`)**.
- **`Executor / Expr / Chunk / Codec` is the only domain layer where `tidb-rs` spends more
  CPU per query than Go (`29.1` vs `27.4 µs/q`)**, driven almost entirely by one bug-like
  performance cliff in `tidb_chunk::GoSlice::grow` (detailed below).

## Findings & Next-Step Attribution

### 1. Real High-ROI Hotspot: `tidb_chunk::GoSlice::grow` (`8.77%` of `oltp_read_only` CPU)

In `crates/chunk/src/goslice.rs` (`grow` at line 521 and `unshare` at line 478):

- Both methods are marked `#[cold]` (which directs LLVM toward size optimization and inhibits
  loop vectorization / `memcpy` idiom recognition).
- Both allocate with `AVec::with_capacity_in`, then call `v.extend_from_slice(...)` and
  `v.resize(newcap * E, 0)`. Because `allocator_api2::vec::Vec::extend_from_slice` lacks
  `Copy` specialization on stable Rust, every byte of the grown chunk buffer executes a
  per-byte `<u8 as Clone>::clone` (`1.35%` self CPU) + `Vec::set_len` (`1.18%` self CPU) loop.
- Together, `GoSlice<1>::append_slow` accounts for **`8.77%` (`14.9 µs/q`)** of `oltp_read_only`
  CPU. Replacing `extend_from_slice` + `resize(..., 0)` with `allocate_zeroed` +
  `copy_nonoverlapping` is a ~20-line change with an estimated `~5–8%` `oltp_read_only` CPU win.

### 2. Why `0.77x` CPU Still Yields `0.99x` QPS on `oltp_read_only` `t1`

Single-thread QPS is bounded by serial wall-clock latency, not CPU throughput. In `tidb-rs`,
cross-thread Tokio task handoffs (`__wake_up_sync_key` `5.64%` + `try_to_wake_up` `5.56%` +
`eventfd_write` `1.60%`, totaling `~12.8%` CPU; `TaskLocalFuture<TaskState>` `12.06%` inclusive)
add wakeup hop latency whenever `ExecPool` spawns child tasks for coprocessor/table-reader/sort
workers on a different worker thread from the session connection task.

### 3. Architecture Evaluation: PoC Router Bypass vs `grpcio`/`protobuf` Replacement

- **Bypassing the PoC router shell on the hot path**: Low ROI today. Total `poc_session` +
  `checkpoint()` cost is `3.70%` (`3.4 µs/q`) on `point_select` and `2.64%` (`4.5 µs/q`) on
  `read_only`. End-to-end `--new-stack=strict` vs `fallback` differs by only `~1%` QPS. Not
  worth introducing a parallel dispatch path while PoC fallback is still required for unported
  statements; this cost disappears automatically when PoC is retired.
- **Replacing `grpcio`/`protobuf` with `tonic`/`prost`**:
  - The TiKV/PD RPC transport in `tikv-client` (`client-rust`) **already runs on `tonic 0.12` +
    `h2 0.4` + `hyper 1.12` + `prost 0.13`**, and already uses `36–40%` less CPU than Go's
    `client-go`/gRPC.
  - `grpcio v0.10.4` has **0.00% runtime CPU** (`0` samples in both profiles); it is only an
    unused transitive dependency of `pingcap/tipb` (relevant to build time, not runtime QPS).
  - `protobuf 2.8` (`tipb` DAGRequest / SelectResponse) is only **`0.28%` (`0.3 µs/q`)** on
    `point_select` and **`0.95%` exclusive / `1.66%` inclusive (`1.6 µs/q`)** on `read_only`.
    Rewriting `tipb` off `protobuf 2.8` across the workspace and vendored TiKV crates would buy
    `< 1%` runtime CPU at high maintenance cost.
