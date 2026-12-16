# Fallback Single-Thread (`t1`) CPU Profile Baseline: tidb-rs vs Go TiDB v8.5.8

Date: 2026-12-16. Measured on the post-regression-fix baseline combining PRs `#1160`, `#1161`,
and `#1162` (`main` @ `b17820d3` + `#1162` @ `10c636f0`), before Thin LTO.

## Setup & Reproducibility

- Host: Linux `7.0.0-42-generic` `aarch64` VM (`diana-on-leon-vm`).
- Toolchain / tools: `rustc 1.100.1 (20ddd0171 2026-11-25)`, `sysbench 1.0.20`,
  `perf version 7.0.14`, Go TiDB `v8.5.8` (`tiup playground v8.5.8`).
- Topology: 1 PD (`:26379`), 1 TiKV, 1 Go TiDB (`:28000`, status `:34080`), 1 `tidb-rs`
  (`:28001`, status `:34081`), TLS enabled on both (`--auto-tls true`):
  ```bash
  # Build tidb-rs with frame pointers for ARM64 FP call-graph capture:
  RUSTFLAGS="-C force-frame-pointers=yes" cargo build --release --locked -p poc-server
  # Start tidb-rs against the playground PD:
  tidb-server --pd 127.0.0.1:26379 -P 28001 --status-port 34081 \
    --new-stack fallback --auto-tls true --socket ""
  ```
- Data: `sbtest.sbtest1` (`1` table × `100,000` rows, `ANALYZE TABLE sbtest1` completed).
- Workloads (`--skip_trx=on`, 20 s per run):
  ```bash
  scripts/sysbench-run.sh compare \
    -a 127.0.0.1:28000 -A 127.0.0.1:34080 \
    -b 127.0.0.1:28001 -B 127.0.0.1:34081 \
    -W oltp_point_select -T "1" -d 20 -t 1 -s 100000
  scripts/sysbench-run.sh compare \
    -a 127.0.0.1:28000 -A 127.0.0.1:34080 \
    -b 127.0.0.1:28001 -B 127.0.0.1:34081 \
    -W oltp_read_only -T "1" -d 20 -t 1 -s 100000
  ```
- Profile capture commands (run during steady-state `t1` load):
  - `tidb-rs`: `perf record -F 999 -p <pid> --call-graph fp -o <out>.data -- sleep 15`
    (`100.00%` of samples attributed; `8,621` samples for `point_select`, `10,981` samples for
    `read_only`).
  - Go TiDB v8.5.8: `curl -sS "http://127.0.0.1:34080/debug/pprof/profile?seconds=15" -o <out>.pb.gz`
    (`10.09 s` CPU for `point_select`, `11.82 s` CPU for `read_only`; `99.4%–100.0%` attributed).
- SVG flamegraphs (static SVGs with `<title>` hover tooltips):
  - [`tidb-rs-fallback-point-select-t1.svg`](flamegraphs/tidb-rs-fallback-point-select-t1.svg)
  - [`go-tidb-v8.5.8-point-select-t1.svg`](flamegraphs/go-tidb-v8.5.8-point-select-t1.svg)
  - [`tidb-rs-fallback-read-only-t1.svg`](flamegraphs/tidb-rs-fallback-read-only-t1.svg)
  - [`go-tidb-v8.5.8-read-only-t1.svg`](flamegraphs/go-tidb-v8.5.8-read-only-t1.svg)

## Recovery From the Fallback `t1` Regression (`#1160`, `#1161`, `#1162`)

Three root causes introduced between 2026-12-08 and 2026-12-16 pushed single-thread fallback
sysbench B/A down to `0.87–0.90x`:

1. **`#1160` (future size > jemalloc 32 KiB tcache cap)**: Taking `fut: F` by value in
   `run_with_cancel_and_timeout` / `run_with_exec_details` stored `F` as an `async fn` upvar
   and again inside wrapper futures (`with_exec_details` / `select!` / `timeout`), inflating
   `KVSnapshot::get` to `39,448 B` (`10,334` large jemalloc allocations per 10k point selects).
   `#1160` introduces `ExecDetailsScope`, pins `fut` once in-place at the call site, and passes
   `Pin<&mut F>`, reducing `KVSnapshot::get` to `10,376 B` and `large_nmalloc` from `10,334` to
   `232` (`-97.8%`).
2. **`#1161` (`VisitInfo` cloning & per-entry temp-table lookup)**: Cloning `Vec<VisitInfo>`
   per plan-cache hit and doing a per-`VisitInfo` `table_by_name` lookup for temporary tables
   added `~148 allocs/stmt`. Sharing `Arc<[VisitInfo]>` and adding an O(1)
   `has_temporary_table()` fast path cut 10k prepared `point_select` allocations from `649.7`
   to `501.7/stmt` (`-22.8%`).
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
`layer_pct × total_cpu_us_per_query`. Because Go's pprof combines TiKV client RPC, store/copr
framing, and protobuf under `Client-Go / gRPC / Protobuf RPC`, the RPC delta is reported on
the combined `RPC + Store + tipb` subtotal row rather than on the individual Rust sub-rows.

### `oltp_point_select` (`t1`)

Total SQL-node CPU: **`tidb-rs` 93.1 µs/q** (`8,621` FP samples) vs **Go v8.5.8 132.7 µs/q**
(`10.09 s` CPU pprof).

| Layer | tidb-rs % | tidb-rs µs/q | Go v8.5.8 % | Go µs/q | Delta (rs − Go) |
|---|---:|---:|---:|---:|---:|
| Client RPC (`tonic`/`h2`/`hyper`/`prost`) | 27.90% | 26.0 | — | — | — |
| Store / Copr Client (`tidb_store`) | 1.91% | 1.8 | — | — | — |
| `tipb` / `protobuf 2.8` (`grpcio`: **0.00%**) | 0.28% | 0.3 | — | — | — |
| **RPC + Store + `tipb` subtotal** *(Go: `client-go`/gRPC/protobuf)* | **30.09%** | **28.0** | **32.71%** | **43.4** | **−15.4 µs (−35%)** |
| MySQL Protocol & TLS (`rustls`/`ring` vs `server`/`crypto/tls`) | 21.61% | 20.1 | 15.16% | 20.1 | 0.0 µs |
| PoC Router Shell (`poc_session` direct; `checkpoint` 1.42%) | 1.39% | 1.3 | — | — | +1.3 µs |
| Planner / Plan Cache / Priv / InfoSchema | 4.00% | 3.7 | 7.73% | 10.3 | −6.6 µs |
| Executor / Expr / Chunk / Codec | 6.44% | 6.0 | 6.54% | 8.7 | −2.7 µs |
| Session / Txn / Runtime Glue | 12.92% | 12.0 | 5.45% | 7.2 | **+4.8 µs** |
| Memory Allocation / GC (`jemalloc` vs Go GC) | 7.08% | 6.6 | 10.11% | 13.4 | −6.8 µs |
| Tokio / Go Runtime / OS Syscalls / Kernel | 16.47% | 15.3 | 22.30% | 29.6 | −14.3 µs |
| **Total** | **100.00%** | **93.1** | **100.00%** | **132.7** | **−39.6 µs (−30%)** |

Notes on `oltp_point_select`:
- Including frames called directly by `poc_session` (`checkpoint()` `1.42%` + router dispatch/boxing
  `2.28%`), total PoC router shell overhead is **`3.70%` (`3.4 µs/q`)**.

### `oltp_read_only` (`t1`)

Total SQL-node CPU: **`tidb-rs` 169.4 µs/q** (`10,981` FP samples) vs **Go v8.5.8 218.6 µs/q**
(`11.82 s` CPU pprof).

| Layer | tidb-rs % | tidb-rs µs/q | Go v8.5.8 % | Go µs/q | Delta (rs − Go) |
|---|---:|---:|---:|---:|---:|
| Client RPC (`tonic`/`h2`/`hyper`/`prost`) | 24.67% | 41.8 | — | — | — |
| Store / Copr Client (`tidb_store`) | 4.57% | 7.7 | — | — | — |
| `tipb` / `protobuf 2.8` (`grpcio`: **0.00%**) | 0.95% | 1.6 | — | — | — |
| **RPC + Store + `tipb` subtotal** *(Go: `client-go`/gRPC/protobuf)* | **30.19%** | **51.1** | **29.95%** | **65.5** | **−14.4 µs (−22%)** |
| MySQL Protocol & TLS (`rustls`/`ring` vs `server`/`crypto/tls`) | 14.18% | 24.0 | 9.98% | 21.8 | **+2.2 µs** |
| PoC Router Shell (`poc_session` direct; `checkpoint` 1.23%) | 1.23% | 2.1 | — | — | +2.1 µs |
| Planner / Plan Cache / Priv / InfoSchema | 3.07% | 5.2 | 6.01% | 13.1 | −7.9 µs |
| Executor / Expr / Chunk / Codec | 17.15% | 29.1 | 12.52% | 27.4 | **+1.7 µs** |
| Session / Txn / Runtime Glue | 9.92% | 16.8 | 5.75% | 12.6 | **+4.2 µs** |
| Memory Allocation / GC (`jemalloc` vs Go GC) | 7.49% | 12.7 | 12.77% | 27.9 | −15.2 µs |
| Tokio / Go Runtime / OS Syscalls / Kernel | 16.78% | 28.4 | 22.42% | 49.0 | −20.6 µs |
| Other / Unattributed | 0.00% | 0.0 | 0.59% | 1.3 | −1.3 µs |
| **Total** | **100.00%** | **169.4** | **100.00%** | **218.6** | **−49.2 µs (−23%)** |

Notes on `oltp_read_only`:
- Total PoC router shell + `checkpoint()` overhead is **`2.64%` (`4.5 µs/q`)**.
- Three layers spend more CPU per query in `tidb-rs` than in Go:
  1. **`Session / Txn / Runtime Glue`**: `+4.2 µs/q` (`16.8` vs `12.6 µs/q`; also `+4.8 µs/q`
     on `point_select`), the largest positive delta in both workloads.
  2. **`MySQL Protocol & TLS`**: `+2.2 µs/q` (`24.0` vs `21.8 µs/q`; parity `0.0 µs/q` on
     `point_select`).
  3. **`Executor / Expr / Chunk / Codec`**: `+1.7 µs/q` (`29.1` vs `27.4 µs/q`), where
     `tidb_chunk::` accounts for `8.77%` (`14.9 µs/q`) inclusive and `GoSlice::append_slow`
     alone accounts for `2.98%` (`5.0 µs/q`) (see below).

## Findings & Attribution

### 1. Session / Txn / Runtime Glue (`+4.8 µs/q` `point_select`, `+4.2 µs/q` `read_only`)

The largest positive CPU delta against Go in both workloads sits in `Session / Txn / Runtime
Glue` (`12.92%` / `12.0 µs/q` on `point_select`, `9.92%` / `16.8 µs/q` on `read_only`).
Breakdown by innermost crate and top leaf frames within this layer:

- Crate breakdown (`point_select` / `read_only` % of total CPU): `tidb_sessionctx`
  `4.64%` / `3.19%`, `tidb_session` `2.64%` / `1.97%`, `tidb_base` `2.02%` / `1.65%`,
  `tidb_memory` `1.59%` / `1.58%`, `tidb_metrics` `0.67%` / `0.32%`, `tidb_execdetails`
  `0.57%` / `0.53%`, `tidb_kv` + `tidb_sessiontxn` + `tidb_domain` + `tidb_model`
  `0.79%` / `0.69%`.
- Top leaf frames inside this layer (`point_select` / `read_only`): ARM64 atomic operations
  (`__aarch64_cas8_acq_rel` + `__aarch64_ldadd8_rel` + `__aarch64_ldadd8_relax`) `2.49%` /
  `1.89%`, `[[vdso]]` clock reads `1.03%` / `0.82%`, `arc_swap` debt/protection `0.14%` /
  `0.11%`, `Sip13Rounds::write` `0.14%` / `0.10%`.

### 2. High-ROI Hotspot: `tidb_chunk::GoSlice::grow` (`2.98%` of `oltp_read_only` CPU)

Observed directly in the `oltp_read_only` `t1` profile:
- `tidb_chunk::` accounts for `8.77%` (`14.9 µs/q`) inclusive CPU; within it,
  `tidb_chunk::GoSlice<E>::append_slow` (`grow`) accounts for **`2.98%` (`5.0 µs/q`)**
  inclusive (`327 / 10,981` samples: `GoSlice<1>::append_slow` `2.76%` (`303`) +
  `GoSlice<8>::append_slow` `0.22%` (`24`); all `GoSlice<1>` + `GoSlice<8>` methods together
  including `make`/`capb`/`i64_at` are `3.60%`).
- Within `append_slow` / `grow`, `<u8 as core::clone::Clone>::clone` (`1.35%` self CPU) and
  `<allocator_api2::stable::vec::Vec<u8, tidb_chunk::goslice::GoSliceAlloc>>::set_len` (`1.18%`
  self CPU) appear as top leaf frames (together `2.53%`, `~4.3 µs/q` of pure byte-loop copy).
- In `crates/chunk/src/goslice.rs` (`grow` at line 521, `unshare` at line 478, and `make` at
  line 344), buffers are allocated with `AVec::with_capacity_in` and then populated via
  `v.extend_from_slice(...)` and `v.resize(newcap * E, 0)` (which lack `Copy` specialization in
  `allocator_api2` on stable Rust).
- **Hypothesis (to be verified in a follow-up PR with before/after measurements)**: replacing
  `extend_from_slice` + `resize(..., 0)` with `allocate_zeroed` + `copy_nonoverlapping` +
  `write_bytes` (and removing `#[cold]` on `grow`) is expected to reclaim most of the `~2.5–3%`
  (`~4–5 µs/q`) `oltp_read_only` CPU spent in byte-by-byte copies.

### 3. Why `0.77x` CPU Still Yields `0.99x` QPS on `oltp_read_only` `t1`

Single-thread QPS is bounded by serial wall-clock latency, not CPU throughput. In `tidb-rs`,
kernel wakeup stacks containing `__wake_up_sync_key`, `try_to_wake_up`, `eventfd_write`, or
`futex_wake` in the top 10 leaf frames total **`11.42%`** (`984 / 8,621`) on `point_select`
and **`13.02%`** (`1,429 / 10,981`) on `read_only`, partitioning cleanly into two mutually
exclusive components:

- **Loopback TCP peer wakeups (`7.31%` / `630` on `point_select`, `5.65%` / `620` on
  `read_only`)**: synchronous kernel wakeups of `sysbench` and `tikv`/`pd` on the same VM when
  `tidb-server` writes to loopback sockets (`TcpStream::poll_write_priv` +
  `Registration::poll_io`). Go pays the same kernel cost inside `syscall.Syscall6`.
- **Intra-process Tokio worker unparks (`4.11%` / `354` on `point_select`, `7.37%` / `809` on
  `read_only` = `5.76%` `futex_wake` + `1.61%` `eventfd_write`)**: `notify_parked_local` and
  `io::driver::Handle::unpark` waking other Tokio worker threads when `tonic`/`h2`/`run_tso`
  callbacks, `CopIterator` workers, and `SortExec` / `HashAggExec` `ExecPool` tasks wake the
  awaiting session task. (Including userspace scheduler entry frames above the kernel wakeup,
  total inclusive `notify_parked` / `Handle::unpark` is `4.54%` on `point_select` and `8.33%`
  on `read_only`.)

### 4. Architecture Evaluation: PoC Router Bypass vs `grpcio`/`protobuf` Replacement

- **Bypassing the PoC router shell on the hot path**: Low ROI today. Total measured
  `poc_session` + `checkpoint()` CPU is `3.70%` (`3.4 µs/q`) on `point_select` and `2.64%`
  (`4.5 µs/q`) on `read_only`, which tightly bounds the single-thread latency reduction
  available from bypassing the router shell. Not worth introducing a parallel dispatch path
  while PoC fallback is still required for unported statements; this cost disappears once PoC
  is retired.
- **Replacing `grpcio`/`protobuf` with `tonic`/`prost`**:
  - The TiKV/PD RPC transport in `tikv-client` (`client-rust`) **already runs on `tonic 0.12` +
    `h2 0.4` + `hyper 1.12` + `prost 0.13`**, and the combined `RPC + Store + tipb` layer
    already uses `35%` less CPU than Go on `point_select` (`28.0` vs `43.4 µs/q`) and `22%`
    less on `read_only` (`51.1` vs `65.5 µs/q`).
  - `grpcio v0.10.4` (pulled in transitively by both `kvproto` and `tipb` in `Cargo.lock`)
    recorded **`0` samples (`0.00%` runtime CPU)** in both profiles.
  - `protobuf 2.8` (`tipb` DAGRequest / SelectResponse) is only **`0.28%` (`0.3 µs/q`)** on
    `point_select` and **`0.95%` exclusive / `1.66%` inclusive (`1.6 µs/q`)** on `read_only`.
    Rewriting `tipb` off `protobuf 2.8` across the workspace and vendored TiKV crates would
    target `< 1%` of runtime CPU at high maintenance cost.
