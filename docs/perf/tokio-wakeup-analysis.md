# Tokio Cross-Thread Wakeup Analysis (`fallback` `t1`)

Date: 2026-12-16. Analysis based on the ARM64 FP CPU profiles captured in
[`fallback-t1-baseline.md`](fallback-t1-baseline.md) (`oltp_point_select` `t1`: `8,621` samples,
`93.1 µs/q`; `oltp_read_only` `t1`: `10,981` samples, `169.4 µs/q`), plus `--runtime-topology
no-steal` vs `steal` verification on `main @ 32d648d3`. Analysis only — no runtime changes are
proposed in this PR.

## 1. Separating Loopback Kernel Wakeups From Tokio Worker Hops

In the baseline profiles, stacks whose top 10 kernel leaf frames include `__wake_up_sync_key`,
`try_to_wake_up`, `eventfd_write`, or `futex_wake` total **`11.41%`** (`984 / 8,621`) on
`oltp_point_select` and **`13.01%`** (`1,429 / 10,981`) on `oltp_read_only`.

Roughly half of those samples are **not** Tokio cross-thread hops — they are synchronous Linux
loopback TCP peer wakeups (`tcp_sendmsg -> tcp_v4_rcv -> sock_def_readable -> __wake_up_sync_key
-> try_to_wake_up`) waking `sysbench`, `tikv-server`, or `pd-server` on the same VM:

| Wakeup category (top-10 kernel wakeup frames) | `oltp_point_select` `t1` | `oltp_read_only` `t1` | Actionable in Tokio? |
|---|---:|---:|---|
| Loopback TCP write to TiKV/PD (`Registration::poll_io`) | 3.50% (`302`, `3.3 µs/q`) | 3.66% (`402`, `6.2 µs/q`) | No (loopback peer wakeup) |
| Loopback TCP write to MySQL client (`TcpStream::poll_write_priv`) | 3.80% (`328`, `3.5 µs/q`) | 1.99% (`218`, `3.4 µs/q`) | No (loopback peer wakeup) |
| **Loopback TCP subtotal** | **7.31%** (`630`, `6.8 µs/q`) | **5.65%** (`620`, `9.6 µs/q`) | — |
| Tokio `notify_parked_local` (`futex_wake`) | 4.11% (`354`, `3.8 µs/q`) | 5.76% (`632`, `9.8 µs/q`) | **Yes** |
| Tokio `io::driver::Handle::unpark` (`eventfd_write`) | 0.00% (`0`, `0.0 µs/q`) | 1.61% (`177`, `2.7 µs/q`) | **Yes** |
| **Intra-process Tokio unpark subtotal** | **4.11%** (`354`, `3.8 µs/q`) | **7.37%** (`809`, `12.5 µs/q`) | — |
| **Total kernel wakeup stacks** *(rounded from exact sample sums)* | **11.41%** (`984`) | **13.01%** (`1,429`) | — |

Including userspace scheduler entry frames above `notify_parked_local` / `Handle::unpark`,
total inclusive intra-process Tokio unpark work is **`4.54%`** (`391 / 8,621`, `4.2 µs/q`) on
`oltp_point_select` and **`8.33%`** (`915 / 10,981`, `14.1 µs/q`) on `oltp_read_only`.

## 2. Exact Hop-by-Hop Breakdown (Inclusive `notify_parked` / `Handle::unpark`)

| Hop / Mechanism | Code location | `point_select` `t1` | `read_only` `t1` | Why it happens |
|---|---|---:|---:|---|
| **Hop 1: `client-rust` RPC / TSO driver -> session task** | `tonic`/`h2` connection tasks (`Harness<Pin<Box<dyn Future>>>`), `tikv_client::pd::timestamp::run_tso` | 4.36% (`376`) | 3.32% (`365`: `303` `schedule_local` + `59` `run_tso` + `3` `h2::Prioritize`) | `tikv-client` runs background `h2` / `BatchCommands` / TSO tasks on `ExecPool`; completing an RPC wakes the awaiting session task via `schedule_local -> notify_parked_local` (`futex_wake`). |
| **Hop 2: `ExecPool::spawn` + channels in `CopIterator`** | `crates/store/src/copr/coprocessor.rs:1310` (`pool.spawn`), `RespMsg` bounded mpsc, `Notify` | 0.00% (`0`) | 1.26% (`138`: `81` `Rx::RespMsg` + `35` `ExecPool::spawn` + `21` `Notify` + `1` `CopIteratorWorker`) | Multi-region range queries spawn `copIteratorTaskSender` + `copIteratorWorker` tasks on `ExecPool` and pass chunks through bounded `mpsc` channels (`LiteCopIteratorWorker` at `coprocessor.rs:1320` only triggers when `tasks.len() == 1`). |
| **Hop 3: `ExecPool::spawn` + channels in `SortExec` / `HashAggExec`** | `crates/executor/src/sortexec/sort.rs:611,633,653,1134`, `parallel_sort_worker.rs:399,471`, `crates/executor/src/aggregate/agg_hash_executor.rs:144,1103-1177` | 0.00% (`0`) | 1.13% (`124`: `57` `send_or_finish` + `27` `recv_chunk` + `17` `Rx::RowWithError` + `14` `Spawner::spawn` + `9` `HashAggExec` channel) | Even for 100-row range queries (`ORDER BY c`, `DISTINCT c`), `SortExec` spawns `N` sort workers + `ChunkFetcher` + `ResultGenerator`, and `HashAggExec` spawns fetcher + partial/final workers + waiters. |
| **Hop 4: Multi-thread work-stealing cascade + I/O driver unpark** | `tokio::runtime::scheduler::multi_thread` (`transition_worker_from_searching`, `io::driver::Handle::unpark`) | 0.17% (`15`) | 2.62% (`288`: `190` `transition_worker_from_searching` + `91` `IoHandle::unpark` + `6` `park_internal` + `1` `start_poll`) | Spawning 2–7 concurrent tasks per range query wakes sleeping workers, triggering searching-worker handoffs (`futex_wake`) and waking the parked epoll driver (`eventfd_write`). |
| **Total inclusive Tokio unparks** | — | **4.54%** (`391`) | **8.33%** (`915`) | — |
| **MySQL TLS write-back** *(not in Tokio total above)* | `crates/server/src/conn.rs`, `tokio_rustls` | *(3.80% loopback peer)* | *(1.99% loopback peer)* | Writes occur inline on the connection task; kernel wakeup samples here wake `sysbench`, not another `tidb-server` thread. |

Note: between `point_select` (`4.54%` = `4.2 µs/q`) and `read_only` (`8.33%` = `14.1 µs/q`),
inclusive Tokio unpark cost increases by **`+9.9 µs/q`** (`+3.79` percentage points of workload
CPU), driven primarily by Hops 2–4 (`CopIterator` + `SortExec` + `HashAggExec` `ExecPool` spawns
and the resulting multi-thread wakeup cascade).

## 3. Candidate Options & Risk Matrix

| Option | Target hops | Expected `read_only` `t1` gain | Complexity | Key risks |
|---|---|---|---|---|
| **A. Existing `--runtime-topology no-steal` (`Topology::NoSteal`)** (`crates/runtime/src/pool.rs:42`, wired in `crates/poc/server/src/main.rs:648`) | Hops 2, 3, 4 (all intra-`ExecPool` spawns stay on the connection's OS thread) | **Measured below (§4): `−3.9%` `t1` CPU, but `−8.0%` to `−14.3%` QPS regression across all workloads** | Zero (already implemented) | **Disqualified as default** (see §4): `data_store` (`tikv-client`) pins all `tonic`/`h2`/`BatchCommands`/`run_tso` tasks onto worker 0's single-threaded runtime (`+18.6%` to `+31.0%` CPU at `t8`), multi-region `CopIterator`/`SortExec` lose parallelism at `t1`, and heavy queries cause head-of-line blocking on sibling connections. |
| **B. Inline / single-task fast path for small operators** (`SortExec` sequential path for small inputs / `tidb_executor_concurrency = 1`, `HashAggExec` inline path, `LiteCopIteratorWorker` check) | Hops 2, 3, and most of Hop 4 (~3.8–5.0% CPU in `read_only`) | ~3–4% `read_only` CPU, tighter `t1` latency, zero multi-thread regression | **Medium** (localized to `SortExec` / `HashAggExec` / `CopIterator`) | Must preserve Go parity for memory tracking, spill-to-disk, cancellation, and panic recovery (`M-GO` exception needs explicit review/ruling). Does not affect `point_select` (Hop 1). |
| **C. Tokio `LocalSet`** | Hops 2, 3 | Similar CPU trade-off to A, worse ergonomics | **High** (pervasive `!Send` split) | Directly conflicts with `crates/runtime/src/pool.rs:10` (all code must stay `Send` so `Steal` and `NoSteal` share one codebase). Cannot host `tonic`/`tikv-client` connections cleanly without forking client-rust. Same head-of-line risk as A. **Not recommended.** |
| **D. `tokio::task::block_in_place`** | None of Hops 1–4 | Negative / regression | **Low** | Designed for synchronous blocking FFI/I/O, not async channel hops. Hands off the multi-thread worker core to another OS thread (increasing `futex_wake`), panics under `Topology::NoSteal` (`current_thread`), and bypasses `tidb_runtime::slice` preemption. **Not recommended.** |
| **E. Per-worker `tikv-client` / sharded RPC reactor** | Hop 1 (`4.36%` `point_select`, `3.32%` `read_only`) | ~2–4% CPU across both workloads | **Very high** (client-rust architecture change) | Multiplies TCP/HTTP2 connections (`N_workers × stores`), breaks cross-connection `BatchCommands` coalescing at `t8`/`t16`, hurts TiKV CPU (as documented in `m4a-profile.md`). **Not recommended.** |

## 4. Measured Experiment: `--runtime-topology no-steal` vs `steal`

Measured on `diana-on-leon-vm` (Linux ARM64, 10 vCPU, `main @ 32d648d3` with Thin LTO `#1165`,
`tiup playground v8.5.8`, `sbtest.sbtest1` `1×100k`, `--new-stack=fallback`, TLS on both,
`20 s`, `--skip_trx=on`):

| Workload | `steal` QPS (B/A) | `no-steal` QPS (B/A) | QPS Δ (`no-steal` vs `steal`) | `steal` `cpu_us/q` (B/A) | `no-steal` `cpu_us/q` (B/A) | CPU Δ |
|---|---:|---:|---:|---:|---:|---:|
| `oltp_point_select` `t1` | **5,396.63 (`1.05x`)** | 4,962.79 (`0.96x`) | **−8.0%** | **84.0 (`0.66x`)** | 85.4 (`0.66x`) | +1.7% |
| `oltp_point_select` `t8` | **22,807.69 (`1.03x`)** | 19,556.32 (`0.89x`) | **−14.3%** | **112.0 (`0.93x`)** | 146.7 (`1.18x`) | **+31.0%** |
| `oltp_read_only` `t1` | **3,734.73 (`1.00x`)** | 3,254.57 (`0.87x`) | **−12.9%** | 157.6 (`0.75x`) | **151.4 (`0.72x`)** | **−3.9%** |
| `oltp_read_only` `t8` | **15,543.39 (`1.05x`)** | 13,702.22 (`0.92x`) | **−11.8%** | **178.8 (`0.84x`)** | 212.1 (`1.00x`) | **+18.6%** |

Why `no-steal` regresses across every workload:
1. **`oltp_read_only` `t1` CPU drops `−3.9%`** (`157.6 -> 151.4 µs/q`), confirming the predicted
   `~3–5%` savings from removing intra-`ExecPool` wakeups, **yet QPS drops `−12.9%`** because
   multi-region `CopIterator` and `SortExec` tasks serialize on one thread instead of running
   concurrently across cores.
2. **Worker-0 RPC I/O bottleneck**: `crates/poc/server/src/main.rs:705,805` opens `data_store`
   inside `runtime.block_on(...)`, which under `Topology::NoSteal` runs on worker 0's single
   `current_thread` runtime. All `tikv-client` `tonic`/`h2`/`BatchCommands`/`run_tso` background
   tasks are therefore pinned to worker 0. At `t1`, connections on other workers still hop to
   worker 0 on every RPC; at `t8`, all 8 connections contend on worker 0's single thread, spiking
   CPU by `+31.0%` (`point_select`) and `+18.6%` (`read_only`) and dropping QPS by `−14.3%` and
   `−11.8%`.

*Note on host selection*: `.251` (shared Apple Silicon macOS host running `Virtualization.framework`
VMs at `300%+` CPU and load average `~15.5`) showed severe run-to-run variance even on Go TiDB
itself (`oltp_read_only` `t8` swinging between `18,445` and `7,422 QPS`), so `.251` is unsuitable
for performance baselines and its noisy numbers are intentionally excluded.

## 5. Conclusion & Recommendation

1. **Keep `Topology::Steal` as the default.** `--runtime-topology no-steal` (Option A) degrades
   QPS by `−8.0%` to `−14.3%` across all tested `t1`/`t8` workloads and degrades `t8` CPU by
   `+18.6%` to `+31.0%`. Under `Topology::Steal` with Thin LTO (`#1165`), `tidb-rs` already leads
   Go TiDB v8.5.8 across every workload (`point_select` `1.05x`/`1.03x` QPS, `0.66x`/`0.93x` CPU;
   `read_only` `1.00x`/`1.05x` QPS, `0.75x`/`0.84x` CPU).
2. **Do not pursue `LocalSet` (C), `block_in_place` (D), or per-worker `tikv-client` (E)**: none
   pay back their architectural risk.
3. **If further `oltp_read_only` `t1` headroom is desired later, choose Option B**: add an inline
   small-input fast path in `SortExec` / `HashAggExec` while keeping `Topology::Steal` load
   balancing intact.
