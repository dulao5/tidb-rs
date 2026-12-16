# Tokio Cross-Thread Wakeup Analysis (`fallback` `t1`)

Date: 2026-12-16. Analysis based on the ARM64 FP CPU profiles captured in
[`fallback-t1-baseline.md`](fallback-t1-baseline.md) (`oltp_point_select` `t1`: `8,621` samples,
`93.1 µs/q`; `oltp_read_only` `t1`: `10,981` samples, `169.4 µs/q`). Analysis only — no runtime
changes are proposed in this PR.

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
| **Hop 3: `ExecPool::spawn` + channels in `SortExec` / `HashAggExec`** | `crates/executor/src/sortexec/sort.rs:611,633,653,1134`, `parallel_sort_worker.rs:399,471`, `agg_hash_executor.rs:144,1103-1177` | 0.00% (`0`) | 1.13% (`124`: `57` `send_or_finish` + `27` `recv_chunk` + `17` `Rx::RowWithError` + `14` `Spawner::spawn` + `9` `HashAggExec` channel) | Even for 100-row range queries (`ORDER BY c`, `DISTINCT c`), `SortExec` spawns `N` sort workers + `ChunkFetcher` + `ResultGenerator`, and `HashAggExec` spawns fetcher + partial/final workers + waiters. |
| **Hop 4: Multi-thread work-stealing cascade + I/O driver unpark** | `tokio::runtime::scheduler::multi_thread` (`transition_worker_from_searching`, `io::driver::Handle::unpark`) | 0.17% (`15`) | 2.62% (`288`: `190` `transition_worker_from_searching` + `91` `IoHandle::unpark` + `6` `park_internal` + `1` `start_poll`) | Spawning 2–7 concurrent tasks per range query wakes sleeping workers, triggering searching-worker handoffs (`futex_wake`) and waking the parked epoll driver (`eventfd_write`). |
| **Total inclusive Tokio unparks** | — | **4.54%** (`391`) | **8.33%** (`915`) | — |
| **MySQL TLS write-back** *(not in Tokio total above)* | `crates/server/src/conn.rs`, `tokio_rustls` | *(3.80% loopback peer)* | *(1.99% loopback peer)* | Writes occur inline on the connection task; kernel wakeup samples here wake `sysbench`, not another `tidb-server` thread. |

Note: the gap between `point_select` (`4.54%`) and `read_only` (`8.33%`) is **`+3.79%` (`~6.4 µs/q`)**,
driven almost entirely by Hops 2–4 (`CopIterator` + `SortExec` + `HashAggExec` `ExecPool` spawns
and the resulting multi-thread wakeup cascade).

## 3. Candidate Options & Risk Matrix

| Option | Target hops | Expected `read_only` `t1` gain | Complexity | Key risks |
|---|---|---|---|---|
| **A. Benchmark existing `--runtime-topology no-steal` (`Topology::NoSteal`)** (`crates/runtime/src/pool.rs:42`, already wired in `crates/poc/server/src/main.rs:648`) | Hops 2, 3, 4 (all intra-`ExecPool` spawns stay on the connection's OS thread) | ~3–5% CPU, lower `t1` hop latency *(unmeasured; zero code required to test)* | **Zero** (already implemented) | **Head-of-line blocking**: one CPU-heavy query pins sibling connections on the same `current_thread` runtime (mitigated partially by `tidb_runtime::slice`, not eliminated). Also, shared `tikv-client` `h2`/`BatchCommands` tasks still live on the startup runtime thread, so Hop 1 remains. |
| **B. Inline / single-task fast path for small operators** (`SortExec` sequential path for small inputs / `tidb_executor_concurrency = 1`, `HashAggExec` inline path, `LiteCopIteratorWorker` check) | Hops 2, 3, and most of Hop 4 (~3.8% CPU in `read_only`) | ~3–4% `read_only` CPU, tighter `t1` latency, zero multi-thread regression | **Medium** (localized to `SortExec` / `HashAggExec` / `CopIterator`) | Must preserve Go parity for memory tracking, spill-to-disk, cancellation, and panic recovery (`M-GO` exception needs explicit review/ruling). Does not affect `point_select` (Hop 1). |
| **C. Tokio `LocalSet`** | Hops 2, 3 | Same as A (~3–5%), worse ergonomics | **High** (pervasive `!Send` split) | Directly conflicts with `crates/runtime/src/pool.rs:10` (all code must stay `Send` so `Steal` and `NoSteal` share one codebase). Cannot host `tonic`/`tikv-client` connections cleanly without forking client-rust. Same head-of-line risk as A. **Not recommended.** |
| **D. `tokio::task::block_in_place`** | None of Hops 1–4 | Negative / regression | **Low** | Designed for synchronous blocking FFI/I/O, not async channel hops. Hands off the multi-thread worker core to another OS thread (increasing `futex_wake`), panics under `Topology::NoSteal` (`current_thread`), and bypasses `tidb_runtime::slice` preemption. **Not recommended.** |
| **E. Per-worker `tikv-client` / sharded RPC reactor** | Hop 1 (`4.36%` `point_select`, `3.33%` `read_only`) | ~2–4% CPU across both workloads | **Very high** (client-rust architecture change) | Multiplies TCP/HTTP2 connections (`N_workers × stores`), breaks cross-connection `BatchCommands` coalescing at `t8`/`t16`, hurts TiKV CPU (as documented in `m4a-profile.md`). **Not recommended.** |

## 4. Recommendation

1. **Do not pursue `LocalSet` (C), `block_in_place` (D), or per-worker `tikv-client` (E)**: none
   pay back their architectural risk, and `tidb-rs` already leads Go in CPU (`0.65x` / `0.73x`
   under Thin LTO) and QPS (`1.05x` / `1.02x` `t1`).
2. **Low-cost experiment first (Option A)**: benchmark the existing `--runtime-topology no-steal`
   flag at `t1`/`t8`/`t16` (plus a mixed workload with 1 heavy query + 7 OLTP threads) to measure
   the real ceiling of removing intra-`ExecPool` wakeups before changing any executor code.
3. **If further `oltp_read_only` `t1` headroom is desired after Option A, choose Option B**:
   add an inline small-input fast path in `SortExec` / `HashAggExec` (keeping `Topology::Steal`
   load balancing intact with zero head-of-line risk).
