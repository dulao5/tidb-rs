# InfoSchema v2 700k-Table Benchmark Harness (S1)

Reproducible side-by-side benchmark comparing Go TiDB `v8.5.8` and `tidb-rs` InfoSchema v2 at 100k / 300k / 700k tables (`specs/D06.3-infoschema/part2-560-spec.md` §4).

## Architecture

- **Rust binary**: `crates/infoschema/examples/infoschema_700k_bench.rs` (built with `--release`, global allocator `tikv_jemallocator::Jemalloc`, reporting `/proc/self/status` `VmRSS`/`VmHWM`, `tikv-jemalloc-ctl` `allocated`/`active`/`resident`, and `/proc/self/stat` CPU ms).
- **Go counterpart**: `tools/bench/infoschema-700k/go/infoschema_700k_bench_test.go`, compiled into `pkg/infoschema` of the pinned Go TiDB `v8.5.8` reference tree via `go test -c -overlay` (never modifies the reference tree), reporting `/proc/self/status` `VmRSS`/`VmHWM`, `runtime.MemStats` (`HeapAlloc`, `HeapInuse`, `HeapSys`, `NumGC`, `PauseTotalNs`, `PauseP99Ns`, `PauseMaxNs`), and `syscall.Getrusage` CPU ms.
- **Identical zero-RAM-overhead synthetic store**: Both engines read from an in-memory template-backed `kv.Storage` / `kv.Snapshot` (100 DBs, 10 columns + 2 indexes per table, 10% mixed-case `o != l` names, 1% must-load partitioned tables) so measured RSS / heap reflects pure InfoSchema + meta decode overhead rather than synthetic KV map storage.

## Quick Start (In-Process Microbenchmark)

```bash
# Fast 1,000-table smoke test (both Rust and Go v8.5.8):
TIDB_SRC=/home/admin/src/tidb-v8.5.8 tools/bench/infoschema-700k/run.sh --smoke -o /tmp/is-smoke

# Full 100k / 300k / 700k bounded (512 MiB) baseline:
TIDB_SRC=/home/admin/src/tidb-v8.5.8 tools/bench/infoschema-700k/run.sh \
  --scales 100000,300000,700000 --cache-mb 512 --gctrace -o /tmp/is-s1-bounded

# Unbounded / Go v1 vs Rust full-load memory step (100k -> 300k -> 700k):
TIDB_SRC=/home/admin/src/tidb-v8.5.8 tools/bench/infoschema-700k/run.sh \
  --scales 100000,300000 --cache-mb 0 --mode memory -o /tmp/is-s1-unbounded

# High-cache SIEVE 262k cliff probe (e.g. 300k tables warmed under 16 GiB cache):
TIDB_SRC=/home/admin/src/tidb-v8.5.8 tools/bench/infoschema-700k/run.sh \
  --scales 300000 --cache-mb 16384 --mode cliff --warmup-tables 300000 -o /tmp/is-s1-cliff
```

## Real `tidb-server` SQL E2E Harness (`e2e_run.sh`)

End-to-end SQL benchmark comparing unmodified Go TiDB `v8.5.8` and `tidb-rs` (`--new-stack=strict --schema-sync=true`) against a shared real 1-PD + 1-TiKV cluster loaded with `N` (default 700k) metadata tables plus populated hot SQL tables.

### Design & Controls

- **Native Go load client & persistent reload daemon**: SQL load generation (`load-client`) and full-reload triggering (`reload-daemon`) are compiled into a single Go binary (`go/e2e_meta_helper_test.go`) using `database/sql` + `go-sql-driver/mysql`, avoiding Python/pymysql client CPU overhead and per-reload process spawns.
- **CPU pinning, verified affinity & per-process CPU accounting**: The target `tidb-server` is pinned to a dedicated core set (`--target-cpus`, auto-split from `nproc`) via `taskset -c`, while PD, TiKV, the Go DDL helper, the persistent `reload-daemon`, and the Go `load-client` share the disjoint `--other-cpus` set. Pinning fails fast if `taskset` is unavailable or if any process's actual `/proc/<pid>/status` `Cpus_allowed_list` diverges from the configured core set. User+sys CPU time from `/proc/<pid>/stat` (and `syscall.Getrusage` for `load-client`) and verified `Cpus_allowed_list` are reported per process for every regime, together with `/proc/<pid>/cgroup` and `memory.max`.
- **Clean state between regimes & cache-limit validation**: By default (`--restart-between-regimes`), the target `tidb-server` is restarted before each regime so RSS and SIEVE cache contents do not carry over across regimes (override with `--no-restart-between-regimes`). Section 3 reports per-engine hit rate, start/end cache size, and limit; if Go and `tidb-rs` report different `tidb_domain_infoschema_v2_cache_limit` values (or diverge from `--cache-mb`), the entire comparison row is marked `INVALID`.
- **Synchronized full-reload parity**: In `concurrent_reload_ddl`, `reload_worker` triggers a `SchemaDiff{RegenerateSchemaMap: true}` + monotonic etcd CAS through the persistent `reload-daemon` and polls complete newline-delimited log lines until the target applies `neededSchemaVersion >= triggered_ver` before scheduling the next trigger, preventing slower reloads from coalescing multiple diffs. Section 5 cross-checks `Triggers` against both target log `full load InfoSchema success` count and `/metrics` `tidb_domain_load_schema_duration_seconds_count{action="load-all"}` deltas.
- **Closed-loop, server-avg & cold-start disclosure**: `load-client` runs fixed-concurrency closed-loop workers (`coordinated_omission_corrected = false`). Per-request percentiles are not corrected for coordinated omission; to expose full-cluster freezes, every regime records per-request start/end timestamps and reports the **global max no-completion stall window** across all workers plus a **100 ms throughput timeline** (`[-1s..+3s]`) around each reload trigger. Server-side latency leads with exact **Server Avg (ms)** (`tidb_server_handle_query_duration_seconds_sum / _count`) because the histogram's smallest bucket is `0.5 ms` (no resolution for sub-ms point queries), paired with `Server Max UB (ms)`. Cold regimes (`cold_uniform`, `cold_zipf`) start from cold by default (`--cold-warmup-tables 0`, configurable).

### Regimes

1. `baseline_do1` — trivial `DO 1` through the same Go client (client + protocol floor per engine).
2. `cold_uniform` — point selects (`SELECT id FROM e2e_db_XXX.tbl_YYYYYY WHERE id = 1`, asserting 0 rows) spread uniformly across all `N` seeded tables; when the seeded working set (`~N * 4.8 KiB` in Go v8.5.8) exceeds `tidb_schema_cache_size` (minimum `64 MiB` in TiDB), drives real SIEVE misses, TiKV meta loads, and evictions (reported from `/metrics` `tidb_domain_infoschema_v2_cache`, with automatic mismatch flagging if the engine's actual `cache_limit` diverges from `--cache-mb`).
3. `cold_zipf` — Zipf (`s=1.05`) hot/cold mix across all `N` seeded tables.
4. `steady_point` — hot-table point select (`WHERE id = ?`, asserting 1 row).
5. `steady_range` — hot-table primary-key range scan (`WHERE id BETWEEN ? AND ? ORDER BY id`, asserting `range_width` rows).
6. `concurrent_ddl` — 50/50 hot point + range concurrent with real SQL DDLs (`CREATE` / `ALTER` / `DROP TABLE`) via a separate Go DDL helper node.
7. `concurrent_reload_ddl` — 50/50 hot point + range concurrent with synchronized full InfoSchema reloads and real SQL DDLs.

### Commands

```bash
# Fast 16,000-table smoke test (cache_mb=64 = TiDB's minimum tidb_schema_cache_size;
# 16k tables ~77 MiB working set exceeds 64 MiB and proves real SIEVE misses + evictions):
TIDB_SRC=/home/admin/src/tidb-v8.5.8 tools/bench/infoschema-700k/e2e_run.sh --smoke -o /tmp/is-e2e-smoke

# Full 700k-table ABBA acceptance run on a quiet dedicated host:
TIDB_SRC=/home/admin/src/tidb-v8.5.8 tools/bench/infoschema-700k/e2e_run.sh \
  --tables 700000 --dbs 100 --cache-mb 512 --readers 8 --duration-s 60 \
  --reload-interval-s 15 --ddl-interval-ms 500 --order go,rust,rust,go \
  --reuse-data-dir /tmp/is-e2e-700k-data -o /tmp/is-e2e-700k

# One-command run on a brand-new 64 GiB Ubuntu 24.04 machine (run inside `tmux` so SSH
# disconnects do not abort the multi-hour run; disable swap first):
tmux new -s bench700k
sudo swapoff -a
# Installs apt/rustup/exact Go from go.mod/tiup, builds BOTH Go TiDB v8.5.8 and Rust tidb-rs
# from source, strictly verifies clean git tree (pass --allow-dirty to override), -V SHAs,
# and physical-core-disjoint CPU pinning, seeds 700k tables once into
# $HOME/infoschema-700k-run-<UTC>/cluster-data, runs main + cache256 + readers16 tiers,
# and writes a consolidated REPORT.md with a top-level Validity summary:
tools/bench/infoschema-700k/ubuntu_one_shot.sh

# Dry-run preflight + planned commands (or fast 16k smoke validation):
tools/bench/infoschema-700k/ubuntu_one_shot.sh --dry-run --smoke --allow-low-mem
tools/bench/infoschema-700k/ubuntu_one_shot.sh --smoke --allow-low-mem
```

## Measurement Environment Policy (§4.4)

- Development VMs (such as `diana-on-leon-vm`) are suitable for functional verification, RSS / allocator memory comparisons, and smoke tests.
- Final `#560` p99 / max-stall acceptance comparisons must be run on a quiet dedicated bare-metal or cloud instance (never on a multi-VM host), and outside any restricted memory cgroup (`memory.max = max` or `>= 32 GiB`).
