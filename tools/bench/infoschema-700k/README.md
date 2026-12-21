# InfoSchema v2 700k-Table Benchmark Harness (S1)

Reproducible side-by-side benchmark comparing Go TiDB `v8.5.8` and `tidb-rs` InfoSchema v2 at 100k / 300k / 700k tables (`specs/D06.3-infoschema/part2-560-spec.md` §4).

## Architecture

- **Rust binary**: `crates/infoschema/examples/infoschema_700k_bench.rs` (built with `--release`, global allocator `tikv_jemallocator::Jemalloc`, reporting `/proc/self/status` `VmRSS`/`VmHWM`, `tikv-jemalloc-ctl` `allocated`/`active`/`resident`, and `/proc/self/stat` CPU ms).
- **Go counterpart**: `tools/bench/infoschema-700k/go/infoschema_700k_bench_test.go`, compiled into `pkg/infoschema` of the pinned Go TiDB `v8.5.8` reference tree via `go test -c -overlay` (never modifies the reference tree), reporting `/proc/self/status` `VmRSS`/`VmHWM`, `runtime.MemStats` (`HeapAlloc`, `HeapInuse`, `HeapSys`, `NumGC`, `PauseTotalNs`, `PauseP99Ns`, `PauseMaxNs`), and `syscall.Getrusage` CPU ms.
- **Identical zero-RAM-overhead synthetic store**: Both engines read from an in-memory template-backed `kv.Storage` / `kv.Snapshot` (100 DBs, 10 columns + 2 indexes per table, 10% mixed-case `o != l` names, 1% must-load partitioned tables) so measured RSS / heap reflects pure InfoSchema + meta decode overhead rather than synthetic KV map storage.

## Quick Start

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

## Measurement Environment Policy (§4.4)

- Development VMs (such as `diana-on-leon-vm`) are suitable for functional verification, RSS / allocator memory comparisons, and microbenchmark trend checks.
- Final `#560` p99 / max-stall acceptance comparisons must be run on a quiet dedicated bare-metal or cloud instance (never on a multi-VM host).
