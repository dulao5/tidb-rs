#!/usr/bin/env bash
# N6 operator-level benchmark P1 (specs/exceptions/N6-hashagg/spec.md §6.3): tidb-rs
# `hashagg_bench` (both kernels, one binary) and its Go v8.5.8 counterpart
# (tools/bench/hashagg/go/n6_hashagg_bench_test.go, same data shape) run alternately in
# separate processes on the same machine, ROUNDS rounds; the kernel order alternates between
# rounds. p1_summary.py turns the outputs into the report table (median over rounds of the
# per-process medians, 95% confidence interval, ratios).
#
#   [TIDB_SRC=<dir>] tools/bench/hashagg/p1.sh [-n rounds] [-r runs per process] [-o outdir]
#
# HASHAGG_BENCH_NDV / _KEYS / _CONC select cases for both sides (see hashagg_bench).
set -euo pipefail
rounds=10
runs=5
out=hashagg-p1
while getopts n:r:o: opt; do
  case $opt in
    n) rounds=$OPTARG ;;
    r) runs=$OPTARG ;;
    o) out=$OPTARG ;;
    *) echo "usage: [TIDB_SRC=<dir>] $0 [-n rounds] [-r runs] [-o outdir]" >&2; exit 2 ;;
  esac
done
root=$(cd "$(dirname "$0")/../../.." && pwd)
if [ -n "${TIDB_SRC:-}" ]; then
  TIDB_SRC=$(TIDB_REFERENCE_DIR=$TIDB_SRC "$root/scripts/tidb-reference.sh" --check)
else
  TIDB_SRC=$("$root/scripts/tidb-reference.sh")
fi
mkdir -p "$out"
out=$(cd "$out" && pwd)

# The Go file joins pkg/executor through an overlay: the reference tree is not modified.
printf '{"Replace":{"%s":"%s"}}\n' "$TIDB_SRC/pkg/executor/zz_n6_hashagg_bench_test.go" \
  "$root/tools/bench/hashagg/go/n6_hashagg_bench_test.go" >"$out/overlay.json"
(cd "$TIDB_SRC" && go test -c -overlay "$out/overlay.json" -o "$out/executor.test" ./pkg/executor)

rust_bin=$(cd "$root" && cargo test -p tidb-executor --release --lib --no-run --message-format=json |
  python3 -c 'import json,sys
for l in sys.stdin:
    m = json.loads(l)
    if m.get("reason") == "compiler-artifact" and m["target"]["name"] == "tidb_executor" and m.get("executable") and m["profile"]["test"]:
        print(m["executable"])')
[ -x "$rust_bin" ] || { echo "no tidb-executor test binary" >&2; exit 1; }

export HASHAGG_BENCH_RUNS=$runs
# The Go test binary runs in its package directory (it loads testdata/ at start).
go_bench() {
  (cd "$TIDB_SRC/pkg/executor" && N6_GO_BENCH=1 "$out/executor.test" -test.run '^TestN6HashAggBench$' -test.v 2>&1) |
    grep -o 'hashagg_bench key=.*' >>"$out/go.txt"
}
for i in $(seq 1 "$rounds"); do
  if [ $((i % 2)) = 1 ]; then kernels=faithful,flat; else kernels=flat,faithful; fi
  echo "round $i/$rounds (rust kernels $kernels)" >&2
  if [ $((i % 2)) = 1 ]; then
    HASHAGG_BENCH_KERNELS=$kernels "$rust_bin" aggregate::tests::hashagg_bench --exact --ignored --nocapture --test-threads=1 2>&1 |
      grep -o 'hashagg_bench key=.*' >>"$out/rust.txt"
    go_bench
  else
    go_bench
    HASHAGG_BENCH_KERNELS=$kernels "$rust_bin" aggregate::tests::hashagg_bench --exact --ignored --nocapture --test-threads=1 2>&1 |
      grep -o 'hashagg_bench key=.*' >>"$out/rust.txt"
  fi
done
{
  echo "machine: $(uname -m), $(nproc) CPUs, $(grep -m1 'model name' /proc/cpuinfo | cut -d: -f2- | xargs || true)"
  echo "tidb-rs: $(cd "$root" && git rev-parse --short=8 HEAD); Go: $(sed -n 's/^tag=//p' "$root/tidb-reference.lock")"
  echo "rounds: $rounds, runs per process: $runs"
  echo
  python3 "$root/tools/bench/hashagg/p1_summary.py" "$out/rust.txt" "$out/go.txt"
} >"$out/summary.md"
cat "$out/summary.md"
