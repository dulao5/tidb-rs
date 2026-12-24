#!/usr/bin/env bash
# S1 Benchmark Driver (specs/D06.3-infoschema/part2-560-spec.md §4):
# Builds and runs the Go v8.5.8 (via `go test -c -overlay`, never modifying the reference tree)
# and `tidb-rs` InfoSchema v2 benchmark binaries on identical synthetic datasets and emits a
# side-by-side Markdown report via summarize.py.
#
# Usage:
#   [TIDB_SRC=<dir>] tools/bench/infoschema-700k/run.sh [options]
#
# Options:
#   --smoke                 Fast 1,000-table smoke test across all phases
#   --scales LIST           Comma-separated table counts (default: 100000,300000,700000)
#   --dbs N                 Number of databases (default: 100)
#   --cache-mb N            Schema cache size in MiB (default: 512; 0 = unbounded/v1)
#   --mode MODE             all|memory|load|scan3way|ddl|concurrent|cliff|evict-churn|ddl-mem-curve (default: all)
#   --readers LIST          Comma-separated reader counts (default: 1,4,8)
#   --duration-ms N         Concurrent regime duration in ms (default: 1500)
#   --ddl-ops N             Number of ApplyDiff ops (default: 200)
#   --warmup-tables N       Warmed tables for --mode cliff (default: 0 = all)
#   --gctrace               Enable GODEBUG=gctrace=1 on Go runs (captured in go_gctrace.log)
#   --rust-only             Run only Rust binary
#   --go-only               Run only Go binary
#   -o DIR                  Output directory (default: /tmp/infoschema-700k-bench)
set -euo pipefail

scales="100000,300000,700000"
dbs=100
cache_mb=512
mode="all"
readers="1,4,8"
duration_ms=1500
ddl_ops=200
warmup_tables=0
gctrace=0
run_rust=1
run_go=1
out="/tmp/infoschema-700k-bench"

while [ $# -gt 0 ]; do
  case "$1" in
    --smoke)
      scales="1000"; dbs=10; duration_ms=300; ddl_ops=40; shift ;;
    --scales) scales="$2"; shift 2 ;;
    --dbs) dbs="$2"; shift 2 ;;
    --cache-mb) cache_mb="$2"; shift 2 ;;
    --mode) mode="$2"; shift 2 ;;
    --readers) readers="$2"; shift 2 ;;
    --duration-ms) duration_ms="$2"; shift 2 ;;
    --ddl-ops) ddl_ops="$2"; shift 2 ;;
    --warmup-tables) warmup_tables="$2"; shift 2 ;;
    --gctrace) gctrace=1; shift ;;
    --rust-only) run_go=0; shift ;;
    --go-only) run_rust=0; shift ;;
    -o) out="$2"; shift 2 ;;
    *) echo "unknown option: $1" >&2; exit 2 ;;
  esac
done

root=$(cd "$(dirname "$0")/../../.." && pwd)
mkdir -p "$out"
out=$(cd "$out" && pwd)

GO_BIN="${GO_BIN:-$(command -v go || echo /home/admin/.local/go/bin/go)}"
if [ "$run_go" = 1 ]; then
  if [ -n "${TIDB_SRC:-}" ]; then
    TIDB_SRC=$(TIDB_REFERENCE_DIR="$TIDB_SRC" "$root/scripts/tidb-reference.sh" --check)
  else
    TIDB_SRC=$("$root/scripts/tidb-reference.sh")
  fi
  printf '{"Replace":{"%s":"%s"}}\n' \
    "$TIDB_SRC/pkg/infoschema/zz_infoschema_700k_bench_test.go" \
    "$root/tools/bench/infoschema-700k/go/infoschema_700k_bench_test.go" >"$out/overlay.json"
  echo "[S1] Building Go v8.5.8 infoschema benchmark binary..." >&2
  (cd "$TIDB_SRC" && "$GO_BIN" test -c -overlay "$out/overlay.json" -o "$out/infoschema_go.test" ./pkg/infoschema)
fi

rust_bin=""
if [ "$run_rust" = 1 ]; then
  echo "[S1] Building tidb-rs infoschema_700k_bench (release)..." >&2
  rust_bin=$(cd "$root" && cargo build --release --locked -p tidb-infoschema --example infoschema_700k_bench --message-format=json |
    python3 -c 'import json,sys
for l in sys.stdin:
    m = json.loads(l)
    if m.get("reason") == "compiler-artifact" and m["target"]["name"] == "infoschema_700k_bench" and m.get("executable"):
        print(m["executable"])')
  [ -x "$rust_bin" ] || { echo "failed to locate infoschema_700k_bench binary" >&2; exit 1; }
fi

: >"$out/results.log"
if [ "$gctrace" = 1 ]; then
  : >"$out/go_gctrace.log"
fi
IFS=',' read -ra scale_arr <<< "$scales"
for n in "${scale_arr[@]}"; do
  if [ "$run_rust" = 1 ]; then
    echo "[S1] Running Rust tables=$n dbs=$dbs cache_mb=$cache_mb mode=$mode..." >&2
    "$rust_bin" \
      --tables "$n" --dbs "$dbs" --cache-mb "$cache_mb" --mode "$mode" \
      --readers "$readers" --duration-ms "$duration_ms" --ddl-ops "$ddl_ops" \
      --warmup-tables "$warmup_tables" | tee -a "$out/results.log"
  fi
  if [ "$run_go" = 1 ] && [ "$mode" != "scan3way" ]; then
    echo "[S1] Running Go v8.5.8 tables=$n dbs=$dbs cache_mb=$cache_mb mode=$mode..." >&2
    go_env=(
      "IS_BENCH_RUN=1"
      "IS_BENCH_TABLES=$n"
      "IS_BENCH_DBS=$dbs"
      "IS_BENCH_CACHE_MB=$cache_mb"
      "IS_BENCH_MODE=$mode"
      "IS_BENCH_READERS=$readers"
      "IS_BENCH_DURATION_MS=$duration_ms"
      "IS_BENCH_DDL_OPS=$ddl_ops"
      "IS_BENCH_WARMUP_TABLES=$warmup_tables"
    )
    if [ "$gctrace" = 1 ]; then
      go_env+=("GODEBUG=gctrace=1")
      (cd "$TIDB_SRC/pkg/infoschema" && env "${go_env[@]}" "$out/infoschema_go.test" -test.run '^TestInfoSchema700kBench$' -test.v -test.timeout 30m 2>>"$out/go_gctrace.log") | tee -a "$out/results.log"
    else
      (cd "$TIDB_SRC/pkg/infoschema" && env "${go_env[@]}" "$out/infoschema_go.test" -test.run '^TestInfoSchema700kBench$' -test.v -test.timeout 30m) | tee -a "$out/results.log"
    fi
  fi
done

{
  echo "# InfoSchema 700k S1 Benchmark Summary"
  echo
  echo "- Host: \`$(hostname)\` (\`$(uname -m)\`, $(nproc) CPUs)"
  echo "- tidb-rs: \`$(cd "$root" && git rev-parse --short=8 HEAD)\`"
  echo "- Go reference: \`$(sed -n 's/^tag=//p' "$root/tidb-reference.lock")\` (\`$(sed -n 's/^commit=//p' "$root/tidb-reference.lock" | cut -c1-12)\`)"
  echo "- Scales: \`$scales\`, DBs: \`$dbs\`, Cache MiB: \`$cache_mb\`, Mode: \`$mode\`"
  echo
  python3 "$root/tools/bench/infoschema-700k/summarize.py" "$out/results.log"
} >"$out/summary.md"

cat "$out/summary.md"
