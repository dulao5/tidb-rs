#!/usr/bin/env bash
# Real tidb-server SQL E2E Benchmark Driver for #560:
# Runs SQL workloads through unmodified Go TiDB v8.5.8 and tidb-rs using a native Go
# `database/sql` load client (`load-client`) and persistent metadata reload daemon
# (`reload-daemon`) pinned to disjoint CPU sets (`taskset -c`), against a shared 1-PD + 1-TiKV
# cluster loaded with N (default 700,000) tables.
#
# Default regimes (target tidb-server restarted cleanly between regimes by default):
#   1. baseline_do1          (trivial `DO 1`: client + protocol latency floor)
#   2. cold_uniform          (point selects spread uniformly across all N seeded tables; exercises SIEVE misses + eviction)
#   3. cold_zipf             (Zipf s=1.05 point selects across all N seeded tables; hot/cold eviction mix)
#   4. steady_point          (hot-table point select WHERE id = ?)
#   5. steady_range          (hot-table PK range scan WHERE id BETWEEN ? AND ? ORDER BY id)
#   6. concurrent_ddl        (50/50 point + range concurrent with real SQL DDLs)
#   7. concurrent_reload_ddl (50/50 point + range concurrent with synchronized full InfoSchema reloads + DDLs)
#
# Usage:
#   [TIDB_SRC=<dir>] tools/bench/infoschema-700k/e2e_run.sh [options]
set -euo pipefail

tables=700000
dbs=100
cache_mb=512
rust_cache_mb=""
hot_tables=16
rows_per_table=2000
range_width=50
readers=8
warmup_s=3
duration_s=60
two_phase_cold=0
cold_phase_s=0
steady_duration_s=60
steady_window_s=10
steady_stable_windows=3
steady_delta_pp=1.0
steady_min_lookups=5000
steady_max_wait_s=180
ddl_interval_ms=500
reload_interval_s=15
cold_warmup_tables=0
zipf_s=1.05
regimes="baseline_do1,cold_uniform,cold_zipf,steady_point,steady_range,concurrent_ddl,concurrent_reload_ddl"
restart_between_regimes=1
order="go,rust,rust,go"
target_cpus=""
other_cpus=""
base_port=36000
reuse_data_dir=""
keep_cluster=0
pd_bin=""
tikv_bin=""
go_tidb_bin=""
rust_bin=""
out="/tmp/infoschema-700k-e2e"

while [ $# -gt 0 ]; do
  case "$1" in
    --smoke)
      tables=16000; dbs=16; cache_mb=64; hot_tables=4; rows_per_table=500; range_width=25
      readers=4; warmup_s=1; duration_s=6; ddl_interval_ms=300; reload_interval_s=2
      order="go,rust"
      shift ;;
    --tables) tables="$2"; shift 2 ;;
    --dbs) dbs="$2"; shift 2 ;;
    --cache-mb) cache_mb="$2"; shift 2 ;;
    --rust-cache-mb) rust_cache_mb="$2"; shift 2 ;;
    --hot-tables) hot_tables="$2"; shift 2 ;;
    --rows-per-table) rows_per_table="$2"; shift 2 ;;
    --range-width) range_width="$2"; shift 2 ;;
    --readers) readers="$2"; shift 2 ;;
    --warmup-s) warmup_s="$2"; shift 2 ;;
    --duration-s) duration_s="$2"; shift 2 ;;
    --two-phase-cold) two_phase_cold=1; shift ;;
    --cold-phase-s) cold_phase_s="$2"; shift 2 ;;
    --steady-duration-s) steady_duration_s="$2"; shift 2 ;;
    --steady-window-s) steady_window_s="$2"; shift 2 ;;
    --steady-stable-windows) steady_stable_windows="$2"; shift 2 ;;
    --steady-delta-pp) steady_delta_pp="$2"; shift 2 ;;
    --steady-min-lookups) steady_min_lookups="$2"; shift 2 ;;
    --steady-max-wait-s) steady_max_wait_s="$2"; shift 2 ;;
    --ddl-interval-ms) ddl_interval_ms="$2"; shift 2 ;;
    --reload-interval-s) reload_interval_s="$2"; shift 2 ;;
    --cold-warmup-tables) cold_warmup_tables="$2"; shift 2 ;;
    --zipf-s) zipf_s="$2"; shift 2 ;;
    --regimes) regimes="$2"; shift 2 ;;
    --restart-between-regimes) restart_between_regimes=1; shift ;;
    --no-restart-between-regimes) restart_between_regimes=0; shift ;;
    --target-cpus) target_cpus="$2"; shift 2 ;;
    --other-cpus) other_cpus="$2"; shift 2 ;;
    --order) order="$2"; shift 2 ;;
    --rust-only) order="rust"; shift ;;
    --go-only) order="go"; shift ;;
    --base-port) base_port="$2"; shift 2 ;;
    --reuse-data-dir) reuse_data_dir="$2"; shift 2 ;;
    --keep-cluster) keep_cluster=1; shift ;;
    --pd-bin) pd_bin="$2"; shift 2 ;;
    --tikv-bin) tikv_bin="$2"; shift 2 ;;
    --go-tidb-bin) go_tidb_bin="$2"; shift 2 ;;
    --rust-bin) rust_bin="$2"; shift 2 ;;
    -o) out="$2"; shift 2 ;;
    *) echo "unknown option: $1" >&2; exit 2 ;;
  esac
done

here=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$here/../../.." && pwd)
mkdir -p "$out"
out=$(cd "$out" && pwd)

# Compute disjoint CPU pinning sets when not explicitly supplied.
ncpu=$(nproc)
if [ -z "$target_cpus" ] && [ -z "$other_cpus" ]; then
  if [ "$ncpu" -ge 4 ]; then
    t_cnt=$((ncpu / 2))
    if [ "$ncpu" -le 10 ] && [ "$t_cnt" -gt 4 ]; then
      t_cnt=4
    fi
    target_cpus="0-$((t_cnt - 1))"
    other_cpus="${t_cnt}-$((ncpu - 1))"
  elif [ "$ncpu" -ge 2 ]; then
    target_cpus="0"
    other_cpus="1-$((ncpu - 1))"
  else
    target_cpus="0"
    other_cpus="0"
  fi
fi

if { [ -n "$target_cpus" ] || [ -n "$other_cpus" ]; } && ! command -v taskset >/dev/null 2>&1; then
  echo "ERROR: CPU pinning requested (target_cpus='$target_cpus', other_cpus='$other_cpus'), but 'taskset' is not installed" >&2
  exit 1
fi

run_pinned() {
  local cpus="$1"
  shift
  if [ -n "$cpus" ]; then
    taskset -c "$cpus" "$@"
  else
    "$@"
  fi
}

# Background-spawn without a wrapper subshell so $! is the actual child binary PID
# (taskset calls execvp, replacing itself with the target process).
spawn_pinned() {
  local out_var="$1"
  local cpus="$2"
  shift 2
  if [ -n "$cpus" ]; then
    taskset -c "$cpus" "$@" >/dev/null 2>&1 &
  else
    "$@" >/dev/null 2>&1 &
  fi
  printf -v "$out_var" '%s' "$!"
}

# Locate v8.5.8 binaries (tiup layout or PATH).
find_bin() {
  local given="$1" name="$2" tiup_comp="$3"
  if [ -n "$given" ]; then
    echo "$given"; return
  fi
  local tiup_path="$HOME/.tiup/components/$tiup_comp/v8.5.8/$name"
  if [ -x "$tiup_path" ]; then
    echo "$tiup_path"; return
  fi
  if command -v "$name" >/dev/null 2>&1; then
    command -v "$name"; return
  fi
  echo "ERROR: cannot locate $name (checked $tiup_path and PATH); pass --${tiup_comp}-bin" >&2
  exit 1
}

pd_bin=$(find_bin "$pd_bin" pd-server pd)
tikv_bin=$(find_bin "$tikv_bin" tikv-server tikv)
go_tidb_bin=$(find_bin "$go_tidb_bin" tidb-server tidb)

GO_BIN="${GO_BIN:-$(command -v go || echo "$HOME/.local/go/bin/go")}"
if [ -n "${TIDB_SRC:-}" ]; then
  TIDB_SRC=$(TIDB_REFERENCE_DIR="$TIDB_SRC" "$root/scripts/tidb-reference.sh" --check)
else
  TIDB_SRC=$("$root/scripts/tidb-reference.sh")
fi

# 1. Build Go meta + load-client helper via go test -c -overlay (never modifies TIDB_SRC).
meta_helper="$out/e2e_meta_helper.test"
printf '{"Replace":{"%s":"%s"}}\n' \
  "$TIDB_SRC/pkg/store/driver/zz_e2e_meta_helper_test.go" \
  "$here/go/e2e_meta_helper_test.go" >"$out/meta_helper_overlay.json"
echo "[E2E] Building Go meta + load-client helper against $TIDB_SRC..." >&2
(cd "$TIDB_SRC" && "$GO_BIN" test -c -overlay "$out/meta_helper_overlay.json" -o "$meta_helper" ./pkg/store/driver)

# 2. Build tidb-rs release binary if needed.
need_rust=0
IFS=',' read -ra order_arr <<< "$order"
for eng in "${order_arr[@]}"; do
  [ "$eng" = "rust" ] && need_rust=1
done
if [ "$need_rust" = 1 ] && [ -z "$rust_bin" ]; then
  echo "[E2E] Building tidb-rs (tidb-server-bin --release)..." >&2
  rust_bin=$(cd "$root" && cargo build --release --locked -p tidb-server-bin --bin tidb-server --message-format=json |
    python3 -c 'import json,sys
for l in sys.stdin:
    m = json.loads(l)
    if m.get("reason") == "compiler-artifact" and m["target"]["name"] == "tidb-server" and m.get("executable"):
        print(m["executable"])')
  [ -x "$rust_bin" ] || { echo "failed to locate tidb-rs binary" >&2; exit 1; }
fi

# Port layout
pd_port=$((base_port + 0))
pd_peer=$((base_port + 1))
tikv_port=$((base_port + 10))
tikv_status=$((base_port + 11))
ddl_port=$((base_port + 20))
ddl_status=$((base_port + 21))
target_port=$((base_port + 30))
target_status=$((base_port + 31))

data_dir="${reuse_data_dir:-$out/cluster-data}"
mkdir -p "$data_dir/pd" "$data_dir/tikv" "$out/logs"

pd_pid=""
tikv_pid=""
ddl_pid=""
target_pid=""

stop_pid() {
  local pid="$1" name="$2"
  if [ -n "$pid" ] && kill -0 "$pid" 2>/dev/null; then
    kill -TERM "$pid" 2>/dev/null || true
    for _ in $(seq 1 60); do
      kill -0 "$pid" 2>/dev/null || break
      sleep 0.25
    done
    if kill -0 "$pid" 2>/dev/null; then
      echo "[E2E] Force-killing $name (pid=$pid)" >&2
      kill -KILL "$pid" 2>/dev/null || true
    fi
    wait "$pid" 2>/dev/null || true
  fi
}

cleanup() {
  stop_pid "$target_pid" "target-tidb"
  target_pid=""
  if [ "$keep_cluster" = 0 ]; then
    stop_pid "$ddl_pid" "ddl-helper-tidb"
    stop_pid "$tikv_pid" "tikv-server"
    stop_pid "$pd_pid" "pd-server"
    if [ -z "$reuse_data_dir" ]; then
      rm -rf "$out/cluster-data"
    fi
  else
    echo "[E2E] --keep-cluster set: PD($pd_pid) TiKV($tikv_pid) DDL-TiDB($ddl_pid) left running in $data_dir" >&2
  fi
}
trap cleanup EXIT

wait_tcp() {
  local port="$1" label="$2" max_s="${3:-120}"
  for _ in $(seq 1 "$((max_s * 4))"); do
    if python3 -c "import socket; s=socket.create_connection(('127.0.0.1',$port),1); s.close()" 2>/dev/null; then
      return 0
    fi
    sleep 0.25
  done
  echo "ERROR: timed out waiting for $label on 127.0.0.1:$port" >&2
  return 1
}

wait_sql() {
  local port="$1" label="$2" max_s="${3:-300}" watch_pid="${4:-}"
  for _ in $(seq 1 "$((max_s * 2))"); do
    if [ -n "$watch_pid" ] && ! kill -0 "$watch_pid" 2>/dev/null; then
      echo "ERROR: $label (pid=$watch_pid) exited before SQL became ready on 127.0.0.1:$port" >&2
      return 1
    fi
    if python3 -c "import pymysql; c=pymysql.connect(host='127.0.0.1',port=$port,user='root',connect_timeout=2,read_timeout=5); cur=c.cursor(); cur.execute('SELECT 1'); cur.fetchone(); c.close()" 2>/dev/null; then
      return 0
    fi
    sleep 0.5
  done
  echo "ERROR: timed out waiting for SQL readiness on $label (127.0.0.1:$port)" >&2
  return 1
}

last_startup_ready_ms=""
start_target() {
  local eng="$1" log_file="$2" slow_file="$3"
  local t_start_ms t_end_ms
  t_start_ms=$(python3 -c 'import time; print(time.monotonic_ns() // 1_000_000)')
  : >"$log_file"
  if [ "$eng" = "go" ]; then
    spawn_pinned target_pid "$target_cpus" "$go_tidb_bin" \
      --store=tikv \
      --path="127.0.0.1:$pd_port" \
      -P "$target_port" \
      --status="$target_status" \
      --lease=45s \
      --config="$out/go_tidb.toml" \
      --log-file="$log_file"
  elif [ "$eng" = "rust" ]; then
    spawn_pinned target_pid "$target_cpus" "$rust_bin" \
      --pd="127.0.0.1:$pd_port" \
      --port="$target_port" \
      --status-port="$target_status" \
      --schema-sync=true \
      --new-stack=strict \
      --lease=45s \
      -L info \
      --log-file="$log_file" \
      --log-slow-query="$slow_file"
  else
    echo "ERROR: unknown engine '$eng' in --order (expected go|rust)" >&2
    exit 2
  fi
  wait_sql "$target_port" "target-$eng" 300 "$target_pid"
  for _ in $(seq 1 600); do
    if ! kill -0 "$target_pid" 2>/dev/null; then
      echo "ERROR: target-$eng (pid=$target_pid) exited before logging full load InfoSchema success" >&2
      tail -n 30 "$log_file" >&2 || true
      return 1
    fi
    if grep -q "full load InfoSchema success" "$log_file" 2>/dev/null; then
      break
    fi
    sleep 0.5
  done
  t_end_ms=$(python3 -c 'import time; print(time.monotonic_ns() // 1_000_000)')
  last_startup_ready_ms=$((t_end_ms - t_start_ms))
}

# 3. Start isolated 1-PD + 1-TiKV + Go DDL helper TiDB pinned to non-target CPUs.
echo "[E2E] CPU pinning: target=[$target_cpus], other(PD/TiKV/DDL/client/reload)=[$other_cpus] (host $ncpu CPUs)" >&2
echo "[E2E] Starting PD (:$pd_port), TiKV (:$tikv_port), Go DDL helper (:$ddl_port)..." >&2
spawn_pinned pd_pid "$other_cpus" "$pd_bin" \
  --name=pd0 \
  --data-dir="$data_dir/pd" \
  --client-urls="http://127.0.0.1:$pd_port" \
  --peer-urls="http://127.0.0.1:$pd_peer" \
  --initial-cluster="pd0=http://127.0.0.1:$pd_peer" \
  --log-file="$out/logs/pd.log"
wait_tcp "$pd_port" "pd-server" 60

cat >"$out/tikv.toml" <<'EOF'
[rocksdb]
max-open-files = 4096
[raftdb]
max-open-files = 4096
EOF

spawn_pinned tikv_pid "$other_cpus" "$tikv_bin" \
  --addr="127.0.0.1:$tikv_port" \
  --status-addr="127.0.0.1:$tikv_status" \
  --pd="127.0.0.1:$pd_port" \
  --data-dir="$data_dir/tikv" \
  --config="$out/tikv.toml" \
  --log-file="$out/logs/tikv.log"
wait_tcp "$tikv_port" "tikv-server" 90

cat >"$out/go_tidb.toml" <<EOF
lease = "45s"
[log]
level = "info"
slow-threshold = 10000
slow-query-file = "$out/logs/go_slow.log"
EOF

spawn_pinned ddl_pid "$other_cpus" "$go_tidb_bin" \
  --store=tikv \
  --path="127.0.0.1:$pd_port" \
  -P "$ddl_port" \
  --status="$ddl_status" \
  --lease=45s \
  --config="$out/go_tidb.toml" \
  --log-file="$out/logs/ddl_helper.log"
wait_sql "$ddl_port" "go-ddl-helper" 120 "$ddl_pid"

# 4. Setup template tables + populated SQL query tables + scratch DDL DB.
echo "[E2E] Setting up template & SQL query tables (hot_tables=$hot_tables rows=$rows_per_table cache_mb=$cache_mb)..." >&2
python3 "$here/e2e_driver.py" setup-data \
  --port "$ddl_port" \
  --hot-tables "$hot_tables" \
  --rows-per-table "$rows_per_table" \
  --cache-mb "$cache_mb"

# 5. Fast-seed N metadata tables into TiKV via official Go v8.5.8 meta mutator.
echo "[E2E] Seeding $tables tables across $dbs DBs into TiKV..." >&2
IS_E2E_CMD=seed \
IS_E2E_PD="127.0.0.1:$pd_port" \
IS_E2E_TABLES="$tables" \
IS_E2E_DBS="$dbs" \
  run_pinned "$other_cpus" "$meta_helper" -test.run '^TestInfoSchema700kE2EMetaHelper$' -test.v -test.timeout 30m | tee "$out/logs/seed.log"

echo "[E2E] Waiting for DDL helper to observe seeded schema..." >&2
python3 - "$ddl_port" "$dbs" <<'PY'
import sys, time, pymysql
port, dbs = int(sys.argv[1]), int(sys.argv[2])
for _ in range(300):
    try:
        c = pymysql.connect(host="127.0.0.1", port=port, user="root", connect_timeout=5, read_timeout=30)
        cur = c.cursor()
        cur.execute("SHOW DATABASES LIKE 'e2e_db_%'")
        n = len(cur.fetchall())
        c.close()
        if n >= dbs:
            print(f"[E2E] DDL helper sees {n} seeded DBs", file=sys.stderr)
            sys.exit(0)
    except Exception:
        pass
    time.sleep(0.5)
print("ERROR: DDL helper did not observe seeded DBs in time", file=sys.stderr)
sys.exit(1)
PY

# 6. Execute benchmark rounds sequentially (only one target tidb-server alive at any time).
results_jsonl="$out/results.jsonl"
: >"$results_jsonl"

IFS=',' read -ra regime_arr <<< "$regimes"
round=0
for eng in "${order_arr[@]}"; do
  round=$((round + 1))
  eng_cache_mb="$cache_mb"
  if [ "$eng" = "rust" ] && [ -n "$rust_cache_mb" ]; then
    eng_cache_mb="$rust_cache_mb"
  fi
  if [ -n "$rust_cache_mb" ]; then
    python3 "$here/e2e_driver.py" set-cache-mb --port "$ddl_port" --cache-mb "$eng_cache_mb"
  fi
  echo "[E2E] === Round $round: engine=$eng (tables=$tables dbs=$dbs cache_mb=$eng_cache_mb readers=$readers duration=${duration_s}s two_phase_cold=$two_phase_cold restart_between=$restart_between_regimes) ===" >&2

  # Startup verification once per round.
  ver_log="$out/logs/target_r${round}_${eng}_verify.log"
  ver_slow="$out/logs/target_r${round}_${eng}_verify_slow.log"
  start_target "$eng" "$ver_log" "$ver_slow"
  python3 "$here/e2e_driver.py" verify \
    --engine "$eng" \
    --round "$round" \
    --port "$target_port" \
    --status-port "$target_status" \
    --pid "$target_pid" \
    --target-cpus "$target_cpus" \
    --other-cpus "$other_cpus" \
    --log-file "$ver_log" \
    --startup-ready-ms "$last_startup_ready_ms" \
    --tables "$tables" \
    --dbs "$dbs" \
    --range-width "$range_width" \
    --out "$results_jsonl"

  if [ "$restart_between_regimes" = 1 ]; then
    stop_pid "$target_pid" "target-$eng"
    target_pid=""
    sleep 0.5
  fi

  cur_log="$ver_log"
  two_phase_args=()
  if [ "$two_phase_cold" = 1 ]; then
    two_phase_args=(
      --two-phase-cold
      --cold-phase-s "$cold_phase_s"
      --steady-duration-s "$steady_duration_s"
      --steady-window-s "$steady_window_s"
      --steady-stable-windows "$steady_stable_windows"
      --steady-delta-pp "$steady_delta_pp"
      --steady-min-lookups "$steady_min_lookups"
      --steady-max-wait-s "$steady_max_wait_s"
    )
  fi
  for rg in "${regime_arr[@]}"; do
    rg=$(echo "$rg" | xargs)
    [ -z "$rg" ] && continue
    restarted_flag=""
    if [ "$restart_between_regimes" = 1 ]; then
      cur_log="$out/logs/target_r${round}_${eng}_${rg}.log"
      cur_slow="$out/logs/target_r${round}_${eng}_${rg}_slow.log"
      start_target "$eng" "$cur_log" "$cur_slow"
      restarted_flag="--restarted-before-regime"
    fi

    python3 "$here/e2e_driver.py" run-regime \
      --engine "$eng" \
      --round "$round" \
      --regime "$rg" \
      --port "$target_port" \
      --status-port "$target_status" \
      --ddl-port "$ddl_port" \
      --pd "127.0.0.1:$pd_port" \
      --meta-helper "$meta_helper" \
      --pid "$target_pid" \
      --tikv-pid "$tikv_pid" \
      --pd-pid "$pd_pid" \
      --ddl-pid "$ddl_pid" \
      --target-cpus "$target_cpus" \
      --other-cpus "$other_cpus" \
      --log-file "$cur_log" \
      --tables "$tables" \
      --dbs "$dbs" \
      --cache-mb "$eng_cache_mb" \
      --hot-tables "$hot_tables" \
      --rows-per-table "$rows_per_table" \
      --range-width "$range_width" \
      --readers "$readers" \
      --warmup-s "$warmup_s" \
      --duration-s "$duration_s" \
      --ddl-interval-ms "$ddl_interval_ms" \
      --reload-interval-s "$reload_interval_s" \
      --cold-warmup-tables "$cold_warmup_tables" \
      --zipf-s "$zipf_s" \
      --swap-host-threshold-pages "${SWAP_HOST_THRESHOLD_PAGES:-256}" \
      "${two_phase_args[@]}" \
      $restarted_flag \
      --out "$results_jsonl"

    if [ "$restart_between_regimes" = 1 ]; then
      stop_pid "$target_pid" "target-$eng"
      target_pid=""
      sleep 0.5
    fi
  done

  if [ -n "$target_pid" ]; then
    stop_pid "$target_pid" "target-$eng"
    target_pid=""
    sleep 0.5
  fi
done

# 7. Emit side-by-side Markdown summary report.
{
  echo "# InfoSchema 700k Real tidb-server SQL E2E Benchmark Summary"
  echo
  echo "- Host: \`$(hostname)\` (\`$(uname -m)\`, $ncpu CPUs)"
  echo "- CPU pinning: target \`tidb-server\` = \`$target_cpus\`, other (PD/TiKV/DDL-helper/reload-daemon/load-client) = \`$other_cpus\`"
  echo "- tidb-rs: \`$(cd "$root" && git rev-parse --short=8 HEAD)\`"
  echo "- Go reference: \`$(sed -n 's/^tag=//p' "$root/tidb-reference.lock")\` (\`$(sed -n 's/^commit=//p' "$root/tidb-reference.lock" | cut -c1-12)\`)"
  two_phase_cfg=""
  if [ "$two_phase_cold" = 1 ]; then
    two_phase_cfg=", \`cold_phase_s=$cold_phase_s\`, \`steady_duration_s=$steady_duration_s\`, \`steady_max_wait_s=$steady_max_wait_s\`"
  fi
  echo "- Config: \`tables=$tables\`, \`dbs=$dbs\`, \`cache_mb=$cache_mb\`${rust_cache_mb:+, \`rust_cache_mb=$rust_cache_mb\`}, \`hot_tables=$hot_tables\`, \`rows_per_table=$rows_per_table\`, \`range_width=$range_width\`, \`readers=$readers\`, \`warmup_s=$warmup_s\`, \`duration_s=$duration_s\`, \`two_phase_cold=$two_phase_cold\`${two_phase_cfg}, \`ddl_interval_ms=$ddl_interval_ms\`, \`reload_interval_s=$reload_interval_s\`, \`cold_warmup_tables=$cold_warmup_tables\`, \`restart_between_regimes=$restart_between_regimes\`, \`order=$order\`"
  echo
  python3 "$here/e2e_summarize.py" \
    --swap-host-threshold-pages "${SWAP_HOST_THRESHOLD_PAGES:-256}" \
    "$results_jsonl"
} >"$out/summary.md"

cat "$out/summary.md"
