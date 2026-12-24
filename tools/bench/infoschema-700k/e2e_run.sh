#!/usr/bin/env bash
# Real tidb-server SQL E2E Benchmark Driver for #560:
# Runs point-select & range-scan SQL workloads through real Go TiDB v8.5.8 and tidb-rs
# against a shared 1-PD + 1-TiKV cluster loaded with N (default 700,000) tables, under:
#   1. steady_point          (point select WHERE id = ?)
#   2. steady_range          (PK range scan WHERE id BETWEEN ? AND ? ORDER BY id)
#   3. concurrent_ddl        (50/50 point + range with concurrent real SQL DDL)
#   4. concurrent_reload_ddl (50/50 point + range with concurrent full InfoSchema reloads + DDL)
#
# Usage:
#   [TIDB_SRC=<dir>] tools/bench/infoschema-700k/e2e_run.sh [options]
#
# Options:
#   --smoke                   Fast 1,000-table smoke test (both Go v8.5.8 and tidb-rs)
#   --tables N                Number of seeded metadata tables (default: 700000)
#   --dbs N                   Number of seeded databases (default: 100)
#   --cache-mb N              tidb_schema_cache_size in MiB (default: 512)
#   --hot-tables N            Populated SQL query tables in e2e_work (default: 16)
#   --rows-per-table N        Rows per SQL query table (default: 2000)
#   --range-width N           Rows per range-scan query (default: 50)
#   --readers N               Concurrent SQL client processes (default: 8)
#   --warmup-s N              Untimed warmup duration before steady_point in s (default: 5)
#   --duration-s N            Duration per regime in seconds (default: 60)
#   --ddl-interval-ms N       Delay between background DDLs in ms (default: 500)
#   --reload-interval-s N     Interval between triggered full reloads in s (default: 15)
#   --order LIST              Comma-separated engine sequence (default: go,rust,rust,go)
#   --rust-only               Shortcut for --order rust
#   --go-only                 Shortcut for --order go
#   --base-port N             Starting TCP port block (default: 36000)
#   --reuse-data-dir DIR      Reuse (or persist) PD+TiKV data directory across runs
#   --keep-cluster            Leave PD+TiKV+DDL helper running after script exits
#   --pd-bin PATH             Path to pd-server binary
#   --tikv-bin PATH           Path to tikv-server binary
#   --go-tidb-bin PATH        Path to Go TiDB v8.5.8 tidb-server binary
#   --rust-bin PATH           Path to pre-built tidb-rs tidb-server release binary
#   -o DIR                    Output directory (default: /tmp/infoschema-700k-e2e)
set -euo pipefail

tables=700000
dbs=100
cache_mb=512
hot_tables=16
rows_per_table=2000
range_width=50
readers=8
warmup_s=5
duration_s=60
ddl_interval_ms=500
reload_interval_s=15
order="go,rust,rust,go"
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
      tables=1000; dbs=10; hot_tables=4; rows_per_table=500; range_width=25
      readers=4; warmup_s=3; duration_s=5; ddl_interval_ms=300; reload_interval_s=2; order="go,rust"
      shift ;;
    --tables) tables="$2"; shift 2 ;;
    --dbs) dbs="$2"; shift 2 ;;
    --cache-mb) cache_mb="$2"; shift 2 ;;
    --hot-tables) hot_tables="$2"; shift 2 ;;
    --rows-per-table) rows_per_table="$2"; shift 2 ;;
    --range-width) range_width="$2"; shift 2 ;;
    --readers) readers="$2"; shift 2 ;;
    --warmup-s) warmup_s="$2"; shift 2 ;;
    --duration-s) duration_s="$2"; shift 2 ;;
    --ddl-interval-ms) ddl_interval_ms="$2"; shift 2 ;;
    --reload-interval-s) reload_interval_s="$2"; shift 2 ;;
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

# 1. Build Go meta helper (seed + trigger-reload) via go test -c -overlay (never modifies TIDB_SRC).
meta_helper="$out/e2e_meta_helper.test"
printf '{"Replace":{"%s":"%s"}}\n' \
  "$TIDB_SRC/pkg/store/driver/zz_e2e_meta_helper_test.go" \
  "$here/go/e2e_meta_helper_test.go" >"$out/meta_helper_overlay.json"
echo "[E2E] Building Go meta helper against $TIDB_SRC..." >&2
(cd "$TIDB_SRC" && "$GO_BIN" test -c -overlay "$out/meta_helper_overlay.json" -o "$meta_helper" ./pkg/store/driver)

# 2. Build tidb-rs release binary if needed.
need_rust=0
IFS=',' read -ra order_arr <<< "$order"
for eng in "${order_arr[@]}"; do
  [ "$eng" = "rust" ] && need_rust=1
done
if [ "$need_rust" = 1 ] && [ -z "$rust_bin" ]; then
  echo "[E2E] Building tidb-rs (poc-server --release)..." >&2
  rust_bin=$(cd "$root" && cargo build --release --locked -p poc-server --bin tidb-server --message-format=json |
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
  local port="$1" label="$2" max_s="${3:-300}"
  for _ in $(seq 1 "$((max_s * 2))"); do
    if python3 -c "import pymysql; c=pymysql.connect(host='127.0.0.1',port=$port,user='root',connect_timeout=2,read_timeout=5); cur=c.cursor(); cur.execute('SELECT 1'); cur.fetchone(); c.close()" 2>/dev/null; then
      return 0
    fi
    sleep 0.5
  done
  echo "ERROR: timed out waiting for SQL readiness on $label (127.0.0.1:$port)" >&2
  return 1
}

# 3. Start isolated 1-PD + 1-TiKV + Go DDL helper TiDB.
echo "[E2E] Starting PD (:$pd_port), TiKV (:$tikv_port), Go DDL helper (:$ddl_port)..." >&2
"$pd_bin" \
  --name=pd0 \
  --data-dir="$data_dir/pd" \
  --client-urls="http://127.0.0.1:$pd_port" \
  --peer-urls="http://127.0.0.1:$pd_peer" \
  --initial-cluster="pd0=http://127.0.0.1:$pd_peer" \
  --log-file="$out/logs/pd.log" >/dev/null 2>&1 &
pd_pid=$!
wait_tcp "$pd_port" "pd-server" 60

cat >"$out/tikv.toml" <<'EOF'
[rocksdb]
max-open-files = 4096
[raftdb]
max-open-files = 4096
EOF

"$tikv_bin" \
  --addr="127.0.0.1:$tikv_port" \
  --status-addr="127.0.0.1:$tikv_status" \
  --pd="127.0.0.1:$pd_port" \
  --data-dir="$data_dir/tikv" \
  --config="$out/tikv.toml" \
  --log-file="$out/logs/tikv.log" >/dev/null 2>&1 &
tikv_pid=$!
wait_tcp "$tikv_port" "tikv-server" 90

cat >"$out/go_tidb.toml" <<EOF
lease = "45s"
[log]
level = "info"
slow-threshold = 10000
slow-query-file = "$out/logs/go_slow.log"
EOF

"$go_tidb_bin" \
  --store=tikv \
  --path="127.0.0.1:$pd_port" \
  -P "$ddl_port" \
  --status="$ddl_status" \
  --lease=45s \
  --config="$out/go_tidb.toml" \
  --log-file="$out/logs/ddl_helper.log" >/dev/null 2>&1 &
ddl_pid=$!
wait_sql "$ddl_port" "go-ddl-helper" 120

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
  "$meta_helper" -test.run '^TestInfoSchema700kE2EMetaHelper$' -test.v -test.timeout 30m | tee "$out/logs/seed.log"

# Ensure Go DDL helper sees the seeded DBs before starting timed rounds.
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

# 6. Execute benchmark rounds sequentially (only one target tidb-server alive per round).
results_jsonl="$out/results.jsonl"
: >"$results_jsonl"

round=0
for eng in "${order_arr[@]}"; do
  round=$((round + 1))
  log_file="$out/logs/target_r${round}_${eng}.log"
  : >"$log_file"
  echo "[E2E] === Round $round: engine=$eng (tables=$tables dbs=$dbs readers=$readers duration=${duration_s}s) ===" >&2

  if [ "$eng" = "go" ]; then
    "$go_tidb_bin" \
      --store=tikv \
      --path="127.0.0.1:$pd_port" \
      -P "$target_port" \
      --status="$target_status" \
      --lease=45s \
      --config="$out/go_tidb.toml" \
      --log-file="$log_file" >/dev/null 2>&1 &
    target_pid=$!
  elif [ "$eng" = "rust" ]; then
    "$rust_bin" \
      --pd="127.0.0.1:$pd_port" \
      --port="$target_port" \
      --status-port="$target_status" \
      --schema-sync=true \
      --new-stack=strict \
      --lease=45s \
      -L info \
      --log-file="$log_file" \
      --log-slow-query="$out/logs/target_r${round}_${eng}_slow.log" >/dev/null 2>&1 &
    target_pid=$!
  else
    echo "ERROR: unknown engine '$eng' in --order (expected go|rust)" >&2
    exit 2
  fi

  wait_sql "$target_port" "target-$eng" 300
  # Wait for initial full load InfoSchema success log line (up to 300s for 700k tables).
  for _ in $(seq 1 600); do
    if grep -q "full load InfoSchema success" "$log_file" 2>/dev/null; then
      break
    fi
    sleep 0.5
  done

  python3 "$here/e2e_driver.py" verify \
    --engine "$eng" \
    --round "$round" \
    --port "$target_port" \
    --pid "$target_pid" \
    --log-file "$log_file" \
    --tables "$tables" \
    --dbs "$dbs" \
    --range-width "$range_width" \
    --out "$results_jsonl"

  python3 "$here/e2e_driver.py" run \
    --engine "$eng" \
    --round "$round" \
    --port "$target_port" \
    --status-port "$target_status" \
    --ddl-port "$ddl_port" \
    --pd "127.0.0.1:$pd_port" \
    --meta-helper "$meta_helper" \
    --pid "$target_pid" \
    --log-file "$log_file" \
    --tables "$tables" \
    --dbs "$dbs" \
    --cache-mb "$cache_mb" \
    --hot-tables "$hot_tables" \
    --rows-per-table "$rows_per_table" \
    --range-width "$range_width" \
    --readers "$readers" \
    --warmup-s "$warmup_s" \
    --duration-s "$duration_s" \
    --ddl-interval-ms "$ddl_interval_ms" \
    --reload-interval-s "$reload_interval_s" \
    --out "$results_jsonl"

  stop_pid "$target_pid" "target-$eng"
  target_pid=""
  sleep 1
done

# 7. Emit side-by-side Markdown summary report.
{
  echo "# InfoSchema 700k Real tidb-server SQL E2E Benchmark Summary"
  echo
  echo "- Host: \`$(hostname)\` (\`$(uname -m)\`, $(nproc) CPUs)"
  echo "- tidb-rs: \`$(cd "$root" && git rev-parse --short=8 HEAD)\`"
  echo "- Go reference: \`$(sed -n 's/^tag=//p' "$root/tidb-reference.lock")\` (\`$(sed -n 's/^commit=//p' "$root/tidb-reference.lock" | cut -c1-12)\`)"
  echo "- Config: \`tables=$tables\`, \`dbs=$dbs\`, \`cache_mb=$cache_mb\`, \`hot_tables=$hot_tables\`, \`rows_per_table=$rows_per_table\`, \`range_width=$range_width\`, \`readers=$readers\`, \`duration_s=$duration_s\`, \`ddl_interval_ms=$ddl_interval_ms\`, \`reload_interval_s=$reload_interval_s\`, \`order=$order\`"
  echo
  python3 "$here/e2e_summarize.py" "$results_jsonl"
} >"$out/summary.md"

cat "$out/summary.md"
