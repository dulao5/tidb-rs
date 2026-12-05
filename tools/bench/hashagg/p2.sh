#!/usr/bin/env bash
# N6 SQL-level benchmark P2 (specs/exceptions/N6-hashagg/spec.md §6.3): the queries of
# queries.tsv on Go TiDB (the playground's, PORT_GO) and on tidb-rs strict with each kernel
# (TIDB_RS_HASHAGG_KERNEL=faithful / flat, one binary), ROUNDS rounds; the order of the three
# sides rotates between rounds. tidb-rs is restarted before each query (its peak RSS is that
# query's). Each line of the output is run.py's (median of RUNS runs); p2_summary.py makes the
# report table.
#
#   tools/bench/hashagg/p2.sh -b <tidb-server> [-n rounds] [-r runs] [-q A1,A2] [-o outdir]
#
# Needs: a running v8.5.8 cluster with TPC-H SF1 in database `tpch` (PD at PD, Go TiDB at
# PORT_GO) and the patched TiKV (tools/tikv-patched.sh).
set -euo pipefail
rounds=10
runs=3
queries=A1,A2,A4,A5,A6
out=hashagg-p2
bin=
while getopts b:n:r:q:o: opt; do
  case $opt in
    b) bin=$OPTARG ;;
    n) rounds=$OPTARG ;;
    r) runs=$OPTARG ;;
    q) queries=$OPTARG ;;
    o) out=$OPTARG ;;
    *) echo "usage: $0 -b <tidb-server> [-n rounds] [-r runs] [-q queries] [-o outdir]" >&2; exit 2 ;;
  esac
done
[ -x "$bin" ] || { echo "-b <tidb-server> is required" >&2; exit 2; }
here=$(cd "$(dirname "$0")" && pwd)
PD=${PD:-127.0.0.1:2379}
PORT_GO=${PORT_GO:-4000}
PORT_RS=${PORT_RS:-4001}
go_pid=${GO_PID:-$(pgrep -f "tidb-server.*-P $PORT_GO" | head -1 || true)}
[ -n "$go_pid" ] || go_pid=$(ss -ltnp "sport = :$PORT_GO" | grep -o 'pid=[0-9]*' | head -1 | cut -d= -f2)
[ -n "$go_pid" ] || { echo "no Go TiDB on :$PORT_GO (set GO_PID)" >&2; exit 1; }
mkdir -p "$out"
out=$(cd "$out" && pwd)
rs_pid=

stop_rs() {
  if [ -n "$rs_pid" ]; then
    kill "$rs_pid" 2>/dev/null || true
    while kill -0 "$rs_pid" 2>/dev/null; do sleep 0.2; done
    rs_pid=
  fi
}
trap stop_rs EXIT

start_rs() { # kernel
  stop_rs
  TIDB_RS_NEW_STACK=strict TIDB_RS_HASHAGG_KERNEL=$1 "$bin" -P "$PORT_RS" --status-port 10091 \
    --pd "$PD" --auto-tls=false >>"$out/rs-$1.log" 2>&1 &
  rs_pid=$!
  for _ in $(seq 1 60); do
    mysql -h127.0.0.1 -P"$PORT_RS" -uroot -N -e 'select 1' >/dev/null 2>&1 && return 0
    sleep 0.5
  done
  echo "tidb-rs did not start (kernel $1)" >&2
  exit 1
}

sides=(go faithful flat)
IFS=, read -r -a qs <<<"$queries"
for i in $(seq 1 "$rounds"); do
  k=$(((i - 1) % 3))
  order=("${sides[@]:k}" "${sides[@]:0:k}")
  echo "round $i/$rounds: ${order[*]}" >&2
  for side in "${order[@]}"; do
    for q in "${qs[@]}"; do
      if [ "$side" = go ]; then
        line=$(python3 "$here/run.py" --port "$PORT_GO" --pid "$go_pid" --queries "$q" --runs "$runs")
      else
        start_rs "$side"
        line=$(python3 "$here/run.py" --port "$PORT_RS" --pid "$rs_pid" --queries "$q" --runs "$runs")
      fi
      printf 'round=%s\tside=%s\t%s\n' "$i" "$side" "$line" | tee -a "$out/p2.txt" >&2
    done
  done
done
stop_rs
python3 "$here/p2_summary.py" "$out/p2.txt" | tee "$out/summary.md"
