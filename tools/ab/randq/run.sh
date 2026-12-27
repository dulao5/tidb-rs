#!/usr/bin/env bash
# Compare random queries on Go TiDB (A) and tidb-rs (B) with tidb-ab, one ab process per seed.
#
#   tools/ab/randq/run.sh setup                    # create database randq through A (drops an old one)
#   tools/ab/randq/run.sh <count> <seed>...        # <count> queries per seed, seeds in parallel
#
# Environment: A, B (host:port, default 127.0.0.1:4000 and 127.0.0.1:4001), OUT (default
# target/randq), AB (tidb-ab binary, default target/release/ab), VARS=1 (random session
# variables too), LIMIT (seconds per seed, default 600), AB_FLAGS (more options for ab).
# Exit status: 0 when every seed ran to its end (mismatches are for triage.py), 1 otherwise.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$here/../../.." && pwd)
A=${A:-127.0.0.1:4000} B=${B:-127.0.0.1:4001} OUT=${OUT:-$root/target/randq}
AB=${AB:-$root/target/release/ab}

if [ "${1:-}" = setup ]; then
  python3 "$here/gen.py" setup |
    mysql -h "${A%:*}" -P "${A##*:}" -u root --default-character-set=utf8mb4
  exit
fi
[ $# -ge 2 ] || { sed -n '2,12s/^# \{0,1\}//p' "$0" >&2; exit 2; }
count=$1
shift

one() { # one <seed>
  local dir=$OUT/$1 rc=0
  rm -rf "$dir"
  mkdir -p "$dir"
  python3 "$here/gen.py" queries "$1" "$count" ${VARS:+--vars} >"$dir/q.sql"
  # shellcheck disable=SC2086 # AB_FLAGS is a list of words
  timeout "${LIMIT:-600}" "$AB" -a "$A" -b "$B" -D randq --timeout 20 --out-dir "$dir" \
    --report-rows 100000 ${AB_FLAGS:-} file "$dir/q.sql" >"$dir/log" 2>&1 || rc=$?
  echo "seed $1: ab exit $rc"
  [ "$rc" -le 1 ] || { tail -4 "$dir/log"; return 1; }
}

pids=()
for seed; do
  one "$seed" &
  pids+=($!)
done
rc=0
for pid in "${pids[@]}"; do wait "$pid" || rc=1; done
exit $rc
