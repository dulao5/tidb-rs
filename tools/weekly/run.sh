#!/usr/bin/env bash
# One part of the weekly / nightly build (#128): runs it against a fresh tiup playground and
# writes <out>/<part>.json (+ logs) for tools/weekly/report.py.
#
#   tools/weekly/run.sh <part> <out-dir>
#
# parts:
#   ab        tidb-ab result comparison (sysbench statements + tools/ab/workloads/*.sql), with
#             per-operator agreement (classify.py); then the same workloads against a second
#             tidb-rs with --new-stack=strict (the VS1 new stack, plan §7.2) and its routing
#             metrics; 1 TiKV
#   sysbench  oltp_point_select and oltp_read_only on Go TiDB then tidb-rs (--new-stack=off and
#             --new-stack=fallback side by side, #612), B/A QPS ratio; 1 TiKV
#   faults    tools/ab/faults/run.sh (--new-stack=off and --new-stack=fallback side by side, #612;
#             3 TiKV, its own cluster; needs passwordless sudo)
#   locks     tools/ab/locks/mixed_locks.py (--new-stack=off and --new-stack=fallback side by side,
#             #612; needs LOCKGEN=path to the lockgen binary); 1 TiKV
#   tpch      TPC-H queries 1-22 (tools/weekly/tpch/queries.sql) on `tiup bench tpch prepare`
#             data (SF 1: tiup bench takes an integer scale factor): tidb-ab result comparison
#             and relative time (tpch_time.py) for --new-stack=off and --new-stack=fallback; 1 TiKV
#   tpcc      TPC-C read workload (`ab tpcc`, #626) on `scripts/tpcc-prepare.sh` data (W=1):
#             tidb-ab result comparison + classify.py across --new-stack=off, --new-stack=fallback,
#             and --new-stack=strict (with strict route metrics); 1 TiKV
#   integrationtest
#             TiDB's tests/integrationtest from the reference tree (tidb-reference.lock) through
#             `ab integrationtest` (hybrid mode: everything on Go TiDB, reads also on tidb-rs and
#             compared), with tools/ab/integrationtest.toml; 1 TiKV
#
# Environment: TIDB_RS_BIN (tidb-server, default target/release/tidb-server), TIDB_AB_BIN
# (default target/release/ab), SYSBENCH_TIME (seconds per run, default 20),
# SYSBENCH_THREADS (default "1 8"), TPCC_WAREHOUSES (default 1), TPCC_REGIONS (default 4),
# TPCC_PER_TEMPLATE (default 50), IT_TIDB_DIR (an existing tests/integrationtest/t; default:
# the reference tree's), IT_TESTS (tests or prefixes for `ab integrationtest`; default: see the part),
# IT_BUDGET (seconds, default 2400), RS_STATUS_PORT (tidb-rs's status port, default 10081; the
# strict tidb-rs uses RS_STATUS_PORT + 1; the fallback tidb-rs uses RS_STATUS_PORT + 2).
#
# Every tidb-ab run writes a coverage census (census-summary.tsv in its out-dir; tidb-rs runs with
# --route-trace, docs/testing/coverage-census.md); ab exits 3 when the census is incomplete or
# its negative control passed, which fails the part like a wrong result.
#
# Exit status: the part's own (0 ok, 1 wrong results / new inconsistencies / gate failed,
# 2 incomplete); the JSON carries the same as "status".
set -uo pipefail

part=${1:?part}
out=${2:?out-dir}
root=$(cd "$(dirname "$0")/../.." && pwd)
mkdir -p "$out"
out=$(cd "$out" && pwd)
bin=${TIDB_RS_BIN:-$root/target/release/tidb-server}
ab=${TIDB_AB_BIN:-$root/target/release/ab}

# 1-TiKV cluster of scripts/playground.sh defaults: Go TiDB 27000 (status 33080), PD 25379.
a=127.0.0.1:27000 b=127.0.0.1:27001 pd=127.0.0.1:25379
status_port=${RS_STATUS_PORT:-10081}
# The strict and fallback tidb-rs instances for side-by-side comparisons (#612, #626).
bs=127.0.0.1:27002 strict_status_port=$((status_port + 1))
bf=127.0.0.1:27003 fallback_status_port=$((status_port + 2))
export PLAYGROUND_TAG=weekly-$part PLAYGROUND_OFFSET=23000

rs_pid= strict_pid= fallback_pid=
stop_rs() {
    if [ -n "$rs_pid" ]; then
        kill "$rs_pid" 2>/dev/null || true
        wait "$rs_pid" 2>/dev/null || true
        rs_pid=
    fi
}
stop_fallback() {
    if [ -n "$fallback_pid" ]; then
        kill "$fallback_pid" 2>/dev/null || true
        wait "$fallback_pid" 2>/dev/null || true
        fallback_pid=
    fi
}
cleanup() {
    stop_rs
    stop_fallback
    [ -n "$strict_pid" ] && kill "$strict_pid" 2>/dev/null && wait "$strict_pid" 2>/dev/null
    "$root/scripts/playground.sh" clean >/dev/null 2>&1 || true
}

# Cluster, data (sbtest1, 100k rows, 8 regions) and tidb-rs on 27001.
start_cluster() {
    trap cleanup EXIT
    "$root/scripts/playground.sh" start ${PLAYGROUND_EXTRA_CONFIG:+-c "$PLAYGROUND_EXTRA_CONFIG"} \
        >"$out/$part-playground.log" 2>&1 || return 2
    "$root/tools/tikv-patched.sh" --inspect-pd "$pd" >"$out/tikv-build.json" \
        2>>"$out/$part-playground.log" || return 2
    if [ "${LOAD_SBTEST:-1}" = 1 ]; then
        "$root/scripts/sysbench-prepare.sh" -P 27000 -t 1 -s 100000 -r 8 >>"$out/$part-playground.log" 2>&1 || return 2
    fi
    # RS_EXTRA_ARGS: e.g. --new-stack=fallback (the integrationtest part). ROUTE_TRACE=1: the
    # parts whose tidb-ab runs take a census. Never on the performance parts (sysbench, the
    # future perf gate): the trace takes a process-wide lock per statement.
    local trace=
    [ "${ROUTE_TRACE:-0}" = 1 ] && trace=--route-trace
    # shellcheck disable=SC2086
    "$bin" -P 27001 --status-port "$status_port" --pd "$pd" --auto-tls=false $trace ${RS_EXTRA_ARGS:-} \
        >"$out/$part-tidb-rs.log" 2>&1 &
    rs_pid=$!
    for _ in $(seq 120); do
        mysql -h 127.0.0.1 -P 27001 -u root -N -e 'select 1' >/dev/null 2>&1 && return 0
        sleep 0.5
    done
    echo "tidb-rs did not come up" >&2
    return 2
}

# A second tidb-rs with --new-stack=fallback on 27003 (#612 side-by-side with off).
start_fallback() {
    local trace=
    [ "${ROUTE_TRACE:-0}" = 1 ] && trace=--route-trace
    # shellcheck disable=SC2086
    TIDB_RS_NEW_STACK=fallback "$bin" -P 27003 --status-port "$fallback_status_port" --pd "$pd" --auto-tls=false $trace \
        >"$out/$part-tidb-rs-fallback.log" 2>&1 &
    fallback_pid=$!
    for _ in $(seq 120); do
        mysql -h 127.0.0.1 -P 27003 -u root -N -e 'select 1' >/dev/null 2>&1 && return 0
        sleep 0.5
    done
    echo "tidb-rs --new-stack=fallback did not come up" >&2
    return 2
}

# A second tidb-rs with --new-stack=strict on 27002 (VS1 plan §4.3: VS1-shaped SELECTs on the
# new stack, a boundary stub answers 1235, everything else on the PoC).
start_strict() {
    TIDB_RS_NEW_STACK=strict "$bin" -P 27002 --status-port "$strict_status_port" --pd "$pd" --auto-tls=false --route-trace \
        >"$out/$part-tidb-rs-strict.log" 2>&1 &
    strict_pid=$!
    for _ in $(seq 120); do
        # Not `select 1`: strict mode answers that VS1 candidate with 1235 until the new stack runs it.
        mysql -h 127.0.0.1 -P 27002 -u root -N -e 'set names utf8mb4' >/dev/null 2>&1 && return 0
        sleep 0.5
    done
    echo "tidb-rs --new-stack=strict did not come up" >&2
    return 2
}

# write_status <status> <json-object-of-details>
write_status() {
    python3 - "$out/$part.json" "$1" "$2" "$out/tikv-build.json" "$out/faults-raw.json" <<'EOF'
import json, os, sys
path, status, details, tikv_path, faults_path = sys.argv[1], sys.argv[2], json.loads(sys.argv[3]), sys.argv[4], sys.argv[5]
extra = {}
if os.path.exists(tikv_path):
    extra["tikv"] = json.load(open(tikv_path))
elif os.path.exists(faults_path):
    raw = json.load(open(faults_path))
    if raw.get("tikv"):
        extra["tikv"] = raw["tikv"]
json.dump({"part": path.rsplit("/", 1)[-1][:-5], "status": status, **extra, **details}, open(path, "w"), indent=1)
EOF
}

status_of() { case $1 in 0) echo ok ;; 1) echo fail ;; *) echo incomplete ;; esac; }

case $part in
ab)
    ROUTE_TRACE=1 start_cluster || { write_status incomplete '{"error": "cluster setup failed"}'; exit 2; }
    rc=0 runs=()
    # rc: 1 (a mismatch, or 3: the census / negative control failed) wins over 2 (an error), so
    # a wrong result is never reported as incomplete. report.py also reads the mismatches from
    # the raw results and the census from census-summary.tsv.
    worst() { if [ "$1" = 1 ] || [ "$1" = 3 ] || [ "$rc" = 1 ]; then rc=1; elif [ "$1" != 0 ]; then rc=$1; fi; }
    bstat=(--b-status "127.0.0.1:$status_port")
    "$ab" -a "$a" -b "$b" "${bstat[@]}" -D sbtest --tls off --out-dir "$out/ab-sysbench" sysbench -n 100 \
        >"$out/ab-sysbench.log" 2>&1; worst $?
    runs+=("$out/ab-sysbench/results.jsonl")
    for w in "$root"/tools/ab/workloads/*.sql; do
        n=$(basename "$w" .sql)
        "$ab" -a "$a" -b "$b" "${bstat[@]}" -D sbtest --tls off --out-dir "$out/ab-$n" file "$w" \
            >"$out/ab-$n.log" 2>&1; worst $?
        runs+=("$out/ab-$n/results.jsonl")
    done
    # Every workload must have compared something: an empty run is incomplete, not ok.
    empty=()
    for r in "${runs[@]}"; do [ -s "$r" ] || empty+=("$(basename "$(dirname "$r")")"); done
    if [ ${#empty[@]} -gt 0 ]; then
        echo "no statements compared: ${empty[*]}" >&2
        worst 2
    fi
    python3 "$root/tools/weekly/classify.py" --a "$a" --results "${runs[@]}" --json "$out/ab-classified.json" \
        || worst 2
    # The new stack (VS1 plan §7.2): the same workloads against the strict tidb-rs. Its 1235
    # answers (`unsupported`) are expected and counted in the report's "New stack" section; a
    # mismatch is a wrong result like any other (report.py reads every results.jsonl).
    strict=ok strict_runs=()
    # Statements the new stack ran so far (tidbrs_route_total{engine="new"}, all reasons).
    new_total() {
        curl -sf "http://127.0.0.1:$strict_status_port/metrics" \
            | awk '/^tidbrs_route_total\{.*engine="new"/ { n += $NF } END { print n + 0 }'
    }
    # strict_run <workload> <ab args...>: one workload, and how many of its statements the new
    # stack ran (ab-strict-new.tsv: report.py compares that per workload with the last run).
    strict_run() {
        local n=$1 before after
        shift
        before=$(new_total) || before=
        "$ab" -a "$a" -b "$bs" --b-status "127.0.0.1:$strict_status_port" --census-layer workload-strict \
            -D sbtest --tls off --out-dir "$out/ab-strict-$n" "$@" \
            >"$out/ab-strict-$n.log" 2>&1; worst $?
        strict_runs+=("$out/ab-strict-$n/results.jsonl")
        after=$(new_total) || after=
        if [ -n "$before" ] && [ -n "$after" ]; then
            printf '%s\t%s\n' "$n" $((after - before)) >>"$out/ab-strict-new.tsv"
        else
            strict=incomplete
            worst 2
        fi
    }
    if start_strict; then
        printf 'workload\tnew_stack\n' >"$out/ab-strict-new.tsv"
        strict_run sysbench sysbench -n 100
        for w in "$root"/tools/ab/workloads/*.sql; do
            strict_run "$(basename "$w" .sql)" file "$w"
        done
        # tidbrs_route_total{engine, reason}: what the new stack ran, and why the rest fell back.
        curl -sf "http://127.0.0.1:$strict_status_port/metrics" | grep '^tidbrs_route_total' \
            >"$out/ab-strict-routes.txt" || { strict=incomplete; worst 2; }
        python3 "$root/tools/weekly/classify.py" --a "$a" --results "${strict_runs[@]}" \
            --json "$out/ab-strict-classified.json" || { strict=incomplete; worst 2; }
    else
        strict=incomplete
        worst 2
    fi
    write_status "$(status_of $rc)" "{\"classified\": \"ab-classified.json\", \"empty_workloads\": \"${empty[*]}\",
        \"strict\": \"$strict\", \"strict_classified\": \"ab-strict-classified.json\", \"exit\": $rc}"
    exit "$rc"
    ;;
sysbench)
    start_cluster || { write_status incomplete '{"error": "cluster setup failed"}'; exit 2; }
    rc=0
    for w in oltp_point_select oltp_read_only; do
        "$root/scripts/sysbench-run.sh" compare -a "$a" -b "$b" -W "$w" -o "$out/sysbench-$w" \
            -T "${SYSBENCH_THREADS:-1 8}" -d "${SYSBENCH_TIME:-20}" >"$out/sysbench-$w.log" 2>&1 || rc=2
    done
    # Side-by-side --new-stack=fallback (#612): stop the off instance first so they never compete
    # for CPU or RAM on the runner.
    stop_rs
    if start_fallback; then
        for w in oltp_point_select oltp_read_only; do
            "$root/scripts/sysbench-run.sh" compare -a "$a" -b "$bf" -W "$w" -o "$out/sysbench-fallback-$w" \
                -T "${SYSBENCH_THREADS:-1 8}" -d "${SYSBENCH_TIME:-20}" >"$out/sysbench-fallback-$w.log" 2>&1 || rc=2
        done
    else
        rc=2
    fi
    # Rows: "A:host:port threads qps avg p95 errors status file" (scripts/sysbench-run.sh).
    python3 - "$out" "$rc" "${SYSBENCH_THREADS:-1 8}" <<'EOF' || rc=$?
import glob, json, os, sys
out, rc, threads = sys.argv[1], int(sys.argv[2]), sys.argv[3].replace(",", " ").split()
def collect(prefix):
    res = {}
    for w in ("oltp_point_select", "oltp_read_only"):
        rows = {}
        for f in glob.glob(f"{out}/{prefix}-{w}/*-compare.txt"):
            for line in open(f).read().splitlines()[1:]:
                c = line.split()
                if len(c) >= 7:
                    rows.setdefault(c[1], {})[c[0][0]] = {"qps": c[2], "avg_ms": c[3], "p95_ms": c[4],
                                                           "errors": c[5], "status": c[6]}
        res[w] = rows
    return res
res = collect("sysbench")
fb_res = collect("sysbench-fallback")
bad = any(s.get("status") != "ok" or s.get("errors") not in ("0", None)
          for bucket in (res, fb_res) for rows in bucket.values() for t in rows.values() for s in t.values())
# Every workload x thread count needs a result on both sides in both modes; anything less is incomplete.
missing = ([f"{w} t{t} {side}" for w in res for t in threads for side in "AB" if side not in res[w].get(t, {})]
           + [f"fallback/{w} t{t} {side}" for w in fb_res for t in threads for side in "AB" if side not in fb_res[w].get(t, {})])
status = "fail" if bad else ("incomplete" if rc or missing else "ok")
doc = {"part": "sysbench", "status": status, "missing": missing, "results": res, "fallback_results": fb_res}
if os.path.exists(f"{out}/tikv-build.json"):
    doc["tikv"] = json.load(open(f"{out}/tikv-build.json"))
json.dump(doc, open(f"{out}/sysbench.json", "w"), indent=1)
sys.exit({"ok": 0, "fail": 1, "incomplete": 2}[status])
EOF
    exit "$rc"
    ;;
faults)
    rc_off=0 rc_fb=0 rc=0
    worst() { if [ "$1" = 1 ] || [ "$rc" = 1 ]; then rc=1; elif [ "$1" != 0 ]; then rc=$1; fi; }
    # tidb-rs's and the cluster's logs (PD, TiKV, Go TiDB), to diagnose what the report shows.
    (cd "$root" && TIDB_RS_NEW_STACK=off FAULTS_LOG_DIR="$out/logs" FAULTS_TIKV_INFO="$out/tikv-build.json" \
        tools/ab/faults/run.sh -b "$bin" -j "$out/faults-raw.json") \
        >"$out/faults.log" 2>&1 || rc_off=$?
    cp /tmp/tidb-rs-playground/maya-faults.log "$out/logs/playground.log" 2>/dev/null || true
    if [ ! -f "$out/faults-raw.json" ]; then
        # No results at all: the cluster or tidb-rs did not come up. Incomplete, not a failure.
        rc_off=2
    fi
    worst "$rc_off"
    # Side-by-side --new-stack=fallback (#612) on a fresh 3-TiKV cluster.
    (cd "$root" && TIDB_RS_NEW_STACK=fallback FAULTS_LOG_DIR="$out/logs-fallback" \
        tools/ab/faults/run.sh -b "$bin" -j "$out/faults-fallback-raw.json") \
        >"$out/faults-fallback.log" 2>&1 || rc_fb=$?
    cp /tmp/tidb-rs-playground/maya-faults.log "$out/logs-fallback/playground.log" 2>/dev/null || true
    if [ ! -f "$out/faults-fallback-raw.json" ]; then
        rc_fb=2
    fi
    worst "$rc_fb"
    write_status "$(status_of $rc)" "{\"raw\": \"faults-raw.json\", \"fallback_raw\": \"faults-fallback-raw.json\",
        \"off_exit\": $rc_off, \"fallback_exit\": $rc_fb, \"exit\": $rc}"
    exit "$rc"
    ;;
tpch)
    ROUTE_TRACE=1 LOAD_SBTEST=0 PLAYGROUND_EXTRA_CONFIG=$root/tools/weekly/tpch/tidb.toml start_cluster || { write_status incomplete '{"error": "cluster setup failed"}'; exit 2; }
    tiup bench tpch --sf "${TPCH_SF:-1}" -H 127.0.0.1 -P 27000 -D tpch -T 4 prepare --analyze --dropdata \
        >"$out/tpch-prepare.log" 2>&1 || { write_status incomplete '{"error": "tpch prepare failed"}'; exit 2; }
    rc=0
    worst() { if [ "$1" = 1 ] || [ "$1" = 3 ] || [ "$rc" = 1 ]; then rc=1; elif [ "$1" != 0 ]; then rc=$1; fi; }
    "$ab" -a "$a" -b "$b" --b-status "127.0.0.1:$status_port" --census-layer tpch -D tpch --tls off \
        --timeout 600 --out-dir "$out/ab-tpch" \
        file "$root/tools/weekly/tpch/queries.sql" >"$out/ab-tpch.log" 2>&1; worst $?
    python3 "$root/tools/weekly/classify.py" --a "$a" --db tpch --results "$out/ab-tpch/results.jsonl" \
        --json "$out/tpch-classified.json" || worst 2
    python3 "$root/tools/weekly/tpch_time.py" --queries "$root/tools/weekly/tpch/queries.sql" \
        --a "$a" --b "$b" --json "$out/tpch-time.json" >"$out/tpch-time.log" 2>&1 || worst 2
    # A query Go TiDB cannot run at all means the data or the setup is broken: incomplete.
    if python3 -c "import json,sys; sys.exit(any(r['a_ms'] is None for r in json.load(open(sys.argv[1])).values()))" \
        "$out/tpch-time.json" 2>/dev/null; then :; else
        echo "a TPC-H query failed on Go TiDB (or no timing)" >&2
        worst 2
    fi
    # Side-by-side --new-stack=fallback (#612).
    stop_rs
    if ROUTE_TRACE=1 start_fallback; then
        "$ab" -a "$a" -b "$bf" --b-status "127.0.0.1:$fallback_status_port" --census-layer tpch-fallback -D tpch --tls off \
            --timeout 600 --out-dir "$out/ab-tpch-fallback" \
            file "$root/tools/weekly/tpch/queries.sql" >"$out/ab-tpch-fallback.log" 2>&1; worst $?
        python3 "$root/tools/weekly/classify.py" --a "$a" --db tpch --results "$out/ab-tpch-fallback/results.jsonl" \
            --json "$out/tpch-fallback-classified.json" || worst 2
        python3 "$root/tools/weekly/tpch_time.py" --queries "$root/tools/weekly/tpch/queries.sql" \
            --a "$a" --b "$bf" --json "$out/tpch-fallback-time.json" >"$out/tpch-fallback-time.log" 2>&1 || worst 2
        if python3 -c "import json,sys; sys.exit(any(r['a_ms'] is None for r in json.load(open(sys.argv[1])).values()))" \
            "$out/tpch-fallback-time.json" 2>/dev/null; then :; else
            echo "a TPC-H query failed on Go TiDB in fallback round (or no timing)" >&2
            worst 2
        fi
    else
        worst 2
    fi
    write_status "$(status_of $rc)" "{\"classified\": \"tpch-classified.json\", \"time\": \"tpch-time.json\",
        \"fallback_classified\": \"tpch-fallback-classified.json\", \"fallback_time\": \"tpch-fallback-time.json\", \"exit\": $rc}"
    exit "$rc"
    ;;
tpcc)
    ROUTE_TRACE=1 LOAD_SBTEST=0 start_cluster || { write_status incomplete '{"error": "cluster setup failed"}'; exit 2; }
    "$root/scripts/tpcc-prepare.sh" -P 27000 -w "${TPCC_WAREHOUSES:-1}" -r "${TPCC_REGIONS:-4}" \
        >"$out/tpcc-prepare.log" 2>&1 || { write_status incomplete '{"error": "tpcc prepare failed"}'; exit 2; }
    rc=0
    worst() { if [ "$1" = 1 ] || [ "$1" = 3 ] || [ "$rc" = 1 ]; then rc=1; elif [ "$1" != 0 ]; then rc=$1; fi; }
    tpcc_n=${TPCC_PER_TEMPLATE:-50}
    # 1. --new-stack=off (baseline prototype comparison, census layer tpcc).
    "$ab" -a "$a" -b "$b" --b-status "127.0.0.1:$status_port" --census-layer tpcc -D tpcc --tls off \
        --out-dir "$out/ab-tpcc" tpcc -n "$tpcc_n" >"$out/ab-tpcc.log" 2>&1; worst $?
    if [ ! -s "$out/ab-tpcc/results.jsonl" ]; then
        echo "no TPC-C statements compared (off)" >&2
        worst 2
    fi
    python3 "$root/tools/weekly/classify.py" --a "$a" --db tpcc --results "$out/ab-tpcc/results.jsonl" \
        --json "$out/tpcc-classified.json" || worst 2
    # 2. --new-stack=fallback (#612 side-by-side with off, census layer tpcc-fallback).
    stop_rs
    fallback=ok
    if ROUTE_TRACE=1 start_fallback; then
        "$ab" -a "$a" -b "$bf" --b-status "127.0.0.1:$fallback_status_port" --census-layer tpcc-fallback -D tpcc --tls off \
            --out-dir "$out/ab-tpcc-fallback" tpcc -n "$tpcc_n" >"$out/ab-tpcc-fallback.log" 2>&1; worst $?
        if [ ! -s "$out/ab-tpcc-fallback/results.jsonl" ]; then
            echo "no TPC-C statements compared (fallback)" >&2
            fallback=incomplete
            worst 2
        fi
        python3 "$root/tools/weekly/classify.py" --a "$a" --db tpcc --results "$out/ab-tpcc-fallback/results.jsonl" \
            --json "$out/tpcc-fallback-classified.json" || { fallback=incomplete; worst 2; }
    else
        fallback=incomplete
        worst 2
    fi
    # 3. --new-stack=strict (C5 new-stack progress tracking, census layer tpcc-strict).
    stop_fallback
    strict=ok
    if start_strict; then
        "$ab" -a "$a" -b "$bs" --b-status "127.0.0.1:$strict_status_port" --census-layer tpcc-strict -D tpcc --tls off \
            --out-dir "$out/ab-tpcc-strict" tpcc -n "$tpcc_n" >"$out/ab-tpcc-strict.log" 2>&1; worst $?
        if [ ! -s "$out/ab-tpcc-strict/results.jsonl" ]; then
            echo "no TPC-C statements compared (strict)" >&2
            strict=incomplete
            worst 2
        fi
        curl -sf "http://127.0.0.1:$strict_status_port/metrics" | grep '^tidbrs_route_total' \
            >"$out/tpcc-strict-routes.txt" || { strict=incomplete; worst 2; }
        python3 "$root/tools/weekly/classify.py" --a "$a" --db tpcc --results "$out/ab-tpcc-strict/results.jsonl" \
            --json "$out/tpcc-strict-classified.json" || { strict=incomplete; worst 2; }
    else
        strict=incomplete
        worst 2
    fi
    write_status "$(status_of $rc)" "{\"classified\": \"tpcc-classified.json\", \"fallback\": \"$fallback\",
        \"fallback_classified\": \"tpcc-fallback-classified.json\", \"strict\": \"$strict\",
        \"strict_classified\": \"tpcc-strict-classified.json\", \"exit\": $rc}"
    exit "$rc"
    ;;
integrationtest)
    tag=$(sed -n 's/^tag=//p' "$root/tidb-reference.lock")
    dir=${IT_TIDB_DIR:-}
    if [ -z "$dir" ]; then
        # The test files of the pinned reference tree (tidb-reference.lock), not a fresh clone.
        src=$("$root/scripts/tidb-reference.sh" 2>"$out/integrationtest-reference.log") \
            || { write_status incomplete '{"error": "cannot get the reference tree (scripts/tidb-reference.sh)"}'; exit 2; }
        dir=$src/tests/integrationtest/t
    fi
    # Default: every test file. (Before #175 the files with ANALYZE / cluster_* statements were
    # skipped: Go TiDB calls every TiDB server's status port for them, and tidb-rs's did not answer.)
    if [ -n "${IT_TESTS:-}" ]; then
        read -r -a tests <<<"$IT_TESTS"
    else
        mapfile -t tests < <(cd "$dir" && find . -name '*.test' | sed 's|^\./||; s|\.test$||' | sort)
        [ ${#tests[@]} -gt 0 ] || { write_status incomplete '{"error": "no tests found"}'; exit 2; }
    fi
    # As TiDB's run-tests.sh (and scripts/integrationtest.sh): the expected results assume it.
    export TZ=Asia/Shanghai
    # ddl/index_modify turns tidb_ddl_enable_fast_reorg back on, and Go TiDB then refuses ADD INDEX
    # (8256 "no enough space") when the disk under its temp-dir has less than 10% free, which
    # changes what the later reads see. On Linux, give Go TiDB a temp-dir on tmpfs.
    cfg=$root/tools/ab/integrationtest.toml
    if [ -d /dev/shm ] && [ -w /dev/shm ]; then
        mkdir -p /dev/shm/weekly-integrationtest-tidb
        { echo 'temp-dir = "/dev/shm/weekly-integrationtest-tidb"'; cat "$cfg"; } >"$out/integrationtest-tidb.toml"
        cfg=$out/integrationtest-tidb.toml
    fi
    # The new stack runs what it can (fallback): the census counts what it ran (#260).
    ROUTE_TRACE=1 RS_EXTRA_ARGS=--new-stack=fallback LOAD_SBTEST=0 PLAYGROUND_EXTRA_CONFIG=$cfg start_cluster \
        || { write_status incomplete '{"error": "cluster setup failed"}'; exit 2; }
    # As scripts/integrationtest.sh: the ingest backfill refuses to run on a nearly full disk.
    mysql -h 127.0.0.1 -P 27000 -u root -e \
        "SET GLOBAL tidb_ddl_enable_fast_reorg = OFF; SET GLOBAL tidb_enable_dist_task = OFF" \
        >>"$out/$part-playground.log" 2>&1
    rc=0
    start=$(date +%s)
    # A time budget (IT_BUDGET seconds, default 40 min), so a slow runner reports what it ran as
    # incomplete instead of hitting the job's timeout; ab writes its results after every file.
    timeout "${IT_BUDGET:-2400}" "$ab" -a "$a" -b "$b" --b-status "127.0.0.1:$status_port" --tls off --timeout 60 \
        --out-dir "$out/ab-integrationtest" \
        integrationtest --dir "$dir" "${tests[@]}" >"$out/ab-integrationtest.log" 2>&1 || rc=$?
    seconds=$(( $(date +%s) - start ))
    # ab: 0 no mismatch, 1 mismatches, 2 could not run (or the cluster died midway), 3 census /
    # negative control failed (the gate itself: a failure); 124 timeout.
    if [ "$rc" = 3 ]; then rc=1; elif [ "$rc" -gt 2 ]; then rc=2; fi
    if [ ! -s "$out/ab-integrationtest/results.jsonl" ]; then
        echo "no statements compared" >&2
        [ "$rc" = 1 ] || rc=2
    fi
    commit=$(git -C "$dir" rev-parse HEAD 2>/dev/null || sed -n 's/^commit=//p' "$root/tidb-reference.lock")
    write_status "$(status_of $rc)" "{\"results\": \"ab-integrationtest/results.jsonl\", \"tidb_tag\": \"$tag\",
        \"tidb_commit\": \"$commit\", \"tests\": ${#tests[@]}, \"seconds\": $seconds, \"exit\": $rc}"
    exit "$rc"
    ;;
locks)
    start_cluster || { write_status incomplete '{"error": "cluster setup failed"}'; exit 2; }
    rc=0 rc_off=0 rc_fb=0
    worst() { if [ "$1" = 1 ] || [ "$rc" = 1 ]; then rc=1; elif [ "$1" != 0 ]; then rc=$1; fi; }
    python3 "$root/tools/ab/locks/mixed_locks.py" --lockgen "${LOCKGEN:?LOCKGEN}" --a "$a" --b "$b" \
        --a-status 127.0.0.1:33080 --b-status "127.0.0.1:$status_port" --pd "$pd" \
        --base-row 20001 --json "$out/locks-raw.json" >"$out/locks.log" 2>&1 || rc_off=$?
    # mixed_locks.py writes its JSON only after every case: none means its setup failed
    # (incomplete, not wrong results); fewer cases than expected is incomplete too.
    n_off=$(python3 -c "import json,sys; print(len(json.load(open(sys.argv[1]))))" "$out/locks-raw.json" 2>/dev/null || echo 0)
    if [ "$n_off" = 0 ]; then
        rc_off=2
    elif [ "$n_off" -lt "${LOCKS_EXPECTED:-18}" ] && [ "$rc_off" = 0 ]; then
        rc_off=2
    fi
    worst "$rc_off"
    # Side-by-side --new-stack=fallback (#612) using a disjoint row range (50001..).
    stop_rs
    n_fb=0
    if start_fallback; then
        python3 "$root/tools/ab/locks/mixed_locks.py" --lockgen "${LOCKGEN:?LOCKGEN}" --a "$a" --b "$bf" \
            --a-status 127.0.0.1:33080 --b-status "127.0.0.1:$fallback_status_port" --pd "$pd" \
            --base-row 50001 --json "$out/locks-fallback-raw.json" >"$out/locks-fallback.log" 2>&1 || rc_fb=$?
        n_fb=$(python3 -c "import json,sys; print(len(json.load(open(sys.argv[1]))))" "$out/locks-fallback-raw.json" 2>/dev/null || echo 0)
        if [ "$n_fb" = 0 ]; then
            rc_fb=2
        elif [ "$n_fb" -lt "${LOCKS_EXPECTED:-18}" ] && [ "$rc_fb" = 0 ]; then
            rc_fb=2
        fi
        worst "$rc_fb"
    else
        worst 2
    fi
    write_status "$(status_of $rc)" "{\"raw\": \"locks-raw.json\", \"fallback_raw\": \"locks-fallback-raw.json\",
        \"cases\": $n_off, \"fallback_cases\": $n_fb, \"exit\": $rc}"
    exit "$rc"
    ;;
*)
    sed -n '2,27p' "$0" >&2
    exit 2
    ;;
esac
