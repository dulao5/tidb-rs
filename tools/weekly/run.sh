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
#             --new-stack=fallback side by side, #612), B/A QPS ratio, p50 / p99 latency (sysbench
#             --histogram) and CPU per run; 1 TiKV
#   faults    tools/ab/faults/run.sh (--new-stack=off and --new-stack=fallback side by side, #612;
#             3 TiKV, its own cluster; needs passwordless sudo)
#   locks     tools/ab/locks/mixed_locks.py (--new-stack=off and --new-stack=fallback side by side,
#             #612; needs LOCKGEN=path to the lockgen binary); 1 TiKV
#   metrics   tools/ab/metrics/metrics_parity.py (#1007): one deterministic workload against Go TiDB
#             and tidb-rs, /metrics of both compared per family (presence, type, help, label
#             names, label values, deterministic counter deltas, histogram counts): Go against
#             itself (the harness self-check), then tidb-rs, then a tidb-rs with
#             --new-stack=strict on 27002 (the steps it supports); tools/ab/metrics/expected.json
#             lists the tolerated differences; 1 TiKV
#   tpch      TPC-H queries 1-22 (tools/weekly/tpch/queries.sql) on `tiup bench tpch prepare`
#             data (SF 1: tiup bench takes an integer scale factor): tidb-ab result comparison
#             and relative time (tpch_time.py) for --new-stack=off and --new-stack=fallback; then
#             the plan-digest comparison against --new-stack=strict (plan_match.py); 1 TiKV
#   tpcc      TPC-C read workload (`ab tpcc`, #626) on `scripts/tpcc-prepare.sh` data (W=1):
#             tidb-ab result comparison + classify.py across --new-stack=off, --new-stack=fallback,
#             and --new-stack=strict (with strict route metrics); each round's ab-tpcc*/latency.json has
#             the statement latency per transaction type (#722); 1 TiKV
#   integrationtest
#             TiDB's tests/integrationtest from the reference tree (tidb-reference.lock) through
#             `ab integrationtest` (hybrid mode: everything on Go TiDB, reads also on tidb-rs and
#             compared), with tools/ab/integrationtest.toml; 1 TiKV
#   tiflash   TPC-H queries 1-22 on a cluster with one TiFlash node, every TPC-H table with a
#             TiFlash replica (AVAILABLE = 1), Go's default session settings: Go's engine per query
#             (tikv / tiflash / mpp), then tidb-ab against --new-stack=fallback and
#             --new-stack=strict; tiflash_tpch.py reports per query what ran it on tidb-rs (new
#             stack, or the blocker: DEF.MPP, the deferred TiFlash / MPP block, another block,
#             prototype-rejected, pre-routing failure) and whether the rows equal Go's. The progress
#             number is the statements off the new stack; then EXPLAIN of every query on Go and
#             on the strict tidb-rs (tiflash_tpch.py explain; equal / differs / blocked:<block> /
#             prototype), with a Go-vs-Go self-check; tiflash-expected.json is a ratchet (RED
#             when a statement or an EXPLAIN gets worse or the total rises); 1 TiKV + 1 TiFlash
#
# Environment: TIDB_RS_BIN (tidb-server, default target/release/tidb-server), TIDB_AB_BIN
# (default target/release/ab), SYSBENCH_TIME (seconds per run, default 20),
# SYSBENCH_THREADS (default "1 8"), TPCC_WAREHOUSES (default 1), TPCC_REGIONS (default 4),
# TPCC_PER_TEMPLATE (default 50), IT_TIDB_DIR (an existing tests/integrationtest/t; default:
# the reference tree's), IT_TESTS (tests or prefixes for `ab integrationtest`; default: see the part),
# IT_BUDGET (seconds, default 2400), TIFLASH_WAIT (seconds the tiflash part waits for the TiFlash
# replicas, default 1200), IT_STATS_LEASE (tidb-rs's `[performance] stats-lease` in the
# integrationtest part, default 100ms), IT_ANALYZE_WAIT_MS (ab's wait after each ANALYZE on Go TiDB, about two of
# those leases, default 200), RS_STATUS_PORT (tidb-rs's status port, default 10081; the
# strict tidb-rs uses RS_STATUS_PORT + 1; the fallback tidb-rs uses RS_STATUS_PORT + 2).
#
# The tpch, tpcc and ab parts also write plan-match-<workload>.json and slowlog-match-<workload>.json:
# Go TiDB's and the strict tidb-rs's statements summaries and slow logs compared per SQL digest /
# field (plan_match.py, slowlog_match.py; RED when worse than plan-digest-expected.json or
# slowlog-expected.json; PLAN_EXPECTED and SLOWLOG_EXPECTED override the paths).
#
# The side-by-side parts (sysbench, faults, locks, tpch, tpcc) also write <part>-cpu.tsv (CPU
# seconds of Go TiDB and tidb-rs around each mode's round) and <part>-fallback-routes.txt
# (tidbrs_route_total of the fallback tidb-rs), and "modes" in their JSON (#706).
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
# WEEKLY_PORT_OFFSET / WEEKLY_TAG run a part locally next to another playground (another
# offset and tag); the tidb-rs ports below do not move.
port_offset=${WEEKLY_PORT_OFFSET:-23000}
go_port=$((4000 + port_offset)) go_status=127.0.0.1:$((10080 + port_offset))
a=127.0.0.1:$go_port b=127.0.0.1:27001 pd=127.0.0.1:$((2379 + port_offset))
status_port=${RS_STATUS_PORT:-10081}
# The strict and fallback tidb-rs instances for side-by-side comparisons (#612, #626).
bs=127.0.0.1:27002 strict_status_port=$((status_port + 1))
bf=127.0.0.1:27003 fallback_status_port=$((status_port + 2))
export PLAYGROUND_TAG=${WEEKLY_TAG:-weekly-$part} PLAYGROUND_OFFSET=$port_offset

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
    local pg_cfg=${PLAYGROUND_EXTRA_CONFIG:-}
    if [ "${FULL_STATS_INIT:-0}" = 1 ]; then
        local merged=$out/$part-go-tidb.toml
        : >"$merged"
        if [ -n "$pg_cfg" ]; then
            { cat "$pg_cfg"; echo; } >>"$merged"
        fi
        printf '[performance]\nlite-init-stats = false\nforce-init-stats = true\n' >>"$merged"
        pg_cfg=$merged
    fi
    "$root/scripts/playground.sh" start ${pg_cfg:+-c "$pg_cfg"} \
        >"$out/$part-playground.log" 2>&1 || return 2
    "$root/tools/tikv-patched.sh" --inspect-pd "$pd" >"$out/tikv-build.json" \
        2>>"$out/$part-playground.log" || return 2
    if [ "${LOAD_SBTEST:-1}" = 1 ]; then
        "$root/scripts/sysbench-prepare.sh" -P "$go_port" -t 1 -s 100000 -r 8 >>"$out/$part-playground.log" 2>&1 || return 2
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
# Sets tidb_slow_log_threshold = 0 in config because tidb-rs does not yet support
# `SET GLOBAL tidb_slow_log_threshold = 0` (slowlog_match.py still tries SET GLOBAL and reads
# back @@GLOBAL.tidb_slow_log_threshold to confirm 0), and loads stats fully at startup so
# Binary_plan estCost matches Go TiDB deterministically (#891). With --config, keep host and
# status-host on 127.0.0.1 as without it.
start_strict() {
    local strict_cfg=$out/$part-tidb-rs-strict.toml
    printf '[instance]\ntidb_slow_log_threshold = 0\n\n[performance]\nlite-init-stats = false\nforce-init-stats = true\n' >"$strict_cfg"
    TIDB_RS_NEW_STACK=strict "$bin" -P 27002 --status-port "$strict_status_port" --pd "$pd" \
        --config "$strict_cfg" --host 127.0.0.1 --status-host 127.0.0.1 \
        --auto-tls=false --route-trace --log-slow-query "$out/$part-tidb-rs-strict-slow.log" \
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

# The parts that run --new-stack=off and --new-stack=fallback side by side (sysbench, tpch, tpcc,
# faults, locks) keep each mode's outcome apart, so that a red fallback round does not hide a
# green off round, or the reverse (#706): the part's JSON has "modes": {"off": status,
# "fallback": status} next to the part's own (worse) status.
#
# fold <var> <exit code>: the worse of <var> and this exit code, into <var>; 1 and 3 (a wrong
# result, or the census / negative control failed) win over 2 (an error).
fold() {
    local cur=${!1}
    if [ "$2" = 1 ] || [ "$2" = 3 ] || [ "$cur" = 1 ]; then
        printf -v "$1" 1
    elif [ "$2" != 0 ]; then
        printf -v "$1" %s "$2"
    fi
}
modes_json() { echo "\"modes\": {\"off\": \"$(status_of "$1")\", \"fallback\": \"$(status_of "$2")\"}"; }

# process_cpu_seconds_total from a Prometheus text page on stdin (nothing when there is none).
cpu_seconds() { awk '/^process_cpu_seconds_total([[:space:]]|\{)/ { print $NF; exit }'; }
# cpu_line <mode> <server> <start|end> <seconds>: one row of <part>-cpu.tsv, the CPU seconds of
# Go TiDB and of tidb-rs at the start and the end of a mode's round (report.py: the CPU column).
cpu_line() { printf '%s\t%s\t%s\t%s\n' "$1" "$2" "$3" "${4:--}" >>"$out/$part-cpu.tsv"; }
# cpu_mark <mode> <start|end> <tidb-rs status host:port>: both servers of the 1-TiKV cluster.
cpu_mark() {
    cpu_line "$1" go "$2" "$(curl -fsS --max-time 3 "http://$go_status/metrics" 2>/dev/null | cpu_seconds)"
    cpu_line "$1" tidb-rs "$2" "$(curl -fsS --max-time 3 "http://$3/metrics" 2>/dev/null | cpu_seconds)"
}
# fallback_routes <tidb-rs status host:port>: tidbrs_route_total of the --new-stack=fallback
# tidb-rs at the end of its round (report.py: the share of statements that fell back to the PoC).
fallback_routes() {
    curl -fsS --max-time 3 "http://$1/metrics" 2>/dev/null | grep '^tidbrs_route_total' \
        >"$out/$part-fallback-routes.txt" || true
}

# The plan-digest match rate (specs/D14.2-stmtsummary/spec.md §2, tools/weekly/plan_match.py):
# after a workload ran on Go TiDB and on the strict tidb-rs, both statements summaries are read
# and the plan digests compared per SQL digest; plan-digest-expected.json is a ratchet.
plan_expected=${PLAN_EXPECTED:-$root/tools/weekly/plan-digest-expected.json}
plan_py() { python3 "$root/tools/weekly/plan_match.py" "$@" >>"$out/plan-match.log" 2>&1; }
# plan_snapshot <name> <strict host:port>: EXEC_COUNTs of both servers before a workload.
plan_snapshot() {
    plan_py snapshot --ep "$a" --json "$out/plan-before-$1-a.json" &&
        plan_py snapshot --ep "$2" --json "$out/plan-before-$1-b.json"
}
# plan_collect <workload> <strict host:port> <db | tidb-ab out-dir (absolute)> [snapshot]:
# plan-match-<workload>.json; the exit status of `plan_match.py collect` (1: worse than the
# expected file, 2: no comparison). With a tidb-ab out-dir, only the statements it sent to both
# servers (its results.jsonl) count, not its own reads on Go TiDB; otherwise the reads of <db>.
plan_collect() {
    local extra=()
    if [[ $3 == /* ]]; then extra+=(--sent "$3/results.jsonl"); else extra+=(--db "$3"); fi
    [ -n "${4:-}" ] && extra+=(--a-before "$out/plan-before-$4-a.json" --b-before "$out/plan-before-$4-b.json")
    plan_py collect --a "$a" --b "$2" --workload "$1" --part "$part" "${extra[@]}" \
        --expected "$plan_expected" --json "$out/plan-match-$1.json"
}

# Slow log and statements summary field-by-field comparison (specs/D14.2-stmtsummary/spec.md §5.6,
# tools/weekly/slowlog_match.py): sets tidb_slow_log_threshold=0 on both servers, slices both slow
# logs by byte offset per workload, pairs records by (Digest, SQL, Prepared), and compares fields
# plus statements_summary_history deltas against slowlog-expected.json.
slowlog_expected=${SLOWLOG_EXPECTED:-$root/tools/weekly/slowlog-expected.json}
slowlog_py() { python3 "$root/tools/weekly/slowlog_match.py" "$@" >>"$out/slowlog-match.log" 2>&1; }
slowlog_setup() {
    local extra=()
    [ -n "${2:-}" ] && extra+=(--db "$2")
    slowlog_py setup --a "$a" --b "$1" \
        --a-dir "${TIUP_HOME:-$HOME/.tiup}/data/$PLAYGROUND_TAG/tidb-0" \
        --b-file "$out/$part-tidb-rs-strict-slow.log" \
        "${extra[@]}" \
        --json "$out/slowlog-setup.json"
}
slowlog_snapshot() {
    local extra=()
    [ -n "${3:-}" ] && extra+=(--db "$3")
    slowlog_py snapshot --ep "$a" --setup "$out/slowlog-setup.json" --side a "${extra[@]}" \
        --json "$out/slowlog-before-$1-a.json" &&
        slowlog_py snapshot --ep "$2" --setup "$out/slowlog-setup.json" --side b "${extra[@]}" \
            --json "$out/slowlog-before-$1-b.json"
}
slowlog_collect() {
    local extra=()
    if [[ $3 == /* ]]; then extra+=(--sent "$3/results.jsonl"); else extra+=(--db "$3"); fi
    [ -n "${4:-}" ] && extra+=(--a-before "$out/slowlog-before-$4-a.json" --b-before "$out/slowlog-before-$4-b.json")
    [ -n "${5:-}" ] && extra+=(--queries "$5")
    slowlog_py collect --a "$a" --b "$2" --setup "$out/slowlog-setup.json" \
        --workload "$1" --part "$part" "${extra[@]}" \
        --expected "$slowlog_expected" --json "$out/slowlog-match-$1.json"
}

case $part in
ab)
    ROUTE_TRACE=1 FULL_STATS_INIT=1 start_cluster || { write_status incomplete '{"error": "cluster setup failed"}'; exit 2; }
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
        # The plan-digest and slow-log match rates of this workload: what both servers ran after the snapshot.
        plan_snapshot "$n" "$bs" || worst 2
        slowlog_snapshot "$n" "$bs" || worst 2
        "$ab" -a "$a" -b "$bs" --b-status "127.0.0.1:$strict_status_port" --census-layer workload-strict \
            -D sbtest --tls off --out-dir "$out/ab-strict-$n" "$@" \
            >"$out/ab-strict-$n.log" 2>&1; worst $?
        plan_collect "$n" "$bs" "$out/ab-strict-$n" "$n"; worst $?
        slowlog_collect "$n" "$bs" "$out/ab-strict-$n" "$n"; worst $?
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
        slowlog_setup "$bs" sbtest || worst 2
        plan_py reset --a "$a" || worst 2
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
    # The imported differential corpus (tools/ab/workloads/imported, #1006): first Go against Go
    # (the harness self-check: report.py makes any mismatch there RED), then against a tidb-rs
    # with --new-stack=fallback on 27003, where report.py makes RED only the mismatches that
    # imported-expected.json does not list. So ab's exit 1 (mismatches) is left to report.py
    # here; 2 and 3 (an error, the census or its negative control) count as in every other run.
    imported=ok imported_empty=()
    # imported_run <out-dir name> <ab args...>
    imported_run() {
        local n=$1 code=0
        shift
        "$ab" "$@" --out-dir "$out/$n" >"$out/$n.log" 2>&1 || code=$?
        if [ "$code" != 0 ] && [ "$code" != 1 ]; then
            imported=incomplete
            worst "$code"
        fi
        [ -s "$out/$n/results.jsonl" ] || imported_empty+=("$n")
    }
    imported_files=("$root"/tools/ab/workloads/imported/*.sql)
    for w in "${imported_files[@]}"; do
        n=ab-imported-selfcheck-$(basename "$w" .sql)
        imported_run "$n" -a "$a" -b "$a" -D sbtest --tls off file "$w"
        # Go against Go has no tidb-rs route to count: its census stays out of the coverage census.
        [ -f "$out/$n/census-summary.tsv" ] && mv "$out/$n/census-summary.tsv" "$out/$n/census-summary-selfcheck.tsv"
    done
    if ROUTE_TRACE=1 start_fallback; then
        for w in "${imported_files[@]}"; do
            imported_run "ab-imported-$(basename "$w" .sql)" -a "$a" -b "$bf" \
                --b-status "127.0.0.1:$fallback_status_port" --census-layer imported-fallback \
                -D sbtest --tls off file "$w"
        done
        stop_fallback
    else
        imported=incomplete
        worst 2
    fi
    if [ ${#imported_empty[@]} -gt 0 ]; then
        echo "no statements compared: ${imported_empty[*]}" >&2
        imported=incomplete
        worst 2
    fi
    write_status "$(status_of $rc)" "{\"classified\": \"ab-classified.json\", \"empty_workloads\": \"${empty[*]}\",
        \"strict\": \"$strict\", \"strict_classified\": \"ab-strict-classified.json\",
        \"imported\": \"$imported\", \"imported_empty\": \"${imported_empty[*]}\", \"exit\": $rc}"
    exit "$rc"
    ;;
sysbench)
    start_cluster || { write_status incomplete '{"error": "cluster setup failed"}'; exit 2; }
    rc=0 rc_off=0 rc_fb=0
    # -A / -B: each server's CPU seconds per run (scripts/sysbench-run.sh); --histogram: sysbench's
    # own latency histogram in the raw output, for p50 / p99 of every workload.
    sb=(-T "${SYSBENCH_THREADS:-1 8}" -d "${SYSBENCH_TIME:-20}" -x --histogram=on -A "$go_status")
    cpu_mark off start "127.0.0.1:$status_port"
    for w in oltp_point_select oltp_read_only; do
        "$root/scripts/sysbench-run.sh" compare -a "$a" -b "$b" -W "$w" -o "$out/sysbench-$w" \
            "${sb[@]}" -B "127.0.0.1:$status_port" >"$out/sysbench-$w.log" 2>&1 || rc_off=2
    done
    cpu_mark off end "127.0.0.1:$status_port"
    # Side-by-side --new-stack=fallback (#612): stop the off instance first so they never compete
    # for CPU or RAM on the runner.
    stop_rs
    if start_fallback; then
        cpu_mark fallback start "127.0.0.1:$fallback_status_port"
        for w in oltp_point_select oltp_read_only; do
            "$root/scripts/sysbench-run.sh" compare -a "$a" -b "$bf" -W "$w" -o "$out/sysbench-fallback-$w" \
                "${sb[@]}" -B "127.0.0.1:$fallback_status_port" >"$out/sysbench-fallback-$w.log" 2>&1 || rc_fb=2
        done
        cpu_mark fallback end "127.0.0.1:$fallback_status_port"
        fallback_routes "127.0.0.1:$fallback_status_port"
    else
        rc_fb=2
    fi
    # Rows of scripts/sysbench-run.sh's <stamp>-compare.txt, read by their header ("endpoint thr
    # QPS avg_ms p95_ms cpu_s cpu_us/q errors status raw_output"; before the CPU columns there
    # were none).
    python3 - "$out" "$rc_off" "$rc_fb" "${SYSBENCH_THREADS:-1 8}" <<'EOF' || rc=$?
import glob, json, os, re, sys
out, rc_off, rc_fb, threads = sys.argv[1], int(sys.argv[2]), int(sys.argv[3]), sys.argv[4].replace(",", " ").split()
# sysbench --histogram: "<value ms> |<stars> <count>" per non-empty bucket.
HIST = re.compile(r"^\s*([0-9]+(?:\.[0-9]+)?)\s+\|\**\s+([0-9]+)\s*$")
def percentiles(path):
    try:
        with open(path) as f:
            buckets = sorted((float(m.group(1)), int(m.group(2))) for m in map(HIST.match, f) if m)
    except OSError:
        return {}
    total, res = sum(n for _, n in buckets), {}
    for name, q in (("p50_ms", 0.50), ("p99_ms", 0.99)):
        acc = 0
        for v, n in buckets:
            acc += n
            if total and acc >= q * total:
                res[name] = f"{v:.3f}"
                break
    return res
def collect(prefix):
    res = {}
    for w in ("oltp_point_select", "oltp_read_only"):
        rows = {}
        for f in glob.glob(f"{out}/{prefix}-{w}/*-compare.txt"):
            lines = open(f).read().splitlines()
            if not lines:
                continue
            col = {name: i for i, name in enumerate(lines[0].split())}
            for line in lines[1:]:
                c = line.split()
                if len(c) < len(col):
                    continue
                get = lambda name: c[col[name]] if name in col else None
                side = {"qps": get("QPS"), "avg_ms": get("avg_ms"), "p95_ms": get("p95_ms"),
                        "errors": get("errors"), "status": get("status")}
                for name, key in (("cpu_s", "cpu_s"), ("cpu_us/q", "cpu_us_q")):
                    if get(name) not in (None, "-"):
                        side[key] = get(name)
                if get("raw_output"):
                    side.update(percentiles(get("raw_output")))
                rows.setdefault(c[col["thr"]], {})[c[0][0]] = side
        res[w] = rows
    return res
def mode_status(res, rc, label):
    bad = any(s.get("status") != "ok" or s.get("errors") not in ("0", None)
              for rows in res.values() for t in rows.values() for s in t.values())
    # Every workload x thread count needs a result on both sides; anything less is incomplete.
    missing = [f"{label}{w} t{t} {side}" for w in res for t in threads for side in "AB"
               if side not in res[w].get(t, {})]
    return ("fail" if bad else ("incomplete" if rc or missing else "ok")), missing
res = collect("sysbench")
fb_res = collect("sysbench-fallback")
st_off, miss_off = mode_status(res, rc_off, "")
st_fb, miss_fb = mode_status(fb_res, rc_fb, "fallback/")
status = "fail" if "fail" in (st_off, st_fb) else ("incomplete" if "incomplete" in (st_off, st_fb) else "ok")
doc = {"part": "sysbench", "status": status, "missing": miss_off + miss_fb, "results": res,
       "fallback_results": fb_res, "modes": {"off": st_off, "fallback": st_fb}}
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
    # CPU seconds and routes from the /metrics snapshots tools/ab/faults/run.sh takes around
    # faults.py (FAULTS_METRICS_DIR); the cluster and tidb-rs are its own.
    faults_metrics() {
        local when server
        for when in start end; do
            for server in go tidb-rs; do
                cpu_line "$1" "$server" "$when" "$(cpu_seconds 2>/dev/null <"$2/$when-$server.prom")"
            done
        done
    }
    (cd "$root" && TIDB_RS_NEW_STACK=off FAULTS_LOG_DIR="$out/logs" FAULTS_TIKV_INFO="$out/tikv-build.json" \
        FAULTS_METRICS_DIR="$out/metrics-off" tools/ab/faults/run.sh -b "$bin" -j "$out/faults-raw.json") \
        >"$out/faults.log" 2>&1 || rc_off=$?
    cp /tmp/tidb-rs-playground/maya-faults.log "$out/logs/playground.log" 2>/dev/null || true
    if [ ! -f "$out/faults-raw.json" ]; then
        # No results at all: the cluster or tidb-rs did not come up. Incomplete, not a failure.
        rc_off=2
    fi
    worst "$rc_off"
    faults_metrics off "$out/metrics-off"
    # Side-by-side --new-stack=fallback (#612) on a fresh 3-TiKV cluster.
    (cd "$root" && TIDB_RS_NEW_STACK=fallback FAULTS_LOG_DIR="$out/logs-fallback" \
        FAULTS_METRICS_DIR="$out/metrics-fallback" tools/ab/faults/run.sh -b "$bin" -j "$out/faults-fallback-raw.json") \
        >"$out/faults-fallback.log" 2>&1 || rc_fb=$?
    cp /tmp/tidb-rs-playground/maya-faults.log "$out/logs-fallback/playground.log" 2>/dev/null || true
    if [ ! -f "$out/faults-fallback-raw.json" ]; then
        rc_fb=2
    fi
    worst "$rc_fb"
    faults_metrics fallback "$out/metrics-fallback"
    grep '^tidbrs_route_total' "$out/metrics-fallback/end-tidb-rs.prom" >"$out/$part-fallback-routes.txt" 2>/dev/null || true
    write_status "$(status_of $rc)" "{\"raw\": \"faults-raw.json\", \"fallback_raw\": \"faults-fallback-raw.json\",
        \"off_exit\": $rc_off, \"fallback_exit\": $rc_fb, $(modes_json "$rc_off" "$rc_fb"), \"exit\": $rc}"
    exit "$rc"
    ;;
tpch)
    ROUTE_TRACE=1 LOAD_SBTEST=0 FULL_STATS_INIT=1 PLAYGROUND_EXTRA_CONFIG=$root/tools/weekly/tpch/tidb.toml start_cluster || { write_status incomplete '{"error": "cluster setup failed"}'; exit 2; }
    tiup bench tpch --sf "${TPCH_SF:-1}" -H 127.0.0.1 -P "$go_port" -D tpch -T 4 prepare --analyze --dropdata \
        >"$out/tpch-prepare.log" 2>&1 || { write_status incomplete '{"error": "tpch prepare failed"}'; exit 2; }
    rc=0 rc_off=0 rc_fb=0 mode=off
    worst() {
        if [ "$1" = 1 ] || [ "$1" = 3 ] || [ "$rc" = 1 ]; then rc=1; elif [ "$1" != 0 ]; then rc=$1; fi
        fold "rc_$mode" "$1"
    }
    cpu_mark off start "127.0.0.1:$status_port"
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
    cpu_mark off end "127.0.0.1:$status_port"
    # Side-by-side --new-stack=fallback (#612).
    stop_rs
    mode=fb
    if ROUTE_TRACE=1 start_fallback; then
        cpu_mark fallback start "127.0.0.1:$fallback_status_port"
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
        cpu_mark fallback end "127.0.0.1:$fallback_status_port"
        fallback_routes "127.0.0.1:$fallback_status_port"
    else
        worst 2
    fi
    # The plan-digest match rate: the 22 queries once on Go TiDB (its statements summary cleared
    # first) and on a --new-stack=strict tidb-rs (text protocol), then both summaries compared.
    stop_fallback
    # shellcheck disable=SC2034
    rc_strict=0 mode=strict
    if start_strict; then
        slowlog_setup "$bs" tpch || worst 2
        plan_py reset --a "$a" || worst 2
        slowlog_snapshot tpch "$bs" tpch || worst 2
        plan_py tpch --a "$a" --b "$bs" --db tpch --queries "$root/tools/weekly/tpch/queries.sql" \
            --json "$out/plan-tpch-run.json" || worst 2
        plan_collect tpch "$bs" tpch; worst $?
        slowlog_collect tpch "$bs" tpch tpch "$root/tools/weekly/tpch/queries.sql"; worst $?
    else
        worst 2
    fi
    write_status "$(status_of $rc)" "{\"classified\": \"tpch-classified.json\", \"time\": \"tpch-time.json\",
        \"fallback_classified\": \"tpch-fallback-classified.json\", \"fallback_time\": \"tpch-fallback-time.json\",
        \"plan_match\": \"plan-match-tpch.json\", \"slowlog_match\": \"slowlog-match-tpch.json\", $(modes_json "$rc_off" "$rc_fb"), \"exit\": $rc}"
    exit "$rc"
    ;;
tpcc)
    ROUTE_TRACE=1 LOAD_SBTEST=0 FULL_STATS_INIT=1 start_cluster || { write_status incomplete '{"error": "cluster setup failed"}'; exit 2; }
    "$root/scripts/tpcc-prepare.sh" -P "$go_port" -w "${TPCC_WAREHOUSES:-1}" -r "${TPCC_REGIONS:-4}" \
        >"$out/tpcc-prepare.log" 2>&1 || { write_status incomplete '{"error": "tpcc prepare failed"}'; exit 2; }
    # rc_strict: the strict round's, folded by worst() through rc_$mode like the other two.
    # shellcheck disable=SC2034
    rc=0 rc_off=0 rc_fb=0 rc_strict=0 mode=off
    worst() {
        if [ "$1" = 1 ] || [ "$1" = 3 ] || [ "$rc" = 1 ]; then rc=1; elif [ "$1" != 0 ]; then rc=$1; fi
        fold "rc_$mode" "$1"
    }
    tpcc_n=${TPCC_PER_TEMPLATE:-50}
    # 1. --new-stack=off (baseline prototype comparison, census layer tpcc).
    cpu_mark off start "127.0.0.1:$status_port"
    "$ab" -a "$a" -b "$b" --b-status "127.0.0.1:$status_port" --census-layer tpcc -D tpcc --tls off \
        --out-dir "$out/ab-tpcc" tpcc -n "$tpcc_n" >"$out/ab-tpcc.log" 2>&1; worst $?
    if [ ! -s "$out/ab-tpcc/results.jsonl" ]; then
        echo "no TPC-C statements compared (off)" >&2
        worst 2
    fi
    python3 "$root/tools/weekly/classify.py" --a "$a" --db tpcc --results "$out/ab-tpcc/results.jsonl" \
        --json "$out/tpcc-classified.json" || worst 2
    cpu_mark off end "127.0.0.1:$status_port"
    # 2. --new-stack=fallback (#612 side-by-side with off, census layer tpcc-fallback).
    stop_rs
    fallback=ok mode=fb
    if ROUTE_TRACE=1 start_fallback; then
        cpu_mark fallback start "127.0.0.1:$fallback_status_port"
        "$ab" -a "$a" -b "$bf" --b-status "127.0.0.1:$fallback_status_port" --census-layer tpcc-fallback -D tpcc --tls off \
            --out-dir "$out/ab-tpcc-fallback" tpcc -n "$tpcc_n" >"$out/ab-tpcc-fallback.log" 2>&1; worst $?
        if [ ! -s "$out/ab-tpcc-fallback/results.jsonl" ]; then
            echo "no TPC-C statements compared (fallback)" >&2
            fallback=incomplete
            worst 2
        fi
        python3 "$root/tools/weekly/classify.py" --a "$a" --db tpcc --results "$out/ab-tpcc-fallback/results.jsonl" \
            --json "$out/tpcc-fallback-classified.json" || { fallback=incomplete; worst 2; }
        cpu_mark fallback end "127.0.0.1:$fallback_status_port"
        fallback_routes "127.0.0.1:$fallback_status_port"
    else
        fallback=incomplete
        worst 2
    fi
    # 3. --new-stack=strict (C5 new-stack progress tracking, census layer tpcc-strict).
    stop_fallback
    strict=ok mode=strict
    if start_strict; then
        # The plan-digest and slow-log match rates of this round: warm stats on both servers, then clear Go's summary.
        slowlog_setup "$bs" tpcc || worst 2
        plan_py reset --a "$a" || worst 2
        slowlog_snapshot tpcc "$bs" || worst 2
        "$ab" -a "$a" -b "$bs" --b-status "127.0.0.1:$strict_status_port" --census-layer tpcc-strict -D tpcc --tls off \
            --out-dir "$out/ab-tpcc-strict" tpcc -n "$tpcc_n" >"$out/ab-tpcc-strict.log" 2>&1; worst $?
        plan_collect tpcc "$bs" "$out/ab-tpcc-strict"; worst $?
        slowlog_collect tpcc "$bs" "$out/ab-tpcc-strict" tpcc; worst $?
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
        \"strict_classified\": \"tpcc-strict-classified.json\", $(modes_json "$rc_off" "$rc_fb"), \"exit\": $rc}"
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
    # ANALYZE runs on Go TiDB only, and tidb-rs loads the new statistics once per stats lease
    # (`[performance] stats-lease`, 3 s by default): a short lease in tidb-rs's config file, and
    # ab waits about two of them after each ANALYZE, so the reads that follow do not see pseudo
    # statistics on tidb-rs (#811). Both sides also set `lite-init-stats = false` (Go via
    # tools/ab/integrationtest.toml) so PKIsHandle columns and indexes load eagerly on ANALYZE
    # rather than racing PseudoTable / async histogram loading (#918). With --config, tidb-rs
    # takes host and status host from the file (default 0.0.0.0): keep them on 127.0.0.1 as
    # without it.
    rs_cfg=$out/integrationtest-tidb-rs.toml
    printf '[performance]\nstats-lease = "%s"\nlite-init-stats = false\n' "${IT_STATS_LEASE:-100ms}" >"$rs_cfg"
    it_analyze_wait_ms=${IT_ANALYZE_WAIT_MS:-200}
    ROUTE_TRACE=1 RS_EXTRA_ARGS="--new-stack=fallback --config $rs_cfg --host 127.0.0.1 --status-host 127.0.0.1" LOAD_SBTEST=0 PLAYGROUND_EXTRA_CONFIG=$cfg start_cluster \
        || { write_status incomplete '{"error": "cluster setup failed"}'; exit 2; }
    # As scripts/integrationtest.sh: the ingest backfill refuses to run on a nearly full disk.
    mysql -h 127.0.0.1 -P "$go_port" -u root -e \
        "SET GLOBAL tidb_ddl_enable_fast_reorg = OFF; SET GLOBAL tidb_enable_dist_task = OFF" \
        >>"$out/$part-playground.log" 2>&1
    rc=0
    start=$(date +%s)
    # A time budget (IT_BUDGET seconds, default 40 min), so a slow runner reports what it ran as
    # incomplete instead of hitting the job's timeout; ab writes its results after every file.
    timeout "${IT_BUDGET:-2400}" "$ab" -a "$a" -b "$b" --b-status "127.0.0.1:$status_port" --tls off --timeout 60 \
        --out-dir "$out/ab-integrationtest" \
        integrationtest --dir "$dir" --analyze-wait-ms "$it_analyze_wait_ms" "${tests[@]}" \
        >"$out/ab-integrationtest.log" 2>&1 || rc=$?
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
    cpu_mark off start "127.0.0.1:$status_port"
    python3 "$root/tools/ab/locks/mixed_locks.py" --lockgen "${LOCKGEN:?LOCKGEN}" --a "$a" --b "$b" \
        --a-status "$go_status" --b-status "127.0.0.1:$status_port" --pd "$pd" \
        --base-row 20001 --json "$out/locks-raw.json" >"$out/locks.log" 2>&1 || rc_off=$?
    cpu_mark off end "127.0.0.1:$status_port"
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
        cpu_mark fallback start "127.0.0.1:$fallback_status_port"
        python3 "$root/tools/ab/locks/mixed_locks.py" --lockgen "${LOCKGEN:?LOCKGEN}" --a "$a" --b "$bf" \
            --a-status "$go_status" --b-status "127.0.0.1:$fallback_status_port" --pd "$pd" \
            --base-row 50001 --json "$out/locks-fallback-raw.json" >"$out/locks-fallback.log" 2>&1 || rc_fb=$?
        cpu_mark fallback end "127.0.0.1:$fallback_status_port"
        fallback_routes "127.0.0.1:$fallback_status_port"
        n_fb=$(python3 -c "import json,sys; print(len(json.load(open(sys.argv[1]))))" "$out/locks-fallback-raw.json" 2>/dev/null || echo 0)
        if [ "$n_fb" = 0 ]; then
            rc_fb=2
        elif [ "$n_fb" -lt "${LOCKS_EXPECTED:-18}" ] && [ "$rc_fb" = 0 ]; then
            rc_fb=2
        fi
        worst "$rc_fb"
    else
        rc_fb=2
        worst 2
    fi
    write_status "$(status_of $rc)" "{\"raw\": \"locks-raw.json\", \"fallback_raw\": \"locks-fallback-raw.json\",
        \"cases\": $n_off, \"fallback_cases\": $n_fb, $(modes_json "$rc_off" "$rc_fb"), \"exit\": $rc}"
    exit "$rc"
    ;;
metrics)
    start_cluster || { write_status incomplete '{"error": "cluster setup failed"}'; exit 2; }
    # The strict tidb-rs without start_strict's config: that one sets tidb_slow_log_threshold = 0,
    # which would make every statement a slow query; this part compares the slow-query metrics
    # at the 300 ms default on both sides.
    strict=()
    TIDB_RS_NEW_STACK=strict "$bin" -P 27002 --status-port "$strict_status_port" --pd "$pd" --auto-tls=false \
        >"$out/$part-tidb-rs-strict.log" 2>&1 &
    strict_pid=$!
    for _ in $(seq 120); do
        # Not `select 1`: strict mode answers that VS1 candidate with 1235 until the new stack runs it.
        if mysql -h 127.0.0.1 -P 27002 -u root -N -e 'set names utf8mb4' >/dev/null 2>&1; then
            strict=(--b-strict "$bs" --b-strict-status "127.0.0.1:$strict_status_port")
            break
        fi
        sleep 0.5
    done
    rc=0
    python3 "$root/tools/ab/metrics/metrics_parity.py" --a "$a" --a-status "$go_status" \
        --b "$b" --b-status "127.0.0.1:$status_port" "${strict[@]}" \
        --expected "$root/tools/ab/metrics/expected.json" --json "$out/metrics-raw.json" \
        --dump-dir "$out/metrics-pages" >"$out/metrics.log" 2>&1 || rc=$?
    # 1: a difference expected.json does not list; 2 (or anything else): incomplete.
    [ "$rc" = 0 ] || [ "$rc" = 1 ] || rc=2
    [ -f "$out/metrics-raw.json" ] || rc=2
    if [ "${#strict[@]}" = 0 ]; then
        echo "tidb-rs --new-stack=strict did not come up: no strict round" >>"$out/metrics.log"
        [ "$rc" = 1 ] || rc=2
    fi
    write_status "$(status_of $rc)" "{\"raw\": \"metrics-raw.json\", \"strict_round\": $([ "${#strict[@]}" = 0 ] && echo false || echo true), \"exit\": $rc}"
    exit "$rc"
    ;;
tiflash)
    # TiFlash v8.5.8 next to the patched TiKV; the TPC-H data of the tpch part, with a TiFlash
    # replica on every table. Go TiDB keeps its default session settings (tidb_allow_mpp,
    # tidb_isolation_read_engines): whether it picks TiFlash / MPP is recorded, not forced.
    PLAYGROUND_TIFLASH=1 ROUTE_TRACE=1 LOAD_SBTEST=0 start_cluster \
        || { write_status incomplete '{"error": "cluster setup failed"}'; exit 2; }
    stop_rs
    tiup bench tpch --sf "${TPCH_SF:-1}" -H 127.0.0.1 -P "$go_port" -D tpch -T 4 prepare --analyze --dropdata \
        >"$out/tiflash-prepare.log" 2>&1 || { write_status incomplete '{"error": "tpch prepare failed"}'; exit 2; }
    python3 "$root/tools/weekly/tiflash_tpch.py" replicas --a "$a" --db tpch --wait "${TIFLASH_WAIT:-1200}" \
        >>"$out/tiflash-prepare.log" 2>&1 \
        || { write_status incomplete '{"error": "TiFlash replicas not available"}'; exit 2; }
    queries=$root/tools/weekly/tpch/queries.sql
    rc=0
    worst() { if [ "$1" = 1 ] || [ "$1" = 3 ] || [ "$rc" = 1 ]; then rc=1; elif [ "$1" != 0 ]; then rc=$1; fi; }
    python3 "$root/tools/weekly/tiflash_tpch.py" engines --a "$a" --db tpch --queries "$queries" \
        --json "$out/tiflash-go-engines.json" >"$out/tiflash-go-engines.log" 2>&1 || worst 2
    # The Go-vs-Go EXPLAIN self-check (spec DEF.MPP §6.1): the comparison of step 3 run against
    # Go TiDB itself; every query must be equal (exit 1 otherwise: the report's ratchet makes it
    # RED), or the comparison is not stable.
    python3 "$root/tools/weekly/tiflash_tpch.py" explain --a "$a" --db tpch --queries "$queries" \
        --json "$out/tiflash-explain-self.json" >"$out/tiflash-explain-self.log" 2>&1
    case $? in 0|1) ;; *) worst 2 ;; esac
    # 1. --new-stack=fallback: a DEF.MPP stub sends the statement to the PoC (census reason DEF.MPP).
    if ROUTE_TRACE=1 start_fallback; then
        "$ab" -a "$a" -b "$bf" --b-status "127.0.0.1:$fallback_status_port" --census-layer tiflash-fallback \
            -D tpch --tls off --timeout 600 --out-dir "$out/ab-tiflash-fallback" \
            file "$queries" >"$out/ab-tiflash-fallback.log" 2>&1; worst $?
        fallback_routes "127.0.0.1:$fallback_status_port"
        stop_fallback
    else
        worst 2
    fi
    # 2. --new-stack=strict: the same statements answer 1235 (`unsupported`, not a failure).
    if start_strict; then
        "$ab" -a "$a" -b "$bs" --b-status "127.0.0.1:$strict_status_port" --census-layer tiflash-strict \
            -D tpch --tls off --timeout 600 --out-dir "$out/ab-tiflash-strict" \
            file "$queries" >"$out/ab-tiflash-strict.log" 2>&1; worst $?
        curl -sf "http://127.0.0.1:$strict_status_port/metrics" | grep '^tidbrs_route_total' \
            >"$out/tiflash-strict-routes.txt" || worst 2
        # 3. EXPLAIN of every query on Go TiDB and on the strict tidb-rs, whole rows (spec DEF.MPP
        # §6.1): per query equal / differs / blocked:<block> / prototype (its route trace).
        python3 "$root/tools/weekly/tiflash_tpch.py" explain --a "$a" --b "$bs" \
            --b-status "127.0.0.1:$strict_status_port" --db tpch --queries "$queries" \
            --json "$out/tiflash-explain.json" >"$out/tiflash-explain.log" 2>&1 || worst 2
    else
        worst 2
    fi
    python3 "$root/tools/weekly/tiflash_tpch.py" report --queries "$queries" \
        --engines "$out/tiflash-go-engines.json" --fallback "$out/ab-tiflash-fallback" \
        --strict "$out/ab-tiflash-strict" --expected "$root/tools/weekly/tiflash-expected.json" \
        --explain "$out/tiflash-explain.json" --explain-self "$out/tiflash-explain-self.json" \
        --json "$out/tiflash-queries.json" >"$out/tiflash-queries.md" 2>"$out/tiflash-queries.log"
    # 1: a statement or an EXPLAIN got worse than tiflash-expected.json, the total rose, or the
    # Go-vs-Go EXPLAIN self-check was not all equal (RED).
    gate=$?
    if [ "$gate" = 1 ]; then worst 1; elif [ "$gate" != 0 ]; then worst 2; fi
    # The progress number: statements off the new stack (mpp_fallbacks: its DEF.MPP line).
    nn=$(python3 -c "import json,sys; r=json.load(open(sys.argv[1])); print(json.dumps(r['not_new_stack']), json.dumps(r['mpp_fallbacks']), json.dumps(r.get('explain_equal')))" \
        "$out/tiflash-queries.json" 2>/dev/null) || nn="null null null"
    read -r not_new mpp explain_equal <<<"$nn"
    [ "$not_new" = null ] && worst 2
    write_status "$(status_of "$rc")" "{\"queries\": \"tiflash-queries.json\", \"not_new_stack\": $not_new,
        \"mpp_fallbacks\": $mpp, \"explain_equal\": $explain_equal, \"exit\": $rc}"
    exit "$rc"
    ;;
*)
    sed -n '2,46p' "$0" >&2
    exit 2
    ;;
esac
