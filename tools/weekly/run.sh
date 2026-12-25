#!/usr/bin/env bash
# One part of the weekly / nightly build (#128): runs it against a fresh tiup playground and
# writes <out>/<part>.json (+ logs) for tools/weekly/report.py.
#
#   tools/weekly/run.sh <part> <out-dir>
#
# Every part runs tidb-rs in one mode, --new-stack=strict: the ported stack answers a statement
# or refuses it with 1235 (`unsupported`). Parts:
#   ab        tidb-ab result comparison (sysbench statements + tools/ab/workloads/*.sql), with
#             per-operator agreement (classify.py), the plan-digest and slow-log comparisons and
#             the routing metrics; then the imported corpus (tools/ab/workloads/imported/*.sql),
#             Go against Go (the harness self-check) and against tidb-rs; 1 TiKV
#   sysbench  oltp_point_select and oltp_read_only on Go TiDB then tidb-rs, B/A QPS ratio,
#             p50 / p99 latency (sysbench --histogram) and CPU per run; 1 TiKV
#   faults    tools/ab/faults/run.sh (3 TiKV, its own cluster; needs passwordless sudo)
#   locks     tools/ab/locks/mixed_locks.py (needs LOCKGEN=path to the lockgen binary); 1 TiKV
#   metrics   tools/ab/metrics/metrics_parity.py (#1007): one deterministic workload against Go TiDB
#             and tidb-rs, /metrics of both compared per family (presence, type, help, label
#             names, label values, deterministic counter deltas, histogram counts): Go against
#             itself (the harness self-check), then tidb-rs (the steps it supports);
#             tools/ab/metrics/expected.json lists the tolerated differences; 1 TiKV
#   tpch      TPC-H queries 1-22 (tools/weekly/tpch/queries.sql) on `tiup bench tpch prepare`
#             data (SF 1: tiup bench takes an integer scale factor): tidb-ab result comparison
#             and relative time (tpch_time.py), then the plan-digest and slow-log comparisons on a
#             restarted tidb-rs; 1 TiKV
#   tpcc      TPC-C read workload (`ab tpcc`, #626) on `scripts/tpcc-prepare.sh` data (W=1):
#             tidb-ab result comparison + classify.py, the plan-digest and slow-log comparisons;
#             ab-tpcc-strict/latency.json has the statement latency per transaction type (#722);
#             1 TiKV
#   integrationtest
#             TiDB's tests/integrationtest from the reference tree (tidb-reference.lock) through
#             `ab integrationtest` (hybrid mode: everything on Go TiDB, reads also on tidb-rs and
#             compared), with tools/ab/integrationtest.toml; 1 TiKV
#   tiflash   TPC-H queries 1-22 on a cluster with one TiFlash node, every TPC-H table with a
#             TiFlash replica (AVAILABLE = 1), Go's default session settings: Go's engine per query
#             (tikv / tiflash / mpp), then tidb-ab; tiflash_tpch.py reports per query what ran it on
#             tidb-rs (new stack, or the blocker: DEF.MPP, the deferred TiFlash / MPP block, another
#             block, prototype-rejected, pre-routing failure) and whether the rows equal Go's. The
#             progress number is the statements off the new stack; then EXPLAIN of every query on Go
#             and on tidb-rs (tiflash_tpch.py explain; equal / differs / blocked:<block> /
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
# those leases, default 200), RS_STATUS_PORT (tidb-rs's status port, default 10081).
#
# The tpch, tpcc and ab parts also write plan-match-<workload>.json and slowlog-match-<workload>.json:
# Go TiDB's and tidb-rs's statements summaries and slow logs compared per SQL digest /
# field (plan_match.py, slowlog_match.py; RED when worse than plan-digest-expected.json or
# slowlog-expected.json; PLAN_EXPECTED and SLOWLOG_EXPECTED override the paths).
#
# Every part writes <part>-strict-routes.txt (tidbrs_route_total of its tidb-rs: how many statements
# reached the prototype, engine="poc"); sysbench, faults, locks, tpch and tpcc also <part>-cpu.tsv
# (CPU seconds of Go TiDB and tidb-rs around the round).
#
# Every tidb-ab run writes a coverage census (census-summary.tsv in its out-dir; tidb-rs runs with
# --route-trace, docs/testing/coverage-census.md); ab exits 3 when the census is incomplete or
# its negative control passed, which fails the part like a wrong result.
#
# Exit status: the part's own (0 ok, 1 wrong results / new inconsistencies / gate failed,
# 2 incomplete); the JSON carries the same as "status".
set -uo pipefail
# The environment variable overrides --new-stack (crates/poc/server/src/main.rs).
unset TIDB_RS_NEW_STACK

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
b_status=127.0.0.1:$status_port
export PLAYGROUND_TAG=${WEEKLY_TAG:-weekly-$part} PLAYGROUND_OFFSET=$port_offset

rs_pid=
stop_rs() {
    if [ -n "$rs_pid" ]; then
        kill "$rs_pid" 2>/dev/null || true
        wait "$rs_pid" 2>/dev/null || true
        rs_pid=
    fi
}
cleanup() {
    stop_rs
    "$root/scripts/playground.sh" clean >/dev/null 2>&1 || true
}

# Cluster and data (sbtest1, 100k rows, 8 regions).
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
}

# start_rs [tidb-server args...]: tidb-rs on 27001. No tracing or logging flags of its own: the
# performance parts must not get --route-trace (a process-wide lock per statement) or a slow log.
start_rs() {
    "$bin" -P 27001 --status-port "$status_port" --pd "$pd" --auto-tls=false --new-stack=strict "$@" \
        >>"$out/$part-tidb-rs.log" 2>&1 &
    rs_pid=$!
    for _ in $(seq 120); do
        mysql -h 127.0.0.1 -P 27001 -u root -N -e 'set names utf8mb4' >/dev/null 2>&1 && return 0
        sleep 0.5
    done
    echo "tidb-rs did not come up" >&2
    return 2
}
# start_traced_rs: start_rs for the parts that take a census and compare plans, EXPLAIN or slow
# logs. Loads stats fully at startup so Binary_plan estCost matches Go TiDB deterministically (#891);
# slowlog_match.py configures `SET GLOBAL tidb_slow_log_threshold = 0` at runtime (#890). With
# --config, keep host and status-host on 127.0.0.1 as without it.
slow_log=$out/$part-tidb-rs-slow.log
start_traced_rs() {
    local cfg=$out/$part-tidb-rs.toml
    printf '[performance]\nlite-init-stats = false\nforce-init-stats = true\n' >"$cfg"
    start_rs --config "$cfg" --host 127.0.0.1 --status-host 127.0.0.1 \
        --route-trace --log-slow-query "$slow_log"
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
# "new_stack": the round's mode; report.py compares a round only with an earlier one that has it.
json.dump({"part": path.rsplit("/", 1)[-1][:-5], "status": status, "new_stack": "strict", **extra, **details},
          open(path, "w"), indent=1)
EOF
}

status_of() { case $1 in 0) echo ok ;; 1) echo fail ;; *) echo incomplete ;; esac; }

# worst <exit code>: the worse of it and the part's rc so far. 1 (a wrong result) and 3 (the census /
# negative control failed) win over 2 (an error), so a wrong result is never reported as incomplete.
rc=0
worst() { if [ "$1" = 1 ] || [ "$1" = 3 ] || [ "$rc" = 1 ]; then rc=1; elif [ "$1" != 0 ]; then rc=$1; fi; }

# process_cpu_seconds_total from a Prometheus text page on stdin (nothing when there is none).
cpu_seconds() { awk '/^process_cpu_seconds_total([[:space:]]|\{)/ { print $NF; exit }'; }
# cpu_line <server> <start|end> <seconds>: one row of <part>-cpu.tsv, the CPU seconds of Go TiDB
# and of tidb-rs at the start and the end of the round (report.py: the CPU column).
cpu_line() { printf 'strict\t%s\t%s\t%s\n' "$1" "$2" "${3:--}" >>"$out/$part-cpu.tsv"; }
# cpu_mark <start|end>: both servers of the 1-TiKV cluster.
cpu_mark() {
    cpu_line go "$1" "$(curl -fsS --max-time 3 "http://$go_status/metrics" 2>/dev/null | cpu_seconds)"
    cpu_line tidb-rs "$1" "$(curl -fsS --max-time 3 "http://$b_status/metrics" 2>/dev/null | cpu_seconds)"
}
# save_routes: tidbrs_route_total {engine, reason} of the running tidb-rs, appended to
# <part>-strict-routes.txt (report.py: what ran on the new stack and what reached the prototype).
# Without it that check did not run: the part is incomplete.
save_routes() {
    curl -fsS --max-time 5 "http://$b_status/metrics" 2>/dev/null | grep '^tidbrs_route_total' \
        >>"$out/$part-strict-routes.txt" || { echo "no route metrics from tidb-rs" >&2; worst 2; }
}

# The plan-digest match rate (specs/D14.2-stmtsummary/spec.md §2, tools/weekly/plan_match.py):
# after a workload ran on Go TiDB and on tidb-rs, both statements summaries are read
# and the plan digests compared per SQL digest; plan-digest-expected.json is a ratchet.
plan_expected=${PLAN_EXPECTED:-$root/tools/weekly/plan-digest-expected.json}
plan_py() { python3 "$root/tools/weekly/plan_match.py" "$@" >>"$out/plan-match.log" 2>&1; }
# plan_snapshot <name> <tidb-rs host:port>: EXEC_COUNTs of both servers before a workload.
plan_snapshot() {
    plan_py snapshot --ep "$a" --json "$out/plan-before-$1-a.json" &&
        plan_py snapshot --ep "$2" --json "$out/plan-before-$1-b.json"
}
# plan_collect <workload> <tidb-rs host:port> <db | tidb-ab out-dir (absolute)> [snapshot]:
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
        --b-file "$slow_log" \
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
    if ! { FULL_STATS_INIT=1 start_cluster && start_traced_rs; }; then
        write_status incomplete '{"error": "cluster setup failed"}'
        exit 2
    fi
    # Its 1235 answers (`unsupported`) are not a failure and are counted in the report; a mismatch
    # is RED (report.py also reads the mismatches from the raw results and the census from
    # census-summary.tsv).
    runs=()
    # Statements the new stack ran so far (tidbrs_route_total{engine="new"}, all reasons).
    new_total() {
        curl -sf "http://$b_status/metrics" \
            | awk '/^tidbrs_route_total\{.*engine="new"/ { n += $NF } END { print n + 0 }'
    }
    # ab_run <workload> <ab args...>: one workload, and how many of its statements the new
    # stack ran (ab-strict-new.tsv: report.py compares that per workload with the last run).
    ab_run() {
        local n=$1 before after
        shift
        before=$(new_total) || before=
        # The plan-digest and slow-log match rates of this workload: what both servers ran after the snapshot.
        plan_snapshot "$n" "$b" || worst 2
        slowlog_snapshot "$n" "$b" || worst 2
        "$ab" -a "$a" -b "$b" --b-status "$b_status" --census-layer workload-strict \
            -D sbtest --tls off --out-dir "$out/ab-strict-$n" "$@" \
            >"$out/ab-strict-$n.log" 2>&1; worst $?
        plan_collect "$n" "$b" "$out/ab-strict-$n" "$n"; worst $?
        slowlog_collect "$n" "$b" "$out/ab-strict-$n" "$n"; worst $?
        runs+=("$out/ab-strict-$n/results.jsonl")
        after=$(new_total) || after=
        if [ -n "$before" ] && [ -n "$after" ]; then
            printf '%s\t%s\n' "$n" $((after - before)) >>"$out/ab-strict-new.tsv"
        else
            worst 2
        fi
    }
    slowlog_setup "$b" sbtest || worst 2
    plan_py reset --a "$a" || worst 2
    printf 'workload\tnew_stack\n' >"$out/ab-strict-new.tsv"
    ab_run sysbench sysbench -n 100
    for w in "$root"/tools/ab/workloads/*.sql; do
        ab_run "$(basename "$w" .sql)" file "$w"
    done
    # Before the imported corpus: the routes of the workloads above, comparable with earlier runs.
    save_routes
    # Every workload must have compared something: an empty run is incomplete, not ok.
    empty=()
    for r in "${runs[@]}"; do [ -s "$r" ] || empty+=("$(basename "$(dirname "$r")")"); done
    if [ ${#empty[@]} -gt 0 ]; then
        echo "no statements compared: ${empty[*]}" >&2
        worst 2
    fi
    python3 "$root/tools/weekly/classify.py" --a "$a" --results "${runs[@]}" --json "$out/ab-strict-classified.json" \
        || worst 2
    # The imported differential corpus (tools/ab/workloads/imported, #1006): first Go against Go
    # (the harness self-check: report.py makes any mismatch there RED), then against tidb-rs,
    # where report.py makes RED only the mismatches that imported-expected.json does not list. So
    # ab's exit 1 (mismatches) is left to report.py here; 2 and 3 (an error, the census or its
    # negative control) count as in every other run.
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
    for w in "${imported_files[@]}"; do
        # The layer keeps the name tools/ab/src/census.rs knows (from the time of the fallback round).
        imported_run "ab-imported-$(basename "$w" .sql)" -a "$a" -b "$b" \
            --b-status "$b_status" --census-layer imported-fallback \
            -D sbtest --tls off file "$w"
    done
    if [ ${#imported_empty[@]} -gt 0 ]; then
        echo "no statements compared: ${imported_empty[*]}" >&2
        imported=incomplete
        worst 2
    fi
    write_status "$(status_of "$rc")" "{\"classified\": \"ab-strict-classified.json\", \"empty_workloads\": \"${empty[*]}\",
        \"imported\": \"$imported\", \"imported_empty\": \"${imported_empty[*]}\", \"exit\": $rc}"
    exit "$rc"
    ;;
sysbench)
    if ! { start_cluster && start_rs; }; then
        write_status incomplete '{"error": "cluster setup failed"}'
        exit 2
    fi
    # -A / -B: each server's CPU seconds per run (scripts/sysbench-run.sh); --histogram: sysbench's
    # own latency histogram in the raw output, for p50 / p99 of every workload.
    sb=(-T "${SYSBENCH_THREADS:-1 8}" -d "${SYSBENCH_TIME:-20}" -x --histogram=on -A "$go_status")
    cpu_mark start
    for w in oltp_point_select oltp_read_only; do
        "$root/scripts/sysbench-run.sh" compare -a "$a" -b "$b" -W "$w" -o "$out/sysbench-$w" \
            "${sb[@]}" -B "$b_status" >"$out/sysbench-$w.log" 2>&1 || worst 2
    done
    cpu_mark end
    save_routes
    # Rows of scripts/sysbench-run.sh's <stamp>-compare.txt, read by their header ("endpoint thr
    # QPS avg_ms p95_ms cpu_s cpu_us/q errors status raw_output"; before the CPU columns there
    # were none).
    run_rc=$rc rc=0
    python3 - "$out" "$run_rc" "${SYSBENCH_THREADS:-1 8}" <<'EOF' || rc=$?
import glob, json, os, re, sys
out, run_rc, threads = sys.argv[1], int(sys.argv[2]), sys.argv[3].replace(",", " ").split()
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
def collect():
    res = {}
    for w in ("oltp_point_select", "oltp_read_only"):
        rows = {}
        for f in glob.glob(f"{out}/sysbench-{w}/*-compare.txt"):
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
res = collect()
bad = any(s.get("status") != "ok" or s.get("errors") not in ("0", None)
          for rows in res.values() for t in rows.values() for s in t.values())
# Every workload x thread count needs a result on both sides; anything less is incomplete.
missing = [f"{w} t{t} {side}" for w in res for t in threads for side in "AB" if side not in res[w].get(t, {})]
status = "fail" if bad else ("incomplete" if run_rc or missing else "ok")
doc = {"part": "sysbench", "status": status, "new_stack": "strict", "missing": missing, "results": res}
if os.path.exists(f"{out}/tikv-build.json"):
    doc["tikv"] = json.load(open(f"{out}/tikv-build.json"))
json.dump(doc, open(f"{out}/sysbench.json", "w"), indent=1)
sys.exit({"ok": 0, "fail": 1, "incomplete": 2}[status])
EOF
    exit "$rc"
    ;;
faults)
    # tidb-rs's and the cluster's logs (PD, TiKV, Go TiDB), to diagnose what the report shows.
    # CPU seconds and routes from the /metrics snapshots tools/ab/faults/run.sh takes around
    # faults.py (FAULTS_METRICS_DIR); the cluster and tidb-rs are its own.
    (cd "$root" && FAULTS_LOG_DIR="$out/logs" FAULTS_TIKV_INFO="$out/tikv-build.json" \
        FAULTS_METRICS_DIR="$out/metrics" tools/ab/faults/run.sh -b "$bin" -j "$out/faults-raw.json") \
        >"$out/faults.log" 2>&1; worst $?
    cp /tmp/tidb-rs-playground/maya-faults.log "$out/logs/playground.log" 2>/dev/null || true
    # No results at all: the cluster or tidb-rs did not come up. Incomplete, not a failure.
    [ -f "$out/faults-raw.json" ] || worst 2
    for when in start end; do
        for server in go tidb-rs; do
            cpu_line "$server" "$when" "$(cpu_seconds 2>/dev/null <"$out/metrics/$when-$server.prom")"
        done
    done
    grep '^tidbrs_route_total' "$out/metrics/end-tidb-rs.prom" >"$out/$part-strict-routes.txt" 2>/dev/null || worst 2
    write_status "$(status_of "$rc")" "{\"raw\": \"faults-raw.json\", \"exit\": $rc}"
    exit "$rc"
    ;;
tpch)
    LOAD_SBTEST=0 FULL_STATS_INIT=1 PLAYGROUND_EXTRA_CONFIG=$root/tools/weekly/tpch/tidb.toml start_cluster \
        || { write_status incomplete '{"error": "cluster setup failed"}'; exit 2; }
    tiup bench tpch --sf "${TPCH_SF:-1}" -H 127.0.0.1 -P "$go_port" -D tpch -T 4 prepare --analyze --dropdata \
        >"$out/tpch-prepare.log" 2>&1 || { write_status incomplete '{"error": "tpch prepare failed"}'; exit 2; }
    # After the data load, so that its full statistics load at startup sees the tables.
    start_traced_rs || { write_status incomplete '{"error": "tidb-rs did not come up"}'; exit 2; }
    cpu_mark start
    "$ab" -a "$a" -b "$b" --b-status "$b_status" --census-layer tpch -D tpch --tls off \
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
    cpu_mark end
    save_routes
    # The plan-digest match rate: the 22 queries once on Go TiDB (its statements summary cleared
    # first) and on tidb-rs (text protocol), then both summaries compared. tidb-rs is restarted
    # for it: its summary must hold only this run, and the timing above must not log every statement.
    stop_rs
    if start_traced_rs; then
        slowlog_setup "$b" tpch || worst 2
        plan_py reset --a "$a" || worst 2
        slowlog_snapshot tpch "$b" tpch || worst 2
        plan_py tpch --a "$a" --b "$b" --db tpch --queries "$root/tools/weekly/tpch/queries.sql" \
            --json "$out/plan-tpch-run.json" || worst 2
        plan_collect tpch "$b" tpch; worst $?
        slowlog_collect tpch "$b" tpch tpch "$root/tools/weekly/tpch/queries.sql"; worst $?
    else
        worst 2
    fi
    write_status "$(status_of "$rc")" "{\"classified\": \"tpch-classified.json\", \"time\": \"tpch-time.json\",
        \"plan_match\": \"plan-match-tpch.json\", \"slowlog_match\": \"slowlog-match-tpch.json\", \"exit\": $rc}"
    exit "$rc"
    ;;
tpcc)
    LOAD_SBTEST=0 FULL_STATS_INIT=1 start_cluster || { write_status incomplete '{"error": "cluster setup failed"}'; exit 2; }
    "$root/scripts/tpcc-prepare.sh" -P "$go_port" -w "${TPCC_WAREHOUSES:-1}" -r "${TPCC_REGIONS:-4}" \
        >"$out/tpcc-prepare.log" 2>&1 || { write_status incomplete '{"error": "tpcc prepare failed"}'; exit 2; }
    # After the data load, so that its full statistics load at startup sees the tables.
    start_traced_rs || { write_status incomplete '{"error": "tidb-rs did not come up"}'; exit 2; }
    # The plan-digest and slow-log match rates of this round: warm stats on both servers, then clear Go's summary.
    slowlog_setup "$b" tpcc || worst 2
    plan_py reset --a "$a" || worst 2
    slowlog_snapshot tpcc "$b" || worst 2
    cpu_mark start
    "$ab" -a "$a" -b "$b" --b-status "$b_status" --census-layer tpcc-strict -D tpcc --tls off \
        --out-dir "$out/ab-tpcc-strict" tpcc -n "${TPCC_PER_TEMPLATE:-50}" >"$out/ab-tpcc-strict.log" 2>&1; worst $?
    cpu_mark end
    plan_collect tpcc "$b" "$out/ab-tpcc-strict"; worst $?
    slowlog_collect tpcc "$b" "$out/ab-tpcc-strict" tpcc; worst $?
    if [ ! -s "$out/ab-tpcc-strict/results.jsonl" ]; then
        echo "no TPC-C statements compared" >&2
        worst 2
    fi
    save_routes
    python3 "$root/tools/weekly/classify.py" --a "$a" --db tpcc --results "$out/ab-tpcc-strict/results.jsonl" \
        --json "$out/tpcc-strict-classified.json" || worst 2
    write_status "$(status_of "$rc")" "{\"classified\": \"tpcc-strict-classified.json\", \"exit\": $rc}"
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
    if ! { LOAD_SBTEST=0 PLAYGROUND_EXTRA_CONFIG=$cfg start_cluster \
        && start_rs --route-trace --config "$rs_cfg" --host 127.0.0.1 --status-host 127.0.0.1; }; then
        write_status incomplete '{"error": "cluster setup failed"}'
        exit 2
    fi
    # As scripts/integrationtest.sh: the ingest backfill refuses to run on a nearly full disk.
    mysql -h 127.0.0.1 -P "$go_port" -u root -e \
        "SET GLOBAL tidb_ddl_enable_fast_reorg = OFF; SET GLOBAL tidb_enable_dist_task = OFF" \
        >>"$out/$part-playground.log" 2>&1
    start=$(date +%s)
    # A time budget (IT_BUDGET seconds, default 40 min), so a slow runner reports what it ran as
    # incomplete instead of hitting the job's timeout; ab writes its results after every file.
    timeout "${IT_BUDGET:-2400}" "$ab" -a "$a" -b "$b" --b-status "$b_status" --tls off --timeout 60 \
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
    save_routes
    commit=$(git -C "$dir" rev-parse HEAD 2>/dev/null || sed -n 's/^commit=//p' "$root/tidb-reference.lock")
    write_status "$(status_of "$rc")" "{\"results\": \"ab-integrationtest/results.jsonl\", \"tidb_tag\": \"$tag\",
        \"tidb_commit\": \"$commit\", \"tests\": ${#tests[@]}, \"seconds\": $seconds, \"exit\": $rc}"
    exit "$rc"
    ;;
locks)
    if ! { start_cluster && start_rs; }; then
        write_status incomplete '{"error": "cluster setup failed"}'
        exit 2
    fi
    cpu_mark start
    python3 "$root/tools/ab/locks/mixed_locks.py" --lockgen "${LOCKGEN:?LOCKGEN}" --a "$a" --b "$b" \
        --a-status "$go_status" --b-status "$b_status" --pd "$pd" \
        --base-row 20001 --json "$out/locks-raw.json" >"$out/locks.log" 2>&1; worst $?
    cpu_mark end
    # mixed_locks.py writes its JSON only after every case: none means its setup failed
    # (incomplete, not wrong results); fewer cases than expected is incomplete too.
    n=$(python3 -c "import json,sys; print(len(json.load(open(sys.argv[1]))))" "$out/locks-raw.json" 2>/dev/null || echo 0)
    if [ "$n" = 0 ]; then rc=2; elif [ "$n" -lt "${LOCKS_EXPECTED:-18}" ]; then worst 2; fi
    save_routes
    write_status "$(status_of "$rc")" "{\"raw\": \"locks-raw.json\", \"cases\": $n, \"exit\": $rc}"
    exit "$rc"
    ;;
metrics)
    # A default-config tidb-rs (no --route-trace / --log-slow-query / force-init-stats), so this part
    # compares slow-query metrics at the 300 ms default on both sides.
    if ! { start_cluster && start_rs; }; then
        write_status incomplete '{"error": "cluster setup failed"}'
        exit 2
    fi
    python3 "$root/tools/ab/metrics/metrics_parity.py" --a "$a" --a-status "$go_status" \
        --b "$b" --b-status "$b_status" \
        --expected "$root/tools/ab/metrics/expected.json" --json "$out/metrics-raw.json" \
        --dump-dir "$out/metrics-pages" >"$out/metrics.log" 2>&1 || rc=$?
    # 1: a difference expected.json does not list; 2 (or anything else): incomplete.
    [ "$rc" = 0 ] || [ "$rc" = 1 ] || rc=2
    [ -f "$out/metrics-raw.json" ] || worst 2
    save_routes
    write_status "$(status_of "$rc")" "{\"raw\": \"metrics-raw.json\", \"exit\": $rc}"
    exit "$rc"
    ;;
tiflash)
    # TiFlash v8.5.8 next to the patched TiKV; the TPC-H data of the tpch part, with a TiFlash
    # replica on every table. Go TiDB keeps its default session settings (tidb_allow_mpp,
    # tidb_isolation_read_engines): whether it picks TiFlash / MPP is recorded, not forced.
    PLAYGROUND_TIFLASH=1 LOAD_SBTEST=0 start_cluster \
        || { write_status incomplete '{"error": "cluster setup failed"}'; exit 2; }
    tiup bench tpch --sf "${TPCH_SF:-1}" -H 127.0.0.1 -P "$go_port" -D tpch -T 4 prepare --analyze --dropdata \
        >"$out/tiflash-prepare.log" 2>&1 || { write_status incomplete '{"error": "tpch prepare failed"}'; exit 2; }
    python3 "$root/tools/weekly/tiflash_tpch.py" replicas --a "$a" --db tpch --wait "${TIFLASH_WAIT:-1200}" \
        >>"$out/tiflash-prepare.log" 2>&1 \
        || { write_status incomplete '{"error": "TiFlash replicas not available"}'; exit 2; }
    queries=$root/tools/weekly/tpch/queries.sql
    python3 "$root/tools/weekly/tiflash_tpch.py" engines --a "$a" --db tpch --queries "$queries" \
        --json "$out/tiflash-go-engines.json" >"$out/tiflash-go-engines.log" 2>&1 || worst 2
    # The Go-vs-Go EXPLAIN self-check (spec DEF.MPP §6.1): the EXPLAIN comparison below run against
    # Go TiDB itself; every query must be equal (exit 1 otherwise: the report's ratchet makes it
    # RED), or the comparison is not stable.
    python3 "$root/tools/weekly/tiflash_tpch.py" explain --a "$a" --db tpch --queries "$queries" \
        --json "$out/tiflash-explain-self.json" >"$out/tiflash-explain-self.log" 2>&1
    case $? in 0|1) ;; *) worst 2 ;; esac
    # A statement that stops at a boundary stub answers 1235 (`unsupported`, not a failure; the
    # census has the block).
    if start_traced_rs; then
        "$ab" -a "$a" -b "$b" --b-status "$b_status" --census-layer tiflash-strict \
            -D tpch --tls off --timeout 600 --out-dir "$out/ab-tiflash-strict" \
            file "$queries" >"$out/ab-tiflash-strict.log" 2>&1; worst $?
        save_routes
        # EXPLAIN of every query on Go TiDB and on tidb-rs, whole rows (spec DEF.MPP
        # §6.1): per query equal / differs / blocked:<block> / prototype (its route trace).
        python3 "$root/tools/weekly/tiflash_tpch.py" explain --a "$a" --b "$b" \
            --b-status "$b_status" --db tpch --queries "$queries" \
            --json "$out/tiflash-explain.json" >"$out/tiflash-explain.log" 2>&1 || worst 2
    else
        worst 2
    fi
    python3 "$root/tools/weekly/tiflash_tpch.py" report --queries "$queries" \
        --engines "$out/tiflash-go-engines.json" \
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
    sed -n '2,42p' "$0" >&2
    exit 2
    ;;
esac
