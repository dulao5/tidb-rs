#!/usr/bin/env bash
# Run sysbench oltp_read_only (prepared statements, autocommit or explicit-txn) against Go TiDB or tidb-rs.
#
#   scripts/sysbench-run.sh run     [-e host:port] [-n name] [opts]
#   scripts/sysbench-run.sh compare [-a host:port] [-b host:port] [opts]
#
#   -e host:port       endpoint for `run`                       (default 127.0.0.1:27000)
#   -n name            label used in file names for `run`       (default: the endpoint)
#   -a / -b            endpoints A (Go TiDB) / B (tidb-rs)      (default 127.0.0.1:27000 / 127.0.0.1:27001)
#   -S host:port       status endpoint (/metrics) for `run` CPU sampling (optional)
#   -A / -B host:port  status endpoints (/metrics) for `compare` A / B CPU sampling (optional)
#   -K / -P host:port  optional TiKV / PD status endpoints (/metrics) logged for diagnostics
#   -X on|off          sysbench --skip_trx value                (default on; also --skip-trx on|off)
#   -T threads         space- or comma-separated thread counts  (default "1 8 16")
#   -d seconds         duration of each run                     (default 30)
#   -t tables          sbtest tables                            (default 1)
#   -s size            rows per table (as prepared)             (default 100000)
#   -D db              database                                 (default sbtest)
#   -o dir             results directory                        (default target/sysbench)
#   -x "args"          extra sysbench arguments
#   -W workload        sysbench workload: oltp_read_only (default, with our latency histogram) or a
#                      bundled one such as oltp_point_select (no p95 then)
#
# Each run's raw output is saved as <dir>/<timestamp>-<name>-t<threads>.txt and summarised as one
# line: QPS, average and p95 latency (ms, per oltp_read_only event = 10 point selects + 4 range
# queries, plus BEGIN/COMMIT when --skip_trx=off), server CPU seconds and us/query (when -S/-A/-B
# is given), errors (sysbench "ignored errors" + reconnects), and FATAL if sysbench aborted.
# p95 comes from scripts/oltp_read_only_lat.lua (the stock workload plus our own latency
# histogram) because Homebrew's sysbench 1.0.20 on Apple Silicon reports all percentiles as 0.
# `compare` runs A then B for every thread count (sequentially, so they do not compete for CPU)
# and prints a table with B/A ratios for QPS, p95, and CPU/query.
set -euo pipefail

cmd=${1:-}
[ $# -gt 0 ] && shift

# Translate --skip-trx[=on|off] long flag into -X before getopts.
args=()
while [ $# -gt 0 ]; do
    case $1 in
        --skip-trx=*)
            args+=(-X "${1#--skip-trx=}")
            shift
            ;;
        --skip-trx)
            [ $# -ge 2 ] || { echo "missing value for --skip-trx" >&2; exit 2; }
            args+=(-X "$2")
            shift 2
            ;;
        *)
            args+=("$1")
            shift
            ;;
    esac
done
set -- "${args[@]}"

endpoint=127.0.0.1:27000
name=
a=127.0.0.1:27000
b=127.0.0.1:27001
status_ep=
status_a=
status_b=
tikv_status=
pd_status=
skip_trx=on
threads="1 8 16"
duration=30
tables=1
size=100000
db=sbtest
script_dir=$(cd "$(dirname "$0")" && pwd)
outdir=$(cd "$script_dir/.." && pwd)/target/sysbench
extra=
workload=oltp_read_only
while getopts "e:n:a:b:S:A:B:K:P:X:T:d:t:s:D:o:x:W:" opt; do
    case $opt in
        e) endpoint=$OPTARG ;;
        n) name=$OPTARG ;;
        a) a=$OPTARG ;;
        b) b=$OPTARG ;;
        S) status_ep=$OPTARG ;;
        A) status_a=$OPTARG ;;
        B) status_b=$OPTARG ;;
        K) tikv_status=$OPTARG ;;
        P) pd_status=$OPTARG ;;
        X) skip_trx=$OPTARG ;;
        T) threads=${OPTARG//,/ } ;;
        d) duration=$OPTARG ;;
        t) tables=$OPTARG ;;
        s) size=$OPTARG ;;
        D) db=$OPTARG ;;
        o) outdir=$OPTARG ;;
        x) extra=$OPTARG ;;
        W) workload=$OPTARG ;;
        *) sed -n '2,31p' "$0" >&2; exit 2 ;;
    esac
done
case $skip_trx in
    on|off) ;;
    *) echo "invalid --skip-trx value '$skip_trx' (expected 'on' or 'off')" >&2; exit 2 ;;
esac
mkdir -p "$outdir"
stamp=$(date +%Y%m%d-%H%M%S)

# Fetch process_cpu_seconds_total from a Prometheus /metrics endpoint (empty string if unavailable).
fetch_cpu_seconds() {
    local ep=$1
    [ -n "$ep" ] || return 0
    curl -fsS --max-time 3 "http://$ep/metrics" 2>/dev/null \
        | awk '/^process_cpu_seconds_total([[:space:]]|\{)/ { print $NF; exit }'
}

# run_one <host:port> <name> <threads> [status_host:port]
run_one() {
    local ep=$1 label=$2 t=$3 sep=${4:-}
    local host=${ep%:*} port=${ep##*:}
    local file=$outdir/$stamp-${label//[:\/]/_}-t$t.txt
    local lat=$file.lat
    rm -rf "$lat" && mkdir -p "$lat"
    local rc=0
    # The braces' 2>/dev/null swallows bash's "Segmentation fault" job message: sysbench 1.0.20
    # crashes after a failed thread_init (e.g. the server rejects the prepared statements).
    local lua=$workload lat_arg=
    if [ "$workload" = oltp_read_only ]; then
        lua=$script_dir/oltp_read_only_lat.lua lat_arg=--lat_dir=$lat
    fi
    local cpu0="" cpu1="" tikv0="" tikv1="" pd0="" pd1=""
    cpu0=$(fetch_cpu_seconds "$sep" || true)
    tikv0=$(fetch_cpu_seconds "$tikv_status" || true)
    pd0=$(fetch_cpu_seconds "$pd_status" || true)
    # shellcheck disable=SC2086
    { sysbench "$lua" $lat_arg \
        --mysql-host="$host" --mysql-port="$port" --mysql-user="${MYSQL_USER:-root}" \
        --mysql-db="$db" --tables="$tables" --table-size="$size" \
        --skip_trx="$skip_trx" --db-ps-mode=auto --threads="$t" --time="$duration" \
        --report-interval=10 $extra run >"$file" 2>&1; } 2>/dev/null || rc=$?
    cpu1=$(fetch_cpu_seconds "$sep" || true)
    tikv1=$(fetch_cpu_seconds "$tikv_status" || true)
    pd1=$(fetch_cpu_seconds "$pd_status" || true)
    if [ "$rc" -ge 128 ]; then
        echo "FATAL: sysbench killed by signal $((rc - 128))" >>"$file"
    fi
    # p95 from our own histogram (see oltp_read_only_lat.lua): bucket b = up to exp((b+1)/50) us.
    local p95
    p95=$( (cat "$lat"/thread-*.txt 2>/dev/null || true) | awk '
        { n[$1] += $2; total += $2 }
        END {
            if (total == 0) { print "-"; exit }
            m = 0; for (b in n) keys[++m] = b + 0
            for (i = 2; i <= m; i++) { k = keys[i]; for (j = i - 1; j >= 1 && keys[j] > k; j--) keys[j + 1] = keys[j]; keys[j + 1] = k }
            want = total * 0.95; acc = 0
            for (i = 1; i <= m; i++) { acc += n[keys[i]]; if (acc >= want) { printf "%.2f\n", exp((keys[i] + 1) / 50) / 1000; exit } }
        }')
    echo "p95 latency (ms, per event, from $lat): $p95" >>"$file"
    local cpu_s="-" tikv_cpu_s="-" pd_cpu_s="-"
    if [ -n "$cpu0" ] && [ -n "$cpu1" ]; then
        cpu_s=$(awk -v a="$cpu0" -v b="$cpu1" 'BEGIN { d = b - a; if (d < 0) d = 0; printf "%.3f", d }')
        echo "server process_cpu_seconds_total delta ($sep): $cpu_s s (from $cpu0 to $cpu1)" >>"$file"
    fi
    if [ -n "$tikv0" ] && [ -n "$tikv1" ]; then
        tikv_cpu_s=$(awk -v a="$tikv0" -v b="$tikv1" 'BEGIN { d = b - a; if (d < 0) d = 0; printf "%.3f", d }')
        echo "tikv process_cpu_seconds_total delta ($tikv_status): $tikv_cpu_s s" >>"$file"
    fi
    if [ -n "$pd0" ] && [ -n "$pd1" ]; then
        pd_cpu_s=$(awk -v a="$pd0" -v b="$pd1" 'BEGIN { d = b - a; if (d < 0) d = 0; printf "%.3f", d }')
        echo "pd process_cpu_seconds_total delta ($pd_status): $pd_cpu_s s" >>"$file"
    fi
    awk -v label="$label" -v t="$t" -v file="$file" -v p95="$p95" -v cpu_s="$cpu_s" '
        /queries:/ && /per sec/ { total_q = $2 + 0; gsub(/[(]/, "", $3); qps = $3 }
        /^ +avg:/ { avg = $2 }
        /ignored errors:/ { err += $3 }
        /reconnects:/ { err += $2 }
        /FATAL/ { fatal = 1 }
        END {
            status = (fatal || qps == "") ? "FATAL" : "ok"
            cpu_us_q = "-"
            if (cpu_s != "-" && total_q > 0) {
                cpu_us_q = sprintf("%.1f", (cpu_s + 0) * 1e6 / total_q)
            }
            printf "%-24s %4s %12s %9s %9s %8s %9s %7s  %-5s %s\n", label, t,
                (qps == "" ? "-" : qps), (avg == "" ? "-" : avg), p95,
                cpu_s, cpu_us_q, err + 0, status, file
        }' "$file"
}

header() {
    printf "%-24s %4s %12s %9s %9s %8s %9s %7s  %-5s %s\n" \
        endpoint thr QPS avg_ms p95_ms cpu_s cpu_us/q errors status raw_output
}

case $cmd in
    run)
        header
        for t in $threads; do run_one "$endpoint" "${name:-$endpoint}" "$t" "$status_ep"; done
        ;;
    compare)
        rows=$outdir/$stamp-compare.txt
        header | tee "$rows"
        for t in $threads; do
            run_one "$a" "A:$a" "$t" "$status_a" | tee -a "$rows"
            run_one "$b" "B:$b" "$t" "$status_b" | tee -a "$rows"
        done
        echo
        echo "B/A ratios (--skip_trx=$skip_trx; target QPS >= 1.00, p95 <= 1.00, cpu_us/q <= 1.00):"
        awk 'NR > 1 {
                split($1, e, ":")
                q[e[1], $2] = $3
                p[e[1], $2] = $5
                c[e[1], $2] = $7
                ts[$2] = 1
            }
            END {
                for (t in ts) {
                    qr = (q["A", t] + 0 > 0 && q["B", t] + 0 > 0) ? sprintf("%.2fx", q["B", t] / q["A", t]) : "n/a"
                    pr = (p["A", t] + 0 > 0 && p["B", t] + 0 > 0) ? sprintf("%.2fx", p["B", t] / p["A", t]) : "n/a"
                    cr = (c["A", t] + 0 > 0 && c["B", t] + 0 > 0) ? sprintf("%.2fx", c["B", t] / c["A", t]) : "n/a"
                    printf "  threads %4s: QPS=%-7s p95=%-7s cpu_us/q=%-7s\n", t, qr, pr, cr
                }
            }' "$rows" | sort -k2 -n
        ;;
    *) sed -n '2,31p' "$0" >&2; exit 2 ;;
esac
