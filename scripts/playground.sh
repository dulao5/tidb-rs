#!/usr/bin/env bash
# Start/stop a tiup playground (1 PD, 1 TiKV by default, 1 Go TiDB, no TiFlash by default) for the
# tidb-rs A/B harness.
#
#   scripts/playground.sh start  [-t tag] [-o port-offset] [-v version] [-c extra-tidb.toml] [-k tikv.toml]
#                                [-f tiflash-count]
#   scripts/playground.sh status [-t tag] [-o port-offset]
#   scripts/playground.sh stop   [-t tag]
#   scripts/playground.sh clean  [-t tag]      # stop + remove the tag's data directory
#
# Defaults: tag maya-ab, offset 23000, version v8.5.8, 1 TiKV (env: PLAYGROUND_TAG,
# PLAYGROUND_OFFSET, PLAYGROUND_VERSION, PLAYGROUND_KV; the fault scenarios of tools/ab/faults
# use 3 TiKV). Ports are default+offset: TiDB 4000+o, PD 2379+o, TiDB status 10080+o.
# Only processes of the given tag are ever touched: other playgrounds on this machine (other
# tags/offsets) are left alone.
#
# -c adds a TOML file to Go TiDB's config (e.g. tools/ab/integrationtest.toml, the settings
# of TiDB's integration tests).
#
# -k passes a TOML file as TiKV's config (`--kv.config`), e.g. one turning on region buckets
# (`[coprocessor] enable-region-bucket = true`). Env: PLAYGROUND_KV_CONFIG.
#
# -f N starts N TiFlash nodes of the same version (default 0: none; env PLAYGROUND_TIFLASH), for
# the TiFlash / MPP work (weekly part `tiflash`). TiFlash v8.5.8 has darwin/arm64 and linux
# builds (`tiup install tiflash:v8.5.8`). `start` then also waits until that many TiFlash stores
# are Up in PD (they come up after TiDB). TiFlash stores are not TiKV: the patched-TiKV check
# below skips them. A table gets a replica with `ALTER TABLE t SET TIFLASH REPLICA 1`; it is
# readable from TiFlash once information_schema.tiflash_replica shows AVAILABLE = 1.
#
# Go TiDB is started with security.auto-tls so TLS-only clients (Homebrew sysbench links
# MariaDB Connector/C, which insists on TLS) can connect.
#
# TiKV uses the patched v8.5.8 binary resolved and verified by tools/tikv-patched.sh
# (passed via --kv.binpath and verified against PD / TiKV metrics + startup logs).
set -euo pipefail

repo=$(cd "$(dirname "$0")/.." && pwd)
cmd=${1:-}
[ $# -gt 0 ] && shift
tag=${PLAYGROUND_TAG:-maya-ab}
offset=${PLAYGROUND_OFFSET:-23000}
version=${PLAYGROUND_VERSION:-v8.5.8}
kv=${PLAYGROUND_KV:-1}
extra_config=${PLAYGROUND_TIDB_CONFIG:-}
kv_config=${PLAYGROUND_KV_CONFIG:-}
tiflash=${PLAYGROUND_TIFLASH:-0}
while getopts "t:o:v:c:k:f:" opt; do
    case $opt in
        t) tag=$OPTARG ;;
        o) offset=$OPTARG ;;
        v) version=$OPTARG ;;
        c) extra_config=$OPTARG ;;
        k) kv_config=$OPTARG ;;
        f) tiflash=$OPTARG ;;
        *) echo "usage: $0 start|stop|status|clean [-t tag] [-o offset] [-v version] [-c extra-tidb.toml] [-k tikv.toml] [-f tiflash-count]" >&2; exit 2 ;;
    esac
done
# The tag names a directory that `clean` removes (~/.tiup/data/<tag>): letters, digits, `_`
# and `-` only, so it can never be empty, `.`, `..` or a path.
if ! [[ $tag =~ ^[A-Za-z0-9_-]+$ ]]; then
    echo "$0: invalid tag '$tag' (allowed: A-Z a-z 0-9 _ -)" >&2
    exit 2
fi
if ! [[ $tiflash =~ ^[0-9]+$ ]]; then
    echo "$0: invalid TiFlash count '$tiflash'" >&2
    exit 2
fi

tiup_home=${TIUP_HOME:-$HOME/.tiup}
data_dir=$tiup_home/data/$tag
state_dir=${TMPDIR:-/tmp}/tidb-rs-playground
mkdir -p "$state_dir"
log=$state_dir/$tag.log
pidfile=$state_dir/$tag.pid
tidb_port=$((4000 + offset))
pd_port=$((2379 + offset))
status_port=$((10080 + offset))

# TiFlash stores that are Up in PD (label engine=tiflash).
tiflash_up() {
    curl -fsS --max-time 3 "http://127.0.0.1:$pd_port/pd/api/v1/stores" 2>/dev/null | python3 -c '
import json, sys
stores = json.load(sys.stdin).get("stores") or []
print(sum(1 for s in stores if s.get("store", {}).get("state_name") == "Up"
          and any(l.get("key") == "engine" and l.get("value") == "tiflash" for l in s["store"].get("labels") or [])))
' 2>/dev/null || echo 0
}

tidb_up() {
    mysql -h 127.0.0.1 -P "$tidb_port" -u root --connect-timeout=2 -N -e 'SELECT 1' >/dev/null 2>&1
}

# PIDs of every process belonging to this tag: the playground itself (`--tag <tag>`) and the
# components it spawned (their data/log paths live under $data_dir/). The trailing `/` and the
# word boundary keep e.g. tag `ab` from matching `ab2`.
tag_pids() {
    # The tag/dir are passed through the environment so this awk's own command line never matches.
    ps -axo pid=,command= | AB_DIR="$data_dir/" AB_TAG="$tag" awk '
        BEGIN { dir = ENVIRON["AB_DIR"]; tag = ENVIRON["AB_TAG"] }
        index($0, dir) > 0 { print $1; next }
        $0 ~ /tiup-playground|tiup playground/ {
            for (i = 2; i < NF; i++) if (($i == "--tag" || $i == "-T") && $(i+1) == tag) { print $1; next }
            for (i = 2; i <= NF; i++) if ($i == "--tag=" tag) { print $1; next }
        }'
}

print_addrs() {
    echo "tag:        $tag"
    echo "PD:         127.0.0.1:$pd_port"
    echo "TiDB:       127.0.0.1:$tidb_port   (mysql -h 127.0.0.1 -P $tidb_port -u root)"
    echo "TiDB status http://127.0.0.1:$status_port/status"
    echo "log:        $log"
}

start() {
    local tikv_info kv_bin kv_log
    if tidb_up; then
        tikv_info=$("$repo/tools/tikv-patched.sh" --check-pd "127.0.0.1:$pd_port") || {
            echo "playground $tag is running an unpatched or mismatched TiKV; clean and restart it ($0 clean -t $tag)" >&2
            exit 1
        }
        if [ "$tiflash" -gt 0 ] && [ "$(tiflash_up)" -lt "$tiflash" ]; then
            echo "playground $tag is running with $(tiflash_up) TiFlash store(s) Up, $tiflash asked for; clean and restart it ($0 clean -t $tag)" >&2
            exit 1
        fi
        echo "playground $tag already answering on $tidb_port (TiKV: $tikv_info)"
        print_addrs
        return 0
    fi
    if [ -n "$(tag_pids)" ]; then
        echo "processes of tag $tag exist but TiDB does not answer; run '$0 stop -t $tag' first" >&2
        tag_pids >&2
        exit 1
    fi
    kv_bin=$("$repo/tools/tikv-patched.sh")
    local cfg=$state_dir/$tag-tidb.toml
    # The extra config goes first so that its top-level keys stay top-level. If it already
    # defines [security], inject auto-tls = true inside that table unless explicitly set.
    : >"$cfg"
    if [ -n "$extra_config" ]; then
        { cat "$extra_config"; echo; } >>"$cfg"
    fi
    if grep -q '^[[:space:]]*\[security\][[:space:]]*$' "$cfg"; then
        if ! grep -q '^[[:space:]]*auto-tls[[:space:]]*=' "$cfg"; then
            python3 - "$cfg" <<'PY'
import re, sys
p = sys.argv[1]
s = open(p).read()
s = re.sub(r'(?m)^([ \t]*\[security\][ \t]*\n)', r'\1auto-tls = true\n', s, count=1)
open(p, "w").write(s)
PY
        fi
    else
        cat >>"$cfg" <<'EOF'
[security]
auto-tls = true
EOF
    fi
    local kv_args=()
    if [ -n "$kv_config" ]; then
        kv_args=(--kv.config "$(cd "$(dirname "$kv_config")" && pwd)/$(basename "$kv_config")")
    fi
    # PLAYGROUND_PD_BIN: a PD binary to use instead of the tiup component (weekly.yml sets it
    # when the tiup mirror cannot serve the PD manifest).
    if [ -n "${PLAYGROUND_PD_BIN:-}" ]; then
        kv_args+=(--pd.binpath "$PLAYGROUND_PD_BIN")
    fi
    echo "starting tiup playground $version tag=$tag offset=$offset tiflash=$tiflash kv_bin=$kv_bin (log: $log)"
    nohup tiup playground "$version" --tag "$tag" --db 1 --pd 1 --kv "$kv" --tiflash "$tiflash" \
        --kv.binpath "$kv_bin" ${kv_args[@]+"${kv_args[@]}"} --port-offset "$offset" --without-monitor \
        --db.config "$cfg" >"$log" 2>&1 &
    echo $! >"$pidfile"
    local deadline=$((SECONDS + ${PLAYGROUND_TIMEOUT:-180}))
    until tidb_up; do
        if ! kill -0 "$(cat "$pidfile")" 2>/dev/null; then
            echo "tiup playground exited; last log lines:" >&2
            tail -n 30 "$log" >&2
            exit 1
        fi
        if [ $SECONDS -ge $deadline ]; then
            echo "timed out waiting for TiDB on $tidb_port; see $log" >&2
            exit 1
        fi
        sleep 2
    done
    if ! tikv_info=$("$repo/tools/tikv-patched.sh" --check-pd "127.0.0.1:$pd_port"); then
        stop >/dev/null 2>&1 || true
        exit 1
    fi
    for kv_log in "$data_dir"/tikv-*/tikv.log; do
        [ -f "$kv_log" ] || continue
        if ! "$repo/tools/tikv-patched.sh" --check-log "$kv_log" >/dev/null; then
            stop >/dev/null 2>&1 || true
            exit 1
        fi
    done
    if [ "$tiflash" -gt 0 ]; then
        deadline=$((SECONDS + ${PLAYGROUND_TIMEOUT:-180}))
        until [ "$(tiflash_up)" -ge "$tiflash" ]; do
            if ! kill -0 "$(cat "$pidfile")" 2>/dev/null || [ $SECONDS -ge $deadline ]; then
                echo "TiFlash did not come up ($(tiflash_up) of $tiflash stores Up); see $log" >&2
                stop >/dev/null 2>&1 || true
                exit 1
            fi
            sleep 2
        done
    fi
    echo "TiDB is up: $(mysql -h 127.0.0.1 -P "$tidb_port" -u root -N -e 'SELECT version()')"
    echo "TiKV is up: $tikv_info"
    [ "$tiflash" -gt 0 ] && echo "TiFlash is up: $(tiflash_up) store(s)"
    print_addrs
}

stop() {
    local pids
    pids=$(tag_pids)
    if [ -z "$pids" ]; then
        echo "no processes for tag $tag"
        rm -f "$pidfile"
        return 0
    fi
    # The playground first (it stops its children gracefully on SIGINT/SIGTERM), then whatever is
    # left of this tag (tiup sometimes leaves pd-server/tikv-server behind).
    if [ -f "$pidfile" ] && kill -0 "$(cat "$pidfile")" 2>/dev/null; then
        kill -INT "$(cat "$pidfile")" 2>/dev/null || true
    fi
    for _ in $(seq 1 30); do
        pids=$(tag_pids)
        [ -z "$pids" ] && break
        # shellcheck disable=SC2086
        kill -TERM $pids 2>/dev/null || true
        sleep 1
    done
    pids=$(tag_pids)
    if [ -n "$pids" ]; then
        echo "force killing leftover processes of tag $tag: $(echo $pids)"
        # shellcheck disable=SC2086
        kill -KILL $pids 2>/dev/null || true
        sleep 1
    fi
    rm -f "$pidfile"
    echo "stopped playground $tag"
}

status() {
    local pids tikv_info
    pids=$(tag_pids)
    if tidb_up; then
        echo "running (TiDB answers on $tidb_port)"
        if tikv_info=$("$repo/tools/tikv-patched.sh" --check-pd "127.0.0.1:$pd_port" 2>&1); then
            echo "TiKV:       $tikv_info"
        else
            echo "TiKV:       INVALID ($tikv_info)" >&2
        fi
        echo "TiFlash:    $(tiflash_up) store(s) Up"
    elif [ -n "$pids" ]; then
        echo "processes exist but TiDB does not answer on $tidb_port"
    else
        echo "not running"
    fi
    if [ -n "$pids" ]; then
        # shellcheck disable=SC2086
        ps -o pid=,command= -p $(echo $pids | tr ' ' ',') | cut -c1-160
    fi
    print_addrs
    tidb_up
}

case $cmd in
    start) start ;;
    stop) stop ;;
    status) status ;;
    clean)
        stop
        # `tiup clean <tag>` needs the instance's meta file, which a playground stopped by
        # signal does not leave behind ("missing meta file"): the data would carry over to the
        # next start (e.g. users and tables of an earlier integration-test run). Remove the
        # tag's data directory directly; stop has already ended its processes.
        tiup clean "$tag" >/dev/null 2>&1 || true
        if [ -n "$tag" ] && [ -d "$data_dir" ]; then
            rm -rf -- "$data_dir"
        fi
        rm -f "$state_dir/$tag-tidb.toml"
        ;;
    *) echo "usage: $0 start|stop|status|clean [-t tag] [-o offset] [-v version] [-c extra-tidb.toml] [-k tikv.toml] [-f tiflash-count]" >&2; exit 2 ;;
esac
