#!/usr/bin/env bash
# Profile-guided release build of tidb-server: build an instrumented server, run a read-only
# training load against it, and build again with the profile.
#
#   tools/pgo/build.sh --playground yes [--port 4100] [--seconds 6] [--jobs N]
#   tools/pgo/build.sh --pd <host:port> [--port 4100] [--seconds 6] [--jobs N] [--prepare <port>]
#   tools/pgo/build.sh --profile <file.profdata> [--jobs N]
#
#   --playground  start a cluster of its own for the training (scripts/playground.sh, tag pgo),
#               fill it, and remove it again before the second build
#   --pd        PD of a running cluster that holds the training tables
#   --prepare   MySQL port of a Go TiDB of that cluster: creates the training tables first
#               (test.sbtest1, test.cachet and test.orders, 100,000 rows each)
#   --profile   skip the training and reuse a profile of an earlier run
#
# Needs Linux, Go (the load generator) and the rustup component llvm-tools. The result is
# target/pgo/<triple>/release/tidb-server; the profile is kept as target/pgo/server.profdata.
# A profile from other sources only makes the build less effective, never wrong.
set -euo pipefail

pd= port=4100 seconds=6 jobs= prepare= profile= playground=
while [ $# -gt 0 ]; do
    [ $# -ge 2 ] || { echo "missing value for $1" >&2; exit 2; }
    case $1 in
        --pd) pd=$2 ;;
        --port) port=$2 ;;
        --seconds) seconds=$2 ;;
        --jobs) jobs=$2 ;;
        --prepare) prepare=$2 ;;
        --playground) playground=$2 ;;
        --profile) profile=$(cd "$(dirname "$2")" && pwd)/$(basename "$2") ;;
        *) echo "unknown option $1" >&2; exit 2 ;;
    esac
    shift 2
done
[ -n "$pd$profile$playground" ] || { sed -n '2,/^set -/{/^set -/!p;}' "$0" >&2; exit 2; }

cd "$(dirname "$0")/../.."
root=$PWD
out=$root/target/pgo
triple=$(rustc -vV | sed -n 's/^host: //p')
server=$out/$triple/release/tidb-server
mkdir -p "$out"

# With --target, RUSTFLAGS do not reach build scripts and proc macros.
build() {
    echo "== build: $1"
    RUSTFLAGS="${RUSTFLAGS:-} $1" CARGO_INCREMENTAL=0 \
        cargo build ${jobs:+-j "$jobs"} --release --locked -p tidb-server-bin --target "$triple" --target-dir "$out"
}

if [ -z "$profile" ]; then
    profdata=$(find "$(rustc --print sysroot)" -name llvm-profdata -type f | head -1)
    [ -n "$profdata" ] || { echo "llvm-profdata not found: rustup component add llvm-tools" >&2; exit 1; }
    (cd tools/pgo/load && go build -o "$out/load" .)
    rm -rf "$out/raw"
    build "-Cprofile-generate=$out/raw"

    pid=
    # shellcheck disable=SC2329 # called by the trap
    cleanup() {
        if [ -n "$pid" ]; then kill "$pid" 2>/dev/null || true; fi
        if [ -n "$playground" ]; then scripts/playground.sh clean >/dev/null 2>&1 || true; fi
    }
    trap cleanup EXIT
    if [ -n "$playground" ]; then
        # The cluster only runs for the training: the linker needs the memory.
        export PLAYGROUND_TAG=pgo PLAYGROUND_OFFSET=${PLAYGROUND_OFFSET:-23000}
        scripts/playground.sh start
        pd=127.0.0.1:$((2379 + PLAYGROUND_OFFSET)) prepare=$((4000 + PLAYGROUND_OFFSET))
    fi
    if [ -n "$prepare" ]; then "$out/load" prepare "$prepare"; fi
    "$server" -P "$port" --status-port $((port + 6000)) --host 127.0.0.1 --pd "$pd" \
        --auto-tls=false --new-stack=strict >"$out/train.log" 2>&1 &
    pid=$!
    for _ in $(seq 120); do
        kill -0 "$pid" 2>/dev/null || { echo "the server exited, see $out/train.log" >&2; exit 1; }
        (: >"/dev/tcp/127.0.0.1/$port") 2>/dev/null && break
        sleep 1
    done
    "$out/load" run all "$seconds" 16 0 "train=$port=$pid"
    # The profile is written when the server exits normally.
    kill -TERM "$pid"
    wait "$pid" || true
    pid=
    cleanup
    trap - EXIT
    ls "$out"/raw/*.profraw >/dev/null
    "$profdata" merge -o "$out/server.profdata" "$out/raw"
    profile=$out/server.profdata
fi

build "-Cprofile-use=$profile"
echo "built $server"
