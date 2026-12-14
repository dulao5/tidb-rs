#!/usr/bin/env bash
# Run TiDB's integration tests (tests/integrationtest/t/*.test) against tidb-rs in hybrid mode,
# end to end: build, start a tiup playground, join tidb-rs, run `ab integrationtest`, tear down.
#
#   scripts/integrationtest.sh [-t tag] [-o port-offset] [-v version] [-d tests-dir] [-O out-dir]
#                              [-n off|fallback|strict] [-k] [-- test names or prefixes...]
#
#   -d  tests/integrationtest/t of a TiDB tree (default: $TIDB_SRC/tests/integrationtest/t;
#       TIDB_SRC defaults to the reference tree of tidb-reference.lock, scripts/tidb-reference.sh,
#       and a given TIDB_SRC must match the lock too)
#   -O  output directory (default target/integrationtest): statements.tsv, files.tsv,
#       mismatches.jsonl, run.tsv, ab.log, tidb-rs.log
#   -n  tidb-rs --new-stack mode (default fallback). tidb-rs runs with --route-trace, and ab writes
#       the coverage census (census.tsv, census-summary.tsv, census-reasons.tsv; see
#       docs/testing/coverage-census.md): an incomplete census or a negative control that passes
#       fails the run (ab exit 3)
#   -k  keep the playground and tidb-rs running afterwards (default: stop and clean them)
#
# Defaults: tag maya-it, offset 25000, version v8.5.8. Ports: Go TiDB 4000+offset, tidb-rs
# 4001+offset (status 10081+offset), PD 2379+offset. Only this tag's processes are touched.
# Like TiDB's run-tests.sh, everything runs with TZ=Asia/Shanghai. Needs tiup, mysql, git, curl.
# The tidb-rs-tracker imports the output with `scripts/tracker.py import-integration <out-dir>`.
set -euo pipefail

repo=$(cd "$(dirname "$0")/.." && pwd)
tag=${PLAYGROUND_TAG:-maya-it}
offset=${PLAYGROUND_OFFSET:-25000}
version=${PLAYGROUND_VERSION:-v8.5.8}
# The Go tree must be the pinned reference (tidb-reference.lock): ensure the default one, verify a
# given one.
if [ -n "${TIDB_SRC:-}" ]; then
    tidb_src=$(TIDB_REFERENCE_DIR=$TIDB_SRC "$repo/scripts/tidb-reference.sh" --check)
else
    tidb_src=$("$repo/scripts/tidb-reference.sh")
fi
tests_dir=
out=$repo/target/integrationtest
keep=0
new_stack=fallback
while getopts "t:o:v:d:O:n:k" opt; do
    case $opt in
        t) tag=$OPTARG ;;
        o) offset=$OPTARG ;;
        v) version=$OPTARG ;;
        d) tests_dir=$OPTARG ;;
        O) out=$OPTARG ;;
        n) new_stack=$OPTARG ;;
        k) keep=1 ;;
        *) sed -n '2,20p' "$0" >&2; exit 2 ;;
    esac
done
shift $((OPTIND - 1))
[ "${1:-}" = "--" ] && shift
tests_dir=${tests_dir:-$tidb_src/tests/integrationtest/t}
[ -d "$tests_dir" ] || { echo "no tests directory $tests_dir" >&2; exit 2; }

export TZ=Asia/Shanghai
a_port=$((4000 + offset))
b_port=$((4001 + offset))
b_status=$((10081 + offset))
mkdir -p "$out"

cleanup() {
    if [ "$keep" = 0 ]; then
        "$repo/scripts/playground-join.sh" stop -t "$tag" -P "$b_port" >/dev/null 2>&1 || true
        "$repo/scripts/playground.sh" clean -t "$tag" -o "$offset" >/dev/null 2>&1 || true
    fi
}
trap cleanup EXIT

# The TiDB commit the test files come from. The default directory is in the reference tree, which
# tidb-reference.sh verified against the lock: its commit is the lock's. `git -C <dir> rev-parse`
# would name the commit of whatever repository encloses the tree (e.g. a dotfiles repo holding
# ~/.cache). A -d directory counts only if it is tests/integrationtest/t of its own git checkout.
tests_commit() {
    if [ "$tests_dir" -ef "$tidb_src/tests/integrationtest/t" ]; then
        sed -n 's/^commit=//p' "$repo/tidb-reference.lock"
    elif [ "$(git -C "$tests_dir" rev-parse --show-toplevel 2>/dev/null)/tests/integrationtest/t" -ef \
        "$tests_dir" ]; then
        git -C "$tests_dir" rev-parse HEAD
    else
        echo unknown
    fi
}

# Recorded before the run, so later edits to the checkout do not change it.
commit=$(git -C "$repo" rev-parse HEAD)
dirty=$(git -C "$repo" status --porcelain --untracked-files=no | grep -q . && echo yes || echo no)

echo "== build"
(cd "$repo" && cargo build --release -p poc-server -p tidb-ab)

echo "== playground $tag (offset $offset)"
"$repo/scripts/playground.sh" start -t "$tag" -o "$offset" -v "$version" \
    -c "$repo/tools/ab/integrationtest.toml"
tikv_json=$("$repo/tools/tikv-patched.sh" --inspect-pd "127.0.0.1:$((2379 + offset))")
# As in scripts/sysbench-prepare.sh: the ingest backfill refuses to run on a nearly full disk.
mysql -h 127.0.0.1 -P "$a_port" -u root -e \
    "SET GLOBAL tidb_ddl_enable_fast_reorg = OFF; SET GLOBAL tidb_enable_dist_task = OFF"

echo "== tidb-rs on $b_port (--new-stack=$new_stack)"
rs_cfg=$out/integrationtest-tidb-rs.toml
printf '[performance]\nstats-lease = "%s"\nlite-init-stats = false\n' "${IT_STATS_LEASE:-100ms}" >"$rs_cfg"
"$repo/scripts/playground-join.sh" start -t "$tag" -P "$b_port" -s "$b_status" \
    -- --new-stack="$new_stack" --route-trace --config "$rs_cfg" --status-host 127.0.0.1

echo "== ab integrationtest ($tests_dir) -> $out"
start=$(date +%s)
set +e
"$repo/target/release/ab" -a "127.0.0.1:$a_port" -b "127.0.0.1:$b_port" --timeout 60 \
    --b-status "127.0.0.1:$b_status" --out-dir "$out" integrationtest --dir "$tests_dir" \
    --analyze-wait-ms "${IT_ANALYZE_WAIT_MS:-200}" "$@" 2>&1 | tee "$out/ab.log"
status=${PIPESTATUS[0]}
set -e
seconds=$(( $(date +%s) - start ))

b_alive=no
curl -fsS --max-time 2 "http://127.0.0.1:$b_status/status" >/dev/null 2>&1 && b_alive=yes
cp "$HOME/.tiup/data/$tag/tidb-rs-$b_port/tidb-rs.log" "$out/tidb-rs.log" 2>/dev/null || true
tidb_version=$(mysql -h 127.0.0.1 -P "$a_port" -u root -N -e 'SELECT version()' | sed 's/.*-TiDB-//')
tikv_version=$(python3 -I -c 'import json,sys; print(json.loads(sys.argv[1])["version"])' "$tikv_json")
tikv_commit=$(python3 -I -c 'import json,sys; print(json.loads(sys.argv[1])["commit"])' "$tikv_json")
{
    printf 'key\tvalue\n'
    printf 'tidb_rs_commit\t%s\n' "$commit"
    printf 'tidb_rs_dirty\t%s\n' "$dirty"
    printf 'tidb_version\t%s\n' "${tidb_version:-$version}"
    printf 'tikv_version\t%s\n' "$tikv_version"
    printf 'tikv_commit\t%s\n' "$tikv_commit"
    printf 'tests_commit\t%s\n' "$(tests_commit)"
    printf 'date\t%s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)"
    printf 'runner\t%s\n' "$(uname -sm) $(sysctl -n machdep.cpu.brand_string 2>/dev/null || uname -n)"
    printf 'seconds\t%s\n' "$seconds"
    printf 'tidb_rs_alive_at_end\t%s\n' "$b_alive"
    printf 'new_stack\t%s\n' "$new_stack"
} >"$out/run.tsv"
echo "== done in ${seconds}s (ab exit $status, tidb-rs alive at end: $b_alive); output in $out"
# ab exits 1 when there are mismatches; that is a result, not a failure of the run. 3: the
# census is incomplete or the negative control passed (the gate itself failed).
[ "$status" -le 1 ]
