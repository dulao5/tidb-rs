#!/usr/bin/env bash
# Tests of scripts/client-go-reference.sh against a local file:// module proxy built from the
# verified zips: a clean fetch succeeds, a tampered zip is refused, and `--check` notices an
# edited or an added file in an extracted tree. Needs the real zips (it runs the script once,
# which fetches them when the cache is empty).
set -euo pipefail

root=$(cd "$(dirname "$0")/.." && pwd)
script="$root/scripts/client-go-reference.sh"
tmp=$(mktemp -d)
cleanup() { chmod -R u+w "$tmp" 2>/dev/null || true; rm -rf "$tmp"; }
trap cleanup EXIT

fail() { echo "FAIL: $*" >&2; exit 1; }
pass() { echo "ok: $*"; }

mapfile -t trees < <("$script")
[ "${#trees[@]}" = 2 ] || fail "expected two paths, got: ${trees[*]}"
cg_ver=$(basename "${trees[0]}"); cg_ver=${cg_ver#client-go-}
pd_ver=$(basename "${trees[1]}"); pd_ver=${pd_ver#pd-client-}

# A proxy layout: <proxy>/<module>/@v/<version>.zip (these module paths need no case escaping).
make_proxy() {
  mkdir -p "$1/github.com/tikv/client-go/v2/@v" "$1/github.com/tikv/pd/client/@v"
  cp "${trees[0]}.zip" "$1/github.com/tikv/client-go/v2/@v/$cg_ver.zip"
  cp "${trees[1]}.zip" "$1/github.com/tikv/pd/client/@v/$pd_ver.zip"
}
run() { # run CACHE PROXY ARGS...
  local c=$1 p=$2; shift 2
  CLIENT_GO_REFERENCE_CACHE="$c" CLIENT_GO_REFERENCE_PROXY="file://$p" "$script" "$@"
}

# 1. Clean fetch into an empty cache, then --check.
make_proxy "$tmp/proxy"
mapfile -t got < <(run "$tmp/c1" "$tmp/proxy")
[ "${got[0]}" = "$tmp/c1/client-go-$cg_ver" ] && [ "${got[1]}" = "$tmp/c1/pd-client-$pd_ver" ] ||
  fail "clean fetch printed: ${got[*]}"
[ -f "${got[0]}/internal/locate/region_cache.go" ] || fail "client-go tree has no internal/locate/region_cache.go"
[ -z "$(find "${got[0]}" -perm -u+w -print -quit)" ] || fail "extracted tree is writable"
run "$tmp/c1" "$tmp/proxy" --check >/dev/null || fail "--check after a clean fetch"
[ "$(run "$tmp/c1" "$tmp/proxy" --check pd-client)" = "${got[1]}" ] || fail "--check pd-client"
pass "clean fetch and --check"

# 2. A tampered zip (one file of the client-go zip changed) is refused; nothing is left behind.
make_proxy "$tmp/bad"
python3 -I - "$tmp/bad/github.com/tikv/client-go/v2/@v/$cg_ver.zip" <<'PY'
import sys, zipfile
path = sys.argv[1]
src = zipfile.ZipFile(path)
items = [(i, src.read(i)) for i in src.infolist()]
src.close()
with zipfile.ZipFile(path, "w", zipfile.ZIP_DEFLATED) as out:
    for info, data in items:
        if info.filename.endswith("/go.mod"):
            data += b"\n// tampered\n"
        out.writestr(info, data)
PY
if out=$(run "$tmp/c2" "$tmp/bad" client-go 2>&1); then fail "tampered zip accepted: $out"; fi
[[ "$out" == *"h1 mismatch"* ]] || fail "tampered zip: unexpected error: $out"
[ -z "$(ls -A "$tmp/c2")" ] || fail "tampered zip left files: $(ls -A "$tmp/c2")"
pass "tampered zip refused"

# 3. An edited file in an extracted tree fails --check; the ensure mode extracts it again.
f="${got[0]}/go.mod"
chmod u+w "$f"
echo "// edited" >>"$f"
if out=$(run "$tmp/c1" "$tmp/proxy" --check 2>&1); then fail "--check accepted an edited file"; fi
[[ "$out" == *"has been modified"* ]] || fail "edited file: unexpected error: $out"
run "$tmp/c1" "$tmp/proxy" >/dev/null 2>&1 || fail "ensure mode did not repair the tree"
run "$tmp/c1" "$tmp/proxy" --check >/dev/null || fail "--check after repair"
pass "edited file detected and repaired"

# 4. An added file fails --check too.
chmod u+w "${got[1]}"
echo "package x" >"${got[1]}/extra.go"
if run "$tmp/c1" "$tmp/proxy" --check pd-client >/dev/null 2>&1; then fail "--check accepted an added file"; fi
pass "added file detected"

# 5. A replace of a module in go.mod is refused, in every form Go accepts: a single top-level
# line with or without a version on the left, and a line inside a `replace (...)` block. The
# script runs from a copy of the repository layout whose tidb-reference.sh prints a fake TiDB
# tree holding the real go.sum and the real go.mod plus that replace.
go_tree=$("$root/scripts/tidb-reference.sh" --check)
mkdir -p "$tmp/repo/scripts" "$tmp/fakego"
cp "$script" "$tmp/repo/scripts/"
cp "$root/tidb-reference.lock" "$tmp/repo/"
printf '#!/bin/sh\necho "%s"\n' "$tmp/fakego" >"$tmp/repo/scripts/tidb-reference.sh"
chmod +x "$tmp/repo/scripts/tidb-reference.sh"
cp "$go_tree/go.sum" "$tmp/fakego/go.sum"
for form in \
  "replace github.com/tikv/client-go/v2 => github.com/fork/client-go/v2 v2.0.0" \
  "replace github.com/tikv/client-go/v2 $cg_ver => github.com/fork/client-go/v2 v2.0.0" \
  "replace (
	github.com/tikv/client-go/v2 => ../client-go
)"; do
  { cat "$go_tree/go.mod"; printf '\n%s\n' "$form"; } >"$tmp/fakego/go.mod"
  if out=$(CLIENT_GO_REFERENCE_CACHE="$tmp/c1" "$tmp/repo/scripts/client-go-reference.sh" --check client-go 2>&1); then
    fail "replace accepted ($form): $out"
  fi
  [[ "$out" == *"replaces github.com/tikv/client-go/v2"* ]] || fail "replace ($form): unexpected error: $out"
done
pass "replace of a module refused (single line, single line with version, block)"
