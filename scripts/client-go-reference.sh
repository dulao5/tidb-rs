#!/usr/bin/env bash
# Ensure the client-go and PD client source trees that the pinned Go TiDB uses are present and
# print their paths. The versions and the expected module hashes are not written here: they are
# read from go.mod and go.sum of the pinned TiDB reference tree (scripts/tidb-reference.sh), so a
# bump of tidb-reference.lock moves them too and there is no second copy to keep in sync.
#
#   scripts/client-go-reference.sh [MODULE]          ensure (fetch + verify if missing), print the path(s)
#   scripts/client-go-reference.sh --check [MODULE]  verify only: exit 1 if missing or stale, never fetch
#
# MODULE is `client-go` (github.com/tikv/client-go/v2) or `pd-client` (github.com/tikv/pd/client);
# without it both paths are printed, client-go first, one per line.
#
# Environment:
#   TIDB_REFERENCE_CACHE  as for tidb-reference.sh (default ~/.cache/tidb-rs); the module zips and
#                         trees are under <cache>/gomod (e.g. <cache>/gomod/client-go-<version>)
#   CLIENT_GO_REFERENCE_CACHE  use this directory instead of <cache>/gomod
#   TIDB_REFERENCE_MIRROR=release  fetch the module zips from this repository's release
#                         `reference-client-go-<tidb tag>` through the GitHub REST API (`gh api`),
#                         assets `<MODULE>-<version>.zip`; verified exactly as a proxy download
#   CLIENT_GO_REFERENCE_PROXY  Go module proxy to fetch from (default https://proxy.golang.org;
#                         a file:// URL works too, which scripts/test_client_go_reference.sh uses)
#
# Verification is Go's own module hash (the `h1:` of go.sum, dirhash Hash1): sha256 of the sorted
# lines "<sha256 of file>  <module>@<version>/<path>\n" over every file of the module zip,
# base64-encoded. It is computed here in python3, so Go is not needed. A downloaded zip must
# have the go.sum hash before it is extracted, and the extracted tree must hash to it again.
# `--check` recomputes the hash of the extracted tree, so an edited, added or removed file fails
# it. Like the TiDB tree, the extracted trees are read-only (chmod a-w) and carry a stamp
# (.client-go-reference-stamp) of the pin they were built from.
set -euo pipefail

root=$(cd "$(dirname "$0")/.." && pwd)
check=0
only=""
for arg in "$@"; do
  case "$arg" in
    --check) check=1 ;;
    client-go|pd-client) [ -z "$only" ] || { echo "usage: $0 [--check] [client-go|pd-client]" >&2; exit 2; }; only=$arg ;;
    *) echo "usage: $0 [--check] [client-go|pd-client]" >&2; exit 2 ;;
  esac
done

fail() { echo "client-go-reference: $*" >&2; exit 1; }
case "${TIDB_REFERENCE_MIRROR:-}" in
  ""|release) ;;
  *) fail "TIDB_REFERENCE_MIRROR must be empty or 'release', got '$TIDB_REFERENCE_MIRROR'" ;;
esac

# The Go TiDB tree is the source of the versions and hashes; it is verified first.
if [ "$check" = 1 ]; then
  go_tree=$("$root/scripts/tidb-reference.sh" --check)
else
  go_tree=$("$root/scripts/tidb-reference.sh")
fi
tidb_tag=$(sed -n 's/^tag=//p' "$root/tidb-reference.lock")

cache=${CLIENT_GO_REFERENCE_CACHE:-${TIDB_REFERENCE_CACHE:-$HOME/.cache/tidb-rs}/gomod}
proxy=${CLIENT_GO_REFERENCE_PROXY:-https://proxy.golang.org}
proxy=${proxy%/}

# Module zip handling, in python3 (no Go needed). Subcommands:
#   escape PATH             the Go module proxy's case encoding of a module path or version
#   hashzip ZIP             h1 of a module zip, after checking its file names
#   hashdir DIR PREFIX      h1 of an extracted tree (every regular file except the stamp)
#   extract ZIP PREFIX DIR  extract the files under PREFIX/ into DIR (DIR must not exist)
gomod() {
  python3 -I - "$@" <<'PY'
import base64, hashlib, os, stat, sys, zipfile

STAMP = ".client-go-reference-stamp"

def die(msg):
    sys.stderr.write("client-go-reference: %s\n" % msg)
    sys.exit(1)

def hash1(names, open_fn):
    # golang.org/x/mod/sumdb/dirhash Hash1
    h = hashlib.sha256()
    for name in sorted(names):
        if "\n" in name:
            die("file name with a newline: %r" % name)
        f = hashlib.sha256()
        with open_fn(name) as r:
            for chunk in iter(lambda: r.read(1 << 16), b""):
                f.update(chunk)
        h.update(("%s  %s\n" % (f.hexdigest(), name)).encode())
    return "h1:" + base64.b64encode(h.digest()).decode()

def checked_zip(path, prefix=None):
    z = zipfile.ZipFile(path)
    seen = set()
    for info in z.infolist():
        name = info.filename
        parts = name.split("/")
        if (name.startswith("/") or "\\" in name or name.endswith("/")
                or any(p in ("", ".", "..") for p in parts)):
            die("%s: unsafe entry %r" % (path, name))
        if stat.S_ISLNK(info.external_attr >> 16):
            die("%s: symlink entry %r" % (path, name))
        if prefix is not None and not name.startswith(prefix + "/"):
            die("%s: entry %r is not under %s/" % (path, name, prefix))
        if name.lower() in seen:
            die("%s: duplicate entry %r" % (path, name))
        seen.add(name.lower())
    return z

def escape(s):
    return "".join("!" + c.lower() if "A" <= c <= "Z" else c for c in s)

cmd, args = sys.argv[1], sys.argv[2:]
if cmd == "escape":
    print(escape(args[0]))
elif cmd == "hashzip":
    z = checked_zip(args[0])
    print(hash1([i.filename for i in z.infolist()], z.open))
elif cmd == "hashdir":
    top, prefix = args
    names = {}
    for d, dirs, files in os.walk(top):
        for f in files:
            full = os.path.join(d, f)
            rel = os.path.relpath(full, top).replace(os.sep, "/")
            if rel == STAMP:
                continue
            if os.path.islink(full) or not os.path.isfile(full):
                die("%s: not a regular file" % full)
            names[prefix + "/" + rel] = full
    print(hash1(list(names), lambda n: open(names[n], "rb")))
elif cmd == "extract":
    path, prefix, dest = args
    z = checked_zip(path, prefix)
    os.mkdir(dest)
    for info in z.infolist():
        out = os.path.join(dest, *info.filename[len(prefix) + 1:].split("/"))
        os.makedirs(os.path.dirname(out), exist_ok=True)
        with z.open(info) as r, open(out, "xb") as w:
            for chunk in iter(lambda: r.read(1 << 16), b""):
                w.write(chunk)
else:
    die("unknown subcommand " + cmd)
PY
}

# One module: verify (and in ensure mode fetch) it, print its tree's path.
reference() {
  local short=$1 mod=$2
  local ver want
  # Exactly one require line in go.mod, no replace of the module, exactly one h1 line in go.sum.
  ver=$(awk -v m="$mod" '$1 == m && $2 ~ /^v/ { print $2 }' "$go_tree/go.mod")
  [ -n "$ver" ] && [ "$(echo "$ver" | wc -l)" = 1 ] ||
    fail "$go_tree/go.mod: expected one require line for $mod, got: '$ver'"
  # A replace of the module, inside a `replace (...)` block or as a single top-level line, with or
  # without a version on the left: `mod [ver] => ...` or `replace mod [ver] => ...`.
  ! awk -v m="$mod" '
      ($1 == m && ($2 == "=>" || $3 == "=>")) ||
      ($1 == "replace" && $2 == m && ($3 == "=>" || $4 == "=>")) { found = 1 }
      END { exit !found }' "$go_tree/go.mod" ||
    fail "$go_tree/go.mod replaces $mod; the reference must follow the replacement (not supported)"
  want=$(awk -v m="$mod" -v v="$ver" '$1 == m && $2 == v { print $3 }' "$go_tree/go.sum")
  [[ "$want" =~ ^h1:[A-Za-z0-9+/]{43}=$ ]] ||
    fail "$go_tree/go.sum: expected one h1 line for $mod $ver, got: '$want'"

  local prefix="$mod@$ver"
  local dest="$cache/$short-$ver"
  local stamp_file="$dest/.client-go-reference-stamp"
  local stamp="$mod $ver $want (go.sum of tidb $tidb_tag)"

  if [ -f "$stamp_file" ] && [ "$(cat "$stamp_file")" = "$stamp" ]; then
    local got
    got=$(gomod hashdir "$dest" "$prefix")
    if [ "$got" != "$want" ]; then
      [ "$check" = 1 ] && fail "$dest has been modified: its files hash to $got, go.sum has $want; run scripts/client-go-reference.sh"
      echo "client-go-reference: $dest has been modified (hash $got); extracting it again" >&2
    elif [ -n "$(find "$dest" ! -type l -perm -u+w -print -quit)" ]; then
      [ "$check" = 1 ] && fail "$dest has writable files; run scripts/client-go-reference.sh"
      chmod -R a-w "$dest"
      echo "$dest"
      return
    else
      echo "$dest"
      return
    fi
  elif [ "$check" = 1 ]; then
    if [ -f "$stamp_file" ]; then
      fail "$dest is stale (built from: $(cat "$stamp_file"); wanted: $stamp); run scripts/client-go-reference.sh"
    fi
    fail "$dest is missing; run scripts/client-go-reference.sh"
  elif [ -e "$dest" ] && [ ! -f "$stamp_file" ]; then
    fail "$dest exists but is not a fetched tree; move it away"
  fi

  mkdir -p "$cache"
  local zip="$cache/$short-$ver.zip"
  if ! { [ -f "$zip" ] && [ "$(gomod hashzip "$zip" 2>/dev/null)" = "$want" ]; }; then
    rm -f "$zip.part"
    if [ "${TIDB_REFERENCE_MIRROR:-}" = release ]; then
      local rel="reference-client-go-$tidb_tag" asset
      echo "client-go-reference: fetching $mod $ver from release $rel of dulao5/tidb-rs" >&2
      # REST only (gh release download uses GraphQL, which some sandboxes block).
      asset=$(gh api "repos/dulao5/tidb-rs/releases/tags/$rel" \
        --jq ".assets[] | select(.name==\"$short-$ver.zip\") | .id") || fail "release $rel not found"
      [ -n "$asset" ] || fail "release $rel has no $short-$ver.zip"
      gh api -H 'Accept: application/octet-stream' "repos/dulao5/tidb-rs/releases/assets/$asset" >"$zip.part"
    else
      echo "client-go-reference: fetching $mod $ver from $proxy" >&2
      curl -fsSL --retry 3 -o "$zip.part" "$proxy/$(gomod escape "$mod")/@v/$(gomod escape "$ver").zip" ||
        fail "download of $mod $ver from $proxy failed"
    fi
    local got
    got=$(gomod hashzip "$zip.part") || { rm -f "$zip.part"; fail "downloaded zip of $mod $ver is not a valid module zip"; }
    if [ "$got" != "$want" ]; then
      rm -f "$zip.part"
      fail "h1 mismatch for $mod $ver: got $got, go.sum of tidb $tidb_tag has $want"
    fi
    mv "$zip.part" "$zip"
  fi

  echo "client-go-reference: extracting to $dest" >&2
  work="$dest.tmp.$$"
  rm -rf "$work"
  gomod extract "$zip" "$prefix" "$work"
  local got
  got=$(gomod hashdir "$work" "$prefix")
  [ "$got" = "$want" ] || fail "extracted $mod $ver hashes to $got, go.sum has $want"
  echo "$stamp" >"$work/.client-go-reference-stamp"
  chmod -R a-w "$work"
  if [ -e "$dest" ]; then
    chmod -R u+w "$dest"
    rm -rf "$dest"
  fi
  mv "$work" "$dest"
  work=""
  echo "$dest"
}

# An interrupted extraction must not leave a half-extracted (possibly read-only) directory.
work=""
remove_work() {
  if [ -n "$work" ] && [ -e "$work" ]; then
    chmod -R u+w "$work" 2>/dev/null || true
    rm -rf "$work"
  fi
}
trap remove_work EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

if [ -z "$only" ] || [ "$only" = client-go ]; then reference client-go github.com/tikv/client-go/v2; fi
if [ -z "$only" ] || [ "$only" = pd-client ]; then reference pd-client github.com/tikv/pd/client; fi
