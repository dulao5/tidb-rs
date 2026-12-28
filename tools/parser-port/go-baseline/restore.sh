#!/bin/sh
# Record TiDB's Restore() text for SQL statements, one per line of <sql-file> ('#' lines and
# blank lines are skipped), as JSON lines {"src", "restore"} (or {"src", "error"}) on stdout.
# The first output line is a provenance record {"_generated": ...} naming the TiDB commit.
# Usage: tools/parser-port/go-baseline/restore.sh <tidb-checkout> <sql-file> [restore | tables]
#   `tables` records {"src", "tables"} instead: the table names in the AST, sorted.
#   <tidb-checkout> is a git checkout or the reference tree of scripts/tidb-reference.sh.
# Builds main.go in a temporary module like bench.sh (nothing is written into the checkout).
set -eu
MODE=${3:-restore}
TIDB=$(cd "$1" && pwd)
if [ -e "$TIDB/.git" ]; then
  COMMIT=$(git -C "$TIDB" rev-parse --short=10 HEAD 2>/dev/null || echo unknown)
  if ! git -C "$TIDB" diff --quiet HEAD -- pkg/parser 2>/dev/null; then
    COMMIT="$COMMIT+dirty"
  fi
elif [ -f "$TIDB/.tidb-reference-stamp" ]; then
  # The pinned reference tree of scripts/tidb-reference.sh (see ../regen.sh).
  COMMIT=$(awk '{ print $2 " (" substr($3, 1, 10) ")" }' "$TIDB/.tidb-reference-stamp")
else
  COMMIT=unknown
fi
SQL=$(cd "$(dirname "$2")" && pwd)/$(basename "$2")
HERE=$(cd "$(dirname "$0")" && pwd)
TMP=$(mktemp -d)
trap 'rm -rf "$TMP"' EXIT
cp "$HERE/main.go" "$TMP/main.go"
cd "$TMP"
go mod init goparserestore >/dev/null 2>&1
go mod edit -require=github.com/pingcap/tidb/pkg/parser@v0.0.0 \
  -replace=github.com/pingcap/tidb/pkg/parser="$TIDB/pkg/parser"
go mod tidy >/dev/null 2>&1
go build -o goparse .
echo "{\"_generated\": \"by tools/parser-port/go-baseline/restore.sh from $(basename "$SQL") with pkg/parser of TiDB $COMMIT\"}"
./goparse "$MODE" "$SQL"
