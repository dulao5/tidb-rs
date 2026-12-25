#!/bin/sh
# Regenerate the parser inputs that are derived from a TiDB checkout:
#
#   crates/parser/grammar/tidb_typed.y       typed grmtools grammar (convert_typed.py + handport.py)
#   crates/parser/grammar/typed_report.json  type-inference / action-kind statistics
#   crates/parser/src/gen_types.rs           stub types for Go AST types not yet hand-written
#   crates/parser/src/keywords_gen.rs        keyword tables from misc.go
#   crates/parser/src/charset_gen.rs         charset / collation tables from charset/charset.go
#   crates/parser/tests/data/all_cases.jsonl test corpus from parser_test.go
#
# Usage: tools/parser-port/regen.sh <tidb-checkout> [--check | --check-tables]
#
#   <tidb-checkout>   root of a TiDB checkout, or the pinned reference tree printed by
#                     scripts/tidb-reference.sh (read-only; nothing is written there)
#   --check           regenerate into a temp dir and fail if any committed file differs
#                     (does not modify the working tree; also runs check_handport.py).
#   --check-tables    also build goyacc from the checkout (into a temp dir), and check that
#                     goyacc's LALR automaton and ours are isomorphic (compare_tables.py).
#                     Needs `go`; rebuilds crates/parser with TIDB_PARSER_DUMP_TABLE set.
#
# Generated files carry the TiDB commit in their header. Commit them together with any change
# to handport.py / convert_typed.py / crates/parser/src/ast.rs.
set -eu

if [ $# -lt 1 ]; then
  sed -n '2,22p' "$0"
  exit 2
fi
TIDB=$(cd "$1" && pwd)
MODE=${2:-}
case "$MODE" in
  ""|--check|--check-tables) ;;
  *) echo "unknown option: $MODE (expected --check or --check-tables)" >&2; exit 2 ;;
esac
P=$TIDB/pkg/parser
HERE=$(cd "$(dirname "$0")" && pwd)
REPO=$(cd "$HERE/../.." && pwd)
CRATE=$REPO/crates/parser
PY="python3 -I -B"

[ -f "$P/parser.y" ] || { echo "no $P/parser.y" >&2; exit 1; }
if [ -e "$TIDB/.git" ]; then
  COMMIT=$(git -C "$TIDB" rev-parse --short=10 HEAD 2>/dev/null || echo unknown)
  if ! git -C "$TIDB" diff --quiet HEAD -- pkg/parser 2>/dev/null; then
    COMMIT="$COMMIT+dirty"
  fi
elif [ -f "$TIDB/.tidb-reference-stamp" ]; then
  # The pinned reference tree of scripts/tidb-reference.sh (a source archive, not a git
  # checkout): its stamp is "<repo> <tag> <commit> <sha256>"; the script verified the tree.
  COMMIT=$(awk '{ print $2 " (" substr($3, 1, 10) ")" }' "$TIDB/.tidb-reference-stamp")
else
  COMMIT=unknown
fi
export PARSER_PORT_SOURCE="TiDB $COMMIT"
echo "source: $PARSER_PORT_SOURCE ($P)"

if [ "$MODE" = "--check" ]; then
  TMP=$(mktemp -d)
  trap 'rm -rf "$TMP"' EXIT
  mkdir -p "$TMP/grammar" "$TMP/src" "$TMP/tests/data"
  $PY "$HERE/convert_typed.py" "$P/parser.y" "$TMP/grammar/tidb_typed.y" \
    "$TMP/src/gen_types.rs" "$TMP/grammar/typed_report.json" >/dev/null
  $PY "$HERE/gen_keywords.py" "$P/misc.go" "$TMP/src/keywords_gen.rs" "$P/keywords.go"
  $PY "$HERE/gen_charset.py" "$P/charset/charset.go" "$TMP/src/charset_gen.rs"
  $PY "$HERE/extract_tests.py" "$P/parser_test.go" "$TMP/tests/data/all_cases.jsonl"
  $PY "$HERE/check_handport.py"
  FAILED=0
  for rel in \
    grammar/tidb_typed.y \
    grammar/typed_report.json \
    src/gen_types.rs \
    src/keywords_gen.rs \
    src/charset_gen.rs \
    tests/data/all_cases.jsonl
  do
    if ! diff -u "$CRATE/$rel" "$TMP/$rel"; then
      echo "regen.sh --check: crates/parser/$rel is out of date" >&2
      FAILED=1
    fi
  done
  if [ "$FAILED" -ne 0 ]; then
    echo "Update tools/parser-port/handport.py (not generated files directly) and run:" >&2
    echo '  tools/parser-port/regen.sh "$(scripts/tidb-reference.sh)"' >&2
    exit 1
  fi
  echo "regen.sh --check: all 6 generated parser files match"
  exit 0
fi

$PY "$HERE/convert_typed.py" "$P/parser.y" "$CRATE/grammar/tidb_typed.y" \
  "$CRATE/src/gen_types.rs" "$CRATE/grammar/typed_report.json" >/dev/null
$PY "$HERE/gen_keywords.py" "$P/misc.go" "$CRATE/src/keywords_gen.rs" "$P/keywords.go"
$PY "$HERE/gen_charset.py" "$P/charset/charset.go" "$CRATE/src/charset_gen.rs"
$PY "$HERE/extract_tests.py" "$P/parser_test.go" "$CRATE/tests/data/all_cases.jsonl"
echo "regenerated grammar, gen_types.rs, keywords_gen.rs, charset_gen.rs and the test corpus"

if [ "$MODE" = "--check-tables" ]; then
  TMP=$(mktemp -d)
  (cd "$P" && go build -o "$TMP/goyacc" ./goyacc)
  "$TMP/goyacc" -o "$TMP/parser.go" -v "$TMP/y.output" "$P/parser.y" >/dev/null
  # build.rs reruns when this variable changes and writes the lrtable automaton there.
  (cd "$REPO" && TIDB_PARSER_DUMP_TABLE="$TMP/lrtable_dump.txt" cargo build -p tidb-parser)
  $PY "$HERE/compare_tables.py" "$TMP/y.output" "$TMP/lrtable_dump.txt"
  rm -rf "$TMP"
fi
