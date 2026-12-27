#!/usr/bin/env python3
"""Sort the mismatches of random-query runs and print the ones worth reading.

    triage.py [--group NAME] [-n N] <run.sh output dir>/<seed>...

Random queries often have more than one right answer, for example which of 'a' and 'A' a GROUP BY
returns. Such a mismatch goes to another group than `shown`. That is not proof that the two sides
agree: read those groups too now and then (--group). Groups:

  shown         everything that no other group takes
  equal         rows that may differ by the rules of `same_rows`
  other row     an error about a value ("Truncated incorrect ... value: 'x'"), same code, other value
  warnings      only the warnings differ
  warning order the same warnings in another order

Each group counts a statement once per different diff, `repeated` is the rest (usually the same
difference in the other protocol).
"""

import argparse
import collections
import json
import os
import re

# Statements that return one of several values that compare equal under the column's collation (the
# result's metadata has the connection's collation, so the column's own is not known here), or
# whose ORDER BY has such ties at the LIMIT.
PICKS_ONE = re.compile(r"\b(group by|distinct|union|except|intersect|limit)\b|\b(min|max|greatest|least)\(")
VALUE_ERROR = re.compile(r"((?:Truncated incorrect|Incorrect) [\w ]*value: )'")


def fold(v):
    """A string value (in quotes) without what collations ignore: case, accents, trailing spaces."""
    return v[1:-1].lower().replace("ß", "ss").replace("é", "e").rstrip(" ")


def rows(side, fold_strings):
    """The rows with a form of each value that is the same for values that may stand for each other:
    DOUBLE and FLOAT with 12 digits, and with `fold_strings` character strings as `fold` gives them.
    Everything else, DECIMAL with its scale too, stays as it is."""
    kinds = []
    for c in side["columns"]:
        if c["type"].startswith(("DOUBLE", "FLOAT")):
            kinds.append("float")
        elif c["type"].startswith(("VAR_STRING", "STRING", "BLOB")) and not c["charset"].startswith("63("):
            kinds.append("string")
        else:
            kinds.append("exact")

    def cell(v, kind):
        if v == "NULL" or kind == "exact":
            return v
        if kind == "float":
            return float("%.12g" % float(re.sub(r"f(32|64)$", "", v.strip('"'))))
        return fold(v) if fold_strings and v.startswith('"') else v

    return [tuple(cell(v, k) for v, k in zip(r, kinds)) for r in side["rows"]]


def same_rows(m):
    """The rows are equal in the form of `rows`; strings are folded only when the statement picks one
    of several equal values. When ab reports a position, the order must be equal too: the rows that
    an ORDER BY over all columns, as gen.py writes it, may swap are those that are equal when folded."""
    a, b = m["a"], m["b"]
    for side in (a, b):  # ab wrote only the first --report-rows rows
        if side.get("rows") is None or len(side["rows"]) != side["row_count"]:
            return False
    folded = bool(PICKS_ONE.search(m["query"]))
    ra, rb = rows(a, folded), rows(b, folded)
    if collections.Counter(ra) != collections.Counter(rb):
        return False
    ordered = any(d.startswith("first differing row") for d in m["diff"])
    return not ordered or rows(a, True) == rows(b, True)


def group(m):
    """The group of one record of mismatches.jsonl."""
    diff = [d for d in m["diff"] if not d.startswith("warning")]
    if not diff:
        reordered = any("same rows in a different order" in d for d in m["diff"])
        return "warning order" if reordered else "warnings"
    if len(diff) == 1 and diff[0].startswith("error: message"):
        a, b = (VALUE_ERROR.match(m[side]["error"]["message"]) for side in "ab")
        if a and b and a[1] == b[1]:
            return "other row"
    row_diff = ("first differing row", "same rows in a different order")
    if all(d.startswith(row_diff) or re.match(r"\d+ row\(s\) only in", d) for d in diff) and same_rows(m):
        return "equal"
    return "shown"


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--group", default="shown", help="the group to print (default: shown)")
    p.add_argument("-n", type=int, default=100, help="print at most N statements")
    p.add_argument("dirs", nargs="+")
    args = p.parse_args()
    counts = collections.Counter()
    printed = 0
    for d in args.dirs:
        seen = set()
        with open(os.path.join(d, "mismatches.jsonl"), encoding="utf-8") as f:
            for line in f:
                m = json.loads(line)
                kind = group(m)
                key = (m["source"], kind, m["diff"][0])
                counts["repeated" if key in seen else kind] += 1
                if key in seen or kind != args.group:
                    continue
                seen.add(key)
                if printed < args.n:
                    printed += 1
                    print(f"## {m['source']} {m['protocol']}\n  {m['query'][:800]}")
                    for x in m["diff"][:3]:
                        print("   -", x[:360])
    print(dict(counts))


if __name__ == "__main__":
    main()
