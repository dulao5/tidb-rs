#!/usr/bin/env python3
"""Sort the mismatches of random-query runs and print the ones worth reading.

    triage.py [--warnings] [-n N] <run.sh output dir>/<seed>...

Random queries often have more than one right answer, for example which of 'a' and 'A' a GROUP BY
returns. This hides such differences, so a hidden mismatch is NOT proof that the two sides agree;
`ab`'s mismatches.jsonl keeps them all. Groups:

  shown         printed, one per statement
  repeated      the same statement again (the other protocol)
  equal         the same rows once values that MySQL treats as equal are made equal, or more than 20
                rows of which ab names no row that only one side has
  other row     the same error, about the value of another row
  warnings      only the warnings differ (--warnings prints these instead)
  warning order the same warnings in another order
"""

import argparse
import collections
import json
import os
import re

NUMBER = re.compile(r"-?\d+\.\d+(e[+-]?\d+)?(f64)?|-?\d+(\.\d+)?e[+-]?\d+(f64)?")


def cell(v):
    """`v` in a form that is the same for values that compare equal: case, accents, trailing
    spaces, the last digits of a DOUBLE, negative zero."""
    v = v.strip('"').lower().replace("ß", "ss").replace("é", "e").rstrip(" ")
    if NUMBER.fullmatch(v):
        v = "%.12g" % float(v.replace("f64", ""))
    return "0" if v in ("-0", "-0.0", "0.0") else re.sub(r"\s+", " ", v)


def rows(side):
    return collections.Counter(tuple(cell(c) for c in r) for r in side["rows"])


def same_error_other_value(line):
    """`error: message A=... B=...` where only the quoted value differs."""
    if not line.startswith("error: message") or "B=" not in line:
        return False
    a, b = line.split("B=", 1)
    a = a.split("A=", 1)[-1]
    return a.split("'")[0].strip(' "') == b.split("'")[0].strip(' "')


def group(m):
    """The group of one record of mismatches.jsonl."""
    diff, a, b = m["diff"], m["a"], m["b"]
    if all(d.startswith("warning") for d in diff):
        reordered = any("same rows in a different order" in d for d in diff)
        return "warning order" if reordered else "warnings"
    first = diff[0]
    if same_error_other_value(first):
        return "other row"
    if first.startswith("error"):
        return "shown"
    has_rows = a.get("rows") is not None and b.get("rows") is not None
    if has_rows and "col[" not in first and a.get("row_count") == b.get("row_count"):
        if rows(a) == rows(b) or (a["row_count"] > 20 and "only in" not in first):
            return "equal"
    return "shown"


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--warnings", action="store_true", help="print the warning differences instead")
    p.add_argument("-n", type=int, default=100, help="print at most N statements")
    p.add_argument("dirs", nargs="+")
    args = p.parse_args()
    wanted = "warnings" if args.warnings else "shown"
    counts = collections.Counter()
    printed = 0
    for d in args.dirs:
        seen = set()
        with open(os.path.join(d, "mismatches.jsonl"), encoding="utf-8") as f:
            for line in f:
                m = json.loads(line)
                kind = group(m)
                if kind == wanted and m["source"] in seen:
                    kind = "repeated"
                counts[kind] += 1
                if kind != wanted:
                    continue
                seen.add(m["source"])
                if printed < args.n:
                    printed += 1
                    print(f"## {m['source']} {m['protocol']}\n  {m['query'][:800]}")
                    for x in m["diff"][:3]:
                        print("   -", x[:360])
    print(dict(counts))


if __name__ == "__main__":
    main()
