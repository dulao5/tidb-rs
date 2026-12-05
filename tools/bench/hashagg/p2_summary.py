#!/usr/bin/env python3
"""Summarise tools/bench/hashagg/p2.sh output (N6 spec §6.3 P2).

  p2_summary.py p2.txt

Per query and side (go, faithful, flat): the median over rounds of run.py's per-round median
process CPU and wall time, with a 95% bootstrap interval (10,000 resamples, fixed seed); the
peak RSS of tidb-rs (hwm, one process per query and round); per-round ratios (flat / faithful,
X / go, same round) summarised the same way; and whether every side returned the same rows.
"""

import random
import statistics
import sys
from collections import defaultdict


def ci(xs, rng):
    if len(xs) < 2:
        return xs[0], xs[0], xs[0]
    meds = sorted(statistics.median(rng.choices(xs, k=len(xs))) for _ in range(10000))
    return statistics.median(xs), meds[249], meds[9749]


def fmt(t, digits=0):
    m, lo, hi = t
    return f"{m:,.{digits}f} [{lo:,.{digits}f}, {hi:,.{digits}f}]"


def main():
    data = defaultdict(dict)  # (query, side) -> {round: fields}
    for line in open(sys.argv[1]):
        f = dict(kv.split("=", 1) for kv in line.split("\t")[:2])
        parts = line.rstrip("\n").split("\t")
        q = parts[2]
        fields = dict(kv.split("=", 1) for kv in parts[3:])
        data[(q, f["side"])][int(f["round"])] = fields
    rng = random.Random(6)
    print(
        "| query | side | CPU ms | wall ms | peak RSS MiB (tidb-rs) | CPU flat/faithful "
        "| CPU ×Go | wall ×Go | rows / md5 |"
    )
    print("|---|---|--:|--:|--:|--:|--:|--:|---|")
    for q in sorted({k[0] for k in data}):
        go = data.get((q, "go"), {})
        fa = data.get((q, "faithful"), {})
        md5s = {v["md5"] for s in ("go", "faithful", "flat") for v in data.get((q, s), {}).values()}
        rows = {v["rows"] for s in ("go", "faithful", "flat") for v in data.get((q, s), {}).values()}
        same = f"{'/'.join(sorted(rows))} rows, " + ("same" if len(md5s) == 1 else f"DIFFER {sorted(md5s)}")
        for side in ("go", "faithful", "flat"):
            d = data.get((q, side), {})
            if not d:
                continue
            rs = sorted(d)
            cpu = ci([float(d[r]["cpu_ms"]) for r in rs], rng)
            wall = ci([float(d[r]["wall_ms"]) for r in rs], rng)
            hwm = "—" if side == "go" else fmt(ci([float(d[r]["hwm_mb"]) for r in rs], rng))
            r_fa = x_go = w_go = "—"
            if side == "flat" and fa:
                common = [r for r in rs if r in fa]
                r_fa = fmt(ci([float(d[r]["cpu_ms"]) / max(float(fa[r]["cpu_ms"]), 1) for r in common], rng), 2)
            if side != "go" and go:
                common = [r for r in rs if r in go]
                x_go = fmt(ci([float(d[r]["cpu_ms"]) / max(float(go[r]["cpu_ms"]), 1) for r in common], rng), 2)
                w_go = fmt(ci([float(d[r]["wall_ms"]) / max(float(go[r]["wall_ms"]), 1) for r in common], rng), 2)
            print(f"| {q} | {side} | {fmt(cpu)} | {fmt(wall)} | {hwm} | {r_fa} | {x_go} | {w_go} | {same} |")


if __name__ == "__main__":
    main()
