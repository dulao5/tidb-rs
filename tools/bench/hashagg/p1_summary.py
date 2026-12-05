#!/usr/bin/env python3
"""Summarise tools/bench/hashagg/p1.sh outputs (N6 spec §6.3 P1).

  p1_summary.py rust.txt [go.txt]

Each input line is one process's result for one case (hashagg_bench's line format: the median
of that process's runs). Per case and kernel the table gives the median over processes (rounds)
of CPU, wall and the operator's peak tracker bytes, with a 95% bootstrap confidence interval of
that median; the ratio columns are per-round ratios (flat / faithful from the same process,
X / go from the same round), summarised the same way. Bootstrap: 10,000 resamples, fixed seed.
"""

import random
import re
import statistics
import sys
from collections import defaultdict

LINE = re.compile(
    r"key=(\w+) ndv=\s*(\d+) conc=(\d+) kernel=(\w[\w-]*) cpu=\s*([\d.]+)ms .*?"
    r"wall=\s*([\d.]+)ms(?: .*?peak=\s*(\d+)KiB)?"
)


def load(path):
    rounds = defaultdict(list)  # (key, ndv, conc, kernel) -> [(cpu, wall, peak)] in round order
    for line in open(path):
        m = LINE.search(line)
        if not m:
            continue
        key, ndv, conc, kernel, cpu, wall, peak = m.groups()
        rounds[(key, int(ndv), int(conc), kernel)].append(
            (float(cpu), float(wall), float(peak) if peak else None)
        )
    return rounds


def ci(xs, rng):
    if len(xs) < 2:
        return xs[0], xs[0], xs[0]
    meds = sorted(
        statistics.median(rng.choices(xs, k=len(xs))) for _ in range(10000)
    )
    return statistics.median(xs), meds[249], meds[9749]


def fmt(t, unit="", digits=0):
    m, lo, hi = t
    return f"{m:,.{digits}f}{unit} [{lo:,.{digits}f}, {hi:,.{digits}f}]"


def main():
    rs = load(sys.argv[1])
    go = load(sys.argv[2]) if len(sys.argv) > 2 else {}
    rng = random.Random(6)
    cases = sorted({k[:3] for k in rs}, key=lambda k: (k[0], k[2], k[1]))
    print(
        "| key | NDV | conc | kernel | CPU ms | wall ms | peak tracker KiB "
        "| CPU flat/faithful | peak flat/faithful | CPU ×Go | wall ×Go |"
    )
    print("|---|--:|--:|---|--:|--:|--:|--:|--:|--:|--:|")
    for case in cases:
        fa = rs.get(case + ("faithful",), [])
        fl = rs.get(case + ("flat",), [])
        g = go.get(case + ("go",), [])
        rows = [("faithful", fa), ("flat", fl)] + ([("go", g)] if g else [])
        for kernel, xs in rows:
            if not xs:
                continue
            cpu = ci([x[0] for x in xs], rng)
            wall = ci([x[1] for x in xs], rng)
            peaks = [x[2] for x in xs if x[2] is not None]
            peak = fmt(ci([p for p in peaks], rng)) if peaks else "—"
            r_cpu = r_peak = "—"
            if kernel == "flat" and fa:
                n = min(len(fa), len(fl))
                r_cpu = fmt(ci([fl[i][0] / fa[i][0] for i in range(n)], rng), digits=2)
                if peaks:
                    r_peak = fmt(ci([fl[i][2] / fa[i][2] for i in range(n)], rng), digits=2)
            x_go = w_go = "—"
            if g and kernel != "go":
                n = min(len(xs), len(g))
                x_go = fmt(ci([xs[i][0] / g[i][0] for i in range(n)], rng), digits=2)
                w_go = fmt(ci([xs[i][1] / g[i][1] for i in range(n)], rng), digits=2)
            print(
                f"| {case[0]} | {case[1]:,} | {case[2]} | {kernel} | {fmt(cpu, digits=1)} "
                f"| {fmt(wall, digits=1)} | {peak} | {r_cpu} | {r_peak} | {x_go} | {w_go} |"
            )


if __name__ == "__main__":
    main()
