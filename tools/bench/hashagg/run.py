#!/usr/bin/env python3
"""SQL-level hash aggregation benchmark of N6 (specs/exceptions/N6-hashagg/spec.md §3, §6.3 P2).

  python3 tools/bench/hashagg/run.py --port 4001 --pid <tidb-server pid> [--queries A1,A2] [--runs 7]

Runs each query of queries.tsv (name<TAB>SQL, TPC-H SF1 in database `tpch`) once as a warm-up,
then --runs times, and prints per query the median wall time, the median process CPU of --pid
(utime + stime from /proc, so the whole server: coprocessor decoding and Projection included),
the row count, an md5 of the sorted result (compare it between Go and tidb-rs), and the
process RSS / high-water mark after the runs. Run Go (:4000) and tidb-rs alternately on the
same machine and data; the spec reports medians of at least 10 runs.

A3 needs `NOT LIKE` (D08.6) on the new stack; it errors until then.
"""

import argparse
import hashlib
import os
import statistics
import subprocess
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))


def proc_cpu(pid):
    f = open(f"/proc/{pid}/stat").read().rsplit(")", 1)[1].split()
    return (int(f[11]) + int(f[12])) / os.sysconf("SC_CLK_TCK")


def proc_mem(pid, key):
    for line in open(f"/proc/{pid}/status"):
        if line.startswith(key):
            return int(line.split()[1]) / 1024
    return 0.0


def run(port, sql):
    t = time.time()
    r = subprocess.run(
        ["mysql", "-h127.0.0.1", f"-P{port}", "-uroot", "-Dtpch", "-N", "-e", sql],
        capture_output=True,
        text=True,
    )
    dt = time.time() - t
    if r.returncode:
        raise SystemExit(f"error on port {port}: {r.stderr[:300]}")
    return dt, r.stdout


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--port", type=int, required=True)
    ap.add_argument("--pid", type=int, required=True)
    ap.add_argument("--queries", default="")
    ap.add_argument("--runs", type=int, default=7)
    ap.add_argument("--file", default=os.path.join(HERE, "queries.tsv"))
    a = ap.parse_args()
    names = set(a.queries.split(",")) if a.queries else None
    for line in open(a.file):
        if not line.strip():
            continue
        name, sql = line.rstrip("\n").split("\t", 1)
        if names and name not in names:
            continue
        run(a.port, sql)  # warm-up
        walls, cpus = [], []
        out = ""
        for _ in range(a.runs):
            c0 = proc_cpu(a.pid)
            dt, out = run(a.port, sql)
            cpus.append(proc_cpu(a.pid) - c0)
            walls.append(dt)
        rows = out.splitlines()
        md5 = hashlib.md5("\n".join(sorted(rows)).encode()).hexdigest()[:8]
        print(
            f"{name}\tport={a.port}\twall_ms={statistics.median(walls) * 1000:.0f}"
            f"\tcpu_ms={statistics.median(cpus) * 1000:.0f}\trows={len(rows)}\tmd5={md5}"
            f"\trss_mb={proc_mem(a.pid, 'VmRSS'):.0f}\thwm_mb={proc_mem(a.pid, 'VmHWM'):.0f}",
            flush=True,
        )


if __name__ == "__main__":
    sys.exit(main())
