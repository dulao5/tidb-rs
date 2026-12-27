#!/usr/bin/env python3
"""Random queries with parameters on Go TiDB (A) and tidb-rs (B): PREPARE, then EXECUTE with values
1, 2 and 1 again, so that the third run can use the plan made for the first values.

    params.py [-a host:port] [-b host:port] [--explain] <count> <output dir> <seed>...

Compares rows (as triage.py does: equal values, any order), error codes and @@last_plan_from_cache,
one thread per seed. Differences go to <output dir>/<seed>.jsonl, counts to standard output.
--explain compares the text of EXPLAIN instead, without parameters. Needs PyMySQL and database randq
(run.sh setup). Exit status 1 when anything differed.
"""

import argparse
import collections
import json
import os
import re
import threading

import pymysql

import gen
from triage import cell

LOST = (0, 2006, 2013)
# Families whose literals stay literals: `date '...'` and the like take no parameter.
FIXED = ("date", "dtime", "dur", "json", "bool", "bin")


class ParamGenerator(gen.Generator):
    """Marks some literals as \\x01<value 1>\\x02<value 2>\\x03."""

    def lit(self, f):
        first = super().lit(f)
        if f in FIXED or first == "null" or self.r.random() < 0.4:
            return first
        return f"\x01{first}\x02{super().lit(f)}\x03"


def split_params(marked):
    """The statement with `?` and the list of (value 1, value 2)."""
    params = re.findall("\x01(.*?)\x02(.*?)\x03", marked, flags=re.S)
    return re.sub("\x01.*?\x03", "?", marked, flags=re.S), params


class Pair:
    """One connection to each side; a statement runs on both at the same time."""

    def __init__(self, a, b):
        self.addresses = (a, b)
        self.connections = [self.connect(a), self.connect(b)]

    @staticmethod
    def connect(address):
        host, port = address.rsplit(":", 1)
        c = pymysql.connect(
            host=host,
            port=int(port),
            user="root",
            database="randq",
            charset="utf8mb4",
            autocommit=True,
            read_timeout=40,
            use_unicode=False,
            conv={},
        )
        with c.cursor() as cur:
            cur.execute("set time_zone='+00:00'")
            cur.execute("set group_concat_max_len=4194304")
            cur.execute("set max_execution_time=20000")
        return c

    def run_one(self, side, sql):
        try:
            with self.connections[side].cursor() as cur:
                cur.execute(sql)
                return ("rows", cur.fetchall())
        except pymysql.err.Error as e:
            code = e.args[0] if e.args else 0
            if code in LOST:
                self.connections[side] = self.connect(self.addresses[side])
                return ("lost", str(e.args)[:200])
            return ("error", code, str(e.args[1])[:200])

    def run(self, sql):
        out = [("lost", "no answer")] * 2

        def one(side):
            out[side] = self.run_one(side, sql)

        threads = [threading.Thread(target=one, args=(side,)) for side in (0, 1)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        return out


def normal(rows):
    return collections.Counter(
        tuple(None if v is None else cell(v.decode("utf8", "backslashreplace")) for v in r) for r in rows
    )


def differs(a, b):
    if a[0] != b[0] or a[0] == "lost":
        return True
    if a[0] == "error":
        return a[1] != b[1]
    return a[1] != b[1] and normal(a[1]) != normal(b[1])


def same_text(a, b):
    return a == b or (a[0] == b[0] == "error" and a[1] == b[1])


class Worker:
    def __init__(self, args, seed):
        self.args, self.seed = args, seed
        self.pair = Pair(args.a, args.b)
        self.counts = collections.Counter()
        self.failed = True  # until the last statement is done

    def record(self, out, kind, sql, a, b, values=None):
        self.counts["differs: " + kind] += 1
        r = dict(kind=kind, query=sql, values=values, a=repr(a)[:3000], b=repr(b)[:3000])
        out.write(json.dumps(r, ensure_ascii=False) + "\n")

    def explain(self, out, sql):
        a, b = self.pair.run("explain " + sql)
        self.counts["explain"] += 1
        if not same_text(a, b):
            self.record(out, "explain", sql, a, b)

    def execute(self, out, marked):
        sql, params = split_params(marked)
        a, b = self.pair.run("prepare s from " + gen.q(sql))
        if a[0] != "rows" or b[0] != "rows":
            self.counts["prepare error"] += 1
            if differs(a, b):
                self.record(out, "prepare", sql, a, b)
            return
        using = " using " + ", ".join(f"@p{i}" for i in range(len(params))) if params else ""
        for k in (0, 1, 0):
            values = [p[k] for p in params]
            for i, v in enumerate(values):
                self.pair.run(f"set @p{i}={v}")
            a, b = self.pair.run("execute s" + using)
            cache_a, cache_b = self.pair.run("select @@last_plan_from_cache")
            self.counts["execute"] += 1
            self.counts["from cache on A"] += cache_a[1] == ((b"1",),)
            if differs(a, b):
                self.record(out, "result", sql, a, b, values)
            elif cache_a != cache_b:
                self.record(out, "cache", sql, cache_a, cache_b, values)
            if "lost" in (a[0], b[0]):
                return

    def run(self):
        generator = (gen.Generator if self.args.explain else ParamGenerator)(self.seed)
        with open(os.path.join(self.args.out, f"{self.seed}.jsonl"), "w", encoding="utf-8") as out:
            for _ in range(self.args.count):
                (self.explain if self.args.explain else self.execute)(out, generator.query())
        self.failed = any(k.startswith("differs") for k in self.counts)
        print(f"seed {self.seed}: {dict(self.counts)}", flush=True)


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("-a", default="127.0.0.1:4000")
    p.add_argument("-b", default="127.0.0.1:4001")
    p.add_argument("--explain", action="store_true")
    p.add_argument("count", type=int)
    p.add_argument("out")
    p.add_argument("seeds", type=int, nargs="+")
    args = p.parse_args()
    os.makedirs(args.out, exist_ok=True)
    workers = [Worker(args, seed) for seed in args.seeds]
    threads = [threading.Thread(target=w.run) for w in workers]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    raise SystemExit(any(w.failed for w in workers))


if __name__ == "__main__":
    main()
