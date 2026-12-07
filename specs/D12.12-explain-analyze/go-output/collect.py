#!/usr/bin/env python3
"""Collect the Go baseline of EXPLAIN ANALYZE for the statement list (spec section 5.2).

    python3 collect.py [--host 127.0.0.1] [--port 27000] [--runs 3] [--warmup 2] [--out DIR]

Also collects tidb-rs (`--port <tidb-rs> --out <dir>`): a statement it rejects is skipped.
Compare the two directories with compare.py.

For each statement in statements.sql and each format (default, brief, verbose, tidb_json) runs
`warmup` unrecorded EXPLAIN ANALYZE, then `runs` recorded ones, and writes
<out>/<name>.<format>.json: {sql, format, columns: [...wire metadata...], runs: [[row, ...], ...]}.
env.json records the server version and the session settings the comparison fixes.
"""
import argparse
import json
import os
import re

import pymysql

FORMATS = [("default", ""), ("brief", "format='brief' "), ("verbose", "format='verbose' "),
           ("tidb_json", "format='tidb_json' ")]
# Fixed explicitly at their defaults (spec section 5.1: they change loops / actRows batching).
SESSION = ["set @@session.tidb_max_chunk_size = 1024", "set @@session.tidb_init_chunk_size = 32"]


def statements(path):
    out, name = [], None
    for line in open(path, encoding="utf-8"):
        line = line.strip()
        m = re.match(r"-- name: (\S+)", line)
        if m:
            name = m.group(1)
        elif line and not line.startswith("--"):
            out.append((name, line.rstrip(";")))
            name = None
    return out


def field_meta(cur):
    return [{"name": f.name, "org_name": f.org_name, "table": f.table_name, "org_table": f.org_table,
             "type_code": f.type_code, "length": f.length, "charsetnr": f.charsetnr,
             "flags": f.flags, "scale": f.scale} for f in cur._result.fields]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", type=int, default=27000)
    ap.add_argument("--runs", type=int, default=3)
    ap.add_argument("--warmup", type=int, default=2)
    here = os.path.dirname(os.path.abspath(__file__))
    ap.add_argument("--out", default=here)
    ap.add_argument("--statements", default=os.path.join(here, "statements.sql"))
    a = ap.parse_args()
    conn = pymysql.connect(host=a.host, port=a.port, user="root", database="tpch", autocommit=True)
    cur = conn.cursor()
    for s in SESSION:
        try:
            cur.execute(s)
        except pymysql.MySQLError as e:  # tidb-rs: not settable yet (the defaults are the same)
            print("session:", s, e)
    env = {"session": SESSION}
    for q in ["select tidb_version()",
              "show config where name = 'tikv-client.copr-cache.capacity-mb' and type = 'tidb'",
              "show variables where variable_name in ('tidb_enable_paging', 'tidb_min_paging_size', "
              "'tidb_distsql_scan_concurrency', 'tidb_executor_concurrency', 'tidb_max_chunk_size', "
              "'tidb_init_chunk_size', 'tidb_index_lookup_size', 'tidb_index_lookup_concurrency', "
              "'tidb_enable_resource_control', 'tidb_enable_collect_execution_info')"]:
        try:
            cur.execute(q)
            env[q] = [list(map(str, r)) for r in cur.fetchall()]
        except pymysql.MySQLError as e:
            env[q] = str(e)
    with open(os.path.join(a.out, "env.json"), "w", encoding="utf-8") as f:
        json.dump(env, f, indent=1, ensure_ascii=False)
        f.write("\n")
    for name, sql in statements(a.statements):
        for fmt, clause in FORMATS:
            q = f"explain analyze {clause}{sql}"
            try:
                for _ in range(a.warmup):
                    cur.execute(q)
                    cur.fetchall()
            except pymysql.MySQLError as e:  # tidb-rs: not on the new stack yet
                print(name, fmt, "error:", e)
                continue
            runs, cols = [], None
            for _ in range(a.runs):
                cur.execute(q)
                rows = cur.fetchall()
                cols = field_meta(cur)
                runs.append([[None if v is None else (v.decode() if isinstance(v, bytes) else str(v))
                              for v in r] for r in rows])
            with open(os.path.join(a.out, f"{name}.{fmt}.json"), "w", encoding="utf-8") as f:
                json.dump({"sql": sql, "format": fmt, "columns": cols, "runs": runs}, f, indent=1,
                          ensure_ascii=False)
                f.write("\n")
            print(name, fmt, len(runs[0]), "rows")


if __name__ == "__main__":
    main()
