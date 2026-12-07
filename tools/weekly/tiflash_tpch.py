#!/usr/bin/env python3
"""TPC-H with TiFlash replicas (weekly build, `tiflash` part; the TiFlash / MPP slice, step 0).

    tiflash_tpch.py replicas --a host:port [--db tpch] [--wait 1200]
        ALTER TABLE ... SET TIFLASH REPLICA 1 for every base table of the database, then wait
        until information_schema.tiflash_replica shows AVAILABLE = 1 (and PROGRESS = 1) for all.
    tiflash_tpch.py engines --a host:port --queries queries.sql --json go-engines.json
        Go TiDB's plan of every query (EXPLAIN FORMAT='brief', Go's default session settings):
        the storage engine it reads from: `mpp` (an mpp[tiflash] task), `tiflash` (a cop or
        batchCop task on TiFlash), `tikv` (TiKV only), `none` (no storage read).
    tiflash_tpch.py report --queries queries.sql --engines go-engines.json \
            --fallback ab-tiflash-fallback --strict ab-tiflash-strict --json tiflash-queries.json
        Per query: Go's engine, and for the --new-stack=fallback and --new-stack=strict tidb-rs
        what ran it (tidb-ab's coverage census, census.tsv: `new stack`, `fallback <reason>`,
        `error`, `skipped`) and whether the rows equal Go's (tidb-ab's verdict). The progress
        number is how many statements of the fallback round fell back with the reason DEF.MPP
        (the deferred TiFlash / MPP block); it goes to 0 when the slice is done.
"""

import argparse
import json
import re
import sys
import time
from collections import Counter

# The block whose fallbacks this part counts: the deferred TiFlash / MPP block.
MPP_BLOCK = "DEF.MPP"
# tidb-ab verdicts that mean "the same answer as Go" (docs/testing/result-comparison.md).
EQUAL = ("match", "both_error")


def connect(ep, db):
    import pymysql

    host, port = ep.split(":")
    return pymysql.connect(host=host, port=int(port), user="root", database=db, autocommit=True,
                           connect_timeout=5, read_timeout=600)


def queries(path):
    """[(name, first line, sql)] of the `-- Qn` sections of queries.sql (the setup is skipped)."""
    text = open(path).read()
    start = text.index("-- ab:test")
    out = []
    for m in re.finditer(r"-- (Q\d+)\n(.*?;)", text[start:], re.S):
        line = text[:start + m.start(2)].count("\n") + 1
        out.append((m.group(1), line, m.group(2).strip().rstrip(";")))
    return out


def cmd_replicas(args):
    conn = connect(args.a, args.db)
    with conn.cursor() as cur:
        cur.execute("SELECT table_name FROM information_schema.tables "
                    "WHERE table_schema = %s AND table_type = 'BASE TABLE' ORDER BY table_name", (args.db,))
        tables = [r[0] for r in cur.fetchall()]
        if not tables:
            sys.exit(f"no tables in {args.db}")
        for t in tables:
            cur.execute(f"ALTER TABLE `{args.db}`.`{t}` SET TIFLASH REPLICA 1")
        deadline = time.monotonic() + args.wait
        while True:
            cur.execute("SELECT table_name, available, progress FROM information_schema.tiflash_replica "
                        "WHERE table_schema = %s", (args.db,))
            rows = {r[0]: (int(r[1]), float(r[2])) for r in cur.fetchall()}
            waiting = [t for t in tables if rows.get(t, (0, 0))[0] != 1 or rows[t][1] < 1]
            if not waiting:
                break
            if time.monotonic() >= deadline:
                sys.exit(f"TiFlash replicas not available after {args.wait} s: "
                         + ", ".join(f"{t} {rows.get(t)}" for t in waiting))
            time.sleep(5)
    print(f"TiFlash replicas available: {', '.join(tables)}")


def engine_of(tasks):
    if any(t.startswith("mpp[") for t in tasks):
        return "mpp"
    if any("[tiflash]" in t for t in tasks):
        return "tiflash"
    if any("[tikv]" in t for t in tasks):
        return "tikv"
    return "none"


def cmd_engines(args):
    conn = connect(args.a, args.db)
    out = {}
    with conn.cursor() as cur:
        # The session settings that decide the engine, as Go has them by default (recorded, not set).
        cur.execute("SELECT @@tidb_isolation_read_engines, @@tidb_allow_mpp, @@tidb_enforce_mpp")
        settings = dict(zip(("tidb_isolation_read_engines", "tidb_allow_mpp", "tidb_enforce_mpp"),
                            map(str, cur.fetchone())))
        # Q15 reads the view of the setup section.
        text = open(args.queries).read()
        setup = text[text.index("-- ab:setup"):text.index("-- ab:test")]
        for stmt in re.sub(r"--[^\n]*", "", setup).split(";"):
            if stmt.strip():
                cur.execute(stmt)
        for name, _, sql in queries(args.queries):
            try:
                cur.execute("EXPLAIN FORMAT='brief' " + sql)
                rows = cur.fetchall()
                tasks = sorted({str(r[2]) for r in rows})
                out[name] = {"engine": engine_of(tasks), "tasks": tasks}
            except Exception as e:  # noqa: BLE001 - reported, the query is still run by tidb-ab
                out[name] = {"engine": "error", "error": str(e)[:200]}
            print(name, out[name], flush=True)
    json.dump({"settings": settings, "queries": out}, open(args.json, "w"), indent=1)


def census_rows(out_dir):
    """census.tsv of one tidb-ab run: [{line, protocol, path, reason, verdict}]."""
    try:
        with open(f"{out_dir}/census.tsv") as f:
            lines = [l.rstrip("\n").split("\t") for l in f if l.strip()]
    except OSError:
        return None
    head = lines[0]
    return [dict(zip(head, cells)) for cells in lines[1:]]


def outcome(r):
    """What ran the statement on tidb-rs, in a word or two."""
    if r["path"] == "new_stack":
        return "new stack"
    if r["path"] == "fallback":
        return "fallback " + MPP_BLOCK if r["reason"] == MPP_BLOCK else f"fallback ({r['reason']})"
    return f"{r['path']} ({r['reason']})" if r["reason"] else r["path"]


def per_query(rows, qs):
    """{Qn: [census rows]} by the statement's first line (each query runs per protocol)."""
    by_line = {line: name for name, line, _ in qs}
    out = {}
    for r in rows or []:
        name = by_line.get(int(r["line"]) if r["line"].isdigit() else -1)
        if name:
            out.setdefault(name, []).append(r)
    return out


def summarize(rs):
    """One cell: the outcomes of the statement's runs (text / binary protocol) and the verdicts."""
    if not rs:
        return {"outcome": "missing", "verdicts": [], "equal": None}
    outs = sorted({outcome(r) for r in rs})
    verdicts = sorted({r["verdict"] for r in rs})
    compared = [r["verdict"] for r in rs if r["verdict"] != "unsupported" and r["path"] != "skipped"]
    return {"outcome": " / ".join(outs), "verdicts": verdicts, "runs": len(rs),
            "mpp_fallbacks": sum(1 for r in rs if r["path"] == "fallback" and r["reason"] == MPP_BLOCK),
            # tidb-rs answered 1235 (in fallback mode: the PoC could not run it either).
            "unsupported": sum(1 for r in rs if r["verdict"] == "unsupported"),
            "equal": all(v in EQUAL for v in compared) if compared else None}


def equal_cell(cell):
    """The `rows equal` cell: yes / NO / not compared (tidb-rs answered 1235) / —."""
    if cell.get("equal") is True:
        return "yes"
    if cell.get("equal") is False:
        return "**NO**"
    return "no answer (1235)" if cell.get("unsupported") else "—"


def cmd_report(args):
    qs = queries(args.queries)
    engines = json.load(open(args.engines)) if args.engines else {"queries": {}}
    rounds = {}
    for mode, d in (("fallback", args.fallback), ("strict", args.strict)):
        rows = census_rows(d) if d else None
        rounds[mode] = per_query(rows, qs) if rows is not None else None
    table = {}
    for name, _, _ in qs:
        row = {"go_engine": engines["queries"].get(name, {}).get("engine", "missing")}
        for mode, pq in rounds.items():
            row[mode] = summarize(pq.get(name)) if pq is not None else {"outcome": "not run", "equal": None}
        table[name] = row
    totals = {}
    for mode, pq in rounds.items():
        if pq is None:
            totals[mode] = None
            continue
        c = Counter()
        for name in table:
            for r in pq.get(name, []):
                c["statements"] += 1
                c[outcome(r)] += 1
                c["mpp_fallbacks"] += r["path"] == "fallback" and r["reason"] == MPP_BLOCK
                c["mismatch"] += r["verdict"] == "mismatch"
        totals[mode] = dict(c)
    go = Counter(r["go_engine"] for r in table.values())
    res = {"block": MPP_BLOCK, "settings": engines.get("settings"), "go_engines": dict(go),
           "totals": totals, "queries": table,
           # The progress number of the TiFlash / MPP slice: statements of the fallback round
           # that fell back with DEF.MPP.
           "mpp_fallbacks": (totals.get("fallback") or {}).get("mpp_fallbacks")}
    json.dump(res, open(args.json, "w"), indent=1)
    print("| query | Go engine | rs fallback | rows equal | rs strict | rows equal |")
    print("|---|---|---|---|---|---|")
    for name, r in table.items():
        print(f"| {name} | {r['go_engine']} | {r['fallback']['outcome']} | {equal_cell(r['fallback'])} "
              f"| {r['strict']['outcome']} | {equal_cell(r['strict'])} |")
    print(f"\n{MPP_BLOCK} fallbacks (fallback round): {res['mpp_fallbacks']}; totals: {json.dumps(totals)}")


def main():
    ap = argparse.ArgumentParser()
    sub = ap.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("replicas")
    p.add_argument("--a", default="127.0.0.1:27000")
    p.add_argument("--db", default="tpch")
    p.add_argument("--wait", type=int, default=1200)
    p = sub.add_parser("engines")
    p.add_argument("--a", default="127.0.0.1:27000")
    p.add_argument("--db", default="tpch")
    p.add_argument("--queries", required=True)
    p.add_argument("--json", required=True)
    p = sub.add_parser("report")
    p.add_argument("--queries", required=True)
    p.add_argument("--engines")
    p.add_argument("--fallback")
    p.add_argument("--strict")
    p.add_argument("--json", required=True)
    args = ap.parse_args()
    {"replicas": cmd_replicas, "engines": cmd_engines, "report": cmd_report}[args.cmd](args)


if __name__ == "__main__":
    main()
