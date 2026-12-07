#!/usr/bin/env python3
"""TPC-H with TiFlash replicas (weekly build, `tiflash` part; the TiFlash / MPP slice, step 0).

    tiflash_tpch.py replicas --a host:port [--db tpch] [--wait 1200]
        ALTER TABLE ... SET TIFLASH REPLICA 1 for every base table of the database, then wait
        until information_schema.tiflash_replica shows AVAILABLE = 1 (and PROGRESS = 1) for all.
    tiflash_tpch.py engines --a host:port --queries queries.sql --json go-engines.json
        Go TiDB's plan of every query (EXPLAIN, Go's default session settings):
        the storage engine it reads from: `mpp` (an mpp[tiflash] task), `tiflash` (a cop or
        batchCop task on TiFlash), `tikv` (TiKV only), `none` (no storage read).
    tiflash_tpch.py report --queries queries.sql --engines go-engines.json \
            --fallback ab-tiflash-fallback --strict ab-tiflash-strict --json tiflash-queries.json
            [--expected tiflash-expected.json] [--write-expected FILE] [--without-tiflash ab-tpch-fallback]
        Per query: Go's engine, and for the --new-stack=fallback and --new-stack=strict tidb-rs
        what ran it (tidb-ab's coverage census, census.tsv): `new stack`, or the blocker: a block
        name (DEF.MPP: the deferred TiFlash / MPP block; D10.1, D10.7, ...), `prototype-rejected`,
        `pre-routing failure`; and whether the rows equal Go's (tidb-ab's verdict). The progress
        number is how many statements of the fallback round do not run on the new stack
        (`not_new_stack`, with the breakdown `by_blocker`; `mpp_fallbacks` is its DEF.MPP line);
        it goes to 0 when the slice is done. With --expected, exit 1 when a statement got worse
        than the expected file or the total rose (a ratchet that only shrinks).
"""

import argparse
import json
import os
import re
import sys
import time
from collections import Counter

# The block whose fallbacks this part counts: the deferred TiFlash / MPP block.
MPP_BLOCK = "DEF.MPP"
# tidb-ab verdicts that mean "the same answer as Go" (docs/testing/result-comparison.md).
EQUAL = ("match", "both_error")
# A boundary stub's block name in a route reason (`DEF.MPP`, `D10.1`): the new stack stopped there.
BLOCK_NAME = re.compile(r"^(DEF\.[A-Z0-9]+|D\d+\.\d+)$")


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
                # Not FORMAT='brief': on v8.5.8 with TiFlash, EXPLAIN FORMAT='brief' of Q11 fails
                # ("executor id `Projection` duplicate") while the default format and the query
                # itself succeed.
                cur.execute("EXPLAIN " + sql)
                rows = cur.fetchall()
                tasks = sorted({str(r[2]) for r in rows})
                out[name] = {"engine": engine_of(tasks), "tasks": tasks}
            except Exception as e:  # noqa: BLE001 - reported, the query is still run by tidb-ab
                out[name] = {"engine": "error", "error": str(e)[:200]}
            print(name, out[name], flush=True)
    json.dump({"settings": settings, "queries": out}, open(args.json, "w"), indent=1)


def census_rows(out_dir):
    """census.tsv of one tidb-ab run: [{line, protocol, path, reason, verdict}], or None."""
    try:
        with open(os.path.join(out_dir, "census.tsv")) as f:
            lines = [l.rstrip("\n").split("\t") for l in f if l.strip()]
    except OSError:
        return None
    if not lines:
        return None
    head = lines[0]
    return [dict(zip(head, cells)) for cells in lines[1:]]


def blocker(r):
    """Why a statement did not run on the new stack (None: it did, or it was never sent).

    A block name (`DEF.MPP`, `D10.1`, ...): the new stack stopped at that boundary stub.
    `prototype-rejected` / `prototype-ran`: the router sent it to the prototype for another
    reason (`ast`, `kind`, ...) and the prototype answered 1235 / ran it. `pre-routing failure`:
    it failed before the router saw it (e.g. PREPARE failed on the prototype)."""
    if r["path"] in ("new_stack", "skipped"):
        return None
    if r["path"] == "fallback":
        if BLOCK_NAME.match(r["reason"]):
            return r["reason"]
        return "prototype-rejected" if r["verdict"] == "unsupported" else "prototype-ran"
    return "pre-routing failure" if r["reason"].startswith("not routed") else f"error ({r['reason']})"


def outcome(r):
    """What ran the statement on tidb-rs: `new stack`, or its blocker."""
    if r["path"] == "new_stack":
        return "new stack"
    return blocker(r) or r["path"]


def equal_of(r):
    """True / False: the rows equal Go's or not; None: not compared (1235, skipped)."""
    if r["verdict"] in EQUAL:
        return True
    if r["verdict"] in ("mismatch", "ruled"):
        return False
    return None


def per_query(rows, qs):
    """{Qn: {protocol: census row}} by the statement's first line."""
    by_line = {line: name for name, line, _ in qs}
    out = {}
    for r in rows or []:
        name = by_line.get(int(r["line"]) if r["line"].isdigit() else -1)
        if name:
            out.setdefault(name, {})[r["protocol"]] = r
    return out


def summarize(rs):
    """One cell: the outcome per protocol (text / binary) and whether the rows equal Go's."""
    if not rs:
        return {"outcome": "missing", "protocols": {}, "equal": None}
    protos = {p: {"outcome": outcome(r), "equal": equal_of(r), "verdict": r["verdict"]}
              for p, r in sorted(rs.items())}
    outs = sorted({v["outcome"] for v in protos.values()})
    eqs = [v["equal"] for v in protos.values() if v["equal"] is not None]
    return {"outcome": " / ".join(outs), "protocols": protos,
            "unsupported": sum(1 for v in protos.values() if v["verdict"] == "unsupported"),
            "equal": all(eqs) if eqs else None}


def equal_cell(cell):
    """The `rows equal` cell: yes / NO / not compared (tidb-rs answered 1235) / —."""
    if cell.get("equal") is True:
        return "yes"
    if cell.get("equal") is False:
        return "**NO**"
    return "no answer (1235)" if cell.get("unsupported") else "—"


def unmeasured(outcome):
    """An outcome that says nothing about the new stack: the statement is missing from the
    census, was skipped, or failed where the route trace cannot attribute it."""
    return outcome in ("missing", "skipped", "pre-routing failure") or outcome.startswith("error")


def gate(table, not_new, expected):
    """Against the expected outcomes (tiflash-expected.json, a ratchet that only shrinks).

    `worse` (RED): an expected statement that is missing from this run, or became skipped / an
    error (it stopped being measured, so it must not count as progress); a statement the new
    stack ran that no longer runs on it; rows that no longer equal Go's; a statement not in the
    file that does not run on the new stack; more statements off the new stack than expected.
    `improved`: a statement that now runs on the new stack, or moved from one blocker to another,
    and then a total below the expected one (lower the file)."""
    worse, improved = [], []
    exp_st = expected.get("statements", {})
    cur_st = {f"{name} {proto}": cur for name, row in table.items()
              for proto, cur in row["fallback"].get("protocols", {}).items()}
    for key in sorted(set(exp_st) | set(cur_st)):
        exp, cur = exp_st.get(key), cur_st.get(key, {"outcome": "missing", "equal": None})
        if exp is None:
            if cur["outcome"] != "new stack" or cur["equal"] is False:
                worse.append(f"{key}: not in the expected file ({cur['outcome']})")
            continue
        was, now = exp["outcome"], cur["outcome"]
        if was != now:
            if unmeasured(now):
                worse.append(f"{key}: {was} -> {now} (no longer measured)")
            elif was == "new stack":
                worse.append(f"{key}: new stack -> {now}")
            elif now == "new stack":
                improved.append(f"{key}: {was} -> new stack")
            else:
                improved.append(f"{key}: {was} -> {now} (another blocker)")
        if cur["equal"] is False or (exp.get("equal") is True and cur["equal"] is not True):
            worse.append(f"{key}: rows {'differ from' if cur['equal'] is False else 'no longer compared with'} Go's")
    total = expected.get("not_new_stack")
    if total is not None and not_new > total:
        worse.append(f"{not_new} statements off the new stack, {total} expected")
    elif total is not None and not_new < total and not worse:
        improved.append(f"{not_new} statements off the new stack, {total} expected: lower the expected file")
    return {"worse": worse, "improved": improved, "expected_not_new_stack": total}


def expected_of(table, not_new):
    """The expected file for the current run (--write-expected)."""
    return {"_comment": "Expected outcomes of the weekly `tiflash` part (tools/weekly/tiflash_tpch.py, "
                        "--new-stack=fallback round). A ratchet: the part is RED when a statement gets worse "
                        "or not_new_stack rises; lower it (--write-expected) when statements move to the new stack.",
            "not_new_stack": not_new,
            "statements": {f"{name} {p}": {"outcome": v["outcome"], "equal": v["equal"]}
                           for name, row in table.items()
                           for p, v in row["fallback"].get("protocols", {}).items()}}


def lost_with_tiflash(table, tpch_rows):
    """Queries the new stack runs without TiFlash (every protocol, the tpch part's fallback round,
    same queries.sql) but not with TiFlash replicas."""
    without = {}
    for r in tpch_rows or []:
        if r["line"].isdigit():
            without.setdefault(int(r["line"]), []).append(r["path"] == "new_stack" and equal_of(r) is True)
    out = []
    for name, row in table.items():
        ok = without.get(row.get("line"))
        if ok and all(ok) and row["fallback"].get("outcome") != "new stack":
            out.append(f"{name} ({row['fallback']['outcome']})")
    return out


def cmd_report(args):
    qs = queries(args.queries)
    engines = json.load(open(args.engines)) if args.engines else {"queries": {}}
    rounds = {}
    for mode, d in (("fallback", args.fallback), ("strict", args.strict)):
        rows = census_rows(d) if d else None
        rounds[mode] = per_query(rows, qs) if rows is not None else None
    table = {}
    for name, line, _ in qs:
        row = {"line": line, "go_engine": engines["queries"].get(name, {}).get("engine", "missing")}
        for mode, pq in rounds.items():
            row[mode] = summarize(pq.get(name)) if pq is not None else {"outcome": "not run", "equal": None}
        table[name] = row
    totals = {}
    for mode, pq in rounds.items():
        if pq is None:
            totals[mode] = None
            continue
        c = Counter()
        for rs in pq.values():
            for r in rs.values():
                c["statements"] += 1
                b = blocker(r)
                if b:
                    c["not_new_stack"] += 1
                    c["by_blocker", b] += 1
                c["mismatch"] += r["verdict"] == "mismatch"
        totals[mode] = {"statements": c["statements"], "not_new_stack": c["not_new_stack"],
                        "mismatch": c["mismatch"], "mpp_fallbacks": c["by_blocker", MPP_BLOCK],
                        "by_blocker": dict(sorted((k[1], v) for k, v in c.items() if isinstance(k, tuple)))}
    fb = totals.get("fallback") or {}
    res = {"block": MPP_BLOCK, "settings": engines.get("settings"),
           "go_engines": dict(Counter(r["go_engine"] for r in table.values())),
           "totals": totals, "queries": table,
           # The progress number of the TiFlash / MPP slice: statements of the fallback round
           # that do not run on the new stack (with the breakdown by blocker); 0 when it is done.
           "not_new_stack": fb.get("not_new_stack"), "by_blocker": fb.get("by_blocker"),
           "mpp_fallbacks": fb.get("mpp_fallbacks")}
    if args.without_tiflash:
        res["lost_with_tiflash"] = lost_with_tiflash(table, census_rows(args.without_tiflash))
    code = 0
    if args.expected and rounds["fallback"] is not None:
        try:
            expected = json.load(open(args.expected))
        except OSError:
            expected = {}
        res["gate"] = gate(table, fb.get("not_new_stack", 0), expected)
        code = 1 if res["gate"]["worse"] else 0
    if args.write_expected and rounds["fallback"] is not None:
        with open(args.write_expected, "w") as f:
            json.dump(expected_of(table, fb.get("not_new_stack", 0)), f, indent=1)
            f.write("\n")
    json.dump(res, open(args.json, "w"), indent=1)
    print("| query | Go engine | rs fallback | rows equal | rs strict | rows equal |")
    print("|---|---|---|---|---|---|")
    for name, r in table.items():
        print(f"| {name} | {r['go_engine']} | {r['fallback']['outcome']} | {equal_cell(r['fallback'])} "
              f"| {r['strict']['outcome']} | {equal_cell(r['strict'])} |")
    print(f"\nnot on the new stack (fallback round): {res['not_new_stack']}; by blocker: "
          f"{json.dumps(res['by_blocker'])}")
    for k in ("worse", "improved"):
        for line in (res.get("gate") or {}).get(k, []):
            print(f"{k}: {line}")
    if res.get("lost_with_tiflash"):
        print("lost with TiFlash: " + ", ".join(res["lost_with_tiflash"]))
    raise SystemExit(code)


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
    p.add_argument("--expected", help="expected outcomes (tiflash-expected.json); exit 1 when worse")
    p.add_argument("--write-expected", help="write the current outcomes as the expected file")
    p.add_argument("--without-tiflash", help="the tpch part's ab-tpch-fallback (census.tsv), for "
                   "the queries lost with TiFlash")
    p.add_argument("--json", required=True)
    args = ap.parse_args()
    {"replicas": cmd_replicas, "engines": cmd_engines, "report": cmd_report}[args.cmd](args)


if __name__ == "__main__":
    main()
