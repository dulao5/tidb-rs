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
        --explain tiflash-explain.json --explain-self tiflash-explain-self.json: also the EXPLAIN
        comparison (below), per query `explain`, the count `explain_equal`, and its ratchet.
    tiflash_tpch.py explain --a host:port [--b host:port --b-status host:port] --queries queries.sql
            --json tiflash-explain.json
        EXPLAIN (default format) of every query on Go TiDB (--a) and on tidb-rs (--b, run with
        --new-stack=strict and --route-trace; --b-status: its status address), after the setup
        section on Go TiDB. Per query `explain`: `equal` (the new stack planned it and the result
        is Go's), `differs` (the new stack planned it, another result), `blocked:<block>` (the
        new stack stopped at a boundary stub of <block>), `prototype` (the router left it to the
        prototype), or `unmeasured:<why>`. Without --b: the Go-vs-Go self-check, the same
        comparison of Go TiDB against itself in a second session (every query must be `equal`:
        the comparison is stable).
        The column names and every cell of every row, in order, are compared as Go prints them
        (spec DEF.MPP §6.1), including the plan ids in `id`; the one normalization is `estRows`,
        compared within a relative 1e-4 (EST_ROWS_RTOL: Go's own estRows varies run to run).
        Every query runs once on both sides first (a warm-up that loads the statistics).
"""

import argparse
import json
import os
import re
import sys
import time
import urllib.request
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


def setup_statements(path):
    """The statements of the `-- ab:setup` section of queries.sql (Q15's view)."""
    text = open(path).read()
    setup = text[text.index("-- ab:setup"):text.index("-- ab:test")]
    return [s.strip() for s in re.sub(r"--[^\n]*", "", setup).split(";") if s.strip()]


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
        for stmt in setup_statements(args.queries):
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


# --- The EXPLAIN comparison (spec DEF.MPP §6.1, part MP0) ---------------------------------------

# Its states, from best to worst: the ratchet (tiflash-expected.json `explain`) only lets a query
# move up. `blocked:<block>` (the new stack planned up to a boundary stub) is above `prototype`
# (the router did not let the new stack plan it); a move between two blocks is the same rank.
EXPLAIN_RANK = {"equal": 3, "differs": 2, "blocked": 1, "prototype": 0}


def explain_rank(state):
    """The rank of an `explain` state; -1 for `unmeasured:...`, `missing`, `not run`."""
    return EXPLAIN_RANK.get(state.split(":", 1)[0], -1)


def explain_result(cur, sql):
    """{"columns": [...], "rows": [[...]]} of EXPLAIN <sql>, or {"error": [code, message]}.
    Cells as the server sent them (pymysql's text values; NULL stays None): no normalization."""
    try:
        cur.execute("EXPLAIN " + sql)
        return {"columns": [d[0] for d in cur.description or ()],
                "rows": [[None if v is None else str(v) for v in r] for r in cur.fetchall()]}
    except Exception as e:  # noqa: BLE001 - an error is a result too (compared by code)
        args = getattr(e, "args", ())
        code = args[0] if args and isinstance(args[0], int) else None
        return {"error": [code, str(args[1] if len(args) > 1 else e)[:300]]}


# The one normalization of the EXPLAIN comparison: `estRows` compares as a number within this
# relative tolerance. Go v8.5.8 itself is not stable there: on TPC-H SF 1 with TiFlash replicas,
# EXPLAIN of Q3, Q7, Q8 and Q10 gives one of two estRows for the operators above some joins, run
# after run, even within one session (e.g. Q10 `149997.00` / `150000.00`, Q8 `6825.58` /
# `6825.72`), at most 2.1e-5 apart (the Go-vs-Go self-check, 2026-12-07). Every other cell,
# and the operators, plan ids, tasks and their order, compare exactly.
EST_ROWS_RTOL = 1e-4


def cells_equal(column, x, y):
    if x == y:
        return True
    if column != "estRows" or x is None or y is None:
        return False
    try:
        fx, fy = float(x), float(y)
    except ValueError:
        return False
    return abs(fx - fy) <= EST_ROWS_RTOL * max(abs(fx), abs(fy))


def explain_diff(a, b):
    """None when the two EXPLAIN results are the same (column names, then every row, whole, in
    order, `estRows` within EST_ROWS_RTOL; two errors with the same code), else the first
    difference in one line."""
    if "error" in a or "error" in b:
        if "error" in a and "error" in b and a["error"][0] == b["error"][0]:
            return None
        def brief(r):
            return f"error {r['error'][0]}: {r['error'][1]}" if "error" in r else f"{len(r['rows'])} rows"
        return f"A {brief(a)} vs B {brief(b)}"
    if a["columns"] != b["columns"]:
        return f"columns {a['columns']} vs {b['columns']}"
    for i, (ra, rb) in enumerate(zip(a["rows"], b["rows"])):
        if len(ra) != len(rb) or not all(cells_equal(c, x, y) for c, x, y in zip(a["columns"], ra, rb)):
            return f"row {i + 1}: {ra} vs {rb}"
    if len(a["rows"]) != len(b["rows"]):
        return f"{len(a['rows'])} rows vs {len(b['rows'])} rows"
    return None


def explain_state(go, rs, route):
    """The `explain` state of one query. `route`: (engine, reason) of tidb-rs's route trace for
    the statement, or a string (why the route is unknown); None in the Go-vs-Go self-check."""
    if route is None:
        return "equal" if explain_diff(go, rs) is None else "differs"
    if "error" in go:
        return f"unmeasured:Go error {go['error'][0]}"
    if isinstance(route, str):
        return f"unmeasured:{route}"
    engine, reason = route
    if engine == "new":
        return "equal" if explain_diff(go, rs) is None else "differs"
    if BLOCK_NAME.match(reason):
        return f"blocked:{reason}"
    return "prototype"


def route_get(status, conn):
    """tidb-rs's route trace (`GET /debug/route?conn=<c>`, as tools/ab census.rs): (seq, engine,
    reason) of the last statement routed on that connection."""
    with urllib.request.urlopen(f"http://{status}/debug/route?conn={conn}", timeout=5) as r:
        f = r.read().decode().rstrip("\n").split("\t", 2)
    return int(f[0]), (f[1] if len(f) > 1 else ""), (f[2] if len(f) > 2 else "")


def cmd_explain(args):
    a = connect(args.a, args.db)
    # The setup (Q15's view) runs only on Go TiDB: tidb-rs reads the view through the shared schema.
    with a.cursor() as cur:
        for stmt in setup_statements(args.queries):
            cur.execute(stmt)
    selfcheck = not args.b
    # The self-check: a second session on Go TiDB, after the first one ran every query.
    b = connect(args.a if selfcheck else args.b, args.db)
    # Warm-up: one EXPLAIN of every query on both sides first, not compared. The first EXPLAIN
    # after the data load loads column statistics, and until then Go prints e.g.
    # `stats:partial[r_regionkey:allEvicted]` in `operator info` (Q2, Q5 in the self-check).
    for conn in (a, b):
        for _, _, sql in queries(args.queries):
            with conn.cursor() as cur:
                explain_result(cur, sql)
    out = {}
    for name, _, sql in queries(args.queries):
        with a.cursor() as cur:
            go = explain_result(cur, sql)
        out[name] = {"go": go}
    for name, _, sql in queries(args.queries):
        route = None
        with b.cursor() as cur:
            if selfcheck:
                rs = explain_result(cur, sql)
            else:
                conn = b.thread_id()
                try:
                    before = route_get(args.b_status, conn)[0]
                except Exception:  # noqa: BLE001 - as ab: no trace yet on this connection
                    before = 0
                rs = explain_result(cur, sql)
                try:
                    seq, engine, reason = route_get(args.b_status, conn)
                    route = (engine, reason) if seq > before else "not routed (rejected before routing)"
                except Exception as e:  # noqa: BLE001
                    route = f"route trace: {e}"
        q = out[name]
        q.update(rs=rs, route=list(route) if isinstance(route, tuple) else route,
                 explain=explain_state(q["go"], rs, route), diff=explain_diff(q["go"], rs))
        print(name, q["explain"], q["diff"] or "", flush=True)
    res = {"mode": "self" if selfcheck else "new-stack", "queries": out,
           "explain_equal": sum(1 for q in out.values() if q["explain"] == "equal")}
    json.dump(res, open(args.json, "w"), indent=1)
    if selfcheck and res["explain_equal"] != len(out):
        raise SystemExit(1)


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
    """True / False: the rows equal Go's or not; None: not compared (1235, skipped) or ruled."""
    if r["verdict"] in EQUAL:
        return True
    if r["verdict"] == "mismatch":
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
            "ruled": sum(1 for v in protos.values() if v["verdict"] == "ruled"),
            "equal": all(eqs) if eqs else None}


def equal_cell(cell):
    """The `rows equal` cell: yes / NO / ruled / no answer (1235) / —."""
    if cell.get("equal") is True:
        return "yes"
    if cell.get("equal") is False:
        return "**NO**"
    if cell.get("ruled"):
        return "ruled"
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
        if cur["equal"] is False or (
            exp.get("equal") is True
            and cur["equal"] is not True
            and cur.get("verdict") != "ruled"
        ):
            worse.append(f"{key}: rows {'differ from' if cur['equal'] is False else 'no longer compared with'} Go's")
    total = expected.get("not_new_stack")
    if total is not None and not_new > total:
        worse.append(f"{not_new} statements off the new stack, {total} expected")
    elif total is not None and not_new < total and not worse:
        improved.append(f"{not_new} statements off the new stack, {total} expected: lower the expected file")
    return {"worse": worse, "improved": improved, "expected_not_new_stack": total}


def explain_gate(explain, expected, self_check=None):
    """The EXPLAIN ratchet (tiflash-expected.json `explain` and `explain_equal`): (worse, improved).

    `explain`: {Qn: state} of this run. Worse (RED): a query whose state ranks lower than the
    expected one (explain_rank: equal > differs > blocked:<block> > prototype > unmeasured /
    missing), a query not in the file that is not `equal`, fewer `equal` queries than
    `explain_equal`, and any query of the Go-vs-Go self-check (`self_check`, {Qn: state}; None:
    not given) that is not `equal`: the comparison itself is not stable. Improved: a higher rank,
    another block at the same rank, more `equal` queries than expected (raise the file)."""
    worse, improved = [], []
    exp = expected.get("explain")
    if exp is not None:
        for q in sorted(set(exp) | set(explain), key=lambda q: (len(q), q)):
            was, now = exp.get(q), explain.get(q, "missing")
            if was is None:
                if now != "equal":
                    worse.append(f"{q} EXPLAIN: not in the expected file ({now})")
            elif now != was:
                rw, rn = explain_rank(was), explain_rank(now)
                if rn < rw:
                    worse.append(f"{q} EXPLAIN: {was} -> {now}")
                else:
                    improved.append(f"{q} EXPLAIN: {was} -> {now}" + (" (another block)" if rn == rw else ""))
    n, total = sum(1 for v in explain.values() if v == "equal"), expected.get("explain_equal")
    if total is not None and n < total:
        worse.append(f"{n} EXPLAIN equal to Go's, {total} expected")
    elif total is not None and n > total:
        improved.append(f"{n} EXPLAIN equal to Go's, {total} expected: raise the expected file")
    if self_check is not None:
        if not self_check:
            worse.append("Go-vs-Go EXPLAIN self-check: not run")
        for q, st in self_check.items():
            if st != "equal":
                worse.append(f"{q} EXPLAIN: Go against itself is {st} (the comparison is not stable)")
    return worse, improved


def expected_of(table, not_new):
    """The expected file for the current run (--write-expected)."""
    out = {"_comment": "Expected outcomes of the weekly `tiflash` part (tools/weekly/tiflash_tpch.py, "
                       "--new-stack=fallback round; `explain`: EXPLAIN against the --new-stack=strict "
                       "tidb-rs). A ratchet: the part is RED when a statement gets worse, not_new_stack "
                       "rises, a query's EXPLAIN state ranks lower or explain_equal falls; rewrite it "
                       "(--write-expected) when they improve.",
           "not_new_stack": not_new,
           "statements": {f"{name} {p}": {"outcome": v["outcome"], "equal": v["equal"]}
                          for name, row in table.items()
                          for p, v in row["fallback"].get("protocols", {}).items()}}
    if any("explain" in row for row in table.values()):
        out["explain_equal"] = sum(1 for row in table.values() if row.get("explain") == "equal")
        out["explain"] = {name: row["explain"] for name, row in table.items() if "explain" in row}
    return out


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


def load_explain(path):
    """{Qn: explain state} of a `tiflash_tpch.py explain` JSON, or None when it is missing."""
    try:
        with open(path) as f:
            return {q: v["explain"] for q, v in json.load(f)["queries"].items()}
    except (OSError, ValueError, KeyError):
        return None


def cmd_report(args):
    qs = queries(args.queries)
    engines = json.load(open(args.engines)) if args.engines else {"queries": {}}
    rounds = {}
    for mode, d in (("fallback", args.fallback), ("strict", args.strict)):
        rows = census_rows(d) if d else None
        rounds[mode] = per_query(rows, qs) if rows is not None else None
    explain = load_explain(args.explain) if args.explain else None
    table = {}
    for name, line, _ in qs:
        row = {"line": line, "go_engine": engines["queries"].get(name, {}).get("engine", "missing")}
        for mode, pq in rounds.items():
            row[mode] = summarize(pq.get(name)) if pq is not None else {"outcome": "not run", "equal": None}
        if args.explain:
            row["explain"] = (explain or {}).get(name, "not run")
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
    self_check = None
    if args.explain:
        res["explain_equal"] = sum(1 for r in table.values() if r["explain"] == "equal")
        res["explain_by_state"] = dict(sorted(Counter(r["explain"] for r in table.values()).items()))
    if args.explain_self:
        self_check = load_explain(args.explain_self) or {}
        res["explain_self"] = {"equal": sum(1 for v in self_check.values() if v == "equal"),
                               "queries": len(self_check),
                               "not_equal": {q: v for q, v in self_check.items() if v != "equal"}}
    if args.without_tiflash:
        res["lost_with_tiflash"] = lost_with_tiflash(table, census_rows(args.without_tiflash))
    code = 0
    if args.expected and rounds["fallback"] is not None:
        try:
            expected = json.load(open(args.expected))
        except OSError:
            expected = {}
        res["gate"] = gate(table, fb.get("not_new_stack", 0), expected)
        if args.explain or args.explain_self:
            w, i = explain_gate({n: r["explain"] for n, r in table.items() if "explain" in r},
                                expected if args.explain else {}, self_check)
            res["gate"]["worse"] += w
            res["gate"]["improved"] += i
            res["gate"]["expected_explain_equal"] = expected.get("explain_equal")
        code = 1 if res["gate"]["worse"] else 0
    if args.write_expected and rounds["fallback"] is not None:
        with open(args.write_expected, "w") as f:
            json.dump(expected_of(table, fb.get("not_new_stack", 0)), f, indent=1)
            f.write("\n")
    json.dump(res, open(args.json, "w"), indent=1)
    print("| query | Go engine | rs fallback | rows equal | rs strict | rows equal | EXPLAIN |")
    print("|---|---|---|---|---|---|---|")
    for name, r in table.items():
        print(f"| {name} | {r['go_engine']} | {r['fallback']['outcome']} | {equal_cell(r['fallback'])} "
              f"| {r['strict']['outcome']} | {equal_cell(r['strict'])} | {r.get('explain', '—')} |")
    print(f"\nnot on the new stack (fallback round): {res['not_new_stack']}; by blocker: "
          f"{json.dumps(res['by_blocker'])}")
    if args.explain:
        print(f"EXPLAIN equal to Go's (strict): {res['explain_equal']}; by state: "
              f"{json.dumps(res['explain_by_state'])}")
    if "explain_self" in res:
        print(f"Go-vs-Go EXPLAIN self-check: {res['explain_self']['equal']} of "
              f"{res['explain_self']['queries']} equal")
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
    p.add_argument("--explain", help="tiflash_tpch.py explain's JSON against the strict tidb-rs")
    p.add_argument("--explain-self", help="tiflash_tpch.py explain's JSON of the Go-vs-Go self-check")
    p.add_argument("--json", required=True)
    p = sub.add_parser("explain")
    p.add_argument("--a", default="127.0.0.1:27000")
    p.add_argument("--b", help="tidb-rs (--new-stack=strict --route-trace); omitted: Go-vs-Go self-check")
    p.add_argument("--b-status", help="tidb-rs's status address (route trace)")
    p.add_argument("--db", default="tpch")
    p.add_argument("--queries", required=True)
    p.add_argument("--json", required=True)
    args = ap.parse_args()
    if args.cmd == "explain" and args.b and not args.b_status:
        ap.error("--b needs --b-status (the route trace names the block a statement stopped at)")
    {"replicas": cmd_replicas, "engines": cmd_engines, "report": cmd_report,
     "explain": cmd_explain}[args.cmd](args)


if __name__ == "__main__":
    main()
