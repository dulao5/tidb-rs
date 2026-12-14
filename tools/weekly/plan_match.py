#!/usr/bin/env python3
"""Plan-digest match rate of the new stack against Go TiDB (weekly build; ROADMAP §7.2 layer 1,
specs/D14.2-stmtsummary/spec.md §2).

Go v8.5.8 shows a statement's plan digest only in information_schema.statements_summary (and
its _history / cluster_ variants) and in the slow log's Plan_digest; tidb-rs fills the same
statements summary for every statement its new stack finished. After a workload ran on Go TiDB
and on a `--new-stack=strict` tidb-rs, this script reads both summaries, joins them on the SQL
digest (DIGEST) and compares the sets of plan digests per SQL digest.

    plan_match.py reset --a host:port
        Clears Go TiDB's statements summary (tidb_enable_stmt_summary 0, then 1; a global
        setting of the cluster).
    plan_match.py snapshot --ep host:port [--db tpch] --json before.json
        EXEC_COUNT per (DIGEST, PLAN_DIGEST) now; `collect --a-before / --b-before` counts only
        what ran after it (several workloads against one server).
    plan_match.py tpch --a host:port --b host:port --queries queries.sql --json out.json
        Runs the setup section on A, then every `-- Qn` query once on A and once on B (text
        protocol); B's errors (1235 in strict mode) are recorded, not fatal.
    plan_match.py collect --a host:port --b host:port [--db tpch] --workload tpch --part tpch
            --json plan-match-tpch.json [--a-before F] [--b-before F] [--sent results.jsonl...]
            [--expected F]
        The comparison (and, with --expected, the ratchet) for one workload. Exit 0, 1 (worse
        than the expected file), 2 (could not read a summary, or Go ran nothing).
    plan_match.py expected --in DIR [--expected F] --out F
        Writes the expected file from every plan-match-*.json under DIR (the workloads not in
        DIR keep their entries of --expected).
    plan_match.py baseline --in DIR [--baseline F] [--merge | --replace] --out F
        Updates the plan-stability baseline (plan-stability-baseline.json, #856) from
        plan-match-{tpch,tpcc,sysbench}.json under DIR. When --baseline is given, defaults to
        merging (unioning) observed plans into existing entries so known alternate plans are
        never dropped by a single-run refresh; pass --replace to rebuild touched workloads from
        scratch. Untouched workloads and excluded entries are always preserved.
    plan_match.py stability --in DIR [--baseline F] [--json OUT]
        Compares tidb-rs's plan digest sets in plan-match-{tpch,tpcc,sysbench}.json under DIR
        against the committed baseline. A non-empty subset of baseline plans is informational;
        any plan outside the baseline set, an empty new-stack plan set, or an added/missing SQL
        digest is drift. Exit 0 (no drift), 1 (drift detected), 2 (no baseline workloads found).

Which statements: STMT_TYPE = 'Select' (the new stack runs reads only; SET / SHOW / EXPLAIN
are not compared), DIGEST not NULL (the "other" row of evicted statements), a non-empty
SCHEMA_NAME (the reads of this script run without a default database), and SCHEMA_NAME = --db
when given. With --sent (the tidb-ab parts), only the statements tidb-ab sent to both servers:
not its own reads on Go TiDB (parameter ranges) nor the client driver's session reads.

Per SQL digest Go ran: `match` (the same set of plan digests), `partial` (tidb-rs ran a part of
Go's plans, every one of them equal: e.g. one protocol stopped at a boundary), `mismatch`
(tidb-rs ran a plan Go did not), `missing` (tidb-rs did not finish it on the new stack: a
boundary stub, the prototype, an error). Match rate = match / SQL digests Go ran.
"""

import argparse
import glob
import json
import os
import re
import sys

STATUSES = ("match", "partial", "mismatch", "missing")
# Benchmark workloads tracked in the repository plan-stability baseline (#856, ROADMAP §7.2 layer 3).
BASELINE_WORKLOADS = ("tpch", "tpcc", "sysbench")
DEFAULT_BASELINE = os.path.join(os.path.dirname(os.path.abspath(__file__)),
                                "plan-stability-baseline.json")
# statements_summary_history has every window, the current one included (Go reader.go); columns
# the new stack collects (D14.2 spec §3.4), never SELECT *.
SUMMARY_SQL = ("SELECT DIGEST, DIGEST_TEXT, PLAN_DIGEST, EXEC_COUNT FROM "
               "information_schema.statements_summary_history "
               "WHERE STMT_TYPE = 'Select' AND DIGEST IS NOT NULL")
TEXT_LEN = 200


def connect(ep, db=None):
    import pymysql

    host, port = ep.split(":")
    return pymysql.connect(host=host, port=int(port), user="root", database=db, autocommit=True,
                           connect_timeout=5, read_timeout=600)


def summary(ep, db=None):
    """{(digest, plan_digest): (exec_count, digest_text)} of one server, the reads of database
    `db` (None: of every database; the caller then filters by --sent). No default database:
    this read itself is recorded under an empty schema and never compared."""
    conn = connect(ep)
    try:
        with conn.cursor() as cur:
            if db:
                cur.execute(SUMMARY_SQL + " AND SCHEMA_NAME = %s", (db,))
            else:
                cur.execute(SUMMARY_SQL + " AND SCHEMA_NAME <> ''")
            out = {}
            for digest, text, plan, n in cur.fetchall():
                if "statements_summary" in (text or ""):
                    continue
                key = (digest, plan or "")
                c, _ = out.get(key, (0, None))
                out[key] = (c + int(n), text)
            return out
    finally:
        conn.close()


def sent_digests(ep, paths):
    """The SQL digests (Go's TIDB_ENCODE_SQL_DIGEST) of the statements tidb-ab sent to both
    servers (its results.jsonl): the reads it runs on Go TiDB only, to find its parameters
    (`SELECT MAX(id) FROM sbtest1`, TPC-C's key ranges), are not compared."""
    texts = set()
    for path in paths:
        with open(path) as f:
            for line in f:
                if line.strip():
                    texts.add(json.loads(line)["query"])
    conn = connect(ep)
    try:
        with conn.cursor() as cur:
            out = set()
            for t in sorted(texts):
                cur.execute("SELECT TIDB_ENCODE_SQL_DIGEST(%s)", (t,))
                out.add(cur.fetchone()[0])
            return out
    finally:
        conn.close()


def delta(now, before):
    """The rows whose EXEC_COUNT grew since `before` ({"digest plan": count})."""
    if before is None:
        return now
    return {k: (n - before.get(f"{k[0]} {k[1]}", 0), t) for k, (n, t) in now.items()
            if n > before.get(f"{k[0]} {k[1]}", 0)}


def by_digest(rows):
    """{digest: (set of plan digests, text)}."""
    out = {}
    for (digest, plan), (_, text) in rows.items():
        plans, t = out.get(digest, (set(), text))
        plans.add(plan)
        out[digest] = (plans, t or text)
    return out


def status_of(go, rs):
    if not rs:
        return "missing"
    if rs == go:
        return "match"
    return "partial" if rs < go else "mismatch"


def compare(go_rows, rs_rows):
    """Per SQL digest Go ran: Go's and tidb-rs's plan digests and the status; the counts; the
    SQL digests only tidb-rs ran (informative: a SQL digest that differs from Go's)."""
    go, rs = by_digest(go_rows), by_digest(rs_rows)
    digests = {}
    for d, (plans, text) in sorted(go.items()):
        rplans = rs.get(d, (set(), None))[0]
        digests[d] = {"text": (text or "")[:TEXT_LEN], "go": sorted(plans), "rs": sorted(rplans),
                      "status": status_of(plans, rplans)}
    counts = {s: sum(1 for v in digests.values() if v["status"] == s) for s in STATUSES}
    return {"go_digests": len(digests), "counts": counts,
            "match_rate": round(counts["match"] / len(digests), 4) if digests else None,
            "digests": digests,
            "rs_only": {d: (t or "")[:TEXT_LEN] for d, (_, t) in sorted(rs.items()) if d not in go}}


def gate(digests, expected):
    """Against the expected statuses of this workload ({digest: {"status", "text"}}; a ratchet
    that only shrinks). `worse` (RED): a SQL digest that does not match and is not listed with
    that status (a new mismatch, a statement no longer on the new stack, ...), and a listed
    SQL digest Go no longer ran (no longer measured). Moving to `match`, or from `missing` or
    `mismatch` to `partial` (more of it on the new stack, or no plan Go did not use; every plan
    tidb-rs ran is one of Go's), is `improved`: update the file."""
    worse, improved, known = [], [], 0

    def plans(v):
        return f"Go {', '.join(p[:12] for p in v['go'])}; tidb-rs {', '.join(p[:12] for p in v['rs']) or 'none'}"

    for d in sorted(set(digests) | set(expected)):
        cur = digests.get(d)
        exp = (expected.get(d) or {}).get("status")
        text = (cur or expected.get(d) or {}).get("text", "")[:80]
        if cur is None:
            worse.append(f"{d} ({text}): listed as {exp}, not run on Go (no longer measured)")
        elif cur["status"] == "match":
            if exp:
                improved.append(f"{d} ({text}): {exp} -> match")
        elif exp is None:
            worse.append(f"{d} ({text}): new {cur['status']} ({plans(cur)})")
        elif exp == cur["status"]:
            known += 1
        elif exp in ("missing", "mismatch") and cur["status"] == "partial":
            improved.append(f"{d} ({text}): {exp} -> partial")
        else:
            worse.append(f"{d} ({text}): {exp} -> {cur['status']} ({plans(cur)})")
    return {"worse": worse, "improved": improved, "known": known}


def load_expected(path):
    if not path or not os.path.exists(path):
        return {"workloads": {}}
    with open(path) as f:
        return json.load(f)


def load_baseline(path):
    if not path or not os.path.exists(path):
        return {"workloads": {}, "excluded": {}}
    with open(path) as f:
        doc = json.load(f)
    return {"workloads": dict(doc.get("workloads") or {}),
            "excluded": dict(doc.get("excluded") or {})}


def compare_baseline(digests, baseline_wl, excluded_wl=None):
    """Compare one workload's tidb-rs plan digest sets against its committed baseline (#856).

    `digests` is `plan-match-<workload>.json`'s `"digests"` map (`{sql_digest: {"rs": [...], "text": ...}}`).
    `baseline_wl` is `{sql_digest: {"plans": [...], "text": ...}}`, where `plans` is the set of
    known acceptable plan digests for that statement.

    Classification:
    - `unchanged`: current non-empty plan set equals the baseline plan set.
    - `subset` (informational, NOT drift): current plan set is a non-empty strict subset of the
      baseline set (some known plans were not exercised in this run).
    - `changed` (drift): current plan set contains a plan outside the baseline set, or is empty
      (`rs: []` — no new-stack plan produced).
    - `added` (drift): SQL digest with non-empty `rs` plans not present in baseline.
    - `missing` (drift): baseline SQL digest absent from the run.
    - `excluded`: optional entries in `excluded_wl`. If an excluded entry specifies
      `allowed_plans`, any current plan outside `allowed_plans` (or empty/missing plans) still
      flags as drift; only entries whose observed plans stay inside `allowed_plans` (or have no
      `allowed_plans` constraint) pass as excluded.
    """
    excluded_wl = excluded_wl or {}
    excluded_set = set(excluded_wl)
    baseline_keys = set(baseline_wl) - excluded_set
    current_keys = set(digests) - excluded_set

    unchanged = 0
    excluded_pass = 0
    subset, changed, added, missing = [], [], [], []
    for d in sorted(excluded_set):
        meta = excluded_wl.get(d) or {}
        allowed = sorted(set(meta.get("allowed_plans") or []))
        if not allowed:
            excluded_pass += 1
            continue
        cur = digests.get(d)
        text = ((cur or meta) or {}).get("text", "")[:TEXT_LEN]
        if cur is None:
            missing.append({"sql_digest": d, "text": text, "baseline": allowed})
            continue
        cur_plans = sorted(set(cur.get("rs") or []))
        added_plans = sorted(set(cur_plans) - set(allowed))
        removed_plans = sorted(set(allowed) - set(cur_plans))
        if not cur_plans or added_plans:
            changed.append({
                "sql_digest": d,
                "text": text,
                "baseline": allowed,
                "current": cur_plans,
                "added_plans": added_plans,
                "removed_plans": removed_plans,
            })
        else:
            excluded_pass += 1

    for d in sorted(baseline_keys | current_keys):
        cur = digests.get(d)
        base = baseline_wl.get(d)
        text = ((cur or base) or {}).get("text", "")[:TEXT_LEN]
        if base is not None and cur is None:
            missing.append({"sql_digest": d, "text": text,
                            "baseline": sorted(base.get("plans") or [])})
            continue
        cur_plans = sorted(set((cur or {}).get("rs") or []))
        if base is None:
            if cur_plans:
                added.append({"sql_digest": d, "text": text, "current": cur_plans})
            continue
        base_plans = sorted(set(base.get("plans") or []))
        added_plans = sorted(set(cur_plans) - set(base_plans))
        removed_plans = sorted(set(base_plans) - set(cur_plans))
        if not cur_plans or added_plans:
            changed.append({
                "sql_digest": d,
                "text": text,
                "baseline": base_plans,
                "current": cur_plans,
                "added_plans": added_plans,
                "removed_plans": removed_plans,
            })
        elif removed_plans:
            subset.append({
                "sql_digest": d,
                "text": text,
                "baseline": base_plans,
                "current": cur_plans,
                "missing_plans": removed_plans,
            })
        else:
            unchanged += 1
    return {
        "baseline_digests": len(baseline_keys),
        "unchanged": unchanged,
        "subset": subset,
        "subset_count": len(subset),
        "changed": changed,
        "added": added,
        "missing": missing,
        "excluded": len(excluded_set),
        "excluded_passed": excluded_pass,
        "changed_count": len(changed) + len(added) + len(missing),
    }


def stability_of(runs, baseline):
    """Compare benchmark workloads present in `runs` (and non-empty in `baseline`) against
    `baseline` (`plan-stability-baseline.json`, #856)."""
    base_wls = baseline.get("workloads") or {}
    excl_wls = baseline.get("excluded") or {}
    by_wl = {doc["workload"]: doc for doc in runs
             if doc.get("workload") in BASELINE_WORKLOADS
             and not doc.get("error") and "digests" in doc}
    out = {}
    for wl in sorted(by_wl):
        if wl not in base_wls:
            continue
        doc = by_wl[wl]
        res = compare_baseline(doc["digests"], base_wls[wl], excl_wls.get(wl))
        res["part"] = doc.get("part")
        out[wl] = res
    return out


def baseline_of(runs, old, merge=True):
    """Build `plan-stability-baseline.json` from `plan-match-{tpch,tpcc,sysbench}.json` in `runs`.

    Workloads in `BASELINE_WORKLOADS` not present in `runs` keep their entries from `old`.
    Excluded SQL digests from `old` are preserved and omitted from `"workloads"`.
    By default (`merge=True`), observed `rs` plans are unioned into existing baseline entries
    (preserving existing `text` and known alternate plans); pass `merge=False` (`--replace`) to
    rebuild touched workloads from scratch (drops alternate plans not seen in `runs`).
    """
    wls = {w: {d: dict(entry) for d, entry in v.items()}
           for w, v in (old.get("workloads") or {}).items() if w in BASELINE_WORKLOADS}
    excluded = {w: dict(sorted(v.items())) for w, v in (old.get("excluded") or {}).items()
                if w in BASELINE_WORKLOADS and v}
    for doc in runs:
        wl = doc.get("workload")
        if wl not in BASELINE_WORKLOADS or doc.get("error") or "digests" not in doc:
            continue
        excl = set(excluded.get(wl, ()))
        cur_entries = {
            d: {"plans": sorted(set(v.get("rs") or [])), "text": v.get("text", "")[:TEXT_LEN]}
            for d, v in sorted(doc["digests"].items())
            if d not in excl and (v.get("rs") or [])
        }
        if merge and wl in wls:
            merged = dict(wls[wl])
            for d, entry in cur_entries.items():
                if d in merged:
                    merged[d] = {
                        "plans": sorted(set(merged[d].get("plans") or []) | set(entry["plans"])),
                        "text": merged[d].get("text") or entry["text"],
                    }
                else:
                    merged[d] = entry
            wls[wl] = dict(sorted(merged.items()))
        else:
            wls[wl] = cur_entries
    return {
        "_comment": (
            "Plan stability baseline for tidb-rs (--new-stack=strict) on benchmark workloads "
            "(TPC-H 22, TPC-C, sysbench; #856, ROADMAP §7.2 layer 3). Each entry stores the set "
            "of known plan digests for that SQL digest: a non-empty subset is informational; "
            "a plan outside the baseline set, an empty new-stack plan set, or an added/missing "
            "SQL digest raises REGRESSED. Refresh from weekly CI artifacts via "
            "`python3 tools/weekly/plan_match.py baseline --in <artifact-dir> --merge "
            "--baseline tools/weekly/plan-stability-baseline.json "
            "--out tools/weekly/plan-stability-baseline.json` (edit an entry manually to retire "
            "an obsolete plan; `--replace` rebuilds a workload from scratch and drops unseen alternates)."
        ),
        "workloads": dict(sorted(wls.items())),
        "excluded": dict(sorted(excluded.items())),
    }


def cmd_reset(args):
    conn = connect(args.a)
    with conn.cursor() as cur:
        cur.execute("SET GLOBAL tidb_enable_stmt_summary = 0")
        cur.execute("SET GLOBAL tidb_enable_stmt_summary = 1")
    conn.close()


def cmd_snapshot(args):
    rows = summary(args.ep, args.db)
    with open(args.json, "w") as f:
        json.dump({f"{d} {p}": n for (d, p), (n, _) in rows.items()}, f, indent=1)


def tpch_queries(path):
    text = open(path).read()
    start = text.index("-- ab:test")
    setup = [s for s in re.sub(r"--[^\n]*", "", text[:start]).split(";") if s.strip()]
    qs = [(m.group(1), m.group(2).strip().rstrip(";"))
          for m in re.finditer(r"-- (Q\d+)\n(.*?;)", text[start:], re.S)]
    return setup, qs


def cmd_tpch(args):
    import pymysql

    setup, qs = tpch_queries(args.queries)
    a, b = connect(args.a, args.db), connect(args.b, args.db)
    res = {}
    with a.cursor() as ca, b.cursor() as cb:
        for s in setup:
            ca.execute(s)
        for name, sql in qs:
            r = {}
            for side, cur in (("a", ca), ("b", cb)):
                try:
                    cur.execute(sql)
                    cur.fetchall()
                    r[side] = "ok"
                except pymysql.MySQLError as e:
                    r[side] = f"{e.args[0]}: {str(e.args[1])[:120]}" if len(e.args) > 1 else str(e)
            res[name] = r
            print(name, r, flush=True)
    with open(args.json, "w") as f:
        json.dump(res, f, indent=1)
    # A query Go cannot run means the data or the setup is broken.
    sys.exit(2 if any(r["a"] != "ok" for r in res.values()) else 0)


def cmd_collect(args):
    def before(path):
        if not path:
            return None
        with open(path) as f:
            return json.load(f)

    doc = {"part": args.part, "workload": args.workload, "db": args.db}
    try:
        go_rows = delta(summary(args.a, args.db), before(args.a_before))
        rs_rows = delta(summary(args.b, args.db), before(args.b_before))
    except Exception as e:  # noqa: BLE001 - reported: the part is incomplete
        doc["error"] = f"cannot read statements_summary: {str(e)[:300]}"
        json.dump(doc, open(args.json, "w"), indent=1)
        print(doc["error"], file=sys.stderr)
        sys.exit(2)
    if args.sent:
        try:
            sent = sent_digests(args.a, args.sent)
        except Exception as e:  # noqa: BLE001 - reported: the part is incomplete
            doc["error"] = f"cannot read the statements tidb-ab sent: {str(e)[:300]}"
            json.dump(doc, open(args.json, "w"), indent=1)
            print(doc["error"], file=sys.stderr)
            sys.exit(2)
        doc["go_only_reads"] = len({d for d, _ in go_rows if d not in sent})
        go_rows = {k: v for k, v in go_rows.items() if k[0] in sent}
    doc.update(compare(go_rows, rs_rows))
    code = 0
    if not doc["go_digests"]:
        doc["error"] = "Go TiDB's statements summary has no reads of this workload"
        code = 2
    elif args.expected:
        exp = load_expected(args.expected).get("workloads", {}).get(args.workload, {})
        doc["gate"] = gate(doc["digests"], exp)
        code = 1 if doc["gate"]["worse"] else 0
    with open(args.json, "w") as f:
        json.dump(doc, f, indent=1)
    c = doc["counts"]
    print(f"{args.workload}: {c['match']}/{doc['go_digests']} SQL digests match "
          f"(partial {c['partial']}, mismatch {c['mismatch']}, not on the new stack {c['missing']})")
    for k in ("worse", "improved"):
        for line in (doc.get("gate") or {}).get(k, []):
            print(f"{k}: {line}")
    sys.exit(code)


def expected_of(runs, old):
    """The expected file: every SQL digest that does not match, per workload of `runs`; the
    workloads not in `runs` keep the entries of `old`."""
    wls = dict(old.get("workloads", {}))
    for doc in runs:
        if doc.get("error") or "digests" not in doc:
            continue
        wls[doc["workload"]] = {d: {"status": v["status"], "text": v["text"]}
                                for d, v in doc["digests"].items() if v["status"] != "match"}
    return {"_comment": "SQL digests whose plan digests on the new stack (--new-stack=strict) are not "
                        "Go TiDB's, per workload of the weekly build (tools/weekly/plan_match.py; "
                        "specs/D14.2-stmtsummary/spec.md §2). A ratchet: a SQL digest that does not match "
                        "and is not listed with that status is RED; remove entries that match.",
            "workloads": dict(sorted(wls.items()))}


def runs_in(base):
    out = []
    for p in sorted(glob.glob(os.path.join(base, "**", "plan-match-*.json"), recursive=True)):
        with open(p) as f:
            out.append(json.load(f))
    return out


def cmd_expected(args):
    doc = expected_of(runs_in(args.inp), load_expected(args.expected))
    with open(args.out, "w") as f:
        json.dump(doc, f, indent=1)
        f.write("\n")


def cmd_baseline(args):
    doc = baseline_of(runs_in(args.inp), load_baseline(args.baseline), merge=not args.replace)
    with open(args.out, "w") as f:
        json.dump(doc, f, indent=1)
        f.write("\n")


def cmd_stability(args):
    baseline = load_baseline(args.baseline)
    res = stability_of(runs_in(args.inp), baseline)
    if args.json:
        with open(args.json, "w") as f:
            json.dump(res, f, indent=1)
            f.write("\n")
    if not res:
        print("no benchmark workloads (tpch, tpcc, sysbench) found to compare against baseline",
              file=sys.stderr)
        sys.exit(2)
    drift = 0
    for wl, r in sorted(res.items()):
        drift += r["changed_count"]
        excl_n = r["excluded"]
        excl_s = f"{excl_n} ({r['excluded_passed']} passed)" if excl_n else "0"
        print(f"{wl}: {r['unchanged']}/{r['baseline_digests']} exact, "
              f"{r['subset_count']} subset "
              f"(changed {len(r['changed'])}, added {len(r['added'])}, "
              f"missing {len(r['missing'])}, excluded {excl_s})")
        for item in r["changed"]:
            base_s = ", ".join(p[:12] for p in item["baseline"]) or "none"
            cur_s = ", ".join(p[:12] for p in item["current"]) or "none"
            print(f"  changed {item['sql_digest'][:12]} ({item['text'][:80]}): "
                  f"baseline [{base_s}] -> current [{cur_s}]")
        for item in r["added"]:
            cur_s = ", ".join(p[:12] for p in item["current"]) or "none"
            print(f"  added   {item['sql_digest'][:12]} ({item['text'][:80]}): [{cur_s}]")
        for item in r["missing"]:
            base_s = ", ".join(p[:12] for p in item["baseline"]) or "none"
            print(f"  missing {item['sql_digest'][:12]} ({item['text'][:80]}): was [{base_s}]")
        for item in r["subset"]:
            base_s = ", ".join(p[:12] for p in item["baseline"]) or "none"
            cur_s = ", ".join(p[:12] for p in item["current"]) or "none"
            print(f"  subset  {item['sql_digest'][:12]} ({item['text'][:80]}): "
                  f"[{cur_s}] of [{base_s}] (info only)")
    sys.exit(1 if drift else 0)


def main():
    ap = argparse.ArgumentParser()
    sub = ap.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("reset")
    p.add_argument("--a", required=True)
    p = sub.add_parser("snapshot")
    p.add_argument("--ep", required=True)
    p.add_argument("--db")
    p.add_argument("--json", required=True)
    p = sub.add_parser("tpch")
    p.add_argument("--a", required=True)
    p.add_argument("--b", required=True)
    p.add_argument("--db", default="tpch")
    p.add_argument("--queries", required=True)
    p.add_argument("--json", required=True)
    p = sub.add_parser("collect")
    p.add_argument("--a", required=True)
    p.add_argument("--b", required=True)
    p.add_argument("--db", help="the workload's database (default: every database; give --sent)")
    p.add_argument("--workload", required=True)
    p.add_argument("--part", required=True)
    p.add_argument("--a-before")
    p.add_argument("--b-before")
    p.add_argument("--sent", nargs="*", help="tidb-ab's results.jsonl: compare only the statements it "
                   "sent to both servers")
    p.add_argument("--expected", help="plan-digest-expected.json; exit 1 when worse")
    p.add_argument("--json", required=True)
    p = sub.add_parser("expected")
    p.add_argument("--in", dest="inp", required=True)
    p.add_argument("--expected")
    p.add_argument("--out", required=True)
    p = sub.add_parser("baseline")
    p.add_argument("--in", dest="inp", required=True)
    p.add_argument("--baseline", help="existing plan-stability-baseline.json to preserve untouched workloads/excluded")
    mode = p.add_mutually_exclusive_group()
    mode.add_argument("--merge", action="store_true",
                      help="union observed plans into existing baseline entries (default; preserves known alternates)")
    mode.add_argument("--replace", action="store_true",
                      help="replace touched workloads from scratch (drops alternate plans not seen in --in)")
    p.add_argument("--out", required=True)
    p = sub.add_parser("stability")
    p.add_argument("--in", dest="inp", required=True)
    p.add_argument("--baseline", default=DEFAULT_BASELINE, help=f"plan-stability-baseline.json (default {DEFAULT_BASELINE})")
    p.add_argument("--json", help="optional JSON output path")
    args = ap.parse_args()
    {"reset": cmd_reset, "snapshot": cmd_snapshot, "tpch": cmd_tpch, "collect": cmd_collect,
     "expected": cmd_expected, "baseline": cmd_baseline, "stability": cmd_stability}[args.cmd](args)


if __name__ == "__main__":
    main()
