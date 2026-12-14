#!/usr/bin/env python3
"""Tests of report.py's verdict (run by CI: `python3 tools/weekly/test_report.py`)."""

import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
OPS = {"Point_Get": {"match": 10, "mismatch": 0, "unsupported": 0, "both_error": 0}}


def classified(mismatch=0, unsupported=0):
    ops = {k: dict(v) for k, v in OPS.items()}
    ops["Point_Get"]["mismatch"] = mismatch
    return {"statements": 10 + mismatch + unsupported,
            "totals": {"match": 10, "mismatch": mismatch, "unsupported": unsupported, "both_error": 0},
            "operators": ops, "templates": {}}


def read(path):
    with open(path) as f:
        return f.read()


def write(d, name, obj):
    os.makedirs(d, exist_ok=True)
    with open(os.path.join(d, name), "w") as f:
        json.dump(obj, f)


CENSUS_HEADER = ("layer\texpected\ttotal\tnew_stack\tfallback\terror\tskipped\tnew_stack_equal\t"
                 "negative_control\tstatus\n")
PART_LAYERS = {
    "ab": ("workload", "workload-strict", "imported-fallback"),
    "tpch": ("tpch", "tpch-fallback"),
    "tpcc": ("tpcc", "tpcc-fallback", "tpcc-strict"),
    "integrationtest": ("integrationtest",),
    "tiflash": ("tiflash-fallback", "tiflash-strict"),
}


def census_file(d, layer, new_stack=1, fallback=2, error=0, skipped=1, equal=1, expected=None,
                control="failed as required", status="ok", header=CENSUS_HEADER):
    """A census-summary.tsv as tools/ab writes it."""
    total = new_stack + fallback + error + skipped
    expected = total if expected is None else expected
    os.makedirs(d, exist_ok=True)
    with open(os.path.join(d, "census-summary.tsv"), "w") as f:
        f.write(header)
        f.write(f"{layer}\t{expected}\t{total}\t{new_stack}\t{fallback}\t{error}\t{skipped}\t{equal}\t"
                f"{control}\t{status}\n")


PART_PLAN_WORKLOADS = {"ab": ("sysbench",), "tpch": ("tpch",), "tpcc": ("tpcc",)}


def plan_match_file(d, workload, part, digests=None, gate=None, error=None):
    """A plan-match-<workload>.json as tools/weekly/plan_match.py collect writes it."""
    digests = {"d1": {"text": "select ?", "go": ["p1"], "rs": ["p1"], "status": "match"}} \
        if digests is None else digests
    counts = {s: sum(1 for v in digests.values() if v["status"] == s)
              for s in ("match", "partial", "mismatch", "missing")}
    doc = {"part": part, "workload": workload, "db": "x", "go_digests": len(digests), "counts": counts,
           "match_rate": counts["match"] / len(digests) if digests else None, "digests": digests,
           "rs_only": {}}
    if gate is not None:
        doc["gate"] = gate
    if error:
        doc["error"] = error
    write(d, f"plan-match-{workload}.json", doc)


def slowlog_match_file(d, workload, part, slowlog=None, summary=None, gate=None, summary_gate=None,
                       error=None):
    """A slowlog-match-<workload>.json as tools/weekly/slowlog_match.py collect writes it."""
    if slowlog is None:
        slowlog = {
            "go_records": 1, "rs_records": 1, "paired": 1, "missing": 0, "rs_only": 0,
            "record_matches": 1, "record_match_rate": 1.0,
            "field_counts": {"match": 10, "mismatch": 0, "blocked": 0},
            "field_match_rate": 1.0, "by_field": {"DB": {"match": 1, "mismatch": 0, "blocked": 0}},
            "digests": {"d1": {"text": "select 1;", "paired": 1, "fields": {}}},
            "mismatches": [],
        }
    if summary is None:
        summary = {
            "go_rows": 1, "rs_rows": 1, "paired": 1, "missing": 0, "rs_only": 0,
            "record_matches": 1, "record_match_rate": 1.0,
            "field_counts": {"match": 10, "mismatch": 0, "blocked": 0},
            "field_match_rate": 1.0, "by_field": {"EXEC_COUNT": {"match": 1, "mismatch": 0, "blocked": 0}},
            "keys": {"d1 p1": {"text": "select ?", "paired": 1, "fields": {}}},
            "mismatches": [],
        }
    doc = {"part": part, "workload": workload, "db": "x", "slowlog": slowlog, "summary": summary}
    if gate is not None:
        doc["gate"] = gate
    if summary_gate is not None:
        doc["summary_gate"] = summary_gate
    if error:
        doc["error"] = error
    write(d, f"slowlog-match-{workload}.json", doc)


def report(inp, prev=None, parts="ab", expected=None, census=True, extra=(), plans=True, slowlogs=True,
           plan_baseline=None):
    """Runs report.py; `expected` is the accepted integration-test mismatches (default: none).
    `census`: give every part that needs one a passing census, unless the test wrote its own.
    `plans`: likewise a matching plan-digest comparison (plan-match-*.json).
    `slowlogs`: likewise a matching slow-log comparison (slowlog-match-*.json).
    `plan_baseline`: plan-stability baseline dict (default: empty so synthetic tests stay isolated)."""
    if census and not any("census-summary.tsv" in fs for _, _, fs in os.walk(inp)):
        for part in parts.split(","):
            for layer in PART_LAYERS.get(part, ()):
                census_file(os.path.join(inp, "census-default", layer), layer)
    if plans and not any(f.startswith("plan-match-") for _, _, fs in os.walk(inp) for f in fs):
        for part in parts.split(","):
            for w in PART_PLAN_WORKLOADS.get(part, ()):
                plan_match_file(os.path.join(inp, "plan-default"), w, part)
    if slowlogs and not any(f.startswith("slowlog-match-") for _, _, fs in os.walk(inp) for f in fs):
        for part in parts.split(","):
            for w in PART_PLAN_WORKLOADS.get(part, ()):
                slowlog_match_file(os.path.join(inp, "slowlog-default"), w, part)
    out = os.path.join(inp, "report.md")
    exp = os.path.join(inp, "it-expected.json")
    with open(exp, "w") as f:
        json.dump(expected or {}, f)
    pb = os.path.join(inp, "plan-baseline.json")
    with open(pb, "w") as f:
        json.dump(plan_baseline or {"workloads": {}, "excluded": {}}, f)
    cmd = [sys.executable, os.path.join(HERE, "report.py"), "--in", inp, "--parts", parts, "--out", out,
           "--it-expected", exp, "--plan-baseline", pb]
    if prev:
        cmd += ["--previous", prev]
    cmd += list(extra)
    rc = subprocess.run(cmd, capture_output=True, text=True).returncode
    with open(out) as f:
        return rc, f.readline().strip()


def it_results(d, rows, status="ok"):
    """An integrationtest part: integrationtest.json and ab-integrationtest/results.jsonl from
    (test, verdict) pairs; the statement of the i-th pair is at line i."""
    write(d, "integrationtest.json", {"part": "integrationtest", "status": status, "tests": 2, "seconds": 60})
    os.makedirs(f"{d}/ab-integrationtest", exist_ok=True)
    with open(f"{d}/ab-integrationtest/results.jsonl", "w") as f:
        for i, (test, verdict) in enumerate(rows):
            r = {"template": test, "protocol": "text", "verdict": verdict, "query": "select 1", "line": i}
            if verdict != "match":
                r.update(kind="", detail="not supported yet: function 'x'")
            f.write(json.dumps(r) + "\n")


def it_records(d, records):
    """An integrationtest part from raw results.jsonl records (dicts)."""
    write(d, "integrationtest.json", {"part": "integrationtest", "status": "ok", "tests": 1, "seconds": 60})
    os.makedirs(f"{d}/ab-integrationtest", exist_ok=True)
    with open(f"{d}/ab-integrationtest/results.jsonl", "w") as f:
        for r in records:
            f.write(json.dumps({"template": "a/t", "protocol": "text", **r}) + "\n")


def diverged(line, cause_line, cause_sql):
    return {"verdict": "skipped", "query": "select 1", "line": line, "kind": "session diverged",
            "cause": {"line": cause_line, "sql": cause_sql, "var": "database"}}


def strict_round(d, new_ok=3, unsupported=2, mismatch=0, block="D05.3", per_workload=None):
    """The ab part's strict new-stack round (run.sh): routes, results, 1235 answers and the
    new stack's statements per workload (default: all in `sysbench`)."""
    os.makedirs(d, exist_ok=True)
    with open(f"{d}/ab-strict-new.tsv", "w") as f:
        f.write("workload\tnew_stack\n")
        for w, n in (per_workload or {"sysbench": new_ok}).items():
            f.write(f"{w}\t{n}\n")
    with open(f"{d}/ab-strict-routes.txt", "w") as f:
        f.write(f'tidbrs_route_total{{engine="new",reason="ok"}} {new_ok}\n')
        f.write(f'tidbrs_route_total{{engine="poc",reason="{block}"}} {unsupported}\n')
        f.write('tidbrs_route_total{engine="poc",reason="kind"} 7\n')
        f.write('tidbrs_route_total{engine="none",reason="session"} 1\n')
    ops = {"Point_Get": {"match": new_ok, "mismatch": mismatch, "unsupported": unsupported, "both_error": 0}}
    write(d, "ab-strict-classified.json", {
        "statements": new_ok + unsupported + mismatch,
        "totals": {"match": new_ok, "mismatch": mismatch, "unsupported": unsupported, "both_error": 0},
        "operators": ops, "templates": {}})
    os.makedirs(f"{d}/ab-strict-sysbench", exist_ok=True)
    with open(f"{d}/ab-strict-sysbench/results.jsonl", "w") as f:
        for v in ["match"] * new_ok + ["unsupported"] * unsupported + ["mismatch"] * mismatch:
            f.write(json.dumps({"template": "point", "protocol": "text", "verdict": v, "query": "q"}) + "\n")
    msg = f"This version of TiDB doesn't yet support 'x (blocked-by:{block})'"
    with open(f"{d}/ab-strict-sysbench/unsupported.jsonl", "w") as f:
        for _ in range(unsupported):
            f.write(json.dumps({"verdict": "unsupported", "b": {"error": {"code": 1235, "message": msg}}}) + "\n")


RULING = """
[audit]
runs = 3

[[ruling]]
id = "R1"
name = "a-ruling"
class = "divergence"
plane = "error"
layer = "integrationtest"
unit = '^a/t$'
stmt = '^select 1$'
example = "a/t:1"
source = "s"
evidence = "e"
rationale = "r"
approver = "zhigang-du"
approved = "2026-11-21"
reopen = "o"
"""


def hits_file(d, hits):
    os.makedirs(d, exist_ok=True)
    with open(os.path.join(d, "rulings-hits.tsv"), "w") as f:
        f.write("id\tstatus\tlayer\thits\n")
        for rid, n in hits.items():
            f.write(f"{rid}\tapproved\tintegrationtest\t{n}\n")


def history(d, runs):
    """Earlier full runs' rulings-run.tsv, newest first."""
    for i, hits in enumerate(runs):
        os.makedirs(f"{d}/{i:02d}-run", exist_ok=True)
        with open(f"{d}/{i:02d}-run/rulings-run.tsv", "w") as f:
            f.write("id\thits\n" + "".join(f"{k}\t{v}\n" for k, v in hits.items()))


class VerdictTest(unittest.TestCase):
    def test_ruled_statement_is_not_red_and_is_listed(self):
        with tempfile.TemporaryDirectory() as d:
            it_records(f"{d}/part", [{"verdict": "match", "query": "select 2", "line": 0},
                                     {"verdict": "ruled", "kind": "ruled:R1", "query": "select 1", "line": 1}])
            hits_file(f"{d}/part/ab-integrationtest", {"R1": 1})
            ledger = os.path.join(d, "rulings.toml")
            with open(ledger, "w") as f:
                f.write(RULING)
            rc, first = report(d, parts="integrationtest", extra=["--rulings", ledger])
            self.assertEqual(rc, 0)
            self.assertTrue(first.startswith("**GREEN**"), first)
            with open(f"{d}/report.md") as f:
                text = f.read()
            self.assertIn("`a/t:1` ruled:R1 `select 1`", text)
            self.assertIn("1 ruled", text)
            with open(f"{d}/rulings-run.tsv") as f:
                self.assertEqual(f.read(), "id\thits\nR1\t1\n")

    def test_ruling_without_hits_in_n_full_runs_is_red(self):
        # The negative control of the hit audit: 0 hits now and in the 2 earlier full runs.
        with tempfile.TemporaryDirectory() as d:
            it_records(f"{d}/part", [{"verdict": "match", "query": "select 2", "line": 0}])
            hits_file(f"{d}/part/ab-integrationtest", {"R1": 0})
            ledger = os.path.join(d, "rulings.toml")
            with open(ledger, "w") as f:
                f.write(RULING)
            history(f"{d}/hist", [{"R1": 0}, {"R1": 0}])
            rc, first = report(d, parts="integrationtest",
                               extra=["--rulings", ledger, "--rulings-history", f"{d}/hist"])
            self.assertEqual(rc, 1)
            self.assertTrue(first.startswith("**RED**"), first)
            with open(f"{d}/report.md") as f:
                self.assertIn("AUDIT FAILED", f.read())
            # A hit in the window: green. Only two full runs so far: not audited yet.
            for runs in ([{"R1": 0}, {"R1": 2}], [{"R1": 0}]):
                history(f"{d}/hist2-{len(runs)}", runs)
                rc, first = report(d, parts="integrationtest",
                                   extra=["--rulings", ledger, "--rulings-history", f"{d}/hist2-{len(runs)}"])
                self.assertEqual(rc, 0, runs)

    def test_expired_cosmetic_ruling_still_firing_is_a_warning(self):
        with tempfile.TemporaryDirectory() as d:
            it_records(f"{d}/part", [{"verdict": "ruled", "kind": "ruled:R1", "query": "select 1", "line": 1}])
            hits_file(f"{d}/part/ab-integrationtest", {"R1": 1})
            ledger = os.path.join(d, "rulings.toml")
            with open(ledger, "w") as f:
                f.write(RULING.replace('class = "divergence"', 'class = "cosmetic"')
                        .replace('reopen = "o"', 'reopen = "o"\nexpires = "2026-11-01"'))
            rc, first = report(d, parts="integrationtest", extra=["--rulings", ledger, "--today", "2026-11-21"])
            self.assertEqual(rc, 2)
            self.assertTrue(first.startswith("**REGRESSED**"), first)
            with open(f"{d}/report.md") as f:
                self.assertIn("expired on 2026-11-01 and still fires", f.read())

    def test_ledger_audit_needs_a_full_run(self):
        # The nightly (no integrationtest part) does not audit, whatever the history says.
        with tempfile.TemporaryDirectory() as d:
            write(d, "ab.json", {"part": "ab", "status": "ok"})
            write(d, "ab-classified.json", classified())
            hits_file(f"{d}/ab", {"R1": 0})
            ledger = os.path.join(d, "rulings.toml")
            with open(ledger, "w") as f:
                f.write(RULING)
            history(f"{d}/hist", [{"R1": 0}, {"R1": 0}])
            rc, first = report(d, parts="ab", extra=["--rulings", ledger, "--rulings-history", f"{d}/hist"])
            self.assertEqual(rc, 0, first)

    def test_mismatch_plus_error_is_red(self):
        # One workload mismatched (exit 1), another errored (exit 2): run.sh may record the
        # part as incomplete, but the raw results hold a mismatch.
        with tempfile.TemporaryDirectory() as d:
            write(f"{d}/part-ab", "ab.json", {"part": "ab", "status": "incomplete", "exit": 2})
            write(f"{d}/part-ab", "ab-classified.json", classified(mismatch=1))
            rc, first = report(d)
            self.assertEqual(rc, 1)
            self.assertTrue(first.startswith("**RED**"), first)

    def test_mismatch_in_results_jsonl_is_red_without_classified(self):
        # classify.py failed: no ab-classified.json, but tidb-ab's results hold a mismatch.
        with tempfile.TemporaryDirectory() as d:
            write(f"{d}/part-ab", "ab.json", {"part": "ab", "status": "incomplete"})
            os.makedirs(f"{d}/part-ab/ab-sysbench")
            with open(f"{d}/part-ab/ab-sysbench/results.jsonl", "w") as f:
                f.write(json.dumps({"template": "t", "protocol": "text", "verdict": "mismatch", "query": "q"}) + "\n")
            rc, first = report(d)
            self.assertEqual(rc, 1)
            self.assertTrue(first.startswith("**RED**"), first)

    def test_faults_and_locks_raw_wrong_results_are_red(self):
        with tempfile.TemporaryDirectory() as d:
            write(d, "faults.json", {"part": "faults", "status": "ok"})
            write(d, "faults-raw.json", {"results": [{"scenario": "kill_tikv", "summary": {
                "A": {"point": {"wrong": 0, "errors": {}, "max_stall_ms": 1}},
                "B": {"point": {"wrong": 2, "errors": {}, "max_stall_ms": 1}}}}],
                "new_inconsistencies": [], "incomplete": []})
            write(d, "locks.json", {"part": "locks", "status": "ok"})
            write(d, "locks-raw.json", [{"case": "c", "shape": "s", "same": False}])
            rc, first = report(d, parts="faults,locks")
            self.assertEqual(rc, 1)
            self.assertTrue(first.startswith("**RED**"), first)

    def test_incomplete_and_green(self):
        with tempfile.TemporaryDirectory() as d:
            write(d, "ab.json", {"part": "ab", "status": "incomplete"})
            write(d, "ab-classified.json", classified())
            self.assertEqual(report(d)[0], 2)
        with tempfile.TemporaryDirectory() as d:
            write(d, "ab.json", {"part": "ab", "status": "ok"})
            write(d, "ab-classified.json", classified())
            rc, first = report(d)
            self.assertEqual(rc, 0)
            self.assertTrue(first.startswith("**GREEN**"), first)

    def test_more_unsupported_than_baseline_is_regressed(self):
        with tempfile.TemporaryDirectory() as d:
            write(f"{d}/cur", "ab.json", {"part": "ab", "status": "ok"})
            write(f"{d}/cur", "ab-classified.json", classified(unsupported=3))
            write(f"{d}/prev", "ab-classified.json", classified())
            rc, first = report(f"{d}/cur", f"{d}/prev")
            self.assertEqual(rc, 2)
            self.assertTrue(first.startswith("**REGRESSED**"), first)

    @staticmethod
    def earlier_run(d, verdict, title, unsupported):
        """An earlier run's results as the workflow downloads them: report.md and the parts."""
        write(f"{d}/results/part-ab", "ab-classified.json", classified(unsupported=unsupported))
        with open(f"{d}/report.md", "w") as f:
            f.write(f"**{verdict}**: something.\n\n# {title}\n")

    def test_last_run_is_the_previous_run_and_is_named(self):
        # #510: the W48 weekly (week 48's run) compared with the last GREEN run (W46: 27
        # unsupported) instead of the previous one (W47: 33), and did not say which run.
        with tempfile.TemporaryDirectory() as d:
            write(f"{d}/cur", "ab.json", {"part": "ab", "status": "ok"})
            write(f"{d}/cur", "ab-classified.json", classified(unsupported=117))
            self.earlier_run(f"{d}/prev", "REGRESSED", "tidb-rs weekly build 2026-W47 (2026-11-20)", 33)
            self.earlier_run(f"{d}/base", "GREEN", "tidb-rs weekly build 2026-W46 (2026-11-13)", 27)
            rc, first = report(f"{d}/cur", f"{d}/prev", extra=[
                "--previous-run", "47", "--baseline", f"{d}/base", "--baseline-run", "46"])
            self.assertEqual(rc, 2, first)
            text = read(f"{d}/cur/report.md")
            self.assertIn("Compared with the last run: tidb-rs weekly build 2026-W47 (2026-11-20), "
                          "REGRESSED, run 47.", text)
            self.assertIn("Against the last run (tidb-rs weekly build 2026-W47 (2026-11-20), REGRESSED, "
                          "run 47):\n- `unsupported` statements up by 84 (33 → 117)", text)
            self.assertIn("Against the baseline (tidb-rs weekly build 2026-W46 (2026-11-13), GREEN, "
                          "run 46):\n- `unsupported` statements up by 90 (27 → 117)", text)

    def test_still_worse_than_the_baseline_is_regressed(self):
        # The previous run was already as bad (REGRESSED, not accepted): still reported.
        with tempfile.TemporaryDirectory() as d:
            write(f"{d}/cur", "ab.json", {"part": "ab", "status": "ok"})
            write(f"{d}/cur", "ab-classified.json", classified(unsupported=3))
            self.earlier_run(f"{d}/prev", "REGRESSED", "prev", 3)
            self.earlier_run(f"{d}/base", "GREEN", "base", 0)
            rc, first = report(f"{d}/cur", f"{d}/prev", extra=["--baseline", f"{d}/base"])
            self.assertEqual(rc, 2, first)
            text = read(f"{d}/cur/report.md")
            self.assertNotIn("Against the last run", text)
            self.assertIn("Against the baseline (base, GREEN):", text)
        # The baseline is the previous run: listed once.
        with tempfile.TemporaryDirectory() as d:
            write(f"{d}/cur", "ab.json", {"part": "ab", "status": "ok"})
            write(f"{d}/cur", "ab-classified.json", classified(unsupported=3))
            self.earlier_run(f"{d}/prev", "GREEN", "prev", 0)
            rc, first = report(f"{d}/cur", f"{d}/prev", extra=["--baseline", f"{d}/prev"])
            self.assertEqual(rc, 2, first)
            text = read(f"{d}/cur/report.md")
            self.assertIn("Against the last run (prev, GREEN):", text)
            self.assertNotIn("Against the baseline", text)

    def test_turned_red_notice(self):
        def run(prev_verdict):
            d = tempfile.mkdtemp()
            self.addCleanup(shutil.rmtree, d, True)
            write(f"{d}/cur", "ab.json", {"part": "ab", "status": "ok"})
            write(f"{d}/cur", "ab-classified.json", classified(mismatch=2))
            prev = None
            if prev_verdict:
                self.earlier_run(f"{d}/prev", prev_verdict, "tidb-rs nightly build 2026-W48 (2026-11-26)", 0)
                prev = f"{d}/prev"
            rc, _ = report(f"{d}/cur", prev, extra=["--previous-run", "9"] if prev else [])
            path = f"{d}/cur/turned-red.md"
            return rc, read(path) if os.path.exists(path) else None

        rc, notice = run("GREEN")
        self.assertEqual(rc, 1)
        self.assertIn("turned red (the last run, tidb-rs nightly build 2026-W48 (2026-11-26), GREEN, "
                      "run 9, was not).", notice)
        self.assertIn("Failing parts: `ab`.", notice)
        self.assertIn("- `ab`: 2 mismatches", notice)
        self.assertIsNotNone(run("REGRESSED")[1])
        self.assertIsNotNone(run(None)[1])
        # Already red last time: no new notice.
        self.assertIsNone(run("RED")[1])
        # Not red: no notice.
        with tempfile.TemporaryDirectory() as d:
            write(d, "ab.json", {"part": "ab", "status": "ok"})
            write(d, "ab-classified.json", classified())
            self.assertEqual(report(d)[0], 0)
            self.assertFalse(os.path.exists(f"{d}/turned-red.md"))

    def test_tpch_query_no_longer_executable_is_regressed(self):
        with tempfile.TemporaryDirectory() as d:
            write(f"{d}/cur", "tpch.json", {"part": "tpch", "status": "ok"})
            write(f"{d}/cur", "tpch-time.json", {"Q6": {"a_ms": 1.0, "b_ms": None, "b_error": "1235: x"}})
            write(f"{d}/prev", "tpch-time.json", {"Q6": {"a_ms": 1.0, "b_ms": 2.0, "b_error": None}})
            rc, first = report(f"{d}/cur", f"{d}/prev", parts="tpch")
            self.assertEqual(rc, 2)
            self.assertTrue(first.startswith("**REGRESSED**"), first)


    def test_integrationtest_mismatch_is_red(self):
        # Even though run.sh said ok: the raw results hold a mismatch.
        with tempfile.TemporaryDirectory() as d:
            it_results(f"{d}/part-integrationtest", [("a/t", "match"), ("a/t", "mismatch")])
            rc, first = report(d, parts="integrationtest")
            self.assertEqual(rc, 1)
            self.assertTrue(first.startswith("**RED**"), first)

    def test_integrationtest_unsupported_is_not_a_failure(self):
        with tempfile.TemporaryDirectory() as d:
            it_results(d, [("a/t", "match"), ("a/t", "unsupported"), ("b/t", "unsupported")])
            rc, first = report(d, parts="integrationtest")
            self.assertEqual(rc, 0)
            self.assertTrue(first.startswith("**GREEN**"), first)

    def test_integrationtest_more_unsupported_than_baseline_is_regressed(self):
        with tempfile.TemporaryDirectory() as d:
            it_results(f"{d}/cur", [("a/t", "unsupported"), ("a/t", "unsupported")])
            it_results(f"{d}/prev", [("a/t", "match"), ("a/t", "unsupported")])
            rc, first = report(f"{d}/cur", f"{d}/prev", parts="integrationtest")
            self.assertEqual(rc, 2)
            self.assertTrue(first.startswith("**REGRESSED**"), first)

    def test_integrationtest_unsupported_in_a_new_test_is_not_regressed(self):
        # A test the baseline did not run (the selection changed) is not compared.
        with tempfile.TemporaryDirectory() as d:
            it_results(f"{d}/cur", [("a/t", "match"), ("b/t", "unsupported")])
            it_results(f"{d}/prev", [("a/t", "match")])
            rc, first = report(f"{d}/cur", f"{d}/prev", parts="integrationtest")
            self.assertEqual(rc, 0)
            self.assertTrue(first.startswith("**GREEN**"), first)

    def test_integrationtest_expected_mismatch_is_not_red(self):
        # run.sh says fail (ab exits 1 on any mismatch); the only mismatch is accepted.
        with tempfile.TemporaryDirectory() as d:
            it_results(d, [("a/t", "match"), ("a/t", "mismatch")], status="fail")
            rc, first = report(d, parts="integrationtest",
                               expected={"a/t:1": {"class": "bug", "reason": "r", "issue": "TODO"}})
            self.assertEqual(rc, 0)
            self.assertTrue(first.startswith("**GREEN**"), first)
            with open(f"{d}/report.md") as f:
                self.assertIn("**0 new**, 1 known", f.read())

    def test_integrationtest_unlisted_mismatch_is_red(self):
        with tempfile.TemporaryDirectory() as d:
            it_results(d, [("a/t", "mismatch"), ("a/t", "mismatch")], status="fail")
            rc, first = report(d, parts="integrationtest",
                               expected={"a/t:0": {"class": "nondeterministic", "reason": "r"}})
            self.assertEqual(rc, 1)
            self.assertTrue(first.startswith("**RED**"), first)

    def test_integrationtest_stale_expected_entry_is_reported(self):
        # a/t:0 ran and matched: listed as fixed, not a failure. b/t:5 did not run: not listed.
        with tempfile.TemporaryDirectory() as d:
            it_results(d, [("a/t", "match")])
            rc, first = report(d, parts="integrationtest", expected={
                "a/t:0": {"class": "bug", "reason": "r", "issue": "TODO"},
                "b/t:5": {"class": "bug", "reason": "r", "issue": "TODO"}})
            self.assertEqual(rc, 0)
            with open(f"{d}/report.md") as f:
                text = f.read()
            self.assertIn("Fixed, remove from integrationtest-expected.json: `a/t:0` (now match)", text)
            self.assertNotIn("b/t:5", text)

    def test_integrationtest_matching_nondeterministic_entry_is_not_fixed(self):
        # A nondeterministic answer that matched this run is counted apart, not "fixed"; a
        # matching bug entry still is.
        with tempfile.TemporaryDirectory() as d:
            it_results(d, [("a/t", "match"), ("a/t", "match")])
            rc, first = report(d, parts="integrationtest", expected={
                "a/t:0": {"class": "bug", "reason": "r", "issue": "TODO"},
                "a/t:1": {"class": "nondeterministic", "reason": "r"}})
            self.assertEqual(rc, 0)
            with open(f"{d}/report.md") as f:
                text = f.read()
            self.assertIn("Fixed, remove from integrationtest-expected.json: `a/t:0` (now match).", text)
            self.assertNotIn("a/t:1", text)
            self.assertIn("Nondeterministic entries that matched this run (keep them, they vary "
                          "between runs): 1.", text)

    def test_integrationtest_more_diverged_skips_than_baseline_is_regressed(self):
        # tidb-rs starts rejecting a USE: its reads are skipped, nothing mismatches.
        with tempfile.TemporaryDirectory() as d:
            it_records(f"{d}/prev", [{"verdict": "match", "query": "select 1", "line": 1},
                                     {"verdict": "b_set_rejected", "query": "set x = 1", "line": 9}])
            it_records(f"{d}/cur", [
                {"verdict": "b_error", "query": "use  DB1;", "line": 1, "kind": "use rejected",
                 "detail": "1049: Unknown database 'db1'"},
                diverged(2, 1, "use  DB1;"), diverged(3, 1, "use  DB1;")])
            rc, first = report(f"{d}/cur", prev=f"{d}/prev", parts="integrationtest")
            self.assertEqual(rc, 2)
            self.assertTrue(first.startswith("**REGRESSED**"), first)
            with open(f"{d}/cur/report.md") as f:
                text = f.read()
            self.assertIn("`session diverged` up by 2 (0 → 2)", text)
            self.assertIn("| `use db1` **(new)** | 1 | 2 | 0 |", text)
            self.assertIn("use rejected: 1049", text)  # a rejected USE is a tidb-rs error
            self.assertIn("1 reads sent to tidb-rs", text)  # skipped reads are not sent

    def test_integrationtest_session_binding_is_not_a_rejected_statement(self):
        # A session binding ran on A only (a write): the plan-source reads skipped after it are
        # counted on their own line, not as reads hidden by a rejected statement (#516 review).
        binding = "create binding for select 1 using select 1"
        with tempfile.TemporaryDirectory() as d:
            skipped = diverged(3, 2, binding)
            skipped["cause"]["var"] = "session binding"
            it_records(d, [{"verdict": "b_set_rejected", "query": "set x = 1", "line": 1},
                           diverged(2, 1, "set x = 1"), skipped])
            rc, first = report(d, parts="integrationtest")
            self.assertEqual(rc, 0, first)
            with open(f"{d}/report.md") as f:
                text = f.read()
            self.assertIn("(`session diverged`): **1**.", text)
            self.assertIn("after a session binding that ran on A only (not rejected: tidb-rs never "
                          "runs writes): **1**, after 1 distinct statements.", text)
            self.assertIn("| `set x = 1` | 1 | 1 | 0 |", text)
            self.assertNotIn("| `create binding", text)

    def test_integrationtest_rejected_setting_skips_are_counted_apart(self):
        # #749: an EXPLAIN (or a read of the variable) while a plan setting tidb-rs rejected is
        # in effect is skipped as "rejected setting in effect": its own line and column, and it
        # neither counts as "session diverged" nor moves that growth line.
        rej = {"verdict": "b_set_rejected", "query": "set tidb_cost_model_version=1", "line": 1,
               "kind": "session", "detail": "1235: x"}
        with tempfile.TemporaryDirectory() as d:
            setting = diverged(2, 1, "set tidb_cost_model_version=1")
            setting["kind"] = "rejected setting in effect"
            it_records(f"{d}/prev", [rej])
            it_records(f"{d}/cur", [rej, setting, dict(setting, line=3)])
            rc, first = report(f"{d}/cur", prev=f"{d}/prev", parts="integrationtest")
            self.assertTrue(first.startswith("**GREEN**"), first)
            with open(f"{d}/cur/report.md") as f:
                text = f.read()
            self.assertIn("(`session diverged`): **0**.", text)
            self.assertIn("(`rejected setting in effect`, `privileges diverged`, `instance variable set on A`): **2**.", text)
            self.assertIn("| `set tidb_cost_model_version=1` | 1 | 0 | 2 |", text)
            self.assertNotIn("`session diverged` up by", text)

    def test_integrationtest_rejected_statement_seen_before_is_not_new(self):
        with tempfile.TemporaryDirectory() as d:
            rej = {"verdict": "b_set_rejected", "query": "set names gbk", "line": 1, "kind": "session",
                   "detail": "1235: x"}
            it_records(f"{d}/prev", [rej, diverged(2, 1, "set names gbk")])
            it_records(f"{d}/cur", [rej, diverged(2, 1, "set names gbk")])
            rc, first = report(f"{d}/cur", prev=f"{d}/prev", parts="integrationtest")
            self.assertTrue(first.startswith("**GREEN**"), first)
            with open(f"{d}/cur/report.md") as f:
                text = f.read()
            self.assertIn("| `set names gbk` | 1 | 1 | 0 |", text)
            self.assertNotIn("(new)", text)

    def test_integrationtest_baseline_without_rejected_records_is_not_compared(self):
        # A baseline from before ab recorded rejected statements: no REGRESSED, nothing "new".
        with tempfile.TemporaryDirectory() as d:
            it_records(f"{d}/prev", [{"verdict": "match", "query": "select 1", "line": 1}])
            it_records(f"{d}/cur", [
                {"verdict": "b_set_rejected", "query": "set names gbk", "line": 1, "kind": "session"},
                diverged(2, 1, "set names gbk")])
            rc, first = report(f"{d}/cur", prev=f"{d}/prev", parts="integrationtest")
            self.assertTrue(first.startswith("**GREEN**"), first)
            with open(f"{d}/cur/report.md") as f:
                self.assertNotIn("(new)", f.read())

    def test_integrationtest_skipped_expected_entry_is_not_fixed(self):
        # A listed read skipped as "session diverged" did not run on tidb-rs: not "fixed".
        with tempfile.TemporaryDirectory() as d:
            it_records(d, [diverged(5, 1, "use x")])
            rc, first = report(d, parts="integrationtest",
                               expected={"a/t:5": {"class": "bug", "reason": "r", "issue": "#1"}})
            with open(f"{d}/report.md") as f:
                self.assertNotIn("Fixed, remove", f.read())

    def test_integrationtest_results_do_not_count_for_ab(self):
        # A mismatch of the integration tests must not turn the ab part red.
        with tempfile.TemporaryDirectory() as d:
            write(f"{d}/part-ab", "ab.json", {"part": "ab", "status": "ok"})
            write(f"{d}/part-ab", "ab-classified.json", classified())
            it_results(f"{d}/part-integrationtest", [("a/t", "mismatch")])
            rc, first = report(d, parts="ab")
            self.assertEqual(rc, 0)
            self.assertTrue(first.startswith("**GREEN**"), first)

    def test_strict_round_unsupported_is_not_a_failure(self):
        # VS1: the strict round's 1235 answers are expected; the report counts them.
        with tempfile.TemporaryDirectory() as d:
            write(f"{d}/part-ab", "ab.json", {"part": "ab", "status": "ok", "strict": "ok"})
            write(f"{d}/part-ab", "ab-classified.json", classified())
            strict_round(f"{d}/part-ab", new_ok=0, unsupported=5)
            rc, first = report(d)
            self.assertEqual(rc, 0)
            self.assertTrue(first.startswith("**GREEN**"), first)
            with open(os.path.join(d, "report.md")) as f:
                text = f.read()
            self.assertIn("## New stack (`--new-stack=strict`)", text)
            self.assertIn("on the new stack: **0**", text)
            self.assertIn("| `D05.3` | 5 |", text)
            self.assertIn("| poc | D05.3 | 5 |", text)
            self.assertIn("on the PoC: 12; answered 1235 without running anywhere (`none`): 1", text)

    def test_strict_round_mismatch_is_red(self):
        with tempfile.TemporaryDirectory() as d:
            write(f"{d}/part-ab", "ab.json", {"part": "ab", "status": "ok", "strict": "ok"})
            write(f"{d}/part-ab", "ab-classified.json", classified())
            strict_round(f"{d}/part-ab", mismatch=1)
            rc, first = report(d)
            self.assertEqual(rc, 1)
            self.assertTrue(first.startswith("**RED**"), first)

    def test_new_stack_running_less_is_regressed(self):
        with tempfile.TemporaryDirectory() as d:
            prev, cur = f"{d}/prev", f"{d}/cur"
            for x, n in ((prev, 5), (cur, 3)):
                write(x, "ab.json", {"part": "ab", "status": "ok", "strict": "ok"})
                write(x, "ab-classified.json", classified())
                strict_round(x, new_ok=n)
            rc, first = report(cur, prev)
            self.assertEqual(rc, 2)
            self.assertTrue(first.startswith("**REGRESSED**"), first)
            # More is fine, and so is a first run with a strict round.
            rc, first = report(prev, cur)
            self.assertEqual(rc, 0, first)

    def test_new_stack_compared_per_workload(self):
        # A workload dropped from this run makes the total smaller: not a regression. A
        # workload both runs ran with fewer new-stack statements is.
        with tempfile.TemporaryDirectory() as d:
            prev, cur = f"{d}/prev", f"{d}/cur"
            for x, per in ((prev, {"sysbench": 5, "sample": 4}), (cur, {"sysbench": 6})):
                write(x, "ab.json", {"part": "ab", "status": "ok", "strict": "ok"})
                write(x, "ab-classified.json", classified())
                strict_round(x, new_ok=sum(per.values()), per_workload=per)
            rc, first = report(cur, prev)
            self.assertEqual(rc, 0, first)
            write(cur, "ab.json", {"part": "ab", "status": "ok", "strict": "ok"})
            strict_round(cur, new_ok=8, per_workload={"sysbench": 4, "sample": 4})
            rc, first = report(cur, prev)
            self.assertEqual(rc, 2)
            self.assertTrue(first.startswith("**REGRESSED**"), first)

    def test_strict_unsupported_does_not_count_as_ab_unsupported(self):
        # The strict round answers more 1235s than the baseline's default round had
        # `unsupported`: not a regression of the ab part.
        with tempfile.TemporaryDirectory() as d:
            prev, cur = f"{d}/prev", f"{d}/cur"
            write(prev, "ab.json", {"part": "ab", "status": "ok"})
            write(prev, "ab-classified.json", classified())
            write(cur, "ab.json", {"part": "ab", "status": "ok", "strict": "ok"})
            write(cur, "ab-classified.json", classified())
            strict_round(cur, new_ok=0, unsupported=50)
            rc, first = report(cur, prev)
            self.assertEqual(rc, 0, first)

    def test_strict_round_incomplete_is_shown(self):
        with tempfile.TemporaryDirectory() as d:
            write(f"{d}/part-ab", "ab.json", {"part": "ab", "status": "incomplete", "strict": "incomplete"})
            write(f"{d}/part-ab", "ab-classified.json", classified())
            rc, first = report(d)
            self.assertEqual(rc, 2)
            with open(os.path.join(d, "report.md")) as f:
                self.assertIn("The strict round did not run fully", f.read())

    def test_shipped_integrationtest_expected_is_well_formed(self):
        # Only tidb-rs bugs (with an issue) and nondeterministic answers, each with a reason.
        path = os.path.join(HERE, "integrationtest-expected.json")
        with open(path) as f:
            entries = json.load(f)
        for key, e in entries.items():
            if key.startswith("_"):
                continue
            self.assertRegex(key, r"^[\w/.-]+:\d+$")
            self.assertIn(e.get("class"), ("bug", "nondeterministic"), key)
            self.assertTrue(e.get("reason"), key)
            if e["class"] == "bug":
                self.assertTrue(e.get("issue"), key)
            if "category" in e:
                self.assertIn(e["category"], ("explain-only", "warning/error", "existing issue", "harness"), key)


class CensusTest(unittest.TestCase):
    """The coverage census gate (#260): it must go red when broken."""

    def green_ab(self, d):
        write(d, "ab.json", {"part": "ab", "status": "ok"})
        write(d, "ab-classified.json", classified())
        census_file(f"{d}/ab-imported-expr", "imported-fallback")

    def test_complete_census_is_green_and_published(self):
        with tempfile.TemporaryDirectory() as d:
            self.green_ab(d)
            census_file(f"{d}/ab-sysbench", "workload")
            census_file(f"{d}/ab-strict-sysbench", "workload-strict", new_stack=5, equal=4)
            rc, first = report(d)
            self.assertEqual(rc, 0, first)
            with open(f"{d}/report.md") as f:
                text = f.read()
            self.assertIn("## Coverage census", text)
            self.assertIn("| workload-strict | 1 | 8 | 5 | 4 | 2 | 0 | 1 |", text)
            with open(f"{d}/census.tsv") as f:
                rows = f.read().splitlines()
            self.assertEqual(len(rows), 4)
            self.assertTrue(rows[0].startswith("commit\tlayer\texpected"), rows[0])

    def test_incomplete_census_is_red(self):
        # A statement dropped: the four paths add up to fewer than the statements given.
        with tempfile.TemporaryDirectory() as d:
            self.green_ab(d)
            census_file(f"{d}/ab-sysbench", "workload", expected=5)
            census_file(f"{d}/ab-strict-sysbench", "workload-strict")
            rc, first = report(d)
            self.assertEqual(rc, 1, first)
            with open(f"{d}/report.md") as f:
                self.assertIn("INCOMPLETE CENSUS (4 of 5 statements)", f.read())

    def test_negative_control_passed_or_not_run_is_red(self):
        for control in ("PASSED (match)", "NOT RUN"):
            with tempfile.TemporaryDirectory() as d:
                self.green_ab(d)
                census_file(f"{d}/ab-sysbench", "workload", control=control)
                census_file(f"{d}/ab-strict-sysbench", "workload-strict")
                rc, first = report(d)
                self.assertEqual(rc, 1, (control, first))

    def test_missing_census_is_red(self):
        # The part ran but wrote no census for one of its layers: the gate did not run.
        with tempfile.TemporaryDirectory() as d:
            self.green_ab(d)
            census_file(f"{d}/ab-sysbench", "workload")
            rc, first = report(d)
            self.assertEqual(rc, 1, first)
        with tempfile.TemporaryDirectory() as d:
            self.green_ab(d)
            self.assertEqual(report(d, census=False)[0], 1)

    def test_unknown_layer_or_columns_are_red(self):
        with tempfile.TemporaryDirectory() as d:
            self.green_ab(d)
            census_file(f"{d}/ab-sysbench", "workload")
            census_file(f"{d}/ab-strict-sysbench", "workload-strict")
            census_file(f"{d}/ab-other", "workload-strikt")
            self.assertEqual(report(d)[0], 1)
        with tempfile.TemporaryDirectory() as d:
            self.green_ab(d)
            census_file(f"{d}/ab-sysbench", "workload")
            census_file(f"{d}/ab-strict-sysbench", "workload-strict",
                        header=CENSUS_HEADER.replace("skipped", "ignored"))
            self.assertEqual(report(d)[0], 1)

    def test_smaller_denominator_or_less_coverage_regresses(self):
        with tempfile.TemporaryDirectory() as prev, tempfile.TemporaryDirectory() as cur:
            for d in (prev, cur):
                self.green_ab(d)
            census_file(f"{prev}/ab-sysbench", "workload")
            census_file(f"{prev}/ab-strict-sysbench", "workload-strict", new_stack=5, equal=4)
            census_file(f"{cur}/ab-sysbench", "workload", skipped=0)
            census_file(f"{cur}/ab-strict-sysbench", "workload-strict", new_stack=5, equal=4)
            rc, first = report(cur, prev)
            self.assertEqual(rc, 2, first)
            self.assertTrue(first.startswith("**REGRESSED**"), first)
        with tempfile.TemporaryDirectory() as prev, tempfile.TemporaryDirectory() as cur:
            for d in (prev, cur):
                self.green_ab(d)
                census_file(f"{d}/ab-sysbench", "workload")
            census_file(f"{prev}/ab-strict-sysbench", "workload-strict", new_stack=5, equal=4)
            census_file(f"{cur}/ab-strict-sysbench", "workload-strict", new_stack=5, equal=3)
            self.assertEqual(report(cur, prev)[0], 2)


def imported_run(d, name, verdicts, mismatches=()):
    """A tidb-ab out-dir of the imported corpus: results.jsonl from (template, query, verdict)
    in both protocols, mismatches.jsonl from the mismatching ones (with a diff)."""
    os.makedirs(f"{d}/{name}", exist_ok=True)
    with open(f"{d}/{name}/results.jsonl", "w") as f, open(f"{d}/{name}/mismatches.jsonl", "w") as m:
        for template, query, verdict in verdicts:
            for protocol in ("text", "ps"):
                r = {"template": template, "protocol": protocol, "verdict": verdict, "query": query}
                f.write(json.dumps(r) + "\n")
                if verdict == "mismatch":
                    m.write(json.dumps({**r, "source": f"{name}.sql:7", "diff": ["rows differ"]}) + "\n")


class ImportedTest(unittest.TestCase):
    """The imported differential corpus in the ab part (#1006): a Go-vs-Go self-check that must
    agree, and a run against --new-stack=fallback judged against imported-expected.json."""

    ROWS = [("expr/abs", "SELECT abs(1)", "match"), ("expr/abs", "SELECT abs('x')", "both_error"),
            ("expr/hex", "SELECT hex(1)", "unsupported")]

    def run_report(self, d, expected=None, selfcheck=None, fallback=None):
        write(d, "ab.json", {"part": "ab", "status": "ok"})
        write(d, "ab-classified.json", classified())
        imported_run(d, "ab-imported-selfcheck-expr", selfcheck if selfcheck is not None
                     else [(t, q, "match" if v == "unsupported" else v) for t, q, v in self.ROWS])
        imported_run(d, "ab-imported-expr", fallback if fallback is not None else self.ROWS)
        exp = os.path.join(d, "imported-expected.json")
        with open(exp, "w") as f:
            json.dump({"workloads": {"expr": expected or {}}}, f)
        rc, first = report(d, extra=["--imported-expected", exp])
        with open(os.path.join(d, "report.md")) as f:
            return rc, first, f.read()

    def test_all_agree_is_green(self):
        with tempfile.TemporaryDirectory() as d:
            rc, first, text = self.run_report(d)
            self.assertEqual(rc, 0, first)
            self.assertIn("## Imported corpus (tools/ab/workloads/imported)", text)
            self.assertIn("| expr | 6 / 6 | 6 | 2 | 2 | 0 | 0 | 0 | 2 |", text)

    def test_new_mismatch_is_red_and_listed(self):
        with tempfile.TemporaryDirectory() as d:
            rows = self.ROWS + [("expr/abs", "SELECT abs(-1)", "mismatch")]
            rc, first, text = self.run_report(d, fallback=rows)
            self.assertEqual(rc, 1, first)
            self.assertIn("- `expr/abs` [text] `SELECT abs(-1)`: rows differ", text)
            self.assertIn("| expr | 6 / 6 | 8 | 2 | 2 | 0 | 2 | 0 | 2 |", text)

    def test_known_mismatch_is_green_and_fixed_ones_are_reported(self):
        with tempfile.TemporaryDirectory() as d:
            rows = self.ROWS + [("expr/abs", "SELECT abs(-1)", "mismatch")]
            expected = {"expr/abs: SELECT abs(-1)": {"reason": "r", "issue": "#1"},
                        "expr/abs: SELECT abs(1)": {"reason": "r", "issue": "#2"},
                        "expr/gone: SELECT 9": {"reason": "r", "issue": "#3"}}
            rc, first, text = self.run_report(d, expected=expected, fallback=rows)
            self.assertEqual(rc, 0, first)
            self.assertIn("| expr | 6 / 6 | 8 | 2 | 2 | 2 | 0 | 0 | 2 |", text)
            self.assertIn("Fixed, remove from imported-expected.json: `expr` `expr/abs: SELECT abs(1)`", text)
            self.assertIn("Not run any more, remove from imported-expected.json: `expr` `expr/gone: SELECT 9`",
                          text)

    def test_selfcheck_mismatch_is_red_even_when_listed(self):
        with tempfile.TemporaryDirectory() as d:
            selfcheck = [("expr/abs", "SELECT abs(1)", "mismatch")]
            expected = {"expr/abs: SELECT abs(1)": {"reason": "r", "issue": "#1"}}
            rc, first, text = self.run_report(d, expected=expected, selfcheck=selfcheck)
            self.assertEqual(rc, 1, first)
            self.assertIn("**Self-check mismatches**", text)
            self.assertIn("| expr | 0 / 2 |", text)

    def test_imported_mismatches_are_not_counted_as_plain_ab_mismatches(self):
        sys.path.insert(0, HERE)
        import report as report_mod
        with tempfile.TemporaryDirectory() as d:
            imported_run(d, "ab-imported-expr", [("expr/abs", "SELECT 1", "mismatch")])
            imported_run(d, "ab-imported-selfcheck-expr", [("expr/abs", "SELECT 1", "match")])
            self.assertEqual(report_mod.wrong_results(d), {})
            imported_run(d, "ab-sample", [("select", "SELECT 1", "mismatch")])
            self.assertEqual(report_mod.wrong_results(d), {"ab": "2 mismatches"})

    def test_missing_imported_census_is_red(self):
        with tempfile.TemporaryDirectory() as d:
            write(d, "ab.json", {"part": "ab", "status": "ok"})
            write(d, "ab-classified.json", classified())
            census_file(f"{d}/ab-sysbench", "workload")
            census_file(f"{d}/ab-strict-sysbench", "workload-strict")
            rc, first = report(d)
            self.assertEqual(rc, 1, first)
            with open(os.path.join(d, "report.md")) as f:
                self.assertIn("imported-fallback", f.read())

    def test_shipped_imported_expected_is_well_formed(self):
        with open(os.path.join(HERE, "imported-expected.json")) as f:
            doc = json.load(f)
        self.assertEqual(sorted(doc["workloads"]), ["expr", "query", "table"])
        for w, entries in doc["workloads"].items():
            for key, e in entries.items():
                self.assertRegex(key, r"^[\w/.-]+: \S", (w, key))
                self.assertTrue(e.get("reason"), (w, key))
                self.assertRegex(e.get("issue", ""), r"^#\d+$", (w, key))


class TiflashTest(unittest.TestCase):
    """The `tiflash` part: TPC-H with TiFlash replicas, the DEF.MPP fallback count (#851)."""

    QUERIES = "-- ab:setup\n-- ab:test\n\n-- Q1\nselect 1;\n\n-- Q2\nselect\n 2;\n"

    def census_tsv(self, d, layer, rows):
        os.makedirs(d, exist_ok=True)
        with open(f"{d}/census.tsv", "w") as f:
            f.write("layer\tunit\tline\tprotocol\tpath\treason\tverdict\tcovered\n")
            for line, proto, path, reason, verdict in rows:
                f.write(f"{layer}\tq\t{line}\t{proto}\t{path}\t{reason}\t{verdict}\t0\n")

    def queries_json(self, d, expected=None, q2_fallback=("fallback", "DEF.MPP", "match"), q2_binary=True,
                     explain=None, explain_self=None, write_expected=False):
        """tiflash_tpch.py report on two queries: Q1 on the new stack, Q2 stopping at DEF.MPP.
        Returns (tiflash-queries.json, stdout, exit status)."""
        q = f"{d}/queries.sql"
        with open(q, "w") as f:
            f.write(self.QUERIES)
        write(d, "eng.json", {"settings": {"tidb_allow_mpp": "1"},
                              "queries": {"Q1": {"engine": "tikv"}, "Q2": {"engine": "mpp"}}})
        rows = [(5, "text", "new_stack", "ok", "match"), (5, "binary", "new_stack", "ok", "match"),
                (8, "text") + q2_fallback]
        if q2_binary:
            rows.append((8, "binary", "error", "not routed (rejected before routing)", "unsupported"))
        self.census_tsv(f"{d}/fb", "tiflash-fallback", rows)
        self.census_tsv(f"{d}/st", "tiflash-strict",
                        [(5, "text", "new_stack", "ok", "match"),
                         (8, "text", "fallback", "DEF.MPP", "unsupported")])
        cmd = [sys.executable, os.path.join(HERE, "tiflash_tpch.py"), "report", "--queries", q,
               "--engines", f"{d}/eng.json", "--fallback", f"{d}/fb", "--strict", f"{d}/st",
               "--json", f"{d}/run/tiflash-queries.json"]
        if expected is not None:
            write(d, "expected.json", expected)
            cmd += ["--expected", f"{d}/expected.json"]
        # tiflash_tpch.py explain's JSON, {Qn: state} (None: not given; "absent": a path that
        # does not exist, the explain step did not run).
        for flag, states in (("--explain", explain), ("--explain-self", explain_self)):
            if states == "absent":
                cmd += [flag, f"{d}/absent-{flag[2:]}.json"]
            elif states is not None:
                write(d, f"{flag[2:]}.json", {"queries": {q: {"explain": v} for q, v in states.items()}})
                cmd += [flag, f"{d}/{flag[2:]}.json"]
        if write_expected:
            cmd += ["--write-expected", f"{d}/written.json"]
        out = subprocess.run(cmd, capture_output=True, text=True)
        self.assertIn(out.returncode, (0, 1), out.stderr)
        with open(f"{d}/run/tiflash-queries.json") as f:
            return json.load(f), out.stdout, out.returncode

    EXPECTED = {"not_new_stack": 2, "statements": {
        "Q1 text": {"outcome": "new stack", "equal": True}, "Q1 binary": {"outcome": "new stack", "equal": True},
        "Q2 text": {"outcome": "DEF.MPP", "equal": True},
        "Q2 binary": {"outcome": "pre-routing failure", "equal": None}}}

    def test_report_counts_statements_off_the_new_stack_by_blocker(self):
        with tempfile.TemporaryDirectory() as d:
            os.makedirs(f"{d}/run")
            res, table, rc = self.queries_json(d, self.EXPECTED)
            self.assertEqual(rc, 0, table)
            self.assertEqual(res["not_new_stack"], 2)
            self.assertEqual(res["by_blocker"], {"DEF.MPP": 1, "pre-routing failure": 1})
            self.assertEqual(res["mpp_fallbacks"], 1)
            self.assertEqual(res["queries"]["Q1"]["fallback"]["outcome"], "new stack")
            self.assertEqual(res["queries"]["Q2"]["fallback"]["outcome"], "DEF.MPP / pre-routing failure")
            self.assertTrue(res["queries"]["Q2"]["fallback"]["equal"])
            # strict: 1235 is not a comparison
            self.assertIsNone(res["queries"]["Q2"]["strict"]["equal"])
            self.assertIn("| Q2 | mpp | DEF.MPP / pre-routing failure | yes | DEF.MPP | no answer (1235) |", table)

    def test_ratchet_worse_and_improved(self):
        with tempfile.TemporaryDirectory() as d:
            os.makedirs(f"{d}/run")
            # Q1 text was on the new stack: now it is not, and the total rose.
            exp = json.loads(json.dumps(self.EXPECTED))
            exp["statements"]["Q2 text"]["outcome"] = "new stack"
            exp["not_new_stack"] = 1
            res, _, rc = self.queries_json(d, exp)
            self.assertEqual(rc, 1)
            self.assertIn("Q2 text: new stack -> DEF.MPP", res["gate"]["worse"])
            self.assertIn("2 statements off the new stack, 1 expected", res["gate"]["worse"])
            # The prototype-rejected Q2 text in the file now stops at DEF.MPP and the total
            # fell: improved, not RED.
            exp = json.loads(json.dumps(self.EXPECTED))
            exp["statements"]["Q2 text"]["outcome"] = "prototype-rejected"
            exp["not_new_stack"] = 3
            res, _, rc = self.queries_json(d, exp)
            self.assertEqual(rc, 0)
            self.assertEqual(res["gate"]["worse"], [])
            self.assertEqual(len(res["gate"]["improved"]), 2)
            # Rows that differ from Go's are worse whatever the outcome.
            res, _, rc = self.queries_json(d, self.EXPECTED, ("fallback", "DEF.MPP", "mismatch"))
            self.assertEqual(rc, 1)
            self.assertIn("Q2 text: rows differ from Go's", res["gate"]["worse"])
            # An approved ruling (`ruled`) is not equal and not RED.
            res, md, rc = self.queries_json(d, self.EXPECTED, ("new_stack", "ok", "ruled"))
            self.assertEqual(rc, 0)
            self.assertEqual(res["gate"]["worse"], [])
            self.assertEqual(res["queries"]["Q2"]["fallback"]["equal"], None)
            self.assertEqual(res["queries"]["Q2"]["fallback"]["ruled"], 1)
            self.assertIn("| ruled |", md)

    def gate_case(self, **kw):
        """(gate, exit status of tiflash_tpch.py, report.py's exit status) against EXPECTED."""
        with tempfile.TemporaryDirectory() as d:
            os.makedirs(f"{d}/run")
            res, _, rc = self.queries_json(d, self.EXPECTED, **kw)
            write(f"{d}/run", "tiflash.json", {"part": "tiflash", "status": "ok"})
            return res["gate"], rc, report(f"{d}/run", parts="tiflash")[0]

    def test_ratchet_statement_missing_from_the_run_is_worse(self):
        # Q2 binary has no census row: the total falls to 1, but that is not progress.
        g, rc, report_rc = self.gate_case(q2_binary=False)
        self.assertEqual((rc, report_rc), (1, 1), g)
        self.assertIn("Q2 binary: pre-routing failure -> missing (no longer measured)", g["worse"])
        self.assertFalse(any("lower the expected file" in i for i in g["improved"]), g)

    def test_ratchet_statement_now_skipped_is_worse(self):
        g, rc, report_rc = self.gate_case(q2_fallback=("skipped", "session diverged", "skipped"))
        self.assertEqual((rc, report_rc), (1, 1), g)
        self.assertIn("Q2 text: DEF.MPP -> skipped (no longer measured)", g["worse"])
        self.assertEqual(g["improved"], [])

    def test_ratchet_statement_now_an_error_is_worse(self):
        g, rc, report_rc = self.gate_case(q2_fallback=("error", "connection lost", "b_error"))
        self.assertEqual((rc, report_rc), (1, 1), g)
        self.assertIn("Q2 text: DEF.MPP -> error (connection lost) (no longer measured)", g["worse"])
        self.assertEqual(g["improved"], [])

    def test_ratchet_statement_now_on_the_new_stack_is_improved(self):
        g, rc, report_rc = self.gate_case(q2_fallback=("new_stack", "ok", "match"))
        self.assertEqual((rc, report_rc), (0, 0), g)
        self.assertEqual(g["worse"], [])
        self.assertEqual(g["improved"], ["Q2 text: DEF.MPP -> new stack",
                                         "1 statements off the new stack, 2 expected: lower the expected file"])

    def test_green_part_shows_the_count_and_lost_queries(self):
        with tempfile.TemporaryDirectory() as d:
            os.makedirs(f"{d}/run")
            self.queries_json(d, self.EXPECTED)
            write(f"{d}/run", "tiflash.json", {"part": "tiflash", "status": "ok", "not_new_stack": 2})
            # The tpch part ran Q1 and Q2 (lines 5 and 8) on the new stack without TiFlash.
            self.census_tsv(f"{d}/run/ab-tpch-fallback", "tpch-fallback",
                            [(5, "text", "new_stack", "ok", "match"), (8, "text", "new_stack", "ok", "match")])
            rc, first = report(f"{d}/run", parts="tiflash")
            self.assertEqual(rc, 0, first)
            text = read(f"{d}/run/report.md")
            self.assertIn("**Statements not on the new stack** (`--new-stack=fallback`, both protocols): **2**", text)
            self.assertIn("DEF.MPP 1, pre-routing failure 1", text)
            self.assertIn("Lost with TiFlash", text)
            self.assertIn("Q2 (DEF.MPP / pre-routing failure)", text)
            self.assertIn("| Q1 | tikv | new stack | yes |", text)

    def test_ratchet_worse_is_red_in_the_report(self):
        with tempfile.TemporaryDirectory() as d:
            os.makedirs(f"{d}/run")
            exp = json.loads(json.dumps(self.EXPECTED))
            exp["not_new_stack"] = 1
            self.queries_json(d, exp)
            # Even when the part's own status says ok.
            write(f"{d}/run", "tiflash.json", {"part": "tiflash", "status": "ok"})
            rc, first = report(f"{d}/run", parts="tiflash")
            self.assertEqual(rc, 1, first)
            self.assertIn("worse than expected", read(f"{d}/run/report.md"))

    def test_mismatch_and_missing_census_are_red(self):
        with tempfile.TemporaryDirectory() as d:
            write(d, "tiflash.json", {"part": "tiflash", "status": "ok"})
            os.makedirs(f"{d}/ab-tiflash-fallback")
            with open(f"{d}/ab-tiflash-fallback/results.jsonl", "w") as f:
                f.write(json.dumps({"template": "q", "verdict": "mismatch"}) + "\n")
            self.assertEqual(report(d, parts="tiflash")[0], 1)
        with tempfile.TemporaryDirectory() as d:
            write(d, "tiflash.json", {"part": "tiflash", "status": "ok"})
            census_file(f"{d}/ab-tiflash-fallback", "tiflash-fallback")
            rc, _ = report(d, parts="tiflash")
            self.assertEqual(rc, 1)
            self.assertIn("tiflash-strict", read(f"{d}/report.md"))

    def test_shipped_expected_file_is_well_formed(self):
        with open(os.path.join(HERE, "tiflash-expected.json")) as f:
            exp = json.load(f)
        st = exp["statements"]
        self.assertEqual(exp["not_new_stack"], sum(1 for v in st.values() if v["outcome"] != "new stack"))
        self.assertTrue(all(k.split()[0].startswith("Q") and k.split()[1] in ("text", "ps") for k in st))


class PlanMatchTest(unittest.TestCase):
    """The plan-digest match rate (#854, tools/weekly/plan_match.py) and its ratchet."""

    @staticmethod
    def pm():
        sys.path.insert(0, HERE)
        import plan_match
        return plan_match

    def rows(self, pairs):
        return {(d, p): (n, f"select {d}") for d, p, n in pairs}

    def test_compare_classifies_plan_digest_sets(self):
        pm = self.pm()
        go = self.rows([("a", "p1", 2), ("b", "p1", 1), ("b", "p2", 1), ("c", "p1", 1), ("d", "p1", 1)])
        rs = self.rows([("a", "p1", 2), ("b", "p1", 1), ("c", "p9", 1), ("e", "p1", 1)])
        res = pm.compare(go, rs)
        st = {d: v["status"] for d, v in res["digests"].items()}
        self.assertEqual(st, {"a": "match", "b": "partial", "c": "mismatch", "d": "missing"})
        self.assertEqual(res["counts"], {"match": 1, "partial": 1, "mismatch": 1, "missing": 1})
        self.assertEqual(res["go_digests"], 4)
        self.assertEqual(res["match_rate"], 0.25)
        self.assertEqual(res["digests"]["b"]["go"], ["p1", "p2"])
        self.assertEqual(list(res["rs_only"]), ["e"])
        # A superset of Go's plans is a mismatch, not a match.
        res = pm.compare(self.rows([("a", "p1", 1)]), self.rows([("a", "p1", 1), ("a", "p2", 1)]))
        self.assertEqual(res["digests"]["a"]["status"], "mismatch")

    def test_delta_keeps_what_ran_after_the_snapshot(self):
        pm = self.pm()
        now = self.rows([("a", "p1", 5), ("b", "p1", 2), ("c", "p1", 1)])
        got = pm.delta(now, {"a p1": 5, "b p1": 1})
        self.assertEqual(sorted(got), [("b", "p1"), ("c", "p1")])
        self.assertEqual(got[("b", "p1")][0], 1)
        self.assertEqual(pm.delta(now, None), now)

    def test_gate_is_a_ratchet(self):
        pm = self.pm()
        cur = {"a": {"text": "a", "go": ["p"], "rs": ["p"], "status": "match"},
               "b": {"text": "b", "go": ["p"], "rs": [], "status": "missing"},
               "c": {"text": "c", "go": ["p"], "rs": ["q"], "status": "mismatch"},
               "d": {"text": "d", "go": ["p", "q"], "rs": ["p"], "status": "partial"},
               "e": {"text": "e", "go": ["p"], "rs": [], "status": "missing"},
               "f": {"text": "f", "go": ["p", "q"], "rs": ["q"], "status": "partial"},
               "g": {"text": "g", "go": ["p"], "rs": ["p", "q"], "status": "mismatch"}}
        exp = {"a": {"status": "mismatch"}, "b": {"status": "missing"}, "c": {"status": "missing"},
               "d": {"status": "missing"}, "gone": {"status": "missing", "text": "gone"},
               "f": {"status": "mismatch"}, "g": {"status": "partial"}}
        g = pm.gate(cur, exp)
        self.assertEqual(g["known"], 1)
        # The wrong plan is gone (mismatch -> partial): an improvement like missing -> partial.
        self.assertEqual(g["improved"], ["a (a): mismatch -> match", "d (d): missing -> partial",
                                         "f (f): mismatch -> partial"])
        worse = "\n".join(g["worse"])
        self.assertIn("c (c): missing -> mismatch", worse)      # a new wrong plan
        self.assertIn("e (e): new missing", worse)               # newly off the new stack
        self.assertIn("gone (gone): listed as missing, not run on Go", worse)
        self.assertIn("g (g): partial -> mismatch", worse)       # a wrong plan appeared
        self.assertEqual(len(g["worse"]), 4)
        # partial -> missing is worse
        g = pm.gate({"d": dict(cur["b"], text="d")}, {"d": {"status": "partial"}})
        self.assertEqual(len(g["worse"]), 1)

    def test_expected_file_lists_what_does_not_match(self):
        pm = self.pm()
        runs = [{"workload": "tpch", "digests": {
            "a": {"text": "a", "go": ["p"], "rs": ["p"], "status": "match"},
            "b": {"text": "b", "go": ["p"], "rs": [], "status": "missing"}}},
            {"workload": "tpcc", "error": "cannot read"}]
        doc = pm.expected_of(runs, {"workloads": {"tpcc": {"x": {"status": "missing", "text": "x"}},
                                                  "tpch": {"old": {"status": "missing"}}}})
        self.assertEqual(doc["workloads"], {"tpcc": {"x": {"status": "missing", "text": "x"}},
                                            "tpch": {"b": {"status": "missing", "text": "b"}}})

    def test_report_shows_the_rate_and_writes_plan_match_json(self):
        with tempfile.TemporaryDirectory() as d:
            write(d, "tpch.json", {"part": "tpch", "status": "ok", "modes": {"off": "ok", "fallback": "ok"}})
            plan_match_file(d, "tpch", "tpch", {
                "a": {"text": "select a", "go": ["p1"], "rs": ["p1"], "status": "match"},
                "b": {"text": "select b", "go": ["p1"], "rs": ["p2"], "status": "mismatch"}},
                gate={"worse": [], "improved": [], "known": 1})
            rc, first = report(d, parts="tpch")
            text = read(f"{d}/report.md")
            self.assertIn("| tpch | tpch | 2 | 1 | 0 | 1 | 0 | 50.0% | — |", text)
            self.assertIn("| tpch | `b` | `` select b `` | `p1` | `p2` |", text)
            with open(f"{d}/plan-match.json") as f:
                self.assertEqual(json.load(f)["tpch"]["match_rate"], 0.5)

    def test_worse_than_expected_is_red(self):
        with tempfile.TemporaryDirectory() as d:
            write(d, "tpch.json", {"part": "tpch", "status": "ok", "modes": {"off": "ok", "fallback": "ok"}})
            plan_match_file(d, "tpch", "tpch", gate={"worse": ["b (select b): new mismatch"], "improved": []})
            rc, first = report(d, parts="tpch")
            self.assertEqual(rc, 1, first)
            self.assertIn("worse than expected", read(f"{d}/report.md"))

    def test_part_without_its_comparison_is_incomplete(self):
        with tempfile.TemporaryDirectory() as d:
            write(d, "tpch.json", {"part": "tpch", "status": "ok", "modes": {"off": "ok", "fallback": "ok"}})
            rc, first = report(d, parts="tpch", plans=False)
            self.assertEqual(rc, 2, first)
            self.assertIn("INCOMPLETE", first)
        with tempfile.TemporaryDirectory() as d:
            write(d, "tpch.json", {"part": "tpch", "status": "ok", "modes": {"off": "ok", "fallback": "ok"}})
            plan_match_file(d, "tpch", "tpch", {}, error="cannot read statements_summary: 1235")
            rc, first = report(d, parts="tpch")
            self.assertEqual(rc, 2, first)

    def test_shipped_expected_file_is_well_formed(self):
        with open(os.path.join(HERE, "plan-digest-expected.json")) as f:
            exp = json.load(f)
        for w, ds in exp["workloads"].items():
            for dg, v in ds.items():
                self.assertRegex(dg, r"^[0-9a-f]{64}$", w)
                self.assertIn(v["status"], ("partial", "mismatch", "missing"), dg)
                self.assertIsInstance(v["text"], str)


class PlanStabilityTest(unittest.TestCase):
    """Plan stability baseline (#856, ROADMAP §7.2 layer 3, plan-stability-baseline.json)."""

    @staticmethod
    def pm():
        sys.path.insert(0, HERE)
        import plan_match
        return plan_match

    def test_compare_baseline_classifies_exact_subset_changed_empty_added_missing(self):
        pm = self.pm()
        baseline_wl = {
            "d_exact": {"plans": ["p1", "p2"], "text": "select exact"},
            "d_sub": {"plans": ["p1", "p2"], "text": "select subset"},
            "d_new": {"plans": ["p1"], "text": "select new plan"},
            "d_empty": {"plans": ["p1"], "text": "select empty rs"},
            "d_miss": {"plans": ["p3"], "text": "select miss"},
        }
        cur_digests = {
            "d_exact": {"text": "select exact", "go": ["p1", "p2"], "rs": ["p2", "p1"], "status": "match"},
            "d_sub": {"text": "select subset", "go": ["p1"], "rs": ["p1"], "status": "match"},
            "d_new": {"text": "select new plan", "go": ["p1", "p4"], "rs": ["p1", "p4"], "status": "match"},
            "d_empty": {"text": "select empty rs", "go": ["p1"], "rs": [], "status": "missing"},
            "d_add": {"text": "select add", "go": ["p5"], "rs": ["p5"], "status": "match"},
            "d_go_only": {"text": "select go_only", "go": ["pg"], "rs": [], "status": "missing"},
        }
        res = pm.compare_baseline(cur_digests, baseline_wl)
        self.assertEqual(res["baseline_digests"], 5)
        self.assertEqual(res["unchanged"], 1)
        self.assertEqual(res["subset_count"], 1)
        self.assertEqual([x["sql_digest"] for x in res["subset"]], ["d_sub"])
        self.assertEqual(res["subset"][0]["missing_plans"], ["p2"])
        # Drift counts only d_new, d_empty, d_add, d_miss — NOT d_sub or d_go_only.
        self.assertEqual(res["changed_count"], 4)
        self.assertEqual([x["sql_digest"] for x in res["changed"]], ["d_empty", "d_new"])
        self.assertEqual(res["changed"][0]["current"], [])
        self.assertEqual(res["changed"][1]["added_plans"], ["p4"])
        self.assertEqual([x["sql_digest"] for x in res["added"]], ["d_add"])
        self.assertEqual([x["sql_digest"] for x in res["missing"]], ["d_miss"])

    def test_compare_baseline_excluded_allowed_plans_passes_inside_and_fails_outside(self):
        pm = self.pm()
        excluded_wl = {
            "d_ok": {"reason": "two known plans", "text": "select ok", "allowed_plans": ["p1", "p2"]},
            "d_bad": {"reason": "two known plans", "text": "select bad", "allowed_plans": ["p1", "p2"]},
            "d_empty": {"reason": "two known plans", "text": "select empty", "allowed_plans": ["p1", "p2"]},
        }
        cur_digests = {
            "d_ok": {"text": "select ok", "go": ["p1"], "rs": ["p1"], "status": "match"},
            "d_bad": {"text": "select bad", "go": ["p3"], "rs": ["p3"], "status": "match"},
            "d_empty": {"text": "select empty", "go": ["p1"], "rs": [], "status": "missing"},
        }
        res = pm.compare_baseline(cur_digests, {}, excluded_wl)
        self.assertEqual(res["excluded"], 3)
        self.assertEqual(res["excluded_passed"], 1)
        self.assertEqual(res["changed_count"], 2)
        self.assertEqual([x["sql_digest"] for x in res["changed"]], ["d_bad", "d_empty"])
        self.assertEqual(res["changed"][0]["added_plans"], ["p3"])
        self.assertEqual(res["changed"][1]["current"], [])

    def test_baseline_of_keeps_only_benchmark_workloads_and_defaults_to_merge(self):
        pm = self.pm()
        runs = [
            {"workload": "tpch", "digests": {
                "d1": {"text": "q1 new text", "go": ["p2"], "rs": ["p2"], "status": "match"},
                "d_go_only": {"text": "q_go", "go": ["pg"], "rs": [], "status": "missing"},
                "d_excl": {"text": "qx", "go": ["px"], "rs": ["px"], "status": "match"},
            }},
            {"workload": "constants", "digests": {
                "dc": {"text": "select 1", "go": ["pc"], "rs": ["pc"], "status": "match"},
            }},
            {"workload": "tpcc", "error": "cannot read"},
        ]
        old = {
            "workloads": {
                "tpch": {"d1": {"plans": ["p1"], "text": "q1 original"}},
                "tpcc": {"dt": {"plans": ["pt"], "text": "tpcc q"}},
                "constants": {"dc": {"plans": ["pc"], "text": "old"}},
            },
            "excluded": {
                "tpch": {"d_excl": {"reason": "unstable", "text": "qx", "allowed_plans": ["px"]}},
            },
        }
        # Default (merge=True): unions plans and preserves existing text.
        merged = pm.baseline_of(runs, old)
        self.assertEqual(sorted(merged["workloads"]), ["tpcc", "tpch"])
        self.assertEqual(merged["workloads"]["tpch"], {"d1": {"plans": ["p1", "p2"], "text": "q1 original"}})
        self.assertEqual(merged["workloads"]["tpcc"], {"dt": {"plans": ["pt"], "text": "tpcc q"}})
        self.assertEqual(merged["excluded"], old["excluded"])

        # Explicit replace (merge=False): rebuilds touched workloads from scratch.
        replaced = pm.baseline_of(runs, old, merge=False)
        self.assertEqual(replaced["workloads"]["tpch"], {"d1": {"plans": ["p2"], "text": "q1 new text"}})

    def test_report_subset_is_green_not_regressed_and_writes_plan_stability_json(self):
        with tempfile.TemporaryDirectory() as d:
            write(d, "tpch.json", {"part": "tpch", "status": "ok", "modes": {"off": "ok", "fallback": "ok"}})
            plan_match_file(d, "tpch", "tpch", {
                "d1": {"text": "select a", "go": ["p1"], "rs": ["p1"], "status": "match"},
                "d2": {"text": "select b", "go": ["p2"], "rs": ["p2"], "status": "match"},
            }, gate={"worse": [], "improved": [], "known": 0})
            base = {
                "workloads": {
                    "tpch": {
                        "d1": {"plans": ["p1"], "text": "select a"},
                        "d2": {"plans": ["p2", "p3"], "text": "select b"},
                    }
                },
                "excluded": {},
            }
            rc, first = report(d, parts="tpch", plan_baseline=base)
            self.assertEqual(rc, 0, first)
            self.assertIn("GREEN", first)
            text = read(f"{d}/report.md")
            self.assertIn("## Plan stability: new stack against repository baseline", text)
            self.assertIn("| tpch | tpch | 2 | 1 | 1 | 0 | 0 | 0 | 0 |", text)
            with open(f"{d}/plan-stability.json") as f:
                ps = json.load(f)
            self.assertEqual(ps["tpch"]["changed_count"], 0)
            self.assertEqual(ps["tpch"]["unchanged"], 1)
            self.assertEqual(ps["tpch"]["subset_count"], 1)

    def test_report_new_plan_and_empty_plan_are_regressed(self):
        with tempfile.TemporaryDirectory() as d:
            write(d, "tpch.json", {"part": "tpch", "status": "ok", "modes": {"off": "ok", "fallback": "ok"}})
            plan_match_file(d, "tpch", "tpch", {
                "d1": {"text": "select a", "go": ["p2"], "rs": ["p2"], "status": "match"},
                "d2": {"text": "select b", "go": ["p3"], "rs": [], "status": "missing"},
            }, gate={"worse": [], "improved": [], "known": 0})
            base = {
                "workloads": {
                    "tpch": {
                        "d1": {"plans": ["p1"], "text": "select a"},
                        "d2": {"plans": ["p3"], "text": "select b"},
                    }
                },
                "excluded": {},
            }
            rc, first = report(d, parts="tpch", plan_baseline=base)
            # Plan drift is REGRESSED (yellow, rc=2), not RED (rc=1).
            self.assertEqual(rc, 2, first)
            self.assertIn("REGRESSED", first)
            text = read(f"{d}/report.md")
            self.assertIn("plan stability (tpch): 2 changed against tools/weekly/plan-stability-baseline.json", text)
            self.assertIn("| tpch | changed | `d1` | `` select a `` | `p1` | `p2` |", text)
            self.assertIn("| tpch | changed | `d2` | `` select b `` | `p3` | — |", text)
            with open(f"{d}/plan-stability.json") as f:
                ps = json.load(f)
            self.assertEqual(ps["tpch"]["changed_count"], 2)

    def test_stability_and_baseline_cli_round_trip(self):
        with tempfile.TemporaryDirectory() as d:
            plan_match_file(d, "sysbench", "ab", {
                "s1": {"text": "select 1", "go": ["p1", "p2"], "rs": ["p1", "p2"], "status": "match"},
            })
            base_path = os.path.join(d, "base.json")
            out_json = os.path.join(d, "stability.json")
            pm_script = os.path.join(HERE, "plan_match.py")
            # Generate baseline -> exact passes (rc 0).
            r = subprocess.run([sys.executable, pm_script, "baseline", "--in", d, "--out", base_path],
                               capture_output=True, text=True)
            self.assertEqual(r.returncode, 0, r.stderr)
            r = subprocess.run([sys.executable, pm_script, "stability", "--in", d,
                                "--baseline", base_path, "--json", out_json],
                               capture_output=True, text=True)
            self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
            # Subset of baseline plans -> passes (rc 0, informational subset).
            plan_match_file(d, "sysbench", "ab", {
                "s1": {"text": "select 1", "go": ["p1"], "rs": ["p1"], "status": "match"},
            })
            r = subprocess.run([sys.executable, pm_script, "stability", "--in", d,
                                "--baseline", base_path, "--json", out_json],
                               capture_output=True, text=True)
            self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
            self.assertIn("subset  s1", r.stdout)
            # Default baseline refresh on a subset run merges and keeps p2.
            r = subprocess.run([sys.executable, pm_script, "baseline", "--in", d,
                                "--baseline", base_path, "--out", base_path],
                               capture_output=True, text=True)
            self.assertEqual(r.returncode, 0, r.stderr)
            with open(base_path) as f:
                self.assertEqual(json.load(f)["workloads"]["sysbench"]["s1"]["plans"], ["p1", "p2"])
            # Explicit --replace drops unseen alternate p2.
            r = subprocess.run([sys.executable, pm_script, "baseline", "--in", d, "--replace",
                                "--baseline", base_path, "--out", base_path],
                               capture_output=True, text=True)
            self.assertEqual(r.returncode, 0, r.stderr)
            with open(base_path) as f:
                self.assertEqual(json.load(f)["workloads"]["sysbench"]["s1"]["plans"], ["p1"])
            # New plan outside baseline -> fails (rc 1).
            plan_match_file(d, "sysbench", "ab", {
                "s1": {"text": "select 1", "go": ["p3"], "rs": ["p3"], "status": "match"},
            })
            r = subprocess.run([sys.executable, pm_script, "stability", "--in", d,
                                "--baseline", base_path, "--json", out_json],
                               capture_output=True, text=True)
            self.assertEqual(r.returncode, 1, r.stdout + r.stderr)
            self.assertIn("changed s1", r.stdout)
            # Empty rs plans -> fails (rc 1).
            plan_match_file(d, "sysbench", "ab", {
                "s1": {"text": "select 1", "go": ["p1"], "rs": [], "status": "missing"},
            })
            r = subprocess.run([sys.executable, pm_script, "stability", "--in", d,
                                "--baseline", base_path, "--json", out_json],
                               capture_output=True, text=True)
            self.assertEqual(r.returncode, 1, r.stdout + r.stderr)
            self.assertIn("changed s1", r.stdout)

    def test_shipped_plan_stability_baseline_is_well_formed(self):
        pm = self.pm()
        with open(os.path.join(HERE, "plan-stability-baseline.json")) as f:
            doc = json.load(f)
        workloads = doc.get("workloads")
        excluded = doc.get("excluded")
        self.assertIsInstance(workloads, dict)
        self.assertIsInstance(excluded, dict)
        self.assertEqual(sorted(workloads), sorted(pm.BASELINE_WORKLOADS))
        self.assertEqual(excluded, {})
        for wl, entries in workloads.items():
            self.assertIsInstance(entries, dict, wl)
            self.assertGreater(len(entries), 0, f"{wl} baseline must not be empty")
            for d, v in entries.items():
                self.assertRegex(d, r"^[0-9a-f]{64}$", (wl, d))
                plans = v.get("plans")
                self.assertIsInstance(plans, list, (wl, d))
                self.assertGreater(len(plans), 0, (wl, d))
                self.assertEqual(plans, sorted(set(plans)), (wl, d))
                for p in plans:
                    self.assertRegex(p, r"^[0-9a-f]{64}$", (wl, d, p))
                self.assertIsInstance(v.get("text"), str, (wl, d))


class SlowLogMatchTest(unittest.TestCase):
    """Slow log & statements summary comparison (#887, tools/weekly/slowlog_match.py) and gate."""

    @staticmethod
    def sm():
        sys.path.insert(0, HERE)
        import slowlog_match
        return slowlog_match

    SAMPLE_GO_LOG = (
        "# Time: 2026-12-07T16:00:01.123456Z\n"
        "# Txn_start_ts: 454000000000000001\n"
        "# User@Host: root[root] @ localhost [127.0.0.1]\n"
        "# Conn_ID: 42\n"
        "# Query_time: 0.012345\n"
        "# Parse_time: 0.000111\n"
        "# Compile_time: 0.000222\n"
        "# Rewrite_time: 0.00005 Preproc_subqueries: 0 Preproc_subqueries_time: 0\n"
        "# Optimize_time: 0.0001\n"
        "# Wait_TS: 0.00001\n"
        "# Cop_time: 0.002 Process_time: 0.001 Wait_time: 0.0005 Request_count: 2 Total_keys: 20 Process_keys: 10 Rocksdb_block_cache_hit_count: 5\n"
        "# DB: tpch\n"
        "# Index_names: [orders:PRIMARY]\n"
        "# Is_internal: false\n"
        "# Digest: " + "a" * 64 + "\n"
        "# Stats: orders:454000000000000000\n"
        "# Num_cop_tasks: 2\n"
        "# Cop_proc_avg: 0.0005 Cop_proc_p90: 0.0006 Cop_proc_max: 0.0007 Cop_proc_addr: 127.0.0.1:20160\n"
        "# Cop_wait_avg: 0.0002 Cop_wait_p90: 0.0003 Cop_wait_max: 0.0004 Cop_wait_addr: 127.0.0.1:20160\n"
        "# Cop_backoff_tikvRPC_total_times: 1 Cop_backoff_tikvRPC_total_time: 0.001\n"
        "# Mem_max: 1024\n"
        "# Prepared: false\n"
        "# Plan_from_cache: false\n"
        "# Plan_from_binding: false\n"
        "# Has_more_results: false\n"
        "# KV_total: 0.001\n"
        "# PD_total: 0.0001\n"
        "# Backoff_total: 0\n"
        "# Write_sql_response_total: 0.00002\n"
        "# Result_rows: 10\n"
        "# Warnings: [{\"Level\":\"Note\",\"Message\":\"test: colon space\"}]\n"
        "# Succ: true\n"
        "# IsExplicitTxn: false\n"
        "# IsSyncStatsFailed: false\n"
        "# Plan: tidb_decode_plan('PLAN_A')\n"
        "# Plan_digest: " + "b" * 64 + "\n"
        "# Binary_plan: tidb_decode_binary_plan('BIN_A')\n"
        "# Resource_group: default\n"
        "# Request_unit_read: 1.5\n"
        "# Storage_from_kv: true\n"
        "# Storage_from_mpp: false\n"
        "# Session_connect_attrs: {\"_client_name\":\"pymysql\",\"_os\":\"Linux\"}\n"
        "use tpch;\n"
        "select * from orders where o_orderkey = 1;\n"
    )

    SAMPLE_RS_LOG = (
        "# Time: 2026-12-07T16:00:02.654321Z\n"
        "# Txn_start_ts: 454000000000000999\n"
        "# User@Host: root[root] @ localhost [127.0.0.1]\n"
        "# Conn_ID: 99\n"
        "# Query_time: 0.099999\n"
        "# Compile_time: 0.000999\n"
        "# Rewrite_time: 0.00099 Preproc_subqueries: 0 Preproc_subqueries_time: 0\n"
        "# Optimize_time: 0.0009\n"
        "# Wait_TS: 0.00009\n"
        "# Cop_time: 0.009 Process_time: 0.009 Wait_time: 0.009 Request_count: 2 Total_keys: 20 Process_keys: 10 Rocksdb_block_cache_hit_count: 99\n"
        "# DB: tpch\n"
        "# Index_names: [orders:PRIMARY]\n"
        "# Is_internal: false\n"
        "# Digest: " + "a" * 64 + "\n"
        "# Stats: orders:454000000000000000\n"
        "# Num_cop_tasks: 2\n"
        "# Cop_proc_avg: 0.009 Cop_proc_p90: 0.009 Cop_proc_max: 0.009 Cop_proc_addr: 127.0.0.1:20160\n"
        "# Cop_wait_avg: 0.009 Cop_wait_p90: 0.009 Cop_wait_max: 0.009 Cop_wait_addr: 127.0.0.1:20160\n"
        "# Prepared: false\n"
        "# Plan_from_cache: false\n"
        "# Plan_from_binding: false\n"
        "# Has_more_results: false\n"
        "# Write_sql_response_total: 0.0009\n"
        "# Result_rows: 10\n"
        "# Warnings: [{\"Level\":\"Note\",\"Message\":\"test: colon space\"}]\n"
        "# Blocked_fields: Parse_time,Mem_max,Disk_max,KV_total,PD_total,Backoff_total,Request_unit_read,use\n"
        "# Succ: true\n"
        "# IsExplicitTxn: false\n"
        "# IsSyncStatsFailed: false\n"
        "# Plan: tidb_decode_plan('PLAN_B')\n"
        "# Plan_digest: " + "b" * 64 + "\n"
        "# Binary_plan: tidb_decode_binary_plan('BIN_B')\n"
        "# Resource_group: default\n"
        "# Storage_from_kv: true\n"
        "# Storage_from_mpp: false\n"
        "# Session_connect_attrs: {\"_client_name\":\"pymysql\",\"_os\":\"Linux\"}\n"
        "select * from orders where o_orderkey = 1;\n"
    )

    class FakeDecoder:
        def __init__(self, plans=None, bins=None):
            self.plans = plans or {}
            self.bins = bins or {}

        def decode_plan(self, payload):
            return self.plans.get(payload, (False, f"unknown plan {payload}"))

        def decode_binary_plan(self, payload):
            return self.bins.get(payload, (False, f"unknown bin {payload}"))

    def test_parse_slow_log_splits_single_and_multi_field_lines(self):
        sm = self.sm()
        recs = sm.parse_slow_log(self.SAMPLE_GO_LOG)
        self.assertEqual(len(recs), 1)
        f = recs[0]["fields"]
        self.assertEqual(f["User@Host"], "root[root] @ localhost [127.0.0.1]")
        self.assertEqual(f["Request_count"], "2")
        self.assertEqual(f["Total_keys"], "20")
        self.assertEqual(f["Process_keys"], "10")
        self.assertEqual(f["Rocksdb_block_cache_hit_count"], "5")
        self.assertEqual(f["Cop_proc_addr"], "127.0.0.1:20160")
        self.assertEqual(f["Cop_backoff_tikvRPC_total_times"], "1")
        self.assertEqual(f["Preproc_subqueries"], "0")
        self.assertEqual(f["Warnings"], '[{"Level":"Note","Message":"test: colon space"}]')
        self.assertEqual(f["Session_connect_attrs"], '{"_client_name":"pymysql","_os":"Linux"}')
        self.assertEqual(f["use"], "use tpch;")
        self.assertEqual(f["Query"], "select * from orders where o_orderkey = 1;")
        self.assertEqual(recs[0]["blocked"], set())

        rs_recs = sm.parse_slow_log(self.SAMPLE_RS_LOG)
        self.assertEqual(len(rs_recs), 1)
        self.assertIn("Parse_time", rs_recs[0]["blocked"])
        self.assertIn("use", rs_recs[0]["blocked"])
        self.assertNotIn("Blocked_fields", rs_recs[0]["fields"])
        self.assertNotIn("use", rs_recs[0]["fields"])
        self.assertEqual(rs_recs[0]["fields"]["Query"], "select * from orders where o_orderkey = 1;")

    def test_pairing_by_digest_sql_prepared_kth_to_kth(self):
        sm = self.sm()
        def rec(d, q, prep, rows):
            return {"fields": {"Digest": d, "Query": q, "Prepared": prep, "Is_internal": "false",
                               "DB": "tpch", "Result_rows": str(rows)}, "blocked": set()}
        go = [rec("d1", "select 1;", "false", 1),
              rec("d1", "select 1;", "false", 2),
              rec("d1", "select 1;", "true", 10),
              rec("d2", "select 2;", "false", 1)]
        rs = [rec("d1", "select 1;", "false", 1),
              rec("d1", "select 1;", "true", 10),
              rec("d1", "select 1;", "true", 11)]
        paired, missing, rs_only = sm.pair_slow_records(go, rs)
        self.assertEqual(len(paired), 2)
        self.assertEqual(paired[0][0]["fields"]["Result_rows"], "1")
        self.assertEqual(paired[0][1]["fields"]["Result_rows"], "1")
        self.assertEqual(paired[1][0]["fields"]["Prepared"], "true")
        self.assertEqual(len(missing), 2)   # 2nd ("d1", "select 1;", "false") and ("d2", ...)
        self.assertEqual(len(rs_only), 1)   # 2nd ("d1", "select 1;", "true")

    def test_not_compared_blocked_and_plan_decoding_with_tolerance(self):
        sm = self.sm()
        plan_go = (
            "\tid             \ttask     \testRows  \toperator info\tactRows\texecution info\tmemory\tdisk\n"
            "\tTableReader_5  \troot     \t100000.00\tdata:TableFullScan_4\t10\ttime:1ms\t1 KB\tN/A\n"
            "\t└─TableFullScan_4\tcop[tikv]\t100000.00\ttable:orders\t10\ttikv_task:{time:1ms}\tN/A\tN/A"
        )
        # Runtime columns differ and estRows differs by 5e-5 (< 1e-4): must match.
        plan_rs = (
            "\tid             \ttask     \testRows  \toperator info\tactRows\texecution info\tmemory\tdisk\n"
            "\tTableReader_5  \troot     \t100005.00\tdata:TableFullScan_4\t10\ttime:99ms\tN/A\tN/A\n"
            "\t└─TableFullScan_4\tcop[tikv]\t100000.00\ttable:orders\t10\ttikv_task:{time:99ms}\tN/A\tN/A"
        )
        bin_go = (
            "\n"
            "| id               | estRows   | estCost | actRows | task      | access object | execution info | operator info       | memory | disk |\n"
            "| TableReader_5    | 100000.00 | 12.34   | 10      | root      |               | time:1ms       | data:a | b          | 1 KB   | N/A  |\n"
            "| └─TableFullScan_4| 100000.00 | 10.00   | 10      | cop[tikv] | table:orders  | tikv:1ms       | keep order:false    | N/A    | N/A  |\n"
        )
        bin_rs = (
            "\n"
            "| id               | estRows   | estCost | actRows | task      | access object | execution info | operator info       | memory | disk |\n"
            "| TableReader_5    | 100005.00 | 12.3405 | 99      | root      |               | time:88ms      | data:a | b          | N/A    | N/A  |\n"
            "| └─TableFullScan_4| 100000.00 | 10.00   | 10      | cop[tikv] | table:orders  | tikv:88ms      | keep order:false    | N/A    | N/A  |\n"
        )
        dec = self.FakeDecoder(
            plans={"PLAN_A": (True, plan_go), "PLAN_B": (True, plan_rs)},
            bins={"BIN_A": (True, bin_go), "BIN_B": (True, bin_rs)},
        )
        go_recs = sm.filter_slow_records(sm.parse_slow_log(self.SAMPLE_GO_LOG), db="tpch")
        rs_recs = sm.filter_slow_records(sm.parse_slow_log(self.SAMPLE_RS_LOG), db="tpch")
        res = sm.compare_slow_logs(go_recs, rs_recs, dec)
        self.assertEqual(res["paired"], 1)
        self.assertEqual(res["field_counts"]["mismatch"], 0, res["mismatches"])
        self.assertEqual(res["field_counts"]["blocked"], 8)
        self.assertGreater(res["field_counts"]["match"], 15)
        # Volatile / Go-vs-Go unstable fields not in Blocked_fields must not appear in by_field.
        for volatile in ("Time", "Txn_start_ts", "Conn_ID", "Query_time", "Compile_time",
                         "Cop_time", "Rocksdb_block_cache_hit_count", "Cop_proc_avg",
                         "Cop_backoff_tikvRPC_total_times", "Write_sql_response_total",
                         "Request_count", "Num_cop_tasks", "Total_keys", "Process_keys", "Stats"):
            self.assertNotIn(volatile, res["by_field"])
        # Exceeding 1e-4 on estRows or estCost must mismatch; differing actRows is dropped.
        plan_bad = plan_rs.replace("100005.00", "100020.00")
        self.assertIsNotNone(sm.compare_plan_tables(plan_go, plan_bad, binary=False))
        bin_bad = bin_rs.replace("data:a | b", "data:a | c")
        self.assertIsNotNone(sm.compare_plan_tables(bin_go, bin_bad, binary=True))
        bin_bad_cost = bin_rs.replace("12.3405", "12.50")
        self.assertIsNotNone(sm.compare_plan_tables(bin_go, bin_bad_cost, binary=True))

    def test_summary_delta_and_compare(self):
        sm = self.sm()
        k = ("tpch", "a" * 64, "b" * 64)
        base_cols = {c: 0 for c in sm.SUMMARY_COUNTER_COLS}
        base_cols.update({c: "" for c in sm.SUMMARY_VALUE_COLS})
        base_cols.update({"EXEC_COUNT": 5, "SUM_COP_TASK_NUM": 10, "STMT_TYPE": "Select",
                          "MAX_RESULT_ROWS": 10, "MIN_RESULT_ROWS": 1, "PREPARED": 0,
                          "PLAN_IN_CACHE": 0, "PLAN_IN_BINDING": 0, "STORAGE_KV": 1, "STORAGE_MPP": 0,
                          "MAX_TOTAL_KEYS": 20, "MAX_PROCESSED_KEYS": 10})
        now_go = {k: {"text": "select ?", "ts": "2026-12-07 16:00:00", "cols": dict(base_cols)}}
        before = {f"{k[0]}\t{k[1]}\t{k[2]}": {"EXEC_COUNT": 3, "SUM_ERRORS": 0, "SUM_WARNINGS": 0,
                                               "PLAN_CACHE_HITS": 0, "SUM_COP_TASK_NUM": 6}}
        d_go = sm.summary_delta(now_go, before)
        self.assertEqual(d_go[k]["cols"]["EXEC_COUNT"], 2)
        self.assertEqual(d_go[k]["cols"]["SUM_COP_TASK_NUM"], 4)
        d_rs = {k: {"text": "select ?", "ts": "2026-12-07 16:00:00",
                    "cols": dict(d_go[k]["cols"], PLAN_IN_CACHE=1)}}
        res = sm.compare_summary_rows(d_go, d_rs, self.FakeDecoder())
        self.assertEqual(res["paired"], 1)
        self.assertEqual(res["keys"]["a" * 64]["fields"], {"PLAN_IN_CACHE": "mismatch"})

        # Multi-plan SQL digest (e.g. TPC-C c_last picking 2 plans identically on Go and tidb-rs):
        # rows are joined per (SCHEMA_NAME, DIGEST, PLAN_DIGEST), while ratchet entries aggregate
        # by SQL digest via _worst_status so 1-plan vs 2-plan runs do not flake the summary gate.
        k2 = ("tpch", "a" * 64, "c" * 64)
        d_go2 = dict(d_go)
        d_go2[k2] = {"text": "select ?", "ts": "2026-12-07 16:00:00", "cols": dict(d_go[k]["cols"])}
        d_rs2 = dict(d_rs)
        d_rs2[k2] = {"text": "select ?", "ts": "2026-12-07 16:00:00",
                     "cols": dict(d_go[k]["cols"], TABLE_NAMES="tpch.other", PLAN_HINT="use_index(@`sel_1` `tpch`.`t` )")}
        res2 = sm.compare_summary_rows(d_go2, d_rs2, self.FakeDecoder())
        self.assertEqual(res2["paired"], 2)
        self.assertEqual(list(res2["keys"].keys()), ["a" * 64])
        self.assertEqual(res2["keys"]["a" * 64]["fields"], {
            "PLAN_IN_CACHE": "mismatch",
            "TABLE_NAMES": "mismatch",
            "PLAN_HINT": "mismatch",
        })

    def test_read_summary_takes_plan_in_cache_from_newest_window(self):
        sm = self.sm()
        # Simulate two 30-minute windows for the same (schema, digest, plan_digest): the older
        # window had PLAN_IN_CACHE=1 and the newer window reset it to 0 (miss). read_summary must
        # take PLAN_IN_CACHE from the newest window rather than max() across windows.
        cols = list(sm.SUMMARY_QUERY_COLS)
        def make_row(ts, exec_count, plan_in_cache, prepared):
            m = {c: 0 for c in sm.SUMMARY_COUNTER_COLS}
            m.update({c: "" for c in sm.SUMMARY_VALUE_COLS})
            m.update({
                "SCHEMA_NAME": "sbtest", "DIGEST": "a" * 64, "PLAN_DIGEST": "b" * 64,
                "DIGEST_TEXT": "select ?", "SUMMARY_BEGIN_TIME": ts,
                "EXEC_COUNT": exec_count, "PLAN_IN_CACHE": plan_in_cache, "PREPARED": prepared,
                "MAX_RESULT_ROWS": 1, "MIN_RESULT_ROWS": 1, "MAX_TOTAL_KEYS": 10,
                "MAX_PROCESSED_KEYS": 5, "AVG_MEM": 0, "MAX_MEM": 0, "AVG_DISK": 0, "MAX_DISK": 0,
                "STORAGE_KV": 1, "STORAGE_MPP": 0,
                "STMT_TYPE": "Select",
            })
            return tuple(m[c] for c in cols)

        class FakeCursor:
            def __init__(self, rows):
                self._rows = rows
            def __enter__(self): return self
            def __exit__(self, *a): return False
            def execute(self, sql, params=()): pass
            def fetchall(self): return self._rows

        class FakeConn:
            def __init__(self, rows):
                self._rows = rows
            def cursor(self): return FakeCursor(self._rows)
            def close(self): pass

        orig_connect = sm.plan_match.connect
        try:
            for rows in (
                [make_row("2026-12-07 16:00:00", 2, 1, 1), make_row("2026-12-07 16:30:00", 3, 0, 0)],
                [make_row("2026-12-07 16:30:00", 3, 0, 0), make_row("2026-12-07 16:00:00", 2, 1, 1)],
            ):
                sm.plan_match.connect = lambda ep, _r=rows: FakeConn(_r)
                out = sm.read_summary("127.0.0.1:4000", db="sbtest")
                entry = out[("sbtest", "a" * 64, "b" * 64)]
                self.assertEqual(entry["cols"]["EXEC_COUNT"], 5)
                self.assertEqual(entry["cols"]["PREPARED"], 1)       # still max() across windows
                self.assertEqual(entry["cols"]["PLAN_IN_CACHE"], 0)  # from newest window (16:30)
        finally:
            sm.plan_match.connect = orig_connect

    def test_gate_rules_and_expected_of(self):
        sm = self.sm()
        cur = {
            "d_match": {"text": "select 1", "fields": {}},
            "d_known": {"text": "select 2", "fields": {"Parse_time": "blocked", "Stats": "mismatch"}},
            "d_worse": {"text": "select 3", "fields": {"DB": "mismatch", "Plan": "blocked", "Stats": "mismatch"}},
            "d_imp": {"text": "select 4", "fields": {"Stats": "blocked"}},
        }
        exp = {
            "d_match": {"text": "select 1", "fields": {"Stats": "mismatch", "Parse_time": "blocked"}},
            "d_known": {"text": "select 2", "fields": {"Parse_time": "blocked", "Stats": "mismatch"}},
            "d_worse": {"text": "select 3", "fields": {"Stats": "blocked"}},
            "d_imp": {"text": "select 4", "fields": {"Stats": "mismatch"}},
            "d_gone": {"text": "select 5", "fields": {"Stats": "mismatch"}},
        }
        g = sm.gate_fields(cur, exp)
        self.assertEqual(g["known"], 2)
        self.assertEqual(len(g["improved"]), 3)   # d_match (2) + d_imp (mismatch -> blocked)
        worse = "\n".join(g["worse"])
        self.assertIn("d_worse (select 3) DB: new mismatch", worse)
        self.assertIn("d_worse (select 3) Plan: new blocked", worse)
        self.assertIn("d_worse (select 3) Stats: blocked -> mismatch", worse)
        self.assertIn("d_gone (select 5): listed (1 field(s)), not seen", worse)
        self.assertEqual(len(g["worse"]), 4)

        runs = [{"workload": "tpch",
                 "slowlog": {"digests": {"d1": {"text": "select 1", "fields": {}},
                                         "d2": {"text": "select 2", "fields": {"Stats": "mismatch"}}}},
                 "summary": {"keys": {"d1": {"text": "select 1", "fields": {"PLAN_HINT": "blocked"}}}}},
                {"workload": "tpcc", "error": "setup failed"}]
        old = {"workloads": {"tpcc": {"x": {"text": "x", "fields": {"DB": "mismatch"}}}},
               "summary": {"tpcc": {"x": {"text": "x", "fields": {"PLAN_HINT": "blocked"}}}}}
        doc = sm.expected_of(runs, old)
        self.assertEqual(doc["workloads"], {
            "tpcc": {"x": {"text": "x", "fields": {"DB": "mismatch"}}},
            "tpch": {"d2": {"text": "select 2", "fields": {"Stats": "mismatch"}}},
        })
        self.assertEqual(doc["summary"]["tpch"], {
            "d1": {"text": "select 1", "fields": {"PLAN_HINT": "blocked"}},
        })

    def test_gate_catches_rs_only_partial_and_unlisted_missing_regressions(self):
        sm = self.sm()
        def rec(d, q, prep):
            return {"fields": {"Digest": d, "Query": q, "Prepared": prep, "Is_internal": "false",
                               "DB": "sbtest", "Result_rows": "1"}, "blocked": set()}
        dec = self.FakeDecoder()

        # 1. rs_only > 0 (e.g. unexpected tidb-rs slowlog record or Query/Prepared mismatch) -> WORSE.
        go_recs = [rec("d1", "select 1;", "false")]
        rs_recs = [rec("d1", "select 1;", "false"), rec("d1", "select 1;", "true")]
        sl = sm.compare_slow_logs(go_recs, rs_recs, dec)
        self.assertEqual(sl["rs_only"], 1)
        g = sm.gate_fields(sl["digests"], {}, label="slowlog record", rs_only_items=sl["rs_only_digests"])
        self.assertEqual(len(g["worse"]), 1)
        self.assertIn("d1: rs_only", g["worse"][0])

        # 2. full -> partial (Prepared: true dropped while Prepared: false still pairs) -> WORSE.
        go_recs = [rec("d1", "select 1;", "false"), rec("d1", "select 1;", "true")]
        rs_recs = [rec("d1", "select 1;", "false")]
        sl = sm.compare_slow_logs(go_recs, rs_recs, dec)
        self.assertEqual(sl["digests"]["d1"]["fields"], {"_pairing": "partial"})
        g = sm.gate_fields(sl["digests"], {}, label="slowlog record", rs_only_items=sl["rs_only_digests"])
        self.assertEqual(len(g["worse"]), 1)
        self.assertIn("d1 (select 1;) _pairing: new partial", g["worse"][0])

        # 3. Unlisted clean Go digest becoming missing (e.g. 0-byte tidb-rs slow log) -> WORSE.
        sl = sm.compare_slow_logs([rec("d_clean", "select 2;", "false")], [], dec)
        self.assertEqual(sl["digests"]["d_clean"]["fields"], {"_pairing": "missing"})
        g = sm.gate_fields(sl["digests"], {}, label="slowlog record", rs_only_items=sl["rs_only_digests"])
        self.assertEqual(len(g["worse"]), 1)
        self.assertIn("d_clean (select 2;) _pairing: new missing", g["worse"][0])

        # 4. Listed digest becoming missing must be WORSE without falsely reporting field improvements.
        g = sm.gate_fields(
            {"d_listed": {"text": "select 3;", "fields": {"_pairing": "missing"}}},
            {"d_listed": {"text": "select 3;", "fields": {"DB": "mismatch"}}},
        )
        self.assertEqual(len(g["worse"]), 1)
        self.assertIn("_pairing: new missing", g["worse"][0])
        self.assertEqual(g["improved"], [])

        # 5. Pairing ratchet progression: partial -> missing is WORSE; missing -> partial -> full is IMPROVED;
        #    expected missing staying missing is KNOWN.
        g_reg = sm.gate_fields(
            {"d1": {"text": "q", "fields": {"_pairing": "missing"}}},
            {"d1": {"text": "q", "fields": {"_pairing": "partial"}}},
        )
        self.assertIn("_pairing: partial -> missing", g_reg["worse"][0])
        g_same = sm.gate_fields(
            {"d1": {"text": "q", "fields": {"_pairing": "missing"}}},
            {"d1": {"text": "q", "fields": {"_pairing": "missing"}}},
        )
        self.assertEqual((g_same["worse"], g_same["improved"], g_same["known"]), ([], [], 1))
        g_imp1 = sm.gate_fields(
            {"d1": {"text": "q", "fields": {"_pairing": "partial"}}},
            {"d1": {"text": "q", "fields": {"_pairing": "missing"}}},
        )
        self.assertIn("_pairing: missing -> partial", g_imp1["improved"][0])
        g_imp2 = sm.gate_fields(
            {"d1": {"text": "q", "fields": {}}},
            {"d1": {"text": "q", "fields": {"_pairing": "partial"}}},
        )
        self.assertIn("_pairing: partial -> full", g_imp2["improved"][0])

        # 6. Newly unlocked digest (`_pairing: missing -> full/partial`) emitting `# Blocked_fields:`
        #    (e.g. `Request_unit_read`, `Time_queued_by_rc`) is IMPROVED (`missing -> blocked`), not
        #    a `match -> blocked` regression; a value `mismatch` on a newly unlocked digest is still WORSE.
        g_unlocked_clean = sm.gate_fields(
            {"d_subq": {"text": "SELECT c FROM sbtest1 WHERE id = (SELECT 1);",
                        "fields": {"Request_unit_read": "blocked", "Time_queued_by_rc": "blocked"}}},
            {"d_subq": {"text": "SELECT c FROM sbtest1 WHERE id = (SELECT 1);",
                        "fields": {"_pairing": "missing"}}},
        )
        self.assertEqual(g_unlocked_clean["worse"], [])
        self.assertIn("_pairing: missing -> full", "\n".join(g_unlocked_clean["improved"]))
        self.assertIn("Request_unit_read: missing -> blocked", "\n".join(g_unlocked_clean["improved"]))
        self.assertIn("Time_queued_by_rc: missing -> blocked", "\n".join(g_unlocked_clean["improved"]))

        g_unlocked_mismatch = sm.gate_fields(
            {"d_subq": {"text": "SELECT c FROM sbtest1 WHERE id = (SELECT 1);",
                        "fields": {"DB": "mismatch", "Request_unit_read": "blocked"}}},
            {"d_subq": {"text": "SELECT c FROM sbtest1 WHERE id = (SELECT 1);",
                        "fields": {"_pairing": "missing"}}},
        )
        self.assertEqual(len(g_unlocked_mismatch["worse"]), 1)
        self.assertIn("DB: new mismatch", g_unlocked_mismatch["worse"][0])

    def test_report_slowlog_section_json_red_and_incomplete(self):
        with tempfile.TemporaryDirectory() as d:
            write(d, "tpch.json", {"part": "tpch", "status": "ok", "modes": {"off": "ok", "fallback": "ok"}})
            slowlog_match_file(
                d, "tpch", "tpch",
                slowlog={
                    "go_records": 2, "rs_records": 2, "paired": 2, "missing": 0, "rs_only": 0,
                    "record_matches": 1, "record_match_rate": 0.5,
                    "field_counts": {"match": 15, "mismatch": 1, "blocked": 4},
                    "field_match_rate": 0.75, "by_field": {"Stats": {"match": 1, "mismatch": 1, "blocked": 0}},
                    "digests": {"a" * 64: {"text": "select 1;", "paired": 2, "fields": {"Stats": "mismatch"}}},
                    "mismatches": [{"digest": "a" * 64, "field": "Stats", "go": "t:1", "rs": "t:2", "diff": None}],
                },
                gate={"worse": [], "improved": [], "known": 1},
                summary_gate={"worse": [], "improved": [], "known": 1},
            )
            rc, first = report(d, parts="tpch")
            self.assertEqual(rc, 0, first)
            text = read(f"{d}/report.md")
            self.assertIn("## Slow log & statements summary:", text)
            self.assertIn("| tpch | tpch | 2 | 0 | 0 | 15 | 1 | 4 | 75.0% | — | 50.0% |", text)
            self.assertIn("| slowlog | tpch | `aaaaaaaaaaaa` | `Stats` | `` t:1 `` | `` t:2 `` |", text)
            with open(f"{d}/slowlog-match.json") as f:
                smj = json.load(f)
            self.assertEqual(smj["tpch"]["slowlog"]["field_match_rate"], 0.75)

        with tempfile.TemporaryDirectory() as d:
            write(d, "tpch.json", {"part": "tpch", "status": "ok", "modes": {"off": "ok", "fallback": "ok"}})
            slowlog_match_file(d, "tpch", "tpch",
                               gate={"worse": ["d1 (select 1) DB: new mismatch"], "improved": []})
            rc, first = report(d, parts="tpch")
            self.assertEqual(rc, 1, first)
            self.assertIn("worse than expected", read(f"{d}/report.md"))

        with tempfile.TemporaryDirectory() as d:
            write(d, "tpch.json", {"part": "tpch", "status": "ok", "modes": {"off": "ok", "fallback": "ok"}})
            rc, first = report(d, parts="tpch", slowlogs=False)
            self.assertEqual(rc, 2, first)
            self.assertIn("INCOMPLETE", first)

        with tempfile.TemporaryDirectory() as d:
            write(d, "tpch.json", {"part": "tpch", "status": "ok", "modes": {"off": "ok", "fallback": "ok"}})
            slowlog_match_file(d, "tpch", "tpch", error="slowlog setup failed: threshold was 300")
            rc, first = report(d, parts="tpch")
            self.assertEqual(rc, 2, first)

    def test_shipped_slowlog_expected_file_is_well_formed(self):
        with open(os.path.join(HERE, "slowlog-expected.json")) as f:
            exp = json.load(f)
        self.assertIn("workloads", exp)
        self.assertIn("summary", exp)
        for section in ("workloads", "summary"):
            for w, ds in exp[section].items():
                for dg, v in ds.items():
                    self.assertRegex(dg, r"^[0-9a-f]{64}$", f"{section}/{w}")
                    self.assertIsInstance(v["text"], str)
                    self.assertTrue(v["fields"], f"{section}/{w}/{dg} has empty fields")
                    for field, st in v["fields"].items():
                        allowed = ("partial", "missing") if field == "_pairing" else ("mismatch", "blocked")
                        self.assertIn(st, allowed, f"{section}/{w}/{dg}/{field}")

    def test_build_warm_stats_queries_groups_tables_and_types(self):
        sys.path.insert(0, HERE)
        import slowlog_match as sm
        rows = [
            ("orders", "o_id", "int"),
            ("orders", "o_entry_d", "datetime"),
            ("orders", "o_comment", "varchar"),
            ("orders", "o_total", "decimal"),
            ("t`1", "c`1", "date"),
            ("t`1", "c_time", "time"),
            ("t`1", "c_json", "json"),
        ]
        qs = sm.build_warm_stats_queries("tpcc", rows)
        self.assertEqual([t for t, _ in qs], ["orders", "t`1"])
        self.assertEqual(
            qs[0][1],
            "EXPLAIN SELECT 1 FROM `tpcc`.`orders` WHERE `o_id` = 0 AND `o_entry_d` = '2000-01-01' "
            "AND `o_comment` = '' AND `o_total` = 0",
        )
        self.assertEqual(
            qs[1][1],
            "EXPLAIN SELECT 1 FROM `tpcc`.`t``1` WHERE `c``1` = '2000-01-01' "
            "AND `c_time` = '00:00:00' AND `c_json` = '{}'",
        )

    def test_warm_table_on_cursor_retries_pseudo_and_timeout_and_fails_closed(self):
        sys.path.insert(0, HERE)
        import slowlog_match as sm

        class FakeCursor:
            def __init__(self, responses):
                self._responses = list(responses)
                self._next = []
                self.executed = []

            def execute(self, sql):
                self.executed.append(sql)
                self._next = self._responses.pop(0)

            def fetchall(self):
                return self._next

        # 1. Transient stats:pseudo then sync-load timeout warning, then clean real stats -> succeeds.
        clock = [0.0]
        sleeps = []

        def fake_sleep(dt):
            sleeps.append(dt)
            clock[0] += dt

        cur = FakeCursor([
            [("TableFullScan_4", "10000", "cop[tikv]", "table:orders", "keep order:false, stats:pseudo")],
            [],
            [("TableFullScan_4", "3000", "cop[tikv]", "table:orders", "keep order:false")],
            [("Warning", 1105, "sync load stats timeout")],
            [("TableFullScan_4", "3000", "cop[tikv]", "table:orders", "keep order:false")],
            [],
        ])
        sm._warm_table_on_cursor(
            cur, "127.0.0.1:27002", "tpcc", "orders", "EXPLAIN SELECT 1 FROM `tpcc`.`orders`",
            expect_real_stats=True, deadline=5.0, retry_interval_s=0.2,
            sleep_fn=fake_sleep, now_fn=lambda: clock[0],
        )
        self.assertEqual(len(sleeps), 2)
        self.assertEqual(sum(1 for s in cur.executed if s.startswith("EXPLAIN")), 3)

        # 2. Persistent stats:pseudo past deadline fails closed.
        clock = [0.0]
        cur_fail = FakeCursor([
            [("TableFullScan_4", "10000", "cop[tikv]", "table:orders", "keep order:false, stats:pseudo")],
            [],
            [("TableFullScan_4", "10000", "cop[tikv]", "table:orders", "keep order:false, stats:pseudo")],
            [],
        ])
        with self.assertRaises(RuntimeError) as ctx:
            sm._warm_table_on_cursor(
                cur_fail, "127.0.0.1:27002", "tpcc", "orders", "EXPLAIN SELECT 1 FROM `tpcc`.`orders`",
                expect_real_stats=True, deadline=0.2, retry_interval_s=0.2,
                sleep_fn=fake_sleep, now_fn=lambda: clock[0],
            )
        self.assertIn("stats:pseudo", str(ctx.exception))

        # 3. Persistent sync-load warning past deadline fails closed even on empty/un-analyzed table.
        clock = [0.0]
        cur_timeout = FakeCursor([
            [("TableFullScan_4", "10000", "cop[tikv]", "table:empty_t", "keep order:false, stats:pseudo")],
            [("Warning", 1105, "sync-load timed out and fell back to pseudo stats")],
        ])
        with self.assertRaises(RuntimeError) as ctx:
            sm._warm_table_on_cursor(
                cur_timeout, "127.0.0.1:27002", "tpcc", "empty_t", "EXPLAIN SELECT 1 FROM `tpcc`.`empty_t`",
                expect_real_stats=False, deadline=0.0, retry_interval_s=0.2,
                sleep_fn=fake_sleep, now_fn=lambda: clock[0],
            )
        self.assertIn("sync-load", str(ctx.exception))

        # 4. Legitimate stats:pseudo on empty/un-analyzed table (expect_real_stats=False) passes without retry.
        cur_empty = FakeCursor([
            [("TableFullScan_4", "10000", "cop[tikv]", "table:empty_t", "keep order:false, stats:pseudo")],
            [],
        ])
        sm._warm_table_on_cursor(
            cur_empty, "127.0.0.1:27002", "tpcc", "empty_t", "EXPLAIN SELECT 1 FROM `tpcc`.`empty_t`",
            expect_real_stats=False, deadline=5.0, retry_interval_s=0.2,
            sleep_fn=fake_sleep, now_fn=lambda: 0.0,
        )
        self.assertEqual(sum(1 for s in cur_empty.executed if s.startswith("EXPLAIN")), 1)

    def test_mem_and_disk_compared_for_presence_and_same_zero_ness(self):
        sys.path.insert(0, HERE)
        import slowlog_match as sm

        # Slow log: different positive byte counts match; present vs absent mismatches.
        g = {"fields": {"Mem_max": "1280", "Disk_max": "512"}, "blocked": set()}
        r = {"fields": {"Mem_max": "4096", "Disk_max": "1024"}, "blocked": set()}
        res = sm.compare_slow_record(g, r, None)
        self.assertEqual(res["Mem_max"][0], "match")
        self.assertEqual(res["Disk_max"][0], "match")

        r_missing = {"fields": {"Mem_max": "4096"}, "blocked": set()}
        res2 = sm.compare_slow_record(g, r_missing, None)
        self.assertEqual(res2["Mem_max"][0], "match")
        self.assertEqual(res2["Disk_max"][0], "mismatch")

        r_zero = {"fields": {"Mem_max": "0", "Disk_max": "1024"}, "blocked": set()}
        res3 = sm.compare_slow_record(g, r_zero, None)
        self.assertEqual(res3["Mem_max"][0], "mismatch")
        self.assertEqual(res3["Disk_max"][0], "match")

        # Summary: AVG_MEM / MAX_MEM / AVG_DISK / MAX_DISK compared for same-zero-ness.
        key = ("sbtest", "a" * 64, "b" * 64)
        base_cols = {c: 0 for c in sm.SUMMARY_COMPARED_COLS}
        g_cols = dict(base_cols, AVG_MEM=1024, MAX_MEM=2048, AVG_DISK=0, MAX_DISK=0)
        r_cols = dict(base_cols, AVG_MEM=4096, MAX_MEM=8192, AVG_DISK=0, MAX_DISK=0)
        go_rows = {key: {"text": "select ?", "ts": "2026-12-07 00:00:00", "cols": g_cols}}
        rs_rows = {key: {"text": "select ?", "ts": "2026-12-07 00:00:00", "cols": r_cols}}
        cmp_ok = sm.compare_summary_rows(go_rows, rs_rows, None)
        for col in ("AVG_MEM", "MAX_MEM", "AVG_DISK", "MAX_DISK"):
            self.assertEqual(cmp_ok["by_field"][col]["match"], 1, col)
            self.assertEqual(cmp_ok["by_field"][col]["mismatch"], 0, col)

        r_cols_bad = dict(base_cols, AVG_MEM=0, MAX_MEM=0, AVG_DISK=10, MAX_DISK=10)
        rs_rows_bad = {key: {"text": "select ?", "ts": "2026-12-07 00:00:00", "cols": r_cols_bad}}
        cmp_bad = sm.compare_summary_rows(go_rows, rs_rows_bad, None)
        for col in ("AVG_MEM", "MAX_MEM", "AVG_DISK", "MAX_DISK"):
            self.assertEqual(cmp_bad["by_field"][col]["mismatch"], 1, col)


class TiflashExplainTest(unittest.TestCase):
    """The `tiflash` part's EXPLAIN comparison (spec DEF.MPP §6.1, part MP0): the comparison and
    its one normalization, the state per query, the ratchet and the Go-vs-Go self-check."""

    COLS = ["id", "estRows", "task", "access object", "operator info"]

    @staticmethod
    def tt():
        sys.path.insert(0, HERE)
        import tiflash_tpch
        return tiflash_tpch

    def res(self, *rows, cols=None):
        return {"columns": cols or self.COLS, "rows": [list(r) for r in rows]}

    def test_comparison_is_whole_rows_with_est_rows_within_tolerance(self):
        t = self.tt()
        row = ("TableReader_45", "150000.00", "root", "", "MppVersion: 3, data:ExchangeSender_44")
        scan = ("└─TableFullScan_24", "25.00", "mpp[tiflash]", "table:nation", "keep order:false")
        a = self.res(row, scan)
        self.assertIsNone(t.explain_diff(a, self.res(row, scan)))
        # Go's own run-to-run spread of estRows (2e-5) is equal; 1% is not.
        self.assertIsNone(t.explain_diff(a, self.res(row[:1] + ("149997.00",) + row[2:], scan)))
        self.assertIn("row 1", t.explain_diff(a, self.res(row[:1] + ("151500.00",) + row[2:], scan)))
        # Plan ids, tasks, operator info, the order of the rows and the column names compare exactly.
        self.assertIn("row 1", t.explain_diff(a, self.res(("TableReader_46",) + row[1:], scan)))
        self.assertIn("row 2", t.explain_diff(a, self.res(row, scan[:2] + ("cop[tiflash]",) + scan[3:])))
        self.assertIn("row 2", t.explain_diff(a, self.res(row, scan[:4] + ("keep order:false, stats:pseudo",))))
        self.assertIsNotNone(t.explain_diff(a, self.res(scan, row)))
        self.assertIn("1 rows", t.explain_diff(a, self.res(row)))
        self.assertIn("columns", t.explain_diff(a, self.res(row, scan, cols=self.COLS[:4] + ["info"])))
        # estRows is the only number compared with a tolerance.
        self.assertFalse(t.cells_equal("operator info", "1.00000", "1.00001"))
        self.assertFalse(t.cells_equal("estRows", "N/A", "1.00"))
        # Errors: equal when both sides fail with the same code.
        self.assertIsNone(t.explain_diff({"error": [1105, "x"]}, {"error": [1105, "y"]}))
        self.assertIn("error 1235", t.explain_diff(a, {"error": [1235, "blocked"]}))

    def test_state_from_the_route_trace(self):
        t = self.tt()
        a = self.res(("Projection_4", "1.00", "root", "", "1->Column#1"))
        b = self.res(("Projection_5", "1.00", "root", "", "1->Column#1"))
        blocked = {"error": [1235, "not supported yet"]}
        self.assertEqual(t.explain_state(a, a, ("new", "ok")), "equal")
        self.assertEqual(t.explain_state(a, b, ("new", "ok")), "differs")
        self.assertEqual(t.explain_state(a, blocked, ("new", "ok")), "differs")
        self.assertEqual(t.explain_state(a, blocked, ("poc", "D10.1")), "blocked:D10.1")
        self.assertEqual(t.explain_state(a, blocked, ("poc", "DEF.MPP")), "blocked:DEF.MPP")
        self.assertEqual(t.explain_state(a, blocked, ("poc", "ast")), "prototype")
        self.assertEqual(t.explain_state(a, blocked, "not routed (rejected before routing)"),
                         "unmeasured:not routed (rejected before routing)")
        self.assertEqual(t.explain_state({"error": [1105, "x"]}, blocked, ("poc", "D10.1")),
                         "unmeasured:Go error 1105")
        # The self-check has no route: Go against Go.
        self.assertEqual(t.explain_state(a, a, None), "equal")
        self.assertEqual(t.explain_state(a, b, None), "differs")

    def test_route_trace_is_read_like_tidb_ab(self):
        import http.server
        import threading
        t = self.tt()
        seen = []

        class H(http.server.BaseHTTPRequestHandler):
            def do_GET(self):  # noqa: N802
                seen.append(self.path)
                body = b"7\tpoc\tD10.1\n"
                self.send_response(200)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, *a):
                pass

        srv = http.server.HTTPServer(("127.0.0.1", 0), H)
        threading.Thread(target=srv.serve_forever, daemon=True).start()
        try:
            self.assertEqual(t.route_get(f"127.0.0.1:{srv.server_port}", 42), (7, "poc", "D10.1"))
            self.assertEqual(seen, ["/debug/route?conn=42"])
        finally:
            srv.shutdown()
            srv.server_close()

    def test_ratchet_ranks(self):
        t = self.tt()
        exp = {"explain_equal": 1, "explain": {"Q1": "equal", "Q2": "blocked:D10.1", "Q3": "prototype",
                                               "Q4": "differs"}}
        same = dict(exp["explain"])
        self.assertEqual(t.explain_gate(same, exp), ([], []))
        # Worse: equal -> differs, blocked -> prototype, a query that is no longer measured.
        w, i = t.explain_gate({**same, "Q1": "differs", "Q2": "prototype", "Q4": "unmeasured:x"}, exp)
        self.assertEqual(w, ["Q1 EXPLAIN: equal -> differs", "Q2 EXPLAIN: blocked:D10.1 -> prototype",
                             "Q4 EXPLAIN: differs -> unmeasured:x", "0 EXPLAIN equal to Go's, 1 expected"])
        w, _ = t.explain_gate({k: v for k, v in same.items() if k != "Q3"}, exp)
        self.assertEqual(w, ["Q3 EXPLAIN: prototype -> missing"])
        # Improved: up a rank, or another block at the same rank; more equal than expected.
        w, i = t.explain_gate({**same, "Q2": "blocked:DEF.MPP", "Q3": "blocked:D10.7", "Q4": "equal"}, exp)
        self.assertEqual(w, [])
        self.assertEqual(i, ["Q2 EXPLAIN: blocked:D10.1 -> blocked:DEF.MPP (another block)",
                             "Q3 EXPLAIN: prototype -> blocked:D10.7", "Q4 EXPLAIN: differs -> equal",
                             "2 EXPLAIN equal to Go's, 1 expected: raise the expected file"])
        # A query not in the file must be equal.
        w, _ = t.explain_gate({**same, "Q5": "differs"}, exp)
        self.assertEqual(w, ["Q5 EXPLAIN: not in the expected file (differs)"])
        # The Go-vs-Go self-check: anything but equal is RED, and so is a missing one.
        w, _ = t.explain_gate(same, exp, {"Q1": "equal", "Q8": "differs"})
        self.assertEqual(w, ["Q8 EXPLAIN: Go against itself is differs (the comparison is not stable)"])
        w, _ = t.explain_gate(same, exp, {})
        self.assertEqual(w, ["Go-vs-Go EXPLAIN self-check: not run"])

    EXPECTED = dict(TiflashTest.EXPECTED, explain_equal=1, explain={"Q1": "equal", "Q2": "blocked:DEF.MPP"})
    SELF = {"Q1": "equal", "Q2": "equal"}

    def test_report_carries_explain_and_its_ratchet(self):
        with tempfile.TemporaryDirectory() as d:
            os.makedirs(f"{d}/run")
            run = TiflashTest.queries_json
            res, table, rc = run(TiflashTest(), d, self.EXPECTED, explain=self.EXPECTED["explain"],
                                 explain_self=self.SELF, write_expected=True)
            self.assertEqual(rc, 0, table)
            self.assertEqual(res["explain_equal"], 1)
            self.assertEqual(res["explain_by_state"], {"blocked:DEF.MPP": 1, "equal": 1})
            self.assertEqual(res["queries"]["Q2"]["explain"], "blocked:DEF.MPP")
            self.assertEqual(res["explain_self"], {"equal": 2, "queries": 2, "not_equal": {}})
            self.assertIn("| Q2 | mpp | DEF.MPP / pre-routing failure | yes | DEF.MPP | no answer (1235) "
                          "| blocked:DEF.MPP |", table)
            with open(f"{d}/written.json") as f:
                written = json.load(f)
            self.assertEqual((written["explain_equal"], written["explain"]), (1, self.EXPECTED["explain"]))
            # Q1's EXPLAIN no longer equal: RED, in tiflash_tpch.py and in the report.
            res, _, rc = run(TiflashTest(), d, self.EXPECTED, explain={"Q1": "differs", "Q2": "blocked:DEF.MPP"},
                             explain_self=self.SELF)
            self.assertEqual(rc, 1)
            self.assertIn("Q1 EXPLAIN: equal -> differs", res["gate"]["worse"])
            write(f"{d}/run", "tiflash.json", {"part": "tiflash", "status": "ok"})
            rc, first = report(f"{d}/run", parts="tiflash")
            self.assertEqual(rc, 1, first)
            text = read(f"{d}/run/report.md")
            self.assertIn("**EXPLAIN equal to Go's** (`--new-stack=strict`, whole rows, `estRows` within a "
                          "relative 1e-4): **0** of 2, expected at least 1", text)
            self.assertIn("Q1 EXPLAIN: equal -> differs", text)

    def test_missing_explain_or_unstable_self_check_is_red(self):
        with tempfile.TemporaryDirectory() as d:
            os.makedirs(f"{d}/run")
            run = TiflashTest.queries_json
            # The explain step did not run (the strict tidb-rs did not come up).
            res, _, rc = run(TiflashTest(), d, self.EXPECTED, explain="absent", explain_self=self.SELF)
            self.assertEqual(rc, 1)
            self.assertIn("Q1 EXPLAIN: equal -> not run", res["gate"]["worse"])
            # Go's EXPLAIN of Q2 differs from itself.
            res, _, rc = run(TiflashTest(), d, self.EXPECTED, explain=self.EXPECTED["explain"],
                             explain_self={"Q1": "equal", "Q2": "differs"})
            self.assertEqual(rc, 1)
            self.assertEqual(res["gate"]["worse"],
                             ["Q2 EXPLAIN: Go against itself is differs (the comparison is not stable)"])
            res, _, rc = run(TiflashTest(), d, self.EXPECTED, explain=self.EXPECTED["explain"],
                             explain_self="absent")
            self.assertEqual(res["gate"]["worse"], ["Go-vs-Go EXPLAIN self-check: not run"])

    def test_shipped_expected_file_has_explain_for_every_query(self):
        t = self.tt()
        with open(os.path.join(HERE, "tiflash-expected.json")) as f:
            exp = json.load(f)
        self.assertEqual(sorted(exp["explain"], key=lambda q: int(q[1:])), [f"Q{i}" for i in range(1, 23)])
        self.assertEqual(exp["explain_equal"], sum(1 for v in exp["explain"].values() if v == "equal"))
        self.assertTrue(all(t.explain_rank(v) >= 0 for v in exp["explain"].values()), exp["explain"])
        self.assertTrue(all(v.split(":")[1] and t.BLOCK_NAME.match(v.split(":")[1])
                            for v in exp["explain"].values() if v.startswith("blocked:")))


class TikvHeaderTest(unittest.TestCase):
    def test_report_header_shows_tikv_build_from_parts(self):
        with tempfile.TemporaryDirectory() as d:
            tikv = {"version": "8.5.8", "commit": "a87863eb7ce3b848f1d9ea964e4a84c823da2359",
                    "tag": "tikv-v8.5.8-tidbrs.1"}
            write(d, "ab.json", {"part": "ab", "status": "ok", "tikv": tikv})
            write(d, "ab-classified.json", classified())
            rc, _ = report(d, extra=["--commit", "deadbeef"])
            self.assertEqual(rc, 0)
            with open(f"{d}/report.md") as f:
                head = "\n".join(f.read().splitlines()[:8])
            self.assertIn("Commit `deadbeef`.", head)
            self.assertIn("TiKV: `8.5.8` (`a87863eb7ce3b848f1d9ea964e4a84c823da2359`, `tikv-v8.5.8-tidbrs.1`).", head)

    def test_report_header_shows_distinct_tikv_builds_and_faults_fallback(self):
        with tempfile.TemporaryDirectory() as d:
            t1 = {"version": "8.5.8", "commit": "a87863eb7ce3b848f1d9ea964e4a84c823da2359",
                  "tag": "tikv-v8.5.8-tidbrs.1"}
            t2 = {"version": "8.5.8", "commit": "1111111111111111111111111111111111111111",
                  "tag": "tikv-v8.5.8-tidbrs.2"}
            write(d, "ab.json", {"part": "ab", "status": "ok", "tikv": t1})
            write(d, "ab-classified.json", classified())
            write(d, "faults.json", {"part": "faults", "status": "ok"})
            write(d, "faults-raw.json", {"tikv": t2, "results": [], "new_inconsistencies": [], "incomplete": []})
            rc, _ = report(d, parts="ab,faults")
            self.assertEqual(rc, 0)
            with open(f"{d}/report.md") as f:
                head = "\n".join(f.read().splitlines()[:8])
            self.assertIn("[ab]", head)
            self.assertIn("[faults]", head)
            self.assertIn("a87863eb7ce3b848f1d9ea964e4a84c823da2359", head)
            self.assertIn("1111111111111111111111111111111111111111", head)


class TpccAndFallbackTest(unittest.TestCase):
    def test_tpcc_green_and_strict_section_rendered(self):
        with tempfile.TemporaryDirectory() as d:
            write(d, "tpcc.json", {"part": "tpcc", "status": "ok", "fallback": "ok", "strict": "ok"})
            for name, unsup in (("tpcc-classified.json", 0),
                                ("tpcc-fallback-classified.json", 0),
                                ("tpcc-strict-classified.json", 4)):
                c = classified(unsupported=unsup)
                c["templates"] = {"os_customer_by_id": {"match": 10, "mismatch": 0, "unsupported": unsup, "both_error": 0}}
                write(d, name, c)
            with open(f"{d}/tpcc-strict-routes.txt", "w") as f:
                f.write('tidbrs_route_total{engine="new",reason="ok"} 10\n')
                f.write('tidbrs_route_total{engine="none",reason="D10.8"} 4\n')
            os.makedirs(f"{d}/ab-tpcc-strict", exist_ok=True)
            with open(f"{d}/ab-tpcc-strict/unsupported.jsonl", "w") as f:
                f.write(json.dumps({"verdict": "unsupported", "b": {"error": {"code": 1235,
                                    "message": "This version of TiDB doesn't yet support 'batch (blocked-by:D10.8)'"}}}) + "\n")
            rc, first = report(d, parts="tpcc")
            self.assertEqual(rc, 0)
            self.assertTrue(first.startswith("**GREEN**"), first)
            text = read(f"{d}/report.md")
            self.assertIn("## TPC-C read workload", text)
            self.assertIn("| `os_customer_by_id` |", text)
            self.assertIn("| `D10.8` | 1 |", text)

    def test_tpcc_mismatch_in_any_mode_is_red(self):
        for subdir in ("ab-tpcc", "ab-tpcc-fallback", "ab-tpcc-strict"):
            with tempfile.TemporaryDirectory() as d:
                write(d, "tpcc.json", {"part": "tpcc", "status": "ok"})
                os.makedirs(f"{d}/{subdir}", exist_ok=True)
                with open(f"{d}/{subdir}/results.jsonl", "w") as f:
                    f.write(json.dumps({"template": "os_customer_by_id", "protocol": "text",
                                        "verdict": "mismatch", "query": "select 1"}) + "\n")
                rc, first = report(d, parts="tpcc")
                self.assertEqual(rc, 1, subdir)
                self.assertTrue(first.startswith("**RED**"), f"{subdir}: {first}")

    def test_tpcc_missing_census_layer_is_red(self):
        with tempfile.TemporaryDirectory() as d:
            write(d, "tpcc.json", {"part": "tpcc", "status": "ok"})
            census_file(f"{d}/ab-tpcc", "tpcc")
            census_file(f"{d}/ab-tpcc-fallback", "tpcc-fallback")
            # tpcc-strict census missing
            rc, first = report(d, parts="tpcc", census=False)
            self.assertEqual(rc, 1)
            self.assertTrue(first.startswith("**RED**"), first)

    def test_tpcc_strict_unsupported_increase_regresses(self):
        with tempfile.TemporaryDirectory() as d:
            write(f"{d}/prev", "tpcc.json", {"part": "tpcc", "status": "ok"})
            write(f"{d}/prev", "tpcc-strict-classified.json", classified(unsupported=4))
            write(f"{d}/cur", "tpcc.json", {"part": "tpcc", "status": "ok"})
            write(f"{d}/cur", "tpcc-strict-classified.json", classified(unsupported=6))
            rc, first = report(f"{d}/cur", f"{d}/prev", parts="tpcc")
            self.assertEqual(rc, 2)
            self.assertTrue(first.startswith("**REGRESSED**"), first)
            self.assertIn("TPC-C (strict)", read(f"{d}/cur/report.md"))

    def test_fallback_side_by_side_regressions_and_failures(self):
        # sysbench fallback B/A >15% drop is REGRESSED
        with tempfile.TemporaryDirectory() as d:
            sb_prev = {
                "part": "sysbench", "status": "ok",
                "results": {"oltp_point_select": {"1": {"A": {"qps": "100"}, "B": {"qps": "100"}}}},
                "fallback_results": {"oltp_point_select": {"1": {"A": {"qps": "100"}, "B": {"qps": "100"}}}},
            }
            sb_cur = {
                "part": "sysbench", "status": "ok",
                "results": {"oltp_point_select": {"1": {"A": {"qps": "100"}, "B": {"qps": "100"}}}},
                "fallback_results": {"oltp_point_select": {"1": {"A": {"qps": "100"}, "B": {"qps": "70"}}}},
            }
            write(f"{d}/prev", "sysbench.json", sb_prev)
            write(f"{d}/cur", "sysbench.json", sb_cur)
            rc, first = report(f"{d}/cur", f"{d}/prev", parts="sysbench")
            self.assertEqual(rc, 2)
            self.assertTrue(first.startswith("**REGRESSED**"), first)
            text = read(f"{d}/cur/report.md")
            self.assertIn("fallback B/A", text)
            self.assertIn("(fallback)", text)

        # tpch fallback query no longer executable is REGRESSED
        with tempfile.TemporaryDirectory() as d:
            write(f"{d}/cur", "tpch.json", {"part": "tpch", "status": "ok"})
            write(f"{d}/cur", "tpch-time.json", {"Q6": {"a_ms": 1.0, "b_ms": 2.0, "b_error": None}})
            write(f"{d}/cur", "tpch-fallback-time.json", {"Q6": {"a_ms": 1.0, "b_ms": None, "b_error": "1235"}})
            write(f"{d}/prev", "tpch-time.json", {"Q6": {"a_ms": 1.0, "b_ms": 2.0, "b_error": None}})
            write(f"{d}/prev", "tpch-fallback-time.json", {"Q6": {"a_ms": 1.0, "b_ms": 2.0, "b_error": None}})
            rc, first = report(f"{d}/cur", f"{d}/prev", parts="tpch")
            self.assertEqual(rc, 2)
            self.assertTrue(first.startswith("**REGRESSED**"), first)
            self.assertIn("TPC-H (fallback)", read(f"{d}/cur/report.md"))

        # faults & locks fallback wrong results turn RED
        with tempfile.TemporaryDirectory() as d:
            write(d, "faults.json", {"part": "faults", "status": "ok"})
            write(d, "faults-raw.json", {"results": [], "new_inconsistencies": []})
            write(d, "faults-fallback-raw.json", {"results": [], "new_inconsistencies": ["boom"]})
            write(d, "locks.json", {"part": "locks", "status": "ok"})
            write(d, "locks-raw.json", [{"case": "c", "shape": "s", "same": True}])
            write(d, "locks-fallback-raw.json", [{"case": "c", "shape": "s", "same": False}])
            rc, first = report(d, parts="faults,locks")
            self.assertEqual(rc, 1)
            self.assertTrue(first.startswith("**RED**"), first)
            text = read(f"{d}/report.md")
            self.assertIn("### `--new-stack=fallback`", text)
            self.assertIn("**mismatch** (`fallback`): c / s", text)


def sysbench_doc(modes=None, fb_errors="0"):
    """A sysbench.json as tools/weekly/run.sh writes it, with p50 / p99 and CPU per run."""
    def rows(errors):
        side = {"qps": "100", "avg_ms": "1.0", "p95_ms": "2.0", "errors": "0", "status": "ok",
                "cpu_s": "3.000", "cpu_us_q": "10.0", "p50_ms": "0.900", "p99_ms": "4.500"}
        return {"oltp_point_select": {"1": {"A": dict(side), "B": dict(side, errors=errors)}}}
    doc = {"part": "sysbench", "status": "ok", "results": rows("0"), "fallback_results": rows(fb_errors)}
    if modes is not None:
        doc["modes"] = modes
    return doc


class ModesSideBySideTest(unittest.TestCase):
    """#706: --new-stack=off and --new-stack=fallback reported side by side, each on its own."""

    def test_red_fallback_does_not_hide_green_off(self):
        with tempfile.TemporaryDirectory() as d:
            write(d, "sysbench.json", dict(sysbench_doc({"off": "ok", "fallback": "fail"}, fb_errors="3"),
                                           status="fail"))
            rc, first = report(d, parts="sysbench")
            self.assertEqual(rc, 1)
            self.assertTrue(first.startswith("**RED**"), first)
            text = read(f"{d}/report.md")
            self.assertIn("| part | status | `--new-stack=off` | `--new-stack=fallback` |", text)
            self.assertIn("| sysbench | **FAIL** | ok | **FAIL** |", text)
            self.assertIn("`--new-stack=off` ok; `--new-stack=fallback` **RED** (sysbench).", text)
            self.assertIn("| sysbench | `off` | ok | no result comparison; errors Go / tidb-rs: 0 / 0 |", text)
            self.assertIn("| sysbench | `fallback` | **FAIL** | no result comparison; errors Go / tidb-rs: 0 / 3 |",
                          text)

    def test_red_off_does_not_hide_green_fallback(self):
        with tempfile.TemporaryDirectory() as d:
            write(d, "locks.json", {"part": "locks", "status": "ok", "modes": {"off": "ok", "fallback": "ok"}})
            write(d, "locks-raw.json", [{"case": "c", "shape": "s", "same": False}])
            write(d, "locks-fallback-raw.json", [{"case": "c", "shape": "s", "same": True}])
            rc, first = report(d, parts="locks")
            self.assertEqual(rc, 1)
            text = read(f"{d}/report.md")
            self.assertIn("| locks | **FAIL** | **FAIL** | ok |", text)
            self.assertIn("`--new-stack=off` **RED** (locks); `--new-stack=fallback` ok.", text)
            self.assertIn("| locks | `off` | **FAIL** | 0 / 1 lock cases the same |", text)
            self.assertIn("| locks | `fallback` | ok | 1 / 1 lock cases the same |", text)

    def test_mismatch_and_census_problem_count_for_their_own_mode(self):
        with tempfile.TemporaryDirectory() as d:
            write(d, "tpcc.json", {"part": "tpcc", "status": "ok", "modes": {"off": "ok", "fallback": "ok"}})
            os.makedirs(f"{d}/ab-tpcc-fallback")
            with open(f"{d}/ab-tpcc-fallback/results.jsonl", "w") as f:
                f.write(json.dumps({"template": "t", "protocol": "text", "verdict": "mismatch"}) + "\n")
            rc, _ = report(d, parts="tpcc")
            self.assertEqual(rc, 1)
            self.assertIn("| tpcc | **FAIL** | ok | **FAIL** |", read(f"{d}/report.md"))
        with tempfile.TemporaryDirectory() as d:
            write(d, "tpch.json", {"part": "tpch", "status": "ok", "modes": {"off": "ok", "fallback": "ok"}})
            census_file(f"{d}/ab-tpch", "tpch")
            census_file(f"{d}/ab-tpch-fallback", "tpch-fallback", expected=99)
            rc, _ = report(d, parts="tpch", census=False)
            self.assertEqual(rc, 1)
            self.assertIn("| tpch | **FAIL** | ok | **FAIL** |", read(f"{d}/report.md"))

    def test_incomplete_mode_is_incomplete_not_red(self):
        with tempfile.TemporaryDirectory() as d:
            write(d, "faults.json", {"part": "faults", "status": "incomplete",
                                     "modes": {"off": "ok", "fallback": "incomplete"}})
            write(d, "faults-raw.json", {"results": [], "new_inconsistencies": []})
            rc, first = report(d, parts="faults")
            self.assertEqual(rc, 2)
            self.assertTrue(first.startswith("**INCOMPLETE**"), first)
            self.assertIn("`--new-stack=off` ok; `--new-stack=fallback` **INCOMPLETE** (faults).",
                          read(f"{d}/report.md"))

    def test_side_by_side_metrics(self):
        with tempfile.TemporaryDirectory() as d:
            write(d, "sysbench.json", sysbench_doc({"off": "ok", "fallback": "ok"}))
            with open(f"{d}/sysbench-cpu.tsv", "w") as f:
                for mode, go, rs in (("off", 10.0, 7.5), ("fallback", 20.0, 16.0)):
                    f.write(f"{mode}\tgo\tstart\t{go}\n{mode}\ttidb-rs\tstart\t{rs}\n")
                    f.write(f"{mode}\tgo\tend\t{go + 12.25}\n{mode}\ttidb-rs\tend\t{rs + 9.5}\n")
            with open(f"{d}/sysbench-fallback-routes.txt", "w") as f:
                f.write('tidbrs_route_total{engine="new",reason="ok"} 90\n')
                f.write('tidbrs_route_total{engine="poc",reason="kind"} 8\n')
                f.write('tidbrs_route_total{engine="poc",reason="ast"} 2\n')
            write(d, "tpch.json", {"part": "tpch", "status": "ok", "modes": {"off": "ok", "fallback": "ok"}})
            write(d, "tpch-classified.json", classified())
            write(d, "tpch-fallback-classified.json", classified(unsupported=2))
            times = {f"Q{i}": {"a_ms": float(i * 10), "b_ms": float(i * 20), "b_error": None} for i in range(1, 5)}
            write(d, "tpch-time.json", times)
            write(d, "tpch-fallback-time.json", dict(times, Q4={"a_ms": 40.0, "b_ms": None, "b_error": "1235"}))
            rc, first = report(d, parts="sysbench,tpch")
            self.assertEqual(rc, 0, first)
            text = read(f"{d}/report.md")
            self.assertIn("## `--new-stack=off` and `--new-stack=fallback` side by side", text)
            self.assertIn("| sysbench | `off` | ok | no result comparison; errors Go / tidb-rs: 0 / 0 | "
                          "point_select t1: 0.900 / 4.500 → 0.900 / 4.500 | 12.2 / 9.5 | — (all on the PoC) |", text)
            self.assertIn("| 12.2 / 9.5 | 10.0% (10 / 100) |", text)
            # TPC-H: nearest-rank p50 / p99 over the per-query times (Q4 failed on tidb-rs in fallback).
            self.assertIn("| tpch | `off` | ok | 10 match, 0 mismatch, 0 ruled, 0 both error, 0 unsupported | "
                          "20.00 / 40.00 → 40.00 / 80.00 | not recorded | — (all on the PoC) |", text)
            self.assertIn("| tpch | `fallback` | ok | 10 match, 0 mismatch, 0 ruled, 0 both error, 2 unsupported | "
                          "20.00 / 40.00 → 40.00 / 60.00 | not recorded | not recorded |", text)

    def test_turned_red_notice_names_the_mode(self):
        with tempfile.TemporaryDirectory() as d:
            write(d, "locks.json", {"part": "locks", "status": "ok", "modes": {"off": "ok", "fallback": "ok"}})
            write(d, "locks-raw.json", [{"case": "c", "shape": "s", "same": True}])
            write(d, "locks-fallback-raw.json", [{"case": "c", "shape": "s", "same": False}])
            self.assertEqual(report(d, parts="locks")[0], 1)
            self.assertIn("Failing parts: `locks` (`--new-stack=fallback`).", read(f"{d}/turned-red.md"))

    def test_runs_before_modes_keep_the_one_status_column(self):
        with tempfile.TemporaryDirectory() as d:
            write(d, "locks.json", {"part": "locks", "status": "ok"})
            write(d, "locks-raw.json", [{"case": "c", "shape": "s", "same": True}])
            self.assertEqual(report(d, parts="locks")[0], 0)
            text = read(f"{d}/report.md")
            self.assertIn("| part | status |\n|---|---|\n| locks | ok |", text)
            self.assertIn("| locks | `off` | — | 1 / 1 lock cases the same |", text)

    def test_percentile_is_nearest_rank(self):
        sys.path.insert(0, HERE)
        import report as r
        self.assertIsNone(r.percentile([], 0.5))
        self.assertEqual(r.percentile([3, 1, 2], 0.5), 2)
        self.assertEqual(r.percentile(list(range(1, 101)), 0.99), 99)
        self.assertEqual(r.percentile([5], 0.99), 5)


class CutOffResultsTest(unittest.TestCase):
    """#706: a tidb-ab file cut off mid-write (the integration tests' time budget killed ab) is
    reported, never a traceback and never a clean part; any other unreadable line is RED."""

    # The last line of run 47366587569's ab-integrationtest/results.jsonl.
    CUT = '{"cause":{"line":103,"sql":"'

    def test_truncated_last_line_is_left_out_and_incomplete(self):
        with tempfile.TemporaryDirectory() as d:
            it_results(f"{d}/part-integrationtest", [("a/t", "match"), ("a/t", "match")])
            with open(f"{d}/part-integrationtest/ab-integrationtest/results.jsonl", "a") as f:
                f.write(self.CUT)
            rc, first = report(d, parts="integrationtest")
            self.assertEqual(rc, 2)
            self.assertTrue(first.startswith("**INCOMPLETE**"), first)
            text = read(f"{d}/report.md")
            self.assertIn("| integrationtest | **INCOMPLETE** |", text)
            self.assertIn("- `part-integrationtest/ab-integrationtest/results.jsonl` line 3: the last line is cut "
                          "off (tidb-ab stopped mid-write); `integrationtest` is INCOMPLETE", text)
            # The whole lines still count.
            self.assertIn("2 match", text)

    def test_truncated_last_line_does_not_hide_a_mismatch(self):
        with tempfile.TemporaryDirectory() as d:
            it_results(f"{d}/part-integrationtest", [("a/t", "match"), ("a/t", "mismatch")])
            with open(f"{d}/part-integrationtest/ab-integrationtest/results.jsonl", "a") as f:
                f.write(self.CUT)
            rc, first = report(d, parts="integrationtest")
            self.assertEqual(rc, 1)
            self.assertTrue(first.startswith("**RED**"), first)

    def test_truncated_tpcc_round_is_incomplete_in_its_mode(self):
        with tempfile.TemporaryDirectory() as d:
            write(d, "tpcc.json", {"part": "tpcc", "status": "ok", "modes": {"off": "ok", "fallback": "ok"}})
            os.makedirs(f"{d}/ab-tpcc-fallback")
            with open(f"{d}/ab-tpcc-fallback/results.jsonl", "w") as f:
                f.write(json.dumps({"template": "t", "protocol": "text", "verdict": "match"}) + "\n" + self.CUT)
            rc, _ = report(d, parts="tpcc")
            self.assertEqual(rc, 2)
            self.assertIn("| tpcc | **INCOMPLETE** | ok | **INCOMPLETE** |", read(f"{d}/report.md"))

    def test_malformed_line_before_the_last_is_red_and_named(self):
        with tempfile.TemporaryDirectory() as d:
            it_results(f"{d}/part-integrationtest", [("a/t", "match")])
            path = f"{d}/part-integrationtest/ab-integrationtest/results.jsonl"
            with open(path, "a") as f:
                f.write("not json\n" + json.dumps({"template": "a/t", "protocol": "text", "verdict": "match",
                                                    "query": "select 1", "line": 2}) + "\n")
            out = os.path.join(d, "report.md")
            exp = os.path.join(d, "it-expected.json")
            with open(exp, "w") as f:
                json.dump({}, f)
            census_file(os.path.join(d, "census-default", "integrationtest"), "integrationtest")
            p = subprocess.run([sys.executable, os.path.join(HERE, "report.py"), "--in", d, "--parts",
                                "integrationtest", "--out", out, "--it-expected", exp],
                               capture_output=True, text=True)
            self.assertEqual(p.returncode, 1)
            self.assertNotIn("Traceback", p.stderr)
            self.assertIn("part-integrationtest/ab-integrationtest/results.jsonl line 2: not JSON", p.stderr)
            text = read(out)
            self.assertTrue(text.startswith("**RED**"), text[:80])
            self.assertIn("- **`part-integrationtest/ab-integrationtest/results.jsonl` line 2: not JSON** (", text)


def tpcc_latency_file(d, groups, not_timed=0, not_timed_prepare=None):
    """A latency.json as `ab tpcc` writes it (#722): {txn: (count, (A p50, p95, p99), (B ...))}.
    `not_timed_prepare` is left out unless given, as in a file from before #736."""
    doc = {"unit": "ms", "not_timed": not_timed, "groups": {}}
    if not_timed_prepare is not None:
        doc["not_timed_prepare"] = not_timed_prepare
    for txn, (n, a, b) in groups.items():
        doc["groups"][txn] = {side: {"count": n, "p50_ms": p[0], "p95_ms": p[1], "p99_ms": p[2],
                                     "buckets": [[p[0], n]]}
                              for side, p in (("A", a), ("B", b))}
    write(d, "latency.json", doc)


class TpccLatencyTest(unittest.TestCase):
    """#722: tpcc latency per transaction type and mode, from tidb-ab's latency.json."""

    def tpcc_run(self, d):
        write(d, "tpcc.json", {"part": "tpcc", "status": "ok", "modes": {"off": "ok", "fallback": "ok"}})
        write(d, "tpcc-classified.json", classified(unsupported=3))
        fb = classified()
        fb["totals"].update(ruled=1, both_error=2)
        write(d, "tpcc-fallback-classified.json", fb)
        tpcc_latency_file(f"{d}/ab-tpcc", {
            "stock_level": (4, ("1.100", "1.500", "2.000"), ("1.200", "1.800", "2.500")),
            "order_status": (10, ("0.500", "0.700", "0.900"), ("0.600", "0.800", "1.000")),
        }, not_timed=3)
        tpcc_latency_file(f"{d}/ab-tpcc-fallback", {
            "order_status": (12, ("0.510", "0.710", "0.910"), ("0.650", "0.850", "1.050")),
        })

    def test_side_by_side_has_tpcc_latency_per_transaction(self):
        with tempfile.TemporaryDirectory() as d:
            self.tpcc_run(d)
            rc, first = report(d, parts="tpcc")
            self.assertEqual(rc, 0, first)
            text = read(f"{d}/report.md")
            # Same cell format as sysbench: p50 / p99, Go TiDB → tidb-rs; TPC-C's transaction order.
            self.assertIn("| tpcc | `off` | ok | 10 match, 0 mismatch, 0 ruled, 0 both error, 3 unsupported | "
                          "order_status: 0.500 / 0.900 → 0.600 / 1.000<br>stock_level: 1.100 / 2.000 → "
                          "1.200 / 2.500 |", text)
            self.assertIn("| tpcc | `fallback` | ok | 10 match, 0 mismatch, 1 ruled, 2 both error, 0 unsupported | "
                          "order_status: 0.510 / 0.910 → 0.650 / 1.050 |", text)

    def test_tpcc_section_has_p50_p95_p99_per_mode(self):
        with tempfile.TemporaryDirectory() as d:
            self.tpcc_run(d)
            self.assertEqual(report(d, parts="tpcc")[0], 0)
            text = read(f"{d}/report.md")
            self.assertIn("| transaction | mode | statements timed | Go TiDB p50 / p95 / p99 | "
                          "tidb-rs p50 / p95 / p99 |", text)
            self.assertIn("| order_status | `off` | 10 | 0.500 / 0.700 / 0.900 | 0.600 / 0.800 / 1.000 |", text)
            self.assertIn("| stock_level | `off` | 4 | 1.100 / 1.500 / 2.000 | 1.200 / 1.800 / 2.500 |", text)
            self.assertIn("| order_status | `fallback` | 12 | 0.510 / 0.710 / 0.910 | 0.650 / 0.850 / 1.050 |",
                          text)
            self.assertIn("Not timed (an error on either side): 3 (`off`), 0 (`fallback`).", text)
            # Files from before #736 carry no PREPARE count: no such line.
            self.assertNotIn("Not timed (a PREPARE in the round trip)", text)
            self.assertIn("mysql_async evicts from its own statement cache", text)

    def test_tpcc_not_timed_prepare_per_mode(self):
        # #736: prepared executions whose round trip included a PREPARE, per mode; a mode whose
        # latency.json has no such count shows "—", not 0.
        with tempfile.TemporaryDirectory() as d:
            self.tpcc_run(d)
            tpcc_latency_file(f"{d}/ab-tpcc", {
                "order_status": (10, ("0.500", "0.700", "0.900"), ("0.600", "0.800", "1.000")),
            }, not_timed=3, not_timed_prepare=23)
            self.assertEqual(report(d, parts="tpcc")[0], 0)
            text = read(f"{d}/report.md")
            self.assertIn("Not timed (an error on either side): 3 (`off`), 0 (`fallback`).", text)
            self.assertIn("Not timed (a PREPARE in the round trip): 23 (`off`), — (`fallback`).", text)

    def test_latency_changes_no_status(self):
        # Latency is reported only: a mismatch is RED with or without it, and a run without
        # latency.json (an older run, or tidb-ab stopped early) is not marked down for it.
        with tempfile.TemporaryDirectory() as d:
            self.tpcc_run(d)
            os.makedirs(f"{d}/ab-tpcc-fallback", exist_ok=True)
            with open(f"{d}/ab-tpcc-fallback/results.jsonl", "w") as f:
                f.write(json.dumps({"template": "os_customer_by_id", "protocol": "text",
                                    "verdict": "mismatch", "query": "select 1"}) + "\n")
            self.assertEqual(report(d, parts="tpcc")[0], 1)
            self.assertIn("| tpcc | **FAIL** | ok | **FAIL** |", read(f"{d}/report.md"))
        with tempfile.TemporaryDirectory() as d:
            self.tpcc_run(d)
            os.remove(f"{d}/ab-tpcc/latency.json")
            self.assertEqual(report(d, parts="tpcc")[0], 0)
            text = read(f"{d}/report.md")
            self.assertIn("3 unsupported | not recorded |", text)
            self.assertNotIn("Not timed (an error on either side): 3", text)

    def test_unreadable_latency_file_is_not_recorded(self):
        with tempfile.TemporaryDirectory() as d:
            self.tpcc_run(d)
            with open(f"{d}/ab-tpcc/latency.json", "w") as f:
                f.write('{"groups": ')
            self.assertEqual(report(d, parts="tpcc")[0], 0)
            self.assertIn("3 unsupported | not recorded |", read(f"{d}/report.md"))


class ReviewFollowUpsTest(unittest.TestCase):
    """The optional review points of #719, carried into #722."""

    def test_locks_row_without_same_counts_as_the_same(self):
        with tempfile.TemporaryDirectory() as d:
            write(d, "locks.json", {"part": "locks", "status": "ok", "modes": {"off": "ok", "fallback": "ok"}})
            write(d, "locks-raw.json", [{"case": "c", "shape": "s"}, {"case": "d", "shape": "s", "same": True}])
            write(d, "locks-fallback-raw.json", [{"case": "c", "shape": "s", "same": True}])
            rc, first = report(d, parts="locks")
            self.assertEqual(rc, 0, first)
            self.assertIn("| locks | `off` | ok | 2 / 2 lock cases the same |", read(f"{d}/report.md"))

    def test_by_mode_line_names_parts(self):
        with tempfile.TemporaryDirectory() as d:
            write(d, "locks.json", {"part": "locks", "status": "ok", "modes": {"off": "ok", "fallback": "ok"}})
            write(d, "locks-raw.json", [{"case": "c", "shape": "s", "same": True}])
            report(d, parts="locks")
            self.assertIn("By mode (parts: locks): `--new-stack=off` ok; `--new-stack=fallback` ok.",
                          read(f"{d}/report.md"))

    def unowned(self, d, content):
        """A clean locks run plus an ab-sysbench/results.jsonl, whose part (ab) the run lacks."""
        write(d, "locks.json", {"part": "locks", "status": "ok", "modes": {"off": "ok", "fallback": "ok"}})
        write(d, "locks-raw.json", [{"case": "c", "shape": "s", "same": True}])
        write(d, "locks-fallback-raw.json", [{"case": "c", "shape": "s", "same": True}])
        os.makedirs(f"{d}/ab-sysbench")
        with open(f"{d}/ab-sysbench/results.jsonl", "w") as f:
            f.write(content)

    def test_cut_off_file_of_no_part_makes_the_run_incomplete(self):
        with tempfile.TemporaryDirectory() as d:
            self.unowned(d, json.dumps({"verdict": "match"}) + "\n" + CutOffResultsTest.CUT)
            rc, first = report(d, parts="locks")
            self.assertEqual(rc, 2)
            self.assertTrue(first.startswith("**INCOMPLETE**"), first)
            text = read(f"{d}/report.md")
            # No part is blamed for it: locks stays ok.
            self.assertIn("| locks | ok | ok | ok |", text)
            self.assertIn("- `ab-sysbench/results.jsonl` line 2: the last line is cut off (tidb-ab stopped "
                          "mid-write); `ab` is not a part of this run, so the run is INCOMPLETE", text)

    def test_malformed_file_of_no_part_makes_the_run_red(self):
        with tempfile.TemporaryDirectory() as d:
            self.unowned(d, "not json\n" + json.dumps({"verdict": "match"}) + "\n")
            rc, first = report(d, parts="locks")
            self.assertEqual(rc, 1)
            self.assertTrue(first.startswith("**RED**"), first)
            text = read(f"{d}/report.md")
            self.assertIn("| locks | ok | ok | ok |", text)
            self.assertIn("- **`ab-sysbench/results.jsonl` line 1: not JSON** (", text)
            self.assertIn("`ab` is not a part of this run, so the run is RED", text)
            notice = read(f"{d}/turned-red.md")
            self.assertIn("Failing parts: none.", notice)
            self.assertIn("- `ab-sysbench/results.jsonl`: not JSON, and not a file of this run's parts", notice)

    def test_scan_jsonl_does_not_take_a_sibling_with_a_longer_name(self):
        sys.path.insert(0, HERE)
        import report as r
        with tempfile.TemporaryDirectory() as d:
            for run, content in (("run1", '{"verdict": "match"}\n'), ("run10", '{"verdict": "ma')):
                os.makedirs(f"{d}/{run}/ab-tpcc")
                with open(f"{d}/{run}/ab-tpcc/results.jsonl", "w") as f:
                    f.write(content)
            r.JSONL_PROBLEMS.clear()
            self.assertEqual(len(r.scan_jsonl(f"{d}/run10")), 1)
            self.assertEqual(r.scan_jsonl(f"{d}/run1"), {})
            r.JSONL_PROBLEMS.clear()


def metrics_raw(new=(), rounds=None, incomplete=(), unused=()):
    """A metrics-raw.json as tools/ab/metrics/metrics_parity.py writes it."""
    rounds = rounds if rounds is not None else [
        {"name": "self-check", "compared": ["a", "b"], "only_on_a": [], "new": 0, "allowed": 0,
         "unstable": ['tidb_tikvclient_gc_worker_actions_total{type="check_leader"}']},
        {"name": "tidb-rs", "compared": ["a", "b", "c"], "only_on_a": ["x"], "new": len(new), "allowed": 2},
        {"name": "strict", "compared": ["a"], "only_on_a": ["x"], "new": 0, "allowed": 1,
         "dropped_steps": {"set": [["set names", "error 1235"]]}},
    ]
    return {"rounds": rounds, "new_differences": list(new), "incomplete": list(incomplete),
            "unused_allow": list(unused)}


class MetricsParityTest(unittest.TestCase):
    def test_new_difference_is_red(self):
        with tempfile.TemporaryDirectory() as d:
            write(d, "metrics.json", {"part": "metrics", "status": "ok"})
            write(d, "metrics-raw.json", metrics_raw(new=["tidb-rs missing_on_b tidb_server_foo"]))
            rc, first = report(d, parts="metrics")
            self.assertEqual(rc, 1)
            self.assertTrue(first.startswith("**RED**"), first)
            text = read(f"{d}/report.md")
            self.assertIn("## Metrics parity (tools/ab/metrics)", text)
            self.assertIn("- `tidb-rs missing_on_b tidb_server_foo`", text)

    def test_allowed_differences_only_are_green(self):
        with tempfile.TemporaryDirectory() as d:
            write(d, "metrics.json", {"part": "metrics", "status": "ok"})
            write(d, "metrics-raw.json", metrics_raw(unused=["go_* ['missing_on_b']: runtime"]))
            rc, first = report(d, parts="metrics")
            self.assertEqual(rc, 0, first)
            text = read(f"{d}/report.md")
            self.assertIn("| tidb-rs | 3 | 0 | 2 | 0 | 0 | 1 |", text)
            self.assertIn("| self-check | 2 | 0 | 0 | 1 | 0 | 0 |", text)
            self.assertIn("| unstable (timing) | unstable deterministic (harness) |", text)
            self.assertIn('Unstable series, timing (Go\'s two self-check windows', text)
            self.assertNotIn("Unstable deterministic series", text)
            self.assertIn('`tidb_tikvclient_gc_worker_actions_total{type="check_leader"}`', text)
            self.assertIn("left out of the `strict` round: `set`.", text)
            self.assertIn("- unused allow-list entry: go_* ['missing_on_b']: runtime", text)

    def test_unstable_deterministic_series_is_red_and_shown_apart(self):
        stmt = 'tidb_executor_statement_total{db="",resource_group="default",type="Select"}'
        rounds = metrics_raw()["rounds"]
        rounds[0].update(new=1, unstable_deterministic=[stmt])
        new = [f"self-check unstable_deterministic tidb_executor_statement_total {stmt[29:]} A: 5 / B: 6: "
               "a deterministic series differs between Go's two windows; the harness is the likely cause"]
        with tempfile.TemporaryDirectory() as d:
            write(d, "metrics.json", {"part": "metrics", "status": "ok"})
            write(d, "metrics-raw.json", metrics_raw(new=new, rounds=rounds))
            rc, first = report(d, parts="metrics")
            self.assertEqual(rc, 1)
            self.assertTrue(first.startswith("**RED**"), first)
            text = read(f"{d}/report.md")
            self.assertIn("| self-check | 2 | 1 | 0 | 1 | **1** | 0 |", text)
            self.assertIn("**Unstable deterministic series in the `self-check` round** (", text)
            self.assertIn(f"`{stmt}`", text)

    def test_incomplete_round(self):
        with tempfile.TemporaryDirectory() as d:
            write(d, "metrics.json", {"part": "metrics", "status": "incomplete"})
            write(d, "metrics-raw.json", metrics_raw(
                rounds=[{"name": "tidb-rs", "incomplete": "tidb-rs: scrape failed: refused"}],
                incomplete=["tidb-rs: scrape failed: refused"]))
            rc, _ = report(d, parts="metrics")
            self.assertEqual(rc, 2)
            text = read(f"{d}/report.md")
            self.assertIn("| tidb-rs | **not compared** | | | | | |", text)
            self.assertIn("- **incomplete**: tidb-rs: scrape failed: refused", text)

    def test_not_run(self):
        with tempfile.TemporaryDirectory() as d:
            write(d, "metrics.json", {"part": "metrics", "status": "incomplete"})
            self.assertEqual(report(d, parts="metrics")[0], 2)
            self.assertIn("## Metrics parity (tools/ab/metrics)\n\n_Not run._", read(f"{d}/report.md"))


if __name__ == "__main__":
    unittest.main()
