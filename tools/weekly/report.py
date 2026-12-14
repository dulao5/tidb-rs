#!/usr/bin/env python3
"""The weekly / nightly build report (#128): one Markdown page from the parts' JSON.

    report.py --in DIR [--previous DIR] [--baseline DIR] [--title T] [--commit SHA] --out report.md

DIR holds what tools/weekly/run.sh wrote for each part (ab.json, ab-classified.json, the
strict new-stack round's ab-strict-classified.json / ab-strict-routes.txt / ab-strict-*/,
sysbench.json, faults.json, faults-raw.json, locks.json, locks-raw.json, metrics.json,
metrics-raw.json, integrationtest.json and ab-integrationtest/results.jsonl), possibly in
sub-directories (one per CI job). --previous is the same for the previous run of the same mode,
whatever its verdict: the report then shows what changed since it (newly executable operators,
agreement, QPS ratios, "Against the last run"). --baseline is the last GREEN (or accepted) run:
what is still worse than it is listed too ("Against the baseline") and keeps the run REGRESSED,
so a regression stays reported until it is fixed or accepted (#140 review). Each is named in
the report by the title and verdict of its report.md (and --previous-run / --baseline-run, the
workflow run ids) (#510).

When the run is RED and the previous run was not (or there is none), turned-red.md is written
next to --out: a short notice the workflow posts on #54 for a scheduled run that is not
published in full (#510).

Verdict (the report's first line, and the exit status):
- RED (1): a part found a wrong result, a mismatch or a new inconsistency;
- INCOMPLETE (2): a part did not run fully (skipped, failed to set up, missing);
- REGRESSED (2): against the previous run or the baseline, an operator or a TPC-H query tidb-rs executed is no
  longer executable, `unsupported` statements increased (tidb-ab workloads, or the integration
  tests both runs ran), the new stack (VS1, strict round) executed fewer statements of a
  workload both runs ran, or a
  sysbench B/A ratio dropped by more than 15%;
- GREEN (0): none of these.

New-stack modes (#612, #706): sysbench, faults, locks, tpch and tpcc run once with
--new-stack=off and once with --new-stack=fallback. Each mode has its own status (the part's
"modes" in its JSON, with that mode's own wrong results and census problems on top), shown in its
own column and verdict line, so that a red fallback round does not hide a green off round, or the
reverse; the part's status, and the run's verdict, are the worse of the two. A side-by-side
section puts the modes next to each other per suite: results, p50 / p99 latency, CPU seconds
(<part>-cpu.tsv) and the share of statements that fell back to the PoC
(<part>-fallback-routes.txt). tpcc latency comes from tidb-ab's latency.json (ab-tpcc/,
ab-tpcc-fallback/): each statement's round trip per TPC-C transaction type, in sysbench's
histogram (#722).

Coverage census (#260, docs/testing/coverage-census.md): every tidb-ab run writes
census-summary.tsv. A census that does not add up (INCOMPLETE CENSUS), a negative control that
passed or did not run, a census missing for a part that ran, or an unknown layer / column is RED.
Against the previous run, fewer statements (the denominator) or less new-stack coverage (new
stack and equal to Go) in a layer is REGRESSED. The merged census goes to census.tsv next to
--out, for the tracker.

Imported corpus (#1006, tools/ab/workloads/imported): the ab part runs it Go against Go
(ab-imported-selfcheck-<workload>/) and against tidb-rs with --new-stack=fallback
(ab-imported-<workload>/, census layer imported-fallback). Any self-check mismatch, and any
mismatch against tidb-rs that imported-expected.json does not list, is RED; listed ones that
matched or did not run are reported for removal.

Plan digests (#854, specs/D14.2-stmtsummary/spec.md §2, tools/weekly/plan_match.py): the
tpch, tpcc and ab parts write plan-match-<workload>.json, Go TiDB's and the strict tidb-rs's
statements summaries joined on the SQL digest. The match rate per workload is shown (and written
to plan-match.json next to --out); a SQL digest worse than plan-digest-expected.json is RED, a
part that ran without its plan comparison is INCOMPLETE.

Slow log & statements summary (#887, specs/D14.2-stmtsummary/spec.md §5.6,
tools/weekly/slowlog_match.py): the tpch, tpcc and ab parts write slowlog-match-<workload>.json,
comparing slow log records and statements_summary_history deltas field by field against Go TiDB.
Per-workload match rates are shown (and written to slowlog-match.json next to --out); any field
worse than slowlog-expected.json is RED, a part that ran without its slowlog comparison is
INCOMPLETE.

Metrics parity (#1007, tools/ab/metrics): the metrics part compares Go TiDB's and tidb-rs's
/metrics after one workload, per family, in three rounds (Go against itself, tidb-rs, tidb-rs with
--new-stack=strict). A difference tools/ab/metrics/expected.json does not list (metrics-raw.json's
new_differences) is RED.

Divergence ledger (#262, docs/testing/rulings.md): a mismatch an approved ruling covers has the
verdict `ruled` (not equal, not RED, counted and listed). A full run (one with the
integrationtest part) writes its hit counts to rulings-run.tsv next to --out; with
--rulings-history (earlier full runs' rulings-run.tsv, one sub-directory per run, newest first
by name) the hit audit runs: a ruling with no hit in the last N full runs is RED; an expired
cosmetic ruling is a warning (REGRESSED).
"""

import argparse
import datetime
import glob
import json
import math
import os
import re
import sys
from collections import Counter, defaultdict

sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))),
                                "scripts"))
import check_rulings  # noqa: E402

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import tiflash_tpch  # noqa: E402
import plan_match  # noqa: E402
import slowlog_match  # noqa: E402

PARTS = ("ab", "sysbench", "faults", "locks", "metrics", "tpch", "tpcc", "integrationtest", "tiflash")
# Census layers (tools/ab/src/census.rs LAYERS) and the part that runs each.
CENSUS_LAYERS = {
    "workload": "ab",
    "workload-strict": "ab",
    "tpch": "tpch",
    "tpch-fallback": "tpch",
    "tpcc": "tpcc",
    "tpcc-fallback": "tpcc",
    "tpcc-strict": "tpcc",
    "integrationtest": "integrationtest",
    "tiflash-fallback": "tiflash",
    "tiflash-strict": "tiflash",
    "imported-fallback": "ab",
}
CENSUS_COLUMNS = ["layer", "expected", "total", "new_stack", "fallback", "error", "skipped",
                  "new_stack_equal", "negative_control", "status"]
CENSUS_PATHS = ("new_stack", "fallback", "error", "skipped")
CONTROL_OK = "failed as required"
# tidb-ab output directories (results.jsonl) of parts other than `ab`.
RESULT_DIRS = {
    "ab-tpch": "tpch",
    "ab-tpch-fallback": "tpch",
    "ab-tpcc": "tpcc",
    "ab-tpcc-fallback": "tpcc",
    "ab-tpcc-strict": "tpcc",
    "ab-integrationtest": "integrationtest",
    "ab-tiflash-fallback": "tiflash",
    "ab-tiflash-strict": "tiflash",
}
# Accepted integration-test mismatches (tidb-rs bugs with an issue, nondeterministic results),
# keyed by "test:line": not RED, reported as known. --it-expected overrides the path.
IT_EXPECTED = os.path.join(os.path.dirname(os.path.abspath(__file__)), "integrationtest-expected.json")
# Plan stability baseline for tidb-rs (--new-stack=strict) on TPC-H 22, TPC-C and sysbench
# (#856, ROADMAP §7.2 layer 3). --plan-baseline overrides the path.
PLAN_STABILITY_BASELINE = plan_match.DEFAULT_BASELINE
# The imported differential corpus (tools/ab/workloads/imported, #1006) in the ab part: tidb-ab
# out-dirs ab-imported-selfcheck-<workload> (Go against Go) and ab-imported-<workload> (against
# tidb-rs with --new-stack=fallback). Accepted mismatches of the second, per workload and keyed by
# "<template>: <query>": not RED, reported as known. --imported-expected overrides the path.
IMPORTED_EXPECTED = os.path.join(os.path.dirname(os.path.abspath(__file__)), "imported-expected.json")
IMPORTED_DIR = "ab-imported-"
IMPORTED_SELFCHECK_DIR = "ab-imported-selfcheck-"
# The parts that run --new-stack=off and --new-stack=fallback side by side (#612), and where each
# mode's own results are: each mode gets its own status, so that a red fallback round does not
# hide a green off round, or the reverse (#706).
MODE_PARTS = ("sysbench", "faults", "locks", "tpch", "tpcc")
MODES = ("off", "fallback")
MODE_RESULT_DIRS = {
    "ab-tpch": ("tpch", "off"),
    "ab-tpch-fallback": ("tpch", "fallback"),
    "ab-tpcc": ("tpcc", "off"),
    "ab-tpcc-fallback": ("tpcc", "fallback"),
}
MODE_CLASSIFIED = {
    ("tpch", "off"): "tpch-classified.json",
    ("tpch", "fallback"): "tpch-fallback-classified.json",
    ("tpcc", "off"): "tpcc-classified.json",
    ("tpcc", "fallback"): "tpcc-fallback-classified.json",
}
MODE_RAW = {
    ("faults", "off"): "faults-raw.json",
    ("faults", "fallback"): "faults-fallback-raw.json",
    ("locks", "off"): "locks-raw.json",
    ("locks", "fallback"): "locks-fallback-raw.json",
}
CENSUS_MODES = {"tpch": "off", "tpch-fallback": "fallback", "tpcc": "off", "tpcc-fallback": "fallback"}
# tidb-ab's tpcc latency (latency.json) per mode, and the order of the TPC-C transaction types (#722).
TPCC_LATENCY_DIRS = {"off": "ab-tpcc", "fallback": "ab-tpcc-fallback"}
TPCC_TXNS = ("new_order", "payment", "order_status", "delivery", "stock_level")


def it_expected(path=None):
    """{"test:line": {"class", "reason", "issue"?}} from the accepted-mismatches file."""
    path = path or IT_EXPECTED
    if not os.path.exists(path):
        return {}
    with open(path) as f:
        return {k: v for k, v in json.load(f).items() if not k.startswith("_")}


def it_key(r):
    return f"{r.get('template')}:{r.get('line')}"


def imported_expected(path=None):
    """{workload: {"<template>: <query>": {"reason", "issue"?, ...}}} from imported-expected.json."""
    path = path or IMPORTED_EXPECTED
    if not os.path.exists(path):
        return {}
    with open(path) as f:
        return {w: dict(v) for w, v in (json.load(f).get("workloads") or {}).items()}


def imported_key(r):
    return f"{r.get('template')}: {r.get('query')}"


def imported_run(path):
    """("selfcheck" | "fallback", workload) of a file in a tidb-ab out-dir of the imported corpus,
    or None for any other file."""
    d = os.path.basename(os.path.dirname(path))
    if d.startswith(IMPORTED_SELFCHECK_DIR):
        return "selfcheck", d[len(IMPORTED_SELFCHECK_DIR):]
    if d.startswith(IMPORTED_DIR):
        return "fallback", d[len(IMPORTED_DIR):]
    return None


def imported(base, expected=None):
    """Summary of the imported corpus's runs, or None without any: {"fallback": {workload: {"counts":
    Counter of verdicts, "known": [record], "new": [record] (mismatches not in `expected`), "fixed":
    [key] (in `expected`, ran, no longer a mismatch), "not_run": [key] (in `expected`, not run)}},
    "selfcheck": {workload: {"counts", "mismatches": [record]}}}. Mismatch records are
    mismatches.jsonl's (with the diff), or results.jsonl's when that file is missing."""
    expected = expected or {}
    if not base:
        return None
    out = {"fallback": {}, "selfcheck": {}}
    for path in sorted(glob.glob(os.path.join(base, "**", "results.jsonl"), recursive=True)):
        run = imported_run(path)
        if not run:
            continue
        kind, w = run
        rows = read_jsonl(path)
        counts = Counter(r.get("verdict") for r in rows)
        mpath = os.path.join(os.path.dirname(path), "mismatches.jsonl")
        mism = [r for r in (read_jsonl(mpath) if os.path.exists(mpath) else rows) if r.get("verdict") == "mismatch"]
        if kind == "selfcheck":
            out["selfcheck"][w] = {"counts": counts, "mismatches": mism}
            continue
        exp = expected.get(w, {})
        ran = defaultdict(set)
        for r in rows:
            ran[imported_key(r)].add(r.get("verdict"))
        out["fallback"][w] = {
            "counts": counts,
            "known": [r for r in mism if imported_key(r) in exp],
            "new": [r for r in mism if imported_key(r) not in exp],
            "fixed": sorted(k for k in exp if k in ran and "mismatch" not in ran[k]),
            "not_run": sorted(k for k in exp if k not in ran),
        }
    return out if out["fallback"] or out["selfcheck"] else None


def imported_wrong(cur):
    """Why the imported corpus makes the ab part RED: new mismatches against tidb-rs, any
    mismatch of the Go-vs-Go self-check. [] when none."""
    if not cur:
        return []
    out = []
    new = sum(len(v["new"]) for v in cur["fallback"].values())
    if new:
        out.append(f"{new} new mismatches in the imported corpus")
    selfcheck = sum(len(v["mismatches"]) for v in cur["selfcheck"].values())
    if selfcheck:
        out.append(f"{selfcheck} mismatches in the imported corpus's Go-vs-Go self-check")
    return out


def load(base, name):
    """The first `name` under `base` (the parts may sit in one sub-directory per CI job)."""
    if not base:
        return None
    hits = sorted(glob.glob(os.path.join(base, "**", name), recursive=True))
    if not hits:
        return None
    with open(hits[0]) as f:
        return json.load(f)


def pct(n, d):
    return f"{100 * n / d:.1f}%" if d else "—"


def agreement(c):
    """match + both_error over everything but unsupported (statements B could execute)."""
    ran = c["match"] + c["both_error"] + c["mismatch"] + c.get("ruled", 0)
    return ran, c["match"] + c["both_error"]


def executable(classified):
    """Operators B executed at least once (not only `unsupported`)."""
    if not classified:
        return set()
    return {op for op, c in classified["operators"].items() if agreement(c)[0] > 0}


PERF_DROP = 0.15

# Problems found in tidb-ab's .jsonl files, by path: ("truncated", line) for a final line cut off
# without its newline (tidb-ab stopped mid-write, e.g. killed by the integration tests' time
# budget), ("malformed", line, error) for any other line that is not JSON. Both lines are left
# out of every count, and both are reported (section_jsonl_problems): a cut-off file makes its
# part INCOMPLETE, a malformed one RED (#706).
JSONL_PROBLEMS = {}


def read_jsonl(path):
    """The records of one tidb-ab .jsonl file, without the lines JSONL_PROBLEMS records."""
    with open(path) as f:
        text = f.read()
    lines = text.split("\n")
    out = []
    for i, line in enumerate(lines):
        if not line.strip():
            continue
        try:
            out.append(json.loads(line))
        except ValueError as e:
            # Only the last line can lack its newline; anything else is not a cut-off write.
            if JSONL_PROBLEMS.get(path, ("",))[0] == "malformed":
                continue  # the first malformed line is the one reported
            if i == len(lines) - 1:
                JSONL_PROBLEMS[path] = ("truncated", i + 1)
            else:
                JSONL_PROBLEMS[path] = ("malformed", i + 1, str(e))
    return out


def jsonl_owner(path):
    """(part, mode or None) of a tidb-ab output file, by its directory."""
    d = os.path.basename(os.path.dirname(path))
    part, mode = MODE_RESULT_DIRS.get(d, (RESULT_DIRS.get(d, "ab"), None))
    return part, mode


def scan_jsonl(base):
    """Reads every .jsonl under `base` once, so JSONL_PROBLEMS is complete before the verdict."""
    for path in sorted(glob.glob(os.path.join(base, "**", "*.jsonl"), recursive=True)):
        read_jsonl(path)
    # With the separator, so that `run1` does not take the files of `run10`.
    root = os.path.join(os.path.realpath(base), "")
    return {p: v for p, v in JSONL_PROBLEMS.items() if os.path.realpath(p).startswith(root)}


def section_jsonl_problems(base, problems, lines, parts=None):
    """`parts`: the run's parts; a file whose part is not one of them makes the run itself
    INCOMPLETE or RED, and no part is named for it."""
    if not problems:
        return
    lines.append("Results cut off or unreadable (the lines are left out of every count):")
    for path, prob in sorted(problems.items()):
        part, mode = jsonl_owner(path)
        who = f"`{part}`" + (f" (`--new-stack={mode}`)" if mode else "")
        if parts is not None and part not in parts:
            who = f"`{part}` is not a part of this run, so the run"
        rel = os.path.relpath(path, base)
        if prob[0] == "truncated":
            lines.append(f"- `{rel}` line {prob[1]}: the last line is cut off (tidb-ab stopped mid-write); "
                         f"{who} is INCOMPLETE")
        else:
            lines.append(f"- **`{rel}` line {prob[1]}: not JSON** ({prob[2]}); {who} is RED")
    lines.append("")


def wrong_results(base, expected=None):
    """Parts whose raw results show a wrong result, whatever their status says. Integration-test
    mismatches listed in `expected` (it_expected()) do not count."""
    expected = expected or {}
    out = {}
    # Counted from tidb-ab's results.jsonl themselves, not from the classified summary (which
    # a failed classify.py would leave out). ab-tpch/ belongs to the tpch part,
    # ab-integrationtest/ to the integrationtest part. The imported corpus's runs are judged by
    # imported_wrong() against imported-expected.json instead.
    for path in glob.glob(os.path.join(base, "**", "results.jsonl"), recursive=True):
        if imported_run(path):
            continue
        part = RESULT_DIRS.get(os.path.basename(os.path.dirname(path)), "ab")
        rows = read_jsonl(path)
        n = sum(1 for r in rows if r.get("verdict") == "mismatch"
                and not (part == "integrationtest" and it_key(r) in expected))
        if n:
            prev = int(out.get(part, "0 ").split()[0])
            out[part] = f"{prev + n} mismatches"
    # The classified summary too, in case only it survived.
    for part, name in (("ab", "ab-classified.json"),
                       ("ab", "ab-strict-classified.json"),
                       ("tpch", "tpch-classified.json"),
                       ("tpch", "tpch-fallback-classified.json"),
                       ("tpcc", "tpcc-classified.json"),
                       ("tpcc", "tpcc-fallback-classified.json"),
                       ("tpcc", "tpcc-strict-classified.json")):
        c = load(base, name)
        if part not in out and c and c["totals"].get("mismatch", 0) > 0:
            out[part] = f"{c['totals']['mismatch']} mismatches"
    fault_wrong, fault_new = 0, 0
    for name in ("faults-raw.json", "faults-fallback-raw.json"):
        f = load(base, name)
        if f:
            fault_wrong += sum(v["wrong"] for r in f.get("results", []) for side in r.get("summary", {}).values()
                               for v in side.values())
            fault_new += len(f.get("new_inconsistencies", []))
    if fault_wrong or fault_new:
        out["faults"] = f"{fault_wrong} wrong results, {fault_new} new inconsistencies"
    for name in ("locks-raw.json", "locks-fallback-raw.json"):
        locks = load(base, name)
        if locks and any(not r.get("same", True) for r in locks):
            out["locks"] = "lock cases that differ"
            break
    metrics = load(base, "metrics-raw.json")
    if metrics and metrics.get("new_differences"):
        out["metrics"] = f"{len(metrics['new_differences'])} new metric differences"
    return out


def faults_wrong(raw):
    """(wrong results, new inconsistencies) of one tools/ab/faults run."""
    wrong = sum(v["wrong"] for r in raw.get("results", []) for side in r.get("summary", {}).values()
                for v in side.values())
    return wrong, len(raw.get("new_inconsistencies", []))


def mode_wrong(base):
    """{(part, mode): why} for the side-by-side parts: the wrong results of each mode's round on
    its own (#706), from the same raw results wrong_results() reads."""
    out = {}
    if not base:
        return out
    for path in glob.glob(os.path.join(base, "**", "results.jsonl"), recursive=True):
        key = MODE_RESULT_DIRS.get(os.path.basename(os.path.dirname(path)))
        if not key:
            continue
        n = sum(1 for r in read_jsonl(path) if r.get("verdict") == "mismatch")
        if n:
            out[key] = f"{n} mismatches"
    for key, name in MODE_CLASSIFIED.items():
        c = load(base, name)
        if key not in out and c and c["totals"].get("mismatch", 0) > 0:
            out[key] = f"{c['totals']['mismatch']} mismatches"
    for key, name in MODE_RAW.items():
        raw = load(base, name)
        if not raw:
            continue
        if key[0] == "faults":
            wrong, new = faults_wrong(raw)
            if wrong or new:
                out[key] = f"{wrong} wrong results, {new} new inconsistencies"
        elif any(not r.get("same", True) for r in raw):
            out[key] = "lock cases that differ"
    return out


def mode_status(base, expected, wrong, census_problems):
    """{part: {mode: status}} of the side-by-side parts whose JSON says how each mode went
    ("modes", written by tools/weekly/run.sh; earlier runs have none), with each mode's own wrong
    results (mode_wrong()) and census problems on top."""
    out = {}
    for p in MODE_PARTS:
        if p not in expected:
            continue
        modes = (load(base, f"{p}.json") or {}).get("modes")
        if isinstance(modes, dict):
            out[p] = {m: modes.get(m, "missing") for m in MODES}
    for (p, m) in wrong:
        if p in out:
            out[p][m] = "fail"
    for layer, _ in census_problems:
        p, m = CENSUS_LAYERS.get(layer), CENSUS_MODES.get(layer)
        if m and p in out:
            out[p][m] = "fail"
    return out


def mode_verdicts(modes):
    """{mode: (verdict, [parts])}: RED when a part failed in that mode, INCOMPLETE when one did
    not run fully, else ok; one per mode, so neither hides the other."""
    out = {}
    for m in MODES:
        fails = [p for p, ms in modes.items() if ms[m] == "fail"]
        short = [p for p, ms in modes.items() if ms[m] in ("incomplete", "missing")]
        out[m] = ("RED", fails) if fails else (("INCOMPLETE", short) if short else ("ok", []))
    return out


def integration(base, expected=None):
    """Summary of the integrationtest part from tidb-ab's ab-integrationtest/results.jsonl:
    {"totals": {verdict: n}, "tests": {test: {verdict: n}}, "reasons": Counter (unsupported),
    "errors": Counter (b_error), "mismatches": [record] (not in `expected`), "known": [record]
    (in `expected`), "fixed": [(key, verdict)] (in `expected`, not class "nondeterministic", ran on
    tidb-rs, no longer a mismatch), "matched_nondeterministic": [key] (the same for the entries of
    class "nondeterministic": a matching run says nothing, the entry stays; #1046),
    "rejected": Counter (normalized session statements tidb-rs rejected: `b_set_rejected` records
    and `USE` counted as b_error), "causes": Counter (normalized causing statement -> reads
    skipped as "session diverged"), "a_only": Counter (the same for statements that ran on A only:
    a session binding, which hides the plan-source reads after it), "settings": Counter (the same
    for reads skipped as "rejected setting in effect" or "privileges diverged", HARNESS_SKIP_KINDS,
    #749)}, or None when there is none.
    Per test, "skipped" counts the reads skipped as "session diverged" and "skipped_setting"
    those skipped for HARNESS_SKIP_KINDS."""
    expected = expected or {}
    if not base:
        return None
    hits = sorted(glob.glob(os.path.join(base, "**", "ab-integrationtest", "results.jsonl"), recursive=True))
    if not hits:
        return None
    totals, tests, reasons, errors, mismatches, known = Counter(), defaultdict(Counter), Counter(), Counter(), [], []
    ran, rejected, causes, a_only, settings = {}, Counter(), Counter(), Counter(), Counter()
    for r in read_jsonl(hits[0]):
        v = r.get("verdict", "?")
        if v == "skipped" and r.get("kind") in HARNESS_SKIP_KINDS:
            v = "skipped_setting"
            settings[norm_sql((r.get("cause") or {}).get("sql") or r.get("kind"))] += 1
        totals[v] += 1
        tests[r.get("template", "?")][v] += 1
        if v in SENT:
            ran[it_key(r)] = v
        if v == "b_set_rejected" or (v == "b_error" and r.get("kind") == "use rejected"):
            rejected[norm_sql(r.get("query", ""))] += 1
        elif v == "skipped":
            cause = r.get("cause") or {}
            # A session binding ran on A only (a write B never runs): not a rejection.
            target = a_only if cause.get("var") == A_ONLY_CAUSE else causes
            target[norm_sql(cause.get("sql", "?"))] += 1
        if v == "unsupported":
            reasons[reason(r.get("detail") or r.get("kind") or "")] += 1
        elif v == "b_error":
            errors[f"{r.get('kind', '')}: {reason(r.get('detail') or '')}"] += 1
        elif v == "mismatch":
            (known if it_key(r) in expected else mismatches).append(r)
    # Fixed: the statement ran on tidb-rs this time and did not mismatch (not merely skipped).
    # A nondeterministic entry that matched this time is no news (it varies between runs): it is
    # counted apart, so that nobody removes it (#1046).
    seen = {it_key(r) for r in known}
    matched = sorted((k, ran[k]) for k in expected if k in ran and k not in seen)
    fixed = [(k, v) for k, v in matched if expected[k].get("class") != "nondeterministic"]
    matched_nondeterministic = [k for k, _ in matched if expected[k].get("class") == "nondeterministic"]
    return {"totals": totals, "tests": tests, "reasons": reasons, "errors": errors,
            "mismatches": mismatches, "known": known, "fixed": fixed,
            "matched_nondeterministic": matched_nondeterministic, "rejected": rejected,
            "causes": causes, "a_only": a_only, "settings": settings,
            # Results written before ab recorded rejected session statements have none; every
            # real run has some (the tests set plan variables tidb-rs does not know).
            "records_rejected": bool(rejected)}


# The `cause.var` of a read skipped after a statement that ran on A only, not one tidb-rs
# rejected (tools/ab/src/integration.rs SESSION_BINDING).
A_ONLY_CAUSE = "session binding"

# The `kind`s of reads skipped because Go's and tidb-rs's state differ by construction (#749),
# counted apart from "session diverged" (tools/ab/src/integration.rs): REJECTED_SETTING, a read
# that shows a plan (EXPLAIN) or a plan-only variable while a setting of it that tidb-rs
# rejected is in effect; PRIVILEGES_DIVERGED, a read by an account whose privilege rows were
# written directly with no FLUSH PRIVILEGES since (Go's cache predates the write);
# INSTANCE_SET, a read of an INSTANCE-scope variable a SET GLOBAL changed on A only.
HARNESS_SKIP_KINDS = ("rejected setting in effect", "privileges diverged",
                      "instance variable set on A")

# results.jsonl verdicts of reads sent to tidb-rs (the others: "b_set_rejected", a session
# statement tidb-rs rejected; "skipped", a read not sent because the session diverged).
SENT = ("match", "mismatch", "ruled", "unsupported", "b_error")


def norm_sql(sql):
    """A statement to group by: lower case, single spaces, no trailing semicolon."""
    return " ".join(sql.split()).rstrip(";").strip().lower()[:120]


def sent(c):
    """Reads sent to tidb-rs among verdict counts `c` (b_error includes a rejected USE)."""
    return sum(c[v] for v in SENT)


def reason(detail):
    """An unsupported message without its specifics, to group by: tidb-rs's 1235 text
    ("This version of TiDB doesn't yet support '<what>'") reduced to <what>, with quoted
    table / column names and AST node numbers (`ExplainStmt#11`) taken out."""
    m = re.fullmatch(r"This version of TiDB doesn't yet support '(.*)'", detail.strip(), re.S)
    d = m.group(1) if m else detail
    d = re.sub(r"'[^']*'|`[^`]*`", "?", d)
    d = re.sub(r"#\d+", "", d)
    return " ".join(d.split())[:120] or "(no message)"


def it_growth(cur, prev, verdict):
    """(previous, current) counts of `verdict` over the tests both runs ran, or None."""
    if not cur or not prev:
        return None
    common = set(cur["tests"]) & set(prev["tests"])
    if not common:
        return None
    return (sum(prev["tests"][t][verdict] for t in common),
            sum(cur["tests"][t][verdict] for t in common))


def it_unsupported_growth(cur, prev):
    return it_growth(cur, prev, "unsupported")


def it_diverged_growth(cur, prev):
    """Reads skipped as "session diverged" (tidb-rs rejected a result-affecting session
    statement), over the tests both runs ran: more means tidb-rs answers fewer of them. None
    when the previous run's results do not record them."""
    if not prev or not prev.get("records_rejected"):
        return None
    return it_growth(cur, prev, "skipped")


# The VS1 shapes (specs/VS1-vertical-slice/plan.md §1.1), by the Go plan's operators.
VS1_OPERATORS = ("Point_Get", "TableReader", "TableFullScan", "TableRangeScan", "Selection",
                 "Projection", "Limit", "Sort", "TopN", "TableDual")
ROUTE_RE = re.compile(r'^tidbrs_route_total\{(.*)\}\s+([0-9.e+]+)\s*$')
BLOCK_RE = re.compile(r"blocked-by:([A-Za-z0-9.]+)")


def routes_from(base, filename):
    """tidbrs_route_total from `filename` under `base`: {(engine, reason): n}, or None."""
    if not base:
        return None
    hits = sorted(glob.glob(os.path.join(base, "**", filename), recursive=True))
    if not hits:
        return None
    out = Counter()
    with open(hits[0]) as f:
        for line in f:
            m = ROUTE_RE.match(line.strip())
            if not m:
                continue
            labels = dict(re.findall(r'(\w+)="([^"]*)"', m.group(1)))
            out[(labels.get("engine", "?"), labels.get("reason", "?"))] += int(float(m.group(2)))
    return out


def strict_routes(base):
    """tidbrs_route_total of the ab strict tidb-rs (ab-strict-routes.txt)."""
    return routes_from(base, "ab-strict-routes.txt")


def tpcc_strict_routes(base):
    """tidbrs_route_total of the tpcc strict tidb-rs (tpcc-strict-routes.txt)."""
    return routes_from(base, "tpcc-strict-routes.txt")


def strict_new_per_workload(base):
    """{workload: statements the new stack ran} of the strict round (ab-strict-new.tsv), or
    None when there is none."""
    if not base:
        return None
    hits = sorted(glob.glob(os.path.join(base, "**", "ab-strict-new.tsv"), recursive=True))
    if not hits:
        return None
    with open(hits[0]) as f:
        rows = [line.rstrip("\n").split("\t") for line in f if line.strip()]
    return {w: int(n) for w, n in rows[1:]}


def engine_total(routes, engine):
    return sum(n for (e, _), n in routes.items() if e == engine)


def new_stack_executed(routes):
    """Statements the new stack ran (engine="new", answered or with a Go-ported error)."""
    return sum(n for (engine, _), n in routes.items() if engine == "new") if routes is not None else None


def blocks_from(base, dir_glob):
    """Counter of the boundary-stub blocks named by 1235 answers in `<dir_glob>/unsupported.jsonl`."""
    out = Counter()
    if not base:
        return out
    for path in glob.glob(os.path.join(base, "**", dir_glob, "unsupported.jsonl"), recursive=True):
        for r in read_jsonl(path):
            msg = ((r.get("b") or {}).get("error") or {}).get("message", "")
            m = BLOCK_RE.search(msg)
            out[m.group(1) if m else "(not a boundary stub)"] += 1
    return out


def strict_blocks(base):
    """Counter of the boundary-stub blocks named by the ab strict round's 1235 answers."""
    return blocks_from(base, "ab-strict-*")


def tpcc_strict_blocks(base):
    """Counter of the boundary-stub blocks named by the tpcc strict round's 1235 answers."""
    return blocks_from(base, "ab-tpcc-strict")


def regressions(cur_ab, prev_ab, cur_sb, prev_sb, cur_tpch=None, prev_tpch=None, cur_it=None, prev_it=None,
                cur_new=None, prev_new=None, cur_tpch_fb=None, prev_tpch_fb=None,
                cur_tpcc=None, prev_tpcc=None, cur_tpcc_fb=None, prev_tpcc_fb=None,
                cur_tpcc_strict=None, prev_tpcc_strict=None):
    """What got worse against the previous run (each a short line). `cur_new` / `prev_new`:
    statements the new stack ran per workload of the strict round (compared only over the
    workloads both runs ran)."""
    out = []
    for w in sorted(set(cur_new or {}) & set(prev_new or {})):
        if cur_new[w] < prev_new[w]:
            out.append(f"new stack (VS1, strict round), workload `{w}`: statements executed down by "
                       f"{prev_new[w] - cur_new[w]} ({prev_new[w]} → {cur_new[w]})")
    g = it_unsupported_growth(cur_it, prev_it)
    if g and g[1] > g[0]:
        out.append(f"integration tests: `unsupported` statements up by {g[1] - g[0]} ({g[0]} → {g[1]})")
    g = it_diverged_growth(cur_it, prev_it)
    if g and g[1] > g[0]:
        out.append(f"integration tests: reads skipped as `session diverged` up by {g[1] - g[0]} "
                   f"({g[0]} → {g[1]})")
    for label, cur_t, prev_t in (("TPC-H", cur_tpch, prev_tpch),
                                 ("TPC-H (fallback)", cur_tpch_fb, prev_tpch_fb)):
        if cur_t and prev_t:
            lost = sorted((q for q, r in prev_t.items() if r.get("b_ms") is not None
                           and cur_t.get(q, {}).get("b_ms") is None), key=lambda q: int(q[1:]))
            if lost:
                out.append(f"{label} queries no longer executable on tidb-rs: " + ", ".join(lost))
    if cur_ab and prev_ab:
        lost = executable(prev_ab) - executable(cur_ab)
        if lost:
            out.append("operators no longer executable on tidb-rs: " + ", ".join(f"`{o}`" for o in sorted(lost)))
        du = cur_ab["totals"]["unsupported"] - prev_ab["totals"]["unsupported"]
        if du > 0:
            out.append(f"`unsupported` statements up by {du} ({prev_ab['totals']['unsupported']} → "
                       f"{cur_ab['totals']['unsupported']})")
    for label, cur_c, prev_c, check_ops in (
        ("TPC-C (off)", cur_tpcc, prev_tpcc, True),
        ("TPC-C (fallback)", cur_tpcc_fb, prev_tpcc_fb, True),
        ("TPC-C (strict)", cur_tpcc_strict, prev_tpcc_strict, False),
    ):
        if cur_c and prev_c:
            if check_ops:
                lost = executable(prev_c) - executable(cur_c)
                if lost:
                    out.append(f"{label} operators no longer executable on tidb-rs: "
                               + ", ".join(f"`{o}`" for o in sorted(lost)))
            du = cur_c["totals"]["unsupported"] - prev_c["totals"]["unsupported"]
            if du > 0:
                out.append(f"{label}: `unsupported` statements up by {du} "
                           f"({prev_c['totals']['unsupported']} → {cur_c['totals']['unsupported']})")
    for key, label in (("results", ""), ("fallback_results", " (fallback)")):
        if cur_sb and prev_sb and key in cur_sb and key in prev_sb:
            for w, rows in cur_sb[key].items():
                for t in rows:
                    r, p = ratio(rows, t), ratio(prev_sb[key].get(w, {}), t)
                    if r and p and r < p * (1 - PERF_DROP):
                        out.append(f"{w}{label} {t} threads: B/A {p:.2f} → {r:.2f} (more than {PERF_DROP:.0%} lower)")
    return out


def run_name(base, run_id=None):
    """How the report names an earlier run: the title and verdict of its report.md (and the
    workflow run id), e.g. "tidb-rs weekly build 2026-W47 (2026-11-20), REGRESSED, run 123"."""
    if not base:
        return None
    title, verdict = None, None
    paths = [os.path.join(base, "report.md")] + sorted(glob.glob(os.path.join(base, "**", "report.md"),
                                                                recursive=True))
    for path in paths:
        if os.path.isfile(path):
            with open(path) as f:
                for line in f:
                    m = re.match(r"\*\*([A-Z]+)\*\*", line)
                    if m and verdict is None:
                        verdict = m.group(1)
                    if line.startswith("# ") and title is None:
                        title = line[2:].strip()
                    if title and verdict:
                        break
            break
    parts = [title or "an earlier run", verdict, f"run {run_id}" if run_id else None]
    return ", ".join(p for p in parts if p)


def run_verdict(base):
    """The verdict of an earlier run's report.md (RED, REGRESSED, ...), or None."""
    path = os.path.join(base, "report.md") if base else ""
    if not os.path.isfile(path):
        hits = sorted(glob.glob(os.path.join(base, "**", "report.md"), recursive=True)) if base else []
        if not hits:
            return None
        path = hits[0]
    with open(path) as f:
        m = re.match(r"\*\*([A-Z]+)\*\*", f.readline())
    return m.group(1) if m else None


def turned_red_notice(title, status, wrong, prev_name, modes=None, other=None):
    """The short #54 notice for a run that turned RED (the workflow adds the run's link). A
    side-by-side part names the modes that failed (#706). `other`: what failed outside the
    run's parts (an unreadable results file no part of the run owns)."""
    modes = modes or {}

    def name(p):
        failed = [m for m, s in modes.get(p, {}).items() if s == "fail"]
        return f"`{p}`" + (" (" + ", ".join(f"`--new-stack={m}`" for m in failed) + ")" if failed else "")

    failing = [p for p, s in status.items() if s == "fail"]
    wrong = {p: why for p, why in wrong.items() if p in status}
    lines = [f"**RED**: {title} turned red"
             + (f" (the last run, {prev_name}, was not)." if prev_name else " (no earlier run to compare with)."),
             "",
             "Failing parts: " + (", ".join(name(p) for p in failing) or "none") + "."]
    lines += [f"- `{p}`: {why}" for p, why in sorted(wrong.items())]
    lines += [f"- {why}" for why in other or []]
    lines += ["", "The full report is in the run's summary and its results artifact."]
    return "\n".join(lines) + "\n"


def section_ab(cur, prev, lines):
    lines.append("## Result comparison (tools/ab)\n")
    if not cur:
        lines.append("_Not run._\n")
        return
    t = cur["totals"]
    ran, agree = agreement(t)
    lines.append(
        f"{cur['statements']} statements: {t['match']} match, {t['mismatch']} **mismatch**, "
        f"{t['both_error']} both error, {t['unsupported']} unsupported on tidb-rs. "
        f"Agreement on what tidb-rs executed: **{pct(agree, ran)}**.\n"
    )
    new_ops = executable(cur) - executable(prev)
    lost_ops = executable(prev) - executable(cur)
    if prev:
        lines.append(
            "Newly executable operators since the last run: "
            + (", ".join(f"`{o}`" for o in sorted(new_ops)) if new_ops else "none")
            + ". No longer executable: "
            + (", ".join(f"**`{o}`**" for o in sorted(lost_ops)) if lost_ops else "none")
            + ".\n"
        )
    lines.append("| operator (Go plan) | statements | agreement | mismatch | unsupported | change |")
    lines.append("|---|---|---|---|---|---|")
    for op, c in cur["operators"].items():
        ran, agree = agreement(c)
        total = ran + c["unsupported"]
        change = ""
        if prev and op in prev["operators"]:
            pr, pa = agreement(prev["operators"][op])
            if pr and ran:
                d = 100 * agree / ran - 100 * pa / pr
                change = f"{d:+.1f} pt" if abs(d) >= 0.05 else "="
        elif prev:
            change = "new"
        lines.append(f"| `{op}` | {total} | {pct(agree, ran)} | {c['mismatch']} | {c['unsupported']} | {change} |")
    lines.append("")


def section_imported(cur, lines):
    """The imported differential corpus (tools/ab/workloads/imported, #1006) in the ab part."""
    lines.append("## Imported corpus (tools/ab/workloads/imported)\n")
    if not cur:
        lines.append("_Not run._\n")
        return
    lines.append("Go TiDB against itself first (the harness self-check: every statement must agree), then "
                 "against tidb-rs with `--new-stack=fallback`; mismatches listed in "
                 "tools/weekly/imported-expected.json are known, any other is RED.\n")
    lines.append("| workload | self-check agree / compared | compared | match | both error | mismatch known | "
                 "mismatch **new** | ruled | unsupported |")
    lines.append("|---|---|---|---|---|---|---|---|---|")
    for w in sorted(set(cur["fallback"]) | set(cur["selfcheck"])):
        sc = cur["selfcheck"].get(w)
        sc_cell = "not run"
        if sc:
            c = sc["counts"]
            sc_cell = f"{c['match'] + c['both_error']} / {sum(c.values())}"
        fb = cur["fallback"].get(w)
        if fb:
            c = fb["counts"]
            lines.append(f"| {w} | {sc_cell} | {sum(c.values())} | {c['match']} | {c['both_error']} | "
                         f"{len(fb['known'])} | {len(fb['new'])} | {c['ruled']} | {c['unsupported']} |")
        else:
            lines.append(f"| {w} | {sc_cell} | not run | | | | | | |")
    lines.append("")

    def show(title, records, limit=20):
        if not records:
            return
        lines.append(f"{title}:\n")
        for r in records[:limit]:
            q = " ".join(str(r.get("query", "")).split())[:100].replace("|", "/")
            diff = " ".join(str((r.get("diff") or [""])[0]).split())[:100].replace("|", "/")
            lines.append(f"- `{r.get('template')}` [{r.get('protocol')}] `{q}`" + (f": {diff}" if diff else ""))
        if len(records) > limit:
            lines.append(f"- … {len(records) - limit} more (mismatches.jsonl)")
        lines.append("")

    show("**Self-check mismatches** (Go against Go; drop the statement in the importer's excluded.tsv)",
         [r for w in sorted(cur["selfcheck"]) for r in cur["selfcheck"][w]["mismatches"]])
    show("**New mismatches**", [r for w in sorted(cur["fallback"]) for r in cur["fallback"][w]["new"]])
    fixed = [f"`{w}` `{k}`" for w in sorted(cur["fallback"]) for k in cur["fallback"][w]["fixed"]]
    if fixed:
        lines.append("Fixed, remove from imported-expected.json: " + ", ".join(fixed[:20])
                     + (f", … {len(fixed) - 20} more" if len(fixed) > 20 else "") + ".\n")
    not_run = [f"`{w}` `{k}`" for w in sorted(cur["fallback"]) for k in cur["fallback"][w]["not_run"]]
    if not_run:
        lines.append("Not run any more, remove from imported-expected.json: " + ", ".join(not_run[:20])
                     + (f", … {len(not_run) - 20} more" if len(not_run) > 20 else "") + ".\n")


def section_new_stack(cur, routes, prev_routes, blocks, ab_status, lines, cur_new=None, prev_new=None):
    """The VS1 strict round (run.sh ab): what the new stack runs and why the rest falls back."""
    lines.append("## New stack (`--new-stack=strict`)\n")
    lines.append(
        "The tidb-ab workloads again, against a second tidb-rs started with `--new-stack=strict` "
        "(specs/VS1-vertical-slice/plan.md §4.3, §7.2): VS1-shaped SELECTs run on the new stack, a "
        "boundary stub answers 1235 (`unsupported` here, expected, never a failure), everything else "
        "runs on the PoC. A mismatch is a wrong result like any other.\n")
    if (ab_status or {}).get("strict") == "incomplete":
        lines.append("**The strict round did not run fully.**\n")
    if routes is None and not cur:
        lines.append("_Not run._\n")
        return
    if routes is not None:
        now, before = new_stack_executed(routes), new_stack_executed(prev_routes)
        total = sum(routes.values())
        lines.append(
            f"Statements routed: {total}; on the new stack: **{now}**"
            + (f" (last run: {before})" if before is not None else "")
            + f"; on the PoC: {engine_total(routes, 'poc')}; answered 1235 without running "
            f"anywhere (`none`): {engine_total(routes, 'none')}.\n")
        lines.append("| engine | reason | statements |")
        lines.append("|---|---|---|")
        for (engine, reason), n in sorted(routes.items(), key=lambda kv: (kv[0][0], -kv[1], kv[0][1])):
            lines.append(f"| {engine} | {reason} | {n} |")
        lines.append("")
    if cur_new:
        lines.append("| workload | on the new stack | last run |")
        lines.append("|---|---|---|")
        for w, n in sorted(cur_new.items()):
            p = (prev_new or {}).get(w)
            lines.append(f"| {w} | {n} | {'—' if p is None else p} |")
        lines.append("")
    if blocks:
        lines.append("| boundary stub hit (1235 answers) | statements |")
        lines.append("|---|---|")
        for block, n in blocks.most_common(15):
            lines.append(f"| `{block}` | {n} |")
        lines.append("")
    if cur:
        lines.append("| VS1 operator (Go plan) | statements | agreement on what ran | mismatch | unsupported |")
        lines.append("|---|---|---|---|---|")
        for op in VS1_OPERATORS:
            c = cur["operators"].get(op)
            if not c:
                continue
            ran, agree = agreement(c)
            lines.append(f"| `{op}` | {ran + c['unsupported']} | {pct(agree, ran)} | {c['mismatch']} | "
                         f"{c['unsupported']} |")
        lines.append("")


def ratio(rows, t):
    try:
        return float(rows[t]["B"]["qps"]) / float(rows[t]["A"]["qps"])
    except (KeyError, ValueError, ZeroDivisionError):
        return None


def section_sysbench(cur, prev, lines):
    lines.append("## Performance (sysbench, B/A QPS)\n")
    if not cur or "results" not in cur:
        lines.append("_Not run._\n")
        return
    fb = cur.get("fallback_results")
    prev_fb = prev.get("fallback_results") if prev else None
    if fb:
        lines.append("| workload | threads | Go TiDB QPS | off QPS | off B/A | fallback QPS | fallback B/A | last run (off / fallback) |")
        lines.append("|---|---|---|---|---|---|---|---|")
        for w, rows in cur["results"].items():
            fb_rows = fb.get(w, {})
            for t in sorted(rows, key=int):
                r = ratio(rows, t)
                rf = ratio(fb_rows, t)
                p = ratio(prev["results"].get(w, {}), t) if prev and "results" in prev else None
                pf = ratio(prev_fb.get(w, {}), t) if prev_fb else None
                last = f"{f'{p:.2f}' if p else '—'} / {f'{pf:.2f}' if pf else '—'}"
                lines.append(
                    f"| {w} | {t} | {rows[t].get('A', {}).get('qps', '—')} | "
                    f"{rows[t].get('B', {}).get('qps', '—')} | {f'{r:.2f}' if r else '—'} | "
                    f"{fb_rows.get(t, {}).get('B', {}).get('qps', '—')} | {f'{rf:.2f}' if rf else '—'} | {last} |"
                )
        lines.append("")
        return
    lines.append("| workload | threads | Go TiDB QPS | tidb-rs QPS | B/A | last run |")
    lines.append("|---|---|---|---|---|---|")
    for w, rows in cur["results"].items():
        for t in sorted(rows, key=int):
            r = ratio(rows, t)
            p = ratio(prev["results"].get(w, {}), t) if prev and "results" in prev else None
            lines.append(
                f"| {w} | {t} | {rows[t].get('A', {}).get('qps', '—')} | {rows[t].get('B', {}).get('qps', '—')} | "
                f"{f'{r:.2f}' if r else '—'} | {f'{p:.2f}' if p else '—'} |"
            )
    lines.append("")


def percentile(values, q):
    """The nearest-rank q-quantile of `values`, or None when there are none."""
    v = sorted(values)
    return v[max(0, math.ceil(q * len(v)) - 1)] if v else None


def fmt_ms(v):
    return "—" if v is None else (f"{v:.0f}" if v >= 100 else f"{v:.2f}")


def p50_p99(values):
    return f"{fmt_ms(percentile(values, 0.50))} / {fmt_ms(percentile(values, 0.99))}"


def cpu_by_mode(base, part):
    """{mode: {"go": s, "tidb-rs": s}}: each server's CPU seconds over each mode's round, from the
    start and end marks in <part>-cpu.tsv (tools/weekly/run.sh)."""
    if not base:
        return {}
    hits = sorted(glob.glob(os.path.join(base, "**", f"{part}-cpu.tsv"), recursive=True))
    if not hits:
        return {}
    marks = {}
    with open(hits[0]) as f:
        for line in f:
            cols = line.rstrip("\n").split("\t")
            if len(cols) != 4:
                continue
            try:
                marks[(cols[0], cols[1], cols[2])] = float(cols[3])
            except ValueError:
                continue
    out = defaultdict(dict)
    for (mode, server, when), v in marks.items():
        if when == "end" and (mode, server, "start") in marks:
            out[mode][server] = max(0.0, v - marks[(mode, server, "start")])
    return out


def tpcc_latency(base, mode):
    """tidb-ab's latency.json of the tpcc round in `mode` (#722), or None when there is none."""
    if not base:
        return None
    hits = sorted(glob.glob(os.path.join(base, "**", TPCC_LATENCY_DIRS[mode], "latency.json"), recursive=True))
    if not hits:
        return None
    try:
        with open(hits[0]) as f:
            doc = json.load(f)
    except (OSError, ValueError):
        return None
    return doc if isinstance(doc, dict) and isinstance(doc.get("groups"), dict) else None


def tpcc_txns(lat):
    """The (transaction type, {side: stats}) of a latency.json, in TPC-C's order."""
    groups = lat.get("groups", {})
    order = {t: i for i, t in enumerate(TPCC_TXNS)}
    return sorted(groups.items(), key=lambda kv: (order.get(kv[0], len(order)), kv[0]))


def pp(side):
    """p50 / p99 of one side, as sysbench.json and latency.json give them (ms, as text)."""
    return f"{side.get('p50_ms', '—')} / {side.get('p99_ms', '—')}"


def mode_cells(base, part, mode):
    """(results, latency, fell back) cells of one part's round in one mode."""
    sfx = "" if mode == "off" else "-fallback"
    results, latency = "—", "not timed"
    if part == "sysbench":
        sb = load(base, "sysbench.json") or {}
        res = sb.get("results" if mode == "off" else "fallback_results") or {}
        def errors(side):
            v = str(side.get("errors") or "0")
            return int(v) if v.isdigit() else 0

        errs = {x: sum(errors(by_side.get(x, {})) for rows in res.values() for by_side in rows.values())
                for x in "AB"}
        if res:
            results = f"no result comparison; errors Go / tidb-rs: {errs['A']} / {errs['B']}"
        cells = []
        for w, rows in res.items():
            for t in sorted(rows, key=int):
                cells.append(f"{w.replace('oltp_', '')} t{t}: {pp(rows[t].get('A', {}))} → "
                             f"{pp(rows[t].get('B', {}))}")
        if cells:
            latency = "<br>".join(cells)
    elif part in ("tpch", "tpcc"):
        c = load(base, MODE_CLASSIFIED[(part, mode)])
        if c:
            t = c["totals"]
            # Every verdict, so that the numbers add up to the statements compared.
            results = (f"{t['match']} match, {t['mismatch']} mismatch, {t.get('ruled', 0)} ruled, "
                       f"{t.get('both_error', 0)} both error, {t['unsupported']} unsupported")
        if part == "tpcc":
            lat = tpcc_latency(base, mode)
            if lat is None:
                latency = "not recorded"
            else:
                cells = [f"{txn}: {pp(sides.get('A', {}))} → {pp(sides.get('B', {}))}"
                         for txn, sides in tpcc_txns(lat)]
                latency = "<br>".join(cells) or "none timed"
        if part == "tpch":
            times = load(base, f"tpch{sfx}-time.json") or {}
            if times:
                a = [r["a_ms"] for r in times.values() if r.get("a_ms") is not None]
                b = [r["b_ms"] for r in times.values() if r.get("b_ms") is not None]
                latency = f"{p50_p99(a)} → {p50_p99(b)}"
    elif part == "faults":
        raw = load(base, MODE_RAW[(part, mode)])
        if raw:
            wrong, new = faults_wrong(raw)
            results = f"{wrong} wrong results, {new} new inconsistencies"
    elif part == "locks":
        raw = load(base, MODE_RAW[(part, mode)])
        if raw is not None:
            results = f"{sum(1 for r in raw if r.get('same', True))} / {len(raw)} lock cases the same"
    if mode == "off":
        fell = "— (all on the PoC)"
    else:
        routes = routes_from(base, f"{part}-fallback-routes.txt")
        if routes:
            poc, total = engine_total(routes, "poc"), sum(routes.values())
            fell = f"{pct(poc, total)} ({poc} / {total})"
        else:
            fell = "not recorded"
    return results, latency, fell


def section_modes(base, expected, modes, lines):
    """`--new-stack=off` and `--new-stack=fallback` side by side, per suite (#612, #706)."""
    parts = [p for p in MODE_PARTS if p in expected]
    if not parts:
        return
    lines.append("## `--new-stack=off` and `--new-stack=fallback` side by side\n")
    lines.append("Each suite runs once per mode against the same Go TiDB, and each mode has its own status: "
                 "a red round does not make the other mode red. Latency: p50 / p99 in ms, Go TiDB → tidb-rs "
                 "(sysbench: per event, from sysbench's histogram, per workload and thread count; TPC-H: over "
                 "the per-query times; TPC-C: per statement, text and prepared, per transaction type, in "
                 "sysbench's histogram, over the statements both sides answered). CPU: each server's "
                 "`process_cpu_seconds_total` over the mode's round. Fell back: statements the fallback "
                 "tidb-rs ran on the PoC, of all it routed (`tidbrs_route_total`).\n")
    lines.append("| suite | mode | status | results | latency p50 / p99 (ms) | CPU s, Go / tidb-rs | fell back to the PoC |")
    lines.append("|---|---|---|---|---|---|---|")
    icon = {"ok": "ok", "fail": "**FAIL**", "incomplete": "**INCOMPLETE**", "missing": "**MISSING**"}
    for p in parts:
        cpu = cpu_by_mode(base, p)
        for m in MODES:
            st = modes.get(p, {}).get(m)
            results, latency, fell = mode_cells(base, p, m)
            c = cpu.get(m, {})
            cpu_cell = (f"{c['go']:.1f} / {c['tidb-rs']:.1f}" if "go" in c and "tidb-rs" in c
                        else "not recorded")
            lines.append(f"| {p} | `{m}` | {icon.get(st, st) if st else '—'} | {results} | {latency} | "
                         f"{cpu_cell} | {fell} |")
    lines.append("")


def _faults_table(raw, lines):
    lines.append("| scenario | wrong results | errors Go / tidb-rs | longest stall Go / tidb-rs |")
    lines.append("|---|---|---|---|")
    for r in raw["results"]:
        if "summary" not in r:
            lines.append(f"| {r['scenario']} | **skipped**: {r.get('skipped', '')} | | |")
            continue
        s = r["summary"]
        wrong = sum(v["wrong"] for side in s.values() for v in side.values())
        errs = [sum(sum(v["errors"].values()) for v in s.get(x, {}).values()) for x in "AB"]
        stall = [max((v["max_stall_ms"] for v in s.get(x, {}).values()), default=0) / 1000 for x in "AB"]
        lines.append(f"| {r['scenario']} | {wrong} | {errs[0]} / {errs[1]} | {stall[0]:.1f} s / {stall[1]:.1f} s |")
    for n in raw.get("new_inconsistencies", []):
        lines.append(f"- **new inconsistency**: {n}")
    for n in raw.get("incomplete", []):
        lines.append(f"- **incomplete**: {n}")
    lines.append("")


def section_faults(raw, lines, fallback_raw=None):
    lines.append("## Fault scenarios (tools/ab/faults, 3 TiKV)\n")
    if not raw and not fallback_raw:
        lines.append("_Not run._\n")
        return
    if raw:
        if fallback_raw:
            lines.append("### `--new-stack=off`\n")
        _faults_table(raw, lines)
    if fallback_raw:
        lines.append("### `--new-stack=fallback`\n")
        _faults_table(fallback_raw, lines)


def section_tpch(classified, times, prev_times, lines, fb_classified=None, fb_times=None, prev_fb_times=None):
    lines.append("## TPC-H (SF 1, queries 1-22)\n")
    if not times and not fb_times:
        lines.append("_Not run._\n")
        return
    if classified:
        t = classified["totals"]
        ran, agree = agreement(t)
        lines.append(
            f"tidb-ab (`--new-stack=off`): {t['match']} match, {t['mismatch']} **mismatch**, "
            f"{t['both_error']} both error, {t['unsupported']} unsupported (both protocols). "
            f"Agreement on what tidb-rs executed: {pct(agree, ran)}.\n"
        )
    if fb_classified:
        t = fb_classified["totals"]
        ran, agree = agreement(t)
        lines.append(
            f"tidb-ab (`--new-stack=fallback`): {t['match']} match, {t['mismatch']} **mismatch**, "
            f"{t['both_error']} both error, {t['unsupported']} unsupported (both protocols). "
            f"Agreement on what tidb-rs executed: {pct(agree, ran)}.\n"
        )
    base_times = times or fb_times
    runs_off = sum(1 for r in (times or {}).values() if r.get("b_ms") is not None)
    if fb_times:
        runs_fb = sum(1 for r in fb_times.values() if r.get("b_ms") is not None)
        lines.append(
            f"tidb-rs executes {runs_off} / {len(base_times)} queries (`off`), "
            f"{runs_fb} / {len(fb_times)} queries (`fallback`).\n"
        )
        lines.append("| query | Go TiDB | off | off B/A | fallback | fallback B/A | last run (off / fallback) | tidb-rs error |")
        lines.append("|---|---|---|---|---|---|---|---|")
        for q, r in base_times.items():
            rf = fb_times.get(q, {})
            p = (prev_times or {}).get(q, {}).get("ratio_b_over_a")
            pf = (prev_fb_times or {}).get(q, {}).get("ratio_b_over_a")
            a = f"{r['a_ms']:.0f} ms" if r.get("a_ms") is not None else "—"
            b = f"{r['b_ms']:.0f} ms" if (times and r.get("b_ms") is not None) else "—"
            bf = f"{rf['b_ms']:.0f} ms" if rf.get("b_ms") is not None else "—"
            ratio_s = f"{r['ratio_b_over_a']:.2f}" if (times and r.get("ratio_b_over_a")) else "—"
            ratio_fb = f"{rf['ratio_b_over_a']:.2f}" if rf.get("ratio_b_over_a") else "—"
            last = f"{f'{p:.2f}' if p else '—'} / {f'{pf:.2f}' if pf else '—'}"
            err = (rf.get("b_error") or (r.get("b_error") if times else "") or "").replace("|", "/")
            lines.append(f"| {q} | {a} | {b} | {ratio_s} | {bf} | {ratio_fb} | {last} | {err} |")
        lines.append("")
        return
    lines.append(f"tidb-rs executes {runs_off} / {len(times)} queries.\n")
    lines.append("| query | Go TiDB | tidb-rs | B/A | last run | tidb-rs error |")
    lines.append("|---|---|---|---|---|---|")
    for q, r in times.items():
        p = (prev_times or {}).get(q, {}).get("ratio_b_over_a")
        a = f"{r['a_ms']:.0f} ms" if r.get("a_ms") is not None else "—"
        b = f"{r['b_ms']:.0f} ms" if r.get("b_ms") is not None else "—"
        ratio_s = f"{r['ratio_b_over_a']:.2f}" if r.get("ratio_b_over_a") else "—"
        err = (r.get("b_error") or "").replace("|", "/")
        lines.append(f"| {q} | {a} | {b} | {ratio_s} | {f'{p:.2f}' if p else '—'} | {err} |")
    lines.append("")


def tiflash_lost(base, cur):
    """Queries the new stack runs without TiFlash (the tpch part's fallback round in this run,
    ab-tpch-fallback/census.tsv) but not with TiFlash replicas; None without the tpch part."""
    hits = sorted(glob.glob(os.path.join(base, "**", "ab-tpch-fallback", "census.tsv"), recursive=True)) \
        if base else []
    if not hits or not cur:
        return None
    return tiflash_tpch.lost_with_tiflash(cur.get("queries") or {},
                                          tiflash_tpch.census_rows(os.path.dirname(hits[0])))


def section_tiflash(status, cur, prev, lines, lost=None):
    """TPC-H with TiFlash replicas (the `tiflash` part, tools/weekly/tiflash_tpch.py): per query,
    Go's engine and what ran it on tidb-rs. The progress number of the TiFlash / MPP slice is
    the statements off the new stack, by blocker (0 when it is done); tiflash-expected.json is
    its ratchet."""
    lines.append("## TPC-H with TiFlash replicas (TiFlash / MPP slice)\n")
    if not cur:
        why = (status or {}).get("error")
        lines.append(f"_Not run{f' ({why})' if why else ''}._\n")
        return
    n, pn = cur.get("not_new_stack"), (prev or {}).get("not_new_stack")
    delta = f" ({n - pn:+d} against the last run)" if isinstance(n, int) and isinstance(pn, int) else ""
    exp = (cur.get("gate") or {}).get("expected_not_new_stack")
    lines.append(f"**Statements not on the new stack** (`--new-stack=fallback`, both protocols): **{n}**{delta}"
                 + (f", expected at most {exp} (`tiflash-expected.json`)" if exp is not None else "") + ". By blocker: "
                 + ", ".join(f"{k} {v}" for k, v in (cur.get("by_blocker") or {}).items())
                 + f" (`DEF.MPP`, the deferred TiFlash / MPP block: {cur.get('mpp_fallbacks')}).\n")
    if "explain_equal" in cur:
        ee, pe = cur.get("explain_equal"), (prev or {}).get("explain_equal")
        d = f" ({ee - pe:+d} against the last run)" if isinstance(ee, int) and isinstance(pe, int) else ""
        exp_e = (cur.get("gate") or {}).get("expected_explain_equal")
        lines.append(f"**EXPLAIN equal to Go's** (`--new-stack=strict`, whole rows, `estRows` within a relative 1e-4): "
                     f"**{ee}** of {len(cur.get('queries') or {})}{d}"
                     + (f", expected at least {exp_e}" if exp_e is not None else "") + ". By state: "
                     + ", ".join(f"{k} {v}" for k, v in (cur.get("explain_by_state") or {}).items()) + ".\n")
    if "explain_self" in cur:
        es = cur["explain_self"]
        lines.append(f"Go-vs-Go EXPLAIN self-check: {es.get('equal')} of {es.get('queries')} equal"
                     + (f" (not equal: {', '.join(f'{q} {v}' for q, v in es['not_equal'].items())})"
                        if es.get("not_equal") else "") + ".\n")
    gate = cur.get("gate") or {}
    for w in gate.get("worse", []):
        lines.append(f"- **worse than expected**: {w}")
    for w in gate.get("improved", []):
        lines.append(f"- improved (lower `tools/weekly/tiflash-expected.json`): {w}")
    if gate.get("worse") or gate.get("improved"):
        lines.append("")
    if lost is not None:
        lines.append("Lost with TiFlash (the new stack runs them without TiFlash, `tpch` part, but not with "
                     "TiFlash replicas): " + (", ".join(lost) if lost else "none") + ".\n")
    settings = cur.get("settings") or {}
    if settings:
        lines.append("Go TiDB's session (defaults): " + ", ".join(f"`{k}` = `{v}`" for k, v in settings.items())
                     + ". Go's engine per query: " + ", ".join(f"{k} {v}" for k, v in sorted(
                         (cur.get("go_engines") or {}).items())) + ".\n")
    lines.append("| query | Go engine | `fallback` | rows equal | `strict` | rows equal | EXPLAIN (`strict`) |")
    lines.append("|---|---|---|---|---|---|---|")
    for q, r in (cur.get("queries") or {}).items():
        fb, st = r.get("fallback") or {}, r.get("strict") or {}
        lines.append(f"| {q} | {r.get('go_engine', '—')} | {fb.get('outcome', '—')} | "
                     f"{tiflash_tpch.equal_cell(fb)} | {st.get('outcome', '—')} | {tiflash_tpch.equal_cell(st)} "
                     f"| {r.get('explain', '—')} |")
    lines.append("")


# The plan-digest comparison every run of these parts must write (plan-match-<workload>.json).
PLAN_MATCH_REQUIRED = {"tpch": ("tpch",), "tpcc": ("tpcc",), "ab": ("sysbench",)}


def plan_matches(base):
    """{workload: plan-match-<workload>.json} of a run (tools/weekly/plan_match.py collect)."""
    return {d["workload"]: d for d in plan_match.runs_in(base)} if base else {}


def plan_match_problems(cur, expected_parts, status):
    """({part: why} RED: SQL digests worse than plan-digest-expected.json, {part: why} INCOMPLETE:
    a part that ran without its plan comparison, or one that could not compare)."""
    red, incomplete = {}, {}
    for w, d in cur.items():
        worse = (d.get("gate") or {}).get("worse")
        if worse:
            red.setdefault(d.get("part"), []).append(f"{w}: {len(worse)} SQL digests worse than "
                                                     "plan-digest-expected.json")
        elif d.get("error"):
            incomplete.setdefault(d.get("part"), []).append(f"{w}: {d['error']}")
    for part, wls in PLAN_MATCH_REQUIRED.items():
        if part in expected_parts and status.get(part) == "ok":
            for w in wls:
                if w not in cur:
                    incomplete.setdefault(part, []).append(f"{w}: no plan-digest comparison")
    return ({p: "; ".join(v) for p, v in red.items()}, {p: "; ".join(v) for p, v in incomplete.items()})


def plan_match_summary(cur):
    """plan-match.json next to --out: the rate and counts per workload."""
    return {w: {k: d.get(k) for k in ("part", "go_digests", "counts", "match_rate", "error")}
            for w, d in sorted(cur.items())}


def section_plan_match(cur, prev, lines, top=10):
    """The plan-digest match rate per workload (ROADMAP §7.2, layer 1)."""
    lines.append("## Plan digests: new stack (`--new-stack=strict`) against Go TiDB\n")
    if not cur:
        lines.append("_No plan-digest comparison in this run._\n")
        return
    lines.append("Per SQL digest Go TiDB ran (reads of the workload's database, from both statements summaries): "
                 "`match` the same plan digests, `partial` a part of Go's plans and every one equal, `mismatch` "
                 "a plan Go did not use, `not on new stack` tidb-rs did not finish it on the new stack.\n")
    lines.append("| workload | part | SQL digests (Go) | match | partial | mismatch | not on new stack | "
                 "match rate | last run |")
    lines.append("|---|---|--:|--:|--:|--:|--:|--:|--:|")
    for w, d in sorted(cur.items()):
        c = d.get("counts") or {}
        rate = d.get("match_rate")
        prate = ((prev or {}).get(w) or {}).get("match_rate")
        if d.get("error"):
            lines.append(f"| {w} | {d.get('part')} | **{d['error']}** | | | | | | |")
            continue
        lines.append(f"| {w} | {d.get('part')} | {d.get('go_digests')} | {c.get('match')} | {c.get('partial')} | "
                     f"{c.get('mismatch')} | {c.get('missing')} | {pct(c.get('match', 0), d.get('go_digests'))} | "
                     f"{f'{prate * 100:.1f}%' if prate is not None else '—'} |")
    lines.append("")
    for w, d in sorted(cur.items()):
        g = d.get("gate") or {}
        for x in g.get("worse", []):
            lines.append(f"- **{w}: worse than expected**: {x}")
        for x in g.get("improved", []):
            lines.append(f"- {w}: improved (update `tools/weekly/plan-digest-expected.json`): {x}")
    mism = [(w, dg, v) for w, d in sorted(cur.items()) for dg, v in (d.get("digests") or {}).items()
            if v.get("status") in ("mismatch", "partial")]
    if mism:
        lines.append("")
        lines.append("| workload | SQL digest | statement | Go plan digests | tidb-rs plan digests |")
        lines.append("|---|---|---|---|---|")
        for w, dg, v in mism[:top]:
            text = v.get("text", "")[:100].replace("|", "\\|")
            lines.append(f"| {w} | `{dg[:12]}` | `` {text} `` | {', '.join(f'`{p[:12]}`' for p in v['go'])} | "
                         f"{', '.join(f'`{p[:12]}`' for p in v['rs'])} |")
        if len(mism) > top:
            lines.append(f"\n{len(mism) - top} more in the plan-match-*.json files.")
    lines.append("")


def plan_stability(cur_pm, baseline):
    """Compare benchmark workloads in `cur_pm` against `plan-stability-baseline.json` (#856)."""
    if not cur_pm or not (baseline or {}).get("workloads"):
        return {}
    return plan_match.stability_of(list(cur_pm.values()), baseline)


def plan_stability_warnings(cur_ps):
    """One concise REGRESSED line per benchmark workload whose plans drifted from baseline."""
    out = []
    for w, r in sorted(cur_ps.items()):
        if not r.get("changed_count"):
            continue
        bits = []
        for k in ("changed", "added", "missing"):
            n = len(r.get(k) or [])
            if n:
                bits.append(f"{n} {k}")
        out.append(f"plan stability ({w}): {', '.join(bits)} against tools/weekly/plan-stability-baseline.json")
    return out


def plan_stability_summary(cur_ps):
    """plan-stability.json next to --out: drift summary and changed SQL digests per workload."""
    return {
        w: {
            "part": r.get("part"),
            "baseline_digests": r.get("baseline_digests"),
            "unchanged": r.get("unchanged"),
            "subset_count": r.get("subset_count", 0),
            "changed_count": r.get("changed_count"),
            "excluded": r.get("excluded"),
            "excluded_passed": r.get("excluded_passed", r.get("excluded")),
            "subset": r.get("subset") or [],
            "changed": r.get("changed"),
            "added": r.get("added"),
            "missing": r.get("missing"),
        }
        for w, r in sorted(cur_ps.items())
    }


def section_plan_stability(cur_ps, lines, top=20):
    """Plan stability against the repository baseline (ROADMAP §7.2 layer 3, #856)."""
    lines.append("## Plan stability: new stack against repository baseline\n")
    if not cur_ps:
        lines.append("_No plan-stability comparison in this run._\n")
        return
    lines.append("Compares `tidb-rs` (`--new-stack=strict`) plan digest sets on TPC-H, TPC-C and "
                 "sysbench against `tools/weekly/plan-stability-baseline.json` (#856). "
                 "Each entry stores the known plan set for a SQL digest: a non-empty subset is "
                 "informational (`subset`), while a plan outside the baseline set, an empty "
                 "new-stack plan set, or an added/missing SQL digest raises `REGRESSED`.\n")
    lines.append("| workload | part | baseline SQL digests | exact | subset | changed | added | missing | excluded |")
    lines.append("|---|---|--:|--:|--:|--:|--:|--:|--:|")
    for w, r in sorted(cur_ps.items()):
        lines.append(f"| {w} | {r.get('part')} | {r.get('baseline_digests')} | {r.get('unchanged')} | "
                     f"{r.get('subset_count', 0)} | {len(r.get('changed') or [])} | "
                     f"{len(r.get('added') or [])} | {len(r.get('missing') or [])} | "
                     f"{r.get('excluded', 0)} |")
    lines.append("")
    drifts = []
    for w, r in sorted(cur_ps.items()):
        for item in r.get("changed") or []:
            drifts.append((w, "changed", item["sql_digest"], item.get("text", ""),
                           item.get("baseline") or [], item.get("current") or []))
        for item in r.get("added") or []:
            drifts.append((w, "added", item["sql_digest"], item.get("text", ""),
                           [], item.get("current") or []))
        for item in r.get("missing") or []:
            drifts.append((w, "missing", item["sql_digest"], item.get("text", ""),
                           item.get("baseline") or [], []))
    if drifts:
        lines.append("| workload | change | SQL digest | statement | baseline plans | current plans |")
        lines.append("|---|---|---|---|---|---|")
        for w, kind, dg, text, base_ps, cur_ps_list in drifts[:top]:
            t = text[:100].replace("|", "\\|")
            b_str = ", ".join(f"`{p[:12]}`" for p in base_ps) or "—"
            c_str = ", ".join(f"`{p[:12]}`" for p in cur_ps_list) or "—"
            lines.append(f"| {w} | {kind} | `{dg[:12]}` | `` {t} `` | {b_str} | {c_str} |")
        if len(drifts) > top:
            lines.append(f"\n{len(drifts) - top} more in `plan-stability.json`.")
        lines.append("\nRefresh from the weekly CI `part-*` artifacts after explaining the plan "
                     "change in the PR body (merges new plans without dropping known alternates; "
                     "edit the entry manually to retire an obsolete plan): "
                     "`gh run download <run-id> -n part-tpch -n part-tpcc -n part-ab -D /tmp/weekly && "
                     "python3 tools/weekly/plan_match.py baseline --in /tmp/weekly --merge "
                     "--baseline tools/weekly/plan-stability-baseline.json "
                     "--out tools/weekly/plan-stability-baseline.json`.\n")


# The slow-log & statements-summary comparison every run of these parts must write
# (slowlog-match-<workload>.json).
SLOWLOG_MATCH_REQUIRED = PLAN_MATCH_REQUIRED


def slowlog_matches(base):
    """{workload: slowlog-match-<workload>.json} of a run (tools/weekly/slowlog_match.py)."""
    return {d["workload"]: d for d in slowlog_match.runs_in(base)} if base else {}


def slowlog_match_problems(cur, expected_parts, status):
    """({part: why} RED: fields worse than slowlog-expected.json, {part: why} INCOMPLETE:
    a part that ran without its slowlog comparison, or one that could not compare)."""
    red, incomplete = {}, {}
    for w, d in cur.items():
        sl_worse = (d.get("gate") or {}).get("worse") or []
        sm_worse = (d.get("summary_gate") or {}).get("worse") or []
        total_worse = len(sl_worse) + len(sm_worse)
        if total_worse:
            red.setdefault(d.get("part"), []).append(
                f"{w}: {total_worse} field(s) worse than slowlog-expected.json")
        elif d.get("error"):
            incomplete.setdefault(d.get("part"), []).append(f"{w}: {d['error']}")
    for part, wls in SLOWLOG_MATCH_REQUIRED.items():
        if part in expected_parts and status.get(part) == "ok":
            for w in wls:
                if w not in cur:
                    incomplete.setdefault(part, []).append(f"{w}: no slowlog comparison")
    return ({p: "; ".join(v) for p, v in red.items()}, {p: "; ".join(v) for p, v in incomplete.items()})


def slowlog_match_summary(cur):
    """slowlog-match.json next to --out: per-workload slow log and statements summary metrics
    (specs/D14.2-stmtsummary/spec.md §5.6.6)."""
    def slim(sec):
        if not sec:
            return None
        return {k: sec.get(k) for k in ("paired", "missing", "rs_only", "record_matches",
                                        "record_match_rate", "field_counts", "field_match_rate",
                                        "by_field")}

    return {w: {"part": d.get("part"), "error": d.get("error"),
                "slowlog": slim(d.get("slowlog")), "summary": slim(d.get("summary"))}
            for w, d in sorted(cur.items())}


def section_slowlog_match(cur, prev, lines, top=10):
    """The slow-log and statements-summary field match rate per workload (D14.2 §5.6)."""
    lines.append("## Slow log & statements summary: new stack (`--new-stack=strict`) against Go TiDB\n")
    if not cur:
        lines.append("_No slow-log comparison in this run._\n")
        return

    def rate_str(r):
        return f"{r * 100:.1f}%" if r is not None else "—"

    lines.append("Slow log records paired by `(Digest, SQL, Prepared)` (k-th to k-th) and "
                 "`information_schema.statements_summary_history` deltas joined on "
                 "`(SCHEMA_NAME, DIGEST, PLAN_DIGEST)`. Field match rate = `match / (match + mismatch + blocked)`.\n")

    for title, key, unit in (
        ("### Slow log", "slowlog", "records"),
        ("### Statements summary", "summary", "rows"),
    ):
        lines.append(f"{title}\n")
        lines.append(f"| workload | part | paired | missing | rs_only | match | mismatch | blocked | "
                     f"field match rate | last run | {unit} match rate |")
        lines.append("|---|---|--:|--:|--:|--:|--:|--:|--:|--:|--:|")
        for w, d in sorted(cur.items()):
            if d.get("error"):
                lines.append(f"| {w} | {d.get('part')} | **{d['error']}** | | | | | | | | |")
                continue
            sec = d.get(key) or {}
            fc = sec.get("field_counts") or {}
            psec = ((prev or {}).get(w) or {}).get(key) or {}
            lines.append(
                f"| {w} | {d.get('part')} | {sec.get('paired', 0)} | {sec.get('missing', 0)} | "
                f"{sec.get('rs_only', 0)} | {fc.get('match', 0)} | {fc.get('mismatch', 0)} | "
                f"{fc.get('blocked', 0)} | {rate_str(sec.get('field_match_rate'))} | "
                f"{rate_str(psec.get('field_match_rate'))} | {rate_str(sec.get('record_match_rate'))} |"
            )
        lines.append("")

    worse_lines, imp_lines = [], []
    for w, d in sorted(cur.items()):
        for label, gkey in (("slowlog", "gate"), ("summary", "summary_gate")):
            g = d.get(gkey) or {}
            for x in g.get("worse", []):
                worse_lines.append(f"- **{w} ({label}): worse than expected**: {x}")
            for x in g.get("improved", []):
                imp_lines.append(f"- {w} ({label}): improved (update `tools/weekly/slowlog-expected.json`): {x}")
    gate_cap = 20
    for glines, kind in ((worse_lines, "worse"), (imp_lines, "improved")):
        lines.extend(glines[:gate_cap])
        if len(glines) > gate_cap:
            lines.append(f"- _... and {len(glines) - gate_cap} more {kind} entries in the slowlog-match-*.json files._")

    mism, seen_mism = [], set()
    for w, d in sorted(cur.items()):
        for label, key in (("slowlog", "slowlog"), ("summary", "summary")):
            for m in ((d.get(key) or {}).get("mismatches") or []):
                sig = (label, w, m.get("digest") or "", m.get("field") or "")
                if sig in seen_mism:
                    continue
                seen_mism.add(sig)
                mism.append((label, w, m))
    if mism:
        lines.append("")
        lines.append("| surface | workload | SQL digest | field | Go | tidb-rs |")
        lines.append("|---|---|---|---|---|---|")
        for label, w, m in mism[:top]:
            dg = (m.get("digest") or "")[:12]
            field = m.get("field", "")
            diff = m.get("diff")
            if diff and " vs " in diff:
                gv, rv = diff.split(" vs ", 1)
            elif diff:
                gv, rv = diff, ""
            else:
                gv, rv = m.get("go", ""), m.get("rs", "")
            gv = gv[:80].replace("|", "\\|").replace("\n", " ")
            rv = rv[:80].replace("|", "\\|").replace("\n", " ")
            lines.append(f"| {label} | {w} | `{dg}` | `{field}` | `` {gv} `` | `` {rv} `` |")
        if len(mism) > top:
            lines.append(f"\n{len(mism) - top} more in the slowlog-match-*.json files.")
    lines.append("")


def section_tpcc(status, off_cls, fb_cls, strict_cls, strict_routes_map, prev_strict_routes_map, blocks, lines,
                 latency=None):
    lines.append("## TPC-C read workload (tools/ab tpcc, C5)\n")
    if not off_cls and not fb_cls and not strict_cls:
        lines.append("_Not run._\n")
        return
    if (status or {}).get("fallback") == "incomplete":
        lines.append("**The `--new-stack=fallback` round did not run fully.**\n")
    if (status or {}).get("strict") == "incomplete":
        lines.append("**The `--new-stack=strict` round did not run fully.**\n")
    lines.append("| mode | statements | match | mismatch | ruled | unsupported | both_error | agreement |")
    lines.append("|---|---|---|---|---|---|---|---|")
    for label, cls in (("off", off_cls), ("fallback", fb_cls), ("strict", strict_cls)):
        if not cls:
            continue
        t = cls["totals"]
        ran, agree = agreement(t)
        lines.append(
            f"| `{label}` | {cls['statements']} | {t['match']} | {t['mismatch']} | "
            f"{t.get('ruled', 0)} | {t['unsupported']} | {t['both_error']} | {pct(agree, ran)} |"
        )
    lines.append("")
    latency = {m: lat for m, lat in (latency or {}).items() if lat}
    if latency:
        def p3(side):
            return " / ".join(str(side.get(k, "—")) for k in ("p50_ms", "p95_ms", "p99_ms"))

        lines.append("Statement latency by transaction type (#722), in ms: each statement's round trip, text and "
                     "prepared, in sysbench's histogram, over the statements both Go TiDB and tidb-rs answered "
                     "(an error on either side is not timed). A prepared execution in which `ab` sent a PREPARE "
                     "on either side (the text's first use on the connection, after a reconnect, or a fresh "
                     "re-prepare) is not timed either (#736). Limit: a statement that mysql_async evicts from "
                     "its own statement cache and prepares again is not seen by `ab`, so that execution is "
                     "still timed with its PREPARE.\n")
        lines.append("| transaction | mode | statements timed | Go TiDB p50 / p95 / p99 | tidb-rs p50 / p95 / p99 |")
        lines.append("|---|---|---|---|---|")
        for m in MODES:
            for txn, sides in tpcc_txns(latency.get(m, {})):
                a, b = sides.get("A", {}), sides.get("B", {})
                lines.append(f"| {txn} | `{m}` | {a.get('count', b.get('count', 0))} | {p3(a)} | {p3(b)} |")
        lines.append("")
        not_timed = [f"{lat.get('not_timed', 0)} (`{m}`)" for m, lat in latency.items()]
        lines.append("Not timed (an error on either side): " + ", ".join(not_timed) + ".\n")
        if any("not_timed_prepare" in lat for lat in latency.values()):
            # A latency.json from before #736 has no such count: "—", not 0.
            with_prepare = [f"{lat.get('not_timed_prepare', '—')} (`{m}`)" for m, lat in latency.items()]
            lines.append("Not timed (a PREPARE in the round trip): " + ", ".join(with_prepare) + ".\n")
    templates = sorted(
        set((off_cls or {}).get("templates", {}))
        | set((fb_cls or {}).get("templates", {}))
        | set((strict_cls or {}).get("templates", {}))
    )
    if templates:
        def cell(cls, tpl):
            if not cls or tpl not in cls.get("templates", {}):
                return "—"
            c = cls["templates"][tpl]
            parts = [f"{c['match']} ok"]
            if c.get("mismatch", 0):
                parts.append(f"**{c['mismatch']} mismatch**")
            if c.get("unsupported", 0):
                parts.append(f"{c['unsupported']} unsup")
            if c.get("ruled", 0):
                parts.append(f"{c['ruled']} ruled")
            if c.get("both_error", 0):
                parts.append(f"{c['both_error']} both_err")
            return ", ".join(parts)

        lines.append("| template | off | fallback | strict |")
        lines.append("|---|---|---|---|")
        for tpl in templates:
            lines.append(f"| `{tpl}` | {cell(off_cls, tpl)} | {cell(fb_cls, tpl)} | {cell(strict_cls, tpl)} |")
        lines.append("")
    if strict_routes_map is not None:
        now, before = new_stack_executed(strict_routes_map), new_stack_executed(prev_strict_routes_map)
        total = sum(strict_routes_map.values())
        lines.append(
            f"Strict routes: {total} statements; on the new stack: **{now}**"
            + (f" (last run: {before})" if before is not None else "")
            + f"; on the PoC: {engine_total(strict_routes_map, 'poc')}; "
            f"answered 1235 (`none`): {engine_total(strict_routes_map, 'none')}.\n"
        )
        lines.append("| engine | reason | statements |")
        lines.append("|---|---|---|")
        for (engine, rsn), n in sorted(strict_routes_map.items(), key=lambda kv: (kv[0][0], -kv[1], kv[0][1])):
            lines.append(f"| {engine} | {rsn} | {n} |")
        lines.append("")
    if blocks:
        lines.append("| boundary stub hit (TPC-C strict 1235 answers) | statements |")
        lines.append("|---|---|")
        for block, n in blocks.most_common(15):
            lines.append(f"| `{block}` | {n} |")
        lines.append("")


def section_integration(status, cur, prev, lines, expected=None):
    lines.append("## TiDB integration tests (v8.5.8 tests/integrationtest, hybrid mode)\n")
    if not cur:
        lines.append("_Not run._\n")
        return
    t = cur["totals"]
    ran = t["match"] + t["mismatch"] + t["ruled"] + t["b_error"]
    status = status or {}
    lines.append(
        f"{status.get('tests', '?')} test files selected, "
        f"{sum(1 for c in cur['tests'].values() if sent(c))} with reads sent to tidb-rs"
        + (f", {status['seconds'] // 60} min" if status.get("seconds") else "")
        + f". {sent(t)} reads sent to tidb-rs: {t['match']} match, {t['mismatch']} **mismatch**, "
        f"{t['ruled']} ruled, {t['b_error']} tidb-rs error, {t['unsupported']} unsupported. Agreement "
        f"on what tidb-rs executed (match / match + mismatch + ruled + error): **{pct(t['match'], ran)}**.\n"
    )
    lines.append(
        f"Mismatches: **{len(cur['mismatches'])} new**, {len(cur['known'])} known "
        f"(tools/weekly/integrationtest-expected.json"
        + (", " + ", ".join(f"{n} {c}" for c, n in sorted(Counter(
            (expected or {}).get(it_key(r), {}).get("class", "?") for r in cur["known"]).items()))
           if cur["known"] else "")
        + ").\n"
    )
    if cur["fixed"]:
        lines.append("Fixed, remove from integrationtest-expected.json: "
                     + ", ".join(f"`{k}` (now {v})" for k, v in cur["fixed"]) + ".\n")
    if cur.get("matched_nondeterministic"):
        lines.append("Nondeterministic entries that matched this run (keep them, they vary between "
                     f"runs): {len(cur['matched_nondeterministic'])}.\n")
    g = it_unsupported_growth(cur, prev)
    if g:
        lines.append(f"Unsupported over the tests both runs ran: {g[0]} last run, {g[1]} now.\n")
    section_diverged(cur, prev, lines)
    if cur["mismatches"]:
        lines.append("New mismatches:\n")
        for r in cur["mismatches"][:20]:
            q = " ".join(r.get("query", "").split())[:100].replace("|", "/")
            lines.append(f"- `{r.get('template')}:{r.get('line', '?')}` ({r.get('kind', '')}) `{q}`")
        if len(cur["mismatches"]) > 20:
            lines.append(f"- … {len(cur['mismatches']) - 20} more (ab-integrationtest/mismatches.jsonl)")
        lines.append("")
    for title, counter in (("top unsupported reasons", cur["reasons"]), ("top tidb-rs errors", cur["errors"])):
        if counter:
            lines.append(f"| {title} | statements |")
            lines.append("|---|---|")
            for why, n in counter.most_common(10):
                lines.append(f"| {why.replace('|', '/')} | {n} |")
            lines.append("")
    lines.append("| test | reads | match | mismatch | error | unsupported |")
    lines.append("|---|---|---|---|---|---|")
    top = sorted(cur["tests"].items(), key=lambda kv: (-kv[1]["mismatch"], -kv[1]["unsupported"], kv[0]))
    for name, c in top[:15]:
        lines.append(f"| {name} | {sent(c)} | {c['match']} | {c['mismatch']} | {c['b_error']} | "
                     f"{c['unsupported']} |")
    if len(top) > 15:
        lines.append(f"| … {len(top) - 15} more | | | | | |")
    lines.append("")


def rulings_run(base):
    """{id: hits} of this run (every part's rulings-hits.tsv, summed), or None without any."""
    if not base or not glob.glob(os.path.join(base, "**", check_rulings.HITS_FILE), recursive=True):
        return None
    return check_rulings.read_hits(base)


def ruled_records(base):
    """Statements recorded as `ruled` (any part), as (unit, line, ruling kind, query)."""
    out = []
    for path in glob.glob(os.path.join(base, "**", "results.jsonl"), recursive=True):
        for r in read_jsonl(path):
            if r.get("verdict") == "ruled":
                out.append((r.get("template", "?"), r.get("line", "-"),
                            r.get("ruling") or r.get("kind", ""), r.get("query", "")))
    return out


def rulings_audit(ledger, base, history, full, today):
    """(errors, warnings, table, this run's hits) of the hit audit. Only a full run counts; the
    earlier full runs come from `history` (one sub-directory per run, newest first by name)."""
    cur = rulings_run(base)
    if not full or cur is None:
        return [], [], [], cur
    runs = [cur]
    if history and os.path.isdir(history):
        runs += [check_rulings.read_hits(os.path.join(history, d), check_rulings.RUN_FILE)
                 for d in sorted(os.listdir(history)) if os.path.isdir(os.path.join(history, d))]
    errors, warnings, table = check_rulings.audit(ledger, runs, today)
    return errors, warnings, table, cur


def section_rulings(ledger, cur, records, errors, warnings, table, full, lines):
    lines.append("## Divergence ledger (docs/testing/rulings.toml)\n")
    rulings = ledger.get("ruling", [])
    pending = [r["id"] for r in rulings if r.get("approver") == check_rulings.PENDING]
    matched = [r for r in rulings if r.get("layer") != "none"]
    lines.append(f"{len(rulings)} rulings, {len(matched)} matched by the comparator, "
                 f"{len(pending)} pending the owner (they suppress nothing). "
                 f"Statements recorded as `ruled` this run: {len(records)}.\n")
    if cur is None:
        lines.append("_No rulings-hits.tsv in this run (tidb-ab did not run)._\n")
    elif not full:
        lines.append("_Not a full run (no integrationtest part): the hit audit did not run._\n")
    if table:
        lines.append("| ruling | approver | hits, newest full run first |")
        lines.append("|---|---|---|")
        for rid, approver, last in table:
            lines.append(f"| {rid} | {approver} | {' / '.join(map(str, last)) or '—'} |")
        lines.append("")
    for e in errors:
        lines.append(f"- **AUDIT FAILED**: {e}")
    for w in warnings:
        lines.append(f"- warning: {w}")
    if errors or warnings:
        lines.append("")
    for unit, line, kind, q in records[:20]:
        q = " ".join(q.split())[:100].replace("|", "/")
        lines.append(f"- `{unit}:{line}` {kind} `{q}`")
    if records:
        lines.append("")


def section_diverged(cur, prev, lines):
    """Session statements tidb-rs rejected and the reads skipped because of them."""
    rejected, causes, a_only = cur["rejected"], cur["causes"], cur.get("a_only") or Counter()
    lines.append(
        f"Session statements tidb-rs rejected: {sum(rejected.values())} ({len(rejected)} distinct; "
        f"a rejected `USE` also counts as a tidb-rs error). Reads skipped because a rejected "
        f"statement left tidb-rs's session answering differently (`session diverged`): "
        f"**{sum(causes.values())}**.\n")
    settings = cur.get("settings") or Counter()
    lines.append(
        f"Reads skipped because they show a plan (EXPLAIN) or a plan-only variable while a setting "
        f"tidb-rs rejected is in effect, or run as an account whose privilege rows were written "
        f"directly with no FLUSH PRIVILEGES since, or read an INSTANCE variable set on Go TiDB only "
        f"(`rejected setting in effect`, `privileges diverged`, `instance variable set on A`): "
        f"**{sum(settings.values())}**.\n")
    if a_only:
        lines.append(
            f"Plan-source reads (`@@last_plan_from_cache` / `@@last_plan_from_binding`) skipped as "
            f"`session diverged` after a session binding that ran on A only (not rejected: tidb-rs "
            f"never runs writes): **{sum(a_only.values())}**, after {len(a_only)} distinct "
            f"statements.\n")
    g = it_diverged_growth(cur, prev)
    if g:
        lines.append(f"Skipped as `session diverged` over the tests both runs ran: {g[0]} last run, "
                     f"{g[1]} now.\n")
    if not rejected:
        return
    before = prev["rejected"] if prev and prev.get("records_rejected") else None
    new = [q for q in rejected if before is not None and q not in before]
    if new:
        lines.append(f"Newly rejected (not rejected last run): {len(new)}.\n")
    lines.append("| rejected session statement | times | reads skipped after it | plan / variable reads skipped |")
    lines.append("|---|---|---|---|")
    # New ones first, then by the reads they hide.
    order = sorted(rejected, key=lambda q: (q not in new, -causes.get(q, 0) - settings.get(q, 0),
                                            -rejected[q], q))
    for q in order[:20]:
        mark = " **(new)**" if q in new else ""
        lines.append(f"| `{q.replace('|', '/')}`{mark} | {rejected[q]} | {causes.get(q, 0)} | "
                     f"{settings.get(q, 0)} |")
    if len(order) > 20:
        lines.append(f"| … {len(order) - 20} more | | | |")
    lines.append("")


def census(base):
    """Census rows by layer from every census-summary.tsv under `base`, and the problems found
    (layer, problem). Unknown layers or columns are problems, never skipped."""
    rows, problems = defaultdict(list), []
    if not base:
        return rows, problems
    for path in sorted(glob.glob(os.path.join(base, "**", "census-summary.tsv"), recursive=True)):
        where = os.path.relpath(path, base)
        with open(path) as f:
            lines = [l.rstrip("\n").split("\t") for l in f if l.strip()]
        if not lines or lines[0] != CENSUS_COLUMNS:
            problems.append((None, f"{where}: unknown census columns {lines[0] if lines else []}"))
            continue
        for cells in lines[1:]:
            if len(cells) != len(CENSUS_COLUMNS):
                problems.append((None, f"{where}: malformed census row {cells}"))
                continue
            r = dict(zip(CENSUS_COLUMNS, cells))
            layer = r["layer"]
            if layer not in CENSUS_LAYERS:
                problems.append((None, f"{where}: unknown census layer {layer!r}"))
                continue
            try:
                n = {k: int(r[k]) for k in ("expected", "total", "new_stack_equal") + CENSUS_PATHS}
            except ValueError:
                problems.append((layer, f"{where}: non-numeric census counts"))
                continue
            r.update(n)
            r["where"] = where
            rows[layer].append(r)
            if sum(n[p] for p in CENSUS_PATHS) != n["total"] or n["total"] != n["expected"] or not n["expected"]:
                problems.append((layer, f"{where}: INCOMPLETE CENSUS ({n['total']} of {n['expected']} statements)"))
            if r["negative_control"] != CONTROL_OK:
                problems.append((layer, f"{where}: negative control {r['negative_control']}"))
            if r["status"] != "ok":
                problems.append((layer, f"{where}: {r['status']}"))
    return rows, problems


def census_totals(rows):
    """Per layer: summed counts."""
    return {layer: {k: sum(r[k] for r in rs) for k in ("total", "new_stack_equal") + CENSUS_PATHS}
            for layer, rs in rows.items()}


def census_regressions(cur, prev):
    out = []
    for layer, c in sorted(cur.items()):
        p = prev.get(layer)
        if not p:
            continue
        if c["total"] < p["total"]:
            out.append(f"census {layer}: {c['total']} statements, {p['total']} last time (the denominator shrank)")
        if c["new_stack_equal"] < p["new_stack_equal"]:
            out.append(f"census {layer}: new-stack coverage {c['new_stack_equal']}, {p['new_stack_equal']} last time")
    return out


def write_census_tsv(path, rows, commit):
    with open(path, "w") as f:
        f.write("commit\t" + "\t".join(CENSUS_COLUMNS) + "\tsource\n")
        for layer in sorted(rows):
            for r in rows[layer]:
                f.write("\t".join([commit] + [str(r[k]) for k in CENSUS_COLUMNS] + [r["where"]]) + "\n")


def section_census(rows, prev_totals, problems, lines):
    lines.append("## Coverage census\n")
    lines.append("Every statement of every tidb-ab run: on the new stack, fallen back to the prototype "
                 "(or 1235 in strict mode), error, or skipped (not sent to tidb-rs). Coverage counts only "
                 "new stack + equal to Go (docs/testing/coverage-census.md).\n")
    lines.append("| layer | runs | statements | new stack | equal to Go | fallback | error | skipped |")
    lines.append("|---|---|---|---|---|---|---|---|")
    for layer, t in sorted(census_totals(rows).items()):
        p = prev_totals.get(layer)
        delta = "" if not p else f" ({t['new_stack_equal'] - p['new_stack_equal']:+d})"
        lines.append(f"| {layer} | {len(rows[layer])} | {t['total']} | {t['new_stack']} | "
                     f"{t['new_stack_equal']}{delta} | {t['fallback']} | {t['error']} | {t['skipped']} |")
    lines.append("")
    for layer, why in problems:
        lines.append(f"- **GATE FAILED** ({layer or 'census'}): {why}")
    if problems:
        lines.append("")


def section_locks(raw, lines, fallback_raw=None):
    lines.append("## Lock resolution (tools/ab/locks)\n")
    if raw is None and fallback_raw is None:
        lines.append("_Not run._\n")
        return
    if raw is not None:
        same = sum(1 for r in raw if r.get("same", True))
        prefix = "`--new-stack=off`: " if fallback_raw is not None else ""
        lines.append(f"{prefix}{same} / {len(raw)} lock cases read the same on both sides.")
        for r in raw:
            if not r.get("same", True):
                lines.append(f"- **mismatch** (`off`): {r['case']} / {r['shape']}")
    if fallback_raw is not None:
        same = sum(1 for r in fallback_raw if r.get("same", True))
        lines.append(f"`--new-stack=fallback`: {same} / {len(fallback_raw)} lock cases read the same on both sides.")
        for r in fallback_raw:
            if not r.get("same", True):
                lines.append(f"- **mismatch** (`fallback`): {r['case']} / {r['shape']}")
    lines.append("")


def section_metrics(raw, lines, top=30):
    lines.append("## Metrics parity (tools/ab/metrics)\n")
    if raw is None:
        lines.append("_Not run._\n")
        return
    lines.append("| round | families compared | new differences | allowed | unstable (timing) "
                 "| unstable deterministic (harness) | only on Go, not moved |")
    lines.append("|---|--:|--:|--:|--:|--:|--:|")
    for r in raw.get("rounds", []):
        if "compared" not in r:
            lines.append(f"| {r['name']} | **not compared** | | | | | |")
            continue
        harness = len(r.get("unstable_deterministic", []))
        lines.append(f"| {r['name']} | {len(r['compared'])} | {r.get('new', 0)} | {r.get('allowed', 0)} | "
                     f"{len(r.get('unstable', []))} | {f'**{harness}**' if harness else 0} | "
                     f"{len(r.get('only_on_a', []))} |")
    lines.append("")
    for r in raw.get("rounds", []):
        harness = r.get("unstable_deterministic", [])
        if harness:
            lines.append(f"**Unstable deterministic series in the `{r['name']}` round** (a `DELTA_FAMILIES` series "
                         "Go's two windows moved differently: the workload alone moves it, so the harness is the "
                         "likely cause; RED, not allow-listable): " + ", ".join(f"`{u}`" for u in harness[:top])
                         + (f" … and {len(harness) - top} more" if len(harness) > top else "") + ".\n")
    for r in raw.get("rounds", []):
        unstable = r.get("unstable", [])
        if not unstable:
            continue
        if r["name"] == "self-check":
            head = ("Unstable series, timing (Go's two self-check windows did not move them the same way: Go's "
                    "background jobs; the other rounds compare them only by whether the family exists)")
        else:
            head = f"Unstable series in the `{r['name']}` round, compared only by whether the family exists"
        lines.append(f"{head}: " + ", ".join(f"`{u}`" for u in unstable[:top])
                     + (f" … and {len(unstable) - top} more" if len(unstable) > top else "") + ".\n")
    for r in raw.get("rounds", []):
        if r.get("dropped_steps"):
            lines.append(f"Steps tidb-rs answers with 1235 (not supported), left out of the `{r['name']}` round: "
                         + ", ".join(f"`{s}`" for s in r["dropped_steps"]) + ".\n")
    new = raw.get("new_differences", [])
    if new:
        lines.append(f"New differences ({len(new)}; a tolerated one goes in `tools/ab/metrics/expected.json` "
                     "with its reason):")
        lines += [f"- `{d}`" for d in new[:top]]
        if len(new) > top:
            lines.append(f"- … and {len(new) - top} more (`metrics-raw.json`)")
        lines.append("")
    for why in raw.get("incomplete", []):
        lines.append(f"- **incomplete**: {why}")
    for u in raw.get("unused_allow", []):
        lines.append(f"- unused allow-list entry: {u}")
    if raw.get("incomplete") or raw.get("unused_allow"):
        lines.append("")


def format_tikv_entry(info):
    version = str(info.get("version", "")).lstrip("v") or "?"
    commit = str(info.get("commit", ""))
    tag = str(info.get("tag", ""))
    parts = [f"`{commit}`"] if commit else []
    if tag:
        parts.append(f"`{tag}`")
    detail = f" ({', '.join(parts)})" if parts else ""
    return f"`{version}`{detail}"


def tikv_header_line(base, expected, override=""):
    """One-line summary of the TiKV build(s) recorded by the parts (or --tikv), or None."""
    by_build = defaultdict(list)
    for p in expected:
        j = load(base, f"{p}.json")
        t = j.get("tikv") if isinstance(j, dict) else None
        if not t and p == "faults":
            raw = load(base, "faults-raw.json")
            t = raw.get("tikv") if isinstance(raw, dict) else None
        if isinstance(t, dict) and (t.get("version") or t.get("commit") or t.get("tag")):
            key = (str(t.get("version", "")).lstrip("v"), str(t.get("commit", "")), str(t.get("tag", "")))
            by_build[key].append(p)
    if not by_build:
        return f"TiKV: {override}.\n" if override else None
    if len(by_build) == 1:
        ver, commit, tag = next(iter(by_build))
        return f"TiKV: {format_tikv_entry({'version': ver, 'commit': commit, 'tag': tag})}.\n"
    items = [f"{format_tikv_entry({'version': ver, 'commit': commit, 'tag': tag})} [{', '.join(ps)}]"
             for (ver, commit, tag), ps in by_build.items()]
    return "TiKV: " + "; ".join(items) + ".\n"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--in", dest="inp", required=True)
    ap.add_argument("--previous", help="the previous run's results (any verdict)")
    ap.add_argument("--previous-run", help="its workflow run id, to name it")
    ap.add_argument("--baseline", help="the last GREEN (or accepted) run's results")
    ap.add_argument("--baseline-run", help="its workflow run id, to name it")
    ap.add_argument("--title", default="tidb-rs weekly build")
    ap.add_argument("--commit", default="")
    ap.add_argument("--tikv", default="", help="fallback TiKV build string if parts did not record it")
    ap.add_argument("--parts", default=",".join(PARTS), help="parts expected in this run")
    ap.add_argument("--out", required=True)
    ap.add_argument("--it-expected", help=f"accepted integration-test mismatches (default {IT_EXPECTED})")
    ap.add_argument("--imported-expected",
                    help=f"accepted mismatches of the imported corpus (default {IMPORTED_EXPECTED})")
    ap.add_argument("--plan-baseline", default=PLAN_STABILITY_BASELINE,
                    help=f"plan stability baseline (default {PLAN_STABILITY_BASELINE})")
    ap.add_argument("--rulings", default=check_rulings.LEDGER, help="the divergence ledger")
    ap.add_argument("--rulings-history", help="earlier full runs' rulings-run.tsv, one sub-directory "
                    "per run, newest first by name")
    ap.add_argument("--today", default=datetime.date.today().isoformat())
    args = ap.parse_args()

    expected = [p for p in args.parts.split(",") if p]
    status = {}
    for p in expected:
        j = load(args.inp, f"{p}.json")
        status[p] = j["status"] if j else "missing"
    # A wrong result in the raw data is RED whatever a part's exit-code arithmetic said
    # (#140 review: a mismatch in one workload plus an error in another came out INCOMPLETE).
    accepted = it_expected(args.it_expected)
    # The integrationtest part's own status counts every mismatch (ab exits 1); here only the
    # ones not accepted in the expected list do.
    if status.get("integrationtest") == "fail" and integration(args.inp) is not None:
        status["integrationtest"] = "ok"
    wrong = wrong_results(args.inp, accepted)
    # The imported corpus (ab part): new mismatches against imported-expected.json, or any in its
    # Go-vs-Go self-check, are RED whatever the part's exit status.
    cur_imp = imported(args.inp, imported_expected(args.imported_expected))
    imp_wrong = "; ".join(imported_wrong(cur_imp))
    if imp_wrong and "ab" in status:
        wrong["ab"] = f"{wrong['ab']}; {imp_wrong}" if "ab" in wrong else imp_wrong
    # The tiflash part's ratchet (tiflash-expected.json): a statement worse than expected, more
    # statements off the new stack, an EXPLAIN state worse than expected, fewer EXPLAIN equal to
    # Go's, or a Go-vs-Go EXPLAIN self-check that is not all equal, is RED whatever the part's
    # exit status said.
    tf_worse = ((load(args.inp, "tiflash-queries.json") or {}).get("gate") or {}).get("worse")
    if tf_worse and "tiflash" in status:
        wrong["tiflash"] = f"{len(tf_worse)} statements worse than tiflash-expected.json"
    # The plan-digest ratchet (plan-digest-expected.json): RED whatever the part's exit status.
    cur_pm = plan_matches(args.inp)
    pm_red, pm_incomplete = plan_match_problems(cur_pm, expected, status)
    for p, why in pm_red.items():
        if p in status:
            wrong[p] = f"{wrong[p]}; {why}" if p in wrong else why
    # The slow-log & statements-summary ratchet (slowlog-expected.json): RED whatever the part's exit status.
    cur_sl = slowlog_matches(args.inp)
    sl_red, sl_incomplete = slowlog_match_problems(cur_sl, expected, status)
    for p, why in sl_red.items():
        if p in status:
            wrong[p] = f"{wrong[p]}; {why}" if p in wrong else why
    for p, why in wrong.items():
        if p in status:
            status[p] = "fail"
            print(f"{p}: {why}")
    for p, why in pm_incomplete.items():
        if status.get(p) == "ok":
            status[p] = "incomplete"
            print(f"{p}: {why}")
    for p, why in sl_incomplete.items():
        if status.get(p) == "ok":
            status[p] = "incomplete"
            print(f"{p}: {why}")
    # The coverage census: incomplete, a negative control that passed or did not run, unknown
    # names, or no census from a part that ran: the gate itself failed.
    cen_rows, cen_problems = census(args.inp)
    for layer, part in CENSUS_LAYERS.items():
        if part in expected and status.get(part) == "ok" and not cen_rows.get(layer):
            cen_problems.append((layer, "no census (the gate did not run)"))
    for layer, why in cen_problems:
        part = CENSUS_LAYERS.get(layer)
        targets = [part] if part in status else [p for p in status if p in CENSUS_LAYERS.values()]
        for p in targets or list(status):
            status[p] = "fail"
        print(f"census: {why}")
    # Each side-by-side part's modes on their own (#706); the part's status is the worse of them.
    modes = mode_status(args.inp, expected, mode_wrong(args.inp), cen_problems)
    for p, ms in modes.items():
        if "fail" in ms.values():
            status[p] = "fail"
        elif status.get(p) == "ok" and any(v in ("incomplete", "missing") for v in ms.values()):
            status[p] = "incomplete"
    # tidb-ab files cut off mid-write (INCOMPLETE) or with a line that is not JSON (RED): never a
    # clean part (#706).
    jsonl_problems = scan_jsonl(args.inp)
    # Files whose part is not one of this run's: no part is guessed for them; they make the run
    # itself INCOMPLETE (cut off) or RED (malformed), and section_jsonl_problems names them.
    unowned = {}
    for path, prob in jsonl_problems.items():
        part, mode = jsonl_owner(path)
        bad = "fail" if prob[0] == "malformed" else "incomplete"
        print(f"{os.path.relpath(path, args.inp)} line {prob[1]}: "
              + (f"not JSON: {prob[2]}" if bad == "fail" else "the last line is cut off"), file=sys.stderr)
        if part not in status:
            unowned[path] = bad
            continue
        if bad == "fail" or status[part] == "ok":
            status[part] = bad
        if mode and part in modes and (bad == "fail" or modes[part][mode] == "ok"):
            modes[part][mode] = bad
    prev_cen = census_totals(census(args.previous)[0])
    # The baseline only counts when it is another run than the previous one.
    baseline = args.baseline
    if baseline and args.previous and (
            os.path.realpath(baseline) == os.path.realpath(args.previous)
            or (args.baseline_run and args.baseline_run == args.previous_run)):
        baseline = None
    base_cen = census_totals(census(baseline)[0])
    # The divergence ledger's hit audit, over full runs (those with the integrationtest part
    # run to the end: an incomplete one would count missing statements as missing hits).
    ledger, ledger_problems = check_rulings.load(args.rulings)
    ledger_problems += check_rulings.check(ledger) if ledger else []
    full = "integrationtest" in expected and status.get("integrationtest") in ("ok", "fail")
    if ledger_problems:
        for why in ledger_problems:
            print(f"rulings: {why}")
        status[next(iter(status))] = "fail"
        rl_errors, rl_warnings, rl_table, rl_cur = ledger_problems, [], [], None
    else:
        rl_errors, rl_warnings, rl_table, rl_cur = rulings_audit(
            ledger, args.inp, args.rulings_history, full, args.today)
    if rl_errors and not ledger_problems:
        status["integrationtest"] = "fail"
        for why in rl_errors:
            print(f"rulings: {why}")
    if full and rl_cur is not None:
        with open(os.path.join(os.path.dirname(os.path.abspath(args.out)), check_rulings.RUN_FILE), "w") as f:
            f.write("id\thits\n")
            for rid, n in sorted(rl_cur.items()):
                f.write(f"{rid}\t{n}\n")

    cur_ab, prev_ab = load(args.inp, "ab-classified.json"), load(args.previous, "ab-classified.json")
    cur_sb, prev_sb = load(args.inp, "sysbench.json"), load(args.previous, "sysbench.json")
    cur_it, prev_it = integration(args.inp, accepted), integration(args.previous, accepted)
    cur_routes, prev_routes = strict_routes(args.inp), strict_routes(args.previous)
    cur_new, prev_new = strict_new_per_workload(args.inp), strict_new_per_workload(args.previous)
    cur_tpch_t, prev_tpch_t = load(args.inp, "tpch-time.json"), load(args.previous, "tpch-time.json")
    cur_tpch_fb_t, prev_tpch_fb_t = load(args.inp, "tpch-fallback-time.json"), load(args.previous, "tpch-fallback-time.json")
    cur_tpcc = load(args.inp, "tpcc-classified.json")
    cur_tpcc_fb = load(args.inp, "tpcc-fallback-classified.json")
    cur_tpcc_strict = load(args.inp, "tpcc-strict-classified.json")
    regressed = regressions(cur_ab, prev_ab, cur_sb, prev_sb,
                            cur_tpch_t, prev_tpch_t,
                            cur_it, prev_it, cur_new, prev_new,
                            cur_tpch_fb_t, prev_tpch_fb_t,
                            cur_tpcc, load(args.previous, "tpcc-classified.json"),
                            cur_tpcc_fb, load(args.previous, "tpcc-fallback-classified.json"),
                            cur_tpcc_strict, load(args.previous, "tpcc-strict-classified.json"))
    regressed += census_regressions(census_totals(cen_rows), prev_cen)
    # Still worse than the last GREEN (or accepted) run: a regression stays reported until it
    # is fixed or accepted, also when the previous run was already as bad.
    base_regressed = []
    if baseline:
        base_regressed = regressions(cur_ab, load(baseline, "ab-classified.json"),
                                     cur_sb, load(baseline, "sysbench.json"),
                                     cur_tpch_t, load(baseline, "tpch-time.json"),
                                     cur_it, integration(baseline, accepted),
                                     cur_new, strict_new_per_workload(baseline),
                                     cur_tpch_fb_t, load(baseline, "tpch-fallback-time.json"),
                                     cur_tpcc, load(baseline, "tpcc-classified.json"),
                                     cur_tpcc_fb, load(baseline, "tpcc-fallback-classified.json"),
                                     cur_tpcc_strict, load(baseline, "tpcc-strict-classified.json"))
        base_regressed += census_regressions(census_totals(cen_rows), base_cen)
    # An expired cosmetic ruling (still firing or not) is a warning: yellow, not a pass.
    regressed += [f"divergence ledger: {w}" for w in rl_warnings]
    # Plan stability against the repository baseline (#856, ROADMAP §7.2 layer 3): yellow warning
    # (REGRESSED), not RED; a PR that intentionally changes a plan explains why and updates the baseline.
    cur_ps = plan_stability(cur_pm, plan_match.load_baseline(args.plan_baseline))
    regressed += plan_stability_warnings(cur_ps)
    if any(s == "fail" for s in status.values()) or "fail" in unowned.values():
        verdict, code = "RED", 1
    elif any(s in ("incomplete", "missing") for s in status.values()) or unowned:
        verdict, code = "INCOMPLETE", 2
    elif regressed or base_regressed:
        verdict, code = "REGRESSED", 2
    else:
        verdict, code = "GREEN", 0
    meaning = {
        "RED": "wrong results, mismatches or new inconsistencies",
        "INCOMPLETE": "some parts did not run fully; this is not a pass",
        "REGRESSED": "worse than the last run or the baseline",
        "GREEN": "every part ran; no wrong results, no regressions",
    }[verdict]

    lines = [f"**{verdict}**: {meaning}.\n", f"# {args.title}\n"]
    if args.commit:
        lines.append(f"Commit `{args.commit}`.\n")
    tikv_line = tikv_header_line(args.inp, expected, args.tikv)
    if tikv_line:
        lines.append(tikv_line)
    icon = {"ok": "ok", "fail": "**FAIL**", "incomplete": "**INCOMPLETE**", "missing": "**MISSING**"}
    if modes:
        # Each mode of a side-by-side part on its own: a red fallback round next to a green off
        # round, or the reverse (#706).
        lines.append("| part | status | `--new-stack=off` | `--new-stack=fallback` |")
        lines.append("|---|---|---|---|")
        for p in expected:
            ms = modes.get(p, {})
            cells = [icon.get(ms[m], ms[m]) if m in ms else "" for m in MODES]
            lines.append(f"| {p} | {icon.get(status[p], status[p])} | {cells[0]} | {cells[1]} |")
        lines.append("")
        by_mode = mode_verdicts(modes)
        lines.append("By mode (parts: " + ", ".join(modes) + "): " + "; ".join(
            f"`--new-stack={m}` " + (f"**{v}** ({', '.join(ps)})" if ps else v)
            for m, (v, ps) in by_mode.items()) + ".\n")
    else:
        lines.append("| part | status |")
        lines.append("|---|---|")
        for p in expected:
            lines.append(f"| {p} | {icon.get(status[p], status[p])} |")
        lines.append("")
    section_jsonl_problems(args.inp, jsonl_problems, lines, status)
    prev_name = run_name(args.previous, args.previous_run)
    base_name = run_name(baseline, args.baseline_run)
    if prev_name:
        lines.append(f"Compared with the last run: {prev_name}."
                     + (f" Baseline (the last GREEN or accepted run): {base_name}." if base_name else "")
                     + "\n")
    if regressed:
        lines.append(f"Against the last run ({prev_name or 'none'}):")
        lines += [f"- {r}" for r in regressed]
        lines.append("")
    if base_regressed:
        lines.append(f"Against the baseline ({base_name}):")
        lines += [f"- {r}" for r in base_regressed]
        lines.append("")

    section_modes(args.inp, expected, modes, lines)
    if "ab" in expected:
        section_ab(cur_ab, prev_ab, lines)
        section_new_stack(load(args.inp, "ab-strict-classified.json"), cur_routes, prev_routes,
                          strict_blocks(args.inp), load(args.inp, "ab.json"), lines, cur_new, prev_new)
        section_imported(cur_imp, lines)
    if "sysbench" in expected:
        section_sysbench(cur_sb, prev_sb, lines)
    if "faults" in expected:
        section_faults(load(args.inp, "faults-raw.json"), lines, load(args.inp, "faults-fallback-raw.json"))
    if "locks" in expected:
        section_locks(load(args.inp, "locks-raw.json"), lines, load(args.inp, "locks-fallback-raw.json"))
    if "metrics" in expected:
        section_metrics(load(args.inp, "metrics-raw.json"), lines)
    if "tpch" in expected:
        section_tpch(load(args.inp, "tpch-classified.json"), cur_tpch_t, prev_tpch_t, lines,
                     load(args.inp, "tpch-fallback-classified.json"), cur_tpch_fb_t, prev_tpch_fb_t)
    if "tpcc" in expected:
        section_tpcc(load(args.inp, "tpcc.json"), cur_tpcc, cur_tpcc_fb, cur_tpcc_strict,
                     tpcc_strict_routes(args.inp), tpcc_strict_routes(args.previous),
                     tpcc_strict_blocks(args.inp), lines, {m: tpcc_latency(args.inp, m) for m in MODES})
    if "tiflash" in expected:
        cur_tf = load(args.inp, "tiflash-queries.json")
        section_tiflash(load(args.inp, "tiflash.json"), cur_tf, load(args.previous, "tiflash-queries.json"),
                        lines, tiflash_lost(args.inp, cur_tf))
    if any(p in expected for p in PLAN_MATCH_REQUIRED):
        section_plan_match(cur_pm, plan_matches(args.previous), lines)
        with open(os.path.join(os.path.dirname(os.path.abspath(args.out)), "plan-match.json"), "w") as f:
            json.dump(plan_match_summary(cur_pm), f, indent=1)
        if cur_ps:
            section_plan_stability(cur_ps, lines)
            with open(os.path.join(os.path.dirname(os.path.abspath(args.out)), "plan-stability.json"), "w") as f:
                json.dump(plan_stability_summary(cur_ps), f, indent=1)
    if any(p in expected for p in SLOWLOG_MATCH_REQUIRED):
        section_slowlog_match(cur_sl, slowlog_matches(args.previous), lines)
        with open(os.path.join(os.path.dirname(os.path.abspath(args.out)), "slowlog-match.json"), "w") as f:
            json.dump(slowlog_match_summary(cur_sl), f, indent=1)
    if "integrationtest" in expected:
        section_integration(load(args.inp, "integrationtest.json"), cur_it, prev_it, lines, accepted)
    if cen_rows or cen_problems:
        section_census(cen_rows, prev_cen, cen_problems, lines)
    if ledger:
        section_rulings(ledger, rl_cur, ruled_records(args.inp), rl_errors, rl_warnings, rl_table, full,
                        lines)
    write_census_tsv(os.path.join(os.path.dirname(os.path.abspath(args.out)), "census.tsv"), cen_rows,
                     args.commit)
    if not args.previous:
        lines.append("_No previous run to compare with._\n")

    # A run that turned RED: a short notice for #54 (the workflow posts it for a scheduled run
    # that is not published in full).
    notice = os.path.join(os.path.dirname(os.path.abspath(args.out)), "turned-red.md")
    if os.path.exists(notice):
        os.remove(notice)
    if verdict == "RED" and run_verdict(args.previous) != "RED":
        with open(notice, "w") as f:
            other = [f"`{os.path.relpath(p, args.inp)}`: not JSON, and not a file of this run's parts"
                     for p, bad in sorted(unowned.items()) if bad == "fail"]
            f.write(turned_red_notice(args.title, status, wrong, prev_name, modes, other))

    with open(args.out, "w") as f:
        f.write("\n".join(lines))
    print("\n".join(lines))
    with open(os.path.join(os.path.dirname(os.path.abspath(args.out)), "verdict.txt"), "w") as f:
        f.write(verdict + "\n")
    raise SystemExit(code)


if __name__ == "__main__":
    main()
