#!/usr/bin/env python3
"""Runtime metrics parity: /metrics of Go TiDB v8.5.8 (A) and tidb-rs (B) under one workload (#1007).

Metric names, labels and buckets were ported from Go (crates/metrics, docs/adr/0006-metrics.md);
this checks what the two servers actually expose after the same traffic. One deterministic
workload (WORKLOAD below) runs against A and then against B, never at the same time; each side's
status port is scraped before and after its run, and the two windows are compared per metric
family. See README.md next to this file.

    tools/ab/metrics/metrics_parity.py --a 127.0.0.1:27000 --a-status 127.0.0.1:33080 \
        --b 127.0.0.1:27001 --b-status 127.0.0.1:10081 \
        [--expected expected.json] [--json out.json] [--dump-dir DIR] [--idle 35]

Rounds: `self-check` (A against A) and `tidb-rs` (A against B).

The self-check calibrates; it is not a gate for series. Go runs periodic jobs on timers of a
minute and more (the GC worker's leader check, TTL timers, stats health, DistTask), and whether
one lands in a window is timing. A series that Go's two self-check windows did not both move by
the same amount is *unstable* in this run: the later round compares it only by whether its family
exists, and lists it. So is a series Go moves in the later round that the self-check did not see
both windows move: it cannot be the workload's. The self-check still reports a family-level
difference (a family missing or only on one side, its type, help or label names) and a statement
outcome, and more than --max-unstable unstable series (the harness or the cluster is not steady).
A series of DELTA_FAMILIES is moved by client statements and connections alone, so it is never
timing noise: if Go's two windows disagree on one, the self-check reports it
(`unstable_deterministic`), because the harness is the likely cause. Neither that nor the cap can
be allow-listed.

The tidb-rs round runs only the workload steps that tidb-rs does not answer with 1235 (not
supported) in the warm-up; the others are listed as dropped.

Compared per family that a round's workload moved on A (or moved on B, when A has the family):
- presence on B with the same type, help text and label names;
- the label-value tuples of the series the workload moved, on each side;
- for the deterministic families of DELTA_FAMILIES, the change of every moved series; for every
  histogram and summary, the change of its `_count` (sums and buckets are not compared);
- families B has and A does not are reported; families only A has, that the workload did not
  move, are listed for information.
Series that moved while nothing ran (an idle window of --idle seconds on each side, before its
run: Go's background sessions and timers, its scrape counter) are left out. The idle window is
longer than Go's longest background timer the workload's families can see (BACKGROUND_PERIOD), so
each of those timers fires in it at least once. One check is made on the series left out: if the
workload moved one on A by at least SILENT_MIN and SILENT_RATIO times as much as the idle window
did, and B's stayed still, B does not record it (`silent_on_b`).

Every difference is a line `<round> <kind> <family> <detail>`; expected.json allow-lists the
tolerated ones, each with a one-line reason.

Exit status:
- 1: a difference expected.json does not list (in any round; in the self-check only the
  family-level and outcome kinds, an unstable deterministic series, and the unstable cap);
- 2: nothing new, but the run is incomplete: a scrape or the workload failed to run on a side,
  or the workload moved no family at all on A;
- 0: every round ran and nothing new was found.
"""

import argparse
import fnmatch
import gzip
import json
import math
import os
import re
import struct
import sys
import threading
import time
import urllib.request

try:
    import pymysql
except ImportError:  # parsing and comparing need no driver (tests, CI's check job)
    pymysql = None

DB = "sbtest"
TABLE = "sbtest1"
# Ids of sbtest1 as scripts/sysbench-prepare.sh loads it (1..100000, 8 regions, a boundary at
# 12501): both sides read the same rows, some of them next to a region boundary.
POINT_IDS = (1, 17, 4242, 12500, 12501, 50000, 99999)
RANGES = ((10, 19), (12495, 12504), (99990, 99999))
# tidb_slow_log_threshold is 300 ms by default on both sides (crates/metrics SLOW_THRESHOLD).
SLOW_SLEEP = 0.5
# KILL QUERY: the victim sleeps this long; the killer waits KILL_AFTER seconds first.
KILL_SLEEP, KILL_AFTER = 5, 1.0
ER_NOT_SUPPORTED_YET = 1235
# Seconds: the longest period of a Go background timer that moves a family a round may compare.
# Go v8.5.8 rebuilds its sysvar cache every 30 s (pkg/domain/domain.go:2041, counted in
# tidb_domain_load_sysvarcache_total); the log-backup advancer ticks every 12 s
# (br/pkg/streamhelper/config/command_conf.go:37, tidb_log_backup_advancer_tick_duration_sec). A
# periodic timer fires at least once in any window longer than its period, so an idle window of
# BACKGROUND_PERIOD plus a margin sees every one of them, and their series are masked as background.
BACKGROUND_PERIOD = 30.0
IDLE_MARGIN = 5.0

# Families whose value changes are compared series by series: those a deterministic workload
# moves by the same amount on any server that behaves like Go (statements, commands, errors,
# connections). Histograms and summaries are compared by their `_count` in any case.
DELTA_FAMILIES = {
    "tidb_server_query_total": "commands by type and result",
    "tidb_executor_statement_total": "statements by type",
    "tidb_server_execute_error_total": "statement errors by type",
    "tidb_server_disconnection_total": "disconnections by result",
    "tidb_server_connections": "open connections (a gauge: back where it started)",
    "tidb_server_plan_cache_total": "plan cache hits",
    "tidb_server_plan_cache_miss_total": "plan cache misses",
}
# Not in DELTA_FAMILIES although a counter: tidb_executor_expensive_total. Go counts an expensive
# executor whenever one is built (pkg/executor/builder.go:1645, :2097, :2578, ...), for its own
# internal SQL too (stats, TTL, GC), so its moves follow Go's background jobs, not the workload.
# The families above count client statements only: CountStmtNode returns for internal SQL
# (pkg/executor/compiler.go:193), the non-prepared plan cache skips it (pkg/planner/optimize.go:78),
# and the server families count client connections and commands.

# When a background series counts as moved by the workload: by at least this much, and by this many
# times what the idle window (which is longer than the workload) moved it.
SILENT_MIN, SILENT_RATIO = 10, 4

# The kinds that compare series; in the self-check they mark a series unstable instead.
SERIES_KINDS = ("series_only_a", "series_only_b", "delta", "count")
# More unstable series than this in the self-check is itself a difference. The most seen so far
# was 25 (weekly run 48935021155: the GC worker's leader check and the TTL timer refresh landed
# in one of Go's two windows); a harness or cluster that is not steady moves far more.
MAX_UNSTABLE = 40

KINDS = {
    "missing_on_b": "the workload moved the family on A; B does not have it",
    "only_on_b": "B has the family; A does not",
    "type": "the family's type differs",
    "help": "the family's help text differs",
    "label_names": "the family's label names differ",
    "series_only_a": "a series the workload moved on A, not on B",
    "series_only_b": "a series the workload moved on B, not on A",
    "delta": "a deterministic series moved by another amount",
    "silent_on_b": "a background series the workload clearly moved on A stayed still on B",
    "count": "a histogram's or summary's _count moved by another amount",
    "outcome": "a workload statement ended differently (ok or the error code)",
    "unstable": "self-check: more series differ between Go's two windows than --max-unstable",
    "unstable_deterministic": "self-check: a series of DELTA_FAMILIES differs between Go's two windows",
}
# Differences that say the harness itself is broken; expected.json cannot list them.
HARNESS_KINDS = ("unstable", "unstable_deterministic")

# ---------------------------------------------------------------------------------------------
# The Prometheus text format (version 0.0.4, what both servers write).

_NAME = re.compile(r"[a-zA-Z_:][a-zA-Z0-9_:]*")
_LABEL = re.compile(r"[a-zA-Z_][a-zA-Z0-9_]*")
_ESCAPES = {"\\": "\\", '"': '"', "n": "\n"}


def parse_sample(line):
    """(name, [(label, value)], value) of one sample line."""
    m = _NAME.match(line)
    if not m:
        raise ValueError(f"not a sample: {line!r}")
    name, i, labels = m.group(0), m.end(), []
    if i < len(line) and line[i] == "{":
        i += 1
        while True:
            while i < len(line) and line[i] in " \t":
                i += 1
            if i < len(line) and line[i] == "}":
                i += 1
                break
            lm = _LABEL.match(line, i)
            if not lm:
                raise ValueError(f"bad label at {i}: {line!r}")
            i = lm.end()
            while line[i] in " \t":
                i += 1
            if line[i] != "=":
                raise ValueError(f"expected = at {i}: {line!r}")
            i += 1
            while line[i] in " \t":
                i += 1
            if line[i] != '"':
                raise ValueError(f"expected a quote at {i}: {line!r}")
            i += 1
            val = []
            while line[i] != '"':
                if line[i] == "\\":
                    i += 1
                    val.append(_ESCAPES.get(line[i], "\\" + line[i]))
                else:
                    val.append(line[i])
                i += 1
            i += 1
            labels.append((lm.group(0), "".join(val)))
            while i < len(line) and line[i] in " \t":
                i += 1
            if i < len(line) and line[i] == ",":
                i += 1
    rest = line[i:].split()
    if not rest:
        raise ValueError(f"no value: {line!r}")
    return name, labels, float(rest[0])


def parse_text(text):
    """{family: {"type", "help", "labels": sorted label names, "series": {key: value}}} of a
    Prometheus text page. A series' key is its sorted (label, value) pairs; a histogram's or a
    summary's series is its `_count` (buckets, quantiles and sums are left out, `le` and
    `quantile` are not label names)."""
    fams = {}

    def family(name):
        return fams.setdefault(name, {"type": "untyped", "help": None, "labels": set(), "series": {}})

    for raw in text.splitlines():
        line = raw.strip()
        if not line:
            continue
        if line.startswith("#"):
            parts = line.split(None, 3)
            if len(parts) >= 3 and parts[1] in ("HELP", "TYPE"):
                f = family(parts[2])
                rest = parts[3] if len(parts) > 3 else ""
                if parts[1] == "HELP":
                    f["help"] = rest
                else:
                    f["type"] = rest.strip()
            continue
        name, labels, value = parse_sample(line)
        base, suffix = name, ""
        for s in ("_bucket", "_count", "_sum"):
            if name.endswith(s) and fams.get(name[: -len(s)], {}).get("type") in ("histogram", "summary"):
                base, suffix = name[: -len(s)], s
                break
        f = family(base)
        kept = tuple(sorted((k, v) for k, v in labels if k not in ("le", "quantile")))
        f["labels"].update(k for k, _ in kept)
        if f["type"] in ("histogram", "summary"):
            if suffix == "_count":
                f["series"][kept] = value
        else:
            f["series"][kept] = value
    for f in fams.values():
        f["labels"] = sorted(f["labels"])
    return fams


def render(key):
    """`{a="x",b="y"}` of a series key (`{}` for none)."""
    return "{" + ",".join(f'{k}="{v}"' for k, v in key) + "}"


def same(x, y):
    if math.isnan(x) and math.isnan(y):
        return True
    return x == y or abs(x - y) <= 1e-9 * max(abs(x), abs(y))


def moved(before, after):
    """{family: {series key}} of the series whose value changed between two parsed pages, or
    that appeared."""
    out = {}
    for fam, f in after.items():
        prev = before.get(fam, {}).get("series", {})
        keys = {k for k, v in f["series"].items() if k not in prev or not same(prev[k], v)}
        if keys:
            out[fam] = keys
    return out


def without(moves, background):
    """`moves` without the (family, key) pairs in `background`."""
    out = {}
    for fam, keys in moves.items():
        kept = {k for k in keys if (fam, k) not in background}
        if kept:
            out[fam] = kept
    return out


def change(before, after, fam, key):
    a = after.get(fam, {}).get("series", {}).get(key, 0.0)
    b = before.get(fam, {}).get("series", {}).get(key, 0.0)
    return a - b


def num(x):
    return str(int(x)) if float(x).is_integer() else repr(x)


def compare(a_before, a_after, b_before, b_after, background=frozenset(), a_end=None, calib=None):
    """(differences, info) between A's window (a_before -> a_after) and B's. A difference is
    (kind, family, detail). info: the families compared, those only A has and the workload did
    not move, the number of background series left out, and the unstable series skipped.

    `calib`: the self-check's (stable, unstable) sets of (family, key), see calibrate(). With
    it, a series in `unstable`, or one A moved that is not in `stable`, is compared only by
    whether its family exists (no series_only_*, delta or count).

    `a_end`: A's page scraped again after B's window. A family B has counts as one A has too
    when A has it by then: Go registers some families lazily (a client-go gauge appeared on Go
    between its two windows of the first self-check run), and B's last page is later than
    A's."""
    diffs, skipped = [], set()
    a_moved = without(moved(a_before, a_after), background)
    b_moved = without(moved(b_before, b_after), background)
    families = set(a_moved) | {f for f in b_moved if f in a_after}
    for fam in sorted(families):
        fa, fb = a_after[fam], b_after.get(fam)
        if fb is None:
            diffs.append(("missing_on_b", fam, ""))
            continue
        for kind, attr in (("type", "type"), ("help", "help"), ("label_names", "labels")):
            if fa[attr] != fb[attr]:
                diffs.append((kind, fam, f"A: {fa[attr]!r} / B: {fb[attr]!r}"))
        ka, kb = a_moved.get(fam, set()), b_moved.get(fam, set())
        if calib is not None:
            stable, unstable = calib
            shaky = {k for k in ka | kb if (fam, k) in unstable or (k in ka and (fam, k) not in stable)}
            skipped.update((fam, k) for k in shaky)
            ka, kb = ka - shaky, kb - shaky
        for k in sorted(ka - kb):
            diffs.append(("series_only_a", fam, render(k)))
        for k in sorted(kb - ka):
            diffs.append(("series_only_b", fam, render(k)))
        hist = fa["type"] in ("histogram", "summary")
        if hist or fam in DELTA_FAMILIES:
            for k in sorted(ka & kb):
                da, db = change(a_before, a_after, fam, k), change(b_before, b_after, fam, k)
                if not same(da, db):
                    diffs.append(("count" if hist else "delta", fam, f"{render(k)} A: {num(da)} / B: {num(db)}"))
    for fam in sorted(set(b_after) - set(a_after) - set(a_end or ())):
        diffs.append(("only_on_b", fam, ""))
    info = {
        "compared": sorted(families),
        "only_on_a": sorted(f for f in a_after if f not in b_after and f not in a_moved),
        "background": len(background),
        "unstable": sorted(f + render(k) for f, k in skipped),
    }
    return diffs, info


def calibrate(a_before, a_after, b_before, b_after, background=frozenset()):
    """The self-check's (stable, unstable) sets of (family, key): two windows of the same server
    under the same workload. Stable: moved in both windows, by the same amount where the amount
    is compared (DELTA_FAMILIES, histograms, summaries). Unstable: moved in one window only, or
    by different amounts."""
    a_moved = without(moved(a_before, a_after), background)
    b_moved = without(moved(b_before, b_after), background)
    stable, unstable = set(), set()
    for fam in set(a_moved) | set(b_moved):
        ka, kb = a_moved.get(fam, set()), b_moved.get(fam, set())
        unstable.update((fam, k) for k in ka ^ kb)
        f = a_after.get(fam) or b_after[fam]
        valued = f["type"] in ("histogram", "summary") or fam in DELTA_FAMILIES
        for k in ka & kb:
            if valued and not same(change(a_before, a_after, fam, k), change(b_before, b_after, fam, k)):
                unstable.add((fam, k))
            else:
                stable.add((fam, k))
    return frozenset(stable), frozenset(unstable)


def background_of(*windows):
    """{(family, key)} of the series that moved in any of the (before, after) idle windows."""
    out = set()
    for before, after in windows:
        for fam, keys in moved(before, after).items():
            out.update((fam, k) for k in keys)
    return frozenset(out)


def silent_on_b(a_idle, a_before, a_after, b_before, b_after):
    """The series that moved in A's idle window (so compare() leaves them out) but that A's
    workload moved far more, while B, which has the family, did not move them at all."""
    diffs = []
    for fam, keys in sorted(moved(a_idle, a_before).items()):
        if fam not in b_after:
            continue
        for k in sorted(keys):
            idle, da = abs(change(a_idle, a_before, fam, k)), abs(change(a_before, a_after, fam, k))
            if da >= SILENT_MIN and da >= SILENT_RATIO * idle and change(b_before, b_after, fam, k) == 0:
                diffs.append(("silent_on_b", fam, f"{render(k)} A: {num(da)} (idle: {num(idle)}) / B: 0"))
    return diffs


def compare_outcomes(a, b):
    """Differences between the workload's outcomes on A and on B ({step: [[label, outcome]]})."""
    diffs = []
    for step in a:
        la, lb = a.get(step, []), b.get(step, [])
        for i in range(max(len(la), len(lb))):
            xa = la[i] if i < len(la) else [None, "not run"]
            xb = lb[i] if i < len(lb) else [None, "not run"]
            if xa[1] != xb[1]:
                diffs.append(("outcome", step, f"{xa[0] or xb[0]}: A: {xa[1]} / B: {xb[1]}"))
    return diffs


# ---------------------------------------------------------------------------------------------
# The allow-list.

ENTRY_KEYS = {"family", "kinds", "match", "rounds", "reason"}


def load_expected(path):
    """The allow-list entries of expected.json. Each has a family glob, the kinds it covers, a
    one-line reason and optionally a regex searched in the detail and the rounds it covers. The
    kinds are required: an entry for one kind of difference must not hide another kind (a
    family that goes missing, a changed help text) in the same family."""
    with open(path) as f:
        doc = json.load(f)
    entries = doc.get("allow", [])
    problems = []
    for i, e in enumerate(entries):
        where = f"allow[{i}]"
        extra = set(e) - ENTRY_KEYS
        if extra:
            problems.append(f"{where}: unknown keys {sorted(extra)}")
        if not e.get("family"):
            problems.append(f"{where}: no family")
        reason = e.get("reason", "")
        if not reason.strip() or "\n" in reason:
            problems.append(f"{where}: needs a one-line reason")
        if not e.get("kinds"):
            problems.append(f"{where}: needs kinds")
        for k in HARNESS_KINDS:
            if k in e.get("kinds", []):
                problems.append(f"{where}: {k} points to the harness and cannot be allow-listed")
        for k in e.get("kinds", []):
            if k not in KINDS:
                problems.append(f"{where}: unknown kind {k!r}")
        if "match" in e:
            try:
                re.compile(e["match"])
            except re.error as err:
                problems.append(f"{where}: bad match regex: {err}")
    if problems:
        raise ValueError("; ".join(problems))
    return entries


def allowed_by(entries, round_name, kind, family, detail):
    """The index of the first entry covering this difference, or None."""
    for i, e in enumerate(entries):
        if not fnmatch.fnmatchcase(family, e["family"]):
            continue
        if e.get("kinds") and kind not in e["kinds"]:
            continue
        if e.get("rounds") and round_name not in e["rounds"]:
            continue
        if e.get("match") and not re.search(e["match"], detail):
            continue
        return i
    return None


def line_of(round_name, kind, family, detail):
    return f"{round_name} {kind} {family}" + (f" {detail}" if detail else "")


# ---------------------------------------------------------------------------------------------
# The workload. Each step records [label, outcome] per statement: "ok" or "error <code>".


def connect(ep, db=DB):
    host, port = ep.rsplit(":", 1)
    return pymysql.connect(host=host, port=int(port), user="root", database=db, autocommit=True,
                           connect_timeout=5, read_timeout=60)


def outcome_of(e):
    code = e.args[0] if getattr(e, "args", None) and isinstance(e.args[0], int) else None
    return f"error {code}" if code is not None else f"error {type(e).__name__}"


def run_sql(conn, sql):
    try:
        with conn.cursor() as c:
            c.execute(sql)
            c.fetchall()
        return "ok"
    except Exception as e:  # noqa: BLE001 - every failure is an outcome to compare
        return outcome_of(e)


# The binary protocol (COM_STMT_*), which PyMySQL does not speak, on top of its packet layer:
# prepared statements must reach the server as COM_STMT_PREPARE / COM_STMT_EXECUTE, as sysbench's
# and drivers' prepared statements do.
COM_STMT_PREPARE, COM_STMT_EXECUTE, COM_STMT_CLOSE = 0x16, 0x17, 0x19
MYSQL_TYPE_LONGLONG = 0x08


def lenenc_int(data, pos=0):
    """(value, next position) of a length-encoded integer."""
    first = data[pos]
    if first < 0xFB:
        return first, pos + 1
    size = {0xFC: 2, 0xFD: 3, 0xFE: 8}[first]
    return int.from_bytes(data[pos + 1:pos + 1 + size], "little"), pos + 1 + size


def is_eof(data):
    return data[:1] == b"\xfe" and len(data) < 9


def stmt_prepare(conn, sql):
    """(statement id, number of parameters) of a COM_STMT_PREPARE. PyMySQL does not ask for
    CLIENT_DEPRECATE_EOF, so the parameter and column definitions each end with an EOF packet."""
    conn._execute_command(COM_STMT_PREPARE, sql)
    first = conn._read_packet().get_all_data()
    if first[:1] != b"\x00":
        raise RuntimeError(f"unexpected COM_STMT_PREPARE response {first[:1].hex()}")
    stmt_id, ncols, nparams = struct.unpack_from("<IHH", first, 1)
    for n in (nparams, ncols):
        for _ in range(n + 1 if n else 0):
            conn._read_packet()
    return stmt_id, nparams


def execute_payload(stmt_id, params):
    """COM_STMT_EXECUTE's payload (after the command byte): no cursor, one iteration, every
    parameter a signed BIGINT, none NULL."""
    out = struct.pack("<IBI", stmt_id, 0, 1)
    if params:
        out += bytes((len(params) + 7) // 8) + b"\x01"
        out += b"".join(struct.pack("<BB", MYSQL_TYPE_LONGLONG, 0) for _ in params)
        out += b"".join(struct.pack("<q", v) for v in params)
    return out


def stmt_execute(conn, stmt_id, params):
    """The number of rows a COM_STMT_EXECUTE returned (0 for an OK packet)."""
    conn._execute_command(COM_STMT_EXECUTE, execute_payload(stmt_id, params))
    first = conn._read_packet().get_all_data()
    if first[:1] == b"\x00":
        return 0
    ncols, _ = lenenc_int(first)
    for _ in range(ncols + 1):  # column definitions + EOF
        conn._read_packet()
    rows = 0
    while not is_eof(conn._read_packet().get_all_data()):
        rows += 1
    return rows


def stmt_close(conn, stmt_id):
    conn._execute_command(COM_STMT_CLOSE, struct.pack("<I", stmt_id))


def prepared(conn, rec, label, sql, param_sets):
    try:
        stmt_id, _ = stmt_prepare(conn, sql)
        rec.append([f"{label} prepare", "ok"])
    except Exception as e:  # noqa: BLE001
        rec.append([f"{label} prepare", outcome_of(e)])
        return
    for params in param_sets:
        try:
            stmt_execute(conn, stmt_id, params)
            rec.append([f"{label} execute {params}", "ok"])
        except Exception as e:  # noqa: BLE001
            rec.append([f"{label} execute {params}", outcome_of(e)])
    try:
        stmt_close(conn, stmt_id)
        rec.append([f"{label} close", "ok"])
    except Exception as e:  # noqa: BLE001
        rec.append([f"{label} close", outcome_of(e)])


def step_connections(ep, conn, rec):
    """Three connections closed with COM_QUIT, one dropped without it."""
    for i in range(3):
        try:
            c = connect(ep)
            c.close()
            rec.append([f"connect + quit #{i + 1}", "ok"])
        except Exception as e:  # noqa: BLE001
            rec.append([f"connect + quit #{i + 1}", outcome_of(e)])
    try:
        c = connect(ep)
        c._force_close()
        rec.append(["connect + drop", "ok"])
    except Exception as e:  # noqa: BLE001
        rec.append(["connect + drop", outcome_of(e)])


def step_text_point_get(ep, conn, rec):
    for i in POINT_IDS:
        rec.append([f"text point get {i}", run_sql(conn, f"SELECT c FROM {TABLE} WHERE id = {i}")])


def step_text_range_scan(ep, conn, rec):
    for lo, hi in RANGES:
        rec.append([f"text range scan {lo}..{hi}",
                    run_sql(conn, f"SELECT id, k FROM {TABLE} WHERE id BETWEEN {lo} AND {hi} ORDER BY id")])


def step_prepared_point_get(ep, conn, rec):
    prepared(conn, rec, "prepared point get", f"SELECT c FROM {TABLE} WHERE id = ?", [(i,) for i in POINT_IDS])


def step_prepared_range_scan(ep, conn, rec):
    prepared(conn, rec, "prepared range scan", f"SELECT id, k FROM {TABLE} WHERE id BETWEEN ? AND ? ORDER BY id",
             list(RANGES))


def step_syntax_error(ep, conn, rec):
    rec.append(["syntax error", run_sql(conn, f"SELEC c FROM {TABLE} WHERE id = 1")])


def step_show(ep, conn, rec):
    rec.append(["show databases", run_sql(conn, "SHOW DATABASES")])
    rec.append(["show tables", run_sql(conn, "SHOW TABLES")])


def step_set(ep, conn, rec):
    rec.append(["set user variable", run_sql(conn, "SET @metrics_parity = 1")])
    rec.append(["set names", run_sql(conn, "SET NAMES utf8mb4")])


def step_slow_query(ep, conn, rec):
    rec.append([f"slow query sleep({SLOW_SLEEP})", run_sql(conn, f"SELECT SLEEP({SLOW_SLEEP})")])


def step_kill_query(ep, conn, rec):
    """A second connection sleeps KILL_SLEEP s; after KILL_AFTER s this one sends KILL QUERY."""
    try:
        victim = connect(ep)
    except Exception as e:  # noqa: BLE001
        rec.append(["kill query: victim connects", outcome_of(e)])
        return
    try:
        with victim.cursor() as c:
            c.execute("SELECT CONNECTION_ID()")
            conn_id = c.fetchone()[0]
        rec.append(["kill query: victim's connection_id()", "ok"])
    except Exception as e:  # noqa: BLE001
        rec.append(["kill query: victim's connection_id()", outcome_of(e)])
        victim.close()
        return
    result = {}
    t = threading.Thread(target=lambda: result.setdefault("out", run_sql(victim, f"SELECT SLEEP({KILL_SLEEP})")))
    t.start()
    time.sleep(KILL_AFTER)
    rec.append(["kill query", run_sql(conn, f"KILL QUERY {conn_id}")])
    t.join(KILL_SLEEP + 10)
    rec.append([f"kill query: victim's sleep({KILL_SLEEP})", result.get("out", "still running")])
    try:
        victim.close()
    except Exception:  # noqa: BLE001
        pass


WORKLOAD = [
    ("connections", step_connections),
    ("text point get", step_text_point_get),
    ("text range scan", step_text_range_scan),
    ("prepared point get", step_prepared_point_get),
    ("prepared range scan", step_prepared_range_scan),
    ("syntax error", step_syntax_error),
    ("show", step_show),
    ("set", step_set),
    ("slow query", step_slow_query),
    ("kill query", step_kill_query),
]


def run_workload(ep, steps):
    """{step: [[label, outcome]]} of the steps run in order on one main connection."""
    out = {}
    try:
        conn = connect(ep)
    except Exception as e:  # noqa: BLE001
        return {name: [["main connection", outcome_of(e)]] for name, _ in steps}
    for name, fn in steps:
        rec = out.setdefault(name, [])
        try:
            fn(ep, conn, rec)
        except Exception as e:  # noqa: BLE001 - a step that broke is an outcome too
            rec.append(["step failed", outcome_of(e)])
    try:
        conn.close()
    except Exception:  # noqa: BLE001
        pass
    return out


def supported(outcomes):
    """The steps none of whose statements answered 1235 (not supported)."""
    bad = f"error {ER_NOT_SUPPORTED_YET}"
    return [name for name, rec in outcomes.items() if all(o != bad for _, o in rec)]


# ---------------------------------------------------------------------------------------------
# Rounds.


def scrape(status):
    with urllib.request.urlopen(f"http://{status}/metrics", timeout=10) as r:
        return r.read().decode("utf-8", "replace")


def one_side(ep, status, steps, idle, settle, dump, tag):
    """Idle window then workload window on one server: (idle before, idle after, after the run,
    outcomes). The pages are written to `dump` as <tag>-{idle,before,after}.prom.gz."""
    def page(phase):
        text = scrape(status)
        if dump:
            with gzip.open(os.path.join(dump, f"{tag}-{phase}.prom.gz"), "wt") as f:
                f.write(text)
        return parse_text(text)

    idle_page = page("idle")
    time.sleep(idle)
    before = page("before")
    outcomes = run_workload(ep, steps)
    time.sleep(settle)
    return idle_page, before, page("after"), outcomes


def run_round(name, a, b, steps, args, entries, used, calib=None, calibrating=False):
    """One round: A's window, then B's, compared. Returns (its JSON record, the calibration):
    with `calibrating` (the self-check) the series kinds become the unstable series and the
    calibration is returned; otherwise `calib` is applied and None returned."""
    rec = {"name": name, "a": a[0], "b": b[0], "steps": [s for s, _ in steps]}
    try:
        a_idle, a_before, a_after, a_out = one_side(*a, steps, args.idle, args.settle, args.dump_dir, f"{name}-a")
        b_idle, b_before, b_after, b_out = one_side(*b, steps, args.idle, args.settle, args.dump_dir, f"{name}-b")
        end_text = scrape(a[1])
        if args.dump_dir:
            with gzip.open(os.path.join(args.dump_dir, f"{name}-a-end.prom.gz"), "wt") as f:
                f.write(end_text)
        a_end = parse_text(end_text)
    except Exception as e:  # noqa: BLE001
        rec["incomplete"] = f"{name}: scrape failed: {e}"
        return rec, None
    bg = background_of((a_idle, a_before), (b_idle, b_before))
    diffs, info = compare(a_before, a_after, b_before, b_after, bg, a_end, None if calibrating else calib)
    diffs += compare_outcomes(a_out, b_out)
    out_calib = None
    if not calibrating:
        diffs += silent_on_b(a_idle, a_before, a_after, b_before, b_after)
    if calibrating:
        out_calib = calibrate(a_before, a_after, b_before, b_after, bg)
        diffs = [d for d in diffs if d[0] not in SERIES_KINDS]
        # A series of DELTA_FAMILIES is moved by the workload alone (by client statements and
        # connections), so the two windows must agree on it: if not, the harness is broken (the
        # workload ran differently, or a page was scraped at the wrong moment), not Go's timers.
        harness = sorted((f, k) for f, k in out_calib[1] if f in DELTA_FAMILIES)
        info["unstable"] = sorted(f + render(k) for f, k in out_calib[1] if f not in DELTA_FAMILIES)
        info["unstable_deterministic"] = [f + render(k) for f, k in harness]
        for f, k in harness:
            diffs.append(("unstable_deterministic", f,
                          f"{render(k)} A: {num(change(a_before, a_after, f, k))} / "
                          f"B: {num(change(b_before, b_after, f, k))}: a deterministic series differs between "
                          "Go's two windows; the harness is the likely cause, not Go's timers"))
        cap = getattr(args, "max_unstable", MAX_UNSTABLE)
        if len(out_calib[1]) > cap:
            diffs.append(("unstable", "*", f"{len(out_calib[1])} series differ between Go's two windows "
                                           f"(more than --max-unstable {cap})"))
    rec.update(info)
    rec["outcomes"] = {"A": a_out, "B": b_out}
    rec["differences"] = []
    for kind, fam, detail in diffs:
        i = allowed_by(entries, name, kind, fam, detail)
        if i is not None:
            used.add(i)
        rec["differences"].append({"kind": kind, "family": fam, "detail": detail,
                                   "allowed": entries[i]["reason"] if i is not None else None})
    rec["new"] = sum(1 for d in rec["differences"] if d["allowed"] is None)
    rec["allowed"] = len(rec["differences"]) - rec["new"]
    if not rec["compared"]:
        rec["incomplete"] = f"{name}: the workload moved no metric family on A"
    broken = [s for s, r in a_out.items() if any(lbl in ("main connection", "step failed") for lbl, _ in r)]
    if broken:
        rec["incomplete"] = f"{name}: the workload did not run on A ({', '.join(broken)})"
    return rec, out_calib


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--a", required=True, help="Go TiDB's MySQL host:port")
    ap.add_argument("--a-status", required=True, help="Go TiDB's status host:port")
    ap.add_argument("--b", required=True, help="tidb-rs's MySQL host:port")
    ap.add_argument("--b-status", required=True, help="tidb-rs's status host:port")
    ap.add_argument("--expected", default=os.path.join(os.path.dirname(os.path.abspath(__file__)), "expected.json"))
    ap.add_argument("--json", help="write the results here")
    ap.add_argument("--dump-dir", help="keep every scraped page here (gzipped)")
    ap.add_argument("--idle", type=float, default=BACKGROUND_PERIOD + IDLE_MARGIN,
                    help="seconds of the idle window before each run (longer than BACKGROUND_PERIOD)")
    ap.add_argument("--settle", type=float, default=2.0, help="seconds between a run's end and its scrape")
    ap.add_argument("--no-self-check", action="store_true",
                    help="skip the A-against-A round (and with it the calibration: every series is compared)")
    ap.add_argument("--max-unstable", type=int, default=MAX_UNSTABLE,
                    help="more unstable series than this in the self-check is a difference")
    args = ap.parse_args()
    if pymysql is None:
        sys.exit("metrics_parity.py needs PyMySQL (python3 -m pip install pymysql)")
    if args.dump_dir:
        os.makedirs(args.dump_dir, exist_ok=True)
    entries = load_expected(args.expected)
    a, b = (args.a, args.a_status), (args.b, args.b_status)

    # Warm-up: the whole workload once on every server, so that caches (regions, schema,
    # statistics) are warm before any window. On tidb-rs it also finds the steps it
    # supports: a step any of whose statements it answers with 1235 is left out of the round on
    # both sides (a feature not ported yet, not a metrics difference), and listed.
    run_workload(args.a, WORKLOAD)
    plan = []
    if not args.no_self_check:
        plan.append(("self-check", a, a, WORKLOAD, {}))
    probe = run_workload(args.b, WORKLOAD)
    keep = supported(probe)
    plan.append(("tidb-rs", a, b, [w for w in WORKLOAD if w[0] in keep],
                 {s: probe[s] for s in probe if s not in keep}))

    used, rounds, incomplete, calib = set(), [], [], None
    for name, sa, sb, steps, dropped in plan:
        calibrating = name == "self-check"
        rec, got = run_round(name, sa, sb, steps, args, entries, used, calib, calibrating)
        if calibrating:
            calib = got
        rec["dropped_steps"] = dropped
        rounds.append(rec)
        if rec.get("incomplete"):
            incomplete.append(rec["incomplete"])
        for d in rec.get("differences", []):
            tag = "NEW" if d["allowed"] is None else "allowed"
            print(f"{tag}: {line_of(name, d['kind'], d['family'], d['detail'])}")
        print(f"{name}: {len(rec.get('compared', []))} families compared, {rec.get('new', 0)} new, "
              f"{rec.get('allowed', 0)} allowed, {len(rec.get('only_on_a', []))} only on A (not moved), "
              f"{len(rec.get('unstable', []))} unstable series"
              + (f" and {len(rec['unstable_deterministic'])} unstable deterministic (harness)"
                 if rec.get("unstable_deterministic") else "")
              + (f"; steps answered with 1235, left out: {', '.join(dropped)}" if dropped else ""))
    for why in incomplete:
        print(f"INCOMPLETE: {why}")
    new = [line_of(r["name"], d["kind"], d["family"], d["detail"])
           for r in rounds for d in r.get("differences", []) if d["allowed"] is None]
    unused = [" ".join([e["family"], *e.get("kinds", []), *(f"round {r}" for r in e.get("rounds", []))])
              + f": {e['reason']}" for i, e in enumerate(entries) if i not in used]
    for u in unused:
        print(f"unused allow-list entry: {u}")
    if args.json:
        with open(args.json, "w") as f:
            json.dump({"rounds": rounds, "new_differences": new, "incomplete": incomplete,
                       "unused_allow": unused}, f, indent=1)
    sys.exit(1 if new else 2 if incomplete else 0)


if __name__ == "__main__":
    main()
