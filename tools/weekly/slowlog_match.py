#!/usr/bin/env python3
"""Slow-log and statements-summary field-by-field comparison of the new stack against Go TiDB
(weekly build; specs/D14.2-stmtsummary/spec.md §5.6, #887).

Reuses plan_match.py for connections, sent_digests, snapshot/delta and expected-file helpers.

    slowlog_match.py setup --a host:port --b host:port [--a-file F] [--a-dir DIR] [--b-file F]
            --json slowlog-setup.json
        Runs `SET GLOBAL tidb_slow_log_threshold = 0` on both servers, reads back to confirm 0
        (exit 2 if either fails), and records both slow log file paths.
    slowlog_match.py snapshot --ep host:port [--file F | --setup F --side a|b] [--db DB]
            --json before.json
        Records the slow log file byte offset and statements_summary_history counter totals
        before a workload runs.
    slowlog_match.py collect --a host:port --b host:port [--setup F] [--a-file F] [--b-file F]
            [--db DB] --workload W --part P [--a-before F] [--b-before F]
            [--sent results.jsonl...] [--queries queries.sql] [--expected F]
            --json slowlog-match-W.json
        Compares slow log records (sliced from byte offsets, paired by (Digest, SQL, Prepared),
        k-th to k-th) and statements_summary_history deltas joined on (SCHEMA_NAME, DIGEST,
        PLAN_DIGEST). Decodes Plan / Binary_plan via the Go server (--a), drops runtime/unstable
        columns (actRows, execution info, memory, disk) and compares estRows / estCost within
        1e-4. Exit 0 (ok), 1 (worse than --expected), 2 (incomplete).
    slowlog_match.py expected --in DIR [--expected F] --out F
        Writes slowlog-expected.json from every slowlog-match-*.json under DIR (workloads not
        in DIR keep their entries of --expected).
"""

import argparse
import glob
import json
import os
import re
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
if HERE not in sys.path:
    sys.path.insert(0, HERE)

import plan_match  # noqa: E402

TEXT_LEN = plan_match.TEXT_LEN
EST_ROWS_RTOL = 1e-4

# Slow log lines whose value is the entire rest of the line after "<Name>: " (may contain spaces,
# colons, JSON, SQL, or encoded plans). Every other `# ` line is split into `Key: val` pairs with
# Go's splitByColon (ExecDetails, Cop_*, Rewrite_time + Preproc_subqueries, Exec_retry_*).
SINGLE_VALUE_FIELDS = frozenset({
    "Time",
    "User@Host",
    "Session_alias",
    "DB",
    "Index_names",
    "Stats",
    "Warnings",
    "Blocked_fields",
    "Plan",
    "Plan_digest",
    "Binary_plan",
    "Resource_group",
    "Session_connect_attrs",
    "Prev_stmt",
})

# Slow log fields that change on every run (spec D14.2 §5.6.4 & §5.7 Go-vs-Go stability check)
# and are not compared unless explicitly listed in tidb-rs's `# Blocked_fields:` line (in which
# case they count as `blocked` until their boundary block removes them, spec §5.5).
SLOWLOG_NOT_COMPARED = frozenset({
    "Time",
    "Txn_start_ts",
    "Conn_ID",
    "Query_time",
    "Parse_time",
    "Compile_time",
    "Rewrite_time",
    "Preproc_subqueries_time",
    "Optimize_time",
    "Wait_TS",
    "Exec_retry_time",
    "Cop_time",
    "Process_time",
    "Wait_time",
    "Backoff_time",
    "LockKeys_time",
    "Get_snapshot_time",
    # Confirmed unstable between two Go v8.5.8 runs (spec §5.7): region batching / early-stop
    # under TopN+IndexJoin (TPC-H Q8/Q10/Q21) and async stats load/eviction state.
    "Request_count",
    "Num_cop_tasks",
    "Total_keys",
    "Process_keys",
    "Stats",
    "KV_total",
    "PD_total",
    "Backoff_total",
    "Write_sql_response_total",
    "Request_unit_read",
    "Request_unit_write",
    "Time_queued_by_rc",
    "Tidb_cpu_time",
    "Tikv_cpu_time",
})

# Slow log fields whose Rust tracker accounting differs in exact bytes from Go (spec D14.2 §5.7):
# compared for presence and same-zero-ness, not exact byte value.
SLOWLOG_PRESENCE_ZERO_FIELDS = frozenset({"Mem_max", "Disk_max"})

SLOWLOG_NOT_COMPARED_PREFIXES = (
    "Rocksdb_",
    "Cop_proc_",
    "Cop_wait_",
    "Cop_backoff_",
)

# Runtime-only / unstable columns dropped from decoded Plan and Binary_plan tables (spec §5.6.4
# & §5.7: `actRows` varies across Go runs on early-terminated operators like TPC-H Q21 TopN).
PLAN_DROP_COLS = frozenset({"actRows", "execution info", "memory", "disk"})
# Numeric columns compared within EST_ROWS_RTOL (1e-4): Go's `estRows` and `estCost` both vary
# slightly across runs (e.g. TPC-C orders estCost 1187.73 vs 1187.74 in Go-vs-Go).
PLAN_NUMERIC_TOL_COLS = frozenset({"estRows", "estCost"})

PLAN_WRAP_RE = re.compile(r"^tidb_decode_plan\('(.*)'\)$", re.S)
BINARY_PLAN_WRAP_RE = re.compile(r"^tidb_decode_binary_plan\('(.*)'\)$", re.S)

# Statements summary columns compared (spec D14.2 §5.6.5).
SUMMARY_COUNTER_COLS = (
    "EXEC_COUNT",
    "SUM_ERRORS",
    "SUM_WARNINGS",
    "PLAN_CACHE_HITS",
    "SUM_COP_TASK_NUM",
)
SUMMARY_VALUE_COLS = (
    "STMT_TYPE",
    "TABLE_NAMES",
    "INDEX_NAMES",
    "SAMPLE_USER",
    "PREPARED",
    "PLAN_IN_CACHE",
    "PLAN_IN_BINDING",
    "QUERY_SAMPLE_TEXT",
    "MAX_RESULT_ROWS",
    "MIN_RESULT_ROWS",
    "MAX_TOTAL_KEYS",
    "MAX_PROCESSED_KEYS",
    "AVG_MEM",
    "MAX_MEM",
    "AVG_DISK",
    "MAX_DISK",
    "RESOURCE_GROUP",
    "STORAGE_KV",
    "STORAGE_MPP",
    "PLAN",
    "BINARY_PLAN",
    "PLAN_HINT",
)
SUMMARY_MAX_COLS = frozenset({
    "MAX_RESULT_ROWS",
    "MAX_TOTAL_KEYS",
    "MAX_PROCESSED_KEYS",
    "AVG_MEM",
    "MAX_MEM",
    "AVG_DISK",
    "MAX_DISK",
})
# Summary columns compared for presence and same-zero-ness (Rust vs Go tracker bytes, spec §5.7).
SUMMARY_PRESENCE_ZERO_COLS = frozenset({"AVG_MEM", "MAX_MEM", "AVG_DISK", "MAX_DISK"})
SUMMARY_MIN_COLS = frozenset({"MIN_RESULT_ROWS"})
SUMMARY_BOOL_COLS = frozenset({"PREPARED", "PLAN_IN_CACHE", "PLAN_IN_BINDING", "STORAGE_KV", "STORAGE_MPP"})
# Boolean columns aggregated with max() across 30-minute summary windows. PLAN_IN_CACHE reflects
# the last execution in Go (pkg/util/stmtsummary/statement_summary.go:877-882), so it is taken
# from the newest window alongside sample columns instead of max().
SUMMARY_MAX_BOOL_COLS = SUMMARY_BOOL_COLS - {"PLAN_IN_CACHE"}
SUMMARY_COMPARED_COLS = SUMMARY_COUNTER_COLS + SUMMARY_VALUE_COLS
# Non-volatile columns refused by tidb-rs as blocked (spec §3.4, §5.6.5): not queried, counted
# as `blocked` on every paired summary row. Empty once PLAN_HINT is collected (#878).
SUMMARY_BLOCKED_COLS = ()
# Confirmed unstable between two Go v8.5.8 runs (spec §5.7): same counters as Num_cop_tasks /
# Total_keys / Process_keys in the slow log.
SUMMARY_NOT_COMPARED = frozenset({"SUM_COP_TASK_NUM", "MAX_TOTAL_KEYS", "MAX_PROCESSED_KEYS"})

SUMMARY_KEY_COLS = ("SCHEMA_NAME", "DIGEST", "PLAN_DIGEST")
SUMMARY_EXTRA_COLS = ("DIGEST_TEXT", "SUMMARY_BEGIN_TIME")
SUMMARY_QUERY_COLS = SUMMARY_KEY_COLS + SUMMARY_EXTRA_COLS + SUMMARY_COMPARED_COLS

BLOCKED_SENTINEL = object()
STATUS_RANK = {"match": 0, "blocked": 1, "mismatch": 2}
PAIRING_FIELD = "_pairing"
PAIRING_RANK = {None: 0, "partial": 1, "missing": 2}


def is_slowlog_not_compared(field):
    return field in SLOWLOG_NOT_COMPARED or field.startswith(SLOWLOG_NOT_COMPARED_PREFIXES)


def _find_matched_right_bracket(line, left_idx):
    """Port of Go pkg/executor/slow_query.go:findMatchedRightBracket."""
    left = line[left_idx]
    if left == "[":
        right = "]"
    elif left == "{":
        right = "}"
    else:
        return -1
    n = len(line)
    cur = left_idx
    depth = 0
    while cur < n:
        ch = line[cur]
        if ch == left:
            depth += 1
            cur += 1
        elif ch == right:
            depth -= 1
            if depth > 0:
                cur += 1
            elif depth == 0:
                if cur + 1 < n and line[cur + 1] != " ":
                    return -1
                return cur
            else:
                return -1
        else:
            cur += 1
    return -1


def split_by_colon(line):
    """Port of Go pkg/executor/slow_query.go:splitByColon: splits `k1: v1 k2: v2 ...` into
    [(k1, v1), (k2, v2), ...], handling `[...]` and `{...}` bracketed values and empty values."""
    fields, values = [], []
    n = len(line)
    cur = 0
    parse_key = True
    while cur < n:
        if parse_key:
            while cur < n and not (line[cur].isascii() and line[cur].isalnum()):
                cur += 1
            if cur >= n:
                break
            start = cur
            while cur < n and line[cur] != ":":
                cur += 1
            if cur >= n:
                return []
            fields.append(line[start:cur])
            parse_key = False
            cur += 2  # skip ": "
            if cur >= n:
                values.append("")
        else:
            start = cur
            if cur < n and line[cur] in ("{", "["):
                ridx = _find_matched_right_bracket(line, cur)
                if ridx == -1:
                    return []
                cur = ridx + 1
            else:
                while cur < n and line[cur] != " ":
                    cur += 1
                if cur > 0 and line[cur - 1] == ":":
                    values.append("")
                    cur = start
                    parse_key = True
                    continue
            values.append(line[start:min(cur, n)])
            parse_key = True
    if len(fields) != len(values):
        return []
    return list(zip(fields, values))


def parse_slow_log(text):
    """Parse slow log text into records: [{"fields": {name: value}, "blocked": set(names)}].
    Each record starts with `# Time: `. Multi-field `# ` lines (ExecDetails, Cop_*, Rewrite_time,
    Exec_retry_*) are split into individual fields. An optional `use <db>;` line before the SQL
    is stored as field `use`, and the SQL text as field `Query`."""
    records = []
    cur_fields = None
    cur_blocked = None
    cur_body = None

    def flush():
        if cur_fields is None:
            return
        body = list(cur_body)
        while body and not body[-1].strip():
            body.pop()
        if len(body) >= 2 and body[0].startswith("use ") and body[0].endswith(";"):
            cur_fields["use"] = body[0]
            cur_fields["Query"] = "\n".join(body[1:])
        elif body:
            cur_fields["Query"] = "\n".join(body)
        records.append({"fields": cur_fields, "blocked": cur_blocked})

    for raw_line in text.splitlines():
        if raw_line.startswith("# Time: "):
            flush()
            cur_fields = {"Time": raw_line[len("# Time: "):]}
            cur_blocked = set()
            cur_body = []
            continue
        if cur_fields is None:
            continue
        if raw_line.startswith("# ") and not cur_body:
            rest = raw_line[2:]
            colon = rest.find(": ")
            if colon != -1:
                head = rest[:colon]
                if head == "Blocked_fields":
                    val = rest[colon + 2:].strip()
                    if val:
                        cur_blocked.update(f.strip() for f in val.split(",") if f.strip())
                    continue
                if head in SINGLE_VALUE_FIELDS:
                    cur_fields[head] = rest[colon + 2:]
                    continue
            pairs = split_by_colon(rest)
            if pairs:
                for k, v in pairs:
                    if k == "Blocked_fields":
                        cur_blocked.update(f.strip() for f in v.split(",") if f.strip())
                    else:
                        cur_fields[k] = v
            elif colon != -1:
                cur_fields[rest[:colon]] = rest[colon + 2:]
        else:
            cur_body.append(raw_line)
    flush()
    return records


def filter_slow_records(records, db=None, digests=None):
    """Keep non-internal records matching optional `db` (lowercased) and `digests` set."""
    db_l = db.lower() if db else None
    out = []
    for rec in records:
        f = rec["fields"]
        if f.get("Is_internal", "").lower() != "false":
            continue
        dg = f.get("Digest", "")
        if not dg:
            continue
        if "statements_summary" in f.get("Query", ""):
            continue
        if db_l is not None and f.get("DB", "").lower() != db_l:
            continue
        if digests is not None and dg not in digests:
            continue
        out.append(rec)
    return out


def pair_slow_records(go_records, rs_records):
    """Group by (Digest, Query, Prepared) and pair k-th Go record to k-th tidb-rs record
    (spec §5.6.3). Returns (paired, missing, rs_only)."""
    def group(recs):
        g = {}
        for r in recs:
            f = r["fields"]
            key = (f.get("Digest", ""), f.get("Query", ""), f.get("Prepared", ""))
            g.setdefault(key, []).append(r)
        return g

    gg, rg = group(go_records), group(rs_records)
    paired, missing, rs_only = [], [], []
    for key in sorted(set(gg) | set(rg)):
        ga = gg.get(key, [])
        ra = rg.get(key, [])
        n = min(len(ga), len(ra))
        for i in range(n):
            paired.append((ga[i], ra[i]))
        missing.extend(ga[n:])
        rs_only.extend(ra[n:])
    return paired, missing, rs_only


def cells_equal(column, x, y, numeric_tol_cols=PLAN_NUMERIC_TOL_COLS):
    if x == y:
        return True
    if column not in numeric_tol_cols or x is None or y is None:
        return False
    try:
        fx, fy = float(x), float(y)
    except ValueError:
        return False
    return abs(fx - fy) <= EST_ROWS_RTOL * max(abs(fx), abs(fy))


def parse_decoded_plan_table(text):
    """Parse output of Go `plancodec.DecodePlan` / `tidb_decode_plan` (tab-separated, leading
    `\\t` on every line, right-padded cells). Returns (columns, rows) or None if not tabular."""
    lines = [ln for ln in (text or "").splitlines() if ln.strip()]
    if not lines:
        return None
    header_line = lines[0][1:] if lines[0].startswith("\t") else lines[0]
    cols = [c.strip() for c in header_line.split("\t")]
    if not cols or cols[0] != "id":
        return None
    rows = []
    for ln in lines[1:]:
        body = ln[1:] if ln.startswith("\t") else ln
        cells = body.split("\t")
        if len(cells) < len(cols):
            cells.extend([""] * (len(cols) - len(cells)))
        # Keep leading tree indent on `id` (col 0); strip padding spaces on all cells.
        row = [cells[0].rstrip()] + [c.strip() for c in cells[1:len(cols)]]
        rows.append(row)
    return cols, rows


def parse_decoded_binary_plan_table(text):
    """Parse output of Go `plancodec.DecodeBinaryPlan` / `tidb_decode_binary_plan`:
    pipe-delimited fixed-rune-width table. Slicing by header pipe positions preserves any literal
    `|` inside `operator info`."""
    lines = [ln for ln in (text or "").splitlines() if ln.strip()]
    if not lines:
        return None
    header = lines[0]
    if not header.startswith("|"):
        return None
    pipes = [i for i, ch in enumerate(header) if ch == "|"]
    if len(pipes) < 2:
        return None
    cols = [header[pipes[i] + 1:pipes[i + 1]].strip() for i in range(len(pipes) - 1)]
    if not cols or cols[0] != "id":
        return None
    rows = []
    for ln in lines[1:]:
        if len(ln) < pipes[-1] + 1 or ln[0] != "|":
            return None
        row = []
        for i in range(len(cols)):
            raw = ln[pipes[i] + 1:pipes[i + 1]]
            if i == 0:
                # Format is `| <id><padding> `; strip the single leading space after `|`, keep indent.
                val = raw[1:].rstrip() if raw.startswith(" ") else raw.rstrip()
            else:
                val = raw.strip()
            row.append(val)
        rows.append(row)
    return cols, rows


def compare_plan_tables(go_text, rs_text, binary=False, drop_cols=PLAN_DROP_COLS,
                        numeric_tol_cols=PLAN_NUMERIC_TOL_COLS):
    """Compare two decoded Plan or Binary_plan strings after dropping runtime columns.
    Returns None when equal, else a one-line description of the first difference."""
    if go_text == rs_text:
        return None
    parser = parse_decoded_binary_plan_table if binary else parse_decoded_plan_table
    ta, tb = parser(go_text), parser(rs_text)
    if ta is None or tb is None:
        return f"unparseable plan: Go={go_text!r:.120} vs rs={rs_text!r:.120}"

    def project(cols, rows):
        keep = [i for i, c in enumerate(cols) if c not in drop_cols]
        return [cols[i] for i in keep], [[r[i] for i in keep] for r in rows]

    ca, ra = project(*ta)
    cb, rb = project(*tb)
    if ca != cb:
        return f"columns {ca} vs {cb}"
    for idx, (xa, xb) in enumerate(zip(ra, rb)):
        if len(xa) != len(xb) or not all(
            cells_equal(c, va, vb, numeric_tol_cols) for c, va, vb in zip(ca, xa, xb)
        ):
            return f"row {idx + 1}: {xa} vs {xb}"
    if len(ra) != len(rb):
        return f"{len(ra)} rows vs {len(rb)} rows"
    return None


class GoPlanDecoder:
    """Decodes Plan and Binary_plan payloads via a Go TiDB connection (with caching)."""

    def __init__(self, conn=None):
        self.conn = conn
        self._plan_cache = {}
        self._bin_cache = {}

    def _query(self, fn, payload, cache):
        if payload in cache:
            return cache[payload]
        if self.conn is None:
            raise RuntimeError("no Go connection for plan decoding")
        try:
            with self.conn.cursor() as cur:
                cur.execute(f"SELECT {fn}(%s)", (payload,))
                row = cur.fetchone()
                val = row[0] if row else None
                res = (True, "" if val is None else str(val))
        except Exception as e:  # noqa: BLE001
            res = (False, str(e)[:200])
        cache[payload] = res
        return res

    def decode_plan(self, payload):
        return self._query("tidb_decode_plan", payload, self._plan_cache)

    def decode_binary_plan(self, payload):
        return self._query("tidb_decode_binary_plan", payload, self._bin_cache)


def _unwrap_plan(val, regex):
    if not val:
        return ""
    m = regex.match(val)
    return m.group(1) if m else None


def compare_plan_field(go_val, rs_val, decoder, binary=False, wrapped=True):
    """Compare Plan or Binary_plan field values. Returns None on match, else diff string."""
    if not go_val and not rs_val:
        return None
    if not go_val or not rs_val:
        return f"Go={'present' if go_val else 'absent'} vs rs={'present' if rs_val else 'absent'}"
    if wrapped:
        rx = BINARY_PLAN_WRAP_RE if binary else PLAN_WRAP_RE
        ga, rb = _unwrap_plan(go_val, rx), _unwrap_plan(rs_val, rx)
        if ga is None or rb is None:
            return f"unexpected wrapper: Go={go_val[:60]!r} vs rs={rs_val[:60]!r}"
    else:
        ga, rb = go_val, rs_val
    if not binary and not wrapped:
        # statements_summary_history.PLAN is already decoded by the server.
        return compare_plan_tables(ga, rb, binary=False)
    dec = decoder.decode_binary_plan if binary else decoder.decode_plan
    oka, da = dec(ga)
    if not oka:
        return f"Go decode failed: {da}"
    okb, db = dec(rb)
    if not okb:
        return f"tidb-rs decode failed: {db}"
    return compare_plan_tables(da, db, binary=binary)


def _presence_and_zero_match(gv, rv):
    """Compare two values for presence (non-None / non-empty) and same-zero-ness (spec §5.7)."""
    g_present = gv is not None and gv != ""
    r_present = rv is not None and rv != ""
    if g_present != r_present:
        return False
    if not g_present:
        return True
    try:
        return (int(gv) == 0) == (int(rv) == 0)
    except (TypeError, ValueError):
        return gv == rv


def compare_slow_record(go_rec, rs_rec, decoder):
    """Compare one paired (go_rec, rs_rec). Returns {field: (status, detail_or_None)} where
    status is 'match', 'mismatch', or 'blocked'."""
    gf, rf = go_rec["fields"], rs_rec["fields"]
    rs_blocked = rs_rec.get("blocked") or set()
    all_fields = sorted((set(gf) | set(rf) | set(rs_blocked)) - {"Blocked_fields"})
    out = {}
    for field in all_fields:
        if field in rs_blocked:
            out[field] = ("blocked", None)
            continue
        if is_slowlog_not_compared(field):
            continue
        gv = gf.get(field)
        rv = rf.get(field)
        if field == "Plan":
            diff = compare_plan_field(gv, rv, decoder, binary=False, wrapped=True)
            out[field] = ("match", None) if diff is None else ("mismatch", (gv or "", rv or "", diff))
        elif field == "Binary_plan":
            diff = compare_plan_field(gv, rv, decoder, binary=True, wrapped=True)
            out[field] = ("match", None) if diff is None else ("mismatch", (gv or "", rv or "", diff))
        elif field in SLOWLOG_PRESENCE_ZERO_FIELDS:
            if _presence_and_zero_match(gv, rv):
                out[field] = ("match", None)
            else:
                out[field] = ("mismatch", (gv, rv, None))
        else:
            if gv == rv:
                out[field] = ("match", None)
            else:
                out[field] = ("mismatch", (gv, rv, None))
    return out


def _worst_status(cur, new):
    if cur is None or STATUS_RANK[new] > STATUS_RANK[cur]:
        return new
    return cur


def compare_slow_logs(go_records, rs_records, decoder, max_samples=50):
    """Pair and compare filtered slow log records. Returns metrics, per-field counts, per-digest
    worst statuses and mismatch samples."""
    paired, missing, rs_only = pair_slow_records(go_records, rs_records)
    by_field = {}
    field_counts = {"match": 0, "mismatch": 0, "blocked": 0}
    record_matches = 0
    digests = {}
    mismatches = []

    for go_rec, rs_rec in paired:
        dg = go_rec["fields"].get("Digest", "")
        text = go_rec["fields"].get("Query", "")[:TEXT_LEN]
        d_entry = digests.setdefault(dg, {"text": text, "go_records": 0, "paired": 0, "fields": {}})
        d_entry["go_records"] += 1
        d_entry["paired"] += 1
        res = compare_slow_record(go_rec, rs_rec, decoder)
        rec_ok = True
        for field, (st, detail) in res.items():
            fc = by_field.setdefault(field, {"match": 0, "mismatch": 0, "blocked": 0})
            fc[st] += 1
            field_counts[st] += 1
            if st != "match":
                rec_ok = False
                d_entry["fields"][field] = _worst_status(d_entry["fields"].get(field), st)
                if st == "mismatch" and len(mismatches) < max_samples:
                    gv, rv, diff = detail
                    mismatches.append({
                        "digest": dg,
                        "text": text[:100],
                        "field": field,
                        "go": str(gv)[:160] if gv is not None else "<absent>",
                        "rs": str(rv)[:160] if rv is not None else "<absent>",
                        "diff": diff[:200] if diff else None,
                    })
        if rec_ok:
            record_matches += 1

    for go_rec in missing:
        dg = go_rec["fields"].get("Digest", "")
        text = go_rec["fields"].get("Query", "")[:TEXT_LEN]
        d_entry = digests.setdefault(dg, {"text": text, "go_records": 0, "paired": 0, "fields": {}})
        d_entry["go_records"] += 1

    for d_entry in digests.values():
        if d_entry["paired"] == 0:
            d_entry["fields"][PAIRING_FIELD] = "missing"
        elif d_entry["paired"] < d_entry["go_records"]:
            d_entry["fields"][PAIRING_FIELD] = "partial"

    total_fields = sum(field_counts.values())
    n_paired = len(paired)
    return {
        "go_records": len(go_records),
        "rs_records": len(rs_records),
        "paired": n_paired,
        "missing": len(missing),
        "rs_only": len(rs_only),
        "record_matches": record_matches,
        "record_match_rate": round(record_matches / n_paired, 4) if n_paired else None,
        "field_counts": field_counts,
        "field_match_rate": round(field_counts["match"] / total_fields, 4) if total_fields else None,
        "by_field": dict(sorted(by_field.items())),
        "digests": {d: v for d, v in sorted(digests.items())},
        "mismatches": mismatches,
        "missing_digests": sorted({r["fields"].get("Digest", "") for r in missing}),
        "rs_only_digests": sorted({r["fields"].get("Digest", "") for r in rs_only}),
    }


def _norm_summary_val(col, val):
    if val is BLOCKED_SENTINEL:
        return BLOCKED_SENTINEL
    if val is None:
        return ""
    if col in SUMMARY_BOOL_COLS:
        return int(bool(int(val))) if str(val).isdigit() else (1 if str(val).lower() == "true" else 0)
    if col in SUMMARY_COUNTER_COLS or col in SUMMARY_MAX_COLS or col in SUMMARY_MIN_COLS:
        return int(val)
    return str(val)


def read_summary(ep, db=None, tolerate_binary_plan_blocked=False):
    """Read statements_summary_history columns of spec §5.6.5, aggregated by
    (SCHEMA_NAME, DIGEST, PLAN_DIGEST). Counter columns are summed across windows; MAX/MIN take
    extrema; sample columns take the newest window's value."""
    cols = list(SUMMARY_QUERY_COLS)
    where = "WHERE STMT_TYPE = 'Select' AND DIGEST IS NOT NULL"
    params = ()
    if db:
        where += " AND SCHEMA_NAME = %s"
        params = (db,)
    else:
        where += " AND SCHEMA_NAME <> ''"

    conn = plan_match.connect(ep)
    try:
        binary_plan_per_digest = False
        try:
            with conn.cursor() as cur:
                cur.execute(f"SELECT {', '.join(cols)} FROM information_schema.statements_summary_history {where}",
                            params)
                raw_rows = cur.fetchall()
        except Exception as e:  # noqa: BLE001
            if not tolerate_binary_plan_blocked or "1235" not in str(e):
                raise
            # A row's BINARY_PLAN hit a boundary stub: read without BINARY_PLAN, then fetch
            # BINARY_PLAN per digest so unaffected rows are still compared.
            cols = [c for c in cols if c != "BINARY_PLAN"]
            binary_plan_per_digest = True
            with conn.cursor() as cur:
                cur.execute(f"SELECT {', '.join(cols)} FROM information_schema.statements_summary_history {where}",
                            params)
                raw_rows = cur.fetchall()

        idx = {c: i for i, c in enumerate(cols)}
        out = {}
        for r in raw_rows:
            dtext = r[idx["DIGEST_TEXT"]] or ""
            if "statements_summary" in dtext:
                continue
            key = (str(r[idx["SCHEMA_NAME"]] or "").lower(), str(r[idx["DIGEST"]] or ""),
                   str(r[idx["PLAN_DIGEST"]] or ""))
            ts = str(r[idx["SUMMARY_BEGIN_TIME"]] or "")
            if key not in out:
                row_dict = {c: _norm_summary_val(c, r[idx[c]]) for c in cols if c in SUMMARY_COMPARED_COLS}
                if binary_plan_per_digest:
                    row_dict["BINARY_PLAN"] = BLOCKED_SENTINEL
                out[key] = {"text": dtext[:TEXT_LEN], "ts": ts, "cols": row_dict}
            else:
                cur_entry = out[key]
                cd = cur_entry["cols"]
                for c in SUMMARY_COUNTER_COLS:
                    cd[c] += _norm_summary_val(c, r[idx[c]])
                for c in SUMMARY_MAX_COLS:
                    cd[c] = max(cd[c], _norm_summary_val(c, r[idx[c]]))
                for c in SUMMARY_MIN_COLS:
                    cd[c] = min(cd[c], _norm_summary_val(c, r[idx[c]]))
                for c in SUMMARY_MAX_BOOL_COLS:
                    cd[c] = max(cd[c], _norm_summary_val(c, r[idx[c]]))
                if ts >= cur_entry["ts"]:
                    cur_entry["ts"] = ts
                    cur_entry["text"] = dtext[:TEXT_LEN] or cur_entry["text"]
                    for c in SUMMARY_VALUE_COLS:
                        if c in SUMMARY_MAX_COLS or c in SUMMARY_MIN_COLS or c in SUMMARY_MAX_BOOL_COLS:
                            continue
                        if c in idx:
                            cd[c] = _norm_summary_val(c, r[idx[c]])

        if binary_plan_per_digest:
            for dg in sorted({k[1] for k in out}):
                try:
                    with conn.cursor() as cur:
                        cur.execute(
                            "SELECT SCHEMA_NAME, PLAN_DIGEST, SUMMARY_BEGIN_TIME, BINARY_PLAN "
                            "FROM information_schema.statements_summary_history "
                            "WHERE STMT_TYPE = 'Select' AND DIGEST = %s",
                            (dg,),
                        )
                        latest = {}
                        for sc, pdg, ts, bp in cur.fetchall():
                            k = (str(sc or "").lower(), dg, str(pdg or ""))
                            ts_s = str(ts or "")
                            if k in out and ts_s >= latest.get(k, ""):
                                latest[k] = ts_s
                                out[k]["cols"]["BINARY_PLAN"] = _norm_summary_val("BINARY_PLAN", bp)
                except Exception as e:  # noqa: BLE001
                    if "1235" not in str(e):
                        raise
                    # Leave BINARY_PLAN as BLOCKED_SENTINEL for this digest.
        return out
    finally:
        conn.close()


def summary_snapshot_dict(rows):
    """Counter snapshot per `schema\\tdigest\\tplan_digest` for per-workload deltas."""
    return {
        f"{k[0]}\t{k[1]}\t{k[2]}": {c: v["cols"][c] for c in SUMMARY_COUNTER_COLS}
        for k, v in rows.items()
    }


def summary_delta(now, before):
    """Keep rows whose EXEC_COUNT grew since `before`, subtracting counter snapshots."""
    if before is None:
        return now
    out = {}
    for k, v in now.items():
        bkey = f"{k[0]}\t{k[1]}\t{k[2]}"
        prev = before.get(bkey)
        if not prev:
            out[k] = {"text": v["text"], "ts": v["ts"], "cols": dict(v["cols"])}
            continue
        if v["cols"]["EXEC_COUNT"] <= prev.get("EXEC_COUNT", 0):
            continue
        cols = dict(v["cols"])
        for c in SUMMARY_COUNTER_COLS:
            cols[c] = cols[c] - prev.get(c, 0)
        out[k] = {"text": v["text"], "ts": v["ts"], "cols": cols}
    return out


def compare_summary_rows(go_rows, rs_rows, decoder, max_samples=50):
    """Join Go and tidb-rs statements_summary_history deltas on (SCHEMA_NAME, DIGEST, PLAN_DIGEST)
    and compare every column of spec §5.6.5."""
    go_keys = set(go_rows)
    rs_keys = set(rs_rows)
    paired_keys = sorted(go_keys & rs_keys)
    missing_keys = sorted(go_keys - rs_keys)
    rs_only_keys = sorted(rs_keys - go_keys)

    by_field = {}
    field_counts = {"match": 0, "mismatch": 0, "blocked": 0}
    row_matches = 0
    keys_doc = {}
    mismatches = []

    for k in paired_keys:
        _, dg, pdg = k
        g_entry, r_entry = go_rows[k], rs_rows[k]
        gc, rc = g_entry["cols"], r_entry["cols"]
        text = g_entry["text"]
        dp_key = f"{dg} {pdg}"
        # Aggregate ratchet entries by SQL digest (not plan digest) so workloads whose random
        # data picks one vs two identical plans on both Go and tidb-rs (e.g. TPC-C c_last) do
        # not flake the summary ratchet; rows are still joined per (SCHEMA_NAME, DIGEST, PLAN_DIGEST).
        k_entry = keys_doc.setdefault(dg, {"text": text, "go_rows": 0, "paired": 0, "fields": {}})
        k_entry["go_rows"] += 1
        k_entry["paired"] += 1
        row_ok = True

        for col in SUMMARY_COMPARED_COLS:
            if col in SUMMARY_NOT_COMPARED:
                continue
            gv, rv = gc.get(col), rc.get(col)
            if rv is BLOCKED_SENTINEL:
                st, diff = "blocked", None
            elif col == "PLAN":
                diff = compare_plan_field(gv, rv, decoder, binary=False, wrapped=False)
                st = "match" if diff is None else "mismatch"
            elif col == "BINARY_PLAN":
                diff = compare_plan_field(gv, rv, decoder, binary=True, wrapped=False)
                st = "match" if diff is None else "mismatch"
            elif col in SUMMARY_PRESENCE_ZERO_COLS:
                st = "match" if _presence_and_zero_match(gv, rv) else "mismatch"
                diff = None
            else:
                st = "match" if gv == rv else "mismatch"
                diff = None
            fc = by_field.setdefault(col, {"match": 0, "mismatch": 0, "blocked": 0})
            fc[st] += 1
            field_counts[st] += 1
            if st != "match":
                row_ok = False
                k_entry["fields"][col] = _worst_status(k_entry["fields"].get(col), st)
                if st == "mismatch" and len(mismatches) < max_samples:
                    mismatches.append({
                        "key": dp_key,
                        "digest": dg,
                        "plan_digest": pdg,
                        "text": text[:100],
                        "field": col,
                        "go": str(gv)[:160],
                        "rs": str(rv)[:160],
                        "diff": diff[:200] if diff else None,
                    })

        for col in SUMMARY_BLOCKED_COLS:
            fc = by_field.setdefault(col, {"match": 0, "mismatch": 0, "blocked": 0})
            fc["blocked"] += 1
            field_counts["blocked"] += 1
            row_ok = False
            k_entry["fields"][col] = _worst_status(k_entry["fields"].get(col), "blocked")

        if row_ok:
            row_matches += 1

    for k in missing_keys:
        _, dg, _ = k
        text = go_rows[k]["text"]
        k_entry = keys_doc.setdefault(dg, {"text": text, "go_rows": 0, "paired": 0, "fields": {}})
        k_entry["go_rows"] += 1

    for k_entry in keys_doc.values():
        if k_entry["paired"] == 0:
            k_entry["fields"][PAIRING_FIELD] = "missing"
        elif k_entry["paired"] < k_entry["go_rows"]:
            k_entry["fields"][PAIRING_FIELD] = "partial"

    total_fields = sum(field_counts.values())
    n_paired = len(paired_keys)
    return {
        "go_rows": len(go_rows),
        "rs_rows": len(rs_rows),
        "paired": n_paired,
        "missing": len(missing_keys),
        "rs_only": len(rs_only_keys),
        "record_matches": row_matches,
        "record_match_rate": round(row_matches / n_paired, 4) if n_paired else None,
        "field_counts": field_counts,
        "field_match_rate": round(field_counts["match"] / total_fields, 4) if total_fields else None,
        "by_field": dict(sorted(by_field.items())),
        "keys": {k: v for k, v in sorted(keys_doc.items())},
        "mismatches": mismatches,
        "missing_keys": [f"{d} {p}" for _, d, p in missing_keys],
        "rs_only_keys": [f"{d} {p}" for _, d, p in rs_only_keys],
    }


def gate_fields(current_entries, expected_entries, label="digest", rs_only_items=None):
    """Ratchet gate over `{key: {"text", "fields": {field: "mismatch"|"blocked"|"partial"|"missing"}}}`.

    Rules (spec §5.6.7, mirroring plan_match.gate):
    - Any `rs_only` slow-log record or summary row (`rs_only_items` non-empty): WORSE.
    - Key listed in expected but absent from Go in current_entries: WORSE (no longer measured).
    - `_pairing` field tracks unpaired Go records/rows for that SQL digest (`None` = full,
      `"partial"` = 0 < paired < go, `"missing"` = paired == 0):
      * worsening (`full -> partial/missing`, `partial -> missing`): WORSE;
      * improving (`missing -> partial/full`, `partial -> full`): IMPROVED;
      * when currently `"missing"` (`paired == 0`), other fields are not reported as improved.
    - Regular field is `mismatch` and expected != `mismatch` (unlisted or `blocked`): WORSE.
    - Regular field is `blocked` and expected is None:
      * when expected `_pairing == "missing"` (`paired == 0` previously, so no per-field statuses
        could be recorded): IMPROVED (`missing -> blocked`, an explicit `# Blocked_fields:` stub
        on a newly unlocked statement; spec §5.6.7 only marks `match -> blocked` RED);
      * otherwise (`match -> blocked`): WORSE.
    - Regular field is `blocked` and expected == `mismatch`: IMPROVED (`mismatch -> blocked`).
    - Regular field in expected (`mismatch` or `blocked`) is now absent from current non-matching
      fields (matched on every paired record, or unblocked volatile field): IMPROVED (`-> match`).
    - Field matches expected status: KNOWN.
    """
    worse, improved, known = [], [], 0
    for item in (rs_only_items or ()):
        worse.append(f"{item}: rs_only (unexpected tidb-rs {label} not in Go)")
    for key in sorted(set(current_entries) | set(expected_entries)):
        cur = current_entries.get(key)
        exp = expected_entries.get(key)
        text = ((cur or exp or {}).get("text") or "")[:80]
        if cur is None:
            ef = (exp or {}).get("fields") or {}
            worse.append(f"{key} ({text}): listed ({len(ef)} field(s)), not seen in this run")
            continue
        cur_fields = cur.get("fields") or {}
        exp_fields = (exp or {}).get("fields") or {}

        cur_pair = cur_fields.get(PAIRING_FIELD)
        exp_pair = exp_fields.get(PAIRING_FIELD)
        if cur_pair == "missing":
            if exp_pair == "missing":
                known += 1
            elif exp_pair is None:
                worse.append(f"{key} ({text}) {PAIRING_FIELD}: new missing")
            else:
                worse.append(f"{key} ({text}) {PAIRING_FIELD}: {exp_pair} -> missing")
            continue
        if cur_pair != exp_pair:
            if PAIRING_RANK.get(cur_pair, 0) > PAIRING_RANK.get(exp_pair, 0):
                if exp_pair is None:
                    worse.append(f"{key} ({text}) {PAIRING_FIELD}: new {cur_pair}")
                else:
                    worse.append(f"{key} ({text}) {PAIRING_FIELD}: {exp_pair} -> {cur_pair}")
            else:
                target = cur_pair or "full"
                improved.append(f"{key} ({text}) {PAIRING_FIELD}: {exp_pair} -> {target}")
        elif cur_pair is not None:
            known += 1

        for field in sorted((set(cur_fields) | set(exp_fields)) - {PAIRING_FIELD}):
            cst = cur_fields.get(field)
            est = exp_fields.get(field)
            if cst is None:
                # Was expected mismatch/blocked and is now match (or unblocked volatile field).
                if est:
                    improved.append(f"{key} ({text}) {field}: {est} -> match")
            elif est is None:
                if exp_pair == "missing" and cst == "blocked":
                    improved.append(f"{key} ({text}) {field}: missing -> blocked")
                else:
                    worse.append(f"{key} ({text}) {field}: new {cst}")
            elif cst == est:
                known += 1
            elif est == "mismatch" and cst == "blocked":
                improved.append(f"{key} ({text}) {field}: mismatch -> blocked")
            else:
                worse.append(f"{key} ({text}) {field}: {est} -> {cst}")
    return {"worse": worse, "improved": improved, "known": known}


def load_expected(path):
    if not path or not os.path.exists(path):
        return {"workloads": {}, "summary": {}}
    with open(path) as f:
        doc = json.load(f)
    doc.setdefault("workloads", {})
    doc.setdefault("summary", {})
    return doc


def expected_of(runs, old):
    """Build slowlog-expected.json from slowlog-match-*.json runs, preserving workloads not in
    `runs` from `old` (spec §5.6.7)."""
    wls = dict(old.get("workloads", {}))
    sums = dict(old.get("summary", {}))
    for doc in runs:
        if doc.get("error"):
            continue
        w = doc["workload"]
        sl = doc.get("slowlog")
        if sl and "digests" in sl:
            wls[w] = {
                dg: {"text": v["text"], "fields": dict(sorted(v["fields"].items()))}
                for dg, v in sorted(sl["digests"].items())
                if v.get("fields")
            }
        sm = doc.get("summary")
        if sm and "keys" in sm:
            sums[w] = {
                k: {"text": v["text"], "fields": dict(sorted(v["fields"].items()))}
                for k, v in sorted(sm["keys"].items())
                if v.get("fields")
            }
    return {
        "_comment": (
            "Slow log and statements summary fields on the new stack (--new-stack=strict) that "
            "do not match Go TiDB, per workload of the weekly build (tools/weekly/slowlog_match.py; "
            "specs/D14.2-stmtsummary/spec.md §5.6). Both `workloads` and `summary` are keyed by "
            "SQL digest. A ratchet: any unlisted mismatch or blocked field, any rs_only record/row, "
            "any pairing regression (_pairing: full -> partial/missing or partial -> missing), or "
            "any listed digest no longer seen in Go, is RED; remove entries that match."
        ),
        "workloads": dict(sorted(wls.items())),
        "summary": dict(sorted(sums.items())),
    }


def runs_in(base):
    out = []
    for p in sorted(glob.glob(os.path.join(base, "**", "slowlog-match-*.json"), recursive=True)):
        with open(p) as f:
            out.append(json.load(f))
    return out


def _configure_slow_log(ep, explicit_file=None, fallback_dir=None):
    """Set `tidb_slow_log_threshold = 0`, read it back to confirm 0, and resolve the slow log
    file path (spec §5.6.1). If `SET GLOBAL` returns 1235 (not yet supported on tidb-rs), still
    read back `@@GLOBAL.tidb_slow_log_threshold` and fail unless it is already 0 (e.g. from
    `[instance] tidb_slow_log_threshold = 0` in config)."""
    conn = plan_match.connect(ep)
    try:
        with conn.cursor() as cur:
            try:
                cur.execute("SET GLOBAL tidb_slow_log_threshold = 0")
            except Exception as e:  # noqa: BLE001
                if "1235" not in str(e):
                    raise
            cur.execute("SELECT @@GLOBAL.tidb_slow_log_threshold")
            row = cur.fetchone()
            raw_val = row[0] if row else None
            try:
                val = int(raw_val)
            except (TypeError, ValueError):
                val = None
            if val != 0:
                raise RuntimeError(f"tidb_slow_log_threshold read-back was {raw_val!r}, expected 0")
            if explicit_file:
                path = explicit_file
            else:
                cur.execute("SELECT @@tidb_slow_query_file")
                frow = cur.fetchone()
                path = str(frow[0]) if frow and frow[0] else ""
                if not path:
                    raise RuntimeError("@@tidb_slow_query_file is empty")
                if not os.path.isabs(path) and fallback_dir:
                    path = os.path.join(fallback_dir, path)
            return os.path.abspath(path)
    finally:
        conn.close()


def query_digests(ep, queries_path):
    """SQL digests of the `-- Qn` queries in a TPC-H-style queries.sql file."""
    _, qs = plan_match.tpch_queries(queries_path)
    conn = plan_match.connect(ep)
    try:
        with conn.cursor() as cur:
            out = set()
            for _, sql in qs:
                cur.execute("SELECT TIDB_ENCODE_SQL_DIGEST(%s)", (sql,))
                out.add(cur.fetchone()[0])
            return out
    finally:
        conn.close()


def read_file_slice(path, offset=0):
    if not path or not os.path.exists(path):
        return ""
    size = os.path.getsize(path)
    start = offset if offset <= size else 0
    with open(path, "rb") as f:
        f.seek(start)
        return f.read().decode("utf-8", errors="replace")


def _stats_warm_literal(data_type):
    dt = (data_type or "").lower()
    if dt in ("date", "datetime", "timestamp"):
        return "'2000-01-01'"
    if dt == "time":
        return "'00:00:00'"
    if dt in ("char", "varchar", "text", "tinytext", "mediumtext", "longtext",
              "binary", "varbinary", "blob", "tinyblob", "mediumblob", "longblob",
              "enum", "set"):
        return "''"
    if dt == "json":
        return "'{}'"
    return "0"


def _quote_ident(name):
    return "`" + str(name).replace("`", "``") + "`"


def build_warm_stats_queries(db, column_rows):
    """Build one EXPLAIN per base table referencing every column in a pushed-down equality
    predicate so CollectPredicateColumnsPoint + SyncWaitStatsLoadPoint load all column and index
    histograms into allLoaded state (#891). Runs without USE <db> (qualified db.tbl) so it does
    not pollute SCHEMA_NAME = db."""
    by_table = {}
    for tbl, col, dtype in column_rows:
        by_table.setdefault(tbl, []).append((col, dtype))
    queries = []
    qdb = _quote_ident(db)
    for tbl, cols in by_table.items():
        preds = " AND ".join(
            f"{_quote_ident(col)} = {_stats_warm_literal(dtype)}" for col, dtype in cols
        )
        queries.append((tbl, f"EXPLAIN SELECT 1 FROM {qdb}.{_quote_ident(tbl)} WHERE {preds}"))
    return queries


WARM_STATS_TIMEOUT_S = 15.0
WARM_STATS_RETRY_INTERVAL_S = 0.2


def _explain_has_pseudo_stats(rows):
    return any("stats:pseudo" in str(cell) for row in (rows or ()) for cell in row)


def _warnings_have_sync_load_timeout(warning_rows):
    for row in (warning_rows or ()):
        msg = " ".join(str(cell) for cell in row).lower()
        if "sync load stats" in msg or "sync-load" in msg:
            return True
    return False


def _warm_table_on_cursor(
    cur,
    ep,
    db,
    tbl,
    sql,
    expect_real_stats,
    deadline,
    retry_interval_s=WARM_STATS_RETRY_INTERVAL_S,
    sleep_fn=time.sleep,
    now_fn=time.monotonic,
):
    """Run one table's warm EXPLAIN on `cur`, retrying briefly if a table with persisted
    analyzed stats still shows `stats:pseudo` or if `SHOW WARNINGS` reports a sync-load timeout.
    Raises RuntimeError if the condition persists past `deadline`."""
    while True:
        cur.execute(sql)
        explain_rows = cur.fetchall()
        cur.execute("SHOW WARNINGS")
        warning_rows = cur.fetchall()
        has_pseudo = expect_real_stats and _explain_has_pseudo_stats(explain_rows)
        has_timeout = _warnings_have_sync_load_timeout(warning_rows)
        if not has_pseudo and not has_timeout:
            return
        reasons = []
        if has_pseudo:
            reasons.append("stats:pseudo")
        if has_timeout:
            warn_msgs = "; ".join(str(r[-1]) for r in warning_rows if r)
            reasons.append(f"sync-load warning ({warn_msgs})")
        now = now_fn()
        if now >= deadline:
            raise RuntimeError(
                f"stats warm-load for {db}.{tbl} on {ep} did not complete before deadline: "
                + ", ".join(reasons)
            )
        sleep_fn(min(retry_interval_s, max(0.0, deadline - now)))


def _warm_stats(
    ep_a,
    ep_b,
    db,
    timeout_s=WARM_STATS_TIMEOUT_S,
    retry_interval_s=WARM_STATS_RETRY_INTERVAL_S,
):
    """Synchronously load all column and index histograms for every base table in `db` on both
    servers. Needed alongside lite-init-stats=false because Go TiDB started before CREATE TABLE +
    ANALYZE skips non-handle col==nil in Update(), and InitStats leaves columns allEvicted
    (null_count-only not_null_ratio=0 on nullable fixed-width columns) while predicates promote
    them to allLoaded (#891).

    Fail-closed: verifies against `mysql.stats_meta` + `mysql.stats_histograms` on `ep_a` which
    base tables have persisted stats, retries briefly if `EXPLAIN` still reports `stats:pseudo`
    or `SHOW WARNINGS` reports a sync-load timeout (e.g. under strict tidb-rs's 100 ms default
    sync wait), and raises if stats still fail to load before `timeout_s`."""
    conn_a = plan_match.connect(ep_a)
    try:
        with conn_a.cursor() as cur:
            cur.execute(
                "SELECT c.TABLE_NAME, c.COLUMN_NAME, c.DATA_TYPE "
                "FROM information_schema.columns c "
                "JOIN information_schema.tables t "
                "  ON c.TABLE_SCHEMA = t.TABLE_SCHEMA AND c.TABLE_NAME = t.TABLE_NAME "
                "WHERE c.TABLE_SCHEMA = %s AND t.TABLE_TYPE = 'BASE TABLE' "
                "ORDER BY c.TABLE_NAME, c.ORDINAL_POSITION",
                (db,),
            )
            col_rows = cur.fetchall()
            cur.execute(
                "SELECT t.TABLE_NAME "
                "FROM information_schema.tables t "
                "JOIN mysql.stats_meta m ON m.table_id = t.TIDB_TABLE_ID "
                "WHERE t.TABLE_SCHEMA = %s AND t.TABLE_TYPE = 'BASE TABLE' "
                "  AND m.count > 0 "
                "  AND EXISTS (SELECT 1 FROM mysql.stats_histograms h WHERE h.table_id = m.table_id)",
                (db,),
            )
            tables_with_stats = {row[0] for row in cur.fetchall()}
    finally:
        conn_a.close()

    queries = build_warm_stats_queries(db, col_rows)
    if not queries:
        return []

    for ep in (ep_a, ep_b):
        conn = plan_match.connect(ep)
        try:
            with conn.cursor() as cur:
                try:
                    cur.execute("SET SESSION tidb_stats_load_sync_wait = 10000")
                except Exception as e:  # noqa: BLE001
                    # strict tidb-rs does not yet support SET SESSION tidb_stats_load_sync_wait
                    # (error 1235); its default 100 ms sync wait is used there instead.
                    if "1235" not in str(e):
                        raise
                deadline = time.monotonic() + timeout_s
                for tbl, sql in queries:
                    _warm_table_on_cursor(
                        cur,
                        ep,
                        db,
                        tbl,
                        sql,
                        expect_real_stats=(tbl in tables_with_stats),
                        deadline=deadline,
                        retry_interval_s=retry_interval_s,
                    )
        finally:
            conn.close()
    return [tbl for tbl, _ in queries]


def cmd_setup(args):
    doc = {"a": args.a, "b": args.b}
    try:
        doc["a_file"] = _configure_slow_log(args.a, args.a_file, args.a_dir)
        doc["b_file"] = _configure_slow_log(args.b, args.b_file, args.b_dir)
        doc["a_threshold"] = 0
        doc["b_threshold"] = 0
        if args.db:
            doc["warmed_tables"] = _warm_stats(args.a, args.b, args.db)
    except Exception as e:  # noqa: BLE001
        doc["error"] = f"slowlog setup failed: {str(e)[:300]}"
        with open(args.json, "w") as f:
            json.dump(doc, f, indent=1)
        print(doc["error"], file=sys.stderr)
        sys.exit(2)
    with open(args.json, "w") as f:
        json.dump(doc, f, indent=1)
    print(f"slowlog setup ok: a={doc['a_file']} b={doc['b_file']}")


def cmd_snapshot(args):
    path = args.file
    if not path and args.setup:
        with open(args.setup) as f:
            sdoc = json.load(f)
        if sdoc.get("error"):
            print(sdoc["error"], file=sys.stderr)
            sys.exit(2)
        path = sdoc[f"{args.side}_file"]
    offset = os.path.getsize(path) if path and os.path.exists(path) else 0
    try:
        srows = read_summary(args.ep, args.db, tolerate_binary_plan_blocked=(args.side == "b"))
    except Exception as e:  # noqa: BLE001
        print(f"slowlog snapshot failed: {e}", file=sys.stderr)
        sys.exit(2)
    with open(args.json, "w") as f:
        json.dump({"file": path, "offset": offset, "summary": summary_snapshot_dict(srows)}, f, indent=1)


def cmd_collect(args):
    def load_json(path):
        if not path or not os.path.exists(path):
            return None
        with open(path) as f:
            return json.load(f)

    doc = {"part": args.part, "workload": args.workload, "db": args.db}
    setup_doc = load_json(args.setup) if args.setup else None
    if setup_doc and setup_doc.get("error"):
        doc["error"] = setup_doc["error"]
        with open(args.json, "w") as f:
            json.dump(doc, f, indent=1)
        print(doc["error"], file=sys.stderr)
        sys.exit(2)

    a_before = load_json(args.a_before)
    b_before = load_json(args.b_before)
    a_file = args.a_file or (a_before or {}).get("file") or (setup_doc or {}).get("a_file")
    b_file = args.b_file or (b_before or {}).get("file") or (setup_doc or {}).get("b_file")
    a_offset = (a_before or {}).get("offset", 0)
    b_offset = (b_before or {}).get("offset", 0)

    if not a_file or not b_file:
        doc["error"] = f"missing slow log file path (a={a_file!r}, b={b_file!r})"
        with open(args.json, "w") as f:
            json.dump(doc, f, indent=1)
        print(doc["error"], file=sys.stderr)
        sys.exit(2)

    digests_filter = None
    if args.sent:
        try:
            digests_filter = plan_match.sent_digests(args.a, args.sent)
        except Exception as e:  # noqa: BLE001
            doc["error"] = f"cannot read the statements tidb-ab sent: {str(e)[:300]}"
            with open(args.json, "w") as f:
                json.dump(doc, f, indent=1)
            print(doc["error"], file=sys.stderr)
            sys.exit(2)
    elif args.queries:
        try:
            digests_filter = query_digests(args.a, args.queries)
        except Exception as e:  # noqa: BLE001
            doc["error"] = f"cannot compute query digests from {args.queries}: {str(e)[:300]}"
            with open(args.json, "w") as f:
                json.dump(doc, f, indent=1)
            print(doc["error"], file=sys.stderr)
            sys.exit(2)

    try:
        go_sum = summary_delta(read_summary(args.a, args.db),
                               (a_before or {}).get("summary"))
        rs_sum_all = summary_delta(read_summary(args.b, args.db, tolerate_binary_plan_blocked=True),
                                   (b_before or {}).get("summary"))
    except Exception as e:  # noqa: BLE001
        doc["error"] = f"cannot read statements_summary: {str(e)[:300]}"
        with open(args.json, "w") as f:
            json.dump(doc, f, indent=1)
        print(doc["error"], file=sys.stderr)
        sys.exit(2)

    if digests_filter is not None:
        go_sum = {k: v for k, v in go_sum.items() if k[1] in digests_filter}
        rs_sum = {k: v for k, v in rs_sum_all.items() if k[1] in digests_filter}
    else:
        rs_sum = rs_sum_all

    # Keep only Select SQL digests (from statements_summary_history WHERE STMT_TYPE = 'Select'),
    # excluding SET / SHOW / DDL statements and driver/census queries not in digests_filter.
    go_select_digests = {k[1] for k in go_sum}
    rs_select_digests = {k[1] for k in rs_sum}

    try:
        go_raw = parse_slow_log(read_file_slice(a_file, a_offset))
        rs_raw = parse_slow_log(read_file_slice(b_file, b_offset))
        go_recs = filter_slow_records(go_raw, db=args.db,
                                      digests=go_select_digests if go_select_digests else digests_filter)
        rs_recs = filter_slow_records(rs_raw, db=args.db,
                                      digests=(go_select_digests | rs_select_digests)
                                      if (go_select_digests or rs_select_digests) else digests_filter)
    except Exception as e:  # noqa: BLE001
        doc["error"] = f"cannot read slow log files: {str(e)[:300]}"
        with open(args.json, "w") as f:
            json.dump(doc, f, indent=1)
        print(doc["error"], file=sys.stderr)
        sys.exit(2)

    dec_conn = plan_match.connect(args.a)
    try:
        decoder = GoPlanDecoder(dec_conn)
        doc["slowlog"] = compare_slow_logs(go_recs, rs_recs, decoder)
        doc["summary"] = compare_summary_rows(go_sum, rs_sum, decoder)
    finally:
        dec_conn.close()

    code = 0
    if not doc["slowlog"]["go_records"]:
        doc["error"] = "Go TiDB's slow log has no matching records for this workload"
        code = 2
    elif not doc["summary"]["go_rows"]:
        doc["error"] = "Go TiDB's statements summary has no reads of this workload"
        code = 2
    elif args.expected:
        exp_doc = load_expected(args.expected)
        sl_exp = exp_doc.get("workloads", {}).get(args.workload, {})
        sm_exp = exp_doc.get("summary", {}).get(args.workload, {})
        doc["gate"] = gate_fields(
            doc["slowlog"]["digests"],
            sl_exp,
            label="slowlog record",
            rs_only_items=doc["slowlog"]["rs_only_digests"],
        )
        doc["summary_gate"] = gate_fields(
            doc["summary"]["keys"],
            sm_exp,
            label="summary row",
            rs_only_items=doc["summary"]["rs_only_keys"],
        )
        if doc["gate"]["worse"] or doc["summary_gate"]["worse"]:
            code = 1

    with open(args.json, "w") as f:
        json.dump(doc, f, indent=1)

    sl = doc["slowlog"]
    sm = doc["summary"]
    sfc = sl["field_counts"]
    mfc = sm["field_counts"]
    print(f"{args.workload} slowlog: paired {sl['paired']}/{sl['go_records']} "
          f"(missing {sl['missing']}, rs_only {sl['rs_only']}), "
          f"fields match={sfc['match']} mismatch={sfc['mismatch']} blocked={sfc['blocked']} "
          f"(rate={sl['field_match_rate']})")
    print(f"{args.workload} summary: paired {sm['paired']}/{sm['go_rows']} "
          f"(missing {sm['missing']}, rs_only {sm['rs_only']}), "
          f"fields match={mfc['match']} mismatch={mfc['mismatch']} blocked={mfc['blocked']} "
          f"(rate={sm['field_match_rate']})")
    for gname in ("gate", "summary_gate"):
        g = doc.get(gname) or {}
        for k in ("worse", "improved"):
            for line in g.get(k, []):
                print(f"{gname} {k}: {line}")
    sys.exit(code)


def cmd_expected(args):
    doc = expected_of(runs_in(args.inp), load_expected(args.expected))
    with open(args.out, "w") as f:
        json.dump(doc, f, indent=1)
        f.write("\n")


def main():
    ap = argparse.ArgumentParser()
    sub = ap.add_subparsers(dest="cmd", required=True)

    p = sub.add_parser("setup")
    p.add_argument("--a", required=True)
    p.add_argument("--b", required=True)
    p.add_argument("--a-file", help="explicit Go slow log path (default: SELECT @@tidb_slow_query_file)")
    p.add_argument("--a-dir", help="base directory if Go @@tidb_slow_query_file is relative")
    p.add_argument("--b-file", help="explicit tidb-rs slow log path (from --log-slow-query)")
    p.add_argument("--b-dir", help="base directory if B @@tidb_slow_query_file is relative")
    p.add_argument("--db", help="database whose base tables should have all stats sync-loaded on both servers")
    p.add_argument("--json", required=True)

    p = sub.add_parser("snapshot")
    p.add_argument("--ep", required=True)
    p.add_argument("--file")
    p.add_argument("--setup", help="slowlog-setup.json")
    p.add_argument("--side", choices=("a", "b"), default="a")
    p.add_argument("--db")
    p.add_argument("--json", required=True)

    p = sub.add_parser("collect")
    p.add_argument("--a", required=True)
    p.add_argument("--b", required=True)
    p.add_argument("--setup", help="slowlog-setup.json")
    p.add_argument("--a-file")
    p.add_argument("--b-file")
    p.add_argument("--db")
    p.add_argument("--workload", required=True)
    p.add_argument("--part", required=True)
    p.add_argument("--a-before")
    p.add_argument("--b-before")
    p.add_argument("--sent", nargs="*", help="tidb-ab results.jsonl paths")
    p.add_argument("--queries", help="TPC-H-style queries.sql file")
    p.add_argument("--expected", help="slowlog-expected.json; exit 1 when worse")
    p.add_argument("--json", required=True)

    p = sub.add_parser("expected")
    p.add_argument("--in", dest="inp", required=True)
    p.add_argument("--expected")
    p.add_argument("--out", required=True)

    args = ap.parse_args()
    {"setup": cmd_setup, "snapshot": cmd_snapshot, "collect": cmd_collect,
     "expected": cmd_expected}[args.cmd](args)


if __name__ == "__main__":
    main()
