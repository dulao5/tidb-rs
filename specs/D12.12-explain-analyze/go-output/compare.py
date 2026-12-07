#!/usr/bin/env python3
"""Compare tidb-rs EXPLAIN ANALYZE output with the Go baseline by spec section 5.3.

    python3 compare.py <go dir> <tidb-rs dir>

Drops the fields of rulings R58-R60 from the Go side, treats HashAgg loops (and of the
operators above it) as structure-only (ruling R61, spec section 6 item 8), and accepts keys Go prints only
when > 0. Prints one line per statement and format: equal, unstable-only or different.
"""
import json, os, re, sys

go_dir, rs_dir = sys.argv[1], sys.argv[2]
DUR = re.compile(r"^(0s|\d+(\.\d+)?(ns|µs|ms|s|m|h)|(\d+h)?(\d+m)?\d+(\.\d+)?s)$")
EXEMPT_READER = {"rpc_info", "rpc_errors", "backoff"}             # R59
POINT_KEEP = {"time", "loops", "RU"}                              # R60
# Keys Go prints only when the value is > 0 (client-go util/execdetails.go ScanDetail.String
# :455 and TimeDetail.String :660; TiDB distsql/select_result.go and util/execdetails): may be
# absent from every Go run and present in Rust (spec 5.3 "only in some Go runs" keys).
OPTIONAL = {"cache_hit_count", "delete_skipped_count", "get_snapshot_time", "key_skipped_count",
            "read_byte", "read_count", "read_time", "tikv_wall_time", "total_keys",
            "total_kv_read_wall_time", "total_process_keys", "total_process_keys_size",
            "total_process_time", "total_suspend_time", "total_wait_time", "build_task_duration",
            "copr_cache", "copr_cache_hit_ratio", "max_distsql_concurrency", "max_extra_concurrency",
            "max_proc_keys", "p95_proc_keys", "store_batch_fallback_num", "store_batch_num",
            "tot_proc", "tot_wait", "rocksdb", "block"}

def split_top(s):
    out, depth, cur, i = [], 0, "", 0
    while i < len(s):
        c = s[i]
        if c == "{": depth += 1
        elif c == "}": depth -= 1
        if depth == 0 and s.startswith(", ", i):
            out.append(cur); cur = ""; i += 2; continue
        cur += c; i += 1
    if cur: out.append(cur)
    return out

def parse(s):
    items = []
    for it in split_top(s.strip()):
        m = re.match(r"^([^:{]+?)\s*(:\s*)?(\{.*\})$", it, re.S)
        if m:
            items.append((m.group(1).strip(), parse(m.group(3)[1:-1])))
            continue
        k, sep, v = it.partition(":")
        items.append((k.strip(), v.strip()) if sep else (it.strip(), ""))
    return items

def exempt(items, op):
    if op.startswith(("Point_Get", "Batch_Point_Get")):
        return [(k, v) for k, v in items if k in POINT_KEEP]
    return [(k, v) for k, v in items if k not in EXEMPT_READER and not k.endswith("_backoff")]

def cmp_tree(gos, rs, path, diffs, unstable, structure_only=()):
    keys_all = [k for k, _ in gos[0] if all(k in dict(g) for g in gos)]
    keys_any = {k for g in gos for k, _ in g}
    rk = [k for k, _ in rs]
    for k in rk:
        if k not in keys_any:
            if k in OPTIONAL:
                unstable.append(f"{path}: optional key '{k}' (Go prints it only when > 0)")
            else:
                diffs.append(f"{path}: key '{k}' never in Go")
    order = [k for k in rk if k in keys_all]
    if order != keys_all:
        diffs.append(f"{path}: required keys {keys_all} vs rust {rk}")
    rd = dict(rs)
    for k in keys_all:
        if k not in rd: continue
        gv = [dict(g)[k] for g in gos]; rv = rd[k]
        p = f"{path}.{k}"
        if isinstance(gv[0], list):
            if not isinstance(rv, list): diffs.append(f"{p}: Go tree, rust {rv!r}"); continue
            cmp_tree(gv, rv, p, diffs, unstable); continue
        if isinstance(rv, list): diffs.append(f"{p}: rust tree"); continue
        if all(DUR.match(x) for x in gv):
            if not DUR.match(rv): diffs.append(f"{p}: rust {rv!r} not a duration")
            continue
        if k in structure_only:  # R61, spec 6 item 8: HashAgg loops (N6 partition)
            if len(set(gv)) == 1 and rv != gv[0]:
                unstable.append(f"{p}: structure-only (spec 6 item 8): Go {gv} rust {rv!r}")
            if not re.match(r"^\d+$", rv): diffs.append(f"{p}: {rv!r} not a count")
            continue
        if k == "RU":
            if not re.match(r"^\d+\.\d\d$", rv): diffs.append(f"{p}: RU {rv!r}")
            continue
        if len(set(gv)) == 1:
            if rv != gv[0]: diffs.append(f"{p}: Go {gv[0]!r} rust {rv!r}")
        else:
            unstable.append(f"{p}: Go {gv} rust {rv!r}")
            if not re.match(r"^[\d.]+(%| ?[KMG]?i?B)?$", rv): diffs.append(f"{p}: Go unstable {gv}, rust {rv!r} bad format")

ROWCOLS = {"id", "estRows", "estCost", "task", "access object", "operator info"}

def cmp_row(name, gruns_rows, rrow, cols, diffs, unstable, above_hash_agg=False):
    op = rrow[cols.index("id")].strip(" │├└─")
    for i, c in enumerate(cols):
        gv = [r[i] for r in gruns_rows]; rv = rrow[i]; p = f"{name} {op} {c}"
        if c in ROWCOLS:
            if rv != gv[0]: diffs.append(f"{p}: Go {gv[0]!r} rust {rv!r}")
        elif c == "actRows":
            if len(set(gv)) == 1:
                if rv != gv[0]: diffs.append(f"{p}: Go {gv[0]!r} rust {rv!r}")
            else:
                unstable.append(f"{p}: Go {gv} rust {rv}")
        elif c in ("memory", "disk"):
            if (rv == "N/A") != (gv[0] == "N/A"): diffs.append(f"{p}: Go {gv[0]!r} rust {rv!r}")
        elif c == "execution info":
            gos = [exempt(parse(x), op) for x in gv]
            cmp_tree(gos, parse(rv), p, diffs, unstable, ("loops",) if above_hash_agg else ())

def depth(id_):
    return len(id_) - len(id_.lstrip(" │├└─"))


def is_root_hash_agg(id_, task):
    return id_.strip(" │├└─").startswith("HashAgg") and task == "root"


def hash_agg_or_above_rows(rows, cols):
    """Per row: it is a root HashAgg or has one in its subtree (spec 6 item 8)."""
    ii, ti = cols.index("id"), cols.index("task")
    out = []
    for i, r in enumerate(rows):
        d, hit = depth(r[ii]), is_root_hash_agg(r[ii], r[ti])
        for r2 in rows[i + 1:]:
            if depth(r2[ii]) <= d: break
            hit = hit or is_root_hash_agg(r2[ii], r2[ti])
        out.append(hit)
    return out


def json_hash_agg_or_above(n):
    sub = any(json_hash_agg_or_above(c) for c in n.get("subOperators", []))
    n["_ha"] = sub or is_root_hash_agg(n["id"], n.get("taskType", ""))
    return n["_ha"]


def json_nodes(n, out):
    out.append(n)
    for c in n.get("subOperators", []): json_nodes(c, out)
    return out

JMAP = {"id": "id", "estRows": "estRows", "actRows": "actRows", "taskType": "task", "accessObject": "access object",
        "executeInfo": "execution info", "operatorInfo": "operator info", "estCost": "estCost",
        "memoryInfo": "memory", "diskInfo": "disk"}

total = {"equal": 0, "unstable-only": 0, "different": 0}
for f in sorted(os.listdir(go_dir)):
    if not f.endswith(".json") or f == "env.json": continue
    name = f[:-5]
    g = json.load(open(os.path.join(go_dir, f)))
    rp = os.path.join(rs_dir, f)
    if not os.path.exists(rp):
        print(f"{name}: NOT RUN on tidb-rs"); continue
    r = json.load(open(rp))
    diffs, unstable = [], []
    if g["columns"] != r["columns"]: diffs.append(f"{name}: column metadata differs")
    for rrun in r["runs"]:
        if g["format"] == "tidb_json":
            groots = [json.loads(run[0][0])[0] for run in g["runs"]]
            for x in groots: json_hash_agg_or_above(x)
            gn = [json_nodes(x, []) for x in groots]
            rn = json_nodes(json.loads(rrun[0][0])[0], [])
            keys = list(JMAP)
            if len(rn) != len(gn[0]): diffs.append(f"{name}: {len(gn[0])} nodes vs {len(rn)}"); continue
            for i, node in enumerate(rn):
                gk = [k for k in gn[0][i] if k not in ("subOperators", "_ha")]; rk = [k for k in node if k != "subOperators"]
                if gk != rk: diffs.append(f"{name} node {i}: json keys {gk} vs {rk}")
                cols = [JMAP[k] for k in keys if k in gn[0][i]]
                grows = [[str(x[i].get(k, "")) for k in keys if k in gn[0][i]] for x in gn]
                cmp_row(name, grows, [str(node.get(k, "")) for k in keys if k in gn[0][i]], cols, diffs, unstable, gn[0][i]["_ha"])
        else:
            cols = [c["name"] for c in g["columns"]]
            if len(rrun) != len(g["runs"][0]): diffs.append(f"{name}: {len(g['runs'][0])} rows vs {len(rrun)}"); continue
            ha = hash_agg_or_above_rows(g["runs"][0], cols)
            for i, row in enumerate(rrun):
                cmp_row(name, [run[i] for run in g["runs"]], row, cols, diffs, unstable, ha[i])
    diffs = list(dict.fromkeys(diffs)); unstable = list(dict.fromkeys(unstable))
    cls = "different" if diffs else ("unstable-only" if unstable else "equal")
    total[cls] += 1
    print(f"{name}: {cls}")
    for d in diffs: print("   DIFF", d)
print(total)
