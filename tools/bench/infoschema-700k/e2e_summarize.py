#!/usr/bin/env python3
"""Summarize JSONL output from e2e_driver.py into a Go v8.5.8 vs tidb-rs Markdown report."""

import json
import statistics
import sys
from collections import defaultdict


def med(vals):
    xs = [v for v in vals if v is not None]
    return statistics.median(xs) if xs else None


def fmt(v, digits=2):
    if v is None:
        return "—"
    return f"{v:,.{digits}f}"


def ratio_str(rust_v, go_v, lower_is_better=True):
    if rust_v is None or go_v is None or go_v == 0:
        return "—"
    r = rust_v / go_v
    if lower_is_better:
        return f"{r:.2f}x"
    return f"{r:.2f}x"


def load_records(path):
    verifies = []
    regimes = []
    with open(path, "r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            rec = json.loads(line)
            if rec.get("kind") == "verify":
                verifies.append(rec)
            elif rec.get("kind") == "regime":
                regimes.append(rec)
    return verifies, regimes


def main():
    if len(sys.argv) < 2:
        print("usage: e2e_summarize.py <results.jsonl>", file=sys.stderr)
        sys.exit(2)

    verifies, regimes = load_records(sys.argv[1])

    # 1. Startup / verification summary
    v_by_eng = defaultdict(list)
    for v in verifies:
        v_by_eng[v["engine"]].append(v)

    print("## 1. Startup Verification & Memory")
    print()
    print("| Engine | Rounds | Seeded DBs | Sample DB Tables | `tidb_schema_cache_size` | Startup Full Load (ms) | Startup RSS (MiB) | Startup VmHWM (MiB) | Point Plan | Range Plan |")
    print("|---|---:|---:|---:|---:|---:|---:|---:|---|---|")
    for eng in ("go", "rust"):
        rows = v_by_eng.get(eng, [])
        if not rows:
            continue
        r0 = rows[0]
        p_plan = " -> ".join(r0.get("point_plan", []))
        rg_plan = " -> ".join(r0.get("range_plan", []))
        print(
            f"| `{eng}` | {len(rows)} | {r0.get('seeded_dbs_seen')} | {r0.get('sample_db_tables_seen')} | "
            f"{r0.get('schema_cache_size')} | {fmt(med([x.get('startup_full_load_ms') for x in rows]), 1)} | "
            f"{fmt(med([x.get('startup_rss_mb') for x in rows]), 1)} | "
            f"{fmt(med([x.get('startup_hwm_mb') for x in rows]), 1)} | `{p_plan}` | `{rg_plan}` |"
        )
    print()

    # 2. Main side-by-side latency & throughput table (median across rounds)
    grouped = defaultdict(list)
    regime_order = []
    for r in regimes:
        rg = r["regime"]
        if rg not in regime_order:
            regime_order.append(rg)
        grouped[(rg, r["engine"])].append(r)

    print("## 2. SQL Query Throughput, Latency & Max Stall (Median Across Rounds)")
    print()
    print(
        "| Regime | Query Type | Engine | QPS (total) | p50 (ms) | p95 (ms) | p99 (ms) | p99.9 (ms) | Max Stall (ms) | Errors | Peak RSS (MiB) | VmHWM (MiB) | Full Reloads | Diff Loads |"
    )
    print(
        "|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|"
    )

    for rg in regime_order:
        if rg == "steady_point":
            qtypes = ["point"]
        elif rg == "steady_range":
            qtypes = ["range"]
        else:
            qtypes = ["point", "range"]

        for qt in qtypes:
            stats_eng = {}
            for eng in ("go", "rust"):
                rows = grouped.get((rg, eng), [])
                if not rows:
                    continue
                s = {
                    "qps": med([x["total_qps"] for x in rows]),
                    "p50": med([x[qt]["p50_ms"] for x in rows]),
                    "p95": med([x[qt]["p95_ms"] for x in rows]),
                    "p99": med([x[qt]["p99_ms"] for x in rows]),
                    "p999": med([x[qt]["p999_ms"] for x in rows]),
                    "max": med([x[qt]["max_ms"] for x in rows]),
                    "errs": sum(x["total_errors"] for x in rows),
                    "rss": med([x["rss_peak_mb"] for x in rows]),
                    "hwm": med([x["vmhwm_mb"] for x in rows]),
                    "full_loads": med([x["log_full_loads"] for x in rows]),
                    "diff_loads": med([x["log_diff_loads"] for x in rows]),
                }
                stats_eng[eng] = s
                print(
                    f"| `{rg}` | `{qt}` | `{eng}` | {fmt(s['qps'], 1)} | {fmt(s['p50'])} | "
                    f"{fmt(s['p95'])} | {fmt(s['p99'])} | {fmt(s['p999'])} | {fmt(s['max'])} | "
                    f"{s['errs']} | {fmt(s['rss'], 1)} | {fmt(s['hwm'], 1)} | "
                    f"{fmt(s['full_loads'], 1)} | {fmt(s['diff_loads'], 1)} |"
                )
            if "go" in stats_eng and "rust" in stats_eng:
                g, ru = stats_eng["go"], stats_eng["rust"]
                print(
                    f"| `{rg}` | `{qt}` | **rust/go** | **{ratio_str(ru['qps'], g['qps'], False)}** | "
                    f"{ratio_str(ru['p50'], g['p50'])} | {ratio_str(ru['p95'], g['p95'])} | "
                    f"**{ratio_str(ru['p99'], g['p99'])}** | **{ratio_str(ru['p999'], g['p999'])}** | "
                    f"**{ratio_str(ru['max'], g['max'])}** | — | "
                    f"**{ratio_str(ru['rss'], g['rss'])}** | **{ratio_str(ru['hwm'], g['hwm'])}** | — | — |"
                )
    print()

    # 3. Per-round breakdown for transparency
    print("## 3. Per-Round Detail")
    print()
    print("| Round | Engine | Regime | Total QPS | Point p99 / max (ms) | Range p99 / max (ms) | Peak RSS (MiB) | Full Loads (ms) | Diff Loads | DDL Ops | Errors |")
    print("|---:|---|---|---:|---|---|---:|---|---:|---:|---:|")
    for r in regimes:
        p = r["point"]
        rg_s = r["range"]
        p_str = f"{fmt(p['p99_ms'])} / {fmt(p['max_ms'])}" if p["count"] else "—"
        r_str = f"{fmt(rg_s['p99_ms'])} / {fmt(rg_s['max_ms'])}" if rg_s["count"] else "—"
        fl_ms = r.get("log_full_load_ms") or []
        fl_str = f"{r['log_full_loads']}" + (f" ({','.join(str(x) for x in fl_ms[:5])})" if fl_ms else "")
        ddl_ops = r["ddl"]["ops"] if r.get("ddl") else 0
        print(
            f"| {r['round']} | `{r['engine']}` | `{r['regime']}` | {fmt(r['total_qps'], 1)} | "
            f"{p_str} | {r_str} | {fmt(r['rss_peak_mb'], 1)} | {fl_str} | "
            f"{r['log_diff_loads']} | {ddl_ops} | {r['total_errors']} |"
        )


if __name__ == "__main__":
    main()
