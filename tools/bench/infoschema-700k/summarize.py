#!/usr/bin/env python3
"""Summarize Go v8.5.8 vs tidb-rs InfoSchema 700k benchmark BENCH_JSON logs into Markdown."""

import json
import sys
from collections import defaultdict


def mib(b):
    return b / (1024.0 * 1024.0)


def parse_file(path):
    records = []
    with open(path, "r", encoding="utf-8") as f:
        for line in f:
            idx = line.find("BENCH_JSON ")
            if idx != -1:
                payload = line[idx + len("BENCH_JSON "):].strip()
                records.append(json.loads(payload))
    return records


def main():
    if len(sys.argv) < 2:
        print("usage: summarize.py <jsonl_or_log_files...>", file=sys.stderr)
        sys.exit(2)

    records = []
    for p in sys.argv[1:]:
        records.extend(parse_file(p))

    # 1. Cold load & Memory table
    cold = {}
    warmups = defaultdict(dict)
    reloads = {}
    scan3 = {}
    ddl = {}
    conc = {}
    gc_stats = {}
    cliff_warm = {}
    cliff_read = {}
    evict_churn = {}
    ddl_curve = []

    for r in records:
        eng = r["engine"]
        phase = r["phase"]
        tables = r["tables"]
        cache = r.get("cache_mb", -1)
        if phase == "cold_load":
            cold[(tables, cache, eng)] = r
        elif phase.startswith("warmup_"):
            warmups[(tables, cache, phase)][eng] = r
        elif phase == "second_reload":
            reloads[(tables, cache, eng)] = r
        elif phase == "scan3way":
            scan3[tables] = r
        elif phase == "ddl_apply_diff":
            ddl[(tables, cache, eng)] = r
        elif phase.startswith("concurrent_"):
            conc[(tables, cache, phase, r["readers"], eng)] = r
        elif phase == "gc_old_version_stats":
            gc_stats[(tables, cache, eng)] = r
        elif phase == "cliff_warmup":
            cliff_warm[(tables, cache, r["warmed_tables"], eng)] = r
        elif phase == "cliff_steady_read":
            cliff_read[(tables, cache, r["hot_set"], r["readers"], eng)] = r
        elif phase == "evict_churn":
            evict_churn[(tables, cache, r["hot_set"], r["readers"], eng)] = r
        elif phase == "ddl_mem_curve":
            ddl_curve.append(r)

    if cold:
        print("## 1. Cold Load, Memory (RSS / Allocator) & Second Reload\n")
        print("| Tables | Cache (MiB) | Engine | Scan Wall (ms) | Build Wall (ms) | Total Wall (ms) | Total CPU (ms) | VmRSS (MiB) | VmHWM (MiB) | Alloc (MiB) | RSS B/tbl | Alloc B/tbl | 2nd Reload (ms) |")
        print("|---:|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
        keys = sorted({(t, c) for (t, c, _) in cold.keys()})
        for t, c in keys:
            for eng in ("go", "rust"):
                r = cold.get((t, c, eng))
                if not r:
                    continue
                ma = r["mem_after"]
                rel = reloads.get((t, c, eng))
                rel_s = f"{rel['total_wall_ms']:.1f}" if rel else "-"
                print(
                    f"| {t:,} | {c} | {eng} | {r['scan_wall_ms']:.1f} | {r['build_wall_ms']:.1f} | "
                    f"{r['total_wall_ms']:.1f} | {r['total_cpu_ms']:.1f} | "
                    f"{mib(ma['vm_rss_bytes']):.1f} | {mib(ma['vm_hwm_bytes']):.1f} | {mib(ma['alloc_bytes']):.1f} | "
                    f"{r['rss_delta_bytes_per_table']:.0f} | {r['alloc_delta_bytes_per_table']:.0f} | {rel_s} |"
                )
        print()

    if warmups:
        print("## 2. Hot Working-Set Memory (10k / 50k tables warmed)\n")
        print("| Tables | Cache (MiB) | Phase | Engine | Warm (ms) | VmRSS (MiB) | VmHWM (MiB) | Alloc (MiB) | Go NumGC | Go GC Pause Max (ms) |")
        print("|---:|---:|---|---|---:|---:|---:|---:|---:|---:|")
        for (t, c, ph) in sorted(warmups.keys()):
            for eng in ("go", "rust"):
                r = warmups[(t, c, ph)].get(eng)
                if not r:
                    continue
                ma = r["mem_after"]
                ngc = str(ma.get("num_gc", "-"))
                gmax = f"{ma['gc_pause_max_ms']:.2f}" if "gc_pause_max_ms" in ma else "-"
                print(
                    f"| {t:,} | {c} | {ph} | {eng} | {r['warm_ms']:.1f} | "
                    f"{mib(ma['vm_rss_bytes']):.1f} | {mib(ma['vm_hwm_bytes']):.1f} | {mib(ma['alloc_bytes']):.1f} | {ngc} | {gmax} |"
                )
        print()

    if scan3:
        print("## 3. S5 3-Way Meta Scan Comparison (Rust: Strict AST vs Option (b) Mode B Zero-AST vs Raw Fast Scan)\n")
        print("| Tables | Avg JSON (B) | (i) Strict AST Wall / CPU (ms) | (ii) Mode B Zero-AST Wall / CPU (ms) | (iii) Raw Fast Wall / CPU (ms) | Mode B Speedup vs Strict | Mode B / Raw Ratio |")
        print("|---:|---:|---:|---:|---:|---:|---:|")
        for t in sorted(scan3.keys()):
            r = scan3[t]
            print(
                f"| {t:,} | {r['avg_json_bytes']} | "
                f"{r['strict_ast_wall_ms']:.1f} / {r['strict_ast_cpu_ms']:.1f} | "
                f"{r['mode_b_zero_ast_wall_ms']:.1f} / {r['mode_b_zero_ast_cpu_ms']:.1f} | "
                f"{r['raw_fast_wall_ms']:.1f} / {r['raw_fast_cpu_ms']:.1f} | "
                f"{r['mode_b_vs_strict_speedup']:.2f}x | {r['mode_b_vs_raw_ratio']:.2f}x |"
            )
        print()

    if ddl:
        print("## 4. Incremental ApplyDiff DDL Latency\n")
        print("| Tables | Cache (MiB) | Engine | Ops | p50 (us) | p99 (us) | Max (us) |")
        print("|---:|---:|---|---:|---:|---:|---:|")
        for (t, c) in sorted({(t, c) for (t, c, _) in ddl.keys()}):
            for eng in ("go", "rust"):
                r = ddl.get((t, c, eng))
                if not r:
                    continue
                print(f"| {t:,} | {c} | {eng} | {r['ops']} | {r['p50_us']:.1f} | {r['p99_us']:.1f} | {r['max_us']:.1f} |")
        print()

    if conc:
        print("## 5. Concurrent Query Latency (4 Regimes)\n")
        print("| Tables | Cache (MiB) | Regime | Readers | Engine | Point QPS | Pt p50 (us) | Pt p99 (us) | Pt p99.9 (us) | Pt Max Stall (ms) | List p50 (us) | List p99 (us) | List Max Stall (ms) |")
        print("|---:|---:|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|")
        keys = sorted({(t, c, ph, rd) for (t, c, ph, rd, _) in conc.keys()})
        for (t, c, ph, rd) in keys:
            for eng in ("go", "rust"):
                r = conc.get((t, c, ph, rd, eng))
                if not r:
                    continue
                print(
                    f"| {t:,} | {c} | {ph} | {rd} | {eng} | {r['point_ops_per_sec']:,.0f} | "
                    f"{r['point_p50_us']:.1f} | {r['point_p99_us']:.1f} | {r['point_p999_us']:.1f} | {r['point_max_stall_ms']:.2f} | "
                    f"{r['list_p50_us']:.1f} | {r['list_p99_us']:.1f} | {r['list_max_stall_ms']:.2f} |"
                )
        print()

    if gc_stats:
        print("## 6. GCOldVersion Pause Stats\n")
        print("| Tables | Cache (MiB) | Engine | Calls | Removed | p50 (us) | p99 (us) | Max (ms) |")
        print("|---:|---:|---|---:|---:|---:|---:|---:|")
        for (t, c) in sorted({(t, c) for (t, c, _) in gc_stats.keys()}):
            for eng in ("go", "rust"):
                r = gc_stats.get((t, c, eng))
                if not r:
                    continue
                print(f"| {t:,} | {c} | {eng} | {r['calls']} | {r['removed']} | {r['p50_us']:.1f} | {r['p99_us']:.1f} | {r['max_ms']:.2f} |")
        print()

    if cliff_read:
        print("## 7. High-Cache SIEVE 262k Cliff Probe\n")
        print("| Tables | Cache (MiB) | Warmed | Readers | Engine | Point QPS | Pt p50 (us) | Pt p99 (us) | Pt p99.9 (us) | Pt Max Stall (ms) |")
        print("|---:|---:|---:|---:|---|---:|---:|---:|---:|---:|")
        keys = sorted({(t, c, h, rd) for (t, c, h, rd, _) in cliff_read.keys()})
        for (t, c, h, rd) in keys:
            for eng in ("go", "rust"):
                r = cliff_read.get((t, c, h, rd, eng))
                if not r:
                    continue
                print(
                    f"| {t:,} | {c} | {h:,} | {rd} | {eng} | {r['point_ops_per_sec']:,.0f} | "
                    f"{r['point_p50_us']:.1f} | {r['point_p99_us']:.1f} | {r['point_p999_us']:.1f} | {r['point_max_stall_ms']:.2f} |"
                )
        print()

    if evict_churn:
        print("## 8. Over-Capacity SIEVE Eviction Churn Stress\n")
        print("| Tables | Cache (MiB) | Hot Set | Readers | Engine | Point QPS | Pt p50 (us) | Pt p99 (us) | Pt p99.9 (us) | Pt Max Stall (ms) | Hit Ratio | Evictions | Cache Entries | VmRSS (MiB) | Alloc (MiB) |")
        print("|---:|---:|---:|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
        keys = sorted({(t, c, h, rd) for (t, c, h, rd, _) in evict_churn.keys()})
        for (t, c, h, rd) in keys:
            for eng in ("go", "rust"):
                r = evict_churn.get((t, c, h, rd, eng))
                if not r:
                    continue
                ma = r.get("mem_after", {})
                print(
                    f"| {t:,} | {c} | {h:,} | {rd} | {eng} | {r['point_ops_per_sec']:,.0f} | "
                    f"{r['point_p50_us']:.1f} | {r['point_p99_us']:.1f} | {r['point_p999_us']:.1f} | {r['point_max_stall_ms']:.2f} | "
                    f"{r.get('cache_hit_ratio', 0.0) * 100.0:.1f}% | {r.get('cache_evictions', 0):,} | {r.get('cache_entries', 0):,} | "
                    f"{mib(ma.get('vm_rss_bytes', 0)):.1f} | {mib(ma.get('alloc_bytes', 0)):.1f} |"
                )
        print()

    if ddl_curve:
        print("## 9. Sustained DDL + Multi-Reload + GC Drain Memory Curve\n")
        print("| Tables | Cache (MiB) | Step | Engine | Elapsed (ms) | Ops/Removed | GC Rounds | p99 (us) | Max (ms) | byName | Resident | pid2tid | Cache | VmRSS (MiB) | VmHWM (MiB) | Alloc (MiB) | RSS B/tbl | Alloc B/tbl |")
        print("|---:|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
        by_key = {}
        steps = []
        seen_steps = set()
        for r in ddl_curve:
            k = (r["tables"], r.get("cache_mb", -1), r["step"])
            if k not in seen_steps:
                seen_steps.add(k)
                steps.append(k)
            by_key[(k, r["engine"])] = r
        steps.sort()
        for k in steps:
            t, c, st = k
            for eng in ("go", "rust"):
                r = by_key.get((k, eng))
                if not r:
                    continue
                ma = r["mem_after"]
                print(
                    f"| {t:,} | {c} | `{st}` | {eng} | {r['elapsed_ms']:.1f} | {r['ops_or_removed']:,} | {r['gc_rounds']:,} | "
                    f"{r['p99_us']:.1f} | {r['max_ms']:.2f} | {r['by_name_entries']:,} | {r.get('table_info_resident_entries', 0):,} | "
                    f"{r.get('pid2tid_entries', 0):,} | {r['cache_entries']:,} | "
                    f"{mib(ma['vm_rss_bytes']):.1f} | {mib(ma['vm_hwm_bytes']):.1f} | {mib(ma['alloc_bytes']):.1f} | "
                    f"{r['rss_delta_bytes_per_table']:.0f} | {r['alloc_delta_bytes_per_table']:.0f} |"
                )
        print()


if __name__ == "__main__":
    main()
