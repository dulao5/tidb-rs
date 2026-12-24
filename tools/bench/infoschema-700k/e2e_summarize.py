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


def fmt_med_spread(vals, digits=2):
    xs = [v for v in vals if v is not None]
    if not xs:
        return "—"
    m = statistics.median(xs)
    if len(xs) == 1:
        return f"{m:,.{digits}f}"
    return f"{m:,.{digits}f} ({min(xs):,.{digits}f}..{max(xs):,.{digits}f})"


def ratio_str(rust_v, go_v):
    if rust_v is None or go_v is None or go_v == 0:
        return "—"
    return f"{rust_v / go_v:.2f}x"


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


def qtypes_for_regime(rg):
    base = rg.split(":", 1)[0]
    if base == "baseline_do1":
        return ["do1"]
    if base in ("cold_uniform", "cold_zipf"):
        return ["cold"]
    if base == "steady_point":
        return ["point"]
    if base == "steady_range":
        return ["range"]
    return ["point", "range"]


def row_steady_status(rows):
    """Returns (steady_ok: bool, note: str) for a group of regime rows."""
    metas = [x.get("phase_meta") for x in rows if isinstance(x.get("phase_meta"), dict)]
    steady_metas = [m for m in metas if m.get("phase") == "steady"]
    if not steady_metas:
        return True, ""
    waits = [m.get("stabilize_wait_s") for m in steady_metas if m.get("stabilize_wait_s") is not None]
    wait_s = f"{med(waits):.1f}s" if waits else "—"
    if any(m.get("steady_reached") is False for m in steady_metas):
        max_w = steady_metas[0].get("steady_max_wait_s")
        max_s = f"{max_w:.0f}s" if max_w is not None else wait_s
        return False, f"UNSTABILIZED (timeout {max_s})"
    return True, f"steady (wait {wait_s})"


def main():
    if len(sys.argv) < 2:
        print("usage: e2e_summarize.py <results.jsonl>", file=sys.stderr)
        sys.exit(2)

    verifies, regimes = load_records(sys.argv[1])

    # 1. Startup, CPU Pinning & Cgroup Verification
    v_by_eng = defaultdict(list)
    for v in verifies:
        v_by_eng[v["engine"]].append(v)

    print("## 1. Startup, CPU Isolation & Cgroup Verification")
    print()
    print(
        "| Engine | Rounds | Target CPUs (Verified / Cfg) | Cgroup `memory.max` | Seeded DBs | Sample DB Tables | `tidb_schema_cache_size` | Startup Ready (ms) | Startup Full Load (ms) | Startup RSS (MiB) | Startup VmHWM (MiB) | Point / Range Plan |"
    )
    print("|---|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---|")
    for eng in ("go", "rust"):
        rows = v_by_eng.get(eng, [])
        if not rows:
            continue
        r0 = rows[0]
        p_plan = " -> ".join(r0.get("point_plan", []))
        rg_plan = " -> ".join(r0.get("range_plan", []))
        actual_cpus = r0.get("target_cpus_allowed") or r0.get("target_cpus")
        t_cpus = f"`{actual_cpus}` / `{r0.get('target_cpus')}` ({r0.get('target_cores')})"
        cg_str = f"`{r0.get('cgroup_memory_max')}` (`{r0.get('cgroup')}`)"
        print(
            f"| `{eng}` | {len(rows)} | {t_cpus} | {cg_str} | {r0.get('seeded_dbs_seen')} | "
            f"{r0.get('sample_db_tables_seen')} | {r0.get('schema_cache_size')} | "
            f"{fmt_med_spread([x.get('startup_ready_ms') for x in rows], 1)} | "
            f"{fmt_med_spread([x.get('startup_full_load_ms') for x in rows], 1)} | "
            f"{fmt_med_spread([x.get('startup_rss_mb') for x in rows], 1)} | "
            f"{fmt_med_spread([x.get('startup_hwm_mb') for x in rows], 1)} | `{p_plan}` / `{rg_plan}` |"
        )
    print()

    grouped = defaultdict(list)
    regime_order = []
    for r in regimes:
        rg = r["regime"]
        if rg not in regime_order:
            regime_order.append(rg)
        grouped[(rg, r["engine"])].append(r)

    def regime_cache_limit_status(rg):
        """Returns (valid: bool, note: str) checking each engine's observed cache_limit_mb against
        its own configured cache_mb (supporting intentional asymmetric comparisons such as
        Go 512 MiB vs Rust 676 MiB while flagging any drift from configured limits).
        """
        lims = {}
        cfgs = {}
        for eng in ("go", "rust"):
            rows = grouped.get((rg, eng), [])
            if rows:
                cfgs[eng] = rows[0].get("cache_mb")
                lims[eng] = med([x.get("cache_limit_mb") for x in rows])
        reasons = []
        for eng, lm in lims.items():
            cfg_mb = cfgs.get(eng)
            if lm is not None and cfg_mb is not None and abs(lm - float(cfg_mb)) > 1.0:
                reasons.append(f"{eng}={lm:.1f} != cfg={cfg_mb}")
        if (
            "go" in lims
            and "rust" in lims
            and lims["go"] is not None
            and lims["rust"] is not None
            and cfgs.get("go") == cfgs.get("rust")
            and abs(lims["go"] - lims["rust"]) > 1.0
        ):
            reasons.append(f"go={lims['go']:.1f} vs rust={lims['rust']:.1f} MiB")
        if reasons:
            return False, "; ".join(reasons)
        if "go" in cfgs and "rust" in cfgs and cfgs["go"] != cfgs["rust"]:
            return True, f"asymmetric (go={cfgs['go']} MiB, rust={cfgs['rust']} MiB)"
        return True, "OK"

    invalid_regimes = [
        (rg, reason)
        for rg in regime_order
        for ok, reason in [regime_cache_limit_status(rg)]
        if not ok
    ]

    # 2. Main Side-by-Side Latency, Throughput & Global Stall Table (Median + min..max Spread)
    print("## 2. SQL Throughput, Client Latency, Global Stall & Server Latency (Median & Spread Across Rounds)")
    print()
    if invalid_regimes:
        print(
            "> **WARNING — INVALID COMPARISON**: One or more regimes have mismatched `tidb_domain_infoschema_v2_cache_limit` "
            "between engines or against `--cache-mb` ("
            + ", ".join(f"`{rg}`: {rsn}" for rg, rsn in invalid_regimes[:3])
            + (f", ... +{len(invalid_regimes) - 3} more" if len(invalid_regimes) > 3 else "")
            + "). Affected comparison rows are marked **INVALID** below."
        )
        print()
    print(
        "> **Methodology note**: Load is generated by a closed-loop Go `database/sql` client (`coordinated_omission_corrected = false`). "
        "Per-request percentiles are not coordinated-omission-corrected; **Global Max Stall** reports the longest wall-clock window "
        "across all readers with zero completions. **Server Avg (ms)** comes from exact `/metrics` "
        "`tidb_server_handle_query_duration_seconds_sum / _count` deltas (primary server-side latency signal because the smallest "
        "histogram bucket is `0.5 ms`, which has no resolution for sub-ms point queries); **Server Max UB (ms)** reports the highest "
        "populated histogram bucket upper bound."
    )
    print()
    print(
        "| Regime | Query | Engine | QPS (med, min..max) | p50 (ms) | p99 (ms) | p99.9 (ms) | Max Req (ms) | Global Max Stall (ms) | Server Avg / Max UB (ms) | Peak RSS (MiB) | VmHWM (MiB) | Errors |"
    )
    print("|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|")

    for rg in regime_order:
        rg_valid, rg_invalid_reason = regime_cache_limit_status(rg)
        for qt in qtypes_for_regime(rg):
            stats_eng = {}
            for eng in ("go", "rust"):
                rows = grouped.get((rg, eng), [])
                if not rows:
                    continue
                qps_v = [x["total_qps"] for x in rows]
                p50_v = [x[qt]["p50_ms"] for x in rows]
                p99_v = [x[qt]["p99_ms"] for x in rows]
                p999_v = [x[qt]["p999_ms"] for x in rows]
                max_v = [x[qt]["max_ms"] for x in rows]
                gst_v = [x.get("global_max_stall_ms") for x in rows]
                savg_v = [(x.get("server_qdur") or {}).get("avg_ms") for x in rows]
                smax_v = [(x.get("server_qdur") or {}).get("max_bucket_ub_ms") for x in rows]
                rss_v = [x["rss_peak_mb"] for x in rows]
                hwm_v = [x["vmhwm_mb"] for x in rows]
                errs = sum(x["total_errors"] for x in rows)
                stats_eng[eng] = {
                    "qps": med(qps_v),
                    "p50": med(p50_v),
                    "p99": med(p99_v),
                    "p999": med(p999_v),
                    "max": med(max_v),
                    "gst": med(gst_v),
                    "savg": med(savg_v),
                    "rss": med(rss_v),
                    "hwm": med(hwm_v),
                }
                s_srv = f"{fmt(med(savg_v), 3)} / {fmt(med(smax_v))}"
                st_ok, st_note = row_steady_status(rows)
                stats_eng[eng]["steady_ok"] = st_ok
                if not rg_valid:
                    eng_label = f"`{eng}` (**INVALID**)"
                elif not st_ok:
                    eng_label = f"`{eng}` (**{st_note}**)"
                else:
                    eng_label = f"`{eng}`"
                print(
                    f"| `{rg}` | `{qt}` | {eng_label} | {fmt_med_spread(qps_v, 1)} | "
                    f"{fmt_med_spread(p50_v)} | {fmt_med_spread(p99_v)} | {fmt_med_spread(p999_v)} | "
                    f"{fmt_med_spread(max_v)} | {fmt_med_spread(gst_v)} | {s_srv} | "
                    f"{fmt_med_spread(rss_v, 1)} | {fmt_med_spread(hwm_v, 1)} | {errs} |"
                )
            if "go" in stats_eng and "rust" in stats_eng:
                if not rg_valid:
                    print(
                        f"| `{rg}` | `{qt}` | **INVALID** | **INVALID** ({rg_invalid_reason}) | "
                        "INVALID | INVALID | INVALID | INVALID | INVALID | INVALID | INVALID | INVALID | — |"
                    )
                elif not (stats_eng["go"]["steady_ok"] and stats_eng["rust"]["steady_ok"]):
                    print(
                        f"| `{rg}` | `{qt}` | **UNSTABILIZED** | **UNSTABILIZED (not reported as steady-state)** | "
                        "— | — | — | — | — | — | — | — | — |"
                    )
                else:
                    g, ru = stats_eng["go"], stats_eng["rust"]
                    print(
                        f"| `{rg}` | `{qt}` | **rust/go** | **{ratio_str(ru['qps'], g['qps'])}** | "
                        f"{ratio_str(ru['p50'], g['p50'])} | **{ratio_str(ru['p99'], g['p99'])}** | "
                        f"**{ratio_str(ru['p999'], g['p999'])}** | **{ratio_str(ru['max'], g['max'])}** | "
                        f"**{ratio_str(ru['gst'], g['gst'])}** | **{ratio_str(ru['savg'], g['savg'])}** (avg) | "
                        f"**{ratio_str(ru['rss'], g['rss'])}** | **{ratio_str(ru['hwm'], g['hwm'])}** | — |"
                    )
    print()

    # 3. InfoSchema v2 Cache Misses & Evictions
    print("## 3. InfoSchema v2 Cache Miss, Eviction & Working-Set Proof")
    print()
    if regimes:
        r0 = regimes[0]
        cold_warm = r0.get("cold_warmup_tables", 0)
        warm_note = (
            f"cold start (`cold_warmup_tables=0`)"
            if cold_warm == 0
            else f"pre-warmed `{cold_warm}` seeded tables"
        )
        eng_cfgs = {}
        for x in regimes:
            eng = x.get("engine")
            if eng in ("go", "rust") and eng not in eng_cfgs and x.get("cache_mb") is not None:
                eng_cfgs[eng] = x["cache_mb"]
        if len(eng_cfgs) == 2 and eng_cfgs["go"] != eng_cfgs["rust"]:
            limit_desc = f"`go={eng_cfgs['go']} MiB, rust={eng_cfgs['rust']} MiB`"
        else:
            limit_desc = f"`{r0.get('cache_mb')} MiB`"
        print(
            f"- Cache limit: {limit_desc} vs estimated seeded working set `~{r0.get('est_working_set_mb')} MiB` "
            f"(`{r0.get('tables')}` tables); cold regimes start from {warm_note}; target restarted between regimes = `{r0.get('restarted_before_regime')}`."
        )
        print()
    print(
        "| Regime | Engine | Hit Rate (%) | Cache Hits (med) | Cache Misses (med) | Cache Evicts (med) | Retained (miss-evict) | Accounted B/Table | Start Cache (MiB) | End Cache (MiB) | Cache Limit (MiB) | Start RSS (MiB) | Status |"
    )
    print("|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|")
    for rg in regime_order:
        rg_valid, rg_invalid_reason = regime_cache_limit_status(rg)
        for eng in ("go", "rust"):
            rows = grouped.get((rg, eng), [])
            if not rows:
                continue
            hits_med = med([x.get("cache_hits") for x in rows])
            miss_med = med([x.get("cache_misses") for x in rows])
            ev_med = med([x.get("cache_evicts") for x in rows])
            if hits_med is not None and miss_med is not None and (hits_med + miss_med) > 0:
                hit_rate_s = f"{100.0 * hits_med / (hits_med + miss_med):.2f}%"
            else:
                hit_rate_s = "—"
            ret_vals = []
            bpt_vals = []
            for x in rows:
                ret = x.get("cache_retained_end")
                if ret is None:
                    cm = x.get("cache_misses")
                    ce = x.get("cache_evicts")
                    if cm is not None and ce is not None:
                        ret = cm - ce
                if ret is not None:
                    ret_vals.append(ret)
                cs1 = x.get("cache_size_end_mb")
                if ret is not None and ret > 0 and cs1 is not None and cs1 > 0.1:
                    bpt_vals.append((cs1 * 1024 * 1024) / ret)
            lim_med = med([x.get("cache_limit_mb") for x in rows])
            lim_s = fmt(lim_med, 1)
            st_ok, st_note = row_steady_status(rows)
            if not rg_valid:
                status_s = f"**INVALID** ({rg_invalid_reason})"
            elif not st_ok:
                status_s = f"**{st_note}**"
            elif st_note:
                status_s = f"{rg_invalid_reason}; {st_note}" if rg_invalid_reason != "OK" else st_note
            else:
                status_s = rg_invalid_reason
            print(
                f"| `{rg}` | `{eng}` | {hit_rate_s} | "
                f"{fmt_med_spread([x.get('cache_hits') for x in rows], 0)} | "
                f"{fmt_med_spread([x.get('cache_misses') for x in rows], 0)} | "
                f"{fmt_med_spread([x.get('cache_evicts') for x in rows], 0)} | "
                f"{fmt_med_spread(ret_vals, 0)} | "
                f"{fmt(med(bpt_vals), 0)} | "
                f"{fmt(med([x.get('cache_size_start_mb') for x in rows]), 2)} | "
                f"{fmt(med([x.get('cache_size_end_mb') for x in rows]), 2)} | "
                f"{lim_s} | "
                f"{fmt(med([x.get('rss_start_mb') for x in rows]), 1)} | {status_s} |"
            )
    print()

    # 4. Per-Process CPU Accounting & Verified Affinity
    print("## 4. Per-Process CPU Accounting & Verified Allowed CPUs (Median CPU s & % of Pinned Cores)")
    print()
    print(
        "| Regime | Engine | Target `tidb-server` | `load-client` (Go) | `tikv-server` | `pd-server` | `ddl-helper` | `reload-daemon` |"
    )
    print("|---|---|---|---|---|---|---|---|")

    def fmt_cpu(rows, key):
        s_vals = [((x.get("proc_cpu") or {}).get(key) or {}).get("cpu_s") for x in rows]
        p_vals = [((x.get("proc_cpu") or {}).get(key) or {}).get("pct_of_assigned_cores") for x in rows]
        cpus_allowed = next(
            (((x.get("proc_cpus_allowed") or {}).get(key)) for x in rows if (x.get("proc_cpus_allowed") or {}).get(key)),
            None,
        )
        ms = med(s_vals)
        mp = med(p_vals)
        if ms is None:
            return "—"
        if cpus_allowed:
            return f"{ms:.2f}s ({mp:.1f}%, `{cpus_allowed}`)"
        return f"{ms:.2f}s ({mp:.1f}%)"

    for rg in regime_order:
        for eng in ("go", "rust"):
            rows = grouped.get((rg, eng), [])
            if not rows:
                continue
            print(
                f"| `{rg}` | `{eng}` | {fmt_cpu(rows, 'target')} | {fmt_cpu(rows, 'load_client')} | "
                f"{fmt_cpu(rows, 'tikv')} | {fmt_cpu(rows, 'pd')} | "
                f"{fmt_cpu(rows, 'ddl_helper')} | {fmt_cpu(rows, 'reload_daemon')} |"
            )
    print()

    # 5. Reload Parity & 100ms Throughput Timelines
    reload_rows = [r for r in regimes if r["regime"] == "concurrent_reload_ddl"]
    if reload_rows:
        print("## 5. Reload Work Parity & 100 ms Throughput Timeline Around Reloads")
        print()
        print(
            "| Round | Engine | Triggers | Target Full Loads (Log) | Metric Full Loads (`action=load-all`) | Parity OK? | Full Load ms | Apply Wait ms | Global Max Stall (ms @ s) | DDL Ops | 100 ms QPS Window Around Reload #1 (`[-1s..+3s]`) |"
        )
        print("|---:|---|---:|---:|---:|---|---|---|---:|---:|---|")
        for r in reload_rows:
            rel = r.get("reload") or {}
            trigs = rel.get("triggers", 0)
            fl = r.get("log_full_loads", 0)
            mfl = r.get("metric_load_all_count")
            mfl_s = fmt(mfl, 0) if mfl is not None else "—"
            parity = (
                "OK"
                if r.get("reload_parity_ok")
                else f"**MISMATCH (trig={trigs}, log={fl}, metric={mfl_s})**"
            )
            fl_ms = ",".join(str(x) for x in (r.get("log_full_load_ms") or [])[:5]) or "—"
            aw_ms = ",".join(str(x) for x in (rel.get("apply_wait_ms") or [])[:5]) or "—"
            gst = f"{fmt(r.get('global_max_stall_ms'))} @ {r.get('global_max_stall_at_s')}s"
            ddl_ops = (r.get("ddl") or {}).get("ops", 0)
            wins = r.get("reload_windows_100ms") or []
            if wins:
                w0 = wins[0]
                w_str = f"t={w0['trigger_s']}s: " + ",".join(str(c) for c in w0["counts_100ms"][:25])
            else:
                w_str = "—"
            print(
                f"| {r['round']} | `{r['engine']}` | {trigs} | {fl} | {mfl_s} | {parity} | {fl_ms} | {aw_ms} | {gst} | {ddl_ops} | `{w_str}` |"
            )
        print()

    # 6. Full Per-Round Raw Detail
    print("## 6. Per-Round Detail")
    print()
    print(
        "| Round | Engine | Regime | QPS | p50 / p99 / max (ms) | Global Stall (ms) | Cache Miss / Evict | Peak RSS (MiB) | Full / Diff Loads | Errors |"
    )
    print("|---:|---|---|---:|---|---:|---|---:|---|---:|")
    for r in regimes:
        qts = qtypes_for_regime(r["regime"])
        q0 = r[qts[0]] if len(qts) == 1 else r["combined"]
        lat_s = f"{fmt(q0['p50_ms'])} / {fmt(q0['p99_ms'])} / {fmt(q0['max_ms'])}" if q0["count"] else "—"
        cm = f"{fmt(r.get('cache_misses'), 0)} / {fmt(r.get('cache_evicts'), 0)}"
        fl = f"{r['log_full_loads']} / {r['log_diff_loads']}"
        print(
            f"| {r['round']} | `{r['engine']}` | `{r['regime']}` | {fmt(r['total_qps'], 1)} | "
            f"{lat_s} | {fmt(r.get('global_max_stall_ms'))} | {cm} | "
            f"{fmt(r.get('rss_peak_mb'), 1)} | {fl} | {r['total_errors']} |"
        )


if __name__ == "__main__":
    main()
