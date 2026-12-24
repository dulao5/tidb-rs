#!/usr/bin/env python3
"""Summarize JSONL output from e2e_driver.py into a Go v8.5.8 vs tidb-rs Markdown report."""

import argparse
import json
import statistics
import sys
from collections import defaultdict

DEFAULT_SWAP_HOST_THRESHOLD_PAGES = 256
DEFAULT_PAGE_SIZE_BYTES = 4096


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


def cold_uniform_sanity_status(rg, rows, probe_bpt, max_diff_pp=5.0):
    """Sanity-check `cold_uniform:steady` hit rate against `min(tables, cache_size / probe_bpt) / tables`.
    Uses the real cache byte gauge divided by the clean verify-probe bytes/table (never `miss - evict`).
    Returns (sane: bool, note: str).
    """
    if rg != "cold_uniform:steady" or not rows or not probe_bpt or probe_bpt <= 0:
        return True, ""
    tables = rows[0].get("tables")
    if not tables or tables <= 0:
        return True, ""
    hits_med = med([x.get("cache_hits") for x in rows])
    miss_med = med([x.get("cache_misses") for x in rows])
    cs_end_mb = med([x.get("cache_size_end_mb") for x in rows])
    if (
        hits_med is None
        or miss_med is None
        or (hits_med + miss_med) <= 0
        or cs_end_mb is None
        or cs_end_mb <= 0
    ):
        return True, ""
    actual_pct = 100.0 * hits_med / (hits_med + miss_med)
    est_cached = min(float(tables), (cs_end_mb * 1024.0 * 1024.0) / float(probe_bpt))
    expected_pct = 100.0 * est_cached / float(tables)
    diff_pp = actual_pct - expected_pct
    if abs(diff_pp) > max_diff_pp:
        return (
            False,
            f"SANITY_MISMATCH (actual {actual_pct:.2f}% vs est. {expected_pct:.2f}%, {diff_pp:+.2f} pp)",
        )
    return True, f"sanity OK (est. {expected_pct:.2f}%, {diff_pp:+.2f} pp)"


def _row_host_swap_io_pages(x):
    io_p = x.get("host_swap_io_pages")
    if io_p is not None:
        return int(io_p)
    pin = x.get("host_pswpin_delta")
    pout = x.get("host_pswpout_delta")
    if pin is not None and pout is not None:
        return int(pin) + int(pout)
    return None


def row_swap_status(rows, host_threshold_pages=DEFAULT_SWAP_HOST_THRESHOLD_PAGES):
    """Returns (swap_ok: bool, note: str) flagging SWAP_ACTIVITY if target VmSwap grew (>0)
    or host cumulative `/proc/vmstat` `pswpin + pswpout` exceeded `host_threshold_pages`
    during any round in `rows`.
    """
    bad_rounds = []
    for x in rows:
        t_delta = x.get("target_vmswap_delta_mb")
        h_io_pages = _row_host_swap_io_pages(x)
        page_sz = int(x.get("page_size_bytes") or DEFAULT_PAGE_SIZE_BYTES)
        target_bad = t_delta is not None and t_delta > 0.0
        host_bad = h_io_pages is not None and h_io_pages > host_threshold_pages
        flagged = target_bad or host_bad
        if not flagged and t_delta is None and h_io_pages is None:
            flagged = bool(x.get("swap_activity_detected") or x.get("swap_growth_detected"))
        if flagged:
            parts = []
            if target_bad:
                parts.append(f"target VmSwap +{t_delta:.1f} MiB")
            if host_bad:
                io_mb = (h_io_pages * page_sz) / (1024.0 * 1024.0)
                pin = x.get("host_pswpin_delta")
                pout = x.get("host_pswpout_delta")
                if pin is not None and pout is not None:
                    parts.append(
                        f"host pswpin+pswpout {h_io_pages}p ({io_mb:.2f} MiB; in={int(pin)}, out={int(pout)})"
                    )
                else:
                    parts.append(f"host pswpin+pswpout {h_io_pages}p ({io_mb:.2f} MiB)")
            detail = ", ".join(parts) if parts else "swap activity exceeded threshold"
            bad_rounds.append(f"r{x.get('round', '?')}: {detail}")
    if bad_rounds:
        return False, f"INVALID (SWAP_ACTIVITY: {'; '.join(bad_rounds)})"
    return True, ""


def row_poc_full_load_status(rows):
    """Returns (state: str, note: str) checking Rust `tidbrs_poc_schema_full_load_total` deltas.
    `state` is `"ok"`, `"unknown"` (at least one round missed a scrape; never falls back to
    absolute end value and never invalidates), or `"invalid"` (a round observed delta > 0).
    """
    bad = []
    has_unknown = False
    for x in rows:
        if x.get("engine") != "rust":
            continue
        delta = x.get("poc_schema_full_load_delta")
        if delta is None:
            has_unknown = True
        elif delta > 0:
            bad.append(f"r{x.get('round', '?')}: +{int(round(delta))}")
    if bad:
        return "invalid", f"INVALID (POC_FULL_LOAD: {', '.join(bad)})"
    if has_unknown:
        return "unknown", "poc_full_load unknown (?)"
    return "ok", ""


def main():
    ap = argparse.ArgumentParser(description="Summarize InfoSchema 700k E2E JSONL results.")
    ap.add_argument("results_jsonl", help="Path to JSONL output from e2e_driver.py")
    ap.add_argument(
        "--swap-host-threshold-pages",
        type=int,
        default=None,
        help=(
            "Max allowed host /proc/vmstat (pswpin + pswpout) page delta treated as noise "
            f"(defaults to JSONL setting or {DEFAULT_SWAP_HOST_THRESHOLD_PAGES} pages)."
        ),
    )
    cli_args = ap.parse_args()

    verifies, regimes = load_records(cli_args.results_jsonl)

    page_size_bytes = next(
        (int(r["page_size_bytes"]) for r in regimes if r.get("page_size_bytes")),
        DEFAULT_PAGE_SIZE_BYTES,
    )
    if cli_args.swap_host_threshold_pages is not None:
        swap_host_threshold_pages = cli_args.swap_host_threshold_pages
    else:
        swap_host_threshold_pages = next(
            (
                int(r["swap_host_threshold_pages"])
                for r in regimes
                if r.get("swap_host_threshold_pages") is not None
            ),
            DEFAULT_SWAP_HOST_THRESHOLD_PAGES,
        )
    swap_host_threshold_mb = (swap_host_threshold_pages * page_size_bytes) / (1024.0 * 1024.0)

    # 1. Startup, CPU Pinning & Cgroup Verification
    v_by_eng = defaultdict(list)
    for v in verifies:
        v_by_eng[v["engine"]].append(v)

    probe_bpt_by_eng = {}
    for eng in ("go", "rust"):
        rows = v_by_eng.get(eng, [])
        probe_bpt_by_eng[eng] = med([x.get("measured_bytes_per_table") for x in rows])

    print("## 1. Startup, CPU Isolation & Cgroup Verification")
    print()
    print(
        "| Engine | Rounds | Target CPUs (Verified / Cfg) | Cgroup `memory.max` | Seeded DBs | Sample DB Tables | `tidb_schema_cache_size` | Probe B/Table (est.) | Startup Ready (ms) | Startup Full Load (ms) | Startup RSS (MiB) | Startup VmHWM (MiB) | Point / Range Plan |"
    )
    print("|---|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---|")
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
            f"{fmt(probe_bpt_by_eng.get(eng), 0)} | "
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

    def regime_asymmetric_pair(rg):
        cfgs = {}
        for eng in ("go", "rust"):
            rows = grouped.get((rg, eng), [])
            if rows and rows[0].get("cache_mb") is not None:
                cfgs[eng] = rows[0].get("cache_mb")
        if "go" in cfgs and "rust" in cfgs and cfgs["go"] != cfgs["rust"]:
            return cfgs["go"], cfgs["rust"]
        return None

    invalid_regimes = [
        (rg, reason)
        for rg in regime_order
        for ok, reason in [regime_cache_limit_status(rg)]
        if not ok
    ]
    swap_status_by_key = {}
    for rg in regime_order:
        for eng in ("go", "rust"):
            rows = grouped.get((rg, eng), [])
            if rows:
                swap_status_by_key[(rg, eng)] = row_swap_status(rows, swap_host_threshold_pages)

    swap_invalid_regimes = [
        (rg, eng, note)
        for rg in regime_order
        for eng in ("go", "rust")
        if (rg, eng) in swap_status_by_key
        for ok, note in [swap_status_by_key[(rg, eng)]]
        if not ok
    ]
    swap_invalid_regime_set = {rg for rg, _, _ in swap_invalid_regimes}
    poc_load_invalid_regimes = [
        (rg, note)
        for rg in regime_order
        for rows in [grouped.get((rg, "rust"), [])]
        if rows
        for state, note in [row_poc_full_load_status(rows)]
        if state == "invalid"
    ]
    asym_regimes = [
        (rg, pair)
        for rg in regime_order
        for pair in [regime_asymmetric_pair(rg)]
        if pair is not None
    ]

    # 2. Main Side-by-Side Latency, Throughput & Global Stall Table (Median + min..max Spread)
    print("## 2. SQL Throughput, Client Latency, Global Stall & Server Latency (Median & Spread Across Rounds)")
    print()
    print(
        f"> **Swap guard**: host `/proc/vmstat` `pswpin + pswpout` threshold = "
        f"`{swap_host_threshold_pages} pages` (`{swap_host_threshold_mb:.2f} MiB` at `{page_size_bytes} B/page`, "
        "configurable via `--swap-host-threshold-pages`). Target `VmSwap` growth `> 0` always invalidates; "
        "host swap I/O at or below the threshold is treated as noise from other processes, and activity "
        "above it invalidates both engines' rows for that regime."
    )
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
    if swap_invalid_regimes:
        print(
            "> **WARNING — INVALID (SWAP_ACTIVITY)**: Swap activity exceeded threshold during one or more regimes ("
            + ", ".join(f"`{rg}`/{eng}: {note}" for rg, eng, note in swap_invalid_regimes[:3])
            + (f", ... +{len(swap_invalid_regimes) - 3} more" if len(swap_invalid_regimes) > 3 else "")
            + "). Both engines' rows and comparisons for affected regimes are marked **INVALID (SWAP_ACTIVITY)** below."
        )
        print()
    if poc_load_invalid_regimes:
        print(
            "> **WARNING — INVALID (POC_FULL_LOAD)**: Legacy PoC full-catalog schema loads (`tidbrs_poc_schema_full_load_total`) "
            "were non-zero during one or more Rust regimes ("
            + ", ".join(f"`{rg}`: {note}" for rg, note in poc_load_invalid_regimes[:3])
            + (f", ... +{len(poc_load_invalid_regimes) - 3} more" if len(poc_load_invalid_regimes) > 3 else "")
            + "). Affected rows are marked **INVALID (POC_FULL_LOAD)** below."
        )
        print()
    if asym_regimes:
        pair0 = asym_regimes[0][1]
        print(
            f"> **Asymmetric cache limit notice**: Configured `tidb_schema_cache_size` intentionally differs "
            f"between engines (`go={pair0[0]} MiB` vs `rust={pair0[1]} MiB`). Affected ratio rows are labeled "
            f"`rust/go (asym {pair0[0]}/{pair0[1]} MiB)` below."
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
                sw_ok, sw_note = swap_status_by_key.get((rg, eng), (True, ""))
                rg_sw_ok = rg not in swap_invalid_regime_set
                poc_state, poc_note = row_poc_full_load_status(rows)
                poc_ok = poc_state != "invalid"
                sane_ok, sane_note = (
                    cold_uniform_sanity_status(rg, rows, probe_bpt_by_eng.get(eng))
                    if st_ok
                    else (True, "")
                )
                stats_eng[eng]["steady_ok"] = st_ok
                stats_eng[eng]["swap_ok"] = sw_ok and rg_sw_ok
                stats_eng[eng]["poc_ok"] = poc_ok
                stats_eng[eng]["sane_ok"] = sane_ok
                stats_eng[eng]["sane_note"] = sane_note
                if not rg_valid:
                    eng_label = f"`{eng}` (**INVALID**)"
                elif not sw_ok:
                    eng_label = f"`{eng}` (**{sw_note}**)"
                elif not rg_sw_ok:
                    eng_label = f"`{eng}` (**INVALID (SWAP_ACTIVITY: regime invalidated)**)"
                elif not poc_ok:
                    eng_label = f"`{eng}` (**{poc_note}**)"
                elif not st_ok:
                    eng_label = f"`{eng}` (**{st_note}**)"
                elif not sane_ok:
                    eng_label = f"`{eng}` (**{sane_note}**)"
                else:
                    eng_label = f"`{eng}`"
                print(
                    f"| `{rg}` | `{qt}` | {eng_label} | {fmt_med_spread(qps_v, 1)} | "
                    f"{fmt_med_spread(p50_v)} | {fmt_med_spread(p99_v)} | {fmt_med_spread(p999_v)} | "
                    f"{fmt_med_spread(max_v)} | {fmt_med_spread(gst_v)} | {s_srv} | "
                    f"{fmt_med_spread(rss_v, 1)} | {fmt_med_spread(hwm_v, 1)} | {errs} |"
                )
            if "go" in stats_eng and "rust" in stats_eng:
                asym_pair = regime_asymmetric_pair(rg)
                ratio_label = (
                    f"**rust/go (asym {asym_pair[0]}/{asym_pair[1]} MiB)**"
                    if asym_pair is not None
                    else "**rust/go**"
                )
                if not rg_valid:
                    print(
                        f"| `{rg}` | `{qt}` | **INVALID** | **INVALID** ({rg_invalid_reason}) | "
                        "INVALID | INVALID | INVALID | INVALID | INVALID | INVALID | INVALID | INVALID | — |"
                    )
                elif not (stats_eng["go"]["swap_ok"] and stats_eng["rust"]["swap_ok"]):
                    print(
                        f"| `{rg}` | `{qt}` | **INVALID (SWAP_ACTIVITY)** | **INVALID (SWAP_ACTIVITY)** | "
                        "— | — | — | — | — | — | — | — | — |"
                    )
                elif not (stats_eng["go"]["poc_ok"] and stats_eng["rust"]["poc_ok"]):
                    print(
                        f"| `{rg}` | `{qt}` | **INVALID (POC_FULL_LOAD)** | **INVALID (POC_FULL_LOAD)** | "
                        "— | — | — | — | — | — | — | — | — |"
                    )
                elif not (stats_eng["go"]["steady_ok"] and stats_eng["rust"]["steady_ok"]):
                    print(
                        f"| `{rg}` | `{qt}` | **UNSTABILIZED** | **UNSTABILIZED (not reported as steady-state)** | "
                        "— | — | — | — | — | — | — | — | — |"
                    )
                elif not (stats_eng["go"]["sane_ok"] and stats_eng["rust"]["sane_ok"]):
                    print(
                        f"| `{rg}` | `{qt}` | **SANITY_MISMATCH** | **SANITY_MISMATCH (hit rate deviates >5 pp from cache/probe estimate)** | "
                        "— | — | — | — | — | — | — | — | — |"
                    )
                else:
                    g, ru = stats_eng["go"], stats_eng["rust"]
                    print(
                        f"| `{rg}` | `{qt}` | {ratio_label} | **{ratio_str(ru['qps'], g['qps'])}** | "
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
        "| Regime | Engine | Hit Rate (%) | Cache Hits (med) | Cache Misses (med) | Cache Evicts (med) | Est. Cached (size/probe) | Est. Retained (miss-evict) | Est. B/Table (miss-evict) | Start Cache (MiB) | End Cache (MiB) | Cache Limit (MiB) | Start RSS (MiB) | Status |"
    )
    print("|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|")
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
            probe_bpt = probe_bpt_by_eng.get(eng)
            cs_end_med = med([x.get("cache_size_end_mb") for x in rows])
            tables_n = rows[0].get("tables")
            est_cached_probe = None
            if probe_bpt and probe_bpt > 0 and cs_end_med is not None and cs_end_med > 0:
                est_cached_probe = (cs_end_med * 1024.0 * 1024.0) / float(probe_bpt)
                if tables_n and tables_n > 0:
                    est_cached_probe = min(float(tables_n), est_cached_probe)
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
            sw_ok, sw_note = swap_status_by_key.get((rg, eng), (True, ""))
            rg_sw_ok = rg not in swap_invalid_regime_set
            poc_state, poc_note = row_poc_full_load_status(rows)
            sane_ok, sane_note = (
                cold_uniform_sanity_status(rg, rows, probe_bpt) if st_ok else (True, "")
            )
            parts = []
            if not rg_valid:
                parts.append(f"**INVALID** ({rg_invalid_reason})")
            else:
                if rg_invalid_reason != "OK":
                    parts.append(rg_invalid_reason)
                if not sw_ok:
                    parts.append(f"**{sw_note}**")
                elif not rg_sw_ok:
                    parts.append("**INVALID (SWAP_ACTIVITY: regime invalidated)**")
                if poc_state == "invalid":
                    parts.append(f"**{poc_note}**")
                elif poc_state == "unknown":
                    parts.append(poc_note)
                if not st_ok:
                    parts.append(f"**{st_note}**")
                elif st_note:
                    parts.append(st_note)
                if not sane_ok:
                    parts.append(f"**{sane_note}**")
                elif sane_note:
                    parts.append(sane_note)
            status_s = "; ".join(parts) if parts else "OK"
            print(
                f"| `{rg}` | `{eng}` | {hit_rate_s} | "
                f"{fmt_med_spread([x.get('cache_hits') for x in rows], 0)} | "
                f"{fmt_med_spread([x.get('cache_misses') for x in rows], 0)} | "
                f"{fmt_med_spread([x.get('cache_evicts') for x in rows], 0)} | "
                f"{fmt(est_cached_probe, 0)} | "
                f"{fmt_med_spread(ret_vals, 0)} | "
                f"{fmt(med(bpt_vals), 0)} | "
                f"{fmt(med([x.get('cache_size_start_mb') for x in rows]), 2)} | "
                f"{fmt(cs_end_med, 2)} | "
                f"{lim_s} | "
                f"{fmt(med([x.get('rss_start_mb') for x in rows]), 1)} | {status_s} |"
            )
    print()

    # 4. Per-Process CPU Accounting & Verified Affinity
    print("## 4. Per-Process CPU Accounting & Verified Allowed CPUs (Median CPU s & % of Pinned Cores)")
    print()
    print(
        "| Regime | Engine | Target `tidb-server` | Go GC CPU% (cumulative since process start, not this regime) | Go GC STW% (this regime, STW only) | PoC Full Loads | Swap (Target VmSwap start->end MiB / majflt / Host pswpin+pswpout) | `load-client` (Go) | `tikv-server` | `pd-server` | `ddl-helper` | `reload-daemon` |"
    )
    print("|---|---|---|---|---|---:|---|---|---|---|---|---|")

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
            gc_frac = med([x.get("go_gc_cpu_fraction_end") for x in rows])
            gc_s = f"{gc_frac * 100.0:.2f}%" if gc_frac is not None else "—"
            stw_pcts = []
            for x in rows:
                gs = x.get("go_gc_sum_s")
                dur = x.get("duration_s")
                cores = x.get("target_cores")
                if gs is not None and dur and dur > 0 and cores and cores > 0:
                    stw_pcts.append(100.0 * gs / (dur * cores))
            stw_med = med(stw_pcts)
            stw_s = f"{stw_med:.3f}%" if stw_med is not None else "—"
            if eng != "rust":
                poc_s = "—"
            else:
                poc_vals = [x.get("poc_schema_full_load_delta") for x in rows]
                known = [v for v in poc_vals if v is not None]
                has_unknown = any(v is None for v in poc_vals)
                if has_unknown:
                    pos_sum = int(round(sum(v for v in known if v > 0)))
                    poc_s = f"+{pos_sum}, ?" if pos_sum > 0 else "?"
                else:
                    poc_s = f"{int(round(sum(known)))}"
            t_sw0 = med([x.get("target_vmswap_start_mb") for x in rows])
            t_sw1 = med([x.get("target_vmswap_end_mb") for x in rows])
            t_maj = med([x.get("target_majflt_delta") for x in rows])
            h_io = med([_row_host_swap_io_pages(x) for x in rows])
            if t_sw0 is not None or t_sw1 is not None or t_maj is not None or h_io is not None:
                vm_s = (
                    f"{t_sw0:.1f}->{t_sw1:.1f} MiB"
                    if (t_sw0 is not None and t_sw1 is not None)
                    else "—"
                )
                maj_s = f"{int(round(t_maj))}" if t_maj is not None else "—"
                if h_io is not None:
                    h_io_mb = (h_io * page_size_bytes) / (1024.0 * 1024.0)
                    io_s = f"{int(round(h_io))}p ({h_io_mb:.2f} MiB)"
                else:
                    io_s = "—"
                sw_s = f"{vm_s} / {maj_s} / {io_s}"
            else:
                sw_s = "—"
            print(
                f"| `{rg}` | `{eng}` | {fmt_cpu(rows, 'target')} | {gc_s} | {stw_s} | {poc_s} | {sw_s} | "
                f"{fmt_cpu(rows, 'load_client')} | {fmt_cpu(rows, 'tikv')} | {fmt_cpu(rows, 'pd')} | "
                f"{fmt_cpu(rows, 'ddl_helper')} | {fmt_cpu(rows, 'reload_daemon')} |"
            )
    print()
    print(
        "> **Notes**: **Go GC CPU%** comes from `go_memstats_gc_cpu_fraction`, which is a cumulative average "
        "since process start (mixing startup / cold-load GC) rather than a per-regime rate. "
        "**Go GC STW%** is computed per regime as `Δgo_gc_duration_seconds_sum / (duration_s × target_cores)` "
        "and measures stop-the-world GC pause time only (excluding concurrent mark CPU). "
        "**PoC Full Loads** is the per-regime delta of `tidbrs_poc_schema_full_load_total` for Rust "
        "(`?` = unknown when one or both scrapes missed the metric; unknown is never treated as invalid)."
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
