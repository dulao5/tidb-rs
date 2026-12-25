#!/usr/bin/env python3
"""Unit tests for two-phase cold/steady stabilization, sanity checks, and summary rendering."""

import io
import json
import os
import sys
import tempfile
import unittest
from contextlib import redirect_stdout

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import e2e_driver  # noqa: E402
import e2e_summarize  # noqa: E402


def _make_verify_rec(engine, cache_mb, probe_bpt):
    return {
        "kind": "verify",
        "engine": engine,
        "round": 1,
        "seeded_dbs_seen": 16,
        "sample_db_tables_seen": 1000,
        "schema_cache_size": cache_mb * 1024 * 1024,
        "target_cpus": "0-3",
        "target_cpus_allowed": "0-3",
        "target_cores": 4,
        "cgroup": "/test",
        "cgroup_memory_max": "max",
        "point_plan": ["Point_Get_1"],
        "range_plan": ["TableReader_12"],
        "startup_ready_ms": 1250.0,
        "startup_full_load_ms": 180.0,
        "startup_rss_mb": 180.0,
        "startup_hwm_mb": 180.0,
        "probe_tables": 100,
        "probe_evicts": 0,
        "measured_bytes_per_table": probe_bpt,
    }


def _make_regime_rec(
    engine,
    regime,
    cache_mb,
    cache_limit_mb,
    hits,
    misses,
    evicts,
    tables=16000,
    cs_start=4.0,
    cs_end=64.0,
    qps=8000.0,
    phase_meta=None,
    cache_retained_end=None,
):
    q = {"count": 1000, "p50_ms": 0.35, "p95_ms": 0.8, "p99_ms": 1.0, "p999_ms": 1.5, "max_ms": 3.0}
    return {
        "kind": "regime",
        "engine": engine,
        "round": 1,
        "regime": regime,
        "base_regime": regime.split(":", 1)[0],
        "phase_meta": phase_meta,
        "tables": tables,
        "dbs": 16,
        "cache_mb": cache_mb,
        "est_working_set_mb": 75.0,
        "readers": 4,
        "restarted_before_regime": True,
        "cold_warmup_tables": 0,
        "duration_s": 10.0,
        "total_queries": 80000,
        "total_qps": qps,
        "total_errors": 0,
        "global_max_stall_ms": 2.0,
        "do1": {"count": 0},
        "cold": q,
        "point": {"count": 0},
        "range": {"count": 0},
        "combined": q,
        "server_qdur": {"count": 80000, "avg_ms": 0.42, "max_bucket_ub_ms": 4.0},
        "rss_start_mb": 300.0,
        "rss_median_mb": 340.0,
        "rss_peak_mb": 355.0,
        "vmhwm_mb": 355.0,
        "cache_hits": hits,
        "cache_misses": misses,
        "cache_evicts": evicts,
        "cache_retained_end": cache_retained_end,
        "cache_size_start_mb": cs_start,
        "cache_size_end_mb": cs_end,
        "cache_limit_mb": cache_limit_mb,
        "proc_cpu": {},
        "proc_cpus_allowed": {},
        "log_full_loads": 0,
        "log_diff_loads": 0,
    }


def _render_summary(records, extra_args=None):
    with tempfile.NamedTemporaryFile("w", suffix=".jsonl", delete=False) as f:
        for r in records:
            f.write(json.dumps(r) + "\n")
        path = f.name
    try:
        buf = io.StringIO()
        old_argv = sys.argv
        sys.argv = ["e2e_summarize.py", *(extra_args or []), path]
        try:
            with redirect_stdout(buf):
                e2e_summarize.main()
        finally:
            sys.argv = old_argv
        return buf.getvalue()
    finally:
        os.unlink(path)


class TestTwoPhaseColdSteady(unittest.TestCase):
    def test_stabilization_rejects_unfilled_low_lookups_and_monotonic_drift(self):
        # Not yet filled (50% full, 0 evicts, hit rate 40%) -> False.
        ws = [
            {"hit_rate_pct": 40.0, "lookups": 20000, "cache_size_mb": 32.0, "cache_limit_mb": 64.0, "total_evicts": 0},
            {"hit_rate_pct": 40.2, "lookups": 20000, "cache_size_mb": 36.0, "cache_limit_mb": 64.0, "total_evicts": 0},
            {"hit_rate_pct": 40.1, "lookups": 20000, "cache_size_mb": 40.0, "cache_limit_mb": 64.0, "total_evicts": 0},
        ]
        self.assertFalse(e2e_driver.evaluate_stabilization_window(ws))

        # Filled, spread < 1.0 pp, but slow monotonic drift (+0.3 pp/window, net 0.6 >= 0.5) -> False.
        slow_drift = [
            {"hit_rate_pct": 50.0, "lookups": 20000, "cache_size_mb": 64.0, "cache_limit_mb": 64.0, "total_evicts": 100},
            {"hit_rate_pct": 50.3, "lookups": 20000, "cache_size_mb": 64.0, "cache_limit_mb": 64.0, "total_evicts": 200},
            {"hit_rate_pct": 50.6, "lookups": 20000, "cache_size_mb": 64.0, "cache_limit_mb": 64.0, "total_evicts": 300},
        ]
        self.assertFalse(e2e_driver.evaluate_stabilization_window(slow_drift))

        # Strictly monotonic even with smaller net change (+0.15 pp/window) -> False.
        tiny_mono = [
            {"hit_rate_pct": 50.00, "lookups": 20000, "cache_size_mb": 64.0, "cache_limit_mb": 64.0, "total_evicts": 100},
            {"hit_rate_pct": 50.15, "lookups": 20000, "cache_size_mb": 64.0, "cache_limit_mb": 64.0, "total_evicts": 200},
            {"hit_rate_pct": 50.30, "lookups": 20000, "cache_size_mb": 64.0, "cache_limit_mb": 64.0, "total_evicts": 300},
        ]
        self.assertFalse(e2e_driver.evaluate_stabilization_window(tiny_mono))

        # Insufficient lookups (< min_lookups=5000) -> False.
        few_lookups = [
            {"hit_rate_pct": 75.4, "lookups": 400, "cache_size_mb": 64.0, "cache_limit_mb": 64.0, "total_evicts": 100},
            {"hit_rate_pct": 75.7, "lookups": 400, "cache_size_mb": 64.0, "cache_limit_mb": 64.0, "total_evicts": 200},
            {"hit_rate_pct": 75.5, "lookups": 400, "cache_size_mb": 64.0, "cache_limit_mb": 64.0, "total_evicts": 300},
        ]
        self.assertFalse(e2e_driver.evaluate_stabilization_window(few_lookups, min_lookups=5000))

        # Filled, enough lookups, spread 0.3 < 1.0, net 0.1 < 0.5, non-monotonic -> True.
        steady = [
            {"hit_rate_pct": 75.4, "lookups": 20000, "cache_size_mb": 64.0, "cache_limit_mb": 64.0, "total_evicts": 100},
            {"hit_rate_pct": 75.7, "lookups": 20000, "cache_size_mb": 64.0, "cache_limit_mb": 64.0, "total_evicts": 200},
            {"hit_rate_pct": 75.5, "lookups": 20000, "cache_size_mb": 64.0, "cache_limit_mb": 64.0, "total_evicts": 300},
        ]
        self.assertTrue(e2e_driver.evaluate_stabilization_window(steady))

    def test_stabilization_full_working_set_fit_converges_at_99_pct(self):
        # Cache holds the entire working set (fill < 95%, evicts = 0), hit rate flat at 100%.
        ws = [
            {"hit_rate_pct": 99.9, "lookups": 20000, "cache_size_mb": 102.0, "cache_limit_mb": 128.0, "total_evicts": 0},
            {"hit_rate_pct": 100.0, "lookups": 20000, "cache_size_mb": 102.1, "cache_limit_mb": 128.0, "total_evicts": 0},
            {"hit_rate_pct": 100.0, "lookups": 20000, "cache_size_mb": 102.1, "cache_limit_mb": 128.0, "total_evicts": 0},
        ]
        self.assertTrue(e2e_driver.evaluate_stabilization_window(ws))

    def test_summarize_asymmetric_label_estimate_headers_and_unstabilized(self):
        # 700k tables: Go 512 MiB @ 5368 B/tbl (~100,000 cached = 14.29%), Rust 676 MiB @ 6949 B/tbl (~102,000 cached = 14.57%).
        records = [
            _make_verify_rec("go", 512, 5368.0),
            _make_verify_rec("rust", 676, 6949.0),
            _make_regime_rec(
                "go",
                "cold_uniform:steady",
                512,
                512.0,
                hits=14300,
                misses=85700,
                evicts=85700,
                tables=700000,
                cs_start=512.0,
                cs_end=512.0,
                cache_retained_end=100000,
                phase_meta={"phase": "steady", "steady_reached": True, "stabilize_wait_s": 30.0},
            ),
            _make_regime_rec(
                "rust",
                "cold_uniform:steady",
                676,
                676.0,
                hits=14600,
                misses=85400,
                evicts=85400,
                tables=700000,
                cs_start=676.0,
                cs_end=676.0,
                cache_retained_end=102000,
                phase_meta={"phase": "steady", "steady_reached": True, "stabilize_wait_s": 30.0},
            ),
            _make_regime_rec(
                "go",
                "cold_zipf:steady",
                512,
                512.0,
                hits=70000,
                misses=30000,
                evicts=30000,
                tables=700000,
                cs_start=512.0,
                cs_end=512.0,
                phase_meta={"phase": "steady", "steady_reached": True, "stabilize_wait_s": 40.0},
            ),
            _make_regime_rec(
                "rust",
                "cold_zipf:steady",
                676,
                676.0,
                hits=68000,
                misses=32000,
                evicts=32000,
                tables=700000,
                cs_start=676.0,
                cs_end=676.0,
                phase_meta={
                    "phase": "steady",
                    "steady_reached": False,
                    "stabilize_wait_s": 180.0,
                    "steady_max_wait_s": 180.0,
                },
            ),
        ]
        out = _render_summary(records)

        self.assertIn("Probe B/Table (est.)", out)
        self.assertIn("Startup Ready (ms)", out)
        self.assertIn("Est. Cached (size/probe)", out)
        self.assertIn("Est. Retained (miss-evict)", out)
        self.assertIn("Est. B/Table (miss-evict)", out)
        self.assertNotIn("INVALID", out)
        self.assertNotIn("SANITY_MISMATCH", out)
        self.assertIn("Asymmetric cache limit notice", out)
        self.assertIn("| `cold_uniform:steady` | `cold` | **rust/go (asym 512/676 MiB)** |", out)
        self.assertIn("UNSTABILIZED (timeout 180s)", out)
        self.assertIn("UNSTABILIZED (not reported as steady-state)", out)
        self.assertIn("sanity OK", out)

    def test_cold_uniform_steady_sanity_check_catches_replay_bias(self):
        # Regression case from the pre-salt 16k dry run: Go 64 MiB @ 5,550 B/tbl -> est. 12,091 / 16,000 = 75.57%,
        # but replayed PRNG sequence produced 86.39% (+10.82 pp > 5 pp) -> must flag SANITY_MISMATCH and suppress ratio.
        records = [
            _make_verify_rec("go", 64, 5550.0),
            _make_verify_rec("rust", 64, 7200.0),
            _make_regime_rec(
                "go",
                "cold_uniform:steady",
                64,
                64.0,
                hits=86390,
                misses=13610,
                evicts=13610,
                tables=16000,
                cs_start=64.0,
                cs_end=64.0,
                phase_meta={"phase": "steady", "steady_reached": True, "stabilize_wait_s": 20.0},
            ),
            _make_regime_rec(
                "rust",
                "cold_uniform:steady",
                64,
                64.0,
                hits=58000,
                misses=42000,
                evicts=42000,
                tables=16000,
                cs_start=64.0,
                cs_end=64.0,
                phase_meta={"phase": "steady", "steady_reached": True, "stabilize_wait_s": 20.0},
            ),
        ]
        out = _render_summary(records)
        self.assertIn("SANITY_MISMATCH", out)
        self.assertIn("| `cold_uniform:steady` | `cold` | **SANITY_MISMATCH** |", out)
        self.assertNotIn("| `cold_uniform:steady` | `cold` | **rust/go** |", out)

    def test_atomic_signal_file_and_empty_read_retry(self):
        import threading
        import time

        with tempfile.TemporaryDirectory() as tmpdir:
            sig = os.path.join(tmpdir, "start_ns.txt")
            # Simulate a non-atomic writer that creates an empty file first, then populates it.
            with open(sig, "w", encoding="utf-8"):
                pass

            def delayed_write():
                time.sleep(0.03)
                e2e_driver.write_file_atomic(sig, "1766600000123456789\n")

            th = threading.Thread(target=delayed_write)
            th.start()
            val = e2e_driver.read_int_signal_file(sig, proc=None, deadline=time.time() + 2.0)
            th.join()
            self.assertEqual(val, 1766600000123456789)

    def test_vmstat_swap_io_catches_swap_in_and_roundtrip_and_respects_threshold(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            vmstat = os.path.join(tmpdir, "vmstat")
            with open(vmstat, "w", encoding="utf-8") as f:
                f.write("nr_free_pages 12345\npswpin 1000\npswpout 2000\n")
            self.assertEqual(e2e_driver.read_vmstat_swap_pages(vmstat), (1000, 2000))

        # Background noise at or below threshold (256 pages = 1 MiB) with non-growing VmSwap -> OK.
        self.assertFalse(e2e_driver.evaluate_swap_activity(256, 0.0, host_threshold_pages=256))
        # Swap-in shrinks VmSwap (-64 MiB), yet pswpin+pswpout > threshold -> INVALID.
        self.assertTrue(e2e_driver.evaluate_swap_activity(16384, -64.0, host_threshold_pages=256))
        # Swap-out then swap-in leaves VmSwap delta 0, yet pswpin+pswpout > threshold -> INVALID.
        self.assertTrue(e2e_driver.evaluate_swap_activity(512, 0.0, host_threshold_pages=256))
        # Any target VmSwap growth > 0 always invalidates even if host counter is <= threshold.
        self.assertTrue(e2e_driver.evaluate_swap_activity(10, 0.5, host_threshold_pages=256))

    def test_swap_activity_invalidates_both_engines_and_prints_policy_and_gc_labels(self):
        go_rec = _make_regime_rec(
            "go",
            "cold_uniform:steady",
            150,
            150.0,
            hits=15000,
            misses=85000,
            evicts=85000,
            tables=200000,
            cs_start=150.0,
            cs_end=150.0,
            phase_meta={"phase": "steady", "steady_reached": True, "stabilize_wait_s": 20.0},
        )
        # Simulate pre-existing swap shrinking during the round via swap-in (negative VmSwap delta,
        # large pswpin delta > threshold).
        go_rec["target_cores"] = 4
        go_rec["target_vmswap_start_mb"] = 128.0
        go_rec["target_vmswap_end_mb"] = 64.0
        go_rec["target_vmswap_delta_mb"] = -64.0
        go_rec["target_majflt_delta"] = 16384
        go_rec["host_pswpin_delta"] = 16384
        go_rec["host_pswpout_delta"] = 0
        go_rec["host_swap_io_pages"] = 16384
        go_rec["page_size_bytes"] = 4096
        go_rec["swap_host_threshold_pages"] = 256
        go_rec["swap_activity_detected"] = True
        go_rec["go_gc_cpu_fraction_end"] = 0.245
        go_rec["go_gc_sum_s"] = 0.02

        rust_rec = _make_regime_rec(
            "rust",
            "cold_uniform:steady",
            150,
            150.0,
            hits=12000,
            misses=88000,
            evicts=88000,
            tables=200000,
            cs_start=150.0,
            cs_end=150.0,
            phase_meta={"phase": "steady", "steady_reached": True, "stabilize_wait_s": 20.0},
        )
        rust_rec["target_cores"] = 4
        rust_rec["target_vmswap_start_mb"] = 0.0
        rust_rec["target_vmswap_end_mb"] = 0.0
        rust_rec["target_vmswap_delta_mb"] = 0.0
        rust_rec["target_majflt_delta"] = 0
        rust_rec["host_pswpin_delta"] = 0
        rust_rec["host_pswpout_delta"] = 12
        rust_rec["host_swap_io_pages"] = 12
        rust_rec["page_size_bytes"] = 4096
        rust_rec["swap_host_threshold_pages"] = 256
        rust_rec["swap_activity_detected"] = False
        rust_rec["poc_schema_full_load_delta"] = 0.0

        records = [
            _make_verify_rec("go", 150, 5242.0),
            _make_verify_rec("rust", 150, 6553.0),
            go_rec,
            rust_rec,
        ]
        out = _render_summary(records)
        # M2: header prints configured threshold + noise/invalidation policy.
        self.assertIn("**Swap guard**: host `/proc/vmstat` `pswpin + pswpout` threshold = `256 pages` (`1.00 MiB`", out)
        self.assertIn("treated as noise from other processes", out)
        self.assertIn("invalidates both engines' rows for that regime", out)
        # M1 + M2: swap-in invalidates Go, marks Rust row as regime-invalidated too, and suppresses ratio.
        self.assertIn("WARNING — INVALID (SWAP_ACTIVITY)", out)
        self.assertIn("host pswpin+pswpout 16384p (64.00 MiB; in=16384, out=0)", out)
        self.assertIn("`rust` (**INVALID (SWAP_ACTIVITY: regime invalidated)**)", out)
        self.assertIn("| `cold_uniform:steady` | `cold` | **INVALID (SWAP_ACTIVITY)** |", out)
        self.assertNotIn("| `cold_uniform:steady` | `cold` | **rust/go** |", out)
        # M3: Go GC CPU% column explicitly labelled cumulative since process start + footnote + STW%.
        self.assertIn("Go GC CPU% (cumulative since process start, not this regime)", out)
        self.assertIn("Go GC STW% (this regime, STW only)", out)
        self.assertIn("24.50%", out)
        self.assertIn("0.200%", out)
        self.assertIn("cumulative average since process start", out)
        # Context preserved in Section 4: VmSwap start->end and majflt.
        self.assertIn("128.0->64.0 MiB / 16384 / 16384p (64.00 MiB)", out)

        # CLI flag override: raising threshold above 16384 clears host-only invalidation (target delta was -64).
        out_high = _render_summary(records, extra_args=["--swap-host-threshold-pages", "20000"])
        self.assertIn("threshold = `20000 pages`", out_high)
        self.assertNotIn("INVALID (SWAP_ACTIVITY)", out_high)

    def test_poc_schema_full_load_nonzero_marks_rust_invalid_and_missing_delta_is_unknown(self):
        go_rec = _make_regime_rec(
            "go",
            "concurrent_ddl",
            150,
            150.0,
            hits=50000,
            misses=100,
            evicts=0,
            tables=200000,
            cs_start=10.0,
            cs_end=12.0,
        )
        rust_rec = _make_regime_rec(
            "rust",
            "concurrent_ddl",
            150,
            150.0,
            hits=50000,
            misses=100,
            evicts=0,
            tables=200000,
            cs_start=10.0,
            cs_end=12.0,
        )
        go_rec["point"] = go_rec["cold"]
        go_rec["range"] = go_rec["cold"]
        rust_rec["point"] = rust_rec["cold"]
        rust_rec["range"] = rust_rec["cold"]
        rust_rec["poc_schema_full_load_delta"] = 1.0
        records = [
            _make_verify_rec("go", 150, 5242.0),
            _make_verify_rec("rust", 150, 6553.0),
            go_rec,
            rust_rec,
        ]
        out = _render_summary(records)
        self.assertIn("WARNING — INVALID (POC_FULL_LOAD)", out)
        self.assertIn("INVALID (POC_FULL_LOAD: r1: +1)", out)
        self.assertIn("| `concurrent_ddl` | `point` | **INVALID (POC_FULL_LOAD)** |", out)

        # S1: missing delta (e.g. scrape hiccup) with non-zero absolute end value (startup load = 1)
        # must report unknown (`?`) and NOT fall back to end_v or invalidate the round.
        rust_unknown = dict(rust_rec)
        rust_unknown["poc_schema_full_load_delta"] = None
        rust_unknown["poc_schema_full_load_end"] = 1.0
        out_unk = _render_summary([
            _make_verify_rec("go", 150, 5242.0),
            _make_verify_rec("rust", 150, 6553.0),
            go_rec,
            rust_unknown,
        ])
        self.assertNotIn("INVALID (POC_FULL_LOAD)", out_unk)
        self.assertIn("poc_full_load unknown (?)", out_unk)
        self.assertIn("| `concurrent_ddl` | `rust` | — | — | — | ? |", out_unk)
        self.assertIn("| `concurrent_ddl` | `point` | **rust/go** |", out_unk)


if __name__ == "__main__":
    unittest.main()
