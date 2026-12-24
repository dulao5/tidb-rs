#!/usr/bin/env python3
"""Unit tests for two-phase cold/steady stabilization and summary rendering."""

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


def _make_regime_rec(
    engine,
    regime,
    cache_mb,
    cache_limit_mb,
    hits,
    misses,
    evicts,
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
        "tables": 16000,
        "dbs": 16,
        "cache_mb": cache_mb,
        "est_working_set_mb": 75.0,
        "readers": 4,
        "restarted_before_regime": True,
        "cold_warmup_tables": 0,
        "duration_s": 6.0,
        "total_queries": 48000,
        "total_qps": qps,
        "total_errors": 0,
        "global_max_stall_ms": 2.0,
        "do1": {"count": 0},
        "cold": q,
        "point": {"count": 0},
        "range": {"count": 0},
        "combined": q,
        "server_qdur": {"count": 48000, "avg_ms": 0.42, "max_bucket_ub_ms": 4.0},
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


class TestTwoPhaseColdSteady(unittest.TestCase):
    def test_stabilization_requires_filled_and_bounded_spread(self):
        # Not yet filled (50% full, 0 evicts, hit rate 40%) -> False.
        ws = [
            {"hit_rate_pct": 40.0, "cache_size_mb": 32.0, "cache_limit_mb": 64.0, "total_evicts": 0},
            {"hit_rate_pct": 40.2, "cache_size_mb": 36.0, "cache_limit_mb": 64.0, "total_evicts": 0},
            {"hit_rate_pct": 40.4, "cache_size_mb": 40.0, "cache_limit_mb": 64.0, "total_evicts": 0},
        ]
        self.assertFalse(e2e_driver.evaluate_stabilization_window(ws))

        # Filled (>= 95%), slow monotonic drift (span 1.6 pp >= 1.0 pp) -> False.
        drift = [
            {"hit_rate_pct": 50.0, "cache_size_mb": 63.0, "cache_limit_mb": 64.0, "total_evicts": 100},
            {"hit_rate_pct": 50.8, "cache_size_mb": 64.0, "cache_limit_mb": 64.0, "total_evicts": 200},
            {"hit_rate_pct": 51.6, "cache_size_mb": 64.0, "cache_limit_mb": 64.0, "total_evicts": 300},
        ]
        self.assertFalse(e2e_driver.evaluate_stabilization_window(drift))

        # Filled and trailing 3 windows within 0.6 pp -> True.
        steady = drift + [
            {"hit_rate_pct": 52.0, "cache_size_mb": 64.0, "cache_limit_mb": 64.0, "total_evicts": 400},
            {"hit_rate_pct": 52.2, "cache_size_mb": 64.0, "cache_limit_mb": 64.0, "total_evicts": 500},
        ]
        self.assertTrue(e2e_driver.evaluate_stabilization_window(steady))

    def test_stabilization_full_working_set_fit_converges_at_99_pct(self):
        # Cache holds the entire working set (fill < 95%, evicts = 0), hit rate converges >= 99%.
        ws = [
            {"hit_rate_pct": 99.1, "cache_size_mb": 102.0, "cache_limit_mb": 128.0, "total_evicts": 0},
            {"hit_rate_pct": 99.6, "cache_size_mb": 102.1, "cache_limit_mb": 128.0, "total_evicts": 0},
            {"hit_rate_pct": 99.9, "cache_size_mb": 102.1, "cache_limit_mb": 128.0, "total_evicts": 0},
        ]
        self.assertTrue(e2e_driver.evaluate_stabilization_window(ws))

    def test_summarize_marks_unstabilized_and_allows_asymmetric_limits(self):
        records = [
            {
                "kind": "verify",
                "engine": "go",
                "round": 1,
                "seeded_dbs_seen": 16,
                "sample_db_tables_seen": 1000,
                "schema_cache_size": 512 * 1024 * 1024,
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
            },
            # Asymmetric cache limits: Go 512 MiB vs Rust 676 MiB (must be valid, not INVALID),
            # with steady-state misses == evicts so retained count & B/Table rely on cache_retained_end.
            _make_regime_rec(
                "go",
                "cold_uniform:steady",
                512,
                512.0,
                30000,
                15000,
                15000,
                cs_start=512.0,
                cs_end=512.0,
                cache_retained_end=100000,
                phase_meta={"phase": "steady", "steady_reached": True, "stabilize_wait_s": 25.0},
            ),
            _make_regime_rec(
                "rust",
                "cold_uniform:steady",
                676,
                676.0,
                31000,
                14000,
                14000,
                cs_start=676.0,
                cs_end=676.0,
                cache_retained_end=102000,
                phase_meta={"phase": "steady", "steady_reached": True, "stabilize_wait_s": 20.0},
            ),
            # Unstabilized steady phase must suppress rust/go steady-state ratio.
            _make_regime_rec(
                "go",
                "cold_zipf:steady",
                512,
                512.0,
                30000,
                15000,
                5000,
                phase_meta={"phase": "steady", "steady_reached": True, "stabilize_wait_s": 30.0},
            ),
            _make_regime_rec(
                "rust",
                "cold_zipf:steady",
                512,
                512.0,
                25000,
                20000,
                10000,
                phase_meta={
                    "phase": "steady",
                    "steady_reached": False,
                    "stabilize_wait_s": 180.0,
                    "steady_max_wait_s": 180.0,
                },
            ),
        ]
        with tempfile.NamedTemporaryFile("w", suffix=".jsonl", delete=False) as f:
            for r in records:
                f.write(json.dumps(r) + "\n")
            path = f.name
        try:
            buf = io.StringIO()
            old_argv = sys.argv
            sys.argv = ["e2e_summarize.py", path]
            try:
                with redirect_stdout(buf):
                    e2e_summarize.main()
            finally:
                sys.argv = old_argv
            out = buf.getvalue()
        finally:
            os.unlink(path)

        self.assertIn("Startup Ready (ms)", out)
        self.assertIn("1,250.0", out)
        self.assertNotIn("INVALID", out)
        self.assertIn("asymmetric (go=512 MiB, rust=676 MiB)", out)
        self.assertIn("UNSTABILIZED (timeout 180s)", out)
        self.assertIn("UNSTABILIZED (not reported as steady-state)", out)
        # cold_uniform:steady stabilized -> has rust/go row and steady retained / B/Table
        self.assertIn("| `cold_uniform:steady` | `cold` | **rust/go** |", out)
        self.assertIn("100,000", out)
        self.assertIn("102,000", out)
        self.assertIn("5,369", out)
        self.assertIn("6,949", out)


if __name__ == "__main__":
    unittest.main()
