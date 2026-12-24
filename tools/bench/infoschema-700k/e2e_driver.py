#!/usr/bin/env python3
"""Real tidb-server SQL E2E benchmark driver for #560 (700k tables + concurrent full reload & DDL).

Subcommands:
  setup-data   Create template tables (`e2e_tpl`), populated SQL query tables (`e2e_work`),
               and scratch DDL database (`e2e_ddl`) via the Go DDL helper TiDB node.
  verify       Sanity-check target tidb-server: schema cache size, seeded DB/table visibility,
               EXPLAIN plans, exact point-select / range-scan row counts, and startup full-load time.
  run          Run an untimed warmup, then execute steady_point, steady_range, concurrent_ddl,
               and concurrent_reload_ddl regimes using isolated OS processes per reader (zero Python
               GIL contention), recording exact per-query latencies (p50/p95/p99/p99.9/max stall),
               /proc/<pid>/status RSS/VmHWM, server-log full-load & diff-load counts/durations,
               and /metrics deltas to JSONL.
"""

import argparse
import array
import gc
import json
import math
import multiprocessing as mp
import os
import random
import re
import statistics
import subprocess
import sys
import tempfile
import threading
import time
import urllib.request

import pymysql

RE_FULL_LOAD = re.compile(r"full load InfoSchema success")
RE_DIFF_LOAD = re.compile(r"diff load InfoSchema success")
RE_ELAPSED = re.compile(r'elapsed time["=:\s]+([0-9.]+)(ns|us|µs|ms|s)')
RE_METRIC_LINE = re.compile(r'^([a-zA-Z0-9_:]+)(?:\{([^}]*)\})?\s+([+-]?[0-9.eE+-]+)')


def connect(host, port, user="root", db=None, timeout=60):
    return pymysql.connect(
        host=host,
        port=port,
        user=user,
        password="",
        database=db,
        autocommit=True,
        connect_timeout=timeout,
        read_timeout=timeout,
        write_timeout=timeout,
    )


def parse_proc_status_mb(pid):
    if not pid:
        return None, None
    rss_mb = None
    hwm_mb = None
    try:
        with open(f"/proc/{pid}/status", "r", encoding="utf-8") as f:
            for line in f:
                if line.startswith("VmRSS:"):
                    rss_mb = int(line.split()[1]) / 1024.0
                elif line.startswith("VmHWM:"):
                    hwm_mb = int(line.split()[1]) / 1024.0
    except OSError:
        return None, None
    return rss_mb, hwm_mb


def scrape_metrics(status_port):
    if not status_port:
        return {}
    url = f"http://127.0.0.1:{status_port}/metrics"
    try:
        with urllib.request.urlopen(url, timeout=5) as resp:
            text = resp.read().decode("utf-8", errors="replace")
    except Exception:
        return {}
    out = {}
    for line in text.splitlines():
        if not line or line.startswith("#"):
            continue
        m = RE_METRIC_LINE.match(line)
        if not m:
            continue
        name, labels, val_s = m.group(1), m.group(2) or "", m.group(3)
        try:
            val = float(val_s)
        except ValueError:
            continue
        if name == "tidb_domain_load_schema_duration_seconds_count":
            if 'type="load-all"' in labels:
                out["load_all_count"] = val
            elif 'type="load-diff"' in labels:
                out["load_diff_count"] = val
        elif name == "tidb_domain_load_schema_duration_seconds_sum":
            if 'type="load-all"' in labels:
                out["load_all_sum"] = val
            elif 'type="load-diff"' in labels:
                out["load_diff_sum"] = val
        elif name == "go_gc_duration_seconds_count":
            out["go_gc_count"] = val
        elif name == "go_gc_duration_seconds_sum":
            out["go_gc_sum"] = val
    return out


def parse_duration_ms(val_str, unit):
    v = float(val_str)
    if unit == "ns":
        return v / 1e6
    if unit in ("us", "µs"):
        return v / 1e3
    if unit == "ms":
        return v
    if unit == "s":
        return v * 1e3
    return v


def scan_server_log(log_path, start_offset):
    if not log_path or not os.path.exists(log_path):
        return {"full_loads": 0, "diff_loads": 0, "full_load_ms": [], "end_offset": start_offset}
    full_loads = 0
    diff_loads = 0
    full_load_ms = []
    with open(log_path, "rb") as f:
        f.seek(start_offset)
        raw = f.read()
        end_offset = f.tell()
    for line in raw.decode("utf-8", errors="replace").splitlines():
        if RE_FULL_LOAD.search(line):
            full_loads += 1
            m = RE_ELAPSED.search(line)
            if m:
                full_load_ms.append(round(parse_duration_ms(m.group(1), m.group(2)), 2))
        elif RE_DIFF_LOAD.search(line):
            diff_loads += 1
    return {
        "full_loads": full_loads,
        "diff_loads": diff_loads,
        "full_load_ms": full_load_ms,
        "end_offset": end_offset,
    }


def pct(sorted_vals, q):
    if not sorted_vals:
        return None
    n = len(sorted_vals)
    idx = min(n - 1, max(0, int(math.ceil(q * n)) - 1))
    return round(sorted_vals[idx], 4)


def summarize_latencies(lat_ms):
    if not lat_ms:
        return {"count": 0, "p50_ms": None, "p95_ms": None, "p99_ms": None, "p999_ms": None, "max_ms": None}
    s = sorted(lat_ms)
    return {
        "count": len(s),
        "p50_ms": pct(s, 0.50),
        "p95_ms": pct(s, 0.95),
        "p99_ms": pct(s, 0.99),
        "p999_ms": pct(s, 0.999),
        "max_ms": round(s[-1], 4),
    }


def cmd_setup_data(args):
    conn = connect(args.host, args.port)
    cur = conn.cursor()

    cache_bytes = args.cache_mb * 1024 * 1024
    cur.execute(f"SET GLOBAL tidb_schema_cache_size = {cache_bytes}")

    cur.execute("CREATE DATABASE IF NOT EXISTS e2e_tpl")
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS e2e_tpl.tpl_regular (
            id BIGINT NOT NULL PRIMARY KEY,
            c1 BIGINT NOT NULL,
            c2 BIGINT NOT NULL,
            c3 BIGINT NOT NULL,
            c4 BIGINT NOT NULL,
            c5 VARCHAR(64) NOT NULL,
            c6 VARCHAR(64) NOT NULL,
            c7 VARCHAR(64) NOT NULL,
            c8 VARCHAR(64) NOT NULL,
            c9 VARCHAR(64) NOT NULL,
            KEY idx_c1 (c1),
            KEY idx_c2 (c2)
        )
        """
    )
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS e2e_tpl.tpl_part (
            id BIGINT NOT NULL PRIMARY KEY,
            c1 BIGINT NOT NULL,
            c2 BIGINT NOT NULL,
            c3 BIGINT NOT NULL,
            c4 BIGINT NOT NULL,
            c5 VARCHAR(64) NOT NULL,
            c6 VARCHAR(64) NOT NULL,
            c7 VARCHAR(64) NOT NULL,
            c8 VARCHAR(64) NOT NULL,
            c9 VARCHAR(64) NOT NULL,
            KEY idx_c1 (c1),
            KEY idx_c2 (c2)
        ) PARTITION BY HASH(id) PARTITIONS 4
        """
    )

    cur.execute("CREATE DATABASE IF NOT EXISTS e2e_work")
    cur.execute("USE e2e_work")
    for t_idx in range(args.hot_tables):
        tname = f"t_{t_idx}"
        cur.execute(
            f"""
            CREATE TABLE IF NOT EXISTS `{tname}` (
                id BIGINT NOT NULL PRIMARY KEY,
                k BIGINT NOT NULL,
                c VARCHAR(64) NOT NULL,
                pad VARCHAR(64) NOT NULL,
                KEY idx_k (k)
            )
            """
        )
        cur.execute(f"SELECT COUNT(*) FROM `{tname}`")
        existing = cur.fetchone()[0]
        if existing < args.rows_per_table:
            cur.execute(f"TRUNCATE TABLE `{tname}`")
            batch = 500
            for start in range(1, args.rows_per_table + 1, batch):
                end = min(start + batch, args.rows_per_table + 1)
                vals = ",".join(
                    f"({r},{(r * 2654435761) % args.rows_per_table + 1},'c-{t_idx:03d}-{r:08d}','pad-{r:012d}')"
                    for r in range(start, end)
                )
                cur.execute(f"INSERT INTO `{tname}` VALUES " + vals)
            cur.execute(f"ANALYZE TABLE `{tname}`")

    cur.execute("CREATE DATABASE IF NOT EXISTS e2e_ddl")
    cur.close()
    conn.close()
    print(
        json.dumps(
            {
                "cmd": "setup-data",
                "hot_tables": args.hot_tables,
                "rows_per_table": args.rows_per_table,
                "cache_mb": args.cache_mb,
            }
        ),
        flush=True,
    )


def cmd_verify(args):
    conn = connect(args.host, args.port)
    cur = conn.cursor()

    cur.execute("SELECT @@global.tidb_schema_cache_size")
    cache_size = int(cur.fetchone()[0])

    cur.execute("SHOW DATABASES LIKE 'e2e_db_%'")
    seeded_dbs = len(cur.fetchall())
    if seeded_dbs < args.dbs:
        raise RuntimeError(f"expected >= {args.dbs} seeded DBs, got {seeded_dbs}")

    cur.execute(
        "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = 'e2e_db_000'"
    )
    sample_db_tables = int(cur.fetchone()[0])
    expected_per_db = args.tables // args.dbs
    if sample_db_tables < expected_per_db:
        raise RuntimeError(
            f"expected >= {expected_per_db} tables in e2e_db_000, got {sample_db_tables}"
        )

    point_sql = "SELECT id, k, c, pad FROM e2e_work.t_0 WHERE id = 1"
    range_sql = (
        f"SELECT id, k, c, pad FROM e2e_work.t_0 WHERE id BETWEEN 1 AND {args.range_width} ORDER BY id"
    )
    cur.execute("EXPLAIN " + point_sql)
    point_plan = [r[0] for r in cur.fetchall()]
    cur.execute(point_sql)
    point_rows = cur.fetchall()
    if len(point_rows) != 1 or point_rows[0][0] != 1:
        raise RuntimeError(f"point select mismatch: {point_rows}")

    cur.execute("EXPLAIN " + range_sql)
    range_plan = [r[0] for r in cur.fetchall()]
    cur.execute(range_sql)
    range_rows = cur.fetchall()
    if len(range_rows) != args.range_width or range_rows[0][0] != 1:
        raise RuntimeError(f"range scan mismatch: got {len(range_rows)} rows")

    cur.execute("SELECT COUNT(*) FROM e2e_db_000.Tbl_000000")
    if cur.fetchone()[0] != 0:
        raise RuntimeError("expected 0 rows in empty seeded table e2e_db_000.Tbl_000000")

    rss_mb, hwm_mb = parse_proc_status_mb(args.pid)
    log_info = scan_server_log(args.log_file, 0)
    startup_full_load_ms = log_info["full_load_ms"][0] if log_info["full_load_ms"] else None
    cur.close()
    conn.close()
    rec = {
        "kind": "verify",
        "engine": args.engine,
        "round": args.round,
        "tables": args.tables,
        "dbs": args.dbs,
        "seeded_dbs_seen": seeded_dbs,
        "sample_db_tables_seen": sample_db_tables,
        "schema_cache_size": cache_size,
        "point_plan": point_plan,
        "range_plan": range_plan,
        "startup_full_load_ms": startup_full_load_ms,
        "startup_rss_mb": round(rss_mb, 2) if rss_mb is not None else None,
        "startup_hwm_mb": round(hwm_mb, 2) if hwm_mb is not None else None,
    }
    print(json.dumps(rec), flush=True)
    if args.out:
        with open(args.out, "a", encoding="utf-8") as f:
            f.write(json.dumps(rec) + "\n")


def _reader_process(
    wid,
    regime,
    host,
    port,
    hot_tables,
    rows_per_table,
    range_width,
    ready_barrier,
    stop_evt,
    point_path,
    range_path,
    meta_path,
):
    """Isolated reader OS process so Python GIL/GC never skews client-side p99/max-stall."""
    rng = random.Random(100000 + wid * 997 + (sum(ord(c) for c in regime) % 10000))
    conn = connect(host, port, db="e2e_work")
    cur = conn.cursor()
    for t_idx in range(hot_tables):
        cur.execute(f"SELECT id, k, c, pad FROM e2e_work.t_{t_idx} WHERE id = 1")
        cur.fetchall()

    p_arr = array.array("d")
    r_arr = array.array("d")
    err_cnt = 0
    first_err = None
    max_range_lo = max(1, rows_per_table - range_width)

    gc.collect()
    gc.disable()
    ready_barrier.wait()

    try:
        while not stop_evt.is_set():
            t_idx = rng.randrange(hot_tables)
            if regime == "steady_point":
                is_point = True
            elif regime == "steady_range":
                is_point = False
            else:
                is_point = (rng.randrange(2) == 0)

            t0 = time.perf_counter_ns()
            try:
                if is_point:
                    rid = rng.randint(1, rows_per_table)
                    cur.execute(f"SELECT id, k, c, pad FROM e2e_work.t_{t_idx} WHERE id = {rid}")
                    rows = cur.fetchall()
                    if len(rows) != 1:
                        raise RuntimeError(f"point returned {len(rows)} rows")
                    p_arr.append((time.perf_counter_ns() - t0) / 1e6)
                else:
                    lo = rng.randint(1, max_range_lo)
                    hi = lo + range_width - 1
                    cur.execute(
                        f"SELECT id, k, c, pad FROM e2e_work.t_{t_idx} "
                        f"WHERE id BETWEEN {lo} AND {hi} ORDER BY id"
                    )
                    rows = cur.fetchall()
                    if len(rows) != range_width:
                        raise RuntimeError(f"range returned {len(rows)} rows")
                    r_arr.append((time.perf_counter_ns() - t0) / 1e6)
            except Exception as e:
                err_cnt += 1
                if first_err is None:
                    first_err = str(e)
                try:
                    conn.ping(reconnect=True)
                    cur = conn.cursor()
                except Exception:
                    pass
    finally:
        gc.enable()
        try:
            cur.close()
            conn.close()
        except Exception:
            pass

    with open(point_path, "wb") as f:
        p_arr.tofile(f)
    with open(range_path, "wb") as f:
        r_arr.tofile(f)
    with open(meta_path, "w", encoding="utf-8") as f:
        json.dump({"errors": err_cnt, "first_err": first_err}, f)


def run_warmup(args):
    if args.warmup_s <= 0:
        return
    ctx = mp.get_context("fork")
    stop_evt = ctx.Event()
    ready_barrier = ctx.Barrier(args.readers + 1)
    with tempfile.TemporaryDirectory(prefix="e2e-warm-") as tmpdir:
        procs = []
        for wid in range(args.readers):
            p = ctx.Process(
                target=_reader_process,
                args=(
                    wid,
                    "warmup",
                    args.host,
                    args.port,
                    args.hot_tables,
                    args.rows_per_table,
                    args.range_width,
                    ready_barrier,
                    stop_evt,
                    os.path.join(tmpdir, f"p_{wid}.bin"),
                    os.path.join(tmpdir, f"r_{wid}.bin"),
                    os.path.join(tmpdir, f"m_{wid}.json"),
                ),
            )
            p.start()
            procs.append(p)
        ready_barrier.wait()
        time.sleep(args.warmup_s)
        stop_evt.set()
        for p in procs:
            p.join(timeout=30)


def run_regime(args, regime):
    ctx = mp.get_context("fork")
    stop_evt = ctx.Event()
    bg_stop = threading.Event()
    ready_barrier = ctx.Barrier(args.readers + 1)

    ddl_stats = {"ops": 0, "errors": 0, "last_err": None}

    def ddl_worker():
        conn = connect(args.host, args.ddl_port, db="e2e_ddl")
        cur = conn.cursor()
        seq = 0
        interval_s = args.ddl_interval_ms / 1000.0
        tag = f"r{args.round}_{int(time.time())}"
        while not bg_stop.is_set():
            seq += 1
            tname = f"ddl_{tag}_{seq}"
            try:
                cur.execute(
                    f"CREATE TABLE `{tname}` (id BIGINT PRIMARY KEY, v INT, pad VARCHAR(32))"
                )
                ddl_stats["ops"] += 1
                if bg_stop.wait(interval_s):
                    break
                cur.execute(f"ALTER TABLE `{tname}` ADD COLUMN extra BIGINT DEFAULT 0")
                ddl_stats["ops"] += 1
                if bg_stop.wait(interval_s):
                    break
                cur.execute(f"DROP TABLE `{tname}`")
                ddl_stats["ops"] += 1
                if bg_stop.wait(interval_s):
                    break
            except Exception as e:
                ddl_stats["errors"] += 1
                ddl_stats["last_err"] = str(e)
                try:
                    conn.ping(reconnect=True)
                    cur = conn.cursor()
                except Exception:
                    pass
                bg_stop.wait(0.2)
        try:
            cur.close()
            conn.close()
        except Exception:
            pass

    reload_stats = {"triggers": 0, "errors": 0, "last_err": None, "trigger_ms": []}

    def reload_worker():
        first_delay = min(1.0, args.reload_interval_s * 0.25)
        if bg_stop.wait(first_delay):
            return
        while not bg_stop.is_set():
            env = os.environ.copy()
            env["IS_E2E_CMD"] = "trigger-reload"
            env["IS_E2E_PD"] = args.pd
            t0 = time.perf_counter()
            try:
                proc = subprocess.run(
                    [args.meta_helper, "-test.run", "^TestInfoSchema700kE2EMetaHelper$", "-test.v"],
                    env=env,
                    capture_output=True,
                    text=True,
                    timeout=60,
                )
                if proc.returncode != 0:
                    reload_stats["errors"] += 1
                    reload_stats["last_err"] = (proc.stderr or proc.stdout)[-300:]
                else:
                    reload_stats["triggers"] += 1
                    reload_stats["trigger_ms"].append(round((time.perf_counter() - t0) * 1000.0, 2))
            except Exception as e:
                reload_stats["errors"] += 1
                reload_stats["last_err"] = str(e)
            if bg_stop.wait(args.reload_interval_s):
                break

    rss_samples = []
    hwm_samples = []

    def mem_sampler():
        while not bg_stop.is_set():
            r, h = parse_proc_status_mb(args.pid)
            if r is not None:
                rss_samples.append(r)
            if h is not None:
                hwm_samples.append(h)
            bg_stop.wait(0.25)

    with tempfile.TemporaryDirectory(prefix=f"e2e-{regime}-") as tmpdir:
        procs = []
        p_paths = []
        r_paths = []
        m_paths = []
        for wid in range(args.readers):
            pp = os.path.join(tmpdir, f"p_{wid}.bin")
            rp = os.path.join(tmpdir, f"r_{wid}.bin")
            mp_file = os.path.join(tmpdir, f"m_{wid}.json")
            p_paths.append(pp)
            r_paths.append(rp)
            m_paths.append(mp_file)
            p = ctx.Process(
                target=_reader_process,
                args=(
                    wid,
                    regime,
                    args.host,
                    args.port,
                    args.hot_tables,
                    args.rows_per_table,
                    args.range_width,
                    ready_barrier,
                    stop_evt,
                    pp,
                    rp,
                    mp_file,
                ),
            )
            p.start()
            procs.append(p)

        ready_barrier.wait()

        log_offset_start = (
            os.path.getsize(args.log_file) if (args.log_file and os.path.exists(args.log_file)) else 0
        )
        metrics_before = scrape_metrics(args.status_port)
        rss_start, _ = parse_proc_status_mb(args.pid)
        t_start = time.perf_counter()

        bg_threads = [threading.Thread(target=mem_sampler, daemon=True)]
        if regime in ("concurrent_ddl", "concurrent_reload_ddl"):
            bg_threads.append(threading.Thread(target=ddl_worker, daemon=True))
        if regime == "concurrent_reload_ddl":
            bg_threads.append(threading.Thread(target=reload_worker, daemon=True))
        for th in bg_threads:
            th.start()

        time.sleep(args.duration_s)
        stop_evt.set()
        bg_stop.set()

        for p in procs:
            p.join(timeout=30)
        t_elapsed = time.perf_counter() - t_start
        for th in bg_threads:
            th.join(timeout=30)

        rss_end, hwm_end = parse_proc_status_mb(args.pid)
        if rss_end is not None:
            rss_samples.append(rss_end)
        if hwm_end is not None:
            hwm_samples.append(hwm_end)

        time.sleep(0.2)
        log_delta = scan_server_log(args.log_file, log_offset_start)
        metrics_after = scrape_metrics(args.status_port)

        all_point = array.array("d")
        all_range = array.array("d")
        total_errors = 0
        sample_error = None
        for pp, rp, mp_file in zip(p_paths, r_paths, m_paths):
            if os.path.exists(pp):
                with open(pp, "rb") as f:
                    raw = f.read()
                tmp = array.array("d")
                tmp.frombytes(raw)
                all_point.extend(tmp)
            if os.path.exists(rp):
                with open(rp, "rb") as f:
                    raw = f.read()
                tmp = array.array("d")
                tmp.frombytes(raw)
                all_range.extend(tmp)
            if os.path.exists(mp_file):
                with open(mp_file, "r", encoding="utf-8") as f:
                    meta = json.load(f)
                total_errors += meta["errors"]
                if sample_error is None and meta["first_err"]:
                    sample_error = meta["first_err"]

    all_comb = array.array("d", all_point)
    all_comb.extend(all_range)
    total_queries = len(all_comb)

    def mdelta(k):
        if k in metrics_before and k in metrics_after:
            return round(metrics_after[k] - metrics_before[k], 6)
        return None

    rec = {
        "kind": "regime",
        "engine": args.engine,
        "round": args.round,
        "regime": regime,
        "tables": args.tables,
        "dbs": args.dbs,
        "cache_mb": args.cache_mb,
        "readers": args.readers,
        "duration_s": round(t_elapsed, 3),
        "total_queries": total_queries,
        "total_qps": round(total_queries / t_elapsed, 2) if t_elapsed > 0 else 0.0,
        "total_errors": total_errors,
        "sample_error": sample_error,
        "point": summarize_latencies(all_point),
        "range": summarize_latencies(all_range),
        "combined": summarize_latencies(all_comb),
        "rss_start_mb": round(rss_start, 2) if rss_start is not None else None,
        "rss_median_mb": round(statistics.median(rss_samples), 2) if rss_samples else None,
        "rss_peak_mb": round(max(rss_samples), 2) if rss_samples else None,
        "vmhwm_mb": round(max(hwm_samples), 2) if hwm_samples else None,
        "log_full_loads": log_delta["full_loads"],
        "log_diff_loads": log_delta["diff_loads"],
        "log_full_load_ms": log_delta["full_load_ms"],
        "metric_load_all_count": mdelta("load_all_count"),
        "metric_load_diff_count": mdelta("load_diff_count"),
        "go_gc_count": mdelta("go_gc_count"),
        "go_gc_sum_s": mdelta("go_gc_sum"),
        "ddl": ddl_stats if regime in ("concurrent_ddl", "concurrent_reload_ddl") else None,
        "reload": reload_stats if regime == "concurrent_reload_ddl" else None,
    }
    print(json.dumps(rec), flush=True)
    if args.out:
        with open(args.out, "a", encoding="utf-8") as f:
            f.write(json.dumps(rec) + "\n")
    return rec


def cmd_run(args):
    run_warmup(args)
    regimes = [r.strip() for r in args.regimes.split(",") if r.strip()]
    for regime in regimes:
        run_regime(args, regime)


def main():
    p = argparse.ArgumentParser()
    sub = p.add_subparsers(dest="cmd", required=True)

    p_setup = sub.add_parser("setup-data")
    p_setup.add_argument("--host", default="127.0.0.1")
    p_setup.add_argument("--port", type=int, required=True)
    p_setup.add_argument("--hot-tables", type=int, default=16)
    p_setup.add_argument("--rows-per-table", type=int, default=2000)
    p_setup.add_argument("--cache-mb", type=int, default=512)

    p_ver = sub.add_parser("verify")
    p_ver.add_argument("--engine", required=True)
    p_ver.add_argument("--round", type=int, default=1)
    p_ver.add_argument("--host", default="127.0.0.1")
    p_ver.add_argument("--port", type=int, required=True)
    p_ver.add_argument("--pid", type=int, default=0)
    p_ver.add_argument("--log-file", default="")
    p_ver.add_argument("--tables", type=int, required=True)
    p_ver.add_argument("--dbs", type=int, required=True)
    p_ver.add_argument("--range-width", type=int, default=50)
    p_ver.add_argument("--out", default="")

    p_run = sub.add_parser("run")
    p_run.add_argument("--engine", required=True)
    p_run.add_argument("--round", type=int, default=1)
    p_run.add_argument("--host", default="127.0.0.1")
    p_run.add_argument("--port", type=int, required=True)
    p_run.add_argument("--status-port", type=int, default=0)
    p_run.add_argument("--ddl-port", type=int, required=True)
    p_run.add_argument("--pd", required=True)
    p_run.add_argument("--meta-helper", required=True)
    p_run.add_argument("--pid", type=int, default=0)
    p_run.add_argument("--log-file", default="")
    p_run.add_argument("--tables", type=int, required=True)
    p_run.add_argument("--dbs", type=int, required=True)
    p_run.add_argument("--cache-mb", type=int, default=512)
    p_run.add_argument("--hot-tables", type=int, default=16)
    p_run.add_argument("--rows-per-table", type=int, default=2000)
    p_run.add_argument("--range-width", type=int, default=50)
    p_run.add_argument("--readers", type=int, default=8)
    p_run.add_argument("--warmup-s", type=float, default=5.0)
    p_run.add_argument("--duration-s", type=int, default=60)
    p_run.add_argument("--ddl-interval-ms", type=int, default=500)
    p_run.add_argument("--reload-interval-s", type=float, default=15.0)
    p_run.add_argument(
        "--regimes",
        default="steady_point,steady_range,concurrent_ddl,concurrent_reload_ddl",
    )
    p_run.add_argument("--out", default="")

    args = p.parse_args()
    if args.cmd == "setup-data":
        cmd_setup_data(args)
    elif args.cmd == "verify":
        cmd_verify(args)
    elif args.cmd == "run":
        cmd_run(args)


if __name__ == "__main__":
    main()
