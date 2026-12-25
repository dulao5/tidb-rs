#!/usr/bin/env python3
"""Real tidb-server SQL E2E benchmark driver for #560 (700k tables + cold eviction + reload/DDL).

Orchestrates the compiled Go `database/sql` load client (`load-client`) and persistent Go
metadata reload daemon (`reload-daemon`) pinned to non-target cores, while sampling target
`/proc/<pid>/status` RSS/VmHWM, `/proc/<pid>/cgroup` + `memory.max`, per-process `/proc/<pid>/stat`
CPU time, `/metrics` InfoSchema v2 cache counters & server-side query-duration histograms, and
server-log full-load / diff-load events.
"""

import argparse
import json
import os
import re
import shutil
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
RE_NEEDED_VER = re.compile(r'neededSchemaVersion["=:\s]+([0-9]+)')
RE_METRIC_LINE = re.compile(r'^([a-zA-Z0-9_:]+)(?:\{([^}]*)\})?\s+([+-]?[0-9.eE+-]+)')
RE_LE_LABEL = re.compile(r'le="([^"]+)"')
RE_SQL_TYPE_LABEL = re.compile(r'sql_type="([^"]+)"')
RE_TYPE_LABEL = re.compile(r'type="([^"]+)"')

CLK_TCK = os.sysconf("SC_CLK_TCK")
try:
    PAGE_SIZE = os.sysconf("SC_PAGESIZE")
except (AttributeError, ValueError, OSError):
    PAGE_SIZE = 4096
# Default host swap I/O noise threshold in pages (256 * 4 KiB = 1 MiB on 4 KiB-page hosts).
DEFAULT_SWAP_HOST_THRESHOLD_PAGES = 256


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


def parse_cpu_set(cpu_spec):
    if not cpu_spec:
        return set()
    out = set()
    for part in str(cpu_spec).split(","):
        part = part.strip()
        if not part:
            continue
        if "-" in part:
            lo, hi = part.split("-", 1)
            out.update(range(int(lo), int(hi) + 1))
        else:
            out.add(int(part))
    return out


def count_cpu_list(cpu_spec):
    if not cpu_spec:
        return os.cpu_count() or 1
    return max(1, len(parse_cpu_set(cpu_spec)))


def read_proc_cpus_allowed(pid):
    if not pid or pid <= 0:
        return None
    try:
        with open(f"/proc/{pid}/status", "r", encoding="utf-8") as f:
            for line in f:
                if line.startswith("Cpus_allowed_list:"):
                    return line.split(":", 1)[1].strip()
    except OSError:
        return None
    return None


def verify_proc_affinity(label, actual_spec, expected_spec):
    if not expected_spec:
        return
    if not actual_spec:
        raise RuntimeError(
            f"CPU pinning verification failed for {label}: expected '{expected_spec}', "
            "but could not read Cpus_allowed_list"
        )
    if parse_cpu_set(actual_spec) != parse_cpu_set(expected_spec):
        raise RuntimeError(
            f"CPU pinning mismatch for {label}: actual Cpus_allowed_list='{actual_spec}' "
            f"!= configured '{expected_spec}'"
        )


def read_cgroup_info(pid):
    if not pid:
        return None, None
    try:
        with open(f"/proc/{pid}/cgroup", "r", encoding="utf-8") as f:
            first = f.readline().strip()
        parts = first.split(":", 2)
        cg_rel = parts[2] if len(parts) == 3 else first
    except OSError:
        return None, None
    mem_max = None
    cg_path = f"/sys/fs/cgroup{cg_rel}/memory.max"
    try:
        with open(cg_path, "r", encoding="utf-8") as f:
            mem_max = f.read().strip()
    except OSError:
        mem_max = "unknown"
    return cg_rel, mem_max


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


def read_proc_vmswap_mb(pid):
    """Returns process VmSwap in MiB from `/proc/<pid>/status`, or None if unavailable."""
    if not pid or pid <= 0:
        return None
    try:
        with open(f"/proc/{pid}/status", "r", encoding="utf-8") as f:
            for line in f:
                if line.startswith("VmSwap:"):
                    return int(line.split()[1]) / 1024.0
    except (OSError, IndexError, ValueError):
        return None
    return None


def read_host_swap_used_mb():
    """Returns host SwapTotal - SwapFree in MiB from `/proc/meminfo`, or None if unavailable."""
    total_kb = None
    free_kb = None
    try:
        with open("/proc/meminfo", "r", encoding="utf-8") as f:
            for line in f:
                if line.startswith("SwapTotal:"):
                    total_kb = int(line.split()[1])
                elif line.startswith("SwapFree:"):
                    free_kb = int(line.split()[1])
    except (OSError, IndexError, ValueError):
        return None
    if total_kb is None or free_kb is None:
        return None
    return max(0.0, (total_kb - free_kb) / 1024.0)


def read_vmstat_swap_pages(path="/proc/vmstat"):
    """Returns cumulative host `(pswpin, pswpout)` page counts from `/proc/vmstat`, or `(None, None)`."""
    pswpin = None
    pswpout = None
    try:
        with open(path, "r", encoding="utf-8") as f:
            for line in f:
                if line.startswith("pswpin "):
                    pswpin = int(line.split()[1])
                elif line.startswith("pswpout "):
                    pswpout = int(line.split()[1])
    except (OSError, IndexError, ValueError):
        return None, None
    if pswpin is None or pswpout is None:
        return None, None
    return pswpin, pswpout


def read_proc_majflt(pid):
    """Returns process cumulative major page faults (`majflt`, field 12) from `/proc/<pid>/stat`."""
    if not pid or pid <= 0:
        return None
    try:
        with open(f"/proc/{pid}/stat", "r", encoding="utf-8") as f:
            raw = f.read()
        rparen = raw.rfind(")")
        if rparen < 0:
            return None
        fields = raw[rparen + 2 :].split()
        # After '(comm) ', field 3 is index 0; majflt is field 12 (idx 9).
        return int(fields[9])
    except (OSError, IndexError, ValueError):
        return None


def evaluate_swap_activity(
    host_swap_io_pages,
    target_vmswap_delta_mb,
    host_threshold_pages=DEFAULT_SWAP_HOST_THRESHOLD_PAGES,
):
    """Returns True if target VmSwap grew (>0) or host cumulative `pswpin + pswpout` delta
    exceeded `host_threshold_pages` during the measured window (invalidating latency/QPS numbers).
    """
    if target_vmswap_delta_mb is not None and target_vmswap_delta_mb > 0.0:
        return True
    if host_swap_io_pages is not None and host_swap_io_pages > host_threshold_pages:
        return True
    return False


def write_file_atomic(path, content):
    """Writes content to a sibling temp file and atomically replaces `path`."""
    tmp = f"{path}.tmp.{os.getpid()}"
    with open(tmp, "w", encoding="utf-8") as f:
        f.write(content)
        f.flush()
    os.replace(tmp, path)


def read_int_signal_file(path, proc, deadline):
    """Waits until `path` exists and contains a complete integer (handling concurrent writers)."""
    while True:
        if os.path.exists(path):
            try:
                with open(path, "r", encoding="utf-8") as f:
                    raw = f.read().strip()
                if raw:
                    return int(raw)
            except (OSError, ValueError):
                pass
        if proc is not None and proc.poll() is not None:
            so, se = proc.communicate()
            raise RuntimeError(
                f"load-client exited before writing valid start signal (rc={proc.returncode}): {(se or so)[-600:]}"
            )
        if time.time() > deadline:
            if proc is not None:
                proc.kill()
            raise RuntimeError(f"timed out waiting for non-empty integer signal file: {path}")
        time.sleep(0.005)


def read_proc_cpu_s(pid):
    """Returns process user+sys CPU seconds from `/proc/<pid>/stat` (fields 14 + 15)."""
    if not pid or pid <= 0:
        return None
    try:
        with open(f"/proc/{pid}/stat", "r", encoding="utf-8") as f:
            raw = f.read()
        rparen = raw.rfind(")")
        if rparen < 0:
            return None
        fields = raw[rparen + 2 :].split()
        # After '(comm) ', field 3 is index 0; utime is field 14 (idx 11), stime is field 15 (idx 12).
        utime = int(fields[11])
        stime = int(fields[12])
        return (utime + stime) / float(CLK_TCK)
    except (OSError, IndexError, ValueError):
        return None


def scrape_metrics(status_port):
    if not status_port:
        return {}
    url = f"http://127.0.0.1:{status_port}/metrics"
    try:
        with urllib.request.urlopen(url, timeout=5) as resp:
            text = resp.read().decode("utf-8", errors="replace")
    except Exception:
        return {}
    out = {
        "qdur_buckets": {},  # le_float -> summed count across non-internal sql_types
        "qdur_count": 0.0,
        "qdur_sum": 0.0,
    }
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
            if 'action="load-all"' in labels or 'type="load-all"' in labels:
                out["load_all_count"] = val
            elif 'action="load-diff"' in labels or 'type="load-diff"' in labels:
                out["load_diff_count"] = val
        elif name == "tidb_domain_load_schema_duration_seconds_sum":
            if 'action="load-all"' in labels or 'type="load-all"' in labels:
                out["load_all_sum"] = val
            elif 'action="load-diff"' in labels or 'type="load-diff"' in labels:
                out["load_diff_sum"] = val
        elif name in ("tidb_domain_infoschema_v2_cache", "tidb_domain_infocache_counters"):
            tm = RE_TYPE_LABEL.search(labels)
            if tm:
                tval = tm.group(1)
                if tval in ("hit", "miss", "evict"):
                    key = f"is_cache_{tval}"
                    out[key] = out.get(key, 0.0) + val
        elif name == "tidb_domain_infoschema_v2_cache_size":
            out["is_cache_size_bytes"] = val
        elif name == "tidb_domain_infoschema_v2_cache_limit":
            out["is_cache_limit_bytes"] = val
        elif name == "tidb_server_handle_query_duration_seconds_bucket":
            st = RE_SQL_TYPE_LABEL.search(labels)
            if st and st.group(1) == "internal":
                continue
            lm = RE_LE_LABEL.search(labels)
            if lm:
                le_s = lm.group(1)
                le_key = float("inf") if le_s == "+Inf" else float(le_s)
                out["qdur_buckets"][le_key] = out["qdur_buckets"].get(le_key, 0.0) + val
        elif name == "tidb_server_handle_query_duration_seconds_count":
            st = RE_SQL_TYPE_LABEL.search(labels)
            if st and st.group(1) == "internal":
                continue
            out["qdur_count"] += val
        elif name == "tidb_server_handle_query_duration_seconds_sum":
            st = RE_SQL_TYPE_LABEL.search(labels)
            if st and st.group(1) == "internal":
                continue
            out["qdur_sum"] += val
        elif name == "go_gc_duration_seconds_count":
            out["go_gc_count"] = val
        elif name == "go_gc_duration_seconds_sum":
            out["go_gc_sum"] = val
        elif name == "go_memstats_gc_cpu_fraction":
            out["go_gc_cpu_fraction"] = val
        elif name == "tidbrs_poc_schema_full_load_total":
            out["poc_schema_full_load_total"] = val
    return out


def summarize_server_qdur_delta(before, after):
    b_b = before.get("qdur_buckets") or {}
    a_b = after.get("qdur_buckets") or {}
    if not a_b:
        return None
    total_cnt = after.get("qdur_count", 0.0) - before.get("qdur_count", 0.0)
    total_sum = after.get("qdur_sum", 0.0) - before.get("qdur_sum", 0.0)
    if total_cnt <= 0:
        return {"count": 0, "avg_ms": None, "p99_ub_ms": None, "max_bucket_ub_ms": None}

    finite_les = sorted(k for k in a_b.keys() if k != float("inf"))
    p99_target = 0.99 * total_cnt
    p99_ub_ms = None
    max_bucket_ub_ms = None
    prev_cum = 0.0
    for le in finite_les:
        cum = max(0.0, a_b.get(le, 0.0) - b_b.get(le, 0.0))
        if cum > prev_cum:
            max_bucket_ub_ms = round(le * 1000.0, 4)
        if p99_ub_ms is None and cum >= p99_target:
            p99_ub_ms = round(le * 1000.0, 4)
        prev_cum = cum
    inf_cum = max(0.0, a_b.get(float("inf"), total_cnt) - b_b.get(float("inf"), 0.0))
    if inf_cum > prev_cum:
        max_bucket_ub_ms = None  # overflowed finite buckets (+Inf)
    return {
        "count": int(round(total_cnt)),
        "avg_ms": round((total_sum / total_cnt) * 1000.0, 4),
        "p99_ub_ms": p99_ub_ms,
        "max_bucket_ub_ms": max_bucket_ub_ms,
    }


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


def scan_server_log(log_path, start_offset, complete_lines_only=False):
    if not log_path or not os.path.exists(log_path):
        return {
            "full_loads": 0,
            "diff_loads": 0,
            "full_load_ms": [],
            "max_needed_ver": 0,
            "end_offset": start_offset,
        }
    full_loads = 0
    diff_loads = 0
    full_load_ms = []
    max_needed_ver = 0
    with open(log_path, "rb") as f:
        f.seek(start_offset)
        raw = f.read()
    if complete_lines_only:
        last_nl = raw.rfind(b"\n")
        if last_nl < 0:
            return {
                "full_loads": 0,
                "diff_loads": 0,
                "full_load_ms": [],
                "max_needed_ver": 0,
                "end_offset": start_offset,
            }
        raw = raw[: last_nl + 1]
    end_offset = start_offset + len(raw)
    for line in raw.decode("utf-8", errors="replace").splitlines():
        if RE_FULL_LOAD.search(line):
            full_loads += 1
            m = RE_ELAPSED.search(line)
            if m:
                full_load_ms.append(round(parse_duration_ms(m.group(1), m.group(2)), 2))
            vm = RE_NEEDED_VER.search(line)
            if vm:
                max_needed_ver = max(max_needed_ver, int(vm.group(1)))
        elif RE_DIFF_LOAD.search(line):
            diff_loads += 1
    return {
        "full_loads": full_loads,
        "diff_loads": diff_loads,
        "full_load_ms": full_load_ms,
        "max_needed_ver": max_needed_ver,
        "end_offset": end_offset,
    }


def taskset_prefix(cpus):
    if cpus:
        if shutil.which("taskset") is None:
            raise RuntimeError(
                f"CPU pinning requested ('{cpus}'), but 'taskset' is not installed"
            )
        return ["taskset", "-c", cpus]
    return []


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


def parse_byte_size_str(val) -> int:
    s = str(val).strip()
    try:
        return int(s)
    except ValueError:
        pass
    m = re.match(r"^(\d+(?:\.\d+)?)\s*([KMGTP]?i?B)$", s, re.IGNORECASE)
    if not m:
        raise ValueError(f"cannot parse byte size: {val!r}")
    num = float(m.group(1))
    unit = m.group(2).upper()
    mults = {
        "B": 1,
        "KB": 1024,
        "KIB": 1024,
        "MB": 1024**2,
        "MIB": 1024**2,
        "GB": 1024**3,
        "GIB": 1024**3,
        "TB": 1024**4,
        "TIB": 1024**4,
    }
    return int(num * mults[unit])


def cmd_set_cache_mb(args):
    conn = connect(args.host, args.port)
    cur = conn.cursor()
    cur.execute(f"SET GLOBAL tidb_schema_cache_size = {int(args.cache_mb) * 1024 * 1024}")
    cur.close()
    conn.close()
    print(json.dumps({"cmd": "set-cache-mb", "cache_mb": args.cache_mb}), flush=True)


def seeded_table_ref(idx, num_dbs):
    d = idx % num_dbs
    if idx % 10 == 0:
        return f"e2e_db_{d:03d}.Tbl_{idx:06d}"
    return f"e2e_db_{d:03d}.tbl_{idx:06d}"


def evaluate_stabilization_window(
    windows,
    stable_windows=3,
    max_delta_pp=1.0,
    fill_ratio_threshold=0.95,
    full_fit_hit_rate_pp=99.0,
    min_lookups=5000,
):
    """Return True when the cache has filled (or fits the full working set) and the
    trailing `stable_windows` filled windows:
      1. each observed at least `min_lookups` cache lookups (`hits + misses`),
      2. have hit-rate spread `< max_delta_pp`,
      3. have net drift `abs(last - first) < max_delta_pp / 2.0`, and
      4. are not strictly monotonic in one direction (guards against slow convergence drift).
    """
    if stable_windows < 2 or len(windows) < stable_windows:
        return False
    tail = windows[-stable_windows:]
    for w in tail:
        hr = w.get("hit_rate_pct")
        if hr is None:
            return False
        lookups = w.get("lookups")
        if lookups is None:
            h, m = w.get("hits"), w.get("misses")
            if h is not None and m is not None:
                lookups = h + m
        if min_lookups > 0 and (lookups is None or lookups < min_lookups):
            return False
        lim = w.get("cache_limit_mb")
        sz = w.get("cache_size_mb")
        tot_ev = w.get("total_evicts") or 0
        filled = (
            (lim is not None and lim > 0 and sz is not None and (sz / lim) >= fill_ratio_threshold)
            or (tot_ev > 0)
            or (hr >= full_fit_hit_rate_pp)
        )
        if not filled:
            return False
    hrs = [w["hit_rate_pct"] for w in tail]
    if (max(hrs) - min(hrs)) >= max_delta_pp:
        return False
    if abs(hrs[-1] - hrs[0]) >= (max_delta_pp / 2.0):
        return False
    deltas = [hrs[i + 1] - hrs[i] for i in range(len(hrs) - 1)]
    if all(d > 0 for d in deltas) or all(d < 0 for d in deltas):
        return False
    return True


def cmd_verify(args):
    conn = connect(args.host, args.port)
    cur = conn.cursor()

    cur.execute("SELECT @@global.tidb_schema_cache_size")
    raw_cache_size = cur.fetchone()[0]
    cache_size = parse_byte_size_str(raw_cache_size)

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

    # Clean single-connection probe of up to 100 untouched seeded tables (indices 1..100:
    # 99 regular + 1 partitioned at i=100, matching the exact 1% partitioned seed ratio) to
    # measure accounted bytes/table directly from `tidb_domain_infoschema_v2_cache_size` with
    # zero evictions (independent of cumulative miss - evict).
    probe_tables = 0
    probe_evicts = None
    measured_bytes_per_table = None
    status_port = getattr(args, "status_port", 0) or 0
    if status_port and args.tables > 1:
        probe_n = min(100, args.tables - 1)
        m_p0 = scrape_metrics(status_port)
        for idx in range(1, 1 + probe_n):
            cur.execute(f"SELECT id FROM {seeded_table_ref(idx, args.dbs)} WHERE id = 1")
            cur.fetchall()
        m_p1 = scrape_metrics(status_port)
        probe_tables = probe_n
        if "is_cache_evict" in m_p0 and "is_cache_evict" in m_p1:
            probe_evicts = int(round(max(0.0, m_p1["is_cache_evict"] - m_p0["is_cache_evict"])))
        if (
            "is_cache_size_bytes" in m_p0
            and "is_cache_size_bytes" in m_p1
            and (probe_evicts is None or probe_evicts == 0)
        ):
            delta_b = m_p1["is_cache_size_bytes"] - m_p0["is_cache_size_bytes"]
            if delta_b > 0 and probe_n > 0:
                measured_bytes_per_table = round(delta_b / probe_n, 1)

    rss_mb, hwm_mb = parse_proc_status_mb(args.pid)
    cg_rel, cg_mem_max = read_cgroup_info(args.pid)
    target_cpus_allowed = read_proc_cpus_allowed(args.pid)
    verify_proc_affinity("target", target_cpus_allowed, args.target_cpus)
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
        "target_cpus": args.target_cpus,
        "target_cpus_allowed": target_cpus_allowed,
        "target_cores": count_cpu_list(args.target_cpus),
        "other_cpus": args.other_cpus,
        "other_cores": count_cpu_list(args.other_cpus),
        "cgroup": cg_rel,
        "cgroup_memory_max": cg_mem_max,
        "point_plan": point_plan,
        "range_plan": range_plan,
        "startup_ready_ms": round(args.startup_ready_ms, 2)
        if getattr(args, "startup_ready_ms", None) is not None
        else None,
        "startup_full_load_ms": startup_full_load_ms,
        "startup_rss_mb": round(rss_mb, 2) if rss_mb is not None else None,
        "startup_hwm_mb": round(hwm_mb, 2) if hwm_mb is not None else None,
        "probe_tables": probe_tables,
        "probe_evicts": probe_evicts,
        "measured_bytes_per_table": measured_bytes_per_table,
    }
    print(json.dumps(rec), flush=True)
    if args.out:
        with open(args.out, "a", encoding="utf-8") as f:
            f.write(json.dumps(rec) + "\n")


def run_single_regime(args, regime, record_regime=None, phase_meta=None, seed_salt=""):
    bg_stop = threading.Event()
    stats_lock = threading.Lock()
    ddl_stats = {"ops": 0, "errors": 0, "last_err": None}
    reload_stats = {
        "triggers": 0,
        "completed": 0,
        "timeouts": 0,
        "errors": 0,
        "last_err": None,
        "trigger_ms": [],
        "trigger_rel_s": [],
        "apply_wait_ms": [],
    }

    # Start persistent reload-daemon on non-target CPUs BEFORE the timed window.
    daemon_proc = None
    daemon_pid = 0
    if regime == "concurrent_reload_ddl":
        denv = os.environ.copy()
        denv["IS_E2E_CMD"] = "reload-daemon"
        denv["IS_E2E_PD"] = args.pd
        cmd = taskset_prefix(args.other_cpus) + [
            args.meta_helper,
            "-test.run",
            "^TestInfoSchema700kE2EMetaHelper$",
            "-test.timeout",
            "60m",
        ]
        daemon_proc = subprocess.Popen(
            cmd,
            env=denv,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            bufsize=1,
        )
        # Wait for ready banner
        while True:
            line = daemon_proc.stdout.readline()
            if not line:
                err_out = daemon_proc.stderr.read() if daemon_proc.stderr else ""
                raise RuntimeError(f"reload-daemon exited early: {err_out[-400:]}")
            if line.startswith("E2E_DAEMON_JSON "):
                info = json.loads(line[len("E2E_DAEMON_JSON ") :])
                if info.get("ready"):
                    daemon_pid = int(info.get("pid") or daemon_proc.pid)
                    break

    log_offset_start = (
        os.path.getsize(args.log_file) if (args.log_file and os.path.exists(args.log_file)) else 0
    )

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
                with stats_lock:
                    ddl_stats["ops"] += 1
                if bg_stop.wait(interval_s):
                    break
                cur.execute(f"ALTER TABLE `{tname}` ADD COLUMN extra BIGINT DEFAULT 0")
                with stats_lock:
                    ddl_stats["ops"] += 1
                if bg_stop.wait(interval_s):
                    break
                cur.execute(f"DROP TABLE `{tname}`")
                with stats_lock:
                    ddl_stats["ops"] += 1
                if bg_stop.wait(interval_s):
                    break
            except Exception as e:
                with stats_lock:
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

    load_t0_ns_holder = [None]

    def reload_worker():
        first_delay = min(1.0, args.reload_interval_s * 0.25)
        if bg_stop.wait(first_delay):
            return
        cur_log_off = log_offset_start
        while not bg_stop.is_set():
            # Record exact trigger wall timestamp relative to load-client t0.
            now_ns = time.time_ns()
            t0_ns = load_t0_ns_holder[0]
            rel_s = round((now_ns - t0_ns) / 1e9, 3) if t0_ns else None
            t_trig = time.perf_counter()
            try:
                daemon_proc.stdin.write("TRIGGER\n")
                daemon_proc.stdin.flush()
                resp = None
                while True:
                    line = daemon_proc.stdout.readline()
                    if not line:
                        raise RuntimeError("reload-daemon EOF")
                    if line.startswith("E2E_DAEMON_JSON "):
                        resp = json.loads(line[len("E2E_DAEMON_JSON ") :])
                        break
                if not resp or not resp.get("ok"):
                    with stats_lock:
                        reload_stats["errors"] += 1
                        reload_stats["last_err"] = (resp or {}).get("error", "unknown")
                else:
                    trig_ver = int(resp["schema_ver"])
                    trig_ms = round((time.perf_counter() - t_trig) * 1000.0, 2)
                    with stats_lock:
                        reload_stats["triggers"] += 1
                        reload_stats["trigger_ms"].append(trig_ms)
                        if rel_s is not None:
                            reload_stats["trigger_rel_s"].append(rel_s)

                    # Wait for the target tidb-server to apply neededSchemaVersion >= trig_ver
                    # before starting the interval countdown for the next trigger, so both engines
                    # execute the same number of full reloads instead of coalescing diffs.
                    t_wait = time.perf_counter()
                    applied = False
                    deadline = t_wait + max(30.0, args.reload_interval_s * 4.0)
                    while time.perf_counter() < deadline:
                        scan = scan_server_log(
                            args.log_file, cur_log_off, complete_lines_only=True
                        )
                        cur_log_off = scan["end_offset"]
                        if scan["full_loads"] > 0 and scan["max_needed_ver"] >= trig_ver:
                            applied = True
                            break
                        if bg_stop.is_set():
                            # Keep waiting briefly (up to 15s) even after stop so in-flight reload settles cleanly
                            if time.perf_counter() - t_wait > 15.0:
                                break
                        time.sleep(0.05)
                    wait_ms = round((time.perf_counter() - t_wait) * 1000.0, 2)
                    with stats_lock:
                        if applied:
                            reload_stats["completed"] += 1
                            reload_stats["apply_wait_ms"].append(wait_ms)
                        else:
                            reload_stats["timeouts"] += 1
            except Exception as e:
                with stats_lock:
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

    tracked_pids = {
        "target": args.pid,
        "tikv": args.tikv_pid,
        "pd": args.pd_pid,
        "ddl_helper": args.ddl_pid,
        "reload_daemon": daemon_pid,
    }

    try:
        with tempfile.TemporaryDirectory(prefix=f"e2e-{regime}-") as tmpdir:
            res_file = os.path.join(tmpdir, "load_result.json")
            ready_file = os.path.join(tmpdir, "ready.txt")
            go_file = os.path.join(tmpdir, "go.txt")
            sig_file = os.path.join(tmpdir, "start_ns.txt")

            lenv = os.environ.copy()
            lenv["IS_E2E_CMD"] = "load-client"
            lenv["IS_E2E_HOST"] = args.host
            lenv["IS_E2E_PORT"] = str(args.port)
            lenv["IS_E2E_REGIME"] = regime
            lenv["IS_E2E_READERS"] = str(args.readers)
            lenv["IS_E2E_DURATION_S"] = str(args.duration_s)
            lenv["IS_E2E_WARMUP_S"] = str(args.warmup_s)
            lenv["IS_E2E_TABLES"] = str(args.tables)
            lenv["IS_E2E_DBS"] = str(args.dbs)
            lenv["IS_E2E_HOT_TABLES"] = str(args.hot_tables)
            lenv["IS_E2E_ROWS_PER_TABLE"] = str(args.rows_per_table)
            lenv["IS_E2E_RANGE_WIDTH"] = str(args.range_width)
            lenv["IS_E2E_COLD_WARMUP_TABLES"] = str(args.cold_warmup_tables)
            lenv["IS_E2E_ZIPF_S"] = str(args.zipf_s)
            lenv["IS_E2E_RESULT_FILE"] = res_file
            lenv["IS_E2E_READY_SIGNAL_FILE"] = ready_file
            lenv["IS_E2E_GO_SIGNAL_FILE"] = go_file
            lenv["IS_E2E_START_SIGNAL_FILE"] = sig_file
            if seed_salt:
                lenv["IS_E2E_SEED_SALT"] = seed_salt

            load_cmd = taskset_prefix(args.other_cpus) + [
                args.meta_helper,
                "-test.run",
                "^TestInfoSchema700kE2EMetaHelper$",
                "-test.timeout",
                "60m",
            ]
            load_proc = subprocess.Popen(
                load_cmd,
                env=lenv,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
            )

            # Wait until Go load-client finishes warmup and pauses at the pre-measurement barrier.
            sig_deadline = time.time() + max(60.0, args.warmup_s + 120.0)
            while not os.path.exists(ready_file):
                if load_proc.poll() is not None:
                    so, se = load_proc.communicate()
                    raise RuntimeError(
                        f"load-client failed before measurement barrier (rc={load_proc.returncode}): {(se or so)[-600:]}"
                    )
                if time.time() > sig_deadline:
                    load_proc.kill()
                    raise RuntimeError("timed out waiting for load-client ready barrier")
                time.sleep(0.01)

            # Snapshot metrics, log offset, RSS, per-process CPU, and allowed CPUs strictly BEFORE first measured query.
            log_offset_start = (
                os.path.getsize(args.log_file)
                if (args.log_file and os.path.exists(args.log_file))
                else 0
            )
            metrics_before = scrape_metrics(args.status_port)
            rss_start, _ = parse_proc_status_mb(args.pid)
            target_vmswap_start = read_proc_vmswap_mb(args.pid)
            target_majflt_start = read_proc_majflt(args.pid)
            host_swap_start = read_host_swap_used_mb()
            host_pswpin_start, host_pswpout_start = read_vmstat_swap_pages()
            cpu_before = {k: read_proc_cpu_s(p) for k, p in tracked_pids.items()}
            proc_cpus_allowed = {
                k: read_proc_cpus_allowed(p) for k, p in tracked_pids.items()
            }
            for k, actual_cpus in proc_cpus_allowed.items():
                if tracked_pids[k]:
                    exp = args.target_cpus if k == "target" else args.other_cpus
                    verify_proc_affinity(k, actual_cpus, exp)

            # Release load-client into measurement phase and wait for its exact t0 timestamp.
            write_file_atomic(go_file, "go\n")
            load_t0_ns_holder[0] = read_int_signal_file(sig_file, load_proc, sig_deadline)

            bg_threads = [threading.Thread(target=mem_sampler, daemon=True)]
            if regime in ("concurrent_ddl", "concurrent_reload_ddl"):
                bg_threads.append(threading.Thread(target=ddl_worker, daemon=True))
            if regime == "concurrent_reload_ddl":
                bg_threads.append(threading.Thread(target=reload_worker, daemon=True))
            for th in bg_threads:
                th.start()

            so, se = load_proc.communicate()
            bg_stop.set()
            for th in bg_threads:
                th.join(timeout=30)

            if load_proc.returncode != 0 or not os.path.exists(res_file):
                raise RuntimeError(
                    f"load-client failed (rc={load_proc.returncode}): {(se or so)[-600:]}"
                )

            cpu_after = {k: read_proc_cpu_s(p) for k, p in tracked_pids.items()}
            rss_end, hwm_end = parse_proc_status_mb(args.pid)
            target_vmswap_end = read_proc_vmswap_mb(args.pid)
            target_majflt_end = read_proc_majflt(args.pid)
            host_swap_end = read_host_swap_used_mb()
            host_pswpin_end, host_pswpout_end = read_vmstat_swap_pages()
            if rss_end is not None:
                rss_samples.append(rss_end)
            if hwm_end is not None:
                hwm_samples.append(hwm_end)

            # Give an in-flight full reload log line a moment to flush if still completing.
            time.sleep(0.3)
            log_delta = scan_server_log(args.log_file, log_offset_start)
            metrics_after = scrape_metrics(args.status_port)

            with open(res_file, "r", encoding="utf-8") as f:
                load_res = json.load(f)
    finally:
        if daemon_proc is not None:
            try:
                daemon_proc.stdin.write("QUIT\n")
                daemon_proc.stdin.flush()
                daemon_proc.wait(timeout=5)
            except Exception:
                daemon_proc.kill()

    def mdelta(k):
        if k in metrics_before and k in metrics_after:
            return round(metrics_after[k] - metrics_before[k], 6)
        return None

    t_elapsed = float(load_res.get("duration_s") or args.duration_s)
    target_cores = count_cpu_list(args.target_cpus)
    other_cores = count_cpu_list(args.other_cpus)

    proc_cpu = {}
    for k in ("target", "tikv", "pd", "ddl_helper", "reload_daemon"):
        b, a = cpu_before.get(k), cpu_after.get(k)
        if b is not None and a is not None and t_elapsed > 0:
            ds = max(0.0, a - b)
            cores = target_cores if k == "target" else other_cores
            proc_cpu[k] = {
                "cpu_s": round(ds, 3),
                "pct_of_assigned_cores": round(100.0 * ds / (t_elapsed * cores), 1),
            }
        else:
            proc_cpu[k] = None
    client_cpu_s = float(load_res.get("client_cpu_s") or 0.0)
    proc_cpu["load_client"] = {
        "cpu_s": round(client_cpu_s, 3),
        "pct_of_assigned_cores": round(100.0 * client_cpu_s / (t_elapsed * other_cores), 1)
        if t_elapsed > 0
        else 0.0,
    }

    client_cpus_allowed = load_res.get("cpus_allowed") or None
    verify_proc_affinity("load_client", client_cpus_allowed, args.other_cpus)
    proc_cpus_allowed["load_client"] = client_cpus_allowed

    # Build 100ms throughput windows [-1.0s .. +3.0s] around each reload trigger.
    timeline = load_res.get("timeline_100ms") or []
    reload_windows = []
    if regime == "concurrent_reload_ddl":
        for rel_s in reload_stats["trigger_rel_s"]:
            center = int(round(rel_s * 10.0))
            lo = max(0, center - 10)
            hi = min(len(timeline), center + 31)
            reload_windows.append(
                {
                    "trigger_s": rel_s,
                    "start_s": round(lo / 10.0, 1),
                    "counts_100ms": timeline[lo:hi],
                }
            )

    cache_size_start_mb = (
        round(metrics_before["is_cache_size_bytes"] / (1024 * 1024), 2)
        if "is_cache_size_bytes" in metrics_before
        else None
    )
    cache_size_end_mb = (
        round(metrics_after["is_cache_size_bytes"] / (1024 * 1024), 2)
        if "is_cache_size_bytes" in metrics_after
        else None
    )
    cache_limit_mb = (
        round(metrics_after["is_cache_limit_bytes"] / (1024 * 1024), 2)
        if "is_cache_limit_bytes" in metrics_after
        else None
    )
    cache_retained_end = (
        round(metrics_after["is_cache_miss"] - metrics_after["is_cache_evict"], 0)
        if "is_cache_miss" in metrics_after and "is_cache_evict" in metrics_after
        else None
    )
    # Approximate working set size of N seeded tables (~4.8 KiB/table observed in Go v8.5.8 SIEVE cache).
    est_working_set_mb = round((args.tables * 4.8) / 1024.0, 2)

    metric_load_all = mdelta("load_all_count")
    metric_load_diff = mdelta("load_diff_count")
    reload_parity_ok = None
    if regime == "concurrent_reload_ddl":
        log_ok = reload_stats["triggers"] == log_delta["full_loads"]
        metric_ok = (
            metric_load_all is not None
            and reload_stats["triggers"] == int(round(metric_load_all))
        )
        reload_parity_ok = log_ok and metric_ok

    cg_rel, cg_mem_max = read_cgroup_info(args.pid)
    target_vmswap_delta = (
        round(target_vmswap_end - target_vmswap_start, 2)
        if target_vmswap_start is not None and target_vmswap_end is not None
        else None
    )
    target_majflt_delta = (
        max(0, target_majflt_end - target_majflt_start)
        if target_majflt_start is not None and target_majflt_end is not None
        else None
    )
    host_swap_delta = (
        round(host_swap_end - host_swap_start, 2)
        if host_swap_start is not None and host_swap_end is not None
        else None
    )
    host_pswpin_delta = (
        max(0, host_pswpin_end - host_pswpin_start)
        if host_pswpin_start is not None and host_pswpin_end is not None
        else None
    )
    host_pswpout_delta = (
        max(0, host_pswpout_end - host_pswpout_start)
        if host_pswpout_start is not None and host_pswpout_end is not None
        else None
    )
    host_swap_io_pages = (
        host_pswpin_delta + host_pswpout_delta
        if host_pswpin_delta is not None and host_pswpout_delta is not None
        else None
    )
    host_swap_io_mb = (
        round((host_swap_io_pages * PAGE_SIZE) / (1024.0 * 1024.0), 3)
        if host_swap_io_pages is not None
        else None
    )
    swap_host_threshold_pages = int(
        getattr(args, "swap_host_threshold_pages", DEFAULT_SWAP_HOST_THRESHOLD_PAGES)
    )
    swap_activity_detected = evaluate_swap_activity(
        host_swap_io_pages,
        target_vmswap_delta,
        host_threshold_pages=swap_host_threshold_pages,
    )

    rec = {
        "kind": "regime",
        "engine": args.engine,
        "round": args.round,
        "regime": record_regime or regime,
        "base_regime": regime,
        "seed_salt": seed_salt or None,
        "phase_meta": phase_meta,
        "tables": args.tables,
        "dbs": args.dbs,
        "cache_mb": args.cache_mb,
        "est_working_set_mb": est_working_set_mb,
        "readers": args.readers,
        "target_cpus": args.target_cpus,
        "target_cores": target_cores,
        "other_cpus": args.other_cpus,
        "other_cores": other_cores,
        "proc_cpus_allowed": proc_cpus_allowed,
        "cgroup": cg_rel,
        "cgroup_memory_max": cg_mem_max,
        "restarted_before_regime": bool(args.restarted_before_regime),
        "cold_warmup_tables": args.cold_warmup_tables,
        "coordinated_omission_corrected": False,
        "duration_s": round(t_elapsed, 3),
        "total_queries": load_res["total_queries"],
        "total_qps": load_res["total_qps"],
        "total_errors": load_res["total_errors"],
        "sample_error": load_res["sample_error"] or None,
        "global_max_stall_ms": load_res["global_max_stall_ms"],
        "global_max_stall_at_s": load_res["global_max_stall_at_s"],
        "do1": load_res["do1"],
        "cold": load_res["cold"],
        "point": load_res["point"],
        "range": load_res["range"],
        "combined": load_res["combined"],
        "server_qdur": summarize_server_qdur_delta(metrics_before, metrics_after),
        "rss_start_mb": round(rss_start, 2) if rss_start is not None else None,
        "rss_median_mb": round(statistics.median(rss_samples), 2) if rss_samples else None,
        "rss_peak_mb": round(max(rss_samples), 2) if rss_samples else None,
        "vmhwm_mb": round(max(hwm_samples), 2) if hwm_samples else None,
        "target_vmswap_start_mb": round(target_vmswap_start, 2) if target_vmswap_start is not None else None,
        "target_vmswap_end_mb": round(target_vmswap_end, 2) if target_vmswap_end is not None else None,
        "target_vmswap_delta_mb": target_vmswap_delta,
        "target_majflt_delta": target_majflt_delta,
        "host_swap_start_mb": round(host_swap_start, 2) if host_swap_start is not None else None,
        "host_swap_end_mb": round(host_swap_end, 2) if host_swap_end is not None else None,
        "host_swap_delta_mb": host_swap_delta,
        "host_pswpin_delta": host_pswpin_delta,
        "host_pswpout_delta": host_pswpout_delta,
        "host_swap_io_pages": host_swap_io_pages,
        "host_swap_io_mb": host_swap_io_mb,
        "page_size_bytes": PAGE_SIZE,
        "swap_host_threshold_pages": swap_host_threshold_pages,
        "swap_activity_detected": swap_activity_detected,
        "cache_hits": mdelta("is_cache_hit"),
        "cache_misses": mdelta("is_cache_miss"),
        "cache_evicts": mdelta("is_cache_evict"),
        "cache_retained_end": cache_retained_end,
        "cache_size_start_mb": cache_size_start_mb,
        "cache_size_end_mb": cache_size_end_mb,
        "cache_limit_mb": cache_limit_mb,
        "proc_cpu": proc_cpu,
        "log_full_loads": log_delta["full_loads"],
        "log_diff_loads": log_delta["diff_loads"],
        "log_full_load_ms": log_delta["full_load_ms"],
        "metric_load_all_count": metric_load_all,
        "metric_load_diff_count": metric_load_diff,
        "go_gc_count": mdelta("go_gc_count"),
        "go_gc_sum_s": mdelta("go_gc_sum"),
        "go_gc_cpu_fraction_end": metrics_after.get("go_gc_cpu_fraction"),
        "poc_schema_full_load_delta": mdelta("poc_schema_full_load_total"),
        "poc_schema_full_load_end": metrics_after.get("poc_schema_full_load_total"),
        "ddl": ddl_stats if regime in ("concurrent_ddl", "concurrent_reload_ddl") else None,
        "reload": reload_stats if regime == "concurrent_reload_ddl" else None,
        "reload_parity_ok": reload_parity_ok,
        "reload_windows_100ms": reload_windows if regime == "concurrent_reload_ddl" else None,
    }
    print(json.dumps(rec), flush=True)
    if args.out:
        with open(args.out, "a", encoding="utf-8") as f:
            f.write(json.dumps(rec) + "\n")
    return rec


def run_stabilization_window(args, regime, window_s, seed_salt=""):
    """Run one short load-client burst of `window_s` seconds (0s warmup) and return
    window-level cache metrics for steady-state stabilization checks.
    Stabilization windows are not checked for swap because only the measured `:cold`
    and `:steady` regimes are reported.
    """
    with tempfile.TemporaryDirectory(prefix=f"e2e-stab-{regime}-") as tmpdir:
        res_file = os.path.join(tmpdir, "load_result.json")
        ready_file = os.path.join(tmpdir, "ready.txt")
        go_file = os.path.join(tmpdir, "go.txt")
        sig_file = os.path.join(tmpdir, "start_ns.txt")

        lenv = os.environ.copy()
        lenv["IS_E2E_CMD"] = "load-client"
        lenv["IS_E2E_HOST"] = args.host
        lenv["IS_E2E_PORT"] = str(args.port)
        lenv["IS_E2E_REGIME"] = regime
        lenv["IS_E2E_READERS"] = str(args.readers)
        lenv["IS_E2E_DURATION_S"] = str(int(max(1, round(window_s))))
        lenv["IS_E2E_WARMUP_S"] = "0"
        lenv["IS_E2E_TABLES"] = str(args.tables)
        lenv["IS_E2E_DBS"] = str(args.dbs)
        lenv["IS_E2E_HOT_TABLES"] = str(args.hot_tables)
        lenv["IS_E2E_ROWS_PER_TABLE"] = str(args.rows_per_table)
        lenv["IS_E2E_RANGE_WIDTH"] = str(args.range_width)
        lenv["IS_E2E_COLD_WARMUP_TABLES"] = "0"
        lenv["IS_E2E_ZIPF_S"] = str(args.zipf_s)
        lenv["IS_E2E_RESULT_FILE"] = res_file
        lenv["IS_E2E_READY_SIGNAL_FILE"] = ready_file
        lenv["IS_E2E_GO_SIGNAL_FILE"] = go_file
        lenv["IS_E2E_START_SIGNAL_FILE"] = sig_file
        if seed_salt:
            lenv["IS_E2E_SEED_SALT"] = seed_salt

        load_cmd = taskset_prefix(args.other_cpus) + [
            args.meta_helper,
            "-test.run",
            "^TestInfoSchema700kE2EMetaHelper$",
            "-test.timeout",
            "60m",
        ]
        load_proc = subprocess.Popen(
            load_cmd,
            env=lenv,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        sig_deadline = time.time() + max(60.0, window_s + 60.0)
        while not os.path.exists(ready_file):
            if load_proc.poll() is not None:
                so, se = load_proc.communicate()
                raise RuntimeError(
                    f"stabilize load-client failed before ready (rc={load_proc.returncode}): {(se or so)[-600:]}"
                )
            if time.time() > sig_deadline:
                load_proc.kill()
                raise RuntimeError("timed out waiting for stabilize load-client ready")
            time.sleep(0.01)

        m_before = scrape_metrics(args.status_port)
        write_file_atomic(go_file, "go\n")
        so, se = load_proc.communicate()
        if load_proc.returncode != 0:
            raise RuntimeError(
                f"stabilize load-client failed (rc={load_proc.returncode}): {(se or so)[-600:]}"
            )
        m_after = scrape_metrics(args.status_port)

    hits = max(0.0, m_after.get("is_cache_hit", 0.0) - m_before.get("is_cache_hit", 0.0))
    misses = max(0.0, m_after.get("is_cache_miss", 0.0) - m_before.get("is_cache_miss", 0.0))
    evicts = max(0.0, m_after.get("is_cache_evict", 0.0) - m_before.get("is_cache_evict", 0.0))
    total_evicts = m_after.get("is_cache_evict", 0.0)
    hit_rate_pct = round(100.0 * hits / (hits + misses), 2) if (hits + misses) > 0 else None
    cache_size_mb = (
        round(m_after["is_cache_size_bytes"] / (1024 * 1024), 2)
        if "is_cache_size_bytes" in m_after
        else None
    )
    cache_limit_mb = (
        round(m_after["is_cache_limit_bytes"] / (1024 * 1024), 2)
        if "is_cache_limit_bytes" in m_after
        else None
    )
    fill_pct = (
        round(100.0 * cache_size_mb / cache_limit_mb, 1)
        if (cache_size_mb is not None and cache_limit_mb is not None and cache_limit_mb > 0)
        else None
    )
    return {
        "seed_salt": seed_salt or None,
        "hits": int(round(hits)),
        "misses": int(round(misses)),
        "lookups": int(round(hits + misses)),
        "evicts": int(round(evicts)),
        "total_evicts": int(round(total_evicts)),
        "hit_rate_pct": hit_rate_pct,
        "cache_size_mb": cache_size_mb,
        "cache_limit_mb": cache_limit_mb,
        "fill_pct": fill_pct,
    }


def run_two_phase_cold_regime(args, regime):
    """Run a cold-start regime in two strictly separated phases without restarting in between:
    1. `<regime>:cold` starting from an empty cache (`warmup_s = 0`), seeded with `<regime>:cold`.
    2. Stabilization loop (capped at `steady_max_wait_s`) with a distinct seed salt per window
       (`<regime>:stab:<idx>`) until cache is filled (or full-fit hit rate >= 99%) and
       `steady_stable_windows` consecutive windows pass lookup count, spread, net-drift, and
       non-monotonicity checks.
    3. `<regime>:steady` timed for `steady_duration_s` (`warmup_s = 0`), seeded with
       `<regime>:steady` and tagged with `steady_reached: true|false` so unstabilized runs are
       never misreported as steady state.
    """
    cold_salt = f"{regime}:cold"
    cold_args = argparse.Namespace(**vars(args))
    cold_args.warmup_s = 0.0
    cold_args.duration_s = args.cold_phase_s if args.cold_phase_s > 0 else args.duration_s
    run_single_regime(
        cold_args,
        regime,
        record_regime=f"{regime}:cold",
        phase_meta={"phase": "cold", "seed_salt": cold_salt},
        seed_salt=cold_salt,
    )

    t_stab_start = time.perf_counter()
    windows = []
    steady_reached = False
    min_lookups = getattr(args, "steady_min_lookups", 5000)
    while True:
        elapsed = time.perf_counter() - t_stab_start
        if elapsed >= args.steady_max_wait_s:
            break
        win_idx = len(windows) + 1
        win_salt = f"{regime}:stab:{win_idx}"
        w = run_stabilization_window(args, regime, args.steady_window_s, seed_salt=win_salt)
        w["window_idx"] = win_idx
        w["elapsed_s"] = round(time.perf_counter() - t_stab_start, 2)
        windows.append(w)
        print(
            f"[E2E] stabilize {args.engine} {regime} win={w['window_idx']} salt={win_salt} "
            f"elapsed={w['elapsed_s']}s lookups={w['lookups']} hit={w['hit_rate_pct']}% "
            f"cache={w['cache_size_mb']}/{w['cache_limit_mb']}MiB "
            f"ev={w['evicts']} (tot_ev={w['total_evicts']})",
            file=sys.stderr,
            flush=True,
        )
        if evaluate_stabilization_window(
            windows,
            stable_windows=args.steady_stable_windows,
            max_delta_pp=args.steady_delta_pp,
            min_lookups=min_lookups,
        ):
            steady_reached = True
            break

    stabilize_wait_s = round(time.perf_counter() - t_stab_start, 2)
    steady_salt = f"{regime}:steady"
    steady_args = argparse.Namespace(**vars(args))
    steady_args.warmup_s = 0.0
    steady_args.duration_s = args.steady_duration_s if args.steady_duration_s > 0 else args.duration_s
    steady_args.restarted_before_regime = False
    run_single_regime(
        steady_args,
        regime,
        record_regime=f"{regime}:steady",
        phase_meta={
            "phase": "steady",
            "seed_salt": steady_salt,
            "steady_reached": steady_reached,
            "stabilize_wait_s": stabilize_wait_s,
            "steady_max_wait_s": args.steady_max_wait_s,
            "steady_window_s": args.steady_window_s,
            "steady_stable_windows": args.steady_stable_windows,
            "steady_delta_pp": args.steady_delta_pp,
            "steady_min_lookups": min_lookups,
            "stabilize_windows": windows,
        },
        seed_salt=steady_salt,
    )


def cmd_run_regime(args):
    if args.two_phase_cold and args.regime in ("cold_uniform", "cold_zipf"):
        run_two_phase_cold_regime(args, args.regime)
    else:
        run_single_regime(args, args.regime)


def cmd_run(args):
    regimes = [r.strip() for r in args.regimes.split(",") if r.strip()]
    for regime in regimes:
        if args.two_phase_cold and regime in ("cold_uniform", "cold_zipf"):
            run_two_phase_cold_regime(args, regime)
        else:
            run_single_regime(args, regime)


def add_run_common_args(p):
    p.add_argument("--engine", required=True)
    p.add_argument("--round", type=int, default=1)
    p.add_argument("--host", default="127.0.0.1")
    p.add_argument("--port", type=int, required=True)
    p.add_argument("--status-port", type=int, default=0)
    p.add_argument("--ddl-port", type=int, required=True)
    p.add_argument("--pd", required=True)
    p.add_argument("--meta-helper", required=True)
    p.add_argument("--pid", type=int, default=0)
    p.add_argument("--tikv-pid", type=int, default=0)
    p.add_argument("--pd-pid", type=int, default=0)
    p.add_argument("--ddl-pid", type=int, default=0)
    p.add_argument("--target-cpus", default="")
    p.add_argument("--other-cpus", default="")
    p.add_argument("--log-file", default="")
    p.add_argument("--tables", type=int, required=True)
    p.add_argument("--dbs", type=int, required=True)
    p.add_argument("--cache-mb", type=int, default=512)
    p.add_argument("--hot-tables", type=int, default=16)
    p.add_argument("--rows-per-table", type=int, default=2000)
    p.add_argument("--range-width", type=int, default=50)
    p.add_argument("--readers", type=int, default=8)
    p.add_argument("--warmup-s", type=float, default=3.0)
    p.add_argument("--duration-s", type=int, default=60)
    p.add_argument("--ddl-interval-ms", type=int, default=500)
    p.add_argument("--reload-interval-s", type=float, default=15.0)
    p.add_argument("--cold-warmup-tables", type=int, default=0)
    p.add_argument("--zipf-s", type=float, default=1.05)
    p.add_argument("--restarted-before-regime", action="store_true")
    p.add_argument("--two-phase-cold", action="store_true")
    p.add_argument("--cold-phase-s", type=int, default=0)
    p.add_argument("--steady-duration-s", type=int, default=60)
    p.add_argument("--steady-window-s", type=float, default=10.0)
    p.add_argument("--steady-stable-windows", type=int, default=3)
    p.add_argument("--steady-delta-pp", type=float, default=1.0)
    p.add_argument("--steady-min-lookups", type=int, default=5000)
    p.add_argument("--steady-max-wait-s", type=float, default=180.0)
    p.add_argument(
        "--swap-host-threshold-pages",
        type=int,
        default=DEFAULT_SWAP_HOST_THRESHOLD_PAGES,
        help="Max allowed host /proc/vmstat (pswpin + pswpout) page delta treated as background noise.",
    )
    p.add_argument("--out", default="")


def main():
    p = argparse.ArgumentParser()
    sub = p.add_subparsers(dest="cmd", required=True)

    p_setup = sub.add_parser("setup-data")
    p_setup.add_argument("--host", default="127.0.0.1")
    p_setup.add_argument("--port", type=int, required=True)
    p_setup.add_argument("--hot-tables", type=int, default=16)
    p_setup.add_argument("--rows-per-table", type=int, default=2000)
    p_setup.add_argument("--cache-mb", type=int, default=512)

    p_set_cache = sub.add_parser("set-cache-mb")
    p_set_cache.add_argument("--host", default="127.0.0.1")
    p_set_cache.add_argument("--port", type=int, required=True)
    p_set_cache.add_argument("--cache-mb", type=int, required=True)

    p_ver = sub.add_parser("verify")
    p_ver.add_argument("--engine", required=True)
    p_ver.add_argument("--round", type=int, default=1)
    p_ver.add_argument("--host", default="127.0.0.1")
    p_ver.add_argument("--port", type=int, required=True)
    p_ver.add_argument("--status-port", type=int, default=0)
    p_ver.add_argument("--pid", type=int, default=0)
    p_ver.add_argument("--target-cpus", default="")
    p_ver.add_argument("--other-cpus", default="")
    p_ver.add_argument("--log-file", default="")
    p_ver.add_argument("--startup-ready-ms", type=float, default=None)
    p_ver.add_argument("--tables", type=int, required=True)
    p_ver.add_argument("--dbs", type=int, required=True)
    p_ver.add_argument("--range-width", type=int, default=50)
    p_ver.add_argument("--out", default="")

    p_run = sub.add_parser("run")
    add_run_common_args(p_run)
    p_run.add_argument(
        "--regimes",
        default="baseline_do1,cold_uniform,cold_zipf,steady_point,steady_range,concurrent_ddl,concurrent_reload_ddl",
    )

    p_one = sub.add_parser("run-regime")
    add_run_common_args(p_one)
    p_one.add_argument("--regime", required=True)

    args = p.parse_args()
    if args.cmd == "setup-data":
        cmd_setup_data(args)
    elif args.cmd == "set-cache-mb":
        cmd_set_cache_mb(args)
    elif args.cmd == "verify":
        cmd_verify(args)
    elif args.cmd == "run":
        cmd_run(args)
    elif args.cmd == "run-regime":
        cmd_run_regime(args)


if __name__ == "__main__":
    main()
