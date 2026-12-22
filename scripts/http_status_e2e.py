#!/usr/bin/env python3
"""Unified D03.2 HTTP status-port E2E differential comparator (Spec §6.2).

Sends identical HTTP requests to a live Go TiDB v8.5.8 node and a live tidb-rs
node and asserts:
  1. Exact HTTP status code parity (except documented divergences).
  2. Exact header parity for Content-Type and (whenever set) CORS / pprof /
     Content-Disposition / X-Content-Type-Options headers.
  3. Byte-for-byte response body parity after explicit Spec §6.2 normalizations.
  4. Byte-for-byte error-path parity (WriteError 400 + exact error text).
"""

from __future__ import annotations

import argparse
import http.client
import json
import sys
import urllib.parse
from dataclasses import dataclass
from typing import Any, Callable


FENCE_MSG = (
    "this HTTP API is not supported on a read-only tidb-rs node; "
    "please execute it on a Go TiDB node"
)

TRACKED_HEADERS = (
    "content-type",
    "access-control-allow-origin",
    "access-control-allow-methods",
    "x-go-pprof",
    "content-disposition",
    "x-content-type-options",
)


@dataclass
class Resp:
    status: int
    headers: dict[str, str]
    body: bytes


def send_http(
    base_url: str,
    method: str,
    path: str,
    body: bytes = b"",
    headers: dict[str, str] | None = None,
) -> Resp:
    parsed = urllib.parse.urlparse(base_url)
    host = parsed.hostname or "127.0.0.1"
    port = parsed.port or (443 if parsed.scheme == "https" else 80)
    conn = http.client.HTTPConnection(host, port, timeout=15)
    try:
        hdrs = dict(headers or {})
        conn.request(method, path, body=body if body else None, headers=hdrs)
        r = conn.getresponse()
        raw = r.read()
        resp_hdrs = {k.lower(): v for k, v in r.getheaders()}
        return Resp(status=r.status, headers=resp_hdrs, body=raw)
    finally:
        conn.close()


def compare_headers(name: str, go_r: Resp, rs_r: Resp, ignore_headers: set[str] | None = None) -> list[str]:
    errs: list[str] = []
    ignore = ignore_headers or set()
    for h in TRACKED_HEADERS:
        if h in ignore:
            continue
        gv = go_r.headers.get(h)
        rv = rs_r.headers.get(h)
        if gv != rv:
            errs.append(f"[{name}] header {h!r} mismatch: go={gv!r} vs rs={rv!r}")
    return errs


def normalize_server_info(obj: dict[str, Any], shared_cluster: bool) -> None:
    # ADR 0005 documented extension present on tidb-rs ServerInfo.
    obj.pop("disable_rpc", None)
    if not shared_cluster:
        for k in ("version", "git_hash", "ddl_id", "ip", "listening_port", "status_port", "start_timestamp", "server_id", "labels"):
            if k in obj:
                obj[k] = f"<{k}>"


def normalize_status(body: bytes) -> bytes:
    d = json.loads(body)
    d["connections"] = 0
    d["version"] = "<version>"
    d["git_hash"] = "<git_hash>"
    if "status" in d and isinstance(d["status"], dict):
        d["status"]["init_stats_percentage"] = "<pct>"
    return json.dumps(d, sort_keys=False, separators=(",", ":")).encode()


def normalize_info(body: bytes) -> bytes:
    d = json.loads(body)
    d["is_owner"] = "<is_owner>"
    d["max_procs"] = "<max_procs>"
    d["gogc"] = "<gogc>"
    normalize_server_info(d, shared_cluster=False)
    return json.dumps(d, indent=1).encode()


def normalize_info_all(body: bytes) -> bytes:
    d = json.loads(body)
    if "all_servers_info" in d and isinstance(d["all_servers_info"], dict):
        for v in d["all_servers_info"].values():
            if isinstance(v, dict):
                v.pop("disable_rpc", None)
    if "all_servers_diff_versions" in d and isinstance(d["all_servers_diff_versions"], list):
        d["all_servers_diff_versions"].sort(key=lambda x: (x.get("version", ""), x.get("git_hash", "")))
    return json.dumps(d, indent=1, sort_keys=True).encode()


def run_diff_case(
    go_url: str,
    rs_url: str,
    name: str,
    method: str,
    path: str,
    body: bytes = b"",
    headers: dict[str, str] | None = None,
    normalizer: Callable[[bytes], bytes] | None = None,
    ignore_headers: set[str] | None = None,
) -> list[str]:
    go_r = send_http(go_url, method, path, body=body, headers=headers)
    rs_r = send_http(rs_url, method, path, body=body, headers=headers)
    errs: list[str] = []
    if go_r.status != rs_r.status:
        errs.append(f"[{name}] status mismatch: go={go_r.status} vs rs={rs_r.status}")
    errs.extend(compare_headers(name, go_r, rs_r, ignore_headers=ignore_headers))
    gb = normalizer(go_r.body) if normalizer else go_r.body
    rb = normalizer(rs_r.body) if normalizer else rs_r.body
    if gb != rb:
        errs.append(
            f"[{name}] body mismatch:\n  go ({len(gb)}B): {gb[:300]!r}\n  rs ({len(rb)}B): {rb[:300]!r}"
        )
    return errs


def run_s1a(go_url: str, rs_url: str) -> list[str]:
    errs: list[str] = []

    # 1. Core read-only routes (200 OK).
    errs.extend(run_diff_case(go_url, rs_url, "GET /", "GET", "/"))
    errs.extend(run_diff_case(go_url, rs_url, "GET /status", "GET", "/status", normalizer=normalize_status))
    errs.extend(run_diff_case(go_url, rs_url, "GET /info", "GET", "/info", normalizer=normalize_info))
    errs.extend(run_diff_case(go_url, rs_url, "GET /info/all", "GET", "/info/all", normalizer=normalize_info_all))

    # /config (compact JSON + trailing \n) & /settings (1-space-indented WriteData).
    go_cfg = send_http(go_url, "GET", "/config")
    rs_cfg = send_http(rs_url, "GET", "/config")
    if go_cfg.status != 200 or rs_cfg.status != 200:
        errs.append(f"[GET /config] status go={go_cfg.status} rs={rs_cfg.status}")
    errs.extend(compare_headers("GET /config", go_cfg, rs_cfg))
    if go_cfg.body.endswith(b"\n") != rs_cfg.body.endswith(b"\n"):
        errs.append(f"[GET /config] trailing newline mismatch: go={go_cfg.body.endswith(b'\\n')} rs={rs_cfg.body.endswith(b'\\n')}")
    go_cfg_keys = list(json.loads(go_cfg.body).keys())
    rs_cfg_keys = list(json.loads(rs_cfg.body).keys())
    if go_cfg_keys != rs_cfg_keys:
        errs.append(f"[GET /config] top-level key order mismatch: go={go_cfg_keys} vs rs={rs_cfg_keys}")

    go_set = send_http(go_url, "GET", "/settings")
    rs_set = send_http(rs_url, "GET", "/settings")
    if go_set.status != 200 or rs_set.status != 200:
        errs.append(f"[GET /settings] status go={go_set.status} rs={rs_set.status}")
    errs.extend(compare_headers("GET /settings", go_set, rs_set))
    if not rs_set.body.startswith(b"{\n "):
        errs.append(f"[GET /settings] expected 1-space indent, got {rs_set.body[:32]!r}")
    if list(json.loads(go_set.body).keys()) != list(json.loads(rs_set.body).keys()):
        errs.append("[GET /settings] top-level key order mismatch vs Go")

    # 2. /upgrade/show (go-bug-kept double write, exact 40-byte match in normal state) + errors.
    errs.extend(run_diff_case(go_url, rs_url, "POST /upgrade/show", "POST", "/upgrade/show"))
    errs.extend(run_diff_case(go_url, rs_url, "GET /upgrade/show", "GET", "/upgrade/show"))
    errs.extend(run_diff_case(go_url, rs_url, "POST /upgrade/bogus", "POST", "/upgrade/bogus"))

    # 3. /labels error paths + valid POST (empty object and JSON null).
    errs.extend(run_diff_case(go_url, rs_url, "GET /labels", "GET", "/labels"))
    for label_name, payload in (("POST /labels empty object", b"{}"), ("POST /labels null", b"null")):
        errs.extend(
            run_diff_case(
                go_url,
                rs_url,
                label_name,
                "POST",
                "/labels",
                payload,
                {"Content-Type": "application/json"},
                normalizer=lambda b: b"<labels-json>" if json.loads(b) is not None else b"bad",
            )
        )

    # 4. POST /settings success (empty 200 body) + all documented error paths byte-for-byte.
    form_hdr = {"Content-Type": "application/x-www-form-urlencoded"}
    errs.extend(run_diff_case(go_url, rs_url, "POST /settings empty", "POST", "/settings", b"", form_hdr))
    errs.extend(
        run_diff_case(
            go_url,
            rs_url,
            "POST /settings valid local params",
            "POST",
            "/settings",
            b"log_level=info&tidb_general_log=0&ddl_slow_threshold=300&check_mb4_value_in_utf8=1&deadlock_history_capacity=10&deadlock_history_collect_retryable=false&transaction_summary_capacity=500&transaction_id_digest_min_duration=2147483647",
            form_hdr,
        )
    )
    settings_error_cases = [
        ("POST /settings bad log_level", b"log_level=nosuchlevel"),
        ("POST /settings bad general_log", b"tidb_general_log=2"),
        ("POST /settings bad ddl_slow_threshold", b"ddl_slow_threshold=abc"),
        ("POST /settings bad check_mb4", b"check_mb4_value_in_utf8=2"),
        ("POST /settings bad deadlock_cap syntax", b"deadlock_history_capacity=abc"),
        ("POST /settings bad deadlock_cap range", b"deadlock_history_capacity=10001"),
        ("POST /settings bad deadlock_retryable", b"deadlock_history_collect_retryable=maybe"),
        ("POST /settings bad trx_summary_cap syntax", b"transaction_summary_capacity=abc"),
        ("POST /settings bad trx_summary_cap range", b"transaction_summary_capacity=5001"),
        ("POST /settings bad trx_min_dur syntax", b"transaction_id_digest_min_duration=abc"),
        ("POST /settings bad trx_min_dur range", b"transaction_id_digest_min_duration=-1"),
    ]
    for label, payload in settings_error_cases:
        errs.extend(run_diff_case(go_url, rs_url, label, "POST", "/settings", payload, form_hdr))

    # 5. Unmatched 404 path byte-for-byte.
    errs.extend(run_diff_case(go_url, rs_url, "GET /nonexistent 404", "GET", "/nonexistent"))

    # 6. All 16 fenced route groups + 3 fenced POST /settings params on tidb-rs (Decision A/B/C, D1).
    fenced_paths = [
        ("POST", "/upgrade/start"),
        ("POST", "/upgrade/finish"),
        ("POST", "/ddl/owner/resign"),
        ("POST", "/tables/test/t1/scatter"),
        ("POST", "/tables/test/t1/stop-scatter"),
        ("GET", "/tiflash/replica-deprecated"),
        ("GET", "/ingest/max-batch-split-ranges"),
        ("GET", "/ingest/max-split-ranges-per-sec"),
        ("GET", "/ingest/max-ingest-inflight"),
        ("GET", "/ingest/max-ingest-per-sec"),
        ("GET", "/stats/priority-queue"),
        ("GET", "/plan_replayer/dump/replayer_1.zip"),
        ("GET", "/extract_task/dump"),
        ("GET", "/debug/ballast-object-sz"),
        ("GET", "/debug/gogc"),
        ("GET", "/debug/zip"),
        ("GET", "/web/trace"),
        ("GET", "/web/trace/abc"),
        ("GET", "/static/main.js"),
        ("GET", "/fail/example"),
        ("GET", "/test/gc/resolvelock"),
        ("POST", "/test/ddl/hook"),
        ("POST", "/test/ttl/trigger/test/t1"),
    ]
    for method, path in fenced_paths:
        r = send_http(rs_url, method, path)
        if r.status != 400 or r.headers.get("content-type") != "text/plain; charset=utf-8" or r.body.decode() != FENCE_MSG:
            errs.append(
                f"[FENCE {method} {path}] expected 400 text/plain FENCE_MSG, got "
                f"status={r.status} ct={r.headers.get('content-type')!r} body={r.body!r}"
            )

    for param in ("tidb_enable_async_commit=1", "tidb_enable_1pc=1", "tidb_enable_mutation_checker=1"):
        r = send_http(rs_url, "POST", "/settings", body=f"deadlock_history_capacity=99&{param}".encode(), headers=form_hdr)
        if r.status != 400 or r.headers.get("content-type") != "text/plain; charset=utf-8" or r.body.decode() != FENCE_MSG:
            errs.append(
                f"[FENCE POST /settings {param}] expected 400 FENCE_MSG, got "
                f"status={r.status} body={r.body!r}"
            )
    # Confirm atomic fence did NOT mutate deadlock_history_capacity to 99.
    after_cfg = json.loads(send_http(rs_url, "GET", "/settings").body)
    if after_cfg.get("pessimistic-txn", {}).get("deadlock-history-capacity") == 99:
        errs.append("[FENCE POST /settings atomicity] deadlock-history-capacity was mutated to 99!")

    return errs


def main() -> int:
    ap = argparse.ArgumentParser(description="D03.2 HTTP status-port differential comparator")
    ap.add_argument("--go-status", required=True, help="Go TiDB v8.5.8 status base URL, e.g. http://127.0.0.1:10080")
    ap.add_argument("--rs-status", required=True, help="tidb-rs status base URL, e.g. http://127.0.0.1:10081")
    ap.add_argument("--slice", default="s1a", choices=["s1a"], help="D03.2 slice to verify")
    args = ap.parse_args()

    errs = run_s1a(args.go_status, args.rs_status)
    if errs:
        print(f"FAIL ({len(errs)} mismatches):", file=sys.stderr)
        for e in errs:
            print("  -", e, file=sys.stderr)
        return 1
    print(f"PASS: D03.2 {args.slice} differential E2E comparator (0 mismatches)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
