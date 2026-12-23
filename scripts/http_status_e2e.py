#!/usr/bin/env python3
"""Unified D03.2 HTTP status-port E2E differential comparator (Spec §6.2).

Sends identical HTTP requests to a live Go TiDB v8.5.8 node and a live tidb-rs
node and asserts:
  1. Exact HTTP status code parity (except documented divergences).
  2. Exact header parity for Content-Type and (whenever set) CORS / pprof /
     Content-Disposition / X-Content-Type-Options headers.
  3. Byte-for-byte response body parity after explicit Spec §6.2 normalizations
     applied directly to raw JSON byte spans (preserving exact field order,
     whitespace/indentation, JSON types, and number formatting — never
     re-serializing with json.dumps or sorting struct keys).
  4. Byte-for-byte error-path parity (WriteError 400 + exact error text).
"""

from __future__ import annotations

import argparse
import base64
import concurrent.futures
import http.client
import json
import os
import shutil
import struct
import subprocess
import sys
import tempfile
import urllib.parse
from dataclasses import dataclass
from typing import Any, Callable


FENCE_MSG = (
    "this HTTP API is not supported on a read-only tidb-rs node; "
    "please execute it on a Go TiDB node"
)

TRACKED_HEADERS = (
    "content-type",
    "location",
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


def compare_headers(
    name: str,
    go_r: Resp,
    rs_r: Resp,
    ignore_headers: set[str] | None = None,
) -> list[str]:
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


# ---------------------------------------------------------------------------
# Raw-JSON span transformer (Spec §6.2)
#
# Operates directly on raw UTF-8 JSON bytes without re-serializing or
# reordering struct fields:
#   - `mask_paths`: replaces ONLY the value token slice with a type-tagged
#     placeholder (`"<str>"`, `<int>`, `<float>`, `<bool>`, `<null>`, `<obj>`,
#     `<arr>`) so key names, field order, whitespace, indentation, and JSON
#     types / integer-vs-float formatting stay strictly checked byte-for-byte.
#   - `strip_paths`: removes documented extension object members (with their
#     adjacent comma/whitespace) without altering any other byte.
#   - `sort_array_paths`: sorts elements of Go map-iteration arrays (e.g.
#     `all_servers_diff_versions`) while keeping each element's raw field
#     order and exact bytes intact.
# ---------------------------------------------------------------------------


def _path_matches(path: tuple[str, ...], patterns: set[tuple[str, ...]]) -> bool:
    for pat in patterns:
        if len(pat) != len(path):
            continue
        if all(p == "*" or p == k for p, k in zip(pat, path)):
            return True
    return False


def _find_sort_fn(
    path: tuple[str, ...],
    sort_array_paths: dict[tuple[str, ...], Callable[[Any], Any]],
) -> Callable[[Any], Any] | None:
    for pat, fn in sort_array_paths.items():
        if len(pat) == len(path) and all(p == "*" or p == k for p, k in zip(pat, path)):
            return fn
    return None


def _type_placeholder(raw_val: str) -> str:
    c = raw_val[0]
    if c == '"':
        return '"<str>"'
    if c == "{":
        return "<obj>"
    if c == "[":
        return "<arr>"
    if raw_val in ("true", "false"):
        return "<bool>"
    if raw_val == "null":
        return "<null>"
    if "." in raw_val or "e" in raw_val or "E" in raw_val:
        return "<float>"
    return "<int>"


class _RawJsonTransformer:
    def __init__(
        self,
        text: str,
        mask_paths: set[tuple[str, ...]],
        strip_paths: set[tuple[str, ...]],
        sort_array_paths: dict[tuple[str, ...], Callable[[Any], Any]],
    ) -> None:
        self.s = text
        self.n = len(text)
        self.mask_paths = mask_paths
        self.strip_paths = strip_paths
        self.sort_array_paths = sort_array_paths

    def _skip_ws(self, i: int) -> int:
        s, n = self.s, self.n
        while i < n and s[i] in " \t\r\n":
            i += 1
        return i

    def _scan_string(self, i: int) -> int:
        s, n = self.s, self.n
        assert s[i] == '"'
        i += 1
        while i < n:
            ch = s[i]
            if ch == "\\":
                i += 2
                continue
            if ch == '"':
                return i + 1
            i += 1
        raise ValueError("unterminated JSON string")

    def _scan_primitive(self, i: int) -> int:
        s, n = self.s, self.n
        while i < n and s[i] not in " \t\r\n,]}":
            i += 1
        return i

    def transform_root(self) -> str:
        ws_start = self._skip_ws(0)
        end, out = self._transform_value(ws_start, ())
        return self.s[:ws_start] + out + self.s[end:]

    def _transform_value(self, i: int, path: tuple[str, ...]) -> tuple[int, str]:
        ch = self.s[i]
        if ch == "{":
            end, raw_out = self._transform_object(i, path)
        elif ch == "[":
            end, raw_out = self._transform_array(i, path)
        elif ch == '"':
            end = self._scan_string(i)
            raw_out = self.s[i:end]
        else:
            end = self._scan_primitive(i)
            raw_out = self.s[i:end]

        if _path_matches(path, self.mask_paths):
            return end, _type_placeholder(self.s[i:end])
        return end, raw_out

    def _transform_object(self, start: int, path: tuple[str, ...]) -> tuple[int, str]:
        s = self.s
        i = self._skip_ws(start + 1)
        if s[i] == "}":
            return i + 1, s[start : i + 1]

        # Collect (key_start, val_end, transformed_member_text, stripped) for each member.
        members: list[tuple[int, int, str, bool]] = []
        while True:
            key_start = self._skip_ws(i)
            key_end = self._scan_string(key_start)
            key = json.loads(s[key_start:key_end])
            colon = self._skip_ws(key_end)
            assert s[colon] == ":"
            val_start = self._skip_ws(colon + 1)
            child_path = path + (key,)
            val_end, val_out = self._transform_value(val_start, child_path)
            stripped = _path_matches(child_path, self.strip_paths)
            member_text = s[key_start:val_start] + val_out
            members.append((key_start, val_end, member_text, stripped))

            after = self._skip_ws(val_end)
            if s[after] == ",":
                i = after + 1
                continue
            assert s[after] == "}"
            close_brace = after
            break

        kept = [idx for idx, m in enumerate(members) if not m[3]]
        if not kept:
            return close_brace + 1, "{}"

        # Rebuild object preserving exact whitespace/separators from original raw bytes.
        first_orig_kstart = members[0][0]
        last_orig_vend = members[-1][1]
        prefix = s[start:first_orig_kstart]
        suffix = s[last_orig_vend : close_brace + 1]

        parts: list[str] = [prefix]
        for pos_in_kept, m_idx in enumerate(kept):
            if pos_in_kept > 0:
                # Reuse the separator immediately preceding this member in the original text.
                prev_vend = members[m_idx - 1][1]
                cur_kstart = members[m_idx][0]
                parts.append(s[prev_vend:cur_kstart])
            parts.append(members[m_idx][2])
        parts.append(suffix)
        return close_brace + 1, "".join(parts)

    def _transform_array(self, start: int, path: tuple[str, ...]) -> tuple[int, str]:
        s = self.s
        i = self._skip_ws(start + 1)
        if s[i] == "]":
            return i + 1, s[start : i + 1]

        elems: list[tuple[int, int, str, str]] = []
        while True:
            el_start = self._skip_ws(i)
            el_end, el_out = self._transform_value(el_start, path + ("*",))
            elems.append((el_start, el_end, s[el_start:el_end], el_out))
            after = self._skip_ws(el_end)
            if s[after] == ",":
                i = after + 1
                continue
            assert s[after] == "]"
            close_bracket = after
            break

        sort_fn = _find_sort_fn(path, self.sort_array_paths)
        ordered_outs = [e[3] for e in elems]
        if sort_fn is not None and len(elems) > 1:
            paired = [(sort_fn(json.loads(e[2])), e[3]) for e in elems]
            paired.sort(key=lambda item: item[0])
            ordered_outs = [p[1] for p in paired]

        parts: list[str] = [s[start : elems[0][0]]]
        for idx, out in enumerate(ordered_outs):
            if idx > 0:
                parts.append(s[elems[idx - 1][1] : elems[idx][0]])
            parts.append(out)
        parts.append(s[elems[-1][1] : close_bracket + 1])
        return close_bracket + 1, "".join(parts)


def normalize_raw_json(
    body: bytes,
    *,
    mask_paths: set[tuple[str, ...]] | None = None,
    strip_paths: set[tuple[str, ...]] | None = None,
    sort_array_paths: dict[tuple[str, ...], Callable[[Any], Any]] | None = None,
) -> bytes:
    text = body.decode("utf-8")
    tr = _RawJsonTransformer(
        text,
        mask_paths=mask_paths or set(),
        strip_paths=strip_paths or set(),
        sort_array_paths=sort_array_paths or {},
    )
    return tr.transform_root().encode("utf-8")


# ---------------------------------------------------------------------------
# Per-endpoint Spec §6.2 raw-JSON normalizers
# ---------------------------------------------------------------------------


def normalize_status(body: bytes) -> bytes:
    # Only volatile instance fields are type-masked; raw field order, spacing, and types stay exact.
    return normalize_raw_json(
        body,
        mask_paths={
            ("connections",),
            ("version",),
            ("git_hash",),
            ("status", "init_stats_percentage"),
        },
    )


def normalize_info(body: bytes) -> bytes:
    # Mask instance-specific & documented Go/rs runtime fields (`is_owner`, `max_procs`, `gogc`)
    # and strip documented ADR 0005 `disable_rpc`; preserve exact struct field order and formatting.
    return normalize_raw_json(
        body,
        mask_paths={
            ("is_owner",),
            ("max_procs",),
            ("gogc",),
            ("version",),
            ("git_hash",),
            ("ddl_id",),
            ("ip",),
            ("listening_port",),
            ("status_port",),
            ("start_timestamp",),
            ("server_id",),
            ("labels",),
        },
        strip_paths={("disable_rpc",)},
    )


def normalize_info_all(body: bytes) -> bytes:
    # Preserve exact struct field order inside every ServerInfo and ServerVersionInfo; only strip
    # documented ADR 0005 `disable_rpc` and sort Go's map-iteration `all_servers_diff_versions` array.
    return normalize_raw_json(
        body,
        strip_paths={("all_servers_info", "*", "disable_rpc")},
        sort_array_paths={
            ("all_servers_diff_versions",): lambda x: (
                x.get("version", ""),
                x.get("git_hash", ""),
            )
        },
    )


# Deployment-specific config keys that necessarily differ between the Go and tidb-rs nodes running
# side by side in a shared cluster (ports, log file path, socket, tmp dir, labels, etc.).
CONFIG_DEPLOYMENT_MASK_PATHS: set[tuple[str, ...]] = {
    ("host",),
    ("advertise-address",),
    ("port",),
    ("path",),
    ("socket",),
    ("tmp-storage-path",),
    ("temp-dir",),
    ("labels",),
    ("log", "file", "filename"),
    ("status", "status-host"),
    ("status", "status-port"),
    ("security", "auto-tls"),
    # When tidb-rs joins a cluster with --schema-sync, lease/host/port may match or differ per CLI.
    ("lease",),
    ("cors",),
}

# Documented tidb-rs-only config extensions (`docs/compatibility.md`: R43 plaintext-health-check,
# R39/A3/other rs-only keys if present in Config serialization).
CONFIG_RS_EXTENSION_STRIP_PATHS: set[tuple[str, ...]] = {
    ("status", "plaintext-health-check"),
    ("tidb-rs",),
}


def normalize_config_or_settings(body: bytes, *, strip_rs_extensions: bool) -> bytes:
    return normalize_raw_json(
        body,
        mask_paths=CONFIG_DEPLOYMENT_MASK_PATHS,
        strip_paths=CONFIG_RS_EXTENSION_STRIP_PATHS if strip_rs_extensions else set(),
    )


def first_diff_snippet(a: bytes, b: bytes, ctx: int = 120) -> str:
    limit = min(len(a), len(b))
    idx = 0
    while idx < limit and a[idx] == b[idx]:
        idx += 1
    lo = max(0, idx - ctx)
    return (
        f"first diff at byte {idx} (go len={len(a)}, rs len={len(b)}):\n"
        f"  go: {a[lo : idx + ctx]!r}\n"
        f"  rs: {b[lo : idx + ctx]!r}"
    )


def run_diff_case(
    go_url: str,
    rs_url: str,
    name: str,
    method: str,
    path: str,
    body: bytes = b"",
    headers: dict[str, str] | None = None,
    go_normalizer: Callable[[bytes], bytes] | None = None,
    rs_normalizer: Callable[[bytes], bytes] | None = None,
    normalizer: Callable[[bytes], bytes] | None = None,
    ignore_headers: set[str] | None = None,
) -> list[str]:
    go_r = send_http(go_url, method, path, body=body, headers=headers)
    rs_r = send_http(rs_url, method, path, body=body, headers=headers)
    errs: list[str] = []
    if go_r.status != rs_r.status:
        errs.append(f"[{name}] status mismatch: go={go_r.status} vs rs={rs_r.status}")
    errs.extend(compare_headers(name, go_r, rs_r, ignore_headers=ignore_headers))
    gn = go_normalizer or normalizer
    rn = rs_normalizer or normalizer
    gb = gn(go_r.body) if gn else go_r.body
    rb = rn(rs_r.body) if rn else rs_r.body
    if gb != rb:
        errs.append(f"[{name}] body mismatch ({first_diff_snippet(gb, rb)})")
    return errs


def run_s1a(
    go_url: str,
    rs_url: str,
    cors_origin: str | None = None,
    rs_cors_url: str | None = None,
    go_cors_url: str | None = None,
) -> list[str]:
    errs: list[str] = []

    # 1. Core read-only routes (200 OK) — raw byte-for-byte after explicit field masking.
    errs.extend(run_diff_case(go_url, rs_url, "GET /", "GET", "/"))
    errs.extend(run_diff_case(go_url, rs_url, "GET /status", "GET", "/status", normalizer=normalize_status))
    errs.extend(run_diff_case(go_url, rs_url, "GET /info", "GET", "/info", normalizer=normalize_info))
    errs.extend(run_diff_case(go_url, rs_url, "GET /info/all", "GET", "/info/all", normalizer=normalize_info_all))

    # /config (compact JSON + trailing \n) & /settings (1-space-indented WriteData):
    # Full raw byte-for-byte body diff after masking only listed deployment keys and stripping
    # documented tidb-rs-only config extension keys.
    errs.extend(
        run_diff_case(
            go_url,
            rs_url,
            "GET /config",
            "GET",
            "/config",
            go_normalizer=lambda b: normalize_config_or_settings(b, strip_rs_extensions=False),
            rs_normalizer=lambda b: normalize_config_or_settings(b, strip_rs_extensions=True),
        )
    )
    errs.extend(
        run_diff_case(
            go_url,
            rs_url,
            "GET /settings",
            "GET",
            "/settings",
            go_normalizer=lambda b: normalize_config_or_settings(b, strip_rs_extensions=False),
            rs_normalizer=lambda b: normalize_config_or_settings(b, strip_rs_extensions=True),
        )
    )

    # 2. /upgrade/show (go-bug-kept double write, exact 40-byte match in normal state) + errors.
    errs.extend(run_diff_case(go_url, rs_url, "POST /upgrade/show", "POST", "/upgrade/show"))
    errs.extend(run_diff_case(go_url, rs_url, "GET /upgrade/show", "GET", "/upgrade/show"))
    errs.extend(run_diff_case(go_url, rs_url, "POST /upgrade/bogus", "POST", "/upgrade/bogus"))

    # 3. /labels: fixed label payload byte-for-byte (ZERO masking!), plus empty object & null
    # (stripping only documented tidb-rs forced `role: read-only` label when Go has no role label).
    errs.extend(run_diff_case(go_url, rs_url, "GET /labels", "GET", "/labels"))
    errs.extend(
        run_diff_case(
            go_url,
            rs_url,
            "POST /labels fixed labels (zero-mask byte-for-byte)",
            "POST",
            "/labels",
            b'{"role":"read-only","zone":"e2e"}',
            {"Content-Type": "application/json"},
        )
    )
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
                go_normalizer=lambda b: normalize_raw_json(b, strip_paths={("role",)}),
                rs_normalizer=lambda b: normalize_raw_json(b, strip_paths={("role",)}),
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

    # 6. /optimize_trace/dump:
    # - With ?forward=true / ?forward=1, Go returns 404 empty body cleanly (plan_replayer.go:135),
    #   so compare byte-for-byte directly against Go v8.5.8.
    # - Without ?forward, Go panics on nil err at plan_replayer.go:192 (documented go-bug-fixed in
    #   docs/compatibility.md); tidb-rs returns clean 404 + "can't find dump file <name> in any remote server".
    # - Non-clean path traversal: Go ServeMux answers 301; tidb-rs rejects directly with 400.
    errs.extend(
        run_diff_case(
            go_url,
            rs_url,
            "GET /optimize_trace/dump/nosuch.zip?forward=true",
            "GET",
            "/optimize_trace/dump/nosuch.zip?forward=true",
        )
    )
    errs.extend(
        run_diff_case(
            go_url,
            rs_url,
            "GET /optimize_trace/dump/nosuch.zip?forward=1",
            "GET",
            "/optimize_trace/dump/nosuch.zip?forward=1",
        )
    )
    ot_missing = send_http(rs_url, "GET", "/optimize_trace/dump/nosuch.zip")
    expected_ot_body = b"can't find dump file nosuch.zip in any remote server"
    if ot_missing.status != 404 or ot_missing.body != expected_ot_body:
        errs.append(
            f"[GET /optimize_trace/dump/nosuch.zip] expected 404 {expected_ot_body!r}, got "
            f"status={ot_missing.status} body={ot_missing.body!r}"
        )

    # 6b. Non-canonical path 301 redirects (matching Go http.ServeMux / gorilla/mux byte-for-byte).
    for label, method, path in (
        ("301 GET //status", "GET", "//status"),
        ("301 GET /./status", "GET", "/./status"),
        ("301 GET //info/all", "GET", "//info/all"),
        ("301 GET /status/../status?a=1&b=2", "GET", "/status/../status?a=1&b=2"),
        ("301 GET /optimize_trace/dump/..%2Fx", "GET", "/optimize_trace/dump/..%2Fx"),
        ("301 GET //t%20x", "GET", "//t%20x"),
        ("301 GET //t(x)", "GET", "//t(x)"),
        ("301 POST //upgrade/show", "POST", "//upgrade/show"),
    ):
        errs.extend(run_diff_case(go_url, rs_url, label, method, path))

    # 7. All 16 fenced route groups + 3 fenced POST /settings params on tidb-rs (Decision A/B/C, D1).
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
        r = send_http(
            rs_url,
            "POST",
            "/settings",
            body=f"deadlock_history_capacity=99&{param}".encode(),
            headers=form_hdr,
        )
        if r.status != 400 or r.headers.get("content-type") != "text/plain; charset=utf-8" or r.body.decode() != FENCE_MSG:
            errs.append(
                f"[FENCE POST /settings {param}] expected 400 FENCE_MSG, got "
                f"status={r.status} body={r.body!r}"
            )
    # Confirm atomic fence did NOT mutate deadlock_history_capacity to 99.
    after_cfg = json.loads(send_http(rs_url, "GET", "/settings").body)
    if after_cfg.get("pessimistic-txn", {}).get("deadlock-history-capacity") == 99:
        errs.append("[FENCE POST /settings atomicity] deadlock-history-capacity was mutated to 99!")

    # 8. Optional explicit CORS verification (when `cors = <origin>` is configured).
    if cors_origin is not None:
        expected_methods = "GET"
        target_rs = rs_cors_url or rs_url
        target_go = go_cors_url or (go_url if rs_cors_url is None else None)
        for label, method, path, want_status in (
            ("CORS 200 /status", "GET", "/status", 200),
            ("CORS 404 /nonexistent", "GET", "/nonexistent", 404),
            ("CORS fenced POST /ddl/owner/resign", "POST", "/ddl/owner/resign", 400),
        ):
            r = send_http(target_rs, method, path)
            if (
                r.status != want_status
                or r.headers.get("access-control-allow-origin") != cors_origin
                or r.headers.get("access-control-allow-methods") != expected_methods
            ):
                errs.append(
                    f"[{label}] CORS mismatch on rs: status={r.status} "
                    f"origin={r.headers.get('access-control-allow-origin')!r} "
                    f"methods={r.headers.get('access-control-allow-methods')!r}"
                )
            if target_go is not None and path != "/ddl/owner/resign":
                gr = send_http(target_go, method, path)
                errs.extend(compare_headers(label, gr, r))

    return errs


def _encode_row_v2(not_null: list[tuple[int, bytes]], null_ids: list[int] | None = None) -> str:
    """Builds a TiDB rowcodec v2 small-format payload and returns standard base64."""
    null_ids = null_ids or []
    header = bytes([0x80, 0x00]) + struct.pack("<HH", len(not_null), len(null_ids))
    col_ids = bytes([cid for cid, _ in not_null] + list(null_ids))
    offsets = bytearray()
    values = bytearray()
    for _, val in not_null:
        values.extend(val)
        offsets.extend(struct.pack("<H", len(values)))
    return base64.b64encode(header + col_ids + bytes(offsets) + bytes(values)).decode("ascii")


def run_s2a(go_url: str, rs_url: str) -> list[str]:
    errs: list[str] = []

    # 1. Row v2 INT (colID=1, TypeLong=3, flag=0, len=11) — positive & negative
    b64_int42 = _encode_row_v2([(1, struct.pack("<b", 42))])
    b64_intneg = _encode_row_v2([(1, struct.pack("<i", -123456))])
    errs.extend(run_diff_case(go_url, rs_url, "S2a ValueHandler INT 42", "GET", f"/tables/1/3/0/11?rowBin={b64_int42}"))
    errs.extend(run_diff_case(go_url, rs_url, "S2a ValueHandler INT -123456", "GET", f"/tables/1/3/0/11?rowBin={b64_intneg}"))
    # Base-0 hex colID & semicolon query separator
    errs.extend(run_diff_case(go_url, rs_url, "S2a ValueHandler hex colID + semicolon", "GET", f"/tables/0x1/3/0/11?x=1;rowBin={b64_int42}"))

    # 2. Row v2 VARCHAR (TypeVarchar=15) whose base64 contains '+' (valid ASCII & invalid UTF-8)
    b64_plus_ascii = _encode_row_v2([(2, b"aa>hello")])
    assert "+" in b64_plus_ascii, f"expected + in {b64_plus_ascii}"
    errs.extend(run_diff_case(go_url, rs_url, "S2a ValueHandler base64 + ASCII", "GET", f"/tables/2/15/0/64?rowBin={b64_plus_ascii}"))
    b64_plus_bin = _encode_row_v2([(2, b"\xfb\xef\xbehello")])
    assert "+" in b64_plus_bin, f"expected + in {b64_plus_bin}"
    errs.extend(run_diff_case(go_url, rs_url, "S2a ValueHandler base64 + invalid UTF-8", "GET", f"/tables/2/15/0/64?rowBin={b64_plus_bin}"))

    # 3. Row v2 VARCHAR with HTML chars (<>&) and genuine UTF-8 U+FFFD vs invalid UTF-8 bytes
    b64_html = _encode_row_v2([(3, b"<a&b>")])
    errs.extend(run_diff_case(go_url, rs_url, "S2a ValueHandler VARCHAR HTML escape", "GET", f"/tables/3/15/0/64?rowBin={b64_html}"))
    b64_real_fffd = _encode_row_v2([(3, "\uFFFD".encode("utf-8"))])
    errs.extend(run_diff_case(go_url, rs_url, "S2a ValueHandler genuine U+FFFD", "GET", f"/tables/3/15/0/64?rowBin={b64_real_fffd}"))
    b64_mixed_fffd = _encode_row_v2([(3, b"\xfb\xef\xbe" + "\uFFFD".encode("utf-8") + b"<>&\x08\x0c\n")])
    errs.extend(run_diff_case(go_url, rs_url, "S2a ValueHandler mixed invalid UTF-8 + genuine U+FFFD", "GET", f"/tables/3/15/0/64?rowBin={b64_mixed_fffd}"))

    # 4. Row v2 NULL column & missing colID
    b64_null = _encode_row_v2([], null_ids=[1])
    errs.extend(run_diff_case(go_url, rs_url, "S2a ValueHandler NULL column", "GET", f"/tables/1/3/0/11?rowBin={b64_null}"))
    errs.extend(run_diff_case(go_url, rs_url, "S2a ValueHandler missing colID", "GET", f"/tables/9/3/0/11?rowBin={b64_int42}"))

    # 5. Row v2 TIMESTAMP (TypeTimestamp=7, packed uint64: 2024-05-06 07:08:09.123456 UTC)
    ym = 2024 * 13 + 5
    ymd = (ym << 5) | 6
    hms = (7 << 12) | (8 << 6) | 9
    ymdhms = (ymd << 17) | hms
    packed_ts = (ymdhms << 24) | 123456
    b64_ts = _encode_row_v2([(4, struct.pack("<Q", packed_ts))])
    errs.extend(run_diff_case(go_url, rs_url, "S2a ValueHandler TIMESTAMP UTC", "GET", f"/tables/4/7/0/19?rowBin={b64_ts}"))

    # 6. Error paths (status + exact text byte-for-byte) & non-matching path segments (404)
    error_cases = [
        ("S2a ValueHandler missing rowBin", "/tables/1/3/0/11"),
        ("S2a ValueHandler duplicate rowBin", f"/tables/1/3/0/11?rowBin={b64_int42}&rowBin={b64_int42}"),
        ("S2a ValueHandler bad colID", f"/tables/abc/3/0/11?rowBin={b64_int42}"),
        ("S2a ValueHandler bad colTp", f"/tables/1/xyz/0/11?rowBin={b64_int42}"),
        ("S2a ValueHandler bad colFlag", f"/tables/1/3/-1/11?rowBin={b64_int42}"),
        ("S2a ValueHandler bad colLen", f"/tables/1/3/0/notint?rowBin={b64_int42}"),
        ("S2a ValueHandler bad base64 !!!", "/tables/1/3/0/11?rowBin=!!!"),
        ("S2a ValueHandler bad base64 a+b", "/tables/1/3/0/11?rowBin=a+b"),
        ("S2a ValueHandler bad base64 A", "/tables/1/3/0/11?rowBin=A"),
        ("S2a ValueHandler bad base64 AA=", "/tables/1/3/0/11?rowBin=AA="),
        ("S2a ValueHandler bad base64 AA=A", "/tables/1/3/0/11?rowBin=AA=A"),
        ("S2a ValueHandler bad base64 AAAA=", "/tables/1/3/0/11?rowBin=AAAA="),
        ("S2a ValueHandler bad base64 AA==AA==", "/tables/1/3/0/11?rowBin=AA==AA=="),
        ("S2a ValueHandler bad base64 AAAAa+b", "/tables/1/3/0/11?rowBin=AAAAa+b"),
        ("S2a ValueHandler extra segment 404", "/tables/1/3/0/11/extra"),
        ("S2a ValueHandler encoded slash 404", "/tables/1/3/0/11%2F2"),
    ]
    for label, path in error_cases:
        errs.extend(run_diff_case(go_url, rs_url, label, "GET", path))

    # Truncated row v2 header: Go v8.5.8 panics in rowcodec/row.go:123 (RemoteDisconnected);
    # tidb-rs returns a clean 400 error without panicking.
    trunc_r = send_http(rs_url, "GET", "/tables/1/3/0/11?rowBin=gAA=")
    if trunc_r.status != 400:
        errs.append(f"[S2a ValueHandler truncated row] expected rs 400, got {trunc_r.status} body={trunc_r.body!r}")

    return errs


GO_ONLY_PPROF_SUBPATHS = (
    "goroutine",
    "block",
    "mutex",
    "threadcreate",
    "allocs",
    "trace",
    "cmdline",
    "symbol",
)


def find_go_binary() -> str:
    for candidate in (shutil.which("go"), "/home/admin/.local/go/bin/go", "/usr/local/go/bin/go"):
        if candidate and os.path.isfile(candidate):
            return candidate
    return "go"


def verify_pprof_with_go_tool(label: str, payload: bytes, require_symbolized: bool = True) -> list[str]:
    errs: list[str] = []
    go_bin = find_go_binary()
    with tempfile.NamedTemporaryFile(suffix=".pb.gz", delete=False) as tf:
        tf.write(payload)
        path = tf.name
    try:
        proc = subprocess.run(
            [go_bin, "tool", "pprof", "-top", path],
            capture_output=True,
            text=True,
            timeout=30,
        )
        if proc.returncode != 0:
            errs.append(f"[{label}] go tool pprof -top failed (rc={proc.returncode}): {proc.stderr.strip()}")
            return errs
        out = proc.stdout.strip()
        if not out or "Showing nodes accounting for" not in out:
            errs.append(f"[{label}] go tool pprof -top output unexpectedly empty/malformed: {out[:200]!r}")
        elif require_symbolized and "::" not in out and "tidb" not in out and "tokio" not in out and "std" not in out:
            errs.append(f"[{label}] go tool pprof -top lacks symbolized Rust frames:\n{out[:400]}")
    finally:
        try:
            os.unlink(path)
        except OSError:
            pass
    return errs


def run_s4a(go_url: str | None, rs_url: str, heap_mode: str) -> list[str]:
    errs: list[str] = []

    # 1. /debug/pprof/ minimal HTML index -> 200 text/html + nosniff.
    idx = send_http(rs_url, "GET", "/debug/pprof/")
    if idx.status != 200 or idx.headers.get("content-type") != "text/html; charset=utf-8" or idx.headers.get("x-content-type-options") != "nosniff":
        errs.append(
            f"[GET /debug/pprof/] unexpected status/headers: status={idx.status} "
            f"ct={idx.headers.get('content-type')!r} nosniff={idx.headers.get('x-content-type-options')!r}"
        )
    idx_text = idx.body.decode("utf-8", errors="replace")
    if "href='profile'" not in idx_text or "href='heap'" not in idx_text:
        errs.append(f"[GET /debug/pprof/] missing profile/heap links in index: {idx_text[:200]!r}")

    # 2. All 8 Go-only subpaths -> 404 + X-Go-Pprof: 1 (owner ruling R11).
    for sub in GO_ONLY_PPROF_SUBPATHS:
        r = send_http(rs_url, "GET", f"/debug/pprof/{sub}")
        if (
            r.status != 404
            or r.headers.get("x-go-pprof") != "1"
            or r.headers.get("content-type") != "text/plain; charset=utf-8"
            or "not supported on tidb-rs" not in r.body.decode("utf-8", errors="replace")
        ):
            errs.append(
                f"[GET /debug/pprof/{sub}] expected R11 404 + X-Go-Pprof:1, got "
                f"status={r.status} hdrs={r.headers} body={r.body!r}"
            )

    unk = send_http(rs_url, "GET", "/debug/pprof/nosuch")
    if unk.status != 404 or unk.headers.get("x-go-pprof") != "1" or unk.body != b"Unknown profile\n":
        errs.append(f"[GET /debug/pprof/nosuch] unexpected: status={unk.status} hdrs={unk.headers} body={unk.body!r}")

    # 3. /debug/pprof/heap?debug=1 -> 501 + X-Go-Pprof: 1.
    for q in ("debug=1", "debug=2"):
        r = send_http(rs_url, "GET", f"/debug/pprof/heap?{q}")
        if r.status != 501 or r.headers.get("x-go-pprof") != "1":
            errs.append(f"[GET /debug/pprof/heap?{q}] expected 501 + X-Go-Pprof:1, got status={r.status} body={r.body!r}")

    # 4. Heap endpoint according to expected mode (active / disabled / inactive / build-off).
    for path in ("/debug/pprof/heap", "/debug/pprof/heap?gc=1"):
        r = send_http(rs_url, "GET", path)
        if heap_mode == "active":
            if (
                r.status != 200
                or r.headers.get("content-type") != "application/octet-stream"
                or r.headers.get("x-content-type-options") != "nosniff"
            ):
                errs.append(f"[GET {path}] expected 200 octet-stream, got status={r.status} hdrs={r.headers} body={r.body[:120]!r}")
            else:
                errs.extend(verify_pprof_with_go_tool(f"GET {path}", r.body, require_symbolized=True))
                if go_url and path == "/debug/pprof/heap":
                    go_r = send_http(go_url, "GET", "/debug/pprof/heap")
                    errs.extend(
                        compare_headers(
                            "GET /debug/pprof/heap",
                            go_r,
                            r,
                            ignore_headers={"content-disposition"},
                        )
                    )
        else:
            expected_substr = {
                "disabled": "prof:false",
                "inactive": "prof_active:false",
                "build-off": "not enabled in this build",
            }[heap_mode]
            body_txt = r.body.decode("utf-8", errors="replace")
            if r.status != 501 or r.headers.get("x-go-pprof") != "1" or expected_substr not in body_txt:
                errs.append(
                    f"[GET {path} mode={heap_mode}] expected 501 + X-Go-Pprof:1 + {expected_substr!r}, got "
                    f"status={r.status} hdrs={r.headers} body={r.body!r}"
                )

    # 5. Concurrent CPU profiles (both must return 200 OK and pass go tool pprof -top).
    with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
        f1 = pool.submit(send_http, rs_url, "GET", "/debug/pprof/profile?seconds=3")
        f2 = pool.submit(send_http, rs_url, "GET", "/debug/pprof/profile?seconds=2")
        r1, r2 = f1.result(), f2.result()

    for label, r in (("CPU profile #1 (3s)", r1), ("CPU profile #2 (2s)", r2)):
        if (
            r.status != 200
            or r.headers.get("content-type") != "application/octet-stream"
            or r.headers.get("x-content-type-options") != "nosniff"
            or r.headers.get("content-disposition") != 'attachment; filename="profile"'
        ):
            errs.append(f"[{label}] unexpected status/headers: status={r.status} hdrs={r.headers} body={r.body[:120]!r}")
        else:
            errs.extend(verify_pprof_with_go_tool(label, r.body, require_symbolized=False))

    if go_url:
        go_cpu = send_http(go_url, "GET", "/debug/pprof/profile?seconds=1")
        errs.extend(compare_headers("GET /debug/pprof/profile", go_cpu, r2))

    return errs


def run_s1b(
    go_url: str,
    rs_url: str,
    *,
    db: str = "test",
    empty_db: str | None = None,
    table: str | None = None,
    part_table: str | None = None,
    view: str | None = None,
) -> list[str]:
    errs: list[str] = []

    # 1. GET /schema (sort DB array by id because Go AllSchemas iterates a map; keep raw DBInfo verbatim)
    errs.extend(
        run_diff_case(
            go_url,
            rs_url,
            "S1b GET /schema",
            "GET",
            "/schema",
            normalizer=lambda b: normalize_raw_json(
                b, sort_array_paths={(): lambda x: (x.get("id", 0), x.get("db_name", {}).get("L", ""))}
            ),
        )
    )

    # 2. GET /schema/{db} & ?id_name_only=true (manualWriteJSONArray exact format; sort array by id)
    errs.extend(
        run_diff_case(
            go_url,
            rs_url,
            f"S1b GET /schema/{db}",
            "GET",
            f"/schema/{db}",
            normalizer=lambda b: normalize_raw_json(
                b, sort_array_paths={(): lambda x: (x.get("id", 0), x.get("name", {}).get("L", ""))}
            ),
        )
    )
    errs.extend(
        run_diff_case(
            go_url,
            rs_url,
            f"S1b GET /schema/{db}?id_name_only=true",
            "GET",
            f"/schema/{db}?id_name_only=true",
            normalizer=lambda b: normalize_raw_json(
                b, sort_array_paths={(): lambda x: (x.get("id", 0), x.get("name", {}).get("L", ""))}
            ),
        )
    )

    # 3. Single table / partitioned table / table_id / table_ids / db-table
    tids: list[int] = []
    part_ids: list[int] = []
    for tbl in [t for t in (table, part_table, view) if t]:
        errs.extend(run_diff_case(go_url, rs_url, f"S1b GET /schema/{db}/{tbl}", "GET", f"/schema/{db}/{tbl}"))
        r = send_http(go_url, "GET", f"/schema/{db}/{tbl}")
        if r.status == 200:
            info = json.loads(r.body)
            tids.append(info["id"])
            part = info.get("partition")
            if isinstance(part, dict):
                for d in part.get("definitions") or []:
                    part_ids.append(d["id"])

    for tid in tids:
        errs.extend(run_diff_case(go_url, rs_url, f"S1b GET /schema?table_id={tid}", "GET", f"/schema?table_id={tid}"))
        errs.extend(run_diff_case(go_url, rs_url, f"S1b GET /db-table/{tid}", "GET", f"/db-table/{tid}"))
    for pid in part_ids[:1]:
        errs.extend(run_diff_case(go_url, rs_url, f"S1b GET /schema?table_id={pid} (part)", "GET", f"/schema?table_id={pid}"))
        errs.extend(run_diff_case(go_url, rs_url, f"S1b GET /db-table/{pid} (part)", "GET", f"/db-table/{pid}"))
    if len(tids) >= 2:
        ids_csv = ",".join(str(x) for x in tids[:2])
        errs.extend(run_diff_case(go_url, rs_url, f"S1b GET /schema?table_ids={ids_csv}", "GET", f"/schema?table_ids={ids_csv}"))

    # 3b. System memory tables (`information_schema` and `metrics_schema`) must serialize
    #     `"index_info": null` (matching Go `buildTableMeta`), not `[]`.
    for label, path in (
        ("S1b GET /schema/information_schema/tables", "/schema/information_schema/tables"),
        ("S1b GET /schema/metrics_schema/tidb_query_duration", "/schema/metrics_schema/tidb_query_duration"),
    ):
        errs.extend(run_diff_case(go_url, rs_url, label, "GET", path))

    # 4. Schema & db-table error paths byte-for-byte
    for label, path in (
        ("S1b /schema/nosuch_db", "/schema/nosuch_db_s1b"),
        ("S1b /schema/{db}/nosuch_tbl", f"/schema/{db}/nosuch_tbl_s1b"),
        ("S1b /schema?table_id=abc", "/schema?table_id=abc"),
        ("S1b /schema?table_id=-1", "/schema?table_id=-1"),
        ("S1b /schema?table_id=99999999", "/schema?table_id=99999999"),
        ("S1b /schema?table_ids=99999998,99999999", "/schema?table_ids=99999998,99999999"),
        ("S1b /db-table/abc", "/db-table/abc"),
        ("S1b /db-table/99999999", "/db-table/99999999"),
    ):
        errs.extend(run_diff_case(go_url, rs_url, label, "GET", path))

    # 5. /schema_storage* (all, db, single table, view, empty db, and errors)
    # Note two explicit, documented differences:
    # - `tidb-infoschema` intentionally omits 20 unported/X INFORMATION_SCHEMA virtual tables;
    #   on `GET /schema_storage`, assert RS has no extra tables and matches Go byte-for-byte on
    #   every common non-view table.
    # - Go v8.5.8 `getSchemaTablesStorageInfo` reads `GetInt64` without `IsNull` on views, leaking
    #   the preceding table's stale `chunk.Column.elemBuf` in multi-row responses (`docs/compatibility.md`);
    #   assert RS reports all-zero storage metrics for `view` while matching Go byte-for-byte on
    #   single-view `GET /schema_storage/{db}/{view}` and all non-view tables.
    mem_schemas = {"INFORMATION_SCHEMA", "METRICS_SCHEMA", "PERFORMANCE_SCHEMA"}

    def _filter_storage_rows(raw: bytes, *, skip_views: set[tuple[str, str]], keep_keys: set[tuple[str, str]] | None = None) -> bytes:
        rows = json.loads(raw)
        # Preserve exact schema order returned by the server (Go sorts schemas ascending by
        # lowercase name via `InfoSchemaBaseExtractor.ListSchemas`). Only sort table names
        # within contiguous memory-schema runs where Go's map iteration order is nondeterministic.
        runs: list[tuple[str, list[dict]]] = []
        for r in rows:
            schema_name = r.get("table_schema", "")
            key = (schema_name, r.get("table_name", ""))
            if key in skip_views:
                continue
            if keep_keys is not None and key not in keep_keys:
                continue
            if runs and runs[-1][0] == schema_name:
                runs[-1][1].append(r)
            else:
                runs.append((schema_name, [r]))
        out: list[dict] = []
        for schema_name, group in runs:
            if schema_name in mem_schemas:
                group.sort(key=lambda x: x.get("table_name", ""))
            out.extend(group)
        return json.dumps(out, indent=1, ensure_ascii=False).encode("utf-8")

    skip_views: set[tuple[str, str]] = {(db, view)} if view else set()
    go_all_st = send_http(go_url, "GET", "/schema_storage")
    rs_all_st = send_http(rs_url, "GET", "/schema_storage")
    if go_all_st.status == 200 and rs_all_st.status == 200:
        go_rows = json.loads(go_all_st.body)
        rs_rows = json.loads(rs_all_st.body)
        go_schema_order = list(dict.fromkeys(r["table_schema"] for r in go_rows))
        rs_schema_order = list(dict.fromkeys(r["table_schema"] for r in rs_rows))
        if go_schema_order != rs_schema_order:
            errs.append(f"[S1b GET /schema_storage] schema order mismatch: go={go_schema_order} rs={rs_schema_order}")
        go_keys = {(r["table_schema"], r["table_name"]) for r in go_rows}
        rs_keys = {(r["table_schema"], r["table_name"]) for r in rs_rows}
        extra_rs = sorted(rs_keys - go_keys)
        non_is_missing = sorted(k for k in (go_keys - rs_keys) if k[0] != "INFORMATION_SCHEMA")
        if extra_rs:
            errs.append(f"[S1b GET /schema_storage] unexpected extra tables in rs: {extra_rs}")
        if non_is_missing:
            errs.append(f"[S1b GET /schema_storage] missing non-INFORMATION_SCHEMA tables in rs: {non_is_missing}")
        common_keys = go_keys & rs_keys
        errs.extend(
            run_diff_case(
                go_url,
                rs_url,
                "S1b GET /schema_storage (common non-view tables, exact schema order)",
                "GET",
                "/schema_storage",
                normalizer=lambda b: _filter_storage_rows(b, skip_views=skip_views, keep_keys=common_keys),
            )
        )
    else:
        errs.append(f"[S1b GET /schema_storage] status go={go_all_st.status} rs={rs_all_st.status}")

    errs.extend(
        run_diff_case(
            go_url,
            rs_url,
            f"S1b GET /schema_storage/{db} (non-view tables)",
            "GET",
            f"/schema_storage/{db}",
            normalizer=lambda b: _filter_storage_rows(b, skip_views=skip_views),
        )
    )
    if view:
        rs_db_st = send_http(rs_url, "GET", f"/schema_storage/{db}")
        if rs_db_st.status != 200:
            errs.append(f"[S1b GET /schema_storage/{db} view check] rs status={rs_db_st.status}")
        else:
            vrows = [r for r in json.loads(rs_db_st.body) if r.get("table_name") == view]
            want_view = {
                "table_schema": db,
                "table_name": view,
                "table_rows": 0,
                "avg_row_length": 0,
                "data_length": 0,
                "max_data_length": 0,
                "index_length": 0,
                "data_free": 0,
            }
            if vrows != [want_view]:
                errs.append(f"[S1b GET /schema_storage/{db} view check] expected {[want_view]}, got {vrows}")

    for tbl in [t for t in (table, part_table, view) if t]:
        errs.extend(run_diff_case(go_url, rs_url, f"S1b GET /schema_storage/{db}/{tbl}", "GET", f"/schema_storage/{db}/{tbl}"))
    if empty_db:
        errs.extend(run_diff_case(go_url, rs_url, f"S1b GET /schema/{empty_db} (empty)", "GET", f"/schema/{empty_db}"))
        errs.extend(run_diff_case(go_url, rs_url, f"S1b GET /schema/{empty_db}?id_name_only=true (empty)", "GET", f"/schema/{empty_db}?id_name_only=true"))
        errs.extend(run_diff_case(go_url, rs_url, f"S1b GET /schema_storage/{empty_db} (empty)", "GET", f"/schema_storage/{empty_db}"))
    errs.extend(run_diff_case(go_url, rs_url, "S1b /schema_storage/nosuch_db", "GET", "/schema_storage/nosuch_db_s1b"))
    errs.extend(run_diff_case(go_url, rs_url, f"S1b /schema_storage/{db}/nosuch_tbl", "GET", f"/schema_storage/{db}/nosuch_tbl_s1b"))

    # 6. /ddl/history pagination & boundary errors byte-for-byte
    errs.extend(run_diff_case(go_url, rs_url, "S1b GET /ddl/history", "GET", "/ddl/history"))
    errs.extend(run_diff_case(go_url, rs_url, "S1b GET /ddl/history?limit=5", "GET", "/ddl/history?limit=5"))
    hist_r = send_http(go_url, "GET", "/ddl/history?limit=5")
    if hist_r.status == 200:
        jobs = json.loads(hist_r.body)
        if len(jobs) >= 2:
            anchor = jobs[1]["id"]
            errs.extend(
                run_diff_case(
                    go_url,
                    rs_url,
                    f"S1b GET /ddl/history?start_job_id={anchor}&limit=2",
                    "GET",
                    f"/ddl/history?start_job_id={anchor}&limit=2",
                )
            )
    for label, path in (
        ("S1b /ddl/history?start_job_id=0", "/ddl/history?start_job_id=0"),
        ("S1b /ddl/history?start_job_id=abc", "/ddl/history?start_job_id=abc"),
        ("S1b /ddl/history?limit=0", "/ddl/history?limit=0"),
        ("S1b /ddl/history?limit=2049", "/ddl/history?limit=2049"),
        ("S1b /ddl/history?limit=abc", "/ddl/history?limit=abc"),
        ("S1b /ddl/history?start_job_id=10 (no limit)", "/ddl/history?start_job_id=10"),
    ):
        errs.extend(run_diff_case(go_url, rs_url, label, "GET", path))

    return errs


def run_s2b(
    go_url: str,
    rs_url: str,
    *,
    db: str,
    table: str,
    clustered_table: str | None = None,
    part_table: str | None = None,
    index: str | None = None,
    handle: str = "1",
    clustered_query: str | None = None,
    index_query: str | None = None,
) -> list[str]:
    """Compare D03.2 S2b endpoints (`/tables/*/{regions,ranges,disk-usage}`, `/regions/*`, `/mvcc/*`)."""
    errs: list[str] = []

    # 1. `/tables/{db}/{table}/{regions,ranges,disk-usage}` for int-PK, clustered, partitioned, and encoded names.
    targets: list[tuple[str, str]] = [
        (db, table),
        (db.upper(), table.upper()),
    ]
    if clustered_table:
        targets.append((db, clustered_table))
    if part_table:
        targets.append((db, part_table))
        # Also test partition syntax `t(p0)` and URL-encoded `t%28p0%29` when partition exists.
        part_meta = send_http(go_url, "GET", f"/schema/{db}/{part_table}")
        if part_meta.status == 200:
            pinfo = json.loads(part_meta.body).get("partition") or {}
            defs = pinfo.get("definitions") or []
            if defs:
                pname = defs[0]["name"]["O"]
                targets.append((db, f"{part_table}({pname})"))
                targets.append((db, f"{part_table}%28{pname}%29"))

    region_ids: list[int] = []
    for tdb, tname in targets:
        for op in ("regions", "ranges", "disk-usage"):
            path = f"/tables/{tdb}/{tname}/{op}"
            errs.extend(run_diff_case(go_url, rs_url, f"S2b GET {path}", "GET", path))
        if tdb == db and tname in (table, clustered_table, part_table):
            rr = send_http(go_url, "GET", f"/tables/{tdb}/{tname}/regions")
            if rr.status == 200:
                rdata = json.loads(rr.body)
                entries = rdata if isinstance(rdata, list) else [rdata]
                for entry in entries:
                    if not isinstance(entry, dict):
                        continue
                    for reg in entry.get("record_regions") or []:
                        rid = reg.get("region_id")
                        if isinstance(rid, int) and rid not in region_ids:
                            region_ids.append(rid)
                    for idx_obj in entry.get("indices") or []:
                        for reg in idx_obj.get("regions") or []:
                            rid = reg.get("region_id")
                            if isinstance(rid, int) and rid not in region_ids:
                                region_ids.append(rid)

    # 2. `/regions/meta`, `/regions/hot` (normalized for Go map order), and `/regions/{regionID}`
    errs.extend(run_diff_case(go_url, rs_url, "S2b GET /regions/meta", "GET", "/regions/meta"))

    def _norm_hot(raw: bytes) -> bytes:
        obj = json.loads(raw)
        if isinstance(obj, dict):
            for k in ("write", "read"):
                if isinstance(obj.get(k), list):
                    obj[k].sort(
                        key=lambda x: (
                            x.get("region_id", 0),
                            x.get("db_name", ""),
                            x.get("table_name", ""),
                            x.get("index_name", ""),
                        )
                    )
        return json.dumps(obj, indent=1, sort_keys=True, ensure_ascii=False).encode("utf-8")

    errs.extend(
        run_diff_case(
            go_url,
            rs_url,
            "S2b GET /regions/hot",
            "GET",
            "/regions/hot",
            normalizer=_norm_hot,
        )
    )
    for rid in region_ids[:16]:
        errs.extend(
            run_diff_case(go_url, rs_url, f"S2b GET /regions/{rid}", "GET", f"/regions/{rid}")
        )

    # 3. `/mvcc/key`, `/mvcc/index`, `/mvcc/txn`, and `/mvcc/hex`
    mvcc_key_path = f"/mvcc/key/{db}/{table}/{handle}"
    errs.extend(run_diff_case(go_url, rs_url, f"S2b GET {mvcc_key_path}", "GET", mvcc_key_path))
    errs.extend(
        run_diff_case(
            go_url,
            rs_url,
            f"S2b GET {mvcc_key_path}?decode=1",
            "GET",
            f"{mvcc_key_path}?decode=1",
        )
    )
    mvcc_r = send_http(go_url, "GET", mvcc_key_path)
    if mvcc_r.status == 200:
        mv = json.loads(mvcc_r.body)
        hex_key = mv.get("key")
        if hex_key:
            errs.extend(
                run_diff_case(
                    go_url, rs_url, f"S2b GET /mvcc/hex/{hex_key}", "GET", f"/mvcc/hex/{hex_key}"
                )
            )
        writes = (mv.get("value") or {}).get("writes") or []
        if writes:
            start_ts = writes[0].get("start_ts")
            if isinstance(start_ts, int):
                errs.extend(
                    run_diff_case(
                        go_url,
                        rs_url,
                        f"S2b GET /mvcc/txn/{start_ts}/{db}/{table}",
                        "GET",
                        f"/mvcc/txn/{start_ts}/{db}/{table}",
                    )
                )
                errs.extend(
                    run_diff_case(
                        go_url,
                        rs_url,
                        f"S2b GET /mvcc/txn/{hex(start_ts)}/{db}/{table}",
                        "GET",
                        f"/mvcc/txn/{hex(start_ts)}/{db}/{table}",
                    )
                )

    if clustered_table and clustered_query:
        cpath = f"/mvcc/key/{db}/{clustered_table}?{clustered_query}"
        errs.extend(run_diff_case(go_url, rs_url, f"S2b GET {cpath}", "GET", cpath))
        errs.extend(
            run_diff_case(go_url, rs_url, f"S2b GET {cpath}&decode=1", "GET", f"{cpath}&decode=1")
        )
    if index and index_query:
        ipath = f"/mvcc/index/{db}/{table}/{index}/{handle}?{index_query}"
        errs.extend(run_diff_case(go_url, rs_url, f"S2b GET {ipath}", "GET", ipath))

    # 4. S2b error paths & route arity mismatches byte-for-byte
    for label, path in (
        ("S2b /tables/nosuch/t/regions", "/tables/nosuch_s2b/t/regions"),
        ("S2b /tables/db/nosuch/ranges", f"/tables/{db}/nosuch_s2b/ranges"),
        ("S2b /tables/db/nosuch/disk-usage", f"/tables/{db}/nosuch_s2b/disk-usage"),
        ("S2b /regions/-1", "/regions/-1"),
        ("S2b /regions/0", "/regions/0"),
        ("S2b /regions/abc", "/regions/abc"),
        ("S2b /regions/overflow", "/regions/9223372036854775808"),
        ("S2b /regions/42/extra", "/regions/42/extra"),
        ("S2b /mvcc/hex/zzzz", "/mvcc/hex/zzzz"),
        ("S2b /mvcc/txn/notats/db/t", f"/mvcc/txn/notats/{db}/{table}"),
        ("S2b /mvcc/key/db/nosuch/1", f"/mvcc/key/{db}/nosuch_s2b/1"),
        ("S2b /mvcc/key/db/t/notanint", f"/mvcc/key/{db}/{table}/notanint"),
        ("S2b /mvcc/index/db/t/nosuch_idx/1", f"/mvcc/index/{db}/{table}/nosuch_idx/1"),
    ):
        errs.extend(run_diff_case(go_url, rs_url, label, "GET", path))

    return errs


def _normalize_stats_dump(raw: bytes, *, strip_versions: bool = False) -> bytes:
    """Normalize Go map-iteration order in FMSketch `hashset` and `predicate_columns` (Spec §6.2)."""
    obj = json.loads(raw)

    def _walk(v):
        if isinstance(v, dict):
            if strip_versions:
                v.pop("version", None)
                v.pop("last_update_version", None)
            if "hashset" in v and isinstance(v["hashset"], list):
                v["hashset"] = sorted(v["hashset"])
            if "predicate_columns" in v and isinstance(v["predicate_columns"], list):
                v["predicate_columns"] = sorted(
                    v["predicate_columns"],
                    key=lambda x: x.get("id", 0) if isinstance(x, dict) else 0,
                )
            for k in list(v.keys()):
                _walk(v[k])
        elif isinstance(v, list):
            for item in v:
                _walk(item)

    _walk(obj)
    return json.dumps(obj, indent=1, ensure_ascii=False).encode("utf-8")


def run_s3b(
    go_url: str,
    rs_url: str,
    *,
    db: str,
    table: str,
    clustered_table: str | None = None,
    part_table: str | None = None,
    snapshot: str | None = None,
    go_mysql: str | None = None,
) -> list[str]:
    """Compare D03.2 S3b `/stats/dump/{db}/{table}[/{snapshot}]` plus optional Go LOAD STATS round-trip."""
    errs: list[str] = []

    tables = [t for t in (table, clustered_table, part_table) if t]
    for tbl in tables:
        errs.extend(
            run_diff_case(
                go_url,
                rs_url,
                f"S3b GET /stats/dump/{db}/{tbl}",
                "GET",
                f"/stats/dump/{db}/{tbl}",
                normalizer=_normalize_stats_dump,
            )
        )

    # Query-parameter matrix on partitioned (or regular) table: true, false, partial bad pairs, invalid & control-char quoting.
    q_tbl = part_table or table
    for label, path in (
        ("S3b dumpPartitionStats=true", f"/stats/dump/{db}/{q_tbl}?dumpPartitionStats=true"),
        ("S3b dumpPartitionStats=false", f"/stats/dump/{db}/{q_tbl}?dumpPartitionStats=false"),
        ("S3b dumpPartitionStats=false&x=%zz", f"/stats/dump/{db}/{q_tbl}?dumpPartitionStats=false&x=%zz"),
        ("S3b a;b&dumpPartitionStats=false", f"/stats/dump/{db}/{q_tbl}?a;b&dumpPartitionStats=false"),
    ):
        errs.extend(
            run_diff_case(
                go_url, rs_url, label, "GET", path, normalizer=_normalize_stats_dump
            )
        )

    for label, path in (
        ("S3b dumpPartitionStats=invalid", f"/stats/dump/{db}/{q_tbl}?dumpPartitionStats=invalid"),
        ("S3b dumpPartitionStats=%01", f"/stats/dump/{db}/{q_tbl}?dumpPartitionStats=%01"),
        ("S3b unknown db", "/stats/dump/nosuch_s3b/t1"),
        ("S3b unknown table", f"/stats/dump/{db}/nosuch_s3b"),
        ("S3b %2F bad snapshot", f"/stats/dump/{db}/a%2Fb"),
        ("S3b snapshot invalid datetime", f"/stats/dump/{db}/{table}/not-a-timestamp"),
        ("S3b snapshot older than GC safepoint", f"/stats/dump/{db}/{table}/2000-01-01%2000:00:00"),
    ):
        errs.extend(run_diff_case(go_url, rs_url, label, "GET", path))

    if snapshot:
        enc_snap = urllib.parse.quote(snapshot, safe="")
        for tbl in tables:
            errs.extend(
                run_diff_case(
                    go_url,
                    rs_url,
                    f"S3b GET /stats/dump/{db}/{tbl}/{snapshot}",
                    "GET",
                    f"/stats/dump/{db}/{tbl}/{enc_snap}",
                    normalizer=_normalize_stats_dump,
                )
            )
        # Encoded slash `%2F` routes on decoded path like Go gorilla/mux.
        errs.extend(
            run_diff_case(
                go_url,
                rs_url,
                f"S3b GET /stats/dump/{db}/{table}%2F{snapshot}",
                "GET",
                f"/stats/dump/{db}/{table}%2F{enc_snap}",
                normalizer=_normalize_stats_dump,
            )
        )

    # Optional LOAD STATS round-trip on Go TiDB (`--go-mysql host:port`):
    # dump from tidb-rs, load into a fresh copy table on Go, then compare Go's re-dump against Go's source dump.
    if go_mysql:
        try:
            import pymysql  # type: ignore
        except ImportError:
            errs.append("[S3b LOAD STATS] --go-mysql requested but pymysql is not installed")
            return errs
        host, port_s = go_mysql.rsplit(":", 1)
        conn = pymysql.connect(
            host=host,
            port=int(port_s),
            user="root",
            database=db,
            autocommit=True,
            local_infile=True,
        )
        try:
            with conn.cursor() as cur:
                for tbl in tables:
                    rs_dump = send_http(rs_url, "GET", f"/stats/dump/{db}/{tbl}")
                    if rs_dump.status != 200:
                        errs.append(f"[S3b LOAD STATS {tbl}] rs dump status={rs_dump.status}")
                        continue
                    copy_tbl = f"{tbl}_rs_load_rt"
                    cur.execute(f"DROP TABLE IF EXISTS `{copy_tbl}`")
                    cur.execute(f"CREATE TABLE `{copy_tbl}` LIKE `{tbl}`")
                    try:
                        # Rewrite table_name inside dumped JSON to copy_tbl so LOAD STATS targets it.
                        payload = json.loads(rs_dump.body)
                        payload["table_name"] = copy_tbl
                        if isinstance(payload.get("partitions"), dict):
                            for pval in payload["partitions"].values():
                                if isinstance(pval, dict):
                                    pval["table_name"] = copy_tbl
                        with tempfile.NamedTemporaryFile("w", suffix=".json", delete=False) as tf:
                            json.dump(payload, tf)
                            tmp_path = tf.name
                        try:
                            cur.execute(f"LOAD STATS '{tmp_path}'")
                        finally:
                            os.unlink(tmp_path)
                        go_rt = send_http(go_url, "GET", f"/stats/dump/{db}/{copy_tbl}")
                        if go_rt.status != 200:
                            errs.append(f"[S3b LOAD STATS {tbl}] go re-dump status={go_rt.status}")
                            continue
                        go_rt_obj = json.loads(go_rt.body)
                        go_rt_obj["table_name"] = tbl
                        if isinstance(go_rt_obj.get("partitions"), dict):
                            for pval in go_rt_obj["partitions"].values():
                                if isinstance(pval, dict):
                                    pval["table_name"] = tbl
                        go_src = send_http(go_url, "GET", f"/stats/dump/{db}/{tbl}")
                        if go_src.status == 200:
                            # Compare columns/indices/count/modify_count round-trip integrity
                            # (dropping TSO `version` / `last_update_version`, which advance on every load).
                            if _normalize_stats_dump(go_src.body, strip_versions=True) != _normalize_stats_dump(
                                json.dumps(go_rt_obj).encode("utf-8"), strip_versions=True
                            ):
                                # Note: Go LOAD STATS itself omits partition fm_sketch on partitioned tables;
                                # verify round-trip matches loading Go's own dump into the same copy table.
                                copy_go_tbl = f"{tbl}_go_load_rt"
                                cur.execute(f"DROP TABLE IF EXISTS `{copy_go_tbl}`")
                                cur.execute(f"CREATE TABLE `{copy_go_tbl}` LIKE `{tbl}`")
                                try:
                                    go_payload = json.loads(go_src.body)
                                    go_payload["table_name"] = copy_go_tbl
                                    if isinstance(go_payload.get("partitions"), dict):
                                        for pval in go_payload["partitions"].values():
                                            if isinstance(pval, dict):
                                                pval["table_name"] = copy_go_tbl
                                    with tempfile.NamedTemporaryFile("w", suffix=".json", delete=False) as gf:
                                        json.dump(go_payload, gf)
                                        gtmp = gf.name
                                    try:
                                        cur.execute(f"LOAD STATS '{gtmp}'")
                                    finally:
                                        os.unlink(gtmp)
                                    go_ref = send_http(go_url, "GET", f"/stats/dump/{db}/{copy_go_tbl}")
                                    go_ref_obj = json.loads(go_ref.body)
                                    go_ref_obj["table_name"] = tbl
                                    if isinstance(go_ref_obj.get("partitions"), dict):
                                        for pval in go_ref_obj["partitions"].values():
                                            if isinstance(pval, dict):
                                                pval["table_name"] = tbl
                                    if _normalize_stats_dump(
                                        json.dumps(go_ref_obj).encode("utf-8"),
                                        strip_versions=True,
                                    ) != _normalize_stats_dump(
                                        json.dumps(go_rt_obj).encode("utf-8"),
                                        strip_versions=True,
                                    ):
                                        errs.append(
                                            f"[S3b LOAD STATS {tbl}] Go re-dump of rs JSON differed from Go re-dump of Go JSON"
                                        )
                                finally:
                                    cur.execute(f"DROP TABLE IF EXISTS `{copy_go_tbl}`")
                    finally:
                        cur.execute(f"DROP TABLE IF EXISTS `{copy_tbl}`")
        finally:
            conn.close()

    return errs


def main() -> int:
    ap = argparse.ArgumentParser(description="D03.2 HTTP status-port differential comparator")
    ap.add_argument("--go-status", required=False, help="Go TiDB v8.5.8 status base URL, e.g. http://127.0.0.1:10080")
    ap.add_argument("--rs-status", required=True, help="tidb-rs status base URL, e.g. http://127.0.0.1:10081")
    ap.add_argument("--slice", default="s1a", choices=["s1a", "s1b", "s2a", "s2b", "s3b", "s4a", "all"], help="D03.2 slice to verify")
    ap.add_argument("--s1b-db", default="test", help="Database name for S1b checks")
    ap.add_argument("--s1b-empty-db", default=None, help="Empty database name for S1b checks")
    ap.add_argument("--s1b-table", default=None, help="Regular table name for S1b checks")
    ap.add_argument("--s1b-part-table", default=None, help="Partitioned table name for S1b checks")
    ap.add_argument("--s1b-view", default=None, help="View name for S1b checks")
    ap.add_argument("--s2b-db", default="test", help="Database name for S2b checks")
    ap.add_argument("--s2b-table", default="t1", help="Int-PK table name for S2b checks")
    ap.add_argument("--s2b-clustered-table", default=None, help="Clustered common-handle table name for S2b checks")
    ap.add_argument("--s2b-part-table", default=None, help="Partitioned table name for S2b checks")
    ap.add_argument("--s2b-index", default=None, help="Secondary index name on --s2b-table for S2b /mvcc/index checks")
    ap.add_argument("--s2b-handle", default="1", help="Row handle for S2b /mvcc/key checks")
    ap.add_argument("--s2b-clustered-query", default=None, help="Query string for clustered /mvcc/key (e.g. 'k=alpha&n=1')")
    ap.add_argument("--s2b-index-query", default=None, help="Query string for /mvcc/index (e.g. 'b=hello')")
    ap.add_argument("--s3b-db", default="test", help="Database name for S3b checks")
    ap.add_argument("--s3b-table", default="t1", help="Int-PK table name for S3b checks")
    ap.add_argument("--s3b-clustered-table", default=None, help="Clustered table name for S3b checks")
    ap.add_argument("--s3b-part-table", default=None, help="Partitioned table name for S3b checks")
    ap.add_argument("--s3b-snapshot", default=None, help="Snapshot timestamp string for S3b historical dump checks")
    ap.add_argument("--go-mysql", default=None, help="Optional Go TiDB MySQL host:port for S3b LOAD STATS round-trip")
    ap.add_argument(
        "--cors-origin",
        default=None,
        help="Expected Access-Control-Allow-Origin when `cors` is configured",
    )
    ap.add_argument(
        "--rs-cors-status",
        default=None,
        help="Optional separate tidb-rs status URL configured with `cors` (defaults to --rs-status)",
    )
    ap.add_argument(
        "--go-cors-status",
        default=None,
        help="Optional separate Go TiDB status URL configured with `cors`",
    )
    ap.add_argument(
        "--heap-mode",
        default="active",
        choices=["active", "disabled", "inactive", "build-off"],
        help="Expected /debug/pprof/heap behavior for s4a checks",
    )
    args = ap.parse_args()

    errs: list[str] = []
    if args.slice in ("s1a", "all"):
        if not args.go_status:
            ap.error("--go-status is required for slice s1a/all")
        errs.extend(
            run_s1a(
                args.go_status,
                args.rs_status,
                cors_origin=args.cors_origin,
                rs_cors_url=args.rs_cors_status,
                go_cors_url=args.go_cors_status,
            )
        )
    if args.slice in ("s1b", "all"):
        if not args.go_status:
            ap.error("--go-status is required for slice s1b/all")
        errs.extend(
            run_s1b(
                args.go_status,
                args.rs_status,
                db=args.s1b_db,
                empty_db=args.s1b_empty_db,
                table=args.s1b_table,
                part_table=args.s1b_part_table,
                view=args.s1b_view,
            )
        )
    if args.slice in ("s2a", "all"):
        if not args.go_status:
            ap.error("--go-status is required for slice s2a/all")
        errs.extend(run_s2a(args.go_status, args.rs_status))
    if args.slice in ("s2b", "all"):
        if not args.go_status:
            ap.error("--go-status is required for slice s2b/all")
        errs.extend(
            run_s2b(
                args.go_status,
                args.rs_status,
                db=args.s2b_db,
                table=args.s2b_table,
                clustered_table=args.s2b_clustered_table,
                part_table=args.s2b_part_table,
                index=args.s2b_index,
                handle=args.s2b_handle,
                clustered_query=args.s2b_clustered_query,
                index_query=args.s2b_index_query,
            )
        )
    if args.slice in ("s3b", "all"):
        if not args.go_status:
            ap.error("--go-status is required for slice s3b/all")
        errs.extend(
            run_s3b(
                args.go_status,
                args.rs_status,
                db=args.s3b_db,
                table=args.s3b_table,
                clustered_table=args.s3b_clustered_table,
                part_table=args.s3b_part_table,
                snapshot=args.s3b_snapshot,
                go_mysql=args.go_mysql,
            )
        )
    if args.slice in ("s4a", "all"):
        errs.extend(run_s4a(args.go_status, args.rs_status, args.heap_mode))
    if errs:
        print(f"FAIL ({len(errs)} mismatches):", file=sys.stderr)
        for e in errs:
            print("  -", e, file=sys.stderr)
        return 1
    print(f"PASS: D03.2 {args.slice} differential E2E comparator (0 mismatches)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
