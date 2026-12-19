#!/usr/bin/env python3
"""Ratchet on synchronous blocking calls inside async code (Go -> tokio translation hazards).

    scripts/check_async_blocking.py            check: exit 1 if a crate has more hits than its
                                               baseline, or fewer (lower the baseline)
    scripts/check_async_blocking.py --write    rewrite the baseline from the tree
    scripts/check_async_blocking.py --list     every hit, by crate

Go code may block a goroutine; the same code translated literally blocks a tokio worker thread,
and every other task scheduled on that worker (often the very task that would wake it) stalls.
Example: a stats sync-load wait ported as a synchronous `recv_timeout` starved the loads it
waited for on the same worker pool and timed out on cold start. See the Go -> Rust concurrency
checklist in .claude/skills/port-block/SKILL.md.

This is the second layer. The first is clippy `disallowed-methods` (clippy.toml): Condvar waits,
std mpsc `recv` / `recv_timeout`, `to_socket_addrs`, `thread::sleep` and `block_on` need a
reviewed `#[expect(clippy::disallowed_methods, reason = ...)]` anywhere, sync or async. This
script adds the calls that are only wrong in async code (std socket / file I/O, thread join,
tokio `blocking_*`, ...) and catches them where they are cheap to see.

The check is lexical and aims at few false positives, not completeness. A hit is one of the
calls below, in code that runs directly on an async task: the body of an `async fn`, an `async`
block or an `async` closure, including plain closures written there (they run on the same
thread), but not a nested sync `fn`, nor the argument of `spawn_blocking(...)`,
`block_in_place(...)` or a thread `spawn(|| ...)`:

  thread::sleep / thread::park, block_on(...), to_socket_addrs(...), recv_timeout /
  recv_deadline, blocking_recv / blocking_send / blocking_lock / blocking_read / blocking_write,
  and, when the call is not awaited (not followed by `.await`, nor an argument or a select!
  branch), `.recv()`, `.join()`, `.wait(..)` / `.wait_timeout(..)` / `.wait_while(..)`,
  `TcpStream::connect`, `TcpListener::bind`, `UdpSocket::bind`, `File::open|create` and
  `fs::read|write|read_dir|copy|rename|remove_*|create_dir*|metadata|canonicalize`.

Sync functions that are only reachable from async code are out of scope.

Escape: `// async-blocking-ok: <reason>` on the line of the call or the line above it.

Not scanned: crates/spike, test files (tests/, benches/, examples/, tests.rs, *_tests.rs,
*_test.rs), `#[cfg(test)]` items and `#[test]` / `#[tokio::test]` functions. Vendored code is outside crates/ (third_party/).

The baseline (scripts/async_blocking_ratchet.tsv) holds the count per crate (`crates/<name>` or
`crates/poc/<name>`). The count may only go down: a new blocking call in async code fails here
unless it is moved off the executor or carries the escape comment with a reason a reviewer can
check; a PR that removes hits lowers the baseline with --write.
"""

import argparse
import os
import re
import sys
from collections import Counter, defaultdict

sys.dont_write_bytecode = True  # no __pycache__ in scripts/
HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
from check_one_translation import ROOT, crate_of, rust_files  # noqa: E402
from check_log_parity import compute_test_ranges, strip_comments_and_strings_mask  # noqa: E402

BASELINE = os.path.join(HERE, "async_blocking_ratchet.tsv")
ESCAPE = re.compile(r"//\s*async-blocking-ok:\s*\S")

# Always blocking: tokio has no async method of these names.
ALWAYS = re.compile(
    r"\bthread::(?:sleep|park|park_timeout)\s*\("
    r"|\bblock_on\s*\("
    r"|\.\s*to_socket_addrs\s*\("
    r"|\.\s*(?:recv_timeout|recv_deadline)\s*\("
    r"|\.\s*blocking_(?:recv|send|lock|read|write)\s*\("
)
# Blocking unless awaited: tokio has an async method of the same name.
UNLESS_AWAITED = re.compile(
    r"\.\s*(?:recv|join)\s*\(\s*\)"
    r"|\.\s*(?:wait|wait_timeout|wait_while|wait_timeout_while)\s*\("
    r"|\b(?:TcpStream::connect(?:_timeout)?|TcpListener::bind|UdpSocket::bind)\s*\("
    r"|\bFile::(?:open|create)\s*\("
    r"|\bfs::(?:read|read_to_string|read_to_end|read_dir|write|copy|rename|remove_file|remove_dir"
    r"|remove_dir_all|create_dir|create_dir_all|metadata|symlink_metadata|canonicalize|hard_link)\s*\("
    r"|\b(?:f?statvfs|getifaddrs)\s*\("
)

ASYNC_FN = re.compile(r"\basync\s+(?:unsafe\s+)?fn\s+\w+")
SYNC_FN = re.compile(r"\bfn\s+\w+")
ASYNC_BLOCK = re.compile(r"\basync\s+(?:move\s+)?(?:\|[^|]*\|\s*(?:->[^{]*)?)?\{")
TEST_FN = re.compile(r"#\[\s*(?:tokio::)?test\b[^\]]*\]")
EXEMPT_CALL = re.compile(
    r"\b(?:spawn_blocking|block_in_place)\s*(?:::<[^>]*>\s*)?\("
    r"|\bspawn(?:_scoped)?\s*\((?=\s*(?:move\s*)?\|)"
)


def is_test_file(rel):
    base = os.path.basename(rel)
    parts = rel.split(os.sep)
    return (any(p in ("tests", "benches", "examples") for p in parts)
            or base == "tests.rs" or base.endswith(("_tests.rs", "_test.rs")))


def blank(src, mask):
    """The code with comments and string literals replaced by spaces (newlines kept)."""
    return "".join(c if m or c == "\n" else " " for c, m in zip(src, mask))


def match_close(code, i, open_ch, close_ch):
    """Index just past the delimiter matching code[i] == open_ch."""
    depth = 0
    for j in range(i, len(code)):
        if code[j] == open_ch:
            depth += 1
        elif code[j] == close_ch:
            depth -= 1
            if depth == 0:
                return j + 1
    return len(code)


def body_after(code, start):
    """(open, close) of the `{ ... }` body of the fn item whose header starts at `start`,
    or None for a declaration without a body."""
    depth = 0
    for j in range(start, len(code)):
        c = code[j]
        if c in "([":
            depth += 1
        elif c in ")]":
            depth -= 1
        elif depth == 0 and c == ";":
            return None
        elif depth == 0 and c == "{":
            return j, match_close(code, j, "{", "}")
    return None


def regions(code):
    """[(start, end, kind)]: kind "async" (runs on an async task) or "sync" (does not)."""
    out = []
    async_fn_starts = set()
    for m in ASYNC_FN.finditer(code):
        async_fn_starts.add(m.end())
        b = body_after(code, m.end())
        if b:
            out.append((b[0], b[1], "async"))
    for m in SYNC_FN.finditer(code):
        if m.end() in async_fn_starts:
            continue
        b = body_after(code, m.end())
        if b:
            out.append((b[0], b[1], "sync"))
    for m in ASYNC_BLOCK.finditer(code):
        o = m.end() - 1
        out.append((o, match_close(code, o, "{", "}"), "async"))
    for m in EXEMPT_CALL.finditer(code):
        o = m.end() - 1
        out.append((o, match_close(code, o, "(", ")"), "sync"))
    return out


def in_async(pos, regs):
    best = None
    for a, b, kind in regs:
        if a <= pos < b and (best is None or a > best[0]):
            best = (a, kind)
    return best is not None and best[1] == "async"


def awaited(code, m):
    """Whether the call matched by `m` is awaited, an argument (of a combinator such as
    `timeout(d, rx.recv())`) or a `select!` branch future."""
    end = m.end()
    if code[end - 1] != ")":
        end = match_close(code, end - 1, "(", ")")
    rest = code[end:end + 40].lstrip()
    return rest.startswith((".await", ")", ",", "=>"))


def hits_in(src):
    """[(line, call)] of the blocking calls in async code of one file's source."""
    mask = strip_comments_and_strings_mask(src)
    code = blank(src, mask)
    tests = compute_test_ranges(src, mask)
    for m in TEST_FN.finditer(code):
        b = body_after(code, m.end())
        if b:
            tests.append((m.start(), b[1]))
    regs = regions(code)
    lines = src.splitlines()
    out = []
    for pat, need_unawaited in ((ALWAYS, False), (UNLESS_AWAITED, True)):
        for m in pat.finditer(code):
            if any(a <= m.start() < b for a, b in tests) or not in_async(m.start(), regs):
                continue
            # The same text in the source: `v.join(",")` is `v.join(   )` once strings are blanked.
            src_m = pat.match(src, m.start())
            if src_m is None or src_m.end() != m.end():
                continue
            if need_unawaited and awaited(code, m):
                continue
            n = code.count("\n", 0, m.start()) + 1
            if any(ESCAPE.search(lines[k]) for k in (n - 1, n - 2) if 0 <= k < len(lines)):
                continue
            call = re.sub(r"\s+", "", m.group(0)).lstrip(".").rstrip("(")
            out.append((n, call))
    return sorted(out)


def hits(root=ROOT, files=None):
    """[(crate, file, line, call)] of every blocking call in async code."""
    out = []
    for rel in files if files is not None else rust_files():
        if is_test_file(rel):
            continue
        with open(os.path.join(root, rel), encoding="utf-8") as f:
            src = f.read()
        if "async" not in src:
            continue
        for n, call in hits_in(src):
            out.append((crate_of(rel), rel, n, call))
    return out


def read_baseline(path=BASELINE):
    base = {}
    if not os.path.exists(path):
        return base
    with open(path, encoding="utf-8") as f:
        for line in f:
            if line.startswith("#") or not line.strip() or line.startswith("crate\t"):
                continue
            crate, n = line.rstrip("\n").split("\t")
            base[crate] = int(n)
    return base


def write_baseline(counts, path=BASELINE):
    with open(path, "w", encoding="utf-8") as f:
        f.write("# Synchronous blocking calls in async code per crate: may only go down "
                "(scripts/check_async_blocking.py).\n")
        f.write("# Regenerate with scripts/check_async_blocking.py --write after removing hits.\n")
        f.write("crate\thits\n")
        for crate in sorted(counts):
            f.write(f"{crate}\t{counts[crate]}\n")


def compare(counts, base):
    """(over, under): crates above their baseline, crates below it."""
    over = sorted((a, base.get(a, 0), n) for a, n in counts.items() if n > base.get(a, 0))
    under = sorted((a, b, counts.get(a, 0)) for a, b in base.items() if counts.get(a, 0) < b)
    return over, under


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--write", action="store_true")
    ap.add_argument("--list", action="store_true")
    ap.add_argument("--baseline", default=BASELINE)
    args = ap.parse_args()
    found = hits()
    counts = Counter(c for c, _, _, _ in found)
    if args.list:
        per = defaultdict(list)
        for c, f, n, call in found:
            per[c].append(f"{f}:{n} {call}")
        for c in sorted(per):
            print(f"{c} ({len(per[c])})")
            for s in per[c]:
                print(f"  {s}")
    if args.write:
        write_baseline(counts, args.baseline)
        print(f"async blocking: baseline written: {sum(counts.values())} hits in {len(counts)} crates")
        return 0
    base = read_baseline(args.baseline)
    over, under = compare(counts, base)
    print(f"async blocking: {sum(counts.values())} blocking calls in async code in {len(counts)} crates "
          f"(baseline {sum(base.values())})")
    for c, b, n in over:
        print(f"async blocking: {c}: {n} blocking calls in async code, baseline {b}: the count may only "
              f"go down. Move the call off the executor (an async API, spawn_blocking), or mark it "
              f"`// async-blocking-ok: <reason>` if it cannot block for long (all of them: --list)",
              file=sys.stderr)
    for c, b, n in under:
        print(f"async blocking: {c}: {n} blocking calls in async code, baseline {b}: lower the baseline "
              f"(scripts/check_async_blocking.py --write)", file=sys.stderr)
    return 1 if over or under else 0


if __name__ == "__main__":
    sys.exit(main())
