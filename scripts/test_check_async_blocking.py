#!/usr/bin/env python3
"""Tests of check_async_blocking.py (run by CI)."""

import os
import re
import subprocess
import sys
import tempfile
import unittest

sys.dont_write_bytecode = True  # no __pycache__ in scripts/
HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import check_async_blocking as ab  # noqa: E402


def calls(src):
    return [c for _, c in ab.hits_in(src)]


class HitsTest(unittest.TestCase):
    def test_blocking_calls_in_async_fn(self):
        src = '''
async fn f(rx: std::sync::mpsc::Receiver<u8>, addr: &str) {
    let _ = rx.recv_timeout(Duration::from_secs(1));
    let _ = rx.recv();
    std::thread::sleep(Duration::from_millis(5));
    let _ = addr.to_socket_addrs();
    let _ = futures::executor::block_on(g());
    let _ = std::net::TcpStream::connect(addr)?;
    let _ = std::fs::read_to_string("/proc/version");
    let _ = nix::sys::statvfs::statvfs("/");
    let _ = nix::ifaddrs::getifaddrs();
    let _ = cvar.wait_timeout(guard, d);
    barrier.wait();
    handle.join().unwrap();
    let _ = tx.blocking_send(1);
}
'''
        self.assertEqual(calls(src), [
            "recv_timeout", "recv()", "thread::sleep", "to_socket_addrs", "block_on",
            "TcpStream::connect", "fs::read_to_string", "statvfs", "getifaddrs", "wait_timeout", "wait", "join()",
            "blocking_send"])

    def test_async_blocks_and_closures(self):
        src = '''
fn spawn_it() {
    tokio::spawn(async move { std::thread::sleep(d); });
    let f = async { rx.recv_timeout(d) };
    let g = async move |x| { x.wait_timeout(d) };
}
'''
        self.assertEqual(calls(src), ["thread::sleep", "recv_timeout", "wait_timeout"])

    def test_plain_closure_inside_async_runs_on_the_task(self):
        src = 'async fn f() { v.iter().for_each(|_| std::thread::sleep(d)); }\n'
        self.assertEqual(calls(src), ["thread::sleep"])

    def test_awaited_and_async_apis_pass(self):
        src = '''
async fn f() {
    let _ = rx.recv().await;
    let _ = tokio::net::TcpStream::connect(addr).await?;
    let _ = tokio::fs::read(p).await;
    let _ = tokio::time::timeout(d, rx.recv()).await;
    tokio::select! {
        v = rx.recv() => {}
        _ = barrier.wait() => {}
    }
    handle.join().await;
    let s = v.join(",");
    tokio::time::sleep(d).await;
    let _ = rx.try_recv();
}
'''
        self.assertEqual(calls(src), [])

    def test_sync_code_is_out_of_scope(self):
        src = '''
fn f() { std::thread::sleep(d); rx.recv().unwrap(); }
async fn g() {
    fn inner() { std::thread::sleep(d); }
    let _ = tokio::task::spawn_blocking(move || { std::thread::sleep(d); rx.recv() }).await;
    tokio::task::block_in_place(|| handle.block_on(fut));
    std::thread::spawn(move || rx.recv_timeout(d));
}
trait T { async fn decl(&self); fn sync(&self) { std::thread::sleep(d); } }
'''
        self.assertEqual(calls(src), [])

    def test_comments_strings_and_tests_pass(self):
        src = '''
async fn f() {
    // std::thread::sleep(d) in a comment
    let s = "rx.recv_timeout(d)";
}
#[tokio::test]
async fn t() { std::thread::sleep(d); }
#[cfg(test)]
mod tests {
    async fn u() { std::thread::sleep(d); }
}
'''
        self.assertEqual(calls(src), [])

    def test_escape_comment(self):
        src = '''
async fn f() {
    // async-blocking-ok: unlinks a socket file at shutdown, one fast syscall
    let _ = std::fs::remove_file(p);
    let _ = std::fs::remove_file(q); // async-blocking-ok: same

    let _ = std::fs::remove_file(r); // async-blocking-ok:
}
'''
        # The escape needs a reason.
        self.assertEqual(ab.hits_in(src), [(7, "fs::remove_file")])


class RatchetTest(unittest.TestCase):
    def test_counts_by_crate_not_test_files(self):
        body = 'async fn f() { std::thread::sleep(d); }\n'
        files = {
            "crates/executor/src/a.rs": body,
            "crates/poc/server/src/b.rs": body,
            "crates/executor/tests/c.rs": body,
            "crates/executor/src/x_tests.rs": body,
            "crates/executor/src/govec_x_test.rs": body,
        }
        with tempfile.TemporaryDirectory() as d:
            for rel, text in files.items():
                os.makedirs(os.path.dirname(os.path.join(d, rel)), exist_ok=True)
                with open(os.path.join(d, rel), "w") as f:
                    f.write(text)
            found = ab.hits(d, list(files))
        self.assertEqual([(c, n) for c, _, n, _ in found], [("executor", 1), ("poc/server", 1)])

    def test_only_down(self):
        base = {"executor": 2}
        self.assertEqual(ab.compare({"executor": 2}, base), ([], []))
        self.assertEqual(ab.compare({"executor": 3}, base)[0], [("executor", 2, 3)])
        self.assertEqual(ab.compare({"executor": 2, "server": 1}, base)[0], [("server", 0, 1)])
        self.assertEqual(ab.compare({"executor": 1}, base)[1], [("executor", 2, 1)])

    def test_baseline_round_trip(self):
        with tempfile.TemporaryDirectory() as d:
            p = os.path.join(d, "b.tsv")
            ab.write_baseline({"executor": 2, "poc/server": 1}, p)
            self.assertEqual(ab.read_baseline(p), {"executor": 2, "poc/server": 1})

    def test_every_clippy_toml_bans_the_blocking_primitives(self):
        # Clippy reads only the clippy.toml nearest to a crate: a crate-level file must repeat
        # the workspace list of blocking primitives, or that crate silently loses the ban.
        root = os.path.dirname(HERE)

        def paths(rel):
            with open(os.path.join(root, rel), encoding="utf-8") as f:
                return set(re.findall(r'path\s*=\s*"([^"]+)"', f.read()))

        banned = paths("clippy.toml")
        self.assertIn("std::thread::sleep", banned)
        for d, _, files in os.walk(os.path.join(root, "crates")):
            if "clippy.toml" in files and "target" not in d.split(os.sep):
                rel = os.path.relpath(os.path.join(d, "clippy.toml"), root)
                with self.subTest(rel=rel):
                    self.assertLessEqual(banned, paths(rel))

    def test_shipped_baseline_matches_the_tree(self):
        r = subprocess.run([sys.executable, os.path.join(HERE, "check_async_blocking.py")],
                           capture_output=True, text=True)
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)


if __name__ == "__main__":
    unittest.main()
