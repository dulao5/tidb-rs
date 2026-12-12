#!/usr/bin/env python3
"""Tests of metrics_parity.py's parsing, comparison and allow-list, with small /metrics pages and
no cluster: python3 tools/ab/metrics/test_metrics_parity.py"""

import json
import os
import struct
import sys
import tempfile
import types
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import metrics_parity as mp  # noqa: E402

# A page as Go TiDB writes it (text format 0.0.4), before and after a small workload.
A_BEFORE = """\
# HELP go_goroutines Number of goroutines that currently exist.
# TYPE go_goroutines gauge
go_goroutines 610
# HELP tidb_executor_statement_total Counter of StmtNode.
# TYPE tidb_executor_statement_total counter
tidb_executor_statement_total{db="",resource_group="default",type="Select"} 10
# HELP tidb_server_connections Number of connections.
# TYPE tidb_server_connections gauge
tidb_server_connections{resource_group="default"} 1
# HELP tidb_server_packet_io_bytes Counters of packet IO bytes.
# TYPE tidb_server_packet_io_bytes counter
tidb_server_packet_io_bytes{type="In"} 1000
# HELP tidb_server_handle_query_duration_seconds Bucketed histogram of processing time (s) of handled queries.
# TYPE tidb_server_handle_query_duration_seconds histogram
tidb_server_handle_query_duration_seconds_bucket{db="",resource_group="default",sql_type="Select",le="0.0005"} 4
tidb_server_handle_query_duration_seconds_bucket{db="",resource_group="default",sql_type="Select",le="+Inf"} 10
tidb_server_handle_query_duration_seconds_sum{db="",resource_group="default",sql_type="Select"} 0.02
tidb_server_handle_query_duration_seconds_count{db="",resource_group="default",sql_type="Select"} 10
# HELP tidb_ddl_worker_operation_total Counter of creating ddl/worker and isowner.
# TYPE tidb_ddl_worker_operation_total counter
tidb_ddl_worker_operation_total{type="owner"} 3
"""

A_AFTER = A_BEFORE.replace(
    'type="Select"} 10\n', 'type="Select"} 15\n'
).replace(
    'tidb_server_packet_io_bytes{type="In"} 1000', 'tidb_server_packet_io_bytes{type="In"} 1300'
).replace(
    'le="+Inf"} 10', 'le="+Inf"} 15'
).replace(
    'sql_type="Select"} 10\n', 'sql_type="Select"} 15\n'
).replace(
    "go_goroutines 610", "go_goroutines 640"
) + 'tidb_executor_statement_total{db="",resource_group="default",type="Show"} 1\n'


def page(text):
    return mp.parse_text(text)


def drop(text, needle):
    """`text` without its lines that contain `needle`."""
    return "\n".join(line for line in text.splitlines() if needle not in line) + "\n"


class ParseTest(unittest.TestCase):
    def test_sample_with_escapes_and_timestamp(self):
        name, labels, value = mp.parse_sample(r'm{a="x\"y",b="c\\d",c="e\nf"} 2.5 1700000000000')
        self.assertEqual(name, "m")
        self.assertEqual(labels, [("a", 'x"y'), ("b", "c\\d"), ("c", "e\nf")])
        self.assertEqual(value, 2.5)

    def test_sample_without_labels_and_special_values(self):
        self.assertEqual(mp.parse_sample("up 1"), ("up", [], 1.0))
        self.assertEqual(mp.parse_sample('h_bucket{le="+Inf"} 3')[1], [("le", "+Inf")])
        self.assertEqual(mp.parse_sample("g +Inf")[2], float("inf"))
        self.assertEqual(mp.parse_sample("g{} 4e-05")[2], 4e-05)

    def test_histogram_keeps_only_its_count(self):
        f = page(A_BEFORE)["tidb_server_handle_query_duration_seconds"]
        self.assertEqual(f["type"], "histogram")
        self.assertEqual(f["labels"], ["db", "resource_group", "sql_type"])
        self.assertEqual(f["series"], {(("db", ""), ("resource_group", "default"), ("sql_type", "Select")): 10.0})

    def test_summary_drops_quantiles(self):
        f = page("# TYPE go_gc_duration_seconds summary\n"
                 'go_gc_duration_seconds{quantile="0.5"} 0.001\n'
                 "go_gc_duration_seconds_sum 0.5\ngo_gc_duration_seconds_count 42\n")["go_gc_duration_seconds"]
        self.assertEqual((f["type"], f["labels"], f["series"]), ("summary", [], {(): 42.0}))

    def test_help_type_and_untyped(self):
        fams = page("# HELP c A counter.\n# TYPE c counter\nc 1\nloose_metric 3\n")
        self.assertEqual((fams["c"]["help"], fams["c"]["type"]), ("A counter.", "counter"))
        self.assertEqual(fams["loose_metric"]["type"], "untyped")

    def test_suffix_of_a_counter_is_not_a_histogram_part(self):
        fams = page("# TYPE x_count counter\nx_count 2\n")
        self.assertEqual(list(fams), ["x_count"])


class CompareTest(unittest.TestCase):
    def test_same_server_twice_is_no_difference(self):
        # The harness self-check: identical windows compare equal.
        diffs, info = mp.compare(page(A_BEFORE), page(A_AFTER), page(A_BEFORE), page(A_AFTER))
        self.assertEqual(diffs, [])
        self.assertEqual(info["compared"], ["go_goroutines", "tidb_executor_statement_total",
                                            "tidb_server_handle_query_duration_seconds",
                                            "tidb_server_packet_io_bytes"])
        self.assertEqual(info["only_on_a"], [])

    def test_family_missing_on_b_and_only_on_b(self):
        b_before = drop(A_BEFORE, "go_goroutines")
        b_after = drop(A_AFTER, "go_goroutines") + ("# TYPE tidbrs_route_total counter\n"
                                                    'tidbrs_route_total{engine="poc",reason="kind"} 5\n')
        diffs, info = mp.compare(page(A_BEFORE), page(A_AFTER), page(b_before), page(b_after))
        self.assertIn(("missing_on_b", "go_goroutines", ""), diffs)
        self.assertIn(("only_on_b", "tidbrs_route_total", ""), diffs)

    def test_family_go_registers_after_its_window_is_not_only_on_b(self):
        # The first self-check run: a lazily registered client-go gauge appeared on Go between
        # A's window and B's (the same server), and was reported as only on B.
        late = "# TYPE tidb_tikvclient_prefer_leader_flows_gauge gauge\n" \
               'tidb_tikvclient_prefer_leader_flows_gauge{type="leader",store="1"} 0\n'
        a_end = page(A_AFTER + late)
        diffs, _ = mp.compare(page(A_BEFORE), page(A_AFTER), page(A_BEFORE + late), page(A_AFTER + late))
        self.assertEqual(diffs, [("only_on_b", "tidb_tikvclient_prefer_leader_flows_gauge", "")])
        diffs, _ = mp.compare(page(A_BEFORE), page(A_AFTER), page(A_BEFORE + late), page(A_AFTER + late),
                              a_end=a_end)
        self.assertEqual(diffs, [])

    def test_state_gauge_that_kept_its_value_is_no_difference(self):
        # Weekly run 48913481681: go_memstats_mspan_sys_bytes changed in only one of Go's two
        # self-check windows, process_open_fds on Go but not on tidb-rs. When a state gauge
        # changes is not set by the workload; only a series the other side lacks counts.
        diffs, _ = mp.compare(page(A_BEFORE), page(A_AFTER), page(A_BEFORE), page(A_BEFORE.replace(
            "go_goroutines 610", "go_goroutines 640")))
        self.assertNotIn("go_goroutines", {f for _, f, _ in diffs})
        diffs, _ = mp.compare(page(A_BEFORE), page(A_BEFORE), page(A_BEFORE), page(A_AFTER))
        self.assertNotIn("go_goroutines", {f for _, f, _ in diffs})
        # A label-value tuple the other side does not have is still reported.
        labelled = "# TYPE g gauge\ng{k=\"x\"} 1\n"
        diffs, _ = mp.compare(page(A_BEFORE + labelled), page(A_AFTER + labelled.replace("1", "2")),
                              page(A_BEFORE + "# TYPE g gauge\n"),
                              page(A_AFTER + "# TYPE g gauge\ng{k=\"y\"} 2\n"))
        self.assertIn(("series_only_a", "g", '{k="x"}'), diffs)
        self.assertIn(("series_only_b", "g", '{k="y"}'), diffs)

    def test_delta_gauge_is_compared_by_its_moves(self):
        # tidb_server_connections is a delta family: that it moved on one side only counts.
        a_after = A_AFTER.replace('tidb_server_connections{resource_group="default"} 1',
                                  'tidb_server_connections{resource_group="default"} 2')
        diffs, _ = mp.compare(page(A_BEFORE), page(a_after), page(A_BEFORE), page(A_AFTER))
        self.assertIn(("series_only_a", "tidb_server_connections", '{resource_group="default"}'), diffs)

    def test_idle_window_outlasts_the_background_timers(self):
        # A periodic timer fires in any window longer than its period.
        self.assertGreaterEqual(mp.BACKGROUND_PERIOD, 30.0)  # Go's sysvar cache rebuild

    def test_unmoved_family_only_on_a_is_information(self):
        b = drop(A_BEFORE, "tidb_ddl_worker")
        b_after = drop(A_AFTER, "tidb_ddl_worker")
        diffs, info = mp.compare(page(A_BEFORE), page(A_AFTER), page(b), page(b_after))
        self.assertEqual(diffs, [])
        self.assertEqual(info["only_on_a"], ["tidb_ddl_worker_operation_total"])

    def test_type_help_and_label_names(self):
        b_after = A_AFTER.replace("Counter of StmtNode.", "Statements.").replace(
            "# TYPE tidb_server_connections gauge", "# TYPE tidb_server_connections counter")
        b_after += 'tidb_server_connections{resource_group="default",extra="x"} 1\n'
        diffs, _ = mp.compare(page(A_BEFORE), page(A_AFTER), page(A_BEFORE), page(b_after))
        kinds = {(k, f) for k, f, _ in diffs}
        self.assertIn(("help", "tidb_executor_statement_total"), kinds)
        self.assertIn(("type", "tidb_server_connections"), kinds)
        self.assertIn(("label_names", "tidb_server_connections"), kinds)

    def test_series_on_one_side_and_deltas(self):
        # B ran one Select fewer, and no SHOW.
        b_after = A_AFTER.replace('type="Select"} 15\n', 'type="Select"} 14\n').replace(
            'tidb_executor_statement_total{db="",resource_group="default",type="Show"} 1\n', "")
        diffs, _ = mp.compare(page(A_BEFORE), page(A_AFTER), page(A_BEFORE), page(b_after))
        self.assertIn(("series_only_a", "tidb_executor_statement_total",
                       '{db="",resource_group="default",type="Show"}'), diffs)
        self.assertIn(("delta", "tidb_executor_statement_total",
                       '{db="",resource_group="default",type="Select"} A: 5 / B: 4'), diffs)

    def test_histogram_count_compared_counter_outside_the_list_not(self):
        b_after = A_AFTER.replace('sql_type="Select"} 15\n', 'sql_type="Select"} 17\n').replace(
            'tidb_server_packet_io_bytes{type="In"} 1300', 'tidb_server_packet_io_bytes{type="In"} 1999')
        diffs, _ = mp.compare(page(A_BEFORE), page(A_AFTER), page(A_BEFORE), page(b_after))
        self.assertEqual(diffs, [("count", "tidb_server_handle_query_duration_seconds",
                                  '{db="",resource_group="default",sql_type="Select"} A: 5 / B: 7')])

    def test_series_moved_only_on_b(self):
        b_after = A_AFTER.replace('tidb_ddl_worker_operation_total{type="owner"} 3',
                                  'tidb_ddl_worker_operation_total{type="owner"} 4')
        diffs, _ = mp.compare(page(A_BEFORE), page(A_AFTER), page(A_BEFORE), page(b_after))
        self.assertEqual(diffs, [("series_only_b", "tidb_ddl_worker_operation_total", '{type="owner"}')])

    def test_background_series_are_left_out(self):
        # go_goroutines moved while nothing ran: not compared even though B lacks it.
        idle = page(A_BEFORE.replace("go_goroutines 610", "go_goroutines 600"))
        bg = mp.background_of((idle, page(A_BEFORE)))
        self.assertEqual(bg, frozenset({("go_goroutines", ())}))
        b_before = drop(A_BEFORE, "go_goroutines")
        b_after = drop(A_AFTER, "go_goroutines")
        diffs, info = mp.compare(page(A_BEFORE), page(A_AFTER), page(b_before), page(b_after), bg)
        self.assertEqual(diffs, [])
        self.assertIn("go_goroutines", info["only_on_a"])
        self.assertEqual(info["background"], 1)

    def test_outcomes(self):
        a = {"syntax error": [["syntax error", "error 1064"]], "show": [["show tables", "ok"]]}
        b = {"syntax error": [["syntax error", "error 1105"]], "show": [["show tables", "ok"]]}
        self.assertEqual(mp.compare_outcomes(a, b),
                         [("outcome", "syntax error", "syntax error: A: error 1064 / B: error 1105")])
        self.assertEqual(mp.compare_outcomes(a, {"show": [["show tables", "ok"]]}),
                         [("outcome", "syntax error", "syntax error: A: error 1064 / B: not run")])

    def test_supported(self):
        probe = {"text point get": [["text point get 1", "ok"]],
                 "set": [["set names", "error 1235"]], "syntax error": [["syntax error", "error 1064"]]}
        self.assertEqual(mp.supported(probe), ["text point get", "syntax error"])


class ExpectedTest(unittest.TestCase):
    def test_shipped_allow_list_loads(self):
        entries = mp.load_expected(os.path.join(HERE, "expected.json"))
        self.assertTrue(entries)
        for e in entries:
            self.assertTrue(e["reason"].strip())

    def check_rejected(self, entry, what):
        with tempfile.NamedTemporaryFile("w", suffix=".json", delete=False) as f:
            json.dump({"allow": [entry]}, f)
        try:
            with self.assertRaises(ValueError) as cm:
                mp.load_expected(f.name)
            self.assertIn(what, str(cm.exception))
        finally:
            os.unlink(f.name)

    def test_bad_entries(self):
        self.check_rejected({"family": "go_*"}, "one-line reason")
        self.check_rejected({"family": "go_*", "reason": "two\nlines"}, "one-line reason")
        self.check_rejected({"family": "go_*", "reason": "r", "kinds": ["nope"]}, "unknown kind")
        self.check_rejected({"family": "go_*", "reason": "r", "typo": 1}, "unknown keys")
        self.check_rejected({"reason": "r"}, "no family")
        self.check_rejected({"family": "x", "reason": "r", "match": "("}, "bad match regex")
        self.check_rejected({"family": "x", "reason": "r"}, "needs kinds")

    def test_matching(self):
        entries = [
            {"family": "go_*", "kinds": ["missing_on_b"], "reason": "runtime"},
            {"family": "tidb_server_plan_cache_*", "kinds": ["delta"], "match": r'type="prepared"',
             "rounds": ["tidb-rs"], "reason": "no plan cache"},
        ]
        self.assertEqual(mp.allowed_by(entries, "tidb-rs", "missing_on_b", "go_gc_cycles_total", ""), 0)
        self.assertIsNone(mp.allowed_by(entries, "tidb-rs", "help", "go_gc_cycles_total", ""))
        hit = ("delta", "tidb_server_plan_cache_total", '{type="prepared"} A: 6 / B: 0')
        self.assertEqual(mp.allowed_by(entries, "tidb-rs", *hit), 1)
        self.assertIsNone(mp.allowed_by(entries, "strict", *hit))
        self.assertIsNone(mp.allowed_by(entries, "tidb-rs", "delta", "tidb_server_plan_cache_total",
                                        '{type="non-prepared"} A: 1 / B: 0'))


class FakeConn:
    """PyMySQL's packet layer: records the commands, replays scripted packets."""

    def __init__(self, packets):
        self.sent, self.packets = [], list(packets)

    def _execute_command(self, command, payload):
        self.sent.append((command, payload))

    def _read_packet(self):
        return types.SimpleNamespace(get_all_data=lambda data=self.packets.pop(0): data)


EOF = b"\xfe\x00\x00\x02\x00"


class BinaryProtocolTest(unittest.TestCase):
    def test_lenenc_int(self):
        self.assertEqual(mp.lenenc_int(b"\x05"), (5, 1))
        self.assertEqual(mp.lenenc_int(b"\xfc\x01\x02"), (0x0201, 3))
        self.assertEqual(mp.lenenc_int(b"\xfd\x01\x00\x01"), (0x010001, 4))
        self.assertEqual(mp.lenenc_int(b"\xfe" + (7).to_bytes(8, "little")), (7, 9))

    def test_execute_payload(self):
        self.assertEqual(mp.execute_payload(3, ()), struct.pack("<IBI", 3, 0, 1))
        p = mp.execute_payload(7, (10, -1))
        self.assertEqual(p[:9], struct.pack("<IBI", 7, 0, 1))
        # NULL bitmap (1 byte, none), new-params-bound, two (type, flags), two int64.
        self.assertEqual(p[9:], b"\x00\x01" + b"\x08\x00\x08\x00" + struct.pack("<qq", 10, -1))

    def test_prepare_reads_param_and_column_definitions(self):
        ok = b"\x00" + struct.pack("<IHHBH", 42, 1, 2, 0, 0)
        conn = FakeConn([ok, b"param1", b"param2", EOF, b"col1", EOF])
        self.assertEqual(mp.stmt_prepare(conn, "SELECT c FROM t WHERE id BETWEEN ? AND ?"), (42, 2))
        self.assertEqual(conn.sent, [(0x16, "SELECT c FROM t WHERE id BETWEEN ? AND ?")])
        self.assertEqual(conn.packets, [])

    def test_execute_counts_binary_rows_until_eof(self):
        conn = FakeConn([b"\x02", b"col1", b"col2", EOF, b"\x00\x00row1", b"\x00\x00row2", EOF])
        self.assertEqual(mp.stmt_execute(conn, 42, (5,)), 2)
        self.assertEqual(conn.sent[0][0], 0x17)
        self.assertEqual(conn.packets, [])
        conn = FakeConn([b"\x00\x00\x00\x02\x00\x00\x00"])  # an OK packet: no result set
        self.assertEqual(mp.stmt_execute(conn, 42, ()), 0)

    def test_close_sends_the_statement_id(self):
        conn = FakeConn([])
        mp.stmt_close(conn, 42)
        self.assertEqual(conn.sent, [(0x19, struct.pack("<I", 42))])


class RoundTest(unittest.TestCase):
    def test_round_marks_allowed_and_new(self):
        b_before = drop(A_BEFORE, "go_goroutines")
        b_after = drop(A_AFTER, "go_goroutines")
        b_after = b_after.replace('type="Select"} 15', 'type="Select"} 14')
        sides = {
            "a": (page(A_BEFORE), page(A_BEFORE), page(A_AFTER), {"show": [["show tables", "ok"]]}),
            "b": (page(b_before), page(b_before), page(b_after), {"show": [["show tables", "ok"]]}),
        }
        orig, orig_scrape = mp.one_side, mp.scrape
        mp.one_side = lambda ep, status, steps, idle, settle, dump, tag: sides[tag[-1]]
        mp.scrape = lambda status: A_AFTER
        try:
            args = types.SimpleNamespace(idle=0, settle=0, dump_dir=None)
            entries = [{"family": "go_*", "kinds": ["missing_on_b"], "reason": "runtime"},
                       {"family": "nothing_*", "reason": "unused"}]
            used = set()
            rec = mp.run_round("tidb-rs", ("a:1", "a:2"), ("b:1", "b:2"), [("show", None)], args, entries, used)
        finally:
            mp.one_side, mp.scrape = orig, orig_scrape
        self.assertEqual(used, {0})
        self.assertEqual(rec["allowed"], 1)
        # One Select fewer on B: the statement counter and the handled-query histogram's _count.
        self.assertEqual(rec["new"], 2)
        self.assertEqual([d["kind"] for d in rec["differences"] if d["allowed"] is None], ["delta", "count"])
        self.assertNotIn("incomplete", rec)

    def test_round_that_moved_nothing_is_incomplete(self):
        same = (page(A_BEFORE), page(A_BEFORE), page(A_BEFORE), {})
        orig, orig_scrape = mp.one_side, mp.scrape
        mp.one_side = lambda *a: same
        mp.scrape = lambda status: A_BEFORE
        try:
            args = types.SimpleNamespace(idle=0, settle=0, dump_dir=None)
            rec = mp.run_round("self-check", ("a", "s"), ("a", "s"), [], args, [], set())
        finally:
            mp.one_side, mp.scrape = orig, orig_scrape
        self.assertIn("moved no metric family", rec["incomplete"])


if __name__ == "__main__":
    unittest.main()
