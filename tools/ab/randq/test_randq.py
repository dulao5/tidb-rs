#!/usr/bin/env python3
"""Tests of the random query generator and of triage.py (no server needed)."""

import contextlib
import io
import re
import unittest

import gen
import triage


def queries(seed, count):
    g = gen.Generator(seed)
    return [g.query() for _ in range(count)]


def balanced(sql):
    """Quotes are closed and parentheses outside of strings match."""
    depth, i, quoted = 0, 0, False
    while i < len(sql):
        c = sql[i]
        if quoted and c == "\\":
            i += 1
        elif c == "'":
            quoted = not quoted
        elif not quoted:
            depth += (c == "(") - (c == ")")
            if depth < 0:
                return False
        i += 1
    return depth == 0 and not quoted


STR = {"type": "VAR_STRING(253)", "charset": "46(utf8mb4_bin)"}
BIN = {"type": "VAR_STRING(253)", "charset": "63(binary)"}
DEC = {"type": "NEWDECIMAL(246)", "charset": "63(binary)"}
DBL = {"type": "DOUBLE(5)", "charset": "63(binary)"}
INT = {"type": "LONGLONG(8)", "charset": "63(binary)"}
ONLY = ["1 row(s) only in A, e.g. (..)", "1 row(s) only in B, e.g. (..)"]
FIRST = ["first differing row #3: A=.. B=.."]
PLAIN, GROUPED = "select x from t", "select x from t group by x"


def rows_differ(diff, column, a, b, query=PLAIN):
    """The group of a mismatch in a result of one column."""

    def side(values):
        return {"columns": [column], "rows": [[v] for v in values], "row_count": len(values)}

    return triage.group({"diff": diff, "query": query, "a": side(a), "b": side(b)})


def errors_differ(a, b, diff=("error: message A=.. B=..",)):
    return triage.group({"diff": list(diff), "a": {"error": {"message": a}}, "b": {"error": {"message": b}}})


class Generator(unittest.TestCase):
    def test_same_seed_same_statements(self):
        self.assertEqual(queries(5, 300), queries(5, 300))
        self.assertNotEqual(queries(5, 300), queries(6, 300))

    def test_statements_are_read_only_and_well_formed(self):
        for sql in queries(1, 3000):
            self.assertRegex(sql, r"^(select|with) ")
            self.assertNotIn("\n", sql)
            self.assertTrue(balanced(sql), sql)

    def test_every_function_has_its_arguments(self):
        for family, functions in gen.FUN.items():
            for template, args in functions:
                used = {int(i) for i in re.findall(r"\{(\d)\}", template)}
                self.assertEqual(used, set(range(len(args))), (family, template))

    def test_setup_fills_every_table(self):
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            gen.setup()
        for table in gen.TABLES:
            self.assertIn(f"insert into {table} values", out.getvalue())


class Triage(unittest.TestCase):
    def test_value_or_order_in_a_long_result(self):
        a = [str(i) for i in range(25)]
        self.assertEqual(rows_differ(FIRST, INT, a, a[:3] + ["999"] + a[4:]), "shown")
        swapped = [a[1], a[0]] + a[2:]
        self.assertEqual(rows_differ(FIRST, INT, a, swapped, "select x from t order by 1 limit 25"), "shown")

    def test_strings(self):
        for a, b in (('"abc"', '"ABC "'), ('"ß"', '"SS"')):
            self.assertEqual(rows_differ(ONLY, STR, [a], [b], GROUPED), "equal")
            self.assertEqual(rows_differ(ONLY, STR, [a], [b], PLAIN), "shown")
            self.assertEqual(rows_differ(ONLY, BIN, [a], [b], GROUPED), "shown")
        for other in ('"a b"', '" a  b"', '"a\\tb"', "NULL"):
            self.assertEqual(rows_differ(ONLY, STR, ['"a  b"'], [other], GROUPED), "shown")
        self.assertEqual(rows_differ(ONLY, STR, ["NULL"], ['"null"'], GROUPED), "shown")

    def test_ties_of_an_order_by(self):
        a, b = ['"a"', '"A"', '"b"'], ['"A"', '"a"', '"b"']
        self.assertEqual(rows_differ(FIRST, STR, a, b, "select x from t order by 1"), "equal")

    def test_numbers(self):
        for a, b in (("1.50", "1.5"), ("12345678901234.56", "12345678901234.57")):
            self.assertEqual(rows_differ(ONLY, DEC, [f'"{a}"'], [f'"{b}"'], GROUPED), "shown")
        self.assertEqual(rows_differ(ONLY, DBL, ["1.0000000000000002f64"], ["1.0f64"]), "equal")
        self.assertEqual(rows_differ(ONLY, DBL, ['"-0"'], ['"0"']), "equal")
        self.assertEqual(rows_differ(ONLY, DBL, ["1.5f64"], ["1.6f64"]), "shown")

    def test_rows_that_are_not_recorded(self):
        side = {"columns": [INT], "rows": [["1"]], "row_count": 2}
        self.assertEqual(triage.group({"diff": ONLY, "query": PLAIN, "a": side, "b": side}), "shown")

    def test_a_metadata_difference_is_never_hidden(self):
        self.assertEqual(rows_differ([*ONLY, "col[0].length: A=1 B=2"], STR, ['"a"'], ['"a"']), "shown")

    def test_warnings(self):
        self.assertEqual(triage.group({"diff": ["warnings: count A=1 B=2"]}), "warnings")
        order = ["warnings: first differing row #1", "warnings: same rows in a different order"]
        self.assertEqual(triage.group({"diff": order}), "warning order")

    def test_errors(self):
        a, b = "Truncated incorrect time value: '1'", "Truncated incorrect time value: '2'"
        self.assertEqual(errors_differ(a, b), "other row")
        self.assertEqual(errors_differ(a, b, ["error: code A=1 B=2", "error: message A=.. B=.."]), "shown")
        self.assertEqual(errors_differ(a, "Incorrect time value: '2'"), "shown")
        self.assertEqual(errors_differ("Unknown column 'a'", "Unknown column 'b'"), "shown")


if __name__ == "__main__":
    unittest.main()
