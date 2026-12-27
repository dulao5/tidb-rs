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


def mismatch(diff, a=(), b=()):
    return {"diff": diff, "a": {"rows": a, "row_count": len(a)}, "b": {"rows": b, "row_count": len(b)}}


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
    def test_equal_values(self):
        for a, b in (('"a"', '"A "'), ("ß", "SS"), ("-0", "0"), ("1.0000000000000002e0", "1.0")):
            self.assertEqual(triage.cell(a), triage.cell(b))
        self.assertNotEqual(triage.cell("1.5"), triage.cell("1.6"))
        self.assertNotEqual(triage.cell("NULL"), triage.cell('""'))

    def test_groups(self):
        row = "row 0: only in A"
        self.assertEqual(triage.group(mismatch([row], [["1"]], [["2"]])), "shown")
        self.assertEqual(triage.group(mismatch([row], [['"a"']], [['"A"']])), "equal")
        self.assertEqual(triage.group(mismatch([row], [["1"]], [["1"], ["1"]])), "shown")
        self.assertEqual(triage.group(mismatch(["warnings: 1 / 2"])), "warnings")
        order = ["warnings: first differing row #1", "warnings: same rows in a different order"]
        self.assertEqual(triage.group(mismatch(order)), "warning order")

    def test_error_of_another_row(self):
        m = "error: message A=\"Truncated incorrect time value: '1'\" B=\"%s value: '2'\""
        self.assertEqual(triage.group(mismatch([m % "Truncated incorrect time"])), "other row")
        self.assertEqual(triage.group(mismatch([m % "Incorrect time"])), "shown")


if __name__ == "__main__":
    unittest.main()
