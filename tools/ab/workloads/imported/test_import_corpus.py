#!/usr/bin/env python3
"""Tests of import_corpus.py (python3 tools/ab/workloads/imported/test_import_corpus.py)."""

import io
import os
import sys
import tempfile
import unittest
from contextlib import redirect_stdout

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import import_corpus as ic  # noqa: E402

SHA = "0123456789abcdef0123456789abcdef01234567"


def toks(sql):
    return ic.tokenize(sql)[0]


def classify(sql, table_script=False, ctx=None, parser_only=False):
    return ic.classify(toks(sql), table_script, ctx, parser_only)


def corpus(d, files):
    """A small corpus under `d`: {relative path: text}, plus a NOTICE.md naming SHA."""
    files = dict(files)
    files.setdefault("NOTICE.md", f"- Source: somewhere, commit `{SHA}`, path `x/`.\n")
    for sub in ("expr", "query", "parser", "table"):
        os.makedirs(os.path.join(d, sub), exist_ok=True)
    for name in ("statements.txt", "query_statements.txt", "real_statements.txt"):
        files.setdefault(name, "## nothing\n")
    for rel, text in files.items():
        with open(os.path.join(d, rel), "w", encoding="utf-8") as f:
            f.write(text)
    return d


def generate(files, excluded=None):
    with tempfile.TemporaryDirectory() as d:
        texts, imp = ic.generate(corpus(d, files), excluded or {})
    return texts, imp


def body(text):
    """The lines after the generated header (comment lines starting with `# ` + a capital or `(`
    are header; the `# <file>` lines name a corpus file and stay)."""
    lines = text.split("\n")
    i = 0
    while i < len(lines) and lines[i].startswith("#") and not lines[i].startswith(("# expr/", "# query",
                                                                                 "# parser/", "# table/",
                                                                                 "# statements",
                                                                                 "# real_")):
        i += 1
    return [line for line in lines[i:] if line]


class TokenizeTest(unittest.TestCase):
    def test_quotes_comments_and_groups(self):
        t, end = ic.tokenize("select 'a''b', \"x\\\"y\", `c``d` -- note")
        self.assertEqual([x.kind for x in t], ["word", "quote", "punct", "quote", "punct", "quote", "comment"])
        self.assertTrue(end)
        t, end = ic.tokenize("select extract(day from '2020-01-01') /* c */ from dual")
        self.assertFalse(end)
        groups = {x.up: x.group for x in t if x.kind == "word"}
        self.assertEqual(groups["SELECT"], 0)
        self.assertEqual(groups["DAY"], 1)
        self.assertEqual([x.text for x in t if x.kind == "comment"], ["/* c */"])
        # `--` is a comment only before whitespace (MySQL), as in tidb-ab.
        self.assertEqual([x.text for x in ic.tokenize("select 1--1")[0]], ["select", "1", "-", "-", "1"])

    def test_unterminated(self):
        for sql in ("select 'a", "select /* x", 'select "a\\"'):
            with self.assertRaises(ValueError, msg=sql):
                ic.tokenize(sql)


class ClassifyTest(unittest.TestCase):
    def test_reads(self):
        for sql in ("select 1", "with a as (select 1) select * from a", "values row(1)", "table t",
                    "(select 1) union (select 2)", "show create table t"):
            self.assertEqual(classify(sql), ("test", None), sql)
        self.assertEqual(classify("select * from t for update"), (None, ic.R_LOCKING))
        self.assertEqual(classify("select 1 into outfile '/tmp/x'"), (None, ic.R_LOCKING))
        self.assertEqual(classify("show warnings"), (None, ic.R_NONDET))
        self.assertEqual(classify("show full processlist"), (None, ic.R_NONDET))
        self.assertEqual(classify("show full columns from t"), ("test", None))
        self.assertEqual(classify("show columns from t", parser_only=True), (None, ic.R_TABLES))
        self.assertEqual(classify("show databases", parser_only=True), ("test", None))

    def test_writes_are_setup_only_in_a_table_script(self):
        for sql in ("insert into t values (1)", "create table t (a int)", "alter table t add b int",
                    "drop table t", "analyze table t", "set sql_mode = ''",
                    "with x as (select 1) delete from t", "select 1 into @v"):
            self.assertEqual(classify(sql, True, ic.Context()), ("setup", None), sql)
            self.assertEqual(classify(sql), (None, ic.R_WRITE), sql)

    def test_dropped_statements(self):
        cases = {
            "begin": ic.R_TXN, "start transaction": ic.R_TXN, "commit": ic.R_TXN, "rollback": ic.R_TXN,
            "savepoint s": ic.R_TXN, "release savepoint s": ic.R_TXN, "set autocommit = 0": ic.R_TXN,
            "set @@autocommit = 0": ic.R_TXN, "set transaction read only": ic.R_TXN,
            "set session transaction isolation level read committed": ic.R_TXN,
            "set tx_read_only = 1": ic.R_TXN, "set global tidb_x = 1": ic.R_GLOBAL,
            "set @@global.tidb_x = 1": ic.R_GLOBAL, "use test": ic.R_USE_DB,
            "create database d": ic.R_USE_DB, "drop schema if exists d": ic.R_USE_DB,
            "explain select 1": ic.R_NOT_SENT, "desc t": ic.R_NOT_SENT, "trace select 1": ic.R_NOT_SENT,
            "prepare s from 'select 1'": ic.R_STATE, "lock tables t read": ic.R_STATE,
            "create user u": ic.R_STATE, "grant all on *.* to u": ic.R_STATE, "admin check table t": ic.R_STATE,
            "create temporary table t (a int)": ic.R_TEMP,
            "create global temporary table t (a int) on commit delete rows": ic.R_TEMP,
            "set names utf8mb4": ic.R_CHARSET, "set character set latin1": ic.R_CHARSET,
            "alter table t set tiflash replica 1": ic.R_STATE,
        }
        for sql, why in cases.items():
            self.assertEqual(classify(sql, True, ic.Context()), (None, why), sql)

    def test_nondeterministic(self):
        ctx = ic.Context()
        for sql in ("select now()", "select current_timestamp", "select sysdate()", "select rand()",
                    "select uuid()", "select connection_id()", "select last_insert_id()",
                    "select @@last_insert_id", "select @@session.warning_count", "select @@timestamp",
                    "select unix_timestamp()", "select nextval(s)", "select sleep(1)", "select @@version",
                    "select version()"):
            self.assertEqual(classify(sql, True, ctx), (None, ic.R_NONDET), sql)
        for sql in ("select rand(1)", "select last_insert_id(5)", "select unix_timestamp('2020-01-01')",
                    "select t.now from t", "select tidb_parse_tso_logical(1)"):
            self.assertEqual(classify(sql, True, ctx), ("test", None), sql)
        # A fixed clock and fixed seeds make them deterministic (both sessions ran the SET);
        # SYSDATE() ignores the session clock.
        ctx.clock = ctx.seeds = True
        for sql in ("select now()", "select @@timestamp", "select rand()", "select unix_timestamp()"):
            self.assertEqual(classify(sql, True, ctx), ("test", None), sql)
        self.assertEqual(classify("select sysdate()", True, ctx), (None, ic.R_NONDET))

    def test_set_assignments(self):
        self.assertEqual(ic.set_assignments(toks("set a = 1, @@session.b := 2, @u = (select 1), local c = 3")),
                         ["A", "B", "@U", "C"])
        self.assertEqual(ic.set_assignments(toks("set global x = 1")), ["@@GLOBAL.X"])
        self.assertEqual(ic.set_assignments(toks("set @@global.x = 1, y = f(1, 2)")), ["@@GLOBAL.X", "Y"])


class ReferenceTest(unittest.TestCase):
    def test_table_refs(self):
        for sql in ("select 1", "select 1 from dual", "select extract(day from '2020-01-01')",
                    "select trim(leading 'x' from 'xx')", "select * from (select 1) t",
                    "with recursive c (n) as (select 1 union all select n + 1 from c where n < 3) select * from c",
                    "with a as (select 1), b as (select 2) select * from a join b",
                    "select (select 1), substring('abc' from 2)"):
            self.assertFalse(ic.table_refs(toks(sql)), sql)
        for sql in ("select a from t", "table t", "select * from (select 1) x join t",
                    "select (select a from t)", "select * from information_schema.tables"):
            self.assertTrue(ic.table_refs(toks(sql)), sql)

    def test_column_refs(self):
        for sql in ("select 1 + 2", "select cast(1 as signed)", "select x'41', b'1', _utf8mb4'a' collate utf8mb4_bin",
                    "select 1 as x order by x", "select convert('a' using utf8mb4)", "select @a, @@sql_mode",
                    "select date '2020-01-01' + interval 1 day", "select 'a' like 'b' escape '+'",
                    "with c as (select 1 as n) select n from c", "select 1e10, 0x1F, .5"):
            self.assertFalse(ic.column_refs(toks(sql)), sql)
        for sql in ("select a", "select t.a", "select a + 1 from dual", "select 1 a", "select json_col->>'$.k'"):
            self.assertTrue(ic.column_refs(toks(sql)), sql)


class GenerateTest(unittest.TestCase):
    FILES = {
        "expr/one.txt": "## comment\nabs(-1)\n1 + 1\nabs(-1)\nnow()\n",
        "query/q.txt": "## q\nselect 1\nselect 1 from dual where 0\nselect a from t\n",
        "query_statements.txt": "## qs\nselect 1\nselect 2;\n",
        "parser/p.txt": "select a from t\nselect 3\nselect b\ninsert into t values (1)\nselect ?\n"
                        "select 4; select 5\nselect 'x\nSELECT 6 -- six\n",
        "table/s.txt": "## script\ncreate table t (a int);\ninsert into t values (1)\nselect a from t\n"
                       "begin\ninsert into t values (2)\nrollback\nset timestamp = 1\nselect now(), a from t\n"
                       "set @@sql_mode = ''\nshow warnings\nselect last_insert_id()\n",
        "table/w.txt": "create table w (a int)\ninsert into w values (1)\n",
    }

    def test_workloads(self):
        texts, imp = generate(self.FILES)
        expr = texts["expr"]
        self.assertIn(f"commit {SHA}", expr)
        self.assertIn("Apache License 2.0", expr)
        self.assertEqual(body(expr), ["-- ab:test", "# expr/one.txt", "-- ab:template expr/one",
                                      "SELECT abs(-1);", "SELECT 1 + 1;"])
        self.assertEqual(body(texts["query"]), [
            "-- ab:test",
            "# query/q.txt", "-- ab:template query/q", "select 1;", "select 1 from dual where 0;",
            "# query_statements.txt", "-- ab:template query_statements", "select 2;",
            "# parser/p.txt", "-- ab:template parser/p", "select 3;", "SELECT 6 -- six", ";",
        ])
        self.assertEqual(body(texts["table"]), [
            "# table/s.txt", "-- ab:template table/s", "-- ab:setup",
            "DROP DATABASE IF EXISTS ab_imported_s;", "CREATE DATABASE ab_imported_s;", "USE ab_imported_s;",
            "create table t (a int);", "insert into t values (1);",
            "-- ab:test", "select a from t;",
            "-- ab:setup", "insert into t values (2);", "set timestamp = 1;",
            "-- ab:test", "select now(), a from t;",
            "-- ab:setup", "set @@sql_mode = '';", "SET SESSION timestamp = DEFAULT;",
            "SET SESSION sql_mode = DEFAULT;",
        ])
        self.assertEqual(dict(imp.dropped["expr"]), {ic.R_DUPLICATE: 1, ic.R_NONDET: 1})
        self.assertEqual(dict(imp.dropped["query"]), {
            ic.R_TABLES: 2, ic.R_DUPLICATE: 1, ic.R_COLUMNS: 1, ic.R_WRITE: 1, ic.R_PARAM: 1,
            ic.R_MULTI: 1, ic.R_UNTERMINATED: 1})
        self.assertEqual(dict(imp.dropped["table"]), {
            ic.R_TXN: 2, ic.R_NONDET: 2, "table script without a read left to compare (whole script)": 1})
        self.assertEqual(dict(imp.kept), {"expr": 2, "query": 5, "table": 2})
        out = io.StringIO()
        ic.report(imp, out)
        self.assertIn("table.sql: 2 statements compared, 5 dropped", out.getvalue())

    def test_excluded(self):
        excluded = {("expr/one.txt", "1 + 1"): "outside-v8.5.8", ("*", "select 3"): "environment",
                    ("query/q.txt", "select 9"): "nondeterministic"}
        texts, imp = generate(self.FILES, excluded)
        self.assertNotIn("SELECT 1 + 1;", texts["expr"])
        self.assertNotIn("select 3;", texts["query"])
        self.assertEqual(imp.dropped["expr"][ic.R_EXCLUDED.format("outside-v8.5.8")], 1)
        self.assertEqual(imp.dropped["query"][ic.R_EXCLUDED.format("environment")], 1)
        out = io.StringIO()
        ic.report(imp, out)
        self.assertIn("excluded.tsv entry not found in the corpus: query/q.txt\tselect 9", out.getvalue())

    def test_load_excluded(self):
        with tempfile.TemporaryDirectory() as d:
            p = os.path.join(d, "x.tsv")
            with open(p, "w") as f:
                f.write("# comment\n\nenvironment\t*\tselect 1\toops\n")
            self.assertEqual(ic.load_excluded(p), {("*", "select 1\toops"): "environment"})
            with open(p, "w") as f:
                f.write("environment\tselect 1\n")
            with self.assertRaises(SystemExit):
                ic.load_excluded(p)
        self.assertEqual(ic.load_excluded(os.path.join(os.sep, "no", "such", "file")), {})

    def test_notice_without_commit_is_an_error(self):
        with self.assertRaises(SystemExit):
            generate(dict(self.FILES, **{"NOTICE.md": "no commit here\n"}))

    def test_rerun_and_check(self):
        with tempfile.TemporaryDirectory() as d:
            src = os.path.join(d, "c")
            os.makedirs(src)
            corpus(src, self.FILES)
            out = os.path.join(d, "out")
            os.makedirs(out)
            args = ["--corpus", src, "--out", out, "--excluded", os.path.join(d, "none.tsv")]
            with redirect_stdout(io.StringIO()):
                self.assertEqual(ic.main(args), 0)
                first = {w: open(os.path.join(out, f"{w}.sql")).read() for w in ic.WORKLOADS}
                self.assertEqual(ic.main(args + ["--check"]), 0)
                self.assertEqual(ic.main(args), 0)
                self.assertEqual(first, {w: open(os.path.join(out, f"{w}.sql")).read() for w in ic.WORKLOADS})
                with open(os.path.join(out, "expr.sql"), "a") as f:
                    f.write("SELECT 7;\n")
                with redirect_stdout(io.StringIO()), open(os.devnull, "w") as null:
                    err, sys.stderr = sys.stderr, null
                    try:
                        self.assertEqual(ic.main(args + ["--check"]), 1)
                    finally:
                        sys.stderr = err


class ShippedTest(unittest.TestCase):
    def test_shipped_workloads_are_current(self):
        """expr.sql, query.sql and table.sql are what the importer writes from the vendored corpus."""
        with redirect_stdout(io.StringIO()):
            self.assertEqual(ic.main(["--check"]), 0, "run import_corpus.py again")


if __name__ == "__main__":
    unittest.main()
