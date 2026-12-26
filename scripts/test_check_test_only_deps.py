#!/usr/bin/env python3
"""Tests of check_test_only_deps.py, including the cases that must go red (run by CI)."""

import os
import sys
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import check_test_only_deps as c  # noqa: E402

ROOT = "/ws"


def pkg(name, path, deps):
    return {
        "name": name,
        "manifest_path": f"{ROOT}/{path}/Cargo.toml",
        "dependencies": [{"name": n, "kind": k, "rename": r} for (n, k, r) in deps],
    }


def meta(*pkgs):
    return {"workspace_root": ROOT, "packages": list(pkgs)}


EXPR = pkg("tidb_query_expr", "third_party/tikv/tidb_query_expr", [])
ORACLE = "tidb-expr-pushdown-oracle"


class TestOnlyDeps(unittest.TestCase):
    def test_dev_dependency_is_allowed(self):
        m = meta(EXPR, pkg("tidb-query-smoke", "crates/query-smoke", [("tidb_query_expr", "dev", None)]))
        self.assertEqual(c.violations(m), [])

    def test_oracle_crate_dev_dependencies_are_allowed(self):
        # The oracle's test-only crate uses tidb_query_expr and the production crate it tests
        # as dev-dependencies; the production crate and its users reach neither.
        oracle = pkg(ORACLE, "crates/expr-pushdown-oracle",
                     [("tidb_query_expr", "dev", None), ("tidb-expr-pushdown", "dev", None)])
        pushdown = pkg("tidb-expr-pushdown", "crates/expr-pushdown", [])
        planner = pkg("tidb-planner", "crates/planner", [("tidb-expr-pushdown", None, None)])
        self.assertEqual(c.violations(meta(EXPR, oracle, pushdown, planner)), [])

    def test_normal_dependency_on_the_oracle_crate_fails(self):
        oracle = pkg(ORACLE, "crates/expr-pushdown-oracle", [("tidb_query_expr", "dev", None)])
        planner = pkg("tidb-planner", "crates/planner", [(ORACLE, None, None)])
        server = pkg("tidb-server-bin", "crates/server-bin", [("tidb-planner", None, None)])
        errs = c.violations(meta(EXPR, oracle, planner, server))
        self.assertEqual(len(errs), 2)
        self.assertIn(f": tidb-planner -> {ORACLE}", errs[0])
        self.assertIn(f"tidb-server-bin -> tidb-planner -> {ORACLE}", errs[1])

    def test_dev_dependency_on_the_oracle_crate_is_allowed(self):
        # This script guards only the production build; check_layers.py forbids even this edge.
        oracle = pkg(ORACLE, "crates/expr-pushdown-oracle", [])
        planner = pkg("tidb-planner", "crates/planner", [(ORACLE, "dev", None)])
        self.assertEqual(c.violations(meta(oracle, planner)), [])

    def test_normal_dependency_of_a_production_crate_fails_for_it_and_its_users(self):
        pushdown = pkg("tidb-expr-pushdown", "crates/expr-pushdown", [("tidb_query_expr", None, None)])
        planner = pkg("tidb-planner", "crates/planner", [("tidb-expr-pushdown", None, None)])
        errs = c.violations(meta(EXPR, pushdown, planner))
        self.assertEqual(len(errs), 2)
        self.assertIn("tidb-expr-pushdown -> tidb_query_expr", errs[0])
        self.assertIn("tidb-planner -> tidb-expr-pushdown -> tidb_query_expr", errs[1])

    def test_normal_dependency_fails(self):
        m = meta(EXPR, pkg("tidb-executor", "crates/executor", [("tidb_query_expr", None, None)]))
        errs = c.violations(m)
        self.assertEqual(len(errs), 1)
        self.assertIn("tidb-executor -> tidb_query_expr", errs[0])

    def test_build_dependency_fails(self):
        m = meta(EXPR, pkg("tidb-executor", "crates/executor", [("tidb_query_expr", "build", None)]))
        self.assertEqual(len(c.violations(m)), 1)

    def test_renamed_dependency_fails(self):
        m = meta(EXPR, pkg("tidb-executor", "crates/executor", [("tidb_query_expr", None, "rpn")]))
        self.assertEqual(len(c.violations(m)), 1)

    def test_not_a_member_still_fails(self):
        # The test-only crate need not be a workspace member to be caught.
        m = meta(pkg("tidb-executor", "crates/executor", [("tidb_query_expr", None, None)]))
        self.assertEqual(len(c.violations(m)), 1)

    def test_transitive_through_vendored_crate_fails(self):
        aggr = pkg("tidb_query_aggr", "third_party/tikv/tidb_query_aggr", [("tidb_query_expr", None, None)])
        m = meta(EXPR, aggr, pkg("tidb-executor", "crates/executor", [("tidb_query_aggr", None, None)]))
        errs = c.violations(m)
        self.assertEqual(len(errs), 1)
        self.assertIn("tidb-executor -> tidb_query_aggr -> tidb_query_expr", errs[0])

    def test_transitive_through_dev_edge_is_allowed(self):
        aggr = pkg("tidb_query_aggr", "third_party/tikv/tidb_query_aggr", [("tidb_query_expr", None, None)])
        m = meta(EXPR, aggr, pkg("tidb-query-smoke", "crates/query-smoke", [("tidb_query_aggr", "dev", None)]))
        self.assertEqual(c.violations(m), [])

    def test_vendored_crates_themselves_are_not_checked(self):
        aggr = pkg("tidb_query_aggr", "third_party/tikv/tidb_query_aggr", [("tidb_query_expr", None, None)])
        self.assertEqual(c.violations(meta(EXPR, aggr)), [])


if __name__ == "__main__":
    unittest.main()
