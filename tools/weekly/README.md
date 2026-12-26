# tools/weekly: the weekly and nightly builds (#128)

`.github/workflows/weekly.yml` runs Go TiDB v8.5.8 and tidb-rs side by side on tiup playgrounds
(using the patched TiKV v8.5.8 pinned in `tools/tikv-patched.version`, verified at startup)
and writes one page of report.

| mode | when | parts | report |
|---|---|---|---|
| weekly | Fridays 09:00 UTC (18:00 JST), or by hand | ab, sysbench, faults, locks, metrics, tpch, tpcc, integrationtest, tiflash | artifact, job summary, comment on #54, tag `weekly-YYYY-Www` |
| nightly | 18:00 UTC (03:00 JST), or by hand | ab, locks | artifact, job summary |

The weekly build tests the binary to ship: `tidb-server` is built with a profile of a training load
(`tools/pgo/README.md`) and kept as the artifact `tidb-server-pgo`. The nightly build uses the
ordinary release build.

The parts run in parallel jobs, each against its own cluster (`run.sh <part> <out-dir>`). Every part
runs tidb-rs in one mode, `--new-stack=strict` (port 27001): a statement the new stack does not support
is answered with 1235, never by the prototype. The parts that measure speed (`sysbench`) or lock and
fault behaviour start it without `--route-trace` and without a slow log; the parts with a coverage
census (`ab`, `tpch`, `tpcc`, `integrationtest`, `tiflash`) need the route trace:

| part | what | cluster |
|---|---|---|
| `ab` | `tidb-ab` on the sysbench statements and `tools/ab/workloads/*.sql`; `classify.py` explains every text statement on Go TiDB and counts the verdicts per operator. Then the **imported corpus** (`tools/ab/workloads/imported/*.sql`, #1006): Go TiDB against itself (`ab-imported-selfcheck-<workload>/`, the harness self-check; any mismatch is RED), then against the same tidb-rs (`ab-imported-<workload>/`, census layer `imported-fallback`: the name is from an earlier mode), judged against `imported-expected.json` (see below) | 1 TiKV |
| `sysbench` | `oltp_point_select` and `oltp_read_only`, 1 and 8 threads, Go TiDB then tidb-rs; B/A QPS, p50 / p99, CPU | 1 TiKV |
| `faults` | `tools/ab/faults/run.sh` (needs passwordless sudo, which GitHub's hosted runners have) | 3 TiKV |
| `locks` | `tools/ab/locks/mixed_locks.py` with `lockgen` | 1 TiKV |
| `metrics` | `tools/ab/metrics/metrics_parity.py` (#1007): one deterministic workload (connections, text and prepared point gets and range scans, a syntax error, `SHOW`, `SET`, a slow query, a `KILL QUERY`) against Go TiDB and tidb-rs, one after the other; both status ports' `/metrics` compared per family the workload moved: type, help, label names, label values, the deltas of deterministic counters and histogram `_count`s. Rounds: Go against itself (the calibration: series Go's two windows move differently, from its periodic background jobs, are unstable and compared in the tidb-rs round only by whether their family exists; more than 40 is RED, and so is any unstable series of the deterministic `DELTA_FAMILIES`, which points to the harness), then tidb-rs (the steps it does not answer with 1235). A difference `tools/ab/metrics/expected.json` does not list is RED; the scraped pages are kept, gzipped, in `metrics-pages/` | 1 TiKV |
| `tpch` | TPC-H queries 1-22 (`tpch/queries.sql`, from go-tpc) on `tiup bench tpch prepare --sf 1` data: `tidb-ab` result comparison and per-query time on both sides (`tpch_time.py`, median of 3), then the plan digest and slow log comparison (below) on a restarted tidb-rs. SF 1 because `tiup bench` takes an integer scale factor; loading takes about 6 minutes | 1 TiKV |
| `tpcc` | TPC-C read workload (`ab tpcc`, #626) on `scripts/tpcc-prepare.sh` data (`W=1`, 4 splits): `tidb-ab` result comparison + `classify.py` (census layer `tpcc-strict`), with the boundary stubs named by the 1235 answers; `latency.json` has every statement's round trip on both sides per transaction type (#722) | 1 TiKV |
| `integrationtest` | TiDB v8.5.8's `tests/integrationtest` (shallow, sparse clone of pingcap/tidb) through `ab integrationtest` in hybrid mode: every statement on Go TiDB, the reads also on tidb-rs and compared; the playground gets `tools/ab/integrationtest.toml`, `TZ=Asia/Shanghai`. All 246 test files, see below | 1 TiKV |
| `tiflash` | TPC-H queries 1-22 (SF 1, as the `tpch` part) with a TiFlash replica on every table (`ALTER TABLE … SET TIFLASH REPLICA 1`; waits until `information_schema.tiflash_replica` shows `AVAILABLE = 1`, `TIFLASH_WAIT` seconds, default 1200). Go TiDB keeps its default session settings; `tiflash_tpch.py engines` records the engine of Go's plan per query (`tikv`; `tiflash`: a cop / batchCop task on TiFlash; `mpp`: an `mpp[tiflash]` task). Then `tidb-ab` against tidb-rs (census layer `tiflash-strict`); `tiflash_tpch.py report` joins the census per query: new stack, or the blocker (a block name such as `DEF.MPP`, the deferred TiFlash / MPP block, or `D10.1`; `prototype-rejected`; `pre-routing failure`), and whether the rows equal Go's (`tiflash-queries.json`, `tiflash-queries.md`). **The progress number of the TiFlash / MPP slice** is `not_new_stack`: the statements (both protocols) that do not run on the new stack, with the breakdown `by_blocker` (`mpp_fallbacks` is its `DEF.MPP` line); it goes to 0 when the slice is done. `tiflash-expected.json` is its ratchet (written with `tiflash_tpch.py report --write-expected`): the part is RED when a statement gets worse than it (new stack → a blocker; missing from the run, skipped or an error, i.e. no longer measured; rows no longer equal to Go's) or `not_new_stack` rises; only a move to the new stack or to another blocker counts as improved; an improvement is listed, and the file is then lowered by hand. The report also lists the queries **lost with TiFlash**: those the `tpch` part runs on the new stack, equal to Go, but this part does not. A mismatch is RED as in every part; 1235 answers are not. **EXPLAIN** (spec `specs/DEF.MPP-mpp-planner/spec.md` §6.1, part MP0): `tiflash_tpch.py explain` runs `EXPLAIN` (default format) of every query on Go TiDB and on tidb-rs (after the setup section and one warm-up pass on both sides, which loads the statistics) and compares the column names and every row, whole, in order: plan ids, `task`, `access object`, `operator info` exactly; the one normalization is `estRows`, compared within a relative 1e-4, because Go v8.5.8's own `estRows` above some joins varies run to run (Q3, Q7, Q8, Q10, up to 2.1e-5; e.g. Q10 `149997.00` / `150000.00` in one session). Not `tidb-ab`: its file mode never sends `EXPLAIN` to tidb-rs. Per query `explain`: `equal`, `differs` (the new stack planned it, another result; the first difference is in `tiflash-explain.json`), `blocked:<block>` (the new stack stopped at a boundary stub, from its route trace), `prototype` (the router left it to the prototype), or `unmeasured:<why>`. The **Go-vs-Go self-check** (`tiflash_tpch.py explain` without `--b`: Go against itself in a second session, `tiflash-explain-self.json`) must be all `equal`, else the part is RED (the comparison is not stable). `tiflash-expected.json` has `explain` per query and `explain_equal` (the count of `equal`): a query whose state ranks lower (equal > differs > blocked > prototype > unmeasured / missing) or fewer `equal` is RED; a higher rank, another block, or more `equal` is listed as improved (rewrite the file). The first `explain` values (2026-12-07) were not measured against tidb-rs: the 12 queries tidb-rs stops at a planner boundary (D10.1, DEF.MPP, D10.7) are re-planned on TiKV paths by the TiFlash re-plan (ruling R62, #868), so they are `differs`; the other 10 are `prototype`; to be confirmed by the next weekly run; the Go side was checked on a local TiFlash playground (all 22 queries `mpp`, self-check 22 of 22 equal over 3 runs) | 1 TiKV + 1 TiFlash (`scripts/playground.sh -f 1`) |

`report.py` turns the parts' JSON into the report:

- the verdict, commit, and the TiKV build in use (recorded from each part's PD check);
- the status of every part;
- per suite: status, results (match / mismatch, or errors, wrong reads, lock cases), p50 / p99 latency of Go TiDB and tidb-rs (sysbench: per event from sysbench's `--histogram`; TPC-H: over the per-query times; TPC-C: per statement and transaction type, from `ab tpcc`'s `latency.json`, #722; faults and locks are correctness scenarios and not timed) and CPU seconds of each server over the part (`<part>-cpu.tsv`);
- **statements off the new stack**, per part (see below);
- agreement per operator (Go's plan), and which operators tidb-rs executed for the first time this week;
- the new stack (VS1, `specs/VS1-vertical-slice/plan.md` §7.2): how many statements of the `ab` part ran on the new stack, the routes and their reasons (`tidbrs_route_total{engine, reason}`), the boundary stubs named by its 1235 answers, and the agreement per VS1 operator. Its `unsupported` statements are expected and never a failure; a mismatch is RED like any other;
- sysbench B/A ratios;
- TPC-C: verdicts per template, and statement latency per transaction type (p50 / p95 / p99 of Go TiDB and tidb-rs, over the statements both answered; #722);
- the fault scenarios;
- the lock cases;
- the metrics parity rounds: families compared, new and allowed differences, unstable series (timing) and unstable deterministic series (harness), and the new ones;
- the integration tests: reads sent to tidb-rs and their verdicts, agreement on what tidb-rs
  executed, the mismatches, the session statements tidb-rs rejected and the reads skipped
  because of them, the top `unsupported` reasons and tidb-rs errors, and the tests
  with the most mismatches / unsupported statements.

It compares with two earlier runs of the same mode, and names each (title, verdict and run id, from its own `report.md`):

- the **last run**: the `<mode>-results` artifact of the newest completed run on `main`, whatever its verdict; a cancelled run, or a dispatch on another branch, is never the last run, and a dispatch on another branch is compared with `main` (#722). Every run keeps its own, 90 days. "Against the last run" and the "last run" columns use it (#510: they used to compare with the baseline, so the week-48 report compared with week 46, the last GREEN week, not with week 47);
- the **baseline**: the `<mode>-baseline` artifact (also of a completed run on `main`), uploaded only by GREEN runs (or by a manual run with `accept_baseline`, never a RED one), kept 90 days. What is still worse than it is listed under "Against the baseline" and keeps the run REGRESSED, so a regression stays reported until it is fixed or accepted, even when the last run was already as bad.

A scheduled run that is not posted in full (the nightly) and turned RED (the last run of the same mode was not RED, or there is none) posts a short notice on #54 with the failing parts and the run's link (`turned-red.md`, written by `report.py`).

A wrong result in the raw data (a mismatch, a wrong fault-scenario read, a lock case that differs) makes the run RED whatever the part's exit status; `test_report.py` covers the verdicts and runs in CI.

**Verdict** (first line of the report, exit status of `report.py`):

- **RED:** a wrong result, a mismatch (also of an integration test, unless accepted in `integrationtest-expected.json`; of the imported corpus, unless accepted in `imported-expected.json`; any mismatch of the imported corpus's Go-vs-Go self-check), a new inconsistency, more statements off the new stack than `new-stack-expected.json` allows, or a failed coverage census (incomplete, a negative control that passed or did not run, a missing census, unknown layer names; `docs/testing/coverage-census.md`). The run fails and no tag is pushed.
- **INCOMPLETE:** a part did not run fully: skipped, failed to set up, missing, or with too few results (an empty `ab` workload, a sysbench workload × thread count without both sides, fewer than 18 lock cases). This is not a pass.
- **REGRESSED:** compared with the last run or the baseline, an operator is no longer executable on tidb-rs, `unsupported` statements increased (for the integration tests: over the tests both runs ran; there also the reads skipped as `session diverged`), the new stack executed fewer statements of a workload both runs ran (`ab-strict-new.tsv`), or a sysbench B/A ratio dropped by more than 15%.
- **GREEN:** otherwise.

INCOMPLETE and REGRESSED show as a warning (a failed `continue-on-error` step). The weekly tag gets a `-incomplete` / `-regressed` suffix.

Locally:

```sh
cargo build --release -p tidb-server-bin -p tidb-ab
tools/weekly/run.sh ab /tmp/weekly/ab
python3 tools/weekly/report.py --in /tmp/weekly --parts ab --out /tmp/weekly/report.md
```

Next to another playground on the default ports, give the part another offset and tag:
`WEEKLY_PORT_OFFSET=33000 WEEKLY_TAG=my-tiflash tools/weekly/run.sh tiflash /tmp/weekly/tiflash`
(Go TiDB on 37000, PD on 35379; the tidb-rs port 27001 does not move). The `tiflash` part
needs `tiup install tiflash:v8.5.8` (darwin/arm64 and linux builds exist).

**Statements off the new stack.** A strict tidb-rs must answer every statement itself or refuse it,
so the report counts what did not: for a part with a coverage census, the statements on its
`fallback` path (run by the prototype, or refused with 1235 in its place; the harness's own
statements are not in it); for `sysbench`, `locks` and `faults`, which run without the route trace,
`tidbrs_route_total{engine="poc"}` (`<part>-strict-routes.txt`), which does count the harness's own
statements. `new-stack-expected.json` holds the number each part may have: more is RED, fewer is
reported so that the file is lowered by hand, `null` is reported only (no number measured yet). The
`tiflash` part has its own ratchet, `tiflash-expected.json`.

**Runs from before the one mode.** Earlier runs had `off`, `fallback` and strict rounds side by side.
Such a run can still be the last run or the baseline: what a strict round measured (`ab`, `tpcc`,
`tiflash`) is compared, `sysbench` is compared with its `fallback` round, and the rest shows as `n/a`.
`run.sh` marks a run of today with `"new_stack": "strict"` in every `<part>.json`.

**Plan digests** (#854; ROADMAP §7.2 layer 1; method: `specs/D14.2-stmtsummary/spec.md` §2.3).
The `tpch`, `tpcc` and `ab` parts compare the plan digests of the new stack with Go's: Go TiDB
shows a statement's plan digest only in `information_schema.statements_summary` (and the slow
log's `Plan_digest`), and the new stack fills the same summary. `tpch` adds a round against a
restarted tidb-rs (each query once per side, text protocol, after clearing Go's
summary); `tpcc` and `ab` use their only round (`ab`: one workload per `ab` run, by
`EXEC_COUNT` snapshots, and only the statements `ab` sent to both servers, by Go's
`TIDB_ENCODE_SQL_DIGEST` of its `results.jsonl`). `tools/weekly/plan_match.py collect` joins
both summaries' reads on the SQL digest and compares the set of plan digests per SQL digest:
`match`, `partial` (a subset, every plan equal), `mismatch`, `missing` (not finished on the new
stack); the match rate is match / SQL digests Go ran (`plan-match-<workload>.json`; the report's
"Plan digests" section and `plan-match.json`). `plan-digest-expected.json` is the ratchet: a SQL
digest that does not match and is not listed with that status, or a listed one Go no longer
ran, is RED; regenerate it with `plan_match.py expected --in <run dir> --expected
tools/weekly/plan-digest-expected.json --out tools/weekly/plan-digest-expected.json`. A part
without its comparison is INCOMPLETE.

**Plan stability baseline** (#856; ROADMAP §7.2 layer 3).
Separate from #854 (`tidb-rs` vs Go), `tools/weekly/plan-stability-baseline.json` stores
`tidb-rs`'s known plan digest set per SQL digest on the three benchmark
workloads (`tpch` 22 queries, `tpcc`, `sysbench`). Reusing the `plan-match-*.json` files
already collected by `plan_match.py collect` (zero extra workload runs), `report.py` compares
each run's `rs` plan digest sets against `plan-stability-baseline.json`, writes a "Plan stability"
section and `plan-stability.json`, and raises a yellow `REGRESSED` warning only when a SQL digest
produces a **new plan outside its baseline set**, produces **no new-stack plan at all** (`rs: []`),
or is **added/missing** relative to the baseline. Seeing a non-empty strict **subset** of a
statement's known baseline plans is reported as an informational `subset` count, not `REGRESSED`
(this handles statements whose optimizer naturally alternates between two known plans across
fresh clusters, such as TPC-C `39601b01e7dd` and `f920ab28ad8e`, without hiding a regression to
a third plan).

Because the check runs in the weekly CI workflow (a PR author normally does not have a local
`<run-dir>`), update the baseline after a weekly run flags drift by downloading the `part-*`
artifacts from that workflow run and refreshing the committed file (after explaining the
intentional plan change in the PR body). `plan_match.py baseline` **merges by default**
(`--merge`), preserving known alternate plans across runs so a single-run refresh cannot drop
alternates (such as TPC-C `39601b01e7dd` / `f920ab28ad8e`). To retire an obsolete plan, remove
that digest manually from its entry; `--replace` rebuilds touched workloads from scratch and
drops any alternate plan not seen in that single run:

```sh
gh run download <weekly-run-id> -n part-tpch -n part-tpcc -n part-ab -D /tmp/weekly-artifacts
python3 tools/weekly/plan_match.py stability --in /tmp/weekly-artifacts
# Default (--merge): union observed plans into existing entries without dropping alternates:
python3 tools/weekly/plan_match.py baseline --in /tmp/weekly-artifacts --merge \
    --baseline tools/weekly/plan-stability-baseline.json \
    --out tools/weekly/plan-stability-baseline.json
# Only if intentionally rebuilding a workload from scratch (drops unseen alternates):
python3 tools/weekly/plan_match.py baseline --in /tmp/weekly-artifacts --replace \
    --baseline tools/weekly/plan-stability-baseline.json \
    --out tools/weekly/plan-stability-baseline.json
```

**Slow log & statements summary** (#887; `specs/D14.2-stmtsummary/spec.md` §5.6).
The `tpch`, `tpcc` and `ab` parts also compare the slow log and `information_schema.statements_summary_history`
of tidb-rs against Go TiDB field by field (`tools/weekly/slowlog_match.py`). Each part
starts both Go TiDB and tidb-rs with full stats loading (`lite-init-stats = false`,
`force-init-stats = true`) plus `--log-slow-query` on tidb-rs, sets
`SET GLOBAL tidb_slow_log_threshold = 0` on both servers and reads it back (INCOMPLETE if either
fails), sync-loads all column and index histograms for the workload database on both servers
(`slowlog_match.py setup --db`, #891, so `Binary_plan` `estCost` does not depend on which columns
earlier rounds touched), snapshots byte offsets and summary counters
before each workload, and after the workload pairs slow log records by `(Digest, SQL, Prepared)`
(k-th to k-th) and summary deltas by `(SCHEMA_NAME, DIGEST, PLAN_DIGEST)`. `Plan` and `Binary_plan`
are decoded by the Go server (`tidb_decode_plan`, `tidb_decode_binary_plan`), dropping `actRows`,
`execution info`, `memory`, `disk` and comparing `estRows` / `estCost` within `1e-4`; fields listed
in `# Blocked_fields:` count as `blocked`. `slowlog-expected.json` is
the ratchet (`workloads` for slow log and `summary` for statements summary, both aggregated per
SQL digest while summary rows are still joined per `(SCHEMA_NAME, DIGEST, PLAN_DIGEST)`): any
unlisted `mismatch` or `blocked` field, any `rs_only` record/row, any digest whose pairing
regresses (`_pairing`: `full -> partial/missing` or `partial -> missing`), or a listed digest
no longer seen in Go, is RED; regenerate
with `slowlog_match.py expected --in <run dir> --expected tools/weekly/slowlog-expected.json --out
tools/weekly/slowlog-expected.json`. The report adds a "Slow log & statements summary" section and
writes `slowlog-match.json`.

**TPC-H and ordering.** Q3, Q10 and Q18 end with `ORDER BY … LIMIT` on keys that can tie. Once tidb-rs runs them, ties may come back in a different order, or a different row may fall at the limit, and that would show as mismatches. When that happens, append the primary key to their `ORDER BY` in `tpch/queries.sql`, on both sides, so the order is total.

**Imported corpus.** `tools/ab/workloads/imported/{expr,query,table}.sql` are written by
`import_corpus.py` there from the vendored differential corpus (`tools/ab/corpus/ngaut-difftests`,
#1006). The `ab` part runs each twice: Go against Go, where every statement must agree (a
statement that does not is dropped in the importer's `excluded.tsv`, never accepted here), and
against tidb-rs. There a `mismatch` is RED unless
`imported-expected.json` lists it: per workload, keyed by `<template>: <query>` (the template is
the corpus file, so the key survives a re-import that moves lines), with a one-line `reason` and
the `issue` of the tidb-rs bug. A listed statement that matched, or did not run, is reported for
removal (not a failure). `unsupported` (1235) is counted, not a failure.

**Integration tests.** Only autocommit reads run on tidb-rs; a statement tidb-rs answers with
1235 (`ER_NOT_SUPPORTED_YET`) is `unsupported`, counted and shown but not a failure, and
`b_error` (tidb-rs failed otherwise) is shown too. The verdicts come from
`ab-integrationtest/results.jsonl` (`tools/ab/README.md`, "Integration tests").

A read an approved ruling of the divergence ledger covers is `ruled` (`docs/testing/rulings.md`):
shown and counted, not RED. A weekly (full) run also writes `rulings-run.tsv`, kept as the
`weekly-rulings-hits` artifact; the report audits the ledger over the last N full runs (N =
`[audit] runs` in `docs/testing/rulings.toml`; the earlier runs are completed, not cancelled runs on
the default branch, as for the "last run" and baseline, #736): a ruling the comparator can match that had no hit
in any of them is RED, an expired cosmetic ruling a warning (REGRESSED).

A `mismatch` makes the run RED unless it is listed in `integrationtest-expected.json`: accepted
mismatches keyed by `test:line` (the tests are pinned to v8.5.8, so lines are stable), each with
a `class` (`bug`: a tidb-rs bug, with the `issue` that tracks it; `nondeterministic`: an answer
that varies between runs, such as a row order the test does not fix or Go's per-run
`[conn=<id>]` (#812)), a one-line
`reason` and, for entries added since #749, a `category` (`explain-only`, `warning/error`,
`existing issue`, `harness`). Listed mismatches are counted as
known; a listed statement that ran on tidb-rs and no longer mismatches is reported as "fixed,
remove from integrationtest-expected.json" (not a failure): delete the entry. A `nondeterministic`
entry that matched is not listed there, since it may mismatch again next run: the report only
counts such entries ("Nondeterministic entries that matched this run"; #1046). Mismatches the
harness causes are fixed in `ab`, not listed: for example `ab` skips the reads of a connection
whose session diverged (tidb-rs rejected a result-affecting `SET` / `USE`; `tools/ab/README.md`),
and the plans and variable reads that a rejected plan setting or a direct privilege-table write
changes by construction (`rejected setting in effect`, `privileges diverged`; counted on their
own line, #749). Those skips must not hide defects, so the report counts them, lists the rejected session
statements with the reads skipped after each (statements not rejected in the previous run are
marked **new**), and an increase over the tests both runs ran is REGRESSED. A rejected `USE`
also counts as a tidb-rs error. Plan-source reads (`@@last_plan_from_cache`,
`@@last_plan_from_binding`) skipped after a session binding that ran on A only are counted on a
line of their own: that statement was not rejected.

`ANALYZE` runs on Go TiDB only; tidb-rs loads the statistics it wrote on its next stats lease
(3 s by default), so an `EXPLAIN` right after it showed `stats:pseudo` on tidb-rs (#811). The
part starts tidb-rs with a config file setting `[performance] stats-lease = "$IT_STATS_LEASE"`
(default `100ms`; Go's config item, there is no command-line flag for it) and `ab` waits
`--analyze-wait-ms $IT_ANALYZE_WAIT_MS` (default 200, about two leases) after each `ANALYZE`
that succeeded on Go; the suite's ~270 `ANALYZE` statements add about a minute.

`ddl/index_modify` turns `tidb_ddl_enable_fast_reorg` on, and Go TiDB then refuses `ADD INDEX`
(8256, "no enough space") when the disk under its `temp-dir` has less than 10% free; the reads
after such an `ALTER` would differ (listed entries would come out as "fixed"). So `run.sh` gives
Go TiDB a `temp-dir` on `/dev/shm` when there is one.

Which tests: all 246 files (about 50k statements, 17k reads sent to tidb-rs). Files with
`ANALYZE` or `cluster_*` tables used to be skipped: for those Go TiDB calls every TiDB server's
status port, and until #175 tidb-rs's did not answer, so each such statement took about 40 s.
The whole part took about 21 minutes locally (20.8 of them in `ab`); `IT_BUDGET` (default 40
minutes) stops `ab` early and reports the part as incomplete with what it ran. `IT_TESTS`
selects other tests (names or `prefix/`), `IT_TIDB_DIR` uses an existing checkout instead of
cloning.
