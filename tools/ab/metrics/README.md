# tools/ab/metrics: runtime metrics parity (#1007)

tidb-rs exposes Go TiDB v8.5.8's Prometheus metrics under Go's names, labels and buckets
(`crates/metrics`, [ADR 0006](../../../docs/adr/0006-metrics.md)). `metrics_parity.py` checks
what the two servers actually expose after the same traffic: it runs one deterministic workload
against Go TiDB (A) and then against tidb-rs (B), scrapes both status ports' `/metrics` before and
after each run, and compares the two windows per metric family.

```sh
# The 1-TiKV cluster and data of tools/ab (sbtest.sbtest1, 100k rows, 8 regions)
scripts/playground.sh start
scripts/sysbench-prepare.sh -t 1 -s 100000 -r 8
# tidb-rs on 27001 (status 10081), and optionally a strict one on 27002 (status 10082)
target/release/tidb-server -P 27001 --pd 127.0.0.1:25379 --auto-tls=false &
TIDB_RS_NEW_STACK=strict target/release/tidb-server -P 27002 --status-port 10082 --pd 127.0.0.1:25379 --auto-tls=false &

tools/ab/metrics/metrics_parity.py --a 127.0.0.1:27000 --a-status 127.0.0.1:33080 \
    --b 127.0.0.1:27001 --b-status 127.0.0.1:10081 \
    --b-strict 127.0.0.1:27002 --b-strict-status 127.0.0.1:10082 \
    --json /tmp/metrics.json --dump-dir /tmp/metrics-pages
```

In the weekly build it is the `metrics` part (`tools/weekly/run.sh metrics <out-dir>`).

**Requirements:** `python3-pymysql`. The tests need nothing: `python3 tools/ab/metrics/test_metrics_parity.py`.

## The workload

One main connection to `sbtest`, autocommit, the steps in this order (`WORKLOAD` in the script):

| step | statements |
|---|---|
| `connections` | 3 connections closed with `COM_QUIT`, 1 dropped without it |
| `text point get` | `SELECT c FROM sbtest1 WHERE id = <id>` for 7 ids (some next to the region boundary at 12501) |
| `text range scan` | `SELECT id, k FROM sbtest1 WHERE id BETWEEN <lo> AND <hi> ORDER BY id`, 3 ranges |
| `prepared point get` | the point get through `COM_STMT_PREPARE` / `COM_STMT_EXECUTE` (7 ids) / `COM_STMT_CLOSE` |
| `prepared range scan` | the range scan the same way (3 ranges) |
| `syntax error` | `SELEC c FROM sbtest1 WHERE id = 1` (1064) |
| `show` | `SHOW DATABASES`, `SHOW TABLES` |
| `set` | `SET @metrics_parity = 1`, `SET NAMES utf8mb4` |
| `slow query` | `SELECT SLEEP(0.5)`: over the default `tidb_slow_log_threshold` (300 ms) on both sides |
| `kill query` | a second connection reads its `CONNECTION_ID()` and runs `SELECT SLEEP(5)`; after 1 s the main connection sends `KILL QUERY <id>` |

PyMySQL has no binary protocol, so the script sends `COM_STMT_*` itself over PyMySQL's packet
layer (every parameter a signed `BIGINT`).

Every statement's outcome (`ok` or `error <code>`) is recorded; an outcome that differs between
A and B is a difference too (`outcome`), since it moves different counters.

## Rounds

Before any round the workload runs once on every server (warm-up: region cache, schema,
statistics). Then each round runs the workload on A, then on B, never at the same time:

| round | A | B |
|---|---|---|
| `self-check` | Go TiDB | **the same Go TiDB**: the calibration (see below) |
| `tidb-rs` | Go TiDB | tidb-rs (`--new-stack=off`, the default), running only the steps it supports |
| `strict` | Go TiDB | tidb-rs with `--new-stack=strict` (with `--b-strict`), running only the steps it supports |

The warm-up on each tidb-rs is also a probe: a step any of whose statements it answers with 1235
(not supported: by the prototype, or under strict) is left out of that round on both sides, and
listed as `dropped_steps`. A feature tidb-rs has not ported is not a metrics difference, and the
counters it would move (errors, statement types) would otherwise hide the real ones. In the first
weekly run the prototype answered 1235 to `SHOW DATABASES`, `SHOW TABLES`, `SET @v = 1` and
`SLEEP()`; the strict tidb-rs to `SLEEP()`.

On each side: a scrape, an idle window (`--idle`, 35 s), a scrape, the workload, `--settle` (2 s),
a scrape. A series that moved in either side's idle window is **background** (Go's internal
sessions, its scrape counter, TSO and region-cache upkeep, its timers) and is left out of the
round on both sides. The idle window is longer than the longest Go timer that moves a compared
family (`BACKGROUND_PERIOD`, 30 s: the sysvar cache rebuild, `pkg/domain/domain.go:2041`; the
log-backup advancer ticks every 12 s), so each such timer fires in it at least once. With the
earlier 10 s window weekly run 48913481681 saw `tidb_domain_load_sysvarcache_total`
move in only one of Go's two self-check windows, and the advancer tick in Go's strict window only.

## The self-check calibrates

Go runs periodic jobs on timers of a minute and more, which no idle window can wait out: the GC
worker checks its leadership every minute and commits the lease through `internal_gc`
(`pkg/store/gcworker/gc_worker.go:128`, `:1384`), the TTL timer runtime refreshes every minute
(`pkg/timer/runtime/runtime.go:37`), stats health is refreshed every 20 stats leases (60 s,
`pkg/domain/domain.go:2806`), DistTask writes its node meta every 90 s, GC itself runs every
10 minutes. Whether one lands in a window is timing: the first weekly runs on PR #1009 found a
different one each time (a runtime gauge and the sysvar cache, then DistTask, then 25 series of
the GC worker and the TTL timer). So the self-check is not a gate for series; it calibrates:

- A series that Go's two self-check windows did not both move, or moved by different amounts
  where the amount is compared, is **unstable** in this run and listed (`unstable`).
- In the `tidb-rs` and `strict` rounds, an unstable series, or a series Go moves that the
  self-check did not see both windows move (it cannot be the workload's), is compared only by
  whether its family exists on B (`missing_on_b` still counts). It is listed as unstable for that
  round. Every other series is compared as below.
- The self-check still reports what is not timing noise: a family-level difference (`missing_on_b`,
  `only_on_b`, `type`, `help`, `label_names`), a statement `outcome`, and more unstable series than
  `--max-unstable` (40; the most seen was 25 in weekly run 48935021155), which means the harness or
  the cluster is not steady. That cap cannot be allow-listed.
- A series of `DELTA_FAMILIES` is never timing noise: those families count client statements and
  connections only (`CountStmtNode` returns for Go's internal SQL, `pkg/executor/compiler.go:193`;
  the non-prepared plan cache skips it, `pkg/planner/optimize.go:78`), so the workload alone moves
  them. If Go's two windows disagree on one, the self-check reports `unstable_deterministic`: the
  harness is the likely cause (the workload ran differently, a page was scraped at the wrong
  moment). It cannot be allow-listed either, and the report lists these series apart from the
  timing ones. `tidb_executor_expensive_total` is not a delta family for that reason: Go counts an
  expensive executor whenever one is built, for its internal SQL too (`pkg/executor/builder.go`).

With `--no-self-check` there is no calibration and every series is compared.

After B's run A is scraped once more: a family B has counts as one A has when A has it by then
(Go registers some families lazily, e.g. a client-go gauge that appeared between Go's two windows
of the first self-check).

## What is compared

For every family the workload moved on A, or moved on B when A has the family (in the tidb-rs
rounds, the series kinds only for stable series, see above):

| kind | difference |
|---|---|
| `missing_on_b` | the workload moved the family on A; B does not have it |
| `type`, `help`, `label_names` | the family's type, help text or label names (without `le` / `quantile`) differ |
| `series_only_a`, `series_only_b` | a label-value tuple the workload moved on one side only |
| `delta` | for the deterministic families of `DELTA_FAMILIES` (statements, commands, errors, disconnections, connections, plan cache): a series moved by another amount |
| `count` | for every histogram and summary: its `_count` moved by another amount (sums and buckets are not compared) |
| `outcome` | a workload statement ended differently |
| `unstable` | self-check only: more unstable series than `--max-unstable` |
| `unstable_deterministic` | self-check only: a `DELTA_FAMILIES` series Go's two windows moved differently |

and, whatever the workload did:

| kind | difference |
|---|---|
| `only_on_b` | B has a family A does not |

Families only A has that the workload did not move are listed per round (`only_on_a`), not
counted as differences.

## Allow-list

`expected.json` lists the tolerated differences, each with a one-line reason:

```json
{"family": "go_*", "kinds": ["missing_on_b"], "reason": "..."}
```

`family` is a glob and `kinds` the kinds of difference it covers (required, so that an entry
for one kind does not hide another, such as the family going missing); `match` (a regex searched
in the detail, e.g. `type=\"StmtExecute\"`) and `rounds` narrow it further. Every difference no entry covers is
printed as `NEW:` and saved under `new_differences`; entries that covered nothing are printed as
unused, so they can be removed. A real difference in tidb-rs is fixed, or filed as an issue and
listed here citing it.

## Exit status

- **1**: a difference `expected.json` does not list, in any round (in the self-check: a
  family-level difference, an outcome, an unstable deterministic series, or more unstable series
  than the cap);
- **2**: nothing new, but the run is incomplete: a scrape failed, the workload could not run on A,
  or it moved no family on A;
- **0**: every round ran and nothing new was found.
