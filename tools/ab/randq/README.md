# Random queries against Go TiDB

`gen.py` writes random read-only statements over four small tables with every column type; `ab`
runs them on Go TiDB (A) and tidb-rs (B) and compares rows, metadata, errors and warnings. The same
seed always gives the same statements, so a seed and a line number are enough to repeat a finding.
Not a port of a Go tool.

```sh
export A=127.0.0.1:4000 B=127.0.0.1:4001         # Go TiDB, tidb-rs, same cluster
cargo build --release -p tidb-server-bin -p tidb-ab     # tidb-ab's binary is target/release/ab
tools/ab/randq/run.sh setup                      # (re)creates database randq through A
tools/ab/randq/run.sh 2000 1 2 3 4               # 2000 queries for each seed, seeds in parallel
VARS=1 tools/ab/randq/run.sh 2000 5 6            # with random session variables
tools/ab/randq/triage.py target/randq/{1,2,3,4}  # what is worth reading
tools/ab/randq/triage.py --group warnings target/randq/1

# parameters and the plan cache (PREPARE, EXECUTE three times); EXPLAIN text
tools/ab/randq/params.py -a $A -b $B 500 target/randq-params 1 2
tools/ab/randq/params.py -a $A -b $B --explain 500 target/randq-explain 1 2
```

What it covers: expressions of every type family up to three levels deep (`functions.txt`: one line
per function, add new ones there), index-friendly conditions, subqueries, joins of up to three
tables with hints, aggregation and `ROLLUP`, window functions, set operations and CTEs; clustered,
nonclustered, prefix, expression and unique indexes and a range-partitioned table.

## Reading the result

- `triage.py` only sorts. `equal` and `other row` hold differences that random queries cause by
  themselves (its `--help` says which); that is not proof of equality, so read them now and then.
- `shown` still has some noise: which of two equal decimals of different scale a tie or a group
  returns (#1721), and which of two failing rows gives the error.
- Reduce a finding by hand on both servers before you call it a bug. Check Go against the MySQL
  manual too: several differences were Go bugs (#1720, #1721, #1722, #1727).
- `@@last_plan_from_cache` 0 on tidb-rs only: plans with window functions or `ROLLUP` are not cached
  there. For other statements first check that the instance plan cache is not full.
- Known text differences of `EXPLAIN` are listed in #1723.

## Changing the generator

Any change to `gen.py` or `functions.txt` changes the statements of every seed. When you report a
finding, give the statement, not only the seed.

`python3 tools/ab/randq/test_randq.py` tests the generator and `triage.py` without a server.
