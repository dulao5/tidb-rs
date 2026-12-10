# tidb-rs

A Rust port of the TiDB SQL layer, following Go TiDB v8.5.8 exactly (bugs included, unless a
recorded ruling says otherwise). It runs as a read-only node next to Go TiDB in the same
cluster; writes, DDL and ANALYZE stay with Go TiDB. Results are compared with Go statement by
statement (`tools/ab`, nightly and weekly runs) and must match.

**Start here**: [docs/architecture/](docs/architecture/README.md) (architecture, engineering
process, tech debt and performance plan, with HTML diagrams), then
[CONSTITUTION.md](CONSTITUTION.md) and [CLAUDE.md](CLAUDE.md).

## Status

One `tidb-server` binary carries two stacks:

- **New stack** (`crates/*` ranked in `layers.toml`, ranks 0–16): ported block by block from Go
  v8.5.8, every function marked `// go: <Func> L1|L2`. Covers the read path: MySQL protocol,
  session and system variables, parser, the logical and physical optimizer (cost model v2,
  cardinality, ranger, join reorder), executors (point get, table/index readers, IndexLookUp,
  hash, merge, index lookup and index hash joins, Apply, aggregation, sort/TopN, CTE, set operations, EXPLAIN ANALYZE),
  instance plan cache, coprocessor cache, statistics and InfoSchema v2 caches. Anything not
  ported yet is an explicit boundary that returns error 1235 naming the block it waits for.
- **PoC stack** (`crates/poc/*`, frozen since 2026-12-01): the original prototype; only crash and
  correctness fixes. It still hosts the server entry point and the router.

The router picks a stack per statement: `--new-stack=off` (default, PoC only), `fallback` (new
stack, falling back to the PoC before execution when a boundary is hit) or `strict` (new stack
only; benchmarks and comparisons use this mode). Progress counts only statements the new stack
runs in strict mode with results equal to Go.

Not ported (done by Go TiDB in the same cluster): writes and transactions beyond reads, DDL,
ANALYZE. Not yet ported: TiFlash/MPP execution, hash join v2, the IndexMergeJoin executor, spilling to disk, window executors, JSON
functions, generated columns, IndexMerge execution, cached/temporary tables, stale read,
non-prepared plan cache. Live progress: <https://dulao5.github.io/tidb-rs-tracker/progress/>.

## Performance

Measured in strict mode against Go TiDB v8.5.8 on the same cluster (details:
[docs/architecture/engineering.md](docs/architecture/engineering.md) §9):

| workload | result |
|---|---|
| TPC-H SF1, 22 queries | rows, plan digests and EXPLAIN identical to Go; total time 0.96× Go |
| prepared point get | throughput 1.08× (1 thread) / 1.06× (8 threads); CPU per statement 61 µs vs 75 µs; allocations per statement 302 vs 224 (not yet passing) |
| hash aggregation | process CPU 0.30–0.60× Go, peak memory 0.9 GB vs 2.8 GB |

## Roadmap

[specs/ROADMAP.md](specs/ROADMAP.md) has the phases (P1–P5) and blocks; the performance plan and
the evidence-triggered redesigns are in [docs/architecture/engineering.md](docs/architecture/engineering.md) §9.4.
Longer-term goals: problems that are hard in Go TiDB (cached tables, very large InfoSchema,
GC-heavy caches, SIMD, JSON), TiProxy routing between Go TiDB and tidb-rs, and modern SQL
syntax.

## Porting rules

After the prototype, tidb-rs is ported from Go TiDB v8.5.8 by plan, block by block, keeping the Go
structure. The rules are in [CONSTITUTION.md](CONSTITUTION.md) (Chinese); the method and phases in
[docs/porting/methodology.md](docs/porting/methodology.md); deliberate deviations from Go are listed in
[specs/exceptions/](specs/exceptions/README.md). The Go source tree is pinned in `tidb-reference.lock` and
obtained with `scripts/tidb-reference.sh`; local worktrees share one cargo target directory
(`scripts/shared-target.sh`). See [docs/porting/reference-tree.md](docs/porting/reference-tree.md).

## Glossary of IDs

IDs used in docs, issues, PRs and code comments, and where each is defined:

| ID | Meaning | Defined in |
|---|---|---|
| **P0–P5** | Porting phases: P0 preparation (charter, roadmap, foundation designs); P1 foundations (types, encoding, expression framework, system variables); P2 read path; P3 optimizer; P4 executors and the session main flow; P5 periphery (string / time / misc functions, SHOW / EXPLAIN / SET, memory tables, privileges, bindings, observability, HTTP API) | [specs/ROADMAP.md](specs/ROADMAP.md) §1–2 |
| **Dxx.y** (e.g. D06.4, D10.6) | A porting **block**: a group of Go functions, usually one package, ported as a whole. `Dxx` is the domain (D00 base, D01 types and encoding, D05 session, D06 metadata, D07 storage access, D08 expressions, D09 plan building and logical optimization, D10 physical optimization: ranger, cost, cardinality…, D11 statistics, D12 executors, D13 plan cache and hints, D14 execution stats, D15 memory…), `.y` the block within it. Each block has `specs/Dxx.y-<name>/` | [specs/ROADMAP.md](specs/ROADMAP.md) §4 |
| **Layers L1–L4 in ROADMAP tables** | Dependency layers **within** a phase: L1 first, same layer in parallel. Not the porting levels below | [specs/ROADMAP.md](specs/ROADMAP.md) §4 |
| **L1 / L2 / L3** (code markers `// go: Func L1`) | Porting **levels**: L1 faithful port (Go unit tests pass unchanged once carriers are mapped); L2 Rust-style rewrite with the same semantics; L3 replaced by a same-origin Rust implementation (e.g. client-rust), needs an ADR | [CONSTITUTION.md](CONSTITUTION.md) art. 2 |
| **M-xxx** (e.g. M-FT, M-SHARE, M-CH) | Global **mapping rules**: how a Go idiom is always rewritten in Rust (e.g. M-FT: an expression's `FieldType` is copy-on-write). Markers read `L1 [M-FT]` | [docs/porting/mappings.md](docs/porting/mappings.md) |
| **N0–N13** | **Foundation design** specs (plan representation, session context, concurrency, expression evaluation, chunk, system variables, observability, resource control, shared metadata…). They are exceptions; once approved, the N series and A1, A4 are irreversible (charter art. 3.5) | [specs/exceptions/README.md](specs/exceptions/README.md) |
| **A1–A6** | Implementation **exceptions** (memory model, execution model, caches, JSON, SIMD, zero-copy reads); A1 and A4 are irreversible like the N series | same |
| **B1–B5 / C1–C3 / D1** | Feature exceptions: B = features not ported, C = new features, D1 = out of scope (TiFlash / MPP). D1 is not a block ID | same |
| **X, EXC.\*, DEF.\*** | Pseudo-blocks used in stubs and ROADMAP: X = not ported (DDL, write path, ANALYZE…; done by Go TiDB in the cluster); EXC.B = paths dropped by exceptions B1–B5 (cascades, cost model v1, static partition pruning); DEF.MPP = deferred (TiFlash / MPP) | pseudo-block table at the end of [specs/ROADMAP.md](specs/ROADMAP.md), [CONSTITUTION.md](CONSTITUTION.md) art. 4 |
| `blocked-by:Dxx.y` / `blocked("Dxx.y")` | Boundary stub: not ported yet, waits for that block; registered in the tracker's `data/stubs.tsv` | same |
| **Q1–Qn** | Settled methodology questions (baseline version, optimizer scope, types and encoding…) | [docs/porting/methodology.md](docs/porting/methodology.md) |
| **ADR nnnn** | Architecture decision record | [docs/adr/](docs/adr/) |
| **VS1-nn**, **C2a / C2b** | Tasks of the VS1 vertical slice and its checkpoints (C2a: point queries end to end; C2b: scan-type queries) | [specs/VS1-vertical-slice/](specs/VS1-vertical-slice/plan.md) |
| **T1–Tn** | Task numbers inside one block's spec | each block's `specs/Dxx.y-*/tasks.md` |
| **govec** | Differential tests against Go: vectors generated by Go v8.5.8, replayed by Rust | [tidb-rs-tracker](https://github.com/dulao5/tidb-rs-tracker) |
| **converge** | Block progress: functions ported / stubbed / not ported (`scripts/converge.py`) | [docs/porting/methodology.md](docs/porting/methodology.md) |
| Main labels | `block` needs the owner's decision; `upstream-pitfall` upstream Go TiDB issue; `depth` vertical work beyond the operator layer; `deferred` decided, done in a later block; `plan` plans and milestones; `arch-review` weekly architecture review and follow-ups; `showcase` engineering worth showing | [all labels](https://github.com/dulao5/tidb-rs/labels) |

## Layout

```
crates/<crate>      new-stack crates; ranks and allowed dependencies in layers.toml
                    (server 16, session 15, executor 14, planner 13, ...; see docs/architecture)
crates/poc/*        frozen PoC stack; crates/poc/server holds the tidb-server entry point
                    (`tidb-server --help`) and crates/poc/session the router
crates/parser       SQL parser ported from TiDB's parser.y (see crates/parser/README.md)
crates/mysql-protocol, crates/meta, crates/distsql, crates/sql
                    PoC-era crates still used by the PoC stack
third_party/tikv    TiKV's tidb_query_* crates, vendored unmodified; used as test oracles
tools/ab            A/B harness: same queries on Go TiDB and tidb-rs, compares rows, column
                    metadata and errors (see tools/ab/README.md)
tools/weekly        nightly / weekly runs and their report (ab, sysbench, tpch, tpcc, ...)
tools/parser-port   converters that regenerate the parser's inputs from the Go tree
scripts             reference tree, layer / stub / ruling checks, playground helpers
specs/              one directory per block: spec.md (Chinese) + tasks.md
docs/               architecture, ADRs, porting method, testing, process
```

Building needs a C++ compiler, CMake, protoc (>= 3.1) and OpenSSL (grpcio-sys and openssl-sys are
pulled in by the vendored crates via tipb). With libstdc++ 13 or newer (GCC 13+, or clang
using it), grpcio-sys's bundled abseil fails to compile because the standard headers no longer
include `<cstdint>` indirectly; build with `CXXFLAGS="-include cstdint"`.

Checks (first-party crates only for fmt/clippy; vendored code keeps TiKV's style):

```
cargo fmt --check $(tools/first-party.sh)
cargo clippy --no-deps --all-targets $(tools/first-party.sh) -- -D warnings
cargo test --workspace
```
