# Go-generated vectors (v8.5.8), domain "planutil" (block D10.10, VS1-19 part)

`<target>/planutil.jsonl.gz` are copied unmodified from the tidb-rs-tracker repository:

| | |
|---|---|
| source | `tidb-rs-tracker` `vectors/v8.5.8/<target>/planutil.jsonl.gz` (branch `vs1/planner-base`) |
| generator | `govec` (Go TiDB v8.5.8 `8b857efa2`, go1.25.12, seed 20261115), 2862 records |
| `arm64/planutil.jsonl.gz` sha256 | `3ab79cf026ceb4f51f111a463395231ccfc803a14bf3a5667594bd41453cbe50` (generated locally) |
| `amd64/planutil.jsonl.gz` sha256 | `e731c8b46e642b2851768bd3c37590b5f911d0f118b741d7ad7ee4bba392af44` (tracker CI artifact, run 43575124447, GOARCH=amd64, GOAMD64=v1) |

The functions the domain covers only add, multiply and divide floats (no multiply-add for gc to
fuse), and the two targets hold the same records (tracker `TestTargetsDiffer`).

## Domain "preprocess" (block D09.0, VS1-10 part)

| | |
|---|---|
| source | `tidb-rs-tracker` `vectors/v8.5.8/<target>/preprocess.jsonl.gz` (branch `vs1/planner-optimize`) |
| generator | `govec` (seed 20261116), 101 records |
| `arm64/preprocess.jsonl.gz` sha256 | `3e494a8ea0542a63cb1590014e28b7076322f4281a6d5e06b1a97a3fdae44d81` (generated locally) |
| `amd64/preprocess.jsonl.gz` sha256 | `cff9afbef176b219d7c744dbfe5de24f10b791e8503da4cc541d09f919131af9` (the arm64 records with the amd64 header; the first amd64 artifact, tracker run 43576655239, matched arm64 record for record; tracker CI's amd64 check verifies it) |

`tests/govec_preprocess.rs` counts the records whose Rust result is a boundary stub instead
of failing on them, and pins the count per block (`D06.3` base table 11, `D02.2` TABLESAMPLE 4,
`D09.5` shared WITH clause 3); a record Go parses must parse in Rust.

## Domain "cardinality" (blocks D10.6 / D11.1, VS1-29 part)

| | |
|---|---|
| source | `tidb-rs-tracker` `vectors/v8.5.8/<target>/cardinality.jsonl.gz` (branch `govec/stats-vs29`) |
| generator | `govec` (seed 20261115), 5702 records |
| `arm64/cardinality.jsonl.gz` sha256 | `fa33eb684978076874539483bc4bfb3b5629bf37c559878bcd29d3e0aba96d1e` (generated locally) |
| `amd64/cardinality.jsonl.gz` sha256 | `385dce3c32de4f4bebfe4614dcee039893a845b68e740221914b1f5bfeee60fa` (tracker CI artifact, run 43658734459, GOARCH=amd64, GOAMD64=v1) |

The estimation formulas have multiply-adds that gc fuses on arm64 only (D10.6 spec §2 item 5),
so the two targets differ in the last bits of 8 records (7 `hist`, 1 `mv_sel`; tracker `targetdiffs_test.go`). `tests/govec_cardinality.rs` counts the
`selectivity` records whose Rust result is a boundary (D10.4 range building, D08.9 IN) instead
of failing on them; any other difference fails.

## Domain "postprocess" (block D10.9, VS1-31 part)

| | |
|---|---|
| source | `tidb-rs-tracker` `vectors/v8.5.8/<target>/postprocess.jsonl.gz` (branch `claude/issue-330`, generator commit `ad85251`) |
| generator | `govec` (Go TiDB v8.5.8 `8b857efa2`, go1.25.12, seed 20261124), 1033 records |
| `amd64/postprocess.jsonl.gz` sha256 | `bfa826d85ef68fbb9ec026affe04f0921c4411fe5a4ded13289c016191ac6254` (generated locally on x86_64, GOAMD64=v1) |
| `arm64/postprocess.jsonl.gz` sha256 | `a44040d435dbdcb327529ad55b40e69af251d9352f98b323ce165a437d93a2d3` (the same generator built for linux/arm64 and run under qemu-user) |

The tracker CI artifacts could not be downloaded from the environment that made this change,
so both files were generated locally (the owner's choice in #329); the tracker CI's
`govec.sh --check` regenerates each file on its own architecture and compares it byte for byte.
The two targets hold the same records. `tests/govec_postprocess.rs` counts the records whose
Rust result is a boundary stub before post-processing (string functions, virtual generated
columns, partitioned tables, index paths, BatchPointGet) and pins the count per block.

## Domain "explain": plan and SQL digest records (tidb-rs issue 854), statements summary records (issue 863)

| | |
|---|---|
| source | `tidb-rs-tracker` `vectors/v8.5.8/<target>/explain.jsonl.gz` (branch `maya/stmt-summary`), 1949 records: 907 of issue 854 (609 before, plus 114 `plan_digest`, 110 `sql_digest`, 73 `plancodec`, 1 `tables`), 14 `plan_digest_execute`, and 1028 `stmtsummary_*` (the pure functions of `pkg/util/stmtsummary/statement_summary.go`: 270 `format_sql`, 251 `format_backoff_types`, 221 `avg_int`, 221 `avg_float`, 5 `convert_empty_to_nil`, 60 `digest_key`); the earlier records are unchanged |
| `arm64/explain.jsonl.gz` | generated locally (darwin/arm64; the header's `goos` is not compared), sha256 `bcd3fc00a398bacd477d4e85866daae060272ad940173d606636c197f900ac0b` |
| `amd64/explain.jsonl.gz` | **still the 907-record file of issue 854** (tracker CI artifact): the new amd64 file must come from the tracker CI artifact (never relabel arm64). Until then the amd64 replay does not see the Execute and statements summary records. |

## Domain "explain": EXPLAIN ANALYZE records (D12.12, the statement and its output)

| | |
|---|---|
| source | `tidb-rs-tracker` `vectors/v8.5.8/<target>/explain.jsonl.gz` (branch `maya/explain-analyze`, rebased on tracker#206), 2021 records (the 1949 above unchanged, plus 72 `analyze`: 62, then 10 in FORMAT = 'cost_trace'; the replay counts the 10 `cost_trace` ones as boundary stubs, blocked-by:D02.2 and D10.9 (the optimizer trace), and pins the counts) |
| `arm64/explain.jsonl.gz` | generated locally (darwin/arm64; the header's `goos` is not compared), sha256 `15e13d072d98fd509bbd48e88587514515c334147eac740c1f17f1bc5fc0eb25` |
| `amd64/explain.jsonl.gz` | **not updated**: the amd64 file must come from the tracker CI artifact (never relabel arm64). Until then the amd64 replay does not see the digest or analyze records. |

## Domains "findbest" and "explain": TiFlash replica records (DEF.MPP part MP0, the tooling of the TiFlash / MPP planner)

| | |
|---|---|
| source | `tidb-rs-tracker` `vectors/v8.5.8/<target>/{findbest,explain}.jsonl.gz` (branch `maya/mpp-explain-harness`): the earlier records unchanged (a byte-identical prefix), then the TiFlash replica option's smoke records (`sys/tiflash`, tracker `govec/domains/tiflash_opts.go`): a "tables" record with the tables that have a TiFlash replica (`tiflash_replica` `{Count: 1, Available: true}` in the table JSON), the records (options `tiflash`, `engines` = `tidb_isolation_read_engines`, `stream_count` = the pinned `tiflash_fine_grained_shuffle_stream_count`), and a "tables" record without replicas. findbest 3018 records (3007 + 11: 9 `plan`), explain 2027 (2021 + 6: 4 `plan`) |
| `arm64/findbest.jsonl.gz` | generated locally (darwin/arm64; the header's `goos` is not compared), sha256 `70e787ee0499af1851ee9e45667f3783acccb6ba22647faf6b6329ec6d5b2ac2` |
| `arm64/explain.jsonl.gz` | generated locally (darwin/arm64), sha256 `0b219a1c3e0e56d2cf4d74b2308f1e2096bc24be5a2693bbfe02a568f9ca0d0e` |
| `amd64/*` | **not updated**: the amd64 files must come from the tracker CI artifact (never relabel arm64). Until then the amd64 replays do not see these records and their boundary pins (below) do not hold on amd64. |

The replays (`tests/govec_findbest.rs`, `tests/govec_explain.rs`) take the replica from the
"tables" record and set the record's `engines` and `stream_count`. With TiFlash paths left the
records stop at the TiFlash table scan (`blocked-by:D10.1`, findbest 4, explain 4) or the MPP
hash join (`blocked-by:DEF.MPP`, findbest 2), pinned in `EXPECTED_BLOCKED`; with
`tidb_isolation_read_engines = 'tikv'` (3 findbest records) the replica is filtered out and the
plan equals Go's.

## Domain "explain": `NormalizeKeepHint` records (D02.2 / slow log `Query` under `tidb_redact_log=ON`)

| | |
|---|---|
| source | `tidb-rs-tracker` `vectors/v8.5.8/<target>/explain.jsonl.gz` (branch `nora/redact-query`), 2500 records (the 2449 above unchanged, plus 51 `normalize_keep_hint` records covering `parser.NormalizeKeepHint` and `Scanner.setKeepHint`) |
| `arm64/explain.jsonl.gz` | generated locally (linux/arm64), sha256 `b7941b393a38d759b2ee0a945942da8b3297ee92ff38b5b827893bd7e76d017a` |
| `amd64/explain.jsonl.gz` | tracker CI artifact (run `47957331559`, `GOARCH=amd64`, `GOAMD64=v1`), sha256 `e20b2c0c5cd1eac30822b1e5669e38833ad4cf274d4bfaf31eb36d0891887aa2` |
