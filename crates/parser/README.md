# tidb-parser

TiDB's SQL grammar (`pkg/parser/parser.y` of Go TiDB v8.5.8, `8b857efa2`), compiled at build
time into LR tables and driven by a small hand-written LR driver. Promoted from `spike-parser-ast`
(custom backend only; see that spike's `REPORT.md` for the measurements behind the design).

```rust
use tidb_parser::{ParseOptions, parse};

let out = parse("SELECT a FROM t WHERE b > 1", &ParseOptions::default())?;
for stmt in &out.stmts { /* ast::Stmt */ }
```

API: `parse(sql, &ParseOptions) -> Result<ParseOutput { stmts, warnings }, ParseError>`, plus
`Parser` for explicit reuse of the parse stacks. `ParseError` is `Lex`, `Syntax { pos, near }`
(first error, no recovery) or `Semantic` (first `AppendError` of an action, as in TiDB's
`Parser.Parse`). The `ast` module is unstable.

## Architecture

```
TiDB parser.y ──tools/parser-port/convert_typed.py + handport.py──► grammar/tidb_typed.y (committed)

build.rs ─► cfgrammar (grammar) ─► lrtable (Pager LR(1), 5,103 states)
         ─► build/codegen.rs:
              OUT_DIR/tables.bin   comb-packed action/goto tables + default reductions (4.4 MB)
              OUT_DIR/actions.rs   value enum V, fn a_<p> (action) + fn r_<p> (reducer) per
                                   production, static REDUCERS table (1.2 MB of Rust)
              OUT_DIR/token_map.rs terminal name -> id

runtime: src/lexer.rs (hand-written, TiDB token classification, keyword tables from
         src/keywords_gen.rs) ─► src/driver.rs (LR loop over include_bytes! tables, reusable
         stacks) ─► actions with &Ctx (src/ctx.rs: mode flags, errors, warnings, abort)
```

- No parser-generator runtime: cfgrammar/lrtable are build-dependencies only.
- Each nonterminal has a Rust type, inferred from goyacc `%type` tags and `$n.(T)` assertions
  in the Go actions (`grammar/typed_report.json` has the statistics). Same-type passthroughs
  (`$$ = $1`) compile to a no-op reducer.
- goyacc semantics kept: `AppendError; return 1` (`ctx.fail_code()`, `ctx.fail_errorf()`) stops the driver right after
  that reduction; `AppendError` alone is reported after the parse; `$span` gives the source
  range of a production (empty productions get the previous symbol's span, as in lrpar).
  A TiDB error (`terr.GenWithStackByArgs`, which `util.SyntaxError` passes to the client with
  its own code) uses `ctx.fail_code()` / `ctx.error_code()` with its MySQL code; a plain
  `yylex.Errorf` uses `ctx.fail_errorf()` / `ctx.append_errorf()` and reaches the client as
  1064 with `Scanner.Errorf`'s `line L column C near "..."` text before it: the driver records
  the lookahead token before every reduction (`Ctx::scan`), as goyacc has always read it then.
- The generated automaton is checked against goyacc's: `tools/parser-port/regen.sh <tidb>
  --check-tables` (isomorphic, 0 differences at v8.5.8; the one unpaired goyacc state is
  unreachable).

## Porting status

`grammar/tidb_typed.y`: 694 nonterminals, 2,959 productions (incl. the start production),
238 value types. Every production has a typed action:

| Action kind | Productions |
|---|---:|
| Hand-ported from Go (`tools/parser-port/handport.py`) | 614 |
| Passthrough `$$ = $k` | 995 |
| Constants (`true`/`false`, `nil` → `None`/default, empty list, unit) | 188 |
| **Placeholder** `ph(...)`: builds a generic `Node` holding its children | 1,161 |

Hand-ported (AST in `src/ast.rs`, `Restore()` in `src/restore.rs`):

- Queries: SELECT and its options (incl. the ALL+DISTINCT error), optimizer hints (`/*+ ... */`,
  ported from `hintparser.y` + `hintparserimpl.go` into `src/hint_parser.rs` / `src/hint_ast.rs`
  with structured `TableOptimizerHint` / `HintTable` / `LeadingList` and `Restore()`), field list,
  FROM with joins (faithful `NewCrossJoin` re-association), derived tables, index hints, AS OF
  TIMESTAMP, WHERE / GROUP BY [WITH ROLLUP] / HAVING / WINDOW / ORDER BY / LIMIT / FETCH, locking
  reads (FOR UPDATE/SHARE ... NOWAIT/WAIT/SKIP LOCKED), UNION/EXCEPT/INTERSECT, WITH [RECURSIVE],
  `TABLE t`, `VALUES ROW(...)`.
- Expressions: all operators and predicates (IN / BETWEEN / LIKE ... ESCAPE / REGEXP /
  IS [NOT] NULL|TRUE|FALSE / MEMBER OF / MATCH ... AGAINST / ANY / ALL / EXISTS), literals incl.
  charset introducers, hex/bit and DATE/TIME/TIMESTAMP literals, `?` markers, user and system
  variables, COLLATE, CASE, row constructors, subqueries, generic and special-syntax function
  calls (CAST/CONVERT with the cast-type grammar, TRIM, SUBSTRING, EXTRACT, POSITION,
  DATE_ADD/INTERVAL, TIMESTAMPADD, GET_FORMAT, WEIGHT_STRING, CHAR, sequences, ...),
  aggregates and window functions.
- Session statements: BEGIN / START TRANSACTION, COMMIT, ROLLBACK, USE, SET (variables, NAMES,
  CHARSET, TRANSACTION), SHOW (every `ShowTargetFilterable` form with LIKE/WHERE, SHOW CREATE
  TABLE/VIEW/DATABASE/..., PROCESSLIST, REGIONS, ...).
- Index DDL: `CreateIndexStmt` (including vector-index HNSW and single-expression checks),
  `DropIndexStmt`, `IndexOption` (including `WITH PARSER` warning via `lastErrorAsWarn`),
  `IndexPartSpecification`, `IndexName`, `IndexNameAndTypeOpt` and the `LOCK` / `ALGORITHM`
  options (`IndexLockAndAlgorithm`) are typed.
- `SELECT / TABLE / VALUES ... INTO OUTFILE` with its `FIELDS` / `LINES` options (`SelectIntoOption`,
  `FieldsClause`, `LinesClause`, `TextString`).
- Check only (the constraint stays a placeholder): `ConstraintVectorIndex` runs the vector-index
  checks (HNSW only with a VECTOR index, one expression key part; error 1149) directly over the
  typed `IndexNameAndTypeOpt`, `IndexPartSpecificationList`, and `IndexOptionList` inputs.
- Check only (the column type stays a placeholder): the VECTOR column type rejects an element
  type other than FLOAT ("Only VECTOR is supported for now"), as CAST's VECTOR type does.

Placeholder (grammar accepted, AST is a `Node`/stub type from `src/gen_types.rs`): everything
else, notably DDL, INSERT/UPDATE/DELETE, EXPLAIN, ADMIN, GRANT, SET PASSWORD/ROLE/CONFIG, SHOW
GRANTS FOR / CREATE USER / PROFILE, LATERAL. Restore reports any
placeholder it meets as `unported ...`, so a statement is either fully inside the ported subset or
flagged. `ParseOptions` supports `window_functions` and `sql_mode` (`ANSI_QUOTES`,
`PIPES_AS_CONCAT`, `HIGH_NOT_PRECEDENCE`, `NO_BACKSLASH_ESCAPES`, `IGNORE_SPACE`,
`REAL_AS_FLOAT`; no MariaDB / client-charset decoding yet).

Semantic actions that reject input in Go but are placeholders here make us accept some invalid
statements: 579 of 643 invalid corpus statements are rejected today.

### Tests (`cargo test -p tidb-parser`, < 1 s after build)

- `tests/acceptance.rs`: all 3,821 default-mode cases of TiDB's `parser_test.go`
  (`tests/data/all_cases.jsonl`): 3,178/3,178 valid accepted; invalid rejected 579/643
  (asserted ≥ 579).
- `tests/restore_golden.rs`: of the 3,178 cases with an expected `Restore()` text, the 1,303
  that are fully inside the ported subset restore byte-identically (and round-trip through a
  second parse), except one allowlisted case (raw latin1 bytes in the Go source that a `&str`
  cannot carry).
- `tests/restore_read_paths.rs`: statements `parser_test.go` does not pin (SET
  tidb_cloud_storage_uri, INTO OUTFILE options, index LOCK / ALGORITHM and their errors) restore,
  or fail, like TiDB, as recorded by the Go parser in `tests/data/restore_read_paths.jsonl`.
- `tests/govec_hintparser.rs`: replays 522 Go v8.5.8 vectors (`hintparser.jsonl.gz`) covering
  `ParseHint`, `TableOptimizerHint` / `HintTable` / `LeadingList` `Restore`, and end-to-end
  `SELECT /*+ ... */` parse+restore parity.
- `tests/prototype.rs`: the prototype workload (`tests/data/prototype.sql`: sysbench
  oltp_read_only plus the statements MySQL clients/drivers send around a session) must restore
  byte-identically to TiDB's text, recorded by the Go parser in `tests/data/prototype.jsonl`
  (`tools/parser-port/go-baseline/restore.sh <tidb-checkout> <sql-file>`).
- `tests/driver.rs` + unit tests in `src/driver.rs`: error positions, end-of-input errors,
  action aborts, stack reuse after errors, table consistency.

## Performance

`cargo run --release -p tidb-parser --example bench` (3,434 accepted statements, 183 KB;
Apple M4 Pro, rustc 1.89, 2026-10-23; three runs). Measured on the earlier `4cee7f2084` grammar
and corpus, before the regeneration from v8.5.8; the table sizes and build times below too:

| | stmts/s |
|---|---:|
| `parse` per statement (lex + parse + AST) | 787K – 819K |
| batched, 50 statements per call | 842K – 870K |
| Go TiDB parser, same corpus (`tools/parser-port/go-baseline/bench.sh`), same session | 491K – 533K |

With 571 productions hand-ported (2026-10-23, same machine, shared and noisy), best of five
alternating runs: 824K single / 860K batched vs. 813K / 864K for the 110-production state, i.e.
no measurable change.

Go runs real actions everywhere; ours allocate placeholder nodes for unported productions, so
expect the full port to land lower (spike estimate: 600–900K stmts/s).

Build cost (release, `cargo build -p tidb-parser`): from clean package 17.5 s (6.4 s of it table
generation in build.rs), crate-only rebuild 10.5 s, peak RSS 0.89 GB. Binary of the bench
example 7.2 MB. Build dependencies are compiled with `opt-level = 3` (workspace
`build-override`), otherwise table generation is ~10x slower.

## Regenerating

```
tools/parser-port/regen.sh "$(scripts/tidb-reference.sh)" [--check-tables]
```

run on the pinned v8.5.8 reference tree (`TIDB_REFERENCE_MIRROR=release` where GitHub archives
are unreachable; `--check-tables` needs `go`) rewrites `grammar/tidb_typed.y`,
`grammar/typed_report.json`, `src/gen_types.rs`, `src/keywords_gen.rs`, `src/charset_gen.rs`
and `tests/data/all_cases.jsonl` (each records the TiDB version and commit in its header).
`tools/parser-port/go-baseline/restore.sh` records `tests/data/prototype.jsonl` the same way.
Porting an action = add it to `tools/parser-port/handport.py` (plus the AST in `src/ast.rs` and
its Restore in `src/restore.rs`), regenerate, and check the restore-golden coverage.
`cargo run -p tidb-parser --example restore -- "<sql>"` (or `-- --corpus [FILTER]`) prints our
restore text, for comparison with Go's.

## Open design points

- Spans of empty productions (see above) must be decided before porting the `setNodeText` /
  `yyS[yypt-N].offset` users; `$spanN` (per-symbol spans) is not implemented yet.
- Syntax errors carry position and token text only; expected-token lists are not generated.
- The value-stack `pop!` in generated code uses `unreachable_unchecked` in release builds (the
  LR automaton fixes the stack shape); debug builds check it.
