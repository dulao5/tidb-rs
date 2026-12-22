# CLAUDE.md — working rules for agents in tidb-rs

tidb-rs is a Rust port of the Go TiDB v8.5.8 SQL layer, starting as a read-only node that runs
next to Go TiDB in the same cluster. **Behaviour follows Go v8.5.8 exactly**; results are compared
with Go statement by statement. Read [CONSTITUTION.md](CONSTITUTION.md) first: it wins over this
file and over any task description.

## 1. Before you start

- **Go source**: only the pinned v8.5.8 tree. `go_tree=$(scripts/tidb-reference.sh)`, then read
  `$go_tree/pkg/...`. Never read master or another branch
  ([docs/porting/reference-tree.md](docs/porting/reference-tree.md)).
  If the script cannot download the tarball (an environment that only reaches this repository),
  run it as `TIDB_REFERENCE_MIRROR=release scripts/tidb-reference.sh`: it fetches the same archive
  from this repository's release `reference-tidb-v8.5.8` through the REST API (`gh api`) and
  verifies it identically.
- **Process**: porting work follows the skill [`.claude/skills/port-block`](.claude/skills/port-block/SKILL.md);
  check your work with [`audit-block`](.claude/skills/audit-block/SKILL.md) before opening a PR.
  Background: [docs/porting/](docs/porting/) (methodology, provenance markers, Go → Rust mappings),
  the shared-metadata rule [specs/exceptions/N13-shared-metadata/spec.md](specs/exceptions/N13-shared-metadata/spec.md).
- **What to port**: the functions of a task are listed in the tracker repo
  (`dulao5/tidb-rs-tracker`, `data/part_funcs.tsv`, rows whose `part` is your task, e.g. `VS1-35`).
  Task rows and dependencies: [specs/VS1-vertical-slice/tasks.md](specs/VS1-vertical-slice/tasks.md) and `plan.md`.
- **Context hygiene**: start a new session (or compact) every one or two tasks; a long session
  re-reads stale context and drifts. Hand wide searches and log reading to a sub-agent that returns
  a short summary, not raw output. Before acting on something you remember from earlier in the
  session (a head SHA, a CI result, a review state), read it again.
- **Copy conventions from merged work** of the same kind: look at a recent merged PR touching the
  same crate (`gh pr list --state merged --search <crate>`) and its tracker PR.

## 2. Rules that reviews enforce

1. **Spec first**, in `specs/<Dxx.y-name>/spec.md`, in plain Chinese (the owner reviews specs, not
   code). Copy the shape of an existing spec of the same kind.
   **Language** (owner decision 2026-11-26): issues, PR titles and bodies, review comments and
   commit messages are written in **English**; code comments are in **English**; specs and the
   other documents (`specs/`, `docs/`, CONSTITUTION) stay in **Chinese** where they are Chinese now.
   Existing Chinese issues, PRs and comments are not rewritten. When an English text uses a
   project term defined in Chinese (e.g. a constitution article), cite it with its number and
   meaning, e.g. "CONSTITUTION art. 9.3 (maintainer may fix a reproduced wrong-rows/panic bug)".
2. **Provenance**: every ported Go function carries `// go: <Func> L1|L2` (L1 = line-by-line,
   L2 = restructured, say why). One Rust translation per Go symbol (`scripts/check_one_translation.py`).
3. **Boundaries**: anything not ported yet is a stub `// glue: stub of <Sym>, blocked-by:<block>`
   or returns `tidb_base::blocked(...)`, with a plain-language reason. Every stub is registered in
   the tracker (`python3 scripts/blocks/parts.py scan --write <tidb-rs checkout>` in the tracker
   repo; run it **after** your last rebase). **No silent fallbacks**: a branch Go takes must either
   be ported or explicitly return `blocked(...)` — never skip it or return a default.
   The stub ratchet (`scripts/check_stub_ratchet.py`, baseline `scripts/stub_ratchet.tsv`) only
   goes down; lower it with `--write` after removing stubs. It may rise only in the two cases of
   port-block §2 "桩棘轮", with every net-new marker listed in the PR body.
4. **Differential vectors (govec)**: behaviour is pinned by vectors generated from Go v8.5.8 in the
   tracker. amd64 vectors come from the tracker CI artifact — never relabel arm64 output.
5. **Naming**: project IDs (VS1-xx, Dxx.y, Nxx, A3, L1…) never appear in identifiers, config
   values, env vars, test names or file names — name things by what they mean. In comments,
   specs, PRs and issues an ID always comes with its meaning, e.g. "the range builder (D10.4)".
6. **No upstream links**: never write github.com/pingcap/… or pingcap/tidb#N in code, specs,
   commits or PRs; upstream numbers only as plain text in backticks. A problem in Go itself is
   filed as an **English issue in this repo** (how to reproduce on v8.5.8), labelled
   `upstream-pitfall` (Go behaves wrongly) or `go-gap` (Go lacks a feature). Every
   `upstream-pitfall` issue also gets exactly one of `go-bug-kept` (tidb-rs copies Go: technical
   debt to fix later) or `go-bug-fixed` (tidb-rs is correct; a difference users can see — rows,
   errors, warnings, metadata — gets a ruling, an internal-only one is a known difference in the
   spec),
   and cited in the spec's known-differences section; never filed upstream. If copying Go would
   cause a security problem, wrong results or data loss, do not decide yourself: describe it in
   the issue and **stop and ask** (it needs an entry in `docs/testing/rulings.toml` approved by the
   owner). Exception, CONSTITUTION art. 9.3: a wrong-rows or panic bug you reproduced on v8.5.8,
   where another Go path, or MySQL outside TiDB's documented compatibility differences, is
   correct, is implemented correctly once the maintainer (`@du-maya`) confirms in the issue and
   the reviewer has no objection — ask them, not the owner. It does not apply (ask the owner) when
   only metadata, warnings or error text differ, when it is disputed whether Go is wrong, when the
   fix changes performance or resource behaviour, written data or encodings, or interaction with
   TiKV / TiFlash / Go TiDB in the same cluster, or when either of them has doubts.
7. **Do not touch** `third_party/` (vendored TiKV code) and never run `cargo fmt --all` (it reformats
   third_party) — use `cargo fmt -p <crate>`.
8. **Every difference from Go is written down**: the spec's "known differences" section names the
   Go file and line for each one. Copy Go's error order and its `defer` order exactly; cleanup
   that Go does in `defer` becomes a drop guard in Rust, with a test that it runs (also on error
   and early return).
9. **Shared plans are immutable**: executors never write a plan (`crates/executor/clippy.toml`
   forbids `make_mut_plan` / `map_children`); keep per-execution state in the executor.
10. **Audit log plugin hooks (#448)**: when porting code in `tidb-server`, `tidb-session`, or
    `crates/poc/server` that has a Go plugin hook (`plugin.ForeachPlugin(plugin.Audit, ...)`,
    `OnGeneralEvent`, `OnConnectionEvent`, `OnParseEvent`, `plugin.Load`/`Init`/`Shutdown`),
    leave `// TODO(audit-plugin #448): Go calls <hook> here (<go-file>:<line>).` at the exact
    spot instead of silently dropping it.
11. **Wired, and tested for real** (#474 R-2; #462 and the privilege-check implementation #467
    both passed unit tests but did nothing in the running server):
    - Every new runtime entry point (a log line, a check, a background loop, a hook, a config
      item) needs a **production caller**, reachable from the server binary's `main`
      (`crates/poc/server/src/main.rs`) outside `#[cfg(test)]`, or it is a registered stub
      (rule 3) with a plain-language reason. The PR body names the production call path; code
      reachable only with the new stack on (`--new-stack fallback|strict`) counts, and the PR
      body says which mode. Code only tests call is not "done".
    - A test must call the code it claims to test. Reviewers read the test body, not only its
      name.
    - Byte-parity outputs (logs, wire metadata such as result-column `org_table` / `org_name`,
      error text) are compared on the **whole line or
      value**. A `contains()` / substring check is not a parity test.
12. **Runtime logging parity (`specs/D00.3-logging/spec.md`)**: never interpolate structured fields
    into log message strings (`log::warn!("compile SQL failed: {err}")` is forbidden). Use
    `tidb_base::log_{debug,info,warn,error,fatal}!` (rank 0, supports string-literal keys with
    spaces like `"connection ID"`, `"stack trace"`, `"affected rows"`) with Go's exact message
    literal, level, field key names, and field order. Pass `&tidb_base::Error` directly (never
    `%err`/`{err}`), `Duration` via `gostd::time::duration_string`, `Bytes`/`Binary` for raw
    byte/base64 payloads, and `tidb_base::redact::*` where Go redacts. Never call bare
    `std::panic::catch_unwind` / `FutureExt::catch_unwind` or `println!`/`eprintln!` in layered
    production code — use `tidb_base::panic_guard::catch_unwind_{silent,capture,future}` (enforced
    by `scripts/check_log_parity.py` and `scripts/log_parity_ratchet.tsv`).

13. **The PoC is frozen (owner decision 2026-12-01, #609 Q5)**: no new features in `crates/poc`
    — only crash and data-correctness fixes, and code that removes a PoC part. Parts switch over
    to the new stack gradually: every new-stack PR body has a line **"PoC replaced:"** naming the
    PoC part it makes unnecessary (and deletes, or says when it can be deleted), or "none".
    Reviewers check this line.
14. **Heavy operators are a single-threaded core plus a worker shell (#609 B1)**: hash join,
    hash aggregation, sort and other heavy executors put their algorithm state machine in a
    synchronous `*Core` type (no channels, no tasks; ported L1 with `// go:` markers) and keep
    Go's goroutine/channel structure in a separate shell module. New heavy executors are written
    this way from the start.
15. **Work in progress (owner decision 2026-12-01, #609 Q3; scope redefined 2026-12-17)**: at
    most 15 blocks are open at a time, and a vertical slice ends with a close-out: every block it
    touched is either finished or its remaining functions are assigned to a named later slice.
    Progress counts only statements the new stack executes in strict mode with results equal to
    Go.
    - **What counts as open**: a block whose remaining functions include at least one that is
      reachable from SQL in the current (read-only, autocommit) phase. A block whose remaining
      functions are all write-path or TiFlash/MPP is closed as **phase-deferred** (recorded in the
      tracker with the phase that reopens it) and does not count; it reopens when that phase
      starts.
    - While the open count is above 15, opening a new block needs the owner's approval.
    - Each implementer closes 1–2 near-done blocks alongside every slice they finish.
16. **Never write bare `@`-mentions of teammates on GitHub (#680)**: never write `@Lucky`,
    `@Lydia`, `@Nora`, `@Diana` or `@Maya` in GitHub issues, PR bodies, comments or commit
    messages — those resolve case-insensitively to unrelated real GitHub accounts. Write plain
    names (`Lucky`, `Lydia`) or backticked bot logins (`` `du-lucky-agent[bot]` ``,
    `` `du-linda[bot]` ``, `` `du-nora[bot]` ``, `` `du-diana[bot]` ``, `` `du-maya[bot]` ``).
    Raft `@`-mentions stay normal.
    **No customer names (owner decision 2026-12-22)**: never write a customer's name, or the
    names of its tables, columns or workloads, in code, tests, specs, issues, PRs, comments or
    commit messages — this repository is public. Describe the workload instead ("a customer
    wide-table workload with 147 columns") and use neutral identifiers (`wide_t`, `group_id`).
17. **Bug fixes come with a regression test that fails before the fix and passes after it**
    (owner decision 2026-12-11). Paste the raw test output of both runs in the PR (the command and
    its output, not a summary). Never report a test as passing, or a task as done, without having
    run it: `cargo check` does not compile tests. If such a test is not feasible (for example it
    needs a multi-host cluster), say why in the PR and give the manual reproduction instead.
18. **A proposed fix is a hypothesis**: before implementing a fix prescribed by a reviewer, the
    maintainer or an issue, check it against Go v8.5.8 and the contract it must keep. Follow the
    skill [`change-instruction-critic`](.claude/skills/change-instruction-critic/SKILL.md).
19. **PR size**: keep one PR at about 2k changed lines or fewer, not counting generated govec
    vectors and testdata; split larger work by task (TIME4 … TIME8 style). Before opening a PR over
    that size, or one that crosses module boundaries, run [`audit-block`](.claude/skills/audit-block/SKILL.md)
    on it yourself (with your strongest model if you can choose) and fix what it finds.
20. **Who writes a spec (owner decision 2026-12-11)**: specs that decide architecture, span
    modules, target performance or touch an external contract are written by Maya (Lucky or Lydia
    as backup). Specs for a clearly bounded slice of a Go list (for example a group of built-in
    functions) may be drafted by the implementer, who then reviews the draft with a stronger model
    and asks Maya to approve it **before** writing code.

## 3. Verify before opening a PR

Go through [docs/process/review-lessons.md](docs/process/review-lessons.md) (mistakes reviews keep
finding) first. When CI or the weekly build is red for a reason your change does not explain, use
[`weekly-red-triage`](.claude/skills/weekly-red-triage/SKILL.md) before changing any expected file.

These are the CI checks (`.github/workflows/ci.yml`); run all of them — for a task without a
local cluster they are the whole acceptance:

```sh
cargo check --workspace --locked
cargo fmt --check $(tools/first-party.sh)
cargo clippy --no-deps --all-targets --locked $(tools/first-party.sh) -- -D warnings
cargo test --workspace --locked                   # at least every crate you touched, incl. govec tests
python3 scripts/check_layers.py
python3 scripts/check_model_mutability.py
python3 scripts/check_one_translation.py
python3 scripts/check_stub_ratchet.py
python3 scripts/check_rulings.py
python3 scripts/converge.py --block <Dxx.y> --part <functions.tsv> --item <task> \
    --func-blocks ../tidb-rs-tracker/data/func_blocks.tsv <your Rust files>   # exact form: port-block §5
```

No local TiDB cluster is needed for these checks. But a PR that makes statements which used to fall
back now **execute** on the new stack (a new executor, builder dispatch, routing) also needs the
end-to-end comparison against Go (`tools/ab`) **before merge**; the maintainer runs it (see
docs/process/agent-workflow.md). Session-level tests must check result rows **and** column metadata
(names and types), not only values.

Running the local comparison uses the **patched TiKV v8.5.8** binary pinned in
`tools/tikv-patched.version` (from `dulao5/tikv`, carrying the `#523`/`#524` fixes):

```sh
scripts/playground.sh start                     # resolves & caches patched TiKV via tools/tikv-patched.sh (--kv.binpath) and verifies PD
scripts/sysbench-prepare.sh -t 1 -s 100000 -r 8
cargo run --release -p poc-server -- -P 27001 --pd 127.0.0.1:25379
cargo run --release -p tidb-ab -- -a 127.0.0.1:27000 -b 127.0.0.1:27001 sysbench -n 200
scripts/playground.sh clean
```

To use a locally built `dulao5/tikv` binary before a release asset is published or while iterating on
TiKV, pass `TIDB_RS_TIKV_BIN=/path/to/tikv-server` (or `TIDB_RS_TIKV_SRC=/path/to/dulao5-tikv`);
`tools/tikv-patched.sh` and every harness (`scripts/playground.sh`, `tools/ab/faults/run.sh`,
`tools/weekly/run.sh`, `scripts/integrationtest.sh`, `scripts/n3-bench.sh`, etc.) still verify the
patched commit hash at startup and fail against stock TiKV. See [tools/ab/README.md](tools/ab/README.md).

Build in your worktree's own `target/` (a target shared between worktrees can pick up another
worktree's sources). Check free disk before a full build: with less than 10 GB free, stop and
report in the issue. Delete your worktree's `target/` after the PR is merged.

## 4. Pull requests

- One tracker PR + one tidb-rs PR per task. The body says: what, which spec sections, **each Go
  file ported** (listed one by one), converge numbers, govec counts, known differences from Go,
  stubs added/removed (and the ratchet change), the merge order "tracker#N → #M", and at the end
  a list defining every project ID used in it. If the PR touches an **external contract**, add
  a section "External contract" that answers each of: etcd keys or lease order; HTTP / gRPC
  routes; wire protocol (including result-column metadata), log or error format; resource thresholds (memory, time, concurrency);
  metrics names and labels; metadata read from a mixed cluster (versions, unknown fields). Write
  what changes and how it was compared with Go, or "not touched". Update your task's row in
  `specs/VS1-vertical-slice/tasks.md`. **No AI attribution** (owner decision 2026-12-15): commits,
  PR bodies, issues and comments carry no `Co-Authored-By:` line for a model and no
  "Generated with …" line; set `"attribution": {"commit": "", "pr": "", "sessionUrl": false}` in
  your Claude Code settings. Past history is not rewritten.
- **tidb-rs-native optimizations** (owner decision 2026-12-20): a PR whose change does not
  correspond to the Go v8.5.8 implementation (an optimization or design that tidb-rs does on its
  own, not a Rust port of Go code) carries the GitHub label `rs-native-opt` and says
  "not a Go port" in its body. Reviewers request changes until the label is set. This keeps
  such PRs separate from Go-port PRs (in tidb-rs and client-rust). The label does not replace CONSTITUTION
  article 9 (a): if the optimization changes user-visible behaviour, the divergence still goes
  into `rulings.toml` with owner approval.
- CI runs only on main commits, non-draft PRs and manual runs (owner decision 2026-12-18): open a
  PR as a **draft** while you are still changing it and run `gh pr ready <N>` when it is ready for
  review; that starts CI. Wait for CI and fix failures. **Never merge** — the maintainer (Maya) merges after the one
  assigned reviewer (Lucky or Lydia, see docs/process/agent-workflow.md) approves the current head. Answer review comments on the PR; push fixes to the same branch.
- Decision rights: CONSTITUTION article 9. Only four kinds of decision go to the owner (a
  user-visible difference from Go, exceptions or changing a confirmed decision, scope and gates,
  resources). Everything else — task split, boundary stubs for unported dependencies, internal
  representation, internal parameters, test approach — is decided by the maintainers: write it in
  the spec's "维护者已定" section, or ask the maintainer (`@du-maya`) in the issue if unsure.
  Stop and ask in the issue only when the task itself is unclear or a decision may be of the four
  owner kinds.

## 5. Task issues for autonomous agents (`duet-ready`)

Who reviews, who merges and in which order: [docs/process/agent-workflow.md](docs/process/agent-workflow.md).

Issues labelled `duet-ready` are self-contained tasks. To take one:
1. Pick the oldest `duet-ready` issue whose "Depends on" issues are closed; relabel it
   `duet-claimed` and comment that you started. Work on at most 2 at a time.
2. Use any branch name (your environment may pick it); if the two repos' branch names differ,
   the "tracker#N → #M" line in the PR body is what pairs them. Follow the issue's scope, done
   criteria and verification exactly; do not change files outside the listed areas.
3. Open the PRs with `Closes #<issue>` and the issue's checklist ticked. Before asking for review,
   add to the PR body a section **"Not checked"**: what you did not verify or were unsure about.
4. If blocked, comment on the issue with what you need and relabel it `duet-blocked`.
5. Every round, before taking new work: read review comments and CI results on your open PRs and
   address them first.
6. "Depends on" means: those issues are **closed**. If the maintainer's end-to-end comparison
   finds a difference after merge, it becomes a new `duet-ready` issue citing the original PR.
