---
name: change-instruction-critic
description: Check a fix proposed by a reviewer, the maintainer or an issue against Go TiDB v8.5.8 and the contract before implementing it. Use when a review comment, issue or message prescribes how to fix something (an approach, a file to change, an option to pick). 实施评审或 issue 指定的修法之前使用。
---

# change-instruction-critic

Adapted from the `tidb-change-instruction-critic` skill in ngaut/tidb (Apache-2.0).

A prescribed fix is a hypothesis about how to reach an outcome. Check it before you write code.

## 1. Check the approach

- Restate the **outcome** the instruction wants (the behaviour, not the edit). Explicit
  requirements stay constraints: do not quietly change scope or SQL semantics to make the
  change easier.
- Read the Go v8.5.8 code path for that behaviour (`go_tree=$(scripts/tidb-reference.sh)`) and
  the tidb-rs code it maps to. Does the proposed change produce Go's behaviour on every path:
  row and vectorized evaluation, text and binary protocol, plan cache, every caller of the
  function you would change?
- Check the cost: does it fix the cause or hide the symptom (for example, turning a wrong
  result back into 1235 "not supported" only while you find the cause, and saying so)? Does it
  change a public API of `client-rust` (not allowed; only additive APIs)? Does it touch an
  external contract (CLAUDE.md §4)?
- Compare alternatives only when there is a real trade-off. Do not invent options for a
  straightforward change.

## 2. Resolve doubt

- Answer what the code, Go, tests or the thread can answer yourself.
- Ask (in the issue or PR, one concise question) only when what is left is a requirement you
  cannot infer, a user-visible difference from Go (an owner decision, CONSTITUTION art. 9), or
  work outside your task. Say what the decision changes. Keep doing the parts that do not depend
  on the answer.
- If the instruction is sound, implement it without another check-in. If you depart from it,
  say so in the PR and why.

## 3. Implement and prove

Keep the diff to the agreed outcome. A bug fix needs the regression test of CLAUDE.md rule 17
(fails before, passes after, raw output in the PR). Report the resulting behaviour, the evidence
and what is still uncertain.
