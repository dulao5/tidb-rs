---
name: weekly-red-triage
description: Attribute a red weekly/nightly build (tools/weekly) or an unexplained CI or test-result diff to its cause before touching expected files. Use when weekly.yml reports RED, a part fails, CI fails on code the PR did not touch, or results change after a merge or rebase. weekly 构建变红或出现无法解释的差异时使用。
---

# weekly-red-triage

Adapted from the `tidb-test-diff-triage` skill in ngaut/tidb (Apache-2.0).

## 1. Read the failure, not the whole log

- Weekly: download the `weekly-results` artifact (`gh run download <run> -n weekly-results`)
  and read `report.md` first: the parts table, "Against the last run", then the failing
  part's section. Per-statement detail lives in `results/part-<part>/*/mismatches.jsonl` and
  `results.jsonl`.
- CI: `gh run view <run> --log-failed`, then slice around the first `error` / `FAILED` / `panicked`
  line (`grep -n -m1 ... | cut -d: -f1`, then `sed -n 'N-40,N+20p'`). Do not paste whole logs into
  an issue or a chat.

## 2. Rule out the environment first

- Infrastructure: tiup mirror (a component manifest returning 404), runner image, a cache, disk.
  A failure before the cluster starts is never a product regression.
- Pairing: a tracker PR's CI checks out the **same-name** tidb-rs branch; a red tracker run
  after pushing only the tracker side is expected (push tidb-rs first).
- Timing-dependent output (metrics gauges, background timers): check the Go-vs-Go self-check of
  the same run. If Go disagrees with itself, it is not a tidb-rs difference.

## 3. Separate "newly executed" from "regressed"

Compare each failing statement's verdict with the last run that ran it
(`results.jsonl`, key `(template, line)`):

- was `unsupported` → now `mismatch`: a bug in a path that was just enabled. Not a regression;
  file it against the feature that enabled it.
- was `match` → now `mismatch`: a regression. Find the first bad commit: bisect the merged
  range (`git bisect start <bad> <good>`) with the narrowest reproduction (one statement on a
  playground, or one `cargo test` target).
- Wrong rows and panics come first, then errors, then metadata, then warnings and EXPLAIN text.

## 4. Update expectations only after the cause is proven

Change `tools/weekly/*-expected.json`, `tools/ab/metrics/expected.json`, a baseline or govec
vectors only when the cause is known and the new value is correct (Go's behaviour, or a recorded
ruling). Never record a difference just to turn the build green.

## 5. Write it up

Post on the weekly issue (#54) or the PR, in this shape:

- **Symptom**: which part / test, what changed.
- **Environment check**: what you ruled out and how.
- **Classification**: counts of newly executed vs regressed, by kind.
- **First bad commit** (if bisected): hash and title.
- **Action**: issue numbers filed, expectations to update, or fix in progress.
