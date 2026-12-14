## Summary

<!-- Describe what changed and why. Reference the tracked issue(s), e.g. `Refs #...` or `Closes #...`. -->

PoC replaced: <!-- Describe what PoC behavior is replaced, or `N/A (...)` per CLAUDE.md Rule 13. -->

## Plan Stability (#856)

<!-- If this PR intentionally changes query plans on TPC-H, TPC-C, or sysbench:
1. Explain why the plan changed here.
2. Plan stability runs in the weekly CI job (PR authors normally do not have a local run dir).
   Once the weekly workflow flags the expected drift, download its `part-*` artifacts and
   refresh `tools/weekly/plan-stability-baseline.json` in a follow-up PR (or locally if you
   ran the benchmark). `--merge` is the default so single-run refreshes keep known alternate
   plans; edit the specific entry manually to retire an obsolete plan:
   ```sh
   gh run download <weekly-run-id> -n part-tpch -n part-tpcc -n part-ab -D /tmp/weekly-artifacts
   python3 tools/weekly/plan_match.py baseline --in /tmp/weekly-artifacts --merge \
     --baseline tools/weekly/plan-stability-baseline.json \
     --out tools/weekly/plan-stability-baseline.json
   ```
-->

- [ ] No benchmark query plan changes, **or** plan changes are explained above (baseline to be refreshed from weekly CI `part-*` artifacts if not already updated here).

## Verification

<!-- Commands run, test results, and fails-before / passes-after evidence where applicable. -->
