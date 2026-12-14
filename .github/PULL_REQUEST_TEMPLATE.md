## Summary

<!-- Describe what changed and why. Reference the tracked issue(s), e.g. `Refs #...` or `Closes #...`. -->

PoC replaced: <!-- Describe what PoC behavior is replaced, or `N/A (...)` per CLAUDE.md Rule 13. -->

## Plan Stability (#856)

<!-- If this PR intentionally changes query plans on TPC-H, TPC-C, or sysbench:
1. Explain why the plan changed here.
2. Update `tools/weekly/plan-stability-baseline.json` via:
   `python3 tools/weekly/plan_match.py baseline --in <run-dir> --baseline tools/weekly/plan-stability-baseline.json --out tools/weekly/plan-stability-baseline.json`
-->

- [ ] No benchmark query plan changes, **or** plan changes are explained above and `tools/weekly/plan-stability-baseline.json` is updated.

## Verification

<!-- Commands run, test results, and fails-before / passes-after evidence where applicable. -->
