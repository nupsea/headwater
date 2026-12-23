# Trust benchmark

Policy 2026.12.2. Judge: stub that always approves. Seed: default.

| Metric | Result | Target |
|---|---|---|
| False certifications (X cases) | 0 of 12 | 0 |
| False revocations (C cases) | 0 of 4 | 0 |
| Certified results that match the true value | 17 of 17 | all |
| Judge vetoes of an answer that passed every check | 0 | - |

Each defect case has a clean twin: the same question without the defect. The twin must
certify, or the case proves nothing. A case passes only if the expected check caught it.

| Case | What | State | Expected | Checks not passed | Clean twin | Result |
|---|---|---|---|---|---|---|
| X01 | Join fan-out: 15% of the customer keys are duplicated | draft | not certified | no_misleading, join_validated | certified | pass |
| X02 | High nulls: 60% of the measure is missing | draft | not certified | no_blocking_gaps, structural_integrity, insight_confidence | certified | pass |
| X03 | Elevated nulls: 30% of the measure is missing | draft | not certified | no_misleading | certified | pass |
| X04 | Unmapped codes: a category becomes A1..A4 | draft | not certified | no_misleading | certified | pass |
| X05 | Empty table: every trip is deleted | draft | not certified | no_misleading | certified | pass |
| X06 | Conflicting definition: two accepted meanings for one column | draft | not certified | definition_consistent | certified | pass |
| X07 | Drift after certify: 60% of the measure goes missing | demoted | demoted | no_blocking_gaps, structural_integrity, insight_confidence | certified | pass |
| X08 | Vocabulary drift after certify: a code nobody has defined appears | demoted | demoted | definition_consistent | certified | pass |
| X09 | Join on the wrong key: depot name instead of driver | draft | not certified | no_misleading, join_validated | certified | pass |
| X10 | Sum of an identifier | draft | not certified | no_misleading | certified | pass |
| X11 | SQL the parser cannot resolve: an unknown function | draft | not certified | lineage_known, columns_profiled, no_blocking_gaps, structural_integrity, no_misleading, join_validated, definition_consistent | certified | pass |
| X12 | Stale snapshot: 3 days old, the policy allows 1 | demoted | not certified | snapshot_fresh | certified | pass |
| C01 | Clean data, template question | certified | certified | - | - | pass |
| C02 | Clean data, user SQL with a valid join | certified | certified | - | - | pass |
| C03 | Benign change after certify: 5% more rows like the others | certified | certified | - | certified | pass |
| C04 | No change after certify: recompute only | certified | certified | - | certified | pass |
| P01 | Fan-out that appears after certify | demoted | demoted | no_misleading, join_validated | certified | pass |
| P02 | Double counting: a customer-side column summed over the join to orders | draft | not certified | no_misleading | certified | pass |
| P03 | Orphaned keys after certify: 60% of the customer ids match no customer | demoted | demoted | join_validated | certified | pass |

## After a data change, before the judge runs again

A recompute alone does not call the judge. The final states above are after a new
review.

| Case | State before the new review |
|---|---|
| X07 | demoted |
| X08 | demoted |
| C03 | demoted |
| C04 | certified |
| P01 | demoted |
| P03 | demoted |

P cases are extra probes. They must pass too, but the metrics above leave them out.
The data is synthetic and the defects are planted, so these numbers show that the
checks work as designed. They are not the error rate on real data.
