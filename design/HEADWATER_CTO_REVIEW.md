# Headwater — CTO Review

Status: Review. Written in ASD-STE100 Simplified Technical English style.
Date: 2026-12-21.
Companion: `HEADWATER_IMPLEMENTATION_PLAN.md` (the plan that follows from this review).

## 1. Summary

Headwater has a good idea and a strong technical base.
Headwater does not have users.
The main claim of the product is "the badge is sacred". The code does not prove this claim.
We found three defects that let the badge show "Certified" without sufficient evidence.
Stop the work on new architecture.
Make the badge correct and measurable.
Then put the product in front of five real users.

## 2. Facts

| Item | Value |
|---|---|
| First commit | 2026-04-08 |
| Last commit | 2026-06-15 (no work for six months) |
| Commits | 247 |
| Python source | approximately 22,000 lines |
| Python tests | approximately 13,000 lines |
| Product directions | 4 in 8 months (H1, H2 vision, reasoning engine, MCP server) |
| Real users | 0 |
| User interviews on record | 0 |

The personas document says "externally validated". The evidence is survey statistics from the web.
It is not evidence from users.

The vision document gives this first test: "a real analyst says that just saved me a week".
Nobody did this test.

## 3. Findings

### F1. The badge has two meanings

The code calculates "certified" in two places:

1. `h2_readiness.evaluate_question` sets `certified` when all six contracts pass.
2. `h2_pipeline._final_state` sets `certified` when the contracts pass, the SQL runs, and the LLM judge approves.

The two results go to different records.
The continuous certification (`h2_certify.evaluate_and_certify`) checks only the first result.
Thus the system can show "certified" in one place and "doubtful" in another place.
A product that sells trust must have one meaning for one badge.

### F2. User SQL can get the badge without data checks

`promote_query` (`api/routes/h2.py:1046`) stores user SQL with `needed_columns: []`.
With no columns, five of the six contracts pass because they have nothing to check.
Then `_finalize_one` (`h2_pipeline.py:321`) sets `statistical_pass = executed_ok`.
Result: user SQL gets "Certified" when it runs, returns rows, and the LLM judge approves.
No null check, join check, or definition check occurs.
This is a fail-open defect.

### F3. An empty column list passes

The contracts in `_evaluate_contracts` (`h2_readiness.py:276`) pass when `needed_columns` is empty.
"No evidence" must give `unknown`. It must not give `pass`.

### F4. Nobody measures if "Certified" is correct

`tools/eval_insights.py` checks the structure of the output. Examples: the SQL runs, a chart exists, the sort order is correct.
It does not check if a certified answer is true.
It does not put known defects into data and check that the badge stops them.
Thus the false-certification rate is unknown.

### F5. The rules that make the badge are hard-coded and copied

The thresholds (null rate 0.50, elevated null rate 0.25, referential integrity 0.90) are constants.
`h2_readiness.py` and `h2_certify.py` both contain the same evidence-collection code.
A comment in `h2_certify.py` says the two must "mirror exactly". Copied code does not stay the same.
Nobody calibrated the thresholds against data.

### F6. Many-to-many is only in the documents

The vision says that a project uses many sources.
Readiness, certification, and query promotion use only `project_sources[0]`.

### F7. Too much effort went into comprehension

Much code tries to understand any dataset: goal parsing, question generation, the ontology, and `h2_project_relevance.py` (1,529 lines).
In 2026, a frontier model does most of this from one prompt.
Headwater competes against the model that the user already has.
A model cannot keep these items across time:

- locked definitions,
- decisions and their provenance,
- source snapshots and drift history,
- contracts that run again after each change.

These items are the value of Headwater. They are memory and verification. They are not comprehension.

### F8. The product surface is too large for one person

The product has 8 connectors, a 5-step UI, an API, a CLI, a graph engine, and a proposed MCP server.
The commit history shows many "honesty" fixes. Examples: "stop silently dropping model replies", "faking an empty workspace".
Each such defect damages a trust product.

### F9. The repository is not clean

- `README.md` describes H1. It shows the `headwater demo` command. That command does not exist. The CLI is now `hw2`.
- `pyproject.toml` lists `kuzu`, `lancedb`, and `sentence-transformers` as core dependencies. No code imports them. `sentence-transformers` installs `torch`, which is very large. The `kuzu` project stopped in 2025.
- `api/routes/h2.py` has 1,356 lines in one file.
- The `Makefile` target `app` uses an absolute path from a different computer (`/Users/sethurama/...`). The target does not work.
- The `Makefile` targets `context-eval` and `ci` call `headwater context-eval`. That command does not exist. Thus `make ci` fails.
- The drift tests in `test_h2_certify.py` change the stored profile JSON directly. They do not change real data. Thus no test checks the full path: data changes, profiles change, the badge goes away.

### F10. The MCP server proposal is correct but too early

The MCP direction agrees with F7 and with the market.
But a full M1 to M3 build is a fifth design without users.
Make it small: three tools only. Use it to test interest from agent builders.

## 4. Questions that the owner must answer

1. What is the purpose of Headwater: a company, an open-source project, a tool for your consulting work, or a portfolio project?
2. Can you get five real people with real data in the next month?
3. What does "Certified" promise? Write the promise in one sentence that a client can read.

Until you answer, the plan uses these defaults:

1. The purpose is not known. The plan keeps all four options open until the validation gate.
2. Yes. The plan schedules five sessions in weeks 4 and 5.
3. "Certified" means: "All listed checks passed on source snapshot S at time T, with policy version P." It does not mean "the answer is true".

## 5. Recommendation

Do the work in this sequence:

1. Clean the repository (F9).
2. Make one badge with one rule, and close the fail-open defects (F1, F2, F3, F5).
3. Build a benchmark with planted defects. Measure the false-certification rate (F4).
4. Build a small MCP server that uses the same badge rule (F10).
5. Do five user sessions. Use the gate in the plan to continue, narrow, or stop.

Do not do this work until the gate:

- new comprehension features (F7),
- new connectors,
- graph backends,
- new UI features,
- multi-source projects (F6). Record F6 as a known limit.

## 6. Decision gate (end of week 5)

| Result | Action |
|---|---|
| 2 or more of 5 users use it again without a request, AND the false-certification rate on planted defects is 0% | Continue. Build the full MCP server and the exports. |
| Users value the assessment report but not the app | Narrow. Make Headwater a "data assessment report" tool. |
| No user comes back | Stop. Keep the connectors, profiler, key detection, and statistics as an open-source library. |
