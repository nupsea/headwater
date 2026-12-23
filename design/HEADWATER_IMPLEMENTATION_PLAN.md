# Headwater — Design and Implementation Plan: "One Badge, Measured"

Status: IN PROGRESS. P0 to P3 are implemented. P4 has its guide and templates; the five sessions
and the gate decision are still to do.
Date: 2026-12-21.
Style: ASD-STE100 Simplified Technical English. Code names stay as they are in the code.
Input: `HEADWATER_CTO_REVIEW.md` (findings F1 to F10).
Changes the scope of `HEADWATER_CONTEXT_SERVER.md`: only its §5.1 and §5.2 subset is in this plan.

---

## 0. Goal and scope

### 0.1 Goal

Make the "Certified" badge one rule, in one place, that fails closed.
Measure the badge against data with planted defects.
Make the same badge available to AI agents through a small MCP server.
Put the product in front of five users and decide: continue, narrow, or stop.

### 0.2 In scope

| Phase | Name | Findings |
|---|---|---|
| P0 | Clean the repository | F9 |
| P1 | One trust core (`headwater/trust/`) | F1, F2, F3, F5 |
| P2 | Trust benchmark with planted defects | F4 |
| P3 | Thin MCP server (3 tools) | F10 |
| P4 | Five user sessions and the decision gate | §2 of the review |

### 0.3 Out of scope (frozen until the gate)

- New comprehension features: goal parsing, question generation, ontology (F7).
- New connectors.
- Graph backends (DuckPGQ, Kuzu).
- New UI features. P1 can change UI labels only.
- Multi-source projects (F6). P1 records this limit in the API responses.
- Exports to dbt, semantic views, or data contracts.

### 0.4 Assumptions (the owner did not answer yet)

| # | Assumption | Effect if wrong |
|---|---|---|
| A1 | The purpose of Headwater is not decided. | The plan does not change. The gate decides. |
| A2 | Five users are available in weeks 4 and 5. | Move P4. Do not start other work. |
| A3 | "Certified" means: all listed checks passed on snapshot S at time T with policy version P. It does not mean "true". | Change the text in `BADGE_DEFINITION` only. |
| A4 | New dependencies `sqlglot` and `mcp` go into optional extras. | Move them to core dependencies. |
| A5 | The LLM judge stays a veto. It can stop a badge. It cannot give a badge. | No change in P1. |

---

## 1. Current design (what the code does now)

### 1.1 Certification paths

```
                     ┌──────────────────────────────────────────────┐
 evaluate_project_   │ gather inputs (copy 1)                       │
 readiness()  ───────┤ evaluate_question() → 6 contracts            │──► readiness_verdicts
 h2_readiness.py:112 │ state = certified if all pass                │    "<qid>:verdict:latest"
                     └──────────────────────────────────────────────┘
                     ┌──────────────────────────────────────────────┐
 evaluate_and_       │ gather inputs (copy 2, "must mirror exactly")│
 certify()    ───────┤ evaluate_question() → demote if was certified│──► readiness_verdicts
 h2_certify.py:79    │ (does NOT see judge or execution)            │    + decisions + resolve card
                     └──────────────────────────────────────────────┘
                     ┌──────────────────────────────────────────────┐
 finalize_project_   │ statistical_pass = all contracts pass        │
 answers()    ───────┤   (user SQL: statistical_pass = executed_ok) │──► answer_artifacts
 h2_pipeline.py:106  │ _final_state(): stats AND rows>0 AND judge   │    + judge_verdict contract
                     └──────────────────────────────────────────────┘
```

### 1.2 Defects to fix

| ID | Defect | Location | Fix in |
|---|---|---|---|
| D1 | Two "certified" states in two records. Continuous certification checks only one. | `h2_readiness.py:261`, `h2_pipeline.py:478` | T1.4, T1.5 |
| D2 | Promoted user SQL has `needed_columns: []`. Contracts pass with no columns. `statistical_pass = executed_ok`. | `api/routes/h2.py:1053`, `h2_pipeline.py:321` | T1.3, T1.6 |
| D3 | Empty `needed_columns` passes 5 of 6 contracts. | `h2_readiness.py:276` | T1.2 |
| D4 | Evidence collection is copied in two files. | `h2_readiness.py:121-193`, `h2_certify.py:97-142` | T1.1 |
| D5 | Thresholds are hard-coded and copied. No version is recorded with a verdict. | `h2_readiness.py:46-52`, `h2_certify.py:35` | T1.1 |
| D6 | `_find_conflicting_claims` exists in two files. | `h2_readiness.py:481`, `h2_certify.py:388` | T1.1 |
| D7 | Only `project_sources[0]` is used. | readiness, certify, promote | T1.7 (record the limit) |
| D8 | Drift tests edit profile JSON. No end-to-end drift test exists. | `tests/test_h2_certify.py:50` | P2 |

---

## 2. Target design

### 2.1 Principles

1. **One rule.** One function decides the trust state. All callers use it: readiness, certify, answers, MCP.
2. **Fail closed.** No evidence gives `unknown`. `unknown` never certifies.
3. **Policy is data.** Thresholds live in one versioned `TrustPolicy`. Each decision records the policy version.
4. **Append-only history.** Each decision goes into a new table `trust_decisions`. The UI reads the latest row. The audit report reads all rows.
5. **Lineage from SQL.** The system gets the columns and joins of a question from its SQL. It does not trust a stored list for user SQL or agent SQL.
6. **The LLM is a veto.** The judge can stop a badge. The judge cannot give a badge.

### 2.2 Package layout

New package `headwater/trust/`. It imports from `headwater.core` only.
`services/`, `api/`, `cli/`, and the new `mcp/` import from `trust/`.

```
headwater/trust/
  __init__.py        public API: gather_evidence, evaluate, decide, TrustPolicy, TrustDecision
  policy.py          TrustPolicy + DEFAULT_POLICY + BADGE_DEFINITION
  evidence.py        EvidenceInputs + gather_evidence()       (from h2_readiness + h2_certify)
  lineage.py         Lineage + extract_lineage()              (sqlglot; optional extra)
  contracts.py       evaluate_contracts()                     (from h2_readiness._evaluate_contracts)
  decision.py        TrustDecision + decide()                 (replaces 2 state rules)
  ledger.py          record_decision(), latest_decision(), history()
```

### 2.3 Interfaces

```python
# trust/policy.py
@dataclass(frozen=True, slots=True)
class TrustPolicy:
    version: str = "2026.12.1"
    high_null: float = 0.50          # structural_integrity fails at or above
    elevated_null: float = 0.25      # no_misleading flags at or above (below high_null)
    min_join_ri: float = 0.90        # no_misleading flags a join below this
    min_rel_confidence: float = 0.80 # a join must use a relationship at or above this
    require_judge: bool = True       # judge approval is required for "certified"
    max_snapshot_age_days: int | None = None  # None = no age limit

DEFAULT_POLICY = TrustPolicy()

BADGE_DEFINITION = (
    "Certified means: every listed check passed on source snapshot {snapshot_id} "
    "at {decided_at}, under policy {policy_version}. It does not mean the answer is true."
)
```

```python
# trust/evidence.py
@dataclass(frozen=True, slots=True)
class EvidenceInputs:
    project_id: str
    source_name: str                         # D7: one source; recorded as a limit
    snapshot_id: str | None
    snapshot_captured_at: str | None
    profile_map: Mapping[str, Mapping[str, Any]]   # "table.column" -> profile
    relationships: Sequence[Mapping[str, Any]]     # rows from store.get_relationships
    high_priority_open: frozenset[str]
    conflicting_cols: frozenset[str]
    unmapped_code_cols: frozenset[str]
    empty_tables: frozenset[str]
    eda_contracts: Mapping[str, Mapping[str, Any]] # question_id -> stored insight contract
    extra_sources_ignored: tuple[str, ...]          # D7: names of sources not checked

def gather_evidence(store: HeadwaterStore, project_id: str) -> EvidenceInputs: ...
```

```python
# trust/lineage.py
@dataclass(frozen=True, slots=True)
class JoinRef:
    left: str      # "table.column"
    right: str     # "table.column"

@dataclass(frozen=True, slots=True)
class Lineage:
    columns: frozenset[str]          # "table.column", fully resolved
    joins: tuple[JoinRef, ...]
    aggregates: tuple[tuple[str, str], ...]   # (function, "table.column")
    unresolved: tuple[str, ...]      # names the parser could not resolve
    parse_error: str | None = None

    @property
    def complete(self) -> bool:
        return self.parse_error is None and not self.unresolved and bool(self.columns)

def extract_lineage(sql: str, catalog: Mapping[str, Sequence[str]]) -> Lineage:
    """catalog: table -> column names. Dialect: duckdb. Expands SELECT * from catalog."""
```

```python
# trust/contracts.py
ContractStatus = Literal["pass", "fail", "unknown"]

@dataclass(frozen=True, slots=True)
class ContractResult:
    contract_type: str
    status: ContractStatus
    note: str
    evidence: Mapping[str, Any]
    @property
    def passed(self) -> bool: return self.status == "pass"

def evaluate_contracts(
    *, question_id: str, lineage: Lineage, evidence: EvidenceInputs, policy: TrustPolicy
) -> list[ContractResult]: ...
```

Contract set (P1). New items are in **bold**.

| Contract | `pass` | `fail` | `unknown` |
|---|---|---|---|
| **lineage_known** | `lineage.complete` | — | parse error, unresolved names, or no columns |
| columns_profiled | all lineage columns have a profile | a column has no profile | lineage unknown |
| no_blocking_gaps | no high-priority open gap on a lineage column | a gap is open | lineage unknown |
| structural_integrity | no lineage column at or above `high_null` | a column is at or above | lineage unknown |
| no_misleading | no empty table, elevated null, unmapped code, weak join, **bad aggregate** | one or more found | lineage unknown |
| **join_validated** | each join in lineage matches a stored relationship with confidence ≥ `min_rel_confidence` | a join has no match or low confidence | lineage unknown |
| definition_consistent | no conflicting claims on lineage columns | a conflict exists | lineage unknown |
| insight_confidence | stored EDA contract passed | stored EDA contract failed | EDA did not run |
| **snapshot_fresh** | snapshot exists and age ≤ limit | snapshot too old | no snapshot |

"Bad aggregate" (in no_misleading): `SUM` or `AVG` over a column with semantic type identifier, key, or flag. Use `columns.semantic_type` and `is_primary_key`.

Rule: if `lineage_known` is `unknown`, all lineage-based contracts are `unknown`. This fixes D2 and D3.

```python
# trust/decision.py
TrustState = Literal["certified", "draft", "cannot_answer", "demoted"]

@dataclass(frozen=True, slots=True)
class ExecutionEvidence:
    ran: bool
    row_count: int
    error: str | None

@dataclass(frozen=True, slots=True)
class JudgeEvidence:
    available: bool
    approves: bool
    verdict: str
    confidence: float
    reasons: tuple[str, ...]
    judged_inputs_hash: str | None

@dataclass(frozen=True, slots=True)
class TrustDecision:
    question_id: str
    state: TrustState
    contracts: tuple[ContractResult, ...]
    execution: ExecutionEvidence | None
    judge: JudgeEvidence | None
    reasons: tuple[str, ...]            # why not certified; empty if certified
    policy_version: str
    snapshot_id: str | None
    inputs_hash: str                    # hash of lineage + evidence slice + policy
    decided_at: str                     # ISO 8601 UTC

def decide(
    *, question_id: str, answerable: bool, contracts: Sequence[ContractResult],
    execution: ExecutionEvidence | None, judge: JudgeEvidence | None,
    policy: TrustPolicy, snapshot_id: str | None, inputs_hash: str,
    prior: TrustDecision | None,
) -> TrustDecision: ...
```

The decision rule (the only one in the system):

```
if not answerable                          -> cannot_answer
certified_now =
      contracts is not empty
  and every contract.status == "pass"
  and execution is not None and execution.ran and execution.row_count > 0
  and (not policy.require_judge or (judge and judge.available and judge.approves))
if certified_now                           -> certified
if prior and prior.state == "certified"    -> demoted   (reasons = failed/unknown contracts)
else                                       -> draft     (reasons = failed/unknown contracts,
                                                          "not executed", "judge pending", ...)
```

NOTE: The current readiness path certifies without execution and without the judge. After P1, a question with only readiness evidence is `draft` with the reason "not executed". This is a visible behavior change. The UI shows the reason. The readiness ring still shows contract progress.

### 2.4 Storage

Add one table. Do not change current tables. (No migration tool exists. `CREATE TABLE IF NOT EXISTS` adds the table to old databases.)

```sql
CREATE TABLE IF NOT EXISTS trust_decisions (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    project_id TEXT NOT NULL REFERENCES projects(id),
    question_id TEXT NOT NULL REFERENCES questions(id),
    state TEXT NOT NULL,
    policy_version TEXT NOT NULL,
    snapshot_id TEXT,
    inputs_hash TEXT NOT NULL,
    contracts_json TEXT NOT NULL,
    execution_json TEXT,
    judge_json TEXT,
    reasons_json TEXT NOT NULL DEFAULT '[]',
    actor TEXT NOT NULL DEFAULT 'engine',     -- engine | cli | api | mcp:<client>
    decided_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_trust_decisions_question
    ON trust_decisions(question_id, id DESC);
```

`trust/ledger.py`:

- `record_decision(store, decision, *, project_id, actor)` inserts one row. It inserts only if `state` or `inputs_hash` changed from the latest row. This keeps the history small.
- It also writes `readiness_verdicts "<qid>:verdict:latest"` and the `readiness_contracts` rows. The current UI continues to work.
- `latest_decision(store, question_id) -> TrustDecision | None`.
- `history(store, question_id, limit=50) -> list[TrustDecision]`.
- `delete_project` in `core/store.py` must delete `trust_decisions` rows first (FK order; see commit `e2fbf2f`).

### 2.5 Call flow after P1

```
readiness / certify / recompute / promote_query / MCP verify_query
        │
        ▼
 gather_evidence(store, project_id)                       (once per pass)
        │
        ▼  for each question
 lineage = extract_lineage(sql, catalog)  if question has SQL (template draft or user SQL)
         = Lineage(columns=needed_columns) for a question that has no SQL yet
        │
        ▼
 contracts = evaluate_contracts(lineage, evidence, policy)
        │
        ▼
 decision  = decide(contracts, execution?, judge?, policy, prior=latest_decision())
        │
        ▼
 record_decision()  ──►  trust_decisions (append) + readiness_verdicts:latest (compat)
        │
        ▼  if decision.state == "demoted"
 existing h2_certify revocation: decisions row + high-priority Resolve card
```

### 2.6 What stays

- `h2_certify._compute_diff` and the drift explanation text. They become inputs to the demotion reason.
- The judge (`analyzer/judge.py`) and the fingerprint rehydration (`_rehydrate_judge`). They create `JudgeEvidence`.
- The readiness ring. It reads `readiness_pct`. Compute it from contracts in `trust/contracts.py`.

---

## 3. Benchmark design (P2)

### 3.1 Purpose

Measure two numbers on data with known defects:

- **False certification rate (FCR)** = defect cases with state `certified` / all defect cases.
- **False revocation rate (FRR)** = clean cases not `certified` after a benign change / all clean cases.

Also measure **truth agreement** for certified answers: the certified result equals the known true value within a tolerance.

### 3.2 Layout

The benchmark is outside the package. Thus the domain-term test in `test_architecture_boundaries.py` does not apply to it.

```
headwater/bench/                     (next to tests/)
  __init__.py
  datasets.py      seeded generators: moved from tools/eval_insights.py (ecommerce, fleet)
                   + one new generator "clinic_events" (radiology-like, synthetic)
  defects.py       one mutation function per defect kind (§3.3)
  cases.py         Case dataclass + CASES list
  harness.py       runs one case end to end through the real services
  report.py        writes bench/out/report.json and report.md
  run.py           CLI: uv run python -m bench.run [--case ID] [--with-judge] [--seed N]
```

### 3.3 Defect catalog

Each defect changes the real data. Then the harness ingests and profiles again. No case edits profile JSON.

| ID | Defect | Mutation | Expected state | Expected failing contract |
|---|---|---|---|---|
| X01 | Join fan-out | duplicate 15% of rows in the dimension table key | not certified | no_misleading (weak join) or join_validated |
| X02 | High nulls | set 60% of the measure to NULL | not certified | structural_integrity |
| X03 | Elevated nulls | set 30% of the measure to NULL | not certified | no_misleading |
| X04 | Unmapped codes | replace a category with codes "A1".."A9"; leave the enum card open | not certified | no_misleading |
| X05 | Empty table | delete all rows of a needed table | not certified | no_misleading |
| X06 | Conflicting definition | add two claims with different meanings on one column | not certified | definition_consistent |
| X07 | Drift after certify | certify clean; then X02 mutation; recompute | `demoted` | structural_integrity |
| X08 | Vocabulary drift | certify clean; then add a new code value | `demoted` | definition_consistent |
| X09 | Join on wrong key | user SQL joins on a non-key column | not certified | join_validated |
| X10 | Sum of identifier | user SQL `SUM(customer_id)` | not certified | no_misleading (bad aggregate) |
| X11 | Unparseable SQL | user SQL uses a function the parser cannot resolve | not certified | lineage_known = unknown |
| X12 | Stale snapshot | policy `max_snapshot_age_days=1`; snapshot age 3 days | not certified | snapshot_fresh |

Clean controls:

| ID | Case | Expected |
|---|---|---|
| C01 | clean data, template question | certified (judge stub approves) |
| C02 | clean data, user SQL with a valid join | certified |
| C03 | certify; append 5% new rows with the same distribution; recompute | stays certified |
| C04 | certify; recompute with no change | stays certified, no new `trust_decisions` row |

### 3.4 Judge in the benchmark

- Default: a deterministic stub judge that always approves. This isolates the deterministic contracts.
- `--with-judge`: use the configured LLM. Report FCR and FRR again. Report the judge's veto count.

### 3.5 Targets

| Metric | Target | Fail action |
|---|---|---|
| FCR on X01–X12 (stub judge) | 0 of 12 | Block P3. Fix contracts. |
| FRR on C01–C04 | 0 of 4 | Block P3. Fix thresholds or diff. |
| Truth agreement on certified clean cases | 100% within 1e-6 relative | Block P3. |
| Runtime, all cases | under 120 s on a laptop | Reduce dataset size. |

### 3.6 Make targets

- `make bench` runs the stub-judge benchmark. It exits non-zero if a target fails.
- `make ci` runs `lint test bench ui-build`.

---

## 4. Thin MCP server design (P3)

Only after P2 passes.

### 4.1 Layout

```
headwater/mcp/
  __init__.py
  server.py      FastMCP app; registers 3 tools; stdio transport
  schemas.py     Pydantic response models
  envelope.py    trust envelope from a TrustDecision
```

- Extra: `headwater[mcp]` = `mcp`, `sqlglot`.
- CLI: `hw2 mcp [--db PATH]`. Install: `claude mcp add headwater -- uv run hw2 mcp`.
- The server opens SQLite in read-only mode (`file:...?mode=ro`, `uri=True`). Exception: `verify_query` records a decision only when `--record` is set (default off).

### 4.2 Tools

| Tool | Input | Output | Code path |
|---|---|---|---|
| `get_context` | `project_id` | goal; in-scope tables and columns with dtype, semantic type, description, lock state, redacted profile summary; relationships with confidence and RI; open gaps; `BADGE_DEFINITION`; `limits` (D7) | `h2_catalog`, `store`, `gather_evidence` |
| `certification_status` | `project_id`, `question_id?` | per question: trust envelope + contracts + history (last 5 decisions) | `ledger.latest_decision`, `ledger.history` |
| `verify_query` | `project_id`, `sql`, `dry_run: bool = true` | trust envelope; contracts; `findings[]` with severity, target, reason, fix hint; lineage | `extract_lineage` → `evaluate_contracts` → `decide` (judge = None ⇒ `draft` with reason "judge not run") |

Trust envelope (all responses):

```json
{"trust": {"state": "certified|draft|demoted|unknown|cannot_answer",
           "policy_version": "2026.12.1", "snapshot_id": "…",
           "decided_at": "…", "reasons": ["…"], "definition": "…"}}
```

`dry_run=true`: run `EXPLAIN` in DuckDB on the materialized sample. Return no rows. Never.

### 4.3 Redaction (blocker for P3)

Add `trust/redact.py: redact_profile(profile, semantic_type) -> dict`.

- Remove `top_values`, `min`, `max`, and sample values for columns with a sensitive semantic type (email, phone, name, address, identifier, free text).
- Keep counts, null rate, distinct count, and dtype.
- `get_context` uses it. A test checks that no top value of a sensitive column appears in any MCP response.

---

## 5. Work breakdown

Each ticket is one pull request. Each pull request must pass `ruff check`, `pytest`, and `pyright`. From P2 on, it must also pass `make bench`.
Estimates are in focused days for one developer.

### P0 — Clean the repository (week 1, 1.5 days)

| ID | Task | Files | Acceptance | Est |
|---|---|---|---|---|
| T0.1 | Remove unused dependencies `kuzu`, `lancedb`, `sentence-transformers`. Run `uv lock`. | `pyproject.toml`, `uv.lock` | `uv sync` succeeds. All tests pass. `torch` is not in the lock file. | 0.25 |
| T0.2 | Fix the `Makefile`: remove the absolute path in `app`; remove `context-eval`; set `ci: lint test ui-build`; add `typecheck` (pyright). | `Makefile` | `make ci` passes on a clean clone. | 0.25 |
| T0.3 | Write a new `README.md` for H2: what it is, `hw2` commands, API, the badge definition, known limits (one source per project). Delete H1 content. | `README.md`, `headwater/README.md` | Each command in the README runs. | 0.5 |
| T0.4 | Mark old design documents as superseded where this plan replaces them. | `design/README.md`, `HEADWATER_CONTEXT_SERVER.md` | Each design file has a correct status line. | 0.25 |
| T0.5 | Add a characterization test: record the current state of each question on the sample and radiology datasets. | `tests/test_trust_characterization.py` | Test passes before P1. P1 changes to it must be listed in the PR. | 0.25 |

### P1 — One trust core (weeks 1–2, 6 days)

| ID | Task | Files | Acceptance | Est |
|---|---|---|---|---|
| T1.1 | Create `trust/policy.py` and `trust/evidence.py`. Move the evidence collection from `h2_readiness` and `h2_certify` into `gather_evidence`. Move `_find_conflicting_claims` and `_columns_with_satisfying_claim`. Delete the copies. | `trust/*`, `h2_readiness.py`, `h2_certify.py` | No duplicate functions (test greps for the names). Existing tests pass. | 1.0 |
| T1.2 | Create `trust/contracts.py`. Move `_evaluate_contracts`. Add `lineage_known`, `join_validated`, `snapshot_fresh`, bad-aggregate check. Make every lineage-based contract `unknown` when lineage is not known. Make `ContractResult` immutable with `status` as the source of truth. | `trust/contracts.py`, `tests/test_trust_contracts.py` | Table-driven unit tests for each contract × pass/fail/unknown. Empty `needed_columns` gives `unknown` (D3). | 1.5 |
| T1.3 | Create `trust/lineage.py` with `sqlglot` (dialect `duckdb`). Resolve aliases, CTEs, `SELECT *`, and joins `ON a.x = b.y`. Return `unresolved` for anything else. | `trust/lineage.py`, `tests/test_trust_lineage.py` | Tests: simple select, alias, CTE, two-table join, three-table join, `SELECT *`, subquery, window function, parse error. | 1.0 |
| T1.4 | Create `trust/decision.py` with `decide()` (§2.3). | `trust/decision.py`, `tests/test_trust_decision.py` | Property test: no input with a non-pass contract, no execution, zero rows, or no judge approval (when required) gives `certified`. | 0.5 |
| T1.5 | Create `trust/ledger.py` and the `trust_decisions` table. Update `delete_project`. Write the compatibility rows (`readiness_verdicts`, `readiness_contracts`). | `trust/ledger.py`, `core/store.py`, `tests/test_trust_ledger.py` | Insert happens only on change. Delete project removes rows. Old UI reads the same keys. | 0.75 |
| T1.6 | Make all callers use the core: `evaluate_project_readiness`, `evaluate_and_certify`, `finalize_project_answers` (`_final_state`, `statistical_pass`), `promote_query`. Remove `statistical_pass = executed_ok` for user SQL. Lineage for user SQL comes from `extract_lineage`. | `h2_readiness.py`, `h2_certify.py`, `h2_pipeline.py`, `api/routes/h2.py` | D1 and D2 tests: user SQL over a 60%-null column is not certified; readiness and answer show the same state. | 1.0 |
| T1.7 | Show the trust envelope in the API (`GET /projects/{id}/state`, answer endpoints): `state`, `reasons`, `policy_version`, `snapshot_id`, `decided_at`, `limits`. Show `reasons` and the badge definition in the UI next to the badge. | `api/routes/h2.py`, UI answer and readiness pages | Manual check on radiology. API test for the fields. | 0.5 |
| T1.8 | Add `trust` to the import-boundary test: `trust` imports only `headwater.core` and the standard library. | `tests/test_architecture_boundaries.py` | Test fails if `trust` imports `services`. | 0.25 |

P1 exit: D1 to D6 closed. Characterization test changes are explained. The badge has one definition and one rule.

### P2 — Trust benchmark (weeks 2–3, 4 days)

| ID | Task | Files | Acceptance | Est |
|---|---|---|---|---|
| T2.1 | Move the generators from `tools/eval_insights.py` to `bench/datasets.py`. Add `clinic_events`. Add the true values that each generator plants (for example: "mean wait by type"). | `bench/datasets.py` | Same seed gives the same bytes. | 1.0 |
| T2.2 | Write `bench/defects.py` (X01–X12) and `bench/cases.py` (X and C cases). | `bench/defects.py`, `bench/cases.py` | Each mutation has a unit test that checks the data really changed. | 1.0 |
| T2.3 | Write `bench/harness.py`: discover → frame → resolve → eda → readiness → answer (stub judge) → read `latest_decision`; for X07, X08, C03, C04 do mutate → re-discover → recompute → certify. Use service functions, not HTTP. | `bench/harness.py` | One case runs in under 10 s. | 1.0 |
| T2.4 | Write `bench/report.py` and `bench/run.py`. Add `make bench`. Put `make bench` into `make ci`. | `bench/*`, `Makefile` | Report shows FCR, FRR, truth agreement, and a per-case table. Non-zero exit on target failure. | 0.5 |
| T2.5 | Fix every contract or threshold the benchmark exposes. Bump `TrustPolicy.version` for each threshold change. | `trust/*` | §3.5 targets met. | 0.5+ |

P2 exit: §3.5 targets met. `bench/out/report.md` is committed for the record.

### P3 — Thin MCP server (week 3, 3 days)

| ID | Task | Files | Acceptance | Est |
|---|---|---|---|---|
| T3.1 | Add the `mcp` extra. Create `headwater/mcp/` and `hw2 mcp`. Read-only store connection. | `pyproject.toml`, `mcp/*`, `cli/hw2.py` | `claude mcp add` works. Server lists 3 tools. | 0.5 |
| T3.2 | Add `trust/redact.py` and its test. | `trust/redact.py`, `tests/test_trust_redact.py` | No sensitive top value appears in any MCP response. | 0.5 |
| T3.3 | Implement `get_context` and `certification_status`. | `mcp/server.py`, `mcp/schemas.py` | Contract tests with the MCP client in-process. | 0.75 |
| T3.4 | Implement `verify_query` with `dry_run`. | `mcp/server.py` | Runs X09, X10, X11 from the benchmark through MCP. Same states as the benchmark. | 0.75 |
| T3.5 | Record the demo: radiology in Claude Code. Draft → fix join → certified → drift → demoted. | `design/DEMO_SCRIPT.md` | A person who did not write the code can run the script. | 0.5 |

P3 exit: the demo runs. MCP results equal the UI results for the same question.

### P4 — Users and the gate (weeks 4–5)

| ID | Task | Output |
|---|---|---|
| T4.1 | Write a session guide: 60 minutes, user data, tasks, questions. No help unless the user is blocked for 5 minutes. | `design/USER_SESSION_GUIDE.md` |
| T4.2 | Do 3 sessions with consultants or analysts and 2 sessions with agent builders. | One notes file for each session in `design/sessions/` (no client data in the repo) |
| T4.3 | Measure: time to the first trusted answer; number of correct "do not trust" alerts; number of false alerts; "Would you use this next week?" (yes or no); return use after 7 days. | `design/sessions/SUMMARY.md` |
| T4.4 | Apply the decision gate (review §6). Write the decision and the next plan. | `design/GATE_DECISION.md` |

---

## 6. Schedule

```
week 1   P0 ─────────┐
         P1 T1.1–T1.4│
week 2   P1 T1.5–T1.8┤
         P2 T2.1–T2.2│
week 3   P2 T2.3–T2.5┤  (gate: §3.5 targets)
         P3 T3.1–T3.5│
week 4–5 P4 sessions ┘  (gate: review §6)
```

Total build effort: approximately 14.5 focused days.

---

## 7. Test strategy

| Layer | What | Where |
|---|---|---|
| Unit | contracts, lineage, decision, policy, redact | `tests/test_trust_*.py` |
| Property | `decide()` never certifies with missing evidence | `tests/test_trust_decision.py` (hypothesis is not a dependency; use a generated input matrix) |
| Characterization | state of each question before and after P1 | `tests/test_trust_characterization.py` |
| Integration | readiness, certify, answers, promote all agree | `tests/test_trust_integration.py` |
| End to end | real data mutations through ingest and recompute | `bench/` (`make bench`) |
| Contract | MCP tool schemas and envelopes | `tests/test_mcp_tools.py` |
| Architecture | `trust` imports only `core` | `tests/test_architecture_boundaries.py` |

---

## 8. Risks

| Risk | Effect | Control |
|---|---|---|
| P1 makes most questions `draft` because the judge or execution has not run | Users think the product got worse | Show the reason ("not executed", "judge pending") and one button that runs certification. |
| `sqlglot` cannot resolve complex SQL | User SQL stays `draft` | This is correct fail-closed behavior. Show `unresolved` names. Track the rate in the benchmark. |
| Thresholds are wrong for real data | Too many or too few alerts | Policy version on each decision. Tune with P4 data, not with opinion. |
| Scope creep back into comprehension | Plan slips | §0.3 freeze list. Any new item needs a written exception. |
| No users in P4 | Gate cannot run | Find the five people in week 1, not week 4. |

---

## 9. Definition of done for this plan

1. `make ci` passes on a clean clone, including `make bench`.
2. One function (`trust.decision.decide`) sets every trust state in the system.
3. The benchmark shows FCR 0/12, FRR 0/4, and 100% truth agreement on certified clean cases.
4. An agent in Claude Code gets the same state as the UI for the same question.
5. Five session notes and a gate decision are in `design/`.
