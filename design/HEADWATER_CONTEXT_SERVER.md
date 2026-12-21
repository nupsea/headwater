# Headwater — Context & Trust Server (MCP)

Status: PROPOSAL, SCOPED. Direction approved 2026-12-21 (option B of the ECL review).
Only a 3-tool subset (`get_context`, `certification_status`, `verify_query`) is planned,
as phase P3 of `HEADWATER_IMPLEMENTATION_PLAN.md`, after the trust benchmark passes. The
rest of this document waits for the decision gate in `HEADWATER_CTO_REVIEW.md` §6.
Date: 2026-12-21.
Replaces: the v3 "pluggable LLM query harness" in `HEADWATER2_VISION.md`.

## 1. Why

Two external signals, one internal gap.

- **ECL** (Packkildurai, *Data Engineering After AI*, Data Engineering Weekly, 2026-12-21):
  the work after AI is Extract, Contextualize, Link. A Contextualize pipeline keeps a
  versioned, queryable **Context Store**, and agents "should query the Context Store
  first", then the data. Open problems named: who owns conflicting definitions, how
  discovered context is validated and graduated.
- **Market, 2026**: every major platform now serves context to agents over MCP
  (Databricks Unity Business Semantics + Genie MCP, Snowflake semantic views + managed
  MCP, dbt-mcp, AWS Context, Fabric IQ, Atlan). Gartner, as cited by vendors: most
  MCP-only agentic analytics projects fail without consistent semantics. Trust is
  becoming a machine-checkable signal, not a catalog badge.
- **The gap**: Headwater already *is* a Contextualize pipeline (reasoning engine =
  pipeline; knowledge projection + provenance ledger = Context Store; drift-triggered
  re-certification = event-driven re-validation). But everything it knows is reachable
  only through its own UI. The consumer that is growing fastest, an agent the user
  already runs, cannot ask it anything.

The move: expose Headwater's context and its **per-answer, fail-closed, self-revoking
certification** to any agent over MCP. Headwater does not become the agent; it becomes
the thing the agent checks before it trusts a number.

What we have that the platforms do not: project-scoped meaning (Finance's "revenue" and
Sales' "revenue" are both correct, each for its own goal: the ECL ownership problem,
answered by scoping instead of arbitration), and certification that is earned from
evidence and revoked on drift, rather than clicked. And it works before any platform
exists: messy, multi-vendor, local-first data.

## 2. Users

| User | Job | What they call |
|---|---|---|
| Consultant / analyst (existing beachhead) | Use Claude/Cursor on client data without the agent inventing meaning | context, readiness, verify |
| **Agent builder (new)** | Ground an analytics agent; gate its answers on trust; show provenance to end users | all tools, programmatically |

The agent builder is a new persona; add it to `HEADWATER2_PERSONAS.md` when this lands.

## 3. Principles (inherit invariants, add two)

1. **Read-only by default.** v1 tools never mutate state. Writes (§5.3) are opt-in and
   land as *proposals* (Resolve cards), never as truth. Advisory boundary I-4/I-6 holds.
2. **Summary contract (I-3) extends to MCP.** Responses carry names, types, stats,
   relationships, definitions, verdicts. Never rows. Top-k values and min/max of columns
   flagged sensitive are redacted. Gap: H1's stat-value redaction was not carried over
   (`core/redaction.py` only redacts secrets); a `redact_profile_for_export()` helper is a
   prerequisite.
3. **Fail closed, everywhere.** Every response carries
   `trust: {state: certified|draft|unknown, as_of, snapshot_id, reasons[]}`. Missing,
   stale (snapshot older than the latest discovery), or uncomputed evidence ⇒ `draft` or
   `unknown`, never `certified`. The badge is sacred over the wire too.
4. **Scope is explicit.** Meaning-bearing tools take `project_id`. Without it they return
   source-level meaning plus `scoped_meanings: [{project, definition}]` when projects
   disagree, so the agent sees the conflict instead of a silent pick.
5. **Headwater does not write the agent's SQL.** It supplies context and checks SQL the
   agent wrote (§5.2). This keeps the vision's "not NL-to-SQL" line intact.

## 4. Architecture

```
 agent (Claude Code / Desktop / Cursor / custom SDK agent)
        │  MCP (stdio now; streamable HTTP later)
        ▼
 headwater/mcp/server.py      thin adapter, api tier (I-9: imports inward only)
        │  in-process calls, same store (no HTTP hop to FastAPI)
        ▼
 services/h2_catalog · h2_readiness · h2_certify · h2_report · h2_answer(join safety)
 knowledge/projection (KnowledgeProjection) · reasoning/ledger (ProvenanceLedger)
        ▼
 SQLite (SoR) · DuckDB (analytical; touched only by verify dry-run, §5.2)
```

- Package: `headwater/mcp/` with `server.py` (tool registration), `schemas.py` (Pydantic
  response models shared with tests), `trust.py` (the trust envelope + staleness rule).
- Dependency: the official MCP Python SDK (`mcp`), behind an optional extra
  (`headwater[mcp]`) so the minimal install stays lean.
- Entry point: `hw2 mcp --db <path>`; documented `claude mcp add headwater -- hw2 mcp`.
- Concurrency: the server opens the SQLite store read-only (`mode=ro` URI) in v1, so it
  can run beside the API/pipeline without lock contention.

## 5. Tool surface

### 5.1 v1 — context and verdicts (read-only)

| Tool | Returns | Backed by |
|---|---|---|
| `list_projects()` | id, goal, sources, question count, certified count | `h2_project` |
| `get_context(project_id)` | goal; in-scope tables/columns with meaning, concept, grain, lock state; definitions; validated relationships with confidence; known gaps. The "read this first" bundle | `h2_catalog`, projection, definitions |
| `describe_column(source, table, column, project_id?)` | meaning, ontology concept, lock state, redacted profile summary, provenance (who/what/when, L-proposed vs human-locked), scoped meanings | `h2_catalog`, ledger, projection |
| `get_join_path(project_id, from_table, to_table)` | validated path(s), key columns, relationship confidence, fan-out/grain warnings | projection `paths`, `_check_join_safety` |
| `check_readiness(project_id, question)` | if `question` matches a project question: its persisted verdict (have / trustworthy / risky / missing / misleading, per contract). Else `state: unknown` + nearest proposed questions | `h2_readiness` |
| `certification_status(project_id, question_id)` | certified/draft, as_of, snapshot, the contracts it rests on, **what would break it**, and any demotion record ("was Certified on X; re-verify: reason") | `h2_certify`, ledger |
| resource `headwater://projects/{id}/report` | the audit report (Markdown) | `h2_report` |

### 5.2 v1.1 — `verify_query` (the headline tool for agent builders)

`verify_query(project_id, sql, question_id?)` → a trust stamp for SQL the agent wrote.

- Parse the SQL (add `sqlglot`, also optional extra), extract referenced
  tables/columns/joins/aggregations.
- Check each against the ledger: column meaning locked/vouched? join on a validated
  relationship with confidence ≥ threshold? grain fan-out on the path? any unresolved
  misleading finding (null spike, unmapped code dimension, stale snapshot, conflicting
  definition) in the lineage? aggregation consistent with the column's concept (e.g. no
  SUM over an Identifier)?
- Optional `dry_run=true`: `EXPLAIN` in DuckDB to confirm it binds. No result rows
  returned.
- Returns `{trust, findings: [{severity, column|join, reason, fix_hint}], depends_on}`.
  `certified` only if the query lands entirely on certified ground *and* matches a
  certified question's evidence set; otherwise `draft` with reasons.

This is where Headwater earns its place in an agent loop: the agent writes SQL, asks
"is this safe to trust?", and gets a specific, fixable answer.

### 5.3 v2 — agents as sensors (opt-in writes, proposals only)

- `propose_question(project_id, text)` → registers a custom question (same path as the
  UI's "Add your own question"); readiness computes on next recompute.
- `report_finding(project_id, kind, detail, sql?)` → an agent that saw something odd
  (a number that contradicts a definition, a suspicious null rate) opens a Resolve card.
  This closes the ECL loop: consumers feed the Contextualize pipeline.
- Gated by a server flag `--allow-proposals`; every write is attributed
  (`actor=mcp:<client name>`) in the decision log.

## 6. Mapping to ECL (for the narrative)

| ECL | Headwater |
|---|---|
| Contextualize pipeline, event-driven | reasoning engine + drift-triggered recompute |
| Confidence-tiered validation (judge / expert / investigate) | `h2_judge` + Resolve; make the tiering explicit (option D, separate change) |
| Context Store (versioned, queryable) | knowledge projection + provenance ledger, **now queryable by agents** |
| "Agents query the Context Store first" | `get_context` → `verify_query` → `certification_status` |
| Early vs late binding; graduation | locks = graduated context; export to dbt/semantic views (option C, later) |
| Ownership conflicts (open problem) | project-scoped meaning + `scoped_meanings` surfaced |
| Link | relationships within a source today; cross-source entity linkage deferred (option E) |

## 7. The proof (product demo, not a test suite)

On the radiology dataset, with Claude Code connected via `claude mcp add`:

1. Agent calls `get_context`, writes SQL for "which patient_type waits longest?".
2. `verify_query` returns `draft`: `patient_type` codes unmapped; join to `exams` fans
   out. Agent fixes the join; the code gap stays and is reported honestly.
3. Agent answers "when is wait worst across the day?"; `verify_query` + 
   `certification_status` return `certified` with as_of and snapshot.
4. Land changed data that breaks an assumption; recompute; the same
   `certification_status` call now returns `draft — was Certified on <date>; re-verify:
   <reason>`. The agent's next answer says so, unprompted.

If an agent builder and a consultant each say "I'd put this in my loop", build outward.

## 8. Phasing

- **M1 (v1 tools):** `headwater/mcp/`, trust envelope, read-only store, profile
  redaction helper, the six tools + report resource, contract tests against the golden
  fixtures, stdio entry point, README section.
- **M2 (`verify_query`):** sqlglot parse, ledger checks, DuckDB EXPLAIN dry run, the
  demo in §7.
- **M3 (proposals + HTTP):** opt-in writes, streamable HTTP transport mounted beside
  FastAPI, auth (token per client) before any non-localhost exposure.

## 9. Vision deltas (to apply to `HEADWATER2_VISION.md` once this is accepted)

- Replace "Roadmap note — v3: pluggable LLM query harness" with this server: the user's
  own agent is the query harness; Headwater is its context and trust check.
- "Who it's for": add agent builders alongside consultants/analysts.
- "Not NL-to-SQL" stands, sharpened: Headwater verifies queries, it does not author
  them for agents.
- I-3 text: "never raw rows to an LLM" becomes "never raw rows across any boundary
  (LLM, MCP, export)".

## 10. Risks

- **Platform overlap.** Big vendors own context *inside* their platform. Stay where they
  are not: pre-platform, multi-source, local-first, per-question certification.
- **Scope creep into an agent.** No tool that answers questions in prose or writes SQL
  for the agent. Review every new tool against principle 5.
- **Leakage through profiles.** Top-k values can be PII. Redaction helper is a blocker
  for M1, not a follow-up.
- **Free-text readiness.** `check_readiness` on a new question is only as good as
  question matching; v1 returns `unknown` rather than guessing.
- **Remote exposure.** No HTTP transport without auth (M3).

## 11. Open decisions

1. Transport: stdio-only until M3 (default), or HTTP sooner for hosted agent builders?
2. Writes: ship `propose_question` / `report_finding` in M3 as scoped (default), or never?
3. New optional dependencies `mcp` and `sqlglot` behind a `[mcp]` extra (default), or
   in core?
4. Demo dataset for §7: radiology (default), or a dataset from a real engagement?
