"""Three tools over stdio. Every response is built from a read-only copy of the store."""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any

from mcp.server.mcpserver import MCPServer
from mcp.server.mcpserver.exceptions import ToolError
from mcp.types import ToolAnnotations

from headwater import __version__
from headwater.core.store import HeadwaterStore
from headwater.mcp import schemas as s
from headwater.services.h2_catalog import get_source_catalog
from headwater.services.h2_pipeline import get_project_state
from headwater.services.h2_resolve import build_resolve_cards
from headwater.services.h2_trust import question_sql, trust_envelope
from headwater.services.h2_verify import scratch_copy, verify_sql
from headwater.trust import (
    BADGE_DEFINITION,
    DEFAULT_POLICY,
    ContractResult,
    TrustDecision,
    gather_evidence,
    history,
    is_sensitive,
    redact_error,
    redact_profile,
    redact_sql,
)

_INSTRUCTIONS = """\
Headwater says whether an answer from the user's data can be trusted.
Before you write SQL, call get_context. Before you present a number, call verify_query
with dry_run=false. Always tell the user the trust state and its reasons. Only
"certified" may be presented as checked, and even that does not mean it is true.
Rows are never returned: run the SQL with your own tools to get the numbers."""

_FIXES = {
    "lineage_known": "Use one SELECT over catalog tables, with standard functions, and joins "
    "on column = column. Name the columns you count.",
    "columns_profiled": "Ingest the source again so these columns get statistics.",
    "no_blocking_gaps": "The user must resolve these gaps in Headwater (Resolve page).",
    "structural_integrity": "Use a better filled column, or tell the user what is missing.",
    "no_misleading": "Follow the reason: aggregate before you join, do not sum identifiers, and "
    "ask the user to define codes.",
    "join_validated": "Join on a relationship listed by get_context.",
    "definition_consistent": "The user must settle the definition in Headwater.",
    "insight_confidence": "Tell the user about the data quality issue.",
    "snapshot_fresh": "Ingest the source again.",
}


def build_server(db_path: Path, *, record: bool = False) -> MCPServer:
    """``record`` lets verify_query store a query that ran. It is off by default."""
    server = MCPServer("headwater", instructions=_INSTRUCTIONS, version=__version__)
    read_only = ToolAnnotations(read_only_hint=True, open_world_hint=False)

    @server.tool(annotations=read_only)
    def get_context(project_id: str) -> s.ProjectContext:
        """Goal, tables, columns, valid joins, and open gaps of a project.

        Read this before writing SQL. An unknown project_id returns the known ones.
        Values of sensitive columns are hidden.
        """
        with _open(db_path, project_id) as store:
            return _context(store, project_id)

    @server.tool(annotations=read_only)
    def certification_status(
        project_id: str, question_id: str | None = None
    ) -> s.CertificationStatus:
        """Trust state, reasons, checks, and recent history of the project's questions."""
        with _open(db_path, project_id) as store:
            return _status(store, project_id, question_id)

    @server.tool(annotations=ToolAnnotations(read_only_hint=not record, open_world_hint=False))
    def verify_query(project_id: str, sql: str, dry_run: bool = True) -> s.QueryVerification:
        """Check a SELECT against the project's evidence, and say what to fix.

        dry_run=true only plans the query. dry_run=false also runs it, which is needed
        before it can pass every check. Rows are never returned: only their number,
        counted up to 100,000. A query is stopped after 60 seconds. A new query stays
        "draft" until the user has the judge review it in Headwater.
        """
        if not sql.strip():
            raise ToolError("sql is empty.")
        with _open(db_path, project_id) as store:
            known = {q["id"] for q in store.list_questions(project_id)}
            result = verify_sql(store, project_id, sql, dry_run=dry_run, actor="mcp")
            sensitive = _sensitive_columns(store, project_id)
        execution = result.decision.execution
        recorded = bool(record and result.executed and execution and execution.ran)
        if recorded:
            real = HeadwaterStore(db_path)
            try:
                real.init()
                # Saves what the copy found. The query is not run a second time.
                verify_sql(real, project_id, sql, dry_run=False, actor="mcp", ran=execution)
            finally:
                real.close()
        decision = result.decision
        return s.QueryVerification(
            trust=_trust(decision, result.limits, sensitive),
            checks=_checks(decision, sensitive),
            findings=_findings(decision, sensitive),
            lineage=s.SqlLineage(
                columns=sorted(result.lineage.columns),
                joins=[f"{j.left} = {j.right}" for j in result.lineage.joins],
                unresolved=list(result.lineage.unresolved),
                parse_error=result.lineage.parse_error,
            ),
            executed=result.executed,
            row_count=execution.row_count if execution and execution.ran else None,
            row_count_capped=result.rows_capped,
            recorded=recorded,
            question_id=(
                result.question_id if recorded or result.question_id in known else None
            ),
        )

    return server


@contextmanager
def _open(db_path: Path, project_id: str) -> Iterator[HeadwaterStore]:
    try:
        with scratch_copy(db_path) as store:
            if store.get_project(project_id) is None:
                known = ", ".join(p["id"] for p in store.list_projects()) or "none"
                raise ToolError(f"Unknown project '{project_id}'. Known projects: {known}.")
            yield store
    except (ValueError, FileNotFoundError) as exc:
        raise ToolError(str(exc)) from exc


# ── get_context ───────────────────────────────────────────────────────────────


def _context(store: HeadwaterStore, project_id: str) -> s.ProjectContext:
    build_resolve_cards(store, project_id)
    evidence = gather_evidence(store, project_id)
    scope = set(store.get_project_sources(project_id)[0].get("selected_tables") or [])
    codes = _code_meanings(store, project_id)
    tables = []
    for table in get_source_catalog(store, evidence.source_name, project_id=project_id):
        if scope and table.table_name not in scope:
            continue
        columns = []
        for c in table.columns:
            key = f"{table.table_name}.{c.column_name}"
            profile = evidence.profile_map.get(key, {})
            hidden = is_sensitive(c.column_name, c.semantic_type, profile)
            columns.append(
                s.Column(
                    name=c.column_name,
                    dtype=c.dtype,
                    semantic_type=c.semantic_type or None,
                    description=c.description,
                    locked=c.locked,
                    codes=None if hidden else codes.get(key),
                    profile=redact_profile(profile, c.semantic_type, column=c.column_name),
                )
            )
        tables.append(
            s.Table(
                name=table.table_name,
                row_count=table.row_count,
                description=table.description,
                columns=columns,
            )
        )
    names = {t.name for t in tables}
    goal = (store.get_project(project_id) or {}).get("goal") or {}
    return s.ProjectContext(
        project_id=project_id,
        goal=str(goal.get("statement") or ""),
        source=evidence.source_name,
        snapshot_id=evidence.snapshot_id,
        tables=tables,
        relationships=[
            s.Relationship(
                join=f"{r['from_table']}.{r['from_column']} = {r['to_table']}.{r['to_column']}",
                type=r["rel_type"],
                confidence=r["confidence"],
                referential_integrity=r["referential_integrity"],
            )
            for r in evidence.relationships
            if {r["from_table"], r["to_table"]} <= names
        ],
        open_gaps=_gaps(store, project_id),
        badge_definition=BADGE_DEFINITION.format(
            snapshot_id="S", decided_at="time T", policy_version="P"
        ),
        policy_version=DEFAULT_POLICY.version,
        limits=evidence.limits,
    )


def _gaps(store: HeadwaterStore, project_id: str) -> list[s.Gap]:
    """Without the card's text and payload: both can quote values from the data."""
    out = []
    for r in store.list_resolve_items(project_id):
        if r.get("status") not in ("open", "deferred"):
            continue
        payload = r.get("payload") or {}
        column = payload.get("column")
        out.append(
            s.Gap(
                kind=r["issue_kind"],
                priority=r["priority"],
                column=f"{payload.get('table')}.{column}" if column else None,
                title=r["title"],
                status=r["status"],
            )
        )
    return out


def _code_meanings(store: HeadwaterStore, project_id: str) -> dict[str, dict[str, str]]:
    out: dict[str, dict[str, str]] = {}
    for claim in store.list_semantic_claims(project_id):  # newest first
        value = (claim.get("claim") or {}).get("value")
        if claim.get("claim_type") == "enum_mapping" and isinstance(value, dict):
            defined = {str(k): str(v) for k, v in value.items() if str(v).strip()}
            if defined:
                out.setdefault(f"{claim['table_name']}.{claim['column_name']}", defined)
    return out


# ── certification_status ──────────────────────────────────────────────────────


def _status(
    store: HeadwaterStore, project_id: str, question_id: str | None
) -> s.CertificationStatus:
    state = get_project_state(store, project_id)
    limits = gather_evidence(store, project_id).limits
    sensitive = _sensitive_columns(store, project_id)
    questions = []
    for q in store.list_questions(project_id):
        if q.get("status") == "dropped" or question_id not in (None, q["id"]):
            continue
        past = history(store, q["id"], limit=5)
        latest = past[0] if past else None
        questions.append(
            s.QuestionStatus(
                question_id=q["id"],
                title=q["title"],
                sql=redact_sql(question_sql(store, q), {k.split(".")[-1] for k in sensitive}),
                trust=_trust(latest, limits, sensitive),
                checks=_checks(latest, sensitive) if latest else [],
                history=[
                    s.PastDecision(
                        state=d.state,
                        decided_at=d.decided_at,
                        snapshot_id=d.snapshot_id,
                        policy_version=d.policy_version,
                        reasons=_reasons(d, sensitive),
                    )
                    for d in past
                ],
            )
        )
    if question_id is not None and not questions:
        raise ToolError(f"Unknown question '{question_id}' in project '{project_id}'.")
    current = not state["stale"]
    return s.CertificationStatus(
        project_id=project_id,
        up_to_date=current,
        warning=None
        if current
        else "Data or definitions changed after these states were decided. Do not rely on a "
        "'certified' state until the user recomputes the project in Headwater.",
        questions=questions,
    )


# ── Redacted views of a decision ──────────────────────────────────────────────


def _sensitive_columns(store: HeadwaterStore, project_id: str) -> set[str]:
    evidence = gather_evidence(store, project_id)
    return {
        key
        for table in get_source_catalog(store, evidence.source_name, project_id=project_id)
        for c in table.columns
        if is_sensitive(
            c.column_name,
            c.semantic_type,
            evidence.profile_map.get(key := f"{table.table_name}.{c.column_name}", {}),
        )
    }


def _hide(text: str, decision: TrustDecision, sensitive: set[str]) -> str:
    """Remove the values that a check named, if their column is sensitive."""
    for contract in decision.contracts:
        for column, codes in (contract.evidence.get("undefined_codes") or {}).items():
            if column in sensitive:
                # The note lists the codes right after the column: "t.c (A, B and 2 more)".
                for code in sorted(map(str, codes), key=len, reverse=True):
                    text = text.replace(f"({code}", "(***").replace(f", {code}", ", ***")
    return text


def _reasons(decision: TrustDecision, sensitive: set[str]) -> list[str]:
    error = decision.execution.error if decision.execution else None
    out = []
    for reason in decision.reasons:
        if error and error in reason:
            reason = reason.replace(error, redact_error(error))
        elif decision.judge and reason in decision.judge.reasons:
            continue  # free text from a model that saw result statistics
        out.append(_hide(reason, decision, sensitive))
    return out


def _trust(
    decision: TrustDecision | None, limits: list[str], sensitive: set[str]
) -> s.Trust:
    envelope: dict[str, Any] = trust_envelope(decision, limits)
    if decision is not None:
        envelope["reasons"] = _reasons(decision, sensitive)
    return s.Trust(**envelope)


def _checks(decision: TrustDecision, sensitive: set[str]) -> list[s.Check]:
    return [
        s.Check(name=c.contract_type, status=c.status, note=_hide(c.note, decision, sensitive))
        for c in decision.contracts
    ]


def _findings(decision: TrustDecision, sensitive: set[str]) -> list[s.Finding]:
    """The failed and unknown checks, then what execution and the judge still need."""
    notes = {c.note for c in decision.contracts}
    out = [
        s.Finding(
            severity="blocker" if c.status == "fail" else "unknown",
            check=c.contract_type,
            target=_targets(c),
            reason=_hide(c.note, decision, sensitive),
            fix=_FIXES.get(c.contract_type, ""),
        )
        for c in decision.contracts
        if not c.passed
    ]
    ran = decision.execution is not None and decision.execution.ok
    for raw, reason in zip(_kept(decision), _reasons(decision, sensitive), strict=True):
        if raw in notes:
            continue
        if not ran and "judge" not in raw.lower():
            failed = decision.execution is not None
            out.append(
                s.Finding(
                    severity="blocker" if failed else "pending",
                    check="execution",
                    target=[],
                    reason=reason,
                    fix="Correct the SQL." if failed else "Call again with dry_run=false.",
                )
            )
        else:
            out.append(
                s.Finding(
                    severity="pending",
                    check="judge",
                    target=[],
                    reason=reason,
                    fix="The user saves the query in Headwater and runs certification.",
                )
            )
    return out


def _kept(decision: TrustDecision) -> list[str]:
    """The decision's reasons that ``_reasons`` keeps, before redaction."""
    said = decision.judge.reasons if decision.judge else ()
    return [r for r in decision.reasons if r not in said]


def _targets(contract: ContractResult) -> list[str]:
    """Column and join names from the evidence. Values and counts are left out."""
    evidence = contract.evidence
    out: list[str] = []
    for key in (
        "missing", "blocking_columns", "high_null_columns", "empty_tables",
        "elevated_null_columns", "unmapped_code_columns", "bad_aggregates",
        "repeated_aggregates", "unvalidated", "fan_out", "conflicting_columns",
    ):
        out += [str(v) for v in evidence.get(key) or []]
    out += list(evidence.get("undefined_codes") or {})
    out += [f"{w['from']} -> {w['to']}" for w in evidence.get("weak_joins") or []]
    return list(dict.fromkeys(out))
