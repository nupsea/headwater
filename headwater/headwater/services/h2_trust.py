"""Apply the trust core to a project's questions.

Readiness, certification, answers, and query promotion all go through :func:`assess`
and :func:`settle`, so they cannot disagree about a state.
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import asdict, dataclass
from typing import Any

from headwater.core.store import HeadwaterStore
from headwater.trust import (
    BADGE_DEFINITION,
    DEFAULT_POLICY,
    ContractResult,
    EvidenceInputs,
    ExecutionEvidence,
    JudgeEvidence,
    Lineage,
    TrustDecision,
    TrustPolicy,
    decide,
    evaluate_contracts,
    extract_lineage,
    gather_evidence,
    latest_decision,
    record_decision,
)


@dataclass(frozen=True, slots=True)
class Assessment:
    """The deterministic evidence for one question, before execution and the judge."""

    question_id: str
    answerable: bool
    sql_hash: str | None
    lineage: Lineage
    contracts: list[ContractResult]
    inputs_hash: str


@dataclass(frozen=True, slots=True)
class Settled:
    """A recorded decision and the state it replaced."""

    decision: TrustDecision
    prior: TrustDecision | None

    @property
    def lost_badge(self) -> bool:
        return self.decision.state == "demoted" and _state(self.prior) == "certified"

    @property
    def gained_badge(self) -> bool:
        return self.decision.state == "certified" and _state(self.prior) != "certified"


def _state(decision: TrustDecision | None) -> str | None:
    return decision.state if decision else None


def question_lineage(
    question: dict[str, Any], sql: str | None, catalog: Any
) -> Lineage:
    """The columns and joins a question depends on.

    User SQL is trusted for nothing but itself: its lineage comes only from the SQL.
    A question that Headwater proposed also depends on the columns it was proposed
    with, even if the drafted SQL dropped one of them.
    """
    payload = question.get("question") or {}
    needed = frozenset(payload.get("needed_columns") or [])
    if payload.get("user_sql"):
        return extract_lineage(str(payload["user_sql"]), catalog)
    if not sql:
        return Lineage(columns=needed)
    found = extract_lineage(sql, catalog)
    return Lineage(
        columns=found.columns | needed,
        joins=found.joins,
        aggregates=found.aggregates,
        selects=found.selects,
        unresolved=found.unresolved,
        parse_error=found.parse_error,
        join_only=found.join_only - needed,
    )


def question_sql(store: HeadwaterStore, question: dict[str, Any]) -> str | None:
    """The SQL that answers a question now: the user's own, or the latest draft."""
    user_sql = (question.get("question") or {}).get("user_sql")
    if user_sql:
        return str(user_sql)
    artifact = store.get_answer_artifact(f"{question['id']}:answer:latest")
    return artifact.get("sql_text") if artifact else None


def assess(
    question: dict[str, Any],
    sql: str | None,
    evidence: EvidenceInputs,
    policy: TrustPolicy = DEFAULT_POLICY,
) -> Assessment:
    """Run the contracts for one question."""
    qid = question["id"]
    answerable = question.get("answerability", "answerable") != "cannot_answer"
    lineage = question_lineage(question, sql, evidence.catalog) if answerable else Lineage()
    contracts = (
        evaluate_contracts(question_id=qid, lineage=lineage, evidence=evidence, policy=policy)
        if answerable
        else []
    )
    sql_hash = _digest(sql) if sql else None
    inputs_hash = _digest(
        {
            "sql": sql_hash,
            "columns": sorted(lineage.columns),
            "contracts": [[c.contract_type, c.status, dict(c.evidence)] for c in contracts],
            "policy": asdict(policy),
            "snapshot": evidence.snapshot_id,
        }
    )
    return Assessment(qid, answerable, sql_hash, lineage, contracts, inputs_hash)


def _digest(value: Any) -> str:
    blob = json.dumps(value, sort_keys=True, default=str)
    return hashlib.sha256(blob.encode("utf-8")).hexdigest()


def stored_execution(
    prior: TrustDecision | None, assessment: Assessment, evidence: EvidenceInputs
) -> ExecutionEvidence | None:
    """The last execution, if it ran this same SQL on this same snapshot."""
    execution = prior.execution if prior else None
    if (
        execution is None
        or assessment.sql_hash is None
        or execution.sql_hash != assessment.sql_hash
        or execution.snapshot_id != evidence.snapshot_id
    ):
        return None
    return execution


def stored_judge(
    store: HeadwaterStore, question_id: str, current_fingerprint: str | None
) -> JudgeEvidence:
    """The last judge verdict, if it was given for the current inputs.

    Otherwise ``pending`` (never run) or ``stale`` (an input changed since).
    """
    contract = next(
        (
            c
            for c in store.list_readiness_contracts(question_id)
            if c.get("contract_type") == "judge_verdict"
        ),
        None,
    )
    stored = (contract or {}).get("evidence") or {}
    verdict = stored.get("verdict") or "pending"
    if verdict in ("pending", "unavailable", "stale"):
        return JudgeEvidence(available=False, approves=False, verdict="pending")
    if stored.get("judged_fingerprint") != current_fingerprint:
        return JudgeEvidence(available=False, approves=False, verdict="stale")
    return JudgeEvidence(
        available=True,
        approves=verdict == "certified",
        verdict=verdict,
        confidence=float(stored.get("confidence") or 0.0),
        reasons=tuple(stored.get("reasons") or ()),
        judged_inputs_hash=current_fingerprint,
    )


def settle(
    store: HeadwaterStore,
    question: dict[str, Any],
    assessment: Assessment,
    evidence: EvidenceInputs,
    *,
    execution: ExecutionEvidence | None,
    judge: JudgeEvidence | None,
    policy: TrustPolicy = DEFAULT_POLICY,
    actor: str = "engine",
) -> Settled:
    """Decide the state, record it, and revoke the badge publicly if it was lost."""
    from headwater.services.h2_certify import close_revocation, open_revocation

    prior = latest_decision(store, assessment.question_id)
    decision = decide(
        question_id=assessment.question_id,
        answerable=assessment.answerable,
        contracts=assessment.contracts,
        execution=execution,
        judge=judge,
        policy=policy,
        snapshot_id=evidence.snapshot_id,
        inputs_hash=assessment.inputs_hash,
        prior=prior,
    )
    record_decision(store, decision, project_id=evidence.project_id, actor=actor)
    settled = Settled(decision, prior)
    if settled.lost_badge:
        open_revocation(store, question, settled, evidence)
    elif settled.gained_badge:
        close_revocation(store, evidence.project_id, assessment.question_id)
    return settled


def settle_from_store(
    store: HeadwaterStore,
    project_id: str,
    *,
    policy: TrustPolicy = DEFAULT_POLICY,
    actor: str = "engine",
) -> tuple[EvidenceInputs, list[tuple[dict[str, Any], Assessment, Settled]]]:
    """Re-decide every question from stored evidence. Runs no query and no model."""
    from headwater.services.h2_pipeline import project_input_fingerprint
    from headwater.services.h2_resolve import build_resolve_cards

    # Look for gaps first, so "no gaps" never means "nobody looked".
    build_resolve_cards(store, project_id)
    evidence = gather_evidence(store, project_id)
    fingerprint = project_input_fingerprint(store, project_id)
    out = []
    for question in store.list_questions(project_id):
        if question.get("status") == "dropped":
            continue
        assessment = assess(question, question_sql(store, question), evidence, policy)
        prior = latest_decision(store, question["id"])
        settled = settle(
            store,
            question,
            assessment,
            evidence,
            execution=stored_execution(prior, assessment, evidence),
            judge=stored_judge(store, question["id"], fingerprint),
            policy=policy,
            actor=actor,
        )
        out.append((question, assessment, settled))
    return evidence, out


def trust_envelope(
    decision: TrustDecision | None, limits: list[str] | None = None
) -> dict[str, Any]:
    """What every API response says about a trust state."""
    if decision is None:
        return {
            "state": "unknown",
            "reasons": ["No trust decision has been recorded yet."],
            "policy_version": DEFAULT_POLICY.version,
            "snapshot_id": None,
            "decided_at": None,
            "definition": None,
            "limits": list(limits or []),
        }
    return {
        "state": decision.state,
        "reasons": list(decision.reasons),
        "policy_version": decision.policy_version,
        "snapshot_id": decision.snapshot_id,
        "decided_at": decision.decided_at,
        "definition": BADGE_DEFINITION.format(
            snapshot_id=decision.snapshot_id,
            decided_at=decision.decided_at,
            policy_version=decision.policy_version,
        ),
        "limits": list(limits or []),
    }
