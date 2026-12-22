"""Append-only history of trust decisions, plus the rows the current UI reads."""

from __future__ import annotations

import json
from dataclasses import asdict
from typing import Any

from headwater.core.store import HeadwaterStore
from headwater.trust.contracts import ContractResult, readiness_pct
from headwater.trust.decision import ExecutionEvidence, JudgeEvidence, TrustDecision


def record_decision(
    store: HeadwaterStore, decision: TrustDecision, *, project_id: str, actor: str = "engine"
) -> bool:
    """Add a decision to the history. Return True if it is a new row.

    A row is added only if the state or the inputs changed. The ``readiness_*`` rows
    are always rewritten to match the decision.
    """
    latest = latest_decision(store, decision.question_id)
    changed = (
        latest is None
        or latest.state != decision.state
        or latest.inputs_hash != decision.inputs_hash
        # Newer evidence must be kept, or the history hides what a pass relied on.
        or latest.execution != decision.execution
        or _verdict(latest) != _verdict(decision)
    )
    if changed:
        store.insert_trust_decision(
            project_id=project_id,
            question_id=decision.question_id,
            state=decision.state,
            policy_version=decision.policy_version,
            snapshot_id=decision.snapshot_id,
            inputs_hash=decision.inputs_hash,
            contracts=[
                {**asdict(c), "evidence": dict(c.evidence)} for c in decision.contracts
            ],
            execution=asdict(decision.execution) if decision.execution else None,
            judge=asdict(decision.judge) if decision.judge else None,
            reasons=list(decision.reasons),
            actor=actor,
            decided_at=decision.decided_at,
        )
    _write_readiness_rows(store, decision)
    return changed


def _verdict(decision: TrustDecision) -> str | None:
    return decision.judge.verdict if decision.judge else None


def latest_decision(store: HeadwaterStore, question_id: str) -> TrustDecision | None:
    rows = history(store, question_id, limit=1)
    return rows[0] if rows else None


def history(store: HeadwaterStore, question_id: str, limit: int = 50) -> list[TrustDecision]:
    """Decisions for a question, newest first."""
    return [_from_row(r) for r in store.list_trust_decisions(question_id, limit=limit)]


def _from_row(row: dict[str, Any]) -> TrustDecision:
    execution = json.loads(row["execution_json"]) if row["execution_json"] else None
    judge = json.loads(row["judge_json"]) if row["judge_json"] else None
    if judge:
        judge["reasons"] = tuple(judge["reasons"])
    return TrustDecision(
        question_id=row["question_id"],
        state=row["state"],
        contracts=tuple(ContractResult(**c) for c in json.loads(row["contracts_json"])),
        execution=ExecutionEvidence(**execution) if execution else None,
        judge=JudgeEvidence(**judge) if judge else None,
        reasons=tuple(json.loads(row["reasons_json"])),
        policy_version=row["policy_version"],
        snapshot_id=row["snapshot_id"],
        inputs_hash=row["inputs_hash"],
        decided_at=row["decided_at"],
    )


def _write_readiness_rows(store: HeadwaterStore, decision: TrustDecision) -> None:
    pct = readiness_pct(decision.contracts)
    store.upsert_readiness_verdict(
        f"{decision.question_id}:verdict:latest",
        question_id=decision.question_id,
        state=decision.state,
        readiness_pct=pct,
        trust_bucket=_trust_bucket(decision.state, pct),
        summary=summarize(decision),
        source_snapshot_id=decision.snapshot_id,
    )
    for c in decision.contracts:
        store.upsert_readiness_contract(
            f"{decision.question_id}:contract:{c.contract_type}",
            question_id=decision.question_id,
            contract_type=c.contract_type,
            passed=c.passed,
            note=c.note,
            # The status rides in the evidence so "unknown" survives storage.
            evidence={**c.evidence, "status": c.status},
            snapshot_id=decision.snapshot_id,
        )


def summarize(decision: TrustDecision) -> str:
    """One line that says what the state is and why."""
    if decision.state == "certified":
        return "Certified — every listed check passed."
    label = {"draft": "Draft", "demoted": "Demoted", "cannot_answer": "Cannot answer"}
    return f"{label[decision.state]} — {' '.join(_sentence(r) for r in decision.reasons[:2])}"


def _sentence(text: str) -> str:
    return text if text.endswith((".", "!", "?")) else f"{text}."


def _trust_bucket(state: str, pct: int) -> str:
    if state == "certified":
        return "trustworthy"
    if state in ("cannot_answer", "demoted"):
        return "gaps"
    return "risky" if pct >= 60 else "not_started"
