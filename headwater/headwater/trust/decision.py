"""The one rule that sets a trust state."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Literal

from headwater.trust.contracts import ContractResult
from headwater.trust.policy import TrustPolicy

TrustState = Literal["certified", "draft", "cannot_answer", "demoted"]


@dataclass(frozen=True, slots=True)
class ExecutionEvidence:
    ran: bool
    row_count: int
    error: str | None = None
    # What ran, and on which data, so a later pass knows if this still applies.
    sql_hash: str | None = None
    snapshot_id: str | None = None

    @property
    def ok(self) -> bool:
        return self.ran and self.error is None and self.row_count > 0


@dataclass(frozen=True, slots=True)
class JudgeEvidence:
    available: bool
    approves: bool
    verdict: str
    confidence: float = 0.0
    reasons: tuple[str, ...] = ()
    judged_inputs_hash: str | None = None


@dataclass(frozen=True, slots=True)
class TrustDecision:
    question_id: str
    state: TrustState
    contracts: tuple[ContractResult, ...]
    execution: ExecutionEvidence | None
    judge: JudgeEvidence | None
    reasons: tuple[str, ...]  # why not certified; empty if certified
    policy_version: str
    snapshot_id: str | None
    inputs_hash: str
    decided_at: str  # ISO 8601 UTC

    @property
    def contracts_pass(self) -> bool:
        return bool(self.contracts) and all(c.status == "pass" for c in self.contracts)

    @property
    def only_needs_judge(self) -> bool:
        """Everything else holds, and the judge has not given a verdict."""
        return (
            self.state in ("draft", "demoted")
            and self.contracts_pass
            and self.execution is not None
            and self.execution.ok
            and not (self.judge and self.judge.available)
        )


def decide(
    *,
    question_id: str,
    answerable: bool,
    contracts: Sequence[ContractResult],
    execution: ExecutionEvidence | None,
    judge: JudgeEvidence | None,
    policy: TrustPolicy,
    snapshot_id: str | None,
    inputs_hash: str,
    prior: TrustDecision | None,
) -> TrustDecision:
    """Set the trust state of one question from its evidence.

    A question that loses its badge is ``demoted``, and it stays ``demoted`` until it
    certifies again. Otherwise the next pass would hide the loss.
    """
    reasons: list[str] = []
    if not answerable:
        state: TrustState = "cannot_answer"
        reasons.append("The current data cannot answer this question.")
    else:
        reasons += [c.note for c in contracts if c.status == "fail"]
        reasons += [c.note for c in contracts if c.status == "unknown"]
        if not contracts:
            reasons.append("No checks have run.")
        reasons += _execution_reasons(execution)
        if policy.require_judge:
            reasons += _judge_reasons(judge)
        if not reasons:
            state = "certified"
        elif prior is not None and prior.state in ("certified", "demoted"):
            state = "demoted"
        else:
            state = "draft"
    return TrustDecision(
        question_id=question_id,
        state=state,
        contracts=tuple(contracts),
        execution=execution,
        judge=judge,
        reasons=tuple(reasons),
        policy_version=policy.version,
        snapshot_id=snapshot_id,
        inputs_hash=inputs_hash,
        decided_at=datetime.now(UTC).isoformat(timespec="seconds"),
    )


def _execution_reasons(execution: ExecutionEvidence | None) -> list[str]:
    if execution is None or not (execution.ran or execution.error):
        return ["The query has not been executed on the current data."]
    if execution.error:
        return [f"Query failed to execute: {execution.error}"]
    if execution.row_count <= 0:
        return [
            "Query executed but returned no rows — the source table may be empty, "
            "or the filter excludes everything."
        ]
    return []


def _judge_reasons(judge: JudgeEvidence | None) -> list[str]:
    if judge is None or (not judge.available and judge.verdict == "pending"):
        return ["The judge has not reviewed this answer yet."]
    if not judge.available:
        if judge.verdict == "stale":
            return ["The inputs changed after the judge's review. Run certification again."]
        return ["LLM judge unavailable — connect a model to certify."]
    if not judge.approves:
        return [f"Judge withheld certification ({judge.verdict}).", *judge.reasons[:2]]
    return []
