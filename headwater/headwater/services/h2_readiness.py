"""Per-question readiness: the trust core's decision, from stored evidence.

This module runs no query and no model. A question whose SQL has not run on the
current snapshot, or that the judge has not reviewed, is ``draft`` with that reason.
The checks and the rule are in ``headwater/trust``.
"""

from __future__ import annotations

from dataclasses import dataclass, field

from headwater.core.store import HeadwaterStore
from headwater.services.h2_trust import settle_from_store
from headwater.trust import (
    ContractResult,
    TrustDecision,
    TrustState,
    readiness_pct,
    summarize,
)


@dataclass(slots=True)
class QuestionReadiness:
    question_id: str
    state: TrustState
    readiness_pct: int
    contracts: list[ContractResult] = field(default_factory=list)
    summary: str = ""
    title: str = ""
    needed_columns: list[str] = field(default_factory=list)
    source_snapshot_id: str | None = None
    decision: TrustDecision | None = None


@dataclass(slots=True)
class ProjectReadinessReport:
    project_id: str
    source_name: str
    source_snapshot_id: str | None
    questions: list[QuestionReadiness] = field(default_factory=list)
    limits: list[str] = field(default_factory=list)

    @property
    def certified_count(self) -> int:
        return sum(1 for q in self.questions if q.state == "certified")

    @property
    def draft_count(self) -> int:
        return sum(1 for q in self.questions if q.state == "draft")

    @property
    def demoted_count(self) -> int:
        return sum(1 for q in self.questions if q.state == "demoted")

    @property
    def cannot_answer_count(self) -> int:
        return sum(1 for q in self.questions if q.state == "cannot_answer")


def evaluate_project_readiness(
    store: HeadwaterStore, project_id: str, *, actor: str = "engine"
) -> ProjectReadinessReport:
    """Re-decide every question in a project from stored evidence."""
    evidence, results = settle_from_store(store, project_id, actor=actor)
    return ProjectReadinessReport(
        project_id=project_id,
        source_name=evidence.source_name,
        source_snapshot_id=evidence.snapshot_id,
        limits=evidence.limits,
        questions=[
            QuestionReadiness(
                question_id=question["id"],
                state=settled.decision.state,
                readiness_pct=readiness_pct(assessment.contracts),
                contracts=assessment.contracts,
                summary=(
                    (question.get("question") or {}).get("reason") or ""
                ).strip()
                if settled.decision.state == "cannot_answer"
                else summarize(settled.decision),
                title=question.get("title", ""),
                needed_columns=sorted(assessment.lineage.columns)
                or list((question.get("question") or {}).get("needed_columns") or []),
                source_snapshot_id=evidence.snapshot_id,
                decision=settled.decision,
            )
            for question, assessment, settled in results
        ],
    )
