"""Response models. Nothing here can hold a row of data."""

from __future__ import annotations

from typing import Any, Literal

from pydantic import BaseModel, Field


class Trust(BaseModel):
    state: Literal["certified", "draft", "demoted", "cannot_answer", "unknown"]
    reasons: list[str] = Field(description="Why it is not certified. Empty if it is.")
    policy_version: str
    snapshot_id: str | None
    decided_at: str | None
    definition: str | None = Field(description="What 'certified' means, and does not mean.")
    limits: list[str] = Field(description="What the checks did not cover.")


class Check(BaseModel):
    name: str
    status: Literal["pass", "fail", "unknown"]
    note: str


class PastDecision(BaseModel):
    state: str
    decided_at: str
    snapshot_id: str | None
    policy_version: str
    reasons: list[str]


class QuestionStatus(BaseModel):
    question_id: str
    title: str
    sql: str | None
    trust: Trust
    checks: list[Check]
    history: list[PastDecision] = Field(description="The last 5 decisions, newest first.")


class CertificationStatus(BaseModel):
    project_id: str
    up_to_date: bool = Field(
        description="False: data or definitions changed after these states were decided."
    )
    warning: str | None
    questions: list[QuestionStatus]


class Finding(BaseModel):
    severity: Literal["blocker", "unknown", "pending"]
    check: str
    target: list[str] = Field(description="Columns or joins it is about.")
    reason: str
    fix: str


class SqlLineage(BaseModel):
    columns: list[str]
    joins: list[str]
    unresolved: list[str]
    parse_error: str | None


class QueryVerification(BaseModel):
    trust: Trust
    checks: list[Check]
    findings: list[Finding]
    lineage: SqlLineage
    executed: bool
    row_count: int | None = Field(description="Number of result rows. The rows are never sent.")
    row_count_capped: bool = Field(
        default=False, description="True: counting stopped, and there are more rows."
    )
    recorded: bool
    question_id: str | None = Field(description="Set if this query is tracked in the project.")


class Column(BaseModel):
    name: str
    dtype: str
    semantic_type: str | None
    description: str | None
    locked: bool = Field(description="True: a person confirmed the meaning.")
    codes: dict[str, str] | None = Field(description="Code to meaning, where defined.")
    profile: dict[str, Any]


class Table(BaseModel):
    name: str
    row_count: int
    description: str | None
    columns: list[Column]


class Relationship(BaseModel):
    join: str
    type: str
    confidence: float
    referential_integrity: float


class Gap(BaseModel):
    kind: str
    priority: str
    column: str | None
    title: str
    status: str


class ProjectContext(BaseModel):
    project_id: str
    goal: str
    source: str
    snapshot_id: str | None
    tables: list[Table]
    relationships: list[Relationship]
    open_gaps: list[Gap]
    badge_definition: str
    policy_version: str
    limits: list[str]
