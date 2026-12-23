"""The history is append-only, and grows only when something changed."""

from __future__ import annotations

from dataclasses import replace

import pytest

from headwater.core.store import HeadwaterStore
from headwater.trust import (
    ContractResult,
    ExecutionEvidence,
    JudgeEvidence,
    TrustDecision,
    history,
    latest_decision,
    record_decision,
)

DECISION = TrustDecision(
    question_id="q",
    state="certified",
    contracts=(ContractResult("snapshot_fresh", "pass", "ok", {"snapshot_id": "s"}),),
    execution=ExecutionEvidence(ran=True, row_count=2, sql_hash="x", snapshot_id="s"),
    judge=JudgeEvidence(True, True, "certified", 0.9, ("fine",), "fp"),
    reasons=(),
    policy_version="v1",
    snapshot_id="s",
    inputs_hash="h1",
    decided_at="2026-01-01T00:00:00+00:00",
)


@pytest.fixture
def store(tmp_path):
    s = HeadwaterStore(tmp_path / "db")
    s.init()
    s.upsert_project("p", slug="p", display_name="p")
    s.upsert_question("q", project_id="p", title="q", question={})
    yield s
    s.close()


def test_round_trip(store):
    assert latest_decision(store, "q") is None
    assert record_decision(store, DECISION, project_id="p", actor="cli")
    assert latest_decision(store, "q") == DECISION


def test_a_row_is_added_only_on_change(store):
    record_decision(store, DECISION, project_id="p")
    later = replace(DECISION, decided_at="2026-02-02T00:00:00+00:00")
    assert not record_decision(store, later, project_id="p")
    assert len(history(store, "q")) == 1

    assert record_decision(store, replace(later, inputs_hash="h2"), project_id="p")
    assert record_decision(
        store, replace(later, inputs_hash="h2", state="demoted", reasons=("r",)), project_id="p"
    )
    assert [d.state for d in history(store, "q")] == ["demoted", "certified", "certified"]


def test_the_rows_the_ui_reads_match_the_decision(store):
    failed = ContractResult("no_misleading", "unknown", "Not checked")
    decision = replace(DECISION, state="demoted", contracts=(failed,), reasons=("Not checked",))
    record_decision(store, decision, project_id="p")
    verdict = store.get_readiness_verdict("q:verdict:latest")
    assert verdict is not None
    assert (verdict["state"], verdict["readiness_pct"]) == ("demoted", 0)
    assert verdict["summary"] == "Demoted — Not checked."
    row = store.list_readiness_contracts("q")[0]
    assert (row["passed"], row["evidence"]["status"]) == (0, "unknown")
