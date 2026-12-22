"""Readiness, certify, answers, and the API agree, because one rule decides."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient

from headwater.api.app import create_app
from headwater.core.config import get_settings
from headwater.core.store import HeadwaterStore
from headwater.services.h2_certify import evaluate_and_certify
from headwater.services.h2_pipeline import finalize_project_answers, get_project_state
from headwater.services.h2_project import frame_project, propose_relevance
from headwater.services.h2_readiness import evaluate_project_readiness
from headwater.services.h2_source import discover_and_persist
from headwater.trust import history, latest_decision

SAMPLE = str(Path(__file__).resolve().parents[2] / "data" / "sample")
P = "trustint"
Q = f"{P}:which-segment"  # inspections.inspection_type x inspections.score


class _Judge:
    def __init__(self, verdict: str = "certified") -> None:
        self.verdict = verdict

    async def analyze(self, prompt: str, system: str = "") -> dict[str, Any]:
        return {"verdict": self.verdict, "confidence": 0.9, "reasons": ["stub"]}


@pytest.fixture
def store(monkeypatch, tmp_path):
    monkeypatch.setenv("HEADWATER_DATA_DIR", str(tmp_path))
    monkeypatch.setenv("HEADWATER_LLM_PROVIDER", "none")
    monkeypatch.setenv("HEADWATER_REASONING_ENGINE", "false")
    get_settings.cache_clear()
    s = HeadwaterStore(tmp_path / "h2_metadata.db")
    s.init()
    discover_and_persist(SAMPLE, store=s, name="sample")
    frame_project(
        store=s,
        project_id=P,
        source_name="sample",
        display_name=P,
        goal_statement="Analyse inspection scores over time",
    )
    propose_relevance(store=s, project_id=P)
    yield s
    s.close()
    get_settings.cache_clear()


def _answers(store, **kw) -> dict[str, Any]:
    return {a.question_id: a for a in finalize_project_answers(store, P, **kw).answers}


def _drift(store, column: str = "score", null_rate: float = 0.75) -> None:
    row = store.con.execute(
        "SELECT profile_json FROM profiles WHERE table_name='inspections' AND column_name=?",
        (column,),
    ).fetchone()
    profile = {**json.loads(row[0]), "null_rate": null_rate}
    store.con.execute(
        "UPDATE profiles SET profile_json=? WHERE table_name='inspections' AND column_name=?",
        (json.dumps(profile), column),
    )
    store.con.commit()


def _promote(title: str, sql: str) -> str:
    resp = TestClient(create_app()).post(
        f"/api/h2/projects/{P}/questions", json={"title": title, "sql": sql}
    )
    assert resp.status_code == 201, resp.text
    return resp.json()["question_id"]


def test_readiness_alone_does_not_certify(store):
    report = evaluate_project_readiness(store, P)
    assert report.certified_count == 0
    q = next(q for q in report.questions if q.question_id == Q)
    assert q.state == "draft"
    assert q.decision and any("not been executed" in r for r in q.decision.reasons)


def test_every_reader_reports_the_same_state(store):
    answers = _answers(store, provider=_Judge())
    assert answers[Q].trust.state == "certified"
    for _ in range(2):  # looking must not change anything
        readiness = {q.question_id: q.state for q in evaluate_project_readiness(store, P).questions}
        assert readiness == {k: a.trust.state for k, a in answers.items()}
        report = evaluate_and_certify(store, P)
        assert not report.demotions and not report.newly_certified
        state = get_project_state(store, P)
        assert not state["stale"]
        assert {k: v["state"] for k, v in state["trust"].items()} == readiness
    assert len(history(store, Q)) == 1


def test_drift_demotes_and_stays_demoted_until_recertified(store):
    _answers(store, provider=_Judge())
    _drift(store)
    report = evaluate_and_certify(store, P)
    lost = {d.question_id: d for d in report.demotions}
    assert "structural_integrity" in lost[Q].breaking_contracts
    card = next(r for r in store.list_resolve_items(P) if r["id"] == f"{P}:revocation:{Q}")
    assert (card["status"], card["priority"]) == ("open", "high")

    # The next look must not hide the loss, nor open the revocation twice.
    assert evaluate_project_readiness(store, P).demoted_count == len(lost)
    assert not evaluate_and_certify(store, P).demotions
    assert len(store.list_decisions("question", Q)) == 1

    _drift(store, null_rate=0.0)
    assert _answers(store, provider=_Judge())[Q].trust.state == "certified"
    card = next(r for r in store.list_resolve_items(P) if r["id"] == card["id"])
    assert card["status"] == "resolved"
    assert [d.state for d in history(store, Q)][:2] == ["certified", "demoted"]


def test_recompute_reports_the_loss_too(store):
    """The badge is revoked by whichever pass sees the problem first."""
    _answers(store, provider=_Judge())
    _drift(store)
    assert _answers(store, run_judge=False)[Q].trust.state == "demoted"
    assert any(r["id"] == f"{P}:revocation:{Q}" for r in store.list_resolve_items(P))
    assert not get_project_state(store, P)["stale"], "the card must not count as an input"


def test_an_edited_input_drops_the_badge_without_an_alarm(store):
    _answers(store, provider=_Judge())
    store.upsert_semantic_claim(
        f"{P}:note",
        project_id=P,
        source_name="sample",
        scope_type="column",
        table_name="zones",
        column_name="name",
        claim_type="definition",
        claim={"value": "Zone name"},
        status="locked",
        locked=True,
    )
    answer = _answers(store, run_judge=False)[Q]
    assert (answer.state, answer.judge_verdict) == ("pending", "stale")
    assert answer.trust.state == "demoted"
    assert not any(r["issue_kind"] == "certification_revoked" for r in store.list_resolve_items(P))


def test_the_judge_can_only_veto(store):
    _drift(store)
    assert _answers(store, provider=_Judge())[Q].trust.state == "draft"
    _drift(store, null_rate=0.0)
    store.con.execute("DELETE FROM readiness_contracts WHERE contract_type='judge_verdict'")
    assert _answers(store, provider=_Judge("reject"))[Q].trust.state == "draft"


def test_gaps_are_found_without_a_visit_to_resolve(store):
    """No scan is not the same as no gaps, and deferring a gap does not fill it."""
    qid = _promote("mine", "SELECT patient_sex, COUNT(*) FROM incidents GROUP BY 1")
    contracts = _answers(store, provider=_Judge())[qid].trust.contracts
    failed = {c.contract_type for c in contracts if not c.passed}
    assert "no_misleading" in failed
    cards = [r for r in store.list_resolve_items(P) if r["issue_kind"] == "enum_mapping_needed"]
    for card in cards:
        store.con.execute("UPDATE resolve_items SET status='deferred' WHERE id=?", (card["id"],))
    store.con.commit()
    assert _answers(store, provider=_Judge())[qid].trust.state == "draft"


def test_changed_sql_drops_the_execution_evidence(store):
    _answers(store, provider=_Judge())
    store.con.execute(
        "UPDATE answer_artifacts SET sql_text='SELECT score FROM inspections' WHERE question_id=?",
        (Q,),
    )
    store.con.commit()
    evaluate_project_readiness(store, P)
    decision = latest_decision(store, Q)
    assert decision and decision.state == "demoted" and decision.execution is None


@pytest.mark.parametrize(
    ("sql", "contract"),
    [
        # D2: this was certified before the trust core. The column is 86% null.
        (
            "SELECT linked_program_id, COUNT(*) FROM incidents GROUP BY 1",
            "structural_integrity",
        ),
        (
            "SELECT AVG(i.score) FROM inspections i JOIN zones z ON i.inspection_id = z.name "
            "OR i.score > 0",
            "lineage_known",
        ),
        (
            "SELECT AVG(i.score) FROM inspections i LEFT JOIN zones z "
            "ON i.inspection_type = z.zone_id",
            "join_validated",
        ),
        ("SELECT COUNT(*) AS n FROM inspections", "lineage_known"),
    ],
)
def test_user_sql_gets_the_same_checks(store, sql, contract):
    qid = _promote("mine", sql)
    answer = _answers(store, provider=_Judge())[qid]
    assert answer.row_count > 0, answer.execution_error
    assert answer.trust.state == "draft"
    assert contract in {c.contract_type for c in answer.trust.contracts if not c.passed}


def test_user_sql_with_a_valid_join_can_certify(store):
    qid = _promote(
        "mine",
        "SELECT s.city, AVG(i.score) AS s FROM inspections i "
        "JOIN sites s ON i.site_id = s.site_id GROUP BY 1",
    )
    answer = _answers(store, provider=_Judge())[qid]
    assert answer.trust.state == "certified", answer.trust.reasons


def test_api_shows_the_trust_envelope(store):
    client = TestClient(create_app())
    fields = {
        "state", "reasons", "policy_version", "snapshot_id", "decided_at", "definition", "limits",
    }
    answer = client.post(f"/api/h2/projects/{P}/answer").json()["answers"][0]
    question = client.post(f"/api/h2/projects/{P}/readiness").json()["questions"][0]
    state = client.get(f"/api/h2/projects/{P}/state").json()["trust"]
    for envelope in (answer["trust"], question["trust"], *state.values()):
        assert set(envelope) == fields
        assert envelope["policy_version"] and envelope["limits"] == []

    # A second linked source is not checked, and the response says so.
    store.upsert_source("other", "csv", "/x", None)
    store.upsert_project_source(P, "other")
    state = client.get(f"/api/h2/projects/{P}/state").json()["trust"]
    assert all("other" in e["limits"][0] for e in state.values())
