"""Characterization of the trust state of each question BEFORE the trust core (P1).

This file does not say the recorded states are right. It records what the system does
now, so that P1 of ``design/HEADWATER_IMPLEMENTATION_PLAN.md`` can show exactly which
states it changes. Each case records, per question:

- ``readiness``: the state from ``evaluate_project_readiness`` (rule 1),
- ``not_passed``: the contracts that did not pass,
- ``answer_fast``: the answer state without the judge (rule 2, fast path),
- ``answer_judged``: the answer state with a judge that always approves (rule 2).

Two user queries are promoted through the API. They pin the known fail-open defect D2:
user SQL gets the badge with no column checks.

To accept a deliberate change, regenerate the files and explain the diff in the PR:

    HEADWATER_UPDATE_CHARACTERIZATION=1 uv run pytest tests/test_trust_characterization.py
"""

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient

from headwater.api.app import create_app
from headwater.core.config import get_settings
from headwater.core.store import HeadwaterStore
from headwater.services.h2_eda import run_eda
from headwater.services.h2_pipeline import finalize_project_answers
from headwater.services.h2_project import frame_project, propose_relevance
from headwater.services.h2_readiness import evaluate_project_readiness
from headwater.services.h2_resolve import build_resolve_cards
from headwater.services.h2_source import discover_and_persist

DATA = Path(__file__).resolve().parents[2] / "data"
GOLDEN = Path(__file__).parent / "golden" / "trust_characterization"
UPDATE = os.environ.get("HEADWATER_UPDATE_CHARACTERIZATION") == "1"


class _ApprovingJudge:
    """Approves every answer, so the recorded state shows the other checks only."""

    async def analyze(self, prompt: str, system: str = "") -> dict[str, Any]:
        return {"verdict": "certified", "confidence": 0.92, "reasons": ["stub"]}


# dataset -> (goal, {title: SQL promoted by the user})
CASES: dict[str, tuple[str, dict[str, str]]] = {
    "sample": (
        "Analyse inspection scores over time",
        {
            "User SQL: clean aggregate": (
                "SELECT inspection_type, AVG(score) AS avg_score "
                "FROM sample.inspections GROUP BY 1"
            ),
            # incidents.linked_program_id is 86% null, over the 50% limit.
            "User SQL: mostly-null column": (
                "SELECT linked_program_id, COUNT(*) AS incidents "
                "FROM sample.incidents GROUP BY 1"
            ),
        },
    ),
    "radiology": (
        "Understand where delays occur across exam types",
        {
            "User SQL: count per group": (
                "SELECT modality, COUNT(*) AS exams FROM radiology.exams GROUP BY 1"
            ),
        },
    ),
}


@pytest.fixture
def isolated_settings(monkeypatch, tmp_path):
    """No user settings, no model, legacy question path: the run is deterministic."""
    monkeypatch.setenv("HEADWATER_DATA_DIR", str(tmp_path))
    monkeypatch.setenv("HEADWATER_LLM_PROVIDER", "none")
    monkeypatch.setenv("HEADWATER_REASONING_ENGINE", "false")
    get_settings.cache_clear()
    yield tmp_path
    get_settings.cache_clear()


def _characterize(dataset: str, data_dir: Path) -> dict[str, Any]:
    goal, user_sql = CASES[dataset]
    store = HeadwaterStore(data_dir / "h2_metadata.db")
    store.init()
    try:
        discover_and_persist(str(DATA / dataset), store=store, name=dataset)
        frame_project(
            store=store,
            project_id=dataset,
            source_name=dataset,
            display_name=dataset,
            goal_statement=goal,
        )
        propose_relevance(store=store, project_id=dataset)
        client = TestClient(create_app())
        for title, sql in user_sql.items():
            resp = client.post(
                f"/api/h2/projects/{dataset}/questions", json={"title": title, "sql": sql}
            )
            assert resp.status_code == 201, resp.text

        build_resolve_cards(store, dataset)
        run_eda(store, dataset)
        readiness = evaluate_project_readiness(store, dataset)
        fast = finalize_project_answers(store, dataset, run_judge=False)
        judged = finalize_project_answers(
            store, dataset, provider=_ApprovingJudge(), run_judge=True
        )
    finally:
        store.close()

    fast_state = {a.question_id: a.state for a in fast.answers}
    judged_state = {a.question_id: a.state for a in judged.answers}
    return {
        q.question_id: {
            "title": q.title,
            "needed_columns": sorted(q.needed_columns),
            "readiness": q.state,
            "not_passed": sorted(c.contract_type for c in q.contracts if not c.passed),
            "answer_fast": fast_state.get(q.question_id),
            "answer_judged": judged_state.get(q.question_id),
        }
        for q in sorted(readiness.questions, key=lambda q: q.question_id)
    }


@pytest.mark.parametrize("dataset", sorted(CASES))
def test_trust_states_are_unchanged(dataset: str, isolated_settings: Path) -> None:
    actual = _characterize(dataset, isolated_settings)
    assert actual, "the project has no questions, so nothing is characterized"

    path = GOLDEN / f"{dataset}.json"
    if UPDATE:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(actual, indent=2, ensure_ascii=False) + "\n")
    assert actual == json.loads(path.read_text())
