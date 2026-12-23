"""Runs one case end to end through the real services. No HTTP, no edited profiles."""

from __future__ import annotations

import os
import tempfile
import time
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from math import isclose
from pathlib import Path
from typing import Any

from bench.cases import Case
from bench.datasets import DEFAULT_SEEDS, GENERATORS, Dataset
from headwater.analyzer.llm import LLMProvider, get_provider
from headwater.core.config import get_settings
from headwater.core.store import HeadwaterStore
from headwater.services.h2_certify import evaluate_and_certify
from headwater.services.h2_pipeline import finalize_project_answers, recompute_project
from headwater.services.h2_project import frame_project, promote_query, propose_relevance
from headwater.services.h2_source import discover_and_persist
from headwater.services.h2_trust import settle_from_store
from headwater.trust import TrustDecision, history, latest_decision

PROJECT = "bench"
TOLERANCE = 1e-6


class ApprovingJudge(LLMProvider):
    """Always approves, so only the deterministic checks can withhold a badge."""

    async def analyze(self, prompt: str, system: str = "") -> dict[str, Any]:
        return {"verdict": "certified", "confidence": 1.0, "reasons": ["stub"]}


class ConfiguredJudge(ApprovingJudge):
    """The user's LLM, asked only about the case's own question to save time."""

    def __init__(self) -> None:
        self.provider = get_provider(get_settings(), store=None)
        self.title = ""

    async def analyze(self, prompt: str, system: str = "") -> dict[str, Any]:
        if self.title not in prompt:
            return await super().analyze(prompt, system)
        return await self.provider.analyze(prompt, system=system)


@dataclass
class CaseResult:
    id: str
    title: str
    dataset: str
    kind: str
    expected: str
    state: str = "error"
    expected_contract: str | None = None
    not_passed: list[str] = field(default_factory=list)
    reasons: list[str] = field(default_factory=list)
    twin_state: str | None = None  # defect cases: the same question without the defect
    truth_ok: bool | None = None  # None: nothing certified to compare, or no true value
    before_review: str | None = None  # after a data change, before the judge ran again
    new_decisions: int | None = None  # ledger rows added after the first certification
    judge_vetoes: int = 0
    seconds: float = 0.0
    error: str | None = None

    @property
    def state_ok(self) -> bool:
        if self.expected == "not certified":
            return self.state in ("draft", "demoted")
        return self.state == self.expected

    @property
    def problems(self) -> list[str]:
        """Everything wrong with this case. Empty means it passed."""
        if self.error:
            return [self.error]
        out = []
        if not self.state_ok:
            out.append(f"state is {self.state}, expected {self.expected}")
        elif self.expected_contract and self.expected_contract not in self.not_passed:
            out.append(f"right state, but {self.expected_contract} did not catch it")
        if self.twin_state not in (None, "certified"):
            out.append(f"the clean twin is {self.twin_state}, so the case proves nothing")
        if self.truth_ok is False:
            out.append("a certified result differs from the true value")
        if self.id == "C04" and self.new_decisions:
            out.append(f"{self.new_decisions} new decision(s) although nothing changed")
        return out


def run_case(case: Case, *, seed: int | None = None, with_judge: bool = False) -> CaseResult:
    started = time.perf_counter()
    result = CaseResult(
        case.id,
        case.title,
        case.dataset,
        case.kind,
        case.expected,
        expected_contract=case.contract,
    )
    judge = ConfiguredJudge() if with_judge else ApprovingJudge()
    data = GENERATORS[case.dataset](DEFAULT_SEEDS[case.dataset] if seed is None else seed)
    try:
        if case.after_certify:
            _run_drift(case, data, judge, result)
        else:
            _run_static(case, data, judge, result)
    except Exception as exc:  # one broken case must not hide the others
        result.error = f"{type(exc).__name__}: {exc}"
    result.seconds = round(time.perf_counter() - started, 1)
    return result


def _run_static(case: Case, data: Dataset, judge: Any, result: CaseResult) -> None:
    if case.kind != "clean":
        with _project(
            case, data, case.twin_sql or case.sql, case.twin_ask or case.ask
        ) as (store, qid, _):
            rows = _certify(store, judge, qid)
            twin = _decision(store, qid)
            result.twin_state = twin.state
            result.judge_vetoes += _vetoed(twin)
            _check_truth(case, data, twin, rows, result)
        if case.mutate:
            data = case.mutate(data)
    with _project(case, data, case.sql, case.ask) as (store, qid, _):
        if case.kind != "clean":
            _add_claims(store, data.name, case.claims)
        rows = _certify(store, judge, qid)
        if case.snapshot_age_days:
            store.con.execute(
                "UPDATE source_snapshots SET captured_at = datetime('now', ?)",
                (f"-{case.snapshot_age_days} days",),
            )
            store.con.commit()
            settle_from_store(store, PROJECT, policy=case.policy)
        _record(store, qid, result)
        if case.kind == "clean":
            _check_truth(case, data, _decision(store, qid), rows, result)


def _run_drift(case: Case, data: Dataset, judge: Any, result: CaseResult) -> None:
    with _project(case, data, case.sql, case.ask) as (store, qid, path):
        rows = _certify(store, judge, qid)
        before = _decision(store, qid)
        result.twin_state = before.state
        result.judge_vetoes += _vetoed(before)
        _check_truth(case, data, before, rows, result)
        decisions = len(history(store, qid, limit=100))

        if case.mutate:
            data = case.mutate(data)
            data.write(path)
            discover_and_persist(str(path), store=store, source_type="duckdb", name=data.name)
        recompute_project(store, PROJECT, run_judge=False)
        result.before_review = _decision(store, qid).state
        rows = _certify(store, judge, qid)
        evaluate_and_certify(store, PROJECT)

        result.new_decisions = len(history(store, qid, limit=100)) - decisions
        _record(store, qid, result)
        if case.kind == "clean":
            _check_truth(case, data, _decision(store, qid), rows, result)


# ── Steps ─────────────────────────────────────────────────────────────────────


@contextmanager
def _project(
    case: Case, data: Dataset, sql: str | None, ask: str
) -> Iterator[tuple[HeadwaterStore, str, Path]]:
    """Ingest the data and frame a project with the case's question, in a fresh folder."""
    changed = {
        "HEADWATER_LLM_PROVIDER": "none",  # questions come from the templates
        "HEADWATER_REASONING_ENGINE": "false",
    }
    with tempfile.TemporaryDirectory(prefix="hw_bench_") as folder:
        changed["HEADWATER_DATA_DIR"] = folder
        saved = {k: os.environ.get(k) for k in changed}
        os.environ.update(changed)
        get_settings.cache_clear()
        store = HeadwaterStore(Path(folder) / "h2_metadata.db")
        try:
            store.init()
            path = Path(folder) / f"{data.name}.duckdb"
            data.write(path)
            discover_and_persist(str(path), store=store, source_type="duckdb", name=data.name)
            frame_project(
                store=store,
                project_id=PROJECT,
                source_name=data.name,
                display_name=PROJECT,
                goal_statement=data.goal,
            )
            propose_relevance(store=store, project_id=PROJECT)
            _add_claims(store, data.name, case.base_claims)
            qid = (
                promote_query(store, PROJECT, ask, sql)
                if sql
                else f"{PROJECT}:{case.question}"
            )
            yield store, qid, path
        finally:
            store.close()
            for k, v in saved.items():
                if v is None:
                    os.environ.pop(k, None)
                else:
                    os.environ[k] = v
            get_settings.cache_clear()


def _add_claims(store: HeadwaterStore, source: str, claims: tuple[Any, ...]) -> None:
    for i, (table, column, kind, value) in enumerate(claims):
        store.upsert_semantic_claim(
            f"{PROJECT}:claim:{table}.{column}:{kind}:{i}",
            project_id=PROJECT,
            source_name=source,
            scope_type="column",
            table_name=table,
            column_name=column,
            claim_type=kind,
            claim={"value": value},
            status="accepted",
        )


def _certify(store: HeadwaterStore, judge: Any, qid: str) -> list[dict[str, Any]]:
    """What "Run certification" does. Returns the rows of the case's answer."""
    if isinstance(judge, ConfiguredJudge):
        judge.title = next(q["title"] for q in store.list_questions(PROJECT) if q["id"] == qid)
    answers = finalize_project_answers(store, PROJECT, provider=judge, run_judge=True).answers
    return next(a.rows for a in answers if a.question_id == qid)


def _decision(store: HeadwaterStore, qid: str) -> TrustDecision:
    decision = latest_decision(store, qid)
    if decision is None:
        raise LookupError(f"no decision for {qid}")
    return decision


def _record(store: HeadwaterStore, qid: str, result: CaseResult) -> None:
    decision = _decision(store, qid)
    result.state = decision.state
    result.not_passed = [c.contract_type for c in decision.contracts if not c.passed]
    result.reasons = list(decision.reasons)
    result.judge_vetoes += _vetoed(decision)


def _vetoed(decision: TrustDecision) -> bool:
    judge = decision.judge
    return decision.contracts_pass and bool(judge and judge.available and not judge.approves)


def _check_truth(
    case: Case,
    data: Dataset,
    decision: TrustDecision,
    rows: list[dict[str, Any]],
    result: CaseResult,
) -> None:
    """Compare a certified result with the value computed from the generated rows."""
    if case.truth is None or decision.state != "certified":
        return
    true = case.truth(data)
    got = {}
    for row in rows:
        key, value, *_ = row.values()
        got[key] = float(value)
    ok = got.keys() == true.keys() and all(
        isclose(got[k], true[k], rel_tol=TOLERANCE) for k in true
    )
    result.truth_ok = ok and result.truth_ok is not False

