"""Each contract gives pass, fail, and unknown for the right reasons."""

from __future__ import annotations

from dataclasses import replace
from datetime import UTC, datetime

import pytest

from headwater.trust import (
    DEFAULT_POLICY,
    EvidenceInputs,
    JoinRef,
    Lineage,
    evaluate_contracts,
    readiness_pct,
)

A, K, B = "t.a", "t.k", "u.b"
REL = {
    "from_table": "t",
    "from_column": "k",
    "to_table": "u",
    "to_column": "b",
    "confidence": 0.9,
    "referential_integrity": 1.0,
}
GOOD = EvidenceInputs(
    project_id="p",
    source_name="s",
    snapshot_id="s:1",
    snapshot_captured_at="2026-01-01 00:00:00",
    profile_map={c: {"null_rate": 0.0} for c in (A, K, B)},
    relationships=(REL,),
    eda_contracts={"q": {"passed": 1, "note": "ok", "evidence": {}}},
)
LINEAGE = Lineage(columns=frozenset({A, K, B}), joins=(JoinRef(K, B),))
LINEAGE_BASED = {
    "lineage_known",
    "columns_profiled",
    "no_blocking_gaps",
    "structural_integrity",
    "no_misleading",
    "join_validated",
    "definition_consistent",
}


def run(evidence=GOOD, lineage=LINEAGE, policy=DEFAULT_POLICY):
    contracts = evaluate_contracts(
        question_id="q",
        lineage=lineage,
        evidence=evidence,
        policy=policy,
        now=datetime(2026, 1, 4, tzinfo=UTC),
    )
    return {c.contract_type: c.status for c in contracts}


def nulls(rate: float) -> EvidenceInputs:
    return replace(GOOD, profile_map={**GOOD.profile_map, A: {"null_rate": rate}})


def test_all_pass_on_good_evidence():
    assert set(run().values()) == {"pass"}


@pytest.mark.parametrize(
    ("evidence", "failing"),
    [
        (replace(GOOD, profile_map={A: {}, K: {}}), {"columns_profiled"}),
        (replace(GOOD, high_priority_open=frozenset({A})), {"no_blocking_gaps"}),
        (nulls(0.50), {"structural_integrity"}),
        (nulls(0.25), {"no_misleading"}),
        (nulls(0.24), set()),
        (replace(GOOD, empty_tables=frozenset({"t"})), {"no_misleading"}),
        (replace(GOOD, unmapped_code_cols=frozenset({A})), {"no_misleading"}),
        (replace(GOOD, relationships=({**REL, "referential_integrity": 0.89},)), {"no_misleading"}),
        (replace(GOOD, relationships=({**REL, "confidence": 0.79},)), {"join_validated"}),
        (replace(GOOD, relationships=()), {"join_validated"}),
        (replace(GOOD, conflicting_cols=frozenset({A})), {"definition_consistent"}),
        (
            replace(GOOD, eda_contracts={"q": {"passed": 0, "evidence": {}}}),
            {"insight_confidence"},
        ),
    ],
)
def test_fails(evidence, failing):
    assert {k for k, v in run(evidence).items() if v == "fail"} == failing


@pytest.mark.parametrize(
    "lineage",
    [
        Lineage(),  # an empty column list is not a pass (D3)
        Lineage(parse_error="bad"),
        replace(LINEAGE, unresolved=("function f()",)),
    ],
)
def test_unknown_lineage_makes_every_lineage_check_unknown(lineage):
    got = run(lineage=lineage)
    assert {k for k, v in got.items() if v == "unknown"} == LINEAGE_BASED


def test_missing_eda_and_snapshot_are_unknown():
    got = run(replace(GOOD, eda_contracts={}, snapshot_id=None))
    assert got["insight_confidence"] == "unknown"
    assert got["snapshot_fresh"] == "unknown"


@pytest.mark.parametrize(("days", "status"), [(1, "fail"), (3, "pass"), (None, "pass")])
def test_snapshot_age(days, status):
    policy = replace(DEFAULT_POLICY, max_snapshot_age_days=days)
    assert run(policy=policy)["snapshot_fresh"] == status


@pytest.mark.parametrize("kind", ["identifier", "primary_key", "foreign_key", "flag"])
def test_sum_of_an_identifier_misleads(kind):
    evidence = replace(GOOD, semantic_types={A: kind})
    assert run(evidence, replace(LINEAGE, aggregates=(("SUM", A),)))["no_misleading"] == "fail"
    assert run(evidence, replace(LINEAGE, aggregates=(("COUNT", A),)))["no_misleading"] == "pass"


def test_a_join_key_needs_no_code_meanings():
    evidence = replace(GOOD, unmapped_code_cols=frozenset({K}))
    assert run(evidence)["no_misleading"] == "fail"
    lineage = replace(LINEAGE, join_only=frozenset({K, B}))
    assert run(evidence, lineage)["no_misleading"] == "pass"


def test_readiness_pct_counts_only_passes():
    contracts = evaluate_contracts(
        question_id="q", lineage=Lineage(), evidence=GOOD, policy=DEFAULT_POLICY
    )
    assert 0 < readiness_pct(contracts) < 20
    assert readiness_pct([]) == 0
