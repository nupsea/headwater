"""The benchmark itself: repeatable data, real mutations, and a harness that can fail."""

from __future__ import annotations

from collections import Counter
from dataclasses import replace

import pytest

from bench import defects
from bench.cases import CASES
from bench.datasets import (
    CLINIC_MEAN_WAIT,
    DEFAULT_SEEDS,
    GENERATORS,
    clinic_events,
    ecommerce,
    group_mean,
    group_sum,
)
from bench.harness import CaseResult, run_case
from bench.report import summarize, to_markdown


@pytest.mark.parametrize("name", sorted(GENERATORS))
def test_same_seed_same_data(name):
    make = GENERATORS[name]
    assert make(5).digest() == make(5).digest() != make(6).digest()
    assert name in DEFAULT_SEEDS


def test_clinic_plants_its_true_values():
    for seed in (1, 2):
        got = group_mean(clinic_events(seed), "visits", "wait_minutes", "visit_type")
        assert got == pytest.approx(CLINIC_MEAN_WAIT, rel=1e-12)


def test_every_defect_changes_the_data():
    clinic, shop = clinic_events(), ecommerce()
    visits = clinic.tables["visits"]

    keys = defects.duplicate_keys("customers")(shop).tables["customers"].values("customer_id")
    assert len(keys) == 920 and len(set(keys)) == 800

    waits = defects.null_out("visits", "wait_minutes", 0.3)(clinic).tables["visits"]
    assert waits.values("wait_minutes").count(None) == 0.3 * len(visits.rows)
    assert waits.values("visit_id") == visits.values("visit_id")

    coded = defects.to_codes("visits", "visit_type")(clinic).tables["visits"].values("visit_type")
    assert set(coded) == {"A1", "A2", "A3", "A4"}
    assert sorted(Counter(coded).values()) == sorted(Counter(visits.values("visit_type")).values())

    assert defects.empty_table("visits")(clinic).tables["visits"].rows == ()

    drifted = defects.new_code("visits", "priority_code", "P9")(clinic).tables["visits"]
    assert drifted.values("priority_code").count("P9") == 0.05 * len(visits.rows)

    orders = shop.tables["orders"]
    grown = defects.append_similar("orders", "order_id")(shop).tables["orders"]
    assert len(grown.rows) == 1.05 * len(orders.rows)
    assert len(set(grown.values("order_id"))) == len(grown.rows)

    known = set(shop.tables["customers"].values("customer_id"))
    orphaned = defects.orphan_keys("orders", "customer_id")(shop).tables["orders"]
    ids = set(orphaned.values("customer_id"))
    assert len(ids & known) == pytest.approx(0.4 * len(ids), abs=1)


def test_the_true_value_ignores_duplicated_keys():
    shop = ecommerce()
    args = ("orders", "order_amount", "region", ("customer_id", "customers", "customer_id"))
    assert group_sum(defects.duplicate_keys("customers")(shop), *args) == group_sum(shop, *args)


def test_the_catalog_is_complete():
    ids = [c.id for c in CASES]
    assert len(set(ids)) == len(ids)
    assert {f"X{i:02}" for i in range(1, 13)} | {f"C{i:02}" for i in range(1, 5)} <= set(ids)
    for case in CASES:
        assert case.contract or case.kind == "clean"
        assert bool(case.sql) == bool(case.ask)


def test_a_missed_defect_fails_the_run():
    """A benchmark that cannot fail measures nothing: here the "defect" does no harm."""
    x02 = next(c for c in CASES if c.id == "X02")
    harmless = run_case(replace(x02, mutate=defects.append_similar("visits", "visit_id")))
    assert harmless.error is None
    assert harmless.state == "certified" and harmless.problems
    summary = summarize([harmless])
    assert summary.falsely_certified == 1 and not summary.ok


@pytest.mark.parametrize(
    "change",
    [
        {"twin_state": "draft"},  # proves nothing
        {"not_passed": ["snapshot_fresh"]},  # right state for the wrong reason
        {"truth_ok": False},
        {"error": "boom"},
    ],
)
def test_a_case_fails_for_every_kind_of_problem(change):
    good = CaseResult(
        "X01",
        "t",
        "d",
        "defect",
        "not certified",
        state="draft",
        expected_contract="join_validated",
        not_passed=["join_validated"],
        twin_state="certified",
        truth_ok=True,
    )
    assert summarize([good]).ok
    bad = replace(good, **change)
    assert not summarize([bad]).ok
    assert bad.problems[0] in to_markdown([bad], judge="stub", seed=None)
