"""``decide`` certifies only when every piece of evidence is present and good."""

from __future__ import annotations

from dataclasses import replace
from itertools import product

import pytest

from headwater.trust import (
    DEFAULT_POLICY,
    ContractResult,
    ExecutionEvidence,
    JudgeEvidence,
    TrustDecision,
    decide,
)

PASS = ContractResult("a", "pass", "ok")
FAIL = ContractResult("b", "fail", "broken")
UNKNOWN = ContractResult("c", "unknown", "missing")
RAN = ExecutionEvidence(ran=True, row_count=3)
YES = JudgeEvidence(available=True, approves=True, verdict="certified")

CONTRACTS = [[], [PASS], [PASS, FAIL], [PASS, UNKNOWN], [FAIL], [UNKNOWN]]
EXECUTIONS = [
    None,
    RAN,
    ExecutionEvidence(ran=True, row_count=0),
    ExecutionEvidence(ran=False, row_count=0, error="boom"),
    ExecutionEvidence(ran=False, row_count=0),
]
JUDGES = [
    None,
    YES,
    JudgeEvidence(available=True, approves=False, verdict="reject"),
    JudgeEvidence(available=False, approves=False, verdict="pending"),
    JudgeEvidence(available=False, approves=False, verdict="stale"),
    JudgeEvidence(available=False, approves=False, verdict="unavailable"),
    JudgeEvidence(available=False, approves=True, verdict="certified"),
]


def run(contracts=(PASS,), execution=RAN, judge=YES, answerable=True, prior=None, policy=None):
    return decide(
        question_id="q",
        answerable=answerable,
        contracts=list(contracts),
        execution=execution,
        judge=judge,
        policy=policy or DEFAULT_POLICY,
        snapshot_id="s",
        inputs_hash="h",
        prior=prior,
    )


def prior(state) -> TrustDecision:
    return replace(run(), state=state)


def test_certifies_exactly_one_combination():
    """Every combination of evidence, prior state, and judge rule."""
    priors = [None, *(prior(s) for s in ("certified", "draft", "demoted", "cannot_answer"))]
    count = 0
    for contracts, execution, judge, answerable, before, need_judge in product(
        CONTRACTS, EXECUTIONS, JUDGES, (True, False), priors, (True, False)
    ):
        policy = replace(DEFAULT_POLICY, require_judge=need_judge)
        got = run(contracts, execution, judge, answerable, before, policy)
        expected = (
            answerable
            and contracts == [PASS]
            and execution is RAN
            and (not need_judge or judge is YES)
        )
        assert (got.state == "certified") is expected
        assert bool(got.reasons) is not expected  # never a bare "no"
        count += expected
    assert count == len(priors) * (1 + len(JUDGES))


@pytest.mark.parametrize(
    ("before", "after"),
    [
        (None, "draft"),
        ("draft", "draft"),
        ("cannot_answer", "draft"),
        ("certified", "demoted"),
        ("demoted", "demoted"),  # stays visible until it certifies again
    ],
)
def test_state_after_a_failure_depends_on_the_prior(before, after):
    assert run([FAIL], prior=prior(before) if before else None).state == after


def test_demoted_can_certify_again():
    assert run(prior=prior("demoted")).state == "certified"


def test_only_needs_judge():
    pending = JudgeEvidence(available=False, approves=False, verdict="pending")
    assert run(judge=pending).only_needs_judge
    assert not run([FAIL], judge=pending).only_needs_judge
    assert not run(execution=None, judge=pending).only_needs_judge
    assert not run().only_needs_judge
