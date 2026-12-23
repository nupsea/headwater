"""The evidence contracts: one tri-state check per way an answer can mislead.

A contract is ``pass``, ``fail``, or ``unknown``. ``unknown`` means the evidence is
missing, and it never certifies. If the lineage is not known, every contract that
reads the lineage is ``unknown``: a check with nothing to look at has not passed.
"""

from __future__ import annotations

import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any, Literal

from headwater.trust.evidence import EvidenceInputs
from headwater.trust.lineage import JoinRef, Lineage
from headwater.trust.policy import TrustPolicy

ContractStatus = Literal["pass", "fail", "unknown"]

# Share of the readiness percentage each contract carries.
_WEIGHTS = {
    "lineage_known": 10,
    "columns_profiled": 20,
    "no_blocking_gaps": 20,
    "structural_integrity": 20,
    "no_misleading": 15,
    "join_validated": 10,
    "definition_consistent": 15,
    "insight_confidence": 10,
    "snapshot_fresh": 5,
}
_KEY_NAME = re.compile(r"(^|_)(id|key|code)$", re.IGNORECASE)
# Summing or averaging these gives a number with no meaning.
_NOT_ADDITIVE = {"identifier", "primary_key", "foreign_key", "key", "flag"}


@dataclass(frozen=True, slots=True)
class ContractResult:
    contract_type: str
    status: ContractStatus
    note: str
    evidence: Mapping[str, Any] = field(default_factory=dict)

    @property
    def passed(self) -> bool:
        return self.status == "pass"


def evaluate_contracts(
    *,
    question_id: str,
    lineage: Lineage,
    evidence: EvidenceInputs,
    policy: TrustPolicy,
    now: datetime | None = None,
) -> list[ContractResult]:
    """Evaluate every contract for one question."""
    results = [_lineage_known(lineage)]
    if lineage.complete:
        cols = sorted(lineage.columns)
        results += [
            _columns_profiled(cols, evidence),
            _no_blocking_gaps(cols, evidence),
            _structural_integrity(cols, evidence, policy),
            _no_misleading(cols, lineage, evidence, policy),
            _join_validated(lineage, evidence, policy),
            _definition_consistent(cols, lineage, evidence),
        ]
    else:
        results += [
            ContractResult(name, "unknown", "Not checked: the columns are not known.")
            for name in (
                "columns_profiled",
                "no_blocking_gaps",
                "structural_integrity",
                "no_misleading",
                "join_validated",
                "definition_consistent",
            )
        ]
    results.append(_insight_confidence(evidence.eda_contracts.get(question_id)))
    results.append(_snapshot_fresh(evidence, policy, now or datetime.now(UTC)))
    return results


def readiness_pct(contracts: Sequence[ContractResult]) -> int:
    """Weighted share of the contracts that pass, 0 to 100."""
    total = sum(_WEIGHTS.get(c.contract_type, 0) for c in contracts)
    earned = sum(_WEIGHTS.get(c.contract_type, 0) for c in contracts if c.passed)
    return int(earned * 100 / total) if total else 0


def _result(name: str, problem: str | None, ok: str, evidence: dict[str, Any]) -> ContractResult:
    return ContractResult(name, "fail" if problem else "pass", problem or ok, evidence)


def _some(items: Sequence[str]) -> str:
    extra = f" and {len(items) - 3} more" if len(items) > 3 else ""
    return ", ".join(items[:3]) + extra


def _table(column: str) -> str:
    return column.rsplit(".", 1)[0]


def _lineage_known(lineage: Lineage) -> ContractResult:
    evidence = {
        "columns": sorted(lineage.columns),
        "unresolved": list(lineage.unresolved),
        "parse_error": lineage.parse_error,
    }
    if lineage.complete:
        note = f"All {len(lineage.columns)} columns the answer uses are known."
        return ContractResult("lineage_known", "pass", note, evidence)
    if lineage.parse_error:
        note = f"The SQL could not be read: {lineage.parse_error}"
    elif lineage.unresolved:
        note = f"Could not trace: {_some(lineage.unresolved)}"
    else:
        note = "No source columns found, so there is nothing to check."
    return ContractResult("lineage_known", "unknown", note, evidence)


def _columns_profiled(cols: list[str], ev: EvidenceInputs) -> ContractResult:
    missing = [c for c in cols if c not in ev.profile_map]
    return _result(
        "columns_profiled",
        f"{len(missing)} needed column(s) not profiled: {_some(missing)}" if missing else None,
        f"All {len(cols)} needed columns profiled.",
        {"profiled": [c for c in cols if c in ev.profile_map], "missing": missing},
    )


def _no_blocking_gaps(cols: list[str], ev: EvidenceInputs) -> ContractResult:
    blocking = [c for c in cols if c in ev.high_priority_open]
    return _result(
        "no_blocking_gaps",
        f"High-priority gaps on: {_some(blocking)}" if blocking else None,
        "No high-priority open gaps affecting this question.",
        {"blocking_columns": blocking},
    )


def _null_rate(col: str, ev: EvidenceInputs) -> float:
    return float(ev.profile_map.get(col, {}).get("null_rate") or 0.0)


def _structural_integrity(
    cols: list[str], ev: EvidenceInputs, policy: TrustPolicy
) -> ContractResult:
    bad = [c for c in cols if _null_rate(c, ev) >= policy.high_null]
    return _result(
        "structural_integrity",
        f"High null rate (>={policy.high_null:.0%}) in: {_some(bad)}" if bad else None,
        "All needed columns have acceptable null rates.",
        {"high_null_columns": bad},
    )


def _no_misleading(
    cols: list[str], lineage: Lineage, ev: EvidenceInputs, policy: TrustPolicy
) -> ContractResult:
    """Patterns that read fine but lie."""
    tables = {_table(c) for c in cols}
    problems: list[str] = []

    empty = sorted(tables & ev.empty_tables)
    if empty:
        problems.append(f"table(s) verified EMPTY — no data to answer from: {_some(empty)}")
    elevated = [c for c in cols if policy.elevated_null <= _null_rate(c, ev) < policy.high_null]
    if elevated:
        problems.append(f"elevated null rate (>= {policy.elevated_null:.0%}) in: {_some(elevated)}")
    unmapped = [c for c in cols if c in ev.unmapped_code_cols and c not in lineage.join_only]
    if unmapped:
        problems.append(f"code-like column(s) without meanings: {_some(unmapped)}")
    weak = [
        {"from": r["from_table"], "to": r["to_table"], "referential_integrity": ri}
        for r in ev.relationships
        if (ri := r.get("referential_integrity")) is not None
        and float(ri) < policy.min_join_ri
        and {r["from_table"], r["to_table"]} <= tables
    ]
    if weak:
        worst = min(weak, key=lambda w: float(w["referential_integrity"]))
        problems.append(
            f"join fan-out risk {worst['from']} -> {worst['to']} "
            f"(referential integrity {float(worst['referential_integrity']):.0%})"
        )
    bad_aggregates = [
        f"{func}({col})"
        for func, col in lineage.aggregates
        if func in ("SUM", "AVG")
        and (
            ev.semantic_types.get(col) in _NOT_ADDITIVE
            or _KEY_NAME.search(col.rsplit(".", 1)[-1])
        )
    ]
    if bad_aggregates:
        problems.append(f"sum or average of an identifier or flag: {_some(bad_aggregates)}")
    repeated = [
        f"{func}({col})"
        for select in lineage.selects
        for func, col in select.aggregates
        if func in ("SUM", "AVG") and _rows_repeat(_table(col), select.joins, ev)
    ]
    if repeated:
        problems.append(f"the join repeats rows, so values count more than once: {_some(repeated)}")

    return _result(
        "no_misleading",
        "Misleading pattern(s): " + "; ".join(problems) if problems else None,
        "No misleading quality patterns detected in needed columns.",
        {
            "empty_tables": empty,
            "elevated_null_columns": elevated,
            "unmapped_code_columns": unmapped,
            "weak_joins": weak,
            "bad_aggregates": bad_aggregates,
            "repeated_aggregates": repeated,
        },
    )


def _is_unique(col: str, ev: EvidenceInputs) -> bool:
    """Whether every value of a join key is distinct in the data. No evidence means no."""
    ratio = ev.profile_map.get(col, {}).get("uniqueness_ratio")
    # Discovery compares the full columns. The ratio is rounded and may be a sample.
    many = any(
        r.get("rel_type") == "many_to_many" and f"{r['to_table']}.{r['to_column']}" == col
        for r in ev.relationships
    )
    return ratio is not None and float(ratio) >= 1.0 and not many


def _side_unique(cols: list[str], ev: EvidenceInputs) -> bool:
    """A key of several columns is only known to be unique if one of them is."""
    return any(_is_unique(c, ev) for c in cols)


def _table_joins(joins: Sequence[JoinRef]) -> list[tuple[list[str], list[str]]]:
    """Join keys grouped by table pair: ON a.x = b.x AND a.y = b.y is one join."""
    pairs: dict[tuple[str, str], tuple[list[str], list[str]]] = {}
    for j in joins:
        left, right = sorted((j.left, j.right), key=_table)
        keys = pairs.setdefault((_table(left), _table(right)), ([], []))
        keys[0].append(left)
        keys[1].append(right)
    return list(pairs.values())


def _rows_repeat(table: str, joins: Sequence[JoinRef], ev: EvidenceInputs) -> bool:
    """Whether joining from ``table`` reaches a table with several rows per key."""
    steps = [(a, b) for a, b in _table_joins(joins)] + [(b, a) for a, b in _table_joins(joins)]
    seen, todo = {table}, [table]
    while todo:
        here = todo.pop()
        for start, end in steps:
            if _table(start[0]) != here:
                continue
            there = _table(end[0])
            if there in seen and there != here:
                continue  # the way back
            if not _side_unique(end, ev):
                return True
            if there not in seen:
                seen.add(there)
                todo.append(there)
    return False


def _join_validated(lineage: Lineage, ev: EvidenceInputs, policy: TrustPolicy) -> ContractResult:
    confidence: dict[frozenset[str], float] = {}
    for r in ev.relationships:
        key = frozenset(
            (f"{r['from_table']}.{r['from_column']}", f"{r['to_table']}.{r['to_column']}")
        )
        confidence[key] = max(confidence.get(key, 0.0), float(r.get("confidence") or 0.0))
    bad = [
        f"{j.left} = {j.right}"
        for j in lineage.joins
        if confidence.get(frozenset((j.left, j.right)), 0.0) < policy.min_rel_confidence
    ]
    fan_out = [
        f"{a[0]} = {b[0]}"
        for select in lineage.selects
        for a, b in _table_joins(select.joins)
        if not _side_unique(a, ev) and not _side_unique(b, ev)
    ]
    problems = []
    if bad:
        problems.append(f"Join(s) with no confident relationship: {_some(bad)}")
    if fan_out:
        problems.append(f"Join(s) that multiply rows, no side has unique keys: {_some(fan_out)}")
    ok = (
        f"All {len(lineage.joins)} join(s) use a known relationship."
        if lineage.joins
        else "The answer does not join tables."
    )
    return _result(
        "join_validated",
        ". ".join(problems) or None,
        ok,
        {
            "joins": [[j.left, j.right] for j in lineage.joins],
            "unvalidated": bad,
            "fan_out": fan_out,
        },
    )


def _definition_consistent(
    cols: list[str], lineage: Lineage, ev: EvidenceInputs
) -> ContractResult:
    conflicting = [c for c in cols if c in ev.conflicting_cols]
    undefined = {
        c: list(ev.undefined_codes[c])
        for c in cols
        if c in ev.undefined_codes and c not in lineage.join_only
    }
    problems = []
    if conflicting:
        problems.append(f"Conflicting definitions on: {_some(conflicting)}")
    if undefined:
        named = [f"{c} ({_some(codes)})" for c, codes in undefined.items()]
        problems.append(f"Code(s) without a definition: {_some(named)}")
    return _result(
        "definition_consistent",
        ". ".join(problems) or None,
        "No conflicting or incomplete definitions for needed columns.",
        {"conflicting_columns": conflicting, "undefined_codes": undefined},
    )


def _insight_confidence(stored: Mapping[str, Any] | None) -> ContractResult:
    if stored is None:
        return ContractResult(
            "insight_confidence",
            "unknown",
            "Insight evidence not computed yet. Recompute runs it.",
        )
    evidence = {k: v for k, v in (stored.get("evidence") or {}).items() if k != "status"}
    return ContractResult(
        "insight_confidence",
        "pass" if stored.get("passed") else "fail",
        str(stored.get("note") or "EDA confidence score available."),
        evidence,
    )


def _snapshot_fresh(ev: EvidenceInputs, policy: TrustPolicy, now: datetime) -> ContractResult:
    evidence = {"snapshot_id": ev.snapshot_id, "captured_at": ev.snapshot_captured_at}
    if not ev.snapshot_id:
        return ContractResult("snapshot_fresh", "unknown", "The source has no snapshot.", evidence)
    limit = policy.max_snapshot_age_days
    if limit is None:
        return ContractResult(
            "snapshot_fresh", "pass", "A source snapshot exists. No age limit is set.", evidence
        )
    try:
        captured = datetime.fromisoformat(str(ev.snapshot_captured_at))
    except ValueError:
        return ContractResult(
            "snapshot_fresh", "unknown", "The snapshot has no readable date.", evidence
        )
    if captured.tzinfo is None:
        captured = captured.replace(tzinfo=UTC)
    too_old = (now - captured).total_seconds() > limit * 86400
    return _result(
        "snapshot_fresh",
        f"The source snapshot is more than {limit} day(s) old." if too_old else None,
        f"The source snapshot is at most {limit} day(s) old.",
        evidence,
    )
