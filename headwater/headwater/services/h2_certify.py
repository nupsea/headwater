"""Continuous certification: the badge revokes itself, and says why.

:func:`evaluate_and_certify` re-decides every question from the current evidence with
the same rule as every other caller (``headwater/trust``). This module adds what
happens when a badge is lost: a ``demoted`` decision record, a high-priority Resolve
card, and an explanation from the difference between the last two source snapshots
(null rates and code values).
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

from headwater.core.store import HeadwaterStore
from headwater.trust import DEFAULT_POLICY, EvidenceInputs, TrustDecision

if TYPE_CHECKING:
    from headwater.services.h2_trust import Settled


@dataclass(slots=True)
class ProfileDrift:
    table_name: str
    column_name: str
    drift_kind: str  # "null_rate_increase", "vocab_new_value", "vocab_value_missing"
    from_value: Any
    to_value: Any
    description: str


@dataclass(slots=True)
class SnapshotDiff:
    source_name: str
    from_snapshot_id: str | None
    to_snapshot_id: str | None
    profile_drifts: list[ProfileDrift] = field(default_factory=list)
    has_changes: bool = False


@dataclass(slots=True)
class DemotionRecord:
    question_id: str
    question_title: str
    prior_state: str
    prior_snapshot_id: str | None
    prior_updated_at: str | None
    to_snapshot_id: str | None
    breaking_contracts: list[str]
    drift_summary: str


@dataclass(slots=True)
class CertificationReport:
    project_id: str
    source_snapshot_id: str | None
    snapshot_diff: SnapshotDiff | None
    demotions: list[DemotionRecord] = field(default_factory=list)
    newly_certified: list[str] = field(default_factory=list)
    unchanged: list[str] = field(default_factory=list)
    still_certified: list[str] = field(default_factory=list)  # a subset of unchanged


def evaluate_and_certify(
    store: HeadwaterStore, project_id: str, *, actor: str = "engine"
) -> CertificationReport:
    """Re-decide every question and report which badges were lost or gained."""
    from headwater.services.h2_trust import settle_from_store

    evidence, results = settle_from_store(store, project_id, actor=actor)
    diff = _latest_diff(store, evidence)
    report = CertificationReport(
        project_id=project_id,
        source_snapshot_id=evidence.snapshot_id,
        snapshot_diff=diff,
    )
    for question, _, settled in results:
        if settled.lost_badge:
            report.demotions.append(_demotion_record(question, settled, diff))
        elif settled.gained_badge:
            report.newly_certified.append(question["id"])
        else:
            report.unchanged.append(question["id"])
            if settled.decision.state == "certified":
                report.still_certified.append(question["id"])
    return report


def open_revocation(
    store: HeadwaterStore,
    question: dict[str, Any],
    settled: Settled,
    evidence: EvidenceInputs,
) -> None:
    """Record a lost badge. Open a Resolve card if a check really failed.

    When the only change is that an input moved after the judge's review, there is
    nothing to resolve: the user runs certification again.
    """
    record = _demotion_record(question, settled, _latest_diff(store, evidence))
    store.record_decision(
        artifact_type="question",
        artifact_id=question["id"],
        action="demoted",
        reason=record.drift_summary,
        payload={
            "prior_state": record.prior_state,
            "prior_snapshot_id": record.prior_snapshot_id,
            "prior_updated_at": record.prior_updated_at,
            "to_snapshot_id": record.to_snapshot_id,
            "breaking_contracts": record.breaking_contracts,
        },
    )
    if not settled.decision.only_needs_judge:
        _create_revocation_resolve_card(store, evidence.project_id, record)


def close_revocation(store: HeadwaterStore, project_id: str, question_id: str) -> None:
    """Resolve the revocation card of a question that is certified again."""
    card_id = f"{project_id}:revocation:{question_id}"
    store.con.execute(
        "UPDATE resolve_items SET status = 'resolved', updated_at = datetime('now') "
        "WHERE id = ? AND status = 'open'",
        (card_id,),
    )
    store.con.commit()


def _latest_diff(store: HeadwaterStore, evidence: EvidenceInputs) -> SnapshotDiff:
    source = evidence.source_name
    return _compute_diff(
        source,
        _load_prior_profiles(store, source, evidence.snapshot_id),
        store.get_profiles(source),
        evidence.snapshot_id,
    )


def _demotion_record(
    question: dict[str, Any], settled: Settled, diff: SnapshotDiff
) -> DemotionRecord:
    decision, prior = settled.decision, settled.prior
    breaking = [c.contract_type for c in decision.contracts if not c.passed]
    return DemotionRecord(
        question_id=question["id"],
        question_title=question.get("title", question["id"]),
        prior_state="certified",
        prior_snapshot_id=prior.snapshot_id if prior else None,
        prior_updated_at=prior.decided_at if prior else None,
        to_snapshot_id=decision.snapshot_id,
        breaking_contracts=breaking,
        drift_summary=_drift_explanation(decision, diff),
    )


# ── Snapshot diff ─────────────────────────────────────────────────────────────

def compute_snapshot_diff(
    store: HeadwaterStore,
    source_name: str,
) -> SnapshotDiff:
    """Compute a diff between the last two known snapshots for a source."""
    snapshots = store.con.execute(
        """
        SELECT id FROM source_snapshots
         WHERE source_name = ?
         ORDER BY captured_at DESC, rowid DESC
         LIMIT 2
        """,
        (source_name,),
    ).fetchall()

    if len(snapshots) < 2:
        return SnapshotDiff(
            source_name=source_name,
            from_snapshot_id=None,
            to_snapshot_id=snapshots[0]["id"] if snapshots else None,
        )

    to_id = snapshots[0]["id"]
    from_id = snapshots[1]["id"]

    to_profiles = {
        f"{p['table_name']}.{p['column_name']}": p
        for p in _profiles_for_snapshot(store, source_name, to_id)
    }
    from_profiles = {
        f"{p['table_name']}.{p['column_name']}": p
        for p in _profiles_for_snapshot(store, source_name, from_id)
    }
    return _compute_diff(source_name, from_profiles, to_profiles, to_id, from_id)


def _compute_diff(
    source_name: str,
    from_profiles: dict[str, Any],
    to_profiles: list[dict[str, Any]] | dict[str, Any],
    to_snapshot_id: str | None,
    from_snapshot_id: str | None = None,
) -> SnapshotDiff:
    if isinstance(to_profiles, list):
        to_map = {f"{p['table_name']}.{p['column_name']}": p for p in to_profiles}
    else:
        to_map = to_profiles

    drifts: list[ProfileDrift] = []
    for key, to_p in to_map.items():
        if key not in from_profiles:
            continue
        from_p = from_profiles[key]
        to_prof = to_p.get("profile") or {}
        from_prof = (from_p.get("profile") or {}) if isinstance(from_p, dict) else {}

        table_name = to_p["table_name"]
        col_name = to_p["column_name"]

        # Null rate increase
        from_null = float(from_prof.get("null_rate") or 0.0)
        to_null = float(to_prof.get("null_rate") or 0.0)
        if to_null >= DEFAULT_POLICY.high_null and to_null > from_null + 0.05:
            drifts.append(ProfileDrift(
                table_name=table_name,
                column_name=col_name,
                drift_kind="null_rate_increase",
                from_value=from_null,
                to_value=to_null,
                description=(
                    f"`{key}` null rate increased from "
                    f"{from_null:.0%} to {to_null:.0%}."
                ),
            ))

        # Vocabulary drift: new or missing top values
        from_vals = {str(v[0]) for v in (from_prof.get("top_values") or []) if v}
        to_vals = {str(v[0]) for v in (to_prof.get("top_values") or []) if v}
        new_vals = to_vals - from_vals
        gone_vals = from_vals - to_vals
        if new_vals:
            drifts.append(ProfileDrift(
                table_name=table_name,
                column_name=col_name,
                drift_kind="vocab_new_value",
                from_value=sorted(from_vals),
                to_value=sorted(new_vals),
                description=(
                    f"`{key}` has new code value(s): {', '.join(sorted(new_vals))}."
                ),
            ))
        if gone_vals:
            drifts.append(ProfileDrift(
                table_name=table_name,
                column_name=col_name,
                drift_kind="vocab_value_missing",
                from_value=sorted(gone_vals),
                to_value=sorted(to_vals),
                description=(
                    f"`{key}` lost code value(s): {', '.join(sorted(gone_vals))}."
                ),
            ))

    return SnapshotDiff(
        source_name=source_name,
        from_snapshot_id=from_snapshot_id,
        to_snapshot_id=to_snapshot_id,
        profile_drifts=drifts,
        has_changes=bool(drifts),
    )


def _load_prior_profiles(
    store: HeadwaterStore,
    source_name: str,
    current_snapshot_id: str | None,
) -> dict[str, Any]:
    prior = store.con.execute(
        """
        SELECT id FROM source_snapshots
         WHERE source_name = ? AND id != ?
         ORDER BY captured_at DESC, rowid DESC
         LIMIT 1
        """,
        (source_name, current_snapshot_id or ""),
    ).fetchone()
    if prior is None:
        return {}
    return {
        f"{p['table_name']}.{p['column_name']}": p
        for p in _profiles_for_snapshot(store, source_name, prior["id"])
    }


def _profiles_for_snapshot(
    store: HeadwaterStore,
    source_name: str,
    snapshot_id: str,
) -> list[dict[str, Any]]:
    import json

    rows = store.con.execute(
        """
        SELECT * FROM profiles
         WHERE source_name = ? AND snapshot_id = ?
         ORDER BY table_name, column_name
        """,
        (source_name, snapshot_id),
    ).fetchall()
    items = [dict(row) for row in rows]
    for item in items:
        item["profile"] = json.loads(item.pop("profile_json") or "{}")
    return items


# ── Helpers ───────────────────────────────────────────────────────────────────

def _drift_explanation(decision: TrustDecision, diff: SnapshotDiff) -> str:
    """Why the badge was lost, plus the data change behind it when there is one."""
    lineage = next((c for c in decision.contracts if c.contract_type == "lineage_known"), None)
    columns = set((lineage.evidence.get("columns") if lineage else None) or [])
    drifts = [
        d.description
        for d in diff.profile_drifts
        if f"{d.table_name}.{d.column_name}" in columns
    ]
    return " ".join([*decision.reasons[:3], *drifts[:2]])


def _create_revocation_resolve_card(
    store: HeadwaterStore,
    project_id: str,
    record: DemotionRecord,
) -> None:
    card_id = f"{project_id}:revocation:{record.question_id}"
    prior_snap = record.prior_snapshot_id or "unknown"
    prior_date = (record.prior_updated_at or "")[:10] or "unknown"
    body = (
        f'Question "{record.question_title}" was certified under snapshot '
        f"`{prior_snap}` ({prior_date}). "
        f"It has been demoted because: {record.drift_summary} "
        f"Run `hw2 readiness` to see the updated contract state, then "
        f"`hw2 resource add` or correct the source data to restore certification."
    )
    store.upsert_resolve_item(
        card_id,
        project_id=project_id,
        question_id=record.question_id,
        issue_kind="certification_revoked",
        title=f'Certification revoked: "{record.question_title}"',
        body=body,
        priority="high",
        status="open",
        payload={
            "prior_snapshot_id": record.prior_snapshot_id,
            "to_snapshot_id": record.to_snapshot_id,
            "breaking_contracts": record.breaking_contracts,
            "drift_summary": record.drift_summary,
        },
    )
