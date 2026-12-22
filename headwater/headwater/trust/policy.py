"""The trust policy: every threshold that affects the badge, in one versioned place."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class TrustPolicy:
    """Thresholds for the contracts. Bump ``version`` when any value or rule changes."""

    version: str = "2026.12.1"
    high_null: float = 0.50  # structural_integrity fails at or above
    elevated_null: float = 0.25  # no_misleading flags at or above (below high_null)
    min_join_ri: float = 0.90  # no_misleading flags a join below this
    min_rel_confidence: float = 0.80  # a join must use a relationship at or above this
    require_judge: bool = True  # judge approval is required for "certified"
    max_snapshot_age_days: int | None = None  # None = no age limit


DEFAULT_POLICY = TrustPolicy()

BADGE_DEFINITION = (
    "Certified means: every listed check passed on source snapshot {snapshot_id} "
    "at {decided_at}, under policy {policy_version}. It does not mean the answer is true."
)
