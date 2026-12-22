"""Collect the evidence the contracts read. This is the only place that does it."""

from __future__ import annotations

import json
from collections import defaultdict
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any

from headwater.core.store import HeadwaterStore

# Claim types that assert a *meaning* for a column. Only these can conflict on
# definition. Relevance/EDA/role claims describe a column but never define it.
_DEFINITIONAL_CLAIM_TYPES = {"definition", "enum_mapping", "semantic_type"}


@dataclass(frozen=True, slots=True)
class EvidenceInputs:
    """Everything the contracts need for one project, read once per pass."""

    project_id: str
    source_name: str  # one source; see extra_sources_ignored
    snapshot_id: str | None = None
    snapshot_captured_at: str | None = None
    profile_map: Mapping[str, Mapping[str, Any]] = field(default_factory=dict)
    relationships: Sequence[Mapping[str, Any]] = ()
    high_priority_open: frozenset[str] = frozenset()
    conflicting_cols: frozenset[str] = frozenset()
    unmapped_code_cols: frozenset[str] = frozenset()
    # "table.column" -> values in the data that its code list does not define
    undefined_codes: Mapping[str, Sequence[str]] = field(default_factory=dict)
    empty_tables: frozenset[str] = frozenset()
    eda_contracts: Mapping[str, Mapping[str, Any]] = field(default_factory=dict)
    # table -> column names, for resolving SQL
    catalog: Mapping[str, Sequence[str]] = field(default_factory=dict)
    # "table.column" -> semantic type; a key always reads "primary_key" or "foreign_key"
    semantic_types: Mapping[str, str] = field(default_factory=dict)
    # Sources linked to the project that no check looks at (known limit D7)
    extra_sources_ignored: tuple[str, ...] = ()

    @property
    def limits(self) -> list[str]:
        if not self.extra_sources_ignored:
            return []
        return [
            f"Only source '{self.source_name}' is checked. Not checked: "
            f"{', '.join(self.extra_sources_ignored)}."
        ]


def gather_evidence(store: HeadwaterStore, project_id: str) -> EvidenceInputs:
    """Read the current evidence for a project from the store."""
    if store.get_project(project_id) is None:
        raise ValueError(f"Project '{project_id}' is not registered.")
    project_sources = store.get_project_sources(project_id)
    if not project_sources:
        raise ValueError(f"Project '{project_id}' has no linked source.")
    source_name = project_sources[0]["source_name"]

    snapshot = store.get_latest_source_snapshot(source_name) or {}
    profiles = store.get_profiles(source_name)
    tables = store.get_tables(source_name)
    claims = store.list_semantic_claims(project_id)
    resolve_items = store.list_resolve_items(project_id)

    catalog: dict[str, list[str]] = {}
    semantic_types: dict[str, str] = {}
    for table in tables:
        columns = store.get_columns(source_name, table["name"])
        catalog[table["name"]] = [c["name"] for c in columns]
        for c in columns:
            kind = "primary_key" if c.get("is_primary_key") else c.get("semantic_type")
            if kind:
                semantic_types[f"{table['name']}.{c['name']}"] = str(kind)
    relationships = tuple(store.get_relationships(source_name))
    for r in relationships:
        semantic_types.setdefault(f"{r['from_table']}.{r['from_column']}", "foreign_key")
    profile_map = {f"{p['table_name']}.{p['column_name']}": p["profile"] for p in profiles}

    # A table is VERIFIED empty only when it was profiled. An unprofiled
    # row_count of 0 means "unknown" and is not flagged.
    profiled_tables = {p["table_name"] for p in profiles}
    empty_tables = frozenset(
        t["name"]
        for t in tables
        if int(t.get("row_count") or 0) == 0 and t["name"] in profiled_tables
    )

    # A column the user has now defined is no longer a gap, even if its card is
    # still open: the evidence clears the gap, not the click.
    satisfied = columns_with_satisfying_claim(claims)
    # Deferring a card postpones the work. It does not fill the gap.
    open_cards = [
        r
        for r in resolve_items
        if r.get("status") in ("open", "deferred") and (r.get("payload") or {}).get("column")
    ]

    # A stored "unknown" is a placeholder, not evidence. Skip it.
    eda_contracts: dict[str, Mapping[str, Any]] = {}
    for q in store.list_questions(project_id):
        for c in store.list_readiness_contracts(q["id"]):
            if (
                c["contract_type"] == "insight_confidence"
                and (c.get("evidence") or {}).get("status") != "unknown"
            ):
                eda_contracts[q["id"]] = c

    return EvidenceInputs(
        project_id=project_id,
        source_name=source_name,
        snapshot_id=snapshot.get("id"),
        snapshot_captured_at=snapshot.get("captured_at"),
        profile_map=profile_map,
        relationships=relationships,
        high_priority_open=frozenset(
            _card_column(r) for r in open_cards if r.get("priority") == "high"
        )
        - satisfied,
        conflicting_cols=frozenset(find_conflicting_claims(claims)),
        # Code-like columns with no meanings: grouping by raw codes reads fine
        # and means nothing.
        unmapped_code_cols=frozenset(
            _card_column(r) for r in open_cards if r.get("issue_kind") == "enum_mapping_needed"
        )
        - satisfied,
        undefined_codes=find_undefined_codes(claims, profile_map),
        empty_tables=empty_tables,
        eda_contracts=eda_contracts,
        catalog=catalog,
        semantic_types=semantic_types,
        extra_sources_ignored=tuple(ps["source_name"] for ps in project_sources[1:]),
    )


def _card_column(card: Mapping[str, Any]) -> str:
    return f"{card['payload'].get('table', '')}.{card['payload'].get('column', '')}"


def columns_with_satisfying_claim(claims: Sequence[Mapping[str, Any]]) -> set[str]:
    """Return 'table.column' keys whose meaning the user has now supplied.

    A column counts as satisfied when it has a claim that is either locked, a
    non-empty free-text definition, or an enum mapping with at least one
    non-empty meaning.
    """
    satisfied: set[str] = set()
    for c in claims:
        table = c.get("table_name")
        column = c.get("column_name")
        if not table or not column:
            continue
        value = (c.get("claim") or {}).get("value")
        if c.get("locked") or (isinstance(value, (dict, str)) and _claim_value_signature(c)):
            satisfied.add(f"{table}.{column}")
    return satisfied


def find_conflicting_claims(claims: Sequence[Mapping[str, Any]]) -> set[str]:
    """Columns with genuinely conflicting *definitions*.

    A locked definition supersedes lower-status placeholders rather than
    conflicting with them. A column is conflicting only when:

      * the resource ingester flagged it ``needs_review`` (two sources assert
        different values), or
      * two or more *active* (locked/accepted) definitions disagree on value.
    """
    by_col: dict[str, list[Mapping[str, Any]]] = defaultdict(list)
    for c in claims:
        if not (c.get("table_name") and c.get("column_name")):
            continue
        if c.get("claim_type") in _DEFINITIONAL_CLAIM_TYPES:
            by_col[f"{c['table_name']}.{c['column_name']}"].append(c)

    conflicting: set[str] = set()
    for key, col_claims in by_col.items():
        active_values = {
            _claim_value_signature(c)
            for c in col_claims
            if c.get("status") in ("locked", "accepted")
        } - {""}  # ignore empty placeholders
        if len(active_values) > 1 or any(c.get("status") == "needs_review" for c in col_claims):
            conflicting.add(key)
    return conflicting


def find_undefined_codes(
    claims: Sequence[Mapping[str, Any]], profile_map: Mapping[str, Mapping[str, Any]]
) -> dict[str, list[str]]:
    """Columns that have a code list, but whose data holds codes the list does not define.

    A column with no meanings at all is a different problem (``unmapped_code_cols``).
    """
    defined: dict[str, set[str]] = defaultdict(set)
    for c in claims:
        value = (c.get("claim") or {}).get("value")
        if c.get("claim_type") != "enum_mapping" or not isinstance(value, dict):
            continue
        key = f"{c.get('table_name')}.{c.get('column_name')}"
        defined[key] |= {str(k).strip() for k, v in value.items() if str(v).strip()}

    out: dict[str, list[str]] = {}
    for key, codes in defined.items():
        profile = profile_map.get(key, {})
        seen = [str(v[0]).strip() for v in profile.get("top_values") or [] if v]
        missing = sorted({v for v in seen if v not in codes})
        # The profile lists only the most common values. Count the rest.
        hidden = int(profile.get("distinct_count") or 0) - max(len(codes), len(set(seen)))
        if codes and not missing and hidden > 0:
            missing = [f"{hidden} more value(s)"]
        if codes and missing:
            out[key] = missing
    return out


def _claim_value_signature(claim: Mapping[str, Any]) -> str:
    """A comparable signature of a claim's asserted value (empty if blank)."""
    value = (claim.get("claim") or {}).get("value")
    if isinstance(value, dict):
        filled = {str(k): str(v).strip() for k, v in value.items() if str(v).strip()}
        return json.dumps(filled, sort_keys=True) if filled else ""
    return "" if value is None else str(value).strip()
