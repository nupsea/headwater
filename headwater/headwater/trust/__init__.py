"""The trust core: one policy, one set of checks, one rule, one history.

Every trust state in Headwater comes from :func:`decide`. This package imports only
``headwater.core``; services, the API, and the CLI import from here.
"""

from headwater.trust.contracts import ContractResult, evaluate_contracts, readiness_pct
from headwater.trust.decision import (
    ExecutionEvidence,
    JudgeEvidence,
    TrustDecision,
    TrustState,
    decide,
)
from headwater.trust.evidence import (
    EvidenceInputs,
    columns_with_satisfying_claim,
    find_conflicting_claims,
    find_undefined_codes,
    gather_evidence,
)
from headwater.trust.ledger import history, latest_decision, record_decision, summarize
from headwater.trust.lineage import JoinRef, Lineage, SelectRef, extract_lineage
from headwater.trust.policy import BADGE_DEFINITION, DEFAULT_POLICY, TrustPolicy
from headwater.trust.redact import is_sensitive, redact_error, redact_profile, redact_sql

__all__ = [
    "is_sensitive",
    "redact_error",
    "redact_profile",
    "redact_sql",
    "BADGE_DEFINITION",
    "DEFAULT_POLICY",
    "ContractResult",
    "EvidenceInputs",
    "ExecutionEvidence",
    "JoinRef",
    "SelectRef",
    "JudgeEvidence",
    "Lineage",
    "TrustDecision",
    "TrustPolicy",
    "TrustState",
    "columns_with_satisfying_claim",
    "decide",
    "evaluate_contracts",
    "extract_lineage",
    "find_conflicting_claims",
    "find_undefined_codes",
    "gather_evidence",
    "history",
    "latest_decision",
    "readiness_pct",
    "record_decision",
    "summarize",
]
