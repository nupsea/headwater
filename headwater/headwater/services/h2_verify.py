"""Check any SQL with the trust core, for callers outside the app (the MCP server)."""

from __future__ import annotations

import sqlite3
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path

from headwater.core.store import HeadwaterStore
from headwater.services.h2_eda import run_eda
from headwater.services.h2_execute import (
    ExecutedResult,
    execute_answers,
    execute_one,
    is_local_source,
    materialize_source,
)
from headwater.services.h2_pipeline import project_input_fingerprint
from headwater.services.h2_project import query_question_id, track_query
from headwater.services.h2_resolve import build_resolve_cards
from headwater.services.h2_trust import assess, settle, stored_execution, stored_judge
from headwater.trust import (
    ExecutionEvidence,
    Lineage,
    TrustDecision,
    gather_evidence,
    latest_decision,
)


@contextmanager
def scratch_copy(db_path: Path) -> Iterator[HeadwaterStore]:
    """An in-memory copy of the store. The file is opened read-only and never changes.

    The checks write as they work (gap cards, analysis results, decisions). On a copy
    they can run unchanged, so an outside caller gets the same answer as the app.
    """
    if not db_path.exists():
        raise FileNotFoundError(f"No Headwater store at {db_path}.")
    source = sqlite3.connect(f"{db_path.resolve().as_uri()}?mode=ro", uri=True)
    store = HeadwaterStore(":memory:")
    try:
        source.backup(store.con)
        store.init()  # adds tables that an older store does not have
        yield store
    finally:
        store.close()
        source.close()


@dataclass(frozen=True, slots=True)
class Verification:
    question_id: str
    decision: TrustDecision
    lineage: Lineage
    executed: bool
    limits: list[str]


def verify_sql(
    store: HeadwaterStore,
    project_id: str,
    sql: str,
    *,
    title: str = "Query to verify",
    dry_run: bool = True,
    actor: str = "engine",
) -> Verification:
    """Decide the trust state of ``sql``. The judge is not run.

    ``dry_run`` only plans the query. Otherwise it runs, and only the row count is kept.
    The decision is written to ``store``: pass a ``scratch_copy`` to leave no trace.
    """
    evidence = gather_evidence(store, project_id)  # also validates the project
    sql = sql.strip().rstrip(";").strip()
    question_id = query_question_id(project_id, sql)
    question = next((q for q in store.list_questions(project_id) if q["id"] == question_id), None)
    if question is None:
        track_query(store, project_id, title, sql)

    run_eda(store, project_id)
    build_resolve_cards(store, project_id)
    evidence = gather_evidence(store, project_id)
    question = next(q for q in store.list_questions(project_id) if q["id"] == question_id)
    assessment = assess(question, sql, evidence)

    executed = False
    execution = stored_execution(latest_decision(store, question_id), assessment, evidence)
    if assessment.lineage.parse_error is None:  # exactly one SELECT, and nothing else
        result = _run(store, evidence.source_name, question_id, sql, dry_run=dry_run)
        executed = not dry_run
        if result is not None and (executed or result.error):
            execution = ExecutionEvidence(
                ran=result.ok,
                row_count=result.row_count,
                error=result.error,
                sql_hash=assessment.sql_hash,
                snapshot_id=evidence.snapshot_id,
            )
    judge = stored_judge(store, question_id, project_input_fingerprint(store, project_id))
    settled = settle(
        store, question, assessment, evidence, execution=execution, judge=judge, actor=actor
    )
    return Verification(
        question_id, settled.decision, assessment.lineage, executed, evidence.limits
    )


def _run(
    store: HeadwaterStore, source_name: str, question_id: str, sql: str, *, dry_run: bool
) -> ExecutedResult | None:
    if not is_local_source(store, source_name):
        # A warehouse query costs money, so a dry run does not touch the warehouse.
        return None if dry_run else execute_answers(store, source_name, [(question_id, sql)])[
            question_id
        ]
    try:
        con, _ = materialize_source(store, source_name)
    except Exception as exc:
        return ExecutedResult(question_id=question_id, sql_text=sql, error=str(exc))
    try:
        # The data is in memory now. The query must not read files or reach the network.
        con.execute("SET enable_external_access = false")
        con.execute("SET lock_configuration = true")
        return execute_one(con, question_id, f"EXPLAIN {sql}" if dry_run else sql)
    finally:
        con.close()
