"""Headwater 2 answer execution — closing the data loop.

Generated answer SQL (from ``h2_answer``) is only worth anything once it runs.
This module rebuilds a project's source into a DuckDB analytical store and
executes the answer SQL, returning real result rows plus a statistical summary
that downstream certification (and the LLM judge) consume as evidence.

Invariants honored here:
  - I-1: DuckDB holds analytical data only; metadata stays in SQLite.  The
    analytical store is rebuilt fresh, in-memory, per request — no single-writer
    lock contention, no stale data.  This also realizes the "refresh from the
    beginning" contract: every execution reflects the current source.
  - I-2: data flows Polars <-> DuckDB via Arrow; no Pandas, no CSV intermediary.
  - I-3: the raw result rows returned here are for the UI/executor only.  The
    ``stats`` summary is the I-3-safe artifact the LLM judge consumes; raw rows
    are never handed to an LLM.
"""

from __future__ import annotations

import contextlib
import re
import threading
from dataclasses import dataclass, field
from typing import Any

import duckdb
import polars as pl
from sqlglot import exp, parse_one
from sqlglot.errors import SqlglotError

from headwater.connectors.registry import get_connector
from headwater.core.models import SourceConfig
from headwater.core.store import HeadwaterStore
from headwater.executor.duckdb_backend import DuckDBBackend

# Source types whose data can be materialized locally for execution.  Warehouse
# connectors (postgres/mysql/snowflake/redshift) do pushdown profiling only and
# raise NotImplementedError from load_to_duckdb.
_MATERIALIZABLE = frozenset({"json", "csv", "duckdb", "sqlite", "parquet"})

# Cap rows returned to the UI.  Stats are still computed over the full result.
_MAX_PREVIEW_ROWS = 500


@dataclass(slots=True)
class ExecutedResult:
    """Outcome of executing one answer's SQL against the analytical store."""

    question_id: str
    sql_text: str | None
    columns: list[str] = field(default_factory=list)
    rows: list[dict[str, Any]] = field(default_factory=list)  # capped preview
    row_count: int = 0
    truncated: bool = False
    stats: dict[str, Any] = field(default_factory=dict)
    error: str | None = None

    @property
    def ok(self) -> bool:
        return self.error is None


def _schema_name(source_name: str) -> str:
    # Mirror the transform used by h2_source.discover_and_persist so the
    # schema/table names match what discovery recorded.
    return source_name.replace("-", "_").replace(".", "_")


def materialize_source(
    store: HeadwaterStore, source_name: str
) -> tuple[duckdb.DuckDBPyConnection, str]:
    """Rebuild a source's tables into a fresh in-memory DuckDB.

    Returns ``(con, schema)`` with the default schema set so unqualified table
    names in answer SQL resolve.  Caller owns the connection and must close it.

    Raises ValueError for sources whose data cannot be materialized locally.
    """
    src = store.get_source(source_name)
    if src is None:
        raise ValueError(f"Source '{source_name}' not found.")

    src_type = str(src["type"])
    if src_type not in _MATERIALIZABLE:
        raise ValueError(
            f"Source type '{src_type}' cannot be executed locally yet — "
            "execution supports file/embedded sources "
            "(json, csv, duckdb, sqlite, parquet)."
        )

    config = SourceConfig(
        name=src["name"],
        type=src_type,  # type: ignore[arg-type]
        path=src.get("path"),
        uri=src.get("uri"),
        mode="generate",
    )
    connector = get_connector(config.type)
    connector.connect(config)

    con = duckdb.connect(":memory:")
    schema = _schema_name(source_name)
    try:
        connector.load_to_duckdb(con, schema)
        # Answer SQL references bare table names (e.g. "events"); set the default
        # schema so those resolve against the loaded tables.
        con.execute(f'USE "{schema}"')
    except Exception:
        con.close()
        raise
    finally:
        close = getattr(connector, "close", None)
        if callable(close):
            with contextlib.suppress(Exception):
                close()
    return con, schema


def execute_one(
    con: duckdb.DuckDBPyConnection,
    question_id: str,
    sql_text: str | None,
) -> ExecutedResult:
    """Execute a single answer's SQL on an already-materialized connection."""
    if not sql_text:
        return ExecutedResult(question_id=question_id, sql_text=sql_text)

    backend = DuckDBBackend(con)
    try:
        df = backend.execute(sql_text)
    except Exception as exc:  # surfaced to the UI as a non-certifiable result
        return ExecutedResult(
            question_id=question_id, sql_text=sql_text, error=str(exc)
        )
    return _result_from_frame(question_id, sql_text, df)


def _result_from_frame(
    question_id: str, sql_text: str, df: pl.DataFrame
) -> ExecutedResult:
    row_count = df.height
    truncated = row_count > _MAX_PREVIEW_ROWS
    preview = df.head(_MAX_PREVIEW_ROWS)
    return ExecutedResult(
        question_id=question_id,
        sql_text=sql_text,
        columns=list(df.columns),
        rows=_records(preview),
        row_count=row_count,
        truncated=truncated,
        stats=result_stats(df),
    )


# ── Warehouse pushdown (read-only, no local copy) ─────────────────────────────


def _is_warehouse(src: dict[str, Any]) -> bool:
    return str(src["type"]) not in _MATERIALIZABLE


def _warehouse_connector(src: dict[str, Any]):
    """Connect a warehouse source's connector, requiring read-only execution."""
    config = SourceConfig(
        name=src["name"],
        type=str(src["type"]),  # type: ignore[arg-type]
        path=src.get("path"),
        uri=src.get("uri"),
        mode="generate",
    )
    connector = get_connector(config.type)
    if not callable(getattr(connector, "execute_readonly", None)):
        raise ValueError(
            f"Source type '{config.type}' does not support querying."
        )
    connector.connect(config)
    return connector


def _close_quietly(connector: Any) -> None:
    close = getattr(connector, "close", None)
    if callable(close):
        with contextlib.suppress(Exception):
            close()


def _execute_pushdown_one(
    connector: Any, question_id: str, sql_text: str | None
) -> ExecutedResult:
    """Run one SELECT on the warehouse and shape the result like a local run."""
    if not sql_text:
        return ExecutedResult(question_id=question_id, sql_text=sql_text)
    try:
        arrow_table = connector.execute_readonly(sql_text)
    except Exception as exc:  # surfaced to the UI as a non-certifiable result
        from headwater.core.redaction import redact_secrets

        return ExecutedResult(
            question_id=question_id,
            sql_text=sql_text,
            error=redact_secrets(str(exc)) or exc.__class__.__name__,
        )
    df = pl.from_arrow(arrow_table)
    if isinstance(df, pl.Series):  # single-column arrow input edge case
        df = df.to_frame()
    return _result_from_frame(question_id, sql_text, df)


def query_source(
    store: HeadwaterStore, source_name: str, sql_text: str
) -> ExecutedResult:
    """Run one ad-hoc read-only query against a source, wherever it lives.

    Embedded/file sources are materialized into in-memory DuckDB (all tables,
    so joins work).  Warehouse sources (postgres/mysql/snowflake/redshift) push
    the SELECT down over the connector's ``execute_readonly`` — nothing is
    copied locally beyond the result rows.
    """
    src = store.get_source(source_name)
    if src is None:
        raise ValueError(f"Source '{source_name}' not found.")

    if not _is_warehouse(src):
        con, _ = materialize_source(store, source_name)
        try:
            return execute_one(con, "adhoc", sql_text)
        finally:
            con.close()

    try:
        connector = _warehouse_connector(src)
    except Exception as exc:
        # An unreachable warehouse is a result the console shows inline, not
        # a 500 that throws the analyst out of their flow.
        return _all_failed([("adhoc", sql_text)], exc)["adhoc"]
    try:
        return _execute_pushdown_one(connector, "adhoc", sql_text)
    finally:
        _close_quietly(connector)


def count_rows(
    store: HeadwaterStore,
    source_name: str,
    question_id: str,
    sql: str,
    *,
    max_rows: int,
    seconds: int,
    dry_run: bool = False,
) -> ExecutedResult | None:
    """Run SQL that someone outside the app wrote, keeping only how many rows it returns.

    Counting stops after ``max_rows`` (``truncated`` is then set) and the query stops
    after about ``seconds``. A local source runs with file and network access turned
    off. ``dry_run`` only plans the query, and returns None for a warehouse: a
    warehouse query costs money, so a dry run does not touch it.
    """
    src = store.get_source(source_name)
    if src is None:
        raise ValueError(f"Source '{source_name}' not found.")
    if _is_warehouse(src):
        if dry_run:
            return None
        return _count_on_warehouse(src, question_id, sql, max_rows, seconds)
    try:
        con, _ = materialize_source(store, source_name)
    except Exception as exc:
        return _all_failed([(question_id, sql)], exc)[question_id]
    try:
        # The data is in memory now. The query must not read files or reach the network.
        con.execute("SET enable_external_access = false")
        con.execute("SET lock_configuration = true")
        if dry_run:
            return execute_one(con, question_id, f"EXPLAIN {sql}")
        return _count_locally(con, question_id, sql, max_rows, seconds)
    finally:
        con.close()


def _count_locally(
    con: duckdb.DuckDBPyConnection, question_id: str, sql: str, max_rows: int, seconds: int
) -> ExecutedResult:
    # Batch by batch, so a large result is never held in memory.
    timer = threading.Timer(seconds, con.interrupt)
    timer.start()
    count = 0
    try:
        for batch in con.execute(sql).to_arrow_reader(10_000):
            count += batch.num_rows
            if count > max_rows:
                break
    except duckdb.InterruptException:
        return ExecutedResult(question_id, sql, error=_too_slow(seconds))
    except Exception as exc:
        if not timer.is_alive():  # interrupted while the rows were being read
            return ExecutedResult(question_id, sql, error=_too_slow(seconds))
        return ExecutedResult(question_id, sql, error=str(exc))
    finally:
        timer.cancel()
    return ExecutedResult(
        question_id, sql, row_count=min(count, max_rows), truncated=count > max_rows
    )


def _count_on_warehouse(
    src: dict[str, Any], question_id: str, sql: str, max_rows: int, seconds: int
) -> ExecutedResult:
    try:
        connector = _warehouse_connector(src)
    except Exception as exc:
        return _all_failed([(question_id, sql)], exc)[question_id]
    try:
        set_timeout = getattr(connector, "set_statement_timeout", None)
        if callable(set_timeout):
            set_timeout(seconds)
        table = connector.execute_readonly(_with_row_limit(sql, max_rows + 1))
    except Exception as exc:
        from headwater.core.redaction import redact_secrets

        error = redact_secrets(str(exc)) or exc.__class__.__name__
        return ExecutedResult(question_id, sql, error=error)
    finally:
        _close_quietly(connector)
    count = int(table.num_rows)
    return ExecutedResult(
        question_id, sql, row_count=min(count, max_rows), truncated=count > max_rows
    )


def _with_row_limit(sql: str, limit: int) -> str:
    """``sql`` returning at most ``limit`` rows.

    A LIMIT is added at the end rather than around a subquery, which some warehouses
    refuse when two result columns share a name. Only a query with a larger LIMIT of
    its own is wrapped. Newlines, because ``sql`` may end in a comment.
    """
    try:
        own = parse_one(sql, dialect="duckdb").args.get("limit")
    except SqlglotError:
        own = None  # still send a LIMIT: a wrong guess only fails the query
    if own is None:
        return f"{sql}\nLIMIT {limit}"
    value = own.expression
    if isinstance(value, exp.Literal) and value.is_int and int(value.name) <= limit:
        return sql
    return f"SELECT * FROM (\n{sql}\n) AS headwater_limited LIMIT {limit}"


def _too_slow(seconds: int) -> str:
    return f"Timeout Error: stopped after {seconds} s. Make the query cheaper, or aggregate first."


def execute_answers(
    store: HeadwaterStore,
    source_name: str,
    items: list[tuple[str, str | None]],
) -> dict[str, ExecutedResult]:
    """Execute many (question_id, sql) pairs against one source connection.

    Embedded sources are materialized once locally; warehouse sources keep one
    live connection and push every SELECT down.  Failures land in each
    question's result — a bad query, an unreachable warehouse, or a missing
    file degrades the ANSWERS (doubtful, with the reason), never the pipeline:
    a recompute must complete and tell the truth, not 500.
    """
    src = store.get_source(source_name)
    if src is None:
        raise ValueError(f"Source '{source_name}' not found.")

    results: dict[str, ExecutedResult] = {}
    if _is_warehouse(src):
        try:
            connector = _warehouse_connector(src)
        except Exception as exc:
            return _all_failed(items, exc)
        try:
            for question_id, sql_text in items:
                results[question_id] = _execute_pushdown_one(
                    connector, question_id, sql_text
                )
        finally:
            _close_quietly(connector)
        return results

    con: duckdb.DuckDBPyConnection | None = None
    try:
        con, _ = materialize_source(store, source_name)
    except Exception as exc:
        return _all_failed(items, exc)
    try:
        for question_id, sql_text in items:
            results[question_id] = execute_one(con, question_id, sql_text)
    finally:
        con.close()
    return results


def _all_failed(
    items: list[tuple[str, str | None]], exc: Exception
) -> dict[str, ExecutedResult]:
    """Source-level failure (connect/materialize): every answer carries it."""
    from headwater.core.redaction import redact_secrets

    reason = redact_secrets(str(exc)) or exc.__class__.__name__
    return {
        qid: ExecutedResult(question_id=qid, sql_text=sql, error=reason)
        for qid, sql in items
    }


_SAFE_IDENT = re.compile(r"[A-Za-z0-9_ ]+")
# Warehouse tables are schema-qualified ("schema.table" / "db.schema.table").
_SAFE_TABLE = re.compile(r"[A-Za-z0-9_ ]+(\.[A-Za-z0-9_ ]+){0,2}")


def _quoted_table(table: str) -> str:
    return ".".join(f'"{part}"' for part in table.split("."))


def sample_text_columns(
    store: HeadwaterStore,
    source_name: str,
    columns: list[tuple[str, str]],
    *,
    per_column: int = 8,
    persist: bool = True,
) -> dict[str, list[str]]:
    """Return up to ``per_column`` distinct non-null string samples per column.

    Best-effort fallback for when the profile holds no sample values (e.g. a
    high-cardinality text column).  Embedded sources are materialized ONCE and
    sampled locally; warehouse sources push a bounded DISTINCT … LIMIT query
    down per column.  Returns ``{"table.column": [values...]}``.  Any failure
    yields no samples for that column (never raises).

    With ``persist`` (default), the samples are written back into each column's
    profile (``sample_values``) so the cost is one-time — later reads find them
    in metadata, and the catalog can show them.
    """
    items = [
        (t, c)
        for (t, c) in columns
        if _SAFE_TABLE.fullmatch(t) and _SAFE_IDENT.fullmatch(c)
    ]
    if not items:
        return {}

    src = store.get_source(source_name)
    if src is None:
        return {}

    out: dict[str, list[str]] = {}
    if _is_warehouse(src):
        try:
            connector = _warehouse_connector(src)
        except Exception:
            return {}
        try:
            for table, column in items:
                with contextlib.suppress(Exception):
                    sql = (
                        f'SELECT DISTINCT CAST("{column}" AS VARCHAR) AS v '
                        f'FROM {_quoted_table(table)} WHERE "{column}" IS NOT NULL '
                        f"LIMIT {int(per_column)}"
                    )
                    tbl = connector.execute_readonly(sql)
                    # First column regardless of how the driver cases the alias.
                    vals = [
                        str(v) for v in tbl.column(0).to_pylist() if v is not None
                    ]
                    if vals:
                        out[f"{table}.{column}"] = vals
        finally:
            _close_quietly(connector)
    else:
        con: duckdb.DuckDBPyConnection | None = None
        try:
            con, _ = materialize_source(store, source_name)
        except Exception:
            return {}
        try:
            for table, column in items:
                with contextlib.suppress(Exception):
                    rows = con.execute(
                        f'SELECT DISTINCT CAST("{column}" AS VARCHAR) AS v '
                        f'FROM {_quoted_table(table)} WHERE "{column}" IS NOT NULL '
                        f"LIMIT {int(per_column)}"
                    ).fetchall()
                    vals = [str(r[0]) for r in rows if r and r[0] is not None]
                    if vals:
                        out[f"{table}.{column}"] = vals
        finally:
            con.close()

    if persist and out:
        _persist_sample_values(store, source_name, out)
    return out


def _persist_sample_values(
    store: HeadwaterStore, source_name: str, samples: dict[str, list[str]]
) -> None:
    """Cache sampled values into each column's profile (best-effort, idempotent)."""
    by_key = {
        f"{p['table_name']}.{p['column_name']}": p for p in store.get_profiles(source_name)
    }
    for ref, vals in samples.items():
        p = by_key.get(ref)
        if not p:
            continue
        with contextlib.suppress(Exception):
            profile = dict(p.get("profile") or {})
            profile["sample_values"] = vals
            store.upsert_profile(
                source_name,
                p["table_name"],
                p["column_name"],
                p.get("dtype") or profile.get("dtype") or "",
                profile,
                snapshot_id=p.get("snapshot_id"),
            )


def execute_project_answers(
    store: HeadwaterStore, project_id: str
) -> dict[str, ExecutedResult]:
    """Execute the latest persisted answer artifact for every project question."""
    project = store.get_project(project_id)
    if project is None:
        raise ValueError(f"Project '{project_id}' is not registered.")

    project_sources = store.get_project_sources(project_id)
    if not project_sources:
        raise ValueError(f"Project '{project_id}' has no linked source.")
    source_name = project_sources[0]["source_name"]

    items: list[tuple[str, str | None]] = []
    for question in store.list_questions(project_id):
        artifact = store.get_answer_artifact(f"{question['id']}:answer:latest")
        if artifact is None:
            continue
        items.append((question["id"], artifact.get("sql_text")))

    if not items:
        return {}
    return execute_answers(store, source_name, items)


# ── Statistical summary (I-3-safe evidence) ───────────────────────────────────


def result_stats(df: pl.DataFrame) -> dict[str, Any]:
    """Summarize a result frame for certification evidence and the LLM judge.

    Aggregates only — never raw rows.  Per column: dtype, null/distinct counts,
    and numeric/temporal min-max-mean where applicable.
    """
    columns: dict[str, Any] = {}
    for name in df.columns:
        series = df[name]
        info: dict[str, Any] = {
            "dtype": str(series.dtype),
            "null_count": int(series.null_count()),
        }
        with contextlib.suppress(Exception):
            info["distinct_count"] = int(series.n_unique())
        if series.dtype.is_numeric():
            info["min"] = _scalar(series.min())
            info["max"] = _scalar(series.max())
            info["mean"] = _scalar(series.mean())
        elif series.dtype.is_temporal():
            info["min"] = _scalar(series.min())
            info["max"] = _scalar(series.max())
        columns[name] = info

    return {
        "row_count": df.height,
        "column_count": df.width,
        "columns": columns,
    }


def _records(df: pl.DataFrame) -> list[dict[str, Any]]:
    """Convert a frame to JSON-friendly records (dates/decimals -> str/float)."""
    return [{k: _scalar(v) for k, v in row.items()} for row in df.to_dicts()]


def _scalar(value: Any) -> Any:
    if value is None or isinstance(value, (bool, int, float, str)):
        return value
    # datetime/date/Decimal and any other exotic type -> stable string/float.
    from decimal import Decimal

    if isinstance(value, Decimal):
        return float(value)
    return str(value)
