"""The MCP server, called by a real in-process client."""

from __future__ import annotations

import asyncio
import hashlib
import sqlite3
from pathlib import Path
from typing import Any

import pytest
from mcp import Client

import headwater.services.h2_verify as h2_verify
from bench import defects
from bench.cases import CASES, FUEL_BY_TYPE, Case
from bench.datasets import GENERATORS, Dataset, Table, clinic_events, ecommerce, fleet
from bench.harness import PROJECT, ApprovingJudge, _certify, _project, run_case
from headwater.mcp.server import build_server
from headwater.services.h2_pipeline import get_project_state
from headwater.services.h2_source import discover_and_persist

SQL_CASES = [c for c in CASES if c.sql and not c.after_certify and not c.claims and c.id != "X12"]


def call(db: Path, tool: str, *, record: bool = False, **args: Any) -> dict[str, Any]:
    async def go():
        async with Client(build_server(db, record=record)) as client:
            return await client.call_tool(tool, {"project_id": PROJECT, **args})

    result = asyncio.run(go())
    if result.is_error:
        raise RuntimeError(result.content[0].text)  # type: ignore[union-attr]
    assert result.structured_content is not None
    return result.structured_content


def project(data: Dataset, sql: str | None = None):
    case = Case("T", "t", "ecommerce", "clean", "certified")
    return _project(case, data, sql, "A question")


def content_hash(db: Path) -> str:
    con = sqlite3.connect(db)
    try:
        return hashlib.sha256("\n".join(con.iterdump()).encode()).hexdigest()
    finally:
        con.close()


def test_the_server_lists_three_read_only_tools(tmp_path):
    async def go(record: bool):
        async with Client(build_server(tmp_path / "x.db", record=record)) as client:
            return {t.name: t for t in (await client.list_tools()).tools}

    tools = asyncio.run(go(False))
    assert set(tools) == {"get_context", "certification_status", "verify_query"}
    assert all(t.annotations and t.annotations.read_only_hint for t in tools.values())
    annotations = asyncio.run(go(True))["verify_query"].annotations
    assert annotations and not annotations.read_only_hint


@pytest.mark.parametrize("case", SQL_CASES, ids=lambda c: c.id)
def test_same_checks_as_the_benchmark(case):
    """An agent gets what the app says about the same SQL on the same data."""
    expected = run_case(case)
    data = GENERATORS[case.dataset]({"ecommerce": 7, "fleet": 21}[case.dataset])
    if case.mutate:
        data = case.mutate(data)
    with project(data) as (_, _, path):
        got = call(path.parent / "h2_metadata.db", "verify_query", sql=case.sql, dry_run=False)
    assert [c["name"] for c in got["checks"] if c["status"] != "pass"] == expected.not_passed
    # The judge does not run here, so a clean query waits for it.
    assert got["trust"]["state"] == "draft"
    if expected.state == "certified":
        assert [f["check"] for f in got["findings"]] == ["judge"]
    else:
        assert case.contract in {f["check"] for f in got["findings"]}
        assert all(f["reason"] and f["fix"] for f in got["findings"])


def test_nothing_is_written_unless_recording():
    with project(fleet(1)) as (store, _, path):
        db = path.parent / "h2_metadata.db"
        before = content_hash(db)
        call(db, "get_context")
        call(db, "certification_status")
        call(db, "verify_query", sql=FUEL_BY_TYPE)
        got = call(db, "verify_query", sql=FUEL_BY_TYPE, dry_run=False)
        assert got["executed"] and got["row_count"] == 4
        assert not got["recorded"] and got["question_id"] is None
        assert content_hash(db) == before

        # Recording needs a run, not only a plan.
        assert not call(db, "verify_query", record=True, sql=FUEL_BY_TYPE)["recorded"]
        assert not call(db, "verify_query", record=True, sql="SELECT x", dry_run=False)["recorded"]
        assert content_hash(db) == before
        got = call(db, "verify_query", record=True, sql=FUEL_BY_TYPE, dry_run=False)
        assert got["recorded"]
        assert got["question_id"] in {q["id"] for q in store.list_questions(PROJECT)}
        rows = store.list_trust_decisions(got["question_id"])
        assert [r["actor"] for r in rows] == ["mcp"]


def test_a_certified_query_is_certified_here_too():
    data = clinic_events()
    sql = "SELECT visit_type, AVG(wait_minutes) AS wait FROM visits GROUP BY 1"
    with project(data, sql) as (store, qid, path):
        db = path.parent / "h2_metadata.db"
        _certify(store, ApprovingJudge(), qid)
        for dry_run in (True, False):
            got = call(db, "verify_query", sql=f" {sql}; ", dry_run=dry_run)
            assert (got["trust"]["state"], got["findings"]) == ("certified", [])
            assert got["question_id"] == qid

        status = call(db, "certification_status")
        ui = get_project_state(store, PROJECT)["trust"]
        assert status["up_to_date"] and status["warning"] is None
        assert {q["question_id"]: q["trust"] for q in status["questions"]} == ui
        one = call(db, "certification_status", question_id=qid)["questions"]
        assert [q["sql"] for q in one] == [sql] and one[0]["history"][0]["state"] == "certified"

        # New data: the old state must not look current, and the same SQL is checked again.
        defects.null_out("visits", "wait_minutes", 0.6)(data).write(path)
        discover_and_persist(str(path), store=store, source_type="duckdb", name=data.name)
        status = call(db, "certification_status")
        assert not status["up_to_date"] and "Do not rely" in status["warning"]
        assert call(db, "verify_query", sql=sql, dry_run=False)["trust"]["state"] == "demoted"


def test_no_value_of_a_sensitive_column_in_any_response():
    secret = "ada@example.com"
    shop = ecommerce(1)
    rows = [(i, secret, "Ada Lovelace", f"K{i % 3}", 1.0) for i in range(200)]
    people = Table(
        (
            ("person_id", "INTEGER"),
            ("contact", "VARCHAR"),  # only its values show that it is an e-mail
            ("full_name", "VARCHAR"),
            ("name_code", "VARCHAR"),
            ("amount", "DOUBLE"),
        ),
        tuple(rows),
    )
    data = Dataset(shop.name, shop.goal, {**shop.tables, "people": people}, shop.rels)
    queries = [
        "SELECT contact, full_name, AVG(amount) FROM people GROUP BY 1, 2",
        "SELECT name_code, AVG(amount) FROM people GROUP BY 1",
        # The database error quotes the value it could not convert.
        "SELECT AVG(CAST(contact AS INTEGER)) FROM people",
        "SELECT AVG(CAST(full_name AS INTEGER)) FROM people",
    ]
    with project(data) as (store, _, path):
        store.upsert_semantic_claim(
            "c",
            project_id=PROJECT,
            source_name=data.name,
            scope_type="column",
            table_name="people",
            column_name="name_code",
            claim_type="enum_mapping",
            claim={"value": {"K0": "zero"}},
            status="accepted",
        )
        db = path.parent / "h2_metadata.db"
        replies = [call(db, "get_context")]
        replies += [call(db, "verify_query", sql=q, dry_run=False) for q in queries]
        # A value the SQL itself compares a sensitive column with.
        recorded = [*queries[:2], f"SELECT AVG(amount) FROM people WHERE contact = '{secret}'"]
        for q in recorded:
            call(db, "verify_query", record=True, sql=q, dry_run=False)
        replies.append(call(db, "certification_status"))
    text = str(replies)
    assert "full_name" in text and "Conversion Error" in text
    assert "contact = '***'" in text  # the recorded SQL is shown, without the value
    assert any(f["check"] == "definition_consistent" for f in replies[2]["findings"])
    for value in (secret, "Ada", "K1", "K2"):
        assert value not in text


@pytest.mark.parametrize(
    "sql",
    [
        "DROP TABLE orders",
        "SELECT 1; DROP TABLE orders",
        "COPY orders TO '{out}'",
        "COPY (SELECT * FROM orders) TO '{out}'",
        "ATTACH '{out}' AS x",
        "SELECT * FROM read_csv('{secret}')",
        "SELECT * FROM '{secret}'",
        "SELECT content FROM read_text('{secret}')",
        "SET enable_external_access = true",
        "INSTALL httpfs",
    ],
)
@pytest.mark.parametrize("dry_run", [True, False])
def test_a_query_cannot_touch_anything_else(tmp_path, sql, dry_run):
    secret, out = tmp_path / "secret.csv", tmp_path / "out.db"
    secret.write_text("a,b\n1,2\n")
    with project(ecommerce(1)) as (_, _, path):
        got = call(
            path.parent / "h2_metadata.db",
            "verify_query",
            sql=sql.format(secret=secret, out=out),
            dry_run=dry_run,
        )
    assert got["trust"]["state"] == "draft"
    assert got["row_count"] is None
    assert not out.exists()


def test_errors_help_the_agent(tmp_path):
    with project(ecommerce(1)) as (_, _, path):
        db = path.parent / "h2_metadata.db"
        with pytest.raises(RuntimeError, match="Known projects: bench"):
            call(db, "get_context", project_id="nope")
        with pytest.raises(RuntimeError, match="Unknown question"):
            call(db, "certification_status", question_id="nope")
        with pytest.raises(RuntimeError, match="empty"):
            call(db, "verify_query", sql="  ")
    with pytest.raises(RuntimeError, match="No Headwater store"):
        call(tmp_path / "missing.db", "get_context")
    assert not (tmp_path / "missing.db").exists()


def test_context_describes_the_project():
    with project(ecommerce(1)) as (_, _, path):
        got = call(path.parent / "h2_metadata.db", "get_context")
    assert got["goal"].startswith("Understand revenue")
    assert {t["name"] for t in got["tables"]} == {"customers", "orders", "products"}
    assert "orders.customer_id = customers.customer_id" in {
        r["join"] for r in got["relationships"]
    }
    columns = {c["name"]: c for t in got["tables"] for c in t["columns"]}
    assert "north" in columns["region"]["profile"]["common_values"]
    assert columns["order_id"]["profile"]["values_hidden"]
    assert "does not mean the answer is true" in got["badge_definition"]


def test_recording_runs_the_query_once(monkeypatch):
    runs: list[str] = []
    count_rows = h2_verify.count_rows
    monkeypatch.setattr(
        h2_verify, "count_rows", lambda *a, **k: runs.append(a[3]) or count_rows(*a, **k)
    )
    with project(fleet(1)) as (store, _, path):
        got = call(
            path.parent / "h2_metadata.db",
            "verify_query",
            record=True,
            sql=FUEL_BY_TYPE,
            dry_run=False,
        )
        assert got["recorded"] and got["row_count"] == 4
        assert len(runs) == 1
        [decision] = store.list_trust_decisions(got["question_id"])
        assert decision["actor"] == "mcp"


def test_a_large_result_is_counted_up_to_a_limit(monkeypatch):
    monkeypatch.setattr(h2_verify, "MAX_ROWS_COUNTED", 3)
    with project(ecommerce(1)) as (_, _, path):
        db = path.parent / "h2_metadata.db"
        got = call(db, "verify_query", sql="SELECT order_id FROM orders", dry_run=False)
        assert (got["row_count"], got["row_count_capped"]) == (3, True)
        got = call(db, "verify_query", sql="SELECT order_id FROM orders LIMIT 2", dry_run=False)
        assert (got["row_count"], got["row_count_capped"]) == (2, False)


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT COUNT(*) FROM orders a, orders b, orders c",  # slow to compute
        "SELECT a.order_id FROM orders a, orders b, orders c",  # slow to read
    ],
)
def test_a_slow_query_is_stopped(monkeypatch, sql):
    monkeypatch.setattr(h2_verify, "QUERY_SECONDS", 1)
    monkeypatch.setattr(h2_verify, "MAX_ROWS_COUNTED", 10**15)
    with project(ecommerce(1)) as (_, _, path):
        got = call(path.parent / "h2_metadata.db", "verify_query", sql=sql, dry_run=False)
    assert got["row_count"] is None and got["trust"]["state"] == "draft"
    [stopped] = [f for f in got["findings"] if f["check"] == "execution"]
    assert (
        stopped["severity"] == "blocker" and "Timeout Error: stopped after 1 s" in stopped["reason"]
    )
