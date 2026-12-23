"""Lineage comes from the SQL. What cannot be traced makes it incomplete."""

from __future__ import annotations

import pytest

from headwater.trust import JoinRef, extract_lineage

CATALOG = {
    "orders": ["id", "customer_id", "amount", "placed_at"],
    "customers": ["id", "region_id", "name"],
    "regions": ["id", "label"],
}
O_C = JoinRef("orders.customer_id", "customers.id")


@pytest.mark.parametrize(
    ("sql", "columns", "joins"),
    [
        ("SELECT amount FROM orders", {"orders.amount"}, ()),
        ("SELECT AMOUNT FROM src.Orders o WHERE O.id > 1", {"orders.amount", "orders.id"}, ()),
        (
            "WITH t AS (SELECT customer_id AS c, SUM(amount) AS s FROM orders GROUP BY 1) "
            "SELECT s FROM t",
            {"orders.customer_id", "orders.amount"},
            (),
        ),
        (
            "SELECT c.name, SUM(o.amount) FROM orders o JOIN customers c "
            "ON o.customer_id = c.id GROUP BY 1",
            {"customers.name", "orders.amount", "orders.customer_id", "customers.id"},
            (O_C,),
        ),
        (
            "SELECT r.label, o.amount FROM orders o JOIN customers c ON o.customer_id = c.id "
            "JOIN regions r ON c.region_id = r.id",
            {
                "regions.label",
                "orders.amount",
                "orders.customer_id",
                "customers.id",
                "customers.region_id",
                "regions.id",
            },
            (O_C, JoinRef("customers.region_id", "regions.id")),
        ),
        ("SELECT * FROM regions", {"regions.id", "regions.label"}, ()),
        ("FROM regions", {"regions.id", "regions.label"}, ()),
        (
            "SELECT m FROM (SELECT MAX(amount) AS m FROM orders) x",
            {"orders.amount"},
            (),
        ),
        (
            "SELECT id, ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY placed_at) "
            "FROM orders",
            {"orders.id", "orders.customer_id", "orders.placed_at"},
            (),
        ),
        # An old-style join, and a join through a CTE, are still joins.
        (
            "SELECT o.amount FROM orders o, customers c WHERE o.customer_id = c.id",
            {"orders.amount", "orders.customer_id", "customers.id"},
            (O_C,),
        ),
        (
            "WITH t AS (SELECT customer_id AS c FROM orders) "
            "SELECT customers.name FROM t JOIN customers ON t.c = customers.id",
            {"orders.customer_id", "customers.name", "customers.id"},
            (O_C,),
        ),
        (
            "SELECT date_trunc('month', placed_at) AS period, COUNT(*) FROM orders "
            "GROUP BY period ORDER BY period",
            {"orders.placed_at"},
            (),
        ),
    ],
)
def test_resolves(sql, columns, joins):
    got = extract_lineage(sql, CATALOG)
    assert got.complete, got
    assert got.columns == columns
    assert got.joins == joins


@pytest.mark.parametrize(
    "sql",
    [
        "SELEC amount FROM orders",
        "SELECT 1; SELECT 2",
        "DELETE FROM orders",
        "SELECT nope FROM orders",
        "SELECT amount FROM missing",
        "SELECT * FROM read_csv('x.csv')",
        "SELECT mystery(amount) FROM orders",
        "SELECT COUNT(*) FROM orders",  # reads no column, so nothing can be checked
        "SELECT o.amount FROM orders o CROSS JOIN customers c",
        "SELECT o.amount FROM orders o JOIN customers c ON o.id > c.id",
        "SELECT o.amount FROM orders o JOIN customers c ON lower(c.name) = o.id",
        "SELECT o.amount FROM orders o JOIN customers c ON o.customer_id = c.id OR c.id = 1",
        "",
    ],
)
def test_incomplete(sql):
    assert not extract_lineage(sql, CATALOG).complete


def test_warehouse_names_are_schema_qualified():
    got = extract_lineage('SELECT t.a FROM "data"."t"', {"data.t": ["a"]})
    assert got.complete
    assert got.columns == {"data.t.a"}


def test_aggregates_and_join_only_columns():
    got = extract_lineage(
        "SELECT c.name, SUM(CAST(o.id AS DOUBLE)), COUNT(DISTINCT o.customer_id), "
        "SUM(CASE WHEN o.placed_at IS NULL THEN 1 END) "
        "FROM orders o JOIN customers c ON o.customer_id = c.id GROUP BY 1",
        CATALOG,
    )
    assert set(got.aggregates) == {("SUM", "orders.id"), ("COUNT", "orders.customer_id")}
    # customer_id is also counted, so only the other side is purely a key.
    assert got.join_only == {"customers.id"}


@pytest.mark.parametrize(
    ("sql", "direct"),
    [
        ("SELECT SUM(o.amount) FROM orders o JOIN customers c ON o.customer_id = c.id", True),
        (
            "WITH c AS (SELECT * FROM customers) "
            "SELECT SUM(o.amount) FROM orders o JOIN c ON o.customer_id = c.id",
            True,
        ),
        # Grouping first is the correct way to avoid counting rows twice.
        (
            "WITH t AS (SELECT customer_id, SUM(amount) AS s FROM orders GROUP BY 1) "
            "SELECT AVG(c.region_id) FROM t JOIN customers c ON t.customer_id = c.id",
            False,
        ),
        (
            "SELECT SUM(o.amount) FROM orders o "
            "JOIN (SELECT DISTINCT id FROM customers) c ON o.customer_id = c.id",
            False,
        ),
    ],
)
def test_only_joins_of_whole_tables_can_repeat_rows(sql, direct):
    got = extract_lineage(sql, CATALOG)
    assert got.complete and got.joins == (O_C,)
    assert [s.joins for s in got.selects] == ([(O_C,)] if direct else [])
