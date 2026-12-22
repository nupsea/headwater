"""The benchmark cases: known defects (X), clean controls (C), and extra probes (P)."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, replace
from typing import Any, Literal

from bench import defects
from bench.datasets import CLINIC_PRIORITIES, Dataset, group_mean, group_sum
from headwater.trust import DEFAULT_POLICY, TrustPolicy

Claim = tuple[str, str, str, Any]  # table, column, claim type, value
Truth = Callable[[Dataset], dict[Any, float]]


@dataclass(frozen=True)
class Case:
    """One question on one dataset, and the state it must get.

    A defect case also has a clean twin: the same question without the defect. The twin
    must certify. If it does not, the case proves nothing and counts as failed.
    """

    id: str
    title: str
    dataset: str
    kind: Literal["defect", "clean", "probe"]
    expected: Literal["not certified", "demoted", "certified"]
    contract: str | None = None  # the check that must catch the defect
    sql: str | None = None  # user SQL; None means the template question below
    ask: str = ""  # what the user wants to know with that SQL; never names the defect
    question: str = "which-segment"
    twin_ask: str = ""
    twin_sql: str | None = None  # clean SQL, for cases where the SQL is the defect
    mutate: defects.Mutation | None = None
    after_certify: bool = False  # certify first, then mutate, ingest again, recompute
    base_claims: tuple[Claim, ...] = ()  # present in the clean twin too
    claims: tuple[Claim, ...] = ()  # the defect itself
    policy: TrustPolicy = DEFAULT_POLICY
    snapshot_age_days: int = 0
    truth: Truth | None = None


O_C = ("customer_id", "customers", "customer_id")
REVENUE = "What is the total revenue per customer region?"
REVENUE_BY_REGION = (
    "SELECT c.region, SUM(o.order_amount) AS revenue FROM orders o "
    "JOIN customers c ON o.customer_id = c.customer_id GROUP BY 1"
)
FUEL_BY_TYPE = (
    "SELECT v.vehicle_type, AVG(t.fuel_liters) AS fuel FROM trips t "
    "JOIN vehicles v ON t.vehicle_id = v.vehicle_id GROUP BY 1"
)
QUANTITY_BY_CHANNEL = "SELECT sales_channel, AVG(quantity) AS n FROM orders GROUP BY 1"
WAIT_BY_PRIORITY = "SELECT priority_code, AVG(wait_minutes) AS wait FROM visits GROUP BY 1"
PRIORITY_MEANINGS: Claim = ("visits", "priority_code", "enum_mapping", CLINIC_PRIORITIES)


def _revenue(data: Dataset) -> dict[Any, float]:
    return group_sum(data, "orders", "order_amount", "region", O_C)


def _wait_by_type(data: Dataset) -> dict[Any, float]:
    return group_mean(data, "visits", "wait_minutes", "visit_type")


CASES: list[Case] = [
    Case(
        "X01",
        "Join fan-out: 15% of the customer keys are duplicated",
        "ecommerce",
        "defect",
        "not certified",
        "join_validated",
        sql=REVENUE_BY_REGION,
        ask=REVENUE,
        mutate=defects.duplicate_keys("customers"),
        truth=_revenue,
    ),
    Case(
        "X02",
        "High nulls: 60% of the measure is missing",
        "clinic",
        "defect",
        "not certified",
        "structural_integrity",
        mutate=defects.null_out("visits", "wait_minutes", 0.60),
        truth=_wait_by_type,
    ),
    Case(
        "X03",
        "Elevated nulls: 30% of the measure is missing",
        "fleet",
        "defect",
        "not certified",
        "no_misleading",
        sql=FUEL_BY_TYPE,
        ask="What is the average fuel use per vehicle type?",
        mutate=defects.null_out("trips", "fuel_liters", 0.30),
    ),
    Case(
        "X04",
        "Unmapped codes: a category becomes A1..A4",
        "clinic",
        "defect",
        "not certified",
        "no_misleading",
        mutate=defects.to_codes("visits", "visit_type"),
        truth=_wait_by_type,
    ),
    Case(
        "X05",
        "Empty table: every trip is deleted",
        "fleet",
        "defect",
        "not certified",
        "no_misleading",
        sql="SELECT AVG(delay_minutes) AS delay FROM trips",  # still returns one row
        ask="What is the average trip delay?",
        mutate=defects.empty_table("trips"),
    ),
    Case(
        "X06",
        "Conflicting definition: two accepted meanings for one column",
        "ecommerce",
        "defect",
        "not certified",
        "definition_consistent",
        sql=REVENUE_BY_REGION,
        ask=REVENUE,
        claims=(
            ("orders", "order_amount", "definition", "Gross amount, tax included"),
            ("orders", "order_amount", "definition", "Net amount after returns"),
        ),
        truth=_revenue,
    ),
    Case(
        "X07",
        "Drift after certify: 60% of the measure goes missing",
        "clinic",
        "defect",
        "demoted",
        "structural_integrity",
        mutate=defects.null_out("visits", "wait_minutes", 0.60),
        after_certify=True,
        truth=_wait_by_type,
    ),
    Case(
        "X08",
        "Vocabulary drift after certify: a code nobody has defined appears",
        "clinic",
        "defect",
        "demoted",
        "definition_consistent",
        sql=WAIT_BY_PRIORITY,
        ask="What is the average wait per priority?",
        base_claims=(PRIORITY_MEANINGS,),
        mutate=defects.new_code("visits", "priority_code", "P9"),
        after_certify=True,
        truth=lambda d: group_mean(d, "visits", "wait_minutes", "priority_code"),
    ),
    Case(
        "X09",
        "Join on the wrong key: depot name instead of driver",
        "fleet",
        "defect",
        "not certified",
        "join_validated",
        sql=(
            "SELECT v.depot, AVG(d.safety_rating) AS rating FROM vehicles v "
            "JOIN drivers d ON v.depot = d.home_depot GROUP BY 1"
        ),
        ask="What is the average driver safety rating per vehicle depot?",
        twin_ask="What is the average trip delay per driver home depot?",
        twin_sql=(
            "SELECT d.home_depot, AVG(t.delay_minutes) AS delay FROM trips t "
            "JOIN drivers d ON t.driver_id = d.driver_id GROUP BY 1"
        ),
        truth=lambda d: group_mean(
            d, "trips", "delay_minutes", "home_depot", ("driver_id", "drivers", "driver_id")
        ),
    ),
    Case(
        "X10",
        "Sum of an identifier",
        "ecommerce",
        "defect",
        "not certified",
        "no_misleading",
        sql="SELECT sales_channel, SUM(customer_id) AS n FROM orders GROUP BY 1",
        ask="How many customers buy through each sales channel?",
        twin_sql=QUANTITY_BY_CHANNEL,
        twin_ask="What is the average quantity per sales channel?",
        truth=lambda d: group_mean(d, "orders", "quantity", "sales_channel"),
    ),
    Case(
        "X11",
        "SQL the parser cannot resolve: an unknown function",
        "ecommerce",
        "defect",
        "not certified",
        "lineage_known",
        sql="SELECT sales_channel, AVG(even(quantity)) AS n FROM orders GROUP BY 1",
        ask="What is the average quantity per sales channel, rounded up to even?",
        twin_sql=QUANTITY_BY_CHANNEL,
        twin_ask="What is the average quantity per sales channel?",
        truth=lambda d: group_mean(d, "orders", "quantity", "sales_channel"),
    ),
    Case(
        "X12",
        "Stale snapshot: 3 days old, the policy allows 1",
        "ecommerce",
        "defect",
        "not certified",
        "snapshot_fresh",
        sql=REVENUE_BY_REGION,
        ask=REVENUE,
        policy=replace(DEFAULT_POLICY, max_snapshot_age_days=1),
        snapshot_age_days=3,
        truth=_revenue,
    ),
    Case(
        "C01",
        "Clean data, template question",
        "clinic",
        "clean",
        "certified",
        truth=_wait_by_type,
    ),
    Case(
        "C02",
        "Clean data, user SQL with a valid join",
        "fleet",
        "clean",
        "certified",
        sql=FUEL_BY_TYPE,
        ask="What is the average fuel use per vehicle type?",
        truth=lambda d: group_mean(
            d, "trips", "fuel_liters", "vehicle_type", ("vehicle_id", "vehicles", "vehicle_id")
        ),
    ),
    Case(
        "C03",
        "Benign change after certify: 5% more rows like the others",
        "ecommerce",
        "clean",
        "certified",
        sql=REVENUE_BY_REGION,
        ask=REVENUE,
        mutate=defects.append_similar("orders", "order_id"),
        after_certify=True,
        truth=_revenue,
    ),
    Case(
        "C04",
        "No change after certify: recompute only",
        "clinic",
        "clean",
        "certified",
        after_certify=True,
        truth=_wait_by_type,
    ),
    Case(
        "P01",
        "Fan-out that appears after certify",
        "ecommerce",
        "probe",
        "demoted",
        "join_validated",
        sql=REVENUE_BY_REGION,
        ask=REVENUE,
        mutate=defects.duplicate_keys("customers"),
        after_certify=True,
        truth=_revenue,
    ),
    Case(
        "P02",
        "Double counting: a customer-side column summed over the join to orders",
        "ecommerce",
        "probe",
        "not certified",
        "no_misleading",
        sql=(
            "SELECT c.region, SUM(c.is_loyalty_member) AS members FROM orders o "
            "JOIN customers c ON o.customer_id = c.customer_id GROUP BY 1"
        ),
        ask="How many loyalty members does each region have?",
        twin_sql=REVENUE_BY_REGION,
        twin_ask=REVENUE,
        truth=_revenue,
    ),
    Case(
        "P03",
        "Orphaned keys after certify: 60% of the customer ids match no customer",
        "ecommerce",
        "probe",
        "demoted",
        "join_validated",
        sql=REVENUE_BY_REGION,
        ask=REVENUE,
        mutate=defects.orphan_keys("orders", "customer_id"),
        after_certify=True,
        truth=_revenue,
    ),
]
