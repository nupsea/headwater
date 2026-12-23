"""Seeded synthetic datasets. The rows live in Python, so true values never use SQL."""

from __future__ import annotations

import hashlib
import random
from collections import defaultdict
from collections.abc import Callable
from dataclasses import dataclass, replace
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

import duckdb
import polars as pl

Row = tuple[Any, ...]


@dataclass(frozen=True)
class Table:
    columns: tuple[tuple[str, str], ...]  # (name, DuckDB type)
    rows: tuple[Row, ...]

    def index(self, column: str) -> int:
        return [name for name, _ in self.columns].index(column)

    def values(self, column: str) -> list[Any]:
        i = self.index(column)
        return [row[i] for row in self.rows]


@dataclass(frozen=True)
class Dataset:
    name: str
    goal: str
    tables: dict[str, Table]
    rels: tuple[tuple[str, str, str, str], ...]  # from table, column, to table, column

    def with_rows(self, table: str, rows: list[Row] | tuple[Row, ...]) -> Dataset:
        changed = replace(self.tables[table], rows=tuple(rows))
        return replace(self, tables={**self.tables, table: changed})

    def digest(self) -> str:
        return hashlib.sha256(repr(sorted(self.tables.items())).encode()).hexdigest()

    def write(self, path: Path) -> None:
        """Write a fresh DuckDB file."""
        path.unlink(missing_ok=True)
        con = duckdb.connect(str(path))
        try:
            for name, table in self.tables.items():
                ddl = ", ".join(f'"{c}" {t}' for c, t in table.columns)
                con.execute(f'CREATE TABLE "{name}" ({ddl})')
                if table.rows:
                    names = [c for c, _ in table.columns]
                    frame = pl.DataFrame(
                        table.rows, schema=names, orient="row", infer_schema_length=None
                    )
                    con.register("frame", frame.to_arrow())
                    con.execute(f'INSERT INTO "{name}" SELECT * FROM frame')
                    con.unregister("frame")
        finally:
            con.close()


# ── True values ───────────────────────────────────────────────────────────────


def group_mean(
    data: Dataset, table: str, measure: str, by: str, join: tuple[str, str, str] | None = None
) -> dict[Any, float]:
    """Mean of ``measure`` per ``by``. ``join`` = (key here, other table, its key)."""
    return {k: sum(v) / len(v) for k, v in _groups(data, table, measure, by, join).items()}


def group_sum(
    data: Dataset, table: str, measure: str, by: str, join: tuple[str, str, str] | None = None
) -> dict[Any, float]:
    return {k: sum(v) for k, v in _groups(data, table, measure, by, join).items()}


def _groups(
    data: Dataset, table: str, measure: str, by: str, join: tuple[str, str, str] | None
) -> dict[Any, list[float]]:
    fact = data.tables[table]
    if join is None:
        keys = fact.values(by)
    else:
        here, other, there = join
        dim = data.tables[other]
        # One row per key: a duplicated key must not change the true value.
        lookup = dict(zip(dim.values(there), dim.values(by), strict=True))
        keys = [lookup.get(k) for k in fact.values(here)]
    out: dict[Any, list[float]] = defaultdict(list)
    for key, value in zip(keys, fact.values(measure), strict=True):
        if key is not None and value is not None:
            out[key].append(float(value))
    return dict(out)


# ── Generators ────────────────────────────────────────────────────────────────


def ecommerce(seed: int = 7) -> Dataset:
    """Online retail: customers, products, orders (joins, money, flags, time)."""
    rng = random.Random(seed)
    segments = ["consumer", "small_business", "enterprise"]
    regions = ["north", "south", "east", "west", "central"]
    categories = ["electronics", "home", "apparel", "sports", "beauty", "grocery"]
    channels = ["web", "mobile_app", "marketplace", "phone"]
    base = datetime(2023, 1, 1)

    customers: list[Row] = [
        (
            i,
            rng.choices(segments, weights=[70, 22, 8])[0],
            rng.choice(regions),
            (base + timedelta(days=rng.randint(0, 700))).date(),
            int(rng.random() < 0.35),
        )
        for i in range(800)
    ]
    products: list[Row] = []
    for i in range(120):
        cat = rng.choice(categories)
        price = {
            "electronics": rng.uniform(80, 1200),
            "home": rng.uniform(15, 300),
            "apparel": rng.uniform(10, 150),
            "sports": rng.uniform(20, 400),
            "beauty": rng.uniform(5, 90),
            "grocery": rng.uniform(2, 40),
        }[cat]
        products.append((i, cat, round(price, 2), int(rng.random() < 0.1)))

    orders: list[Row] = []
    for i in range(12_000):
        cid = rng.randint(0, 799)
        pid = rng.randint(0, 119)
        price = products[pid][2]
        qty = rng.choices([1, 2, 3, 5], weights=[70, 18, 8, 4])[0]
        # Seasonal + channel effects so trends/rankings have real structure.
        day = rng.randint(0, 700)
        season_boost = 1.6 if (day % 365) > 320 else 1.0
        channel = rng.choices(channels, weights=[45, 30, 20, 5])[0]
        amount = round(price * qty * season_boost * rng.uniform(0.9, 1.1), 2)
        at = base + timedelta(days=day, hours=rng.randint(6, 23))
        returned = int(rng.random() < (0.12 if channel == "marketplace" else 0.04))
        orders.append((i, cid, pid, at, qty, amount, channel, returned))

    return Dataset(
        name="shopnova",
        goal=(
            "Understand revenue drivers and customer purchasing behavior "
            "across regions and channels"
        ),
        tables={
            "customers": Table(
                (
                    ("customer_id", "INTEGER"),
                    ("segment", "VARCHAR"),
                    ("region", "VARCHAR"),
                    ("signup_date", "DATE"),
                    ("is_loyalty_member", "INTEGER"),
                ),
                tuple(customers),
            ),
            "products": Table(
                (
                    ("product_id", "INTEGER"),
                    ("category", "VARCHAR"),
                    ("unit_price", "DOUBLE"),
                    ("is_discontinued", "INTEGER"),
                ),
                tuple(products),
            ),
            "orders": Table(
                (
                    ("order_id", "INTEGER"),
                    ("customer_id", "INTEGER"),
                    ("product_id", "INTEGER"),
                    ("order_date", "TIMESTAMP"),
                    ("quantity", "INTEGER"),
                    ("order_amount", "DOUBLE"),
                    ("sales_channel", "VARCHAR"),
                    ("was_returned", "INTEGER"),
                ),
                tuple(orders),
            ),
        },
        rels=(
            ("orders", "customer_id", "customers", "customer_id"),
            ("orders", "product_id", "products", "product_id"),
        ),
    )


def fleet(seed: int = 21) -> Dataset:
    """Logistics fleet: vehicles, drivers, trips (durations, fuel, incidents)."""
    rng = random.Random(seed)
    vtypes = ["box_truck", "van", "semi", "refrigerated"]
    depots = ["harborview", "eastgate", "midtown", "airport_park"]
    base = datetime(2022, 6, 1)

    vehicles: list[Row] = [
        (
            i,
            rng.choice(vtypes),
            rng.choice(depots),
            rng.randint(2015, 2024),
            int(rng.random() < 0.2),
        )
        for i in range(60)
    ]
    drivers: list[Row] = [
        (
            i,
            rng.choice(depots),
            (base + timedelta(days=rng.randint(0, 600))).date(),
            round(rng.uniform(2.5, 5.0), 2),
        )
        for i in range(90)
    ]
    trips: list[Row] = []
    for i in range(9_000):
        vid = rng.randint(0, 59)
        dist = {
            "box_truck": rng.uniform(20, 220),
            "van": rng.uniform(5, 120),
            "semi": rng.uniform(150, 900),
            "refrigerated": rng.uniform(40, 400),
        }[vehicles[vid][1]]
        speed = rng.uniform(38, 65)
        minutes = dist / speed * 60 * rng.uniform(0.95, 1.25)
        day = rng.randint(0, 540)
        # Winter delays so trends move.
        delay = max(0.0, rng.gauss(8 if (day % 365) < 60 else 3, 6))
        driver = rng.randint(0, 89)
        at = base + timedelta(days=day, hours=rng.randint(4, 22))
        fuel = round(dist * rng.uniform(0.18, 0.42), 1)
        incident = int(rng.random() < 0.015)
        trips.append(
            (i, vid, driver, at, round(minutes, 1), round(dist, 1), fuel, round(delay, 1), incident)
        )

    return Dataset(
        name="routepulse",
        goal="Find where delivery delays and fuel costs concentrate across the fleet and depots",
        tables={
            "vehicles": Table(
                (
                    ("vehicle_id", "INTEGER"),
                    ("vehicle_type", "VARCHAR"),
                    ("depot", "VARCHAR"),
                    ("model_year", "INTEGER"),
                    ("is_electric", "INTEGER"),
                ),
                tuple(vehicles),
            ),
            "drivers": Table(
                (
                    ("driver_id", "INTEGER"),
                    ("home_depot", "VARCHAR"),
                    ("hire_date", "DATE"),
                    ("safety_rating", "DOUBLE"),
                ),
                tuple(drivers),
            ),
            "trips": Table(
                (
                    ("trip_id", "INTEGER"),
                    ("vehicle_id", "INTEGER"),
                    ("driver_id", "INTEGER"),
                    ("departed_at", "TIMESTAMP"),
                    ("trip_minutes", "DOUBLE"),
                    ("distance_km", "DOUBLE"),
                    ("fuel_liters", "DOUBLE"),
                    ("delay_minutes", "DOUBLE"),
                    ("had_incident", "INTEGER"),
                ),
                tuple(trips),
            ),
        },
        rels=(
            ("trips", "vehicle_id", "vehicles", "vehicle_id"),
            ("trips", "driver_id", "drivers", "driver_id"),
        ),
    )


# Planted by ``clinic_events``: the exact mean wait per visit type.
CLINIC_MEAN_WAIT = {"routine": 32.0, "follow_up": 18.0, "urgent": 9.0, "screening": 25.0}
CLINIC_PRIORITIES = {"P1": "Immediate", "P2": "Same day", "P3": "Can wait"}


def clinic_events(seed: int = 33) -> Dataset:
    """Clinic visits. The mean wait per visit type is exact by construction."""
    rng = random.Random(seed)
    base = datetime(2024, 1, 1)
    patients: list[Row] = [
        (i, rng.choice(["child", "adult", "senior"]), rng.choice(["riverside", "hilltop"]))
        for i in range(600)
    ]
    visits: list[Row] = []
    for i in range(3_000):
        visit_type = rng.choices(list(CLINIC_MEAN_WAIT), weights=[50, 25, 10, 15])[0]
        spread = round(rng.uniform(0, 8), 1)
        # Two visits, equally far above and below the mean, keep it exact.
        for sign in (1, -1):
            visits.append(
                (
                    len(visits),
                    rng.randint(0, 599),
                    visit_type,
                    rng.choices(list(CLINIC_PRIORITIES), weights=[10, 30, 60])[0],
                    base + timedelta(days=i % 300, hours=rng.randint(7, 18)),
                    round(CLINIC_MEAN_WAIT[visit_type] + sign * spread, 1),
                )
            )
    return Dataset(
        name="clinic_events",
        goal="Understand wait minutes across visit types",
        tables={
            "patients": Table(
                (("patient_id", "INTEGER"), ("age_band", "VARCHAR"), ("site", "VARCHAR")),
                tuple(patients),
            ),
            "visits": Table(
                (
                    ("visit_id", "INTEGER"),
                    ("patient_id", "INTEGER"),
                    ("visit_type", "VARCHAR"),
                    ("priority_code", "VARCHAR"),
                    ("arrived_at", "TIMESTAMP"),
                    ("wait_minutes", "DOUBLE"),
                ),
                tuple(visits),
            ),
        },
        rels=(("visits", "patient_id", "patients", "patient_id"),),
    )


GENERATORS: dict[str, Callable[[int], Dataset]] = {
    "ecommerce": ecommerce,
    "fleet": fleet,
    "clinic": clinic_events,
}
DEFAULT_SEEDS = {"ecommerce": 7, "fleet": 21, "clinic": 33}
