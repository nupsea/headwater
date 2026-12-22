"""Each function returns a changed copy of a dataset. The real data changes, never a profile."""

from __future__ import annotations

import random
from collections.abc import Callable
from typing import Any

from bench.datasets import Dataset, Row

Mutation = Callable[[Dataset], Dataset]


def duplicate_keys(table: str, share: float = 0.15, seed: int = 1) -> Mutation:
    """Repeat a share of the rows, so the table's key is no longer unique."""

    def apply(data: Dataset) -> Dataset:
        rows = data.tables[table].rows
        extra = random.Random(seed).sample(rows, round(len(rows) * share))
        return data.with_rows(table, [*rows, *extra])

    return apply


def null_out(table: str, column: str, share: float, seed: int = 1) -> Mutation:
    def apply(data: Dataset) -> Dataset:
        rows = data.tables[table].rows
        hit = set(random.Random(seed).sample(range(len(rows)), round(len(rows) * share)))
        return _map(data, table, column, lambda i, v: None if i in hit else v)

    return apply


def orphan_keys(table: str, column: str, share: float = 0.6) -> Mutation:
    """Move a share of the key values to ids that the other table does not have."""

    def apply(data: Dataset) -> Dataset:
        values = sorted(set(data.tables[table].values(column)))
        moved = set(values[: round(len(values) * share)])
        gone = max(values) + 1
        return _map(data, table, column, lambda _, v: v + gone if v in moved else v)

    return apply


def to_codes(table: str, column: str) -> Mutation:
    """Replace the values with codes A1, A2, ... that nobody has defined."""

    def apply(data: Dataset) -> Dataset:
        values = sorted(set(data.tables[table].values(column)))
        codes = {v: f"A{i}" for i, v in enumerate(values, 1)}
        return _map(data, table, column, lambda _, v: codes[v])

    return apply


def empty_table(table: str) -> Mutation:
    return lambda data: data.with_rows(table, ())


def new_code(table: str, column: str, code: str, share: float = 0.05, seed: int = 1) -> Mutation:
    """Give a share of the rows a code that did not exist before."""

    def apply(data: Dataset) -> Dataset:
        rows = data.tables[table].rows
        hit = set(random.Random(seed).sample(range(len(rows)), round(len(rows) * share)))
        return _map(data, table, column, lambda i, v: code if i in hit else v)

    return apply


def append_similar(table: str, key: str, share: float = 0.05, seed: int = 1) -> Mutation:
    """Benign: new rows with new keys, drawn from the existing distribution."""

    def apply(data: Dataset) -> Dataset:
        source = data.tables[table]
        k = source.index(key)
        start = max(source.values(key)) + 1
        extra: list[Row] = []
        picks = random.Random(seed).choices(source.rows, k=round(len(source.rows) * share))
        for i, row in enumerate(picks):
            extra.append((*row[:k], start + i, *row[k + 1 :]))
        return data.with_rows(table, [*source.rows, *extra])

    return apply


def _map(data: Dataset, table: str, column: str, change: Callable[[int, Any], Any]) -> Dataset:
    source = data.tables[table]
    c = source.index(column)
    rows = [(*r[:c], change(i, r[c]), *r[c + 1 :]) for i, r in enumerate(source.rows)]
    return data.with_rows(table, rows)

