"""Get the columns, joins, and aggregates of a query from its SQL.

The checks run on what the SQL really reads, not on a stored list. Anything this
module cannot trace to a catalog column goes into ``unresolved``, which makes the
lineage incomplete, and incomplete lineage can never certify.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any

from sqlglot import exp, parse
from sqlglot.errors import SqlglotError
from sqlglot.optimizer.qualify import qualify
from sqlglot.optimizer.scope import Scope, traverse_scope

_DIALECT = "duckdb"


@dataclass(frozen=True, slots=True)
class JoinRef:
    left: str  # "table.column"
    right: str  # "table.column"


@dataclass(frozen=True, slots=True)
class SelectRef:
    """One SELECT that joins stored tables directly, and what it aggregates.

    A subquery that groups or deduplicates its rows is not a stored table: its keys
    may be unique although the table's are not. Joins to it are left out here.
    """

    joins: tuple[JoinRef, ...]
    aggregates: tuple[tuple[str, str], ...]


@dataclass(frozen=True, slots=True)
class Lineage:
    columns: frozenset[str] = frozenset()  # "table.column", fully resolved
    joins: tuple[JoinRef, ...] = ()
    aggregates: tuple[tuple[str, str], ...] = ()  # (function, "table.column")
    selects: tuple[SelectRef, ...] = ()
    unresolved: tuple[str, ...] = ()  # what the parser could not resolve
    # Columns that only match rows between tables. A reader never sees their values.
    join_only: frozenset[str] = frozenset()
    parse_error: str | None = None

    @property
    def complete(self) -> bool:
        return self.parse_error is None and not self.unresolved and bool(self.columns)


@dataclass(slots=True)
class _Catalog:
    """Case-insensitive lookup from SQL names to catalog names."""

    tables: dict[str, str] = field(default_factory=dict)  # lower -> catalog name
    columns: dict[str, dict[str, str]] = field(default_factory=dict)

    @classmethod
    def build(cls, catalog: Mapping[str, Sequence[str]]) -> _Catalog:
        out = cls()
        for table, cols in catalog.items():
            out.tables[table.lower()] = table
            out.columns[table.lower()] = {c.lower(): c for c in cols}
        return out

    def find_table(self, table: exp.Table) -> str | None:
        """Match ``schema.table`` first (warehouse names), then the bare table."""
        if not isinstance(table.this, exp.Identifier):
            return None  # a table function such as read_csv()
        name = table.name.lower()
        dotted = f"{table.db.lower()}.{name}" if table.db else name
        if dotted in self.tables:
            return dotted
        if name in self.tables:
            return name
        # "events" for a table stored as "data.events", if only one matches
        matches = [t for t in self.tables if t.rsplit(".", 1)[-1] == name]
        return matches[0] if len(matches) == 1 and not table.db else None


def extract_lineage(sql: str, catalog: Mapping[str, Sequence[str]]) -> Lineage:
    """Resolve ``sql`` against ``catalog`` (table -> column names)."""
    known = _Catalog.build(catalog)
    try:
        statements = [s for s in parse(sql, dialect=_DIALECT) if s is not None]
    except SqlglotError as exc:
        return Lineage(parse_error=_first_line(exc))
    if len(statements) != 1 or not isinstance(statements[0], exp.Query):
        return Lineage(parse_error="Expected exactly one SELECT statement.")
    tree = statements[0]

    unresolved = {f"function {f.name}()" for f in tree.find_all(exp.Anonymous)}
    try:
        unresolved |= _rename_tables(tree, known)
        tree = qualify(
            tree,
            dialect=_DIALECT,
            schema={t: dict.fromkeys(cols, "VARCHAR") for t, cols in known.columns.items()},
            validate_qualify_columns=False,
        )
        scopes = traverse_scope(tree)
    except (SqlglotError, RecursionError) as exc:
        return Lineage(unresolved=tuple(sorted(unresolved)), parse_error=_first_line(exc))

    columns: set[str] = set()
    shown: set[str] = set()
    joins: dict[JoinRef, None] = {}
    aggregates: dict[tuple[str, str], None] = {}
    selects: list[SelectRef] = []
    for scope in scopes:
        key_nodes: set[int] = set()
        if isinstance(scope.expression, exp.Select):
            found, direct, problems, key_nodes = _joins(scope, known)
            joins.update(dict.fromkeys(found))
            unresolved |= problems
            aggregated = _aggregates(scope, known)
            aggregates.update(dict.fromkeys(aggregated))
            if direct:
                selects.append(SelectRef(tuple(direct), tuple(dict.fromkeys(aggregated))))
        for col in scope.columns:
            refs = _base_columns(col, scope, known)
            if refs is None:
                unresolved.add(f"column {col.sql(dialect=_DIALECT)}")
            else:
                columns |= refs
                if id(col) not in key_nodes:
                    shown |= refs
    return Lineage(
        columns=frozenset(columns),
        joins=tuple(joins),
        aggregates=tuple(aggregates),
        selects=tuple(selects),
        unresolved=tuple(sorted(unresolved)),
        join_only=frozenset(columns - shown),
    )


def _first_line(exc: Exception) -> str:
    return (str(exc).splitlines() or [type(exc).__name__])[0][:200]


def _rename_tables(tree: exp.Expr, known: _Catalog) -> set[str]:
    """Rewrite each physical table to its catalog key, so names match the schema."""
    unknown: set[str] = set()
    for scope in traverse_scope(tree):
        for name, source in list(scope.sources.items()):
            if not isinstance(source, exp.Table):
                continue
            key = known.find_table(source)
            if key is None:
                unknown.add(f"table {source.sql(dialect=_DIALECT)}")
                continue
            if not source.alias:
                source.set("alias", exp.TableAlias(this=exp.to_identifier(name, quoted=True)))
            source.set("this", exp.to_identifier(key, quoted=True))
            source.set("db", None)
            source.set("catalog", None)
        # "schema.table.column" -> "table.column"
        for col in scope.columns:
            if col.args.get("db"):
                col.set("db", None)
                col.set("catalog", None)
    return unknown


def _source_of(col: exp.Column, scope: Scope) -> tuple[Any, Scope]:
    """The source a column names, looking outward for correlated subqueries."""
    current: Scope | None = scope
    while current is not None:
        if col.table in current.sources:
            return current.sources[col.table], current
        current = current.parent
    return None, scope


def _selects(scope: Scope) -> list[exp.Expr]:
    return list(scope.expression.args.get("expressions") or [])


def _projections(col: exp.Column, source: Scope) -> list[tuple[exp.Expr, Scope]] | None:
    """The expressions a derived column comes from (one per branch of a UNION)."""
    branches = _branches(source)
    if branches is None:
        return None
    names = list(source.outer_columns) or [s.alias_or_name for s in _selects(branches[0])]
    wanted = col.name.lower()
    index = next((i for i, n in enumerate(names) if n.lower() == wanted), None)
    if index is None or any(index >= len(_selects(b)) for b in branches):
        return None
    return [(_selects(b)[index].unalias(), b) for b in branches]


def _branches(source: Scope) -> list[Scope] | None:
    if isinstance(source.expression, exp.Select):
        return [source]
    if isinstance(source.expression, exp.SetOperation):
        out: list[Scope] = []
        for child in getattr(source, "union_scopes", None) or []:
            nested = _branches(child)
            if nested is None:
                return None
            out.extend(nested)
        return out or None
    return None


def _base_columns(
    col: exp.Column, scope: Scope, known: _Catalog, depth: int = 0
) -> set[str] | None:
    """Catalog columns behind ``col``, or None if any part cannot be traced."""
    source, _ = _source_of(col, scope)
    if isinstance(source, exp.Table):
        table = source.name.lower()
        name = known.columns.get(table, {}).get(col.name.lower())
        return None if name is None else {f"{known.tables[table]}.{name}"}
    if not isinstance(source, Scope) or depth > 50:
        return None
    projections = _projections(col, source)
    if projections is None:
        return None
    out: set[str] = set()
    for projection, inner in projections:
        for child in projection.find_all(exp.Column):
            refs = _base_columns(child, inner, known, depth + 1)
            if refs is None:
                return None
            out |= refs
    return out


def _plain_column(
    node: exp.Expr | None, scope: Scope, known: _Catalog, depth: int = 0
) -> str | None:
    """The one catalog column ``node`` passes through unchanged, else None."""
    if node is None or depth > 50:
        return None
    node = node.unnest()
    if not isinstance(node, exp.Column):
        return None
    source, _ = _source_of(node, scope)
    if isinstance(source, Scope):
        projections = _projections(node, source)
        if projections is None or len(projections) != 1:
            return None
        return _plain_column(projections[0][0], projections[0][1], known, depth + 1)
    refs = _base_columns(node, scope, known)
    return next(iter(refs)) if refs else None


def _joins(
    scope: Scope, known: _Catalog
) -> tuple[list[JoinRef], list[JoinRef], set[str], set[int]]:
    """Equality joins of one SELECT, those between stored tables, joins with no usable
    key, and the key nodes (by id)."""
    select = scope.expression
    names = [n for n, _ in scope.selected_sources.items()]
    if len(names) < 2:
        return [], [], set(), set()

    conditions: list[exp.Expr] = []
    for join in select.args.get("joins") or []:
        if join.args.get("on"):
            conditions.extend(_conjuncts(join.args["on"]))
    where = select.args.get("where")
    if where is not None:
        conditions.extend(_conjuncts(where.this))

    found: list[JoinRef] = []
    direct: list[JoinRef] = []
    connected = {n: {n} for n in names}
    problems: set[str] = set()
    key_nodes: set[int] = set()
    for cond in conditions:
        if not isinstance(cond, exp.EQ):
            continue
        sides = [{c.table for c in s.find_all(exp.Column)} for s in (cond.left, cond.right)]
        tables = sides[0] | sides[1]
        if len(tables) < 2 or not tables <= set(names):
            continue
        left = _plain_column(cond.left, scope, known)
        right = _plain_column(cond.right, scope, known)
        if left is None or right is None:
            problems.add(f"join key {cond.sql(dialect=_DIALECT)}")
        else:
            found.append(JoinRef(left, right))
            if all(_keeps_rows(scope.sources.get(t)) for t in tables):
                direct.append(found[-1])
            key_nodes |= {id(c) for c in cond.find_all(exp.Column)}
        group = set().union(*(connected[t] for t in tables))
        for t in group:
            connected[t] = group
    if len(connected[names[0]]) < len(names):
        loose = sorted(set(names) - connected[names[0]])
        problems.add(f"join without a key: {', '.join(loose)}")
    return found, direct, problems, key_nodes


def _keeps_rows(source: Any) -> bool:
    """True for a stored table, or a plain SELECT from one."""
    if isinstance(source, exp.Table):
        return True
    if not isinstance(source, Scope) or not isinstance(source.expression, exp.Select):
        return False
    select = source.expression
    if any(select.args.get(k) for k in ("group", "distinct", "qualify", "limit")):
        return False
    if any(e.find(exp.AggFunc) for e in _selects(source)):
        return False
    return all(_keeps_rows(s) for _, s in source.selected_sources.values())


def _conjuncts(node: exp.Expr) -> list[exp.Expr]:
    node = node.unnest()
    if isinstance(node, exp.And):
        return _conjuncts(node.left) + _conjuncts(node.right)
    return [node]


def _aggregates(scope: Scope, known: _Catalog) -> list[tuple[str, str]]:
    out: list[tuple[str, str]] = []
    for agg in scope.find_all(exp.AggFunc):
        for col in _aggregated_columns(agg.this):
            ref = _plain_column(col, scope, known)
            if ref:
                out.append((agg.sql_name().upper(), ref))
    return out


def _aggregated_columns(node: Any) -> list[exp.Column]:
    """Columns whose own values are aggregated: through casts and arithmetic, not CASE tests."""
    if isinstance(node, exp.Column):
        return [node]
    if isinstance(node, (exp.Paren, exp.Cast, exp.Neg, exp.Coalesce)):
        return _aggregated_columns(node.this)
    if isinstance(node, exp.Distinct):
        return [c for e in node.expressions for c in _aggregated_columns(e)]
    if isinstance(node, (exp.Add, exp.Sub, exp.Mul, exp.Div)):
        return _aggregated_columns(node.left) + _aggregated_columns(node.right)
    return []
