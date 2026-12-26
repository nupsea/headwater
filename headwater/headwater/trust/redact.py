"""What may leave the machine about a column's values.

An allow-list: a statistic is sent only if it is known to be safe for the column. The
values of a sensitive column are never sent, in any form.
"""

from __future__ import annotations

import re
from collections.abc import Collection, Mapping
from typing import Any

from sqlglot import exp, parse_one
from sqlglot.errors import SqlglotError

_SENSITIVE_TYPES = {
    "email", "phone", "name", "person", "address", "location", "identifier", "primary_key",
    "foreign_key", "key", "free_text", "text", "uuid", "url", "hex_id", "pii",
}
_SENSITIVE_WORDS = {
    "email", "mail", "phone", "mobile", "fax", "name", "firstname", "lastname", "surname",
    "fullname", "username", "login", "address", "street", "postcode", "zip", "zipcode", "ssn",
    "passport", "licence", "license", "birth", "birthday", "birthdate", "dob", "ip", "iban",
    "account", "card", "password", "token", "secret", "note", "notes", "comment", "comments",
    # Identifiers: a value points to one record.
    "id", "uuid", "guid", "mrn", "nhs", "medicare", "insurance",
    # Health: even a common value says something about a person.
    "diagnosis", "diagnoses", "icd", "medication", "medications", "prescription",
    # Free text, which can say anything.
    "text", "report", "findings", "impression", "narrative", "message", "body", "remarks",
}
# About the SQL and the schema, or written by Headwater: never quote a value.
_SQL_ERRORS = {"Binder Error", "Parser Error", "Catalog Error", "Syntax Error", "Timeout Error"}
_COUNTS = ("null_rate", "null_count", "distinct_count", "uniqueness_ratio")
_NUMBERS = ("min_value", "max_value", "mean", "median", "stddev", "p25", "p75", "p95")
_DATES = ("min_date", "max_date")
_STRINGS = {"varchar", "text", "string", "category", "char"}

# A value held by fewer rows than this could point to one person.
_MIN_ROWS_PER_VALUE = 5
_MAX_LISTED = 10
# Text where most values are different is free text or an identifier, whatever its name.
_MAX_TEXT_UNIQUENESS = 0.5


def is_sensitive(column: str, semantic_type: str | None, profile: Mapping[str, Any]) -> bool:
    if (semantic_type or "").lower() in _SENSITIVE_TYPES:
        return True
    if profile.get("detected_pattern") not in (None, "", "iso_date"):
        return True
    uniqueness = profile.get("uniqueness_ratio")
    if (
        str(profile.get("dtype") or "").lower() in _STRINGS
        and uniqueness is not None
        and float(uniqueness) > _MAX_TEXT_UNIQUENESS
    ):
        return True
    snake = re.sub(r"(?<=[a-z0-9])(?=[A-Z])", "_", column).lower()
    return bool(set(re.split(r"[^a-z0-9]+", snake)) & _SENSITIVE_WORDS)


def redact_profile(
    profile: Mapping[str, Any], semantic_type: str | None, *, column: str = ""
) -> dict[str, Any]:
    """The part of a column profile that is safe to send."""
    column = column or str(profile.get("column_name") or "")
    out = {k: profile[k] for k in _COUNTS if profile.get(k) is not None}
    if is_sensitive(column, semantic_type, profile):
        return {**out, "values_hidden": True}
    out |= {k: profile[k] for k in (*_NUMBERS, *_DATES) if profile.get(k) is not None}
    if str(profile.get("dtype") or "").lower() in _STRINGS:
        common = [
            str(value)
            for value, count in profile.get("top_values") or []
            if int(count) >= _MIN_ROWS_PER_VALUE
        ]
        if common:
            out["common_values"] = common[:_MAX_LISTED]
    return out


def redact_error(text: str) -> str:
    """What a database error may say. Errors that depend on the data can quote a value."""
    first = (text.splitlines() or [""])[0]
    kind = first.split(":", 1)[0].strip()
    if kind in _SQL_ERRORS:
        return first
    kind = kind if re.fullmatch(r"[A-Za-z ]{1,40} Error", kind) else "Error"
    column = re.search(r"source column (\w+)", text)
    where = f" in column {column[1]}" if column else ""
    return f"{kind}{where} (details hidden, they can quote a value)"


_HIDDEN = "***"
_STRING_LITERAL = re.compile(r"'(?:[^']|'')*'")


def redact_sql(sql: str | None, sensitive_columns: Collection[str]) -> str | None:
    """``sql`` without the values it compares a sensitive column with.

    In ``WHERE email = 'ada@example.com'`` the value is data about a person. Values
    compared with other columns stay: they are needed to read the query. SQL that
    does not parse loses every quoted value.
    """
    if not sql:
        return sql
    names = {c.lower() for c in sensitive_columns}
    try:
        tree = parse_one(sql, dialect="duckdb")
    except SqlglotError:
        return _STRING_LITERAL.sub(f"'{_HIDDEN}'", sql)
    hidden = False
    for literal in list(tree.find_all(exp.Literal)):
        test = literal.find_ancestor(exp.Predicate)
        if test is not None and any(c.name.lower() in names for c in test.find_all(exp.Column)):
            literal.replace(exp.Literal.string(_HIDDEN))
            hidden = True
    return tree.sql(dialect="duckdb") if hidden else sql
