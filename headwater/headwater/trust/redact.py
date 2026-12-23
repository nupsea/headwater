"""What may leave the machine about a column's values.

An allow-list: a statistic is sent only if it is known to be safe for the column. The
values of a sensitive column are never sent, in any form.
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from typing import Any

_SENSITIVE_TYPES = {
    "email", "phone", "name", "person", "address", "location", "identifier", "primary_key",
    "foreign_key", "key", "free_text", "text", "uuid", "url", "hex_id", "pii",
}
_SENSITIVE_WORDS = {
    "email", "mail", "phone", "mobile", "fax", "name", "firstname", "lastname", "surname",
    "fullname", "username", "login", "address", "street", "postcode", "zip", "zipcode", "ssn",
    "passport", "licence", "license", "birth", "birthday", "birthdate", "dob", "ip", "iban",
    "account", "card", "password", "token", "secret", "note", "notes", "comment", "comments",
}
_SQL_ERRORS = {"Binder Error", "Parser Error", "Catalog Error", "Syntax Error"}
_COUNTS = ("null_rate", "null_count", "distinct_count", "uniqueness_ratio")
_NUMBERS = ("min_value", "max_value", "mean", "median", "stddev", "p25", "p75", "p95")
_DATES = ("min_date", "max_date")
_STRINGS = {"varchar", "text", "string", "category", "char"}

# A value held by fewer rows than this could point to one person.
_MIN_ROWS_PER_VALUE = 5
_MAX_LISTED = 10


def is_sensitive(column: str, semantic_type: str | None, profile: Mapping[str, Any]) -> bool:
    if (semantic_type or "").lower() in _SENSITIVE_TYPES:
        return True
    if profile.get("detected_pattern") not in (None, "", "iso_date"):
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
        return first  # about the SQL and the schema only
    kind = kind if re.fullmatch(r"[A-Za-z ]{1,40} Error", kind) else "Error"
    column = re.search(r"source column (\w+)", text)
    where = f" in column {column[1]}" if column else ""
    return f"{kind}{where} (details hidden, they can quote a value)"
