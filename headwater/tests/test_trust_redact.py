"""Values of sensitive columns never leave, and unknown fields are not passed on."""

from __future__ import annotations

import pytest

from headwater.trust import is_sensitive, redact_error, redact_profile

PROFILE = {
    "column_name": "segment",
    "dtype": "varchar",
    "null_rate": 0.1,
    "distinct_count": 3,
    "min_value": 1.0,
    "min_date": "1950-01-01",
    "top_values": [["retail", 50], ["trade", 40], ["Ada Lovelace", 1]],
    "sample_values": ["Ada Lovelace"],
    "something_new": "Ada Lovelace",
}


@pytest.mark.parametrize(
    ("column", "kind", "extra"),
    [
        ("email", None, {}),
        ("homePhone", None, {}),
        ("customer_name", None, {}),
        ("date_of_birth", None, {}),
        ("x", "identifier", {}),
        ("x", "free_text", {}),
        ("x", "Email", {}),
        ("x", None, {"detected_pattern": "email"}),
        ("x", None, {"detected_pattern": "phone"}),
    ],
)
def test_sensitive_columns_send_counts_only(column, kind, extra):
    got = redact_profile({**PROFILE, **extra}, kind, column=column)
    assert got == {"null_rate": 0.1, "distinct_count": 3, "values_hidden": True}


def test_other_columns_send_common_values_only():
    got = redact_profile(PROFILE, "categorical")
    assert got["common_values"] == ["retail", "trade"]  # the rare one could be a person
    assert "Ada" not in str(got)


@pytest.mark.parametrize("column", ["segment", "priority_code", "wait_minutes", "filename_count"])
def test_ordinary_columns_are_not_sensitive(column):
    assert not is_sensitive(column, "categorical", {})


@pytest.mark.parametrize(
    ("error", "shown"),
    [
        (
            "Conversion Error: Could not convert string 'Ada' to INT32 when casting from "
            "source column contact\nLINE 1: SELECT Ada",
            "Conversion Error in column contact (",
        ),
        ('Invalid Input Error: bad value "Ada"', "Invalid Input Error ("),
        ("Out of Range Error: value Ada is too long", "Out of Range Error ("),
        ("Ada: went wrong", "Error ("),
        ("Ada", "Error ("),
        ("", "Error ("),
    ],
)
def test_errors_about_data_do_not_quote_it(error, shown):
    assert redact_error(error).startswith(shown)
    assert "Ada" not in redact_error(error)


def test_errors_about_the_sql_stay_useful():
    error = 'Binder Error: Referenced column "nope" not found\nLINE 1: ...'
    assert redact_error(error) == 'Binder Error: Referenced column "nope" not found'
