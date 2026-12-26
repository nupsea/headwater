"""Values of sensitive columns never leave, and unknown fields are not passed on."""

from __future__ import annotations

import pytest

from headwater.trust import is_sensitive, redact_error, redact_profile, redact_sql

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
        ("patient_id", None, {}),
        ("mrn", None, {}),
        ("diagnosis", None, {}),
        ("report_text", None, {}),
        ("findings", None, {}),
        ("x", None, {"uniqueness_ratio": 0.9}),  # mostly different values: free text
    ],
)
def test_sensitive_columns_send_counts_only(column, kind, extra):
    got = redact_profile({**PROFILE, **extra}, kind, column=column)
    counts = {k: v for k, v in extra.items() if k == "uniqueness_ratio"}  # a count: sent
    assert got == {"null_rate": 0.1, "distinct_count": 3, **counts, "values_hidden": True}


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


def test_unique_numbers_are_not_free_text():
    assert not is_sensitive("amount", None, {"dtype": "double", "uniqueness_ratio": 0.9})


@pytest.mark.parametrize(
    ("sql", "shown"),
    [
        (
            "SELECT region, COUNT(*) FROM c WHERE email = 'ada@x.org' AND region = 'north'",
            "SELECT region, COUNT(*) FROM c WHERE email = '***' AND region = 'north'",
        ),
        (
            "SELECT 1 FROM c WHERE c.contact IN ('ada', 'bob') OR LOWER(email) LIKE '%ada%'",
            "SELECT 1 FROM c WHERE c.contact IN ('***', '***') OR LOWER(email) LIKE '***'",
        ),
        (
            "SELECT CASE WHEN email = 'ada' THEN 1 END FROM c",
            "SELECT CASE WHEN email = '***' THEN 1 END FROM c",
        ),
        (
            "SELECT region FROM c WHERE region = 'north'",
            "SELECT region FROM c WHERE region = 'north'",
        ),
        ("SELEC 'ada' FROM", "SELEC '***' FROM"),
        (None, None),
    ],
)
def test_sql_does_not_show_values_of_sensitive_columns(sql, shown):
    assert redact_sql(sql, {"email", "Contact"}) == shown
