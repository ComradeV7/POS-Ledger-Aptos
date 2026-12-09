import os
from datetime import date, datetime, timezone

os.environ.setdefault("DATABASE_URL", "unused")

from ledger.bizdate import business_date  # noqa: E402


def at(s):
    return datetime.fromisoformat(s)


def test_before_0200_belongs_to_previous_day():
    assert business_date(at("2026-11-24T01:59:00+05:30")) == date(2026, 11, 23)


def test_0200_starts_the_new_day():
    assert business_date(at("2026-11-24T02:00:00+05:30")) == date(2026, 11, 24)


def test_utc_input_is_converted_to_store_time():
    # 20:30Z is 02:00 the next day in Kolkata
    assert business_date(at("2026-11-23T20:30:00+00:00")) == date(2026, 11, 24)
    assert business_date(datetime(2026, 11, 23, 20, 29, tzinfo=timezone.utc)) == date(2026, 11, 23)
