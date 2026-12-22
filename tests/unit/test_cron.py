"""5-field cron parser and next-run tests with an injectable clock."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest

from jobpulse.domain.clock import FrozenClock
from jobpulse.domain.cron import CronExpression, CronParseError


def test_parse_rejects_wrong_field_count() -> None:
    with pytest.raises(CronParseError):
        CronExpression.parse("* * *")


def test_every_minute_next_run() -> None:
    clock = FrozenClock(datetime(2026, 6, 1, 12, 0, 30, tzinfo=UTC))
    expr = CronExpression.parse("* * * * *")
    assert expr.next_run(clock) == datetime(2026, 6, 1, 12, 1, tzinfo=UTC)


def test_step_and_range_fields() -> None:
    expr = CronExpression.parse("*/15 9-17 * * 1-5")
    monday_morning = datetime(2026, 6, 1, 8, 50, tzinfo=UTC)  # Monday
    assert expr.next_after(monday_morning) == datetime(2026, 6, 1, 9, 0, tzinfo=UTC)
    friday_evening = datetime(2026, 6, 5, 17, 45, tzinfo=UTC)
    nxt = expr.next_after(friday_evening)
    assert nxt == datetime(2026, 6, 8, 9, 0, tzinfo=UTC)


def test_specific_hour_and_minute() -> None:
    expr = CronExpression.parse("30 14 * * *")
    before = datetime(2026, 6, 1, 14, 29, tzinfo=UTC)
    assert expr.next_after(before) == datetime(2026, 6, 1, 14, 30, tzinfo=UTC)
    at_match = datetime(2026, 6, 1, 14, 30, tzinfo=UTC)
    assert expr.next_after(at_match) == datetime(2026, 6, 2, 14, 30, tzinfo=UTC)


def test_month_and_day_of_month() -> None:
    expr = CronExpression.parse("0 0 1 1 *")
    instant = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)
    assert expr.next_after(instant) == datetime(2027, 1, 1, 0, 0, tzinfo=UTC)


def test_sunday_alias_and_numeric_seven() -> None:
    named = CronExpression.parse("0 0 * * SUN")
    numeric = CronExpression.parse("0 0 * * 7")
    saturday = datetime(2026, 6, 6, 12, 0, tzinfo=UTC)
    expected = datetime(2026, 6, 7, 0, 0, tzinfo=UTC)
    assert named.next_after(saturday) == expected
    assert numeric.next_after(saturday) == expected


def test_invalid_value_out_of_range() -> None:
    with pytest.raises(CronParseError):
        CronExpression.parse("60 * * * *")
