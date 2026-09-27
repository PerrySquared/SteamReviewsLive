"""Day-precision classification (used by the release schedule ladder)."""

from __future__ import annotations

from datetime import date

from PICS.release_schedule import ReleasePrecision, classify_release_string


def test_parse_full_date() -> None:
    p = classify_release_string("21 Mar, 2024")
    assert p.precision == ReleasePrecision.DAY
    assert p.concrete_day == date(2024, 3, 21)
    p2 = classify_release_string("Mar 21, 2024")
    assert p2.concrete_day == date(2024, 3, 21)


def test_vague_not_day() -> None:
    assert classify_release_string("March 2024").precision == ReleasePrecision.MONTH
    assert classify_release_string("Q2 2025").precision == ReleasePrecision.SEASON_OR_QUARTER
    assert classify_release_string("2028").precision == ReleasePrecision.SEASON_OR_QUARTER
    assert classify_release_string("Coming soon").precision == ReleasePrecision.OPEN


def test_day_before_after_window() -> None:
    """Concrete day is only 'due' once the calendar day has arrived."""
    today = date(2026, 9, 26)
    future = classify_release_string("1 Jan, 2030")
    past = classify_release_string("1 Jan, 2020")
    assert future.concrete_day is not None and future.concrete_day > today
    assert past.concrete_day is not None and past.concrete_day <= today
