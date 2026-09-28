"""Release-check precision ladder (PICS)."""

from __future__ import annotations

from datetime import date

from PICS.release_schedule import (
    ReleasePrecision,
    classify_release_string,
    should_refresh_release,
    should_verify_release_state,
)


def test_classify_day_month_quarter_open() -> None:
    assert classify_release_string("1 Sep, 2007").precision == ReleasePrecision.DAY
    assert classify_release_string("1 Sep, 2007").concrete_day == date(2007, 9, 1)
    m = classify_release_string("March 2026")
    assert m.precision == ReleasePrecision.MONTH
    assert m.window_start == date(2026, 3, 1)
    assert m.window_end == date(2026, 3, 31)
    q = classify_release_string("Q2 2025")
    assert q.precision == ReleasePrecision.SEASON_OR_QUARTER
    assert q.window_start == date(2025, 4, 1)
    assert q.window_end == date(2025, 6, 30)
    assert classify_release_string("Coming soon").precision == ReleasePrecision.OPEN
    assert classify_release_string("???").precision == ReleasePrecision.UNPARSED
    assert classify_release_string("summer 2026").window_start == date(2026, 6, 1)


def test_open_quarterly() -> None:
    assert should_refresh_release("Coming soon", release_state="prerelease", today=date(2026, 7, 2), last_checked=None)
    assert not should_refresh_release(
        "Coming soon", release_state="prerelease", today=date(2026, 8, 15), last_checked=date(2026, 7, 2)
    )
    assert should_refresh_release(
        "Coming soon", release_state="prerelease", today=date(2026, 10, 1), last_checked=date(2026, 7, 2)
    )


def test_month_weekly_inside_then_yearly_after() -> None:
    raw = "March 2026"
    assert not should_refresh_release(raw, release_state=None, today=date(2026, 2, 20), last_checked=None)
    assert should_refresh_release(raw, release_state=None, today=date(2026, 3, 3), last_checked=None)
    assert not should_refresh_release(raw, release_state=None, today=date(2026, 3, 5), last_checked=date(2026, 3, 3))
    assert should_refresh_release(raw, release_state=None, today=date(2026, 3, 10), last_checked=date(2026, 3, 3))
    assert should_refresh_release(raw, release_state=None, today=date(2026, 4, 5), last_checked=date(2026, 3, 25))
    assert should_refresh_release(raw, release_state=None, today=date(2026, 5, 1), last_checked=date(2026, 4, 5))
    assert not should_refresh_release(raw, release_state=None, today=date(2026, 6, 1), last_checked=date(2026, 5, 1))


def test_quarter_monthly_inside() -> None:
    raw = "Q2 2026"
    assert should_refresh_release(raw, release_state="prerelease", today=date(2026, 4, 5), last_checked=None)
    assert not should_refresh_release(
        raw, release_state="prerelease", today=date(2026, 4, 20), last_checked=date(2026, 4, 5)
    )
    assert should_refresh_release(
        raw, release_state="prerelease", today=date(2026, 5, 1), last_checked=date(2026, 4, 5)
    )


def test_quarter_plus_one_month_pad() -> None:
    raw = "Q2 2026"
    assert should_refresh_release(
        raw, release_state="prerelease", today=date(2026, 7, 10), last_checked=date(2026, 6, 5)
    )
    assert not should_refresh_release(
        raw, release_state="prerelease", today=date(2026, 7, 20), last_checked=date(2026, 7, 10)
    )
    assert should_refresh_release(
        raw, release_state="prerelease", today=date(2026, 8, 5), last_checked=date(2026, 7, 10)
    )


def test_concrete_day_then_yearly() -> None:
    raw = "1 Jan, 2026"
    assert not should_refresh_release(raw, release_state=None, today=date(2025, 12, 31), last_checked=None)
    assert should_refresh_release(raw, release_state=None, today=date(2026, 1, 1), last_checked=None)
    assert not should_refresh_release(raw, release_state=None, today=date(2026, 2, 1), last_checked=date(2026, 1, 1))
    assert should_refresh_release(raw, release_state=None, today=date(2027, 1, 5), last_checked=date(2026, 1, 1))


def test_unparsed_yearly() -> None:
    assert should_refresh_release("some weird string", release_state=None, today=date(2026, 3, 1), last_checked=None)
    assert not should_refresh_release(
        "some weird string", release_state=None, today=date(2026, 6, 1), last_checked=date(2026, 3, 1)
    )


def test_released_never() -> None:
    assert not should_refresh_release(
        "1 Jan, 2020", release_state="released", today=date(2026, 1, 1), last_checked=None
    )


def test_day_precision_fields() -> None:
    p = classify_release_string("21 Mar, 2024")
    assert p.precision == ReleasePrecision.DAY
    assert p.concrete_day == date(2024, 3, 21)
    assert classify_release_string("2028").precision != ReleasePrecision.DAY


def test_should_verify_release_state() -> None:
    today = date(2026, 6, 15)
    assert should_verify_release_state("1 Jan, 2020", release_state="prerelease", today=today)
    assert should_verify_release_state(None, release_state="prerelease", coming_soon=False, today=today)
    assert not should_verify_release_state("Coming soon", release_state="prerelease", coming_soon=True, today=today)
    assert not should_verify_release_state("1 Jan, 2030", release_state="prerelease", today=today)
