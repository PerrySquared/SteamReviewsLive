"""Steam maintenance budget alignment."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

from pipeline.steam_maintenance import (
    MaintenanceWindow,
    effective_max_minutes,
    in_maintenance_window,
    minutes_until_blackout_start,
    next_blackout_start,
)


def _tue_window() -> MaintenanceWindow:
    return MaintenanceWindow(weekday=1, start_hour=20, start_minute=0, duration_hours=6.0)


def test_default_window_at_least_six_hours() -> None:
    assert MaintenanceWindow().duration_hours >= 6.0


def test_default_window_has_three_hour_buffers_around_reference_time() -> None:
    w = MaintenanceWindow()
    start = datetime(2026, 9, 22, 21, 0, tzinfo=UTC)
    end = datetime(2026, 9, 23, 3, 0, tzinfo=UTC)

    assert not in_maintenance_window(start - timedelta(minutes=1), w)
    assert in_maintenance_window(start, w)
    assert in_maintenance_window(end - timedelta(minutes=1), w)
    assert not in_maintenance_window(end, w)


def test_duration_below_six_rejected() -> None:
    try:
        MaintenanceWindow(duration_hours=5.0)
        raise AssertionError("expected ValueError")
    except ValueError:
        pass


def test_minutes_until_outside() -> None:
    w = _tue_window()
    # Tuesday 12:00 -> 8 hours until 20:00
    now = datetime(2026, 9, 22, 12, 0, tzinfo=UTC)
    assert now.weekday() == 1
    m = minutes_until_blackout_start(now, w)
    assert abs(m - 8 * 60) < 1e-6


def test_minutes_until_inside_is_zero() -> None:
    w = _tue_window()
    now = datetime(2026, 9, 22, 21, 0, tzinfo=UTC)
    assert in_maintenance_window(now, w)
    assert minutes_until_blackout_start(now, w) == 0.0


def test_effective_caps_to_until_minus_margin() -> None:
    w = _tue_window()
    now = datetime(2026, 9, 22, 12, 0, tzinfo=UTC)  # 8h until blackout
    # requested 350, until 480, margin 30 -> 450, min(350,450)=350
    assert effective_max_minutes(350, margin_minutes=30, now=now, window=w) == 350
    # requested 500 -> capped to 450
    assert effective_max_minutes(500, margin_minutes=30, now=now, window=w) == 450


def test_effective_subtracts_pics_reserve() -> None:
    w = _tue_window()
    now = datetime(2026, 9, 22, 12, 0, tzinfo=UTC)  # 480 min until
    # 480 - 30 margin - 60 pics = 390
    assert effective_max_minutes(350, margin_minutes=30, pics_reserve_minutes=60, now=now, window=w) == 350
    assert effective_max_minutes(500, margin_minutes=30, pics_reserve_minutes=60, now=now, window=w) == 390


def test_effective_zero_inside_blackout() -> None:
    w = _tue_window()
    now = datetime(2026, 9, 22, 21, 30, tzinfo=UTC)
    assert effective_max_minutes(350, margin_minutes=30, now=now, window=w) == 0


def test_effective_zero_when_only_margin_left() -> None:
    w = _tue_window()
    # 20 min before blackout, margin 30 -> usable < 0
    now = datetime(2026, 9, 22, 19, 40, tzinfo=UTC)
    assert effective_max_minutes(350, margin_minutes=30, now=now, window=w) == 0


def test_next_blackout_after_window() -> None:
    w = _tue_window()
    now = datetime(2026, 9, 23, 5, 0, tzinfo=UTC)  # Wed after end
    start = next_blackout_start(now, w)
    assert start == datetime(2026, 9, 29, 20, 0, tzinfo=UTC)


def test_continuation_story_multi_slice() -> None:
    """Multiple budget slices can finish a pass without losing the notion of exhaustion.

    Slice 1 stops with completed_appids kept; slice 2 continues; a final slice
    with remaining apps and enough time drains and would clear checkpoint
    (exercised by checkpoint tests). Here we only show budgets shrink near maint.
    """
    w = _tue_window()
    early = datetime(2026, 9, 21, 10, 0, tzinfo=UTC)  # Monday
    near = datetime(2026, 9, 22, 18, 0, tzinfo=UTC)  # Tue 18:00, 2h left
    b_early = effective_max_minutes(350, margin_minutes=30, now=early, window=w)
    b_near = effective_max_minutes(350, margin_minutes=30, now=near, window=w)
    assert b_early == 350
    assert b_near == 90  # 120 - 30


def test_seconds_until_after_blackout_before_and_inside():
    from datetime import UTC, datetime

    from pipeline.steam_maintenance import (
        MaintenanceWindow,
        blackout_end,
        seconds_until_after_blackout,
    )

    w = MaintenanceWindow(weekday=1, start_hour=20, start_minute=0, duration_hours=6)
    before = datetime(2026, 10, 6, 19, 0, tzinfo=UTC)  # Tue 19:00
    assert blackout_end(before, w).hour == 2
    assert abs(seconds_until_after_blackout(before, w, margin_minutes=30) - 7.5 * 3600) < 1
    inside = datetime(2026, 10, 6, 22, 0, tzinfo=UTC)
    assert abs(seconds_until_after_blackout(inside, w, margin_minutes=30) - 4.5 * 3600) < 1


def test_run_with_auto_continue_retries_after_budget():
    """mid-week budget: next slice has budget → continue immediately (no sleep)."""
    import asyncio
    from unittest.mock import patch

    from pipeline import loop as loop_mod

    calls = {"n": 0}
    sleeps = []

    async def fake_iterate(**kwargs):
        calls["n"] += 1
        if calls["n"] == 1:
            assert kwargs.get("continue_from_checkpoint") is False
            return "runtime_budget_exceeded"
        assert kwargs.get("continue_from_checkpoint") is True
        return "drained"

    async def track_sleep(sec):
        sleeps.append(sec)

    async def _run():
        with (
            patch.object(loop_mod, "iterate_over_apps", side_effect=fake_iterate),
            patch.object(loop_mod, "effective_max_minutes", return_value=60),
            patch.object(loop_mod, "in_maintenance_window", return_value=False),
            patch.object(loop_mod.asyncio, "sleep", side_effect=track_sleep),
        ):
            return await loop_mod.run_with_auto_continue(
                base_path=".",
                continue_from_checkpoint=False,
                max_minutes=350,
            )

    status = asyncio.run(_run())
    assert status == "drained"
    assert calls["n"] == 2
    assert sleeps == []


def test_run_with_auto_continue_sleeps_when_no_next_budget():
    """next aligned slice would be 0 minutes → sleep until after blackout."""
    import asyncio
    from unittest.mock import patch

    from pipeline import loop as loop_mod

    calls = {"n": 0}
    sleeps = []

    async def fake_iterate(**kwargs):
        calls["n"] += 1
        if calls["n"] == 1:
            return "runtime_budget_exceeded"
        return "drained"

    async def track_sleep(sec):
        sleeps.append(sec)

    async def _run():
        with (
            patch.object(loop_mod, "iterate_over_apps", side_effect=fake_iterate),
            patch.object(loop_mod, "effective_max_minutes", return_value=0),
            patch.object(loop_mod, "in_maintenance_window", return_value=False),
            patch.object(loop_mod, "seconds_until_after_blackout", return_value=12.0),
            patch.object(loop_mod.asyncio, "sleep", side_effect=track_sleep),
        ):
            return await loop_mod.run_with_auto_continue(
                base_path=".",
                continue_from_checkpoint=False,
                max_minutes=350,
            )

    status = asyncio.run(_run())
    assert status == "drained"
    assert calls["n"] == 2
    assert sleeps == [12.0]
