"""Steam weekly maintenance scheduling helpers (UTC).

Valve typically touches Steam around Tuesday evening US time (often near
00:00 UTC Wednesday). Actual downtime is short; we treat a long weekly
blackout as a no-crawl zone and size each process's ``max_minutes`` so the
run ends *before* that blackout starts.

Default blackout: Tuesday 21:00 UTC → Wednesday 03:00 UTC (6 hours).
Duration must be >= 6 hours.

Usage at pipeline start::

    effective = effective_max_minutes(
        max_minutes=350,
        margin_minutes=30,
        pics_reserve_minutes=0,
    )
    # pass effective into the crawl loop as max_minutes
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

DEFAULT_WEEKDAY = 1  # Tuesday (Mon=0 … Sun=6)
DEFAULT_START_HOUR = 21
DEFAULT_START_MINUTE = 0
DEFAULT_DURATION_HOURS = 6.0
DEFAULT_MARGIN_MINUTES = 30.0


@dataclass(frozen=True)
class MaintenanceWindow:
    weekday: int = DEFAULT_WEEKDAY
    start_hour: int = DEFAULT_START_HOUR
    start_minute: int = DEFAULT_START_MINUTE
    duration_hours: float = DEFAULT_DURATION_HOURS

    def __post_init__(self) -> None:
        if not 0 <= self.weekday <= 6:
            raise ValueError(f"weekday must be 0..6, got {self.weekday}")
        if not 0 <= self.start_hour <= 23:
            raise ValueError(f"start_hour must be 0..23, got {self.start_hour}")
        if not 0 <= self.start_minute <= 59:
            raise ValueError(f"start_minute must be 0..59, got {self.start_minute}")
        if self.duration_hours < 6.0:
            raise ValueError(f"duration_hours must be >= 6 for safety, got {self.duration_hours}")


def default_window() -> MaintenanceWindow:
    return MaintenanceWindow(
        weekday=int(os.environ.get("STEAM_MAINT_WEEKDAY", str(DEFAULT_WEEKDAY))),
        start_hour=int(os.environ.get("STEAM_MAINT_START_HOUR", str(DEFAULT_START_HOUR))),
        start_minute=int(os.environ.get("STEAM_MAINT_START_MINUTE", str(DEFAULT_START_MINUTE))),
        duration_hours=float(os.environ.get("STEAM_MAINT_DURATION_HOURS", str(DEFAULT_DURATION_HOURS))),
    )


def _last_window_start(now: datetime, window: MaintenanceWindow) -> datetime:
    now = now.astimezone(UTC)
    days_since = (now.weekday() - window.weekday) % 7
    start_date = (now - timedelta(days=days_since)).date()
    start = datetime(
        start_date.year,
        start_date.month,
        start_date.day,
        window.start_hour,
        window.start_minute,
        tzinfo=UTC,
    )
    if start > now:
        start -= timedelta(days=7)
    return start


def in_maintenance_window(
    now: datetime | None = None,
    window: MaintenanceWindow | None = None,
) -> bool:
    window = window or default_window()
    now = (now or datetime.now(UTC)).astimezone(UTC)
    start = _last_window_start(now, window)
    end = start + timedelta(hours=window.duration_hours)
    return start <= now < end


def next_blackout_start(
    now: datetime | None = None,
    window: MaintenanceWindow | None = None,
) -> datetime:
    """UTC start of the next blackout (if currently inside, the *current* start)."""
    window = window or default_window()
    now = (now or datetime.now(UTC)).astimezone(UTC)
    start = _last_window_start(now, window)
    end = start + timedelta(hours=window.duration_hours)
    if now < start:
        return start
    if start <= now < end:
        return start
    return start + timedelta(days=7)


def minutes_until_blackout_start(
    now: datetime | None = None,
    window: MaintenanceWindow | None = None,
) -> float:
    """Minutes until the next blackout begins.

    0 if already inside the blackout (do not start crawl work).
    """
    window = window or default_window()
    now = (now or datetime.now(UTC)).astimezone(UTC)
    if in_maintenance_window(now, window):
        return 0.0
    start = next_blackout_start(now, window)
    return max(0.0, (start - now).total_seconds() / 60.0)


def effective_max_minutes(
    max_minutes: int | None,
    *,
    margin_minutes: float = DEFAULT_MARGIN_MINUTES,
    pics_reserve_minutes: float = 0.0,
    now: datetime | None = None,
    window: MaintenanceWindow | None = None,
) -> int | None:
    """Cap the crawl budget so the process ends before the weekly blackout.

    ``max_minutes`` is the operator ceiling (e.g. 350). Optional ``pics_reserve_minutes``
    is time already spent (or reserved) for PICS before the crawl.

    Returns:
      * ``0`` — already in blackout or not enough time left after margin/PICS
        (caller should skip crawl and only safe-exit if needed)
      * positive int — minutes the crawl may run
      * ``None`` only if ``max_minutes is None`` and maintenance alignment is off
        (this function always aligns; pass through is done by the caller)
    """
    window = window or default_window()
    now = now or datetime.now(UTC)
    until = minutes_until_blackout_start(now, window)
    usable = until - margin_minutes - max(0.0, pics_reserve_minutes)

    if usable <= 0:
        return 0

    usable_int = max(1, int(usable))  # at least 1 minute if any usable time
    if max_minutes is None:
        return usable_int
    return max(0, min(int(max_minutes), usable_int))


def blackout_end(
    now: datetime | None = None,
    window: MaintenanceWindow | None = None,
) -> datetime:
    """UTC end of the blackout that ``now`` should wait out.

    * Before the next window: end of that upcoming window.
    * Inside a window: end of the current window.
    * After this week's window: end of next week's window.
    """
    window = window or default_window()
    now = (now or datetime.now(UTC)).astimezone(UTC)
    start = _last_window_start(now, window)
    end = start + timedelta(hours=window.duration_hours)

    if now < start:
        return end
    if start <= now < end:
        return end
    next_start = start + timedelta(days=7)

    return next_start + timedelta(hours=window.duration_hours)


def seconds_until_after_blackout(
    now: datetime | None = None,
    window: MaintenanceWindow | None = None,
    *,
    margin_minutes: float = DEFAULT_MARGIN_MINUTES,
) -> float:
    """Seconds to sleep so we resume after blackout end + margin."""
    window = window or default_window()
    now = (now or datetime.now(UTC)).astimezone(UTC)
    target = blackout_end(now, window) + timedelta(minutes=max(0.0, margin_minutes))

    return max(0.0, (target - now).total_seconds())
