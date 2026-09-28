"""Schedule ladder for Store release-date fetches and PICS state verification.

Precision ladder (aligned with weekly / monthly / quarterly / yearly cadences):

* **open** (Coming soon, TBA, …) — once per **quarter** (first opportunity
  of the calendar quarter).
* **season / quarter** (Q2 2026, summer 2026, …) — once per **month** while
  inside the announced period, plus **+1 month** pad at the same monthly
  cadence; after that, **yearly**.
* **month** (March 2026) — once per **week** while inside that month, plus
  **+1 week** pad; after that, **yearly**.
* **day** (1 Sep 2007) — first opportunity **on/after** that day; if still
  unreleased later, **yearly**.
* **unparsed** — **yearly** safety net.

``get_changes_since`` still runs every PICS update and is independent of this
ladder. ``last_checked`` is the date we last touched release metadata for the
app (typically ``App.updated_at``'s UTC date); ``None`` means never checked.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from enum import Enum

_MONTHS = {
    "jan": 1,
    "january": 1,
    "feb": 2,
    "february": 2,
    "mar": 3,
    "march": 3,
    "apr": 4,
    "april": 4,
    "may": 5,
    "jun": 6,
    "june": 6,
    "jul": 7,
    "july": 7,
    "aug": 8,
    "august": 8,
    "sep": 9,
    "sept": 9,
    "september": 9,
    "oct": 10,
    "october": 10,
    "nov": 11,
    "november": 11,
    "dec": 12,
    "december": 12,
}

# Northern-hemisphere Steam-style season -> inclusive month range
_SEASONS = {
    "spring": (3, 5),
    "summer": (6, 8),
    "autumn": (9, 11),
    "fall": (9, 11),
    "winter": (12, 2),  # wraps year; handled specially
}

_OPEN = frozenset(
    {
        "coming soon",
        "tba",
        "tbd",
        "to be announced",
        "to be determined",
        "soon",
    }
)


class ReleasePrecision(str, Enum):
    OPEN = "open"
    SEASON_OR_QUARTER = "season_or_quarter"
    MONTH = "month"
    DAY = "day"
    UNPARSED = "unparsed"


@dataclass(frozen=True)
class ReleaseProjection:
    precision: ReleasePrecision
    # Inclusive announced window (month / quarter / season). None for open/day/unparsed.
    window_start: date | None = None
    window_end: date | None = None
    # Concrete day when precision is DAY.
    concrete_day: date | None = None


def _norm(raw: str | None) -> str | None:
    if raw is None:
        return None

    s = " ".join(str(raw).strip().split())

    return s or None


def classify_release_string(raw: str | None) -> ReleaseProjection:
    """Classify a Store/PICS release date string into the precision ladder."""
    s = _norm(raw)
    if s is None:
        return ReleaseProjection(ReleasePrecision.UNPARSED)

    low = s.lower().rstrip(".")
    if low in _OPEN:
        return ReleaseProjection(ReleasePrecision.OPEN)

    # ISO day
    m = re.fullmatch(r"(\d{4})-(\d{1,2})-(\d{1,2})", low)
    if m:
        try:
            d = date(int(m.group(1)), int(m.group(2)), int(m.group(3)))
            return ReleaseProjection(ReleasePrecision.DAY, concrete_day=d)
        except ValueError:
            return ReleaseProjection(ReleasePrecision.UNPARSED)

    # "21 Mar, 2024" / "1 September 2007"
    m = re.fullmatch(r"(\d{1,2})\s+([a-z]+)\s*,?\s*(\d{4})", low)
    if m and _MONTHS.get(m.group(2)):
        try:
            d = date(int(m.group(3)), _MONTHS[m.group(2)], int(m.group(1)))
            return ReleaseProjection(ReleasePrecision.DAY, concrete_day=d)
        except ValueError:
            return ReleaseProjection(ReleasePrecision.UNPARSED)

    # "Mar 21, 2024"
    m = re.fullmatch(r"([a-z]+)\s+(\d{1,2})\s*,?\s*(\d{4})", low)
    if m and _MONTHS.get(m.group(1)):
        try:
            d = date(int(m.group(3)), _MONTHS[m.group(1)], int(m.group(2)))
            return ReleaseProjection(ReleasePrecision.DAY, concrete_day=d)
        except ValueError:
            return ReleaseProjection(ReleasePrecision.UNPARSED)

    # Quarter: Q1 2026 / q2, 2025
    m = re.fullmatch(r"q([1-4])\s*,?\s*(\d{4})", low)
    if m:
        q, year = int(m.group(1)), int(m.group(2))
        start_month = {1: 1, 2: 4, 3: 7, 4: 10}[q]
        end_month = start_month + 2
        start = date(year, start_month, 1)
        end = date(year, end_month, _month_last_day(year, end_month))
        return ReleaseProjection(
            ReleasePrecision.SEASON_OR_QUARTER,
            window_start=start,
            window_end=end,
        )

    # Season + year: summer 2026
    m = re.fullmatch(r"(spring|summer|autumn|fall|winter)\s*,?\s*(\d{4})", low)
    if m:
        season, year = m.group(1), int(m.group(2))
        start, end = _season_window(season, year)
        return ReleaseProjection(
            ReleasePrecision.SEASON_OR_QUARTER,
            window_start=start,
            window_end=end,
        )

    # Month + year: "March 2026" / "Mar, 2026"
    m = re.fullmatch(r"([a-z]+)\s*,?\s*(\d{4})", low)
    if m and _MONTHS.get(m.group(1)):
        mon, year = _MONTHS[m.group(1)], int(m.group(2))
        start = date(year, mon, 1)
        end = date(year, mon, _month_last_day(year, mon))
        return ReleaseProjection(
            ReleasePrecision.MONTH,
            window_start=start,
            window_end=end,
        )

    # Year only -> treat as full-year window (bounded vague)
    m = re.fullmatch(r"(\d{4})", low)
    if m:
        year = int(m.group(1))
        return ReleaseProjection(
            ReleasePrecision.SEASON_OR_QUARTER,
            window_start=date(year, 1, 1),
            window_end=date(year, 12, 31),
        )

    return ReleaseProjection(ReleasePrecision.UNPARSED)


def _month_last_day(year: int, month: int) -> int:
    if month == 12:
        return 31

    return (date(year, month + 1, 1) - timedelta(days=1)).day


def _season_window(season: str, year: int) -> tuple[date, date]:
    lo, hi = _SEASONS[season]
    if season == "winter":
        # Dec year -> Feb year+1
        start = date(year, 12, 1)
        end = date(year + 1, 2, _month_last_day(year + 1, 2))

        return start, end

    start = date(year, lo, 1)
    end = date(year, hi, _month_last_day(year, hi))

    return start, end


def _add_one_month(d: date) -> date:
    """Last calendar day of the month after ``d``'s month (quarter/season pad end)."""
    if d.month == 12:
        y, m = d.year + 1, 1
    else:
        y, m = d.year, d.month + 1

    return date(y, m, _month_last_day(y, m))


def _quarter_start(d: date) -> date:
    return date(d.year, {1: 1, 2: 1, 3: 1, 4: 4, 5: 4, 6: 4, 7: 7, 8: 7, 9: 7, 10: 10, 11: 10, 12: 10}[d.month], 1)


def _week_start(d: date) -> date:
    # Monday-based week (ISO-ish); "earliest run of each week"
    return d - timedelta(days=d.weekday())


def _month_start(d: date) -> date:
    return date(d.year, d.month, 1)


def _year_start(d: date) -> date:
    return date(d.year, 1, 1)


def _not_yet_this_period(last_checked: date | None, period_start: date) -> bool:
    return last_checked is None or last_checked < period_start


def should_verify_release_state(
    raw: str | None,
    *,
    release_state: str | None,
    coming_soon: bool | None = None,
    today: date | None = None,
) -> bool:
    """Whether PICS should re-check ``release_state`` (cheap product-info probe).

    True when the app is still not marked released and either:

    * Store says ``coming_soon is False``, or
    * the stored date string is a concrete day on/before today, or
    * a month/quarter/season/year window has started (in or past window).

    Open-ended TBA / unparsed strings do not force verification by themselves.
    """
    if release_state == "released":
        return False

    if coming_soon is False:
        return True

    today = today or datetime.now(UTC).date()

    proj = classify_release_string(raw)
    if proj.precision == ReleasePrecision.DAY and proj.concrete_day is not None:
        return proj.concrete_day <= today

    return proj.window_start is not None and today >= proj.window_start


def should_refresh_release(
    raw: str | None,
    *,
    release_state: str | None,
    today: date | None = None,
    last_checked: date | None = None,
) -> bool:
    """Whether this unreleased app should get an extra release re-check today.

    ``last_checked`` is the UTC date of the last release-metadata touch
    (``None`` if never). Callers pass ``App.updated_at``'s date when that field
    reflects release probes reasonably enough for scheduling.
    """
    if release_state == "released":
        return False

    today = today or datetime.now(UTC).date()
    proj = classify_release_string(raw)

    if proj.precision == ReleasePrecision.OPEN:
        # earliest opportunity each calendar quarter
        return _not_yet_this_period(last_checked, _quarter_start(today))

    if proj.precision == ReleasePrecision.UNPARSED:
        return _not_yet_this_period(last_checked, _year_start(today))

    if proj.precision == ReleasePrecision.DAY:
        assert proj.concrete_day is not None

        if today < proj.concrete_day:
            return False
        # first check on/after the day
        if _not_yet_this_period(last_checked, proj.concrete_day):
            return True
        # still unreleased after that -> yearly safety net
        return _not_yet_this_period(last_checked, _year_start(today))

    # MONTH or SEASON_OR_QUARTER — windowed (+1 segment pad of same cadence)
    assert proj.window_start is not None and proj.window_end is not None
    if today < proj.window_start:
        return False

    # Pad closes the listed window fully: month -> +1 week; quarter/season -> +1 month
    if proj.precision == ReleasePrecision.MONTH:
        covered_end = proj.window_end + timedelta(days=7)
    else:
        covered_end = _add_one_month(proj.window_end)

    if today <= covered_end:
        if proj.precision == ReleasePrecision.MONTH:
            # once per week inside the month and the +1 week pad
            return _not_yet_this_period(last_checked, _week_start(today))
        # season / quarter / year-only: once per month inside window and +1 month pad
        return _not_yet_this_period(last_checked, _month_start(today))

    # fully past padded window, still not released -> yearly
    if last_checked is None or last_checked <= covered_end:
        return True

    return _not_yet_this_period(last_checked, _year_start(today))
