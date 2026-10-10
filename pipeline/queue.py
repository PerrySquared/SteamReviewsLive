"""Work-queue selection by min/max priority and optional unprioritized nulls.

Release gate (see ``_released_eligibility``):

* normal: ``release_state == "released"``
* **unknown state:** ``release_state IS NULL`` and not ``coming_soon``
* still excluded: explicit non-released states, ``coming_soon is True``

Priority filter (after release gate):

* At least one of min / max / include_unprioritized must be set (enforced by
  ``resolve_priority_filter`` / CLI).
* Defaults when only some are set:
  - only min → max = 1.0, no nulls
  - only max → min = 0.0, no nulls
  - only include_unprioritized → nulls only (no numeric predicate)
  - min+max → that band, nulls only if include_unprioritized
* Numeric bounds: ``priority >= min`` and ``priority <= max`` (inclusive).
* Nulls: never compared to min/max; only added when include_unprioritized.
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

from sqlalchemy import and_, or_, select

from db.info_models import App, InfoDatabase

# bounds are plain floats after resolve; None means that bound unused (nulls-only)
MinPriority = float | None
MaxPriority = float | None


@dataclass(frozen=True)
class PriorityFilter:
    """Resolved queue priority policy."""

    min_priority: float | None
    max_priority: float | None
    include_unprioritized: bool

    @property
    def numeric(self) -> bool:
        return self.min_priority is not None or self.max_priority is not None


def resolve_priority_filter(
    min_priority: float | None = None,
    max_priority: float | None = None,
    include_unprioritized: bool = False,
) -> PriorityFilter:
    """Apply defaults and require at least one priority-related input."""
    has_min = min_priority is not None
    has_max = max_priority is not None
    if not has_min and not has_max and not include_unprioritized:
        raise ValueError(
            "priority filter required: set --min-priority and/or --max-priority and/or --include-unprioritized"
        )

    if include_unprioritized and not has_min and not has_max:
        return PriorityFilter(None, None, True)

    lo = float(min_priority) if has_min else 0.0
    hi = float(max_priority) if has_max else 1.0
    if lo > hi:
        raise ValueError(f"min_priority ({lo}) > max_priority ({hi})")

    return PriorityFilter(lo, hi, include_unprioritized)


def _released_eligibility():
    """SQL clause: crawlable from a release-status perspective.

    Unknown state: NULL release_state is treated as released unless
    Store marked coming_soon=True.
    """
    # unknown release_state
    old_apps_null_state = and_(
        App.release_state.is_(None),
        or_(
            App.release_coming_soon.is_(None),
            App.release_coming_soon.is_(False),
        ),
    )

    return or_(App.release_state == "released", old_apps_null_state)


def _priority_clause(filter: PriorityFilter):
    if not filter.numeric:
        return App.priority.is_(None)

    numbered = and_(
        App.priority.is_not(None),
        App.priority >= filter.min_priority,
        App.priority <= filter.max_priority,
    )
    if filter.include_unprioritized:
        return or_(App.priority.is_(None), numbered)

    return numbered


def get_filtered_appids(
    base_path: str | Path,
    min_priority: float | None = None,
    max_priority: float | None = None,
    include_unprioritized: bool = False,
):
    filter = resolve_priority_filter(min_priority, max_priority, include_unprioritized)
    info_db_path = Path(base_path) / "db" / "info" / "steam_apps_info.db"

    with InfoDatabase(info_db_path) as database, database.session() as session:
        return session.scalars(
            select(App.appid).where(_released_eligibility()).where(_priority_clause(filter)).order_by(App.appid)
        ).all()
