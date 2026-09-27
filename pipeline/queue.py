"""Work-queue selection by min_priority mode.

Release gate (see ``_released_eligibility``):

* normal: ``release_state == "released"``
* **unknown state:** ``release_state IS NULL`` and not ``coming_soon`` —
  older PICS product info often omits ``releasestate`` even when the title has
  long since shipped (and may already have dates/reviews). Without this, those
  appids never enter the crawl queue.
* still excluded: explicit non-released states (e.g. prerelease), and
  ``coming_soon is True``.
"""

from __future__ import annotations

from pathlib import Path

from sqlalchemy import and_, or_, select

from db.info_models import App, InfoDatabase

# int | float | "all" | "unprioritized" | "<number>+unprioritized"
MinPriority = int | float | str


def parse_min_priority(value: MinPriority) -> tuple[str, float | None]:
    """Return (mode, threshold). threshold is None when unused."""
    if value == "all":
        return "all", None
    if value == "unprioritized":
        return "unprioritized", None
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        return "threshold", float(value)
    if isinstance(value, str) and value.endswith("+unprioritized"):
        head = value[: -len("+unprioritized")]
        return "threshold_or_null", float(head)
    if isinstance(value, str):
        return "threshold", float(value)
    raise ValueError(f"invalid min_priority: {value!r}")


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


def appids_query(min_priority: MinPriority):
    mode, threshold = parse_min_priority(min_priority)
    q = select(App.appid).where(_released_eligibility())

    if mode == "all":
        pass
    elif mode == "unprioritized":
        q = q.where(App.priority.is_(None))
    elif mode == "threshold":
        q = q.where(App.priority >= threshold)
    elif mode == "threshold_or_null":
        q = q.where(or_(App.priority.is_(None), App.priority >= threshold))
    else:
        raise ValueError(f"unknown min_priority mode: {mode!r}")

    return q.order_by(App.appid)


def get_filtered_appids(
    min_priority: MinPriority,
    base_path: str | Path,
):
    info_db_path = Path(base_path) / "db" / "info" / "steam_apps_info.db"

    with InfoDatabase(info_db_path) as database, database.session() as session:
        return session.scalars(appids_query(min_priority)).all()
