"""Work-queue selection by min_priority mode."""

from __future__ import annotations

from pathlib import Path
from typing import Literal

from sqlalchemy import or_, select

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
        # plain number as str
        return "threshold", float(value)
    raise ValueError(f"invalid min_priority: {value!r}")


def appids_query(min_priority: MinPriority):
    mode, threshold = parse_min_priority(min_priority)
    q = select(App.appid)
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
    workspace: Literal["local", "remote"],
    min_priority: MinPriority,
    base_path: str | Path,
):
    if workspace == "local":
        return get_filtered_appids_local(base_path, min_priority)
    if workspace == "remote":
        return get_filtered_appids_remote(base_path, min_priority)
    return None


def get_filtered_appids_local(base_path: str | Path, min_priority: MinPriority):
    info_db_path = Path(base_path) / "db" / "info" / "steam_apps_info.db"
    with InfoDatabase(info_db_path) as database, database.session() as session:
        return session.scalars(appids_query(min_priority)).all()


def get_filtered_appids_remote(base_path: str | Path, min_priority: MinPriority):
    # After HF mirror, the local info.db path is the working copy.
    return get_filtered_appids_local(base_path, min_priority)
