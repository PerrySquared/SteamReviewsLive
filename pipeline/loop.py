"""Core crawl loop: iterate apps and gather reviews for one app."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Literal

from sqlalchemy import delete, select

from crawler.crawler import ReviewsCrawler
from db.info_models import InfoDatabase, RecentEntry
from db.priority_calculator import PriorityCalculator
from db.writer import Writer
from pipeline import BASE_PATH
from pipeline.checkpoint import _persist_checkpoint, read_checkpoint, write_checkpoint
from pipeline.queue import MinPriority, get_filtered_appids

AMOUNT_OF_STORED_REVIEWS = 5


class RunBudgetExceeded(Exception):
    pass


async def iterate_over_apps(
    base_path: str | Path = BASE_PATH,
    min_priority: MinPriority = 0,
    until_timestamp_global: int | None = None,
    workspace: Literal["local", "remote"] = "local",
    continue_from_checkpoint: bool = False,
    clear_run: bool = False,
    set_appid_list: list[int] | None = None,
    max_minutes: int | None = None,
) -> str:
    start_time = datetime.now(UTC)
    checkpoint = read_checkpoint(
        base_path,
        min_priority=min_priority,
        until_timestamp=until_timestamp_global,
        workspace=workspace,
    )
    if clear_run:
        checkpoint["completed_appids"] = []
        checkpoint["last_completed_appid"] = None
        checkpoint["updated_at"] = datetime.now(UTC).isoformat()
        _persist_checkpoint(checkpoint, base_path)

    if set_appid_list is None:
        appid_list = get_filtered_appids(workspace, min_priority, base_path) or []
    else:
        appid_list = set_appid_list

    if continue_from_checkpoint:
        completed_appids = set(checkpoint["completed_appids"])
        appid_list = [appid for appid in appid_list if appid not in completed_appids]

    budget_hit = False
    for appid in appid_list:
        try:
            handle_run_time_limits(start_time, max_minutes, appid, base_path)

            discard_abandoned_fragment(appid, base_path)

            success = await gather_reviews_for_one_app(
                appid,
                base_path,
                workspace,
                until_timestamp_global,
                start_time,
                max_minutes,
            )
            if success:
                write_checkpoint(
                    appid,
                    base_path,
                    min_priority=min_priority,
                    until_timestamp=until_timestamp_global,
                    workspace=workspace,
                )

        except RunBudgetExceeded:
            budget_hit = True
            break

    return "runtime_budget_exceeded" if budget_hit else "drained"


async def gather_reviews_for_one_app(
    appid: int,
    base_path: str | Path,
    workspace: Literal["local", "remote"],
    until_timestamp_global: int | None,
    start_time: datetime,
    max_minutes: int | None,
) -> bool:
    recent_reviews: list[dict] = []
    until_timestamp = (
        until_timestamp_global
        if until_timestamp_global is not None
        else get_recent_timestamp(base_path, appid)
    )
    at_least_one_write = False
    priority_calculator = PriorityCalculator(appid, base_path)

    async with Writer(appid, base_path, workspace) as writer, ReviewsCrawler() as crawler:
        async for page in crawler.fetch_app_reviews(appid, until_timestamp):
            handle_run_time_limits(start_time, max_minutes, appid, base_path)

            if not page:
                continue

            priority_calculator.process_page(page)
            await writer.write_to_reviews_db(page)
            at_least_one_write = True
            if not recent_reviews:
                recent_reviews = page

    if not at_least_one_write and writer.db_path.exists():
        writer.db_path.unlink(missing_ok=True)

    priority_value = priority_calculator.calculate_priority()
    priority_calculator.write_priority(priority_value)

    if at_least_one_write:
        write_recent_entries(base_path, appid, recent_reviews)

    return True


def get_recent_timestamp(base_path: str | Path, appid: int):
    """Most recent timestamp for an app from info.db, if processed before."""
    info_db_path = Path(base_path) / "db" / "info" / "steam_apps_info.db"

    with InfoDatabase(info_db_path) as database, database.session() as session:
        timestamps = session.scalars(
            select(RecentEntry.timestamp_created)
            .where(RecentEntry.appid == appid)
            .order_by(RecentEntry.timestamp_created.desc())
        )
        for timestamp in timestamps:
            if timestamp:
                return timestamp


def write_recent_entries(base_path: str | Path, appid: int, page: list[dict]):
    info_db_path = Path(base_path) / "db" / "info" / "steam_apps_info.db"

    recent_reviews = sorted(
        page,
        key=lambda review: review.get("timestamp_created", 0),
        reverse=True,
    )[:AMOUNT_OF_STORED_REVIEWS]

    with InfoDatabase(info_db_path) as database, database.session() as session:
        session.execute(delete(RecentEntry).where(RecentEntry.appid == appid))
        session.add_all(
            RecentEntry(
                appid=appid,
                recommendationid=str(review["recommendationid"]),
                steamid=str(review["author"]["steamid"]),
                timestamp_created=review["timestamp_created"],
                timestamp_updated=review["timestamp_updated"],
            )
            for review in recent_reviews
        )
        session.commit()


def discard_abandoned_fragment(appid: int, base_path: str | Path) -> None:
    fragment_directory = Path(base_path) / "db" / "apps" / str(appid)
    for fragment_path in fragment_directory.glob("*.db.tmp"):
        fragment_path.unlink(missing_ok=True)


def handle_run_time_limits(
    start_time: datetime, max_minutes: int | None, appid: int, base_path: str | Path
):
    if max_minutes is None:
        return

    time_elapsed = datetime.now(UTC) - start_time
    if time_elapsed > timedelta(minutes=max_minutes):
        print(f"appid={appid}. Scheduled restart. Exiting...")
        discard_abandoned_fragment(appid, base_path)
        raise RunBudgetExceeded()
