"""Core crawl loop: iterate apps and gather reviews for one app."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, Literal, cast

from sqlalchemy import delete, select
from sqlalchemy.engine import CursorResult

from crawler.crawler import ReviewsCrawler
from db.info_models import InfoDatabase, RecentEntry, RunData
from db.priority_calculator import PriorityCalculator
from db.writer import Writer
from pipeline import BASE_PATH
from pipeline.checkpoint import _persist_checkpoint, read_checkpoint, write_checkpoint
from pipeline.hf_store import HfStore
from pipeline.queue import MinPriority, get_filtered_appids

AMOUNT_OF_STORED_REVIEWS = 5
TRUSTED_FINISH_REASONS = frozenset(
    {"exhausted_page", "exhausted_cursor", "frontier_reached"}
)
# abs(counted - expected) > max(FLOOR, REL * expected) -> notable discrepancy
RUN_COUNT_MARGIN_FLOOR = 10
RUN_COUNT_MARGIN_REL = 0.001


class RunBudgetExceeded(Exception):
    pass


async def iterate_over_apps(
    base_path: str | Path = BASE_PATH,
    min_priority: MinPriority = 0,
    until_timestamp_global: int | None = None,
    workspace: Literal["local", "remote"] = "local",
    continue_from_checkpoint: bool = False,
    clear_run: bool = False,
    clear_recent_entries: bool = False,
    set_appid_list: list[int] | None = None,
    max_minutes: int | None = None,
    hf_repo: str | None = None,
    log_max_lines: int | None = None,
) -> str:
    start_time = datetime.now(UTC)
    store: HfStore | None = None

    if clear_recent_entries:
        cleared = clear_recent_entries_for_apps(
            base_path,
            appids=set_appid_list,
        )
        print(
            f"Warning: cleared {cleared} recent_entries. ",
            flush=True,
        )

    if workspace == "remote":
        if not hf_repo:
            raise ValueError(
                "workspace='remote' requires hf_repo (CLI: --hf-repo user/dataset-name)"
            )

        store = HfStore(hf_repo)
        print(f"HF auth mode: {store.auth_mode_hint()}", flush=True)
        store.ensure_repo()
        store.pull_workspace(base_path)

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
            handle_runtime_limits(start_time, max_minutes, appid, base_path)
            discard_abandoned_fragment(appid, base_path)

            success, fragment_path = await gather_reviews_for_one_app(
                appid,
                base_path,
                until_timestamp_global,
                start_time,
                max_minutes,
                log_max_lines=log_max_lines,
            )
            if success:
                write_checkpoint(
                    appid,
                    base_path,
                    min_priority=min_priority,
                    until_timestamp=until_timestamp_global,
                    workspace=workspace,
                )
                publish_remote_state(store, base_path, appid, fragment_path)

        except RunBudgetExceeded:
            budget_hit = True
            break

    publish_remote_state(store, base_path)

    return "runtime_budget_exceeded" if budget_hit else "drained"


async def gather_reviews_for_one_app(
    appid: int,
    base_path: str | Path,
    until_timestamp_global: int | None,
    start_time: datetime,
    max_minutes: int | None,
    log_max_lines: int | None = None,
) -> tuple[bool, Path | None]:
    recent_reviews: list[dict] = []
    until_timestamp = (
        until_timestamp_global
        if until_timestamp_global is not None
        else get_recent_timestamp(base_path, appid)
    )
    at_least_one_write = False
    priority_calculator = PriorityCalculator(appid, base_path)
    fragment_path: Path | None = None
    counted_this_run = 0
    steam_total_this_run: int | None = None
    finish_reason: str | None = None

    async with (
        Writer(appid, base_path) as writer,
        ReviewsCrawler(log_max_lines=log_max_lines) as crawler,
    ):
        async for page in crawler.fetch_app_reviews(appid, until_timestamp):
            handle_runtime_limits(start_time, max_minutes, appid, base_path)

            if not page:
                continue

            priority_calculator.process_page(page)
            await writer.write_to_reviews_db(page)

            at_least_one_write = True

            # capture the first fetched page (cursor="*") for a future reference
            if not recent_reviews:
                recent_reviews = page

        counted_this_run = crawler.reviews_counted
        steam_total_this_run = crawler.steam_reviews_total
        finish_reason = crawler.finish_reason

    if not at_least_one_write and writer.db_path.exists():
        writer.db_path.unlink(missing_ok=True)
    elif at_least_one_write:
        fragment_path = writer.db_path

    priority_value = priority_calculator.calculate_priority()
    priority_calculator.write_priority(priority_value)

    trusted = finish_reason in TRUSTED_FINISH_REASONS
    if trusted and at_least_one_write:
        write_recent_entries(base_path, appid, recent_reviews)

    if trusted and steam_total_this_run is not None:
        write_run_data(
            base_path,
            appid,
            until_timestamp=until_timestamp,
            counted_this_run=counted_this_run,
            total_new=steam_total_this_run,
            finish_reason=finish_reason or "unknown",
        )

    # Incomplete / aborted crawls are not checkpointed as success
    return trusted, fragment_path if trusted else None


def publish_remote_state(
    store: HfStore | None,
    base_path: str | Path,
    appid: int | None = None,
    fragment_path: Path | None = None,
) -> None:
    """Upload checkpoint + info.db; optionally one fragment, then delete it locally.

    No-op when store is None (local workspace).
    """
    if store is None:
        return

    if appid is not None and fragment_path is not None and fragment_path.is_file():
        store.publish_fragment(fragment_path, appid)
        fragment_path.unlink(missing_ok=True)

        try:
            fragment_path.parent.rmdir()
        except OSError:
            pass

    store.publish_checkpoint(base_path)
    store.publish_info_db(base_path)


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


def _count_margin(expected: int) -> int:
    return max(RUN_COUNT_MARGIN_FLOOR, int(RUN_COUNT_MARGIN_REL * max(expected, 0)))


def write_run_data(
    base_path: str | Path,
    appid: int,
    *,
    until_timestamp: int | None,
    counted_this_run: int,
    total_new: int,
    finish_reason: str,
) -> None:
    """Record one trusted crawl in run_data (history + discrepancy evidence)."""
    info_db_path = Path(base_path) / "db" / "info" / "steam_apps_info.db"

    with InfoDatabase(info_db_path) as database, database.session() as session:
        previous = session.scalar(
            select(RunData)
            .where(RunData.appid == appid)
            .order_by(RunData.recorded_at.desc(), RunData.id.desc())
            .limit(1)
        )
        total_old = int(previous.total_new) if previous is not None else 0
        total_counted_before = int(previous.total_counted) if previous is not None else 0
        expected_this_run = max(0, total_new - total_old)
        total_counted = total_counted_before + counted_this_run

        session.add(
            RunData(
                appid=appid,
                recorded_at=datetime.now(UTC),
                until_timestamp=until_timestamp,
                expected_this_run=expected_this_run,
                counted_this_run=counted_this_run,
                total_old=total_old,
                total_new=total_new,
                total_counted=total_counted,
                finish_reason=finish_reason,
            )
        )
        session.commit()

        # delta = abs(counted_this_run - expected_this_run)
        # if delta > _count_margin(expected_this_run):
        #     print(
        #         f"Warning: run_data discrepancy appid={appid} "
        #         f"expected_this_run={expected_this_run} counted_this_run={counted_this_run} "
        #         f"total_old={total_old} total_new={total_new} "
        #         f"finish_reason={finish_reason}",
        #         flush=True,
        #     )


def clear_recent_entries_for_apps(
    base_path: str | Path,
    appids: list[int] | None = None,
) -> int:
    """Delete recent_entries rows. If appids is None, clear all apps.

    Returns the number of rows deleted.
    """
    info_db_path = Path(base_path) / "db" / "info" / "steam_apps_info.db"

    with InfoDatabase(info_db_path) as database, database.session() as session:
        if appids is None:
            result = session.execute(delete(RecentEntry))
        else:
            result = session.execute(
                delete(RecentEntry).where(RecentEntry.appid.in_(appids))
            )
        session.commit()

        return int(cast(CursorResult[Any], result).rowcount or 0)


def handle_runtime_limits(
    start_time: datetime, max_minutes: int | None, appid: int, base_path: str | Path
):
    if max_minutes is None:
        return

    time_elapsed = datetime.now(UTC) - start_time
    if time_elapsed > timedelta(minutes=max_minutes):
        print(f"appid={appid}. Scheduled restart. Exiting...")
        discard_abandoned_fragment(appid, base_path)
        raise RunBudgetExceeded()
