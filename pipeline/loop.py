"""Core crawl loop: iterate apps and gather reviews for one app.

Remote (batch) mode accumulates fragments locally and publishes only when:

* pending fragment size exceeds 5 GiB, or
* the pipeline exits safely (drain or crawl budget reserved for merge).

Each Hub publish is atomic: info.db + checkpoint.json [+ merged/*.db].
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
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
from pipeline.batch_store import (
    DEFAULT_CONTINUE_THRESHOLD_MINUTES,
    DEFAULT_MERGE_RESERVE_MINUTES,
    crawl_budget_allows_another_app,
    flush_batch,
    list_pending_fragments,
    pending_exceeds_batch_limit,
    reconcile_remote_workspace,
    should_continue_after_merge,
    total_pending_fragment_bytes,
)
from pipeline.checkpoint import _persist_checkpoint, read_checkpoint, write_checkpoint
from pipeline.hf_store import HfStore
from pipeline.queue import MinPriority, get_filtered_appids

logger = logging.getLogger(__name__)

AMOUNT_OF_STORED_REVIEWS = 5
TRUSTED_FINISH_REASONS = frozenset(
    {"exhausted_page", "exhausted_cursor", "frontier_reached"}
)
# abs(counted - expected) > max(FLOOR, REL * expected) -> notable discrepancy
RUN_COUNT_MARGIN_FLOOR = 10
RUN_COUNT_MARGIN_REL = 0.001


class RunBudgetExceeded(Exception):
    pass


@dataclass
class GatherResult:
    """Crawl outcome for one app."""

    trusted: bool
    fragment_path: Path | None
    until_timestamp: int | None
    recent_reviews: list[dict]
    counted_this_run: int
    steam_total_this_run: int | None
    finish_reason: str | None
    priority_calculator: PriorityCalculator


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
    merge_reserve_minutes: float = DEFAULT_MERGE_RESERVE_MINUTES,
    continue_threshold_minutes: float = DEFAULT_CONTINUE_THRESHOLD_MINUTES,
) -> str:
    start_time = datetime.now(UTC)
    store: HfStore | None = None

    if workspace == "remote":
        if not hf_repo:
            raise ValueError(
                "workspace='remote' requires hf_repo (CLI: --hf-repo user/dataset-name)"
            )

        store = HfStore(hf_repo)
        logger.info("HF auth mode: %s", store.auth_mode_hint())
        store.ensure_repo()
        # prefer local when it is strictly ahead and fragments match; else Hub
        reconcile_remote_workspace(
            store,
            base_path,
            min_priority=min_priority,
            until_timestamp=until_timestamp_global,
            workspace=workspace,
        )

    if clear_recent_entries:
        cleared = clear_recent_entries_for_apps(
            base_path,
            appids=set_appid_list,
        )
        logger.warning("cleared %s recent_entries", cleared)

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
        appid_list = get_filtered_appids(min_priority, base_path) or []
    else:
        appid_list = set_appid_list

    if continue_from_checkpoint:
        completed_appids = set(checkpoint["completed_appids"])
        appid_list = [appid for appid in appid_list if appid not in completed_appids]

    budget_hit = False
    for appid in appid_list:
        try:
            # reserve tail of the slice for merge; do not start an app we cannot finish + merge
            if not crawl_budget_allows_another_app(
                start_time,
                max_minutes,
                merge_reserve_minutes=merge_reserve_minutes,
            ):
                logger.info(
                    "crawl budget reserve hit (merge_reserve=%s min); "
                    "stopping before appid=%s",
                    merge_reserve_minutes,
                    appid,
                )
                budget_hit = True
                break

            handle_runtime_limits(start_time, max_minutes, appid, base_path)
            discard_abandoned_fragment(appid, base_path)

            result = await gather_reviews_for_one_app(
                appid,
                base_path,
                until_timestamp_global,
                start_time,
                max_minutes,
            )

            if not result.trusted:
                # drop partial/aborted fragments so local mode does not keep
                # orphans; remote start also reconciles, but same path is fine
                discard_fragment_tree(appid, base_path)
                continue

            # priority always: zero/no-new reviews = lowest priority
            priority_value = result.priority_calculator.calculate_priority()
            result.priority_calculator.write_priority(priority_value)

            # RunData is append-only history. only write when there is
            # API total_reviews, so a missing summary cannot insert total_new=0
            # and poison the next run's expected_this_run baseline
            if result.steam_total_this_run is not None:
                write_run_data(
                    base_path,
                    appid,
                    until_timestamp=result.until_timestamp,
                    counted_this_run=result.counted_this_run,
                    total_new=result.steam_total_this_run,
                    finish_reason=result.finish_reason or "unknown",
                )

            # RecentEntry requires newest-review rows from this crawl
            if result.fragment_path is not None and result.recent_reviews:
                write_recent_entries(base_path, appid, result.recent_reviews)

            write_checkpoint(
                appid,
                base_path,
                min_priority=min_priority,
                until_timestamp=until_timestamp_global,
                workspace=workspace,
            )

            # keep fragment; flush batch when size limit hit (local merge or remote publish)
            if result.fragment_path is not None:
                if not result.fragment_path.is_file():
                    raise RuntimeError(
                        f"trusted run missing fragment file (appid={appid})"
                    )

                pending_giB = total_pending_fragment_bytes(base_path) / (1024**3)

                logger.info(
                    "appid=%s fragment kept (pending≈%.2f GiB)",
                    appid,
                    pending_giB,
                )

                if pending_exceeds_batch_limit(base_path):
                    logger.info("pending fragments exceed batch limit; flushing batch")
                    flush_batch(base_path, store=store)

                    if not should_continue_after_merge(
                        start_time,
                        max_minutes,
                        continue_threshold_minutes=continue_threshold_minutes,
                        merge_reserve_minutes=merge_reserve_minutes,
                    ):
                        logger.info(
                            "after merge, remaining budget below continue threshold; "
                            "ending slice"
                        )
                        budget_hit = True
                        break

        except RunBudgetExceeded:
            budget_hit = True
            break

    # safe exit: residual merge; remote always flushes so Hub sees final checkpoint/info
    pending = list_pending_fragments(base_path)
    if pending:
        logger.info(
            "safe exit: flushing %s pending fragment(s) (%.2f GiB)",
            len(pending),
            total_pending_fragment_bytes(base_path) / (1024**3),
        )
        flush_batch(base_path, store=store)

    elif store is not None:
        logger.info("safe exit: publishing info + checkpoint")
        flush_batch(base_path, store=store, publish_if_empty=True)

    # full iteration finished: completed_appids is only in-pass progress, not lifetime.
    # clear, so the next initial/update run can revisit apps; unpushed work from a
    # budget stop keeps completed_appids for continue_from_checkpoint
    if not budget_hit:
        _clear_completed_appids_after_successful_iteration(
            base_path,
            min_priority=min_priority,
            until_timestamp=until_timestamp_global,
            workspace=workspace,
            store=store,
        )

    return "runtime_budget_exceeded" if budget_hit else "drained"


def _clear_completed_appids_after_successful_iteration(
    base_path: str | Path,
    *,
    min_priority: MinPriority,
    until_timestamp: int | None,
    workspace: Literal["local", "remote"],
    store: HfStore | None,
) -> None:
    """reset in-pass progress after a drained run; publish empty completed to Hub when remote"""
    checkpoint = read_checkpoint(
        base_path,
        min_priority=min_priority,
        until_timestamp=until_timestamp,
        workspace=workspace,
    )
    if (
        not checkpoint.get("completed_appids")
        and checkpoint.get("last_completed_appid") is None
    ):
        return

    checkpoint["completed_appids"] = []
    checkpoint["last_completed_appid"] = None
    checkpoint["updated_at"] = datetime.now(UTC).isoformat()
    _persist_checkpoint(checkpoint, base_path)
    logger.info("iteration drained: cleared completed_appids for next run")

    if store is not None:
        logger.info("publishing cleared checkpoint to Hub")
        flush_batch(base_path, store=store, publish_if_empty=True)


async def gather_reviews_for_one_app(
    appid: int,
    base_path: str | Path,
    until_timestamp_global: int | None,
    start_time: datetime,
    max_minutes: int | None,
) -> GatherResult:
    """Crawl reviews into a local fragment."""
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
        ReviewsCrawler() as crawler,
    ):
        async for page in crawler.fetch_app_reviews(appid, until_timestamp):
            handle_runtime_limits(start_time, max_minutes, appid, base_path)

            if not page:
                continue

            priority_calculator.process_page(page)
            await writer.write_to_reviews_db(page)

            at_least_one_write = True

            # first page (cursor="*") for RecentEntry frontier later
            if not recent_reviews:
                recent_reviews = page

        counted_this_run = crawler.reviews_counted
        steam_total_this_run = crawler.steam_reviews_total
        finish_reason = crawler.finish_reason

    if not at_least_one_write and writer.db_path.exists():
        writer.db_path.unlink(missing_ok=True)
    elif at_least_one_write:
        fragment_path = writer.db_path

    # trusted finish even with zero pages (no reviews / no new reviews) so the
    # app is checkpointed and not retried forever this cadence
    trusted = finish_reason in TRUSTED_FINISH_REASONS

    return GatherResult(
        trusted=trusted,
        fragment_path=fragment_path if at_least_one_write else None,
        until_timestamp=until_timestamp,
        recent_reviews=recent_reviews,
        counted_this_run=counted_this_run,
        steam_total_this_run=steam_total_this_run,
        finish_reason=finish_reason,
        priority_calculator=priority_calculator,
    )


def discard_fragment_tree(appid: int, base_path: str | Path) -> None:
    """Delete all fragment files for an app (including .db.tmp) and empty dir."""
    fragment_directory = Path(base_path) / "db" / "apps" / str(appid)

    if not fragment_directory.is_dir():
        return

    for path in fragment_directory.glob("*"):
        if path.is_file():
            path.unlink(missing_ok=True)

    try:
        fragment_directory.rmdir()
    except OSError:
        pass


def discard_all_local_fragments(base_path: str | Path) -> None:
    """Remove any leftover db/apps/* fragments."""
    apps_root = Path(base_path) / "db" / "apps"

    if not apps_root.is_dir():
        return

    for app_dir in apps_root.iterdir():
        if app_dir.is_dir() and app_dir.name.isdigit():
            discard_fragment_tree(int(app_dir.name), base_path)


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
        logger.info("appid=%s scheduled restart; exiting", appid)
        discard_abandoned_fragment(appid, base_path)
        raise RunBudgetExceeded()
