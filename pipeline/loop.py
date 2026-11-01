"""Core crawl loop: iterate apps and gather reviews for one app.

Remote (batch) mode writes into a single open merge file and publishes when:

* open batch size exceeds 5 GiB, or
* the pipeline exits safely (drain or max_minutes budget).

Each Hub publish is atomic: info.db + checkpoint.json [+ merged/*.db].
"""

from __future__ import annotations

import asyncio
import logging
import os
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, Literal, cast

from sqlalchemy import delete, select
from sqlalchemy.engine import CursorResult

from crawler.crawler import ReviewsCrawler
from db.info_models import InfoDatabase, RecentEntry, RunData
from db.open_batch import delete_app_from_open_batch, record_app_in_open_batch, strip_incomplete_apps_from_open_batch
from db.priority_calculator import PriorityCalculator
from db.writer import Writer
from pipeline import BASE_PATH
from pipeline.batch_store import (
    flush_batch,
    has_unpushed_local_merges,
    pending_exceeds_batch_limit,
    reconcile_remote_workspace,
    total_pending_batch_bytes,
)
from pipeline.checkpoint import _persist_checkpoint, read_checkpoint, write_checkpoint
from pipeline.hf_store import HfStore
from pipeline.queue import MaxPriority, MinPriority, get_filtered_appids
from pipeline.steam_maintenance import (
    MaintenanceWindow,
    default_window,
    effective_max_minutes,
    in_maintenance_window,
    seconds_until_after_blackout,
)

logger = logging.getLogger(__name__)

AMOUNT_OF_STORED_REVIEWS = 5
TRUSTED_FINISH_REASONS = frozenset({"exhausted_pages", "exhausted_cursor", "frontier_reached"})
# abs(counted - expected) > max(FLOOR, REL * expected) -> notable discrepancy
RUN_COUNT_MARGIN_FLOOR = 10
RUN_COUNT_MARGIN_REL = 0.001


class RunBudgetExceeded(Exception):
    pass


@dataclass
class GatherResult:
    """Crawl outcome for one app."""

    trusted: bool
    wrote_batch_data: bool
    until_timestamp: int | None
    recent_reviews: list[dict]
    counted_this_run: int
    steam_total_this_run: int | None
    finish_reason: str | None
    priority_calculator: PriorityCalculator


async def iterate_over_apps(
    base_path: str | Path = BASE_PATH,
    min_priority: MinPriority = None,
    max_priority: MaxPriority = None,
    include_unprioritized: bool = False,
    until_timestamp_global: int | None = None,
    workspace: Literal["local", "remote"] = "local",
    continue_from_checkpoint: bool = False,
    clear_run: bool = False,
    clear_recent_entries: bool = False,
    set_appid_list: list[int] | None = None,
    max_minutes: int | None = None,
    hf_repo: str | None = None,
    steam_maintenance_window: MaintenanceWindow | None = None,
    steam_maint_margin_minutes: float = 30.0,
    pics_reserve_minutes: float = 0.0,
) -> str:
    start_time = datetime.now(UTC)
    store: HfStore | None = None
    maintenance_window = steam_maintenance_window if steam_maintenance_window is not None else default_window()

    # always cap budget so the slice ends before the weekly Steam blackout
    capped = effective_max_minutes(
        max_minutes,
        margin_minutes=steam_maint_margin_minutes,
        pics_reserve_minutes=pics_reserve_minutes,
        now=start_time,
        window=maintenance_window,
    )
    logger.info(
        "steam maintenance alignment: requested_max_minutes=%s effective_max_minutes=%s (margin=%s pics_reserve=%s)",
        max_minutes,
        capped,
        steam_maint_margin_minutes,
        pics_reserve_minutes,
    )

    max_minutes = capped

    if not (os.environ.get("STEAM_WEBAPI_KEY") or "").strip():
        logger.warning(
            "STEAM_WEBAPI_KEY is unset; Steam reviews API will run without a publisher key "
            "(lower rate limits might apply)"
        )

    if workspace == "remote":
        if not hf_repo:
            raise ValueError("workspace='remote' requires hf_repo (CLI: --hf-repo user/dataset-name)")

        has_hf_token = bool(os.environ.get("HF_TOKEN"))
        has_oidc = bool(os.environ.get("HF_OIDC_RESOURCE"))
        if not has_hf_token and not has_oidc:
            raise ValueError("workspace='remote' requires HF auth: set HF_TOKEN, or HF_OIDC_RESOURCE for GHA")

        store = HfStore(hf_repo)
        logger.info("HF auth mode: %s", store.auth_mode_hint())
        store.ensure_repo()
        # prefer local when it is strictly ahead and fragments match; else Hub
        reconcile_remote_workspace(
            store,
            base_path,
            min_priority=min_priority,
            max_priority=max_priority,
            include_unprioritized=include_unprioritized,
            until_timestamp=until_timestamp_global,
            workspace=workspace,
        )

    # one load after reconcile (remote) or at once (local)
    checkpoint = read_checkpoint(
        base_path,
        min_priority=min_priority,
        max_priority=max_priority,
        include_unprioritized=include_unprioritized,
        until_timestamp=until_timestamp_global,
        workspace=workspace,
    )

    if workspace == "remote":
        # drop incomplete apps from open .tmp before any freeze/publish (OOM/kill)
        stripped = strip_incomplete_apps_from_open_batch(
            base_path,
            set(checkpoint.get("completed_appids") or []),
        )
        if stripped:
            logger.warning(
                "open batch: stripped incomplete appids before freeze/publish: %s",
                stripped,
            )

        # local *.db left after a failed upload: retry before more crawling
        if has_unpushed_local_merges(base_path):
            logger.info("retrying publish of local finished merge(s) before crawl")
            flush_batch(base_path, store=store)

    if clear_recent_entries:
        cleared = clear_recent_entries_for_apps(
            base_path,
            appids=set_appid_list,
        )
        logger.warning("cleared %s recent_entries", cleared)

    if clear_run:
        checkpoint["completed_appids"] = []
        checkpoint["last_completed_appid"] = None
        checkpoint["updated_at"] = datetime.now(UTC).isoformat()
        _persist_checkpoint(checkpoint, base_path)

    if set_appid_list is None:
        appid_list = get_filtered_appids(base_path, min_priority, max_priority, include_unprioritized) or []
    else:
        appid_list = set_appid_list

    if continue_from_checkpoint:
        completed_appids = set(checkpoint["completed_appids"])
        appid_list = [appid for appid in appid_list if appid not in completed_appids]

    budget_hit = False
    for appid in appid_list:
        try:
            # wall-clock budget: refuse to start / continue this app past max_minutes
            handle_runtime_limits(start_time, max_minutes, appid)

            result = await gather_reviews_for_one_app(
                appid,
                base_path,
                until_timestamp_global,
                start_time,
                max_minutes,
            )

            if not result.trusted:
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
            if result.wrote_batch_data and result.recent_reviews:
                write_recent_entries(base_path, appid, result.recent_reviews)

            # zero-review trusted finish: mark open batch before checkpoint so a
            # crash cannot leave completed_appids without a batch marker (reconcile
            # would prefer Hub). if we die after marker only, strip_incomplete removes it.
            if result.trusted and not result.wrote_batch_data:
                record_app_in_open_batch(base_path, appid)

            write_checkpoint(
                appid,
                base_path,
                min_priority=min_priority,
                max_priority=max_priority,
                include_unprioritized=include_unprioritized,
                until_timestamp=until_timestamp_global,
                workspace=workspace,
            )

            if result.wrote_batch_data:
                pending_giB = total_pending_batch_bytes(base_path) / (1024**3)
                logger.info(
                    "appid=%s written to open batch (pending≈%.2f GiB)",
                    appid,
                    pending_giB,
                )
                if pending_exceeds_batch_limit(base_path):
                    logger.info("open batch exceeds size limit; flushing")
                    flush_batch(base_path, store=store)

        except RunBudgetExceeded:
            budget_hit = True
            break

    # safe exit: finish .tmp and/or retry publish of local *.db; remote also publishes checkpoint
    if has_unpushed_local_merges(base_path):
        logger.info(
            "safe exit: flushing open/frozen batch (pending_write≈%.2f GiB)",
            total_pending_batch_bytes(base_path) / (1024**3),
        )
        flush_batch(base_path, store=store)

    elif store is not None:
        logger.info("safe exit: publishing info + checkpoint")
        flush_batch(base_path, store=store, publish_if_empty=True)

    # full iteration finished: completed_appids is only in-pass progress, not lifetime.
    # clear so the next initial/update run can revisit apps; unpushed work from a
    # budget stop keeps completed_appids for continue_from_checkpoint.
    if not budget_hit:
        if store is not None and has_unpushed_local_merges(base_path):
            # remote only: write finished but Hub upload still pending
            logger.warning(
                "local merge still unpushed after safe exit; keeping completed_appids and not marking fully drained"
            )
            return "runtime_budget_exceeded"

        _clear_completed_appids_after_successful_iteration(
            base_path,
            min_priority=min_priority,
            max_priority=max_priority,
            include_unprioritized=include_unprioritized,
            until_timestamp=until_timestamp_global,
            workspace=workspace,
            store=store,
        )

    return "runtime_budget_exceeded" if budget_hit else "drained"


async def run_with_auto_continue(
    *,
    base_path: str | Path = BASE_PATH,
    min_priority: MinPriority = None,
    max_priority: MaxPriority = None,
    include_unprioritized: bool = False,
    until_timestamp_global: int | None = None,
    workspace: Literal["local", "remote"] = "local",
    continue_from_checkpoint: bool = False,
    clear_run: bool = False,
    clear_recent_entries: bool = False,
    set_appid_list: list[int] | None = None,
    max_minutes: int | None = None,
    hf_repo: str | None = None,
    steam_maintenance_window: MaintenanceWindow | None = None,
    steam_maint_margin_minutes: float = 30.0,
    pics_reserve_minutes: float = 0.0,
) -> str:
    """Run ``iterate_over_apps`` in slices until drained.

    Each slice always applies Steam maintenance alignment (budget ends before the
    weekly blackout). On ``runtime_budget_exceeded``, starts another slice with
    ``continue_from_checkpoint=True`` (abandoned apps are retried). Safe-exit
    already ran inside the finished slice.

    Sleep only when the next slice would have no usable budget (inside the
    blackout or only margin left). Mid-week ``max_minutes`` stops continue into
    the next slice immediately.

    Errors from ``iterate_over_apps`` propagate. ``KeyboardInterrupt`` during
    sleep propagates. Returns ``drained`` or the last non-retryable status.
    """
    maintenance_window = steam_maintenance_window if steam_maintenance_window is not None else default_window()
    first = True

    while True:
        status = await iterate_over_apps(
            base_path=base_path,
            min_priority=min_priority,
            max_priority=max_priority,
            include_unprioritized=include_unprioritized,
            until_timestamp_global=until_timestamp_global,
            workspace=workspace,
            continue_from_checkpoint=continue_from_checkpoint if first else True,
            clear_run=clear_run if first else False,
            clear_recent_entries=clear_recent_entries if first else False,
            set_appid_list=set_appid_list,
            max_minutes=max_minutes,
            hf_repo=hf_repo,
            steam_maintenance_window=maintenance_window,
            steam_maint_margin_minutes=steam_maint_margin_minutes,
            pics_reserve_minutes=pics_reserve_minutes if first else 0.0,
        )
        first = False

        if status != "runtime_budget_exceeded":
            return status

        # sleep only when the next aligned slice would be empty / in blackout
        if in_maintenance_window(window=maintenance_window):
            need_maintenance_sleep = True
        else:
            next_budget = effective_max_minutes(
                max_minutes,
                margin_minutes=steam_maint_margin_minutes,
                pics_reserve_minutes=0.0,
                window=maintenance_window,
            )
            need_maintenance_sleep = next_budget is not None and next_budget <= 0

        if not need_maintenance_sleep:
            logger.info("budget stop: starting next slice immediately (continue_from_checkpoint, no maintenance wait)")
            continue

        sleep_seconds = seconds_until_after_blackout(
            window=maintenance_window,
            margin_minutes=steam_maint_margin_minutes,
        )
        if sleep_seconds <= 0:
            logger.info("budget stop: maintenance wait is zero; resuming immediately")
            continue

        hours = sleep_seconds / 3600.0

        logger.info(
            "budget stop: sleeping %.1fh until after Steam maintenance "
            "(margin=%s min), then continuing from checkpoint",
            hours,
            steam_maint_margin_minutes,
        )

        try:
            await asyncio.sleep(sleep_seconds)
        except asyncio.CancelledError:
            logger.warning("maintenance sleep cancelled")
            raise

        logger.info("maintenance wait finished; continuing crawl from checkpoint")


def _clear_completed_appids_after_successful_iteration(
    base_path: str | Path,
    *,
    min_priority: MinPriority,
    until_timestamp: int | None,
    workspace: Literal["local", "remote"],
    store: HfStore | None,
    max_priority: MaxPriority = None,
    include_unprioritized: bool = False,
) -> None:
    """reset in-pass progress after a drained run; publish empty completed to Hub when remote"""
    checkpoint = read_checkpoint(
        base_path,
        min_priority=min_priority,
        max_priority=max_priority,
        include_unprioritized=include_unprioritized,
        until_timestamp=until_timestamp,
        workspace=workspace,
    )
    if not checkpoint.get("completed_appids") and checkpoint.get("last_completed_appid") is None:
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
    """Crawl reviews into the shared open merge batch."""
    recent_reviews: list[dict] = []
    until_timestamp = (
        until_timestamp_global if until_timestamp_global is not None else get_recent_timestamp(base_path, appid)
    )
    at_least_one_write = False
    priority_calculator = PriorityCalculator(appid, base_path)
    counted_this_run = 0
    steam_total_this_run: int | None = None
    finish_reason: str | None = None

    async with (
        Writer(appid, base_path) as writer,
        ReviewsCrawler() as crawler,
    ):
        async for page in crawler.fetch_app_reviews(appid, until_timestamp):
            handle_runtime_limits(start_time, max_minutes, appid)

            if not page:
                continue

            priority_calculator.process_page(page)
            await writer.write_to_reviews_db(page)

            at_least_one_write = True

            if not recent_reviews:
                recent_reviews = page

        counted_this_run = crawler.reviews_counted
        steam_total_this_run = crawler.steam_reviews_total
        finish_reason = crawler.finish_reason

    # trusted finish even with zero pages so the app is checkpointed
    trusted = finish_reason in TRUSTED_FINISH_REASONS

    if not trusted and at_least_one_write:
        delete_app_from_open_batch(base_path, appid)
        at_least_one_write = False

    return GatherResult(
        trusted=trusted,
        wrote_batch_data=at_least_one_write,
        until_timestamp=until_timestamp,
        recent_reviews=recent_reviews,
        counted_this_run=counted_this_run,
        steam_total_this_run=steam_total_this_run,
        finish_reason=finish_reason,
        priority_calculator=priority_calculator,
    )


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
            result = session.execute(delete(RecentEntry).where(RecentEntry.appid.in_(appids)))
        session.commit()

        return int(cast(CursorResult[Any], result).rowcount or 0)


def handle_runtime_limits(
    start_time: datetime,
    max_minutes: int | None,
    appid: int,
) -> None:
    """Stop cleanly when the wall-clock budget is exhausted.

    Incomplete in-progress app rows are dropped via Writer/aexit; trusted apps
    already in the open batch are kept for safe-exit freeze/publish.
    """
    if max_minutes is None:
        return

    time_elapsed = datetime.now(UTC) - start_time
    if time_elapsed >= timedelta(minutes=max_minutes):
        logger.info(
            "appid=%s crawl budget hit (max_minutes=%s); exiting",
            appid,
            max_minutes,
        )
        raise RunBudgetExceeded()
