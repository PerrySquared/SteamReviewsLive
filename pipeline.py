"""Establishes the running order and logic for the reviews updater.

Supports two modes:
- local  : everything stays on disk (info.db, checkpoint.json, db fragments)
- remote : Hugging Face dataset is the source of truth (download → work → upload)

General flow is the same; only storage actions differ.


# ---------------------------------------------------------------------------
# Common steps (both local and remote)
# ---------------------------------------------------------------------------

1. Start pipeline with two arguments:
    - mode: "local" | "remote"
    - min_priority: MinPriority
        int                  → priority >= N (NULLs excluded)
        "all"                → every app
        "unprioritized"      → priority IS NULL only
        "<float>+unprioritized"→ priority IS NULL OR priority >= N

2. Load current state
    - local  : read or create db/info/steam_apps_info.db and checkpoints/checkpoint.json
    - remote : download info.db + checkpoint.json from Hugging Face

3. Run apps info updater (PICS / info_fetcher) [github actions]
    - Fetch latest apps + DLC / create them from scratch
    - Upsert into info.db
    - For every newly seen appid:
        if release_date is present and release_date <= today:
            set priority = high (e.g. 90)
        else:
            set priority depending on the time until release date
    - Existing apps' priorities are recalculated
    (seeding on insert is planned; until then use min_priority modes
     that include NULLs for cold starts)

4. Load checkpoint
    - If checkpoint.min_priority != current min_priority (canonical str)
      → reset completed_appids

5. Build work queue
    - Select from info.db according to min_priority mode (see above)
    - If continue_from_checkpoint is true, exclude appids already in
        checkpoint.completed_appids
    - Order by appid ASC

6. For each app in the queue (until a global run cutoff, if set):
    a. Remove any abandoned temporary fragment for this app
    b. Determine the app-level dedupe frontier for this app:
            the newest timestamp already present in that app's recent review cache,
            if any
    c. Crawl reviews until either:
            - the global run cutoff timestamp is reached, or
            - the app-level dedupe frontier is encountered, or
            - no more pages / safety limits are reached
    d. Pass the new reviews to writer.py (Writer class)
        - Writer creates/appends the correct db fragment
                (local path: db/apps/<appid>/<date>.db)
        - If zero reviews were written, discard the empty fragment
    e. Recalculate and write new priority for this app only
                (observed rate, or 0.0 when no usable interval)
    f. If any reviews were written, refresh recent-entry cache for info.db
    g. Mark app as completed in checkpoint
                (local: save / remote: upload checkpoint.json)

    Notes on cutoffs:
        - until_timestamp_global is a job-wide limit applied across all apps;
          it's not a per-app resume cursor.
        - The app-level frontier is a soft dedupe boundary derived from the newest
          timestamp already seen for that app; it's used only to stop pagination
          once older reviews would be duplicated.
        - Because the API is cursor-based rather than timestamp-resumable, there is
          no exact per-app resume marker in the checkpoint.

7. If the job is about to hit time or max-apps limit: [to be implemented]
    - Do not mark the interrupted app completed
    - Exit; the next queue rebuild will retry it

8. If the queue is fully drained:
    - Reset completed_appids only when clear_run is requested for the next run

# ---------------------------------------------------------------------------
# Final storage actions
# ---------------------------------------------------------------------------

Local mode:
     - info.db and checkpoint.json are already on disk → nothing more to do
     - db fragments are already written by Writer

Remote mode (Hugging Face):
     - Upload the final info.db
     - Upload the final checkpoint.json
     - (db fragments were uploaded by the writer immediately after each app,
         or uploaded in a final batch - choose one strategy and stay consistent)

# ---------------------------------------------------------------------------
# Notes
# ---------------------------------------------------------------------------

        - Priority is updated one-by-one right after a successful app crawl.
            No separate recalculate-priorities job is required.
        - writer.py owns all reviews-DB writing logic (db fragment naming,
            schema, optional local cache, and in remote mode the HF upload of the fragment).
        - There are two different cutoff concepts in play:
            1. until_timestamp_global: a run-wide cap for all apps in the current batch
            2. app recent-entry frontier: newest timestamp already observed for one app,
               which is used as a dedupe boundary during pagination
        - The app frontier is not a full per-app checkpoint cursor; it is a heuristic
            used to stop paginating when old reviews would begin repeating.
        - Checkpoint format:
            {
                "base_path": str,
                "min_priority": str,   # canonical, e.g. "0", "all", "0+unprioritized"
                "until_timestamp": int | null,
                "workspace": str,
                "last_completed_appid": int | null,
                "completed_appids": [int, ...],
                "updated_at": "ISO-8601"
            }
"""

import argparse
import asyncio
import json
import sys
from datetime import UTC, datetime
from pathlib import Path
from typing import Literal

from sqlalchemy import delete, or_, select

from crawler.crawler import ReviewsCrawler
from db.info_models import App, InfoDatabase, RecentEntry
from db.priority_calculator import PriorityCalculator
from db.writer import Writer

BASE_PATH = Path(__file__).resolve().parent
CHECKPOINT_FILENAME = "checkpoint.json"

# int | "all" | "unprioritized" | "<float>+unprioritized"
MinPriority = float | str


def parse_min_priority(value: MinPriority) -> tuple[str, float | None]:
    """Return (mode, threshold). threshold is None when unused."""
    if value == "all":
        return "all", None
    if value == "unprioritized":
        return "unprioritized", None
    if isinstance(value, float):
        return "threshold", value
    if isinstance(value, str) and value.endswith("+unprioritized"):
        head = value[: -len("+unprioritized")]
        return "threshold_or_null", float(head)
    if isinstance(value, str):
        # plain int as string (e.g. from CLI / JSON): "0", "50"
        return "threshold", float(value)
    raise ValueError(f"invalid min_priority: {value!r}")


def get_filtered_appids(
    workspace: Literal["local", "remote"],
    min_priority: MinPriority,
    base_path: str | Path,
):
    if workspace == "local":
        return get_filtered_appids_local(base_path, min_priority)
    if workspace == "remote":
        return get_filtered_appids_remote(base_path, min_priority)


def _appids_query(min_priority: MinPriority):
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


def get_filtered_appids_local(base_path: str | Path, min_priority: MinPriority):
    info_db_path = Path(base_path) / "db" / "info" / "steam_apps_info.db"
    with InfoDatabase(info_db_path) as database, database.session() as session:
        return session.scalars(_appids_query(min_priority)).all()


def get_filtered_appids_remote(base_path: str | Path, min_priority: MinPriority):
    pass


async def iterate_over_apps(
    base_path: str | Path = BASE_PATH,
    min_priority: MinPriority = 0,
    # cutoff timestamp for every app during iteration
    until_timestamp_global: int | None = None,
    workspace: Literal["local", "remote"] = "local",
    continue_from_checkpoint: bool = False,
    clear_run: bool = False,
    set_appid_list: list[int] | None = None,
):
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

    # if no static appid list is provided, normal flow is used
    if set_appid_list is None:
        appid_list = get_filtered_appids(workspace, min_priority, base_path) or []
    else:
        appid_list = set_appid_list

    if continue_from_checkpoint:
        completed_appids = set(checkpoint["completed_appids"])
        appid_list = [appid for appid in appid_list if appid not in completed_appids]

    for appid in appid_list:
        discard_abandoned_fragment(appid, base_path)
        success = await gather_reviews_for_one_app(
            appid, base_path, workspace, until_timestamp_global
        )
        if success:
            write_checkpoint(
                appid,
                base_path,
                min_priority=min_priority,
                until_timestamp=until_timestamp_global,
                workspace=workspace,
            )


async def gather_reviews_for_one_app(
    appid: int,
    base_path: str | Path,
    workspace: Literal["local", "remote"],
    until_timestamp_global: int | None,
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
            if not page:
                continue

            priority_calculator.process_page(page)
            await writer.write_to_reviews_db(page)
            at_least_one_write = True
            if not recent_reviews:
                recent_reviews = page

    # discard the empty fragment that Writer just finalized
    if not at_least_one_write and writer.db_path.exists():
        writer.db_path.unlink(missing_ok=True)

    priority_value = priority_calculator.calculate_priority()
    priority_calculator.write_priority(priority_value)

    if at_least_one_write:
        write_recent_entries(base_path, appid, recent_reviews)

    return True


def get_recent_timestamp(base_path: str | Path, appid: int):
    """Get the most recent timestamp for an app (from info.db),
    if the app was successfully processed before.
    """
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
    amount_of_stored_reviews = 5  # More than 1 for redundancy (e.g. a missing field)

    recent_reviews = sorted(
        page,
        key=lambda review: review.get("timestamp_created", 0),
        reverse=True,
    )[:amount_of_stored_reviews]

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


def write_checkpoint(
    appid: int,
    base_path: str | Path = BASE_PATH,
    *,
    min_priority: MinPriority = 0,
    until_timestamp: int | None = None,
    workspace: Literal["local", "remote"] = "local",
) -> dict:
    """Persist an app after its crawl and review fragment succeed."""
    checkpoint = read_checkpoint(
        base_path,
        min_priority=min_priority,
        until_timestamp=until_timestamp,
        workspace=workspace,
    )
    checkpoint["until_timestamp"] = until_timestamp
    completed_appids = set(checkpoint["completed_appids"])
    completed_appids.add(int(appid))
    checkpoint["completed_appids"] = sorted(completed_appids)
    checkpoint["last_completed_appid"] = int(appid)

    checkpoint["updated_at"] = datetime.now(UTC).isoformat()

    _persist_checkpoint(checkpoint, base_path)

    return checkpoint


def read_checkpoint(
    base_path: str | Path = BASE_PATH,
    *,
    min_priority: MinPriority | None = None,
    until_timestamp: int | None = None,
    workspace: Literal["local", "remote"] | None = None,
) -> dict:
    """Read a checkpoint, creating or normalizing it when necessary."""
    checkpoint_path = _checkpoint_path(base_path)
    if not checkpoint_path.exists():
        checkpoint = _new_checkpoint(
            base_path,
            min_priority if min_priority is not None else 0,
            until_timestamp,
            workspace or "local",
        )
        _persist_checkpoint(checkpoint, base_path)

        return checkpoint

    try:
        checkpoint = json.loads(checkpoint_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as error:
        raise ValueError(f"invalid checkpoint file: {checkpoint_path}") from error

    if not isinstance(checkpoint, dict):
        raise TypeError(f"checkpoint must contain a JSON object: {checkpoint_path}")

    checkpoint.setdefault("base_path", str(Path(base_path).resolve()))
    checkpoint.setdefault("min_priority", "0")
    checkpoint.setdefault("until_timestamp", None)
    checkpoint.setdefault("workspace", "local")
    checkpoint.setdefault("last_completed_appid", None)
    checkpoint.setdefault("completed_appids", [])
    checkpoint.setdefault("updated_at", datetime.now(UTC).isoformat())

    if min_priority is not None:
        if str(checkpoint["min_priority"]) != str(min_priority):
            checkpoint["completed_appids"] = []
            checkpoint["last_completed_appid"] = None
        checkpoint["min_priority"] = str(min_priority)

    checkpoint["until_timestamp"] = until_timestamp

    if workspace is not None:
        checkpoint["workspace"] = workspace

    checkpoint["completed_appids"] = sorted(
        {int(appid) for appid in checkpoint["completed_appids"]}
    )
    checkpoint.pop("current_appid", None)

    _persist_checkpoint(checkpoint, base_path)

    return checkpoint


def _checkpoint_path(base_path: str | Path) -> Path:
    return Path(base_path) / "checkpoints" / CHECKPOINT_FILENAME


def _new_checkpoint(
    base_path: str | Path,
    min_priority: MinPriority,
    until_timestamp: int | None,
    workspace: Literal["local", "remote"],
) -> dict:
    return {
        "base_path": str(Path(base_path).resolve()),
        "min_priority": str(min_priority),
        "until_timestamp": until_timestamp,
        "workspace": workspace,
        "last_completed_appid": None,
        "completed_appids": [],
        "updated_at": datetime.now(UTC).isoformat(),
    }


def _persist_checkpoint(checkpoint: dict, base_path: str | Path) -> None:
    checkpoint_path = _checkpoint_path(base_path)
    checkpoint_path.parent.mkdir(parents=True, exist_ok=True)
    temporary_path = checkpoint_path.with_suffix(".json.tmp")
    temporary_path.write_text(
        json.dumps(checkpoint, indent=2) + "\n",
        encoding="utf-8",
    )
    temporary_path.replace(checkpoint_path)


# ------------------------------------------------------------------------------
#                                   CLI
# ------------------------------------------------------------------------------


def _parse_cli_min_priority(value: str) -> MinPriority:
    """Argparse type: validate min_priority and keep ints as ints when plain."""
    parse_min_priority(value)  # raises ValueError on bad input
    if value in {"all", "unprioritized"} or value.endswith("+unprioritized"):
        return value
    return int(value)


def _parse_appid_list(value: str) -> list[int]:
    """Comma-separated AppIDs, e.g. '730,570,440'."""
    parts = [p.strip() for p in value.split(",") if p.strip()]
    if not parts:
        raise argparse.ArgumentTypeError("appid list must not be empty")
    try:
        return [int(p) for p in parts]
    except ValueError as exc:
        raise argparse.ArgumentTypeError(
            f"invalid appid list {value!r}: expected comma-separated integers"
        ) from exc


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Crawl Steam reviews into local (or remote) DB fragments.",
    )
    parser.add_argument(
        "--base-path",
        type=Path,
        default=BASE_PATH,
        help="Project base path containing the db/ and checkpoints/ directories.",
    )
    parser.add_argument(
        "--workspace",
        choices=("local", "remote"),
        default="local",
        help="Storage mode (default: local).",
    )
    parser.add_argument(
        "--min-priority",
        type=_parse_cli_min_priority,
        default=0,
        help=(
            "Queue filter: integer threshold, 'all', 'unprioritized', "
            "or '<int>+unprioritized' (default: 0)."
        ),
    )
    parser.add_argument(
        "--until-timestamp",
        type=int,
        default=None,
        help="Global unix-timestamp cutoff applied to every app in this run.",
    )
    parser.add_argument(
        "--continue-from-checkpoint",
        dest="continue_from_checkpoint",
        action="store_true",
        help="Skip appids already listed in checkpoint.completed_appids.",
    )
    parser.add_argument(
        "--clear-run",
        action="store_true",
        help="Reset completed_appids before building the queue.",
    )
    parser.add_argument(
        "--appids",
        type=_parse_appid_list,
        default=None,
        help="Fixed AppID list (comma-separated). Overrides min-priority filter.",
    )

    args = parser.parse_args(argv)

    try:
        asyncio.run(
            iterate_over_apps(
                base_path=args.base_path,
                min_priority=args.min_priority,
                until_timestamp_global=args.until_timestamp,
                workspace=args.workspace,
                continue_from_checkpoint=args.continue_from_checkpoint,
                clear_run=args.clear_run,
                set_appid_list=args.appids,
            )
        )
    except (OSError, RuntimeError, ValueError, TypeError) as exc:
        print(f"error: {exc}", file=sys.stderr, flush=True)
        return 1

    return 0


if __name__ == "__main__":
    sys.exit(main())
