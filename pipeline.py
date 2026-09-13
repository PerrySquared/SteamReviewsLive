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
    - min_priority: int

2. Load current state
    - local  : read or create .db/info/steam_apps_info.db and ./checkpoints/checkpoint.json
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

4. Load checkpoint
    - If checkpoint.min_priority != current min_priority → reset completed_appids

5. Build work queue
    - Select from info.db where priority >= min_priority
    - If continue_from_checkpoint is true, exclude appids already in
        checkpoint.completed_appids
        - Order by appid ASC

6. For each app in the queue (until timestamp limit, if set):
    a. Remove any abandoned temporary fragment for this app
    b. Load recent entry frontier (timestamp) for the app from checkpoint
    c. Crawl new reviews until a known frontier is hit (or no more pages / safety limits)
    d. Pass the new reviews to writer.py (Writer class)
        - Writer creates/appends the correct db fragment
                (local path: db/apps/<appid>/<date>.db)
    e. Update frontier in checkpoint
    f. Recalculate and write new priority for this app only
                (based on review frequency / volume just observed)
    g. Write selected column of a few reviews into the recent entries of info.db
    g. Mark app as completed in checkpoint
                (local: save / remote: upload checkpoint.json)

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
        - Checkpoint format:
            {
                "base_path": str,
                "min_priority": int,
                "until_timestamp": int | null,
                "workspace": str,
                "last_completed_appid": int | null,
                "completed_appids": [int, ...],
                "updated_at": "ISO-8601"
            }
"""

import json
from datetime import UTC, datetime
from pathlib import Path
from typing import Literal

from sqlalchemy import delete, select

from crawler.crawler import ReviewsCrawler
from db.info_models import App, InfoDatabase, RecentEntry
from db.priority_calculator import PriorityCalculator
from db.writer import Writer

BASE_PATH = Path(__file__).resolve().parent
CHECKPOINT_FILENAME = "checkpoint.json"


def get_filtered_appids(
    workspace: Literal["local", "remote"],
    min_priority: int,
    base_path: str | Path,
):

    if workspace == "local":
        return get_filtered_appids_local(base_path, min_priority)
    if workspace == "remote":
        return get_filtered_appids_remote(base_path, min_priority)


def get_filtered_appids_local(base_path: str | Path, min_priority: int):
    info_db_path = Path(base_path) / "db" / "info" / "steam_apps_info.db"

    with InfoDatabase(info_db_path) as database, database.session() as session:
        rows = select(App.appid).where(App.priority >= min_priority).order_by(App.appid)

        return session.scalars(rows).all()


def get_filtered_appids_remote(base_path: str | Path, min_priority: int):
    pass


async def iterate_over_apps(
    base_path: str | Path = BASE_PATH,
    min_priority: int = 0,
    until_timestamp: int | None = None,
    workspace: Literal["local", "remote"] = "local",
    continue_from_checkpoint: bool = False,
    clear_run: bool = False,
):
    checkpoint = read_checkpoint(
        base_path,
        min_priority=min_priority,
        until_timestamp=until_timestamp,
        workspace=workspace,
    )
    if clear_run:
        checkpoint["completed_appids"] = []
        checkpoint["last_completed_appid"] = None
        checkpoint["updated_at"] = datetime.now(UTC).isoformat()

        _persist_checkpoint(checkpoint, base_path)

    appid_list = get_filtered_appids(workspace, min_priority, base_path) or []

    if continue_from_checkpoint:
        completed_appids = set(checkpoint["completed_appids"])
        appid_list = [appid for appid in appid_list if appid not in completed_appids]

    for appid in appid_list:
        discard_abandoned_fragment(appid, base_path)
        success = await gather_reviews_for_one_app(
            appid, base_path, workspace, until_timestamp
        )
        if success:
            write_checkpoint(
                appid,
                base_path,
                min_priority=min_priority,
                until_timestamp=until_timestamp,
                workspace=workspace,
            )


async def gather_reviews_for_one_app(
    appid: int,
    base_path: str | Path,
    workspace: Literal["local", "remote"],
    until_timestamp: int | None,
) -> bool:
    recent_reviews = []
    priority_calculator = PriorityCalculator(appid, base_path)

    async with Writer(appid, base_path, workspace) as writer, ReviewsCrawler() as crawler:
        async for page in crawler.fetch_app_reviews(appid, until_timestamp):
            priority_calculator.process_page(page)
            await writer.write_to_reviews_db(page)
            if not recent_reviews and page is not None:
                recent_reviews = page

    priority_value = priority_calculator.calculate_priority()
    priority_calculator.write_priority(priority_value)

    write_recent_entries(base_path, appid, recent_reviews)

    return True


def write_recent_entries(base_path, appid, page: list[dict]):
    info_db_path = Path(base_path) / "db" / "info" / "steam_apps_info.db"
    amount_of_stored_reviews = 5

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
    min_priority: int = 0,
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
    min_priority: int | None = None,
    until_timestamp: int | None = None,
    workspace: Literal["local", "remote"] | None = None,
) -> dict:
    """Read a checkpoint, creating or normalizing it when necessary."""
    checkpoint_path = _checkpoint_path(base_path)
    if not checkpoint_path.exists():
        checkpoint = _new_checkpoint(
            base_path,
            min_priority or 0,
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
    checkpoint.setdefault("min_priority", 0)
    checkpoint.setdefault("until_timestamp", None)
    checkpoint.setdefault("workspace", "local")
    checkpoint.setdefault("last_completed_appid", None)
    checkpoint.setdefault("completed_appids", [])
    checkpoint.setdefault("updated_at", datetime.now(UTC).isoformat())

    if min_priority is not None and checkpoint["min_priority"] != min_priority:
        checkpoint["min_priority"] = min_priority
        checkpoint["completed_appids"] = []
        checkpoint["last_completed_appid"] = None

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
    min_priority: int,
    until_timestamp: int | None,
    workspace: Literal["local", "remote"],
) -> dict:
    return {
        "base_path": str(Path(base_path).resolve()),
        "min_priority": min_priority,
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
