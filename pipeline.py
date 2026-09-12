"""Establishes the running order and logic for the reviews updater.

Supports two modes:
- local  : everything stays on disk (info.db, checkpoint.json, parquet fragments)
- remote : Hugging Face dataset is the source of truth (download → work → upload)

General flow is the same; only storage actions differ.


# ---------------------------------------------------------------------------
# Common steps (both local and remote)
# ---------------------------------------------------------------------------

1. Start pipeline with two arguments:
   - mode: "local" | "remote"
   - min_priority: int

2. Load current state
   - local  : read ./data/info.db and ./data/checkpoint.json (create if missing)
   - remote : download info.db + checkpoint.json from Hugging Face

3. Run apps info updater (PICS / info_fetcher)
   - Fetch latest apps + DLC
   - Upsert into info.db
   - For every newly seen appid:
       if release_date is present and release_date <= today:
           set priority = high (e.g. 90)
       else:
           set priority depending on the time until release date
   - Existing apps' priorities are recalculated

4. Load checkpoint
   - If checkpoint.min_priority != current min_priority → reset completed_appids
   - If checkpoint.current_appid is set → that game will be restarted from scratch
     (any partial fragment for it is discarded)

5. Build work queue
   - Select from info.db where priority >= min_priority
   - Exclude appids already in checkpoint.completed_appids
   - Order by priority DESC
   - Put interrupted current_appid first (if still in queue)

6. For each app in the queue (until time/app limit):
   a. Write checkpoint with current_appid = this app
      (local: save file / remote: upload checkpoint.json)
   b. Load recent entry frontier for the app from info.db
   c. Crawl new reviews until a known frontier recommendationid is hit
      (or no more pages / safety limits)
   d. Pass the new reviews to writer.py (Writer class)
      - Writer creates/appends the correct parquet fragment
        (local path: data/reviews/<appid>/<date>.parquet)
   e. Update RecentEntry frontier in info.db
   f. Recalculate and write new priority for this app only
      (based on review frequency / volume just observed)
   g. Mark app as completed in checkpoint
      (local: save / remote: upload checkpoint.json)

7. If the job is about to hit time or max-apps limit:
   - Leave current_appid set (so next run restarts that game cleanly)
   - Exit

8. If the queue is fully drained:
   - Reset completed_appids in checkpoint

# ---------------------------------------------------------------------------
# Final storage actions
# ---------------------------------------------------------------------------

Local mode:
- info.db and checkpoint.json are already on disk → nothing more to do
- parquet fragments are already written by Writer

Remote mode (Hugging Face):
- Upload the final info.db
- Upload the final checkpoint.json
- (Parquet fragments were uploaded by the writer immediately after each app,
   or uploaded in a final batch - choose one strategy and stay consistent)

# ---------------------------------------------------------------------------
# Notes
# ---------------------------------------------------------------------------

- Priority is updated one-by-one right after a successful app crawl.
  No separate recalculate-priorities job is required.
- writer.py owns all reviews-DB writing logic (parquet fragment naming,
  schema, optional local cache, and in remote mode the HF upload of the fragment).
- Checkpoint format:
  {
    "base_path": str,
    "min_priority": int,
    "until_timestamp": int | null,
    "workspace": str,
    "current_appid": int,
    "last_completed_appid": int | null,
    "completed_appids": [int, ...],
    "updated_at": "ISO-8601"
  }
"""

from pathlib import Path
from typing import Literal

from sqlalchemy import select

from crawler.crawler import ReviewsCrawler
from db.info_models import App, InfoDatabase
from db.priority_calculator import PriorityCalculator
from db.writer import Writer

BASE_PATH = Path(__file__).resolve().parent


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
):
    appid_list = get_filtered_appids(workspace, min_priority, base_path)

    if appid_list:
        if continue_from_checkpoint:
            checkpoint_app = read_checkpoint()
            appid_list = appid_list[appid_list.index(checkpoint_app) :]

        for appid in appid_list:
            success = await gather_reviews_for_one_app(
                appid, base_path, workspace, until_timestamp
            )
            if success:
                write_checkpoint(appid)


async def gather_reviews_for_one_app(
    appid: int,
    base_path: str | Path,
    workspace: Literal["local", "remote"],
    until_timestamp: int | None,
) -> bool:
    priority_calculator = PriorityCalculator()

    async with Writer(appid, base_path, workspace) as writer, ReviewsCrawler() as crawler:
        async for page in crawler.fetch_app_reviews(appid, until_timestamp):
            priority_calculator.process_page(page)
            write_recent_entries(page)
            await writer.write_to_reviews_db(page)

    priority_value = priority_calculator.calculate_priority()
    priority_calculator.write_priority(priority_value)

    return True


def write_recent_entries(page):
    pass


def write_checkpoint(appid: int):
    pass


def read_checkpoint():
    pass
