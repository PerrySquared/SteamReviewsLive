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
    "min_priority": int,
    "current_appid": int | null,
    "last_completed_appid": int | null,
    "completed_appids": [int, ...],
    "updated_at": "ISO-8601"
  }
"""

from pathlib import Path
from typing import Literal

from crawler.crawler import ReviewsCrawler
from db.writer import Writer


async def gather_reviews_for_one_app(
    appid: str, path: str | Path | None, workspace: Literal["local", "remote"] = "local"
):
    async with Writer(appid, path, workspace) as writer, ReviewsCrawler() as crawler:
        async for page in crawler.fetch_app_reviews(str(appid)):
            await writer.write_to_reviews_db(page)
