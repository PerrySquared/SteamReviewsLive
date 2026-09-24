"""Reviews pipeline: queue selection, crawl loop, checkpointing, CLI.

Supports two modes:
- local  : everything stays on disk (info.db, checkpoint.json, open/frozen merge batches)
- remote : Hugging Face dataset is the source of truth (reconcile → work → atomic publish)

Reviews for all apps in a slice share one open merge batch under
``db/merged/<ts>.db.tmp``. On flush the open file is renamed to ``*.db``
(write complete). Remote publish commits info + checkpoint [+ every frozen
``merged/*.db``] in one Hub transaction; failure leaves local ``*.db`` for
retry. Successful remote publish deletes those local frozen files.

# ------------------------------------------------------
# Common steps (both local and remote)
# ------------------------------------------------------

1. Start pipeline with:
    - workspace: "local" | "remote"
    - min_priority: MinPriority
        int / float              → priority >= N (NULLs excluded)
        "all"                    → every app
        "unprioritized"          → priority IS NULL only
        "<float>+unprioritized"  → priority IS NULL OR priority >= N

2. Load current state
    - local  : read or create db/info/steam_apps_info.db and checkpoints/checkpoint.json
    - remote : reconcile local vs Hub (prefer local only when strictly ahead and
      open/frozen batches cover every extra completed appid; otherwise prefer Hub
      and discard the open batch). Retry publish of any leftover local ``*.db``.

3. Run apps info updater (PICS / info_fetcher) [github actions / separate job]
    - Fetch latest apps + DLC / create them from scratch
    - Upsert into info.db
    - New and existing apps get priority from release timing / recalculation
    - Cold starts: use min_priority modes that include NULLs (e.g. ``0+unprioritized``)

4. Load checkpoint
    - If checkpoint.min_priority != current min_priority (canonical str)
      → reset completed_appids

5. Build work queue
    - Select from info.db according to min_priority mode (see above)
    - If continue_from_checkpoint is true, exclude appids already in
        checkpoint.completed_appids
    - Order by appid ASC

6. For each app in the queue (until crawl budget reserve, if set):
    a. Writer drops any leftover rows for this appid in the open batch
    b. Dedupe frontier: newest RecentEntry timestamp for the app, unless
       until_timestamp_global overrides
    c. Crawl Steam appreviews (filter=recent) until:
            - the global until_timestamp is reached, or
            - the app RecentEntry frontier is reached, or
            - pages/cursors are exhausted, or
            - a non-trusted abort (cursor stuck/loop, fetch failure)
    d. Writer upserts pages into the shared open batch
            ``db/merged/<ts>.db.tmp`` (authors, games, reviews, hardware, reactions)
    e. Trusted finish (exhausted_page / exhausted_cursor / frontier_reached):
            - recalculate and write priority
            - optional RunData when API total_reviews is present
            - RecentEntry refresh when reviews were written
            - checkpoint the appid
            - zero-review trusted finish: record a games row so reconcile
              treats the app as covered
       Untrusted finish: delete this app's rows from the open batch
    f. If open batch size >= limit (default 5 GiB), freeze ``*.db.tmp`` → ``*.db``
       and (remote) publish; may stop the slice when remaining budget is low

    Notes on cutoffs:
        - until_timestamp_global is a job-wide limit applied across all apps;
          it is not a per-app resume cursor.
        - The app-level frontier is a soft dedupe boundary from RecentEntry;
          it stops pagination before older reviews would duplicate.
        - The API is cursor-based; checkpoint only records completed appids,
          not a mid-app page cursor.

7. Crawl budget (max_minutes + merge_reserve_minutes):
    - Do not start another app when remaining time is below the merge reserve
    - In-progress app that hits max_minutes is not checkpointed; its open-batch
      rows are dropped on Writer exit
    - Safe exit always freezes any open batch with data and (remote) publishes

8. If the queue drains without a budget stop:
    - Clear completed_appids for the next pass (in-pass progress only)
    - Remote: publish the cleared checkpoint (and any remaining merges)

# ---------------------------------------------------------------------------
# Final storage actions
# ---------------------------------------------------------------------------

Local mode:
     - info.db and checkpoint.json stay on disk
     - freeze open ``*.db.tmp`` → ``*.db`` on flush; frozen files are kept

Remote mode (Hugging Face):
     - Atomic Hub commit: checkpoints/checkpoint.json + info/steam_apps_info.db
       [+ merged/<ts>.db for each frozen batch]
     - On success, delete local frozen ``*.db``
     - On failure, leave ``*.db`` for retry on the next start

Hub layout::

    info/steam_apps_info.db
    checkpoints/checkpoint.json
    merged/<YYYYMMDDTHHMMSSZ>.db

# ---------------------------------------------------------------------------
# Notes
# ---------------------------------------------------------------------------

        - Priority is updated one-by-one right after a trusted app crawl.
        - Writer owns open-batch writes; batch_store owns freeze, publish,
          and local/Hub reconciliation.
        - Two cutoff concepts:
            1. until_timestamp_global: run-wide cap for every app in the slice
            2. RecentEntry frontier: newest timestamps already seen for one app
        - Combine published batches with ``python -m db.combine_merged``
          (upsert on recommendationid / steamid / etc.; later files win).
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

from pathlib import Path

BASE_PATH = Path(__file__).resolve().parent.parent
CHECKPOINT_FILENAME = "checkpoint.json"

from pipeline.checkpoint import read_checkpoint, write_checkpoint
from pipeline.loop import gather_reviews_for_one_app, iterate_over_apps
from pipeline.queue import (
    MinPriority,
    get_filtered_appids,
    parse_min_priority,
)

__all__ = [
    "BASE_PATH",
    "CHECKPOINT_FILENAME",
    "MinPriority",
    "gather_reviews_for_one_app",
    "get_filtered_appids",
    "iterate_over_apps",
    "parse_min_priority",
    "read_checkpoint",
    "write_checkpoint",
]
