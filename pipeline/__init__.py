"""Reviews pipeline: queue selection, crawl loop, checkpointing, CLI.

Supports two modes:
- local  : everything stays on disk (info.db, checkpoint.json, db fragments)
- remote : Hugging Face dataset is the source of truth (download → work → upload)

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

from pathlib import Path

BASE_PATH = Path(__file__).resolve().parent.parent
CHECKPOINT_FILENAME = "checkpoint.json"

from pipeline.checkpoint import read_checkpoint, write_checkpoint
from pipeline.loop import gather_reviews_for_one_app, iterate_over_apps
from pipeline.queue import (
    MinPriority,
    get_filtered_appids,
    get_filtered_appids_local,
    get_filtered_appids_remote,
    parse_min_priority,
)

__all__ = [
    "BASE_PATH",
    "CHECKPOINT_FILENAME",
    "MinPriority",
    "gather_reviews_for_one_app",
    "get_filtered_appids",
    "get_filtered_appids_local",
    "get_filtered_appids_remote",
    "iterate_over_apps",
    "parse_min_priority",
    "read_checkpoint",
    "write_checkpoint",
]
