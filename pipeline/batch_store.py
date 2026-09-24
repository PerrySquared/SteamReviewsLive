"""Open-batch accumulation, Hub publish, and local/Hub reconciliation.

Reviews are written into ``db/merged/<ts>.db.tmp`` while crawling.
``.db.tmp`` means write in progress; on flush it is renamed to ``*.db``
(batch complete). Publish failure leaves ``*.db`` for retry. Successful
remote publish deletes the local ``*.db``. On remote start, local ``*.db``
files already present on the Hub are deleted (existence check only).

Hub layout::

    merged/<YYYYMMDDTHHMMSSZ>.db
"""

from __future__ import annotations

import json
import logging
import os
import shutil
from datetime import UTC, datetime
from pathlib import Path
from typing import Literal

from db.open_batch import (
    appids_pending_local,
    delete_app_from_open_batch,
    discard_open_batch,
    freeze_open_batch,
    list_frozen_batch_paths,
    open_batch_exists_with_data,
    open_batch_path,
    open_batch_size_bytes,
)
from pipeline.checkpoint import _checkpoint_path, read_checkpoint
from pipeline.hf_store import (
    CHECKPOINT_REPO_PATH,
    INFO_DB_REPO_PATH,
    HfStore,
)
from pipeline.queue import MinPriority

logger = logging.getLogger(__name__)

FRAGMENT_BATCH_BYTES = int(os.environ.get("FRAGMENT_BATCH_BYTES", str(5 * 1024**3)))
DEFAULT_MERGE_RESERVE_MINUTES = 15
DEFAULT_CONTINUE_THRESHOLD_MINUTES = 60

MERGED_DIR_NAME = "merged"


def list_pending_fragments(base_path: str | Path) -> list[Path]:
    """Paths that constitute pending batch data (0 or 1 ``*.db.tmp``)."""
    path = open_batch_path(base_path)
    if path is not None and open_batch_exists_with_data(base_path):
        return [path]
    return []


def total_pending_fragment_bytes(base_path: str | Path) -> int:
    return (
        open_batch_size_bytes(base_path) if open_batch_exists_with_data(base_path) else 0
    )


def pending_exceeds_batch_limit(base_path: str | Path) -> bool:
    return total_pending_fragment_bytes(base_path) >= FRAGMENT_BATCH_BYTES


def merge_pending_fragments(base_path: str | Path) -> Path | None:
    """Freeze open.db to merged/<ts>.db for publish.

    Returns the frozen path, or None if there is nothing to publish.
    Does not delete data until after successful publish (caller handles).
    """
    base = Path(base_path)
    if not open_batch_exists_with_data(base):
        return None
    size_giB = open_batch_size_bytes(base) / (1024**3)
    logger.info("freezing open batch (%.2f GiB) for publish", size_giB)
    output = freeze_open_batch(base)
    if output is not None:
        logger.info("open batch frozen -> %s", output)
    return output


def delete_fragment_paths(paths: list[Path], base_path: str | Path) -> None:
    """no-op compatibility: open batch is already frozen away on flush"""
    return


def _discard_all_local_fragments(base_path: str | Path) -> None:
    discard_open_batch(base_path)


def flush_batch(
    base_path: str | Path,
    store: HfStore | None = None,
    *,
    publish_if_empty: bool = False,
) -> bool:
    """Finish open ``*.db.tmp`` if present, then publish when ``store`` is set.

    1. If a ``*.db.tmp`` has data, rename to ``*.db`` (write complete).
    2. Pick the frozen ``*.db`` to publish (newly frozen or leftover).
    3. If ``store`` is set and (we have a merge file **or** ``publish_if_empty``):
       atomic Hub commit. On failure, leave ``*.db`` for retry (not renamed
       back to ``.tmp`` — write phase already finished).
    4. After success:
       - **remote:** delete local ``*.db`` (Hub has it)
       - **local:** keep ``*.db`` on disk

    Returns True if a freeze and/or Hub publish happened.
    """
    base = Path(base_path)
    had_tmp = open_batch_exists_with_data(base)
    merged_path: Path | None = None

    if had_tmp:
        merged_path = merge_pending_fragments(base)
        if merged_path is None and not publish_if_empty:
            return False

    if merged_path is None:
        frozen = list_frozen_batch_paths(base)
        if frozen:
            merged_path = frozen[-1]

    did_publish = False
    had_merge = merged_path is not None and merged_path.is_file()

    if store is not None:
        if had_merge or publish_if_empty:
            try:
                store.publish_merge_bundle(base, merged_path if had_merge else None)
            except Exception:
                # leave *.db as-is for retry; write phase already done
                logger.exception(
                    "publish_merge failed; frozen batch kept at %s",
                    merged_path,
                )
                raise
            did_publish = True
        else:
            return False
    elif not had_tmp and not had_merge:
        return False

    if store is not None and had_merge and merged_path is not None:
        merged_path.unlink(missing_ok=True)
        try:
            parent = merged_path.parent
            if parent.is_dir() and not any(parent.iterdir()):
                parent.rmdir()
        except OSError:
            pass
    elif had_merge and merged_path is not None:
        logger.info("local batch kept at %s", merged_path)

    return bool(had_tmp or had_merge) or did_publish


def drop_local_merges_already_on_hub(store: HfStore, base_path: str | Path) -> int:
    """delete local ``merged/*.db`` that already exist on the Hub (no download).

    Returns number of local files removed.
    """
    removed = 0
    for path in list_frozen_batch_paths(base_path):
        repo_path = f"merged/{path.name}"
        if store.file_exists(repo_path):
            logger.info(
                "local merge already on Hub; removing %s",
                path.name,
            )
            path.unlink(missing_ok=True)
            removed += 1
    return removed


def _completed_set_from_checkpoint_path(path: Path) -> set[int]:
    if not path.is_file():
        return set()
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return set()
    if not isinstance(data, dict):
        return set()
    raw = data.get("completed_appids") or []
    try:
        return {int(x) for x in raw}
    except (TypeError, ValueError):
        return set()


def _appids_with_fragments(base_path: str | Path) -> set[int]:
    """pending coverage: in-progress .tmp and finished local .db"""
    return appids_pending_local(base_path)


def has_unpushed_local_merges(base_path: str | Path) -> bool:
    return bool(list_frozen_batch_paths(base_path)) or open_batch_exists_with_data(
        base_path
    )


def reconcile_remote_workspace(
    store: HfStore,
    base_path: str | Path,
    *,
    min_priority: MinPriority = 0,
    until_timestamp: int | None = None,
    workspace: Literal["local", "remote"] = "remote",
) -> Literal["local", "hub"]:
    """Choose local vs Hub state when starting a remote run.

    * Local **ahead** of Hub and every extra completed appid is present in the
      open batch - keep local.
    * Local **equal** Hub - use Hub; discard open batch orphans.
    * Local **behind** or inconsistent (extra without rows) - prefer Hub;
      discard open batch.
    """
    base = Path(base_path)
    info_local = base / "db" / "info" / "steam_apps_info.db"
    ckpt_local = _checkpoint_path(base)

    hub_dir = base / ".hub_pull"
    if hub_dir.exists():
        shutil.rmtree(hub_dir, ignore_errors=True)
    hub_dir.mkdir(parents=True, exist_ok=True)
    hub_info = hub_dir / "steam_apps_info.db"
    hub_ckpt = hub_dir / "checkpoint.json"

    # drop local finished merges that already landed on Hub (existence only)
    drop_local_merges_already_on_hub(store, base)

    store.download_file(INFO_DB_REPO_PATH, hub_info)
    store.download_file(CHECKPOINT_REPO_PATH, hub_ckpt)

    hub_completed = _completed_set_from_checkpoint_path(hub_ckpt)
    local_completed = _completed_set_from_checkpoint_path(ckpt_local)
    frag_appids = _appids_with_fragments(base)

    extra = local_completed - hub_completed
    missing_frags = extra - frag_appids

    prefer: Literal["local", "hub"]

    if extra and not missing_frags:
        prefer = "local"
        logger.info(
            "reconcile: prefer local (local_completed=%s hub_completed=%s "
            "pending_batch_apps=%s)",
            len(local_completed),
            len(hub_completed),
            len(frag_appids),
        )
        orphan_hub = frag_appids & hub_completed
        if orphan_hub:
            logger.info(
                "reconcile: removing hub-completed appids from open batch "
                "appids=%s (optional; upsert would dedupe on re-publish)",
                sorted(orphan_hub),
            )
            for appid in orphan_hub:
                delete_app_from_open_batch(base, appid)

    elif not extra and local_completed == hub_completed:
        prefer = "hub"
        if frag_appids:
            logger.info(
                "reconcile: local=hub but open batch has appids=%s; discarding",
                sorted(frag_appids),
            )
            discard_open_batch(base)
        else:
            logger.info(
                "reconcile: local=hub (completed=%s); using hub copy",
                len(hub_completed),
            )

    elif missing_frags:
        prefer = "hub"
        logger.warning(
            "reconcile: local ahead but open batch missing appids=%s; "
            "prefer hub and redo open segment",
            sorted(missing_frags),
        )
        discard_open_batch(base)
    else:
        prefer = "hub"
        if frag_appids:
            logger.info(
                "reconcile: prefer hub (local behind or empty); "
                "discarding open batch appids=%s",
                sorted(frag_appids),
            )
            discard_open_batch(base)
        else:
            logger.info(
                "reconcile: prefer hub (local_completed=%s hub_completed=%s)",
                len(local_completed),
                len(hub_completed),
            )

    if prefer == "hub":
        info_local.parent.mkdir(parents=True, exist_ok=True)
        ckpt_local.parent.mkdir(parents=True, exist_ok=True)
        if hub_info.is_file():
            shutil.copy2(hub_info, info_local)
        else:
            info_local.unlink(missing_ok=True)
        if hub_ckpt.is_file():
            shutil.copy2(hub_ckpt, ckpt_local)
        else:
            ckpt_local.unlink(missing_ok=True)

    read_checkpoint(
        base,
        min_priority=min_priority,
        until_timestamp=until_timestamp,
        workspace=workspace,
    )

    shutil.rmtree(hub_dir, ignore_errors=True)

    return prefer


def crawl_budget_allows_another_app(
    start_time: datetime,
    max_minutes: int | None,
    *,
    merge_reserve_minutes: float = DEFAULT_MERGE_RESERVE_MINUTES,
) -> bool:
    if max_minutes is None:
        return True

    elapsed = (datetime.now(UTC) - start_time).total_seconds() / 60.0
    remaining = max_minutes - elapsed

    return remaining >= merge_reserve_minutes


def remaining_minutes(start_time: datetime, max_minutes: int | None) -> float | None:
    if max_minutes is None:
        return None

    elapsed = (datetime.now(UTC) - start_time).total_seconds() / 60.0

    return max_minutes - elapsed


def should_continue_after_merge(
    start_time: datetime,
    max_minutes: int | None,
    *,
    continue_threshold_minutes: float = DEFAULT_CONTINUE_THRESHOLD_MINUTES,
    merge_reserve_minutes: float = DEFAULT_MERGE_RESERVE_MINUTES,
) -> bool:
    rem = remaining_minutes(start_time, max_minutes)
    if rem is None:
        return True

    return rem >= max(continue_threshold_minutes, merge_reserve_minutes)
