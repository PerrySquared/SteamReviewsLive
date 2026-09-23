"""Batch fragment accumulation, merge, Hub publish, and local/Hub reconciliation.

Both local and remote modes accumulate review fragments until either:

* total pending fragment size exceeds ``FRAGMENT_BATCH_BYTES`` (5 GiB), or
* the pipeline exits safely (queue drained or crawl budget reserved for merge).

Then fragments are merged into ``db/merged/<ts>.db`` and the source fragments
are deleted. Remote mode additionally publishes atomically
(``info.db`` + ``checkpoint.json`` + merged DB) and only deletes fragments
after a successful Hub commit. Local mode keeps the merged file on disk.

Hub layout addition::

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

from db.merge_fragments import discover_fragments, merge_fragments
from pipeline.checkpoint import _checkpoint_path, read_checkpoint
from pipeline.hf_store import (
    CHECKPOINT_REPO_PATH,
    INFO_DB_REPO_PATH,
    HfStore,
)
from pipeline.queue import MinPriority

logger = logging.getLogger(__name__)

# Default 5 GiB; override for tests: FRAGMENT_BATCH_BYTES=1048576
FRAGMENT_BATCH_BYTES = int(os.environ.get("FRAGMENT_BATCH_BYTES", str(5 * 1024**3)))
# Stop starting new apps this many minutes before max_minutes so merge can finish.
DEFAULT_MERGE_RESERVE_MINUTES = 15
# After a mid-run merge, only keep crawling if at least this much budget remains.
DEFAULT_CONTINUE_THRESHOLD_MINUTES = 60

MERGED_DIR_NAME = "merged"


def list_pending_fragments(base_path: str | Path) -> list[Path]:
    """Fragment paths under db/apps (same discovery as merge_fragments)."""
    return discover_fragments(Path(base_path))


def total_pending_fragment_bytes(base_path: str | Path) -> int:
    total = 0

    for path in list_pending_fragments(base_path):
        try:
            total += path.stat().st_size
        except OSError:
            pass

    return total


def pending_exceeds_batch_limit(base_path: str | Path) -> bool:
    return total_pending_fragment_bytes(base_path) >= FRAGMENT_BATCH_BYTES


def _merged_output_path(base_path: str | Path) -> Path:
    ts = datetime.now(UTC).strftime("%Y%m%dT%H%M%S%fZ")
    out_dir = Path(base_path) / "db" / MERGED_DIR_NAME
    out_dir.mkdir(parents=True, exist_ok=True)

    return out_dir / f"{ts}.db"


def merge_pending_fragments(base_path: str | Path) -> Path | None:
    """Merge all pending fragments into ``db/merged/<ts>.db``.

    Returns the merged path, or None if there is nothing to merge.
    Does not delete source fragments (caller deletes after successful publish).
    """
    base = Path(base_path)
    paths = list_pending_fragments(base)

    if not paths:
        return None

    output = _merged_output_path(base)
    logger.info(
        "merging %s fragment(s) (%.2f GiB) -> %s",
        len(paths),
        total_pending_fragment_bytes(base) / (1024**3),
        output,
    )

    stats = merge_fragments(paths, output, replace_output=True, show_progress=True)
    logger.info(
        "merge done: fragments=%s input_reviews=%s -> %s",
        stats.get("fragments", 0),
        stats.get("input_reviews", 0),
        output,
    )

    return output


def delete_fragment_paths(paths: list[Path], base_path: str | Path) -> None:
    """Remove fragment files and empty app directories after a successful merge/flush."""
    base = Path(base_path)
    app_dirs: set[Path] = set()

    for path in paths:
        path = Path(path)
        if path.is_file():
            path.unlink(missing_ok=True)
        app_dirs.add(path.parent)

    for app_dir in app_dirs:
        if not app_dir.is_dir():
            continue

        # drop leftover .tmp if any
        for tmp in app_dir.glob("*.db.tmp"):
            tmp.unlink(missing_ok=True)

        try:
            if app_dir.exists() and not any(app_dir.iterdir()):
                app_dir.rmdir()
        except OSError:
            pass

    apps_root = base / "db" / "apps"
    if apps_root.is_dir():
        try:
            if not any(apps_root.iterdir()):
                apps_root.rmdir()
        except OSError:
            pass


def _discard_all_local_fragments(base_path: str | Path) -> None:
    """Remove db/apps/* fragments (local helper; avoids import cycle with loop)."""
    apps_root = Path(base_path) / "db" / "apps"
    if not apps_root.is_dir():
        return

    for app_dir in list(apps_root.iterdir()):
        if not (app_dir.is_dir() and app_dir.name.isdigit()):
            continue

        for path in app_dir.glob("*"):
            if path.is_file():
                path.unlink(missing_ok=True)

        try:
            app_dir.rmdir()
        except OSError:
            pass


def flush_batch(
    base_path: str | Path,
    store: HfStore | None = None,
    *,
    publish_if_empty: bool = False,
) -> bool:
    """Merge pending fragments, then publish to Hub only when ``store`` is set.

    Shared path for local and remote:

    1. If there are pending fragments under ``db/apps/``, merge them into
       ``db/merged/<ts>.db``.
    2. If ``store`` is not None and (we merged **or** ``publish_if_empty``):
       atomic Hub commit of info + checkpoint [+ merged file]. On failure,
       leave fragments and merge file alone for retry.
    3. After success (or immediately when local with no store):
       - delete source fragments used in the merge
       - **remote:** also delete the local merged file (Hub has it)
       - **local:** keep the merged file on disk

    Returns True if a merge and/or Hub publish happened.
    """
    base = Path(base_path)
    pending = list_pending_fragments(base)
    merged_path: Path | None = None

    if pending:
        merged_path = merge_pending_fragments(base)
        if merged_path is None:
            return False

    did_publish = False

    if store is not None:
        if pending or publish_if_empty:
            try:
                store.publish_merge_bundle(base, merged_path)
            except Exception:
                # Keep fragments and merge file for retry / local continue.
                logger.info("publish_merge exception")
                raise
            did_publish = True
        else:
            return False

    if pending:
        delete_fragment_paths(pending, base)

    if store is not None and merged_path is not None and merged_path.is_file():
        # Remote: Hub holds the merge; drop the local copy.
        merged_path.unlink(missing_ok=True)
        try:
            parent = merged_path.parent
            if parent.is_dir() and not any(parent.iterdir()):
                parent.rmdir()
        except OSError:
            pass

    elif merged_path is not None:
        logger.info("local merge kept at %s", merged_path)

    return bool(pending) or did_publish


# ---------------------------------------------------------------------------
# Remote workspace reconciliation
# ---------------------------------------------------------------------------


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
    out: set[int] = set()

    for path in list_pending_fragments(base_path):
        try:
            out.add(int(path.parent.name))
        except ValueError:
            continue

    return out


def reconcile_remote_workspace(
    store: HfStore,
    base_path: str | Path,
    *,
    min_priority: MinPriority = 0,
    until_timestamp: int | None = None,
    workspace: Literal["local", "remote"] = "remote",
) -> Literal["local", "hub"]:
    """Choose local vs Hub state when starting a remote run.

    Rules (see design notes):

    * Local **ahead** of Hub and every extra completed appid still has a
      fragment on disk - keep local; do not re-crawl those apps.
    * Local **equal** Hub - use Hub copy of info/checkpoint; delete orphan
      fragments; no re-crawl. Everything local should be in Hub already.
    * Local **behind** Hub - prefer Hub; discard local junk fragments.
    * Local ahead but **any** extra completed appid lacks a fragment -
      inconsistent - prefer Hub and re-do the open segment.

    Zero-review completions (completed locally with no fragment) cannot be
    distinguished from missing fragments; missing fragment for an extra
    completed appid is treated as inconsistent (prefer Hub).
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

    store.download_file(INFO_DB_REPO_PATH, hub_info)
    store.download_file(CHECKPOINT_REPO_PATH, hub_ckpt)

    hub_completed = _completed_set_from_checkpoint_path(hub_ckpt)
    local_completed = _completed_set_from_checkpoint_path(ckpt_local)
    frag_appids = _appids_with_fragments(base)

    extra = local_completed - hub_completed
    missing_frags = extra - frag_appids

    prefer: Literal["local", "hub"]

    if extra and not missing_frags:
        # Local strictly ahead and fragments cover every extra appid.
        prefer = "local"
        logger.info(
            "reconcile: prefer local (local_completed=%s hub_completed=%s "
            "pending_fragment_apps=%s)",
            len(local_completed),
            len(hub_completed),
            len(frag_appids),
        )
        # optional: drop local frags for apps already in hub completed (data lives in a
        # published merge). skipping this is safe; a later flush may re-merge and upsert
        orphan_hub = frag_appids & hub_completed
        if orphan_hub:
            logger.info(
                "reconcile: discarding leftover local fragments for hub-completed "
                "appids=%s (optional; upsert would dedupe on re-merge)",
                sorted(orphan_hub),
            )
            for appid in orphan_hub:
                app_dir = base / "db" / "apps" / str(appid)
                if not app_dir.is_dir():
                    continue
                for path in app_dir.glob("*"):
                    if path.is_file():
                        path.unlink(missing_ok=True)
                try:
                    app_dir.rmdir()
                except OSError:
                    pass

    elif not extra and local_completed == hub_completed:
        prefer = "hub"
        if frag_appids:
            logger.info(
                "reconcile: local=hub but orphan fragments for appids=%s; discarding",
                sorted(frag_appids),
            )
            _discard_all_local_fragments(base)
        else:
            logger.info(
                "reconcile: local=hub (completed=%s); using hub copy",
                len(hub_completed),
            )

    elif missing_frags:
        prefer = "hub"
        logger.warning(
            "reconcile: local ahead but missing fragments for appids=%s; "
            "prefer hub and redo open segment",
            sorted(missing_frags),
        )
        _discard_all_local_fragments(base)
    else:
        # local behind or empty local
        prefer = "hub"
        if frag_appids:
            logger.info(
                "reconcile: prefer hub (local behind or empty); "
                "discarding local fragments appids=%s",
                sorted(frag_appids),
            )
            _discard_all_local_fragments(base)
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

    # Normalize checkpoint fields for this run (Hub copy or kept local).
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
    """False when remaining slice time is within the merge reserve."""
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
    """After a mid-run merge, only continue if leftover time is consequential."""
    rem = remaining_minutes(start_time, max_minutes)

    if rem is None:
        return True

    return rem >= max(continue_threshold_minutes, merge_reserve_minutes)
