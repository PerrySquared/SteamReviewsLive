"""Checkpoint read / write / persist for the reviews pipeline."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path
from typing import Literal

from pipeline import BASE_PATH, CHECKPOINT_FILENAME
from pipeline.queue import MaxPriority, MinPriority


def write_checkpoint(
    appid: int,
    base_path: str | Path = BASE_PATH,
    *,
    min_priority: MinPriority = None,
    max_priority: MaxPriority = None,
    include_unprioritized: bool = False,
    until_timestamp: int | None = None,
    workspace: Literal["local", "remote"] = "local",
) -> dict:
    """Persist an app after its crawl and review fragment succeed."""
    checkpoint = read_checkpoint(
        base_path,
        min_priority=min_priority,
        max_priority=max_priority,
        include_unprioritized=include_unprioritized,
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
    min_priority: MinPriority = None,
    max_priority: MaxPriority = None,
    include_unprioritized: bool | None = None,
    until_timestamp: int | None = None,
    workspace: Literal["local", "remote"] | None = None,
) -> dict:
    """Read a checkpoint, creating or normalizing it when necessary."""
    checkpoint_path = _checkpoint_path(base_path)
    if not checkpoint_path.exists():
        checkpoint = _new_checkpoint(
            base_path,
            min_priority,
            until_timestamp,
            workspace or "local",
            max_priority,
            include_unprioritized if include_unprioritized is not None else False,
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
    checkpoint.setdefault("min_priority", None)
    checkpoint.setdefault("max_priority", None)
    checkpoint.setdefault("include_unprioritized", False)
    checkpoint.setdefault("until_timestamp", None)
    checkpoint.setdefault("workspace", "local")
    checkpoint.setdefault("last_completed_appid", None)
    checkpoint.setdefault("completed_appids", [])
    checkpoint.setdefault("updated_at", datetime.now(UTC).isoformat())

    # filter fields are last-run metadata only
    if min_priority is not None:
        checkpoint["min_priority"] = float(min_priority)
    if max_priority is not None:
        checkpoint["max_priority"] = float(max_priority)
    if include_unprioritized is not None:
        checkpoint["include_unprioritized"] = bool(include_unprioritized)

    checkpoint["until_timestamp"] = until_timestamp

    if workspace is not None:
        checkpoint["workspace"] = workspace

    checkpoint["completed_appids"] = sorted({int(appid) for appid in checkpoint["completed_appids"]})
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
    max_priority: MaxPriority = None,
    include_unprioritized: bool = False,
) -> dict:
    return {
        "base_path": str(Path(base_path).resolve()),
        "min_priority": float(min_priority) if min_priority is not None else None,
        "max_priority": float(max_priority) if max_priority is not None else None,
        "include_unprioritized": bool(include_unprioritized),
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
