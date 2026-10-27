"""Hugging Face dataset I/O for remote workspace mode.

Auth:

1. **GitHub Actions (preferred)** - Trusted Publishers / OIDC
   - Repo settings on HF -> Trusted Publishers -> GitHub Actions
   - Workflow: ``permissions: id-token: write``
   - Env: ``HF_OIDC_RESOURCE=datasets/<user>/<dataset>``
   - No ``HF_TOKEN`` secret required (huggingface_hub ≥ 1.19)

2. **Local / fallback** - fine-grained write token in the environment only
   - ``export HF_TOKEN=hf_...``  (or ``HUGGING_FACE_HUB_TOKEN``)

Hub layout (dataset repo):
    info/steam_apps_info.db
    checkpoints/checkpoint.json
    merged/<YYYYMMDDTHHMMSSZ>.db   # batch merges (batch mode)

Batch mode publishes with a single ``create_commit`` (optional merged db +
checkpoint + info.db) so the Hub either accepts the whole bundle or none of
it. Retries apply to that commit as a unit.
"""

from __future__ import annotations

import logging
import os
import random
import sqlite3
import tempfile
import time
from pathlib import Path

from huggingface_hub import CommitOperationAdd, HfApi, hf_hub_download
from huggingface_hub.errors import EntryNotFoundError, RepositoryNotFoundError

# Paths inside the dataset repo
INFO_DB_REPO_PATH = "info/steam_apps_info.db"
CHECKPOINT_REPO_PATH = "checkpoints/checkpoint.json"

DEFAULT_COMMIT_ATTEMPTS = 5
DEFAULT_COMMIT_BASE_DELAY = 2.0
DEFAULT_COMMIT_MAX_DELAY = 60.0

logger = logging.getLogger(__name__)


class HfStore:
    """Thin HF dataset client. Token is resolved by huggingface_hub, never stored here."""

    def __init__(self, repo_id: str, *, repo_type: str = "dataset") -> None:
        # Accept "datasets/user/name" or "user/name"
        cleaned = repo_id.removeprefix("datasets/")
        self.repo_id = cleaned
        self.repo_type = repo_type
        # token=None -> hub uses HF_TOKEN / OIDC env
        self._api = HfApi(token=None)

    def ensure_repo(self) -> None:
        """Create the dataset repo if it does not exist (no-op if it does)."""
        self._api.create_repo(
            repo_id=self.repo_id,
            repo_type=self.repo_type,
            exist_ok=True,
            private=True,
        )

    def file_exists(self, path_in_repo: str) -> bool:
        """True if path exists on the Hub (metadata only, no file download)."""
        try:
            return bool(
                self._api.file_exists(
                    repo_id=self.repo_id,
                    filename=path_in_repo,
                    repo_type=self.repo_type,
                )
            )

        except (EntryNotFoundError, RepositoryNotFoundError, OSError, ValueError):
            return False
        except Exception:  # noqa: BLE001
            # older hub clients may lack file_exists
            try:
                self._api.get_paths_info(
                    repo_id=self.repo_id,
                    paths=[path_in_repo],
                    repo_type=self.repo_type,
                )
                return True

            except Exception:  # noqa: BLE001
                return False

    def download_file(self, path_in_repo: str, local_path: Path) -> bool:
        """Download one file. Returns False if missing on the Hub."""
        local_path = Path(local_path)
        local_path.parent.mkdir(parents=True, exist_ok=True)

        try:
            downloaded = hf_hub_download(
                repo_id=self.repo_id,
                filename=path_in_repo,
                repo_type=self.repo_type,
                token=None,
            )

        except (EntryNotFoundError, RepositoryNotFoundError):
            return False

        # hf_hub_download uses a cache path; copy into the working tree
        data = Path(downloaded).read_bytes()
        local_path.write_bytes(data)

        return True

    @staticmethod
    def apps_count(path: str | Path) -> int | None:
        """Return COUNT(*) FROM apps, or None if the file is missing/unreadable.

        Prefer this over file size: WAL leftovers and vacuum state make size a
        weak signal; row count matches catalog progress directly.
        """
        path = Path(path)
        if not path.is_file() or path.stat().st_size == 0:
            return None

        try:
            with sqlite3.connect(f"file:{path.resolve()}?mode=ro", uri=True) as conn:
                row = conn.execute("SELECT COUNT(*) FROM apps").fetchone()

            return int(row[0]) if row else 0

        except Exception as exc:  # noqa: BLE001 - corrupt/partial download
            logger.warning("apps_count failed path=%s err=%s", path, exc)

            return None

    def pull_workspace(
        self,
        base_path: str | Path,
        *,
        force_info: bool = False,
    ) -> None:
        """Align local info.db + checkpoint with Hub, without clobbering a richer catalog.

        info.db: download Hub to a temp file and compare ``COUNT(apps)``. Keep local
        when local_count >= hub_count unless ``force_info``. Missing local takes Hub
        when present. Hub richer than local installs Hub.

        checkpoint: replaced from Hub when present; left alone if Hub has none.
        """
        base = Path(base_path)
        info_local = base / "db" / "info" / "steam_apps_info.db"
        checkpoint_local = base / "checkpoints" / "checkpoint.json"
        info_local.parent.mkdir(parents=True, exist_ok=True)
        checkpoint_local.parent.mkdir(parents=True, exist_ok=True)

        # --- info.db: count-aware ---
        local_n = self.apps_count(info_local)
        hub_tmp = Path(tempfile.mkstemp(prefix="hf_info_", suffix=".db", dir=str(info_local.parent))[1])
        try:
            hub_ok = self.download_file(INFO_DB_REPO_PATH, hub_tmp)
            hub_n = self.apps_count(hub_tmp) if hub_ok else None

            if not hub_ok and local_n is None:
                logger.info("pull info: neither local nor Hub info.db present")
                hub_tmp.unlink(missing_ok=True)

            elif not hub_ok and local_n is not None:
                logger.info("pull info: Hub missing; keeping local apps=%s", local_n)
                hub_tmp.unlink(missing_ok=True)

            elif force_info or local_n is None or (hub_n is not None and hub_n > local_n):
                hub_tmp.replace(info_local)
                logger.info(
                    "pull info: installed Hub apps=%s (was local=%s force=%s)",
                    hub_n,
                    local_n,
                    force_info,
                )

            else:
                # local >= hub (including equal): keep local
                hub_tmp.unlink(missing_ok=True)
                logger.info(
                    "pull info: keeping local apps=%s (Hub apps=%s); pass force_info to overwrite",
                    local_n,
                    hub_n,
                )

        finally:
            if hub_tmp.is_file():
                hub_tmp.unlink(missing_ok=True)

        # checkpoint: Hub when present; leave local if Hub has none
        ck_tmp = Path(tempfile.mkstemp(prefix="hf_ckpt_", suffix=".json", dir=str(checkpoint_local.parent))[1])
        try:
            if self.download_file(CHECKPOINT_REPO_PATH, ck_tmp):
                ck_tmp.replace(checkpoint_local)
                logger.info("pull checkpoint: installed from Hub")
            else:
                ck_tmp.unlink(missing_ok=True)
                logger.info("pull checkpoint: Hub missing; leaving local as-is")

        finally:
            if ck_tmp.is_file():
                ck_tmp.unlink(missing_ok=True)

    def commit_paths(
        self,
        files: list[tuple[Path, str]],
        *,
        commit_message: str,
        attempts: int = DEFAULT_COMMIT_ATTEMPTS,
    ) -> None:
        """Atomically commit one or more local files to the dataset repo.

        ``files`` is a list of ``(local_path, path_in_repo)``. A single
        ``create_commit`` either lands fully or not at all.
        """
        operations: list[CommitOperationAdd] = []

        for local_path, path_in_repo in files:
            local_path = Path(local_path)
            if not local_path.is_file():
                raise FileNotFoundError(f"Nothing to upload: {local_path}")
            operations.append(
                CommitOperationAdd(
                    path_in_repo=path_in_repo,
                    path_or_fileobj=str(local_path.resolve()),
                )
            )

        if not operations:
            return

        last_exc: BaseException | None = None
        for attempt in range(1, attempts + 1):
            try:
                self._api.create_commit(
                    repo_id=self.repo_id,
                    repo_type=self.repo_type,
                    operations=operations,
                    commit_message=commit_message,
                    token=None,
                )

                if attempt > 1:
                    logger.info(
                        "HF commit ok after retry attempt=%s msg=%r",
                        attempt,
                        commit_message,
                    )

                return

            # any exception means upload failure - must be retried
            except Exception as exc:  # noqa
                last_exc = exc

                if attempt >= attempts:
                    break

                wait = min(
                    DEFAULT_COMMIT_MAX_DELAY,
                    DEFAULT_COMMIT_BASE_DELAY * (2 ** (attempt - 1)),
                ) + random.uniform(0, 1)

                logger.warning(
                    "HF commit failed attempt=%s/%s wait=%.1fs msg=%r err=%s",
                    attempt,
                    attempts,
                    wait,
                    commit_message,
                    exc,
                )

                time.sleep(wait)

        logger.error(
            "HF commit gave up after %s attempts msg=%r err=%s",
            attempts,
            commit_message,
            last_exc,
        )

        assert last_exc is not None
        raise last_exc

    def publish_merge_bundle(
        self,
        base_path: str | Path,
        merged_path: Path | list[Path] | None = None,
    ) -> None:
        """Atomic commit: checkpoint + info.db, and optional merged reviews DB(s).

        Hub paths::

            checkpoints/checkpoint.json
            info/steam_apps_info.db
            merged/<YYYYMMDDTHHMMSSZ>.db   (one or more when merged_path is set)
        """
        base = Path(base_path)
        info_local = base / "db" / "info" / "steam_apps_info.db"
        ckpt_local = base / "checkpoints" / "checkpoint.json"

        if not ckpt_local.is_file():
            raise FileNotFoundError(f"checkpoint missing for publish: {ckpt_local}")
        if not info_local.is_file():
            raise FileNotFoundError(f"info.db missing for publish: {info_local}")

        files: list[tuple[Path, str]] = [
            (ckpt_local, CHECKPOINT_REPO_PATH),
            (info_local, INFO_DB_REPO_PATH),
        ]

        merge_paths: list[Path] = []
        if merged_path is not None:
            raw = merged_path if isinstance(merged_path, list) else [merged_path]
            for mp in raw:
                mp = Path(mp)
                if not mp.is_file():
                    raise FileNotFoundError(f"merged db missing: {mp}")
                merge_paths.append(mp)
                files.insert(0, (mp, f"merged/{mp.name}"))

        if merge_paths:
            names = ",".join(p.name for p in merge_paths)
            msg = f"batch merge={names} + checkpoint + info.db"
        else:
            msg = "checkpoint + info.db (no pending merge)"

        self.commit_paths(files, commit_message=msg)

    def publish_info_db(
        self,
        base_path: str | Path,
        *,
        force: bool = False,
    ) -> None:
        """Upload info.db alone (e.g. after a PICS job).

        Refuses to replace a Hub catalog that has **more** apps than local unless
        ``force`` is set — stops an empty/stub local from wiping Hub after a bad pull.
        """
        import tempfile

        local = Path(base_path) / "db" / "info" / "steam_apps_info.db"
        if not local.is_file():
            logger.warning("publish_info_db: local info.db missing, skip")
            return

        local_n = self.apps_count(local)
        if local_n is None:
            raise RuntimeError(f"local info.db unreadable: {local}")

        if not force and self.file_exists(INFO_DB_REPO_PATH):
            hub_tmp = Path(tempfile.mkstemp(prefix="hf_info_pub_", suffix=".db")[1])
            try:
                if self.download_file(INFO_DB_REPO_PATH, hub_tmp):
                    hub_n = self.apps_count(hub_tmp)
                    if hub_n is not None and hub_n > local_n:
                        raise RuntimeError(
                            f"refusing to publish info.db: local apps={local_n} < Hub apps={hub_n}. "
                            "Fix local catalog or pass force=True."
                        )

            finally:
                hub_tmp.unlink(missing_ok=True)

        self.commit_paths(
            [(local, INFO_DB_REPO_PATH)],
            commit_message=f"update info.db (apps={local_n})",
        )

        logger.info("published info.db apps=%s", local_n)

    def auth_mode_hint(self) -> str:
        """Non-secret description of how auth will be resolved (for logs)."""
        if os.environ.get("HF_OIDC_RESOURCE"):
            return "oidc (HF_OIDC_RESOURCE set)"
        if os.environ.get("HF_TOKEN") or os.environ.get("HUGGING_FACE_HUB_TOKEN"):
            return "env token (HF_TOKEN)"
        return "default hub credentials (may fail if not logged in)"
