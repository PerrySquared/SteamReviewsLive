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
    apps/<appid>/<YYYYMMDDTHHMMSSZ>.db  # legacy per-app (optional)

Batch mode publishes with a single ``create_commit`` (optional merged db +
checkpoint + info.db) so the Hub either accepts the whole bundle or none of
it. Retries apply to that commit as a unit.
"""

from __future__ import annotations

import logging
import os
import random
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
        except Exception:
            # older hub clients may lack file_exists
            try:
                self._api.get_paths_info(
                    repo_id=self.repo_id,
                    paths=[path_in_repo],
                    repo_type=self.repo_type,
                )
                return True
            except Exception:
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

    def pull_workspace(self, base_path: str | Path) -> None:
        """Replace local info.db + checkpoint with Hub copies (clean slate).

        Existing local files are removed first so a failed or partial download
        cannot leave a mix of stale local state and Hub state.
        """
        base = Path(base_path)
        info_local = base / "db" / "info" / "steam_apps_info.db"
        checkpoint_local = base / "checkpoints" / "checkpoint.json"

        info_local.unlink(missing_ok=True)
        checkpoint_local.unlink(missing_ok=True)

        self.download_file(INFO_DB_REPO_PATH, info_local)
        self.download_file(CHECKPOINT_REPO_PATH, checkpoint_local)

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

    def publish_app_bundle(
        self,
        base_path: str | Path,
        appid: int,
        fragment_path: Path | None = None,
    ) -> None:
        """Legacy per-app publish (unused by batch mode). Kept for compatibility.

        Prefer ``publish_merge_bundle`` for remote batch accumulation.
        """
        base = Path(base_path)
        info_local = base / "db" / "info" / "steam_apps_info.db"
        ckpt_local = base / "checkpoints" / "checkpoint.json"

        files: list[tuple[Path, str]] = [
            (ckpt_local, CHECKPOINT_REPO_PATH),
            (info_local, INFO_DB_REPO_PATH),
        ]

        if fragment_path is not None:
            fragment_path = Path(fragment_path)
            files.insert(0, (fragment_path, f"apps/{appid}/{fragment_path.name}"))
            msg = f"appid={appid} fragment={fragment_path.name} + checkpoint + info.db"
        else:
            msg = f"appid={appid} checkpoint + info.db (no new reviews)"

        self.commit_paths(files, commit_message=msg)

    def publish_merge_bundle(
        self,
        base_path: str | Path,
        merged_path: Path | None = None,
    ) -> None:
        """Atomic commit: checkpoint + info.db, and optional merged reviews DB.

        Hub paths::

            checkpoints/checkpoint.json
            info/steam_apps_info.db
            merged/<YYYYMMDDTHHMMSSZ>.db   (when merged_path is set)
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

        if merged_path is not None:
            merged_path = Path(merged_path)
            if not merged_path.is_file():
                raise FileNotFoundError(f"merged db missing: {merged_path}")
            files.insert(0, (merged_path, f"merged/{merged_path.name}"))
            msg = f"batch merge={merged_path.name} + checkpoint + info.db"
        else:
            msg = "checkpoint + info.db (no pending fragments)"

        self.commit_paths(files, commit_message=msg)

    def publish_info_db(self, base_path: str | Path) -> None:
        """Upload info.db alone (e.g. after a PICS job)."""
        local = Path(base_path) / "db" / "info" / "steam_apps_info.db"

        if local.is_file():
            self.commit_paths(
                [(local, INFO_DB_REPO_PATH)],
                commit_message="update info.db",
            )

    def publish_checkpoint(self, base_path: str | Path) -> None:
        local = Path(base_path) / "checkpoints" / "checkpoint.json"

        if local.is_file():
            self.commit_paths(
                [(local, CHECKPOINT_REPO_PATH)],
                commit_message="update checkpoint",
            )

    def auth_mode_hint(self) -> str:
        """Non-secret description of how auth will be resolved (for logs)."""
        if os.environ.get("HF_OIDC_RESOURCE"):
            return "oidc (HF_OIDC_RESOURCE set)"
        if os.environ.get("HF_TOKEN") or os.environ.get("HUGGING_FACE_HUB_TOKEN"):
            return "env token (HF_TOKEN)"
        return "default hub credentials (may fail if not logged in)"
