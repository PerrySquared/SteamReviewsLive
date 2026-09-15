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
    apps/<appid>/<YYYYMMDDTHHMMSSZ>.db
"""

from __future__ import annotations

import os
from pathlib import Path

from huggingface_hub import HfApi, hf_hub_download
from huggingface_hub.errors import EntryNotFoundError, RepositoryNotFoundError

# Paths inside the dataset repo
INFO_DB_REPO_PATH = "info/steam_apps_info.db"
CHECKPOINT_REPO_PATH = "checkpoints/checkpoint.json"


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

    def upload_file(
        self,
        local_path: Path,
        path_in_repo: str,
        *,
        commit_message: str | None = None,
    ) -> None:
        local_path = Path(local_path)

        if not local_path.is_file():
            raise FileNotFoundError(f"nothing to upload: {local_path}")

        self._api.upload_file(
            path_or_fileobj=str(local_path),
            path_in_repo=path_in_repo,
            repo_id=self.repo_id,
            repo_type=self.repo_type,
            commit_message=commit_message or f"update {path_in_repo}",
            token=None,
        )

    def pull_workspace(self, base_path: str | Path) -> None:
        """Mirror info.db + checkpoint into the local working tree (if present)."""
        base = Path(base_path)
        info_local = base / "db" / "info" / "steam_apps_info.db"
        ckpt_local = base / "checkpoints" / "checkpoint.json"

        self.download_file(INFO_DB_REPO_PATH, info_local)
        self.download_file(CHECKPOINT_REPO_PATH, ckpt_local)

    def publish_info_db(self, base_path: str | Path) -> None:
        local = Path(base_path) / "db" / "info" / "steam_apps_info.db"

        if local.is_file():
            self.upload_file(local, INFO_DB_REPO_PATH, commit_message="update info.db")

    def publish_checkpoint(self, base_path: str | Path) -> None:
        local = Path(base_path) / "checkpoints" / "checkpoint.json"

        if local.is_file():
            self.upload_file(
                local, CHECKPOINT_REPO_PATH, commit_message="update checkpoint"
            )

    def publish_fragment(self, local_db: Path, appid: int) -> None:
        local_db = Path(local_db)
        path_in_repo = f"apps/{appid}/{local_db.name}"

        self.upload_file(
            local_db,
            path_in_repo,
            commit_message=f"reviews fragment appid={appid} {local_db.name}",
        )

    def auth_mode_hint(self) -> str:
        """Non-secret description of how auth will be resolved (for logs)."""
        if os.environ.get("HF_OIDC_RESOURCE"):
            return "oidc (HF_OIDC_RESOURCE set)"
        if os.environ.get("HF_TOKEN") or os.environ.get("HUGGING_FACE_HUB_TOKEN"):
            return "env token (HF_TOKEN)"
        return "default hub credentials (may fail if not logged in)"
