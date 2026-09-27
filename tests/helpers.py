"""fixtures for SteamReviewsLive-master verification"""

from __future__ import annotations

import json
import shutil
from datetime import UTC, datetime
from pathlib import Path
from typing import Literal, cast

from sqlalchemy import create_engine, text
from sqlalchemy.orm import Session

from db.info_models import App
from db.info_models import Model as InfoModel
from db.open_batch import ensure_open_batch
from db.reviews_models import Author, Game, Review
from db.reviews_models import Model as ReviewModel
from pipeline.checkpoint import _persist_checkpoint, write_checkpoint
from pipeline.hf_store import CHECKPOINT_REPO_PATH, INFO_DB_REPO_PATH, HfStore


class FakeHub:
    def __init__(self, hub_root: Path) -> None:
        self.hub_root = Path(hub_root)
        self.hub_root.mkdir(parents=True, exist_ok=True)
        self.commits: list[str] = []
        self.fail_next_publish = False
        self.fail_n_publishes = 0

    def file_exists(self, path_in_repo: str) -> bool:
        return (self.hub_root / path_in_repo).is_file()

    def download_file(self, path_in_repo: str, local_path: Path) -> bool:
        src = self.hub_root / path_in_repo
        local_path = Path(local_path)
        local_path.parent.mkdir(parents=True, exist_ok=True)

        if not src.is_file():
            return False

        local_path.write_bytes(src.read_bytes())

        return True

    def publish_merge_bundle(self, base_path, merged_path=None) -> None:
        if self.fail_n_publishes > 0:
            self.fail_n_publishes -= 1
            raise RuntimeError("simulated HF publish failure")

        if self.fail_next_publish:
            self.fail_next_publish = False
            raise RuntimeError("simulated HF publish failure")

        base = Path(base_path)
        info_local = base / "db/info/steam_apps_info.db"
        ckpt_local = base / "checkpoints/checkpoint.json"

        if not ckpt_local.is_file():
            raise FileNotFoundError(ckpt_local)
        if not info_local.is_file():
            raise FileNotFoundError(info_local)

        files = [(ckpt_local, CHECKPOINT_REPO_PATH), (info_local, INFO_DB_REPO_PATH)]
        names = []

        if merged_path is not None:
            raw = merged_path if isinstance(merged_path, list) else [merged_path]
            for mp in raw:
                mp = Path(mp)
                if not mp.is_file():
                    raise FileNotFoundError(mp)

                files.insert(0, (mp, f"merged/{mp.name}"))
                names.append(mp.name)

        msg = f"merge={','.join(names)}" if names else "checkpoint+info"

        for local, repo in files:
            dest = self.hub_root / repo
            dest.parent.mkdir(parents=True, exist_ok=True)
            dest.write_bytes(Path(local).read_bytes())

        self.commits.append(msg)

    def hub_completed(self) -> set[int]:
        p = self.hub_root / CHECKPOINT_REPO_PATH
        if not p.is_file():
            return set()

        return {int(x) for x in json.loads(p.read_text()).get("completed_appids") or []}

    def hub_merged_files(self) -> list[Path]:
        d = self.hub_root / "merged"
        if not d.is_dir():
            return []

        return sorted(d.glob("*.db"))

    def all_hub_review_ids(self) -> set[str]:
        ids: set[str] = set()
        for f in self.hub_merged_files():
            ids |= review_ids(f)

        return ids

    def all_hub_review_count(self) -> int:
        return sum(count_reviews(f) for f in self.hub_merged_files())


def workspace(path: Path) -> Path:
    if path.exists():
        shutil.rmtree(path)
    path.mkdir(parents=True)
    (path / "db/info").mkdir(parents=True)
    (path / "db/merged").mkdir(parents=True)
    (path / "checkpoints").mkdir(parents=True)
    return path


def seed_info(base: Path, appids: list[int]) -> None:
    p = base / "db/info/steam_apps_info.db"
    eng = create_engine(f"sqlite:///{p}")
    InfoModel.metadata.create_all(eng)

    with Session(eng) as s:
        for a in appids:
            s.merge(App(appid=a, name=f"Game{a}", type="game", priority=1.0))
        s.commit()

    eng.dispose()


def ensure_app(base: Path, appid: int) -> None:
    eng = create_engine(f"sqlite:///{base / 'db/info/steam_apps_info.db'}")
    with Session(eng) as s:
        s.merge(App(appid=appid, name=f"Game{appid}", type="game", priority=1.0))
        s.commit()

    eng.dispose()


def empty_checkpoint(base: Path, *, workspace: Literal["local", "remote"] = "local") -> None:
    _persist_checkpoint(
        {
            "base_path": str(base),
            "min_priority": "0",
            "until_timestamp": None,
            "workspace": workspace,
            "last_completed_appid": None,
            "completed_appids": [],
            "updated_at": datetime.now(UTC).isoformat(),
        },
        base,
    )


def make_fragment(
    base: Path,
    appid: int,
    *,
    n_reviews: int = 3,
    pad_bytes: int = 0,
    recommendation_prefix: str | None = None,
) -> Path:
    path = ensure_open_batch(base)
    eng = create_engine(f"sqlite:///{path}")

    ReviewModel.metadata.create_all(eng)

    prefix = recommendation_prefix or str(appid)

    with Session(eng) as s:
        s.merge(Game(appid=appid))
        for i in range(n_reviews):
            sid = f"7{appid:06d}{i:010d}"[:17]
            s.merge(Author(steamid=sid, personaname=f"u{i}"))
            s.merge(
                Review(
                    recommendationid=f"{prefix}_{i}",
                    steamid=sid,
                    appid=appid,
                    language="english",
                    review=f"text {i}",
                    timestamp_created=1_700_000_000 + i,
                    timestamp_updated=1_700_000_000 + i,
                    voted_up=True,
                    votes_up=0,
                    votes_funny=0,
                    weighted_vote_score=0.5,
                    comment_count=0,
                    steam_purchase=True,
                    received_for_free=False,
                    written_during_early_access=False,
                    primarily_steam_deck=False,
                )
            )
        s.commit()

    eng.dispose()

    if pad_bytes:
        with open(path, "ab") as f:
            f.write(b"\0" * pad_bytes)

    return path


# alias used by tests


def complete_app(base: Path, appid: int, *, workspace: Literal["local", "remote"] = "local") -> None:
    ensure_app(base, appid)
    write_checkpoint(appid, base, min_priority=0, workspace=workspace)


def local_completed(base: Path) -> set[int]:
    p = base / "checkpoints/checkpoint.json"
    if not p.is_file():
        return set()

    return {int(x) for x in json.loads(p.read_text()).get("completed_appids") or []}


def count_reviews(db_path: Path | None) -> int:
    if db_path is None:
        return 0

    eng = create_engine(f"sqlite:///{db_path}")
    with eng.connect() as c:
        n = c.execute(text("SELECT COUNT(*) FROM reviews")).scalar()

    eng.dispose()

    return int(n or 0)


def review_ids(db_path: Path | None) -> set[str]:
    if db_path is None:
        return set()

    eng = create_engine(f"sqlite:///{db_path}")
    with eng.connect() as c:
        rows = c.execute(text("SELECT recommendationid FROM reviews")).fetchall()

    eng.dispose()

    return {r[0] for r in rows}


def as_store(hub: FakeHub) -> HfStore:
    """Test double accepted where HfStore is required."""
    return cast(HfStore, hub)
