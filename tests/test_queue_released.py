"""Queue release eligibility: released + legacy null, not prerelease/coming_soon."""

from __future__ import annotations

import shutil
from pathlib import Path

from sqlalchemy import create_engine
from sqlalchemy.orm import Session

from db.info_models import App
from db.info_models import Model as InfoModel
from pipeline.queue import get_filtered_appids


def _seed(base: Path, rows: list[App]) -> None:
    if base.exists():
        shutil.rmtree(base)

    info = base / "db" / "info" / "steam_apps_info.db"
    info.parent.mkdir(parents=True, exist_ok=True)

    eng = create_engine(f"sqlite:///{info}")
    InfoModel.metadata.create_all(eng)
    with Session(eng) as s:
        s.add_all(rows)
        s.commit()

    eng.dispose()


def test_only_released_and_legacy_null(tmp: Path) -> None:
    base = tmp / "a"
    _seed(
        base,
        [
            App(appid=1, name="R", type="game", release_state="released", priority=1.0),
            App(appid=2, name="U", type="game", release_state="prerelease", priority=1.0),
            App(appid=3, name="N", type="game", release_state=None, priority=1.0),
            App(appid=4, name="C", type="game", release_state=None, release_coming_soon=True, priority=1.0),
            App(appid=5, name="F", type="game", release_state=None, release_coming_soon=False, priority=1.0),
        ],
    )
    ids = set(get_filtered_appids(0.0, base))
    assert ids == {1, 3, 5}


def test_released_unprioritized(tmp: Path) -> None:
    base = tmp / "b"
    _seed(
        base,
        [
            App(appid=1, name="R", type="game", release_state="released", priority=1.0),
            App(appid=4, name="Z", type="game", release_state="released", priority=None),
            App(appid=6, name="L", type="game", release_state=None, priority=None),
        ],
    )
    ids = set(get_filtered_appids("unprioritized", base))
    assert ids == {4, 6}


def test_all_excludes_prerelease(tmp: Path) -> None:
    base = tmp / "c"
    _seed(
        base,
        [
            App(appid=1, name="R", type="game", release_state="released", priority=1.0),
            App(appid=2, name="U", type="game", release_state="prerelease", priority=1.0),
            App(appid=3, name="N", type="game", release_state=None, priority=1.0),
        ],
    )
    ids = set(get_filtered_appids("all", base))
    assert ids == {1, 3}
