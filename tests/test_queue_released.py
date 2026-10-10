"""Queue release eligibility + priority band / unprioritized."""

from __future__ import annotations

import shutil
from pathlib import Path

from sqlalchemy import create_engine
from sqlalchemy.orm import Session

from db.info_models import App
from db.info_models import Model as InfoModel
from pipeline.queue import get_filtered_appids, resolve_priority_filter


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
    ids = set(get_filtered_appids(base, min_priority=0.0))
    assert ids == {1, 3, 5}


def test_released_unprioritized_only(tmp: Path) -> None:
    base = tmp / "b"
    _seed(
        base,
        [
            App(appid=1, name="R", type="game", release_state="released", priority=1.0),
            App(appid=4, name="Z", type="game", release_state="released", priority=None),
            App(appid=6, name="L", type="game", release_state=None, priority=None),
        ],
    )
    ids = set(get_filtered_appids(base, include_unprioritized=True))
    assert ids == {4, 6}


def test_all_non_null_via_min_max(tmp: Path) -> None:
    base = tmp / "c"
    _seed(
        base,
        [
            App(appid=1, name="R", type="game", release_state="released", priority=1.0),
            App(appid=2, name="U", type="game", release_state="prerelease", priority=1.0),
            App(appid=3, name="N", type="game", release_state=None, priority=0.5),
        ],
    )
    # min only -> max defaults to 1
    ids = set(get_filtered_appids(base, min_priority=0.0))
    assert ids == {1, 3}


def test_max_priority_inclusive_band(tmp: Path) -> None:
    base = tmp / "d"
    _seed(
        base,
        [
            App(appid=1, name="hi", type="game", release_state="released", priority=1.0),
            App(appid=2, name="mid", type="game", release_state="released", priority=0.0005),
            App(appid=3, name="lo", type="game", release_state="released", priority=0.00005),
            App(appid=4, name="null", type="game", release_state="released", priority=None),
            App(appid=5, name="edge", type="game", release_state="released", priority=0.001),
        ],
    )
    ids = set(get_filtered_appids(base, min_priority=0.0001, max_priority=0.001))
    assert ids == {2, 5}

    ids = set(get_filtered_appids(base, min_priority=0.001))
    # min only → max defaults to 1
    assert ids == {1, 5}

    ids = set(get_filtered_appids(base, min_priority=0.0001, max_priority=0.001, include_unprioritized=True))
    assert ids == {2, 4, 5}


def test_resolve_requires_one() -> None:
    try:
        resolve_priority_filter()
        assert False, "expected ValueError"
    except ValueError:
        pass

    f = resolve_priority_filter(min_priority=0.1)
    assert f.min_priority == 0.1 and f.max_priority == 1.0 and not f.include_unprioritized

    f = resolve_priority_filter(max_priority=0.5)
    assert f.min_priority == 0.0 and f.max_priority == 0.5

    f = resolve_priority_filter(include_unprioritized=True)
    assert f.min_priority is None and f.max_priority is None and f.include_unprioritized
