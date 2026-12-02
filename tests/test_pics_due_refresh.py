"""Store schedule candidates + PICS state-verify list."""

from __future__ import annotations

import sys
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

from sqlalchemy import create_engine
from sqlalchemy.orm import Session

from db.info_models import App, InfoDatabase
from db.info_models import Model as InfoModel
from PICS.release_schedule import ReleasePrecision, classify_release_string, should_verify_release_state


def test_concrete_parse() -> None:
    p = classify_release_string("1 Sep, 2007")
    assert p.precision == ReleasePrecision.DAY and p.concrete_day == date(2007, 9, 1)
    assert classify_release_string("2028").precision != ReleasePrecision.DAY


def test_should_verify_state() -> None:
    today = date(2026, 9, 26)
    assert should_verify_release_state("1 Jan, 2020", release_state="prerelease", coming_soon=True, today=today)
    assert should_verify_release_state("Coming soon", release_state="prerelease", coming_soon=False, today=today)
    assert not should_verify_release_state("1 Jan, 2030", release_state="prerelease", coming_soon=True, today=today)
    assert not should_verify_release_state("1 Jan, 2020", release_state="released", coming_soon=False, today=today)


def test_store_and_verify_lists(tmp: Path) -> None:
    steam: Any = type(sys)("steam")
    steam.__path__ = []
    client: Any = type(sys)("steam.client")
    enums: Any = type(sys)("steam.enums")
    client.SteamClient = type("SteamClient", (), {})
    enums.EResult = type("EResult", (), {"OK": 1})

    sys.modules["steam"] = steam
    sys.modules["steam.client"] = client
    sys.modules["steam.enums"] = enums

    from PICS.info_fetcher import InfoFetcher

    info = tmp / "db" / "info" / "steam_apps_info.db"
    info.parent.mkdir(parents=True)
    eng = create_engine(f"sqlite:///{info}")
    InfoModel.metadata.create_all(eng)
    # today = date(2026, 9, 26)
    old = datetime(2020, 1, 1, tzinfo=UTC)

    with Session(eng) as s:
        s.add_all(
            [
                App(
                    appid=1,
                    name="due-day",
                    type="game",
                    release_state="prerelease",
                    release_date_raw="1 Jan, 2020",
                    updated_at=old,
                ),
                App(
                    appid=2,
                    name="future-day",
                    type="game",
                    release_state="prerelease",
                    release_date_raw="1 Jan, 2030",
                    updated_at=old,
                ),
                App(
                    appid=3,
                    name="released",
                    type="game",
                    release_state="released",
                    release_date_raw="1 Jan, 2020",
                    updated_at=old,
                ),
                App(
                    appid=4,
                    name="coming",
                    type="game",
                    release_state=None,
                    release_date_raw="Coming soon",
                    updated_at=old,
                ),
                App(
                    appid=5,
                    name="pics-new-or-state-changed",
                    type="game",
                    release_state="prerelease",
                    release_date_raw=None,
                    updated_at=old,
                ),
            ]
        )
        s.commit()

    eng.dispose()

    fetcher = InfoFetcher(tmp)

    with InfoDatabase(info) as db, db.session() as session:
        store_ids = set(
            fetcher.get_appids_for_store_release_fetch(session, db, pics_new_or_state_changed={5}, release_from=None)
        )
        verify_ids = set(fetcher.get_unreleased_appids_past_release_date(session, db))

    # 1 due by schedule (yearly after past day); 4 coming soon quarterly; 5 touched this run
    assert 1 in store_ids
    assert 5 in store_ids
    assert 2 not in store_ids  # future
    assert 3 not in store_ids  # released / not in unreleased list
    # verify: past concrete still unreleased
    assert 1 in verify_ids
    assert 2 not in verify_ids
    assert 3 not in verify_ids


def test_filter_pics_new_or_release_state_changed(tmp: Path) -> None:
    import sys

    steam: Any = type(sys)("steam")
    steam.__path__ = []
    client: Any = type(sys)("steam.client")
    enums: Any = type(sys)("steam.enums")
    client.SteamClient = type("SteamClient", (), {})
    enums.EResult = type("EResult", (), {"OK": 1})
    sys.modules["steam"] = steam
    sys.modules["steam.client"] = client
    sys.modules["steam.enums"] = enums

    from sqlalchemy import create_engine
    from sqlalchemy.orm import Session

    from db.info_models import App
    from db.info_models import Model as InfoModel
    from PICS.info_fetcher import InfoFetcher

    info = tmp / "db" / "info" / "steam_apps_info.db"
    info.parent.mkdir(parents=True)
    eng = create_engine(f"sqlite:///{info}")
    InfoModel.metadata.create_all(eng)
    with Session(eng) as s:
        s.add(App(appid=1, name="A", type="game", release_state="prerelease", release_date_raw="1 Jan, 2027"))
        s.add(App(appid=2, name="B", type="game", release_state="prerelease", release_date_raw=None))
        s.add(App(appid=3, name="C", type="game", release_state="prerelease", release_date_raw="Coming soon"))
        s.commit()
        need = InfoFetcher.filter_pics_new_or_release_state_changed(
            s,
            [
                {"appid": 1, "name": "A", "type": "game", "release_state": "prerelease"},  # same state
                {"appid": 1, "name": "A2", "type": "game", "release_state": "released"},  # state change
                {"appid": 2, "name": "B", "type": "game", "release_state": "prerelease"},  # missing date, same state
                {"appid": 3, "name": "C", "type": "game", "release_state": "prerelease"},  # same state
                {"appid": 9, "name": "New", "type": "game", "release_state": None},  # new
            ],
        )
    eng.dispose()
    assert 1 in need  # state change
    assert 2 not in need  # same state — schedule can pick up missing date later
    assert 9 in need  # new
    assert 3 not in need  # same state


def test_upsert_prioritizes_newly_released_apps(tmp: Path) -> None:
    info = tmp / "db" / "info" / "steam_apps_info.db"
    with InfoDatabase(info) as database, database.session() as session:
        session.add_all(
            [
                App(appid=1, name="Transition", type="game", release_state="prerelease", priority=0.25),
                App(appid=2, name="Already released", type="game", release_state="released", priority=0.75),
            ]
        )
        session.commit()

        database.upsert_apps(
            session,
            [
                {"appid": 1, "name": "Transition", "type": "game", "release_state": "released"},
                {"appid": 2, "name": "Already released (renamed)", "type": "game", "release_state": "released"},
                {"appid": 3, "name": "New release", "type": "game", "release_state": "released"},
                {"appid": 4, "name": "Unreleased", "type": "game", "release_state": "prerelease"},
            ],
        )

        session.expire_all()
        assert session.get(App, 1).priority == 1.0
        assert session.get(App, 2).priority == 0.75
        assert session.get(App, 3).priority == 1.0
        assert session.get(App, 4).priority is None
