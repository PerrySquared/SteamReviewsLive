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
                    name="touched-new",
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
        store_ids = set(fetcher.appids_for_store_release_fetch(session, db, touched_ids={5}, release_from=None))
        verify_ids = set(fetcher.appids_for_pics_state_verify(session, db))

    # 1 due by schedule (yearly after past day); 4 coming soon quarterly; 5 touched this run
    assert 1 in store_ids
    assert 5 in store_ids
    assert 2 not in store_ids  # future
    assert 3 not in store_ids  # released / not in unreleased list
    # verify: past concrete still unreleased
    assert 1 in verify_ids
    assert 2 not in verify_ids
    assert 3 not in verify_ids
