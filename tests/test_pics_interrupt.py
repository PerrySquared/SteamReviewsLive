"""Interrupt / resume behavior for InfoFetcher.update stages.

Stages under test (mocked Steam + Store — no network):

1. mid-PICS ID scan (after a committed chunk, fail before next)
2. after PICS, before Store
3. mid-Store release-date loop
4. after Store, mid–PICS verify

Expectations: committed progress survives; next update can continue without
corrupt meta; Store candidates remain coherent.
"""

from __future__ import annotations

import sys
import types
from datetime import UTC, datetime
from pathlib import Path
from typing import TypeVar, cast

from sqlalchemy import create_engine, text
from sqlalchemy.orm import Session

from db.info_models import App, InfoDatabase, Meta
from db.info_models import Model as InfoModel

_T = TypeVar("_T")


def _return_constant(value: _T, *args: object, **kwargs: object) -> _T:
    _ = (args, kwargs)
    return value


class _FakeSteamClient:
    def anonymous_login(self):
        return 1

    def logout(self):
        return None

    def get_changes_since(self, *_args, **_kwargs):
        _ = (_args, _kwargs)
        return types.SimpleNamespace(
            app_changes=[],
            current_change_number=100,
            force_full_app_update=False,
        )

    def get_product_info(self, **_):
        return {"apps": {}}


def _install_steam_stubs() -> None:
    """Ensure PICS.info_fetcher uses a logout-capable fake client (even if real steam is installed)."""
    steam = types.ModuleType("steam")
    steam.__path__ = []  # type: ignore[attr-defined]
    client_mod = types.ModuleType("steam.client")
    enums = types.ModuleType("steam.enums")
    client_mod.SteamClient = _FakeSteamClient  # type: ignore[attr-defined]
    enums.EResult = types.SimpleNamespace(OK=1)  # type: ignore[attr-defined]
    sys.modules["steam"] = steam
    sys.modules["steam.client"] = client_mod
    sys.modules["steam.enums"] = enums
    # patch already-imported binding used by InfoFetcher
    import PICS.info_fetcher as ifetch

    ifetch.SteamClient = _FakeSteamClient  # type: ignore[misc,assignment]
    ifetch.EResult = enums.EResult  # type: ignore[misc,assignment]


def _base(tmp: Path) -> Path:
    root = tmp / "ws"
    (root / "db" / "info").mkdir(parents=True)
    return root


def _info_db(root: Path) -> Path:
    return root / "db" / "info" / "steam_apps_info.db"


def _seed_meta(path: Path, *, changenumber: int = 50, scanned_to: int = 0) -> None:
    eng = create_engine(f"sqlite:///{path}")
    InfoModel.metadata.create_all(eng)
    with Session(eng) as s:
        s.merge(Meta(id=1, changenumber=changenumber, scanned_to=scanned_to))
        s.commit()
    eng.dispose()


def _read_meta(path: Path) -> tuple[int, int]:
    eng = create_engine(f"sqlite:///{path}")
    with eng.connect() as c:
        row = c.execute(text("SELECT changenumber, scanned_to FROM meta WHERE id=1")).fetchone()
    eng.dispose()
    assert row is not None
    return int(row[0]), int(row[1])


def _count_apps(path: Path) -> int:
    eng = create_engine(f"sqlite:///{path}")
    with eng.connect() as c:
        n = c.execute(text("SELECT COUNT(*) FROM apps")).scalar()
    eng.dispose()
    return int(n or 0)


def test_interrupt_mid_id_scan_keeps_scanned_to(tmp: Path) -> None:
    """Fail on the second scan chunk; first chunk's scanned_to must remain."""
    _install_steam_stubs()
    from PICS.info_fetcher import InfoFetcher

    root = _base(tmp)
    path = _info_db(root)
    _seed_meta(path, changenumber=0, scanned_to=0)

    fetcher = InfoFetcher(root)
    calls = {"n": 0}

    def probe(session, database, _client, ids, **_kwargs):
        _ = (_client, _kwargs)
        calls["n"] += 1
        # first chunk ok — write a fake app and let real commit path advance scanned_to
        if calls["n"] == 1:
            database.upsert_apps(
                session,
                [{"appid": ids[0], "name": "G", "type": "game", "release_state": None}],
            )
            return 1, {ids[0]}, 1

        raise RuntimeError("simulated kill mid-PICS scan")

    fetcher.probe_pics_and_upsert = probe  # type: ignore[method-assign]
    fetcher.login_anonymous = lambda *args, **kwargs: _return_constant(True, *args, **kwargs)  # type: ignore[method-assign]

    # CHECKPOINT is 100_000 — use small ceiling via monkeypatch
    InfoFetcher.CHECKPOINT = 10
    try:
        try:
            fetcher.update(scan_to=25, scan_from=1)
            raise AssertionError("expected RuntimeError")
        except RuntimeError as exc:
            assert "mid-PICS" in str(exc)
    finally:
        InfoFetcher.CHECKPOINT = 100_000

    cn, scanned = _read_meta(path)
    ok_apps = _count_apps(path)
    # First chunk committed scanned_to; the baseline changenumber must remain pending.
    assert scanned == 10, f"scanned_to={scanned}"
    assert ok_apps >= 1
    assert cn == 0, f"baseline changenumber must wait for the full PICS scan, got {cn}"


def test_force_full_app_update_scans_from_one_and_counts_pics_hits(tmp: Path) -> None:
    _install_steam_stubs()
    from PICS.info_fetcher import InfoFetcher

    root = _base(tmp)
    path = _info_db(root)
    _seed_meta(path, changenumber=50, scanned_to=500)

    fetcher = InfoFetcher(root)
    seen_starts: list[int] = []

    def probe(_session, _database, _client, ids, **_kwargs):
        _ = (_session, _database, _client, _kwargs)
        seen_starts.append(ids[0])
        # Existing rows may be unchanged; raw PICS hits must still reset the empty streak.
        return 0, set(), 1 if len(seen_starts) == 1 else 0

    class _ForceFullClient:
        def anonymous_login(self):
            return 1

        def logout(self):
            return None

        def get_changes_since(self, changenumber, **_kwargs):
            _ = _kwargs
            assert changenumber == 50
            return types.SimpleNamespace(
                app_changes=[],
                current_change_number=99,
                force_full_app_update=True,
            )

    import PICS.info_fetcher as ifetch

    orig_client = ifetch.SteamClient
    orig_checkpoint = InfoFetcher.CHECKPOINT
    ifetch.SteamClient = _ForceFullClient  # type: ignore[misc,assignment]
    InfoFetcher.CHECKPOINT = 10
    fetcher.probe_pics_and_upsert = probe  # type: ignore[method-assign]
    fetcher.login_anonymous = lambda *args, **kwargs: _return_constant(True, *args, **kwargs)  # type: ignore[method-assign]

    async def no_store(_appids, _database):
        _ = (_appids, _database)
        return 0

    fetcher.update_release_dates = no_store  # type: ignore[method-assign]
    try:
        result = fetcher.update()
    finally:
        ifetch.SteamClient = orig_client  # type: ignore[misc]
        InfoFetcher.CHECKPOINT = orig_checkpoint

    assert seen_starts == [1, 11, 21], f"expected scan from 1 through two empty chunks, got {seen_starts}"
    assert result["changenumber"] == 99


def test_pics_hit_count_includes_non_game_app_records(tmp: Path) -> None:
    _install_steam_stubs()
    from PICS.info_fetcher import InfoFetcher

    root = _base(tmp)
    fetcher = InfoFetcher(root)

    class _Client:
        logged_on = True

        def get_product_info(self, **_):
            return {
                "apps": {
                    "1": {"common": {"name": "Game", "type": "game", "releasestate": "released"}},
                    "2": {"common": {"name": "Tool", "type": "software"}},
                }
            }

    from steam.client import SteamClient

    with InfoDatabase(_info_db(root)) as database, database.session() as session:
        changed, candidates, pics_apps_found = fetcher.probe_pics_and_upsert(
            session,
            database,
            cast(SteamClient, _Client()),
            [1, 2],
        )

    assert changed == 1
    assert candidates == {1}
    assert pics_apps_found == 2


def test_interrupted_force_full_scan_keeps_old_changenumber(tmp: Path) -> None:
    _install_steam_stubs()
    from PICS.info_fetcher import InfoFetcher

    root = _base(tmp)
    path = _info_db(root)
    _seed_meta(path, changenumber=50, scanned_to=500)

    class _ForceFullClient:
        def anonymous_login(self):
            return 1

        def logout(self):
            return None

        def get_changes_since(self, changenumber, **_kwargs):
            _ = _kwargs
            assert changenumber == 50
            return types.SimpleNamespace(
                app_changes=[],
                current_change_number=99,
                force_full_app_update=True,
            )

    import PICS.info_fetcher as ifetch

    orig_client = ifetch.SteamClient
    ifetch.SteamClient = _ForceFullClient  # type: ignore[misc,assignment]

    fetcher = InfoFetcher(root)
    fetcher.login_anonymous = lambda *args, **kwargs: _return_constant(True, *args, **kwargs)  # type: ignore[method-assign]

    def fail_probe(*_args, **_kwargs):
        _ = (_args, _kwargs)
        raise RuntimeError("simulated failure during forced PICS scan")

    fetcher.probe_pics_and_upsert = fail_probe  # type: ignore[method-assign]
    try:
        try:
            fetcher.update()
            raise AssertionError("expected RuntimeError")
        except RuntimeError as exc:
            assert "forced PICS scan" in str(exc)
    finally:
        ifetch.SteamClient = orig_client  # type: ignore[misc]

    cn, _ = _read_meta(path)
    assert cn == 50, f"interrupted full scan must leave changenumber unchanged, got {cn}"


def test_interrupt_between_pics_and_store_keeps_apps(tmp: Path) -> None:
    """PICS upsert committed; fail before any Store write — apps + meta stay."""
    _install_steam_stubs()
    from PICS.info_fetcher import InfoFetcher

    root = _base(tmp)
    path = _info_db(root)
    _seed_meta(path, changenumber=10, scanned_to=0)

    fetcher = InfoFetcher(root)

    def probe(session, database, _client, ids, **_kwargs):
        _ = (_client, ids, _kwargs)
        database.upsert_apps(
            session,
            [
                {
                    "appid": 501,
                    "name": "NewGame",
                    "type": "game",
                    "release_state": "prerelease",
                }
            ],
        )
        return 1, {501}, 1

    async def store_boom(_appids, _database):
        _ = (_appids, _database)
        raise RuntimeError("simulated kill between PICS and Store")

    fetcher.probe_pics_and_upsert = probe  # type: ignore[method-assign]
    fetcher.login_anonymous = lambda *args, **kwargs: _return_constant(True, *args, **kwargs)  # type: ignore[method-assign]
    fetcher.update_release_dates = store_boom  # type: ignore[method-assign]

    # force changelist path with one changed id
    class _Client:
        def anonymous_login(self):
            return 1

        def logout(self):
            return None

        def get_changes_since(self, *_args, **_kwargs):
            _ = (_args, _kwargs)
            ch = types.SimpleNamespace(appid=501)
            return types.SimpleNamespace(
                app_changes=[ch],
                current_change_number=99,
                force_full_app_update=False,
            )

        def get_product_info(self, **_):
            return {"apps": {}}

    import PICS.info_fetcher as ifetch

    orig = ifetch.SteamClient
    ifetch.SteamClient = _Client  # type: ignore[misc,assignment]
    try:
        try:
            fetcher.update()
            raise AssertionError("expected RuntimeError")
        except RuntimeError as exc:
            assert "between PICS and Store" in str(exc)
    finally:
        ifetch.SteamClient = orig  # type: ignore[misc]

    cn, _ = _read_meta(path)
    assert cn == 99, f"changenumber should advance after PICS commit, got {cn}"
    eng = create_engine(f"sqlite:///{path}")
    with eng.connect() as c:
        name = c.execute(text("SELECT name FROM apps WHERE appid=501")).scalar()
        date_raw = c.execute(text("SELECT release_date_raw FROM apps WHERE appid=501")).scalar()
    eng.dispose()
    assert name == "NewGame"
    assert date_raw is None  # Store never ran


def test_interrupt_mid_store_keeps_earlier_dates(tmp: Path) -> None:
    """First Store updates commit; fail on later appid — earlier dates remain."""
    _install_steam_stubs()
    from PICS.info_fetcher import InfoFetcher

    root = _base(tmp)
    path = _info_db(root)
    _seed_meta(path, changenumber=5, scanned_to=0)
    eng = create_engine(f"sqlite:///{path}")
    InfoModel.metadata.create_all(eng)
    with Session(eng) as s:
        s.merge(Meta(id=1, changenumber=5, scanned_to=0))
        for aid in (1, 2, 3):
            s.merge(
                App(
                    appid=aid,
                    name=f"G{aid}",
                    type="game",
                    release_state="prerelease",
                    release_date_raw=None,
                    updated_at=datetime(2020, 1, 1, tzinfo=UTC),
                )
            )
        s.commit()
    eng.dispose()

    fetcher = InfoFetcher(root)
    seen: list[int] = []

    async def store_partial(appids, database):
        # simulate update_release_dates writing per app with commits
        for appid in appids:
            seen.append(appid)
            with database.session() as session:
                database.update_release_data(session, appid, False, f"1 Jan, 202{appid}")
            if appid == 2:
                raise RuntimeError("simulated kill mid-Store")
        return len(seen)

    fetcher.login_anonymous = lambda *args, **kwargs: _return_constant(True, *args, **kwargs)  # type: ignore[method-assign]
    fetcher.probe_pics_and_upsert = lambda *args, **kwargs: _return_constant((0, set(), 0), *args, **kwargs)  # type: ignore[method-assign]
    fetcher.update_release_dates = store_partial  # type: ignore[method-assign]
    fetcher.get_appids_for_store_release_fetch = (  # type: ignore[method-assign]
        lambda *args, **kwargs: _return_constant([1, 2, 3], *args, **kwargs)
    )
    fetcher.get_unreleased_appids_past_release_date = (  # type: ignore[method-assign]
        lambda *args, **kwargs: _return_constant([], *args, **kwargs)
    )

    try:
        fetcher.update()
        raise AssertionError("expected RuntimeError")
    except RuntimeError as exc:
        assert "mid-Store" in str(exc)

    eng = create_engine(f"sqlite:///{path}")
    with eng.connect() as c:
        d1 = c.execute(text("SELECT release_date_raw FROM apps WHERE appid=1")).scalar()
        d2 = c.execute(text("SELECT release_date_raw FROM apps WHERE appid=2")).scalar()
        d3 = c.execute(text("SELECT release_date_raw FROM apps WHERE appid=3")).scalar()
    eng.dispose()
    assert d1 == "1 Jan, 2021"
    # app 2 may have been written before the raise in our mock (we write then raise)
    assert d2 == "1 Jan, 2022"
    assert d3 is None  # never reached
    assert seen == [1, 2]


def test_interrupt_mid_pics_verify_keeps_store_dates(tmp: Path) -> None:
    """Store finished; fail during state-verify probe — dates kept, state may be partial."""
    _install_steam_stubs()
    from PICS.info_fetcher import InfoFetcher

    root = _base(tmp)
    path = _info_db(root)
    eng = create_engine(f"sqlite:///{path}")
    InfoModel.metadata.create_all(eng)
    with Session(eng) as s:
        s.merge(Meta(id=1, changenumber=5, scanned_to=0))
        s.merge(
            App(
                appid=7,
                name="Due",
                type="game",
                release_state="prerelease",
                release_date_raw="1 Jan, 2020",
                release_coming_soon=False,
                updated_at=datetime(2020, 1, 1, tzinfo=UTC),
            )
        )
        s.commit()
    eng.dispose()

    fetcher = InfoFetcher(root)
    verify_calls = {"n": 0}

    def probe(_session, _database, _client, _ids, **_kwargs):
        _ = (_session, _database, _client, _ids, _kwargs)
        verify_calls["n"] += 1
        raise RuntimeError("simulated kill mid-PICS verify")

    async def store_ok(appids, database):
        with database.session() as session:
            for appid in appids:
                database.update_release_data(session, appid, False, "1 Jan, 2020")
        return len(appids)

    fetcher.login_anonymous = lambda *args, **kwargs: _return_constant(True, *args, **kwargs)  # type: ignore[method-assign]
    fetcher.probe_pics_and_upsert = probe  # type: ignore[method-assign]
    fetcher.update_release_dates = store_ok  # type: ignore[method-assign]
    fetcher.get_appids_for_store_release_fetch = (  # type: ignore[method-assign]
        lambda *args, **kwargs: _return_constant([7], *args, **kwargs)
    )
    # real verify list would include 7; keep real method

    try:
        fetcher.update()
        raise AssertionError("expected RuntimeError")
    except RuntimeError as exc:
        assert "mid-PICS verify" in str(exc)

    eng = create_engine(f"sqlite:///{path}")
    with eng.connect() as c:
        raw = c.execute(text("SELECT release_date_raw, release_coming_soon FROM apps WHERE appid=7")).fetchone()
        state = c.execute(text("SELECT release_state FROM apps WHERE appid=7")).scalar()
    eng.dispose()
    assert raw is not None
    assert raw[0] == "1 Jan, 2020"
    assert raw[1] in (0, False, None) or raw[1] is False
    # state not flipped because verify failed
    assert state == "prerelease"
    assert verify_calls["n"] >= 1


def test_resume_after_mid_scan_continues_from_scanned_to(tmp: Path) -> None:
    """Second update with scan_from default uses meta.scanned_to + 1."""
    _install_steam_stubs()
    from PICS.info_fetcher import InfoFetcher

    root = _base(tmp)
    path = _info_db(root)
    _seed_meta(path, changenumber=20, scanned_to=10)

    fetcher = InfoFetcher(root)
    seen_first_ids: list[list[int]] = []

    def probe(_session, _database, _client, ids, **_kwargs):
        _ = (_session, _database, _client, _kwargs)
        seen_first_ids.append(list(ids))
        return 0, set(), 0

    fetcher.probe_pics_and_upsert = probe  # type: ignore[method-assign]
    fetcher.login_anonymous = lambda *args, **kwargs: _return_constant(True, *args, **kwargs)  # type: ignore[method-assign]

    async def no_store(_appids, _database):
        _ = (_appids, _database)
        return 0

    fetcher.update_release_dates = no_store  # type: ignore[method-assign]
    fetcher.get_unreleased_appids_past_release_date = (  # type: ignore[method-assign]
        lambda *args, **kwargs: _return_constant([], *args, **kwargs)
    )

    InfoFetcher.CHECKPOINT = 10
    try:
        fetcher.update(scan_to=30)  # start defaults to scanned_to+1 = 11
    finally:
        InfoFetcher.CHECKPOINT = 100_000

    assert seen_first_ids, "expected at least one scan chunk"
    assert seen_first_ids[0][0] == 11, f"resume should start at 11, got {seen_first_ids[0][:3]}"
    cn, scanned = _read_meta(path)
    assert scanned == 30
    assert cn >= 20  # may advance via mocked changelist baseline
