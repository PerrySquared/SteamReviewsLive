"""open merge batch under db/merged/<ts>.db.tmp

``.db.tmp`` — crawl/write in progress (committed per trusted app).
``.db``     — batch finished writing; ready to publish (or publish retry).

On flush, rename ``*.db.tmp`` → ``*.db``. Publish failure leaves ``*.db``.
After successful Hub publish, local ``*.db`` is removed. Startup can drop
local ``*.db`` files that already exist on the Hub (existence check only).
"""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path

from sqlalchemy import create_engine, delete, func, select, union
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.orm import Session

from db.reviews_models import Author, Game, Hardware, Model, Reaction, Review

MERGED_DIR = "merged"


def merged_dir(base_path: str | Path) -> Path:
    return Path(base_path) / "db" / MERGED_DIR


def list_open_batch_paths(base_path: str | Path) -> list[Path]:
    """unpublished in-progress batch files (*.db.tmp)"""
    d = merged_dir(base_path)

    if not d.is_dir():
        return []

    return sorted(p for p in d.glob("*.db.tmp") if p.is_file())


def list_frozen_batch_paths(base_path: str | Path) -> list[Path]:
    """finished local batches awaiting publish (*.db)"""
    d = merged_dir(base_path)

    if not d.is_dir():
        return []

    return sorted(p for p in d.glob("*.db") if p.is_file() and not p.name.endswith(".tmp"))


def open_batch_path(base_path: str | Path) -> Path | None:
    paths = list_open_batch_paths(base_path)

    return paths[-1] if paths else None


def ensure_open_batch(base_path: str | Path) -> Path:
    """return existing open *.db.tmp or create a new timestamped one"""
    existing = open_batch_path(base_path)

    if existing is not None:
        return existing

    d = merged_dir(base_path)
    d.mkdir(parents=True, exist_ok=True)
    ts = datetime.now(UTC).strftime("%Y%m%dT%H%M%S%fZ")
    path = d / f"{ts}.db.tmp"

    eng = create_engine(f"sqlite:///{path}")
    Model.metadata.create_all(eng)
    eng.dispose()

    return path


def record_app_in_open_batch(base_path: str | Path, appid: int) -> None:
    """mark app as present in the open batch with no reviews (zero-review finish)

    inserts a games row so reconcile treats the app as covered without review rows.
    """
    path = ensure_open_batch(base_path)
    eng = create_engine(f"sqlite:///{path}")
    try:
        with Session(eng) as session:
            session.execute(
                sqlite_insert(Game).values(appid=int(appid)).on_conflict_do_nothing(index_elements=["appid"])
            )
            session.commit()
    finally:
        eng.dispose()


def open_batch_exists_with_data(base_path: str | Path) -> bool:
    path = open_batch_path(base_path)

    if path is None or not path.is_file() or path.stat().st_size <= 0:
        return False

    try:
        eng = create_engine(f"sqlite:///{path}")
        with Session(eng) as session:
            n = session.scalar(select(func.count()).select_from(Review))
        eng.dispose()

        return int(n or 0) > 0

    except Exception:
        return path.stat().st_size > 4096


def open_batch_size_bytes(base_path: str | Path) -> int:
    path = open_batch_path(base_path)

    if path is None:
        return 0

    try:
        return path.stat().st_size if path.is_file() else 0
    except OSError:
        return 0


def _appids_in_db_file(path: Path) -> set[int]:
    """appids with reviews and/or a games row (zero-review trusted finish)"""
    try:
        eng = create_engine(f"sqlite:///{path}")
        with Session(eng) as session:
            stmt = union(
                select(Game.appid),
                select(Review.appid).distinct(),
            )
            rows = session.execute(stmt).fetchall()
        eng.dispose()

        return {int(r[0]) for r in rows}

    except Exception:
        return set()


def appids_in_open_batch(base_path: str | Path) -> set[int]:
    path = open_batch_path(base_path)
    if path is None or not path.is_file():
        return set()

    return _appids_in_db_file(path)


def appids_in_frozen_batches(base_path: str | Path) -> set[int]:
    out: set[int] = set()

    for path in list_frozen_batch_paths(base_path):
        out |= _appids_in_db_file(path)

    return out


def appids_pending_local(base_path: str | Path) -> set[int]:
    """appids in in-progress .tmp or finished-but-local .db"""
    return appids_in_open_batch(base_path) | appids_in_frozen_batches(base_path)


def delete_app_from_open_batch(base_path: str | Path, appid: int) -> None:
    path = open_batch_path(base_path)
    if path is None or not path.is_file():
        return

    eng = create_engine(f"sqlite:///{path}")
    try:
        with Session(eng) as session:
            appid = int(appid)
            review_ids = select(Review.recommendationid).where(Review.appid == appid)
            steamids = list(session.scalars(select(Review.steamid).where(Review.appid == appid).distinct()).all())

            session.execute(delete(Reaction).where(Reaction.recommendationid.in_(review_ids)))
            session.execute(delete(Hardware).where(Hardware.recommendationid.in_(review_ids)))
            session.execute(delete(Review).where(Review.appid == appid))
            session.execute(
                delete(Game).where(
                    Game.appid == appid,
                    ~select(Review.recommendationid).where(Review.appid == appid).exists(),
                )
            )

            for sid in steamids:
                session.execute(
                    delete(Author).where(
                        Author.steamid == sid,
                        ~select(Review.recommendationid).where(Review.steamid == sid).exists(),
                    )
                )

            session.commit()

    finally:
        eng.dispose()


def strip_incomplete_apps_from_open_batch(
    base_path: str | Path,
    completed_appids: set[int] | list[int],
) -> list[int]:
    """Remove open-batch rows for apps not in completed_appids (e.g. after OOM).

    Trusted apps are recorded on the checkpoint only after a successful finish;
    anything still in the open batch without that mark is incomplete and must
    not be frozen/published. Returns sorted appids that were stripped.
    """
    completed = {int(x) for x in completed_appids}
    pending = appids_in_open_batch(base_path)
    incomplete = sorted(pending - completed)

    for appid in incomplete:
        delete_app_from_open_batch(base_path, appid)

    return incomplete


def discard_open_batch(base_path: str | Path) -> None:
    """delete in-progress *.db.tmp only (not frozen *.db)"""
    for path in list_open_batch_paths(base_path):
        path.unlink(missing_ok=True)


def freeze_open_batch(base_path: str | Path) -> Path | None:
    """rename active *.db.tmp -> *.db (write complete, ready to publish)"""
    src = open_batch_path(base_path)
    if src is None or not open_batch_exists_with_data(base_path):
        return None

    dest = src.with_name(src.name[: -len(".tmp")])
    if dest.exists():
        dest.unlink()
    src.replace(dest)

    return dest
