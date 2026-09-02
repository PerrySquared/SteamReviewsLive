"""SQLite schema and helpers for Steam apps (games + DLC)."""

from __future__ import annotations

from collections.abc import Iterable
from datetime import UTC, datetime
from pathlib import Path

from sqlalchemy import (
    BigInteger,
    DateTime,
    ForeignKey,
    Integer,
    MetaData,
    String,
    create_engine,
    select,
    text,
)
from sqlalchemy.orm import (
    DeclarativeBase,
    Mapped,
    Session,
    mapped_column,
    relationship,
    sessionmaker,
)


class Model(DeclarativeBase):
    metadata = MetaData(
        naming_convention={
            "ix": "ix_%(column_0_label)s",
            "uq": "uq_%(table_name)s_%(column_0_name)s",
            "ck": "ck_%(table_name)s_%(constraint_name)s",
            "fk": "fk_%(table_name)s_%(column_0_name)s_%(referred_table_name)s",
            "pk": "pk_%(table_name)s",
        }
    )


class App(Model):
    __tablename__ = "apps"

    appid: Mapped[int] = mapped_column(Integer, primary_key=True)
    name: Mapped[str] = mapped_column(String, nullable=False)
    type: Mapped[str] = mapped_column(String, nullable=False, index=True)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        default=lambda: datetime.now(UTC),
    )
    priority: Mapped[int] = mapped_column(Integer, nullable=True, index=True)
    recent_entries: Mapped[list[RecentEntry]] = relationship(back_populates="app")


class RecentEntry(Model):
    __tablename__ = "recententrys"

    appid: Mapped[int] = mapped_column(ForeignKey("apps.appid"), primary_key=True)
    recommendationid: Mapped[str] = mapped_column(String(32), primary_key=True)
    steamid: Mapped[str] = mapped_column(String(17))
    timestamp_created: Mapped[int] = mapped_column(BigInteger)
    timestamp_updated: Mapped[int] = mapped_column(BigInteger)
    app: Mapped[App] = relationship(back_populates="recent_entries")


class Meta(Model):
    """Singleton row storing PICS changenumber and scan progress."""

    __tablename__ = "meta"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, default=1)
    changenumber: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    scanned_to: Mapped[int] = mapped_column(Integer, nullable=False, default=0)


def make_engine(db_path: str | Path):
    path = Path(db_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    url = f"sqlite:///{path.resolve()}"
    engine = create_engine(url, echo=False)
    Model.metadata.create_all(engine)
    return engine


def get_session_factory(engine):
    return sessionmaker(bind=engine, expire_on_commit=False)


def get_meta(session: Session) -> Meta:
    row = session.get(Meta, 1)
    if row is None:
        row = Meta(id=1, changenumber=0, scanned_to=0)
        session.add(row)
        session.commit()

    return row


def upsert_apps(
    session: Session,
    entries: Iterable[dict],
    *,
    now: datetime | None = None,
) -> int:
    """Insert or update apps. Returns number of rows touched.

    Each entry: {"appid": int, "name": str, "type": str}
    Only types "game" and "dlc" are expected; others are ignored by caller.
    """
    now = now or datetime.now(UTC)
    count = 0

    for e in entries:
        appid = int(e["appid"])
        name = e["name"]
        app_type = e["type"]
        existing = session.get(App, appid)

        if existing is None:
            session.add(App(appid=appid, name=name, type=app_type, updated_at=now))
            count += 1
        else:
            if existing.name != name or existing.type != app_type:
                existing.name = name
                existing.type = app_type
                existing.updated_at = now
                count += 1
            # even if unchanged we could refresh updated_at; keep it only on change
    session.commit()

    return count


def count_apps(session: Session, app_type: str | None = None) -> int:
    q = select(App)
    if app_type:
        q = q.where(App.type == app_type)

    return len(session.scalars(q).all())


def vacuum(engine) -> None:
    with engine.connect() as conn:
        conn.execute(text("VACUUM"))
        conn.commit()
