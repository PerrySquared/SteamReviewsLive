"""SQLite schema and helpers for Steam apps (games + DLC)."""

from __future__ import annotations

from collections.abc import Iterable
from datetime import UTC, datetime
from pathlib import Path
from typing import Self

from sqlalchemy import (
    BigInteger,
    Boolean,
    DateTime,
    Float,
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

    release_date_raw: Mapped[str | None] = mapped_column(String(64), nullable=True)
    release_coming_soon: Mapped[bool | None] = mapped_column(Boolean, nullable=True)
    release_state: Mapped[str | None] = mapped_column(
        String(16),
        nullable=True,
        index=True,
    )
    priority: Mapped[float | None] = mapped_column(Float, nullable=True, index=True)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        default=lambda: datetime.now(UTC),
    )
    recent_entries: Mapped[list[RecentEntry]] = relationship(back_populates="app")
    run_data: Mapped[list[RunData]] = relationship(back_populates="app")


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
    changenumber: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    scanned_to: Mapped[int] = mapped_column(Integer, nullable=False, default=0)


class RunData(Model):
    """Per-crawl run stats (and discrepancy evidence when counts diverge).

    One row per trusted successful finish. No extra columns on App — prior
    totals come from the latest RunData for that appid.
    """

    __tablename__ = "rundatas"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    appid: Mapped[int] = mapped_column(ForeignKey("apps.appid"), index=True)
    recorded_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        default=lambda: datetime.now(UTC),
    )
    until_timestamp: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    expected_this_run: Mapped[int] = mapped_column(Integer, nullable=False)
    counted_this_run: Mapped[int] = mapped_column(Integer, nullable=False)
    total_old: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    total_new: Mapped[int] = mapped_column(Integer, nullable=False)
    total_counted: Mapped[int] = mapped_column(Integer, nullable=False)
    finish_reason: Mapped[str] = mapped_column(String(32), nullable=False)
    app: Mapped[App] = relationship(back_populates="run_data")


class InfoDatabase:
    """Own the SQLite engine and sessions used by the info database."""

    def __init__(self, db_path: str | Path) -> None:
        path = Path(db_path)
        path.parent.mkdir(parents=True, exist_ok=True)
        self.engine = create_engine(f"sqlite:///{path.resolve()}", echo=False)
        Model.metadata.create_all(self.engine)
        self._session_factory = sessionmaker(
            bind=self.engine,
            expire_on_commit=False,
        )

    def session(self) -> Session:
        return self._session_factory()

    def close(self) -> None:
        self.engine.dispose()

    def __enter__(self) -> Self:
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.close()

    def get_meta(self, session: Session) -> Meta:
        row = session.get(Meta, 1)
        if row is None:
            row = Meta(id=1, changenumber=0, scanned_to=0)
            session.add(row)
            session.commit()

        return row

    def upsert_apps(
        self,
        session: Session,
        entries: Iterable[dict],
        *,
        now: datetime | None = None,
    ) -> int:
        now = now or datetime.now(UTC)
        count = 0

        for entry in entries:
            appid = int(entry["appid"])
            name = str(entry["name"])
            app_type = str(entry["type"])
            release_state = entry["release_state"]
            existing = session.get(App, appid)

            if existing is None:
                session.add(
                    App(
                        appid=appid,
                        name=name,
                        type=app_type,
                        release_state=release_state,
                        priority=1.0 if release_state == "released" else None,
                        updated_at=now,
                    )
                )

                count += 1
                continue

            became_released = existing.release_state != "released" and release_state == "released"
            if existing.name != name or existing.type != app_type or existing.release_state != release_state:
                existing.name = name
                existing.type = app_type
                existing.release_state = release_state
                existing.updated_at = now

                if became_released:
                    existing.priority = 1.0

                count += 1

        session.commit()

        return count

    def update_release_data(
        self,
        session: Session,
        appid: int,
        release_coming_soon: bool | None,
        release_date_raw: str | None = None,
        *,
        now: datetime | None = None,
    ) -> bool:
        app = session.get(App, appid)
        if app is None:
            return False

        changed = app.release_coming_soon != release_coming_soon or app.release_date_raw != release_date_raw
        if changed:
            app.release_date_raw = release_date_raw
            app.release_coming_soon = release_coming_soon
            app.updated_at = now or datetime.now(UTC)

            session.commit()

        return changed

    def get_apps_needing_release_update(
        self,
        session: Session,
        *,
        scope: str = "unreleased",
        start_appid: int | None = None,
    ) -> list[App]:
        if scope == "unreleased":
            query = select(App).where(App.release_state != "released")
        elif scope == "missing":
            query = select(App).where(App.release_date_raw.is_(None))
        elif scope == "all":
            query = select(App)
        else:
            raise ValueError(f"invalid release scope: {scope}")

        if start_appid is not None:
            query = query.where(App.appid >= start_appid)

        return list(session.scalars(query.order_by(App.appid)))

    def get_unreleased_apps(self, session: Session) -> list[App]:
        """Apps not marked released (for PICS release-schedule filtering)."""
        query = select(App).where((App.release_state.is_(None)) | (App.release_state != "released"))

        return list(session.scalars(query.order_by(App.appid)))

    def count_apps(self, session: Session, app_type: str | None = None) -> int:
        query = select(App)
        if app_type:
            query = query.where(App.type == app_type)

        return len(session.scalars(query).all())

    def vacuum(self) -> None:
        # SQLite VACUUM must run outside a transaction
        with self.engine.connect().execution_options(isolation_level="AUTOCOMMIT") as connection:
            connection.execute(text("VACUUM"))
