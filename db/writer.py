from datetime import UTC, datetime
from pathlib import Path
from typing import Literal, Self

from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)

from db.reviews_models import Author, Game, Hardware, Model, Reaction, Review


class Writer:
    def __init__(
        self,
        appid_to_write: int,
        base_path: str | Path,
        workspace: Literal["local", "remote"] = "local",
    ) -> None:
        self.appid_to_write = str(appid_to_write)
        self.workspace = workspace
        self.reviews_db_path = Path(base_path) / "db" / "apps"
        self._db_path: Path | None = None
        self._temporary_db_path: Path | None = None
        self.engine = self._get_engine(self.appid_to_write)
        self.session_factory = async_sessionmaker(
            bind=self.engine,
            expire_on_commit=False,
        )
        self.session: AsyncSession | None = None

    async def __aenter__(self) -> Self:
        async with self.engine.begin() as connection:
            await connection.run_sync(Model.metadata.create_all)
        self.session = self.session_factory()

        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        if self.session is not None:
            await self.session.close()
        await self.engine.dispose()

        if self._temporary_db_path is None:
            return
        if exc_type is not None:
            self._temporary_db_path.unlink(missing_ok=True)
        else:
            assert self._db_path is not None
            # replaces the suffix of the tmp file made by the engine to .db
            # when a db fragment if fully complete
            self._temporary_db_path.replace(self._db_path)

    @property  # QOL property for db path access
    def db_path(self) -> Path:
        """Filesystem path of the SQLite fragment this Writer owns."""
        if self._db_path is None:
            raise RuntimeError("database path not available yet")
        return self._db_path

    def _get_engine(self, appid_to_write: str) -> AsyncEngine:
        fragment_time = datetime.now(UTC)
        final_path = Path(
            self.reviews_db_path,
            appid_to_write,
            f"{fragment_time:%Y%m%dT%H%M%SZ}.db",
        )
        temporary_path = final_path.with_suffix(".db.tmp")

        final_path.parent.mkdir(parents=True, exist_ok=True)
        self._db_path = final_path.resolve()
        self._temporary_db_path = temporary_path.resolve()

        url = f"sqlite+aiosqlite:///{self._temporary_db_path}"

        return create_async_engine(url)

    async def write_to_reviews_db(self, reviews_page: dict | list[dict]) -> None:
        if self.session is None:
            raise RuntimeError("writer not open; use 'async with Writer(...)'")

        if self.workspace == "local":
            await self._write_to_reviews_db_local(reviews_page)
        elif self.workspace == "remote":
            await self._write_to_reviews_db_remote(reviews_page)

    async def _write_to_reviews_db_local(self, reviews_page: dict | list[dict]) -> None:
        assert self.session is not None

        reviews = (
            reviews_page.get("reviews", [])
            if isinstance(reviews_page, dict)
            else reviews_page
        )

        async with self.session.begin():
            for review_data in reviews:
                try:
                    await self._write_review(review_data)
                except (KeyError, TypeError, ValueError, SQLAlchemyError, AttributeError):
                    continue

    async def _write_review(self, review_data: dict) -> None:
        assert self.session is not None

        # Isolate malformed reviews so one failure does not roll back the page
        async with self.session.begin_nested():
            author_data = review_data["author"]

            appid = int(review_data.get("appid", self.appid_to_write))
            voted_up = review_data["voted_up"]

            recommendationid_value = review_data["recommendationid"]
            steamid_value = author_data["steamid"]

            if (
                not recommendationid_value
                or not steamid_value
                or not appid
                or voted_up is None
            ):
                raise ValueError(
                    "recommendationid, author.steamid, voted_up, and appid are required"
                )

            recommendationid = str(recommendationid_value)

            hardware_data = review_data.get("hardware")
            if hardware_data is None:
                hardware_data = author_data.get("hardware")

            reaction_data = review_data.get("reactions", []) or []
            if isinstance(reaction_data, dict):
                reaction_data = [
                    {"reaction_type": reaction_type, "count": count}
                    for reaction_type, count in reaction_data.items()
                ]

            review = Review(
                recommendationid=recommendationid,
                author=Author(
                    steamid=str(steamid_value),
                    personaname=author_data.get("personaname"),
                    profile_url=author_data.get("profile_url"),
                    avatar=author_data.get("avatar"),
                    num_games_owned=author_data.get("num_games_owned"),
                    num_reviews=author_data.get("num_reviews"),
                ),
                game=Game(appid=appid),
                playtime_forever=author_data.get("playtime_forever"),
                playtime_last_two_weeks=author_data.get("playtime_last_two_weeks"),
                playtime_at_review=author_data.get("playtime_at_review"),
                last_played=author_data.get("last_played"),
                deck_playtime_at_review=author_data.get("deck_playtime_at_review"),
                language=review_data.get("language"),
                review=review_data.get("review"),
                timestamp_created=review_data.get("timestamp_created"),
                timestamp_updated=review_data.get("timestamp_updated"),
                voted_up=voted_up,
                votes_up=review_data.get("votes_up"),
                votes_funny=review_data.get("votes_funny"),
                weighted_vote_score=review_data.get("weighted_vote_score"),
                comment_count=review_data.get("comment_count"),
                steam_purchase=review_data.get("steam_purchase"),
                received_for_free=review_data.get("received_for_free"),
                refunded=review_data.get("refunded"),
                written_during_early_access=review_data.get(
                    "written_during_early_access"
                ),
                primarily_steam_deck=review_data.get("primarily_steam_deck"),
                developer_response=review_data.get("developer_response"),
                timestamp_dev_responded=review_data.get("timestamp_dev_responded"),
                app_release_date=review_data.get("app_release_date"),
                # No Hardware row means the API provided no hardware data
                hardware=(
                    Hardware(
                        recommendationid=recommendationid,
                        manufacturer=hardware_data.get("manufacturer"),
                        model=hardware_data.get("model"),
                        dx_video_card=hardware_data.get("dx_video_card"),
                        dx_vendorid=hardware_data.get("dx_vendorid"),
                        dx_deviceid=hardware_data.get("dx_deviceid"),
                        num_gpu=hardware_data.get("num_gpu"),
                        system_ram=hardware_data.get("system_ram"),
                        os=hardware_data.get("os"),
                        cpu_vendor=hardware_data.get("cpu_vendor"),
                        cpu_name=hardware_data.get("cpu_name"),
                        gaming_device_type=hardware_data.get("gaming_device_type"),
                        dx_driver_version=hardware_data.get("dx_driver_version"),
                        adapter_description=hardware_data.get("adapter_description"),
                        driver_version=hardware_data.get("driver_version"),
                        driver_date=hardware_data.get("driver_date"),
                        vram_size=hardware_data.get("vram_size"),
                        screen_width=hardware_data.get("screen_width"),
                        screen_height=hardware_data.get("screen_height"),
                    )
                    if hardware_data is not None
                    else None
                ),
                reactions=[
                    Reaction(
                        recommendationid=recommendationid,
                        reaction_type=int(reaction_values["reaction_type"]),
                        count=int(reaction_values["count"]),
                    )
                    for reaction_values in reaction_data
                ],
            )
            await self.session.merge(review)

    async def _write_to_reviews_db_remote(self, reviews_page: dict | list[dict]) -> None:

        pass
