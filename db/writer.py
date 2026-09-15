from datetime import UTC, datetime
from pathlib import Path
from typing import Self

from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)

from db.reviews_models import Author, Game, Hardware, Model, Reaction, Review


class Writer:
    """Write review pages into a dated SQLite fragment under db/apps/<appid>/."""

    def __init__(
        self,
        appid_to_write: int,
        base_path: str | Path,
    ) -> None:
        self.appid_to_write = str(appid_to_write)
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
            # when a db fragment is fully complete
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

        reviews = (
            reviews_page.get("reviews", [])
            if isinstance(reviews_page, dict)
            else reviews_page
        )

        authors: dict[str, dict] = {}
        games: dict[int, dict] = {}
        reviews_to_write: dict[str, dict] = {}
        hardware: dict[str, dict] = {}
        reactions: dict[tuple[str, int], dict] = {}

        for review_data in reviews:
            try:
                parsed = self._prepare_review(review_data)
            except (KeyError, TypeError, ValueError, AttributeError):
                continue

            author, game, review, hardware_row, reaction_rows = parsed

            authors[author["steamid"]] = author
            games[game["appid"]] = game
            reviews_to_write[review["recommendationid"]] = review

            if hardware_row is not None:
                hardware[hardware_row["recommendationid"]] = hardware_row

            for reaction in reaction_rows:
                key = (reaction["recommendationid"], reaction["reaction_type"])
                reactions[key] = reaction

        if not reviews_to_write:
            return

        async with self.session.begin():
            await self._upsert(Author, list(authors.values()), "steamid")
            await self._upsert(Game, list(games.values()), "appid")
            await self._upsert(
                Review, list(reviews_to_write.values()), "recommendationid"
            )
            await self._upsert(Hardware, list(hardware.values()), "recommendationid")
            await self._upsert(
                Reaction,
                list(reactions.values()),
                ["recommendationid", "reaction_type"],
            )

    async def _upsert(
        self,
        model: type[Model],
        rows: list[dict],
        primary_keys: str | list[str],
    ) -> None:
        assert self.session is not None

        if not rows:
            return

        key_columns = [primary_keys] if isinstance(primary_keys, str) else primary_keys
        key_set = set(key_columns)
        statement = sqlite_insert(model).values(rows)
        update_values = {
            column.name: getattr(statement.excluded, column.name)
            for column in model.__table__.columns
            if column.name in rows[0] and column.name not in key_set
        }

        if not update_values:
            await self.session.execute(statement.on_conflict_do_nothing())
            return

        await self.session.execute(
            statement.on_conflict_do_update(
                index_elements=key_columns,
                set_=update_values,
            )
        )

    def _prepare_review(
        self, review_data: dict
    ) -> tuple[dict, dict, dict, dict | None, list[dict]]:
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
        steamid = str(steamid_value)

        author = {
            "steamid": steamid,
            "personaname": author_data.get("personaname"),
            "profile_url": author_data.get("profile_url"),
            "avatar": author_data.get("avatar"),
            "num_games_owned": author_data.get("num_games_owned"),
            "num_reviews": author_data.get("num_reviews"),
        }

        game = {"appid": appid}

        review = {
            "recommendationid": recommendationid,
            "steamid": steamid,
            "appid": appid,
            "playtime_forever": author_data.get("playtime_forever"),
            "playtime_last_two_weeks": author_data.get("playtime_last_two_weeks"),
            "playtime_at_review": author_data.get("playtime_at_review"),
            "last_played": author_data.get("last_played"),
            "deck_playtime_at_review": author_data.get("deck_playtime_at_review"),
            "language": review_data.get("language"),
            "review": review_data.get("review"),
            "timestamp_created": review_data.get("timestamp_created"),
            "timestamp_updated": review_data.get("timestamp_updated"),
            "voted_up": voted_up,
            "votes_up": review_data.get("votes_up"),
            "votes_funny": review_data.get("votes_funny"),
            "weighted_vote_score": review_data.get("weighted_vote_score"),
            "comment_count": review_data.get("comment_count"),
            "steam_purchase": review_data.get("steam_purchase"),
            "received_for_free": review_data.get("received_for_free"),
            "refunded": review_data.get("refunded"),
            "written_during_early_access": review_data.get("written_during_early_access"),
            "primarily_steam_deck": review_data.get("primarily_steam_deck"),
            "developer_response": review_data.get("developer_response"),
            "timestamp_dev_responded": review_data.get("timestamp_dev_responded"),
            "app_release_date": review_data.get("app_release_date"),
        }

        hardware_data = review_data.get("hardware")
        hardware = None
        if hardware_data is not None:
            hardware = {
                "recommendationid": recommendationid,
                **{
                    column: hardware_data.get(column)
                    for column in (
                        "manufacturer",
                        "model",
                        "dx_video_card",
                        "dx_vendorid",
                        "dx_deviceid",
                        "num_gpu",
                        "system_ram",
                        "os",
                        "cpu_vendor",
                        "cpu_name",
                        "gaming_device_type",
                        "dx_driver_version",
                        "adapter_description",
                        "driver_version",
                        "driver_date",
                        "vram_size",
                        "screen_width",
                        "screen_height",
                    )
                },
            }

        reaction_data = review_data.get("reactions", []) or []
        if isinstance(reaction_data, dict):
            reaction_data = [
                {"reaction_type": reaction_type, "count": count}
                for reaction_type, count in reaction_data.items()
            ]
        reactions = [
            {
                "recommendationid": recommendationid,
                "reaction_type": int(reaction["reaction_type"]),
                "count": int(reaction["count"]),
            }
            for reaction in reaction_data
        ]

        return author, game, review, hardware, reactions
