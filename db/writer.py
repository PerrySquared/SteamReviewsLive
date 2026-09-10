from datetime import UTC, datetime
from pathlib import Path
from typing import ClassVar, Literal

from sqlalchemy import create_engine
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import sessionmaker

from db.reviews_models import Author, Game, Hardware, Model, Reaction, Review


class Writer:
    _DEFAULT_DB_PATH: ClassVar[Path] = Path(__file__).resolve().parent / "apps"

    def __init__(
        self,
        appid_to_write: str,
        db_path: str | Path | None = None,
        workspace: Literal["local", "remote"] = "local",
    ) -> None:
        self.appid_to_write = str(appid_to_write)
        self.workspace = workspace
        self.reviews_db_path = Path(self._DEFAULT_DB_PATH) if db_path is None else db_path
        self.engine = self._get_engine(appid_to_write)
        self.session = self._get_session(self.engine)

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        self.session.close()
        self.engine.dispose()

    def _get_engine(self, appid_to_write):
        fragment_time = datetime.now(UTC)
        path = Path(
            self.reviews_db_path,
            appid_to_write,
            f"{fragment_time:%Y%m%dT%H%M%SZ}.db",
        )

        path.parent.mkdir(parents=True, exist_ok=True)
        url = f"sqlite:///{path.resolve()}"

        engine = create_engine(url)
        Model.metadata.create_all(engine)
        return engine

    def _get_session(self, engine):
        return sessionmaker(bind=engine, expire_on_commit=False)()

    def write_to_reviews_db(self, reviews_page: dict):
        if self.workspace == "local":
            self._write_to_reviews_db_local(reviews_page)
        if self.workspace == "remote":
            self._write_to_reviews_db_remote(reviews_page)

    def _write_to_reviews_db_local(self, reviews_page: dict):
        reviews = (
            reviews_page.get("reviews", [])
            if isinstance(reviews_page, dict)
            else reviews_page
        )

        with self.session.begin():
            for review_data in reviews:
                try:
                    self._write_review(review_data)
                except (KeyError, TypeError, ValueError, SQLAlchemyError):
                    continue

    def _write_review(self, review_data: dict) -> None:
        # Isolate malformed reviews so one failure does not roll back the page
        with self.session.begin_nested():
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
                        reaction_type=int(reaction_values["reaction_type"]),
                        count=int(reaction_values["count"]),
                    )
                    for reaction_values in reaction_data
                ],
            )
            self.session.merge(review)

    def _write_to_reviews_db_remote(self, reviews_page: dict):

        pass
