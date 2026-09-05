from datetime import UTC, datetime
from pathlib import Path
from typing import Literal

from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

_DEFAULT_DB_PATH = Path(__file__).resolve().parent.parent / "db" / "apps"


class Writer:
    def __init__(
        self,
        appid_to_write: str,
        db_path: str | Path | None = None,
        workspace: Literal["local", "remote"] = "local",
    ) -> None:
        self.workspace = workspace
        self.reviews_db_path = Path(_DEFAULT_DB_PATH) if db_path is None else db_path
        self.engine = self.get_engine(appid_to_write)
        self.session = self.get_session(self.engine)

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        self.session.close()
        self.engine.dispose()

    def get_engine(self, appid_to_write):
        fragment_time = datetime.now(UTC)
        path = Path(
            self.reviews_db_path,
            appid_to_write,
            f"{fragment_time:%Y%m%dT%H%M%SZ}.db",
        )

        path.parent.mkdir(parents=True, exist_ok=True)
        url = f"sqlite:///{path.resolve()}"

        return create_engine(url)

    def get_session(self, engine):
        return sessionmaker(bind=engine, expire_on_commit=False)()

    def write_to_reviews_db(self, reviews_page: dict):
        if self.workspace == "local":
            self.write_to_reviews_db_local(reviews_page)
        if self.workspace == "remote":
            self.write_to_reviews_db_remote(reviews_page)

    def write_to_reviews_db_local(self, reviews_page: dict):

        pass

    def write_to_reviews_db_remote(self, reviews_page: dict):

        pass
