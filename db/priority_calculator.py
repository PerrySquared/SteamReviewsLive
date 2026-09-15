from collections.abc import Iterable
from pathlib import Path

from sqlalchemy import select

from db.info_models import App, InfoDatabase


class PriorityCalculator:
    def __init__(self, appid: int, base_path: str | Path) -> None:
        self.appid = appid
        self.info_db_path: str | Path = (
            Path(base_path) / "db" / "info" / "steam_apps_info.db"
        )
        self.oldest_entry_timestamp: int | None = None
        self.newest_entry_timestamp: int | None = None
        self.total_reviews = 0

    def process_page(self, page: Iterable[object] | None) -> None:
        # defensive: assert should never fire, since crawler takes care of
        # not allowing empty / None pages
        assert page is not None

        for review in page:
            if not isinstance(review, dict):
                continue

            self.total_reviews += 1
            timestamp_created = review.get("timestamp_created")
            if not isinstance(timestamp_created, int) or isinstance(
                timestamp_created, bool
            ):
                continue

            if (
                self.oldest_entry_timestamp is None
                or timestamp_created < self.oldest_entry_timestamp
            ):
                self.oldest_entry_timestamp = timestamp_created
            if (
                self.newest_entry_timestamp is None
                or timestamp_created > self.newest_entry_timestamp
            ):
                self.newest_entry_timestamp = timestamp_created

    def calculate_priority(self) -> float:
        if (
            self.oldest_entry_timestamp is not None
            and self.newest_entry_timestamp is not None
            and self.total_reviews != 0
            and self.newest_entry_timestamp != self.oldest_entry_timestamp
        ):
            return self.total_reviews / (
                self.newest_entry_timestamp - self.oldest_entry_timestamp
            )

        return 0.0

    def write_priority(self, priority_value: float | None) -> None:
        with InfoDatabase(self.info_db_path) as database, database.session() as session:
            app = session.scalar(select(App).where(App.appid == self.appid))

            if app is None:
                raise LookupError(f"app {self.appid} not found")

            app.priority = priority_value if priority_value is not None else None

            session.commit()
