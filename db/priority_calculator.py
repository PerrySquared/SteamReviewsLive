from collections.abc import Iterable


class PriorityCalculator:
    def __init__(self) -> None:
        self.oldest_entry_timestamp: int | None = None
        self.newest_entry_timestamp: int | None = None
        self.total_reviews = 0

    def process_page(self, page: Iterable[object] | None) -> None:
        if page is None:
            return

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

    def calculate_priority(self) -> float | None:
        if (
            self.oldest_entry_timestamp
            and self.newest_entry_timestamp is not None
            and self.total_reviews != 0
        ):
            return (
                self.oldest_entry_timestamp - self.newest_entry_timestamp
            ) / self.total_reviews
        else:
            return None

    def write_priority(self, priority_value: float | None):
        pass
