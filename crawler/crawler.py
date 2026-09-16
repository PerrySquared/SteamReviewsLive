"""Async crawler for Steam app reviews."""

from __future__ import annotations

import asyncio
import logging
import random
import time
from collections import deque
from collections.abc import AsyncGenerator
from typing import ClassVar, Self

import aiohttp

from crawler.crawler_logger import CrawlerLogger


class ReviewsCrawler:
    """Fetch Steam reviews using a shared aiohttp session."""

    REVIEWS_API_ENDPOINT = "https://store.steampowered.com/appreviews"
    MAX_ATTEMPTS: ClassVar[int] = 15
    DELAY_BETWEEN_PAGES: ClassVar[float] = 0.5
    TIMEOUT: ClassVar[aiohttp.ClientTimeout] = aiohttp.ClientTimeout(total=30)
    USER_AGENT: ClassVar[str] = "SteamReviewsDB/0.1"
    QUERY_PARAMETERS_BASE: ClassVar[dict[str, object]] = {
        "json": 1,
        "filter": "recent",  # recent | updated | all
        "language": "all",  # or "all" / language code
        # "day_range": "365",  # only meaningful with filter=all
        "cursor": "*",  # * - begin from the start
        "review_type": "all",  # all | positive | negative
        "purchase_type": "all",  # all | steam | non_steam_purchase
        "num_per_page": 100,  # 1-100
        "filter_offtopic_activity": 0,  # 0 = include review bombs
    }

    def __init__(
        self,
        *,
        headers: dict[str, str] | None = None,
        timeout: aiohttp.ClientTimeout | None = None,
        logger: CrawlerLogger | None = None,
        log_max_lines: int | None = None,
    ) -> None:
        self._merged_headers = {"User-Agent": self.USER_AGENT, **(headers or {})}
        self._timeout = timeout or self.TIMEOUT
        self._log = logger or CrawlerLogger(max_lines=log_max_lines)
        self.session: aiohttp.ClientSession | None = None

    async def close(self) -> None:
        if self.session is not None and not self.session.closed:
            await self.session.close()
            self._log.session_closed()

    async def __aenter__(self) -> Self:
        self.session = aiohttp.ClientSession(
            headers=self._merged_headers,
            timeout=self._timeout,
        )
        self._log.session_opened(self.USER_AGENT)
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        await self.close()

    async def fetch_app_reviews(
        self, app_id: int, until_timestamp: int | None = None
    ) -> AsyncGenerator[list[dict], None]:
        if self.session is None or self.session.closed:
            raise RuntimeError("session not open; use 'async with ReviewsCrawler()'")

        full_endpoint = f"{self.REVIEWS_API_ENDPOINT}/{app_id}"
        parameters = {**self.QUERY_PARAMETERS_BASE}
        seen_cursors: deque[str] = deque(maxlen=50)
        pages = 0
        total_reviews = 0

        # pass app_id to write into .log of the same name
        self._log.setup_app_file(app_id)

        self._log.crawl_started(
            app_id,
            parameters.get("filter"),
            parameters.get("language"),
            parameters.get("purchase_type"),
        )

        while True:
            current_cursor = parameters["cursor"]
            self._log.page_fetch(app_id, current_cursor)

            fetch_started = time.monotonic()
            reviews_page, new_cursor = await self._fetch_single_page(
                app_id=app_id,
                full_endpoint=full_endpoint,
                parameters=parameters,
            )
            fetch_lasted = time.monotonic() - fetch_started

            # terminal conditions: never persist a page we can't continue from
            if self.check_terminal_conditions(
                app_id=app_id,
                pages=pages,
                total_reviews=total_reviews,
                reviews_page=reviews_page,
                current_cursor=current_cursor,
                new_cursor=new_cursor,
                seen_cursors=seen_cursors,
            ):
                break

            reviews_page, reached_until_date = self.handle_timestamp_cutoff(
                reviews_page, until_timestamp
            )

            # Start the throttle interval before yielding so page processing
            # does not add another full delay before the next request.
            next_delay = self.DELAY_BETWEEN_PAGES + random.uniform(0, 0.1)

            yielded_at = time.monotonic()
            yield reviews_page
            processing_lasted = time.monotonic() - yielded_at

            pages += 1
            total_reviews += len(reviews_page)

            # to fetch next page the cursor from a response is needed in the next call
            parameters["cursor"] = new_cursor
            # for pylance ony, terminal conditions prevent this ever firing
            assert new_cursor is not None
            seen_cursors.append(new_cursor)

            remaining_delay = max(0.0, next_delay - processing_lasted)

            self._log.page_saved(
                app_id,
                pages,
                len(reviews_page),
                total_reviews,
                current_cursor,
                new_cursor,
                fetch_lasted,
                next_delay,
                processing_lasted,
                remaining_delay,
            )

            if reached_until_date:
                self._log.crawl_finished(app_id, "until_timestamp", pages, total_reviews)
                break

            await asyncio.sleep(remaining_delay)

        self._log.trim_log_file()

    def check_terminal_conditions(
        self,
        *,
        app_id: int,
        pages: int,
        total_reviews: int,
        reviews_page: list[dict] | None,
        current_cursor: object | str | None,
        new_cursor: str | None,
        seen_cursors: deque[str],
    ) -> bool:
        if not reviews_page:
            if (
                new_cursor
                and new_cursor != current_cursor
                and new_cursor not in seen_cursors
            ):
                return False
            self._log.crawl_finished(app_id, "empty_page", pages, total_reviews)
            return True
        if not new_cursor:
            self._log.crawl_finished(app_id, "missing_cursor", pages, total_reviews)
            return True
        if new_cursor == current_cursor:
            self._log.crawl_aborted(app_id, "cursor_stuck", pages, total_reviews)
            return True
        if new_cursor in seen_cursors:
            self._log.crawl_aborted(app_id, "cursor_loop", pages, total_reviews)
            return True
        return False

    def handle_timestamp_cutoff(
        self, reviews_page: list[dict], until_timestamp: int | None
    ) -> tuple[list[dict], bool]:
        # unix timestamp, if an older/identical one was reached - filter
        # the response list and break the while loop to avoid duplication.
        # a few reviews could be lost on db seams (e.g. created on the same
        # timestamp, but only one was incleded into an older api response
        # as the fetch loop came to an end, resulting in others with the
        # same timestamp being discarded now), deemed acceptable to avoid making
        # fickle collision logic.
        # None - fetch until app reviews are exhausted/error occurs

        if until_timestamp is None:
            return reviews_page, False

        filtered_reviews = []
        reached_until_date = False

        for review in reviews_page:
            timestamp_created = review.get("timestamp_created")
            if timestamp_created is not None and timestamp_created <= until_timestamp:
                reached_until_date = True
                continue

            filtered_reviews.append(review)

        return filtered_reviews, reached_until_date

    async def _fetch_single_page(
        self,
        *,
        app_id: int,
        full_endpoint: str,
        parameters: dict,
    ) -> tuple[list[dict], str | None]:
        assert self.session is not None

        attempt = 0
        base_delay = 10.0
        max_delay = 300
        cursor = parameters.get("cursor")

        while True:
            attempt += 1

            try:
                async with self.session.get(full_endpoint, params=parameters) as response:
                    wait_time = self._get_wait_time(
                        response, attempt, base_delay, max_delay
                    )
                    if wait_time == 0:
                        data = await response.json()
                        if data.get("success") == 1:
                            if attempt > 1:
                                self._log.recovered(app_id, cursor, attempt)
                            return data.get("reviews", []) or [], data.get("cursor")

                        # retry delay for malformed successful responses
                        wait_time = base_delay
                        self._log.api_logical_failure(
                            app_id, cursor, attempt, data.get("success"), wait_time
                        )
                    else:
                        self._log.http_retry(
                            app_id, cursor, attempt, response.status, wait_time
                        )

                    await response.release()

            except (TimeoutError, aiohttp.ClientError, ValueError) as exc:
                wait_time = self._get_wait_time(exc, attempt, base_delay, max_delay)
                self._log.request_error(app_id, cursor, attempt, exc, wait_time)

            if attempt >= self.MAX_ATTEMPTS:
                self._log.page_giving_up(app_id, cursor, self.MAX_ATTEMPTS)
                raise RuntimeError(
                    f"gave up after {self.MAX_ATTEMPTS} attempts "
                    f"(app_id={app_id}, cursor={cursor})"
                )

            await asyncio.sleep(wait_time)

    def _get_wait_time(
        self,
        result: aiohttp.ClientResponse | Exception,
        attempt: int,
        base_delay: float,
        max_delay: float,
    ) -> float:
        """Decide whether to retry or how long to wait.

        Returns:
            0 - do not retry
            float - time to sleep before retrying
        """
        delay_mult = 1.8

        if isinstance(result, aiohttp.ClientResponse):
            if result.status == 200:
                return 0  # success

            if result.status == 429:
                retry_after = result.headers.get("Retry-After")
                if retry_after and str(retry_after).isdigit():
                    wait = int(retry_after)
                else:
                    wait = base_delay

                # even if retry-after time is lower than 5, add 5s just in case
                return wait + 5 + random.uniform(0, 0.1)

            if 500 <= result.status < 600:
                return min(
                    base_delay * (delay_mult ** min(attempt, self.MAX_ATTEMPTS)),
                    max_delay,
                ) + random.uniform(0, 2)

            return base_delay

        if isinstance(
            result, (TimeoutError, aiohttp.ClientConnectionError, aiohttp.ClientError)
        ):
            return min(
                base_delay * (delay_mult ** min(attempt, self.MAX_ATTEMPTS)), max_delay
            ) + random.uniform(0, 2)

        return base_delay


async def _main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )
    async with ReviewsCrawler() as crawler:
        crawler.fetch_app_reviews(1395520)


if __name__ == "__main__":
    asyncio.run(_main())
