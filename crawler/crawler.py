"""Async crawler for Steam app reviews.

Wraps an :class:`aiohttp.ClientSession` that is created when the
:class:`ReviewsCrawler` instance is constructed and reused across all
its requests.
"""

from __future__ import annotations

import asyncio
import random
from collections import deque
from typing import ClassVar, Self

import aiohttp

REVIEWS_API_ENDPOINT = "https://store.steampowered.com/appreviews"


class ReviewsCrawler:
    """Fetch Steam reviews for one or more app IDs using a shared session.

    The underlying :class:`aiohttp.ClientSession` is created in
    ``__init__`` and reused for every request made by the instance's
    methods. Call :meth:`close` when done, or use the crawler as an
    async context manager.
    """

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
    ) -> None:
        self._merged_headers = {"User-Agent": self.USER_AGENT, **(headers or {})}
        self._timeout = timeout or self.TIMEOUT

    # ----- lifecycle ----------------------------------------------------

    async def close(self) -> None:
        """Close the underlying aiohttp session."""
        await self.session.close()

    async def __aenter__(self) -> Self:
        self.session: aiohttp.ClientSession = aiohttp.ClientSession(
            headers=self._merged_headers,
            timeout=self._timeout,
        )
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        await self.close()

    # ----- public API ---------------------------------------------------

    async def fetch_all_app_reviews(self, app_id: str) -> None:
        """Fetch every review page for ``app_id`` and persist them."""
        full_endpoint = f"{REVIEWS_API_ENDPOINT}/{app_id}"
        parameters = {**self.QUERY_PARAMETERS_BASE}
        delay_between_pages = 0.7
        # keep last 50 cursors in memory to guard against loops
        seen_cursors: deque[str] = deque(maxlen=50)

        while True:
            reviews_page, new_cursor = await self._fetch_single_page(
                full_endpoint=full_endpoint, parameters=parameters
            )
            # official end signal
            if not reviews_page:
                break

            await self._write_to_db(reviews_page)

            # additional safety check
            if (
                not new_cursor
                or new_cursor == parameters["cursor"]
                or new_cursor in seen_cursors
            ):
                break

            parameters["cursor"] = new_cursor
            seen_cursors.append(new_cursor)

            await asyncio.sleep(delay_between_pages + random.uniform(0, 0.2))

    # ----- internals ----------------------------------------------------

    async def _write_to_db(self, reviews_page: list[dict]) -> None:
        # TODO: wire up persistence once the reviews schema is in place.
        return None

    async def _fetch_single_page(
        self, full_endpoint: str, parameters: dict
    ) -> tuple[list[dict], str | None]:
        attempt = 0
        base_delay = 1.0
        max_delay = 300

        while True:
            attempt += 1
            wait_time: float | None = None

            try:
                async with self.session.get(full_endpoint, params=parameters) as response:
                    wait_time = self._get_wait_time(
                        response, attempt, base_delay, max_delay
                    )
                    if wait_time is None:
                        data = await response.json()
                        if data.get("success") == 1:
                            return data.get("reviews", []) or [], data.get("cursor")
                        wait_time = base_delay

                    await response.release()

            except (TimeoutError, aiohttp.ClientError, ValueError) as exc:
                wait_time = self._get_wait_time(exc, attempt, base_delay, max_delay)

            if wait_time is not None:
                await asyncio.sleep(wait_time)

            base_delay = min(base_delay * 1.3, max_delay)

    @staticmethod
    def _get_wait_time(
        result: aiohttp.ClientResponse | Exception,
        attempt: int,
        base_delay: float,
        max_delay: float,
    ) -> float | None:
        """Decide whether to retry or how long to wait.

        Returns:
            None  - do not retry
            float - time to sleep before retrying
        """
        # ----- successful response -----
        if isinstance(result, aiohttp.ClientResponse):
            if result.status == 200:
                return None  # success

            if result.status == 429:
                retry_after = result.headers.get("Retry-After")
                if retry_after and retry_after.isdigit():
                    wait = int(retry_after)
                else:
                    wait = base_delay
                wait = min(max(wait, 5), max_delay)
                return wait

            if 500 <= result.status < 600:
                wait = min(base_delay * (1.6 ** min(attempt, 8)), max_delay)
                wait += random.uniform(0, 2)
                return wait

            # other 4xx – still retry (change to `return None` to abort)
            return base_delay

        # ----- exceptions -----
        if isinstance(result, TimeoutError):
            wait = min(base_delay * (1.6 ** min(attempt, 8)), max_delay)
            wait += random.uniform(0, 2)
            return wait

        if isinstance(result, (aiohttp.ClientConnectionError, aiohttp.ClientError)):
            wait = min(base_delay * (1.6 ** min(attempt, 8)), max_delay)
            wait += random.uniform(0, 2)
            return wait

        # unknown case – treat as retryable
        return base_delay


async def _main() -> None:
    async with ReviewsCrawler() as crawler:
        await crawler.fetch_all_app_reviews("261030")


if __name__ == "__main__":
    asyncio.run(_main())
