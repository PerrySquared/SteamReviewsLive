"""Async crawler for Steam app reviews (IUserReviewsService.GetAppReviews)."""

from __future__ import annotations

import asyncio
import json
import logging
import random
import time
from collections import deque
from collections.abc import AsyncGenerator
from typing import ClassVar, Self

import aiohttp

logger = logging.getLogger(__name__)

# enums from partner.steamgames.com/doc/webapi/IUserReviewsService
_FILTER_RECENT = 1
_PURCHASE_ALL = 1
_REVIEW_TYPE_ALL = 0


class ReviewsCrawler:
    """Fetch Steam reviews using a shared aiohttp session."""

    # store.steampowered.com/appreviews was disabled 2026-10-22
    REVIEWS_API_ENDPOINT = "https://api.steampowered.com/IUserReviewsService/GetAppReviews/v1/"
    MAX_ATTEMPTS: ClassVar[int] = 15
    DELAY_BETWEEN_PAGES: ClassVar[float] = 0.7
    BASE_DELAY: ClassVar[float] = 15.0
    MAX_DELAY: ClassVar[float] = 300.0
    TIMEOUT: ClassVar[aiohttp.ClientTimeout] = aiohttp.ClientTimeout(total=30)
    USER_AGENT: ClassVar[str] = "SteamReviewsLive/0.3"
    NUM_PER_PAGE: ClassVar[int] = 100

    def __init__(
        self,
        *,
        headers: dict[str, str] | None = None,
        timeout: aiohttp.ClientTimeout | None = None,
        webapi_key: str | None = None,
    ) -> None:
        self._merged_headers = {
            "User-Agent": self.USER_AGENT,
            "Accept": "application/json",
            **(headers or {}),
        }
        self._timeout = timeout or self.TIMEOUT
        self._webapi_key = webapi_key
        self.session: aiohttp.ClientSession | None = None
        # filled during fetch_app_reviews; read by the pipeline after the generator ends
        self.reviews_counted: int = 0
        self.steam_reviews_total: int | None = None
        self.finish_reason: str | None = None

    async def close(self) -> None:
        if self.session is not None and not self.session.closed:
            await self.session.close()
            logger.debug("session closed")

    async def __aenter__(self) -> Self:
        self.session = aiohttp.ClientSession(
            headers=self._merged_headers,
            timeout=self._timeout,
        )
        logger.debug("session opened UA=%s", self.USER_AGENT)
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        await self.close()

    def _input_json(self, app_id: int, cursor: str) -> dict[str, object]:
        body: dict[str, object] = {
            "appid": int(app_id),
            "filter": _FILTER_RECENT,
            "languages": ["all"],
            "review_type": _REVIEW_TYPE_ALL,
            "purchase_type": _PURCHASE_ALL,
            "num_per_page": self.NUM_PER_PAGE,
            "cursor": cursor,
            # include review-bomb / offtopic
            "filter_offtopic_activity": False,
        }
        return body

    async def fetch_app_reviews(
        self, app_id: int, until_timestamp: int | None = None
    ) -> AsyncGenerator[list[dict], None]:
        if self.session is None or self.session.closed:
            raise RuntimeError("session not open; use 'async with ReviewsCrawler()'")

        cursor: str = "*"
        seen_cursors: deque[str] = deque(maxlen=50)
        pages = 0
        self.reviews_counted = 0
        self.steam_reviews_total = None
        self.finish_reason = None

        logger.info(
            "crawl start app_id=%s filter=recent language=all purchase_type=all endpoint=GetAppReviews",
            app_id,
        )

        try:
            while True:
                current_cursor = cursor
                logger.debug("fetch page app_id=%s cursor=%s", app_id, current_cursor)

                # reviews_total only appears on the first page; capture once
                need_summary = self.steam_reviews_total is None

                fetch_started = time.monotonic()
                fetched = await self._fetch_single_page(
                    app_id=app_id,
                    cursor=current_cursor,
                    include_summary=need_summary,
                )
                fetch_lasted = time.monotonic() - fetch_started

                # None = request exhausted; otherwise (reviews, cursor, summary),
                # terminal check runs before unpack so failure shares the same path
                if self.check_terminal_conditions(
                    app_id=app_id,
                    pages=pages,
                    total_reviews=self.reviews_counted,
                    fetched=fetched,
                    current_cursor=current_cursor,
                    seen_cursors=seen_cursors,
                ):
                    break

                # defensive. should never fire due to terminal condition coverage
                assert fetched is not None
                reviews_page, new_cursor, query_summary = fetched

                if need_summary and query_summary is not None:
                    total_reviews_fetched = query_summary.get("total_reviews")
                    # defensive check to ensure an int
                    if isinstance(total_reviews_fetched, int) and not isinstance(total_reviews_fetched, bool):
                        self.steam_reviews_total = total_reviews_fetched

                reviews_page, reached_until_date = self.handle_timestamp_cutoff(reviews_page, until_timestamp)

                if reviews_page:
                    yield reviews_page
                    self.reviews_counted += len(reviews_page)

                pages += 1
                process_lasted = 0.0
                assert new_cursor is not None
                cursor = new_cursor
                seen_cursors.append(new_cursor)

                delay = self.DELAY_BETWEEN_PAGES
                sleep_for = max(0.0, delay - (fetch_lasted + process_lasted))
                logger.info(
                    "page saved app_id=%s page=%d count=%d total=%d "
                    "cursor=%s -> %s fetch=%.2fs process=%.2fs delay=%.2fs sleep=%.2fs",
                    app_id,
                    pages,
                    len(reviews_page),
                    self.reviews_counted,
                    current_cursor,
                    new_cursor,
                    fetch_lasted,
                    process_lasted,
                    delay,
                    sleep_for,
                )

                if reached_until_date:
                    self.finish_reason = "until_timestamp"
                    logger.info(
                        "crawl finished app_id=%s reason=%s pages=%d reviews=%d",
                        app_id,
                        self.finish_reason,
                        pages,
                        self.reviews_counted,
                    )
                    break

                if sleep_for > 0:
                    await asyncio.sleep(sleep_for)

        except asyncio.CancelledError:
            self.finish_reason = "cancelled"
            raise

    def check_terminal_conditions(
        self,
        *,
        app_id: int,
        pages: int,
        total_reviews: int,
        fetched: tuple[list[dict], str | None, dict | None] | None,
        current_cursor: object | str | None,
        seen_cursors: deque[str],
    ) -> bool:
        if fetched is None:
            self.finish_reason = "request_exhausted"
            logger.error(
                "crawl aborted app_id=%s reason=%s pages=%d reviews=%d",
                app_id,
                self.finish_reason,
                pages,
                total_reviews,
            )
            return True

        reviews_page, new_cursor, _summary = fetched

        if not reviews_page:
            self.finish_reason = "exhausted"
            logger.info(
                "crawl finished app_id=%s reason=%s pages=%d reviews=%d",
                app_id,
                self.finish_reason,
                pages,
                total_reviews,
            )
            return True

        if not new_cursor:
            self.finish_reason = "exhausted_cursor"
            logger.info(
                "crawl finished app_id=%s reason=%s pages=%d reviews=%d",
                app_id,
                self.finish_reason,
                pages,
                total_reviews,
            )
            return True

        if new_cursor == current_cursor:
            self.finish_reason = "cursor_stuck"
            logger.error(
                "crawl aborted app_id=%s reason=%s pages=%d reviews=%d",
                app_id,
                self.finish_reason,
                pages,
                total_reviews,
            )
            return True

        if new_cursor in seen_cursors:
            self.finish_reason = "cursor_loop"
            logger.error(
                "crawl aborted app_id=%s reason=%s pages=%d reviews=%d",
                app_id,
                self.finish_reason,
                pages,
                total_reviews,
            )
            return True

        return False

    def handle_timestamp_cutoff(self, reviews_page: list[dict], until_timestamp: int | None) -> tuple[list[dict], bool]:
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
        cursor: str,
        include_summary: bool = False,
    ) -> tuple[list[dict], str | None, dict | None] | None:
        """Return ``(reviews, cursor, summary)``, or ``None`` after max attempts."""
        assert self.session is not None

        attempt = 0
        while True:
            attempt += 1
            params: dict[str, str] = {
                "input_json": json.dumps(
                    self._input_json(app_id, cursor),
                    separators=(",", ":"),
                ),
            }
            if self._webapi_key:
                params["key"] = self._webapi_key

            try:
                async with self.session.get(self.REVIEWS_API_ENDPOINT, params=params) as response:
                    wait_time = self._get_wait_time(response, attempt, self.BASE_DELAY, self.MAX_DELAY)
                    if wait_time == 0:
                        content_type = (response.headers.get("Content-Type") or "").lower()
                        if "json" not in content_type:
                            # old store endpoint used to 302 to HTML; treat as hard failure path
                            text_snip = (await response.text())[:120]
                            raise aiohttp.ContentTypeError(
                                response.request_info,
                                response.history,
                                status=response.status,
                                message=(
                                    f"unexpected mimetype: {content_type!r} url={response.url!s} body={text_snip!r}"
                                ),
                            )

                        data = await response.json(content_type=None)
                        # service envelope: {"response": {...}} — no success field
                        payload = data.get("response")
                        if not isinstance(payload, dict):
                            wait_time = min(
                                self.BASE_DELAY * (1.8 ** min(attempt, self.MAX_ATTEMPTS)),
                                self.MAX_DELAY,
                            ) + random.uniform(0, 2)
                            logger.warning(
                                "api logical failure app_id=%s cursor=%s attempt=%d missing response sleep=%.1fs",
                                app_id,
                                cursor,
                                attempt,
                                wait_time,
                            )
                            await response.release()
                            # fall through to attempt/sleep at bottom of loop
                        else:
                            if attempt > 1:
                                logger.info(
                                    "request recovered app_id=%s cursor=%s after attempt=%d",
                                    app_id,
                                    cursor,
                                    attempt,
                                )

                            summary = None
                            if include_summary:
                                raw_summary = payload.get("query_summary")
                                if isinstance(raw_summary, dict):
                                    summary = raw_summary

                            reviews = payload.get("reviews") or []
                            if not isinstance(reviews, list):
                                reviews = []

                            return (
                                reviews,
                                payload.get("cursor"),
                                summary,
                            )
                    else:
                        logger.warning(
                            "http retry app_id=%s cursor=%s attempt=%d status=%d sleep=%.1fs",
                            app_id,
                            cursor,
                            attempt,
                            response.status,
                            wait_time,
                        )
                        await response.release()

            except (TimeoutError, aiohttp.ClientError, ValueError) as exc:
                wait_time = self._get_wait_time(exc, attempt, self.BASE_DELAY, self.MAX_DELAY)
                logger.warning(
                    "request error app_id=%s cursor=%s attempt=%d %s: %s sleep=%.1fs",
                    app_id,
                    cursor,
                    attempt,
                    type(exc).__name__,
                    exc,
                    wait_time,
                )

            if attempt >= self.MAX_ATTEMPTS:
                logger.error(
                    "page giving up app_id=%s cursor=%s attempts=%d",
                    app_id,
                    cursor,
                    self.MAX_ATTEMPTS,
                )
                return None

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
        delay_mult = 2

        if isinstance(result, aiohttp.ClientResponse):
            if result.status == 200:
                return 0  # success

            if result.status == 429:
                retry_after = result.headers.get("Retry-After")
                if retry_after and str(retry_after).isdigit():
                    header_wait = float(retry_after)
                else:
                    header_wait = base_delay

                # exponential backoff; never shorter than Retry-After / base
                exp_wait = base_delay * (delay_mult ** min(attempt, self.MAX_ATTEMPTS))
                wait = min(max(header_wait, exp_wait), max_delay)

                return wait + random.uniform(0, 2)

            if 500 <= result.status < 600:
                return min(
                    base_delay * (delay_mult ** min(attempt, self.MAX_ATTEMPTS)),
                    max_delay,
                ) + random.uniform(0, 2)

            return base_delay

        if isinstance(result, (TimeoutError, aiohttp.ClientConnectionError, aiohttp.ClientError)):
            return min(base_delay * (delay_mult ** min(attempt, self.MAX_ATTEMPTS)), max_delay) + random.uniform(0, 2)

        return base_delay


async def _main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )
    async with ReviewsCrawler() as crawler:
        async for page in crawler.fetch_app_reviews(10):
            print(len(page), page[0].get("recommendationid") if page else None)
            break


if __name__ == "__main__":
    asyncio.run(_main())
