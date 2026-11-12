"""Async crawler for Steam app reviews."""

from __future__ import annotations

import asyncio
import json
import logging
import os
import random
import time
from collections import deque
from collections.abc import AsyncGenerator
from typing import ClassVar, Self

import aiohttp

logger = logging.getLogger(__name__)


class ReviewsCrawler:
    """Fetch Steam reviews using a shared aiohttp session."""

    REVIEWS_API_ENDPOINT = "https://api.steampowered.com/IUserReviewsService/GetAppReviews/v1/"
    MAX_ATTEMPTS: ClassVar[int] = 15
    DELAY_BETWEEN_PAGES: ClassVar[float] = 0.7
    BASE_DELAY: ClassVar[float] = 15.0
    MAX_DELAY: ClassVar[float] = 300.0
    TIMEOUT: ClassVar[aiohttp.ClientTimeout] = aiohttp.ClientTimeout(total=30)
    USER_AGENT: ClassVar[str] = "SteamReviewsLive/0.4"
    # GetAppReviews: input_json body. filter 1=Recent; purchase_type 1=All;
    # review_type 0=All; languages is a list ("all" = every language)
    QUERY_PARAMETERS_BASE: ClassVar[dict[str, object]] = {
        "filter": 1,  # Recent
        "languages": ["all"],
        # "day_range": 365,  # only meaningful with filter=Helpful
        "cursor": "*",  # * - begin from the start
        "review_type": 0,  # All
        "purchase_type": 1,  # All
        "num_per_page": 100,  # 1-100
        "filter_offtopic_activity": False,  # include offtopic activity
    }

    def __init__(
        self,
        *,
        headers: dict[str, str] | None = None,
        timeout: aiohttp.ClientTimeout | None = None,
    ) -> None:
        self._merged_headers = {
            "User-Agent": self.USER_AGENT,
            "Accept": "application/json",
            **(headers or {}),
        }
        self._timeout = timeout or self.TIMEOUT
        # optional publisher key for higher rate limits (STEAM_WEBAPI_KEY)
        self._webapi_key = os.environ.get("STEAM_WEBAPI_KEY") or None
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

    async def fetch_app_reviews(
        self, app_id: int, until_timestamp: int | None = None
    ) -> AsyncGenerator[list[dict], None]:
        if self.session is None or self.session.closed:
            raise RuntimeError("session not open; use 'async with ReviewsCrawler()'")

        parameters = {**self.QUERY_PARAMETERS_BASE, "appid": int(app_id)}
        seen_cursors: deque[str] = deque(maxlen=50)
        pages = 0
        self.reviews_counted = 0
        self.steam_reviews_total = None
        self.finish_reason = None

        logger.info(
            "crawl start app_id=%s filter=%s languages=%s purchase_type=%s",
            app_id,
            parameters.get("filter"),
            parameters.get("languages"),
            parameters.get("purchase_type"),
        )

        try:
            while True:
                current_cursor = parameters["cursor"]
                logger.debug("fetch page app_id=%s cursor=%s", app_id, current_cursor)

                # reviews_total only appears on the first page; capture once
                need_summary = self.steam_reviews_total is None

                fetch_started = time.monotonic()
                fetched = await self._fetch_single_page(
                    app_id=app_id,
                    parameters=parameters,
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

                # start the throttle interval before yielding so page processing
                # does not add another full delay before the next request
                next_delay = self.DELAY_BETWEEN_PAGES + random.uniform(0, 0.1)

                yielded_at = time.monotonic()
                yield reviews_page
                processing_lasted = time.monotonic() - yielded_at

                pages += 1
                self.reviews_counted += len(reviews_page)

                # to fetch next page the cursor from a response is needed in the next call
                parameters["cursor"] = new_cursor

                # for pylance ony, terminal conditions prevent this ever firing
                assert new_cursor is not None
                seen_cursors.append(new_cursor)

                remaining_delay = max(0.0, next_delay - processing_lasted)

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
                    processing_lasted,
                    next_delay,
                    remaining_delay,
                )

                if reached_until_date:
                    self.finish_reason = "frontier_reached"
                    logger.info(
                        "crawl finished app_id=%s reason=%s pages=%d reviews=%d",
                        app_id,
                        "until_timestamp",
                        pages,
                        self.reviews_counted,
                    )
                    break

                await asyncio.sleep(remaining_delay)

        finally:
            # run log lifecycle is owned by runlog.finalize_logging
            pass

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
        # None from _fetch_single_page -> same soft abort as cursor stuck/loop
        if fetched is None:
            self.finish_reason = "none_fetch"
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
            self.finish_reason = "exhausted_pages"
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
        parameters: dict,
        include_summary: bool = False,
    ) -> tuple[list[dict], str | None, dict | None] | None:
        """Return ``(reviews, cursor, summary)``, or ``None`` after max attempts."""
        assert self.session is not None

        attempt = 0
        cursor = parameters.get("cursor")

        while True:
            attempt += 1

            try:
                # GetAppReviews: input_json body; key is a separate optional query field
                params: dict[str, str] = {
                    "input_json": json.dumps(parameters, separators=(",", ":")),
                }
                if self._webapi_key:
                    params["key"] = self._webapi_key

                async with self.session.get(self.REVIEWS_API_ENDPOINT, params=params) as response:
                    wait_time = self._get_wait_time(response, attempt, self.BASE_DELAY, self.MAX_DELAY)
                    if wait_time == 0:
                        # no success field; body is {"response": {...}}
                        content_type = (response.headers.get("Content-Type") or "").lower()
                        raw = await response.read()

                        if "json" not in content_type:
                            text_snip = raw[:120].decode("utf-8", errors="replace")
                            raise aiohttp.ContentTypeError(
                                response.request_info,
                                response.history,
                                status=response.status,
                                message=(
                                    f"unexpected mimetype: {content_type!r} url={response.url!s} body={text_snip!r}"
                                ),
                            )
                        # Steam extremely rarely returns review JSON with invalid UTF-8
                        # sequences in custom text fields. Replace bad bytes and parse.
                        try:
                            text = raw.decode("utf-8")
                        except UnicodeDecodeError:
                            logger.warning(
                                "utf-8 replace app_id=%s cursor=%s bytes=%d",
                                app_id,
                                cursor,
                                len(raw),
                            )
                            text = raw.decode("utf-8", errors="replace")

                        data = json.loads(text)
                        payload = data.get("response")
                        if isinstance(payload, dict):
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

                        # retry delay for malformed successful responses
                        wait_time = self.BASE_DELAY
                        logger.warning(
                            "api logical failure app_id=%s cursor=%s attempt=%d missing response sleep=%.1fs",
                            app_id,
                            cursor,
                            attempt,
                            wait_time,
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
