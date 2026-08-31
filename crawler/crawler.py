import asyncio
import random
from collections import deque

import aiohttp

REVIEWS_API_ENDPOINT = "https://store.steampowered.com/appreviews"

QUERY_PARAMETERS_BASE = {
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

TIMEOUT = aiohttp.ClientTimeout(total=30)


async def write_to_db(reviews_page: list[dict]):
    pass


async def fetch_all_app_reviews(app_id: str):
    full_endpoint = f"{REVIEWS_API_ENDPOINT}/{app_id}"
    parameters = {**QUERY_PARAMETERS_BASE}
    delay_between_pages = 0.7
    seen_cursors: deque[str] = deque(maxlen=50)

    async with aiohttp.ClientSession(
        headers={"User-Agent": "SteamReviewsDB/0.1"}
    ) as session:
        while True:
            reviews_page, new_cursor = await fetch_app_reviews_single_page(
                session=session, full_endpoint=full_endpoint, parameters=parameters
            )
            # official end signal
            if not reviews_page:
                break

            await write_to_db(reviews_page)

            # additional safety check
            if (
                not new_cursor
                or new_cursor == parameters["cursor"]
                or new_cursor in seen_cursors
            ):
                break

            parameters["cursor"] = new_cursor
            seen_cursors.append(new_cursor)

            await asyncio.sleep(delay_between_pages + random.uniform(0, 0.3))


async def fetch_app_reviews_single_page(
    session: aiohttp.ClientSession, full_endpoint: str, parameters: dict
) -> tuple[list[dict], str | None]:
    attempt = 0
    base_delay = 1.0
    max_delay = 300

    while True:
        attempt += 1
        wait_time = None

        try:
            async with session.get(
                full_endpoint, params=parameters, timeout=TIMEOUT
            ) as response:
                wait_time = get_wait_time(response, attempt, base_delay, max_delay)
                if wait_time is None:
                    data = await response.json()
                    return data.get("reviews", []) or [], data.get("cursor", None)

                await response.release()

        except (TimeoutError, aiohttp.ClientError, ValueError) as e:
            wait_time = get_wait_time(e, attempt, base_delay, max_delay)

        if wait_time is not None:
            await asyncio.sleep(wait_time)

        base_delay = min(base_delay * 1.3, max_delay)


def get_wait_time(
    result: aiohttp.ClientResponse | Exception,
    attempt: int,
    base_delay: float,
    max_delay: float,
) -> float | None:
    """
    Decide whether to retry or how long to wait.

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
        wait += random.uniform(0, 3)

        return wait

    if isinstance(result, (aiohttp.ClientConnectionError, aiohttp.ClientError)):
        wait = min(base_delay * (1.6 ** min(attempt, 8)), max_delay)
        wait += random.uniform(0, 3)

        return wait

    # unknown case – treat as retryable
    return base_delay


if __name__ == "__main__":
    # asyncio.run()
    pass
