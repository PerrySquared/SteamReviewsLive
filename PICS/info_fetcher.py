"""Fetch Steam games + DLC via anonymous PICS and store in SQLite.

PICS provides AppID, name, type, and release state without a Steam Web API key.
The public Steam Store appdetails endpoint provides release-date metadata.
"""

from __future__ import annotations

import argparse
import asyncio
import random
import re
import sys
import time
from datetime import UTC, date, datetime
from email.utils import parsedate_to_datetime
from pathlib import Path

import aiohttp
from steam.client import SteamClient
from steam.enums import EResult

from db.info_models import (
    count_apps,
    get_apps_needing_release_update,
    get_meta,
    get_session,
    make_engine,
    update_release_data,
    upsert_apps,
    vacuum,
)

KEEP_TYPES = {"game", "dlc"}

BATCH = 5000
BATCH_PAUSE = 0.5
CHECKPOINT = 100_000

STORE_DELAY = 1.0
STORE_JITTER = 0.2
STORE_TIMEOUT = 20
STORE_RETRY_DELAY = 2.0

_DEFAULT_DB = (
    Path(__file__).resolve().parent.parent / "db" / "info" / "steam_apps_info.db"
)


def _log(msg: str) -> None:
    print(msg, file=sys.stderr, flush=True)


def login_anonymous(
    client: SteamClient,
    max_attempts: int = 5,
) -> bool:
    for attempt in range(1, max_attempts + 1):
        if client.anonymous_login() == EResult.OK:
            return True

        _log(f"anonymous login failed (attempt {attempt}), retrying…")
        time.sleep(5 * attempt)

    return False


_MONTHS = {
    "Jan": 1,
    "Feb": 2,
    "Mar": 3,
    "Apr": 4,
    "May": 5,
    "Jun": 6,
    "Jul": 7,
    "Aug": 8,
    "Sep": 9,
    "Oct": 10,
    "Nov": 11,
    "Dec": 12,
}


def parse_release_date(
    release_data: dict | None,
) -> tuple[
    date | None,
    bool | None,
]:
    """Parse Steam Store release_date metadata."""
    if not release_data:
        return None, None

    raw = release_data.get("date")
    coming_soon_raw = release_data.get("coming_soon")

    if coming_soon_raw is None:
        coming_soon = None
    elif isinstance(coming_soon_raw, bool):
        coming_soon = coming_soon_raw
    else:
        coming_soon = str(coming_soon_raw).strip().lower() in {"1", "true", "yes"}

    if raw is None:
        return None, coming_soon
    raw = str(raw).strip()
    if not raw:
        return None, coming_soon

    # Exact day, e.g. "6 Apr, 2027".
    match = re.fullmatch(r"(\d{1,2})\s+([A-Za-z]{3}),\s*(\d{4})", raw)

    if match:
        day = int(match.group(1))
        month = _MONTHS.get(match.group(2).title())
        year = int(match.group(3))

        if month is not None:
            try:
                return date(year, month, day), coming_soon
            except ValueError:
                pass

    # Month + year, e.g. "Apr 2027".
    match = re.fullmatch(r"([A-Za-z]{3})\s+(\d{4})", raw)

    if match:
        month = _MONTHS.get(match.group(1).title())
        year = int(match.group(2))

        if month is not None:
            return date(year, month, 1), coming_soon

    # Quarter, e.g. "Q2 2027".
    match = re.fullmatch(r"Q([1-4])\s+(\d{4})", raw, flags=re.IGNORECASE)

    if match:
        quarter = int(match.group(1))
        year = int(match.group(2))
        first_month = 1 + (quarter - 1) * 3
        return date(year, first_month, 1), coming_soon

    # Year only, e.g. "2027".
    if re.fullmatch(r"\d{4}", raw):
        return date(int(raw), 1, 1), coming_soon

    return None, coming_soon


def parse_retry_after(value: str | None) -> float | None:
    """Parse Retry-After as seconds or an HTTP-date."""
    if value is None:
        return None
    value = value.strip()

    try:
        return max(0.0, float(value))
    except ValueError:
        pass

    try:
        retry_at = parsedate_to_datetime(value)
        if retry_at.tzinfo is None:
            retry_at = retry_at.replace(tzinfo=UTC)
        return max(0.0, (retry_at - datetime.now(UTC)).total_seconds())
    except (TypeError, ValueError, OverflowError):
        return None


def probe_pics(
    client: SteamClient,
    ids: list[int],
) -> list[dict]:
    """Fetch PICS metadata for one batch of AppIDs."""
    _log(f"  PICS request: {len(ids)} AppIDs")

    info = client.get_product_info(apps=ids, auto_access_tokens=False) or {}

    _log("  PICS response received")

    found: list[dict] = []

    for appid_str, data in (info.get("apps") or {}).items():
        common = data.get("common") or {}
        name = common.get("name")
        if not name:
            continue
        app_type = str(common.get("type") or "unknown").lower()
        if app_type not in KEEP_TYPES:
            continue
        release_state = str(common.get("releasestate") or "unknown").lower()
        found.append(
            {
                "appid": int(appid_str),
                "name": name,
                "type": app_type,
                "release_state": release_state,
            }
        )

    return found


def probe_pics_and_store(
    session,
    client: SteamClient,
    ids: list[int],
) -> int:
    """Fetch PICS in batches and commit each batch immediately."""
    total = 0

    for i in range(0, len(ids), BATCH):
        chunk = ids[i : i + BATCH]
        entries = probe_pics(client, chunk)
        total += upsert_apps(session, entries)
        done = min(i + BATCH, len(ids))
        _log(f"  PICS: {done}/{len(ids)} IDs, {len(entries)} game/dlc, DB updated")
        time.sleep(BATCH_PAUSE)

    return total


async def fetch_store_release_date(
    http: aiohttp.ClientSession,
    appid: int,
) -> tuple[
    date | None,
    bool | None,
]:
    """Fetch public Store release metadata for one AppID."""
    url = "https://store.steampowered.com/api/appdetails"
    rate_limit_attempt = 0

    while True:
        try:
            async with http.get(
                url,
                params={"appids": appid, "l": "english"},
            ) as response:
                if response.status == 429:
                    rate_limit_attempt += 1

                    retry_after = parse_retry_after(response.headers.get("Retry-After"))

                    if retry_after is None:
                        retry_after = min(
                            STORE_RETRY_DELAY * (2 ** (rate_limit_attempt - 1)),
                            300.0,
                        )

                    body = await response.text()
                    body = " ".join(body.split())[:500]

                    headers = {
                        key: value
                        for key, value in response.headers.items()
                        if key.lower()
                        in {
                            "retry-after",
                            "server",
                            "content-type",
                            "cf-ray",
                            "x-cache",
                        }
                    }

                    _log(
                        f"store API 429 for {appid}; "
                        f"attempt={rate_limit_attempt}; "
                        f"waiting {retry_after:.1f}s; "
                        f"headers={headers}; "
                        f"body={body!r}"
                    )

                    await asyncio.sleep(retry_after)
                    continue

                response.raise_for_status()
                payload = await response.json(content_type=None)
                result = payload.get(str(appid), {})

                if not result.get("success"):
                    _log(f"store API returned success=false for {appid}")
                    return None, None

                data = result.get("data") or {}
                return parse_release_date(data.get("release_date"))

        except (TimeoutError, aiohttp.ClientError, ValueError) as exc:
            _log(f"store API error for {appid}: {exc}")
            return None, None


async def update_release_dates(
    appids: list[int],
    engine,
) -> int:
    """Fetch release dates sequentially and commit each result."""
    if not appids:
        _log("release dates: nothing to update")
        return 0

    timeout = aiohttp.ClientTimeout(total=STORE_TIMEOUT)
    headers = {"User-Agent": "SteamReviewsInfoDB/0.1"}
    changed = 0

    async with aiohttp.ClientSession(timeout=timeout, headers=headers) as http:
        Session = get_session(engine)
        with Session() as session:
            total = len(appids)

            for index, appid in enumerate(appids, start=1):
                (
                    release_date,
                    release_coming_soon,
                ) = await fetch_store_release_date(http, appid)

                if update_release_data(
                    session,
                    appid,
                    release_date,
                    release_coming_soon,
                ):
                    changed += 1

                _log(f"  Store: {index}/{total} appid={appid} release={release_date}")
                await asyncio.sleep(STORE_DELAY + random.uniform(0.0, STORE_JITTER))

    return changed


def update(
    db_path: str | Path | None = None,
    *,
    scan_to: str | int | None = None,
    scan_from: int | None = None,
    release_from: int | None = None,
    release_scope: str = "unreleased",
    vacuum_after: bool = False,
) -> dict:
    """Update the Steam app database."""
    db_path = Path(db_path) if db_path is not None else _DEFAULT_DB

    engine = make_engine(db_path)
    Session = get_session(engine)
    client = SteamClient()

    if not login_anonymous(client):
        raise RuntimeError("anonymous Steam login failed after retries")

    upserted = 0

    try:
        with Session() as session:
            meta = get_meta(session)

            # PICS incremental update.
            if meta.changenumber:
                changes = client.get_changes_since(
                    meta.changenumber,
                    app_changes=True,
                    package_changes=False,
                )

                changed_ids = [change.appid for change in (changes.app_changes or [])]
                if getattr(changes, "force_full_app_update", False):
                    _log(
                        "warning: changenumber too old, "
                        "PICS demands a full update — "
                        "re-run with scan_to to rebuild"
                    )

                _log(
                    f"incremental: {len(changed_ids)} "
                    f"changed apps since "
                    f"changenumber {meta.changenumber}"
                )

                if changed_ids:
                    upserted += probe_pics_and_store(session, client, changed_ids)

                meta.changenumber = changes.current_change_number
                session.commit()

            else:
                baseline = client.get_changes_since(
                    1,
                    app_changes=True,
                    package_changes=False,
                ).current_change_number

                meta.changenumber = baseline
                session.commit()

                _log(f"baseline changenumber set to {baseline}")

            # Full ID-space bootstrap.
            if scan_to is not None and str(scan_to) not in ("0", ""):
                auto = str(scan_to).lower() == "auto"

                ceiling = 100_000_000 if auto else int(scan_to)

                start = scan_from if scan_from is not None else meta.scanned_to + 1

                _log(
                    f"scanning ids from {start}"
                    + (" until they run out" if auto else f" to {ceiling}")
                )

                empty_streak = 0
                for chunk_start in range(start, ceiling + 1, CHECKPOINT):
                    chunk_end = min(chunk_start + CHECKPOINT - 1, ceiling)
                    ids = list(range(chunk_start, chunk_end + 1))
                    n = probe_pics_and_store(session, client, ids)
                    upserted += n
                    meta.scanned_to = max(meta.scanned_to, chunk_end)
                    session.commit()

                    _log(f"checkpoint: scanned to {chunk_end} ({n} PICS rows changed)")

                    if auto:
                        if n == 0:
                            empty_streak += 1
                        else:
                            empty_streak = 0
                        if empty_streak >= 2:
                            _log("id space exhausted, stopping scan")
                            break

            games = count_apps(session, "game")
            dlcs = count_apps(session, "dlc")
            today = datetime.now(UTC).date()
            apps_needing_release_update = get_apps_needing_release_update(
                session,
                today,
                scope=release_scope,
                start_appid=release_from,
            )
            release_appids = [app.appid for app in apps_needing_release_update]
            _log(
                f"release-date phase: {len(release_appids)} "
                f"apps need Store API data "
                f"(scope={release_scope})"
            )

            changenumber = meta.changenumber
            scanned_to = meta.scanned_to

    finally:
        client.logout()

    release_updated = asyncio.run(update_release_dates(release_appids, engine))

    if vacuum_after:
        vacuum(engine)

    return {
        "changenumber": changenumber,
        "scanned_to": scanned_to,
        "games": games,
        "dlcs": dlcs,
        "upserted": upserted,
        "release_updated": release_updated,
    }


def main(
    argv: list[str] | None = None,
) -> int:
    parser = argparse.ArgumentParser(
        description=(
            "Fetch Steam games + DLC via anonymous PICS and "
            "public Store release metadata."
        )
    )

    parser.add_argument("--db", type=Path, default=None, help="SQLite database path.")

    parser.add_argument(
        "--scan-to",
        default=None,
        help=(
            "Bootstrap/backfill: 'auto' or an integer ceiling. Omit for incremental only."
        ),
    )

    parser.add_argument(
        "--scan-from",
        type=int,
        default=None,
        help="Override scan start.",
    )

    parser.add_argument(
        "--release-from",
        type=int,
        default=None,
        help="Start release-date fetching at this AppID.",
    )

    parser.add_argument(
        "--release-scope",
        choices=("unreleased", "missing", "all"),
        default="unreleased",
        help=("Release-date scope: unreleased (default), missing, or all."),
    )

    parser.add_argument(
        "--vacuum", action="store_true", help="Run SQLite VACUUM after update."
    )

    args = parser.parse_args(argv)

    try:
        result = update(
            db_path=args.db,
            scan_to=args.scan_to,
            scan_from=args.scan_from,
            release_from=args.release_from,
            release_scope=args.release_scope,
            vacuum_after=args.vacuum,
        )
    except Exception as exc:
        _log(f"error: {exc}")
        return 1

    _log(
        f"done — games={result['games']} "
        f"dlcs={result['dlcs']} "
        f"upserted={result['upserted']} "
        f"release_updated={result['release_updated']} "
        f"changenumber={result['changenumber']} "
        f"scanned_to={result['scanned_to']}"
    )

    return 0


if __name__ == "__main__":
    sys.exit(main())
