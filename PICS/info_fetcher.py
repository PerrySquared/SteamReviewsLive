"""Fetch Steam games + DLC via anonymous PICS and store in SQLite.

PICS provides AppID, name, type, and release state without a Steam Web API key.
The public Steam Store appdetails endpoint provides release-date metadata.
"""

from __future__ import annotations

import argparse
import asyncio
import logging
import os
import random
import sys
import time
from datetime import UTC, date, datetime
from email.utils import parsedate_to_datetime
from pathlib import Path
from typing import ClassVar

import aiohttp
from gevent.timeout import Timeout as GeventTimeout
from steam.client import SteamClient
from steam.enums import EResult

from db.info_models import App, InfoDatabase
from PICS.release_schedule import should_refresh_release, should_verify_release_state
from pipeline.hf_store import HfStore
from runlog.config import setup_logging

logger = logging.getLogger(__name__)


class InfoFetcher:
    """Coordinate PICS, Store API, and info-database updates."""

    KEEP_TYPES: ClassVar[set[str]] = {"game", "dlc"}
    BATCH: ClassVar[int] = 500
    BATCH_PAUSE: ClassVar[float] = 0.5
    CHECKPOINT: ClassVar[int] = 100_000
    STORE_DELAY: ClassVar[float] = 1.0
    STORE_JITTER: ClassVar[float] = 0.2
    STORE_TIMEOUT: ClassVar[int] = 20
    STORE_RETRY_DELAY: ClassVar[float] = 15.0
    USER_AGENT: ClassVar[str] = "SteamReviewsLive/0.5"

    # get_product_info retries; gevent Timeout is BaseException
    PICS_PRODUCT_INFO_ATTEMPTS: ClassVar[int] = 5
    PICS_PRODUCT_INFO_TIMEOUT: ClassVar[int] = 60
    PICS_PRODUCT_INFO_BACKOFF: ClassVar[float] = 5.0

    def __init__(self, base_path: str | Path) -> None:
        self.db_path = Path(base_path) / "db" / "info" / "steam_apps_info.db"

    @staticmethod
    def _log(msg: str) -> None:
        logger.info("%s", msg)

    def login_anonymous(self, max_attempts: int = 5) -> SteamClient | None:
        for attempt in range(1, max_attempts + 1):
            client = SteamClient(protocol=SteamClient.PROTOCOL_WEBSOCKET)

            try:
                if client.anonymous_login() == EResult.OK:
                    self._log(f"anonymous Steam login succeeded (attempt {attempt})")
                    return client

                self._log(f"anonymous login failed (attempt {attempt})")

            except (Exception, GeventTimeout) as exc:  # noqa: BLE001
                self._log(f"anonymous login error (attempt {attempt}): {type(exc).__name__}: {exc}")

            try:
                client.disconnect()
            except (Exception, GeventTimeout) as exc:  # noqa: BLE001
                self._log(f"disconnect error: {exc}")

            if attempt < max_attempts:
                time.sleep(5 * attempt)

        return None

    @staticmethod
    def parse_release_date(
        release_data: dict | None,
    ) -> tuple[bool | None, str | None]:
        if not release_data:
            return None, None

        coming_soon_raw = release_data.get("coming_soon")

        if coming_soon_raw is None:
            coming_soon = None
        elif isinstance(coming_soon_raw, bool):
            coming_soon = coming_soon_raw
        else:
            coming_soon = str(coming_soon_raw).strip().lower() in {"1", "true", "yes"}

        raw = release_data.get("date")
        raw_clean = str(raw).strip() if raw is not None else None

        return coming_soon, raw_clean or None

    @staticmethod
    def parse_retry_after(value: str | None) -> float | None:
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

    @staticmethod
    def _last_checked_date(app) -> date | None:
        if app.updated_at is None:
            return None

        ts = app.updated_at
        if ts.tzinfo is None:
            ts = ts.replace(tzinfo=UTC)

        return ts.astimezone(UTC).date()

    def get_appids_for_store_release_fetch(
        self,
        session,
        database: InfoDatabase,
        *,
        pics_new_or_state_changed: set[int],
        release_from: int | None = None,
    ) -> list[int]:
        """Store appdetails targets: PICS new/state-changed + schedule-due unreleased.

        ``pics_new_or_state_changed`` — appids that are new in info.db or whose release_state changed this PICS pass.
        Name-only updates are excluded. Missing dates on unchanged rows still
        reach Store when the release schedule says they are due.
        """
        today = datetime.now(UTC).date()
        filtered_appids: list[int] = []

        for app in database.get_unreleased_apps(session):
            appid = int(app.appid)

            if release_from is not None and appid < release_from:
                continue

            if appid in pics_new_or_state_changed:
                filtered_appids.append(appid)
                continue

            if should_refresh_release(
                app.release_date_raw,
                release_state=app.release_state,
                today=today,
                last_checked=self._last_checked_date(app),
            ):
                filtered_appids.append(appid)

        return filtered_appids

    @staticmethod
    def filter_pics_new_or_release_state_changed(session, entries: list[dict]) -> set[int]:
        """Return appids that are new or have a changed ``release_state`` vs info.db."""
        filtered_appids: set[int] = set()

        for entry in entries:
            appid = int(entry["appid"])
            existing = session.get(App, appid)
            if existing is None or existing.release_state != entry.get("release_state"):
                filtered_appids.add(appid)

        return filtered_appids

    def get_unreleased_appids_past_release_date(self, session, database: InfoDatabase) -> list[int]:
        """Unreleased apps whose stored date/coming_soon says they should be out.

        Used for a same-run batched PICS product-info probe after Store updates
        so ``release_state`` can flip without waiting for the next job.
        """
        today = datetime.now(UTC).date()
        filtered_appids: list[int] = []

        for app in database.get_unreleased_apps(session):
            if should_verify_release_state(
                app.release_date_raw,
                release_state=app.release_state,
                coming_soon=app.release_coming_soon,
                today=today,
            ):
                filtered_appids.append(int(app.appid))

        return filtered_appids

    def probe_pics(
        self,
        client: SteamClient,
        ids: list[int],
    ) -> tuple[list[dict], int, SteamClient]:
        """Fetch product info, returning entries, raw PICS count, and live client."""
        if not ids:
            self._log("  PICS request: 0 AppIDs")
            return [], 0, client

        self._log(f"  PICS request: {len(ids)} AppIDs range={min(ids)}-{max(ids)}")

        info: dict = {}
        last_exc: BaseException | None = None

        for attempt in range(1, self.PICS_PRODUCT_INFO_ATTEMPTS + 1):
            try:
                if not getattr(client, "logged_on", False):
                    self._log("  PICS client not logged on; creating a fresh connection")

                    replacement = self.login_anonymous()

                    if replacement is None:
                        raise RuntimeError("anonymous Steam login failed during PICS probe")

                    client = replacement

                info = (
                    client.get_product_info(
                        apps=ids,
                        auto_access_tokens=False,
                        timeout=self.PICS_PRODUCT_INFO_TIMEOUT,
                    )
                    or {}
                )

                last_exc = None
                break

            except (Exception, GeventTimeout) as exc:  # noqa: BLE001
                last_exc = exc

                self._log(
                    f"  PICS request failed attempt={attempt}/{self.PICS_PRODUCT_INFO_ATTEMPTS} "
                    f"{type(exc).__name__}: {exc}"
                )

                try:
                    client.logout()
                except (Exception, GeventTimeout) as exc:  # noqa: BLE001
                    self._log(f"logout error: {exc}")
                try:
                    client.disconnect()
                except (Exception, GeventTimeout) as exc:  # noqa: BLE001
                    self._log(f"disconnect error: {exc}")

                if attempt >= self.PICS_PRODUCT_INFO_ATTEMPTS:
                    break

                sleep_seconds = self.PICS_PRODUCT_INFO_BACKOFF**attempt
                self._log(f"  reconnect/backoff {sleep_seconds:.1f}s before next attempt")

                time.sleep(sleep_seconds)

                replacement = self.login_anonymous()
                if replacement is None:
                    last_exc = RuntimeError("anonymous Steam login failed after PICS connection failure")
                    self._log("  fresh PICS client login failed; will retry")
                else:
                    client = replacement

        if last_exc is not None:
            raise last_exc

        apps = info.get("apps") or {}
        found: list[dict] = []

        for appid_str, data in apps.items():
            common = (data or {}).get("common") or {}
            name = (common.get("name") or "").strip()
            app_type = (common.get("type") or "").strip().lower()

            if not name or app_type not in self.KEEP_TYPES:
                continue

            found.append(
                {
                    "appid": int(appid_str),
                    "name": name,
                    "type": app_type,
                    "release_state": common.get("releasestate"),
                }
            )

        return found, len(apps), client

    def probe_pics_and_upsert(
        self,
        session,
        database: InfoDatabase,
        client: SteamClient,
        ids: list[int],
        *,
        phase: str = "pics",
    ) -> tuple[int, set[int], int, SteamClient]:
        """Return changed-row count, Store candidates, and raw PICS app-record count."""
        changed_rows_total = 0
        pics_apps_found = 0
        appids_new_or_release_state_changed: set[int] = set()

        n_batches = max(1, (len(ids) + self.BATCH - 1) // self.BATCH) if ids else 0
        if ids:
            self._log(f"  PICS phase={phase}: {len(ids)} ids in {n_batches} batch(es)")

        for batch_i, i in enumerate(range(0, len(ids), self.BATCH), start=1):
            chunk = ids[i : i + self.BATCH]

            self._log(
                f"  PICS phase={phase} batch {batch_i}/{n_batches}: "
                f"{len(chunk)} ids [{chunk[0]}..{chunk[-1]}] "
                f"(progress {i}/{len(ids)})"
            )

            entries, batch_pics_apps_found, client = self.probe_pics(client, chunk)
            appids_new_or_release_state_changed |= self.filter_pics_new_or_release_state_changed(session, entries)

            changed_count = database.upsert_apps(session, entries)

            changed_rows_total += changed_count
            pics_apps_found += batch_pics_apps_found

            done = min(i + self.BATCH, len(ids))

            self._log(
                f"  PICS phase={phase} batch {batch_i}/{n_batches} done: "
                f"{done}/{len(ids)} IDs, {batch_pics_apps_found} PICS apps found, "
                f"{len(entries)} game/dlc entries, {changed_count} rows changed"
            )

            time.sleep(self.BATCH_PAUSE)

        return changed_rows_total, appids_new_or_release_state_changed, pics_apps_found, client

    async def fetch_store_release_date(
        self,
        http: aiohttp.ClientSession,
        appid: int,
    ) -> tuple[bool | None, str | None]:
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
                        retry_after = self.parse_retry_after(response.headers.get("Retry-After"))

                        if retry_after is None:
                            retry_after = min(
                                self.STORE_RETRY_DELAY * (2 ** (rate_limit_attempt - 1)),
                                300.0,
                            )

                        body = " ".join((await response.text()).split())[:500]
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

                        self._log(
                            f"store API 429 for {appid}; attempt={rate_limit_attempt}; "
                            f"waiting {retry_after:.1f}s; headers={headers}; body={body!r}"
                        )

                        await asyncio.sleep(retry_after)
                        continue

                    response.raise_for_status()
                    payload = await response.json(content_type=None)
                    result = payload.get(str(appid), {})

                    if not result.get("success"):
                        self._log(f"store API returned success=false for {appid}")
                        return None, None

                    data = result.get("data") or {}

                    return self.parse_release_date(data.get("release_date"))

            except (TimeoutError, aiohttp.ClientError, ValueError) as exc:
                self._log(f"store API error for {appid}: {exc}")
                return None, None

    async def update_release_dates(
        self,
        appids: list[int],
        database: InfoDatabase,
    ) -> int:
        if not appids:
            self._log("release dates: nothing to update")
            return 0

        release_dates_updated = 0
        timeout = aiohttp.ClientTimeout(total=self.STORE_TIMEOUT)
        headers = {"User-Agent": self.USER_AGENT}

        async with aiohttp.ClientSession(timeout=timeout, headers=headers) as http:
            with database.session() as session:
                for index, appid in enumerate(appids, start=1):
                    self._log(f"  Store API ping {index}/{len(appids)} appid={appid}")

                    coming_soon, date_raw = await self.fetch_store_release_date(http, appid)
                    if database.update_release_data(session, appid, coming_soon, date_raw):
                        release_dates_updated += 1

                    self._log(
                        f"  Store API result {index}/{len(appids)} appid={appid} "
                        f"release={date_raw!r} coming_soon={coming_soon}"
                    )

                    await asyncio.sleep(self.STORE_DELAY + random.uniform(0.0, self.STORE_JITTER))

        return release_dates_updated

    def update(
        self,
        *,
        scan_to: str | int | None = None,
        scan_from: int | None = None,
        release_from: int | None = None,
        release_scope: str = "unreleased",
        vacuum_after: bool = False,
    ) -> dict:
        database = InfoDatabase(self.db_path)
        client = self.login_anonymous()

        if client is None:
            database.close()
            raise RuntimeError("anonymous Steam login failed after retries")

        upserted = 0
        pics_new_or_state_changed: set[int] = set()
        try:
            with database.session() as session:
                meta = database.get_meta(session)
                pending_changenumber: int
                force_full_app_update = False

                if meta.changenumber:
                    changes = client.get_changes_since(
                        meta.changenumber,
                        app_changes=True,
                        package_changes=False,
                    )

                    changed_ids = [change.appid for change in (changes.app_changes or [])]
                    pending_changenumber = changes.current_change_number
                    force_full_app_update = bool(getattr(changes, "force_full_app_update", False))

                    if force_full_app_update:
                        self._log(
                            "Warning: changenumber too old, PICS demands a full update; "
                            "starting an automatic PICS ID scan from 1"
                        )

                    self._log(f"incremental: {len(changed_ids)} changed apps since changenumber {meta.changenumber}")

                    if not force_full_app_update:
                        # changelist only - schedule-due Store + PICS verify run after
                        probe_ids = list(dict.fromkeys(changed_ids))
                        if probe_ids:
                            n, from_pics_filtered, _, client = self.probe_pics_and_upsert(
                                session, database, client, probe_ids, phase="incremental"
                            )
                            upserted += n
                            pics_new_or_state_changed |= from_pics_filtered

                else:
                    changes = client.get_changes_since(
                        1,
                        app_changes=True,
                        package_changes=False,
                    )
                    pending_changenumber = changes.current_change_number
                    force_full_app_update = bool(getattr(changes, "force_full_app_update", False))
                    self._log(f"baseline changenumber observed at {pending_changenumber}")

                    # no schedule PICS on baseline - Store + verify handle dates/state

                effective_scan_to = "auto" if force_full_app_update else scan_to
                effective_scan_from = 1 if force_full_app_update else scan_from

                if force_full_app_update:
                    self._log("PICS full scan supersedes the incomplete changelist")

                if effective_scan_to is not None and str(effective_scan_to) not in ("0", ""):
                    auto = str(effective_scan_to).lower() == "auto"
                    ceiling = 100_000_000 if auto else int(effective_scan_to)
                    start = effective_scan_from if effective_scan_from is not None else int(meta.scanned_to) + 1

                    self._log(f"scanning ids from {start}" + (" until they run out" if auto else f" to {ceiling}"))

                    empty_streak = 0
                    auto_exhausted = False

                    for chunk_start in range(start, ceiling + 1, self.CHECKPOINT):
                        chunk_end = min(chunk_start + self.CHECKPOINT - 1, ceiling)

                        ids = list(range(chunk_start, chunk_end + 1))

                        count, from_pics_filtered, pics_apps_found, client = self.probe_pics_and_upsert(
                            session, database, client, ids, phase="id-scan"
                        )
                        upserted += count
                        pics_new_or_state_changed |= from_pics_filtered

                        meta.scanned_to = max(meta.scanned_to, chunk_end)

                        session.commit()

                        self._log(
                            f"checkpoint: scanned to {chunk_end} "
                            f"({pics_apps_found} PICS apps found, {count} rows changed)"
                        )

                        if auto:
                            empty_streak = empty_streak + 1 if pics_apps_found == 0 else 0
                            if empty_streak >= 2:
                                self._log("id space exhausted, stopping scan")
                                auto_exhausted = True
                                break

                    if auto and not auto_exhausted:
                        raise RuntimeError(
                            f"automatic PICS scan reached safety ceiling {ceiling} "
                            "without finding two consecutive empty checkpoints"
                        )

                # the changenumber is a checkpoint for the completed PICS work.
                # leave it unchanged if any incremental/full-scan probe above fails.
                meta.changenumber = pending_changenumber

                session.commit()

                games = database.count_apps(session, "game")
                dlcs = database.count_apps(session, "dlc")

                # release_scope retained for CLI compatibility: "all" / "missing" widen Store set
                if release_scope in ("all", "missing"):
                    apps_to_update = database.get_apps_needing_release_update(
                        session, scope=release_scope, start_appid=release_from
                    )
                    appids_to_update = [int(a.appid) for a in apps_to_update]
                else:
                    # default "unreleased": schedule ladder + same-run PICS touches
                    appids_to_update = self.get_appids_for_store_release_fetch(
                        session,
                        database,
                        pics_new_or_state_changed=pics_new_or_state_changed,
                        release_from=release_from,
                    )

                self._log(
                    f"release-date phase: {len(appids_to_update)} apps need Store API data "
                    f"(scope={release_scope}, pics_new_or_state_changed={len(pics_new_or_state_changed)})"
                )

                changenumber = pending_changenumber
                scanned_to = meta.scanned_to

            # Store API uses HTTP only; disconnect Steam CM while it runs
            self._log("disconnecting from Steam CM before Store API phase")

            try:
                client.logout()
            except (Exception, GeventTimeout) as exc:  # noqa: BLE001
                self._log(f"logout error before Store API phase: {exc}")
            try:
                client.disconnect()
            except (Exception, GeventTimeout) as exc:  # noqa: BLE001
                self._log(f"disconnect error before Store API phase: {exc}")

            client = None

            release_dates_updated = asyncio.run(self.update_release_dates(appids_to_update, database))

            # Use a fresh CM connection for post-Store PICS verification
            self._log("reconnecting to Steam CM for state verification")

            client = self.login_anonymous()

            if client is None:
                raise RuntimeError("Could not reconnect to Steam CM before state verification")

            verify_ids: list[int] = []
            with database.session() as session:
                verify_ids = self.get_unreleased_appids_past_release_date(session, database)
                if verify_ids:
                    self._log(f"pics state verify: {len(verify_ids)} unreleased apps with due date / not coming soon")

                    n, _, _, client = self.probe_pics_and_upsert(
                        session, database, client, verify_ids, phase="state-verify"
                    )
                    upserted += n

                    session.commit()

            if vacuum_after:
                database.vacuum()

            return {
                "changenumber": changenumber,
                "scanned_to": scanned_to,
                "games": games,
                "dlcs": dlcs,
                "upserted": upserted,
                "release_dates_updated": release_dates_updated,
                "store_candidates": len(appids_to_update),
                "pics_verify": len(verify_ids),
            }

        finally:
            if client is not None:
                try:
                    client.logout()
                except (Exception, GeventTimeout) as exc:  # noqa: BLE001
                    self._log(f"logout error: {exc}")
                try:
                    client.disconnect()
                except (Exception, GeventTimeout) as exc:  # noqa: BLE001
                    self._log(f"disconnect error: {exc}")

            database.close()


def main(
    argv: list[str] | None = None,
) -> int:
    parser = argparse.ArgumentParser(
        description=("Fetch Steam games + DLC via anonymous PICS and public Store release metadata.")
    )

    parser.add_argument(
        "--base-path",
        type=Path,
        required=True,
        help="Project base path containing the db directory.",
    )

    parser.add_argument(
        "--scan-to",
        default=None,
        help=("Bootstrap/backfill: 'auto' or an integer ceiling. Omit for incremental only."),
    )

    parser.add_argument(
        "--scan-from",
        type=int,
        default=None,
        help="Override PICS scan start.",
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

    parser.add_argument("--vacuum", action="store_true", help="Run SQLite VACUUM after update.")

    parser.add_argument(
        "--force-pull-info",
        action="store_true",
        help=(
            "With --workspace remote: replace local info.db with Hub even when local "
            "has more apps rows. Default keeps the richer catalog."
        ),
    )

    parser.add_argument(
        "--force-publish-info",
        action="store_true",
        help=("Allow publishing local info.db even when it has fewer apps than Hub."),
    )

    parser.add_argument(
        "--workspace",
        choices=("local", "remote"),
        default="local",
        help="Storage mode (default: local). remote pulls/pushes info.db via HF.",
    )

    parser.add_argument(
        "--hf-repo",
        type=str,
        default=None,
        help=(
            "HF dataset repo for --workspace remote (e.g. user/steam-reviews-live). Auth via OIDC or HF_TOKEN env only."
        ),
    )

    args = parser.parse_args(argv)
    setup_logging()

    try:
        store = None
        if args.workspace == "remote":
            if not args.hf_repo:
                raise ValueError("workspace='remote' requires --hf-repo user/dataset-name")

            has_hf_token = bool(os.environ.get("HF_TOKEN"))
            has_oidc = bool(os.environ.get("HF_OIDC_RESOURCE"))
            if not has_hf_token and not has_oidc:
                raise ValueError("workspace='remote' requires HF auth: set HF_TOKEN, or HF_OIDC_RESOURCE for GHA")

            store = HfStore(args.hf_repo)
            InfoFetcher._log(f"HF auth mode: {store.auth_mode_hint()}")
            store.ensure_repo()
            # Info only - checkpoint.json is a pipeline state; PICS does not use it
            store.pull_info_db(args.base_path, force=args.force_pull_info)

        result = InfoFetcher(args.base_path).update(
            scan_to=args.scan_to,
            scan_from=args.scan_from,
            release_from=args.release_from,
            release_scope=args.release_scope,
            vacuum_after=args.vacuum,
        )

        if store is not None:
            store.publish_info_db(args.base_path, force=args.force_publish_info)
            InfoFetcher._log("published info.db to HF")

    except (OSError, RuntimeError, ValueError, GeventTimeout) as exc:
        InfoFetcher._log(f"error: {exc}")
        return 1

    InfoFetcher._log(
        f"done — games={result['games']} "
        f"dlcs={result['dlcs']} "
        f"upserted={result['upserted']} "
        f"release_dates_updated={result['release_dates_updated']} "
        f"changenumber={result['changenumber']} "
        f"scanned_to={result['scanned_to']}"
    )

    return 0


if __name__ == "__main__":
    sys.exit(main())
