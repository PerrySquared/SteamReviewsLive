"""Fetch Steam games + DLC via anonymous PICS and store in SQLite.

Uses the same keyless Steam-client protocol (PICS) as steamcmd / the
Austrum-lab/steam-appdb project. No account, no Web API key.

Incremental updates rely on the PICS changenumber stored in the DB so only
changed apps are re-probed after the initial bootstrap scan.
"""

from __future__ import annotations

import argparse
import sys
import time
from pathlib import Path

from steam.client import SteamClient
from steam.enums import EResult

from .info_db import (
    count_apps,
    get_meta,
    get_session_factory,
    make_engine,
    upsert_apps,
    vacuum,
)

# Only these product types are kept.
KEEP_TYPES = {"game", "dlc"}

# 5000 ids per PICS call is efficient; short pause for politeness.
BATCH = 5000
BATCH_PAUSE = 0.5
CHECKPOINT = 100_000
_DEFAULT_DB = Path(__file__).resolve().parent / "steam_apps_info.db"


def _log(msg: str) -> None:
    print(msg, file=sys.stderr, flush=True)


def login_anonymous(client: SteamClient, max_attempts: int = 5) -> bool:
    for attempt in range(1, max_attempts + 1):
        if client.anonymous_login() == EResult.OK:
            return True
        _log(f"anonymous login failed (attempt {attempt}), retrying…")
        time.sleep(5 * attempt)
    return False


def probe(
    client: SteamClient,
    ids: list[int],
) -> list[dict]:
    """Fetch product info for the given appids. Returns list of
    {appid, name, type} for apps that have a name and are game or dlc.
    """
    found: list[dict] = []
    for i in range(0, len(ids), BATCH):
        chunk = ids[i : i + BATCH]
        info = client.get_product_info(apps=chunk) or {}
        for appid_str, data in (info.get("apps") or {}).items():
            common = data.get("common") or {}
            name = common.get("name")

            if not name:
                continue
            app_type = (common.get("type") or "unknown").lower()

            if app_type not in KEEP_TYPES:
                continue
            found.append(
                {
                    "appid": int(appid_str),
                    "name": name,
                    "type": app_type,
                }
            )

        done = min(i + BATCH, len(ids))
        if done % 100_000 < BATCH or done == len(ids):
            _log(
                f"  probed {done}/{len(ids)} ids, collected {len(found)} game/dlc so far"
            )
        time.sleep(BATCH_PAUSE)
    return found


def update(
    db_path: str | Path | None = None,
    *,
    scan_to: str | int | None = None,
    scan_from: int | None = None,
    vacuum_after: bool = False,
) -> dict:
    """Update the SQLite database with current Steam games + DLC.

    Parameters
    ----------
    db_path:
        Path to the SQLite file (created if missing).
    scan_to:
        Bootstrap / backfill. ``"auto"`` scans until ~200k consecutive empty
        ids. An integer sets a hard ceiling. ``None`` / ``0`` skips the scan
        and only does the incremental changes feed (or sets baseline on first
        run).
    scan_from:
        Override the start of a scan (default: continue after last scanned_to).
    vacuum_after:
        Run SQLite VACUUM when finished.

    Returns
    -------
    dict with keys: changenumber, scanned_to, games, dlcs, upserted
    """
    db_path = Path(db_path) if db_path is not None else _DEFAULT_DB

    engine = make_engine(db_path)
    Session = get_session_factory(engine)

    client = SteamClient()
    if not login_anonymous(client):
        raise RuntimeError("anonymous Steam login failed after retries")

    upserted = 0
    try:
        with Session() as session:
            meta = get_meta(session)

            # --- incremental pass via PICS changes feed ---
            if meta.changenumber:
                changes = client.get_changes_since(
                    meta.changenumber, app_changes=True, package_changes=False
                )
                changed_ids = [c.appid for c in (changes.app_changes or [])]

                if getattr(changes, "force_full_app_update", False):
                    _log(
                        "warning: changenumber too old, PICS demands a full "
                        "update — re-run with scan_to to rebuild"
                    )

                _log(
                    f"incremental: {len(changed_ids)} changed apps since "
                    f"changenumber {meta.changenumber}"
                )

                if changed_ids:
                    entries = probe(client, changed_ids)
                    upserted += upsert_apps(session, entries)

                meta.changenumber = changes.current_change_number
                session.commit()
            else:
                # First run: capture baseline changenumber before any scan so
                # nothing is missed between scan and the next incremental run.
                baseline = client.get_changes_since(
                    1, app_changes=True, package_changes=False
                ).current_change_number
                meta.changenumber = baseline
                session.commit()
                _log(f"baseline changenumber set to {baseline}")

            # --- optional full id-space scan (bootstrap) ---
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
                    entries = probe(client, ids)
                    n = upsert_apps(session, entries)
                    upserted += n
                    meta.scanned_to = max(meta.scanned_to, chunk_end)
                    session.commit()

                    _log(
                        f"checkpoint: scanned to {chunk_end} "
                        f"({len(entries)} game/dlc in this chunk, {n} upserted)"
                    )

                    if auto:
                        empty_streak = empty_streak + 1 if len(entries) == 0 else 0
                        if empty_streak >= 2:
                            _log("id space exhausted, stopping scan")
                            break

            games = count_apps(session, "game")
            dlcs = count_apps(session, "dlc")
            result = {
                "changenumber": meta.changenumber,
                "scanned_to": meta.scanned_to,
                "games": games,
                "dlcs": dlcs,
                "upserted": upserted,
            }
    finally:
        client.logout()

    if vacuum_after:
        vacuum(engine)

    return result


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Fetch Steam games + DLC into a SQLite database (anonymous PICS)."
    )
    parser.add_argument(
        "--db",
        type=Path,
        default=None,
        help="SQLite database path (default: steam_apps_info.db)",
    )
    parser.add_argument(
        "--scan-to",
        default=None,
        help="Bootstrap/backfill: 'auto' or an integer ceiling. Omit for incremental only.",
    )
    parser.add_argument(
        "--scan-from",
        type=int,
        default=None,
        help="Override scan start (default: continue after last scanned_to)",
    )
    parser.add_argument(
        "--vacuum",
        action="store_true",
        help="Run SQLite VACUUM after update",
    )
    args = parser.parse_args(argv)

    try:
        result = update(
            db_path=args.db,
            scan_to=args.scan_to,
            scan_from=args.scan_from,
            vacuum_after=args.vacuum,
        )
    except Exception as exc:
        _log(f"error: {exc}")
        return 1

    _log(
        f"done — games={result['games']} dlcs={result['dlcs']} "
        f"upserted={result['upserted']} "
        f"changenumber={result['changenumber']} scanned_to={result['scanned_to']}"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
