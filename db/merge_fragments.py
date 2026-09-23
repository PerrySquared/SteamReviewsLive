"""Merge per-app review fragment SQLite files into one database.

Fragments live under ``<base>/db/apps/<appid>/<YYYYMMDDTHHMMSSZ>.db``.

Work is done inside SQLite via ``ATTACH`` + set-based
``INSERT OR IGNORE`` / ``UPDATE … FROM`` (no per-row Python loop).
Fragments are applied in sorted path order; later files win on conflict.

Natural keys (same as the writer)::

  authors     → steamid
  games       → appid
  reviews     → recommendationid
  hardwares   → recommendationid
  reactions   → (recommendationid, reaction_type)   # id is not copied

Usage::

    python -m db.merge_fragments --base-path . --output merged_reviews.db
    python -m db.merge_fragments --base-path . -o out.db --appids 730,570
"""

from __future__ import annotations

import argparse
import logging
import sqlite3
from collections.abc import Iterable, Sequence
from pathlib import Path

from tqdm import tqdm

from db.reviews_models import Model

logger = logging.getLogger(__name__)

# Table, conflict target, columns copied from the attached DB.
# reactions omits autoincrement ``id``.
_MERGE_TABLES: tuple[tuple[str, str, tuple[str, ...]], ...] = (
    (
        "authors",
        "steamid",
        (
            "steamid",
            "personaname",
            "profile_url",
            "avatar",
            "num_games_owned",
            "num_reviews",
        ),
    ),
    ("games", "appid", ("appid",)),
    (
        "reviews",
        "recommendationid",
        (
            "recommendationid",
            "steamid",
            "appid",
            "playtime_forever",
            "playtime_last_two_weeks",
            "playtime_at_review",
            "last_played",
            "deck_playtime_at_review",
            "language",
            "review",
            "timestamp_created",
            "timestamp_updated",
            "voted_up",
            "votes_up",
            "votes_funny",
            "weighted_vote_score",
            "comment_count",
            "steam_purchase",
            "received_for_free",
            "refunded",
            "written_during_early_access",
            "primarily_steam_deck",
            "developer_response",
            "timestamp_dev_responded",
            "app_release_date",
        ),
    ),
    (
        "hardwares",
        "recommendationid",
        (
            "recommendationid",
            "manufacturer",
            "model",
            "dx_video_card",
            "dx_vendorid",
            "dx_deviceid",
            "num_gpu",
            "system_ram",
            "os",
            "cpu_vendor",
            "cpu_name",
            "gaming_device_type",
            "dx_driver_version",
            "adapter_description",
            "driver_version",
            "driver_date",
            "vram_size",
            "screen_width",
            "screen_height",
        ),
    ),
    (
        "reactions",
        "recommendationid, reaction_type",
        ("recommendationid", "reaction_type", "count"),
    ),
)


def discover_fragments(
    base_path: Path,
    *,
    appids: set[int] | None = None,
) -> list[Path]:
    """Return fragment paths under db/apps, sorted so later files win on upsert."""
    apps_root = base_path / "db" / "apps"
    if not apps_root.is_dir():
        return []

    paths: list[Path] = []
    for app_dir in sorted(apps_root.iterdir()):
        if not app_dir.is_dir() or not app_dir.name.isdigit():
            continue

        if appids is not None and int(app_dir.name) not in appids:
            continue

        for path in sorted(app_dir.glob("*.db")):
            if path.name.endswith(".tmp"):
                continue

            paths.append(path)

    return paths


def _create_empty_output(path: Path) -> None:
    """Create schema via SQLAlchemy metadata, then close (merge uses sqlite3)."""
    from sqlalchemy import create_engine

    if path.exists():
        path.unlink()
    path.parent.mkdir(parents=True, exist_ok=True)
    engine = create_engine(f"sqlite:///{path}")
    Model.metadata.create_all(engine)
    engine.dispose()


def _fragment_review_count(path: Path) -> int:
    """Return ``COUNT(*)`` from the fragment's reviews table (0 if missing)."""
    try:
        with sqlite3.connect(f"file:{path.resolve()}?mode=ro", uri=True) as con:
            row = con.execute(
                "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='reviews'"
            ).fetchone()
            if not row or row[0] == 0:
                return 0
            return int(con.execute("SELECT COUNT(*) FROM reviews").fetchone()[0])

    except sqlite3.Error:
        return 0


def plan_fragments(paths: Sequence[Path]) -> list[tuple[Path, int, int]]:
    """Return ``(path, review_count, size_bytes)`` for progress / ETA."""
    planned: list[tuple[Path, int, int]] = []
    for path in paths:
        n = _fragment_review_count(path)
        try:
            size = path.stat().st_size
        except OSError:
            size = 0

        planned.append((path, n, size))

    return planned


def _merge_attached(
    conn: sqlite3.Connection,
    frag_path: Path,
    schema_name: str = "frag",
) -> dict[str, int]:
    """ATTACH one fragment and upsert each table set-wise.

    SQLite rejects ``INSERT … SELECT … ON CONFLICT … DO UPDATE`` when the
    SELECT reads an attached database (syntax error near DO). Use the
    equivalent two-step form that stays set-based:

      INSERT OR IGNORE  — insert rows whose conflict keys are new
      UPDATE … FROM     — overwrite non-key columns for keys already present

    Later fragments still win because UPDATE runs after IGNORE on each file.
    """
    safe = str(frag_path.resolve()).replace("'", "''")
    conn.execute(f"ATTACH DATABASE '{safe}' AS {schema_name}")
    counts: dict[str, int] = {}
    try:
        for table, conflict, columns in _MERGE_TABLES:
            col_list = ", ".join(columns)
            key_parts = [p.strip() for p in conflict.split(",")]
            non_keys = [c for c in columns if c not in set(key_parts)]

            before = conn.total_changes

            # New keys only (conflicts skipped).
            conn.execute(
                f"INSERT OR IGNORE INTO {table} ({col_list}) "
                f"SELECT {col_list} FROM {schema_name}.{table}"
            )

            # Existing keys: copy non-key columns from the fragment.
            # Alias both sides so attached vs main table names do not clash.
            if non_keys:
                set_clause = ", ".join(f"{c} = src.{c}" for c in non_keys)
                join_on = " AND ".join(f"dst.{k} = src.{k}" for k in key_parts)
                conn.execute(
                    f"UPDATE {table} AS dst SET {set_clause} "
                    f"FROM {schema_name}.{table} AS src "
                    f"WHERE {join_on}"
                )

            counts[table] = conn.total_changes - before
        conn.commit()

    except Exception:
        conn.rollback()
        raise

    finally:
        try:
            conn.execute(f"DETACH DATABASE {schema_name}")
        except sqlite3.Error:
            pass

    return counts


def merge_fragments(
    fragment_paths: Iterable[Path],
    output_path: Path,
    *,
    replace_output: bool = True,
    show_progress: bool = True,
) -> dict[str, int]:
    """Merge fragments into ``output_path`` using SQLite ATTACH + set-based upserts."""
    paths = list(fragment_paths)
    if not paths:
        raise FileNotFoundError("no fragment databases found to merge")

    if show_progress:
        logger.info("scanning fragments for progress totals")
    planned = plan_fragments(paths)
    total_reviews = sum(n for _, n, _ in planned)
    total_bytes = sum(sz for _, _, sz in planned)

    if replace_output or not output_path.exists():
        _create_empty_output(output_path)

    conn = sqlite3.connect(output_path)
    conn.execute("PRAGMA foreign_keys=ON")
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA synchronous=NORMAL")

    stats = {
        "fragments": 0,
        "authors": 0,
        "games": 0,
        "reviews": 0,
        "hardwares": 0,
        "reactions": 0,
        "input_reviews": total_reviews,
        "input_bytes": total_bytes,
    }

    # Progress unit = review rows in each fragment (proxy for work).
    # tqdm ETA uses observed rate after the first updates.
    bar_total = total_reviews if total_reviews > 0 else len(planned)
    bar = tqdm(
        total=bar_total,
        unit="rev",
        unit_scale=True,
        dynamic_ncols=True,
        disable=not show_progress,
        desc="merge",
        bar_format=(
            "{l_bar}{bar}| {n_fmt}/{total_fmt} reviews "
            "[{elapsed}<{remaining}, {rate_fmt}] {postfix}"
        ),
    )
    try:
        for frag_path, n_reviews, size_bytes in planned:
            counts = _merge_attached(conn, frag_path)
            stats["fragments"] += 1
            for table, n in counts.items():
                stats[table] = stats.get(table, 0) + n

            step = n_reviews if total_reviews > 0 else 1
            bar.set_postfix_str(
                f"{frag_path.parent.name}/{frag_path.name} "
                f"({size_bytes / (1024 * 1024):.1f} MiB)",
                refresh=False,
            )
            bar.update(step)

    finally:
        bar.close()
        conn.close()

    return stats


def _parse_appids(raw: str | None) -> set[int] | None:
    if raw is None or not raw.strip():
        return None

    out: set[int] = set()

    for part in raw.split(","):
        part = part.strip()
        if part:
            out.add(int(part))

    return out or None


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description=(
            "Merge db/apps/<appid>/*.db review fragments into one SQLite file "
            "(ATTACH + INSERT SELECT ON CONFLICT; later fragment wins)."
        ),
    )
    parser.add_argument(
        "--base-path",
        type=Path,
        default=Path("."),
        help="Project root that contains db/apps/ (default: .)",
    )
    parser.add_argument(
        "--output",
        "-o",
        type=Path,
        required=True,
        help="Destination merged database path",
    )
    parser.add_argument(
        "--appids",
        type=str,
        default=None,
        help="Optional comma-separated appid filter (default: all under db/apps)",
    )
    parser.add_argument(
        "--keep-output",
        action="store_true",
        help="Upsert into an existing --output instead of recreating it",
    )
    args = parser.parse_args(argv)
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )

    base = args.base_path.resolve()
    output = args.output.resolve()
    appids = _parse_appids(args.appids)

    fragments = discover_fragments(base, appids=appids)
    if not fragments:
        logger.error("no fragments under %s", base / "db" / "apps")
        return 1

    logger.info("found %s fragment(s) under %s", len(fragments), base / "db" / "apps")

    stats = merge_fragments(
        fragments,
        output,
        replace_output=not args.keep_output,
    )

    input_rev = stats.get("input_reviews", 0)
    input_mib = stats.get("input_bytes", 0) / (1024 * 1024)

    logger.info(
        "done: fragments=%s input_reviews=%s input_MiB=%.1f "
        "changes authors=%s games=%s reviews=%s hardwares=%s reactions=%s -> %s",
        stats["fragments"],
        input_rev,
        input_mib,
        stats.get("authors", 0),
        stats.get("games", 0),
        stats.get("reviews", 0),
        stats.get("hardwares", 0),
        stats.get("reactions", 0),
        output,
    )

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
