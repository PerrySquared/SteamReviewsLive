"""Combine finished batch merge DBs into one SQLite file.

Looks under ``db/merged/*.db`` (skips in-progress ``*.db.tmp``).

Uses SQLAlchemy ORM models + dialect upserts only (no raw table SQL).

Inputs applied in sorted path order; later files win on conflict.

Natural keys (same as the writer)::

  authors     → steamid
  games       → appid
  reviews     → recommendationid
  hardwares   → recommendationid
  reactions   → (recommendationid, reaction_type)

Usage::

    python -m db.combine_merged --base-path . --output all_reviews.db
    python -m db.combine_merged -o out.db a.db b.db
"""

from __future__ import annotations

import argparse
import logging
from collections.abc import Iterable, Sequence
from pathlib import Path
from typing import Any, cast

from sqlalchemy import create_engine, func, select
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.engine import CursorResult, Engine
from sqlalchemy.orm import Session
from tqdm import tqdm

from db.reviews_models import Author, Game, Hardware, Model, Reaction, Review

logger = logging.getLogger(__name__)

# (model, primary key column name(s), columns to copy / update)
_MERGE_MODELS: tuple[tuple[type[Model], str | list[str], tuple[str, ...]], ...] = (
    (
        Author,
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
    (Game, "appid", ("appid",)),
    (
        Review,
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
        Hardware,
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
        Reaction,
        ["recommendationid", "reaction_type"],
        ("recommendationid", "reaction_type", "count"),
    ),
)

_CHUNK = 500


def discover_merged_batches(base_path: Path) -> list[Path]:
    """Finished batch DBs under db/merged (not open *.db.tmp)."""
    root = base_path / "db" / "merged"
    if not root.is_dir():
        return []
    return sorted(p for p in root.glob("*.db") if p.is_file() and not p.name.endswith(".tmp"))


def discover_fragments(
    base_path: Path,
    *,
    appids: set[int] | None = None,
) -> list[Path]:
    """Alias for discover_merged_batches (appids ignored)."""
    return discover_merged_batches(base_path)


def _create_empty_output(path: Path) -> None:
    if path.exists():
        path.unlink()
    path.parent.mkdir(parents=True, exist_ok=True)
    engine = create_engine(f"sqlite:///{path}")
    Model.metadata.create_all(engine)
    engine.dispose()


def _engine_for(path: Path) -> Engine:
    return create_engine(f"sqlite:///{path.resolve()}")


def _fragment_review_count(path: Path) -> int:
    try:
        eng = _engine_for(path)
        with Session(eng) as session:
            n = session.scalar(select(func.count()).select_from(Review))
        eng.dispose()

        return int(n or 0)

    except Exception:
        return 0


def plan_fragments(paths: Sequence[Path]) -> list[tuple[Path, int, int]]:
    planned: list[tuple[Path, int, int]] = []
    for path in paths:
        n = _fragment_review_count(path)
        try:
            size = path.stat().st_size
        except OSError:
            size = 0
        planned.append((path, n, size))
    return planned


def _row_to_dict(obj: Model, columns: tuple[str, ...]) -> dict[str, Any]:
    return {c: getattr(obj, c) for c in columns}


def _upsert_chunk(
    session: Session,
    model: type[Model],
    pk: str | list[str],
    columns: tuple[str, ...],
    rows: list[dict[str, Any]],
) -> int:
    if not rows:
        return 0

    key_cols = [pk] if isinstance(pk, str) else list(pk)
    key_set = set(key_cols)
    stmt = sqlite_insert(model).values(rows)
    update_values = {c: getattr(stmt.excluded, c) for c in columns if c not in key_set}

    if update_values:
        stmt = stmt.on_conflict_do_update(index_elements=key_cols, set_=update_values)
    else:
        stmt = stmt.on_conflict_do_nothing(index_elements=key_cols)

    result = cast(CursorResult[Any], session.execute(stmt))

    return int(result.rowcount or 0)


def _merge_one_file(
    dest_session: Session,
    src_path: Path,
) -> dict[str, int]:
    """Copy all tables from src into dest via SQLAlchemy upserts."""
    counts: dict[str, int] = {
        "authors": 0,
        "games": 0,
        "reviews": 0,
        "hardwares": 0,
        "reactions": 0,
    }

    src_eng = _engine_for(src_path)
    try:
        with Session(src_eng) as src_session:
            for model, pk, columns in _MERGE_MODELS:
                table = model.__tablename__
                # stream in chunks
                offset = 0

                while True:
                    rows_orm = src_session.scalars(select(model).offset(offset).limit(_CHUNK)).all()

                    if not rows_orm:
                        break

                    payload = [_row_to_dict(r, columns) for r in rows_orm]
                    n = _upsert_chunk(dest_session, model, pk, columns, payload)
                    counts[table] = counts.get(table, 0) + max(n, 0)
                    offset += len(rows_orm)
                    if len(rows_orm) < _CHUNK:
                        break

            dest_session.commit()

    finally:
        src_eng.dispose()

    return counts


def merge_fragments(
    fragment_paths: Iterable[Path],
    output_path: Path,
    *,
    replace_output: bool = True,
    show_progress: bool = True,
) -> dict[str, int]:
    """Merge batch files into ``output_path`` using SQLAlchemy upserts."""
    paths = list(fragment_paths)
    if not paths:
        raise FileNotFoundError("no batch databases found to merge")

    if show_progress:
        logger.info("scanning batch files for progress totals")
    planned = plan_fragments(paths)
    total_reviews = sum(n for _, n, _ in planned)
    total_bytes = sum(sz for _, _, sz in planned)

    if replace_output or not output_path.exists():
        _create_empty_output(output_path)

    engine = _engine_for(output_path)

    stats: dict[str, int] = {
        "fragments": 0,
        "authors": 0,
        "games": 0,
        "reviews": 0,
        "hardwares": 0,
        "reactions": 0,
        "input_reviews": total_reviews,
        "input_bytes": total_bytes,
    }

    bar_total = total_reviews if total_reviews > 0 else len(planned)
    bar = tqdm(
        total=bar_total,
        unit="rev",
        unit_scale=True,
        dynamic_ncols=True,
        disable=not show_progress,
        desc="merge",
        bar_format=("{l_bar}{bar}| {n_fmt}/{total_fmt} reviews [{elapsed}<{remaining}, {rate_fmt}] {postfix}"),
    )
    try:
        with Session(engine) as dest_session:
            for frag_path, n_reviews, size_bytes in planned:
                counts = _merge_one_file(dest_session, frag_path)
                stats["fragments"] += 1

                for table, n in counts.items():
                    stats[table] = stats.get(table, 0) + n

                step = n_reviews if total_reviews > 0 else 1

                bar.set_postfix_str(
                    f"{frag_path.name} ({size_bytes / (1024 * 1024):.1f} MiB)",
                    refresh=False,
                )

                bar.update(step)

    finally:
        bar.close()
        engine.dispose()

    return stats


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description=(
            "Combine db/merged/*.db batch files into one SQLite DB (or explicit paths). Later files win on conflict."
        ),
    )
    parser.add_argument(
        "--base-path",
        type=Path,
        default=Path("."),
        help="Project root containing db/merged/ (default: .)",
    )
    parser.add_argument(
        "--output",
        "-o",
        type=Path,
        required=True,
        help="Destination combined database path",
    )
    parser.add_argument(
        "inputs",
        nargs="*",
        type=Path,
        help="Optional explicit .db paths (default: all under db/merged/)",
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

    if args.inputs:
        fragments = [p.resolve() for p in args.inputs]
    else:
        fragments = discover_merged_batches(base)

    if not fragments:
        logger.error("no merged batch files under %s", base / "db" / "merged")
        return 1

    logger.info("combining %s batch file(s)", len(fragments))

    stats = merge_fragments(
        fragments,
        output,
        replace_output=not args.keep_output,
    )

    logger.info(
        "done: batches=%s input_reviews=%s changes reviews=%s -> %s",
        stats["fragments"],
        stats.get("input_reviews", 0),
        stats.get("reviews", 0),
        output,
    )

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
