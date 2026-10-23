#!/usr/bin/env python3
"""Merge Steam Reviews Live ``merged/*.db`` shards into one SQLite file.

Standalone helper for the Hugging Face dataset repo. Requires only the Python
standard library (3.10+).

Example:

    python hf_merge_shards.py -o steam_reviews_all.db --dir merged
"""

from __future__ import annotations

import argparse
import sqlite3
import sys
from pathlib import Path

_TABLES: list[tuple[str, tuple[str, ...], tuple[str, ...]]] = [
    (
        "authors",
        ("steamid",),
        ("steamid", "num_reviews"),
    ),
    ("games", ("appid",), ("appid",)),
    (
        "reviews",
        ("recommendationid",),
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
        ),
    ),
    (
        "hardwares",
        ("recommendationid",),
        (
            "recommendationid",
            "os",
            "cpu_name",
            "adapter_description",
            "system_ram",
            "vram_size",
        ),
    ),
]

_CHUNK = 1000


def _schema_sql() -> str:
    return """
CREATE TABLE IF NOT EXISTS authors (
    steamid TEXT NOT NULL PRIMARY KEY,
    num_reviews INTEGER
);
CREATE TABLE IF NOT EXISTS games (
    appid INTEGER NOT NULL PRIMARY KEY
);
CREATE TABLE IF NOT EXISTS reviews (
    recommendationid TEXT NOT NULL PRIMARY KEY,
    steamid TEXT NOT NULL,
    appid INTEGER NOT NULL,
    playtime_forever INTEGER,
    playtime_last_two_weeks INTEGER,
    playtime_at_review INTEGER,
    last_played INTEGER,
    deck_playtime_at_review INTEGER,
    language TEXT,
    review TEXT,
    timestamp_created INTEGER,
    timestamp_updated INTEGER,
    voted_up INTEGER,
    votes_up INTEGER,
    votes_funny INTEGER,
    weighted_vote_score REAL,
    comment_count INTEGER,
    steam_purchase INTEGER,
    received_for_free INTEGER,
    refunded INTEGER,
    written_during_early_access INTEGER,
    primarily_steam_deck INTEGER,
    developer_response TEXT,
    timestamp_dev_responded INTEGER,
    FOREIGN KEY(steamid) REFERENCES authors(steamid),
    FOREIGN KEY(appid) REFERENCES games(appid)
);
CREATE INDEX IF NOT EXISTS ix_reviews_steamid ON reviews(steamid);
CREATE INDEX IF NOT EXISTS ix_reviews_appid ON reviews(appid);
CREATE TABLE IF NOT EXISTS hardwares (
    recommendationid TEXT NOT NULL PRIMARY KEY,
    os TEXT,
    cpu_name TEXT,
    adapter_description TEXT,
    system_ram TEXT,
    vram_size INTEGER,
    FOREIGN KEY(recommendationid) REFERENCES reviews(recommendationid)
);
"""


def _upsert_sql(table: str, pk: tuple[str, ...], cols: tuple[str, ...]) -> str:
    placeholders = ", ".join("?" for _ in cols)
    col_list = ", ".join(cols)
    conflict = ", ".join(pk)
    updates = ", ".join(f"{c}=excluded.{c}" for c in cols if c not in pk)
    if updates:
        return (
            f"INSERT INTO {table} ({col_list}) VALUES ({placeholders}) "
            f"ON CONFLICT({conflict}) DO UPDATE SET {updates}"
        )
    return (
        f"INSERT INTO {table} ({col_list}) VALUES ({placeholders}) "
        f"ON CONFLICT({conflict}) DO NOTHING"
    )


def _table_exists(con: sqlite3.Connection, name: str) -> bool:
    row = con.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name=? LIMIT 1",
        (name,),
    ).fetchone()
    return row is not None


def _source_columns(con: sqlite3.Connection, table: str) -> set[str]:
    return {r[1] for r in con.execute(f"PRAGMA table_info({table})")}


def merge_shard(dst: sqlite3.Connection, src_path: Path) -> dict[str, int]:
    """Upsert rows; ignore source columns that this schema no longer has."""
    counts: dict[str, int] = {}
    uri = f"file:{src_path.resolve()}?mode=ro"
    src = sqlite3.connect(uri, uri=True)
    try:
        for table, pk, cols in _TABLES:
            if not _table_exists(src, table):
                counts[table] = 0
                continue
            available = _source_columns(src, table)
            use_cols = tuple(c for c in cols if c in available)
            if not use_cols or any(k not in available for k in pk):
                counts[table] = 0
                continue
            col_list = ", ".join(use_cols)
            rows = src.execute(f"SELECT {col_list} FROM {table}")
            sql = _upsert_sql(table, pk, use_cols)
            n = 0
            batch: list[tuple] = []
            for row in rows:
                batch.append(row)
                if len(batch) >= _CHUNK:
                    dst.executemany(sql, batch)
                    n += len(batch)
                    batch.clear()
            if batch:
                dst.executemany(sql, batch)
                n += len(batch)
            counts[table] = n
        dst.commit()
    finally:
        src.close()
    return counts


def collect_inputs(paths: list[Path], directory: Path | None) -> list[Path]:
    files: list[Path] = []
    for p in paths:
        if p.is_dir():
            files.extend(sorted(p.glob("*.db")))
        elif p.is_file():
            files.append(p)
    if directory is not None:
        files.extend(sorted(directory.glob("*.db")))
    seen: set[Path] = set()
    out: list[Path] = []
    for f in sorted(files, key=lambda x: x.name):
        rp = f.resolve()
        if rp in seen:
            continue
        if f.suffix.lower() != ".db":
            continue
        if f.name.endswith(".db.tmp"):
            continue
        seen.add(rp)
        out.append(f)
    return out


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Merge Steam Reviews Live merged/*.db shards into one SQLite DB."
    )
    parser.add_argument("-o", "--output", type=Path, required=True)
    parser.add_argument("--dir", type=Path, default=None)
    parser.add_argument("inputs", nargs="*", type=Path)
    parser.add_argument("--vacuum", action="store_true")
    args = parser.parse_args(argv)

    shards = collect_inputs(list(args.inputs), args.dir)
    if not shards:
        print("error: no .db shards found", file=sys.stderr)
        return 2

    args.output.parent.mkdir(parents=True, exist_ok=True)
    if args.output.exists():
        args.output.unlink()

    dst = sqlite3.connect(args.output)
    try:
        dst.executescript(_schema_sql())
        dst.execute("PRAGMA foreign_keys=OFF")
        dst.execute("PRAGMA journal_mode=WAL")
        dst.execute("PRAGMA synchronous=NORMAL")

        totals = {t: 0 for t, _, _ in _TABLES}
        for i, shard in enumerate(shards, 1):
            print(f"[{i}/{len(shards)}] {shard}", flush=True)
            counts = merge_shard(dst, shard)
            for t, n in counts.items():
                totals[t] = totals.get(t, 0) + n
                print(f"    {t}: {n} rows upserted", flush=True)

        if args.vacuum:
            print("VACUUM...", flush=True)
            dst.execute("VACUUM")

        print("\nDone.", flush=True)
        for t, n in totals.items():
            print(f"  {t}: {n} source rows processed", flush=True)
        print(f"  output: {args.output.resolve()}", flush=True)
    finally:
        dst.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
