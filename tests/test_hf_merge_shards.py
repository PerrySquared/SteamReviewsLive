from __future__ import annotations

import sqlite3
import subprocess
import sys
from pathlib import Path

from sqlalchemy import create_engine, insert

from db.reviews_models import Author, Game, Hardware, Model, Review
from tools.hf_merge_shards import main


def _create_shard(
    path: Path,
    *,
    authors: list[dict] | None = None,
    games: list[dict] | None = None,
    reviews: list[dict] | None = None,
    hardwares: list[dict] | None = None,
) -> None:
    engine = create_engine(f"sqlite:///{path}")
    try:
        Model.metadata.create_all(engine)
        with engine.begin() as connection:
            for model, rows in (
                (Author, authors or []),
                (Game, games or []),
                (Review, reviews or []),
                (Hardware, hardwares or []),
            ):
                if rows:
                    nullable = {column.name: None for column in model.__table__.columns if column.nullable}
                    connection.execute(
                        insert(model),
                        [{**nullable, **row} for row in rows],
                    )
    finally:
        engine.dispose()


def _review(recommendationid: str, **values: object) -> dict:
    return {
        "recommendationid": recommendationid,
        "steamid": "76561198000000000",
        "appid": 440,
        "voted_up": True,
        **values,
    }


def _assert_tables_match_models(source_path: Path, merged_path: Path) -> None:
    with sqlite3.connect(source_path) as source, sqlite3.connect(merged_path) as merged:
        for model in (Author, Game, Review, Hardware):
            table = model.__tablename__
            columns = [column.name for column in model.__table__.columns]
            primary_keys = [column.name for column in model.__table__.primary_key]
            selected_columns = ", ".join(columns)
            order_by = ", ".join(primary_keys)
            query = f"SELECT {selected_columns} FROM {table} ORDER BY {order_by}"
            assert merged.execute(query).fetchall() == source.execute(query).fetchall()


def test_merge_schema_nullability_and_all_model_columns(tmp_path: Path) -> None:
    shard = tmp_path / "source.db"
    output = tmp_path / "nested" / "merged.db"
    _create_shard(
        shard,
        authors=[
            {"steamid": "76561198000000000", "num_reviews": None},
            {"steamid": "76561198000000001", "num_reviews": 17},
        ],
        games=[{"appid": 440}],
        reviews=[
            _review(
                "all-values",
                playtime_forever=123,
                playtime_last_two_weeks=45,
                playtime_at_review=67,
                last_played=4_000_000_000,
                deck_playtime_at_review=8,
                language="en",
                review="Unicode \N{SNOWMAN} and punctuation: ' ? #",
                timestamp_created=1_700_000_000,
                timestamp_updated=1_700_000_001,
                voted_up=False,
                votes_up=2,
                votes_funny=3,
                weighted_vote_score=0.75,
                comment_count=4,
                steam_purchase=True,
                received_for_free=False,
                refunded=True,
                written_during_early_access=False,
                primarily_steam_deck=True,
                developer_response="Thanks!",
                timestamp_dev_responded=1_700_000_002,
            ),
            _review("all-null-optionals", voted_up=True),
            _review("no-hardware", voted_up=False),
        ],
        hardwares=[
            {
                "recommendationid": "all-values",
                "os": "Windows",
                "cpu_name": "CPU",
                "adapter_description": "GPU",
                "system_ram": "31831",
                "vram_size": 8192,
            },
            {"recommendationid": "all-null-optionals"},
        ],
    )

    assert main(["--output", str(output), str(shard)]) == 0
    _assert_tables_match_models(shard, output)

    with sqlite3.connect(output) as merged:
        assert merged.execute("SELECT steamid, num_reviews FROM authors ORDER BY steamid").fetchall() == [
            ("76561198000000000", None),
            ("76561198000000001", 17),
        ]
        assert merged.execute(
            "SELECT recommendationid, voted_up, playtime_forever, last_played, language, review, "
            "weighted_vote_score, steam_purchase, received_for_free, developer_response "
            "FROM reviews ORDER BY recommendationid"
        ).fetchall() == [
            ("all-null-optionals", 1, None, None, None, None, None, None, None, None),
            (
                "all-values",
                0,
                123,
                4_000_000_000,
                "en",
                "Unicode \N{SNOWMAN} and punctuation: ' ? #",
                0.75,
                1,
                0,
                "Thanks!",
            ),
            ("no-hardware", 0, None, None, None, None, None, None, None, None),
        ]
        assert merged.execute(
            "SELECT recommendationid, os, cpu_name, adapter_description, system_ram, vram_size "
            "FROM hardwares ORDER BY recommendationid"
        ).fetchall() == [
            ("all-null-optionals", None, None, None, None, None),
            ("all-values", "Windows", "CPU", "GPU", "31831", 8192),
        ]


def test_merge_later_shard_wins_on_primary_key_conflicts(tmp_path: Path) -> None:
    first = tmp_path / "a.db"
    second = tmp_path / "b.db"
    output = tmp_path / "merged.db"
    _create_shard(
        first,
        authors=[{"steamid": "76561198000000000", "num_reviews": 10}],
        games=[{"appid": 440}],
        reviews=[_review("same", review="first", votes_up=1)],
        hardwares=[{"recommendationid": "same", "os": "first"}],
    )
    _create_shard(
        second,
        authors=[{"steamid": "76561198000000000", "num_reviews": None}],
        games=[{"appid": 440}],
        reviews=[_review("same", review=None, votes_up=None, voted_up=False)],
        hardwares=[{"recommendationid": "same", "os": None}],
    )

    assert main(["--output", str(output), str(second), str(first)]) == 0

    with sqlite3.connect(output) as merged:
        assert merged.execute("SELECT num_reviews FROM authors").fetchone() == (None,)
        assert merged.execute("SELECT COUNT(*) FROM games").fetchone() == (1,)
        assert merged.execute("SELECT review, votes_up, voted_up FROM reviews").fetchone() == (None, None, 0)
        assert merged.execute("SELECT os FROM hardwares").fetchone() == (None,)


def test_cli_merges_two_shards_to_expected_database(tmp_path: Path) -> None:
    first = tmp_path / "a.db"
    second = tmp_path / "b.db"
    output = tmp_path / "merged.db"
    _create_shard(
        first,
        authors=[
            {"steamid": "76561198000000000", "num_reviews": 10},
            {"steamid": "76561198000000001", "num_reviews": None},
        ],
        games=[{"appid": 440}, {"appid": 570}],
        reviews=[
            _review("review-1", review="old value", votes_up=1),
            _review(
                "review-2",
                steamid="76561198000000001",
                appid=570,
                voted_up=False,
                review="preserved value",
            ),
        ],
        hardwares=[{"recommendationid": "review-1", "os": "Windows"}],
    )
    _create_shard(
        second,
        authors=[
            {"steamid": "76561198000000000", "num_reviews": 20},
            {"steamid": "76561198000000002", "num_reviews": 7},
        ],
        games=[{"appid": 730}],
        reviews=[
            _review(
                "review-1",
                steamid="76561198000000002",
                appid=730,
                review="updated value",
                votes_up=7,
                voted_up=False,
            ),
            _review(
                "review-3",
                steamid="76561198000000002",
                appid=730,
                review="new value",
            ),
        ],
        hardwares=[
            {"recommendationid": "review-1", "os": "Linux"},
            {"recommendationid": "review-3", "os": "Linux"},
        ],
    )

    script = Path(__file__).parents[1] / "tools" / "hf_merge_shards.py"
    result = subprocess.run(
        [
            sys.executable,
            str(script),
            "--output",
            str(output),
            str(second),
            str(first),
        ],
        capture_output=True,
        text=True,
        check=False,
    )

    assert result.returncode == 0, result.stderr
    for table, count in (("authors", 4), ("games", 3), ("reviews", 4), ("hardwares", 3)):
        assert f"{table}: {count} source rows processed" in result.stdout

    with sqlite3.connect(output) as merged:
        assert merged.execute("SELECT steamid, num_reviews FROM authors ORDER BY steamid").fetchall() == [
            ("76561198000000000", 20),
            ("76561198000000001", None),
            ("76561198000000002", 7),
        ]
        assert merged.execute("SELECT appid FROM games ORDER BY appid").fetchall() == [
            (440,),
            (570,),
            (730,),
        ]
        assert merged.execute(
            "SELECT recommendationid, steamid, appid, review, voted_up, votes_up FROM reviews ORDER BY recommendationid"
        ).fetchall() == [
            ("review-1", "76561198000000002", 730, "updated value", 0, 7),
            ("review-2", "76561198000000001", 570, "preserved value", 0, None),
            ("review-3", "76561198000000002", 730, "new value", 1, None),
        ]
        assert merged.execute("SELECT recommendationid, os FROM hardwares ORDER BY recommendationid").fetchall() == [
            ("review-1", "Linux"),
            ("review-3", "Linux"),
        ]


def test_merge_crosses_insert_chunk_boundary(tmp_path: Path) -> None:
    shard = tmp_path / "large.db"
    output = tmp_path / "merged.db"
    _create_shard(
        shard,
        authors=[{"steamid": "76561198000000000", "num_reviews": None}],
        games=[{"appid": 440}],
        reviews=[_review(f"review-{index}", voted_up=index % 2 == 0) for index in range(1001)],
    )

    assert main(["--output", str(output), str(shard)]) == 0

    with sqlite3.connect(output) as merged:
        assert merged.execute("SELECT COUNT(*) FROM reviews").fetchone() == (1001,)
        assert merged.execute("SELECT voted_up FROM reviews WHERE recommendationid = 'review-1000'").fetchone() == (1,)
