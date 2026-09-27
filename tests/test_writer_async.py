"""Writer open-batch behavior (async)"""

from __future__ import annotations

import asyncio
from pathlib import Path

from db.open_batch import appids_in_open_batch, open_batch_path
from db.writer import Writer
from tests.helpers import count_reviews, seed_info, workspace


def _page(appid: int, n: int, prefix: str) -> list[dict]:
    out = []
    for i in range(n):
        out.append(
            {
                "recommendationid": f"{prefix}_{i}",
                "appid": appid,
                "voted_up": True,
                "language": "english",
                "review": f"r{i}",
                "timestamp_created": 1000 + i,
                "timestamp_updated": 1000 + i,
                "author": {"steamid": f"7{appid:06d}{i:010d}"[:17], "personaname": "u"},
            }
        )
    return out


async def _run(tmp: Path) -> None:
    base = workspace(tmp / "w")
    seed_info(base, [10, 11])

    async with Writer(10, base) as w:
        await w.write_to_reviews_db(_page(10, 3, "w10"))

    op = open_batch_path(base)
    assert op is not None
    assert count_reviews(op) == 3
    # untrusted path: exception deletes app rows
    try:
        async with Writer(11, base) as w:
            await w.write_to_reviews_db(_page(11, 2, "w11"))
            raise RuntimeError("boom")
    except RuntimeError:
        pass

    assert 11 not in appids_in_open_batch(base)
    op = open_batch_path(base)
    assert op is not None
    assert count_reviews(op) == 3


def test_writer_commit_and_rollback(tmp: Path) -> None:
    asyncio.run(_run(tmp))
