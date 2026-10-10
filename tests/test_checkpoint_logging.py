from __future__ import annotations

import logging
from pathlib import Path

from pipeline.checkpoint import read_checkpoint, write_checkpoint
from runlog.config import finalize_logging, setup_logging
from tests.helpers import empty_checkpoint, local_completed, workspace


def test_checkpoint_accumulate(tmp: Path) -> None:
    base = workspace(tmp / "ck")

    empty_checkpoint(base)
    write_checkpoint(1, base, min_priority=0)
    write_checkpoint(2, base, min_priority=0)

    assert local_completed(base) == {1, 2}


def test_min_priority_change_keeps_completed(tmp: Path) -> None:
    base = workspace(tmp / "ck2")

    empty_checkpoint(base)
    write_checkpoint(1, base, min_priority=0)

    ck = read_checkpoint(base, min_priority=0.5)
    assert ck["completed_appids"] == [1]
    assert ck["min_priority"] == "0.5"


def test_logging_clean_unclean(tmp: Path) -> None:
    path = setup_logging("INFO", base_path=tmp, force=True)

    assert path is not None

    logging.getLogger("t").info("i")
    logging.getLogger("t").warning("w")

    finalize_logging(clean=False)

    text = path.read_text()
    assert "w" in text and "i" not in text
    path2 = setup_logging("INFO", base_path=tmp, force=True)
    assert path2 is not None

    logging.getLogger("t").info("x")

    finalize_logging(clean=True)

    assert not path2.is_file()
