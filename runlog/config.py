"""project-wide logging setup (package ``runlog`` at the project root)

call ``setup_logging`` once from CLI (or any entrypoint). modules use
``logging.getLogger(__name__)``. ``runlog.events`` uses the same root handlers
(one stderr stream + one run log file)

run log lifecycle:
  - during the run: all levels that pass the configured threshold go to the file
  - after a clean finish (pipeline drained, no serious issues): delete the file
  - after interrupt / budget stop / errors: keep only WARNING+ lines
"""

from __future__ import annotations

import logging
import re
import sys
from datetime import UTC, datetime
from pathlib import Path
from typing import TextIO

DEFAULT_FORMAT = "%(asctime)s %(levelname)s [%(name)s] %(message)s"
DEFAULT_DATEFMT = "%Y-%m-%d %H:%M:%S"

_QUIET_LOGGERS = (
    "httpx",
    "httpcore",
    "urllib3",
    "huggingface_hub",
    "filelock",
    "asyncio",
    "aiosqlite",
    "sqlalchemy",
    "sqlalchemy.engine",
    "sqlalchemy.pool",
)

# levels treated as "critical information" when trimming an unclean run log
_CRITICAL_LEVELS = frozenset({"WARNING", "ERROR", "CRITICAL"})
_LEVEL_IN_LINE = re.compile(r"\b(DEBUG|INFO|WARNING|ERROR|CRITICAL)\b")

_run_log_path: Path | None = None
_run_file_handler: logging.Handler | None = None


def setup_logging(
    level: int | str = logging.INFO,
    *,
    stream: TextIO | None = None,
    base_path: str | Path | None = None,
    force: bool = False,
) -> Path | None:
    """configure root logging: stderr + optional single run log file

    returns the run log path when ``base_path`` is set, else None
    """
    global _run_log_path, _run_file_handler

    if isinstance(level, str):
        level = logging.getLevelNamesMapping()[level.upper()]

    root = logging.getLogger()
    if force or not root.handlers:
        logging.basicConfig(
            level=level,
            format=DEFAULT_FORMAT,
            datefmt=DEFAULT_DATEFMT,
            stream=stream or sys.stderr,
            force=force,
        )
    else:
        root.setLevel(level)

    for name in _QUIET_LOGGERS:
        logging.getLogger(name).setLevel(max(level, logging.WARNING))

    # replace previous run file handler if re-setup
    if _run_file_handler is not None:
        root.removeHandler(_run_file_handler)
        _run_file_handler.close()
        _run_file_handler = None
        _run_log_path = None

    if base_path is None:
        return None

    logs_dir = Path(base_path) / "runlog" / "logs"
    logs_dir.mkdir(parents=True, exist_ok=True)
    ts = datetime.now(UTC).strftime("%Y%m%dT%H%M%S%fZ")
    log_path = logs_dir / f"run_{ts}.log"

    handler = logging.FileHandler(log_path, encoding="utf-8")
    handler.setLevel(logging.DEBUG)  # file keeps full detail
    handler.setFormatter(logging.Formatter(DEFAULT_FORMAT, datefmt=DEFAULT_DATEFMT))
    # root must allow DEBUG so the file handler receives it; pin stderr handlers
    # to the user-requested level so the console stays quieter
    console_level = level
    root.setLevel(logging.DEBUG)
    for h in root.handlers:
        if not isinstance(h, logging.FileHandler):
            h.setLevel(console_level)

    root.addHandler(handler)
    _run_file_handler = handler
    _run_log_path = log_path
    logging.getLogger(__name__).debug("run log file %s", log_path)
    return log_path


def _close_run_file_handler() -> Path | None:
    global _run_log_path, _run_file_handler
    path = _run_log_path
    root = logging.getLogger()
    if _run_file_handler is not None:
        _run_file_handler.flush()
        root.removeHandler(_run_file_handler)
        _run_file_handler.close()
        _run_file_handler = None
    _run_log_path = None
    return path


def _is_critical_line(line: str) -> bool:
    m = _LEVEL_IN_LINE.search(line)
    if not m:
        return False
    return m.group(1) in _CRITICAL_LEVELS


def finalize_logging(*, clean: bool) -> None:
    """end-of-run log cleanup

    * ``clean=True``: delete the run log (nothing to keep)
    * ``clean=False``: rewrite the file to WARNING+ lines only
    """
    path = _close_run_file_handler()
    if path is None:
        return

    if not path.is_file():
        return

    if clean:
        path.unlink(missing_ok=True)
        # drop empty logs dir when possible
        try:
            parent = path.parent
            if parent.is_dir() and not any(parent.iterdir()):
                parent.rmdir()
        except OSError:
            pass
        return

    try:
        text = path.read_text(encoding="utf-8", errors="replace")
    except OSError:
        return

    kept = [ln for ln in text.splitlines(keepends=True) if _is_critical_line(ln)]
    if not kept:
        path.unlink(missing_ok=True)
        try:
            parent = path.parent
            if parent.is_dir() and not any(parent.iterdir()):
                parent.rmdir()
        except OSError:
            pass
        return

    path.write_text("".join(kept), encoding="utf-8")
