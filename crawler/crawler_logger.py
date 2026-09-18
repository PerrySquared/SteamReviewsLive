"""Structured logging helpers for the Steam reviews crawler."""

from __future__ import annotations

import logging
from logging.handlers import RotatingFileHandler
from pathlib import Path


class CrawlerLogger:
    """Thin wrapper so call sites stay short and consistent."""

    def __init__(
        self,
        name: str = "SRLive",
        *,
        max_lines: int | None = None,
    ) -> None:
        self._log = logging.getLogger(name)
        self._file_handler: logging.Handler | None = None
        self._log_path: Path | None = None
        # Keep 100 first lines for the run start information
        self.first_lines = 100
        # If set, keep only the last N lines after each crawl
        self.max_lines = max_lines

    def setup_app_file(self, app_id: int, level: int = logging.DEBUG) -> Path:
        """Write logger's output to logs/<app_id>.log.

        Truncated when this app's crawl starts so the file holds only the
        latest run. Unprocessed apps keep their previous log until they
        are crawled again (e.g. yearly tier keeps logs for up to a year).
        """
        logs_dir = Path(__file__).resolve().parent / "logs"
        logs_dir.mkdir(parents=True, exist_ok=True)
        log_path = logs_dir / f"{app_id}.log"

        # Replace previous app file handler if any (multi-app runs)
        if self._file_handler is not None:
            self._log.removeHandler(self._file_handler)
            self._file_handler.close()
            self._file_handler = None

        # Start a clean file for this crawl attempt.
        log_path.write_text("", encoding="utf-8")

        handler = RotatingFileHandler(
            log_path,
            maxBytes=100_000_000,
            backupCount=3,
            encoding="utf-8",
        )

        handler.setLevel(level)
        handler.setFormatter(
            logging.Formatter(
                "%(asctime)s %(levelname)s [%(name)s] %(message)s",
                datefmt="%Y-%m-%d %H:%M:%S",
            )
        )

        self._log.addHandler(handler)
        self._log.setLevel(logging.DEBUG)  # logger allows DEBUG; handlers filter
        self._file_handler = handler
        self._log_path = log_path
        return log_path

    def close_app_file(self) -> None:
        """Detach and close the active per-app file handler."""
        if self._file_handler is not None:
            self._log.removeHandler(self._file_handler)
            self._file_handler.close()
            self._file_handler = None

    def discard_app_log(self) -> None:
        """Remove the active per-app log after a clean finish (saves disk)."""
        path = self._log_path
        self.close_app_file()
        self._log_path = None

        if path is not None:
            path.unlink(missing_ok=True)
            # RotatingFileHandler may have left backups (appid.log.1 …)
            for backup in path.parent.glob(f"{path.name}.*"):
                if backup.is_file():
                    backup.unlink(missing_ok=True)

    def trim_log_file(self) -> None:
        """Keep the first 100 and last ``max_lines`` lines of the active log."""
        if self.max_lines is None or self.max_lines <= 0 or self._log_path is None:
            return

        path = self._log_path
        if not path.is_file():
            return

        # Flush handlers so the file is complete before we rewrite it.
        if self._file_handler is not None:
            self._file_handler.flush()

        try:
            text = path.read_text(encoding="utf-8", errors="replace")
        except OSError:
            return

        lines = text.splitlines(keepends=True)
        if len(lines) <= self.first_lines + self.max_lines:
            return

        separator = "\n\n--- omitted lines ---\n\n\n"

        path.write_text(
            "".join(lines[: self.first_lines])
            + separator
            + "".join(lines[-self.max_lines :]),
            encoding="utf-8",
        )

    # ----- lifecycle / progress -----

    def session_opened(self, user_agent: str) -> None:
        self._log.debug("session opened UA=%s", user_agent)

    def session_closed(self) -> None:
        self._log.debug("session closed")

    def crawl_started(
        self, app_id: int, filter_: object, language: object, purchase_type: object
    ) -> None:
        self._log.info(
            "crawl start app_id=%s filter=%s language=%s purchase_type=%s",
            app_id,
            filter_,
            language,
            purchase_type,
        )

    def page_fetch(self, app_id: int, cursor: object) -> None:
        self._log.debug("fetch page app_id=%s cursor=%s", app_id, cursor)

    def page_saved(
        self,
        app_id: int,
        page: int,
        count: int,
        total: int,
        cursor: object,
        new_cursor: object,
        fetch_lasted: float,
        next_delay: float,
        processing_lasted: float,
        remaining_delay: float,
    ) -> None:
        self._log.info(
            "page saved app_id=%s page=%d count=%d total=%d \n"
            "cursor=%s -> %s fetch=%.2fs process=%.2fs delay=%.2fs sleep=%.2fs \n",
            app_id,
            page,
            count,
            total,
            cursor,
            new_cursor,
            fetch_lasted,
            processing_lasted,
            next_delay,
            remaining_delay,
        )

    def crawl_finished(self, app_id: int, reason: str, pages: int, total: int) -> None:
        self._log.info(
            "crawl finished app_id=%s reason=%s pages=%d reviews=%d",
            app_id,
            reason,
            pages,
            total,
        )

    def crawl_aborted(self, app_id: int, reason: str, pages: int, total: int) -> None:
        self._log.warning(
            "crawl aborted app_id=%s reason=%s pages=%d reviews=%d",
            app_id,
            reason,
            pages,
            total,
        )

    # ----- retries / errors -----

    def http_retry(
        self, app_id: int, cursor: object, attempt: int, status: int, wait: float
    ) -> None:
        self._log.warning(
            "http retry app_id=%s cursor=%s attempt=%d status=%d sleep=%.1fs",
            app_id,
            cursor,
            attempt,
            status,
            wait,
        )

    def api_logical_failure(
        self, app_id: int, cursor: object, attempt: int, success: object, wait: float
    ) -> None:
        self._log.warning(
            "api logical failure app_id=%s cursor=%s attempt=%d success=%r sleep=%.1fs",
            app_id,
            cursor,
            attempt,
            success,
            wait,
        )

    def request_error(
        self,
        app_id: int,
        cursor: object,
        attempt: int,
        exc: BaseException,
        wait: float,
    ) -> None:
        self._log.warning(
            "request error app_id=%s cursor=%s attempt=%d %s: %s sleep=%.1fs",
            app_id,
            cursor,
            attempt,
            type(exc).__name__,
            exc,
            wait,
        )

    def recovered(self, app_id: int, cursor: object, attempt: int) -> None:
        self._log.info(
            "request recovered app_id=%s cursor=%s after attempt=%d",
            app_id,
            cursor,
            attempt,
        )

    def page_giving_up(self, app_id: int, cursor: object, attempts: int) -> None:
        self._log.error(
            "page giving up app_id=%s cursor=%s attempts=%d",
            app_id,
            cursor,
            attempts,
        )

    def same_wait_abort(
        self, app_id: int, cursor: object, wait: float, repetitions: int
    ) -> None:
        self._log.error(
            "abort app_id=%s cursor=%s reason=same_wait_repeated "
            "wait=%.1fs repetitions=%d",
            app_id,
            cursor,
            wait,
            repetitions,
        )

    def persist(self, app_id: int, count: int) -> None:
        self._log.debug("persist app_id=%s reviews=%d (noop)", app_id, count)
