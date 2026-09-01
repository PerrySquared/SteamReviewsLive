"""Structured logging helpers for the Steam reviews crawler."""

from __future__ import annotations

import logging


class CrawlerLogger:
    """Thin wrapper so call sites stay short and consistent."""

    def __init__(self, name: str = "reviews_crawler") -> None:
        self._log = logging.getLogger(name)

    # ----- lifecycle / progress -----

    def session_opened(self, user_agent: str) -> None:
        self._log.debug("session opened UA=%s", user_agent)

    def session_closed(self) -> None:
        self._log.debug("session closed")

    def crawl_started(
        self, app_id: str, filter_: object, language: object, purchase_type: object
    ) -> None:
        self._log.info(
            "crawl start app_id=%s filter=%s language=%s purchase_type=%s",
            app_id,
            filter_,
            language,
            purchase_type,
        )

    def page_fetch(self, app_id: str, cursor: object) -> None:
        self._log.debug("fetch page app_id=%s cursor=%s", app_id, cursor)

    def page_saved(
        self,
        app_id: str,
        page: int,
        count: int,
        total: int,
        cursor: object,
        new_cursor: object,
    ) -> None:
        self._log.info(
            "page saved app_id=%s page=%d count=%d total=%d cursor=%s -> %s",
            app_id,
            page,
            count,
            total,
            cursor,
            new_cursor,
        )

    def crawl_finished(self, app_id: str, reason: str, pages: int, total: int) -> None:
        self._log.info(
            "crawl finished app_id=%s reason=%s pages=%d reviews=%d",
            app_id,
            reason,
            pages,
            total,
        )

    def crawl_aborted(self, app_id: str, reason: str, pages: int, total: int) -> None:
        self._log.warning(
            "crawl aborted app_id=%s reason=%s pages=%d reviews=%d",
            app_id,
            reason,
            pages,
            total,
        )

    # ----- retries / errors -----

    def http_retry(
        self, app_id: str, cursor: object, attempt: int, status: int, wait: float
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
        self, app_id: str, cursor: object, attempt: int, success: object, wait: float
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
        app_id: str,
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

    def recovered(self, app_id: str, cursor: object, attempt: int) -> None:
        self._log.info(
            "request recovered app_id=%s cursor=%s after attempt=%d",
            app_id,
            cursor,
            attempt,
        )

    def same_wait_abort(
        self, app_id: str, cursor: object, wait: float, repetitions: int
    ) -> None:
        self._log.error(
            "abort app_id=%s cursor=%s reason=same_wait_repeated "
            "wait=%.1fs repetitions=%d",
            app_id,
            cursor,
            wait,
            repetitions,
        )

    def persist(self, app_id: str, count: int) -> None:
        self._log.debug("persist app_id=%s reviews=%d (noop)", app_id, count)
