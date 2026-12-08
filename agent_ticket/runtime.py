"""Local single-flight thread runtime for dispatching tickets to agent handlers."""

from __future__ import annotations

import logging
import threading
from concurrent.futures import ThreadPoolExecutor
from typing import Callable

logger = logging.getLogger(__name__)


class LocalRuntime:
    """Executes agent handlers asynchronously with single-flight coalescing per ticket."""

    def __init__(
        self,
        worker_fn: Callable[[str], None],
        *,
        max_workers: int = 4,
    ) -> None:
        self._worker_fn = worker_fn
        self._executor = ThreadPoolExecutor(
            max_workers=max_workers, thread_name_prefix="ticket-worker"
        )
        self._cond = threading.Condition()
        self._active: set[str] = set()
        self._rerun: set[str] = set()
        self._in_flight = 0
        self._closed = False

    def schedule(self, ticket_id: str) -> None:
        """Schedule a ticket for execution, coalescing concurrent triggers per ticket."""
        with self._cond:
            if self._closed:
                return
            if ticket_id in self._active:
                self._rerun.add(ticket_id)
                return
            self._active.add(ticket_id)
            self._in_flight += 1
            self._executor.submit(self._run_loop, ticket_id)

    def _run_loop(self, ticket_id: str) -> None:
        try:
            while True:
                try:
                    self._worker_fn(ticket_id)
                except Exception:
                    logger.exception("Unhandled error while processing ticket %s", ticket_id)
                with self._cond:
                    if ticket_id in self._rerun and not self._closed:
                        self._rerun.remove(ticket_id)
                        continue
                    self._active.discard(ticket_id)
                    self._in_flight -= 1
                    self._cond.notify_all()
                    break
        except BaseException:
            with self._cond:
                self._active.discard(ticket_id)
                self._rerun.discard(ticket_id)
                self._in_flight = max(0, self._in_flight - 1)
                self._cond.notify_all()
            raise

    def wait_until_idle(self, timeout: float | None = 10.0) -> bool:
        """Block until all scheduled ticket turns finish. Returns False on timeout."""
        with self._cond:
            return self._cond.wait_for(lambda: self._in_flight == 0, timeout=timeout)

    def close(self, wait: bool = True) -> None:
        with self._cond:
            self._closed = True
            self._rerun.clear()
        self._executor.shutdown(wait=wait)
