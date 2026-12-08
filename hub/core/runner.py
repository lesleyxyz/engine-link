"""Thread pool for the synchronous libraries providers depend on (ytmusicapi, yt-dlp,
mutagen, Pillow, ...). ``ThreadRunner`` implements ``SyncRunner`` (``providers/base.py``).

Python cannot kill a thread, so a timeout abandons the call: the awaiting coroutine gets
``TimeoutError`` at once, the thread runs on and its result is discarded. The pool is
dedicated, so stuck calls never starve the event loop's default executor (DNS lookups,
``asyncio.to_thread``), and ``abandoned`` and ``running`` make stuck threads visible.

Shutdown caveat: CPython joins pool threads at interpreter exit, so a thread stuck inside a
call delays process exit until that call returns. ``shutdown()`` only refuses new calls and
drops queued ones; if ``running`` stays above zero, the process has to exit hard.
"""

from __future__ import annotations

import asyncio
import contextvars
import functools
import threading
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from typing import Any, TypeVar

T = TypeVar("T")


class ThreadRunner:
    def __init__(self, max_workers: int = 8, *, thread_name_prefix: str = "hub-sync") -> None:
        if max_workers < 1:
            raise ValueError("max_workers must be >= 1")
        self.max_workers = max_workers
        self._pool = ThreadPoolExecutor(
            max_workers=max_workers, thread_name_prefix=thread_name_prefix
        )
        self._lock = threading.Lock()  # guards _running, which worker threads update
        self._running = 0
        self._abandoned = 0
        self._closed = False

    @property
    def abandoned(self) -> int:
        """Calls given up on (timed out or cancelled) before they returned, since start."""
        return self._abandoned

    @property
    def running(self) -> int:
        """Calls executing in a pool thread right now, abandoned ones included."""
        with self._lock:
            return self._running

    @property
    def closed(self) -> bool:
        return self._closed

    async def __call__(
        self, fn: Callable[..., T], /, *args: Any, timeout: float | None = None, **kwargs: Any
    ) -> T:
        """Run ``fn(*args, **kwargs)`` in the pool. ``timeout`` (seconds, None: no limit)
        raises ``TimeoutError`` when it passes; exceptions from ``fn`` propagate as-is."""
        if self._closed:
            raise RuntimeError("ThreadRunner is shut down")
        loop = asyncio.get_running_loop()
        # Like asyncio.to_thread: the call sees the caller's contextvars.
        ctx = contextvars.copy_context()
        call = functools.partial(ctx.run, self._run, fn, *args, **kwargs)
        fut = loop.run_in_executor(self._pool, call)
        try:
            if timeout is None:
                return await fut
            async with asyncio.timeout(timeout):
                return await fut
        except BaseException:
            # A TimeoutError raised by ``fn`` itself leaves ``fut`` finished, not cancelled.
            if fut.cancelled():
                # Timed out or cancelled: a queued call never starts; a running one finishes
                # in its thread and its result is discarded.
                self._abandoned += 1
            raise

    def _run(self, fn: Callable[..., T], /, *args: Any, **kwargs: Any) -> T:
        with self._lock:
            self._running += 1
        try:
            return fn(*args, **kwargs)
        finally:
            with self._lock:
                self._running -= 1

    def shutdown(self) -> None:
        """Refuse new calls and drop queued ones. Never waits for running threads."""
        self._closed = True
        self._pool.shutdown(wait=False, cancel_futures=True)

    def __repr__(self) -> str:
        return (
            f"<ThreadRunner max_workers={self.max_workers} running={self.running}"
            f" abandoned={self._abandoned}{' closed' if self._closed else ''}>"
        )
