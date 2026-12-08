"""Tracked background work: late provider results, cache refreshes, artwork fetches,
periodic jobs.

Nothing in the hub uses bare ``asyncio.create_task``: every fire-and-forget coroutine goes
through ``BackgroundTasks.spawn`` so it is referenced (not garbage-collected mid-flight),
bounded, logged when it fails, and cancelled cleanly at shutdown.
"""

from __future__ import annotations

import asyncio
import functools
import logging
from collections.abc import Awaitable, Callable, Coroutine, Hashable
from typing import Any, TypeVar, cast

T = TypeVar("T")


async def _raise_cancelled() -> None:
    raise asyncio.CancelledError


def _cancelled_task(name: str) -> asyncio.Task[Any]:
    """A task that is already cancelled when returned (work submitted after ``close()``).

    Eager start runs the coroutine's first step synchronously, so the task is cancelled
    before the caller sees it instead of on the next loop iteration.
    """
    loop = asyncio.get_running_loop()
    return asyncio.Task(_raise_cancelled(), loop=loop, name=name, eager_start=True)


def _cancel_requested() -> bool:
    """True when the current task was asked to cancel, as opposed to a CancelledError
    escaping from some awaitable that was cancelled by someone else."""
    task = asyncio.current_task()
    return task is not None and task.cancelling() > 0


class BackgroundTasks:
    def __init__(self, log: logging.Logger, *, max_concurrent: int = 32) -> None:
        if max_concurrent < 1:
            raise ValueError("max_concurrent must be at least 1")
        self._log = log
        self._slots = asyncio.Semaphore(max_concurrent)
        # Strong references: the event loop only keeps weak ones to tasks.
        self._tasks: set[asyncio.Task[Any]] = set()
        self._periodic: set[asyncio.Task[None]] = set()
        self._closed = False

    def spawn(
        self, coro: Coroutine[Any, Any, Any], *, name: str, timeout: float | None = None
    ) -> asyncio.Task[Any]:
        """Run ``coro`` in the background. At most ``max_concurrent`` run at once (the rest
        wait their turn); ``timeout`` cancels it when exceeded. Exceptions are logged with
        the task name, never raised to the caller. After ``close()`` the coroutine is closed
        without running and an already-cancelled task is returned."""
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            coro.close()
            raise
        if self._closed:
            coro.close()
            return _cancelled_task(name)
        task = loop.create_task(self._run(coro, name, timeout), name=name)
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)
        # A task cancelled before its first step never enters _run at all, so its finally
        # cannot close the coroutine. Once the wrapper is done the coroutine has either
        # finished or never started, so closing it here is always safe.
        task.add_done_callback(lambda _task: coro.close())
        return task

    async def _run(self, coro: Coroutine[Any, Any, Any], name: str, timeout: float | None) -> Any:
        # The timeout covers the coroutine's own run time, not the wait for a slot, so a
        # burst of queued work does not time out before it ever starts.
        try:
            async with self._slots:
                timer = asyncio.timeout(timeout)
                try:
                    async with timer:
                        return await coro
                except TimeoutError:
                    if not timer.expired():
                        raise  # the coroutine's own TimeoutError: a plain failure
                    self._log.warning("background task %r timed out after %ss", name, timeout)
                    return None
        except asyncio.CancelledError:
            if _cancel_requested():
                raise
            self._log.warning("background task %r was cancelled from inside", name)
            return None
        except Exception:
            self._log.exception("background task %r failed", name)
            return None
        finally:
            # Cancelled while waiting for a slot: the coroutine never started. Closing it
            # avoids a "coroutine was never awaited" warning; it is a no-op otherwise.
            coro.close()

    def every(
        self,
        interval_s: float,
        fn: Callable[[], Awaitable[None]],
        *,
        name: str,
        initial_delay_s: float = 0.0,
    ) -> asyncio.Task[None]:
        """Run ``fn`` every ``interval_s`` seconds until ``close()``; a failing run is logged
        and the schedule continues. Periodic jobs do not count against ``max_concurrent``."""
        if not interval_s > 0:
            raise ValueError("interval_s must be positive")
        loop = asyncio.get_running_loop()
        if self._closed:
            return cast("asyncio.Task[None]", _cancelled_task(name))
        task = loop.create_task(
            self._periodic_loop(interval_s, fn, name, initial_delay_s), name=name
        )
        self._periodic.add(task)
        task.add_done_callback(self._periodic.discard)
        return task

    async def _periodic_loop(
        self,
        interval_s: float,
        fn: Callable[[], Awaitable[None]],
        name: str,
        initial_delay_s: float,
    ) -> None:
        loop = asyncio.get_running_loop()
        if initial_delay_s > 0:
            await asyncio.sleep(initial_delay_s)
        while True:
            started = loop.time()
            try:
                await fn()
            except asyncio.CancelledError:
                if _cancel_requested():
                    raise
                self._log.warning("periodic job %r: run was cancelled from inside", name)
            except Exception:
                self._log.exception("periodic job %r failed", name)
            # Fixed rate without overlap: a run longer than the interval is followed by the
            # next one at once, never by a burst of catch-up runs.
            await asyncio.sleep(max(0.0, interval_s - (loop.time() - started)))

    @property
    def active(self) -> int:
        """Tasks currently running or waiting for a slot (periodic jobs excluded)."""
        return len(self._tasks)

    async def wait_idle(self, timeout: float | None = None) -> None:
        """Wait until no spawned (non-periodic) task is pending. For tests and shutdown.

        Raises ``TimeoutError`` when ``timeout`` passes first. Tasks spawned while waiting
        are waited for too; the calling task itself (if it is a spawned one) is not.
        """
        current = asyncio.current_task()
        async with asyncio.timeout(timeout):
            while True:
                pending = [t for t in self._tasks if t is not current]
                if not pending:
                    return
                await asyncio.wait(pending)

    async def close(self, timeout: float = 5.0) -> None:
        """Stop accepting work, cancel everything, and wait up to ``timeout`` for it."""
        self._closed = True
        current = asyncio.current_task()
        tasks = [t for t in (*self._tasks, *self._periodic) if t is not current and not t.done()]
        for task in tasks:
            task.cancel()
        if not tasks:
            return
        _done, pending = await asyncio.wait(tasks, timeout=max(0.0, timeout))
        if pending:
            names = sorted(t.get_name() for t in pending)
            self._log.warning(
                "%d background task(s) still running %ss after close(): %s",
                len(pending),
                timeout,
                ", ".join(names),
            )


async def _call(fn: Callable[[], Awaitable[T]]) -> T:
    # Calling fn inside the task means a synchronous raise in fn() lands in the shared
    # task like any other failure instead of escaping from SingleFlight.task().
    return await fn()


class SingleFlight:
    """Collapse concurrent calls for the same key into one execution.

    ``await run(key, fn)`` starts ``fn()`` if no call for ``key`` is in flight, otherwise
    joins the running one. The shared task is shielded: cancelling one waiter (an RPC that
    hit its deadline) never cancels the work the others, or the cache, are waiting on.
    """

    def __init__(self) -> None:
        # Strong references to in-flight tasks; each removes itself when done.
        self._tasks: dict[Hashable, asyncio.Task[Any]] = {}

    def task(self, key: Hashable, fn: Callable[[], Awaitable[T]]) -> asyncio.Task[T]:
        """The in-flight task for ``key``, starting ``fn()`` if there is none. The task
        removes itself from the table when done."""
        existing = self._tasks.get(key)
        if existing is not None and not existing.done():
            return cast("asyncio.Task[T]", existing)
        label = repr(key)
        if len(label) > 120:
            label = label[:117] + "..."
        task = asyncio.get_running_loop().create_task(_call(fn), name=f"singleflight {label}")
        self._tasks[key] = task
        task.add_done_callback(functools.partial(self._finished, key))
        return task

    def _finished(self, key: Hashable, task: asyncio.Task[Any]) -> None:
        if self._tasks.get(key) is task:
            del self._tasks[key]
        if not task.cancelled():
            # Waiters see the exception through their own await; retrieving it here keeps
            # asyncio from logging "exception was never retrieved" when every waiter left.
            task.exception()

    async def run(self, key: Hashable, fn: Callable[[], Awaitable[T]]) -> T:
        return await asyncio.shield(self.task(key, fn))

    def in_flight(self, key: Hashable) -> bool:
        task = self._tasks.get(key)
        return task is not None and not task.done()
