from __future__ import annotations

import asyncio
import contextvars
import threading
import time
from collections.abc import Callable, Iterator
from typing import Any

import pytest

from hub.core.runner import ThreadRunner
from hub.providers.base import SyncRunner

request_id: contextvars.ContextVar[str] = contextvars.ContextVar("request_id", default="-")


class Gate:
    """A blocking call the test controls. Waits are bounded so a failing test can never
    leave a thread behind that keeps pytest from exiting."""

    def __init__(self) -> None:
        self.started = threading.Event()
        self.release = threading.Event()
        self.finished = threading.Event()

    def __call__(self, result: Any = None) -> Any:
        self.started.set()
        self.release.wait(5)
        self.finished.set()
        return result


async def wait_until(predicate: Callable[[], bool], timeout: float = 3.0) -> None:
    deadline = time.monotonic() + timeout
    while not predicate():
        if time.monotonic() > deadline:
            raise AssertionError("condition not reached in time")
        await asyncio.sleep(0.005)


@pytest.fixture
def runner() -> Iterator[ThreadRunner]:
    r = ThreadRunner(max_workers=4)
    yield r
    r.shutdown()


async def test_result_and_args_pass_through(runner: ThreadRunner) -> None:
    assert await runner(pow, 2, 10) == 1024
    assert await runner(lambda: "ok", timeout=2.0) == "ok"
    assert runner.abandoned == 0


async def test_kwargs_pass_through_and_timeout_is_not_forwarded(runner: ThreadRunner) -> None:
    def describe(a: int, *, b: int, **rest: Any) -> tuple[int, int, dict[str, Any]]:
        return a, b, rest

    assert await runner(describe, 1, b=2, timeout=2.0) == (1, 2, {})
    assert await runner(describe, 1, b=2, c=3) == (1, 2, {"c": 3})

    def takes_fn(*, fn: str) -> str:
        return fn

    # ``fn`` is positional-only, so a keyword argument of that name reaches the callee.
    assert await runner(takes_fn, fn="callee") == "callee"


async def test_exceptions_pass_through(runner: ThreadRunner) -> None:
    def boom() -> None:
        raise ValueError("boom")

    with pytest.raises(ValueError, match="boom"):
        await runner(boom)
    assert runner.abandoned == 0


async def test_a_timeout_error_raised_by_the_call_is_not_counted(runner: ThreadRunner) -> None:
    def socket_like_timeout() -> None:
        raise TimeoutError("read timed out")

    with pytest.raises(TimeoutError, match="read timed out"):
        await runner(socket_like_timeout, timeout=5.0)
    assert runner.abandoned == 0


async def test_runs_in_named_pool_threads_with_caller_context(runner: ThreadRunner) -> None:
    request_id.set("rpc-42")
    name = await runner(lambda: threading.current_thread().name)
    assert name.startswith("hub-sync")
    assert name != threading.current_thread().name
    assert await runner(request_id.get) == "rpc-42"


async def test_timeout_is_prompt_while_the_thread_keeps_running(runner: ThreadRunner) -> None:
    gate = Gate()
    try:
        t0 = time.perf_counter()
        with pytest.raises(TimeoutError):
            await runner(gate, "late", timeout=0.2)
        assert time.perf_counter() - t0 < 1.5
        assert gate.started.is_set()
        assert not gate.finished.is_set()  # abandoned, not killed
        assert runner.abandoned == 1
        assert runner.running == 1
        # The stuck thread blocks neither the loop nor later calls.
        assert await runner(lambda: "next", timeout=2.0) == "next"
    finally:
        gate.release.set()
    await wait_until(lambda: runner.running == 0)
    assert gate.finished.is_set()
    assert runner.abandoned == 1


async def test_the_loop_keeps_running_during_a_blocking_call(runner: ThreadRunner) -> None:
    gate = Gate()
    try:
        task = asyncio.create_task(runner(gate, 7))
        await wait_until(gate.started.is_set)
        ticks = 0
        for _ in range(5):
            await asyncio.sleep(0.01)
            ticks += 1
        assert ticks == 5
        assert not task.done()
    finally:
        gate.release.set()
    assert await task == 7


async def test_cancellation_counts_as_abandoned(runner: ThreadRunner) -> None:
    gate = Gate()
    try:
        task = asyncio.create_task(runner(gate))
        await wait_until(gate.started.is_set)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert runner.abandoned == 1
    finally:
        gate.release.set()
    await wait_until(lambda: runner.running == 0)


async def test_a_queued_call_that_times_out_never_runs() -> None:
    runner = ThreadRunner(max_workers=1)
    gate = Gate()
    ran = threading.Event()
    try:
        first = asyncio.create_task(runner(gate))
        await wait_until(gate.started.is_set)
        with pytest.raises(TimeoutError):
            await runner(ran.set, timeout=0.05)  # queued behind the busy worker
        assert runner.abandoned == 1
        gate.release.set()
        await first
        # The pool is FIFO: had the abandoned call been kept, it would run before this one.
        assert await runner(lambda: "after", timeout=2.0) == "after"
        assert not ran.is_set()
    finally:
        gate.release.set()
        runner.shutdown()


async def test_zero_timeout_times_out(runner: ThreadRunner) -> None:
    gate = Gate()
    try:
        with pytest.raises(TimeoutError):
            await runner(gate, timeout=0)
        assert runner.abandoned == 1
    finally:
        gate.release.set()
    await wait_until(lambda: runner.running == 0)


async def test_shutdown_refuses_new_calls() -> None:
    runner = ThreadRunner(max_workers=2)
    assert await runner(lambda: 1) == 1
    runner.shutdown()
    assert runner.closed
    with pytest.raises(RuntimeError):
        await runner(lambda: 2)
    runner.shutdown()  # idempotent
    assert "closed" in repr(runner)


async def test_shutdown_does_not_wait_for_running_threads() -> None:
    runner = ThreadRunner(max_workers=1)
    gate = Gate()
    try:
        task = asyncio.create_task(runner(gate, "done"))
        await wait_until(gate.started.is_set)
        t0 = time.perf_counter()
        runner.shutdown()
        assert time.perf_counter() - t0 < 0.5
    finally:
        gate.release.set()
    # A call already running still delivers its result to a caller that waits for it.
    assert await task == "done"


def test_rejects_an_empty_pool() -> None:
    with pytest.raises(ValueError):
        ThreadRunner(max_workers=0)


async def test_defaults() -> None:
    runner = ThreadRunner()
    try:
        assert runner.max_workers == 8
        assert (runner.running, runner.abandoned, runner.closed) == (0, 0, False)
        assert "running=0 abandoned=0" in repr(runner)
        names = await asyncio.gather(
            *(runner(lambda: threading.current_thread().name) for _ in range(3))
        )
        assert all(n.startswith("hub-sync_") for n in names)
    finally:
        runner.shutdown()


async def test_is_a_sync_runner(runner: ThreadRunner) -> None:
    run_sync: SyncRunner = runner
    assert await run_sync(sum, [1, 2, 3], timeout=2.0) == 6
