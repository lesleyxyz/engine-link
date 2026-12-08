"""BackgroundTasks and SingleFlight (hub/core/background.py)."""

from __future__ import annotations

import asyncio
import gc
import inspect
import logging
from collections.abc import AsyncIterator, Awaitable, Callable
from typing import Any

import pytest

from hub.core.background import BackgroundTasks, SingleFlight

LOG = logging.getLogger("test.background")


@pytest.fixture
async def bg() -> AsyncIterator[BackgroundTasks]:
    tasks = BackgroundTasks(LOG, max_concurrent=4)
    try:
        yield tasks
    finally:
        await tasks.close(timeout=2.0)


async def wait_until(predicate: Callable[[], bool], timeout: float = 2.0) -> None:
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while not predicate():
        if loop.time() > deadline:
            raise TimeoutError("condition not reached")
        await asyncio.sleep(0.005)


# --------------------------------------------------------------------------------------
# spawn
# --------------------------------------------------------------------------------------


async def test_spawn_runs_and_returns_the_result(bg: BackgroundTasks) -> None:
    async def work() -> int:
        await asyncio.sleep(0)
        return 42

    task = bg.spawn(work(), name="answer")
    assert task.get_name() == "answer"
    assert await task == 42
    assert bg.active == 0


async def test_failure_is_logged_with_name_and_traceback_never_raised(
    bg: BackgroundTasks, caplog: pytest.LogCaptureFixture
) -> None:
    async def broken() -> None:
        raise ValueError("kaput")

    with caplog.at_level(logging.ERROR, logger=LOG.name):
        task = bg.spawn(broken(), name="broken-job")
        assert await task is None  # swallowed: the task completes normally
    assert not task.cancelled()
    records = [r for r in caplog.records if "broken-job" in r.getMessage()]
    assert records, caplog.text
    assert records[0].exc_info is not None and records[0].exc_info[0] is ValueError


async def test_max_concurrent_bounds_running_tasks() -> None:
    tasks = BackgroundTasks(LOG, max_concurrent=2)
    running = 0
    peak = 0
    release = asyncio.Event()

    async def work() -> None:
        nonlocal running, peak
        running += 1
        peak = max(peak, running)
        await release.wait()
        running -= 1

    for i in range(6):
        tasks.spawn(work(), name=f"w{i}")
    await wait_until(lambda: running == 2)
    await asyncio.sleep(0.02)
    assert running == 2 and peak == 2
    assert tasks.active == 6  # running plus waiting for a slot
    release.set()
    await tasks.wait_idle(timeout=2.0)
    assert peak == 2 and tasks.active == 0
    await tasks.close()


async def test_timeout_cancels_the_task_and_logs(
    bg: BackgroundTasks, caplog: pytest.LogCaptureFixture
) -> None:
    saw_cancel = False

    async def slow() -> None:
        nonlocal saw_cancel
        try:
            await asyncio.sleep(30)
        except asyncio.CancelledError:
            saw_cancel = True
            raise

    with caplog.at_level(logging.WARNING, logger=LOG.name):
        task = bg.spawn(slow(), name="slow-job", timeout=0.05)
        assert await asyncio.wait_for(task, 2.0) is None
    assert saw_cancel
    assert not task.cancelled()
    assert any(
        "slow-job" in r.getMessage() and "timed out" in r.getMessage() for r in caplog.records
    )


async def test_own_timeout_error_counts_as_a_failure(
    bg: BackgroundTasks, caplog: pytest.LogCaptureFixture
) -> None:
    async def raises_timeout() -> None:
        raise TimeoutError("upstream")

    with caplog.at_level(logging.WARNING, logger=LOG.name):
        await bg.spawn(raises_timeout(), name="own-timeout", timeout=10)
    messages = [r.getMessage() for r in caplog.records if "own-timeout" in r.getMessage()]
    assert messages and all("timed out" not in m for m in messages)
    assert any("failed" in m for m in messages)


async def test_timeout_does_not_include_time_waiting_for_a_slot() -> None:
    tasks = BackgroundTasks(LOG, max_concurrent=1)
    finished: list[str] = []

    async def hold(seconds: float, label: str) -> None:
        await asyncio.sleep(seconds)
        finished.append(label)

    tasks.spawn(hold(0.15, "first"), name="first")
    tasks.spawn(hold(0.01, "second"), name="second", timeout=0.1)
    await tasks.wait_idle(timeout=2.0)
    assert finished == ["first", "second"]
    await tasks.close()


async def test_spawned_tasks_are_strongly_referenced(bg: BackgroundTasks) -> None:
    done = asyncio.Event()

    async def work() -> None:
        await asyncio.sleep(0.02)
        done.set()

    bg.spawn(work(), name="orphan")  # the caller drops the task
    gc.collect()
    await asyncio.wait_for(done.wait(), 2.0)


async def test_wait_idle_waits_for_tasks_spawned_while_waiting(bg: BackgroundTasks) -> None:
    order: list[str] = []

    async def child() -> None:
        await asyncio.sleep(0.02)
        order.append("child")

    async def parent() -> None:
        await asyncio.sleep(0.02)
        bg.spawn(child(), name="child")
        order.append("parent")

    bg.spawn(parent(), name="parent")
    await bg.wait_idle(timeout=2.0)
    assert order == ["parent", "child"]
    assert bg.active == 0


async def test_wait_idle_times_out(bg: BackgroundTasks) -> None:
    release = asyncio.Event()

    async def blocked() -> None:
        await release.wait()

    bg.spawn(blocked(), name="blocked")
    with pytest.raises(TimeoutError):
        await bg.wait_idle(timeout=0.05)
    release.set()
    await bg.wait_idle(timeout=2.0)


async def test_wait_idle_from_inside_a_spawned_task_does_not_wait_for_itself(
    bg: BackgroundTasks,
) -> None:
    async def waiter() -> str:
        await bg.wait_idle(timeout=1.0)
        return "ok"

    assert await bg.spawn(waiter(), name="self-waiter") == "ok"


async def test_close_cancels_running_and_queued_work() -> None:
    tasks = BackgroundTasks(LOG, max_concurrent=1)
    cancelled: list[str] = []

    async def work(label: str) -> None:
        try:
            await asyncio.sleep(30)
        except asyncio.CancelledError:
            cancelled.append(label)
            raise

    running = tasks.spawn(work("running"), name="running")
    queued_coro = work("queued")
    queued = tasks.spawn(queued_coro, name="queued")
    await wait_until(lambda: tasks.active == 2)
    await asyncio.sleep(0.01)
    await tasks.close(timeout=2.0)
    assert running.cancelled() and queued.cancelled()
    assert cancelled == ["running"]  # the queued one never started...
    assert inspect.getcoroutinestate(queued_coro) == inspect.CORO_CLOSED  # ...and was closed
    assert tasks.active == 0


async def test_task_cancelled_before_its_first_step_closes_its_coroutine(
    bg: BackgroundTasks,
) -> None:
    ran = False

    async def work() -> None:
        nonlocal ran
        ran = True

    coro = work()
    task = bg.spawn(coro, name="early")
    task.cancel()  # before the loop ever ran it
    with pytest.raises(asyncio.CancelledError):
        await task
    await asyncio.sleep(0)
    assert not ran
    assert inspect.getcoroutinestate(coro) == inspect.CORO_CLOSED
    assert bg.active == 0


async def test_spawn_after_close_closes_the_coroutine_and_returns_a_cancelled_task() -> None:
    tasks = BackgroundTasks(LOG)
    await tasks.close()
    ran = False

    async def work() -> None:
        nonlocal ran
        ran = True

    coro = work()
    task = tasks.spawn(coro, name="late")
    assert task.cancelled()  # already, not on the next loop iteration
    assert inspect.getcoroutinestate(coro) == inspect.CORO_CLOSED
    await asyncio.sleep(0.01)
    assert not ran


async def test_close_is_idempotent_and_waits_with_a_timeout(
    caplog: pytest.LogCaptureFixture,
) -> None:
    tasks = BackgroundTasks(LOG)
    stop = asyncio.Event()

    async def stubborn() -> None:
        # Ignores the first cancellation for a while, like a badly behaved library.
        try:
            await asyncio.sleep(30)
        except asyncio.CancelledError:
            await stop.wait()
            raise

    task = tasks.spawn(stubborn(), name="stubborn")
    await asyncio.sleep(0.01)
    loop = asyncio.get_running_loop()
    with caplog.at_level(logging.WARNING, logger=LOG.name):
        started = loop.time()
        await tasks.close(timeout=0.05)
        assert loop.time() - started < 1.0
    assert any("stubborn" in r.getMessage() for r in caplog.records)
    await tasks.close(timeout=0.01)  # second close is harmless
    stop.set()
    with pytest.raises(asyncio.CancelledError):
        await task


async def test_cancelled_error_from_inside_is_not_a_cancellation(
    bg: BackgroundTasks, caplog: pytest.LogCaptureFixture
) -> None:
    loop = asyncio.get_running_loop()

    async def awaits_a_cancelled_future() -> None:
        fut: asyncio.Future[None] = loop.create_future()
        fut.cancel()
        await fut

    with caplog.at_level(logging.WARNING, logger=LOG.name):
        task = bg.spawn(awaits_a_cancelled_future(), name="inner-cancel")
        assert await task is None
    assert not task.cancelled()


async def test_spawn_without_a_running_loop_closes_the_coroutine() -> None:
    tasks = BackgroundTasks(LOG)

    async def work() -> None:
        return None

    coro = work()

    def outside_loop() -> None:
        with pytest.raises(RuntimeError):
            tasks.spawn(coro, name="no-loop")

    await asyncio.to_thread(outside_loop)
    assert inspect.getcoroutinestate(coro) == inspect.CORO_CLOSED


def test_max_concurrent_must_be_positive() -> None:
    with pytest.raises(ValueError):
        BackgroundTasks(LOG, max_concurrent=0)


# --------------------------------------------------------------------------------------
# every
# --------------------------------------------------------------------------------------


async def test_every_survives_failing_runs(
    bg: BackgroundTasks, caplog: pytest.LogCaptureFixture
) -> None:
    runs = 0

    async def flaky() -> None:
        nonlocal runs
        runs += 1
        if runs in (1, 3):
            raise RuntimeError(f"run {runs} failed")

    with caplog.at_level(logging.ERROR, logger=LOG.name):
        task = bg.every(0.01, flaky, name="flaky-job")
        await wait_until(lambda: runs >= 5)
    assert not task.done()
    failures = [r for r in caplog.records if "flaky-job" in r.getMessage()]
    assert len(failures) >= 2 and all(r.exc_info for r in failures)
    await bg.close()
    assert task.cancelled()


async def test_every_survives_a_cancelled_error_from_inside(bg: BackgroundTasks) -> None:
    loop = asyncio.get_running_loop()
    runs = 0

    async def job() -> None:
        nonlocal runs
        runs += 1
        if runs == 1:
            fut: asyncio.Future[None] = loop.create_future()
            fut.cancel()
            await fut

    bg.every(0.01, job, name="inner-cancel-job")
    await wait_until(lambda: runs >= 3)


async def test_every_honours_the_initial_delay(bg: BackgroundTasks) -> None:
    loop = asyncio.get_running_loop()
    started = loop.time()
    first_run: list[float] = []

    async def job() -> None:
        if not first_run:
            first_run.append(loop.time())

    bg.every(10.0, job, name="delayed", initial_delay_s=0.1)
    await asyncio.sleep(0.03)
    assert not first_run
    await wait_until(lambda: bool(first_run))
    assert first_run[0] - started >= 0.09


async def test_periodic_jobs_do_not_count_against_max_concurrent() -> None:
    tasks = BackgroundTasks(LOG, max_concurrent=1)
    release = asyncio.Event()
    runs = 0

    async def hog() -> None:
        await release.wait()

    async def job() -> None:
        nonlocal runs
        runs += 1

    tasks.spawn(hog(), name="hog")  # takes the only slot
    tasks.every(0.01, job, name="periodic")
    await wait_until(lambda: runs >= 2)
    assert tasks.active == 1  # periodic jobs are not counted
    release.set()
    await tasks.close()


async def test_slow_periodic_runs_never_overlap(bg: BackgroundTasks) -> None:
    running = 0
    peak = 0
    runs = 0

    async def slow_job() -> None:
        nonlocal running, peak, runs
        running += 1
        peak = max(peak, running)
        await asyncio.sleep(0.03)  # longer than the interval
        running -= 1
        runs += 1

    bg.every(0.005, slow_job, name="slow-periodic")
    await wait_until(lambda: runs >= 3)
    assert peak == 1


async def test_every_rejects_a_non_positive_interval(bg: BackgroundTasks) -> None:
    async def job() -> None:
        return None

    with pytest.raises(ValueError):
        bg.every(0, job, name="bad")


async def test_every_after_close_returns_a_cancelled_task() -> None:
    tasks = BackgroundTasks(LOG)
    await tasks.close()

    async def job() -> None:
        return None

    assert tasks.every(1.0, job, name="late").cancelled()


# --------------------------------------------------------------------------------------
# SingleFlight
# --------------------------------------------------------------------------------------


def counting(
    result: Any, gate: asyncio.Event | None = None
) -> tuple[Callable[[], Awaitable[Any]], list[int]]:
    calls: list[int] = []

    async def fn() -> Any:
        calls.append(1)
        if gate is not None:
            await gate.wait()
        return result

    return fn, calls


async def test_concurrent_calls_share_one_execution() -> None:
    flight = SingleFlight()
    gate = asyncio.Event()
    fn, calls = counting("value", gate)
    waiters = [asyncio.create_task(flight.run("k", fn)) for _ in range(10)]
    await asyncio.sleep(0.01)
    assert flight.in_flight("k")
    gate.set()
    assert await asyncio.gather(*waiters) == ["value"] * 10
    assert len(calls) == 1


async def test_task_removes_itself_when_done() -> None:
    flight = SingleFlight()
    fn, calls = counting(1)
    assert await flight.run("k", fn) == 1
    await asyncio.sleep(0)  # done callbacks run on the next iteration
    assert not flight.in_flight("k")
    assert await flight.run("k", fn) == 1
    assert len(calls) == 2


async def test_task_returns_the_in_flight_task() -> None:
    flight = SingleFlight()
    gate = asyncio.Event()
    fn, calls = counting("x", gate)
    first = flight.task("k", fn)
    second = flight.task("k", fn)
    assert first is second
    other = flight.task("other", fn)
    assert other is not first
    gate.set()
    assert await first == "x" and await other == "x"
    assert len(calls) == 2


async def test_cancelling_one_waiter_never_cancels_the_shared_work() -> None:
    flight = SingleFlight()
    gate = asyncio.Event()
    fn, calls = counting("done", gate)
    impatient = asyncio.create_task(flight.run("k", fn))
    patient = asyncio.create_task(flight.run("k", fn))
    await asyncio.sleep(0.01)
    impatient.cancel()
    with pytest.raises(asyncio.CancelledError):
        await impatient
    assert flight.in_flight("k")
    gate.set()
    assert await patient == "done"
    assert len(calls) == 1


async def test_deadline_on_a_waiter_leaves_the_work_running() -> None:
    flight = SingleFlight()
    gate = asyncio.Event()
    fn, _calls = counting("late", gate)
    with pytest.raises(TimeoutError):
        await asyncio.wait_for(flight.run("k", fn), 0.02)
    task = flight.task("k", fn)
    assert not task.done()
    gate.set()
    assert await task == "late"


async def test_errors_reach_every_waiter_and_are_not_remembered() -> None:
    flight = SingleFlight()
    gate = asyncio.Event()
    calls = 0

    async def failing() -> None:
        nonlocal calls
        calls += 1
        await gate.wait()
        raise LookupError("nope")

    waiters = [asyncio.create_task(flight.run("k", failing)) for _ in range(3)]
    await asyncio.sleep(0.01)
    gate.set()
    results = await asyncio.gather(*waiters, return_exceptions=True)
    assert all(isinstance(r, LookupError) for r in results)
    await asyncio.sleep(0)
    with pytest.raises(LookupError):
        await flight.run("k", failing)
    assert calls == 2


async def test_synchronous_raise_in_fn_lands_in_the_task() -> None:
    flight = SingleFlight()

    def broken() -> Awaitable[None]:
        raise KeyError("sync")

    task = flight.task("k", broken)  # does not raise here
    with pytest.raises(KeyError):
        await task


async def test_unobserved_failure_is_not_reported_as_never_retrieved(
    caplog: pytest.LogCaptureFixture,
) -> None:
    flight = SingleFlight()

    async def failing() -> None:
        raise LookupError("nobody is listening")

    with caplog.at_level(logging.ERROR, logger="asyncio"):
        task = flight.task("k", failing)
        await asyncio.wait({task})
        await asyncio.sleep(0)
        del task
        gc.collect()
    assert "never retrieved" not in caplog.text
