"""ResolverChain phase 2: the prepare loop (order, handles(), NotAcquirable versus transient
failures, backoff, max_attempts, retry_after), acquisition_jobs persistence and
requeue_due() across chain instances, on_outcome, per-resolver settings and context
services, eager acquisition and stats()."""

from __future__ import annotations

import asyncio
import functools
import logging
import math
import sqlite3
import time
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping
from pathlib import Path
from typing import Any, ClassVar, cast

import pytest
from pydantic import BaseModel, ConfigDict

from hub.config import HubConfig, ResolveConfig
from hub.core.background import BackgroundTasks
from hub.core.models import Track
from hub.providers.base import SecretsView
from hub.resolve.audio_cache import AudioCache, AudioCacheResolver
from hub.resolve.base import (
    AcquisitionFailed,
    AudioCacheAPI,
    BaseResolver,
    NotAcquirable,
    ResolverContext,
)
from hub.resolve.chain import (
    MAX_NOTE_CHARS,
    MAX_RETRY_DELAY_S,
    PrepareOutcome,
    ResolverChain,
)
from hub.storage.db import Database
from hub.storage.secrets import SecretsStore
from tests.fakes import FakeClock, sample_track, thread_runner
from tests.test_local_tags import copy_tone

Event = tuple[str, ...]
LOGGER = "test.chain.phase2"
STORE = "store"  # an Acquirer step: put audio for the track in the (fake) cache
T0 = FakeClock().time()

YT = sample_track("youtube", "abc")


# --------------------------------------------------------------------------------------
# Fakes
# --------------------------------------------------------------------------------------


class FakeSource:
    def __init__(
        self, size: int = 1000, tag: str = "", ext: str = "mp3", mime: str = "audio/mpeg"
    ) -> None:
        self.size = size
        self.ext = ext
        self.mime = mime
        self.tag = tag

    @property
    def locator(self) -> dict[str, Any]:
        return {"size": self.size, "tag": self.tag}

    async def open_range(self, start: int, end: int) -> AsyncIterator[bytes]:
        yield b"\0" * (end - start + 1)


class Shelf:
    """The fake audio cache: sources by track ref. It outlives chains, like the real one."""

    def __init__(self) -> None:
        self.sources: dict[str, FakeSource] = {}


class FakeCache:
    """The ``cache`` resolver over a Shelf. It has no handles(): the chain treats that as
    True."""

    id = "cache"

    def __init__(self, shelf: Shelf, events: list[Event]) -> None:
        self.shelf = shelf
        self.events = events

    async def start(self, ctx: ResolverContext) -> None:
        self.ctx = ctx

    async def stop(self) -> None:
        return None

    async def resolve(self, track: Track) -> FakeSource | None:
        self.events.append(("resolve", self.id, track.ref))
        return self.shelf.sources.get(track.ref)

    async def prepare(self, track: Track) -> None:
        self.events.append(("prepare", self.id, track.ref))

    async def reopen(self, locator: dict[str, Any]) -> None:
        return None


class Acquirer:
    """An acquiring resolver. Each prepare() takes the next of ``steps`` (the last one
    repeats): an exception to raise, STORE to put audio on the shelf, or None to do
    nothing. It first waits for ``gate`` and for ``gates[track.ref]`` when given."""

    config_model: ClassVar[type[BaseModel] | None] = None

    def __init__(
        self,
        rid: str,
        shelf: Shelf,
        events: list[Event],
        *steps: BaseException | str | None,
        handles: bool | BaseException = True,
        gate: asyncio.Event | None = None,
        gates: Mapping[str, asyncio.Event] | None = None,
    ) -> None:
        self.id = rid
        self.shelf = shelf
        self.events = events
        self.steps = list(steps) or [None]
        self.handles_result = handles
        self.gate = gate
        self.gates = dict(gates or {})
        self.prepared: list[str] = []
        self.cancelled = False
        self.ctx: ResolverContext | None = None

    def handles(self, track: Track) -> bool:
        if isinstance(self.handles_result, BaseException):
            raise self.handles_result
        return self.handles_result

    async def start(self, ctx: ResolverContext) -> None:
        self.ctx = ctx

    async def stop(self) -> None:
        return None

    async def resolve(self, track: Track) -> None:
        return None  # the cache serves what prepare() stored

    async def prepare(self, track: Track) -> None:
        self.events.append(("prepare", self.id, track.ref))
        self.prepared.append(track.ref)
        step = self.steps.pop(0) if len(self.steps) > 1 else self.steps[0]
        try:
            for gate in (self.gate, self.gates.get(track.ref)):
                if gate is not None:
                    await gate.wait()
        except asyncio.CancelledError:
            self.cancelled = True
            raise
        if isinstance(step, BaseException):
            raise step
        if step == STORE:
            self.shelf.sources[track.ref] = FakeSource(tag=self.id)

    async def reopen(self, locator: dict[str, Any]) -> None:
        return None


class EagerAcquirer(Acquirer):
    def __init__(
        self,
        rid: str,
        shelf: Shelf,
        events: list[Event],
        *,
        result: Any = None,
        error: BaseException | None = None,
        delay: float = 0.0,
        handles: bool | BaseException = True,
    ) -> None:
        super().__init__(rid, shelf, events, handles=handles)
        self.eager_result = result
        self.eager_error = error
        self.eager_delay = delay
        self.budgets: list[float] = []
        self.eager_cancelled = False

    async def eager(self, track: Track, budget_s: float) -> Any:
        self.events.append(("eager", self.id, track.ref))
        self.budgets.append(budget_s)
        try:
            await asyncio.sleep(self.eager_delay)
        except asyncio.CancelledError:
            self.eager_cancelled = True
            raise
        if self.eager_error is not None:
            raise self.eager_error
        return self.eager_result


class Knobs(BaseModel):
    model_config = ConfigDict(extra="forbid")

    level: int = 1
    mode: str = "normal"


class Tunable(Acquirer):
    config_model = Knobs


class SharesAccount(Acquirer):
    """Uses the zz-shared account."""

    secrets_namespace: ClassVar[str] = "zz-shared"


class EmptyNamespace(Acquirer):
    secrets_namespace = ""


class NumberNamespace(Acquirer):
    secrets_namespace = 42


class RaisingNamespace(Acquirer):
    @property
    def secrets_namespace(self) -> str:
        raise RuntimeError("bug")


class ToneAcquirer(BaseResolver):
    """Acquires a test tone into the shared audio cache, the way ytdlp does."""

    id = "tone"

    def handles(self, track: Track) -> bool:
        return track.provider == "youtube"

    async def prepare(self, track: Track) -> None:
        cache = self.ctx.audio_cache
        if cache is None:
            raise NotAcquirable("no audio cache")
        work = await asyncio.to_thread(cache.work_dir)
        path = await asyncio.to_thread(copy_tone, "mp3", work / "tone.mp3")
        await cache.store(track.ref, path, ext="mp3", source=f"tone:{track.key}", via=self.id)


class Recorder:
    """An async on_outcome callback that remembers every call."""

    def __init__(self) -> None:
        self.calls: list[tuple[Track, PrepareOutcome]] = []

    async def __call__(self, track: Track, outcome: PrepareOutcome) -> None:
        self.calls.append((track, outcome))

    def last(self, ref: str) -> PrepareOutcome:
        return [outcome for track, outcome in self.calls if track.ref == ref][-1]


# --------------------------------------------------------------------------------------
# Helpers and fixtures
# --------------------------------------------------------------------------------------


def make_config(
    order: list[str], *, resolvers: Mapping[str, dict[str, Any]] | None = None, **resolve: Any
) -> HubConfig:
    return HubConfig(resolve=ResolveConfig(order=order, **resolve), resolvers=dict(resolvers or {}))


def _same(resolver: Any) -> Any:
    return resolver


def ctx_of(resolver: Acquirer | FakeCache) -> ResolverContext:
    ctx = resolver.ctx
    assert ctx is not None, f"{resolver.id} was not started"
    return ctx


def secrets_of(resolver: Acquirer) -> SecretsView:
    secrets = ctx_of(resolver).secrets
    assert secrets is not None, f"{resolver.id} has no secrets"
    return secrets


async def job_rows(db: Database) -> dict[str, dict[str, Any]]:
    rows = await db.fetchall("SELECT * FROM acquisition_jobs")
    return {row["track_ref"]: dict(row) for row in rows}


async def put_row(
    db: Database, ref: str, status: str, *, attempts: int = 0, next_attempt_at: float | None = None
) -> None:
    """A row as an earlier process left it."""
    await db.execute(
        "INSERT INTO acquisition_jobs (track_ref, status, attempts, next_attempt_at, updated_at)"
        " VALUES (?, ?, ?, ?, ?)",
        (ref, status, attempts, next_attempt_at, T0 - 3600),
    )


async def until(condition: Callable[[], bool], timeout: float = 3.0) -> None:
    deadline = time.monotonic() + timeout
    for _ in range(100_000):
        if condition():
            return
        if time.monotonic() > deadline:
            break
        await asyncio.sleep(0.005)
    raise AssertionError("condition not met in time")


async def prepare(chain: ResolverChain, recorder: Recorder, track: Track) -> PrepareOutcome:
    assert chain.enqueue_prepare(track)
    await chain.drain(timeout=5)
    return recorder.last(track.ref)


@pytest.fixture
async def db(tmp_path: Path) -> AsyncIterator[Database]:
    database = Database(tmp_path / "hub.sqlite3")
    await database.open()
    try:
        yield database
    finally:
        await database.close()


@pytest.fixture
async def make_chain(tmp_path: Path, db: Database) -> AsyncIterator[Callable[..., ResolverChain]]:
    """Builds chains over the given resolver instances; all are stopped before the database
    closes."""
    made: list[ResolverChain] = []

    def make(
        resolvers: Mapping[str, Any],
        *,
        config: HubConfig | None = None,
        clock: FakeClock | None = None,
        **kwargs: Any,
    ) -> ResolverChain:
        chain = ResolverChain(
            config=config or make_config(list(resolvers)),
            clock=clock or FakeClock(),
            log=logging.getLogger(LOGGER),
            runner=thread_runner,
            data_dir=tmp_path / "data",
            background=cast(BackgroundTasks, object()),  # the chain owns its workers
            index_for=lambda provider: None,
            factories={rid: functools.partial(_same, r) for rid, r in resolvers.items()},
            **kwargs,
        )
        made.append(chain)
        return chain

    yield make
    for chain in made:
        await chain.stop()


# --------------------------------------------------------------------------------------
# The prepare loop
# --------------------------------------------------------------------------------------


async def test_prepare_walks_the_order_and_skips_what_does_not_handle_the_track(
    make_chain: Callable[..., ResolverChain],
) -> None:
    shelf, recorder = Shelf(), Recorder()
    events: list[Event] = []
    skip = Acquirer("skip", shelf, events, STORE, handles=False)
    refuse = Acquirer("refuse", shelf, events, NotAcquirable("unsupported"))
    fetch = Acquirer("fetch", shelf, events, STORE)
    late = Acquirer("late", shelf, events, STORE)
    resolvers = {"cache": FakeCache(shelf, events), "skip": skip, "refuse": refuse}
    chain = make_chain({**resolvers, "fetch": fetch, "late": late}, on_outcome=recorder)
    await chain.start()
    outcome = await prepare(chain, recorder, YT)
    assert outcome == PrepareOutcome(YT.ref, "resolved", "fetch", None, 1, None)
    assert [e for e in events if e[0] == "prepare"] == [
        ("prepare", "cache", YT.ref),  # no handles() method: asked like the rest
        ("prepare", "refuse", YT.ref),
        ("prepare", "fetch", YT.ref),
    ]
    # Resolved first, then again after each prepare(), stopping at the first hit.
    assert [e[0] for e in events] == ["resolve", *["prepare", "resolve"] * 3]
    assert skip.prepared == [] and late.prepared == []


async def test_a_resolvable_track_needs_no_prepare(
    make_chain: Callable[..., ResolverChain],
) -> None:
    shelf, recorder = Shelf(), Recorder()
    events: list[Event] = []
    shelf.sources[YT.ref] = FakeSource(tag="cache")
    chain = make_chain(
        {"cache": FakeCache(shelf, events), "fetch": Acquirer("fetch", shelf, events, STORE)},
        on_outcome=recorder,
    )
    await chain.start()
    outcome = await prepare(chain, recorder, YT)
    assert outcome == PrepareOutcome(YT.ref, "resolved", "cache", None, 1, None)
    assert not [e for e in events if e[0] == "prepare"]


async def test_refusals_from_every_resolver_are_final(
    make_chain: Callable[..., ResolverChain], db: Database
) -> None:
    shelf, recorder, clock = Shelf(), Recorder(), FakeClock()
    events: list[Event] = []
    chain = make_chain(
        {
            "cache": FakeCache(shelf, events),
            "a": Acquirer("a", shelf, events, NotAcquirable("not a YouTube video")),
            "b": Acquirer("b", shelf, events, NotAcquirable("no confident match")),
        },
        clock=clock,
        db=db,
        on_outcome=recorder,
    )
    await chain.start()
    outcome = await prepare(chain, recorder, YT)
    note = "a: not a YouTube video; b: no confident match"
    assert outcome == PrepareOutcome(YT.ref, "not_acquirable", "b", note, 1, None)
    row = (await job_rows(db))[YT.ref]
    assert row == {
        "track_ref": YT.ref,
        "status": "gave_up",
        "attempts": 1,
        "next_attempt_at": None,
        "last_resolver": "b",
        "last_error": note,
        "updated_at": T0,
    }
    clock.advance(30 * 24 * 3600)
    assert await chain.requeue_due() == 0


async def test_not_acquirable_when_no_resolver_can_help(
    make_chain: Callable[..., ResolverChain],
) -> None:
    shelf, recorder = Shelf(), Recorder()
    events: list[Event] = []
    chain = make_chain(
        {"other": Acquirer("other", shelf, events, STORE, handles=False)}, on_outcome=recorder
    )
    await chain.start()
    outcome = await prepare(chain, recorder, YT)
    assert outcome == PrepareOutcome(
        YT.ref, "not_acquirable", None, "no resolver handles this track", 1, None
    )
    assert events == []

    # prepare() returning without making the track resolvable is no reason to retry.
    idle = make_chain({"cache": FakeCache(shelf, events)}, on_outcome=recorder)
    await idle.start()
    outcome = await prepare(idle, recorder, YT)
    assert (outcome.status, outcome.note) == (
        "not_acquirable",
        "no resolver acquired it (tried cache)",
    )

    nobody = make_chain({}, on_outcome=recorder)
    await nobody.start()
    assert (await prepare(nobody, recorder, YT)).status == "not_acquirable"


async def test_transient_failures_are_retried_with_exponential_backoff(
    make_chain: Callable[..., ResolverChain], db: Database
) -> None:
    shelf, recorder, clock = Shelf(), Recorder(), FakeClock()
    events: list[Event] = []
    flaky = Acquirer("flaky", shelf, events, AcquisitionFailed("HTTP 503"))
    chain = make_chain(
        {
            "cache": FakeCache(shelf, events),
            "refuse": Acquirer("refuse", shelf, events, NotAcquirable("no match")),
            "flaky": flaky,
        },
        config=make_config(["cache", "refuse", "flaky"], retry_base_s=300, max_attempts=5),
        clock=clock,
        db=db,
        on_outcome=recorder,
    )
    await chain.start()
    note = "refuse: no match; flaky: HTTP 503"
    outcome = await prepare(chain, recorder, YT)
    assert outcome == PrepareOutcome(YT.ref, "retrying", "flaky", note, 1, T0 + 300)
    row = (await job_rows(db))[YT.ref]
    assert (row["status"], row["attempts"], row["next_attempt_at"]) == ("failed", 1, T0 + 300)
    assert (row["last_resolver"], row["last_error"]) == ("flaky", note)
    assert chain.stats()["next_retry_at"] == T0 + 300

    assert await chain.requeue_due() == 0
    clock.advance(299)
    assert await chain.requeue_due() == 0
    clock.advance(1)
    assert await chain.requeue_due() == 1
    await chain.drain(timeout=5)
    assert recorder.last(YT.ref) == PrepareOutcome(
        YT.ref, "retrying", "flaky", note, 2, clock.time() + 600
    )
    clock.advance(600)
    assert await chain.requeue_due() == 1
    await chain.drain(timeout=5)
    third = recorder.last(YT.ref)
    assert (third.attempts, third.next_attempt_at) == (3, clock.time() + 1200)
    assert flaky.prepared == [YT.ref] * 3
    assert (await job_rows(db))[YT.ref]["attempts"] == 3


async def test_timeouts_and_unexpected_errors_are_transient(
    make_chain: Callable[..., ResolverChain],
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    monkeypatch.setattr(ResolverChain, "prepare_timeout_s", 0.05)
    shelf, recorder = Shelf(), Recorder()
    events: list[Event] = []
    hang = Acquirer("hang", shelf, events, gate=asyncio.Event())  # never opens
    boom = Acquirer("boom", shelf, events, RuntimeError("kaput"))
    chain = make_chain({"hang": hang, "boom": boom}, on_outcome=recorder)
    await chain.start()
    with caplog.at_level(logging.WARNING, logger=LOGGER):
        outcome = await prepare(chain, recorder, YT)
    assert (outcome.status, outcome.resolver) == ("retrying", "boom")
    assert outcome.note == "hang: timed out; boom: RuntimeError: kaput"
    assert hang.cancelled
    boom_records = [r for r in caplog.records if "'boom'" in r.getMessage()]
    assert boom_records and boom_records[0].exc_info is not None  # with its traceback


async def test_a_failing_handles_counts_as_transient(
    make_chain: Callable[..., ResolverChain], caplog: pytest.LogCaptureFixture
) -> None:
    shelf, recorder = Shelf(), Recorder()
    events: list[Event] = []
    broken = Acquirer("broken", shelf, events, STORE, handles=RuntimeError("bug"))
    refuse = Acquirer("refuse", shelf, events, NotAcquirable("no match"))
    chain = make_chain({"broken": broken, "refuse": refuse}, on_outcome=recorder)
    await chain.start()
    with caplog.at_level(logging.WARNING, logger=LOGGER):
        outcome = await prepare(chain, recorder, YT)
    assert (outcome.status, outcome.resolver) == ("retrying", "broken")
    assert outcome.note == "broken: handles() failed; refuse: no match"
    assert broken.prepared == [] and refuse.prepared == [YT.ref]
    assert any("handles()" in r.getMessage() and r.exc_info for r in caplog.records)


async def test_gives_up_after_max_attempts_and_a_new_request_starts_over(
    make_chain: Callable[..., ResolverChain], db: Database
) -> None:
    shelf, recorder, clock = Shelf(), Recorder(), FakeClock()
    events: list[Event] = []
    flaky = Acquirer("flaky", shelf, events, AcquisitionFailed("timeout"))
    chain = make_chain(
        {"flaky": flaky},
        config=make_config(["flaky"], max_attempts=2, retry_base_s=10),
        clock=clock,
        db=db,
        on_outcome=recorder,
    )
    await chain.start()
    first = await prepare(chain, recorder, YT)
    assert (first.status, first.attempts, first.next_attempt_at) == ("retrying", 1, T0 + 10)
    clock.advance(10)
    assert await chain.requeue_due() == 1
    await chain.drain(timeout=5)
    second = recorder.last(YT.ref)
    assert second == PrepareOutcome(YT.ref, "gave_up", "flaky", "flaky: timeout", 2, None)
    row = (await job_rows(db))[YT.ref]
    assert (row["status"], row["attempts"], row["next_attempt_at"]) == ("gave_up", 2, None)
    clock.advance(10**6)
    assert await chain.requeue_due() == 0
    # Requested again (GetTrack on a Wanted track): a fresh start with new attempts.
    third = await prepare(chain, recorder, YT)
    assert (third.status, third.attempts) == ("retrying", 1)
    assert flaky.prepared == [YT.ref] * 3


@pytest.mark.parametrize(
    ("retry_after", "delay"),
    [
        (5000.0, 5000.0),  # longer than the backoff: it wins
        (10.0, 300.0),  # shorter: the backoff wins
        (None, 300.0),
        (-5.0, 300.0),
        (math.nan, 300.0),
        (math.inf, 300.0),
        (1e12, MAX_RETRY_DELAY_S),  # capped
    ],
)
async def test_retry_after_is_honoured_when_longer(
    make_chain: Callable[..., ResolverChain], retry_after: float | None, delay: float
) -> None:
    shelf, recorder = Shelf(), Recorder()
    events: list[Event] = []
    limited = Acquirer("limited", shelf, events, AcquisitionFailed("429", retry_after=retry_after))
    chain = make_chain(
        {"limited": limited},
        config=make_config(["limited"], retry_base_s=300),
        on_outcome=recorder,
    )
    await chain.start()
    outcome = await prepare(chain, recorder, YT)
    assert outcome.next_attempt_at == T0 + delay


async def test_the_longest_retry_after_of_a_run_counts(
    make_chain: Callable[..., ResolverChain],
) -> None:
    shelf, recorder = Shelf(), Recorder()
    events: list[Event] = []
    chain = make_chain(
        {
            "a": Acquirer("a", shelf, events, AcquisitionFailed("busy", retry_after=900)),
            "b": Acquirer("b", shelf, events, AcquisitionFailed("busy", retry_after=100)),
        },
        config=make_config(["a", "b"], retry_base_s=300),
        on_outcome=recorder,
    )
    await chain.start()
    outcome = await prepare(chain, recorder, YT)
    assert (outcome.resolver, outcome.next_attempt_at) == ("b", T0 + 900)


async def test_a_request_during_backoff_waits_for_the_retry(
    make_chain: Callable[..., ResolverChain],
) -> None:
    shelf, recorder, clock = Shelf(), Recorder(), FakeClock()
    events: list[Event] = []
    flaky = Acquirer("flaky", shelf, events, AcquisitionFailed("HTTP 429", retry_after=600), STORE)
    chain = make_chain(  # no database: jobs and backoff live in memory
        {"cache": FakeCache(shelf, events), "flaky": flaky}, clock=clock, on_outcome=recorder
    )
    await chain.start()
    assert (await prepare(chain, recorder, YT)).next_attempt_at == T0 + 600
    assert chain.enqueue_prepare(YT)  # accepted: a retry is scheduled ...
    await chain.drain(timeout=5)
    assert flaky.prepared == [YT.ref]  # ... and Retry-After holds
    clock.advance(600)
    assert chain.enqueue_prepare(YT)  # due: runs now, keeping its attempts
    await chain.drain(timeout=5)
    assert recorder.last(YT.ref) == PrepareOutcome(YT.ref, "resolved", "flaky", None, 2, None)


async def test_a_track_is_never_queued_twice(
    make_chain: Callable[..., ResolverChain], db: Database
) -> None:
    shelf, recorder = Shelf(), Recorder()
    events: list[Event] = []
    other = sample_track("youtube", "other")
    gates = {other.ref: asyncio.Event(), YT.ref: asyncio.Event()}
    fetch = Acquirer("fetch", shelf, events, STORE, gates=gates)
    chain = make_chain(
        {"cache": FakeCache(shelf, events), "fetch": fetch},
        db=db,
        on_outcome=recorder,
        prepare_workers=1,
    )
    await chain.start()
    assert chain.enqueue_prepare(other)  # occupies the only worker
    await until(lambda: fetch.prepared == [other.ref])
    assert all(chain.enqueue_prepare(YT) for _ in range(3))  # queued once
    assert chain.stats()["queue_depth"] == 1
    gates[other.ref].set()
    await until(lambda: fetch.prepared == [other.ref, YT.ref])
    assert all(chain.enqueue_prepare(YT) for _ in range(3))  # being prepared
    assert (chain.stats()["queue_depth"], chain.stats()["in_flight"]) == (0, 1)
    gates[YT.ref].set()
    await chain.drain(timeout=5)
    assert fetch.prepared == [other.ref, YT.ref]
    assert recorder.last(YT.ref).status == "resolved"
    assert set(await job_rows(db)) == {other.ref, YT.ref}

    # A finished job may run again (its audio may be gone), with fresh attempts.
    del shelf.sources[YT.ref]
    assert chain.enqueue_prepare(YT)
    await chain.drain(timeout=5)
    assert fetch.prepared == [other.ref, YT.ref, YT.ref]
    assert recorder.last(YT.ref) == PrepareOutcome(YT.ref, "resolved", "fetch", None, 1, None)


# --------------------------------------------------------------------------------------
# Persistence and requeue_due()
# --------------------------------------------------------------------------------------


async def test_a_retry_survives_a_restart(
    make_chain: Callable[..., ResolverChain], db: Database
) -> None:
    shelf, recorder, clock = Shelf(), Recorder(), FakeClock()
    events: list[Event] = []
    config = make_config(["cache", "fetch"], retry_base_s=300)
    first = make_chain(
        {
            "cache": FakeCache(shelf, events),
            "fetch": Acquirer("fetch", shelf, events, AcquisitionFailed("network is down")),
        },
        config=config,
        clock=clock,
        db=db,
        on_outcome=recorder,
    )
    await first.start()
    assert (await prepare(first, recorder, YT)).status == "retrying"
    await first.stop()
    clock.advance(300)  # due now ...
    assert await first.requeue_due() == 0  # ... but a stopped chain queues nothing
    clock.advance(-300)  # back to before the retry is due

    looked_up: list[str] = []

    async def lookup(ref: str) -> Track | None:
        looked_up.append(ref)
        return {YT.ref: YT}.get(ref)

    fetch = Acquirer("fetch", shelf, events, STORE)
    second = make_chain(
        {"cache": FakeCache(shelf, events), "fetch": fetch},
        config=config,
        clock=clock,
        db=db,
        track_lookup=lookup,
        on_outcome=recorder,
    )
    await second.start()
    assert second.stats()["jobs"]["failed"] == 1
    assert second.stats()["next_retry_at"] == T0 + 300
    assert await second.requeue_due() == 0  # not due yet
    clock.advance(300)
    assert await second.requeue_due() == 1
    await second.drain(timeout=5)
    assert looked_up == [YT.ref]
    outcome = recorder.last(YT.ref)
    assert outcome == PrepareOutcome(YT.ref, "resolved", "fetch", None, 2, None)
    row = (await job_rows(db))[YT.ref]
    assert (row["status"], row["attempts"], row["last_resolver"], row["last_error"]) == (
        "done",
        2,
        "fetch",
        None,
    )


async def test_an_interrupted_job_resumes_in_the_next_process(
    make_chain: Callable[..., ResolverChain], db: Database
) -> None:
    shelf, recorder, clock = Shelf(), Recorder(), FakeClock()
    events: list[Event] = []
    stuck = Acquirer("fetch", shelf, events, STORE, gate=asyncio.Event())  # never opens
    first = make_chain({"cache": FakeCache(shelf, events), "fetch": stuck}, clock=clock, db=db)
    await first.start()
    assert first.enqueue_prepare(YT)
    await until(lambda: stuck.prepared == [YT.ref])
    row = (await job_rows(db))[YT.ref]
    assert (row["status"], row["attempts"]) == ("running", 1)
    await first.stop()  # the process goes away mid-download
    assert stuck.cancelled
    assert (await job_rows(db))[YT.ref]["status"] == "running"

    async def lookup(ref: str) -> Track | None:
        return YT if ref == YT.ref else None

    fetch = Acquirer("fetch", shelf, events, STORE)
    second = make_chain(
        {"cache": FakeCache(shelf, events), "fetch": fetch},
        clock=clock,
        db=db,
        track_lookup=lookup,
        on_outcome=recorder,
    )
    await second.start()
    assert second.stats()["jobs"]["running"] == 1  # as the database says
    assert await second.requeue_due() == 1
    await second.drain(timeout=5)
    assert recorder.last(YT.ref) == PrepareOutcome(YT.ref, "resolved", "fetch", None, 2, None)
    assert await second.requeue_due() == 0


async def test_requeue_restarts_stored_jobs_that_are_due(
    make_chain: Callable[..., ResolverChain], db: Database
) -> None:
    shelf, recorder, clock = Shelf(), Recorder(), FakeClock()
    events: list[Event] = []
    tracks = {t.ref: t for t in (sample_track("youtube", k) for k in ("run", "queue", "due"))}
    looked_up: list[str] = []

    async def lookup(ref: str) -> Track | None:
        looked_up.append(ref)
        return tracks.get(ref)  # "youtube:gone" is no longer known

    await put_row(db, "youtube:run", "running", attempts=1)
    await put_row(db, "youtube:queue", "queued", attempts=0)
    await put_row(db, "youtube:due", "failed", attempts=2, next_attempt_at=T0 - 1)
    await put_row(db, "youtube:later", "failed", attempts=1, next_attempt_at=T0 + 60)
    await put_row(db, "youtube:gone", "running", attempts=1)
    await put_row(db, "youtube:done", "done", attempts=1)
    fetch = Acquirer("fetch", shelf, events, STORE)
    chain = make_chain(
        {"cache": FakeCache(shelf, events), "fetch": fetch},
        clock=clock,
        db=db,
        track_lookup=lookup,
        on_outcome=recorder,
        prepare_workers=1,
    )
    await chain.start()
    assert chain.stats()["jobs"] == {
        "queued": 1,
        "running": 2,
        "done": 1,
        "failed": 2,
        "gave_up": 0,
    }
    assert await chain.requeue_due() == 3
    await chain.drain(timeout=5)
    # Interrupted jobs first, then due retries; nothing that is not due is touched.
    assert fetch.prepared == ["youtube:queue", "youtube:run", "youtube:due"]
    assert sorted(looked_up) == ["youtube:due", "youtube:gone", "youtube:queue", "youtube:run"]
    attempts = {ref: recorder.last(ref).attempts for ref in tracks}
    assert attempts == {"youtube:run": 2, "youtube:queue": 1, "youtube:due": 3}
    stored = await job_rows(db)
    assert stored["youtube:gone"]["status"] == "gave_up"
    assert stored["youtube:gone"]["last_error"] == "the track is no longer known"
    assert (stored["youtube:later"]["status"], stored["youtube:later"]["attempts"]) == ("failed", 1)
    assert stored["youtube:done"]["status"] == "done"
    assert chain.stats()["jobs"] == {
        "queued": 0,
        "running": 0,
        "done": 4,
        "failed": 1,
        "gave_up": 1,
    }
    assert await chain.requeue_due() == 0


async def test_requeue_stops_when_the_queue_is_full(
    make_chain: Callable[..., ResolverChain], db: Database
) -> None:
    shelf, clock = Shelf(), FakeClock()
    events: list[Event] = []
    busy = sample_track("youtube", "busy")
    tracks = {t.ref: t for t in (sample_track("youtube", k) for k in ("a", "b", "c"))}
    looked_up: list[str] = []

    async def lookup(ref: str) -> Track | None:
        looked_up.append(ref)
        return tracks.get(ref)

    for ref in tracks:
        await put_row(db, ref, "queued")
    gates = {busy.ref: asyncio.Event()}
    fetch = Acquirer("fetch", shelf, events, STORE, gates=gates)
    chain = make_chain(
        {"cache": FakeCache(shelf, events), "fetch": fetch},
        clock=clock,
        db=db,
        track_lookup=lookup,
        prepare_workers=1,
        prepare_queue_size=1,
    )
    await chain.start()
    assert chain.enqueue_prepare(busy)
    await until(lambda: fetch.prepared == [busy.ref])
    assert await chain.requeue_due() == 1  # one slot: the others stay due ...
    assert looked_up == ["youtube:a"]  # ... and are not even looked up
    gates[busy.ref].set()
    await chain.drain(timeout=5)
    for _ in range(2):
        assert await chain.requeue_due() == 1
        await chain.drain(timeout=5)
    assert fetch.prepared == [busy.ref, "youtube:a", "youtube:b", "youtube:c"]
    assert looked_up == ["youtube:a", "youtube:b", "youtube:c"]


async def test_a_queue_that_fills_during_a_lookup_ends_the_requeue(
    make_chain: Callable[..., ResolverChain], db: Database
) -> None:
    shelf = Shelf()
    events: list[Event] = []
    busy, other = sample_track("youtube", "busy"), sample_track("youtube", "other")
    tracks = {t.ref: t for t in (sample_track("youtube", k) for k in ("a", "b"))}
    looked_up: list[str] = []

    async def lookup(ref: str) -> Track | None:
        looked_up.append(ref)
        if looked_up == ["youtube:a"]:
            assert chain.enqueue_prepare(other)  # a GetTrack takes the last slot meanwhile
        return tracks.get(ref)

    for ref in tracks:
        await put_row(db, ref, "queued")
    gates = {busy.ref: asyncio.Event()}
    fetch = Acquirer("fetch", shelf, events, STORE, gates=gates)
    chain = make_chain(
        {"cache": FakeCache(shelf, events), "fetch": fetch},
        db=db,
        track_lookup=lookup,
        prepare_workers=1,
        prepare_queue_size=1,
    )
    await chain.start()
    assert chain.enqueue_prepare(busy)
    await until(lambda: fetch.prepared == [busy.ref])
    assert await chain.requeue_due() == 0
    assert looked_up == ["youtube:a"]  # it stopped there
    assert (await job_rows(db))["youtube:a"]["status"] == "queued"  # still due
    gates[busy.ref].set()
    await chain.drain(timeout=5)
    for _ in range(2):
        assert await chain.requeue_due() == 1
        await chain.drain(timeout=5)
    assert fetch.prepared == [busy.ref, other.ref, "youtube:a", "youtube:b"]


async def test_stored_jobs_wait_without_a_track_lookup(
    make_chain: Callable[..., ResolverChain],
    db: Database,
    caplog: pytest.LogCaptureFixture,
) -> None:
    shelf, recorder = Shelf(), Recorder()
    events: list[Event] = []
    await put_row(db, YT.ref, "running", attempts=1)
    chain = make_chain(
        {"cache": FakeCache(shelf, events), "fetch": Acquirer("fetch", shelf, events, STORE)},
        db=db,
        on_outcome=recorder,
    )
    await chain.start()
    with caplog.at_level(logging.WARNING, logger=LOGGER):
        assert await chain.requeue_due() == 0
        assert await chain.requeue_due() == 0
    assert sum("track_lookup" in r.getMessage() for r in caplog.records) == 1  # said once
    assert (await job_rows(db))[YT.ref]["status"] == "running"
    # A request for the track still restarts it, keeping the attempt it used.
    outcome = await prepare(chain, recorder, YT)
    assert (outcome.status, outcome.attempts) == ("resolved", 2)


async def test_the_loop_goes_on_when_the_database_fails(
    make_chain: Callable[..., ResolverChain],
    db: Database,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    async def broken_execute(sql: str, params: Any = ()) -> Any:
        raise sqlite3.OperationalError("disk I/O error")

    monkeypatch.setattr(db, "execute", broken_execute)
    shelf, recorder = Shelf(), Recorder()
    events: list[Event] = []
    chain = make_chain(
        {"cache": FakeCache(shelf, events), "fetch": Acquirer("fetch", shelf, events, STORE)},
        db=db,
        on_outcome=recorder,
    )
    await chain.start()
    with caplog.at_level(logging.WARNING, logger=LOGGER):
        outcome = await prepare(chain, recorder, YT)
    assert outcome == PrepareOutcome(YT.ref, "resolved", "fetch", None, 1, None)
    assert chain.stats()["jobs"]["done"] == 1  # memory keeps the truth
    stored = [r for r in caplog.records if "could not store the prepare job" in r.getMessage()]
    assert len(stored) == 3  # queued, running, done


async def test_stored_jobs_are_read_later_when_the_first_read_fails(
    make_chain: Callable[..., ResolverChain], db: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    await put_row(db, YT.ref, "failed", attempts=1, next_attempt_at=T0 - 1)
    real_fetchall = db.fetchall
    reads = 0

    async def flaky_fetchall(sql: str, params: Any = ()) -> Any:
        nonlocal reads
        reads += 1
        if reads == 1:
            raise sqlite3.OperationalError("database is locked")
        return await real_fetchall(sql, params)

    async def lookup(ref: str) -> Track | None:
        return YT if ref == YT.ref else None

    monkeypatch.setattr(db, "fetchall", flaky_fetchall)
    shelf, recorder = Shelf(), Recorder()
    events: list[Event] = []
    chain = make_chain(
        {"cache": FakeCache(shelf, events), "fetch": Acquirer("fetch", shelf, events, STORE)},
        db=db,
        track_lookup=lookup,
        on_outcome=recorder,
    )
    await chain.start()  # starts anyway
    assert chain.ids() == ["cache", "fetch"]
    assert chain.stats()["jobs"]["failed"] == 0  # not read yet
    assert await chain.requeue_due() == 1  # read now
    await chain.drain(timeout=5)
    assert recorder.last(YT.ref) == PrepareOutcome(YT.ref, "resolved", "fetch", None, 2, None)


async def test_a_failing_track_lookup_leaves_the_job_for_later(
    make_chain: Callable[..., ResolverChain], db: Database
) -> None:
    shelf = Shelf()
    events: list[Event] = []
    calls = 0

    async def lookup(ref: str) -> Track | None:
        nonlocal calls
        calls += 1
        if calls == 1:
            raise OSError("database is locked")
        return YT

    await put_row(db, YT.ref, "queued")
    fetch = Acquirer("fetch", shelf, events, STORE)
    chain = make_chain(
        {"cache": FakeCache(shelf, events), "fetch": fetch}, db=db, track_lookup=lookup
    )
    await chain.start()
    assert await chain.requeue_due() == 0
    assert (await job_rows(db))[YT.ref]["status"] == "queued"
    assert await chain.requeue_due() == 1
    await chain.drain(timeout=5)
    assert fetch.prepared == [YT.ref]


# --------------------------------------------------------------------------------------
# on_outcome
# --------------------------------------------------------------------------------------


async def test_on_outcome_sees_every_run_and_its_failures_stay_contained(
    make_chain: Callable[..., ResolverChain],
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    monkeypatch.setattr(ResolverChain, "callback_timeout_s", 0.1)
    shelf = Shelf()
    events: list[Event] = []
    seen: list[tuple[Track, PrepareOutcome]] = []

    async def fails_later() -> None:
        raise RuntimeError("async callback broke")

    def callback(track: Track, outcome: PrepareOutcome) -> Awaitable[None] | None:
        seen.append((track, outcome))
        if track.key == "raises":
            raise RuntimeError("callback broke")
        if track.key == "async-raises":
            return fails_later()
        if track.key == "hangs":
            return asyncio.sleep(10)
        return None  # a plain function is fine too

    chain = make_chain(
        {"cache": FakeCache(shelf, events), "fetch": Acquirer("fetch", shelf, events, STORE)},
        on_outcome=callback,
        prepare_workers=1,
    )
    await chain.start()
    tracks = [sample_track("youtube", k) for k in ("plain", "raises", "async-raises", "hangs")]
    tracks.append(sample_track("youtube", "after"))
    started = time.monotonic()
    with caplog.at_level(logging.WARNING, logger=LOGGER):
        for track in tracks:
            assert chain.enqueue_prepare(track)
        await chain.drain(timeout=5)
    assert time.monotonic() - started < 3.0
    assert len(seen) == len(tracks)
    assert all(got is queued for (got, _), queued in zip(seen, tracks, strict=True))
    assert all(o.status == "resolved" and o.resolver == "fetch" for _, o in seen)
    failures = [r for r in caplog.records if "on_outcome" in r.getMessage()]
    assert [r.getMessage() for r in failures] == [
        "on_outcome failed for youtube:raises",
        "on_outcome failed for youtube:async-raises",
        "on_outcome for youtube:hangs timed out",
    ]
    assert failures[0].exc_info is not None and failures[1].exc_info is not None


# --------------------------------------------------------------------------------------
# Resolver contexts
# --------------------------------------------------------------------------------------


async def test_resolver_settings_are_validated(
    make_chain: Callable[..., ResolverChain], caplog: pytest.LogCaptureFixture
) -> None:
    shelf = Shelf()
    events: list[Event] = []
    good = Tunable("good", shelf, events)
    bad = Tunable("bad", shelf, events)
    typo = Tunable("typo", shelf, events)
    plain = Acquirer("plain", shelf, events)
    defaults = Tunable("defaults", shelf, events)
    resolvers = {"good": good, "bad": bad, "typo": typo, "plain": plain, "defaults": defaults}
    config = make_config(
        list(resolvers),
        resolvers={
            "good": {"level": 3, "mode": "fast"},
            "bad": {"level": "hunter2-secret"},
            "typo": {"levle": 2},
            "plain": {"anything": 1},
        },
    )
    chain = make_chain(resolvers, config=config)
    with caplog.at_level(logging.INFO, logger=LOGGER):
        await chain.start()
    assert chain.ids() == ["good", "plain", "defaults"]
    assert ctx_of(good).settings == Knobs(level=3, mode="fast")
    assert ctx_of(defaults).settings == Knobs()
    assert ctx_of(plain).settings is None
    assert bad.ctx is None and typo.ctx is None  # never started
    messages = [r.getMessage() for r in caplog.records]
    assert any("[resolvers.bad]" in m and "level:" in m for m in messages)
    assert any("[resolvers.typo]" in m and "levle:" in m for m in messages)
    assert any("[resolvers.plain] ignored" in m for m in messages)
    assert "hunter2-secret" not in caplog.text  # field errors, never the values


async def test_contexts_carry_the_phase2_services(
    make_chain: Callable[..., ResolverChain],
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    shelf = Shelf()
    events: list[Event] = []
    a, b, c = (Acquirer(rid, shelf, events) for rid in ("zz-test-a", "zz-test-b", "zz-test-c"))
    audio_cache = cast(AudioCacheAPI, object())
    secrets = SecretsStore(tmp_path / "secrets", use_keyring=False)
    clients: dict[str, Any] = {}

    def http_factory(rid: str) -> Any:
        if rid == "zz-test-c":
            raise RuntimeError("no client for you")
        clients[rid] = object()
        return clients[rid]

    chain = make_chain(
        {"zz-test-a": a, "zz-test-b": b, "zz-test-c": c},
        audio_cache=audio_cache,
        secrets=secrets,
        http_factory=http_factory,
    )
    with caplog.at_level(logging.ERROR, logger=LOGGER):
        await chain.start()
    assert chain.ids() == ["zz-test-a", "zz-test-b", "zz-test-c"]  # c only lost its client
    assert any("zz-test-c" in r.getMessage() for r in caplog.records)
    ctx_a, ctx_b, ctx_c = ctx_of(a), ctx_of(b), ctx_of(c)
    assert ctx_a.audio_cache is audio_cache and ctx_c.audio_cache is audio_cache
    assert ctx_a.http is clients["zz-test-a"] and ctx_b.http is clients["zz-test-b"]
    assert ctx_c.http is None
    assert ctx_a.secrets is not None and ctx_b.secrets is not None
    await ctx_a.secrets.set("token", "abc")
    assert await secrets.get("zz-test-a.token") == "abc"  # namespaced by resolver id
    assert await ctx_b.secrets.get("token") is None

    bare = Acquirer("bare", shelf, events)
    plain = make_chain({"bare": bare})
    await plain.start()
    ctx = ctx_of(bare)
    assert (ctx.settings, ctx.audio_cache, ctx.http, ctx.secrets) == (None, None, None, None)


async def test_secrets_namespace_lets_a_resolver_use_a_provider_s_account(
    make_chain: Callable[..., ResolverChain],
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    shelf = Shelf()
    events: list[Event] = []
    secrets = SecretsStore(tmp_path / "secrets", use_keyring=False)
    stored = {
        "zz-shared.username": "shared-user",
        "zz-shared.password": "shared-pass",
        "zz-test-sharing.username": "ignored",
        "zz-test-empty.username": "empty-own",
    }
    for name, value in stored.items():
        await secrets.set(name, value)
    sharing = SharesAccount("zz-test-sharing", shelf, events)
    plain = Acquirer("zz-test-plain", shelf, events)
    broken: list[Acquirer] = [
        EmptyNamespace("zz-test-empty", shelf, events),
        NumberNamespace("zz-test-number", shelf, events),
        RaisingNamespace("zz-test-raising", shelf, events),
    ]
    resolvers = {r.id: r for r in (sharing, plain, *broken)}
    chain = make_chain(resolvers, secrets=secrets)
    with caplog.at_level(logging.WARNING, logger=LOGGER):
        await chain.start()
    assert chain.ids() == list(resolvers)  # a bad declaration never stops a resolver

    view = secrets_of(sharing)
    assert (await view.get("username"), await view.get("password")) == (
        "shared-user",
        "shared-pass",
    )
    assert await secrets_of(plain).get("username") is None  # its own namespace

    # An unusable declaration costs a resolver the shared namespace, not its own secrets.
    assert [await secrets_of(r).get("password") for r in broken] == [None, None, None]
    assert await secrets_of(broken[0]).get("username") == "empty-own"
    warnings = [r.getMessage() for r in caplog.records if "secrets_namespace" in r.getMessage()]
    assert len(warnings) == len(broken)
    for resolver, message in zip(broken, warnings, strict=True):
        assert message.startswith(f"resolver {resolver.id!r}: unusable secrets_namespace (")
        assert message.endswith("; it reads its own secrets")


async def test_worker_count_comes_from_the_config_unless_given(
    make_chain: Callable[..., ResolverChain],
) -> None:
    from_config = make_chain({}, config=make_config([], prepare_workers=3))
    explicit = make_chain({}, config=make_config([], prepare_workers=3), prepare_workers=1)
    await from_config.start()
    await explicit.start()
    assert from_config.stats()["workers"] == 3
    assert explicit.stats()["workers"] == 1


# --------------------------------------------------------------------------------------
# eager()
# --------------------------------------------------------------------------------------


async def test_eager_asks_capable_resolvers_in_order(
    make_chain: Callable[..., ResolverChain], caplog: pytest.LogCaptureFixture
) -> None:
    shelf = Shelf()
    events: list[Event] = []
    source = FakeSource(tag="good")
    resolvers = {
        "plain": Acquirer("plain", shelf, events),  # no eager()
        "skip": EagerAcquirer("skip", shelf, events, result=FakeSource(), handles=False),
        "broken": EagerAcquirer("broken", shelf, events, result=FakeSource(), handles=OSError()),
        "boom": EagerAcquirer("boom", shelf, events, error=RuntimeError("extract failed")),
        "empty": EagerAcquirer("empty", shelf, events),  # nothing to fill
        "unusable": EagerAcquirer("unusable", shelf, events, result=FakeSource(size=0)),
        "good": EagerAcquirer("good", shelf, events, result=source),
        "after": EagerAcquirer("after", shelf, events, result=FakeSource()),
    }
    chain = make_chain(resolvers)
    await chain.start()
    with caplog.at_level(logging.WARNING, logger=LOGGER):
        hit = await chain.eager(YT, budget_s=2.0)
    assert hit is not None and hit[0] == "good" and hit[1] is source
    assert [e[1] for e in events if e[0] == "eager"] == ["boom", "empty", "unusable", "good"]
    good = cast(EagerAcquirer, resolvers["good"])
    assert 0 < good.budgets[0] <= 2.0
    assert "extract failed" in caplog.text and "'unusable'" in caplog.text
    assert await chain.eager(YT, budget_s=0) is None  # no budget: nobody is asked
    assert len([e for e in events if e[0] == "eager"]) == 4


async def test_eager_keeps_to_its_budget(make_chain: Callable[..., ResolverChain]) -> None:
    shelf = Shelf()
    events: list[Event] = []
    slow = EagerAcquirer("slow", shelf, events, result=FakeSource(), delay=5.0)
    fast = EagerAcquirer("fast", shelf, events, result=FakeSource())
    chain = make_chain({"slow": slow, "fast": fast})
    await chain.start()
    started = time.monotonic()
    assert await chain.eager(YT, budget_s=0.2) is None
    assert time.monotonic() - started < 1.0
    assert fast.budgets == []  # the budget was spent
    await asyncio.sleep(0.05)
    assert slow.eager_cancelled  # the overrunning call does not keep running
    await chain.stop()
    assert await chain.eager(YT, budget_s=1.0) is None


# --------------------------------------------------------------------------------------
# stats() and notes
# --------------------------------------------------------------------------------------


async def test_stats_for_health(make_chain: Callable[..., ResolverChain], db: Database) -> None:
    shelf = Shelf()
    events: list[Event] = []
    await put_row(db, "youtube:old", "gave_up", attempts=5)
    t1, t2 = sample_track("youtube", "1"), sample_track("youtube", "2")
    gates = {t1.ref: asyncio.Event()}
    fetch = Acquirer("fetch", shelf, events, STORE, gates=gates)
    chain = make_chain(
        {"cache": FakeCache(shelf, events), "fetch": fetch}, db=db, prepare_workers=1
    )
    assert chain.stats()["resolvers"] == [] and chain.stats()["queue_depth"] == 0
    await chain.start()
    assert chain.enqueue_prepare(t1) and chain.enqueue_prepare(t2)
    await until(lambda: fetch.prepared == [t1.ref])
    assert chain.stats() == {
        "resolvers": ["cache", "fetch"],
        "workers": 1,
        "queue_depth": 1,
        "in_flight": 1,
        "jobs": {"queued": 1, "running": 1, "done": 0, "failed": 0, "gave_up": 1},
        "next_retry_at": None,
    }
    gates[t1.ref].set()
    await chain.drain(timeout=5)
    stats = chain.stats()
    assert (stats["queue_depth"], stats["in_flight"]) == (0, 0)
    assert stats["jobs"] == {"queued": 0, "running": 0, "done": 2, "failed": 0, "gave_up": 1}


async def test_notes_are_short_and_safe(
    make_chain: Callable[..., ResolverChain], db: Database
) -> None:
    shelf, recorder = Shelf(), Recorder()
    events: list[Event] = []
    leaky = AcquisitionFailed(
        "HTTP 403 for https://rr1.example.com/videoplayback?sig=SECRET&expire=1\x00 now\n"
        "Traceback (most recent call last):\n  File ..."
    )
    chain = make_chain(
        {
            "leaky": Acquirer("leaky", shelf, events, leaky),
            "chatty": Acquirer("chatty", shelf, events, NotAcquirable("y" * 1000)),
            "verbose": Acquirer("verbose", shelf, events, NotAcquirable("z" * 1000)),
        },
        db=db,
        on_outcome=recorder,
    )
    await chain.start()
    outcome = await prepare(chain, recorder, YT)
    note = outcome.note
    assert note is not None and len(note) == MAX_NOTE_CHARS and note.endswith("…")
    assert note.startswith("leaky: HTTP 403 for https://rr1.example.com/videoplayback?… now; ")
    assert "SECRET" not in note and "Traceback" not in note and "\x00" not in note
    # Each resolver's part is clipped too, so one chatty resolver cannot crowd out the rest.
    assert f"; chatty: {'y' * 119}…; verbose: zzz" in note
    assert (await job_rows(db))[YT.ref]["last_error"] == note

    blank = make_chain(
        {"blank": Acquirer("blank", shelf, events, AcquisitionFailed(""))}, on_outcome=recorder
    )
    await blank.start()
    assert (await prepare(blank, recorder, YT)).note == "blank: AcquisitionFailed"


# --------------------------------------------------------------------------------------
# With the real audio cache
# --------------------------------------------------------------------------------------


async def test_the_audio_cache_serves_what_a_resolver_acquired(
    make_chain: Callable[..., ResolverChain], db: Database, tmp_path: Path, audio_dir: Path
) -> None:
    tone_size = (audio_dir / "tone.mp3").stat().st_size
    clock, recorder = FakeClock(), Recorder()
    cache = AudioCache(db, tmp_path / "audio", clock, auto_gc=False)
    await cache.start()
    try:
        chain = make_chain(
            {"cache": AudioCacheResolver(), "tone": ToneAcquirer()},
            clock=clock,
            db=db,
            audio_cache=cache,
            on_outcome=recorder,
        )
        await chain.start()
        outcome = await prepare(chain, recorder, YT)
        assert outcome == PrepareOutcome(YT.ref, "resolved", "tone", None, 1, None)
        hit = await chain.resolve(YT, budget_s=2.0)
        assert hit is not None and hit[0] == "cache" and hit[1].size == tone_size
        reopened = await chain.reopen("cache", dict(hit[1].locator))
        assert reopened is not None and reopened.size == tone_size
        await chain.stop()
    finally:
        await cache.close()
