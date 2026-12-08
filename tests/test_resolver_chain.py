"""ResolverChain: loading and order, the GetTrack budget, failure isolation, source
validation, reopen, and the background prepare queue."""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import AsyncIterator, Callable, Mapping
from pathlib import Path
from typing import Any, cast

import pytest

from hub.config import EaasConfig, HubConfig, ResolveConfig
from hub.core.background import BackgroundTasks
from hub.core.models import Track
from hub.resolve.base import MAX_FILE_SIZE, Resolver, ResolverContext
from hub.resolve.chain import ResolverChain
from tests.fakes import FakeClock, MemoryTrackIndex, sample_track, thread_runner
from tests.test_local_tags import copy_tone

Event = tuple[str, ...]


class FakeSource:
    def __init__(
        self, size: int = 1000, ext: str = "mp3", mime: str = "audio/mpeg", tag: str = ""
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


class FakeResolver:
    def __init__(
        self,
        rid: str,
        events: list[Event] | None = None,
        *,
        result: Any = None,
        delay: float = 0.0,
        error: Exception | None = None,
        stubborn: bool = False,
        start_error: Exception | None = None,
        start_delay: float = 0.0,
        prepare_error: Exception | None = None,
        prepare_delay: float = 0.0,
        prepare_gate: asyncio.Event | None = None,
        becomes_resolvable: bool = False,
        reopen_result: Any = None,
        reopen_error: Exception | None = None,
        reopen_delay: float = 0.0,
    ) -> None:
        self.id = rid
        self.events = events if events is not None else []
        self.result = result
        self.delay = delay
        self.error = error
        self.stubborn = stubborn
        self.start_error = start_error
        self.start_delay = start_delay
        self.prepare_error = prepare_error
        self.prepare_delay = prepare_delay
        self.prepare_gate = prepare_gate
        self.becomes_resolvable = becomes_resolvable
        self.reopen_result = reopen_result
        self.reopen_error = reopen_error
        self.reopen_delay = reopen_delay
        self.ctx: ResolverContext | None = None
        self.cancelled = False
        self.prepare_cancelled = False
        self.prepared: list[str] = []

    async def start(self, ctx: ResolverContext) -> None:
        self.ctx = ctx
        self.events.append(("start", self.id))
        if self.start_delay:
            await asyncio.sleep(self.start_delay)
        if self.start_error:
            raise self.start_error

    async def stop(self) -> None:
        self.events.append(("stop", self.id))

    async def resolve(self, track: Track) -> Any:
        self.events.append(("resolve", self.id, track.ref))
        try:
            await asyncio.sleep(self.delay)
        except asyncio.CancelledError:
            self.cancelled = True
            if not self.stubborn:
                raise
            await asyncio.sleep(0.5)  # misbehaves: swallows the first cancellation
            return None
        if self.error:
            raise self.error
        return self.result

    async def prepare(self, track: Track) -> None:
        self.events.append(("prepare", self.id, track.ref))
        try:
            if self.prepare_gate is not None:
                await self.prepare_gate.wait()
            await asyncio.sleep(self.prepare_delay)
        except asyncio.CancelledError:
            self.prepare_cancelled = True
            raise
        if self.prepare_error:
            raise self.prepare_error
        self.prepared.append(track.ref)
        if self.becomes_resolvable:
            self.result = FakeSource(tag=self.id)

    async def reopen(self, locator: dict[str, Any]) -> Any:
        self.events.append(("reopen", self.id))
        await asyncio.sleep(self.reopen_delay)
        if self.reopen_error:
            raise self.reopen_error
        return self.reopen_result


def make_config(order: list[str], **eaas: Any) -> HubConfig:
    return HubConfig(resolve=ResolveConfig(order=order), eaas=EaasConfig(**eaas))


@pytest.fixture
async def make_chain(tmp_path: Path) -> AsyncIterator[Callable[..., ResolverChain]]:
    made: list[ResolverChain] = []

    def make(
        resolvers: Mapping[str, Any] | None,
        order: list[str] | None = None,
        *,
        config: HubConfig | None = None,
        index_for: Callable[[str], Any] | None = None,
        **kwargs: Any,
    ) -> ResolverChain:
        factories: dict[str, Callable[[], Resolver]] | None = None
        if resolvers is not None:
            factories = {
                rid: (r if callable(r) and not isinstance(r, FakeResolver) else (lambda r=r: r))
                for rid, r in resolvers.items()
            }
        chain = ResolverChain(
            config=config or make_config(order if order is not None else list(resolvers or {})),
            clock=FakeClock(),
            log=logging.getLogger("test.chain"),
            runner=thread_runner,
            data_dir=tmp_path / "data",
            background=cast(BackgroundTasks, object()),  # the chain owns its workers
            index_for=index_for or (lambda provider: None),
            factories=factories,
            **kwargs,
        )
        made.append(chain)
        return chain

    yield make
    for chain in made:
        await chain.stop()


TRACK = sample_track("youtube", "abc")


# --------------------------------------------------------------------------------------
# Loading and order
# --------------------------------------------------------------------------------------


async def test_configured_order_and_first_hit(make_chain: Callable[..., ResolverChain]) -> None:
    events: list[Event] = []
    a = FakeResolver("a", events, result=FakeSource(tag="a"))
    b = FakeResolver("b", events, result=FakeSource(tag="b"))
    chain = make_chain({"a": a, "b": b}, ["b", "a"])
    assert chain.ids() == []
    await chain.start()
    assert chain.ids() == ["b", "a"]
    hit = await chain.resolve(TRACK, budget_s=1.0)
    assert hit is not None and hit[0] == "b" and cast(FakeSource, hit[1]).tag == "b"
    assert ("resolve", "a", TRACK.ref) not in events


async def test_misses_fall_through_in_order(make_chain: Callable[..., ResolverChain]) -> None:
    events: list[Event] = []
    a = FakeResolver("a", events)
    b = FakeResolver("b", events, result=FakeSource(tag="b"))
    chain = make_chain({"a": a, "b": b}, ["a", "b"])
    await chain.start()
    hit = await chain.resolve(TRACK, budget_s=1.0)
    assert hit is not None and hit[0] == "b"
    assert [e for e in events if e[0] == "resolve"] == [
        ("resolve", "a", TRACK.ref),
        ("resolve", "b", TRACK.ref),
    ]
    assert await make_chain({"a": FakeResolver("a")}).resolve(TRACK, budget_s=1.0) is None


async def test_unknown_duplicate_and_failing_resolvers_are_skipped(
    make_chain: Callable[..., ResolverChain], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(ResolverChain, "start_timeout_s", 0.2)

    def broken_factory() -> Resolver:
        raise ImportError("missing dependency")

    events: list[Event] = []
    chain = make_chain(
        {
            "a": FakeResolver("a", events),
            "boom": FakeResolver("boom", events, start_error=RuntimeError("no")),
            "hang": FakeResolver("hang", events, start_delay=5.0),
            "broken": broken_factory,
            "c": FakeResolver("c", events),
        },
        ["ghost", "a", "a", "boom", "hang", "broken", "c"],
    )
    started = time.monotonic()
    await chain.start()
    assert time.monotonic() - started < 2.0
    assert chain.ids() == ["a", "c"]
    assert events.count(("start", "a")) == 1


async def test_each_resolver_gets_its_own_context(
    make_chain: Callable[..., ResolverChain], tmp_path: Path
) -> None:
    index = MemoryTrackIndex()
    a = FakeResolver("a")
    config = make_config(["a"])
    chain = make_chain({"a": a}, config=config, index_for={"local": index}.get)
    await chain.start()
    ctx = a.ctx
    assert isinstance(ctx, ResolverContext)
    assert ctx.resolver_id == "a"
    assert ctx.config is config.resolve
    assert ctx.data_dir == tmp_path / "data" / "resolvers" / "a"
    assert ctx.data_dir.is_dir()
    assert ctx.run_sync is thread_runner
    assert ctx.index_for("local") is index and ctx.index_for("spotify") is None
    assert ctx.log.name == "test.chain.a"


async def test_entry_points_load_the_local_resolver(
    make_chain: Callable[..., ResolverChain], tmp_path: Path
) -> None:
    chain = make_chain(None, config=make_config(["local", "not-installed"]))
    await chain.start()
    assert chain.ids() == ["local"]
    path = copy_tone("mp3", tmp_path / "x.mp3")
    st = path.stat()
    track = Track(
        provider="local",
        key="R/x.mp3",
        title="x",
        playable=True,
        extras={"path": str(path), "size": st.st_size, "mtime_ns": st.st_mtime_ns, "ext": "mp3"},
    )
    hit = await chain.resolve(track, budget_s=1.0)
    assert hit is not None and hit[0] == "local" and hit[1].size == st.st_size
    reopened = await chain.reopen("local", dict(hit[1].locator))
    assert reopened is not None and reopened.size == st.st_size


# --------------------------------------------------------------------------------------
# Budget, isolation and validation
# --------------------------------------------------------------------------------------


async def test_budget_is_enforced(make_chain: Callable[..., ResolverChain]) -> None:
    events: list[Event] = []
    slow = FakeResolver("slow", events, delay=5.0, result=FakeSource())
    fast = FakeResolver("fast", events, result=FakeSource())
    chain = make_chain({"slow": slow, "fast": fast})
    await chain.start()
    started = time.monotonic()
    assert await chain.resolve(TRACK, budget_s=0.2) is None
    assert time.monotonic() - started < 1.0
    assert ("resolve", "fast", TRACK.ref) not in events  # the budget was spent
    await asyncio.sleep(0.05)
    assert slow.cancelled  # the overrunning call does not keep running


async def test_each_resolver_gets_the_remaining_budget(
    make_chain: Callable[..., ResolverChain],
) -> None:
    first = FakeResolver("first", delay=0.3)  # a slow miss
    second = FakeResolver("second", delay=0.4, result=FakeSource(tag="second"))
    chain = make_chain({"first": first, "second": second})
    await chain.start()
    started = time.monotonic()
    assert await chain.resolve(TRACK, budget_s=0.5) is None  # 0.2 s left for "second"
    assert time.monotonic() - started < 0.9
    hit = await chain.resolve(TRACK, budget_s=2.0)
    assert hit is not None and hit[0] == "second"


async def test_a_resolver_ignoring_cancellation_cannot_hold_the_rpc(
    make_chain: Callable[..., ResolverChain],
) -> None:
    stubborn = FakeResolver("stubborn", delay=5.0, stubborn=True)
    chain = make_chain({"stubborn": stubborn})
    await chain.start()
    started = time.monotonic()
    assert await chain.resolve(TRACK, budget_s=0.1) is None
    assert time.monotonic() - started < 0.4
    await asyncio.sleep(0.7)
    assert stubborn.cancelled
    assert not chain._abandoned  # the abandoned call was released once it ended


async def test_zero_budget_asks_nobody(make_chain: Callable[..., ResolverChain]) -> None:
    events: list[Event] = []
    chain = make_chain({"a": FakeResolver("a", events, result=FakeSource())})
    await chain.start()
    assert await chain.resolve(TRACK, budget_s=0) is None
    assert not [e for e in events if e[0] == "resolve"]


async def test_missing_budget_falls_back_to_the_configured_one(
    make_chain: Callable[..., ResolverChain],
) -> None:
    slow = FakeResolver("slow", delay=5.0, result=FakeSource())
    chain = make_chain({"slow": slow}, config=make_config(["slow"], resolve_budget_ms=150))
    await chain.start()
    started = time.monotonic()
    assert await chain.resolve(TRACK, budget_s=None) is None  # type: ignore[arg-type]
    assert time.monotonic() - started < 1.0


async def test_exceptions_are_isolated(
    make_chain: Callable[..., ResolverChain], caplog: pytest.LogCaptureFixture
) -> None:
    boom = FakeResolver("boom", error=RuntimeError("kaput"))
    ok = FakeResolver("ok", result=FakeSource(tag="ok"))
    chain = make_chain({"boom": boom, "ok": ok})
    await chain.start()
    with caplog.at_level(logging.WARNING, logger="test.chain"):
        hit = await chain.resolve(TRACK, budget_s=1.0)
    assert hit is not None and hit[0] == "ok"
    assert any("boom" in r.getMessage() and "kaput" in r.getMessage() for r in caplog.records)


async def test_unusable_sources_are_rejected(make_chain: Callable[..., ResolverChain]) -> None:
    resolvers = {
        "zero": FakeResolver("zero", result=FakeSource(size=0)),
        "huge": FakeResolver("huge", result=FakeSource(size=MAX_FILE_SIZE + 1)),
        "boolean": FakeResolver("boolean", result=FakeSource(size=True)),
        "ext": FakeResolver("ext", result=FakeSource(ext="wma")),
        "mime": FakeResolver("mime", result=FakeSource(mime="")),
        "notasource": FakeResolver("notasource", result=object()),
        "good": FakeResolver("good", result=FakeSource(size=MAX_FILE_SIZE, tag="good")),
    }
    chain = make_chain(resolvers)
    await chain.start()
    hit = await chain.resolve(TRACK, budget_s=2.0)
    assert hit is not None and hit[0] == "good"


async def test_configured_lower_size_cap_is_respected(
    make_chain: Callable[..., ResolverChain],
) -> None:
    chain = make_chain(
        {"a": FakeResolver("a", result=FakeSource(size=1000))},
        config=make_config(["a"], max_file_size=500),
    )
    await chain.start()
    assert await chain.resolve(TRACK, budget_s=1.0) is None


async def test_cancelled_rpc_cancels_the_resolver_call(
    make_chain: Callable[..., ResolverChain],
) -> None:
    slow = FakeResolver("slow", delay=5.0)
    chain = make_chain({"slow": slow})
    await chain.start()
    task = asyncio.create_task(chain.resolve(TRACK, budget_s=10.0))
    await asyncio.sleep(0.05)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    await asyncio.sleep(0.01)
    assert slow.cancelled


# --------------------------------------------------------------------------------------
# reopen
# --------------------------------------------------------------------------------------


async def test_reopen_dispatches_to_the_owner(
    make_chain: Callable[..., ResolverChain], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(ResolverChain, "reopen_timeout_s", 0.1)
    chain = make_chain(
        {
            "a": FakeResolver("a", reopen_result=FakeSource(size=10, tag="a")),
            "b": FakeResolver("b", reopen_result=FakeSource(size=20, tag="b")),
            "err": FakeResolver("err", reopen_error=OSError("gone")),
            "slow": FakeResolver("slow", reopen_delay=5.0, reopen_result=FakeSource()),
            "empty": FakeResolver("empty", reopen_result=FakeSource(size=0)),
            "none": FakeResolver("none"),
        }
    )
    await chain.start()
    source = await chain.reopen("b", {"size": 20})
    assert source is not None and cast(FakeSource, source).tag == "b"
    assert await chain.reopen("a", {}) is not None  # nothing promised to compare with
    assert await chain.reopen("a", {"size": 11}) is None  # Engine was promised 11 bytes
    assert await chain.reopen("unknown", {"size": 10}) is None
    assert await chain.reopen("err", {}) is None
    started = time.monotonic()
    assert await chain.reopen("slow", {}) is None
    assert time.monotonic() - started < 1.0
    assert await chain.reopen("empty", {}) is None
    assert await chain.reopen("none", {}) is None


async def test_stop_stops_resolvers_in_reverse_order(
    make_chain: Callable[..., ResolverChain],
) -> None:
    events: list[Event] = []
    chain = make_chain({"a": FakeResolver("a", events), "b": FakeResolver("b", events)})
    await chain.start()
    await chain.stop()
    assert [e for e in events if e[0] == "stop"] == [("stop", "b"), ("stop", "a")]
    assert chain.ids() == []
    assert await chain.resolve(TRACK, budget_s=1.0) is None
    assert await chain.reopen("a", {}) is None
    await chain.stop()  # idempotent
    await chain.start()  # a stopped chain does not restart
    assert chain.ids() == []


async def test_stop_during_start_leaves_nothing_running(
    make_chain: Callable[..., ResolverChain],
) -> None:
    events: list[Event] = []
    slow = FakeResolver("slow", events, start_delay=0.2)
    later = FakeResolver("later", events)
    chain = make_chain({"slow": slow, "later": later})
    starting = asyncio.create_task(chain.start())
    await asyncio.sleep(0.05)  # "slow" is still starting
    await chain.stop()
    await starting
    assert ("stop", "slow") in events  # started after stop(), then stopped at once
    assert ("start", "later") not in events
    assert chain.ids() == [] and not chain.enqueue_prepare(TRACK)


# --------------------------------------------------------------------------------------
# Prepare queue
# --------------------------------------------------------------------------------------


async def test_prepare_calls_each_resolver_in_order(
    make_chain: Callable[..., ResolverChain],
) -> None:
    events: list[Event] = []
    a, b = FakeResolver("a", events), FakeResolver("b", events)
    chain = make_chain({"a": a, "b": b})
    await chain.start()
    t1, t2 = sample_track("youtube", "1"), sample_track("youtube", "2")
    assert chain.enqueue_prepare(t1) and chain.enqueue_prepare(t2)
    await chain.drain(timeout=5)
    assert sorted(a.prepared) == sorted(b.prepared) == sorted([t1.ref, t2.ref])
    prepares = [e for e in events if e[0] == "prepare"]
    for ref in (t1.ref, t2.ref):
        assert prepares.index(("prepare", "a", ref)) < prepares.index(("prepare", "b", ref))


async def test_prepare_stops_once_the_track_resolves(
    make_chain: Callable[..., ResolverChain],
) -> None:
    a = FakeResolver("a", becomes_resolvable=True)
    b = FakeResolver("b")
    chain = make_chain({"a": a, "b": b})
    await chain.start()
    assert chain.enqueue_prepare(TRACK)
    await chain.drain(timeout=5)
    assert a.prepared == [TRACK.ref] and b.prepared == []

    already = FakeResolver("already", result=FakeSource())
    other = FakeResolver("other")
    chain2 = make_chain({"already": already, "other": other})
    await chain2.start()
    chain2.enqueue_prepare(TRACK)
    await chain2.drain(timeout=5)
    assert already.prepared == [] and other.prepared == []


async def test_prepare_errors_and_timeouts_are_isolated(
    make_chain: Callable[..., ResolverChain],
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    monkeypatch.setattr(ResolverChain, "prepare_timeout_s", 0.1)
    failing = FakeResolver("failing", prepare_error=RuntimeError("download failed"))
    hanging = FakeResolver("hanging", prepare_delay=5.0)
    fine = FakeResolver("fine")
    chain = make_chain({"failing": failing, "hanging": hanging, "fine": fine}, prepare_workers=1)
    await chain.start()
    t1, t2 = sample_track("youtube", "1"), sample_track("youtube", "2")
    with caplog.at_level(logging.WARNING, logger="test.chain"):
        assert chain.enqueue_prepare(t1)
        await chain.drain(timeout=5)
        assert chain.enqueue_prepare(t2)  # the single worker survived
        await chain.drain(timeout=5)
    assert fine.prepared == [t1.ref, t2.ref]
    messages = " ".join(r.getMessage() for r in caplog.records)
    assert "failing" in messages and "timed out" in messages


async def test_queue_is_bounded_and_deduplicated(
    make_chain: Callable[..., ResolverChain],
) -> None:
    gate = asyncio.Event()
    a = FakeResolver("a", prepare_gate=gate)
    chain = make_chain({"a": a}, prepare_workers=1, prepare_queue_size=1)
    await chain.start()
    t1, t2, t3 = (sample_track("youtube", k) for k in ("1", "2", "3"))
    assert chain.enqueue_prepare(t1)
    for _ in range(100):  # wait for the worker to take t1 off the queue
        if any(e[0] == "prepare" for e in a.events):
            break
        await asyncio.sleep(0.01)
    assert chain.enqueue_prepare(t1)  # already being prepared: accepted, not queued twice
    assert chain.enqueue_prepare(t2)  # fills the one-slot queue
    assert chain.enqueue_prepare(t2)  # already queued
    assert not chain.enqueue_prepare(t3)  # full: stays Wanted
    gate.set()
    await chain.drain(timeout=5)
    assert a.prepared == [t1.ref, t2.ref]
    assert chain.enqueue_prepare(t3)  # room again


async def test_enqueue_refused_unless_running(make_chain: Callable[..., ResolverChain]) -> None:
    chain = make_chain({"a": FakeResolver("a")})
    assert not chain.enqueue_prepare(TRACK)  # not started
    await chain.start()
    assert chain.enqueue_prepare(TRACK)
    await chain.stop()
    assert not chain.enqueue_prepare(TRACK)

    no_workers = make_chain({"a": FakeResolver("a")}, prepare_workers=0)
    await no_workers.start()
    assert not no_workers.enqueue_prepare(TRACK)


async def test_stop_cancels_running_prepare_jobs(
    make_chain: Callable[..., ResolverChain],
) -> None:
    a = FakeResolver("a", prepare_gate=asyncio.Event())
    chain = make_chain({"a": a})
    await chain.start()
    chain.enqueue_prepare(TRACK)
    for _ in range(100):
        if any(e[0] == "prepare" for e in a.events):
            break
        await asyncio.sleep(0.01)
    started = time.monotonic()
    await chain.stop()
    assert time.monotonic() - started < 2.0
    assert a.prepare_cancelled
