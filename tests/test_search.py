"""Federated search engine (hub/core/search.py): the deadline, the merged cache, Search
History, late results, filters, page sizes and ``cached()``.

The real ProviderRegistry with fake providers injected through ``factories``, and real
Database, Cache, Catalog, SearchHistory and BackgroundTasks on tmp_path. Cache times run
on a FakeClock; deadlines are real time, so budgets are kept short.
"""

from __future__ import annotations

import asyncio
import logging
import random
import sqlite3
import time
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator, Mapping
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, ClassVar

import aiosqlite
import httpx
import pytest

from hub.config import HubConfig
from hub.core.background import BackgroundTasks
from hub.core.cache import Cache
from hub.core.catalog import Catalog
from hub.core.history import SearchHistory
from hub.core.index import TrackIndex
from hub.core.models import Capability, SearchPage, SearchQuery, Track, TrackFilter
from hub.core.registry import ProviderRegistry
from hub.core.runner import ThreadRunner
from hub.core.search import (
    INCOMPLETE_TTL_S,
    MERGED_NAMESPACE,
    SearchEngine,
    SearchResult,
    merged_cache_key,
)
from hub.providers.base import AuthExpired, BaseProvider, ProviderUnavailable, RateLimited
from hub.storage.db import Database, ExecResult, Params
from hub.storage.secrets import SecretsStore
from tests.fakes import FakeClock

LOG = logging.getLogger("test.search")
DAY = 24 * 3600

# --------------------------------------------------------------------------------------
# Fakes
# --------------------------------------------------------------------------------------


class FakeSearch(BaseProvider):
    """Scriptable SEARCH provider. ``results[query_norm]`` answers that query; any other
    query gets two generated tracks whose keys carry the call number (``"<q>#<n>.<i>"``),
    so a refetch is visible. ``gate`` holds calls up, ``delay`` (seconds, or a function
    returning them) slows them down, ``error`` fails them."""

    id: ClassVar[str] = "fake"
    title: ClassVar[str] = "Fake"
    capabilities: ClassVar[frozenset[Capability]] = frozenset({Capability.SEARCH})
    default_timeout_s: ClassVar[float] = 10.0
    playable: ClassVar[bool] = False

    def __init__(self) -> None:
        super().__init__()
        self.calls: list[SearchQuery] = []
        self.results: dict[str, list[Track]] = {}
        self.gate: asyncio.Event | None = None
        self.delay: float | Callable[[], float] = 0.0
        self.error: BaseException | None = None
        self.partial = False  # answer with SearchPage.partial set
        self.cache_ttl_s: float | None = None  # answer with SearchPage.cache_ttl_s set

    async def search(self, q: SearchQuery) -> SearchPage:
        self.calls.append(q)
        n = len(self.calls)
        if self.gate is not None:
            await self.gate.wait()
        delay = self.delay() if callable(self.delay) else self.delay
        if delay:
            await asyncio.sleep(delay)
        if self.error is not None:
            raise self.error
        tracks = self.results.get(q.normalized)
        if tracks is None:
            tracks = [
                Track(
                    provider=self.id,
                    key=f"{q.normalized}#{n}.{i}",
                    title=f"{q.normalized} {self.id} {i}",
                    artists=[f"{self.id} artist"],
                    playable=self.playable,
                )
                for i in range(2)
            ]
        return SearchPage(tracks=tracks, partial=self.partial, cache_ttl_s=self.cache_ttl_s)


def kind(pid: str, **attrs: Any) -> type[FakeSearch]:
    """A FakeSearch subclass with its own provider id."""
    return type(f"Fake_{pid}", (FakeSearch,), {"id": pid, "title": pid.title(), **attrs})


def tr(
    provider: str, key: str, title: str = "Song", artists: tuple[str, ...] = ("Artist",), **kw: Any
) -> Track:
    return Track(provider=provider, key=key, title=title, artists=list(artists), **kw)


class SlowDatabase(Database):
    """A Database whose reads and writes can be slowed down on demand."""

    delay = 0.0

    async def _lag(self) -> None:
        if self.delay:
            await asyncio.sleep(self.delay)

    async def fetchone(self, sql: str, params: Params = ()) -> sqlite3.Row | None:
        await self._lag()
        return await super().fetchone(sql, params)

    async def fetchall(self, sql: str, params: Params = ()) -> list[sqlite3.Row]:
        await self._lag()
        return await super().fetchall(sql, params)

    async def execute(self, sql: str, params: Params = ()) -> ExecResult:
        await self._lag()
        return await super().execute(sql, params)

    @asynccontextmanager
    async def transaction(self) -> AsyncIterator[aiosqlite.Connection]:
        await self._lag()
        async with super().transaction() as conn:
            yield conn


# --------------------------------------------------------------------------------------
# Fixtures
# --------------------------------------------------------------------------------------

PRIORITY = ["local", "beatport", "spotify", "youtube"]


@dataclass
class Env:
    tmp_path: Path
    db: SlowDatabase
    clock: FakeClock
    bg: BackgroundTasks
    cache: Cache
    index: TrackIndex
    catalog: Catalog
    history: SearchHistory
    secrets: SecretsStore
    runner: ThreadRunner
    clients: list[httpx.AsyncClient] = field(default_factory=list)
    registries: list[ProviderRegistry] = field(default_factory=list)

    def http_factory(self) -> httpx.AsyncClient:
        client = httpx.AsyncClient()
        self.clients.append(client)
        return client

    async def start(
        self,
        providers: Mapping[str, type[FakeSearch]],
        *,
        search: dict[str, Any] | None = None,
        cache: dict[str, Any] | None = None,
        **registry_kw: Any,
    ) -> tuple[SearchEngine, ProviderRegistry]:
        # Every search records history and asks every provider at once, unless a test
        # asks for the settle and the remote debounce.
        immediate = {"history_settle_ms": 0, "remote_debounce_ms": 0}
        config = HubConfig.model_validate(
            {
                "search": {"provider_priority": PRIORITY, **immediate, **(search or {})},
                "cache": cache or {},
            }
        )
        reg = ProviderRegistry(
            config=config,
            cache=self.cache,
            index=self.index,
            secrets=self.secrets,
            http_factory=self.http_factory,
            runner=self.runner,
            clock=self.clock,
            background=self.bg,
            log=LOG,
            data_dir=self.tmp_path / "data",
            factories=dict(providers),
            **registry_kw,
        )
        self.registries.append(reg)
        await reg.start()
        engine = SearchEngine(
            config=config,
            registry=reg,
            cache=self.cache,
            catalog=self.catalog,
            history=self.history,
            background=self.bg,
            clock=self.clock,
            log=LOG,
        )
        return engine, reg

    async def merged(self, query_norm: str, filters: list[TrackFilter] | None = None) -> Any:
        return await self.cache.get_entry(
            MERGED_NAMESPACE, merged_cache_key(query_norm, filters or [])
        )

    async def history_refs(self, query_norm: str) -> list[str] | None:
        entry = await self.history.get(query_norm)
        return None if entry is None else entry.track_refs

    async def drop_provider_cache(self, *pids: str) -> None:
        for pid in pids:
            namespace = f"call:{pid}:search"
            for key in await self.cache.keys(namespace):
                await self.cache.delete(namespace, key)


def running(reg: ProviderRegistry, pid: str) -> FakeSearch:
    provider = reg.get(pid)
    assert isinstance(provider, FakeSearch)
    return provider


def refs(tracks: list[Track]) -> list[str]:
    return [t.ref for t in tracks]


async def eventually(check: Callable[[], bool | Awaitable[bool]], timeout: float = 5.0) -> None:
    deadline = time.monotonic() + timeout
    while True:
        outcome = check()
        if not isinstance(outcome, bool):
            outcome = await outcome
        if outcome:
            return
        if time.monotonic() > deadline:
            raise AssertionError("condition not met in time")
        await asyncio.sleep(0.01)


async def timed(coro: Awaitable[SearchResult]) -> tuple[SearchResult, float]:
    t0 = time.perf_counter()
    result = await coro
    return result, time.perf_counter() - t0


@pytest.fixture
async def db(tmp_path: Path) -> AsyncIterator[SlowDatabase]:
    database = SlowDatabase(tmp_path / "hub.sqlite3")
    await database.open()
    try:
        yield database
    finally:
        database.delay = 0.0
        await database.close()


@pytest.fixture
async def bg() -> AsyncIterator[BackgroundTasks]:
    tasks = BackgroundTasks(LOG)
    try:
        yield tasks
    finally:
        await tasks.close(timeout=2.0)


@pytest.fixture
def runner() -> Iterator[ThreadRunner]:
    pool = ThreadRunner(max_workers=2)
    try:
        yield pool
    finally:
        pool.shutdown()


@pytest.fixture
async def env(
    tmp_path: Path, db: SlowDatabase, bg: BackgroundTasks, runner: ThreadRunner
) -> AsyncIterator[Env]:
    clock = FakeClock()
    e = Env(
        tmp_path=tmp_path,
        db=db,
        clock=clock,
        bg=bg,
        cache=Cache(db, clock, bg, memory_items=256, stale_grace_s=100_000),
        index=TrackIndex(db, clock),
        catalog=Catalog(db, clock),
        history=SearchHistory(db, clock),
        secrets=SecretsStore(tmp_path / "secrets", use_keyring=False),
        runner=runner,
    )
    try:
        yield e
    finally:
        db.delay = 0.0
        for reg in e.registries:
            await reg.stop()
        await bg.close(timeout=2.0)  # late results still waiting on hung providers
        for client in e.clients:
            await client.aclose()


# --------------------------------------------------------------------------------------
# Short queries, merging and recording
# --------------------------------------------------------------------------------------


async def test_short_queries_are_empty_and_touch_nothing(env: Env) -> None:
    engine, reg = await env.start({"local": kind("local")})
    for text in ("", "a", "  a  ", "\x00a\x01", "é"):
        result = await engine.search(text)
        assert result.tracks == [] and result.provider_states == {}
        assert not result.from_cache
    assert (await engine.search("\x00a\x01")).query_text == "a"
    assert running(reg, "local").calls == []
    assert await env.history.list() == []
    assert await env.cache.keys(MERGED_NAMESPACE) == []

    engine3, reg3 = await env.start({"spotify": kind("spotify")}, search={"min_query_chars": 3})
    assert (await engine3.search("ab")).tracks == []
    assert (await engine3.search("abc")).tracks
    assert [q.normalized for q in running(reg3, "spotify").calls] == ["abc"]


THREE = {
    "youtube": kind("youtube"),
    "beatport": kind("beatport"),
    "local": kind("local", playable=True),
}


def daft_punk_results(reg: ProviderRegistry) -> tuple[FakeSearch, FakeSearch, FakeSearch]:
    local, bp, yt = (running(reg, p) for p in ("local", "beatport", "youtube"))
    local.results["daft punk"] = [
        tr(
            "local",
            "/music/omt.flac",
            "One More Time",
            ("Daft Punk",),
            playable=True,
            duration_ms=320_000,
        )
    ]
    bp.results["daft punk"] = [
        tr(
            "beatport",
            "1",
            "One More Time",
            ("Daft Punk",),
            isrc="GBDUW0000059",
            bpm=123.0,
            key_camelot="9B",
            genre="House",
            duration_ms=320_500,
        ),
        tr("beatport", "2", "Around the World", ("Daft Punk",), bpm=121.0),
    ]
    yt.results["daft punk"] = [
        tr(
            "youtube",
            "yt1",
            "One More Time (feat. Romanthony)",
            ("Daft Punk",),
            duration_ms=321_000,
        ),
        tr("youtube", "yt2", "Digital Love", ("Daft Punk",)),
    ]
    return local, bp, yt


async def test_each_provider_keeps_its_own_rows_by_default(env: Env) -> None:
    engine, reg = await env.start(THREE)
    daft_punk_results(reg)
    result = await engine.search("daft punk", budget_s=2.0)
    # The same track from three providers is three rows: owned first, then the providers
    # take turns (every row has every query word); nothing is filled across providers.
    assert refs(result.tracks) == [
        "local:/music/omt.flac",
        "beatport:1",
        "youtube:yt1",
        "beatport:2",
        "youtube:yt2",
    ]
    assert result.tracks[0].bpm is None and result.tracks[0].isrc is None
    assert all("also_on" not in t.extras for t in result.tracks)


async def test_results_are_merged_ranked_and_recorded(env: Env) -> None:
    engine, reg = await env.start(THREE, search={"cross_provider_dedupe": True})
    local, bp, yt = daft_punk_results(reg)
    result = await engine.search("  Daft \t PUNK ", budget_s=2.0)

    assert (result.query_text, result.query_norm, result.from_cache) == (
        "Daft PUNK",
        "daft punk",
        False,
    )
    assert refs(result.tracks) == ["local:/music/omt.flac", "beatport:2", "youtube:yt2"]
    kept = result.tracks[0]
    assert kept.playable and kept.duration_ms == 320_000
    assert (kept.bpm, kept.key_camelot, kept.genre) == (123.0, "9B", "House")
    assert kept.isrc == "GBDUW0000059"
    assert kept.extras["also_on"] == ["beatport:1", "youtube:yt1"]
    assert result.provider_states == {
        "local": "fetched",
        "beatport": "fetched",
        "youtube": "fetched",
    }
    for provider in (local, bp, yt):
        assert [(q.text, q.normalized, q.limit, q.filters) for q in provider.calls] == [
            ("Daft PUNK", "daft punk", 60, [])
        ]

    # Before returning: the catalog (GetTrack answers from it), Search History and the
    # merged cache, complete and cached for ttl_search_s.
    for track in result.tracks:
        assert await env.catalog.get(track.ref) == track
        assert await env.catalog.context_of(track.ref) == "search:daft punk"
    entry = await env.history.get("daft punk")
    assert entry is not None
    assert entry.query_text == "Daft PUNK"
    assert entry.track_refs == refs(result.tracks)
    assert entry.provider_states == result.provider_states
    merged = await env.merged("daft punk")
    assert merged is not None
    assert merged.value["complete"] is True
    assert merged.value["query_text"] == "Daft PUNK"
    assert merged.value["provider_states"] == result.provider_states
    assert [Track.model_validate(t) for t in merged.value["tracks"]] == result.tracks
    assert merged.fresh_until - merged.created_at == pytest.approx(DAY)


async def test_providers_returning_more_than_asked_are_capped(env: Env) -> None:
    engine, reg = await env.start({"beatport": kind("beatport")}, search={"max_results": 5})
    running(reg, "beatport").results["many"] = [tr("beatport", str(i), f"T{i}") for i in range(9)]
    result = await engine.search("many")
    assert refs(result.tracks) == [f"beatport:{i}" for i in range(5)]
    assert running(reg, "beatport").calls[0].limit == 5
    merged = await env.merged("many")
    assert merged is not None and len(merged.value["tracks"]) == 5


# --------------------------------------------------------------------------------------
# The merged cache
# --------------------------------------------------------------------------------------


async def test_a_fresh_hit_answers_from_cache_and_bumps_history(env: Env) -> None:
    engine, reg = await env.start(
        {"beatport": kind("beatport"), "youtube": kind("youtube")},
        search={"honor_page_size": True},
    )
    first = await engine.search("abc")
    await engine.search("xyz")
    assert [e.query_norm for e in await env.history.list()] == ["xyz", "abc"]

    again = await engine.search("ABC", limit=1)
    assert again.from_cache
    assert again.query_text == "ABC" and again.query_norm == "abc"
    assert again.tracks == first.tracks[:1]
    assert again.provider_states == first.provider_states
    assert [len(running(reg, p).calls) for p in ("beatport", "youtube")] == [2, 2]

    await env.bg.wait_idle(timeout=5)  # a hit waits only briefly for its history bump
    history = await env.history.list()
    assert [e.query_norm for e in history] == ["abc", "xyz"]  # bumped to the top
    assert history[0].query_text == "ABC"
    assert history[0].track_refs == refs(first.tracks)  # every cached track, not one page


async def test_a_stale_hit_answers_at_once_and_refreshes_once(env: Env) -> None:
    engine, reg = await env.start(
        {"beatport": kind("beatport"), "youtube": kind("youtube")}, cache={"ttl_search_s": 100}
    )
    changed: list[str] = []
    engine.add_listener(changed.append)
    first = await engine.search("abc")
    env.clock.advance(101)  # the merged entry is stale now
    await env.drop_provider_cache("beatport", "youtube")  # so the refresh really refetches

    a, b = await asyncio.gather(engine.search("abc"), engine.search("abc"))
    assert a.from_cache and b.from_cache
    assert a.tracks == first.tracks == b.tracks
    await env.bg.wait_idle(timeout=5)
    assert [len(running(reg, p).calls) for p in ("beatport", "youtube")] == [2, 2]

    fresh = await engine.search("abc")
    assert fresh.from_cache
    assert fresh.tracks != first.tracks
    assert all("#2." in t.key for t in fresh.tracks)
    assert await env.history_refs("abc") == refs(fresh.tracks)
    for track in fresh.tracks:
        assert await env.catalog.get(track.ref) == track
    assert changed == ["abc"]
    merged = await env.merged("abc")
    assert merged is not None and merged.is_fresh(env.clock.time())


async def test_a_short_page_ttl_caps_the_merged_entry_and_the_refresh_is_announced(
    env: Env,
) -> None:
    engine, reg = await env.start({"beatport": kind("beatport"), "spotify": kind("spotify")})
    changed: list[str] = []
    engine.add_listener(changed.append)
    spotify = running(reg, "spotify")
    spotify.cache_ttl_s = 30  # BPM and key are still being fetched in the background
    first = await engine.search("abc")
    merged = await env.merged("abc")
    assert merged is not None and merged.value["complete"] is True
    assert merged.fresh_until - merged.created_at == pytest.approx(30)

    env.clock.advance(31)  # both the merged entry and Spotify's page are stale now
    spotify.cache_ttl_s = None  # the features have landed
    stale = await engine.search("abc")
    assert stale.from_cache and stale.tracks == first.tracks
    await env.bg.wait_idle(timeout=5)
    # The refresh refetched Spotify's stale page (no cache drop needed); Beatport's page
    # is still fresh and was not asked again.
    assert [len(running(reg, p).calls) for p in ("beatport", "spotify")] == [1, 2]
    assert changed == ["abc"]

    refreshed = await engine.search("abc")
    assert refreshed.from_cache
    assert sorted(t.key for t in refreshed.tracks if t.provider == "spotify") == [
        "abc#2.0",
        "abc#2.1",
    ]
    merged = await env.merged("abc")
    assert merged is not None and merged.fresh_until - merged.created_at == pytest.approx(DAY)


async def test_a_refresh_that_gets_no_answer_keeps_the_stale_result(env: Env) -> None:
    engine, reg = await env.start({"beatport": kind("beatport")}, cache={"ttl_search_s": 100})
    first = await engine.search("abc")
    env.clock.advance(101)
    await env.drop_provider_cache("beatport")
    running(reg, "beatport").error = ProviderUnavailable("down")
    assert (await engine.search("abc")).tracks == first.tracks
    await env.bg.wait_idle(timeout=5)
    merged = await env.merged("abc")
    assert merged is not None
    assert [Track.model_validate(t) for t in merged.value["tracks"]] == first.tracks
    assert (await engine.search("abc")).tracks == first.tracks


async def test_an_unreadable_merged_entry_counts_as_a_miss(env: Env) -> None:
    engine, _reg = await env.start({"beatport": kind("beatport")})
    key = merged_cache_key("abc", [])
    await env.cache.set(MERGED_NAMESPACE, key, {"tracks": [{"bogus": True}]}, ttl_s=1000)
    result = await engine.search("abc")
    assert not result.from_cache and result.tracks
    assert (await engine.search("abc")).from_cache


async def test_cached_reads_the_merged_cache_then_history(env: Env) -> None:
    engine, reg = await env.start({"beatport": kind("beatport")}, cache={"ttl_search_s": 100})
    assert await engine.cached("abc") is None
    assert await engine.cached("") is None
    first = await engine.search("Abc")
    expected = SearchResult(
        query_text="Abc",
        query_norm="abc",
        tracks=first.tracks,
        provider_states={"beatport": "fetched"},
        from_cache=True,
    )
    assert await engine.cached("abc") == expected
    assert await engine.cached(" ABC ") == expected  # normalized again, harmlessly
    env.clock.advance(101)
    assert await engine.cached("abc") == expected  # a stale entry still counts

    # Without the merged entry, the history entry's refs resolve through the catalog.
    await env.cache.delete(MERGED_NAMESPACE, merged_cache_key("abc", []))
    assert await engine.cached("abc") == expected
    await env.history.update_results(
        "abc", [first.tracks[1].ref, "gone:1", first.tracks[0].ref], {}
    )
    from_history = await engine.cached("abc")
    assert from_history is not None
    assert from_history.tracks == [first.tracks[1], first.tracks[0]]  # order kept, unknown skipped

    # A query only ever searched with filters has no unfiltered entry: history answers.
    running(reg, "beatport").results["xyz"] = [tr("beatport", "x1", genre="House")]
    await engine.search("xyz", filters=[TrackFilter(field="genre", values=["house"])])
    only = await engine.cached("xyz")
    assert only is not None and refs(only.tracks) == ["beatport:x1"]


# --------------------------------------------------------------------------------------
# Search History
# --------------------------------------------------------------------------------------


async def test_typed_prefixes_coalesce_into_one_history_entry(env: Env) -> None:
    engine, _reg = await env.start({"beatport": kind("beatport")})
    for text in ("da", "daf", "daft", "daft p", "Daft Punk"):
        await engine.search(text)
    entries = await env.history.list()
    assert [(e.query_norm, e.query_text) for e in entries] == [("daft punk", "Daft Punk")]
    env.clock.advance(11)  # past search.coalesce_window_s
    await engine.search("daft punk live")
    assert [e.query_norm for e in await env.history.list()] == ["daft punk live", "daft punk"]


async def test_storage_failures_never_fail_a_search(
    env: Env, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    engine, _reg = await env.start({"beatport": kind("beatport")})

    async def broken(*_args: Any, **_kwargs: Any) -> Any:
        raise sqlite3.OperationalError("disk I/O error")

    monkeypatch.setattr(env.history, "record", broken)
    monkeypatch.setattr(env.catalog, "put_many", broken)
    result = await engine.search("abc")
    assert len(result.tracks) == 2 and not result.from_cache
    assert "history write failed" in caplog.text and "catalog write failed" in caplog.text
    assert (await engine.search("abc")).from_cache  # the merged cache was still written


# --------------------------------------------------------------------------------------
# Deadlines and late results
# --------------------------------------------------------------------------------------


async def test_a_late_provider_lands_in_history_cache_and_catalog(
    env: Env, caplog: pytest.LogCaptureFixture
) -> None:
    engine, reg = await env.start(
        {
            "local": kind("local", playable=True),
            "beatport": kind("beatport"),
            "youtube": kind("youtube"),
        }
    )
    yt = running(reg, "youtube")
    yt.gate = asyncio.Event()
    landed = asyncio.Event()
    seen: list[str] = []

    def broken_listener(_query_norm: str) -> None:
        raise RuntimeError("listener bug")

    def listener(query_norm: str) -> None:
        seen.append(query_norm)
        landed.set()

    engine.add_listener(broken_listener)
    engine.add_listener(listener)

    result, elapsed = await timed(engine.search("late night", budget_s=0.5))
    assert elapsed < 0.5 + 0.2
    assert result.provider_states == {
        "local": "fetched",
        "beatport": "fetched",
        "youtube": "pending",
    }
    assert {t.provider for t in result.tracks} == {"local", "beatport"}
    early = refs(result.tracks)

    async def recorded() -> bool:
        return await env.history_refs("late night") == early

    await eventually(recorded)
    merged = await env.merged("late night")
    assert merged is not None
    assert merged.value["complete"] is False
    assert merged.fresh_until - merged.created_at == pytest.approx(INCOMPLETE_TTL_S)
    assert seen == []

    yt.gate.set()
    await asyncio.wait_for(landed.wait(), 5)
    await env.bg.wait_idle(timeout=5)
    assert seen == ["late night"]
    assert "search listener" in caplog.text and "listener bug" in caplog.text
    assert len(yt.calls) == 1  # the late task joined the call in flight

    entry = await env.history.get("late night")
    assert entry is not None
    assert entry.provider_states == {
        "local": "fetched",
        "beatport": "fetched",
        "youtube": "fetched",
    }
    # Owned rows stay on top; YouTube's rows take turns with Beatport's (every row matches
    # every query word), and the early rows keep their order.
    assert early[:2] == ["local:late night#1.0", "local:late night#1.1"]
    assert entry.track_refs == [
        *early[:2],
        "beatport:late night#1.0",
        "youtube:late night#1.0",
        "beatport:late night#1.1",
        "youtube:late night#1.1",
    ]
    late_refs = [ref for ref in entry.track_refs if ref not in early]
    assert late_refs and all(ref.startswith("youtube:") for ref in late_refs)
    for ref in late_refs:
        assert await env.catalog.context_of(ref) == "search:late night"
    merged = await env.merged("late night")
    assert merged is not None
    assert merged.value["complete"] is True
    assert merged.fresh_until - merged.created_at == pytest.approx(DAY)
    cached = await engine.cached("late night")
    assert cached is not None and refs(cached.tracks) == entry.track_refs


async def test_a_late_provider_that_fails_changes_nothing(env: Env) -> None:
    engine, reg = await env.start({"beatport": kind("beatport"), "youtube": kind("youtube")})
    yt = running(reg, "youtube")
    yt.gate = asyncio.Event()
    yt.error = ProviderUnavailable("down")
    seen: list[str] = []
    engine.add_listener(seen.append)
    result = await engine.search("q1", budget_s=0.3)
    assert result.provider_states["youtube"] == "pending"

    async def recorded() -> bool:
        return await env.history_refs("q1") == refs(result.tracks)

    await eventually(recorded)
    yt.gate.set()
    await env.bg.wait_idle(timeout=5)
    assert seen == []
    entry = await env.history.get("q1")
    assert entry is not None and entry.provider_states["youtube"] == "pending"
    assert entry.track_refs == refs(result.tracks)


async def test_a_repeated_search_joins_the_late_results_already_expected(env: Env) -> None:
    engine, reg = await env.start({"youtube": kind("youtube")})
    yt = running(reg, "youtube")
    yt.gate = asyncio.Event()
    seen: list[str] = []
    engine.add_listener(seen.append)
    first = await engine.search("again", budget_s=0.2)
    second = await engine.search("again", budget_s=0.2)
    for result in (first, second):
        assert result.tracks == [] and not result.from_cache
        assert result.provider_states == {"youtube": "pending"}
    assert await env.merged("again") is None  # nothing answered yet: nothing cached
    yt.gate.set()
    await env.bg.wait_idle(timeout=5)
    assert len(yt.calls) == 1
    assert seen == ["again"]  # one late task, one landing, one notification
    assert await env.history_refs("again") == ["youtube:again#1.0", "youtube:again#1.1"]
    third = await engine.search("again")
    assert third.from_cache and refs(third.tracks) == ["youtube:again#1.0", "youtube:again#1.1"]


async def test_late_results_never_resurrect_a_coalesced_history_entry(env: Env) -> None:
    engine, reg = await env.start({"beatport": kind("beatport"), "youtube": kind("youtube")})
    running(reg, "youtube").gate = gate = asyncio.Event()
    await engine.search("daf", budget_s=0.3)
    await engine.search("daft", budget_s=0.3)

    async def coalesced() -> bool:
        return [e.query_norm for e in await env.history.list()] == ["daft"]

    await eventually(coalesced)
    gate.set()
    await env.bg.wait_idle(timeout=5)
    assert [e.query_norm for e in await env.history.list()] == ["daft"]
    for query_norm in ("daf", "daft"):  # both merged entries still got the late tracks
        merged = await env.merged(query_norm)
        assert merged is not None
        assert merged.value["provider_states"]["youtube"] == "fetched"
        assert any(t["provider"] == "youtube" for t in merged.value["tracks"])


async def test_all_providers_failing_answer_fast_and_empty(env: Env) -> None:
    errors: dict[str, BaseException] = {
        "local": RuntimeError("a bug"),
        "beatport": AuthExpired("token expired"),
        "spotify": RateLimited(60.0),
        "youtube": ProviderUnavailable("no internet"),
    }
    engine, reg = await env.start({pid: kind(pid) for pid in errors})
    for pid, error in errors.items():
        running(reg, pid).error = error
    result, elapsed = await timed(engine.search("nothing works"))  # default 2.5 s budget
    assert elapsed < 1.0
    assert result.tracks == [] and not result.from_cache
    assert result.provider_states == {
        "local": "error",
        "beatport": "error",
        "spotify": "skipped",  # rate limited
        "youtube": "error",
    }
    assert await env.history_refs("nothing works") == []
    assert await env.cache.keys(MERGED_NAMESPACE) == []  # nobody answered: nothing cached
    await engine.search("nothing works")  # asked again, except the rate-limited one
    assert {pid: len(running(reg, pid).calls) for pid in errors} == {
        "local": 2,
        "beatport": 2,
        "spotify": 1,
        "youtube": 2,
    }


async def test_a_provider_timing_out_inside_the_budget_is_left_out(env: Env) -> None:
    engine, reg = await env.start(
        {"beatport": kind("beatport"), "youtube": kind("youtube", default_timeout_s=0.1)}
    )
    running(reg, "youtube").delay = 2.0
    seen: list[str] = []
    engine.add_listener(seen.append)
    result, elapsed = await timed(engine.search("slow tube", budget_s=1.5))
    assert elapsed < 0.6  # its own timeout, not the deadline
    assert result.provider_states == {"beatport": "fetched", "youtube": "timeout"}
    assert {t.provider for t in result.tracks} == {"beatport"}
    merged = await env.merged("slow tube")
    assert merged is not None and merged.value["complete"] is False
    await env.bg.wait_idle(timeout=5)
    assert seen == []  # nothing late to collect


async def test_hung_providers_and_a_slow_database_still_meet_the_deadline(env: Env) -> None:
    pids = ("local", "beatport", "youtube")
    engine, reg = await env.start({pid: kind(pid) for pid in pids})
    warm = await engine.search("warm")  # cached in memory before things go wrong
    for pid in pids:
        running(reg, pid).gate = asyncio.Event()  # never set: every call hangs

    result, elapsed = await timed(engine.search("stuck", budget_s=0.3))
    assert elapsed < 0.3 + 0.2
    assert result.tracks == [] and result.provider_states == dict.fromkeys(pids, "pending")

    env.db.delay = 1.5  # every read and write now takes 1.5 s
    result, elapsed = await timed(engine.search("stuck too", budget_s=0.3))
    assert elapsed < 0.3 + 0.2
    assert result.tracks == [] and result.provider_states == dict.fromkeys(pids, "pending")

    # A merged entry still in memory answers at once, even with the default 2.5 s budget:
    # the history bump does not hold the answer back, it finishes in the background.
    hit, elapsed = await timed(engine.search("warm"))
    assert elapsed < 0.3
    assert hit.from_cache and hit.tracks == warm.tracks


async def test_a_cancelled_search_leaves_the_provider_calls_running(env: Env) -> None:
    # The edge's backstop (or Engine leaving) cancels the RPC: the calls in flight still
    # land in the providers' cache for the next search.
    engine, reg = await env.start({"beatport": kind("beatport")})
    bp = running(reg, "beatport")
    bp.gate = asyncio.Event()
    task = asyncio.create_task(engine.search("cancel me", budget_s=2.0))
    await eventually(lambda: len(bp.calls) == 1)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    bp.gate.set()
    await env.bg.wait_idle(timeout=5)
    result = await engine.search("cancel me")
    assert result.provider_states == {"beatport": "fresh"}
    assert refs(result.tracks) == ["beatport:cancel me#1.0", "beatport:cancel me#1.1"]
    assert len(bp.calls) == 1


async def test_twenty_back_to_back_searches_meet_the_deadline(env: Env) -> None:
    pids = ("local", "beatport", "spotify", "youtube")
    engine, reg = await env.start({pid: kind(pid, playable=pid == "local") for pid in pids})
    rng = random.Random(20)
    for pid in pids:
        running(reg, pid).delay = lambda: rng.uniform(0.0, 0.04)
    words = [f"query {i}" for i in range(15)] + [f"query {i}" for i in range(5)]  # 5 cache hits
    slowest = 0.0
    for text in words:
        result, elapsed = await timed(engine.search(text))  # the default 2.5 s deadline
        slowest = max(slowest, elapsed)
        assert {t.provider for t in result.tracks} == set(pids)
    assert slowest < 1.0

    # Again with one provider hung on every call and a short budget: no missed deadline,
    # and the others' results are never starved by the late work piling up.
    running(reg, "youtube").gate = asyncio.Event()
    budget = 0.2
    for i in range(20):
        result, elapsed = await timed(engine.search(f"hung {i}", budget_s=budget))
        assert elapsed < budget + 0.2, (i, elapsed)
        assert result.provider_states["youtube"] == "pending"
        assert {t.provider for t in result.tracks} == {"local", "beatport", "spotify"}


async def test_concurrent_identical_searches_share_the_provider_calls(env: Env) -> None:
    engine, reg = await env.start({"beatport": kind("beatport", default_timeout_s=10.0)})
    running(reg, "beatport").delay = 0.05
    results = await asyncio.gather(*(engine.search("same") for _ in range(5)))
    assert len(running(reg, "beatport").calls) == 1
    assert all(r.tracks == results[0].tracks for r in results)


# --------------------------------------------------------------------------------------
# Provider outages
# --------------------------------------------------------------------------------------


async def test_a_provider_with_an_open_circuit_still_serves_its_stale_cache(env: Env) -> None:
    engine, reg = await env.start(
        {"beatport": kind("beatport"), "youtube": kind("youtube")},
        cache={"ttl_search_s": 1000},
        failure_threshold=1,
        cooldown_s=5000,
        max_cooldown_s=5000,
    )
    bp = running(reg, "beatport")
    # Beatport answered "warm" before (its own cache, asked exactly as the engine asks).
    warm = SearchQuery(text="warm", normalized="warm", limit=60)
    assert (await reg.search("beatport", warm, budget_s=1)).state == "fetched"
    bp.error = ProviderUnavailable("down")
    assert (
        await reg.search("beatport", SearchQuery(text="x", normalized="x"), budget_s=1)
    ).state == "error"
    assert not reg.available("beatport")
    env.clock.advance(1001)  # Beatport's entry is stale; its circuit is still open
    calls = len(bp.calls)

    result = await engine.search("warm")
    assert result.provider_states == {"beatport": "stale", "youtube": "fetched"}
    assert refs(result.tracks) == [
        "beatport:warm#1.0",
        "youtube:warm#1.0",
        "beatport:warm#1.1",
        "youtube:warm#1.1",
    ]
    assert len(bp.calls) == calls  # never called while its circuit is open
    merged = await env.merged("warm")
    assert merged is not None and merged.value["complete"] is False  # back within minutes
    assert merged.fresh_until - merged.created_at == pytest.approx(INCOMPLETE_TTL_S)

    # Nothing cached for a new query: Beatport is skipped and YouTube still answers.
    cold = await engine.search("cold")
    assert cold.provider_states == {"beatport": "skipped", "youtube": "fetched"}
    assert {t.provider for t in cold.tracks} == {"youtube"}


# --------------------------------------------------------------------------------------
# Filters and page size
# --------------------------------------------------------------------------------------


async def test_filters_reach_the_providers_and_apply_to_the_merged_list(env: Env) -> None:
    engine, reg = await env.start(
        {"beatport": kind("beatport"), "spotify": kind("spotify")},
        search={"cross_provider_dedupe": True},
    )
    bp, sp = running(reg, "beatport"), running(reg, "spotify")
    bp.results["mix"] = [
        tr("beatport", "b1", "Deep One", bpm=124.0),  # no genre of its own
        tr("beatport", "b2", "Hard One", genre="Techno", bpm=140.0),
    ]
    sp.results["mix"] = [
        tr("spotify", "s1", "Deep One", genre="House"),
        tr("spotify", "s2", "Other House", genre="house"),
    ]
    filters = [TrackFilter(field="genre", values=["House"])]
    result = await engine.search("mix", filters=filters)
    # Filters apply after the merge: b1 got its genre from its Spotify duplicate.
    assert refs(result.tracks) == ["beatport:b1", "spotify:s2"]
    assert result.tracks[0].genre == "House"
    # The providers were asked the plain query, and history keeps the whole result.
    assert bp.calls[-1].filters == [] and sp.calls[-1].filters == []
    every = ["beatport:b1", "spotify:s2", "beatport:b2"]  # the providers take turns
    assert await env.history_refs("mix") == every

    # Category entries and Match answer from the same merged entry, without the providers.
    calls = len(bp.calls), len(sp.calls)
    both = [*filters, TrackFilter(field="bpm", values=["124"])]
    narrowed = await engine.search("mix", filters=both)
    assert narrowed.from_cache and refs(narrowed.tracks) == ["beatport:b1"]
    unfiltered = await engine.search("mix")
    assert unfiltered.from_cache and refs(unfiltered.tracks) == every
    assert (len(bp.calls), len(sp.calls)) == calls
    assert await env.history_refs("mix") == every  # never the filtered subset


async def test_page_size_is_honoured_up_to_max_results(env: Env) -> None:
    engine, reg = await env.start(
        {"beatport": kind("beatport")}, search={"max_results": 5, "honor_page_size": True}
    )
    running(reg, "beatport").results["many"] = [tr("beatport", str(i), f"T{i}") for i in range(8)]
    first = await engine.search("many", limit=2)
    assert refs(first.tracks) == ["beatport:0", "beatport:1"]
    for limit, expected in ((10, 5), (None, 5), (0, 5), (-1, 5), (3, 3)):
        result = await engine.search("many", limit=limit)  # one merged entry serves all
        assert result.from_cache and len(result.tracks) == expected, limit
    assert len(running(reg, "beatport").calls) == 1

    # The default: the edge pages the results itself, as Engine DJ does.
    ignoring, _reg = await env.start({"spotify": kind("spotify")}, search={"max_results": 5})
    running(_reg, "spotify").results["plenty"] = [tr("spotify", str(i), f"T{i}") for i in range(8)]
    assert len((await ignoring.search("plenty", limit=2)).tracks) == 5


# --------------------------------------------------------------------------------------
# Settled Search History and the remote debounce
# --------------------------------------------------------------------------------------


async def test_history_records_a_query_only_once_it_has_settled(env: Env) -> None:
    engine, _reg = await env.start(
        {"beatport": kind("beatport")}, search={"history_settle_ms": 150}
    )
    recorded: list[int] = []
    engine.add_history_listener(lambda: recorded.append(1))
    for typed in ("da", "daf", "daft"):  # one search per keystroke
        await engine.search(typed)
    assert await env.history.list() == []  # nothing yet: the player is still typing
    await eventually(lambda: bool(recorded), timeout=3)
    entries = await env.history.list()
    assert [e.query_norm for e in entries] == ["daft"]  # one entry, one announcement
    assert recorded == [1]

    # Opening or loading a result records at once; flushing with nothing waiting is a no-op.
    await engine.search("techno")
    await engine.flush_history()
    assert [e.query_norm for e in await env.history.list()] == ["techno", "daft"]
    assert recorded == [1, 1]
    await engine.flush_history()
    await asyncio.sleep(0.3)  # the cancelled settle timer never fires
    assert recorded == [1, 1]


async def test_late_results_before_the_settle_go_into_the_record(env: Env) -> None:
    engine, reg = await env.start(
        {"local": kind("local"), "beatport": kind("beatport")},
        search={"history_settle_ms": 400, "deadline_ms": 300},
    )
    bp = running(reg, "beatport")
    bp.delay = 0.5  # misses the deadline, lands before the query settles
    result = await engine.search("slow one")
    assert [t.provider for t in result.tracks] == ["local", "local"]
    await eventually(lambda: env.history_refs("slow one"), timeout=5)
    refs_now = await env.history_refs("slow one")
    assert refs_now is not None and {r.partition(":")[0] for r in refs_now} == {
        "local",
        "beatport",
    }


async def test_remote_providers_wait_for_the_debounce_and_a_cancel_skips_them(
    env: Env,
) -> None:
    engine, reg = await env.start(
        {"local": kind("local"), "beatport": kind("beatport")},
        search={"remote_debounce_ms": 300},
    )
    local, bp = running(reg, "local"), running(reg, "beatport")
    # A keystroke the player superseded: cancelled within the debounce.
    task = asyncio.create_task(engine.search("da"))
    await eventually(lambda: bool(local.calls), timeout=2)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    await asyncio.sleep(0.4)
    assert bp.calls == []  # Beatport never heard of "da"
    await env.bg.wait_idle(timeout=5)
    assert await env.history.list() == []  # nor did Search History

    # The query the DJ stopped at: local at once, remote after the debounce.
    started = time.perf_counter()
    result = await engine.search("daft")
    assert {t.provider for t in result.tracks} == {"local", "beatport"}
    assert time.perf_counter() - started >= 0.29
    assert [q.normalized for q in bp.calls] == ["daft"]


# --------------------------------------------------------------------------------------
# Relevance ranking, provider prefixes and partial pages
# --------------------------------------------------------------------------------------


async def test_an_exact_match_is_never_pushed_out_by_a_flood_of_loose_ones(env: Env) -> None:
    engine, reg = await env.start(
        {"beatport": kind("beatport"), "spotify": kind("spotify"), "youtube": kind("youtube")}
    )
    query = "high note k motionz"
    running(reg, "beatport").results[query] = [
        tr("beatport", f"b{i}", "High Note", (f"Other {i}",), mix="Original Mix") for i in range(60)
    ]
    running(reg, "spotify").results[query] = [
        tr("spotify", f"s{i}", f"Song {i}", ("K Motionz",)) for i in range(8)
    ]
    running(reg, "youtube").results[query] = [
        tr("youtube", f"y{i}", f"Video {i}", ("K Motionz",)) for i in range(7)
    ] + [tr("youtube", "exact", "High Note", ("K Motionz", "Emily Makis"))]
    result = await engine.search(query)
    assert len(result.tracks) == 60
    assert result.tracks[0].ref == "youtube:exact"
    counts = {pid: sum(t.provider == pid for t in result.tracks) for pid in PRIORITY}
    # Beatport's 60 loose rows are capped at 20 before the others; its rest fills the end.
    assert counts == {"local": 0, "beatport": 44, "spotify": 8, "youtube": 8}
    assert [t.provider for t in result.tracks[:20]].count("beatport") <= 10


async def test_a_provider_prefix_searches_only_that_provider(env: Env) -> None:
    engine, reg = await env.start(
        {"beatport": kind("beatport"), "youtube": kind("youtube"), "zz": kind("zz", tag="ZT")}
    )
    bp, yt, zz = running(reg, "beatport"), running(reg, "youtube"), running(reg, "zz")
    for text in ("yt: Daft Punk", "YouTube:daft punk"):
        result = await engine.search(text)
        assert result.query_text == text and {t.provider for t in result.tracks} == {"youtube"}
        assert set(result.provider_states) == {"youtube"}
    assert bp.calls == []
    assert [(q.text, q.normalized) for q in yt.calls] == [("Daft Punk", "daft punk")]  # cached
    # History and the merged cache keep the whole text: a scoped search is its own entry.
    entry = await env.history.get("yt: daft punk")
    assert entry is not None and entry.query_text == "yt: Daft Punk"
    assert await env.merged("yt: daft punk") is not None
    assert await env.history.get("daft punk") is None

    # A running provider's id and tag work without configuration.
    zt = await engine.search("zt: daft punk")
    assert {t.provider for t in zt.tracks} == {"zz"} and len(zz.calls) == 1

    # An unknown prefix is plain text, searched everywhere.
    plain = await engine.search("xx: daft punk")
    assert {t.provider for t in plain.tracks} == {"beatport", "youtube", "zz"}
    assert bp.calls[-1].text == "xx: daft punk"

    # A prefix alone leaves nothing to search.
    assert (await engine.search("yt:")).tracks == []
    assert len(yt.calls) == 2  # "xx: daft punk" only


async def test_configured_prefixes_extend_the_derived_ones(env: Env) -> None:
    engine, reg = await env.start(
        {"beatport": kind("beatport"), "youtube": kind("youtube")},
        search={"provider_prefixes": {"Tube:": "youtube"}},
    )
    result = await engine.search("TUBE: daft punk")
    assert {t.provider for t in result.tracks} == {"youtube"}
    assert running(reg, "beatport").calls == []
    # Only the configured aliases replace the defaults; ids and tags still work.
    assert {t.provider for t in (await engine.search("beatport: x y")).tracks} == {"beatport"}
    assert {t.provider for t in (await engine.search("yt: x y")).tracks} == {"beatport", "youtube"}


async def test_a_partial_page_is_cached_as_incomplete(env: Env) -> None:
    engine, reg = await env.start({"beatport": kind("beatport"), "youtube": kind("youtube")})
    running(reg, "youtube").partial = True  # say, its slower backend missed the soft wait
    result = await engine.search("partial one")
    assert result.provider_states == {"beatport": "fetched", "youtube": "fetched"}
    merged = await env.merged("partial one")
    assert merged is not None and merged.value["complete"] is False
    assert merged.fresh_until - merged.created_at == pytest.approx(INCOMPLETE_TTL_S)
