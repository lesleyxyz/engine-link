"""Provider call cache (hub/core/cache.py): TTLs, stale-while-revalidate, single flight,
the in-memory LRU and the provider-facing namespaced view."""

from __future__ import annotations

import asyncio
import inspect
import json
import logging
import sqlite3
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any

import pytest

from hub.core.background import BackgroundTasks
from hub.core.cache import Cache, CacheEntry, CacheResult, call_key
from hub.core.models import Track
from hub.providers.base import NamespacedCache
from hub.storage.db import Database
from tests.fakes import FakeClock, sample_track

LOG = logging.getLogger("test.cache")


@pytest.fixture
def clock() -> FakeClock:
    return FakeClock()


@pytest.fixture
async def db(tmp_path: Path) -> AsyncIterator[Database]:
    database = Database(tmp_path / "hub.sqlite3")
    await database.open()
    try:
        yield database
    finally:
        await database.close()


@pytest.fixture
async def bg() -> AsyncIterator[BackgroundTasks]:
    tasks = BackgroundTasks(LOG)
    try:
        yield tasks
    finally:
        await tasks.close(timeout=2.0)


@pytest.fixture
def cache(db: Database, clock: FakeClock, bg: BackgroundTasks) -> Cache:
    return Cache(db, clock, bg, memory_items=64, stale_grace_s=100.0)


class Fetcher:
    """A fetch function that counts calls, can be held at a gate and can fail."""

    def __init__(
        self,
        value: Any = "value",
        *,
        gate: asyncio.Event | None = None,
        error: BaseException | None = None,
    ) -> None:
        self.value = value
        self.gate = gate
        self.error = error
        self.calls = 0
        self.cancelled = False

    async def __call__(self) -> Any:
        self.calls += 1
        try:
            if self.gate is not None:
                await self.gate.wait()
        except asyncio.CancelledError:
            self.cancelled = True
            raise
        if self.error is not None:
            raise self.error
        return self.value


async def row_count(db: Database) -> int:
    count: int = await db.fetchval("SELECT count(*) FROM cache")
    return count


def count_db_reads(db: Database, monkeypatch: pytest.MonkeyPatch) -> list[str]:
    reads: list[str] = []
    real = db.fetchone

    async def counting(sql: str, params: Any = ()) -> Any:
        reads.append(sql)
        return await real(sql, params)

    monkeypatch.setattr(db, "fetchone", counting)
    return reads


def count_finished_reads(db: Database, monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """Like count_db_reads, but counts a read once it returned. A get_or_fetch caller runs
    synchronously from its read's return into its wait on the shared fetch, so when the
    test task sees N finished reads, N callers have joined (or started) the fetch."""
    finished: list[str] = []
    real = db.fetchone

    async def counting(sql: str, params: Any = ()) -> Any:
        row = await real(sql, params)
        finished.append(sql)
        return row

    monkeypatch.setattr(db, "fetchone", counting)
    return finished


async def wait_until(predicate: Any, timeout: float = 5.0) -> None:
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while not predicate():
        if loop.time() > deadline:
            raise TimeoutError("condition not reached")
        await asyncio.sleep(0.002)


# --------------------------------------------------------------------------------------
# call_key, set / get_entry
# --------------------------------------------------------------------------------------


def test_call_key_is_canonical() -> None:
    a = call_key("search", {"q": "daft punk", "limit": 50, "filters": []})
    b = call_key("search", {"filters": [], "limit": 50, "q": "daft punk"})
    assert a == b
    assert a.startswith("search:") and len(a.split(":", 1)[1]) == 40
    assert call_key("search", {"q": "daft"}) != a
    assert call_key("browse", {"q": "daft punk", "limit": 50, "filters": []}) != a


async def test_entry_lifecycle_fresh_stale_gone(cache: Cache, clock: FakeClock) -> None:
    created = clock.time()
    await cache.set("ns", "k", {"a": [1, 2]}, ttl_s=10, stale_s=5)
    entry = await cache.get_entry("ns", "k")
    assert entry == CacheEntry({"a": [1, 2]}, created, created + 10, created + 15)
    assert entry.is_fresh(clock.time())
    clock.advance(10)
    entry = await cache.get_entry("ns", "k")
    assert entry is not None and not entry.is_fresh(clock.time())
    assert entry.is_usable(clock.time())
    clock.advance(5)
    assert await cache.get_entry("ns", "k") is None


async def test_default_stale_grace(cache: Cache, clock: FakeClock) -> None:
    await cache.set("ns", "k", 1, ttl_s=10)
    entry = await cache.get_entry("ns", "k")
    assert entry is not None and entry.stale_until == clock.time() + 10 + 100.0


async def test_values_come_back_as_their_json_round_trip(cache: Cache, db: Database) -> None:
    original = {"tuple": (1, 2), "text": "Beyoncé \udc80", "n": None}
    await cache.set("ns", "k", original, ttl_s=10, args={"q": "x"})
    entry = await cache.get_entry("ns", "k")
    assert entry is not None
    assert entry.value == {"tuple": [1, 2], "text": "Beyoncé \udc80", "n": None}
    original["n"] = "mutated after set"
    assert (await cache.get_entry("ns", "k")).value["n"] is None  # type: ignore[union-attr]
    row = await db.fetchone("SELECT args FROM cache WHERE namespace = 'ns' AND key = 'k'")
    assert row is not None and json.loads(row["args"]) == {"q": "x"}


async def test_delete(cache: Cache, db: Database) -> None:
    await cache.set("ns", "k", 1, ttl_s=10)
    await cache.delete("ns", "k")
    assert await cache.get_entry("ns", "k") is None
    assert await row_count(db) == 0
    await cache.delete("ns", "never-there")  # no error


async def test_keys_by_prefix_only_usable_and_literal(cache: Cache, clock: FakeClock) -> None:
    for key in ("a1", "a2", "b1", "a%", "a_x", "aé"):
        await cache.set("ns", key, 1, ttl_s=10)
    await cache.set("ns", "a-expired", 1, ttl_s=1, stale_s=1)
    await cache.set("other", "a3", 1, ttl_s=10)
    clock.advance(5)
    assert sorted(await cache.keys("ns", "a")) == ["a%", "a1", "a2", "a_x", "aé"]
    assert await cache.keys("ns", "a%") == ["a%"]  # no LIKE wildcards
    assert await cache.keys("ns", "a_") == ["a_x"]
    assert await cache.keys("ns", "aé") == ["aé"]
    assert sorted(await cache.keys("ns")) == ["a%", "a1", "a2", "a_x", "aé", "b1"]
    assert await cache.keys("ns", "zzz") == []


async def test_gc_removes_expired_rows_and_memory(
    cache: Cache, db: Database, clock: FakeClock
) -> None:
    await cache.set("ns", "short", 1, ttl_s=1, stale_s=1)
    await cache.set("ns", "long", 2, ttl_s=100)
    clock.advance(5)
    assert await cache.gc() == 1
    assert await row_count(db) == 1
    assert await cache.get_entry("ns", "short") is None
    assert (await cache.get_entry("ns", "long")) is not None
    assert await cache.gc() == 0


async def test_gc_handles_more_rows_than_one_batch(
    cache: Cache, db: Database, clock: FakeClock
) -> None:
    now = clock.time()
    await db.executemany(
        "INSERT INTO cache (namespace, key, value, created_at, fresh_until, stale_until)"
        " VALUES ('bulk', ?, '1', ?, ?, ?)",
        [(f"k{i}", now - 10, now - 5, now - 1) for i in range(4500)],
    )
    await cache.set("bulk", "alive", 1, ttl_s=10)
    assert await cache.gc() == 4500
    assert await row_count(db) == 1


# --------------------------------------------------------------------------------------
# The in-memory LRU
# --------------------------------------------------------------------------------------


async def test_lru_capacity_and_database_fallback(
    db: Database, clock: FakeClock, bg: BackgroundTasks, monkeypatch: pytest.MonkeyPatch
) -> None:
    cache = Cache(db, clock, bg, memory_items=3)
    for i in range(5):
        await cache.set("ns", f"k{i}", i, ttl_s=100)
    reads = count_db_reads(db, monkeypatch)
    for i in (4, 3, 2):  # the three most recent are in memory
        assert (await cache.get_entry("ns", f"k{i}")).value == i  # type: ignore[union-attr]
    assert reads == []
    assert (await cache.get_entry("ns", "k0")).value == 0  # type: ignore[union-attr]
    assert len(reads) == 1  # evicted: read from the database, then remembered
    assert (await cache.get_entry("ns", "k0")).value == 0  # type: ignore[union-attr]
    assert len(reads) == 1
    # k0 pushed out the least recently used entry (k4), not the most recent ones.
    await cache.get_entry("ns", "k2")
    assert len(reads) == 1
    await cache.get_entry("ns", "k4")
    assert len(reads) == 2


async def test_lru_disabled(
    db: Database, clock: FakeClock, bg: BackgroundTasks, monkeypatch: pytest.MonkeyPatch
) -> None:
    cache = Cache(db, clock, bg, memory_items=0)
    await cache.set("ns", "k", "v", ttl_s=100)
    reads = count_db_reads(db, monkeypatch)
    assert (await cache.get_entry("ns", "k")).value == "v"  # type: ignore[union-attr]
    assert (await cache.get_entry("ns", "k")).value == "v"  # type: ignore[union-attr]
    assert len(reads) == 2


async def test_lru_never_serves_past_stale_until(
    cache: Cache, db: Database, clock: FakeClock
) -> None:
    await cache.set("ns", "k", "v", ttl_s=10, stale_s=10)
    # Remove the row behind the cache's back: only memory can answer now.
    await db.execute("DELETE FROM cache")
    clock.advance(15)
    assert (await cache.get_entry("ns", "k")).value == "v"  # type: ignore[union-attr]
    clock.advance(5)
    assert await cache.get_entry("ns", "k") is None


async def test_a_read_racing_a_write_never_puts_the_older_value_in_memory(
    db: Database, clock: FakeClock, bg: BackgroundTasks, monkeypatch: pytest.MonkeyPatch
) -> None:
    await Cache(db, clock, bg).set("ns", "k", "old", ttl_s=100)
    cache = Cache(db, clock, bg)  # cold memory
    parked = asyncio.Event()
    release = asyncio.Event()
    real = db.fetchone

    async def slow_read(sql: str, params: Any = ()) -> Any:
        row = await real(sql, params)  # reads "old"
        parked.set()
        await release.wait()
        return row

    monkeypatch.setattr(db, "fetchone", slow_read)
    reader = asyncio.create_task(cache.get_entry("ns", "k"))
    await parked.wait()
    await cache.set("ns", "k", "new", ttl_s=100)  # lands while the read is parked
    release.set()
    entry = await reader
    assert entry is not None and entry.value == "new"

    async def no_reads(*_args: Any) -> Any:
        raise AssertionError("must be served from memory")

    monkeypatch.setattr(db, "fetchone", no_reads)
    assert (await cache.get_entry("ns", "k")).value == "new"  # type: ignore[union-attr]


# --------------------------------------------------------------------------------------
# get_or_fetch
# --------------------------------------------------------------------------------------


async def test_fresh_hit_does_not_fetch(cache: Cache) -> None:
    await cache.set("ns", "k", "cached", ttl_s=100)
    fetch = Fetcher("fetched")
    result = await cache.get_or_fetch("ns", "k", fetch, ttl_s=100, budget_s=1)
    assert result == CacheResult("cached", "fresh")
    assert result.has_value and fetch.calls == 0


async def test_miss_within_budget_fetches_and_stores(cache: Cache, db: Database) -> None:
    fetch = Fetcher({"tracks": [1, 2]})
    result = await cache.get_or_fetch(
        "call:p:search", "k", fetch, ttl_s=100, budget_s=1, args={"q": "x"}
    )
    assert result == CacheResult({"tracks": [1, 2]}, "fetched")
    row = await db.fetchone("SELECT value, args FROM cache WHERE namespace = 'call:p:search'")
    assert row is not None
    assert json.loads(row["value"]) == {"tracks": [1, 2]}
    assert json.loads(row["args"]) == {"q": "x"}
    again = await cache.get_or_fetch("call:p:search", "k", fetch, ttl_s=100, budget_s=1)
    assert again.state == "fresh" and again.value == {"tracks": [1, 2]}
    assert fetch.calls == 1


async def test_budget_none_waits_for_completion(cache: Cache) -> None:
    gate = asyncio.Event()
    fetch = Fetcher("slow", gate=gate)
    asyncio.get_running_loop().call_later(0.05, gate.set)
    result = await cache.get_or_fetch("ns", "k", fetch, ttl_s=10, budget_s=None)
    assert result == CacheResult("slow", "fetched")


async def test_errors_are_not_cached(cache: Cache, db: Database) -> None:
    boom = LookupError("provider down")
    fetch = Fetcher(error=boom)
    result = await cache.get_or_fetch("ns", "k", fetch, ttl_s=10, budget_s=1)
    assert result.state == "error" and result.error is boom and result.value is None
    assert not result.has_value
    assert await row_count(db) == 0
    fetch.error = None
    fetch.value = "recovered"
    result = await cache.get_or_fetch("ns", "k", fetch, ttl_s=10, budget_s=1)
    assert result == CacheResult("recovered", "fetched")
    assert fetch.calls == 2


async def test_twenty_concurrent_misses_fetch_exactly_once(
    cache: Cache, db: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    gate = asyncio.Event()
    fetch = Fetcher("shared", gate=gate)
    reads = count_finished_reads(db, monkeypatch)
    callers = [
        asyncio.create_task(cache.get_or_fetch("ns", "k", fetch, ttl_s=10, budget_s=5))
        for _ in range(20)
    ]
    await wait_until(lambda: len(reads) == 20)  # all 20 missed and joined
    gate.set()
    results = await asyncio.gather(*callers)
    assert fetch.calls == 1
    assert all(r == CacheResult("shared", "fetched") for r in results)
    assert (await cache.get_or_fetch("ns", "k", fetch, ttl_s=10, budget_s=5)).state == "fresh"
    assert fetch.calls == 1


async def test_different_keys_fetch_independently(cache: Cache) -> None:
    fa, fb = Fetcher("a"), Fetcher("b")
    ra, rb = await asyncio.gather(
        cache.get_or_fetch("ns", "a", fa, ttl_s=10, budget_s=1),
        cache.get_or_fetch("ns", "b", fb, ttl_s=10, budget_s=1),
    )
    assert (ra.value, rb.value) == ("a", "b")
    assert fa.calls == fb.calls == 1


async def test_miss_over_budget_is_pending_and_the_fetch_lands_later(
    cache: Cache, bg: BackgroundTasks
) -> None:
    gate = asyncio.Event()
    fetch = Fetcher("late", gate=gate)
    loop = asyncio.get_running_loop()
    started = loop.time()
    result = await cache.get_or_fetch("ns", "k", fetch, ttl_s=10, budget_s=0.05)
    assert loop.time() - started < 1.0  # Engine never waits past the budget
    assert result == CacheResult(None, "pending")
    # Another caller in the meantime joins the same fetch.
    joined = await cache.get_or_fetch("ns", "k", fetch, ttl_s=10, budget_s=0.01)
    assert joined.state == "pending" and fetch.calls == 1
    gate.set()
    await bg.wait_idle(timeout=2.0)
    after = await cache.get_or_fetch("ns", "k", fetch, ttl_s=10, budget_s=0.05)
    assert after == CacheResult("late", "fresh")
    assert fetch.calls == 1


async def test_pending_fetch_that_fails_is_not_cached(
    cache: Cache, bg: BackgroundTasks, caplog: pytest.LogCaptureFixture
) -> None:
    gate = asyncio.Event()
    fetch = Fetcher(gate=gate, error=LookupError("late failure"))
    assert (await cache.get_or_fetch("ns", "k", fetch, ttl_s=10, budget_s=0.01)).state == "pending"
    with caplog.at_level(logging.WARNING, logger="hub.core.cache"):
        gate.set()
        await bg.wait_idle(timeout=2.0)
    assert "late failure" in caplog.text
    fetch.error = None
    result = await cache.get_or_fetch("ns", "k", fetch, ttl_s=10, budget_s=1)
    assert result == CacheResult("value", "fetched")
    assert fetch.calls == 2


async def test_cancelled_caller_does_not_cancel_the_fetch(
    cache: Cache, bg: BackgroundTasks
) -> None:
    gate = asyncio.Event()
    fetch = Fetcher("kept", gate=gate)
    caller = asyncio.create_task(cache.get_or_fetch("ns", "k", fetch, ttl_s=10, budget_s=None))
    await wait_until(lambda: fetch.calls == 1)  # the caller now waits on the fetch
    caller.cancel()
    with pytest.raises(asyncio.CancelledError):
        await caller
    gate.set()
    await bg.wait_idle(timeout=2.0)
    assert not fetch.cancelled
    assert (await cache.get_entry("ns", "k")).value == "kept"  # type: ignore[union-attr]


async def test_close_cancels_a_pending_fetch(
    cache: Cache, bg: BackgroundTasks, db: Database
) -> None:
    fetch = Fetcher(gate=asyncio.Event())
    assert (await cache.get_or_fetch("ns", "k", fetch, ttl_s=10, budget_s=0.01)).state == "pending"
    await bg.close(timeout=2.0)
    await wait_until(lambda: fetch.cancelled)
    assert await row_count(db) == 0


async def test_stale_hit_serves_old_value_and_refreshes_once(
    cache: Cache, bg: BackgroundTasks, clock: FakeClock
) -> None:
    await cache.set("ns", "k", "old", ttl_s=10)
    clock.advance(11)
    gate = asyncio.Event()
    fetch = Fetcher("new", gate=gate)
    results = await asyncio.gather(
        *(cache.get_or_fetch("ns", "k", fetch, ttl_s=10, budget_s=1) for _ in range(5))
    )
    assert all(r == CacheResult("old", "stale") for r in results)
    await wait_until(lambda: fetch.calls == 1)
    await asyncio.sleep(0.02)  # room for a (wrong) second refresh to show up
    assert fetch.calls == 1
    gate.set()
    await bg.wait_idle(timeout=2.0)
    assert fetch.calls == 1
    assert await cache.get_or_fetch("ns", "k", fetch, ttl_s=10, budget_s=1) == CacheResult(
        "new", "fresh"
    )


async def test_failed_refresh_keeps_the_stale_entry(
    cache: Cache, bg: BackgroundTasks, clock: FakeClock, caplog: pytest.LogCaptureFixture
) -> None:
    await cache.set("ns", "k", "old", ttl_s=10)
    clock.advance(11)
    fetch = Fetcher(error=ConnectionError("still down"))
    with caplog.at_level(logging.WARNING, logger="hub.core.cache"):
        result = await cache.get_or_fetch("ns", "k", fetch, ttl_s=10, budget_s=1)
        await bg.wait_idle(timeout=2.0)
    assert result == CacheResult("old", "stale")
    assert fetch.calls == 1
    assert "still down" in caplog.text
    again = await cache.get_or_fetch("ns", "k", fetch, ttl_s=10, budget_s=1)
    assert again == CacheResult("old", "stale")  # still served; another refresh started
    await bg.wait_idle(timeout=2.0)
    assert fetch.calls == 2


async def test_refresh_stale_false_does_not_refresh(
    cache: Cache, bg: BackgroundTasks, clock: FakeClock
) -> None:
    await cache.set("ns", "k", "old", ttl_s=10)
    clock.advance(11)
    fetch = Fetcher("new")
    result = await cache.get_or_fetch("ns", "k", fetch, ttl_s=10, budget_s=1, refresh_stale=False)
    await bg.wait_idle(timeout=2.0)
    assert result == CacheResult("old", "stale") and fetch.calls == 0


async def test_a_miss_joins_an_in_flight_refresh(
    cache: Cache,
    bg: BackgroundTasks,
    clock: FakeClock,
    db: Database,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    await cache.set("ns", "k", "old", ttl_s=10, stale_s=10)
    clock.advance(11)
    gate = asyncio.Event()
    fetch = Fetcher("new", gate=gate)
    assert (await cache.get_or_fetch("ns", "k", fetch, ttl_s=10, budget_s=1)).state == "stale"
    await wait_until(lambda: fetch.calls == 1)  # the refresh is now fetching
    clock.advance(20)  # the stale entry is gone entirely
    reads = count_finished_reads(db, monkeypatch)
    caller = asyncio.create_task(cache.get_or_fetch("ns", "k", fetch, ttl_s=10, budget_s=2))
    await wait_until(lambda: len(reads) == 1)  # missed, and joined the refresh's fetch
    gate.set()
    assert await caller == CacheResult("new", "fetched")
    await bg.wait_idle(timeout=2.0)
    assert fetch.calls == 1


async def test_ttl_can_depend_on_the_value(cache: Cache, clock: FakeClock) -> None:
    fetch = Fetcher({"ttl": 42})
    await cache.get_or_fetch("ns", "k", fetch, ttl_s=lambda v: v["ttl"], budget_s=1)
    entry = await cache.get_entry("ns", "k")
    assert entry is not None and entry.fresh_until == clock.time() + 42


async def test_encode_and_decode_hooks(db: Database, clock: FakeClock, bg: BackgroundTasks) -> None:
    track = sample_track("beatport", "7", bpm=126.0, key_camelot="5A")

    def encode(t: Track) -> Any:
        return t.model_dump(mode="json")

    for memory_items in (64, 0):  # from the LRU and straight from the database
        cache = Cache(db, clock, bg, memory_items=memory_items)
        key = f"k{memory_items}"
        fetched = await cache.get_or_fetch(
            "ns",
            key,
            Fetcher(track),
            ttl_s=10,
            budget_s=1,
            encode=encode,
            decode=Track.model_validate,
        )
        assert fetched.state == "fetched" and fetched.value is track
        stored = await cache.get_entry("ns", key)
        assert stored is not None and stored.value == track.model_dump(mode="json")
        hit = await cache.get_or_fetch(
            "ns",
            key,
            Fetcher(None),
            ttl_s=10,
            budget_s=1,
            encode=encode,
            decode=Track.model_validate,
        )
        assert hit.state == "fresh" and hit.value == track and isinstance(hit.value, Track)


async def test_decode_runs_once_for_repeated_hits(cache: Cache) -> None:
    decoded: list[Any] = []

    def decode(raw: Any) -> tuple[Any, ...]:
        decoded.append(raw)
        return tuple(raw)

    await cache.set("ns", "k", [1, 2, 3], ttl_s=100)
    for _ in range(5):
        result = await cache.get_or_fetch(
            "ns", "k", Fetcher(), ttl_s=100, budget_s=1, decode=decode
        )
        assert result == CacheResult((1, 2, 3), "fresh")
    assert len(decoded) == 1


async def test_undecodable_entry_is_refetched(
    cache: Cache, caplog: pytest.LogCaptureFixture
) -> None:
    await cache.set("ns", "k", {"old_shape": True}, ttl_s=100)

    def decode(raw: Any) -> str:
        if "new_shape" not in raw:
            raise ValueError("schema changed")
        return str(raw["new_shape"])

    fetch = Fetcher({"new_shape": "ok"})
    with caplog.at_level(logging.WARNING, logger="hub.core.cache"):
        result = await cache.get_or_fetch("ns", "k", fetch, ttl_s=100, budget_s=1, decode=decode)
    assert result == CacheResult({"new_shape": "ok"}, "fetched")
    assert "does not decode" in caplog.text
    assert (await cache.get_or_fetch("ns", "k", fetch, ttl_s=100, budget_s=1, decode=decode)) == (
        CacheResult("ok", "fresh")
    )
    assert fetch.calls == 1


async def test_database_read_errors_count_as_a_miss(
    cache: Cache, db: Database, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    async def broken(*_args: Any) -> Any:
        raise sqlite3.OperationalError("database is locked")

    monkeypatch.setattr(db, "fetchone", broken)
    with caplog.at_level(logging.WARNING, logger="hub.core.cache"):
        result = await cache.get_or_fetch("ns", "k", Fetcher("v"), ttl_s=10, budget_s=1)
        assert await cache.get_entry("ns", "other") is None
    assert result == CacheResult("v", "fetched")
    assert "database is locked" in caplog.text


async def test_a_value_that_cannot_be_stored_is_still_returned(
    cache: Cache, db: Database, caplog: pytest.LogCaptureFixture
) -> None:
    with caplog.at_level(logging.ERROR, logger="hub.core.cache"):
        result = await cache.get_or_fetch(
            "ns",
            "k",
            Fetcher({1, 2}),
            ttl_s=10,
            budget_s=1,  # a set is not JSON
        )
    assert result == CacheResult({1, 2}, "fetched")
    assert await row_count(db) == 0
    assert "could not store" in caplog.text


async def test_a_ttl_function_that_raises_still_returns_the_value(
    cache: Cache, db: Database, caplog: pytest.LogCaptureFixture
) -> None:
    def broken_ttl(value: Any) -> float:
        raise KeyError("no ttl in this page")

    with caplog.at_level(logging.ERROR, logger="hub.core.cache"):
        result = await cache.get_or_fetch("ns", "k", Fetcher("v"), ttl_s=broken_ttl, budget_s=1)
    assert result == CacheResult("v", "fetched")
    assert await row_count(db) == 0


async def test_an_entry_with_no_lifetime_is_never_served(
    cache: Cache, db: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    await cache.set("ns", "k", "v", ttl_s=0, stale_s=0)
    reads = count_db_reads(db, monkeypatch)
    assert await cache.get_entry("ns", "k") is None
    assert len(reads) == 1  # not put in memory either
    await cache.set("ns", "k2", "v", ttl_s=-5)  # negative TTLs count as 0: stale at once
    entry = await cache.get_entry("ns", "k2")
    assert entry is not None and entry.fresh_until == entry.created_at


async def test_a_queued_refresh_is_skipped_when_the_entry_became_fresh(
    db: Database, clock: FakeClock
) -> None:
    tasks = BackgroundTasks(LOG, max_concurrent=1)
    cache = Cache(db, clock, tasks)
    release = asyncio.Event()

    async def hog() -> None:
        await release.wait()

    tasks.spawn(hog(), name="hog")  # the only slot is taken: refreshes queue up
    await cache.set("ns", "k", "old", ttl_s=10)
    clock.advance(11)
    fetch = Fetcher("from refresh")
    assert (await cache.get_or_fetch("ns", "k", fetch, ttl_s=10, budget_s=1)).state == "stale"
    await cache.set("ns", "k", "stored meanwhile", ttl_s=10)  # e.g. another code path
    release.set()
    await tasks.wait_idle(timeout=2.0)
    assert fetch.calls == 0
    assert (await cache.get_entry("ns", "k")).value == "stored meanwhile"  # type: ignore[union-attr]
    await tasks.close()


async def test_stale_hits_while_a_refresh_is_queued_do_not_queue_more(
    db: Database, clock: FakeClock
) -> None:
    tasks = BackgroundTasks(LOG, max_concurrent=1)
    cache = Cache(db, clock, tasks)
    release = asyncio.Event()

    async def hog() -> None:
        await release.wait()

    tasks.spawn(hog(), name="hog")
    await cache.set("ns", "k", "old", ttl_s=10)
    clock.advance(11)
    fetch = Fetcher("new")
    for _ in range(10):
        assert (await cache.get_or_fetch("ns", "k", fetch, ttl_s=10, budget_s=1)).state == "stale"
    assert tasks.active == 2  # the hog and exactly one queued refresh
    release.set()
    await tasks.wait_idle(timeout=2.0)
    assert fetch.calls == 1
    await tasks.close()


# --------------------------------------------------------------------------------------
# namespaced view
# --------------------------------------------------------------------------------------


async def test_namespaced_view_uses_its_default_ttl(cache: Cache, clock: FakeClock) -> None:
    view = cache.namespaced("p:youtube", default_ttl_s=60)
    await view.set("recent", ["daft punk"])
    assert await view.get("recent") == ["daft punk"]
    assert await view.keys() == ["recent"]
    clock.advance(59)
    assert await view.get("recent") == ["daft punk"]
    clock.advance(1)
    assert await view.get("recent") is None  # past its TTL: never stale for providers
    assert await view.keys() == []


async def test_namespaced_view_explicit_ttl_delete_and_prefix(
    cache: Cache, clock: FakeClock
) -> None:
    view = cache.namespaced("p:beatport", default_ttl_s=60)
    await view.set("genre:5", {"name": "Techno"}, ttl_s=3600)
    await view.set("genre:6", {"name": "House"})
    await view.set("chart:1", [1, 2])
    clock.advance(120)
    assert await view.get("genre:5") == {"name": "Techno"}
    assert await view.get("genre:6") is None
    assert await view.keys("genre:") == ["genre:5"]
    await view.delete("genre:5")
    assert await view.get("genre:5") is None
    assert await view.keys() == []


def test_namespaced_view_matches_the_provider_contract(cache: Cache) -> None:
    view = cache.namespaced("p:a", default_ttl_s=60)
    for name in ("get", "set", "delete", "keys"):
        expected = inspect.signature(getattr(NamespacedCache, name))
        without_self = expected.replace(parameters=list(expected.parameters.values())[1:])
        assert inspect.iscoroutinefunction(getattr(view, name)), name
        assert inspect.signature(getattr(view, name)) == without_self, name


async def test_namespaced_views_are_isolated(cache: Cache) -> None:
    a = cache.namespaced("p:a", default_ttl_s=60)
    b = cache.namespaced("p:b", default_ttl_s=60)
    await a.set("k", 1)
    assert await b.get("k") is None
    assert await b.keys() == []


async def test_namespaced_view_hands_out_copies(cache: Cache) -> None:
    view = cache.namespaced("p:a", default_ttl_s=60)
    state = {"queries": ["a"]}
    await view.set("state", state)
    state["queries"].append("mutated after set")
    got = await view.get("state")
    assert got == {"queries": ["a"]}
    got["queries"].append("mutated after get")
    assert await view.get("state") == {"queries": ["a"]}


async def test_namespaced_rows_have_no_stale_grace(
    cache: Cache, db: Database, clock: FakeClock
) -> None:
    view = cache.namespaced("p:a", default_ttl_s=10)
    await view.set("k", 1)
    clock.advance(11)
    assert await cache.gc() == 1
    assert await row_count(db) == 0
