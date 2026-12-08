"""Search History (hub/core/history.py)."""

from __future__ import annotations

import logging
from collections.abc import AsyncIterator
from datetime import UTC, datetime
from pathlib import Path

import pytest

from hub.core.history import HistoryEntry, SearchHistory
from hub.storage.db import Database
from tests.fakes import FakeClock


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
def history(db: Database, clock: FakeClock) -> SearchHistory:
    return SearchHistory(db, clock)


async def norms(history: SearchHistory) -> list[str]:
    return [e.query_norm for e in await history.list()]


async def test_record_returns_the_stored_entry(history: SearchHistory, clock: FakeClock) -> None:
    entry = await history.record(
        "Daft Punk",
        "daft punk",
        ["youtube:a", "beatport:1"],
        {"youtube": "fetched", "beatport": "pending"},
    )
    assert isinstance(entry, HistoryEntry)
    assert entry.query_text == "Daft Punk" and entry.query_norm == "daft punk"
    assert entry.track_refs == ["youtube:a", "beatport:1"]
    assert entry.provider_states == {"youtube": "fetched", "beatport": "pending"}
    assert entry.created_at == entry.updated_at == clock.now()
    assert entry.created_at.tzinfo is UTC
    assert await history.get("daft punk") == entry
    assert await history.get("nothing") is None


async def test_list_is_newest_first(history: SearchHistory, clock: FakeClock) -> None:
    for query in ("one", "two", "three"):
        await history.record(query, query, [], {})
        clock.advance(60)
    assert await norms(history) == ["three", "two", "one"]


async def test_equal_timestamps_still_order_by_recency(history: SearchHistory) -> None:
    # The fake clock never moves here, like a coarse system clock between quick searches.
    await history.record("a", "a", [], {})
    await history.record("b", "b", [], {})
    await history.record("a", "a", ["new"], {})
    assert await norms(history) == ["a", "b"]


async def test_re_recording_moves_to_the_top_and_keeps_created_at(
    history: SearchHistory, clock: FakeClock
) -> None:
    first = await history.record("Halo", "halo", ["p:1"], {"p": "fetched"})
    clock.advance(60)
    await history.record("other", "other", [], {})
    clock.advance(60)
    again = await history.record("HALO", "halo", ["p:2", "p:3"], {"p": "stale"})
    assert await norms(history) == ["halo", "other"]
    assert again.created_at == first.created_at
    assert again.updated_at == clock.now()
    assert again.query_text == "HALO"
    assert again.track_refs == ["p:2", "p:3"] and again.provider_states == {"p": "stale"}


async def test_typing_coalesces_prefixes_within_the_window(
    history: SearchHistory, clock: FakeClock
) -> None:
    await history.record("old", "old", [], {})
    clock.advance(100)
    for typed in ("da", "daf", "daft", "daft p", "daft punk"):
        await history.record(typed, typed, [], {}, coalesce_window_s=10)
        clock.advance(1)
    assert await norms(history) == ["daft punk", "old"]


async def test_backspacing_coalesces_too(history: SearchHistory, clock: FakeClock) -> None:
    await history.record("daft punk", "daft punk", [], {}, coalesce_window_s=10)
    clock.advance(2)
    await history.record("daft", "daft", [], {}, coalesce_window_s=10)
    assert await norms(history) == ["daft"]


async def test_no_coalescing_outside_the_window_or_without_a_prefix(
    history: SearchHistory, clock: FakeClock
) -> None:
    await history.record("daft", "daft", [], {}, coalesce_window_s=10)
    clock.advance(10)  # exactly the window: no longer "less than"
    await history.record("daft punk", "daft punk", [], {}, coalesce_window_s=10)
    clock.advance(1)
    await history.record("deadmau5", "deadmau5", [], {}, coalesce_window_s=10)  # not a prefix
    clock.advance(1)
    await history.record("deadmau5 strobe", "deadmau5 strobe", [], {})  # window 0: never
    assert await norms(history) == ["deadmau5 strobe", "deadmau5", "daft punk", "daft"]


async def test_coalescing_only_looks_at_the_newest_entry(
    history: SearchHistory, clock: FakeClock
) -> None:
    await history.record("daf", "daf", [], {})
    clock.advance(1)
    await history.record("halo", "halo", [], {})
    clock.advance(1)
    # "daft" extends "daf", but "daf" is not the newest entry.
    await history.record("daft", "daft", [], {}, coalesce_window_s=10)
    assert await norms(history) == ["daft", "halo", "daf"]


async def test_coalescing_into_an_existing_older_entry(
    history: SearchHistory, clock: FakeClock
) -> None:
    await history.record("daf", "daf", ["p:old"], {})
    clock.advance(100)
    await history.record("daft punk", "daft punk", [], {})
    clock.advance(1)
    entry = await history.record("daf", "daf", ["p:new"], {}, coalesce_window_s=10)
    assert await norms(history) == ["daf"]
    assert entry.track_refs == ["p:new"]


async def test_trims_to_keep(db: Database, clock: FakeClock) -> None:
    history = SearchHistory(db, clock, keep=3)
    for i in range(5):
        await history.record(f"q{i}", f"q{i}", [], {})
        clock.advance(1)
    assert await norms(history) == ["q4", "q3", "q2"]
    assert await db.fetchval("SELECT count(*) FROM search_history") == 3
    assert await history.get("q0") is None
    assert await history.removed_since(["q4", "q1", "q0", "q1", "q2"]) == ["q1", "q0"]


async def test_default_keeps_fifty(history: SearchHistory, clock: FakeClock) -> None:
    for i in range(55):
        await history.record(f"q{i}", f"q{i}", [], {})
        clock.advance(1)
    listed = await norms(history)
    assert len(listed) == 50 and listed[0] == "q54" and listed[-1] == "q5"


async def test_update_results_keeps_the_position(history: SearchHistory, clock: FakeClock) -> None:
    await history.record("first", "first", ["p:1"], {"p": "fetched", "slow": "pending"})
    clock.advance(1)
    await history.record("second", "second", [], {})
    clock.advance(30)
    updated = await history.update_results(
        "first", ["p:1", "slow:9"], {"p": "fetched", "slow": "fetched"}
    )
    assert updated is not None
    assert updated.track_refs == ["p:1", "slow:9"]
    assert updated.provider_states == {"p": "fetched", "slow": "fetched"}
    assert updated.updated_at == datetime.fromtimestamp(clock.time() - 31, UTC)
    assert await norms(history) == ["second", "first"]
    assert await history.update_results("gone", ["x:1"], {}) is None


async def test_removed_since_with_nothing_removed(history: SearchHistory) -> None:
    await history.record("a", "a", [], {})
    assert await history.removed_since([]) == []
    assert await history.removed_since(["a"]) == []


async def test_repeating_the_newest_query_inside_the_window_is_a_plain_update(
    history: SearchHistory, clock: FakeClock
) -> None:
    await history.record("daf", "daf", [], {})
    clock.advance(1)
    await history.record("daft", "daft", ["p:1"], {}, coalesce_window_s=10)
    clock.advance(1)
    entry = await history.record("daft", "daft", ["p:1", "p:2"], {}, coalesce_window_s=10)
    assert await norms(history) == ["daft"]
    assert entry.track_refs == ["p:1", "p:2"]


async def test_coalescing_respects_keep(db: Database, clock: FakeClock) -> None:
    history = SearchHistory(db, clock, keep=2)
    await history.record("x", "x", [], {})
    clock.advance(100)
    await history.record("halo", "halo", [], {})
    clock.advance(1)
    await history.record("hal", "hal", [], {}, coalesce_window_s=10)  # replaces "halo"
    assert await norms(history) == ["hal", "x"]


async def test_an_empty_query_never_coalesces(history: SearchHistory, clock: FakeClock) -> None:
    await history.record("daft", "daft", [], {})
    clock.advance(1)
    await history.record("", "", [], {}, coalesce_window_s=10)
    clock.advance(1)
    await history.record("halo", "halo", [], {}, coalesce_window_s=10)
    assert await norms(history) == ["halo", "", "daft"]


async def test_keep_is_at_least_one(db: Database, clock: FakeClock) -> None:
    history = SearchHistory(db, clock, keep=0)
    entry = await history.record("a", "a", [], {})
    assert await history.get("a") == entry
    await history.record("b", "b", [], {})
    assert await norms(history) == ["b"]


async def test_malformed_json_is_read_as_empty(
    history: SearchHistory, db: Database, caplog: pytest.LogCaptureFixture
) -> None:
    await history.record("a", "a", ["p:1"], {"p": "fetched"})
    await db.execute("UPDATE search_history SET track_refs = 'not json', provider_states = '[1]'")
    with caplog.at_level(logging.WARNING, logger="hub.core.history"):
        entry = await history.get("a")
    assert entry is not None and entry.track_refs == [] and entry.provider_states == {}
    assert "malformed" in caplog.text


async def test_refs_with_odd_characters_round_trip(history: SearchHistory) -> None:
    refs = ['local:C:\\Music\\"quoted".flac', "youtube:é", "p:\udc80"]
    entry = await history.record("x", "x", refs, {"youtube": "fetched"})
    assert entry.track_refs == refs
    assert (await history.get("x")).track_refs == refs  # type: ignore[union-attr]


async def test_survives_reopen(tmp_path: Path, clock: FakeClock) -> None:
    path = tmp_path / "hub.sqlite3"
    async with Database(path) as db:
        history = SearchHistory(db, clock)
        await history.record("one", "one", ["p:1"], {})
        clock.advance(1)
        await history.record("two", "two", ["p:2"], {})
    async with Database(path) as db:
        history = SearchHistory(db, clock)
        assert await norms(history) == ["two", "one"]
        assert (await history.get("one")).track_refs == ["p:1"]  # type: ignore[union-attr]
