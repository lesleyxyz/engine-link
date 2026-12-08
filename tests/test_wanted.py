"""The Wanted list (hub/core/wanted.py)."""

from __future__ import annotations

from collections.abc import AsyncIterator
from datetime import UTC
from pathlib import Path

import pytest

from hub.core.wanted import WantedEntry, WantedList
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
def wanted(db: Database, clock: FakeClock) -> WantedList:
    return WantedList(db, clock)


async def test_add_creates_an_entry(wanted: WantedList, clock: FakeClock) -> None:
    entry = await wanted.add("youtube:abc", context="search:daft punk")
    assert isinstance(entry, WantedEntry)
    assert entry.ref == "youtube:abc"
    assert entry.added_at == entry.last_requested_at == clock.now()
    assert entry.added_at.tzinfo is UTC
    assert entry.request_count == 1
    assert entry.context == "search:daft punk"
    assert entry.status == "wanted" and entry.note is None
    assert await wanted.get("youtube:abc") == entry
    assert await wanted.count() == 1


async def test_add_again_bumps_and_keeps_added_at(wanted: WantedList, clock: FakeClock) -> None:
    first = await wanted.add("p:1", context="search:a")
    clock.advance(60)
    second = await wanted.add("p:1", context=None)  # None keeps the old context
    assert second.added_at == first.added_at
    assert second.last_requested_at == clock.now()
    assert second.request_count == 2
    assert second.context == "search:a"
    clock.advance(60)
    third = await wanted.add("p:1", context="beatport/genre:5")
    assert third.request_count == 3 and third.context == "beatport/genre:5"
    assert await wanted.count() == 1


@pytest.mark.parametrize("old", ["resolved", "failed"])
async def test_resolved_or_failed_entries_become_wanted_again(wanted: WantedList, old: str) -> None:
    await wanted.add("p:1", context=None)
    await wanted.set_status("p:1", old, note="previous outcome")  # type: ignore[arg-type]
    entry = await wanted.add("p:1", context=None)
    assert entry.status == "wanted"
    assert entry.note is None  # the note described the old outcome
    assert entry.request_count == 2


async def test_preparing_entries_keep_their_status(wanted: WantedList) -> None:
    await wanted.add("p:1", context=None)
    await wanted.set_status("p:1", "preparing", note="queued for yt-dlp")
    entry = await wanted.add("p:1", context=None)
    assert entry.status == "preparing" and entry.note == "queued for yt-dlp"


async def test_list_is_newest_request_first(wanted: WantedList, clock: FakeClock) -> None:
    for ref in ("p:a", "p:b", "p:c"):
        await wanted.add(ref, context=None)
        clock.advance(10)
    await wanted.add("p:a", context=None)  # requested again: now the newest
    assert [e.ref for e in await wanted.list()] == ["p:a", "p:c", "p:b"]
    assert [e.ref for e in await wanted.list(limit=2)] == ["p:a", "p:c"]
    assert await wanted.list(limit=0) == []


async def test_list_by_status(wanted: WantedList, clock: FakeClock) -> None:
    for ref in ("p:a", "p:b", "p:c"):
        await wanted.add(ref, context=None)
        clock.advance(1)
    await wanted.set_status("p:b", "failed", note="no source")
    assert [e.ref for e in await wanted.list(status="wanted")] == ["p:c", "p:a"]
    failed = await wanted.list(status="failed")
    assert [(e.ref, e.note) for e in failed] == [("p:b", "no source")]
    assert await wanted.list(status="resolved") == []


async def test_set_status(wanted: WantedList) -> None:
    await wanted.add("p:1", context=None)
    await wanted.set_status("p:1", "resolved", note="matched local:x")
    entry = await wanted.get("p:1")
    assert entry is not None and entry.status == "resolved" and entry.note == "matched local:x"
    await wanted.set_status("p:1", "wanted")  # note defaults to None
    entry = await wanted.get("p:1")
    assert entry is not None and entry.status == "wanted" and entry.note is None
    await wanted.set_status("p:unknown", "failed")  # no-op
    assert await wanted.get("p:unknown") is None
    with pytest.raises(ValueError):
        await wanted.set_status("p:1", "done")  # type: ignore[arg-type]
    with pytest.raises(ValueError):
        await wanted.list(status="done")  # type: ignore[arg-type]


async def test_new_entry_without_context(wanted: WantedList) -> None:
    entry = await wanted.add("p:1", context=None)
    assert entry.context is None
    later = await wanted.add("p:1", context=None)
    assert later.context is None and later.request_count == 2


async def test_equal_timestamps_list_deterministically(wanted: WantedList) -> None:
    for ref in ("p:b", "p:a", "p:c"):
        await wanted.add(ref, context=None)  # the fake clock does not move
    assert [e.ref for e in await wanted.list()] == ["p:a", "p:b", "p:c"]


async def test_remove_and_count(wanted: WantedList) -> None:
    await wanted.add("p:1", context=None)
    await wanted.add("p:2", context=None)
    await wanted.remove("p:1")
    await wanted.remove("p:never")
    assert await wanted.get("p:1") is None
    assert await wanted.count() == 1


async def test_survives_reopen(tmp_path: Path, clock: FakeClock) -> None:
    path = tmp_path / "hub.sqlite3"
    async with Database(path) as db:
        await WantedList(db, clock).add("beatport:9", context="search:strobe")
    async with Database(path) as db:
        entry = await WantedList(db, clock).get("beatport:9")
        assert entry is not None and entry.context == "search:strobe" and entry.request_count == 1
