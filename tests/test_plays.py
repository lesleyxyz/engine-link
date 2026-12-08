"""History, the tracks loaded onto the decks per day (hub/core/plays.py), its part of the
tree (hub/core/tree.py) and HubCore's live updates of it."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta, timezone
from pathlib import Path

import pytest

from hub.config import HistoryConfig
from hub.core.api import ChangeBatch, ChangeSubscription
from hub.core.changes import merge_batches
from hub.core.ids import IdRegistry
from hub.core.plays import PlayHistory
from hub.core.service import HubCore
from hub.core.tree import PLAYED_REF, assemble_tree, parse_hub_ref, played_day_ref
from hub.storage.db import Database
from tests.fakes import FakeClock
from tests.test_service import child, running
from tests.test_tree import shape


def at(text: str) -> float:
    """Epoch seconds of a UTC ``"YYYY-MM-DD HH:MM"``."""
    return datetime.fromisoformat(text).replace(tzinfo=UTC).timestamp()


@pytest.fixture
async def db(tmp_path: Path) -> AsyncIterator[Database]:
    database = Database(tmp_path / "hub.sqlite3")
    await database.open()
    try:
        yield database
    finally:
        await database.close()


async def test_loads_land_in_their_day_and_a_day_starts_at_day_starts_at(db: Database) -> None:
    clock = FakeClock(at("2026-10-24 22:00"))
    plays = PlayHistory(db, clock, HistoryConfig(), tz=UTC)  # day_starts_at = "06:00"
    days = []
    for when in ("2026-10-24 22:00", "2026-10-25 02:30", "2026-10-25 05:59", "2026-10-25 06:00"):
        clock.advance(at(when) - clock.time())
        load = await plays.record(f"local:{when}", peer="10.0.0.5:4000")
        assert load is not None
        days.append((load.day, load.new_day))
    # The gig past midnight is one day; 06:00 starts the next.
    assert days == [
        ("2026-10-24", True),
        ("2026-10-24", False),
        ("2026-10-24", False),
        ("2026-10-25", True),
    ]
    # Local time: 04:30 UTC is 06:30 at UTC+2, already the 25th there.
    plus2 = PlayHistory(db, clock, HistoryConfig(), tz=timezone(timedelta(hours=2)))
    assert plus2.day_of(at("2026-10-25 04:30")) == "2026-10-25"
    midnight = PlayHistory(db, clock, HistoryConfig(day_starts_at="0:00"), tz=UTC)
    assert midnight.day_of(at("2026-10-25 00:00")) == "2026-10-25"
    with pytest.raises(ValueError):
        HistoryConfig(day_starts_at="24:00")


async def test_a_quick_reload_on_the_same_player_is_not_listed_again(db: Database) -> None:
    clock = FakeClock(at("2026-10-25 21:00"))
    plays = PlayHistory(db, clock, HistoryConfig(dedupe_window_s=120), tz=UTC)
    assert await plays.record("local:a", peer="10.0.0.5:4000") is not None
    clock.advance(60)
    assert await plays.record("local:a", peer="10.0.0.5:4111") is None  # same player
    assert await plays.record("local:a", peer="10.0.0.6:4000") is not None  # another one
    assert await plays.record("local:b", peer="10.0.0.5:4000") is not None
    clock.advance(121)
    assert await plays.record("local:a", peer="10.0.0.5:4000") is not None  # played again
    rows = await db.fetchall("SELECT track_ref, peer, deck FROM play_history ORDER BY id")
    assert [(r["track_ref"], r["peer"], r["deck"]) for r in rows] == [
        ("local:a", "10.0.0.5:4000", None),
        ("local:a", "10.0.0.6:4000", None),
        ("local:b", "10.0.0.5:4000", None),
        ("local:a", "10.0.0.5:4000", None),
    ]
    # The day lists each track once, in first-load order.
    assert await plays.tracks("2026-10-25") == ["local:a", "local:b"]
    every = PlayHistory(db, clock, HistoryConfig(dedupe_window_s=0), tz=UTC)
    assert await every.record("local:a", peer="10.0.0.5:4000") is not None


async def test_history_is_months_of_days_newest_first(db: Database) -> None:
    clock = FakeClock(at("2026-10-25 12:00"))
    plays = PlayHistory(db, clock, HistoryConfig(), tz=UTC)
    for when, ref in [
        ("2026-10-25 12:00", "local:a"),
        ("2026-10-31 23:00", "local:b"),
        ("2026-11-01 03:00", "local:c"),  # still Saturday's gig
        ("2026-11-01 20:00", "local:d"),
        ("2026-11-01 21:00", "local:e"),
    ]:
        clock.advance(at(when) - clock.time())
        await plays.record(ref, peer="10.0.0.5:4000")
    ids = IdRegistry(db, clock)
    nodes = await assemble_tree(
        ids=ids,
        providers=[("local", "Local", None)],
        history=[],
        wanted_count=0,
        max_tracks_per_list=100,
        played=await plays.days(),
    )
    assert shape(nodes) == [
        ("Search History", None),
        ("Wanted", 0),
        (
            "History",
            None,
            [
                ("2026-11 November", None, [("2026-11-01 Sun", 2)]),
                ("2026-10 October", None, [("2026-10-31 Sat", 2), ("2026-10-25 Sun", 1)]),
            ],
        ),
        ("Local", None),
    ]
    history = nodes[2]
    assert await ids.resolve(history.wire_id) == ("node", PLAYED_REF)
    october = history.children[1]
    assert await ids.resolve(october.wire_id) == ("node", "hub/played/2026-10")
    resolved = await ids.resolve(october.children[0].wire_id)
    assert resolved == ("node", played_day_ref("2026-10-31"))
    parsed = parse_hub_ref(played_day_ref("2026-10-31"))
    assert parsed is not None and (parsed.kind, parsed.day) == ("played_day", "2026-10-31")
    assert parse_hub_ref("hub/played/2026-13") is None
    assert parse_hub_ref("hub/played/2026-02-30") is None
    # keep_days: the last 7 days, today (Nov 1) included, drop Oct 25.
    week = PlayHistory(db, clock, HistoryConfig(keep_days=7), tz=UTC)
    assert [d.day for d in await week.days()] == ["2026-11-01", "2026-10-31"]
    assert await week.prune() == 1
    assert [d.day for d in await plays.days()] == ["2026-11-01", "2026-10-31"]


async def drain(feed: ChangeSubscription, seconds: float = 0.4) -> ChangeBatch:
    """Everything ``feed`` announces within ``seconds``, as one batch."""
    got: list[ChangeBatch] = []

    async def read() -> None:
        async for batch in feed:
            got.append(batch)

    with pytest.raises(TimeoutError):
        async with asyncio.timeout(seconds):
            await read()
    return merge_batches(*got)


async def test_loads_refresh_today_and_only_a_new_day_reshapes_the_tree(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(HubCore, "rows_debounce_s", 0.05)
    clock = FakeClock(at("2026-10-25 12:00"))
    async with running(tmp_path, clock=clock) as world:
        rows = await world.listed("local/all")
        feed = world.core.subscribe_changes()
        today = PlayHistory(world.stack.db, clock, world.config.history).day_of(clock.time())

        await world.core.track_loading(rows[1].wire_id, peer="10.0.0.5:4000")
        first = await drain(feed)
        day_id = await world.node_id(played_day_ref(today))
        assert first.hierarchy_changed and day_id in first.playlist_ids  # a new day

        await world.core.track_loading(rows[0].wire_id, peer="10.0.0.5:4000")
        second = await drain(feed)
        assert not second.hierarchy_changed and second.playlist_ids == (day_id,)

        await world.core.track_loading(rows[0].wire_id, peer="10.0.0.5:4001")  # a reload
        assert await drain(feed) == ChangeBatch()

        # The day lists the original tracks (same ids: cues and write-back apply).
        listed = await world.core.list_tracks(day_id, budget_s=5.0)
        assert [v.wire_id for v in listed] == [rows[1].wire_id, rows[0].wire_id]

        clock.advance(24 * 3600)
        await world.core.track_loading(rows[0].wire_id, peer="10.0.0.5:4000")
        assert (await drain(feed)).hierarchy_changed  # the next day
        before = child(await world.tree(), "History")
        assert len(before.children[0].children) == 2

    async with running(tmp_path, clock=clock) as again:
        assert child(await again.tree(), "History") == before  # same ids after a restart
