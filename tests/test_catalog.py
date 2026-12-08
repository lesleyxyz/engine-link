"""Last known track metadata (hub/core/catalog.py)."""

from __future__ import annotations

import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import date
from pathlib import Path
from typing import Any

import pytest

from hub.core.catalog import Catalog
from hub.core.models import ArtworkRef, Track
from hub.storage.db import Database
from tests.fakes import FakeClock, sample_track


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
def catalog(db: Database, clock: FakeClock) -> Catalog:
    return Catalog(db, clock)


def full_track(key: str = "123") -> Track:
    return Track(
        provider="beatport",
        key=key,
        title="Strobe",
        artists=["deadmau5"],
        mix="Extended Mix",
        remixers=["Someone"],
        album="For Lack of a Better Name",
        label="mau5trap",
        genre="Progressive House",
        sub_genre="Melodic",
        bpm=128.0,
        key_camelot="8A",
        key_text="A min",
        duration_ms=634_000,
        release_date=date(2009, 9, 22),
        isrc="USUS10900123",
        artwork=ArtworkRef(provider="beatport", key="img/1", url="https://example.invalid/1.jpg"),
        web_url="https://example.invalid/track/123",
        playable=False,
        extras={"chart_rank": 3, "nested": {"a": [1, "é"]}},
    )


async def test_roundtrip_keeps_every_field(catalog: Catalog) -> None:
    track = full_track()
    await catalog.put_many([track], context="beatport/genre:5")
    assert await catalog.get(track.ref) == track
    assert await catalog.context_of(track.ref) == "beatport/genre:5"


async def test_unknown_refs(catalog: Catalog) -> None:
    assert await catalog.get("youtube:nope") is None
    assert await catalog.context_of("youtube:nope") is None
    assert await catalog.get_many([]) == {}


async def test_get_many_returns_only_known_refs(catalog: Catalog) -> None:
    tracks = [sample_track("p", str(i)) for i in range(5)]
    await catalog.put_many(tracks)
    refs = ["p:4", "p:missing", "p:0", "p:0", "other:1"]
    found = await catalog.get_many(refs)
    assert list(found) == ["p:4", "p:0"]
    assert found["p:4"] == tracks[4]


async def test_get_many_chunks_large_requests(catalog: Catalog) -> None:
    tracks = [sample_track("p", str(i)) for i in range(1300)]
    await catalog.put_many(tracks)
    found = await catalog.get_many([t.ref for t in tracks])
    assert len(found) == 1300
    assert found["p:1299"].title == "Track 1299"


async def test_context_is_replaced_when_given_and_kept_when_none(
    catalog: Catalog, clock: FakeClock
) -> None:
    track = sample_track("youtube", "abc")
    await catalog.put_many([track], context="search:daft punk")
    clock.advance(10)
    await catalog.put_many([track])  # no context: keep the old one
    assert await catalog.context_of(track.ref) == "search:daft punk"
    await catalog.put_many([track], context="youtube/playlist:PL1")
    assert await catalog.context_of(track.ref) == "youtube/playlist:PL1"


async def test_upsert_replaces_metadata(catalog: Catalog) -> None:
    await catalog.put_many([sample_track("p", "1", title="Old")])
    await catalog.put_many([sample_track("p", "1", title="New", bpm=124.0)])
    track = await catalog.get("p:1")
    assert track is not None and track.title == "New" and track.bpm == 124.0


async def test_duplicates_in_one_batch_last_wins(catalog: Catalog) -> None:
    await catalog.put_many(
        [sample_track("p", "1", title="First"), sample_track("p", "1", title="Last")]
    )
    track = await catalog.get("p:1")
    assert track is not None and track.title == "Last"


async def test_unchanged_rows_are_not_rewritten(
    catalog: Catalog, db: Database, clock: FakeClock
) -> None:
    track = sample_track("p", "1")
    await catalog.put_many([track], context="p/a")
    first = await db.fetchval("SELECT updated_at FROM catalog WHERE ref = 'p:1'")
    clock.advance(60)
    await catalog.put_many([track], context="p/a")
    await catalog.put_many([track])
    assert await db.fetchval("SELECT updated_at FROM catalog WHERE ref = 'p:1'") == first
    clock.advance(60)
    await catalog.put_many([track], context="p/b")  # a new context is a change
    assert await db.fetchval("SELECT updated_at FROM catalog WHERE ref = 'p:1'") == first + 120


async def test_malformed_rows_are_skipped_with_a_warning(
    catalog: Catalog, db: Database, caplog: pytest.LogCaptureFixture
) -> None:
    await catalog.put_many([sample_track("p", "good")])
    await db.execute(
        "INSERT INTO catalog (ref, provider, data, updated_at) VALUES"
        " ('p:bad', 'p', '{not json', 0), ('p:wrong', 'p', '{\"title\": 5}', 0)"
    )
    with caplog.at_level(logging.WARNING, logger="hub.core.catalog"):
        assert await catalog.get("p:bad") is None
        assert await catalog.get("p:wrong") is None
        found = await catalog.get_many(["p:bad", "p:good", "p:wrong"])
    assert list(found) == ["p:good"]
    assert "p:bad" in caplog.text and "p:wrong" in caplog.text


async def test_unstorable_track_is_skipped_not_the_batch(
    catalog: Catalog, caplog: pytest.LogCaptureFixture
) -> None:
    bad = sample_track("p", "bad", title="broken \udc80 surrogate")
    with caplog.at_level(logging.WARNING, logger="hub.core.catalog"):
        await catalog.put_many([sample_track("p", "1"), bad, sample_track("p", "2")])
    assert set(await catalog.get_many(["p:1", "p:bad", "p:2"])) == {"p:1", "p:2"}
    assert "cannot be stored" in caplog.text


async def test_unencodable_refs_read_as_unknown(catalog: Catalog) -> None:
    await catalog.put_many([sample_track("p", "1")])
    assert await catalog.get("p:\udc80") is None
    assert await catalog.context_of("p:\udc80") is None
    assert list(await catalog.get_many(["p:\udc80", "p:1"])) == ["p:1"]


async def test_unencodable_context_does_not_fail_the_put(catalog: Catalog) -> None:
    await catalog.put_many([sample_track("p", "1")], context="search:\udc80x")
    context = await catalog.context_of("p:1")
    assert context is not None and context.startswith("search:") and context.endswith("x")


async def test_large_batches_commit_in_chunks(
    catalog: Catalog, db: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    real = db.transaction
    opened = 0

    @asynccontextmanager
    async def counting() -> AsyncIterator[Any]:
        nonlocal opened
        opened += 1
        async with real() as conn:
            yield conn

    monkeypatch.setattr(db, "transaction", counting)
    await catalog.put_many([sample_track("p", str(i)) for i in range(400)])
    assert opened == 1  # a normal list is one transaction
    await catalog.put_many([sample_track("p", str(i)) for i in range(2500)])
    assert opened == 1 + 3
    assert await db.fetchval("SELECT count(*) FROM catalog") == 2500


async def test_refs_with_colons_and_slashes(catalog: Catalog) -> None:
    track = sample_track("spotify", "spotify:track:6rqhFgbbKwnb9MLmUQDhG6")
    local = sample_track("local", "Artist/Album/01 - Song.flac", playable=True)
    await catalog.put_many([track, local])
    assert await catalog.get("spotify:spotify:track:6rqhFgbbKwnb9MLmUQDhG6") == track
    assert await catalog.get("local:Artist/Album/01 - Song.flac") == local


async def test_survives_reopen(tmp_path: Path, clock: FakeClock) -> None:
    path = tmp_path / "hub.sqlite3"
    async with Database(path) as db:
        await Catalog(db, clock).put_many([full_track("1")], context="search:strobe")
    async with Database(path) as db:
        catalog = Catalog(db, clock)
        assert await catalog.get("beatport:1") == full_track("1")
        assert await catalog.context_of("beatport:1") == "search:strobe"


async def test_empty_put_is_a_noop(catalog: Catalog, db: Database) -> None:
    await catalog.put_many([])
    assert await db.fetchval("SELECT count(*) FROM catalog") == 0
