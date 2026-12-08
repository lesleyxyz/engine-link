"""Player write-back (hub/core/performance.py, migration 0005): what an Engine player
analyses and the DJ sets, stored per track and audio, served back after restarts, and the
analysed BPM/key on the track's rows."""

from __future__ import annotations

import json
import logging
from collections.abc import AsyncIterator
from pathlib import Path

import pytest

from hub.core.models import TrackFilter
from hub.core.performance import PerformanceStore, PerformanceUpdate
from hub.core.service import HubCore
from hub.storage.db import Database
from tests.fakes import FakeClock, sample_track
from tests.test_service import FakeSource, World, next_matching, running

LOG = logging.getLogger("test.performance")
REF = "youtube:abc"
PLACEHOLDER = b"\x00\x00\x00\x00"  # qCompress of nothing: waveforms not computed yet
GRID_120 = b"\x00\x00\x00\x8agrid-120"
GRID_132 = b"\x00\x00\x00\x8agrid-132"
OVERVIEW = b"\x00\x00\x0c\x1boverview"
CUES = b"\x00\x00\x00\x99cues"


@pytest.fixture
async def db(tmp_path: Path) -> AsyncIterator[Database]:
    database = Database(tmp_path / "hub.sqlite3")
    await database.open()
    try:
        yield database
    finally:
        await database.close()


async def add_blob(db: Database, token: str, resolver: str, locator: dict[str, object]) -> None:
    ext = str(locator.get("ext", "m4a"))
    await db.execute(
        "INSERT INTO blobs (token, track_ref, resolver, locator, size, ext, mime, created_at,"
        " last_used_at) VALUES (?, ?, ?, ?, ?, ?, 'audio/mp4', 1, 1)",
        (token, REF, resolver, json.dumps(locator), int(str(locator.get("size", 100))), ext),
    )


def real(cues: bytes = CUES) -> PerformanceUpdate:
    return PerformanceUpdate(
        beat_grid=GRID_132, overview=OVERVIEW, overview_rgb=OVERVIEW, quick_cues=cues,
        loops=b"loops", cues_set=1, loops_set=1, sample_rate=44100.0, grid_bpm=132.0,
    )  # fmt: skip


PROVISIONAL = PerformanceUpdate(
    beat_grid=GRID_120, overview=PLACEHOLDER, overview_rgb=PLACEHOLDER, quick_cues=b"empty"
)
SHA = "ab" * 32


async def test_round_trip_survives_a_restart(tmp_path: Path) -> None:
    clock = FakeClock()
    async with Database(tmp_path / "hub.sqlite3") as db:
        store = PerformanceStore(db, clock, LOG)
        await add_blob(db, "tok_cache_1", "cache", {"sha256": SHA, "size": 100, "ext": "m4a"})
        written = await store.write_performance(REF, real(), token="tok_cache_1", peer="1.2.3.4:5")
        assert (written.audio_id, written.complete, written.applied) == (
            f"sha256:{SHA}",
            True,
            "analysis",
        )
        analysis = await store.write_analysis(REF, bpm=132.0, key=3, token="tok_cache_1", peer="")
        assert analysis.committed and analysis.changed
    async with Database(tmp_path / "hub.sqlite3") as db:  # the hub restarted
        store = PerformanceStore(db, clock, LOG)
        served = await store.read(REF, token="tok_cache_1")
        assert served is not None and served.complete
        assert (served.beat_grid, served.overview, served.quick_cues) == (GRID_132, OVERVIEW, CUES)
        assert (served.bpm, served.key_index) == (132.0, 3)
        assert (await store.analysis_for([REF, "other:1"])).keys() == {REF}
        kept = await db.fetchval(
            "SELECT count(*) FROM performance_writes WHERE track_ref = ?", (REF,)
        )
        assert kept == 2  # every write as received


async def test_a_placeholder_never_replaces_real_analysis(db: Database) -> None:
    store = PerformanceStore(db, FakeClock(), LOG)
    await add_blob(db, "tok_cache_1", "cache", {"sha256": SHA, "size": 100, "ext": "m4a"})

    # Pair 1 alone: nothing of it is served as analysis, and its tempo is not shown.
    first = await store.write_performance(REF, PROVISIONAL, token="tok_cache_1", peer=None)
    assert (first.applied, first.complete) == ("placeholder", False)
    pending = await store.write_analysis(REF, bpm=120.0, key=0, token="tok_cache_1", peer=None)
    assert not pending.committed and not pending.changed
    assert await store.read(REF, token="tok_cache_1") is None  # the player analyses again
    assert await store.analysis_for([REF]) == {}

    # Pair 2: the real grid and waveforms, then the real tempo and key, which commit.
    assert (await store.write_performance(REF, real(), token="tok_cache_1", peer=None)).complete
    assert (
        await store.write_analysis(REF, bpm=132.0, key=3, token="tok_cache_1", peer=None)
    ).committed

    # A later placeholder pass keeps the analysis (its cues still apply) and its
    # provisional tempo waits instead of replacing 132.
    again = await store.write_performance(
        REF, PerformanceUpdate(**{**PROVISIONAL.__dict__, "quick_cues": b"new cues", "cues_set": 2}),
        token="tok_cache_1", peer=None,
    )  # fmt: skip
    assert again.applied == "kept-analysis" and again.complete
    assert not (
        await store.write_analysis(REF, bpm=120.0, key=0, token="tok_cache_1", peer=None)
    ).committed
    served = await store.read(REF, token="tok_cache_1")
    assert served is not None
    assert (served.beat_grid, served.overview, served.overview_rgb) == (
        GRID_132,
        OVERVIEW,
        OVERVIEW,
    )
    assert (served.quick_cues, served.bpm, served.key_index) == (b"new cues", 132.0, 3)


async def test_a_streamed_m4a_and_its_stored_original_are_one_audio(db: Database) -> None:
    """The first load is the stream-on-load M4A (the original's AAC samples in other
    boxes), later loads the stored original: what was written under the stream is served
    for the original once the stream completed. A WAV decoded from other audio is not."""
    store = PerformanceStore(db, FakeClock(), LOG)
    await add_blob(db, "tok_stream", "wavstream", {"fill_id": "f1", "size": 999, "ext": "m4a"})
    # Written while the stream still runs: it is its own audio for now.
    early = await store.write_performance(REF, real(), token="tok_stream", peer=None)
    assert early.audio_id == "fill:f1"

    await db.execute(
        "INSERT INTO audio_manifest (sha256, track_ref, file, size, ext, source, acquired_at)"
        " VALUES (?, ?, 'youtube/a.m4a', 100, 'm4a', 'ytdlp', 1)",
        (SHA, REF),
    )
    await db.execute(
        "INSERT INTO audio_links (track_ref, sha256, via, linked_at) VALUES (?, ?, 'ytdlp', 1)",
        (REF, SHA),
    )
    assert await store.stream_completed(REF, "wavstream") == 1
    await add_blob(db, "tok_cache_1", "cache", {"sha256": SHA, "size": 100, "ext": "m4a"})
    served = await store.read(REF, token="tok_cache_1")
    assert served is not None and served.quick_cues == CUES
    # Writes through either token now go to the same row.
    await store.write_performance(REF, real(b"edited"), token="tok_stream", peer=None)
    served = await store.read(REF, token="tok_cache_1")
    assert served is not None and served.quick_cues == b"edited"

    # A WAV stream (decoded, other samples) of a track stored as M4A stays apart.
    await add_blob(db, "tok_wav", "wavstream", {"fill_id": "f2", "size": 999, "ext": "wav"})
    assert await store.stream_completed(REF, "wavstream") == 0
    assert await store.read(REF, token="tok_wav") is None
    # Another file of the track (an owned FLAC matched later) gets nothing either.
    await add_blob(db, "tok_local", "local", {"path": "C:/m/a.flac", "size": 5, "mtime_ns": 7})
    assert await store.read(REF, token="tok_local") is None


@pytest.fixture
async def world(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[World]:
    monkeypatch.setattr(HubCore, "rows_debounce_s", 0.05)
    async with running(tmp_path) as w:
        yield w


async def test_player_analysis_wins_on_rows_filters_and_get_track(world: World) -> None:
    """Precedence: the player's analysis, then a Beatport match, then the provider's
    (Spotify/ReccoBeats) estimate; Match filters see the shown values."""
    rows = await world.listed("spotify/liked")
    track = rows[0]
    await world.core.on_match_metadata(
        track.ref, sample_track(provider="beatport", key="9", bpm=126.0, key_camelot="8A")
    )
    world.chain.hits[track.ref] = ("cache", FakeSource(size=4000, ext="m4a"))
    detail = await world.core.track_detail(track.wire_id, resolve=True, budget_s=2.0)
    assert detail.media is not None and detail.track.bpm == 126.0
    token = detail.media.token
    feed = world.core.subscribe_changes()

    await world.core.write_performance(track.wire_id, real(), token=token, peer="p")
    result = await world.core.write_analysis(track.wire_id, bpm=131.6, key=3, token=token)
    assert result.committed and result.changed
    # The rows showing it are refreshed with a content change (never a track change).
    batch = await next_matching(feed, lambda b: bool(b.playlist_ids))
    assert batch.track_ids == () and batch.playlist_ids == (await world.node_id("spotify/liked"),)

    shown = (await world.listed("spotify/liked"))[0]
    assert (shown.bpm, shown.key_index) == (131.6, 3)  # 9A, not Beatport's 8A
    again = await world.core.track_detail(track.wire_id, resolve=False)
    assert again.track.bpm == 131.6
    match = await world.listed("spotify/liked", filters=[TrackFilter(field="bpm", values=["132"])])
    assert [row.ref for row in match] == [track.ref]
    stored = await world.core.read_performance(track.wire_id, token=token)
    assert stored is not None and stored.beat_grid == GRID_132
