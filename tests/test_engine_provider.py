"""Engine provider: a fake Engine DJ library (m.db + tiny audio files) in tmp_path.

Covers playlist resolution through origin ids and Engine's linked-list order, search and
metadata, the m.db mtime refresh, strict owned matching (and its negatives), and an owned
Engine file winning over a cached download.
"""

from __future__ import annotations

import logging
import os
import sqlite3
from collections.abc import AsyncIterator
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import pytest

from hub.config import HubConfig, ResolveConfig
from hub.core.background import BackgroundTasks
from hub.core.models import PageRequest, SearchQuery, Track
from hub.core.service import HubCore
from hub.providers.engine import EngineConfig, EngineProvider
from hub.resolve.audio_cache import AudioCache, AudioCacheResolver
from hub.resolve.base import served_by
from hub.resolve.chain import ResolverChain
from hub.resolve.local import LocalResolver
from hub.storage.db import Database
from tests.fakes import FakeClock, MemoryTrackIndex, make_provider_context, thread_runner
from tests.test_local_tags import copy_tone, tag_file

OWN = "11111111-1111-1111-1111-111111111111"
OTHER = "22222222-2222-2222-2222-222222222222"

SCHEMA = """
CREATE TABLE Information (id INTEGER PRIMARY KEY AUTOINCREMENT, uuid TEXT,
  schemaVersionMajor INTEGER, schemaVersionMinor INTEGER, schemaVersionPatch INTEGER);
CREATE TABLE AlbumArt (id INTEGER PRIMARY KEY AUTOINCREMENT, hash TEXT, albumArt BLOB);
CREATE TABLE Track (id INTEGER PRIMARY KEY AUTOINCREMENT, length INTEGER, bpm INTEGER,
  year INTEGER, path TEXT, filename TEXT, bpmAnalyzed REAL, albumArtId INTEGER,
  fileBytes INTEGER, title TEXT, artist TEXT, album TEXT, genre TEXT, comment TEXT,
  label TEXT, remixer TEXT, key INTEGER, rating INTEGER, dateAdded DATETIME,
  streamingSource TEXT, originDatabaseUuid TEXT, originTrackId INTEGER);
CREATE TABLE Playlist (id INTEGER PRIMARY KEY AUTOINCREMENT, title TEXT, parentListId INTEGER,
  isPersisted BOOLEAN, nextListId INTEGER, lastEditTime DATETIME, isExplicitlyExported BOOLEAN);
CREATE TABLE PlaylistEntity (id INTEGER PRIMARY KEY AUTOINCREMENT, listId INTEGER,
  trackId INTEGER, databaseUuid TEXT, nextEntityId INTEGER, membershipReference INTEGER);
CREATE TABLE PerformanceData (trackId INTEGER PRIMARY KEY, trackData BLOB,
  overviewWaveFormData BLOB, beatData BLOB, quickCues BLOB, loops BLOB,
  thirdPartySourceId INTEGER, activeOnLoadLoops INTEGER);
"""

TRACK_SQL = (
    "INSERT INTO Track (id, length, path, filename, bpmAnalyzed, title, artist, album, genre,"
    " label, remixer, key, rating, dateAdded, streamingSource, originDatabaseUuid,"
    " originTrackId) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
)


def add_track(db: Path, track_id: int, path: str, title: str, artist: str, **kw: Any) -> None:
    con = sqlite3.connect(db)
    with con:
        con.execute(
            TRACK_SQL,
            (
                track_id,
                kw.get("length", 420),
                path,
                os.path.basename(path),
                kw.get("bpm", 128.0),
                title,
                artist,
                kw.get("album"),
                kw.get("genre"),
                kw.get("label"),
                kw.get("remixer"),
                kw.get("key", 1),
                kw.get("rating", 0),
                kw.get("added", 1700000000),
                kw.get("streaming"),
                kw.get("origin", OWN),
                kw.get("origin_id", track_id),
            ),
        )
    con.close()


@pytest.fixture
def library(tmp_path: Path) -> Path:
    """Tracks: 1 Strobe (Extended Mix) and 5 Alpha in the library folder, 2 imported from
    another database (origin OTHER:77) outside it, 3 missing, 4 streaming."""
    lib = tmp_path / "Engine Library"
    db = lib / "Database2" / "m.db"
    db.parent.mkdir(parents=True)
    copy_tone("mp3", lib / "Music" / "strobe.mp3")
    copy_tone("flac", lib / "Music" / "alpha.flac")
    copy_tone("m4a", tmp_path / "Contents" / "ghost.m4a")
    con = sqlite3.connect(db)
    with con:
        con.executescript(SCHEMA)
        con.execute("INSERT INTO Information (uuid) VALUES (?)", (OWN,))
        # Roots: First (10, next 11) then Second (11, last); Child (12) inside First;
        # Hidden (13) is not persisted.
        con.executemany(
            "INSERT INTO Playlist (id, title, parentListId, isPersisted, nextListId)"
            " VALUES (?, ?, ?, ?, ?)",
            [
                (11, "Second", 0, 1, 0),
                (10, "First", 0, 1, 11),
                (12, "Child", 10, 1, 0),
                (13, "Hidden", 0, 0, 99),
            ],
        )
        # Second: entity 2 -> 3 -> 1, i.e. Ghost (by origin), Strobe, Alpha.
        # Child: (OTHER, 1) is track 1 of ANOTHER database, not our Track.id 1.
        con.executemany(
            "INSERT INTO PlaylistEntity (id, listId, trackId, databaseUuid, nextEntityId,"
            " membershipReference) VALUES (?, ?, ?, ?, ?, 0)",
            [
                (1, 11, 5, OWN, 0),
                (2, 11, 77, OTHER, 3),
                (3, 11, 1, OWN, 1),
                (4, 12, 1, OTHER, 0),
                (5, 12, 5, OWN, 4),
                (6, 11, 3, OWN, 2),
            ],
        )
        con.execute(
            "INSERT INTO PerformanceData (trackId, beatData, overviewWaveFormData, quickCues,"
            " loops, activeOnLoadLoops) VALUES (1, x'0102', x'0304', x'0506', x'0708', 0)"
        )
    con.close()
    add_track(
        db,
        1,
        "Music/strobe.mp3",
        "Strobe (Extended Mix)",
        "deadmau5",
        length=637,
        label="mau5trap",
        genre="Progressive House",
        rating=80,
        key=3,
    )
    add_track(
        db,
        2,
        "../Contents/ghost.m4a",
        "Ghost Assassin (VIP)",
        "Maduk & Veela",
        origin=OTHER,
        origin_id=77,
        album="Liquicity Memoirs",
        length=223,
    )
    add_track(db, 3, "Music/gone.mp3", "Gone", "Nobody")
    add_track(db, 4, "../../cache/x.mp4", "Streamed", "Somebody", streaming="TIDAL")
    add_track(db, 5, "Music/alpha.flac", "Alpha", "Zed", length=300)
    return lib


async def start_engine(
    tmp_path: Path, library: Path, **config: Any
) -> tuple[EngineProvider, MemoryTrackIndex, list[int]]:
    provider, index, changes = EngineProvider(), MemoryTrackIndex(), []
    ctx = make_provider_context(
        "engine",
        EngineConfig(library=library, **config),
        tmp_path / "pdata",
        index=index,
    )
    ctx.notify_changed = lambda: changes.append(1)
    await provider.start(ctx)
    await provider.wait_read(timeout=30)
    return provider, index, changes


def key(track_id: int, origin: str = OWN) -> str:
    return f"{origin}:{track_id}"


@pytest.fixture
async def engine(tmp_path: Path, library: Path) -> AsyncIterator[EngineProvider]:
    provider, _index, _changes = await start_engine(tmp_path, library, refresh_s=0)
    yield provider
    await provider.stop()


# --------------------------------------------------------------------------------------
# Browse, search, refresh
# --------------------------------------------------------------------------------------


async def test_playlists_resolve_origin_ids_in_engine_order(engine: EngineProvider) -> None:
    roots = await engine.browse_roots()
    assert [(n.key, n.title, n.kind) for n in roots] == [
        ("all", "All tracks", "playlist"),
        ("pl:10", "First", "folder"),
        ("pl:11", "Second", "playlist"),
    ]
    assert roots[0].track_count == 3  # missing and streaming tracks are left out
    second = await engine.browse("pl:11", PageRequest())
    assert [t.key for t in second.tracks] == [key(77, OTHER), key(1), key(5)]
    first = await engine.browse("pl:10", PageRequest())
    assert [n.title for n in first.nodes] == ["Child"]
    child = await engine.browse("pl:12", PageRequest())
    assert [t.key for t in child.tracks] == [key(5)]  # (OTHER, 1) is not our track 1
    assert engine.library_state()["unresolved_entries"] == 1


async def test_missing_files_listed_as_unavailable_when_asked(
    tmp_path: Path, library: Path
) -> None:
    provider, index, _ = await start_engine(tmp_path, library, include_missing=True)
    try:
        gone = await index.get(key(3))
        assert gone is not None and not gone.playable
        assert gone.extras["unplayable_reason"] == "file missing"
    finally:
        await provider.stop()


async def test_search_and_metadata(engine: EngineProvider) -> None:
    page = await engine.search(SearchQuery(text="maduk", normalized="maduk"))
    assert [t.key for t in page.tracks] == [key(77, OTHER)]
    ghost = page.tracks[0]
    assert (ghost.title, ghost.mix, ghost.album) == ("Ghost Assassin", "VIP", "Liquicity Memoirs")
    assert ghost.playable and ghost.extras["path"].endswith("ghost.m4a")
    strobe = (await engine.search(SearchQuery(text="mau5trap", normalized="mau5trap"))).tracks
    assert [t.key for t in strobe] == [key(1)]
    s = strobe[0]
    assert (s.mix, s.genre, s.key_camelot, s.duration_ms, s.bpm) == (
        "Extended Mix",
        "Progressive House",
        "9A",
        637_000,
        128.0,
    )
    assert s.extras["rating"] == 80 and s.extras["date_added"] == 1700000000


async def test_refresh_follows_the_database_mtime(tmp_path: Path, library: Path) -> None:
    provider, _index, changes = await start_engine(tmp_path, library, refresh_s=0)
    try:
        assert changes == [1]
        assert await provider.refresh() is False  # m.db unchanged: not read again
        db = library / "Database2" / "m.db"
        copy_tone("ogg", library / "Music" / "new.ogg")
        add_track(db, 6, "Music/new.ogg", "Brand New", "Newcomer")
        st = db.stat()
        os.utime(db, ns=(st.st_atime_ns, st.st_mtime_ns + 2_000_000_000))
        assert await provider.refresh() is True
        assert changes == [1, 1]
        hits = await provider.search(SearchQuery(text="newcomer", normalized="newcomer"))
        assert [t.key for t in hits.tracks] == [key(6)]
    finally:
        await provider.stop()


# --------------------------------------------------------------------------------------
# Owned matching
# --------------------------------------------------------------------------------------


def beatport(**fields: Any) -> Track:
    fields.setdefault("title", "Strobe")
    fields.setdefault("artists", ["deadmau5"])
    fields.setdefault("mix", "Extended Mix")
    fields.setdefault("duration_ms", 636_000)
    return Track(provider="beatport", key=fields.pop("key", "123"), **fields)


async def test_owned_match_is_strict(engine: EngineProvider) -> None:
    hit = await engine.match_owned(beatport())
    assert hit is not None and hit.key == key(1)
    assert await engine.match_owned(beatport(mix="Radio Edit")) is None
    assert await engine.match_owned(beatport(mix=None)) is None  # Original Mix
    assert await engine.match_owned(beatport(duration_ms=642_000)) is None  # 5 s off
    assert await engine.match_owned(beatport(artists=["Someone Else"])) is None
    ghost = beatport(title="Ghost Assassin", mix="VIP", artists=["Maduk", "Veela"])
    ghost = ghost.model_copy(update={"duration_ms": 223_400})
    found = await engine.match_owned(ghost)
    assert found is not None and found.key == key(77, OTHER)


async def test_owned_match_ambiguity_isrc_and_unseparated_artists(
    tmp_path: Path, library: Path
) -> None:
    db = library / "Database2" / "m.db"
    for name, isrc in (("strobe2.mp3", "GBAAA0900001"), ("strobe3.mp3", None)):
        path = copy_tone("mp3", library / "Music" / name)
        tag_file(path, title="Strobe (Extended Mix)", **({"isrc": isrc} if isrc else {}))
    add_track(db, 7, "Music/strobe2.mp3", "Strobe (Extended Mix)", "deadmau5", length=636)
    add_track(db, 8, "Music/strobe3.mp3", "Strobe (Extended Mix)", "deadmau5", length=638)
    copy_tone("flac", library / "Music" / "01 - Keeno, Fæ Vie, Fae.Vie - I Live, I Learn.flac")
    add_track(
        db,
        9,
        "Music/01 - Keeno, Fæ Vie, Fae.Vie - I Live, I Learn.flac",
        "I Live, I Learn",
        "Keeno Fæ Vie Fae.Vie",
        length=301,
    )
    provider, _index, _ = await start_engine(tmp_path, library, refresh_s=0)
    try:
        assert await provider.match_owned(beatport()) is None  # three files: ambiguous
        by_isrc = await provider.match_owned(beatport(isrc="GB-AAA-09-00001"))
        assert by_isrc is not None and by_isrc.key == key(7)
        keeno = Track(
            provider="spotify",
            key="sp1",
            title="I Live, I Learn",
            artists=["Keeno", "Fæ Vie"],
            duration_ms=301_000,
        )
        found = await provider.match_owned(keeno)
        assert found is not None and found.key == key(9)
    finally:
        await provider.stop()


async def test_owned_engine_file_beats_a_cached_download(
    tmp_path: Path, engine: EngineProvider
) -> None:
    db = Database(tmp_path / "hub.sqlite3")
    await db.open()
    cache = AudioCache(db, tmp_path / "audio", FakeClock(), auto_gc=False)
    await cache.start()
    track = beatport()
    radio = beatport(key="456", mix="Radio Edit")
    for t in (track, radio):
        work = cache.work_dir() / f"{t.key}.mp3"
        copy_tone("mp3", work)
        await cache.store(t.ref, work, ext="mp3", source="ytmatch:x", via="ytmatch", meta=t)

    async def call(provider_id: str, op: str, fn: Any, timeout_s: float | None = None) -> Any:
        assert provider_id == "engine"
        return await fn(engine)

    factories: dict[str, Any] = {"local": LocalResolver, "cache": AudioCacheResolver}
    chain = ResolverChain(
        config=HubConfig(resolve=ResolveConfig(order=["local", "cache"])),
        clock=FakeClock(),
        log=logging.getLogger("test.engine.chain"),
        runner=thread_runner,
        data_dir=tmp_path / "data",
        background=cast(BackgroundTasks, object()),
        index_for={"engine": engine.ctx.index}.get,
        factories=factories,
        prepare_workers=0,
        audio_cache=cache,
        provider_call=call,
    )
    await chain.start()
    try:
        hit = await chain.resolve(track, budget_s=5.0)
        assert hit is not None and hit[0] == "local"
        assert hit[1].locator["path"].endswith("strobe.mp3")
        assert served_by(*hit) == "engine"
        other = await chain.resolve(radio, budget_s=5.0)  # no owned Radio Edit: the download
        assert other is not None and other[0] == "cache"
        # Engine's own track plays its file; its performance data is that file's.
        own = await chain.resolve((await engine.lookup(key(1))) or track, budget_s=5.0)
        assert own is not None and own[1].locator["provider"] == "engine"
        perf = await engine.performance(key(1))
        assert perf is not None and (perf.beat_grid, perf.quick_cues) == (b"\x01\x02", b"\x05\x06")
    finally:
        await chain.stop()
        await cache.close()
        await db.close()


async def test_engine_performance_wins_over_hub_write_back() -> None:
    """For an owned library file Engine's own cues win; the hub's write-back record is
    only the fallback when the library holds nothing for that file."""
    engine_perf, hub_perf = object(), object()
    owned: dict[str, Any] = {"value": engine_perf}

    async def known_track(track_id: str) -> Any:
        return SimpleNamespace(ref="beatport:1")

    async def owned_performance(ref: str, token: str) -> Any:
        return owned["value"]

    async def stored(ref: str, token: str | None = None) -> Any:
        return hub_perf

    core = SimpleNamespace(
        _config=HubConfig(),
        _known_track=known_track,
        _owned_performance=owned_performance,
        _performance=SimpleNamespace(read=stored),
    )
    assert await HubCore.read_performance(cast(HubCore, core), "1", token="t") is engine_perf
    owned["value"] = None  # nothing in the library for this file
    assert await HubCore.read_performance(cast(HubCore, core), "1", token="t") is hub_perf
    assert await HubCore.read_performance(cast(HubCore, core), "1", token=None) is hub_perf
