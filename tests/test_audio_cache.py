"""The shared audio cache (hub/resolve/audio_cache.py): content-addressed storage, links,
LRU gc, progressive fills, and the ``cache`` resolver that serves it."""

from __future__ import annotations

import asyncio
import dataclasses
import errno
import hashlib
import json
import logging
import os
import random
import shutil
import subprocess
import threading
import time
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any

import mutagen
import pytest

from hub.config import ResolveConfig
from hub.core.models import Track
from hub.resolve import audio_cache as audio_cache_module
from hub.resolve import filenames
from hub.resolve.audio_cache import (
    AudioCache,
    AudioCacheResolver,
    FillAudioSource,
    fragmented_mp4_seconds,
    probe_audio,
)
from hub.resolve.base import (
    CHUNK_SIZE,
    MAX_FILE_SIZE,
    AcquisitionFailed,
    AudioCacheAPI,
    AudioExt,
    AudioSource,
    FileAudioSource,
    NotAcquirable,
    SourceChanged,
)
from hub.storage.db import Database
from tests.fakes import FakeClock, make_resolver_context

AUDIO = Path(__file__).parent / "fixtures" / "audio"
FORMATS: dict[str, AudioExt] = {
    "tone.mp3": "mp3",
    "tone.m4a": "m4a",
    "tone.flac": "flac",
    "tone.wav": "wav",
    "tone.aiff": "aiff",
    "tone.ogg": "ogg",
}


# --------------------------------------------------------------------------------------
# Helpers and fixtures
# --------------------------------------------------------------------------------------


def stage(cache: AudioCache, src: Path, name: str | None = None) -> Path:
    """Copy a fixture into a fresh work dir, the way an acquiring resolver downloads."""
    dest = cache.work_dir() / (name or src.name)
    shutil.copyfile(src, dest)
    return dest


def write_file(path: Path, data: bytes) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(data)
    return path


def append_file(path: Path, data: bytes) -> None:
    with path.open("ab") as fh:
        fh.write(data)


def age(path: Path, seconds: float) -> None:
    """Backdate the mtime of ``path`` (and of everything below it)."""
    when = time.time() - seconds
    targets = [path, *path.rglob("*")] if path.is_dir() else [path]
    for target in targets:
        os.utime(target, (when, when))


def digest(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def junk(size: int, seed: int = 1) -> bytes:
    return random.Random(seed).randbytes(size)


async def read_range(source: AudioSource, start: int = 0, end: int | None = None) -> bytes:
    last = source.size - 1 if end is None else end
    return b"".join([chunk async for chunk in source.open_range(start, last)])


async def manifest_rows(db: Database) -> list[dict[str, Any]]:
    return [dict(r) for r in await db.fetchall("SELECT * FROM audio_manifest ORDER BY sha256")]


async def link_rows(db: Database) -> dict[str, dict[str, Any]]:
    rows = await db.fetchall("SELECT * FROM audio_links")
    return {r["track_ref"]: dict(r) for r in rows}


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


async def open_cache(db: Database, root: Path, clock: FakeClock, **kwargs: Any) -> AudioCache:
    kwargs.setdefault("auto_gc", False)
    cache = AudioCache(db, root, clock, **kwargs)
    await cache.start()
    return cache


@pytest.fixture
async def cache(db: Database, tmp_path: Path, clock: FakeClock) -> AsyncIterator[AudioCache]:
    c = await open_cache(db, tmp_path / "audio", clock)
    try:
        yield c
    finally:
        await c.close()


@pytest.fixture
async def raw_cache(db: Database, tmp_path: Path, clock: FakeClock) -> AsyncIterator[AudioCache]:
    """A cache that does not check that files parse as audio (fills of random bytes)."""
    c = await open_cache(db, tmp_path / "audio", clock, verify_audio=False)
    try:
        yield c
    finally:
        await c.close()


def track(ref: str) -> Track:
    provider, _, key = ref.partition(":")
    return Track(provider=provider, key=key, title="A Title")


# --------------------------------------------------------------------------------------
# store / lookup / info
# --------------------------------------------------------------------------------------


async def test_store_lookup_and_info_round_trip(
    cache: AudioCache, db: Database, clock: FakeClock
) -> None:
    data = (AUDIO / "tone.mp3").read_bytes()
    work_file = stage(cache, AUDIO / "tone.mp3")

    cached = await cache.store(
        "youtube:abc", work_file, ext="mp3", source="ytdlp:abc:140", via="ytdlp"
    )

    sha = digest(data)
    assert cached.sha256 == sha
    # No metadata known: the name is the source id alone, in the source's folder.
    assert cached.path == cache.root / "youtube" / "[abc].mp3"
    assert cached.path.is_absolute() and cached.path.read_bytes() == data
    assert (cached.size, cached.ext, cached.source) == (len(data), "mp3", "ytdlp:abc:140")
    assert cached.acquired_at == clock.now()
    assert not work_file.exists()  # moved, not copied

    source = await cache.lookup("youtube:abc")
    assert isinstance(source, FileAudioSource)
    assert (source.size, source.ext, source.mime) == (len(data), "mp3", "audio/mpeg")
    assert source.locator["sha256"] == sha and source.locator["ext"] == "mp3"
    assert source.locator["size"] == len(data)
    assert await read_range(source) == data
    assert await read_range(source, 100, 199) == data[100:200]

    assert await cache.info("youtube:abc") == cached
    assert await cache.lookup("youtube:other") is None
    assert await cache.info("youtube:other") is None

    rows = await manifest_rows(db)
    assert len(rows) == 1
    assert rows[0]["file"] == "youtube/[abc].mp3"  # relative to the cache root
    assert (rows[0]["track_ref"], rows[0]["size"], rows[0]["ext"]) == (
        "youtube:abc",
        len(data),
        "mp3",
    )
    link = (await link_rows(db))["youtube:abc"]
    assert (link["sha256"], link["via"], link["confidence"]) == (sha, "ytdlp", 1.0)
    assert cache.stats() == {
        "files": 1,
        "bytes": len(data),
        "links": 1,
        "active_fills": 0,
        "max_bytes": cache.max_bytes,
    }


@pytest.mark.parametrize(("name", "ext"), list(FORMATS.items()))
async def test_every_engine_format_round_trips(cache: AudioCache, name: str, ext: AudioExt) -> None:
    data = (AUDIO / name).read_bytes()
    await cache.store(f"test:{ext}", stage(cache, AUDIO / name), ext=ext, source="s", via="v")
    source = await cache.lookup(f"test:{ext}")
    assert source is not None and source.ext == ext
    assert await read_range(source) == data


def test_probe_audio_checks_the_claimed_format() -> None:
    for name, ext in FORMATS.items():
        duration = probe_audio(AUDIO / name, ext)
        assert duration is not None and 1.9 < duration < 2.2, name
        for other in set(FORMATS.values()) - {ext}:
            assert probe_audio(AUDIO / name, other) is None, (name, other)
    assert probe_audio(AUDIO / "tone.ogg", "opus") is None


FFMPEG = shutil.which("ffmpeg")
SINE = ["-f", "lavfi", "-i", "sine=frequency=440:duration=2"]
TONE_M4A = ["-i", str(AUDIO / "tone.m4a"), "-c", "copy"]
# MP4 files the committed fixtures do not cover, made by ffmpeg at test time.
MP4_VARIANTS: dict[str, list[str]] = {
    # Fragmented like YouTube's DASH audio streams: no samples in the moov, then a sidx
    # and moof + mdat pairs. mutagen alone reports 0 s for both.
    "dash.m4a": [*TONE_M4A, "-movflags", "dash+global_sidx"],
    "empty_moov.m4a": [*TONE_M4A, "-movflags", "frag_keyframe+empty_moov+default_base_moof"],
    "alac.m4a": [*SINE, "-c:a", "alac"],
    "ac3.m4a": [*SINE, "-c:a", "ac3"],
    "flac.m4a": [*SINE, "-c:a", "flac", "-strict", "-2"],
    # No sound track at all: mutagen falls back to the movie's length.
    "video.m4a": ["-f", "lavfi", "-i", "testsrc=duration=2:size=64x64:rate=10", "-c:v", "mpeg4"],
}


@pytest.fixture(scope="module")
def mp4(tmp_path_factory: pytest.TempPathFactory) -> dict[str, Path]:
    if FFMPEG is None:
        pytest.skip("ffmpeg is needed to build the MP4 variants")
    out = tmp_path_factory.mktemp("mp4")
    made: dict[str, Path] = {}
    for name, args in MP4_VARIANTS.items():
        command = [FFMPEG, "-hide_banner", "-loglevel", "error", "-nostdin", "-y", *args]
        try:
            subprocess.run(
                [*command, "-f", "mp4", str(out / name)],
                check=True,
                capture_output=True,
                timeout=60,
            )
        except (OSError, subprocess.SubprocessError):
            continue  # an ffmpeg build without that encoder; tests needing it skip
        made[name] = out / name
    return made


def variant(mp4: dict[str, Path], name: str) -> Path:
    if name not in mp4:
        pytest.skip(f"this ffmpeg cannot build {name}")
    return mp4[name]


def test_fragmented_mp4_audio_counts_its_fragments(mp4: dict[str, Path], tmp_path: Path) -> None:
    for name in ("dash.m4a", "empty_moov.m4a"):
        path = variant(mp4, name)
        assert fragmented_mp4_seconds(path) == pytest.approx(2.046, abs=0.01), name
        assert probe_audio(path, "m4a") == pytest.approx(2.046, abs=0.01), name
    assert fragmented_mp4_seconds(AUDIO / "tone.m4a") == 0.0  # not fragmented

    data = variant(mp4, "dash.m4a").read_bytes()
    # Cut inside the trailing box, inside the media data, and inside the moov.
    for keep in (len(data) - 30, len(data) - 100, len(data) // 2, 600):
        truncated = write_file(tmp_path / f"cut{keep}.m4a", data[:keep])
        assert probe_audio(truncated, "m4a") is None, keep


def test_mp4_needs_an_aac_or_alac_sound_track(mp4: dict[str, Path]) -> None:
    assert probe_audio(variant(mp4, "alac.m4a"), "m4a") == pytest.approx(2.0, abs=0.05)
    for name in ("video.m4a", "ac3.m4a", "flac.m4a"):
        assert probe_audio(variant(mp4, name), "m4a") is None, name


async def test_identical_content_is_stored_once(cache: AudioCache, db: Database) -> None:
    first_file = stage(cache, AUDIO / "tone.flac")
    second_file = stage(cache, AUDIO / "tone.flac", "same audio.flac")

    first = await cache.store("spotify:x", first_file, ext="flac", source="one", via="a")
    second = await cache.store("beatport:y", second_file, ext="flac", source="two", via="b")

    assert second.sha256 == first.sha256 and second.path == first.path
    assert second.source == "one"  # the existing manifest row is kept
    assert not second_file.exists()  # the duplicate was dropped
    assert [p.name for p in first.path.parent.iterdir()] == [first.path.name]
    assert len(await manifest_rows(db)) == 1
    links = await link_rows(db)
    assert {links["spotify:x"]["sha256"], links["beatport:y"]["sha256"]} == {first.sha256}
    assert cache.stats()["files"] == 1 and cache.stats()["links"] == 2


async def test_link_points_another_ref_at_cached_audio(cache: AudioCache, db: Database) -> None:
    data = (AUDIO / "tone.m4a").read_bytes()
    stored = await cache.store(
        "youtube:v1", stage(cache, AUDIO / "tone.m4a"), ext="m4a", source="s", via="ytdlp"
    )

    await cache.link("spotify:s1", stored.sha256, via="ytmatch", confidence=0.9)

    source = await cache.lookup("spotify:s1")
    assert source is not None and source.locator["sha256"] == stored.sha256
    assert await read_range(source) == data
    link = (await link_rows(db))["spotify:s1"]
    assert (link["via"], link["confidence"]) == ("ytmatch", 0.9)
    assert cache.stats()["links"] == 2

    with pytest.raises(ValueError, match="no cached audio"):
        await cache.link("spotify:s2", "f" * 64, via="ytmatch")
    with pytest.raises(ValueError, match="not a sha256"):
        await cache.link("spotify:s2", "../../etc/passwd", via="ytmatch")
    with pytest.raises(ValueError, match="confidence"):
        await cache.link("spotify:s2", stored.sha256, via="ytmatch", confidence=1.5)
    assert "spotify:s2" not in await link_rows(db)


async def test_relinking_a_ref_replaces_its_old_link(cache: AudioCache, db: Database) -> None:
    old = await cache.store(
        "spotify:s1", stage(cache, AUDIO / "tone.mp3"), ext="mp3", source="s", via="a"
    )
    new = await cache.store(
        "spotify:s1", stage(cache, AUDIO / "tone.ogg"), ext="ogg", source="s", via="b"
    )

    source = await cache.lookup("spotify:s1")
    assert source is not None and source.ext == "ogg"
    assert source.locator["sha256"] == new.sha256
    links = await link_rows(db)
    assert len(links) == 1 and links["spotify:s1"]["via"] == "b"
    assert old.path.exists()  # stays until gc evicts it
    assert len(await manifest_rows(db)) == 2

    await cache.link("spotify:s1", old.sha256, via="manual")
    source = await cache.lookup("spotify:s1")
    assert source is not None and source.ext == "mp3"


async def test_store_rejects_what_engine_cannot_take(
    cache: AudioCache, db: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    work = cache.work_dir()
    with pytest.raises(NotAcquirable):
        await cache.store("t:1", work / "missing.mp3", ext="mp3", source="s", via="v")
    with pytest.raises(NotAcquirable):
        await cache.store("t:1", work, ext="mp3", source="s", via="v")  # a directory
    empty = write_file(work / "empty.mp3", b"")
    with pytest.raises(NotAcquirable):
        await cache.store("t:1", empty, ext="mp3", source="s", via="v")
    garbage = write_file(work / "junk.mp3", junk(5000))
    with pytest.raises(NotAcquirable, match="not a playable mp3 file"):
        await cache.store("t:1", garbage, ext="mp3", source="s", via="v")
    flac_named_mp3 = stage(cache, AUDIO / "tone.flac", "tone.mp3")
    with pytest.raises(NotAcquirable, match="not a playable mp3 file"):
        await cache.store("t:1", flac_named_mp3, ext="mp3", source="s", via="v")
    webm = stage(cache, AUDIO / "tone.ogg", "tone.webm")
    with pytest.raises(NotAcquirable, match="webm"):
        await cache.store("t:1", webm, ext="webm", source="s", via="v")  # type: ignore[arg-type]

    monkeypatch.setattr(cache, "max_file_size", 5000)  # MAX_FILE_SIZE, scaled down
    too_big = stage(cache, AUDIO / "tone.mp3")  # 8558 bytes
    with pytest.raises(NotAcquirable, match="outside"):
        await cache.store("t:1", too_big, ext="mp3", source="s", via="v")
    with pytest.raises(NotAcquirable, match="outside"):
        await cache.begin_fill("t:1", size=5001, ext="mp3", source="s", via="v")

    assert too_big.exists() and garbage.exists()  # the caller cleans its work dir
    assert await manifest_rows(db) == []
    assert await link_rows(db) == {}
    assert cache.stats()["files"] == 0 and cache.stats()["active_fills"] == 0


async def test_the_file_size_cap_never_exceeds_engines(
    db: Database, tmp_path: Path, clock: FakeClock
) -> None:
    def cap(**kwargs: Any) -> int:
        return AudioCache(db, tmp_path / "audio", clock, **kwargs).max_file_size

    assert cap() == MAX_FILE_SIZE == 250_000_000
    assert cap(max_file_size=2**32) == MAX_FILE_SIZE  # e.g. a larger eaas.max_file_size
    assert cap(max_file_size=5000) == 5000


async def test_store_without_verification_takes_any_bytes(raw_cache: AudioCache) -> None:
    data = junk(3000)
    path = write_file(raw_cache.work_dir() / "blob.mp3", data)
    stored = await raw_cache.store("t:1", path, ext="mp3", source="s", via="v")
    assert stored.sha256 == digest(data)
    source = await raw_cache.lookup("t:1")
    assert source is not None and await read_range(source) == data


async def test_store_copies_across_filesystems(
    cache: AudioCache, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(AudioCache, "_same_filesystem", lambda self, path: False)
    outside = tmp_path / "elsewhere" / "tone.wav"
    outside.parent.mkdir()
    shutil.copyfile(AUDIO / "tone.wav", outside)

    stored = await cache.store("t:1", outside, ext="wav", source="s", via="v")

    assert stored.path.read_bytes() == (AUDIO / "tone.wav").read_bytes()
    assert not outside.exists()
    assert list((cache.root / ".work").iterdir()) == []  # no staging copy left behind


async def test_disk_errors_while_storing_are_transient(
    cache: AudioCache, db: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    def disk_full(src: Path, dest: Path) -> None:
        raise OSError(errno.ENOSPC, "No space left on device")

    monkeypatch.setattr(audio_cache_module, "_place", disk_full)
    work_file = stage(cache, AUDIO / "tone.mp3")
    with pytest.raises(AcquisitionFailed, match="No space left"):
        await cache.store("t:1", work_file, ext="mp3", source="s", via="v")
    assert await manifest_rows(db) == [] and await link_rows(db) == {}
    assert work_file.exists()


async def test_a_fill_that_cannot_start_leaves_nothing_behind(
    raw_cache: AudioCache, monkeypatch: pytest.MonkeyPatch
) -> None:
    def refuse(self: Any) -> None:
        raise PermissionError(errno.EACCES, "Permission denied")

    with monkeypatch.context() as patch:
        patch.setattr(audio_cache_module.CacheFill, "open_sync", refuse)
        with pytest.raises(AcquisitionFailed, match="Permission denied"):
            await raw_cache.begin_fill("t:1", size=10, ext="mp3", source="s", via="v")
    assert raw_cache.stats()["active_fills"] == 0
    assert await raw_cache.lookup("t:1") is None
    fill = await raw_cache.begin_fill("t:1", size=10, ext="mp3", source="s", via="v")
    await fill.abort("test over")


async def test_cancelling_begin_fill_mid_open_leaves_nothing_behind(
    raw_cache: AudioCache, monkeypatch: pytest.MonkeyPatch
) -> None:
    opening, release, returned = threading.Event(), threading.Event(), threading.Event()
    real_open = audio_cache_module.CacheFill.open_sync

    def slow_open(self: Any) -> None:
        opening.set()
        try:
            release.wait(5)
            real_open(self)
        finally:
            returned.set()

    with monkeypatch.context() as patch:
        patch.setattr(audio_cache_module.CacheFill, "open_sync", slow_open)
        task = asyncio.create_task(
            raw_cache.begin_fill("t:1", size=10, ext="mp3", source="s", via="v")
        )
        assert await asyncio.to_thread(opening.wait, 5)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        await raw_cache.wait_idle()  # the fill's cleanup ran before its file existed
        release.set()  # the abandoned worker thread now gets to open it
        assert await asyncio.to_thread(returned.wait, 5)

    assert list((raw_cache.root / ".partial").iterdir()) == []
    assert raw_cache.stats()["active_fills"] == 0
    fill = await raw_cache.begin_fill("t:1", size=10, ext="mp3", source="s", via="v")
    await fill.abort("test over")


def test_place_falls_back_to_a_copy_across_devices(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    src = write_file(tmp_path / "a" / "src.mp3", b"audio bytes")
    dest = tmp_path / "b" / "dest.mp3"
    real_replace = audio_cache_module._replace

    def replace(a: Path, b: Path) -> None:
        if a == src:
            raise OSError(errno.EXDEV, "Invalid cross-device link")
        real_replace(a, b)

    monkeypatch.setattr(audio_cache_module, "_replace", replace)
    audio_cache_module._place(src, dest)
    assert dest.read_bytes() == b"audio bytes"
    assert not src.exists()
    assert [p.name for p in dest.parent.iterdir()] == ["dest.mp3"]


def test_work_dir_is_new_and_empty_every_time(cache: AudioCache) -> None:
    first, second = cache.work_dir(), cache.work_dir()
    assert first != second
    for path in (first, second):
        assert path.is_dir() and list(path.iterdir()) == []
        assert path.parent == cache.root / ".work"


# --------------------------------------------------------------------------------------
# Vanished files and reopen
# --------------------------------------------------------------------------------------


async def test_vanished_or_changed_files_are_dropped(
    cache: AudioCache, db: Database, caplog: pytest.LogCaptureFixture
) -> None:
    gone = await cache.store(
        "t:1", stage(cache, AUDIO / "tone.mp3"), ext="mp3", source="s", via="v"
    )
    grown = await cache.store(
        "t:2", stage(cache, AUDIO / "tone.flac"), ext="flac", source="s", via="v"
    )
    gone.path.unlink()
    append_file(grown.path, b"extra bytes")

    with caplog.at_level(logging.WARNING):
        assert await cache.lookup("t:1") is None
        assert await cache.info("t:2") is None
        await cache.wait_idle()

    assert await manifest_rows(db) == []
    assert await link_rows(db) == {}
    assert not grown.path.exists()  # a corrupt copy is removed, not served
    assert "is missing" in caplog.text and "not the recorded size" in caplog.text
    assert cache.stats()["files"] == 0 and cache.stats()["links"] == 0


async def test_a_manifest_row_with_a_bad_format_is_dropped(cache: AudioCache, db: Database) -> None:
    await cache.store("t:1", stage(cache, AUDIO / "tone.mp3"), ext="mp3", source="s", via="v")
    await db.execute("UPDATE audio_manifest SET ext = 'webm'")  # never written by the cache

    assert await cache.info("t:1") is None
    assert await cache.lookup("t:1") is None
    await cache.wait_idle()
    assert await manifest_rows(db) == [] and await link_rows(db) == {}


async def test_reopen_by_locator(cache: AudioCache) -> None:
    data = (AUDIO / "tone.aiff").read_bytes()
    stored = await cache.store(
        "t:1", stage(cache, AUDIO / "tone.aiff"), ext="aiff", source="s", via="v"
    )
    source = await cache.lookup("t:1")
    assert source is not None
    locator = json.loads(json.dumps(source.locator))  # as stored next to the blob token

    reopened = await cache.reopen(locator)
    assert reopened is not None and reopened.size == len(data)
    assert await read_range(reopened) == data

    assert await cache.reopen({**locator, "size": len(data) + 1}) is None
    assert await cache.reopen({**locator, "ext": "mp3"}) is None
    assert await cache.reopen({**locator, "sha256": "0" * 64}) is None
    assert await cache.reopen({**locator, "sha256": "../../x"}) is None
    assert await cache.reopen({"path": str(stored.path), "size": len(data)}) is None
    assert await cache.reopen({}) is None

    stored.path.unlink()
    assert await cache.reopen(locator) is None


async def test_lookup_writes_last_used_at_most_once_a_minute(
    cache: AudioCache, db: Database, clock: FakeClock
) -> None:
    await cache.store("t:1", stage(cache, AUDIO / "tone.mp3"), ext="mp3", source="s", via="v")

    async def last_used() -> Any:
        return await db.fetchval("SELECT last_used_at FROM audio_manifest")

    assert await last_used() is None
    t0 = clock.time()
    assert await cache.lookup("t:1") is not None
    await cache.wait_idle()
    assert await last_used() == t0

    clock.advance(30)
    assert await cache.lookup("t:1") is not None
    await cache.wait_idle()
    assert await last_used() == t0

    clock.advance(31)
    assert await cache.lookup("t:1") is not None
    await cache.wait_idle()
    assert await last_used() == t0 + 61


async def test_many_concurrent_lookups_and_reads(cache: AudioCache) -> None:
    data = (AUDIO / "tone.wav").read_bytes()
    await cache.store("t:1", stage(cache, AUDIO / "tone.wav"), ext="wav", source="s", via="v")

    async def one(i: int) -> bytes:
        source = await cache.lookup("t:1")
        assert source is not None
        start = (i * 997) % (len(data) - 1)
        return await read_range(source, start)

    results = await asyncio.gather(*(one(i) for i in range(40)))
    for i, got in enumerate(results):
        assert got == data[(i * 997) % (len(data) - 1) :]


# --------------------------------------------------------------------------------------
# gc and startup
# --------------------------------------------------------------------------------------


async def test_gc_evicts_least_recently_used_files_down_to_the_budget(
    db: Database, tmp_path: Path, clock: FakeClock
) -> None:
    cache = await open_cache(db, tmp_path / "audio", clock, max_bytes=40_000)
    try:
        stored = {}
        for i, name in enumerate(["tone.aiff", "tone.flac", "tone.mp3", "tone.ogg"]):
            stored[name] = await cache.store(
                f"t:{i}", stage(cache, AUDIO / name), ext=FORMATS[name], source="s", via="v"
            )
            clock.advance(100)
        clock.advance(1700)
        assert await cache.lookup("t:0") is not None  # the aiff, oldest by acquisition
        await cache.wait_idle()
        clock.advance(300)  # used 5 minutes ago: never evicted

        assert await cache.gc() == 2

        assert not stored["tone.flac"].path.exists()  # least recently used first
        assert not stored["tone.mp3"].path.exists()
        assert stored["tone.ogg"].path.exists() and stored["tone.aiff"].path.exists()
        assert await cache.lookup("t:1") is None  # its link went with the file
        assert await cache.lookup("t:0") is not None
        total = stored["tone.aiff"].size + stored["tone.ogg"].size
        assert cache.stats()["bytes"] == total <= 40_000
        assert cache.stats()["files"] == 2 and cache.stats()["links"] == 2
        assert set(await link_rows(db)) == {"t:0", "t:3"}
    finally:
        await cache.close()


async def test_gc_never_evicts_recently_used_files(
    db: Database, tmp_path: Path, clock: FakeClock
) -> None:
    cache = await open_cache(db, tmp_path / "audio", clock, max_bytes=10_000)
    try:
        mp3 = await cache.store(
            "t:1", stage(cache, AUDIO / "tone.mp3"), ext="mp3", source="s", via="v"
        )
        flac = await cache.store(
            "t:2", stage(cache, AUDIO / "tone.flac"), ext="flac", source="s", via="v"
        )
        assert await cache.gc() == 0  # just acquired counts as just used

        clock.advance(601)
        assert await cache.lookup("t:2") is not None
        assert await cache.gc() == 1  # the mp3 goes; the flac is over budget but in use
        assert not mp3.path.exists() and flac.path.exists()
    finally:
        await cache.close()


async def test_storing_or_linking_cached_audio_counts_as_a_use(
    db: Database, tmp_path: Path, clock: FakeClock
) -> None:
    root = tmp_path / "audio"
    cache = await open_cache(db, root, clock, max_bytes=25_000)
    try:
        flac = await cache.store(
            "t:1", stage(cache, AUDIO / "tone.flac"), ext="flac", source="s", via="v"
        )
        aiff = await cache.store(
            "t:2", stage(cache, AUDIO / "tone.aiff"), ext="aiff", source="s", via="v"
        )
        clock.advance(7200)  # both unused for two hours, and together over budget
        assert cache.stats()["bytes"] > cache.max_bytes
        # The flac acquired again for another ref, the aiff matched to a third: both are
        # uses, so the gc that follows must not take them (and the new links) away.
        again = await cache.store(
            "t:3", stage(cache, AUDIO / "tone.flac"), ext="flac", source="s", via="v"
        )
        await cache.link("t:4", aiff.sha256, via="ytmatch", confidence=0.9)
        assert again.sha256 == flac.sha256

        assert await cache.gc() == 0
        restarted = await open_cache(db, root, clock, max_bytes=25_000)
        try:
            assert await restarted.gc() == 0  # it knows only what the database says
        finally:
            await restarted.close()
        for ref in ("t:1", "t:2", "t:3", "t:4"):
            assert await cache.lookup(ref) is not None, ref
    finally:
        await cache.close()


async def test_auto_gc_after_store_keeps_the_budget(
    db: Database, tmp_path: Path, clock: FakeClock
) -> None:
    cache = await open_cache(db, tmp_path / "audio", clock, max_bytes=20_000, auto_gc=True)
    try:
        await cache.store("t:1", stage(cache, AUDIO / "tone.flac"), ext="flac", source="s", via="v")
        clock.advance(3600)
        await cache.store("t:2", stage(cache, AUDIO / "tone.mp3"), ext="mp3", source="s", via="v")
        await cache.wait_idle()
        assert await cache.lookup("t:1") is None
        assert await cache.lookup("t:2") is not None
    finally:
        await cache.close()


async def test_gc_sweeps_orphans_partials_and_stale_work_dirs(cache: AudioCache) -> None:
    kept = await cache.store(
        "t:1", stage(cache, AUDIO / "tone.ogg"), ext="ogg", source="s", via="v"
    )
    root = cache.root
    orphan = write_file(root / "ab" / ("ab" + "0" * 62 + ".mp3"), b"no manifest row")
    stray = write_file(root / "cd" / "notes.txt", b"not ours either")
    unrelated = write_file(root / "notes" / "keep.txt", b"outside the shard dirs")
    dead_partial = write_file(root / ".partial" / "dead.mp3", b"crashed fill")
    age(dead_partial, 120)
    young_partial = write_file(root / ".partial" / "young.mp3", b"a fill registering now")
    fill = await cache.begin_fill("t:2", size=10, ext="mp3", source="s", via="v")
    age(fill.partial, 7200)  # running fills are never swept, however old
    stale_work = cache.work_dir()
    write_file(stale_work / "download.mp3.part", b"x")
    age(stale_work, 7200)
    fresh_work = cache.work_dir()
    busy_work = cache.work_dir()
    write_file(busy_work / "download.mp3.part", b"still being written")
    os.utime(busy_work, (time.time() - 7200, time.time() - 7200))

    assert await cache.gc() == 4

    assert not orphan.exists() and not stray.exists()
    assert not dead_partial.exists() and not stale_work.exists()
    assert kept.path.exists() and unrelated.exists() and young_partial.exists()
    assert fill.partial.exists() and fresh_work.exists() and busy_work.exists()
    await fill.abort("test over")


async def test_start_removes_leftovers_of_a_previous_run(
    db: Database, tmp_path: Path, clock: FakeClock
) -> None:
    root = tmp_path / "audio"
    first = await open_cache(db, root, clock)
    stored = await first.store(
        "t:1", stage(first, AUDIO / "tone.mp3"), ext="mp3", source="s", via="v"
    )
    await first.close()
    partial = write_file(root / ".partial" / "interrupted.mp3", b"half a song")
    old_work = root / ".work" / "w-old"
    write_file(old_work / "x.part", b"x")
    age(old_work, 7200)
    recent_work = root / ".work" / "w-recent"
    write_file(recent_work / "x.part", b"x")

    second = await open_cache(db, root, clock)
    try:
        assert not partial.exists()  # partial fills never survive a restart
        assert not old_work.exists() and recent_work.exists()
        assert stored.path.exists()
        assert second.stats()["files"] == 1 and second.stats()["links"] == 1
        assert second.stats()["bytes"] == stored.size
        source = await second.lookup("t:1")
        assert source is not None
    finally:
        await second.close()


# --------------------------------------------------------------------------------------
# Progressive fills
# --------------------------------------------------------------------------------------


async def test_fill_serves_bytes_while_they_are_written(cache: AudioCache, db: Database) -> None:
    data = (AUDIO / "tone.mp3").read_bytes()
    n = len(data)
    fill = await cache.begin_fill("youtube:p", size=n, ext="mp3", source="test:1", via="test")
    assert fill.partial.parent == cache.root / ".partial" and fill.partial.suffix == ".mp3"
    assert fill.partial.exists() and (fill.size, fill.written) == (n, 0)
    source = await cache.lookup("youtube:p")
    assert isinstance(source, FillAudioSource)
    assert (source.size, source.ext, source.mime) == (n, "mp3", "audio/mpeg")
    assert cache.stats()["active_fills"] == 1

    ranges = [(0, n - 1), (10, 999), (2000, 5000), (n - 100, n - 1), (0, 0)]
    readers = {r: asyncio.create_task(read_range(source, *r)) for r in ranges}
    await asyncio.sleep(0.05)
    assert not any(task.done() for task in readers.values())  # nothing written yet

    pos = 0
    while pos < 1500:
        await fill.write(data[pos : pos + 300])
        pos += 300
        await asyncio.sleep(0)
    # A range that ends early is complete long before the fill is.
    assert await asyncio.wait_for(readers[(10, 999)], 5) == data[10:1000]
    assert await asyncio.wait_for(readers[(0, 0)], 5) == data[:1]
    assert fill.written < n and fill.state == "filling"

    while pos < n:
        await fill.write(data[pos : pos + 300])
        pos += 300
        await asyncio.sleep(0)
    cached = await fill.finish()

    for (start, end), task in readers.items():
        assert await asyncio.wait_for(task, 5) == data[start : end + 1]
    assert cached.sha256 == digest(data) and cached.path.read_bytes() == data
    assert not fill.partial.exists()
    complete = await cache.lookup("youtube:p")
    assert isinstance(complete, FileAudioSource) and complete.path == cached.path
    assert (await link_rows(db))["youtube:p"]["via"] == "test"
    assert cache.stats()["active_fills"] == 0 and cache.stats()["files"] == 1


async def test_a_reader_parked_mid_range_survives_the_publish(raw_cache: AudioCache) -> None:
    data = junk(3 * CHUNK_SIZE + 1234, seed=7)
    fill = await raw_cache.begin_fill("t:1", size=len(data), ext="flac", source="s", via="v")
    source = await raw_cache.lookup("t:1")
    assert source is not None
    half = CHUNK_SIZE + 100
    await fill.write(data[:half])

    chunks = source.open_range(0, len(data) - 1)
    first = await anext(chunks)
    second = await anext(chunks)
    assert first + second == data[:half]
    # The reader is parked between chunks without holding the partial file open, so the
    # rename into the cache works even on Windows.
    await fill.write(data[half:])
    cached = await fill.finish()
    assert not fill.partial.exists() and cached.path.exists()

    rest = b"".join([chunk async for chunk in chunks])
    assert first + second + rest == data


async def test_many_readers_during_one_fill(raw_cache: AudioCache) -> None:
    data = junk(200_000, seed=3)
    n = len(data)
    fill = await raw_cache.begin_fill("t:1", size=n, ext="m4a", source="s", via="v")
    rng = random.Random(11)
    ranges = [tuple(sorted((rng.randrange(n), rng.randrange(n)))) for _ in range(30)]
    readers = []
    for start, end in ranges:
        source = await raw_cache.lookup("t:1")
        assert source is not None
        readers.append(asyncio.create_task(read_range(source, start, end)))

    for pos in range(0, n, 7_000):
        await fill.write(data[pos : pos + 7_000])
        await asyncio.sleep(0)
    await fill.finish()

    results = await asyncio.wait_for(asyncio.gather(*readers), 10)
    for (start, end), got in zip(ranges, results, strict=True):
        assert got == data[start : end + 1]


async def test_writing_past_the_size_aborts_the_fill(raw_cache: AudioCache) -> None:
    fill = await raw_cache.begin_fill("t:1", size=100, ext="mp3", source="s", via="v")
    source = await raw_cache.lookup("t:1")
    assert source is not None
    reader = asyncio.create_task(read_range(source))
    await fill.write(b"x" * 60)

    with pytest.raises(AcquisitionFailed, match="more than the promised 100 bytes"):
        await fill.write(b"y" * 50)

    assert fill.state == "failed"
    with pytest.raises(SourceChanged):
        await asyncio.wait_for(reader, 5)
    with pytest.raises(AcquisitionFailed):
        await fill.write(b"z")
    await raw_cache.wait_idle()
    assert not fill.partial.exists()
    assert await raw_cache.lookup("t:1") is None
    assert raw_cache.stats()["active_fills"] == 0


async def test_finishing_a_short_fill_fails(raw_cache: AudioCache, db: Database) -> None:
    fill = await raw_cache.begin_fill("t:1", size=100, ext="mp3", source="s", via="v")
    await fill.write(b"x" * 99)
    with pytest.raises(AcquisitionFailed, match="short fill: 99 of 100"):
        await fill.finish()
    assert fill.state == "failed" and not fill.partial.exists()
    assert await raw_cache.lookup("t:1") is None
    assert await manifest_rows(db) == []


async def test_abort_wakes_waiting_readers(raw_cache: AudioCache) -> None:
    fill = await raw_cache.begin_fill("t:1", size=1000, ext="mp3", source="s", via="v")
    source = await raw_cache.lookup("t:1")
    assert source is not None
    reader = asyncio.create_task(read_range(source, 500, 999))
    await fill.write(b"a" * 100)
    await asyncio.sleep(0.05)
    assert not reader.done()

    await fill.abort("upstream went away")

    with pytest.raises(SourceChanged, match="upstream went away"):
        await asyncio.wait_for(reader, 5)
    assert not fill.partial.exists()
    with pytest.raises(SourceChanged):
        await read_range(source)  # an existing source keeps refusing
    again = await raw_cache.begin_fill("t:1", size=1000, ext="mp3", source="s", via="v")
    await again.abort("test over")


async def test_one_fill_per_track_ref(raw_cache: AudioCache) -> None:
    fill = await raw_cache.begin_fill("t:1", size=4, ext="mp3", source="s", via="v")
    with pytest.raises(AcquisitionFailed, match="already filling"):
        await raw_cache.begin_fill("t:1", size=4, ext="mp3", source="s", via="v")
    other = await raw_cache.begin_fill("t:2", size=4, ext="mp3", source="s", via="v")
    assert raw_cache.stats()["active_fills"] == 2

    await fill.write(b"abcd")
    await fill.finish()
    refill = await raw_cache.begin_fill("t:1", size=4, ext="mp3", source="s", via="v")
    assert isinstance(await raw_cache.lookup("t:1"), FillAudioSource)  # the running fill
    await refill.abort("test over")
    await other.abort("test over")


async def test_begin_fill_validates_size_and_format(raw_cache: AudioCache) -> None:
    for size in (0, -1, MAX_FILE_SIZE + 1):
        with pytest.raises(NotAcquirable):
            await raw_cache.begin_fill("t:1", size=size, ext="mp3", source="s", via="v")
    with pytest.raises(NotAcquirable):
        await raw_cache.begin_fill("t:1", size=10, ext="opus", source="s", via="v")  # type: ignore[arg-type]
    assert raw_cache.stats()["active_fills"] == 0


async def test_a_fill_that_is_not_audio_is_refused(cache: AudioCache, db: Database) -> None:
    data = junk(5000)
    fill = await cache.begin_fill("t:1", size=len(data), ext="mp3", source="s", via="v")
    await fill.write(data)
    with pytest.raises(NotAcquirable, match="not a playable mp3 file"):
        await fill.finish()
    assert fill.state == "failed" and not fill.partial.exists()
    assert await manifest_rows(db) == []


async def test_an_abort_during_finish_wins_until_publishing(
    cache: AudioCache, db: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    data = (AUDIO / "tone.mp3").read_bytes()
    checking, go_on = asyncio.Event(), asyncio.Event()

    async def slow_verify(path: Path, ext: AudioExt) -> bool:
        checking.set()
        await go_on.wait()
        return True

    monkeypatch.setattr(cache, "verify", slow_verify)
    fill = await cache.begin_fill("t:1", size=len(data), ext="mp3", source="s", via="v")
    await fill.write(data)
    finishing = asyncio.create_task(fill.finish())
    await asyncio.wait_for(checking.wait(), 5)

    await fill.abort("upstream changed its mind")
    go_on.set()

    with pytest.raises(AcquisitionFailed, match="upstream changed its mind"):
        await asyncio.wait_for(finishing, 5)
    assert fill.state == "failed" and not fill.partial.exists()
    assert await manifest_rows(db) == [] and await link_rows(db) == {}
    assert await cache.lookup("t:1") is None


async def test_a_fragmented_m4a_fill_is_published(cache: AudioCache, mp4: dict[str, Path]) -> None:
    """The eager yt-dlp path streams YouTube's DASH audio as is; checking it at finish()
    must not throw away a complete download (and the readers still on it)."""
    data = variant(mp4, "dash.m4a").read_bytes()
    fill = await cache.begin_fill(
        "youtube:d", size=len(data), ext="m4a", source="ytdlp:d:140", via="ytdlp"
    )
    source = await cache.lookup("youtube:d")
    assert source is not None
    reader = asyncio.create_task(read_range(source))
    for pos in range(0, len(data), 1000):
        await fill.write(data[pos : pos + 1000])
        await asyncio.sleep(0)

    cached = await fill.finish()

    assert cached.path.read_bytes() == data
    assert await asyncio.wait_for(reader, 5) == data
    assert isinstance(await cache.lookup("youtube:d"), FileAudioSource)


async def test_a_fill_of_cached_content_is_deduplicated(cache: AudioCache, db: Database) -> None:
    data = (AUDIO / "tone.mp3").read_bytes()
    stored = await cache.store(
        "youtube:a", stage(cache, AUDIO / "tone.mp3"), ext="mp3", source="s", via="v"
    )
    fill = await cache.begin_fill("spotify:b", size=len(data), ext="mp3", source="t", via="w")
    await fill.write(data)

    cached = await fill.finish()

    assert (cached.sha256, cached.path) == (stored.sha256, stored.path)
    assert not fill.partial.exists()
    assert [p.name for p in stored.path.parent.iterdir()] == [stored.path.name]
    assert len(await manifest_rows(db)) == 1
    source = await cache.lookup("spotify:b")
    assert isinstance(source, FileAudioSource) and source.path == stored.path


async def test_progressive_locators_follow_the_fill(
    raw_cache: AudioCache, db: Database, clock: FakeClock
) -> None:
    data = junk(50_000, seed=5)
    fill = await raw_cache.begin_fill("t:1", size=len(data), ext="wav", source="s", via="v")
    source = await raw_cache.lookup("t:1")
    assert source is not None
    locator = json.loads(json.dumps(source.locator))

    during = await raw_cache.reopen(locator)  # a /download request while it fills
    assert isinstance(during, FillAudioSource)
    reader = asyncio.create_task(read_range(during))
    await fill.write(data)
    await fill.finish()
    assert await asyncio.wait_for(reader, 5) == data

    after = await raw_cache.reopen(locator)  # the complete file once published
    assert isinstance(after, FileAudioSource)
    assert await read_range(after) == data
    assert await raw_cache.reopen({**locator, "size": len(data) + 1}) is None

    restarted = await open_cache(db, raw_cache.root, clock, verify_audio=False)
    try:
        again = await restarted.reopen(locator)  # unknown fill id: the track's file
        assert isinstance(again, FileAudioSource)
        assert await read_range(again) == data
    finally:
        await restarted.close()

    failing = await raw_cache.begin_fill("t:2", size=10, ext="wav", source="s", via="v")
    failing_source = await raw_cache.lookup("t:2")
    assert failing_source is not None
    await failing.abort("gave up")
    assert await raw_cache.reopen(failing_source.locator) is None


async def test_gc_aborts_a_stalled_fill(db: Database, tmp_path: Path, clock: FakeClock) -> None:
    cache = await open_cache(
        db, tmp_path / "audio", clock, verify_audio=False, fill_stall_timeout_s=30
    )
    try:
        fill = await cache.begin_fill("t:1", size=100, ext="mp3", source="s", via="v")
        source = await cache.lookup("t:1")
        assert source is not None
        reader = asyncio.create_task(read_range(source))
        await fill.write(b"x" * 10)
        clock.advance(20)
        await cache.gc()
        assert fill.state == "filling"  # quiet, but not for long enough

        clock.advance(11)
        await cache.gc()
        assert fill.state == "failed"
        with pytest.raises(SourceChanged, match="stalled"):
            await asyncio.wait_for(reader, 5)
    finally:
        await cache.close()


async def test_close_aborts_running_fills(db: Database, tmp_path: Path, clock: FakeClock) -> None:
    cache = await open_cache(db, tmp_path / "audio", clock, verify_audio=False)
    fill = await cache.begin_fill("t:1", size=100, ext="mp3", source="s", via="v")
    source = await cache.lookup("t:1")
    assert source is not None
    reader = asyncio.create_task(read_range(source))
    await fill.write(b"x" * 10)

    await cache.close()

    with pytest.raises(SourceChanged, match="closing"):
        await asyncio.wait_for(reader, 5)
    assert not fill.partial.exists()


# --------------------------------------------------------------------------------------
# The cache resolver
# --------------------------------------------------------------------------------------


async def test_cache_resolver_serves_the_cache(cache: AudioCache, tmp_path: Path) -> None:
    api: AudioCacheAPI = cache  # the cache satisfies the shared protocol
    data = (AUDIO / "tone.mp3").read_bytes()
    await cache.store(
        "youtube:r1", stage(cache, AUDIO / "tone.mp3"), ext="mp3", source="s", via="v"
    )
    ctx = dataclasses.replace(
        make_resolver_context("cache", ResolveConfig(), tmp_path / "data"), audio_cache=api
    )
    resolver = AudioCacheResolver()
    await resolver.start(ctx)
    hit = track("youtube:r1")

    source = await resolver.resolve(hit)
    assert source is not None and source.size == len(data)
    reopened = await resolver.reopen(json.loads(json.dumps(source.locator)))
    assert reopened is not None and await read_range(reopened) == data
    assert await resolver.resolve(track("youtube:missing")) is None
    assert resolver.handles(hit)
    await resolver.prepare(hit)  # nothing to acquire
    await resolver.stop()


async def test_cache_resolver_without_a_cache_serves_nothing(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    ctx = make_resolver_context("cache", ResolveConfig(), tmp_path / "data")
    resolver = AudioCacheResolver()
    with caplog.at_level(logging.WARNING):
        await resolver.start(ctx)
        assert await resolver.resolve(track("youtube:r1")) is None
        assert await resolver.resolve(track("youtube:r2")) is None
        assert await resolver.reopen({"sha256": "0" * 64, "size": 1, "ext": "mp3"}) is None
    assert sum("no audio cache" in r.getMessage() for r in caplog.records) == 1


# --------------------------------------------------------------------------------------
# Readable file names (filenames.py), tags and the migration from the old layout
# --------------------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("artists", "title", "mix", "ref", "want"),
    [
        (
            ["K Motionz", "Emily Makis"],
            "High Note",
            "Extended Mix",
            "beatport:12345678",
            "K Motionz, Emily Makis - High Note (Extended Mix) [12345678].m4a",
        ),
        # Characters Windows refuses, control characters, trailing dots and spaces.
        (['AC/DC "Live"'], "What?: <Yes>|*\x07 ...", None, "youtube:abc", None),
        # A mix the title names already is not repeated.
        (["A"], "Song (Radio Edit)", "Radio Edit", "youtube:v", "A - Song (Radio Edit) [v].m4a"),
        # An id with a colon (Spotify URIs).
        ([], "CON", None, "spotify:track:1", "CON [track_1].m4a"),
    ],
)
def test_file_names_are_safe_on_windows_and_linux(
    artists: list[str], title: str, mix: str | None, ref: str, want: str | None
) -> None:
    name = filenames.file_name(artists, title, mix, ref, "m4a")
    if want is not None:
        assert name == want
    assert not any(c in name for c in r'<>:"/\|?*') and name.isprintable()
    stem = name.rsplit(".", 1)[0]
    assert stem == stem.rstrip(". ") and not name.startswith(" ")


def test_reserved_device_names_get_a_prefix() -> None:
    assert filenames.fit("", "NUL.m4a") == "_NUL.m4a"
    assert filenames.fit("", "com1.flac") == "_com1.flac"
    assert filenames.fit("", "[CON].m4a") == "[CON].m4a"


def test_long_names_are_cut_keeping_the_id() -> None:
    for text in ("x" * 400, "東京" * 200):  # characters, and UTF-8 bytes (Linux: 255)
        name = filenames.file_name([text], text, None, "youtube:dQw4w9WgXcQ", "m4a")
        assert name.endswith(" [dQw4w9WgXcQ].m4a")
        assert len(name) <= filenames.MAX_NAME_CHARS
        assert len(name.encode("utf-8")) <= filenames.MAX_NAME_BYTES


async def test_files_are_named_from_the_source_and_tagged(
    cache: AudioCache, tmp_path: Path
) -> None:
    meta = Track(
        provider="beatport", key="42", title="High Note", artists=["K Motionz"], mix="Extended Mix"
    )
    untagged = stage(cache, AUDIO / "tone.mp3")
    mutagen.File(os.fspath(untagged)).delete()  # the fixture's own tags
    cached = await cache.store("beatport:42", untagged, ext="mp3", source="t", via="t", meta=meta)
    assert cached.path == cache.root / "beatport" / "K Motionz - High Note (Extended Mix) [42].mp3"
    tags = mutagen.File(os.fspath(cached.path), easy=True)
    assert tags["title"] == ["High Note (Extended Mix)"] and tags["artist"] == ["K Motionz"]
    other = await cache.store(
        "spotify:x", stage(cache, AUDIO / "tone.ogg"), ext="ogg", source="t", via="t"
    )
    assert other.path.parent == cache.root / "other" and other.path.name == "[x].ogg"


async def test_the_old_layout_is_migrated_once_and_survives_an_interruption(
    db: Database, tmp_path: Path, clock: FakeClock
) -> None:
    root = tmp_path / "audio"
    meta = {
        "youtube:vid": Track(provider="youtube", key="vid", title="Tone", artists=["Ann"]),
    }

    async def describe(ref: str) -> Track | None:
        return meta.get(ref)

    # Two files in the content-addressed layout of earlier versions, with their rows.
    rows = []
    for ref, name in (("youtube:vid", "tone.mp3"), ("beatport:7", "tone.flac")):
        data = (AUDIO / name).read_bytes()
        sha = digest(data)
        ext = name.rsplit(".", 1)[1]
        write_file(root / sha[:2] / f"{sha}.{ext}", data)
        await db.execute(
            "INSERT INTO audio_manifest (sha256, track_ref, file, size, ext, source,"
            " acquired_at, last_used_at) VALUES (?, ?, ?, ?, ?, 's', 1, 5)",
            (sha, ref, f"{sha[:2]}/{sha}.{ext}", len(data), ext),
        )
        await db.execute(
            "INSERT INTO audio_links (track_ref, sha256, via, confidence, linked_at)"
            " VALUES (?, ?, 'x', 1.0, 1)",
            (ref, sha),
        )
        rows.append((ref, sha, ext, data))
    # An interrupted earlier run: the second row has its new name, its file not yet moved.
    _, sha_b, _, _ = rows[1]
    await db.execute(
        "UPDATE audio_manifest SET file = 'beatport/[7].flac' WHERE sha256 = ?", (sha_b,)
    )

    cache = AudioCache(db, root, clock, auto_gc=False, describe=describe)
    await cache.start()
    try:
        assert (root / "youtube" / "Ann - Tone [vid].mp3").read_bytes() == rows[0][3]
        assert (root / "beatport" / "[7].flac").read_bytes() == rows[1][3]
        assert not [p for p in root.iterdir() if len(p.name) == 2]  # empty shards gone
        for ref, _sha, _ext, data in rows:
            source = await cache.lookup(ref)
            assert source is not None and await read_range(source) == data
        stats = cache.stats()
        assert (stats["files"], stats["bytes"]) == (2, sum(len(r[3]) for r in rows))
        used = await db.fetchall("SELECT last_used_at FROM audio_manifest")
        assert all(r["last_used_at"] is not None for r in used)  # LRU kept
        assert await cache.gc() == 0  # nothing orphaned, nothing over the limit
    finally:
        await cache.close()
    again = AudioCache(db, root, clock, auto_gc=False, describe=describe)
    await again.start()  # idempotent
    try:
        assert await again._migrate_layout() == 0
        assert (root / "youtube" / "Ann - Tone [vid].mp3").is_file()
    finally:
        await again.close()
