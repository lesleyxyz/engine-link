"""Stream on load (hub/resolve/wavstream.py), WAV format: the layout, the trickle,
trimming and padding at the end only, aborts, and the whole flow through the bridge with
a real ffmpeg decode (skipped without ffmpeg on PATH). The M4A format is in
tests/test_m4astream.py."""

from __future__ import annotations

import asyncio
import io
import shutil
import struct
import wave
from collections.abc import AsyncIterator, Awaitable, Callable
from pathlib import Path
from typing import Any

import httpx
import pytest

from hub.core.clock import SystemClock
from hub.core.models import Track
from hub.main import cli
from hub.resolve.audio_cache import AudioCache
from hub.resolve.base import MAX_FILE_SIZE, AcquisitionFailed, SourceChanged
from hub.resolve.chain import ResolverChain
from hub.resolve.wavstream import (
    FRAME_BYTES,
    UINT32_MAX,
    StreamOnLoad,
    StreamSettings,
    decode_to_pcm,
    fitted_pcm,
    frames_for,
    length_difference_s,
    tone_wav,
    trickle_due,
    wav_layout,
)
from hub.storage.db import Database
from tests.conftest import AUDIO_FIXTURES
from tests.fakes import FakeClock
from tests.test_bridge import (
    LOG,
    MEDIA_PATH_RE,
    AcquiringResolver,
    Stack,
    World,
    bridged,
    catalogue,
    music_dir,
    playlist,
    providers_for,
    ref_of,
)

FFMPEG = shutil.which("ffmpeg")
needs_ffmpeg = pytest.mark.skipif(FFMPEG is None, reason="ffmpeg is not on PATH")
TONE_MS = 2064  # tests/fixtures/audio/tone.mp3


def track(duration_ms: int | None = TONE_MS, key: str = "vid1") -> Track:
    return Track(provider="youtube", key=key, title="Tone", artists=["A"], duration_ms=duration_ms)


def parse_wav(data: bytes) -> wave.Wave_read:
    return wave.open(io.BytesIO(data), "rb")


# --------------------------------------------------------------------------------------
# Layout and size math
# --------------------------------------------------------------------------------------


def test_frames_round_half_up() -> None:
    assert frames_for(1000) == 44_100
    assert frames_for(1) == 44  # 44.1
    assert frames_for(5) == 221  # 220.5 -> 221
    assert frames_for(398_000) == 17_551_800


@pytest.mark.parametrize("chunk", ["JUNK", "LIST"])
def test_layout_headers_and_sizes(chunk: Any) -> None:
    layout = wav_layout(2000, 1001, chunk)
    assert layout.pad_bytes == 1002  # word aligned
    assert layout.data_size == 88_200 * FRAME_BYTES
    head = layout.head
    riff, riff_size, wave_id = struct.unpack("<4sI4s", head[:12])
    assert (riff, wave_id) == (b"RIFF", b"WAVE")
    assert riff_size == layout.total - 8
    assert head[12:16] == b"fmt "
    fmt = struct.unpack("<IHHIIHH", head[16:36])
    assert fmt == (16, 1, 2, 44_100, 176_400, 4, 16)
    if chunk == "JUNK":
        assert struct.unpack("<4sI", head[36:]) == (b"JUNK", 1002)
    else:
        assert struct.unpack("<4sI4s4sI", head[36:]) == (b"LIST", 1014, b"INFO", b"ICMT", 1002)
    assert layout.data_header == struct.pack("<4sI", b"data", layout.data_size)
    assert layout.total == len(head) + 1002 + 8 + layout.data_size
    assert layout.data_offset == layout.total - layout.data_size
    # Python's own reader walks past the padding to fmt and data.
    whole = head + bytes(layout.pad_bytes) + layout.data_header + bytes(layout.data_size)
    with parse_wav(whole) as w:
        assert (w.getnchannels(), w.getsampwidth(), w.getframerate()) == (2, 2, 44_100)
        assert w.getnframes() == 88_200


def test_layout_limits() -> None:
    # The longest track a 250,000,000-byte file holds is about 23.6 minutes.
    assert wav_layout(23 * 60_000, 400_000).total <= MAX_FILE_SIZE
    assert wav_layout(24 * 60_000, 400_000).total > MAX_FILE_SIZE
    # The RIFF size is a uint32: about 6.76 hours fit, 7 do not.
    big = wav_layout(6 * 3_600_000, 400_000)
    assert UINT32_MAX >= big.total > 2**31
    assert struct.unpack("<I", big.head[4:8])[0] == big.total - 8
    with pytest.raises(ValueError):
        wav_layout(7 * 3_600_000, 400_000)
    with pytest.raises(ValueError):
        wav_layout(0, 400_000)


def test_tone_wav_for_the_hardware_test(tmp_path: Path) -> None:
    for chunk in ("JUNK", "LIST"):
        data = tone_wav(1.5, junk_bytes=5000, junk_chunk=chunk)  # type: ignore[arg-type]
        assert data[36:40] == chunk.encode()
        with parse_wav(data) as w:
            assert w.getnframes() == frames_for(1500)
            frames = w.readframes(10)
        assert frames[:4] == b"\0\0\0\0" and frames[4:8] != b"\0\0\0\0"  # a sine from 0
    out = tmp_path / "t.wav"
    assert cli(["test-wav", str(out), "--seconds", "2", "--junk-bytes", "1000"]) == 0
    with parse_wav(out.read_bytes()) as w:
        assert w.getnframes() == 88_200
    assert cli(["test-wav", str(out), "--chunk", "LIST", "--seconds", "1"]) == 0
    assert out.read_bytes()[36:40] == b"LIST"


# --------------------------------------------------------------------------------------
# Trim and pad: at the end only
# --------------------------------------------------------------------------------------


def pcm_ramp(frames: int) -> bytes:
    return b"".join(struct.pack("<hh", i % 30_000 + 1, -(i % 30_000) - 1) for i in range(frames))


def test_longer_audio_is_trimmed_at_the_end(tmp_path: Path) -> None:
    pcm = tmp_path / "a.pcm"
    pcm.write_bytes(pcm_ramp(1000))
    out = b"".join(fitted_pcm(pcm, 600 * FRAME_BYTES, chunk=333))
    assert out == pcm.read_bytes()[: 600 * FRAME_BYTES]  # sample 0 is the source's
    assert length_difference_s(1000 * FRAME_BYTES, 600 * FRAME_BYTES) == pytest.approx(400 / 44_100)


def test_shorter_audio_is_padded_at_the_end(tmp_path: Path) -> None:
    pcm = tmp_path / "a.pcm"
    pcm.write_bytes(pcm_ramp(500))
    out = b"".join(fitted_pcm(pcm, 800 * FRAME_BYTES, chunk=333))
    assert len(out) == 800 * FRAME_BYTES
    assert out[: 500 * FRAME_BYTES] == pcm.read_bytes()
    assert out[500 * FRAME_BYTES :] == bytes(300 * FRAME_BYTES)
    assert length_difference_s(500 * FRAME_BYTES, 800 * FRAME_BYTES) < 0


# --------------------------------------------------------------------------------------
# The streamer with fakes
# --------------------------------------------------------------------------------------


class FakeFill:
    def __init__(self, clock: FakeClock, ref: str, size: int) -> None:
        self.clock = clock
        self.fill_id = f"fill-{ref}"
        self.track_ref = ref
        self.ext = "wav"
        self._size = size
        self.data = bytearray()
        self.log: list[tuple[float, int]] = []  # (monotonic, bytes written so far)
        self.finished = False
        self.aborted: str | None = None

    @property
    def size(self) -> int:
        return self._size

    @property
    def written(self) -> int:
        return len(self.data)

    async def write(self, chunk: bytes) -> None:
        if self.aborted is not None:
            raise AcquisitionFailed("aborted")
        assert len(self.data) + len(chunk) <= self._size
        self.data += chunk
        self.log.append((self.clock.monotonic(), len(self.data)))

    async def finish(self) -> Any:
        assert len(self.data) == self._size
        self.finished = True

        class Done:
            sha256 = "0" * 64

        return Done()

    async def abort(self, reason: str) -> None:
        self.aborted = reason


class FakeCache:
    max_file_size = MAX_FILE_SIZE

    def __init__(self, root: Path, clock: FakeClock) -> None:
        self.root = root
        self.clock = clock
        self.fills: list[FakeFill] = []

    def work_dir(self) -> Path:
        path = self.root / f"w-{len(list(self.root.glob('w-*')))}"
        path.mkdir(parents=True)
        return path

    async def lookup(self, track_ref: str) -> Any:
        return None

    async def begin_fill(self, track_ref: str, *, size: int, **_: Any) -> FakeFill:
        fill = FakeFill(self.clock, track_ref, size)
        self.fills.append(fill)
        return fill

    async def reopen(self, locator: dict[str, Any]) -> Any:
        return None


def fake_streamer(
    tmp_path: Path,
    acquire: Callable[[Track], Awaitable[tuple[Path, bool]]],
    *,
    junk_bytes: int = 30_000,
    rate: int = 1_500,
) -> tuple[StreamOnLoad, FakeCache, None, FakeClock, list[str | None]]:
    clock = FakeClock()
    cache = FakeCache(tmp_path / "cache", clock)
    notes: list[str | None] = []
    streamer = StreamOnLoad(
        settings=StreamSettings(junk_bytes=junk_bytes, trickle_bytes_per_s=rate),
        cache=cache,
        chain=None,
        clock=clock,
        log=LOG,
        acquire=acquire,
        ffmpeg=lambda: FFMPEG or "ffmpeg",
    )

    async def listener(_track: Track, note: str | None) -> None:
        notes.append(note)

    streamer.set_listener(listener)
    return streamer, cache, None, clock, notes


async def wait_done(streamer: StreamOnLoad) -> None:
    for _ in range(2000):
        if not streamer.stats()["active_streams"]:
            break
        await asyncio.sleep(0.01)
    await asyncio.gather(*list(streamer._tasks), return_exceptions=True)


async def never(_track: Track) -> tuple[Path, bool]:
    await asyncio.Event().wait()
    raise AssertionError


async def test_the_trickle_keeps_every_10_s_window_above_1000_bytes(tmp_path: Path) -> None:
    streamer, cache, _kv, _clock, notes = fake_streamer(tmp_path, never, junk_bytes=60_000)
    hit = await streamer.start(track())
    assert hit is not None and hit[0] == "wavstream"
    assert hit[1].size == wav_layout(TONE_MS, 60_000).total
    await wait_done(streamer)
    fill = cache.fills[0]
    log = fill.log
    started = log[0][0]
    # The headers go out at once.
    assert log[0][1] == len(wav_layout(TONE_MS, 60_000).head)
    end = log[-1][0]
    assert end - started == pytest.approx(60_000 / 1_500, abs=0.5)  # the budget
    t = started
    while t + 10 <= end:
        before = max((n for when, n in log if when <= t), default=0)
        after = max(n for when, n in log if when <= t + 10)
        assert after - before >= 10 * 1_200, (t, after - before)
        t += 0.25
    # Then it gave up: aborted, never finished, never the whole size.
    assert fill.aborted is not None and "not ready within 40 s" in fill.aborted
    assert not fill.finished and fill.written < fill.size
    assert notes and notes[0] is not None and "not ready" in notes[0]


def test_trickle_due() -> None:
    assert trickle_due(0, 1500, 10_000) == 0
    assert trickle_due(1.0, 1500, 10_000) == 1500
    assert trickle_due(100.0, 1500, 10_000) == 10_000


async def test_a_failed_acquisition_aborts_without_a_complete_body(tmp_path: Path) -> None:
    async def failing(_track: Track) -> tuple[Path, bool]:
        await asyncio.sleep(0)
        raise AcquisitionFailed("beatportdl: not on your plan")

    streamer, cache, _kv, _clock, notes = fake_streamer(tmp_path, failing)
    assert await streamer.start(track()) is not None
    await wait_done(streamer)
    fill = cache.fills[0]
    assert fill.aborted == "beatportdl: not on your plan"
    assert not fill.finished and fill.written < fill.size
    assert notes == ["beatportdl: not on your plan"]


async def test_tracks_without_a_duration_keep_todays_behaviour(tmp_path: Path) -> None:
    streamer, cache, *_ = fake_streamer(tmp_path, never)
    assert await streamer.start(track(duration_ms=None)) is None
    assert await streamer.start(track(duration_ms=0)) is None
    off = StreamOnLoad(
        settings=StreamSettings(enabled=False),
        cache=cache,
        chain=None,
        clock=FakeClock(),
        log=LOG,
        acquire=never,
    )
    assert await off.start(track()) is None
    no_ffmpeg = StreamOnLoad(
        settings=StreamSettings(),
        cache=cache,
        chain=None,
        clock=FakeClock(),
        log=LOG,
        acquire=never,
        ffmpeg=lambda: None,
    )
    assert await no_ffmpeg.start(track()) is None
    # Too long for one file (over 250,000,000 bytes as WAV).
    assert await streamer.start(track(duration_ms=30 * 60_000)) is None
    assert cache.fills == []


# --------------------------------------------------------------------------------------
# The real audio cache and ffmpeg
# --------------------------------------------------------------------------------------


@pytest.fixture
async def db(tmp_path: Path) -> AsyncIterator[Database]:
    database = Database(tmp_path / "hub.sqlite3")
    await database.open()
    try:
        yield database
    finally:
        await database.close()


@pytest.fixture
async def audio(db: Database, tmp_path: Path) -> AsyncIterator[AudioCache]:
    cache = AudioCache(db, tmp_path / "audio", SystemClock(), auto_gc=False)
    await cache.start()
    try:
        yield cache
    finally:
        await cache.close()


def copying_acquire(tmp_path: Path, calls: list[str]) -> Callable[[Track], Awaitable[Any]]:
    async def acquire(t: Track) -> tuple[Path, bool]:
        calls.append(t.ref)
        await asyncio.sleep(0.3)
        target = tmp_path / f"acq-{len(calls)}.mp3"
        shutil.copyfile(AUDIO_FIXTURES / "tone.mp3", target)
        return target, True

    return acquire


def real_streamer(
    audio: AudioCache, db: Database, acquire: Any, **settings: Any
) -> tuple[StreamOnLoad, list[str | None]]:
    notes: list[str | None] = []
    streamer = StreamOnLoad(
        settings=StreamSettings(**{"junk_bytes": 30_000, **settings}),
        cache=audio,
        chain=None,
        clock=SystemClock(),
        log=LOG,
        acquire=acquire,
    )

    async def listener(_track: Track, note: str | None) -> None:
        notes.append(note)

    streamer.set_listener(listener)
    return streamer, notes


async def read_all(source: Any) -> bytes:
    return b"".join([chunk async for chunk in source.open_range(0, source.size - 1)])


@needs_ffmpeg
@pytest.mark.parametrize("chunk", ["JUNK", "LIST"])
async def test_the_wav_is_streamed_kept_and_served_again(
    tmp_path: Path, db: Database, audio: AudioCache, chunk: str
) -> None:
    calls: list[str] = []
    streamer, notes = real_streamer(audio, db, copying_acquire(tmp_path, calls), junk_chunk=chunk)
    t = track()
    hit = await streamer.start(t)
    assert hit is not None
    layout = wav_layout(TONE_MS, 30_000, chunk)  # type: ignore[arg-type]
    assert hit[1].size == layout.total and hit[1].ext == "wav"
    # A second GetTrack during the stream gets the same fill.
    again = await streamer.existing(t)
    assert again is not None and again[1].locator == hit[1].locator
    data = await read_all(hit[1])
    await wait_done(streamer)
    assert notes == [None] and calls == [t.ref]
    assert len(data) == layout.total
    assert data[: len(layout.head)] == layout.head
    with parse_wav(data) as w:
        assert w.getnframes() == frames_for(TONE_MS)
        frames = w.readframes(w.getnframes())
    # Sample 0 is the decoded source's sample 0.
    reference = tmp_path / "ref.pcm"
    decoded = await decode_to_pcm(
        FFMPEG or "", AUDIO_FIXTURES / "tone.mp3", reference, timeout_s=60
    )
    keep = min(decoded, len(frames))
    assert frames[:keep] == reference.read_bytes()[:keep]
    assert frames[keep:] == bytes(len(frames) - keep)
    # Kept in the cache and linked to the track, like any acquired file: the cache
    # resolver serves the same bytes while it is cached.
    assert await streamer.existing(t) is None  # no stream runs any more
    served = await audio.lookup(t.ref)
    assert served is not None and served.ext == "wav"
    assert served.size == layout.total and await read_all(served) == data
    # Also after a restart, through the token's locator.
    fresh, _ = real_streamer(audio, db, copying_acquire(tmp_path, calls))
    reopened = await fresh.reopen(hit[1].locator)
    assert reopened is not None and await read_all(reopened) == data
    assert calls == [t.ref]


@needs_ffmpeg
async def test_the_wrong_length_aborts(tmp_path: Path, db: Database, audio: AudioCache) -> None:
    streamer, notes = real_streamer(audio, db, copying_acquire(tmp_path, []))
    t = track(duration_ms=10_000)  # the tone is 2 s: the wrong recording
    hit = await streamer.start(t)
    assert hit is not None
    with pytest.raises(SourceChanged):
        await read_all(hit[1])
    await wait_done(streamer)
    assert notes and notes[0] is not None and "wrong recording" in notes[0]
    assert await audio.lookup(t.ref) is None


# --------------------------------------------------------------------------------------
# Through the bridge, with the resolver chain
# --------------------------------------------------------------------------------------

TONE_YT = Track(
    provider="youtube", key="tone0000001", title="Tone Video", artists=["U"], duration_ms=TONE_MS
)


def tone_providers(tmp_path: Path) -> dict[str, Any]:
    providers = providers_for(music_dir(tmp_path))
    providers["youtube"] = catalogue(
        "youtube",
        "YouTube",
        "YT",
        roots=[playlist("youtube", "pl:mix", "Mix", 1)],
        lists={"pl:mix": [TONE_YT]},
    )
    return providers


def stream_factory(
    tmp_path: Path,
) -> Callable[[Stack, ResolverChain], Awaitable[tuple[Any, Callable[[], Awaitable[None]]]]]:
    async def make(stack: Stack, chain: ResolverChain) -> tuple[Any, Any]:
        cache = AudioCache(stack.db, tmp_path / "audio", SystemClock(), auto_gc=False)
        await cache.start()
        streamer = StreamOnLoad(
            settings=StreamSettings(junk_bytes=30_000),
            cache=cache,
            chain=chain,
            clock=SystemClock(),
            log=LOG,
        )

        async def close() -> None:
            await streamer.close()
            await cache.close()

        return streamer, close

    return make


async def acquirer(world: World) -> AcquiringResolver:
    resolver = dict(world.chain._resolvers)["acquire"]
    assert isinstance(resolver, AcquiringResolver)
    return resolver


@needs_ffmpeg
async def test_first_get_track_streams_through_the_bridge(tmp_path: Path) -> None:
    async with bridged(
        tmp_path, providers=tone_providers(tmp_path), streamer=stream_factory(tmp_path)
    ) as world:
        yt = (await world.listed(await world.node_id("youtube/pl:mix")))[0]
        ref = await ref_of(world, yt["number"])
        first = await world.track(yt["number"], "get_track")
        media = first["media"]
        assert media is not None  # the first load works
        match = MEDIA_PATH_RE.fullmatch(media["path"])
        assert match is not None and match.group(2) == "wav"
        assert media["size"] == wav_layout(TONE_MS, 30_000).total
        entry = await world.wanted.get(ref)
        assert entry is not None  # on Wanted while it is acquired
        resp = await world.media(match.group(1), timeout=60)
        assert resp.status_code == 200 and len(resp.content) == media["size"]
        with parse_wav(resp.content) as w:
            assert w.getnframes() == frames_for(TONE_MS)
        await world.chain.drain(5.0)
        assert (await acquirer(world)).prepared == [ref]  # acquired once
        entry = await world.wanted.get(ref)
        assert entry is not None and entry.status == "resolved"
        # The second load is a plain one: no stream runs any more, and the "always that
        # WAV" rule is gone (the resolver's MP3 or the kept WAV, whichever the chain finds
        # first), served whole at its exact size.
        assert (
            await world.stack.db.fetchval("SELECT count(*) FROM kv WHERE namespace = 'wavstream'")
            == 0
        )
        second = await world.track(yt["number"], "get_track")
        match2 = MEDIA_PATH_RE.fullmatch(second["media"]["path"])
        assert match2 is not None and match2.group(2) in ("wav", "mp3")
        again = await world.media(match2.group(1), timeout=60)
        assert len(again.content) == second["media"]["size"]


@needs_ffmpeg
async def test_a_failed_stream_breaks_the_download_and_stays_wanted(tmp_path: Path) -> None:
    async with bridged(
        tmp_path, providers=tone_providers(tmp_path), streamer=stream_factory(tmp_path)
    ) as world:
        yt = (await world.listed(await world.node_id("youtube/pl:mix")))[0]
        ref = await ref_of(world, yt["number"])
        (await acquirer(world)).refuse.add(ref)
        first = await world.track(yt["number"], "get_track")
        media = first["media"]
        assert media is not None
        match = MEDIA_PATH_RE.fullmatch(media["path"])
        assert match is not None
        with pytest.raises(httpx.HTTPError):
            await world.media(match.group(1), timeout=60)
        for _ in range(100):
            entry = await world.wanted.get(ref)
            if entry is not None and entry.status == "failed":
                break
            await asyncio.sleep(0.05)
        assert entry is not None and entry.status == "failed" and entry.note


async def test_acquire_now_never_runs_a_track_twice(tmp_path: Path) -> None:
    async with bridged(tmp_path, providers=tone_providers(tmp_path)) as world:
        yt = (await world.listed(await world.node_id("youtube/pl:mix")))[0]
        ref = await ref_of(world, yt["number"])
        t = await world.catalog.get(ref)
        assert t is not None
        assert world.chain.can_acquire(t)
        assert world.chain.enqueue_prepare(t)  # queued for the background loop
        outcomes = await asyncio.gather(world.chain.acquire_now(t), world.chain.acquire_now(t))
        await world.chain.drain(5.0)
        assert [o.status for o in outcomes] == ["resolved", "resolved"]
        prepared = (await acquirer(world)).prepared
        assert prepared == [ref]  # the worker found it resolved; nothing ran twice
