"""Stream on load as an M4A (hub/resolve/mp4box.py, the M4A path of wavstream.py): the
box rebuild with its chunk offsets moved (checked by decoding), fragmented input, the size
bound and the abort when the audio does not fit, the trickle, the format choice and the
migration of earlier versions' streamed WAVs. Decoding needs ffmpeg on PATH."""

from __future__ import annotations

import asyncio
import hashlib
import shutil
import struct
import subprocess
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any

import pytest

from hub.core import testtracks
from hub.core.clock import SystemClock
from hub.core.models import Track
from hub.resolve import mp4box
from hub.resolve.audio_cache import AudioCache
from hub.resolve.base import SourceChanged, StreamHint
from hub.resolve.wavstream import (
    KV_NAMESPACE,
    StreamOnLoad,
    StreamSettings,
    migrate_stream_wavs,
)
from hub.storage.db import Database
from tests.conftest import AUDIO_FIXTURES
from tests.fakes import FakeClock
from tests.test_bridge import LOG
from tests.test_wavstream import FakeCache, never, read_all, wait_done

FFMPEG = shutil.which("ffmpeg")
needs_ffmpeg = pytest.mark.skipif(FFMPEG is None, reason="ffmpeg is not on PATH")
TONE = AUDIO_FIXTURES / "tone.m4a"  # 2 s AAC, moov after mdat
TONE_MS = 2000
AAC = StreamHint("aac", 128.0)


def yt(duration_ms: int = TONE_MS) -> Track:
    return Track(
        provider="youtube", key="vid1", title="Tone", artists=["A"], duration_ms=duration_ms
    )


def pcm_hash(path: Path) -> str:
    """The decoded audio, as ffmpeg plays it (edit list applied)."""
    out = subprocess.run(
        [FFMPEG or "ffmpeg", "-v", "error", "-i", str(path), "-f", "s16le", "-"],
        capture_output=True,
        check=True,
    ).stdout
    assert out
    return hashlib.sha256(out).hexdigest()


def make_fragmented(src: Path, out: Path) -> None:
    subprocess.run(
        [FFMPEG or "ffmpeg", "-v", "error", "-i", str(src), "-c", "copy",
         "-movflags", "frag_keyframe+empty_moov+default_base_moof", "-y", str(out)],
        check=True,
    )  # fmt: skip


def top_boxes(data: bytes) -> list[tuple[bytes, int]]:
    return [(b.kind, b.size) for b in mp4box.iter_boxes(data)]


# --------------------------------------------------------------------------------------
# The box rebuild
# --------------------------------------------------------------------------------------


def test_the_rebuild_moves_moov_first_and_every_chunk_offset(tmp_path: Path) -> None:
    original = mp4box.read_m4a(TONE)
    assert not original.fragmented and original.sound is not None
    assert original.sound.codec == "mp4a"
    out = tmp_path / "padded.m4a"
    layout = mp4box.write_padded(TONE, out, free_total=50_000, extra_tail=1_000)
    data = out.read_bytes()
    assert len(data) == layout.total
    assert top_boxes(data) == [
        (b"ftyp", 28),
        (b"free", 50_000),
        (b"moov", len(layout.moov)),
        (b"mdat", original.mdat_size + 8),
        (b"free", 1_000),
    ]
    rebuilt = mp4box.read_m4a(out)
    # The samples are byte for byte the original's, and every chunk offset points at the
    # same sample bytes as before.
    src = TONE.read_bytes()
    assert (
        data[rebuilt.mdat_offset : rebuilt.mdat_offset + rebuilt.mdat_size]
        == src[original.mdat_offset : original.mdat_offset + original.mdat_size]
    )
    delta = rebuilt.mdat_offset - original.mdat_offset
    for (low, high), (new_low, new_high) in zip(
        original.chunk_offsets, rebuilt.chunk_offsets, strict=True
    ):
        assert (new_low, new_high) == (low + delta, high + delta)
    # Same timeline: the edit list and the sample tables are kept.
    assert rebuilt.sound == original.sound
    elst = TONE.read_bytes().find(b"elst")
    assert elst > 0 and data.find(src[elst : elst + 24]) > 0


@needs_ffmpeg
def test_the_padded_file_decodes_to_the_same_audio(tmp_path: Path) -> None:
    out = tmp_path / "padded.m4a"
    mp4box.write_padded(TONE, out, free_total=400_000, extra_tail=123_456)
    assert pcm_hash(out) == pcm_hash(TONE)


@needs_ffmpeg
def test_fragmented_input_is_detected_and_remuxed_without_re_encoding(tmp_path: Path) -> None:
    frag = tmp_path / "frag.m4a"
    make_fragmented(TONE, frag)
    assert mp4box.is_fragmented(frag)
    with pytest.raises(mp4box.Mp4Error):
        mp4box.stream_moov(mp4box.read_m4a(frag), 0)
    plain = tmp_path / "plain.m4a"
    asyncio.run(mp4box.remux_faststart(FFMPEG or "", frag, plain, timeout_s=60))
    m4a = mp4box.read_m4a(plain)
    assert not m4a.fragmented
    assert [kind for kind, _ in top_boxes(plain.read_bytes())][:3] == [b"ftyp", b"moov", b"free"]
    padded = tmp_path / "padded.m4a"
    mp4box.write_padded(plain, padded, free_total=10_000)
    assert pcm_hash(padded) == pcm_hash(frag)


def test_the_size_bound_and_what_does_not_fit() -> None:
    bound = mp4box.size_bound(360_000, 130.0, margin=1.06, free_total=400_000, slack_s=2.0)
    audio = 362 * 130_000 / 8 * 1.06
    assert 400_000 + audio < bound < 400_000 + audio + 400_000  # plus the moov estimate
    m4a = mp4box.read_m4a(TONE)
    exact = mp4box.stream_layout(m4a, free_total=1_000)
    assert exact.tail == 0
    assert mp4box.stream_layout(m4a, free_total=1_000, total=exact.total + 8).tail == 8
    for total in (exact.total - 1, exact.total + 1, exact.total + 7):  # short; gaps of 1-7
        with pytest.raises(mp4box.DoesNotFit):
            mp4box.stream_layout(m4a, free_total=1_000, total=total)


# --------------------------------------------------------------------------------------
# The streamer
# --------------------------------------------------------------------------------------


def m4a_streamer(cache: Any, acquire: Any, clock: Any, **settings: Any) -> StreamOnLoad:
    return StreamOnLoad(
        settings=StreamSettings(**{"free_bytes": 30_000, **settings}),
        cache=cache,
        chain=None,
        clock=clock,
        log=LOG,
        acquire=acquire,
        ffmpeg=lambda: FFMPEG,
        hint=lambda _track: AAC,
    )


def test_the_format_follows_the_first_acquiring_resolver(tmp_path: Path) -> None:
    hints: dict[str, StreamHint | None] = {"youtube": AAC, "beatport": StreamHint("flac")}

    def streamer(mode: str) -> StreamOnLoad:
        return StreamOnLoad(
            settings=StreamSettings(stream_format=mode),  # type: ignore[arg-type]
            cache=FakeCache(tmp_path, FakeClock()),
            chain=None,
            clock=FakeClock(),
            log=LOG,
            hint=lambda t: hints.get(t.provider),
        )

    youtube, flac = yt(), yt().model_copy(update={"provider": "beatport"})
    unknown = yt().model_copy(update={"provider": "spotify"})
    auto = streamer("auto")
    assert auto.format_for(youtube) == ("m4a", 128.0)
    assert auto.format_for(flac) == ("wav", None)  # FLAC: the WAV fallback
    assert auto.format_for(unknown) == ("wav", None)  # unknown: today's behaviour
    assert streamer("wav").format_for(youtube) == ("wav", None)
    assert streamer("m4a").format_for(unknown) == ("m4a", 320.0)


async def test_the_free_box_trickles_above_1000_bytes_every_10_s(tmp_path: Path) -> None:
    clock = FakeClock()
    cache = FakeCache(tmp_path / "cache", clock)
    notes: list[str | None] = []

    async def listener(_t: Track, note: str | None) -> None:
        notes.append(note)

    streamer = m4a_streamer(cache, never, clock, free_bytes=60_008)
    streamer.set_listener(listener)
    hit = await streamer.start(yt())
    assert hit is not None
    await wait_done(streamer)
    fill = cache.fills[0]
    assert fill.size == mp4box.size_bound(
        TONE_MS, 128.0, margin=1.06, free_total=60_008, slack_s=2.0
    )
    log = fill.log
    assert bytes(fill.data[:36]) == mp4box.FTYP + struct.pack(">I4s", 60_008, b"free")
    assert log[0][1] == 36  # ftyp and the free box's header at once
    started, end = log[0][0], log[-1][0]
    assert end - started == pytest.approx(60_000 / 1_500, abs=0.5)
    t = started
    while t + 10 <= end:
        before = max((n for when, n in log if when <= t), default=0)
        after = max(n for when, n in log if when <= t + 10)
        assert after - before >= 10 * 1_200, (t, after - before)
        t += 0.25
    assert fill.aborted is not None and "raise free_bytes" in fill.aborted
    assert not fill.finished and notes and notes[0] is not None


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


def storing_acquire(audio: AudioCache, src: Path, calls: list[str]) -> Any:
    """The chain's job as stream on load sees it: the original lands in the cache."""

    async def acquire(t: Track) -> tuple[Path, bool]:
        calls.append(t.ref)
        await asyncio.sleep(0.3)
        work = audio.work_dir() / src.name
        shutil.copyfile(src, work)
        cached = await audio.store(t.ref, work, ext="m4a", source="test", via="ytdlp")
        return cached.path, False

    return acquire


@needs_ffmpeg
async def test_the_first_load_is_the_padded_m4a_and_later_loads_the_original(
    tmp_path: Path, audio: AudioCache
) -> None:
    calls: list[str] = []
    streamer = m4a_streamer(audio, storing_acquire(audio, TONE, calls), SystemClock())
    t = yt()
    hit = await streamer.start(t)
    assert hit is not None and hit[1].ext == "m4a"
    data = await read_all(hit[1])
    await wait_done(streamer)
    assert calls == [t.ref] and len(data) == hit[1].size
    kinds = [kind for kind, _ in top_boxes(data)]
    assert kinds == [b"ftyp", b"free", b"moov", b"mdat", b"free"]
    streamed = tmp_path / "streamed.m4a"
    streamed.write_bytes(data)
    stored = await audio.info(t.ref)
    assert stored is not None and stored.ext == "m4a"  # only the original is stored
    assert pcm_hash(streamed) == pcm_hash(stored.path) == pcm_hash(TONE)
    rows = await audio._db.fetchall("SELECT ext FROM audio_manifest")
    assert [r["ext"] for r in rows] == ["m4a"]
    assert await streamer.existing(t) is None


@needs_ffmpeg
async def test_audio_that_does_not_fit_aborts_and_keeps_the_download(
    tmp_path: Path, audio: AudioCache
) -> None:
    # 20 s at 128 kbps against an announced 16 kbps: it cannot fit.
    big = tmp_path / "big.m4a"
    await asyncio.to_thread(testtracks.encode_tone_m4a, FFMPEG or "", big, seconds=20)
    streamer = StreamOnLoad(
        settings=StreamSettings(free_bytes=30_000, margin=1.0),
        cache=audio,
        chain=None,
        clock=SystemClock(),
        log=LOG,
        acquire=storing_acquire(audio, big, []),
        hint=lambda _t: StreamHint("aac", 16.0),
    )
    t = yt(20_000)
    hit = await streamer.start(t)
    assert hit is not None
    with pytest.raises(SourceChanged):
        await read_all(hit[1])
    await wait_done(streamer)
    assert await audio.info(t.ref) is not None  # kept: the next load plays it


@needs_ffmpeg
async def test_a_fragmented_original_is_remuxed_and_kept_that_way(
    tmp_path: Path, audio: AudioCache
) -> None:
    frag = tmp_path / "frag.m4a"
    await asyncio.to_thread(make_fragmented, TONE, frag)
    streamer = m4a_streamer(audio, storing_acquire(audio, frag, []), SystemClock())
    t = yt()
    hit = await streamer.start(t)
    assert hit is not None
    data = await read_all(hit[1])
    await wait_done(streamer)
    stored = await audio.info(t.ref)
    assert stored is not None and not mp4box.is_fragmented(stored.path)
    streamed = tmp_path / "streamed.m4a"
    streamed.write_bytes(data)
    assert pcm_hash(streamed) == pcm_hash(stored.path)


# --------------------------------------------------------------------------------------
# Earlier versions' streamed WAVs
# --------------------------------------------------------------------------------------


async def test_streamed_wavs_give_way_to_their_original(
    tmp_path: Path, db: Database, audio: AudioCache
) -> None:
    def staged(name: str) -> Path:
        path = audio.work_dir() / name
        shutil.copyfile(AUDIO_FIXTURES / name, path)
        return path

    # "youtube:a": original and streamed WAV stored; "youtube:b": only its WAV.
    original = await audio.store(
        "youtube:a", staged("tone.m4a"), ext="m4a", source="x", via="ytdlp"
    )
    wav_a = await audio.store(
        "youtube:a", staged("tone.wav"), ext="wav", source="wavstream", via="wavstream"
    )
    await audio.store(
        "youtube:b", staged("tone.wav"), ext="wav", source="wavstream", via="wavstream"
    )
    for ref in ("youtube:a", "youtube:b"):
        await db.kv_set(KV_NAMESPACE, ref, {"size": 1})

    assert await migrate_stream_wavs(db, audio, LOG) == (1, 1)
    now_a = await audio.info("youtube:a")
    assert now_a is not None and now_a.sha256 == original.sha256
    assert not wav_a.path.exists() or (await audio.info("youtube:b")) is not None
    now_b = await audio.info("youtube:b")
    assert now_b is not None and now_b.ext == "wav"  # kept until evicted
    assert await db.fetchval("SELECT count(*) FROM kv WHERE namespace = ?", (KV_NAMESPACE,)) == 0
    assert await migrate_stream_wavs(db, audio, LOG) == (0, 0)  # idempotent
