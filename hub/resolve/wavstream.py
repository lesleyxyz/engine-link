"""Stream on load: the first GetTrack of a track without audio plays it.

A track whose audio is not acquired yet but whose length is known (``duration_ms``) is
answered at once with a file whose size is fixed in advance, and the player's download
(one GET for the whole file, no Range requests) is kept alive while the resolver chain
acquires the audio. The SC LIVE 4 downloads with libcurl and gives up when fewer than
1,000 bytes/s arrive for 10 s (waiting for the first byte included), but survives a slow,
steady transfer indefinitely; the padding trickles at ``trickle_bytes_per_s`` (1,500).
Exactly the announced number of bytes is ever sent, or the connection is aborted.

The format follows what the first resolver that would acquire the track delivers
(``ResolverChain.stream_hint``, ``stream_format``):

- **M4A** for AAC sources (YouTube's itag 140, Beatport's ``high``/``medium``), with no
  WAV at all (``mp4box.py``): ``ftyp`` and a top-level ``free`` box of ``free_bytes`` go
  out at once and the box's zeros trickle while the audio downloads. Once the original
  M4A is there (remuxed with ``ffmpeg -c copy -movflags +faststart`` first when it is
  fragmented; that remux is what the cache keeps then), the rest of the free box goes out
  at full speed, then its ``moov`` with every chunk offset moved, its ``mdat`` byte for
  byte and a trailing ``free`` box filling exactly to the announced size. The samples and
  the edit list are the stored original's, so this load and every later one (which serves
  the stored file at its exact size) share one timeline. The announced size is an upper
  bound: the length plus ``max_length_diff_s`` at the source's highest bitrate, times
  ``stream_margin``, plus a moov estimate and the fixed boxes. Audio that needs more aborts
  the stream (the download is kept: the next load plays it). The stream itself is never
  stored (a transient cache fill).
- **WAV** for anything else (FLAC or MP3 from beatportdl or ``command``, an unknown
  source; ``stream_format = "wav"`` for every track): today's layout

  ``RIFF`` | ``fmt `` (PCM s16le, 44,100 Hz, stereo) | padding chunk | ``data``

  The headers and the padding chunk's header go out at once; then the padding (zeros)
  trickles. It is a ``JUNK`` chunk, which every RIFF reader must skip; ``junk_chunk =
  "LIST"`` uses a ``LIST``/``INFO`` chunk with one ``ICMT`` comment of zeros instead. Once
  the audio is there, ffmpeg decodes it to s16le, 44,100 Hz, stereo; the rest of the
  padding and the ``data`` chunk then go out at full speed. ``data`` holds exactly
  ``round(duration_ms * 44.1)`` frames. Sample 0 is always the source's sample 0 (cue
  points stay valid): longer audio is trimmed at the end, shorter audio padded with
  silence at the end. The WAV is kept in the audio cache and linked to the track.

A length difference over ``max_length_diff_s`` means the wrong recording was matched: the
stream is aborted. So is acquisition failing, or the padding running out first (the time
budget is the padding divided by ``trickle_bytes_per_s``): the player never gets a short
body that looks complete, and the track stays on Wanted with the reason.

The acquisition is the prepare loop's own (``ResolverChain.acquire_now``), so a track is
never acquired twice at once, and it runs on when the stream gives up: the next load
finds the audio.

Earlier versions served a streamed track's WAV on every later load as well (``kv``
namespace ``wavstream``). ``migrate_stream_wavs`` ends that: a track whose original file
is stored plays it again and its WAV is dropped; a WAV without its original stays the
track's audio until it is evicted and acquired again.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import os
import shutil
import struct
import subprocess
import sys
from collections.abc import AsyncIterator, Awaitable, Callable, Coroutine, Generator, Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal, Protocol

from hub.core.clock import Clock
from hub.core.models import Track
from hub.resolve import mp4box
from hub.resolve.base import (
    MAX_FILE_SIZE,
    AcquisitionFailed,
    AudioSource,
    NotAcquirable,
    StreamHint,
)

RESOLVER_ID = "wavstream"  # the blob tokens' resolver id (both formats)
KV_NAMESPACE = "wavstream"  # earlier versions' "always that WAV" records

SAMPLE_RATE = 44_100
CHANNELS = 2
BYTES_PER_SAMPLE = 2
FRAME_BYTES = CHANNELS * BYTES_PER_SAMPLE
UINT32_MAX = 0xFFFF_FFFF

TICK_S = 0.25  # how often the padding trickles
DECODE_TIMEOUT_S = 300.0
REMUX_TIMEOUT_S = 300.0
RESOLVE_AFTER_S = 5.0  # finding the acquired audio once the chain has it
FAST_CHUNK = 256 * 1024  # writes once the audio is ready
# "m4a" forced for a source that names no bitrate: the highest AAC bitrate in use.
DEFAULT_AAC_KBPS = 320.0
M4A_SUFFIXES = (".m4a", ".mp4")

PadChunk = Literal["JUNK", "LIST"]
StreamFormat = Literal["auto", "m4a", "wav"]
Hit = tuple[str, AudioSource]


# --------------------------------------------------------------------------------------
# The WAV layout
# --------------------------------------------------------------------------------------


def frames_for(duration_ms: int) -> int:
    """``round(duration_ms * 44.1)``, half up, in integers."""
    return (duration_ms * 441 + 5) // 10


@dataclass(frozen=True)
class WavLayout:
    """Byte layout of a stream-on-load WAV. ``head`` is sent at once; ``pad_bytes``
    zeros follow, then ``data_header`` and ``data_size`` bytes of PCM."""

    head: bytes
    pad_bytes: int
    data_header: bytes
    data_size: int

    @property
    def total(self) -> int:
        return len(self.head) + self.pad_bytes + len(self.data_header) + self.data_size

    @property
    def data_offset(self) -> int:
        return len(self.head) + self.pad_bytes + len(self.data_header)


def wav_layout(duration_ms: int, pad_bytes: int, pad_chunk: PadChunk = "JUNK") -> WavLayout:
    """The layout for ``duration_ms`` of audio and ``pad_bytes`` (rounded up to even:
    RIFF chunks are word aligned) of padding. ``ValueError`` when the file would not fit a
    uint32 RIFF size."""
    if duration_ms <= 0:
        raise ValueError("duration_ms must be positive")
    if pad_bytes < 0:
        raise ValueError("pad_bytes must not be negative")
    pad = pad_bytes + (pad_bytes & 1)
    data_size = frames_for(duration_ms) * FRAME_BYTES
    fmt = struct.pack(
        "<4sIHHIIHH",
        b"fmt ",
        16,
        1,  # PCM
        CHANNELS,
        SAMPLE_RATE,
        SAMPLE_RATE * FRAME_BYTES,
        FRAME_BYTES,
        BYTES_PER_SAMPLE * 8,
    )
    if pad_chunk == "JUNK":
        pad_header = struct.pack("<4sI", b"JUNK", pad)
    elif pad_chunk == "LIST":
        # LIST/INFO with one ICMT (comment) sub-chunk holding the zeros.
        pad_header = struct.pack("<4sI4s4sI", b"LIST", 4 + 8 + pad, b"INFO", b"ICMT", pad)
    else:
        raise ValueError(f"unknown padding chunk {pad_chunk!r}")
    body = 4 + len(fmt) + len(pad_header) + pad + 8 + data_size  # after "RIFF" + size
    if body > UINT32_MAX - 8:
        raise ValueError(f"{duration_ms} ms do not fit a WAV file")
    head = struct.pack("<4sI4s", b"RIFF", body, b"WAVE") + fmt + pad_header
    data_header = struct.pack("<4sI", b"data", data_size)
    return WavLayout(head=head, pad_bytes=pad, data_header=data_header, data_size=data_size)


def fitted_pcm(path: Path, data_size: int, chunk: int = FAST_CHUNK) -> Generator[bytes, None, None]:
    """Exactly ``data_size`` bytes: the PCM in ``path`` from its first byte, cut at the end
    when longer, followed by silence when shorter. Never shifts the start."""
    left = data_size
    with path.open("rb") as fh:
        while left > 0:
            block = fh.read(min(chunk, left))
            if not block:
                break
            left -= len(block)
            yield block
    while left > 0:
        n = min(chunk, left)
        left -= n
        yield bytes(n)


def length_difference_s(decoded_bytes: int, data_size: int) -> float:
    """Decoded minus announced length, in seconds (positive: the audio is longer)."""
    return (decoded_bytes // FRAME_BYTES - data_size // FRAME_BYTES) / SAMPLE_RATE


def trickle_due(elapsed_s: float, rate: int, pad_bytes: int) -> int:
    """How many padding bytes should have been sent ``elapsed_s`` after the start."""
    if elapsed_s <= 0:
        return 0
    return min(pad_bytes, int(elapsed_s * rate))


def tone_wav(
    seconds: float = 10.0,
    *,
    junk_bytes: int = 400_000,
    junk_chunk: PadChunk = "JUNK",
    frequency: float = 440.0,
) -> bytes:
    """A complete stream-on-load style WAV holding a sine tone (``hub test-wav``)."""
    import math

    layout = wav_layout(max(1, round(seconds * 1000)), junk_bytes, junk_chunk)
    frames = layout.data_size // FRAME_BYTES
    step = 2 * math.pi * frequency / SAMPLE_RATE
    samples = bytearray()
    for i in range(frames):
        value = int(0.5 * 32767 * math.sin(step * i))
        samples += struct.pack("<hh", value, value)
    return layout.head + bytes(layout.pad_bytes) + layout.data_header + bytes(samples)


# --------------------------------------------------------------------------------------
# Decoding
# --------------------------------------------------------------------------------------


def _creationflags() -> dict[str, Any]:
    if sys.platform == "win32":
        return {"creationflags": subprocess.CREATE_NO_WINDOW}
    return {}


async def decode_to_pcm(ffmpeg: str, src: Path, out: Path, *, timeout_s: float) -> int:
    """Decode the first audio stream of ``src`` to raw s16le, 44,100 Hz, stereo in ``out``;
    returns its size in whole frames' bytes."""
    argv = [
        ffmpeg, "-nostdin", "-hide_banner", "-loglevel", "error",
        "-i", str(src), "-map", "0:a:0", "-vn",
        "-f", "s16le", "-acodec", "pcm_s16le", "-ar", str(SAMPLE_RATE), "-ac", str(CHANNELS),
        "-y", str(out),
    ]  # fmt: skip
    proc = await asyncio.create_subprocess_exec(
        *argv,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.PIPE,
        **_creationflags(),
    )
    try:
        async with asyncio.timeout(timeout_s):
            _out, err = await proc.communicate()
    except BaseException:
        with contextlib.suppress(ProcessLookupError):
            proc.kill()
        with contextlib.suppress(Exception):
            await proc.wait()
        raise
    if proc.returncode != 0:
        detail = err.decode("utf-8", "replace").strip().splitlines()[-1:] or ["no output"]
        raise NotAcquirable(f"ffmpeg could not decode the audio: {detail[0][:200]}")
    size = (await asyncio.to_thread(os.path.getsize, out)) // FRAME_BYTES * FRAME_BYTES
    if size <= 0:
        raise NotAcquirable("ffmpeg decoded no audio")
    return size


# --------------------------------------------------------------------------------------
# The streamer
# --------------------------------------------------------------------------------------


class _Fill(Protocol):
    fill_id: str

    @property
    def size(self) -> int: ...

    @property
    def written(self) -> int: ...

    async def write(self, chunk: bytes) -> None: ...

    async def finish(self) -> Any: ...

    async def abort(self, reason: str) -> None: ...


class _Cache(Protocol):
    max_file_size: int

    def work_dir(self) -> Path: ...

    async def lookup(self, track_ref: str) -> AudioSource | None: ...

    async def begin_fill(
        self,
        track_ref: str,
        *,
        size: int,
        ext: Any,
        source: str,
        via: str,
        register: bool = True,
        transient: bool = False,
    ) -> Any: ...

    async def reopen(self, locator: dict[str, Any]) -> AudioSource | None: ...


class _Chain(Protocol):
    def can_acquire(self, track: Track) -> bool: ...

    async def acquire_now(self, track: Track) -> Any: ...

    async def resolve(self, track: Track, *, budget_s: float) -> Hit | None: ...


# acquire(track) -> the acquired audio file and whether the caller deletes it afterwards.
Acquire = Callable[[Track], Awaitable[tuple[Path, bool]]]
# listener(track, note): note None when the stream is complete, else why it failed.
Listener = Callable[[Track, str | None], Awaitable[None]]


@dataclass(frozen=True)
class StreamSettings:
    enabled: bool = True
    junk_bytes: int = 400_000  # the WAV's padding chunk
    trickle_bytes_per_s: int = 1_500
    junk_chunk: PadChunk = "JUNK"
    max_length_diff_s: float = 2.0
    stream_format: StreamFormat = "auto"
    free_bytes: int = 400_000  # the M4A's leading free box, header included
    margin: float = 1.06  # on the source's highest bitrate, for the announced M4A size

    @property
    def budget_s(self) -> float:
        """How long the WAV's padding lasts."""
        return self.junk_bytes / self.trickle_bytes_per_s

    @property
    def m4a_budget_s(self) -> float:
        """How long the M4A's free box lasts."""
        return (self.free_bytes - mp4box.FREE_HEADER) / self.trickle_bytes_per_s


@dataclass(frozen=True)
class _M4aReady:
    """The original M4A, ready to be sent."""

    path: Path  # the file whose mdat is copied
    layout: mp4box.M4aLayout
    owned: Path | None  # deleted once the stream is over


class StreamOnLoad:
    """Stream-on-load files (see the module docstring). ``existing()`` before the
    resolver chain, ``start()`` after it found nothing; ``reopen()`` for ``/media``."""

    def __init__(
        self,
        *,
        settings: StreamSettings,
        cache: _Cache,
        chain: _Chain | None,
        clock: Clock,
        log: logging.Logger,
        acquire: Acquire | None = None,
        ffmpeg: Callable[[], str | None] | None = None,
        max_file_size: int = MAX_FILE_SIZE,
        hint: Callable[[Track], StreamHint | None] | None = None,
    ) -> None:
        """``hint(track)``: what acquiring ``track`` delivers; None: the chain's
        ``stream_hint`` (no chain, or a chain without one: unknown)."""
        self.settings = settings
        self._cache = cache
        self._chain = chain
        self._clock = clock
        self._log = log
        self._acquire = acquire or self._acquire_with_chain
        self._ffmpeg = ffmpeg or (lambda: shutil.which("ffmpeg"))
        self._hint = hint
        self._max_size = max(1, min(max_file_size, cache.max_file_size, MAX_FILE_SIZE))
        self._active: dict[str, Any] = {}  # track ref -> its fill in progress
        self._tasks: set[asyncio.Task[Any]] = set()
        self._listener: Listener | None = None
        self._closed = False

    def set_listener(self, listener: Listener | None) -> None:
        self._listener = listener

    def stats(self) -> dict[str, Any]:
        return {"active_streams": len(self._active)}

    async def close(self) -> None:
        self._closed = True
        tasks = list(self._tasks)
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.wait(tasks, timeout=5.0)

    # -- GetTrack ------------------------------------------------------------------------

    async def existing(self, track: Track) -> Hit | None:
        """The stream in progress for ``track``, or None."""
        fill = self._active.get(track.ref)
        if fill is not None:
            return RESOLVER_ID, self._source(fill)
        return None

    def applies(self, track: Track) -> bool:
        return self._why_not(track) is None

    def _why_not(self, track: Track) -> str | None:
        if not self.settings.enabled or self._closed:
            return "off"
        if not track.duration_ms or track.duration_ms <= 0:
            return "no duration"
        if self._chain is not None and not self._chain.can_acquire(track):
            return "no resolver acquires it"
        return None

    def format_for(self, track: Track) -> tuple[Literal["m4a", "wav"], float | None]:
        """``("m4a", highest kbps)`` or ``("wav", None)`` for ``track``: an M4A when the
        first resolver that would acquire it delivers AAC (``stream_format = "auto"``), or
        always (``"m4a"``), a WAV otherwise or always (``"wav"``)."""
        mode = self.settings.stream_format
        if mode == "wav":
            return "wav", None
        hint = self._stream_hint(track)
        aac = hint is not None and hint.codec == "aac"
        kbps = hint.max_kbps if hint is not None and aac and hint.max_kbps else None
        if mode == "m4a":
            return "m4a", kbps or DEFAULT_AAC_KBPS
        if aac and kbps:
            return "m4a", kbps
        return "wav", None

    def _stream_hint(self, track: Track) -> StreamHint | None:
        get = self._hint or getattr(self._chain, "stream_hint", None)
        if get is None:
            return None
        try:
            value = get(track)
        except Exception:
            self._log.warning("stream on load: no format hint for %s", track.ref, exc_info=True)
            return None
        return value if isinstance(value, StreamHint) else None

    async def start(self, track: Track) -> Hit | None:
        """Start streaming ``track``; None when stream on load does not apply (no
        duration, too long for one file, nothing can acquire it, no ffmpeg for a WAV)."""
        why = self._why_not(track)
        if why is not None:
            self._log.debug("stream on load: not for %s (%s)", track.ref, why)
            return None
        assert track.duration_ms is not None
        fmt, kbps = self.format_for(track)
        if fmt == "m4a":
            assert kbps is not None
            return await self._begin_m4a(track, track.duration_ms, kbps)
        if not self._ffmpeg():
            self._log.debug("stream on load: not for %s (ffmpeg is not on PATH)", track.ref)
            return None
        s = self.settings
        try:
            layout = wav_layout(track.duration_ms, s.junk_bytes, s.junk_chunk)
        except ValueError as exc:
            self._log.info("stream on load: not for %s (%s)", track.ref, exc)
            return None
        return await self._begin_wav(track, layout)

    async def reopen(self, locator: dict[str, Any]) -> AudioSource | None:
        source = await self._cache.reopen(locator)
        if source is None or source.ext not in ("wav", "m4a"):
            return None
        return source

    # -- starting --------------------------------------------------------------------------

    async def _begin_m4a(self, track: Track, duration_ms: int, kbps: float) -> Hit | None:
        s = self.settings
        size = mp4box.size_bound(
            duration_ms,
            kbps,
            margin=s.margin,
            free_total=s.free_bytes,
            slack_s=s.max_length_diff_s,
        )
        fill = await self._new_fill(track, size, "m4a")
        if fill is None or isinstance(fill, tuple):
            return fill
        self._spawn_run(
            track,
            fill,
            self._prepare_m4a(track, size),
            lambda ready: self._stream_m4a(fill, ready),
        )
        self._log.info(
            "stream on load: %s as a %d-byte M4A (at most %g kbps; %.0f s of free box at %d B/s)",
            track.ref,
            size,
            kbps,
            s.m4a_budget_s,
            s.trickle_bytes_per_s,
        )
        return RESOLVER_ID, self._source(fill)

    async def _begin_wav(self, track: Track, layout: WavLayout) -> Hit | None:
        fill = await self._new_fill(track, layout.total, "wav")
        if fill is None or isinstance(fill, tuple):
            return fill
        self._spawn_run(
            track,
            fill,
            self._prepare_pcm(track, layout.data_size),
            lambda ready: self._stream_wav(fill, layout, ready),
        )
        self._log.info(
            "stream on load: %s as a %d-byte WAV (%.0f s of padding at %d B/s)",
            track.ref,
            layout.total,
            self.settings.budget_s,
            self.settings.trickle_bytes_per_s,
        )
        return RESOLVER_ID, self._source(fill)

    async def _new_fill(self, track: Track, size: int, ext: Literal["m4a", "wav"]) -> Any:
        """The fill for a new stream; a ``Hit`` when one runs already; None when it cannot
        start."""
        ref = track.ref
        fill = self._active.get(ref)
        if fill is not None:
            return RESOLVER_ID, self._source(fill)
        if size > self._max_size:
            self._log.info(
                "stream on load: not for %s (%d bytes as %s, over %d)",
                ref,
                size,
                ext.upper(),
                self._max_size,
            )
            return None
        try:
            # The M4A is transient (never stored: the original is); the WAV is kept.
            fill = await self._cache.begin_fill(
                ref, size=size, ext=ext, source=RESOLVER_ID, via=RESOLVER_ID, register=False,
                transient=ext == "m4a",
            )  # fmt: skip
        except (AcquisitionFailed, NotAcquirable, ValueError) as exc:
            self._log.warning("stream on load: cannot start %s: %s", ref, exc)
            return None
        if ref in self._active:  # another GetTrack won the race during begin_fill
            await fill.abort("a stream of this track is already running")
            return RESOLVER_ID, self._source(self._active[ref])
        self._active[ref] = fill
        return fill

    def _spawn_run(
        self,
        track: Track,
        fill: _Fill,
        prepare: Coroutine[Any, Any, Any],
        send: Callable[[asyncio.Task[Any]], Awaitable[str | None]],
    ) -> None:
        task = asyncio.get_running_loop().create_task(
            self._run(track, fill, prepare, send), name=f"stream-on-load-{track.ref}"
        )
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)

    @staticmethod
    def _source(fill: Any) -> AudioSource:
        from hub.resolve.audio_cache import FillAudioSource

        return FillAudioSource(fill)

    # -- the stream ----------------------------------------------------------------------

    async def _run(
        self,
        track: Track,
        fill: _Fill,
        prepare: Coroutine[Any, Any, Any],
        send: Callable[[asyncio.Task[Any]], Awaitable[str | None]],
    ) -> None:
        ref = track.ref
        ready = asyncio.get_running_loop().create_task(prepare, name=f"stream-prepare-{ref}")
        note: str | None = None
        try:
            note = await send(ready)
            if note is None:
                await fill.finish()
                self._log.info("stream on load: %s complete (%d bytes)", ref, fill.size)
        except asyncio.CancelledError:
            await _quietly(fill.abort("the hub is stopping"))
            raise
        except Exception as exc:
            note = f"stream on load failed: {_brief(exc)}"
            self._log.warning("stream on load: %s: %s", ref, note, exc_info=True)
            await _quietly(fill.abort(note))
        finally:
            if self._active.get(ref) is fill:
                del self._active[ref]
            if not ready.done():
                ready.cancel()
            with contextlib.suppress(BaseException):
                result = await ready
                await asyncio.to_thread(_cleanup, result)
        await self._notify(track, note)

    async def _trickle(
        self, fill: _Fill, head: bytes, pad_bytes: int, ready: asyncio.Task[Any], what: str
    ) -> tuple[int, str | None]:
        """Send ``head``, then trickle zeros (at most ``pad_bytes``) until ``ready`` is done.
        Returns how many zeros went out, and why the stream was aborted (None: it goes on)."""
        rate = self.settings.trickle_bytes_per_s
        await fill.write(head)
        started = self._clock.monotonic()
        sent = 0
        while not ready.done():
            due = trickle_due(self._clock.monotonic() - started, rate, pad_bytes)
            if due > sent:
                await fill.write(bytes(due - sent))
                sent = due
            if sent >= pad_bytes and not ready.done():
                note = (
                    f"the audio was not ready within {pad_bytes / rate:.0f} s"
                    f" (stream on load; raise {what} for more time)"
                )
                await fill.abort(note)
                return sent, note
            await self._clock.sleep(TICK_S)
        exc = ready.exception()
        if exc is not None:
            note = _brief(exc)
            await fill.abort(note)
            return sent, note
        return sent, None

    async def _zeros(self, fill: _Fill, count: int) -> None:
        while count > 0:
            n = min(FAST_CHUNK, count)
            await fill.write(bytes(n))
            count -= n

    async def _stream_wav(
        self, fill: _Fill, layout: WavLayout, ready: asyncio.Task[Path]
    ) -> str | None:
        """Write the WAV into ``fill``; returns why it was aborted, or None when every
        byte is written."""
        sent, note = await self._trickle(fill, layout.head, layout.pad_bytes, ready, "junk_bytes")
        if note is not None:
            return note
        pcm = ready.result()
        await self._zeros(fill, layout.pad_bytes - sent)
        await fill.write(layout.data_header)
        await _send_blocks(fill, fitted_pcm(pcm, layout.data_size))
        return None

    async def _stream_m4a(self, fill: _Fill, ready: asyncio.Task[_M4aReady]) -> str | None:
        """Write the M4A into ``fill``: ftyp, the free box (trickled, then the rest at full
        speed), moov, mdat, the trailing free box."""
        free_total = self.settings.free_bytes
        head = mp4box.FTYP + mp4box.free_header(free_total)
        payload = free_total - mp4box.FREE_HEADER
        sent, note = await self._trickle(fill, head, payload, ready, "free_bytes")
        if note is not None:
            return note
        m4a = ready.result()
        layout = m4a.layout
        assert layout.head == head and layout.total == fill.size
        await self._zeros(fill, payload - sent)
        await fill.write(layout.moov)
        await fill.write(layout.mdat_header)
        await _send_blocks(fill, mp4box.mdat_chunks(m4a.path, layout, FAST_CHUNK))
        for block in layout.tail_bytes():
            await fill.write(block)
        return None

    # -- getting the audio ready -----------------------------------------------------------

    async def _prepare_pcm(self, track: Track, data_size: int) -> Path:
        src, owned = await self._acquire(track)
        work = await asyncio.to_thread(self._cache.work_dir)
        try:
            try:
                ffmpeg = self._ffmpeg()
                if not ffmpeg:
                    raise AcquisitionFailed("ffmpeg is not on PATH")
                pcm = work / "audio.pcm"
                decoded = await decode_to_pcm(ffmpeg, src, pcm, timeout_s=DECODE_TIMEOUT_S)
            finally:
                if owned:
                    await asyncio.to_thread(_unlink, src)
        except BaseException:
            await asyncio.to_thread(shutil.rmtree, work, True)
            raise
        diff = length_difference_s(decoded, data_size)
        what = "trimmed at the end" if diff > 0 else "padded with silence at the end"
        self._check_length(track, diff)
        self._log.info(
            "stream on load: %s decodes to %+.3f s against its announced length%s",
            track.ref,
            diff,
            f" ({what})" if diff else "",
        )
        return pcm

    def _check_length(self, track: Track, diff: float) -> None:
        limit = self.settings.max_length_diff_s
        if abs(diff) <= limit:
            return
        self._log.warning(
            "stream on load: %s's audio is %+.3f s against its announced length;"
            " over %.1f s, so probably the wrong recording",
            track.ref,
            diff,
            limit,
        )
        raise NotAcquirable(
            f"the audio is {abs(diff):.1f} s {'longer' if diff > 0 else 'shorter'} than"
            " the track's length: probably the wrong recording"
        )

    async def _prepare_m4a(self, track: Track, total: int) -> _M4aReady:
        """The acquired original, parsed, its length checked and its stream layout built.
        A fragmented original (or one with an unusual box layout) is remuxed first, and the
        remux replaces it in the cache: later loads then play what this one played."""
        src, owned = await self._acquire(track)
        cleanup: Path | None = src if owned else None
        try:
            if src.suffix.lower() not in M4A_SUFFIXES:
                raise NotAcquirable(
                    f"the audio arrived as {src.suffix.lstrip('.').upper() or 'an unknown format'},"
                    " not AAC in M4A; it plays from the next load"
                )
            try:
                m4a = await asyncio.to_thread(mp4box.read_m4a, src)
                why = "fragmented" if m4a.fragmented else None
            except mp4box.Mp4Error as exc:
                why = str(exc)
            if why is not None:
                src, cleanup = await self._remuxed(track, src, cleanup, why)
                try:
                    m4a = await asyncio.to_thread(mp4box.read_m4a, src)
                except mp4box.Mp4Error as exc:
                    raise NotAcquirable(f"the M4A cannot be streamed: {exc}") from None
            if m4a.sound is None or not m4a.sound.codec.startswith("mp4a"):
                raise NotAcquirable("the M4A holds no AAC audio")
            assert track.duration_ms is not None
            self._check_length(track, m4a.duration_s - track.duration_ms / 1000)
            try:
                layout = mp4box.stream_layout(m4a, free_total=self.settings.free_bytes, total=total)
            except mp4box.DoesNotFit as exc:
                self._log.warning(
                    "stream on load: %s does not fit the size announced (%s); the stream is"
                    " aborted, the download is kept and plays from the next load",
                    track.ref,
                    exc,
                )
                raise NotAcquirable(f"the audio does not fit the announced size: {exc}") from None
        except BaseException:
            if cleanup is not None:
                await asyncio.to_thread(_unlink, cleanup)
            raise
        self._log.info(
            "stream on load: %s is %.3f s of %s, %d bytes of samples (%d bytes of padding at"
            " the end)",
            track.ref,
            m4a.duration_s,
            m4a.sound.codec,
            m4a.mdat_size,
            layout.tail,
        )
        return _M4aReady(src, layout, cleanup)

    async def _remuxed(
        self, track: Track, src: Path, cleanup: Path | None, why: str
    ) -> tuple[Path, Path | None]:
        """``src`` remuxed (``-c copy -movflags +faststart``) and stored for ``track``:
        ``(the file to stream from, the file to delete afterwards)``."""
        ffmpeg = self._ffmpeg()
        if not ffmpeg:
            raise NotAcquirable(f"the M4A needs a remux ({why}) and ffmpeg is not on PATH")
        work = await asyncio.to_thread(self._cache.work_dir)
        out = work / "faststart.m4a"
        try:
            await mp4box.remux_faststart(ffmpeg, src, out, timeout_s=REMUX_TIMEOUT_S)
        except mp4box.Mp4Error as exc:
            await asyncio.to_thread(shutil.rmtree, work, True)
            raise NotAcquirable(str(exc)) from None
        self._log.info("stream on load: %s remuxed (%s; no re-encode)", track.ref, why)
        if cleanup is not None:
            await asyncio.to_thread(_unlink, cleanup)
        store = getattr(self._cache, "store", None)
        link_of = getattr(self._cache, "link_of", None)
        if store is None or link_of is None:
            return out, out
        link = await link_of(track.ref)
        via, confidence = link if link is not None else (RESOLVER_ID, 1.0)
        try:
            cached = await store(
                track.ref,
                out,
                ext="m4a",
                source=f"{RESOLVER_ID}:faststart",
                via=via,
                confidence=confidence,
            )
        finally:
            await asyncio.to_thread(shutil.rmtree, work, True)
        return Path(cached.path), None

    async def _acquire_with_chain(self, track: Track) -> tuple[Path, bool]:
        chain = self._chain
        if chain is None:
            raise NotAcquirable("no resolvers")
        # Shielded: the prepare run goes on when the stream gives up, so the next load
        # finds the audio.
        run = asyncio.get_running_loop().create_task(
            chain.acquire_now(track), name=f"stream-acquire-{track.ref}"
        )
        self._tasks.add(run)
        run.add_done_callback(self._tasks.discard)
        outcome = await asyncio.shield(run)
        if outcome is None:
            raise AcquisitionFailed("the resolvers are not running")
        if getattr(outcome, "status", None) != "resolved":
            raise AcquisitionFailed(getattr(outcome, "note", None) or "not acquired")
        hit = await chain.resolve(track, budget_s=RESOLVE_AFTER_S)
        if hit is None:
            raise AcquisitionFailed("acquired, but the audio cannot be found")
        source = hit[1]
        path = getattr(source, "path", None)
        if isinstance(path, Path) and await asyncio.to_thread(path.is_file):
            return path, False
        # A source without a file of its own (a fill in progress): copy it.
        work = await asyncio.to_thread(self._cache.work_dir)
        copy = work / f"source.{source.ext}"
        chunks = source.open_range(0, source.size - 1)
        try:
            with copy.open("wb") as fh:
                async for block in chunks:
                    await asyncio.to_thread(fh.write, block)
        finally:
            aclose = getattr(chunks, "aclose", None)
            if aclose is not None:
                await aclose()
        return copy, True

    async def _notify(self, track: Track, note: str | None) -> None:
        listener = self._listener
        if listener is None:
            return
        try:
            await listener(track, note)
        except Exception:
            self._log.exception("stream on load: the listener failed for %s", track.ref)


# --------------------------------------------------------------------------------------
# Earlier versions' streamed WAVs
# --------------------------------------------------------------------------------------


class _Db(Protocol):
    async def fetchall(self, sql: str, params: Any = ()) -> list[Any]: ...

    async def fetchval(self, sql: str, params: Any = (), default: Any = None) -> Any: ...

    async def execute(self, sql: str, params: Any = ()) -> Any: ...


async def migrate_stream_wavs(db: _Db, cache: Any, log: logging.Logger) -> tuple[int, int]:
    """End the "served as WAV once, always that WAV" rule of earlier versions: for every
    track it recorded, link the track back to its original file when that is still stored
    (and delete the WAV when nothing else links to it); a WAV without its original stays
    the track's audio until it is evicted. Idempotent. Returns ``(dropped, kept)``."""
    rows = await db.fetchall("SELECT key FROM kv WHERE namespace = ?", (KV_NAMESPACE,))
    dropped = kept = 0
    for row in rows:
        ref = row["key"]
        try:
            original = await cache.original_of(ref, not_ext="wav")
            current = await cache.info(ref)
            if original is not None:
                via = await db.fetchval(
                    "SELECT resolver FROM track_sources WHERE track_ref = ?", (ref,)
                )
                await cache.link(ref, original.sha256, via=via or "cache")
                if current is not None and current.ext == "wav":
                    await cache.discard(current.sha256)
                dropped += 1
            else:
                kept += 1
            await db.execute("DELETE FROM kv WHERE namespace = ? AND key = ?", (KV_NAMESPACE, ref))
        except Exception:
            log.warning("stream on load: could not migrate the WAV of %s", ref, exc_info=True)
    if dropped or kept:
        log.info(
            "stream on load: %d streamed WAV(s) replaced by their original, %d kept until"
            " they are evicted",
            dropped,
            kept,
        )
    return dropped, kept


def _brief(exc: BaseException) -> str:
    text = str(exc).strip() or type(exc).__name__
    return text[:200]


def _unlink(path: Path) -> None:
    with contextlib.suppress(OSError):
        path.unlink()
        parent = path.parent
        if parent.name.startswith("w-"):
            shutil.rmtree(parent, ignore_errors=True)


def _cleanup(result: Any) -> None:
    """Remove what a finished preparation left: the decoded PCM (and its work dir), or
    the copy an M4A stream read its samples from."""
    if isinstance(result, _M4aReady):
        if result.owned is not None:
            _unlink(result.owned)
    elif isinstance(result, Path):
        _unlink(result)


async def _quietly(call: Awaitable[Any]) -> None:
    with contextlib.suppress(Exception):
        await call


async def _send_blocks(fill: _Fill, blocks: Generator[bytes, None, None]) -> None:
    try:
        async for block in _iterate(blocks):
            await fill.write(block)
    finally:
        with contextlib.suppress(ValueError):  # still in a worker thread
            blocks.close()  # the file is closed before the work dir is removed


async def _iterate(blocks: Iterator[bytes]) -> AsyncIterator[bytes]:
    """File reads in a worker thread."""
    sentinel = object()
    while True:
        block = await asyncio.to_thread(next, blocks, sentinel)
        if block is sentinel:
            return
        assert isinstance(block, bytes)
        yield block
