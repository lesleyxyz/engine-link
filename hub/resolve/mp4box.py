"""A small MP4 box reader and the padded stream-on-load layout for M4A (AAC) files.

Stream on load announces a file size before the audio exists (GetTrack has a 5 s deadline
and must state ``file_size``), then keeps the player's single GET alive while the resolver
chain acquires the audio. For AAC sources the stream is an M4A laid out as

``ftyp`` | ``free`` (F bytes, trickled) | ``moov`` | ``mdat`` | ``free`` (to the size)

- ``ftyp`` and the leading ``free`` box's header go out at once; its zero payload trickles
  while the audio downloads. Every MP4 reader skips ``free`` boxes, at any position.
- Once the original M4A is there, its ``moov`` is rebuilt for the new position: the same
  boxes (edit list, sample tables, everything that defines the timeline) without the
  top-level metadata (``udta``, ``meta``) and padding (``free``, ``skip``) children, and
  every chunk offset (``stco``/``co64``) moved by the distance the ``mdat`` payload moved.
  The ``mdat`` payload, the samples, is copied byte for byte.
- A trailing ``free`` box fills the stream to the announced size. A file whose audio does
  not fit (needs at least 8 bytes for that box, or exactly 0) cannot be streamed.

Fragmented (DASH) files, files with more than one ``mdat`` or chunks outside their
``mdat`` are not rebuilt here: ``remux_faststart`` (ffmpeg ``-c copy -movflags
+faststart``, no re-encode) turns them into one plain ``moov`` + ``mdat`` first.

Pure Python and blocking (call it through ``asyncio.to_thread``), except
``remux_faststart``.
"""

from __future__ import annotations

import asyncio
import contextlib
import math
import os
import struct
import subprocess
import sys
from collections.abc import Generator, Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import IO, Any

MAX_MOOV_BYTES = 64 * 1024 * 1024  # a 250 MB file's sample tables are a few MB
MAX_TOP_BOXES = 10_000
COPY_CHUNK = 256 * 1024
UINT32_MAX = 0xFFFF_FFFF

# Our own ftyp for the stream: it goes out before the original exists. M4A, as iTunes
# writes it, with the ISO base brands every reader knows.
FTYP = struct.pack(">I4s4sI4s4s4s", 28, b"ftyp", b"M4A ", 0, b"M4A ", b"mp42", b"isom")
FREE_HEADER = 8
MIN_FREE = FREE_HEADER  # the smallest box that can fill a gap
MDAT_HEADER_MAX = 16  # largesize form
# moov estimate for the announced size: a fixed part plus, per AAC frame (1,024 samples,
# at up to 48 kHz), its stsz entry and in the worst case its own stco and stts entries.
MOOV_BASE_BYTES = 8 * 1024
MOOV_BYTES_PER_FRAME = 16
FRAMES_PER_S = 48_000 / 1024

# moov children left out of the stream's moov: metadata (tags, cover art; their size is
# unpredictable) and padding. They are not part of the timeline.
_DROPPED_MOOV_CHILDREN = frozenset({b"udta", b"meta", b"free", b"skip"})
# Containers walked on the way to the sample tables.
_CONTAINERS = frozenset({b"moov", b"trak", b"mdia", b"minf", b"stbl", b"edts", b"dinf", b"mvex"})


class Mp4Error(Exception):
    """Not an MP4 this module can rebuild (``remux_faststart`` may fix it)."""


@dataclass(frozen=True)
class Box:
    kind: bytes
    start: int  # of the header
    body: int  # of the payload
    end: int

    @property
    def size(self) -> int:
        return self.end - self.start


def iter_boxes(data: bytes | memoryview, start: int = 0, end: int | None = None) -> Iterator[Box]:
    """The boxes in ``data[start:end]``; raises ``Mp4Error`` on a box that does not fit."""
    stop = len(data) if end is None else end
    pos = start
    while pos < stop:
        if pos + 8 > stop:
            raise Mp4Error(f"truncated box header at {pos}")
        size, kind = struct.unpack_from(">I4s", data, pos)
        body = pos + 8
        if size == 1:
            if pos + 16 > stop:
                raise Mp4Error(f"truncated box header at {pos}")
            size = struct.unpack_from(">Q", data, pos + 8)[0]
            body = pos + 16
        elif size == 0:
            size = stop - pos
        if size < body - pos or pos + size > stop:
            raise Mp4Error(f"box {kind!r} at {pos} does not fit")
        yield Box(bytes(kind), pos, body, pos + size)
        pos += size


def file_boxes(fh: IO[bytes], size: int) -> list[Box]:
    """The top-level boxes of an open file of ``size`` bytes."""
    boxes: list[Box] = []
    pos = 0
    while pos < size:
        if len(boxes) >= MAX_TOP_BOXES:
            raise Mp4Error("too many top-level boxes")
        fh.seek(pos)
        head = fh.read(16)
        if len(head) < 8:
            raise Mp4Error(f"truncated box header at {pos}")
        length, kind = struct.unpack(">I4s", head[:8])
        body = pos + 8
        if length == 1:
            if len(head) < 16:
                raise Mp4Error(f"truncated box header at {pos}")
            length = struct.unpack(">Q", head[8:16])[0]
            body = pos + 16
        elif length == 0:
            length = size - pos
        if length < body - pos or pos + length > size:
            raise Mp4Error(f"box {kind!r} at {pos} does not fit in the file")
        boxes.append(Box(kind, pos, body, pos + length))
        pos += length
    return boxes


def box_bytes(kind: bytes, payload: bytes) -> bytes:
    return struct.pack(">I4s", 8 + len(payload), kind) + payload


def free_header(total: int) -> bytes:
    """The header of a ``free`` box of ``total`` bytes, header included."""
    if not FREE_HEADER <= total <= UINT32_MAX:
        raise ValueError(f"a free box cannot be {total} bytes")
    return struct.pack(">I4s", total, b"free")


def mdat_header(payload: int) -> bytes:
    if payload + 8 <= UINT32_MAX:
        return struct.pack(">I4s", payload + 8, b"mdat")
    return struct.pack(">I4sQ", 1, b"mdat", payload + 16)


# --------------------------------------------------------------------------------------
# Reading an M4A
# --------------------------------------------------------------------------------------


@dataclass(frozen=True)
class SoundTrack:
    timescale: int
    duration: int  # media duration in timescale units (mdhd)
    codec: str  # the sample entry type: "mp4a", "alac", ...
    sample_rate: int | None

    @property
    def seconds(self) -> float:
        return self.duration / self.timescale if self.timescale else 0.0


@dataclass(frozen=True)
class M4aFile:
    """What the stream needs from one MP4 file."""

    size: int
    moov: bytes
    mdat_offset: int  # of the (single) mdat payload in the file
    mdat_size: int
    fragmented: bool
    sound: SoundTrack | None
    chunk_offsets: tuple[tuple[int, int], ...]  # (lowest, highest) per track

    @property
    def duration_s(self) -> float:
        return self.sound.seconds if self.sound is not None else 0.0


def read_m4a(path: Path) -> M4aFile:
    """Parse ``path``. ``Mp4Error`` when it is no MP4 this module can rebuild: no moov,
    fragmented, more than one mdat, chunks outside the mdat (``remux_faststart`` fixes the
    last three)."""
    with path.open("rb") as fh:
        size = os.fstat(fh.fileno()).st_size
        boxes = file_boxes(fh, size)
        kinds = [b.kind for b in boxes]
        if not kinds or kinds[0] != b"ftyp":
            raise Mp4Error("not an MP4 file (no ftyp first)")
        moovs = [b for b in boxes if b.kind == b"moov"]
        if len(moovs) != 1:
            raise Mp4Error(f"{len(moovs)} moov boxes")
        moov_box = moovs[0]
        if moov_box.size > MAX_MOOV_BYTES:
            raise Mp4Error(f"moov of {moov_box.size} bytes")
        fh.seek(moov_box.start)
        moov = _read_exactly(fh, moov_box.size)
    if len(moov) != moov_box.size:
        raise Mp4Error("moov cut short")
    if moov_box.body - moov_box.start != 8:  # a largesize header: use the plain form
        moov = struct.pack(">I4s", moov_box.end - moov_box.body + 8, b"moov") + moov[16:]
    fragmented = b"moof" in kinds or any(b.kind == b"mvex" for b in iter_boxes(moov, 8))
    mdats = [b for b in boxes if b.kind == b"mdat"]
    sound = _sound_track(moov)
    offsets = tuple(_offset_range(table) for table in _chunk_tables(moov) if table)
    if fragmented:
        return M4aFile(size, moov, 0, 0, True, sound, offsets)
    if len(mdats) != 1:
        raise Mp4Error(f"{len(mdats)} mdat boxes")
    mdat = mdats[0]
    for low, high in offsets:
        if low < mdat.body or high >= mdat.end:
            raise Mp4Error("chunks outside the mdat")
    return M4aFile(size, moov, mdat.body, mdat.end - mdat.body, False, sound, offsets)


def is_fragmented(path: Path) -> bool:
    """A movie-fragment (DASH) MP4: a top-level ``moof``, or ``mvex`` in its ``moov``."""
    try:
        return read_m4a(path).fragmented
    except Mp4Error:
        return False


def _read_exactly(fh: IO[bytes], count: int) -> bytes:
    parts: list[bytes] = []
    while count > 0:
        chunk = fh.read(count)
        if not chunk:
            break
        parts.append(chunk)
        count -= len(chunk)
    return b"".join(parts)


def _children(data: bytes, box: Box) -> Iterator[Box]:
    return iter_boxes(data, box.body, box.end)


def _find(data: bytes, box: Box, kind: bytes) -> Box | None:
    return next((b for b in _children(data, box) if b.kind == kind), None)


def _traks(moov: bytes) -> Iterator[Box]:
    root = Box(b"moov", 0, 8, len(moov))
    return (b for b in _children(moov, root) if b.kind == b"trak")


def _stbl(moov: bytes, trak: Box) -> Box | None:
    mdia = _find(moov, trak, b"mdia")
    minf = _find(moov, mdia, b"minf") if mdia is not None else None
    return _find(moov, minf, b"stbl") if minf is not None else None


def _sound_track(moov: bytes) -> SoundTrack | None:
    for trak in _traks(moov):
        mdia = _find(moov, trak, b"mdia")
        if mdia is None:
            continue
        hdlr = _find(moov, mdia, b"hdlr")
        if hdlr is None or moov[hdlr.body + 8 : hdlr.body + 12] != b"soun":
            continue
        mdhd = _find(moov, mdia, b"mdhd")
        if mdhd is None:
            continue
        if moov[mdhd.body] == 1:
            timescale, duration = struct.unpack_from(">IQ", moov, mdhd.body + 20)
        else:
            timescale, duration = struct.unpack_from(">II", moov, mdhd.body + 12)
        codec, rate = "", None
        stbl = _stbl(moov, trak)
        stsd = _find(moov, stbl, b"stsd") if stbl is not None else None
        if stsd is not None and stsd.end - stsd.body >= 16:
            entry = stsd.body + 8
            codec = moov[entry + 4 : entry + 8].decode("latin-1")
            if entry + 36 <= stsd.end:
                rate = struct.unpack_from(">I", moov, entry + 32)[0] >> 16
        return SoundTrack(timescale, duration, codec, rate or None)
    return None


@dataclass(frozen=True)
class _ChunkTable:
    kind: bytes  # stco or co64
    entries: int  # offset of the first entry in the moov bytes
    count: int


def _chunk_tables(moov: bytes) -> list[list[int]]:
    """Every track's chunk offsets."""
    out: list[list[int]] = []
    for table in _offset_tables(moov):
        fmt = ">I" if table.kind == b"stco" else ">Q"
        width = 4 if table.kind == b"stco" else 8
        out.append(
            [
                struct.unpack_from(fmt, moov, table.entries + i * width)[0]
                for i in range(table.count)
            ]
        )
    return out


def _offset_tables(moov: bytes) -> list[_ChunkTable]:
    tables: list[_ChunkTable] = []
    for trak in _traks(moov):
        stbl = _stbl(moov, trak)
        if stbl is None:
            continue
        for box in _children(moov, stbl):
            if box.kind not in (b"stco", b"co64"):
                continue
            if box.end - box.body < 8:
                raise Mp4Error(f"short {box.kind!r}")
            count = struct.unpack_from(">I", moov, box.body + 4)[0]
            width = 4 if box.kind == b"stco" else 8
            if box.body + 8 + count * width > box.end:
                raise Mp4Error(f"{box.kind!r} with {count} entries does not fit")
            tables.append(_ChunkTable(box.kind, box.body + 8, count))
    return tables


def _offset_range(offsets: list[int]) -> tuple[int, int]:
    return min(offsets), max(offsets)


# --------------------------------------------------------------------------------------
# The stream layout
# --------------------------------------------------------------------------------------


def stream_moov(m4a: M4aFile, mdat_payload_at: int) -> bytes:
    """``m4a``'s moov for a file whose mdat payload starts at ``mdat_payload_at``: without
    its top-level metadata and padding children, every chunk offset moved."""
    if m4a.fragmented:
        raise Mp4Error("fragmented")
    moov = m4a.moov
    root = Box(b"moov", 0, 8, len(moov))
    kept = b"".join(
        moov[b.start : b.end] for b in _children(moov, root) if b.kind not in _DROPPED_MOOV_CHILDREN
    )
    out = bytearray(struct.pack(">I4s", 8 + len(kept), b"moov") + kept)
    delta = mdat_payload_at - m4a.mdat_offset
    for table in _offset_tables(bytes(out)):
        fmt, width = (">I", 4) if table.kind == b"stco" else (">Q", 8)
        limit = UINT32_MAX if table.kind == b"stco" else (1 << 64) - 1
        for i in range(table.count):
            at = table.entries + i * width
            value = struct.unpack_from(fmt, out, at)[0] + delta
            if not 0 <= value <= limit:
                raise Mp4Error("a chunk offset does not fit its table")
            struct.pack_into(fmt, out, at, value)
    return bytes(out)


@dataclass(frozen=True)
class M4aLayout:
    """One stream: ``FTYP``, a free box of ``free_total`` bytes, ``moov``, the mdat header,
    ``mdat_size`` bytes copied from ``src_offset`` of the original, a free box of
    ``tail`` bytes (0: none)."""

    free_total: int
    moov: bytes
    mdat_header: bytes
    src_offset: int
    mdat_size: int
    tail: int

    @property
    def head(self) -> bytes:
        """What goes out at once: ftyp and the leading free box's header."""
        return FTYP + free_header(self.free_total)

    @property
    def free_payload(self) -> int:
        return self.free_total - FREE_HEADER

    @property
    def total(self) -> int:
        return (
            len(FTYP)
            + self.free_total
            + len(self.moov)
            + len(self.mdat_header)
            + self.mdat_size
            + self.tail
        )

    def tail_bytes(self) -> Generator[bytes, None, None]:
        if not self.tail:
            return
        yield free_header(self.tail)
        left = self.tail - FREE_HEADER
        while left > 0:
            n = min(COPY_CHUNK, left)
            left -= n
            yield bytes(n)


class DoesNotFit(Mp4Error):
    """The audio needs more room than the size announced at GetTrack."""


def stream_layout(m4a: M4aFile, *, free_total: int, total: int | None = None) -> M4aLayout:
    """The layout of ``m4a`` after a free box of ``free_total`` bytes, filled with a
    trailing free box to ``total`` (None: exactly as big as it needs, no trailing box).
    ``DoesNotFit`` when it needs more than ``total`` or leaves a gap of 1 to 7 bytes."""
    if free_total < FREE_HEADER:
        raise ValueError("the leading free box needs at least 8 bytes")
    moov_len = len(stream_moov(m4a, 0))  # sizes do not depend on the offsets
    header = mdat_header(m4a.mdat_size)
    payload_at = len(FTYP) + free_total + moov_len + len(header)
    moov = stream_moov(m4a, payload_at)
    needed = payload_at + m4a.mdat_size
    tail = 0 if total is None else total - needed
    if tail < 0 or 0 < tail < MIN_FREE:
        raise DoesNotFit(f"the audio needs {needed} bytes of the {total} announced")
    return M4aLayout(free_total, moov, header, m4a.mdat_offset, m4a.mdat_size, tail)


def mdat_chunks(
    path: Path, layout: M4aLayout, chunk: int = COPY_CHUNK
) -> Generator[bytes, None, None]:
    """The original's mdat payload, read as it is."""
    with path.open("rb") as fh:
        fh.seek(layout.src_offset)
        left = layout.mdat_size
        while left > 0:
            block = fh.read(min(chunk, left))
            if not block:
                raise Mp4Error("the file is shorter than its mdat")
            left -= len(block)
            yield block


def layout_bytes(path: Path, layout: M4aLayout) -> Generator[bytes, None, None]:
    """The whole stream (the test file, and the tests)."""
    yield layout.head
    left = layout.free_payload
    while left > 0:
        n = min(COPY_CHUNK, left)
        left -= n
        yield bytes(n)
    yield layout.moov
    yield layout.mdat_header
    yield from mdat_chunks(path, layout)
    yield from layout.tail_bytes()


def write_padded(src: Path, out: Path, *, free_total: int, extra_tail: int = 0) -> M4aLayout:
    """Write ``src`` as a stream-on-load M4A: ``extra_tail`` (0, or at least 8) bytes of
    trailing free box. Blocking."""
    m4a = read_m4a(src)
    exact = stream_layout(m4a, free_total=free_total)
    layout = stream_layout(m4a, free_total=free_total, total=exact.total + extra_tail)
    with out.open("wb") as fh:
        for block in layout_bytes(src, layout):
            fh.write(block)
    return layout


# --------------------------------------------------------------------------------------
# The announced size
# --------------------------------------------------------------------------------------


def size_bound(
    duration_ms: int,
    max_kbps: float,
    *,
    margin: float,
    free_total: int,
    slack_s: float = 0.0,
) -> int:
    """The size announced at GetTrack: the audio at ``max_kbps`` for the track's length
    plus ``slack_s`` (a matched recording may run that much longer), times ``margin``,
    plus the moov estimate, the leading free box and the fixed boxes."""
    if duration_ms <= 0 or max_kbps <= 0 or margin <= 0:
        raise ValueError("duration, bitrate and margin must be positive")
    seconds = duration_ms / 1000 + max(0.0, slack_s)
    audio = math.ceil(seconds * max_kbps * 1000 / 8 * margin)
    moov = MOOV_BASE_BYTES + math.ceil(seconds * FRAMES_PER_S) * MOOV_BYTES_PER_FRAME
    return len(FTYP) + free_total + moov + MDAT_HEADER_MAX + audio + MIN_FREE


# --------------------------------------------------------------------------------------
# Remuxing (ffmpeg, no re-encode)
# --------------------------------------------------------------------------------------


def _creationflags() -> dict[str, Any]:
    if sys.platform == "win32":
        return {"creationflags": subprocess.CREATE_NO_WINDOW}
    return {}


async def remux_faststart(ffmpeg: str, src: Path, out: Path, *, timeout_s: float) -> None:
    """Rewrite ``src`` as one ``moov`` (first) and one ``mdat``, the audio stream copied as
    it is (``-c copy``): no re-encode. Raises ``Mp4Error`` when ffmpeg fails."""
    argv = [
        ffmpeg, "-nostdin", "-hide_banner", "-loglevel", "error",
        "-i", str(src), "-map", "0:a:0", "-c", "copy", "-movflags", "+faststart",
        "-f", "mp4", "-y", str(out),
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
        raise Mp4Error(f"ffmpeg could not remux the file: {detail[0][:200]}")
