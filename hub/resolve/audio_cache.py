"""The shared audio cache and the ``cache`` resolver (phase 2).

Entry point ``hub.resolve.audio_cache:AudioCacheResolver``. Layout under ``root``
(normally ``<data_dir>/audio``):

- ``<source>/<Artist(s)> - <Title> (<Mix>) [<source id>].<ext>``: complete files, one per
  distinct content (SHA-256), in the format the source delivered (``filenames.py``):
  ``youtube/``, ``beatport/`` or ``other/``, named from the source's own metadata. The
  ``audio_manifest`` row stores that path relative to ``root``; ``audio_links`` points any
  number of track refs at one file. Lookups go by track ref and content hash, never by
  name. Files are tagged with that metadata (mutagen, no re-encode) when they carry no
  title yet, before they are hashed.
- ``<sha256[:2]>/<sha256>.<ext>``: the content-addressed layout of earlier versions.
  ``start()`` moves such files to the readable layout (``_migrate_layout``): the new name
  is recorded first, then the file moved, so an interrupted run is finished by the next.
- ``.work/<random>/``: scratch directories for acquiring resolvers (``work_dir()``). They
  live on the cache's filesystem, so ``store()`` is a rename, not a copy.
- ``.partial/<fill id>.<ext>``: progressive fills in flight. They never survive a restart.
  A *transient* fill (the stream-on-load M4A) is never stored: its file is served while it
  is written and for ``TRANSIENT_KEEP_S`` after, then deleted.

Engine was promised an exact byte count, so every source re-checks the file's size when it
opens it, and a file that vanished or changed size is treated as missing (its manifest row
is dropped). A progressive fill (``begin_fill``) is served while it downloads: its source
reports the final size at once and readers wait for bytes as the writer appends them, the
pattern the SoundCloud EAAS source uses for slow media.

Windows refuses to rename or delete a file while any handle has it open. Readers of a fill
therefore never keep the partial file open across a wait or a ``yield`` (each read opens,
reads and closes in a worker thread), and publishing waits for in-flight reads to drain.
"""

from __future__ import annotations

import asyncio
import contextlib
import errno
import hashlib
import logging
import math
import os
import re
import shutil
import sqlite3
import stat
import struct
import sys
import tempfile
import threading
import time
import uuid
from collections import OrderedDict
from collections.abc import (
    AsyncGenerator,
    AsyncIterator,
    Awaitable,
    Callable,
    Coroutine,
    Iterator,
)
from datetime import UTC, datetime
from pathlib import Path
from typing import IO, Any, Literal, TypeVar, cast

import aiosqlite
import mutagen
from mutagen.aiff import AIFF
from mutagen.flac import FLAC
from mutagen.mp3 import MP3
from mutagen.mp4 import MP4
from mutagen.oggvorbis import OggVorbis
from mutagen.wave import WAVE

from hub.core.clock import Clock
from hub.core.models import Track
from hub.resolve import filenames
from hub.resolve.base import (
    AUDIO_EXTENSIONS,
    CHUNK_SIZE,
    MAX_FILE_SIZE,
    MIME_TYPES,
    AcquisitionFailed,
    AudioCacheAPI,
    AudioExt,
    AudioSource,
    BaseResolver,
    CachedAudio,
    FileAudioSource,
    NotAcquirable,
    ResolverContext,
    SourceChanged,
)
from hub.storage.db import Database

T = TypeVar("T")

RESOLVER_ID = "cache"
WORK_DIR = ".work"
PARTIAL_DIR = ".partial"

RECENT_USE_S = 600.0  # gc never evicts a file used this recently
TOUCH_INTERVAL_S = 60.0  # last_used_at is written at most this often per file
STALE_WORK_S = 3600.0  # work dirs untouched this long are leftovers
PARTIAL_GRACE_S = 60.0  # gc leaves younger .partial entries alone (a fill starting now)
VERIFY_TIMEOUT_S = 120.0
READER_DRAIN_S = 30.0  # longest wait for in-flight partial reads before publish/delete
HASH_CHUNK = 1024 * 1024
FILLS_REMEMBERED = 1024  # finished fill ids kept so their locators can still be reopened
MAX_SWEEP_ENTRIES = 10_000
MAX_MP4_BOXES = 100_000  # top-level boxes walked in a fragmented MP4
MAX_MP4_BOX_READ = 16 * 1024 * 1024  # the trun of a 250 MB file is a few MB
TRANSIENT_KEEP_S = 600.0  # a finished transient fill stays readable this long

FillState = Literal["filling", "publishing", "done", "failed"]

_SHA_RE = re.compile(r"[0-9a-f]{64}")
_SHARD_RE = re.compile(r"[0-9a-f]{2}")
_FILE_RE = re.compile(r"([0-9a-f]{2})/([0-9a-f]{64})\.(mp3|m4a|flac|wav|aiff|ogg)")
# The readable layout: one name (no separators, no drive or stream colon) in a source dir.
_NAMED_RE = re.compile(
    r"(youtube|beatport|other)/([^/\\:\x00-\x1f]+\.(?:mp3|m4a|flac|wav|aiff|ogg))"
)
# Windows retries: renames and deletes fail while a reader or a virus scanner has the file
# open for a moment.
_RETRY_DELAYS_S = (0.02, 0.05, 0.1, 0.25, 0.5)
_ERROR_NOT_SAME_DEVICE = 17  # winerror for a rename across volumes

# The format-specific parser for each ext, so a file is checked as what it claims to be.
# Ogg means Vorbis: Engine does not play Opus, whatever the container.
_PARSERS: dict[str, Callable[[str], Any]] = {
    "mp3": MP3,
    "m4a": MP4,
    "flac": FLAC,
    "wav": WAVE,
    "aiff": AIFF,
    "ogg": OggVorbis,
}

_COUNTS_SQL = (
    "SELECT (SELECT count(*) FROM audio_manifest),"
    " (SELECT coalesce(sum(size), 0) FROM audio_manifest),"
    " (SELECT count(*) FROM audio_links)"
)
_LINK_SQL = (
    "INSERT INTO audio_links (track_ref, sha256, via, confidence, linked_at)"
    " VALUES (?, ?, ?, ?, ?)"
    " ON CONFLICT (track_ref) DO UPDATE SET sha256 = excluded.sha256, via = excluded.via,"
    " confidence = excluded.confidence, linked_at = excluded.linked_at"
)
_LINKED_SQL = (
    "SELECT m.sha256, m.file, m.size, m.ext, m.source, m.acquired_at"
    " FROM audio_links AS l JOIN audio_manifest AS m ON m.sha256 = l.sha256"
    " WHERE l.track_ref = ?"
)
_USED_SQL = (
    "UPDATE audio_manifest SET last_used_at = max(coalesce(last_used_at, 0), ?) WHERE sha256 = ?"
)


# --------------------------------------------------------------------------------------
# Blocking helpers (always called through asyncio.to_thread)
# --------------------------------------------------------------------------------------


def probe_audio(path: Path, ext: str) -> float | None:
    """A positive duration in seconds when ``path`` parses as ``ext`` audio Engine plays,
    else None. A fragmented MP4 counts the fragments only when its ``moov`` holds no
    samples. Blocking."""
    parser = _PARSERS.get(ext)
    if parser is None:
        return None
    try:
        info = parser(os.fspath(path)).info
        length = float(info.length)
        if ext == "m4a":
            # Without a sound track mutagen reports the movie's length (a video-only
            # file); Engine plays AAC (and ALAC) in MP4, not Opus, AC-3 or FLAC.
            codec = str(getattr(info, "codec", "")).lower()
            if not (codec.startswith("mp4a") or codec == "alac"):
                return None
            if length <= 0:
                length = fragmented_mp4_seconds(path)
    except Exception:  # mutagen raises many types on garbage
        return None
    if not math.isfinite(length) or length <= 0:
        return None
    return length


def fragmented_mp4_seconds(path: Path) -> float:
    """Seconds of sound in the movie fragments (``moof`` boxes) of an MP4 file; 0.0 when
    it has none. Fragmented (DASH) files such as YouTube's audio streams declare no
    duration in their ``moov``, so mutagen reports 0 s for them. Blocking."""
    with path.open("rb") as fh:
        end = os.fstat(fh.fileno()).st_size
        track: tuple[int, int, int] | None = None  # track id, timescale, trex duration
        ticks = walked = 0
        for count, (kind, body, stop) in enumerate(_mp4_boxes(fh, 0, end)):
            if count >= MAX_MP4_BOXES:
                return 0.0
            if kind == b"moov" and track is None:
                track = _mp4_sound_track(fh, body, stop)
            elif kind == b"moof" and track is not None:
                ticks += _moof_ticks(fh, body, stop, track[0], track[2])
            walked = stop
    if walked != end:  # cut off inside a box: the fragments cannot all be there
        return 0.0
    return ticks / track[1] if track is not None and ticks > 0 else 0.0


def _mp4_boxes(fh: IO[bytes], start: int, end: int) -> Iterator[tuple[bytes, int, int]]:
    """``(type, payload start, box end)`` of the boxes in ``start..end``, up to the first
    one that does not fit."""
    pos = start
    while pos + 8 <= end:
        fh.seek(pos)
        head = fh.read(16)
        if len(head) < 8:
            return
        size, kind = struct.unpack(">I4s", head[:8])
        body = pos + 8
        if size == 1:
            if len(head) < 16:
                return
            size = struct.unpack(">Q", head[8:16])[0]
            body = pos + 16
        elif size == 0:
            size = end - pos
        if size < body - pos or pos + size > end:
            return
        yield kind, body, pos + size
        pos += size


def _mp4_payload(fh: IO[bytes], start: int, stop: int) -> bytes:
    if stop - start > MAX_MP4_BOX_READ:
        raise ValueError(f"MP4 box of {stop - start} bytes")
    fh.seek(start)
    return _read_exactly(fh, stop - start)


def _full_box_u32(data: bytes, v0_offset: int, v1_offset: int) -> int | None:
    """A 32-bit field of a version 0/1 full box (tkhd track id, mdhd timescale)."""
    offset = v1_offset if data[:1] == b"\x01" else v0_offset
    return struct.unpack_from(">I", data, offset)[0] if len(data) >= offset + 4 else None


def _mp4_sound_track(fh: IO[bytes], start: int, stop: int) -> tuple[int, int, int] | None:
    """(track id, media timescale, trex default sample duration) of the first sound track
    in a ``moov``."""
    found: tuple[int, int] | None = None
    trex: dict[int, int] = {}
    for kind, body, end in _mp4_boxes(fh, start, stop):
        if kind == b"trak" and found is None:
            track_id = timescale = None
            sound = False
            for sub, sub_body, sub_end in _mp4_boxes(fh, body, end):
                if sub == b"tkhd":
                    track_id = _full_box_u32(_mp4_payload(fh, sub_body, sub_end), 12, 20)
                elif sub == b"mdia":
                    for leaf, leaf_body, leaf_end in _mp4_boxes(fh, sub_body, sub_end):
                        if leaf == b"hdlr":
                            sound = _mp4_payload(fh, leaf_body, leaf_end)[8:12] == b"soun"
                        elif leaf == b"mdhd":
                            data = _mp4_payload(fh, leaf_body, leaf_end)
                            timescale = _full_box_u32(data, 12, 20)
            if sound and track_id is not None and timescale:
                found = (track_id, timescale)
        elif kind == b"mvex":
            for sub, sub_body, sub_end in _mp4_boxes(fh, body, end):
                data = _mp4_payload(fh, sub_body, sub_end) if sub == b"trex" else b""
                if len(data) >= 16:
                    track_id, _, duration = struct.unpack_from(">III", data, 4)
                    trex[track_id] = duration
    return None if found is None else (found[0], found[1], trex.get(found[0], 0))


def _moof_ticks(fh: IO[bytes], start: int, stop: int, track_id: int, default: int) -> int:
    """Sum of the sample durations a ``moof`` holds for ``track_id``, in media ticks."""
    ticks = 0
    for kind, body, end in _mp4_boxes(fh, start, stop):
        if kind != b"traf":
            continue
        ours, duration = False, default
        for sub, sub_body, sub_end in _mp4_boxes(fh, body, end):
            if sub == b"tfhd":  # always the first box of a traf
                data = _mp4_payload(fh, sub_body, sub_end)
                if len(data) < 8:
                    break
                flags = int.from_bytes(data[1:4], "big")
                ours = struct.unpack_from(">I", data, 4)[0] == track_id
                offset = 8 + (8 if flags & 0x01 else 0) + (4 if flags & 0x02 else 0)
                if flags & 0x08 and len(data) >= offset + 4:
                    duration = struct.unpack_from(">I", data, offset)[0]
            elif sub == b"trun" and ours:
                ticks += _trun_ticks(_mp4_payload(fh, sub_body, sub_end), duration)
    return ticks


def _trun_ticks(data: bytes, default: int) -> int:
    if len(data) < 8:
        return 0
    flags = int.from_bytes(data[1:4], "big")
    count = struct.unpack_from(">I", data, 4)[0]
    if not flags & 0x100:  # no per-sample durations: all samples take the default
        return count * default
    offset = 8 + (4 if flags & 0x01 else 0) + (4 if flags & 0x04 else 0)
    fields = bin(flags & 0xF00).count("1")  # duration, size, flags, time offset: 4 bytes each
    entries = memoryview(data)[offset : offset + count * fields * 4]
    if len(entries) != count * fields * 4:
        return 0  # truncated
    return sum(entry[0] for entry in struct.iter_unpack(">" + "I" * fields, entries))


def _regular_lstat(path: Path) -> os.stat_result | None:
    """Stat of a regular file (not a symlink, not a directory), or None."""
    try:
        st = os.lstat(path)
    except OSError:
        return None
    return st if stat.S_ISREG(st.st_mode) else None


def _stat_file(path: Path) -> os.stat_result | None:
    try:
        st = os.stat(path)
    except OSError:
        return None
    return st if stat.S_ISREG(st.st_mode) else None


def _retrying(fn: Callable[[], T]) -> T:
    if sys.platform != "win32":
        return fn()
    for delay in _RETRY_DELAYS_S:
        try:
            return fn()
        except PermissionError:
            time.sleep(delay)
    return fn()


def _replace(src: Path, dest: Path) -> None:
    _retrying(lambda: os.replace(src, dest))


def _unlink(path: Path, *, retry: bool = True) -> bool:
    """Delete a file. True when it is gone afterwards (deleted, or already missing)."""

    def remove() -> None:
        path.unlink(missing_ok=True)

    try:
        _retrying(remove) if retry else remove()
    except OSError:
        return False
    return True


def _cross_device(exc: OSError) -> bool:
    return exc.errno == errno.EXDEV or getattr(exc, "winerror", None) == _ERROR_NOT_SAME_DEVICE


def _copy_synced(src: Path, dest: Path) -> tuple[str, int]:
    """Copy ``src`` to the new file ``dest`` and fsync it; returns (sha256, size)."""
    digest = hashlib.sha256()
    size = 0
    with src.open("rb") as fin, dest.open("xb") as fout:
        while chunk := fin.read(HASH_CHUNK):
            digest.update(chunk)
            fout.write(chunk)
            size += len(chunk)
        fout.flush()
        os.fsync(fout.fileno())
    return digest.hexdigest(), size


def _hash_and_sync(path: Path) -> tuple[str, int]:
    """SHA-256 and byte count of ``path``, flushing it to disk on the way (best effort):
    the manifest must never outlive the data it describes after a crash."""
    digest = hashlib.sha256()
    size = 0
    with path.open("rb") as fh:
        while chunk := fh.read(HASH_CHUNK):
            digest.update(chunk)
            size += len(chunk)
    with contextlib.suppress(OSError):
        fd = os.open(path, os.O_RDWR | getattr(os, "O_BINARY", 0))
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
    return digest.hexdigest(), size


def _place(src: Path, dest: Path) -> None:
    """Move ``src`` to ``dest``: a rename, or copy + fsync + rename across filesystems."""
    dest.parent.mkdir(parents=True, exist_ok=True)
    try:
        _replace(src, dest)
        return
    except OSError as exc:
        if not _cross_device(exc):
            raise
    tmp = dest.with_name(f".{dest.name}.{uuid.uuid4().hex}.tmp")
    try:
        _copy_synced(src, tmp)
        _replace(tmp, dest)
    except BaseException:
        _unlink(tmp, retry=False)
        raise
    _unlink(src)


def _drop_duplicate(src: Path, kept: Path) -> None:
    with contextlib.suppress(OSError):
        if os.path.samefile(src, kept):
            return  # the caller handed us the cached file itself
    _unlink(src)


def _read_exactly(fh: IO[bytes], count: int) -> bytes:
    parts: list[bytes] = []
    remaining = count
    while remaining > 0:
        chunk = fh.read(remaining)
        if not chunk:
            break
        parts.append(chunk)
        remaining -= len(chunk)
    return b"".join(parts)


def _write_all(fh: IO[bytes], data: bytes) -> None:
    view = memoryview(data)
    while view:
        written = fh.write(view)
        if not written:
            raise OSError(errno.EIO, "short write")
        view = view[written:]


def _remove_entry(path: Path) -> bool:
    try:
        st = os.lstat(path)
    except FileNotFoundError:
        return True
    except OSError:
        return False
    if stat.S_ISDIR(st.st_mode):
        shutil.rmtree(path, ignore_errors=True)
        return not os.path.lexists(path)
    return _unlink(path, retry=False)


def _newest_mtime(path: Path) -> float | None:
    """Latest mtime of ``path`` and everything below it: a download appending to a file
    inside a work dir does not touch the directory's own mtime."""
    try:
        newest = os.lstat(path).st_mtime
    except OSError:
        return None
    if not path.is_dir() or path.is_symlink():
        return newest
    seen = 0
    for dirpath, dirnames, files in os.walk(path):
        for name in [*dirnames, *files]:
            seen += 1
            if seen > MAX_SWEEP_ENTRIES:
                return newest
            with contextlib.suppress(OSError):
                newest = max(newest, os.lstat(os.path.join(dirpath, name)).st_mtime)
    return newest


def _sweep_work(work_root: Path, older_than: float) -> int:
    """Remove work dirs (and stray files) not modified since ``older_than`` (epoch s)."""
    try:
        entries = list(os.scandir(work_root))
    except OSError:
        return 0
    removed = 0
    for entry in entries[:MAX_SWEEP_ENTRIES]:
        newest = _newest_mtime(Path(entry.path))
        if newest is not None and newest < older_than and _remove_entry(Path(entry.path)):
            removed += 1
    return removed


def _sweep_partials(
    partial_root: Path, is_active: Callable[[str], bool], keep_after: float | None
) -> int:
    """Remove ``.partial`` entries of fills that are not running. ``keep_after`` (epoch s)
    spares entries modified since then: a fill registering right now."""
    try:
        entries = list(os.scandir(partial_root))
    except OSError:
        return 0
    removed = 0
    for entry in entries[:MAX_SWEEP_ENTRIES]:
        if is_active(entry.name):
            continue
        if keep_after is not None:
            try:
                if entry.stat(follow_symlinks=False).st_mtime >= keep_after:
                    continue
            except OSError:
                continue
        if _remove_entry(Path(entry.path)):
            removed += 1
    return removed


def _list_shard_files(root: Path) -> list[str]:
    """Relative paths ("ab/<name>", "youtube/<name>") of every file in the cache's own
    directories: the content-addressed shards and the readable layout's source dirs."""
    found: list[str] = []
    try:
        shards = [
            e
            for e in os.scandir(root)
            if _SHARD_RE.fullmatch(e.name) or e.name in filenames.SOURCE_FOLDERS
        ]
    except OSError:
        return found
    for shard in shards:
        if not shard.is_dir(follow_symlinks=False):
            continue
        try:
            entries = list(os.scandir(shard.path))
        except OSError:
            continue
        found.extend(
            f"{shard.name}/{e.name}" for e in entries if not e.is_dir(follow_symlinks=False)
        )
        if len(found) > MAX_SWEEP_ENTRIES * 10:
            break
    return found


def _as_ext(value: object) -> AudioExt | None:
    return cast(AudioExt, value) if isinstance(value, str) and value in AUDIO_EXTENSIONS else None


def _check_ext(ext: object) -> AudioExt:
    checked = _as_ext(ext)
    if checked is None:
        raise NotAcquirable(f"{ext!r} is not a format Engine plays")
    return checked


def _check_size(size: object, cap: int) -> int:
    if not isinstance(size, int) or isinstance(size, bool) or not 0 < size <= cap:
        raise NotAcquirable(f"size {size!r} is outside 1..{cap} bytes")
    return size


def _check_confidence(confidence: float) -> float:
    if not isinstance(confidence, int | float) or not 0.0 <= confidence <= 1.0:
        raise ValueError(f"confidence must be within 0..1, not {confidence!r}")
    return float(confidence)


def _rel_path(sha256: str, ext: str) -> str:
    """The content-addressed (earlier versions') place of a file."""
    return f"{sha256[:2]}/{sha256}.{ext}"


def _named_rel(track_ref: str, meta: Track | None, ext: str, tag: str | None = None) -> str:
    """The readable layout's place of a file stored under ``track_ref``."""
    folder = filenames.source_folder(track_ref)
    if meta is None:
        name = filenames.file_name([], None, None, track_ref, ext, tag=tag)
    else:
        name = filenames.file_name(meta.artists, meta.title, meta.mix, track_ref, ext, tag=tag)
    return f"{folder}/{name}"


# Tags written into stored files (mutagen's "easy" keys: ID3, MP4 and Vorbis comments).
_TAGGED_EXTS = frozenset({"mp3", "m4a", "flac", "ogg"})


def _tagged_copy(path: Path, ext: str, meta: Track) -> Path | None:
    """A copy of ``path`` tagged with ``meta``'s title, artists and album, next to it, or
    None when there is nothing to do (the file has a title already, a format without
    tags, a fragmented MP4) or tagging failed. The audio is never touched: mutagen only
    rewrites the tag boxes and frames. Blocking."""
    if ext not in _TAGGED_EXTS or not meta.title:
        return None
    copy = path.with_name(f".tag-{uuid.uuid4().hex}{path.suffix}")
    try:
        if ext == "m4a" and fragmented_mp4_seconds(path) > 0:
            return None  # DASH: mutagen's moof handling is not worth the risk
        existing = mutagen.File(os.fspath(path), easy=True)
        if existing is None or (existing.tags is not None and existing.tags.get("title")):
            return None
        shutil.copyfile(path, copy)
        audio = mutagen.File(os.fspath(copy), easy=True)
        if audio is None:
            raise ValueError("unreadable copy")
        if audio.tags is None:
            audio.add_tags()
        title = meta.title
        if meta.mix and meta.mix.casefold() not in title.casefold():
            title = f"{title} ({meta.mix})"
        audio["title"] = title
        if meta.artists:
            audio["artist"] = ", ".join(meta.artists)
        if meta.album:
            audio["album"] = meta.album
        audio.save()
        if probe_audio(copy, ext) is None:
            raise ValueError("the tagged copy does not parse")
    except Exception:
        _unlink(copy, retry=False)
        return None
    return copy


def _remove_empty_shards(root: Path) -> None:
    with contextlib.suppress(OSError):
        for entry in os.scandir(root):
            if _SHARD_RE.fullmatch(entry.name) and entry.is_dir(follow_symlinks=False):
                with contextlib.suppress(OSError):
                    os.rmdir(entry.path)  # only when empty


# --------------------------------------------------------------------------------------
# Progressive fills
# --------------------------------------------------------------------------------------


class CacheFill:
    """A cache entry being written whose final size is known up front (``FillHandle``).

    ``write()`` appends in order (one write at a time, in a worker thread) and keeps an
    incremental SHA-256, so ``finish()`` needs no second pass over the file.
    """

    def __init__(
        self,
        cache: AudioCache,
        *,
        fill_id: str,
        track_ref: str,
        size: int,
        ext: AudioExt,
        source: str,
        via: str,
        partial: Path,
        meta: Track | None = None,
        transient: bool = False,
    ) -> None:
        self._cache = cache
        self.fill_id = fill_id
        self.track_ref = track_ref
        self.ext: AudioExt = ext
        self.source = source
        self.via = via
        self.partial = partial
        self.meta = meta
        # Served, never stored: finish() leaves the file where it is (see AudioCache).
        self.transient = transient
        self.state: FillState = "filling"
        self.reason: str | None = None
        self.final_path: Path | None = None
        self.sha256: str | None = None
        self.result: CachedAudio | None = None
        self.last_progress = cache.clock.monotonic()
        self._size = size
        self._written = 0
        self._hasher = hashlib.sha256()
        self._fh: IO[bytes] | None = None
        self._fh_lock = threading.Lock()  # the file handle, shared by write/close threads
        self._write_lock = asyncio.Lock()  # keeps writes in call order
        self._changed = asyncio.Event()
        # Reads of the partial file are counted inside the worker threads themselves, so a
        # read cancelled while still queued is never counted and one that runs on after
        # its caller left still is. Once closed, no new read opens the file.
        self._reads = threading.Condition()
        self._open_reads = 0
        self._reads_closed = False
        self._abort_requested: str | None = None
        self._discard_task: asyncio.Task[None] | None = None

    @property
    def size(self) -> int:
        return self._size

    @property
    def written(self) -> int:
        return self._written

    @property
    def changed(self) -> asyncio.Event:
        """Set (and replaced) whenever bytes arrive or the state changes."""
        return self._changed

    # -- writer --------------------------------------------------------------------------

    async def write(self, chunk: bytes) -> None:
        data = bytes(chunk)
        if not data:
            self._require_filling()
            return
        async with self._write_lock:
            self._require_filling()
            if self._written + len(data) > self._size:
                reason = f"writer sent more than the promised {self._size} bytes"
                await self.abort(reason)
                raise AcquisitionFailed(reason)
            try:
                await asyncio.to_thread(self._write_sync, data)
            except asyncio.CancelledError:
                # The thread may still finish that write: the file no longer matches
                # ``written``, so the fill cannot go on.
                self._fail("the writer was cancelled during a write")
                raise
            except OSError as exc:
                reason = f"writing the fill failed: {exc}"
                await self.abort(reason)
                raise AcquisitionFailed(reason) from exc
            self._require_filling()  # aborted while the write ran
            self._written += len(data)
            self.last_progress = self._cache.clock.monotonic()
            self._notify()

    async def finish(self) -> CachedAudio:
        async with self._write_lock:
            if self.state == "done" and self.result is not None:
                return self.result
            self._require_filling()
            if self._written != self._size:
                reason = f"short fill: {self._written} of {self._size} bytes written"
                await self.abort(reason)
                raise AcquisitionFailed(reason)
            try:
                await asyncio.to_thread(self._close_sync, True)
            except asyncio.CancelledError:
                self._fail("cancelled while finishing")
                raise
            except OSError as exc:
                reason = f"flushing the fill failed: {exc}"
                await self.abort(reason)
                raise AcquisitionFailed(reason) from exc
            # An abort() that landed while a thread was busy wins until publishing starts.
            self._require_filling()
            if self.transient:
                return self._finish_transient()
            if self._cache.verify_audio:
                try:
                    playable = await self._cache.verify(self.partial, self.ext)
                except BaseException as exc:
                    self._fail(f"checking the audio failed: {exc!r}")
                    raise
                self._require_filling()
                if not playable:
                    reason = f"not a playable {self.ext} file"
                    await self.abort(reason)
                    raise NotAcquirable(reason)
            sha256 = self._hasher.hexdigest()
            # No reader may hold the partial file open while it is renamed (Windows):
            # readers wait for "done" and then continue from the published file.
            self.state = "publishing"
            self._notify()
            try:
                await asyncio.to_thread(self._close_reads_sync)
                cached = await self._cache.publish(
                    self.partial,
                    sha256=sha256,
                    size=self._size,
                    ext=self.ext,
                    source=self.source,
                    via=self.via,
                    track_ref=self.track_ref,
                    confidence=1.0,
                    meta=self.meta,
                )
            except asyncio.CancelledError:
                self._fail("cancelled while publishing", force=True)
                raise
            except Exception as exc:
                reason = f"publishing the fill failed: {exc}"
                self._fail(reason, force=True)
                await self._await_discard()
                raise AcquisitionFailed(reason) from exc
            if self._abort_requested is not None:
                self._cache.log.info(
                    "audio cache: fill of %s was already published when it was aborted (%s)",
                    self.track_ref,
                    self._abort_requested,
                )
            self.sha256 = cached.sha256
            self.final_path = cached.path
            self.result = cached
            self.state = "done"
            self._cache.fill_ended(self)
            self._notify()
            return cached

    def _finish_transient(self) -> CachedAudio:
        """A transient fill is complete: readers go on from the partial file itself, which
        is never published and is deleted ``TRANSIENT_KEEP_S`` later."""
        self.sha256 = self._hasher.hexdigest()
        self.final_path = self.partial
        self.result = CachedAudio(
            sha256=self.sha256,
            path=self.partial,
            size=self._size,
            ext=self.ext,
            source=self.source,
            acquired_at=datetime.fromtimestamp(self._cache.clock.time(), UTC),
        )
        self.state = "done"
        self._cache.fill_ended(self)
        self._notify()
        return self.result

    async def discard_transient(self) -> None:
        """Delete a finished transient fill's file (no new reader can open it after)."""
        if not await asyncio.to_thread(self._discard_sync):
            self._cache.log.debug("audio cache: %s is still in use; gc removes it", self.partial)

    async def abort(self, reason: str) -> None:
        """Drop the fill; waiting readers get ``SourceChanged``. Too late once ``finish()``
        is publishing: the verified file is kept."""
        self._fail(reason)
        await self._await_discard()

    async def _await_discard(self) -> None:
        task = self._discard_task
        if task is not None and not task.done():
            with contextlib.suppress(Exception):
                await asyncio.shield(task)

    def _require_filling(self) -> None:
        if self.state != "filling":
            detail = f": {self.reason}" if self.reason else ""
            raise AcquisitionFailed(f"the fill of {self.track_ref} is {self.state}{detail}")

    def _fail(self, reason: str, *, force: bool = False) -> None:
        if self.state in ("done", "failed"):
            return
        if self.state == "publishing" and not force:
            self._abort_requested = reason
            return
        self.state = "failed"
        self.reason = reason
        self._cache.fill_ended(self)
        self._notify()
        self._cache.log.info("audio cache: fill of %s aborted: %s", self.track_ref, reason)
        self._discard_task = self._cache.spawn(self._discard(), name=f"fill-discard-{self.fill_id}")

    async def _discard(self) -> None:
        if not await asyncio.to_thread(self._discard_sync):
            self._cache.log.debug("audio cache: %s is still in use; gc removes it", self.partial)

    def _notify(self) -> None:
        changed, self._changed = self._changed, asyncio.Event()
        changed.set()

    # -- blocking parts (worker threads) -------------------------------------------------

    def open_sync(self) -> None:
        with self._fh_lock:
            # begin_fill() was cancelled and its discard may already have run: creating the
            # file now would leak it and its handle.
            if self.state == "failed":
                raise OSError(errno.ECANCELED, "the fill was given up before it started")
            self._fh = self.partial.open("xb", buffering=0)

    def _write_sync(self, data: bytes) -> None:
        with self._fh_lock:
            if self._fh is None:
                raise OSError(errno.EBADF, "the fill file is closed")
            _write_all(self._fh, data)
            self._hasher.update(data)

    def _close_sync(self, sync: bool) -> None:
        with self._fh_lock:
            fh, self._fh = self._fh, None
            if fh is None:
                return
            try:
                if sync:
                    os.fsync(fh.fileno())
            finally:
                fh.close()

    def _discard_sync(self) -> bool:
        self._close_reads_sync()
        with contextlib.suppress(OSError):
            self._close_sync(False)
        return _unlink(self.partial)

    def _close_reads_sync(self) -> bool:
        """Refuse new reads of the partial file and wait (bounded) for running ones."""
        with self._reads:
            self._reads_closed = True
            return self._reads.wait_for(lambda: self._open_reads == 0, READER_DRAIN_S)

    def _read_sync(self, pos: int, count: int) -> bytes | None:
        with self._reads:
            if self._reads_closed:
                return None
            self._open_reads += 1
        try:
            with self.partial.open("rb") as fh:
                fh.seek(pos)
                return _read_exactly(fh, count)
        finally:
            with self._reads:
                self._open_reads -= 1
                self._reads.notify_all()

    # -- readers -------------------------------------------------------------------------

    async def read_partial(self, pos: int, count: int) -> bytes | None:
        """``count`` bytes at ``pos`` from the partial file (the caller checked they were
        written), or None once the fill is publishing or failed. The file is open only
        inside the worker thread, never across a wait or a ``yield``."""
        try:
            data = await asyncio.to_thread(self._read_sync, pos, count)
        except OSError as exc:
            raise SourceChanged(self._broken(f"cannot read the partial file: {exc}")) from exc
        if data is not None and len(data) != count:
            raise SourceChanged(self._broken("the partial file is shorter than written"))
        return data

    def _broken(self, detail: str) -> str:
        if self.state == "failed":
            return f"the fill of {self.track_ref} failed: {self.reason}"
        return f"the fill of {self.track_ref}: {detail}"

    async def wait(self, changed: asyncio.Event) -> None:
        """Wait for ``changed``; abort the fill when its writer has gone quiet too long."""
        try:
            async with asyncio.timeout(self._cache.poll_s):
                await changed.wait()
        except TimeoutError:
            await self.check_stalled()

    async def check_stalled(self) -> bool:
        stall_s = self._cache.fill_stall_timeout_s
        idle = self._cache.clock.monotonic() - self.last_progress
        if self.state == "filling" and idle > stall_s:
            await self.abort(f"stalled: no data for {stall_s:.0f} s")
            return True
        return False


class FillAudioSource:
    """An ``AudioSource`` over a fill in progress: the final size at once, bytes as soon as
    they are written. It follows the fill to its published file, and raises
    ``SourceChanged`` when the fill fails."""

    def __init__(self, fill: CacheFill) -> None:
        self._fill = fill
        self.size = fill.size
        self.ext: AudioExt = fill.ext
        self.mime = MIME_TYPES[fill.ext]

    @property
    def locator(self) -> dict[str, Any]:
        fill = self._fill
        return {
            "fill_id": fill.fill_id,
            "track_ref": fill.track_ref,
            "size": self.size,
            "ext": self.ext,
        }

    async def open_range(self, start: int, end: int) -> AsyncIterator[bytes]:
        if not 0 <= start <= end < self.size:
            raise ValueError(f"bad range {start}-{end} for size {self.size}")
        fill = self._fill
        pos = start
        while pos <= end:
            changed = fill.changed  # taken before the checks, so no wake-up is missed
            if fill.state == "failed":
                raise SourceChanged(f"the fill of {fill.track_ref} failed: {fill.reason}")
            if fill.state == "done":
                if fill.final_path is None:
                    raise SourceChanged(f"the fill of {fill.track_ref} has no file")
                final = FileAudioSource(
                    fill.final_path, size=self.size, ext=self.ext, resolver_id=RESOLVER_ID
                )
                chunks = cast(AsyncGenerator[bytes, None], final.open_range(pos, end))
                async with contextlib.aclosing(chunks):
                    async for chunk in chunks:
                        yield chunk
                return
            if fill.state == "filling" and fill.written > pos:
                count = min(fill.written, end + 1, pos + CHUNK_SIZE) - pos
                data = await fill.read_partial(pos, count)
                if data is not None:
                    pos += len(data)
                    yield data
                    continue
            await fill.wait(changed)


# --------------------------------------------------------------------------------------
# The cache
# --------------------------------------------------------------------------------------


class AudioCache:
    """Content-addressed audio files under ``root`` plus the manifest tables
    (``AudioCacheAPI``). Call ``start()`` once before use and ``close()`` at shutdown."""

    def __init__(
        self,
        db: Database,
        root: Path,
        clock: Clock,
        *,
        max_bytes: int = 20 * 1024**3,
        verify_audio: bool = True,
        log: logging.Logger | None = None,
        fill_stall_timeout_s: float = 300.0,
        auto_gc: bool = True,
        max_file_size: int = MAX_FILE_SIZE,
        describe: Callable[[str], Awaitable[Track | None]] | None = None,
        tag_files: bool = True,
    ) -> None:
        """``describe(track_ref)`` (normally ``Catalog.get``) gives the metadata a file is
        named and tagged with when the storing resolver passes none."""
        if max_bytes <= 0:
            raise ValueError("max_bytes must be positive")
        self._db = db
        self.root = Path(os.path.abspath(root))
        self._work_root = self.root / WORK_DIR
        self._partial_root = self.root / PARTIAL_DIR
        self.clock = clock
        self.max_bytes = max_bytes
        # Pass min(MAX_FILE_SIZE, eaas.max_file_size): a file the chain would refuse to hand
        # to Engine is not worth caching.
        self.max_file_size = max(1, min(max_file_size, MAX_FILE_SIZE))
        self.verify_audio = verify_audio
        self.log = log or logging.getLogger(__name__)
        self.fill_stall_timeout_s = fill_stall_timeout_s
        self.poll_s = min(5.0, max(0.05, fill_stall_timeout_s / 4))
        self._auto_gc = auto_gc
        self._describe = describe
        self.tag_files = tag_files
        # Held while a file is placed or deleted together with its manifest row, so gc,
        # store and the vanished-file cleanup never interleave on one sha256.
        self._publish_lock = asyncio.Lock()
        self._gc_lock = asyncio.Lock()
        self._fills: dict[str, CacheFill] = {}  # active fills by track ref
        self._fills_by_id: dict[str, CacheFill] = {}
        self._active_partials: set[str] = set()  # file names under .partial, read by gc
        self._published: OrderedDict[str, str] = OrderedDict()  # fill id -> sha256
        self._failed: OrderedDict[str, None] = OrderedDict()  # fill ids that failed
        self._last_used: dict[str, float] = {}  # sha256 -> clock.time() of the last hit
        self._touched: dict[str, float] = {}  # sha256 -> clock.monotonic() of the last write
        self._evicting: set[str] = set()
        self._forgetting: set[str] = set()
        self._tasks: set[asyncio.Task[Any]] = set()
        self._gc_task: asyncio.Task[Any] | None = None
        # Finished transient fills: fill id -> the timer that deletes the file.
        self._transient_timers: dict[str, asyncio.TimerHandle] = {}
        self.transient_keep_s = TRANSIENT_KEEP_S
        self._files = 0
        self._bytes = 0
        self._links = 0

    # -- lifecycle -----------------------------------------------------------------------

    async def start(self) -> None:
        """Create the directories, move files of the content-addressed layout to the
        readable one, and remove leftovers of a previous run: every partial fill, and work
        dirs older than an hour."""
        await asyncio.to_thread(self._make_dirs)
        try:
            moved = await self._migrate_layout()
        except (OSError, sqlite3.Error):
            self.log.exception("audio cache: moving files to the readable layout failed")
        else:
            if moved:
                self.log.info("audio cache: moved %d file(s) to the readable layout", moved)
        partials = await asyncio.to_thread(
            _sweep_partials, self._partial_root, self._is_active_partial, None
        )
        work = await asyncio.to_thread(_sweep_work, self._work_root, time.time() - STALE_WORK_S)
        if partials or work:
            self.log.info(
                "audio cache: removed %d partial fill(s) and %d stale work dir(s)", partials, work
            )
        row = await self._db.fetchone(_COUNTS_SQL)
        if row is not None:
            self._files, self._bytes, self._links = int(row[0]), int(row[1]), int(row[2])

    async def close(self) -> None:
        """Abort running fills and finish background bookkeeping (call before closing the
        database)."""
        for fill in list(self._fills_by_id.values()):
            await fill.abort("the audio cache is closing")
        for timer in self._transient_timers.values():
            timer.cancel()
        self._transient_timers.clear()
        for fill in list(self._fills_by_id.values()):
            if fill.transient and fill.state == "done":
                self._fills_by_id.pop(fill.fill_id, None)
                self._active_partials.discard(fill.partial.name)
                await fill.discard_transient()
        with contextlib.suppress(TimeoutError):
            await self.wait_idle(timeout=5.0)
        tasks = list(self._tasks)
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.wait(tasks, timeout=2.0)

    async def wait_idle(self, timeout: float | None = None) -> None:
        """Wait for background bookkeeping (last-used writes, cleanups, gc) to finish."""
        async with asyncio.timeout(timeout):
            while self._tasks:
                await asyncio.wait(list(self._tasks))

    def _make_dirs(self) -> None:
        for path in (self.root, self._work_root, self._partial_root):
            path.mkdir(parents=True, exist_ok=True)

    def spawn(self, coro: Coroutine[Any, Any, Any], *, name: str) -> asyncio.Task[Any]:
        """Run bookkeeping in the background: referenced until done, failures logged."""
        task = asyncio.get_running_loop().create_task(coro, name=name)
        self._tasks.add(task)
        task.add_done_callback(self._task_done)
        return task

    def _task_done(self, task: asyncio.Task[Any]) -> None:
        self._tasks.discard(task)
        if task.cancelled():
            return
        exc = task.exception()
        if exc is not None:
            self.log.warning(
                "audio cache: background task %s failed: %s", task.get_name(), exc, exc_info=exc
            )

    # -- AudioCacheAPI -------------------------------------------------------------------

    def work_dir(self) -> Path:
        """A new, empty, unique directory under ``.work``; the caller removes it."""
        self._work_root.mkdir(parents=True, exist_ok=True)
        return Path(tempfile.mkdtemp(prefix="w-", dir=self._work_root))

    async def lookup(self, track_ref: str) -> AudioSource | None:
        fill = self._fills.get(track_ref)
        if fill is not None:
            return FillAudioSource(fill)
        row = await self._db.fetchone(_LINKED_SQL, (track_ref,))
        if row is None:
            return None
        return await self._open_row(row["sha256"], row["file"], row["size"], row["ext"])

    async def info(self, track_ref: str) -> CachedAudio | None:
        row = await self._db.fetchone(_LINKED_SQL, (track_ref,))
        if row is None or row["sha256"] in self._evicting:
            return None
        ext = _as_ext(row["ext"])
        path = self._path_for(row["file"])
        st = None if path is None or ext is None else await asyncio.to_thread(_stat_file, path)
        if path is None or ext is None or st is None or st.st_size != row["size"]:
            self._report_broken(row["sha256"], row["file"], st)
            return None
        return CachedAudio(
            sha256=row["sha256"],
            path=path,
            size=row["size"],
            ext=ext,
            source=row["source"],
            acquired_at=datetime.fromtimestamp(row["acquired_at"], UTC),
        )

    async def store(
        self,
        track_ref: str,
        file: Path,
        *,
        ext: AudioExt,
        source: str,
        via: str,
        confidence: float = 1.0,
        meta: Track | None = None,
    ) -> CachedAudio:
        """``meta``: the source's own metadata for the file's name and tags (None: what
        ``describe(track_ref)`` knows)."""
        ext = _check_ext(ext)
        confidence = _check_confidence(confidence)
        path = Path(file)
        st = await asyncio.to_thread(_regular_lstat, path)
        if st is None:
            raise NotAcquirable(f"{path.name} is not a regular file")
        _check_size(st.st_size, self.max_file_size)
        if self.verify_audio and not await self.verify(path, ext):
            raise NotAcquirable(f"not a playable {ext} file")
        meta = meta if meta is not None else await self._metadata(track_ref)
        original = path
        if self.tag_files and meta is not None and not self._in_cache(path):
            tagged = await asyncio.to_thread(_tagged_copy, path, ext, meta)
            if tagged is not None:
                tagged_st = await asyncio.to_thread(_regular_lstat, tagged)
                if tagged_st is not None and tagged_st.st_size <= self.max_file_size:
                    path, st = tagged, tagged_st
                else:
                    await asyncio.to_thread(_unlink, tagged)
        staged = path
        try:
            if not await asyncio.to_thread(self._same_filesystem, path):
                # Copy onto the cache's filesystem first, so no lock is held during it.
                staged = self._work_root / f"stage-{uuid.uuid4().hex}.{ext}"
                sha256, size = await asyncio.to_thread(_copy_synced, path, staged)
            else:
                sha256, size = await asyncio.to_thread(_hash_and_sync, path)
        except BaseException as exc:
            if staged != path:
                await asyncio.to_thread(_unlink, staged)
            if path != original:
                await asyncio.to_thread(_unlink, path)
            if isinstance(exc, OSError):
                raise AcquisitionFailed(f"could not read {path.name}: {exc}") from exc
            raise
        try:
            if size != st.st_size:
                raise AcquisitionFailed(f"{path.name} changed while it was being stored")
            cached = await self.publish(
                staged,
                sha256=sha256,
                size=size,
                ext=ext,
                source=source,
                via=via,
                track_ref=track_ref,
                confidence=confidence,
                meta=meta,
            )
        finally:
            if staged != path:
                await asyncio.to_thread(_unlink, staged)
            if path != original:
                await asyncio.to_thread(_unlink, path)  # gone already when it was renamed
        if staged != path or path != original:
            await asyncio.to_thread(_unlink, original)
        self.log.info("audio cache: stored %s (%d bytes, %s) from %s", track_ref, size, ext, source)
        return cached

    async def link(self, track_ref: str, sha256: str, *, via: str, confidence: float = 1.0) -> None:
        confidence = _check_confidence(confidence)
        digest = sha256.lower() if isinstance(sha256, str) else ""
        if not _SHA_RE.fullmatch(digest):
            raise ValueError(f"not a sha256: {sha256!r}")
        # Under the publish lock, so an eviction of that file cannot run between the check
        # and the insert and cascade the new link away.
        async with self._publish_lock:
            now = self.clock.time()
            async with self._db.transaction() as conn:
                rows = list(
                    await conn.execute_fetchall(
                        "SELECT 1 FROM audio_manifest WHERE sha256 = ?", (digest,)
                    )
                )
                if not rows:
                    raise ValueError(f"no cached audio with sha256 {digest}")
                await conn.execute(_LINK_SQL, (track_ref, digest, via, confidence, now))
                # Just linked is just used: gc must not evict it (and the link) next.
                await conn.execute(_USED_SQL, (now, digest))
                counts = await self._counts(conn)
        self._set_counts(counts)

    async def link_of(self, track_ref: str) -> tuple[str, float] | None:
        """``(via, confidence)`` of ``track_ref``'s link, or None."""
        row = await self._db.fetchone(
            "SELECT via, confidence FROM audio_links WHERE track_ref = ?", (track_ref,)
        )
        return None if row is None else (str(row["via"]), float(row["confidence"]))

    async def original_of(self, track_ref: str, *, not_ext: str) -> CachedAudio | None:
        """The newest complete file stored under ``track_ref`` (``audio_manifest.track_ref``)
        whose format is not ``not_ext``, if it is still there."""
        rows = await self._db.fetchall(
            "SELECT sha256, file, size, ext, source, acquired_at FROM audio_manifest"
            " WHERE track_ref = ? AND ext <> ? ORDER BY acquired_at DESC",
            (track_ref, not_ext),
        )
        for row in rows:
            ext, path = _as_ext(row["ext"]), self._path_for(row["file"])
            if ext is None or path is None or row["sha256"] in self._evicting:
                continue
            st = await asyncio.to_thread(_stat_file, path)
            if st is None or st.st_size != row["size"]:
                continue
            return CachedAudio(
                sha256=row["sha256"],
                path=path,
                size=row["size"],
                ext=ext,
                source=row["source"],
                acquired_at=datetime.fromtimestamp(row["acquired_at"], UTC),
            )
        return None

    async def discard(self, sha256: str) -> bool:
        """Delete a cached file and its manifest row when no track links to it any more.
        True when it is gone."""
        async with self._publish_lock:
            linked = await self._db.fetchval(
                "SELECT count(*) FROM audio_links WHERE sha256 = ?", (sha256,), 0
            )
            if linked:
                return False
            row = await self._db.fetchone(
                "SELECT file FROM audio_manifest WHERE sha256 = ?", (sha256,)
            )
            if row is None:
                return True
            path = self._path_for(row["file"])
            if path is not None and not await asyncio.to_thread(_unlink, path):
                return False
            async with self._db.transaction() as conn:
                await conn.execute("DELETE FROM audio_manifest WHERE sha256 = ?", (sha256,))
                counts = await self._counts(conn)
            self._set_counts(counts)
        self._last_used.pop(sha256, None)
        self._touched.pop(sha256, None)
        return True

    async def begin_fill(
        self,
        track_ref: str,
        *,
        size: int,
        ext: AudioExt,
        source: str,
        via: str,
        register: bool = True,
        meta: Track | None = None,
        transient: bool = False,
    ) -> CacheFill:
        """``register=False``: ``lookup(track_ref)`` does not see the fill (it is reopened
        by its locator only) and it may run beside a registered one; stream on load uses
        that, so the acquisition it waits for never mistakes the stream for the audio.
        ``transient``: the file is served, never stored (the stream-on-load M4A); it is
        always unregistered. ``meta``: as for ``store()``."""
        ext = _check_ext(ext)
        size = _check_size(size, self.max_file_size)
        register = register and not transient
        if register and track_ref in self._fills:
            raise AcquisitionFailed("already filling")
        fill_id = uuid.uuid4().hex
        fill = CacheFill(
            self,
            fill_id=fill_id,
            track_ref=track_ref,
            size=size,
            ext=ext,
            source=source,
            via=via,
            partial=self._partial_root / f"{fill_id}.{ext}",
            meta=meta,
            transient=transient,
        )
        # Registered before the file exists, so gc never mistakes it for a leftover.
        if register:
            self._fills[track_ref] = fill
        self._fills_by_id[fill_id] = fill
        self._active_partials.add(fill.partial.name)
        try:
            await asyncio.to_thread(self._partial_root.mkdir, parents=True, exist_ok=True)
            await asyncio.to_thread(fill.open_sync)
        except BaseException as exc:
            # A lookup may already have handed out a source for it: fail it properly.
            fill._fail(f"cannot create the fill file: {exc!r}")
            if isinstance(exc, OSError):
                raise AcquisitionFailed(f"cannot create the fill file: {exc}") from exc
            raise
        self.log.debug("audio cache: filling %s (%d bytes, %s)", track_ref, size, ext)
        return fill

    async def reopen(self, locator: dict[str, Any]) -> AudioSource | None:
        """Sources of complete files reopen by sha256 + size + ext. A progressive source
        reopens to the same fill while it runs, to the complete file once it is published,
        and to None when the fill failed."""
        if not isinstance(locator, dict):
            return None
        size, ext = locator.get("size"), _as_ext(locator.get("ext"))
        if not isinstance(size, int) or isinstance(size, bool) or size <= 0 or ext is None:
            return None
        fill_id = locator.get("fill_id")
        if fill_id is not None:
            return await self._reopen_fill(fill_id, locator.get("track_ref"), size, ext)
        sha256 = locator.get("sha256")
        if not isinstance(sha256, str) or not _SHA_RE.fullmatch(sha256):
            return None
        return await self._open_sha(sha256, size, ext)

    # -- maintenance ---------------------------------------------------------------------

    async def gc(self) -> int:
        """Evict least recently used files until the cache fits in ``max_bytes`` (never one
        used in the last 10 minutes or being filled), then remove orphan files, stale work
        dirs, partial files of fills that are not running, and fills stalled for longer
        than ``fill_stall_timeout_s``. Returns how many files and directories it removed."""
        async with self._gc_lock:
            for fill in list(self._fills_by_id.values()):
                await fill.check_stalled()
            removed = await self._evict()
            removed += await self._sweep_orphans()
            removed += await asyncio.to_thread(
                _sweep_partials,
                self._partial_root,
                self._is_active_partial,
                time.time() - PARTIAL_GRACE_S,
            )
            removed += await asyncio.to_thread(
                _sweep_work, self._work_root, time.time() - STALE_WORK_S
            )
            if removed:
                self.log.info(
                    "audio cache: gc removed %d entries; %d files, %d bytes cached",
                    removed,
                    self._files,
                    self._bytes,
                )
            return removed

    def stats(self) -> dict[str, Any]:
        """For /health."""
        return {
            "files": self._files,
            "bytes": self._bytes,
            "links": self._links,
            "active_fills": len(self._fills),
            "max_bytes": self.max_bytes,
        }

    # -- shared with CacheFill -----------------------------------------------------------

    async def verify(self, path: Path, ext: AudioExt) -> bool:
        try:
            async with asyncio.timeout(VERIFY_TIMEOUT_S):
                return await asyncio.to_thread(probe_audio, path, ext) is not None
        except TimeoutError as exc:
            raise AcquisitionFailed("checking the audio file timed out") from exc

    async def publish(
        self,
        src: Path,
        *,
        sha256: str,
        size: int,
        ext: AudioExt,
        source: str,
        via: str,
        track_ref: str,
        confidence: float,
        meta: Track | None = None,
    ) -> CachedAudio:
        """Move a verified, hashed file into its place in the readable layout (or drop it
        when that content is already cached) and record the manifest row and the link. Disk
        and database errors become ``AcquisitionFailed``."""
        try:
            if meta is None:
                meta = await self._metadata(track_ref)
            result = await self._publish(
                src,
                sha256=sha256,
                size=size,
                ext=ext,
                source=source,
                via=via,
                track_ref=track_ref,
                confidence=confidence,
                meta=meta,
            )
        except (OSError, sqlite3.Error) as exc:
            raise AcquisitionFailed(f"could not add {src.name} to the audio cache: {exc}") from exc
        self._maybe_gc()
        return result

    async def _publish(
        self,
        src: Path,
        *,
        sha256: str,
        size: int,
        ext: AudioExt,
        source: str,
        via: str,
        track_ref: str,
        confidence: float,
        meta: Track | None,
    ) -> CachedAudio:
        async with self._publish_lock:
            row = await self._db.fetchone(
                "SELECT file, size, ext, source, acquired_at FROM audio_manifest WHERE sha256 = ?",
                (sha256,),
            )
            kept = None
            if row is not None and row["size"] == size and _as_ext(row["ext"]) is not None:
                kept = self._path_for(row["file"])
                kept_st = None if kept is None else await asyncio.to_thread(_stat_file, kept)
                if kept_st is None or kept_st.st_size != size:
                    kept = None
            now = self.clock.time()
            rel = ""
            if kept is not None and row is not None:
                await asyncio.to_thread(_drop_duplicate, src, kept)
                result = CachedAudio(
                    sha256=sha256,
                    path=kept,
                    size=size,
                    ext=row["ext"],
                    source=row["source"],
                    acquired_at=datetime.fromtimestamp(row["acquired_at"], UTC),
                )
            else:
                rel = await asyncio.to_thread(self._free_rel, track_ref, meta, ext, sha256)
                dest = self.root / rel
                await asyncio.to_thread(_place, src, dest)
                result = CachedAudio(
                    sha256=sha256,
                    path=dest,
                    size=size,
                    ext=ext,
                    source=source,
                    acquired_at=datetime.fromtimestamp(now, UTC),
                )
            async with self._db.transaction() as conn:
                if row is None:
                    await conn.execute(
                        "INSERT INTO audio_manifest"
                        " (sha256, track_ref, file, size, ext, source, acquired_at)"
                        " VALUES (?, ?, ?, ?, ?, ?, ?) ON CONFLICT (sha256) DO NOTHING",
                        (sha256, track_ref, rel, size, ext, source, now),
                    )
                elif kept is None:
                    # The row's file was missing or broken: point it at the new copy.
                    await conn.execute(
                        "UPDATE audio_manifest SET file = ?, size = ?, ext = ?, source = ?,"
                        " acquired_at = ?, last_used_at = NULL WHERE sha256 = ?",
                        (rel, size, ext, source, now, sha256),
                    )
                else:
                    # Acquired again: as good as a use, or the gc this store may trigger
                    # could evict the old copy (and the new link with it) right away.
                    await conn.execute(_USED_SQL, (now, sha256))
                await conn.execute(_LINK_SQL, (track_ref, sha256, via, confidence, now))
                counts = await self._counts(conn)
        self._set_counts(counts)
        return result

    def _free_rel(self, track_ref: str, meta: Track | None, ext: str, sha256: str) -> str:
        """The readable place for new content: its name, or, when another file has that
        name already (different audio for the same ref), the name tagged with the start of
        its hash. Blocking."""
        rel = _named_rel(track_ref, meta, ext)
        if os.path.lexists(self.root / rel):
            rel = _named_rel(track_ref, meta, ext, tag=sha256[:8])
        return rel

    async def _metadata(self, track_ref: str) -> Track | None:
        """What ``describe`` knows about ``track_ref``; None without it or on failure."""
        if self._describe is None:
            return None
        try:
            return await self._describe(track_ref)
        except Exception:
            self.log.debug("audio cache: no metadata for %s", track_ref, exc_info=True)
            return None

    async def _migrate_layout(self) -> int:
        """Move the files of the content-addressed layout (``ab/<sha256>.<ext>``) to the
        readable one, named from the metadata of the ref they were stored under (else of a
        ref linked to them). Each row first gets its new path, then the file moves: a run
        interrupted in between leaves a row whose file is still at its old place, which the
        next run moves. Sizes, links and last-used times stay, so eviction is unchanged.
        Returns how many files moved."""
        rows = await self._db.fetchall("SELECT sha256, track_ref, file, ext FROM audio_manifest")
        moved = 0
        for row in rows:
            sha256, file, ext = row["sha256"], row["file"], _as_ext(row["ext"])
            if ext is None or not isinstance(sha256, str) or not _SHA_RE.fullmatch(sha256):
                continue
            legacy = self.root / _rel_path(sha256, ext)
            if isinstance(file, str) and _FILE_RE.fullmatch(file):
                if not await asyncio.to_thread(os.path.lexists, legacy):
                    continue  # missing: the first lookup drops the row
                meta = await self._metadata(row["track_ref"])
                if meta is None:
                    for linked in await self._db.fetchall(
                        "SELECT track_ref FROM audio_links WHERE sha256 = ? ORDER BY linked_at",
                        (sha256,),
                    ):
                        meta = await self._metadata(linked["track_ref"])
                        if meta is not None:
                            break
                rel = await asyncio.to_thread(self._free_rel, row["track_ref"], meta, ext, sha256)
                await self._db.execute(
                    "UPDATE audio_manifest SET file = ? WHERE sha256 = ? AND file = ?",
                    (rel, sha256, file),
                )
                file = rel
            target = self._path_for(file)
            if target is None or target == legacy:
                continue
            if not await asyncio.to_thread(os.path.lexists, target) and await asyncio.to_thread(
                os.path.lexists, legacy
            ):
                await asyncio.to_thread(_place, legacy, target)
                moved += 1
        await asyncio.to_thread(_remove_empty_shards, self.root)
        return moved

    def fill_ended(self, fill: CacheFill) -> None:
        if fill.transient and fill.state == "done":
            # Still served from its partial file until the timer deletes it.
            if self._fills.get(fill.track_ref) is fill:
                del self._fills[fill.track_ref]
            self._schedule_transient(fill)
            return
        self._drop_fill(fill)
        if fill.state == "done" and fill.sha256 is not None:
            self._remember(self._published, fill.fill_id, fill.sha256)
        else:
            self._remember(self._failed, fill.fill_id, None)

    def _schedule_transient(self, fill: CacheFill) -> None:
        def expire() -> None:
            self._transient_timers.pop(fill.fill_id, None)
            self._drop_fill(fill)
            self._remember(self._failed, fill.fill_id, None)  # reopens to nothing from now
            self.spawn(fill.discard_transient(), name=f"fill-discard-{fill.fill_id}")

        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            return
        self._transient_timers[fill.fill_id] = loop.call_later(self.transient_keep_s, expire)

    # -- internals -----------------------------------------------------------------------

    def _drop_fill(self, fill: CacheFill) -> None:
        if self._fills.get(fill.track_ref) is fill:
            del self._fills[fill.track_ref]
        self._fills_by_id.pop(fill.fill_id, None)
        self._active_partials.discard(fill.partial.name)

    @staticmethod
    def _remember(store: OrderedDict[str, Any], key: str, value: Any) -> None:
        store[key] = value
        store.move_to_end(key)
        while len(store) > FILLS_REMEMBERED:
            store.popitem(last=False)

    def _is_active_partial(self, name: str) -> bool:
        return name in self._active_partials  # read from a worker thread; set lookups are atomic

    def _in_cache(self, path: Path) -> bool:
        """Whether ``path`` is one of the cache's own files (not a work or fill file)."""
        try:
            rel = Path(os.path.abspath(path)).relative_to(self.root)
        except ValueError:
            return False
        return bool(rel.parts) and rel.parts[0] not in (WORK_DIR, PARTIAL_DIR)

    def _same_filesystem(self, path: Path) -> bool:
        try:
            return os.stat(path).st_dev == os.stat(self._work_root).st_dev
        except OSError:
            return True  # let the rename decide; _place falls back to a copy

    def _path_for(self, rel: object) -> Path | None:
        """The absolute path of a manifest ``file``; None unless it has one of the cache's
        own shapes (``<source>/<name>.<ext>``, or ``ab/<sha256>.<ext>`` of earlier
        versions), so a row never names a path outside the cache."""
        if not isinstance(rel, str):
            return None
        named = _NAMED_RE.fullmatch(rel)
        if named is not None:
            name = named.group(2)
            if name != name.strip() or name.endswith((".", " ")) or name.startswith("."):
                return None
            return self.root / named.group(1) / name
        m = _FILE_RE.fullmatch(rel)
        if m is None or not m.group(2).startswith(m.group(1)):
            return None
        return self.root / m.group(1) / f"{m.group(2)}.{m.group(3)}"

    async def _counts(self, conn: aiosqlite.Connection) -> tuple[int, int, int]:
        row = next(iter(await conn.execute_fetchall(_COUNTS_SQL)))
        return int(row[0]), int(row[1]), int(row[2])

    def _set_counts(self, counts: tuple[int, int, int]) -> None:
        self._files, self._bytes, self._links = counts

    def _maybe_gc(self) -> None:
        if not self._auto_gc or self._bytes <= self.max_bytes:
            return
        if self._gc_task is not None and not self._gc_task.done():
            return
        self._gc_task = self.spawn(self.gc(), name="audio-cache-gc")

    async def _reopen_fill(
        self, fill_id: object, track_ref: object, size: int, ext: AudioExt
    ) -> AudioSource | None:
        if not isinstance(fill_id, str):
            return None
        fill = self._fills_by_id.get(fill_id)
        if fill is not None:
            if fill.size != size or fill.ext != ext:
                return None
            return FillAudioSource(fill)
        if fill_id in self._failed:
            return None
        sha256 = self._published.get(fill_id)
        if sha256 is not None:
            return await self._open_sha(sha256, size, ext)
        # Not seen in this process (the hub restarted): the track's file, if it is the
        # one that fill promised.
        if not isinstance(track_ref, str):
            return None
        row = await self._db.fetchone(_LINKED_SQL, (track_ref,))
        if row is None or row["size"] != size or row["ext"] != ext:
            return None
        return await self._open_row(row["sha256"], row["file"], row["size"], row["ext"])

    async def _open_sha(self, sha256: str, size: int, ext: AudioExt) -> AudioSource | None:
        row = await self._db.fetchone(
            "SELECT file, size, ext FROM audio_manifest WHERE sha256 = ?", (sha256,)
        )
        if row is None or row["size"] != size or row["ext"] != ext:
            return None
        return await self._open_row(sha256, row["file"], row["size"], row["ext"])

    async def _open_row(
        self, sha256: str, file: object, size: int, ext_value: object
    ) -> FileAudioSource | None:
        if sha256 in self._evicting:
            return None
        ext = _as_ext(ext_value)
        path = self._path_for(file)
        if path is None or ext is None:
            self._report_broken(sha256, file, None)
            return None
        # Marked before the stat, so a concurrent gc sees the file as in use.
        self._last_used[sha256] = self.clock.time()
        st = await asyncio.to_thread(_stat_file, path)
        if sha256 in self._evicting:  # an eviction that had already decided won the race
            return None
        if st is None or st.st_size != size:
            self._report_broken(sha256, file, st)
            return None
        self._touch(sha256)
        return FileAudioSource(
            path,
            size=size,
            ext=ext,
            mtime_ns=st.st_mtime_ns,
            resolver_id=RESOLVER_ID,
            extra_locator={"sha256": sha256, "ext": ext},
        )

    def _report_broken(self, sha256: str, file: object, st: os.stat_result | None) -> None:
        """A manifest row whose file is gone or changed: warn, and drop the row in the
        background so the lookup itself stays fast."""
        if sha256 in self._evicting or sha256 in self._forgetting:
            return
        what = "is missing" if st is None else f"has {st.st_size} bytes, not the recorded size"
        self.log.warning("audio cache: %r %s; dropping it from the manifest", file, what)
        self._forgetting.add(sha256)
        self.spawn(self._forget_if_broken(sha256), name="audio-cache-forget")

    async def _forget_if_broken(self, sha256: str) -> None:
        try:
            async with self._publish_lock:
                row = await self._db.fetchone(
                    "SELECT file, size, ext FROM audio_manifest WHERE sha256 = ?", (sha256,)
                )
                if row is None:
                    return
                path = self._path_for(row["file"])
                if path is not None and _as_ext(row["ext"]) is not None:
                    st = await asyncio.to_thread(_stat_file, path)
                    if st is not None and st.st_size == row["size"]:
                        return  # put back in the meantime (a store of the same content)
                    if st is not None:
                        await asyncio.to_thread(_unlink, path)
                async with self._db.transaction() as conn:
                    await conn.execute("DELETE FROM audio_manifest WHERE sha256 = ?", (sha256,))
                    counts = await self._counts(conn)
                self._set_counts(counts)
                self._last_used.pop(sha256, None)
                self._touched.pop(sha256, None)
        finally:
            self._forgetting.discard(sha256)

    def _touch(self, sha256: str) -> None:
        mono = self.clock.monotonic()
        last = self._touched.get(sha256)
        if last is not None and mono - last < TOUCH_INTERVAL_S:
            return
        self._touched[sha256] = mono
        self.spawn(self._write_last_used(sha256, self.clock.time()), name="audio-cache-touch")

    async def _write_last_used(self, sha256: str, when: float) -> None:
        async with self._db.transaction() as conn:
            await conn.execute(_USED_SQL, (when, sha256))

    async def _evict(self) -> int:
        rows = await self._db.fetchall(
            "SELECT sha256, size, coalesce(last_used_at, acquired_at) AS used_at"
            " FROM audio_manifest ORDER BY used_at, acquired_at, sha256"
        )
        total = sum(int(r["size"]) for r in rows)
        if total <= self.max_bytes:
            return 0
        cutoff = self.clock.time() - RECENT_USE_S
        removed = 0
        for candidate in rows:
            if total <= self.max_bytes:
                break
            sha256 = candidate["sha256"]
            if max(candidate["used_at"], self._last_used.get(sha256, 0.0)) >= cutoff:
                continue
            freed = await self._evict_one(sha256, cutoff)
            if freed is None:
                continue
            total -= freed
            removed += 1
        return removed

    async def _evict_one(self, sha256: str, cutoff: float) -> int | None:
        """Delete one file and its manifest row (links cascade). The bytes freed, or None
        when it was used meanwhile or cannot be deleted right now (open on Windows)."""
        async with self._publish_lock:
            row = await self._db.fetchone(
                "SELECT file, size, coalesce(last_used_at, acquired_at) AS used_at"
                " FROM audio_manifest WHERE sha256 = ?",
                (sha256,),
            )
            if row is None:
                return None
            if max(row["used_at"], self._last_used.get(sha256, 0.0)) >= cutoff:
                return None
            self._evicting.add(sha256)
            try:
                path = self._path_for(row["file"])
                if path is not None and not await asyncio.to_thread(_unlink, path, retry=False):
                    self.log.debug("audio cache: %s is in use; not evicted", path)
                    return None
                async with self._db.transaction() as conn:
                    await conn.execute("DELETE FROM audio_manifest WHERE sha256 = ?", (sha256,))
                    counts = await self._counts(conn)
                self._set_counts(counts)
            finally:
                self._evicting.discard(sha256)
            self._last_used.pop(sha256, None)
            self._touched.pop(sha256, None)
            return int(row["size"])

    async def _sweep_orphans(self) -> int:
        listed = await asyncio.to_thread(_list_shard_files, self.root)
        if not listed:
            return 0
        async with self._publish_lock:
            rows = await self._db.fetchall("SELECT file FROM audio_manifest")
            referenced = {r["file"] for r in rows}
            orphans = [self.root / rel for rel in listed if rel not in referenced]
            if not orphans:
                return 0
            gone = await asyncio.to_thread(
                lambda: sum(1 for p in orphans if os.path.lexists(p) and _unlink(p, retry=False))
            )
        if gone:
            self.log.info("audio cache: removed %d orphan file(s)", gone)
        return gone


# --------------------------------------------------------------------------------------
# The resolver
# --------------------------------------------------------------------------------------


class AudioCacheResolver(BaseResolver):
    """Serves everything acquired so far from the shared audio cache. Acquiring resolvers
    (``ytdlp``, ``command``, ...) fill the cache; this one only reads it."""

    id = RESOLVER_ID

    def __init__(self) -> None:
        super().__init__()
        self._cache: AudioCacheAPI | None = None

    async def start(self, ctx: ResolverContext) -> None:
        await super().start(ctx)
        self._cache = ctx.audio_cache
        if self._cache is None:
            ctx.log.warning("no audio cache is configured; the cache resolver serves nothing")

    def handles(self, track: Track) -> bool:
        return True

    async def resolve(self, track: Track) -> AudioSource | None:
        if self._cache is None:
            return None
        return await self._cache.lookup(track.ref)

    async def prepare(self, track: Track) -> None:
        return None

    async def reopen(self, locator: dict[str, Any]) -> AudioSource | None:
        if self._cache is None:
            return None
        return await self._cache.reopen(locator)
