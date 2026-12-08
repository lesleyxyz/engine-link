"""The download-layer seam: resolvers turn a Track into an AudioSource.

GetTrack asks the resolver chain (``resolve/chain.py``) for an ``AudioSource``; the HTTP
server only ever streams ``AudioSource``s. Phase 1 ships ``LocalResolver``; phase 2 adds
yt-dlp, beatportdl and friends as more ``hub.resolvers`` entry points without touching the
Engine-facing edge.

Rules every resolver follows:

- ``resolve()`` is fast and uses already-known sources only. It never downloads.
- ``size`` is the exact byte count, known before GetTrack returns, and ``0 < size <=
  MAX_FILE_SIZE``. Never expose a partial file whose final size is unknown.
- ``prepare()`` is a background job (acquire, verify, cache); it never runs inside an RPC.
- ``locator`` is a small JSON-able dict that lets ``reopen()`` rebuild the source later
  (for example after a restart). It is stored in the database next to the blob token; the
  HTTP request itself never names a file.

Phase 2 (acquisition). Serving and acquiring are split:

- The ``cache`` resolver serves everything acquired so far from the shared, content-
  addressed audio cache (``AudioCacheAPI``). It sits early in ``resolve.order``.
- Acquiring resolvers (``ytdlp``, ``ytmatch``, ``command``, ...) do their work in
  ``prepare()``: download into ``audio_cache.work_dir()``, then ``audio_cache.store()``
  the finished file under the track's ref (or ``link()`` a matched file to it). Their
  ``resolve()`` may simply return None, because the cache resolver serves the result.
- The chain's prepare loop walks ``resolve.order``, skips resolvers whose ``handles()`` is
  False, and stops as soon as any resolver resolves the track. ``NotAcquirable`` means
  "this resolver cannot help, try the next one"; ``AcquisitionFailed`` means "transient,
  retry later with backoff".
- A fill whose final size is known up front can be served while it downloads
  (``begin_fill``): GetTrack returns that exact size and the HTTP handler waits on the fill.
"""

from __future__ import annotations

import asyncio
import logging
import os
from collections.abc import AsyncIterator, Awaitable, Callable
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any, ClassVar, Literal, Protocol, runtime_checkable

from pydantic import BaseModel

from hub.core.clock import Clock
from hub.core.models import Track
from hub.providers.base import ProviderHttp, SecretsView, SyncRunner, TrackIndexView

AudioExt = Literal["mp3", "m4a", "flac", "wav", "aiff", "ogg"]

AUDIO_EXTENSIONS: frozenset[str] = frozenset({"mp3", "m4a", "flac", "wav", "aiff", "ogg"})

# File suffix -> canonical AudioExt. Engine plays MP3, M4A/AAC, FLAC, WAV, AIFF and OGG.
SUFFIX_TO_EXT: dict[str, AudioExt] = {
    ".mp3": "mp3",
    ".m4a": "m4a",
    ".mp4": "m4a",
    # Not ".aac": a raw ADTS stream is not an MP4 container, so serving it as .m4a /
    # audio/mp4 would misdescribe it. It needs remuxing first.
    ".flac": "flac",
    ".wav": "wav",
    ".aif": "aiff",
    ".aiff": "aiff",
    ".ogg": "ogg",
}

MIME_TYPES: dict[str, str] = {
    "mp3": "audio/mpeg",
    "m4a": "audio/mp4",
    "flac": "audio/flac",
    "wav": "audio/wav",
    "aiff": "audio/aiff",
    "ogg": "audio/ogg",
}

# MimicDJ documents a 250,000,000-byte per-file cap; TrackBlobUrl.file_size is a uint32.
MAX_FILE_SIZE = 250_000_000

CHUNK_SIZE = 256 * 1024


@dataclass(frozen=True)
class StreamHint:
    """What a resolver's acquisition of a track delivers, as far as it knows before it
    runs. Stream on load picks its format (an M4A for AAC, else a WAV) and the size it
    announces (``max_kbps``) from the first resolver that would acquire the track."""

    codec: Literal["aac", "flac", "mp3", "other"]
    max_kbps: float | None = None  # the highest bitrate the source delivers


class SourceChanged(Exception):
    """The underlying file no longer matches the size promised to Engine."""


class AcquisitionError(Exception):
    """Base for errors a resolver's ``prepare()`` raises on purpose."""


class NotAcquirable(AcquisitionError):
    """This resolver cannot get audio for this track (unsupported provider, no confident
    match, video removed, file too large, format Engine cannot play). Retrying soon will
    not help; the chain moves on to the next resolver."""


class AcquisitionFailed(AcquisitionError):
    """A transient failure (network, rate limit, tool crash, timeout). Worth retrying."""

    def __init__(
        self, message: str = "acquisition failed", *, retry_after: float | None = None
    ) -> None:
        super().__init__(message)
        self.retry_after = retry_after


@runtime_checkable
class AudioSource(Protocol):
    size: int  # exact byte count, known before GetTrack returns
    ext: AudioExt
    mime: str

    @property
    def locator(self) -> dict[str, Any]:
        """JSON-able data that lets the owning resolver ``reopen()`` this source."""
        ...

    def open_range(self, start: int, end: int) -> AsyncIterator[bytes]:
        """Yield the bytes ``start..end`` **inclusive** (HTTP Range semantics).

        Callers guarantee ``0 <= start <= end < size``. Implementations are async
        generators. Raise ``SourceChanged`` if the data no longer matches ``size``.
        """
        ...


@dataclass
class ResolverContext:
    resolver_id: str
    config: Any  # the hub's ResolveConfig
    log: logging.Logger
    clock: Clock
    data_dir: Path  # private, persistent directory for this resolver
    run_sync: SyncRunner
    # Read access to a provider's track index, e.g. index_for("local") for owned-file
    # matching. Returns None when that provider is not running.
    index_for: Callable[[str], TrackIndexView | None]
    # Phase 2. All optional so a resolver that needs none of them keeps working.
    settings: Any = None  # this resolver's validated [resolvers.<id>] section
    audio_cache: AudioCacheAPI | None = None  # the shared content-addressed audio cache
    http: ProviderHttp | None = None  # shared HTTP client with this resolver's rate limit
    secrets: SecretsView | None = None  # secrets named "<resolver id>.<name>"
    # call_provider(provider_id, op, fn, timeout_s=None): ``fn(provider)`` on a running
    # provider through the registry (its circuit breaker, timeout, login and rate-limited
    # HTTP client), e.g. a Beatport catalog lookup. Raises ProviderError subclasses or
    # TimeoutError (``ProviderRegistry.call``).
    call_provider: Callable[..., Awaitable[Any]] | None = None
    # report_metadata(track_ref, match): a confident match of that track on another
    # provider (Beatport, for a Spotify track matched by ISRC), whose BPM and key the
    # core then shows on its rows (hub/core/trackmeta.py). Never raises.
    report_metadata: Callable[[str, Track], Awaitable[None]] | None = None


class CachedAudio(BaseModel):
    """One complete file in the audio cache."""

    sha256: str
    path: Path
    size: int
    ext: AudioExt
    source: str  # what produced it, e.g. "ytdlp:dQw4w9WgXcQ:140"
    acquired_at: datetime


class FillHandle(Protocol):
    """A cache entry being written whose final size is known up front.

    Readers get a source of exactly ``size`` bytes at once and wait for bytes as they
    arrive. ``finish()`` verifies that exactly ``size`` bytes were written, hashes and
    publishes the file; on any mismatch or ``abort()`` the entry disappears and waiting
    readers get ``SourceChanged``.
    """

    @property
    def size(self) -> int: ...

    @property
    def written(self) -> int: ...

    async def write(self, chunk: bytes) -> None: ...

    async def finish(self) -> CachedAudio: ...

    async def abort(self, reason: str) -> None: ...


class AudioCacheAPI(Protocol):
    """Content-addressed audio files under ``data/audio/`` plus the manifest tables.

    Several track refs can point at one file (``audio_links``): a Spotify track matched to
    a YouTube video, or the same recording reached from two providers.
    """

    def work_dir(self) -> Path:
        """A private scratch directory on the cache's filesystem. Download there, then
        ``store()`` (a rename, not a copy)."""
        ...

    async def lookup(self, track_ref: str) -> AudioSource | None:
        """The cached file for ``track_ref``, or a fill in progress (size known), or None.
        A file that vanished or changed size on disk is treated as missing."""
        ...

    async def info(self, track_ref: str) -> CachedAudio | None: ...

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
        """Move a finished file into the cache and link ``track_ref`` to it. Verifies the
        size cap (raises ``NotAcquirable``) and that the file parses as audio of ``ext``.
        Identical content is stored once (deduplicated by SHA-256). ``meta``: the source's
        own metadata, which names (and tags) the file; None: the catalog's for the ref."""
        ...

    async def link(self, track_ref: str, sha256: str, *, via: str, confidence: float = 1.0) -> None:
        """Point another track ref at an already cached file (e.g. a confident match)."""
        ...

    async def begin_fill(
        self,
        track_ref: str,
        *,
        size: int,
        ext: AudioExt,
        source: str,
        via: str,
        meta: Track | None = None,
    ) -> FillHandle:
        """Start a progressive fill of exactly ``size`` bytes for ``track_ref``."""
        ...

    async def reopen(self, locator: dict[str, Any]) -> AudioSource | None:
        """Rebuild a source from a locator produced by a cache source."""
        ...


@runtime_checkable
class Resolver(Protocol):
    id: str

    async def start(self, ctx: ResolverContext) -> None: ...

    async def stop(self) -> None: ...

    async def resolve(self, track: Track) -> AudioSource | None:
        """Fast: already-known sources only. None when this resolver has no audio."""
        ...

    async def prepare(self, track: Track) -> None:
        """Background job: acquire, verify and cache audio for a later ``resolve``."""
        ...

    async def reopen(self, locator: dict[str, Any]) -> AudioSource | None:
        """Rebuild a source from its ``locator``; None if it is gone or changed."""
        ...


class BaseResolver:
    id: ClassVar[str]
    # Validates the [resolvers.<id>] section into ctx.settings; None: no settings.
    config_model: ClassVar[type[BaseModel] | None] = None

    def __init__(self) -> None:
        self._ctx: ResolverContext | None = None

    def handles(self, track: Track) -> bool:
        """Cheap pre-check the chain uses to skip resolvers that cannot help a track."""
        return True

    def is_fallback(self, track: Track) -> bool:
        """True when this resolver handles ``track`` only as a fallback: the chain asks it
        only after an earlier resolver refused the track for good (``NotAcquirable``) and
        none failed for a passing reason in the same run."""
        return False

    def stream_hint(self, track: Track) -> StreamHint | None:
        """What acquiring ``track`` delivers (codec, highest bitrate); None: unknown."""
        return None

    @property
    def ctx(self) -> ResolverContext:
        if self._ctx is None:
            raise RuntimeError(f"resolver {self.id!r} used before start()")
        return self._ctx

    async def start(self, ctx: ResolverContext) -> None:
        self._ctx = ctx

    async def stop(self) -> None:
        return None

    async def resolve(self, track: Track) -> AudioSource | None:
        return None

    async def prepare(self, track: Track) -> None:
        return None

    async def reopen(self, locator: dict[str, Any]) -> AudioSource | None:
        return None


# A locator key naming the provider that owns a served file (an owned-library file such as
# the Engine DJ library's); absent for Local files and everything else.
SOURCE_OWNER_KEY = "provider"


def served_by(resolver_id: str, source: AudioSource) -> str:
    """Where ``source``'s audio comes from, as the comment column names it: the owning
    provider of an owned-library file (``SOURCE_OWNER_KEY``), else the resolver."""
    try:
        owner = source.locator.get(SOURCE_OWNER_KEY)
    except Exception:
        return resolver_id
    return owner if isinstance(owner, str) and owner else resolver_id


def ext_for_path(path: Path | str) -> AudioExt | None:
    return SUFFIX_TO_EXT.get(Path(path).suffix.lower())


class FileAudioSource:
    """An AudioSource backed by a file on disk whose size was checked when it was opened."""

    def __init__(
        self,
        path: Path,
        *,
        size: int,
        ext: AudioExt,
        mtime_ns: int | None = None,
        resolver_id: str = "local",
        extra_locator: dict[str, Any] | None = None,
    ) -> None:
        self.path = path
        self.size = size
        self.ext: AudioExt = ext
        self.mime = MIME_TYPES[ext]
        self.mtime_ns = mtime_ns
        self.resolver_id = resolver_id
        self._extra_locator = dict(extra_locator or {})

    @classmethod
    def from_path(
        cls, path: Path, *, resolver_id: str = "local", **extra: Any
    ) -> FileAudioSource | None:
        """Stat ``path`` and build a source, or None if it is missing, empty, too big or
        not a format Engine plays."""
        ext = ext_for_path(path)
        if ext is None:
            return None
        try:
            st = path.stat()
        except OSError:
            return None
        if not path.is_file() or st.st_size <= 0 or st.st_size > MAX_FILE_SIZE:
            return None
        return cls(
            path,
            size=st.st_size,
            ext=ext,
            mtime_ns=st.st_mtime_ns,
            resolver_id=resolver_id,
            extra_locator=extra,
        )

    @property
    def locator(self) -> dict[str, Any]:
        return {
            **self._extra_locator,
            "path": os.fspath(self.path),
            "size": self.size,
            "mtime_ns": self.mtime_ns,
        }

    async def open_range(self, start: int, end: int) -> AsyncIterator[bytes]:
        if not 0 <= start <= end < self.size:
            raise ValueError(f"bad range {start}-{end} for size {self.size}")
        fh = await asyncio.to_thread(self.path.open, "rb")
        try:
            actual = await asyncio.to_thread(lambda: os.fstat(fh.fileno()).st_size)
            if actual != self.size:
                raise SourceChanged(f"{self.path}: size {actual} != promised {self.size}")
            await asyncio.to_thread(fh.seek, start)
            remaining = end - start + 1
            while remaining > 0:
                chunk = await asyncio.to_thread(fh.read, min(CHUNK_SIZE, remaining))
                if not chunk:
                    raise SourceChanged(f"{self.path}: truncated while reading")
                remaining -= len(chunk)
                yield chunk
        finally:
            await asyncio.to_thread(fh.close)
