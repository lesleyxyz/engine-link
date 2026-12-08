"""The provider plugin contract.

Every source is a plugin implementing one small async interface over the normalized models
in ``hub.core.models``. The core never branches on provider names: a new source is a new
package exposing an entry point in the ``hub.providers`` group, plus a ``[providers.<id>]``
config section.

Providers never touch protobuf, sockets or the database. Everything they need comes
through ``ProviderContext``: a rate-limited HTTP client, a namespaced cache, a full-text
track index, their validated config section, a secrets store, a logger, a clock, a private
data directory and a thread-pool runner for synchronous libraries.

The core only calls a method when the matching capability is declared:

==========  ======================================
SEARCH      ``search``
BROWSE      ``browse_roots``, ``browse``
LOOKUP      ``lookup``
ARTWORK     ``artwork``
==========  ======================================

Optional: a provider that reads links for ``hub get`` implements ``LinkProvider``
(``parse_url`` claims a link without any network; ``list_from_url`` returns its tracks as a
``SourceList``). The core calls it through the registry, like every other call.

Errors: raise the typed errors below. The core turns them into partial results, updates
provider health and keeps serving cached data; any other exception is logged with its
traceback and treated like ``ProviderUnavailable``. Stack traces never reach Engine.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any, ClassVar, Literal, Protocol, TypeVar, runtime_checkable

import httpx
from pydantic import BaseModel, ConfigDict

from hub.core.clock import Clock
from hub.core.models import (
    ArtworkRef,
    Capability,
    FilterField,
    HealthStatus,
    Node,
    NodePage,
    PageRequest,
    ProviderHealth,
    SearchPage,
    SearchQuery,
    SourceList,
    Track,
    TrackFilter,
)

T = TypeVar("T")

# --------------------------------------------------------------------------------------
# Typed errors
# --------------------------------------------------------------------------------------


class ProviderError(Exception):
    """Base class for errors a provider raises on purpose."""


class AuthExpired(ProviderError):
    """Credentials are missing, rejected or expired. The provider turns degraded."""


class RateLimited(ProviderError):
    """The backend asked us to slow down. Calls are skipped until ``retry_after`` passes."""

    def __init__(self, retry_after: float | None = None, message: str = "rate limited") -> None:
        super().__init__(message)
        self.retry_after = retry_after


class ProviderUnavailable(ProviderError):
    """The backend is down, unreachable or answered garbage."""


class NotFound(ProviderError):
    """The requested track, node or image does not exist. Does not affect health."""


# --------------------------------------------------------------------------------------
# Services handed to providers through ProviderContext
# --------------------------------------------------------------------------------------


class ProviderHttp(Protocol):
    """Shared ``httpx`` client with this provider's rate limiter and backoff in front.

    - Waits for a rate-limit token before each request.
    - Retries 429 and 5xx with exponential backoff, honouring ``Retry-After``, but never
      sleeps past the caller's deadline: when the wait would be longer than a couple of
      seconds it raises ``RateLimited(retry_after)`` instead.
    - Maps failures to typed errors: 429 after retries -> ``RateLimited``; 401 ->
      ``AuthExpired``; connection errors, timeouts and 5xx after retries ->
      ``ProviderUnavailable``. Other statuses (200, 403, 404, ...) are returned as-is.
    """

    async def request(
        self,
        method: str,
        url: str,
        *,
        params: Mapping[str, Any] | None = None,
        headers: Mapping[str, str] | None = None,
        json: Any = None,
        data: Mapping[str, Any] | str | bytes | None = None,
        timeout: float | None = None,
        follow_redirects: bool = True,
    ) -> httpx.Response: ...

    async def get(
        self,
        url: str,
        *,
        params: Mapping[str, Any] | None = None,
        headers: Mapping[str, str] | None = None,
        timeout: float | None = None,
        follow_redirects: bool = True,
    ) -> httpx.Response: ...

    async def post(
        self,
        url: str,
        *,
        params: Mapping[str, Any] | None = None,
        headers: Mapping[str, str] | None = None,
        json: Any = None,
        data: Mapping[str, Any] | str | bytes | None = None,
        timeout: float | None = None,
        follow_redirects: bool = True,
    ) -> httpx.Response: ...


class NamespacedCache(Protocol):
    """Persistent key-value cache private to one provider. Values must be JSON-serializable.

    Survives restarts. Useful for provider state such as YouTube's recent queries, Beatport
    genre lists or a parsed export. Keys are kept verbatim, so ``keys(prefix)`` works.
    """

    async def get(self, key: str) -> Any | None:
        """The value, or None when missing or past its TTL."""
        ...

    async def set(self, key: str, value: Any, ttl_s: float | None = None) -> None:
        """Store ``value``. ``ttl_s=None`` means the namespace default."""
        ...

    async def delete(self, key: str) -> None: ...

    async def keys(self, prefix: str = "") -> list[str]:
        """Live (not expired) keys starting with ``prefix``, in no particular order."""
        ...


class TrackIndexView(Protocol):
    """A provider's own SQLite FTS5 track index, plus ordered collections.

    The Local and Spotify providers index their whole library here and answer ``search``
    and ``browse`` from it. A *collection* is an ordered list of track keys (a folder, a
    playlist, "all"); one track can be in many collections.
    """

    async def upsert(self, tracks: Sequence[Track]) -> None:
        """Insert or replace tracks (matched by ``key``); keeps their collection membership."""
        ...

    async def delete(self, keys: Sequence[str]) -> None:
        """Remove tracks and their collection memberships."""
        ...

    async def clear(self) -> None:
        """Remove every track and collection of this provider."""
        ...

    async def get(self, key: str) -> Track | None: ...

    async def get_many(self, keys: Sequence[str]) -> dict[str, Track]: ...

    async def keys(self) -> set[str]: ...

    async def count(self) -> int: ...

    async def search(self, text: str, limit: int = 50) -> list[Track]:
        """Full-text search over title, artists, mix, album, label and genre.

        Every word must match; the last word matches as a prefix. Ranked by bm25.
        """
        ...

    async def set_collection(self, collection: str, keys: Sequence[str]) -> None:
        """Replace a collection's members with ``keys``, in order. Unknown keys are kept
        (they may be upserted later) but skipped when reading."""
        ...

    async def collection(
        self, collection: str, offset: int = 0, limit: int | None = None
    ) -> list[Track]:
        """Tracks of a collection in collection order."""
        ...

    async def collection_count(self, collection: str) -> int: ...

    async def collections(self, prefix: str = "") -> dict[str, int]:
        """Collection names starting with ``prefix``, mapped to their member counts."""
        ...

    async def delete_collection(self, collection: str) -> None: ...

    async def find_by_isrc(self, isrc: str) -> list[Track]: ...

    async def find_by_artist_title(self, artist: str, title: str, limit: int = 20) -> list[Track]:
        """Candidates whose normalized artist and title match (core/text.normalize_for_match)."""
        ...

    async def distinct_values(
        self, field: FilterField, *, text: str | None = None, limit: int = 500
    ) -> list[str]:
        """Sorted distinct non-empty values of a field, optionally among FTS matches of
        ``text``. Feeds Engine's Genre/Artist/Album/BPM/Key browse columns."""
        ...

    async def filter(self, filters: Sequence[TrackFilter], limit: int = 500) -> list[Track]:
        """Tracks matching every filter (OR within one filter's values)."""
        ...


class SecretsView(Protocol):
    """Secrets for one provider, outside the config file.

    ``get("username")`` for provider ``beatport`` checks the ``BEATPORT_USERNAME``
    environment variable, then the OS keyring, then the hub's 0600 secrets file.
    ``set`` writes to the keyring when one is available, else to the secrets file.
    """

    async def get(self, name: str) -> str | None: ...

    async def set(self, name: str, value: str) -> None: ...

    async def delete(self, name: str) -> None: ...


class SyncRunner(Protocol):
    """Run a blocking function in the hub's thread pool with a hard timeout.

    Raises ``TimeoutError`` when ``timeout`` passes; the thread is abandoned (Python cannot
    kill it) but its result is discarded. Use it for ytmusicapi, yt-dlp, mutagen, ...
    """

    async def __call__(
        self, fn: Callable[..., T], /, *args: Any, timeout: float | None = None, **kwargs: Any
    ) -> T: ...


class ProviderConfig(BaseModel):
    """Base class for a provider's ``[providers.<id>]`` section.

    Subclass it and set ``config_model`` on the provider. Unknown keys are rejected, so a
    typo disables that provider with a clear log line instead of being silently ignored.
    """

    model_config = ConfigDict(extra="forbid")

    enabled: bool = True
    rate_limit_per_s: float | None = None  # None: the provider class default
    timeout_s: float | None = None  # per-call ceiling inside the RPC deadline


@dataclass
class ProviderContext:
    provider_id: str
    config: Any  # instance of the provider's config_model
    http: ProviderHttp
    cache: NamespacedCache
    index: TrackIndexView
    secrets: SecretsView
    log: logging.Logger
    clock: Clock
    data_dir: Path  # private, persistent directory for this provider
    run_sync: SyncRunner
    # Optional services; None in contexts built before they existed (e.g. test fakes).
    # spawn(coro, name=...) runs tracked background work (logged, cancelled at shutdown)
    # instead of a bare asyncio.create_task.
    spawn: Callable[..., asyncio.Task[Any]] | None = None
    # Tell the core this provider's browse data changed (a rescan, a re-import): the core
    # drops its cached browse results, rebuilds the tree and may push an EventStream event.
    notify_changed: Callable[[], None] | None = None


# --------------------------------------------------------------------------------------
# The provider interface
# --------------------------------------------------------------------------------------


@runtime_checkable
class Provider(Protocol):
    id: str  # stable slug: "local", "youtube", "spotify", "beatport"
    title: str  # folder name shown on the Live 4
    tag: str | None  # short source tag for discovery results, e.g. "YT"; None for Local
    capabilities: frozenset[Capability]

    async def start(self, ctx: ProviderContext) -> None: ...

    async def stop(self) -> None: ...

    async def health(self) -> ProviderHealth: ...

    async def search(self, q: SearchQuery) -> SearchPage: ...  # SEARCH

    async def browse_roots(self) -> list[Node]: ...  # BROWSE

    async def browse(self, node_key: str, page: PageRequest) -> NodePage: ...  # BROWSE

    async def lookup(self, track_key: str) -> Track | None: ...  # LOOKUP

    async def artwork(self, ref: ArtworkRef) -> bytes | None: ...  # ARTWORK


@runtime_checkable
class LinkProvider(Protocol):
    """Optional: links ``hub get`` takes (a playlist, chart, album, track, ... URL)."""

    def parse_url(self, url: str) -> object | None:
        """What the link names, or None when it is not this provider's. Pure: no network,
        and it works before ``start()``."""
        ...

    async def list_from_url(self, url: str) -> SourceList:
        """The tracks behind the link, in the source's order. Raises the typed errors
        (``NotFound`` for a link that names nothing)."""
        ...


@runtime_checkable
class OwnedLibrary(Protocol):
    """Optional: a provider whose tracks are files the user owns (the Engine DJ library).

    The Local resolver serves its tracks from ``extras["path"]`` (read from its index, as
    for Local) and, with ``resolve.match_owned_files`` on, asks ``match_owned`` for the
    file of another provider's track. ``match_owned`` must be fast (GetTrack's budget):
    answer from a precomputed index; None when there is no unambiguous match."""

    async def match_owned(self, track: Track) -> Track | None: ...


@dataclass(frozen=True)
class ProviderPerformance:
    """A provider's own beat grid, waveform, cues and loops for one of its files, in the
    blob formats players exchange (``enginedj-eaas/perfdata``), served as they are."""

    beat_grid: bytes | None = None
    overview: bytes | None = None
    quick_cues: bytes | None = None
    loops: bytes | None = None
    active_on_load_loops: int = 0


@runtime_checkable
class PerformanceSource(Protocol):
    """Optional: performance data of the provider's files (``ProviderPerformance``). The
    core serves it only for that very file, never for another file of the recording."""

    async def performance(self, track_key: str) -> ProviderPerformance | None: ...


class BaseProvider:
    """Convenience base class. Subclasses set the class attributes and override what their
    capabilities need; the defaults raise ``NotImplementedError``.

    The registry instantiates the class with no arguments, then awaits ``start(ctx)``.
    ``start`` must return quickly (it runs under a timeout): kick long work such as a
    library scan into a background task and serve what is ready.
    """

    id: ClassVar[str]
    title: ClassVar[str]
    tag: ClassVar[str | None] = None
    capabilities: ClassVar[frozenset[Capability]] = frozenset()
    config_model: ClassVar[type[ProviderConfig]] = ProviderConfig
    default_rate_limit_per_s: ClassVar[float | None] = None
    default_timeout_s: ClassVar[float] = 10.0
    # Per-operation timeout overrides ("search", "browse_roots", "browse", "lookup",
    # "artwork"), e.g. a long playlist listing. The config timeout_s still caps nothing here:
    # an explicit override wins for that operation.
    op_timeouts_s: ClassVar[Mapping[str, float]] = {}
    # Per-host rate limits (requests/s) overriding default_rate_limit_per_s, e.g. an image
    # CDN that must not eat the API budget. Every host gets its own token bucket.
    host_rate_limits: ClassVar[Mapping[str, float]] = {}

    def __init__(self) -> None:
        self._ctx: ProviderContext | None = None

    @property
    def ctx(self) -> ProviderContext:
        if self._ctx is None:
            raise RuntimeError(f"provider {self.id!r} used before start()")
        return self._ctx

    @property
    def config(self) -> Any:
        return self.ctx.config

    async def start(self, ctx: ProviderContext) -> None:
        self._ctx = ctx

    async def stop(self) -> None:
        return None

    async def health(self) -> ProviderHealth:
        return ProviderHealth(status=HealthStatus.OK, checked_at=self.ctx.clock.now())

    async def search(self, q: SearchQuery) -> SearchPage:
        raise NotImplementedError

    async def browse_roots(self) -> list[Node]:
        raise NotImplementedError

    async def browse(self, node_key: str, page: PageRequest) -> NodePage:
        raise NotImplementedError

    async def lookup(self, track_key: str) -> Track | None:
        raise NotImplementedError

    async def artwork(self, ref: ArtworkRef) -> bytes | None:
        raise NotImplementedError


ProviderFactory = Callable[[], Provider]
CallOutcome = Literal["ok", "timeout", "error", "skipped"]
AsyncFn = Callable[[], Awaitable[T]]
