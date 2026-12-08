"""YouTube discovery provider: YouTube Music songs (ytmusicapi) plus plain videos (yt-dlp).

Discovery only: tracks are not playable in phase 1. Both backends are unofficial and
synchronous, so every call goes through ``ctx.run_sync`` with a hard timeout, each backend
sits behind the ``backends`` config flag, and each reports its own health. One failing
backend yields partial results; only when every enabled backend fails does a call raise
``ProviderUnavailable``.

Tree (node keys):

- ``searches``: folder of remembered queries, newest first.
- ``search:<normalized query>``: the merged results of one query; re-run when expired.
- ``playlist:<playlist id>``: one per configured playlist, listed by yt-dlp.

Provider cache keys (``ctx.cache``):

- ``q:<norm>`` -> ``{"text", "at"}`` (30 days): a remembered query.
- ``r:<norm>`` -> ``[Track dumps]`` (24 h): its merged results.
- ``pl:<id>`` -> ``[Track dumps]`` (6 h) and ``pt:<id>`` -> title (1 year): playlists;
  ``pm:<id>`` (30 min) remembers a playlist YouTube says does not exist.

This cache is bookkeeping: when it fails, searches and listings still return their results.

Links (``list_from_url``, for ``hub get``): a playlist link (``/playlist?list=``,
YouTube Music's ``/browse/VL<id>``) lists the playlist like a configured one; a video link
(``watch?v=``, ``youtu.be/``, ``/embed/``) reads that one video, also when the link names a
list too: use the playlist link for the whole list.
"""

from __future__ import annotations

import asyncio
import logging
import re
import threading
import urllib.parse
from collections.abc import Callable, Coroutine, Mapping, Sequence
from dataclasses import dataclass
from typing import Any, ClassVar, Literal, TypeVar

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    PrivateAttr,
    ValidationError,
    field_validator,
    model_validator,
)

from hub.core.models import (
    ArtworkRef,
    Capability,
    HealthStatus,
    Node,
    NodePage,
    PageRequest,
    ProviderHealth,
    SearchPage,
    SearchQuery,
    SourceList,
    Track,
)
from hub.core.text import normalize_query, sanitize
from hub.providers.base import (
    BaseProvider,
    NotFound,
    ProviderConfig,
    ProviderContext,
    ProviderError,
    ProviderUnavailable,
)
from hub.providers.youtube.ytdlp_backend import PLAYLIST_ID_RE, YtDlpBackend
from hub.providers.youtube.ytmusic_backend import FALLBACK_ARTWORK, VIDEO_ID_RE, YTMusicBackend

T = TypeVar("T")

BackendName = Literal["ytmusic", "ytdlp"]
YTMUSIC: BackendName = "ytmusic"
YTDLP: BackendName = "ytdlp"
# Merge order: YouTube Music songs carry clean metadata, so they always come first.
MERGE_ORDER: tuple[BackendName, ...] = (YTMUSIC, YTDLP)

SEARCHES_KEY = "searches"
SEARCH_PREFIX = "search:"
PLAYLIST_PREFIX = "playlist:"

Q_PREFIX = "q:"
R_PREFIX = "r:"
PL_PREFIX = "pl:"
PT_PREFIX = "pt:"
PM_PREFIX = "pm:"  # playlist YouTube says is gone: answer NotFound without asking again

QUERY_TTL_S = 30 * 24 * 3600.0
RESULTS_TTL_S = 24 * 3600.0
PLAYLIST_TTL_S = 6 * 3600.0
TITLE_TTL_S = 365 * 24 * 3600.0
MISSING_PLAYLIST_TTL_S = 30 * 60.0
# Asked of the core for pages that may change soon.
PARTIAL_TTL_S = 15 * 60.0  # a search one backend failed: retry before the 24 h default
# A search yt-dlp was too slow for: its videos are stored when they land; ask again soon.
LATE_TTL_S = 60.0
SEARCH_LIST_TTL_S = 60.0  # the Searches folder grows with every search
SEARCH_NODE_TTL_S = 300.0  # a saved search is re-read from this provider's own cache

# Typing "daf", "daft", "daft punk" leaves one history entry, as in the core's history.
COALESCE_WINDOW_S = 10.0

# Per-backend breaker: after this many consecutive failures a backend is skipped (so a
# hanging backend cannot hold every search to its timeout), then retried after a cooldown
# that doubles per further failure.
BREAKER_THRESHOLD = 3
BREAKER_BASE_S = 30.0
BREAKER_MAX_S = 600.0

# Worker threads one backend may occupy, counting threads still running after their
# caller timed out, so a hung YouTube cannot drain the hub's shared thread pool.
MAX_THREADS_PER_BACKEND = 4

_YOUTUBE_HOSTS = frozenset(
    {"youtube.com", "www.youtube.com", "m.youtube.com", "music.youtube.com", "youtu.be"}
)
_BROWSE_PATH_RE = re.compile(r"^/browse/VL(?P<id>[A-Za-z0-9_-]+)/?$")


# --------------------------------------------------------------------------------------
# Config
# --------------------------------------------------------------------------------------


def parse_playlist_id(value: str) -> str | None:
    """A playlist id from a bare id or a YouTube / YouTube Music URL, else None.

    Accepts ``...?list=<id>`` on youtube.com, music.youtube.com and youtu.be (watch,
    playlist and short links) and YouTube Music's ``/browse/VL<id>``.
    """
    text = value.strip()
    if PLAYLIST_ID_RE.fullmatch(text):
        return text
    if "://" not in text:
        text = "https://" + text
    try:
        parts = urllib.parse.urlsplit(text)
        host = (parts.hostname or "").lower()
    except ValueError:
        return None
    if host not in _YOUTUBE_HOSTS:
        return None
    ids = urllib.parse.parse_qs(parts.query).get("list") or []
    playlist_id = ids[0].strip() if ids else ""
    if not playlist_id:
        browse = _BROWSE_PATH_RE.match(parts.path)
        playlist_id = browse.group("id") if browse else ""
    return playlist_id if PLAYLIST_ID_RE.fullmatch(playlist_id) else None


@dataclass(frozen=True)
class YouTubeLink:
    """What a YouTube or YouTube Music link names (``hub get``)."""

    kind: Literal["playlist", "video"]
    id: str

    @property
    def key(self) -> str:
        return f"{self.kind}:{self.id}"


def parse_youtube_url(value: str) -> YouTubeLink | None:
    """The video or playlist of a youtube.com, music.youtube.com or youtu.be link; None
    for anything else (bare ids included). A watch link names its video even when it
    carries a ``list=`` too; ``/playlist?list=`` and ``/browse/VL<id>`` name the list."""
    text = value.strip()
    if "://" not in text:
        text = "https://" + text
    try:
        parts = urllib.parse.urlsplit(text)
        host = (parts.hostname or "").lower()
    except ValueError:
        return None
    if host not in _YOUTUBE_HOSTS:
        return None
    segments = [s for s in parts.path.split("/") if s]
    if host == "youtu.be":
        video = segments[0] if segments else ""
        return YouTubeLink("video", video) if VIDEO_ID_RE.fullmatch(video) else None
    query = urllib.parse.parse_qs(parts.query)
    if segments and segments[0] == "watch":
        video = (query.get("v") or [""])[0].strip()
        return YouTubeLink("video", video) if VIDEO_ID_RE.fullmatch(video) else None
    if len(segments) >= 2 and segments[0] in ("embed", "live"):
        return YouTubeLink("video", segments[1]) if VIDEO_ID_RE.fullmatch(segments[1]) else None
    if segments and (segments[0] == "playlist" or _BROWSE_PATH_RE.match(parts.path)):
        playlist_id = parse_playlist_id(text)
        return YouTubeLink("playlist", playlist_id) if playlist_id else None
    return None


class PlaylistSpec(BaseModel):
    """One configured playlist: a URL or id, with an optional display title."""

    model_config = ConfigDict(extra="forbid")

    url: str
    title: str | None = None
    _playlist_id: str = PrivateAttr(default="")

    @model_validator(mode="after")
    def _extract_id(self) -> PlaylistSpec:
        playlist_id = parse_playlist_id(self.url)
        if playlist_id is None:
            raise ValueError(f"not a YouTube playlist URL or id: {self.url!r}")
        self._playlist_id = playlist_id
        self.title = sanitize(self.title) or None
        return self

    @property
    def playlist_id(self) -> str:
        return self._playlist_id


class YouTubeConfig(ProviderConfig):
    backends: list[BackendName] = Field(default_factory=lambda: [YTMUSIC, YTDLP])
    # Playlist URLs or ids, or tables {url = "...", title = "..."}.
    playlists: list[PlaylistSpec] = Field(default_factory=list)
    search_limit: int = Field(default=20, ge=1, le=100)  # YouTube Music songs per search
    ytdlp_search_count: int = Field(default=15, ge=1, le=50)  # yt-dlp videos per search
    search_timeout_s: float = Field(default=8.0, gt=0, le=120)  # per backend call
    playlist_timeout_s: float = Field(default=45.0, gt=0, le=600)  # one playlist listing
    history_size: int = Field(default=50, ge=1, le=1000)
    language: str = "en"  # YouTube Music UI language (ytmusicapi locales)
    # Some hosts resolve AAAA records they cannot route: connect over IPv4 only.
    force_ipv4: bool = False
    # Warm the YouTube Music client at start (in the background), so the first search
    # does not pay its ~1.5 s set-up and miss the search deadline.
    warm_up: bool = True
    # Once YouTube Music has answered, wait at most this long (from the search's start)
    # for the slower yt-dlp video search; past it the songs are returned (a partial page
    # with this query's last stored videos) and the videos are stored when they land.
    # Keep it under search.deadline_ms minus search.remote_debounce_ms. None: wait.
    ytdlp_soft_wait_s: float | None = Field(default=1.8, gt=0, le=120)

    @field_validator("backends")
    @classmethod
    def _dedupe_backends(cls, value: list[BackendName]) -> list[BackendName]:
        return list(dict.fromkeys(value))

    @field_validator("playlists", mode="before")
    @classmethod
    def _tables(cls, value: Any) -> Any:
        if isinstance(value, list):
            return [{"url": item} if isinstance(item, str) else item for item in value]
        return value

    @field_validator("playlists")
    @classmethod
    def _dedupe_playlists(cls, value: list[PlaylistSpec]) -> list[PlaylistSpec]:
        seen: set[str] = set()
        out: list[PlaylistSpec] = []
        for spec in value:
            if spec.playlist_id not in seen:
                seen.add(spec.playlist_id)
                out.append(spec)
        return out

    @model_validator(mode="after")
    def _call_ceiling(self) -> YouTubeConfig:
        # The registry cuts every call at timeout_s; leave room for the slowest backend.
        if self.timeout_s is None:
            self.timeout_s = self.search_timeout_s + 2.0
        return self


# --------------------------------------------------------------------------------------
# Backend plumbing
# --------------------------------------------------------------------------------------


@dataclass
class _BackendState:
    failures: int = 0  # consecutive
    last_error: str | None = None
    open_until: float = 0.0  # monotonic; the breaker skips calls before this

    def available(self, now: float) -> bool:
        return now >= self.open_until


class BackendCoolingDown(ProviderUnavailable):
    """A backend was not called because its breaker is open."""


class _ThreadSlots:
    """Bounds the worker threads one backend occupies.

    A slot is held until the blocking function really returns, not until its caller
    gives up, so threads abandoned after a timeout still count.
    """

    def __init__(self, limit: int) -> None:
        self._sem = asyncio.Semaphore(limit)

    async def run(
        self, ctx: ProviderContext, fn: Callable[..., T], args: Sequence[Any], deadline: float
    ) -> T:
        loop = asyncio.get_running_loop()
        await self._acquire(deadline)
        lock = threading.Lock()
        state = {"started": False, "abandoned": False}

        def release() -> None:
            try:
                loop.call_soon_threadsafe(self._sem.release)
            except RuntimeError:
                pass  # the loop is gone (shutdown); nobody needs the slot any more

        def work() -> T:
            with lock:
                if state["abandoned"]:
                    raise TimeoutError("gave up before the worker thread started")
                state["started"] = True
            try:
                return fn(*args)
            finally:
                release()

        try:
            return await ctx.run_sync(work, timeout=max(0.01, deadline - loop.time()))
        except BaseException:
            with lock:
                if not state["started"]:
                    # The thread never ran (cancelled in the queue): free the slot here.
                    state["abandoned"] = True
                    self._sem.release()
            raise

    async def _acquire(self, deadline: float) -> None:
        if not self._sem.locked():
            await self._sem.acquire()  # free slot: returns without suspending
            return
        # Wait in a separate task: timing out our own task around acquire() can leave a
        # pending cancellation behind on Python 3.12 if the slot frees at the same moment.
        loop = asyncio.get_running_loop()
        waiter = asyncio.ensure_future(self._sem.acquire())
        try:
            done, _ = await asyncio.wait({waiter}, timeout=max(0.0, deadline - loop.time()))
        except BaseException:
            self._drop_waiter(waiter)
            raise
        if not done:
            self._drop_waiter(waiter)
            raise TimeoutError("every worker slot of this backend is busy")

    def _drop_waiter(self, waiter: asyncio.Future[Any]) -> None:
        if not waiter.cancel() and not waiter.cancelled() and waiter.exception() is None:
            self._sem.release()  # it acquired after all: give the slot back


@dataclass(frozen=True)
class _HistoryEntry:
    norm: str
    text: str
    at: float


# --------------------------------------------------------------------------------------
# Provider
# --------------------------------------------------------------------------------------


class YouTubeProvider(BaseProvider):
    id: ClassVar[str] = "youtube"
    title: ClassVar[str] = "YouTube"
    tag: ClassVar[str | None] = "YT"
    capabilities: ClassVar[frozenset[Capability]] = frozenset(
        {Capability.SEARCH, Capability.BROWSE, Capability.ARTWORK}
    )
    config_model: ClassVar[type[ProviderConfig]] = YouTubeConfig
    default_rate_limit_per_s: ClassVar[float | None] = 2.0

    def __init__(self) -> None:
        super().__init__()
        self._cfg: YouTubeConfig | None = None
        self._ytmusic: YTMusicBackend | None = None
        self._ytdlp: YtDlpBackend | None = None
        self._states: dict[str, _BackendState] = {}
        self._slots: dict[str, _ThreadSlots] = {}
        self._playlist_tasks: dict[str, asyncio.Task[list[Track]]] = {}
        self._chores: set[asyncio.Task[Any]] = set()  # warm-up, late yt-dlp results
        self._history_lock = asyncio.Lock()

    # -- lifecycle -----------------------------------------------------------------------

    async def start(self, ctx: ProviderContext) -> None:
        await super().start(ctx)
        cfg = ctx.config
        if not isinstance(cfg, YouTubeConfig):
            cfg = YouTubeConfig.model_validate(cfg or {})
        self._cfg = cfg
        log = ctx.log
        if YTMUSIC in cfg.backends:
            self._ytmusic = YTMusicBackend(
                language=cfg.language,
                timeout_s=cfg.search_timeout_s,
                force_ipv4=cfg.force_ipv4,
                log=log,
            )
        if YTDLP in cfg.backends:
            self._ytdlp = YtDlpBackend(
                socket_timeout_s=cfg.search_timeout_s, force_ipv4=cfg.force_ipv4, log=log
            )
        for name in self._enabled():
            self._states[name] = _BackendState()
            self._slots[name] = _ThreadSlots(MAX_THREADS_PER_BACKEND)
        if not self._enabled():
            log.warning("youtube: no backend enabled; search and playlists are off")
        if self._ytmusic is not None and cfg.warm_up:
            self._chore(self._warm_up(), name="youtube: warm up ytmusic")

    async def stop(self) -> None:
        if self._ctx is None:
            return
        tasks = [*self._playlist_tasks.values(), *self._chores]
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        self._playlist_tasks.clear()
        self._chores.clear()
        for backend in (self._ytmusic, self._ytdlp):
            if backend is not None:
                try:
                    await self.ctx.run_sync(backend.close, timeout=2.0)
                except Exception as exc:  # closing is best effort
                    self.ctx.log.debug("youtube: closing %s failed: %r", backend.name, exc)

    def _chore(self, coro: Coroutine[Any, Any, None], *, name: str) -> None:
        """Background work of this provider, cancelled by ``stop()``."""
        task = asyncio.get_running_loop().create_task(coro, name=name)
        self._chores.add(task)
        task.add_done_callback(self._chores.discard)

    async def _warm_up(self) -> None:
        """Build the YouTube Music client and fetch its visitor id once, so the first real
        search is fast. Best effort: a failure is only logged (the search retries)."""
        backend = self._ytmusic
        if backend is None:
            return
        loop = asyncio.get_running_loop()
        started = loop.time()
        deadline = started + self.cfg.search_timeout_s
        try:
            await self._slots[YTMUSIC].run(self.ctx, backend.warm_up, (), deadline)
        except Exception as exc:
            self.ctx.log.debug("youtube: ytmusic warm-up failed: %s", _describe(exc))
            return
        self.ctx.log.debug("youtube: ytmusic warmed up in %.2f s", loop.time() - started)

    @property
    def cfg(self) -> YouTubeConfig:
        if self._cfg is None:
            raise RuntimeError("youtube provider used before start()")
        return self._cfg

    # -- health --------------------------------------------------------------------------

    async def health(self) -> ProviderHealth:
        now = self.ctx.clock.now()
        names = self._enabled()
        if not names:
            return ProviderHealth(
                status=HealthStatus.DOWN, reason="no YouTube backend enabled", checked_at=now
            )
        failing = [n for n in names if self._states[n].failures > 0]
        if not failing:
            return ProviderHealth(status=HealthStatus.OK, checked_at=now)
        detail = "; ".join(self._describe_failure(n) for n in failing)
        if len(failing) == len(names):
            return ProviderHealth(
                status=HealthStatus.DOWN, reason=f"all backends failing: {detail}", checked_at=now
            )
        return ProviderHealth(status=HealthStatus.DEGRADED, reason=detail, checked_at=now)

    def _describe_failure(self, name: str) -> str:
        state = self._states[name]
        return f"{name} failing: {state.last_error} ({state.failures} in a row)"

    # -- search --------------------------------------------------------------------------

    async def search(self, q: SearchQuery) -> SearchPage:
        text = sanitize(q.text)
        norm = q.normalized or normalize_query(text)
        if not text or not norm:
            return SearchPage()
        started_at = self.ctx.clock.time()
        page, late = await self._search_backends(
            text, norm, q.limit, soft_wait_s=self.cfg.ytdlp_soft_wait_s
        )
        if page.tracks:
            try:
                await self._remember(norm, text, page.tracks, at=started_at)
            except Exception as exc:
                self.ctx.log.warning("youtube: could not remember search: %s", _describe(exc))
        if late is not None:
            self._chore(
                self._store_late_videos(late, page, norm, text, max(1, q.limit), started_at),
                name=f"youtube: late videos for {norm!r}",
            )
        return page

    async def _store_late_videos(
        self,
        videos: asyncio.Future[list[Track]],
        page: SearchPage,
        norm: str,
        text: str,
        limit: int,
        at: float,
    ) -> None:
        """yt-dlp missed the soft wait: when its videos land, store the whole result as
        this query's remembered one (the Searches folder, and the videos a later search
        shows when yt-dlp is slow again)."""
        try:
            found = await videos
        except Exception:
            return  # _call_backend logged it and counted the failure
        songs = [t for t in page.tracks if t.extras.get("source") == YTMUSIC]
        tracks = _merge({YTMUSIC: songs, YTDLP: found}, limit)
        try:
            await self._remember(norm, text, tracks, at=at)
        except Exception as exc:
            self.ctx.log.warning("youtube: could not remember search: %s", _describe(exc))
            return
        self.ctx.log.debug("youtube: %d late videos stored for %r", len(found), norm)

    async def _search_backends(
        self, text: str, norm: str, limit: int, *, soft_wait_s: float | None = None
    ) -> tuple[SearchPage, asyncio.Future[list[Track]] | None]:
        """Ask every enabled backend at once. With ``soft_wait_s``, once YouTube Music has
        answered with songs, yt-dlp gets until ``soft_wait_s`` after the start: if it is
        still running then, the page is partial (filled with this query's last stored
        videos) and its still-running call is returned too, else None."""
        cfg = self.cfg
        loop = asyncio.get_running_loop()
        started = loop.time()
        limit = max(1, limit)
        calls: dict[BackendName, Coroutine[Any, Any, list[Track]]] = {}
        if self._ytmusic is not None:
            calls[YTMUSIC] = self._call_backend(
                YTMUSIC,
                self._ytmusic.search,
                text,
                min(cfg.search_limit, limit),
                timeout=cfg.search_timeout_s,
            )
        if self._ytdlp is not None:
            calls[YTDLP] = self._call_backend(
                YTDLP,
                self._ytdlp.search,
                text,
                min(cfg.ytdlp_search_count, limit),
                timeout=cfg.search_timeout_s,
            )
        if not calls:
            raise ProviderUnavailable("no YouTube backend enabled")

        tasks = {name: asyncio.ensure_future(call) for name, call in calls.items()}
        late: asyncio.Future[list[Track]] | None = None
        try:
            if soft_wait_s is not None and YTMUSIC in tasks and YTDLP in tasks:
                songs, videos = tasks[YTMUSIC], tasks[YTDLP]
                await asyncio.wait({songs})
                if not videos.done() and _answered(songs):
                    left = started + soft_wait_s - loop.time()
                    if left > 0:
                        await asyncio.wait({videos}, timeout=left)
                    if not videos.done():
                        late = videos
            rest = [task for task in tasks.values() if task is not late]
            if rest:
                await asyncio.wait(rest)
        except BaseException:
            for task in tasks.values():
                task.cancel()
            raise
        results: dict[BackendName, list[Track]] = {}
        errors: dict[BackendName, BaseException] = {}
        for name, task in tasks.items():
            if task is late:
                continue
            if task.cancelled():
                raise asyncio.CancelledError()
            outcome = task.exception()
            if isinstance(outcome, Exception):
                errors[name] = outcome
            elif outcome is not None:
                raise outcome
            else:
                results[name] = task.result()
        if not results:
            reasons = "; ".join(f"{n}: {_describe(e)}" for n, e in errors.items())
            raise ProviderUnavailable(f"all YouTube backends failed: {reasons}")
        missing = [*errors, *([YTDLP] if late is not None else [])]
        if missing:
            # Fill the missing backends' share from this query's last stored results.
            previous = _load_tracks(await self._cache_get(R_PREFIX + norm)) or []
            for name in missing:
                results[name] = [t for t in previous if t.extras.get("source") == name]
        if errors:
            ttl: float | None = PARTIAL_TTL_S
        else:
            ttl = LATE_TTL_S if late is not None else None
        page = SearchPage(tracks=_merge(results, limit), partial=bool(missing), cache_ttl_s=ttl)
        return page, late

    async def _call_backend(
        self, name: BackendName, fn: Callable[..., T], *args: Any, timeout: float
    ) -> T:
        """Run one blocking backend call with breaker, thread cap, timeout and health."""
        state = self._states[name]
        clock = self.ctx.clock
        if not state.available(clock.monotonic()):
            raise BackendCoolingDown(f"{name} skipped after {state.failures} failures in a row")
        deadline = asyncio.get_running_loop().time() + timeout
        try:
            result = await self._slots[name].run(self.ctx, fn, args, deadline)
        except NotFound:
            self._backend_ok(name)  # the backend answered; the item just is not there
            raise
        except Exception as exc:  # TimeoutError from run_sync included
            self._backend_failed(name, exc)
            raise
        self._backend_ok(name)
        return result

    def _backend_ok(self, name: str) -> None:
        state = self._states[name]
        if state.failures:
            self.ctx.log.info("youtube: %s backend recovered", name)
        state.failures, state.last_error, state.open_until = 0, None, 0.0

    def _backend_failed(self, name: str, exc: BaseException) -> None:
        state = self._states[name]
        state.failures += 1
        state.last_error = type(exc).__name__
        if state.failures >= BREAKER_THRESHOLD:
            cooldown = min(
                BREAKER_BASE_S * 2 ** (state.failures - BREAKER_THRESHOLD), BREAKER_MAX_S
            )
            state.open_until = self.ctx.clock.monotonic() + cooldown
        level = logging.WARNING if state.failures == 1 else logging.DEBUG
        self.ctx.log.log(level, "youtube: %s backend failed: %s", name, _describe(exc))

    # -- search history ------------------------------------------------------------------

    async def _remember(self, norm: str, text: str, tracks: list[Track], *, at: float) -> None:
        cache = self.ctx.cache
        async with self._history_lock:
            for entry in await self._history():
                if entry.norm == norm or abs(entry.at - at) > COALESCE_WINDOW_S:
                    continue
                if entry.norm.startswith(norm) or norm.startswith(entry.norm):
                    if entry.at > at:
                        return  # a newer, related query (finished first) already won
                    await cache.delete(Q_PREFIX + entry.norm)
                    await cache.delete(R_PREFIX + entry.norm)
            await cache.set(Q_PREFIX + norm, {"text": text, "at": at}, ttl_s=QUERY_TTL_S)
            await cache.set(R_PREFIX + norm, _dump_tracks(tracks), ttl_s=RESULTS_TTL_S)
            for entry in (await self._history())[self.cfg.history_size :]:
                await cache.delete(Q_PREFIX + entry.norm)
                await cache.delete(R_PREFIX + entry.norm)

    async def _history(self) -> list[_HistoryEntry]:
        """Remembered queries, newest first."""
        try:
            keys = await self.ctx.cache.keys(Q_PREFIX)
        except Exception as exc:
            raise ProviderUnavailable(f"search history unreadable: {_describe(exc)}") from exc
        entries: list[_HistoryEntry] = []
        for key in keys:
            value = await self._cache_get(key)
            if not isinstance(value, dict):
                continue
            text, at = value.get("text"), value.get("at")
            norm = key[len(Q_PREFIX) :]
            if not norm or not isinstance(text, str) or not isinstance(at, int | float):
                continue
            entries.append(_HistoryEntry(norm=norm, text=sanitize(text) or norm, at=float(at)))
        entries.sort(key=lambda e: (-e.at, e.norm))
        return entries

    # -- browse --------------------------------------------------------------------------

    async def browse_roots(self) -> list[Node]:
        nodes = [
            Node(
                provider=self.id,
                key=SEARCHES_KEY,
                title="Searches",
                kind="folder",
                has_children=True,
            )
        ]
        for spec in self.cfg.playlists:
            playlist_id = spec.playlist_id
            title = spec.title or await self._cached_title(playlist_id) or playlist_id
            cached = await self._cache_get(PL_PREFIX + playlist_id)  # counted, not parsed
            nodes.append(
                Node(
                    provider=self.id,
                    key=PLAYLIST_PREFIX + playlist_id,
                    title=title,
                    kind="playlist",
                    track_count=len(cached) if isinstance(cached, list) else None,
                )
            )
        return nodes

    async def browse(self, node_key: str, page: PageRequest) -> NodePage:
        if node_key == SEARCHES_KEY:
            return await self._browse_searches()
        if node_key.startswith(SEARCH_PREFIX):
            return await self._browse_search(node_key[len(SEARCH_PREFIX) :], page)
        if node_key.startswith(PLAYLIST_PREFIX):
            return await self._browse_playlist(node_key[len(PLAYLIST_PREFIX) :], page)
        raise NotFound(f"unknown YouTube node {node_key!r}")

    async def _browse_searches(self) -> NodePage:
        nodes: list[Node] = []
        for entry in (await self._history())[: self.cfg.history_size]:
            stored = await self._cache_get(R_PREFIX + entry.norm)
            nodes.append(
                Node(
                    provider=self.id,
                    key=SEARCH_PREFIX + entry.norm,
                    title=entry.text,
                    kind="search",
                    track_count=len(stored) if isinstance(stored, list) else None,
                )
            )
        return NodePage(nodes=nodes, cache_ttl_s=SEARCH_LIST_TTL_S)

    async def _browse_search(self, norm: str, page: PageRequest) -> NodePage:
        tracks = _load_tracks(await self._cache_get(R_PREFIX + norm)) if norm else None
        if tracks is not None:
            return _paged(tracks, page, cache_ttl_s=SEARCH_NODE_TTL_S)
        entry = await self._cache_get(Q_PREFIX + norm) if norm else None
        text = entry.get("text") if isinstance(entry, dict) else None
        if not isinstance(text, str) or not sanitize(text):
            raise NotFound(f"no remembered YouTube search {norm!r}")
        # The results expired: search again, keeping the query's place in the history.
        cfg = self.cfg
        result, _late = await self._search_backends(
            sanitize(text), norm, cfg.search_limit + cfg.ytdlp_search_count
        )
        if result.tracks:
            await self._cache_set(R_PREFIX + norm, _dump_tracks(result.tracks), RESULTS_TTL_S)
        ttl = PARTIAL_TTL_S if result.partial else SEARCH_NODE_TTL_S
        return _paged(result.tracks, page, cache_ttl_s=ttl)

    async def _browse_playlist(self, playlist_id: str, page: PageRequest) -> NodePage:
        if not any(spec.playlist_id == playlist_id for spec in self.cfg.playlists):
            raise NotFound(f"YouTube playlist {playlist_id!r} is not configured")
        tracks = await self._playlist_tracks(playlist_id)
        return _paged(tracks, page, cache_ttl_s=PLAYLIST_TTL_S)

    async def _playlist_tracks(self, playlist_id: str) -> list[Track]:
        cached = _load_tracks(await self._cache_get(PL_PREFIX + playlist_id))
        if cached is not None:
            return cached
        if await self._cache_get(PM_PREFIX + playlist_id):
            raise NotFound(f"YouTube playlist {playlist_id} does not exist (cached)")
        # One listing per playlist at a time, shielded: when the core's deadline cancels
        # this browse, the listing still finishes and lands in the cache for next time.
        task = self._playlist_tasks.get(playlist_id)
        if task is None:
            task = asyncio.create_task(
                self._fetch_playlist(playlist_id), name=f"youtube-playlist:{playlist_id}"
            )
            self._playlist_tasks[playlist_id] = task
            task.add_done_callback(lambda done: self._playlist_done(playlist_id, done))
        return await asyncio.shield(task)

    def _playlist_done(self, playlist_id: str, task: asyncio.Task[list[Track]]) -> None:
        if self._playlist_tasks.get(playlist_id) is task:
            del self._playlist_tasks[playlist_id]
        if not task.cancelled():
            task.exception()  # retrieved here so an unawaited failure is not logged by asyncio

    async def _fetch_playlist(self, playlist_id: str) -> list[Track]:
        if self._ytdlp is None:
            raise ProviderUnavailable("YouTube playlists need the ytdlp backend, which is off")
        try:
            title, tracks = await self._call_backend(
                YTDLP, self._ytdlp.playlist, playlist_id, timeout=self.cfg.playlist_timeout_s
            )
        except NotFound:
            await self._cache_set(PM_PREFIX + playlist_id, True, MISSING_PLAYLIST_TTL_S)
            raise
        except ProviderError:
            raise
        except Exception as exc:  # yt-dlp errors and timeouts are outages, not bugs
            raise ProviderUnavailable(f"ytdlp: {_describe(exc)}") from exc
        if title:
            await self._cache_set(PT_PREFIX + playlist_id, title, TITLE_TTL_S)
        await self._cache_set(PL_PREFIX + playlist_id, _dump_tracks(tracks), PLAYLIST_TTL_S)
        return tracks

    async def _cached_title(self, playlist_id: str) -> str | None:
        title = await self._cache_get(PT_PREFIX + playlist_id)
        if not isinstance(title, str):
            return None
        return sanitize(title) or None

    async def _cache_get(self, key: str) -> Any | None:
        """Read the provider cache; a failing cache reads as a miss."""
        try:
            return await self.ctx.cache.get(key)
        except Exception as exc:
            self.ctx.log.warning("youtube: cache read %s failed: %s", key[:3], _describe(exc))
            return None

    async def _cache_set(self, key: str, value: Any, ttl_s: float) -> None:
        """Write the provider cache; a failed write is logged, never raised."""
        try:
            await self.ctx.cache.set(key, value, ttl_s=ttl_s)
        except Exception as exc:
            self.ctx.log.warning("youtube: cache write %s failed: %s", key[:3], _describe(exc))

    # -- links (hub get) -----------------------------------------------------------------

    @staticmethod
    def parse_url(url: str) -> YouTubeLink | None:
        """The video or playlist a YouTube link names."""
        return parse_youtube_url(url)

    async def list_from_url(self, url: str) -> SourceList:
        """The tracks behind a YouTube link: a playlist in its order, or one video."""
        link = parse_youtube_url(url)
        if link is None:
            raise NotFound("not a YouTube playlist or video link")
        if link.kind == "playlist":
            tracks = await self._playlist_tracks(link.id)
            title = await self._cached_title(link.id) or f"YouTube playlist {link.id}"
        else:
            if self._ytdlp is None:
                raise ProviderUnavailable("YouTube links need the ytdlp backend, which is off")
            try:
                track = await self._call_backend(
                    YTDLP, self._ytdlp.video, link.id, timeout=self.cfg.playlist_timeout_s
                )
            except ProviderError:
                raise
            except Exception as exc:  # yt-dlp errors and timeouts are outages, not bugs
                raise ProviderUnavailable(f"ytdlp: {_describe(exc)}") from exc
            tracks = [track]
            artists = ", ".join(track.artists)
            title = f"{artists} - {track.title}" if artists else track.title
        return SourceList(
            provider=self.id, kind=link.kind, key=link.key, title=title, url=url, tracks=tracks
        )

    # -- artwork -------------------------------------------------------------------------

    async def artwork(self, ref: ArtworkRef) -> bytes | None:
        url = ref.url
        if not url and VIDEO_ID_RE.fullmatch(ref.key):
            url = FALLBACK_ARTWORK.format(ref.key)
        if not url or not url.startswith(("https://", "http://")):
            return None
        try:
            response = await self.ctx.http.get(url, follow_redirects=True)
        except ProviderUnavailable as exc:
            # The image CDN is not the search API; a missing thumbnail is not an outage.
            self.ctx.log.debug("youtube: artwork %s failed: %s", ref.key, exc)
            return None
        if response.status_code != 200:
            return None
        content_type = response.headers.get("content-type", "")
        if content_type and not content_type.lower().startswith("image/"):
            return None
        return response.content or None

    # -- helpers -------------------------------------------------------------------------

    def _enabled(self) -> list[BackendName]:
        names: list[BackendName] = []
        if self._ytmusic is not None:
            names.append(YTMUSIC)
        if self._ytdlp is not None:
            names.append(YTDLP)
        return names


def _answered(task: asyncio.Future[list[Track]]) -> bool:
    """A finished backend call that returned tracks."""
    return not task.cancelled() and task.exception() is None and bool(task.result())


def _merge(results: Mapping[BackendName, Sequence[Track]], limit: int) -> list[Track]:
    """Songs first, then videos whose id is new; at most ``limit``."""
    merged: list[Track] = []
    seen: set[str] = set()
    for name in MERGE_ORDER:
        for track in results.get(name, ()):
            if track.key not in seen:
                seen.add(track.key)
                merged.append(track)
    return merged[:limit]


def _paged(tracks: list[Track], page: PageRequest, *, cache_ttl_s: float | None) -> NodePage:
    offset = max(0, page.offset)
    chunk = tracks[offset : offset + max(0, page.limit)]
    end = offset + len(chunk)
    return NodePage(
        tracks=chunk,
        total_tracks=len(tracks),
        next_offset=end if chunk and end < len(tracks) else None,
        cache_ttl_s=cache_ttl_s,
    )


def _dump_tracks(tracks: Sequence[Track]) -> list[dict[str, Any]]:
    return [t.model_dump(mode="json") for t in tracks]


def _load_tracks(value: Any) -> list[Track] | None:
    """Tracks from a cached dump; None when nothing usable is cached."""
    if not isinstance(value, list):
        return None
    tracks: list[Track] = []
    for item in value:
        try:
            tracks.append(Track.model_validate(item))
        except ValidationError:
            continue  # one bad row (an older format) must not hide the rest
    return tracks


def _describe(exc: BaseException) -> str:
    lines = str(exc).strip().splitlines()
    message = lines[0][:200] if lines else ""
    return f"{type(exc).__name__}: {message}" if message else type(exc).__name__
