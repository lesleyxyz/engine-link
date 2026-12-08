"""Spotify provider: anonymous catalog search, plus the user's own library (Liked Songs and
playlists) once they log in with ``hub spotify-login``. Discovery only: nothing here is
playable.

Backends
    ``webapi.SpotifyWebClient`` (``web = "anonymous"``, the default; or ``"cookie"``): the
    web player's private API, no login. Search and lookup before login, the fallback after
    it, and the only way to read ``public_playlists`` and playlists Spotify's Web API will
    not serve.

    ``api.SpotifyApi``: the official Web API through spotipy with the user's own developer
    app (``client_id``) and the PKCE token stored by ``hub spotify-login``.

Library (logged in)
    A background loop syncs Liked Songs and the user's playlists into ``ctx.index`` at start
    and every ``library_sync_interval_s``: collection ``"liked"`` and one per playlist,
    ``"playlist:me/<spotify playlist id>"``. Playlists whose ``snapshot_id`` did not change
    are skipped; Liked Songs (which has no snapshot) is refetched only when its total or its
    first page changed. Snapshot ids, names and counts live in a manifest in ``ctx.cache``,
    so the tree survives restarts. A failing sync never wipes anything: the last synced
    library keeps being served and health turns degraded. Since February 2026 the Web API
    only serves the items of playlists the user owns or collaborates on; the others are read
    through the web client when it is on, else left out (and counted in health).
    ``ctx.notify_changed()`` is called when the tree changed. The stored token is re-read
    every ``TOKEN_POLL_S``, so a login or logout while the hub runs takes effect without a
    restart.

Search
    Logged in: the user's own matches from the index first, then the official search
    (``type=track``, at most 10 per request since February 2026, so larger limits take
    several requests). Not logged in: the web client. When the preferred backend fails the
    other one answers and the page is marked partial; backend failures never reach the
    registry as errors, so one broken backend cannot open the circuit for the library.

Lookup uses the official track endpoint when logged in, else the web client, else the
index.

Links (``list_from_url``, for ``hub get``): an open.spotify.com playlist, album or track.
A playlist of the synced library is read from the index; others through the Web API
(owners and collaborators only since February 2026), else the web client. Albums need
the login: their tracks come from the album endpoint, then one track request each for the
ISRC (Beatport matching), since the batch track endpoint is closed to developer apps. Artwork is a GET of the cover URL (``ctx.http``, Spotify image CDN hosts only).

BPM and key (``features.py``)
    Spotify's track objects have neither, so they come from audio features: Spotify's own
    endpoint while it lets this app in (``audio_features = "auto"``), else ReccoBeats
    (``reccobeats = true``). Search and lookup apply what is cached and queue the rest for
    a background worker: a page with tracks still waiting is cached by the registry for
    ``PENDING_FEATURES_TTL_S`` only, so the next search shows the values. Each cycle, after
    the sync, the library (index) and public playlists are filled too; values that land
    are written into the index and the stored public playlists, then
    ``ctx.notify_changed()`` drops the cached browse pages. Resynced tracks keep the
    values their stored copy had.
"""

from __future__ import annotations

import asyncio
import contextlib
import math
import re
from collections.abc import Awaitable, Callable, Mapping, Sequence
from typing import Any, ClassVar, Literal
from urllib.parse import urlsplit

from pydantic import BaseModel, Field, ValidationError, field_validator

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
    TrackFilter,
)
from hub.core.musickeys import parse_key
from hub.core.text import sanitize
from hub.providers.base import (
    AuthExpired,
    BaseProvider,
    NotFound,
    ProviderConfig,
    ProviderContext,
    ProviderError,
    ProviderUnavailable,
    RateLimited,
)
from hub.providers.spotify.api import (
    PAGE_LIMIT,
    SEARCH_PAGE_LIMIT,
    AccessDenied,
    SessionFactory,
    SpotifyApi,
)
from hub.providers.spotify.auth import (
    DEFAULT_REDIRECT_URI,
    DEFAULT_SCOPES,
    LOGIN_HINT,
    SecretsTokenCache,
    make_session,
    normalize_scopes,
    resolve_client_id,
    validate_client_id,
    validate_redirect_uri,
)
from hub.providers.spotify.features import (
    RECCOBEATS_HOST,
    RECCOBEATS_MAX_BATCH,
    RECCOBEATS_RATE_PER_S,
    AudioFeatures,
    Features,
    FeaturesSettings,
    apply_features,
    carry_features,
    wants_features,
)
from hub.providers.spotify.mapping import (
    LIKED_KEY,
    LIKED_TITLE,
    PLAYLIST_KEY_PREFIX,
    PROVIDER_ID,
    PUBLIC_PLAYLIST_KEY_PREFIX,
    TRACK_URI_PREFIX,
    SpotifyLink,
    image_url_for_key,
    map_api_track,
    map_library_entry,
    parse_spotify_url,
    playlist_id_from_ref,
    playlist_key,
    public_playlist_key,
    track_id_from_uri,
    track_uri,
)
from hub.providers.spotify.webapi import SpotifyWebClient, WebBackend, WebMode

BROWSE_TTL_S = 300.0
SEARCH_TTL_S = 300.0
PARTIAL_SEARCH_TTL_S = 60.0
# A search page with tracks still waiting for their BPM and key: ask again soon.
PENDING_FEATURES_TTL_S = 30.0
FEATURES_READ_BUDGET_S = 0.1  # cached BPM and key a search or lookup may wait for
MIN_FALLBACK_S = 0.25  # search budget left below which no fallback is tried
LOOKUP_TIMEOUT_S = 4.0
ARTWORK_TIMEOUT_S = 5.0
MAX_IMAGE_BYTES = 5 * 1024 * 1024
PUBLIC_FETCH_TIMEOUT_S = 60.0
MAX_PUBLIC_TRACKS = 1000
MAX_ALBUM_LOOKUPS = 100  # full track objects fetched for an album's ISRCs
TOKEN_POLL_S = 30.0
CREDENTIALS_TIMEOUT_S = 10.0
UPSERT_BATCH = 1000
MAX_PAGES = 5000  # guards against a paging loop that never ends
UNTITLED_PLAYLIST = "Untitled playlist"

MANIFEST_CACHE_KEY = "library:manifest"
PUBLIC_CACHE_PREFIX = "public:"
STATE_TTL_S = 10 * 365 * 24 * 3600.0  # provider state, not a cache: keep it
MANIFEST_VERSION = 1

_IMAGE_HOSTS = ("scdn.co", "spotifycdn.com")

SyncOutcome = Literal["synced", "unchanged", "failed", "skipped"]
WebFactory = Callable[[ProviderContext, WebMode], WebBackend]


class SpotifyConfig(ProviderConfig):
    """``[providers.spotify]``."""

    # The Client ID of the user's own Spotify developer app (PKCE: no client secret).
    # None: the secret spotify.client_id (env SPOTIFY_CLIENT_ID).
    client_id: str | None = None
    # Must be listed exactly under the app's Redirect URIs. http only on a loopback IP.
    redirect_uri: str = DEFAULT_REDIRECT_URI
    scopes: list[str] = Field(default_factory=lambda: list(DEFAULT_SCOPES))
    # Unofficial web-player backend: anonymous catalog search before login, the fallback
    # after it, public playlists. "cookie" uses the secret spotify.sp_dc.
    web: Literal["off", "anonymous", "cookie"] = "anonymous"
    library_sync_interval_s: int = Field(default=600, ge=60)
    # Playlist ids, spotify:playlist: URIs or open.spotify.com links, shown read-only.
    public_playlists: list[str] = Field(default_factory=list)
    search_limit: int = Field(default=10, ge=1, le=50)
    # "from_token": the logged-in account's country; else a two-letter country code.
    market: str = "from_token"
    request_timeout_s: float = Field(default=8.0, gt=0, le=60)  # one Web API HTTP request
    search_timeout_s: float = Field(default=2.0, gt=0, le=30)  # remote search, fallback included
    sync_timeout_s: float = Field(default=900.0, ge=30, le=6 * 3600)  # one library sync
    # BPM and key (features.py). "auto": Spotify's audio-features endpoint while it lets
    # this app in (403 for apps created after 2024-11-27, then remembered); "off": never.
    audio_features: Literal["auto", "off"] = "auto"
    reccobeats: bool = True  # the free ReccoBeats API, for what Spotify does not answer
    # ReccoBeats ids per request (it refuses more than 40).
    features_batch_size: int = Field(default=RECCOBEATS_MAX_BATCH, ge=1, le=RECCOBEATS_MAX_BATCH)
    features_timeout_s: float = Field(default=10.0, gt=0, le=60)  # one audio-features request
    # Filling the library's BPM and key after a sync (what was found so far is kept).
    features_sync_timeout_s: float = Field(default=900.0, ge=30, le=6 * 3600)

    @field_validator("client_id")
    @classmethod
    def _client_id(cls, value: str | None) -> str | None:
        if value is None or not value.strip():
            return None
        return validate_client_id(value)

    @field_validator("redirect_uri")
    @classmethod
    def _redirect_uri(cls, value: str) -> str:
        return validate_redirect_uri(value)

    @field_validator("scopes")
    @classmethod
    def _scopes(cls, value: list[str]) -> list[str]:
        return list(normalize_scopes(value))

    @field_validator("public_playlists")
    @classmethod
    def _public_playlists(cls, value: list[str]) -> list[str]:
        ids: list[str] = []
        for item in value:
            pid = playlist_id_from_ref(item)
            if pid is None:
                raise ValueError(
                    f"not a Spotify playlist id, URI or link: {item!r} "
                    "(e.g. https://open.spotify.com/playlist/37i9dQZF1DXcBWIGoYBM5M)"
                )
            if pid not in ids:
                ids.append(pid)
        return ids

    @field_validator("market")
    @classmethod
    def _market(cls, value: str) -> str:
        text = value.strip()
        if text.casefold() == "from_token":
            return "from_token"
        code = text.upper()
        if not re.fullmatch(r"[A-Z]{2}", code):
            raise ValueError(
                "market must be 'from_token' or a two-letter country code such as 'US'"
            )
        return code


class _PlaylistEntry(BaseModel):
    id: str
    name: str
    snapshot_id: str | None = None
    count: int = 0
    # "api": items from the Web API; "web": from the web client (a playlist the Web API
    # does not serve); "none": unreadable, left out of the tree.
    via: Literal["api", "web", "none"] = "api"


class _Manifest(BaseModel):
    version: int = MANIFEST_VERSION
    synced_at: float | None = None
    liked_count: int = 0
    liked_head: list[str] = Field(default_factory=list)  # first page of Liked Songs
    playlists: list[_PlaylistEntry] = Field(default_factory=list)  # Spotify's order


class _PublicPlaylist(BaseModel):
    name: str
    total: int = 0
    tracks: list[Track] = Field(default_factory=list)


def _default_web_factory(ctx: ProviderContext, mode: WebMode) -> WebBackend:
    return SpotifyWebClient(ctx, mode=mode)


class SpotifyProvider(BaseProvider):
    id = PROVIDER_ID
    title = "Spotify"
    tag = "SP"
    capabilities = frozenset(
        {Capability.SEARCH, Capability.BROWSE, Capability.LOOKUP, Capability.ARTWORK}
    )
    config_model = SpotifyConfig
    default_rate_limit_per_s = 5.0  # ctx.http: the web client and covers
    # Covers must not eat the web client's budget; ReccoBeats gets a polite rate of its own.
    host_rate_limits: ClassVar[Mapping[str, float]] = {
        "i.scdn.co": 20.0,
        RECCOBEATS_HOST: RECCOBEATS_RATE_PER_S,
    }
    default_timeout_s = 10.0

    def __init__(
        self,
        *,
        web_factory: WebFactory | None = None,
        session_factory: SessionFactory | None = None,
    ) -> None:
        super().__init__()
        self._web_factory = web_factory or _default_web_factory
        self._session_factory = session_factory or make_session
        self._cfg = SpotifyConfig()
        self._tokens: SecretsTokenCache | None = None
        self._client_id: str | None = None
        self._api: SpotifyApi | None = None
        self._web: WebBackend | None = None
        self._manifest: _Manifest | None = None
        self._public: dict[str, _PublicPlaylist] = {}
        self._problems: dict[str, str] = {}  # "auth", "official", "sync", "web" -> reason
        self._public_missing: set[str] = set()
        self._features: AudioFeatures | None = None
        self._features_dirty = False  # values landed in the index or a public playlist
        self._sync_lock = asyncio.Lock()
        self._wakeup = asyncio.Event()
        self._first_sync = asyncio.Event()
        self._loop_task: asyncio.Task[None] | None = None
        self._cycle_task: asyncio.Task[Any] | None = None
        self.syncs = 0  # library syncs that wrote something (diagnostics and tests)

    # -- lifecycle -----------------------------------------------------------------------

    async def start(self, ctx: ProviderContext) -> None:
        await super().start(ctx)
        cfg = ctx.config
        self._cfg = (
            cfg
            if isinstance(cfg, SpotifyConfig)
            else SpotifyConfig.model_validate(cfg if isinstance(cfg, dict) else {})
        )
        self._tokens = SecretsTokenCache(ctx.secrets)
        self._manifest = await self._load_manifest()
        await self._load_public()
        if self._cfg.web != "off":
            self._web = self._web_factory(ctx, self._cfg.web)
        self._features = AudioFeatures(
            ctx,
            FeaturesSettings(
                official=self._cfg.audio_features == "auto",
                reccobeats=self._cfg.reccobeats,
                batch_size=self._cfg.features_batch_size,
                timeout_s=self._cfg.features_timeout_s,
            ),
            official=self._api_or_none,
            client_id=lambda: self._client_id,
            on_landed=self._features_landed,
            on_idle=self._features_idle,
        )
        try:
            await asyncio.wait_for(self.reload_login(notify=False), CREDENTIALS_TIMEOUT_S)
        except TimeoutError:
            ctx.log.warning(
                "spotify: reading the stored login timed out; retrying in the background"
            )
        # Syncing runs in the background: start() runs under the registry's timeout and the
        # tree is served from the stored manifest meanwhile.
        self._loop_task = asyncio.create_task(self._sync_loop(), name="spotify-library-loop")

    async def stop(self) -> None:
        tasks = [t for t in (self._loop_task, self._cycle_task) if t is not None]
        self._loop_task = self._cycle_task = None
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.wait(tasks, timeout=10.0)
        if self._features is not None:
            await self._features.aclose()
        web, self._web = self._web, None
        if web is not None:
            try:
                await web.aclose()
            except Exception:
                self.ctx.log.debug("spotify: closing the web client failed", exc_info=True)
        self._close_api()

    def request_sync(self) -> None:
        """Sync the library now instead of at the next interval."""
        self._wakeup.set()

    async def wait_first_sync(self, timeout: float | None = None) -> None:
        """Wait until the first background cycle has finished (successfully or not)."""
        await asyncio.wait_for(self._first_sync.wait(), timeout)

    async def wait_features(self, timeout: float | None = None) -> None:
        """Wait until the queued BPM and key fetches are done."""
        if self._features is not None:
            await self._features.wait_idle(timeout)

    # -- credentials -----------------------------------------------------------------------

    @property
    def tokens(self) -> SecretsTokenCache:
        if self._tokens is None:
            raise RuntimeError("spotify provider used before start()")
        return self._tokens

    def _logged_in(self) -> bool:
        """A login is stored (it may have expired: the synced library is still served)."""
        return self._tokens is not None and self._tokens.token is not None

    async def reload_login(self, *, notify: bool = True) -> bool:
        """Re-read the stored token and client id; True when either changed."""
        changed = await self.tokens.load()
        token = self.tokens.token
        cid = await resolve_client_id(self.ctx.secrets, self._cfg.client_id)
        if cid is None and token is not None and isinstance(token.get("client_id"), str):
            cid = token["client_id"]  # logged in with --client-id and nothing configured
        if cid != self._client_id:
            self._client_id = cid
            self._close_api()
            changed = True
        if changed:
            for name in ("auth", "official", "sync"):
                self._problems.pop(name, None)
            self.ctx.log.info("spotify: %s", "logged in" if token is not None else "not logged in")
            if notify:
                self._notify()
        return changed

    def _api_or_none(self) -> SpotifyApi | None:
        if self._client_id is None or not self._logged_in():
            return None
        if self._api is None:
            self._api = SpotifyApi(
                client_id=self._client_id,
                redirect_uri=self._cfg.redirect_uri,
                scopes=self._cfg.scopes,
                tokens=self.tokens,
                run_sync=self.ctx.run_sync,
                clock=self.ctx.clock,
                log=self.ctx.log,
                request_timeout_s=self._cfg.request_timeout_s,
                session_factory=self._session_factory,
            )
        return self._api

    def _close_api(self) -> None:
        api, self._api = self._api, None
        if api is not None:
            api.close()

    @property
    def _market(self) -> str | None:
        # With a user token Spotify uses the account's country anyway ("from_token").
        return None if self._cfg.market == "from_token" else self._cfg.market

    # -- health ----------------------------------------------------------------------------

    async def health(self) -> ProviderHealth:
        reasons: list[str] = []
        degraded = False
        tokens = self._tokens
        if tokens is None or tokens.token is None:
            if tokens is not None and tokens.unreadable:
                degraded = True
                reasons.append(f"the stored Spotify login is unreadable: {LOGIN_HINT}")
            else:
                hint = f"not logged in: {LOGIN_HINT}"
                if self._client_id is None:
                    hint += " (first set client_id to your Spotify app's Client ID)"
                hint += "; anonymous catalog search only" if self._web is not None else ""
                reasons.append(hint)
            if self._web is None:
                degraded = True
        else:
            if self._client_id is None:
                degraded = True
                reasons.append("logged in, but no client_id is configured")
            for name in ("auth", "official"):
                if name in self._problems:
                    degraded = True
                    reasons.append(self._problems[name])
            wait = self._api.blocked_for() if self._api is not None else 0.0
            if wait > 0:
                degraded = True
                reasons.append(
                    f"rate limited by the Spotify Web API; next try in {math.ceil(wait)} s"
                )
            if "sync" in self._problems:
                degraded = True
                reasons.append(f"library sync: {self._problems['sync']}")
            manifest = self._manifest
            hidden = [p for p in manifest.playlists if p.via == "none"] if manifest else []
            if hidden:
                reasons.append(
                    f"{len(hidden)} followed playlist(s) left out: the Web API only serves "
                    "playlists you own or collaborate on"
                    + ("" if self._web is not None else " (web = 'anonymous' reads them)")
                )
        if "web" in self._problems:
            degraded = True
            reasons.append(f"web client: {self._problems['web']}")
        if self._public_missing:
            reasons.append(f"{len(self._public_missing)} public playlist(s) not found")
        note = self._features.health_note() if self._features is not None else None
        if note:
            reasons.append(note)
        return ProviderHealth(
            status=HealthStatus.DEGRADED if degraded else HealthStatus.OK,
            reason="; ".join(reasons) or None,
            checked_at=self.ctx.clock.now(),
        )

    def _failed(self, backend: str, exc: BaseException) -> None:
        """Record a backend failure for health (logging transitions, not every call)."""
        key = "auth" if backend == "official" and isinstance(exc, AuthExpired) else backend
        reason = _describe(exc)
        if key == "official" and isinstance(exc, RateLimited):
            return  # health reads the client's cool-down instead
        if self._problems.get(key) != reason:
            expected = isinstance(exc, ProviderError | TimeoutError)
            self.ctx.log.warning(
                "spotify: %s: %s",
                "Web API" if backend == "official" else backend,
                reason,
                exc_info=None if expected else exc,
            )
        self._problems[key] = reason

    def _ok(self, backend: str) -> None:
        keys = ("auth", "official") if backend == "official" else (backend,)
        for key in keys:
            if self._problems.pop(key, None) is not None:
                self.ctx.log.info("spotify: %s recovered", key)

    def _notify(self) -> None:
        notify = self.ctx.notify_changed
        if notify is not None:
            notify()

    # -- background loop -------------------------------------------------------------------

    async def _sync_loop(self) -> None:
        loop = asyncio.get_running_loop()
        next_cycle = 0.0  # loop time: run right away
        while True:
            try:
                changed = await asyncio.wait_for(self.reload_login(), CREDENTIALS_TIMEOUT_S)
                if changed or self._wakeup.is_set() or loop.time() >= next_cycle:
                    self._wakeup.clear()
                    await self._run_cycle()
                    next_cycle = loop.time() + self._cfg.library_sync_interval_s
                    if self._api is not None:
                        next_cycle = max(next_cycle, loop.time() + self._api.blocked_for())
            except TimeoutError:
                self.ctx.log.warning("spotify: reading the stored login timed out")
            except Exception:
                self.ctx.log.exception("spotify: background cycle crashed")
            self._first_sync.set()
            wait = min(TOKEN_POLL_S, max(next_cycle - loop.time(), 0.0))
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(self._wakeup.wait(), timeout=wait)

    async def _run_cycle(self) -> None:
        """One sync plus public-playlist refresh, as tracked background work when the core
        offers it (ctx.spawn), else in this loop."""
        spawn = self.ctx.spawn
        if spawn is None:
            await self._cycle()
            return
        task = spawn(self._cycle(), name="library sync")
        self._cycle_task = task
        try:
            await asyncio.wait({task})
        finally:
            self._cycle_task = None
        if not task.cancelled() and task.exception() is not None:
            self.ctx.log.error("spotify: library sync failed", exc_info=task.exception())

    async def _cycle(self) -> None:
        try:
            async with asyncio.timeout(self._cfg.sync_timeout_s):
                await self.sync_library()
                await self.refresh_public_playlists()
        except TimeoutError:
            self._problems["sync"] = (
                f"timed out after {self._cfg.sync_timeout_s:g} s; serving the last synced library"
            )
            self.ctx.log.warning("spotify: library sync timed out")
        await self.enrich_stored()

    # -- library sync ----------------------------------------------------------------------

    async def sync_library(self, *, force: bool = False) -> SyncOutcome:
        """Sync Liked Songs and playlists into the index (see the module docs)."""
        async with self._sync_lock:
            api = self._api_or_none()
            if api is None:
                self._problems.pop("sync", None)
                return "skipped"
            try:
                outcome = await self._sync(api, force=force)
            except ProviderError as exc:
                self._failed("official", exc)
                if not isinstance(exc, AuthExpired | RateLimited):  # those have their own reason
                    self._problems["sync"] = f"{_describe(exc)}; serving the last synced library"
                return "failed"
            self._ok("official")
            self._problems.pop("sync", None)
            return outcome

    async def _pages(self, fetch: Callable[[int], Awaitable[Any]], first: Any = None) -> list[Any]:
        """Every item of a paged Web API listing, in order."""
        items: list[Any] = []
        page = first if first is not None else await fetch(0)
        for _ in range(MAX_PAGES):
            batch = page.get("items") if isinstance(page, dict) else None
            if not isinstance(batch, list):
                raise ProviderUnavailable("unexpected Web API answer (no items)")
            items.extend(batch)
            total = page.get("total")
            done = (
                not batch
                or not page.get("next")
                or (isinstance(total, int) and len(items) >= total)
            )
            if done:
                break
            page = await fetch(len(items))
        return items

    async def _sync(self, api: SpotifyApi, *, force: bool) -> SyncOutcome:
        index = self.ctx.index
        prev = self._manifest or _Manifest()
        market = self._market
        present = await index.collections()

        raw_playlists = await self._pages(lambda off: api.playlists(off, PAGE_LIMIT))
        first_liked = await api.saved_tracks(0, PAGE_LIMIT, market)
        liked_total = first_liked.get("total") if isinstance(first_liked, dict) else None
        head_items = first_liked.get("items") if isinstance(first_liked, dict) else None
        if not isinstance(liked_total, int) or not isinstance(head_items, list):
            raise ProviderUnavailable("unexpected Web API answer for Liked Songs")
        head = [t.key for t in map(map_library_entry, head_items) if t is not None]

        tracks: dict[str, Track] = {}
        rewritten: dict[str, list[str]] = {}
        liked_count = prev.liked_count
        liked_changed = (
            force
            or prev.synced_at is None
            or liked_total != prev.liked_count
            or head != prev.liked_head
            or (prev.liked_count > 0 and present.get(LIKED_KEY, 0) == 0)
        )
        if liked_changed:
            entries = await self._pages(
                lambda off: api.saved_tracks(off, PAGE_LIMIT, market), first=first_liked
            )
            rewritten[LIKED_KEY] = _collect(entries, tracks)
            liked_count = len(rewritten[LIKED_KEY])

        playlists: list[_PlaylistEntry] = []
        previous = {p.id: p for p in prev.playlists}
        for raw in raw_playlists:
            entry = await self._sync_playlist(
                api, raw, previous, present, rewritten, tracks, force=force
            )
            if entry is not None and all(p.id != entry.id for p in playlists):
                playlists.append(entry)

        await self._upsert(list(tracks.values()))
        for name, keys in rewritten.items():
            await index.set_collection(name, keys)
        live = {LIKED_KEY, *(playlist_key(p.id) for p in playlists if p.via != "none")}
        removed = [
            name
            for name in present
            if (name == LIKED_KEY or name.startswith(PLAYLIST_KEY_PREFIX)) and name not in live
        ]
        for name in removed:
            await index.delete_collection(name)
        if rewritten or removed:
            await self._prune(live)

        manifest = _Manifest(
            synced_at=self.ctx.clock.time(),
            liked_count=liked_count,
            liked_head=head,
            playlists=playlists,
        )
        tree_changed = (
            bool(rewritten)
            or bool(removed)
            or [(p.id, p.name, p.count, p.via) for p in playlists]
            != [(p.id, p.name, p.count, p.via) for p in prev.playlists]
            or liked_count != prev.liked_count
        )
        self._manifest = manifest
        await self._save_manifest(manifest)
        if not tree_changed:
            return "unchanged"
        self.syncs += 1
        self.ctx.log.info(
            "spotify: library synced: %d liked, %d playlists (%d refetched)",
            liked_count,
            len(playlists),
            sum(1 for name in rewritten if name != LIKED_KEY),
        )
        self._notify()
        return "synced"

    async def _sync_playlist(
        self,
        api: SpotifyApi,
        raw: Any,
        previous: dict[str, _PlaylistEntry],
        present: dict[str, int],
        rewritten: dict[str, list[str]],
        tracks: dict[str, Track],
        *,
        force: bool,
    ) -> _PlaylistEntry | None:
        if not isinstance(raw, dict):
            return None
        pid = playlist_id_from_ref(raw.get("id"))
        if pid is None:
            return None
        name = sanitize(raw.get("name") if isinstance(raw.get("name"), str) else "")
        snapshot = raw.get("snapshot_id") if isinstance(raw.get("snapshot_id"), str) else None
        key = playlist_key(pid)
        old = previous.get(pid)
        unchanged = (
            not force
            and old is not None
            and snapshot is not None
            and old.snapshot_id == snapshot
            and (old.count == 0 or present.get(key, 0) > 0)
            and not (old.via == "none" and self._web is not None)
        )
        if unchanged and old is not None:
            return old.model_copy(update={"name": name or UNTITLED_PLAYLIST})
        via: Literal["api", "web", "none"] = "api"
        try:
            entries = await self._pages(
                lambda off: api.playlist_items(pid, off, PAGE_LIMIT, self._market)
            )
            items = [t for t in map(map_library_entry, entries) if t is not None]
        except AccessDenied:
            # Not the user's playlist: since February 2026 the Web API keeps its items to
            # owners and collaborators.
            web_tracks = await self._web_playlist(pid)
            via = "none" if web_tracks is None else "web"
            items = web_tracks or []
        except NotFound:
            return None  # deleted between the listing and now
        keys = _collect(items, tracks, mapped=True)
        if via != "none":
            rewritten[key] = keys
        return _PlaylistEntry(
            id=pid, name=name or UNTITLED_PLAYLIST, snapshot_id=snapshot, count=len(keys), via=via
        )

    async def _web_playlist(self, playlist_id: str) -> list[Track] | None:
        web = self._web
        if web is None:
            return None
        try:
            found = await asyncio.wait_for(
                web.get_playlist(playlist_id, limit=MAX_PUBLIC_TRACKS), PUBLIC_FETCH_TIMEOUT_S
            )
        except Exception as exc:
            self._failed("web", exc)
            return None
        self._ok("web")
        return list(found.tracks) if found is not None else None

    async def _upsert(self, tracks: list[Track]) -> None:
        index = self.ctx.index
        for start in range(0, len(tracks), UPSERT_BATCH):
            batch = tracks[start : start + UPSERT_BATCH]
            # Keep the earliest "date added" across Liked Songs and playlists.
            existing = await index.get_many([t.key for t in batch])
            await index.upsert([self._stored_copy(t, existing.get(t.key)) for t in batch])

    def _stored_copy(self, fresh: Track, stored: Track | None) -> Track:
        """``fresh`` as the index keeps it: the earliest date added, and the BPM and key
        the stored copy or the features memo has."""
        return self._known_features(carry_features(_keep_first_added(fresh, stored), stored))

    def _known_features(self, track: Track) -> Track:
        features = self._features
        tid = track_id_from_uri(track.key) if features is not None else None
        if features is None or tid is None or not wants_features(track):
            return track
        known = features.known(tid)
        return apply_features(track, known) if isinstance(known, Features) else track

    async def _prune(self, live: set[str]) -> None:
        index = self.ctx.index
        referenced: set[str] = set()
        for name in live:
            referenced.update(t.key for t in await index.collection(name))
        stale = await index.keys() - referenced
        if stale:
            await index.delete(sorted(stale))

    async def _cache_get(self, key: str) -> Any:
        try:
            return await self.ctx.cache.get(key)
        except Exception:
            self.ctx.log.warning("spotify: cannot read %s from the cache", key, exc_info=True)
            return None

    async def _load_manifest(self) -> _Manifest | None:
        raw = await self._cache_get(MANIFEST_CACHE_KEY)
        if not isinstance(raw, dict):
            return None
        try:
            manifest = _Manifest.model_validate(raw)
        except ValidationError:
            return None
        return manifest if manifest.version == MANIFEST_VERSION else None

    async def _save_manifest(self, manifest: _Manifest) -> None:
        try:
            await self.ctx.cache.set(
                MANIFEST_CACHE_KEY, manifest.model_dump(mode="json"), ttl_s=STATE_TTL_S
            )
        except Exception:
            # Only costs a full refetch after the next restart.
            self.ctx.log.warning("spotify: cannot store the library manifest", exc_info=True)

    # -- public playlists ------------------------------------------------------------------

    async def _load_public(self) -> None:
        for pid in self._cfg.public_playlists:
            raw = await self._cache_get(PUBLIC_CACHE_PREFIX + pid)
            if isinstance(raw, dict):
                with contextlib.suppress(ValidationError):
                    self._public[pid] = _PublicPlaylist.model_validate(raw)

    async def refresh_public_playlists(self) -> int:
        """Fetch ``public_playlists`` through the web client; returns how many changed.
        A failed fetch keeps the previous copy."""
        web = self._web
        if web is None or not self._cfg.public_playlists:
            return 0
        own = (
            {p.id for p in self._manifest.playlists}
            if self._manifest and self._logged_in()
            else set()
        )
        changed = 0
        for pid in self._cfg.public_playlists:
            if pid in own:
                continue
            try:
                found = await asyncio.wait_for(
                    web.get_playlist(pid, limit=MAX_PUBLIC_TRACKS), PUBLIC_FETCH_TIMEOUT_S
                )
            except Exception as exc:
                self._failed("web", exc)
                continue
            self._ok("web")
            if found is None:
                if pid not in self._public_missing:
                    self.ctx.log.warning("spotify: public playlist %s not found", pid)
                self._public_missing.add(pid)
                continue
            self._public_missing.discard(pid)
            fresh = _PublicPlaylist(name=found.name, total=found.total, tracks=list(found.tracks))
            if fresh == self._public.get(pid):
                continue
            self._public[pid] = fresh
            changed += 1
            try:
                await self.ctx.cache.set(
                    PUBLIC_CACHE_PREFIX + pid, fresh.model_dump(mode="json"), ttl_s=STATE_TTL_S
                )
            except Exception:
                self.ctx.log.warning("spotify: cannot store a public playlist", exc_info=True)
        if changed:
            self._notify()
        return changed

    # -- browse --------------------------------------------------------------------------

    async def browse_roots(self) -> list[Node]:
        roots: list[Node] = []
        own: set[str] = set()
        manifest = self._manifest
        if self._logged_in():
            liked = (
                manifest.liked_count
                if manifest is not None
                else await self.ctx.index.collection_count(LIKED_KEY)
            )
            roots.append(self._node(LIKED_KEY, LIKED_TITLE, liked))
            for p in manifest.playlists if manifest is not None else ():
                own.add(p.id)
                if p.via != "none":
                    roots.append(self._node(playlist_key(p.id), p.name, p.count))
        for pid in self._cfg.public_playlists:
            public = self._public.get(pid)
            if public is not None and pid not in own:
                roots.append(self._node(public_playlist_key(pid), public.name, len(public.tracks)))
        return roots

    def _node(self, key: str, title: str, count: int) -> Node:
        return Node(provider=self.id, key=key, title=title, kind="playlist", track_count=count)

    async def browse(self, node_key: str, page: PageRequest) -> NodePage:
        offset, limit = max(page.offset, 0), max(page.limit, 0)
        if node_key.startswith(PUBLIC_PLAYLIST_KEY_PREFIX):
            pid = node_key[len(PUBLIC_PLAYLIST_KEY_PREFIX) :]
            public = self._public.get(pid) if pid in self._cfg.public_playlists else None
            if public is None:
                raise NotFound(f"no Spotify playlist {node_key!r}")
            return _page(public.tracks[offset : offset + limit], offset, len(public.tracks))
        if not self._known_collection(node_key):
            raise NotFound(f"no Spotify playlist {node_key!r}")
        index = self.ctx.index
        total = await index.collection_count(node_key)
        tracks = await index.collection(node_key, offset=offset, limit=limit) if limit else []
        return _page(tracks, offset, total)

    def _known_collection(self, key: str) -> bool:
        if not self._logged_in():
            return False
        if key == LIKED_KEY:
            return True
        manifest = self._manifest
        return manifest is not None and any(
            playlist_key(p.id) == key and p.via != "none" for p in manifest.playlists
        )

    # -- search --------------------------------------------------------------------------

    async def search(self, q: SearchQuery) -> SearchPage:
        text = q.text.strip()
        if not text:
            return SearchPage()
        limit = max(1, min(q.limit, self._cfg.search_limit))
        loop = asyncio.get_running_loop()
        deadline = loop.time() + self._cfg.search_timeout_s
        library: list[Track] = []
        partial = False
        api = self._api_or_none()
        if self._logged_in():
            try:
                library = await self.ctx.index.search(text, limit=max(q.limit, 1))
            except Exception:
                self.ctx.log.warning("spotify: library search failed", exc_info=True)
                partial = True
        backends: list[str] = []
        if api is not None:
            backends.append("official")
        if self._web is not None:
            backends.append("web")
        remote: list[Track] = []
        for backend in backends:
            remaining = deadline - loop.time()
            if remaining < MIN_FALLBACK_S:
                partial = True
                break
            try:
                remote = await asyncio.wait_for(
                    self._remote_search(backend, text, limit, remaining), remaining
                )
            except Exception as exc:
                self._failed(backend, exc)
                partial = True
                continue
            self._ok(backend)
            break
        merged, waiting = await self._annotate(
            _merge(library, remote), min(FEATURES_READ_BUDGET_S, deadline - loop.time())
        )
        tracks = [t for t in merged if _matches(t, q.filters)]
        ttl = PARTIAL_SEARCH_TTL_S if partial else SEARCH_TTL_S
        return SearchPage(
            tracks=tracks,
            partial=partial,
            cache_ttl_s=min(ttl, PENDING_FEATURES_TTL_S) if waiting else ttl,
        )

    async def _remote_search(
        self, backend: str, text: str, limit: int, budget: float
    ) -> list[Track]:
        if backend == "web":
            web = self._web
            if web is None:
                return []
            return await web.search_tracks(text, limit=limit)
        api = self._api_or_none()
        if api is None:
            raise AuthExpired(f"not logged in to Spotify: {LOGIN_HINT}")
        offsets = range(0, limit, SEARCH_PAGE_LIMIT)
        bodies = await asyncio.gather(
            *(
                api.search_tracks(
                    text,
                    limit=min(SEARCH_PAGE_LIMIT, limit - off),
                    offset=off,
                    market=self._market,
                    timeout=budget,
                )
                for off in offsets
            )
        )
        out: list[Track] = []
        seen: set[str] = set()
        for body in bodies:
            items = body.get("tracks", {}).get("items") if isinstance(body, dict) else None
            if not isinstance(items, list):
                raise ProviderUnavailable("unexpected Web API search answer")
            for item in items:
                track = map_api_track(item)
                if track is not None and track.key not in seen:
                    seen.add(track.key)
                    out.append(track)
        return out[:limit]

    # -- links (hub get) -------------------------------------------------------------------

    @staticmethod
    def parse_url(url: str) -> SpotifyLink | None:
        """The playlist, album or track an open.spotify.com link or URI names."""
        return parse_spotify_url(url)

    async def list_from_url(self, url: str) -> SourceList:
        """The tracks behind a Spotify link, in Spotify's order (``hub get``)."""
        link = parse_spotify_url(url)
        if link is None:
            raise NotFound("not a Spotify playlist, album or track link")
        if link.kind == "track":
            track = await self.lookup(track_uri(link.id))
            if track is None:
                raise NotFound(f"Spotify has no track {link.id}")
            title, tracks = _track_title(track), [track]
        elif link.kind == "album":
            title, tracks = await self._album(link.id)
        else:
            title, tracks = await self._playlist(link.id)
        return SourceList(
            provider=self.id, kind=link.kind, key=link.key, title=title, url=url, tracks=tracks
        )

    async def _album(self, album_id: str) -> tuple[str, list[Track]]:
        api = self._api_or_none()
        if api is None:
            raise AuthExpired(f"reading a Spotify album needs the login: {LOGIN_HINT}")
        body = await api.album(album_id, self._market)
        if not isinstance(body, dict):
            raise ProviderUnavailable("unexpected Web API answer for an album")
        info = {
            key: body.get(key)
            for key in ("name", "images", "release_date", "release_date_precision")
        }
        entries = await self._pages(
            lambda off: api.album_tracks(album_id, off, PAGE_LIMIT, self._market),
            first=body.get("tracks"),
        )
        tracks = [
            t
            for t in (map_api_track({**e, "album": info}) for e in entries if isinstance(e, dict))
            if t is not None
        ]
        full: list[Track] = []
        for position, track in enumerate(tracks):
            tid = track_id_from_uri(track.key)
            if tid is None or position >= MAX_ALBUM_LOOKUPS:
                full.append(track)
                continue
            try:
                found = map_api_track(await api.track(tid, self._market, timeout=LOOKUP_TIMEOUT_S))
            except RateLimited:
                full.extend(tracks[position:])  # keep what the album page said
                break
            except ProviderError as exc:
                self.ctx.log.debug("spotify: album track %s: %s", tid, _describe(exc))
                found = None
            full.append(found if found is not None and found.key == track.key else track)
        name = sanitize(body.get("name") if isinstance(body.get("name"), str) else "")
        artists = [
            sanitize(a.get("name"))
            for a in body.get("artists") or []
            if isinstance(a, dict) and isinstance(a.get("name"), str) and sanitize(a.get("name"))
        ]
        title = f"{', '.join(artists)} - {name}" if name and artists else name
        return title or f"Album {album_id}", full

    async def _playlist(self, playlist_id: str) -> tuple[str, list[Track]]:
        manifest = self._manifest
        if self._logged_in() and manifest is not None:
            for entry in manifest.playlists:
                if entry.id == playlist_id and entry.via != "none":
                    stored = await self.ctx.index.collection(playlist_key(entry.id))
                    if stored or entry.count == 0:
                        return entry.name, stored
        api = self._api_or_none()
        if api is not None:
            try:
                body = await api.playlist_name(playlist_id)
                entries = await self._pages(
                    lambda off: api.playlist_items(playlist_id, off, PAGE_LIMIT, self._market)
                )
            except (AccessDenied, NotFound):
                pass  # not the user's (or editorial): the web client may still read it
            else:
                raw = body.get("name") if isinstance(body, dict) else None
                name = sanitize(raw if isinstance(raw, str) else "") or UNTITLED_PLAYLIST
                return name, [t for t in map(map_library_entry, entries) if t is not None]
        web = self._web
        if web is not None:
            found = await asyncio.wait_for(
                web.get_playlist(playlist_id, limit=MAX_PUBLIC_TRACKS), PUBLIC_FETCH_TIMEOUT_S
            )
            if found is not None:
                return found.name, list(found.tracks)
        raise NotFound(
            "Spotify serves this playlist's tracks only to its owner and collaborators"
            + ("" if web is not None else ' (or through [providers.spotify] web = "anonymous")')
        )

    # -- lookup and artwork ----------------------------------------------------------------

    async def lookup(self, track_key: str) -> Track | None:
        found = await self._lookup(track_key)
        if found is None:
            return None
        tracks, _ = await self._annotate([found], FEATURES_READ_BUDGET_S)
        return tracks[0]

    async def _lookup(self, track_key: str) -> Track | None:
        track_id = track_id_from_uri(track_key) if track_key.startswith(TRACK_URI_PREFIX) else None
        if track_id is None:
            return await self.ctx.index.get(track_key)  # local files: nothing to refresh from
        stored = await self.ctx.index.get(track_key) if self._logged_in() else None
        failures: list[str] = []
        api = self._api_or_none()
        if api is not None:
            try:
                body = await api.track(track_id, self._market, timeout=LOOKUP_TIMEOUT_S)
            except NotFound:
                self._ok("official")
                return stored
            except Exception as exc:
                self._failed("official", exc)
                failures.append(f"Web API: {_describe(exc)}")
            else:
                self._ok("official")
                fresh = map_api_track(body)
                return _keep_first_added(fresh, stored) if fresh is not None else stored
        web = self._web
        if web is not None:
            try:
                fresh = await asyncio.wait_for(web.get_track(track_id), LOOKUP_TIMEOUT_S)
            except Exception as exc:
                self._failed("web", exc)
                failures.append(f"web client: {_describe(exc)}")
            else:
                self._ok("web")
                return _keep_first_added(fresh, stored) if fresh is not None else stored
        if stored is not None or not failures:
            return stored
        raise ProviderUnavailable("Spotify lookup failed (" + "; ".join(failures) + ")")

    async def artwork(self, ref: ArtworkRef) -> bytes | None:
        if ref.provider != self.id:
            return None
        url = ref.url or image_url_for_key(ref.key)
        if not url or not _image_host(url):
            return None
        resp = await self.ctx.http.get(url, timeout=ARTWORK_TIMEOUT_S)
        if resp.status_code in (404, 410):
            return None
        if resp.status_code != 200:
            raise ProviderUnavailable(f"Spotify image CDN answered HTTP {resp.status_code}")
        data = resp.content
        if not data or len(data) > MAX_IMAGE_BYTES:
            return None
        return data

    # -- BPM and key -----------------------------------------------------------------------

    async def enrich_stored(self) -> int:
        """Fill the BPM and key of the synced library and the public playlists (waits for
        the fetches, up to ``features_sync_timeout_s``); returns how many were found.
        Values land through ``_features_landed`` as they arrive."""
        features = self._features
        if features is None or not features.enabled:
            return 0
        tracks: list[Track] = []
        try:
            if self._logged_in():
                index = self.ctx.index
                tracks.extend((await index.get_many(sorted(await index.keys()))).values())
            for public in self._public.values():
                tracks.extend(public.tracks)
        except Exception:
            self.ctx.log.warning("spotify: cannot read the library for BPM and key", exc_info=True)
            return 0
        ids = [tid for t in tracks if wants_features(t) and (tid := track_id_from_uri(t.key))]
        if not ids:
            return 0
        try:
            found = await asyncio.wait_for(features.fill(ids), self._cfg.features_sync_timeout_s)
        except TimeoutError:
            self.ctx.log.info("spotify: filling BPM and key timed out; continuing next cycle")
            return 0
        return len(found)

    async def _features_landed(self, found: dict[str, Features]) -> None:
        """Write newly known BPM and key into the index and the stored public playlists."""
        index = self.ctx.index
        stored = await index.get_many([track_uri(tid) for tid in found])
        changed: list[Track] = []
        for track in stored.values():
            tid = track_id_from_uri(track.key)
            if tid is not None and tid in found and wants_features(track):
                changed.append(apply_features(track, found[tid]))
        if changed:
            await index.upsert(changed)
            self._features_dirty = True
        for pid, public in list(self._public.items()):
            tracks = [
                apply_features(t, found.get(track_id_from_uri(t.key) or ""))
                if wants_features(t)
                else t
                for t in public.tracks
            ]
            if tracks == public.tracks:
                continue
            fresh = public.model_copy(update={"tracks": tracks})
            self._public[pid] = fresh
            self._features_dirty = True
            try:
                await self.ctx.cache.set(
                    PUBLIC_CACHE_PREFIX + pid, fresh.model_dump(mode="json"), ttl_s=STATE_TTL_S
                )
            except Exception:
                self.ctx.log.warning("spotify: cannot store a public playlist", exc_info=True)

    def _features_idle(self) -> None:
        if self._features_dirty:
            self._features_dirty = False
            self._notify()

    async def _annotate(self, tracks: list[Track], budget_s: float) -> tuple[list[Track], int]:
        features = self._features
        if features is None:
            return tracks, 0
        try:
            return await features.annotate(tracks, budget_s=budget_s)
        except Exception:
            self.ctx.log.warning("spotify: applying BPM and key failed", exc_info=True)
            return tracks, 0


# --------------------------------------------------------------------------------------
# Helpers
# --------------------------------------------------------------------------------------


def _page(tracks: Sequence[Track], offset: int, total: int) -> NodePage:
    end = offset + len(tracks)
    return NodePage(
        tracks=list(tracks),
        total_tracks=total,
        next_offset=end if tracks and end < total else None,
        cache_ttl_s=BROWSE_TTL_S,
    )


def _collect(
    entries: Sequence[Any], tracks: dict[str, Track], *, mapped: bool = False
) -> list[str]:
    """Collection keys in order without duplicates; registers each track (first wins)."""
    keys: list[str] = []
    seen: set[str] = set()
    for entry in entries:
        track = entry if mapped else map_library_entry(entry)
        if track is None:
            continue
        tracks.setdefault(track.key, track)
        if track.key not in seen:
            seen.add(track.key)
            keys.append(track.key)
    return keys


def _keep_first_added(fresh: Track, stored: Track | None) -> Track:
    """``fresh`` with the earliest ``extras["date_added"]`` of the two."""
    old = stored.extras.get("date_added") if stored is not None else None
    new = fresh.extras.get("date_added")
    if not isinstance(old, str) or (isinstance(new, str) and new <= old):
        return fresh
    return fresh.model_copy(update={"extras": {**fresh.extras, "date_added": old}})


def _image_host(url: str) -> bool:
    parts = urlsplit(url)
    host = (parts.hostname or "").casefold()
    return parts.scheme == "https" and any(
        host == h or host.endswith("." + h) for h in _IMAGE_HOSTS
    )


def _track_title(track: Track) -> str:
    """``"Artist, Artist - Title (Mix)"``."""
    title = track.title
    if track.mix and track.mix.casefold() not in title.casefold():
        title = f"{title} ({track.mix})"
    return f"{', '.join(track.artists)} - {title}" if track.artists else title


def _describe(exc: BaseException) -> str:
    if isinstance(exc, RateLimited):
        text = str(exc).strip() or "rate limited"
        if exc.retry_after and "next try" not in text:
            return f"{text} (retry after {exc.retry_after:.0f} s)"
        return text
    if isinstance(exc, TimeoutError):
        return "timed out"
    text = str(exc).strip()
    if isinstance(exc, ProviderError) and text:
        return text
    return f"{type(exc).__name__}: {text}" if text else type(exc).__name__


def _merge(library: Sequence[Track], remote: Sequence[Track]) -> list[Track]:
    """Library hits first (filled in from the remote copy of the same track), then the
    remote results the library does not have."""
    by_key = {t.key: t for t in remote}
    out: list[Track] = []
    seen: set[str] = set()
    for t in library:
        if t.key in seen:
            continue
        seen.add(t.key)
        live = by_key.get(t.key)
        out.append(_enrich(t, live) if live is not None else t)
    for t in remote:
        if t.key not in seen:
            seen.add(t.key)
            out.append(t)
    return out


def _enrich(base: Track, live: Track) -> Track:
    update: dict[str, object] = {}
    for name in ("duration_ms", "isrc", "artwork", "release_date", "album"):
        if getattr(base, name) is None and getattr(live, name) is not None:
            update[name] = getattr(live, name)
    return base.model_copy(update=update) if update else base


def _bpm_values(values: Sequence[str]) -> set[str]:
    out: set[str] = set()
    for v in values:
        try:
            out.add(str(round(float(v))))
        except (ValueError, OverflowError):  # "abc", "nan", "inf"
            continue
    return out


def _matches(track: Track, filters: Sequence[TrackFilter]) -> bool:
    """Engine's browse-column filters: OR within one filter, AND across filters."""
    for f in filters:
        if f.field == "key":
            wanted = {k.camelot for k in (parse_key(v) for v in f.values) if k}
            if track.key_camelot not in wanted:
                return False
            continue
        if f.field == "bpm":
            if track.bpm is None or str(round(track.bpm)) not in _bpm_values(f.values):
                return False
            continue
        if f.field == "artist":
            have = {a.casefold() for a in track.artists}
        elif f.field == "album":
            have = {track.album.casefold()} if track.album else set()
        else:
            have = {track.genre.casefold()} if track.genre else set()
        if not have & {v.casefold() for v in f.values}:
            return False
    return True
