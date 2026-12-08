"""The official Spotify Web API through spotipy, for the logged-in user's library.

spotipy is synchronous: every call runs in the hub's thread pool (``ctx.run_sync``) with a
hard timeout on top of spotipy's ``requests_timeout``, and urllib3 retries are off
(``auth.make_session``) so a 429 or a 5xx comes straight back instead of being slept on.

Endpoints, as of Spotify's February 2026 Web API changes (all present in spotipy 2.26):

- ``GET /me/tracks`` (``current_user_saved_tracks``): Liked Songs, ``items[].track``.
- ``GET /me/playlists`` (``current_user_playlists``): the user's playlists, owned and
  followed; ``items`` replaces the deprecated ``tracks`` link-and-total object.
- ``GET /playlists/{id}/items`` (``playlist_items``; the old ``/tracks`` path is gone):
  only for playlists the user owns or collaborates on, 403 for others. Entries carry the
  track in ``item`` (``track`` is deprecated).
- ``GET /search`` (``search``): ``limit`` at most 10 for Development Mode apps (default 5),
  more through ``offset``.
- ``GET /tracks/{id}`` (``track``; the batch ``GET /tracks`` is gone).
- ``GET /audio-features?ids=...`` (BPM and key, ``features.py``): 403 for apps created
  after 2024-11-27.

``market``: with a user token the account's country takes priority over the parameter, so
the provider's ``"from_token"`` setting sends none (the documented equivalent).

Errors: 401 -> one forced token refresh and retry, then ``LoginExpired``; 403 ->
``AccessDenied``; 404 -> ``NotFound``; 429 -> ``RateLimited`` with ``Retry-After``, and
the client refuses further calls until then; 5xx, network errors and timeouts ->
``ProviderUnavailable``.
"""

from __future__ import annotations

import logging
from collections.abc import Callable
from typing import Any, TypeVar

import requests
import spotipy
from spotipy.exceptions import SpotifyException, SpotifyOauthError

from hub.core.clock import Clock
from hub.providers.base import (
    AuthExpired,
    NotFound,
    ProviderError,
    ProviderUnavailable,
    RateLimited,
    SyncRunner,
)
from hub.providers.spotify.auth import (
    LOGIN_HINT,
    HubPKCE,
    LoginExpired,
    NotLoggedIn,
    SecretsTokenCache,
    make_session,
    retry_after,
)

T = TypeVar("T")

PAGE_LIMIT = 50  # /me/tracks, /me/playlists, /playlists/{id}/items
SEARCH_PAGE_LIMIT = 10  # /search since February 2026 (Development Mode)
DEFAULT_RATE_LIMIT_COOLDOWN_S = 30.0

SessionFactory = Callable[[], requests.Session]


class AccessDenied(AuthExpired):
    """Spotify answered 403: a playlist the user neither owns nor collaborates on, or an
    app or account Spotify does not let in (Development Mode: the app owner needs
    Premium, the user must be listed under User Management)."""


def _message(exc: SpotifyException) -> str:
    # spotipy prefixes the request URL ("<url>:\n <message>"); keep Spotify's message.
    text = str(exc.msg or "").rsplit(":\n", 1)[-1].strip()
    return text[:200]


def map_spotify_exception(exc: SpotifyException) -> ProviderError:
    status = exc.http_status
    detail = _message(exc)
    suffix = f": {detail}" if detail else ""
    if status == 401:
        return LoginExpired(f"Spotify rejected the login (HTTP 401{suffix}): {LOGIN_HINT}")
    if status == 403:
        return AccessDenied(f"Spotify refused access (HTTP 403{suffix})")
    if status == 404:
        return NotFound(f"not found on Spotify{suffix}")
    if status == 429:
        return RateLimited(retry_after(exc.headers), "rate limited by the Spotify Web API" + suffix)
    if isinstance(status, int) and status >= 500:
        return ProviderUnavailable(f"Spotify Web API answered HTTP {status}")
    return ProviderUnavailable(f"Spotify Web API answered HTTP {status}{suffix}")


class SpotifyApi:
    """spotipy client for one client id and the stored token (see the module docs)."""

    def __init__(
        self,
        *,
        client_id: str,
        redirect_uri: str,
        scopes: list[str] | tuple[str, ...],
        tokens: SecretsTokenCache,
        run_sync: SyncRunner,
        clock: Clock,
        log: logging.Logger,
        request_timeout_s: float,
        session_factory: SessionFactory = make_session,
    ) -> None:
        self.client_id = client_id
        self.tokens = tokens
        self._run_sync = run_sync
        self._clock = clock
        self._log = log
        self.request_timeout_s = request_timeout_s
        self._session = session_factory()
        self.auth = HubPKCE(
            client_id,
            redirect_uri,
            scopes=scopes,
            cache_handler=tokens,
            session=self._session,
            requests_timeout=request_timeout_s,
            now=clock.time,
        )
        self.client = spotipy.Spotify(
            auth_manager=self.auth,
            requests_session=self._session,
            requests_timeout=request_timeout_s,
            retries=0,
            status_retries=0,
            backoff_factor=0,
        )
        self._blocked_until = 0.0  # clock.monotonic()

    # -- calls -------------------------------------------------------------------------------

    async def saved_tracks(self, offset: int, limit: int, market: str | None) -> Any:
        return await self.call(
            lambda c: c.current_user_saved_tracks(limit=limit, offset=offset, market=market),
            what="liked songs",
        )

    async def playlists(self, offset: int, limit: int) -> Any:
        return await self.call(
            lambda c: c.current_user_playlists(limit=limit, offset=offset), what="playlists"
        )

    async def playlist_items(
        self, playlist_id: str, offset: int, limit: int, market: str | None
    ) -> Any:
        return await self.call(
            lambda c: c.playlist_items(
                playlist_id,
                limit=limit,
                offset=offset,
                market=market,
                additional_types=("track",),
            ),
            what="playlist items",
        )

    async def playlist_name(self, playlist_id: str) -> Any:
        """``GET /playlists/{id}?fields=name``: ``{"name": ...}``."""
        return await self.call(lambda c: c.playlist(playlist_id, fields="name"), what="playlist")

    async def album(self, album_id: str, market: str | None) -> Any:
        """``GET /albums/{id}``: the album with its first page of (simplified) tracks."""
        return await self.call(lambda c: c.album(album_id, market=market), what="album")

    async def album_tracks(self, album_id: str, offset: int, limit: int, market: str | None) -> Any:
        return await self.call(
            lambda c: c.album_tracks(album_id, limit=limit, offset=offset, market=market),
            what="album tracks",
        )

    async def search_tracks(
        self, text: str, *, limit: int, offset: int, market: str | None, timeout: float
    ) -> Any:
        return await self.call(
            lambda c: c.search(text, limit=limit, offset=offset, type="track", market=market),
            what="search",
            timeout=timeout,
        )

    async def track(self, track_id: str, market: str | None, *, timeout: float) -> Any:
        return await self.call(
            lambda c: c.track(track_id, market=market), what="track", timeout=timeout
        )

    async def audio_features(self, track_ids: list[str], *, timeout: float) -> Any:
        """``GET /audio-features?ids=...`` (at most 100 ids): ``{"audio_features": [...]}``
        with null entries for unknown ids. 403 (``AccessDenied``) for apps created after
        2024-11-27. spotipy's ``audio_features()`` only adds a DeprecationWarning, so the
        request goes through its generic ``_get``."""
        ids = ",".join(track_ids)
        return await self.call(
            lambda c: c._get("audio-features", ids=ids), what="audio features", timeout=timeout
        )

    # -- plumbing ----------------------------------------------------------------------------

    def blocked_for(self) -> float:
        """Seconds until Spotify's Retry-After passes (0 when calls are allowed)."""
        return max(0.0, self._blocked_until - self._clock.monotonic())

    async def call(
        self,
        fn: Callable[[spotipy.Spotify], T],
        *,
        what: str,
        timeout: float | None = None,
    ) -> T:
        wait = self.blocked_for()
        if wait > 0:
            raise RateLimited(
                wait, f"rate limited by the Spotify Web API (next try in {wait:.0f} s)"
            )
        if self.tokens.token is None:
            raise NotLoggedIn(f"not logged in to Spotify: {LOGIN_HINT}")
        # A refresh plus the request itself, each bounded by requests_timeout.
        limit = timeout if timeout is not None else self.request_timeout_s * 2 + 2
        try:
            return await self._run_sync(self._invoke, fn, timeout=limit)
        except TimeoutError:
            raise ProviderUnavailable(f"Spotify Web API timed out ({what})") from None
        except RateLimited as exc:
            seconds = (
                exc.retry_after if exc.retry_after is not None else DEFAULT_RATE_LIMIT_COOLDOWN_S
            )
            self._blocked_until = max(self._blocked_until, self._clock.monotonic() + seconds)
            raise
        finally:
            await self.tokens.flush()

    def _invoke(self, fn: Callable[[spotipy.Spotify], T]) -> T:
        """Runs in a worker thread."""
        try:
            try:
                return fn(self.client)
            except SpotifyException as exc:
                if exc.http_status != 401:
                    raise
                # The access token died before its expiry (revoked, clock skew): refresh
                # once and retry before calling the login dead.
                self.auth.force_refresh()
                return fn(self.client)
        except SpotifyException as exc:
            raise map_spotify_exception(exc) from None
        except SpotifyOauthError as exc:  # spotipy's own OAuth paths; HubPKCE maps its own
            raise LoginExpired(
                f"Spotify login failed ({exc.error or 'oauth error'}): {LOGIN_HINT}"
            ) from None
        except requests.RequestException as exc:
            raise ProviderUnavailable(
                f"Spotify Web API unreachable ({type(exc).__name__})"
            ) from None

    def close(self) -> None:
        self._session.close()
