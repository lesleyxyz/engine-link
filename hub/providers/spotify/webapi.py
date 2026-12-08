"""Anonymous Spotify web backend: catalog search, track lookup and public playlists through
the web player's private GraphQL ("pathfinder") API, the way SpotAPI does it.

On by default (``web = "anonymous"``): it is what the provider uses before the user logs
in with ``hub spotify-login``, and the fallback when the official Web API fails. Best
effort only: Spotify changes this private API without notice, and it is not covered by
Spotify's developer terms. The provider turns every failure into partial results.

Ported from Aran404/SpotAPI at commit ``cb862571574e1ddbf5f8975f58a4f61a0e3d2050``
(2026-10-04, "Merge pull request #83"), files ``spotapi/client.py``, ``song.py``,
``public.py``, ``playlist.py``, ``login.py``, ``http/request.py`` and ``utils/strings.py``.
Nothing is imported from it; every request goes through ``ctx.http``.

The flow (SpotAPI ``BaseClient``):

1. ``GET https://open.spotify.com/``. The page carries ``<script id="appServerConfig"
   type="text/plain">`` (base64 JSON with ``clientVersion``) and the ``<script src>`` of the
   web player bundle (``.../web-player/web-player.<hash>.js``); its ``sp_t`` cookie is the
   device id.
2. ``GET https://open.spotify.com/api/token`` with ``reason=init``,
   ``productType=web-player``, ``totp=<code>``, ``totpServer=<code>`` (SpotAPI sends the
   same locally computed code twice) and ``totpVer=<secret version>``. Answer:
   ``{"accessToken", "accessTokenExpirationTimestampMs", "clientId", "isAnonymous"}``.
   Cookie mode sends ``Cookie: sp_dc=<cookie>`` too and must get ``isAnonymous: false``.
3. ``POST https://clienttoken.spotify.com/v1/clienttoken`` with
   ``{"client_data": {"client_version", "client_id", "js_sdk_data": {...}}}``; answer
   ``{"response_type": "RESPONSE_GRANTED_TOKEN_RESPONSE", "granted_token": {"token",
   "expires_after_seconds", "refresh_after_seconds"}}``.
4. ``POST https://api-partner.spotify.com/pathfinder/v1/query`` with query parameters
   ``operationName``, ``variables`` (JSON) and ``extensions`` (JSON
   ``{"persistedQuery": {"version": 1, "sha256Hash": <hash>}}``) and the headers
   ``Authorization: Bearer <accessToken>``, ``Client-Token``, ``Spotify-App-Version:
   <clientVersion>`` and ``Accept-Language``. Operations used: ``searchDesktop``
   (``data.searchV2.tracksV2.items[].item.data``), ``getTrack`` (``data.trackUnion``) and
   ``fetchPlaylist`` (SpotAPI ``PublicPlaylist``; variables ``uri``, ``offset``, ``limit``,
   ``enableWatchFeedEntrypoint``; ``data.playlistV2`` with ``name`` and
   ``content.{totalCount, items[].itemV2.data}``).
5. The persisted-query hashes are not documented anywhere: they are scraped from the web
   player bundle, where each operation appears as ``"<name>","query","<sha256>"``. The
   main bundle is searched first, then its lazily loaded chunks (SpotAPI fetches every
   chunk; here chunks named like the operation go first and the count is capped). Found
   hashes are cached; a ``PersistedQueryNotFound`` answer triggers one rediscovery.

TOTP (SpotAPI ``generate_totp``): the secret is a list of byte values with a version.
Each value is XORed with ``(index % 33) + 9``, the results are concatenated as decimal
text, and that ASCII string is the HMAC-SHA1 key of a standard RFC 6238 code (6 digits,
30 s period). SpotAPI base32-encodes the string for ``pyotp``, which decodes back to the
same key. The secret rotates: SpotAPI downloads the newest one at runtime from
``SPOTAPI_TOTP_SECRETS_URL`` (a third-party mirror) and falls back to a hard-coded one.
This module does not contact that mirror; it ships SpotAPI's fallback as
``SPOTAPI_TOTP_SECRET`` / ``SPOTAPI_TOTP_VERSION``, and the secret named ``totp_secret``
(env ``SPOTIFY_TOTP_SECRET``) overrides it, either as ``<version>:<b1>,<b2>,...`` or as
the mirror's ``secretDict.json`` content (the highest version wins).

Errors: 401/403 -> ``AuthExpired`` (after one retry with a fresh token), 429 ->
``RateLimited``, everything else (5xx, timeouts, unexpected answers, missing hashes) ->
``ProviderUnavailable``. After a failure the client stays quiet for a cool-down (the
``Retry-After`` for 429s) so a broken backend is not hammered on every keystroke.
Tokens and cookies are kept in memory only and never logged.
"""

from __future__ import annotations

import asyncio
import base64
import binascii
import hashlib
import hmac
import json
import re
import secrets as pysecrets
from collections.abc import Awaitable, Callable, Iterable, Sequence
from dataclasses import dataclass, replace
from datetime import date
from typing import Any, Literal, Protocol, TypeVar
from urllib.parse import urljoin, urlsplit

import httpx

from hub.core.models import ArtworkRef, Track
from hub.core.text import sanitize
from hub.providers.base import (
    AuthExpired,
    ProviderContext,
    ProviderError,
    ProviderUnavailable,
    RateLimited,
)
from hub.providers.spotify.mapping import (
    IMAGE_URL_TEMPLATE,
    PROVIDER_ID,
    TARGET_ARTWORK_PX,
    UNKNOWN_TITLE,
    image_key,
    image_url_for_key,
    normalize_isrc,
    parse_title,
    pick_image,
    playlist_id_from_ref,
    remixers_from_mix,
    track_id_from_uri,
    track_uri,
    track_web_url,
)

__all__ = [
    "IMAGE_URL_TEMPLATE",
    "TARGET_ARTWORK_PX",
    "SpotifyWebClient",
    "WebBackend",
    "WebMode",
    "WebPlaylist",
    "image_key",
    "image_url_for_key",
    "map_playlist_response",
    "map_search_response",
    "map_track_data",
    "map_track_response",
    "pick_artwork",
]

T = TypeVar("T")

WebMode = Literal["anonymous", "cookie"]

WEB_PLAYER_URL = "https://open.spotify.com/"
TOKEN_URL = "https://open.spotify.com/api/token"
CLIENT_TOKEN_URL = "https://clienttoken.spotify.com/v1/clienttoken"
GRAPHQL_URL = "https://api-partner.spotify.com/pathfinder/v1/query"

SEARCH_OPERATION = "searchDesktop"
TRACK_OPERATION = "getTrack"
PLAYLIST_OPERATION = "fetchPlaylist"
# Needed for search and lookup: missing ones make the client scan the bundle's chunks.
OPERATIONS = (SEARCH_OPERATION, TRACK_OPERATION)
# Picked up from the main bundle along the way; chunks are only scanned for them on use.
OPTIONAL_OPERATIONS = (PLAYLIST_OPERATION,)

# SpotAPI's hard-coded fallback TOTP secret (spotapi/client.py ``_FALLBACK_SECRET`` at
# cb862571). It rotates on Spotify's side; override it with the ``totp_secret`` secret.
SPOTAPI_TOTP_VERSION = 61
SPOTAPI_TOTP_SECRET: tuple[int, ...] = (
    44, 55, 47, 42, 70, 40, 34, 114, 76, 74, 50, 111, 120, 97, 75, 76, 94, 102, 43, 69, 49,
    120, 118, 80, 64, 78,
)  # fmt: skip
# Where SpotAPI fetches the newest secret at runtime. Documented, never fetched here.
SPOTAPI_TOTP_SECRETS_URL = (
    "https://code.thetadev.de/ThetaDev/spotify-secrets/raw/branch/main/secrets/secretDict.json"
)
TOTP_DIGITS = 6
TOTP_PERIOD_S = 30

# SpotAPI impersonates Chrome 120 (curl_cffi "chrome120") and sends the matching UA.
WEB_USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
)
LANGUAGE = "en"

PAGE_TIMEOUT_S = 8.0
TOKEN_TIMEOUT_S = 5.0
GRAPHQL_TIMEOUT_S = 5.0
BUNDLE_TIMEOUT_S = 15.0
IMAGE_TIMEOUT_S = 5.0
PARSE_TIMEOUT_S = 10.0
TOKEN_REFRESH_SKEW_S = 30.0  # SpotAPI refreshes 30 s before expiry
DEFAULT_TOKEN_LIFETIME_S = 3000.0
MIN_TOKEN_LIFETIME_S = 60.0
PAGE_MAX_AGE_S = 6 * 3600.0
SESSION_BUILD_TIMEOUT_S = 60.0
HASH_CACHE_KEY = "web:graphql-hashes"
HASH_CACHE_TTL_S = 7 * 24 * 3600.0
AUTH_COOLDOWN_S = 300.0
RATE_LIMIT_COOLDOWN_S = 30.0
UNAVAILABLE_COOLDOWN_S = 15.0
MAX_SEARCH_LIMIT = 50
PLAYLIST_PAGE_SIZE = 100
MAX_PLAYLIST_TRACKS = 2000
OPTIONAL_HASH_RETRY_S = 6 * 3600.0  # after a full scan did not find an optional operation
MAX_CHUNK_FETCHES = 60
MAX_IMAGE_BYTES = 5 * 1024 * 1024

_APP_CONFIG_RE = re.compile(
    r"<script[^>]*\bid=[\"']appServerConfig[\"'][^>]*>\s*([A-Za-z0-9+/=_\-\s]+?)\s*</script>",
    re.IGNORECASE,
)
_SCRIPT_SRC_RE = re.compile(r"<script[^>]*\bsrc=[\"']([^\"']+)[\"']", re.IGNORECASE)
_CHUNK_MAP_RE = re.compile(r"\{\d+:\"[^\"]+\"(?:,\d+:\"[^\"]+\")*\}")
_CHUNK_ENTRY_RE = re.compile(r"(\d+):\"([^\"]+)\"")
_HEXISH_RE = re.compile(r"^[0-9a-f]{6,}$")
_CHUNK_NAME_RE = re.compile(r"^[A-Za-z0-9_~.\-]+$")
_COOKIE_VALUE_RE = re.compile(r"^[!#-+\--:<-\[\]-~]+$")  # RFC 6265 cookie-octet
_ALLOWED_ASSET_HOSTS = ("spotifycdn.com", "scdn.co", "spotify.com")
_ALLOWED_IMAGE_HOSTS = ("scdn.co", "spotifycdn.com")


class WebBackend(Protocol):
    """What the provider needs from a live backend (tests substitute fakes)."""

    async def search_tracks(self, text: str, *, limit: int) -> list[Track]: ...

    async def get_track(self, track_id: str) -> Track | None: ...

    async def get_playlist(self, playlist_id: str, *, limit: int) -> WebPlaylist | None: ...

    async def fetch_image(self, url: str) -> bytes | None: ...

    async def aclose(self) -> None: ...


# --------------------------------------------------------------------------------------
# TOTP
# --------------------------------------------------------------------------------------


def totp_key(secret: Sequence[int]) -> bytes:
    """SpotAPI's secret transform: XOR with ``(i % 33) + 9``, joined as decimal text."""
    return "".join(str(b ^ ((i % 33) + 9)) for i, b in enumerate(secret)).encode("ascii")


def totp(key: bytes, at: float, *, digits: int = TOTP_DIGITS, period: int = TOTP_PERIOD_S) -> str:
    """RFC 6238 TOTP with HMAC-SHA1 (what ``pyotp.TOTP(...).now()`` computes)."""
    counter = int(at // period)
    mac = hmac.new(key, counter.to_bytes(8, "big"), hashlib.sha1).digest()
    offset = mac[-1] & 0x0F
    code = int.from_bytes(mac[offset : offset + 4], "big") & 0x7FFFFFFF
    return str(code % 10**digits).zfill(digits)


def parse_totp_secret(text: str) -> tuple[int, tuple[int, ...]]:
    """Parse an override secret: ``"<version>:<b1>,<b2>,..."`` or a ``secretDict.json``
    object ``{"<version>": [b1, b2, ...], ...}`` (highest version wins)."""
    raw = text.strip()
    values: Any
    if raw.startswith("{"):
        try:
            data = json.loads(raw)
        except json.JSONDecodeError as exc:
            raise ValueError("not valid JSON") from exc
        versions = [(int(k), v) for k, v in data.items() if str(k).strip().isdigit()]
        if not versions:
            raise ValueError("no numeric version keys")
        version, values = max(versions, key=lambda kv: kv[0])
    else:
        version_text, sep, values_text = raw.partition(":")
        if not sep or not version_text.strip().isdigit():
            raise ValueError("expected '<version>:<b1>,<b2>,...'")
        version = int(version_text)
        try:
            values = [int(x) for x in values_text.replace(" ", "").split(",") if x]
        except ValueError as exc:
            raise ValueError("secret bytes must be integers") from exc
    if not isinstance(values, list) or not 1 <= len(values) <= 512:
        raise ValueError("secret must be a list of 1-512 byte values")
    if not all(isinstance(v, int) and not isinstance(v, bool) and 0 <= v <= 255 for v in values):
        raise ValueError("secret values must be integers 0-255")
    return version, tuple(values)


# --------------------------------------------------------------------------------------
# Page and bundle parsing (pure)
# --------------------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class PageInfo:
    client_version: str
    script_urls: tuple[str, ...]
    device_id: str = ""
    fetched_at: float = 0.0  # clock.monotonic()


def parse_web_player_page(page: str) -> tuple[str, tuple[str, ...]]:
    """``(clientVersion, absolute script URLs)`` from the web player HTML."""
    m = _APP_CONFIG_RE.search(page)
    if not m:
        raise ValueError("no appServerConfig script in the web player page")
    blob = re.sub(r"\s+", "", m.group(1))
    try:
        config = json.loads(base64.b64decode(blob + "=" * (-len(blob) % 4)))
    except (binascii.Error, ValueError) as exc:
        raise ValueError("appServerConfig is not base64 JSON") from exc
    version = config.get("clientVersion") if isinstance(config, dict) else None
    if not isinstance(version, str) or not version.strip():
        raise ValueError("appServerConfig has no clientVersion")
    scripts = tuple(urljoin(WEB_PLAYER_URL, src) for src in _SCRIPT_SRC_RE.findall(page))
    return version.strip(), scripts


def main_bundle_url(script_urls: Iterable[str]) -> str | None:
    """SpotAPI's rule: the script whose URL contains ``web-player/web-player`` and ends in
    ``.js`` holds the GraphQL operation table (or the chunk map that leads to it)."""
    for url in script_urls:
        if "web-player/web-player" in url and urlsplit(url).path.endswith(".js"):
            return url
    return None


def find_operation_hashes(js: str, operations: Iterable[str]) -> dict[str, str]:
    """``{operation: sha256}`` for each operation defined in ``js`` as
    ``"<name>","query","<sha256>"`` (or ``"mutation"``)."""
    found: dict[str, str] = {}
    for op in operations:
        m = re.search(
            rf"\"{re.escape(op)}\"\s*,\s*\"(?:query|mutation)\"\s*,\s*\"([0-9a-f]{{64}})\"", js
        )
        if m:
            found[op] = m.group(1)
    return found


def chunk_urls(js: str, bundle_url: str, hints: Sequence[str] = ()) -> list[str]:
    """URLs of the lazily loaded chunks named in the bundle's webpack maps.

    The bundle holds ``{id:"name",...}`` and ``{id:"hash",...}`` object literals; a chunk
    file is ``<name>.<hash>.js`` next to the bundle. SpotAPI takes the 4th and 5th such
    literal; here the pair is found by shape (overlapping ids, one side all hex). Chunks
    whose name contains one of ``hints`` come first.
    """
    maps = [dict(_CHUNK_ENTRY_RE.findall(m.group(0))) for m in _CHUNK_MAP_RE.finditer(js)]
    hex_counts = [sum(1 for v in d.values() if _HEXISH_RE.match(v)) for d in maps]
    name_maps = [d for d, n in zip(maps, hex_counts, strict=True) if n * 2 <= len(d)]
    hash_maps = [d for d, n in zip(maps, hex_counts, strict=True) if n == len(d)]
    best: tuple[int, dict[str, str], dict[str, str]] | None = None
    for names in name_maps:
        for hashes in hash_maps:
            overlap = len(names.keys() & hashes.keys())
            if overlap and (best is None or overlap > best[0]):
                best = (overlap, names, hashes)
    if best is None:
        return []
    _, names, hashes = best
    base = bundle_url.rsplit("/", 1)[0] + "/"
    files = [
        f"{names[k]}.{hashes[k]}.js"
        for k in sorted(names.keys() & hashes.keys(), key=int)
        if _CHUNK_NAME_RE.match(names[k])
    ]
    lowered = [h.casefold() for h in hints]
    files.sort(key=lambda f: 0 if any(h in f.casefold() for h in lowered) else 1)
    return [base + f for f in files]


# --------------------------------------------------------------------------------------
# Response mapping (pure)
# --------------------------------------------------------------------------------------


def _dig(value: Any, *path: str) -> Any:
    for name in path:
        if not isinstance(value, dict):
            return None
        value = value.get(name)
    return value


def _str(value: Any) -> str:
    return value if isinstance(value, str) else ""


def pick_artwork(cover: Any) -> ArtworkRef | None:
    """``mapping.pick_image`` over a GraphQL cover (``{"sources": [{url, width}]}``)."""
    return pick_image(_dig(cover, "sources"))


def _artist_names(data: dict[str, Any]) -> list[str]:
    names: list[str] = []
    seen: set[str] = set()
    for path in (("artists", "items"), ("firstArtist", "items"), ("otherArtists", "items")):
        items = _dig(data, *path)
        if not isinstance(items, list):
            continue
        for artist in items:
            name = sanitize(_str(_dig(artist, "profile", "name")) or _str(_dig(artist, "name")))
            if name and name.casefold() not in seen:
                seen.add(name.casefold())
                names.append(name)
    return names


def _duration_ms(value: Any) -> int | None:
    if isinstance(value, dict):
        value = value.get("totalMilliseconds")
    if isinstance(value, str) and value.isdigit():
        value = int(value)
    if isinstance(value, int) and not isinstance(value, bool) and value > 0:
        return value
    return None


def _isrc(data: dict[str, Any]) -> str | None:
    candidates: list[Any] = [data.get("isrc"), _dig(data, "externalIds", "isrc")]
    items = _dig(data, "externalIds", "items")
    if isinstance(items, list):
        for item in items:
            if _str(_dig(item, "type")).casefold() == "isrc":
                candidates.append(_dig(item, "id") or _dig(item, "value"))
    for value in candidates:
        code = normalize_isrc(value)
        if code:
            return code
    return None


def _release(value: Any) -> tuple[date | None, int | None]:
    if not isinstance(value, dict):
        return None, None
    iso = _str(value.get("isoString"))
    year = value.get("year")
    if not (isinstance(year, int) and 1000 <= year <= 9999):
        year = int(iso[:4]) if iso[:4].isdigit() else None
    if _str(value.get("precision")).upper() == "DAY" and len(iso) >= 10:
        try:
            return date.fromisoformat(iso[:10]), year
        except ValueError:
            pass
    return None, year


def map_track_data(data: Any) -> Track | None:
    """One GraphQL ``Track`` object (search item or ``trackUnion``) -> Track."""
    if not isinstance(data, dict):
        return None
    typename = data.get("__typename")
    if typename is not None and typename != "Track":
        return None
    track_id = track_id_from_uri(data.get("uri")) or track_id_from_uri(data.get("id"))
    if track_id is None:
        return None
    title, mix = parse_title(_str(data.get("name")))
    album = data.get("albumOfTrack")
    album = album if isinstance(album, dict) else {}
    release, year = _release(album.get("date"))
    extras: dict[str, Any] = {}
    if _str(_dig(data, "contentRating", "label")).upper() == "EXPLICIT":
        extras["explicit"] = True
    if _dig(data, "playability", "playable") is False:
        extras["playable_on_spotify"] = False
    if release is None and year is not None:
        extras["year"] = year
    return Track(
        provider=PROVIDER_ID,
        key=track_uri(track_id),
        title=title or UNKNOWN_TITLE,
        artists=_artist_names(data),
        mix=mix,
        remixers=remixers_from_mix(mix),
        album=sanitize(_str(album.get("name"))) or None,
        duration_ms=_duration_ms(data.get("duration")) or _duration_ms(data.get("trackDuration")),
        release_date=release,
        isrc=_isrc(data),
        artwork=pick_artwork(album.get("coverArt")) or pick_artwork(data.get("coverArt")),
        web_url=track_web_url(track_id),
        playable=False,
        extras=extras,
    )


def map_search_response(body: Any) -> list[Track]:
    """``searchDesktop`` -> tracks in Spotify's order (non-track items skipped)."""
    search = _dig(body, "data", "searchV2")
    if not isinstance(search, dict):
        raise ProviderUnavailable("unexpected searchDesktop answer (no data.searchV2)")
    section = search.get("tracksV2") or search.get("tracks")
    items = _dig(section, "items")
    tracks: list[Track] = []
    seen: set[str] = set()
    for item in items if isinstance(items, list) else ():
        wrapper = item.get("item", item) if isinstance(item, dict) else None
        data = _dig(wrapper, "data") if isinstance(_dig(wrapper, "data"), dict) else wrapper
        track = map_track_data(data)
        if track is not None and track.key not in seen:
            seen.add(track.key)
            tracks.append(track)
    return tracks


@dataclass(frozen=True, slots=True)
class WebPlaylist:
    """A public playlist as the web player shows it (``fetchPlaylist``)."""

    playlist_id: str
    name: str
    tracks: tuple[Track, ...]
    total: int  # items Spotify reports, episodes and unavailable tracks included


def map_playlist_response(body: Any, playlist_id: str) -> tuple[WebPlaylist | None, int]:
    """``fetchPlaylist`` -> ``(playlist, items on this page)``; ``(None, 0)`` when Spotify
    does not know the playlist. Items that are not tracks (episodes, local files, removed
    tracks) are skipped."""
    data = _dig(body, "data")
    if not isinstance(data, dict):
        raise ProviderUnavailable("unexpected fetchPlaylist answer (no data)")
    playlist = data.get("playlistV2")
    if not isinstance(playlist, dict):
        return None, 0
    typename = playlist.get("__typename")
    if typename is not None and typename != "Playlist":
        return None, 0  # "NotFound", "GenericError", ...
    content = playlist.get("content")
    items = _dig(content, "items")
    items = items if isinstance(items, list) else []
    tracks: list[Track] = []
    for item in items:
        wrapper = _dig(item, "itemV2") or _dig(item, "item")
        data_obj = _dig(wrapper, "data") if isinstance(_dig(wrapper, "data"), dict) else wrapper
        track = map_track_data(data_obj)
        if track is not None:
            tracks.append(track)
    total = _dig(content, "totalCount")
    total = total if isinstance(total, int) and not isinstance(total, bool) else len(items)
    name = sanitize(_str(playlist.get("name"))) or f"Playlist {playlist_id}"
    return WebPlaylist(playlist_id, name, tuple(tracks), max(total, 0)), len(items)


def map_track_response(body: Any) -> Track | None:
    """``getTrack`` -> Track, or None when Spotify does not know the track."""
    data = _dig(body, "data")
    if not isinstance(data, dict):
        raise ProviderUnavailable("unexpected getTrack answer (no data)")
    return map_track_data(data.get("trackUnion"))


# --------------------------------------------------------------------------------------
# The client
# --------------------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class _Session:
    page: PageInfo
    access_token: str
    access_expires_at: float  # epoch seconds
    client_id: str
    is_anonymous: bool
    client_token: str | None
    client_token_expires_at: float  # epoch seconds


def _consume(task: asyncio.Task[Any]) -> None:
    # The awaiting caller may have hit its own deadline; mark the outcome as retrieved.
    if not task.cancelled():
        task.exception()


def _graphql_errors(body: Any) -> list[str]:
    errors = _dig(body, "errors")
    out: list[str] = []
    for err in errors if isinstance(errors, list) else ():
        message = _str(_dig(err, "message")) or _str(_dig(err, "extensions", "code"))
        if message:
            out.append(message)
    return out


def _persisted_query_missing(body: Any, text: str) -> bool:
    if any(
        "persistedquerynotfound" in m.replace("_", "").casefold() for m in _graphql_errors(body)
    ):
        return True
    return "PersistedQueryNotFound" in text[:2000]


def _host_allowed(url: str, suffixes: Sequence[str]) -> bool:
    parts = urlsplit(url)
    host = (parts.hostname or "").casefold()
    return parts.scheme == "https" and any(host == s or host.endswith("." + s) for s in suffixes)


class SpotifyWebClient:
    """Live Spotify catalog through the web player's GraphQL API (see module docs)."""

    def __init__(self, ctx: ProviderContext, *, mode: WebMode) -> None:
        self.mode: WebMode = mode
        self._http = ctx.http
        self._cache = ctx.cache
        self._secrets = ctx.secrets
        self._clock = ctx.clock
        self._log = ctx.log
        self._run_sync = ctx.run_sync
        self._session: _Session | None = None
        self._session_task: asyncio.Task[_Session] | None = None
        self._hashes: dict[str, str] = {}
        self._hash_task: asyncio.Task[dict[str, str]] | None = None
        self._blocked_until = 0.0
        self._blocked_error: ProviderError | None = None
        self._bad_override_logged = False
        self._optional_lock = asyncio.Lock()
        self._optional_missing_until: dict[str, float] = {}
        self._closed = False

    # -- public API ----------------------------------------------------------------------

    async def search_tracks(self, text: str, *, limit: int = 20) -> list[Track]:
        return await self._guard(lambda: self._search_tracks(text, limit))

    async def get_track(self, track_id: str) -> Track | None:
        return await self._guard(lambda: self._get_track(track_id))

    async def get_playlist(
        self, playlist_id: str, *, limit: int = MAX_PLAYLIST_TRACKS
    ) -> WebPlaylist | None:
        """A public playlist with up to ``limit`` tracks; None when Spotify does not know
        it. Best effort, like everything here: the operation is SpotAPI's
        ``PublicPlaylist.get_playlist_info``."""
        return await self._guard(lambda: self._get_playlist(playlist_id, limit), essential=False)

    async def fetch_image(self, url: str) -> bytes | None:
        """Cover bytes from Spotify's image CDN; None for other hosts or a 404."""
        if not _host_allowed(url, _ALLOWED_IMAGE_HOSTS):
            return None
        resp = await self._http.get(
            url, headers={"User-Agent": WEB_USER_AGENT}, timeout=IMAGE_TIMEOUT_S
        )
        if resp.status_code in (404, 410):
            return None
        if resp.status_code != 200:
            raise ProviderUnavailable(f"image CDN answered HTTP {resp.status_code}")
        data = resp.content
        if not data or len(data) > MAX_IMAGE_BYTES:
            return None
        return data

    async def aclose(self) -> None:
        self._closed = True
        tasks = [t for t in (self._session_task, self._hash_task) if t and not t.done()]
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.wait(tasks, timeout=5.0)

    # -- guard: typed errors and cool-down -------------------------------------------------

    async def _guard(self, fn: Callable[[], Awaitable[T]], *, essential: bool = True) -> T:
        """Typed errors, and a cool-down after failures. A failing non-``essential``
        operation (public playlists) only cools the client down for rate limits and auth
        problems, so it cannot pause search and lookup."""
        if self._closed:
            raise ProviderUnavailable("spotify web backend is stopped")
        now = self._clock.monotonic()
        if self._blocked_error is not None and now < self._blocked_until:
            raise self._cooldown_error(self._blocked_until - now)
        try:
            result = await fn()
        except RateLimited as exc:
            self._block(exc, exc.retry_after or RATE_LIMIT_COOLDOWN_S)
            raise
        except AuthExpired as exc:
            self._block(exc, AUTH_COOLDOWN_S)
            raise
        except ProviderUnavailable as exc:
            if essential:
                self._block(exc, UNAVAILABLE_COOLDOWN_S)
            raise
        except ProviderError:
            raise
        except Exception as exc:
            self._log.warning("spotify web backend failed unexpectedly", exc_info=True)
            err = ProviderUnavailable(f"web backend error ({type(exc).__name__})")
            if essential:
                self._block(err, UNAVAILABLE_COOLDOWN_S)
            raise err from exc
        self._blocked_error = None
        return result

    def _block(self, exc: ProviderError, seconds: float) -> None:
        self._blocked_error = exc
        self._blocked_until = self._clock.monotonic() + max(seconds, 0.0)

    def _cooldown_error(self, remaining: float) -> ProviderError:
        original = self._blocked_error
        message = f"{original} (cooling down, next try in {remaining:.0f} s)"
        if isinstance(original, RateLimited):
            return RateLimited(retry_after=remaining, message=message)
        if isinstance(original, AuthExpired):
            return AuthExpired(message)
        return ProviderUnavailable(message)

    # -- operations ----------------------------------------------------------------------

    async def _search_tracks(self, text: str, limit: int) -> list[Track]:
        query = sanitize(text)
        if not query:
            return []
        variables = {
            "searchTerm": query,
            "offset": 0,
            "limit": max(1, min(limit, MAX_SEARCH_LIMIT)),
            "numberOfTopResults": 5,
            "includeAudiobooks": True,
            "includeArtistHasConcertsField": False,
            "includePreReleases": True,
            "includeLocalConcertsField": False,
        }
        body = await self._graphql(SEARCH_OPERATION, variables)
        return map_search_response(body)

    async def _get_track(self, track_id: str) -> Track | None:
        tid = track_id_from_uri(track_id)
        if tid is None:
            return None
        body = await self._graphql(TRACK_OPERATION, {"uri": track_uri(tid)})
        return map_track_response(body)

    async def _get_playlist(self, playlist_id: str, limit: int) -> WebPlaylist | None:
        pid = playlist_id_from_ref(playlist_id)
        if pid is None:
            return None
        cap = max(1, min(limit, MAX_PLAYLIST_TRACKS))
        tracks: list[Track] = []
        seen: set[str] = set()
        first: WebPlaylist | None = None
        offset = 0
        while offset < cap:
            variables = {
                "uri": f"spotify:playlist:{pid}",
                "offset": offset,
                "limit": min(PLAYLIST_PAGE_SIZE, cap - offset),
                "enableWatchFeedEntrypoint": False,
            }
            body = await self._graphql(PLAYLIST_OPERATION, variables)
            page, count = map_playlist_response(body, pid)
            if page is None:
                break  # unknown, or vanished between pages: keep what was read
            first = first or page
            for t in page.tracks:
                if t.key not in seen:
                    seen.add(t.key)
                    tracks.append(t)
            offset += count
            if count == 0 or offset >= page.total:
                break
        if first is None:
            return None
        return replace(first, tracks=tuple(tracks[:cap]))

    async def _graphql(self, operation: str, variables: dict[str, Any]) -> dict[str, Any]:
        retried_auth = retried_client_token = retried_hashes = False
        while True:
            session = await self._get_session()
            op_hash = await self._operation_hash(operation, session.page)
            params = {
                "operationName": operation,
                "variables": json.dumps(variables),
                "extensions": json.dumps({"persistedQuery": {"version": 1, "sha256Hash": op_hash}}),
            }
            auth_failed = False
            resp: httpx.Response | None = None
            try:
                resp = await self._http.post(
                    GRAPHQL_URL,
                    params=params,
                    headers=self._api_headers(session),
                    timeout=GRAPHQL_TIMEOUT_S,
                )
            except AuthExpired:
                auth_failed = True
            if resp is not None and resp.status_code == 403:
                auth_failed = True
            if auth_failed or resp is None:
                self._drop_access_token(session)
                if retried_auth:
                    raise AuthExpired("Spotify rejected a fresh web-player token")
                retried_auth = True
                continue
            if (
                resp.status_code == 400
                and resp.headers.get("client-token-error", "").upper() == "INVALID_CLIENTTOKEN"
            ):
                self._drop_client_token(session)
                if retried_client_token:
                    raise ProviderUnavailable("Spotify rejected a fresh client token")
                retried_client_token = True
                continue
            body = _json(resp)
            if _persisted_query_missing(body, resp.text):
                await self._forget_hashes()
                if retried_hashes:
                    raise ProviderUnavailable(
                        f"GraphQL operation {operation} is unknown to Spotify "
                        "(persisted query not found, even after rescanning the web player)"
                    )
                retried_hashes = True
                continue
            if resp.status_code != 200:
                raise ProviderUnavailable(f"GraphQL {operation} answered HTTP {resp.status_code}")
            if not isinstance(body, dict):
                raise ProviderUnavailable(f"GraphQL {operation} answered with no JSON object")
            if body.get("data") is None:
                detail = "; ".join(_graphql_errors(body)[:2]) or "no data"
                raise ProviderUnavailable(f"GraphQL {operation} failed: {detail}")
            return body

    def _api_headers(self, session: _Session) -> dict[str, str]:
        headers = {
            "Authorization": f"Bearer {session.access_token}",
            "Spotify-App-Version": session.page.client_version,
            "Accept-Language": LANGUAGE,
            "Accept": "application/json",
            "Content-Type": "application/json;charset=UTF-8",
            "User-Agent": WEB_USER_AGENT,
        }
        if session.client_token:
            headers["Client-Token"] = session.client_token
        return headers

    # -- session: page, access token, client token ---------------------------------------

    def _session_valid(self, s: _Session) -> bool:
        now = self._clock.time()
        return (
            s.access_expires_at - TOKEN_REFRESH_SKEW_S > now
            and s.client_token is not None
            and s.client_token_expires_at - TOKEN_REFRESH_SKEW_S > now
        )

    async def _get_session(self) -> _Session:
        session = self._session
        if session is not None and self._session_valid(session):
            return session
        task = self._session_task
        if task is None or task.done():
            # Shielded single flight: a caller that hits its deadline does not cancel the
            # token fetch, so the next search finds the session ready.
            task = asyncio.create_task(
                asyncio.wait_for(self._build_session(session), SESSION_BUILD_TIMEOUT_S),
                name="spotify-web-session",
            )
            task.add_done_callback(_consume)
            self._session_task = task
        try:
            return await asyncio.shield(task)
        except TimeoutError as exc:
            raise ProviderUnavailable("timed out while obtaining a web-player token") from exc

    def _drop_access_token(self, session: _Session) -> None:
        if self._session is session:
            self._session = replace(session, access_expires_at=0.0)

    def _drop_client_token(self, session: _Session) -> None:
        if self._session is session:
            self._session = replace(session, client_token=None, client_token_expires_at=0.0)

    async def _build_session(self, old: _Session | None) -> _Session:
        page = old.page if old is not None else None
        if page is None or self._clock.monotonic() - page.fetched_at > PAGE_MAX_AGE_S:
            page = await self._load_page()
        now = self._clock.time()
        if (
            old is not None
            and old.page is page
            and old.access_expires_at - TOKEN_REFRESH_SKEW_S > now
        ):
            # Only the client token needs renewing.
            token, expires_at = old.access_token, old.access_expires_at
            client_id, anonymous = old.client_id, old.is_anonymous
        else:
            token, expires_at, client_id, anonymous = await self._fetch_access_token(page)
        if (
            old is not None
            and old.client_token
            and old.client_id == client_id
            and old.client_token_expires_at - TOKEN_REFRESH_SKEW_S > now
        ):
            client_token, ct_expires = old.client_token, old.client_token_expires_at
        else:
            client_token, ct_expires = await self._fetch_client_token(page, client_id)
        session = _Session(
            page=page,
            access_token=token,
            access_expires_at=expires_at,
            client_id=client_id,
            is_anonymous=anonymous,
            client_token=client_token,
            client_token_expires_at=ct_expires,
        )
        self._session = session
        self._log.debug(
            "spotify web: %s token ready (expires in %.0f s)",
            "anonymous" if anonymous else "user",
            expires_at - now,
        )
        return session

    async def _load_page(self) -> PageInfo:
        resp = await self._http.get(
            WEB_PLAYER_URL,
            headers={
                "User-Agent": WEB_USER_AGENT,
                "Accept": "text/html,application/xhtml+xml",
                "Accept-Language": LANGUAGE,
            },
            timeout=PAGE_TIMEOUT_S,
        )
        if resp.status_code != 200:
            raise ProviderUnavailable(f"open.spotify.com answered HTTP {resp.status_code}")
        try:
            version, scripts = parse_web_player_page(resp.text)
        except ValueError as exc:
            raise ProviderUnavailable(f"the web player page changed: {exc}") from exc
        device_id = _set_cookie_value(resp, "sp_t") or pysecrets.token_hex(16)
        return PageInfo(
            client_version=version,
            script_urls=scripts,
            device_id=device_id,
            fetched_at=self._clock.monotonic(),
        )

    async def _fetch_access_token(self, page: PageInfo) -> tuple[str, float, str, bool]:
        version, secret = await self._totp_secret()
        code = totp(totp_key(secret), self._clock.time())
        params = {
            "reason": "init",
            "productType": "web-player",
            "totp": code,
            "totpServer": code,
            "totpVer": str(version),
        }
        cookies = [f"sp_t={page.device_id}"] if _COOKIE_VALUE_RE.match(page.device_id) else []
        if self.mode == "cookie":
            cookies.append(f"sp_dc={await self._sp_dc()}")
        headers = {
            "User-Agent": WEB_USER_AGENT,
            "Accept": "application/json",
            "Accept-Language": LANGUAGE,
        }
        if cookies:
            headers["Cookie"] = "; ".join(cookies)
        resp = await self._http.get(
            TOKEN_URL, params=params, headers=headers, timeout=TOKEN_TIMEOUT_S
        )
        if resp.status_code in (400, 403):
            hint = (
                "check SPOTIFY_SP_DC and SPOTIFY_TOTP_SECRET"
                if self.mode == "cookie"
                else ("the TOTP secret is probably outdated; set SPOTIFY_TOTP_SECRET")
            )
            raise AuthExpired(f"web-player token refused (HTTP {resp.status_code}): {hint}")
        if resp.status_code != 200:
            raise ProviderUnavailable(f"token endpoint answered HTTP {resp.status_code}")
        body = _json(resp)
        token = _str(_dig(body, "accessToken"))
        client_id = _str(_dig(body, "clientId"))
        if not token or not client_id:
            raise ProviderUnavailable("token endpoint answered without accessToken/clientId")
        anonymous = _dig(body, "isAnonymous") is not False
        if self.mode == "cookie" and anonymous:
            raise AuthExpired("the sp_dc cookie was not accepted (got an anonymous token)")
        now = self._clock.time()
        expires_ms = _dig(body, "accessTokenExpirationTimestampMs")
        expires_at = (
            float(expires_ms) / 1000.0
            if isinstance(expires_ms, int | float) and not isinstance(expires_ms, bool)
            else now + DEFAULT_TOKEN_LIFETIME_S
        )
        return token, max(expires_at, now + MIN_TOKEN_LIFETIME_S), client_id, anonymous

    async def _fetch_client_token(self, page: PageInfo, client_id: str) -> tuple[str, float]:
        payload = {
            "client_data": {
                "client_version": page.client_version,
                "client_id": client_id,
                "js_sdk_data": {
                    "device_brand": "unknown",
                    "device_model": "unknown",
                    "os": "windows",
                    "os_version": "NT 10.0",
                    "device_id": page.device_id,
                    "device_type": "computer",
                },
            }
        }
        resp = await self._http.post(
            CLIENT_TOKEN_URL,
            json=payload,
            headers={
                "Accept": "application/json",
                "Content-Type": "application/json",
                "User-Agent": WEB_USER_AGENT,
            },
            timeout=TOKEN_TIMEOUT_S,
        )
        if resp.status_code != 200:
            raise ProviderUnavailable(f"client token endpoint answered HTTP {resp.status_code}")
        body = _json(resp)
        kind = _str(_dig(body, "response_type"))
        token = _str(_dig(body, "granted_token", "token"))
        if kind != "RESPONSE_GRANTED_TOKEN_RESPONSE" or not token:
            raise ProviderUnavailable(f"client token not granted ({kind or 'no response_type'})")
        lifetimes = [
            v
            for v in (
                _dig(body, "granted_token", "refresh_after_seconds"),
                _dig(body, "granted_token", "expires_after_seconds"),
            )
            if isinstance(v, int) and not isinstance(v, bool) and v > 0
        ]
        lifetime = float(min(lifetimes)) if lifetimes else DEFAULT_TOKEN_LIFETIME_S
        return token, self._clock.time() + max(lifetime, MIN_TOKEN_LIFETIME_S)

    async def _secret(self, name: str) -> str | None:
        try:
            value = await self._secrets.get(name)
        except Exception:
            self._log.debug("spotify web: secrets store failed for %s", name, exc_info=True)
            return None
        return value.strip() if isinstance(value, str) and value.strip() else None

    async def _totp_secret(self) -> tuple[int, tuple[int, ...]]:
        override = await self._secret("totp_secret")
        if override:
            try:
                return parse_totp_secret(override)
            except ValueError as exc:
                if not self._bad_override_logged:
                    self._bad_override_logged = True
                    self._log.warning(
                        "spotify web: ignoring the totp_secret override (%s); "
                        "using SpotAPI's built-in secret",
                        exc,
                    )
        return SPOTAPI_TOTP_VERSION, SPOTAPI_TOTP_SECRET

    async def _sp_dc(self) -> str:
        value = await self._secret("sp_dc")
        if not value:
            raise AuthExpired(
                "web = 'cookie' needs the sp_dc cookie: set SPOTIFY_SP_DC "
                "(or store the 'spotify.sp_dc' secret)"
            )
        value = value.removeprefix("sp_dc=")
        if not _COOKIE_VALUE_RE.match(value):
            raise AuthExpired("the stored sp_dc cookie has invalid characters")
        return value

    # -- persisted-query hashes ----------------------------------------------------------

    async def _operation_hash(self, operation: str, page: PageInfo) -> str:
        found = self._hashes.get(operation)
        if found:
            return found
        if not self._hashes:
            cached = await self._cached_hashes()
            if operation in cached:
                self._hashes.update(cached)
                return cached[operation]
        if operation not in OPERATIONS:
            return await self._optional_hash(operation, page)
        task = self._hash_task
        if task is None or task.done():
            task = asyncio.create_task(
                asyncio.wait_for(self._discover_hashes(page), SESSION_BUILD_TIMEOUT_S),
                name="spotify-web-hashes",
            )
            task.add_done_callback(_consume)
            self._hash_task = task
        try:
            hashes = await asyncio.shield(task)
        except TimeoutError as exc:
            raise ProviderUnavailable("timed out while scanning the web player bundle") from exc
        if operation not in hashes:
            raise ProviderUnavailable(
                f"GraphQL hash for {operation} not found in the web player bundle"
            )
        return hashes[operation]

    async def _optional_hash(self, operation: str, page: PageInfo) -> str:
        """Scan the chunks for an operation search and lookup do not need, at most once per
        ``OPTIONAL_HASH_RETRY_S`` when it is not there."""
        async with self._optional_lock:
            found = self._hashes.get(operation)
            if found:
                return found
            if self._clock.monotonic() < self._optional_missing_until.get(operation, 0.0):
                raise ProviderUnavailable(
                    f"GraphQL hash for {operation} not found in the web player bundle"
                )
            try:
                hashes = await asyncio.wait_for(
                    self._discover_hashes(page, wanted=(operation,), hints=("playlist",)),
                    SESSION_BUILD_TIMEOUT_S,
                )
            except TimeoutError as exc:
                raise ProviderUnavailable("timed out while scanning the web player bundle") from exc
            if operation not in hashes:
                self._optional_missing_until[operation] = (
                    self._clock.monotonic() + OPTIONAL_HASH_RETRY_S
                )
                raise ProviderUnavailable(
                    f"GraphQL hash for {operation} not found in the web player bundle"
                )
            return hashes[operation]

    async def _cached_hashes(self) -> dict[str, str]:
        try:
            raw = await self._cache.get(HASH_CACHE_KEY)
        except Exception:
            return {}
        if not isinstance(raw, dict):
            return {}
        return {k: v for k, v in raw.items() if isinstance(k, str) and isinstance(v, str)}

    async def _forget_hashes(self) -> None:
        self._hashes.clear()
        self._optional_missing_until.clear()
        try:
            await self._cache.delete(HASH_CACHE_KEY)
        except Exception:
            self._log.debug("spotify web: could not drop cached hashes", exc_info=True)

    async def _discover_hashes(
        self,
        page: PageInfo,
        *,
        wanted: Sequence[str] = OPERATIONS,
        hints: Sequence[str] = ("search", "track"),
    ) -> dict[str, str]:
        bundle = main_bundle_url(page.script_urls)
        if bundle is None:
            raise ProviderUnavailable("no web-player bundle script in the web player page")
        js = await self._fetch_asset(bundle)
        everything = (*OPERATIONS, *OPTIONAL_OPERATIONS)
        found = await self._run_sync(find_operation_hashes, js, everything, timeout=PARSE_TIMEOUT_S)
        missing = [op for op in wanted if op not in found]
        if missing:
            urls = await self._run_sync(chunk_urls, js, bundle, hints, timeout=PARSE_TIMEOUT_S)
            for url in urls[:MAX_CHUNK_FETCHES]:
                try:
                    chunk = await self._fetch_asset(url)
                except ProviderUnavailable:
                    continue  # one missing chunk must not stop the scan
                found.update(
                    await self._run_sync(
                        find_operation_hashes, chunk, missing, timeout=PARSE_TIMEOUT_S
                    )
                )
                missing = [op for op in wanted if op not in found]
                if not missing:
                    break
        self._hashes.update(found)
        if found:
            try:
                await self._cache.set(HASH_CACHE_KEY, dict(self._hashes), ttl_s=HASH_CACHE_TTL_S)
            except Exception:
                self._log.debug("spotify web: could not cache hashes", exc_info=True)
        self._log.info(
            "spotify web: GraphQL hashes found for %s (missing: %s)",
            ", ".join(sorted(found)) or "nothing",
            ", ".join(missing) or "none",
        )
        return dict(self._hashes)

    async def _fetch_asset(self, url: str) -> str:
        if not _host_allowed(url, _ALLOWED_ASSET_HOSTS):
            raise ProviderUnavailable(f"refusing to fetch a script from {urlsplit(url).hostname}")
        resp = await self._http.get(
            url, headers={"User-Agent": WEB_USER_AGENT}, timeout=BUNDLE_TIMEOUT_S
        )
        if resp.status_code != 200:
            raise ProviderUnavailable(f"web player script answered HTTP {resp.status_code}")
        return resp.text


def _json(resp: httpx.Response) -> Any:
    try:
        return resp.json()
    except (json.JSONDecodeError, UnicodeDecodeError, ValueError):
        return None


def _set_cookie_value(resp: httpx.Response, name: str) -> str | None:
    """A cookie value from Set-Cookie headers (parsed by hand: httpx's jar raises on the
    duplicate ``sp_t`` cookies Spotify sends)."""
    prefix = f"{name}="
    for header in resp.headers.get_list("set-cookie"):
        first = header.split(";", 1)[0].strip()
        if first.startswith(prefix) and len(first) > len(prefix):
            return first[len(prefix) :]
    return None
