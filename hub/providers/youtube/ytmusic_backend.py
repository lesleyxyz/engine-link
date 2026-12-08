"""YouTube Music song search through ytmusicapi (unofficial, unauthenticated, synchronous).

``YTMusicBackend.search`` blocks: the provider only calls it through ``ctx.run_sync`` with a
hard timeout. ytmusicapi and requests are imported lazily inside the worker thread, so a
broken or missing install fails this backend only, never the import of the provider.
"""

from __future__ import annotations

import contextlib
import functools
import locale
import logging
import re
import threading
from collections.abc import Callable, Mapping, Sequence
from typing import TYPE_CHECKING, Any, TypeVar

from hub.core.models import ArtworkRef, Track
from hub.core.text import sanitize
from hub.providers.youtube.titles import parse_song_title

if TYPE_CHECKING:
    import requests

T = TypeVar("T")

_log = logging.getLogger(__name__)

PROVIDER_ID = "youtube"
SOURCE = "ytmusic"
WATCH_URL = "https://music.youtube.com/watch?v="
FALLBACK_ARTWORK = "https://i.ytimg.com/vi/{}/mqdefault.jpg"
ARTWORK_SIZE = 226  # px; the hub resizes thumbnails to about 200 px

VIDEO_ID_RE = re.compile(r"^[A-Za-z0-9_-]{11}$")
_GOOGLE_IMAGE_RE = re.compile(r"^https?://[^/]*(?:googleusercontent\.com|ggpht\.com)/", re.I)
_GOOGLE_WH_RE = re.compile(r"=w\d+-h\d+")
_GOOGLE_S_RE = re.compile(r"=s\d+(?=-|$)")
_CLOCK_RE = re.compile(r"^(?:(\d+):)?(\d{1,2}):(\d{2})$")

# An IPv6 socket cannot bind an IPv4 address, so urllib3 skips every AAAA record and
# connects over IPv4 (the same trick as yt-dlp's source_address="0.0.0.0").
IPV4_SOURCE = ("0.0.0.0", 0)


def create_client(language: str, session: requests.Session) -> Any:
    """Build the ytmusicapi client. Tests monkeypatch this to replay recorded results."""
    from ytmusicapi import YTMusic

    return YTMusic(language=language, requests_session=session)


class YTMusicBackend:
    name = SOURCE

    def __init__(
        self,
        *,
        language: str,
        timeout_s: float,
        force_ipv4: bool = False,
        log: logging.Logger | None = None,
    ) -> None:
        self.language = language
        self.timeout_s = timeout_s
        self.force_ipv4 = force_ipv4
        self.log = log or logging.getLogger(__name__)
        self._client: Any = None
        self._session: requests.Session | None = None
        self._lock = threading.Lock()

    def search(self, query: str, limit: int) -> list[Track]:
        """Blocking song search; run it in a worker thread."""
        client = self._get_client()
        try:
            results = client.search(query, filter="songs", limit=limit)
        except Exception as exc:
            # A failed first request can leave ytmusicapi with a half-initialised visitor
            # id; start from a fresh client next time.
            self.log.debug("ytmusic: dropping the client after %s", type(exc).__name__)
            self._reset(client)
            raise
        if not isinstance(results, list):
            raise TypeError(f"ytmusicapi returned {type(results).__name__}, not a list")
        return songs_to_tracks(results, limit=limit)

    def warm_up(self) -> None:
        """Blocking: build the client and fetch its visitor id, the slow part (about 1.5 s)
        of a first search, so the first real search is fast. Run it in a worker thread."""
        client = self._get_client()
        try:
            _ = client.base_headers  # ytmusicapi fetches the visitor id on first use
        except Exception:
            self._reset(client)  # as after a failed search: start fresh next time
            raise

    def close(self) -> None:
        with self._lock:
            session, self._client, self._session = self._session, None, None
        if session is not None:
            session.close()

    def _get_client(self) -> Any:
        with self._lock:
            if self._client is None:
                session = make_session(timeout_s=self.timeout_s, force_ipv4=self.force_ipv4)
                try:
                    self._client = _preserving_locale(
                        functools.partial(create_client, self.language, session)
                    )
                except BaseException:
                    session.close()
                    raise
                self._session = session
            return self._client

    def _reset(self, client: Any) -> None:
        # Another thread may still be using the old session, so it is left to the GC.
        with self._lock:
            if self._client is client:
                self._client, self._session = None, None


def make_session(*, timeout_s: float, force_ipv4: bool) -> requests.Session:
    """A requests session with a default timeout and, if asked, IPv4-only connections.

    Scoped to this session: nothing in urllib3 or socket is patched globally.
    """
    session_cls, adapter_cls = _session_classes()
    session = session_cls(timeout=(min(5.0, timeout_s), timeout_s))
    if force_ipv4:
        adapter = adapter_cls()
        session.mount("https://", adapter)
        session.mount("http://", adapter)
    return session


@functools.cache
def _session_classes() -> tuple[type[Any], type[Any]]:
    import requests
    from requests.adapters import HTTPAdapter

    class TimeoutSession(requests.Session):
        """ytmusicapi sets no timeout on the session it is given; add a default."""

        def __init__(self, timeout: float | tuple[float, float]) -> None:
            super().__init__()
            self.default_timeout = timeout

        def request(self, method: Any, url: Any, *args: Any, **kwargs: Any) -> Any:
            # timeout is the 7th parameter after url (params, data, headers, cookies,
            # files, auth, timeout); only fill it in when the caller did not pass one.
            if len(args) < 7 and kwargs.get("timeout") is None:
                kwargs["timeout"] = self.default_timeout
            return super().request(method, url, *args, **kwargs)

    class IPv4Adapter(HTTPAdapter):
        def init_poolmanager(
            self, connections: int, maxsize: int, block: bool = False, **pool_kwargs: Any
        ) -> None:
            pool_kwargs["source_address"] = IPV4_SOURCE
            super().init_poolmanager(connections, maxsize, block=block, **pool_kwargs)

        def proxy_manager_for(self, proxy: str, **proxy_kwargs: Any) -> Any:
            proxy_kwargs.setdefault("source_address", IPV4_SOURCE)
            return super().proxy_manager_for(proxy, **proxy_kwargs)

    return TimeoutSession, IPv4Adapter


def _preserving_locale(fn: Callable[[], T]) -> T:
    # YTMusic.__init__ calls locale.setlocale(LC_ALL, language), which is process-wide;
    # put the hub's locale back afterwards.
    try:
        saved: str | None = locale.setlocale(locale.LC_ALL)
    except locale.Error:
        saved = None
    try:
        return fn()
    finally:
        if saved is not None:
            with contextlib.suppress(locale.Error, ValueError):
                locale.setlocale(locale.LC_ALL, saved)


# --------------------------------------------------------------------------------------
# Result mapping (pure)
# --------------------------------------------------------------------------------------


def songs_to_tracks(results: Sequence[Any], *, limit: int | None = None) -> list[Track]:
    """Map ``YTMusic.search(..., filter="songs")`` results to tracks, in order.

    ytmusicapi does not truncate to ``limit`` (one page is about 20 rows), so this does.
    Rows without a usable video id or title are skipped; duplicates keep the first.
    """
    tracks: list[Track] = []
    seen: set[str] = set()
    for item in results:
        if not isinstance(item, Mapping):
            continue
        try:
            track = song_to_track(item)
        except Exception as exc:  # one odd row must never cost the whole result list
            _log.debug("ytmusic: skipped a row: %r", exc)
            continue
        if track is None or track.key in seen:
            continue
        seen.add(track.key)
        tracks.append(track)
        if limit is not None and len(tracks) >= limit:
            break
    return tracks


def song_to_track(item: Mapping[str, Any]) -> Track | None:
    video_id = item.get("videoId")
    if not isinstance(video_id, str) or not VIDEO_ID_RE.fullmatch(video_id):
        return None
    raw_title = sanitize(_str(item.get("title")))
    if not raw_title:
        return None
    parsed = parse_song_title(raw_title)
    artists = [sanitize(_str(a.get("name"))) for a in _list(item.get("artists")) if _is_map(a)]
    album = item.get("album")
    album_name = sanitize(_str(album.get("name"))) if isinstance(album, Mapping) else ""
    return Track(
        provider=PROVIDER_ID,
        key=video_id,
        title=parsed.title or raw_title,
        artists=_dedupe([a for a in artists if a] + parsed.artists),
        mix=parsed.mix,
        album=album_name or None,
        duration_ms=_duration_ms(item),
        artwork=ArtworkRef(
            provider=PROVIDER_ID,
            key=video_id,
            url=pick_thumbnail(item.get("thumbnails")) or FALLBACK_ARTWORK.format(video_id),
        ),
        web_url=WATCH_URL + video_id,
        extras={"source": SOURCE, "explicit": bool(item.get("isExplicit"))},
    )


def pick_thumbnail(thumbnails: Any, size: int = ARTWORK_SIZE) -> str | None:
    """The best thumbnail URL for a ``size`` px square.

    Google image URLs carry their size (``...=w120-h120-l90-rj``) and are re-sized on the
    server, so any of them is rewritten to ``size``. Otherwise the smallest image at least
    ``size`` wide wins, else the largest.
    """
    candidates: list[tuple[int, str]] = []
    for thumb in _list(thumbnails):
        if not isinstance(thumb, Mapping):
            continue
        url = _absolute(_str(thumb.get("url")))
        if not url:
            continue
        width = thumb.get("width")
        candidates.append((width if isinstance(width, int) else 0, url))
    if not candidates:
        return None
    for _, url in candidates:
        if _GOOGLE_IMAGE_RE.match(url):
            return upgrade_google_thumbnail(url, size)
    big_enough = [c for c in candidates if c[0] >= size]
    if big_enough:
        return min(big_enough)[1]
    return max(candidates)[1]


def upgrade_google_thumbnail(url: str, size: int = ARTWORK_SIZE) -> str:
    """``...=w60-h60-l90-rj`` -> ``...=w226-h226-l90-rj``; ``...=s120`` -> ``...=s226``."""
    if not _GOOGLE_IMAGE_RE.match(url):
        return url
    if _GOOGLE_WH_RE.search(url):
        return _GOOGLE_WH_RE.sub(f"=w{size}-h{size}", url, count=1)
    return _GOOGLE_S_RE.sub(f"=s{size}", url, count=1)


def _duration_ms(item: Mapping[str, Any]) -> int | None:
    seconds = item.get("duration_seconds")
    if isinstance(seconds, int | float) and not isinstance(seconds, bool) and seconds > 0:
        return round(seconds * 1000)
    match = _CLOCK_RE.match(_str(item.get("duration")).strip())
    if match is None:
        return None
    hours, minutes, secs = (int(g) if g else 0 for g in match.groups())
    total = hours * 3600 + minutes * 60 + secs
    return total * 1000 if total > 0 else None


def _absolute(url: str) -> str:
    url = url.strip()
    if url.startswith("//"):
        return "https:" + url
    return url if url.startswith(("https://", "http://")) else ""


def _str(value: Any) -> str:
    return value if isinstance(value, str) else ""


def _list(value: Any) -> list[Any]:
    return value if isinstance(value, list) else []


def _is_map(value: Any) -> bool:
    return isinstance(value, Mapping)


def _dedupe(names: list[str]) -> list[str]:
    seen: set[str] = set()
    out: list[str] = []
    for name in names:
        if name.casefold() not in seen:
            seen.add(name.casefold())
            out.append(name)
    return out
