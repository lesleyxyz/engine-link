"""Plain YouTube video search and playlist listing through yt-dlp, as a library.

Flat extraction for search and playlists: ``extract_flat`` and ``skip_download`` are always
set and no format is ever requested, so yt-dlp reads search and playlist pages but never a
player or a stream. ``video`` (one link for ``hub get``) reads the video's own page for its
metadata, without processing formats. Every call blocks; the provider runs them through ``ctx.run_sync`` with a hard
timeout. yt-dlp is imported lazily inside the worker thread, so a broken install fails this
backend only.
"""

from __future__ import annotations

import logging
import re
from collections.abc import Mapping, Sequence
from typing import Any

from hub.core.models import ArtworkRef, Track
from hub.core.text import sanitize
from hub.providers.base import NotFound
from hub.providers.youtube.titles import parse_video_title

_log = logging.getLogger(__name__)

PROVIDER_ID = "youtube"
SOURCE = "ytdlp"
WATCH_URL = "https://www.youtube.com/watch?v="
PLAYLIST_URL = "https://www.youtube.com/playlist?list="
FALLBACK_ARTWORK = "https://i.ytimg.com/vi/{}/mqdefault.jpg"
THUMBNAIL_MIN_WIDTH = 200
# YouTube caps playlists at 5000 videos; the cap also bounds a runaway extraction.
MAX_PLAYLIST_ITEMS = 5000

VIDEO_ID_RE = re.compile(r"^[A-Za-z0-9_-]{11}$")
PLAYLIST_ID_RE = re.compile(r"^[A-Za-z0-9_-]{2,64}$")
_PLACEHOLDER_TITLES = frozenset({"[deleted video]", "[private video]", "[unavailable video]"})
# yt-dlp / YouTube wording for a playlist that is gone, private or not a real playlist.
# Deliberately narrow: "HTTP Error 503: Service Unavailable" is an outage, not NotFound.
_MISSING_PLAYLIST_RE = re.compile(
    r"does not exist|does the playlist exist|playlist is (?:private|not available)|unviewable",
    re.I,
)
# ... and for a video that cannot be read for good.
_MISSING_VIDEO_RE = re.compile(
    r"video unavailable|private video|has been removed|not available|members-only|"
    r"confirm your age|terminated",
    re.I,
)


def create_ydl(params: dict[str, Any]) -> Any:
    """Build a ``yt_dlp.YoutubeDL``. Tests monkeypatch this to replay recorded results."""
    from yt_dlp import YoutubeDL

    return YoutubeDL(params)


class _QuietLogger:
    """yt-dlp must never print: its output is routed to debug logging only."""

    def __init__(self, log: logging.Logger) -> None:
        self._log = log

    def debug(self, msg: str) -> None:
        return None

    def info(self, msg: str) -> None:
        return None

    def warning(self, msg: str) -> None:
        self._log.debug("yt-dlp: %s", msg)

    def error(self, msg: str) -> None:
        self._log.debug("yt-dlp: %s", msg)


class YtDlpBackend:
    name = SOURCE

    def __init__(
        self,
        *,
        socket_timeout_s: float,
        force_ipv4: bool = False,
        log: logging.Logger | None = None,
    ) -> None:
        self.socket_timeout_s = socket_timeout_s
        self.force_ipv4 = force_ipv4
        self.log = log or logging.getLogger(__name__)

    def params(self, *, playlist: bool) -> dict[str, Any]:
        params: dict[str, Any] = {
            "quiet": True,
            "no_warnings": True,
            "noprogress": True,
            "skip_download": True,
            "simulate": True,
            # Search results are never resolved further; inside a playlist only the
            # entries are left flat, so a playlist URL that redirects still resolves.
            "extract_flat": "in_playlist" if playlist else True,
            "lazy_playlist": False,
            "ignoreerrors": False,
            "extractor_retries": 1,
            "socket_timeout": self.socket_timeout_s,
            "cachedir": False,
            "logger": _QuietLogger(self.log),
        }
        if playlist:
            params["playlist_items"] = f"1-{MAX_PLAYLIST_ITEMS}"
        if self.force_ipv4:
            params["source_address"] = "0.0.0.0"
        return params

    def search(self, query: str, count: int) -> list[Track]:
        """Blocking video search; run it in a worker thread."""
        info = self._extract(f"ytsearch{max(1, count)}:{query}", playlist=False)
        return entries_to_tracks(info.get("entries"), limit=count)

    def playlist(self, playlist_id: str) -> tuple[str | None, list[Track]]:
        """Blocking flat playlist listing: (playlist title, tracks in playlist order).

        Raises ``NotFound`` when YouTube says the playlist does not exist or is private.
        """
        if not PLAYLIST_ID_RE.fullmatch(playlist_id):
            raise NotFound(f"not a playlist id: {playlist_id!r}")
        try:
            info = self._extract(PLAYLIST_URL + playlist_id, playlist=True)
        except Exception as exc:
            if _MISSING_PLAYLIST_RE.search(str(exc)):
                raise NotFound(f"playlist {playlist_id}: {_first_line(exc)}") from exc
            raise
        title = sanitize(_str(info.get("title"))) or None
        return title, entries_to_tracks(info.get("entries"))

    def video(self, video_id: str) -> Track:
        """Blocking lookup of one video's metadata (no formats are resolved). Raises
        ``NotFound`` when YouTube says it is unavailable, private or removed."""
        if not VIDEO_ID_RE.fullmatch(video_id):
            raise NotFound(f"not a video id: {video_id!r}")
        try:
            info = self._extract(WATCH_URL + video_id, playlist=False, process=False)
        except Exception as exc:
            if _MISSING_VIDEO_RE.search(str(exc)):
                raise NotFound(f"video {video_id}: {_first_line(exc)}") from exc
            raise
        track = entry_to_track({**info, "id": info.get("id") or video_id})
        if track is None:
            raise NotFound(f"video {video_id} is not a track (a live stream or a short)")
        return track

    def close(self) -> None:
        return None

    def _extract(self, url: str, *, playlist: bool, process: bool = True) -> dict[str, Any]:
        with create_ydl(self.params(playlist=playlist)) as ydl:
            # process=False (one video's metadata): no format is resolved.
            extra = {} if process else {"process": False}
            info = ydl.extract_info(url, download=False, **extra)
        if not isinstance(info, Mapping):
            raise TypeError(f"yt-dlp returned {type(info).__name__} for {url}")
        return dict(info)


# --------------------------------------------------------------------------------------
# Result mapping (pure)
# --------------------------------------------------------------------------------------


def entries_to_tracks(entries: Any, *, limit: int | None = None) -> list[Track]:
    """Map flat yt-dlp entries to tracks, in order, skipping anything that is not a
    playable-looking video (channels, playlists, shorts, live streams, deleted videos)."""
    tracks: list[Track] = []
    seen: set[str] = set()
    for entry in entries if isinstance(entries, Sequence) else ():
        if not isinstance(entry, Mapping):
            continue
        try:
            track = entry_to_track(entry)
        except Exception as exc:  # one odd entry must never cost the whole result list
            _log.debug("ytdlp: skipped an entry: %r", exc)
            continue
        if track is None or track.key in seen:
            continue
        seen.add(track.key)
        tracks.append(track)
        if limit is not None and len(tracks) >= limit:
            break
    return tracks


def entry_to_track(entry: Mapping[str, Any]) -> Track | None:
    video_id = entry.get("id")
    if not isinstance(video_id, str) or not VIDEO_ID_RE.fullmatch(video_id):
        return None
    if entry.get("ie_key") not in (None, "Youtube"):
        return None
    if "/shorts/" in _str(entry.get("url")):
        return None  # vertical clips, not tracks
    if entry.get("live_status") in ("is_live", "is_upcoming", "post_live"):
        return None
    raw_title = sanitize(_str(entry.get("title")))
    if not raw_title or raw_title.casefold() in _PLACEHOLDER_TITLES:
        return None
    channel = sanitize(_str(entry.get("channel")) or _str(entry.get("uploader"))) or None
    parsed = parse_video_title(raw_title, channel)
    extras: dict[str, Any] = {"source": SOURCE}
    if channel:
        extras["channel"] = channel
    return Track(
        provider=PROVIDER_ID,
        key=video_id,
        title=parsed.title or raw_title,
        artists=parsed.artists,
        mix=parsed.mix,
        duration_ms=_duration_ms(entry.get("duration")),
        artwork=ArtworkRef(
            provider=PROVIDER_ID,
            key=video_id,
            url=pick_thumbnail(entry.get("thumbnails")) or FALLBACK_ARTWORK.format(video_id),
        ),
        web_url=WATCH_URL + video_id,
        extras=extras,
    )


def pick_thumbnail(thumbnails: Any, min_width: int = THUMBNAIL_MIN_WIDTH) -> str | None:
    """The smallest thumbnail at least ``min_width`` wide, else the largest one."""
    candidates: list[tuple[int, str]] = []
    for thumb in thumbnails if isinstance(thumbnails, Sequence) else ():
        if not isinstance(thumb, Mapping):
            continue
        url = _absolute(_str(thumb.get("url")))
        if url:
            width = thumb.get("width")
            candidates.append((width if isinstance(width, int) else 0, url))
    if not candidates:
        return None
    big_enough = [c for c in candidates if c[0] >= min_width]
    return min(big_enough)[1] if big_enough else max(candidates)[1]


def _duration_ms(value: Any) -> int | None:
    if isinstance(value, bool) or not isinstance(value, int | float) or value <= 0:
        return None
    return round(value * 1000)


def _absolute(url: str) -> str:
    url = url.strip()
    if url.startswith("//"):
        return "https:" + url
    return url if url.startswith(("https://", "http://")) else ""


def _str(value: Any) -> str:
    return value if isinstance(value, str) else ""


def _first_line(exc: BaseException) -> str:
    text = str(exc).strip().splitlines()
    return text[0][:200] if text else type(exc).__name__
