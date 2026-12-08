"""Spotify ids, titles and track mapping shared by both backends.

- ``key`` of a catalog track is its URI ``spotify:track:<id>``, ``web_url`` is
  ``https://open.spotify.com/track/<id>`` and ``playable`` is False (discovery only).
  Local files in a playlist keep Spotify's own ``spotify:local:...`` URI as key.
- Titles: Spotify writes the version as a `` - <version>`` suffix ("Opus - Extended Mix",
  "Strobe - Radio Edit", "Song - 2011 Remaster"). The text after the last `` - `` becomes
  ``mix`` when it contains a version word (mix, edit, remix, remaster, live, version, ...);
  otherwise the title stays whole ("Hello - Goodbye"). A trailing ``(...)`` or ``[...]``
  group with a version word is treated the same way ("Title (Extended Mix)").
  ``"<Name> Remix"``-style versions also fill ``remixers``.
- Covers: the smallest image at least 300 px wide (Spotify's 300 px one), else the largest;
  the artwork key is the i.scdn.co image id, or a hash of the URL for other hosts.
- Release dates follow ``release_date_precision``: only "day" becomes ``release_date``;
  "month" and "year" only give ``extras["year"]`` (no invented day).

``map_api_track`` reads the official Web API track object (search, ``GET /tracks/{id}``,
saved tracks, playlist items); ``webapi.map_track_data`` reads the web player's GraphQL
shape with the same helpers.
"""

from __future__ import annotations

import hashlib
import re
from dataclasses import dataclass
from datetime import date
from typing import Any, Literal
from urllib.parse import urlsplit

from hub.core.models import ArtworkRef, Track
from hub.core.text import sanitize

PROVIDER_ID = "spotify"

TRACK_URI_PREFIX = "spotify:track:"
LOCAL_PREFIX = "spotify:local:"
UNKNOWN_TITLE = "Unknown title"

LIKED_KEY = "liked"
LIKED_TITLE = "Liked Songs"
PLAYLIST_KEY_PREFIX = "playlist:me/"  # + Spotify playlist id: the user's own playlists
PUBLIC_PLAYLIST_KEY_PREFIX = "playlist:public/"  # + id: config public_playlists

IMAGE_URL_TEMPLATE = "https://i.scdn.co/image/{key}"
TARGET_ARTWORK_PX = 300

_ID_RE = re.compile(r"^[0-9A-Za-z]{22}$")
_TRACK_URI_RE = re.compile(r"^spotify:track:([0-9A-Za-z]{22})$")
_TRACK_URL_RE = re.compile(
    r"^https?://open\.spotify\.com/(?:intl-[A-Za-z-]+/)?track/([0-9A-Za-z]{22})(?:[/?#].*)?$"
)
_PLAYLIST_URI_RE = re.compile(r"^spotify:(?:user:[^:]+:)?playlist:([0-9A-Za-z]{22})$")
_PLAYLIST_URL_RE = re.compile(
    r"^https?://open\.spotify\.com/(?:intl-[A-Za-z-]+/)?(?:embed/)?playlist/([0-9A-Za-z]{22})"
    r"(?:[/?#].*)?$"
)
_LINK_URI_RE = re.compile(
    r"^spotify:(?:user:[^:]+:)?(?P<kind>playlist|album|track):(?P<id>[0-9A-Za-z]{22})$"
)
_LINK_URL_RE = re.compile(
    r"^(?:https?://)?open\.spotify\.com/(?:intl-[A-Za-z-]+/)?(?:embed/)?"
    r"(?P<kind>playlist|album|track)/(?P<id>[0-9A-Za-z]{22})(?:[/?#].*)?$"
)
_IMAGE_ID_RE = re.compile(r"^[0-9a-f]{40}$")
_ISRC_RE = re.compile(r"^[A-Z]{2}[A-Z0-9]{3}\d{7}$")

_VERSION_WORD_RE = re.compile(
    r"\b(?:mix|remix|re-?mix|edit|re-?edit|rework|version|vip|dub|bootleg|flip|refix"
    r"|remaster(?:ed)?|live|acoustic|instrumental|radio|extended|club|original|mash-?up"
    r"|demo|mono|stereo|reprise|unplugged|session|a\s?cappella|acapella|sped\s?up|slowed)\b",
    re.IGNORECASE,
)
_DASH_SUFFIX_RE = re.compile(r"^(?P<title>.+)\s[-–—]\s(?P<version>.+)$")
_BRACKET_SUFFIX_RE = re.compile(r"^(?P<title>.+?)\s*[(\[](?P<version>[^()\[\]]+)[)\]]$")
_FEAT_PREFIX_RE = re.compile(r"^(?:feat\.?|ft\.?|featuring|with)\s", re.IGNORECASE)
_REMIXER_RE = re.compile(
    r"^(?P<who>.+?)\s+(?:remix|re-?mix|rework|re-?edit|edit|bootleg|flip|refix|vip(?:\s+mix)?|dub)$",
    re.IGNORECASE,
)
# Words that describe a version rather than name a remixer ("Extended Remix", "Radio Edit").
_GENERIC_VERSION_WORDS = frozenset(
    {
        "a", "album", "alternate", "alternative", "an", "and", "acoustic", "clean", "club",
        "dirty", "dub", "edit", "explicit", "extended", "full", "instrumental", "live", "long",
        "main", "mix", "new", "official", "original", "radio", "remaster", "remastered",
        "remix", "short", "single", "special", "the", "version", "vocal", "&",
    }
)  # fmt: skip
_NUMERIC_WORD_RE = re.compile(r"^[\d'\"″]+$")


# --------------------------------------------------------------------------------------
# Ids and URLs
# --------------------------------------------------------------------------------------


def _text(value: Any) -> str:
    if isinstance(value, str):
        return value
    if isinstance(value, int | float) and not isinstance(value, bool):
        return str(value)
    return ""


def _str(value: Any) -> str:
    return value if isinstance(value, str) else ""


def _dig(value: Any, *path: str) -> Any:
    for name in path:
        if not isinstance(value, dict):
            return None
        value = value.get(name)
    return value


def track_id_from_uri(value: Any) -> str | None:
    """The 22-character id of a ``spotify:track:<id>`` URI, an open.spotify.com track URL,
    or a bare id; None for anything else (local files, episodes, garbage)."""
    text = _text(value).strip()
    if not text:
        return None
    m = _TRACK_URI_RE.match(text) or _TRACK_URL_RE.match(text)
    if m:
        return m.group(1)
    return text if _ID_RE.match(text) else None


def playlist_id_from_ref(value: Any) -> str | None:
    """The id of a ``spotify:playlist:<id>`` URI, an open.spotify.com playlist URL (with
    or without ``?si=...``) or a bare 22-character id; None otherwise."""
    text = _text(value).strip()
    if not text:
        return None
    m = _PLAYLIST_URI_RE.match(text) or _PLAYLIST_URL_RE.match(text)
    if m:
        return m.group(1)
    return text if _ID_RE.match(text) else None


@dataclass(frozen=True)
class SpotifyLink:
    """What an open.spotify.com link or a ``spotify:`` URI names (``hub get``)."""

    kind: Literal["playlist", "album", "track"]
    id: str

    @property
    def key(self) -> str:
        return f"{self.kind}:{self.id}"


def parse_spotify_url(value: Any) -> SpotifyLink | None:
    """The playlist, album or track of an open.spotify.com link (``intl-xx/`` and
    ``?si=...`` allowed) or a ``spotify:<kind>:<id>`` URI; None for anything else,
    bare ids included (they do not say what they name)."""
    text = _text(value).strip()
    m = _LINK_URI_RE.match(text) or _LINK_URL_RE.match(text)
    if m is None:
        return None
    kind = m.group("kind")
    if kind == "playlist":
        return SpotifyLink("playlist", m.group("id"))
    if kind == "album":
        return SpotifyLink("album", m.group("id"))
    return SpotifyLink("track", m.group("id"))


def track_uri(track_id: str) -> str:
    return f"{TRACK_URI_PREFIX}{track_id}"


def track_web_url(track_id: str) -> str:
    return f"https://open.spotify.com/track/{track_id}"


def playlist_key(playlist_id: str) -> str:
    return f"{PLAYLIST_KEY_PREFIX}{playlist_id}"


def public_playlist_key(playlist_id: str) -> str:
    return f"{PUBLIC_PLAYLIST_KEY_PREFIX}{playlist_id}"


# --------------------------------------------------------------------------------------
# Titles
# --------------------------------------------------------------------------------------


def parse_title(raw: str | None) -> tuple[str, str | None]:
    """Split Spotify's ``"Title - Extended Mix"`` (or ``"Title (Extended Mix)"``) into
    ``("Title", "Extended Mix")``. Titles without a version suffix come back whole."""
    text = sanitize(raw)
    if not text:
        return "", None
    m = _DASH_SUFFIX_RE.match(text)
    if m and _VERSION_WORD_RE.search(m.group("version")):
        title, version = m.group("title").strip(), m.group("version").strip()
        if title and version:
            return title, version
    m = _BRACKET_SUFFIX_RE.match(text)
    if m:
        title, version = m.group("title").strip(), m.group("version").strip()
        if (
            title
            and version
            and _VERSION_WORD_RE.search(version)
            and not _FEAT_PREFIX_RE.match(version)
        ):
            return title, version
    return text, None


def remixers_from_mix(mix: str | None) -> list[str]:
    """``"Skrillex Remix"`` -> ``["Skrillex"]``; generic versions ("Extended Remix",
    "Radio Edit", "2011 Remix") name no remixer."""
    if not mix:
        return []
    m = _REMIXER_RE.match(mix.strip())
    if not m:
        return []
    who = m.group("who").strip()
    words = who.casefold().split()
    if not words or all(w in _GENERIC_VERSION_WORDS or _NUMERIC_WORD_RE.match(w) for w in words):
        return []
    return [who]


# --------------------------------------------------------------------------------------
# Covers, ISRCs, dates
# --------------------------------------------------------------------------------------


def image_key(url: str) -> str:
    """Stable artwork key: the i.scdn.co image id when the URL has one, else a hash."""
    last = urlsplit(url).path.rstrip("/").rsplit("/", 1)[-1]
    if _IMAGE_ID_RE.match(last):
        return last
    return "u" + hashlib.sha1(url.encode("utf-8")).hexdigest()


def image_url_for_key(key: str) -> str | None:
    """Rebuild the CDN URL of an ``image_key``; None for hashed keys."""
    return IMAGE_URL_TEMPLATE.format(key=key) if _IMAGE_ID_RE.match(key) else None


def pick_image(images: Any) -> ArtworkRef | None:
    """The smallest image at least ``TARGET_ARTWORK_PX`` wide, else the largest there is,
    so a thumbnail is never upscaled from 64 px when a 640 px source exists. Images without
    a width count as large. ``images`` is a list of ``{"url", "width", "height"}``."""
    if not isinstance(images, list):
        return None
    candidates: list[tuple[str, int]] = []
    for image in images:
        url = _str(_dig(image, "url"))
        if not url.startswith("https://"):
            continue
        width = _dig(image, "width")
        size = width if isinstance(width, int) and not isinstance(width, bool) else 0
        candidates.append((url, size if size > 0 else 10_000))
    if not candidates:
        return None
    big_enough = [c for c in candidates if c[1] >= TARGET_ARTWORK_PX]
    url, _ = (
        min(big_enough, key=lambda c: c[1]) if big_enough else max(candidates, key=lambda c: c[1])
    )
    return ArtworkRef(provider=PROVIDER_ID, key=image_key(url), url=url)


def normalize_isrc(value: Any) -> str | None:
    code = _str(value).strip().upper().replace("-", "")
    return code if _ISRC_RE.match(code) else None


def parse_release(value: Any, precision: Any) -> tuple[date | None, int | None]:
    """``(release_date, year)`` from Spotify's ``release_date`` and its precision
    ("year", "month", "day"). Only a day-precise date becomes a date."""
    text = _str(value).strip()
    year = int(text[:4]) if len(text) >= 4 and text[:4].isdigit() else None
    if year is not None and not 1000 <= year <= 9999:
        year = None
    kind = _str(precision).casefold() or ("day" if len(text) == 10 else "")
    if kind == "day" and len(text) >= 10:
        try:
            return date.fromisoformat(text[:10]), year
        except ValueError:
            pass
    return None, year


# --------------------------------------------------------------------------------------
# Official Web API track objects
# --------------------------------------------------------------------------------------


def _api_artists(value: Any) -> list[str]:
    names: list[str] = []
    seen: set[str] = set()
    for artist in value if isinstance(value, list) else ():
        name = sanitize(_str(_dig(artist, "name")))
        if name and name.casefold() not in seen:
            seen.add(name.casefold())
            names.append(name)
    return names


def _positive_int(value: Any) -> int | None:
    if isinstance(value, int) and not isinstance(value, bool) and value > 0:
        return value
    return None


def map_api_track(obj: Any, *, added_at: Any = None) -> Track | None:
    """One Web API track object -> Track; None for episodes, nulls and broken entries.

    ``added_at`` (saved tracks, playlist items) becomes ``extras["date_added"]``. When
    Track Relinking replaced the requested track, the key stays the original one
    (``linked_from``), so ids never drift with the market.
    """
    if not isinstance(obj, dict):
        return None
    kind = obj.get("type")
    if kind is not None and kind != "track":
        return None
    uri = _str(obj.get("uri"))
    is_local = obj.get("is_local") is True or uri.startswith(LOCAL_PREFIX)
    track_id = None
    if not is_local:
        track_id = (
            track_id_from_uri(_dig(obj, "linked_from", "id"))
            or track_id_from_uri(obj.get("id"))
            or track_id_from_uri(uri)
        )
        if track_id is None:
            return None
    elif not uri.startswith(LOCAL_PREFIX):
        return None
    title, mix = parse_title(_str(obj.get("name")))
    raw_album = obj.get("album")
    album: dict[str, Any] = raw_album if isinstance(raw_album, dict) else {}
    release, year = parse_release(album.get("release_date"), album.get("release_date_precision"))
    extras: dict[str, Any] = {}
    if obj.get("explicit") is True:
        extras["explicit"] = True
    if obj.get("is_playable") is False:
        extras["playable_on_spotify"] = False
    if release is None and year is not None:
        extras["year"] = year
    added = _str(added_at).strip()
    if added and not added.startswith("1970-01-01"):  # Spotify's "unknown" placeholder
        extras["date_added"] = added
    if is_local:
        extras["local"] = True
    web_url = None
    if track_id is not None:
        url = _str(_dig(obj, "external_urls", "spotify"))
        web_url = url if url.startswith("https://open.spotify.com/") else track_web_url(track_id)
    return Track(
        provider=PROVIDER_ID,
        key=track_uri(track_id) if track_id is not None else uri,
        title=title or UNKNOWN_TITLE,
        artists=_api_artists(obj.get("artists")),
        mix=mix,
        remixers=remixers_from_mix(mix),
        album=sanitize(_str(album.get("name"))) or None,
        duration_ms=_positive_int(obj.get("duration_ms")),
        release_date=release,
        isrc=normalize_isrc(_dig(obj, "external_ids", "isrc")),
        artwork=pick_image(album.get("images")),
        web_url=web_url,
        playable=False,
        extras=extras,
    )


def map_library_entry(entry: Any) -> Track | None:
    """A saved-track or playlist-item wrapper (``{"added_at", "item" | "track"}``) -> Track.

    Playlist items carry the track in ``item`` since February 2026 (``track`` is the
    deprecated name); saved tracks still use ``track``. Episodes are skipped.
    """
    if not isinstance(entry, dict):
        return None
    obj = entry.get("item")
    if not isinstance(obj, dict):
        obj = entry.get("track")
    if isinstance(obj, dict) and entry.get("is_local") is True:
        obj = {**obj, "is_local": True}
    return map_api_track(obj, added_at=entry.get("added_at"))
