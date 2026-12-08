"""Beatport API v4 JSON -> normalized models.

Ported from beets-beatport4 (https://github.com/Samik081/beets-beatport4) at commit
2b4cd07d478336c4bbbba76b97ed525f71a00829 (v1.4.0):

- ``models.BeatportTrack.from_api_response``: name, mix name, artists, remixers, BPM, the
  null-safe genre and sub-genre (a track always has a main genre, only some have a
  sub-genre), the release, ``length_ms`` with the ``"m:ss"`` ``length`` fallback, and the
  ``www.beatport.com/track/<slug>/<id>`` URL.
- ``Beatport4Client.get_image``: Beatport resizes images on its side. ``dynamic_uri``
  holds ``{w}`` and ``{h}`` placeholders, one size fills both (Beatport answers square
  covers anyway), and 0 asks for the original (``uri``).

Beyond beets: keys map to Camelot through Beatport's ``camelot_number`` and
``camelot_letter`` (falling back to parsing the key name), and a few flat field spellings
(``track_id``, ``track_name``, ``artist_name``, ``key_name``, ``release_image_uri``, ...)
are accepted in case search results come back in the search service's flat shape. That
part is a guess: no real search response could be recorded without an account.

The cover is ``release.image``. The track-level ``image`` is, as far as we know, the
waveform strip, so it is only a last resort.

Mapping is defensive: a malformed optional field is dropped, never the whole track. A track
without a numeric id or a name raises ``MappingError``, and ``map_tracks`` skips it.
"""

from __future__ import annotations

import hashlib
import logging
import math
import re
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from datetime import date
from typing import Any, TypeGuard
from urllib.parse import quote

from hub.core.models import ArtworkRef, Track
from hub.core.musickeys import MusicalKey, from_camelot, parse_key
from hub.core.text import sanitize

PROVIDER_ID = "beatport"
SITE_URL = "https://www.beatport.com"
# Used when image_size asks for the original but only a dynamic_uri exists: Beatport's
# release covers are 1400 px squares.
ORIGINAL_IMAGE_SIZE = 1400

_ID_RE = re.compile(r"[0-9]{1,15}")
_LENGTH_RE = re.compile(r"^\s*(?:(\d{1,2}):)?(\d{1,3}):(\d{1,2})\s*$")
_ISRC_RE = re.compile(r"[A-Z0-9]{12}")


class MappingError(ValueError):
    """A Beatport object lacks what a normalized model needs (an id or a name)."""


# --------------------------------------------------------------------------------------
# Field helpers
# --------------------------------------------------------------------------------------


def _obj(value: Any) -> Mapping[str, Any]:
    return value if isinstance(value, Mapping) else {}


def _first(data: Mapping[str, Any], *keys: str) -> Any:
    """The first value among ``keys`` that is neither missing, None nor an empty string."""
    for key in keys:
        value = data.get(key)
        if value is not None and value != "":
            return value
    return None


def _text(value: Any, *, max_len: int = 300) -> str | None:
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, int | float):
        value = str(value)
    if not isinstance(value, str):
        return None
    return sanitize(value, max_len=max_len) or None


def _ident(value: Any) -> str | None:
    """A Beatport id (always numeric) as a string, or None."""
    if isinstance(value, bool):
        return None
    if isinstance(value, int):
        return str(value) if value >= 0 else None
    if isinstance(value, str) and _ID_RE.fullmatch(value.strip()):
        return value.strip()
    return None


def _number(value: Any) -> float | None:
    if isinstance(value, bool):
        return None
    if isinstance(value, int | float):
        number = float(value)
    elif isinstance(value, str):
        try:
            number = float(value.strip())
        except ValueError:
            return None
    else:
        return None
    return number if math.isfinite(number) else None


def _names(items: Any) -> list[str]:
    """Names from a list of artist-like objects (or plain strings), deduplicated in order."""
    if not isinstance(items, list):
        return []
    names: list[str] = []
    for item in items:
        name = (
            _text(item)
            if isinstance(item, str)
            else _text(_first(_obj(item), "name", "artist_name"))
        )
        if name and name not in names:
            names.append(name)
    return names


def _genre_name(value: Any, *flat_keys: str) -> str | None:
    # A genre is an object; the flat search shape may give a list of them instead.
    if isinstance(value, list):
        value = next((item for item in value if isinstance(item, Mapping)), None)
    return _text(_first(_obj(value), "name", *flat_keys))


def _bpm(value: Any) -> float | None:
    bpm = _number(value)
    if bpm is None or not 0 < bpm < 1000:
        return None
    return bpm


def _duration_ms(data: Mapping[str, Any]) -> int | None:
    length_ms = _number(data.get("length_ms"))
    if length_ms is not None and length_ms > 0:
        return int(length_ms)
    # beets-beatport4: older payloads only carry "length" as "m:ss".
    length = data.get("length")
    if isinstance(length, str):
        match = _LENGTH_RE.match(length)
        if match:
            hours, minutes, seconds = match.groups()
            total_s = int(hours or 0) * 3600 + int(minutes) * 60 + int(seconds)
            return total_s * 1000 or None
    return None


def _date(value: Any) -> date | None:
    if not isinstance(value, str):
        return None
    try:
        return date.fromisoformat(value.strip()[:10])
    except ValueError:
        return None


def _isrc(value: Any) -> str | None:
    if not isinstance(value, str):
        return None
    cleaned = value.replace("-", "").replace(" ", "").strip().upper()
    return cleaned if _ISRC_RE.fullmatch(cleaned) else None


def _is_url(value: Any) -> TypeGuard[str]:
    return isinstance(value, str) and value.startswith(("https://", "http://"))


# --------------------------------------------------------------------------------------
# Keys
# --------------------------------------------------------------------------------------


def map_key(value: Any) -> MusicalKey | None:
    """Beatport's key object -> ``MusicalKey``.

    ``camelot_number`` + ``camelot_letter`` win; ``name`` ("A Minor", "G♯ Minor") is the
    fallback. A bare key name string is accepted too.
    """
    if isinstance(value, str):
        return parse_key(value)
    key = _obj(value)
    number = _number(key.get("camelot_number"))
    letter = key.get("camelot_letter")
    if number is not None and number.is_integer() and isinstance(letter, str):
        camelot = from_camelot(int(number), letter.strip())
        if camelot is not None:
            return camelot
    name = key.get("name")
    return parse_key(name) if isinstance(name, str) else None


def beatport_key_name(value: str) -> str | None:
    """Any key spelling -> Beatport's ``key_name`` filter form ("Eb Minor", "F# Major")."""
    key = parse_key(value)
    if key is None:
        return None
    note = key.text.split(" ", 1)[0]
    return f"{note} {'Minor' if key.minor else 'Major'}"


# --------------------------------------------------------------------------------------
# Images
# --------------------------------------------------------------------------------------


def resize_image_url(dynamic_uri: str, size: int) -> str:
    """Fill a ``dynamic_uri``'s ``{w}`` and ``{h}`` with ``size``.

    ``str.replace`` rather than beets' ``str.format``, so a stray brace in a URL cannot
    break it.
    """
    return dynamic_uri.replace("{w}", str(size)).replace("{h}", str(size))


def _image_url(image: Mapping[str, Any], size: int) -> tuple[str, str] | None:
    """``(url to fetch, stable source url)`` for one image object, or None."""
    dynamic = image.get("dynamic_uri")
    original = image.get("uri")
    if size > 0 and _is_url(dynamic):
        return resize_image_url(dynamic, size), dynamic
    if _is_url(original):
        return original, original
    if _is_url(dynamic):
        return resize_image_url(dynamic, ORIGINAL_IMAGE_SIZE), dynamic
    return None


def artwork_ref(data: Mapping[str, Any], *, image_size: int) -> ArtworkRef | None:
    """The track's cover as an ``ArtworkRef`` whose ``url`` is already resized.

    Order: the release image (``dynamic_uri``, else ``uri``), then the track's own image.
    ``key`` is ``"img:<image id>"``; without an id, a hash of the source URL keeps it stable.
    """
    release = _obj(data.get("release"))
    release_image = dict(_obj(release.get("image")))
    if not release_image:
        # Flat search shape: release_image_uri / release_image_dynamic_uri.
        flat = {**data, **release}
        release_image = {
            "dynamic_uri": flat.get("release_image_dynamic_uri"),
            "uri": flat.get("release_image_uri"),
        }
    for image in (release_image, _obj(data.get("image"))):
        found = _image_url(image, image_size)
        if found is None:
            continue
        url, source = found
        image_id = _ident(image.get("id"))
        if image_id is None:
            image_id = "h" + hashlib.sha1(source.encode("utf-8")).hexdigest()[:16]
        return ArtworkRef(provider=PROVIDER_ID, key=f"img:{image_id}", url=url)
    return None


# --------------------------------------------------------------------------------------
# Tracks
# --------------------------------------------------------------------------------------


def web_url(slug: str | None, track_id: str) -> str | None:
    if not slug:
        return None
    return f"{SITE_URL}/track/{quote(slug, safe='-_.~')}/{track_id}"


def map_track(data: Any, *, image_size: int = 200) -> Track:
    """One Beatport track object (catalog, chart, Top 100 or search) -> ``Track``."""
    if not isinstance(data, Mapping):
        raise MappingError("track is not an object")
    track_id = _ident(_first(data, "id", "track_id"))
    if track_id is None:
        raise MappingError("track without a numeric id")
    title = _text(_first(data, "name", "track_name"))
    if title is None:
        raise MappingError(f"track {track_id} has no name")

    release = _obj(data.get("release"))
    label = _obj(data.get("label")) or _obj(release.get("label"))
    key = map_key(data.get("key"))
    if key is None and isinstance(data.get("key_name"), str):
        key = parse_key(data["key_name"])
    slug = _text(data.get("slug"), max_len=200)
    release_id = _ident(_first(release, "id", "release_id"))
    label_id = _ident(_first(label, "id", "label_id"))

    extras: dict[str, Any] = {}
    if slug:
        extras["slug"] = slug
    if release_id is not None:
        extras["release_id"] = int(release_id)
    if label_id is not None:
        extras["label_id"] = int(label_id)

    return Track(
        provider=PROVIDER_ID,
        key=track_id,
        title=title,
        artists=_names(data.get("artists")),
        mix=_text(data.get("mix_name")),  # "Original Mix" is kept: it tells edits apart
        remixers=_names(data.get("remixers")),
        album=_text(_first(release, "name", "release_name")) or _text(data.get("release_name")),
        label=_text(_first(label, "name", "label_name")) or _text(data.get("label_name")),
        genre=_genre_name(data.get("genre"), "genre_name") or _text(data.get("genre_name")),
        sub_genre=_genre_name(data.get("sub_genre"), "sub_genre_name"),
        bpm=_bpm(data.get("bpm")),
        key_camelot=key.camelot if key else None,
        key_text=key.text if key else None,
        duration_ms=_duration_ms(data),
        release_date=(
            _date(data.get("publish_date"))
            or _date(data.get("new_release_date"))
            or _date(release.get("publish_date"))
            or _date(release.get("new_release_date"))
        ),
        isrc=_isrc(data.get("isrc")),
        artwork=artwork_ref(data, image_size=image_size),
        web_url=web_url(slug, track_id),
        playable=False,
        extras=extras,
    )


def map_tracks(
    items: Iterable[Any], *, image_size: int = 200, log: logging.Logger | None = None
) -> list[Track]:
    """Map a list in order, skipping unreadable entries and repeated track ids."""
    tracks: list[Track] = []
    seen: set[str] = set()
    skipped = 0
    for item in items:
        try:
            track = map_track(item, image_size=image_size)
        except MappingError:
            skipped += 1
            continue
        if track.key in seen:
            continue
        seen.add(track.key)
        tracks.append(track)
    if skipped and log is not None:
        log.debug("skipped %d unreadable Beatport tracks", skipped)
    return tracks


# --------------------------------------------------------------------------------------
# Genres and charts
# --------------------------------------------------------------------------------------


@dataclass(frozen=True)
class GenreInfo:
    id: str
    name: str
    slug: str | None = None

    def to_json(self) -> dict[str, Any]:
        return {"id": self.id, "name": self.name, "slug": self.slug}

    @classmethod
    def from_json(cls, data: Any) -> GenreInfo | None:
        item = _obj(data)
        genre_id, name = _ident(item.get("id")), _text(item.get("name"))
        if genre_id is None or name is None:
            return None
        slug = item.get("slug")
        return cls(id=genre_id, name=name, slug=slug if isinstance(slug, str) and slug else None)


def parse_genres(items: Iterable[Any]) -> list[GenreInfo]:
    """Genre objects -> ``GenreInfo``, in order, skipping disabled, unreadable and repeated
    entries."""
    genres: list[GenreInfo] = []
    seen: set[str] = set()
    for item in items:
        if not isinstance(item, Mapping) or item.get("enabled") is False:
            continue
        genre = GenreInfo.from_json({**item, "slug": _text(item.get("slug"), max_len=200)})
        if genre is None or genre.id in seen:
            continue
        seen.add(genre.id)
        genres.append(genre)
    return genres


# Where a chart's curator may sit. Inferred, not verified: the v4 chart schema needs an
# account to read, so every candidate is optional.
_CURATOR_PATHS: tuple[tuple[str, ...], ...] = (
    ("curator", "name"),
    ("curator",),
    ("artist", "name"),
    ("person", "owner_name"),
    ("person", "name"),
    ("dj_name",),
    ("profile", "name"),
)


@dataclass(frozen=True)
class ChartInfo:
    id: str
    name: str
    curator: str | None = None
    track_count: int | None = None

    @property
    def title(self) -> str:
        """``"CHART NAME — CURATOR"``, or just the name when the curator is unknown."""
        if self.curator and self.curator.casefold() != self.name.casefold():
            return f"{self.name} — {self.curator}"
        return self.name


def _curator(chart: Mapping[str, Any]) -> str | None:
    for path in _CURATOR_PATHS:
        value: Any = chart
        for part in path:
            value = _obj(value).get(part)
        name = _text(value)
        if name:
            return name
    return None


def parse_chart(data: Any) -> ChartInfo:
    chart = _obj(data)
    chart_id = _ident(chart.get("id"))
    name = _text(chart.get("name"))
    if chart_id is None or name is None:
        raise MappingError("chart without an id or a name")
    count = _number(chart.get("track_count"))
    return ChartInfo(
        id=chart_id,
        name=name,
        curator=_curator(chart),
        track_count=int(count) if count is not None and count >= 0 else None,
    )
