"""Display rules: how one normalized Track becomes one row on the Live 4.

Pure functions, no I/O. ``track_view`` applies every rule the edge must not know about:
the mix folded into the title, the provider tag ("[YT] ") in the configured field (the
comment by default), where the audio comes from once it is known (" ← YT" appended to the
comment), the key in the configured notation (and as Engine's key index), sub-genres,
years, lengths, ratings and dates added. Every string goes through ``sanitize``, so a bad
tag or provider field never breaks a list response.

``sort_tracks`` orders rows for GetTracks' ``sort`` specs by the same display values, so a
sort by title ignores the provider tag and a sort by key follows the Camelot wheel.
"""

from __future__ import annotations

import hashlib
import math
import re
from collections.abc import Callable, Sequence
from datetime import UTC, datetime
from typing import Any

from hub.config import DisplayConfig
from hub.core.engine_values import key_index, rating_value
from hub.core.models import ArtworkRef, SortFieldName, SortSpec, Track, TrackView
from hub.core.musickeys import KeyFormat, MusicalKey, parse_key
from hub.core.text import join_artists, normalize_query, sanitize, strip_accents

DEFAULT_TAG_FORMAT = "[{tag}] "
DEFAULT_SOURCE_FORMAT = " ← {source}"
# Where a track's audio comes from, by the resolver that acquired it or matched it to an
# owned file (``TrackSources``). Other resolvers show their own id.
SOURCE_LABELS: dict[str, str] = {
    "ytdlp": "YT",
    "ytmatch": "YT",
    "beatportdl": "BP",
    "local": "local",
    "command": "cmd",
}
MIN_YEAR = 1000
MAX_YEAR = 9999
# Dates outside this range are junk (a zero mtime, a date in milliseconds, ...).
_MIN_DATE = datetime(1980, 1, 1, tzinfo=UTC)
_MAX_DATE = datetime(2200, 1, 1, tzinfo=UTC)
# "<track wire id>-<image digest>" or "...-<thumbnail version>"; see artwork_id().
ARTWORK_ID_RE = re.compile(r"([1-9][0-9]{0,18})-([0-9a-f]{12})(?:-([0-9a-f]{1,16}))?", re.ASCII)

_WORD_RE = re.compile(r"\w+")


def _words(text: str) -> list[str]:
    return _WORD_RE.findall(normalize_query(text))


def _contains_words(haystack: str, needle: str) -> bool:
    """True when the words of ``needle`` appear consecutively in ``haystack``, ignoring
    case, accents and punctuation ("VIP" is not in "Viper", "Club Edit" is in
    "Strobe - club edit")."""
    want = _words(needle)
    have = _words(haystack)
    if not want:
        return True
    n = len(want)
    return any(have[i : i + n] == want for i in range(len(have) - n + 1))


def display_title(track: Track) -> str:
    """The title with `` (<mix>)`` appended, unless the title already names the mix."""
    title = sanitize(track.title)
    mix = sanitize(track.mix)
    if mix and not _contains_words(title, mix):
        return sanitize(f"{title} ({mix})")
    return title


def display_genre(track: Track) -> str | None:
    """``"Genre / Sub"`` when both are set and distinct, else whichever is set."""
    genre = sanitize(track.genre)
    sub = sanitize(track.sub_genre)
    if genre and sub and normalize_query(genre) != normalize_query(sub):
        return f"{genre} / {sub}"
    return genre or sub or None


def parsed_key(track: Track) -> MusicalKey | None:
    return parse_key(track.key_camelot) or parse_key(track.key_text)


def display_key(track: Track, key_format: KeyFormat) -> str | None:
    key = parsed_key(track)
    return key.format(key_format) if key is not None else None


def display_key_index(track: Track) -> int | None:
    """Engine's key index (0 = 8B, 1 = 8A, ... 23 = 7A), or None when unknown."""
    key = parsed_key(track)
    return key_index(key) if key is not None else None


def display_rating(track: Track) -> int | None:
    """``extras["rating"]`` on Engine's 0..100 scale (20 per star), when a provider has
    one; None otherwise."""
    return rating_value(track.extras.get("rating"))


def _as_datetime(value: Any) -> datetime | None:
    when: datetime | None = None
    if isinstance(value, datetime):
        when = value if value.tzinfo is not None else value.replace(tzinfo=UTC)
    elif isinstance(value, int | float) and not isinstance(value, bool):
        if math.isfinite(value):
            try:
                when = datetime.fromtimestamp(value, UTC)
            except (OverflowError, OSError, ValueError):
                return None
    elif isinstance(value, str) and value.strip():
        text = value.strip()
        if text.endswith(("Z", "z")):
            text = text[:-1] + "+00:00"
        try:
            parsed = datetime.fromisoformat(text)
        except ValueError:
            return None
        when = parsed if parsed.tzinfo is not None else parsed.replace(tzinfo=UTC)
    if when is None or not _MIN_DATE <= when < _MAX_DATE:
        return None
    return when.astimezone(UTC)


def artwork_digest(ref: ArtworkRef) -> str:
    """12 hex characters naming a source image: its provider, key and URL."""
    blob = "\x00".join((ref.provider, ref.key, ref.url or ""))
    return hashlib.sha256(blob.encode("utf-8", "surrogatepass")).hexdigest()[:12]


def artwork_id(wire_id: str, ref: ArtworkRef, version: str | None) -> str:
    """A row's artwork handle: ``"<wire id>-<digest>"`` while its thumbnail is not made
    yet, ``"<wire id>-<digest>-<version>"`` once it is. A new image (another ref) or a
    remade thumbnail gives a new id, so an edge can cache thumbnails by id for good."""
    base = f"{wire_id}-{artwork_digest(ref)}"
    return f"{base}-{version}" if version else base


def parse_artwork_id(value: str) -> tuple[str, str, str | None] | None:
    """``(track wire id, image digest, thumbnail version or None)``, or None."""
    match = ARTWORK_ID_RE.fullmatch(value) if isinstance(value, str) else None
    if match is None:
        return None
    return match.group(1), match.group(2), match.group(3)


def display_date_added(track: Track) -> datetime | None:
    """When the track entered the user's library: ``extras["date_added"]`` (a datetime,
    ISO 8601 text or epoch seconds) when a provider reports it, else the file's
    modification time (``extras["mtime_ns"]``, set for owned files); None otherwise."""
    when = _as_datetime(track.extras.get("date_added"))
    if when is not None:
        return when
    mtime_ns = track.extras.get("mtime_ns")
    if isinstance(mtime_ns, int) and not isinstance(mtime_ns, bool) and mtime_ns > 0:
        return _as_datetime(mtime_ns / 1e9)
    return None


def display_bpm(track: Track) -> float | None:
    bpm = track.bpm
    if bpm is None or not math.isfinite(bpm) or bpm <= 0:
        return None
    return float(bpm)


def display_length(track: Track) -> int | None:
    """Whole seconds, or None when unknown (a 0 would show as 0:00)."""
    ms = track.duration_ms
    if ms is None or ms <= 0:
        return None
    seconds = round(ms / 1000)
    return seconds if seconds > 0 else None


def _year_value(value: Any) -> int | None:
    if isinstance(value, bool):
        return None
    if isinstance(value, int):
        year = value
    elif isinstance(value, str) and value.strip().isascii() and value.strip().isdigit():
        year = int(value.strip())
    else:
        return None
    return year if MIN_YEAR <= year <= MAX_YEAR else None


def display_year(track: Track) -> int | None:
    if track.release_date is not None:
        year = _year_value(track.release_date.year)
        if year is not None:
            return year
    return _year_value(track.extras.get("year"))


def format_tag(tag: str | None, tag_format: str) -> str:
    """The rendered tag ("[YT] "), or "" when there is no tag. A malformed
    ``display.tag_format`` falls back to the default instead of failing the list."""
    clean = sanitize(tag)
    if not clean:
        return ""
    try:
        return str(tag_format.format(tag=clean))
    except (KeyError, IndexError, ValueError, AttributeError, TypeError):
        return DEFAULT_TAG_FORMAT.format(tag=clean)


def source_label(resolver_id: str | None) -> str | None:
    """The short label of the resolver a track's audio came from ("ytmatch" -> "YT"), or
    None when it is unknown."""
    clean = sanitize(resolver_id)
    if not clean:
        return None
    return SOURCE_LABELS.get(clean, clean)


def format_source(resolver_id: str | None, source_format: str) -> str:
    """The rendered source (" ← YT"), or "" when it is unknown or ``display.source_format``
    is empty. A malformed format falls back to the default."""
    label = source_label(resolver_id)
    if not label or not source_format:
        return ""
    try:
        return str(source_format.format(source=label))
    except (KeyError, IndexError, ValueError, AttributeError, TypeError):
        return DEFAULT_SOURCE_FORMAT.format(source=label)


def display_comment(tag: str | None, source: str | None, config: DisplayConfig) -> str | None:
    """The comment column: the provider tag when ``tag_field`` is "comment", then where the
    audio comes from when it is known ("[SP] ← YT"); None when both are empty."""
    text = format_tag(tag, config.tag_format) if config.tag_field == "comment" else ""
    text += format_source(source, config.source_format)
    return sanitize(text) or None


def track_view(
    track: Track,
    wire_id: str,
    *,
    config: DisplayConfig,
    tag: str | None,
    artwork: bytes | None,
    artwork_version: str | None = None,
    artwork_missing: bool = False,
    source: str | None = None,
) -> TrackView:
    """One row exactly as Engine should show it. ``tag`` is the provider's short tag
    (``ProviderRegistry.tag``; None for Local); ``artwork`` the thumbnail, if any.
    ``artwork_version`` is the cached thumbnail's version (``ArtworkService.versions``),
    ``artwork_missing`` that the cover is known to be unusable (the row then has no
    artwork id). ``source`` is the resolver the audio came from (``TrackSources``), shown
    in the comment as its label."""
    title = display_title(track)
    artist = join_artists(track.artists)
    prefix = format_tag(tag, config.tag_format)
    if prefix:
        if config.tag_field == "title":
            title = sanitize(prefix + title)
        elif config.tag_field == "artist":
            artist = sanitize(prefix + artist)
    comment = display_comment(tag, source, config)
    key = parsed_key(track)
    return TrackView(
        wire_id=wire_id,
        ref=track.ref,
        title=title,
        artist=artist or None,
        album=sanitize(track.album) or None,
        genre=display_genre(track),
        label=sanitize(track.label) or None,
        comment=comment,
        remixer=join_artists(track.remixers) or None,
        key=key.format(config.key_format) if key is not None else None,
        bpm=display_bpm(track),
        length_seconds=display_length(track),
        year=display_year(track),
        rating=display_rating(track),
        date_added=display_date_added(track),
        artwork=artwork or None,
        key_index=key_index(key) if key is not None else None,
        artwork_id=(
            None
            if track.artwork is None or artwork_missing
            else artwork_id(wire_id, track.artwork, artwork_version)
        ),
    )


# --------------------------------------------------------------------------------------
# Sorting
# --------------------------------------------------------------------------------------


def _fold(text: str | None) -> str | None:
    clean = sanitize(text)
    return strip_accents(clean).casefold() if clean else None


def _key_order(track: Track) -> tuple[int, int] | None:
    key = parsed_key(track)
    return None if key is None else (key.number, 0 if key.minor else 1)  # 1A, 1B, 2A, ...


def _no_value(_track: Track) -> None:
    return None


_SORT_VALUES: dict[SortFieldName, Callable[[Track], Any]] = {
    "title": lambda t: _fold(display_title(t)),
    "artist": lambda t: _fold(join_artists(t.artists)),
    "album": lambda t: _fold(t.album),
    "genre": lambda t: _fold(display_genre(t)),
    "label": lambda t: _fold(t.label),
    "bpm": display_bpm,
    "length": lambda t: t.duration_ms if t.duration_ms and t.duration_ms > 0 else None,
    "key": _key_order,
    "year": display_year,
    "rating": display_rating,
    # The comment holds only the provider tag and the audio source, which the core knows
    # (sort_tracks' ``comment``); without it the order stays as listed. DATE_ADDED is the
    # order every SC LIVE 4 search asks for, and only owned files have a date: sorting by
    # it would bury the ranking (relevance, provider priority) under file dates, so the
    # order stays as listed.
    "comment": _no_value,
    "date_added": _no_value,
}


def sort_tracks(
    tracks: Sequence[Track],
    specs: Sequence[SortSpec],
    *,
    comment: Callable[[Track], str | None] | None = None,
) -> list[Track]:
    """Stable multi-key sort; the first spec is the primary key. Rows without a value
    for a field always come last, in either direction. ``playlist_order`` is the order
    the list came in. ``comment(track)`` is the row's comment column (``display_comment``),
    so a sort by comment groups rows by provider tag and audio source."""
    items: list[tuple[int, Track]] = list(enumerate(tracks))
    for spec in reversed(specs):
        if spec.field == "playlist_order":
            values: list[Any] = [position for position, _ in items]
        elif spec.field == "comment" and comment is not None:
            values = [_fold(comment(track)) for _, track in items]
        else:
            getter = _SORT_VALUES.get(spec.field, _no_value)
            values = [getter(track) for _, track in items]
        if spec.descending:
            # reverse=True keeps equal keys in order; (0,) sorts after every (1, v).
            keys = [(0,) if v is None else (1, v) for v in values]
        else:
            keys = [(1,) if v is None else (0, v) for v in values]
        order = sorted(range(len(items)), key=keys.__getitem__, reverse=spec.descending)
        items = [items[i] for i in order]
    return [track for _, track in items]
