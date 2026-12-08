"""Tag reading for the Local provider: mutagen across ID3 (MP3, AIFF, WAV), MP4 atoms (M4A)
and Vorbis comments (FLAC, OGG).

Everything here is synchronous and touches the disk, so callers run it in a worker thread
(``ctx.run_sync``), never on the event loop. ``read_tags`` raises ``TagReadError`` only
when the file itself cannot be parsed; a parsable file with odd or missing tags yields a
partial ``TagInfo``, because one bad frame must never cost the whole track its metadata.
"""

from __future__ import annotations

import base64
import binascii
import logging
import re
from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path
from typing import Any

import mutagen
from mutagen._vorbis import VCommentDict
from mutagen.flac import Picture
from mutagen.id3 import ID3
from mutagen.mp4 import MP4Tags

from hub.core.musickeys import normalize_key
from hub.core.text import sanitize

log = logging.getLogger(__name__)

MAX_TEXT_LEN = 256
MAX_TITLE_LEN = 512
FRONT_COVER = 3  # ID3 / FLAC picture type "Cover (front)"
MIN_YEAR, MAX_YEAR = 1000, 2999


class TagReadError(Exception):
    """The file could not be parsed: corrupt, truncated, unreadable or not audio at all.

    ``transient`` is True when the cause was an I/O error (a flaky network share, a file
    being written) rather than bad content, so a later scan should try again.
    """

    def __init__(self, message: str, *, transient: bool = False) -> None:
        super().__init__(message)
        self.transient = transient


@dataclass(slots=True)
class TagInfo:
    title: str | None = None  # without a trailing "(... Mix)", which goes to ``mix``
    artists: list[str] = field(default_factory=list)
    mix: str | None = None
    album: str | None = None
    genre: str | None = None
    label: str | None = None
    bpm: float | None = None
    key_camelot: str | None = None
    key_text: str | None = None
    isrc: str | None = None
    remixers: list[str] = field(default_factory=list)
    release_date: date | None = None  # only for a full date
    year: int | None = None
    track_no: int | None = None
    disc_no: int | None = None
    duration_ms: int | None = None
    has_artwork: bool = False


@dataclass(frozen=True, slots=True)
class FilenameInfo:
    """Best-effort metadata for files without usable tags."""

    title: str
    artists: list[str]
    track_no: int | None


# --------------------------------------------------------------------------------------
# Value parsers (pure; also used for filename-derived metadata)
# --------------------------------------------------------------------------------------

_SEMICOLON_RE = re.compile(r"\s*;\s*")
_SPACED_SLASH_RE = re.compile(r"\s+/\s+")
# A trailing "(Extended Mix)", "[Artist Remix]", "(VIP)" ... The keyword must end the
# bracket, so "(Deluxe Edition)" or "(Remixed)" are left alone.
_MIX_RE = re.compile(
    r"^(?P<title>.*?\S)\s*[(\[]"
    r"(?P<mix>[^()\[\]]*?\b(?:mix|edit|remix|vip|dub|rework|bootleg))\s*[)\]]\s*$",
    re.IGNORECASE,
)
_NUMBER_RE = re.compile(r"^\s*(\d{1,4}(?:[.,]\d+)?)")
_INT_RE = re.compile(r"^\s*(\d{1,4})")
_ISRC_RE = re.compile(r"^[A-Z]{2}[A-Z0-9]{3}\d{7}$")
_ISRC_STRIP_RE = re.compile(r"[\s\-_.]")
_DATE_RE = re.compile(r"^\s*(\d{4})(?:[-/.](\d{1,2})(?:[-/.](\d{1,2}))?)?")
# "01 - ", "01. ", "1) " or "01 " (a bare number only with a leading zero, so "50 Cent -
# In Da Club" and "808 State - Pacific" keep their artist).
_TRACKNO_PREFIX_RE = re.compile(r"^\s*(?:(\d{1,3})\s*(?:[.)]|\s-\s)|(0\d)\s)\s*(?=\S)")


def split_artists(values: Iterable[Any]) -> list[str]:
    """Clean an artist tag into a list.

    Multi-value tags (ID3v2.4 null-separated frames, repeated Vorbis fields) are taken as
    they are. A single value is split on ``;`` or on a slash with spaces around it
    (``"A / B"``), which are unambiguous; ``"AC/DC"``, ``"A & B"`` and ``"A, B"`` are not.
    """
    cleaned = [s for s in (sanitize(str(v), max_len=MAX_TEXT_LEN) for v in values) if s]
    if len(cleaned) == 1:
        parts = _SEMICOLON_RE.split(cleaned[0])
        if len(parts) < 2:
            parts = _SPACED_SLASH_RE.split(cleaned[0])
        cleaned = [p.strip() for p in parts if p.strip()]
    out: list[str] = []
    seen: set[str] = set()
    for value in cleaned:
        folded = value.casefold()
        if folded not in seen:
            seen.add(folded)
            out.append(value)
    return out


def split_title_mix(title: str) -> tuple[str, str | None]:
    """``"Strobe (Extended Mix)"`` -> ``("Strobe", "Extended Mix")``; no match -> no mix."""
    m = _MIX_RE.match(title)
    if m is None:
        return title, None
    mix = m.group("mix").strip()
    return m.group("title").strip(), mix or None


def parse_bpm(value: Any) -> float | None:
    """Tolerant BPM: ``128``, ``"128"``, ``"128.00"``, ``"128,5"``, ``"128 BPM"``."""
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, int | float):
        bpm = float(value)
    else:
        m = _NUMBER_RE.match(str(value))
        if m is None:
            return None
        bpm = float(m.group(1).replace(",", "."))
    if not 0 < bpm < 1000:
        return None
    return round(bpm, 2)


def parse_isrc(value: Any) -> str | None:
    """Upper-cased ISRC without separators, or None when it is not a valid ISRC."""
    if value is None:
        return None
    text = _ISRC_STRIP_RE.sub("", sanitize(str(value))).upper()
    return text if _ISRC_RE.match(text) else None


def parse_date(value: Any) -> tuple[date | None, int | None]:
    """``"2021-03-05..."`` -> (date, 2021); ``"2021"`` or ``"2021-03"`` -> (None, 2021)."""
    if value is None:
        return None, None
    m = _DATE_RE.match(str(value))
    if m is None:
        return None, None
    year = int(m.group(1))
    if not MIN_YEAR <= year <= MAX_YEAR:
        return None, None
    if m.group(2) and m.group(3):
        try:
            return date(year, int(m.group(2)), int(m.group(3))), year
        except ValueError:
            return None, year
    return None, year


def parse_number(value: Any) -> int | None:
    """Track or disc number from ``3``, ``"3/12"``, ``"03"`` or an MP4 ``(3, 12)`` pair."""
    if isinstance(value, tuple):
        value = value[0] if value else None
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, int):
        number = value
    else:
        m = _INT_RE.match(str(value))
        if m is None:
            return None
        number = int(m.group(1))
    return number if number > 0 else None


def metadata_from_filename(stem: str) -> FilenameInfo:
    """``"01 - Artist - Title (Extended Mix)"`` -> title, artists and track number.

    The mix stays in the title; callers run ``split_title_mix`` on whatever title wins.
    """
    text = sanitize(stem.replace("_", " "), max_len=MAX_TITLE_LEN)
    track_no: int | None = None
    m = _TRACKNO_PREFIX_RE.match(text)
    if m is not None:
        track_no = int(m.group(1) or m.group(2)) or None
        text = text[m.end() :]
    artists: list[str] = []
    artist, sep, rest = text.partition(" - ")
    if sep and artist.strip() and rest.strip():
        artists = split_artists([artist])
        text = rest
    title = text.strip() or sanitize(stem, max_len=MAX_TITLE_LEN) or stem
    return FilenameInfo(title=title, artists=artists, track_no=track_no)


# --------------------------------------------------------------------------------------
# Reading
# --------------------------------------------------------------------------------------

# Logical field -> raw values, filled per tag family. Values are strings except where a
# family stores numbers (MP4 tmpo, trkn and disk pairs).
_Raw = dict[str, list[Any]]


def _id3_raw(tags: ID3) -> tuple[_Raw, bool]:
    def frames(frame_id: str) -> list[Any]:
        values: list[Any] = []
        for frame in tags.getall(frame_id):
            values.extend(str(v) for v in getattr(frame, "text", None) or [])
        return values

    txxx: dict[str, list[str]] = {}
    for frame in tags.getall("TXXX"):
        txxx.setdefault(str(frame.desc).casefold(), []).extend(str(v) for v in frame.text)

    def user(*descs: str) -> list[Any]:
        return [v for d in descs for v in txxx.get(d.casefold(), [])]

    genres: list[Any] = []
    for frame in tags.getall("TCON"):
        genres.extend(frame.genres)  # resolves ID3v1 references such as "(13)"
    raw: _Raw = {
        "title": frames("TIT2"),
        "artist": frames("TPE1"),
        "album_artist": frames("TPE2"),
        "album": frames("TALB"),
        "genre": genres,
        "label": frames("TPUB") + user("LABEL", "PUBLISHER", "ORGANIZATION"),
        "bpm": frames("TBPM") + user("BPM"),
        "key": frames("TKEY") + user("INITIALKEY", "INITIAL KEY", "KEY"),
        "isrc": frames("TSRC") + user("ISRC"),
        "remixer": frames("TPE4") + user("REMIXER", "MIXARTIST"),
        "date": frames("TDRC") + frames("TDRL") + frames("TDOR") + user("DATE", "YEAR"),
        "track": frames("TRCK"),
        "disc": frames("TPOS"),
    }
    has_art = any(_apic_ok(frame) for frame in tags.getall("APIC"))
    return raw, has_art


def _apic_ok(frame: Any) -> bool:
    # A "-->" mime type means the frame holds a URL, not image data.
    return bool(getattr(frame, "data", None)) and getattr(frame, "mime", "") != "-->"


def _mp4_raw(tags: MP4Tags) -> tuple[_Raw, bool]:
    freeform: dict[str, list[str]] = {}
    for name, values in tags.items():
        if name.startswith("----:"):
            short = name.rsplit(":", 1)[-1].casefold()
            freeform.setdefault(short, []).extend(_decode_freeform(v) for v in values)

    def atom(name: str) -> list[Any]:
        return list(tags.get(name) or [])

    def free(*names: str) -> list[Any]:
        return [v for n in names for v in freeform.get(n.casefold(), [])]

    raw: _Raw = {
        "title": atom("\xa9nam"),
        "artist": atom("\xa9ART"),
        "album_artist": atom("aART"),
        "album": atom("\xa9alb"),
        "genre": atom("\xa9gen"),  # mutagen maps the numeric "gnre" atom onto this one
        "label": atom("\xa9pub") + free("LABEL", "PUBLISHER", "ORGANIZATION"),
        "bpm": free("BPM") + atom("tmpo"),  # tmpo is an integer; a free-form BPM may not be
        "key": free("initialkey", "INITIAL KEY", "KEY"),
        "isrc": free("ISRC"),
        "remixer": free("REMIXER", "MIXARTIST"),
        "date": atom("\xa9day"),
        "track": atom("trkn"),
        "disc": atom("disk"),
    }
    return raw, bool(tags.get("covr"))


def _decode_freeform(value: Any) -> str:
    if isinstance(value, bytes):
        return value.decode("utf-8", "replace")
    return str(value)


def _vorbis_raw(tags: VCommentDict) -> tuple[_Raw, bool]:
    def get(*names: str) -> list[Any]:
        return [v for n in names for v in tags.get(n) or []]

    raw: _Raw = {
        "title": get("TITLE"),
        "artist": get("ARTIST") or get("ARTISTS"),
        "album_artist": get("ALBUMARTIST", "ALBUM ARTIST"),
        "album": get("ALBUM"),
        "genre": get("GENRE"),
        "label": get("LABEL", "ORGANIZATION", "PUBLISHER"),
        "bpm": get("BPM"),
        "key": get("INITIALKEY", "INITIAL KEY", "KEY"),
        "isrc": get("ISRC"),
        "remixer": get("REMIXER", "MIXARTIST"),
        "date": get("DATE", "YEAR", "ORIGINALDATE"),
        "track": get("TRACKNUMBER", "TRACK"),
        "disc": get("DISCNUMBER", "DISC"),
    }
    has_art = bool(tags.get("METADATA_BLOCK_PICTURE") or tags.get("COVERART"))
    return raw, has_art


def _first_text(values: Sequence[Any], max_len: int = MAX_TEXT_LEN) -> str | None:
    for value in values:
        text = sanitize(str(value), max_len=max_len)
        if text:
            return text
    return None


def _first(values: Sequence[Any], parse: Callable[[Any], Any]) -> Any:
    for value in values:
        try:
            parsed = parse(value)
        except (TypeError, ValueError):
            continue
        if parsed is not None:
            return parsed
    return None


def _first_key(values: Sequence[Any]) -> tuple[str | None, str | None]:
    for value in values:
        camelot, text = normalize_key(sanitize(str(value)))
        if camelot is not None:
            return camelot, text
    return None, None


def _first_date(values: Sequence[Any]) -> tuple[date | None, int | None]:
    year_only: int | None = None
    for value in values:
        full, year = parse_date(value)
        if full is not None:
            return full, year
        if year_only is None:
            year_only = year
    return None, year_only


def _fill(info: TagInfo, raw: _Raw) -> None:
    title = _first_text(raw["title"], MAX_TITLE_LEN)
    if title:
        info.title, info.mix = split_title_mix(title)
    info.artists = split_artists(raw["artist"]) or split_artists(raw["album_artist"])
    info.album = _first_text(raw["album"])
    info.genre = _first_text(raw["genre"])
    info.label = _first_text(raw["label"])
    info.bpm = _first(raw["bpm"], parse_bpm)
    info.key_camelot, info.key_text = _first_key(raw["key"])
    info.isrc = _first(raw["isrc"], parse_isrc)
    info.remixers = split_artists(raw["remixer"])
    info.release_date, info.year = _first_date(raw["date"])
    info.track_no = _first(raw["track"], parse_number)
    info.disc_no = _first(raw["disc"], parse_number)


def _open(path: Path) -> Any:
    try:
        audio = mutagen.File(path)
    except Exception as exc:  # mutagen raises many exception types on corrupt input
        transient = isinstance(exc, OSError) or isinstance(exc.__context__, OSError)
        raise TagReadError(f"{type(exc).__name__}: {exc}", transient=transient) from exc
    if audio is None:
        raise TagReadError("not a recognised audio file")
    return audio


def read_tags(path: Path) -> TagInfo:
    """Read the tags of one audio file. Raises ``TagReadError`` if it cannot be parsed."""
    audio = _open(path)
    info = TagInfo()
    length = getattr(getattr(audio, "info", None), "length", None)
    if isinstance(length, int | float) and length > 0:
        info.duration_ms = round(length * 1000)
    tags = audio.tags
    raw: _Raw | None = None
    has_art = False
    try:
        info.has_artwork = bool(getattr(audio, "pictures", None))  # FLAC picture blocks
        if isinstance(tags, ID3):  # MP3, and the ID3 chunks of AIFF and WAV
            raw, has_art = _id3_raw(tags)
        elif isinstance(tags, MP4Tags):
            raw, has_art = _mp4_raw(tags)
        elif isinstance(tags, VCommentDict):  # FLAC, OGG Vorbis / Opus / FLAC
            raw, has_art = _vorbis_raw(tags)
        info.has_artwork = info.has_artwork or has_art
        if raw is not None:
            _fill(info, raw)
    except Exception:
        # Odd frames in an otherwise playable file: keep what was read (at least the
        # duration) instead of treating the file as corrupt.
        log.warning("could not interpret the tags of %s", path, exc_info=True)
    return info


def _picture_from_b64(value: Any) -> tuple[int, bytes] | None:
    try:
        picture = Picture(base64.b64decode(str(value)))
    except (binascii.Error, ValueError, TypeError, mutagen.MutagenError):
        return None
    return picture.type, picture.data


def read_artwork(path: Path) -> bytes | None:
    """Embedded cover art (ID3 APIC, MP4 covr, FLAC pictures, Vorbis
    METADATA_BLOCK_PICTURE / COVERART). Prefers the front cover, then the largest image.
    None when there is none or the file cannot be parsed."""
    try:
        audio = _open(path)
    except TagReadError:
        return None
    candidates: list[tuple[int, bytes]] = []  # (picture type, -1 when unknown; data)
    tags = audio.tags
    try:
        if isinstance(tags, ID3):
            candidates += [(f.type, bytes(f.data)) for f in tags.getall("APIC") if _apic_ok(f)]
        elif isinstance(tags, MP4Tags):
            candidates += [(-1, bytes(c)) for c in tags.get("covr") or []]
        elif isinstance(tags, VCommentDict):
            for value in tags.get("METADATA_BLOCK_PICTURE") or []:
                picture = _picture_from_b64(value)
                if picture is not None:
                    candidates.append(picture)
            for value in tags.get("COVERART") or []:
                try:
                    candidates.append((-1, base64.b64decode(str(value))))
                except (binascii.Error, ValueError):
                    continue
        candidates += [(p.type, p.data) for p in getattr(audio, "pictures", None) or []]
    except Exception:
        log.warning("could not read the artwork of %s", path, exc_info=True)
    candidates = [(kind, data) for kind, data in candidates if data]
    if not candidates:
        return None
    front = [c for c in candidates if c[0] == FRONT_COVER]
    return max(front or candidates, key=lambda c: len(c[1]))[1]
