"""Readable names for the audio cache's files, safe on Windows and Linux.

``<data_dir>/audio/<source>/<Artist(s)> - <Title> (<Mix>) [<source id>].<ext>``, for
example ``beatport/K Motionz, Emily Makis - High Note (Extended Mix) [12345678].m4a``.

- ``<source>`` is the service the audio came from, the provider of the ref it is stored
  under: ``youtube``, ``beatport``, else ``other``.
- The artists, title and mix are the source's own metadata (never a display tag). A mix
  the title already names is not repeated.
- Characters Windows refuses (``<>:"/\\|?*`` and control characters) become ``_``,
  whitespace is collapsed, trailing dots and spaces go, and a reserved device name (CON,
  NUL, COM1, ...) gets a ``_`` in front. The name is cut to ``MAX_NAME_CHARS`` characters
  and ``MAX_NAME_BYTES`` UTF-8 bytes (Linux allows 255 bytes per name) with the
  ``[<source id>].<ext>`` end always kept.

Names are for people browsing the folder: the cache finds files through the database
(track ref, content hash), so a rename is harmless.
"""

from __future__ import annotations

import re
import unicodedata
from collections.abc import Sequence

from hub.core.text import normalize_for_match

SOURCE_FOLDERS = ("youtube", "beatport", "other")
MAX_NAME_CHARS = 150
MAX_NAME_BYTES = 240
MAX_ID_CHARS = 64

_FORBIDDEN_RE = re.compile(r'[<>:"/\\|?*\x00-\x1f\x7f]')
_SPACE_RE = re.compile(r"\s+")
_RESERVED = frozenset(
    {"CON", "PRN", "AUX", "NUL"}
    | {f"COM{n}" for n in range(1, 10)}
    | {f"LPT{n}" for n in range(1, 10)}
    | {"COM¹", "COM²", "COM³", "LPT¹", "LPT²", "LPT³", "CONIN$", "CONOUT$"}
)


def source_folder(track_ref: str) -> str:
    """``youtube`` or ``beatport`` for refs of those providers, else ``other``."""
    provider = track_ref.partition(":")[0]
    return provider if provider in ("youtube", "beatport") else "other"


def source_id(track_ref: str) -> str:
    """The provider's own id of the ref (a video id, a Beatport track id), made safe."""
    return clean(track_ref.partition(":")[2], max_chars=MAX_ID_CHARS) or "unknown"


def clean(text: str | None, *, max_chars: int | None = None) -> str:
    """``text`` as a safe piece of a file name (may be empty)."""
    if not text:
        return ""
    value = unicodedata.normalize("NFC", text)
    value = _FORBIDDEN_RE.sub("_", value)
    value = _SPACE_RE.sub(" ", value).strip()
    if max_chars is not None:
        value = value[:max_chars].rstrip()
    return value.rstrip(". ").lstrip()


def describe(artists: Sequence[str], title: str | None, mix: str | None) -> str:
    """``Artist A, Artist B - Title (Mix)`` from the source's metadata."""
    names = ", ".join(a for a in (clean(x) for x in artists) if a)
    head = clean(title)
    version = clean(mix)
    if version and normalize_for_match(version) not in normalize_for_match(head):
        head = f"{head} ({version})" if head else version
    if names and head:
        return f"{names} - {head}"
    return names or head


def file_name(
    artists: Sequence[str],
    title: str | None,
    mix: str | None,
    track_ref: str,
    ext: str,
    *,
    tag: str | None = None,
) -> str:
    """The cache file name for audio of ``track_ref`` (see the module docstring). ``tag``
    (`` ~<tag>`` after the id) tells apart a second file whose name is taken already
    (different audio stored for the same ref)."""
    end = f"[{source_id(track_ref)}]{f' ~{clean(tag)}' if tag else ''}.{ext}"
    text = describe(artists, title, mix)
    return fit(text, end)


def fit(text: str, end: str) -> str:
    """``"<text> <end>"`` within the length caps, cutting ``text`` (never ``end``)."""
    if not text:
        return _unreserved(end)
    room_chars = MAX_NAME_CHARS - len(end) - 1
    room_bytes = MAX_NAME_BYTES - len(end.encode("utf-8")) - 1
    cut = text[: max(0, room_chars)]
    while cut and len(cut.encode("utf-8")) > room_bytes:
        cut = cut[:-1]
    cut = cut.rstrip(". ")
    name = f"{cut} {end}" if cut else end
    return _unreserved(name)


def _unreserved(name: str) -> str:
    stem = name.split(".", 1)[0].strip().upper()
    return f"_{name}" if stem in _RESERVED else name
