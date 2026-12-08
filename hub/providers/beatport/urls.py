"""Beatport links ``hub get`` takes: what a www.beatport.com URL names.

- ``/chart/<slug>/<id>``, ``/release/<slug>/<id>``, ``/track/<slug>/<id>``, as the site
  links them, with or without a language prefix (``/de/chart/...``);
- playlists: ``/library/playlists/<id>`` (your own), ``/playlists/share/<id>`` and
  ``/playlist/<slug>/<id>`` (a shared one).

Pure parsing, no network: ``parse_beatport_url`` answers None for anything else.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Literal
from urllib.parse import urlsplit

LinkKind = Literal["chart", "release", "track", "playlist"]

_HOSTS = frozenset({"beatport.com", "www.beatport.com"})
_LANG_RE = re.compile(r"^[a-z]{2}(?:-[a-z]{2})?$")
_ID_RE = re.compile(r"^[0-9]{1,15}$")
_ITEM_KINDS: dict[str, LinkKind] = {"chart": "chart", "release": "release", "track": "track"}


@dataclass(frozen=True)
class BeatportLink:
    kind: LinkKind
    id: str

    @property
    def key(self) -> str:
        """The list's key in ``SourceList.key``: ``"chart:906807"``."""
        return f"{self.kind}:{self.id}"


def parse_beatport_url(url: str) -> BeatportLink | None:
    """The chart, release, track or playlist a Beatport URL names; None otherwise."""
    text = url.strip()
    if "://" not in text:
        text = "https://" + text
    try:
        parts = urlsplit(text)
        host = (parts.hostname or "").lower()
    except ValueError:
        return None
    if parts.scheme not in ("http", "https") or host not in _HOSTS:
        return None
    segments = [s for s in parts.path.split("/") if s]
    if segments and _LANG_RE.fullmatch(segments[0]) and len(segments) > 1:
        segments = segments[1:]
    if not segments:
        return None
    head = segments[0].lower()
    kind = _ITEM_KINDS.get(head)
    if kind is not None and len(segments) >= 2:
        # /chart/<slug>/<id>; tolerate a missing slug (/chart/<id>).
        candidate = segments[2] if len(segments) >= 3 else segments[1]
        return BeatportLink(kind, candidate) if _ID_RE.fullmatch(candidate) else None
    if head == "library" and len(segments) >= 3 and segments[1].lower() == "playlists":
        return BeatportLink("playlist", segments[2]) if _ID_RE.fullmatch(segments[2]) else None
    if head in ("playlists", "playlist") and len(segments) >= 2:
        # /playlists/share/<id>, /playlists/<id>, /playlist/<slug>/<id>
        candidate = segments[-1]
        return BeatportLink("playlist", candidate) if _ID_RE.fullmatch(candidate) else None
    return None
