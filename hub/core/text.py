"""Text hygiene shared by the core, the providers and the edge.

Engine needs valid UTF-8 in every protobuf string, and one bad tag or provider field must
never break a whole list response, so every external string goes through ``sanitize()``
before it reaches a wire message.
"""

from __future__ import annotations

import re
import unicodedata

_CONTROL_RE = re.compile(r"[\x00-\x1f\x7f-\x9f]")  # exactly Unicode category Cc
_SPACE_RE = re.compile(r"\s+")
_PUNCT_RE = re.compile(r"[^\w\s]|_")
_FEAT_BRACKET_RE = re.compile(r"[(\[]\s*(?:feat|ft|featuring)\b\.?[^)\]]*[)\]]", re.IGNORECASE)
_FEAT_TAIL_RE = re.compile(r"\s(?:feat|ft|featuring)\b\.?\s.*$", re.IGNORECASE)


def sanitize(value: str | None, *, max_len: int | None = None) -> str:
    """Return ``value`` as clean, valid UTF-8 text.

    Lone surrogates become U+FFFD, control characters become spaces, the result is NFC
    and whitespace runs collapse to one space. ``None`` becomes ``""``.
    """
    if not value:
        return ""
    text = value
    try:
        text.encode("utf-8")
    except UnicodeEncodeError:
        # Lone surrogates cannot be encoded. A UTF-16 round trip with surrogatepass joins
        # valid pairs and turns lone halves into U+FFFD.
        text = text.encode("utf-16", "surrogatepass").decode("utf-16", "replace")
    if not (text.isascii() and text.isprintable()):
        text = _CONTROL_RE.sub(" ", text)
        text = unicodedata.normalize("NFC", text)
    text = _SPACE_RE.sub(" ", text).strip()
    if max_len is not None and len(text) > max_len:
        text = text[:max_len].rstrip()
    return text


def sanitize_bytes(raw: bytes, *, max_len: int | None = None) -> str:
    """Decode bytes of unknown quality: invalid UTF-8 sequences become U+FFFD."""
    return sanitize(raw.decode("utf-8", "replace"), max_len=max_len)


def strip_accents(text: str) -> str:
    decomposed = unicodedata.normalize("NFKD", text)
    stripped = "".join(ch for ch in decomposed if not unicodedata.combining(ch))
    return unicodedata.normalize("NFC", stripped)


def normalize_query(text: str | None) -> str:
    """Fold case, whitespace and accents: ``"  Beyoncé   HALO "`` -> ``"beyonce halo"``.

    Used for search cache keys and Search History identity.
    """
    return _SPACE_RE.sub(" ", strip_accents(sanitize(text)).casefold()).strip()


def normalize_for_match(text: str | None) -> str:
    """Aggressive folding for dedupe: also drops punctuation and featuring credits.

    ``"Title (feat. Someone)"`` and ``"title"`` normalize to the same string.
    """
    folded = sanitize(text)
    folded = _FEAT_BRACKET_RE.sub(" ", folded)
    folded = _FEAT_TAIL_RE.sub(" ", folded)
    folded = normalize_query(folded)
    folded = _PUNCT_RE.sub(" ", folded)
    return _SPACE_RE.sub(" ", folded).strip()


def join_artists(artists: list[str] | tuple[str, ...]) -> str:
    """Display form of an artist list: ``["A", "B"]`` -> ``"A, B"``."""
    return ", ".join(a for a in (sanitize(x) for x in artists) if a)
