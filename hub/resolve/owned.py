"""Strict, version-aware matching of other providers' tracks to owned library files.

The Engine DJ library provider keeps an ``OwnedIndex`` of its playable files (rebuilt on
every re-index) and answers ``match_owned(track)`` from it; the Local resolver asks it
when ``resolve.match_owned_files`` is on, inside GetTrack's budget, so lookups are dict
hits plus a few comparisons. Only the candidates' ISRC tags cost I/O, read lazily by the
caller (``isrc_of``) and cached there.

A file is the same recording as the wanted track only when all of these hold (the
scoring is ``hub.resolve.match``'s, with stricter acceptance):

- **Title**: the base titles (no mix, featuring credit or decoration) are equal after
  folding (``match._title_key``); candidates are looked up by it.
- **Artists**: the normalized artist sets are equal: every credit split on ``,`` ``&``
  ``x`` ``vs`` ``/`` and ``feat.``, featured artists from the title included, remixers
  (and names that only appear in the mix) left out. Fallback for libraries that store all
  artists as one unseparated string ("Keeno Fæ Vie Fae.Vie"): every wanted artist appears
  as a whole-word sequence in the file's artist text or its file name.
- **Version**: the mixes agree exactly (``match._compare_versions`` says "agree"). No mix
  means Original Mix; a Radio Edit is not an Extended Mix, a plain title is not an
  Extended Mix, a remix needs the same remixer.
- **Duration**: both known and within 3 s.
- Nothing ``match.score`` rejects (live, cover, sped up, ...).

ISRC first: when the wanted track has an ISRC and a candidate's tags carry the same one,
that candidate is preferred, and a missing wanted duration is then tolerated. Ambiguity
(more than one acceptable file, not settled by the ISRC) gives no match.
"""

from __future__ import annotations

import functools
import os
import re
from collections.abc import Awaitable, Callable, Iterable
from dataclasses import dataclass

from hub.core.models import Track
from hub.core.text import normalize_for_match, sanitize
from hub.providers.youtube.titles import split_artists
from hub.resolve.match import (
    Candidate,
    YtMatchSettings,
    _artist_key,
    _compare_versions,
    _fold,
    _title_key,
    _track_title_parts,
    _TrackInfo,
    normalize_isrc,
    score,
)

DURATION_TOLERANCE_S = 3.0
_FEAT_SPLIT_RE = re.compile(r"\s*[(\[]?\s*\b(?:feat|ft|featuring)\b\.?\s+", re.IGNORECASE)
_MIN_MIX_NAME = 3  # shorter artist keys are never treated as "named in the mix"

IsrcReader = Callable[[Track], Awaitable[str | None]]


@functools.cache
def _settings() -> YtMatchSettings:
    return YtMatchSettings(duration_tolerance_s=DURATION_TOLERANCE_S, allow_unknown_duration=True)


def _names(text: str) -> list[str]:
    """``"A & B feat. C"`` -> ``["A", "B", "C"]``."""
    out: list[str] = []
    for piece in _FEAT_SPLIT_RE.split(sanitize(text)):
        piece = piece.strip(" ()[]")
        if piece:
            out.extend(split_artists(piece) or [piece])
    return out


def _mix_compact(track: Track, mixes: Iterable[str]) -> str:
    return "".join(_fold(m).replace(" ", "") for m in [*mixes, *track.remixers] if m)


def credit_keys(track: Track) -> frozenset[str]:
    """The track's normalized artist set (see the module docstring)."""
    _base, mixes, featured = _track_title_parts(track)
    in_mix = _mix_compact(track, mixes)
    keys: set[str] = set()
    for credit in [*track.artists, *featured]:
        for name in _names(credit):
            key = _artist_key(name)
            if key and not (len(key) >= _MIN_MIX_NAME and key in in_mix):
                keys.add(key)
    return frozenset(keys)


def _words(text: str | None) -> list[str]:
    return normalize_for_match(text).split()


def _contains_words(haystack: list[str], needle: list[str]) -> bool:
    n = len(needle)
    return n > 0 and any(haystack[i : i + n] == needle for i in range(len(haystack) - n + 1))


@dataclass(frozen=True, slots=True)
class _Entry:
    track: Track
    info: _TrackInfo
    title_key: str
    credits: frozenset[str]
    artist_words: list[str]
    file_words: list[str]


def _entry(track: Track) -> _Entry | None:
    path = track.extras.get("path")
    if not track.playable or not isinstance(path, str) or not path:
        return None
    info = _TrackInfo.of(track)
    key = _title_key(info.base)
    if not key or not track.artists:
        return None
    stem = os.path.splitext(os.path.basename(path))[0]
    return _Entry(
        track=track,
        info=info,
        title_key=key,
        credits=credit_keys(track),
        artist_words=_words(" ".join(track.artists)),
        file_words=_words(stem),
    )


@dataclass(frozen=True, slots=True)
class OwnedMatch:
    track: Track | None
    reason: str  # why it matched, or why nothing did (for logs)
    by_isrc: bool = False


class OwnedIndex:
    """Owned files by folded base title. Immutable: rebuild it when the library changes."""

    def __init__(self, tracks: Iterable[Track]) -> None:
        self._by_title: dict[str, list[_Entry]] = {}
        count = 0
        for track in tracks:
            entry = _entry(track)
            if entry is None:
                continue
            self._by_title.setdefault(entry.title_key, []).append(entry)
            count += 1
        self._count = count

    def __len__(self) -> int:
        return self._count

    def candidates(self, want: Track) -> list[Track]:
        return [e.track for e in self._lookup(want)[1]]

    def _lookup(self, want: Track) -> tuple[_TrackInfo, list[_Entry]]:
        info = _TrackInfo.of(want)
        return info, list(self._by_title.get(_title_key(info.base), ()))

    async def match(self, want: Track, isrc_of: IsrcReader | None = None) -> OwnedMatch:
        if not want.title or not want.artists:
            return OwnedMatch(None, "no title or artist")
        info, entries = self._lookup(want)
        if not entries:
            return OwnedMatch(None, "no owned file with this title")
        want_isrc = normalize_isrc(want.isrc)
        want_credits = credit_keys(want)
        accepted: list[tuple[_Entry, bool]] = []
        reasons: list[str] = []
        for entry in entries:
            isrc_hit = False
            if want_isrc and isrc_of is not None:
                isrc_hit = normalize_isrc(await isrc_of(entry.track)) == want_isrc
            why = _verdict(want, info, want_credits, entry, isrc_hit=isrc_hit)
            if why is None:
                accepted.append((entry, isrc_hit))
            else:
                reasons.append(f"{entry.track.key}: {why}")
        if not accepted:
            return OwnedMatch(None, "; ".join(reasons[:3]) or "no match")
        by_isrc = [e for e, hit in accepted if hit]
        if len(by_isrc) == 1:
            return OwnedMatch(by_isrc[0].track, "ISRC, artist, title, version, length", True)
        if len(accepted) == 1 and not by_isrc:
            return OwnedMatch(accepted[0][0].track, "artist, title, version, length")
        keys = ", ".join(e.track.key for e, _ in accepted[:4])
        return OwnedMatch(None, f"ambiguous: {len(accepted)} owned files match ({keys})")


def _artists_agree(want: Track, want_credits: frozenset[str], entry: _Entry) -> bool:
    if want_credits and want_credits == entry.credits:
        return True
    # One unseparated artist string: every wanted artist as whole words in it (or in the
    # file name). Title, version and length are still checked in full by the caller.
    wanted = [_words(n) for credit in want.artists for n in _names(credit)]
    wanted = [w for w in wanted if w]
    if not wanted:
        return False
    return all(
        _contains_words(entry.artist_words, w) or _contains_words(entry.file_words, w)
        for w in wanted
    )


def _verdict(
    want: Track,
    info: _TrackInfo,
    want_credits: frozenset[str],
    entry: _Entry,
    *,
    isrc_hit: bool,
) -> str | None:
    """None when ``entry`` is the same recording as ``want``; else why not."""
    have = entry.track
    if _title_key(info.base) != entry.title_key:
        return "title differs"
    if not _artists_agree(want, want_credits, entry):
        return "artists differ"
    verdict, _value, why = _compare_versions(
        info.version, entry.info.version, info.words, entry.info.words
    )
    if verdict != "agree":
        return why
    want_s, have_s = info.seconds, entry.info.seconds
    if have_s is None or (want_s is None and not isrc_hit):
        return "length unknown"
    if want_s is not None and abs(want_s - have_s) > DURATION_TOLERANCE_S:
        return f"length differs by {abs(want_s - have_s):.0f} s"
    # Everything else match.score checks (live, cover, sped up, ...). The artists are
    # settled above, so the candidate carries the wanted ones.
    title = f"{have.title} ({have.mix})" if have.mix else have.title
    candidate = Candidate(
        video_id=have.key,
        title=title,
        artists=tuple(want.artists),
        album=have.album,
        duration_s=have_s,
        result_type="song",
    )
    scored = score(want, candidate, _settings())
    if scored.rejected:
        return scored.reasons[0] if scored.reasons else "rejected"
    return None
