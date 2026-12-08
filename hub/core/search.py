"""Federated search from the Live 4's search box.

1. Normalize the query (case, whitespace, accents) and check the merged-results cache
   (namespace ``"search:merged"``). A usable hit answers immediately (a stale one also
   starts a background refresh).
2. Call every SEARCH-capable, available provider concurrently through
   ``ProviderRegistry.search``, each with its own budget inside the overall deadline
   (``search.deadline_ms``, default 2.5 s).
3. At the deadline, merge what arrived (``merge_results``): playable (owned) tracks
   first, then relevance (every query word in the artists and title, some, none), and
   within that the providers take turns, each in its own ranking (its result order is
   its match score), in provider priority order. One provider places at most
   ``search.max_per_provider`` rows before the others' rows, so a provider with many
   loose matches cannot push out another's exact ones.
4. Dedupe within each provider by ISRC and mix name (Beatport gives the Extended Mix and
   the Original Mix of a recording one ISRC: they stay separate rows), else by normalized
   artist and title (``normalize_for_match``, with mix folded in and "original mix"
   ignored) with durations within ``dedupe_duration_tolerance_ms``. Copies from different providers
   stay rows of their own (each with its own provider tag) unless
   ``search.cross_provider_dedupe`` is on. The kept track gets empty fields (bpm, key,
   genre, label, isrc, artwork, ...) filled from its duplicates.
5. Return exactly one merged list (the edge sends it as one SearchTracks response).
6. Late providers keep running in the background (up to ``late_result_timeout_s``). When
   one lands, the merged list is recomputed, the Search History entry and the merged
   cache are updated, the new tracks go into the catalog, and listeners are notified so
   the core can announce the change (EventStream push mode).

Every result track is recorded in the catalog with context ``"search:<query_norm>"``,
and the query in Search History (with coalescing of typed-out prefixes) once it has
settled: players search on every keystroke, so a query is recorded only when no newer
search came for ``search.history_settle_ms``, or when ``flush_history()`` is called (a
track was loaded or opened). History listeners hear about every record.

Engine's filters (category entries, Match) never reach the providers: the query is
always searched unfiltered, and the filters apply to that merged list. A category opened
under the results is then answered from the merged cache at once, agrees with the
GetSearchFilters lists built from the same entry, and Search History keeps the whole
result, never a filtered subset.

A provider prefix in the search box (``"yt: daft punk"``; every provider's id and tag,
plus ``search.provider_prefixes``) asks only that provider; Search History and the merged
cache keep the whole text, so the scoped search is an entry of its own. A provider page
marked ``partial`` (one of its backends failed or was too slow) makes the merged result
incomplete, so it is cached only briefly.

Players cancel the previous search on every keystroke. Local providers
(``search.local_providers``) are asked at once; the others only after
``search.remote_debounce_ms``, so a search cancelled in the meantime never reaches them.

Details:

- The merged cache is keyed by the normalized query (``merged_cache_key`` with no
  filters) and holds up to ``search.max_results`` tracks, so one entry serves
  every ``page_size``. Its value is ``{"query_text", "tracks", "provider_states",
  "complete"}``. A result is *complete* when every SEARCH provider answered with current
  data (``fresh`` or ``fetched``), or was skipped because it can no longer search at all;
  it is then cached for ``cache.ttl_search_s``. Anything less (late, failed, stale, or
  skipped because of an open circuit or a rate limit) is cached for ``INCOMPLETE_TTL_S``
  (at most ``ttl_search_s``), so a provider that recovers shows up again within minutes
  instead of a day. A search that no provider answered is not cached at all: the next
  one asks again. Either way the entry lives no longer than the shortest
  ``SearchPage.cache_ttl_s`` of the pages merged into it (Spotify asks for 30 s while
  BPM and key are still being fetched), and the stale-while-revalidate refresh asks the
  providers with ``prefer_fresh``, so it gets their new pages rather than their stale
  ones; when the merged list changes, the listeners hear of it (a ContentChanged).
- The writes (catalog, history, merged cache) run inside the deadline when there is time
  left, else they finish in the background. A small slice of the budget is kept back from
  the providers for them. A cache hit waits only briefly for its history bump.
- Late results are aggregated per merged-cache key (one lock per key). Every write for a
  key with an aggregation is computed from it under that lock, so a late provider's tracks
  are never overwritten by an older merge.
"""

from __future__ import annotations

import asyncio
import copy
import functools
import logging
import math
import re
from collections.abc import Callable, Coroutine, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any

from pydantic import BaseModel, Field, TypeAdapter, ValidationError

from hub.config import HubConfig
from hub.core.background import BackgroundTasks
from hub.core.cache import Cache, CacheEntry, call_key
from hub.core.catalog import Catalog
from hub.core.clock import Clock
from hub.core.engine_values import filter_key, parse_bpm_value, round_bpm
from hub.core.history import SearchHistory
from hub.core.models import Capability, SearchPage, SearchQuery, Track, TrackFilter
from hub.core.musickeys import MusicalKey, parse_key
from hub.core.registry import CallResult, ProviderRegistry
from hub.core.text import normalize_for_match, normalize_query, sanitize

SEARCH_CONTEXT_PREFIX = "search:"
MERGED_NAMESPACE = "search:merged"
# Cache lifetime of a merged result that misses some provider's current answer.
INCOMPLETE_TTL_S = 600.0

# The merged-cache lookup may use this share of the budget before it counts as a miss, so
# a slow database cannot eat the providers' time.
_LOOKUP_SHARE = 0.25
# Kept back from the providers' budget so the writes usually finish inside the deadline.
_WRITE_RESERVE_S = 0.1
_WRITE_RESERVE_SHARE = 0.1
# Every wait aims this much before the deadline: timers can fire late (about 16 ms on
# Windows), and the edge's backstop may fire only 0.1 s after the budget.
_TIMER_SLACK_S = 0.02
# A cache hit waits at most this long for its history bump: the answer is ready and the
# catalog already has its tracks, so a busy write lock must not hold it back.
_HIT_WRITE_WAIT_S = 0.05
# How long a background registry call may overrun its own budget (a slow cache read)
# before it is given up.
_LATE_GRACE_S = 5.0

_ANSWERED = frozenset({"fresh", "fetched"})
_TRACKS: TypeAdapter[list[Track]] = TypeAdapter(list[Track])


class SearchResult(BaseModel):
    query_text: str
    query_norm: str
    tracks: list[Track] = Field(default_factory=list)
    provider_states: dict[str, str] = Field(default_factory=dict)  # provider -> CallState
    from_cache: bool = False


def merged_cache_key(query_norm: str, filters: Sequence[TrackFilter]) -> str:
    """Key of a query's entry in the ``"search:merged"`` cache namespace."""
    return call_key("merged", _key_args(query_norm, filters))


def _key_args(query_norm: str, filters: Sequence[TrackFilter]) -> dict[str, Any]:
    return {"q": query_norm, "filters": [f.model_dump() for f in filters]}


# --------------------------------------------------------------------------------------
# Merging
# --------------------------------------------------------------------------------------

_ISRC_JUNK_RE = re.compile(r"[^0-9A-Za-z]")
_ORIGINAL_MIXES = frozenset({"original mix", "original"})
# Filled on the kept track from its duplicates; the key pair is handled on its own.
_FILL_FIELDS = (
    "album",
    "label",
    "genre",
    "sub_genre",
    "bpm",
    "duration_ms",
    "release_date",
    "isrc",
    "artwork",
    "remixers",
)

# Artist names and mixes repeat across providers and searches; folding is pure.
_fold = functools.lru_cache(maxsize=8192)(normalize_for_match)


def _norm_isrc(isrc: str | None) -> str | None:
    if not isrc:
        return None
    return _ISRC_JUNK_RE.sub("", isrc).upper() or None


# A version named in a title without a mix field: "Strobe (Extended Mix)", "X - Radio Edit".
_TITLE_MIX_RE = re.compile(
    r"(?:\(([^()]*)\)|\[([^\[\]]*)\]|\s-\s([^-]+))\s*$",
)
_VERSION_WORDS_RE = re.compile(
    r"\b(?:mix|edit|remix|version|dub|vip|rework|bootleg|instrumental|extended|radio|club)\b",
    re.IGNORECASE,
)


def _mix_key(track: Track) -> str:
    """The track's version, folded: its mix, else a version named at the end of its title;
    "" for the original ("Original Mix", "Original" or none)."""
    mix = track.mix
    if not mix:
        found = _TITLE_MIX_RE.search(track.title or "")
        text = next((g for g in found.groups() if g), "") if found else ""
        mix = text if _VERSION_WORDS_RE.search(text) else ""
    folded = _fold(mix) if mix else ""
    return "" if folded in _ORIGINAL_MIXES else folded


def _match_key(track: Track) -> tuple[str, str] | None:
    """``(first artist, title with mix)`` folded for matching; None without both parts."""
    artist = _fold(track.artists[0]) if track.artists else ""
    title = _fold(track.title)
    mix = _fold(track.mix) if track.mix else ""
    if mix and mix not in _ORIGINAL_MIXES:
        # Folded apart from the title: a trailing "ft. X" in the title would otherwise
        # swallow the mix ("Title ft. X Extended Mix" folds to "title").
        title = f"{title} {mix}".strip()
    if not artist or not title:
        return None
    return artist, title


def _duration(value: int | None) -> int | None:
    return value if value is not None and value > 0 else None


def _empty(name: str, value: Any) -> bool:
    if value is None:
        return True
    if name == "isrc":
        return _norm_isrc(value) is None
    if isinstance(value, str):
        return not value.strip()
    if isinstance(value, list):
        return not value
    if name in ("bpm", "duration_ms"):
        return not (math.isfinite(value) and value > 0)
    return False


def _music_key(camelot: str | None, text: str | None) -> MusicalKey | None:
    return parse_key(camelot) or parse_key(text)


def _also_on(track: Track) -> list[str]:
    value = track.extras.get("also_on")
    if not isinstance(value, list | tuple):
        return []
    return [ref for ref in value if isinstance(ref, str)]


@dataclass(eq=False)
class _Group:
    """One merged track: the preferred copy plus what its duplicates contributed."""

    head: Track
    pid: str  # the head's provider (the results key it came under)
    index: int  # the head's place in that provider's results
    tier: int  # best relevance tier among the copies (TIER_FULL: every query word)
    match: tuple[str, str] | None
    mix: str  # _mix_key of the head: an ISRC only joins copies of the same version
    isrc: str | None  # normalized, of the head as filled so far
    duration: int | None  # likewise
    fill: dict[str, Any] = field(default_factory=dict)
    also_on: set[str] = field(default_factory=set)
    merged: bool = False

    def value(self, name: str) -> Any:
        return self.fill[name] if name in self.fill else getattr(self.head, name)

    def accepts(
        self,
        isrc: str | None,
        match: tuple[str, str] | None,
        duration: int | None,
        tolerance: int,
        mix: str = "",
    ) -> bool:
        """Is a track with these keys a duplicate of the kept track (as filled so far)?"""
        if self.isrc and isrc:
            # Both have an ISRC: it decides, with the version (one ISRC, several mixes).
            return self.isrc == isrc and self.mix == mix
        if match is None or match != self.match:
            return False
        if self.duration is not None and duration is not None:
            return abs(self.duration - duration) <= tolerance
        return True  # an exact match of both keys counts when a duration is unknown

    def absorb(self, dup: Track) -> None:
        self.merged = True
        self.also_on.add(dup.ref)
        self.also_on.update(_also_on(dup))
        for name in _FILL_FIELDS:
            if _empty(name, self.value(name)):
                value = getattr(dup, name)
                if not _empty(name, value):
                    self.fill[name] = list(value) if isinstance(value, list) else value
        self._absorb_key(dup)
        self.isrc = _norm_isrc(self.value("isrc"))
        self.duration = _duration(self.value("duration_ms"))

    def _absorb_key(self, dup: Track) -> None:
        # key_camelot and key_text describe one key: never pair the kept track's key with
        # a different one from a duplicate (the Camelot field would win on display).
        camelot, text = self.value("key_camelot"), self.value("key_text")
        theirs = {"key_camelot": dup.key_camelot, "key_text": dup.key_text}
        their_key = _music_key(dup.key_camelot, dup.key_text)
        if their_key is None:
            return
        if _empty("key_camelot", camelot) and _empty("key_text", text):
            for name, value in theirs.items():
                if not _empty(name, value):
                    self.fill[name] = value
            return
        mine = _music_key(camelot, text)
        if mine is None or their_key != mine:
            return
        for name, value in theirs.items():
            if _empty(name, self.value(name)) and not _empty(name, value):
                self.fill[name] = value

    def build(self) -> Track:
        head = self.head
        update = dict(self.fill)
        update["artists"] = list(head.artists)
        update.setdefault("remixers", list(head.remixers))
        extras = copy.deepcopy(head.extras)
        if self.merged:
            refs = self.also_on.union(_also_on(head))
            refs.discard(head.ref)
            if refs:
                extras["also_on"] = sorted(refs)
        update["extras"] = extras
        return head.model_copy(update=update)


# --------------------------------------------------------------------------------------
# Relevance
# --------------------------------------------------------------------------------------

_WORD_RE = re.compile(r"[^\W_]+")
# Relevance tiers: every query word in the track's artists and title, some, none.
TIER_FULL, TIER_PARTIAL, TIER_NONE = 0, 1, 2
# The last query word also matches as a word prefix once it is this long: players search
# on every keystroke, so "k motio" should already find "K Motionz".
_PREFIX_MIN_CHARS = 2


def _words(text: str | None) -> list[str]:
    """Case-, accent- and punctuation-folded words: ``"K-Motionz"`` -> ``["k", "motionz"]``."""
    return _WORD_RE.findall(normalize_query(text)) if text else []


@dataclass(frozen=True)
class Relevance:
    """Scores a track against a query by the query words found in the track's artists,
    title, mix and remixers (folded like ``normalize_query`` and split at punctuation).
    The last query word also matches as a word prefix."""

    words: tuple[str, ...]

    @classmethod
    def of(cls, query: str | None) -> Relevance:
        return cls(tuple(dict.fromkeys(_words(query))))

    def tier(self, track: Track) -> int:
        if not self.words:
            return TIER_FULL  # nothing to score against: every track ranks alike
        have: set[str] = set()
        for part in (*track.artists, track.title, track.mix, *track.remixers):
            have.update(_words(part))
        *whole, last = self.words
        found = sum(1 for word in whole if word in have)
        if last in have or (
            len(last) >= _PREFIX_MIN_CHARS and any(word.startswith(last) for word in have)
        ):
            found += 1
        if found == len(self.words):
            return TIER_FULL
        return TIER_PARTIAL if found else TIER_NONE


def merge_results(
    results: Mapping[str, Sequence[Track]],
    *,
    priority: Callable[[str], int],
    limit: int,
    duration_tolerance_ms: int = 2000,
    query: str | None = None,
    max_per_provider: int = 0,
    cross_provider: bool = False,
) -> list[Track]:
    """Pure merge: dedupe, fill missing fields from duplicates, rank by relevance with the
    providers interleaved, cap each provider's share, truncate to ``limit``.
    Deterministic for equal input (the order of ``results`` does not matter).

    ``results`` maps a provider id to its tracks in its own ranking.

    Dedupe. Only tracks of the same provider are compared, unless ``cross_provider``:
    then copies from different providers merge too. Tracks are taken in preference order
    ``(not playable, priority(provider), provider id, index)`` (the id only orders
    providers of equal priority); each joins the first group whose kept track it
    duplicates, else starts a group. So the kept copy is the playable (owned) one, else
    the one of the best-priority provider, else the provider's best-ranked one:

    - the same ref, or the same normalized ISRC (upper case, alphanumerics only) and the
      same mix name (folded; "Original Mix", "Original" and none are one): Beatport gives
      every version of a recording the same ISRC, so different versions never merge;
    - when the two do not both have an ISRC: the same ``(first artist, title + mix)``
      folded with ``normalize_for_match`` (a mix of "Original Mix" or "Original" is
      ignored) and durations within ``duration_tolerance_ms``; when either duration is
      unknown the exact key match is enough. Two different ISRCs are never duplicates.

    The kept track's empty fields (album, label, genre, sub_genre, bpm, key, duration,
    release date, isrc, artwork, remixers) are filled from its duplicates in preference
    order, and ``extras["also_on"]`` lists the merged duplicates' refs (sorted, together
    with any list already there).

    Ranking. Each merged track gets a relevance tier from ``query`` (``Relevance``: every
    query word in its artists and title, some, none; the best of its copies counts).
    Rows are ordered by ``(not playable, tier, turn, priority(provider), provider id)``,
    where turn is the row's place among its provider's rows of the same tier, in that
    provider's own ranking: within a tier the providers take turns (round robin) in
    priority order. Playable (owned) rows stay on top. Without query words every row is
    in one tier.

    ``max_per_provider`` (> 0) caps the rows one provider (the kept copy's) may place
    before every other provider's rows: its further rows move to the end of the list, in
    rank order, where ``limit`` usually cuts them. Playable rows are never capped.

    Input tracks are never mutated: the result holds copies.
    """
    if limit <= 0:
        return []
    relevance = Relevance.of(query)
    ranked: list[tuple[tuple[bool, int, str, int], Track]] = []
    for pid, tracks in results.items():
        rank = priority(pid)
        for index, track in enumerate(tracks):
            ranked.append(((not track.playable, rank, pid, index), track))
    ranked.sort(key=lambda item: item[0])

    tolerance = max(0, duration_tolerance_ms)
    groups: list[_Group] = []
    # Lookups are keyed by (space, key): space is the provider, or "" across providers.
    by_ref: dict[tuple[str, str], _Group] = {}
    # An ISRC and version belong to at most one group.
    by_isrc: dict[tuple[str, str, str], _Group] = {}
    by_match: dict[tuple[str, tuple[str, str]], list[_Group]] = {}
    for (_playable, _prio, pid, index), track in ranked:
        space = "" if cross_provider else pid
        ref = (space, track.ref)
        isrc = _norm_isrc(track.isrc)
        match = _match_key(track)
        mix = _mix_key(track)
        duration = _duration(track.duration_ms)
        tier = relevance.tier(track)
        group = by_ref.get(ref)
        if group is None and isrc is not None:
            group = by_isrc.get((space, isrc, mix))
        if group is None and match is not None:
            group = next(
                (
                    g
                    for g in by_match.get((space, match), ())
                    if g.accepts(isrc, match, duration, tolerance, mix)
                ),
                None,
            )
        if group is None:
            group = _Group(
                head=track,
                pid=pid,
                index=index,
                tier=tier,
                match=match,
                mix=mix,
                isrc=isrc,
                duration=duration,
            )
            groups.append(group)
            by_ref[ref] = group
            if isrc is not None:
                by_isrc[(space, isrc, mix)] = group
            if match is not None:
                by_match.setdefault((space, match), []).append(group)
            continue
        group.absorb(track)
        group.tier = min(group.tier, tier)
        by_ref.setdefault(ref, group)
        if group.isrc is not None:
            by_isrc.setdefault((space, group.isrc, group.mix), group)
    ordered = _rank_groups(groups, priority, max_per_provider)
    return [group.build() for group in ordered[:limit]]


def _rank_groups(
    groups: Sequence[_Group], priority: Callable[[str], int], max_per_provider: int
) -> list[_Group]:
    """Relevance tiers, the providers taking turns within a tier, then the cap."""
    turns: dict[int, int] = {}  # id(group) -> its place among its provider's tier rows
    taken: dict[tuple[bool, int, str], int] = {}
    for group in sorted(groups, key=lambda g: (g.pid, g.index)):
        slot = (not group.head.playable, group.tier, group.pid)
        turns[id(group)] = taken.get(slot, 0)
        taken[slot] = turns[id(group)] + 1
    ordered = sorted(
        groups,
        key=lambda g: (
            not g.head.playable,
            g.tier,
            turns[id(g)],
            priority(g.pid),
            g.pid,
            g.index,
        ),
    )
    if max_per_provider <= 0:
        return ordered
    kept: list[_Group] = []
    over: list[_Group] = []
    shown: dict[str, int] = {}
    for group in ordered:
        if group.head.playable:
            kept.append(group)
        elif shown.get(group.pid, 0) < max_per_provider:
            shown[group.pid] = shown.get(group.pid, 0) + 1
            kept.append(group)
        else:
            over.append(group)
    return kept + over


# --------------------------------------------------------------------------------------
# Provider prefixes
# --------------------------------------------------------------------------------------

_SCOPE_RE = re.compile(r"([A-Za-z][A-Za-z0-9_-]*):\s*(.*)", re.DOTALL)


def parse_scope(text: str, prefixes: Mapping[str, str]) -> tuple[frozenset[str] | None, str]:
    """``(providers, text to search)`` for a search-box text. ``"yt: daft punk"`` (or
    ``"YT:daft punk"``) with ``prefixes = {"yt": "youtube"}`` gives
    ``({"youtube"}, "daft punk")``. ``prefixes`` maps a case-folded prefix (without the
    colon) to a provider id. Text without a known prefix is searched whole, everywhere:
    ``(None, text)``."""
    found = _SCOPE_RE.fullmatch(text.strip())
    if found is None:
        return None, text
    provider = prefixes.get(found.group(1).casefold())
    if provider is None:
        return None, text
    return frozenset({provider}), found.group(2).strip()


# --------------------------------------------------------------------------------------
# Filters (TrackIndex.filter semantics, in memory)
# --------------------------------------------------------------------------------------

TrackCheck = Callable[[Track], bool]


def _bpm_check(wanted: set[int]) -> TrackCheck:
    def check(track: Track) -> bool:
        return round_bpm(track.bpm) in wanted

    return check


def _key_check(wanted: set[str]) -> TrackCheck:
    def check(track: Track) -> bool:
        key = _music_key(track.key_camelot, track.key_text)
        return key is not None and key.camelot in wanted

    return check


def _text_check(name: str, wanted: set[str]) -> TrackCheck:
    def check(track: Track) -> bool:
        return sanitize(getattr(track, name)).casefold() in wanted

    return check


def _artist_check(wanted: set[str]) -> TrackCheck:
    def check(track: Track) -> bool:
        return any(sanitize(artist).casefold() in wanted for artist in track.artists)

    return check


def apply_filters(tracks: Sequence[Track], filters: Sequence[TrackFilter]) -> list[Track]:
    """Keep tracks matching every filter (OR within one filter's values); same matching
    rules as ``TrackIndex.filter``: text case-insensitively (an artist matches any of the
    track's artists), BPMs by Engine DJ's rounding (halves up), keys given as Engine's
    decimal key index or in any spelling ``parse_key`` understands."""
    checks: list[TrackCheck] = []
    for f in filters:
        values = [v for v in f.values if isinstance(v, str)]
        if f.field == "key":
            camelots = {k.camelot for k in map(filter_key, values) if k is not None}
            if not camelots:
                return []  # OR over nothing matches nothing
            checks.append(_key_check(camelots))
        elif f.field == "bpm":
            bpms = {b for b in map(parse_bpm_value, values) if b is not None}
            if not bpms:
                return []
            checks.append(_bpm_check(bpms))
        elif f.field in ("genre", "album", "artist"):
            wanted = {sanitize(v).casefold() for v in values} - {""}
            if not wanted:
                return []
            if f.field == "artist":
                checks.append(_artist_check(wanted))
            else:
                checks.append(_text_check(f.field, wanted))
        else:
            raise ValueError(f"unknown filter field: {f.field!r}")
    return [track for track in tracks if all(check(track) for check in checks)]


# --------------------------------------------------------------------------------------
# The engine
# --------------------------------------------------------------------------------------


@dataclass(frozen=True)
class _Cached:
    """A decoded merged-cache entry."""

    query_text: str
    tracks: list[Track]
    provider_states: dict[str, str]


def _decode(value: Any) -> _Cached | None:
    if not isinstance(value, dict):
        return None
    try:
        tracks = _TRACKS.validate_python(value.get("tracks"))
    except ValidationError:
        return None
    raw_states = value.get("provider_states")
    states = {str(k): str(v) for k, v in raw_states.items()} if isinstance(raw_states, dict) else {}
    query_text = value.get("query_text")
    return _Cached(query_text if isinstance(query_text, str) else "", tracks, states)


@dataclass(frozen=True)
class _Ask:
    """One search: the text as typed, and what the providers are asked."""

    text: str  # whole and sanitized, prefix included: Search History shows it
    norm: str  # normalize_query(text): the merged-cache and Search History key
    query: SearchQuery  # without a provider prefix
    providers: frozenset[str] | None  # a prefix's scope; None: every SEARCH provider


@dataclass
class _FanOut:
    states: dict[str, str] = field(default_factory=dict)
    values: dict[str, list[Track]] = field(default_factory=dict)  # providers that answered
    pending: list[str] = field(default_factory=list)
    partial: set[str] = field(default_factory=set)  # answered with a partial page
    ttls: dict[str, float] = field(default_factory=dict)  # their pages' cache_ttl_s


@dataclass(frozen=True)
class _Snapshot:
    """What to persist for a query: the merged list and how the providers fared."""

    query_text: str
    filters: list[TrackFilter]
    tracks: list[Track]  # merged, filtered, at most search.max_results
    states: dict[str, str]
    answered: bool  # some provider produced a value: the merged cache may be written
    partial: frozenset[str] = frozenset()  # providers whose page was partial
    ttls: Mapping[str, float] = field(default_factory=dict)  # merged pages' cache_ttl_s


@dataclass
class _PendingHistory:
    """The newest search's Search History record, waiting for the query to settle."""

    seq: int
    query_text: str
    query_norm: str
    refs: list[str]
    states: dict[str, str]


@dataclass(eq=False)
class _Late:
    """One merged-cache key while late provider results are expected."""

    key: str
    query: SearchQuery
    query_text: str
    query_norm: str
    filters: list[TrackFilter]
    results: dict[str, list[Track]]  # provider -> its tracks, as answered so far
    states: dict[str, str]
    partial: set[str] = field(default_factory=set)  # providers whose page was partial
    ttls: dict[str, float] = field(default_factory=dict)  # their pages' cache_ttl_s
    published: list[Any] = field(default_factory=list)  # track dumps last written
    after: asyncio.Task[Any] | None = None  # the search's own writes go first
    lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    waiting: set[str] = field(default_factory=set)  # providers with a late task


def _dumps(tracks: Sequence[Track]) -> list[Any]:
    return [t.model_dump(mode="json") for t in tracks]


def _page_ttl(page: SearchPage) -> float | None:
    ttl = page.cache_ttl_s
    return None if ttl is None or not math.isfinite(ttl) else max(0.0, float(ttl))


def _keep_ttls(
    ttls: dict[str, float], answered: Iterable[str], source: Mapping[str, float]
) -> None:
    """``ttls`` takes ``source``'s page TTL for every provider that ``answered`` again."""
    for pid in answered:
        if pid in source:
            ttls[pid] = source[pid]
        else:
            ttls.pop(pid, None)


class SearchEngine:
    def __init__(
        self,
        *,
        config: HubConfig,
        registry: ProviderRegistry,
        cache: Cache,
        catalog: Catalog,
        history: SearchHistory,
        background: BackgroundTasks,
        clock: Clock,
        log: logging.Logger,
    ) -> None:
        self._config = config
        self._registry = registry
        self._cache = cache
        self._catalog = catalog
        self._history = history
        self._background = background
        self._clock = clock
        self._log = log
        self._listeners: list[Callable[[str], None]] = []
        self._history_listeners: list[Callable[[], None]] = []
        self._seq = 0  # numbers searches, so an older one never replaces a newer record
        self._pending: _PendingHistory | None = None
        self._settle_timer: asyncio.TimerHandle | None = None
        self._late: dict[str, _Late] = {}
        self._refreshing: set[str] = set()
        self._abandoned: set[asyncio.Task[Any]] = set()

    def add_listener(self, callback: Callable[[str], None]) -> None:
        """``callback(query_norm)`` runs (synchronously, must not block) whenever late
        results change a query's merged list."""
        self._listeners.append(callback)

    def add_history_listener(self, callback: Callable[[], None]) -> None:
        """``callback()`` runs (synchronously, must not block) after a search was recorded
        in Search History."""
        self._history_listeners.append(callback)

    async def search(
        self,
        text: str,
        *,
        limit: int | None = None,
        filters: Sequence[TrackFilter] = (),
        budget_s: float | None = None,
    ) -> SearchResult:
        """Never raises for provider problems and always returns within ``budget_s``
        (default ``search.deadline_ms``) plus a small constant. Queries shorter than
        ``search.min_query_chars`` return an empty result without touching history.

        ``limit`` (Engine's page size) caps the result when ``search.honor_page_size`` is
        on, never above ``search.max_results``; providers are always asked for
        ``max_results``. Engine's filters apply to the unfiltered merged list.

        A provider prefix (``"yt: daft punk"``, see ``parse_scope``) searches only that
        provider, for the text after it; history and the merged cache keep the whole
        text."""
        cfg = self._config.search
        loop = asyncio.get_running_loop()
        self._seq += 1
        seq = self._seq
        budget = self._budget(budget_s)
        deadline = loop.time() + max(0.0, budget - _TIMER_SLACK_S)
        text = sanitize(text)
        query_norm = normalize_query(text)
        filter_list = list(filters)
        scope, asked = parse_scope(text, self._prefixes())
        asked_norm = normalize_query(asked)
        if len(asked_norm) < cfg.min_query_chars:
            return SearchResult(query_text=text, query_norm=query_norm)
        max_results = max(0, cfg.max_results)
        if limit is not None and limit > 0 and cfg.honor_page_size:
            result_limit = min(limit, max_results)
        else:
            result_limit = max_results
        key = merged_cache_key(query_norm, [])
        query = SearchQuery(text=asked, normalized=asked_norm, limit=max_results, filters=[])
        ask = _Ask(text, query_norm, query, scope)
        label = f"search {query_norm!r}"

        entry = await self._lookup(key, min(deadline - loop.time(), budget * _LOOKUP_SHARE))
        hit = None if entry is None else _decode(entry.value)
        if entry is not None and hit is None:
            self._log.warning("search %r: the cached merged result is unreadable", query_norm)
        if entry is not None and hit is not None:
            snapshot = _Snapshot(text, [], hit.tracks, dict(hit.provider_states), answered=True)
            writes = self._start(
                self._persist(key, query_norm, snapshot, bump=True, write_cache=False, seq=seq),
                name=f"{label}: record",
            )
            if not entry.is_fresh(self._clock.time()):
                self._refresh_later(key, ask, [], _dumps(hit.tracks), writes)
            until = min(deadline, loop.time() + _HIT_WRITE_WAIT_S)
            await self._settle(writes, until, f"{label}: record")
            return SearchResult(
                query_text=text,
                query_norm=query_norm,
                tracks=self._filtered(hit.tracks, filter_list)[:result_limit],
                provider_states=dict(hit.provider_states),
                from_cache=True,
            )

        reserve = min(_WRITE_RESERVE_S, budget * _WRITE_RESERVE_SHARE)
        now = loop.time()
        fan = await self._fan_out(
            ask,
            budget_s=max(0.0, deadline - reserve - now),
            wait_s=max(0.0, deadline - now),
            debounce_s=max(0, cfg.remote_debounce_ms) / 1000,
        )
        tracks = self._merge(fan.values, [], asked_norm)
        late: _Late | None = None
        if fan.pending or key in self._late:
            late = self._join_late(key, ask, fan)
        snapshot = _Snapshot(
            text,
            [],
            tracks,
            dict(fan.states),
            answered=bool(fan.values),
            partial=frozenset(fan.partial),
            ttls=dict(fan.ttls),
        )
        writes = self._start(
            self._persist(key, query_norm, snapshot, bump=True, write_cache=True, seq=seq),
            name=f"{label}: record",
        )
        if late is not None:
            late.after = writes
            self._spawn_late(late, fan.pending)
        await self._settle(writes, deadline, f"{label}: record")
        return SearchResult(
            query_text=text,
            query_norm=query_norm,
            tracks=self._filtered(tracks, filter_list)[:result_limit],
            provider_states=dict(fan.states),
        )

    def _filtered(self, tracks: list[Track], filters: Sequence[TrackFilter]) -> list[Track]:
        return apply_filters(tracks, filters) if filters else tracks

    def _prefixes(self) -> dict[str, str]:
        """Search-box prefix -> provider id: every SEARCH provider's id and tag, then
        ``search.provider_prefixes`` (which wins on a clash)."""
        prefixes: dict[str, str] = {}
        for pid in self._registry.with_capability(Capability.SEARCH):
            prefixes[pid.casefold()] = pid
            tag = self._registry.tag(pid)
            if tag:
                prefixes[tag.strip().casefold()] = pid
        prefixes.update(self._config.search.provider_prefixes)
        return prefixes

    # -- Search History ------------------------------------------------------------------

    async def flush_history(self) -> None:
        """Record the search waiting to settle now (a track was loaded or opened)."""
        timer, self._settle_timer = self._settle_timer, None
        if timer is not None:
            timer.cancel()
        pending, self._pending = self._pending, None
        if pending is None:
            return
        try:
            await self._history.record(
                pending.query_text,
                pending.query_norm,
                pending.refs,
                pending.states,
                coalesce_window_s=self._config.search.coalesce_window_s,
            )
        except Exception:
            self._log.warning("search %r: history write failed", pending.query_norm, exc_info=True)
            return
        self._history_recorded()

    def _defer_history(self, pending: _PendingHistory) -> None:
        current = self._pending
        if current is not None and current.seq > pending.seq:
            return  # a newer search is waiting already
        self._pending = pending
        if self._settle_timer is not None:
            self._settle_timer.cancel()
        settle = max(0, self._config.search.history_settle_ms) / 1000
        self._settle_timer = asyncio.get_running_loop().call_later(settle, self._settled)

    def _settled(self) -> None:
        self._settle_timer = None
        self._background.spawn(self.flush_history(), name="search history: record")

    def _history_recorded(self) -> None:
        for listener in list(self._history_listeners):
            try:
                listener()
            except Exception:
                self._log.exception("search history listener %r failed", listener)

    async def cached(self, query_norm: str) -> SearchResult | None:
        """The merged result for a normalized query from cache or history, if any. Used
        by GetSearchFilters and by the Search History playlists.

        The unfiltered merged-cache entry (fresh or stale) wins; else the Search History
        entry's refs, resolved through the catalog in their order. Never calls a
        provider; a database error counts as "nothing known"."""
        query_norm = normalize_query(query_norm)
        if not query_norm:
            return None
        entry = await self._cache.get_entry(MERGED_NAMESPACE, merged_cache_key(query_norm, []))
        hit = None if entry is None else _decode(entry.value)
        if hit is not None:
            return SearchResult(
                query_text=hit.query_text,
                query_norm=query_norm,
                tracks=hit.tracks,
                provider_states=dict(hit.provider_states),
                from_cache=True,
            )
        try:
            item = await self._history.get(query_norm)
            if item is None:
                return None
            found = await self._catalog.get_many(item.track_refs)
        except Exception:
            self._log.warning("search %r: history lookup failed", query_norm, exc_info=True)
            return None
        return SearchResult(
            query_text=item.query_text,
            query_norm=query_norm,
            tracks=[found[ref] for ref in item.track_refs if ref in found],
            provider_states=dict(item.provider_states),
            from_cache=True,
        )

    # -- the fan-out ---------------------------------------------------------------------

    def _budget(self, budget_s: float | None) -> float:
        if budget_s is None or not math.isfinite(budget_s):
            budget_s = self._config.search.deadline_ms / 1000
        return max(0.0, float(budget_s))

    async def _lookup(self, key: str, timeout: float) -> CacheEntry | None:
        """The merged-cache entry, or None when missing or slower than ``timeout``."""
        task = asyncio.get_running_loop().create_task(
            self._cache.get_entry(MERGED_NAMESPACE, key), name="search: merged cache lookup"
        )
        try:
            done, _ = await asyncio.wait({task}, timeout=max(0.0, timeout))
        except asyncio.CancelledError:
            self._abandon(task)
            raise
        if not done:
            self._abandon(task)
            self._log.warning("search: merged cache lookup timed out; treating it as a miss")
            return None
        if task.cancelled() or task.exception() is not None:
            return None
        return task.result()

    async def _fan_out(
        self,
        ask: _Ask,
        *,
        budget_s: float,
        wait_s: float,
        debounce_s: float = 0.0,
        prefer_fresh: bool = False,
    ) -> _FanOut:
        """Ask every SEARCH provider (in ``ask.providers`` when scoped) through the
        registry. Calls still running after ``wait_s`` (a slow cache read) are cancelled
        and reported as pending; a fetch they started keeps running in the cache's single
        flight. With ``debounce_s``, providers outside ``search.local_providers`` are asked
        only that much later, and never when the search is cancelled before (the player
        typed on). ``prefer_fresh``: see ``ProviderRegistry.search``."""
        loop = asyncio.get_running_loop()
        started = loop.time()
        query = ask.query
        pids = self._registry.with_capability(Capability.SEARCH)
        if ask.providers is not None:
            pids = [pid for pid in pids if pid in ask.providers]
        local = set(self._config.search.local_providers)
        remote = [pid for pid in pids if pid not in local] if debounce_s > 0 else []
        debounce_s = min(debounce_s, wait_s)

        def call(pid: str, budget: float) -> asyncio.Task[CallResult[SearchPage]]:
            return loop.create_task(
                self._registry.search(
                    pid, query, budget_s=max(0.0, budget), prefer_fresh=prefer_fresh
                ),
                name=f"search: {pid}",
            )

        calls = {pid: call(pid, budget_s) for pid in pids if pid not in remote}
        try:
            if remote:
                await asyncio.sleep(debounce_s)
                for pid in remote:
                    calls[pid] = call(pid, budget_s - debounce_s)
                calls = {pid: calls[pid] for pid in pids}  # provider order, as before
            if calls:
                left = wait_s - (loop.time() - started)
                await asyncio.wait(calls.values(), timeout=max(0.0, left))
        except asyncio.CancelledError:
            for task in calls.values():
                self._abandon(task)
            raise
        cap = max(0, self._config.search.max_results)
        fan = _FanOut()
        for pid, task in calls.items():
            if not task.done():
                self._abandon(task)
                fan.states[pid] = "pending"
                fan.pending.append(pid)
                continue
            if task.cancelled() or task.exception() is not None:
                # registry.search never raises; this is a bug, but only this provider's.
                self._log.warning("search: the call to %r failed", pid, exc_info=_exc(task))
                fan.states[pid] = "error"
                continue
            result: CallResult[SearchPage] = task.result()
            fan.states[pid] = result.state
            if result.has_value and result.value is not None:
                fan.values[pid] = list(result.value.tracks[:cap])
                if result.value.partial:
                    fan.partial.add(pid)
                ttl = _page_ttl(result.value)
                if ttl is not None:
                    fan.ttls[pid] = ttl
            elif result.state == "pending":
                fan.pending.append(pid)
        return fan

    def _merge(
        self, values: Mapping[str, Sequence[Track]], filters: Sequence[TrackFilter], query: str
    ) -> list[Track]:
        """``query``: the text the providers were asked, for relevance."""
        cfg = self._config.search
        merged = merge_results(
            values,
            priority=self._registry.priority,
            limit=sum(len(tracks) for tracks in values.values()),
            duration_tolerance_ms=cfg.dedupe_duration_tolerance_ms,
            query=query,
            max_per_provider=max(0, cfg.max_per_provider),
            cross_provider=cfg.cross_provider_dedupe,
        )
        return apply_filters(merged, filters)[: max(0, cfg.max_results)]

    def _complete(self, states: Mapping[str, str], partial: Iterable[str] = ()) -> bool:
        # "skipped" counts only when the provider can no longer search at all; a circuit
        # or a rate limit closes again soon. A partial page (one of a provider's backends
        # failed or was too slow) is current but not whole.
        if any(pid in states for pid in partial):
            return False
        return all(
            state in _ANSWERED
            or (state == "skipped" and not self._registry.has(pid, Capability.SEARCH))
            for pid, state in states.items()
        )

    def _ttl(self, complete: bool, page_ttls: Iterable[float] = ()) -> float:
        """The merged entry's TTL, never longer than a merged page's ``cache_ttl_s``."""
        full = float(self._config.cache.ttl_search_s)
        return min([full if complete else min(INCOMPLETE_TTL_S, full), *page_ttls])

    # -- persisting ----------------------------------------------------------------------

    async def _persist(
        self,
        key: str,
        query_norm: str,
        snapshot: _Snapshot,
        *,
        bump: bool,
        write_cache: bool,
        values: Mapping[str, list[Track]] | None = None,
        seq: int = 0,
    ) -> list[Any]:
        """Write a query's merged result: catalog, then history (``bump``: record and make
        it the newest; else update an existing entry only), then the merged cache. With
        late results expected for ``key``, ``values`` join them and the result is
        recomputed from them under the key's lock instead. Returns the written dumps."""
        late = self._late.get(key)
        if late is None:
            return await self._write(
                key, query_norm, snapshot, bump=bump, write_cache=write_cache, seq=seq
            )
        async with late.lock:
            if values:
                late.results.update(values)
                late.states.update(snapshot.states)
                late.partial.difference_update(values)
                late.partial.update(snapshot.partial)
                _keep_ttls(late.ttls, values, snapshot.ttls)
            if late.results:
                snapshot = _Snapshot(
                    snapshot.query_text,
                    late.filters,
                    self._merge(late.results, late.filters, late.query.normalized),
                    dict(late.states),
                    answered=True,
                    partial=frozenset(late.partial),
                    ttls=dict(late.ttls),
                )
            late.published = await self._write(
                key, query_norm, snapshot, bump=bump, write_cache=write_cache, seq=seq
            )
            return late.published

    async def _write(
        self,
        key: str,
        query_norm: str,
        snapshot: _Snapshot,
        *,
        bump: bool,
        write_cache: bool,
        seq: int = 0,
    ) -> list[Any]:
        tracks, states = snapshot.tracks, snapshot.states
        refs = [t.ref for t in tracks]
        dumps = _dumps(tracks)
        try:
            # First: GetTrack and the history playlists resolve refs through the catalog.
            await self._catalog.put_many(tracks, context=SEARCH_CONTEXT_PREFIX + query_norm)
        except Exception:
            self._log.warning("search %r: catalog write failed", query_norm, exc_info=True)
        pending = self._pending
        if bump and self._config.search.history_settle_ms > 0:
            self._defer_history(_PendingHistory(seq, snapshot.query_text, query_norm, refs, states))
        elif not bump and pending is not None and pending.query_norm == query_norm:
            pending.refs, pending.states = refs, dict(states)  # late results, not settled yet
        else:
            try:
                if bump:
                    await self._history.record(
                        snapshot.query_text,
                        query_norm,
                        refs,
                        states,
                        coalesce_window_s=self._config.search.coalesce_window_s,
                    )
                    self._history_recorded()
                else:
                    await self._history.update_results(query_norm, refs, states)
            except Exception:
                self._log.warning("search %r: history write failed", query_norm, exc_info=True)
        if write_cache and snapshot.answered:
            complete = self._complete(states, snapshot.partial)
            value = {
                "query_text": snapshot.query_text,
                "tracks": dumps,
                "provider_states": dict(states),
                "complete": complete,
            }
            try:
                await self._cache.set(
                    MERGED_NAMESPACE,
                    key,
                    value,
                    ttl_s=self._ttl(complete, snapshot.ttls.values()),
                    args=_key_args(query_norm, snapshot.filters),
                )
            except Exception:
                self._log.warning("search %r: cache write failed", query_norm, exc_info=True)
        return dumps

    # -- late results --------------------------------------------------------------------

    def _join_late(self, key: str, ask: _Ask, fan: _FanOut) -> _Late:
        late = self._late.get(key)
        if late is None:
            late = _Late(
                key=key,
                query=ask.query,
                query_text=ask.text,
                query_norm=ask.norm,
                filters=list(ask.query.filters),
                results=dict(fan.values),
                states=dict(fan.states),
                partial=set(fan.partial),
                ttls=dict(fan.ttls),
            )
            self._late[key] = late
        else:
            # A newer search for the same key: its answers are at least as recent, and
            # what landed late for the others is kept.
            late.results.update(fan.values)
            late.states.update(fan.states)
            late.partial.difference_update(fan.values)
            late.partial.update(fan.partial)
            _keep_ttls(late.ttls, fan.values, fan.ttls)
            late.query_text = ask.text
        return late

    def _spawn_late(self, late: _Late, pending: Sequence[str]) -> None:
        for pid in pending:
            if pid in late.waiting:
                continue  # already collected by an earlier search's task
            late.waiting.add(pid)
            task = self._background.spawn(
                self._collect_late(late, pid),
                name=f"search {late.query_norm!r}: late results from {pid}",
            )
            if task.done():  # background work is shut down: the coroutine never ran
                late.waiting.discard(pid)
        if not late.waiting:
            self._drop_late(late)

    def _drop_late(self, late: _Late) -> None:
        if self._late.get(late.key) is late:
            del self._late[late.key]

    async def _collect_late(self, late: _Late, pid: str) -> None:
        timeout = self._config.search.late_result_timeout_s
        try:
            try:
                # Same query, same cache key: this joins the fetch still in flight.
                result = await asyncio.wait_for(
                    self._registry.search(pid, late.query, budget_s=timeout),
                    timeout + _LATE_GRACE_S,
                )
            except TimeoutError:
                result = CallResult(pid, None, "pending")
            if result.has_value and result.value is not None:
                page = result.value
                await self._land(
                    late, pid, list(page.tracks), result.state, page.partial, _page_ttl(page)
                )
            else:
                self._log.info(
                    "search %r: no late results from %r (%s)",
                    late.query_norm,
                    pid,
                    result.error or result.state,
                )
        finally:
            late.waiting.discard(pid)
            if not late.waiting:
                self._drop_late(late)

    async def _land(
        self,
        late: _Late,
        pid: str,
        tracks: list[Track],
        state: str,
        partial: bool = False,
        ttl: float | None = None,
    ) -> None:
        if late.after is not None and not late.after.done():
            await asyncio.wait({late.after})  # the search's own record comes first
        async with late.lock:
            before = late.published
            late.results[pid] = tracks[: max(0, self._config.search.max_results)]
            late.states[pid] = state
            if partial:
                late.partial.add(pid)
            else:
                late.partial.discard(pid)
            _keep_ttls(late.ttls, [pid], {} if ttl is None else {pid: ttl})
            snapshot = _Snapshot(
                late.query_text,
                late.filters,
                self._merge(late.results, late.filters, late.query.normalized),
                dict(late.states),
                answered=True,
                partial=frozenset(late.partial),
                ttls=dict(late.ttls),
            )
            late.published = await self._write(
                late.key, late.query_norm, snapshot, bump=False, write_cache=True
            )
            changed = late.published != before
        self._log.info(
            "search %r: late results from %r (%d tracks)", late.query_norm, pid, len(tracks)
        )
        if changed:
            self._notify(late.query_norm)

    # -- stale refresh -------------------------------------------------------------------

    def _refresh_later(
        self,
        key: str,
        ask: _Ask,
        filters: list[TrackFilter],
        previous: list[Any],
        after: asyncio.Task[Any],
    ) -> None:
        if key in self._refreshing:
            return
        self._refreshing.add(key)
        task = self._background.spawn(
            self._refresh(key, ask, filters, previous, after),
            name=f"search {ask.norm!r}: refresh",
        )
        task.add_done_callback(lambda _task: self._refreshing.discard(key))

    async def _refresh(
        self,
        key: str,
        ask: _Ask,
        filters: list[TrackFilter],
        previous: list[Any],
        after: asyncio.Task[Any],
    ) -> None:
        """Re-run a stale query in the background, waiting for every provider up to
        ``late_result_timeout_s`` (a stale provider page is refetched too), then publish it
        like late results: a changed list is announced to the listeners."""
        timeout = self._config.search.late_result_timeout_s
        fan = await self._fan_out(
            ask, budget_s=timeout, wait_s=timeout + _LATE_GRACE_S, prefer_fresh=True
        )
        if not fan.values:
            self._log.info(
                "search %r: the refresh got no answers; keeping the stale result", ask.norm
            )
            return
        if not after.done():
            await asyncio.wait({after})
        snapshot = _Snapshot(
            ask.text,
            filters,
            self._merge(fan.values, filters, ask.query.normalized),
            dict(fan.states),
            True,
            partial=frozenset(fan.partial),
            ttls=dict(fan.ttls),
        )
        written = await self._persist(
            key, ask.norm, snapshot, bump=False, write_cache=True, values=fan.values
        )
        if written != previous:
            self._notify(ask.norm)

    # -- task plumbing -------------------------------------------------------------------

    def _notify(self, query_norm: str) -> None:
        for listener in list(self._listeners):
            try:
                listener(query_norm)
            except Exception:
                self._log.exception("search listener %r failed for %r", listener, query_norm)

    def _start(self, coro: Coroutine[Any, Any, Any], *, name: str) -> asyncio.Task[Any]:
        # Awaited within the deadline by _settle(), which hands it to BackgroundTasks
        # when it runs past it.
        return asyncio.get_running_loop().create_task(coro, name=name)

    async def _settle(self, task: asyncio.Task[Any], deadline: float, name: str) -> None:
        """Wait for ``task`` until ``deadline``; past it, it finishes in the background."""
        remaining = deadline - asyncio.get_running_loop().time()
        try:
            if remaining > 0 and not task.done():
                await asyncio.wait({task}, timeout=remaining)
        except asyncio.CancelledError:
            self._adopt(task, name)
            raise
        if task.done():
            self._report(task, name)
        else:
            self._adopt(task, name)

    def _adopt(self, task: asyncio.Task[Any], name: str) -> None:
        if task.done():
            self._report(task, name)
            return
        watcher = self._background.spawn(self._watch(task, name), name=name)
        # Only close() cancels background work: take the task down with its watcher.
        watcher.add_done_callback(lambda w: task.cancel() if w.cancelled() else None)

    async def _watch(self, task: asyncio.Task[Any], name: str) -> None:
        try:
            await asyncio.wait({task})
        except asyncio.CancelledError:
            task.cancel()
            raise
        self._report(task, name)

    def _report(self, task: asyncio.Task[Any], name: str) -> None:
        if not task.cancelled() and (exc := task.exception()) is not None:
            self._log.warning("%s failed", name, exc_info=exc)

    def _abandon(self, task: asyncio.Task[Any]) -> None:
        """Cancel a task nobody waits for any more, keeping it referenced until it ends."""
        task.cancel()
        if task.done():
            return
        self._abandoned.add(task)
        task.add_done_callback(self._forget)

    def _forget(self, task: asyncio.Task[Any]) -> None:
        self._abandoned.discard(task)
        if not task.cancelled():
            task.exception()  # retrieved: nobody else will


def _exc(task: asyncio.Task[Any]) -> BaseException | None:
    return asyncio.CancelledError() if task.cancelled() else task.exception()
