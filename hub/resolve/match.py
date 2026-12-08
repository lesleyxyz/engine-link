"""YouTube cross-provider matcher: the ``ytmatch`` resolver (phase 2).

Spotify has no download path at all and Beatport may not either, so a discovered Spotify or
Beatport track becomes playable by finding the same recording on YouTube Music and
downloading that with yt-dlp. For a DJ a wrong version (a radio edit instead of the extended
mix, a live take, a cover, a sped-up upload) is worse than none, so precision beats recall:
below ``min_confidence`` the track simply stays Wanted, with a note saying why.

``prepare(track)`` runs in the chain's background queue, never inside an RPC:

1. Audio already cached for ``track.ref``: done. A fresh negative result for the same track
   (``negative.json`` in the resolver's data dir): ``NotAcquirable`` with its note.
2. Search YouTube Music with this resolver's own ytmusicapi client, never through the
   YouTube discovery provider (its ``search()`` records the user's search history).
   ``build_queries()`` gives the ISRC first, then artists + title + mix, then a looser
   variant. Every query's songs are searched before any plain video, and the search stops
   at the first confident match.
3. ``score()`` every candidate: artist, title, version and duration agreement, hard
   rejections (live, cover, karaoke, sped up, nightcore, 8D, DJ mixes, ...) and small
   bonuses for official songs, Topic channels and ISRC hits. ``best_match()`` picks the
   most confident candidate at or above ``min_confidence``.
4. No confident match: remember it for ``negative_ttl_s`` and raise ``NotAcquirable``. A
   match whose YouTube audio is cached already is linked to ``track.ref``; otherwise it is
   downloaded with ``ytdlp.download_youtube_audio``, stored under ``youtube:<video id>``
   (so the YouTube provider's own ref plays it too) and linked with the match confidence.
   Tracks matching the same video at once share one download.
5. Every decision is appended to ``matches.jsonl`` in the data dir for later review.

YouTube tracks (``youtube_fallback``, on by default) are a fallback here: when the track's
own video cannot be downloaded for good (removed, region-locked, age-gated, ...; the chain
asks this resolver only then, see ``FALLBACK_ORDER``), another upload of the same song is
searched the same way, the failed video left out, and linked to the YouTube track.

``resolve()`` returns None: the ``cache`` resolver serves what this resolver acquired.
"""

from __future__ import annotations

import asyncio
import contextlib
import functools
import hashlib
import json
import locale
import logging
import math
import os
import re
import shutil
import tempfile
import threading
import time
from collections import Counter
from collections.abc import AsyncIterator, Awaitable, Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from difflib import SequenceMatcher
from pathlib import Path
from typing import TYPE_CHECKING, Any, ClassVar, Literal, Protocol

from pydantic import BaseModel, ConfigDict, Field, field_validator

from hub.core.clock import Clock
from hub.core.models import Track
from hub.core.text import normalize_for_match, normalize_query, sanitize
from hub.providers.base import SyncRunner
from hub.providers.youtube.titles import parse_song_title, parse_video_title, split_artists
from hub.resolve import ytdlp
from hub.resolve.base import (
    AcquisitionError,
    AcquisitionFailed,
    AudioCacheAPI,
    AudioSource,
    BaseResolver,
    NotAcquirable,
    ResolverContext,
    StreamHint,
)
from hub.resolve.ytdlp import AcquiredFile, YtDlpSettings

if TYPE_CHECKING:
    import requests

__all__ = [
    "Candidate",
    "MatchOutcome",
    "MatchScore",
    "NegativeCache",
    "YtMatchResolver",
    "YtMatchSettings",
    "YtMusicSearchClient",
    "best_match",
    "build_queries",
    "candidates_from_results",
    "describe_miss",
    "isrc_query",
    "normalize_isrc",
    "rank_matches",
    "score",
]

RESOLVER_ID = "ytmatch"
YOUTUBE_PROVIDER = "youtube"
# YouTube tracks are the ytdlp resolver's job (this one only takes them as a fallback,
# ``youtube_fallback``); Local tracks are owned files already.
EXCLUDED_PROVIDERS = frozenset({"youtube", "local"})
YTDLP_CACHE_DIR = "yt-dlp-cache"  # under the resolver's data dir

# Bump when the scoring rules change: remembered "no match" results from older rules are
# then searched again instead of waiting out their TTL.
MATCHER_VERSION = 2

ResultType = Literal["song", "video"]
SearchFilter = Literal["songs", "videos"]

VIDEO_TYPE_ATV = "MUSIC_VIDEO_TYPE_ATV"  # art track: official audio on an "Artist - Topic" channel
VIDEO_TYPE_OMV = "MUSIC_VIDEO_TYPE_OMV"  # official music video
VIDEO_TYPE_UGC = "MUSIC_VIDEO_TYPE_UGC"  # anyone's upload

# Component weights. Bonuses are added on top of 0.9 x the weighted sum, so a perfect plain
# video tops out at 0.90 while an official song reaches 1.0.
W_ARTIST = 0.25
W_TITLE = 0.30
W_VERSION = 0.15
W_DURATION = 0.30
BASE_SCALE = 0.9
BONUS_SONG = 0.06
BONUS_TOPIC = 0.04
BONUS_OFFICIAL_VIDEO = 0.02
BONUS_ISRC = 0.10

ARTIST_FEATURED_SCORE = 0.85  # only a non-primary artist agrees
TITLE_MIN = 0.88  # SequenceMatcher ratio below which titles disagree
UNKNOWN_DURATION_SCORE = 0.5
VERSION_SIMILAR_SCORE = 0.8  # "Extended Mix" vs "Club Mix", "Radio Edit" vs "Edit"
VERSION_UNVERIFIED_SCORE = 0.55  # one side names a cut, the other is a plain title
MAX_TRACK_S = 20 * 60  # longer candidates are DJ mixes or compilations
MIN_UNKNOWN_S = 60.0  # without a reference duration, shorter candidates are clips
MAX_QUERY_LEN = 150
MAX_LABEL_LEN = 120

_ISRC_RE = re.compile(r"^[A-Z]{2}[A-Z0-9]{3}\d{7}$")
_VIDEO_ID_RE = re.compile(r"^[A-Za-z0-9_-]{11}$")
_CLOCK_RE = re.compile(r"^(?:(\d+):)?(\d{1,2}):(\d{2})$")
_NONWORD_RE = re.compile(r"[\W_]+")
_TOPIC_RE = re.compile(r"^(?P<artist>.*\S)\s+-\s+Topic$", re.IGNORECASE)
_VEVO_RE = re.compile(r"(?<=\S)\s*VEVO$", re.IGNORECASE)

# --------------------------------------------------------------------------------------
# Settings and models
# --------------------------------------------------------------------------------------


class YtMatchSettings(BaseModel):
    """The ``[resolvers.ytmatch]`` section."""

    model_config = ConfigDict(extra="forbid")

    # Providers whose tracks are matched. Empty: every provider except youtube and local.
    providers: list[str] = Field(default_factory=list)
    min_confidence: float = Field(default=0.82, ge=0.0, le=1.0)
    # Hard limit when both durations are known.
    duration_tolerance_s: float = Field(default=3.0, ge=0.0)
    # Spotify export tracks carry no duration. Off: such a track only matches on an ISRC
    # hit or a near-exact artist + title + version agreement.
    allow_unknown_duration: bool = False
    search_limit: int = Field(default=10, ge=1, le=50)
    include_videos: bool = True  # also consider plain videos, ranked below official songs
    negative_ttl_s: float = Field(default=7 * 24 * 3600, ge=0.0)
    language: str = "en"
    force_ipv4: bool = False  # also applied to the downloads
    # A YouTube track whose own video is gone for good: try another upload of the song.
    youtube_fallback: bool = True
    download: YtDlpSettings = Field(default_factory=YtDlpSettings)

    @field_validator("language")
    @classmethod
    def _known_language(cls, value: str) -> str:
        # ytmusicapi rejects other languages on every search; a typo should disable the
        # resolver at start instead of failing each job as a "transient" error.
        supported = _ytmusic_languages()
        if supported and value not in supported:
            raise ValueError(f"unsupported language {value!r}; one of {', '.join(supported)}")
        return value


@functools.cache
def _ytmusic_languages() -> tuple[str, ...]:
    try:
        from ytmusicapi.constants import SUPPORTED_LANGUAGES
    except Exception:  # an unexpected ytmusicapi layout: let ytmusicapi itself judge
        return ()
    return tuple(sorted(SUPPORTED_LANGUAGES))


class Candidate(BaseModel):
    """One YouTube Music search result, reduced to what matching needs."""

    model_config = ConfigDict(frozen=True)

    video_id: str
    title: str
    artists: tuple[str, ...] = ()
    album: str | None = None
    duration_s: float | None = None
    result_type: ResultType = "song"
    channel: str | None = None  # the uploading channel when known (a label, a fan, "X - Topic")
    from_isrc_query: bool = False  # the top result of the ISRC search
    video_type: str | None = None  # ytmusicapi's MUSIC_VIDEO_TYPE_ATV / _OMV / _UGC


class MatchScore(BaseModel):
    candidate: Candidate
    confidence: float  # 0..1; 0 when rejected
    reasons: list[str] = Field(default_factory=list)  # rejection reasons first
    rejected: bool = False
    duration_delta_s: float | None = None


@dataclass
class MatchOutcome:
    """What one search-and-score pass found (``YtMatchResolver.find_match``)."""

    queries: list[str] = field(default_factory=list)
    scores: list[MatchScore] = field(default_factory=list)  # every candidate, search order
    ranked: list[MatchScore] = field(default_factory=list)  # confident ones, best first

    @property
    def best(self) -> MatchScore | None:
        return self.ranked[0] if self.ranked else None


# --------------------------------------------------------------------------------------
# Queries
# --------------------------------------------------------------------------------------

_ORIGINAL_MIXES = frozenset({"original mix", "original", "original version"})


def normalize_isrc(value: str | None) -> str | None:
    """``"us-rc1-17-00001"`` -> ``"USRC11700001"``; None unless it is a valid ISRC."""
    if not value:
        return None
    code = re.sub(r"[\s-]+", "", value).upper()
    return code if _ISRC_RE.match(code) else None


def isrc_query(isrc: str | None) -> str | None:
    # Quoted: YouTube Music then returns the song carrying this ISRC instead of a page
    # of unrelated results.
    code = normalize_isrc(isrc)
    return f'"{code}"' if code else None


def build_queries(track: Track) -> list[str]:
    """Search queries for ``track``, most specific first: the ISRC (YouTube Music search
    sometimes hits the exact song by ISRC), then artists + title + mix ("Original Mix" left
    out), then the first artist + title. Sanitized and deduplicated."""
    queries: list[str] = []
    seen: set[str] = set()

    def add(text: str | None) -> None:
        query = sanitize(text, max_len=MAX_QUERY_LEN)
        key = normalize_query(query)
        if query and key not in seen:
            seen.add(key)
            queries.append(query)

    add(isrc_query(track.isrc))
    base, mixes, _ = _track_title_parts(track)
    artists = _distinct([sanitize(a) for a in track.artists])[:2]
    mix = _query_mix(mixes, track.remixers)
    add(" ".join([*artists, base, mix]))
    add(" ".join([*artists[:1], base]))
    return queries


def _track_title_parts(track: Track) -> tuple[str, list[str], list[str]]:
    """The base title (no mix, featuring credit or decoration), the version strings and
    the artists featured in the title."""
    parsed = parse_song_title(track.title)
    base, extra = _split_base(parsed.title)
    mixes = _distinct([m for m in (sanitize(track.mix), sanitize(parsed.mix), *extra) if m])
    return base or sanitize(track.title), mixes, parsed.artists


def _query_mix(mixes: Sequence[str], remixers: Sequence[str]) -> str:
    mix = next((m for m in mixes if normalize_query(m) not in _ORIGINAL_MIXES), "")
    if not mix:
        return ""
    folded = normalize_for_match(mix)
    missing = [
        r for r in (sanitize(x) for x in remixers) if r and normalize_for_match(r) not in folded
    ]
    return " ".join([*missing, mix])


def _distinct(values: Iterable[str]) -> list[str]:
    seen: set[str] = set()
    out: list[str] = []
    for value in values:
        key = value.casefold()
        if value and key not in seen:
            seen.add(key)
            out.append(value)
    return out


# --------------------------------------------------------------------------------------
# Text analysis
# --------------------------------------------------------------------------------------

# Version words joined into one token before anything else looks at them.
_COMPOUNDS: tuple[tuple[re.Pattern[str], str], ...] = (
    (re.compile(r"\bre ?edit(?:ed|s)?\b"), "reedit"),
    (re.compile(r"\bre ?work(?:ed|s)?\b"), "rework"),
    (re.compile(r"\bre ?mix(?:ed|es)?\b|\brmx\b"), "remix"),
    (re.compile(r"\bre ?fix\b"), "refix"),
    (re.compile(r"\bre ?ma(?:ke|de)\b"), "remake"),
    (re.compile(r"\bre ?master(?:ed)?\b"), "remaster"),
    (re.compile(r"\bmash ?up\b"), "mashup"),
    (re.compile(r"\ba ?cc?ap+el+a\b"), "acapella"),
    (re.compile(r"\bsped ?up\b|\bspeed ?up\b"), "spedup"),
    (re.compile(r"\bbass ?boost(?:ed)?\b"), "bassboosted"),
)

# Versions a DJ never wants unless the track itself says so. Matched on folded text of the
# candidate's title, album, channel and artists; counted, so a song that is called "Live
# Forever" is not a live recording, but "Live Forever (Live at Wembley)" is.
_PENALTIES: tuple[tuple[str, re.Pattern[str]], ...] = (
    (
        "live recording",
        re.compile(
            r"\blive\b|\bunplugged\b|\bin concert\b|\bboiler room\b|\btomorrowland\b"
            r"|\b(?:dj|live) set\b"
        ),
    ),
    ("cover version", re.compile(r"\bcover(?:s|ed)?\b|\btribute\b")),
    ("karaoke", re.compile(r"\bkaraoke\b|\bsing ?along\b")),
    ("instrumental", re.compile(r"\binstrumental\b|\binst\b")),
    ("acapella", re.compile(r"\bacapella\b|\bvocals? only\b")),
    ("sped up", re.compile(r"\bspedup\b|\bsped\b")),
    ("slowed", re.compile(r"\bslowed\b|\bdaycore\b")),
    ("reverb", re.compile(r"\breverb\b")),
    ("nightcore", re.compile(r"\bnightcore\b")),
    ("8D audio", re.compile(r"\b(?:3|8|16)d\b|\bsurround\b|\bspatial\b")),
    ("bass boosted", re.compile(r"\bbassboosted\b")),
    ("pitch-shifted", re.compile(r"\bpitch(?:ed)?\b|\b(?:432|528) ?hz\b")),
    ("reversed", re.compile(r"\breversed?\b")),
    ("full album", re.compile(r"\bfull (?:album|ep)\b|\bcomplete album\b")),
    (
        "DJ mix or compilation",
        re.compile(
            r"\bmixed\b|\bdj mix\b|\bcontinuous mix\b|\bmegamix\b|\bminimix\b|\bmixtape\b"
            r"|\bmedley\b|\bnon ?stop\b|\bmashup\b|\b\d+ ?(?:hours?|hrs?)\b|\bloop(?:ed)?\b"
        ),
    ),
    ("reaction video", re.compile(r"\breact(?:s|ion|ions|ing)?\b")),
    (
        "tutorial or remake",
        re.compile(
            r"\btutorial\b|\bhow to\b|\bremake\b|\bableton\b|\bfl studio\b|\blogic pro\b"
            r"|\btemplate\b|\bmidi\b|\bpreview\b|\bsnippet\b|\bteaser\b|\bstems?\b"
            r"|\b(?:basses|bass|drums|fx|synths?) only\b|\bremix (?:kit|parts)\b|\bdj tools?\b"
        ),
    ),
    (
        "acoustic or orchestral version",
        re.compile(
            r"\bacoustic\b|\bpiano (?:version|cover|variations?)\b|\borchestra(?:l)?\b"
            r"|\bsymphon(?:y|ic)\b"
        ),
    ),
    ("workout edit", re.compile(r"\bworkout\b|\bfitness\b|\b\d{2,3} ?bpm\b")),
    (
        "dance video",
        re.compile(r"\bchoreograph\w*\b|\bdance (?:cover|video|tutorial|practice)\b|\bshuffle\b"),
    ),
    ("chopped and screwed", re.compile(r"\bchopped\b|\bscrewed\b")),
    ("demo or reprise", re.compile(r"\bdemo\b|\breprise\b")),
)

# Length of a cut. LONG and SHORT cuts never stand in for each other.
_LENGTH_WORDS = {
    "extended": "extended",
    "ext": "extended",
    "long": "extended",
    "club": "club",
    "radio": "radio",
    "short": "radio",
    "single": "radio",
    "edit": "edit",
}
_LONG = frozenset({"extended", "club"})
_SHORT = frozenset({"radio", "edit"})
# Content versions: these must agree exactly. Someone else's rework is a "remix".
_KIND_WORDS = {
    "remix": "remix",
    "rework": "remix",
    "flip": "remix",
    "refix": "remix",
    "bootleg": "remix",
    "reedit": "remix",
    "dub": "dub",
    "vip": "vip",
}
# Words in a version string that name neither a cut nor a person.
_NEUTRAL_WORDS = frozenset(
    """
    original mix mixes version edition remaster album main vocal vocals explicit clean dirty
    stereo mono feat ft featuring with the a an and of by at in on from for to official audio
    video lp ep cut intro outro full new alternate alternative alt part pt
    """.split()
)
_CUT_WORDS = frozenset({"mix", "mixes", "version", *_LENGTH_WORDS, *_KIND_WORDS})
_ARTIST_STOP = frozenset({"the", "and"})
# Bracket groups or " - " tails made only of these words say nothing about the recording:
# "(Remastered 2009)", "[Mono]", "- Bonus Track". The title parser keeps them in the title.
_DECOR_WORDS = frozenset(
    """
    remaster mono stereo bonus track deluxe edition digital digitally anniversary expanded
    version hd hq explicit clean
    """.split()
)
_BRACKET_RE = re.compile(r"\s*[(\[]([^()\[\]]*)[)\]]")
_DASH_TAIL_RE = re.compile(r"\s+[-–—]\s+([^-–—]+)$")
_YEAR_RE = re.compile(r"(?:19|20)\d\d")
# Parts are compared by number, however they are spelled: "Pt. II" and "Part 2" agree.
_PART_ALIASES = {"pt": "part", "vol": "volume"}
_PART_WORDS = frozenset({"part", "volume", "chapter"})
_ROMAN = {
    numeral: str(value)
    for value, numeral in enumerate(
        "i ii iii iv v vi vii viii ix x xi xii xiii xiv xv xvi xvii xviii xix xx".split(), 1
    )
}


@dataclass(frozen=True, slots=True)
class _Version:
    length: frozenset[str]  # cut: extended / club / radio / edit
    kinds: frozenset[str]  # content: remix / dub / vip
    names: frozenset[str]  # remixer or editor words
    label: str  # the version text, for reasons

    @property
    def plain(self) -> bool:
        return not (self.length or self.kinds or self.names)


def _fold(text: str | None) -> str:
    """Case, accents and punctuation folded, version compounds joined (``"Re-Edit"`` ->
    ``"reedit"``). NFKD also turns stylised Unicode letters into plain ones."""
    folded = _NONWORD_RE.sub(" ", normalize_query(text))
    for pattern, replacement in _COMPOUNDS:
        folded = pattern.sub(replacement, folded)
    return " ".join(folded.split())


def _words(texts: Iterable[str | None]) -> frozenset[str]:
    out: set[str] = set()
    for text in texts:
        out.update(_fold(text).split())
    return frozenset(out)


def _contains(haystack: str, needle: str) -> bool:
    return bool(needle) and f" {needle} " in f" {haystack} "


def _is_decor(text: str) -> bool:
    # A year ("Remastered 2009") is decoration; any other number ("(2)") may be a part.
    words = _fold(text).split()
    return bool(words) and all(w in _DECOR_WORDS or _YEAR_RE.fullmatch(w) for w in words)


def _split_base(title: str) -> tuple[str, list[str]]:
    """Separate what the title parser leaves in a title: neutral decorations are dropped
    (``"Insomnia (Remastered 2009)"`` -> ``"Insomnia"``) and groups naming an unwanted
    version become version strings (``"Cola (Live at Printworks)"`` -> ``"Cola"``,
    ``["Live at Printworks"]``), so titles compare alone and versions are judged apart."""
    versions: list[str] = []

    def bracket(match: re.Match[str]) -> str:
        body = match.group(1)
        if _is_decor(body):
            return ""
        if _penalty_hits(_fold(body)):
            versions.append(sanitize(body))
            return ""
        return match.group(0)

    text = _BRACKET_RE.sub(bracket, title)
    tail = _DASH_TAIL_RE.search(text)
    if tail is not None:
        body = tail.group(1)
        if _is_decor(body):
            text = text[: tail.start()]
        elif _penalty_hits(_fold(body)):
            versions.append(sanitize(body))
            text = text[: tail.start()]
    return " ".join(text.split()), versions


def _penalty_hits(folded: str) -> Counter[str]:
    hits: Counter[str] = Counter()
    for name, pattern in _PENALTIES:
        found = len(pattern.findall(folded))
        if found:
            hits[name] = found
    return hits


def _penalty_counts(texts: Iterable[str | None], base: str) -> Counter[str]:
    """Penalty words across ``texts``, not counting those of the song's own title."""
    base_folded = _fold(base)
    base_hits = _penalty_hits(base_folded) if base_folded else Counter()
    total: Counter[str] = Counter()
    for text in texts:
        folded = _fold(text)
        if not folded:
            continue
        hits = _penalty_hits(folded)
        if _contains(folded, base_folded):
            hits.subtract(base_hits)
        total.update({name: n for name, n in hits.items() if n > 0})
    return total


def _version(texts: Iterable[str | None]) -> _Version:
    labels: list[str] = []
    length: set[str] = set()
    kinds: set[str] = set()
    names: set[str] = set()
    named_cut = False
    for text in texts:
        clean = sanitize(text)
        folded = _fold(clean)
        if not folded or folded in _ORIGINAL_MIXES:
            continue
        labels.append(clean)
        for _, pattern in _PENALTIES:  # judged separately, by the penalty counts
            folded = pattern.sub(" ", folded)
        words = folded.split()
        named_cut = named_cut or any(w in _CUT_WORDS for w in words)
        for word in words:
            if word in _LENGTH_WORDS:
                length.add(_LENGTH_WORDS[word])
            elif word in _KIND_WORDS:
                kinds.add(_KIND_WORDS[word])
            elif word not in _NEUTRAL_WORDS and len(word) > 1 and not word.isdigit():
                names.add(word)
    if names and named_cut and not kinds:
        # "Roosevelt Extended Mix", "Rossi Edit": someone else's version of the song. A
        # venue ("Live at Printworks") names no cut and stays a plain name.
        kinds.add("remix")
    return _Version(frozenset(length), frozenset(kinds), frozenset(names), " / ".join(labels))


def _artist_key(name: str) -> str:
    return "".join(w for w in normalize_for_match(name).split() if w not in _ARTIST_STOP)


def _artist_keys(names: Iterable[str | None]) -> frozenset[str]:
    keys: set[str] = set()
    for name in names:
        if not name:
            continue
        for part in (name, *split_artists(name)):
            key = _artist_key(part)
            if key:
                keys.add(key)
    return frozenset(keys)


def _channel_artist(channel: str | None) -> str | None:
    name = sanitize(channel)
    topic = _TOPIC_RE.match(name)
    if topic:
        return topic.group("artist")
    return _VEVO_RE.sub("", name).strip() or None


def _is_topic(candidate: Candidate) -> bool:
    if candidate.video_type == VIDEO_TYPE_ATV:
        return True
    return bool(candidate.channel and _TOPIC_RE.match(sanitize(candidate.channel)))


def _title_key(text: str) -> str:
    """Folded title words. "&" is punctuation to normalize_for_match, so "and" goes too;
    part numbers are written one way ("Pt. II" -> "part 2"). A lone "i", "v" or "x" is a
    numeral only right after a part word, so "I Remember" keeps its pronoun."""
    words: list[str] = []
    for word in normalize_for_match(text).split():
        if word == "and":
            continue
        word = _PART_ALIASES.get(word, word)
        numeral = _ROMAN.get(word)
        if numeral is not None and (len(word) > 1 or (words and words[-1] in _PART_WORDS)):
            word = numeral
        elif word.isdecimal():
            word = word.lstrip("0") or "0"
        words.append(word)
    return " ".join(words)


def _numbers(key: str) -> Counter[str]:
    return Counter(w for w in key.split() if w.isdecimal())


def _title_score(track_base: str, candidate_base: str) -> float:
    a, b = _title_key(track_base), _title_key(candidate_base)
    if not a or not b:
        return 0.0
    if a == b or a.replace(" ", "") == b.replace(" ", ""):
        return 1.0
    if _numbers(a) != _numbers(b):
        # "Pt. 1" and "Pt. 2", "Song 2" and "Song 3": a character apart, different tracks.
        return 0.0
    return SequenceMatcher(None, a, b, autojunk=False).ratio()


def _mmss(seconds: float) -> str:
    total = round(seconds)
    return f"{total // 60}:{total % 60:02d}"


def _track_seconds(track: Track) -> float | None:
    if track.duration_ms is None or track.duration_ms <= 0:
        return None
    return track.duration_ms / 1000


@dataclass(frozen=True, slots=True)
class _TrackInfo:
    base: str
    version: _Version
    primary: frozenset[str]
    others: frozenset[str]
    words: frozenset[str]
    penalties: Counter[str]  # everything the track says about itself
    explicit: Counter[str]  # only what its title and mix say
    seconds: float | None

    @classmethod
    def of(cls, track: Track) -> _TrackInfo:
        base, mixes, featured = _track_title_parts(track)
        primary = _artist_keys(track.artists[:1])
        others = _artist_keys([*track.artists[1:], *featured, *track.remixers]) - primary
        everything = [track.title, track.mix, track.album, *track.artists, *track.remixers]
        return cls(
            base=base,
            version=_version(mixes),
            primary=primary,
            others=others,
            words=_words(everything),
            penalties=_penalty_counts(everything, base),
            explicit=_penalty_counts([track.title, track.mix], base),
            seconds=_track_seconds(track),
        )


def _compare_versions(
    want: _Version, got: _Version, track_words: frozenset[str], candidate_words: frozenset[str]
) -> tuple[Literal["agree", "similar", "unverified", "conflict"], float, str]:
    want_label = want.label or "original"
    got_label = got.label or "plain title"
    if want.names - candidate_words:
        return "conflict", 0.0, f"not the {want_label} version"
    if got.names - track_words:
        return "conflict", 0.0, f"different version: {got_label}"
    if got.kinds - want.kinds:
        return "conflict", 0.0, f"candidate is a {'/'.join(sorted(got.kinds))} ({got_label})"
    if want.kinds - got.kinds:
        return "conflict", 0.0, f"not the {want_label} version"
    if want.length == got.length:
        return "agree", 1.0, f"version agrees ({want_label})"
    if not want.length or not got.length:
        return (
            "unverified",
            VERSION_UNVERIFIED_SCORE,
            f"version unverified: {got_label} for {want_label}",
        )
    if (want.length <= _LONG and got.length <= _SHORT) or (
        want.length <= _SHORT and got.length <= _LONG
    ):
        return "conflict", 0.0, f"{got_label} is not the {want_label}"
    return "similar", VERSION_SIMILAR_SCORE, f"similar version: {got_label} for {want_label}"


# --------------------------------------------------------------------------------------
# Scoring
# --------------------------------------------------------------------------------------


def score(
    track: Track,
    candidate: Candidate,
    settings: YtMatchSettings,
    *,
    isrc_proves_version: bool = True,
) -> MatchScore:
    """How sure we are that ``candidate`` is the same recording as ``track``.

    - Artist: a track artist must equal (accent, case and punctuation folded) one of the
      candidate's artists, an artist parsed from a video title, or the channel minus
      " - Topic". Extra featured artists on either side are tolerated.
    - Title: the base titles (no mix, featuring credit or decoration) must agree.
    - Version: the track's mix must agree with the candidate's. Remixes, dubs, VIPs and
      named edits must match exactly; "Extended Mix" never stands in for "Radio Edit"; a
      plain title against a named cut ("Extended Mix" vs plain, original vs "Radio Edit")
      is only accepted when the durations prove it.
    - Duration: beyond ``duration_tolerance_s`` the candidate is rejected; unknown durations
      follow ``allow_unknown_duration``.
    - Live, cover, karaoke, instrumental, acapella, sped up, slowed, reverb, nightcore, 8D,
      bass boosted, pitched, full albums, DJ mixes (or anything over 20 min), reactions and
      tutorials are rejected unless the track says the same.
    - Bonuses: an official song (+0.06), a Topic channel (+0.04) or official video (+0.02),
      and the top hit of the ISRC search (+0.10).

    ``isrc_proves_version=False``: an ISRC hit does not stand in for the duration proof of
    an unverified version. Beatport gives every version of a recording (Original, Extended,
    Radio Edit) the same ISRC, so there the ISRC says nothing about the version.
    """
    t = _TrackInfo.of(track)
    if candidate.result_type == "song":
        parsed = parse_song_title(candidate.title)
    else:
        parsed = parse_video_title(candidate.title, candidate.channel)
    c_base, c_extra = _split_base(parsed.title)
    c_base = c_base or sanitize(candidate.title)
    c_version = _version([parsed.mix, *c_extra])
    c_keys = _artist_keys([*candidate.artists, *parsed.artists, _channel_artist(candidate.channel)])
    c_fields = [candidate.title, candidate.album, candidate.channel, *candidate.artists]
    c_words = _words(c_fields)

    rejections: list[str] = []
    reasons: list[str] = []

    if t.primary & c_keys:
        artist = 1.0
        reasons.append("artist agrees")
    elif t.others & c_keys:
        artist = ARTIST_FEATURED_SCORE
        reasons.append("a featured artist agrees")
    else:
        artist = 0.0
        rejections.append("artist mismatch")

    title = _title_score(t.base, c_base)
    if title >= 1.0:
        reasons.append("title agrees")
    elif title >= TITLE_MIN:
        reasons.append(f"title similar ({title:.2f})")
    else:
        rejections.append(f"title mismatch ({c_base})")

    c_penalties = _penalty_counts(c_fields, t.base)
    for name, _ in _PENALTIES:
        if c_penalties[name] > t.penalties[name]:
            rejections.append(name)
        elif t.explicit[name] > c_penalties[name]:
            rejections.append(f"not the {name}")

    verdict, version, why = _compare_versions(t.version, c_version, t.words, c_words)
    (rejections if verdict == "conflict" else reasons).append(why)

    c_seconds = candidate.duration_s if candidate.duration_s and candidate.duration_s > 0 else None
    tolerance = settings.duration_tolerance_s
    delta: float | None = None
    if c_seconds is not None and c_seconds > MAX_TRACK_S and (t.seconds or 0) <= MAX_TRACK_S:
        rejections.append(f"{_mmss(c_seconds)} long: a DJ mix or compilation")
    if t.seconds is not None and c_seconds is not None:
        delta = round(abs(t.seconds - c_seconds), 3)
        if delta > tolerance:
            rejections.append(
                f"duration {_mmss(c_seconds)} vs {_mmss(t.seconds)} (off by {delta:.0f} s)"
            )
        duration = 1.0 - 0.3 * (delta / tolerance) if tolerance > 0 else 1.0
        reasons.append(f"duration within {delta:.1f} s")
    else:
        duration = UNKNOWN_DURATION_SCORE
        reasons.append("duration unknown")
        if t.seconds is None and c_seconds is not None and c_seconds < MIN_UNKNOWN_S:
            rejections.append(f"{_mmss(c_seconds)} is too short for a full track")

    proven = delta is not None and delta <= tolerance
    isrc_hit = candidate.from_isrc_query and artist > 0 and title >= TITLE_MIN
    near_exact = artist == 1.0 and title == 1.0 and verdict == "agree"
    if (
        verdict in ("unverified", "similar")
        and not proven
        and not (isrc_hit and isrc_proves_version)
    ):
        rejections.append("version not proven by duration")
    if delta is None and not settings.allow_unknown_duration and not (isrc_hit or near_exact):
        rejections.append("duration unknown and no ISRC hit or exact artist, title and version")

    bonus = 0.0
    if candidate.result_type == "song":
        bonus += BONUS_SONG
        reasons.append("official song")
    if _is_topic(candidate):
        bonus += BONUS_TOPIC
        reasons.append("Topic channel")
    elif candidate.video_type == VIDEO_TYPE_OMV:
        bonus += BONUS_OFFICIAL_VIDEO
        reasons.append("official video")
    if isrc_hit:
        bonus += BONUS_ISRC
        reasons.append("ISRC search hit")

    if rejections:
        return MatchScore(
            candidate=candidate,
            confidence=0.0,
            reasons=rejections + reasons,
            rejected=True,
            duration_delta_s=delta,
        )
    weighted = W_ARTIST * artist + W_TITLE * title + W_VERSION * version + W_DURATION * duration
    confidence = round(min(1.0, max(0.0, BASE_SCALE * weighted + bonus)), 4)
    return MatchScore(
        candidate=candidate, confidence=confidence, reasons=reasons, duration_delta_s=delta
    )


def _rank_key(item: tuple[int, MatchScore]) -> tuple[float, int, float, int]:
    index, s = item
    delta = s.duration_delta_s if s.duration_delta_s is not None else math.inf
    return (-s.confidence, 0 if s.candidate.result_type == "song" else 1, delta, index)


def rank_scores(scores: Sequence[MatchScore], settings: YtMatchSettings) -> list[MatchScore]:
    """The confident, non-rejected scores, best first. Ties: songs before videos, then the
    smaller duration difference, then search order."""
    keep = [
        (i, s)
        for i, s in enumerate(scores)
        if not s.rejected and s.confidence >= settings.min_confidence
    ]
    return [s for _, s in sorted(keep, key=_rank_key)]


def rank_matches(
    track: Track, candidates: Sequence[Candidate], settings: YtMatchSettings
) -> list[MatchScore]:
    return rank_scores([score(track, c, settings) for c in candidates], settings)


def best_match(
    track: Track, candidates: Sequence[Candidate], settings: YtMatchSettings
) -> MatchScore | None:
    """The most confident non-rejected candidate at or above ``min_confidence``."""
    ranked = rank_matches(track, candidates, settings)
    return ranked[0] if ranked else None


def candidate_track(candidate: Candidate) -> Track:
    """A YouTube Music result as the YouTube track it is: the upload's own title, artists
    and mix (its audio is stored, named and tagged under ``youtube:<video id>``)."""
    if candidate.result_type == "song":
        parsed = parse_song_title(candidate.title)
    else:
        parsed = parse_video_title(candidate.title, candidate.channel)
    artists = list(candidate.artists) if candidate.result_type == "song" else []
    return Track(
        provider=YOUTUBE_PROVIDER,
        key=candidate.video_id,
        title=parsed.title or candidate.title,
        artists=artists or parsed.artists or list(candidate.artists),
        mix=parsed.mix,
        album=candidate.album,
        duration_ms=round(candidate.duration_s * 1000) if candidate.duration_s else None,
    )


def _label(candidate: Candidate) -> str:
    artists = ", ".join(candidate.artists)
    text = f"{artists} - {candidate.title}" if artists else candidate.title
    return sanitize(text, max_len=MAX_LABEL_LEN)


def describe_miss(scores: Sequence[MatchScore]) -> str:
    """The Wanted note when nothing is confident enough."""
    if not scores:
        return "no YouTube Music results"
    viable = [s for s in scores if not s.rejected]
    if viable:
        best = max(viable, key=lambda s: s.confidence)
        return f"no confident YouTube match (best {best.confidence:.2f}: {_label(best.candidate)})"
    first = scores[0]
    why = first.reasons[0] if first.reasons else "rejected"
    return (
        f"no confident YouTube match ({len(scores)} candidates rejected; first: "
        f"{_label(first.candidate)}: {why})"
    )


# --------------------------------------------------------------------------------------
# ytmusicapi results
# --------------------------------------------------------------------------------------

_FILTER_TYPES: dict[SearchFilter, ResultType] = {"songs": "song", "videos": "video"}


def candidates_from_results(
    results: Sequence[Any],
    *,
    result_type: ResultType,
    from_isrc_query: bool = False,
    limit: int | None = None,
) -> list[Candidate]:
    """Map ``YTMusic.search(..., filter="songs" | "videos")`` rows to candidates, in order.

    Rows without a usable video id or title, greyed-out rows and podcast episodes are
    skipped; duplicates keep the first. With ``from_isrc_query`` only the top row is
    marked as the ISRC hit.
    """
    out: list[Candidate] = []
    seen: set[str] = set()
    for item in results:
        if not isinstance(item, Mapping):
            continue
        candidate = _candidate(item, result_type)
        if candidate is None or candidate.video_id in seen:
            continue
        if from_isrc_query and not out:
            candidate = candidate.model_copy(update={"from_isrc_query": True})
        seen.add(candidate.video_id)
        out.append(candidate)
        if limit is not None and len(out) >= limit:
            break
    return out


def _candidate(item: Mapping[str, Any], default_type: ResultType) -> Candidate | None:
    video_id = item.get("videoId")
    if not isinstance(video_id, str) or not _VIDEO_ID_RE.match(video_id):
        return None
    title = sanitize(item.get("title") if isinstance(item.get("title"), str) else None)
    if not title or item.get("isAvailable") is False:
        return None
    video_type = item.get("videoType") if isinstance(item.get("videoType"), str) else None
    if video_type and ("EPISODE" in video_type or "PODCAST" in video_type):
        return None
    raw_type = item.get("resultType")
    if raw_type is None:
        result_type = default_type
    elif raw_type in ("song", "video"):
        result_type = raw_type
    else:
        return None
    artists: list[str] = []
    raw_artists = item.get("artists")
    for artist in raw_artists if isinstance(raw_artists, list) else []:
        name = artist.get("name") if isinstance(artist, Mapping) else None
        if isinstance(name, str) and sanitize(name):
            artists.append(sanitize(name))
    album = item.get("album")
    album_name = (
        sanitize(album.get("name"))
        if isinstance(album, Mapping) and isinstance(album.get("name"), str)
        else ""
    )
    # A plain upload's first "artist" is the uploading channel; official videos and art
    # tracks list the credited artists instead.
    channel = (
        artists[0]
        if result_type == "video" and video_type not in (VIDEO_TYPE_ATV, VIDEO_TYPE_OMV) and artists
        else None
    )
    return Candidate(
        video_id=video_id,
        title=title,
        artists=tuple(artists),
        album=album_name or None,
        duration_s=_duration_s(item),
        result_type=result_type,
        channel=channel,
        video_type=video_type,
    )


def _duration_s(item: Mapping[str, Any]) -> float | None:
    seconds = item.get("duration_seconds")
    if isinstance(seconds, int | float) and not isinstance(seconds, bool) and seconds > 0:
        return float(seconds)
    duration = item.get("duration")
    match = _CLOCK_RE.match(duration.strip()) if isinstance(duration, str) else None
    if match is None:
        return None
    hours, minutes, secs = (int(g) if g else 0 for g in match.groups())
    total = hours * 3600 + minutes * 60 + secs
    return float(total) if total > 0 else None


# --------------------------------------------------------------------------------------
# YouTube Music client
# --------------------------------------------------------------------------------------

# An IPv6 socket cannot bind an IPv4 address, so urllib3 skips every AAAA record and
# connects over IPv4 (yt-dlp's source_address="0.0.0.0" trick), for this session only.
IPV4_SOURCE = ("0.0.0.0", 0)


class SearchClient(Protocol):
    """Blocking YouTube Music search; ``search`` runs in a worker thread."""

    def search(self, query: str, filter: SearchFilter, limit: int) -> list[Any]: ...

    def close(self) -> None: ...


def create_ytmusic(language: str, session: requests.Session) -> Any:
    """Build the ytmusicapi client. Tests monkeypatch this."""
    from ytmusicapi import YTMusic

    return YTMusic(language=language, requests_session=session)


class YtMusicSearchClient:
    """This resolver's own unauthenticated ytmusicapi client, created on first use.

    Separate from the YouTube discovery provider's client on purpose: that provider records
    every search in the user's Search History.
    """

    def __init__(self, *, language: str, timeout_s: float, force_ipv4: bool = False) -> None:
        self.language = language
        self.timeout_s = timeout_s
        self.force_ipv4 = force_ipv4
        self._client: Any = None
        self._session: requests.Session | None = None
        self._lock = threading.Lock()

    def search(self, query: str, filter: SearchFilter, limit: int) -> list[Any]:
        client = self._get_client()
        try:
            results = client.search(query, filter=filter, limit=limit)
        except Exception:
            # A failed first request can leave ytmusicapi with a half-initialised visitor
            # id; start over with a fresh client next time.
            self._reset(client)
            raise
        if not isinstance(results, list):
            raise TypeError(f"ytmusicapi returned {type(results).__name__}, not a list")
        return results

    def close(self) -> None:
        with self._lock:
            session, self._client, self._session = self._session, None, None
        if session is not None:
            session.close()

    def _get_client(self) -> Any:
        with self._lock:
            if self._client is None:
                session = make_session(timeout_s=self.timeout_s, force_ipv4=self.force_ipv4)
                try:
                    self._client = _preserving_locale(
                        functools.partial(create_ytmusic, self.language, session)
                    )
                except BaseException:
                    session.close()
                    raise
                self._session = session
            return self._client

    def _reset(self, client: Any) -> None:
        # Another thread may still be using the old session; the GC closes it.
        with self._lock:
            if self._client is client:
                self._client, self._session = None, None


def make_session(*, timeout_s: float, force_ipv4: bool) -> requests.Session:
    """A requests session with a default timeout (ytmusicapi passes none) and, if asked,
    IPv4-only connections. Nothing in urllib3 or socket is patched globally."""
    session_cls, adapter_cls = _session_classes()
    session = session_cls(timeout=(min(5.0, timeout_s), timeout_s))
    if force_ipv4:
        adapter = adapter_cls()
        session.mount("https://", adapter)
        session.mount("http://", adapter)
    return session


@functools.cache
def _session_classes() -> tuple[type[Any], type[Any]]:
    import requests
    from requests.adapters import HTTPAdapter

    class TimeoutSession(requests.Session):
        def __init__(self, timeout: float | tuple[float, float]) -> None:
            super().__init__()
            self.default_timeout = timeout

        def request(self, method: Any, url: Any, *args: Any, **kwargs: Any) -> Any:
            # timeout is the 7th positional parameter after url; only fill it in when the
            # caller passed none.
            if len(args) < 7 and kwargs.get("timeout") is None:
                kwargs["timeout"] = self.default_timeout
            return super().request(method, url, *args, **kwargs)

    class IPv4Adapter(HTTPAdapter):
        def init_poolmanager(
            self, connections: int, maxsize: int, block: bool = False, **pool_kwargs: Any
        ) -> None:
            pool_kwargs["source_address"] = IPV4_SOURCE
            super().init_poolmanager(connections, maxsize, block=block, **pool_kwargs)

        def proxy_manager_for(self, proxy: str, **proxy_kwargs: Any) -> Any:
            proxy_kwargs.setdefault("source_address", IPV4_SOURCE)
            return super().proxy_manager_for(proxy, **proxy_kwargs)

    return TimeoutSession, IPv4Adapter


def _preserving_locale[T](fn: Callable[[], T]) -> T:
    # YTMusic.__init__ calls locale.setlocale(LC_ALL, language), which is process-wide;
    # put the hub's locale back afterwards.
    try:
        saved: str | None = locale.setlocale(locale.LC_ALL)
    except locale.Error:
        saved = None
    try:
        return fn()
    finally:
        if saved is not None:
            with contextlib.suppress(locale.Error, ValueError):
                locale.setlocale(locale.LC_ALL, saved)


# --------------------------------------------------------------------------------------
# Persistent state: remembered misses and the decision journal
# --------------------------------------------------------------------------------------


def _fingerprint(track: Track, settings: YtMatchSettings) -> str:
    """Changes when the track or a setting that decides matches changes, so a remembered
    miss is retried at once (e.g. a Spotify track that gained a duration)."""
    data = {
        "v": MATCHER_VERSION,
        "title": track.title,
        "artists": track.artists,
        "mix": track.mix,
        "remixers": track.remixers,
        "album": track.album,
        "duration_ms": track.duration_ms,
        "isrc": track.isrc,
        "min_confidence": settings.min_confidence,
        "tolerance": settings.duration_tolerance_s,
        "unknown": settings.allow_unknown_duration,
        "videos": settings.include_videos,
        "limit": settings.search_limit,
    }
    raw = json.dumps(data, sort_keys=True, ensure_ascii=False, default=str)
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:16]


class NegativeCache:
    """``negative.json``: tracks that had no confident match, so they are not searched
    again for ``negative_ttl_s``. Rewritten atomically (temp file, then rename). The
    beatportdl resolver's ISRC matching keeps one too (``bpmatch``)."""

    def __init__(self, path: Path, clock: Clock, log: logging.Logger) -> None:
        self.path = path
        self._clock = clock
        self._log = log
        self._entries: dict[str, dict[str, Any]] | None = None
        self._lock = asyncio.Lock()

    async def get(self, ref: str, fingerprint: str, ttl_s: float) -> str | None:
        """The note of a fresh entry for ``ref``, else None."""
        async with self._lock:
            entry = (await self._load()).get(ref)
        if entry is None or entry.get("fingerprint") != fingerprint:
            return None
        if self._clock.time() - entry["at"] >= ttl_s:
            return None
        return str(entry["note"])

    async def put(self, ref: str, fingerprint: str, note: str, ttl_s: float) -> None:
        if ttl_s <= 0:
            return
        async with self._lock:
            entries = await self._load()
            now = self._clock.time()
            entries[ref] = {"at": now, "fingerprint": fingerprint, "note": note}
            for key in [k for k, e in entries.items() if now - e["at"] >= ttl_s]:
                del entries[key]
            await self._save(entries)

    async def drop(self, ref: str) -> None:
        async with self._lock:
            entries = await self._load()
            if entries.pop(ref, None) is not None:
                await self._save(entries)

    async def _load(self) -> dict[str, dict[str, Any]]:
        if self._entries is None:
            self._entries = await asyncio.to_thread(self._read)
        return self._entries

    def _read(self) -> dict[str, dict[str, Any]]:
        try:
            raw = json.loads(self.path.read_text(encoding="utf-8"))
        except FileNotFoundError:
            return {}
        except (OSError, ValueError) as exc:
            self._log.warning("ignoring unreadable %s: %s", self.path, exc)
            return {}
        entries = raw.get("entries") if isinstance(raw, dict) else None
        if not isinstance(entries, dict):
            return {}
        return {
            ref: entry
            for ref, entry in entries.items()
            if isinstance(entry, dict)
            and isinstance(entry.get("at"), int | float)
            and isinstance(entry.get("note"), str)
            and isinstance(entry.get("fingerprint"), str)
        }

    async def _save(self, entries: dict[str, dict[str, Any]]) -> None:
        payload = json.dumps({"version": 1, "entries": entries}, ensure_ascii=False, indent=1)
        try:
            await asyncio.to_thread(_write_atomic, self.path, payload)
        except OSError as exc:
            self._log.warning("could not write %s: %s", self.path, exc)


# Windows refuses to replace or delete a file that a virus scanner or the indexer has open
# for a moment; these operations retry briefly instead of failing at once.
_RETRY_DELAYS_S = (0.02, 0.05, 0.1, 0.25, 0.5)


def _write_atomic(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(prefix=f".{path.name}.", suffix=".tmp", dir=path.parent)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            fh.write(text)
            fh.flush()
            os.fsync(fh.fileno())
        for delay in _RETRY_DELAYS_S:
            try:
                os.replace(tmp, path)
                break
            except PermissionError:
                time.sleep(delay)
        else:
            os.replace(tmp, path)
    except BaseException:
        with contextlib.suppress(OSError):
            os.unlink(tmp)
        raise


def _remove_tree(path: Path) -> None:
    """Remove ``path`` with everything in it. Runs in a worker thread, so the removal
    finishes even when the awaiting job is cancelled; anything still left after the
    retries is swept by the audio cache's gc."""
    for delay in (*_RETRY_DELAYS_S, None):
        shutil.rmtree(path, ignore_errors=True)
        if delay is None or not os.path.lexists(path):
            return
        time.sleep(delay)


def _append_line(path: Path, line: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8") as fh:
        fh.write(line + "\n")


def _make_work_dir(cache: AudioCacheAPI) -> Path:
    # work_dir() hands out a new private directory on every call and the caller removes
    # it, so the whole directory goes once the job is done (not only what was put in it).
    path = cache.work_dir()
    path.mkdir(parents=True, exist_ok=True)
    return path


class _KeyedLocks:
    """One asyncio lock per key, dropped when nobody holds or waits for it."""

    def __init__(self) -> None:
        self._locks: dict[str, tuple[asyncio.Lock, int]] = {}

    @contextlib.asynccontextmanager
    async def hold(self, key: str) -> AsyncIterator[None]:
        lock, users = self._locks.get(key, (asyncio.Lock(), 0))
        self._locks[key] = (lock, users + 1)
        try:
            async with lock:
                yield
        finally:
            lock, users = self._locks[key]
            if users <= 1:
                del self._locks[key]
            else:
                self._locks[key] = (lock, users - 1)


# --------------------------------------------------------------------------------------
# The resolver
# --------------------------------------------------------------------------------------

Downloader = Callable[..., Awaitable[AcquiredFile]]


def _brief(exc: BaseException) -> str:
    return sanitize(f"{type(exc).__name__}: {exc}", max_len=200)


def _coerce_settings(value: Any) -> YtMatchSettings:
    if value is None:
        return YtMatchSettings()
    if isinstance(value, YtMatchSettings):
        return value
    if isinstance(value, Mapping):
        return YtMatchSettings.model_validate(dict(value))
    if isinstance(value, BaseModel):
        return YtMatchSettings.model_validate(value.model_dump())
    raise TypeError(f"ytmatch settings must be a mapping, not {type(value).__name__}")


class YtMatchResolver(BaseResolver):
    """Finds a Spotify/Beatport/... track's recording on YouTube Music and acquires it."""

    id = RESOLVER_ID
    config_model = YtMatchSettings

    # Tunables; class attributes so the entry point keeps its no-argument constructor.
    search_timeout_s: ClassVar[float] = 20.0
    max_download_attempts: ClassVar[int] = 3  # confident matches tried when one is gone
    download_duration_slack_s: ClassVar[float] = 2.0

    def __init__(
        self,
        *,
        search_client: SearchClient | None = None,
        downloader: Downloader | None = None,
    ) -> None:
        super().__init__()
        self._client: SearchClient | None = search_client
        self._owns_client = search_client is None
        self._downloader = downloader
        self._settings = YtMatchSettings()
        self._negative: NegativeCache | None = None
        self._flights = _KeyedLocks()  # per track ref
        self._videos = _KeyedLocks()  # per matched video: one download, shared by its refs
        self._search_lock = asyncio.Lock()
        self._journal_lock = asyncio.Lock()

    @property
    def settings(self) -> YtMatchSettings:
        return self._settings

    async def start(self, ctx: ResolverContext) -> None:
        settings = _coerce_settings(ctx.settings)
        await super().start(ctx)
        self._settings = settings
        self._negative = NegativeCache(ctx.data_dir / "negative.json", ctx.clock, ctx.log)

    async def stop(self) -> None:
        client, self._client = self._client, None
        if client is not None and self._owns_client:
            with contextlib.suppress(Exception):
                await asyncio.wait_for(asyncio.to_thread(client.close), timeout=5.0)

    def handles(self, track: Track) -> bool:
        if track.provider == YOUTUBE_PROVIDER:
            return self._settings.youtube_fallback
        if track.provider in EXCLUDED_PROVIDERS:
            return False
        providers = self._settings.providers
        return not providers or track.provider in providers

    def is_fallback(self, track: Track) -> bool:
        return track.provider == YOUTUBE_PROVIDER

    def stream_hint(self, track: Track) -> StreamHint | None:
        return StreamHint("aac", self._settings.download.stream_max_kbps)

    async def resolve(self, track: Track) -> AudioSource | None:
        return None  # the cache resolver serves what prepare() stored

    async def prepare(self, track: Track) -> None:
        # Single flight: a second job for the same track waits, then finds the audio (or
        # the remembered miss) the first one left behind.
        async with self._flights.hold(track.ref):
            await self._prepare(track)

    async def find_match(self, track: Track) -> MatchOutcome:
        """Search YouTube Music and score the results. Downloads and remembers nothing.

        Every query's songs are searched before any plain video, so a fan upload found by
        the first query never pre-empts the official song the looser query finds; the
        search stops at the first confident match. Raises ``AcquisitionFailed`` when a
        search fails or times out.
        """
        settings = self._settings
        outcome = MatchOutcome(queries=build_queries(track))
        isrc = isrc_query(track.isrc)
        plan: list[tuple[str, SearchFilter]] = [(q, "songs") for q in outcome.queries]
        if settings.include_videos:
            # The ISRC search only ever finds songs.
            plan += [(q, "videos") for q in outcome.queries if q != isrc]
        candidates: list[Candidate] = []
        positions: dict[str, int] = {}
        # A YouTube track's own video is the one that failed: never a match for it.
        own = track.key if track.provider == YOUTUBE_PROVIDER else None
        for query, search_filter in plan:
            is_isrc = query == isrc
            rows = await self._search(query, search_filter)
            for candidate in candidates_from_results(
                rows,
                result_type=_FILTER_TYPES[search_filter],
                from_isrc_query=is_isrc,
                limit=settings.search_limit,
            ):
                if candidate.video_id == own:
                    continue
                pos = positions.get(candidate.video_id)
                if pos is None:
                    positions[candidate.video_id] = len(candidates)
                    candidates.append(candidate)
                elif candidate.from_isrc_query and not candidates[pos].from_isrc_query:
                    candidates[pos] = candidates[pos].model_copy(update={"from_isrc_query": True})
            outcome.scores = [score(track, c, settings) for c in candidates]
            outcome.ranked = rank_scores(outcome.scores, settings)
            if outcome.ranked:
                return outcome
        return outcome

    # -- prepare -------------------------------------------------------------------------

    async def _prepare(self, track: Track) -> None:
        ctx = self.ctx
        settings = self._settings
        cache = ctx.audio_cache
        if cache is None:
            raise NotAcquirable("no audio cache is configured")
        if not self.handles(track):
            raise NotAcquirable(f"ytmatch does not match {track.provider} tracks")
        if await cache.lookup(track.ref) is not None:
            return
        if not sanitize(track.title) or not any(sanitize(a) for a in track.artists):
            raise NotAcquirable("no title and artist to match on")
        negative = self._negative_cache()
        fingerprint = _fingerprint(track, settings)
        note = await negative.get(track.ref, fingerprint, settings.negative_ttl_s)
        if note is not None:
            raise NotAcquirable(note)

        outcome = await self.find_match(track)
        if not outcome.ranked:
            note = describe_miss(outcome.scores)
            ctx.log.info("ytmatch: %s stays Wanted: %s", track.ref, note)
            await negative.put(track.ref, fingerprint, note, settings.negative_ttl_s)
            best = max(
                (s for s in outcome.scores if not s.rejected),
                key=lambda s: s.confidence,
                default=None,
            )
            await self._journal(track, best, "no_match", note=note)
            raise NotAcquirable(note)

        unavailable: list[str] = []
        for match in outcome.ranked[: self.max_download_attempts]:
            try:
                await self._acquire(track, match)
            except NotAcquirable as exc:
                # This video is gone, too big or not what it claimed; try the next one.
                ctx.log.info(
                    "ytmatch: %s: youtube:%s unusable: %s",
                    track.ref,
                    match.candidate.video_id,
                    exc,
                )
                await self._journal(track, match, "unavailable", note=str(exc))
                unavailable.append(f"{match.candidate.video_id}: {exc}")
                continue
            await negative.drop(track.ref)
            return
        note = sanitize(f"YouTube match unavailable ({'; '.join(unavailable)})", max_len=500)
        await negative.put(track.ref, fingerprint, note, settings.negative_ttl_s)
        raise NotAcquirable(note)

    async def _acquire(self, track: Track, match: MatchScore) -> None:
        ctx = self.ctx
        cache = ctx.audio_cache
        assert cache is not None
        video_id = match.candidate.video_id
        youtube_ref = f"{YOUTUBE_PROVIDER}:{video_id}"
        # Two refs of one recording (a Spotify and a Beatport copy) can match the same
        # video at once: the second waits here and links what the first stored.
        async with self._videos.hold(youtube_ref):
            if await self._link_cached(track, match, youtube_ref):
                return
            try:
                work = await asyncio.to_thread(_make_work_dir, cache)
            except OSError as exc:
                raise AcquisitionFailed(f"cannot create a work directory: {exc}") from exc
            try:
                acquired = await self._download(video_id, work)
                self._check_download(track, match, acquired)
                cached = await cache.store(
                    youtube_ref,
                    acquired.path,
                    ext=acquired.ext,
                    source=f"ytdlp:{video_id}"
                    + (f":{acquired.format_id}" if acquired.format_id else ""),
                    via=self.id,
                    confidence=1.0,
                    meta=candidate_track(match.candidate),
                )
                try:
                    await cache.link(
                        track.ref, cached.sha256, via=self.id, confidence=match.confidence
                    )
                except ValueError as exc:  # evicted the moment it was stored
                    raise AcquisitionFailed(f"stored audio vanished before linking: {exc}") from exc
            finally:
                await asyncio.to_thread(_remove_tree, work)
        ctx.log.info(
            "ytmatch: %s -> %s (%.2f, downloaded %d bytes)",
            track.ref,
            youtube_ref,
            match.confidence,
            cached.size,
        )
        await self._journal(track, match, "downloaded", sha256=cached.sha256)

    async def _link_cached(self, track: Track, match: MatchScore, youtube_ref: str) -> bool:
        """Link ``track`` to the matched video's audio when the cache has it already."""
        ctx = self.ctx
        cache = ctx.audio_cache
        assert cache is not None
        cached = await cache.info(youtube_ref)
        if cached is None:
            return False
        try:
            await cache.link(track.ref, cached.sha256, via=self.id, confidence=match.confidence)
        except ValueError:
            # gc evicted it between info() and link(): download it again.
            ctx.log.debug("ytmatch: %s was evicted while linking; downloading", youtube_ref)
            return False
        ctx.log.info(
            "ytmatch: %s -> %s (%.2f, already cached)", track.ref, youtube_ref, match.confidence
        )
        await self._journal(track, match, "linked", sha256=cached.sha256)
        return True

    async def _download(self, video_id: str, out_dir: Path) -> AcquiredFile:
        settings = self._settings
        options = settings.download
        if settings.force_ipv4 and not options.force_ipv4:
            options = options.model_copy(update={"force_ipv4": True})
        download = self._downloader or ytdlp.download_youtube_audio
        try:
            return await download(
                video_id,
                out_dir,
                settings=options,
                run_sync=self.ctx.run_sync,
                log=self.ctx.log,
                # yt-dlp's own cache (player code, solved challenges), kept across jobs.
                cache_dir=self.ctx.data_dir / YTDLP_CACHE_DIR,
            )
        except AcquisitionError:
            raise
        except Exception as exc:
            raise AcquisitionFailed(f"download of {video_id} failed: {_brief(exc)}") from exc

    def _check_download(self, track: Track, match: MatchScore, acquired: AcquiredFile) -> None:
        expected = _track_seconds(track)
        if expected is None:
            expected = match.candidate.duration_s
        got = acquired.duration_s
        allowed = self._settings.duration_tolerance_s + self.download_duration_slack_s
        if expected is not None and got is not None and abs(got - expected) > allowed:
            raise NotAcquirable(f"downloaded audio is {_mmss(got)}, expected {_mmss(expected)}")

    async def _search(self, query: str, search_filter: SearchFilter) -> list[Any]:
        client = self._get_client()
        runner: SyncRunner = self.ctx.run_sync
        try:
            async with self._search_lock:
                rows = await runner(
                    client.search,
                    query,
                    search_filter,
                    self._settings.search_limit,
                    timeout=self.search_timeout_s,
                )
        except TimeoutError as exc:
            raise AcquisitionFailed(
                f"YouTube Music search timed out after {self.search_timeout_s:g} s"
            ) from exc
        except Exception as exc:
            raise AcquisitionFailed(f"YouTube Music search failed: {_brief(exc)}") from exc
        return rows if isinstance(rows, list) else []

    def _get_client(self) -> SearchClient:
        if self._client is None:
            settings = self._settings
            self._client = YtMusicSearchClient(
                language=settings.language,
                # The session gives up a little before the runner abandons the thread.
                timeout_s=max(1.0, self.search_timeout_s - 1.0),
                force_ipv4=settings.force_ipv4,
            )
            self._owns_client = True
        return self._client

    def _negative_cache(self) -> NegativeCache:
        if self._negative is None:
            ctx = self.ctx
            self._negative = NegativeCache(ctx.data_dir / "negative.json", ctx.clock, ctx.log)
        return self._negative

    async def _journal(
        self, track: Track, match: MatchScore | None, decision: str, **extra: Any
    ) -> None:
        ctx = self.ctx
        record: dict[str, Any] = {
            "time": ctx.clock.time(),
            "at": ctx.clock.now().isoformat(),
            "ref": track.ref,
            "decision": decision,
            "track": {
                "title": track.title,
                "artists": track.artists,
                "mix": track.mix,
                "duration_s": _track_seconds(track),
                "isrc": track.isrc,
            },
            "video_id": match.candidate.video_id if match else None,
            "confidence": match.confidence if match else None,
            "reasons": match.reasons if match else [],
            "candidate": match.candidate.model_dump(mode="json") if match else None,
            **extra,
        }
        line = json.dumps(record, ensure_ascii=False, sort_keys=True)
        try:
            async with self._journal_lock:
                await asyncio.to_thread(_append_line, ctx.data_dir / "matches.jsonl", line)
        except OSError as exc:
            ctx.log.warning("could not append to matches.jsonl: %s", exc)
