"""ISRC matching for the beatportdl resolver: another provider's track on Beatport.

Spotify tracks carry ISRCs, and so does Beatport's catalog, so a Spotify track can often
be downloaded from Beatport (lossless with a Professional plan) instead of matched on
YouTube. With ``[resolvers.beatportdl] match_isrc`` (on by default) the beatportdl resolver
also handles tracks of ``match_providers`` (Spotify by default) that have an ISRC, and runs
before ``ytmatch`` in the recommended ``[resolve] order``:

1. ``lookup_isrc()`` asks the running Beatport provider (``ctx.call_provider``: its login,
   its rate limits per host, the registry's circuit breaker) for the tracks carrying the
   ISRC: the catalog's ISRC filter, else a search for it. Only tracks whose own ISRC is the
   one asked for count.
2. ``rank_isrc_matches()`` verifies each one with ytmatch's scorer (``match.score``): the
   artist and title must agree, the version too (an Extended Mix never stands in for a
   Radio Edit), and the lengths must be within ``match_duration_tolerance_s``; the
   confident ones (``match_min_confidence``) are ranked, best first.
3. The best match's BPM and key are reported to the core at once
   (``ctx.report_metadata``), downloaded or not: the track's rows then show Beatport's
   values instead of ReccoBeats' or Spotify's (``hub/core/trackmeta.py``).
4. The best match is downloaded with beatportdl like any Beatport track, stored as
   ``beatport:<id>`` (the Beatport provider's own ref plays it too) and linked to the
   track, via ``beatportdl``, so its comment reads ``[SP] ← BP``.

Beatport gives every version of a recording (Original Mix, Extended Mix, Radio Edit) the
same ISRC, so the ISRC never vouches for the version here: a version the titles leave
unverified must be proven by the lengths, and an Extended Mix never stands in for a Radio
Edit (``match.score`` with ``isrc_proves_version=False``).

Text matching (``match_youtube``): a YouTube track whose video cannot be downloaded for good,
and for which no other upload was found, is searched on Beatport by artists, title and mix
(YouTube has no ISRC) and verified the same way, with a higher bar
(``match_text_min_confidence``) and both lengths known.

No match is remembered for ``match_negative_ttl_s`` (ytmatch's ``NegativeCache``), so the
track goes to ytmatch at once next time. Everything that keeps this path from running (no
Beatport credentials, the provider not running or not logged in) is ``NotAcquirable``
without a warning, and ytmatch takes over.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Awaitable, Callable, Sequence
from typing import Any

from hub.core.models import SearchQuery, Track
from hub.core.registry import NotCapable, NotRunning
from hub.core.text import normalize_query, sanitize
from hub.providers.base import AuthExpired, NotFound, ProviderError, RateLimited
from hub.resolve.base import AcquisitionFailed, NotAcquirable
from hub.resolve.match import (
    Candidate,
    MatchScore,
    YtMatchSettings,
    build_queries,
    normalize_isrc,
    rank_scores,
    score,
)

BEATPORT_PROVIDER = "beatport"
# Bump when the matching rules change: remembered misses of older rules are retried.
MATCHER_VERSION = 2
LOOKUP_OP = "lookup"  # the registry op (and capability) of an ISRC lookup
SEARCH_OP = "search"  # the registry op (and capability) of a text search
TEXT_SEARCH_LIMIT = 20
MAX_LABEL_LEN = 120

ProviderCall = Callable[..., Awaitable[Any]]


def candidate_of(track: Track, *, by_isrc: bool = True) -> Candidate:
    """A Beatport track as a candidate for ``match.score``: the mix goes into the title,
    as a YouTube Music song title carries it ("Strobe (Extended Mix)"), and remixers count
    as artists; ``by_isrc``: it is the top hit of an ISRC search."""
    title = sanitize(track.title)
    mix = sanitize(track.mix)
    seconds = track.duration_ms / 1000 if track.duration_ms and track.duration_ms > 0 else None
    return Candidate(
        video_id=track.key,
        title=f"{title} ({mix})" if mix else title,
        artists=tuple(a for a in (sanitize(x) for x in [*track.artists, *track.remixers]) if a),
        album=sanitize(track.album) or None,
        duration_s=seconds,
        result_type="song",
        from_isrc_query=by_isrc,
    )


def matcher_settings(min_confidence: float, duration_tolerance_s: float) -> YtMatchSettings:
    return YtMatchSettings(
        min_confidence=min_confidence,
        duration_tolerance_s=duration_tolerance_s,
        allow_unknown_duration=False,
    )


def score_isrc_matches(
    track: Track, found: Sequence[Track], settings: YtMatchSettings
) -> list[tuple[MatchScore, Track]]:
    """Every Beatport track scored against ``track``, in lookup order. The ISRC proves the
    recording, never the version (see the module docstring)."""
    return [
        (score(track, candidate_of(bp), settings, isrc_proves_version=False), bp) for bp in found
    ]


def score_text_matches(
    track: Track, found: Sequence[Track], settings: YtMatchSettings
) -> list[tuple[MatchScore, Track]]:
    """Every Beatport search result scored against ``track`` (no ISRC: artist, title,
    version and length must carry it), in search order; tracks of other providers and
    results without a length are left out."""
    return [
        (score(track, candidate_of(bp, by_isrc=False), settings), bp)
        for bp in found
        if bp.provider == BEATPORT_PROVIDER and bp.duration_ms
    ]


def text_query(track: Track) -> str | None:
    """The Beatport search for ``track``: its artists, title and mix."""
    queries = [q for q in build_queries(track) if not q.startswith('"')]  # no ISRC query
    return queries[0] if queries else None


def describe_text_miss(scored: Sequence[tuple[MatchScore, Track]]) -> str:
    """The Wanted note when the Beatport search has no confident match."""
    if not scored:
        return "no Beatport search results"
    viable = [(s, bp) for s, bp in scored if not s.rejected]
    if viable:
        s, bp = max(viable, key=lambda item: item[0].confidence)
        return f"no confident Beatport match (best {s.confidence:.2f}: {_label(bp)})"
    s, bp = scored[0]
    why = s.reasons[0] if s.reasons else "rejected"
    return f"no confident Beatport match ({len(scored)} rejected; first: {_label(bp)}: {why})"


def rank_isrc_matches(
    scored: Sequence[tuple[MatchScore, Track]], settings: YtMatchSettings
) -> list[tuple[MatchScore, Track]]:
    """The confident matches, best first (``match.rank_scores``)."""
    by_key = {s.candidate.video_id: bp for s, bp in scored}
    ranked = rank_scores([s for s, _ in scored], settings)
    return [(s, by_key[s.candidate.video_id]) for s in ranked]


def _label(track: Track) -> str:
    artists = ", ".join(track.artists)
    title = f"{track.title} ({track.mix})" if track.mix else track.title
    return sanitize(f"{artists} - {title}" if artists else title, max_len=MAX_LABEL_LEN)


def describe_isrc_miss(isrc: str, scored: Sequence[tuple[MatchScore, Track]]) -> str:
    """The Wanted note when Beatport has no confident match for the ISRC."""
    if not scored:
        return f"no Beatport track with ISRC {isrc}"
    viable = [(s, bp) for s, bp in scored if not s.rejected]
    if viable:
        s, bp = max(viable, key=lambda item: item[0].confidence)
        return f"no confident Beatport match (best {s.confidence:.2f}: {_label(bp)})"
    s, bp = scored[0]
    why = s.reasons[0] if s.reasons else "rejected"
    return (
        f"no confident Beatport match for ISRC {isrc} ({len(scored)} rejected; first:"
        f" {_label(bp)}: {why})"
    )


def fingerprint(track: Track, settings: YtMatchSettings) -> str:
    """Changes when the track or a setting that decides matches changes, so a remembered
    miss is retried at once."""
    data = {
        "v": MATCHER_VERSION,
        "isrc": normalize_isrc(track.isrc),
        "title": track.title,
        "artists": track.artists,
        "mix": track.mix,
        "remixers": track.remixers,
        "duration_ms": track.duration_ms,
        "min_confidence": settings.min_confidence,
        "tolerance": settings.duration_tolerance_s,
    }
    raw = json.dumps(data, sort_keys=True, ensure_ascii=False, default=str)
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:16]


async def lookup_isrc(call: ProviderCall | None, isrc: str, *, timeout_s: float) -> list[Track]:
    """The Beatport tracks carrying ``isrc``, through the running Beatport provider.

    ``NotAcquirable`` when that cannot work now (no provider, not logged in);
    ``AcquisitionFailed`` for a passing failure (rate limit, timeout, an API error)."""
    if call is None:
        raise NotAcquirable("no Beatport provider to look the ISRC up")

    async def ask(provider: Any) -> list[Track] | None:
        lookup = getattr(provider, "tracks_by_isrc", None)
        if lookup is None:
            return None
        result: list[Track] = await lookup(isrc)
        return result

    found = await _ask(call, LOOKUP_OP, ask, timeout_s=timeout_s, what="ISRC lookup")
    if found is None:
        raise NotAcquirable("the Beatport provider cannot look ISRCs up")
    return [t for t in found if isinstance(t, Track) and t.provider == BEATPORT_PROVIDER]


async def search_beatport(call: ProviderCall | None, text: str, *, timeout_s: float) -> list[Track]:
    """Beatport's tracks for the search ``text``, through the running Beatport provider
    (errors as for ``lookup_isrc``)."""
    if call is None:
        raise NotAcquirable("no Beatport provider to search")
    query = SearchQuery(text=text, normalized=normalize_query(text), limit=TEXT_SEARCH_LIMIT)

    async def ask(provider: Any) -> list[Track]:
        page = await provider.search(query)
        return list(page.tracks)

    found = await _ask(call, SEARCH_OP, ask, timeout_s=timeout_s, what="search")
    return [t for t in found or [] if isinstance(t, Track) and t.provider == BEATPORT_PROVIDER]


async def _ask(
    call: ProviderCall,
    op: str,
    ask: Callable[[Any], Awaitable[Any]],
    *,
    timeout_s: float,
    what: str,
) -> Any:
    try:
        return await call(BEATPORT_PROVIDER, op, ask, timeout_s=timeout_s)
    except (NotRunning, NotCapable):
        raise NotAcquirable("the Beatport provider is not running") from None
    except NotFound:
        return []
    except AuthExpired as exc:
        raise NotAcquirable(f"Beatport is not logged in ({_brief(exc)})") from None
    except RateLimited as exc:
        raise AcquisitionFailed(
            f"Beatport rate limit on the {what}", retry_after=exc.retry_after
        ) from None
    except TimeoutError:
        raise AcquisitionFailed(f"the Beatport {what} timed out") from None
    except ProviderError as exc:
        raise AcquisitionFailed(f"the Beatport {what} failed: {_brief(exc)}") from None


def _brief(exc: BaseException) -> str:
    return sanitize(str(exc), max_len=120) or type(exc).__name__
