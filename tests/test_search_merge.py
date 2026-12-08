"""Pure parts of federated search (hub/core/search.py): ``merge_results`` (relevance,
interleave, per-provider cap, dedupe, field filling, ``also_on``), ``Relevance``,
``parse_scope`` and ``apply_filters`` (TrackIndex.filter semantics).

The dedupe rules are exercised across providers (``search.cross_provider_dedupe`` on, the
``merge`` helper's default); by default only one provider's own duplicates collapse.

Table-driven; one test cross-checks ``apply_filters`` against the real SQLite
``TrackIndex.filter`` so the two can never drift apart.
"""

from __future__ import annotations

import math
import random
from collections.abc import AsyncIterator, Mapping, Sequence
from datetime import date
from pathlib import Path
from typing import Any

import pytest

from hub.core.index import TrackIndex
from hub.core.models import ArtworkRef, Track, TrackFilter
from hub.core.search import (
    TIER_FULL,
    TIER_NONE,
    TIER_PARTIAL,
    Relevance,
    apply_filters,
    merge_results,
    parse_scope,
)
from hub.storage.db import Database
from tests.fakes import FakeClock

PRIORITY = {"local": 0, "beatport": 1, "spotify": 2, "youtube": 3}


def prio(pid: str) -> int:
    return PRIORITY.get(pid, len(PRIORITY))


def tr(
    provider: str, key: str, title: str = "Song", artists: Sequence[str] = ("Artist",), **kw: Any
) -> Track:
    return Track(provider=provider, key=key, title=title, artists=list(artists), **kw)


def merge(
    results: Mapping[str, Sequence[Track]],
    *,
    limit: int = 100,
    tolerance: int = 2000,
    cross: bool = True,
) -> list[Track]:
    return merge_results(
        results,
        priority=prio,
        limit=limit,
        duration_tolerance_ms=tolerance,
        cross_provider=cross,
    )


def refs(tracks: Sequence[Track]) -> list[str]:
    return [t.ref for t in tracks]


# --------------------------------------------------------------------------------------
# Dedupe: one beatport track (ranked first) against one youtube track
# --------------------------------------------------------------------------------------

DEDUPE_CASES: list[tuple[str, dict[str, Any], dict[str, Any], bool]] = [
    # ISRC
    (
        "same ISRC, other formatting and titles",
        {"isrc": "US-ABC-12-34567", "title": "Song"},
        {"isrc": " usabc1234567 ", "title": "Totally Different"},
        True,
    ),
    (
        "two different ISRCs never merge",
        {"isrc": "USABC1234567", "duration_ms": 300_000},
        {"isrc": "USABC1234568", "duration_ms": 300_000},
        False,
    ),
    ("ISRC on one side only: title decides", {"isrc": "USABC1234567"}, {}, True),
    ("junk ISRC counts as none", {"isrc": "---"}, {"isrc": "USABC1234567"}, True),
    # artist and title folding
    ("case, accents, punctuation", {"title": "Café del Mar!"}, {"title": "cafe  DEL mar"}, True),
    ("featuring credit ignored", {"title": "Song (feat. Guest)"}, {"title": "Song"}, True),
    ("first artist only", {"artists": ["A", "B"]}, {"artists": ["A"]}, True),
    ("first artist differs", {"artists": ["B", "A"]}, {"artists": ["A", "B"]}, False),
    ("different titles", {"title": "Song"}, {"title": "Other Song"}, False),
    ("no artist: no title match", {"artists": []}, {"artists": []}, False),
    ("artist only on one side", {"artists": []}, {}, False),
    ("empty title: no title match", {"title": ""}, {"title": ""}, False),
    # durations
    ("durations 2 s apart (inclusive)", {"duration_ms": 300_000}, {"duration_ms": 302_000}, True),
    ("durations just over 2 s", {"duration_ms": 300_000}, {"duration_ms": 302_001}, False),
    ("one duration unknown", {"duration_ms": 300_000}, {"duration_ms": None}, True),
    ("both durations unknown", {}, {}, True),
    ("zero duration counts as unknown", {"duration_ms": 300_000}, {"duration_ms": 0}, True),
    (
        "same ISRC ignores durations",
        {"isrc": "USABC1234567", "duration_ms": 300_000},
        {"isrc": "USABC1234567", "duration_ms": 200_000},
        True,
    ),
    # mixes
    ("extended mix vs none", {"mix": "Extended Mix"}, {}, False),
    ("original mix is ignored", {"mix": "Original Mix"}, {}, True),
    ("bare 'original' is ignored", {"mix": "Original"}, {}, True),
    ("mix spelling", {"mix": "(Original Mix)"}, {"mix": "original mix"}, True),
    ("same mix", {"mix": "Extended Mix"}, {"mix": "extended  mix"}, True),
    ("different mixes", {"mix": "Extended Mix"}, {"mix": "Radio Edit"}, False),
    ("mix folded into the title", {"mix": "Extended Mix"}, {"title": "Song - Extended Mix"}, True),
    (
        "a featuring credit does not swallow the mix",
        {"title": "Song ft. Guest", "mix": "Extended Mix"},
        {"title": "Song", "mix": "Extended Mix"},
        True,
    ),
    (
        "...nor hide that the mixes differ",
        {"title": "Song ft. Guest", "mix": "Extended Mix"},
        {"title": "Song", "mix": "Radio Edit"},
        False,
    ),
]


@pytest.mark.parametrize(
    ("first", "second", "duplicate"),
    [case[1:] for case in DEDUPE_CASES],
    ids=[case[0] for case in DEDUPE_CASES],
)
def test_dedupe_rules(first: dict[str, Any], second: dict[str, Any], duplicate: bool) -> None:
    bp = tr("beatport", "b1", **first)
    yt = tr("youtube", "y1", **second)
    merged = merge({"youtube": [yt], "beatport": [bp]})
    if duplicate:
        assert refs(merged) == ["beatport:b1"]
        assert merged[0].extras["also_on"] == ["youtube:y1"]
    else:
        assert refs(merged) == ["beatport:b1", "youtube:y1"]
        assert all("also_on" not in t.extras for t in merged)


@pytest.mark.parametrize(
    ("tolerance", "other_ms", "duplicate"),
    [(0, 300_000, True), (0, 300_001, False), (5000, 305_000, True), (5000, 305_001, False)],
)
def test_duration_tolerance_is_configurable(tolerance: int, other_ms: int, duplicate: bool) -> None:
    merged = merge(
        {
            "beatport": [tr("beatport", "b", duration_ms=300_000)],
            "youtube": [tr("youtube", "y", duration_ms=other_ms)],
        },
        tolerance=tolerance,
    )
    assert len(merged) == (1 if duplicate else 2)


def test_the_same_ref_twice_is_one_track() -> None:
    merged = merge({"youtube": [tr("youtube", "y", title="A"), tr("youtube", "y", title="B")]})
    assert refs(merged) == ["youtube:y"]
    assert merged[0].title == "A"
    assert "also_on" not in merged[0].extras  # its own ref is never listed


def test_duplicates_within_one_provider_merge_too() -> None:
    merged = merge(
        {
            "youtube": [
                tr("youtube", "upload1"),
                tr("youtube", "upload2"),
                tr("youtube", "x", title="X"),
            ]
        }
    )
    assert refs(merged) == ["youtube:upload1", "youtube:x"]
    assert merged[0].extras["also_on"] == ["youtube:upload2"]


def test_an_isrc_match_wins_over_an_earlier_title_match() -> None:
    # The ISRC proves which recording it is; the earlier group only shares the title.
    merged = merge(
        {
            "beatport": [
                tr("beatport", "same-title", duration_ms=200_000),
                tr("beatport", "remaster", title="Song (Remastered)", isrc="ISRC1"),
            ],
            "youtube": [tr("youtube", "y", isrc="ISRC1", duration_ms=200_000)],
        }
    )
    assert refs(merged) == ["beatport:same-title", "beatport:remaster"]
    assert merged[1].extras["also_on"] == ["youtube:y"]
    assert "also_on" not in merged[0].extras


# --------------------------------------------------------------------------------------
# Ranking
# --------------------------------------------------------------------------------------


def test_rank_is_playable_then_providers_taking_turns_in_priority_order() -> None:
    results = {
        "youtube": [
            tr("youtube", "y1", title="Y1"),
            tr("youtube", "y2", title="Y2", playable=True),
        ],
        "spotify": [tr("spotify", "s1", title="S1")],
        "beatport": [tr("beatport", "b1", title="B1"), tr("beatport", "b2", title="B2")],
        "local": [tr("local", "l1", title="L1", playable=True)],
    }
    assert refs(merge(results)) == [
        "local:l1",
        "youtube:y2",  # playable beats priority
        "beatport:b1",  # then each provider's first row, in priority order
        "spotify:s1",
        "youtube:y1",
        "beatport:b2",  # then the second rows
    ]


def test_equal_priorities_order_by_provider_id() -> None:
    results = {
        "zeta": [tr("zeta", "z1", title="Z1"), tr("zeta", "z2", title="Z2")],
        "alpha": [tr("alpha", "a1", title="A1"), tr("alpha", "a2", title="A2")],
    }
    assert refs(merge(results)) == ["alpha:a1", "zeta:z1", "alpha:a2", "zeta:z2"]


def test_the_interleave_is_deterministic_and_follows_each_providers_ranking() -> None:
    results = {
        "youtube": [tr("youtube", f"y{i}", title=f"Y{i}") for i in range(3)],
        "spotify": [tr("spotify", "s0", title="S0")],
        "beatport": [tr("beatport", f"b{i}", title=f"B{i}") for i in range(4)],
    }
    expected = [
        "beatport:b0",
        "spotify:s0",
        "youtube:y0",
        "beatport:b1",
        "youtube:y1",
        "beatport:b2",
        "youtube:y2",
        "beatport:b3",
    ]
    for order in (["youtube", "spotify", "beatport"], ["beatport", "youtube", "spotify"]):
        assert refs(merge({pid: results[pid] for pid in order})) == expected


# --------------------------------------------------------------------------------------
# Relevance
# --------------------------------------------------------------------------------------

RELEVANCE_CASES: list[tuple[str, str, dict[str, Any], int]] = [
    ("every word in artist and title", "high note k motionz", {}, TIER_FULL),
    ("case and accents", "HIGH NOTÉ k MOTIONZ", {}, TIER_FULL),
    ("punctuation splits words", "k-motionz high-note", {}, TIER_FULL),
    ("words in any order", "motionz k note high", {}, TIER_FULL),
    ("the mix counts", "high note extended", {"mix": "Extended Mix"}, TIER_FULL),
    ("remixers count", "high note sub focus", {"remixers": ["Sub Focus"]}, TIER_FULL),
    ("a featured artist in the title counts", "high note emily", {}, TIER_FULL),
    ("the last word as a prefix", "high note k motio", {}, TIER_FULL),
    ("only the last word is a prefix", "hig note", {}, TIER_PARTIAL),
    ("a one-letter last word must be whole", "high note e", {}, TIER_PARTIAL),
    ("some words", "high note scarface", {}, TIER_PARTIAL),
    ("other artist, same title", "high note k motionz", {"artists": ["Kateel"]}, TIER_PARTIAL),
    ("no word", "daft punk", {}, TIER_NONE),
    ("the album does not count", "hospital", {"album": "Hospital Records"}, TIER_NONE),
    ("no words in the query: one tier", "!!", {}, TIER_FULL),
]


@pytest.mark.parametrize(
    ("query", "fields", "tier"),
    [case[1:] for case in RELEVANCE_CASES],
    ids=[case[0] for case in RELEVANCE_CASES],
)
def test_relevance_tiers(query: str, fields: dict[str, Any], tier: int) -> None:
    attrs: dict[str, Any] = {
        "title": "High Note (feat. Emily Makis)",
        "artists": ["K Motionz"],
        **fields,
    }
    track = tr("youtube", "y", **attrs)
    assert Relevance.of(query).tier(track) == tier


def loose_beatport(count: int) -> list[Track]:
    """Beatport's answer to "high note k motionz": many "High Note"s by other artists."""
    return [
        tr(
            "beatport",
            f"b{i}",
            title="High Note",
            artists=[f"Other Artist {i}"],
            mix="Original Mix",
        )
        for i in range(count)
    ]


def test_an_exact_youtube_match_beats_fifty_loose_beatport_matches() -> None:
    results = {
        "beatport": loose_beatport(50),
        "spotify": [
            tr("spotify", f"s{i}", title=f"Song {i}", artists=["K Motionz"]) for i in range(8)
        ],
        "youtube": [
            tr("youtube", "transpire", title="Transpire", artists=["K Motionz"]),
            tr("youtube", "exact", title="High Note", artists=["K Motionz", "Emily Makis"]),
        ],
    }
    for cap in (0, 20):
        merged = merge_results(
            results, priority=prio, limit=60, query="high note k motionz", max_per_provider=cap
        )
        assert merged[0].ref == "youtube:exact", cap  # the only row with every word
        assert {t.provider for t in merged[:4]} == {"beatport", "spotify", "youtube"}


def test_the_per_provider_cap_hands_rows_to_the_others() -> None:
    results = {
        "beatport": loose_beatport(30),  # every word of "high note"
        "youtube": [tr("youtube", f"y{i}", title=f"High {i}") for i in range(10)],  # some
        "local": [tr("local", f"l{i}", title=f"High Note {i}", playable=True) for i in range(25)],
    }

    def run(cap: int) -> list[Track]:
        return merge_results(
            results, priority=prio, limit=60, query="high note", max_per_provider=cap
        )

    uncapped = run(0)
    assert [t.provider for t in uncapped[25:]] == ["beatport"] * 30 + ["youtube"] * 5
    capped = run(20)
    providers = [t.provider for t in capped]
    assert providers[:25] == ["local"] * 25  # owned rows are never capped
    # Twenty Beatport rows, then YouTube's ten, then Beatport's rest where the limit cuts.
    assert providers[25:] == ["beatport"] * 20 + ["youtube"] * 10 + ["beatport"] * 5
    assert refs(capped[25:45]) == [f"beatport:b{i}" for i in range(20)]
    assert refs(capped[55:]) == [f"beatport:b{i}" for i in range(20, 25)]
    assert run(20) == capped  # deterministic


def test_a_merged_rows_relevance_is_its_best_copys() -> None:
    results = {
        # Spotify's copy lacks the featured artist the query names; YouTube's has it.
        "spotify": [
            tr("spotify", "s", title="High Note", artists=["K Motionz"], duration_ms=200_000),
            tr("spotify", "s2", title="Other", artists=["K Motionz"]),
        ],
        "youtube": [
            tr(
                "youtube",
                "y",
                title="High Note (feat. Emily Makis)",
                artists=["K Motionz"],
                duration_ms=201_000,
            )
        ],
    }
    merged = merge_results(
        results, priority=prio, limit=10, query="high note emily makis", cross_provider=True
    )
    assert refs(merged) == ["spotify:s", "spotify:s2"]
    assert merged[0].extras["also_on"] == ["youtube:y"]


def test_by_default_each_provider_keeps_its_own_row() -> None:
    def copy(provider: str, key: str, **kw: Any) -> Track:
        return tr(provider, key, title="High Note", artists=["K Motionz"], **kw)

    results = {
        "youtube": [copy("youtube", "y1"), copy("youtube", "y2"), copy("youtube", "y3")],
        "spotify": [copy("spotify", "s", isrc="ISRC1", duration_ms=200_000)],
        "beatport": [
            copy("beatport", "b", isrc="ISRC1", duration_ms=200_500),
            copy("beatport", "b-dup", isrc="isrc-1"),  # Beatport's own duplicate
        ],
    }
    merged = merge_results(results, priority=prio, limit=10, query="high note")
    # One row per provider, next to each other (same tier, first turn), each its own.
    assert refs(merged) == ["beatport:b", "spotify:s", "youtube:y1"]
    assert merged[0].extras["also_on"] == ["beatport:b-dup"]
    assert merged[2].extras["also_on"] == ["youtube:y2", "youtube:y3"]
    assert "also_on" not in merged[1].extras
    assert merged[1].isrc == "ISRC1" and merged[2].isrc is None  # nothing filled across
    # With cross-provider dedupe on, they are one row again.
    on = merge_results(results, priority=prio, limit=10, query="high note", cross_provider=True)
    assert refs(on) == ["beatport:b"]


# --------------------------------------------------------------------------------------
# Provider prefixes
# --------------------------------------------------------------------------------------

PREFIXES = {"yt": "youtube", "youtube": "youtube", "bp": "beatport", "local": "local"}
SCOPE_CASES: list[tuple[str, frozenset[str] | None, str]] = [
    ("yt: daft punk", frozenset({"youtube"}), "daft punk"),
    ("yt:daft punk", frozenset({"youtube"}), "daft punk"),
    ("YT:  Daft Punk ", frozenset({"youtube"}), "Daft Punk"),
    ("YouTube: daft punk", frozenset({"youtube"}), "daft punk"),
    ("bp:high note", frozenset({"beatport"}), "high note"),
    ("Local: mine", frozenset({"local"}), "mine"),
    ("yt:", frozenset({"youtube"}), ""),
    ("xx: daft punk", None, "xx: daft punk"),  # unknown: plain text
    ("artist: title", None, "artist: title"),
    ("12:30 remix", None, "12:30 remix"),
    ("yt : daft punk", None, "yt : daft punk"),  # the colon follows the prefix
    ("daft punk yt:", None, "daft punk yt:"),
    ("https://youtu.be/x", None, "https://youtu.be/x"),
]


@pytest.mark.parametrize(("text", "providers", "rest"), SCOPE_CASES)
def test_parse_scope(text: str, providers: frozenset[str] | None, rest: str) -> None:
    assert parse_scope(text, PREFIXES) == (providers, rest)


def test_the_best_ranked_copy_is_kept() -> None:
    local = tr("local", "file", playable=True, duration_ms=301_000)
    bp = tr("beatport", "b", isrc="ISRC1", duration_ms=300_000)
    merged = merge({"beatport": [bp], "local": [local]})
    assert len(merged) == 1
    kept = merged[0]
    assert kept.ref == "local:file" and kept.playable
    assert kept.isrc == "ISRC1"  # filled from the Beatport copy
    assert kept.duration_ms == 301_000  # its own value wins


@pytest.mark.parametrize("limit", [0, -5])
def test_a_limit_below_one_merges_nothing(limit: int) -> None:
    assert merge({"local": [tr("local", "a")]}, limit=limit) == []


def test_limit_truncates_after_dedupe() -> None:
    results = {
        "beatport": [tr("beatport", f"b{i}", title=f"T{i}") for i in range(4)],
        "youtube": [tr("youtube", f"y{i}", title=f"T{i}") for i in range(4)],
    }
    merged = merge(results, limit=3)
    assert refs(merged) == ["beatport:b0", "beatport:b1", "beatport:b2"]
    assert merged[2].extras["also_on"] == ["youtube:y2"]


def test_merge_is_deterministic_and_never_mutates_its_input() -> None:
    rng = random.Random(7)
    pool = {
        "local": [tr("local", f"l{i}", title=f"Song {i % 5}", playable=True) for i in range(6)],
        "beatport": [
            tr("beatport", f"b{i}", title=f"Song {i % 7}", isrc=f"ISRC{i % 4}", bpm=120 + i)
            for i in range(8)
        ],
        "spotify": [
            tr("spotify", f"s{i}", title=f"Song {i % 6}", album=f"Album {i}") for i in range(8)
        ],
        "youtube": [
            tr(
                "youtube",
                f"y{i}",
                title=f"Song {i % 9}",
                duration_ms=200_000 + i * 500,
                extras={"also_on": ["x:1"]},
            )
            for i in range(10)
        ],
    }
    before = {pid: [t.model_dump() for t in tracks] for pid, tracks in pool.items()}
    first = [t.model_dump() for t in merge(pool)]
    for _ in range(5):
        pids = list(pool)
        rng.shuffle(pids)
        again = merge({pid: pool[pid] for pid in pids})
        assert [t.model_dump() for t in again] == first
    assert {pid: [t.model_dump() for t in tracks] for pid, tracks in pool.items()} == before

    # The result holds copies: changing it leaves the input alone.
    out = merge(pool)
    for track in out:
        track.extras["also_on"] = ["mutated"]
        track.artists.append("mutated")
        track.remixers.append("mutated")
    assert {pid: [t.model_dump() for t in tracks] for pid, tracks in pool.items()} == before


# --------------------------------------------------------------------------------------
# Filling empty fields
# --------------------------------------------------------------------------------------


def test_empty_fields_are_filled_from_duplicates_in_rank_order() -> None:
    art_sp = ArtworkRef(provider="spotify", key="cover-s")
    art_yt = ArtworkRef(provider="youtube", key="thumb-y")
    kept = tr("beatport", "b", label="", genre="  ", bpm=0.0, remixers=[])
    spotify = tr(
        "spotify",
        "s",
        album="Album S",
        genre="House",
        artwork=art_sp,
        release_date=date(2020, 1, 2),
    )
    youtube = tr(
        "youtube",
        "y",
        album="Album Y",
        label="Label Y",
        genre="Techno",
        sub_genre="Deep",
        bpm=124.0,
        duration_ms=360_000,
        isrc="ISRC-Y",
        artwork=art_yt,
        release_date=date(2021, 1, 1),
        remixers=["Someone"],
    )
    merged = merge({"youtube": [youtube], "spotify": [spotify], "beatport": [kept]})
    assert len(merged) == 1
    out = merged[0]
    assert out.ref == "beatport:b"
    assert out.album == "Album S"  # the better-ranked duplicate wins
    assert out.genre == "House"
    assert out.artwork == art_sp
    assert out.release_date == date(2020, 1, 2)
    assert out.label == "Label Y"  # "" counted as empty
    assert out.sub_genre == "Deep"
    assert out.bpm == 124.0  # 0.0 is no BPM
    assert out.duration_ms == 360_000
    assert out.isrc == "ISRC-Y"
    assert out.remixers == ["Someone"]
    assert out.title == "Song" and out.artists == ["Artist"]  # never filled
    assert out.extras["also_on"] == ["spotify:s", "youtube:y"]


def test_present_fields_are_never_overwritten() -> None:
    kept = tr("beatport", "b", album="Mine", bpm=128.0, genre="House", isrc="ISRC1")
    dup = tr("youtube", "y", album="Theirs", bpm=64.0, genre="Pop", isrc="isrc-1")
    out = merge({"beatport": [kept], "youtube": [dup]})[0]
    assert (out.album, out.bpm, out.genre, out.isrc) == ("Mine", 128.0, "House", "ISRC1")


def test_a_non_finite_bpm_counts_as_empty() -> None:
    out = merge(
        {
            "beatport": [tr("beatport", "b", bpm=math.nan)],
            "youtube": [tr("youtube", "y", bpm=126.0)],
        }
    )[0]
    assert out.bpm == 126.0


def test_a_filled_isrc_lets_later_copies_join_by_isrc() -> None:
    merged = merge(
        {
            "local": [tr("local", "file", playable=True)],
            "beatport": [tr("beatport", "b", isrc="ISRC1")],
            "spotify": [tr("spotify", "s", title="Song - 2011 Remaster", isrc="isrc1")],
        }
    )
    assert refs(merged) == ["local:file"]
    assert merged[0].isrc == "ISRC1"
    assert merged[0].extras["also_on"] == ["beatport:b", "spotify:s"]


def test_a_filled_duration_keeps_a_different_version_apart() -> None:
    merged = merge(
        {
            "spotify": [tr("spotify", "s")],  # no duration
            "youtube": [
                tr("youtube", "y1", duration_ms=200_000),
                tr("youtube", "y2", duration_ms=420_000),  # an hour-long loop, an extended cut
            ],
        }
    )
    assert refs(merged) == ["spotify:s", "youtube:y2"]
    assert merged[0].duration_ms == 200_000


KEY_CASES: list[tuple[str, dict[str, Any], list[dict[str, Any]], tuple[str | None, str | None]]] = [
    (
        "no key: both fields from the first duplicate with one",
        {},
        [{}, {"key_camelot": "8A", "key_text": "A min"}, {"key_camelot": "5A"}],
        ("8A", "A min"),
    ),
    (
        "no key: a duplicate's single field is taken alone",
        {},
        [{"key_text": "A minor"}],
        (None, "A minor"),
    ),
    (
        "Camelot only: the matching text is filled",
        {"key_camelot": "8A"},
        [{"key_text": "C min"}, {"key_text": "Am"}],
        ("8A", "Am"),
    ),
    (
        "text only: a different Camelot key is not paired with it",
        {"key_text": "A min"},
        [{"key_camelot": "5A", "key_text": "C min"}],
        (None, "A min"),
    ),
    (
        "text only: the matching Camelot key is filled",
        {"key_text": "A min"},
        [{"key_camelot": "08a"}],
        ("08a", "A min"),
    ),
    ("unreadable key: left alone", {"key_text": "?"}, [{"key_camelot": "8A"}], (None, "?")),
    (
        "an unreadable key on a duplicate is skipped",
        {},
        [{"key_text": "?"}, {"key_camelot": "8A"}],
        ("8A", None),
    ),
]


@pytest.mark.parametrize(
    ("kept", "dups", "expected"),
    [case[1:] for case in KEY_CASES],
    ids=[case[0] for case in KEY_CASES],
)
def test_key_fields_are_filled_as_one_key(
    kept: dict[str, Any], dups: list[dict[str, Any]], expected: tuple[str | None, str | None]
) -> None:
    results = {
        "beatport": [tr("beatport", "b", **kept)],
        "youtube": [tr("youtube", f"y{i}", **dup) for i, dup in enumerate(dups)],
    }
    merged = merge(results)
    assert len(merged) == 1
    assert (merged[0].key_camelot, merged[0].key_text) == expected


# --------------------------------------------------------------------------------------
# also_on
# --------------------------------------------------------------------------------------


def test_also_on_merges_existing_lists_and_never_lists_itself() -> None:
    kept = tr(
        "beatport", "b", extras={"also_on": ["tidal:t9", 42, "beatport:b"], "other": {"x": [1]}}
    )
    dup1 = tr("youtube", "y", extras={"also_on": ["soundcloud:c1"]})
    dup2 = tr("spotify", "s")
    out = merge({"beatport": [kept], "youtube": [dup1], "spotify": [dup2]})[0]
    assert out.extras["also_on"] == ["soundcloud:c1", "spotify:s", "tidal:t9", "youtube:y"]
    assert out.extras["other"] == {"x": [1]}
    assert kept.extras["also_on"] == ["tidal:t9", 42, "beatport:b"]  # input untouched


def test_tracks_without_duplicates_keep_their_extras() -> None:
    lone = tr("youtube", "y", extras={"also_on": ["x:1"], "channel": "c"})
    out = merge({"youtube": [lone]})[0]
    assert out.extras == {"also_on": ["x:1"], "channel": "c"}
    assert out is not lone and out.extras is not lone.extras


# --------------------------------------------------------------------------------------
# apply_filters
# --------------------------------------------------------------------------------------

FILTER_POOL = [
    tr(
        "p",
        "house",
        artists=["DJ One", "MC Two"],
        album="Nights",
        genre="House",
        bpm=128.0,
        key_camelot="8A",
    ),
    tr(
        "p",
        "house-caps",
        artists=["Other"],
        album="NIGHTS",
        genre=" HOUSE ",
        bpm=127.5,
        key_text="A minor",
    ),
    tr(
        "p", "techno", artists=["mc two"], album="Days", genre="Techno", bpm=128.5, key_camelot="5A"
    ),
    tr("p", "electro", artists=["Ölaf"], genre="Électro", bpm=126.5, key_text="C min"),
    tr("p", "nothing", artists=[], bpm=0.0),
    tr("p", "nan-bpm", bpm=math.nan, key_camelot="8A", key_text="C min"),
    tr("p", "fast", genre="Drum & Bass", bpm=174.4, key_camelot="12B"),
]

FILTER_CASES: list[tuple[str, list[tuple[str, list[str]]], list[str]]] = [
    ("no filters: everything", [], [t.key for t in FILTER_POOL]),
    ("genre, case-insensitive", [("genre", ["house"])], ["house", "house-caps"]),
    ("genre OR", [("genre", ["techno", "drum & bass"])], ["techno", "fast"]),
    ("genre keeps accents", [("genre", ["Electro"])], []),
    ("genre with accents", [("genre", ["électro"])], ["electro"]),
    ("genre: blank values match nothing", [("genre", ["  ", ""])], []),
    ("artist: any of the track's artists", [("artist", ["MC TWO"])], ["house", "techno"]),
    ("artist with accents", [("artist", ["ölaf"])], ["electro"]),
    ("album", [("album", ["nights"])], ["house", "house-caps"]),
    # Engine DJ rounds CAST(bpm + 0.5 AS int): 127.5 -> 128, 128.5 -> 129, 126.5 -> 127.
    ("bpm rounds the track's BPM", [("bpm", ["128"])], ["house", "house-caps"]),
    (
        "bpm values are numbers in any spelling",
        [("bpm", [" 128.0 ", "127.6"])],
        ["house", "house-caps"],
    ),
    ("bpm .5 rounds up, as Engine DJ rounds", [("bpm", ["127", "129"])], ["techno", "electro"]),
    ("bpm .5 never rounds down", [("bpm", ["126"])], []),
    ("bpm 174", [("bpm", ["174"])], ["fast"]),
    ("bpm: junk values are ignored", [("bpm", ["fast", "174"])], ["fast"]),
    ("bpm: only junk matches nothing", [("bpm", ["fast", "nan", "inf"])], []),
    ("key as Engine's key index", [("key", ["1"])], ["house", "house-caps", "nan-bpm"]),
    ("key indexes OR", [("key", ["23", "19"])], ["techno", "electro"]),  # 7A, 5A
    ("key index out of range", [("key", ["24", "-1", "01x"])], []),
    ("key in Camelot", [("key", ["8A"])], ["house", "house-caps", "nan-bpm"]),
    ("key spellings", [("key", ["Am"])], ["house", "house-caps", "nan-bpm"]),
    ("key in Open Key", [("key", ["1m"])], ["house", "house-caps", "nan-bpm"]),
    (
        "key words",
        [("key", ["A minor", "C min"])],
        ["house", "house-caps", "techno", "electro", "nan-bpm"],
    ),
    ("key: only junk matches nothing", [("key", ["?", "H#"])], []),
    ("key 12B", [("key", ["E maj"])], ["fast"]),
    (
        "AND across filters",
        [("genre", ["house", "techno"]), ("bpm", ["128"]), ("key", ["8A"])],
        ["house", "house-caps"],
    ),
    (
        "AND can exclude everything",
        [("genre", ["house"]), ("artist", ["mc two"]), ("album", ["days"])],
        [],
    ),
]


def _filters(spec: list[tuple[str, list[str]]]) -> list[TrackFilter]:
    return [TrackFilter.model_validate({"field": f, "values": v}) for f, v in spec]


@pytest.mark.parametrize(
    ("spec", "expected"),
    [case[1:] for case in FILTER_CASES],
    ids=[case[0] for case in FILTER_CASES],
)
def test_apply_filters(spec: list[tuple[str, list[str]]], expected: list[str]) -> None:
    kept = apply_filters(FILTER_POOL, _filters(spec))
    assert [t.key for t in kept] == expected
    assert all(any(t is p for p in FILTER_POOL) for t in kept)  # same objects, in order


def test_apply_filters_rejects_an_unknown_field() -> None:
    bogus = TrackFilter.model_construct(field="year", values=["2020"])
    with pytest.raises(ValueError, match="unknown filter field"):
        apply_filters(FILTER_POOL, [bogus])


@pytest.fixture
async def index(tmp_path: Path) -> AsyncIterator[TrackIndex]:
    db = Database(tmp_path / "hub.sqlite3")
    await db.open()
    try:
        idx = TrackIndex(db, FakeClock())
        await idx.upsert("p", FILTER_POOL)
        yield idx
    finally:
        await db.close()


async def test_apply_filters_matches_track_index_filter(index: TrackIndex) -> None:
    for name, spec, _expected in FILTER_CASES:
        filters = _filters(spec)
        from_index = [t.key for t in await index.filter("p", filters)]
        in_memory = [t.key for t in apply_filters(FILTER_POOL, filters)]
        assert in_memory == from_index, name


def test_one_isrc_with_different_mixes_stays_separate_rows() -> None:
    # Beatport gives the Extended and the Original Mix of a recording one ISRC.
    extended = tr("beatport", "1", title="High Note", mix="Extended Mix", isrc="GBAAA2600001")
    original = tr("beatport", "2", title="High Note", mix="Original Mix", isrc="GBAAA2600001")
    radio = tr("beatport", "3", title="High Note (Radio Edit)", isrc="GBAAA2600001")
    plain = tr("beatport", "4", title="High Note", isrc="GBAAA2600001")
    merged = merge({"beatport": [extended, original, radio, plain]}, cross=False)
    # "Original Mix" and no mix are one version; the others stay their own rows.
    assert refs(merged) == ["beatport:1", "beatport:2", "beatport:3"]
    assert merged[1].extras["also_on"] == ["beatport:4"]
