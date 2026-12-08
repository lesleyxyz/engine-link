"""Engine DJ's value semantics (hub/core/engine_values.py): key indexes, BPM rounding,
ratings and browse-column filter values, as reverse-engineered from Engine DJ 5.1.0."""

from __future__ import annotations

import math
from typing import Any

import pytest

from hub.core.engine_values import (
    engine_filters,
    filter_key,
    key_from_index,
    key_index,
    parse_bpm_value,
    parse_key_index,
    rating_value,
    round_bpm,
    unsatisfiable,
)
from hub.core.models import TrackFilter
from hub.core.musickeys import MusicalKey, parse_key

# Engine DJ's key-name table, notation 4 (Camelot), indexed by the database key value.
ENGINE_CAMELOT = (
    "8B 8A 9B 9A 10B 10A 11B 11A 12B 12A 1B 1A 2B 2A 3B 3A 4B 4A 5B 5A 6B 6A 7B 7A".split()
)


def test_key_index_matches_engine_djs_table() -> None:
    for index, camelot in enumerate(ENGINE_CAMELOT):
        key = parse_key(camelot)
        assert key is not None
        assert key_index(key) == index, camelot
        assert key_from_index(index) == key
    assert key_index(MusicalKey(number=8, minor=False)) == 0  # C major
    assert key_index(MusicalKey(number=8, minor=True)) == 1  # A minor, what "1" means


@pytest.mark.parametrize("value", [-1, 24, 99, True, None, 1.0, "1"])
def test_key_from_index_refuses_anything_else(value: Any) -> None:
    assert key_from_index(value) is None


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("0", 0),
        ("1", 1),
        ("23", 23),
        ("9", 9),
        (7, 7),
        ("24", None),
        ("-1", None),
        ("+1", None),
        (" 1", None),
        ("1.0", None),
        ("１", None),  # fullwidth digit
        ("٣", None),  # Arabic-Indic digit
        ("001", None),
        ("", None),
        ("8A", None),
        (None, None),
        (True, None),
        (-1, None),
        (24, None),
    ],
)
def test_parse_key_index(value: Any, expected: int | None) -> None:
    assert parse_key_index(value) == expected


@pytest.mark.parametrize(
    ("value", "camelot"),
    [
        ("1", "8A"),  # Engine's index, what players send
        ("0", "8B"),
        (" 23 ", "7A"),
        ("19", "5A"),
        ("8A", "8A"),  # lenient: Engine DJ itself matches nothing for these
        ("A minor", "8A"),
        ("1m", "8A"),
        ("24", None),
        ("-1", None),
        ("H#", None),
        ("", None),
    ],
)
def test_filter_key(value: str, camelot: str | None) -> None:
    key = filter_key(value)
    assert (key.camelot if key is not None else None) == camelot


@pytest.mark.parametrize(
    ("bpm", "expected"),
    [
        (128.0, 128),
        (127.5, 128),
        (126.5, 127),  # half up, never to even (Python's round() gives 126)
        (128.5, 129),
        (128.49, 128),
        (174.4, 174),
        (0.4, None),
        (0.5, 1),
        (0.0, None),
        (-120.0, None),
        (None, None),
        (math.nan, None),
        (math.inf, None),
        (True, None),
        (120, 120),
    ],
)
def test_round_bpm_like_engine_dj(bpm: Any, expected: int | None) -> None:
    assert round_bpm(bpm) == expected


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("128", 128),
        (" 128.0 ", 128),
        ("127.5", 128),
        ("126.5", 127),
        ("fast", None),
        ("nan", None),
        ("inf", None),
        ("0", None),
        ("-5", None),
        ("", None),
    ],
)
def test_parse_bpm_value(value: str, expected: int | None) -> None:
    assert parse_bpm_value(value) == expected


@pytest.mark.parametrize(
    ("value", "expected"),
    [(0, 0), (20, 20), (100, 100), (59.6, 60), (-1, None), (101, None), ("80", None), (None, None)],
)
def test_rating_value(value: Any, expected: int | None) -> None:
    assert rating_value(value) == expected


def f(field: str, *values: str) -> TrackFilter:
    return TrackFilter.model_validate({"field": field, "values": list(values)})


def test_engine_filters_convert_merge_and_drop() -> None:
    assert engine_filters([]) == []
    assert engine_filters(
        [
            f("key", "1", "23", "1"),
            f("bpm", "128", " 127.6 ", "fast"),
            f("genre", " House ", "", "House"),
            f("key", "8A", "Am", "5"),  # merged into the first key filter (OR)
            f("album"),  # no values: no restriction, as in Engine DJ
        ]
    ) == [f("key", "8A", "7A", "10A"), f("bpm", "128"), f("genre", "House")]


def test_engine_filters_keep_a_filter_that_matches_nothing() -> None:
    converted = engine_filters([f("genre", "House"), f("key", "24", "nope")])
    assert converted == [f("genre", "House"), f("key")]
    assert unsatisfiable(converted)
    assert not unsatisfiable(engine_filters([f("key", "3"), f("artist")]))
