"""Beatport API v4 JSON -> normalized models (hub/providers/beatport/mapping.py).

The fixtures in tests/fixtures/beatport/ are synthetic: no Beatport account was available to
record real responses. Their shapes follow beets-beatport4's test fixtures (commit 2b4cd07)
and the v4 objects as far as they are known: a key with ``camelot_number`` /
``camelot_letter``, the cover under ``release.image`` with a ``{w}x{h}`` ``dynamic_uri``,
the label under ``release``, the waveform as the track-level ``image``.
"""

from __future__ import annotations

import copy
import json
import logging
from datetime import date
from pathlib import Path
from typing import Any

import pytest

from hub.core.models import ArtworkRef
from hub.core.musickeys import MusicalKey
from hub.providers.beatport.mapping import (
    ChartInfo,
    GenreInfo,
    MappingError,
    artwork_ref,
    beatport_key_name,
    map_key,
    map_track,
    map_tracks,
    parse_chart,
    parse_genres,
    resize_image_url,
)

FIXTURES = Path(__file__).parent / "fixtures" / "beatport"
COVER = "https://geo-media.beatport.com/image_size/{size}/2b3c4d5e-6f70-4812-9a3b-4c5d6e7f8091.jpg"


def load(name: str) -> Any:
    return json.loads((FIXTURES / name).read_text(encoding="utf-8"))


def full_track() -> dict[str, Any]:
    return copy.deepcopy(load("track.json"))


# Beatport-style key names for all 24 keys, mixing the ♯/♭ and #/b spellings.
KEY_NAMES: dict[str, str] = {
    "1A": "G♯ Minor",
    "2A": "D♯ Minor",
    "3A": "B♭ Minor",
    "4A": "F Minor",
    "5A": "C Minor",
    "6A": "G Minor",
    "7A": "D Minor",
    "8A": "A Minor",
    "9A": "E Minor",
    "10A": "B Minor",
    "11A": "F♯ Minor",
    "12A": "C# Minor",
    "1B": "B Major",
    "2B": "F♯ Major",
    "3B": "D♭ Major",
    "4B": "A♭ Major",
    "5B": "E♭ Major",
    "6B": "Bb Major",
    "7B": "F Major",
    "8B": "C Major",
    "9B": "G Major",
    "10B": "D Major",
    "11B": "A Major",
    "12B": "E Major",
}
ALL_CAMELOT = list(KEY_NAMES)


def expected_text(code: str) -> str:
    return MusicalKey(number=int(code[:-1]), minor=code.endswith("A")).text


# --------------------------------------------------------------------------------------
# Full mapping
# --------------------------------------------------------------------------------------


def test_full_track_maps_every_field() -> None:
    track = map_track(load("track.json"), image_size=200)

    assert track.provider == "beatport"
    assert track.key == "18820001"
    assert track.ref == "beatport:18820001"
    assert track.title == "Midnight Circuit"
    assert track.mix == "Original Mix"  # kept, not stripped
    assert track.artists == ["Neon Harbor", "Sigur Rósa"]
    assert track.remixers == ["Retro Pulse"]
    assert track.album == "Neon Dreams EP"
    assert track.label == "Future Sounds"
    assert track.genre == "Techno (Peak Time / Driving)"
    assert track.sub_genre == "Driving"
    assert track.bpm == 126.0
    assert track.key_camelot == "8A"
    assert track.key_text == "A min"
    assert track.duration_ms == 420_000
    assert track.release_date == date(2024, 3, 15)  # publish_date wins over new_release_date
    assert track.isrc == "GBXYZ2400101"
    assert track.artwork == ArtworkRef(
        provider="beatport", key="img:41000002", url=COVER.format(size="200x200")
    )
    assert track.web_url == "https://www.beatport.com/track/midnight-circuit/18820001"
    assert track.playable is False
    assert track.extras == {"slug": "midnight-circuit", "release_id": 4400001, "label_id": 201}


def test_no_audio_or_sample_urls_are_kept() -> None:
    track = map_track(load("track.json"))
    dumped = track.model_dump_json()
    assert "geo-samples" not in dumped
    assert "sample" not in dumped
    assert "price" not in dumped


def test_search_fixture_maps_all_results() -> None:
    tracks = map_tracks(load("search_tracks.json")["tracks"], image_size=200)
    assert [t.key for t in tracks] == ["18820001", "18820002", "18820003"]
    assert [t.mix for t in tracks] == ["Original Mix", "Extended Mix", "Retro Pulse Remix"]
    assert tracks[1].artists == ["Neon Harbor", "Lumi Vale"]
    assert tracks[2].remixers == ["Retro Pulse"]
    assert tracks[2].key_camelot == "5B"  # camelot fields of "E♭ Major"
    assert tracks[2].isrc is None
    assert tracks[2].sub_genre is None  # "sub_genre": null
    assert tracks[2].genre == "Melodic House & Techno"


def test_minimal_track_leaves_optional_fields_empty() -> None:
    track = map_track({"id": 1, "name": "Bare"})
    assert track.key == "1"
    assert track.title == "Bare"
    assert track.artists == []
    assert track.remixers == []
    for field in (
        "mix",
        "album",
        "label",
        "genre",
        "sub_genre",
        "bpm",
        "key_camelot",
        "key_text",
        "duration_ms",
        "release_date",
        "isrc",
        "artwork",
        "web_url",
    ):
        assert getattr(track, field) is None, field
    assert track.extras == {}


def test_null_optional_fields_are_tolerated() -> None:
    data = {
        "id": 7,
        "name": "Nulls",
        "mix_name": None,
        "artists": None,
        "remixers": None,
        "bpm": None,
        "key": None,
        "genre": None,
        "sub_genre": None,
        "release": None,
        "label": None,
        "isrc": None,
        "length_ms": None,
        "length": None,
        "publish_date": None,
        "new_release_date": None,
        "slug": None,
        "image": None,
    }
    track = map_track(data)
    assert track.title == "Nulls"
    assert track.artwork is None
    assert track.extras == {}


def test_malformed_optional_fields_are_dropped_not_the_track() -> None:
    data = {
        "id": "42",
        "name": "Odd Types",
        "mix_name": 12,
        "artists": [{"name": "Good"}, None, {"id": 3}, "Plain String", {"name": ""}],
        "remixers": "not a list",
        "bpm": True,
        "key": ["not", "a", "dict"],
        "genre": "House",
        "sub_genre": 5,
        "release": "nope",
        "isrc": "N/A",
        "length_ms": -5,
        "publish_date": "someday",
        "slug": {"x": 1},
        "image": {"uri": "ftp://example.com/x.jpg"},
    }
    track = map_track(data)
    assert track.key == "42"
    assert track.mix == "12"
    assert track.artists == ["Good", "Plain String"]
    assert track.remixers == []
    assert track.bpm is None
    assert track.key_camelot is None
    assert track.genre is None
    assert track.sub_genre is None
    assert track.album is None
    assert track.isrc is None
    assert track.duration_ms is None
    assert track.release_date is None
    assert track.web_url is None
    assert track.artwork is None


@pytest.mark.parametrize(
    "data",
    [
        None,
        [],
        "track",
        {"name": "No id"},
        {"id": None, "name": "No id"},
        {"id": "abc", "name": "Non-numeric id"},
        {"id": -3, "name": "Negative id"},
        {"id": True, "name": "Bool id"},
        {"id": 5},
        {"id": 5, "name": ""},
        {"id": 5, "name": " \x00\x01 "},
    ],
)
def test_tracks_without_id_or_name_raise(data: Any) -> None:
    with pytest.raises(MappingError):
        map_track(data)


def test_strings_are_sanitized() -> None:
    track = map_track(
        {
            "id": 9,
            "name": "Mid\x00night\tCircuit",
            "mix_name": "Dub\ud800 Mix",
            "artists": [{"name": "  Neon \n Harbor  "}],
        }
    )
    assert track.title == "Mid night Circuit"
    assert track.mix == "Dub� Mix"
    assert track.artists == ["Neon Harbor"]
    track.model_dump_json().encode("utf-8")  # valid UTF-8 all the way


def test_mix_name_is_kept_verbatim() -> None:
    for mix in ("Original Mix", "Extended Mix", "Radio Edit", "VIP"):
        assert map_track({"id": 1, "name": "T", "mix_name": mix}).mix == mix


# --------------------------------------------------------------------------------------
# Keys
# --------------------------------------------------------------------------------------


@pytest.mark.parametrize("code", ALL_CAMELOT)
def test_all_24_keys_from_camelot_fields(code: str) -> None:
    number, letter = int(code[:-1]), code[-1]
    data = {
        "id": 1,
        "name": "T",
        # The name is deliberately wrong: the explicit Camelot fields must win.
        "key": {"camelot_number": number, "camelot_letter": letter, "name": "C Major"},
    }
    track = map_track(data)
    assert track.key_camelot == code
    assert track.key_text == expected_text(code)


@pytest.mark.parametrize("code", ALL_CAMELOT)
def test_all_24_keys_from_key_name_fallback(code: str) -> None:
    track = map_track({"id": 1, "name": "T", "key": {"name": KEY_NAMES[code]}})
    assert track.key_camelot == code
    assert track.key_text == expected_text(code)


@pytest.mark.parametrize("code", ALL_CAMELOT)
def test_all_24_keys_from_flat_key_name(code: str) -> None:
    track = map_track({"id": 1, "name": "T", "key_name": KEY_NAMES[code]})
    assert track.key_camelot == code


@pytest.mark.parametrize(
    ("key", "expected"),
    [
        ({"camelot_number": "8", "camelot_letter": "a"}, "8A"),  # string number, lower letter
        ({"camelot_number": 8.0, "camelot_letter": "B"}, "8B"),
        ({"camelot_number": 13, "camelot_letter": "A", "name": "E Minor"}, "9A"),  # bad -> name
        ({"camelot_number": 4, "camelot_letter": "C", "name": "F Minor"}, "4A"),
        ({"camelot_number": 4.5, "camelot_letter": "A", "name": "D Major"}, "10B"),
        ({"camelot_number": None, "camelot_letter": None, "name": "G Minor"}, "6A"),
        ({"name": "Unknown"}, None),
        ({"camelot_number": 0, "camelot_letter": "A"}, None),
        ({}, None),
        (None, None),
        ("A Minor", "8A"),  # a bare name string
    ],
)
def test_key_edge_cases(key: Any, expected: str | None) -> None:
    mapped = map_key(key)
    assert (mapped.camelot if mapped else None) == expected


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("8A", "A Minor"),
        ("Ebm", "Eb Minor"),
        ("D♯ Minor", "Eb Minor"),
        ("2B", "F# Major"),
        ("Gb Major", "F# Major"),
        ("C", "C Major"),
        ("nonsense", None),
        ("", None),
    ],
)
def test_beatport_key_name_for_filters(value: str, expected: str | None) -> None:
    assert beatport_key_name(value) == expected


# --------------------------------------------------------------------------------------
# Images
# --------------------------------------------------------------------------------------


def test_resize_image_url_fills_both_placeholders() -> None:
    assert resize_image_url("https://x/image_size/{w}x{h}/a.jpg", 250) == (
        "https://x/image_size/250x250/a.jpg"
    )
    assert resize_image_url("https://x/a.jpg", 250) == "https://x/a.jpg"
    # A stray brace does not break it (beets' str.format would raise).
    assert resize_image_url("https://x/{w}x{h}/{weird}.jpg", 64) == "https://x/64x64/{weird}.jpg"


@pytest.mark.parametrize("size", [64, 200, 500, 1400])
def test_cover_is_resized_to_image_size(size: int) -> None:
    ref = map_track(load("track.json"), image_size=size).artwork
    assert ref is not None
    assert ref.url == COVER.format(size=f"{size}x{size}")
    assert ref.key == "img:41000002"  # stable for the same image whatever the size


def test_image_size_zero_uses_the_original() -> None:
    ref = map_track(load("track.json"), image_size=0).artwork
    assert ref is not None
    assert ref.url == COVER.format(size="1400x1400")


def test_release_uri_is_used_when_dynamic_uri_is_missing() -> None:
    data = full_track()
    del data["release"]["image"]["dynamic_uri"]
    ref = map_track(data).artwork
    assert ref is not None
    assert ref.url == COVER.format(size="1400x1400")
    assert ref.key == "img:41000002"


def test_track_image_is_the_fallback_without_a_release_image() -> None:
    data = full_track()
    data["release"]["image"] = None
    ref = map_track(data, image_size=200).artwork
    assert ref == ArtworkRef(
        provider="beatport",
        key="img:41000001",
        url="https://geo-media.beatport.com/image_size/200x200/9f8e7d6c-5b4a-4392-8170-6f5e4d3c2b1a.png",
    )
    del data["image"]["dynamic_uri"]
    ref = map_track(data, image_size=200).artwork
    assert ref is not None
    assert ref.url.endswith("/1500x250/9f8e7d6c-5b4a-4392-8170-6f5e4d3c2b1a.png")


def test_no_usable_image_gives_no_artwork() -> None:
    data = full_track()
    data["release"]["image"] = {"id": 1, "uri": "", "dynamic_uri": None}
    data["image"] = {"id": 2, "uri": "javascript:alert(1)"}
    assert map_track(data).artwork is None


def test_image_without_id_gets_a_stable_hashed_key() -> None:
    data = {
        "id": 1,
        "name": "T",
        "release": {
            "image": {"dynamic_uri": "https://geo-media.beatport.com/image_size/{w}x{h}/z.jpg"}
        },
    }
    small = artwork_ref(data, image_size=100)
    large = artwork_ref(data, image_size=600)
    assert small is not None and large is not None
    assert small.key == large.key
    assert small.key.startswith("img:h") and len(small.key) == len("img:h") + 16
    assert small.url == "https://geo-media.beatport.com/image_size/100x100/z.jpg"


def test_flat_search_shape_is_understood() -> None:
    data = {
        "track_id": 5,
        "track_name": "Flat Track",
        "mix_name": "Extended Mix",
        "artists": [{"artist_id": 1, "artist_name": "Flat Artist"}],
        "genre": [{"genre_id": 5, "genre_name": "House"}],
        "key_name": "A Minor",
        "bpm": 124,
        "release": {
            "release_id": 9,
            "release_name": "Flat Release",
            "release_image_uri": "https://geo-media.beatport.com/image_size/1400x1400/f.jpg",
            "release_image_dynamic_uri": "https://geo-media.beatport.com/image_size/{w}x{h}/f.jpg",
        },
        "label": {"label_id": 3, "label_name": "Flat Label"},
    }
    track = map_track(data, image_size=200)
    assert track.key == "5"
    assert track.title == "Flat Track"
    assert track.artists == ["Flat Artist"]
    assert track.genre == "House"
    assert track.key_camelot == "8A"
    assert track.album == "Flat Release"
    assert track.label == "Flat Label"
    assert track.extras == {"release_id": 9, "label_id": 3}
    assert track.artwork is not None
    assert track.artwork.url == "https://geo-media.beatport.com/image_size/200x200/f.jpg"


# --------------------------------------------------------------------------------------
# Other fields
# --------------------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("data", "expected"),
    [
        ({"length_ms": 420000}, 420_000),
        ({"length_ms": "385000"}, 385_000),
        ({"length_ms": 0, "length": "6:25"}, 385_000),  # beets-beatport4's fallback
        ({"length": "7:00"}, 420_000),
        ({"length": "1:02:03"}, 3_723_000),
        ({"length": "abc"}, None),
        ({"length": "0:00"}, None),
        ({}, None),
    ],
)
def test_duration(data: dict[str, Any], expected: int | None) -> None:
    assert map_track({"id": 1, "name": "T", **data}).duration_ms == expected


@pytest.mark.parametrize(
    ("data", "expected"),
    [
        ({"publish_date": "2024-03-15", "new_release_date": "2024-03-08"}, date(2024, 3, 15)),
        ({"new_release_date": "2024-03-08"}, date(2024, 3, 8)),
        ({"publish_date": "soon", "new_release_date": "2024-03-08"}, date(2024, 3, 8)),
        ({"publish_date": "2024-03-15T00:00:00Z"}, date(2024, 3, 15)),
        ({"release": {"publish_date": "2023-01-02"}}, date(2023, 1, 2)),
        ({"publish_date": "2024-02-30"}, None),
    ],
)
def test_release_date(data: dict[str, Any], expected: date | None) -> None:
    assert map_track({"id": 1, "name": "T", **data}).release_date == expected


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        (126, 126.0),
        (127.5, 127.5),
        ("128", 128.0),
        (0, None),
        (-4, None),
        ("fast", None),
        (None, None),
    ],
)
def test_bpm(value: Any, expected: float | None) -> None:
    assert map_track({"id": 1, "name": "T", "bpm": value}).bpm == expected


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("GBXYZ2400101", "GBXYZ2400101"),
        ("gb-xyz-24-00101", "GBXYZ2400101"),
        (" GBXYZ2400101 ", "GBXYZ2400101"),
        ("N/A", None),
        ("", None),
        (123, None),
    ],
)
def test_isrc(value: Any, expected: str | None) -> None:
    assert map_track({"id": 1, "name": "T", "isrc": value}).isrc == expected


def test_label_falls_back_to_the_release_label_and_top_level_wins() -> None:
    data = full_track()
    assert map_track(data).label == "Future Sounds"
    data["label"] = {"id": 7, "name": "Top Level Label"}
    track = map_track(data)
    assert track.label == "Top Level Label"
    assert track.extras["label_id"] == 7


def test_web_url_needs_a_slug_and_is_quoted() -> None:
    assert map_track({"id": 3, "name": "T"}).web_url is None
    assert (
        map_track({"id": 3, "name": "T", "slug": "a b/c"}).web_url
        == "https://www.beatport.com/track/a%20b%2Fc/3"
    )


def test_map_tracks_skips_unreadable_and_repeated_entries(caplog: pytest.LogCaptureFixture) -> None:
    good = {"id": 1, "name": "One"}
    items = [good, {"name": "no id"}, None, {"id": 2, "name": "Two"}, dict(good, name="Dup")]
    with caplog.at_level(logging.DEBUG):
        tracks = map_tracks(items, log=logging.getLogger("test.beatport.mapping"))
    assert [(t.key, t.title) for t in tracks] == [("1", "One"), ("2", "Two")]
    assert "skipped 2 unreadable Beatport tracks" in caplog.text


# --------------------------------------------------------------------------------------
# Genres and charts
# --------------------------------------------------------------------------------------


def test_parse_genres_skips_disabled_and_broken_entries() -> None:
    items = [
        *load("genres.json")["results"],
        {"id": 6, "name": "Duplicate"},
        {"name": "No id"},
        "x",
    ]
    genres = parse_genres(items)
    assert [(g.id, g.name) for g in genres] == [
        ("6", "Techno (Peak Time / Driving)"),
        ("5", "House"),
        ("1", "Drum & Bass"),
        ("90", "Melodic House & Techno"),
        ("12", "Deep House"),
    ]
    assert genres[0].slug == "techno-peak-time-driving"


def test_genre_info_json_round_trip() -> None:
    genre = GenreInfo(id="6", name="Techno", slug="techno")
    assert GenreInfo.from_json(genre.to_json()) == genre
    assert GenreInfo.from_json({"id": "x", "name": "Bad"}) is None
    assert GenreInfo.from_json(None) is None


def test_chart_titles_name_the_curator() -> None:
    charts = [parse_chart(item) for item in load("charts.json")["results"]]
    assert [c.title for c in charts] == [
        "March Peak Time Picks — Neon Harbor",
        "Staff Picks: Melodic — Beatport",
        "Curated Warm-Up — Lumi Vale",
        "Untitled Owner Chart",
    ]
    assert [c.track_count for c in charts] == [10, 20, 15, 8]
    assert charts[0] == ChartInfo(
        id="801001", name="March Peak Time Picks", curator="Neon Harbor", track_count=10
    )


def test_chart_edge_cases() -> None:
    assert parse_chart({"id": 1, "name": "Same", "curator": "same"}).title == "Same"
    assert parse_chart({"id": 1, "name": "Str", "curator": "DJ X"}).title == "Str — DJ X"
    assert parse_chart({"id": 1, "name": "N", "track_count": -1}).track_count is None
    for bad in ({"name": "no id"}, {"id": 1}, None, {"id": "x", "name": "n"}):
        with pytest.raises(MappingError):
            parse_chart(bad)
