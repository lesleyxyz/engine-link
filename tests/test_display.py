"""Display rules (hub/core/display.py): one Track -> one TrackView row, and sorting."""

from __future__ import annotations

import math
import re
from datetime import UTC, date, datetime
from typing import Any

import pytest

from hub.config import DisplayConfig
from hub.core.display import (
    DEFAULT_TAG_FORMAT,
    artwork_digest,
    display_date_added,
    display_genre,
    display_key,
    display_key_index,
    display_length,
    display_rating,
    display_title,
    display_year,
    format_tag,
    parse_artwork_id,
    sort_tracks,
    track_view,
)
from hub.core.models import ArtworkRef, SortSpec, Track
from tests.fakes import sample_track


def view(track: Track, *, tag: str | None = None, artwork: bytes | None = None, **cfg: Any):
    return track_view(track, "42", config=DisplayConfig(**cfg), tag=tag, artwork=artwork)


# --------------------------------------------------------------------------------------
# Title and mix
# --------------------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("title", "mix", "expected"),
    [
        ("Strobe", "Extended Mix", "Strobe (Extended Mix)"),
        ("Strobe", None, "Strobe"),
        ("Strobe", "", "Strobe"),
        ("Strobe", "   ", "Strobe"),
        ("Strobe (Extended Mix)", "Extended Mix", "Strobe (Extended Mix)"),
        ("Strobe (extended mix)", "Extended Mix", "Strobe (extended mix)"),
        ("Strobe - Club Edit", "Club Edit", "Strobe - Club Edit"),
        ("Café [Remixé]", "remixe", "Café [Remixé]"),
        ("Viper", "VIP", "Viper (VIP)"),  # whole words only
        ("Remix Culture", "Mix", "Remix Culture (Mix)"),
        ("Song", "Original Mix", "Song (Original Mix)"),
        ("", "Edit", "(Edit)"),
        ("  Spaced   Out  ", "  Dub  ", "Spaced Out (Dub)"),
    ],
)
def test_title_gets_the_mix_unless_it_already_names_it(
    title: str, mix: str | None, expected: str
) -> None:
    track = sample_track(title=title, mix=mix)
    assert display_title(track) == expected
    assert view(track, tag_field="none").title == expected


# --------------------------------------------------------------------------------------
# The provider tag
# --------------------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("tag_field", "tag", "title", "artist", "comment"),
    [
        ("title", "YT", "[YT] Song (Edit)", "A, B", None),
        ("artist", "YT", "Song (Edit)", "[YT] A, B", None),
        ("comment", "YT", "Song (Edit)", "A, B", "[YT]"),
        ("none", "YT", "Song (Edit)", "A, B", None),
        ("title", None, "Song (Edit)", "A, B", None),  # Local: no tag
        ("title", "  ", "Song (Edit)", "A, B", None),
        ("artist", None, "Song (Edit)", "A, B", None),
        ("comment", None, "Song (Edit)", "A, B", None),
    ],
)
def test_tag_goes_into_the_configured_field(
    tag_field: str, tag: str | None, title: str, artist: str, comment: str | None
) -> None:
    track = sample_track(title="Song", mix="Edit", artists=["A", "B"])
    row = view(track, tag=tag, tag_field=tag_field)
    assert (row.title, row.artist, row.comment) == (title, artist, comment)


def test_tag_on_an_empty_artist_still_shows() -> None:
    row = view(sample_track(artists=[]), tag="BP", tag_field="artist")
    assert row.artist == "[BP]"


@pytest.mark.parametrize(
    ("fmt", "expected"),
    [
        ("[{tag}] ", "[YT] "),
        ("{tag}: ", "YT: "),
        ("({tag})", "(YT)"),
        ("{tag!r} ", "'YT' "),
        ("{missing} ", DEFAULT_TAG_FORMAT.format(tag="YT")),  # malformed: the default
        ("{0} ", DEFAULT_TAG_FORMAT.format(tag="YT")),
        ("{tag", DEFAULT_TAG_FORMAT.format(tag="YT")),
        ("no placeholder ", "no placeholder "),
    ],
)
def test_tag_format(fmt: str, expected: str) -> None:
    assert format_tag("YT", fmt) == expected


def test_tag_format_without_a_tag_is_empty() -> None:
    assert format_tag(None, "[{tag}] ") == ""
    assert format_tag("", "[{tag}] ") == ""


def test_custom_tag_format_in_the_title() -> None:
    row = view(sample_track(title="Song"), tag="SP", tag_field="title", tag_format="{tag} | ")
    assert row.title == "SP | Song"


# --------------------------------------------------------------------------------------
# Other fields
# --------------------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("genre", "sub", "expected"),
    [
        ("House", "Deep House", "House / Deep House"),
        ("House", "house", "House"),
        ("Électro", "electro", "Électro"),  # accents folded for the comparison
        ("House", None, "House"),
        (None, "Deep House", "Deep House"),
        (None, None, None),
        ("  ", "", None),
    ],
)
def test_genre_and_sub_genre(genre: str | None, sub: str | None, expected: str | None) -> None:
    track = sample_track(genre=genre, sub_genre=sub)
    assert display_genre(track) == expected
    assert view(track).genre == expected


@pytest.mark.parametrize(
    ("camelot", "text", "fmt", "expected"),
    [
        ("8A", None, "camelot", "8A"),
        ("8A", None, "openkey", "1m"),
        ("8A", None, "text", "A min"),
        (None, "A Minor", "camelot", "8A"),
        (None, "F# major", "camelot", "2B"),
        ("garbage", "C maj", "camelot", "8B"),  # falls back to key_text
        ("garbage", None, "camelot", None),
        (None, None, "camelot", None),
        ("12b", None, "text", "E maj"),
    ],
)
def test_key_formats(camelot: str | None, text: str | None, fmt: Any, expected: str | None) -> None:
    track = sample_track(key_camelot=camelot, key_text=text)
    assert display_key(track, fmt) == expected
    assert view(track, key_format=fmt).key == expected


@pytest.mark.parametrize(
    ("ms", "expected"),
    [(180_000, 180), (180_499, 180), (180_500, 180), (181_500, 182), (999, 1), (400, None)],
)
def test_length_is_rounded_seconds(ms: int, expected: int | None) -> None:
    assert display_length(sample_track(duration_ms=ms)) == expected


@pytest.mark.parametrize("ms", [None, 0, -5])
def test_unknown_length(ms: int | None) -> None:
    assert view(sample_track(duration_ms=ms)).length_seconds is None


@pytest.mark.parametrize(
    ("bpm", "expected"),
    [(128.0, 128.0), (127.5, 127.5), (0.0, None), (-1.0, None), (math.nan, None), (math.inf, None)],
)
def test_bpm(bpm: float, expected: float | None) -> None:
    assert view(sample_track(bpm=bpm)).bpm == expected


@pytest.mark.parametrize(
    ("release", "extras", "expected"),
    [
        (date(2019, 5, 1), {}, 2019),
        (date(2019, 5, 1), {"year": 2001}, 2019),  # release_date wins
        (None, {"year": 2001}, 2001),
        (None, {"year": "1999"}, 1999),
        (None, {"year": " 1999 "}, 1999),
        (None, {"year": "19x9"}, None),
        (None, {"year": True}, None),
        (None, {"year": 12}, None),
        (None, {"year": 12345}, None),
        (None, {"year": 2001.0}, None),
        (None, {}, None),
    ],
)
def test_year(release: date | None, extras: dict[str, Any], expected: int | None) -> None:
    track = sample_track(release_date=release, extras=extras)
    assert display_year(track) == expected
    assert view(track).year == expected


def test_full_row() -> None:
    track = Track(
        provider="beatport",
        key="123",
        title="Opus",
        artists=["Eric Prydz"],
        mix="Original Mix",
        remixers=["A", "", "B"],
        album="Opus",
        label="Pryda",
        genre="Progressive House",
        sub_genre="Melodic",
        bpm=126.0,
        key_camelot="5A",
        duration_ms=543_210,
        release_date=date(2016, 2, 5),
    )
    row = track_view(track, "7", config=DisplayConfig(), tag="BP", artwork=b"\xff\xd8jpeg")
    assert row.model_dump() == {
        "wire_id": "7",
        "ref": "beatport:123",
        "title": "Opus (Original Mix)",
        "artist": "Eric Prydz",
        "album": "Opus",
        "genre": "Progressive House / Melodic",
        "label": "Pryda",
        "comment": "[BP]",  # the provider tag's default place
        "remixer": "A, B",
        "composer": None,
        "key": "5A",
        "bpm": 126.0,
        "length_seconds": 543,
        "year": 2016,
        "rating": None,
        "date_added": None,
        "artwork": b"\xff\xd8jpeg",
        "key_index": 19,  # 5A
        "artwork_id": None,  # no cover
    }


def test_empty_optional_fields_are_none() -> None:
    row = view(sample_track(artists=[], album="  ", label="", genre=None), artwork=b"")
    assert row.artist is None and row.album is None and row.label is None
    assert row.remixer is None and row.genre is None and row.artwork is None


def test_everything_is_sanitized() -> None:
    track = sample_track(
        title="Bad\x00Title\ud800",
        mix="Dub\x07",
        artists=["Ar\ttist", "\x1f"],
        album="Al\nbum",
        label="La\x7fbel",
        genre="Ge\x85nre",
    )
    row = view(track, tag="Y\x00T", tag_field="title")
    for text in (row.title, row.artist, row.album, row.label, row.genre):
        assert text is not None
        text.encode("utf-8")  # valid UTF-8: no lone surrogates
        assert not any(ord(ch) < 0x20 or 0x7F <= ord(ch) <= 0x9F for ch in text)
    assert row.title == "[Y T] Bad Title� (Dub)"
    assert row.artist == "Ar tist"
    assert row.album == "Al bum"


# --------------------------------------------------------------------------------------
# Sorting
# --------------------------------------------------------------------------------------


def keys(tracks: list[Track]) -> list[str]:
    return [t.key for t in tracks]


def test_sort_by_title_ignores_case_and_accents() -> None:
    tracks = [
        sample_track(key="1", title="banana"),
        sample_track(key="2", title="Äpfel"),
        sample_track(key="3", title="cherry"),
    ]
    assert keys(sort_tracks(tracks, [SortSpec(field="title")])) == ["2", "1", "3"]
    desc = sort_tracks(tracks, [SortSpec(field="title", descending=True)])
    assert keys(desc) == ["3", "1", "2"]


def test_missing_values_sort_last_in_both_directions() -> None:
    tracks = [
        sample_track(key="none1"),
        sample_track(key="slow", bpm=90.0),
        sample_track(key="none2", bpm=None),
        sample_track(key="fast", bpm=140.0),
    ]
    assert keys(sort_tracks(tracks, [SortSpec(field="bpm")])) == ["slow", "fast", "none1", "none2"]
    desc = sort_tracks(tracks, [SortSpec(field="bpm", descending=True)])
    assert keys(desc) == ["fast", "slow", "none1", "none2"]


def test_sort_is_stable_and_multi_key() -> None:
    tracks = [
        sample_track(key="a", genre="House", bpm=125.0),
        sample_track(key="b", genre="Techno", bpm=130.0),
        sample_track(key="c", genre="house", bpm=120.0),
        sample_track(key="d", genre="Techno", bpm=130.0),
        sample_track(key="e", genre="House", bpm=125.0),
    ]
    out = sort_tracks(tracks, [SortSpec(field="genre"), SortSpec(field="bpm", descending=True)])
    assert keys(out) == ["a", "e", "c", "b", "d"]


def test_sort_by_key_follows_the_camelot_wheel() -> None:
    tracks = [
        sample_track(key="10a", key_camelot="10A"),
        sample_track(key="2b", key_camelot="2B"),
        sample_track(key="2a", key_text="Eb minor"),
        sample_track(key="1b", key_camelot="1B"),
    ]
    assert keys(sort_tracks(tracks, [SortSpec(field="key")])) == ["1b", "2a", "2b", "10a"]


def test_playlist_order_and_fields_without_data() -> None:
    tracks = [sample_track(key=str(n)) for n in range(4)]
    assert keys(sort_tracks(tracks, [SortSpec(field="playlist_order", descending=True)])) == [
        "3",
        "2",
        "1",
        "0",
    ]
    for field in ("rating", "date_added", "comment"):
        assert keys(sort_tracks(tracks, [SortSpec(field=field)])) == ["0", "1", "2", "3"]


@pytest.mark.parametrize(
    ("field", "attr", "values", "expected"),
    [
        ("artist", "artists", [["b"], ["A"], ["c"]], ["1", "0", "2"]),
        ("album", "album", ["b", "A", None], ["1", "0", "2"]),
        ("label", "label", ["z", "y", "x"], ["2", "1", "0"]),
        ("length", "duration_ms", [3000, 1000, 2000], ["1", "2", "0"]),
        ("year", "release_date", [date(2001, 1, 1), None, date(1999, 1, 1)], ["2", "0", "1"]),
    ],
)
def test_sort_fields(field: Any, attr: str, values: list[Any], expected: list[str]) -> None:
    tracks = [sample_track(key=str(n), **{attr: v}) for n, v in enumerate(values)]
    assert keys(sort_tracks(tracks, [SortSpec(field=field)])) == expected


def test_sort_without_specs_keeps_the_order() -> None:
    tracks = [sample_track(key=str(n)) for n in range(3)]
    assert keys(sort_tracks(tracks, [])) == ["0", "1", "2"]


# --------------------------------------------------------------------------------------
# Engine's values: key index, rating, date added, artwork presence
# --------------------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("camelot", "text", "expected"),
    [
        ("8B", None, 0),
        ("8A", None, 1),
        ("9B", None, 2),
        ("9A", None, 3),
        ("12B", None, 8),
        ("1B", None, 10),
        ("1A", None, 11),
        ("5A", None, 19),
        ("7B", None, 22),
        ("7A", None, 23),
        (None, "A minor", 1),  # the text spelling when there is no Camelot
        (None, "C maj", 0),
        ("junk", "F# min", 7),  # 11A
        (None, None, None),
        ("H#", "nope", None),
    ],
)
def test_key_index_follows_engine(
    camelot: str | None, text: str | None, expected: int | None
) -> None:
    track = sample_track(key_camelot=camelot, key_text=text)
    assert display_key_index(track) == expected
    assert view(track).key_index == expected


def test_every_camelot_key_has_its_own_index() -> None:
    indexes = {
        display_key_index(sample_track(key_camelot=f"{n}{letter}"))
        for n in range(1, 13)
        for letter in "AB"
    }
    assert indexes == set(range(24))


@pytest.mark.parametrize(
    ("extras", "expected"),
    [
        ({}, None),
        ({"rating": 80}, 80),
        ({"rating": 0}, 0),
        ({"rating": 100}, 100),
        ({"rating": 59.6}, 60),
        ({"rating": 101}, None),
        ({"rating": -20}, None),
        ({"rating": "80"}, None),
        ({"rating": True}, None),
        ({"rating": math.nan}, None),
    ],
)
def test_rating(extras: dict[str, Any], expected: int | None) -> None:
    track = sample_track(extras=extras)
    assert display_rating(track) == expected
    assert view(track).rating == expected


@pytest.mark.parametrize(
    ("extras", "expected"),
    [
        ({}, None),
        ({"date_added": "2026-10-24T18:01:02Z"}, datetime(2026, 10, 24, 18, 1, 2, tzinfo=UTC)),
        ({"date_added": "2026-10-24T20:01:02+02:00"}, datetime(2026, 10, 24, 18, 1, 2, tzinfo=UTC)),
        ({"date_added": "2026-10-24T18:01:02"}, datetime(2026, 10, 24, 18, 1, 2, tzinfo=UTC)),
        ({"date_added": 1_700_000_000}, datetime.fromtimestamp(1_700_000_000, UTC)),
        # Owned files: their modification time.
        (
            {"mtime_ns": 1_700_000_000_123_456_789},
            datetime.fromtimestamp(1_700_000_000.123456789, UTC),
        ),
        (
            {"date_added": "garbage", "mtime_ns": 1_700_000_000 * 10**9},
            datetime.fromtimestamp(1_700_000_000, UTC),
        ),
        ({"mtime_ns": 0}, None),
        ({"mtime_ns": -5}, None),
        ({"mtime_ns": "1700000000000000000"}, None),
        ({"date_added": 1_700_000_000_000}, None),  # milliseconds: far future, junk
        ({"date_added": 0}, None),  # 1970: junk
    ],
)
def test_date_added(extras: dict[str, Any], expected: datetime | None) -> None:
    track = sample_track(extras=extras)
    assert display_date_added(track) == expected
    assert view(track).date_added == expected


def test_artwork_ids_name_the_image_and_its_thumbnail() -> None:
    ref = ArtworkRef(provider="test", key="img", url="https://cdn.example/a.jpg")
    with_art = sample_track(artwork=ref)
    assert view(sample_track()).artwork_id is None  # no cover, no id
    pending = view(with_art).artwork_id
    assert pending == f"42-{artwork_digest(ref)}"
    assert re.fullmatch(r"42-[0-9a-f]{12}", pending)
    assert view(with_art).artwork is None  # an id, no bytes on this row
    made = track_view(
        with_art,
        "42",
        config=DisplayConfig(),
        tag=None,
        artwork=b"\xff\xd8",
        artwork_version="1a2b",
    )
    assert made.artwork_id == f"{pending}-1a2b" and made.artwork == b"\xff\xd8"
    missing = track_view(
        with_art, "42", config=DisplayConfig(), tag=None, artwork=None, artwork_missing=True
    )
    assert missing.artwork_id is None  # known to have no usable image
    assert parse_artwork_id(pending) == ("42", artwork_digest(ref), None)
    assert parse_artwork_id(made.artwork_id or "") == ("42", artwork_digest(ref), "1a2b")


@pytest.mark.parametrize(
    "other",
    [
        ArtworkRef(provider="test", key="img2", url="https://cdn.example/a.jpg"),
        ArtworkRef(provider="test", key="img", url="https://cdn.example/b.jpg"),
        ArtworkRef(provider="test", key="img"),
        ArtworkRef(provider="other", key="img", url="https://cdn.example/a.jpg"),
    ],
)
def test_another_image_gets_another_artwork_id(other: ArtworkRef) -> None:
    ref = ArtworkRef(provider="test", key="img", url="https://cdn.example/a.jpg")
    assert artwork_digest(other) != artwork_digest(ref)
    assert artwork_digest(ref) == artwork_digest(ref.model_copy())  # stable


@pytest.mark.parametrize(
    "value", ["", "42", "42-abc", "042-0123456789ab", "42-0123456789AB", "42-0123456789ab-", "x-y"]
)
def test_parse_artwork_id_refuses_garbage(value: str) -> None:
    assert parse_artwork_id(value) is None


def test_sorting_by_rating() -> None:
    tracks = [
        sample_track(key="none"),
        sample_track(key="low", extras={"rating": 20}),
        sample_track(key="high", extras={"rating": 100}),
    ]
    by_rating = sort_tracks(tracks, [SortSpec(field="rating", descending=True)])
    assert keys(by_rating) == ["high", "low", "none"]


def test_date_added_never_reorders_a_list() -> None:
    tracks = [
        sample_track(key="b", extras={"mtime_ns": 2 * 10**18}),
        sample_track(key="none"),
        sample_track(key="a", extras={"mtime_ns": 1 * 10**18}),
    ]
    assert keys(sort_tracks(tracks, [SortSpec(field="date_added")])) == ["b", "none", "a"]
