"""Spotify ids, titles and Web API track mapping (hub/providers/spotify/mapping.py)."""

from __future__ import annotations

import json
from datetime import date
from pathlib import Path
from typing import Any

import pytest

from hub.providers.spotify.mapping import (
    map_api_track,
    map_library_entry,
    parse_release,
    parse_title,
    pick_image,
    playlist_id_from_ref,
    remixers_from_mix,
    track_id_from_uri,
)
from tests.test_spotify_fakes import api_track, image_id, tid, turi

API_FIXTURES = Path(__file__).parent / "fixtures" / "spotify" / "api"


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("Opus - Extended Mix", ("Opus", "Extended Mix")),
        ("Strobe - Radio Edit", ("Strobe", "Radio Edit")),
        ("Song - 2011 Remaster", ("Song", "2011 Remaster")),
        ("Song - Remastered 2011", ("Song", "Remastered 2011")),
        ("Forever Young - Live", ("Forever Young", "Live")),
        ("Song - Live at Wembley", ("Song", "Live at Wembley")),
        ("Song – Radio Edit", ("Song", "Radio Edit")),  # en dash
        ("A - B - Club Mix", ("A - B", "Club Mix")),  # the last separator wins
        ("Hyphen-Ated - Dub", ("Hyphen-Ated", "Dub")),
        ("Hello - Goodbye", ("Hello - Goodbye", None)),  # no version word
        ("Alive", ("Alive", None)),
        ("Losing It (Original Mix)", ("Losing It", "Original Mix")),
        ("Title [Extended Mix]", ("Title", "Extended Mix")),
        ("Title (feat. DJ Mix)", ("Title (feat. DJ Mix)", None)),  # a credit, not a version
        ("Title (feat. Someone) - VIP", ("Title (feat. Someone)", "VIP")),
        ("Title (Love Version)", ("Title", "Love Version")),
        (" - Extended Mix", ("- Extended Mix", None)),
        ("  Spaced   Out  ", ("Spaced Out", None)),
        ("", ("", None)),
        (None, ("", None)),
    ],
)
def test_parse_title(raw: str | None, expected: tuple[str, str | None]) -> None:
    assert parse_title(raw) == expected


@pytest.mark.parametrize(
    ("mix", "expected"),
    [
        ("Skrillex Remix", ["Skrillex"]),
        ("Kerri Chandler Dub", ["Kerri Chandler"]),
        ("Fred again.. VIP Mix", ["Fred again.."]),
        ("Four Tet Rework", ["Four Tet"]),
        ("Extended Remix", []),
        ("Extended Club Remix", []),
        ("Radio Edit", []),
        ("2011 Remix", []),
        ('12" Dub', []),
        ("Extended Mix", []),
        (None, []),
    ],
)
def test_remixers_from_mix(mix: str | None, expected: list[str]) -> None:
    assert remixers_from_mix(mix) == expected


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("spotify:track:0000000000000000000001", "0000000000000000000001"),
        ("https://open.spotify.com/track/4uLU6hMCjMI75M1A2tKUQC?si=abc", "4uLU6hMCjMI75M1A2tKUQC"),
        ("https://open.spotify.com/intl-de/track/4uLU6hMCjMI75M1A2tKUQC", "4uLU6hMCjMI75M1A2tKUQC"),
        ("4uLU6hMCjMI75M1A2tKUQC", "4uLU6hMCjMI75M1A2tKUQC"),
        ("spotify:track:tooshort", None),
        ("spotify:episode:0000000000000000000001", None),
        ("spotify:local:a:b:c:1", None),
        ("", None),
        (None, None),
    ],
)
def test_track_id_from_uri(value: Any, expected: str | None) -> None:
    assert track_id_from_uri(value) == expected


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("37i9dQZF1DXcBWIGoYBM5M", "37i9dQZF1DXcBWIGoYBM5M"),
        ("spotify:playlist:37i9dQZF1DXcBWIGoYBM5M", "37i9dQZF1DXcBWIGoYBM5M"),
        ("spotify:user:someone:playlist:37i9dQZF1DXcBWIGoYBM5M", "37i9dQZF1DXcBWIGoYBM5M"),
        (
            "https://open.spotify.com/playlist/37i9dQZF1DXcBWIGoYBM5M?si=1a2b",
            "37i9dQZF1DXcBWIGoYBM5M",
        ),
        (
            "https://open.spotify.com/intl-fr/playlist/37i9dQZF1DXcBWIGoYBM5M",
            "37i9dQZF1DXcBWIGoYBM5M",
        ),
        ("https://open.spotify.com/track/37i9dQZF1DXcBWIGoYBM5M", None),
        ("spotify:album:37i9dQZF1DXcBWIGoYBM5M", None),
        ("short", None),
        (None, None),
    ],
)
def test_playlist_id_from_ref(value: Any, expected: str | None) -> None:
    assert playlist_id_from_ref(value) == expected


@pytest.mark.parametrize(
    ("value", "precision", "expected"),
    [
        ("2021-03-05", "day", (date(2021, 3, 5), 2021)),
        ("2021-03", "month", (None, 2021)),  # no invented day
        ("1999", "year", (None, 1999)),
        ("2021-03-05", None, (date(2021, 3, 5), 2021)),  # precision missing: the shape says
        ("2021-02-30", "day", (None, 2021)),
        ("0000", "year", (None, None)),
        ("", "day", (None, None)),
        (None, None, (None, None)),
    ],
)
def test_parse_release(
    value: Any, precision: Any, expected: tuple[date | None, int | None]
) -> None:
    assert parse_release(value, precision) == expected


def test_map_api_track_full_fixture() -> None:
    obj = json.loads((API_FIXTURES / "track.json").read_text(encoding="utf-8"))
    track = map_api_track(obj, added_at="2026-03-04T05:06:07Z")

    assert track is not None
    assert track.provider == "spotify"
    assert track.key == "spotify:track:6rqhFgbbKwnb9MLmUQDhG6"
    assert (track.title, track.mix, track.remixers) == ("Opus", "Extended Mix", [])
    assert track.artists == ["Eric Prydz"]
    assert track.album == "Opus"
    assert track.isrc == "GBCEN1500042"
    assert track.duration_ms == 543_453
    assert track.release_date == date(2015, 4, 3)
    assert track.web_url == "https://open.spotify.com/track/6rqhFgbbKwnb9MLmUQDhG6"
    assert track.playable is False
    assert track.artwork is not None
    assert track.artwork.url == "https://i.scdn.co/image/ab67616d00001e02e1fb2cf27d73a74b1d61b4bd"
    assert track.artwork.key == "ab67616d00001e02e1fb2cf27d73a74b1d61b4bd"
    assert track.extras == {"date_added": "2026-03-04T05:06:07Z"}


def test_map_api_track_variants() -> None:
    remix = map_api_track(
        api_track(
            1,
            "Losing It - Skrillex Remix",
            artists=("FISHER", "Skrillex", "FISHER"),
            release_date="2018-07",
            precision="month",
            explicit=True,
            isrc="us-um7-18-00001",
        )
    )
    assert remix is not None
    assert (remix.title, remix.mix, remix.remixers) == ("Losing It", "Skrillex Remix", ["Skrillex"])
    assert remix.artists == ["FISHER", "Skrillex"]  # duplicates dropped
    assert remix.release_date is None and remix.extras == {"year": 2018, "explicit": True}
    assert remix.isrc == "USUM71800001"

    relinked = map_api_track(api_track(2, linked_from={"id": tid(99), "type": "track"}))
    assert relinked is not None and relinked.key == turi(99)  # the requested id stays the key

    no_isrc = map_api_track(api_track(3, isrc=None, is_playable=False))
    assert no_isrc is not None and no_isrc.isrc is None
    assert no_isrc.extras["playable_on_spotify"] is False

    bad_isrc = map_api_track(api_track(4, isrc="not-an-isrc"))
    assert bad_isrc is not None and bad_isrc.isrc is None

    untitled = map_api_track(api_track(5, "", album=""))
    assert untitled is not None and untitled.title == "Track 5" and untitled.album is None


def test_map_api_track_skips_what_is_not_a_track() -> None:
    assert map_api_track(None) is None
    assert map_api_track({"type": "episode", "id": tid(1), "name": "Podcast"}) is None
    assert map_api_track({"type": "track", "id": "short", "name": "X"}) is None
    assert map_api_track({"type": "track", "name": "No id"}) is None


def test_map_library_entry_item_track_and_local() -> None:
    new_shape = map_library_entry({"added_at": "2026-01-01T00:00:00Z", "item": api_track(7)})
    old_shape = map_library_entry({"added_at": "2026-01-01T00:00:00Z", "track": api_track(7)})
    assert new_shape == old_shape
    assert new_shape is not None and new_shape.key == turi(7)

    local = map_library_entry(
        {
            "added_at": "1970-01-01T00:00:00Z",  # Spotify's "unknown"
            "is_local": True,
            "item": {
                "type": "track",
                "id": None,
                "uri": "spotify:local:Artist:Album:My+Bootleg:245",
                "name": "My Bootleg - Edit",
                "artists": [{"name": "Artist"}],
                "album": {"name": "Album", "images": []},
                "duration_ms": 245000,
                "is_local": True,
            },
        }
    )
    assert local is not None
    assert local.key == "spotify:local:Artist:Album:My+Bootleg:245"
    assert (local.title, local.mix, local.web_url) == ("My Bootleg", "Edit", None)
    assert local.extras == {"local": True}

    assert map_library_entry({"added_at": None, "item": None, "track": None}) is None
    assert map_library_entry("garbage") is None


def test_pick_image() -> None:
    images = api_track(3)["album"]["images"]
    ref = pick_image(images)
    assert ref is not None and ref.key == image_id(3)
    small = pick_image([{"url": "https://i.scdn.co/image/" + "a" * 40, "width": 64}])
    assert small is not None and small.key == "a" * 40
    unsized = pick_image([{"url": "https://mosaic.scdn.co/640/abc", "width": None}])
    assert unsized is not None and unsized.key.startswith("u")  # hashed: not an image id
    assert pick_image([{"url": "http://insecure/x.jpg", "width": 300}]) is None
    assert pick_image(None) is None
