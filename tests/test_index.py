"""Provider track indexes (hub/core/index.py): FTS5 search, collections, matching and the
browse-column helpers."""

from __future__ import annotations

import asyncio
import inspect
import logging
import random
import time
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

import pytest

from hub.core.index import TrackIndex, fts_query
from hub.core.models import Track, TrackFilter
from hub.providers.base import TrackIndexView
from hub.storage.db import Database
from tests.fakes import FakeClock


@pytest.fixture
def clock() -> FakeClock:
    return FakeClock()


@pytest.fixture
async def db(tmp_path: Path) -> AsyncIterator[Database]:
    database = Database(tmp_path / "hub.sqlite3")
    await database.open()
    try:
        yield database
    finally:
        await database.close()


@pytest.fixture
def index(db: Database, clock: FakeClock) -> TrackIndex:
    return TrackIndex(db, clock)


def tr(
    key: str, title: str, artists: list[str] | None = None, provider: str = "local", **kw: Any
) -> Track:
    return Track(provider=provider, key=key, title=title, artists=artists or ["Artist"], **kw)


def keys_of(tracks: list[Track]) -> list[str]:
    return [t.key for t in tracks]


async def fts_rows(db: Database) -> int:
    count: int = await db.fetchval("SELECT count(*) FROM track_index_fts")
    return count


LIBRARY = [
    tr(
        "1",
        "Around the World",
        ["Daft Punk"],
        album="Homework",
        genre="House",
        bpm=121.0,
        key_text="E min",
    ),
    tr(
        "2",
        "One More Time",
        ["Daft Punk"],
        album="Discovery",
        genre="House",
        bpm=122.6,
        key_camelot="8a",
    ),
    tr(
        "3",
        "Halo",
        ["Beyoncé"],
        album="I Am... Sasha Fierce",
        genre="Pop",
        bpm=80.0,
        key_camelot="10B",
    ),
    tr(
        "4",
        "Strobe",
        ["deadmau5"],
        mix="Extended Mix",
        label="mau5trap",
        genre="Progressive House",
        bpm=128.0,
        key_text="Am",
    ),
    tr(
        "5",
        "Ghosts 'n' Stuff",
        ["deadmau5", "Rob Swire"],
        genre="Electro House",
        bpm=128.4,
        isrc="GB-AHT-08-00456",
    ),
    tr(
        "6",
        "Levels",
        ["Avicii"],
        remixers=["Skrillex"],
        genre="house",
        bpm=126.0,
        isrc="usus11100001",
    ),
]


# --------------------------------------------------------------------------------------
# fts_query
# --------------------------------------------------------------------------------------


def test_fts_query_quotes_tokens_and_prefixes_the_last() -> None:
    assert fts_query("daft pu") == '"daft" "pu"*'
    assert fts_query("  Beyoncé   HALO ") == '"beyonce" "halo"*'
    assert fts_query("daft") == '"daft"*'


@pytest.mark.parametrize("text", ["", "   ", '"', "'", "*", "-", "!!! --- ***", "()", "^", "_"])
def test_fts_query_without_tokens_is_none(text: str) -> None:
    assert fts_query(text) is None


def test_fts_query_strips_syntax() -> None:
    assert fts_query('a"b') == '"a" "b"*'
    assert fts_query("NEAR(a b)") == '"near" "a" "b"*'
    assert fts_query("title:foo") == '"title" "foo"*'
    assert fts_query("a AND b OR NOT c") == '"a" "and" "b" "or" "not" "c"*'
    assert fts_query("-x +y ^z") == '"x" "y" "z"*'
    assert fts_query("snake_case") == '"snake" "case"*'
    assert fts_query("AC/DC") == '"ac" "dc"*'


def test_fts_query_caps_the_token_count() -> None:
    query = fts_query(" ".join(f"w{i}" for i in range(100)))
    assert query is not None and query.count('"') == 2 * 32


# --------------------------------------------------------------------------------------
# upsert, get, delete, clear
# --------------------------------------------------------------------------------------


async def test_upsert_and_get_roundtrip(index: TrackIndex) -> None:
    await index.upsert("local", LIBRARY)
    for track in LIBRARY:
        assert await index.get("local", track.key) == track
    assert await index.get("local", "nope") is None
    assert await index.get("other", "1") is None
    assert await index.count("local") == len(LIBRARY)
    assert await index.keys("local") == {t.key for t in LIBRARY}
    many = await index.get_many("local", ["6", "missing", "1", "6"])
    assert list(many) == ["6", "1"] and many["1"] == LIBRARY[0]


async def test_upsert_keeps_rowids_stable_and_replaces_the_fts_row(
    index: TrackIndex, db: Database
) -> None:
    await index.upsert("local", [tr("k", "Old Title")])
    rowid = await db.fetchval("SELECT rowid FROM track_index WHERE key = 'k'")
    await index.upsert("local", [tr("k", "Brand New Name")])
    assert await db.fetchval("SELECT rowid FROM track_index WHERE key = 'k'") == rowid
    assert await index.search("local", "old title") == []
    assert keys_of(await index.search("local", "brand new")) == ["k"]
    assert await fts_rows(db) == 1


async def test_unchanged_tracks_are_not_rewritten(
    index: TrackIndex, db: Database, clock: FakeClock
) -> None:
    await index.upsert("local", LIBRARY)
    before = await db.fetchall("SELECT key, updated_at FROM track_index ORDER BY key")
    clock.advance(3600)
    await index.upsert("local", LIBRARY)
    after = await db.fetchall("SELECT key, updated_at FROM track_index ORDER BY key")
    assert [tuple(r) for r in after] == [tuple(r) for r in before]
    changed = LIBRARY[0].model_copy(update={"title": "Around the World (Edit)"})
    await index.upsert("local", [changed])
    assert (
        await db.fetchval("SELECT updated_at FROM track_index WHERE key = '1'")
        == before[0][1] + 3600
    )


async def test_duplicate_keys_in_one_batch_last_wins(index: TrackIndex, db: Database) -> None:
    await index.upsert("local", [tr("k", "First"), tr("k", "Second")])
    track = await index.get("local", "k")
    assert track is not None and track.title == "Second"
    assert keys_of(await index.search("local", "second")) == ["k"]
    assert await index.search("local", "first") == []
    assert await fts_rows(db) == 1


async def test_unstorable_track_is_skipped_not_the_batch(
    index: TrackIndex, caplog: pytest.LogCaptureFixture
) -> None:
    with caplog.at_level(logging.WARNING, logger="hub.core.index"):
        await index.upsert(
            "local",
            [tr("a", "Fine"), tr("b", "Bad \udc80"), tr("c\udc80", "Bad key"), tr("d", "Fine too")],
        )
    assert await index.keys("local") == {"a", "d"}
    assert "cannot be stored" in caplog.text


async def test_malformed_rows_are_skipped_on_read(
    index: TrackIndex, db: Database, caplog: pytest.LogCaptureFixture
) -> None:
    await index.upsert("local", [tr("good", "Good Song")])
    await db.execute("UPDATE track_index SET data = '{broken' WHERE key = 'good'")
    with caplog.at_level(logging.WARNING, logger="hub.core.index"):
        assert await index.get("local", "good") is None
        assert await index.search("local", "good") == []
    assert "good" in caplog.text


async def test_delete_removes_tracks_fts_rows_and_memberships(
    index: TrackIndex, db: Database
) -> None:
    await index.upsert("local", LIBRARY)
    await index.set_collection("local", "all", [t.key for t in LIBRARY])
    await index.set_collection("local", "folder:house", ["1", "2", "6"])
    await index.delete("local", ["2", "6", "not-there"])
    assert await index.get("local", "2") is None
    assert await index.search("local", "one more time") == []
    assert await fts_rows(db) == len(LIBRARY) - 2
    assert keys_of(await index.collection("local", "folder:house")) == ["1"]
    assert await index.collections("local") == {"all": 4, "folder:house": 1}
    # Memberships are gone, not just hidden: re-adding the track does not bring them back.
    await index.upsert("local", [LIBRARY[1]])
    assert keys_of(await index.collection("local", "folder:house")) == ["1"]


async def test_delete_is_partitioned_by_provider(index: TrackIndex) -> None:
    await index.upsert("local", [tr("1", "Same Key")])
    await index.upsert("spotify", [tr("1", "Same Key", provider="spotify")])
    await index.delete("spotify", ["1"])
    assert await index.get("local", "1") is not None
    assert await index.get("spotify", "1") is None


async def test_clear_only_touches_one_provider(index: TrackIndex, db: Database) -> None:
    many = [tr(str(i), f"Local Song {i}") for i in range(1234)]
    await index.upsert("local", many)
    await index.set_collection("local", "all", [t.key for t in many])
    await index.upsert("spotify", [tr("s1", "Spotify Song", provider="spotify")])
    await index.set_collection("spotify", "liked", ["s1"])
    await index.clear("local")
    assert await index.count("local") == 0
    assert await index.collections("local") == {}
    assert await index.search(None, "local song") == []
    assert keys_of(await index.search(None, "song")) == ["s1"]
    assert await index.collection("spotify", "liked") != []
    assert await fts_rows(db) == 1
    assert await index.collections("spotify") == {"liked": 1}
    assert (
        await db.fetchval("SELECT count(*) FROM track_index_members WHERE provider = 'local'") == 0
    )


async def test_concurrent_upserts_keep_fts_in_sync(index: TrackIndex, db: Database) -> None:
    rng = random.Random(7)

    async def writer(n: int) -> None:
        for round_ in range(5):
            keys = rng.sample(range(60), 20)
            await index.upsert(
                "local", [tr(str(k), f"title{k} writer{n} round{round_}") for k in keys]
            )

    await asyncio.gather(*(writer(n) for n in range(6)))
    assert await fts_rows(db) == await index.count("local")
    for key in await index.keys("local"):
        track = await index.get("local", key)
        assert track is not None
        # Searching the stored title finds exactly this row: the FTS text is current.
        assert key in keys_of(await index.search("local", track.title, limit=100))


# --------------------------------------------------------------------------------------
# search
# --------------------------------------------------------------------------------------


async def test_search_every_word_and_prefix(index: TrackIndex) -> None:
    await index.upsert("local", LIBRARY)
    assert keys_of(await index.search("local", "daft pu")) == ["1", "2"]
    assert keys_of(await index.search("local", "daft world")) == ["1"]
    assert keys_of(await index.search("local", "daf")) == ["1", "2"]
    assert await index.search("local", "aft") == []  # prefixes only, no infixes
    assert await index.search("local", "daft xyz") == []


async def test_search_covers_mix_remixers_album_label_and_genre(index: TrackIndex) -> None:
    await index.upsert("local", LIBRARY)
    assert keys_of(await index.search("local", "extended")) == ["4"]
    assert keys_of(await index.search("local", "skrillex")) == ["6"]
    assert keys_of(await index.search("local", "homework")) == ["1"]
    assert keys_of(await index.search("local", "mau5trap")) == ["4"]
    assert keys_of(await index.search("local", "electro")) == ["5"]
    assert keys_of(await index.search("local", "rob swire")) == ["5"]


async def test_search_folds_case_and_accents(index: TrackIndex) -> None:
    await index.upsert("local", [*LIBRARY, tr("7", "Café del Mar", ["Energy 52"])])
    decomposed = "Beyonce" + chr(0x301)  # NFD input: e + COMBINING ACUTE ACCENT
    for query in ("beyonce", "BEYONCÉ", decomposed, "beyoncé halo"):
        assert keys_of(await index.search("local", query)) == ["3"], query
    assert keys_of(await index.search("local", "cafe")) == ["7"]
    assert keys_of(await index.search("local", "CAFÉ DEL")) == ["7"]


async def test_search_ranks_by_bm25(index: TrackIndex) -> None:
    await index.upsert(
        "local",
        [
            tr(
                "long",
                "Something Else",
                ["Various"],
                album="Love and a great many other words in a very long album title",
            ),
            tr("short", "Love", ["X"]),
            tr("repeat", "Love Love Love", ["Y"]),
        ],
    )
    ranked = keys_of(await index.search("local", "love"))
    assert ranked.index("short") < ranked.index("long")
    assert ranked.index("repeat") < ranked.index("long")


async def test_search_limit_and_partitioning(index: TrackIndex) -> None:
    await index.upsert("local", [tr(str(i), f"Common Word {i}") for i in range(30)])
    await index.upsert("spotify", [tr("s", "Common Word S", provider="spotify")])
    assert len(await index.search("local", "common", limit=10)) == 10
    assert len(await index.search("local", "common", limit=100)) == 30
    assert keys_of(await index.search("spotify", "common")) == ["s"]
    assert len(await index.search(None, "common", limit=100)) == 31
    assert await index.search("local", "common", limit=0) == []


@pytest.mark.parametrize(
    "query",
    [
        '"',
        '""',
        'daft "punk',
        "daft*",
        "*",
        "**daft",
        "NEAR(daft punk)",
        "NEAR(daft punk, 2)",
        "daft AND punk",
        "daft OR punk",
        "NOT daft",
        "daft NOT punk",
        "-daft",
        "daft -punk",
        "(daft",
        "daft)",
        "((()))",
        "title:daft",
        "text:daft",
        "{text}:daft",
        "rowid:1",
        "'",
        "daft'",
        "^daft",
        "daft + punk",
        "a" * 5000,
        "\x00\x01daft",
        "\udc80",
        "🎧 daft",
    ],
)
async def test_search_never_raises_on_fts_syntax(index: TrackIndex, query: str) -> None:
    await index.upsert("local", LIBRARY)
    results = await index.search("local", query)
    assert isinstance(results, list)
    assert isinstance(await index.search(None, query), list)
    assert isinstance(await index.distinct_values("local", "genre", text=query), list)


async def test_search_operators_are_plain_words(index: TrackIndex) -> None:
    await index.upsert("local", [*LIBRARY, tr("and", "Rock and Roll", ["Band"])])
    # "and" is a word to find, not an operator.
    assert keys_of(await index.search("local", "rock and")) == ["and"]
    assert keys_of(await index.search("local", "daft OR halo")) == []


# --------------------------------------------------------------------------------------
# collections
# --------------------------------------------------------------------------------------


async def test_collection_order_offset_and_limit(index: TrackIndex, db: Database) -> None:
    await index.upsert("local", LIBRARY)
    order = ["4", "1", "6", "3"]
    await index.set_collection("local", "playlist:mix", order)
    assert keys_of(await index.collection("local", "playlist:mix")) == order
    assert keys_of(await index.collection("local", "playlist:mix", offset=1, limit=2)) == ["1", "6"]
    assert keys_of(await index.collection("local", "playlist:mix", offset=3)) == ["3"]
    assert await index.collection("local", "playlist:mix", offset=10) == []
    assert await index.collection("local", "playlist:mix", limit=0) == []
    assert await index.collection_count("local", "playlist:mix") == 4
    positions = await db.fetchall(
        "SELECT position FROM track_index_members WHERE collection = 'playlist:mix'"
        " AND position >= 0 ORDER BY position"
    )
    assert [r[0] for r in positions] == [0, 1, 2, 3]


async def test_collection_replacement(index: TrackIndex) -> None:
    await index.upsert("local", LIBRARY)
    await index.set_collection("local", "c", ["1", "2", "3", "4"])
    await index.set_collection("local", "c", ["3", "1"])
    assert keys_of(await index.collection("local", "c")) == ["3", "1"]
    assert await index.collection_count("local", "c") == 2


async def test_unknown_members_are_kept_but_skipped(index: TrackIndex) -> None:
    await index.upsert("local", [LIBRARY[0], LIBRARY[2]])
    await index.set_collection("local", "c", ["1", "2", "3"])  # "2" is not indexed yet
    assert keys_of(await index.collection("local", "c")) == ["1", "3"]
    assert keys_of(await index.collection("local", "c", offset=1)) == ["3"]
    assert await index.collection_count("local", "c") == 2
    assert await index.collections("local") == {"c": 2}
    await index.upsert("local", [LIBRARY[1]])
    assert keys_of(await index.collection("local", "c")) == ["1", "2", "3"]


async def test_collections_by_prefix_and_delete(index: TrackIndex) -> None:
    await index.upsert("local", LIBRARY)
    await index.set_collection("local", "folder:/a", ["1", "2"])
    await index.set_collection("local", "folder:/a/b", ["3"])
    await index.set_collection("local", "all", [t.key for t in LIBRARY])
    await index.set_collection("local", "folder_x", ["4"])  # "_" must not act as a wildcard
    assert await index.collections("local", "folder:") == {"folder:/a": 2, "folder:/a/b": 1}
    assert await index.collections("local") == {
        "folder:/a": 2,
        "folder:/a/b": 1,
        "all": 6,
        "folder_x": 1,
    }
    await index.delete_collection("local", "folder:/a")
    assert await index.collections("local", "folder:") == {"folder:/a/b": 1}
    assert await index.collection("local", "folder:/a") == []
    assert await index.collections("spotify") == {}


async def test_empty_collections_exist_until_deleted(index: TrackIndex) -> None:
    await index.upsert(
        "spotify", [tr("t1", "One", provider="spotify"), tr("", "Empty Key", provider="spotify")]
    )
    await index.set_collection("spotify", "playlist:empty", [])
    await index.set_collection("spotify", "playlist:one", ["t1"])
    assert await index.collections("spotify") == {"playlist:empty": 0, "playlist:one": 1}
    assert "playlist:empty" in await index.collections("spotify", prefix="playlist:empty")
    # Deleting every track of a collection leaves the collection itself, like a playlist
    # whose tracks vanished from the export.
    await index.delete("spotify", ["t1"])
    assert await index.collections("spotify") == {"playlist:empty": 0, "playlist:one": 0}
    # The marker that keeps a collection alive never joins a track, even one keyed "".
    assert await index.collection("spotify", "playlist:empty") == []
    assert await index.collection_count("spotify", "playlist:empty") == 0
    await index.delete_collection("spotify", "playlist:empty")
    assert await index.collections("spotify") == {"playlist:one": 0}
    # An unchanged empty collection is not rewritten, and re-setting it keeps one marker.
    await index.set_collection("spotify", "playlist:one", [])
    await index.set_collection("spotify", "playlist:one", [])
    assert await index.collections("spotify") == {"playlist:one": 0}


async def test_collections_allow_repeated_tracks(index: TrackIndex) -> None:
    await index.upsert("local", LIBRARY)
    await index.set_collection("local", "c", ["1", "2", "1"])
    assert keys_of(await index.collection("local", "c")) == ["1", "2", "1"]


async def test_upsert_keeps_collection_membership(index: TrackIndex) -> None:
    await index.upsert("local", LIBRARY)
    await index.set_collection("local", "c", ["2", "1"])
    await index.upsert(
        "local", [t.model_copy(update={"title": t.title + " (Remastered)"}) for t in LIBRARY]
    )
    tracks = await index.collection("local", "c")
    assert keys_of(tracks) == ["2", "1"]
    assert tracks[0].title.endswith("(Remastered)")


async def test_set_collection_skips_rewriting_an_unchanged_collection(
    index: TrackIndex, db: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    await index.upsert("local", LIBRARY)
    await index.set_collection("local", "all", [t.key for t in LIBRARY])
    real = db.transaction
    opened = 0

    @asynccontextmanager
    async def counting() -> AsyncIterator[Any]:
        nonlocal opened
        opened += 1
        async with real() as conn:
            yield conn

    monkeypatch.setattr(db, "transaction", counting)
    await index.set_collection("local", "all", [t.key for t in LIBRARY])
    assert opened == 0
    await index.set_collection("local", "all", [t.key for t in reversed(LIBRARY)])
    assert opened == 1


async def test_large_collection(index: TrackIndex) -> None:
    tracks = [tr(f"k{i:05d}", f"Song {i}") for i in range(12_000)]
    await index.upsert("local", tracks)
    keys = [t.key for t in reversed(tracks)]
    await index.set_collection("local", "all", keys)
    assert await index.collection_count("local", "all") == 12_000
    page = await index.collection("local", "all", offset=11_990, limit=20)
    assert keys_of(page) == keys[11_990:]


# --------------------------------------------------------------------------------------
# matching
# --------------------------------------------------------------------------------------


async def test_find_by_isrc_normalizes_both_sides(index: TrackIndex) -> None:
    await index.upsert("local", LIBRARY)
    assert keys_of(await index.find_by_isrc("local", "GBAHT0800456")) == ["5"]
    assert keys_of(await index.find_by_isrc("local", " gb-aht-08-00456 ")) == ["5"]
    assert keys_of(await index.find_by_isrc("local", "USUS11100001")) == ["6"]
    assert await index.find_by_isrc("local", "") == []
    assert await index.find_by_isrc("spotify", "GBAHT0800456") == []


async def test_find_by_isrc_returns_every_match(index: TrackIndex) -> None:
    await index.upsert("local", [tr("a", "One", isrc="USX"), tr("b", "One (copy)", isrc="usx")])
    assert keys_of(await index.find_by_isrc("local", "USX")) == ["a", "b"]


async def test_find_by_artist_title(index: TrackIndex) -> None:
    await index.upsert(
        "local",
        [
            *LIBRARY,
            tr("f1", "Around The World (feat. Someone)", ["DAFT PUNK"]),
            tr("f2", "Around the World", ["Daft Punk & Friends"]),
            tr("f3", "Around the World", ["Someone", "Daft Punk"]),
        ],
    )
    found = keys_of(await index.find_by_artist_title("local", "Daft Punk", "Around the World"))
    assert found == ["1", "f1"]  # first artist only; featuring credits ignored
    assert keys_of(
        await index.find_by_artist_title("local", "daft-punk", "around the world!", limit=1)
    ) == ["1"]
    assert await index.find_by_artist_title("local", "", "Around the World") == []
    assert await index.find_by_artist_title("local", "Daft Punk", "!!!") == []
    assert await index.find_by_artist_title("spotify", "Daft Punk", "Around the World") == []


# --------------------------------------------------------------------------------------
# distinct_values and filter
# --------------------------------------------------------------------------------------


async def test_distinct_genres_albums_and_artists(index: TrackIndex) -> None:
    await index.upsert("local", [*LIBRARY, tr("x", "No Genre", ["  Spaced   Name "], genre="")])
    assert await index.distinct_values("local", "genre") == [
        "Electro House",
        "House",  # "house" (track 6) folds into the same value
        "Pop",
        "Progressive House",
    ]
    assert await index.distinct_values("local", "album") == [
        "Discovery",
        "Homework",
        "I Am... Sasha Fierce",
    ]
    # Individual artists (not the joined display string), sanitized.
    assert await index.distinct_values("local", "artist") == [
        "Avicii",
        "Beyoncé",
        "Daft Punk",
        "deadmau5",
        "Rob Swire",
        "Spaced Name",
    ]


async def test_distinct_sorting_ignores_case_and_accents(index: TrackIndex) -> None:
    await index.upsert(
        "local",
        [
            tr("1", "a", ["zed"]),
            tr("2", "b", ["Émile"]),
            tr("3", "c", ["eddie"]),
            tr("4", "d", ["Alpha"]),
        ],
    )
    assert await index.distinct_values("local", "artist") == ["Alpha", "eddie", "Émile", "zed"]


async def test_distinct_bpm_and_key(index: TrackIndex) -> None:
    await index.upsert("local", [*LIBRARY, tr("slow", "Slow", bpm=90.2), tr("nobpm", "None")])
    # Rounded like filter() rounds, sorted numerically ("90" before "128").
    assert await index.distinct_values("local", "bpm") == ["80", "90", "121", "123", "126", "128"]
    # Camelot from either key field, any spelling, in wheel order.
    assert await index.distinct_values("local", "key") == ["8A", "9A", "10B"]


async def test_distinct_values_among_text_matches(index: TrackIndex) -> None:
    await index.upsert("local", LIBRARY)
    assert await index.distinct_values("local", "genre", text="deadmau5") == [
        "Electro House",
        "Progressive House",
    ]
    assert await index.distinct_values("local", "artist", text="ghosts") == [
        "deadmau5",
        "Rob Swire",
    ]
    assert await index.distinct_values("local", "genre", text="nothing matches this") == []
    assert await index.distinct_values("local", "genre", text="!!!") == []
    assert await index.distinct_values("local", "genre", text="") == await index.distinct_values(
        "local", "genre"
    )


async def test_distinct_values_limit_providers_and_freshness(index: TrackIndex) -> None:
    await index.upsert("local", LIBRARY)
    assert await index.distinct_values("local", "genre", limit=2) == ["Electro House", "House"]
    assert await index.distinct_values("local", "genre", limit=0) == []
    await index.upsert("spotify", [tr("s", "Song", provider="spotify", genre="Ambient")])
    assert await index.distinct_values("spotify", "genre") == ["Ambient"]
    assert "Ambient" in await index.distinct_values(None, "genre")
    # Memoized results never outlive a write.
    assert "Techno" not in await index.distinct_values("local", "genre")
    await index.upsert("local", [tr("t", "New", genre="Techno")])
    assert "Techno" in await index.distinct_values("local", "genre")
    await index.delete("local", ["t"])
    assert "Techno" not in await index.distinct_values("local", "genre")


async def test_distinct_values_rejects_unknown_fields(index: TrackIndex) -> None:
    with pytest.raises(ValueError):
        await index.distinct_values("local", "label")  # type: ignore[arg-type]


async def test_distinct_values_read_racing_a_write_is_not_memoized(
    index: TrackIndex, db: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    await index.upsert("local", [tr("1", "One", genre="House")])
    parked = asyncio.Event()
    release = asyncio.Event()
    real = db.fetchall

    async def slow(sql: str, params: Any = ()) -> Any:
        rows = await real(sql, params)  # the state before the write below
        if "DISTINCT" in sql:
            parked.set()
            await release.wait()
        return rows

    monkeypatch.setattr(db, "fetchall", slow)
    reader = asyncio.create_task(index.distinct_values("local", "genre"))
    await parked.wait()
    await index.upsert("local", [tr("2", "Two", genre="Techno")])
    release.set()
    assert await reader == ["House"]  # what the read saw...
    monkeypatch.undo()
    assert await index.distinct_values("local", "genre") == ["House", "Techno"]  # ...not cached


async def test_reused_rowids_never_inherit_old_fts_text(index: TrackIndex, db: Database) -> None:
    await index.upsert("local", [tr("a", "Alpha"), tr("b", "Bravo Unique")])
    old_rowid = await db.fetchval("SELECT rowid FROM track_index WHERE key = 'b'")
    await index.delete("local", ["b"])
    await index.upsert("local", [tr("c", "Charlie")])
    # SQLite may hand the freed (largest) rowid to the new row; its FTS row must be new too.
    assert await db.fetchval("SELECT rowid FROM track_index WHERE key = 'c'") == old_rowid
    assert await index.search("local", "bravo") == []
    assert keys_of(await index.search("local", "charlie")) == ["c"]
    assert await fts_rows(db) == 2


async def test_unstorable_names_read_as_unknown(
    index: TrackIndex, caplog: pytest.LogCaptureFixture
) -> None:
    await index.upsert("local", LIBRARY)
    bad = "dir:/music/\udcff"
    with caplog.at_level(logging.WARNING, logger="hub.core.index"):
        await index.set_collection("local", bad, ["1"])  # skipped, not raised
    assert "cannot be stored" in caplog.text
    assert await index.get("local", "1\udcff") is None
    assert await index.collection("local", bad) == []
    assert await index.collection_count("local", bad) == 0
    assert await index.collections("local", prefix=bad) == {}
    await index.delete_collection("local", bad)
    assert await index.collections("local") == {}


async def test_empty_and_odd_inputs(index: TrackIndex) -> None:
    await index.upsert("local", [])
    await index.delete("local", [])
    assert await index.get_many("local", []) == {}
    assert await index.keys("nobody") == set()
    assert await index.count("nobody") == 0
    assert await index.collection("nobody", "c") == []
    assert await index.collection_count("nobody", "c") == 0
    await index.upsert("local", LIBRARY)
    await index.set_collection("local", "c", ["1", "bad\udc80", "2"])  # unstorable key dropped
    assert keys_of(await index.collection("local", "c")) == ["1", "2"]
    await index.set_collection("local", "c", [])
    assert await index.collections("local") == {"c": 0}  # empty, but it exists
    assert await index.collection("local", "c") == []
    assert await index.get_many("local", ["x\udc80"]) == {}
    await index.delete("local", ["x\udc80"])
    assert await index.count("local") == len(LIBRARY)


def f(field: str, *values: str) -> TrackFilter:
    return TrackFilter(field=field, values=list(values))  # type: ignore[arg-type]


async def test_filter_text_fields_case_insensitive(index: TrackIndex) -> None:
    await index.upsert("local", LIBRARY)
    assert keys_of(await index.filter("local", [f("genre", "house")])) == ["1", "2", "6"]
    assert keys_of(await index.filter("local", [f("genre", "HOUSE", "pop")])) == [
        "1",
        "2",
        "3",
        "6",
    ]
    assert keys_of(await index.filter("local", [f("album", "homework")])) == ["1"]
    # Any one of the track's artists.
    assert keys_of(await index.filter("local", [f("artist", "rob swire")])) == ["5"]
    assert keys_of(await index.filter("local", [f("artist", "DEADMAU5")])) == ["4", "5"]
    # Exact values only: no substring or token matches.
    assert await index.filter("local", [f("genre", "electro")]) == []
    assert await index.filter("local", [f("artist", "daft")]) == []


async def test_filter_non_ascii_case_and_tokenless_values(index: TrackIndex) -> None:
    await index.upsert(
        "local",
        [
            tr("1", "a", ["Émile"], genre="Électro"),
            tr("2", "b", ["!!!"], genre="+++"),
            tr("3", "c", ["Ström"], genre="Electro"),
        ],
    )
    assert keys_of(await index.filter("local", [f("genre", "ÉLECTRO")])) == ["1"]
    assert keys_of(await index.filter("local", [f("artist", "émile")])) == ["1"]
    assert keys_of(await index.filter("local", [f("artist", "STRÖM")])) == ["3"]
    assert keys_of(await index.filter("local", [f("artist", "!!!")])) == ["2"]
    assert keys_of(await index.filter("local", [f("genre", "+++")])) == ["2"]


async def test_filter_bpm_matches_the_rounded_value(index: TrackIndex) -> None:
    await index.upsert(
        "local",
        [tr("a", "a", bpm=127.6), tr("b", "b", bpm=128.4), tr("c", "c", bpm=128.6), tr("d", "d")],
    )
    assert keys_of(await index.filter("local", [f("bpm", "128")])) == ["a", "b"]
    assert keys_of(await index.filter("local", [f("bpm", "128.0", "129")])) == ["a", "b", "c"]
    assert keys_of(await index.filter("local", [f("bpm", "fast", "129")])) == ["c"]
    assert await index.filter("local", [f("bpm", "fast")]) == []


async def test_filter_key_accepts_any_spelling(index: TrackIndex) -> None:
    await index.upsert("local", LIBRARY)
    for spelling in ("8A", "8a", "Am", "A min", "A minor", "1m"):
        assert keys_of(await index.filter("local", [f("key", spelling)])) == ["2", "4"], spelling
    assert keys_of(await index.filter("local", [f("key", "9A", "10B")])) == ["1", "3"]
    assert await index.filter("local", [f("key", "H#")]) == []


async def test_filter_combines_and_across_or_within(index: TrackIndex) -> None:
    await index.upsert("local", LIBRARY)
    both = [f("genre", "House", "Progressive House"), f("bpm", "128", "121")]
    assert keys_of(await index.filter("local", both)) == ["1", "4"]
    assert await index.filter("local", [f("genre", "House"), f("artist", "Beyoncé")]) == []
    assert await index.filter("local", [f("genre")]) == []  # OR over nothing matches nothing
    assert keys_of(await index.filter("local", [])) == [t.key for t in LIBRARY]


async def test_filter_limit_and_providers(index: TrackIndex) -> None:
    await index.upsert("local", [tr(str(i), f"t{i}", genre="Techno") for i in range(2500)])
    await index.upsert("spotify", [tr("s", "s", provider="spotify", genre="techno")])
    assert len(await index.filter("local", [f("genre", "techno")], limit=10)) == 10
    assert len(await index.filter("local", [f("genre", "techno")], limit=5000)) == 2500
    assert keys_of(await index.filter("spotify", [f("genre", "TECHNO")])) == ["s"]
    assert len(await index.filter(None, [f("genre", "techno")], limit=5000)) == 2501
    assert await index.filter("local", [f("genre", "techno")], limit=0) == []


async def test_filter_rejects_unknown_fields(index: TrackIndex) -> None:
    bogus = TrackFilter.model_construct(field="label", values=["x"])
    with pytest.raises(ValueError):
        await index.filter("local", [bogus])


# --------------------------------------------------------------------------------------
# The provider view
# --------------------------------------------------------------------------------------


async def test_view_implements_the_whole_track_index_view_contract(index: TrackIndex) -> None:
    view = index.view("local")
    assert index.view("local") is view
    contract = {
        name
        for name, member in inspect.getmembers(TrackIndexView)
        if not name.startswith("_") and inspect.iscoroutinefunction(member)
    }
    assert len(contract) == 17  # sanity: every method of the protocol was found
    for name in contract:
        method = getattr(view, name)
        assert inspect.iscoroutinefunction(method), name
        expected = inspect.signature(getattr(TrackIndexView, name))
        without_self = expected.replace(parameters=list(expected.parameters.values())[1:])
        assert inspect.signature(method) == without_self, name


async def test_view_is_bound_to_its_provider(index: TrackIndex) -> None:
    local, spotify = index.view("local"), index.view("spotify")
    await local.upsert(LIBRARY)
    await spotify.upsert([tr("1", "Spotify One", provider="spotify", isrc="GBAHT0800456")])
    assert await local.count() == len(LIBRARY) and await spotify.count() == 1
    assert keys_of(await spotify.search("one")) == ["1"]
    assert keys_of(await local.search("one more")) == ["2"]
    await local.set_collection("all", ["1", "2"])
    assert await spotify.collections() == {}
    assert keys_of(await local.collection("all", 1, 1)) == ["2"]
    assert await local.collection_count("all") == 2
    assert await local.collections("a") == {"all": 2}
    assert keys_of(await spotify.find_by_isrc("GBAHT0800456")) == ["1"]
    assert keys_of(await local.find_by_artist_title("Daft Punk", "One More Time")) == ["2"]
    assert await spotify.distinct_values("genre") == []
    assert keys_of(await local.filter([f("genre", "pop")])) == ["3"]
    assert set(await local.get_many(["1", "3"])) == {"1", "3"}
    assert (await local.get("3")) == LIBRARY[2]
    assert await local.keys() == {t.key for t in LIBRARY}
    await local.delete(["1"])
    await local.delete_collection("all")
    assert await local.collections() == {}
    await spotify.clear()
    assert await spotify.count() == 0 and await local.count() == len(LIBRARY) - 1


# --------------------------------------------------------------------------------------
# Performance
# --------------------------------------------------------------------------------------

_WORDS = (
    "love night dance deep house techno summer dream fire light heart city lost "
    "mind soul time world star moon sun rain blue gold wild free high"
).split()


def _library(n: int) -> list[Track]:
    rng = random.Random(42)
    genres = ["House", "Techno", "Trance", "Drum & Bass", "Pop", "Hip-Hop", "Ambient"]
    out = []
    for i in range(n):
        title = " ".join(rng.sample(_WORDS, 3)).title()
        out.append(
            Track(
                provider="local",
                key=f"music/{i // 100}/{i:06d}.flac",
                title=f"{title} {i}",
                artists=[
                    f"Artist {rng.randrange(2000)}",
                    *(["Featured One"] if i % 10 == 0 else []),
                ],
                mix="Extended Mix" if i % 3 == 0 else None,
                album=f"Album {rng.randrange(3000)}",
                genre=rng.choice(genres),
                bpm=round(rng.uniform(70, 175), 2),
                key_camelot=f"{rng.randrange(1, 13)}{rng.choice('AB')}",
                duration_ms=rng.randrange(120_000, 600_000),
                isrc=f"USRC1{i:07d}",
                playable=True,
            )
        )
    return out


async def test_twenty_thousand_tracks_upsert_and_search_fast(index: TrackIndex) -> None:
    tracks = _library(20_000)
    started = time.perf_counter()
    await index.upsert("local", tracks)
    upsert_s = time.perf_counter() - started
    print(f"\nupsert of 20,000 tracks: {upsert_s:.2f} s")
    assert await index.count("local") == 20_000

    started = time.perf_counter()
    await index.upsert("local", tracks)  # a rescan with nothing changed
    print(f"re-upsert of 20,000 unchanged tracks: {time.perf_counter() - started:.2f} s")

    worst = 0.0
    for query in ("love", "deep hou", "artist 123", "summer night 1999", "ext", "zzz nothing", "a"):
        await index.search("local", query)  # warm the statement cache
        started = time.perf_counter()
        results = await index.search("local", query, limit=50)
        elapsed = time.perf_counter() - started
        worst = max(worst, elapsed)
        print(f"search {query!r}: {len(results)} results in {elapsed * 1000:.1f} ms")
    assert worst < 0.100

    started = time.perf_counter()
    artists = await index.distinct_values("local", "artist")
    print(
        f"distinct artists (cold): {len(artists)} in {(time.perf_counter() - started) * 1000:.1f} ms"
    )
    started = time.perf_counter()
    house = await index.filter("local", [f("genre", "house"), f("bpm", "124", "125", "126")])
    print(f"filter: {len(house)} tracks in {(time.perf_counter() - started) * 1000:.1f} ms")
    assert house and all(t.genre == "House" and round(t.bpm or 0) in (124, 125, 126) for t in house)
