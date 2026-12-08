"""Where a track's audio comes from, in the comment column ("[SP] ← YT"): the display rules
(hub/core/display.py), the track_sources table (hub/core/sources.py, migration 0003) and how
the core records sources and refreshes the rows showing them (hub/core/service.py)."""

from __future__ import annotations

import sqlite3
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any

import pytest

from hub.config import DisplayConfig
from hub.core.api import ChangeBatch
from hub.core.display import (
    DEFAULT_SOURCE_FORMAT,
    display_comment,
    format_source,
    sort_tracks,
    source_label,
    track_view,
)
from hub.core.models import SortSpec
from hub.core.service import COLLECTION_ID, HubCore
from hub.core.sources import TrackSources
from hub.core.tree import WANTED_REF, history_ref
from hub.resolve.chain import PrepareOutcome
from hub.storage.db import Database, load_migrations
from tests.fakes import FakeClock, sample_track
from tests.test_service import (
    FakeSource,
    World,
    next_matching,
    no_hierarchy_change,
    running,
    standard_config,
)

# --------------------------------------------------------------------------------------
# Display rules
# --------------------------------------------------------------------------------------


def comment(tag: str | None, source: str | None, **cfg: Any) -> str | None:
    row = track_view(
        sample_track(), "1", config=DisplayConfig(**cfg), tag=tag, artwork=None, source=source
    )
    assert row.comment == display_comment(tag, source, DisplayConfig(**cfg))
    return row.comment


def test_the_tag_goes_into_the_comment_by_default() -> None:
    assert DisplayConfig().tag_field == "comment"
    assert DisplayConfig().source_format == DEFAULT_SOURCE_FORMAT == " ← {source}"
    row = track_view(
        sample_track(title="Song"), "1", config=DisplayConfig(), tag="YT", artwork=None
    )
    assert (row.title, row.comment) == ("Song", "[YT]")


@pytest.mark.parametrize(
    ("tag", "source", "expected"),
    [
        ("SP", "ytmatch", "[SP] ← YT"),  # a Spotify track matched on YouTube
        ("BP", "beatportdl", "[BP] ← BP"),
        ("SP", "beatportdl", "[SP] ← BP"),  # a Spotify track through its Beatport match
        ("BP", "local", "[BP] ← local"),  # an owned file of the same recording
        ("YT", "ytdlp", "[YT] ← YT"),
        ("SP", None, "[SP]"),  # nothing acquired yet
        ("SP", "command", "[SP] ← cmd"),
        ("SP", "my-resolver", "[SP] ← my-resolver"),  # unknown: its id
        (None, None, None),  # Local
    ],
)
def test_the_source_follows_the_tag(tag: str | None, source: str | None, expected: str) -> None:
    assert comment(tag, source) == expected


def test_source_format_and_tag_field() -> None:
    assert comment("SP", "ytmatch", source_format="") == "[SP]"  # off
    assert comment("SP", "ytmatch", source_format=" via {source}") == "[SP] via YT"
    assert comment("SP", "ytmatch", source_format=" ({nope})") == "[SP] ← YT"  # malformed
    assert comment("SP", "ytmatch", tag_field="title") == "← YT"  # the tag is in the title
    assert comment("SP", None, tag_field="none") is None
    assert format_source(None, " ← {source}") == "" and source_label("  ") is None
    assert source_label("ytdlp") == "YT" and source_label("beatportdl") == "BP"


def test_a_sort_by_comment_groups_tags_and_sources() -> None:
    tracks = [sample_track(key=str(n)) for n in range(5)]
    comments = {"0": "[YT] ← YT", "1": None, "2": "[BP] ← BP", "3": "[BP]", "4": "[SP] ← BP"}
    by = [SortSpec(field="comment")]
    ordered = sort_tracks(tracks, by, comment=lambda t: comments[t.key])
    assert [t.key for t in ordered] == ["3", "2", "4", "0", "1"]  # no comment: last
    down = sort_tracks(
        tracks, [SortSpec(field="comment", descending=True)], comment=lambda t: comments[t.key]
    )
    assert [t.key for t in down] == ["0", "4", "2", "3", "1"]
    assert sort_tracks(tracks, by) == tracks  # nothing to sort on: the order stays


# --------------------------------------------------------------------------------------
# The table and its migration
# --------------------------------------------------------------------------------------


@pytest.fixture
async def db(tmp_path: Path) -> AsyncIterator[Database]:
    database = Database(tmp_path / "hub.sqlite3")
    await database.open()
    try:
        yield database
    finally:
        await database.close()


async def test_sources_are_recorded_once(db: Database) -> None:
    sources = TrackSources(db, FakeClock())
    assert await sources.get("spotify:a") is None
    assert await sources.record("spotify:a", "ytmatch")
    assert not await sources.record("spotify:a", "ytmatch")  # unchanged: not rewritten
    assert await sources.record("spotify:a", "beatportdl")
    await sources.record("beatport:1", "local")
    refs = [f"spotify:{n}" for n in range(1200)] + ["spotify:a", "beatport:1"]
    assert await sources.get_many(refs) == {"spotify:a": "beatportdl", "beatport:1": "local"}
    assert await sources.linked_via("spotify:a") is None


async def test_the_migration_seeds_what_earlier_versions_recorded(tmp_path: Path) -> None:
    path = tmp_path / "hub.sqlite3"
    conn = sqlite3.connect(path)
    conn.execute(
        "CREATE TABLE schema_migrations"
        " (version INTEGER PRIMARY KEY, name TEXT NOT NULL, applied_at REAL NOT NULL)"
    )
    for version, name, sql in load_migrations():
        if version > 2:
            break
        conn.executescript(sql)
        conn.execute("INSERT INTO schema_migrations VALUES (?, ?, 0)", (version, name))
    conn.executemany(
        "INSERT INTO acquisition_jobs (track_ref, status, last_resolver, updated_at)"
        " VALUES (?, ?, ?, 1)",
        [
            ("spotify:streamed", "done", "ytmatch"),  # its link now says wavstream
            ("beatport:owned", "done", "local"),
            ("spotify:served", "done", "cache"),  # says nothing
            ("spotify:failed", "gave_up", "ytmatch"),
            ("local:x", "done", "local"),
        ],
    )
    conn.execute(
        "INSERT INTO audio_manifest (sha256, track_ref, file, size, ext, source, acquired_at)"
        " VALUES ('ab', 'x', 'ab.flac', 1, 'flac', 's', 1)"
    )
    conn.executemany(
        "INSERT INTO audio_links (track_ref, sha256, via, linked_at) VALUES (?, 'ab', ?, 2)",
        [
            ("spotify:streamed", "wavstream"),
            ("spotify:linked", "beatportdl"),
            ("youtube:v", "ytmatch"),
            ("spotify:served", "ytdlp"),
        ],
    )
    conn.commit()
    conn.close()
    async with Database(path) as migrated:
        rows = await migrated.fetchall("SELECT track_ref, resolver FROM track_sources")
    assert {row["track_ref"]: row["resolver"] for row in rows} == {
        "spotify:streamed": "ytmatch",
        "beatport:owned": "local",
        "spotify:linked": "beatportdl",
        "youtube:v": "ytmatch",
        "spotify:served": "ytdlp",
    }


# --------------------------------------------------------------------------------------
# The core: recording sources and refreshing rows
# --------------------------------------------------------------------------------------


@pytest.fixture
async def world(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[World]:
    monkeypatch.setattr(HubCore, "rows_debounce_s", 0.05)
    async with running(tmp_path) as w:
        yield w


async def link(world: World, ref: str, via: str, sha: str = "ab" * 32) -> None:
    db = world.stack.db
    await db.execute(
        "INSERT OR IGNORE INTO audio_manifest"
        " (sha256, track_ref, file, size, ext, source, acquired_at)"
        " VALUES (?, ?, 'f.flac', 1, 'flac', 's', 1)",
        (sha, ref),
    )
    await db.execute(
        "INSERT INTO audio_links (track_ref, sha256, via, linked_at) VALUES (?, ?, ?, 1)"
        " ON CONFLICT (track_ref) DO UPDATE SET via = excluded.via",
        (ref, sha, via),
    )


def resolved(track_ref: str, resolver: str) -> PrepareOutcome:
    return PrepareOutcome(track_ref, "resolved", resolver, None, 1, None)


async def comments(world: World, ref: str, **kw: Any) -> list[str | None]:
    return [row.comment for row in await world.listed(ref, **kw)]


async def test_an_acquired_track_shows_its_source_and_its_list_refreshes(world: World) -> None:
    rows = await world.listed("spotify/liked")
    assert rows[0].comment == "[SP]"
    track = await world.catalog.get(rows[0].ref)
    assert track is not None
    feed = world.core.subscribe_changes()

    await world.core.on_prepare_outcome(track, resolved(track.ref, "ytmatch"))

    liked_id = await world.node_id("spotify/liked")
    batch = await next_matching(feed, lambda b: bool(b.playlist_ids))
    assert batch == ChangeBatch(playlist_ids=(liked_id,))  # the list on screen; no hierarchy
    assert (await comments(world, "spotify/liked"))[:2] == ["[SP] ← YT", "[SP]"]
    await no_hierarchy_change(feed)


async def test_the_cache_names_the_resolver_that_acquired_the_audio(world: World) -> None:
    rows = await world.listed("spotify/liked")
    track = await world.catalog.get(rows[1].ref)
    assert track is not None
    await link(world, track.ref, "beatportdl")
    await world.core.on_prepare_outcome(track, resolved(track.ref, "cache"))
    assert (await comments(world, "spotify/liked"))[1] == "[SP] ← BP"
    # Played as a stream-on-load WAV since: the WAV's link says nothing about the source.
    await link(world, track.ref, "wavstream")
    await world.core.on_prepare_outcome(track, resolved(track.ref, "cache"))
    assert (await comments(world, "spotify/liked"))[1] == "[SP] ← BP"


async def test_an_owned_file_match_shows_local(world: World) -> None:
    rows = await world.listed("beatport/genre:5")
    world.chain.hits[rows[0].ref] = ("local", FakeSource())
    feed = world.core.subscribe_changes()
    detail = await world.core.track_detail(rows[0].wire_id, resolve=True)
    assert detail.media is not None
    genre_id = await world.node_id("beatport/genre:5")
    await next_matching(feed, lambda b: genre_id in b.playlist_ids)
    assert (await comments(world, "beatport/genre:5"))[0] == "[BP] ← local"
    lookup = await world.core.track_detail(rows[0].wire_id, resolve=False)
    assert lookup.track.comment == "[BP] ← local"


async def test_local_tracks_and_unknown_resolvers_record_nothing(world: World) -> None:
    local = (await world.listed("local/all"))[0]
    track = await world.catalog.get(local.ref)
    assert track is not None
    await world.core.on_prepare_outcome(track, resolved(track.ref, "local"))
    yt = await world.catalog.get((await world.listed("youtube/pl:1"))[0].ref)
    assert yt is not None
    await world.core.on_prepare_outcome(yt, resolved(yt.ref, "cache"))  # no link
    await world.core.on_prepare_outcome(
        yt, PrepareOutcome(yt.ref, "gave_up", "ytdlp", "x", 1, None)
    )
    rows = await world.stack.db.fetchall("SELECT track_ref FROM track_sources")
    assert rows == []
    assert (await comments(world, "local/all"))[0] is None


async def test_a_track_in_no_known_list_refreshes_the_collection(world: World) -> None:
    stray = sample_track(provider="spotify", key="stray")
    await world.catalog.put_many([stray])  # no context
    feed = world.core.subscribe_changes()
    await world.core.on_prepare_outcome(stray, resolved(stray.ref, "ytmatch"))
    batch = await next_matching(feed, lambda b: bool(b.playlist_ids))
    assert batch.playlist_ids == (COLLECTION_ID,) and not batch.hierarchy_changed


async def test_wanted_and_search_lists_are_refreshed_too(world: World) -> None:
    yt = world.providers["youtube"]
    world.search.results["daft punk"] = [yt.track("s", 1)]
    (row,) = await world.core.search("daft punk")
    track = await world.catalog.get(row.ref)
    assert track is not None
    await world.wanted.add(track.ref, context=None)
    await world.listed(WANTED_REF)  # shown: it has a wire id
    await world.settle()
    entry_id = await world.node_id(history_ref("daft punk"))
    wanted_id = await world.node_id(WANTED_REF)
    feed = world.core.subscribe_changes()
    await world.core.on_prepare_outcome(track, resolved(track.ref, "ytdlp"))
    batch = await next_matching(feed, lambda b: entry_id in b.playlist_ids)
    assert wanted_id in batch.playlist_ids


async def test_changes_close_together_share_one_announcement(world: World) -> None:
    rows = await world.listed("spotify/liked")
    feed = world.core.subscribe_changes()
    for row in rows[:5]:
        track = await world.catalog.get(row.ref)
        assert track is not None
        await world.core.on_prepare_outcome(track, resolved(track.ref, "ytmatch"))
    liked_id = await world.node_id("spotify/liked")
    await next_matching(feed, lambda b: liked_id in b.playlist_ids)
    with pytest.raises(TimeoutError):  # one batch for all five
        await next_matching(feed, lambda b: liked_id in b.playlist_ids, timeout=0.3)


async def test_a_finished_stream_refreshes_its_rows(world: World) -> None:
    rows = await world.listed("spotify/liked")
    track = await world.catalog.get(rows[2].ref)
    assert track is not None
    feed = world.core.subscribe_changes()
    await world.core._on_stream_result(track, None)
    liked_id = await world.node_id("spotify/liked")
    await next_matching(feed, lambda b: liked_id in b.playlist_ids)


async def test_lists_sort_by_comment(world: World) -> None:
    rows = await world.listed("spotify/liked")
    for row, resolver in ((rows[0], "ytmatch"), (rows[1], "beatportdl")):
        track = await world.catalog.get(row.ref)
        assert track is not None
        await world.core.on_prepare_outcome(track, resolved(track.ref, resolver))
    by_comment = await world.listed("spotify/liked", sort=[SortSpec(field="comment")])
    assert [r.comment for r in by_comment[:3]] == ["[SP]", "[SP]", "[SP]"]
    assert [r.comment for r in by_comment[-2:]] == ["[SP] ← BP", "[SP] ← YT"]
    assert by_comment[-1].ref == rows[0].ref


async def test_source_format_empty_hides_sources(tmp_path: Path) -> None:
    config = standard_config(display={"source_format": ""})
    async with running(tmp_path, config=config) as w:
        rows = await w.listed("spotify/liked")
        track = await w.catalog.get(rows[0].ref)
        assert track is not None
        await w.core.on_prepare_outcome(track, resolved(track.ref, "ytmatch"))
        assert (await comments(w, "spotify/liked"))[0] == "[SP]"
