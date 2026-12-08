"""HubCore (hub/core/service.py): the CoreAPI the edge calls.

Real Database, Cache, TrackIndex, IdRegistry, Catalog, SearchHistory, WantedList,
BackgroundTasks, ArtworkService and ProviderRegistry on tmp_path, with scripted providers
(``tests/test_tree.py``), a fake SearchEngine and a fake ResolverChain.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import re
import time
from collections.abc import AsyncIterator, Callable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest

from hub.config import HubConfig
from hub.core.api import (
    ArtworkNotReady,
    ChangeBatch,
    ChangeSubscription,
    TrackUnavailable,
    UnknownId,
)
from hub.core.artwork import ArtworkService
from hub.core.catalog import Catalog
from hub.core.changes import ChangeFeed
from hub.core.display import parse_artwork_id
from hub.core.history import SearchHistory
from hub.core.models import (
    ArtworkRef,
    LibraryInfo,
    Node,
    SearchFilterOptions,
    SortSpec,
    Track,
    TrackFilter,
    TreeNode,
)
from hub.core.registry import ProviderRegistry
from hub.core.search import SearchEngine, SearchResult
from hub.core.service import TOKEN_RE, HubCore, matches_filters
from hub.core.text import normalize_query
from hub.core.tree import (
    PLAYED_REF,
    SEARCH_HISTORY_REF,
    WANTED_REF,
    ProviderTrees,
    history_ref,
    part_ref,
    provider_folder_ref,
)
from hub.core.wanted import WantedList
from hub.providers.base import ProviderUnavailable
from hub.resolve.base import MIME_TYPES
from hub.resolve.chain import PrepareOutcome
from hub.storage.db import Database
from tests.fakes import FakeClock, sample_track
from tests.test_tree import (
    LOG,
    ScriptedProvider,
    Stack,
    eventually,
    folder,
    make_config,
    open_stack,
    playlist,
    scripted,
    shape,
)

URL_RE = re.compile(r"^<C:\\hub\\([A-Za-z0-9_-]{22})\.(\w+)>$")


# --------------------------------------------------------------------------------------
# Fakes
# --------------------------------------------------------------------------------------


class FakeSearch:
    """SearchEngine stand-in: answers from ``results`` and, like the real engine, records
    the catalog and Search History."""

    def __init__(self, history: SearchHistory, catalog: Catalog) -> None:
        self.history = history
        self.catalog = catalog
        self.results: dict[str, list[Track]] = {}
        self.searched: dict[str, SearchResult] = {}
        self.calls: list[dict[str, Any]] = []
        self.listeners: list[Callable[[str], None]] = []

    def add_listener(self, callback: Callable[[str], None]) -> None:
        self.listeners.append(callback)

    async def search(
        self,
        text: str,
        *,
        limit: int | None = None,
        filters: Sequence[TrackFilter] = (),
        budget_s: float | None = None,
    ) -> SearchResult:
        self.calls.append(
            {"text": text, "limit": limit, "filters": list(filters), "budget_s": budget_s}
        )
        norm = normalize_query(text)
        tracks = list(self.results.get(norm, []))[: limit or 60]
        await self.catalog.put_many(tracks, context=f"search:{norm}")
        await self.history.record(text, norm, [t.ref for t in tracks], {"fake": "fetched"})
        result = SearchResult(query_text=text, query_norm=norm, tracks=tracks)
        self.searched[norm] = result
        return result

    async def cached(self, query_norm: str) -> SearchResult | None:
        return self.searched.get(query_norm)

    async def late(self, query_norm: str, extra: list[Track]) -> None:
        """A late provider lands: merge, store, notify."""
        result = self.searched[query_norm]
        tracks = [*result.tracks, *extra]
        await self.catalog.put_many(extra, context=f"search:{query_norm}")
        await self.history.update_results(query_norm, [t.ref for t in tracks], {})
        self.searched[query_norm] = result.model_copy(update={"tracks": tracks})
        for callback in self.listeners:
            callback(query_norm)


class FakeSource:
    def __init__(self, size: int = 1234, ext: str = "flac", tag: str = "a") -> None:
        self.size = size
        self.ext = ext
        self.mime = MIME_TYPES.get(ext, "audio/flac")
        self.tag = tag

    @property
    def locator(self) -> dict[str, Any]:
        return {"tag": self.tag, "size": self.size}

    async def open_range(self, start: int, end: int) -> AsyncIterator[bytes]:
        yield b"\0" * (end - start + 1)


class FakeChain:
    def __init__(self) -> None:
        self.hits: dict[str, tuple[str, Any]] = {}
        self.resolve_calls: list[tuple[str, float]] = []
        self.enqueued: list[Track] = []
        self.reopened: list[tuple[str, dict[str, Any]]] = []
        self.reopen_result: Any = None
        self.requeues = 0

    def ids(self) -> list[str]:
        return ["local", "cache"]

    async def resolve(self, track: Track, *, budget_s: float) -> tuple[str, Any] | None:
        self.resolve_calls.append((track.ref, budget_s))
        return self.hits.get(track.ref)

    async def reopen(self, resolver_id: str, locator: dict[str, Any]) -> Any:
        self.reopened.append((resolver_id, locator))
        return self.reopen_result

    def enqueue_prepare(self, track: Track) -> bool:
        self.enqueued.append(track)
        return True

    def stats(self) -> dict[str, Any]:
        return {"resolvers": self.ids(), "queue_depth": len(self.enqueued)}

    async def requeue_due(self) -> int:
        self.requeues += 1
        return 0


class EagerChain(FakeChain):
    def __init__(self) -> None:
        super().__init__()
        self.eager_hits: dict[str, tuple[str, Any]] = {}
        self.eager_calls: list[tuple[str, float]] = []

    async def eager(self, track: Track, *, budget_s: float) -> tuple[str, Any] | None:
        self.eager_calls.append((track.ref, budget_s))
        return self.eager_hits.get(track.ref)


# --------------------------------------------------------------------------------------
# The world under test
# --------------------------------------------------------------------------------------


def standard_providers() -> dict[str, ScriptedProvider]:
    return {
        "local": scripted(
            "local",
            "Local",
            None,
            roots=[
                playlist("local", "all", "All tracks", 4),
                folder("local", "dir:music", "Music"),
            ],
            children={"dir:music": [playlist("local", "dir:music/house", "House", 3)]},
            sizes={"all": 4, "dir:music": 2, "dir:music/house": 3},
        ),
        "youtube": scripted(
            "youtube",
            "YouTube",
            "YT",
            roots=[
                folder("youtube", "searches", "Searches"),
                playlist("youtube", "pl:1", "Mix", 5),
            ],
            children={
                "searches": [
                    Node(
                        provider="youtube", key="q:daft", title="daft", kind="search", track_count=2
                    )
                ]
            },
            sizes={"pl:1": 5, "q:daft": 2},
        ),
        "spotify": scripted(
            "spotify",
            "Spotify",
            "SP",
            roots=[playlist("spotify", "liked", "Liked Songs", 25)],
            sizes={"liked": 25},
        ),
        "beatport": scripted(
            "beatport",
            "Beatport",
            "BP",
            roots=[folder("beatport", "genres", "Genres")],
            children={"genres": [playlist("beatport", "genre:5", "House", 10)]},
            sizes={"genre:5": 10},
        ),
    }


def standard_config(**sections: Any) -> HubConfig:
    browse = {"max_tracks_per_list": 10, "artwork_rows": 2, **sections.pop("browse", {})}
    return make_config(browse=browse, **sections)


@dataclass
class World:
    stack: Stack
    config: HubConfig
    registry: ProviderRegistry
    providers: dict[str, ScriptedProvider]
    catalog: Catalog
    history: SearchHistory
    wanted: WantedList
    search: Any  # FakeSearch, or the real SearchEngine (real_search=True)
    chain: FakeChain
    artwork: ArtworkService
    core: HubCore

    async def tree(self) -> list[TreeNode]:
        return await self.core.library_tree(None)

    async def node_id(self, ref: str) -> str:
        return await self.stack.ids.node_id(ref)

    async def settle(self) -> None:
        await self.core.trees.wait_idle(5.0)
        await self.stack.bg.wait_idle(timeout=5.0)
        await self.core.library_tree(None)

    async def listed(self, ref: str, **kw: Any) -> list[Any]:
        return await self.core.list_tracks(
            await self.node_id(ref), budget_s=kw.pop("budget_s", 5.0), **kw
        )


@contextlib.asynccontextmanager
async def running(
    tmp_path: Path,
    providers: Mapping[str, Any] | None = None,
    *,
    config: HubConfig | None = None,
    chain: FakeChain | None = None,
    clock: FakeClock | None = None,
    settle: bool = True,
    real_search: bool = False,
) -> AsyncIterator[World]:
    providers = dict(standard_providers() if providers is None else providers)
    async with open_stack(tmp_path, clock) as stack:
        config = config or standard_config()
        registry = await stack.registry(providers, config)
        catalog = Catalog(stack.db, stack.clock)
        history = SearchHistory(stack.db, stack.clock, keep=config.search.history_size)
        wanted = WantedList(stack.db, stack.clock)
        search: Any = FakeSearch(history, catalog)
        if real_search:
            search = SearchEngine(
                config=config,
                registry=registry,
                cache=stack.cache,
                catalog=catalog,
                history=history,
                background=stack.bg,
                clock=stack.clock,
                log=LOG,
            )
        chain = chain or FakeChain()
        artwork = ArtworkService(
            db=stack.db,
            registry=registry,
            background=stack.bg,
            clock=stack.clock,
            log=LOG,
            config=config,
        )
        core = HubCore(
            config=config,
            db=stack.db,
            ids=stack.ids,
            catalog=catalog,
            cache=stack.cache,
            index=stack.index,
            registry=registry,
            resolvers=chain,
            artwork=artwork,
            search=search,
            history=history,
            wanted=wanted,
            background=stack.bg,
            clock=stack.clock,
            log=LOG,
        )
        await core.start()
        world = World(
            stack=stack,
            config=config,
            registry=registry,
            providers={pid: p for pid, p in providers.items() if isinstance(p, ScriptedProvider)},
            catalog=catalog,
            history=history,
            wanted=wanted,
            search=search,
            chain=chain,
            artwork=artwork,
            core=core,
        )
        try:
            if settle:
                await world.settle()
            yield world
        finally:
            await core.stop()


@pytest.fixture
async def world(tmp_path: Path) -> AsyncIterator[World]:
    async with running(tmp_path) as w:
        yield w


def child(nodes: Sequence[TreeNode], title: str) -> TreeNode:
    for node in nodes:
        if node.title == title:
            return node
    raise AssertionError(f"no node titled {title!r} in {[n.title for n in nodes]}")


async def next_matching(
    feed: ChangeSubscription, predicate: Callable[[ChangeBatch], bool], timeout: float = 3.0
) -> ChangeBatch:
    async with asyncio.timeout(timeout):
        async for batch in feed:
            if predicate(batch):
                return batch
    raise AssertionError("the feed ended")


async def no_hierarchy_change(feed: ChangeSubscription, within: float = 0.4) -> None:
    """Nothing in ``feed`` within ``within`` seconds announces a hierarchy change."""
    with pytest.raises(TimeoutError):
        await next_matching(feed, lambda b: b.hierarchy_changed, timeout=within)


def keys(views: Sequence[Any]) -> list[str]:
    return [v.ref.partition(":")[2] for v in views]


# --------------------------------------------------------------------------------------
# GetLibraries / GetLibrary
# --------------------------------------------------------------------------------------


async def test_libraries_and_library_ids(world: World) -> None:
    assert await world.core.libraries() == [LibraryInfo(id="engine-link-hub", title="Hub")]
    assert await world.core.library_tree("engine-link-hub") == await world.tree()
    assert await world.core.library_tree("") == await world.tree()
    with pytest.raises(UnknownId):
        await world.core.library_tree("someone-else")


async def test_tree_order_and_shape(tmp_path: Path) -> None:
    providers: dict[str, Any] = dict(standard_providers())
    providers["zeta"] = scripted("zeta", "Zeta", roots=[playlist("zeta", "z", "Z", 1)])
    providers["abc"] = scripted("abc", "Abc", roots=[])
    async with running(tmp_path, providers) as w:
        tree = await w.tree()
        assert shape(tree) == [
            ("Search History", None),
            ("Wanted", 0),
            ("History", None),
            ("Local", None, [("All tracks", 4), ("Music", 2, [("House", 3)])]),
            ("YouTube", None, [("Searches", None, [("daft", 2)]), ("Mix", 5)]),
            (
                "Spotify",
                None,
                [
                    (
                        "Liked Songs",
                        10,
                        [
                            ("Liked Songs (1/3)", 10),
                            ("Liked Songs (2/3)", 10),
                            ("Liked Songs (3/3)", 5),
                        ],
                    )
                ],
            ),
            ("Beatport", None, [("Genres", None, [("House", 10)])]),
            ("Abc", None),
            ("Zeta", None, [("Z", 1)]),
        ]
        assert len(tree) == 9  # never one single root node
        assert await w.stack.ids.resolve(tree[0].wire_id) == ("node", SEARCH_HISTORY_REF)
        assert await w.stack.ids.resolve(tree[1].wire_id) == ("node", WANTED_REF)
        assert await w.stack.ids.resolve(tree[2].wire_id) == ("node", PLAYED_REF)
        assert await w.stack.ids.resolve(tree[3].wire_id) == ("node", provider_folder_ref("local"))
        liked = child(child(tree, "Spotify").children, "Liked Songs")
        assert await w.stack.ids.resolve(liked.children[1].wire_id) == (
            "node",
            part_ref(2, "spotify", "liked"),
        )
        assert len({n.wire_id for n in tree}) == len(tree)


async def test_split_parts_list_their_own_pages(world: World) -> None:
    spotify = world.providers["spotify"]
    part2 = await world.listed(part_ref(2, "spotify", "liked"))
    part3 = await world.listed(part_ref(3, "spotify", "liked"))
    whole = await world.listed("spotify/liked")
    assert keys(part2) == [f"liked#{n}" for n in range(10, 20)]
    assert keys(part3) == [f"liked#{n}" for n in range(20, 25)]
    assert keys(whole) == [f"liked#{n}" for n in range(10)]  # the first part's page
    assert ("liked", 10, 10) in spotify.browsed and ("liked", 20, 10) in spotify.browsed


async def test_restart_serves_the_persisted_tree_before_providers_answer(tmp_path: Path) -> None:
    async with running(tmp_path) as first:
        before = await first.tree()
        views = await first.listed("local/all")
    # Drop the provider call cache: after this restart only the persisted tree knows the
    # providers' structure, and every provider hangs.
    db = Database(tmp_path / "hub.sqlite3")
    await db.open()
    await db.execute("DELETE FROM cache WHERE namespace LIKE 'call:%'")
    await db.close()
    providers = standard_providers()
    gate = asyncio.Event()
    for provider in providers.values():
        provider.gates["roots"] = gate
        provider.gates["browse"] = gate
    async with running(tmp_path, providers, settle=False) as second:
        started = time.perf_counter()
        after = await second.tree()
        assert time.perf_counter() - started < 0.5
        assert after == before  # same titles, counts and wire ids
        await eventually(lambda: providers["local"].calls["roots"] == 1)  # a rebuild waits
        assert await second.tree() == before
        # Playlist and track ids survive too.
        assert await second.node_id("local/all") == await first.node_id("local/all")
        assert await second.stack.ids.track_id(views[0].ref) == views[0].wire_id
        gate.set()
        await second.settle()
        assert await second.tree() == before


async def test_a_failing_provider_keeps_its_old_subtree(world: World) -> None:
    before = await world.tree()
    youtube, beatport = world.providers["youtube"], world.providers["beatport"]
    youtube.fail["roots"] = ProviderUnavailable("down")
    youtube.fail["browse"] = ProviderUnavailable("down")
    beatport.children["genres"] = [
        playlist("beatport", "genre:5", "House", 10),
        playlist("beatport", "genre:6", "Techno", 10),
    ]
    await world.registry.invalidate("youtube")
    await world.registry.invalidate("beatport")
    world.core.trees.rebuild_all()
    await world.settle()
    after = await world.tree()
    assert child(after, "YouTube") == child(before, "YouTube")
    assert child(after, "Local") == child(before, "Local")
    assert child(after, "Spotify") == child(before, "Spotify")
    genres = child(child(after, "Beatport").children, "Genres")
    assert [n.title for n in genres.children] == ["House", "Techno"]
    # Browsing and listing the healthy providers is unaffected.
    assert len(await world.listed("local/all")) == 4


async def test_a_provider_that_never_built_shows_an_empty_folder(tmp_path: Path) -> None:
    providers: dict[str, Any] = dict(standard_providers())
    broken = scripted("broken", "Broken", roots=[playlist("broken", "x", "X", 1)])
    broken.fail["roots"] = ProviderUnavailable("down")
    providers["broken"] = broken
    async with running(tmp_path, providers) as w:
        node = child(await w.tree(), "Broken")
        assert node.children == [] and node.track_count is None
        assert (await w.core.health())["tree"]["broken"] == {"built_at": None, "nodes": 0}


async def test_a_stale_snapshot_is_served_while_a_slow_refresh_runs(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    before = await world.tree()
    monkeypatch.setattr(HubCore, "tree_wait_s", 0.05)
    gate = asyncio.Event()
    original = world.history.list

    async def slow_list() -> Any:
        await gate.wait()
        return await original()

    monkeypatch.setattr(world.history, "list", slow_list)
    world.core._mark_tree_dirty()
    started = time.perf_counter()
    assert await world.tree() == before
    assert time.perf_counter() - started < 0.5
    gate.set()


# --------------------------------------------------------------------------------------
# GetTracks
# --------------------------------------------------------------------------------------


async def test_list_tracks_for_every_node_kind(world: World) -> None:
    w = world
    assert keys(await w.listed("local/all")) == ["all#0", "all#1", "all#2", "all#3"]
    assert keys(await w.listed("local/dir:music")) == ["dir:music#0", "dir:music#1"]
    assert keys(await w.listed("youtube/q:daft")) == ["q:daft#0", "q:daft#1"]
    assert await w.listed(SEARCH_HISTORY_REF) == []
    assert await w.listed(provider_folder_ref("local")) == []
    assert await w.listed("hub/unknown-thing") == []

    yt = w.providers["youtube"]
    w.search.results["daft punk"] = [yt.track("s", 1), yt.track("s", 0)]
    await w.core.search("Daft Punk", budget_s=5.0)
    assert keys(await w.listed(history_ref("daft punk"))) == ["s#1", "s#0"]
    assert await w.listed(history_ref("never searched")) == []

    first, second = await w.listed("youtube/pl:1"), await w.listed("local/all")
    await w.wanted.add(first[0].ref, context=None)
    w.stack.clock.advance(1)
    await w.wanted.add(second[2].ref, context=None)
    await w.wanted.add("nobody:unknown", context=None)  # not in the catalog: skipped
    assert keys(await w.listed(WANTED_REF)) == ["all#2", "pl:1#0"]

    track_id = first[0].wire_id
    for garbage in (track_id, "abc", "-1", "00", "99999999", "1e3", "\ud800"):
        assert await w.core.list_tracks(garbage) == []
    # Engine's collection view: no list, "" or "0" is browse.collection (Local's All).
    collection = keys(await w.listed("local/all"))
    for collection_id in (None, "", "0"):
        assert keys(await w.core.list_tracks(collection_id, budget_s=5.0)) == collection


async def test_the_collection_with_engine_filters(world: World) -> None:
    async def collection(*filters: TrackFilter) -> list[str]:
        return keys(await world.core.list_tracks("0", filters=filters, budget_s=5.0))

    # The scripted tracks: all#n has genre House (n even) or Techno, BPM 120 + n and key
    # (n + 1)A, so all#1 is 2A (Engine key index 13).
    assert await collection() == ["all#0", "all#1", "all#2", "all#3"]
    assert await collection(TrackFilter(field="genre", values=["house"])) == ["all#0", "all#2"]
    assert await collection(TrackFilter(field="key", values=["13"])) == ["all#1"]
    assert await collection(TrackFilter(field="key", values=["2A"])) == ["all#1"]  # lenient
    assert await collection(TrackFilter(field="bpm", values=["122", "123"])) == ["all#2", "all#3"]
    # Filters on one field merge (OR), across fields they combine (AND).
    merged = await collection(
        TrackFilter(field="bpm", values=["120"]),
        TrackFilter(field="bpm", values=["121"]),
        TrackFilter(field="genre", values=["Techno"]),
    )
    assert merged == ["all#1"]
    # A filter whose values can match nothing lists nothing; one without values is ignored.
    assert await collection(TrackFilter(field="key", values=["24"])) == []
    assert await collection(TrackFilter(field="bpm", values=["fast"])) == []
    assert len(await collection(TrackFilter(field="genre", values=[]))) == 4


async def test_the_collection_follows_the_config(tmp_path: Path) -> None:
    config = standard_config(browse={"collection": "youtube/pl:1"})
    async with running(tmp_path, config=config) as w:
        assert keys(await w.core.list_tracks("", budget_s=5.0)) == [f"pl:1#{n}" for n in range(5)]
    config = standard_config(browse={"collection": ""})
    async with running(tmp_path, config=config) as w:
        assert await w.core.list_tracks("0", budget_s=5.0) == []


async def test_a_hanging_provider_answers_empty_within_the_budget(world: World) -> None:
    youtube = world.providers["youtube"]
    gate = asyncio.Event()
    youtube.gates["browse:pl:1"] = gate
    playlist_id = await world.node_id("youtube/pl:1")
    started = time.perf_counter()
    rows = await world.core.list_tracks(playlist_id, budget_s=0.4)
    elapsed = time.perf_counter() - started
    assert rows == []
    assert elapsed < 0.4 + 0.15
    gate.set()
    await world.stack.bg.wait_idle(timeout=5.0)  # the fetch kept going and landed
    rows = await world.core.list_tracks(playlist_id, budget_s=0.4)
    assert keys(rows) == [f"pl:1#{n}" for n in range(5)]
    assert [key for key, _, _ in youtube.browsed].count("pl:1") == 1  # one call, reused


async def test_artwork_only_on_the_first_rows(world: World) -> None:
    rows = await world.listed("local/all")
    assert [row.artwork is not None for row in rows] == [True, True, False, False]
    assert all(row.artwork[:2] == b"\xff\xd8" for row in rows[:2] if row.artwork)
    assert world.providers["local"].calls["artwork"] == 2


async def test_catalog_is_written_before_list_tracks_returns(world: World) -> None:
    rows = await world.listed("youtube/pl:1")
    for row in rows:
        track = await world.catalog.get(row.ref)
        assert track is not None and track.ref == row.ref
        assert await world.catalog.context_of(row.ref) == "youtube/pl:1"
    parts = await world.listed(part_ref(2, "spotify", "liked"))
    assert await world.catalog.context_of(parts[0].ref) == "spotify/liked"
    # Listing Wanted must not overwrite where a track came from.
    await world.wanted.add(rows[0].ref, context="youtube/pl:1")
    await world.listed(WANTED_REF)
    assert await world.catalog.context_of(rows[0].ref) == "youtube/pl:1"


async def test_rows_carry_the_display_rules(world: World) -> None:
    yt_rows = await world.listed("youtube/pl:1")
    assert yt_rows[0].title == "pl:1 0" and yt_rows[0].comment == "[YT]"
    assert yt_rows[0].key == "1A" and yt_rows[0].bpm == 120.0 and yt_rows[0].length_seconds == 180
    local_rows = await world.listed("local/all")
    assert local_rows[0].title == "all 0" and local_rows[0].comment is None  # Local: no tag


async def test_sort_filter_and_page_size(world: World) -> None:
    by_bpm = await world.listed("local/all", sort=[SortSpec(field="bpm", descending=True)])
    assert keys(by_bpm) == ["all#3", "all#2", "all#1", "all#0"]
    house = await world.listed("local/all", filters=[TrackFilter(field="genre", values=["House"])])
    assert keys(house) == ["all#0", "all#2"]
    assert len(await world.listed("local/all", page_size=2)) == 4  # honor_page_size is off


async def test_page_size_when_honoured(tmp_path: Path) -> None:
    async with running(tmp_path, config=standard_config(browse={"honor_page_size": True})) as w:
        assert keys(await w.listed("local/all", page_size=2)) == ["all#0", "all#1"]
        assert len(await w.listed("local/all", page_size=0)) == 4


async def test_ids_are_stable_across_re_sorts(world: World) -> None:
    plain = {row.ref: row.wire_id for row in await world.listed("local/all")}
    by_title = await world.listed("local/all", sort=[SortSpec(field="title", descending=True)])
    assert {row.ref: row.wire_id for row in by_title} == plain
    assert [row.wire_id for row in by_title] == list(reversed(list(plain.values())))


async def test_duplicate_rows_are_listed_once(world: World) -> None:
    local = world.providers["local"]
    original = local.track

    def repeating(node_key: str, index: int) -> Track:
        return original(node_key, index % 2)

    local.track = repeating  # type: ignore[method-assign]
    rows = await world.listed("local/dir:music/house")
    assert keys(rows) == ["dir:music/house#0", "dir:music/house#1"]


# --------------------------------------------------------------------------------------
# GetTrack and /download
# --------------------------------------------------------------------------------------


async def test_get_track_hit_url_size_and_token_reuse(world: World) -> None:
    rows = await world.listed("local/all")
    source = FakeSource(size=1234, ext="flac")
    world.chain.hits[rows[0].ref] = ("local", source)
    info = await world.core.get_track(rows[0].wire_id)
    match = URL_RE.match(info.url)
    assert match is not None and match.group(2) == "flac"
    token = match.group(1)
    assert TOKEN_RE.fullmatch(token)
    assert info.file_size == 1234
    assert info.track.title == rows[0].title and info.track.wire_id == rows[0].wire_id
    assert info.track.artwork is None

    again = await world.core.get_track(rows[0].wire_id)
    assert again.url == info.url  # the same source keeps its token
    stored = await world.stack.db.fetchall("SELECT * FROM blobs")
    assert len(stored) == 1
    row = stored[0]
    assert (row["token"], row["track_ref"], row["resolver"], row["size"], row["ext"]) == (
        token,
        rows[0].ref,
        "local",
        1234,
        "flac",
    )
    assert json.loads(row["locator"]) == {"size": 1234, "tag": "a"}
    assert row["mime"] == "audio/flac"

    world.chain.hits[rows[0].ref] = ("local", FakeSource(size=1234, ext="flac", tag="b"))
    other = await world.core.get_track(rows[0].wire_id)
    assert other.url != info.url  # another file: another token
    assert world.chain.resolve_calls[0][1] <= world.config.eaas.resolve_budget_ms / 1000


async def test_open_blob_round_trip_and_after_a_restart(tmp_path: Path) -> None:
    source = FakeSource(size=4321, ext="mp3")
    async with running(tmp_path) as first:
        rows = await first.listed("local/all")
        first.chain.hits[rows[1].ref] = ("local", source)
        info = await first.core.get_track(rows[1].wire_id)
        match = URL_RE.match(info.url)
        assert match is not None and match.group(2) == "mp3"
        token = match.group(1)
        assert await first.core.open_blob(token) is source
        assert first.chain.reopened == []  # answered from memory

    chain = FakeChain()
    async with running(tmp_path, chain=chain) as second:
        assert await second.core.open_blob(token) is None  # the resolver lost it
        assert chain.reopened == [("local", {"size": 4321, "tag": "a"})]
        chain.reopen_result = FakeSource(size=4321, ext="mp3")
        reopened = await second.core.open_blob(token)
        assert reopened is chain.reopen_result
        assert await second.core.open_blob(token) is reopened  # now cached
        assert len(chain.reopened) == 2

    chain = FakeChain()
    chain.reopen_result = FakeSource(size=999, ext="mp3")  # the file changed
    async with running(tmp_path, chain=chain) as third:
        assert await third.core.open_blob(token) is None
        chain.reopen_result = FakeSource(size=4321, ext="flac")
        assert await third.core.open_blob(token) is None


@pytest.mark.parametrize(
    "token",
    [
        "",
        "short",
        "a" * 65,
        "../../etc/passwd",
        "tok en with spaces",
        "ünïcödé-token",
        "AAAAAAAA\x00",
        "%2e%2e%2fsecret",
        "A" * 22,  # well formed, never issued
    ],
)
async def test_open_blob_rejects_unknown_tokens(world: World, token: str) -> None:
    assert await world.core.open_blob(token) is None
    assert world.chain.reopened == []


async def test_get_track_unknown_ids(world: World) -> None:
    node_id = await world.node_id("local/all")
    orphan = await world.stack.ids.track_id("local:never-listed")
    for track_id in ("999999", "abc", "", node_id, orphan):
        with pytest.raises(UnknownId):
            await world.core.get_track(track_id)
        with pytest.raises(UnknownId):
            await world.core.track_detail(track_id, resolve=False)
        with pytest.raises(UnknownId):
            await world.core.artwork_by_id(f"{track_id}-0123456789ab")
        with pytest.raises(UnknownId):
            await world.core.track_loading(track_id, peer="192.168.1.246:51234")


async def test_track_detail_lookup_never_resolves(world: World) -> None:
    rows = await world.listed("youtube/pl:1")
    detail = await world.core.track_detail(rows[0].wire_id, resolve=False)
    assert detail.media is None
    assert detail.track.title == rows[0].title and detail.track.key_index == rows[0].key_index
    # The same artwork id as its row (a thumbnail made for the list: versioned).
    assert detail.track.artwork_id == rows[0].artwork_id and detail.track.artwork is None
    parsed = parse_artwork_id(rows[0].artwork_id or "")
    assert parsed is not None and parsed[0] == rows[0].wire_id and parsed[2] is not None
    assert world.chain.resolve_calls == [] and world.chain.enqueued == []
    assert await world.wanted.get(rows[0].ref) is None


async def test_track_detail_resolves_like_get_track(world: World) -> None:
    rows = await world.listed("local/all")
    world.chain.hits[rows[0].ref] = ("local", FakeSource(size=4096, ext="wav"))
    hit = await world.core.track_detail(rows[0].wire_id, resolve=True, budget_s=2.0)
    assert hit.media is not None and (hit.media.ext, hit.media.size) == ("wav", 4096)
    assert TOKEN_RE.fullmatch(hit.media.token)
    assert await world.core.open_blob(hit.media.token) is world.chain.hits[rows[0].ref][1]
    # The old GetTrack answer carries the same token.
    info = await world.core.get_track(rows[0].wire_id)
    assert hit.media.token in info.url

    miss = await world.core.track_detail(rows[1].wire_id, resolve=True, budget_s=2.0)
    assert miss.media is None and miss.track.ref == rows[1].ref
    entry = await world.wanted.get(rows[1].ref)
    assert entry is not None and entry.status == "wanted" and entry.context == "local/all"
    assert [t.ref for t in world.chain.enqueued] == [rows[1].ref]


class HangingChain(EagerChain):
    """A chain that ignores its budgets (a bug): the core must not wait for it."""

    async def resolve(self, track: Track, *, budget_s: float) -> tuple[str, Any] | None:
        self.resolve_calls.append((track.ref, budget_s))
        await asyncio.Event().wait()
        return None

    async def eager(self, track: Track, *, budget_s: float) -> tuple[str, Any] | None:
        self.eager_calls.append((track.ref, budget_s))
        await asyncio.Event().wait()
        return None


async def test_a_resolver_chain_that_ignores_its_budget_never_holds_get_track(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(HubCore, "resolve_grace_s", 0.05)
    chain = HangingChain()
    config = standard_config(eaas={"resolve_budget_ms": 200})
    async with running(tmp_path, chain=chain, config=config) as w:
        rows = await w.listed("local/all")
        started = time.perf_counter()
        detail = await w.core.track_detail(rows[0].wire_id, resolve=True, budget_s=1.0)
        elapsed = time.perf_counter() - started
        assert detail.media is None
        assert elapsed < 1.0 + 0.2
        assert len(chain.resolve_calls) == 1 and len(chain.eager_calls) == 1
        assert await w.wanted.get(rows[0].ref) is not None  # still went to Wanted


async def test_artwork_ids_and_artwork_by_id(world: World) -> None:
    local = world.providers["local"]
    local.images["img:all#2"] = None  # this cover cannot be read
    rows = await world.listed("local/all")  # rows 0 and 1 carried artwork inline
    calls = local.calls["artwork"]
    made, pending = rows[0].artwork_id or "", rows[3].artwork_id or ""
    assert (parse_artwork_id(made) or ("", "", None))[2] is not None  # versioned: cached
    assert parse_artwork_id(pending) == (rows[3].wire_id, pending.split("-")[1], None)
    assert await world.core.artwork_by_id(made) == rows[0].artwork
    assert local.calls["artwork"] == calls  # from the cache
    # Not made yet: "not yet" now (no budget), fetched in the background...
    gate = asyncio.Event()
    local.gates["artwork:img:all#3"] = gate
    with pytest.raises(ArtworkNotReady):
        await world.core.artwork_by_id(pending, budget_s=0.0)
    with pytest.raises(ArtworkNotReady):
        await world.core.artwork_by_id(rows[2].artwork_id or "", budget_s=0.0)
    gate.set()
    await world.artwork.wait_idle(5.0)
    # ...then the row carries a new id; the cover that failed has none any more.
    again = await world.listed("local/all")
    versioned = again[3].artwork_id or ""
    assert versioned != pending and versioned.startswith(pending + "-")
    assert again[2].artwork_id is None
    assert again[0].artwork_id == made  # unchanged image, unchanged id
    thumb = await world.core.artwork_by_id(versioned, budget_s=0.0)
    assert thumb is not None and thumb[:2] == b"\xff\xd8"
    assert await world.core.artwork_by_id(pending, budget_s=0.0) == thumb
    # An id always names one image: another digest or another version answers nothing.
    number, digest, _version = parse_artwork_id(versioned) or ("", "", None)
    assert await world.core.artwork_by_id(f"{number}-{'0' * 12}") is None
    assert await world.core.artwork_by_id(f"{number}-{digest}-{'f' * 8}") is None
    # A track without a cover has no id; garbage ids are unknown.
    plain = sample_track("local", "plain")
    await world.catalog.put_many([plain])
    plain_id = await world.stack.ids.track_id(plain.ref)
    assert await world.core.artwork_by_id(f"{plain_id}-{digest}") is None
    for garbage in ("", "abc", f"{number}-xyz", number, f"0-{digest}"):
        with pytest.raises(UnknownId):
            await world.core.artwork_by_id(garbage)


async def test_thumbnails_that_land_late_refresh_their_list(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(HubCore, "rows_debounce_s", 0.05)
    gate = asyncio.Event()
    world.providers["local"].gates["artwork:img:all#0"] = gate
    rows = await world.listed("local/all", budget_s=0.3)
    assert rows[0].artwork is None and rows[1].artwork is not None
    feed = world.core.subscribe_changes()
    gate.set()
    all_id = await world.node_id("local/all")
    batch = await next_matching(feed, lambda b: all_id in b.playlist_ids)
    assert not batch.hierarchy_changed
    again = await world.listed("local/all")
    assert again[0].artwork is not None and again[0].artwork_id != rows[0].artwork_id


async def test_late_search_results_prefetch_their_thumbnails(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(HubCore, "rows_debounce_s", 0.05)
    yt = world.providers["youtube"]
    world.search.results["daft punk"] = [yt.track("s", 0)]
    await world.core.search("daft punk")
    await world.artwork.wait_idle(5.0)
    before = yt.calls["artwork"]
    gate = asyncio.Event()
    yt.gates["artwork:img:s#1"] = gate
    entry_id = await world.node_id(history_ref("daft punk"))
    feed = world.core.subscribe_changes()
    await world.search.late("daft punk", [yt.track("s", 1)])
    await next_matching(feed, lambda b: entry_id in b.playlist_ids)  # the late results
    # Fetched before the player asks for the list again.
    await eventually(lambda: yt.calls["artwork"] > before, timeout=3.0)
    gate.set()
    await next_matching(feed, lambda b: entry_id in b.playlist_ids)  # its thumbnail landed


async def test_track_loading_is_recorded(world: World) -> None:
    rows = await world.listed("local/all")
    await world.core.track_loading(rows[2].wire_id, peer="192.168.1.246:51234")
    row = await world.stack.db.fetchone("SELECT * FROM engine_events ORDER BY id DESC LIMIT 1")
    assert row is not None and row["method"] == "TrackLoading"
    assert row["peer"] == "192.168.1.246:51234"
    assert json.loads(row["payload_json"]) == {"track_id": rows[2].wire_id, "ref": rows[2].ref}


async def test_the_library_uuid_is_stable_across_restarts(tmp_path: Path) -> None:
    async with running(tmp_path) as first:
        library = await first.core.library_uuid()
        assert re.fullmatch(r"[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}", library)
        assert await first.core.library_uuid() == library
    async with running(tmp_path) as second:
        assert await second.core.library_uuid() == library


async def test_a_configured_uuid_library_id_is_the_library_uuid(tmp_path: Path) -> None:
    configured = "5FE8F859-5B7B-4884-A459-EE28E0A8AFEF"
    config = standard_config(server={"library_id": configured})
    async with running(tmp_path, config=config) as w:
        assert await w.core.library_uuid() == configured.lower()  # Engine's form
    # "engine-link-hub" (the default) is not a UUID: a generated one is kept instead.
    async with running(tmp_path / "other", config=standard_config()) as w:
        library = await w.core.library_uuid()
        assert library != "engine-link-hub" and len(library) == 36


async def test_a_miss_adds_to_wanted_queues_prepare_and_fails_fast(world: World) -> None:
    rows = await world.listed("youtube/pl:1")
    wanted_id = await world.node_id(WANTED_REF)
    feed = world.core.subscribe_changes()
    assert isinstance(feed, ChangeFeed)
    started = time.perf_counter()
    with pytest.raises(TrackUnavailable) as caught:
        await world.core.get_track(rows[0].wire_id, budget_s=2.0)
    assert time.perf_counter() - started < 0.5
    assert caught.value.ref == rows[0].ref
    entry = await world.wanted.get(rows[0].ref)
    assert entry is not None and entry.status == "wanted" and entry.context == "youtube/pl:1"
    assert [t.ref for t in world.chain.enqueued] == [rows[0].ref]
    await next_matching(feed, lambda b: wanted_id in b.playlist_ids)
    # Only Wanted's count changed, which players never see: no tree reload.
    await no_hierarchy_change(feed)
    assert keys(await world.listed(WANTED_REF)) == ["pl:1#0"]
    assert child(await world.tree(), "Wanted").track_count == 1


async def test_a_miss_without_prepare_on_wanted(tmp_path: Path) -> None:
    config = standard_config(resolve={"prepare_on_wanted": False})
    async with running(tmp_path, config=config) as w:
        rows = await w.listed("local/all")
        with pytest.raises(TrackUnavailable):
            await w.core.get_track(rows[0].wire_id)
        assert w.chain.enqueued == []
        assert await w.wanted.get(rows[0].ref) is not None


async def test_the_eager_path(tmp_path: Path) -> None:
    chain = EagerChain()
    async with running(tmp_path, chain=chain) as w:
        rows = await w.listed("beatport/genre:5")
        chain.eager_hits[rows[0].ref] = ("ytdlp", FakeSource(size=777, ext="m4a"))
        info = await w.core.get_track(rows[0].wire_id, budget_s=3.0)
        assert URL_RE.match(info.url) and info.url.endswith(".m4a>") and info.file_size == 777
        assert chain.resolve_calls[0][0] == rows[0].ref
        ref, budget = chain.eager_calls[0]
        assert ref == rows[0].ref and 2.0 < budget <= 3.0 - 0.3
        assert await w.wanted.get(rows[0].ref) is None
        # Eager finds nothing either: Wanted, as usual.
        with pytest.raises(TrackUnavailable):
            await w.core.get_track(rows[1].wire_id)
        assert [t.ref for t in chain.enqueued] == [rows[1].ref]


@pytest.mark.parametrize(
    "source",
    [
        FakeSource(size=250_000_001),
        FakeSource(size=0),
        FakeSource(size=-5),
        FakeSource(size=10, ext="aac"),
    ],
)
async def test_unusable_sources_are_misses(world: World, source: FakeSource) -> None:
    rows = await world.listed("local/all")
    world.chain.hits[rows[0].ref] = ("local", source)
    with pytest.raises(TrackUnavailable):
        await world.core.get_track(rows[0].wire_id)
    assert await world.stack.db.fetchval("SELECT count(*) FROM blobs") == 0


async def test_a_wanted_track_that_resolves_is_marked_resolved(world: World) -> None:
    rows = await world.listed("local/all")
    with pytest.raises(TrackUnavailable):
        await world.core.get_track(rows[0].wire_id)
    wanted_id = await world.node_id(WANTED_REF)
    feed = world.core.subscribe_changes()
    world.chain.hits[rows[0].ref] = ("local", FakeSource())
    await world.core.get_track(rows[0].wire_id)
    entry = await world.wanted.get(rows[0].ref)
    assert entry is not None and entry.status == "resolved"
    await next_matching(feed, lambda b: wanted_id in b.playlist_ids)


async def test_on_prepare_outcome_updates_wanted(world: World) -> None:
    track = sample_track("youtube", "abc")
    await world.wanted.add(track.ref, context=None)
    wanted_id = await world.node_id(WANTED_REF)
    feed = world.core.subscribe_changes()

    def outcome(status: Any, note: str | None = None) -> PrepareOutcome:
        return PrepareOutcome(track.ref, status, "ytdlp", note, 1, None)

    async def status() -> tuple[str, str | None]:
        entry = await world.wanted.get(track.ref)
        assert entry is not None
        return entry.status, entry.note

    await world.core.on_prepare_outcome(track, outcome("retrying", "ytdlp: HTTP 503"))
    assert await status() == ("preparing", "ytdlp: HTTP 503")
    await world.core.on_prepare_outcome(track, outcome("gave_up", "five attempts failed"))
    assert await status() == ("failed", "five attempts failed")
    await world.core.on_prepare_outcome(track, outcome("not_acquirable", "no match"))
    assert await status() == ("failed", "no match")
    await world.core.on_prepare_outcome(track, outcome("resolved"))
    assert await status() == ("resolved", None)
    await next_matching(feed, lambda b: wanted_id in b.playlist_ids)

    await world.core.on_prepare_outcome(track, outcome("bogus", "x"))  # ignored
    assert await status() == ("resolved", None)
    stranger = sample_track("youtube", "never-wanted")
    await world.core.on_prepare_outcome(
        stranger, PrepareOutcome(stranger.ref, "resolved", "x", None, 1, None)
    )
    assert await world.wanted.get(stranger.ref) is None


# --------------------------------------------------------------------------------------
# SearchTracks / GetSearchFilters
# --------------------------------------------------------------------------------------


async def test_search_returns_tagged_rows_and_records_history(world: World) -> None:
    yt, local = world.providers["youtube"], world.providers["local"]
    world.search.results["daft punk"] = [local.track("s", 0), yt.track("s", 1), yt.track("s", 1)]
    rows = await world.core.search("  Daft   Punk ", page_size=10, budget_s=2.0)
    assert [r.title for r in rows] == ["s 0", "s 1"]  # duplicates listed once
    assert [r.comment for r in rows] == [None, "[YT]"]
    assert rows[0].artwork is not None and rows[1].artwork is not None
    call = world.search.calls[0]
    assert call["text"] == "Daft Punk" and call["limit"] == world.config.search.max_results
    assert 0 < call["budget_s"] <= 2.0
    assert await world.catalog.context_of(rows[1].ref) == "search:daft punk"
    history = child(await world.tree(), "Search History")
    assert [(n.title, n.track_count) for n in history.children] == [("Daft Punk", 2)]
    # The edge pages results itself: page_size does not cap a search by default.
    await world.core.search("daft punk", page_size=1)
    assert world.search.calls[1]["limit"] == world.config.search.max_results


async def test_search_takes_engine_filters_and_sorts(world: World) -> None:
    yt = world.providers["youtube"]
    # s#n: title "s n", BPM 120 + n, key (n + 1)A.
    world.search.results["daft punk"] = [yt.track("s", n) for n in range(4)]
    filters = [
        TrackFilter(field="key", values=["13", "15", "13"]),  # Engine key indexes: 2A, 3A
        TrackFilter(field="bpm", values=["121.4", "122"]),
        TrackFilter(field="key", values=["Bbm"]),  # merged with the first key filter: 3A
    ]
    await world.core.search("daft punk", filters=filters, budget_s=2.0)
    assert world.search.calls[0]["filters"] == [
        TrackFilter(field="key", values=["2A", "3A"]),
        TrackFilter(field="bpm", values=["121", "122"]),
    ]
    by_title = await world.core.search(
        "daft punk", sort=[SortSpec(field="title", descending=True)], budget_s=2.0
    )
    assert [r.title for r in by_title] == ["s 3", "s 2", "s 1", "s 0"]
    # DATE_ADDED, what every SC LIVE 4 search asks for, keeps the ranking.
    ranked = await world.core.search("daft punk", sort=[SortSpec(field="date_added")], budget_s=2.0)
    assert [r.title for r in ranked] == ["s 0", "s 1", "s 2", "s 3"]
    # A filter that can match nothing answers at once, without searching.
    searched = len(world.search.calls)
    nothing = [TrackFilter(field="key", values=["24"])]
    assert await world.core.search("daft punk", filters=nothing) == []
    assert len(world.search.calls) == searched


async def test_search_page_size_when_honoured(tmp_path: Path) -> None:
    config = standard_config(search={"honor_page_size": True})
    async with running(tmp_path, config=config) as w:
        yt = w.providers["youtube"]
        w.search.results["daft punk"] = [yt.track("s", 0), yt.track("s", 1)]
        assert len(await w.core.search("daft punk", page_size=1)) == 1
        assert w.search.calls[0]["limit"] == 1
        await w.core.search("daft punk", page_size=1000)  # capped by max_results
        assert w.search.calls[1]["limit"] == w.config.search.max_results


async def test_short_queries_are_not_searched(world: World) -> None:
    for query in ("", "a", "   ", "\x00"):
        assert await world.core.search(query) == []
    assert world.search.calls == []


async def test_search_filters_from_a_cached_search(tmp_path: Path) -> None:
    async with running(tmp_path, config=standard_config(display={"key_format": "openkey"})) as w:
        tracks = [
            sample_track(
                "beatport",
                "1",
                artists=["Bicep", "Hammer"],
                genre="House",
                album="Isles",
                bpm=127.6,
                key_camelot="8A",
            ),
            sample_track(
                "beatport", "2", artists=["bicep"], genre="house", bpm=120.0, key_text="C maj"
            ),
            sample_track("beatport", "3", artists=["Ánimo"], genre="Techno", bpm=None),
        ]
        w.search.results["bicep"] = tracks
        await w.core.search("Bicep")
        options = await w.core.search_filters("BICEP ")
        assert options == SearchFilterOptions(
            genres=["House", "Techno"],
            artists=["Ánimo", "Bicep", "Hammer"],
            albums=["Isles"],
            bpms=["120", "128"],
            keys=["1", "0"],  # Engine's key indexes of 8A and 8B, in Camelot order
        )


async def test_search_filters_without_a_search_are_the_collections(world: World) -> None:
    # As Engine DJ answers an empty query: the columns of the whole collection (here the
    # scripted Local "All tracks": all#n is House or Techno, 120 + n BPM, key (n + 1)A).
    everything = await world.core.search_filters(None, budget_s=5.0)
    assert everything == SearchFilterOptions(
        genres=["House", "Techno"],
        artists=["Artist 0", "Artist 1", "Artist 2"],
        albums=[],
        bpms=["120", "121", "122", "123"],
        keys=["11", "13", "15", "17"],  # 1A, 2A, 3A, 4A as Engine key indexes
    )
    assert await world.core.search_filters("", budget_s=5.0) == everything
    assert await world.core.search_filters("k", budget_s=5.0) == everything  # too short


async def test_search_filters_for_a_query_not_searched_yet(world: World) -> None:
    index = world.stack.index
    await index.upsert(
        "local",
        [
            sample_track(
                "local",
                "1",
                artists=["Kerri Chandler"],
                genre="Deep House",
                bpm=122.5,  # Engine shows (and filters by) 123
                key_camelot="5A",
                album="Rain",
            ),
            sample_track(
                "local", "2", artists=["Ben UFO"], genre="Techno", bpm=130.4, key_camelot="1B"
            ),
        ],
    )
    await index.upsert(
        "spotify",
        [sample_track("spotify", "9", artists=["Kerri Chandler"], genre="House", key_camelot="8B")],
    )
    # The indexes' matches for it, in Engine's values.
    narrowed = await world.core.search_filters("kerri")
    assert narrowed == SearchFilterOptions(
        genres=["Deep House", "House"],
        artists=["Kerri Chandler"],
        albums=["Rain"],
        bpms=["123"],
        keys=["19", "0"],  # 5A, 8B
    )
    assert await world.core.search_filters("nothing like it") == SearchFilterOptions()


# --------------------------------------------------------------------------------------
# Change feed
# --------------------------------------------------------------------------------------


async def test_a_new_search_is_a_hierarchy_change(world: World) -> None:
    feed = world.core.subscribe_changes()
    world.search.results["bicep"] = [world.providers["local"].track("b", 0)]
    await world.core.search("bicep")
    await next_matching(feed, lambda b: b.hierarchy_changed)
    assert [n.title for n in child(await world.tree(), "Search History").children] == ["bicep"]


async def test_late_search_results_are_announced(world: World) -> None:
    yt = world.providers["youtube"]
    world.search.results["daft punk"] = [yt.track("s", 0)]
    await world.core.search("daft punk")
    await world.tree()  # Engine has seen the history entry
    entry_id = await world.node_id(history_ref("daft punk"))
    feed = world.core.subscribe_changes()
    await world.search.late("daft punk", [yt.track("s", 1)])
    batch = await next_matching(feed, lambda b: bool(b.playlist_ids))
    assert batch.playlist_ids == (entry_id,)
    await no_hierarchy_change(feed)  # only its track count changed
    assert keys(await world.core.list_tracks(entry_id)) == ["s#0", "s#1"]


async def test_provider_change_notifications(world: World, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(ProviderRegistry, "notify_coalesce_s", 0.01)
    monkeypatch.setattr(ProviderTrees, "change_debounce_s", 0.01)
    local = world.providers["local"]
    known = {
        await world.node_id(ref)
        for ref in ("local/all", "local/dir:music", "local/dir:music/house")
    }
    feed = world.core.subscribe_changes()
    local.roots.append(playlist("local", "new", "New Folder", 1))
    local.sizes["new"] = 1
    notify = local.ctx.notify_changed
    assert notify is not None
    notify()  # what a provider calls after a rescan
    batch = await next_matching(feed, lambda b: bool(b.playlist_ids))
    assert set(batch.playlist_ids) == {*known, "0"}  # "0": Engine's collection view
    await next_matching(feed, lambda b: b.hierarchy_changed)
    assert [n.title for n in child(await world.tree(), "Local").children] == [
        "All tracks",
        "Music",
        "New Folder",
    ]


async def test_stop_ends_every_feed(tmp_path: Path) -> None:
    async with running(tmp_path) as w:
        feed = w.core.subscribe_changes()
        await w.core.stop()
        with pytest.raises(StopAsyncIteration):
            await asyncio.wait_for(anext(feed), 1.0)
        late = w.core.subscribe_changes()
        with pytest.raises(StopAsyncIteration):
            await asyncio.wait_for(anext(late), 1.0)
        await w.core.stop()  # idempotent


# --------------------------------------------------------------------------------------
# Health, Engine events, periodic jobs
# --------------------------------------------------------------------------------------


async def test_health_shape(tmp_path: Path) -> None:
    providers: dict[str, Any] = dict(standard_providers())
    providers["off"] = scripted("off", "Off")
    config = standard_config(providers={"off": {"enabled": False}})
    async with running(tmp_path, providers, config=config) as w:
        await w.wanted.add("youtube:x", context=None)
        status = await w.core.health()
        assert set(status) == {
            "version",
            "library",
            "providers",
            "resolvers",
            "counts",
            "tree",
            "background",
        }
        assert status["library"] == {"id": "engine-link-hub", "title": "Hub"}
        assert status["providers"]["youtube"] == {
            "title": "YouTube",
            "status": "ok",
            "reason": None,
        }
        assert status["providers"]["off"] == {
            "title": "off",
            "status": "down",
            "reason": "disabled",
        }
        assert status["resolvers"] == {
            "ids": ["local", "cache"],
            "stats": {"resolvers": ["local", "cache"], "queue_depth": 0},
        }
        assert status["counts"] == {"wanted": 1, "history": 0, "downloads": 0}
        assert set(status["tree"]) == {"local", "youtube", "spotify", "beatport"}
        assert status["tree"]["local"]["nodes"] == 3
        assert isinstance(status["background"], int)
        json.dumps(status)  # JSON-able


async def test_record_engine_event(world: World, monkeypatch: pytest.MonkeyPatch) -> None:
    await world.core.record_engine_event(
        peer="ipv4:192.168.1.20:5555",
        method="/enginelibrary.v1.EngineLibraryService/PutEvents",
        payload=b"\x0a\x03abc",
        decoded={"events": [{"raw": b"\x01"}], "n": 1},
    )
    await world.core.record_engine_event(
        peer=None, method="/x.Y/Unknown\ud800", payload=b"", decoded=None
    )
    rows = await world.stack.db.fetchall("SELECT * FROM engine_events ORDER BY id")
    assert [(r["peer"], r["method"], r["payload"]) for r in rows] == [
        (
            "ipv4:192.168.1.20:5555",
            "/enginelibrary.v1.EngineLibraryService/PutEvents",
            b"\x0a\x03abc",
        ),
        (None, "/x.Y/Unknown\ufffd", b""),
    ]
    assert json.loads(rows[0]["payload_json"]) == {"events": [{"raw": "b'\\x01'"}], "n": 1}
    assert rows[1]["payload_json"] is None

    async def broken(*_args: Any, **_kw: Any) -> Any:
        raise RuntimeError("disk full")

    monkeypatch.setattr(world.stack.db, "execute", broken)
    await world.core.record_engine_event(
        peer="p", method="m", payload=b"x", decoded=None
    )  # no raise


async def test_engine_events_are_pruned(world: World, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(HubCore, "keep_engine_events", 3)
    for n in range(5):
        await world.core.record_engine_event(peer=None, method=f"m{n}", payload=b"", decoded=None)
    await world.core._maintenance()
    rows = await world.stack.db.fetchall("SELECT method FROM engine_events ORDER BY id")
    assert [r["method"] for r in rows] == ["m2", "m3", "m4"]


async def test_prepare_retries_are_requeued_from_the_start(world: World) -> None:
    await eventually(lambda: world.chain.requeues >= 1)


# --------------------------------------------------------------------------------------
# The core's own filter rules
# --------------------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("filters", "expected"),
    [
        ([], True),
        ([TrackFilter(field="genre", values=["house", "techno"])], True),
        ([TrackFilter(field="genre", values=["techno"])], False),
        ([TrackFilter(field="artist", values=["BICEP"])], True),
        ([TrackFilter(field="album", values=["Isles"])], True),
        ([TrackFilter(field="bpm", values=["128"])], True),
        ([TrackFilter(field="bpm", values=["127", "x"])], False),
        ([TrackFilter(field="key", values=["A minor"])], True),
        ([TrackFilter(field="key", values=["9A"])], False),
        (
            [
                TrackFilter(field="genre", values=["House"]),
                TrackFilter(field="bpm", values=["120"]),
            ],
            False,
        ),
    ],
)
def test_matches_filters(filters: list[TrackFilter], expected: bool) -> None:
    track = sample_track(
        "local",
        "1",
        artists=["Bicep"],
        genre="House",
        album="Isles",
        bpm=127.6,
        key_camelot="8A",
        artwork=ArtworkRef(provider="local", key="1"),
    )
    assert matches_filters(track, filters) is expected


# --------------------------------------------------------------------------------------
# Player-facing timing: deadlines, late lists, settled history, filters
# --------------------------------------------------------------------------------------


async def test_a_list_answered_empty_is_announced_when_it_lands(world: World) -> None:
    bp = world.providers["beatport"]
    gate = asyncio.Event()
    bp.gates["browse:genre:5"] = gate
    list_id = await world.node_id("beatport/genre:5")
    feed = world.core.subscribe_changes()
    started = time.perf_counter()
    assert await world.core.list_tracks(list_id, budget_s=0.3) == []  # still fetching
    assert time.perf_counter() - started < 1.0
    gate.set()
    batch = await next_matching(feed, lambda b: bool(b.playlist_ids))
    assert batch.playlist_ids == (list_id,)  # the player refetches it if it is on screen
    assert len(await world.core.list_tracks(list_id, budget_s=0.3)) == 10
    await no_hierarchy_change(feed)


async def test_the_core_deadlines_bound_the_callers_budget(tmp_path: Path) -> None:
    config = standard_config(browse={"deadline_ms": 300}, search={"deadline_ms": 300})
    async with running(tmp_path, config=config) as w:
        w.providers["beatport"].gates["browse:genre:5"] = asyncio.Event()  # never answers
        list_id = await w.node_id("beatport/genre:5")
        started = time.perf_counter()
        assert await w.core.list_tracks(list_id, budget_s=4.0) == []
        assert time.perf_counter() - started < 1.0  # browse.deadline_ms, not the 4 s
        await w.core.search("daft punk", budget_s=4.0)
        (call,) = w.search.calls
        assert call["budget_s"] <= 0.3
        await w.core.search("daft punk", budget_s=0.1)  # a shorter budget still wins
        assert w.search.calls[-1]["budget_s"] <= 0.1


async def test_search_filters_never_fail(
    world: World, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    def broken(tracks: Any) -> Any:
        raise RuntimeError("bug")

    monkeypatch.setattr(world.core, "_facets_from_tracks", broken)
    with caplog.at_level(logging.ERROR):
        options = await world.core.search_filters(None, budget_s=1.0)
    assert options == SearchFilterOptions()
    assert "browse columns" in caplog.text


async def test_loading_or_opening_a_result_settles_the_search(world: World) -> None:
    flushed: list[str] = []

    async def flush_history() -> None:
        flushed.append("flush")

    world.search.flush_history = flush_history
    rows = await world.listed("local/all")
    await world.core.track_loading(rows[0].wire_id, peer="10.0.0.9")
    world.chain.hits[rows[0].ref] = ("local", FakeSource())
    await world.core.get_track(rows[0].wire_id, budget_s=2.0)
    assert flushed == ["flush", "flush"]


async def test_settled_search_history_reshapes_the_tree_once(tmp_path: Path) -> None:
    config = standard_config(search={"history_settle_ms": 200, "remote_debounce_ms": 0})
    async with running(tmp_path, config=config, real_search=True) as w:
        await w.tree()
        feed = w.core.subscribe_changes()
        for typed in ("da", "daf", "daft"):  # one search per keystroke
            await w.core.search(typed, budget_s=1.0)
        await no_hierarchy_change(feed, within=0.15)  # still typing: no tree reload
        await next_matching(feed, lambda b: b.hierarchy_changed)  # settled: one entry
        await no_hierarchy_change(feed, within=0.5)
        history = child(await w.tree(), "Search History")
        assert [n.title for n in history.children] == ["daft"]
