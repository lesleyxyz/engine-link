"""Library tree (hub/core/tree.py): hub refs, provider order, materialized subtrees built
through the real registry (depth, node and concurrency limits, splitting large playlists),
persistence, failure handling, rebuild scheduling, and the assembled GetLibrary answer.

Real Database, Cache, TrackIndex, BackgroundTasks, IdRegistry and ProviderRegistry on
tmp_path, with scripted providers injected through the registry's ``factories``. The
helpers here (``ScriptedProvider``, ``open_stack``) are shared with ``test_service.py``.
"""

from __future__ import annotations

import asyncio
import contextlib
import functools
import io
import logging
import time
from collections import Counter
from collections.abc import AsyncIterator, Callable, Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, ClassVar

import httpx
import pytest
from PIL import Image

from hub.config import HubConfig
from hub.core.background import BackgroundTasks
from hub.core.cache import Cache
from hub.core.history import SearchHistory
from hub.core.ids import IdRegistry
from hub.core.index import TrackIndex
from hub.core.models import (
    ArtworkRef,
    Capability,
    Node,
    NodePage,
    PageRequest,
    SearchPage,
    SearchQuery,
    Track,
    TreeNode,
)
from hub.core.registry import ProviderRegistry
from hub.core.runner import ThreadRunner
from hub.core.tree import (
    SEARCH_HISTORY_REF,
    SEARCH_HISTORY_TITLE,
    TREE_NAMESPACE,
    WANTED_REF,
    WANTED_TITLE,
    HubRef,
    ProviderTrees,
    Subtree,
    SubtreeNode,
    assemble_tree,
    history_ref,
    order_providers,
    parse_hub_ref,
    part_ref,
    provider_folder_ref,
)
from hub.providers.base import BaseProvider, NotFound, Provider, ProviderUnavailable
from hub.storage.db import Database
from hub.storage.secrets import SecretsStore
from tests.fakes import FakeClock

LOG = logging.getLogger("test.tree")


# --------------------------------------------------------------------------------------
# Shared helpers: scripted providers and a real storage stack
# --------------------------------------------------------------------------------------


def png_bytes(
    color: tuple[int, int, int] = (200, 30, 30), size: tuple[int, int] = (64, 48)
) -> bytes:
    buf = io.BytesIO()
    Image.new("RGB", size, color).save(buf, format="PNG")
    return buf.getvalue()


def folder(pid: str, key: str, title: str | None = None, **kw: Any) -> Node:
    return Node(provider=pid, key=key, title=title or key, kind="folder", has_children=True, **kw)


def playlist(pid: str, key: str, title: str | None = None, count: int | None = None) -> Node:
    return Node(provider=pid, key=key, title=title or key, kind="playlist", track_count=count)


class ScriptedProvider(BaseProvider):
    """A provider whose tree is data: ``roots``, ``children[folder key]`` and
    ``sizes[node key]`` (tracks a node holds; its tracks are generated); searches answer
    from ``results[normalized query]`` (with the SEARCH capability). Any op can be held by
    ``gates[name]`` or fail with ``fail[name]``; names are ``roots``, ``browse``,
    ``browse:<key>``, ``artwork``, ``artwork:<key>`` and ``search``."""

    id: ClassVar[str] = "scripted"
    title: ClassVar[str] = "Scripted"
    tag: ClassVar[str | None] = None
    capabilities: ClassVar[frozenset[Capability]] = frozenset(
        {Capability.BROWSE, Capability.ARTWORK}
    )

    def __init__(
        self,
        roots: list[Node] | None = None,
        children: Mapping[str, list[Node]] | None = None,
        sizes: Mapping[str, int] | None = None,
    ) -> None:
        super().__init__()
        self.roots: list[Node] = list(roots or [])
        self.children: dict[str, list[Node]] = dict(children or {})
        self.sizes: dict[str, int] = dict(sizes or {})
        self.calls: Counter[str] = Counter()
        self.browsed: list[tuple[str, int, int]] = []
        self.gates: dict[str, asyncio.Event] = {}
        self.fail: dict[str, BaseException] = {}
        self.images: dict[str, bytes | None] = {}
        self.results: dict[str, list[Track]] = {}
        self.active = 0
        self.max_active = 0

    async def _hold(self, *names: str) -> None:
        for name in names:
            gate = self.gates.get(name)
            if gate is not None:
                await gate.wait()
        for name in names:
            error = self.fail.get(name)
            if error is not None:
                raise error

    def track(self, node_key: str, index: int) -> Track:
        key = f"{node_key}#{index}"
        return Track(
            provider=self.id,
            key=key,
            title=f"{node_key} {index}",
            artists=[f"Artist {index % 3}"],
            genre="House" if index % 2 == 0 else "Techno",
            bpm=120.0 + index,
            key_camelot=f"{index % 12 + 1}A",
            duration_ms=180_000 + index * 1000,
            artwork=ArtworkRef(provider=self.id, key=f"img:{key}"),
        )

    async def browse_roots(self) -> list[Node]:
        self.calls["roots"] += 1
        await self._hold("roots")
        return list(self.roots)

    async def search(self, q: SearchQuery) -> SearchPage:
        self.calls["search"] += 1
        await self._hold("search")
        return SearchPage(tracks=list(self.results.get(q.normalized, []))[: q.limit])

    async def browse(self, node_key: str, page: PageRequest) -> NodePage:
        self.calls["browse"] += 1
        self.browsed.append((node_key, page.offset, page.limit))
        self.active += 1
        self.max_active = max(self.max_active, self.active)
        try:
            await self._hold("browse", f"browse:{node_key}")
            if node_key not in self.sizes and node_key not in self.children:
                raise NotFound(node_key)
            total = self.sizes.get(node_key, 0)
            start = max(0, page.offset)
            end = min(total, start + max(0, page.limit))
            return NodePage(
                nodes=list(self.children.get(node_key, [])),
                tracks=[self.track(node_key, i) for i in range(start, end)],
                total_tracks=total,
                next_offset=end if end < total else None,
            )
        finally:
            self.active -= 1

    async def artwork(self, ref: ArtworkRef) -> bytes | None:
        self.calls["artwork"] += 1
        await self._hold("artwork", f"artwork:{ref.key}")
        if ref.key in self.images:
            return self.images[ref.key]
        return png_bytes()


def scripted(
    pid: str,
    title: str | None = None,
    tag: str | None = None,
    *,
    capabilities: frozenset[Capability] | None = None,
    **kw: Any,
) -> ScriptedProvider:
    """A ScriptedProvider instance whose class carries ``pid``, ``title`` and ``tag``."""
    attrs: dict[str, Any] = {"id": pid, "title": title or pid.capitalize(), "tag": tag}
    if capabilities is not None:
        attrs["capabilities"] = capabilities
    cls = type(f"Scripted_{pid}", (ScriptedProvider,), attrs)
    provider: ScriptedProvider = cls(**kw)
    return provider


# These tests (and test_service.py) exercise list caps and splitting with explicit limits:
# the 500-track lists the hub used before the edge paged lists itself. The hub's own
# defaults (a 5000-track cap, no parts) have a test of their own.
SPLITTING_BROWSE = {"max_tracks_per_list": 500, "split_large_playlists": True}


def make_config(**sections: Any) -> HubConfig:
    browse = {**SPLITTING_BROWSE, **sections.pop("browse", {})}
    return HubConfig.model_validate({"browse": browse, **sections})


def _same(provider: Any) -> Any:
    return provider


@dataclass
class Stack:
    tmp_path: Path
    clock: FakeClock
    db: Database
    bg: BackgroundTasks
    cache: Cache
    index: TrackIndex
    secrets: SecretsStore
    runner: ThreadRunner
    ids: IdRegistry
    clients: list[httpx.AsyncClient] = field(default_factory=list)
    registries: list[ProviderRegistry] = field(default_factory=list)

    def http_factory(self) -> httpx.AsyncClient:
        client = httpx.AsyncClient()
        self.clients.append(client)
        return client

    async def registry(
        self,
        providers: Mapping[str, Any],
        config: HubConfig,
        *,
        start: bool = True,
        **kw: Any,
    ) -> ProviderRegistry:
        """``providers`` maps ids to provider instances or to classes (factories)."""
        factories: dict[str, Callable[[], Provider]] = {}
        for pid, item in providers.items():
            if isinstance(item, BaseProvider):
                factories[pid] = functools.partial(_same, item)
            else:
                factories[pid] = item
        reg = ProviderRegistry(
            config=config,
            cache=self.cache,
            index=self.index,
            secrets=self.secrets,
            http_factory=self.http_factory,
            runner=self.runner,
            clock=self.clock,
            background=self.bg,
            log=LOG,
            data_dir=self.tmp_path / "data",
            factories=factories,
            **kw,
        )
        self.registries.append(reg)
        if start:
            await reg.start()
        return reg


@contextlib.asynccontextmanager
async def open_stack(tmp_path: Path, clock: FakeClock | None = None) -> AsyncIterator[Stack]:
    """Database, cache, index, ids and background work on ``tmp_path/hub.sqlite3``.
    Opening it twice on the same path is a hub restart."""
    db = Database(tmp_path / "hub.sqlite3")
    await db.open()
    bg = BackgroundTasks(LOG)
    runner = ThreadRunner(max_workers=4)
    clock = clock or FakeClock()
    ids = IdRegistry(db, clock)
    await ids.load()
    stack = Stack(
        tmp_path=tmp_path,
        clock=clock,
        db=db,
        bg=bg,
        cache=Cache(db, clock, bg, memory_items=256, stale_grace_s=100_000),
        index=TrackIndex(db, clock),
        secrets=SecretsStore(tmp_path / "secrets", use_keyring=False),
        runner=runner,
        ids=ids,
    )
    try:
        yield stack
    finally:
        for reg in stack.registries:
            await reg.stop()
        await bg.close(timeout=2.0)
        for client in stack.clients:
            await client.aclose()
        runner.shutdown()
        await db.close()


async def eventually(predicate: Callable[[], bool], timeout: float = 5.0) -> None:
    deadline = time.monotonic() + timeout
    while not predicate():
        if time.monotonic() > deadline:
            raise AssertionError("condition not met in time")
        await asyncio.sleep(0.005)


def shape(nodes: list[SubtreeNode] | list[TreeNode]) -> list[Any]:
    """``[(title, count, [children...]), ...]`` for compact assertions."""
    out: list[Any] = []
    for node in nodes:
        entry: tuple[Any, ...] = (node.title, node.track_count)
        if node.children:
            entry = (*entry, shape(node.children))  # type: ignore[arg-type]
        out.append(entry)
    return out


# --------------------------------------------------------------------------------------
# Fixtures
# --------------------------------------------------------------------------------------


@pytest.fixture
async def stack(tmp_path: Path) -> AsyncIterator[Stack]:
    async with open_stack(tmp_path) as s:
        yield s


@pytest.fixture
def fast_tree(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(ProviderTrees, "change_debounce_s", 0.01)
    monkeypatch.setattr(ProviderTrees, "followup_delay_s", 0.01)
    monkeypatch.setattr(ProviderTrees, "retry_base_s", 60.0)


def trees_for(
    stack: Stack,
    registry: ProviderRegistry,
    config: HubConfig,
    on_change: Callable[[str], None] | None = None,
) -> ProviderTrees:
    return ProviderTrees(
        config=config,
        registry=registry,
        cache=stack.cache,
        background=stack.bg,
        clock=stack.clock,
        log=LOG,
        on_change=on_change,
    )


async def built(trees: ProviderTrees, *pids: str) -> None:
    for pid in pids:
        trees.request_rebuild(pid)
    await trees.wait_idle(5.0)


# --------------------------------------------------------------------------------------
# Hub refs and order
# --------------------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("ref", "expected"),
    [
        ("hub/search-history", HubRef("history")),
        ("hub/wanted", HubRef("wanted")),
        ("hub/search-history/daft punk", HubRef("history_entry", query_norm="daft punk")),
        ("hub/search-history/a/b", HubRef("history_entry", query_norm="a/b")),
        ("hub/provider/local", HubRef("provider", provider="local")),
        ("hub/part/2/spotify/liked", HubRef("part", provider="spotify", key="liked", part=2)),
        (
            "hub/part/13/local/dir:a/b",
            HubRef("part", provider="local", key="dir:a/b", part=13),
        ),
        ("hub/part/1/local/", HubRef("part", provider="local", key="", part=1)),
        ("hub/search-history/", None),
        ("hub/provider/", None),
        ("hub/provider/Bad", None),
        ("hub/provider/hub", None),
        ("hub/part/0/local/x", None),
        ("hub/part/01/local/x", None),
        ("hub/part/-1/local/x", None),
        ("hub/part/x/local/x", None),
        ("hub/part/²/local/x", None),
        ("hub/part/1234567/local/x", None),
        ("hub/part/1/local", None),
        ("hub/part/1/BAD/x", None),
        ("hub/other", None),
        ("local/dir:x", None),
        ("", None),
    ],
)
def test_parse_hub_ref(ref: str, expected: HubRef | None) -> None:
    assert parse_hub_ref(ref) == expected


def test_ref_builders_round_trip() -> None:
    assert parse_hub_ref(history_ref("q")) == HubRef("history_entry", query_norm="q")
    assert parse_hub_ref(provider_folder_ref("youtube")) == HubRef("provider", provider="youtube")
    assert parse_hub_ref(part_ref(3, "beatport", "genre:5")) == HubRef(
        "part", provider="beatport", key="genre:5", part=3
    )
    assert parse_hub_ref(SEARCH_HISTORY_REF) == HubRef("history")
    assert parse_hub_ref(WANTED_REF) == HubRef("wanted")


def test_order_providers() -> None:
    preferred = ["local", "youtube", "spotify", "beatport"]
    assert order_providers(["zeta", "beatport", "alpha", "local"], preferred) == [
        "local",
        "beatport",
        "alpha",
        "zeta",
    ]
    assert order_providers(["b", "a", "b"], []) == ["a", "b"]
    assert order_providers([], preferred) == []


# --------------------------------------------------------------------------------------
# Building
# --------------------------------------------------------------------------------------


async def test_build_walks_folders_breadth_first(stack: Stack) -> None:
    pid = "local"
    provider = scripted(
        pid,
        "Local",
        roots=[playlist(pid, "all", "All tracks", 3), folder(pid, "dir:a", "A")],
        children={
            "dir:a": [folder(pid, "dir:a/b", "B"), playlist(pid, "list", "List", 2)],
            "dir:a/b": [playlist(pid, "deep", "Deep", 1)],
        },
        sizes={"all": 3, "dir:a": 0, "dir:a/b": 0, "list": 2, "deep": 1},
    )
    config = make_config()
    reg = await stack.registry({pid: provider}, config)
    changes: list[str] = []
    trees = trees_for(stack, reg, config, on_change=changes.append)
    await built(trees, pid)
    subtree = trees.subtree(pid)
    assert subtree is not None
    assert shape(subtree.nodes) == [
        ("All tracks", 3),
        ("A", None, [("B", None, [("Deep", 1)]), ("List", 2)]),
    ]
    assert [n.ref for n in subtree.nodes] == ["local/all", "local/dir:a"]
    assert subtree.title == "Local" and subtree.node_count == 5 and subtree.complete
    assert subtree.built_at == stack.clock.time()
    # Folders are browsed with the page GetTracks uses; playlists are not browsed at all.
    assert sorted(provider.browsed) == [("dir:a", 0, 500), ("dir:a/b", 0, 500)]
    assert changes == [pid]
    assert trees.node_refs(pid) == [
        "local/all",
        "local/dir:a",
        "local/dir:a/b",
        "local/deep",
        "local/list",
    ]
    info = trees.info()
    assert info[pid]["nodes"] == 5 and info[pid]["built_at"].startswith("2027-")


async def test_build_respects_max_depth(stack: Stack) -> None:
    pid = "deep"
    chain = {f"f{n}": [folder(pid, f"f{n + 1}")] for n in range(1, 8)}
    provider = scripted(pid, roots=[folder(pid, "f1")], children=chain)
    config = make_config(browse={"max_tree_depth": 3})
    reg = await stack.registry({pid: provider}, config)
    trees = trees_for(stack, reg, config)
    await built(trees, pid)
    subtree = trees.subtree(pid)
    assert subtree is not None
    assert shape(subtree.nodes) == [("f1", None, [("f2", None, [("f3", None)])])]
    assert sorted(key for key, _, _ in provider.browsed) == ["f1", "f2"]


async def test_build_respects_the_node_budget(stack: Stack) -> None:
    pid = "wide"
    roots = [folder(pid, f"r{n}") for n in range(3)]
    children = {f"r{n}": [playlist(pid, f"r{n}c{m}") for m in range(3)] for n in range(3)}
    provider = scripted(pid, roots=roots, children=children)
    config = make_config(browse={"max_tree_nodes_per_provider": 5})
    reg = await stack.registry({pid: provider}, config)
    trees = trees_for(stack, reg, config)
    await built(trees, pid)
    subtree = trees.subtree(pid)
    assert subtree is not None
    assert subtree.node_count == 5 and not subtree.complete
    # Breadth first: every root, then children until the budget runs out.
    assert shape(subtree.nodes) == [
        ("r0", None, [("r0c0", None), ("r0c1", None)]),
        ("r1", None),
        ("r2", None),
    ]


async def test_at_most_four_browse_calls_at_once(stack: Stack) -> None:
    pid = "busy"
    kids = [folder(pid, f"k{n}") for n in range(10)]
    provider = scripted(
        pid,
        roots=[folder(pid, "root")],
        children={"root": kids, **{f"k{n}": [] for n in range(10)}},
    )
    gate = asyncio.Event()
    for n in range(10):
        provider.gates[f"browse:k{n}"] = gate
    config = make_config()
    reg = await stack.registry({pid: provider}, config)
    trees = trees_for(stack, reg, config)
    trees.request_rebuild(pid)
    await eventually(lambda: provider.active == 4)
    await asyncio.sleep(0.05)
    assert provider.max_active == 4
    gate.set()
    await trees.wait_idle(5.0)
    assert provider.max_active == 4
    assert provider.calls["browse"] == 11


async def test_foreign_duplicate_and_unstorable_nodes_are_ignored(
    stack: Stack, caplog: pytest.LogCaptureFixture
) -> None:
    pid = "odd"
    provider = scripted(
        pid,
        roots=[
            playlist(pid, "a"),
            playlist("other", "x"),
            playlist(pid, "a", "A again"),
            playlist(pid, "bad\ud800"),
            folder(pid, "f"),
        ],
        children={"f": [playlist(pid, "a"), playlist(pid, "b")]},
    )
    config = make_config()
    reg = await stack.registry({pid: provider}, config)
    trees = trees_for(stack, reg, config)
    with caplog.at_level(logging.WARNING, logger=LOG.name):
        await built(trees, pid)
    subtree = trees.subtree(pid)
    assert subtree is not None
    assert shape(subtree.nodes) == [("a", None), ("f", None, [("b", None)])]
    assert "another provider" in caplog.text


async def test_titles_are_sanitized(stack: Stack) -> None:
    pid = "t"
    provider = scripted(
        pid, roots=[playlist(pid, "k1", "Bad\x00 title\ud800"), playlist(pid, "k2", " ")]
    )
    config = make_config()
    reg = await stack.registry({pid: provider}, config)
    trees = trees_for(stack, reg, config)
    await built(trees, pid)
    subtree = trees.subtree(pid)
    assert subtree is not None
    assert [n.title for n in subtree.nodes] == ["Bad title�", "k2"]


# --------------------------------------------------------------------------------------
# Splitting large playlists
# --------------------------------------------------------------------------------------


async def test_large_playlists_become_folders_of_parts(stack: Stack) -> None:
    pid = "spotify"
    provider = scripted(
        pid,
        roots=[
            playlist(pid, "liked", "Liked Songs", 1200),
            playlist(pid, "small", "Small", 500),
            playlist(pid, "unknown", "Unknown"),
        ],
    )
    config = make_config()
    reg = await stack.registry({pid: provider}, config)
    trees = trees_for(stack, reg, config)
    await built(trees, pid)
    subtree = trees.subtree(pid)
    assert subtree is not None
    assert shape(subtree.nodes) == [
        (
            "Liked Songs",
            500,
            [("Liked Songs (1/3)", 500), ("Liked Songs (2/3)", 500), ("Liked Songs (3/3)", 200)],
        ),
        ("Small", 500),
        ("Unknown", None),
    ]
    parts = [n.ref for n in subtree.nodes[0].children]
    assert parts == [part_ref(n, pid, "liked") for n in (1, 2, 3)]
    assert parse_hub_ref(parts[1]) == HubRef("part", provider=pid, key="liked", part=2)


async def test_the_defaults_cap_lists_at_5000_and_never_split(stack: Stack) -> None:
    pid = "spotify"
    provider = scripted(
        pid,
        roots=[
            playlist(pid, "liked", "Liked Songs", 12_000),
            playlist(pid, "small", "Small", 1200),
            folder(pid, "dir", "Folder"),
        ],
        sizes={"dir": 7000},
    )
    config = HubConfig()  # the edge pages lists itself: no parts, a large safety cap
    assert config.browse.max_tracks_per_list == 5000
    assert not config.browse.split_large_playlists
    reg = await stack.registry({pid: provider}, config)
    trees = trees_for(stack, reg, config)
    await built(trees, pid)
    subtree = trees.subtree(pid)
    assert subtree is not None
    assert shape(subtree.nodes) == [("Liked Songs", 5000), ("Small", 1200), ("Folder", 5000)]
    assert provider.browsed == [("dir", 0, 5000)]  # the page GetTracks asks for


async def test_splitting_can_be_turned_off(stack: Stack) -> None:
    pid = "spotify"
    provider = scripted(pid, roots=[playlist(pid, "liked", "Liked Songs", 1200)])
    config = make_config(browse={"split_large_playlists": False})
    reg = await stack.registry({pid: provider}, config)
    trees = trees_for(stack, reg, config)
    await built(trees, pid)
    subtree = trees.subtree(pid)
    assert subtree is not None
    assert shape(subtree.nodes) == [("Liked Songs", 500)]  # capped at one list


async def test_a_big_folder_keeps_its_children_then_its_parts(stack: Stack) -> None:
    pid = "local"
    provider = scripted(
        pid,
        roots=[Node(provider=pid, key="dir:x", title="X", kind="folder", has_children=True)],
        children={"dir:x": [playlist(pid, "sub", "Sub", 3)]},
        sizes={"dir:x": 7, "sub": 3},
    )
    config = make_config(browse={"max_tracks_per_list": 3})
    reg = await stack.registry({pid: provider}, config)
    trees = trees_for(stack, reg, config)
    await built(trees, pid)
    subtree = trees.subtree(pid)
    assert subtree is not None
    # The folder's own count comes from its listing (total_tracks) when the node had none.
    assert shape(subtree.nodes) == [
        ("X", 3, [("Sub", 3), ("X (1/3)", 3), ("X (2/3)", 3), ("X (3/3)", 1)]),
    ]


async def test_parts_count_against_the_node_budget(stack: Stack) -> None:
    pid = "spotify"
    provider = scripted(pid, roots=[playlist(pid, "huge", "Huge", 10_000)])
    config = make_config(browse={"max_tracks_per_list": 100, "max_tree_nodes_per_provider": 4})
    reg = await stack.registry({pid: provider}, config)
    trees = trees_for(stack, reg, config)
    await built(trees, pid)
    subtree = trees.subtree(pid)
    assert subtree is not None
    assert subtree.node_count == 4 and not subtree.complete
    assert [n.title for n in subtree.nodes[0].children] == [
        "Huge (1/100)",
        "Huge (2/100)",
        "Huge (3/100)",
    ]


# --------------------------------------------------------------------------------------
# Persistence and failures
# --------------------------------------------------------------------------------------


async def test_subtrees_are_persisted_and_loaded(stack: Stack) -> None:
    pid = "beatport"
    provider = scripted(
        pid,
        "Beatport",
        "BP",
        roots=[folder(pid, "genres", "Genres")],
        children={"genres": [playlist(pid, "genre:5", "House", 100)]},
    )
    config = make_config()
    reg = await stack.registry({pid: provider}, config)
    trees = trees_for(stack, reg, config)
    await built(trees, pid)
    original = trees.subtree(pid)
    assert original is not None and original.tag == "BP"
    entry = await stack.cache.get_entry(TREE_NAMESPACE, pid)
    assert entry is not None and entry.value["provider"] == pid

    again = trees_for(stack, reg, config)
    assert again.subtree(pid) is None
    await again.load()
    assert again.subtree(pid) == original


async def test_unreadable_persisted_trees_are_skipped(stack: Stack) -> None:
    await stack.cache.set(
        TREE_NAMESPACE,
        "good",
        Subtree(provider="good", title="G", built_at=1.0).model_dump(),
        ttl_s=100,
    )
    await stack.cache.set(
        TREE_NAMESPACE, "broken", {"provider": "broken", "nodes": "nope"}, ttl_s=100
    )
    await stack.cache.set(
        TREE_NAMESPACE,
        "mismatch",
        Subtree(provider="other", title="O", built_at=1.0).model_dump(),
        ttl_s=100,
    )
    await stack.cache.set(TREE_NAMESPACE, "Not-A-Pid", {"x": 1}, ttl_s=100)
    config = make_config()
    reg = await stack.registry({}, config)
    trees = trees_for(stack, reg, config)
    await trees.load()
    assert trees.subtree("good") is not None
    assert trees.subtree("broken") is None
    assert trees.subtree("mismatch") is None


async def test_a_failed_rebuild_keeps_the_previous_subtree(
    stack: Stack, caplog: pytest.LogCaptureFixture
) -> None:
    a = scripted("a", roots=[playlist("a", "one", "One")])
    b = scripted("b", roots=[playlist("b", "x", "X")])
    config = make_config()
    reg = await stack.registry({"a": a, "b": b}, config)
    changes: list[str] = []
    trees = trees_for(stack, reg, config, on_change=changes.append)
    await built(trees, "a", "b")
    before = trees.subtree("a")
    assert before is not None
    changes.clear()

    a.fail["roots"] = ProviderUnavailable("down")
    a.roots = [playlist("a", "two", "Two")]
    b.roots = [playlist("b", "y", "Y")]
    await reg.invalidate("a")
    await reg.invalidate("b")
    with caplog.at_level(logging.WARNING, logger=LOG.name):
        await built(trees, "a", "b")
    assert trees.subtree("a") == before  # untouched
    after_b = trees.subtree("b")
    assert after_b is not None and [n.title for n in after_b.nodes] == ["Y"]
    assert changes == ["b"]
    assert "keeping the previous one" in caplog.text


async def test_a_failing_folder_keeps_its_previous_children(stack: Stack) -> None:
    pid = "yt"
    provider = scripted(
        pid,
        roots=[folder(pid, "searches", "Searches"), folder(pid, "lists", "Lists")],
        children={
            "searches": [playlist(pid, "q:a", "a")],
            "lists": [playlist(pid, "pl:1", "One")],
        },
    )
    config = make_config()
    reg = await stack.registry({pid: provider}, config)
    trees = trees_for(stack, reg, config)
    await built(trees, pid)
    provider.fail["browse:searches"] = ProviderUnavailable("flaky")
    provider.children["lists"] = [playlist(pid, "pl:1", "One"), playlist(pid, "pl:2", "Two")]
    await reg.invalidate(pid)
    await built(trees, pid)
    subtree = trees.subtree(pid)
    assert subtree is not None
    assert shape(subtree.nodes) == [
        ("Searches", None, [("a", None)]),
        ("Lists", None, [("One", None), ("Two", None)]),
    ]
    assert not subtree.complete


async def test_a_provider_that_never_built_has_no_subtree(stack: Stack) -> None:
    broken = scripted("broken", roots=[playlist("broken", "x")])
    broken.fail["roots"] = ProviderUnavailable("down")
    config = make_config()
    reg = await stack.registry({"broken": broken}, config)
    trees = trees_for(stack, reg, config)
    await built(trees, "broken")
    assert trees.subtree("broken") is None
    assert trees.info() == {"broken": {"built_at": None, "nodes": 0}}


async def test_providers_without_browse_are_never_built(stack: Stack) -> None:
    provider = scripted("searchy", capabilities=frozenset({Capability.SEARCH}))
    config = make_config()
    reg = await stack.registry({"searchy": provider}, config)
    trees = trees_for(stack, reg, config)
    trees.rebuild_all()
    trees.check_stale()
    await trees.wait_idle(1.0)
    assert provider.calls["roots"] == 0
    assert trees.folder_providers() == ["searchy"]


async def test_folder_providers_keep_broken_but_not_disabled_ones(stack: Stack) -> None:
    for pid, title in (("crashy", "Crashy"), ("off", "Off"), ("gone", "Gone")):
        subtree = Subtree(
            provider=pid,
            title=title,
            tag="CR",
            built_at=1.0,
            nodes=[SubtreeNode(ref=f"{pid}/k", title="K")],
        )
        await stack.cache.set(TREE_NAMESPACE, pid, subtree.model_dump(), ttl_s=1e6)

    class Crashy(ScriptedProvider):
        id = "crashy"
        title = "Crashy"

        async def start(self, ctx: Any) -> None:
            raise RuntimeError("cannot start")

    config = make_config(
        providers={"off": {"enabled": False}},
        browse={"provider_order": ["zzz", "crashy"]},
    )
    reg = await stack.registry(
        {
            "zzz": scripted("zzz", "Zzz"),
            "crashy": Crashy,
            "off": scripted("off"),
            "aaa": scripted("aaa"),
        },
        config,
    )
    trees = trees_for(stack, reg, config)
    await trees.load()
    # Running ones, plus "crashy" (failed to start, has a persisted tree); not the disabled
    # "off", and not "gone" (no longer installed).
    assert trees.folder_providers() == ["zzz", "crashy", "aaa"]
    assert trees.title("crashy") == "Crashy" and trees.tag("crashy") == "CR"
    assert trees.title("nobody") == "nobody" and trees.tag("nobody") is None
    assert trees.node_refs("crashy") == ["crashy/k"]


# --------------------------------------------------------------------------------------
# Scheduling
# --------------------------------------------------------------------------------------


class BuildCounter:
    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        self.count: Counter[str] = Counter()
        original = ProviderTrees._build_once

        async def counting(trees: ProviderTrees, pid: str) -> Any:
            self.count[pid] += 1
            return await original(trees, pid)

        monkeypatch.setattr(ProviderTrees, "_build_once", counting)


async def test_requests_within_the_debounce_window_build_once(
    stack: Stack, monkeypatch: pytest.MonkeyPatch, fast_tree: None
) -> None:
    builds = BuildCounter(monkeypatch)
    provider = scripted("p", roots=[playlist("p", "x")])
    config = make_config()
    reg = await stack.registry({"p": provider}, config)
    trees = trees_for(stack, reg, config)
    for _ in range(5):
        trees.request_rebuild("p", 0.05)
    trees.request_rebuild("p", 0.2)  # later than the scheduled one: absorbed
    await trees.wait_idle(2.0)
    assert builds.count["p"] == 1
    trees.request_rebuild("p", 0.3)
    trees.request_rebuild("p", 0.0)  # earlier than the scheduled one: moves it up
    await asyncio.sleep(0.05)
    assert builds.count["p"] == 2


async def test_a_request_during_a_build_runs_one_more(
    stack: Stack, monkeypatch: pytest.MonkeyPatch, fast_tree: None
) -> None:
    builds = BuildCounter(monkeypatch)
    provider = scripted("p", roots=[playlist("p", "x")])
    gate = asyncio.Event()
    provider.gates["roots"] = gate
    config = make_config()
    reg = await stack.registry({"p": provider}, config)
    trees = trees_for(stack, reg, config)
    trees.request_rebuild("p")
    await eventually(lambda: provider.calls["roots"] == 1)
    trees.request_rebuild("p")
    trees.request_rebuild("p")
    gate.set()
    await trees.wait_idle(2.0)
    assert builds.count["p"] == 2


async def test_failed_builds_are_retried_with_backoff(
    stack: Stack, monkeypatch: pytest.MonkeyPatch, fast_tree: None
) -> None:
    monkeypatch.setattr(ProviderTrees, "retry_base_s", 0.02)
    builds = BuildCounter(monkeypatch)
    provider = scripted("p", roots=[playlist("p", "x")])
    provider.fail["roots"] = ProviderUnavailable("down")
    config = make_config()
    # A high failure threshold keeps the circuit closed, so every retry calls the provider.
    reg = await stack.registry({"p": provider}, config, failure_threshold=100)
    trees = trees_for(stack, reg, config)
    trees.request_rebuild("p")
    await eventually(lambda: builds.count["p"] >= 3)
    assert trees.subtree("p") is None
    del provider.fail["roots"]
    await eventually(lambda: trees.subtree("p") is not None)
    count = builds.count["p"]
    await asyncio.sleep(0.1)
    assert builds.count["p"] == count  # success ends the retries


async def test_a_build_from_stale_lists_is_followed_up_once(
    stack: Stack, monkeypatch: pytest.MonkeyPatch, fast_tree: None
) -> None:
    builds = BuildCounter(monkeypatch)
    provider = scripted("p", roots=[playlist("p", "x", "Old")])
    config = make_config()
    reg = await stack.registry({"p": provider}, config)
    trees = trees_for(stack, reg, config)
    await built(trees, "p")
    assert builds.count["p"] == 1
    provider.roots = [playlist("p", "x", "New")]
    stack.clock.advance(config.cache.ttl_library_s + 1)  # cached roots are now stale
    await built(trees, "p")
    await eventually(lambda: builds.count["p"] == 3)
    await trees.wait_idle(2.0)
    subtree = trees.subtree("p")
    assert subtree is not None and subtree.nodes[0].title == "New"
    await asyncio.sleep(0.05)
    assert builds.count["p"] == 3  # the follow-up does not schedule another


async def test_check_stale_rebuilds_old_or_missing_subtrees(
    stack: Stack, monkeypatch: pytest.MonkeyPatch
) -> None:
    builds = BuildCounter(monkeypatch)
    provider = scripted("p", roots=[playlist("p", "x")])
    config = make_config(browse={"tree_refresh_s": 600})
    reg = await stack.registry({"p": provider}, config)
    trees = trees_for(stack, reg, config)
    trees.check_stale()  # never built: build now
    await trees.wait_idle(2.0)
    assert builds.count["p"] == 1
    trees.check_stale()  # fresh: nothing to do
    await trees.wait_idle(2.0)
    assert builds.count["p"] == 1
    stack.clock.advance(601)
    trees.check_stale()
    await trees.wait_idle(2.0)
    assert builds.count["p"] == 2


async def test_close_cancels_scheduled_and_running_builds(stack: Stack) -> None:
    provider = scripted("p", roots=[playlist("p", "x")])
    gate = asyncio.Event()
    provider.gates["roots"] = gate
    config = make_config()
    reg = await stack.registry({"p": provider}, config)
    trees = trees_for(stack, reg, config)
    trees.request_rebuild("p")
    await eventually(lambda: provider.calls["roots"] == 1)
    trees.close()
    gate.set()
    await trees.wait_idle(1.0)
    assert trees.subtree("p") is None
    trees.request_rebuild("p")  # ignored once closed
    await asyncio.sleep(0.02)
    assert provider.calls["roots"] == 1


# --------------------------------------------------------------------------------------
# Assembling GetLibrary
# --------------------------------------------------------------------------------------


async def test_assemble_tree(stack: Stack) -> None:
    history = SearchHistory(stack.db, stack.clock)
    await history.record("Daft Punk", "daft punk", ["p:1", "p:2"], {})
    stack.clock.advance(60)
    await history.record("Bicep  Glue", "bicep glue", ["p:3"], {})
    entries = await history.list()
    subtree = Subtree(
        provider="local",
        title="Local",
        built_at=1.0,
        nodes=[
            SubtreeNode(
                ref="local/all",
                title="All tracks",
                track_count=500,
                children=[
                    SubtreeNode(
                        ref=part_ref(1, "local", "all"), title="All tracks (1/2)", track_count=500
                    )
                ],
            ),
            SubtreeNode(ref="local/bad\ud800", title="unstorable"),
        ],
    )
    providers = [("local", "Local", subtree), ("youtube", "YouTube", None)]
    nodes = await assemble_tree(
        ids=stack.ids,
        providers=providers,
        history=entries,
        wanted_count=900,
        max_tracks_per_list=500,
    )
    assert shape(nodes) == [
        (SEARCH_HISTORY_TITLE, None, [("Bicep Glue", 1), ("Daft Punk", 2)]),
        (WANTED_TITLE, 500),
        ("Local", None, [("All tracks", 500, [("All tracks (1/2)", 500)])]),
        ("YouTube", None),
    ]
    wire_ids = [n.wire_id for n in nodes]
    assert all(w.isdigit() for w in wire_ids) and len(set(wire_ids)) == 4
    assert await stack.ids.resolve(nodes[0].wire_id) == ("node", SEARCH_HISTORY_REF)
    assert await stack.ids.resolve(nodes[1].wire_id) == ("node", WANTED_REF)
    assert await stack.ids.resolve(nodes[2].wire_id) == ("node", provider_folder_ref("local"))
    assert await stack.ids.resolve(nodes[0].children[1].wire_id) == (
        "node",
        history_ref("daft punk"),
    )
    assert await stack.ids.resolve(nodes[2].children[0].wire_id) == ("node", "local/all")
    # Stable: the same refs get the same ids again.
    again = await assemble_tree(
        ids=stack.ids,
        providers=providers,
        history=entries,
        wanted_count=900,
        max_tracks_per_list=500,
    )
    assert again == nodes
