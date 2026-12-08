"""hub get (hub/core/downloads.py, hub/getcmd.py): link parsing per service, the job flow
with fake providers and resolvers, submission to a running hub (bridge admin endpoints,
run file) versus the core in-process, and the Downloads folder on the player."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from pathlib import Path
from types import SimpleNamespace
from typing import Any, ClassVar

import httpx
import pytest

from hub.bridge import BridgeServer
from hub.core.api import ChangeBatch, ChangeSubscription
from hub.core.changes import merge_batches
from hub.core.models import SourceList, Track
from hub.core.service import HubCore
from hub.core.tree import DOWNLOADS_REF, download_list_ref
from hub.getcmd import GetArgs, run_get
from hub.providers.base import NotFound
from hub.providers.beatport.urls import BeatportLink, parse_beatport_url
from hub.providers.spotify.mapping import SpotifyLink, parse_spotify_url
from hub.providers.youtube.provider import YouTubeLink, parse_youtube_url
from hub.resolve.chain import PrepareOutcome
from hub.runfile import read_run_file, write_run_file
from tests.test_service import FakeChain, FakeSource, World, child, running, standard_config
from tests.test_tree import ScriptedProvider, eventually

LINK = "https://links.test/"

# --------------------------------------------------------------------------------------
# Links per service
# --------------------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("url", "expected"),
    [
        (
            "https://www.beatport.com/chart/futurising-music-2026/906807",
            BeatportLink("chart", "906807"),
        ),
        (
            "https://www.beatport.com/de/release/human-by-mistake/4000000",
            BeatportLink("release", "4000000"),
        ),
        ("beatport.com/track/midnight-circuit/18820001?x=1", BeatportLink("track", "18820001")),
        (
            "https://www.beatport.com/library/playlists/11615682",
            BeatportLink("playlist", "11615682"),
        ),
        ("https://www.beatport.com/playlists/share/11615682", BeatportLink("playlist", "11615682")),
        ("https://www.beatport.com/genre/house/5", None),
        ("https://www.beatport.com/chart/no-id/abc", None),
        ("https://evil.example/chart/x/1", None),
    ],
)
def test_beatport_links(url: str, expected: BeatportLink | None) -> None:
    assert parse_beatport_url(url) == expected


@pytest.mark.parametrize(
    ("url", "expected"),
    [
        (
            "https://open.spotify.com/playlist/37i9dQZF1DXcBWIGoYBM5M?si=abc",
            SpotifyLink("playlist", "37i9dQZF1DXcBWIGoYBM5M"),
        ),
        (
            "https://open.spotify.com/intl-de/album/4m2880jivSbbyEGAKfITCa",
            SpotifyLink("album", "4m2880jivSbbyEGAKfITCa"),
        ),
        ("spotify:track:0DiWol3AO6WpXZgp0goxAV", SpotifyLink("track", "0DiWol3AO6WpXZgp0goxAV")),
        ("https://open.spotify.com/artist/4tZwfgrHOc3mvqYlEYSvVi", None),
        ("0DiWol3AO6WpXZgp0goxAV", None),  # a bare id does not say what it names
    ],
)
def test_spotify_links(url: str, expected: SpotifyLink | None) -> None:
    assert parse_spotify_url(url) == expected


@pytest.mark.parametrize(
    ("url", "expected"),
    [
        (
            "https://www.youtube.com/playlist?list=PLx0sYbCqOb8TBPRdmBHs5Iftvv9TPboYG",
            YouTubeLink("playlist", "PLx0sYbCqOb8TBPRdmBHs5Iftvv9TPboYG"),
        ),
        (
            "https://music.youtube.com/browse/VLPLx0sYbCqOb8TBPRdmBHs5Iftvv9TPboYG",
            YouTubeLink("playlist", "PLx0sYbCqOb8TBPRdmBHs5Iftvv9TPboYG"),
        ),
        ("https://youtu.be/dQw4w9WgXcQ?t=10", YouTubeLink("video", "dQw4w9WgXcQ")),
        # A watch link names its video, also when it carries a list.
        (
            "https://www.youtube.com/watch?v=dQw4w9WgXcQ&list=PLx0sYbCqOb8TBPRdmBHs5Iftvv9TPboYG",
            YouTubeLink("video", "dQw4w9WgXcQ"),
        ),
        ("https://www.youtube.com/@someone", None),
        ("dQw4w9WgXcQ", None),
    ],
)
def test_youtube_links(url: str, expected: YouTubeLink | None) -> None:
    assert parse_youtube_url(url) == expected


# --------------------------------------------------------------------------------------
# Fakes
# --------------------------------------------------------------------------------------


class LinkedProvider(ScriptedProvider):
    """A scripted provider that also reads ``https://links.test/<key>`` links: the list
    ``key`` holds ``sizes[key]`` generated tracks."""

    id: ClassVar[str] = "bp"
    title: ClassVar[str] = "Beatport"
    tag: ClassVar[str | None] = "BP"

    def parse_url(self, url: str) -> str | None:
        return url.removeprefix(LINK) if url.startswith(LINK) else None

    async def list_from_url(self, url: str) -> SourceList:
        key = url.removeprefix(LINK)
        if key not in self.sizes:
            raise NotFound(f"no list {key!r}")
        tracks = [self.track(key, i) for i in range(self.sizes[key])]
        return SourceList(
            provider=self.id, kind="chart", key=key, title=f"Chart {key}", url=url, tracks=tracks
        )


class AcquiringChain(FakeChain):
    """FakeChain plus ``acquire_now``: resolves unless ``outcomes`` says otherwise, held
    by ``gate`` while it is closed; counts how many run at once."""

    def __init__(self) -> None:
        super().__init__()
        self.outcomes: dict[str, PrepareOutcome] = {}
        self.gate = asyncio.Event()
        self.gate.set()
        self.acquired: list[str] = []
        self.active = 0
        self.max_active = 0

    async def acquire_now(self, track: Track) -> PrepareOutcome:
        self.acquired.append(track.ref)
        self.active += 1
        self.max_active = max(self.max_active, self.active)
        try:
            await self.gate.wait()
            await asyncio.sleep(0.01)
            outcome = self.outcomes.get(track.ref) or PrepareOutcome(
                track.ref, "resolved", "beatportdl", None, 1, None
            )
            if outcome.status == "resolved":
                self.hits[track.ref] = ("cache", FakeSource())
            return outcome
        finally:
            self.active -= 1


def providers(size: int = 5) -> dict[str, Any]:
    return {"bp": LinkedProvider(sizes={"top": size, "other": 2})}


def ref(index: int, key: str = "top") -> str:
    return f"bp:{key}#{index}"


async def changes(feed: ChangeSubscription, quiet: float = 0.3) -> ChangeBatch:
    """Everything the feed announces until it has been quiet for ``quiet`` seconds."""
    got: list[ChangeBatch] = []

    async def read() -> None:
        async for batch in feed:
            got.append(batch)

    with pytest.raises(TimeoutError):
        async with asyncio.timeout(quiet):
            await read()
    return merge_batches(*got)


@pytest.fixture(autouse=True)
def quick_rows(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(HubCore, "rows_debounce_s", 0.05)


# --------------------------------------------------------------------------------------
# The job flow
# --------------------------------------------------------------------------------------


async def test_a_list_downloads_in_source_order_and_failures_go_to_wanted(
    tmp_path: Path,
) -> None:
    chain = AcquiringChain()
    chain.hits[ref(0)] = ("local", FakeSource())  # already there
    chain.outcomes[ref(3)] = PrepareOutcome(
        ref(3), "not_acquirable", "ytmatch", "no match", 1, None
    )
    chain.outcomes[ref(4)] = PrepareOutcome(ref(4), "retrying", "beatportdl", "HTTP 503", 1, 9e9)
    chain.gate.clear()
    config = standard_config(downloads={"workers": 2})
    async with running(tmp_path, providers(), chain=chain, config=config) as world:
        manager = world.core.downloads
        result = await manager.get([f"{LINK}top", f"{LINK}missing"])
        assert [(e.url, e.error) for e in result.errors] == [
            (f"{LINK}missing", "Beatport: no list 'missing'")
        ]
        (item,) = result.lists
        assert (item.name, item.total, item.pending) == ("Chart top", 5, 5)
        await eventually(lambda: chain.active == 2)
        await asyncio.sleep(0.05)
        assert chain.max_active == 2  # [downloads] workers, over the list
        chain.gate.set()
        await manager.wait(item.id)

        done = await manager.get_list(item.id)
        assert done is not None
        assert (done.had, done.downloaded, done.failed, done.pending) == (1, 2, 2, 0)
        assert chain.max_active == 2
        assert ref(0) not in chain.acquired  # never downloaded what was there
        progress = await manager.progress(item.id, result.seq)
        assert progress is not None
        assert sorted((e.position, e.status) for e in progress.events) == [
            (1, "had"),
            (2, "downloaded"),
            (3, "downloaded"),
            (4, "failed"),
            (5, "failed"),
        ]
        # Failed tracks are on Wanted: given up, or retried later by the chain.
        gave_up, retried = await world.wanted.get(ref(3)), await world.wanted.get(ref(4))
        assert gave_up is not None and (gave_up.status, gave_up.note) == ("failed", "no match")
        assert retried is not None and retried.status == "preparing"
        assert retried.context == download_list_ref(item.id)
        # A retry that resolves later marks the item downloaded.
        outcome = PrepareOutcome(ref(4), "resolved", "beatportdl", None, 2, None)
        await world.core.on_prepare_outcome(await world.catalog.get(ref(4)), outcome)  # type: ignore[arg-type]
        later = await manager.get_list(item.id)
        assert later is not None and (later.downloaded, later.failed) == (3, 1)

        # The playlist lists the source's tracks in its order, ready or not.
        rows = await world.listed(download_list_ref(item.id))
        assert [r.ref for r in rows] == [ref(i) for i in range(5)]


async def test_jobs_are_persisted_and_a_restart_continues_them(tmp_path: Path) -> None:
    chain = AcquiringChain()
    chain.gate.clear()  # nothing finishes before the "crash"
    async with running(tmp_path, providers(3), chain=chain) as world:
        (item,) = (await world.core.downloads.get([f"{LINK}top"])).lists
        await asyncio.sleep(0.05)
        assert chain.acquired  # under way
    # The hub stopped mid-list: the tracks are still pending, and a new run takes them.
    again_chain = AcquiringChain()
    async with running(tmp_path, providers(3), chain=again_chain) as world:
        manager = world.core.downloads
        await manager.wait(item.id)
        done = await manager.get_list(item.id)
        assert done is not None and (done.downloaded, done.pending) == (3, 0)
        assert sorted(again_chain.acquired) == [ref(0), ref(1), ref(2)]


async def test_names_collect_links_and_a_refresh_keeps_states(tmp_path: Path) -> None:
    async with running(tmp_path, providers(2), chain=AcquiringChain()) as world:
        manager = world.core.downloads
        (first,) = (await manager.get([f"{LINK}top"], name="Friday")).lists
        await manager.wait(first.id)
        (same,) = (await manager.get([f"{LINK}other"], name="friday")).lists
        assert same.id == first.id and same.total == 4  # appended to "Friday"
        await manager.wait(first.id)
        (plain,) = (await manager.get([f"{LINK}top"])).lists
        assert plain.name == "Chart top" and plain.id != first.id
        await manager.wait(plain.id)
        again = (await manager.get([f"{LINK}top"])).lists[0]
        # Downloaded through "Friday" before: already had here, and a refresh keeps that.
        assert again.id == plain.id and (again.had, again.pending) == (2, 0)
        assert [d.name for d in await manager.lists()] == ["Chart top", "Friday"]


# --------------------------------------------------------------------------------------
# On the player: the Downloads folder
# --------------------------------------------------------------------------------------


async def test_the_downloads_folder_has_stable_ids_and_announces_changes(tmp_path: Path) -> None:
    chain = AcquiringChain()
    chain.gate.clear()
    async with running(tmp_path, providers(3), chain=chain) as world:
        assert DOWNLOADS_REF not in [n.title for n in await world.tree()]  # no lists yet
        feed = world.core.subscribe_changes()
        (item,) = (await world.core.downloads.get([f"{LINK}top"])).lists
        list_id = await world.node_id(download_list_ref(item.id))
        added = await changes(feed)
        assert added.hierarchy_changed  # one reshape for the new list
        folder = child(await world.tree(), "Downloads")
        assert [(n.wire_id, n.title, n.track_count) for n in folder.children] == [
            (list_id, "Chart top", 3)
        ]
        tree = await world.tree()

        chain.gate.set()  # the tracks become ready: the list refreshes, the tree does not
        await world.core.downloads.wait(item.id)
        ready = await changes(feed)
        assert list_id in ready.playlist_ids and not ready.hierarchy_changed

    async with running(tmp_path, providers(3), chain=AcquiringChain()) as again:
        assert await again.tree() == tree  # same ids after a restart
        feed = again.core.subscribe_changes()
        removed = await again.core.downloads.remove("chart TOP")
        assert removed is not None and removed.id == item.id
        assert (await changes(feed)).hierarchy_changed
        assert "Downloads" not in [n.title for n in await again.tree()]


# --------------------------------------------------------------------------------------
# hub get: a running hub, or the core in-process
# --------------------------------------------------------------------------------------


@pytest.fixture
async def world(tmp_path: Path) -> AsyncIterator[World]:
    async with running(tmp_path / "hub", providers(3), chain=AcquiringChain()) as w:
        yield w


async def test_hub_get_submits_to_the_running_hub(world: World, tmp_path: Path) -> None:
    data_dir = tmp_path / "data"
    bridge = BridgeServer(world.core, config=world.config)
    await bridge.start("127.0.0.1", 0)
    try:
        write_run_file(data_dir, url=bridge.url, token=bridge.admin_token)
        info = read_run_file(data_dir)
        assert info is not None and info.token == bridge.admin_token
        async with httpx.AsyncClient(base_url=bridge.url, trust_env=False) as client:
            edge = {"Authorization": f"Bearer {bridge.token}"}
            admin = {"Authorization": f"Bearer {bridge.admin_token}"}
            assert (await client.get("/bridge/v1/admin/get", headers=edge)).status_code == 401
            assert (await client.get("/bridge/v1/info", headers=admin)).status_code == 401

        lines: list[str] = []
        code = await run_get(
            world.config, GetArgs(urls=[f"{LINK}top"]), data_dir=data_dir, out=lines.append
        )
        assert code == 0
        assert lines[0].startswith("hub get: the hub is running")
        assert '"Chart top": 3 tracks, 3 to get (Downloads/Chart top on the player)' in lines
        assert sum(" downloaded " in line for line in lines) == 3
        assert lines[-1] == '"Chart top": 3 downloaded, 0 already had, 0 failed'
        assert [d.name for d in await world.core.downloads.lists()] == ["Chart top"]

        lines.clear()
        assert (
            await run_get(
                world.config, GetArgs(remove="Chart top"), data_dir=data_dir, out=lines.append
            )
            == 0
        )
        assert await world.core.downloads.lists() == []
    finally:
        await bridge.stop()


async def test_hub_get_runs_the_core_in_process_without_a_running_hub(tmp_path: Path) -> None:
    data_dir = tmp_path / "data"
    write_run_file(data_dir, url="http://127.0.0.1:9", token="stale")  # nothing listens
    started: list[bool] = []

    async def run_core(config: Any, *, edge: bool, stop_event: asyncio.Event, ready: Any) -> None:
        started.append(edge)
        async with running(tmp_path / "hub", providers(2), chain=AcquiringChain()) as w:
            await ready(SimpleNamespace(core=w.core))
            await stop_event.wait()

    lines: list[str] = []
    args = GetArgs(urls=[f"{LINK}top"], dry_run=True)
    assert (
        await run_get(
            standard_config(), args, data_dir=data_dir, out=lines.append, run_core=run_core
        )
        == 0
    )
    assert started == [False]  # no edge
    assert "ignoring a stale run file" in lines[0]
    assert lines[2:] == [
        "Chart top  [bp chart]: 2 tracks, 2 to get, 0 already there",
        "  [1/2] get            Artist 0 - top 0",
        "  [2/2] get            Artist 1 - top 1",
    ]
    lines.clear()
    args = GetArgs(urls=[f"{LINK}top"], name="Set")
    assert (
        await run_get(
            standard_config(), args, data_dir=data_dir, out=lines.append, run_core=run_core
        )
        == 0
    )
    assert lines[-1] == '"Set": 2 downloaded, 0 already had, 0 failed'
