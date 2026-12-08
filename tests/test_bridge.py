"""The edge <-> core bridge (hub/bridge, docs/bridge-api.md), driven over real HTTP.

A real ``BridgeServer`` on 127.0.0.1 (port 0) in front of a real ``HubCore``: Database,
caches, ids, catalog, Search History, Wanted, artwork, the federated ``SearchEngine``, the
``ProviderRegistry`` with scripted providers, and the ``ResolverChain`` with the real
``LocalResolver`` serving copies of tests/fixtures/audio. httpx plays the Go edge.
"""

from __future__ import annotations

import asyncio
import base64
import contextlib
import json
import os
import re
import shutil
import time
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from typing import Any, ClassVar

import httpx
import pytest

from hub.bridge import API_PREFIX, BUDGET_HEADER, BridgeServer, edge_environment
from hub.bridge.models import (
    BridgeTrack,
    ChangesResponse,
    FiltersResponse,
    InfoResponse,
    PlaylistsResponse,
    TrackResponse,
    TracksResponse,
)
from hub.bridge.server import ChangeLog, parse_range, to_changes
from hub.config import HubConfig
from hub.core.api import ChangeBatch
from hub.core.artwork import ArtworkService
from hub.core.catalog import Catalog
from hub.core.history import SearchHistory
from hub.core.models import ArtworkRef, Capability, Track
from hub.core.registry import ProviderRegistry
from hub.core.search import SearchEngine
from hub.core.service import HubCore
from hub.core.tree import WANTED_REF, history_ref
from hub.core.wanted import WantedList
from hub.resolve.base import (
    MIME_TYPES,
    BaseResolver,
    FileAudioSource,
    NotAcquirable,
    SourceChanged,
)
from hub.resolve.chain import ResolverChain
from hub.resolve.local import LocalResolver
from tests.conftest import AUDIO_FIXTURES
from tests.fakes import FakeClock
from tests.test_tree import (
    LOG,
    ScriptedProvider,
    Stack,
    folder,
    open_stack,
    playlist,
)

TOKEN = "bridge-test-token-0123456789abcdef"
FIXTURES = Path(__file__).parent / "fixtures" / "bridge"
MTIME_NS = 1_761_328_862 * 10**9  # 2025-10-24T18:01:02Z: copies get a fixed date added
# "<number>-<image digest>" or "<number>-<image digest>-<thumbnail version>"
ARTWORK_ID_RE = re.compile(r"^([1-9][0-9]*)-([0-9a-f]{12})(?:-([0-9a-f]{1,16}))?$")
MEDIA_PATH_RE = re.compile(r"^C:/hub/([A-Za-z0-9_-]{8,64})\.(mp3|m4a|flac|wav|aiff|ogg)$")
UUID_RE = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$")
SEARCH_CAPS = frozenset({Capability.SEARCH, Capability.BROWSE, Capability.ARTWORK})


# --------------------------------------------------------------------------------------
# Providers and resolvers
# --------------------------------------------------------------------------------------


class Catalogue(ScriptedProvider):
    """A ScriptedProvider whose lists are given tracks (``lists[node key]``)."""

    capabilities: ClassVar[frozenset[Capability]] = SEARCH_CAPS

    def __init__(self, lists: Mapping[str, list[Track]] | None = None, **kw: Any) -> None:
        super().__init__(**kw)
        self.lists: dict[str, list[Track]] = dict(lists or {})
        for key, tracks in self.lists.items():
            self.sizes.setdefault(key, len(tracks))

    def track(self, node_key: str, index: int) -> Track:
        listed = self.lists.get(node_key)
        if listed is not None and index < len(listed):
            return listed[index]
        return super().track(node_key, index)


def catalogue(pid: str, title: str, tag: str | None, **kw: Any) -> Catalogue:
    cls = type(f"Catalogue_{pid}", (Catalogue,), {"id": pid, "title": title, "tag": tag})
    provider: Catalogue = cls(**kw)
    return provider


def music_dir(tmp_path: Path) -> dict[str, Path]:
    """Copies of the committed tones, with a fixed modification time."""
    root = tmp_path / "music"
    root.mkdir(exist_ok=True)
    files: dict[str, Path] = {}
    for ext in ("flac", "mp3", "wav", "ogg"):
        target = root / f"tone.{ext}"
        if not target.exists():
            shutil.copyfile(AUDIO_FIXTURES / f"tone.{ext}", target)
            os.utime(target, ns=(MTIME_NS, MTIME_NS))
        files[ext] = target
    return files


def local_tracks(files: Mapping[str, Path]) -> list[Track]:
    def owned(ext: str, **fields: Any) -> Track:
        path = files[ext]
        extras = {"path": str(path), "size": path.stat().st_size, "mtime_ns": MTIME_NS}
        extras.update(fields.pop("extras", {}))
        return Track(
            provider="local",
            key=f"Music/tone.{ext}",
            playable=True,
            duration_ms=2000,
            extras=extras,
            **fields,
        )

    return [
        owned(
            "flac",
            title="Tone",
            mix="Extended Mix",
            artists=["Signal Lab"],
            album="Fixtures",
            genre="Test",
            bpm=120.0,
            key_camelot="8A",
            artwork=ArtworkRef(provider="local", key="art:flac"),
            extras={"rating": 80},
        ),
        owned(
            "mp3",
            title="Tone MP3",
            artists=["Signal Lab", "Guest"],
            genre="Test",
            bpm=126.5,  # Engine shows, filters and lists it as 127
            key_text="C min",  # 5A, Engine key index 19
            artwork=ArtworkRef(provider="local", key="art:mp3"),
        ),
        owned("wav", title="Tone WAV", artists=["Signal Lab"]),  # no BPM, key or cover
        owned(
            "ogg",
            title="Tone OGG",
            artists=["Other Lab"],
            genre="Ambient",
            bpm=90.0,
            key_camelot="12B",
            artwork=ArtworkRef(provider="local", key="art:ogg"),
        ),
    ]


SHINE_ON_BP = Track(
    provider="beatport",
    key="4182",
    title="Shine On",
    mix="Extended Mix",
    artists=["Artist A", "Artist B"],
    album="Shine On EP",
    label="Anjunadeep",
    genre="Melodic House & Techno",
    bpm=122.0,
    key_camelot="8A",
    duration_ms=412_000,
    release_date=date(2025, 10, 24),
    isrc="GBEWA2500001",
    artwork=ArtworkRef(provider="beatport", key="img:4182"),
)
SHINE_ON_YT = Track(
    provider="youtube",
    key="dQw4w9WgXc1",
    title="Shine On (Live)",
    artists=["Artist A"],
    duration_ms=398_000,
    artwork=ArtworkRef(provider="youtube", key="img:dQw4w9WgXc1"),
)


def providers_for(files: Mapping[str, Path]) -> dict[str, Catalogue]:
    tracks = local_tracks(files)
    local = catalogue(
        "local",
        "Local",
        None,
        roots=[playlist("local", "all", "All tracks", len(tracks))],
        lists={"all": tracks},
    )
    local.results["tone"] = tracks[:2]
    youtube = catalogue(
        "youtube",
        "YouTube",
        "YT",
        roots=[playlist("youtube", "pl:mix", "Mix", 2)],
        lists={
            "pl:mix": [
                SHINE_ON_YT,
                Track(provider="youtube", key="vid2", title="Second Video", artists=["Uploader"]),
            ]
        },
    )
    youtube.results["shine on"] = [SHINE_ON_YT]
    beatport = catalogue(
        "beatport",
        "Beatport",
        "BP",
        roots=[folder("beatport", "genres", "Genres")],
        children={"genres": [playlist("beatport", "genre:12", "Melodic House & Techno", 1)]},
        lists={"genre:12": [SHINE_ON_BP]},
    )
    beatport.results["shine on"] = [SHINE_ON_BP]
    return {"local": local, "youtube": youtube, "beatport": beatport}


class AcquiringResolver(BaseResolver):
    """Phase 2 stand-in: ``prepare`` "downloads" a YouTube track (a copy of a tone), after
    which ``resolve`` serves it; ``refuse`` makes it NotAcquirable."""

    id = "acquire"
    source_file: ClassVar[Path | None] = None

    def __init__(self) -> None:
        super().__init__()
        self.files: dict[str, Path] = {}
        self.prepared: list[str] = []
        self.refuse: set[str] = set()

    def handles(self, track: Track) -> bool:
        return track.provider == "youtube"

    async def resolve(self, track: Track) -> FileAudioSource | None:
        path = self.files.get(track.ref)
        if path is None:
            return None
        return FileAudioSource.from_path(path, resolver_id=self.id)

    async def prepare(self, track: Track) -> None:
        self.prepared.append(track.ref)
        if track.ref in self.refuse or self.source_file is None:
            raise NotAcquirable("refused")
        target = self.ctx.data_dir / f"{len(self.files)}.mp3"
        await asyncio.to_thread(shutil.copyfile, self.source_file, target)
        self.files[track.ref] = target

    async def reopen(self, locator: dict[str, Any]) -> FileAudioSource | None:
        path = locator.get("path")
        return FileAudioSource.from_path(Path(path), resolver_id=self.id) if path else None


class GrowingSource:
    """An AudioSource whose final size is known while its bytes still arrive (a fill in
    progress): ``feed(n)`` makes n more bytes readable; ``fail()`` breaks it."""

    def __init__(self, data: bytes, ext: str = "mp3") -> None:
        self.data = data
        self.size = len(data)
        self.ext = ext
        self.mime = MIME_TYPES[ext]
        self.available = 0
        self.failed = False
        self._changed = asyncio.Event()

    @property
    def locator(self) -> dict[str, Any]:
        return {"growing": True, "size": self.size}

    def feed(self, count: int) -> None:
        self.available = min(self.size, self.available + count)
        self._changed.set()

    def fail(self) -> None:
        self.failed = True
        self._changed.set()

    async def open_range(self, start: int, end: int) -> AsyncIterator[bytes]:
        pos = start
        while pos <= end:
            if self.failed:
                raise SourceChanged("the fill failed")
            if self.available > pos:
                stop = min(self.available, end + 1)
                yield self.data[pos:stop]
                pos = stop
                continue
            self._changed.clear()
            await self._changed.wait()


class GrowingResolver(BaseResolver):
    """Serves ``sources[ref]`` (GrowingSource) for Beatport tracks."""

    id = "fill"
    sources: ClassVar[dict[str, GrowingSource]] = {}

    async def resolve(self, track: Track) -> Any:
        return self.sources.get(track.ref)


# --------------------------------------------------------------------------------------
# The world
# --------------------------------------------------------------------------------------


def bridge_config(**sections: Any) -> HubConfig:
    data: dict[str, Any] = {
        "browse": {"artwork_rows": 2, **sections.pop("browse", {})},
        "search": {
            "deadline_ms": 2000,
            "provider_priority": ["local", "beatport", "youtube"],
            # Search History records each search at once, every provider is asked at
            # once: these tests look at one search at a time.
            "history_settle_ms": 0,
            "remote_debounce_ms": 0,
            **sections.pop("search", {}),
        },
        "resolve": {
            "order": ["local", "acquire", "fill"],
            "prepare_workers": 1,
            **sections.pop("resolve", {}),
        },
        **sections,
    }
    return HubConfig.model_validate(data)


@dataclass
class World:
    stack: Stack
    config: HubConfig
    files: dict[str, Path]
    providers: dict[str, Catalogue]
    registry: ProviderRegistry
    catalog: Catalog
    wanted: WantedList
    artwork: ArtworkService
    chain: ResolverChain
    core: HubCore
    server: BridgeServer
    client: httpx.AsyncClient

    async def get(self, path: str, *, budget_ms: float | None = None, **kw: Any) -> httpx.Response:
        headers = dict(kw.pop("headers", {}))
        if budget_ms is not None:
            headers[BUDGET_HEADER] = str(budget_ms)
        return await self.client.get(path, headers=headers, **kw)

    async def post(
        self, path: str, body: Any, *, budget_ms: float | None = None, **kw: Any
    ) -> httpx.Response:
        headers = dict(kw.pop("headers", {}))
        if budget_ms is not None:
            headers[BUDGET_HEADER] = str(budget_ms)
        return await self.client.post(path, json=body, headers=headers, **kw)

    async def ok(self, method: str, path: str, body: Any = None, **kw: Any) -> Any:
        if method == "GET":
            resp = await self.get(path, **kw)
        else:
            resp = await self.post(path, body, **kw)
        assert resp.status_code == 200, (resp.status_code, resp.text)
        assert resp.headers["content-type"].startswith("application/json")
        return resp.json()

    async def node_id(self, ref: str) -> str:
        return await self.stack.ids.node_id(ref)

    async def listed(self, list_id: str, **kw: Any) -> list[dict[str, Any]]:
        data = await self.ok("POST", "/list", {"id": list_id}, budget_ms=kw.pop("budget_ms", 5000))
        TracksResponse.model_validate(data)
        tracks: list[dict[str, Any]] = data["tracks"]
        return tracks

    async def track(self, number: int, purpose: str = "lookup", **kw: Any) -> dict[str, Any]:
        body = {"number": number, "purpose": purpose}
        data = await self.ok("POST", "/track", body, budget_ms=kw.pop("budget_ms", 3000))
        TrackResponse.model_validate(data)
        track: dict[str, Any] = data["track"]
        return track

    async def media(self, token: str, **kw: Any) -> httpx.Response:
        return await self.client.get(f"/media/{token}", **kw)

    async def settle(self) -> None:
        await self.core.trees.wait_idle(5.0)
        await self.stack.bg.wait_idle(timeout=5.0)
        await self.core.library_tree(None)


@contextlib.asynccontextmanager
async def bridged(
    tmp_path: Path,
    *,
    config: HubConfig | None = None,
    providers: dict[str, Catalogue] | None = None,
    clock: FakeClock | None = None,
    streamer: Callable[[Stack, ResolverChain], Awaitable[tuple[Any, Callable[[], Awaitable[None]]]]]
    | None = None,
) -> AsyncIterator[World]:
    """``streamer(stack, chain)``: a stream-on-load ``WavStreamer`` for the core, and the
    coroutine function that closes it (and its audio cache)."""
    files = music_dir(tmp_path)
    config = config or bridge_config()
    providers = providers or providers_for(files)
    AcquiringResolver.source_file = files["mp3"]
    async with open_stack(tmp_path, clock) as stack:
        registry = await stack.registry(providers, config)
        await stack.index.upsert("local", providers["local"].lists["all"])
        catalog = Catalog(stack.db, stack.clock)
        history = SearchHistory(stack.db, stack.clock, keep=config.search.history_size)
        wanted = WantedList(stack.db, stack.clock)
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
        artwork = ArtworkService(
            db=stack.db,
            registry=registry,
            background=stack.bg,
            clock=stack.clock,
            log=LOG,
            config=config,
        )
        holder: dict[str, HubCore] = {}

        async def on_outcome(track: Track, outcome: Any) -> None:
            await holder["core"].on_prepare_outcome(track, outcome)

        chain = ResolverChain(
            config=config,
            clock=stack.clock,
            log=LOG,
            runner=stack.runner,
            data_dir=tmp_path / "data",
            background=stack.bg,
            index_for=registry.index_view,
            factories={
                "local": LocalResolver,
                "acquire": AcquiringResolver,
                "fill": GrowingResolver,
            },
            db=stack.db,
            track_lookup=catalog.get,
            on_outcome=on_outcome,
        )
        await chain.start()
        stream, close_stream = (None, None) if streamer is None else await streamer(stack, chain)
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
            streamer=stream,
        )
        holder["core"] = core
        await core.start()
        server = BridgeServer(core, config=config, token=TOKEN, log=LOG)
        await server.start("127.0.0.1", 0)
        client = httpx.AsyncClient(
            base_url=server.url + API_PREFIX,
            headers={"Authorization": f"Bearer {TOKEN}"},
            trust_env=False,  # loopback: never through a proxy from the environment
            timeout=10.0,
        )
        world = World(
            stack=stack,
            config=config,
            files=files,
            providers=providers,
            registry=registry,
            catalog=catalog,
            wanted=wanted,
            artwork=artwork,
            chain=chain,
            core=core,
            server=server,
            client=client,
        )
        try:
            await world.settle()
            yield world
        finally:
            await client.aclose()
            await server.stop()
            await core.stop()
            if close_stream is not None:
                await close_stream()
            await chain.stop()
            GrowingResolver.sources.clear()


@pytest.fixture
async def world(tmp_path: Path) -> AsyncIterator[World]:
    async with bridged(tmp_path) as w:
        yield w


def titles(tracks: list[dict[str, Any]]) -> list[str]:
    return [t["title"] for t in tracks]


def by_title(tracks: list[dict[str, Any]], title: str) -> dict[str, Any]:
    for track in tracks:
        if track["title"] == title:
            return track
    raise AssertionError(f"no track titled {title!r} in {titles(tracks)}")


def child(playlists: list[dict[str, Any]], title: str) -> dict[str, Any]:
    for item in playlists:
        if item["title"] == title:
            return item
    raise AssertionError(f"no playlist {title!r} in {[p['title'] for p in playlists]}")


async def ref_of(world: World, number: int) -> str:
    resolved = await world.stack.ids.resolve(str(number))
    assert resolved is not None and resolved[0] == "track"
    return resolved[1]


# --------------------------------------------------------------------------------------
# Auth, info, health, errors
# --------------------------------------------------------------------------------------

ENDPOINTS: list[tuple[str, str, Any]] = [
    ("GET", "/info", None),
    ("GET", "/playlists", None),
    ("POST", "/list", {"id": ""}),
    ("POST", "/search", {"text": "tone"}),
    ("POST", "/filters", {"text": ""}),
    ("POST", "/track", {"number": 1, "purpose": "lookup"}),
    ("POST", "/loading", {"number": 1, "peer": "192.168.1.246:51234"}),
    ("GET", "/media/AAAAAAAAAAAAAAAAAAAAAA", None),
    ("HEAD", "/media/AAAAAAAAAAAAAAAAAAAAAA", None),
    ("GET", "/artwork/1", None),
    ("GET", "/changes?since=0", None),
    ("GET", "/health", None),
    ("GET", "/no-such-endpoint", None),
]


@pytest.mark.parametrize(("method", "path", "body"), ENDPOINTS)
async def test_every_call_needs_the_bearer_token(
    world: World, method: str, path: str, body: Any
) -> None:
    async with httpx.AsyncClient(
        base_url=world.server.url + API_PREFIX, trust_env=False
    ) as anonymous:
        for headers in ({}, {"Authorization": "Bearer wrong"}, {"Authorization": TOKEN}):
            resp = await anonymous.request(method, path, json=body, headers=headers)
            assert resp.status_code == 401, (headers, resp.status_code)
            assert resp.headers["www-authenticate"] == "Bearer"
            if method != "HEAD":
                assert resp.json() == {"error": "missing or wrong bearer token"}


async def test_info_names_a_stable_library_uuid(tmp_path: Path) -> None:
    async with bridged(tmp_path) as first:
        info = await first.ok("GET", "/info")
        InfoResponse.model_validate(info)
        assert UUID_RE.fullmatch(info["library_uuid"])
        assert info["name"] == "Hub" and info["version"]
        assert await first.ok("GET", "/info") == info
    async with bridged(tmp_path) as second:  # a restart: the same library
        assert (await second.ok("GET", "/info"))["library_uuid"] == info["library_uuid"]


async def test_health_is_the_cores(world: World) -> None:
    health = await world.ok("GET", "/health")
    assert health["providers"]["local"]["status"] == "ok"
    assert health["resolvers"]["ids"] == ["local", "acquire", "fill"]
    assert set(health["tree"]) == {"local", "youtube", "beatport"}


MALFORMED: list[tuple[str, str, Any, dict[str, str]]] = [
    ("POST", "/track", {"number": "abc"}, {}),
    ("POST", "/track", {"number": 0}, {}),
    ("POST", "/track", {"number": 1, "purpose": "steal"}, {}),
    ("POST", "/search", {"text": "x", "sorts": [{"column": "colour"}]}, {}),
    ("POST", "/search", {"text": "x", "filters": [{"column": "mood", "values": []}]}, {}),
    ("POST", "/search", {"text": "x", "fields": ["nonsense"]}, {}),
    ("POST", "/filters", [1, 2], {}),
    ("POST", "/loading", {"peer": "x"}, {}),
    ("POST", "/list", {"id": ""}, {BUDGET_HEADER: "soon"}),
    ("POST", "/list", {"id": ""}, {BUDGET_HEADER: "-5"}),
    ("POST", "/list", {"id": ""}, {BUDGET_HEADER: "nan"}),
    ("GET", "/changes?since=-1", None, {}),
    ("GET", "/changes?since=abc", None, {}),
]


async def test_malformed_requests_are_400(world: World) -> None:
    for method, path, body, headers in MALFORMED:
        resp = await world.client.request(method, path, json=body, headers=headers)
        assert resp.status_code == 400, (path, body, resp.status_code, resp.text)
        assert resp.json()["error"]
    for raw in (b"", b"{not json", b"   "):
        resp = await world.client.post("/list", content=raw)
        assert resp.status_code == 400, raw
    # Unknown fields are ignored (a newer edge may send more).
    assert (await world.post("/list", {"id": "", "page": 3})).status_code == 200


async def test_a_core_bug_is_a_500_without_details(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def broken() -> Any:
        raise RuntimeError("secret internals")

    monkeypatch.setattr(world.core, "health", broken)
    resp = await world.get("/health")
    assert resp.status_code == 500 and resp.json() == {"error": "core error"}
    assert "secret" not in resp.text


async def test_unknown_routes_and_methods(world: World) -> None:
    assert (await world.get("/nothing")).status_code == 404
    resp = await world.client.delete("/info")
    assert resp.status_code == 405 and "GET" in resp.headers.get("allow", "")


# --------------------------------------------------------------------------------------
# Playlists and lists
# --------------------------------------------------------------------------------------


async def test_playlists_in_display_order(world: World) -> None:
    data = await world.ok("GET", "/playlists")
    PlaylistsResponse.model_validate(data)
    top = data["playlists"]
    assert [p["title"] for p in top] == [
        "Search History",
        "Wanted",
        "History",
        "Local",
        "YouTube",
        "Beatport",
    ]
    assert top[0]["id"] == await world.node_id("hub/search-history")
    assert all(p["id"].isdigit() for p in top)
    local = child(top, "Local")
    assert local["children"] == [
        {"id": await world.node_id("local/all"), "title": "All tracks", "children": []}
    ]
    genres = child(child(top, "Beatport")["children"], "Genres")
    assert [p["title"] for p in genres["children"]] == ["Melodic House & Techno"]


async def test_the_collection_is_locals_all_tracks(world: World) -> None:
    collection = await world.listed("")
    assert titles(collection) == ["Tone (Extended Mix)", "Tone MP3", "Tone WAV", "Tone OGG"]
    assert await world.listed("0") == collection
    assert await world.listed(await world.node_id("local/all")) == collection
    # Numbers are the core's stable wire ids, one per track.
    refs = [await ref_of(world, t["number"]) for t in collection]
    assert refs == [f"local:Music/tone.{ext}" for ext in ("flac", "mp3", "wav", "ogg")]


async def test_list_rows_carry_engines_values(world: World) -> None:
    rows = await world.listed("")
    flac, mp3, wav, ogg = rows
    assert flac == {
        "number": flac["number"],
        "title": "Tone (Extended Mix)",
        "artist": "Signal Lab",
        "album": "Fixtures",
        "genre": "Test",
        "comment": "",
        "label": "",
        "composer": "",
        "remixer": "",
        "filename": "",
        "key": 1,  # 8A
        "rating": 80,
        "year": 0,
        "length": 2,
        "bpm": 120.0,
        "date_added": "2025-10-24T18:01:02Z",  # the file's modification time
        "artwork_b64": flac["artwork_b64"],
        "artwork_id": flac["artwork_id"],
        "media": None,
    }
    assert mp3["key"] == 19 and mp3["bpm"] == 126.5 and mp3["artist"] == "Signal Lab, Guest"
    assert mp3["rating"] == 0
    assert wav["key"] == -1 and wav["bpm"] is None and wav["genre"] == ""
    assert ogg["key"] == 8  # 12B
    # Inline artwork on the first browse.artwork_rows (2) rows, with ids naming their
    # thumbnails (made for this list: versioned); the others get the id to ask for.
    for row in (flac, mp3):
        assert base64.b64decode(row["artwork_b64"])[:2] == b"\xff\xd8"  # a JPEG
        assert ARTWORK_ID_RE.fullmatch(row["artwork_id"]).group(3)  # type: ignore[union-attr]
    match = ARTWORK_ID_RE.fullmatch(ogg["artwork_id"])
    assert ogg["artwork_b64"] is None and match is not None and match.group(3) is None
    assert match.group(1) == str(ogg["number"])
    assert wav["artwork_b64"] is None and wav["artwork_id"] == ""  # no cover at all


async def test_lists_of_every_kind(world: World) -> None:
    mix = await world.listed(await world.node_id("youtube/pl:mix"))
    assert titles(mix) == ["Shine On (Live)", "Second Video"]
    assert [t["comment"] for t in mix] == ["[YT]", "[YT]"]  # the provider tag's default
    genre = await world.listed(await world.node_id("beatport/genre:12"))
    assert titles(genre) == ["Shine On (Extended Mix)"] and genre[0]["comment"] == "[BP]"
    assert genre[0]["label"] == "Anjunadeep" and genre[0]["year"] == 2025
    assert genre[0]["artist"] == "Artist A, Artist B" and genre[0]["key"] == 1
    assert genre[0]["date_added"] == "" and genre[0]["length"] == 412
    assert await world.listed(await world.node_id("hub/search-history")) == []
    assert await world.listed(await world.node_id("beatport/genres")) == []  # a folder
    for unknown in ("999999", "abc", "-1", str(mix[0]["number"])):  # a track id is no list
        assert await world.listed(unknown) == []
    # The catalog has every listed track before the answer: GetTrack can follow at once.
    for row in (*mix, *genre):
        assert (await world.track(row["number"]))["title"] == row["title"]


async def test_a_hanging_provider_never_holds_a_list(world: World) -> None:
    youtube = world.providers["youtube"]
    gate = asyncio.Event()
    youtube.gates["browse:pl:mix"] = gate
    await world.registry.invalidate("youtube")
    mix_id = await world.node_id("youtube/pl:mix")
    started = time.perf_counter()
    assert await world.listed(mix_id, budget_ms=300) == []
    assert time.perf_counter() - started < 0.3 + 0.25  # the edge's client gives up then
    gate.set()
    await world.stack.bg.wait_idle(timeout=5.0)  # the browse kept going and landed
    assert len(await world.listed(mix_id, budget_ms=300)) == 2


async def test_the_backstop_answers_when_the_core_overruns(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(BridgeServer, "backstop_grace_s", 0.05)
    finished = asyncio.Event()

    async def slow_list(*_args: Any, **_kw: Any) -> list[Any]:
        await asyncio.sleep(0.5)
        finished.set()
        return []

    monkeypatch.setattr(world.core, "list_tracks", slow_list)
    started = time.perf_counter()
    assert await world.listed("", budget_ms=100) == []
    assert time.perf_counter() - started < 0.4
    await asyncio.wait_for(finished.wait(), 2.0)  # left to finish in the background


# --------------------------------------------------------------------------------------
# Search and browse columns
# --------------------------------------------------------------------------------------


async def search(world: World, body: dict[str, Any], budget_ms: float = 2000) -> list[Any]:
    data = await world.ok("POST", "/search", body, budget_ms=budget_ms)
    TracksResponse.model_validate(data)
    tracks: list[Any] = data["tracks"]
    return tracks


async def test_search_merges_providers_in_rank_order(world: World) -> None:
    # What the SC LIVE 4 sends: fields TITLE and ARTIST, sorted by DATE_ADDED.
    body = {"text": "Shine On", "fields": ["title", "artist"], "sorts": [{"column": "date_added"}]}
    found = await search(world, body)
    assert titles(found) == ["Shine On (Extended Mix)", "Shine On (Live)"]
    assert [t["comment"] for t in found] == ["[BP]", "[YT]"]
    bp = found[0]
    assert bp["artwork_b64"] and bp["media"] is None
    assert ARTWORK_ID_RE.fullmatch(bp["artwork_id"])
    # Recorded: a Search History playlist, tracks in the catalog for GetTrack.
    data = await world.ok("GET", "/playlists")
    history = child(data["playlists"], "Search History")
    assert [p["title"] for p in history["children"]] == ["Shine On"]
    assert history["children"][0]["id"] == await world.node_id(history_ref("shine on"))
    entry_tracks = await world.listed(history["children"][0]["id"])
    assert titles(entry_tracks) == titles(found)
    assert (await world.track(bp["number"]))["label"] == "Anjunadeep"
    # Short queries answer nothing, without searching.
    assert await search(world, {"text": "s"}) == []


async def test_search_sorts_and_engine_filters(world: World) -> None:
    by_title = await search(world, {"text": "tone", "sorts": [{"column": "title", "desc": True}]})
    assert titles(by_title) == ["Tone MP3", "Tone (Extended Mix)"]
    ranked = await search(world, {"text": "tone"})
    assert titles(ranked) == ["Tone (Extended Mix)", "Tone MP3"]
    # Engine's filter values: key as its decimal index (19 = 5A), BPM as a rounded
    # integer (126.5 rounds up to 127, as Engine DJ rounds).
    for filters, expected in [
        ([{"column": "key", "values": ["19"]}], ["Tone MP3"]),
        ([{"column": "key", "values": ["1", "19"]}], ["Tone (Extended Mix)", "Tone MP3"]),
        ([{"column": "bpm", "values": ["127"]}], ["Tone MP3"]),
        ([{"column": "bpm", "values": ["126"]}], []),
        (
            [{"column": "genre", "values": ["Test"]}, {"column": "bpm", "values": ["120"]}],
            ["Tone (Extended Mix)"],
        ),
        ([{"column": "key", "values": ["24"]}], []),  # no such key: nothing
        ([{"column": "artist", "values": []}], ["Tone (Extended Mix)", "Tone MP3"]),  # no-op
        (
            [{"column": "title", "values": ["x"]}],
            ["Tone (Extended Mix)", "Tone MP3"],
        ),  # not a filter
    ]:
        assert titles(await search(world, {"text": "tone", "filters": filters})) == expected, (
            filters
        )


async def test_a_hanging_provider_never_holds_a_search_and_lands_later(world: World) -> None:
    beatport = world.providers["beatport"]
    gate = asyncio.Event()
    beatport.gates["search"] = gate
    since = (await world.ok("GET", "/changes?since=0"))["seq"]
    started = time.perf_counter()
    found = await search(world, {"text": "shine on"}, budget_ms=500)
    assert time.perf_counter() - started < 0.5 + 0.25
    assert titles(found) == ["Shine On (Live)"]  # what answered in time
    entry = child((await world.ok("GET", "/playlists"))["playlists"], "Search History")
    entry_id = entry["children"][0]["id"]
    gate.set()  # Beatport answers late: Search History and the caches get it
    data = await world.ok("GET", f"/changes?since={since}", budget_ms=3000)
    ChangesResponse.model_validate(data)
    while not any(entry_id in c["playlist_ids"] for c in data["changes"]):
        data = await world.ok("GET", f"/changes?since={data['seq']}", budget_ms=3000)
    assert titles(await world.listed(entry_id)) == [
        "Shine On (Extended Mix)",
        "Shine On (Live)",
    ]
    # The next search answers from the merged cache, with Beatport.
    again = await search(world, {"text": "shine on"}, budget_ms=500)
    assert titles(again)[0] == "Shine On (Extended Mix)"


async def test_filters_are_engines_browse_columns(world: World) -> None:
    empty = await world.ok("POST", "/filters", {"text": ""}, budget_ms=2000)
    FiltersResponse.model_validate(empty)
    assert empty == {  # the collection's: Local's All tracks
        "genres": ["Ambient", "Test"],
        "artists": ["Guest", "Other Lab", "Signal Lab"],
        "albums": ["Fixtures"],
        "bpms": ["90", "120", "127"],
        "keys": ["19", "1", "8"],  # 5A, 8A, 12B as Engine key indexes, Camelot order
    }
    await search(world, {"text": "shine on"})
    searched = await world.ok(
        "POST", "/filters", {"text": "Shine On", "fields": ["title", "artist"]}, budget_ms=2000
    )
    assert searched == {
        "genres": ["Melodic House & Techno"],
        "artists": ["Artist A", "Artist B"],
        "albums": ["Shine On EP"],
        "bpms": ["122"],
        "keys": ["1"],
    }


# --------------------------------------------------------------------------------------
# GetTrack and media
# --------------------------------------------------------------------------------------


async def test_get_track_on_a_local_file_and_byte_exact_media(world: World) -> None:
    flac = (await world.listed(""))[0]
    lookup = await world.track(flac["number"], "lookup")
    assert lookup["media"] is None and lookup["title"] == flac["title"]
    assert lookup["artwork_b64"] is None and lookup["artwork_id"] == flac["artwork_id"]
    hit = await world.track(flac["number"], "get_track")
    data = world.files["flac"].read_bytes()
    match = MEDIA_PATH_RE.fullmatch(hit["media"]["path"])
    assert match is not None and match.group(2) == "flac"
    assert hit["media"]["size"] == len(data)
    token = match.group(1)
    # The same file keeps its token.
    assert (await world.track(flac["number"], "get_track"))["media"] == hit["media"]

    full = await world.media(token)
    assert full.status_code == 200 and full.content == data
    assert full.headers["content-length"] == str(len(data))
    assert full.headers["content-type"] == "audio/flac"
    assert full.headers["accept-ranges"] == "bytes"
    size = len(data)
    for header, start, end in [
        ("bytes=0-1023", 0, 1023),
        ("bytes=1000-", 1000, size - 1),
        ("bytes=-500", size - 500, size - 1),
        (f"bytes={size - 1}-{size + 100}", size - 1, size - 1),  # clamped to the file
        ("bytes=4096-8191", 4096, 8191),
    ]:
        part = await world.media(token, headers={"Range": header})
        assert part.status_code == 206, header
        assert part.content == data[start : end + 1], header
        assert part.headers["content-range"] == f"bytes {start}-{end}/{size}"
        assert part.headers["content-length"] == str(end - start + 1)
    # Sequential ranges, the way the edge reads: they add up to the file.
    pieces = []
    for start in range(0, size, 65_536):
        resp = await world.media(token, headers={"Range": f"bytes={start}-{start + 65_535}"})
        pieces.append(resp.content)
    assert b"".join(pieces) == data
    unsatisfiable = await world.media(token, headers={"Range": f"bytes={size}-"})
    assert unsatisfiable.status_code == 416
    assert unsatisfiable.headers["content-range"] == f"bytes */{size}"
    head = await world.client.head(f"/media/{token}")
    assert head.status_code == 200 and head.content == b""
    assert head.headers["content-length"] == str(size)
    # Garbage the server ignores: a 200 with everything.
    assert (await world.media(token, headers={"Range": "bytes=9-3"})).content == data
    assert (await world.media(token, headers={"Range": "items=0-1"})).status_code == 200


async def test_media_tokens_are_only_database_keys(world: World) -> None:
    for token in ("A" * 22, "short", "..%2F..%2Fetc", "x" * 65, "C:%5Chub%5Cx.flac"):
        resp = await world.media(token)
        assert resp.status_code == 404, token
        assert resp.json()["error"]


async def test_media_survives_a_restart(tmp_path: Path) -> None:
    async with bridged(tmp_path) as first:
        mp3 = (await first.listed(""))[1]
        hit = await first.track(mp3["number"], "get_track")
    token = MEDIA_PATH_RE.fullmatch(hit["media"]["path"]).group(1)  # type: ignore[union-attr]
    async with bridged(tmp_path) as second:  # reopened through the LocalResolver
        resp = await second.media(token)
        assert resp.status_code == 200
        assert resp.content == second.files["mp3"].read_bytes()


async def test_a_track_without_audio_goes_to_wanted(world: World) -> None:
    bp = (await world.listed(await world.node_id("beatport/genre:12")))[0]
    wanted_id = await world.node_id(WANTED_REF)
    since = (await world.ok("GET", "/changes?since=0"))["seq"]
    started = time.perf_counter()
    miss = await world.track(bp["number"], "get_track", budget_ms=3000)
    assert time.perf_counter() - started < 1.0
    assert miss["media"] is None and miss["title"] == "Shine On (Extended Mix)"
    ref = await ref_of(world, bp["number"])
    entry = await world.wanted.get(ref)
    assert entry is not None and entry.context == "beatport/genre:12"
    await world.chain.drain(5.0)  # acquisition was queued; no resolver can get it
    job = await world.stack.db.fetchone(
        "SELECT status FROM acquisition_jobs WHERE track_ref = ?", (ref,)
    )
    assert job is not None and job["status"] == "gave_up"
    data = await world.ok("GET", f"/changes?since={since}", budget_ms=2000)
    content = [c for c in data["changes"] if c["kind"] == "content"]
    assert content and wanted_id in content[0]["playlist_ids"]
    assert titles(await world.listed(wanted_id)) == ["Shine On (Extended Mix)"]
    # A lookup never resolves and never queues anything.
    await world.track(bp["number"], "lookup")
    assert (await world.wanted.get(ref)).request_count == 1  # type: ignore[union-attr]


async def test_a_wanted_track_is_acquired_then_loads(world: World) -> None:
    yt = (await world.listed(await world.node_id("youtube/pl:mix")))[0]
    first = await world.track(yt["number"], "get_track")
    assert first["media"] is None  # not yet: Wanted, acquisition queued
    await world.chain.drain(5.0)  # the acquiring resolver "downloads" it
    ref = await ref_of(world, yt["number"])
    entry = await world.wanted.get(ref)
    assert entry is not None and entry.status == "resolved"
    second = await world.track(yt["number"], "get_track")
    match = MEDIA_PATH_RE.fullmatch(second["media"]["path"])
    assert match is not None and match.group(2) == "mp3"
    resp = await world.media(match.group(1))
    assert resp.content == world.files["mp3"].read_bytes()
    assert second["media"]["size"] == len(resp.content)


async def test_a_growing_source_streams_as_its_bytes_arrive(world: World) -> None:
    bp = (await world.listed(await world.node_id("beatport/genre:12")))[0]
    data = bytes(range(256)) * 1024  # 256 KiB
    source = GrowingSource(data)
    GrowingResolver.sources[await ref_of(world, bp["number"])] = source
    hit = await world.track(bp["number"], "get_track")
    assert hit["media"]["size"] == len(data)  # the final size, known up front
    token = MEDIA_PATH_RE.fullmatch(hit["media"]["path"]).group(1)  # type: ignore[union-attr]
    received = bytearray()
    # What the edge sends: a Range from its position to the end of the size it was told.
    stream = world.client.stream("GET", f"/media/{token}", headers={"Range": "bytes=0-"})
    async with asyncio.timeout(3.0):
        resp = await stream.__aenter__()  # the headers come before any byte exists
    try:
        assert source.available == 0
        assert resp.status_code == 206
        assert resp.headers["content-range"] == f"bytes 0-{len(data) - 1}/{len(data)}"
        assert resp.headers["content-length"] == str(len(data))
        chunks = resp.aiter_bytes()
        source.feed(10_000)
        received += await anext(chunks)  # served before the rest exists
        assert 0 < len(received) <= 10_000
        while source.available < len(data):
            source.feed(50_000)
            await asyncio.sleep(0)
        async for chunk in chunks:
            received += chunk
    finally:
        await stream.__aexit__(None, None, None)
    assert bytes(received) == data
    # A ranged read in the middle waits for its bytes too.
    part = await world.media(token, headers={"Range": "bytes=100000-100099"})
    assert part.status_code == 206 and part.content == data[100_000:100_100]
    assert part.headers["content-range"] == f"bytes 100000-100099/{len(data)}"


@pytest.mark.parametrize("fed", [0, 1000], ids=["before the first byte", "mid-body"])
async def test_a_source_that_fails_aborts_the_response(world: World, fed: int) -> None:
    bp = (await world.listed(await world.node_id("beatport/genre:12")))[0]
    source = GrowingSource(b"\x01" * 100_000)
    GrowingResolver.sources[await ref_of(world, bp["number"])] = source
    hit = await world.track(bp["number"], "get_track")
    token = MEDIA_PATH_RE.fullmatch(hit["media"]["path"]).group(1)  # type: ignore[union-attr]
    source.feed(fed)
    with pytest.raises(httpx.HTTPError):  # never a short body that looks complete
        async with world.client.stream("GET", f"/media/{token}") as resp:
            assert resp.status_code == 200  # the headers went out at once
            source.fail()
            async for _chunk in resp.aiter_bytes():
                pass


async def test_artwork_by_id(world: World) -> None:
    rows = await world.listed("")
    ogg = rows[3]  # past the inline rows: the edge asks for it by id
    local = world.providers["local"]
    fetched = local.calls["artwork"]
    pending = ogg["artwork_id"]
    first = await world.get(f"/artwork/{pending}", budget_ms=1000)
    # Not made yet: answered at once, fetched meanwhile; no miss the edge would remember.
    assert first.status_code == 503 and first.headers["retry-after"] == "2"
    assert first.json() == {"error": "artwork not ready yet", "code": "not_ready"}
    await world.artwork.wait_idle(5.0)
    assert local.calls["artwork"] == fetched + 1
    # The next list names the thumbnail by a new id, so a miss the edge cached for the
    # old one never hides it.
    made = (await world.listed(""))[3]["artwork_id"]
    assert made != pending and made.startswith(pending + "-")
    second = await world.get(f"/artwork/{made}", budget_ms=1000)
    assert second.status_code == 200 and second.headers["content-type"] == "image/jpeg"
    assert second.content[:2] == b"\xff\xd8"
    assert local.calls["artwork"] == fetched + 1  # from the cache
    inline = await world.get(f"/artwork/{rows[0]['artwork_id']}")
    assert inline.status_code == 200
    assert inline.content == base64.b64decode(rows[0]["artwork_b64"])
    number = str(ogg["number"])
    digest = made.split("-")[1]
    for unknown in (
        "999999-0123456789ab",  # no such track
        f"{number}-0123456789ab",  # not this track's image
        f"{made}0",  # not this thumbnail
        f"{rows[2]['number']}-{digest}",  # a track without a cover
        number,
        "abc",
        "0",
        "-1",
    ):
        assert (await world.get(f"/artwork/{unknown}")).status_code == 404, unknown


async def test_an_artwork_id_changes_with_the_image(world: World) -> None:
    flac = (await world.listed(""))[0]
    local = world.providers["local"]
    # The provider now names another image for the track: a new cover.
    first, *rest = local.lists["all"]
    new_cover = ArtworkRef(provider="local", key="art:flac-v2")
    local.lists["all"] = [first.model_copy(update={"artwork": new_cover}), *rest]
    await world.registry.invalidate("local")
    now = (await world.listed(""))[0]
    old_match = ARTWORK_ID_RE.fullmatch(flac["artwork_id"])
    new_match = ARTWORK_ID_RE.fullmatch(now["artwork_id"])
    assert old_match is not None and new_match is not None
    assert new_match.group(2) != old_match.group(2)  # another image, another id
    assert (await world.get(f"/artwork/{flac['artwork_id']}")).status_code == 404
    assert (await world.get(f"/artwork/{now['artwork_id']}")).status_code == 200


async def test_a_cover_that_cannot_be_read_gets_no_id(world: World) -> None:
    world.providers["local"].images["art:ogg"] = None
    pending = (await world.listed(""))[3]["artwork_id"]
    assert pending and (await world.get(f"/artwork/{pending}")).status_code == 503  # not yet
    await world.artwork.wait_idle(5.0)
    assert (await world.get(f"/artwork/{pending}")).status_code == 404  # none, for good
    assert (await world.listed(""))[3]["artwork_id"] == ""  # the edge stops asking


async def test_artwork_with_a_wait_allowed(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(BridgeServer, "artwork_wait_s", 2.0)
    async with bridged(tmp_path, config=bridge_config(browse={"artwork_rows": 0})) as w:
        rows = await w.listed("")
        assert all(row["artwork_b64"] is None for row in rows)
        resp = await w.get(f"/artwork/{rows[0]['artwork_id']}", budget_ms=2000)
        assert resp.status_code == 200 and resp.content[:2] == b"\xff\xd8"
        # The edge's budget still bounds the wait.
        gate = asyncio.Event()
        w.providers["local"].gates["artwork"] = gate
        started = time.perf_counter()
        resp = await w.get(f"/artwork/{rows[1]['artwork_id']}", budget_ms=200)
        assert resp.status_code == 503 and time.perf_counter() - started < 0.2 + 0.25
        gate.set()


async def test_loading_is_reported(world: World) -> None:
    flac = (await world.listed(""))[0]
    resp = await world.post("/loading", {"number": flac["number"], "peer": "192.168.1.246:51234"})
    assert resp.status_code == 204 and resp.content == b""
    row = await world.stack.db.fetchone(
        "SELECT peer, method FROM engine_events ORDER BY id DESC LIMIT 1"
    )
    assert row is not None and (row["peer"], row["method"]) == (
        "192.168.1.246:51234",
        "TrackLoading",
    )
    assert (await world.post("/loading", {"number": 999_999})).status_code == 404
    assert (await world.post("/track", {"number": 999_999})).status_code == 404


# --------------------------------------------------------------------------------------
# /changes
# --------------------------------------------------------------------------------------


async def test_changes_handshake_and_timeout(world: World) -> None:
    started = time.perf_counter()
    first = await world.ok("GET", "/changes?since=0", budget_ms=5000)
    assert time.perf_counter() - started < 0.5  # since=0 answers at once
    ChangesResponse.model_validate(first)
    assert first["changes"] == [] and first["seq"] >= 1
    started = time.perf_counter()
    idle = await world.ok("GET", f"/changes?since={first['seq']}", budget_ms=300)
    elapsed = time.perf_counter() - started
    assert idle == {"seq": first["seq"], "changes": []}  # nothing happened: empty on timeout
    assert 0.25 < elapsed < 0.3 + 0.25
    # A core that restarted has a lower seq than the edge's: it answers at once.
    started = time.perf_counter()
    ahead = await world.ok("GET", f"/changes?since={first['seq'] + 100}", budget_ms=5000)
    assert ahead == {"seq": first["seq"], "changes": []}
    assert time.perf_counter() - started < 0.5


async def test_a_change_wakes_a_waiting_poll(world: World) -> None:
    seq = (await world.ok("GET", "/changes?since=0"))["seq"]
    poll = asyncio.ensure_future(world.ok("GET", f"/changes?since={seq}", budget_ms=10_000))
    await asyncio.sleep(0.2)
    assert not poll.done()
    started = time.perf_counter()
    bp = (await world.listed(await world.node_id("beatport/genre:12")))[0]
    await world.track(bp["number"], "get_track")  # a miss: Wanted changes
    data = await asyncio.wait_for(poll, 5.0)
    assert time.perf_counter() - started < 2.0
    assert data["seq"] > seq
    kinds = {c["kind"]: c for c in data["changes"]}
    assert await world.node_id(WANTED_REF) in kinds["content"]["playlist_ids"]
    # Polling again from the new seq returns nothing old.
    wanted_id = await world.node_id(WANTED_REF)
    later = await world.ok("GET", f"/changes?since={data['seq']}", budget_ms=1000)
    assert all(wanted_id not in c["playlist_ids"] for c in later["changes"])


async def test_a_rescan_announces_the_collection(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(ProviderRegistry, "notify_coalesce_s", 0.01)
    seq = (await world.ok("GET", "/changes?since=0"))["seq"]
    notify = world.providers["local"].ctx.notify_changed
    assert notify is not None
    notify()  # what the Local provider calls after a rescan
    data = await world.ok("GET", f"/changes?since={seq}", budget_ms=3000)
    content = [c for c in data["changes"] if c["kind"] == "content"]
    assert content and "0" in content[0]["playlist_ids"]  # "0": Engine's collection view
    assert await world.node_id("local/all") in content[0]["playlist_ids"]


async def test_stopping_the_bridge_ends_long_polls(tmp_path: Path) -> None:
    async with bridged(tmp_path) as w:
        seq = (await w.ok("GET", "/changes?since=0"))["seq"]
        poll = asyncio.ensure_future(w.get(f"/changes?since={seq}", budget_ms=20_000))
        await asyncio.sleep(0.2)
        started = time.perf_counter()
        await w.server.stop()
        resp = await asyncio.wait_for(poll, 5.0)
        assert resp.status_code == 200 and resp.json()["changes"] == []
        assert time.perf_counter() - started < 2.0


async def test_change_log_numbers_and_coalesces() -> None:
    log = ChangeLog(keep=3)
    assert log.seq == 1
    assert await log.poll(0, 5.0) == (1, [])
    log.append(ChangeBatch(playlist_ids=("7",)))
    log.append(ChangeBatch(hierarchy_changed=True, playlist_ids=("7", "8")))
    log.append(ChangeBatch(track_ids=("42", "x")))
    seq, changes = await log.poll(1, 5.0)
    assert seq == 4
    assert [c.model_dump() for c in changes] == [
        {"kind": "hierarchy", "playlist_ids": [], "numbers": []},
        {"kind": "content", "playlist_ids": ["7", "8"], "numbers": []},
        {"kind": "tracks", "playlist_ids": [], "numbers": [42]},
    ]
    assert (await log.poll(3, 5.0))[1] == to_changes([ChangeBatch(track_ids=("42",))])
    # Entries the log no longer keeps: the edge must reload everything.
    log.append(ChangeBatch(playlist_ids=("9",)))
    log.append(ChangeBatch(playlist_ids=("10",)))
    seq, changes = await log.poll(1, 5.0)
    assert seq == 6 and changes[0].kind == "hierarchy"
    assert changes[1].playlist_ids == ["9", "10"]
    waiter = asyncio.ensure_future(log.poll(6, 5.0))
    await asyncio.sleep(0.01)
    log.close()
    assert await asyncio.wait_for(waiter, 1.0) == (6, [])
    assert await log.poll(6, 5.0) == (6, [])  # closed: no more waiting


@pytest.mark.parametrize(
    ("header", "expected"),
    [
        (None, None),
        ("", None),
        ("bytes=0-99", (0, 99)),
        ("bytes=100-", (100, 999)),
        ("bytes=-100", (900, 999)),
        ("bytes=-5000", (0, 999)),
        ("bytes=900-5000", (900, 999)),
        ("bytes=999-999", (999, 999)),
        ("bytes=1000-", "unsatisfiable"),
        ("bytes=-0", "unsatisfiable"),
        ("bytes=5-1", None),
        ("bytes=0-1,5-9", None),
        ("items=0-9", None),
        ("bytes=abc", None),
        ("bytes=-", None),
        (" BYTES = 0-9 ", (0, 9)),
        ("bytes=" + "9" * 40 + "-", "unsatisfiable"),
    ],
)
def test_parse_range(header: str | None, expected: Any) -> None:
    assert parse_range(header, 1000) == expected


def test_edge_environment_follows_the_process_contract() -> None:
    config = HubConfig.model_validate(
        {
            "server": {
                "display_name": "Booth",
                "bind_ip": "192.168.1.50",
                "allow_clients": ["192.168.1.0/24", "10.0.0.0/8"],
            }
        }
    )
    server = BridgeServer(object(), config=config, token="t0k3n")  # type: ignore[arg-type]
    env = edge_environment(
        server, config, edge_id="5fe8f859-5b7b-4884-a459-ee28e0a8afef", ports="0,0,-1"
    )
    assert env == {
        "HUB_BRIDGE_URL": "http://127.0.0.1:0",
        "HUB_BRIDGE_TOKEN": "t0k3n",
        "HUB_EDGE_NAME": "Booth",
        "HUB_EDGE_ID": "5fe8f859-5b7b-4884-a459-ee28e0a8afef",
        "HUB_EDGE_VERSION": "1.0.0",
        "HUB_EDGE_BIND": "192.168.1.50",
        "HUB_EDGE_ALLOW": "192.168.1.0/24,10.0.0.0/8",
        "HUB_EDGE_LOG": "json",
        "HUB_EDGE_PORTS": "0,0,-1",
        # The core's deadlines (2.5 s) plus room for the rows.
        "HUB_EDGE_CAPS_MS": "search=3000,filters=3000,list=4000",
        "HUB_EDGE_WRITE_BACK": "1",
    }
    defaults = edge_environment(server, HubConfig(), edge_id="x", base={"PATH": "p"})
    assert defaults["HUB_EDGE_BIND"] == "" and defaults["HUB_EDGE_ALLOW"] == ""
    assert defaults["PATH"] == "p" and "HUB_EDGE_PORTS" not in defaults
    assert len(BridgeServer(object(), config=config).token) >= 32  # type: ignore[arg-type]


def test_bridge_tracks_never_leak_invalid_text() -> None:
    from hub.bridge.models import bridge_track
    from hub.core.models import TrackView

    view = TrackView(
        wire_id="12",
        ref="youtube:x",
        title="Bad\ud800Title",
        artist=None,
        key_index=None,
        rating=250,
    )
    track = bridge_track(view)
    json.dumps(track.model_dump(), ensure_ascii=False).encode("utf-8")
    assert track.title == "Bad�Title" and track.artist == "" and track.key == -1
    assert track.rating == 0 and track.bpm is None and track.media is None


# --------------------------------------------------------------------------------------
# Example payloads for the Go side (tests/fixtures/bridge)
# --------------------------------------------------------------------------------------

FIXTURE_MODELS: dict[str, type[Any]] = {
    "info.json": InfoResponse,
    "playlists.json": PlaylistsResponse,
    "list.json": TracksResponse,
    "search.json": TracksResponse,
    "filters.json": FiltersResponse,
    "track_hit.json": TrackResponse,
    "track_miss.json": TrackResponse,
    "changes.json": ChangesResponse,
}


def _shape(value: Any) -> Any:
    """The JSON types of a payload, for comparing a live answer with a fixture."""
    if isinstance(value, dict):
        return {key: _shape(item) for key, item in sorted(value.items())}
    if isinstance(value, list):
        return [_shape(value[0])] if value else []
    return type(value).__name__


@pytest.mark.parametrize("name", sorted(FIXTURE_MODELS))
def test_fixture_payloads_are_valid(name: str) -> None:
    data = json.loads((FIXTURES / name).read_text(encoding="utf-8"))
    FIXTURE_MODELS[name].model_validate(data)
    tracks = data.get("tracks") or ([data["track"]] if "track" in data else [])
    for track in tracks:
        assert set(track) == set(BridgeTrack.model_fields)
        assert -1 <= track["key"] <= 23 and 0 <= track["rating"] <= 100
        assert track["artwork_id"] == "" or ARTWORK_ID_RE.fullmatch(track["artwork_id"])
        if track["artwork_b64"] is not None:
            assert base64.b64decode(track["artwork_b64"])[:2] == b"\xff\xd8"
            assert ARTWORK_ID_RE.fullmatch(track["artwork_id"]).group(3)  # type: ignore[union-attr]
    if name == "track_hit.json":
        assert MEDIA_PATH_RE.fullmatch(data["track"]["media"]["path"])
    if name == "track_miss.json":
        assert data["track"]["media"] is None
    if name == "filters.json":
        assert all(k.isdigit() and int(k) < 24 for k in data["keys"])
        assert all(b.isdigit() for b in data["bpms"])
    if name == "changes.json":
        assert {c["kind"] for c in data["changes"]} <= {"hierarchy", "content", "tracks"}


async def test_fixture_payloads_match_live_answers(world: World) -> None:
    """The committed examples have the same shape as what the bridge answers now."""
    await search(world, {"text": "shine on"})  # Search History gets an entry
    live = {
        "info.json": await world.ok("GET", "/info"),
        "playlists.json": await world.ok("GET", "/playlists"),
        "list.json": await world.ok("POST", "/list", {"id": ""}),
        "search.json": await world.ok("POST", "/search", {"text": "shine on"}),
        "filters.json": await world.ok("POST", "/filters", {"text": "shine on"}),
    }
    flac = live["list.json"]["tracks"][0]
    live["track_hit.json"] = await world.ok(
        "POST", "/track", {"number": flac["number"], "purpose": "get_track"}
    )
    for name, answer in live.items():
        fixture = json.loads((FIXTURES / name).read_text(encoding="utf-8"))
        if name in ("list.json", "search.json"):
            # Rows differ in which optional fields are set; compare a fully set row.
            assert set(answer["tracks"][0]) == set(fixture["tracks"][0]), name
        else:
            assert _shape(answer) == _shape(fixture), name


# --------------------------------------------------------------------------------------
# Dropped requests, late lists, filters that never fail
# --------------------------------------------------------------------------------------


async def test_filters_never_fail(world: World, monkeypatch: pytest.MonkeyPatch) -> None:
    async def broken(*_args: Any, **_kw: Any) -> Any:
        raise RuntimeError("bug")

    monkeypatch.setattr(world.core, "search_filters", broken)
    data = await world.ok("POST", "/filters", {"text": "tone"}, budget_ms=1000)
    assert data == {"genres": [], "artists": [], "albums": [], "bpms": [], "keys": []}

    async def slow(*_args: Any, **_kw: Any) -> Any:
        await asyncio.sleep(5)

    monkeypatch.setattr(world.core, "search_filters", slow)
    started = time.perf_counter()
    data = await world.ok("POST", "/filters", {"text": "tone"}, budget_ms=200)
    assert data["genres"] == []
    # At the budget itself: the edge gives up only 0.25 s after it.
    assert time.perf_counter() - started < 0.2 + 0.1


async def test_a_dropped_search_stops_and_a_dropped_get_track_finishes(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    cancelled = asyncio.Event()

    async def slow_search(*_args: Any, **_kw: Any) -> list[Any]:
        try:
            await asyncio.sleep(10)
        except asyncio.CancelledError:
            cancelled.set()
            raise
        return []

    monkeypatch.setattr(world.core, "search", slow_search)
    with pytest.raises(httpx.TimeoutException):  # the player typed on: the edge drops it
        await world.client.post(
            "/search", json={"text": "da"}, headers={BUDGET_HEADER: "5000"}, timeout=0.2
        )
    await asyncio.wait_for(cancelled.wait(), 3.0)

    finished = asyncio.Event()
    real = world.core.track_detail

    async def slow_track(*args: Any, **kw: Any) -> Any:
        await asyncio.sleep(0.4)
        try:
            return await real(*args, **kw)
        finally:
            finished.set()

    monkeypatch.setattr(world.core, "track_detail", slow_track)
    rows = await world.listed("")
    with pytest.raises(httpx.TimeoutException):
        await world.client.post(
            "/track",
            json={"number": int(rows[0]["number"]), "purpose": "get_track"},
            headers={BUDGET_HEADER: "3000"},
            timeout=0.1,
        )
    await asyncio.wait_for(finished.wait(), 3.0)  # GetTrack's work is never cut short


async def test_a_list_the_backstop_answered_empty_is_announced_when_it_lands(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(BridgeServer, "backstop_grace_s", 0.05)
    views = await world.core.list_tracks(None, budget_s=5.0)
    assert views

    async def slow_list(*_args: Any, **_kw: Any) -> list[Any]:
        await asyncio.sleep(0.4)
        return views

    seq = (await world.ok("GET", "/changes?since=0"))["seq"]
    monkeypatch.setattr(world.core, "list_tracks", slow_list)
    assert await world.listed("", budget_ms=100) == []
    changes = await world.ok("GET", f"/changes?since={seq}", budget_ms=3000)
    assert {"kind": "content", "playlist_ids": ["0"]} in [
        {k: v for k, v in c.items() if v} for c in changes["changes"]
    ]
