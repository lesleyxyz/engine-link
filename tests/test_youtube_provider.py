"""YouTube provider: search, history, browse, artwork, failure drills and health.

The two unofficial libraries are replaced at their factories (``create_client`` for
ytmusicapi, ``create_ydl`` for yt-dlp) by fakes that replay outputs recorded from real
calls on 2026-10-24 (``tests/fixtures/youtube``: ytmusicapi 1.12.3, yt-dlp 2026.10.21,
trimmed to 5 results, yt-dlp's internal ``__*`` keys removed; nothing personal is in them
because both libraries ran unauthenticated). Tests marked ``live`` hit the real services.
"""

from __future__ import annotations

import asyncio
import copy
import http.server
import importlib.metadata
import json
import locale
import logging
import socket
import threading
import tomllib
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator
from typing import Any

import httpx
import pytest
import respx
from pydantic import ValidationError

from hub.core.models import (
    ArtworkRef,
    Capability,
    HealthStatus,
    Node,
    PageRequest,
    SearchQuery,
    Track,
)
from hub.core.text import normalize_query
from hub.providers.base import NotFound, Provider, ProviderUnavailable
from hub.providers.youtube import YouTubeConfig, YouTubeProvider, ytdlp_backend, ytmusic_backend
from hub.providers.youtube import provider as yt_provider
from hub.providers.youtube.provider import parse_playlist_id
from hub.providers.youtube.ytdlp_backend import YtDlpBackend, entries_to_tracks
from hub.providers.youtube.ytmusic_backend import (
    VIDEO_ID_RE,
    YTMusicBackend,
    _preserving_locale,
    make_session,
    songs_to_tracks,
)
from tests.conftest import FIXTURES
from tests.fakes import FakeClock, MemoryCache, PassthroughHttp, make_provider_context

YT_FIXTURES = FIXTURES / "youtube"
DAFT = "daft punk one more time"
COLA = "camelphat cola"
DISCOVERY = "OLAK5uy_mz6eafmqdRHSaR4IwG0ll6J6rgv0_ZpGw"
PLAYLIST_URL = "https://www.youtube.com/playlist?list="


def load(name: str) -> Any:
    return json.loads((YT_FIXTURES / name).read_text(encoding="utf-8"))


def q(text: str, limit: int = 50) -> SearchQuery:
    return SearchQuery(text=text, normalized=normalize_query(text), limit=limit)


# --------------------------------------------------------------------------------------
# Replay fakes
# --------------------------------------------------------------------------------------


class DownloadError(Exception):
    """Named like yt-dlp's error so health reasons read the same."""


class Gate:
    """Holds a fake library call in its worker thread until released."""

    def __init__(self) -> None:
        self.entered = threading.Event()
        self._open = threading.Event()

    def wait(self) -> None:
        self.entered.set()
        self._open.wait(5.0)  # safety net: never hang the suite

    def release(self) -> None:
        self._open.set()


class FakeYTMusic:
    def __init__(self, replay: Replay, language: str, session: Any) -> None:
        self.replay = replay
        self.language = language
        self.session = session

    @property
    def base_headers(self) -> dict[str, str]:
        """ytmusicapi fetches its visitor id here on first use: the warm-up's call."""
        replay = self.replay
        replay.warmups += 1
        if replay.warm_gate is not None:
            replay.warm_gate.wait()
        if replay.warm_error is not None:
            raise replay.warm_error
        return {"X-Goog-Visitor-Id": "fake"}

    def search(self, query: str, filter: str | None = None, limit: int = 20, **_: Any) -> Any:
        replay = self.replay
        replay.ytmusic_calls.append({"query": query, "filter": filter, "limit": limit})
        if replay.ytmusic_gate is not None:
            replay.ytmusic_gate.wait()
        if replay.ytmusic_error is not None:
            raise replay.ytmusic_error
        return copy.deepcopy(replay.songs.get(normalize_query(query), replay.default_songs))


class FakeYDL:
    def __init__(self, replay: Replay, params: dict[str, Any]) -> None:
        self.replay = replay
        self.params = params
        self.closed = False

    def __enter__(self) -> FakeYDL:
        return self

    def __exit__(self, *exc: object) -> None:
        self.closed = True

    def extract_info(self, url: str, download: bool = True) -> Any:
        replay = self.replay
        replay.ytdlp_calls.append({"url": url, "download": download, "params": self.params})
        if replay.ytdlp_gate is not None:
            replay.ytdlp_gate.wait()
        if replay.ytdlp_error is not None:
            raise replay.ytdlp_error
        if url.startswith("ytsearch"):
            query = url.split(":", 1)[1]
            return copy.deepcopy(replay.videos.get(normalize_query(query), replay.default_videos))
        if url.startswith(PLAYLIST_URL):
            playlist_id = url[len(PLAYLIST_URL) :]
            if playlist_id not in replay.playlists:
                raise DownloadError(
                    f"ERROR: [youtube:tab] {playlist_id}: YouTube said: The playlist does not exist."
                )
            return copy.deepcopy(replay.playlists[playlist_id])
        raise AssertionError(f"unexpected yt-dlp URL {url}")


class Replay:
    def __init__(self) -> None:
        self.default_songs: list[dict[str, Any]] = load("ytmusic_search_daft_punk.json")["results"]
        self.default_videos: dict[str, Any] = load("ytdlp_search_daft_punk.json")
        self.songs = {
            normalize_query(DAFT): self.default_songs,
            normalize_query(COLA): load("ytmusic_search_camelphat_cola.json")["results"],
        }
        self.videos = {
            normalize_query(DAFT): self.default_videos,
            normalize_query(COLA): load("ytdlp_search_camelphat_cola.json"),
        }
        self.playlists: dict[str, Any] = {DISCOVERY: load("ytdlp_playlist.json")}
        self.ytmusic_calls: list[dict[str, Any]] = []
        self.ytdlp_calls: list[dict[str, Any]] = []
        self.ytmusic_error: BaseException | None = None
        self.ytdlp_error: BaseException | None = None
        self.ytmusic_gate: Gate | None = None
        self.ytdlp_gate: Gate | None = None
        self.warmups = 0
        self.warm_gate: Gate | None = None
        self.warm_error: BaseException | None = None
        self.clients: list[FakeYTMusic] = []

    def create_client(self, language: str, session: Any) -> FakeYTMusic:
        client = FakeYTMusic(self, language, session)
        self.clients.append(client)
        return client

    def create_ydl(self, params: dict[str, Any]) -> FakeYDL:
        return FakeYDL(self, params)


@pytest.fixture
def replay(monkeypatch: pytest.MonkeyPatch) -> Iterator[Replay]:
    fake = Replay()
    monkeypatch.setattr(ytmusic_backend, "create_client", fake.create_client)
    monkeypatch.setattr(ytdlp_backend, "create_ydl", fake.create_ydl)
    yield fake
    for gate in (fake.ytmusic_gate, fake.ytdlp_gate, fake.warm_gate):
        if gate is not None:
            gate.release()


@pytest.fixture
def clock() -> FakeClock:
    return FakeClock()


Factory = Callable[..., Awaitable[YouTubeProvider]]


@pytest.fixture
async def make(tmp_path: Any, clock: FakeClock) -> AsyncIterator[Factory]:
    providers: list[YouTubeProvider] = []
    clients: list[PassthroughHttp] = []

    async def factory(*, cache: MemoryCache | None = None, **config: Any) -> YouTubeProvider:
        config.setdefault("warm_up", False)  # the warm-up tests turn it on
        client = PassthroughHttp(httpx.AsyncClient())
        clients.append(client)
        ctx = make_provider_context(
            "youtube",
            YouTubeConfig.model_validate(config),
            tmp_path / "youtube",
            http=client,
            cache=cache,
            clock=clock,
        )
        provider = YouTubeProvider()
        await provider.start(ctx)
        providers.append(provider)
        return provider

    yield factory
    for provider in providers:
        await provider.stop()
    for client in clients:
        await client.aclose()


async def wait_until(predicate: Callable[[], Awaitable[bool] | bool], timeout: float = 3.0) -> None:
    loop = asyncio.get_running_loop()
    end = loop.time() + timeout
    while loop.time() < end:
        result = predicate()
        if isinstance(result, Awaitable):
            result = await result
        if result:
            return
        await asyncio.sleep(0.01)
    raise AssertionError("condition not met in time")


def thumb(item: dict[str, Any], width: int) -> str:
    return next(t["url"] for t in item["thumbnails"] if t.get("width") == width)


# --------------------------------------------------------------------------------------
# Contract and config
# --------------------------------------------------------------------------------------


def test_provider_declares_the_contract() -> None:
    provider = YouTubeProvider()
    assert isinstance(provider, Provider)
    assert (provider.id, provider.title, provider.tag) == ("youtube", "YouTube", "YT")
    assert provider.capabilities == frozenset(
        {Capability.SEARCH, Capability.BROWSE, Capability.ARTWORK}
    )
    assert YouTubeProvider.default_rate_limit_per_s == 2.0
    assert YouTubeProvider.config_model is YouTubeConfig
    entry = next(
        (e for e in importlib.metadata.entry_points(group="hub.providers") if e.name == "youtube"),
        None,
    )
    if entry is not None:  # present when the project is installed into the venv
        assert entry.value == "hub.providers.youtube:YouTubeProvider"
        assert entry.load() is YouTubeProvider


def test_importing_the_provider_does_not_load_the_backends() -> None:
    import subprocess
    import sys

    code = (
        "import sys, hub.providers.youtube;"
        "print(sorted(m for m in ('ytmusicapi', 'yt_dlp', 'requests') if m in sys.modules))"
    )
    out = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=True)
    assert out.stdout.strip() == "[]"


def test_config_defaults() -> None:
    cfg = YouTubeConfig()
    assert cfg.enabled
    assert cfg.backends == ["ytmusic", "ytdlp"]
    assert cfg.playlists == []
    assert (cfg.search_limit, cfg.ytdlp_search_count, cfg.history_size) == (20, 15, 50)
    assert cfg.search_timeout_s == 8.0
    assert (cfg.language, cfg.force_ipv4) == ("en", False)
    assert (cfg.warm_up, cfg.ytdlp_soft_wait_s) == (True, 1.8)
    # The registry's per-call ceiling leaves room for the slowest backend.
    assert cfg.timeout_s == 10.0
    assert YouTubeConfig(timeout_s=4.0).timeout_s == 4.0


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("PLabc123", "PLabc123"),
        ("https://www.youtube.com/playlist?list=PLabc123", "PLabc123"),
        ("https://music.youtube.com/playlist?list=OLAK5uy_x-Y_z", "OLAK5uy_x-Y_z"),
        ("https://www.youtube.com/watch?v=dQw4w9WgXcQ&list=PLabc123&index=2", "PLabc123"),
        ("https://youtu.be/dQw4w9WgXcQ?list=PLabc123", "PLabc123"),
        ("https://m.youtube.com/playlist?list=PLabc123", "PLabc123"),
        ("youtube.com/playlist?list=PLabc123", "PLabc123"),
        ("https://music.youtube.com/browse/VLPLabc123", "PLabc123"),
        ("  PLabc123  ", "PLabc123"),
        ("https://example.com/playlist?list=PLabc123", None),
        ("https://www.youtube.com/watch?v=dQw4w9WgXcQ", None),
        ("https://www.youtube.com/playlist?list=bad id", None),
        ("not a playlist", None),
        ("", None),
    ],
)
def test_parse_playlist_id(value: str, expected: str | None) -> None:
    assert parse_playlist_id(value) == expected


def test_config_playlists_accept_urls_ids_and_tables() -> None:
    data = tomllib.loads(
        """
        [providers.youtube]
        backends = ["ytdlp", "ytdlp"]
        force_ipv4 = true
        playlists = [
          "PLa1",
          { url = "https://music.youtube.com/playlist?list=PLb2", title = "  Peak   time " },
          "https://youtu.be/dQw4w9WgXcQ?list=PLa1",
        ]
        """
    )
    cfg = YouTubeConfig.model_validate(data["providers"]["youtube"])
    assert cfg.backends == ["ytdlp"]
    assert cfg.force_ipv4 is True
    assert [(p.playlist_id, p.title) for p in cfg.playlists] == [
        ("PLa1", None),
        ("PLb2", "Peak time"),
    ]


@pytest.mark.parametrize(
    "bad",
    [
        {"playlists": ["https://example.com/x"]},
        {"playlists": [{"url": "PLa1", "name": "typo"}]},
        {"backends": ["dataapi"]},
        {"search_limit": 0},
        {"search_timeout_s": 0},
        {"history_size": 0},
        {"unknown_key": 1},
    ],
)
def test_config_rejects_bad_values(bad: dict[str, Any]) -> None:
    with pytest.raises(ValidationError):
        YouTubeConfig.model_validate(bad)


# --------------------------------------------------------------------------------------
# Search
# --------------------------------------------------------------------------------------


async def test_search_merges_songs_first_then_new_videos(make: Factory, replay: Replay) -> None:
    yt = await make(search_limit=5, ytdlp_search_count=5)
    page = await yt.search(q(DAFT))

    assert not page.partial and page.cache_ttl_s is None
    # fa5IWHDbftI is both a YouTube Music song and a search video: listed once, as a song.
    assert [t.key for t in page.tracks] == [
        "wU26xVT_vBU",
        "fa5IWHDbftI",
        "AIKwmk4mnNw",
        "cfH0T46sjRk",
        "puph62NgDVM",
        "FGBhQbmPwH8",
        "A2VpR8HahKc",
        "hVrVPBLqGfQ",
        "bmjsUsS8QuM",
    ]
    assert [t.extras["source"] for t in page.tracks] == ["ytmusic"] * 5 + ["ytdlp"] * 4
    assert all(t.provider == "youtube" and not t.playable for t in page.tracks)

    raw_song = replay.default_songs[0]
    assert page.tracks[0] == Track(
        provider="youtube",
        key="wU26xVT_vBU",
        title="One More Time",
        mix="Radio Edit",
        artists=["Daft Punk"],
        album="One More Time",
        duration_ms=321_000,
        artwork=ArtworkRef(
            provider="youtube",
            key="wU26xVT_vBU",
            url=thumb(raw_song, 60).replace("=w60-h60-", "=w226-h226-"),
        ),
        web_url="https://music.youtube.com/watch?v=wU26xVT_vBU",
        extras={"source": "ytmusic", "explicit": False},
    )
    featured = page.tracks[2]
    assert (featured.title, featured.artists) == (
        "One More Time",
        ["Robin Schulz", "Felix Jaehn", "Alida"],
    )

    raw_video = replay.default_videos["entries"][0]
    assert page.tracks[5] == Track(
        provider="youtube",
        key="FGBhQbmPwH8",
        title="One More Time",
        artists=["Daft Punk"],
        duration_ms=322_000,
        artwork=ArtworkRef(provider="youtube", key="FGBhQbmPwH8", url=thumb(raw_video, 360)),
        web_url="https://www.youtube.com/watch?v=FGBhQbmPwH8",
        extras={"source": "ytdlp", "channel": "Daft Punk"},
    )
    lyrics, twelve = page.tracks[7], page.tracks[8]
    assert (lyrics.artists, lyrics.title) == (["Daft Punk"], "One More Time")
    assert lyrics.extras["channel"] == "PitchPerfect Channel"
    assert (twelve.title, twelve.mix, twelve.artists) == ("One More Time", "12 Mix", ["Daft Punk"])


async def test_search_calls_each_library_the_documented_way(make: Factory, replay: Replay) -> None:
    yt = await make(search_limit=5, ytdlp_search_count=7, language="nl")
    await yt.search(q(DAFT))

    assert replay.ytmusic_calls == [{"query": DAFT, "filter": "songs", "limit": 5}]
    (client,) = replay.clients
    assert client.language == "nl"
    assert client.session.default_timeout == (5.0, 8.0)

    (call,) = replay.ytdlp_calls
    assert call["url"] == f"ytsearch7:{DAFT}" and call["download"] is False
    params = call["params"]
    assert params["quiet"] is True and params["skip_download"] is True
    assert params["extract_flat"] is True
    assert params["socket_timeout"] == 8.0
    assert "format" not in params and "source_address" not in params
    assert params["cachedir"] is False
    logger = params["logger"]
    for method in ("debug", "info", "warning", "error"):
        getattr(logger, method)("message")  # silent, never raises


async def test_search_parses_real_dj_video_titles(make: Factory, replay: Replay) -> None:
    yt = await make()
    page = await yt.search(q(COLA))
    by_key = {t.key: t for t in page.tracks}
    # o5PVzsGRbm8 ("Cola" by CamelPhat) comes from both backends; the song wins.
    assert by_key["o5PVzsGRbm8"].extras["source"] == "ytmusic"
    assert [t.key for t in page.tracks].count("o5PVzsGRbm8") == 1
    quoted = by_key["qke-jOUqSXU"]  # "Camelphat & Elderbrook ‘Cola’" on Defected Records
    assert (quoted.artists, quoted.title, quoted.mix) == (["Camelphat", "Elderbrook"], "Cola", None)
    official = by_key["LcNXG-6SqWA"]  # "CamelPhat & Elderbrook 'Cola' (Official Video)"
    assert (official.artists, official.title) == (["CamelPhat", "Elderbrook"], "Cola")
    remix = next(t for t in page.tracks if t.key == "rijxNPxpxIQ")
    assert (remix.title, remix.mix) == ("Cola", "ARTBAT Extended Remix")


async def test_search_respects_limits(make: Factory, replay: Replay) -> None:
    yt = await make(search_limit=2, ytdlp_search_count=3)
    page = await yt.search(q(DAFT))
    # ytmusicapi returns a whole page (20 rows) whatever the limit: the backend truncates.
    assert [t.key for t in page.tracks] == [
        "wU26xVT_vBU",
        "fa5IWHDbftI",
        "FGBhQbmPwH8",
        "A2VpR8HahKc",
    ]
    assert replay.ytdlp_calls[-1]["url"] == f"ytsearch3:{DAFT}"
    capped = await yt.search(q(DAFT, limit=3))
    assert len(capped.tracks) == 3


async def test_empty_query_calls_nothing(make: Factory, replay: Replay) -> None:
    yt = await make()
    page = await yt.search(SearchQuery(text="   ", normalized=""))
    assert page.tracks == []
    assert replay.ytmusic_calls == [] and replay.ytdlp_calls == []


async def test_search_remembers_query_and_results(
    make: Factory, replay: Replay, clock: FakeClock
) -> None:
    cache = MemoryCache(clock)
    yt = await make(cache=cache)
    page = await yt.search(q("Daft Punk   One More Time"))

    value, expires = cache.data["q:" + DAFT]
    assert value == {"text": "Daft Punk One More Time", "at": clock.time()}
    assert expires - clock.time() == 30 * 24 * 3600
    dumps, expires = cache.data["r:" + DAFT]
    assert expires - clock.time() == 24 * 3600
    json.dumps(dumps)  # JSON-serializable, as the persistent cache requires
    assert [Track.model_validate(d) for d in dumps] == page.tracks


async def test_empty_results_are_not_remembered(
    make: Factory, replay: Replay, clock: FakeClock
) -> None:
    cache = MemoryCache(clock)
    yt = await make(cache=cache)
    replay.songs[normalize_query("zzzz nothing")] = []
    replay.videos[normalize_query("zzzz nothing")] = {"_type": "playlist", "entries": []}
    page = await yt.search(q("zzzz nothing"))
    assert page.tracks == [] and not page.partial
    assert await cache.keys("q:") == []


async def test_ytmusic_client_is_created_lazily_once(make: Factory, replay: Replay) -> None:
    yt = await make()
    assert replay.clients == []  # start() does no I/O
    await yt.search(q(DAFT))
    await yt.search(q(COLA))
    assert len(replay.clients) == 1


async def test_ytmusic_client_is_rebuilt_after_a_failure(
    make: Factory, replay: Replay, clock: FakeClock
) -> None:
    yt = await make()
    replay.ytmusic_error = RuntimeError("visitor id fetch failed")
    await yt.search(q(DAFT))
    replay.ytmusic_error = None
    clock.advance(60)
    page = await yt.search(q(DAFT))
    assert not page.partial
    assert len(replay.clients) == 2


# --------------------------------------------------------------------------------------
# Warm-up and the yt-dlp soft wait
# --------------------------------------------------------------------------------------


async def test_start_warms_the_ytmusic_client_in_the_background(
    make: Factory, replay: Replay
) -> None:
    gate = replay.warm_gate = Gate()
    yt = await make(warm_up=True)  # returns while the warm-up is still held up
    await asyncio.to_thread(gate.entered.wait, 3.0)
    assert replay.warmups == 1 and replay.ytmusic_calls == []
    gate.release()
    await wait_until(lambda: not yt._chores)
    page = await yt.search(q(DAFT))
    assert page.tracks and not page.partial
    assert len(replay.clients) == 1  # the search used the warmed client
    assert replay.warmups == 1


async def test_a_failed_warm_up_is_ignored(
    make: Factory, replay: Replay, caplog: pytest.LogCaptureFixture
) -> None:
    replay.warm_error = RuntimeError("visitor id fetch failed")
    with caplog.at_level("DEBUG"):
        yt = await make(warm_up=True)
        await wait_until(lambda: not yt._chores)
    assert "ytmusic warm-up failed: RuntimeError" in caplog.text
    assert not [r for r in caplog.records if r.levelno >= logging.WARNING]
    assert (await yt.health()).status == HealthStatus.OK  # not counted as a failure
    replay.warm_error = None
    page = await yt.search(q(DAFT))
    assert page.tracks and not page.partial
    assert len(replay.clients) == 2  # the half-made client was dropped


async def test_no_warm_up_when_off_or_without_ytmusic(make: Factory, replay: Replay) -> None:
    await make(warm_up=False)
    await make(warm_up=True, backends=["ytdlp"])
    await asyncio.sleep(0.05)
    assert replay.warmups == 0 and replay.clients == []


async def test_stop_cancels_a_warm_up_in_flight(make: Factory, replay: Replay) -> None:
    gate = replay.warm_gate = Gate()
    yt = await make(warm_up=True)
    await asyncio.to_thread(gate.entered.wait, 3.0)
    await yt.stop()
    assert yt._chores == set()


async def test_a_slow_ytdlp_does_not_hold_up_the_songs(
    make: Factory, replay: Replay, clock: FakeClock
) -> None:
    cache = MemoryCache(clock)
    yt = await make(cache=cache, ytdlp_soft_wait_s=0.2)
    gate = replay.ytdlp_gate = Gate()
    loop = asyncio.get_running_loop()
    started = loop.time()
    page = await yt.search(q(DAFT))
    assert loop.time() - started < 1.0
    assert page.partial and page.cache_ttl_s == yt_provider.LATE_TTL_S
    assert {t.extras["source"] for t in page.tracks} == {"ytmusic"}
    assert yt._chores  # the video search runs on

    gate.release()
    await wait_until(lambda: not yt._chores)
    stored = [Track.model_validate(d) for d in cache.data["r:" + DAFT][0]]
    assert stored[:5] == page.tracks  # the songs, then the new videos
    assert {t.extras["source"] for t in stored[5:]} == {"ytdlp"}
    assert (await yt.health()).status == HealthStatus.OK  # slow is not failing

    # Slow again: the songs come with the videos stored last time.
    replay.ytdlp_gate = Gate()
    clock.advance(120)
    again = await yt.search(q(DAFT))
    assert again.partial and [t.key for t in again.tracks] == [t.key for t in stored]
    replay.ytdlp_gate.release()
    await wait_until(lambda: not yt._chores)


async def test_ytdlp_is_waited_for_when_it_is_quick_or_ytmusic_has_nothing(
    make: Factory, replay: Replay
) -> None:
    yt = await make(ytdlp_soft_wait_s=0.5)
    full = await yt.search(q(DAFT))
    assert not full.partial and full.cache_ttl_s is None
    assert {t.extras["source"] for t in full.tracks} == {"ytmusic", "ytdlp"}

    # YouTube Music failed: the videos are all there is, so they are waited for.
    replay.ytmusic_error = RuntimeError("YouTube Music changed something")
    gate = replay.ytdlp_gate = Gate()
    loop = asyncio.get_running_loop()
    loop.call_later(0.8, gate.release)
    page = await yt.search(q(COLA))
    assert {t.extras["source"] for t in page.tracks} == {"ytdlp"}
    assert page.cache_ttl_s == yt_provider.PARTIAL_TTL_S


async def test_a_cancelled_search_cancels_both_backend_calls(make: Factory, replay: Replay) -> None:
    yt = await make()
    gate = replay.ytdlp_gate = Gate()
    search = asyncio.create_task(yt.search(q(DAFT)))
    await asyncio.to_thread(gate.entered.wait, 3.0)
    search.cancel()
    with pytest.raises(asyncio.CancelledError):
        await search
    assert yt._chores == set()  # nothing left to store
    gate.release()


# --------------------------------------------------------------------------------------
# Search history and the Searches folder
# --------------------------------------------------------------------------------------


async def test_searches_folder_is_newest_first_and_capped(
    make: Factory, replay: Replay, clock: FakeClock
) -> None:
    cache = MemoryCache(clock)
    yt = await make(cache=cache, history_size=3)
    for text in ["alpha one", "bravo two", "charlie three", "delta four", "echo five"]:
        await yt.search(q(text))
        clock.advance(60)

    page = await yt.browse("searches", PageRequest())
    assert [n.title for n in page.nodes] == ["echo five", "delta four", "charlie three"]
    assert [n.key for n in page.nodes] == [
        "search:echo five",
        "search:delta four",
        "search:charlie three",
    ]
    assert all(
        n.kind == "search" and n.provider == "youtube" and not n.has_children for n in page.nodes
    )
    assert all(n.track_count == 9 for n in page.nodes)
    assert page.tracks == [] and page.cache_ttl_s == 60.0
    assert not [k for k in cache.data if k.endswith(("alpha one", "bravo two"))]


async def test_history_coalesces_typed_prefixes(
    make: Factory, replay: Replay, clock: FakeClock
) -> None:
    yt = await make()
    for text in ["daf", "daft punk", DAFT]:
        await yt.search(q(text))
        clock.advance(2)
    clock.advance(60)
    await yt.search(q("daft"))  # a later, separate search
    page = await yt.browse("searches", PageRequest())
    assert [n.title for n in page.nodes] == ["daft", DAFT]


async def test_history_keeps_the_newer_query_when_results_land_out_of_order(
    make: Factory, replay: Replay, clock: FakeClock
) -> None:
    yt = await make()
    tracks = (await yt.search(q(COLA))).tracks
    t0 = clock.time() + 100
    await yt._remember("daft punk", "daft punk", tracks, at=t0 + 5)
    await yt._remember("daft", "daft", tracks, at=t0 + 3)  # typed earlier, finished later
    titles = [n.title for n in (await yt.browse("searches", PageRequest())).nodes]
    assert titles == ["daft punk", COLA]


async def test_saved_search_is_served_from_cache_and_rerun_after_expiry(
    make: Factory, replay: Replay, clock: FakeClock
) -> None:
    yt = await make()
    first = await yt.search(q(DAFT))
    remembered_at = clock.time()
    node = (await yt.browse("searches", PageRequest())).nodes[0]

    saved = await yt.browse(node.key, PageRequest())
    assert saved.tracks == first.tracks and saved.cache_ttl_s == 300.0
    assert (len(replay.ytmusic_calls), len(replay.ytdlp_calls)) == (1, 1)

    clock.advance(25 * 3600)  # results (24 h) expired, query (30 days) still remembered
    rerun = await yt.browse(node.key, PageRequest(offset=0, limit=3))
    assert (len(replay.ytmusic_calls), len(replay.ytdlp_calls)) == (2, 2)
    assert rerun.tracks == first.tracks[:3]
    assert (rerun.total_tracks, rerun.next_offset) == (len(first.tracks), 3)
    entry = await yt.ctx.cache.get("q:" + DAFT)
    assert entry["at"] == remembered_at  # browsing does not reorder the history
    assert await yt.ctx.cache.get("r:" + DAFT) is not None


async def test_unknown_nodes_are_not_found(make: Factory, replay: Replay) -> None:
    yt = await make(playlists=[DISCOVERY])
    for key in ["nope", "search:", "search:never searched", "playlist:PLnotconfigured", ""]:
        with pytest.raises(NotFound):
            await yt.browse(key, PageRequest())
    assert replay.ytdlp_calls == []


# --------------------------------------------------------------------------------------
# Browse roots and playlists
# --------------------------------------------------------------------------------------


async def test_browse_roots_and_playlist_titles(make: Factory, replay: Replay) -> None:
    yt = await make(
        playlists=[
            PLAYLIST_URL + DISCOVERY,
            {"url": "https://music.youtube.com/playlist?list=PLmine123", "title": "My Mix"},
            "PLother456",
        ]
    )
    roots = await yt.browse_roots()
    assert roots[0] == Node(
        provider="youtube", key="searches", title="Searches", kind="folder", has_children=True
    )
    assert [(n.key, n.title, n.kind, n.track_count, n.has_children) for n in roots[1:]] == [
        ("playlist:" + DISCOVERY, DISCOVERY, "playlist", None, False),
        ("playlist:PLmine123", "My Mix", "playlist", None, False),
        ("playlist:PLother456", "PLother456", "playlist", None, False),
    ]

    await yt.browse("playlist:" + DISCOVERY, PageRequest())
    roots = await yt.browse_roots()
    assert (roots[1].title, roots[1].track_count) == ("Album - Discovery", 5)
    assert roots[1].key == "playlist:" + DISCOVERY  # ids stay stable when the title arrives


async def test_playlist_is_paged_and_listed_once(make: Factory, replay: Replay) -> None:
    yt = await make(playlists=[DISCOVERY])
    key = "playlist:" + DISCOVERY
    first = await yt.browse(key, PageRequest(offset=0, limit=2))
    assert [t.title for t in first.tracks] == ["One More Time", "Aerodynamic"]
    assert (first.total_tracks, first.next_offset, first.cache_ttl_s) == (5, 2, 6 * 3600)
    last = await yt.browse(key, PageRequest(offset=4, limit=2))
    assert [t.title for t in last.tracks] == ["Crescendolls"] and last.next_offset is None
    beyond = await yt.browse(key, PageRequest(offset=10, limit=2))
    assert beyond.tracks == [] and beyond.next_offset is None and beyond.total_tracks == 5

    (call,) = replay.ytdlp_calls  # pages come from the provider's own cache
    assert call["url"] == PLAYLIST_URL + DISCOVERY
    assert call["params"]["extract_flat"] == "in_playlist"
    assert call["params"]["playlist_items"] == "1-5000"

    raw = replay.playlists[DISCOVERY]["entries"][0]
    track = first.tracks[0]
    assert (track.key, track.artists, track.duration_ms) == ("fa5IWHDbftI", ["Daft Punk"], 321_000)
    assert track.web_url == "https://www.youtube.com/watch?v=fa5IWHDbftI"
    assert track.artwork == ArtworkRef(provider="youtube", key="fa5IWHDbftI", url=thumb(raw, 246))


async def test_playlist_is_listed_again_after_six_hours(
    make: Factory, replay: Replay, clock: FakeClock
) -> None:
    yt = await make(playlists=[DISCOVERY])
    await yt.browse("playlist:" + DISCOVERY, PageRequest())
    clock.advance(6 * 3600 + 1)
    await yt.browse("playlist:" + DISCOVERY, PageRequest())
    assert len(replay.ytdlp_calls) == 2


async def test_concurrent_playlist_browses_share_one_listing(make: Factory, replay: Replay) -> None:
    yt = await make(playlists=[DISCOVERY])
    gate = replay.ytdlp_gate = Gate()
    try:
        browses = [
            asyncio.create_task(yt.browse("playlist:" + DISCOVERY, PageRequest())) for _ in range(3)
        ]
        await asyncio.to_thread(gate.entered.wait, 3.0)
    finally:
        gate.release()
    pages = await asyncio.gather(*browses)
    assert [len(p.tracks) for p in pages] == [5, 5, 5]
    assert len(replay.ytdlp_calls) == 1


async def test_cancelled_playlist_browse_still_fills_the_cache(
    make: Factory, replay: Replay
) -> None:
    # The registry cancels a browse at its deadline; the listing must still land.
    yt = await make(playlists=[DISCOVERY])
    gate = replay.ytdlp_gate = Gate()
    try:
        browse = asyncio.create_task(yt.browse("playlist:" + DISCOVERY, PageRequest()))
        await asyncio.to_thread(gate.entered.wait, 3.0)
        browse.cancel()
        with pytest.raises(asyncio.CancelledError):
            await browse
    finally:
        gate.release()
    replay.ytdlp_gate = None

    async def cached() -> bool:
        return await yt.ctx.cache.get("pl:" + DISCOVERY) is not None

    await wait_until(cached)
    page = await yt.browse("playlist:" + DISCOVERY, PageRequest())
    assert len(page.tracks) == 5 and len(replay.ytdlp_calls) == 1


async def test_missing_playlist_is_not_found_and_keeps_health(
    make: Factory, replay: Replay
) -> None:
    yt = await make(playlists=["PLgone12345"])
    with pytest.raises(NotFound):
        await yt.browse("playlist:PLgone12345", PageRequest())
    assert (await yt.health()).status == HealthStatus.OK


async def test_playlist_outage_is_provider_unavailable(make: Factory, replay: Replay) -> None:
    yt = await make(playlists=[DISCOVERY])
    replay.ytdlp_error = DownloadError(
        "ERROR: [youtube:tab] x: Unable to download webpage: HTTP Error 503: Service Unavailable"
    )
    with pytest.raises(ProviderUnavailable, match="DownloadError"):
        await yt.browse("playlist:" + DISCOVERY, PageRequest())
    health = await yt.health()
    assert health.status == HealthStatus.DEGRADED
    assert health.reason == "ytdlp failing: DownloadError (1 in a row)"


async def test_playlist_timeout_is_provider_unavailable(make: Factory, replay: Replay) -> None:
    yt = await make(playlists=[DISCOVERY], playlist_timeout_s=0.2)
    gate = replay.ytdlp_gate = Gate()
    try:
        with pytest.raises(ProviderUnavailable, match="TimeoutError"):
            await yt.browse("playlist:" + DISCOVERY, PageRequest())
    finally:
        gate.release()


async def test_playlists_need_ytdlp(make: Factory, replay: Replay) -> None:
    yt = await make(backends=["ytmusic"], playlists=[DISCOVERY])
    with pytest.raises(ProviderUnavailable):
        await yt.browse("playlist:" + DISCOVERY, PageRequest())


# --------------------------------------------------------------------------------------
# Artwork
# --------------------------------------------------------------------------------------

JPEG = b"\xff\xd8\xff\xe0fake-jpeg"


async def test_artwork_returns_image_bytes(make: Factory, replay: Replay) -> None:
    yt = await make()
    url = "https://i.ytimg.com/vi/FGBhQbmPwH8/mqdefault.jpg"
    with respx.mock(assert_all_called=True) as router:
        router.get(url).respond(200, content=JPEG, headers={"content-type": "image/jpeg"})
        assert await yt.artwork(ArtworkRef(provider="youtube", key="FGBhQbmPwH8", url=url)) == JPEG


async def test_artwork_follows_redirects(make: Factory, replay: Replay) -> None:
    yt = await make()
    first = "https://lh3.googleusercontent.com/abc=w226-h226-l90-rj"
    final = "https://lh3.googleusercontent.com/final.jpg"
    with respx.mock(assert_all_called=True) as router:
        router.get(first).respond(302, headers={"location": final})
        router.get(final).respond(200, content=JPEG, headers={"content-type": "image/jpeg"})
        assert await yt.artwork(ArtworkRef(provider="youtube", key="x", url=first)) == JPEG


async def test_artwork_without_url_uses_the_video_thumbnail(make: Factory, replay: Replay) -> None:
    yt = await make()
    with respx.mock(assert_all_called=True) as router:
        router.get("https://i.ytimg.com/vi/FGBhQbmPwH8/mqdefault.jpg").respond(
            200, content=JPEG, headers={"content-type": "image/jpeg"}
        )
        assert await yt.artwork(ArtworkRef(provider="youtube", key="FGBhQbmPwH8")) == JPEG


@pytest.mark.parametrize(
    "respond",
    [
        {"status_code": 404},
        {"status_code": 200, "content": b"<html>", "headers": {"content-type": "text/html"}},
        {"status_code": 200, "content": b""},
        {"status_code": 503},
    ],
)
async def test_artwork_failures_return_none(
    make: Factory, replay: Replay, respond: dict[str, Any]
) -> None:
    yt = await make()
    url = "https://i.ytimg.com/vi/FGBhQbmPwH8/mqdefault.jpg"
    with respx.mock() as router:
        router.get(url).respond(**respond)
        assert await yt.artwork(ArtworkRef(provider="youtube", key="FGBhQbmPwH8", url=url)) is None


async def test_artwork_connection_error_returns_none(make: Factory, replay: Replay) -> None:
    yt = await make()
    url = "https://i.ytimg.com/vi/FGBhQbmPwH8/mqdefault.jpg"
    with respx.mock() as router:
        router.get(url).mock(side_effect=httpx.ConnectError("no route"))
        assert await yt.artwork(ArtworkRef(provider="youtube", key="FGBhQbmPwH8", url=url)) is None


async def test_artwork_ignores_unusable_refs(make: Factory, replay: Replay) -> None:
    yt = await make()
    with respx.mock(assert_all_called=False) as router:
        route = router.route()
        assert await yt.artwork(ArtworkRef(provider="youtube", key="not-a-video-id")) is None
        assert (
            await yt.artwork(ArtworkRef(provider="youtube", key="x", url="file:///etc/x")) is None
        )
        assert not route.called


# --------------------------------------------------------------------------------------
# Failure drills and health
# --------------------------------------------------------------------------------------


async def test_one_backend_timing_out_gives_partial_results(make: Factory, replay: Replay) -> None:
    yt = await make(search_timeout_s=0.3)
    gate = replay.ytmusic_gate = Gate()
    try:
        page = await yt.search(q(DAFT))
    finally:
        gate.release()
    assert page.partial
    assert page.cache_ttl_s == yt_provider.PARTIAL_TTL_S
    assert [t.extras["source"] for t in page.tracks] == ["ytdlp"] * 5
    health = await yt.health()
    assert health.status == HealthStatus.DEGRADED
    assert health.reason == "ytmusic failing: TimeoutError (1 in a row)"


async def test_one_backend_failing_keeps_its_last_results(
    make: Factory, replay: Replay, clock: FakeClock
) -> None:
    yt = await make()
    full = await yt.search(q(DAFT))
    replay.ytmusic_error = RuntimeError("YouTube Music changed something")
    clock.advance(3600)
    page = await yt.search(q(DAFT))
    assert page.partial
    assert [t.key for t in page.tracks] == [t.key for t in full.tracks]


async def test_all_backends_failing_raises_provider_unavailable(
    make: Factory, replay: Replay
) -> None:
    yt = await make()
    replay.ytmusic_error = RuntimeError("ytmusic broke")
    replay.ytdlp_error = DownloadError("ERROR: Unable to download API page: HTTP Error 503")
    with pytest.raises(ProviderUnavailable) as err:
        await yt.search(q(DAFT))
    assert "ytmusic: RuntimeError" in str(err.value) and "ytdlp: DownloadError" in str(err.value)
    health = await yt.health()
    assert health.status == HealthStatus.DOWN
    assert health.reason == (
        "all backends failing: ytmusic failing: RuntimeError (1 in a row); "
        "ytdlp failing: DownloadError (1 in a row)"
    )
    assert await yt.ctx.cache.keys("q:") == []


async def test_health_transitions(make: Factory, replay: Replay, clock: FakeClock) -> None:
    yt = await make()
    health = await yt.health()
    assert (health.status, health.reason) == (HealthStatus.OK, None)
    assert health.checked_at == clock.now()

    replay.ytmusic_error = RuntimeError("ytmusic broke")
    assert (await yt.search(q(DAFT))).partial
    health = await yt.health()
    assert (health.status, health.reason) == (
        HealthStatus.DEGRADED,
        "ytmusic failing: RuntimeError (1 in a row)",
    )

    replay.ytdlp_error = DownloadError("boom")
    with pytest.raises(ProviderUnavailable):
        await yt.search(q(COLA))
    assert (await yt.health()).status == HealthStatus.DOWN

    replay.ytdlp_error = None
    assert (await yt.search(q(COLA))).partial  # ytdlp recovered, ytmusic still failing
    health = await yt.health()
    assert (health.status, health.reason) == (
        HealthStatus.DEGRADED,
        "ytmusic failing: RuntimeError (3 in a row)",
    )

    replay.ytmusic_error = None
    clock.advance(yt_provider.BREAKER_BASE_S + 1)  # let the ytmusic breaker half-open
    page = await yt.search(q(DAFT))
    assert not page.partial
    health = await yt.health()
    assert (health.status, health.reason) == (HealthStatus.OK, None)


async def test_breaker_skips_a_failing_backend_then_retries(
    make: Factory, replay: Replay, clock: FakeClock
) -> None:
    yt = await make()
    replay.ytmusic_error = RuntimeError("down")
    for _ in range(yt_provider.BREAKER_THRESHOLD):
        assert (await yt.search(q(DAFT))).partial
    assert len(replay.ytmusic_calls) == 3

    # Open: ytmusic is skipped, so a search no longer waits for it.
    assert (await yt.search(q(DAFT))).partial
    clock.advance(yt_provider.BREAKER_BASE_S - 1)
    assert (await yt.search(q(DAFT))).partial
    assert len(replay.ytmusic_calls) == 3

    # Half-open: one trial call; it fails again, so the cooldown doubles.
    clock.advance(2)
    await yt.search(q(DAFT))
    assert len(replay.ytmusic_calls) == 4
    clock.advance(yt_provider.BREAKER_BASE_S + 1)
    await yt.search(q(DAFT))
    assert len(replay.ytmusic_calls) == 4
    clock.advance(yt_provider.BREAKER_BASE_S)
    replay.ytmusic_error = None
    assert not (await yt.search(q(DAFT))).partial
    assert len(replay.ytmusic_calls) == 5
    assert (await yt.health()).status == HealthStatus.OK


async def test_abandoned_threads_keep_their_slot(
    make: Factory, replay: Replay, monkeypatch: pytest.MonkeyPatch
) -> None:
    # A hung backend must not drain the hub's shared thread pool: a thread that is still
    # running after its caller timed out keeps its slot until it really returns.
    monkeypatch.setattr(yt_provider, "MAX_THREADS_PER_BACKEND", 1)
    yt = await make(backends=["ytmusic"], search_timeout_s=0.2)
    gate = replay.ytmusic_gate = Gate()
    try:
        with pytest.raises(ProviderUnavailable, match="TimeoutError"):
            await yt.search(q(DAFT))
        with pytest.raises(ProviderUnavailable, match="busy"):
            await yt.search(q(COLA))
        assert len(replay.ytmusic_calls) == 1  # the second call never reached the library
    finally:
        gate.release()
    replay.ytmusic_gate = None
    await wait_until(lambda: not yt._slots["ytmusic"]._sem.locked())
    page = await yt.search(q(COLA))
    assert page.tracks and len(replay.ytmusic_calls) == 2


async def test_only_ytmusic_enabled(make: Factory, replay: Replay) -> None:
    yt = await make(backends=["ytmusic"])
    page = await yt.search(q(DAFT))
    assert not page.partial
    assert {t.extras["source"] for t in page.tracks} == {"ytmusic"}
    assert replay.ytdlp_calls == []
    assert (await yt.health()).status == HealthStatus.OK


async def test_only_ytdlp_enabled(make: Factory, replay: Replay) -> None:
    yt = await make(backends=["ytdlp"])
    page = await yt.search(q(DAFT))
    assert not page.partial
    assert {t.extras["source"] for t in page.tracks} == {"ytdlp"}
    assert replay.clients == [] and replay.ytmusic_calls == []


async def test_no_backend_enabled(make: Factory, replay: Replay) -> None:
    yt = await make(backends=[])
    with pytest.raises(ProviderUnavailable):
        await yt.search(q(DAFT))
    health = await yt.health()
    assert (health.status, health.reason) == (HealthStatus.DOWN, "no YouTube backend enabled")
    assert (await yt.browse("searches", PageRequest())).nodes == []


async def test_stop_cancels_listings_in_flight(make: Factory, replay: Replay) -> None:
    yt = await make(playlists=[DISCOVERY])
    gate = replay.ytdlp_gate = Gate()
    try:
        browse = asyncio.create_task(yt.browse("playlist:" + DISCOVERY, PageRequest()))
        await asyncio.to_thread(gate.entered.wait, 3.0)
        await yt.stop()
        with pytest.raises(asyncio.CancelledError):
            await browse
    finally:
        gate.release()
    assert yt._playlist_tasks == {}


async def test_stop_before_start_is_harmless() -> None:
    await YouTubeProvider().stop()


class BrokenCache(MemoryCache):
    """A provider cache whose storage fails (say, a locked database)."""

    def __init__(self, clock: FakeClock, *, reads: bool = True, writes: bool = True) -> None:
        super().__init__(clock)
        self.fail_reads = reads
        self.fail_writes = writes

    async def get(self, key: str) -> Any | None:
        if self.fail_reads:
            raise OSError("database is locked")
        return await super().get(key)

    async def set(self, key: str, value: Any, ttl_s: float | None = None) -> None:
        if self.fail_writes:
            raise OSError("database is locked")
        await super().set(key, value, ttl_s)


async def test_a_broken_cache_never_costs_search_results(
    make: Factory, replay: Replay, clock: FakeClock
) -> None:
    yt = await make(cache=BrokenCache(clock))
    page = await yt.search(q(DAFT))
    assert len(page.tracks) == 9 and not page.partial
    replay.ytmusic_error = RuntimeError("down")
    partial = await yt.search(q(DAFT))  # cannot fill from the stored results, still answers
    assert partial.partial and [t.extras["source"] for t in partial.tracks] == ["ytdlp"] * 5


async def test_a_broken_cache_never_costs_a_playlist(
    make: Factory, replay: Replay, clock: FakeClock
) -> None:
    yt = await make(cache=BrokenCache(clock), playlists=[DISCOVERY])
    page = await yt.browse("playlist:" + DISCOVERY, PageRequest())
    assert len(page.tracks) == 5
    roots = await yt.browse_roots()
    assert roots[1].title == DISCOVERY and roots[1].track_count is None


async def test_unreadable_history_is_provider_unavailable(
    make: Factory, replay: Replay, clock: FakeClock
) -> None:
    class NoKeys(MemoryCache):
        async def keys(self, prefix: str = "") -> list[str]:
            raise OSError("database is locked")

    yt = await make(cache=NoKeys(clock))
    with pytest.raises(ProviderUnavailable, match="history"):
        await yt.browse("searches", PageRequest())
    assert (await yt.search(q(DAFT))).tracks  # searching still works


async def test_missing_playlist_is_remembered_for_a_while(
    make: Factory, replay: Replay, clock: FakeClock
) -> None:
    yt = await make(playlists=["PLgone12345"])
    for _ in range(3):
        with pytest.raises(NotFound):
            await yt.browse("playlist:PLgone12345", PageRequest())
    assert len(replay.ytdlp_calls) == 1
    clock.advance(yt_provider.MISSING_PLAYLIST_TTL_S + 1)
    with pytest.raises(NotFound):
        await yt.browse("playlist:PLgone12345", PageRequest())
    assert len(replay.ytdlp_calls) == 2


async def test_skipped_backend_reads_clearly_when_everything_is_down(
    make: Factory, replay: Replay
) -> None:
    yt = await make(backends=["ytmusic"])
    replay.ytmusic_error = RuntimeError("down")
    for _ in range(yt_provider.BREAKER_THRESHOLD):
        with pytest.raises(ProviderUnavailable):
            await yt.search(q(DAFT))
    with pytest.raises(ProviderUnavailable, match="BackendCoolingDown: ytmusic skipped"):
        await yt.search(q(DAFT))
    health = await yt.health()
    assert health.reason == "all backends failing: ytmusic failing: RuntimeError (3 in a row)"


# --------------------------------------------------------------------------------------
# Backends: mapping edge cases, IPv4 and locale
# --------------------------------------------------------------------------------------


def test_songs_to_tracks_edge_cases() -> None:
    rows: list[Any] = [
        {"videoId": None, "title": "no id"},
        "garbage",
        {"videoId": "short", "title": "bad id"},
        {"videoId": "AAAAAAAAAAA", "title": ""},
        {
            "videoId": "BBBBBBBBBBB",
            "title": "Song (feat. Guest)",
            "artists": [{"name": "Main"}, {"name": "guest"}, {"name": None}, "x"],
            "album": {"name": "Album", "id": "MPRE"},
            "duration": "1:02:03",
            "thumbnails": [{"url": "https://lh3.googleusercontent.com/abc=s120", "width": 120}],
            "isExplicit": True,
        },
        {"videoId": "BBBBBBBBBBB", "title": "duplicate"},
        {
            "videoId": "CCCCCCCCCCC",
            "title": "No Art",
            "artists": "not a list",
            "album": "not a dict",
            "duration_seconds": True,
            "thumbnails": [{"url": "//i.ytimg.com/vi/CCCCCCCCCCC/sd.jpg", "width": 120}],
        },
        {"videoId": "DDDDDDDDDDD", "title": "Bare", "thumbnails": []},
    ]
    tracks = songs_to_tracks(rows)
    assert [t.key for t in tracks] == ["BBBBBBBBBBB", "CCCCCCCCCCC", "DDDDDDDDDDD"]
    song = tracks[0]
    assert (song.title, song.artists, song.album) == ("Song", ["Main", "guest"], "Album")
    assert song.duration_ms == 3_723_000
    assert (
        song.artwork is not None
        and song.artwork.url == "https://lh3.googleusercontent.com/abc=s226"
    )
    assert song.extras == {"source": "ytmusic", "explicit": True}
    odd = tracks[1]
    assert (odd.artists, odd.album, odd.duration_ms) == ([], None, None)
    assert (
        odd.artwork is not None and odd.artwork.url == "https://i.ytimg.com/vi/CCCCCCCCCCC/sd.jpg"
    )
    bare = tracks[2]
    assert bare.artwork == ArtworkRef(
        provider="youtube",
        key="DDDDDDDDDDD",
        url="https://i.ytimg.com/vi/DDDDDDDDDDD/mqdefault.jpg",
    )
    assert songs_to_tracks(rows, limit=1)[0].key == "BBBBBBBBBBB"


def test_ids_must_match_exactly() -> None:
    # "$" also matches before a trailing newline; keys are ids, so they must be exact.
    assert entries_to_tracks([{"id": "HHHHHHHHHHH\n", "title": "A - B"}]) == []
    assert songs_to_tracks([{"videoId": "HHHHHHHHHHH\n", "title": "B"}]) == []
    with pytest.raises(NotFound):
        YtDlpBackend(socket_timeout_s=1.0).playlist("PLabc\n")


def test_one_bad_row_never_costs_the_list(monkeypatch: pytest.MonkeyPatch) -> None:
    def explode_on_boom(parse: Callable[..., Any]) -> Callable[..., Any]:
        def wrapper(title: str, *args: Any) -> Any:
            if title == "boom":
                raise ValueError("unexpected shape")
            return parse(title, *args)

        return wrapper

    monkeypatch.setattr(
        ytdlp_backend, "parse_video_title", explode_on_boom(ytdlp_backend.parse_video_title)
    )
    monkeypatch.setattr(
        ytmusic_backend, "parse_song_title", explode_on_boom(ytmusic_backend.parse_song_title)
    )
    videos = entries_to_tracks(
        [{"id": "AAAAAAAAAAA", "title": "boom"}, {"id": "BBBBBBBBBBB", "title": "A - B"}]
    )
    assert [t.key for t in videos] == ["BBBBBBBBBBB"]
    songs = songs_to_tracks(
        [{"videoId": "AAAAAAAAAAA", "title": "boom"}, {"videoId": "BBBBBBBBBBB", "title": "B"}]
    )
    assert [t.key for t in songs] == ["BBBBBBBBBBB"]


def test_entries_to_tracks_skips_what_is_not_a_track() -> None:
    entries: list[Any] = [
        {
            "id": "AAAAAAAAAAA",
            "title": "Artist - Song (Official Video)",
            "channel": "Chan",
            "duration": 200.4,
            "ie_key": "Youtube",
            "url": "https://www.youtube.com/watch?v=AAAAAAAAAAA",
            "thumbnails": [
                {"url": "//i.ytimg.com/vi/AAAAAAAAAAA/small.jpg", "width": 120},
                {"url": "//i.ytimg.com/vi/AAAAAAAAAAA/mid.jpg", "width": 320},
                {"url": "//i.ytimg.com/vi/AAAAAAAAAAA/big.jpg", "width": 1280},
            ],
        },
        {"id": "UCxxxxxxxxxxxxxxxxxxxxxx", "title": "A channel", "ie_key": "YoutubeTab"},
        {"id": "PLAYLISTID1", "title": "A playlist", "ie_key": "YoutubeTab"},
        {
            "id": "BBBBBBBBBBB",
            "title": "Short",
            "url": "https://www.youtube.com/shorts/BBBBBBBBBBB",
        },
        {"id": "CCCCCCCCCCC", "title": "Live now", "live_status": "is_live"},
        {"id": "DDDDDDDDDDD", "title": "[Deleted video]"},
        {"id": "EEEEEEEEEEE", "title": "[Private video]"},
        {"id": "FFFFFFFFFFF", "title": None},
        {"id": "AAAAAAAAAAA", "title": "duplicate id"},
        {"id": "GGGGGGGGGGG", "title": "Song", "uploader": "Artist - Topic", "duration": None},
        None,
    ]
    tracks = entries_to_tracks(entries)
    assert [t.key for t in tracks] == ["AAAAAAAAAAA", "GGGGGGGGGGG"]
    video, topic = tracks
    assert (video.artists, video.title, video.duration_ms) == (["Artist"], "Song", 200_400)
    assert (
        video.artwork is not None
        and video.artwork.url == "https://i.ytimg.com/vi/AAAAAAAAAAA/mid.jpg"
    )
    assert video.extras == {"source": "ytdlp", "channel": "Chan"}
    assert (topic.artists, topic.title, topic.duration_ms) == (["Artist"], "Song", None)
    assert topic.artwork is not None
    assert topic.artwork.url == "https://i.ytimg.com/vi/GGGGGGGGGGG/mqdefault.jpg"
    assert entries_to_tracks(None) == []
    assert len(entries_to_tracks(entries, limit=1)) == 1


def test_ytdlp_params() -> None:
    plain = YtDlpBackend(socket_timeout_s=5.0).params(playlist=False)
    assert plain["extract_flat"] is True and "playlist_items" not in plain
    assert "source_address" not in plain and "format" not in plain
    listing = YtDlpBackend(socket_timeout_s=5.0, force_ipv4=True).params(playlist=True)
    assert listing["extract_flat"] == "in_playlist"
    assert listing["source_address"] == "0.0.0.0"
    assert listing["socket_timeout"] == 5.0


def test_force_ipv4_session_pins_connections_to_ipv4() -> None:
    session = make_session(timeout_s=5.0, force_ipv4=True)
    try:
        adapter: Any = session.get_adapter("https://music.youtube.com/youtubei/v1/search")
        assert adapter.poolmanager.connection_pool_kw["source_address"] == ("0.0.0.0", 0)
        proxied = adapter.proxy_manager_for("http://127.0.0.1:9")  # builds a manager, no I/O
        assert proxied.connection_pool_kw["source_address"] == ("0.0.0.0", 0)
    finally:
        session.close()
    plain = make_session(timeout_s=5.0, force_ipv4=False)
    try:
        adapter = plain.get_adapter("https://music.youtube.com/")
        assert "source_address" not in adapter.poolmanager.connection_pool_kw
    finally:
        plain.close()


@pytest.fixture
def ipv4_server() -> Iterator[tuple[int, list[str]]]:
    """A local HTTP server on 127.0.0.1 only; yields (port, client addresses seen)."""
    peers: list[str] = []

    class Handler(http.server.BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            peers.append(self.client_address[0])
            self.send_response(200)
            self.send_header("Content-Length", "2")
            self.end_headers()
            self.wfile.write(b"ok")

        def log_message(self, format: str, *args: Any) -> None:
            return None

    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(
        target=server.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True
    )
    thread.start()
    try:
        yield int(server.server_address[1]), peers
    finally:
        server.shutdown()
        server.server_close()


def dual_stack_dns(monkeypatch: pytest.MonkeyPatch, port: int) -> list[tuple[int, Any]]:
    """Make urllib3 (only) resolve every name to ::1 first, then 127.0.0.1, and record
    which sockets get as far as connect()."""
    import types

    import urllib3.util.connection

    attempts: list[tuple[int, Any]] = []

    class RecordingSocket(socket.socket):
        def connect(self, address: Any) -> None:
            attempts.append((self.family, address))
            super().connect(address)

    def getaddrinfo(host: str, port_: Any, *args: Any, **kwargs: Any) -> list[Any]:
        return [
            (socket.AF_INET6, socket.SOCK_STREAM, 6, "", ("::1", port, 0, 0)),
            (socket.AF_INET, socket.SOCK_STREAM, 6, "", ("127.0.0.1", port)),
        ]

    fake = types.SimpleNamespace(**{k: getattr(socket, k) for k in dir(socket) if k[:2] != "__"})
    fake.socket = RecordingSocket
    fake.getaddrinfo = getaddrinfo
    monkeypatch.setattr(urllib3.util.connection, "socket", fake)
    return attempts


def test_force_ipv4_session_never_connects_over_ipv6(
    monkeypatch: pytest.MonkeyPatch, ipv4_server: tuple[int, list[str]]
) -> None:
    # A host that publishes an AAAA record it cannot route: with force_ipv4 the IPv6
    # address is skipped before any connect() and the request goes out over IPv4.
    port, peers = ipv4_server
    attempts = dual_stack_dns(monkeypatch, port)
    session = make_session(timeout_s=5.0, force_ipv4=True)
    session.trust_env = False  # never through a proxy from the environment
    try:
        response = session.get(f"http://dual-stack.invalid:{port}/ping")
    finally:
        session.close()
    assert (response.status_code, response.text) == (200, "ok")
    assert peers == ["127.0.0.1"]
    assert attempts == [(socket.AF_INET, ("127.0.0.1", port))]


def test_without_force_ipv4_the_ipv6_address_is_tried_first(
    monkeypatch: pytest.MonkeyPatch, ipv4_server: tuple[int, list[str]]
) -> None:
    # The control for the test above: the same DNS answer, default session.
    try:
        socket.socket(socket.AF_INET6, socket.SOCK_STREAM).close()
    except OSError:
        pytest.skip("no IPv6 sockets on this machine")
    port, _ = ipv4_server
    attempts = dual_stack_dns(monkeypatch, port)
    session = make_session(timeout_s=5.0, force_ipv4=False)
    session.trust_env = False
    try:
        session.get(f"http://dual-stack.invalid:{port}/ping")
    finally:
        session.close()
    assert attempts[0][0] == socket.AF_INET6


def test_preserving_locale_puts_the_process_locale_back() -> None:
    before = locale.setlocale(locale.LC_ALL)

    def change() -> str:
        for candidate in ("en_US.UTF-8", "English_United States.1252", "C.UTF-8", "C"):
            try:
                changed = locale.setlocale(locale.LC_ALL, candidate)
            except locale.Error:
                continue
            if changed != before:
                return changed
        pytest.skip("no second locale available on this machine")

    try:
        assert _preserving_locale(change) != before
        assert locale.setlocale(locale.LC_ALL) == before
    finally:
        locale.setlocale(locale.LC_ALL, before)


# --------------------------------------------------------------------------------------
# Live (real services; run with --live)
# --------------------------------------------------------------------------------------


@pytest.mark.live
def test_live_ytmusic_search() -> None:
    backend = YTMusicBackend(language="en", timeout_s=20.0)
    try:
        tracks = backend.search(DAFT, 5)
    finally:
        backend.close()
    assert tracks and all(VIDEO_ID_RE.match(t.key) for t in tracks)
    assert any("one more time" in t.title.casefold() for t in tracks)
    assert any("Daft Punk" in t.artists for t in tracks)


@pytest.mark.live
def test_live_ytdlp_search_with_force_ipv4() -> None:
    tracks = YtDlpBackend(socket_timeout_s=20.0, force_ipv4=True).search(DAFT, 5)
    assert tracks and all(VIDEO_ID_RE.match(t.key) for t in tracks)
    assert any("Daft Punk" in t.artists for t in tracks)


@pytest.mark.live
def test_live_ytdlp_playlist() -> None:
    title, tracks = YtDlpBackend(socket_timeout_s=20.0).playlist(DISCOVERY)
    assert title and len(tracks) >= 10
    assert tracks[0].title == "One More Time"


@pytest.mark.live
async def test_live_provider_search_and_artwork(make: Factory) -> None:
    yt = await make(search_timeout_s=20.0, force_ipv4=True)
    page = await yt.search(q(DAFT))
    assert page.tracks and not page.partial
    assert any(VIDEO_ID_RE.match(t.key) for t in page.tracks)
    assert {t.extras["source"] for t in page.tracks} == {"ytmusic", "ytdlp"}
    first = page.tracks[0]
    assert first.artwork is not None
    image = await yt.artwork(first.artwork)
    assert image is not None and image[:3] in (b"\xff\xd8\xff", b"RIF", b"\x89PN")
