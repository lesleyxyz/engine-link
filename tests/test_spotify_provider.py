"""Spotify provider: config, login state, library sync (snapshot skipping, pruning,
restarts, failure drills), browse, search with backend fallback, lookup and artwork.

The official Web API is spotipy over tests.test_spotify_fakes.FakeSpotify (a requests
adapter); the web client is a fake behind the provider's web_factory seam (the real one is
covered by tests/test_spotify_webapi.py); cover images go through respx.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import tomllib
from collections.abc import AsyncIterator, Sequence
from pathlib import Path
from typing import Any

import httpx
import pytest
import respx
from pydantic import ValidationError

from hub.core.models import (
    ArtworkRef,
    Capability,
    HealthStatus,
    PageRequest,
    SearchQuery,
    Track,
    TrackFilter,
)
from hub.core.text import normalize_query
from hub.providers.base import (
    AuthExpired,
    NotFound,
    Provider,
    ProviderUnavailable,
)
from hub.providers.spotify import SpotifyConfig, SpotifyProvider
from hub.providers.spotify import provider as provider_module
from hub.providers.spotify.webapi import WebMode, WebPlaylist
from tests.fakes import (
    FakeClock,
    MemoryCache,
    MemorySecrets,
    MemoryTrackIndex,
    PassthroughHttp,
    make_provider_context,
)
from tests.test_spotify_fakes import (
    CLIENT_ID,
    FakeSpotify,
    api_track,
    fail,
    image_id,
    pid,
    tid,
    turi,
)

ROOT = Path(__file__).parent.parent
PUBLIC_ID = "37i9dQZF1DXcBWIGoYBM5M"


def q(text: str, *, limit: int = 50, filters: Sequence[TrackFilter] = ()) -> SearchQuery:
    return SearchQuery(
        text=text, normalized=normalize_query(text), limit=limit, filters=list(filters)
    )


def keys(tracks: Sequence[Track]) -> list[str]:
    return [t.key for t in tracks]


async def roots_of(provider: SpotifyProvider) -> list[tuple[str, str, int | None]]:
    return [(n.key, n.title, n.track_count) for n in await provider.browse_roots()]


def web_track(n: int, title: str, **fields: Any) -> Track:
    data: dict[str, Any] = {
        "provider": "spotify",
        "key": turi(n),
        "title": title,
        "artists": ["Web Artist"],
        "web_url": f"https://open.spotify.com/track/{tid(n)}",
    }
    data.update(fields)
    return Track(**data)


class FakeWeb:
    """Stands in for SpotifyWebClient behind the provider's web_factory seam."""

    def __init__(self) -> None:
        self.mode: WebMode | None = None
        self.search_result: list[Track] = []
        self.search_error: BaseException | None = None
        self.track_result: Track | None = None
        self.track_error: BaseException | None = None
        self.playlists: dict[str, WebPlaylist] = {}
        self.playlist_error: BaseException | None = None
        self.search_calls: list[tuple[str, int]] = []
        self.track_calls: list[str] = []
        self.playlist_calls: list[str] = []
        self.closed = False

    async def search_tracks(self, text: str, *, limit: int) -> list[Track]:
        self.search_calls.append((text, limit))
        if self.search_error is not None:
            raise self.search_error
        return list(self.search_result)

    async def get_track(self, track_id: str) -> Track | None:
        self.track_calls.append(track_id)
        if self.track_error is not None:
            raise self.track_error
        return self.track_result

    async def get_playlist(self, playlist_id: str, *, limit: int) -> WebPlaylist | None:
        self.playlist_calls.append(playlist_id)
        if self.playlist_error is not None:
            raise self.playlist_error
        return self.playlists.get(playlist_id)

    async def fetch_image(self, url: str) -> bytes | None:
        raise AssertionError("covers go through ctx.http")

    async def aclose(self) -> None:
        self.closed = True


class Env:
    def __init__(self, tmp_path: Path) -> None:
        self.tmp_path = tmp_path
        self.fake = FakeSpotify()
        self.clock = FakeClock()
        self.cache = MemoryCache(self.clock)
        self.index = MemoryTrackIndex()
        self.secrets = MemorySecrets()
        self.web = FakeWeb()
        self.http = PassthroughHttp()
        self.notified = 0
        self.spawned: list[str] = []
        self.providers: list[SpotifyProvider] = []

    def login(self, *, expires_in: float = 3600) -> None:
        self.secrets.values["token"] = self.fake.token_json(
            expires_at=self.clock.time() + expires_in
        )

    def library(self) -> None:
        """Two liked songs, an own playlist, a followed one the Web API refuses."""
        self.fake.save(api_track(1, "Opus - Extended Mix", artists=("Eric Prydz",)))
        self.fake.save(
            api_track(2, "Strobe - Radio Edit", artists=("deadmau5",)), "2025-12-01T00:00:00Z"
        )
        self.fake.add_playlist(
            1, "Warmup", [api_track(3, "Warm One"), api_track(1, "Opus - Extended Mix")]
        )
        self.fake.add_playlist(
            2, "Peak Time", [api_track(4, "Peak")], owner="someone", forbidden=True
        )

    def _web_factory(self, ctx: Any, mode: WebMode) -> FakeWeb:
        self.web.mode = mode
        return self.web

    def _notify(self) -> None:
        self.notified += 1

    async def start(self, *, wait: bool = True, spawn: bool = False, **cfg: Any) -> SpotifyProvider:
        cfg.setdefault("client_id", CLIENT_ID)
        # BPM and key sources stay off unless a test turns them on (no real ReccoBeats).
        cfg.setdefault("audio_features", "off")
        cfg.setdefault("reccobeats", False)
        ctx = make_provider_context(
            "spotify",
            SpotifyConfig(**cfg),
            self.tmp_path / "data",
            http=self.http,
            cache=self.cache,
            index=self.index,
            secrets=self.secrets,
            clock=self.clock,
        )
        ctx.notify_changed = self._notify
        if spawn:

            def spawner(coro: Any, name: str | None = None) -> asyncio.Task[Any]:
                self.spawned.append(name or "")
                return asyncio.create_task(coro)

            ctx.spawn = spawner
        provider = SpotifyProvider(web_factory=self._web_factory, session_factory=self.fake.session)
        await provider.start(ctx)
        self.providers.append(provider)
        if wait:
            await provider.wait_first_sync(10)
        return provider


@pytest.fixture
async def env(tmp_path: Path) -> AsyncIterator[Env]:
    e = Env(tmp_path)
    try:
        yield e
    finally:
        for p in e.providers:
            await p.stop()
        await e.http.aclose()


# --------------------------------------------------------------------------------------
# Contract and config
# --------------------------------------------------------------------------------------


def test_contract_and_entry_point() -> None:
    provider = SpotifyProvider()
    assert isinstance(provider, Provider)
    assert provider.id == "spotify" and provider.tag == "SP"
    assert provider.capabilities == {
        Capability.SEARCH,
        Capability.BROWSE,
        Capability.LOOKUP,
        Capability.ARTWORK,
    }
    meta = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))
    entry = meta["project"]["entry-points"]["hub.providers"]["spotify"]
    assert entry == "hub.providers.spotify:SpotifyProvider"


def test_config_defaults() -> None:
    cfg = SpotifyConfig()
    assert cfg.client_id is None
    assert cfg.redirect_uri == "http://127.0.0.1:8888/callback"
    assert cfg.scopes == [
        "user-library-read",
        "playlist-read-private",
        "playlist-read-collaborative",
    ]
    assert cfg.web == "anonymous"
    assert (cfg.library_sync_interval_s, cfg.search_limit, cfg.market) == (600, 10, "from_token")
    assert cfg.public_playlists == []


def test_config_normalizes() -> None:
    cfg = SpotifyConfig(
        client_id=f" {CLIENT_ID} ",
        market="de",
        public_playlists=[
            f"https://open.spotify.com/playlist/{PUBLIC_ID}?si=x",
            f"spotify:playlist:{PUBLIC_ID}",
        ],
        scopes=["user-library-read", " user-library-read "],
        redirect_uri="https://example.com/cb",
    )
    assert cfg.client_id == CLIENT_ID and cfg.market == "DE"
    assert cfg.public_playlists == [PUBLIC_ID]
    assert cfg.scopes == ["user-library-read"]
    assert SpotifyConfig(client_id="  ", market="FROM_TOKEN").client_id is None


@pytest.mark.parametrize(
    "fields",
    [
        {"export_dir": "/srv/spotify-export"},  # the export is gone
        {"web_search": True},
        {"redirect_uri": "http://localhost:8888/callback"},
        {"redirect_uri": "http://10.0.0.2:8888/callback"},
        {"market": "USA"},
        {"client_id": "not-an-id!"},
        {"public_playlists": ["https://open.spotify.com/track/" + "a" * 22]},
        {"scopes": []},
        {"scopes": ["Bad Scope"]},
        {"web": "on"},
        {"library_sync_interval_s": 10},
        {"search_limit": 0},
    ],
)
def test_config_rejects(fields: dict[str, Any]) -> None:
    with pytest.raises(ValidationError):
        SpotifyConfig(**fields)


# --------------------------------------------------------------------------------------
# Not logged in
# --------------------------------------------------------------------------------------


async def test_not_logged_in_is_anonymous_search_only(env: Env) -> None:
    env.web.search_result = [web_track(9, "Opus")]
    provider = await env.start()

    assert env.web.mode == "anonymous"
    assert await provider.browse_roots() == []
    health = await provider.health()
    assert health.status == HealthStatus.OK
    assert health.reason is not None and health.reason.startswith(
        "not logged in: run hub spotify-login"
    )
    page = await provider.search(q("opus"))
    assert keys(page.tracks) == [turi(9)] and not page.partial
    assert env.web.search_calls == [("opus", 10)]
    assert env.fake.requests == []  # nothing official without a login
    with pytest.raises(NotFound):
        await provider.browse("liked", PageRequest())


async def test_not_logged_in_without_web_is_degraded(env: Env) -> None:
    provider = await env.start(web="off", client_id=None)
    health = await provider.health()
    assert health.status == HealthStatus.DEGRADED
    assert health.reason is not None and "client_id" in health.reason
    page = await provider.search(q("opus"))
    assert page.tracks == [] and not page.partial


async def test_not_logged_in_web_failure_is_partial(env: Env) -> None:
    env.web.search_error = ProviderUnavailable("web player page changed")
    provider = await env.start()
    page = await provider.search(q("opus"))
    assert page.tracks == [] and page.partial
    health = await provider.health()
    assert health.status == HealthStatus.DEGRADED
    assert health.reason is not None and "web client: web player page changed" in health.reason


async def test_web_totp_problem_shows_in_health(env: Env) -> None:
    env.web.search_error = AuthExpired(
        "web-player token refused (HTTP 400): the TOTP secret is probably outdated; set SPOTIFY_TOTP_SECRET"
    )
    provider = await env.start()
    await provider.search(q("x"))
    reason = (await provider.health()).reason or ""
    assert "TOTP secret is probably outdated" in reason


async def test_lookup_not_logged_in_uses_the_web_client(env: Env) -> None:
    env.web.track_result = web_track(5, "Fresh")
    provider = await env.start()
    found = await provider.lookup(turi(5))
    assert found is not None and found.title == "Fresh"
    assert env.web.track_calls == [tid(5)]

    env.web.track_error = ProviderUnavailable("down")
    with pytest.raises(ProviderUnavailable, match="web client: down"):
        await provider.lookup(turi(5))
    assert await provider.lookup("spotify:local:a:b:c:1") is None


# --------------------------------------------------------------------------------------
# Library sync
# --------------------------------------------------------------------------------------


async def test_logged_in_sync_builds_the_library(env: Env) -> None:
    env.login()
    env.library()
    env.web.playlists[pid(2)] = WebPlaylist(pid(2), "Peak Time", (web_track(4, "Peak"),), 1)
    provider = await env.start()

    assert await roots_of(provider) == [
        ("liked", "Liked Songs", 2),
        (f"playlist:me/{pid(1)}", "Warmup", 2),
        (f"playlist:me/{pid(2)}", "Peak Time", 1),  # read through the web client
    ]
    assert env.web.playlist_calls == [pid(2)]
    assert env.notified >= 1 and provider.syncs == 1

    liked = await provider.browse("liked", PageRequest())
    assert keys(liked.tracks) == [turi(1), turi(2)] and liked.total_tracks == 2
    opus = liked.tracks[0]
    assert (opus.title, opus.mix, opus.artists) == ("Opus", "Extended Mix", ["Eric Prydz"])
    assert opus.isrc == "GBAAA2600001" and opus.duration_ms == 200_000
    assert opus.artwork is not None and opus.artwork.key == image_id(1)
    assert opus.web_url == f"https://open.spotify.com/track/{tid(1)}"
    assert opus.playable is False
    # Liked at 2026-01-02, in Warmup since 2026-02-03: the first date wins.
    assert opus.extras["date_added"] == "2026-01-02T03:04:05Z"

    page = await provider.browse(f"playlist:me/{pid(1)}", PageRequest(offset=1, limit=1))
    assert keys(page.tracks) == [turi(1)] and page.next_offset is None

    paged = env.fake.calls("api.spotify.com/v1/me/tracks")
    assert [env.fake.params(r)["limit"] for r in paged] == ["50"]
    assert "market" not in env.fake.params(paged[0])  # from_token: the account's country
    assert (await provider.health()).status == HealthStatus.OK


async def test_unreadable_followed_playlists_are_left_out(env: Env) -> None:
    env.login()
    env.library()
    provider = await env.start(web="off")
    assert [k for k, _, _ in await roots_of(provider)] == ["liked", f"playlist:me/{pid(1)}"]
    health = await provider.health()
    assert health.status == HealthStatus.OK
    assert health.reason is not None and "1 followed playlist(s) left out" in health.reason
    with pytest.raises(NotFound):
        await provider.browse(f"playlist:me/{pid(2)}", PageRequest())


async def test_unchanged_snapshots_are_skipped(env: Env) -> None:
    env.login()
    env.library()
    env.web.playlists[pid(2)] = WebPlaylist(pid(2), "Peak Time", (web_track(4, "Peak"),), 1)
    provider = await env.start()
    notified = env.notified
    items_before = len(env.fake.calls("api.spotify.com/v1/playlists/"))

    assert await provider.sync_library() == "unchanged"
    assert len(env.fake.calls("api.spotify.com/v1/playlists/")) == items_before
    assert env.web.playlist_calls == [pid(2)]  # the followed one was not refetched either
    assert env.notified == notified

    # One playlist changes: only it is refetched.
    env.fake.playlists[0]["snapshot_id"] = "snap-2"
    env.fake.items[pid(1)].append(
        {"added_at": "2026-03-01T00:00:00Z", "is_local": False, "item": api_track(5, "New One")}
    )
    assert await provider.sync_library() == "synced"
    fetched = env.fake.calls("api.spotify.com/v1/playlists/")[items_before:]
    assert [r.url.split("/v1/")[1].split("?")[0] for r in fetched] == [f"playlists/{pid(1)}/items"]  # type: ignore[union-attr]
    assert env.notified == notified + 1
    assert (f"playlist:me/{pid(1)}", "Warmup", 3) in await roots_of(provider)


async def test_liked_songs_refetch_only_when_they_changed(env: Env) -> None:
    env.login()
    for n in range(1, 61):  # two pages
        env.fake.save(api_track(n))
    provider = await env.start()
    assert len(env.fake.calls("api.spotify.com/v1/me/tracks")) == 2

    assert await provider.sync_library() == "unchanged"
    assert len(env.fake.calls("api.spotify.com/v1/me/tracks")) == 3  # first page only

    env.fake.saved.insert(0, {"added_at": "2026-05-05T00:00:00Z", "track": api_track(99, "Newest")})
    assert await provider.sync_library() == "synced"
    liked = await provider.browse("liked", PageRequest(limit=2))
    assert keys(liked.tracks) == [turi(99), turi(1)] and liked.total_tracks == 61


async def test_removed_playlists_and_tracks_are_pruned(env: Env) -> None:
    env.login()
    env.library()
    provider = await env.start(web="off")
    assert turi(3) in await env.index.keys()

    env.fake.playlists = [p for p in env.fake.playlists if p["id"] != pid(1)]
    notified = env.notified
    assert await provider.sync_library() == "synced"
    assert [k for k, _, _ in await roots_of(provider)] == ["liked"]
    assert f"playlist:me/{pid(1)}" not in await env.index.collections()
    assert await env.index.keys() == {turi(1), turi(2)}  # Warm One was only in Warmup
    assert env.notified == notified + 1


async def test_restart_serves_the_stored_library_before_syncing(env: Env) -> None:
    env.login()
    env.library()
    first = await env.start(web="off")
    roots = await roots_of(first)
    await first.stop()

    fail(env.fake, "/v1/me/playlists", 503, times=10)  # Spotify is down after the restart
    second = await env.start(web="off", wait=False)
    assert await roots_of(second) == roots  # ids and counts from the manifest
    await second.wait_first_sync(10)
    assert await roots_of(second) == roots
    page = await second.browse("liked", PageRequest())
    assert keys(page.tracks) == [turi(1), turi(2)]
    health = await second.health()
    assert health.status == HealthStatus.DEGRADED
    assert health.reason is not None and "library sync" in health.reason
    assert "serving the last synced library" in health.reason


async def test_lost_index_is_refetched_despite_same_snapshots(env: Env) -> None:
    env.login()
    env.library()
    provider = await env.start(web="off")
    await env.index.clear()
    assert await provider.sync_library() == "synced"
    assert await env.index.collection_count(f"playlist:me/{pid(1)}") == 2
    assert await env.index.collection_count("liked") == 2


async def test_sync_runs_through_ctx_spawn(env: Env) -> None:
    env.login()
    env.library()
    await env.start(web="off", spawn=True)
    assert env.spawned == ["library sync"]


async def test_expired_token_is_refreshed_and_stored(env: Env) -> None:
    env.login(expires_in=10)
    env.library()
    await env.start(web="off")
    assert len(env.fake.token_requests) == 1
    stored = json.loads(env.secrets.values["token"])
    assert (stored["access_token"], stored["refresh_token"]) == ("access-1", "refresh-1")


async def test_revoked_login_is_auth_expired_and_keeps_the_library(env: Env) -> None:
    env.login()
    env.library()
    provider = await env.start(web="off")
    roots = await roots_of(provider)

    env.clock.advance(7200)  # the access token ran out
    env.fake.refresh_token = "revoked"
    assert await provider.sync_library() == "failed"
    assert await roots_of(provider) == roots
    health = await provider.health()
    assert health.status == HealthStatus.DEGRADED
    assert health.reason is not None and "expired or was revoked" in health.reason
    assert "hub spotify-login" in health.reason
    assert await provider.sync_library() == "failed"
    assert len(env.fake.token_requests) == 1  # the dead refresh token is not retried


async def test_401_forces_one_refresh_then_retries(env: Env) -> None:
    env.login()
    env.library()
    fail(env.fake, "/v1/me/playlists", 401)
    provider = await env.start(web="off")
    assert len(env.fake.token_requests) == 1
    assert (await provider.health()).status == HealthStatus.OK
    assert json.loads(env.secrets.values["token"])["access_token"] == "access-1"


async def test_rate_limited_sync_backs_off(env: Env) -> None:
    env.login()
    env.library()
    fail(env.fake, "/v1/me/playlists", 429, headers={"Retry-After": "120"})
    provider = await env.start(web="off")
    health = await provider.health()
    assert health.status == HealthStatus.DEGRADED
    assert (
        health.reason is not None
        and "rate limited by the Spotify Web API; next try in 120 s" in health.reason
    )

    calls = len(env.fake.requests)
    assert await provider.sync_library() == "failed"
    assert len(env.fake.requests) == calls  # cooling down: no request at all
    env.clock.advance(121)
    assert await provider.sync_library() == "synced"
    assert (await provider.health()).status == HealthStatus.OK


async def test_login_and_logout_while_running(env: Env) -> None:
    env.library()
    provider = await env.start(web="off")
    assert await provider.browse_roots() == []

    env.login()  # hub spotify-login in another process
    notified = env.notified
    assert await provider.reload_login() is True
    assert env.notified > notified
    assert await provider.sync_library() == "synced"
    assert len(await provider.browse_roots()) == 2

    del env.secrets.values["token"]  # hub spotify-logout
    assert await provider.reload_login() is True
    assert await provider.browse_roots() == []
    assert (await provider.health()).reason is not None


async def test_client_id_from_the_secret_or_the_token(env: Env) -> None:
    env.login()
    env.library()
    env.secrets.values["client_id"] = CLIENT_ID
    provider = await env.start(client_id=None, web="off")
    assert len(await provider.browse_roots()) == 2
    await provider.stop()

    del env.secrets.values["client_id"]  # only the token remembers it
    other = await env.start(client_id=None, web="off")
    assert (await other.health()).status == HealthStatus.OK


async def test_token_of_another_client_id(env: Env) -> None:
    env.login()
    provider = await env.start(client_id="f" * 32, web="off")
    reason = (await provider.health()).reason or ""
    assert "another client_id" in reason


async def test_secrets_never_reach_the_logs(env: Env, caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.DEBUG)
    env.login(expires_in=10)
    env.library()
    fail(env.fake, "/v1/me/playlists", 500)
    provider = await env.start(web="off")
    await provider.sync_library()
    for secret in ("access-0", "access-1", "refresh-0", "refresh-1"):
        assert secret not in caplog.text


# --------------------------------------------------------------------------------------
# Search
# --------------------------------------------------------------------------------------


async def test_logged_in_search_merges_library_and_catalog(env: Env) -> None:
    env.login()
    env.library()
    env.fake.search_results = [
        api_track(1, "Opus - Extended Mix", artists=("Eric Prydz",)),  # also in the library
        api_track(7, "Opus - Four Tet Remix", artists=("Eric Prydz", "Four Tet")),
    ]
    provider = await env.start(web="off")
    page = await provider.search(q("opus"))
    assert keys(page.tracks) == [turi(1), turi(7)] and not page.partial
    assert page.tracks[1].remixers == ["Four Tet"]
    request = env.fake.calls("api.spotify.com/v1/search")[0]
    params = env.fake.params(request)
    assert (params["q"], params["type"], params["limit"], params["offset"]) == (
        "opus",
        "track",
        "10",
        "0",
    )
    assert "market" not in params


async def test_search_limit_above_ten_pages_with_offset(env: Env) -> None:
    env.login()
    env.fake.search_results = [api_track(n, f"Song {n}") for n in range(1, 31)]
    provider = await env.start(web="off", search_limit=25, market="SE")
    page = await provider.search(q("song", limit=50))
    assert len(page.tracks) == 25
    sent = sorted(
        (int(p["offset"]), int(p["limit"]), p["market"])
        for p in map(env.fake.params, env.fake.calls("api.spotify.com/v1/search"))
    )
    assert sent == [(0, 10, "SE"), (10, 10, "SE"), (20, 5, "SE")]


async def test_official_failure_falls_back_to_the_web(env: Env) -> None:
    env.login()
    env.library()
    env.web.search_result = [web_track(8, "Opus Live")]
    provider = await env.start()
    fail(env.fake, "/v1/search", 503)
    page = await provider.search(q("opus"))
    assert keys(page.tracks) == [turi(1), turi(8)]  # the library hit, then the web's
    assert page.partial and page.cache_ttl_s == provider_module.PARTIAL_SEARCH_TTL_S
    reason = (await provider.health()).reason or ""
    assert "HTTP 503" in reason

    env.fake.search_results = [api_track(9, "Opus Again")]
    page = await provider.search(q("opus"))
    assert not page.partial and turi(9) in keys(page.tracks)
    assert (await provider.health()).status == HealthStatus.OK  # recovered


async def test_rate_limited_search_falls_back_and_cools_down(env: Env) -> None:
    env.login()
    env.web.search_result = [web_track(8, "Opus Live")]
    provider = await env.start()
    fail(env.fake, "/v1/search", 429, headers={"Retry-After": "30"})
    page = await provider.search(q("opus"))
    assert keys(page.tracks) == [turi(8)] and page.partial
    searches = len(env.fake.calls("api.spotify.com/v1/search"))
    page = await provider.search(q("opus"))
    assert page.partial and len(env.fake.calls("api.spotify.com/v1/search")) == searches


async def test_slow_official_search_leaves_time_for_nothing_else(env: Env) -> None:
    env.login()
    env.fake.delays["/v1/search"] = 0.6
    env.web.search_result = [web_track(8, "Opus Live")]
    provider = await env.start(search_timeout_s=0.3)
    page = await provider.search(q("opus"))
    assert page.partial and page.tracks == []  # no budget left for the fallback
    assert env.web.search_calls == []


async def test_expired_login_search_uses_the_web_client(env: Env) -> None:
    env.login(expires_in=-10)
    env.fake.refresh_token = "revoked"
    env.web.search_result = [web_track(8, "Opus Live")]
    provider = await env.start()
    page = await provider.search(q("opus"))
    assert keys(page.tracks) == [turi(8)] and page.partial
    reason = (await provider.health()).reason or ""
    assert "expired or was revoked" in reason


async def test_search_filters(env: Env) -> None:
    env.login()
    env.library()
    env.fake.search_results = [api_track(7, "Opus Remix", artists=("Other",))]
    provider = await env.start(web="off")
    page = await provider.search(
        q("opus", filters=[TrackFilter(field="artist", values=["eric prydz"])])
    )
    assert keys(page.tracks) == [turi(1)]
    assert (await provider.search(q("   "))).tracks == []


# --------------------------------------------------------------------------------------
# Lookup and artwork
# --------------------------------------------------------------------------------------


async def test_lookup_logged_in_uses_the_track_endpoint(env: Env) -> None:
    env.login()
    env.library()
    env.fake.tracks[tid(1)] = api_track(1, "Opus - 2026 Remaster", artists=("Eric Prydz",))
    provider = await env.start(web="off")
    found = await provider.lookup(turi(1))
    assert found is not None and (found.title, found.mix) == ("Opus", "2026 Remaster")
    assert found.extras["date_added"] == "2026-01-02T03:04:05Z"  # kept from the library
    request = env.fake.calls(f"api.spotify.com/v1/tracks/{tid(1)}")[0]
    assert "market" not in env.fake.params(request)

    stored = await provider.lookup(turi(2))  # 404 upstream: the library copy
    assert stored is not None and stored.key == turi(2)
    assert await provider.lookup(turi(77)) is None


async def test_lookup_falls_back_to_web_then_index(env: Env) -> None:
    env.login()
    env.library()
    env.web.track_result = web_track(1, "From Web")
    provider = await env.start()
    fail(env.fake, "/v1/tracks/", 500, times=3)
    found = await provider.lookup(turi(1))
    assert found is not None and found.title == "From Web"

    env.web.track_error = ProviderUnavailable("down")
    found = await provider.lookup(turi(1))
    assert found is not None and found.title == "Opus"  # the synced copy


@respx.mock(assert_all_called=False)
async def test_artwork(env: Env, respx_mock: respx.MockRouter) -> None:
    provider = await env.start()
    image = respx_mock.get(f"https://i.scdn.co/image/{image_id(1)}").mock(
        return_value=httpx.Response(200, content=b"\xff\xd8jpeg")
    )
    respx_mock.get("https://i.scdn.co/image/" + "0" * 40).mock(return_value=httpx.Response(404))
    respx_mock.get("https://i.scdn.co/image/" + "1" * 40).mock(return_value=httpx.Response(403))

    ref = ArtworkRef(
        provider="spotify", key=image_id(1), url=f"https://i.scdn.co/image/{image_id(1)}"
    )
    assert await provider.artwork(ref) == b"\xff\xd8jpeg"
    assert (
        await provider.artwork(ArtworkRef(provider="spotify", key=image_id(1))) == b"\xff\xd8jpeg"
    )
    assert image.call_count == 2
    assert await provider.artwork(ArtworkRef(provider="spotify", key="0" * 40)) is None
    with pytest.raises(ProviderUnavailable):
        await provider.artwork(ArtworkRef(provider="spotify", key="1" * 40))
    assert (
        await provider.artwork(
            ArtworkRef(provider="spotify", key="x", url="https://evil.example/a.jpg")
        )
        is None
    )
    assert await provider.artwork(ArtworkRef(provider="spotify", key="u123")) is None
    assert await provider.artwork(ArtworkRef(provider="youtube", key=image_id(1))) is None


# --------------------------------------------------------------------------------------
# Public playlists
# --------------------------------------------------------------------------------------


async def test_public_playlists_without_login(env: Env) -> None:
    env.web.playlists[PUBLIC_ID] = WebPlaylist(
        PUBLIC_ID, "Today's Top Hits", tuple(web_track(n, f"Hit {n}") for n in range(1, 4)), 3
    )
    provider = await env.start(public_playlists=[f"spotify:playlist:{PUBLIC_ID}"])
    assert await roots_of(provider) == [(f"playlist:public/{PUBLIC_ID}", "Today's Top Hits", 3)]
    page = await provider.browse(f"playlist:public/{PUBLIC_ID}", PageRequest(offset=1, limit=1))
    assert keys(page.tracks) == [turi(2)] and page.next_offset == 2 and page.total_tracks == 3
    assert env.notified >= 1
    with pytest.raises(NotFound):
        await provider.browse("playlist:public/" + "z" * 22, PageRequest())

    # A failed refresh keeps the previous copy; it survives a restart too.
    env.web.playlist_error = ProviderUnavailable("down")
    assert await provider.refresh_public_playlists() == 0
    await provider.stop()
    again = await env.start(public_playlists=[PUBLIC_ID])
    assert [k for k, _, _ in await roots_of(again)] == [f"playlist:public/{PUBLIC_ID}"]


async def test_public_playlist_missing_or_own(env: Env) -> None:
    provider = await env.start(public_playlists=[PUBLIC_ID])
    assert await provider.browse_roots() == []
    assert "1 public playlist(s) not found" in ((await provider.health()).reason or "")
    await provider.stop()

    env.login()
    env.library()
    env.web.playlist_calls.clear()
    own = await env.start(public_playlists=[pid(1)], web="anonymous")
    assert [k for k, _, _ in await roots_of(own)].count(f"playlist:me/{pid(1)}") == 1
    assert pid(1) not in env.web.playlist_calls  # the user's own: no anonymous fetch


# --------------------------------------------------------------------------------------
# Live (needs SPOTIFY_CLIENT_ID and SPOTIFY_TOKEN, the JSON hub spotify-login stores)
# --------------------------------------------------------------------------------------


@pytest.mark.live
async def test_live_library_and_search(tmp_path: Path) -> None:
    client_id, token = os.environ.get("SPOTIFY_CLIENT_ID"), os.environ.get("SPOTIFY_TOKEN")
    if not client_id or not token:
        pytest.skip("set SPOTIFY_CLIENT_ID and SPOTIFY_TOKEN (a stored hub spotify-login token)")
    from hub.core.clock import SystemClock

    secrets = MemorySecrets({"token": token})
    http = PassthroughHttp()
    ctx = make_provider_context(
        "spotify",
        SpotifyConfig(client_id=client_id, web="off"),
        tmp_path,
        http=http,
        secrets=secrets,
        cache=MemoryCache(),
        index=MemoryTrackIndex(),
    )
    ctx.clock = SystemClock()
    provider = SpotifyProvider()
    try:
        await provider.start(ctx)
        await provider.wait_first_sync(300)
        roots = await provider.browse_roots()
        assert roots and roots[0].key == "liked"
        page = await provider.search(q("daft punk one more time", limit=5))
        assert page.tracks and not page.partial
    finally:
        await provider.stop()
        await http.aclose()
