"""Beatport provider (hub/providers/beatport/provider.py and api.py) over mocked HTTP.

The JSON fixtures in tests/fixtures/beatport/ are synthetic, shaped like v4 responses as far
as they are known without an account: paginated lists (``results``/``next``/``count``/
``page: "1/1"``), search results under ``tracks`` as beets-beatport4 reads them, track,
genre and chart objects. The endpoint paths were checked against the live API (401 for an
existing route, 404 for an unknown one) on 2026-10-24.
"""

from __future__ import annotations

import asyncio
import importlib.metadata
import json
import logging
from collections.abc import AsyncIterator, Awaitable, Callable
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
    TrackFilter,
)
from hub.core.text import normalize_query
from hub.providers.base import (
    AuthExpired,
    NotFound,
    Provider,
    ProviderContext,
    ProviderUnavailable,
    RateLimited,
)
from hub.providers.beatport import BeatportConfig, BeatportProvider
from hub.providers.beatport.provider import (
    GENRE_LIST_TTL_S,
    TRACK_LIST_TTL_S,
    clean_query,
)
from tests.fakes import (
    FakeClock,
    MemoryCache,
    MemorySecrets,
    PassthroughHttp,
    make_provider_context,
)

FIXTURES = Path(__file__).parent / "fixtures" / "beatport"
API = "https://api.beatport.com/v4"
CLIENT_ID = "test-client-id"
COVER_200 = (
    "https://geo-media.beatport.com/image_size/200x200/2b3c4d5e-6f70-4812-9a3b-4c5d6e7f8091.jpg"
)


def fixture_json(name: str) -> Any:
    return json.loads((FIXTURES / name).read_text(encoding="utf-8"))


def ok(name: str) -> httpx.Response:
    return httpx.Response(200, json=fixture_json(name))


def token_json(clock: FakeClock, access: str = "A1", refresh: str = "R1", ttl: float = 3600) -> str:
    return json.dumps(
        {
            "access_token": access,
            "refresh_token": refresh,
            "expires_at": clock.time() + ttl,
            "scope": "app:docs user:dj",
            "token_type": "Bearer",
        }
    )


def query(text: str, *, limit: int = 50, filters: list[TrackFilter] | None = None) -> SearchQuery:
    return SearchQuery(
        text=text, normalized=normalize_query(text), limit=limit, filters=filters or []
    )


Factory = Callable[..., Awaitable[tuple[BeatportProvider, ProviderContext]]]


@pytest.fixture
def bp() -> respx.MockRouter:
    """A mocked api.beatport.com. Unmatched requests fail the test."""
    with respx.mock(assert_all_called=False) as router:
        yield router


@pytest.fixture
async def make(tmp_path: Path) -> AsyncIterator[Factory]:
    started: list[tuple[BeatportProvider, PassthroughHttp]] = []

    async def factory(
        *,
        token: bool = True,
        credentials: bool = False,
        config: BeatportConfig | None = None,
        clock: FakeClock | None = None,
        http: PassthroughHttp | None = None,
        wait: bool = True,
    ) -> tuple[BeatportProvider, ProviderContext]:
        clock = clock or FakeClock()
        secrets = MemorySecrets()
        if token:
            secrets.values["token"] = token_json(clock)
        if credentials:
            secrets.values.update(username="dj-user", password="dj-password")
        http = http or PassthroughHttp()
        ctx = make_provider_context(
            "beatport",
            config or BeatportConfig(client_id=CLIENT_ID),
            tmp_path / f"beatport-{len(started)}",
            http=http,
            cache=MemoryCache(clock),
            secrets=secrets,
            clock=clock,
        )
        provider = BeatportProvider()
        await provider.start(ctx)
        started.append((provider, http))
        if wait:
            await provider.wait_started()
        return provider, ctx

    yield factory
    for provider, http in started:
        await provider.stop()
        await http.aclose()


# --------------------------------------------------------------------------------------
# Identity and config
# --------------------------------------------------------------------------------------


def test_identity_and_defaults() -> None:
    provider = BeatportProvider()
    assert isinstance(provider, Provider)
    assert (provider.id, provider.title, provider.tag) == ("beatport", "Beatport", "BP")
    assert provider.capabilities == frozenset(
        {Capability.SEARCH, Capability.BROWSE, Capability.LOOKUP, Capability.ARTWORK}
    )
    assert Capability.RESOLVE not in provider.capabilities
    assert BeatportProvider.config_model is BeatportConfig
    assert BeatportProvider.default_rate_limit_per_s == 2.0
    assert BeatportProvider.default_timeout_s == 8

    config = BeatportConfig()
    assert config.auth == "password"
    assert config.per_page == 50
    assert config.charts_limit == 30
    assert config.genres == []
    assert config.image_size == 200
    assert config.client_id is None


def test_entry_point_loads_the_provider() -> None:
    (entry,) = [
        e for e in importlib.metadata.entry_points(group="hub.providers") if e.name == "beatport"
    ]
    assert entry.value == "hub.providers.beatport:BeatportProvider"
    assert entry.load() is BeatportProvider


@pytest.mark.parametrize(
    "section",
    [
        {"auth": "oauth"},
        {"per_page": 0},
        {"image_size": -1},
        {"charts_limt": 10},  # typo: unknown keys are rejected
        {"genres": "House"},
    ],
)
def test_config_rejects_bad_sections(section: dict[str, Any]) -> None:
    with pytest.raises(ValidationError):
        BeatportConfig.model_validate(section)


def test_config_accepts_a_full_section() -> None:
    config = BeatportConfig.model_validate(
        {
            "enabled": True,
            "auth": "pasted-token",
            "per_page": 25,
            "charts_limit": 10,
            "genres": ["House", "6"],
            "image_size": 0,
            "timeout_s": 5,
        }
    )
    assert config.auth == "pasted-token"
    assert config.image_size == 0


async def test_start_accepts_a_raw_config_section(make: Factory, bp: respx.MockRouter) -> None:
    _, ctx = await make()
    ctx.config = {"per_page": 10, "client_id": CLIENT_ID}
    provider = BeatportProvider()
    await provider.start(ctx)
    try:
        route = bp.get(f"{API}/catalog/search/").mock(return_value=ok("search_tracks.json"))
        await provider.search(query("midnight circuit"))
        assert route.calls.last.request.url.params["per_page"] == "10"
    finally:
        await provider.stop()


def test_provider_is_unusable_before_start() -> None:
    provider = BeatportProvider()
    with pytest.raises(RuntimeError, match="before start"):
        _ = provider.auth
    with pytest.raises(RuntimeError, match="before start"):
        _ = provider.api


# --------------------------------------------------------------------------------------
# Lifecycle, credentials and health
# --------------------------------------------------------------------------------------


async def test_start_without_credentials_is_degraded_not_failed(
    make: Factory, bp: respx.MockRouter, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.INFO)
    provider, _ = await make(token=False)
    assert "Beatport: not logged in; set BEATPORT_USERNAME and BEATPORT_PASSWORD" in caplog.text

    health = await provider.health()
    assert health.status == HealthStatus.DEGRADED
    assert health.reason == "not logged in"
    assert health.checked_at is not None

    roots = await provider.browse_roots()  # static: no network
    assert [n.key for n in roots] == ["top100", "genres", "charts"]
    with pytest.raises(AuthExpired):
        await provider.search(query("daft punk"))
    with pytest.raises(AuthExpired):
        await provider.browse("top100", PageRequest())
    with pytest.raises(AuthExpired):
        await provider.lookup("18820001")
    assert len(bp.calls) == 0

    health = await provider.health()
    assert health.status == HealthStatus.DEGRADED
    assert health.reason is not None and health.reason.startswith("not logged in")


async def test_start_logs_in_in_the_background(make: Factory, bp: respx.MockRouter) -> None:
    bp.post(f"{API}/auth/login/").mock(
        return_value=httpx.Response(
            200,
            json=fixture_json("login.json"),
            headers={"set-cookie": "sessionid=s3ss10n; Path=/; HttpOnly"},
        )
    )
    bp.get(f"{API}/auth/o/authorize/").mock(
        return_value=httpx.Response(302, headers={"Location": "/v4/auth/o/post-message/?code=c0de"})
    )
    bp.post(f"{API}/auth/o/token/").mock(return_value=ok("token.json"))

    provider, ctx = await make(token=False, credentials=True)

    assert (await provider.health()).status == HealthStatus.OK
    stored = json.loads(await ctx.secrets.get("token") or "{}")
    assert stored["access_token"] == "fixture-access-token-abc123"


async def test_stop_cancels_a_hanging_startup_login(make: Factory, bp: respx.MockRouter) -> None:
    never = asyncio.Event()

    async def hang(request: httpx.Request) -> httpx.Response:
        await never.wait()
        raise AssertionError("unreachable")

    bp.post(f"{API}/auth/login/").mock(side_effect=hang)
    provider, _ = await make(token=False, credentials=True, wait=False)
    await asyncio.sleep(0.01)
    assert (await provider.health()).reason == "logging in"
    await asyncio.wait_for(provider.stop(), 1)


async def test_failed_startup_login_is_logged_without_secrets(
    make: Factory, bp: respx.MockRouter, caplog: pytest.LogCaptureFixture
) -> None:
    bp.post(f"{API}/auth/login/").mock(return_value=httpx.Response(400, json={"detail": "nope"}))
    provider, _ = await make(token=False, credentials=True)
    health = await provider.health()
    assert health.status == HealthStatus.DEGRADED
    assert health.reason == "Beatport rejected the username or password (nope)"
    assert "Beatport is not logged in" in caplog.text
    assert "dj-password" not in caplog.text and "dj-user" not in caplog.text


async def test_health_reports_the_last_api_error(make: Factory, bp: respx.MockRouter) -> None:
    provider, _ = await make()
    assert (await provider.health()).status == HealthStatus.OK

    route = bp.get(f"{API}/catalog/search/").mock(return_value=httpx.Response(502))
    with pytest.raises(ProviderUnavailable):
        await provider.search(query("midnight circuit"))
    health = await provider.health()
    assert health.status == HealthStatus.DEGRADED
    assert health.reason is not None and health.reason.startswith("last API error:")

    route.mock(return_value=ok("search_tracks.json"))
    await provider.search(query("midnight circuit"))
    assert (await provider.health()).status == HealthStatus.OK


# --------------------------------------------------------------------------------------
# Search
# --------------------------------------------------------------------------------------


async def test_search_maps_beatport_results(make: Factory, bp: respx.MockRouter) -> None:
    provider, _ = await make()
    route = bp.get(f"{API}/catalog/search/").mock(return_value=ok("search_tracks.json"))

    page = await provider.search(query("Neon Harbor - Midnight Circuit!"))

    request = route.calls.last.request
    assert dict(request.url.params) == {
        "q": "Neon Harbor Midnight Circuit",
        "type": "tracks",
        "per_page": "50",
    }
    assert request.headers["authorization"] == "Bearer A1"
    assert page.total == 3
    assert [t.key for t in page.tracks] == ["18820001", "18820002", "18820003"]
    first = page.tracks[0]
    assert first.provider == "beatport"
    assert first.title == "Midnight Circuit"
    assert first.mix == "Original Mix"
    assert first.bpm == 126
    assert first.key_camelot == "8A"
    assert first.genre == "Techno (Peak Time / Driving)"
    assert first.artwork is not None and first.artwork.url == COVER_200
    assert all(not t.playable for t in page.tracks)


@pytest.mark.parametrize(("limit", "per_page"), [(10, "10"), (50, "50"), (200, "50"), (0, "1")])
async def test_search_page_size(
    make: Factory, bp: respx.MockRouter, limit: int, per_page: str
) -> None:
    provider, _ = await make()
    route = bp.get(f"{API}/catalog/search/").mock(return_value=ok("search_tracks.json"))
    page = await provider.search(query("circuit", limit=limit))
    assert route.calls.last.request.url.params["per_page"] == per_page
    assert len(page.tracks) <= int(per_page)


async def test_search_with_nothing_searchable_makes_no_request(
    make: Factory, bp: respx.MockRouter
) -> None:
    provider, _ = await make()
    for text in ("", "   ", "!!! -- ???", "\x00"):
        page = await provider.search(query(text))
        assert page.tracks == [] and page.total == 0
    assert len(bp.calls) == 0


@pytest.mark.parametrize(
    ("text", "cleaned"),
    [
        ("Daft Punk - One More Time!", "Daft Punk One More Time"),
        ("Don't Stop", "Don't Stop"),
        ("'quoted' words", "quoted words"),
        ("Above & Beyond (Extended Mix)", "Above Beyond Extended Mix"),
        ("Sigur Rós   Hoppípolla", "Sigur Rós Hoppípolla"),
        ("坂本龍一", "坂本龍一"),
    ],
)
def test_clean_query(text: str, cleaned: str) -> None:
    assert clean_query(text) == cleaned


async def test_search_passes_filters_through(make: Factory, bp: respx.MockRouter) -> None:
    provider, _ = await make()
    bp.get(f"{API}/catalog/genres/").mock(return_value=ok("genres.json"))
    await provider.browse("genres", PageRequest())  # caches the genre list
    route = bp.get(f"{API}/catalog/search/").mock(return_value=ok("search_tracks.json"))

    filters = [
        TrackFilter(field="genre", values=["techno (peak time / driving)"]),
        TrackFilter(field="bpm", values=["126"]),
        TrackFilter(field="key", values=["8A"]),
        TrackFilter(field="artist", values=["Neon Harbor"]),
        TrackFilter(field="album", values=["Neon Dreams EP"]),
    ]
    await provider.search(query("circuit", filters=filters))
    assert dict(route.calls.last.request.url.params) == {
        "q": "circuit",
        "type": "tracks",
        "per_page": "50",
        "genre_id": "6",
        "bpm": "126",
        "key_name": "A Minor",
        "artist_name": "Neon Harbor",
        "release_name": "Neon Dreams EP",
    }


async def test_search_filters_beatport_cannot_express_are_left_to_the_core(
    make: Factory, bp: respx.MockRouter
) -> None:
    provider, _ = await make()  # no genre list cached: genre names go by name
    route = bp.get(f"{API}/catalog/search/").mock(return_value=ok("search_tracks.json"))
    filters = [
        TrackFilter(field="genre", values=["Afro House"]),
        TrackFilter(field="bpm", values=["120", "128"]),  # OR within a field: not expressible
        TrackFilter(field="key", values=["not a key"]),
        TrackFilter(field="artist", values=[" ", ""]),
    ]
    await provider.search(query("circuit", filters=filters))
    params = dict(route.calls.last.request.url.params)
    assert params == {
        "q": "circuit",
        "type": "tracks",
        "per_page": "50",
        "genre_name": "Afro House",
    }
    assert len(bp.calls) == 1  # no genre list fetch on the search path


async def test_search_retries_without_rejected_filters(make: Factory, bp: respx.MockRouter) -> None:
    provider, _ = await make()

    def search(request: httpx.Request) -> httpx.Response:
        if "bpm" in request.url.params:
            return httpx.Response(400, json={"bpm": ["Enter a valid range."]})
        return ok("search_tracks.json")

    route = bp.get(f"{API}/catalog/search/").mock(side_effect=search)
    page = await provider.search(
        query("circuit", filters=[TrackFilter(field="bpm", values=["126"])])
    )
    assert len(page.tracks) == 3
    assert route.call_count == 2
    assert (await provider.health()).status == HealthStatus.OK


async def test_search_bad_request_without_filters_is_an_error(
    make: Factory, bp: respx.MockRouter
) -> None:
    provider, _ = await make()
    bp.get(f"{API}/catalog/search/").mock(return_value=httpx.Response(400, json={}))
    with pytest.raises(ProviderUnavailable, match="HTTP 400"):
        await provider.search(query("circuit"))


@pytest.mark.parametrize(
    "response",
    [
        httpx.Response(200, text="<html>oops</html>"),
        httpx.Response(200, json={"oops": 1}),
        httpx.Response(200, json={"tracks": "nope"}),
        httpx.Response(200, json={"tracks": [1, 2, 3]}),
        httpx.Response(200, json=42),
        httpx.Response(418),
    ],
)
async def test_unexpected_search_responses_are_provider_unavailable(
    make: Factory, bp: respx.MockRouter, response: httpx.Response
) -> None:
    provider, _ = await make()
    bp.get(f"{API}/catalog/search/").mock(return_value=response)
    with pytest.raises(ProviderUnavailable):
        await provider.search(query("circuit"))


@pytest.mark.parametrize(
    "payload",
    [
        {"tracks": []},
        {},
        {"tracks": {"results": [], "count": 0}},
        {"results": []},
    ],
)
async def test_empty_search_shapes_give_no_tracks(
    make: Factory, bp: respx.MockRouter, payload: Any
) -> None:
    provider, _ = await make()
    bp.get(f"{API}/catalog/search/").mock(return_value=httpx.Response(200, json=payload))
    assert (await provider.search(query("circuit"))).tracks == []


async def test_rate_limit_raises_rate_limited(make: Factory, bp: respx.MockRouter) -> None:
    provider, _ = await make()
    bp.get(f"{API}/catalog/search/").mock(
        return_value=httpx.Response(429, headers={"Retry-After": "30"})
    )
    with pytest.raises(RateLimited) as info:
        await provider.search(query("circuit"))
    assert info.value.retry_after == 30


async def test_server_errors_are_provider_unavailable(make: Factory, bp: respx.MockRouter) -> None:
    provider, _ = await make()
    bp.get(f"{API}/catalog/tracks/top/100/").mock(return_value=httpx.Response(503))
    with pytest.raises(ProviderUnavailable):
        await provider.browse("top100", PageRequest())


async def test_network_errors_are_provider_unavailable(make: Factory, bp: respx.MockRouter) -> None:
    provider, _ = await make()
    bp.get(f"{API}/catalog/search/").mock(side_effect=httpx.ConnectTimeout("slow"))
    with pytest.raises(ProviderUnavailable):
        await provider.search(query("circuit"))


# --------------------------------------------------------------------------------------
# 401 handling
# --------------------------------------------------------------------------------------


async def test_401_triggers_one_refresh_and_a_retry(make: Factory, bp: respx.MockRouter) -> None:
    provider, ctx = await make()

    def track(request: httpx.Request) -> httpx.Response:
        if request.headers["authorization"] == "Bearer A2":
            return ok("track.json")
        return httpx.Response(401, json={"detail": "Invalid token."})

    track_route = bp.get(f"{API}/catalog/tracks/18820001/").mock(side_effect=track)
    token_route = bp.post(f"{API}/auth/o/token/").mock(
        return_value=httpx.Response(
            200, json={"access_token": "A2", "refresh_token": "R2", "expires_in": 36000}
        )
    )

    track = await provider.lookup("18820001")

    assert track is not None and track.title == "Midnight Circuit"
    assert track_route.call_count == 2
    assert token_route.call_count == 1
    assert json.loads(await ctx.secrets.get("token") or "{}")["access_token"] == "A2"
    assert (await provider.health()).status == HealthStatus.OK


async def test_401_after_the_refresh_raises_auth_expired(
    make: Factory, bp: respx.MockRouter
) -> None:
    provider, _ = await make()
    track_route = bp.get(f"{API}/catalog/tracks/18820001/").mock(
        return_value=httpx.Response(401, json={"detail": "Invalid token."})
    )
    token_route = bp.post(f"{API}/auth/o/token/").mock(
        return_value=httpx.Response(200, json={"access_token": "A2", "expires_in": 36000})
    )
    with pytest.raises(AuthExpired, match="even after a refresh"):
        await provider.lookup("18820001")
    assert track_route.call_count == 2
    assert token_route.call_count == 1


async def test_401_with_a_dead_refresh_token_and_no_credentials(
    make: Factory, bp: respx.MockRouter
) -> None:
    provider, _ = await make()
    bp.get(f"{API}/catalog/search/").mock(return_value=httpx.Response(401))
    bp.post(f"{API}/auth/o/token/").mock(
        return_value=httpx.Response(400, json={"error": "invalid_grant"})
    )
    with pytest.raises(AuthExpired):
        await provider.search(query("circuit"))
    health = await provider.health()
    assert health.status == HealthStatus.DEGRADED


async def test_403_is_auth_expired(make: Factory, bp: respx.MockRouter) -> None:
    provider, _ = await make()
    bp.get(f"{API}/catalog/tracks/top/100/").mock(return_value=httpx.Response(403))
    with pytest.raises(AuthExpired, match="HTTP 403"):
        await provider.browse("top100", PageRequest())


class LenientHttp(PassthroughHttp):
    """An HTTP layer that returns every status as is, 401 included (no AuthExpired)."""

    async def request(
        self, method: str, url: str, *, timeout: float | None = None, **kw: Any
    ) -> httpx.Response:
        try:
            resp = await self.client.request(method, url, timeout=timeout or 10.0, **kw)
        except httpx.HTTPError as exc:
            raise ProviderUnavailable(str(exc)) from exc
        self.requests.append(resp.request)
        return resp


async def test_401_returned_as_a_response_is_handled_too(
    make: Factory, bp: respx.MockRouter
) -> None:
    provider, ctx = await make(http=LenientHttp())

    def track(request: httpx.Request) -> httpx.Response:
        if request.headers["authorization"] == "Bearer A2":
            return ok("track.json")
        return httpx.Response(401)

    route = bp.get(f"{API}/catalog/tracks/18820001/").mock(side_effect=track)
    bp.post(f"{API}/auth/o/token/").mock(
        return_value=httpx.Response(200, json={"access_token": "A2", "expires_in": 600})
    )
    assert await provider.lookup("18820001") is not None
    assert route.call_count == 2

    ctx.clock.advance(60)  # past the fresh-token window, still valid
    route.mock(side_effect=None, return_value=httpx.Response(401))
    bp.post(f"{API}/auth/o/token/").mock(
        return_value=httpx.Response(200, json={"access_token": "A3", "expires_in": 600})
    )
    with pytest.raises(AuthExpired, match="even after a refresh"):
        await provider.lookup("18820001")


# --------------------------------------------------------------------------------------
# Browse
# --------------------------------------------------------------------------------------


async def test_browse_roots(make: Factory) -> None:
    provider, _ = await make()
    roots = await provider.browse_roots()
    assert [(n.key, n.title, n.kind, n.track_count, n.has_children) for n in roots] == [
        ("my-playlists", "My Playlists", "folder", None, True),
        ("top100", "Top 100", "playlist", 100, False),
        ("genres", "Genres", "folder", None, True),
        ("charts", "Charts", "folder", None, True),
    ]
    assert all(n.provider == "beatport" for n in roots)
    assert [n.ref for n in roots][1:] == ["beatport/top100", "beatport/genres", "beatport/charts"]
    # Not logged in: no My Playlists folder.
    logged_out, _ = await make(token=False)
    assert [n.key for n in await logged_out.browse_roots()] == ["top100", "genres", "charts"]


async def test_browse_genres(make: Factory, bp: respx.MockRouter) -> None:
    provider, _ = await make()
    route = bp.get(f"{API}/catalog/genres/").mock(return_value=ok("genres.json"))

    page = await provider.browse("genres", PageRequest())

    assert route.calls.last.request.url.params["per_page"] == "100"
    assert page.cache_ttl_s == GENRE_LIST_TTL_S == 24 * 3600
    assert page.tracks == []
    assert [(n.key, n.title) for n in page.nodes] == [
        ("genre:12", "Deep House"),
        ("genre:1", "Drum & Bass"),
        ("genre:5", "House"),
        ("genre:90", "Melodic House & Techno"),
        ("genre:6", "Techno (Peak Time / Driving)"),
    ]  # sorted by name; the disabled genre is left out
    assert all(n.kind == "playlist" and n.track_count == 100 for n in page.nodes)

    # The genre list is cached for a day: no second request.
    await provider.browse("genres", PageRequest())
    assert route.call_count == 1


async def test_browse_genres_follows_next_pages(make: Factory, bp: respx.MockRouter) -> None:
    provider, _ = await make()
    first = fixture_json("genres.json")
    second = {"next": None, "results": first["results"][3:], "count": 6}
    first["results"] = first["results"][:3]
    first["next"] = f"{API}/catalog/genres/?page=2&per_page=3"
    bp.get(f"{API}/catalog/genres/", params={"page": "2"}).mock(
        return_value=httpx.Response(200, json=second)
    )
    bp.get(f"{API}/catalog/genres/").mock(return_value=httpx.Response(200, json=first))
    page = await provider.browse("genres", PageRequest())
    assert len(page.nodes) == 5


async def test_browse_genres_filtered_by_config(
    make: Factory, bp: respx.MockRouter, caplog: pytest.LogCaptureFixture
) -> None:
    config = BeatportConfig(
        client_id=CLIENT_ID,
        genres=["House", "techno-peak-time-driving", "1", "Not A Genre", "house"],
    )
    provider, _ = await make(config=config)
    bp.get(f"{API}/catalog/genres/").mock(return_value=ok("genres.json"))
    page = await provider.browse("genres", PageRequest())
    # Configured order; names, slugs and ids all work; duplicates collapse.
    assert [n.key for n in page.nodes] == ["genre:5", "genre:6", "genre:1"]
    assert "Beatport has no genre 'Not A Genre'" in caplog.text


async def test_browse_genres_with_no_genres_is_an_error(
    make: Factory, bp: respx.MockRouter
) -> None:
    provider, _ = await make()
    bp.get(f"{API}/catalog/genres/").mock(return_value=httpx.Response(200, json={"results": []}))
    with pytest.raises(ProviderUnavailable):
        await provider.browse("genres", PageRequest())


async def test_browse_genre_top100(make: Factory, bp: respx.MockRouter) -> None:
    provider, _ = await make()
    route = bp.get(f"{API}/catalog/genres/6/top/100/").mock(return_value=ok("genre_top100.json"))

    page = await provider.browse("genre:6", PageRequest())

    assert route.calls.last.request.url.params["per_page"] == "100"
    assert page.cache_ttl_s == TRACK_LIST_TTL_S == 6 * 3600
    assert [t.title for t in page.tracks] == ["Hydraulic", "Pressure Drop", "Warehouse Ritual"]
    assert [t.key_camelot for t in page.tracks] == ["1A", "7B", "5A"]
    assert page.total_tracks == 3
    assert page.next_offset is None
    assert page.nodes == []


async def test_track_lists_page_per_request(make: Factory, bp: respx.MockRouter) -> None:
    provider, _ = await make()
    bp.get(f"{API}/catalog/genres/6/top/100/").mock(return_value=ok("genre_top100.json"))

    first = await provider.browse("genre:6", PageRequest(offset=0, limit=2))
    assert [t.title for t in first.tracks] == ["Hydraulic", "Pressure Drop"]
    assert (first.total_tracks, first.next_offset) == (3, 2)

    rest = await provider.browse("genre:6", PageRequest(offset=2, limit=2))
    assert [t.title for t in rest.tracks] == ["Warehouse Ritual"]
    assert (rest.total_tracks, rest.next_offset) == (3, None)

    beyond = await provider.browse("genre:6", PageRequest(offset=10, limit=5))
    assert beyond.tracks == [] and beyond.next_offset is None

    stuck = await provider.browse("genre:6", PageRequest(offset=0, limit=0))
    assert stuck.tracks == [] and stuck.next_offset is None  # no page that never advances


async def test_top100_follows_next_pages_up_to_100(make: Factory, bp: respx.MockRouter) -> None:
    provider, _ = await make()
    template = fixture_json("genre_top100.json")["results"][0]

    def page(request: httpx.Request) -> httpx.Response:
        number = int(request.url.params.get("page", "1"))
        tracks = [dict(template, id=number * 1000 + i, name=f"T{number}-{i}") for i in range(30)]
        link = f"{API}/catalog/genres/6/top/100/?page={number + 1}&per_page=30"
        return httpx.Response(200, json={"count": 100, "next": link, "results": tracks})

    route = bp.get(f"{API}/catalog/genres/6/top/100/").mock(side_effect=page)
    result = await provider.browse("genre:6", PageRequest())
    assert result.total_tracks == 100
    assert route.call_count == 4  # 30 + 30 + 30 + 10


async def test_next_links_to_other_hosts_are_not_followed(
    make: Factory, bp: respx.MockRouter
) -> None:
    provider, _ = await make()
    payload = fixture_json("genre_top100.json")
    payload["next"] = "https://collector.example.com/steal?page=2"
    bp.get(f"{API}/catalog/genres/6/top/100/").mock(return_value=httpx.Response(200, json=payload))
    page = await provider.browse("genre:6", PageRequest())
    assert page.total_tracks == 3
    assert all(call.request.url.host == "api.beatport.com" for call in bp.calls)


async def test_browse_top100(make: Factory, bp: respx.MockRouter) -> None:
    provider, _ = await make()
    bp.get(f"{API}/catalog/tracks/top/100/").mock(return_value=ok("top100.json"))
    page = await provider.browse("top100", PageRequest())
    assert [t.title for t in page.tracks] == ["Sunburnt", "Hydraulic"]
    assert page.cache_ttl_s == TRACK_LIST_TTL_S


async def test_browse_charts(make: Factory, bp: respx.MockRouter) -> None:
    provider, _ = await make()
    route = bp.get(f"{API}/catalog/charts/").mock(return_value=ok("charts.json"))

    page = await provider.browse("charts", PageRequest())

    assert dict(route.calls.last.request.url.params) == {
        "per_page": "30",
        "order_by": "-publish_date",
        "is_approved": "true",
    }
    assert page.cache_ttl_s == TRACK_LIST_TTL_S
    assert [(n.key, n.title, n.kind, n.track_count) for n in page.nodes] == [
        ("chart:801001", "March Peak Time Picks — Neon Harbor", "playlist", 10),
        ("chart:801002", "Staff Picks: Melodic — Beatport", "playlist", 20),
        ("chart:801003", "Curated Warm-Up — Lumi Vale", "playlist", 15),
        ("chart:801004", "Untitled Owner Chart", "playlist", 8),
    ]


async def test_browse_charts_honours_charts_limit_and_falls_back_on_400(
    make: Factory, bp: respx.MockRouter
) -> None:
    provider, _ = await make(config=BeatportConfig(client_id=CLIENT_ID, charts_limit=2))

    def charts(request: httpx.Request) -> httpx.Response:
        if "order_by" in request.url.params:
            return httpx.Response(400, json={"order_by": ["Select a valid choice."]})
        return ok("charts.json")

    route = bp.get(f"{API}/catalog/charts/").mock(side_effect=charts)
    page = await provider.browse("charts", PageRequest())
    assert [n.key for n in page.nodes] == ["chart:801001", "chart:801002"]
    assert dict(route.calls.last.request.url.params) == {"per_page": "2"}


async def test_browse_chart_tracks(make: Factory, bp: respx.MockRouter) -> None:
    provider, _ = await make()
    bp.get(f"{API}/catalog/charts/801001/tracks/").mock(return_value=ok("chart_tracks.json"))
    page = await provider.browse("chart:801001", PageRequest())
    assert [t.title for t in page.tracks] == ["Warehouse Ritual", "Midnight Circuit"]
    assert page.cache_ttl_s == TRACK_LIST_TTL_S


def _playlists(*entries: tuple[int, str, int, str]) -> dict[str, Any]:
    return {
        "count": len(entries),
        "next": None,
        "results": [
            {"id": pid, "name": name, "track_count": count, "updated_date": updated}
            for pid, name, count, updated in entries
        ],
    }


async def test_my_playlists_browse_and_background_refresh(
    make: Factory, bp: respx.MockRouter
) -> None:
    provider, ctx = await make()
    notified: list[int] = []
    ctx.notify_changed = lambda: notified.append(1)
    mine = bp.get(f"{API}/my/playlists/").mock(
        return_value=httpx.Response(200, json=_playlists((111, "DnB", 2, "2026-10-23")))
    )
    track = fixture_json("track.json")
    bp.get(f"{API}/my/playlists/111/tracks/").mock(
        return_value=httpx.Response(
            200,
            json={
                "count": 3,
                "next": None,
                "results": [
                    {"id": 1, "position": 1, "track": track, "tombstoned": False},
                    {"id": 2, "position": 2, "track": {**track, "id": 9}, "tombstoned": True},
                    {"id": 3, "position": 3, "track": {**track, "id": 7, "name": "Two"}},
                ],
            },
        )
    )

    folder = await provider.browse("my-playlists", PageRequest())
    assert [(n.key, n.title, n.kind, n.track_count) for n in folder.nodes] == [
        ("playlist:111", "DnB", "playlist", 2)
    ]
    assert folder.cache_ttl_s == TRACK_LIST_TTL_S
    page = await provider.browse("playlist:111", PageRequest())
    assert [t.key for t in page.tracks] == ["18820001", "7"]  # the taken-down one is left out

    await provider.browse_roots()  # the tree listed My Playlists
    assert await provider.refresh_my_playlists() is False  # nothing changed
    assert notified == []
    mine.mock(
        return_value=httpx.Response(
            200, json=_playlists((111, "DnB", 3, "2026-10-26"), (222, "New", 0, "2026-10-26"))
        )
    )
    assert await provider.refresh_my_playlists() is True
    assert notified == [1]


async def test_beatport_links_read_charts_and_shared_playlists(
    make: Factory, bp: respx.MockRouter
) -> None:
    provider, _ = await make()
    chart = fixture_json("charts.json")["results"][0]
    bp.get(f"{API}/catalog/charts/801001/").mock(return_value=httpx.Response(200, json=chart))
    bp.get(f"{API}/catalog/charts/801001/tracks/").mock(return_value=ok("chart_tracks.json"))
    found = await provider.list_from_url(
        "https://www.beatport.com/chart/march-peak-time-picks/801001"
    )
    assert (found.kind, found.key, found.title) == (
        "chart",
        "chart:801001",
        "March Peak Time Picks — Neon Harbor",  # as under Charts
    )
    assert [t.title for t in found.tracks] == ["Warehouse Ritual", "Midnight Circuit"]

    # Someone else's public playlist: my/ refuses it, catalog/ has it.
    bp.get(f"{API}/my/playlists/555/").mock(return_value=httpx.Response(403))
    bp.get(f"{API}/catalog/playlists/555/").mock(
        return_value=httpx.Response(200, json={"id": 555, "name": "Shared"})
    )
    bp.get(f"{API}/catalog/playlists/555/tracks/").mock(
        return_value=httpx.Response(
            200, json={"count": 1, "results": [{"track": fixture_json("track.json")}]}
        )
    )
    shared = await provider.list_from_url("beatport.com/playlists/share/555")
    assert (shared.kind, shared.title, [t.key for t in shared.tracks]) == (
        "playlist",
        "Shared",
        ["18820001"],
    )
    with pytest.raises(NotFound):
        await provider.list_from_url("https://www.beatport.com/genre/house/5")


async def test_unreadable_list_entries_are_skipped(make: Factory, bp: respx.MockRouter) -> None:
    provider, _ = await make()
    payload = fixture_json("chart_tracks.json")
    payload["results"].insert(0, {"id": 1})  # no name
    payload["results"].append(payload["results"][1])  # repeated track
    bp.get(f"{API}/catalog/charts/801001/tracks/").mock(
        return_value=httpx.Response(200, json=payload)
    )
    page = await provider.browse("chart:801001", PageRequest())
    assert [t.title for t in page.tracks] == ["Warehouse Ritual", "Midnight Circuit"]


@pytest.mark.parametrize(
    "key", ["nope", "genre:", "genre:abc", "genre:1/2", "chart:-1", "chart:1 ", "top100/x", ""]
)
async def test_unknown_nodes_raise_not_found(make: Factory, bp: respx.MockRouter, key: str) -> None:
    provider, _ = await make()
    with pytest.raises(NotFound):
        await provider.browse(key, PageRequest())
    assert len(bp.calls) == 0


async def test_unknown_genre_id_is_not_found(make: Factory, bp: respx.MockRouter) -> None:
    provider, _ = await make()
    bp.get(f"{API}/catalog/genres/424242/top/100/").mock(
        return_value=httpx.Response(404, json={"detail": "Not found."})
    )
    with pytest.raises(NotFound):
        await provider.browse("genre:424242", PageRequest())
    assert (await provider.health()).status == HealthStatus.OK


# --------------------------------------------------------------------------------------
# Lookup and artwork
# --------------------------------------------------------------------------------------


async def test_lookup(make: Factory, bp: respx.MockRouter) -> None:
    provider, _ = await make()
    bp.get(f"{API}/catalog/tracks/18820001/").mock(return_value=ok("track.json"))
    track = await provider.lookup("18820001")
    assert track is not None
    assert (track.key, track.title, track.isrc) == ("18820001", "Midnight Circuit", "GBXYZ2400101")


async def test_lookup_missing_track_is_none(make: Factory, bp: respx.MockRouter) -> None:
    provider, _ = await make()
    bp.get(f"{API}/catalog/tracks/9999/").mock(
        return_value=httpx.Response(404, json={"detail": "Not found"})
    )
    assert await provider.lookup("9999") is None


@pytest.mark.parametrize("key", ["abc", "", "12/../34", "1 2", "١٢٣"])
async def test_lookup_rejects_non_numeric_keys_without_a_request(
    make: Factory, bp: respx.MockRouter, key: str
) -> None:
    provider, _ = await make()
    assert await provider.lookup(key) is None
    assert len(bp.calls) == 0


async def test_lookup_garbage_is_provider_unavailable(make: Factory, bp: respx.MockRouter) -> None:
    provider, _ = await make()
    bp.get(f"{API}/catalog/tracks/1/").mock(return_value=httpx.Response(200, json={"detail": "?"}))
    with pytest.raises(ProviderUnavailable):
        await provider.lookup("1")
    bp.get(f"{API}/catalog/tracks/2/").mock(return_value=httpx.Response(200, json={"id": 2}))
    with pytest.raises(ProviderUnavailable, match="unreadable"):
        await provider.lookup("2")


def _release(track_id: int, isrc: str) -> dict[str, Any]:
    return {**fixture_json("track.json"), "id": track_id, "isrc": isrc}


async def test_tracks_by_isrc_keeps_only_that_isrc(make: Factory, bp: respx.MockRouter) -> None:
    provider, _ = await make()
    route = bp.get(f"{API}/catalog/tracks/").mock(
        return_value=httpx.Response(
            200,
            json={
                "results": [
                    _release(1, "GBXYZ2400101"),
                    _release(2, "USAAA9900001"),  # Beatport ignoring the filter
                    _release(3, "GB-XYZ-24-00101"),
                    _release(1, "GBXYZ2400101"),  # listed twice
                ],
                "count": 4,
            },
        )
    )
    found = await provider.tracks_by_isrc("gb-xyz-24-00101")
    assert [(t.key, t.isrc) for t in found] == [("1", "GBXYZ2400101"), ("3", "GBXYZ2400101")]
    params = route.calls.last.request.url.params
    assert params["isrc"] == "GBXYZ2400101" and params["per_page"] == "25"
    assert route.calls.last.request.headers["authorization"].startswith("Bearer ")
    assert len(bp.calls) == 1  # no search needed (an unmatched request fails the test)


async def test_tracks_by_isrc_falls_back_to_a_search(make: Factory, bp: respx.MockRouter) -> None:
    provider, _ = await make()
    bp.get(f"{API}/catalog/tracks/").mock(
        return_value=httpx.Response(400, json={"detail": "unknown filter"})
    )
    search = bp.get(f"{API}/catalog/search/").mock(
        return_value=httpx.Response(200, json={"tracks": [_release(7, "GBXYZ2400101")]})
    )
    found = await provider.tracks_by_isrc("GBXYZ2400101")
    assert [t.key for t in found] == ["7"]
    params = search.calls.last.request.url.params
    assert params["q"] == "GBXYZ2400101" and params["type"] == "tracks"

    # Nothing anywhere: an empty list, not an error.
    search.mock(return_value=httpx.Response(200, json={"tracks": []}))
    assert await provider.tracks_by_isrc("GBXYZ2400101") == []


async def test_tracks_by_isrc_rate_limit_is_raised(make: Factory, bp: respx.MockRouter) -> None:
    provider, _ = await make()
    bp.get(f"{API}/catalog/tracks/").mock(
        return_value=httpx.Response(429, headers={"Retry-After": "600"})
    )
    with pytest.raises(RateLimited):
        await provider.tracks_by_isrc("GBXYZ2400101")


async def test_artwork_fetches_the_resized_cover_without_the_token(
    make: Factory, bp: respx.MockRouter
) -> None:
    provider, _ = await make()
    bp.get(f"{API}/catalog/tracks/18820001/").mock(return_value=ok("track.json"))
    image = bp.get(COVER_200).mock(
        return_value=httpx.Response(
            200, content=b"\xff\xd8\xff\xe0jpeg", headers={"Content-Type": "image/jpeg"}
        )
    )
    track = await provider.lookup("18820001")
    assert track is not None and track.artwork is not None

    assert await provider.artwork(track.artwork) == b"\xff\xd8\xff\xe0jpeg"
    assert "authorization" not in image.calls.last.request.headers


@pytest.mark.parametrize(
    "response",
    [
        httpx.Response(404),
        httpx.Response(500),
        httpx.Response(429, headers={"Retry-After": "5"}),
        httpx.Response(200, content=b""),
        httpx.ConnectError("cdn down"),
    ],
)
async def test_artwork_failures_are_none_and_do_not_hurt_health(
    make: Factory, bp: respx.MockRouter, response: Any
) -> None:
    provider, _ = await make()
    if isinstance(response, Exception):
        bp.get(COVER_200).mock(side_effect=response)
    else:
        bp.get(COVER_200).mock(return_value=response)
    ref = ArtworkRef(provider="beatport", key="img:41000002", url=COVER_200)
    assert await provider.artwork(ref) is None
    assert (await provider.health()).status == HealthStatus.OK


async def test_artwork_without_a_usable_url(make: Factory, bp: respx.MockRouter) -> None:
    provider, _ = await make()
    assert await provider.artwork(ArtworkRef(provider="beatport", key="img:1")) is None
    assert (
        await provider.artwork(
            ArtworkRef(provider="beatport", key="img:1", url="file:///etc/passwd")
        )
        is None
    )
    assert len(bp.calls) == 0


# --------------------------------------------------------------------------------------
# Live (opt-in: --live and BEATPORT_USERNAME/BEATPORT_PASSWORD)
# --------------------------------------------------------------------------------------


@pytest.mark.live
async def test_live_search_and_browse(tmp_path: Path) -> None:
    import os

    if not (os.environ.get("BEATPORT_USERNAME") and os.environ.get("BEATPORT_PASSWORD")):
        pytest.skip("needs BEATPORT_USERNAME and BEATPORT_PASSWORD")
    http = PassthroughHttp()  # honours HTTPS_PROXY from the environment
    secrets = MemorySecrets(
        {"username": os.environ["BEATPORT_USERNAME"], "password": os.environ["BEATPORT_PASSWORD"]}
    )
    ctx = make_provider_context(
        "beatport", BeatportConfig(), tmp_path / "live", http=http, secrets=secrets
    )
    ctx.log.setLevel(logging.INFO)
    provider = BeatportProvider()
    try:
        await provider.start(ctx)
        await provider.wait_started()
        page = await provider.search(query("Daft Punk One More Time", limit=10))
        assert page.tracks and all(t.provider == "beatport" for t in page.tracks)
        genres = await provider.browse("genres", PageRequest())
        assert genres.nodes
        top = await provider.browse(genres.nodes[0].key, PageRequest(limit=10))
        assert top.tracks
        charts = await provider.browse("charts", PageRequest())
        assert charts.nodes
        first = page.tracks[0]
        assert await provider.lookup(first.key) is not None
        if first.artwork is not None:
            assert await provider.artwork(first.artwork)
    finally:
        await provider.stop()
        await http.aclose()


@pytest.mark.live
async def test_live_isrc_lookup(tmp_path: Path) -> None:
    """The ISRC lookup of the beatportdl resolver's matching, against the real catalog: a
    track found by search is found again by its ISRC, and only tracks of that ISRC are."""
    import os

    if not (os.environ.get("BEATPORT_USERNAME") and os.environ.get("BEATPORT_PASSWORD")):
        pytest.skip("needs BEATPORT_USERNAME and BEATPORT_PASSWORD")
    http = PassthroughHttp()
    secrets = MemorySecrets(
        {"username": os.environ["BEATPORT_USERNAME"], "password": os.environ["BEATPORT_PASSWORD"]}
    )
    ctx = make_provider_context(
        "beatport", BeatportConfig(), tmp_path / "live", http=http, secrets=secrets
    )
    provider = BeatportProvider()
    try:
        await provider.start(ctx)
        await provider.wait_started()
        page = await provider.search(query("Eric Prydz Opus", limit=10))
        known = next((t for t in page.tracks if t.isrc), None)
        assert known is not None and known.isrc is not None
        found = await provider.tracks_by_isrc(known.isrc)
        assert known.key in [t.key for t in found]
        assert all(t.isrc == known.isrc for t in found)
    finally:
        await provider.stop()
        await http.aclose()
